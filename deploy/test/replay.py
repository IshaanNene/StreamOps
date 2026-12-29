#!/usr/bin/env python3
"""Checks milestone 3 against a running Compose stack: failures, replay and proof.

    docker compose up -d --build --wait && python3 deploy/test/replay.py

It creates topics and pipelines of its own and stops the pipelines at the end.
Set API_PORT and COMPOSE_PROJECT_NAME for a stack that does not use the defaults.
"""
import json, time
from collections import Counter
from stack import RUN, call, container, docker, expect, finished, sink, until

SEED = int(RUN, 16) * 100  # new order IDs on every run
BUG = "event.amount_cents - event.discount.amount_cents"  # fails on orders without a discount
FIX = "event.amount_cents - (has(event.discount) ? event.discount.amount_cents : 0)"
OUTCOMES = ("applied", "superseded", "filtered", "failed_later", "failed_again", "unconfirmed", "cancelled", "queued", "produced")


def counts(**want):
    return {k: want.get(k, 0) for k in OUTCOMES}


def read(topic):
    """Every record as (coordinates, headers, value)."""
    out = docker("exec", container("kafka"), "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "localhost:9092", "--topic", topic, "--from-beginning",
                 "--timeout-ms", "4000", "--formatter-property", "line.separator=<end>", *(x for p in ("partition", "offset", "headers") for x in ("--formatter-property", f"print.{p}=true")))
    for record in out.split("<end>")[:-1]:
        partition, offset, headers, value = record.split("\t", 3)
        yield f"{partition[10:]}:{offset[7:]}", dict(h.split(":", 1) for h in headers.split(",") if ":" in h), value


class Pipeline:
    def __init__(self, name, partitions, seed, rest, edges, on_error="dlq", parallelism=1):
        self.name, self.slug, self.topic, self.seed = name, f"{name}-{RUN}", f"{name}-{RUN}-orders", SEED + seed
        self.rest, self.edges, self.on_error, self.parallelism = rest, edges, on_error, parallelism
        call("POST", "/kafka/topics", {"name": self.topic, "partitions": partitions})
        until("the topic", lambda: any(t["name"] == self.topic for t in call("GET", "/kafka/topics")["items"]))
        self.id = call("POST", "/pipelines", {"name": f"{name.title()} {RUN}", "slug": self.slug, "spec": self.spec(BUG)})["target_id"]
        self.deploy(1)

    def spec(self, total):
        """The example of SPEC section 4.1, with other sinks for some."""
        return {"apiVersion": "streamops/v1", "parallelism": self.parallelism, "checkpointIntervalMs": 2000, "nodes": [
            {"id": "orders", "kind": "source.kafka", "config": {"topic": self.topic, "startFrom": "earliest"}},
            {"id": "check", "kind": "validate", "onError": "dlq", "config": {"schema": {"type": "object", "required": ["order_id", "amount_cents"]}}},
            {"id": "price", "kind": "map", "onError": self.on_error, "config": {"set": {"total_cents": total}}}, *self.rest],
            "edges": [["orders", "check"], ["check", "price"], *self.edges]}

    def get(self, path=""):
        return call("GET", f"/pipelines/{self.id}{path}")

    def version(self, n):
        return next(v["id"] for v in self.get()["versions"] if v["version"] == n)

    def deploy(self, n):
        call("POST", f"/pipelines/{self.id}/deploy", {"version_id": self.version(n)})

    def fix(self):
        call("POST", f"/pipelines/{self.id}/versions", {"spec": self.spec(FIX), "note": "Orders without a discount"})

    def running(self, n):
        d = self.get()["pipeline"].get("deployment") or {}
        return (d.get("state") == "running" and d["version"] == n) or f"version {d.get('version')} is {d.get('state')}: {d.get('error')}"

    def generate(self, count, malformed=0.0):
        self.run = call("POST", "/generators", {"topic": self.topic, "count": count, "rate_per_second": 5000, "malformed_ratio": malformed, "seed": self.seed})["target_id"]

    def sort_events(self):
        """Reads the topic and works out what must become of each event."""
        self.totals, self.no_discount, self.other = {}, set(), Counter()
        for at, headers, value in read(self.topic):
            try:
                o = json.loads(value)
            except ValueError:
                self.other["check"] += 1
                continue
            if "amount_cents" not in o:
                self.other["check"] += 1
            elif isinstance(o["amount_cents"], str):
                self.other["price"] += 1
            else:
                self.totals[o["order_id"]] = o["amount_cents"] - o.get("discount", {}).get("amount_cents", 0)
                if "discount" not in o:
                    self.no_discount.add(o["order_id"])

    def open(self):
        return self.get()["pipeline"]["open_failures"]

    def group(self, text):
        found = [g for g in self.get("/failure-groups")["items"] if text in g["error_message"]]
        return found[0] if len(found) == 1 else {}

    def draft(self, version, rate=100, refused=None, **selection):
        return call("POST", "/replays", {"pipeline_id": self.id, "target_version_id": self.version(version), "selection": selection, "rate_per_second": rate}, refused)

    def replay(self, *args, **kwargs):
        d = self.draft(*args, **kwargs)
        call("POST", f"/replays/{d['id']}/start")
        return d["id"]

    def stop(self):
        call("POST", f"/pipelines/{self.id}/stop")


def ended(replay):
    r = call("GET", f"/replays/{replay}")
    return "ended_at" in r or f"{r['state']}, {r.get('waiting_for')}, {r['counts']}"


def outcome(replay):
    return call("GET", f"/replays/{replay}")["counts"]


table = {"id": "store", "kind": "sink.postgres", "config": {"table": "orders", "columns": ["order_id", "total_cents"], "key": ["order_id"]}}
copy = {"id": "copy", "kind": "sink.kafka", "config": {"topic": f"copy-{RUN}"}}
large = {"id": "large", "kind": "filter", "config": {"expression": "event.total_cents >= 5000"}}
call("POST", "/kafka/topics", {"name": f"copy-{RUN}", "partitions": 2})

print("1. A pipeline fails on every order without a discount")
a = Pipeline("table", 3, 0, [table], [["price", "store"]], parallelism=2)
b = Pipeline("topic", 1, 1_000_000, [large, copy], [["price", "large"], ["large", "copy"]])
c = Pipeline("block", 1, 2_000_000, [table], [["price", "store"]], on_error="fail")
for p, n, malformed in (a, 6000, 0.05), (b, 1500, 0), (c, 40, 0):
    until(f"{p.name} running", lambda: p.running(1))
    p.generate(n, malformed)
for p in a, b, c:
    until("all events sent", lambda: finished(p.run))
    p.sort_events()
broken = len(a.no_discount) + sum(a.other.values())
until(f"{broken} failures collected", lambda: a.open() == broken or a.open())
until("the failures of the second pipeline", lambda: b.open() == len(b.no_discount) or b.open())
g = a.group("discount")
expect("one group holds the orders without a discount, at the step", (g["node_id"], g["count"] >= len(a.no_discount)), ("price", True))
seen = a.get(f"/failures?limit=1&fingerprint={g['fingerprint']}")["items"][0]
detail = call("GET", f"/failures/{seen['id']}")
expect("its content is there", (detail["payload_state"], json.loads(detail["payload"]["data"])["order_id"][:0]), ("available", ""))
ours = lambda: dict(line.split("|") for line in sink("SELECT order_id, total_cents FROM orders").splitlines() if line.split("|")[0] in a.totals)
want = {k: str(v) for k, v in a.totals.items()}
until("all orders with a discount stored", lambda: len(ours()) == len(want) - len(a.no_discount) or len(ours()))

print("2. The check knows which version fixes them")
old = a.draft(1, fingerprints=[g["fingerprint"]])["preflight"]
expect("events that pass in the old version", (old["would_pass"], old["same_version_as_failure"]), (0, True))
a.fix()
b.fix()
b.deploy(2)
new = a.draft(2, rate=150, fingerprints=[g["fingerprint"]])
expect("events that pass in the fixed version, and still fail", (new["preflight"]["would_pass"], new["preflight"]["would_fail"]), (len(a.no_discount), g["count"] - len(a.no_discount)))
call("POST", f"/replays/{new['id']}/start", refused=409)
print("ok    it can't start before that version runs")

print("3. A replay survives losing the control plane and the TaskManager")
a.deploy(2)
until("version 2 running", lambda: a.running(2))
call("POST", f"/replays/{new['id']}/start")
time.sleep(2)
docker("kill", container("control-plane"))
docker("start", container("control-plane"))
until("the replay goes on", lambda: outcome(new["id"])["queued"] < len(a.no_discount) - 400 or outcome(new["id"]))
docker("kill", container("taskmanager"))
docker("start", container("taskmanager"))
until("the replay ended", lambda: ended(new["id"]), 150)
got = outcome(new["id"])
expect("every event has a proven outcome", got, counts(applied=len(a.no_discount)))
expect("orders stored with the generator's totals", (len(ours()), ours() == want), (len(want), True))
expect("failures left are the broken events", a.open(), sum(a.other.values()))

print("4. Replaying twice changes nothing")
rows = lambda: sink("SELECT md5(string_agg(o::text || xmin::text, ',' ORDER BY order_id)) FROM orders o")
before = rows()
again = a.replay(2, rate=5000, status="resolved")
until("the second replay ended", lambda: ended(again))
expect("outcomes", outcome(again), counts(superseded=len(a.no_discount)))
expect("the table is untouched", rows() == before, True)

print("5. Topics are proven too, and a cancelled replay can be finished later")
until("version 2 running", lambda: b.running(2))
first = b.replay(2, rate=20)
until("some events sent", lambda: outcome(first)["queued"] < len(b.no_discount) - 20 or outcome(first))
call("POST", f"/replays/{first}/cancel")
until("the cancelled replay ended", lambda: ended(first))
one = outcome(first)
expect("sent events have an outcome, the others are open", (one["applied"] + one["filtered"] + one["cancelled"], one["cancelled"] == b.open() > 0), (len(b.no_discount), True))
second = b.replay(2, rate=2000)
until("the rest ended", lambda: ended(second))
two = outcome(second)
kept = {o for o, total in b.totals.items() if total >= 5000}
expect("filtered as the check said", (one["filtered"] + two["filtered"], b.open()), (len(b.no_discount - kept), 0))
copied = Counter(json.loads(v)["order_id"] for _, _, v in read(f"copy-{RUN}"))
expect("orders in the topic", (len(copied), set(copied) == kept), (len(kept), True))

print("6. An event that stops the pipeline is fixed by a deploy, not by a replay")
until("the blocking event is listed", lambda: c.open() == 1 or c.open())
stuck = c.get("/failures")["items"][0]
expect("it says so", (stuck["disposition"], stuck["node_id"]), ("blocking", "price"))
c.draft(1, refused=409, ids=[stuck["id"]])
print("ok    it can't be replayed")
c.fix()
c.deploy(2)
until("it was read again", lambda: c.open() == 0 or c.open())
expect("it counts as fixed", [f["id"] for f in c.get("/failures?status=resolved")["items"]], [stuck["id"]])
theirs = lambda: dict(line.split("|") for line in sink("SELECT order_id, total_cents FROM orders").splitlines() if line.split("|")[0] in c.totals)
until("all its orders stored", lambda: theirs() == {k: str(v) for k, v in c.totals.items()} or len(theirs()))

print("7. Giving up on the broken events")
call("POST", "/failures/discard", {"pipeline_id": a.id, "selection": {}, "reason": "Made up by the generator"})
expect("nothing is open", a.open(), 0)
for p in a, b, c:
    p.stop()
print("All checks passed.")
