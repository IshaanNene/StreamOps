#!/usr/bin/env python3
"""Checks milestone 2 against a running Compose stack, with real failures.

    docker compose up -d --build --wait && python3 deploy/test/pipelines.py

It creates a topic and a pipeline of its own and stops the pipeline at the end.
Set API_PORT and COMPOSE_PROJECT_NAME for a stack that does not use the defaults.
"""
import json, os, subprocess, sys, time, urllib.error, urllib.request, uuid

API = f"http://127.0.0.1:{os.environ.get('API_PORT', '8080')}/api/v1"
RUN = uuid.uuid4().hex[:6]
SLUG, TOPIC = f"check-{RUN}", f"check-{RUN}-orders"


def call(method, path, body=None):
    req = urllib.request.Request(API + path, method=method, data=None if method == "GET" else json.dumps(body or {}).encode(),
                                 headers={"Content-Type": "application/json", "Idempotency-Key": str(uuid.uuid4())})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        if e.code == 503 and method == "GET":
            raise  # A service is starting. until() asks again.
        sys.exit(f"{method} {path}: {e.code} {e.read().decode()}")


def until(what, get, seconds=90):
    end, last = time.time() + seconds, None
    while time.time() < end:
        try:
            last = get()
        except (urllib.error.URLError, ConnectionError, TimeoutError):
            last = "no answer"
        if last is True:
            return
        time.sleep(0.5)
    sys.exit(f"FAILED: {what} did not happen in {seconds} s. Last seen: {last}")


def docker(*args):
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True).stdout.strip()


def container(service):
    return docker("compose", "ps", "-aq", service)


def sink(sql):
    return docker("exec", container("postgres"), "psql", "-U", "streamops", "-d", "sink", "-Atc", sql)


def jobs():
    out = docker("exec", container("jobmanager"), "curl", "-s", "http://localhost:8081/jobs/overview")
    return [j for j in json.loads(out)["jobs"] if f" {SLUG} " in j["name"] and j["state"] not in ("FINISHED", "CANCELED", "FAILED")]


def generate(count, rate, seed):
    op = call("POST", "/generators", {"topic": TOPIC, "count": count, "rate_per_second": rate, "malformed_ratio": 0.1, "seed": seed})
    return op["target_id"]


def finished(run):
    r = call("GET", f"/generators/{run}")
    return r["state"] == "completed" or r["state"]


def spec(total):
    fields = {"type": "object", "required": ["order_id", "amount_cents"]}
    return {"apiVersion": "streamops/v1", "parallelism": 2, "checkpointIntervalMs": 2000, "nodes": [
        {"id": "orders", "kind": "source.kafka", "config": {"topic": TOPIC, "startFrom": "earliest"}},
        {"id": "check", "kind": "validate", "config": {"schema": fields}},
        {"id": "price", "kind": "map", "config": {"set": {"total_cents": total}}},
        {"id": "store", "kind": "sink.postgres", "config": {"table": "orders", "columns": ["order_id", "total_cents"], "key": ["order_id"]}}],
        "edges": [["orders", "check"], ["check", "price"], ["price", "store"]]}


def state(version=None):
    d = call("GET", f"/pipelines/{pipeline}")["pipeline"].get("deployment") or {}
    ok = d.get("state") == "running" and version in (None, d["version"])
    return ok or f"version {d.get('version')} is {d.get('state')}: {d.get('error')}"


def expect(what, got, want):
    if got != want:
        sys.exit(f"FAILED: {what}: got {got}, want {want}")
    print(f"ok    {what}: {got}")


def stored():
    return int(sink(f"SELECT count(*) FROM orders WHERE event_ts >= '{started}'"))


def good(*runs):
    """How many valid orders the generator sent. It breaks events at random."""
    return sum(r["produced"] - r["malformed"] for r in (call("GET", f"/generators/{i}") for i in runs))


def all_stored(*runs):
    want = good(*runs)
    until(f"{want} good orders stored", lambda: stored() == want or stored())
    time.sleep(1)
    expect("good orders stored, of all that were sent", stored(), want)


def all_failures_kept(*runs):
    want = sum(call("GET", f"/generators/{i}")["malformed"] for i in runs)
    out = docker("exec", container("kafka"), "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "localhost:9092", "--topic", f"{SLUG}.dlq",
                 "--from-beginning", "--timeout-ms", "4000", "--property", "print.headers=true", "--property", "print.value=false")
    ids = [h.split(":", 1)[1] for line in out.splitlines() for h in line.split(",") if h.startswith("streamops-event-id:")]
    expect(f"broken events kept ({len(ids)} records)", len(set(ids)), want)


started = sink("SELECT now()")
call("POST", "/kafka/topics", {"name": TOPIC, "partitions": 3})
until("the topic", lambda: any(t["name"] == TOPIC for t in call("GET", "/kafka/topics")["items"]))

print("1. A pipeline writes orders to PostgreSQL")
issues = call("POST", "/pipelines/validate", spec("event.amount_cents"))["items"]
expect("problems found in the pipeline", issues, [])
pipeline = call("POST", "/pipelines", {"name": f"Check {RUN}", "slug": SLUG, "spec": spec("event.amount_cents - (has(event.discount) ? event.discount.amount_cents : 0)")})["target_id"]
versions = lambda: {v["version"]: v["id"] for v in call("GET", f"/pipelines/{pipeline}")["versions"]}
call("POST", f"/pipelines/{pipeline}/deploy", {"version_id": versions()[1]})
until("version 1 running", lambda: state(1))
first = generate(20000, 2000, 1)
until("some orders stored", lambda: stored() > 2000 or stored())
counted = lambda: [n["node_id"] for n in call("GET", f"/pipelines/{pipeline}/job")["nodes"] if n.get("received")]
until("live counts for every step", lambda: len(counted()) == 4 or counted())

print("2. Killing the TaskManager loses nothing")
docker("kill", container("taskmanager"))
docker("start", container("taskmanager"))
until("all events sent", lambda: finished(first))
all_stored(first)
all_failures_kept(first)
until("version 1 recovered", lambda: state(1))

print("3. An upgrade resumes from its savepoint")
call("POST", f"/pipelines/{pipeline}/versions", {"spec": spec("event.amount_cents"), "note": "No discounts"})
before = stored()
second = generate(10000, 1000, 2)
until("events flowing", lambda: stored() > before + 1000 or stored())
call("POST", f"/pipelines/{pipeline}/deploy", {"version_id": versions()[2]})
until("version 2 running", lambda: state(2))
new, old = call("GET", f"/pipelines/{pipeline}")["deployments"][:2]
expect("old version ended", old["state"], "stopped")
if "/savepoints/" not in (old.get("final_snapshot") or ""):
    sys.exit(f"FAILED: the old version did not take a savepoint: {old}")
expect("new version resumed from it", new.get("restored_from"), old["final_snapshot"])
until("all events sent", lambda: finished(second))
all_stored(first, second)

print("4. Killing the control plane mid-deploy leaves exactly one job")
for i, wait in enumerate((0, 0.3, 0.8, 1.5, 2.5)):
    call("POST", f"/pipelines/{pipeline}/deploy", {"version_id": versions()[1 + i % 2]})
    time.sleep(wait)
    docker("kill", container("control-plane"))
    docker("start", container("control-plane"))
    until("the deploy finished", lambda: state(1 + i % 2))
    found = jobs()
    expect(f"jobs after a kill {wait} s into the deploy", len(found), 1)
    current = call("GET", f"/pipelines/{pipeline}")["pipeline"]["deployment"]
    if found[0]["jid"] != current["flink_job_id"]:
        sys.exit("FAILED: the running job is not the one on record")

print("5. Restarting the JobManager, which forgets its jobs, loses nothing")
before = stored()
third = generate(10000, 1000, 3)
until("events flowing", lambda: stored() > before + 1000 or stored())
docker("kill", container("jobmanager"))
docker("start", container("jobmanager"))
until("all events sent", lambda: finished(third))
all_stored(first, second, third)
until("the pipeline recovered", lambda: state())
expect("jobs after the restart", len(jobs()), 1)

call("POST", f"/pipelines/{pipeline}/stop")
until("the pipeline stopped", lambda: call("GET", f"/pipelines/{pipeline}")["pipeline"]["deployment"]["state"] == "stopped")
expect("jobs left", len(jobs()), 0)
all_stored(first, second, third)
all_failures_kept(first, second, third)
print("All checks passed.")
