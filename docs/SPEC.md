# StreamOps technical specification

Status: 29 December 2026. Milestones 1 to 3 are built. Milestones 4 to 7 are not. Connectors, bring-your-own-cloud and the assistant are designed in [PLATFORM.md](PLATFORM.md).

StreamOps is a self-hosted control plane for streaming data pipelines. It runs real Kafka, Flink and Spark, and gives an operator one place to build a pipeline, see why it broke, fix it, and replay what failed.

The product is judged on one flow, called **the core loop** in this document:

> Generate orders → watch them move through Kafka and Flink → break a processor → see the incident and the first failing event → deploy a fix → replay the failures → prove each one landed.

Anything that does not serve the core loop comes after it.

## 1. Decisions to review

These differ from the original brief or are expensive to reverse.

| # | Decision | Why |
|---|---|---|
| D1 | Use SeaweedFS for object storage, not MinIO | MinIO's repository is archived and marked "no longer maintained", and its Docker Hub image is gone. SeaweedFS is Apache-2.0, active, and ships arm64 images. All access is through the S3 API, so it can be swapped. |
| D2 | Pin Flink 2.2, not 2.4 | The Kafka connector stops at Flink 2.3 and the JDBC connector at 2.2. The main PostgreSQL sink is custom (section 5.3), so 2.3 is possible if we never need the JDBC connector. Nothing in this design needs 2.3. |
| D3 | Build replay before Spark and Kubernetes | The brief puts replay in phase 7, but its own first demo needs it. Replay is the differentiator, so it lands in milestone 3. |
| D4 | One generic Flink job interprets every pipeline | The visual builder saves a JSON spec and a prebuilt runner jar executes it. No code generation or compilation, and a fix deploys as a new spec. |
| D5 | Replay goes to a private topic for each pipeline | Republishing to the source topic would re-deliver old events to every other consumer of it. |
| D6 | The control plane never mounts the Docker socket | The socket is root on the host. In Compose mode, Overview shows service health. Pod and container control arrives with Kubernetes. |
| D7 | No login in Compose mode; bind to `127.0.0.1` only | It is a single-user local tool. Login and roles arrive with Kubernetes, where it becomes reachable by others. |

## 2. Product requirements

### 2.1 Users

- **Pipeline operator** (primary): owns pipelines, gets paged, needs cause and recovery.
- **Pipeline author**: builds and changes pipelines.
- **Viewer**: reads state, changes nothing.

### 2.2 Requirements

MVP is milestones 1 to 4.

| ID | Requirement | Milestone |
|---|---|---|
| R1 | Browse topics, partitions, offsets and messages, with key, headers and payload | 1 |
| R2 | See consumer groups with committed lag per partition | 1 |
| R3 | Run a seeded event generator with a chosen rate, count and malformed ratio | 1 |
| R4 | Build a pipeline as a graph; errors appear on the node that caused them | 2 |
| R5 | Deploy, stop, restart and upgrade a pipeline without losing its position | 2 |
| R6 | See job state, checkpoints, backpressure and exceptions | 2 |
| R7 | Events that fail processing are kept with their original bytes and coordinates | 2 |
| R8 | See failures grouped by cause, and open any one of them | 3 |
| R9 | Dry-run a fix against the real failed payloads before deploying it | 3 |
| R10 | Replay selected failures at a limited rate and get an outcome for each event | 3 |
| R11 | Follow one event across services by event ID, trace ID or Kafka coordinates | 4 |
| R12 | Search logs across services, filtered by pipeline, trace or level | 4 |
| R13 | Detect failures and present a timeline with evidence for each entry | 4 |
| R14 | Run Spark jobs and inspect stages, executors and task failures | 5 |
| R15 | Deploy to Kubernetes and manage workloads there | 6 |
| R16 | Inject faults and measure detection and recovery | 7 |

### 2.3 Not in scope

- Replacing Kafka, Flink, Spark or Grafana.
- Arbitrary user code in pipelines. Nodes are configured with expressions, not programs.
- Multi-tenancy, multiple clusters, schema registry, and alert delivery by email or Slack.
- General workflow scheduling. Spark jobs run on demand or on a simple interval.

### 2.4 Targets

These are goals to test in milestone 7, not measurements. Reference machine: M4 Pro, 24 GB.

| Target | Value |
|---|---|
| Sustained throughput, one pipeline, parallelism 2 | 5,000 events/s |
| Failure to open incident | under 30 s |
| Replay 1,000 events at 100/s, all outcomes known | under 60 s |
| Overview page, warm | under 1 s |
| Events lost across a TaskManager kill or control-plane restart | 0 |

## 3. Architecture

```mermaid
flowchart LR
  B[Browser] --> W[Next.js console]
  W -->|/api proxy| C[Go control plane]
  C --> PG[(PostgreSQL: control)]
  C -->|admin, produce, consume| K[Kafka]
  C -->|REST| F[Flink]
  C -->|REST| S[Spark]
  C -->|query| O[Prometheus, Loki, Tempo]
  G[Generator] --> K
  K --> F
  F -->|results| SK[(PostgreSQL: demo sink)]
  F -->|DLQ| K
  F -->|raw events| L[(SeaweedFS)]
  L --> S
  G & F & C -.->|telemetry| OT[OTel Collector] -.-> O
```

### 3.1 Service boundaries

| Service | Language | Owns | Must not |
|---|---|---|---|
| `console` | Next.js, TypeScript | Presentation, graph editing | Call infrastructure directly or hold state |
| `control-plane` | Go | Desired state, reconciliation, failures, replay, incidents, audit | Process pipeline events in the normal path |
| `runner` | Java 17 | Executing one pipeline spec on Flink | Call the control plane; the spec arrives as a job argument |
| `batch` | Java 17 | Spark jobs | Write to the control database |
| `generator` | Go | Synthetic orders | Know about pipelines |

The control plane is one binary with separate packages: `api`, `reconcile`, `kafka`, `flink`, `spark`, `failures`, `replay`, `incidents`, `telemetry`. One process is enough here. The package boundaries are where it would split.

**If the control plane is down, pipelines keep running.** Failures wait in Kafka and are ingested when it returns.

### 3.2 Where truth lives

| Fact | Source of truth |
|---|---|
| What should be running | PostgreSQL |
| What is running | Flink, Spark, Kubernetes |
| Offsets and messages | Kafka |
| Failed events | The DLQ topic; PostgreSQL is an index built from it |
| Metrics, logs, traces | Prometheus, Loki, Tempo |

The UI labels stale data. If Flink cannot be reached, job state shows as "unknown since 14:02", never as the last known value.

### 3.3 Reconciliation

A pipeline has a desired state and version. A loop compares them with Flink every 5 seconds, and immediately after a change, then takes one step towards the desired state.

```mermaid
stateDiagram-v2
  [*] --> pending
  pending --> starting: previous job ended
  starting --> running: all tasks running
  starting --> failing: not running after 2 min
  starting --> failed: submit rejected
  running --> failing: job restarting
  failing --> running: recovered
  running --> stopping: stop or upgrade
  failing --> stopping: stop or upgrade
  running --> failed: job terminal
  failing --> failed: job terminal
  stopping --> stopped: snapshot recorded
```

- **Idempotent submit.** The Flink job ID is generated and stored before submission, and Flink accepts a caller-chosen `jobId`. After a crash the reconciler looks for that ID instead of submitting again.
- **A job that Flink has lost** is started again from its last checkpoint. A Flink session cluster forgets its jobs when the JobManager restarts.
- **A snapshot that is missing** is replaced by the offsets committed in Kafka. They are never ahead of what was stored.
- **One active job per pipeline** is enforced by a partial unique index, not by application code.
- **Upgrade from a healthy job:** stop with savepoint, then start the new version from it.
- **Upgrade from a crash-looping job:** a savepoint is not possible, so cancel and start from the latest retained checkpoint. Checkpoints are configured to survive cancellation.
- **State compatibility:** the only state so far is the source's position. Its operator UID comes from its node ID and topic. If a new version reads another topic, the deploy stops and asks for confirmation, naming the node.

Compose submits to a Flink session cluster over REST. Kubernetes will write a `FlinkDeployment` resource, behind an interface called `Runtime` (milestone 6).

## 4. Pipelines

### 4.1 Spec

```json
{
  "apiVersion": "streamops/v1",
  "parallelism": 2,
  "checkpointIntervalMs": 10000,
  "nodes": [
    {"id": "orders", "kind": "source.kafka",
     "config": {"topic": "orders", "startFrom": "earliest"}},
    {"id": "check", "kind": "validate", "onError": "dlq",
     "config": {"schema": {"type": "object", "required": ["order_id", "amount_cents"]}}},
    {"id": "price", "kind": "map", "onError": "dlq",
     "config": {"set": {"total_cents": "event.amount_cents - event.discount.amount_cents"}}},
    {"id": "store", "kind": "sink.postgres",
     "config": {"table": "orders", "columns": ["order_id", "total_cents"], "key": ["order_id"]}}
  ],
  "edges": [["orders", "check"], ["check", "price"], ["price", "store"]]
}
```

This example has a deliberate bug: `price` fails on any order without a `discount`. It is the break used in the demo. The console's starting example is the same pipeline with the bug fixed.

| Node | Milestone | Notes |
|---|---|---|
| `source.kafka` | 2 | One per pipeline in the MVP |
| `validate` | 2 | JSON Schema |
| `filter`, `map` | 2 | CEL expressions |
| `sink.postgres` | 2 | Upsert by key |
| `sink.kafka` | 2 | At-least-once |
| `sink.s3` | 5 | Raw events for Spark |
| `aggregate` | 5 | Event-time tumbling windows |

**CEL** is the expression language because it has maintained Go and Java implementations. The control plane validates and dry-runs with the same language the runner executes. A shared fixture suite runs against both in CI. Any disagreement fails the build, because dry-run results would otherwise be misleading.

- A number written with digits only is a 64-bit integer. Any other number is a double. A number that fits neither is an error in the event, never rounded.
- One difference is known and accepted: `<` and `>` on strings order characters above U+FFFF differently in Go and Java.

Validation rejects cycles, unreachable nodes, missing sinks, invalid expressions, unknown topics and tables, and parallelism above the slots that Flink has. Those slots are shared, so a valid pipeline can still wait for another one to stop. The console then says so.

**Preview** runs the newest 200 events of the topic through the `validate`, `filter` and `map` nodes and shows what each did. It writes nothing.

### 4.2 Event identity

Every event carries Kafka headers. The payload is never modified to add them.

| Header | Meaning |
|---|---|
| `streamops-event-id` | Stable ID set by the producer. If absent, the runner derives `topic:partition:offset`. |
| `traceparent` | W3C trace context |
| `streamops-event-ts` | Business event time, used for ordering |
| `streamops-replay-id`, `streamops-replay-node` | Present only on replayed events |
| `streamops-origin`, `streamops-origin-ts` | Original `topic:partition:offset` and the time it was written, present only on replayed events |

### 4.3 Topics

For pipeline `order-pricing`, StreamOps creates:

- `order-pricing.dlq`: failed events with original key and bytes, plus error headers.
- `order-pricing.replay`: read only by this pipeline, through the same Flink source as its own topic. No other pipeline can use it as a source or sink.

Consumer groups are named `streamops.<slug>`.

### 4.4 Error handling

The runner separates two kinds of failure. Mixing them up is how DLQs fill with healthy events during an outage.

| Failure | Example | Behaviour |
|---|---|---|
| **The event is bad** | Missing field, wrong type, constraint violation | Follow the node's `onError` |
| **The system is unavailable** | Database down, timeout, broker unreachable | Retry with backoff, then fail the job and restart from checkpoint. Never sent to the DLQ. |

If a batched database write hits a constraint violation, the sink retries the rows one at a time to isolate the bad one.

`onError` has two values:

- **`dlq`** (default): divert the event and continue.
- **`fail`**: stop on it. The job restarts, reads the same event and fails again. Lag grows and the sink goes stale. This is right when skipping an event would be worse than stopping. A replayed event never stops the job: it was already skipped once, so it goes back to the DLQ.

With `fail`, the runner throws an exception containing the event ID, node and coordinates as JSON. The control plane reads it from Flink's exceptions endpoint, reads the original bytes from Kafka when you open it, and records a **blocking** failure.

### 4.5 Delivery guarantees

- **PostgreSQL sink:** at-least-once delivery into an idempotent write, so the stored result is correct after retries. Rows flush on every checkpoint.
- **Kafka sink:** at-least-once. Consumers may see duplicates and can drop them by `streamops-event-id`. It cannot divert an event that is too large for the target topic, so such an event stops the pipeline until the topic's limit is raised.
- **Order:** kept per key within a partition in normal processing. Replay breaks it, so the sink guards against it (section 5.3).

### 4.6 Lag

Flink commits Kafka offsets only when a checkpoint completes. Committed lag therefore rises and falls with the checkpoint interval on a healthy pipeline. The UI shows two values:

- **Processing lag**, from Flink's `pendingRecords` metric. Used for alerts on pipelines. The metric disappears while a job is restarting, so alerts fall back to committed lag during that time.
- **Committed lag**, from Kafka. Labelled "recovery position". This is the only lag available for consumer groups that are not Flink jobs.

## 5. Failure and replay

### 5.1 Ingestion

The control plane consumes every `.dlq` topic and upserts into `failed_events`, keyed on pipeline, original coordinates and node. It commits the Kafka offset after the database transaction. Re-reading the DLQ is therefore harmless, and the table can be rebuilt from it while records are retained.

Failures are grouped by a **fingerprint**: a hash of node, error class, and message with values removed. Payloads over 256 KB are not copied. They are fetched from Kafka on demand and shown as "expired" if retention has removed them.

### 5.2 Recovery path

| Disposition | What happened | How it is recovered |
|---|---|---|
| `dead_letter` | The event was diverted and the pipeline moved on | Deploy a fix, then replay |
| `blocking` | The job is stuck on the event | Deploy a fix; Flink re-reads the event from its checkpoint. Replaying it as well would process it twice, so the API refuses. |

### 5.3 Replay

1. **Select** failures by group, time range or individual event.
2. **Dry-run.** The control plane runs the failed payloads through the target version's validate, filter and map nodes. It reports how many would pass, be filtered, or fail again. It warns if the target version is the one that failed. Sinks are not exercised, and the UI says so. One replay holds up to 50,000 events, and says how many it left out.
3. **Produce** to the pipeline's replay topic with original key and bytes, ordered by source partition and offset, at the chosen rate. This happens only while the target version runs. Otherwise the replay waits, and says for what.
4. **Process.** The runner's Kafka source reads the replay topic next to the source topic. Only sinks downstream of `streamops-replay-node` write, so a branch that already succeeded is not repeated.
5. **Verify** each event and record its outcome.

| Outcome | Meaning | Failure becomes |
|---|---|---|
| `applied` | Written to the sink | resolved |
| `superseded` | The sink already held this event or a newer one for the same key, so nothing was overwritten | resolved |
| `filtered` | A filter dropped it, as the dry-run said | resolved |
| `failed_later` | Passed the node it failed at, then failed at a later one | resolved, and a new one is opened at the later node |
| `failed_again` | Failed at the same node | open, count increased |
| `unconfirmed` | No evidence before the timeout | as it was before the replay |
| `cancelled` | Not sent, because the replay was cancelled | as it was before the replay |

A cancelled replay stops sending. Events that were already sent still get their outcome.

An event that was fixed can be replayed again. A table then reports `superseded`. A Kafka topic gets a second copy, so it reports `applied`, and the UI warns about it first.

**How outcomes are proven.** A replay is not successful because it was sent. For PostgreSQL, the sink writes the row and a ledger entry in one transaction, and the control plane reads the ledger. For Kafka, the control plane reads the sink topic from offsets captured before the replay and looks for the replay header. An event counts as `applied` only when every sink it should reach has it. The control plane decides this once Flink has committed its position past the event, so nothing is still on its way.

The sink-side statement, run per replayed event:

```sql
WITH written AS (
    INSERT INTO orders AS o (order_id, total_cents, event_id, event_ts)
    VALUES (:'order_id', :total_cents, :'event_id', :'event_ts')
    ON CONFLICT (order_id) DO UPDATE
        SET total_cents = excluded.total_cents,
            event_id    = excluded.event_id,
            event_ts    = excluded.event_ts
        WHERE (o.event_ts, o.event_id) < (excluded.event_ts, excluded.event_id)
    RETURNING 1
)
INSERT INTO streamops_replay_ledger (replay_id, node_id, origin, event_id, outcome)
SELECT :'replay_id', 'store', :'origin', :'event_id',
       CASE WHEN EXISTS (SELECT 1 FROM written) THEN 'applied' ELSE 'superseded' END
ON CONFLICT (replay_id, node_id, origin) DO NOTHING;
```

`DO NOTHING` matters: if Flink restarts and repeats the write, the first outcome stands. Normal events use the same upsert without the ledger. The key is the origin, not the event ID, because a producer may send the same ID twice.

If the table is missing, a replayed event goes back to the DLQ with that reason. Normal events are not affected.

**Crash safety.** Producing to Kafka and updating PostgreSQL cannot be atomic. On restart, the control plane scans the replay topic for the replay ID, marks what was already sent, and continues. A duplicate send is harmless for PostgreSQL. For a Kafka sink it can produce a duplicate, which is the existing at-least-once guarantee.

**Windows (milestone 5).** A replayed event usually belongs to a window that has closed. It goes to a visible late-events count, not silently into the wrong window. The correct repair is a Spark recompute of the affected windows from raw events. The replay source must never hold back the main source's watermark.

### 5.4 Incidents

Rules run every 10 seconds. Thresholds are defaults that can be changed per pipeline.

| Signal | Condition |
|---|---|
| `job_restarting` | 2 or more restarts in 2 min |
| `job_failed` | Flink reports a terminal failure |
| `event_failures` | More than 1% of events, or 50 in 1 min |
| `lag_growing` | Lag (section 4.6) rises for 1 min and exceeds 1,000 |
| `checkpoint_failing` | 3 consecutive failures, or none completed in 5 intervals |
| `sink_stale` | Lag is above zero and not falling, and the sink wrote nothing for 60 s |
| `dependency_down` | Health probe fails 3 times |

Signals for one pipeline join its open incident. A platform-wide `dependency_down` opens one incident that links the affected pipelines, not one for each.

The timeline sorts signals by when they **happened**, and also stores when StreamOps **noticed**. The earliest event-level failure is pinned as "First failure" with links to the event, its trace and the exception.

Cause is a ranked suggestion, not a verdict. Order: dependency down, then deployment in the 5 minutes before the first failure, then a dominant failure group, then resource pressure. Each suggestion lists its evidence. With no evidence, the UI says "No likely cause found".

An incident resolves by itself after its conditions stay clear for 2 minutes. Unreplayed failures do not keep it open, but the count stays visible.

## 6. Data model

Full DDL: the [migrations](../control-plane/internal/store/migrations). Main tables:

| Table | Purpose |
|---|---|
| `pipelines`, `pipeline_versions` | Desired state; versions are immutable |
| `deployments` | One attempt to run one version |
| `operations` | Async work with idempotency keys and worker leases |
| `failed_events` | Index of the DLQ and blocking failures |
| `replays`, `replay_items` | Replay progress and one outcome per event |
| `incidents`, `incident_signals` | Append-only evidence |
| `generator_runs`, `batch_runs` | Run history |
| `users`, `audit_log` | Who did what |

Rules the database enforces itself:

- One active deployment and one active replay per pipeline.
- One open incident per cause.
- A replay cannot include another pipeline's failures.
- A blocking failure cannot enter the `replaying` state.
- Versions, signals and audit entries cannot be updated or deleted.

The demo sink is a separate database with its own role. The runner has no credentials for the control database.

```sql
-- demo sink database
CREATE TABLE orders (
    order_id     text PRIMARY KEY,
    total_cents  bigint NOT NULL,
    event_id     text NOT NULL,
    event_ts     timestamptz NOT NULL
);
CREATE TABLE streamops_replay_ledger (
    replay_id     uuid NOT NULL,
    node_id       text NOT NULL,
    origin        text NOT NULL,
    event_id      text NOT NULL,
    outcome       text NOT NULL CHECK (outcome IN ('applied', 'superseded')),
    committed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (replay_id, node_id, origin)
);
```

## 7. API

Base path `/api/v1`, JSON. [openapi.yaml](../spec/openapi.yaml) describes what is built and generates the TypeScript client and Go server types.

**Conventions**

- Changes to external systems return `202` with an operation to follow.
- Those requests require an `Idempotency-Key`. The same key and body returns the original operation. The same key with a different body returns `409`.
- Lists use `?cursor=&limit=`, with a maximum limit of 200. Kafka topics and groups are returned whole, because Kafka returns them whole.
- Errors use RFC 9457 problem details, with a stable `code` and, for pipelines, a `node_id`.
- An unreachable backend returns `503` with code `upstream_unavailable` and the name of the service.

| Method and path | Purpose |
|---|---|
| `GET /overview` | Health, throughput, lag, open incidents |
| `GET /events/stream` | Server-sent events: state changes and live counters |
| `GET /kafka/topics`, `POST /kafka/topics` | List, create |
| `GET /kafka/topics/{topic}` | Partitions, offsets, configuration |
| `GET /kafka/topics/{topic}/messages` | Read by `partition` and `offset` or `timestamp`; never joins a consumer group |
| `GET /kafka/groups`, `GET /kafka/groups/{group}` | Members, committed lag |
| `GET /pipelines`, `POST /pipelines` | List, create |
| `GET /pipelines/{id}` | Desired and observed state |
| `POST /pipelines/{id}/versions` | Save a new version |
| `POST /pipelines/validate` | Check a spec without saving |
| `POST /pipelines/preview` | Run recent events through a spec without writing anything |
| `GET /sinks/postgres/tables` | Tables, columns and keys that a sink can write to |
| `POST /pipelines/{id}/deploy` | Body: `version_id`, `allow_state_loss` |
| `POST /pipelines/{id}/stop`, `POST /pipelines/{id}/restart` | Lifecycle |
| `GET /pipelines/{id}/job` | Job graph, checkpoints, backpressure, exceptions |
| `GET /pipelines/{id}/failure-groups` | Failures by fingerprint |
| `GET /pipelines/{id}/failures` | Failures one by one, filtered by status and fingerprint |
| `GET /failures/{id}` | Payload, error, coordinates, trace, earlier replays |
| `POST /failures/discard` | Body: a selection and a required reason |
| `POST /replays` | Create a draft and run the dry-run |
| `POST /replays/{id}/start`, `POST /replays/{id}/cancel` | Control |
| `GET /pipelines/{id}/replays` | Started replays, newest first |
| `GET /replays/{id}`, `GET /replays/{id}/items` | Progress, outcomes |
| `GET /journeys?event_id=` | One event across topics, job, sink and replays; also accepts `trace_id` or `topic`, `partition` and `offset` |
| `GET /logs`, `GET /traces/{trace_id}` | Search, trace detail |
| `GET /incidents`, `GET /incidents/{id}` | List, timeline |
| `POST /incidents/{id}/acknowledge`, `POST /incidents/{id}/resolve` | Triage |
| `GET /generators`, `POST /generators`, `GET /generators/{id}`, `POST /generators/{id}/stop` | Event generator |
| `GET /operations/{id}` | Operation status |
| `GET /batch-runs`, `POST /batch-runs`, `GET /batch-runs/{id}` | Spark (milestone 5) |
| `GET /infrastructure` | Workloads in Kubernetes (milestone 6) |

Example, creating a replay:

```json
{
  "pipeline_id": "0198f3c2-7a10-7c3e-9a55-3f0f5a1b2c3d",
  "target_version_id": "0198f3d0-1b22-7e41-8c11-9d2e4f6a7b8c",
  "selection": {"fingerprints": ["b1946ac9"], "failed_before": "2026-12-27T14:10:00Z"},
  "rate_per_second": 100
}
```

```json
{
  "id": "0198f3d1-5c33-7d52-b7a2-1e3f5a7c9d0e",
  "state": "draft",
  "preflight": {
    "selected": 1204, "would_pass": 1201, "would_filter": 0, "would_fail": 3,
    "payload_expired": 0, "left_out": 0, "same_version_as_failure": false,
    "not_checked": ["store"]
  }
}
```

A selection can name fingerprints, IDs and a time range, and picks open failures unless `status` is `resolved`. It is resolved to a fixed list of events when the draft is created. Failures that arrive later are not added.

## 8. Console

| Screen | Answers | Milestone |
|---|---|---|
| Overview | Is anything wrong, and where? | 1 |
| Kafka | What is in this topic, and who is behind? | 1 |
| Pipelines | What runs, and how do I change it? | 2 |
| Pipeline (one) | Is its Flink job healthy, and where is it slow? | 2 |
| Replay | What failed, will the fix work, and did it land? | 3 |
| Incidents | What broke first, and what is the evidence? | 4 |
| Traces | Where did this event go? | 4 |
| Logs | What did the services say about it? | 4 |
| Spark | Did the batch run, and which task failed? | 5 |
| Infrastructure | Are the workloads up? Until then, Overview shows service health. | 6 |

- **Everything links.** A failed event links to its topic offset, exception, trace, logs, incident and replay. This is what replaces five dashboards.
- **URLs hold state.** Filters, selections and time ranges can be shared as links.
- **The graph is live.** The builder and the running topology are one view, with throughput, backpressure and failures on the nodes.
- **Risky actions state their effect** first: "Replay 1,201 events to `order-pricing` v4 at 100/s".
- Live updates use server-sent events. One-way traffic does not need WebSockets.

## 9. Observability

| Signal | Path |
|---|---|
| Metrics | Services expose `/metrics`; Flink uses its Prometheus reporter; Prometheus scrapes |
| Logs | JSON to stdout → Collector reads container log files → Loki |
| Traces | OTLP → Collector → Tempo |

- **Loki labels** are limited to `service` and `level`. Trace, event and pipeline IDs are structured metadata, because using them as labels would create one stream per event.
- **Trace sampling** is decided at the producer: 100% up to 200 events/s, 1% above that. The rate is set for each generator run.
- **Failures are always traced.** The runner emits a failure span even when the trace was not sampled. That trace has no upstream spans, so the UI marks it "partial" and fills the gaps from Kafka coordinates. The journey view therefore works for every failed event, whether or not it was sampled.
- **Grafana** is included with provisioned dashboards for exploring beyond the console. The console does not depend on it.

## 10. Deployment

### 10.1 Pinned versions

Checked on 27 December 2026. Every listed image has an arm64 build.

| Component | Version | Constraint |
|---|---|---|
| Kafka | 4.3.2 (KRaft) | Strimzi 1.4.0 supports 4.3.0 to 4.4.0 |
| Flink | 2.2.2, Java 17 | See D2 |
| Flink Kafka connector | 5.1.0-2.2 | |
| Spark | 4.2.1 | Base version of Spark Operator 2.6 |
| PostgreSQL | 18.7 | |
| SeaweedFS | 4.59 | See D1 |
| OTel Collector contrib | 0.167.0 | |
| Prometheus, Loki, Tempo, Grafana | 3.17.0, 3.7.11, 3.1.2, 13.4.1 | |
| Next.js, React Flow, ECharts | 16.5.3, 13.1.0, 6.1.0 | |
| franz-go, cel-go, cel-java | 1.22.5, 0.30.0, 0.16.0 | |
| Strimzi, Flink Operator, Spark Operator | 1.4.0, 1.16.1, 2.6.1 | |
| Kind node | 1.35.8 | Spark Operator 2.6 supports 1.32 to 1.35 |

### 10.2 Docker Compose (default)

`docker compose up -d` starts everything that is built. The profiles below arrive in milestones 4 and 5, and setting `COMPOSE_PROFILES` will then start less.

| Profile | Services | Memory limit |
|---|---|---|
| always on | Kafka 1024, PostgreSQL 512, JobManager 1024, TaskManager 1792, control plane 128, console 256, generator 64 | 4,800 MB |
| `obs` | Collector 256, Prometheus 512, Loki 512, Tempo 512, Grafana 256 | 2,048 MB |
| `batch` | Spark master 512, worker 2560, history server 512, SeaweedFS 512 | 4,096 MB |
| **All** | | **10,944 MB** |

Docker Desktop needs about 12 GB for the full stack and 8 GB without `batch`. These limits are estimates to confirm in each milestone.

- All published ports bind to `127.0.0.1`.
- The API checks `Host` and `Origin`, so a web page open in the same browser cannot drive it.
- Flink and Spark REST ports accept arbitrary jobs, so they stay on the internal network and are not published.
- A one-time `sink-init` container creates the demo sink database with a random password. Only Flink and the control plane can read that password.
- One TaskManager has 4 slots, shared by all pipelines. If it crashes, every pipeline restarts. Kubernetes mode gives each pipeline its own cluster.
- Spark standalone does not support cluster mode for Python, so Spark jobs are written in Java and share the runner's build.

### 10.3 Kubernetes (milestone 6)

One Helm chart installs StreamOps on Kind. Kafka is managed by Strimzi, Flink by its operator in application mode, and Spark by the Spark Operator. The control plane gets a namespaced role, not cluster-admin. Login and the viewer, operator and admin roles become mandatory here.

## 11. Repository

```text
console/         Next.js app
control-plane/   Go service and database migrations
generator/       Go event generator
jobs/            Gradle build: runner/ (Flink), later batch/ (Spark)
spec/            OpenAPI, and expression and schema fixtures shared by Go and Java
compose.yaml     The whole stack
deploy/          Sink database setup; test/ (integration stack, pipeline failure checks); later helm/
site/            Marketing site
e2e/             Core-loop tests against the real stack
docs/
```

**Testing**

- Unit tests for the reconciler, fingerprints, outcomes and incident rules, using fake adapters.
- Integration tests against real Kafka and PostgreSQL containers.
- [pipelines.py](../deploy/test/pipelines.py) kills the TaskManager, the JobManager and the control plane in a running stack, and then counts every order.
- [replay.py](../deploy/test/replay.py) runs the example in 4.1 from its first failure to a proven replay, and kills the control plane and the TaskManager in the middle of it.
- One end-to-end test runs the core loop from generator to verified replay. It must pass before a milestone closes.
- Crash tests stop the reconciler at random points of a deploy, against a simulated Flink, and check that exactly one job is left. The same test kills the control plane at random points of a replay, against a real Kafka and PostgreSQL.

## 12. Implementation plan

Each milestone ends with something that can be demonstrated.

### Milestone 1: Kafka and the control plane (built)

- Compose core, migrations, OpenAPI, operations worker, SSE.
- Topic, message and consumer group views. Generator with a seed and malformed ratio.
- Overview with service health.

**Done when:** from a clean clone, `docker compose up -d` works. A user starts 10,000 orders in the UI, watches the count rise, and opens a malformed one. Stopping Kafka shows it as down without breaking the page.

### Milestone 2: Pipelines on Flink (built)

- Spec validation, CEL in Go and Java, shared fixtures.
- Runner with validate, filter, map, PostgreSQL and Kafka sinks, and DLQ output.
- Reconciler, deploy, stop, upgrade. Pipeline builder and Flink views.

**Done when:** a pipeline built in the UI writes orders to PostgreSQL. Killing the TaskManager mid-run loses nothing. An upgrade resumes from its savepoint. Killing the control plane mid-deploy leaves exactly one job.

### Milestone 3: Failures and replay (built)

- DLQ ingestion, blocking failures, grouping, failure detail.
- Dry-run, replay, ledger, verification, cancel and resume.

**Done when:** the example pipeline in 4.1 fails on every order without a discount. The user finds the group, deploys a fix, dry-runs it, and replays. Every event has a proven outcome, and the sink matches the generator's expected totals. Replaying twice changes nothing.

### Milestone 4: Observability and incidents (MVP complete)

- Collector, Loki, Tempo, Prometheus, Grafana. Trace propagation through Flink.
- Journey, trace and log views. Incident rules, timeline, suggested cause.

**Done when:** with `onError: fail`, one bad event stops the pipeline. Within 30 seconds an incident opens and pins the exact event as the first failure. Growing lag and the stale sink join its timeline as they occur. Deploying the fix resolves it.

### Milestone 5: Spark and the lake

- `sink.s3`, SeaweedFS, windowed aggregates.
- Spark reconciliation job that recomputes windows from raw events. Spark views.

**Done when:** a replay that touches closed windows is repaired by a Spark run, and the result matches a clean computation.

### Milestone 6: Kubernetes

- Helm chart, operators, `Runtime` for Kubernetes, login and roles, workload views.

**Done when:** the milestone 4 end-to-end test passes unchanged on Kind.

### Milestone 7: Faults and benchmarks

- Toxiproxy between Flink and its sinks; scripted scenarios for outage, slow sink, crash and bad deploy.
- Published benchmark results for the targets in 2.4.

**Done when:** every scenario is detected, attributed and recovered with no data loss, and the numbers can be reproduced with one command.

## 13. Risks to test early

These are assumptions, not verified facts. Each gets a short experiment at the start of its milestone.

| Risk | Milestone | Fallback |
|---|---|---|
| Spans from Flink operators slow processing | 4 | Lower sampling; keep failure spans |
| Collector cannot read container logs on Docker Desktop | 4 | Docker's `fluentd` log driver to the Collector |
| SeaweedFS has S3 gaps with Flink or Spark | 5 | Another S3 server; keep checkpoints on a volume |
| The full stack does not fit in 12 GB | 4, 5 | Run `obs` and `batch` separately |
