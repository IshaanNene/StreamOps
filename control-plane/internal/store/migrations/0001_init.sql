-- StreamOps control-plane schema (PostgreSQL 18).
-- Described in docs/SPEC.md section 6. Applied migrations are never edited: add
-- a new file. The runner wraps each file in a transaction.
--
-- This database holds desired state, history and evidence. Live state (lag,
-- job status, checkpoints) is always read from Kafka, Flink or Spark.

CREATE TABLE users (
    id          uuid PRIMARY KEY DEFAULT uuidv7(),
    handle      text NOT NULL UNIQUE,
    role        text NOT NULL CHECK (role IN ('viewer', 'operator', 'admin')),
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------- pipelines

CREATE TABLE pipelines (
    id             uuid PRIMARY KEY DEFAULT uuidv7(),
    -- Used in topic names, consumer groups and Kubernetes object names.
    slug           text NOT NULL UNIQUE CHECK (slug ~ '^[a-z][a-z0-9-]{1,38}[a-z0-9]$'),
    name           text NOT NULL,
    desired_state  text NOT NULL DEFAULT 'stopped'
                   CHECK (desired_state IN ('running', 'stopped')),
    created_by     uuid NOT NULL REFERENCES users (id),
    created_at     timestamptz NOT NULL DEFAULT now(),
    archived_at    timestamptz
);

-- Immutable: a fix is always a new version.
CREATE TABLE pipeline_versions (
    id           uuid PRIMARY KEY DEFAULT uuidv7(),
    pipeline_id  uuid NOT NULL REFERENCES pipelines (id),
    version      integer NOT NULL CHECK (version > 0),
    spec         jsonb NOT NULL,
    spec_sha256  bytea NOT NULL CHECK (octet_length(spec_sha256) = 32),
    note         text NOT NULL DEFAULT '',
    created_by   uuid NOT NULL REFERENCES users (id),
    created_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (pipeline_id, version),
    UNIQUE (id, pipeline_id)
);

CREATE FUNCTION reject_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only', TG_TABLE_NAME;
END $$;

CREATE TRIGGER pipeline_versions_immutable
    BEFORE UPDATE OR DELETE ON pipeline_versions
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();

ALTER TABLE pipelines
    ADD COLUMN desired_version_id uuid,
    ADD FOREIGN KEY (desired_version_id, id) REFERENCES pipeline_versions (id, pipeline_id),
    ADD CHECK (desired_state = 'stopped' OR desired_version_id IS NOT NULL);

-- One row per attempt to run one version.
CREATE TABLE deployments (
    id              uuid PRIMARY KEY DEFAULT uuidv7(),
    pipeline_id     uuid NOT NULL REFERENCES pipelines (id),
    version_id      uuid NOT NULL,
    state           text NOT NULL DEFAULT 'pending' CHECK (state IN
                    ('pending', 'starting', 'running', 'failing', 'stopping', 'stopped', 'failed')),
    runtime         text NOT NULL CHECK (runtime IN ('compose', 'kubernetes')),
    -- Assigned before submission, so a retried submit cannot start a second job.
    flink_job_id    text NOT NULL UNIQUE CHECK (flink_job_id ~ '^[0-9a-f]{32}$'),
    restored_from   text,
    final_snapshot  text,
    error           text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    started_at      timestamptz,
    ended_at        timestamptz,
    FOREIGN KEY (version_id, pipeline_id) REFERENCES pipeline_versions (id, pipeline_id),
    CHECK ((state IN ('stopped', 'failed')) = (ended_at IS NOT NULL))
);

-- A pipeline never has two jobs consuming at once. 'pending' is excluded so the
-- next version can queue while the current one drains.
CREATE UNIQUE INDEX deployments_one_active ON deployments (pipeline_id)
    WHERE state IN ('starting', 'running', 'failing', 'stopping');
CREATE INDEX deployments_history ON deployments (pipeline_id, created_at DESC);

-- --------------------------------------------------------------- operations

-- Every mutation that touches an external system runs as an operation.
CREATE TABLE operations (
    id               uuid PRIMARY KEY DEFAULT uuidv7(),
    kind             text NOT NULL,
    target_type      text NOT NULL,
    target_id        text NOT NULL,
    state            text NOT NULL DEFAULT 'queued'
                     CHECK (state IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
    idempotency_key  text NOT NULL,
    request_sha256   bytea NOT NULL,
    request          jsonb NOT NULL,
    result           jsonb,
    error            jsonb,
    attempts         integer NOT NULL DEFAULT 0,
    -- While running: when a dead worker's claim expires. While queued: earliest retry.
    lease_until      timestamptz,
    requested_by     uuid NOT NULL REFERENCES users (id),
    created_at       timestamptz NOT NULL DEFAULT now(),
    finished_at      timestamptz,
    UNIQUE (requested_by, idempotency_key)
);
CREATE INDEX operations_runnable ON operations (created_at)
    WHERE state IN ('queued', 'running');

-- -------------------------------------------------------- failures and replay

CREATE TABLE failed_events (
    id                uuid PRIMARY KEY DEFAULT uuidv7(),
    pipeline_id       uuid NOT NULL REFERENCES pipelines (id),
    first_version_id  uuid NOT NULL,
    last_version_id   uuid NOT NULL,
    node_id           text NOT NULL,
    -- 'dead_letter': diverted, the pipeline moved on; recover by replay.
    -- 'blocking': the job is stuck on it; recover by deploying a fix, never replay.
    disposition       text NOT NULL CHECK (disposition IN ('dead_letter', 'blocking')),
    status            text NOT NULL DEFAULT 'open'
                      CHECK (status IN ('open', 'replaying', 'resolved', 'discarded')),
    event_id          text NOT NULL,
    trace_id          text CHECK (trace_id ~ '^[0-9a-f]{32}$'),
    -- Coordinates of the original record, never of its DLQ or replay copy.
    source_topic      text NOT NULL,
    source_partition  integer NOT NULL,
    source_offset     bigint NOT NULL,
    source_ts         timestamptz NOT NULL,
    key               bytea,
    -- NULL when over the inline limit or a tombstone; see payload_size.
    payload           bytea,
    payload_size      integer,
    headers           jsonb NOT NULL DEFAULT '[]',
    error_class       text NOT NULL,
    error_message     text NOT NULL,
    fingerprint       text NOT NULL,
    failure_count     integer NOT NULL DEFAULT 1,
    first_failed_at   timestamptz NOT NULL,
    last_failed_at    timestamptz NOT NULL,
    resolved_at       timestamptz,
    FOREIGN KEY (first_version_id, pipeline_id) REFERENCES pipeline_versions (id, pipeline_id),
    FOREIGN KEY (last_version_id, pipeline_id) REFERENCES pipeline_versions (id, pipeline_id),
    CHECK (disposition = 'dead_letter' OR status <> 'replaying'),
    UNIQUE (id, pipeline_id),
    -- Makes DLQ ingestion idempotent. One event can fail in two branches.
    UNIQUE (pipeline_id, source_topic, source_partition, source_offset, node_id)
);
CREATE INDEX failed_events_groups ON failed_events (pipeline_id, status, fingerprint, last_failed_at DESC);
CREATE INDEX failed_events_event ON failed_events (event_id);
CREATE INDEX failed_events_trace ON failed_events (trace_id) WHERE trace_id IS NOT NULL;

CREATE TABLE replays (
    id                 uuid PRIMARY KEY DEFAULT uuidv7(),
    pipeline_id        uuid NOT NULL REFERENCES pipelines (id),
    target_version_id  uuid NOT NULL,
    state              text NOT NULL DEFAULT 'draft' CHECK (state IN
                       ('draft', 'producing', 'verifying', 'completed', 'cancelled', 'failed')),
    selection          jsonb NOT NULL,
    preflight          jsonb,
    rate_per_second    integer NOT NULL DEFAULT 100 CHECK (rate_per_second BETWEEN 1 AND 10000),
    -- Sink topic end offsets captured before producing; verification reads from here.
    sink_offsets       jsonb,
    requested_by       uuid NOT NULL REFERENCES users (id),
    created_at         timestamptz NOT NULL DEFAULT now(),
    started_at         timestamptz,
    ended_at           timestamptz,
    FOREIGN KEY (target_version_id, pipeline_id) REFERENCES pipeline_versions (id, pipeline_id),
    UNIQUE (id, pipeline_id)
);
CREATE UNIQUE INDEX replays_one_active ON replays (pipeline_id)
    WHERE state IN ('producing', 'verifying');

CREATE TABLE replay_items (
    replay_id         uuid NOT NULL,
    failed_event_id   uuid NOT NULL,
    pipeline_id       uuid NOT NULL,
    state             text NOT NULL DEFAULT 'queued' CHECK (state IN
                      ('queued', 'produced', 'applied', 'superseded', 'failed_again',
                       'unconfirmed', 'cancelled')),
    replay_partition  integer,
    replay_offset     bigint,
    updated_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (replay_id, failed_event_id),
    FOREIGN KEY (replay_id, pipeline_id) REFERENCES replays (id, pipeline_id) ON DELETE CASCADE,
    FOREIGN KEY (failed_event_id, pipeline_id) REFERENCES failed_events (id, pipeline_id)
);
CREATE INDEX replay_items_event ON replay_items (failed_event_id);

-- ---------------------------------------------------------------- incidents

CREATE TABLE incidents (
    id                 uuid PRIMARY KEY DEFAULT uuidv7(),
    pipeline_id        uuid REFERENCES pipelines (id),   -- NULL: platform-wide
    dedup_key          text NOT NULL,
    severity           text NOT NULL CHECK (severity IN ('warning', 'critical')),
    state              text NOT NULL DEFAULT 'open'
                       CHECK (state IN ('open', 'acknowledged', 'resolved')),
    title              text NOT NULL,
    opened_at          timestamptz NOT NULL,
    acknowledged_by    uuid REFERENCES users (id),
    resolved_at        timestamptz,
    resolution         text CHECK (resolution IN ('auto', 'manual')),
    CHECK ((state = 'resolved') = (resolved_at IS NOT NULL))
);
CREATE UNIQUE INDEX incidents_one_open ON incidents (dedup_key) WHERE state <> 'resolved';

-- Append-only evidence. The timeline is these rows ordered by occurred_at.
CREATE TABLE incident_signals (
    id            uuid PRIMARY KEY DEFAULT uuidv7(),
    incident_id   uuid NOT NULL REFERENCES incidents (id),
    kind          text NOT NULL,
    source        text NOT NULL CHECK (source IN
                  ('kafka', 'flink', 'spark', 'sink', 'platform', 'user')),
    occurred_at   timestamptz NOT NULL,   -- when it happened
    observed_at   timestamptz NOT NULL,   -- when StreamOps saw it
    summary       text NOT NULL,
    -- Links to proof: topic/partition/offset, trace_id, job id, checkpoint id.
    evidence      jsonb NOT NULL DEFAULT '{}'
);
CREATE INDEX incident_signals_timeline ON incident_signals (incident_id, occurred_at);
CREATE TRIGGER incident_signals_append_only
    BEFORE UPDATE OR DELETE ON incident_signals
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();

-- ------------------------------------------------------ generators and batch

CREATE TABLE generator_runs (
    id           uuid PRIMARY KEY DEFAULT uuidv7(),
    config       jsonb NOT NULL,
    seed         bigint NOT NULL,          -- same seed and config, same events
    state        text NOT NULL DEFAULT 'starting'
                 CHECK (state IN ('starting', 'running', 'completed', 'stopped', 'failed')),
    produced     bigint NOT NULL DEFAULT 0,   -- acknowledged by Kafka
    malformed    bigint NOT NULL DEFAULT 0,
    error        text,
    started_by   uuid NOT NULL REFERENCES users (id),
    started_at   timestamptz NOT NULL DEFAULT now(),
    ended_at     timestamptz
);

CREATE TABLE batch_runs (
    id            uuid PRIMARY KEY DEFAULT uuidv7(),
    job           text NOT NULL,
    params        jsonb NOT NULL DEFAULT '{}',
    state         text NOT NULL DEFAULT 'queued' CHECK (state IN
                  ('queued', 'submitted', 'running', 'succeeded', 'failed', 'cancelled')),
    spark_app_id  text UNIQUE,
    driver_id     text,
    result        jsonb,
    error         text,
    requested_by  uuid NOT NULL REFERENCES users (id),
    created_at    timestamptz NOT NULL DEFAULT now(),
    ended_at      timestamptz
);

-- -------------------------------------------------------------------- audit

CREATE TABLE audit_log (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    at           timestamptz NOT NULL DEFAULT now(),
    actor_id     uuid NOT NULL REFERENCES users (id),
    action       text NOT NULL,
    target_type  text NOT NULL,
    target_id    text NOT NULL,
    detail       jsonb NOT NULL DEFAULT '{}'
);
CREATE INDEX audit_log_target ON audit_log (target_type, target_id, at DESC);
CREATE TRIGGER audit_log_append_only
    BEFORE UPDATE OR DELETE ON audit_log
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();

INSERT INTO users (handle, role) VALUES ('local', 'admin'), ('system', 'admin');
