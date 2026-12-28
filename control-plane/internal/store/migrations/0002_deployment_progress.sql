-- What the reconciler has to remember between steps, so that a control plane
-- that is killed halfway carries on where it was.
ALTER TABLE deployments
    ADD COLUMN state_at         timestamptz NOT NULL DEFAULT now(),
    -- The newest snapshot Flink reported. Used if the job disappears or cannot take a savepoint.
    ADD COLUMN last_checkpoint  text,
    -- Chosen before the savepoint is requested, so asking twice takes only one.
    ADD COLUMN stop_trigger     text CHECK (stop_trigger ~ '^[0-9a-f]{32}$'),
    -- Resume from committed Kafka offsets, because the snapshot is gone or was given up.
    ADD COLUMN skip_snapshot    boolean NOT NULL DEFAULT false;

-- At most one next deployment waits behind the active one.
CREATE UNIQUE INDEX deployments_one_pending ON deployments (pipeline_id) WHERE state = 'pending';
