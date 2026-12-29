-- What collecting failures and following a replay have to remember.

ALTER TABLE failed_events
    -- Where the failed copy is, for payloads too large to keep here.
    ADD COLUMN dlq_partition   integer,
    ADD COLUMN dlq_offset      bigint,
    ADD COLUMN discard_reason  text;
CREATE INDEX failed_events_newest ON failed_events (pipeline_id, last_failed_at DESC, id DESC);

ALTER TABLE replays
    ADD COLUMN cancelled_at  timestamptz,
    -- Why it is not moving, in words for the console.
    ADD COLUMN waiting_for   text;
CREATE INDEX replays_newest ON replays (pipeline_id, id DESC);

ALTER TABLE replay_items
    -- The order of sending: by source partition and offset.
    ADD COLUMN position  integer NOT NULL,
    -- The sinks that the dry run says it will reach. None if a filter drops it.
    ADD COLUMN sinks     text[] NOT NULL DEFAULT '{}',
    -- The Kafka sinks where it has been seen.
    ADD COLUMN landed    text[] NOT NULL DEFAULT '{}',
    ADD COLUMN error     text,
    DROP CONSTRAINT replay_items_state_check,
    ADD CONSTRAINT replay_items_state_check CHECK (state IN
        ('queued', 'produced', 'applied', 'superseded', 'filtered', 'failed_again',
         'failed_later', 'unconfirmed', 'cancelled'));
CREATE UNIQUE INDEX replay_items_order ON replay_items (replay_id, position);
CREATE INDEX replay_items_states ON replay_items (replay_id, state, position);
