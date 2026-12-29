#!/bin/sh
# Creates the demo sink: a database that pipelines write to, with its own role and
# a random password, so the runner never holds the control database's. Safe to
# run again. It runs on every start, because an existing volume has no sink yet.
set -eu
secret=/run/sink/password
if [ ! -s "$secret" ]; then
  head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' > "$secret.new"
  chmod 444 "$secret.new"
  mv "$secret.new" "$secret"
fi
psql -v ON_ERROR_STOP=1 -q -v pass="$(cat "$secret")" <<'SQL'
SELECT 'CREATE ROLE sink LOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'sink') \gexec
ALTER ROLE sink PASSWORD :'pass';
SELECT 'CREATE DATABASE sink OWNER sink' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'sink') \gexec
REVOKE CONNECT ON DATABASE streamops FROM PUBLIC;
\connect sink
SET ROLE sink;
CREATE TABLE IF NOT EXISTS orders (
    order_id     text PRIMARY KEY,
    total_cents  bigint NOT NULL,
    event_id     text NOT NULL,
    event_ts     timestamptz NOT NULL
);
-- What became of each replayed event at each sink node. Written in the same
-- transaction as the row, so the two always agree. A database of your own needs
-- this table as well before events can be replayed into it.
CREATE TABLE IF NOT EXISTS streamops_replay_ledger (
    replay_id     uuid NOT NULL,
    node_id       text NOT NULL,
    origin        text NOT NULL, -- the original event, as topic:partition:offset
    event_id      text NOT NULL,
    outcome       text NOT NULL CHECK (outcome IN ('applied', 'superseded')),
    committed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (replay_id, node_id, origin)
);
-- Volumes from before replays existed have an earlier form, which nothing wrote to.
SELECT 'ALTER TABLE streamops_replay_ledger ADD COLUMN node_id text NOT NULL, ADD COLUMN origin text NOT NULL,
    DROP CONSTRAINT streamops_replay_ledger_pkey, ADD PRIMARY KEY (replay_id, node_id, origin)'
WHERE NOT EXISTS (SELECT FROM information_schema.columns WHERE table_name = 'streamops_replay_ledger' AND column_name = 'node_id') \gexec
SQL
