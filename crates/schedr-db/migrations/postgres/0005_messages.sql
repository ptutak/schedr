-- Messages this deployment sends to others (decision 543, decision notes 66 and 67): an event
-- under its own name in an envelope (`id`, its envelope ID), waiting until a postman acks it,
-- each message once every destination of its round took it. No destinations here: the postman
-- computes them at each gather. `next_try_at` lets a message a destination didn't take wait its
-- turn while newer ones are fetched past it; `tries` doubles its wait. Gone once acked, at the
-- age cap ([messages] outbox_max_age), and counted against [messages] outbox_max.
CREATE TABLE outbox (
    id           UUID PRIMARY KEY,
    name         TEXT NOT NULL,
    key          TEXT NOT NULL,
    data         JSONB NOT NULL,
    at           TIMESTAMPTZ NOT NULL,
    sent_at      TIMESTAMPTZ NOT NULL,
    sent_by      TEXT NOT NULL,
    -- The client's `Idempotency-Key`: sent again by the same sender, it is this message.
    request_key  TEXT,
    tries        INTEGER NOT NULL DEFAULT 0,
    next_try_at  TIMESTAMPTZ NOT NULL
);
CREATE INDEX outbox_due ON outbox (next_try_at);
CREATE INDEX outbox_sent ON outbox (sent_at, id);
CREATE UNIQUE INDEX outbox_by_request ON outbox (sent_by, request_key)
    WHERE request_key IS NOT NULL;

-- The postmen fetching this outbox (decision note 80), a row per postman id: the lease on this
-- source held by one of its copies (`holder`, the copy's UUID) until `held_until`, so copies of
-- one postman split their sources, for the work only (a message two copies deliver is stored
-- once); and what the postman said of itself at its latest fetch, taken or not: its federation
-- and version.
CREATE TABLE postman_leases (
    postman      TEXT PRIMARY KEY,
    holder       TEXT NOT NULL,
    held_until   TIMESTAMPTZ NOT NULL,
    federation   TEXT,
    version      TEXT NOT NULL,
    seen_at      TIMESTAMPTZ NOT NULL
);
-- Postmen not seen for long are forgotten at each fetch.
CREATE INDEX postman_leases_seen ON postman_leases (seen_at);

-- Each copy's latest report of its postman (decision notes 90, 94 and 95): what it serves, its
-- buses, trusted peers, each deployment's listening and the last hour's counts, as JSON, for the
-- Deployments page; a copy not heard from for long is forgotten when a report comes.
CREATE TABLE postman_reports (
    postman      TEXT NOT NULL,
    copy         TEXT NOT NULL,
    report       TEXT NOT NULL,
    received_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (postman, copy)
);
CREATE INDEX postman_reports_received ON postman_reports (received_at);

-- Where an event came from (decision notes 57 and 65): `local`, posted in this deployment, set by
-- the code that stores it and never from a message's headers; a message's federation (set only
-- when its signature verified, or by its own federation's postman) and sender; its envelope ID,
-- each envelope stored once (decision 543: the postman's copies dropped).
ALTER TABLE named_events ADD COLUMN local BOOLEAN NOT NULL DEFAULT true;
ALTER TABLE named_events ADD COLUMN federation TEXT;
ALTER TABLE named_events ADD COLUMN sender TEXT;
ALTER TABLE named_events ADD COLUMN envelope_id UUID;
CREATE UNIQUE INDEX named_events_by_envelope ON named_events (envelope_id)
    WHERE envelope_id IS NOT NULL;

-- Event names are ASCII (decision note 60): compared as bytes, whatever the database's locale,
-- so a prefix's range is exact and its index serves it (decision note 77; a locale ignoring
-- punctuation read `orders.paid` as past `orders/`). "C" is built into every Postgres. Set before
-- the indexes on it are made, and on the new columns where they are created.
ALTER TABLE named_events ALTER COLUMN name TYPE TEXT COLLATE "C";

-- From this deployment's side (decision note 75): posted here, or a message of the delivering
-- postman's own federation (`messages=OWN`). The inbox sets it for each message.
ALTER TABLE named_events ADD COLUMN own BOOLEAN NOT NULL DEFAULT TRUE;
-- A verified message (with a federation and a sender, decision note 75) stored once per name,
-- federation, sender and key (decision note 57): a sender's repeats dropped, two senders' copies
-- each kept. Local events and unverified messages are kept as today, the inbox's copies dropped
-- by envelope ID.
CREATE UNIQUE INDEX named_events_one_per_sender ON named_events (name, federation, sender, key)
    WHERE sender IS NOT NULL;
-- The inbox's caps per name and sender (decision note 58): its oldest first.
CREATE INDEX named_events_by_sender
    ON named_events (name, federation, sender, posted_at, id) WHERE NOT local;

-- What a trigger found, by name too (decision 354, decision note 57: one run per name and key):
-- a prefix trigger's `orders.paid` and `orders.refunded` of one key are two events; a generator
-- trigger's events have no name ('').
ALTER TABLE events ADD COLUMN name TEXT COLLATE "C" NOT NULL DEFAULT '';
-- Where it came from, a message's federation, sender and own (decision note 75), as its run got
-- it: a run of it again keeps it (Grok's review of M5.4c). None for one posted here, or found.
ALTER TABLE events ADD COLUMN message JSONB;
ALTER TABLE events DROP CONSTRAINT events_pkey;
ALTER TABLE events ADD PRIMARY KEY (dag_id, name, key);
-- Listed newest first, then by key and name (a prefix trigger's names of one key).
DROP INDEX events_newest;
CREATE INDEX events_newest ON events (dag_id, received_at DESC, key, name);
-- The events an `EventNamed` trigger stored before this migration are named by its trigger's
-- name (stored with it since 0002); a trigger function's have none.
UPDATE events SET name = COALESCE((SELECT t.event_name FROM dag_triggers t
    WHERE t.dag_id = events.dag_id), '') WHERE name = '';

-- What each DAG listens to and which messages it takes (decision notes 54 and 72): a row per
-- `EventNamed` of its current version, its trigger's and its wait steps', written when it is
-- parsed; a removed DAG has none. The inbox stores a message only when some row takes it.
CREATE TABLE event_listeners (
    dag_id       TEXT NOT NULL REFERENCES dags (dag_id) ON DELETE CASCADE,
    -- A name, or a prefix ending with `.`.
    listened     TEXT COLLATE "C" NOT NULL,
    -- `messages=` as DAG JSON (`["trusted"]`, `[]`, ...).
    messages     JSONB NOT NULL
);
CREATE INDEX event_listeners_of_dag ON event_listeners (dag_id);
