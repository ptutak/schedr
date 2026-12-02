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
