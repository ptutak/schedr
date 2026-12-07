-- Parcels (decision 549, decision notes 101 and 102): addressed data between deployments,
-- confirmed and resent, beside the events' sent-and-forgotten messages.

-- The Parcels this deployment sent, a row each, until its sender lets it go: the receipt its
-- sender waits for (`awaits`: `delivered` or `read`) stops its repeats, as its deadline does
-- (decision note 101: the node's `max_wait` end, or `[messages] outbox_max_age` from sending).
-- `next_try_at` is its next repeat (the whole Parcel before `delivered`, a probe after), none
-- once it repeats no more. A reply (`in_reply_to` set, no `depot`) goes to the answered
-- Parcel's ID. Kept past its deadline while its run lives, for its reply box; then forgotten.
CREATE TABLE parcels_out (
    id             UUID PRIMARY KEY,
    to_federation  TEXT NOT NULL,
    to_sender      TEXT NOT NULL,
    -- None for a reply.
    depot          TEXT COLLATE "C",
    key            TEXT,
    in_reply_to    UUID,
    data           JSONB NOT NULL,
    sent_at        TIMESTAMPTZ NOT NULL,
    deadline       TIMESTAMPTZ NOT NULL,
    -- Who sent it, as `outbox.sent_by` (a user, or `task:<run>/<task>[/<map index>]`).
    sent_by        TEXT NOT NULL,
    -- The run whose reply box it opens; none for one sent by a person or an API user.
    run_id         UUID,
    awaits         TEXT NOT NULL CHECK (awaits IN ('delivered', 'read')),
    -- `sending` until a `delivered` receipt; then `delivered`, `read` or `expired`.
    state          TEXT NOT NULL CHECK (state IN ('sending', 'delivered', 'partly_read', 'read', 'expired')),
    tries          INTEGER NOT NULL DEFAULT 0,
    next_try_at    TIMESTAMPTZ,
    -- The client's `Idempotency-Key`: sent again by the same sender, it is this Parcel.
    request_key    TEXT
);
CREATE INDEX parcels_out_due ON parcels_out (next_try_at) WHERE next_try_at IS NOT NULL;
CREATE INDEX parcels_out_of_run ON parcels_out (run_id) WHERE run_id IS NOT NULL;
CREATE INDEX parcels_out_deadline ON parcels_out (deadline);
CREATE INDEX parcels_out_repeating ON parcels_out (deadline) WHERE next_try_at IS NOT NULL;
CREATE UNIQUE INDEX parcels_out_by_request ON parcels_out (sent_by, request_key)
    WHERE request_key IS NOT NULL;

-- What came back about a sent Parcel (decision 549, decision note 104): receipts (`delivered`,
-- `read`, `expired`) and hints (`not_here`, `full`), each with who said it and when, shown on its
-- run. A receipt is kept once per deployment (`federation`, `sender`) and DAG (`dag`, the copy
-- it concerns; '' for none), a hint once per postman, its latest; only the first of a kind moves
-- the Parcel.
CREATE TABLE parcel_receipts (
    parcel_id   UUID NOT NULL REFERENCES parcels_out (id) ON DELETE CASCADE,
    said        TEXT NOT NULL
        CHECK (said IN ('delivered', 'partly_read', 'read', 'expired', 'not_here', 'full')),
    -- Why, for an `expired` (`aged`, `returned`) or a hint.
    reason      TEXT,
    federation  TEXT NOT NULL,
    sender      TEXT NOT NULL,
    dag         TEXT NOT NULL DEFAULT '',
    postman     TEXT NOT NULL,
    at          TIMESTAMPTZ NOT NULL
);
CREATE INDEX parcel_receipts_of ON parcel_receipts (parcel_id, at);
CREATE UNIQUE INDEX parcel_receipts_once ON parcel_receipts (parcel_id, said, federation, sender, dag)
    WHERE said IN ('delivered', 'partly_read', 'read', 'expired');
CREATE UNIQUE INDEX parcel_hints_latest ON parcel_receipts (parcel_id, said, postman)
    WHERE said IN ('not_here', 'full');

-- The Parcels this deployment received, a row each, stored once by ID: in a depot (`depot`),
-- or a reply in the reply box of the Parcel it answers (`reply_to`, one of `parcels_out`). Its
-- copies, one per DAG reading it then, are `parcel_copies`; its state follows them by
-- `read_by` (decision note 104). Once every copy is read or expired its data is cleared and the
-- row kept until its sender's deadline and a margin for clock skew (`keep_until`, decision note
-- 101): a late repeat is answered with its state.
CREATE TABLE depot_parcels (
    id              UUID NOT NULL,
    depot           TEXT COLLATE "C",
    reply_to        UUID,
    from_federation TEXT NOT NULL,
    from_sender     TEXT NOT NULL,
    own             BOOLEAN NOT NULL,
    key             TEXT,
    in_reply_to     UUID,
    data            JSONB,
    received_at     TIMESTAMPTZ NOT NULL,
    deadline        TIMESTAMPTZ NOT NULL,
    keep_until      TIMESTAMPTZ NOT NULL,
    -- `all`: read once every counted copy is; `at_least_one`: once one is
    -- (`parcels/depots/read-by`).
    read_by         TEXT NOT NULL CHECK (read_by IN ('all', 'at_least_one')),
    CHECK ((depot IS NULL) <> (reply_to IS NULL)),
    -- Once per sender and ID (decision note 110): another sender's of the same ID is another.
    PRIMARY KEY (from_federation, from_sender, id)
);
CREATE INDEX depot_parcels_replies ON depot_parcels (reply_to) WHERE reply_to IS NOT NULL;
CREATE INDEX depot_parcels_kept ON depot_parcels (keep_until);
-- A reply from the API names the ID alone (decision note 110).
CREATE INDEX depot_parcels_id ON depot_parcels (id);

-- A DAG's copy of a Parcel (decision notes 104 and 106): `waiting` while its DAG holds its cap
-- of that sender, promoted to `unread` as room frees; `held` by a run (`held_by`) until it
-- settles it, then `read`; or `expired` (`aged` unread or waiting past the inbox's age, or
-- `returned` too many times). Its depot and sender kept here for the cap and the readers.
CREATE TABLE parcel_copies (
    parcel_id       UUID NOT NULL,
    dag_id          TEXT NOT NULL,
    depot           TEXT COLLATE "C",
    from_federation TEXT NOT NULL,
    from_sender     TEXT NOT NULL,
    received_at     TIMESTAMPTZ NOT NULL,
    state           TEXT NOT NULL
        CHECK (state IN ('waiting', 'unread', 'held', 'read', 'expired')),
    expired_why     TEXT CHECK (expired_why IN ('aged', 'returned')),
    held_by         UUID,
    -- The step that settles it, when its reader named one (`settled_by=`).
    settled_by      TEXT,
    returns         INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (from_federation, from_sender, parcel_id, dag_id),
    FOREIGN KEY (from_federation, from_sender, parcel_id)
        REFERENCES depot_parcels (from_federation, from_sender, id) ON DELETE CASCADE
);
CREATE INDEX parcel_copies_open ON parcel_copies (depot, dag_id, from_federation, from_sender)
    WHERE state IN ('unread', 'held');
CREATE INDEX parcel_copies_unread ON parcel_copies (received_at)
    WHERE state IN ('waiting', 'unread');
CREATE INDEX parcel_copies_waiting
    ON parcel_copies (depot, dag_id, from_federation, from_sender, received_at)
    WHERE state = 'waiting';
CREATE INDEX parcel_copies_held ON parcel_copies (held_by) WHERE held_by IS NOT NULL;

-- The depots each DAG reads, one reader per depot in a DAG (decision note 104), the senders it
-- accepts and its depot's read rule: a row per reader of its current version, written when it
-- is parsed, as `event_listeners` is; a removed DAG has none. A depot stores a Parcel only when
-- some row accepts its sender, a copy for each such DAG.
CREATE TABLE depot_readers (
    dag_id   TEXT NOT NULL REFERENCES dags (dag_id) ON DELETE CASCADE,
    depot    TEXT COLLATE "C" NOT NULL,
    -- The sender forms as DAG JSON (`["acme-us/prod-us", "*/*"]`).
    senders  JSONB NOT NULL,
    read_by  TEXT NOT NULL DEFAULT 'all' CHECK (read_by IN ('all', 'at_least_one')),
    PRIMARY KEY (dag_id, depot)
);
CREATE INDEX depot_readers_depot ON depot_readers (depot);
