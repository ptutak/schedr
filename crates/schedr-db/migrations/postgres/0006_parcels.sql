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
    state          TEXT NOT NULL CHECK (state IN ('sending', 'delivered', 'partly_read', 'partly_read_final', 'read', 'expired')),
    -- Every bus of its postman took it (B340, decision note 119): until then it is handed out
    -- whole, its receipt or not.
    carried        BOOLEAN NOT NULL DEFAULT FALSE,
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
        CHECK (said IN ('delivered', 'partly_read', 'partly_read_final', 'read', 'expired',
            'not_here', 'full')),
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
    WHERE said IN ('delivered', 'partly_read', 'partly_read_final', 'read', 'expired');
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
    -- The run whose end settles it: the holding step's, or the run holding it (a trigger's).
    held_run        UUID,
    -- A reply's: the run whose reply box it is in, written as it is stored, so the box closes
    -- through its run whatever becomes of the sent Parcel's row (agy's tenth review of M5.5d2).
    box_run         UUID,
    -- The step that settles it, when its reader named one (`settled_by=`).
    settled_by      TEXT,
    returns         INTEGER NOT NULL DEFAULT 0,
    -- A held copy has its run: settling finds it through it (agy's fourth review of M5.5d2).
    CHECK (state <> 'held' OR (held_by IS NOT NULL AND held_run IS NOT NULL)),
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
-- Held copies only (a read or expired one drops its holder): settling and taking look them up.
CREATE INDEX parcel_copies_held ON parcel_copies (held_by) WHERE state = 'held';
CREATE INDEX parcel_copies_held_run ON parcel_copies (held_run) WHERE state = 'held';
-- A reader's take: a DAG's unread copies of a depot in the order taken.
CREATE INDEX parcel_copies_take ON parcel_copies (dag_id, depot, received_at, parcel_id)
    WHERE state = 'unread';
-- Open reply boxes' copies, closed with their sending run.
CREATE INDEX parcel_copies_replies ON parcel_copies (parcel_id)
    WHERE depot IS NULL AND state IN ('waiting', 'unread');
-- Open replies by their box's run: a round closes the boxes of the runs it settles.
CREATE INDEX parcel_copies_box ON parcel_copies (box_run)
    WHERE depot IS NULL AND state IN ('waiting', 'unread');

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

-- A `Parcel` node's attempt (M5.5d): the master carries it as a TriggerDagOperator's, its
-- Parcel's ID recorded with it at its start, so a master stopped in between queues it once and
-- a retry of the attempt sends the same ID.
ALTER TABLE attempts ADD COLUMN parcel_id UUID;
CREATE INDEX attempts_parcel_open ON attempts (parcel_id) WHERE status IS NULL AND parcel_id IS NOT NULL;

-- A run that holds Parcel copies or has replies in a reply box, until a round has settled them
-- after it ended (B332, decision note 117): the round reads the ended ones only, through their
-- index, never every held copy.
ALTER TABLE runs ADD COLUMN parcels_open BOOLEAN NOT NULL DEFAULT FALSE;
CREATE INDEX runs_parcels_open ON runs (id)
    WHERE parcels_open AND state IN ('success', 'failed', 'cancelled');
