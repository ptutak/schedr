-- What a wait was handed is stored with its kind (decision 559): a run's ID, an event's, or a
-- Parcel's `federation/sender/id`. What was handed before is forgotten, its kind not known: a
-- sensor or a trigger waiting over the upgrade looks again, from its cursor. An item never goes
-- without its kind.
-- `waited_run` was only ever copied from `handed_run`, which stayed: its index finds both.
UPDATE task_instances SET handed_run = NULL, handed_at = NULL, waited_run = NULL, waited_at = NULL
    WHERE handed_run IS NOT NULL;
UPDATE trigger_progress SET run_of_handed_run = NULL, run_of_handed_at = NULL
    WHERE run_of_handed_run IS NOT NULL;
UPDATE trigger_runs SET handed_run = NULL WHERE handed_run IS NOT NULL;

ALTER TABLE task_instances ADD COLUMN handed_kind TEXT
    CHECK (handed_kind IN ('run', 'event', 'parcel'))
    CHECK ((handed_kind IS NULL) = (handed_run IS NULL));
ALTER TABLE task_instances ADD COLUMN waited_kind TEXT
    CHECK (waited_kind IN ('run', 'event', 'parcel'))
    CHECK ((waited_kind IS NULL) = (waited_run IS NULL));
ALTER TABLE trigger_progress ADD COLUMN run_of_handed_kind TEXT
    CHECK (run_of_handed_kind IN ('run', 'event', 'parcel'))
    CHECK ((run_of_handed_kind IS NULL) = (run_of_handed_run IS NULL));
ALTER TABLE trigger_runs ADD COLUMN handed_kind TEXT
    CHECK (handed_kind IN ('run', 'event', 'parcel'))
    CHECK ((handed_kind IS NULL) = (handed_run IS NULL));

-- What a message or a Parcel is annotated with for the programs carrying it on a bus (decision
-- 556), JSON: kept with it until it leaves the outbox.
ALTER TABLE outbox ADD COLUMN annotations TEXT NOT NULL DEFAULT '{}';
-- (A Parcel's column is in its table, made anew below.)

-- A reading run refuses its copy of a Parcel (decision 557): `refusal` is why, kept while the copy
-- is held and applied as its run settles it; the Parcel's and its receipts' state `refused`. A
-- receipt word this version doesn't know is kept, as a hint (decision note 130): its form checked,
-- not its word. SQLite changes no check of a table: each is made anew, the receipts beside the
-- Parcels they refer to, and the old ones dropped children first.
CREATE TABLE parcels_out_new (
    id             TEXT PRIMARY KEY,
    to_federation  TEXT NOT NULL,
    to_sender      TEXT NOT NULL,
    depot          TEXT,
    key            TEXT,
    in_reply_to    TEXT,
    data           TEXT NOT NULL,
    sent_at        TEXT NOT NULL,
    deadline       TEXT NOT NULL,
    sent_by        TEXT NOT NULL,
    run_id         TEXT,
    awaits         TEXT NOT NULL CHECK (awaits IN ('delivered', 'read')),
    state          TEXT NOT NULL CHECK (state IN ('sending', 'delivered',
        'partly_read', 'partly_read_final', 'read', 'expired', 'refused')),
    carried        INTEGER NOT NULL DEFAULT 0 CHECK (carried IN (0, 1)),
    tries          INTEGER NOT NULL DEFAULT 0,
    next_try_at    TEXT,
    request_key    TEXT,
    annotations    TEXT NOT NULL DEFAULT '{}'
);
INSERT INTO parcels_out_new (id, to_federation, to_sender, depot, key, in_reply_to, data, sent_at, deadline, sent_by, run_id, awaits, state, carried, tries, next_try_at, request_key)
    SELECT id, to_federation, to_sender, depot, key, in_reply_to, data, sent_at, deadline, sent_by, run_id, awaits, state, carried, tries, next_try_at, request_key
    FROM parcels_out;
CREATE TABLE parcel_receipts_new (
    parcel_id   TEXT NOT NULL REFERENCES parcels_out_new (id) ON DELETE CASCADE,
    said        TEXT NOT NULL
        CHECK (length(said) BETWEEN 1 AND 64 AND said NOT GLOB '*[^a-z_]*'),
    reason      TEXT,
    federation  TEXT NOT NULL,
    sender      TEXT NOT NULL,
    dag         TEXT NOT NULL DEFAULT '',
    postman     TEXT NOT NULL,
    at          TEXT NOT NULL
);
INSERT INTO parcel_receipts_new (parcel_id, said, reason, federation, sender, dag, postman, at)
    SELECT parcel_id, said, reason, federation, sender, dag, postman, at
    FROM parcel_receipts;
DROP TABLE parcel_receipts;
DROP TABLE parcels_out;
ALTER TABLE parcels_out_new RENAME TO parcels_out;
ALTER TABLE parcel_receipts_new RENAME TO parcel_receipts;
CREATE INDEX parcels_out_due ON parcels_out (next_try_at) WHERE next_try_at IS NOT NULL;
CREATE INDEX parcels_out_of_run ON parcels_out (run_id) WHERE run_id IS NOT NULL;
CREATE INDEX parcels_out_deadline ON parcels_out (deadline);
CREATE INDEX parcels_out_repeating ON parcels_out (deadline) WHERE next_try_at IS NOT NULL;
CREATE UNIQUE INDEX parcels_out_by_request ON parcels_out (sent_by, request_key)
    WHERE request_key IS NOT NULL;
CREATE INDEX parcel_receipts_of ON parcel_receipts (parcel_id, at);
CREATE UNIQUE INDEX parcel_receipts_once ON parcel_receipts (parcel_id, said, federation, sender, dag)
    WHERE said IN ('delivered', 'partly_read', 'partly_read_final', 'read', 'expired', 'refused');
CREATE UNIQUE INDEX parcel_hints_latest ON parcel_receipts (parcel_id, said, postman)
    WHERE said NOT IN ('delivered', 'partly_read', 'partly_read_final', 'read', 'expired', 'refused');

CREATE TABLE parcel_copies_new (
    parcel_id       TEXT NOT NULL,
    dag_id          TEXT NOT NULL,
    depot           TEXT,
    from_federation TEXT NOT NULL,
    from_sender     TEXT NOT NULL,
    received_at     TEXT NOT NULL,
    state           TEXT NOT NULL
        CHECK (state IN ('waiting', 'unread', 'held', 'read', 'expired', 'refused')),
    expired_why     TEXT CHECK (expired_why IN ('aged', 'returned')),
    held_by         TEXT,
    held_run        TEXT,
    box_run         TEXT,
    settled_by      TEXT,
    returns         INTEGER NOT NULL DEFAULT 0,
    refusal         TEXT,
    CHECK (CASE state WHEN 'refused' THEN refusal IS NOT NULL WHEN 'held' THEN 1
        ELSE refusal IS NULL END),
    CHECK (state <> 'held' OR (held_by IS NOT NULL AND held_run IS NOT NULL)),
    PRIMARY KEY (from_federation, from_sender, parcel_id, dag_id),
    FOREIGN KEY (from_federation, from_sender, parcel_id)
        REFERENCES depot_parcels (from_federation, from_sender, id) ON DELETE CASCADE
);
INSERT INTO parcel_copies_new (parcel_id, dag_id, depot, from_federation, from_sender, received_at, state, expired_why, held_by, held_run, box_run, settled_by, returns)
    SELECT parcel_id, dag_id, depot, from_federation, from_sender, received_at, state, expired_why, held_by, held_run, box_run, settled_by, returns
    FROM parcel_copies;
DROP TABLE parcel_copies;
ALTER TABLE parcel_copies_new RENAME TO parcel_copies;
CREATE INDEX parcel_copies_open ON parcel_copies (depot, dag_id, from_federation, from_sender)
    WHERE state IN ('unread', 'held');
CREATE INDEX parcel_copies_unread ON parcel_copies (received_at)
    WHERE state IN ('waiting', 'unread');
CREATE INDEX parcel_copies_waiting
    ON parcel_copies (depot, dag_id, from_federation, from_sender, received_at)
    WHERE state = 'waiting';
CREATE INDEX parcel_copies_held ON parcel_copies (held_by) WHERE state = 'held';
CREATE INDEX parcel_copies_held_run ON parcel_copies (held_run) WHERE state = 'held';
CREATE INDEX parcel_copies_take ON parcel_copies (dag_id, depot, received_at, parcel_id)
    WHERE state = 'unread';
CREATE INDEX parcel_copies_replies ON parcel_copies (parcel_id)
    WHERE depot IS NULL AND state IN ('waiting', 'unread');
CREATE INDEX parcel_copies_box ON parcel_copies (box_run)
    WHERE depot IS NULL AND state IN ('waiting', 'unread');
