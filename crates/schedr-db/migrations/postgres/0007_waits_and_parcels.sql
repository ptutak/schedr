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

-- Both in one statement: the table is read once to check them.
ALTER TABLE task_instances
    ADD COLUMN handed_kind TEXT
        CHECK (handed_kind IN ('run', 'event', 'parcel'))
        CHECK ((handed_kind IS NULL) = (handed_run IS NULL)),
    ADD COLUMN waited_kind TEXT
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
ALTER TABLE outbox ADD COLUMN annotations JSONB NOT NULL DEFAULT '{}';
ALTER TABLE parcels_out ADD COLUMN annotations JSONB NOT NULL DEFAULT '{}';

-- A reading run refuses its copy of a Parcel (decision 557): `refusal` is why, kept while the copy
-- is held and applied as its run settles it; the Parcel's and its receipts' state `refused`. A
-- receipt word this version doesn't know is kept, as a hint (decision note 130): its form checked,
-- not its word.
ALTER TABLE parcels_out DROP CONSTRAINT parcels_out_state_check,
    ADD CONSTRAINT parcels_out_state_check CHECK (state IN ('sending', 'delivered',
        'partly_read', 'partly_read_final', 'read', 'expired', 'refused'));
ALTER TABLE parcel_copies ADD COLUMN refusal TEXT,
    DROP CONSTRAINT parcel_copies_state_check,
    ADD CONSTRAINT parcel_copies_state_check CHECK (state IN ('waiting', 'unread', 'held',
        'read', 'expired', 'refused')),
    ADD CONSTRAINT parcel_copies_refusal_check CHECK (CASE state WHEN 'refused'
        THEN refusal IS NOT NULL WHEN 'held' THEN TRUE ELSE refusal IS NULL END);
DROP INDEX parcel_receipts_once;
DROP INDEX parcel_hints_latest;
ALTER TABLE parcel_receipts DROP CONSTRAINT parcel_receipts_said_check,
    ADD CONSTRAINT parcel_receipts_said_check CHECK (said ~ '^[a-z_]{1,64}$');
CREATE UNIQUE INDEX parcel_receipts_once ON parcel_receipts (parcel_id, said, federation, sender, dag)
    WHERE said IN ('delivered', 'partly_read', 'partly_read_final', 'read', 'expired', 'refused');
CREATE UNIQUE INDEX parcel_hints_latest ON parcel_receipts (parcel_id, said, postman)
    WHERE said NOT IN ('delivered', 'partly_read', 'partly_read_final', 'read', 'expired', 'refused');
