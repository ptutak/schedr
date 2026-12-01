-- The current hold of an attempt's cleanup (decision 535, B304): 0 for the task's own run, one
-- more for each worker a moved cleanup is given to, never lowered. That worker holds it under its
-- own ID, `<attempt>_<n>`; only the current hold's reports count.
ALTER TABLE attempts ADD COLUMN cleanup_holder INTEGER NOT NULL DEFAULT 0;

-- Why the last worker given a DAG's trigger wouldn't run it (its slots, its code, a service not ready
-- there: agy's review of M5.3j): the worker's, not the trigger's failing, so not `last_error`. Set
-- when it isn't placed, cleared when it is given to a worker again; shown while it waits.
ALTER TABLE trigger_progress ADD COLUMN not_placed TEXT;

-- When the worker a trigger run was given let its watcher slot go (agy's sixth review of M5.3j,
-- the user's A): a run holds its slot until then, ended or not. Ended but not released, the
-- master told it to stop and waits for the worker's word. The master's memory of the triggers'
-- slots and of those stopping is rebuilt from these rows, never kept apart from them.
ALTER TABLE trigger_runs ADD COLUMN released_at TIMESTAMPTZ;
-- Runs ended before this column let their slots go when they ended (agy's seventh review: held,
-- every old run would have counted as stopping after the upgrade).
UPDATE trigger_runs SET released_at = ended_at WHERE ended_at IS NOT NULL;
CREATE INDEX trigger_runs_holding ON trigger_runs (worker_id) WHERE released_at IS NULL;
-- The process (incarnation) a run was given to: only that process's word settles it, an older
-- one's run left to the release rule (agy's tenth review of M5.3j; decision note 52).
ALTER TABLE trigger_runs ADD COLUMN incarnation_id TEXT;
-- When the master's release rule let the run go, until its worker's late word about it is taken
-- (decision note 53): a stop that was on its way still counts, once.
ALTER TABLE trigger_runs ADD COLUMN let_go_at TIMESTAMPTZ;
-- Whether it was running when let go: a late word of a running run counts what it ended with, as
-- its own stop would have (B308).
ALTER TABLE trigger_runs ADD COLUMN let_go_running BOOLEAN;
-- The run (or named event) a `wait_for` call was handed: a late word about the call passes only
-- that one (agy's review of decision note 53).
ALTER TABLE trigger_runs ADD COLUMN handed_run TEXT;
-- No DAG: an instance a worker reported that the database didn't know, held until let go
-- (decision note 52).
ALTER TABLE trigger_runs ALTER COLUMN dag_id DROP NOT NULL;
-- A run held before: its worker's incarnation as last registered (an upgrade from 1.3.0rc1).
UPDATE trigger_runs SET incarnation_id = (SELECT w.incarnation_id FROM workers w WHERE w.worker_id =
    trigger_runs.worker_id) WHERE released_at IS NULL;

-- What the master did about a run, or about a DAG's trigger, and why (M5.3k): for people, not
-- durability. Unlogged: no write-ahead log, emptied after a crash, not on a standby. Written in
-- batches off the round, the newest few hundred kept per run and per DAG; a run's has its
-- `run_id`, a DAG's own (its trigger's) its `dag_id` alone. `id` orders them.
CREATE UNLOGGED TABLE timeline (
    id         BIGSERIAL PRIMARY KEY,
    dag_id     TEXT,
    run_id     UUID,
    task_id    TEXT,
    map_index  INTEGER,
    at         TIMESTAMPTZ NOT NULL,
    level      TEXT NOT NULL CHECK (level IN ('info', 'warning', 'error')),
    message    TEXT NOT NULL,
    CHECK ((run_id IS NULL) <> (dag_id IS NULL))
);
CREATE INDEX timeline_of_run ON timeline (run_id, id);
CREATE INDEX timeline_of_dag ON timeline (dag_id, id) WHERE run_id IS NULL;
