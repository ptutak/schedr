-- The current hold of an attempt's cleanup (decision 535, B304): 0 for the task's own run, one
-- more for each worker a moved cleanup is given to, never lowered. That worker holds it under its
-- own ID, `<attempt>_<n>`; only the current hold's reports count.
ALTER TABLE attempts ADD COLUMN cleanup_holder INTEGER NOT NULL DEFAULT 0;

-- Why the last worker given a DAG's trigger wouldn't run it (its slots, its code, a service not ready
-- there: agy's review of M5.3j): the worker's, not the trigger's failing, so not `last_error`. Set
-- when it isn't placed, cleared when it is given to a worker again; shown while it waits.
ALTER TABLE trigger_progress ADD COLUMN not_placed TEXT;

-- A trigger run (rebuilt: SQLite can't drop NOT NULL). `released_at`: when the worker a run was
-- given let its watcher slot go (agy's sixth review of M5.3j, the user's A): a run holds its slot
-- until then, ended or not; ended but not released, the master told it to stop and waits for the
-- worker's word or the release rule (decision note 52). `incarnation_id`: the process it was given
-- to (agy's tenth review). `dag_id` NULL: an instance a worker reported that the database didn't
-- know, held until let go (decision note 52). Runs ended before held nothing (agy's seventh
-- review); a run held before is its worker's last registered process's (an upgrade from rc1).
CREATE TABLE trigger_runs_new (
    instance_id     TEXT PRIMARY KEY,
    dag_id          TEXT,
    worker_id       TEXT NOT NULL,
    started_at      TEXT NOT NULL,
    ended_at        TEXT,
    error           TEXT,
    released_at     TEXT,
    incarnation_id  TEXT,
    let_go_at       TEXT,
    let_go_running  INTEGER,
    handed_run      TEXT
);
INSERT INTO trigger_runs_new (instance_id, dag_id, worker_id, started_at, ended_at, error,
    released_at, incarnation_id)
SELECT instance_id, dag_id, worker_id, started_at, ended_at, error, ended_at,
    CASE WHEN ended_at IS NULL THEN (SELECT w.incarnation_id FROM workers w
        WHERE w.worker_id = trigger_runs.worker_id) END
FROM trigger_runs;
DROP TABLE trigger_runs;
ALTER TABLE trigger_runs_new RENAME TO trigger_runs;
CREATE INDEX trigger_runs_newest ON trigger_runs (dag_id, started_at DESC, instance_id DESC);
CREATE INDEX trigger_runs_holding ON trigger_runs (worker_id) WHERE released_at IS NULL;

-- What the master did about a run, or about a DAG's trigger, and why (M5.3k): for people, not
-- durability. Written in batches off the round, the newest few hundred kept per run and per DAG;
-- a run's has its `run_id`, a DAG's own (its trigger's) its `dag_id` alone. `id` orders them.
CREATE TABLE timeline (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    dag_id     TEXT,
    run_id     TEXT,
    task_id    TEXT,
    map_index  INTEGER,
    at         TEXT NOT NULL,
    level      TEXT NOT NULL CHECK (level IN ('info', 'warning', 'error')),
    message    TEXT NOT NULL,
    CHECK ((run_id IS NULL) <> (dag_id IS NULL))
);
CREATE INDEX timeline_of_run ON timeline (run_id, id);
CREATE INDEX timeline_of_dag ON timeline (dag_id, id) WHERE run_id IS NULL;
