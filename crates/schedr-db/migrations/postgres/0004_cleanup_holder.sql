-- The current hold of an attempt's cleanup (decision 535, B304): 0 for the task's own run, one
-- more for each worker a moved cleanup is given to, never lowered. That worker holds it under its
-- own ID, `<attempt>_<n>`; only the current hold's reports count.
ALTER TABLE attempts ADD COLUMN cleanup_holder INTEGER NOT NULL DEFAULT 0;

-- Why the last worker given a DAG's trigger wouldn't run it (its slots, its code, a service not ready
-- there: agy's review of M5.3j): the worker's, not the trigger's failing, so not `last_error`. Set
-- when it isn't placed, cleared when a run of it ends otherwise; shown while it waits.
ALTER TABLE trigger_progress ADD COLUMN not_placed TEXT;
