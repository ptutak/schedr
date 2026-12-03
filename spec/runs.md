# runs

## backfill

- `runs/backfill/interfaces` [built] (D363, D403): `POST /api/v1/dags/{id}/backfills` (the backfill's ID, runs created and skipped), `GET /api/v1/backfills/{id}` (runs by state), `schedr runs backfill --dry-run`; the DAG page's Backfill form lists backfills with counts and a Cancel button; each run is labelled `backfill 3/31`.
- `runs/backfill/order` [built] (D364): A backfill's runs are ordered oldest first, always.
- `runs/backfill/skips-covered` [built] (D400): By default a backfill creates a run only for a fire time without a successful, queued or running run (any kind) for that `planned_for`; `--all` creates one for every fire time.
- `runs/backfill/paused-dag` [built] (D401): A backfill's runs start on a paused DAG, waiting only for `max_active_runs`: pausing switches off the trigger only.
- `runs/backfill/cancel` [built] (D402): `schedr runs cancel --backfill <id>` cancels the backfill's unfinished runs: queued at once, running ones stopped as a run's cancel stops them.
- `runs/backfill/fire-times-only` [built] (D404): A backfill needs a trigger with fire times (`Cron` and its presets, `Every`, `Once`); one of a DAG with `trigger=None`, `Chained()`, an event trigger, `RunOf` or `EventNamed` is refused.

## scheduling

- `runs/scheduling/skips-covered` [built] (D405): The scheduler creates no scheduled run for a fire time a successful, queued or running run of any kind covers; one whose covering run fails later is created by the next pass while it is still due.
