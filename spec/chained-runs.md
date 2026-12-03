# chained-runs

## run-of

- `chained-runs/run-of/waits-and-triggers` [built] (D353): `RunOf` selects another DAG's run or task; a lagged wait looks for this run's `planned_for` minus lag, newest by `triggered_at`; the node yields a run ID or `TimedOut`, a failed, cancelled or skipped target a routed `Failed` (else the node and run fail); a no-code trigger starts runs only for successes while live, never catching up a paused time; functions waiting get `RunResult[T]` for every terminal state, sensors may return `NOT_YET`.

## operator

- `chained-runs/operator/value` [built] (D358, D365): `TriggerDagOperator` is how a task starts another DAG's run; its value is the target run's ID, `wait=True` or not.
- `chained-runs/operator/failed-target` [built] (D359): A failed, cancelled or skipped target gives `Failed` with its state, routable with `.on(Failed)`, else the operator fails.
- `chained-runs/operator/max-wait` [built] (D360): `max_wait` expiring yields `TimedOut`; the target run continues.
- `chained-runs/operator/retry` [built] (D361): A retry starts a new target run only after the last failed; the run's ID is stored on the attempt before the run is created, so it is created once.
- `chained-runs/operator/planned-for` [built] (D362): `planned_for` takes a datetime or a reference, defaulting to the parent's.
- `chained-runs/operator/missing-target` [built] (D379): A target missing or in an ID conflict fails the operator with its retries; invalid `params` fail without.
- `chained-runs/operator/no-slot` [built] (D380): A waiting `TriggerDagOperator` holds no worker or slot and counts toward no `max_active*` limit.
- `chained-runs/operator/chained-only` [built] (D398): An operator starts only a DAG with `trigger=Chained()` (any caller) or `Chained(by=[...])`; any other target fails it (`chained_target_refused`, not retried), a paused one with retries; `dags check` catches it within the root.
- `chained-runs/operator/mapped` [built] (D406, D407): Of the operators only `TriggerDagOperator` maps: `.partial(...).expand(params=...)` (or `planned_for`, `expand_kwargs`) starts a run per element, each its own attempt; its output the list of IDs, `Failed` or `TimedOut`.
- `chained-runs/operator/tests` [built] (D378): In `dags test` and `run_dag` it starts a real run of a target in the tested path; a target outside fails with a hint.

## dags

- `chained-runs/dags/one-way-in` [built] (D398, D457, D459): A DAG's runs come from its own trigger or from operators naming it; `trigger=None` means manual runs only (nothing to pause); manual runs are allowed on every DAG.
- `chained-runs/dags/cycles` [built] (D399): DAGs may start each other in a cycle; only a cycle inside a DAG is refused at load; a run a `RunOf` trigger started records the run behind it as its parent, linked both ways in the UI.
