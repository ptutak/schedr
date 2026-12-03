# cleanup

## lifecycle

- `cleanup/lifecycle/fresh-process` [built] (D16): A task's cleanup runs after the task ends (killed too) in a fresh process from the task's preloaded or bare fork server (spawn as fallback); downstream tasks wait for it, with no flag to skip that (D230).
- `cleanup/lifecycle/not-needed` [built] (D216): An attempt whose process never started (rejected, a secret missing, a timeout during reads) has no cleanup: its result is `not needed`.
- `cleanup/lifecycle/retries` [built] (D217): `cleanup_retries` (3) and `cleanup_retry_delay` (30 s) are set on tasks and in `StepDefaults`.
- `cleanup/lifecycle/cancel-and-drain` [built] (D219, D249, D346): Cancelling leaves a running per-task cleanup running until it ends or reaches its timeout; a drain doesn't stop it (in Kubernetes it may run until the pod is killed).
- `cleanup/lifecycle/connections` [built] (D218): A cleanup gets the connections and secrets its task declared, a command's connection files kept until it ends.
- `cleanup/lifecycle/kind` [built] (D274, D276): A cleanup keeps its own task kind, its role coming from `Dag.resources`; an empty cleanup has no attempt, its message the task's reason.
- `cleanup/lifecycle/timeout-warned` [built] (D250): A cleanup timeout not fitting the grace period is warned once at the worker's start (the default) or at assignment once per task (its own).

## handles

- `cleanup/handles/masked-limited` [built, unchecked] (D222, D228): Handles are masked like outputs before the journal and the master; an attempt's handles total at most 1 MiB, one over refused naming the limit.
- `cleanup/handles/results-apart` [built] (D229): The task's result is reported when its process ends and kept while the instance is `cleaning_up`; `Finished` settles the cleanup and attempt; a worker lost keeps that result.
- `cleanup/handles/add` [built, unchecked] (D242): `cleanup add` returns once the handle is journaled and sent; handles are sent again on reconnect.
- `cleanup/handles/journal-continue` [built] (D248): A cleanup recovered from the journal starts on the master's `Continue` answering `Register`.

## moving

- `cleanup/moving/lost-without-anywhere` [built] (D220): A worker lost with a task declaring a per-task cleanup without `cleanup_anywhere` records a failed cleanup and fails the run, the message pointing to `cleanup_anywhere`.
- `cleanup/moving/anywhere` [built, unchecked] (D221, D243, D244, D245, D246, DN45): A `cleanup_anywhere` cleanup moves to another worker keeping its attempt, runs that worker's current code, goes ahead of waiting and queued tasks unheld by limits, and stays `cleaning_up` (shown `unschedulable`) while no worker can take it.
- `cleanup/moving/tries` [built] (D247): A cleanup moves at most `retries + 1` times; an assignment never started or never sent returns without using a move.
- `cleanup/moving/wait` [built] (D256, DN50): A cleanup lost during its task waits the cancel grace plus the hidden move wait (40 s in all, stored with the attempt) before moving; lost during itself it moves at once.
- `cleanup/moving/disconnected` [built] (D252, D253, D254, D255, D257): A worker without word from the master for a lease stops its `cleanup_anywhere` tasks (they end `lost`, using a retry); their cleanups, and those of such tasks ending meanwhile, wait for the master's `Continue` or `Kill`; a cleanup already running continues (it may overlap a moved one).
- `cleanup/moving/barrier` [built] (D504, DN44): Each try of a `cleanup_anywhere` cleanup waits at a barrier (`schedr task-exec --barrier`) before running anything; the worker asks the master (`CleanupStart`) only once it waits, the master answering `go` while the cleanup is this worker's; a refusal ends it here as not needed.
- `cleanup/moving/at-least-once` [built] (D528): A cleanup let through is still moved once its worker is lost, after the lease and the move wait: it runs at least once, two possibly overlapping.
- `cleanup/moving/take-back` [built] (D308, D533): A worker registering again while its own cleanup waits to move (no other worker given it) gets it back (`Continue`) with every handle it holds; handles the master never received are cleaned by the returning worker, the results merged once.
- `cleanup/moving/holds` [built] (D535): Every message about an attempt names one hold of it: the task's run by the attempt's ID, its moved cleanup's nth holder by `<attempt>_<n>`; the master takes each kind of message only from the attempt's current hold.
- `cleanup/moving/reconnect` [built] (D307): A worker caps its reconnect backoff at half the lease the master gave it; a restarted master gives each worker a fresh lease from its start.

## resources

- `cleanup/resources/shape` [built] (D259, D261, D269, D275): A resource is a graph item with a setup and a cleanup task (`<resource>.cleanup`, an ordinary task with attempts, retries and logs); its state is derived from theirs; connections open and close in one process instead.
- `cleanup/resources/declaring` [built] (D223, D224, D260, D267, D268, D271): A setup is called at most once in a DAG and never expanded; its cleanup is declared with the method (`@cluster.cleanup`, `cleanup_command`, `cleanup_script`), one per resource across imports; without one it gets an empty cleanup.
- `cleanup/resources/priority` [built] (D225, D226, D270, D277): A resource's cleanup goes ahead of waiting tasks, unheld by DAG limits (still needing a slot), inheriting its setup's secrets, connections and queue; the run keeps its `max_active_runs` slot until its cleanups end; a cancelled run still runs them.
- `cleanup/resources/blocking` [built] (D266): A group's successors wait for the cleanups of resources set up in it (unless they use them), a failure making them `upstream_failed`; `blocking=False` lets them go, its failure still failing the run.
- `cleanup/resources/failures` [built] (D263, D309): A cleanup failing after its last retry is `cleanup_failed` and fails the run; a late rest cleanup failing after a success turns the run yellow (`late_cleanup_failed`).
- `cleanup/resources/paused-and-cancel` [built] (D264, D279): A paused DAG still runs resource cleanups; a resource cleanup can be cancelled directly (`schedr tasks cancel`, the panel), the resource `cleanup_cancelled`.
- `cleanup/resources/unschedulable-user` [built] (D273): A cleanup waits while a user is `unschedulable`; a resource's `unschedulable_timeout` may fail the user (unlimited by default; a user of several gets the shortest).
- `cleanup/resources/timeout` [built] (D278): A resource cleanup's try times out after its `timeout`, else `[worker] resource_cleanup_timeout` (30 minutes).
- `cleanup/resources/graph` [built] (D272, D290, D291): The run graph draws resources in a box left of the tasks, lines summarising users; `blocking=True` cleanups draw order edges to what they hold back.
