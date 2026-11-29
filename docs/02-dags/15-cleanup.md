# Cleaning up after a task

A task can start work outside its own process, such as a warehouse job, or make a temporary
file. A cleanup removes what the attempt leaves behind, even when `schedr` stops the task for a
timeout or cancellation and its own `finally` block cannot run.

For something shared by several tasks, see [Resources](16-resources.md).

```{literalinclude} ../../examples/docs/cleanup.py
:language: python
:caption: examples/docs/cleanup.py
```

## A Python task

Give `@task(cleanup=undo_export)` a function; it may be `async def`. After each attempt whose
process started, the worker runs the cleanup in a separate process on that worker. It runs after
success as well as failure; if the process never started, there is no cleanup.

The function may name any of the task's inputs, with matching types. It receives their values,
including the task's defaults for inputs left out. It can read `dag_ctx` and `task_ctx`, and
use the task's declared secrets and connections. It receives neither the task's output nor its
status.

For things known only during the attempt, call `cleanup_handle` with a dataclass instance as
soon as the thing exists. In an async task, use `await acleanup_handle(...)` to register it
without blocking the event loop. The cleanup declares `handles: list[ExportJob | TempDir]` and gets
the registered instances in order. A single type is `list[ExportJob]`. Only declared types
are accepted; a cleanup without a `handles` parameter takes no handles. A handle cannot be
removed after registration, and a cleanup cannot register more. The list may be empty: the
attempt can end before registering anything, and a cleanup moved off a lost worker gets only
the handles that reached the master. The cleanup still runs then, since it may work from the
task's inputs alone, so handle an empty list rather than reading its first item.

Make cleanup actions idempotent: they must be safe after success and if tried again. For
example, cancel a job only if it is still running, and tolerate a directory already removed.
Do not register something that must outlive the attempt.

Handles are masked like task output, so a secret value in a handle may be replaced by its
mask. Declare a secret separately if the cleanup needs it. All handles together are limited
to about 1 MiB per attempt. Exceeding the limit refuses the registration; an unhandled
registration error fails the attempt.
Handles are journaled on the worker before registration returns and sent to the master,
which stores them. Nothing secret belongs in a handle. Registration does not wait for the
master to acknowledge it. A handle not delivered before a worker is lost cannot accompany a
moved cleanup; with `cleanup_anywhere`, the worker cleans it if it returns. Handles also
survive an agent restart when its journal disk survives; after restart the cleanup waits for
the master's `Continue`.

## Cleanup on another worker

Set `cleanup_anywhere=True` on `@task`, `CommandOperator`, `ScriptOperator`, `.override()`, or in
`StepDefaults` to let the master move a started attempt's cleanup when its worker is lost.
Use it when the cleanup can work with the registered handles and the other worker's code and
resources. Do not use it for worker-local files or processes that another pod cannot access:
idempotence alone does not make a cleanup safe on another pod.

A worker that hears nothing from the master for the [worker
lease](../03-guide/14-timings.md#fixed-timings) (60 s by default) stops its running tasks
with `cleanup_anywhere`, or sooner once the master's own count of that lease may have run
out (its last message held on the way). They end `lost` and use a retry. A master outage
longer than the lease therefore stops these tasks. When the connection is lost, their
cleanup waits for the master's answer, including when a task ends by itself while
disconnected: `Continue` runs it here; `Kill` drops it. A move still waiting, given to no
other worker yet, goes back to the returning worker, which runs the cleanup itself with every
handle it holds. If the move was given to another worker or ended, the returning worker is told
`Kill`, and nothing it reports counts for that cleanup any more; it still cleans the handles the
master never got (`CLEAN_REST`). The run may already have ended; if this late cleanup fails after a success,
the run stays successful but becomes a [yellow
success](../03-guide/03-life-of-a-run.md#7-the-next-task-and-the-end). The cleanup normally
runs here or on another worker. After the master marks the worker lost, it waits 40 s by
default before moving cleanup.

Each try of such a cleanup asks the master first. Its process starts and waits before running
anything; only then does the worker ask, and the process runs only if the master answers,
within half the worker lease, that the cleanup is still this worker's. A worker frozen or cut
off just before a try therefore never starts it after it moved: a late answer finds the
process gone. A try with no answer in time isn't counted; it is made again.

A cleanup already running when the connection is lost continues and can overlap one moved to
another worker, if it is still running when the move comes (the lease and the 40 s after it). A
frozen VM cannot stop its task at all, and a cleanup's wait for the master may not count the
pause. The cleanup must therefore still be
safe during the task as well as safe to repeat. A handle can also be cleaned twice if the
master received one past a gap, or if the original cleanup overlaps a move. A cleanup that
fails because something is already gone is a common cause of a late failure: treat an already
removed item as success. For example, deleting a shared temporary
directory is unsafe if the task may still be writing to it, even if deleting an already absent
directory is harmless.

The moved cleanup uses the task's queue and the receiving worker's current code; it is
assigned ahead of waiting tasks, those in a worker's queue too, and is not held by limits. The master keeps the task result
reported in `TaskEnded`, or records the task as `lost` if none arrived. The attempt stays
open until cleanup finishes. Each move counts as a cleanup try: if the worker is lost after
`cleanup_retries + 1` moves, cleanup ends `worker_lost` and fails the run. A refused
assignment is tried again, preferring another worker; an assignment with no `Started` is
taken back without another move. If no worker is available, the instance remains
`cleaning_up`, shown as `unschedulable` with the reason "no worker for the cleanup".
Without `cleanup_anywhere`, a lost worker's cleanup ends `worker_lost`.

## A command or script

`CommandOperator` takes a cleanup command as a string or argument list in `cleanup=`. The
task can register a named handle with fields, and its cleanup can read them. A declared
script can also have a cleanup script; see [Plain scripts](17-plain-scripts.md):

```sh
schedr task-ctx cleanup add Publication id="$id"
schedr task-ctx cleanup list Publication --field id
```

`add` accepts `KEY=VALUE` text fields, `KEY:=JSON` fields, or `--json` with an object.
`list` runs in the cleanup and prints one JSON object per handle, in registration order;
`--field id` prints that field's value on each line. `cleanup_handles=["Publication"]`
limits the accepted types; without it, a command or script accepts any handle type. The
task's declared secrets and connections are available to the cleanup too. Don't put secrets
directly in the cleanup command.

## Time and retries

`cleanup_timeout` limits each cleanup try. A task or `StepDefaults` can set it; otherwise
`[worker] cleanup_timeout` applies. When that setting is unset, the worker uses the shorter
of five minutes and the time its drain leaves for cleanup, with a minimum of one second.
With the defaults, that is 25 seconds: the 30-second `termination_grace_period` minus
3 seconds for termination and 2 seconds for reporting and departure. An explicit worker
setting is kept, even if it exceeds that time. See [Timings](../03-guide/14-timings.md).

`cleanup_retries` is the number of retries after a failure (default three).
`cleanup_retry_delay` is the delay before each retry (default 30 seconds). Set them on the
task or in `StepDefaults`. A cancel does not stop a cleanup already running; its timeout
still applies.

During a drain, the worker stops a task early enough to leave time for one cleanup try.
With the default 25-second cleanup timeout and 30-second drain, a task with cleanup is
interrupted as shutdown begins. A cleanup already running continues. Retries and their
delays can exceed the drain's time; a pod or service manager may then kill the worker before
cleanup finishes.

The attempt holds its worker slot through cleanup, retries and their delays. Its instance is
`cleaning_up` while it waits; downstream tasks and a task retry wait for cleanup to finish.
A cleanup that still fails after its retries fails the run, even if the task succeeded. See
[State and failures](../03-guide/07-failures.md) for what happens when a worker stops.

## Seeing cleanup

The run's task status can add `cleanup failed` or `cleanup lost` after the state and outcome.
The task panel's Cleanup tab shows each attempt's cleanup and handles; see [the
UI](../03-guide/12-ui.md#the-task-panel).

## Testing

`with task_context() as ctx:` records calls to `cleanup_handle` in `ctx.handles`. A test can
inspect the list and call the cleanup function itself. See [Testing a
DAG](07-testing.md#one-task-and-its-context).

Use [`run_dag`](07-testing.md#run_dag) to assert the task and attempt cleanup results.
