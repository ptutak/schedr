# workers

## trust

- `workers/trust/trusted` [built] (D101): Tasks run as the agent's user and can act as their worker; sender checks guard against confused workers; teams kept apart run separate deployments.
- `workers/trust/pass-env` [built] (D333): Parsing and the fork server get all of `[worker] pass_env`, as tasks do; it must hold no secrets (parse tracebacks aren't masked).
- `workers/trust/isolation` [built] (D512): One task's fault never fails another: each task keeps its own process (no shared event loops, no watcher-slot extensions); wait steps share a watcher host as their public API, nothing of schedr's built on it.

## memory

- `workers/memory/budget` [built] (D436, D437): `memory=` on a task or operator replaces the worker's default budget, the watchdog killing the task above it; a worker takes a task whose budget fits its pod limit less the agent's reserve, else it waits queued ("no worker has memory for 8 GiB").
- `workers/memory/hard-cap` [built] (D50, D438): `hard_memory_limit=True` also sets `RLIMIT_DATA` to the budget through `schedr task-exec --data-limit`; a capped Python task is spawned through it, never forked.

## liveness

- `workers/liveness/master-time` [built] (D442, D447, D449): Every liveness deadline is master time: the leading master's monotonic clock stamped on its messages; a worker bounds it from its tightest sample of the last 10 minutes; a wall-clock skew over 2 s is warned once a session, never a deadline.
- `workers/liveness/lease` [built] (D281, DN14): A worker closes a stream silent for its lease and ignores what arrives after; a start is refused at the master-time deadline too.
- `workers/liveness/cutoff` [built] (D445, D453): A worker without word from the master stops its `cleanup_anywhere` tasks at the earliest of: a lease after its last message received, master time possibly past the last stamp plus the lease, and a lease (less 0.1 %) after it sent the last message the master named as heard.
- `workers/liveness/run-twice` [built] (D280, DN38): A disconnected or frozen worker can make a task run twice (tasks should be idempotent); chaos records the permitted overlaps as `tries_run_twice` and fails on any other.
- `workers/liveness/incarnations` [decided R1.5.2j] (D443, DN133): When a worker registers as a new incarnation, the started attempts its journal doesn't report end `lost` only once a lease has passed since the old incarnation was last heard, or since a deposed master may last have answered it; the hold is stored with each attempt.
- `workers/liveness/takeover` [built] (D444): After a takeover a worker the new leader hasn't heard counts as lost only a lead time plus a lease after it began leading; workers refuse messages from a lower lease epoch until a lease passes without word from it.
- `workers/liveness/connecting` [built] (D524, D526, DN41): Connecting has a 5 s limit and registering 10 s doubling up to 8 tries; a worker whose heartbeats go unanswered for 25 s (hidden; at least two heartbeats) ends that connection and opens its next, never ending a task.
- `workers/liveness/simulator` [built] (D446, DN56): A deterministic simulator (`crates/schedr-agent/tests/clock_sim.rs`) checks the liveness rules on virtual clocks: no start after expiry, nothing open for ever, no retry within a replaced incarnation's hold, no moved cleanup beside the worker it left, one trigger call at a time.

## stream

- `workers/stream/database-trouble` [built] (D108, D115): Transient database trouble ends a worker's stream (a statement cut off at the query limit tried once more first), the worker registering again; data faults keep it open (a refused `Finished` becomes an acknowledged `result_not_stored` failure).
- `workers/stream/turns` [built] (D396, D397, D484, D501, D505): A worker's turn takes up to 80 messages (hidden), `Started`s then `Finished`s each stored as one batch; turns queue what moves runs forward for the round to handle; the core lock is released during database calls.
- `workers/stream/sessions` [built] (DN43, D531): One record per worker owns its session under the core's lock; hot paths read sessions lock-free from a map published with arc-swap, copied on each change.

## drain

- `workers/drain/deregister` [built] (D495): A stopping worker, its tasks done, sends `Deregister` and waits for the master to end the stream, until the drain's `deregister_by` (`SCHEDR_HIDDEN__WORKER__DEREGISTER_WAIT`).
- `workers/drain/cleanup-fits` [built] (D497): Unset, `[worker] cleanup_timeout` is the shorter of 5 minutes and the room the grace leaves (25 s of the default 30 s); one set by hand that doesn't fit is kept and warned about.
- `workers/drain/resume` [built] (D109): A resume command is applied once; a failed search for its parse jobs is retried each round until it succeeds or the worker is drained again.
