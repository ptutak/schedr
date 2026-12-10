# Master–worker protocol

Workers open the `Control` stream; their stable worker ID and per-process incarnation ID
distinguish a reconnect from a restart. `Control` is a gRPC stream that carries messages
in both directions. Times and their settings are in
[Timings](14-timings.md).

## Registering and heartbeats

```{mermaid}
sequenceDiagram
    participant W as Worker
    participant M as Master
    W->>M: Control: Register
    alt Compatible version, and a connection newer than any of its process registered
        M-->>W: Registered
        W->>M: Warnings (current complete list)
        loop Heartbeat interval: 10 s default
            W->>M: Heartbeat
            M-->>W: HeartbeatAck (while leading)
        end
        Note over W,M: No worker message for 60 s: worker lost
    else Incompatible version, or a connection no newer
        M-->>W: Registration refused
    end
```

`Register` carries which of its process's connections it is (`connection`, 1 and up, one more at
each try; protocol 2.3, decision 525). Within one incarnation the master registers only a number
higher than any it registered, which replaces that worker's stream if it is still live (one whose
end never reached the master: B301); an equal or lower number is refused, live or not, so a
`Register` held on its way and arriving late changes nothing (B302). A new master learns the number
from the first it sees. A worker older than 2.3 sends 0 every time: it registers once, and after
its first lost connection it is refused until it or the master restarts. **Upgrade the workers
with the master.** Another incarnation (a restarted worker) is refused while the old one's stream
lives, as before.

A worker that hears nothing from the master on a registered stream (its heartbeats are answered as
they arrive) for `SCHEDR_HIDDEN__WORKER__UNANSWERED_TIMEOUT` (25 s, at most half the lease) leaves
it and connects again (decision 526). It ends the connection only: the lease and the cutoff of
its tasks count from the master's last word, as before.

`Register` also carries the worker's identity, roots, journal, slots and running trigger IDs, its
secret storages and default storage, and the extensions its plugins serve (protocol 2.2; see
[Extensions](21-extensions.md)).
`Registered` returns the timings, journal decisions, message size limit and script uses.
A `Heartbeat` reports free slots, running attempts, triggers and usage, and how long its
waiting queue's oldest task has waited (`queue_head_age_ms`, protocol 2.2), and how many times
each of its extensions' services has become ready (`services`, protocol 2.2), the count an
`EXTENSION_NOT_READY` refusal also carries (`service_readies`); the `HeartbeatAck`
answers with the cluster's slow-equals (`slow_equals_ms`, see
[The waiting queue](05-workers.md#the-waiting-queue)).

Each `JournalEntry.handles` in `Register` counts the handles in that attempt's worker journal.
Every message about an attempt names one hold of it. The task's own run is the attempt's ID; a
moved cleanup is assigned under `<attempt>_<n>`, its `n`th holder (each worker it is given to
gets the next number), and the worker uses that ID for everything about it, as for any attempt.
Only the attempt's current hold counts: what an earlier hold sends is acknowledged and ignored,
whatever it says, and the rest of the handles (`CLEAN_REST`) is the task's own run's (decision
535).
`running_triggers` in `Register` and `Heartbeat` lists trigger instance IDs so the master
can reconcile them with its assignments.
A `JournalDecision` can answer `CLEAN_REST` (`ATTEMPT_DECISION_CLEAN_REST`) with
`cleanup_from`, the first handle index to clean. The worker stops a still-running task,
cleans from that index and sends `Finished` with `CleanupResult.rest` set. That result is
added to the attempt once; it never represents the whole cleanup.

Any worker message renews the master's worker lease at arrival, even if it waits to be handled.
The master answers heartbeats before they wait for its lock, while it leads. The worker notes
messages from the master as word from it. The worker ends a stream silent for a lease,
whatever it runs, and ignores messages arriving past that limit. On its first stream, a
`Registered` at least as old as the lease it states is
ignored and the worker registers again. A non-leading master refuses a stream with
`UNAVAILABLE` ("not leading"), including a `Register` held at its lock as it paused.

## An event trigger

```{mermaid}
sequenceDiagram
    participant M as Master
    participant W as Worker
    M->>W: AssignTrigger (instance, bookmark, failures)
    W->>W: Start trigger in watcher host
    W->>M: TriggerEvent (instance, sequence, key, data, time)
    M->>M: Store event and queue run once per key
    M-->>W: TriggerEventAck (instance, sequence)
    M->>W: AssignTask (run.event_json)
    opt Trigger stops
        W->>M: TriggerStopped (error, struck, code_hash)
    end
```

The worker resends unacknowledged events on a new stream. The acknowledgement lets the
trigger continue. `run.event_json` carries the event to each task of its run. The master
sends `CancelTrigger` when the instance should stop; a failed trigger can be assigned again
after a backoff from its bookmark. A poke reports its last call and consecutive failures in its
worker's next heartbeat (`Heartbeat.pokes`), stored together for all of them; a changed error
state goes at once as `TriggerPoked`. `AssignTrigger.failures` carries
the previous instance's count forward. `TriggerStopped.struck` reports that the trigger got
its host killed, and `code_hash` identifies the code it ran. A stop while the stream is down
is reported on the next stream, where the instance is still listed as running until reported.

## A normal run

```{mermaid}
sequenceDiagram
    participant M as Master
    participant W as Worker
    participant P as Task process
    M->>M: Store attempt and reserve slot
    M->>W: AssignTask
    W->>W: Journal running attempt
    W->>M: Started (spawn)
    W->>P: Start process
    opt Forked Python task
        W->>M: Started (fork, first start time retained)
    end
    P-->>W: Result
    W->>W: Journal result and free slot
    W->>M: Finished
    M->>M: Store result and advance run
    M-->>W: FinishedAck
    W->>W: Remove journal entry
    Note over W,M: No ack: resend with backoff, then reconnect
```

The worker writes the finished result to its journal, then frees its slot before
`FinishedAck`. If the journal write fails, it warns and sends the result anyway; an
agent restart before acknowledgement can then lose that result.
The first resend is on the second heartbeat that sees the unacknowledged result. Gaps
then double, up to 32 heartbeats. After 8 resends, the worker reconnects when another
resend is due; registration reconciles the journal.

A command or script resource setup reports its value to the agent with `resource_set` over the
[context channel](05-workers.md#a-commands-context-channel), and on success that value is
its `Finished` output, which the master passes to the resource's command or script cleanup for
`resource_get`.

## A rejected assignment

```{mermaid}
sequenceDiagram
    participant M as Master
    participant W as Worker
    M->>W: AssignTask
    W->>W: Check slot, code and specification
    W-->>M: Rejected (reason and detail)
    M->>M: Return task to waiting or try another worker, no retry used
    Note over M: Code wait: 10 min default for missing eligible code, then task is unschedulable
```

A worker missing what the task needs, such as an interpreter or an extension's plugin at its
exact version (`EXTENSION_UNDEFINED`), gives it back for another worker; once every eligible
worker has, the task is `unschedulable`.

## An assignment never started

```{mermaid}
sequenceDiagram
    participant M as Master
    participant W as Worker
    M->>W: AssignTask (master message n)
    alt The worker starts it
        W->>M: Started
        Note over M: Arrival counts even while the message waits to be handled
    else A later worker message names n as handled, no Started before it
        Note over M: It never started there, and never will
        M->>M: End assignment_expired, queue again without using a retry
    else No worker message names n
        Note over M: It may be running: it stays, and ends with its worker
    end
```

Each side numbers its messages, and each message names the latest one it had from the other
side. What a worker sends while handling a master message comes before anything naming that
message as handled, so the master needs no start deadline to know an assignment never started
(decision 460, [Message numbers and their echo](17-master-clock.md#message-numbers-and-their-echo-b240)).
An assignment no worker message has named ends with its worker: taken back if the same process
registers again without it in its journal, held as a started one for a new incarnation, `lost`
(using a retry) if the worker is lost.

## Large inputs

A task's inputs travel inside `AssignTask` up to 4 MiB, and only while the whole assignment
(the task, its run's parameters and connections, the master's clock) stays within what a
worker takes (`[grpc] max_message_size`). Otherwise the assignment says its inputs are
external and the worker fetches them. Inputs over 64 MiB fail the task with
`inputs_too_large`. An assignment still too big without its inputs fails the same way.

```{mermaid}
sequenceDiagram
    participant M as Master
    participant W as Worker
    M->>W: AssignTask (inputs_external)
    W->>M: FetchInputs (attempt ID)
    M-->>W: InputChunk stream
    alt Fetch succeeds
        W->>M: Started
    else Fetch fails
        W->>M: Rejected, queued again
    end
```

A chunk arriving after the worker has heard nothing for a lease is ignored: the worker
does not start the task or send a rejection.

## Cancel

```{mermaid}
sequenceDiagram
    participant M as Master
    participant W as Worker
    participant P as Task process group
    M->>W: CancelAttempt
    alt Task is still running
        W->>P: SIGTERM
        Note over W,P: cancel_grace: 30 s default, SIGKILL the remaining group when it expires
        P-->>W: Process ends
        W->>M: Finished (cancelled, after any cleanup)
        M-->>W: FinishedAck
    else Result already finished
        W->>M: Finished (original result wins)
        M-->>W: FinishedAck
    end
```

## A task with cleanup

```{mermaid}
sequenceDiagram
    participant P as Task
    participant W as Worker
    participant M as Master
    P->>W: Register handles (journal before returning)
    W->>M: HandlesAdded
    P-->>W: Task result
    W->>W: Journal cleaning record
    W->>M: TaskEnded (task result)
    M->>M: Keep result, instance cleaning_up
    loop Cleanup tries and retry delays, slot remains held
        opt cleanup_anywhere
            W->>W: Start the try, its process waits at its barrier
            W->>M: CleanupStart
            M-->>W: CleanupGo (go, or not this worker's)
            Note over W: Go: the process runs. No: nothing runs here. No word within its wait: the process leaves, the try isn't counted
        end
        W->>W: Run cleanup with handles and secrets
        Note over W: Cleanup try: at most 5 min by default
    end
    W->>M: Finished (task and cleanup results)
    M-->>W: FinishedAck
```

A `cleanup_anywhere` cleanup's try starts its process first, through `schedr task-exec`,
which waits at a barrier before running anything. Only once it waits does the worker send
`CleanupStart`; the process's own wait (half the worker lease) is counted from before that.
The master can move the cleanup only after losing the worker, a lease after its last message
at the earliest. So a `go`, however late (a frozen worker, a cut stream), finds the process
waiting while the cleanup is still this worker's, or finds it gone (B255, decision 504).

## Reconnect while the agent lives

```{mermaid}
sequenceDiagram
    participant W as Worker
    participant M as Master
    Note over W,M: Stream drops, task and cleanup continue
    Note over W: Reconnect backoff starts at 200 ms, up to 30 s default
    W->>M: Register (same incarnation, journal)
    alt Attempt still open
        M-->>W: Registered (Continue)
        W->>M: TaskEnded or Finished again if needed
        opt Cancel was requested while disconnected
            M->>W: CancelAttempt
        end
    else Master already ended attempt
        M-->>W: Registered (Kill for running, Ack for finished)
        W->>W: Stop or discard entry as directed
    end
    Note over M: Worker lease: 60 s default without messages, worker and attempts become lost
```

## Agent restart and journal decisions

```{mermaid}
sequenceDiagram
    participant W as New agent
    participant M as Master
    W->>W: Read journal, stop orphan process groups
    Note over W: Orphan grace: 10 s default before SIGKILL
    W->>W: Hold slot for recoverable cleanup
    W->>M: Register (new incarnation, journal)
    alt Open attempt: Continue
        M-->>W: Registered (Continue)
        alt Task was running
            W->>M: TaskEnded (lost task result)
        else Cleanup was running
            W->>M: TaskEnded (saved task result)
        end
        W->>W: Restart cleanup with saved handles, all tries and freshly read secrets
        Note over W: Cleanup try: at most 5 min by default
        W->>M: Finished (task and cleanup results)
        M-->>W: FinishedAck
    else Attempt already ended: Kill
        M-->>W: Registered (Kill for running entry)
        W->>W: Discard waiting cleanup
    else Result already stored: Ack
        M-->>W: Registered (Ack for finished entry)
        W->>W: Remove finished journal entry
    end
```

A finished entry for an open attempt gets `Continue` and is sent again. Without a recoverable
cleanup, an orphaned running entry is omitted and reconciled as missing.

## Lost worker

```mermaid
flowchart TD
    Lost[Worker lease expires] --> Never{Shown never started?}
    Never -->|Yes| Expired[assignment_expired: queue again]
    Never -->|No or unknown| Result[Keep reported result, else mark lost]
    Result --> Cleanup{Has per-task cleanup?}
    Cleanup -->|No| End[End attempt]
    Cleanup -->|Yes| Move{cleanup_anywhere and moves left?}
    Move -->|Yes| Queue[Queue cleanup to move]
    Move -->|No| Failed[End cleanup worker_lost]
```

An assignment shown never started uses no task retry. Otherwise the task may still run
on the lost worker. A lost result uses the task's retry policy.

A restart that omits an attempt is reconciled similarly, once the old incarnation's lease is
over (60 s from the new one's registration, the master's last word to the old one; stored, so
a master restart counts it afresh); a saved task result is retained. An old incarnation that
registers again with the attempt in its journal keeps it.

## Lost worker with cleanup_anywhere

```{mermaid}
sequenceDiagram
    participant O as Original worker
    participant M as Master
    participant W as Another worker
    O->>M: HandlesAdded (journaled handles)
    Note over M: Worker lease expires, original worker is lost
    M->>M: Keep task result or mark task lost, queue cleanup to move
    Note over M: Wait cancel grace + move wait (40 s default)
    alt No eligible worker
        M->>M: Remain cleaning_up, no worker for the cleanup
    else Worker available
        M->>W: AssignTask (cleanup_only, handles)
        alt Refused
            W-->>M: Rejected
            M->>M: Take back, prefer another worker next time
        else Shown never started, or W lost or restarted first
            Note over M: Take back if never started; otherwise move again
        else Started
            W->>M: Started
            W->>M: TaskEnded
            W->>W: Run cleanup
            W->>M: Finished (cleanup result)
            M->>M: Keep original task result and finish attempt
            M-->>W: FinishedAck
        end
    end
```

Each move counts as a cleanup try; if the receiving worker is lost after
`cleanup_retries + 1` moves, cleanup ends `worker_lost`. A refused worker can be asked again
when no other is available. A handle not delivered before the original worker is lost cannot
accompany the cleanup. If the original worker returns with more handles while the move
still waits, the master takes the move back and gives cleanup to that worker. If the move
was assigned elsewhere or ended, the master sends `CLEAN_REST` with its contiguous handle
count as `cleanup_from`. A handle received past a gap can therefore be cleaned again. The
rest result can arrive after the run ends; a failure after success makes it a [yellow
success](03-life-of-a-run.md#7-the-next-task-and-the-end).

If the worker from which cleanup was first scheduled to move reconnects with a finished cleanup
before the
move takes place, its journaled `Finished` receives `Continue`, so it sends the result again;
the master stores it and drops the move. A report from a later cleanup-only worker keeps the
task result already stored.

A lost worker may only be cut off from the master. A cleanup already running when the cut
starts can overlap a moved one, and a frozen VM cannot stop its task. See
[Cleanup on another worker](../02-dags/15-cleanup.md#cleanup-on-another-worker).

```{mermaid}
sequenceDiagram
    participant O as Cut-off worker
    participant M as Master
    participant W as Another worker
    Note over O: Task runs, connection lost, cleanup held
    Note over O: No word for worker lease (60 s default)
    O->>O: CutOff stops task (lost), cleanup waits
    alt Move waiting and original worker has more handles
        O->>M: Register (attempt and handle count)
        M->>M: Take back move, give cleanup to original worker
        M-->>O: Registered (Continue)
        O->>O: Run cleanup with all handles
    else Move assigned or ended and original worker has more handles
        M->>W: AssignTask (cleanup_only, known handles)
        O->>M: Register (attempt and handle count)
        M-->>O: Registered (CLEAN_REST, cleanup_from)
        O->>O: Stop task if running, clean remaining handles
        O->>M: Finished (CleanupResult.rest)
    else Master still owns the attempt
        O->>M: Register (attempt)
        M-->>O: Registered (Continue)
        O->>O: Run held cleanup
    end
```

## Drain

```{mermaid}
sequenceDiagram
    participant W as Worker
    participant M as Master
    participant P as Task process
    W->>M: Draining
    M->>M: Stop assigning work
    Note over W,P: Grace: 30 s, including 3 s to stop and 2 s to report
    alt Task has cleanup
        Note over W,P: Stop early to leave room for one cleanup try
        W->>P: SIGTERM, then SIGKILL if needed
        P-->>W: Interrupted
        W->>M: TaskEnded (interrupted)
        W->>W: Run cleanup, do not stop cleanup at drain deadline
        Note over W: cleanup_timeout: at most 5 min by default, per try, timeout stops that try
    else Other task still running at stop deadline
        W->>P: SIGTERM
        Note over W,P: drain_terminate_period: 3 s default, SIGKILL remaining process group
    end
    W->>M: Finished
    M-->>W: FinishedAck
    W->>M: Deregister
    Note over W: Report period: 2 s default before grace ends, a cleanup may outlast it
```

The agent waits for an ongoing cleanup; if its container is killed first, the worker is lost.

## Master failover

```{mermaid}
sequenceDiagram
    participant W as Worker
    participant A as Old master
    participant DB as Database
    participant B as Standby master
    Note over A: Master crashes, worker tasks continue
    Note over DB,B: Take over after lease expiry (30 s default)
    B->>DB: Take lease and read state
    B->>B: Mark workers disconnected, leases restart after the old master's lead time
    Note over W: Reconnect backoff: 200 ms first, up to 30 s default and half known lease
    W->>B: Register (journal and roots)
    B-->>W: Registered (Continue, Kill, Ack or CLEAN_REST per entry)
    Note over B: After lead time + worker lease, absent workers are lost
```

With the defaults, restored workers get 20 s of old-master lead time plus their 60 s
worker lease before they are lost. A clean stop releases the master lease, so the standby
can take it without waiting for expiry.

## Parse job

```{mermaid}
sequenceDiagram
    participant M as Master
    participant W as Worker
    M->>W: AssignParse (root and job ID)
    W->>W: Parse files
    Note over W: Per file: 60 s default; timeout is an import error
    W->>M: UploadParseResult (header, then one file per part)
    M-->>W: ParseResultAck
    Note over M: parse_job_timeout: 10 min default, unfinished job is reassigned
```

A `ParsedFile` carries `script_roots`, the script roots its `ScriptOperator`s asked for,
including a missing root that caused an import error. During a DAG parse, the runner asks the
agent `script_declaration` for a reference. The agent answers with the checked declaration
or an error explaining why it could not resolve it.

A file exceeding the master's message limit is reported as an import error; the upload runs
separately from heartbeats.

## Connection job

```{mermaid}
sequenceDiagram
    participant M as Master
    participant W as Worker
    M->>W: ConnectionJob (check or test)
    alt Test
        W->>W: Open connection and run check
        Note over W: connection_test_timeout: 1 min default, stop a timed-out test
    else Check
        W->>W: Render connection reports
    end
    W->>M: ConnectionJobDone (reports)
    Note over M: Job time plus 30 s: no answer means lost, a late answer is dropped
```

## Code changes and warnings

```{mermaid}
sequenceDiagram
    participant W as Worker
    participant M as Master
    Note over W: Scan every 30 s; wait 5 s for stable code (defaults)
    W->>M: CodeVersionChanged (root hash)
    M->>M: Record hash, possibly create parse job
    W->>M: Warnings (replacement list when changed)
    M->>M: Replace stored warnings
```

## Message reference

The timing links point to [Timings](14-timings.md); a dash means no dedicated message deadline.
Repeats are described for the same ID or state, not as a promise that every operation has
identical effects.

### Worker to master on `Control`

Every worker message carries the worker's clock (`WorkerClock`): its number on this stream
(`sequence`, with `Register` at 0), the latest master message it had handled
(`handled_sequence`), the task assignments among those it holds not started yet (their start
being journaled, or waiting in its queue: `held_sequences`), and the latest it had received,
handled or not (`heard_sequence`). A message sent while handling a master message is numbered
before any that names it. An assignment counts as settled only below the lowest held one.

| Message | Sender and when | Receiver action | Repeat safe? | Timing |
|---|---|---|---|---|
| `Register` | Worker on every connection; `queue_depth` its waiting queue (protocol 2.2) | Validate, reconcile journal and `running_triggers`, and reply; queue no more than `slots + queue_depth` there | New connection reconciles again; duplicate live stream refused | [worker lease](14-timings.md#fixed-timings): `SCHEDR_HIDDEN__MASTER__LEASE_TIMEOUT` |
| `Heartbeat` | Worker periodically | Renew lease on arrival, reconcile `running_triggers`, store its pokes' reports (`pokes`) in one statement | Yes | [`SCHEDR_HIDDEN__MASTER__HEARTBEAT_INTERVAL`](14-timings.md#fixed-timings) |
| `CodeVersionChanged` | Worker after root settles or withdraws it | Record hash and possibly plan parse; an empty hash withdraws the root | Yes, same hash | [`[dags] settle_time`](14-timings.md#public-timing-keys) |
| `Started` | Worker before spawn; again for fork | Mark running; update method, keep first time | Yes | — |
| `Rejected` | Worker unable to accept assignment; `withdrawn` (protocol 2.2): given back from its waiting queue, never started there (slower than the cluster, cancelled, draining) | Requeue or select another worker; a withdrawn task goes to a free slot only, no retry used | Stale rejection is ignored | — |
| `TaskEnded` | Worker as cleanup begins | Keep task result, mark cleaning up | Yes, for open attempt | [`[worker] cleanup_timeout`](14-timings.md#public-timing-keys) |
| `HandlesAdded` | Worker as each handle is journaled; all again on `Continue` | Store handles from the assigned worker for a possible moved cleanup; first at each position stands, up to 1 MiB per attempt | Yes | — |
| `AttemptReported` | Worker as a running attempt reports a status or a link (protocol 2.2, decision 513), masked and bounded | Keep it with the attempt while it is open and this worker's: a status appended (at most 100, the first and the latest kept), a link set by its label (at most 10, http or https) | A status sent again is kept twice; a link replaces itself | — |
| `Finished` | Worker after attempt and cleanup | Store result and reply with `FinishedAck`; only from the attempt's current hold (its ID) | Yes, stored result is acknowledged again | [`SCHEDR_HIDDEN__MASTER__HEARTBEAT_INTERVAL`](14-timings.md#fixed-timings) governs resend |
| `Draining` | Worker on shutdown | Stop assignments, mark draining | Yes | [`[worker] termination_grace_period`](14-timings.md#public-timing-keys) |
| `Deregister` | Worker after drain | Mark offline | Yes | [`SCHEDR_HIDDEN__WORKER__DEREGISTER_WAIT`](14-timings.md#fixed-timings) |
| `Warnings` | Worker after registration and on change | Replace warnings | Yes | — |
| `TriggerEvent` | Worker as a trigger finds an event; all unacknowledged again on a new stream | Store the event and queue its run, once per key | Yes | — |
| `TriggerPoked` | Worker when a poke's error state changes; otherwise its reports ride the heartbeat (`Heartbeat.pokes`) | Keep the call time, last error and consecutive failures | Yes | — |
| `TriggerStopped` | Worker when a trigger ends, including on the next stream if disconnected | Free its slot; record `struck` and `code_hash`; a failure can start it again after a wait | Yes | — |
| `ConnectionJobDone` | Worker after connection check or test | Store reports if job is still open | Late or already settled answer is dropped | [`[webserver] connection_test_timeout`](14-timings.md#public-timing-keys) plus job allowance |
| `CleanupStart` | Worker when a `cleanup_anywhere` cleanup's try waits at its barrier (protocol 2.2) | Answer `CleanupGo`: `go` while the attempt is open and the cleanup is this worker's, asked as its current hold; for a `rest` (B169), while this worker owes it, the attempt ended or not | Yes: read only | The process waits half the worker lease, counted from before the question |
| `ApiCall` | Worker for a task's or trigger's `schedr.api` request (its body and key masked with the secrets it read); all unanswered again on a new stream | Check the attempt (or trigger instance) is open on this worker and the route is on the allow-list, then run it through the REST router as the task, outside the core's lock, on the fenced database; answer `ApiAnswer` | Yes: every call carries an `Idempotency-Key` (the task's, or one made for it) | The agent gives up after a minute (503 naming the key); over `[grpc] max_message_size` it answers 413 itself |

### Master to worker on `Control`

Every master message carries the master's clock (`MasterClock`): its process's timeline,
master time (its monotonic clock) as it was sent, its own number on this stream (`sequence`,
from 1), the latest worker message number it had from this stream (`heard_sequence`; `0`:
only the `Register`), its wall clock, and its lease epoch (raised at each takeover; a worker
that has seen an epoch ends a stream from a lower one, unless the higher one has been silent
for a whole lease). Every deadline the master and its workers must agree on is a master time;
a worker reads master time from these, counting from when it sent the message a stamp names.
No deadline reads the wall clock it carries.

| Message | Sender and when | Receiver action | Repeat safe? | Timing |
|---|---|---|---|---|
| `HeartbeatAck` | Master as each `Heartbeat` arrives, while it leads and the stream is the worker's current one (not one a newer registration replaced) | Note the master as heard (its clock, as on every master message, names the heartbeat it answers); silence for the worker lease ends the stream; `cleanup_anywhere` tasks stop then, or sooner once master time may have passed the last stamp plus the lease | Yes | [`SCHEDR_HIDDEN__MASTER__LEASE_TIMEOUT`](14-timings.md#fixed-timings) |
| `Registered` | Master after `Register` | Apply timing, journal decisions and `script_uses` (`RootUses` per DAG root); ignore an answer at least a lease old and register again | Decisions reconcile entries | [`SCHEDR_HIDDEN__MASTER__LEASE_TIMEOUT`](14-timings.md#fixed-timings) |
| `ScriptUses` | Master when the script roots sent for DAG roots change | Replace the uses (`RootUses` per DAG root); fold the used script roots' hashes into each DAG root's reported hash, withdrawing a DAG root that uses a script root this worker lacks (decisions 301, 303, 304) | Yes, it replaces; an omitted root uses none | — |
| `AssignTask` | Master after storing assignment | Validate and start attempt, or reject it; a later message naming it as handled, with neither before, shows the master it never started; `run.event_json` carries an event run's event (a Parcels trigger's run's: its Parcel); `parcels_json` the Parcels a script's `parcels=` reader took, read by `schedr-ctx parcels list` (protocol 2.4); `cleanup_only` plans and runs the moved cleanup with its handles, requiring the cleanup script rather than the task script for a script cleanup; `resource_cleanup` marks a resource cleanup so the worker supplies its default timeout if needed | Existing attempt ID is ignored | — |
| `AssignParse` | Master when root needs parsing | Parse root and upload result | A job for a root and hash already being parsed isn't started again: the running parse answers it (B235) | [`[master] parse_job_timeout`](14-timings.md#public-timing-keys) |
| `CancelAttempt` | Master on cancellation or reconnect | Stop running task, including a resource cleanup task; leave per-task cleanup alone | Yes | [`[master] cancel_grace`](14-timings.md#public-timing-keys) |
| `AssignTrigger` | Master when a DAG's trigger should run and has no worker | Run it on a watcher slot from its bookmark, with the previous consecutive `failures`, without an attempt | Yes | — |
| `CancelTrigger` | Master when a trigger should stop: paused, moved, new code, or reported and not current | Stop it | Yes | — |
| `TriggerEventAck` | Master when an event is stored, or is an old instance's | Let the trigger go on to the next one | Yes | — |
| `FinishedAck` | Master after storing `Finished` | Forget journaled result | Yes | — |
| `CleanupGo` | Master on `CleanupStart` (protocol 2.2) | `go`: let the waiting process through, the cleanup started; else nothing runs here, as for `Kill`. One for no waiting try is dropped | Yes | A late one finds the process gone; the try is made again |
| `MaintenanceDrained` | Master on `schedr workers drain` or `resume` (protocol 2.2; DN33); `Registered.drained` says the same after a reconnect | The worker tells its extensions' services `drained` or `resumed`; they keep running. Its work stops or resumes as before, by the master not assigning it | Yes | A lost one is said again by `Registered.drained` at the next session |
| `ApiAnswer` | Master when an `ApiCall` ran or was refused (403 off the list or not this worker's) | Hand the status and body to the call of that `request_id`; one for no pending call is dropped | Yes | An answer over the message limit is a 502 |
| `ConnectionJob` | Master for a check or test | Run one job, return reports | Do not rely on repeated execution being harmless for a test | [`[webserver] connection_test_timeout`](14-timings.md#public-timing-keys) |

### RPCs

`UploadParseResult` is client-streaming and `FetchInputs` is server-streaming; they run
alongside `Control`, despite being separate calls.

| RPC | Caller and when | Receiver action | Repeat safe? | Timing |
|---|---|---|---|---|
| `Control` | Worker on connection | Register and exchange control messages | Reconnection reconciles journal; a live duplicate is refused | [`SCHEDR_HIDDEN__WORKER__RECONNECT_BACKOFF_FIRST`](14-timings.md#fixed-timings), `SCHEDR_HIDDEN__WORKER__RECONNECT_BACKOFF_MAX` |
| `UploadParseResult` | Worker after parse | Accept header and file parts, acknowledge job | Matched by root, content hash and schedr version, not by job ID; a result for code already parsed keeps a stored success, replacing only files that failed transiently or were missing | [`[master] parse_job_timeout`](14-timings.md#public-timing-keys) |
| `FetchInputs` | Worker when `AssignTask` says inputs are external | Stream inputs for attempt | Read-only; repeat while assignment is available | — |
