# workers

Worker lifecycle, memory protection, environment, drain.

Hand-written parts and generated blocks: `make records` writes the blocks between the marker lines from the decisions whose `topic` (or `also`) is this one; edit the decisions for those, the rest by hand.

## Invariants of master time

Rules a change has to keep. The reader's account, with the defaults drawn out, is
[The master clock](/03-guide/17-master-clock.md) (`docs/03-guide/17-master-clock.md`). Master time is `clock::monotonic`: the
wall clock at the process's first reading, plus `Instant` since, on `clock::timeline`.
`service::stamp_of` puts that timeline, master time rounded down to a millisecond (`master_ms`),
the latest worker message heard, the wall clock (for people) and the lease epoch on every master
message; `session::Session::send` numbers it (`sequence`).

### The worker's bound is earlier than master time

A deadline is reached only once the worker's bound says so. That stops a late message, a drifting
clock or a frozen VM from leaving a `cleanup_anywhere` task running after the master has moved
on. With no sample, `past` is already true. The cutoff treats a missing sample differently,
below.

Master time `X` ms may be reached at `sent + d`, where `sent` is when this session sent message
`heard_sequence` and `d` is `(X − master_ms − 1)` ms with `d / 1000` taken off. The `− 1` ms is the
stamp rounded down (`Timestamp::as_millisecond`): the true instant is up to 1 ms later. The
thousandth is `DRIFT_PER_MILLE` (1): each clock slews by at most 500 ppm, so the two by at most
1000 ppm, 0.1 %. `past` is true at that instant, and with no sample, a negative span, or a pause.
A pause is this machine's wall clock ahead of its boot clock (`CLOCK_BOOTTIME`) by more than 1 s
plus 0.2 % of the boot time since the sample (`PAUSE_SLACK`, `PAUSE_PER_MILLE`). The bound uses the
tightest sample whose send is at most the window before the newest sample's send
(`DEFAULT_SAMPLE_WINDOW`, 10 min, `SCHEDR_HIDDEN__WORKER__MASTER_SAMPLE_WINDOW`,
`MasterTime::with_window`); a sample at least as tight replaces
the looser ones before it, so the 0.1 % is counted from a recent send. Another timeline drops the
samples. The next sample after a pause replaces them.

Kept by `master_time::MasterTime::heard` and `MasterTime::past` (the bound itself is `reached_at`,
private, in that file); the stamp by `service::stamp_of` and `clock::monotonic`. Decisions 442 and
447. Breaks `master_time::tests::a_deadline_counts_from_the_send_of_what_the_master_had_heard`,
`an_equally_tight_later_sample_replaces_an_hours_old_one`,
`a_pause_the_boot_clock_didnt_count_makes_every_deadline_passed`,
`window_tests::the_tightest_sample_is_taken_over_the_window`, and
`clock_sim::a_worker_keeps_master_time_rules_whatever_the_delays_drift_and_stalls` (the file says
removing the drift allowance fails it at once). A stall shorter than the pause slack is unseen and
leaves the bound that much late; the simulator allows exactly that (`run`'s `unseen`). No test
measures a stall just under the slack.

### No start after the master has taken the attempt back

The master takes an unstarted assignment back only once it knows the worker never started it.
Both sides number their messages on a stream and name the latest they had from the other: the
master's `MasterClock.sequence` and `heard_sequence` (the latest worker message received), the
worker's `WorkerClock.sequence`, `handled_sequence` (the latest master message handled),
`held_sequences` (the assignments among those not started yet) and `heard_sequence` (the latest
received, handled or not; decision note 53); below the lowest held, handled is settled. The
worker handles master messages one at a time, and what it sends while handling one (`Started`,
`Rejected`) is numbered and queued before any message naming it. One stream keeps that order.
So a worker message naming an assignment's number, read with no `Started` or `Rejected` of it
before, proves it never started there. No start deadline exists: none on the assignment, none
on the worker, none in `expire` (decision 460; 442's deadline and 450's grace are superseded).

Not proven, the attempt stays with its worker, and only the worker's fate ends it:

- the same process registering again (same incarnation): its journal holds every assignment it
  accepted, so one not started and not reported is taken back (`unreported_unstarted`); what the
  old stream still carries, the worker drops;
- a new incarnation: proven never started on the old stream, taken back (`take_back_unstarted`);
  otherwise held as a started one, a lease from when the old
  process was last heard (decision 443, its note 133), then `lost`;
- the worker lost: proven, `assignment_expired`; otherwise `end_lost` (it may run there; for a
  `cleanup_anywhere` task, `move_cleanup`).

A moved cleanup counts as unstarted on its new worker while `moving` (assigned, not started),
whatever `started` says of its task. Proven, `take_back_cleanup`, no move used.

The worker's side is `agent::ToMaster::send` (numbers and stamps under the outbox's lock, so in
queue order) and `ToMaster::handled` after `on_master` returns. The master's is
`session::Session::send` (numbers and queues under one lock), `Hub::deliver` recording
`Arrivals::assigned`, `read_stream` recording `Arrivals::read` before the message waits for the
lock and `Arrivals::answered` on `Started`, `Rejected` or `Finished`; `Arrivals::never_started`
decides, and `dispatch::expire`, `forget_worker`, `incarnation_replaced` and
`unreported_unstarted` ask it. A new stream forgets the old one's numbers (`new_stream`), so
nothing from an old stream is trusted on a new one. While the worker may come back,
`dispatch::may_come_back` keeps the attempt out of `expire` (F14).

Breaks `dispatch::tests::an_unstarted_assignment_is_taken_back_once_its_worker_shows_it_never_started`,
`a_replaced_incarnation_gives_back_what_it_surely_never_started_and_holds_the_rest`,
`the_same_process_registering_again_gives_back_what_its_journal_lacks`,
`a_moved_cleanup_its_worker_surely_never_started_waits_again_at_once`,
`core::tests::a_lost_workers_attempt_not_known_unstarted_may_have_run_and_ends_lost`,
`master_time::tests::the_outbox_numbers_each_message_and_echoes_what_was_handled`. In
`clock_sim/master.rs` the real core and two workers on one clock check that no worker starts an
attempt the master ended; trusting an unknown attempt as never started (`Weakened::Echo`) makes
it fail, and `an_assignment_whose_worker_cant_report_isnt_started_again_beside_it` replays B240.

### The worker's cutoff is the earliest of the receipt, the stamp and what the master heard

A `cleanup_anywhere` task stops at the earliest of the worker lease after the last message received,
the bound of the last stamp's `master_ms` plus the lease, and the lease (less 0.1 %) after this
session sent the latest message a stamp's `heard_sequence` named. The cleanup gate waits on that same
instant, and a reconnect keeps it until the new session has a sample. A message held on the way
cannot push the stop later than the receipt bound (decision 252); the stamp pulls it earlier
(decision 445); the heard heartbeat's send pulls it to before the master's loss (decision 453).

`cutoff = min(heard + lease, bound(last.master_ms + lease), heard_sent + lease - lease/1000,
carried)`, with `bound` the first rule's; the third is zero after a pause. With no sample and nothing carried, `cutoff_in` is `None`, not zero, and only
`heard + lease` remains. A `Registered` that names heartbeat 0 is a sample. The master loses the
worker when `master_time > last_worker_message + lease`: the later of the last arrival
(`service::read_stream`, `Arrivals::arrived`, before the lock) and the last handled message
(`core::heard_from`). `core::tick_into` compares them. It hands the cleanup on when
`master_time >= that loss + cancel_grace + cleanup_move_wait` (`core::MasterCore::new` adds the
two into `with_cleanup_move_wait`; `dispatch::move_cleanup`, `assign_cleanups`). After a restart
the wait is a whole one from when this master first sees it. Where the last stamp is the answer to
that last worker message, `bound(stamp + lease)` is before the loss and the move is a grace and a
move-wait later, so the worker has stopped. A later master send is stamped at send
(`service::deliver`) and moves the worker's `heard` and `last.master_ms` without moving
`last_worker_message`; it carries the same `heard_sequence`, so `heard_sent` stays, and the master
received that heartbeat no earlier than its send: `heard_sent + lease` (on a clock at most 0.1 %
fast) is at or before the loss, and the worker has stopped a grace and a move wait before the
move, whatever the master sends. `stop_cut_off` also stops every trigger. The timer is armed only while `gates` is
non-empty, so a worker with no `cleanup_anywhere` task does not run this cutoff.

`agent::lease_deadline` takes the min; `agent::master_cutoff` and `master_time::cutoff_in` are the
master-time side (`MasterTime::heard` sets `heard_sent`); `agent::open_session` stores it in `carried_cutoff` before `MasterTime::open`
forgets the samples; `agent::heard_master` drops the carried instant once `cutoff_in` is `Some`.
`agent::publish_deadline` is what `attempt::CleanupGate::passes` reads, and `agent::on_alive`
recomputes it. Decisions 445 and 252. Breaks
`master_time::window_tests::the_cutoff_counts_from_the_last_stamp_on_master_time`,
`the_cutoff_counts_from_the_send_of_what_the_master_last_heard`,
`agent::tests::a_reconnect_keeps_the_cutoff_the_last_stamps_set`,
`the_cleanup_gates_read_the_master_time_cutoff`,
`a_master_gone_silent_stops_a_task_whose_cleanup_may_move`, and the simulator's check that a worker
still inside `cutoff_in` is within a lease of when the master last heard it (heartbeats lost one
way included). The move wait breaks
`dispatch::tests::a_lost_workers_cleanup_waits_for_a_task_it_cant_see_to_stop`, and
`clock_sim/master.rs` runs the worker's cutoff and the master's move on one clock
(`Weakened::MoveWait` makes it fail).

### A replaced incarnation's attempts stay held for a lease

A new incarnation registers at once. The attempts the old process had started, and that the new
journal does not report, end `lost` only once a worker lease of master time has passed since the
old process was last heard, as for a worker that never comes back. That stops a retry, or a moved
cleanup, from overlapping the old process while its own cutoff is still ahead. The old stream is
answered no more, so what it still brings does not push that moment out.

The mark is at registration: `dispatch::incarnation_replaced` keeps `started && !moving &&` not
reported and not held already, `attempts::mark_replaced` stores `replaced_at`, and
`replaced_since` keeps the old process's last word (`Arrivals::own_word`, in `core/last_word.rs`),
no earlier than a deposed master's last answers (`deposed_until`). A later replacement leaves it as
it is: it is the word of the process the attempt ran in.
`dispatch::end_replaced` ends one when `master_time >= replaced_since + lease` (`duration_since <
lease` waits). After a restart the row is still marked and the lease is counted from when this
master first sees it (`or_insert`). `HeartbeatAcks::answer` sends nothing once `is_current` is
false. A journal that reports the attempt clears the mark (`dispatch::reported`), so a continue is
not ended when the hold runs out. While the old process still has a sample and a heartbeat of its
was named as heard, it cuts off by `heard_sent + lease`, at or before its last word plus the lease
(the cutoff above, decision 453), which is when `end_replaced` may end the attempt; the suspend and
unseen-stall limits below can make that stop late, and before a session's first heartbeat is
answered only `heard + lease` and the last stamp's bound hold, as for a lost worker. Decision 443
and its note 133. Breaks
`dispatch::tests::a_replaced_incarnation_loses_only_its_started_unreported_attempts` (still open at
one second under the lease, ended on it),
`core::tests::a_replaced_incarnations_hold_survives_a_master_restart`,
`service::tests::a_replaced_stream_gets_no_more_heartbeat_answers`, and `clock_sim/master.rs`:
an incarnation replaced while the old process runs on, no two processes of a task instance at
once; without the hold (`Weakened::Hold`) it fails, as without the move wait
(`Weakened::MoveWait`).

### A new leader waits out the deposed one, and a worker fences an older epoch

A worker the new leader has not heard from is lost only after a lead plus the worker lease, the
lead being as long as a deposed master may still answer. A worker that has seen a lease epoch
refuses a lower one until a worker lease passes with no word from the higher one. Together they
stop the deposed master, still answering, from keeping a worker alive past the moment the new
leader retries its work, and they stop a restored database (its epoch goes backwards) from being
followed while the deposed master is still sending. Two masters writing at once is the database
lease, not this clock: `lease::Leadership::fenced_db` refuses a write once the lease moved on.

The deposed master leads while its monotonic clock is strictly before
`renewal_start + (lease_period − query_timeout)` (`lease::lead_time`, `Leadership::leads`). It
acks only while `leads` is true (`HeartbeatAcks::answer`). The new leader sets a restored worker's
`heard` to `now + takeover_wait` with that same lead (`roles::master_settings`,
`core::MasterCore::restore`) and loses it when `master_time > heard + lease` (`tick_into`): at
`restore + lead + lease` it is still held, and the next instant it is lost. Every stamp carries
`lease_epoch` (`service::with_epoch`). `agent::older_leader` refuses while
`epoch < highest` and the silence from the highest is strictly under the lease (or the lease is not
known yet); at a lease of silence the lower epoch is followed. That holds only while the lead is
shorter than the worker lease, so the higher epoch has stopped sending before the fence drops:
`loader::check_lease` refuses `lease_period − query_timeout >= lease_timeout`. Decision 444.
Breaks `core::tests::a_restarted_master_restores_workers_and_counts_their_lease_from_its_start`
(restored at 100 s, still held at 180 s, lost at 181 s: 20 s lead + 60 s lease),
`agent::tests::a_lower_epoch_is_followed_once_the_higher_has_been_silent_for_a_lease`,
`loader::tests::a_master_lead_not_shorter_than_the_worker_lease_is_refused`. No test runs a deposed
master's lead clock against the new leader's `takeover_wait`.

### A wall clock never decides whether work is still alive

Assignment expiry, worker loss, a parse job (`parse_jobs::expire`), a connection job (the deadline
`tick_into` stores) and a moved cleanup's wait (`move_not_before`) count on master time. A step of
the wall clock therefore takes nothing back and loses no worker
(`core::tests::a_wall_clock_jump_takes_nothing_back_and_loses_no_one`). Decision 442.

The handed wall clock is still read for four decisions, each one this master makes about a time it
stored or a person set. A jump can fire one early or hold it; it cannot agree with a worker that a
process is alive.

| Still the wall clock | Where | Why it is safe |
|---|---|---|
| Schedules | `scheduler::Scheduler::pass` | Fire times are the times people set, stored with the run. |
| Set-aside | `dispatch::assign_into` (`set_aside` against `now`) | How long this master waits before retrying an assignment that failed on its own. |
| A sensor's `max_wait` | `dispatch::deadline`, from the stored start | How long the wait may last, on the time stored with it. |
| The script-root grace | `core::script_uses_at` | How long this master has gone without a report, from its own start and the last report. |

The stamp's `wall_ms` is compared with the worker's wall clock over the round trip
(`master_time::wall_skew`, warned once a session in `agent::heard_master`, decision 449). That
warning is for people. The worker's wall clock is also read against its boot clock to see a pause,
inside the bound above. No test pins these four staying on the wall clock.

### Known limits, kept on purpose

Each is one line; the reader's page has the diagrams.

- An assignment its worker may have started, never named by any of its messages before the worker was lost, ends `lost` using a retry, though it may never have run (the guide's Known limits; decision 460). No test drives that cost on purpose.
- A jump of the master's monotonic clock, some moves of a virtual machine, is not caught. Wall-clock steps are (the guide's Known limits). No test.
- The worker's timers stop in a suspend. `on_alive` re-reads the cutoff from the boot clock every `alive` (5 s, `ALIVE_INTERVAL`), so a `cleanup_anywhere` task can stop up to 5 s late (the guide's Known limits). No test drives a suspend.
- A stall under 1 s plus 0.2 % of the boot time since the sample is unseen, and the bound stays late by that much (the guide's Known limits; `clock_sim` allows it and does not fail on it).
- The cutoff the last session computed stands over a reconnect until the new session's first sample (the guide's Known limits; `a_reconnect_keeps_the_cutoff_the_last_stamps_set`).
- At the end of a replaced incarnation's lease the old process has stopped only its `cleanup_anywhere` tasks and, when the cutoff fired, its triggers. An ordinary task can still overlap the retry, as with a lost worker (the guide's Known limits; decision 443; `agent::tests::a_master_gone_silent_ends_the_stream_and_leaves_other_tasks_running`).
- A worker of protocol 1.0 (1.0.0rc1) or the 0.1 preview, which doesn't number its messages, is refused by protocol 2.0 (the guide's Known limits; decision 460; `version::tests::the_master_refuses_an_earlier_schedrs_worker`).


## Invariants of a worker's session

Rules a change to registration, streams or their ends has to keep (M5.3i, DN43, D531). A
worker's **session** (`session::Session`) is its current stream: its sender and numbering, its
heartbeats heard, whether it ended or is stuck. The sessions are one map, published with
`arc-swap` and read without a lock (`session::Sessions`: deliveries, the readers' checks, the
heartbeat answers); its writer (`session::SessionWriter`) is reached only through
`MasterCore::sessions_mut`, so every change is made under the core's lock, beside the core's
connection (live, incarnation, newest number) and the dispatcher's worker (`connected`). The one
write beside it is `Sessions::close_all` when the master stops: a registration publishing
meanwhile is closed by it or refused (its compare-and-swap re-checks the closing). Arrivals keeps
each worker's stream numbers (`Arrivals::registered`, under the core's lock just before the
session is published) and checks them under its own lock where a reader records.

Two states are allowed on purpose. A stream found full is marked **stuck**: every reader sees it
as gone at once, and the core takes it out (`Hub::disconnect_stuck`). And a stream that ended
with results still queued has its session taken out at once while the connection stays live until
the round handles that end (M5.2cB, B267).

1. **One current stream, named alike everywhere.** The core's connection is live exactly when the
   dispatcher has the worker connected, the hub holds a sender for it, and Arrivals' latest stream
   is that sender's; a stream is current only once all of them say so, and goes not current in all
   at once.
2. **Only the current stream records.** A reader, answer or queued message of a stream no longer
   current changes nothing: no arrival, start, answer or state.
3. **A registration is all or nothing.** Refused, left or failed at any step, it leaves the
   worker's session, connection, number and dispatcher entry as they were before it, and keeps no
   start of its own journal beside another stream's.
4. **A reported start protects its attempt** until the round handled it, the worker registered
   again (its journal decides), or it was lost: never erased by another stream's or registration's
   end.
5. **The number only rises within an incarnation.** A `Register` numbered at or below the newest
   accepted one of its incarnation is refused; an undone registration restores the newest before
   it, never a number never accepted.

M5.3g's six reviews (2026-11-26), each finding against the rule it broke (rounds, findings):

| Rule | Findings | Kept since M5.3i by |
|---|---|---|
| 1 | round 1: a replaced stream kept running; 5: an undone registration left the worker connected at the dispatcher; 6: so did `register`'s half-way failure | `MasterCore::not_live` (the core, the dispatcher and the session together); `SessionWriter::install` and `replace_out` ending a replaced session; the writer reachable only through the core |
| 2 | round 2: a superseded stream's reader recorded arrivals and starts; 3: answers not scoped to their stream; 2: one look at the streams per message | Arrivals' `*_on` checks under its own lock; `Sessions::is_current` (no lock) for the readers' loops and the heartbeat answers |
| 3 | round 1: a failed registration kept its number; 3: a stream numbered before it was put in place, the replacement allowed when not leading; 4: a registration never put in place not undone, closing not checked; 5: a left registration of an unknown worker kept its starts | one undo on every failing exit: `MasterCore::registration_undone` with `BeforeRegistration`; the `Registering` guard and `keep()` |
| 4 | round 2: a dropped message erased a start; 3: a refused or left registration took away a live stream's starts; 4: a left one kept them only if it would have been accepted | the guard owning its journal's starts (`registering_starts`) |
| 5 | round 1: only an acceptable registration replaces (B267's case kept); 5: the restore after an undo | `MasterCore::check`; `BeforeRegistration` putting back the incarnation's number only |

The rest were tests (waits that pass on silence, timing) and the agent's limit and jitter
(DN41), outside the session.

## Current

<!-- generated by scripts/records.py: current -->
### `workers/trust`

- **`workers/trust/trusted`** (built; D101): Tasks run as the agent's user and can act as their
  worker; sender checks guard against confused workers; teams kept apart run separate deployments.
- **`workers/trust/pass-env`** (built; D333): Parsing and the fork server get all of `[worker]
  pass_env`, as tasks do; it must hold no secrets (parse tracebacks aren't masked).
- **`workers/trust/isolation`** (built; D512): One task's fault never fails another: each task
  keeps its own process (no shared event loops, no watcher-slot extensions); wait steps share a
  watcher host as their public API, nothing of schedr's built on it.

### `workers/memory`

- **`workers/memory/budget`** (built; D436, D437): `memory=` on a task or operator replaces the
  worker's default budget, the watchdog killing the task above it; a worker takes a task whose
  budget fits its pod limit less the agent's reserve, else it waits queued ("no worker has memory
  for 8 GiB").
- **`workers/memory/hard-cap`** (built; D50, D438): `hard_memory_limit=True` also sets
  `RLIMIT_DATA` to the budget through `schedr task-exec --data-limit`; a capped Python task is
  spawned through it, never forked.

### `workers/liveness`

- **`workers/liveness/master-time`** (built; D442, D447, D449): Every liveness deadline is master
  time: the leading master's monotonic clock stamped on its messages; a worker bounds it from its
  tightest sample of the last 10 minutes; a wall-clock skew over 2 s is warned once a session,
  never a deadline.
- **`workers/liveness/lease`** (built; D281, DN14): A worker closes a stream silent for its lease
  and ignores what arrives after; a start is refused at the master-time deadline too.
- **`workers/liveness/cutoff`** (built; D445, D453): A worker without word from the master stops
  its `cleanup_anywhere` tasks at the earliest of: a lease after its last message received, master
  time possibly past the last stamp plus the lease, and a lease (less 0.1 %) after it sent the last
  message the master named as heard.
- **`workers/liveness/run-twice`** (built; D280, DN38): A disconnected or frozen worker can make a
  task run twice (tasks should be idempotent); chaos records the permitted overlaps as
  `tries_run_twice` and fails on any other.
- **`workers/liveness/incarnations`** (decided, R1.5.2j; D443, DN133): When a worker registers as a
  new incarnation, the started attempts its journal doesn't report end `lost` only once a lease has
  passed since the old incarnation was last heard, or since a deposed master may last have answered
  it; the hold is stored with each attempt.
- **`workers/liveness/takeover`** (built; D444): After a takeover a worker the new leader hasn't
  heard counts as lost only a lead time plus a lease after it began leading; workers refuse
  messages from a lower lease epoch until a lease passes without word from it.
- **`workers/liveness/connecting`** (built; D524, D526, DN41): Connecting has a 5 s limit and
  registering 10 s doubling up to 8 tries; a worker whose heartbeats go unanswered for 25 s
  (hidden; at least two heartbeats) ends that connection and opens its next, never ending a task.
- **`workers/liveness/simulator`** (built; D446, DN56): A deterministic simulator
  (`crates/schedr-agent/tests/clock_sim.rs`) checks the liveness rules on virtual clocks: no start
  after expiry, nothing open for ever, no retry within a replaced incarnation's hold, no moved
  cleanup beside the worker it left, one trigger call at a time.

### `workers/stream`

- **`workers/stream/database-trouble`** (built; D108, D115): Transient database trouble ends a
  worker's stream (a statement cut off at the query limit tried once more first), the worker
  registering again; data faults keep it open (a refused `Finished` becomes an acknowledged
  `result_not_stored` failure).
- **`workers/stream/turns`** (built; D396, D397, D484, D501, D505): A worker's turn takes up to 80
  messages (hidden), `Started`s then `Finished`s each stored as one batch; turns queue what moves
  runs forward for the round to handle; the core lock is released during database calls.
- **`workers/stream/sessions`** (built; DN43, D531): One record per worker owns its session under
  the core's lock; hot paths read sessions lock-free from a map published with arc-swap, copied on
  each change.

### `workers/drain`

- **`workers/drain/deregister`** (built; D495): A stopping worker, its tasks done, sends
  `Deregister` and waits for the master to end the stream, until the drain's `deregister_by`
  (`SCHEDR_HIDDEN__WORKER__DEREGISTER_WAIT`).
- **`workers/drain/cleanup-fits`** (built; D497): Unset, `[worker] cleanup_timeout` is the shorter
  of 5 minutes and the room the grace leaves (25 s of the default 30 s); one set by hand that
  doesn't fit is kept and warned about.
- **`workers/drain/resume`** (built; D109): A resume command is applied once; a failed search for
  its parse jobs is retried each round until it succeeds or the worker is drained again.

### Decisions behind it

- D50: Limited tasks start through schedr task-exec
- D101: Workers and the DAG code running on them are trusted
- D108: Database trouble ends the worker stream; data faults are handled separately
- D109: Retry a resumed worker's failed follow-up each round
- D115: Only database trouble ends a worker stream
- D130: Offline workers have no problem on the Deployments graph
- D280: A disconnected or frozen worker can cause a task to run twice
- D281: An assignment cannot start after its worker lease expires
- D333: Worker pass_env reaches parsing and the fork server
- D396: B184 is fixed in M4B: set-based writes, a run settled once per turn, the journal in groups
- D397: A turn's messages are stored in groups by type; savepoints later
- D436: A task's own memory budget is `memory=`; the hard cap `hard_memory_limit=`
- D437: A task's budget is placed within a worker's pod limit
- D438: The hard memory cap is `RLIMIT_DATA`
- D442: One monotonic clock for the cluster: master time
- D443: A replaced incarnation's lost attempts wait out its lease
- D444: A new leader waits out the deposed one; workers fence older epochs
- D445: The worker's cutoff on master time as well
- D446: A simulator checks the liveness rules on virtual clocks
- D447: The worker's best clock sample is taken over a window
- D449: A clock-skew warning from the master's wall clock
- D453: A worker's cutoff counts from the send of the last heartbeat the master heard
- D480: The core lock released at the end of each transaction; one turn for all workers only if commits limit
- D483: A command is one transaction, the core lock released between commands; it reads only its own DAG
- D484: A worker's turn takes up to 80 messages
- D495: A stopping worker waits for the master to take its Deregister
- D497: An unset cleanup timeout fits in the grace period
- D501: The master's core lock is released during database calls
- D505: Only the round moves runs forward: turns queue a worker's starts and results for it
- D507: A worker's journal writes beside its loop; a start in flight holds its assignment unreported
- D512: One task's fault never fails another: no shared-loop extensions or tasks; wait steps stay our API, no lifecycle built on them
- D524: A worker leaves a master that accepts it and says nothing: connecting and registering have limits
- D526: A worker leaves a connection whose heartbeats go unanswered, well before the lease
- D530: The registration path keeps its structure: no single owner of a worker's registration
- D531: A worker's sessions published lock-free: one map copied on each change (arc-swap)

### From other topics

- A cancelled process group keeps its remaining grace period (D100, `task-processes`; built M4.3e)
- Show node problems on the Deployments graph (D129, `observability`; built M4.4b)
- Teams requiring isolation run separate deployments (D173, `secrets`; rule)
- Connection checks and tests run on a selected worker (D193, `connections`; built M4.7c)
- A connection test runs without a task slot (D199, `connections`; built M4.7c)
- Connection tests default to a 60-second timeout (D200, `connections`; built M4.7c)
- Command connection files default to memory-backed storage (D201, `connections`; built M4.7b2)
- Cancellation does not stop a running per-task cleanup (D219, `cleanup`; built M4.8b)
- A lost worker fails the run when its declared cleanup cannot move (D220, `cleanup`; built M4.8b2)
- Cleanup anywhere waits when no worker can take it (D221, `cleanup`; built M4.8b2)
- Task and cleanup results are reported separately (D229, `cleanup`; built M4.8b2)
- Per-task cleanup defaults to the worker cleanup timeout (D235, `configuration`; built M4.8f)
- Inline server timings use the hidden configuration (D240, `configuration`; built M4.8u)
- `cleanup add` returns after journaling and sending the handle (D242, `cleanup`; built M4.8b)
- A cleanup moved to another worker keeps the same attempt (D243, `cleanup`; built M4.8b2)
- Each cleanup move counts as a try (D247, `cleanup`; built M4.8b2)
- A journaled cleanup waits for the master’s `Continue` (D248, `cleanup`; built M4.8b)
- A cleanup can outlast the pod grace period (D249, `cleanup`; built M4.8b)
- Warn about cleanup timeout at assignment once per task (D250, `cleanup`; built M4.8b)
- A disconnected worker stops tasks with `cleanup_anywhere` (D252, `cleanup`; built M4.8b3)
- A disconnected task’s cleanup waits for the master (D253, `cleanup`; built M4.8b3)
- A task ending while disconnected holds its movable cleanup (D254, `cleanup`; built M4.8b3)
- A cleanup already running continues after disconnection (D255, `cleanup`; built M4.8b3)
- A moved cleanup waits after the worker lease (D256, `cleanup`; built M4.8b3)
- A task stopped on disconnection is `lost` (D257, `cleanup`; built M4.8b3)
- The master acknowledges each worker heartbeat (D258, `protocol`; built M4.8b3)
- A moving cleanup's result from the worker it moved from counts (D282, `cleanup`; built M4.8z)
- A master that is not leading is unready and refuses streams (D297, `components`; built M4.8z)
- Workers withdraw DAG roots when required script roots are missing (D303, `scripts`; built M4.9b)
- Worker reconnect waits are capped at half the master's lease (D307, `cleanup`; built (B168 fixed))
- The returning worker cleans handles the master never received (D308, `cleanup`; built (B169 fixed))
- A watcher host serves one interpreter and code set (D320, `wait-steps`; built M4.11a2)
- Watcher hosts stop when their last watcher ends (D334, `wait-steps`; built M4.11a2)
- The UI shows watcher hosts and switched-off sensors (D343, `observability`; built M4.11a4)
- Running cleanup continues past the drain deadline (D346, `cleanup`; built M4.11a4)
- Masters, workers and the webserver report their memory and CPU (D463, `observability`; built M5.1h)
- A round releases the core lock between its batches of assignments (D469, `assignment`; built M5.1c1)
- The round's slow parts on due flags; what is read before the lock is only what the round alone writes (D506, `assignment`; built M5.2cB4)
- A worker's waiting queue: ready tasks past its slots, given back when slower than the cluster (D509, `assignment`; built M5.2e)
- Extensions: a task kind run by a plugin executable the open worker supervises (D510, `task-processes`; built M5.2i)
- A worker may use the db secret storage by opting in, warned; one without a default storage refuses secrets loudly (D511, `secrets`; built M5.2h6)
- Connections are numbered: Register carries which connection of its process it is (D525, `protocol`; built M5.3g)
<!-- end of current -->

## Replaced

<!-- generated by scripts/records.py: decisions -->
- D468 (superseded by D480): One inbox for all workers: a turn takes every worker's messages, in phases
- D455 (superseded by D460): A lost worker's unstarted attempt whose cleanup may move waits as its cleanup would
- D450 (superseded by D460): The master expires an assignment two heartbeats after its deadline
- D395 (superseded by D397): M4B without a measuring step; 20 messages a turn
<!-- end of decisions -->

## Where in code

<!-- generated by scripts/records.py: code -->
- `crates/schedr-agent/src/agent.rs` (D193, D243, D248, D254, D255)
- `crates/schedr-agent/src/agent.rs::DEREGISTER_WAIT` (D495)
- `crates/schedr-agent/src/agent.rs::NO_WORD` (D252)
- `crates/schedr-agent/src/agent.rs::connection_jobs` (D199)
- `crates/schedr-agent/src/agent.rs::cut_off` (D252)
- `crates/schedr-agent/src/agent.rs::warned_room` (D250)
- `crates/schedr-agent/src/agent/assign.rs::abandon_starts` (D507)
- `crates/schedr-agent/src/agent/assign.rs::check_queue` (D509)
- `crates/schedr-agent/src/agent/assign.rs::start_group` (D507)
- `crates/schedr-agent/src/agent/assign.rs::start_journaled` (D507)
- `crates/schedr-agent/src/agent/assign.rs::start_queued` (D509)
- `crates/schedr-agent/src/agent/code.rs::report_changes` (D303)
- `crates/schedr-agent/src/agent/executor.rs::kept_cleanup` (D229)
- `crates/schedr-agent/src/agent/session.rs::cut_off_at` (D445)
- `crates/schedr-agent/src/agent/session.rs::cut_off_if_late` (D281)
- `crates/schedr-agent/src/agent/session.rs::heard_master` (D449)
- `crates/schedr-agent/src/agent/session.rs::older_leader` (D444)
- `crates/schedr-agent/src/agent/session.rs::open_session` (D525)
- `crates/schedr-agent/src/agent/session.rs::reconnect_cap` (D307)
- `crates/schedr-agent/src/agent/session.rs::silent_at` (D281)
- `crates/schedr-agent/src/agent/session.rs::unanswered_at` (D526)
- `crates/schedr-agent/src/agent/session.rs::unregistered_at` (D524)
- `crates/schedr-agent/src/agent/shutdown.rs::drain_running` (D346)
- `crates/schedr-agent/src/agent/stream.rs::on_done_group` (D396)
- `crates/schedr-agent/src/agent/stream.rs::send_handles` (D242)
- `crates/schedr-agent/src/attempt.rs::CleanupGate` (D253)
- `crates/schedr-agent/src/connection_env.rs::default_dir` (D201)
- `crates/schedr-agent/src/connection_env.rs::prepare` (D201)
- `crates/schedr-agent/src/connection_jobs.rs` (D193, D199, D200)
- `crates/schedr-agent/src/env.rs::task_environment` (D333)
- `crates/schedr-agent/src/fork.rs::pass_env` (D333)
- `crates/schedr-agent/src/jobs.rs` (D297)
- `crates/schedr-agent/src/journal.rs::write_many` (D396)
- `crates/schedr-agent/src/journal_writer.rs::Writer` (D507)
- `crates/schedr-agent/src/master_time.rs::MasterTime` (D442)
- `crates/schedr-agent/src/master_time.rs::Outbox` (D507)
- `crates/schedr-agent/src/master_time.rs::cutoff_in` (D445, D453)
- `crates/schedr-agent/src/master_time.rs::heard` (D447, D453)
- `crates/schedr-agent/src/master_time.rs::wall_skew` (D449)
- `crates/schedr-agent/src/master_time.rs::with_window` (D447)
- `crates/schedr-agent/src/memory.rs::RunningMemory` (D463)
- `crates/schedr-agent/src/memory.rs::node_usage` (D463)
- `crates/schedr-agent/src/status.rs` (D252)
- `crates/schedr-agent/src/supervise.rs::left_after_leader` (D100)
- `crates/schedr-agent/src/watchers.rs::WatcherHosts` (D320, D334)
- `crates/schedr-agent/tests/clock_sim.rs::run` (D446)
- `crates/schedr-agent/tests/clock_sim/master.rs::simulate` (D446)
- `crates/schedr-api/src/routes.rs` (D129)
- `crates/schedr-api/src/routes/connections.rs::test_connection` (D200)
- `crates/schedr-api/src/routes/deployment.rs::worker_problems` (D130)
- `crates/schedr-api/src/views/deployment.rs::ProblemView` (D129)
- `crates/schedr-api/src/views/deployment.rs::WatcherHostView` (D343)
- `crates/schedr-api/src/views/deployment.rs::WorkerUsageView` (D463)
- `crates/schedr-api/src/views/runs.rs::SensorView` (D343)
- `crates/schedr-config/src/config.rs` (D303)
- `crates/schedr-config/src/config.rs::cleanup_room` (D497)
- `crates/schedr-config/src/config.rs::cleanup_timeout` (D497)
- `crates/schedr-config/src/config/timings.rs::HiddenLimits` (D484)
- `crates/schedr-config/src/config/timings.rs::Timings` (D495)
- `crates/schedr-config/src/config/timings.rs::cleanup_move_wait` (D256)
- `crates/schedr-config/src/config/timings.rs::connection_job_cancel_grace` (D240)
- `crates/schedr-config/src/config/timings.rs::stop_poll` (D240)
- `crates/schedr-config/src/config/timings.rs::vault_renew_check` (D240)
- `crates/schedr-config/src/config/webserver.rs::connection_test_timeout` (D200)
- `crates/schedr-config/src/config/worker.rs::connection_dir` (D201)
- `crates/schedr-config/src/loader.rs::check_lease` (D442)
- `crates/schedr-db/migrations/postgres/0001_initial.sql` (D247)
- `crates/schedr-db/migrations/sqlite/0001_initial.sql::cleanup_moves` (D247)
- `crates/schedr-db/src/attempts.rs` (D229, D282)
- `crates/schedr-db/src/attempts.rs::cleanup_moves` (D247)
- `crates/schedr-db/src/attempts/cleanups.rs::move_cleanup` (D243)
- `crates/schedr-db/src/attempts/ends.rs::end_attempts` (D396)
- `crates/schedr-db/src/attempts/starts.rs::mark_replaced` (D443)
- `crates/schedr-db/src/database.rs::is_data_fault` (D108, D115)
- `crates/schedr-db/src/database.rs::is_timeout` (D115)
- `crates/schedr-db/src/instances.rs::store_outputs` (D396)
- `crates/schedr-db/src/nodes.rs::NodeProblem` (D129)
- `crates/schedr-db/src/nodes.rs::set_worker_usage` (D463)
- `crates/schedr-master/src/clock.rs::monotonic` (D442)
- `crates/schedr-master/src/commands.rs` (D483)
- `crates/schedr-master/src/commands.rs::check_connections` (D193)
- `crates/schedr-master/src/core.rs` (D229, D282)
- `crates/schedr-master/src/core.rs::CoreError` (D108)
- `crates/schedr-master/src/core.rs::DEFAULT_SCRIPT_ROOT_GRACE` (D303)
- `crates/schedr-master/src/core.rs::USAGE_EVERY` (D463)
- `crates/schedr-master/src/core.rs::takeover_wait` (D444)
- `crates/schedr-master/src/core/arrivals.rs::Registering` (D530)
- `crates/schedr-master/src/core/cleanup.rs::take_back` (D308)
- `crates/schedr-master/src/core/last_word.rs::own_word` (D443)
- `crates/schedr-master/src/core/messages.rs::handle_results_in` (D505)
- `crates/schedr-master/src/core/registration.rs::not_live` (D530)
- `crates/schedr-master/src/core/registration.rs::registration_undone` (D531)
- `crates/schedr-master/src/core/registration.rs::replaces` (D525)
- `crates/schedr-master/src/core/registration.rs::stale` (D525)
- `crates/schedr-master/src/core/round.rs::InRound` (D505)
- `crates/schedr-master/src/core/round.rs::handle_group` (D397)
- `crates/schedr-master/src/core/said.rs::WorkerSaid` (D505)
- `crates/schedr-master/src/dispatch.rs` (D242, D243, D255, D282)
- `crates/schedr-master/src/dispatch.rs::AssignReads` (D506)
- `crates/schedr-master/src/dispatch.rs::NO_CLEANUP_WORKER` (D221)
- `crates/schedr-master/src/dispatch.rs::RESULT_NOT_STORED` (D115)
- `crates/schedr-master/src/dispatch.rs::ResultsReads` (D506)
- `crates/schedr-master/src/dispatch.rs::Weakened` (D446)
- `crates/schedr-master/src/dispatch.rs::cleanup_move_wait` (D256)
- `crates/schedr-master/src/dispatch.rs::connection_worker` (D193)
- `crates/schedr-master/src/dispatch.rs::resume` (D109)
- `crates/schedr-master/src/dispatch/loss.rs::end_lost` (D220)
- `crates/schedr-master/src/dispatch/loss.rs::end_replaced` (D443)
- `crates/schedr-master/src/dispatch/loss.rs::incarnation_replaced` (D443)
- `crates/schedr-master/src/dispatch/loss.rs::take_back_found` (D505)
- `crates/schedr-master/src/dispatch/results.rs::finished_group` (D396)
- `crates/schedr-master/src/dispatch/tests.rs` (D220, D221)
- `crates/schedr-master/src/execution.rs::attempts_finished` (D396)
- `crates/schedr-master/src/metrics.rs::stage` (D397)
- `crates/schedr-master/src/service.rs::MESSAGES_PER_TURN` (D484)
- `crates/schedr-master/src/service.rs::open_stream` (D524, D530)
- `crates/schedr-master/src/service.rs::round` (D506)
- `crates/schedr-master/src/service.rs::turn` (D397, D480)
- `crates/schedr-master/src/service.rs::with_epoch` (D444)
- `crates/schedr-master/src/service/round.rs::slow_due` (D506)
- `crates/schedr-master/src/service/stream.rs::HeartbeatAcks` (D258)
- `crates/schedr-master/src/service/stream.rs::NOT_LEADING` (D297)
- `crates/schedr-master/src/service/stream.rs::is_current` (D443)
- `crates/schedr-master/src/service/stream.rs::stamp_of` (D442)
- `crates/schedr-master/src/service/turn.rs::alone` (D115)
- `crates/schedr-master/src/service/turn.rs::round_results` (D505)
- `crates/schedr-master/src/session.rs` (D531)
- `crates/schedr-master/src/session.rs::SessionWriter` (D531)
- `crates/schedr-master/src/session.rs::Sessions` (D531)
- `crates/schedr-master/src/slow_equals.rs::SlowEquals` (D509)
- `crates/schedr-master/src/workers.rs::free_for` (D509)
- `crates/schedr-model/src/commands.rs::MAX_CONNECTION_TEST_MS` (D200)
- `crates/schedr-model/src/runner.rs::WatchersRequest` (D320)
- `crates/schedr-model/src/usage.rs` (D463)
- `crates/schedr-proto/proto/schedr/protocol/v1/master.proto` (D242)
- `crates/schedr-tls/src/connect.rs::first_answering` (D524)
- `crates/schedr/src/cli.rs` (D199)
- `crates/schedr/src/ops.rs::readyz` (D297)
- `crates/schedr/src/roles.rs` (D201)
- `crates/schedr/src/roles/settings.rs::queue_depth` (D509)
- `python/schedr/runner/watchers.py` (D320)
<!-- end of code -->

## Open

<!-- generated by scripts/records.py: questions -->
None.
<!-- end of questions -->

<!-- generated by scripts/records.py: details -->
Details and edge cases, with the reasons; read them before changing this:

- JOURNAL.md: D395, D396, D397, D436, D442, D443, D444, D445, D453, D455, D468, D480, D483, D484, D495, D497, D501, D505, D507, D512, D524, D526, D530, D531
- archive/PROJECT.md: Cleanup and resources, DAG code delivery, Master–worker protocol, Web UI and CLI, Worker lifecycle, Worker memory protection and crash recovery
<!-- end of details -->
