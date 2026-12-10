//! Giving tasks to workers and handling what workers report about them (see archive/PROJECT.md,
//! Task assignment and Task rejections).
//!
//! - **Assign:** ready tasks, oldest ready first, each to the worker chosen by [`Workers::pick`];
//!   the assignment is stored before `AssignTask` is sent.
//! - **`Started`** means accepted. For an attempt that was taken back or ended, the worker is
//!   told to kill it.
//! - **`Rejected`** takes the assignment back (it isn't a try): a temporary reason queues the
//!   task again at once; "code not there yet" after [`CODE_RETRY_DELAY`], and `unschedulable`
//!   once every eligible worker said so and the code has been missing for the code wait; a
//!   worker-specific reason leaves that worker out for the task, which becomes
//!   `unschedulable` when every eligible worker rejected it, until the set of workers changes
//!   or a user retries it. A task being cancelled is `cancelled` instead.
//! - **Only the newest code runs:** a task goes only to workers that have its root at the
//!   root's current hash (and sends that hash for the worker to check), with a schedr version
//!   at least its parse's.
//! - **A task that waits** shows why: no active worker serves its queue, none is recent
//!   enough, none has the newest code yet, every one rejected it, or no free slot.
//! - **`Finished`** is stored (the first one counts) and always acknowledged.
//! - An attempt with no `Started` within the worker lease ends `assignment_expired` and the
//!   task runs again without using a retry; a lost worker's attempts end `lost`.
//!
//! The dispatcher only builds messages; the gRPC server sends them (milestone 1.14).

use schedr_model::hold::HoldId;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use prost::Message as _;
use schedr_db::attempts::{AttemptEnd, CleanupEnd, ReadyInstance, StoredAttempt};
use schedr_db::instances::RunTasks;
use schedr_db::run_of::{Matching, OtherRun};
use schedr_db::{Database, DbError};
use schedr_model::connection::Registry;
use schedr_model::ctx::MAX_CTX_MESSAGE_SIZE;
use schedr_model::runner::{
    CleanupHandle, DAG_FILE_MISSING, ErrorSummary, ProcessUsage, TASK_NOT_FOUND,
};
use schedr_model::task::{CleanupRun, RunOf, TaskCleanup};
use schedr_model::task::{SensorWaitFor, WaitSource};
use schedr_model::{
    AttemptStatus, CleanupResult, Dag, DagId, Reference, SchedrVersion, TaskId, TaskInstanceState,
};
use schedr_model::{Task, TaskKind};
use schedr_proto::convert::{
    RejectReaction, attempt_status_from_proto, cleanup_result_from_proto, reject_reaction,
    run_kind_to_proto,
};
use schedr_proto::pb;

use crate::core::Arrivals;
use crate::core::round::InRound;
use schedr_db::timeline::Level;

use crate::execution::{AttemptResult, Execution, ExecutionError, TaskCancel, TaskRetry, WaitEnd};
use crate::limits::Active;
use crate::mapping::{self, InputsError};
use crate::metrics::{MasterMetrics, ReasonLabels};
use crate::quiet::Wakes;
use crate::workers::{Needs, Workers};

pub(crate) mod chained;
mod event_wait;
pub mod parcels;
pub(crate) use event_wait::event_value;
#[cfg(test)]
mod tests;

/// The worker lease, by default: how long a replaced incarnation's attempts are held
/// (decision 443); the master uses its own ([`Dispatcher::with_lease`]).
pub const DEFAULT_LEASE: SignedDuration = SignedDuration::from_secs(10);

/// How long a task whose assignment failed on its own is left out of the rounds before it is
/// tried again, unless set otherwise (see [`Dispatcher::assign_into`]).
pub const DEFAULT_SET_ASIDE: Duration = Duration::from_mins(1);

/// How long a lost worker's cleanup waits before it moves, by default: the default cancel
/// grace and some slack (decision 256).
const DEFAULT_CLEANUP_MOVE_WAIT: Duration = Duration::from_secs(40);

/// The acknowledgement of `attempt_id`'s `Finished`, for `worker_id`: its result is stored.
#[must_use]
pub fn finished_ack(worker_id: &str, attempt_id: &str) -> Outgoing {
    Outgoing {
        worker_id: worker_id.to_owned(),
        message: pb::MasterMessage {
            message: Some(pb::master_message::Message::FinishedAck(pb::FinishedAck {
                attempt_id: attempt_id.to_owned(),
            })),
            clock: None,
        },
        stream: None,
    }
}

/// The error kind of a result the database refused (not retried).
const RESULT_NOT_STORED: &str = "result_not_stored";

/// An assignment picked, before its claim is stored (decision 482).
#[derive(Debug)]
struct Pick {
    worker_id: String,
    attempt_id: String,
}

/// The reason shown for a ready task a round didn't reach (decision 481).
fn pending_reason(most: usize) -> String {
    format!("pending: waiting for a round with room (a round assigns at most {most})")
}

/// What a round's assignments read once, for all their ready tasks, instead of once a task at
/// each visit (decision 482): neither changes while the round assigns (an assignment adds an
/// attempt not started; only rounds switch wait steps off or on).
#[derive(Debug, Default)]
struct RoundReads {
    /// The wait steps switched off now, by DAG and task.
    switched_off: BTreeMap<(String, String), schedr_db::strikes::WaitStepStrikes>,
    /// Each ready wait step's first start (`None`: never started).
    first_starts: BTreeMap<String, Option<Timestamp>>,
}

impl RoundReads {
    async fn read(db: &Database, ready: &[ReadyInstance]) -> Result<Self, DispatchError> {
        let waits: Vec<&str> = ready
            .iter()
            .filter(|r| {
                r.dag
                    .task(&r.task_id)
                    .is_some_and(|t| matches!(t.kind, schedr_model::TaskKind::Sensor { .. }))
            })
            .map(|r| r.instance_id.as_str())
            .collect();
        if waits.is_empty() {
            return Ok(Self::default());
        }
        let switched_off = db
            .switched_off_wait_steps()
            .await?
            .into_iter()
            .map(|s| ((s.dag_id.clone(), s.task_id.clone()), s))
            .collect();
        let started = db.first_starts(&waits).await?;
        let first_starts = waits
            .into_iter()
            .map(|id| (id.to_owned(), started.get(id).copied()))
            .collect();
        Ok(Self {
            switched_off,
            first_starts,
        })
    }
}

/// What a round's results part reads before the core lock (M5.2cB3, decision 505): the queued
/// `Started`s' and `Finished`s' attempts and their runs. True until the batch writes, since only
/// the round moves runs forward (`InRound`); taken by the batch's transaction only (a fallback
/// after a failure reads afresh), each run on its first use only (one touched again in the same
/// transaction is read after its own writes).
#[derive(Debug, Default)]
pub struct ResultsReads {
    attempts: BTreeMap<String, StoredAttempt>,
    runs: BTreeMap<String, RunTasks>,
}

impl ResultsReads {
    /// The attempts `ids` name and the runs they belong to.
    ///
    /// # Errors
    ///
    /// [`DispatchError::Db`] if the database fails.
    pub async fn read(db: &Database, ids: &[&str]) -> Result<Self, DispatchError> {
        // By attempt: a hold's ID names its attempt (decision 535).
        let holds: Vec<HoldId> = ids.iter().map(|id| HoldId::parse(id)).collect();
        let attempt_ids: Vec<&str> = holds.iter().map(HoldId::attempt).collect();
        let ids = attempt_ids.as_slice();
        let mut reads = Self::default();
        if ids.is_empty() {
            return Ok(reads);
        }
        for attempt in db.attempts_by_ids(ids).await? {
            reads.attempts.insert(attempt.id.clone(), attempt);
        }
        // Their runs in one read (M5.2cB4).
        let runs: BTreeSet<&str> = reads.attempts.values().map(|a| a.run_id.as_str()).collect();
        let runs: Vec<&str> = runs.into_iter().collect();
        reads.runs = db.runs_tasks(&runs).await?;
        Ok(reads)
    }

    /// The attempts of `ids`, if every one was read (one missing may have arrived since).
    fn attempts_of(&self, ids: &[&str]) -> Option<BTreeMap<String, StoredAttempt>> {
        ids.iter()
            .all(|id| self.attempts.contains_key(*id))
            .then(|| {
                ids.iter()
                    .filter_map(|id| self.attempts.get(*id))
                    .map(|a| (a.id.clone(), a.clone()))
                    .collect()
            })
    }
}

/// What a round's assign part reads from the database alone, before it takes the core lock
/// (M5.2cA, decision 501): the ready tasks, the wait steps' reads, and the upstream outcomes and
/// outputs of a round's worth of ready tasks. Under the lock only what the batch decides is
/// checked again: the DAGs held and their current versions (read there: a conflict or a lower
/// limit stored meanwhile holds), the slots and limits in memory, then the claim, `WHERE state = 'queued'`, refusing a task anything changed meanwhile (a
/// refused one gives its slot back).
#[derive(Debug)]
pub struct AssignReads {
    ready: Vec<ReadyInstance>,
    round_reads: RoundReads,
    upstream: mapping::Upstream,
}

impl AssignReads {
    /// Reads them at `now`, the upstream of the first `most` ready tasks (a round assigns at
    /// most that many: one picked past them is read under the lock, as before).
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn read(db: &Database, now: Timestamp, most: usize) -> Result<Self, DispatchError> {
        let ready = db.ready_instances(now).await?;
        if ready.is_empty() {
            return Ok(Self {
                ready,
                round_reads: RoundReads::default(),
                upstream: mapping::Upstream::default(),
            });
        }
        let wanted: BTreeSet<(String, TaskId)> = ready
            .iter()
            .take(most)
            .filter_map(|one| Some((one, one.dag.task(&one.task_id)?)))
            .flat_map(|(one, task)| {
                mapping::upstream_wanted(task)
                    .into_iter()
                    .map(|upstream| (one.run_id.clone(), upstream))
            })
            .collect();
        // Read at once, each on its own connection: none needs another's answer (M5.2cB4).
        let (round_reads, upstream) = Box::pin(async {
            tokio::try_join!(Box::pin(RoundReads::read(db, &ready)), async {
                Ok(Box::pin(mapping::Upstream::read(db, wanted)).await?)
            },)
        })
        .await?;
        Ok(Self {
            ready,
            round_reads,
            upstream,
        })
    }
}

/// How long an extension task no worker of its queue offers waits before it is `unschedulable`
/// (decision 529; `SCHEDR_HIDDEN__MASTER__UNOFFERED_WAIT`).
pub const DEFAULT_UNOFFERED_WAIT: Duration = Duration::from_mins(10);

/// The timeline lines held between the core's lock being taken and let go (M5.3k): a safety
/// bound only, as they are published at every release; their room after that is the ring's,
/// `MASTER__TIMELINE_QUEUE`.
pub const TIMELINE_PENDING: usize = 10_000;

/// The waiting kind of an extension task no worker of its queue offers.
const UNOFFERED: &str = "unoffered";

/// An extension task's extension and version, which its worker must offer (decision 527).
fn extension_of(task: &schedr_model::Task) -> Option<(&str, &str)> {
    match &task.kind {
        schedr_model::TaskKind::Extension { name, version, .. } => {
            Some((name.as_str(), version.as_str()))
        }
        _ => None,
    }
}

/// Why a moved cleanup waits, shown as `unschedulable` (decision 244).
const NO_CLEANUP_WORKER: &str = "no worker for the cleanup";

/// What is done with the task results kept for a worker's attempts as it goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeptResults {
    /// They end the attempts.
    Used,
    /// The database refused one: left out, the attempts fail instead (else the worker could
    /// never be retired, nor the workers after it).
    Refused,
}

/// How a commit cut off by the time limit or a lost connection is read back: whether the work
/// is stored, checked at once, then every `interval` for up to `window`, since a server slow
/// enough to have cut it off may still be committing it (`read_back_window`,
/// `read_back_interval`). Never seen meanwhile: not stored (a stored round's attempts then
/// never left the master: taken back with their worker's return or loss, B240). The master
/// holds its lock meanwhile:
/// only after a commit cut off, a database incident.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadBack {
    /// How long it goes on.
    pub window: Duration,
    /// How often it checks (zero is taken as 1 ms).
    pub interval: Duration,
}

impl Default for ReadBack {
    /// For 3 s, every 500 ms.
    fn default() -> Self {
        Self {
            window: Duration::from_secs(3),
            interval: Duration::from_millis(500),
        }
    }
}

impl ReadBack {
    /// Whether the work is stored, by `stored` (true once it is).
    pub async fn stored<F, Fut>(self, mut stored: F) -> bool
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = bool>,
    {
        let interval = self.interval.max(Duration::from_millis(1));
        let deadline = tokio::time::Instant::now() + self.window;
        loop {
            if stored().await {
                return true;
            }
            if tokio::time::Instant::now() + interval > deadline {
                return false;
            }
            tokio::time::sleep(interval).await;
        }
    }
}

/// The most assignments a round makes (a few statements each, about 5-13 ms in stress runs):
/// thousands of ready tasks and free slots go over a few rounds, the longest ready first
/// (B18). Steady state stays under it (about 16 a round in scenario 1).
pub const ASSIGNMENTS_PER_ROUND: usize = 50;

/// The most assignments a round takes back as never started (B18).
pub const EXPIRIES_PER_ROUND: usize = 50;

/// Why a task of a DAG in an ID conflict waits (B193).
pub const DAG_IN_CONFLICT: &str = "waiting: DAG ID conflict";

/// The most waiting reasons a round writes (each a statement, about 3.5 ms in stress runs): a
/// burst of runs leaves thousands of tasks waiting, and their reasons (only shown) are filled in
/// over the following rounds rather than in one long one (B18). The waiting counts in the
/// metrics still cover every task.
pub const REASONS_PER_ROUND: usize = 100;

/// The most pending reasons a round writes for the tasks past its cap (decision 481): one
/// statement; a longer backlog gets them over the next rounds.
pub const PENDING_PER_ROUND: usize = 500;

/// When a task whose code wasn't on the worker yet is tried again: about the git-sync
/// interval plus the settle time.
pub const CODE_RETRY_DELAY: SignedDuration = SignedDuration::from_secs(35);

/// How long a task's code may be missing on every eligible worker before the task is
/// `unschedulable` (`[master] code_wait`).
pub const DEFAULT_CODE_WAIT: Duration = Duration::from_mins(10);

/// Error kinds of an attempt whose task or DAG file isn't in the code it ran with; when the
/// DAG changed after the run started, its error summary says how.
pub const CODE_GONE_ERRORS: [&str; 2] = [TASK_NOT_FOUND, DAG_FILE_MISSING];

/// Inputs up to this size travel inside `AssignTask`, while the whole message stays within what
/// a worker takes (B157); bigger ones are fetched separately.
pub const INLINE_INPUTS_LIMIT: usize = 4 * 1024 * 1024;

/// `MasterMessage.clock`'s field number.
const CLOCK_FIELD: u32 = 20;

/// Inputs over this size make the task fail (`inputs_too_large`, never retried).
pub const MAX_INPUTS: usize = 64 * 1024 * 1024;

/// The outcome of a wait step that ran out of time (`schedr.outcomes.TIMED_OUT_NAME`).
const TIMED_OUT_OUTCOME: &str = "TimedOut";

/// The least an `@sensor(wait_for=...)`'s call gets once it is handed a run that ended within its
/// `max_wait`, though little or none of that is left (`SCHEDR_HIDDEN__MASTER__HANDED_CALL_MIN`).
pub const DEFAULT_HANDED_CALL_MIN: Duration = Duration::from_mins(1);

/// An attempt's failure the master itself decides.
fn failed_by_master(kind: &str, exception: &str, why: &str) -> AttemptEnd {
    AttemptEnd {
        error_kind: Some(kind.to_owned()),
        error_summary: Some(ErrorSummary::json(exception, why)),
        ..AttemptEnd::by_master(AttemptStatus::Failed)
    }
}

/// The error kind of a task whose inputs are over [`MAX_INPUTS`].
pub const INPUTS_TOO_LARGE: &str = "inputs_too_large";

/// The error kind of a task whose inputs don't fit its parameters (the runner's too); not
/// retried.
pub const INPUT_MISMATCH: &str = "input_mismatch";

/// The grace time between SIGTERM and SIGKILL when an attempt is cancelled (master
/// configuration; this is the default).
pub const DEFAULT_CANCEL_GRACE: Duration = Duration::from_secs(30);

/// A message for one worker.
#[derive(Debug, Clone, PartialEq)]
pub struct Outgoing {
    /// The worker.
    pub worker_id: String,
    /// The message.
    pub message: pb::MasterMessage,
    /// The stream it was decided for: sent only on that one, dropped if it is gone (agy's
    /// fourteenth review of M5.3j: a trigger's assignment decided for one stream landed on a newer
    /// one, or a new process's, its run settled meanwhile). `None`: the worker's current stream.
    pub stream: Option<u64>,
}

/// Why a dispatcher operation failed.
#[derive(Debug, thiserror::Error)]
pub enum DispatchError {
    /// The database failed.
    #[error(transparent)]
    Db(#[from] DbError),
    /// Moving a run forward failed.
    #[error(transparent)]
    Execution(#[from] ExecutionError),
    /// A message from a worker can't be understood.
    #[error("message from worker `{worker_id}`: {reason}")]
    BadMessage {
        /// The worker.
        worker_id: String,
        /// What is wrong.
        reason: String,
    },
    /// An assignment of a round's batch was ended by the master before it was sent (its inputs
    /// don't fit its arguments, or are too large to send): the batch is redone one at a time,
    /// each assignment ending, and what it ends, as it would alone (decision 482).
    #[error("an assignment of a round's batch ended before it was sent")]
    Redo,
}

impl DispatchError {
    /// Whether it is about the data of a write, which would be refused again
    /// ([`DbError::is_data_fault`]).
    #[must_use]
    pub fn is_data_fault(&self) -> bool {
        match self {
            Self::Db(error) | Self::Execution(ExecutionError::Db(error)) => error.is_data_fault(),
            _ => false,
        }
    }
}

impl DispatchError {
    /// Whether it is a commit whose answer was lost: it may have stored.
    #[must_use]
    pub const fn commit_unknown(&self) -> bool {
        matches!(self, Self::Db(DbError::CommitUnknown))
    }
}

/// A liveness safeguard switched off by [`Dispatcher::weaken`]: the clock simulator's mutation
/// tests (decision 446) show each is needed. Never in a master.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Weakened {
    /// An attempt not known unstarted counts as never started (B240): a `Started` held up on
    /// its way is missed.
    Echo,
    /// A replaced incarnation's attempts end at once, with no hold (decision 443).
    Hold,
    /// A lost worker's cleanup moves at once (decisions 256 and 445).
    MoveWait,
    /// A trigger's run held for its grace only, without the lease by which its worker, cut off,
    /// has stopped it (decisions 522, note 52).
    TriggerLease,
}

/// The wait steps a round unparks first: a failed turn's park is remembered here only.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Unpark {
    /// These, whose turn failed after their park committed (B330).
    These(BTreeSet<String>),
    /// Every parked one: a new dispatcher, or its master taking the lead again, doesn't know
    /// which turns another master (or it before its lease lapsed) left so.
    All,
}

/// Tasks given to workers and their reports handled.
#[derive(Debug)]
pub struct Dispatcher {
    db: Database,
    execution: Execution,
    /// Creates the runs `TriggerDagOperator`s start (the core's, shared, once set).
    scheduler: crate::scheduler::Scheduler,
    workers: Workers,
    /// Workers a restarted master read back that haven't registered with it yet: within the
    /// lease it gave them, they may come back with their attempts in their journals (F14).
    away: BTreeSet<String>,
    cancel_grace: Duration,
    /// A trigger's (`[triggers] cancel_grace`), sent with its assignment.
    trigger_cancel_grace: Duration,
    /// After how many host kills in a row a wait step is switched off (0: never).
    switch_off_after: u32,
    /// How long a wait step without a `max_wait` waits (`[sensors] default_max_wait`).
    sensor_max_wait: Duration,
    /// What sending Parcels needs (decision 549).
    parcels: parcels::ParcelSettings,
    /// Workers that rejected a task instance for a worker-specific reason, with the detail.
    rejections: BTreeMap<String, BTreeMap<String, String>>,
    /// Task instances a worker gave back from its queue (decision 509): the next assignment
    /// is into a free slot only, never another queue.
    withdrawn: BTreeSet<String>,
    /// Task instances whose code a worker didn't have: since when, and which workers said so.
    code_missing: BTreeMap<String, CodeMissing>,
    /// The workers that wouldn't run a DAG's trigger since it last went to one that would
    /// (agy's reviews of M5.3j, the user's A): tried last when it is placed again, a preference
    /// only (its wait is in the database). Rolled back with the rest.
    trigger_refusals: BTreeMap<String, BTreeSet<String>>,
    /// The timeline's lines this round noted (M5.3k), shared with its execution, published
    /// when the core's lock is let go: rolled back with the rest, so a line never tells of what
    /// a failed write undid. At most [`TIMELINE_PENDING`], the oldest going first.
    timeline: crate::timeline::Pending,
    /// Workers with new code of a root since their refusals (B285), at most each worker once:
    /// the next round forgets their "code missing" refusals and queues those tasks again.
    new_code: BTreeSet<String>,
    /// Whether a worker's state changed since the round last looked at the refusals (a count
    /// risen, new code, a service refusal): rounds with nothing new skip the scan (agy's review).
    refusals_dirty: bool,
    /// What each refused task needs of a worker (its root, queue, parse's version), kept while
    /// it has refusals: a worker with new code eligible for it now gets it (agy's review, B287).
    wants: BTreeMap<String, Wants>,
    /// When refusals of tasks no longer waiting were last dropped (master time; B286).
    refusals_pruned: Option<Timestamp>,
    code_wait: SignedDuration,
    /// How long an extension task no worker of its queue offers waits before it is
    /// `unschedulable` (decision 529), and since when each has waited so, on the steady clock.
    unoffered_wait: SignedDuration,
    unoffered_since: BTreeMap<String, Timestamp>,
    /// Each root's accepted content hashes (its current code, and newer code whose parse is on
    /// its way) and the schedr version of its current parse: its tasks go to workers at one of
    /// those hashes and of at least that version.
    current_code: BTreeMap<String, (BTreeSet<String>, Option<SchedrVersion>)>,
    /// Each root's connections from its current parse (decision 174), with that parse's
    /// content hash: a connections job goes to a worker having the root at it.
    connections: BTreeMap<String, (Option<String>, Arc<Registry>)>,
    metrics: MasterMetrics,
    /// The attempts this dispatcher's writes started or ended, in order, since
    /// [`Self::take_witnesses`]: what a group's commit cut off is read back by (M4B.3, Grok's
    /// review: the group's last message may have changed nothing).
    witnesses: Vec<(String, Witness)>,
    /// Attempts whose `Started` arrived but waits for the master: never taken back (B11).
    arrivals: Arrivals,
    /// Task instances whose assignment failed on its own, and until when they are left out.
    set_aside: BTreeMap<String, Timestamp>,
    /// How long they are left out.
    set_aside_for: SignedDuration,
    /// How long a lost worker's cleanup waits before it moves (decision 256).
    cleanup_move_wait: SignedDuration,
    /// The worker lease: how long a replaced incarnation's attempts are held (decision 443).
    lease: SignedDuration,
    /// An attempt not known unstarted counts as never started ([`Weakened::Echo`]).
    trust_unknown: bool,
    /// Master time, which its timers count on (B228; see [`crate::clock`]).
    steady: crate::clock::Steady,
    /// The wall clock, read with `steady` at one instant where the two are compared (M5.1m;
    /// production: the system's); `None`: the `now` handed (tests on [`crate::clock::as_given`]).
    wall: Option<fn() -> Timestamp>,
    /// When each cleanup waiting to move may go to another worker, in master time (D256, B228);
    /// after a restart, a whole wait from when it is first seen.
    move_not_before: BTreeMap<String, Timestamp>,
    /// When each attempt a replaced incarnation left behind was marked, in master time
    /// (decision 443): it ends `lost` a lease after; after a restart, from when it is first
    /// seen.
    replaced_since: BTreeMap<String, Timestamp>,
    /// Attempts a registration found its worker never started (B240), with that worker: taken
    /// back by the next round's `Prepare` part, not by the registration (M5.2cB, decision 505:
    /// only the round moves runs).
    take_backs: Vec<(String, String)>,
    /// No hold for a replaced incarnation's attempts ([`Weakened::Hold`]).
    no_hold: bool,
    /// Other safeguards switched off for the simulator (decision 446), never in a master.
    weakened: Vec<Weakened>,
    /// How far behind its cursor an event sensor reads back, for an event committed late
    /// (B185; the triggers' `event_lookback`).
    event_lookback: SignedDuration,
    /// How a commit cut off is read back.
    read_back: ReadBack,
    /// `CancelAttempt`s for running instances whose mapped task's step failed (75a), sent
    /// with the next step.
    stops: Vec<Outgoing>,
    /// Mapped lists resolved during a step, shared by a task's instances.
    resolved: mapping::Resolved,
    /// What a round's assignments read once for all its ready tasks, while it assigns
    /// (decision 482); none outside it.
    round_reads: Option<RoundReads>,
    /// What the next assign part read before the core lock (M5.2cA); none: it reads them.
    assign_reads: Option<AssignReads>,
    /// What the round's results part read before the core lock, for its batch.
    results_reads: ResultsReads,
    /// The upstream read with them, for the round's picks it covers.
    read_upstream: Option<mapping::Upstream>,
    /// Attempts a reconnecting worker runs whose start the database refused to record (B128):
    /// not taken back as never started while a worker holds them.
    adopted_unrecorded: BTreeSet<String>,
    /// The open attempts counted for the concurrency limits (decision 88A).
    active: Active,
    /// Each DAG's current version, read at each round with tasks ready: the limits across runs
    /// are its (87A).
    current_versions: BTreeMap<DagId, String>,
    /// How much a round does at most (decision 493).
    rounds: crate::core::RoundLimits,
    /// When a task whose code wasn't there yet is tried again.
    code_retry_delay: SignedDuration,
    /// The run each `@sensor(wait_for=...)` assigned this round is given, by instance
    /// (decision 353): its function's first argument.
    handing: BTreeMap<String, serde_json::Value>,
    /// The wait steps unparked at the next round's start (B330, agy's third review of
    /// M5.5d2).
    unpark: Unpark,
    /// Tells the master's trigger loop to look (decision 486): a watcher slot or a trigger's
    /// state changed in memory only, with no write to wake it (Grok's review of M5.1f2).
    trigger_wake: std::sync::Arc<tokio::sync::Notify>,
    /// The next moment (monotonic; none: nothing held) the trigger loop's release rule may let a
    /// run go (decision note 52): held in memory only, so the round's tick wakes the loop then,
    /// as it does for a stored moment.
    trigger_release_at: TriggerReleaseAt,
    /// The least such a call gets of its `max_wait`, the run having ended within it.
    handed_call_min: Duration,
    /// The largest message a worker takes (`[grpc] max_message_size`): a run handed to
    /// an `@sensor(wait_for=...)` goes inside its assignment.
    max_message_size: usize,
}

/// The dispatcher's memory that a worker's message changes (see [`Dispatcher::memory`]).
#[derive(Debug, Clone)]
pub struct Memory {
    workers: Workers,
    away: BTreeSet<String>,
    rejections: BTreeMap<String, BTreeMap<String, String>>,
    withdrawn: BTreeSet<String>,
    code_missing: BTreeMap<String, CodeMissing>,
    trigger_refusals: BTreeMap<String, BTreeSet<String>>,
    new_code: BTreeSet<String>,
    refusals_dirty: bool,
    wants: BTreeMap<String, Wants>,
    /// `CancelAttempt`s queued for the next step: a rolled-back change queues none (B51).
    stops: Vec<Outgoing>,
    active: Active,
    /// Rolled back with the round: a wait's end not written isn't forgotten (agy's review of
    /// M5.3d: the 10 minutes started over).
    unoffered_since: BTreeMap<String, Timestamp>,
}

/// What a write did to an attempt, for a commit cut off to be read back by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Witness {
    /// It recorded the attempt's first start.
    Started,
    /// It recorded the attempt's end.
    Ended,
}

/// What a step's assignments count as they go.
/// Waiting reasons found and not written yet, each `(instance ID, reason, its timeline line)`.
#[derive(Debug, Default)]
pub(super) struct Waits(Vec<(String, String, schedr_db::timeline::TimelineLine)>);

impl Waits {
    /// `instance` waits for `reason` now, a change: kept with its timeline line, both stored by
    /// [`Dispatcher::store_waits`] (M5.3k; agy's reviews: every place that finds a reason, its line
    /// only once the reason is written).
    pub(super) fn add(&mut self, instance: &ReadyInstance, reason: String, now: Timestamp) {
        let line = if reason.starts_with("waiting") {
            reason.clone()
        } else {
            format!("waiting: {reason}")
        };
        let task = (
            instance.run_id.as_str(),
            &instance.task_id,
            instance.map_index,
        );
        let line = crate::timeline::of_task(task, Level::Warning, line, now);
        self.0.push((instance.instance_id.clone(), reason, line));
    }

    fn len(&self) -> usize {
        self.0.len()
    }

    /// The `(instance ID, reason)` pairs to write.
    fn pairs(&self) -> Vec<(String, String)> {
        self.0
            .iter()
            .map(|(instance, reason, _)| (instance.clone(), reason.clone()))
            .collect()
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[derive(Debug, Default)]
struct Tally {
    /// Tasks left waiting, by why.
    waiting: BTreeMap<&'static str, i64>,
    /// Assignments made (at most [`ASSIGNMENTS_PER_ROUND`]).
    assigned: usize,
    /// Waiting reasons to write, `(instance ID, reason)`: at most [`REASONS_PER_ROUND`],
    /// written together at the step's end.
    reasons: Waits,
    /// Extension tasks no worker offered for the unoffered wait, to make `unschedulable` with
    /// their reason (decisions 527 and 529), written with the reasons.
    unoffered: Waits,
    /// Each DAG version's tasks by ID (their places in its list), made once a step: a ready
    /// task is looked up, not searched for (B148).
    places: HashMap<String, HashMap<TaskId, usize>>,
}

impl Tally {
    /// `id` in `dag`, the version `version_id`, by its index (made on its first use).
    fn task_in<'d>(&mut self, version_id: &str, dag: &'d Dag, id: &TaskId) -> Option<&'d Task> {
        if !self.places.contains_key(version_id) {
            let places = dag
                .tasks
                .iter()
                .enumerate()
                .map(|(i, t)| (t.id.clone(), i))
                .collect();
            self.places.insert(version_id.to_owned(), places);
        }
        self.places[version_id].get(id).map(|&i| &dag.tasks[i])
    }
}

/// A task's code missing on workers.
#[derive(Debug, Clone)]
struct CodeMissing {
    since: Timestamp,
    by: BTreeMap<String, String>,
    /// Those of `by` whose refusal was a service not ready (DN29), not code: the service it
    /// named (an extension task's, or one a Python task calls: decision 536; none, unnamed) and
    /// how many times it had become ready on that worker when it refused (DN37). Each worker's
    /// own: another's refusal changes nothing of it (agy's review of M5.3j).
    service: BTreeMap<String, (Option<String>, u64)>,
}

/// The service a "not ready" refusal names, if `task` uses it: the agent's `extension
/// `<name>`: why`, an extension task's own or one its function calls (decision 536); a name the
/// task doesn't use is none. Read the same for a task's refusal and a trigger's.
fn refused_service(task: &schedr_model::Task, detail: &str) -> Option<String> {
    let named = detail
        .strip_prefix("extension `")
        .and_then(|rest| rest.split_once('`'))
        .map(|(name, _)| name)?;
    let own = matches!(&task.kind, schedr_model::TaskKind::Extension { name, .. } if name == named);
    let called = task.settings.services.iter().any(|s| s.name == named);
    (own || called).then(|| named.to_owned())
}

/// A task's root, queue and parse's schedr version: what [`Dispatcher::needs`] reads.
#[derive(Debug, Clone)]
struct Wants {
    root: String,
    queue: String,
    parse_version: String,
    /// An extension task's extension and version (decision 527).
    extension: Option<(String, String)>,
    /// The services it calls (decision 536).
    services: Vec<schedr_model::task::ServiceUse>,
}

/// A refusal's kind, for [`Dispatcher::not_here`]: the code (or the extension's service) not
/// there yet, or a worker-specific reason; the task's extension, if it is one's, and what it
/// needs of a worker.
struct Missing {
    code: bool,
    extension: Option<String>,
    wants: Option<Wants>,
}

impl Dispatcher {
    /// A dispatcher over `db` with no workers.
    #[must_use]
    pub fn new(db: Database, cancel_grace: Duration) -> Self {
        // The lines of committed writes (M5.3k): `Database::note` holds each with its
        // transaction, so a rolled-back write leaves none, whatever memory is put back.
        let timeline = crate::timeline::Pending::default();
        let committed = timeline.clone();
        db.set_timeline_sink(std::sync::Arc::new(move |lines| {
            for line in lines {
                committed.note(line, TIMELINE_PENDING);
            }
        }));
        let execution = Execution::new(db.clone());
        Self {
            execution,
            scheduler: crate::scheduler::Scheduler::new(db.clone()),
            db,
            workers: Workers::new(),
            away: BTreeSet::new(),
            cancel_grace,
            trigger_cancel_grace: cancel_grace,
            switch_off_after: 3,
            sensor_max_wait: Duration::from_hours(24),
            parcels: parcels::ParcelSettings::default(),
            rejections: BTreeMap::new(),
            withdrawn: BTreeSet::new(),
            code_missing: BTreeMap::new(),
            trigger_refusals: BTreeMap::new(),
            timeline,
            new_code: BTreeSet::new(),
            refusals_dirty: false,
            wants: BTreeMap::new(),
            refusals_pruned: None,
            code_wait: SignedDuration::ZERO,
            unoffered_wait: SignedDuration::try_from(DEFAULT_UNOFFERED_WAIT)
                .unwrap_or(SignedDuration::MAX),
            unoffered_since: BTreeMap::new(),
            current_code: BTreeMap::new(),
            connections: BTreeMap::new(),
            metrics: MasterMetrics::default(),
            witnesses: Vec::new(),
            arrivals: Arrivals::default(),
            adopted_unrecorded: BTreeSet::new(),
            set_aside: BTreeMap::new(),
            handing: BTreeMap::new(),
            unpark: Unpark::All,
            trigger_wake: std::sync::Arc::default(),
            trigger_release_at: TriggerReleaseAt::default(),
            handed_call_min: DEFAULT_HANDED_CALL_MIN,
            max_message_size: crate::service::DEFAULT_MAX_MESSAGE_SIZE,
            cleanup_move_wait: SignedDuration::try_from(DEFAULT_CLEANUP_MOVE_WAIT)
                .unwrap_or(SignedDuration::MAX),
            lease: DEFAULT_LEASE,
            trust_unknown: false,
            steady: crate::clock::as_given,
            wall: None,
            move_not_before: BTreeMap::new(),
            replaced_since: BTreeMap::new(),
            take_backs: Vec::new(),
            no_hold: false,
            weakened: Vec::new(),
            event_lookback: SignedDuration::from_mins(1),
            set_aside_for: SignedDuration::try_from(DEFAULT_SET_ASIDE)
                .unwrap_or(SignedDuration::MAX),
            read_back: ReadBack::default(),
            stops: Vec::new(),
            resolved: mapping::Resolved::new(),
            round_reads: None,
            assign_reads: None,
            results_reads: ResultsReads::default(),
            read_upstream: None,
            active: Active::new(),
            current_versions: BTreeMap::new(),
            rounds: crate::core::RoundLimits::default(),
            code_retry_delay: CODE_RETRY_DELAY,
        }
        .with_code_wait(DEFAULT_CODE_WAIT)
    }

    /// How long a wait step without a `max_wait` waits.
    #[must_use]
    pub const fn with_sensor_max_wait(mut self, max_wait: Duration) -> Self {
        self.sensor_max_wait = max_wait;
        self
    }

    /// What sending Parcels needs: the sender name, the contacts, the outbox's limit.
    #[must_use]
    pub fn with_parcels(mut self, parcels: parcels::ParcelSettings) -> Self {
        self.parcels = parcels;
        self
    }

    /// After how many host kills in a row a wait step is switched off (0: never).
    #[must_use]
    pub const fn with_switch_off_after(mut self, times: u32) -> Self {
        self.switch_off_after = times;
        self
    }

    /// Creates the runs `TriggerDagOperator`s start with `scheduler` (the core's, sharing its
    /// wakes), not one of its own.
    pub fn set_scheduler(&mut self, scheduler: crate::scheduler::Scheduler) {
        self.scheduler = scheduler;
    }

    /// Counts assignments, rejections, ended attempts, waiting tasks and finished runs in
    /// `metrics`.
    pub fn set_metrics(&mut self, metrics: MasterMetrics) {
        self.execution.set_metrics(metrics.clone());
        self.metrics = metrics;
    }

    /// Wakes the DAGs of the runs it finishes through `wakes`.
    pub fn set_wakes(&mut self, wakes: Wakes) {
        self.execution.set_wakes(wakes);
    }

    /// A copy of what a worker's message changes in memory (worker slots, rejections, code
    /// missing, the cancels queued for the next step), to [`Self::restore`] if the message's
    /// transaction rolls back: memory then shows only what is stored (code review of 2.10b;
    /// metrics already counted stay).
    #[must_use]
    pub fn memory(&self) -> Memory {
        Memory {
            workers: self.workers.clone(),
            away: self.away.clone(),
            rejections: self.rejections.clone(),
            withdrawn: self.withdrawn.clone(),
            code_missing: self.code_missing.clone(),
            trigger_refusals: self.trigger_refusals.clone(),
            new_code: self.new_code.clone(),
            refusals_dirty: self.refusals_dirty,
            wants: self.wants.clone(),
            stops: self.stops.clone(),
            active: self.active.clone(),
            unoffered_since: self.unoffered_since.clone(),
        }
    }

    /// Drops the concurrency limits' counts, read again from the database at the next round
    /// with tasks ready: after a commit whose answer was lost (it may have stored what the
    /// counts were changed for, or not), where neither the counts before nor after can be
    /// trusted. Put back as they were, an expiry stored would leave its attempt counted for
    /// good, its DAG's limit holding tasks back until a restart (Codex's review of M4.4).
    pub fn recount(&mut self) {
        self.active = Active::new();
    }

    /// Puts back a copy taken by [`Self::memory`] after its transaction failed; for a commit
    /// whose answer was lost the counts are read again instead ([`Self::recount`]).
    pub fn undo(&mut self, memory: Memory, error: &DispatchError) {
        self.restore(memory);
        if error.commit_unknown() {
            self.recount();
        }
    }

    /// Notes a timeline line (M5.3k) with the transaction now writing what it tells of: held
    /// until it commits ([`schedr_db::Database::note`]), then until [`Self::take_timeline`], at
    /// most [`TIMELINE_PENDING`].
    pub fn note(&self, line: schedr_db::timeline::TimelineLine) {
        self.db.note(line);
    }

    /// The timeline's lines noted since the last call, oldest first.
    pub fn take_timeline(&mut self) -> Vec<schedr_db::timeline::TimelineLine> {
        self.timeline.take()
    }

    /// The attempts started or ended since the last call (see `witnesses`), and none from now.
    pub fn take_witnesses(&mut self) -> Vec<(String, Witness)> {
        std::mem::take(&mut self.witnesses)
    }

    /// Puts back a copy taken by [`Self::memory`].
    pub fn restore(&mut self, memory: Memory) {
        self.workers = memory.workers;
        self.away = memory.away;
        self.rejections = memory.rejections;
        self.withdrawn = memory.withdrawn;
        self.code_missing = memory.code_missing;
        self.trigger_refusals = memory.trigger_refusals;
        self.new_code = memory.new_code;
        self.refusals_dirty = memory.refusals_dirty;
        self.wants = memory.wants;
        self.stops = memory.stops;
        self.active = memory.active;
        self.unoffered_since = memory.unoffered_since;
    }

    /// The attempts a `CancelAttempt` is queued for, sent at the next step (for the
    /// fault-injection harness's check).
    #[cfg(test)]
    pub(crate) fn queued_cancels(&self) -> Vec<(String, String)> {
        self.stops
            .iter()
            .filter_map(|o| match &o.message.message {
                Some(pb::master_message::Message::CancelAttempt(c)) => {
                    Some((o.worker_id.clone(), c.attempt_id.clone()))
                }
                _ => None,
            })
            .collect()
    }

    /// The dispatcher reading which attempts' `Started` arrived from `arrivals` (the core's, which
    /// the streams' readers fill), so it doesn't take them back as never started.
    #[must_use]
    pub fn with_arrivals(mut self, arrivals: Arrivals) -> Self {
        self.arrivals = arrivals;
        self
    }

    /// The dispatcher reading back `lookback` behind an event sensor's cursor (B185).
    #[must_use]
    pub fn with_event_lookback(mut self, lookback: Duration) -> Self {
        self.event_lookback = SignedDuration::try_from(lookback).unwrap_or(SignedDuration::MAX);
        self
    }

    /// The dispatcher holding a replaced incarnation's attempts for `lease`, the worker lease
    /// (decision 443): the old process may run them that long.
    #[must_use]
    pub fn with_lease(mut self, lease: Duration) -> Self {
        self.lease = SignedDuration::try_from(lease).unwrap_or(SignedDuration::MAX);
        self
    }

    /// Switches `safeguard` off (the clock simulator's mutation tests, decision 446).
    #[doc(hidden)]
    pub fn weaken(&mut self, safeguard: Weakened) {
        match safeguard {
            Weakened::Echo => self.trust_unknown = true,
            Weakened::Hold => self.no_hold = true,
            Weakened::MoveWait => self.cleanup_move_wait = SignedDuration::ZERO,
            Weakened::TriggerLease => self.weakened.push(safeguard),
        }
    }

    /// Whether a trigger run's hold leaves the lease out ([`Weakened::TriggerLease`]).
    #[must_use]
    pub fn no_trigger_lease(&self) -> bool {
        self.weakened.contains(&Weakened::TriggerLease)
    }

    /// The dispatcher waiting `wait` before a lost worker's cleanup moves.
    #[must_use]
    pub fn with_cleanup_move_wait(mut self, wait: Duration) -> Self {
        self.cleanup_move_wait = SignedDuration::try_from(wait).unwrap_or(SignedDuration::MAX);
        self
    }

    /// The dispatcher leaving a task whose assignment fails on its own out for `set_aside`,
    /// and reading a commit cut off back as `read_back` says (`set_aside`,
    /// `read_back_window`, `read_back_interval`).
    #[must_use]
    pub fn with_set_aside(mut self, set_aside: Duration, read_back: ReadBack) -> Self {
        self.set_aside_for = SignedDuration::try_from(set_aside).unwrap_or(SignedDuration::MAX);
        self.read_back = read_back;
        self
    }

    /// How a commit cut off is read back (see [`ReadBack`]).
    #[must_use]
    pub const fn read_back(&self) -> ReadBack {
        self.read_back
    }

    /// The dispatcher giving an `@sensor(wait_for=...)`'s call at least `least` once it is handed
    /// its run (see [`DEFAULT_HANDED_CALL_MIN`]).
    #[must_use]
    pub const fn with_handed_call_min(mut self, least: Duration) -> Self {
        self.handed_call_min = least;
        self
    }

    /// The largest message a worker takes (`[grpc] max_message_size`).
    #[must_use]
    pub const fn with_max_message_size(mut self, bytes: usize) -> Self {
        self.max_message_size = bytes;
        self
    }

    /// What finished runs and tasks notify (`[notifications]`).
    pub fn set_notifications(
        &mut self,
        notifications: std::sync::Arc<crate::notifications::Notifications>,
    ) {
        self.execution.set_notifications(notifications);
    }

    /// The most instances a mapped task may have (`[mapping] max_instances`).
    pub const fn set_max_instances(&mut self, max_instances: usize) {
        self.execution.set_max_instances(max_instances);
    }

    /// What the next assign part reads, read before the core lock (M5.2cA).
    pub fn give_reads(&mut self, reads: AssignReads) {
        self.assign_reads = Some(reads);
    }

    /// How much a round does at most (decision 493), its execution's part too.
    pub const fn set_rounds(&mut self, rounds: crate::core::RoundLimits) {
        self.rounds = rounds;
        self.execution.set_rounds(rounds);
    }

    /// When a task whose code wasn't on its worker yet is tried again (see
    /// [`CODE_RETRY_DELAY`]).
    #[must_use]
    pub fn with_code_retry_delay(mut self, delay: Duration) -> Self {
        self.code_retry_delay = SignedDuration::try_from(delay).unwrap_or(SignedDuration::MAX);
        self
    }

    /// The dispatcher with a trigger's grace (`[triggers] cancel_grace`), sent with each
    /// trigger it gives; a task's by default.
    #[must_use]
    pub fn with_trigger_cancel_grace(mut self, grace: Duration) -> Self {
        self.trigger_cancel_grace = grace;
        self
    }

    /// The dispatcher with another code wait (see [`DEFAULT_CODE_WAIT`]).
    #[must_use]
    pub fn with_code_wait(mut self, code_wait: Duration) -> Self {
        self.code_wait = SignedDuration::try_from(code_wait).unwrap_or(SignedDuration::MAX);
        self
    }

    /// The dispatcher with another unoffered wait (see [`DEFAULT_UNOFFERED_WAIT`]).
    #[must_use]
    pub fn with_unoffered_wait(mut self, wait: Duration) -> Self {
        self.unoffered_wait = SignedDuration::try_from(wait).unwrap_or(SignedDuration::MAX);
        self
    }

    /// `worker` offers `extensions`, from its registration (decision 527).
    pub fn set_extensions(&mut self, worker: &str, extensions: BTreeSet<(String, String)>) {
        self.workers.set_extensions(worker, extensions);
    }

    /// The registered workers.
    #[must_use]
    pub const fn workers(&self) -> &Workers {
        &self.workers
    }

    /// The open attempts counted for the concurrency limits.
    #[must_use]
    pub const fn active(&self) -> &Active {
        &self.active
    }

    /// A worker registered. A new worker or a restarted one gives `unschedulable` tasks
    /// another chance.
    ///
    /// # Errors
    ///
    /// [`DispatchError::Db`] if the database fails.
    pub async fn register(
        &mut self,
        worker_id: &str,
        incarnation: &str,
        queues: &[String],
        slots: u32,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        // Written before memory changes (agy's review): a failed write leaves the worker
        // unknown at this incarnation, so its next registration queues them again.
        let new = !self.workers.known_as(worker_id, incarnation);
        if new {
            self.db.requeue_unschedulable(now).await?;
        }
        self.away.remove(worker_id);
        self.workers.register(worker_id, incarnation, queues, slots);
        if new {
            self.rejections.clear();
            self.code_missing.clear();
            self.wants.clear();
            // An earlier incarnation's refusals of triggers aren't this one's (agy's review of
            // M5.3j: its service counted from 1 again, below the refusal's count).
            self.forget_trigger_refusals_of(worker_id);
        }
        Ok(())
    }

    /// A root's accepted content hashes and its current parse's schedr version (see
    /// [`crate::discovery`]): its tasks go only to workers that have the root at one of those
    /// hashes and are of at least that version.
    pub fn set_current_code(
        &mut self,
        root: &str,
        accepted: &BTreeSet<String>,
        version: Option<SchedrVersion>,
    ) {
        if self.current_code.get(root).map(|(a, _)| a) != Some(accepted) {
            tracing::debug!(root, ?accepted, "a root's current code changed");
        }
        self.current_code
            .insert(root.to_owned(), (accepted.clone(), version));
    }

    /// Each root's connections (decision 174): a task's assignment carries those it declares.
    /// `parsed` is the content hash of each root's current parse (its registry's).
    pub fn set_connections(
        &mut self,
        registries: &BTreeMap<String, Arc<Registry>>,
        parsed: &BTreeMap<String, String>,
    ) {
        self.connections = registries
            .iter()
            .map(|(root, registry)| {
                (
                    root.clone(),
                    (parsed.get(root).cloned(), Arc::clone(registry)),
                )
            })
            .collect();
    }

    /// A worker's stream ended: no task, cleanup nor connections job goes to it until it
    /// registers again.
    pub fn worker_disconnected(&mut self, worker_id: &str) {
        self.workers.disconnected(worker_id);
    }

    /// A worker a restarted master read back, not registered with it yet (see `away`).
    pub fn worker_away(&mut self, worker_id: &str) {
        self.away.insert(worker_id.to_owned());
    }

    /// The workers that may still come back with their attempts in their journals: read back
    /// by a restarted master, or disconnected, and not lost yet (their leases running).
    fn may_come_back(&self) -> Vec<String> {
        let disconnected = self.workers.all().filter(|worker| !worker.connected);
        let mut ids: BTreeSet<String> = disconnected.map(|worker| worker.id.clone()).collect();
        ids.extend(self.away.iter().cloned());
        ids.into_iter().collect()
    }

    /// The roots having connections, by name.
    #[must_use]
    pub fn connection_roots(&self) -> Vec<String> {
        self.connections
            .iter()
            .filter(|(_, (_, registry))| {
                !registry.connections.is_empty() || !registry.refused.is_empty()
            })
            .map(|(root, _)| root.clone())
            .collect()
    }

    /// A root's connections, if it has any.
    #[must_use]
    pub fn registry(&self, root: &str) -> Option<&Arc<Registry>> {
        self.connections.get(root).map(|(_, registry)| registry)
    }

    /// The worker a connections job of `root` goes to (decision 193), with the hash it has
    /// the root at: `wanted`, else a connected, active worker having the root's current code,
    /// the one running the fewest attempts. Why none can, otherwise. The current code is the
    /// current parse's exactly (not newer code whose parse is on its way): its connections are
    /// the ones the job carries.
    ///
    /// # Errors
    ///
    /// Why no worker can take it, for the command's rejection.
    pub fn connection_worker(
        &self,
        root: &str,
        wanted: Option<&str>,
    ) -> Result<(String, String), String> {
        let Some(parsed) = self
            .connections
            .get(root)
            .and_then(|(hash, _)| hash.as_ref())
        else {
            return Err(format!("root `{root}` has no parsed code yet"));
        };
        let current =
            |w: &crate::workers::Worker| w.roots.get(root).filter(|hash| *hash == parsed).cloned();
        if let Some(id) = wanted {
            let worker = self
                .workers
                .get(id)
                .filter(|w| w.connected)
                .ok_or_else(|| format!("worker `{id}` isn't connected"))?;
            // As for a task: a draining or drained worker takes no new work.
            if worker.state != crate::workers::WorkerState::Active || worker.drained {
                return Err(format!("worker `{id}` is draining or drained"));
            }
            return current(worker)
                .map(|hash| (id.to_owned(), hash))
                .ok_or_else(|| {
                    format!("worker `{id}` doesn't have root `{root}` at its current code")
                });
        }
        self.workers
            .all()
            .filter(|w| w.state == crate::workers::WorkerState::Active && !w.drained && w.connected)
            .filter_map(|w| current(w).map(|hash| (w, hash)))
            .min_by(|(a, _), (b, _)| {
                a.attempts
                    .len()
                    .cmp(&b.attempts.len())
                    .then(a.id.cmp(&b.id))
            })
            .map(|(w, hash)| (w.id.clone(), hash))
            .ok_or_else(|| format!("no active worker has root `{root}` at its current code"))
    }

    /// A worker's schedr version: it gets only tasks of parses no newer.
    pub fn set_worker_version(&mut self, worker_id: &str, version: Option<SchedrVersion>) {
        self.workers.set_version(worker_id, version);
    }

    /// A worker reported a root's content hash.
    pub fn report_root(&mut self, worker_id: &str, root: &str, hash: &str) {
        tracing::debug!(
            worker_id,
            root,
            hash,
            "a worker reported its code of a root"
        );
        if self.workers.report_root(worker_id, root, hash) {
            self.new_code.insert(worker_id.to_owned());
            self.refusals_dirty = true;
        }
    }

    /// A worker's heartbeat said how many times each of its services has become ready (DN37):
    /// its state, read by the next rounds (B284).
    pub fn report_services(&mut self, worker_id: &str, readies: BTreeMap<String, u64>) {
        if self.workers.report_services(worker_id, readies) {
            self.refusals_dirty = true;
        }
    }

    /// Forgets `worker_id`'s refusals of triggers: it is gone, or another incarnation.
    fn forget_trigger_refusals_of(&mut self, worker_id: &str) {
        self.trigger_refusals.retain(|_, by| {
            by.remove(worker_id);
            !by.is_empty()
        });
    }

    /// Forgets every refusal of `worker_id`, and its new code: it is gone.
    fn forget_refusals_of(&mut self, worker_id: &str) {
        self.code_missing.retain(|_, missing| {
            missing.by.remove(worker_id);
            missing.service.remove(worker_id);
            !missing.by.is_empty()
        });
        self.rejections.retain(|_, by| {
            by.remove(worker_id);
            !by.is_empty()
        });
        self.forget_trigger_refusals_of(worker_id);
        self.new_code.remove(worker_id);
        self.prune_wants();
    }

    /// The refusals a worker's state now answers (B284, B285): `(instance, worker)`. A
    /// "service not ready" refusal once the worker's service has become ready since (its count
    /// past the refusal's); a "code missing" one once the worker has new code. Never one of a worker that refused
    /// the task for itself: it won't run it whatever comes back.
    fn answered_refusals(&self) -> Vec<(String, String)> {
        let mut answered = Vec::new();
        for (instance, missing) in &self.code_missing {
            let excluded = self.rejections.get(instance);
            for worker in missing.by.keys() {
                if excluded.is_some_and(|r| r.contains_key(worker)) {
                    continue;
                }
                let able = match missing.service.get(worker) {
                    Some((Some(extension), refused)) => self
                        .workers
                        .service_ready_since(worker, extension, *refused),
                    Some((None, _)) => false,
                    None => self.new_code.contains(worker),
                };
                if able {
                    answered.push((instance.clone(), worker.clone()));
                }
            }
        }
        // A worker with new code that never refused a task (not eligible then, on older code:
        // agy's review, B287) and may run it now: the task is queued again for it, whether its
        // refusals were for code or workers' own. Only a worker eligible for it, as assignment
        // reads it: serving its queue, not drained, at its root's code.
        for worker in &self.new_code {
            for (instance, wants) in &self.wants {
                let refused = self
                    .code_missing
                    .get(instance)
                    .is_some_and(|m| m.by.contains_key(worker))
                    || self
                        .rejections
                        .get(instance)
                        .is_some_and(|r| r.contains_key(worker));
                if !refused && self.eligible_for(worker, wants) {
                    answered.push((instance.clone(), worker.clone()));
                }
            }
        }
        answered
    }

    /// Whether `worker` is eligible now for a task that `wants` (as assignment reads it).
    fn eligible_for(&self, worker: &str, wants: &Wants) -> bool {
        let current = self.current_code.get(&wants.root);
        let needs = Needs {
            extension: wants
                .extension
                .as_ref()
                .map(|(n, v)| (n.as_str(), v.as_str())),
            services: &wants.services,
            queue: &wants.queue,
            code: current.map(|(hashes, _)| (wants.root.as_str(), hashes)),
            version: wants
                .parse_version
                .parse::<SchedrVersion>()
                .ok()
                .max(current.and_then(|(_, version)| *version)),
            wait_step: false,
            may_queue: false,
        };
        self.workers.eligible(needs).any(|w| w.id == worker)
    }

    /// The round's part for workers able again (B284, B285): the refusals their state answers
    /// are forgotten, and those tasks, if `unschedulable`, queued again, their code wait
    /// starting over. Memory changes only once the queue is written (agy's review: a failed
    /// write would have forgotten them for good, the task left `unschedulable`).
    async fn able_again(&mut self, now: Timestamp) -> Result<(), DispatchError> {
        let master_now = (self.steady)(now);
        let prune_due = self
            .refusals_pruned
            .is_none_or(|at| master_now.duration_since(at) >= SignedDuration::from_mins(1));
        if self.refusals_dirty || prune_due {
            self.drop_refusals_not_waiting().await?;
            self.refusals_pruned = Some(master_now);
        }
        if !self.refusals_dirty {
            return Ok(());
        }
        let answered = self.answered_refusals();
        if answered.is_empty() {
            self.new_code.clear();
            self.refusals_dirty = false;
            self.prune_wants();
            return Ok(());
        }
        let again: Vec<String> = answered
            .iter()
            .map(|(instance, _)| instance.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        self.db.requeue_unschedulable_of(&again, now).await?;
        for (instance, worker) in &answered {
            if let Some(missing) = self.code_missing.get_mut(instance) {
                missing.by.remove(worker);
                missing.service.remove(worker);
            }
        }
        for instance in &again {
            if let Some(missing) = self.code_missing.get_mut(instance) {
                missing.since = (self.steady)(now);
                if missing.by.is_empty() {
                    self.code_missing.remove(instance);
                }
            }
        }
        self.new_code.clear();
        self.refusals_dirty = false;
        self.prune_wants();
        Ok(())
    }

    /// Drops the refusals of tasks in a final state or gone (cancelled, failed, their DAG
    /// removed: B286), read from the database before memory changes. A moved cleanup's
    /// (`cleaning_up`) and one being assigned keep theirs.
    async fn drop_refusals_not_waiting(&mut self) -> Result<(), DispatchError> {
        let tracked: Vec<String> = self
            .code_missing
            .keys()
            .chain(self.rejections.keys())
            .chain(self.wants.keys())
            .chain(self.unoffered_since.keys())
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if tracked.is_empty() {
            return Ok(());
        }
        let waiting = self.db.not_final(&tracked).await?;
        self.code_missing
            .retain(|instance, _| waiting.contains(instance));
        self.rejections
            .retain(|instance, _| waiting.contains(instance));
        self.wants.retain(|instance, _| waiting.contains(instance));
        // A cancelled or removed task's wait goes too (agy's review of M5.3d, as B286).
        self.unoffered_since
            .retain(|instance, _| waiting.contains(instance));
        Ok(())
    }

    /// How many task instances have refusals or needs kept (B286's test).
    #[cfg(test)]
    pub(crate) fn refusals_kept(&self) -> usize {
        self.code_missing
            .keys()
            .chain(self.rejections.keys())
            .chain(self.wants.keys())
            .chain(self.unoffered_since.keys())
            .collect::<BTreeSet<_>>()
            .len()
    }

    /// Drops what a task needs once it has no refusals left.
    fn prune_wants(&mut self) {
        let (missing, rejections) = (&self.code_missing, &self.rejections);
        self.wants.retain(|instance, _| {
            missing.contains_key(instance) || rejections.contains_key(instance)
        });
    }

    /// A worker withdrew a root (decision 303): its tasks no longer go there.
    pub fn withdraw_root(&mut self, worker_id: &str, root: &str) {
        self.workers.withdraw_root(worker_id, root);
    }

    /// A reconnecting worker still runs `attempt_id` (or holds its result): it keeps its
    /// slot, and the attempt counts as started, so it isn't taken back for want of a
    /// `Started` lost with the old stream (B50).
    ///
    /// # Errors
    ///
    /// [`DispatchError::Db`] if the database fails.
    pub async fn adopt(
        &mut self,
        worker_id: &str,
        attempt_id: &str,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        match self.db.mark_adopted(attempt_id, now).await {
            Ok(()) => {}
            // Refused for its data, it would be refused at every registration, and the worker
            // could never send the attempt's `Finished` (B128, as decision 115): left
            // unrecorded, while its slot is taken all the same (the worker runs it).
            Err(error) if error.is_data_fault() => {
                tracing::warn!(attempt_id, worker_id, %error, "can't record an adopted attempt's start");
                self.adopted_unrecorded.insert(attempt_id.to_owned());
            }
            Err(error) => return Err(error.into()),
        }
        // Whatever it held before this reconnect, it holds the slot its kind runs on once.
        self.workers.release(attempt_id);
        match self.task_of_attempt(attempt_id).await {
            Some(task) => self.take_slot(&task, (worker_id, attempt_id), now),
            None => self.workers.reserve(worker_id, attempt_id, now),
        }
        Ok(())
    }

    /// The task an attempt runs, as its run's DAG has it.
    async fn task_of_attempt(&self, attempt_id: &str) -> Option<schedr_model::Task> {
        let attempt = self.db.attempt(attempt_id).await.ok().flatten()?;
        let dag = self.db.run_dag(&attempt.run_id).await.ok().flatten()?;
        dag.task(&attempt.task_id).cloned()
    }

    /// The inputs of an open attempt as JSON (see [`attempt_inputs`]).
    ///
    /// # Errors
    ///
    /// [`DispatchError::Db`] if the database fails.
    pub async fn attempt_inputs(&self, attempt_id: &str) -> Result<Option<Vec<u8>>, DispatchError> {
        attempt_inputs(&self.db, attempt_id).await
    }

    /// A worker is draining: it gets no new tasks.
    pub fn draining(&mut self, worker_id: &str) {
        self.workers.draining(worker_id);
    }

    /// A worker is drained for maintenance: it gets no new tasks, and its pokes move at once:
    /// the messages that say so.
    pub fn drain(&mut self, worker_id: &str) -> Vec<Outgoing> {
        self.workers.set_drained(worker_id, true);
        let pokes = self
            .workers
            .get(worker_id)
            .map(|worker| worker.pokes.iter().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        pokes
            .iter()
            .map(|attempt_id| Outgoing {
                worker_id: worker_id.to_owned(),
                message: pb::MasterMessage {
                    message: Some(pb::master_message::Message::CancelAttempt(
                        pb::CancelAttempt {
                            attempt_id: attempt_id.clone(),
                            interrupted: true,
                        },
                    )),
                    clock: None,
                },
                stream: None,
            })
            .collect()
    }

    /// A worker is drained, as it was before it registered: its pokes are moved once they are
    /// known again ([`Self::drain`]).
    pub fn set_drained(&mut self, worker_id: &str) {
        self.workers.set_drained(worker_id, true);
    }

    /// Whether an attempt on a worker is a poke, which a drain moves at once.
    #[must_use]
    pub fn is_poke(&self, worker_id: &str, attempt_id: &str) -> bool {
        self.workers
            .get(worker_id)
            .is_some_and(|worker| worker.pokes.contains(attempt_id))
    }

    /// A worker's watcher slots.
    pub fn set_watcher_slots(&mut self, worker_id: &str, slots: u32) {
        self.workers.set_watcher_slots(worker_id, slots);
    }

    /// How many tasks past its slots a worker keeps waiting (decision 509).
    pub fn set_queue_depth(&mut self, worker_id: &str, depth: u32) {
        self.workers.set_queue_depth(worker_id, depth);
    }

    /// A drained worker is resumed: like a new worker, it gives `unschedulable` tasks
    /// another chance.
    ///
    /// # Errors
    ///
    /// [`DispatchError::Db`] if the database fails.
    pub async fn resume(&mut self, worker_id: &str, now: Timestamp) -> Result<(), DispatchError> {
        self.workers.set_drained(worker_id, false);
        self.rejections.clear();
        self.code_missing.clear();
        self.wants.clear();
        self.db.requeue_unschedulable(now).await?;
        Ok(())
    }

    /// One step of the loop: new runs get their tasks, retries whose delay passed are queued,
    /// assignments with no `Started` are taken back, and ready tasks are assigned.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn step(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, DispatchError> {
        let mut outgoing = Vec::new();
        self.step_into(in_round, now, &mut outgoing).await?;
        Ok(outgoing)
    }

    /// As [`Self::step`], into `outgoing`: the assignments made before a failure are there
    /// still (each stored before its message is built, B7).
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn step_into(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        self.prepare(in_round, now, outgoing).await?;
        self.expire_round(in_round, now).await?;
        self.assign_round(in_round, now, outgoing).await
    }

    /// Its master took the lead again: every parked wait step is unparked at the next round's
    /// start.
    pub fn lead_taken(&mut self) {
        self.unpark = Unpark::All;
    }

    /// A round's first part of the dispatcher's: runs prepared, due retries queued.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn prepare(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        outgoing.append(&mut self.stops);
        // A wait step whose turn failed after its park (B330): unparked first, so this round's
        // read finds it (one read before the round's lock finds it a round later). Taking the
        // lead, every parked one: which turns failed isn't known.
        match &self.unpark {
            Unpark::All => self.db.unpark_all_waits().await?,
            Unpark::These(ids) if !ids.is_empty() => {
                let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
                self.db.unpark_waits(&ids).await?;
            }
            Unpark::These(_) => {}
        }
        self.unpark = Unpark::These(BTreeSet::new());
        // Only a group's own writes are read back by (M4B.3); a round's aren't kept.
        self.witnesses.clear();
        self.take_back_found(in_round, now).await?;
        self.able_again(now).await?;
        self.execution.prepare_runs(in_round, now).await?;
        self.execution.queue_due_retries(in_round, now).await?;
        Ok(())
    }

    /// A round's part: assignments past their worker's echo expired, replaced incarnations'
    /// attempts ended.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn expire_round(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        self.expire(in_round, now).await?;
        self.end_replaced(in_round, now).await?;
        Ok(())
    }

    /// A round's assignments ([`Self::assign_into`]), the mapped lists read afresh: a worker's
    /// turn may have run since the round's last part (decision 469).
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn assign_round(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        self.resolved.clear();
        self.assign_into(in_round, now, outgoing).await
    }

    /// Assigns ready tasks to workers with free slots.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn assign(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, DispatchError> {
        let mut outgoing = Vec::new();
        self.assign_into(in_round, now, &mut outgoing).await?;
        Ok(outgoing)
    }

    /// As [`Self::assign`], into `outgoing`: all of the step's assignments, or, after a failure,
    /// none (nothing of them stored either).
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn assign_into(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        let read = self.assign_reads.take();
        let assigned = self.assign_reading(in_round, now, read, outgoing).await;
        // Read for these assignments only: a later round, or a turn, reads afresh.
        self.round_reads = None;
        self.read_upstream = None;
        assigned
    }

    /// [`Self::assign_into`], [`RoundReads`] read once its ready tasks are known.
    async fn assign_reading(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        read: Option<AssignReads>,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        self.set_aside.retain(|_, until| *until > now);
        self.fail_waiting_users(in_round, now).await?;
        // The stops of a step a timeout failed go now, not a round later.
        outgoing.append(&mut self.stops);
        self.assign_cleanups(now, outgoing).await?;
        self.wind_down_removed(in_round, now, outgoing).await?;
        // Read before the core lock, or now (M5.2cA).
        let read = match read {
            Some(read) => read,
            None => AssignReads::read(&self.db, now, self.rounds.assignments).await?,
        };
        let AssignReads {
            ready,
            round_reads,
            upstream,
        } = read;
        // The DAGs held read under the lock, not before it (Codex's review of M5.2c): an ID
        // conflict a parse upload stored meanwhile holds its tasks this round. Nothing ready
        // (an idle round), nothing read. With them, in the same statement, the DAGs' current
        // versions, under the lock too: one a parse upload stored meanwhile holds its limits
        // this round (Codex's review of M5.2c); nothing between here and their use below writes
        // a DAG's row.
        let (held, versions) = if ready.is_empty() {
            (BTreeMap::new(), Vec::new())
        } else {
            self.db.held_and_versions().await?
        };
        let ready = self.unless_held(ready, &held, now).await?;
        let (waits, ready): (Vec<ReadyInstance>, Vec<ReadyInstance>) = ready
            .into_iter()
            .filter(|r| !self.set_aside.contains_key(&r.instance_id))
            .partition(|r| r.dag.task(&r.task_id).is_some_and(waits_for_a_run));
        // Held Parcels whose run ended read or returned first, so a wait this round takes what
        // came back (decision 549): only runs that ended, nothing moving any more (decision note
        // 120; B332, decision note 117); the rest is the retention job's full pass.
        self.db
            .settle_parcels(
                self.parcels.max_returns,
                self.parcels.settle_batch,
                schedr_db::parcels::holds::Settling::Due,
            )
            .await?;
        let (chained, ready): (Vec<ReadyInstance>, Vec<ReadyInstance>) = ready
            .into_iter()
            .partition(|r| r.dag.task(&r.task_id).is_some_and(starts_a_run));
        self.chained_into(in_round, now, &chained, outgoing).await?;
        let (sending, mut ready): (Vec<ReadyInstance>, Vec<ReadyInstance>) = ready
            .into_iter()
            .partition(|r| r.dag.task(&r.task_id).is_some_and(sends_a_parcel));
        self.parcels_into(in_round, now, &sending, outgoing).await?;
        self.handing.clear();
        // The `@sensor(wait_for=...)`s whose run has come are assigned with the others.
        ready.extend(self.wait_for_runs(in_round, now, &waits).await?);
        // Nothing ready (an idle round): no transaction, nothing to keep.
        if ready.is_empty() {
            self.metrics.set_waiting(&[]);
            return Ok(());
        }
        self.round_reads = Some(round_reads);
        self.read_upstream = Some(upstream);
        self.read_limits(versions.into_iter().collect()).await?;
        // The step's assignments are one transaction: stored together, with one lease check
        // and one commit (T2, 2.10b). What they changed in memory (the slots reserved) and the
        // messages built for them go with a rollback.
        let (workers, active, built) = (self.workers.clone(), self.active.clone(), outgoing.len());
        let db = self.db.clone();
        let together =
            Box::pin(db.atomically(self.assign_each(in_round, now, &ready, outgoing))).await;
        let Err(error) = together else {
            // Counted once stored (a step redone one at a time would count them twice).
            self.count_assignments(outgoing.len() - built);
            return Ok(());
        };
        // A commit cut off may have stored them all (they are one transaction): one of its new
        // attempts there means it did, and its messages go; none, or no answer, means it
        // didn't (taken back; a stored one is taken back once the worker's echo shows it
        // unstarted, B240).
        if matches!(error, DispatchError::Db(DbError::CommitUnknown))
            && self.stored(&outgoing[built..]).await
        {
            self.count_assignments(outgoing.len() - built);
            return Ok(());
        }
        self.workers = workers;
        self.active = active;
        if error.commit_unknown() {
            // Read back as not stored, or not read back at all.
            self.recount();
        }
        outgoing.truncate(built);
        if !task_specific(&error) {
            return Err(error);
        }
        // One task may fail every time (its data won't read, the database refuses it): one at
        // a time, the others go on and it is set aside, instead of every round failing on it.
        if matches!(error, DispatchError::Redo) {
            tracing::debug!("an assignment of the round's batch ended: assigning one at a time");
        } else {
            tracing::warn!(%error, "a round's assignments failed together: assigning one at a time");
        }
        self.assign_one_by_one(in_round, now, &ready, outgoing)
            .await
    }

    /// Cancels what the runs of removed DAGs haven't started (B192): each run whole or not at
    /// all, so a run that fails is found again the next round, never left with its tasks
    /// ended and itself running (Codex's review).
    async fn wind_down_removed(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        let runs = self.db.removed_dags_runs().await?;
        if runs.is_empty() {
            return Ok(());
        }
        let open = self.db.open_attempts(None).await?;
        for run_id in runs {
            // One run that can't be wound down holds no other assignment up.
            let wound = Box::pin(
                self.db
                    .atomically(self.execution.wind_down(in_round, &run_id, now)),
            )
            .await;
            let stopped = match wound {
                Ok(_) => self.cancel_unstarted(in_round, &run_id, &open, now).await,
                Err(error) => Err(error.into()),
            };
            match stopped {
                Ok(stops) => outgoing.extend(stops),
                Err(error) => {
                    tracing::warn!(run_id, %error, "a removed DAG's run not wound down yet");
                }
            }
        }
        Ok(())
    }

    /// A removed DAG's assignments of `run_id` that haven't started (no `Started` stored or
    /// waiting) are cancelled as a task cancel is (Codex's review of B192): the worker is told
    /// not to start them. Resources' cleanups and moved cleanups go on.
    async fn cancel_unstarted(
        &mut self,
        in_round: &InRound,
        run_id: &str,
        open: &[schedr_db::attempts::StoredAttempt],
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, DispatchError> {
        let Some(run) = self.db.run_tasks(run_id).await? else {
            return Ok(Vec::new());
        };
        let mut stops = Vec::new();
        for attempt in open.iter().filter(|a| a.run_id == run_id) {
            let unstarted = !attempt.started
                && !attempt.moving
                && !self.arrivals.start_waiting(&attempt.hold())
                && run.dag.resource_of_cleanup(&attempt.task_id).is_none();
            let instance = run
                .instances
                .iter()
                .find(|i| i.task_id == attempt.task_id && i.map_index == attempt.map_index);
            let running = instance.is_some_and(|i| {
                i.state == schedr_model::TaskInstanceState::Running && !run.cancels(i)
            });
            if unstarted && running {
                let key = (&attempt.task_id, Some(attempt.map_index));
                stops.extend(self.cancel_task(in_round, run_id, key, now).await?.1);
            }
        }
        Ok(stops)
    }

    /// The ready tasks but those of a held DAG (its resources' cleanups still run): a removed
    /// DAG's are left out, [`Self::wind_down_removed`] cancelling them (B192); a DAG in an ID
    /// conflict's wait until it is resolved (B193, decision 107).
    async fn unless_held(
        &mut self,
        ready: Vec<ReadyInstance>,
        held: &BTreeMap<String, bool>,
        now: Timestamp,
    ) -> Result<Vec<ReadyInstance>, DispatchError> {
        if ready.is_empty() {
            return Ok(ready);
        }
        let mut free = Vec::with_capacity(ready.len());
        let mut reasons = Waits::default();
        for instance in ready {
            let cleanup = instance
                .dag
                .resource_of_cleanup(&instance.task_id)
                .is_some();
            match held.get(instance.dag.id.as_str()) {
                Some(true) if !cleanup => {}
                Some(false) if !cleanup => {
                    if instance.queued_reason.as_deref() != Some(DAG_IN_CONFLICT) {
                        reasons.add(&instance, DAG_IN_CONFLICT.to_owned(), now);
                    }
                }
                _ => free.push(instance),
            }
        }
        if !reasons.is_empty() {
            self.store_waits(&reasons, now).await?;
        }
        Ok(free)
    }

    /// Fails each resource's user `unschedulable` for longer than the resource's
    /// `unschedulable_timeout` (the shortest, when it uses several), so the cleanup can run
    /// (decision 273).
    async fn fail_waiting_users(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        for waiting in self.db.unschedulable_instances().await? {
            let Some(limit) = waiting
                .dag
                .resources
                .iter()
                .filter(|r| r.users.contains(&waiting.task_id))
                .filter_map(|r| r.unschedulable_timeout_ms)
                .min()
            else {
                continue;
            };
            let limit = SignedDuration::from_millis(i64::try_from(limit).unwrap_or(i64::MAX));
            if waiting.since.checked_add(limit).unwrap_or(Timestamp::MAX) > now {
                continue;
            }
            let reason = format!(
                "no worker within {limit:#}: it uses a resource whose `unschedulable_timeout` \
                 ran out"
            );
            // One transaction: the task's end and the run's, and the stops sent with them.
            self.whole(async |me| {
                let (_, stops) = me
                    .execution
                    .fail_unschedulable(
                        in_round,
                        &waiting.run_id,
                        (&waiting.task_id, waiting.map_index),
                        reason,
                        now,
                    )
                    .await?;
                me.stop(&waiting.run_id, &stops).await
            })
            .await?;
        }
        Ok(())
    }

    /// The `wait_for` steps queued (decision 353): no worker takes them; each round each is
    /// ended once the run it waits for (or its task) has, or its `max_wait` ran out, and
    /// otherwise says what it waits for.
    async fn wait_for_runs(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        waits: &[ReadyInstance],
    ) -> Result<Vec<ReadyInstance>, DispatchError> {
        let mut reasons = Waits::default();
        let mut handed = Vec::new();
        for waiting in waits {
            // Its park commits before its look (decision 487: a post meanwhile wakes it); a
            // write after it failing leaves it parked, so it is unparked next round (B330, agy's
            // second review of M5.5d2: one transaction for both hid the park from a wake).
            match self.wait_turn(in_round, now, waiting, &mut reasons).await {
                Ok(true) => handed.push(waiting.clone()),
                Ok(false) => {}
                Err(error) => {
                    if let Unpark::These(ids) = &mut self.unpark {
                        ids.insert(waiting.instance_id.clone());
                    }
                    return Err(error);
                }
            }
        }
        if !reasons.is_empty() {
            self.store_waits(&reasons, now).await?;
        }
        Ok(handed)
    }

    /// One `wait_for` step's turn of a round (see [`Self::wait_for_runs`]): whether it is to be
    /// assigned (a sensor or task handed what it waited for).
    async fn wait_turn(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        waiting: &ReadyInstance,
        reasons: &mut Waits,
    ) -> Result<bool, DispatchError> {
        if let Some(parcels) = waiting
            .dag
            .task(&waiting.task_id)
            .and_then(|t| t.parcels.as_ref())
        {
            let parcels = parcels.clone();
            if self
                .task_parcels(in_round, waiting, &parcels, now, reasons)
                .await?
            {
                return Ok(true);
            }
            return Ok(false);
        }
        let (run_of, max_wait_ms) = match waiting.dag.task(&waiting.task_id).map(|t| &t.kind) {
            Some(TaskKind::WaitFor {
                run_of,
                max_wait_ms,
            }) => (run_of, max_wait_ms),
            Some(TaskKind::WaitForEvent { event, max_wait_ms }) => {
                self.wait_for_event(in_round, waiting, event, *max_wait_ms, now, reasons)
                    .await?;
                return Ok(false);
            }
            Some(TaskKind::WaitForParcels {
                reader,
                max_wait_ms,
            }) => {
                self.wait_for_parcels(in_round, waiting, reader, *max_wait_ms, now, reasons)
                    .await?;
                return Ok(false);
            }
            Some(TaskKind::Sensor {
                wait_for: Some(wait_for),
                max_wait_ms,
                ..
            }) => {
                if self
                    .sensor_run(in_round, waiting, wait_for, *max_wait_ms, now, reasons)
                    .await?
                {
                    return Ok(true);
                }
                return Ok(false);
            }
            _ => return Ok(false),
        };
        let Some(since) = self.db.ready_since(&waiting.instance_id).await? else {
            return Ok(false);
        };
        let deadline = self.deadline(since, *max_wait_ms);
        // Parked before the look (decision 487): looked at again at its deadline, or when a
        // run or task of that DAG ends.
        self.db
            .park_wait(
                &waiting.instance_id,
                deadline,
                (Some(run_of.dag.as_str()), None),
            )
            .await?;
        let found = self
            .matching_run(run_of, waiting.planned_for, since, None, deadline)
            .await?;
        let ended = match decide(found.as_ref()) {
            Some(ended) => ended,
            None if now >= deadline => WaitEnd::TimedOut,
            None => {
                let reason = self.wait_reason(run_of).await?;
                if waiting.queued_reason.as_deref() != Some(reason.as_str()) {
                    reasons.add(waiting, reason, now);
                }
                return Ok(false);
            }
        };
        self.whole(async |me| {
            let (_, stops) = me
                .execution
                .wait_ended(in_round, &waiting.run_id, &waiting.task_id, ended, now)
                .await?;
            me.stop(&waiting.run_id, &stops).await
        })
        .await?;
        Ok(false)
    }

    /// An `@sensor(wait_for=...)` queued (decision 353): once a matching run has ended (one its
    /// function hasn't said `NOT_YET` to), it is to be assigned with that run, which is recorded;
    /// past its `max_wait` it ends `TimedOut` here; else it says what it waits for. Returns
    /// whether it is to be assigned.
    async fn sensor_run(
        &mut self,
        in_round: &InRound,
        waiting: &ReadyInstance,
        wait_for: &SensorWaitFor,
        max_wait_ms: Option<u64>,
        now: Timestamp,
        reasons: &mut Waits,
    ) -> Result<bool, DispatchError> {
        let Some(wait) = self
            .db
            .sensor_wait(&waiting.instance_id, now, schedr_db::run_of::WaitBy::Turn)
            .await?
        else {
            return Ok(false);
        };
        let deadline = self.deadline(wait.since, max_wait_ms);
        if let Some(reader) = &wait_for.parcels {
            return self
                .sensor_parcels(in_round, waiting, reader, &wait, (deadline, now), reasons)
                .await;
        }
        let run_of = match wait_for.source() {
            Some(WaitSource::RunOf(run_of)) => run_of,
            Some(WaitSource::Event(event)) => {
                return self
                    .sensor_event(in_round, waiting, event, &wait, (deadline, now), reasons)
                    .await;
            }
            None => return Ok(false),
        };
        // Parked before the look (decision 487), as a `wait_for` node is.
        self.db
            .park_wait(
                &waiting.instance_id,
                deadline,
                (Some(run_of.dag.as_str()), None),
            )
            .await?;
        // A retry gets the run it was handed, unless its function said `NOT_YET` to it: the
        // data a call failed on isn't swapped for a newer run's (decision 353).
        let again = wait
            .handed
            .clone()
            .filter(|(handed, _)| wait.waited.as_ref().is_none_or(|(seen, _)| seen != handed));
        let found = match again {
            Some(handed) => Some(handed),
            None => self
                .matching_run(
                    run_of,
                    waiting.planned_for,
                    wait.since,
                    wait.waited.as_ref(),
                    deadline,
                )
                .await?
                .filter(|run| run_ended(&run.state))
                .map(|run| (run.run_id, run.ended_at.unwrap_or(now))),
        };
        if let Some((run_id, ended)) = found
            && let Some(mut result) = self.db.run_result(&run_id, run_of.task.as_ref()).await?
        {
            // Another DAG's output, as anyone reading it through the API sees it (decision
            // 131; Grok's review of M4.11d2): secret fields and passwords masked.
            if let Some(output) = result.get_mut("output") {
                schedr_config::masked::mask_data(output);
            }
            self.db
                .hand_run(&waiting.instance_id, &run_id, ended)
                .await?;
            self.handing.insert(waiting.instance_id.clone(), result);
            return Ok(true);
        }
        if now >= deadline {
            // One transaction: the attempt's end and the step's, or neither.
            self.whole(async |me| me.time_out(in_round, waiting, now).await)
                .await?;
            return Ok(false);
        }
        let reason = self.wait_reason(run_of).await?;
        if waiting.queued_reason.as_deref() != Some(reason.as_str()) {
            reasons.add(waiting, reason, now);
        }
        Ok(false)
    }

    /// When a wait waiting `since` with `max_wait_ms` (else `[sensors] default_max_wait`) times
    /// out.
    fn deadline(&self, since: Timestamp, max_wait_ms: Option<u64>) -> Timestamp {
        let max_wait = max_wait_ms.map_or(self.sensor_max_wait, Duration::from_millis);
        SignedDuration::try_from(max_wait)
            .ok()
            .and_then(|wait| since.checked_add(wait).ok())
            .unwrap_or(Timestamp::MAX)
    }

    /// The run of `run_of` a wait planned for `planned_for`, waiting `since`, matches (decision
    /// 353): with `lag` the newest planned for that moment, else the first to end since then;
    /// after `seen` (one its function said `NOT_YET` to), a later one. A run that ended after
    /// `deadline` still runs as far as the wait knows, though seen only now (a round late, a
    /// master restarting).
    async fn matching_run(
        &self,
        run_of: &RunOf,
        planned_for: Timestamp,
        since: Timestamp,
        seen: Option<&(String, Timestamp)>,
        deadline: Timestamp,
    ) -> Result<Option<OtherRun>, DispatchError> {
        // A lag past the times there are matches no run: the step waits out its time.
        let matching = match (run_of.lag_ms, seen) {
            (Some(lag), _) => planned_for
                .checked_sub(SignedDuration::from_millis(lag))
                .ok()
                .map(Matching::PlannedFor),
            (None, Some((run, at))) => Some(Matching::EndedAfterRun(*at, run.clone())),
            (None, None) => Some(Matching::EndedAfter(since)),
        };
        let task = run_of.task.as_ref().map(TaskId::as_str);
        let Some(matching) = matching else {
            return Ok(None);
        };
        let found = self.db.runs_of(run_of.dag.as_str(), task, matching).await?;
        Ok(found
            .into_iter()
            .next()
            // With `lag`, the one said NOT_YET to stays the newest until a newer one comes.
            .filter(|run| seen.is_none_or(|(seen, _)| &run.run_id != seen))
            .map(|mut run| {
                if run.ended_at.is_some_and(|at| at > deadline) {
                    "running".clone_into(&mut run.state);
                }
                run
            }))
    }

    /// What a `wait_for` step says it waits for; that its DAG isn't loaded, if it isn't (it may
    /// come from a folder that loads later, decision 353).
    async fn wait_reason(&self, run_of: &RunOf) -> Result<String, DispatchError> {
        let what = match &run_of.task {
            Some(task) => format!("task `{task}` of a run of `{}`", run_of.dag),
            None => format!("a run of `{}`", run_of.dag),
        };
        let loaded = self
            .db
            .stored_dag(&run_of.dag)
            .await?
            .is_some_and(|d| d.current.is_some());
        Ok(if loaded {
            format!("waiting for {what}")
        } else {
            format!("waiting for {what}; no DAG `{}` is loaded", run_of.dag)
        })
    }

    /// Reads what the concurrency limits need: the open attempts, once (the master's first
    /// round with tasks ready; then kept in memory); each DAG's current version, `versions`, is
    /// read with the ready tasks.
    async fn read_limits(
        &mut self,
        versions: BTreeMap<DagId, String>,
    ) -> Result<(), DispatchError> {
        if !self.active.is_loaded() {
            self.active.load(self.db.active_attempts().await?);
        }
        self.current_versions = versions;
        Ok(())
    }

    /// The DAG version whose limits across runs hold for `ready`: its DAG's current one, or
    /// its run's own if the DAG has none now (removed, in conflict) or it can't be read.
    /// With its version's ID.
    async fn current_dag(
        &self,
        ready: &ReadyInstance,
    ) -> Result<(Arc<Dag>, String), DispatchError> {
        let own = || Ok((Arc::clone(&ready.dag), ready.version_id.clone()));
        let Some(current) = self.current_versions.get(&ready.dag.id) else {
            return own();
        };
        if *current == ready.version_id {
            return own();
        }
        match self.db.dag_version(current).await {
            Ok(dag) => Ok((dag, current.clone())),
            Err(error) if error.is_data_fault() => {
                tracing::warn!(
                    %error,
                    dag_id = %ready.dag.id,
                    "the DAG's current version doesn't read: its run's own limits hold"
                );
                own()
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Whether one of `ready`'s concurrency limits is reached: then it waits, counted and its
    /// reason written (at most so many a round, as for the other reasons).
    async fn held_back(
        &self,
        ready: &ReadyInstance,
        task: &Task,
        tally: &mut Tally,
        now: Timestamp,
    ) -> Result<bool, DispatchError> {
        if ready.dag.resource_of_cleanup(&ready.task_id).is_some() {
            // A resource's cleanup isn't held by any limit (decision 225); it needs a slot.
            return Ok(false);
        }
        let (current, current_id) = self.current_dag(ready).await?;
        let in_current = if current_id == ready.version_id {
            Some(task)
        } else {
            tally.task_in(&current_id, &current, &ready.task_id)
        };
        let Some(reached) = self.active.reached_with(
            (&current, &ready.dag),
            (in_current, Some(task)),
            &ready.run_id,
            &ready.task_id,
        ) else {
            return Ok(false);
        };
        *tally.waiting.entry(reached.name).or_default() += 1;
        let reason = reached.reason();
        if ready.queued_reason.as_deref() != Some(reason.as_str())
            && tally.reasons.len() < self.rounds.waiting_reasons
        {
            tally.reasons.add(ready, reason, now);
        }
        Ok(true)
    }

    /// Makes `waits`' tasks unschedulable (no worker offers their extension), then notes their
    /// lines (agy's third review of M5.3k: the change had none).
    async fn store_unoffered(&self, waits: &Waits, now: Timestamp) -> Result<(), DispatchError> {
        self.db.set_unoffered(&waits.pairs(), now).await?;
        for (_, _, line) in &waits.0 {
            self.db.note(line.clone());
        }
        Ok(())
    }

    /// Writes `waits`' reasons, then notes their lines: after the write that makes them true,
    /// in its transaction when there is one.
    async fn store_waits(&self, waits: &Waits, now: Timestamp) -> Result<(), DispatchError> {
        self.db.set_queued_reasons(&waits.pairs(), now).await?;
        for (_, _, line) in &waits.0 {
            self.db.note(line.clone());
        }
        Ok(())
    }

    /// Counts `made` assignments, once stored.
    fn count_assignments(&self, made: usize) {
        self.metrics
            .assignments
            .inc_by(u64::try_from(made).unwrap_or(u64::MAX));
    }

    /// Whether the attempt of the first assignment in `built` is stored, after a commit whose
    /// outcome is unknown (see [`read_back`]; `false` if it can't be told).
    async fn stored(&self, built: &[Outgoing]) -> bool {
        let Some(attempt_id) = built.iter().find_map(|o| match &o.message.message {
            Some(pb::master_message::Message::AssignTask(assign)) => Some(&assign.attempt_id),
            _ => None,
        }) else {
            return false;
        };
        self.read_back
            .stored(|| async {
                let hold = HoldId::parse(attempt_id);
                matches!(self.db.attempt(hold.attempt()).await, Ok(Some(_)))
            })
            .await
    }

    /// The `ready` tasks assigned each in a transaction of its own; one whose assignment fails
    /// on its own is set aside for [`SET_ASIDE`], with a warning. An error that isn't one
    /// task's (the database gone, the lease lost), or every task failing, is the step's.
    async fn assign_one_by_one(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        ready: &[ReadyInstance],
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        let mut tally = Tally::default();
        let (mut failed, mut made) = (Vec::new(), 0);
        for (n, one) in ready.iter().enumerate() {
            // The round's cap holds here too (Grok's review of M5.1c1): the rest as in a batch.
            if tally.assigned >= self.rounds.assignments {
                let db = self.db.clone();
                let rest = Box::pin(db.atomically(self.past_the_cap(
                    in_round,
                    now,
                    &ready[n..],
                    &mut tally,
                )));
                if let Err(error) = rest.await {
                    tracing::warn!(%error, "the tasks past the round's cap not gone through");
                }
                break;
            }
            let (workers, active, built) =
                (self.workers.clone(), self.active.clone(), outgoing.len());
            let counted = tally.assigned;
            let db = self.db.clone();
            let assigned =
                Box::pin(db.atomically(self.assign_one(in_round, now, one, outgoing, &mut tally)))
                    .await;
            let Err(error) = assigned else {
                made += outgoing.len() - built;
                self.count_assignments(outgoing.len() - built);
                continue;
            };
            self.workers = workers;
            self.active = active;
            tally.assigned = counted;
            if error.commit_unknown() {
                // The rest of the round counts what is stored.
                self.recount();
                let versions = self.db.active_dag_versions().await?.into_iter().collect();
                self.read_limits(versions).await?;
            }
            outgoing.truncate(built);
            if !task_specific(&error) {
                return Err(error);
            }
            failed.push((one, error));
        }
        // Every one that tried failed (more than one, none assigned): the database's trouble,
        // not theirs. Those that only waited for a slot don't count.
        if made == 0 && failed.len() > 1 {
            return Err(failed.swap_remove(0).1);
        }
        for (one, error) in failed {
            let until = now.checked_add(self.set_aside_for).unwrap_or(now);
            tracing::warn!(
                %error,
                run_id = one.run_id,
                task_id = %one.task_id,
                %until,
                "a task's assignment failed on its own: set aside, the others go on"
            );
            self.set_aside.insert(one.instance_id.clone(), until);
        }
        // Its own transaction: shown only, and the assignments are stored already.
        let db = self.db.clone();
        let written = Box::pin(db.atomically(self.store_waits(&tally.reasons, now))).await;
        if let Err(error) = written {
            tracing::warn!(%error, "waiting reasons not written");
        }
        // Not shown only: the instances' state. Not written, each is due again at once (agy's
        // review of M5.3d: its wait started over).
        let unoffered = Box::pin(db.atomically(self.store_unoffered(&tally.unoffered, now))).await;
        if let Err(error) = unoffered {
            tracing::warn!(%error, "unoffered extension tasks not made unschedulable");
            for (instance_id, _, _) in &tally.unoffered.0 {
                self.unoffered_since
                    .insert(instance_id.clone(), Timestamp::UNIX_EPOCH);
            }
        }
        let waiting: Vec<(&'static str, i64)> = tally.waiting.into_iter().collect();
        self.metrics.set_waiting(&waiting);
        Ok(())
    }

    /// Assigns the `ready` tasks to workers with free slots, each assignment's message into
    /// `outgoing` once it is stored (in [`Self::assign_into`]'s transaction).
    async fn assign_each(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        ready: &[ReadyInstance],
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        let mut tally = Tally::default();
        // Picked one by one (each sees the slots and limits the ones before it took), claimed
        // together, then each one's message built (decision 482).
        let mut picks = Vec::new();
        for (n, one) in ready.iter().enumerate() {
            if tally.assigned >= self.rounds.assignments {
                self.past_the_cap(in_round, now, &ready[n..], &mut tally)
                    .await?;
                break;
            }
            if let Some(pick) = self.pick_one(in_round, now, one, &mut tally).await? {
                picks.push((one, pick));
            }
        }
        let claims: Vec<(&str, &str, &str)> = picks
            .iter()
            .map(|(one, pick)| {
                (
                    one.instance_id.as_str(),
                    pick.worker_id.as_str(),
                    pick.attempt_id.as_str(),
                )
            })
            .collect();
        let tries = if claims.is_empty() {
            BTreeMap::new()
        } else {
            self.db.claim_attempts(&claims, now).await?
        };
        let in_batch = picks.len() > 1;
        // The batch's upstream outcomes and outputs in one statement, not two or three a task
        // (M5.2a): each task's inputs and outcomes are built from it.
        let wanted: BTreeSet<(String, TaskId)> = picks
            .iter()
            .filter_map(|(one, _)| Some((one, one.dag.task(&one.task_id)?)))
            .flat_map(|(one, task)| {
                mapping::upstream_wanted(task)
                    .into_iter()
                    .map(|upstream| (one.run_id.clone(), upstream))
            })
            .collect();
        // Read before the lock when it covers the picks (M5.2cA); else now.
        let read = match self.read_upstream.take() {
            Some(read) if read.covers_all(&wanted) => read,
            _ => mapping::Upstream::read(&self.db, wanted).await?,
        };
        for (one, pick) in picks {
            let try_number = tries.get(&one.instance_id).copied();
            let built = (pick, try_number);
            self.build_one(
                (in_round, now),
                one,
                built,
                (in_batch, Some(&read)),
                outgoing,
                &mut tally,
            )
            .await?;
        }
        self.store_waits(&tally.reasons, now).await?;
        self.store_unoffered(&tally.unoffered, now).await?;
        let waiting: Vec<(&'static str, i64)> = tally.waiting.into_iter().collect();
        self.metrics.set_waiting(&waiting);
        Ok(())
    }

    /// The ready tasks a round reaches once it has made its assignments (decision 481): not
    /// gone through for their limits and workers, but counted as waiting for the next round and
    /// shown pending, the reason written with the others (in statements over many tasks). A
    /// wait step switched off or out of time still ends now: read once a round
    /// ([`RoundReads`]), that check costs a statement only for one that ends.
    async fn past_the_cap(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        rest: &[ReadyInstance],
        tally: &mut Tally,
    ) -> Result<(), DispatchError> {
        let pending = pending_reason(self.rounds.assignments);
        // At most a statement's worth a round (Grok's review): a reason stays once written,
        // so a longer backlog shows pending over the next rounds.
        let mut shown = 0;
        for ready in rest {
            let dag = Arc::clone(&ready.dag);
            let Some(task) = tally.task_in(&ready.version_id, &dag, &ready.task_id) else {
                continue;
            };
            if self
                .ended_before_its_call(in_round, ready, task, now)
                .await?
            {
                continue;
            }
            *tally.waiting.entry("next_round").or_default() += 1;
            if ready.queued_reason.as_deref() != Some(pending.as_str())
                && shown < self.rounds.pending_reasons
            {
                shown += 1;
                tally.reasons.add(ready, pending.clone(), now);
            }
        }
        Ok(())
    }

    /// Assigns one ready task to a worker with a free slot, its message into `outgoing` once
    /// it is stored; or says why it waits.
    /// The run's parameters as JSON, for the task; empty for a DAG that takes none (the runner
    /// reads `{}`), so nothing is read.
    async fn params_json(&self, ready: &ReadyInstance) -> Result<Vec<u8>, DispatchError> {
        if ready.dag.params.is_none() {
            return Ok(Vec::new());
        }
        Ok(self
            .db
            .run_params(&ready.run_id)
            .await?
            .map(|p| p.to_string().into_bytes())
            .unwrap_or_default())
    }

    async fn assign_one(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        ready: &ReadyInstance,
        outgoing: &mut Vec<Outgoing>,
        tally: &mut Tally,
    ) -> Result<(), DispatchError> {
        let Some(pick) = self.pick_one(in_round, now, ready, tally).await? else {
            return Ok(());
        };
        let claim = [(
            ready.instance_id.as_str(),
            pick.worker_id.as_str(),
            pick.attempt_id.as_str(),
        )];
        let tries = self.db.claim_attempts(&claim, now).await?;
        let try_number = tries.get(&ready.instance_id).copied();
        self.build_one(
            (in_round, now),
            ready,
            (pick, try_number),
            (false, None),
            outgoing,
            tally,
        )
        .await
    }

    /// The first part of an assignment (decision 482): whether `ready` goes this round, and to
    /// which worker, its slot and its place under the concurrency limits taken at once (so the
    /// next task picked sees them), under a new attempt ID; or why it waits.
    async fn pick_one(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        ready: &ReadyInstance,
        tally: &mut Tally,
    ) -> Result<Option<Pick>, DispatchError> {
        let dag = Arc::clone(&ready.dag);
        let Some(task) = tally.task_in(&ready.version_id, &dag, &ready.task_id) else {
            return Ok(None);
        };
        if self
            .ended_before_its_call(in_round, ready, task, now)
            .await?
        {
            return Ok(None);
        }
        // Its concurrency limits first: a task over one waits for it, whatever the workers.
        if self.held_back(ready, task, tally, now).await? {
            return Ok(None);
        }
        let excluded: BTreeSet<String> = self
            .rejections
            .get(&ready.instance_id)
            .map(|r| r.keys().cloned().collect())
            .unwrap_or_default();
        let needs = self.needs_of(ready, task);
        // Workers that didn't have the code yet come last: the others are asked first.
        let mut without_code = excluded.clone();
        if let Some(missing) = self.code_missing.get(&ready.instance_id) {
            without_code.extend(missing.by.keys().cloned());
        }
        // A free slot anywhere before any queue (decision 509; Codex's review of M5.2e: the
        // workers with the code first, then the rest, each for a free slot, then for a queue).
        let free_only = Needs {
            may_queue: false,
            ..needs
        };
        let picked = self
            .workers
            .pick(free_only, &without_code)
            .or_else(|| self.workers.pick(free_only, &excluded))
            .or_else(|| {
                needs.may_queue.then(|| {
                    self.workers
                        .pick(needs, &without_code)
                        .or_else(|| self.workers.pick(needs, &excluded))
                })?
            });
        let Some(worker_id) = picked.map(str::to_owned) else {
            let (why, reason) = self.why_waiting(needs, &excluded);
            *tally.waiting.entry(why).or_default() += 1;
            if why == UNOFFERED {
                let since = *self
                    .unoffered_since
                    .entry(ready.instance_id.clone())
                    .or_insert_with(|| (self.steady)(now));
                // At most so many a round, as the waiting reasons: the rest in the next ones
                // (agy's review of M5.3d).
                if (self.steady)(now).duration_since(since) >= self.unoffered_wait
                    && tally.unoffered.len() < self.rounds.waiting_reasons
                {
                    self.unoffered_since.remove(&ready.instance_id);
                    tally.unoffered.add(ready, reason, now);
                    return Ok(None);
                }
            } else {
                self.unoffered_since.remove(&ready.instance_id);
            }
            // At most so many a round: the rest in the next ones (B18).
            if ready.queued_reason.as_deref() != Some(reason.as_str())
                && tally.reasons.len() < self.rounds.waiting_reasons
            {
                tally.reasons.add(ready, reason, now);
            }
            return Ok(None);
        };
        self.unoffered_since.remove(&ready.instance_id);
        let attempt_id = uuid::Uuid::now_v7().to_string();
        self.take_slot(task, (&worker_id, &attempt_id), now);
        self.active.assigned(&attempt_id, ready);
        // Into a free slot, as a task given back must be: it may queue again later.
        self.withdrawn.remove(&ready.instance_id);
        tally.assigned += 1;
        Ok(Some(Pick {
            worker_id,
            attempt_id,
        }))
    }

    /// The last part of an assignment, once its claim is stored (`try_number`; `None`: the
    /// instance wasn't queued any more): its message built into `outgoing`, or the attempt
    /// ended for what the master finds (inputs that don't fit its arguments or are too large,
    /// a message too large to send). The slot and the limits' place [`Self::pick_one`] took are
    /// given back when it doesn't go.
    async fn build_one(
        &mut self,
        (in_round, now): (&InRound, Timestamp),
        ready: &ReadyInstance,
        (pick, try_number): (Pick, Option<u32>),
        (in_batch, read): (bool, Option<&mapping::Upstream>),
        outgoing: &mut Vec<Outgoing>,
        tally: &mut Tally,
    ) -> Result<(), DispatchError> {
        let Pick {
            worker_id,
            attempt_id,
        } = pick;
        let dag = Arc::clone(&ready.dag);
        let (Some(try_number), Some(task)) = (
            try_number,
            tally.task_in(&ready.version_id, &dag, &ready.task_id),
        ) else {
            self.unpick(&attempt_id, tally);
            return Ok(());
        };
        let inputs = mapping::inputs_from(
            &self.db,
            &ready.dag,
            &ready.run_id,
            (task, ready.map_index),
            &mut self.resolved,
            read,
        )
        .await;
        let inputs = match inputs {
            Ok(inputs) => inputs,
            Err(InputsError::Db(error)) => return Err(error.into()),
            // Ending it may end its task or run, and so what the batch picked after it.
            Err(InputsError::NotArguments(_)) if in_batch => return Err(DispatchError::Redo),
            Err(InputsError::NotArguments(why)) => {
                self.unpick(&attempt_id, tally);
                let end = failed_by_master(INPUT_MISMATCH, "InputMismatch", &why);
                self.end_ready(in_round, ready, &attempt_id, end, now)
                    .await?;
                return Ok(());
            }
        };
        let inputs = serde_json::to_vec(&inputs).unwrap_or_else(|_| b"{}".to_vec());
        let outcomes =
            upstream_outcomes(&self.db, &ready.dag, &ready.run_id, &ready.task_id, read).await?;
        let params = self.params_json(ready).await?;
        if inputs.len() > MAX_INPUTS {
            if in_batch {
                return Err(DispatchError::Redo);
            }
            self.unpick(&attempt_id, tally);
            self.end(
                in_round,
                &attempt_id,
                &ready.run_id,
                (&ready.task_id, ready.map_index),
                inputs_too_large(),
                now,
            )
            .await?;
            return Ok(());
        }
        let mut message = self.assign_message(
            ready,
            &worker_id,
            &attempt_id,
            try_number,
            (inputs, outcomes, params),
        );
        self.add_event(ready, &mut message).await?;
        self.keep_deadline(ready, task, &mut message, now).await?;
        let fits = self
            .if_it_fits(in_round, ready, &attempt_id, (message, in_batch), now)
            .await?;
        let Some(message) = fits else {
            self.unpick(&attempt_id, tally);
            return Ok(());
        };
        self.note(crate::timeline::of_task(
            (&ready.run_id, &ready.task_id, ready.map_index),
            Level::Info,
            format!("given to {worker_id} (try {try_number})"),
            now,
        ));
        outgoing.push(Outgoing {
            worker_id,
            message,
            stream: None,
        });
        Ok(())
    }

    /// Gives back what [`Self::pick_one`] took for an assignment that doesn't go.
    fn unpick(&mut self, attempt_id: &str, tally: &mut Tally) {
        self.workers.release(attempt_id);
        self.active.remove(attempt_id);
        tally.assigned = tally.assigned.saturating_sub(1);
    }

    /// When `started` began, received `now`: the worker's start in this master's time
    /// (M5.1m) turned into the wall clock `now` is on, never after `now`; `now` itself from an
    /// older worker, without its estimate, or on another master's timeline.
    fn start_time(&self, started: &pb::Started, now: Timestamp) -> Timestamp {
        let Some(ms) = started.started_master_ms else {
            return now;
        };
        if started.started_timeline != crate::clock::timeline() {
            return now;
        }
        let Ok(at) = Timestamp::from_millisecond(ms) else {
            return now;
        };
        // How long ago in master time, the same span ago on the wall clock, both read now:
        // `now` was read earlier, before the lock and the transaction (Grok's review of M5.1m).
        let wall = self.wall.map_or(now, |wall| wall());
        let ago = (self.steady)(wall).duration_since(at);
        if ago.is_negative() {
            return now;
        }
        self.metrics.start_recorded.observe(ago.as_secs_f64());
        wall.checked_sub(ago).map_or(now, |start| start.min(now))
    }

    /// A worker reported `Started`. Returns a `CancelAttempt` if the attempt was taken back,
    /// ended or belongs to another worker.
    ///
    /// # Errors
    ///
    /// [`DispatchError::Db`] if the database fails.
    pub async fn started(
        &mut self,
        worker_id: &str,
        started: &pb::Started,
        now: Timestamp,
    ) -> Result<Option<Outgoing>, DispatchError> {
        let method = start_method(started);
        let at = self.start_time(started, now);
        // Its current hold only (decision 535): a worker's earlier hold of it is not it.
        let hold = HoldId::parse(&started.attempt_id);
        let attempt = self.db.attempt(hold.attempt()).await?;
        if let Some(attempt) = attempt.filter(|a| a.worker_id == worker_id && a.hold() == hold)
            && self.db.mark_started(&attempt.id, method, at).await?
        {
            // A start already recorded changes only the method: no witness of this write.
            if !attempt.started {
                self.witnesses.push((attempt.id.clone(), Witness::Started));
            }
            // It found a worker: who rejected it before doesn't matter any more.
            self.rejections.remove(&attempt.instance_id);
            self.code_missing.remove(&attempt.instance_id);
            self.wants.remove(&attempt.instance_id);
            return Ok(None);
        }
        Ok(Some(cancel(worker_id, &started.attempt_id)))
    }

    /// A turn's `Started`s together (M5.1d), as [`Self::started`] handles each: the attempts
    /// read in one query, their starts recorded in a statement for each start method. One that
    /// isn't this worker's, or is no longer running, is answered with a cancel.
    ///
    /// # Errors
    ///
    /// [`DispatchError::Db`] if the database fails: the caller's transaction rolls back, and
    /// the messages are handled one by one.
    pub async fn started_group(
        &mut self,
        worker_id: &str,
        group: &[pb::Started],
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, DispatchError> {
        self.started_batch(&[(worker_id, group)], now).await
    }

    /// What the round's results part read before the lock, for its batch's transaction.
    pub fn give_results_reads(&mut self, reads: ResultsReads) {
        self.results_reads = reads;
    }

    /// Drops what was read before the lock: past the batch's transaction (a fallback reads
    /// afresh).
    pub fn drop_results_reads(&mut self) {
        self.results_reads = ResultsReads::default();
    }

    /// `ids`' attempts: as read before the lock if every one was, else read now.
    async fn batch_attempts(
        &self,
        ids: &[&str],
    ) -> Result<BTreeMap<String, StoredAttempt>, DispatchError> {
        if let Some(read) = self.results_reads.attempts_of(ids) {
            return Ok(read);
        }
        Ok(self
            .db
            .attempts_by_ids(ids)
            .await?
            .into_iter()
            .map(|a| (a.id.clone(), a))
            .collect())
    }

    /// Workers' `Started`s together (M5.2cB3: a round's batch, every worker's), as
    /// [`Self::started_group`] handles one worker's: the attempts read in one query, their
    /// starts recorded in a statement for each start method. One that isn't its sender's, or
    /// is no longer running, is answered to its sender with a cancel.
    ///
    /// # Errors
    ///
    /// [`DispatchError::Db`] if the database fails: the caller's transaction rolls back.
    pub async fn started_batch(
        &mut self,
        batch: &[(&str, &[pb::Started])],
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, DispatchError> {
        // By attempt; each start counts only from its attempt's current hold (decision 535).
        let holds: Vec<HoldId> = batch
            .iter()
            .flat_map(|(_, group)| group.iter().map(|s| HoldId::parse(&s.attempt_id)))
            .collect();
        let ids: Vec<&str> = holds.iter().map(HoldId::attempt).collect();
        // Read under the lock, not before it (Codex's review of M5.2c): a registration's
        // adoption may have started one meanwhile, and a start's witness of the commit
        // (`Witness::Started`) must say what this write changed.
        let attempts: BTreeMap<String, StoredAttempt> = self
            .db
            .attempts_by_ids(&ids)
            .await?
            .into_iter()
            .map(|a| (a.id.clone(), a))
            .collect();
        let theirs = |worker_id: &str, wire: &str| {
            let hold = HoldId::parse(wire);
            attempts
                .get(hold.attempt())
                .is_some_and(|a| a.worker_id == worker_id && a.hold() == hold)
        };
        // Each attempt's last start method, as one by one would leave it, and its first
        // `Started`'s time (a later one is kept by the database anyway).
        let mut methods: BTreeMap<String, (&str, Timestamp)> = BTreeMap::new();
        for &(worker_id, group) in batch {
            for started in group {
                if theirs(worker_id, &started.attempt_id) {
                    let at = self.start_time(started, now);
                    methods
                        .entry(HoldId::parse(&started.attempt_id).attempt().to_owned())
                        .and_modify(|(method, _)| *method = start_method(started))
                        .or_insert((start_method(started), at));
                }
            }
        }
        let mut running = BTreeSet::new();
        for method in ["fork", "spawn"] {
            let of: Vec<(&str, Timestamp)> = methods
                .iter()
                .filter(|&(_, (m, _))| *m == method)
                .map(|(id, (_, at))| (id.as_str(), *at))
                .collect();
            running.extend(self.db.mark_started_many(&of, method).await?);
        }
        for id in &running {
            let attempt = &attempts[id];
            // A start already recorded changes only the method: no witness of this write.
            if !attempt.started {
                self.witnesses.push((attempt.id.clone(), Witness::Started));
            }
            // It found a worker: who rejected it before doesn't matter any more.
            self.rejections.remove(&attempt.instance_id);
            self.code_missing.remove(&attempt.instance_id);
            self.wants.remove(&attempt.instance_id);
        }
        Ok(batch
            .iter()
            .flat_map(|&(worker_id, group)| {
                group
                    .iter()
                    .filter(|s| {
                        !(running.contains(HoldId::parse(&s.attempt_id).attempt())
                            && theirs(worker_id, &s.attempt_id))
                    })
                    .map(move |s| cancel(worker_id, &s.attempt_id))
            })
            .collect())
    }

    /// Whether `worker_id` surely never started `attempt_id`, as its messages' echo says
    /// ([`crate::core::Arrivals::never_started`], B240).
    fn never_started(&self, worker_id: &str, attempt: &StoredAttempt) -> bool {
        // Its current hold: a moved cleanup's is assigned under its own ID (decision 535).
        self.trust_unknown || self.arrivals.never_started(worker_id, &attempt.hold())
    }

    /// Times this dispatcher on `steady` (see [`crate::clock`]).
    pub fn set_steady(&mut self, steady: crate::clock::Steady) {
        self.steady = steady;
    }

    /// Reads the wall clock from `wall` where it is compared with master time (M5.1m).
    pub fn set_wall(&mut self, wall: fn() -> Timestamp) {
        self.wall = Some(wall);
    }

    /// A worker rejected an assignment.
    ///
    /// # Errors
    ///
    /// [`DispatchError::BadMessage`] for an unknown reason, or [`DispatchError::Db`].
    pub async fn rejected(
        &mut self,
        in_round: &InRound,
        worker_id: &str,
        rejected: &pb::Rejected,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        let reaction = reject_reaction(rejected.reason).map_err(|e| DispatchError::BadMessage {
            worker_id: worker_id.to_owned(),
            reason: e.to_string(),
        })?;
        let hold = HoldId::parse(&rejected.attempt_id);
        let Some(attempt) = self.db.attempt(hold.attempt()).await? else {
            return Ok(());
        };
        // An earlier hold's refusal is not the current holder's (decision 535).
        if attempt.hold() != hold {
            return Ok(());
        }
        if attempt.moving && attempt.worker_id == worker_id && attempt.status.is_none() {
            return self
                .moved_cleanup_refused(&attempt, worker_id, rejected, now)
                .await;
        }
        if attempt.worker_id != worker_id || attempt.status.is_some() || attempt.started {
            return Ok(());
        }
        let reason = pb::RejectReason::try_from(rejected.reason)
            .map_or("unknown", |r| r.as_str_name())
            .trim_start_matches("REJECT_REASON_")
            .to_lowercase();
        self.metrics
            .rejections
            .get_or_create(&ReasonLabels { reason })
            .inc();
        self.workers.release(&attempt.id);
        self.active.remove(&attempt.id);
        let run = self.db.run_tasks(&attempt.run_id).await?;
        let cancelling = run
            .as_ref()
            .is_some_and(|run| run.cancels_instance(&attempt.instance_id));
        if cancelling {
            // Never a try, and nothing runs again: the task is cancelled (B5).
            self.db
                .undo_assignment(&attempt.id, TaskInstanceState::Cancelled, None, None, now)
                .await?;
            self.execution
                .settle(in_round, &attempt.run_id, now)
                .await?;
            return Ok(());
        }
        // Given back from a queue: next into a free slot only (decision 509).
        if rejected.reason == i32::from(pb::RejectReason::Withdrawn) {
            self.withdrawn.insert(attempt.instance_id.clone());
        }
        // The workers that could run it: once each has rejected it, it is unschedulable.
        let task = run.as_ref().and_then(|run| run.dag.task(&attempt.task_id));
        let eligible: Option<Vec<String>> = run.as_ref().zip(task).map(|(run, task)| {
            let needs = Needs {
                extension: extension_of(task),
                services: &task.settings.services,
                ..self.needs(&run.dag, &task.settings.queue, &run.parse_version)
            };
            self.workers.eligible(needs).map(|w| w.id.clone()).collect()
        });
        // The service a "not ready" refusal names, to forget it once that service is back: the
        // agent's `extension `<name>`: why`, an extension task's own or one a Python task calls
        // (decision 536); a name the task doesn't use is none.
        let extension = task.and_then(|task| refused_service(task, &rejected.detail));
        let wants = run.as_ref().zip(task).map(|(run, task)| Wants {
            extension: extension_of(task).map(|(n, v)| (n.to_owned(), v.to_owned())),
            services: task.settings.services.clone(),
            root: run.dag.location.root.clone(),
            queue: task.settings.queue.clone(),
            parse_version: run.parse_version.clone(),
        });
        let missing = Missing {
            code: false,
            extension,
            wants,
        };
        let (state, ready_at, reason) = match reaction {
            RejectReaction::Temporary => (TaskInstanceState::Queued, Some(now), None),
            RejectReaction::CodeNotThereYet => self.not_here(
                &attempt,
                rejected,
                Missing {
                    code: true,
                    ..missing
                },
                eligible.as_deref(),
                now,
            ),
            RejectReaction::WorkerSpecific => {
                self.not_here(&attempt, rejected, missing, eligible.as_deref(), now)
            }
        };
        self.db
            .undo_assignment(&attempt.id, state, ready_at, reason.as_deref(), now)
            .await?;
        self.note_given_back(&attempt, worker_id, &rejected.detail, now);
        Ok(())
    }

    /// The timeline line of an attempt a worker gave back, saying why (M5.3k).
    fn note_given_back(
        &mut self,
        attempt: &StoredAttempt,
        worker_id: &str,
        detail: &str,
        now: Timestamp,
    ) {
        let why = if detail.is_empty() {
            "no reason given"
        } else {
            detail
        };
        let message = format!(
            "{worker_id} gave it back (try {}): {why}",
            attempt.try_number
        );
        self.note(crate::timeline::of_task(
            (&attempt.run_id, &attempt.task_id, attempt.map_index),
            Level::Warning,
            message,
            now,
        ));
    }

    /// A worker's task ended and its cleanup starts: the instance is `cleaning_up`, its
    /// attempt open until `Finished`, and the task's result kept, for a worker lost meanwhile
    /// (decision 229). Only from the worker it was assigned to (B46).
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn task_ended(
        &mut self,
        in_round: &InRound,
        worker_id: &str,
        result: &pb::Finished,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        let hold = HoldId::parse(&result.attempt_id);
        if let Some(attempt) = self.db.attempt(hold.attempt()).await?
            && attempt.worker_id == worker_id
            && attempt.hold() == hold
            && attempt.status.is_none()
        {
            self.db
                .set_task_result(&attempt.id, &result.encode_to_vec())
                .await?;
            self.execution
                .cleaning_up(
                    in_round,
                    &attempt.run_id,
                    &attempt.task_id,
                    attempt.map_index,
                    now,
                )
                .await?;
        }
        Ok(())
    }

    /// A worker reported `Finished`: stored once (only from the worker the attempt was assigned
    /// to, B46), and always acknowledged.
    ///
    /// # Errors
    ///
    /// [`DispatchError::BadMessage`] for an unknown status, or a database failure.
    pub async fn finished(
        &mut self,
        in_round: &InRound,
        worker_id: &str,
        finished: &pb::Finished,
        now: Timestamp,
    ) -> Result<Outgoing, DispatchError> {
        let status =
            attempt_status_from_proto(finished.status).map_err(|e| DispatchError::BadMessage {
                worker_id: worker_id.to_owned(),
                reason: e.to_string(),
            })?;
        let hold = HoldId::parse(&finished.attempt_id);
        if let Some(attempt) = self.db.attempt(hold.attempt()).await? {
            // A cleanup under way when its worker was cut off (decision 255), reported when it
            // came back, while the cleanup waits to move: it ran, so it counts and doesn't
            // move (decision 282). The worker ran the task too, if it is the first move: its
            // own result stands (see `kept` below). Only one that ran: not needed (the master
            // dropped its gate, or its process never started) it never ran, and the move still
            // waits (B304).
            let ran = cleanup_ran(finished.cleanup.as_ref());
            // Only the current hold ends it (decision 535): a worker's earlier hold, told `Kill`
            // since, reports under its own ID, whatever it says.
            let holder = hold == attempt.hold();
            let left_by_it = holder
                && attempt.worker_id.is_empty()
                && attempt.status.is_none()
                && ran
                && self.db.cleanup_moved_from(&attempt.id).await?.as_deref() == Some(worker_id);
            // The handles the master never got, cleaned by the worker its cleanup first moved
            // from (B169): added to the attempt's cleanup, ended or not. Said to be a rest, it
            // never counts as the whole cleanup, even from the attempt's worker now.
            let rest_only = finished.cleanup.as_ref().is_some_and(|c| c.rest);
            // Only a rest that ran (agy's review of B304: one not needed was added as the rest,
            // and the rest then owed by nobody), and only hold 0's, the task's own run's
            // (decision 308). Any report not from the current hold may be it: a sender is its
            // hold, not its worker (agy's fifth review: the worker given the moved cleanup
            // itself sent hold 0's whole cleanup, and it was dropped).
            if (rest_only || (!holder && !left_by_it))
                && ran
                && hold.ran_the_task()
                && let Some(rest) = &finished.cleanup
                && self.db.rest_owed_by(&attempt.id).await?.as_deref() == Some(worker_id)
            {
                let rest = cleanup_end(rest, worker_id)?;
                if self.db.add_rest_cleanup(&attempt.id, &rest).await? {
                    self.rest_cleaned(in_round, &attempt, &rest, now).await?;
                }
                return Ok(finished_ack(worker_id, &finished.attempt_id));
            }
            if rest_only {
                // Added already, or not this worker's to clean: ignored.
                return Ok(finished_ack(worker_id, &finished.attempt_id));
            }
            if (attempt.worker_id != worker_id || !holder) && !left_by_it {
                // Not its attempt (B46): only the worker it was assigned to ran it, as its
                // current holder (decision 534). Acknowledged so the sender stops resending,
                // never stored, as `Started` is refused.
                tracing::warn!(
                    worker_id,
                    attempt_id = %finished.attempt_id,
                    owner = %attempt.worker_id,
                    "a worker reported the end of another worker's attempt; ignored"
                );
                return Ok(finished_ack(worker_id, &finished.attempt_id));
            }
            self.count_strike(&attempt, finished, status, now).await?;
            let mut error_summary = (!finished.error_summary_json.is_empty())
                .then(|| String::from_utf8_lossy(&finished.error_summary_json).into_owned());
            // Only for a result not stored yet (a repeated one is dropped anyway).
            if attempt.status.is_none()
                && CODE_GONE_ERRORS.contains(&finished.error_kind.as_str())
                && let Some(context) = self.changed_since(&attempt).await?
            {
                error_summary = Some(with_context(error_summary.as_deref(), &context));
            }
            let cleanup = finished
                .cleanup
                .as_ref()
                .map(|c| cleanup_end(c, worker_id))
                .transpose()?;
            // A cleanup that moved knows nothing of the task: its result is the kept one
            // (a refused one is reported as `result_not_stored`, and stands). Only hold 0, the
            // task's own run, ran the task; any later hold ran the cleanup alone (decision 535).
            let kept = if attempt.cleanup_moves > 0
                && !hold.ran_the_task()
                && finished.error_kind != RESULT_NOT_STORED
            {
                self.kept_result(&attempt).await?
            } else {
                None
            };
            let (end, result) = if let Some((kept, status)) = kept {
                ended(&kept, status, summary_of(&kept), cleanup)
            } else {
                ended(finished, status, error_summary, cleanup)
            };
            self.record(in_round, &attempt, &end, &result, now).await?;
        }
        Ok(finished_ack(worker_id, &finished.attempt_id))
    }

    /// Common `Finished`s, as one batch (see [`Self::finished_group`]).
    async fn finish_common(
        &mut self,
        in_round: &InRound,
        common: &[(&str, &StoredAttempt, &pb::Finished)],
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        if common.is_empty() {
            return Ok(());
        }
        let mut ends = Vec::with_capacity(common.len());
        let mut results = Vec::with_capacity(common.len());
        let mut cleared = Vec::new();
        for &(worker_id, attempt, finished) in common {
            let status = attempt_status_from_proto(finished.status).map_err(|e| {
                DispatchError::BadMessage {
                    worker_id: worker_id.to_owned(),
                    reason: e.to_string(),
                }
            })?;
            // A wait step's success clears its strikes: the group's together, below, but
            // before any strike after it (Grok's review: two runs of one wait step, a success
            // then a struck failure, keep the strike, as one by one).
            if finished.wait_step && !finished.struck && status == AttemptStatus::Success {
                cleared.push(attempt);
            } else {
                if finished.wait_step && finished.struck {
                    self.clear_wait_steps(&std::mem::take(&mut cleared)).await?;
                }
                self.count_strike(attempt, finished, status, now).await?;
            }
            let cleanup = finished
                .cleanup
                .as_ref()
                .map(|c| cleanup_end(c, worker_id))
                .transpose()?;
            let (end, result) = ended(finished, status, summary_of(finished), cleanup);
            self.workers.release(&attempt.id);
            self.active.remove(&attempt.id);
            ends.push(end);
            results.push((attempt, result));
        }
        let rows: Vec<(&str, &AttemptEnd)> = common
            .iter()
            .zip(&ends)
            .map(|((_, attempt, _), end)| (attempt.id.as_str(), end))
            .collect();
        self.clear_wait_steps(&cleared).await?;
        let recorded = self.db.end_attempts(&rows, now).await?;
        let mut by_run: BTreeMap<&str, Vec<(&TaskId, i32, &AttemptResult)>> = BTreeMap::new();
        for ((attempt, result), end) in results.iter().zip(&ends) {
            if recorded.contains(&attempt.id) {
                self.witnesses.push((attempt.id.clone(), Witness::Ended));
                self.metrics.attempt_ended(&end.status);
                by_run.entry(attempt.run_id.as_str()).or_default().push((
                    &attempt.task_id,
                    attempt.map_index,
                    result,
                ));
            }
        }
        // The runs moved forward together, their writes in a few statements (M5.2g).
        let runs: Vec<_> = by_run
            .into_iter()
            .map(|(run_id, results)| {
                let read = self.results_reads.runs.remove(run_id);
                (run_id, results, read)
            })
            .collect();
        let ids: Vec<&str> = runs.iter().map(|(run_id, _, _)| *run_id).collect();
        let done = self.execution.runs_finished(in_round, runs, now).await?;
        for (run_id, done) in ids.into_iter().zip(done) {
            self.stop(run_id, &done.stops).await?;
        }
        Ok(())
    }

    /// A turn's `Finished`s together (M4B.4, B184): the attempts read in one query, the
    /// common case (the worker's own attempt, not moved, its first result) ended in one
    /// statement, its outputs in another, each run read and moved forward once. Any other
    /// (a moved cleanup's, a rest, another worker's, code gone missing, a repeat) goes through
    /// [`Self::finished`] alone, first. Each is acknowledged.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if a message is malformed or the database fails: the caller's
    /// transaction rolls back, and the messages are handled one by one.
    pub async fn finished_group(
        &mut self,
        in_round: &InRound,
        worker_id: &str,
        group: &[pb::Finished],
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, DispatchError> {
        self.finished_batch(in_round, &[(worker_id, group)], now)
            .await
    }

    /// Workers' `Finished`s together (M5.2cB3: a round's batch, every worker's), as
    /// [`Self::finished_group`] handles one worker's: the attempts read in one query, the
    /// common case ended in one statement, its outputs in another, each run read and moved
    /// forward once; any other handled by [`Self::finished`] alone, in its place. Each is
    /// acknowledged to its sender.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if a message is malformed or the database fails: the caller's
    /// transaction rolls back.
    pub async fn finished_batch(
        &mut self,
        in_round: &InRound,
        batch: &[(&str, &[pb::Finished])],
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, DispatchError> {
        // By attempt: a hold's ID names its attempt (decision 535).
        let holds: Vec<HoldId> = batch
            .iter()
            .flat_map(|(_, group)| group.iter().map(|f| HoldId::parse(&f.attempt_id)))
            .collect();
        let ids: Vec<&str> = holds.iter().map(HoldId::attempt).collect();
        let attempts = self.batch_attempts(&ids).await?;
        // A repeat is a worker's second `Finished` for an attempt; another worker's is its own
        // (a moved cleanup's rest).
        let mut seen = BTreeSet::new();
        let mut common = Vec::new();
        for &(worker_id, group) in batch {
            for finished in group {
                let first = seen.insert((worker_id, finished.attempt_id.as_str()));
                match attempts.get(HoldId::parse(&finished.attempt_id).attempt()) {
                    Some(attempt) if first && is_common(attempt, finished, worker_id) => {
                        common.push((worker_id, attempt, finished));
                    }
                    // Gone, or a repeat: acknowledged only (as `finished` does).
                    None => {}
                    Some(_) if !first => {}
                    Some(attempt) if is_repeat(attempt, finished, worker_id) => {}
                    // In its place (Grok's review): what came before it stored first, so a
                    // mapped sibling's success before an uncommon failure stays a success, as
                    // one by one.
                    Some(_) => {
                        self.finish_common(in_round, &std::mem::take(&mut common), now)
                            .await?;
                        // It writes runs on its own reads: those read before the lock are no
                        // longer true (Codex's review of M5.2c).
                        self.results_reads.runs.clear();
                        self.finished(in_round, worker_id, finished, now).await?;
                    }
                }
            }
        }
        self.finish_common(in_round, &common, now).await?;
        Ok(batch
            .iter()
            .flat_map(|&(worker_id, group)| {
                group
                    .iter()
                    .map(move |f| finished_ack(worker_id, &f.attempt_id))
            })
            .collect())
    }

    /// Whether a wait step ended here, without a call: switched off, or out of time. A sensor
    /// handed a run that ended within its `max_wait` is called, though little of it is left
    /// (Grok's review of M4.11d2): the wait was answered in time.
    async fn ended_before_its_call(
        &mut self,
        in_round: &InRound,
        ready: &ReadyInstance,
        task: &schedr_model::Task,
        now: Timestamp,
    ) -> Result<bool, DispatchError> {
        if !matches!(task.kind, schedr_model::TaskKind::Sensor { .. }) {
            return Ok(false);
        }
        let handed = self.handing.contains_key(&ready.instance_id);
        Ok(self.failed_as_switched_off(in_round, ready, now).await?
            || (!handed && self.timed_out_waiting(in_round, ready, task, now).await?))
    }

    /// Fails a wait step switched off, whatever the workers: a run isn't kept open by what won't
    /// run. Returns whether it was.
    async fn failed_as_switched_off(
        &mut self,
        in_round: &InRound,
        ready: &ReadyInstance,
        now: Timestamp,
    ) -> Result<bool, DispatchError> {
        let Some(why) = self.switched_off(ready).await? else {
            return Ok(false);
        };
        if let Some((attempt_id, _)) = self.db.assign_attempt(&ready.instance_id, "", now).await? {
            let end = failed_by_master(schedr_model::runner::SWITCHED_OFF, "SwitchedOff", &why);
            self.end_ready(in_round, ready, &attempt_id, end, now)
                .await?;
        }
        Ok(true)
    }

    fn needs_of<'a>(&'a self, ready: &'a ReadyInstance, task: &'a schedr_model::Task) -> Needs<'a> {
        let wait_step = matches!(task.kind, schedr_model::TaskKind::Sensor { .. });
        Needs {
            wait_step,
            extension: extension_of(task),
            services: &task.settings.services,
            may_queue: !wait_step && !self.withdrawn.contains(&ready.instance_id),
            ..self.needs(&ready.dag, &task.settings.queue, &ready.parse_version)
        }
    }

    /// What is left of a wait step's `max_wait`, once it has started: it runs from its instance's
    /// first start, over retries and moves (decision 321). With it, that first start (for an
    /// `@sensor(wait_for=...)`, when it began to wait).
    async fn time_left(
        &self,
        ready: &ReadyInstance,
        task: &schedr_model::Task,
        now: Timestamp,
    ) -> Result<Option<(u64, Timestamp)>, DispatchError> {
        let schedr_model::TaskKind::Sensor {
            max_wait_ms,
            wait_for,
            ..
        } = &task.kind
        else {
            return Ok(None);
        };
        // An `@sensor(wait_for=...)`'s runs from when it began to wait, over its calls (353).
        let first = if wait_for.is_some() {
            self.db
                .sensor_wait(&ready.instance_id, now, schedr_db::run_of::WaitBy::Claimed)
                .await?
                .map(|wait| wait.since)
        } else if let Some(first) = self
            .round_reads
            .as_ref()
            .and_then(|reads| reads.first_starts.get(&ready.instance_id))
        {
            *first
        } else {
            self.db.first_start(&ready.instance_id).await?
        };
        let Some(first) = first else {
            return Ok(None);
        };
        let max_wait_ms = *max_wait_ms;
        let max_wait = max_wait_ms
            .unwrap_or_else(|| u64::try_from(self.sensor_max_wait.as_millis()).unwrap_or(u64::MAX));
        let gone = now.duration_since(first).as_millis().max(0);
        Ok(Some((
            max_wait.saturating_sub(u64::try_from(gone).unwrap_or(u64::MAX)),
            first,
        )))
    }

    /// Ends a wait step whose time ran out while it waited to run again: it would only time out,
    /// and no worker has to be free for that, or its function called past its time. Returns
    /// whether it did.
    async fn timed_out_waiting(
        &mut self,
        in_round: &InRound,
        ready: &ReadyInstance,
        task: &schedr_model::Task,
        now: Timestamp,
    ) -> Result<bool, DispatchError> {
        if self
            .time_left(ready, task, now)
            .await?
            .map(|(left, _)| left)
            != Some(0)
        {
            return Ok(false);
        }
        self.time_out(in_round, ready, now).await?;
        Ok(true)
    }

    /// Ends a wait step `TimedOut` by the master, no worker hearing of it.
    async fn time_out(
        &mut self,
        in_round: &InRound,
        ready: &ReadyInstance,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        let Some((attempt_id, _)) = self.db.assign_attempt(&ready.instance_id, "", now).await?
        else {
            return Ok(());
        };
        if let Some(attempt) = self.db.attempt(&attempt_id).await? {
            let end = AttemptEnd::by_master(AttemptStatus::Success);
            let result = AttemptResult {
                output: Some(serde_json::json!({})),
                outcome: Some(TIMED_OUT_OUTCOME.to_owned()),
                ..by_master(AttemptStatus::Success)
            };
            self.record(in_round, &attempt, &end, &result, now).await?;
        }
        Ok(())
    }

    /// The message of an attempt just assigned, if it is within what a worker takes; over, the
    /// attempt ends and it never leaves (Codex's review of M4.11d2: a wait step's handed run
    /// rides in it).
    async fn if_it_fits(
        &mut self,
        in_round: &InRound,
        ready: &ReadyInstance,
        attempt_id: &str,
        (assign, in_batch): (pb::AssignTask, bool),
        now: Timestamp,
    ) -> Result<Option<pb::MasterMessage>, DispatchError> {
        let mut message = pb::MasterMessage {
            message: Some(pb::master_message::Message::AssignTask(assign)),
            clock: None,
        };
        // Inputs under the inline limit can still take the whole message over what a worker
        // takes, with the task, its params and connections (B157): then they go separately.
        if too_big_to_send(&message, self.max_message_size).is_some()
            && let Some(pb::master_message::Message::AssignTask(assign)) = &mut message.message
            && !assign.inputs_external
        {
            assign.inputs_json = Vec::new();
            assign.inputs_external = true;
        }
        let Some(why) = too_big_to_send(&message, self.max_message_size) else {
            return Ok(Some(message));
        };
        if in_batch {
            // Ending it may end its task or run, and so what the batch picked after it.
            return Err(DispatchError::Redo);
        }
        self.handing.remove(&ready.instance_id);
        let end = failed_by_master(INPUTS_TOO_LARGE, "InputsTooLarge", &why);
        self.end_ready(in_round, ready, attempt_id, end, now)
            .await?;
        Ok(None)
    }

    /// Takes the slot its kind of task runs on.
    fn take_slot(
        &mut self,
        task: &schedr_model::Task,
        (worker, attempt): (&str, &str),
        now: Timestamp,
    ) {
        match task.kind {
            schedr_model::TaskKind::Sensor { mode, .. } => {
                let poke = mode == schedr_model::SensorMode::Poke;
                self.workers.reserve_wait_step(worker, attempt, poke, now);
            }
            _ => self.workers.reserve(worker, attempt, now),
        }
    }

    /// A wait step's `max_wait` runs from its instance's first start, over retries and moves
    /// (decision 321): what it gets is what is left.
    async fn keep_deadline(
        &self,
        ready: &ReadyInstance,
        task: &schedr_model::Task,
        message: &mut pb::AssignTask,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        let handed = self.handing.get(&ready.instance_id);
        let (left, first) = self.time_left(ready, task, now).await?.unzip();
        if left.is_none() && handed.is_none() {
            return Ok(());
        }
        let mut task = task.clone();
        // A task's `parcels=` (decision 549): what its reader took, to its parameter; a
        // script's on its assignment, read by `schedr-ctx parcels list`.
        if let (Some(parcels), Some(value)) = (&task.parcels, handed) {
            match &mut task.kind {
                schedr_model::TaskKind::Python { arguments, .. } => {
                    arguments.insert(
                        parcels.param.clone(),
                        schedr_model::value::Value::Literal(value.clone()),
                    );
                }
                schedr_model::TaskKind::Script { .. } => {
                    message.parcels_json = serde_json::to_vec(value).unwrap_or_default();
                }
                _ => {}
            }
        }
        if let schedr_model::TaskKind::Sensor {
            max_wait_ms,
            wait_for,
            arguments,
            ..
        } = &mut task.kind
        {
            if left.is_some() {
                *max_wait_ms = left;
            }
            // Tried again: `delay` (a plain `@sensor`) counts from its first try's start.
            if wait_for.is_none() {
                message.first_started = first.map(proto_time);
            }
            if handed.is_some() {
                let least = u64::try_from(self.handed_call_min.as_millis()).unwrap_or(u64::MAX);
                *max_wait_ms = Some(max_wait_ms.unwrap_or(least).max(least));
            }
            // The run it waited for, as its function's first argument (decision 353).
            if let (Some(wait_for), Some(run)) = (wait_for, handed) {
                arguments.insert(
                    wait_for.param.clone(),
                    schedr_model::value::Value::Literal(run.clone()),
                );
            }
        }
        message.task_json = serde_json::to_vec(&as_sent(&task)).unwrap_or_default();
        Ok(())
    }

    /// Ends an attempt just assigned, without its worker having heard of it.
    async fn end_ready(
        &mut self,
        in_round: &InRound,
        ready: &ReadyInstance,
        attempt_id: &str,
        end: AttemptEnd,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        let instance = (&ready.task_id, ready.map_index);
        self.end(in_round, attempt_id, &ready.run_id, instance, end, now)
            .await?;
        Ok(())
    }

    /// Why a wait step about to start can't, if it is switched off; on new code it is on again,
    /// with one chance (decision 338).
    async fn switched_off(&self, ready: &ReadyInstance) -> Result<Option<String>, DispatchError> {
        let (dag, task) = (ready.dag.id.as_str(), ready.task_id.as_str());
        if !self.is_switched_off(&ready.dag, task).await? {
            return Ok(None);
        }
        Ok(Some(format!(
            "this wait step is switched off: it got its host killed too many times in a row, \
             holding up the wait steps it shares a process with. New code switches it on, or \
             `schedr sensors switch-on {dag} {task}`"
        )))
    }

    /// Whether a wait step or trigger is switched off now; on new code it is on again, with one
    /// chance (decision 338).
    pub(crate) async fn is_switched_off(
        &self,
        dag: &schedr_model::Dag,
        task: &str,
    ) -> Result<bool, DispatchError> {
        let strikes = match &self.round_reads {
            Some(reads) => reads
                .switched_off
                .get(&(dag.id.to_string(), task.to_owned()))
                .cloned(),
            None => self.db.wait_step_strikes(dag.id.as_str(), task).await?,
        };
        let Some(strikes) = strikes else {
            return Ok(false);
        };
        if strikes.off_at.is_none() {
            return Ok(false);
        }
        if self.code_is_gone(dag, strikes.off_code.as_deref().unwrap_or_default()) {
            self.db.wait_step_on_new_code(dag.id.as_str(), task).await?;
            return Ok(false);
        }
        Ok(true)
    }

    /// Whether a DAG's code has moved on from `code`: workers run other code now, and none is
    /// let run it. What isn't known yet (after a restart) hasn't moved on.
    pub(crate) fn code_is_gone(&self, dag: &schedr_model::Dag, code: &str) -> bool {
        self.current_code
            .get(dag.location.root.as_str())
            .is_some_and(|(accepted, _)| !accepted.is_empty() && !accepted.contains(code))
    }

    /// The strikes of wait steps that succeeded cleared, as [`Self::count_strike`] does each:
    /// their DAGs read in one query, a statement for each DAG. A run that can't be read is
    /// left as `count_strike` leaves it.
    async fn clear_wait_steps(&self, succeeded: &[&StoredAttempt]) -> Result<(), DispatchError> {
        if succeeded.is_empty() {
            return Ok(());
        }
        let runs: BTreeSet<&str> = succeeded.iter().map(|a| a.run_id.as_str()).collect();
        let runs: Vec<&str> = runs.into_iter().collect();
        let dags = self.db.run_dag_ids(&runs).await.unwrap_or_default();
        let mut by_dag: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        for attempt in succeeded {
            if let Some(dag_id) = dags.get(&attempt.run_id) {
                by_dag
                    .entry(dag_id)
                    .or_default()
                    .insert(attempt.task_id.as_str());
            }
        }
        for (dag_id, tasks) in by_dag {
            let tasks: Vec<&str> = tasks.into_iter().collect();
            self.db.clear_wait_steps(dag_id, &tasks).await?;
        }
        Ok(())
    }

    /// Counts how a wait step's attempt ended, the first time it is told (decision 338).
    async fn count_strike(
        &self,
        attempt: &StoredAttempt,
        finished: &pb::Finished,
        status: AttemptStatus,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        if !finished.wait_step
            || attempt.status.is_some()
            || !(finished.struck || status == AttemptStatus::Success)
        {
            return Ok(());
        }
        let Some(dag) = self.db.run_dag(&attempt.run_id).await.ok().flatten() else {
            return Ok(());
        };
        let (dag_id, task_id) = (dag.id.as_str(), attempt.task_id.as_str());
        if !finished.struck {
            self.db.clear_wait_step(dag_id, task_id).await?;
            return Ok(());
        }
        // The code it ran: an old attempt says nothing of what came since.
        let code = finished.code_hash.as_str();
        let limit = self.switch_off_after;
        if self
            .db
            .strike_wait_step((dag_id, task_id), limit, code, now)
            .await?
        {
            tracing::warn!(dag_id, task_id, "a wait step was switched off");
        }
        Ok(())
    }

    /// The cleanup of the handles the master never got, added to `attempt`'s (B169): the
    /// instance's cleanup result takes a failed or `ok` one, and a failure fails the run if it
    /// is still open; an ended `success` turns a yellow one (decision 309), logged as an error
    /// and counted.
    async fn rest_cleaned(
        &self,
        in_round: &InRound,
        attempt: &StoredAttempt,
        rest: &CleanupEnd,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        if rest.result == CleanupResult::NotNeeded {
            return Ok(());
        }
        self.db
            .set_cleanup_result(&attempt.instance_id, rest.result, now)
            .await?;
        if !rest.result.fails_the_run() {
            return Ok(());
        }
        if let Some(dag_id) = self
            .db
            .mark_late_failure(&attempt.run_id, LATE_CLEANUP_FAILED)
            .await?
        {
            tracing::error!(
                dag_id,
                run_id = %attempt.run_id,
                task_id = %attempt.task_id,
                attempt_id = %attempt.id,
                error_kind = rest.error_kind.as_deref().unwrap_or_default(),
                "a cleanup after the run's success failed: handles may be left behind; the run \
                 is a yellow success (late_cleanup_failed)"
            );
            self.metrics.run_late_failed(&dag_id, LATE_CLEANUP_FAILED);
            let error = rest
                .error_summary
                .as_deref()
                .map(schedr_db::notifications::readable);
            self.execution
                .late_cleanup_failed(
                    in_round,
                    &attempt.run_id,
                    attempt.task_id.as_str(),
                    error,
                    now,
                )
                .await?;
        }
        Ok(())
    }

    /// Takes back assignments the worker's echo shows it never started (B240): a message from
    /// it named the assignment's number as handled, with no `Started` (or `Finished`) before.
    /// They end `assignment_expired` and their tasks run again without using a retry; a moved
    /// cleanup never started goes on waiting for another worker. One not known unstarted
    /// stays: its worker hasn't handled it yet (it does, in order), or its lease runs out
    /// ([`Self::worker_lost`] decides), or it registers again (its journal decides,
    /// [`Self::unreported_unstarted`]). Returns how many attempts ended.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn expire(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> Result<usize, DispatchError> {
        // Adopted attempts whose start wasn't recorded are kept while a worker holds them.
        let workers = &self.workers;
        self.adopted_unrecorded
            .retain(|attempt| workers.all().any(|w| w.attempts.contains(attempt)));
        // Nor those of a worker that may come back (F14): nothing of its stream is known.
        let coming_back = self.may_come_back();
        let unstarted = self
            .db
            .unstarted_attempts(Timestamp::MAX, &coming_back, u32::MAX)
            .await?;
        let cleanups = self
            .db
            .unstarted_cleanups(Timestamp::MAX, &coming_back, u32::MAX)
            .await?;
        let mut expired = Vec::new();
        let mut taken_back = Vec::new();
        for (attempt, cleanup) in unstarted
            .into_iter()
            .map(|a| (a, false))
            .chain(cleanups.into_iter().map(|a| (a, true)))
        {
            if self.adopted_unrecorded.contains(&attempt.id)
                || !self.never_started(&attempt.worker_id, &attempt)
            {
                continue;
            }
            if cleanup {
                taken_back.push(attempt);
            } else if expired.len() < self.rounds.expiries {
                expired.push(attempt);
            }
        }
        for attempt in &taken_back {
            self.take_back_cleanup(attempt, "its worker didn't start it in time", now)
                .await?;
        }
        for attempt in &expired {
            let end = AttemptEnd::by_master(AttemptStatus::AssignmentExpired);
            let result = by_master(AttemptStatus::AssignmentExpired);
            // Whole or not at all, memory with it (B49): ending the attempt and moving its
            // task are separate writes, and the slot is freed in memory before them.
            self.whole(async |dispatcher| {
                dispatcher
                    .record(in_round, attempt, &end, &result, now)
                    .await
            })
            .await?;
        }
        Ok(expired.len())
    }

    /// A worker's agent restarted (a new incarnation), before its stream replaces the old
    /// one's: the attempts the old process may run and the new one doesn't report are marked,
    /// and end `lost` with a `WorkerRestarted` error summary once the old incarnation's lease
    /// is over in master time (decision 443, B230: the old process may still run them
    /// meanwhile; see [`Self::end_replaced`]), each using a retry, as for a lost worker (the
    /// crash may have been the task's own; see archive/PROJECT.md, Worker lifecycle). Those
    /// are the started ones, and the unstarted ones the old stream's echo doesn't show it
    /// never started (B240: its `Started` may have been lost with its stream). Those it shows
    /// never started are taken back now, without using a retry; a moved cleanup among them
    /// waits for another worker. Returns how many were marked.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn incarnation_replaced(
        &mut self,
        worker_id: &str,
        reported: &BTreeSet<&str>,
        now: Timestamp,
    ) -> Result<usize, DispatchError> {
        let mut left = Vec::new();
        let mut never = Vec::new();
        for attempt in self.db.open_attempts(Some(worker_id)).await? {
            if reported.contains(attempt.hold().to_string().as_str()) {
                continue;
            }
            // Not started here: the task never heard starting, or a moved cleanup assigned
            // here and not started (the task's own start was elsewhere).
            if (!attempt.started || attempt.moving) && self.never_started(worker_id, &attempt) {
                never.push(attempt);
            } else {
                left.push(attempt.id);
            }
        }
        self.db.mark_replaced(&left, now).await?;
        let since = (self.steady)(now);
        for attempt_id in &left {
            self.replaced_since
                .entry(attempt_id.clone())
                .or_insert(since);
        }
        self.take_backs
            .extend(never.into_iter().map(|a| (worker_id.to_owned(), a.id)));
        Ok(left.len())
    }

    /// What registrations found never started (`take_backs`), taken back: each that is still
    /// open, still its worker's and still not started (or a moved cleanup's), read afresh.
    /// One the database fails on stays for the next round.
    async fn take_back_found(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        while let Some((worker_id, attempt_id)) = self.take_backs.first().cloned() {
            let attempt = self.db.attempt(&attempt_id).await?;
            if let Some(attempt) = attempt.filter(|a| {
                a.status.is_none() && a.worker_id == worker_id && (!a.started || a.moving)
            }) {
                self.take_back_unstarted(in_round, &attempt, now).await?;
            }
            self.take_backs.remove(0);
        }
        Ok(())
    }

    /// Whether a registration left attempts for the round to take back.
    #[must_use]
    pub fn takes_back(&self) -> bool {
        !self.take_backs.is_empty()
    }

    /// Takes back `attempt`, which its worker never started (B240): a moved cleanup waits for
    /// another worker; a task's attempt ends `assignment_expired`, its task queued again
    /// without using a retry (B17).
    async fn take_back_unstarted(
        &mut self,
        in_round: &InRound,
        attempt: &StoredAttempt,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        if attempt.moving {
            return self
                .take_back_cleanup(attempt, "its worker didn't start it in time", now)
                .await;
        }
        let status = AttemptStatus::AssignmentExpired;
        let end = AttemptEnd {
            error_summary: Some(not_started_summary(&attempt.worker_id)),
            ..AttemptEnd::by_master(status)
        };
        // Whole or not at all, memory with it (B49).
        self.whole(async |dispatcher| {
            dispatcher
                .record(in_round, attempt, &end, &by_master(status), now)
                .await
        })
        .await
    }

    /// The same process registered again (a stream broken, the worker running on): its
    /// journal holds every assignment it accepted, so one not started and not in it never
    /// started there, and is taken back by the next round (B240, decision 505; what its old
    /// stream still carries, it drops). Not one held for a replaced incarnation (decision 443):
    /// this process's journal can't know what only the old one accepted, which may run it; it
    /// ends `lost` once the old lease is over (B260). Returns how many.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn unreported_unstarted(
        &mut self,
        worker_id: &str,
        reported: &BTreeSet<&str>,
    ) -> Result<usize, DispatchError> {
        let unstarted: Vec<StoredAttempt> = self
            .db
            .open_attempts(Some(worker_id))
            .await?
            .into_iter()
            // Its current hold reported: a worker's earlier hold is another ID (decision 535).
            .filter(|a| {
                (!a.started || a.moving) && !reported.contains(a.hold().to_string().as_str())
            })
            .collect();
        // Read from the database: after a master's restart the hold isn't in memory yet.
        let held: BTreeSet<String> = if unstarted.is_empty() {
            BTreeSet::new()
        } else {
            self.db.replaced_attempts().await?.into_iter().collect()
        };
        let unstarted: Vec<StoredAttempt> = unstarted
            .into_iter()
            .filter(|a| !held.contains(&a.id))
            .collect();
        let found = unstarted.len();
        self.take_backs
            .extend(unstarted.into_iter().map(|a| (worker_id.to_owned(), a.id)));
        Ok(found)
    }

    /// The attempts `worker_id`'s journal reports at its registration: alive there, none of
    /// its own is held for a replaced incarnation any more (Grok's review of decision 443: one
    /// told to continue was still ended when the hold ran out). Another worker's, which its
    /// journal can't keep, stays held.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn reported(
        &mut self,
        worker_id: &str,
        attempt_ids: &[String],
    ) -> Result<(), DispatchError> {
        if attempt_ids.is_empty() {
            return Ok(());
        }
        let own: Vec<String> = self
            .db
            .open_attempts(Some(worker_id))
            .await?
            .into_iter()
            // Its current hold reported (decision 535).
            .filter(|attempt| attempt_ids.contains(&attempt.hold().to_string()))
            .map(|attempt| attempt.id)
            .collect();
        // After a restart the hold isn't in memory yet: cleared in the database all the same.
        self.db.clear_replaced(&own).await?;
        for id in &own {
            self.replaced_since.remove(id);
        }
        Ok(())
    }

    /// Ends `lost` the attempts a replaced incarnation left behind whose lease is over in master
    /// time (decision 443), each whole or not at all; a kept result the database refuses is
    /// dropped, as for a lost worker. Returns how many ended.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn end_replaced(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> Result<usize, DispatchError> {
        let left = self.db.replaced_attempts().await?;
        let steady = (self.steady)(now);
        self.replaced_since.retain(|id, _| left.contains(id));
        let mut ended = 0;
        for attempt_id in left {
            let since = *self
                .replaced_since
                .entry(attempt_id.clone())
                .or_insert(steady);
            if !self.no_hold && steady.duration_since(since) < self.lease {
                continue;
            }
            let Some(attempt) = self.db.attempt(&attempt_id).await? else {
                continue;
            };
            // A moved cleanup never heard starting there: the old process has stopped, so it
            // waits for another worker again, no move used (Grok's review of decision 443: ended
            // `lost` with no move left, it never ran).
            if attempt.moving {
                self.db
                    .clear_replaced(std::slice::from_ref(&attempt.id))
                    .await?;
                self.take_back_cleanup(&attempt, "its worker restarted before starting it", now)
                    .await?;
                self.replaced_since.remove(&attempt_id);
                ended += 1;
                continue;
            }
            let summary = restarted_summary(&attempt.worker_id);
            // `end_lost` clears the mark with it: a cleanup moved stays open, and mustn't be
            // moved again a lease later (Grok's review).
            let done = self
                .whole(async |dispatcher| {
                    dispatcher
                        .end_lost(in_round, &attempt, summary.clone(), KeptResults::Used, now)
                        .await
                })
                .await;
            match done {
                Err(error) if error.is_data_fault() => {
                    tracing::error!(attempt_id, %error, "a kept result the database refuses");
                    self.whole(async |dispatcher| {
                        dispatcher
                            .end_lost(
                                in_round,
                                &attempt,
                                summary.clone(),
                                KeptResults::Refused,
                                now,
                            )
                            .await
                    })
                    .await?;
                }
                done => done?,
            }
            self.replaced_since.remove(&attempt_id);
            ended += 1;
        }
        self.metrics
            .replaced_held
            .set(i64::try_from(self.replaced_since.len()).unwrap_or(i64::MAX));
        Ok(ended)
    }

    /// A worker is lost or gone: its started attempts end `lost` with a `WorkerLost` error
    /// summary (each uses a retry), the ones it never started `assignment_expired` with a
    /// `WorkerLeft` one (queued again, no retry), and it is forgotten.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn worker_lost(
        &mut self,
        in_round: &InRound,
        worker_id: &str,
        results: KeptResults,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        // Whole or not at all, memory with it (B49): the worker is forgotten in memory first.
        self.whole(async |dispatcher| {
            dispatcher
                .forget_worker(in_round, worker_id, results, now)
                .await
        })
        .await
    }

    async fn forget_worker(
        &mut self,
        in_round: &InRound,
        worker_id: &str,
        results: KeptResults,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        self.workers.remove(worker_id);
        self.away.remove(worker_id);
        // Its refusals go with it (agy's review of M5.2i13: kept, they were scanned each round
        // and named in reasons for good; back, it registers anew and all are forgotten anyway).
        self.forget_refusals_of(worker_id);
        for attempt in self.db.open_attempts(Some(worker_id)).await? {
            if attempt.started && !attempt.moving {
                self.end_lost(in_round, &attempt, lost_summary(worker_id), results, now)
                    .await?;
                continue;
            }
            // Not heard starting: if the worker said it had handled the assignment and no start
            // came before, it never started there (B240). Otherwise it may run there, its
            // `Started` held up on the way (a one-way cut): as a started one, `lost` using a
            // retry, its cleanup moving if it may (B234), the worker running on with an
            // ordinary task (decision 252).
            if !self.never_started(worker_id, &attempt) {
                self.end_lost(
                    in_round,
                    &attempt,
                    maybe_started_summary(worker_id),
                    results,
                    now,
                )
                .await?;
                continue;
            }
            // A moved cleanup never started there waits for another worker.
            if attempt.moving {
                self.take_back_cleanup(&attempt, "its worker was lost before starting it", now)
                    .await?;
                continue;
            }
            // Taken back like an expired assignment, queued again without using a retry (B17).
            self.note(crate::timeline::of_task(
                (&attempt.run_id, &attempt.task_id, attempt.map_index),
                Level::Warning,
                format!("{worker_id} was lost before starting it: given out again, no try used"),
                now,
            ));
            let status = AttemptStatus::AssignmentExpired;
            let end = AttemptEnd {
                error_summary: Some(not_started_summary(worker_id)),
                ..AttemptEnd::by_master(status)
            };
            self.record(in_round, &attempt, &end, &by_master(status), now)
                .await?;
        }
        Ok(())
    }

    /// Ends a started attempt whose worker can't report it any more: with the task's result if
    /// its process's end was reported (decision 229: it isn't run again), else `lost`, with
    /// `summary`. Its cleanup, if the task has one, didn't run (decision 220).
    async fn end_lost(
        &mut self,
        in_round: &InRound,
        attempt: &StoredAttempt,
        summary: String,
        results: KeptResults,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        // Ended or moved here, a replaced incarnation's hold on it is over, whichever path
        // took it (Grok's review of decision 443: a lost worker's moved cleanup moved again).
        self.db
            .clear_replaced(std::slice::from_ref(&attempt.id))
            .await?;
        self.replaced_since.remove(&attempt.id);
        // Its message, not the summary's JSON (agy's review of M5.3k).
        let why = ErrorSummary::message_of(&summary);
        self.note(crate::timeline::of_task(
            (&attempt.run_id, &attempt.task_id, attempt.map_index),
            Level::Error,
            format!("its worker was lost (try {}): {why}", attempt.try_number),
            now,
        ));
        if results == KeptResults::Refused && attempt.result_kept {
            return self.end_refused(in_round, attempt, now).await;
        }
        let task_cleanup = self.task_cleanup(attempt).await?;
        let kept = self.kept_result(attempt).await?;
        if let Some(wanted) = &task_cleanup
            && wanted.anywhere
            && attempt.cleanup_moves <= wanted.retries
        {
            // Lost during its cleanup (the task's end reported, or a cleanup moved already):
            // only cleanup tries can be left there, cancelled by default at their barrier.
            let task_ended = kept.is_some() || attempt.moving;
            return self
                .move_cleanup(in_round, attempt, (&summary, task_ended), now)
                .await;
        }
        let cleanup = task_cleanup
            .as_ref()
            .map(|wanted| cleanup_not_run(&attempt.worker_id, wanted));
        let (end, result) = if let Some((finished, status)) = kept {
            ended(&finished, status, summary_of(&finished), cleanup)
        } else {
            let result = AttemptResult {
                cleanup: cleanup.as_ref().map(|c| c.result),
                ..by_master(AttemptStatus::Lost)
            };
            let end = AttemptEnd {
                error_summary: Some(summary),
                cleanup,
                ..AttemptEnd::by_master(AttemptStatus::Lost)
            };
            (end, result)
        };
        self.record(in_round, attempt, &end, &result, now).await
    }

    /// Ends an attempt whose kept result the database refuses, as a refused `Finished` is
    /// (B106): failed, not retried, the same data would be refused again.
    async fn end_refused(
        &mut self,
        in_round: &InRound,
        attempt: &StoredAttempt,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        let wanted = self.task_cleanup(attempt).await?.unwrap_or_else(no_cleanup);
        let cleanup = cleanup_not_run(&attempt.worker_id, &wanted);
        let kind = RESULT_NOT_STORED.to_owned();
        let result = AttemptResult {
            error_kind: Some(kind.clone()),
            cleanup: Some(cleanup.result),
            ..by_master(AttemptStatus::Failed)
        };
        let end = AttemptEnd {
            error_kind: Some(kind),
            error_summary: Some(ErrorSummary::json(
                "ResultNotStored",
                "the task's result couldn't be stored, and its worker is gone",
            )),
            cleanup: Some(cleanup),
            ..AttemptEnd::by_master(AttemptStatus::Failed)
        };
        self.record(in_round, attempt, &end, &result, now).await
    }

    /// The cleanup of the attempt's task.
    async fn task_cleanup(
        &self,
        attempt: &StoredAttempt,
    ) -> Result<Option<TaskCleanup>, DispatchError> {
        let run = self.db.run_tasks(&attempt.run_id).await?;
        Ok(run.and_then(|run| run.dag.task(&attempt.task_id)?.cleanup.clone()))
    }

    /// The task's result kept for an attempt, and its status.
    async fn kept_result(
        &self,
        attempt: &StoredAttempt,
    ) -> Result<Option<(pb::Finished, AttemptStatus)>, DispatchError> {
        Ok(self
            .db
            .task_result(&attempt.id)
            .await?
            .and_then(|bytes| pb::Finished::decode(bytes.as_slice()).ok())
            .and_then(|finished| {
                let status = attempt_status_from_proto(finished.status).ok()?;
                Some((finished, status))
            }))
    }

    /// Moves an attempt's cleanup off a lost worker (`cleanup_anywhere`, decision 243): the
    /// attempt stays open, its instance `cleaning_up`, the task `lost` unless it reported its
    /// end, and a later round gives it to another worker.
    async fn move_cleanup(
        &mut self,
        in_round: &InRound,
        attempt: &StoredAttempt,
        (summary, task_ended): (&str, bool),
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        self.workers.release(&attempt.id);
        let lost = pb::Finished {
            attempt_id: attempt.id.clone(),
            status: pb::AttemptStatus::Lost.into(),
            error_summary_json: summary.as_bytes().to_vec(),
            ..pb::Finished::default()
        };
        // A worker only cut off is stopping the task meanwhile (decision 256): the cleanup
        // waits for it. Lost during the cleanup, no task is left there, and a try of the
        // cleanup runs only on the master's `go` within half a lease from before it asked, so
        // a lease after the worker was last heard none can start any more: it moves at once
        // (the user, 2026-11-30: cancelled by default). Kept in master time (B228); the
        // stored one is for people.
        let wait = if task_ended {
            SignedDuration::ZERO
        } else {
            self.cleanup_move_wait
        };
        let not_before = now.checked_add(wait).unwrap_or(Timestamp::MAX);
        let steady = (self.steady)(now)
            .checked_add(wait)
            .unwrap_or(Timestamp::MAX);
        self.move_not_before.insert(attempt.id.clone(), steady);
        self.db
            .move_cleanup(&attempt.id, &lost.encode_to_vec(), not_before)
            .await?;
        self.execution
            .cleaning_up(
                in_round,
                &attempt.run_id,
                &attempt.task_id,
                attempt.map_index,
                now,
            )
            .await?;
        Ok(())
    }

    /// A moved cleanup refused by the worker holding it.
    async fn moved_cleanup_refused(
        &mut self,
        attempt: &StoredAttempt,
        worker_id: &str,
        rejected: &pb::Rejected,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        // A moved cleanup goes on waiting. Given back from a slow queue (decision note 45):
        // into a free slot only, at once, as a task given back is (decision 509), and, as
        // for a task, not a refusal by this worker (agy's review: recorded, it kept the
        // worker off the task's next try). Any other refusal is recorded and sets it aside.
        let why = format!("{worker_id} gave it back: {}", rejected.detail);
        if rejected.reason == i32::from(pb::RejectReason::Withdrawn) {
            self.workers.release(&attempt.id);
            self.cleanup_back(attempt, &why, now).await?;
            self.withdrawn.insert(attempt.instance_id.clone());
        } else {
            self.rejections
                .entry(attempt.instance_id.clone())
                .or_default()
                .insert(worker_id.to_owned(), rejected.detail.clone());
            self.take_back_cleanup(attempt, &why, now).await?;
        }
        Ok(())
    }

    /// A moved cleanup's worker refused it or never started it: it waits again, and that
    /// worker's slot is free.
    async fn take_back_cleanup(
        &mut self,
        attempt: &StoredAttempt,
        why: &str,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        self.workers.release(&attempt.id);
        self.cleanup_back(attempt, why, now).await?;
        let until = now
            .checked_add(self.set_aside_for)
            .unwrap_or(Timestamp::MAX);
        self.set_aside.insert(attempt.instance_id.clone(), until);
        Ok(())
    }

    /// A moved cleanup back to waiting, written, then its timeline line saying why (agy's third
    /// review of M5.3k: given back or lost, its timeline said nothing).
    async fn cleanup_back(
        &mut self,
        attempt: &StoredAttempt,
        why: &str,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        self.db.unassign_cleanup(&attempt.id).await?;
        // Its task ended long since (it moved once already): due at once, whenever its worker
        // gives it back (agy's seventh review of M5.3j: it got the whole move wait again).
        self.move_not_before
            .insert(attempt.id.clone(), (self.steady)(now));
        let task = (attempt.run_id.as_str(), &attempt.task_id, attempt.map_index);
        let line = format!("its cleanup came back: {why}");
        self.note(crate::timeline::of_task(task, Level::Warning, line, now));
        Ok(())
    }

    /// Gives the moved cleanups waiting to workers, ahead of the tasks waiting and not held by
    /// limits (decision 246): their attempts are counted already.
    async fn assign_cleanups(
        &mut self,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        let mut reasons = Waits::default();
        // All that wait, each moving once its wait in master time is over (B228): after a
        // restart, a whole wait from when this master first sees it.
        let waiting = self.db.waiting_cleanups(Timestamp::MAX).await?;
        let steady = (self.steady)(now);
        let first_seen = steady
            .checked_add(self.cleanup_move_wait)
            .unwrap_or(Timestamp::MAX);
        self.move_not_before
            .retain(|id, _| waiting.iter().any(|(waiting, _)| waiting == id));
        for (attempt_id, ready) in waiting {
            let not_before = *self
                .move_not_before
                .entry(attempt_id.clone())
                .or_insert(first_seen);
            if steady < not_before || self.set_aside.contains_key(&ready.instance_id) {
                continue;
            }
            let Some(task) = ready.dag.task(&ready.task_id) else {
                continue;
            };
            // An extension task's cleanup is its plugin's: only a worker offering it can run it
            // (agy's review of M5.3d), none showing as no worker for the cleanup.
            // Ahead of waiting tasks (decision 246), a worker's queue too: placed before this
            // round's tasks, it takes a queue's room when no slot is free, and goes first in the
            // worker's queue (Grok, on scenario 17: behind the queues kept full, it waited).
            let needs = Needs {
                extension: extension_of(task),
                services: &task.settings.services,
                // Not once given back from a slow queue: a free slot then (decision note 45).
                may_queue: !self.withdrawn.contains(&ready.instance_id),
                ..self.needs(&ready.dag, &task.settings.queue, &ready.parse_version)
            };
            // A worker that refused it may take it yet: it does when no other can.
            let refused: BTreeSet<String> = self
                .rejections
                .get(&ready.instance_id)
                .map(|by| by.keys().cloned().collect())
                .unwrap_or_default();
            let Some(worker_id) = self
                .workers
                .pick(needs, &refused)
                .or_else(|| self.workers.pick(needs, &BTreeSet::new()))
                .map(str::to_owned)
            else {
                if ready.queued_reason.as_deref() != Some(NO_CLEANUP_WORKER) {
                    reasons.add(&ready, NO_CLEANUP_WORKER.to_owned(), now);
                }
                continue;
            };
            if !self.db.assign_cleanup(&attempt_id, &worker_id, now).await? {
                continue;
            }
            let message = self
                .cleanup_message(&ready, &worker_id, &attempt_id)
                .await?;
            self.workers.reserve(&worker_id, &attempt_id, now);
            self.withdrawn.remove(&ready.instance_id);
            self.note(crate::timeline::of_task(
                (&ready.run_id, &ready.task_id, ready.map_index),
                Level::Info,
                format!("its cleanup given to {worker_id}"),
                now,
            ));
            outgoing.push(Outgoing {
                worker_id,
                message: pb::MasterMessage {
                    message: Some(pb::master_message::Message::AssignTask(message)),
                    clock: None,
                },
                stream: None,
            });
        }
        if !reasons.is_empty() {
            self.store_waits(&reasons, now).await?;
        }
        Ok(())
    }

    /// The assignment of a moved cleanup: its task's, with its handles.
    async fn cleanup_message(
        &mut self,
        ready: &ReadyInstance,
        worker_id: &str,
        attempt_id: &str,
    ) -> Result<pb::AssignTask, DispatchError> {
        let task = ready.dag.task(&ready.task_id);
        let inputs = match task {
            Some(task) => {
                let inputs = mapping::inputs(
                    &self.db,
                    &ready.dag,
                    &ready.run_id,
                    (task, ready.map_index),
                    &mut self.resolved,
                )
                .await;
                match inputs {
                    Ok(inputs) => serde_json::to_vec(&inputs).unwrap_or_else(|_| b"{}".to_vec()),
                    Err(InputsError::Db(error)) => return Err(error.into()),
                    // It ran with them: what can't be read now fails on the worker, if at all.
                    Err(InputsError::NotArguments(_)) => b"{}".to_vec(),
                }
            }
            None => b"{}".to_vec(),
        };
        let outcomes =
            upstream_outcomes(&self.db, &ready.dag, &ready.run_id, &ready.task_id, None).await?;
        let params = self.params_json(ready).await?;
        let handles = self.db.cleanup_handles(attempt_id).await?;
        let mut message = self.assign_message(
            ready,
            worker_id,
            attempt_id,
            ready.try_number,
            (inputs, outcomes, params),
        );
        self.add_event(ready, &mut message).await?;
        // Under its hold's own ID, numbered when assigned (decision 535): the worker keeps it
        // apart from any earlier hold of the attempt, and only it counts.
        if let Some(attempt) = self.db.attempt(attempt_id).await? {
            message.attempt_id = attempt.hold().to_string();
        }
        message.cleanup_only = Some(pb::CleanupOnly {
            handle_json: handles.into_iter().map(String::into_bytes).collect(),
        });
        Ok(message)
    }

    /// Handles an attempt registered, kept for a cleanup on another worker (decision 242). Only
    /// from the worker it is assigned to (B46), while it is open, and up to what an attempt
    /// may hold (decision 228); a handle that doesn't read is left out.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn handles_added(
        &mut self,
        worker_id: &str,
        added: &pb::HandlesAdded,
    ) -> Result<(), DispatchError> {
        let hold = HoldId::parse(&added.attempt_id);
        let Some(attempt) = self.db.attempt(hold.attempt()).await? else {
            return Ok(());
        };
        // The task's run registers handles: only its current hold's (agy's fourth review of
        // B304: a dying earlier hold's came in under a moved cleanup's).
        if attempt.worker_id != worker_id || attempt.hold() != hold || attempt.status.is_some() {
            return Ok(());
        }
        let handles: Option<Vec<String>> = added
            .handle_json
            .iter()
            .map(|json| {
                serde_json::from_slice::<CleanupHandle>(json).ok()?;
                String::from_utf8(json.clone()).ok()
            })
            .collect();
        let Some(handles) = handles else {
            tracing::warn!(
                worker_id,
                attempt_id = attempt.id,
                "a handle that doesn't read"
            );
            return Ok(());
        };
        let limit = MAX_CTX_MESSAGE_SIZE as usize;
        let fitted = self
            .db
            .add_cleanup_handles(&attempt.id, added.first, &handles, limit)
            .await?;
        if !fitted {
            tracing::warn!(
                worker_id,
                attempt_id = attempt.id,
                "more handles than an attempt may hold"
            );
        }
        Ok(())
    }

    /// Runs `work` in one transaction; if it fails, the memory it changed is put back as it
    /// was, so memory and database stay in step (B49). Call it with no transaction open:
    /// joined into an outer one, memory isn't put back if the outer one rolls back.
    async fn whole<T>(
        &mut self,
        work: impl AsyncFnOnce(&mut Self) -> Result<T, DispatchError>,
    ) -> Result<T, DispatchError> {
        let (db, memory) = (self.db.clone(), self.memory());
        let done = Box::pin(db.atomically(work(self))).await;
        if let Err(error) = &done {
            self.undo(memory, error);
        }
        done
    }

    /// Cancels one task of a run (see [`Execution::cancel_task`]); a `CancelAttempt` for its
    /// attempt if it runs.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] for an unknown run or task, or a database failure.
    pub async fn cancel_task(
        &mut self,
        in_round: &InRound,
        run_id: &str,
        (task_id, map_index): (&TaskId, Option<i32>),
        now: Timestamp,
    ) -> Result<(TaskCancel, Vec<Outgoing>), DispatchError> {
        // -1 is the whole task, as the API lists it: every instance (execution agrees).
        let map_index = map_index.filter(|i| *i >= 0);
        let cancelled = self
            .execution
            .cancel_task(in_round, run_id, (task_id, map_index), now)
            .await?;
        if cancelled != TaskCancel::Stopping {
            return Ok((cancelled, Vec::new()));
        }
        let stopping = self
            .db
            .open_attempts(None)
            .await?
            .into_iter()
            .filter(|a| a.run_id == run_id && &a.task_id == task_id)
            .filter(|a| map_index.is_none_or(|i| a.map_index == i))
            .map(|a| cancel(&a.worker_id, &a.hold().to_string()))
            .collect();
        Ok((cancelled, stopping))
    }

    /// Queues an `unschedulable` task of an unfinished run again (see
    /// [`Execution::retry_task`]), forgetting which workers rejected it (`schedr tasks retry`).
    ///
    /// # Errors
    ///
    /// [`DispatchError`] for an unknown run or task, or a database failure.
    pub async fn retry_task(
        &mut self,
        in_round: &InRound,
        run_id: &str,
        (task_id, map_index): (&TaskId, Option<i32>),
        now: Timestamp,
    ) -> Result<TaskRetry, DispatchError> {
        let retried = self
            .execution
            .retry_task(in_round, run_id, (task_id, map_index), now)
            .await?;
        if let TaskRetry::Queued(instance_id) = &retried {
            self.rejections.remove(instance_id);
            self.code_missing.remove(instance_id);
            self.wants.remove(instance_id);
        }
        Ok(retried)
    }

    /// Cancels a run; returns a `CancelAttempt` for each of its running attempts.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] for an unknown run or a database failure.
    pub async fn cancel_run(
        &mut self,
        in_round: &InRound,
        run_id: &str,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, DispatchError> {
        let cancelled = self.execution.cancel_run(in_round, run_id, now).await?;
        let running: BTreeSet<(&TaskId, i32)> =
            cancelled.running.iter().map(|(t, i)| (t, *i)).collect();
        Ok(self
            .db
            .open_attempts(None)
            .await?
            .into_iter()
            .filter(|a| a.run_id == run_id && running.contains(&(&a.task_id, a.map_index)))
            .map(|a| cancel(&a.worker_id, &a.hold().to_string()))
            .collect())
    }

    async fn record(
        &mut self,
        in_round: &InRound,
        attempt: &StoredAttempt,
        end: &AttemptEnd,
        result: &AttemptResult,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        self.workers.release(&attempt.id);
        self.active.remove(&attempt.id);
        if self.db.end_attempt(&attempt.id, end, now).await? {
            self.witnesses.push((attempt.id.clone(), Witness::Ended));
            self.metrics.attempt_ended(&end.status);
            let recorded = self
                .execution
                .attempt_finished(
                    in_round,
                    &attempt.run_id,
                    &attempt.task_id,
                    attempt.map_index,
                    result,
                    now,
                )
                .await?;
            self.stop(&attempt.run_id, &recorded.stops).await?;
        }
        Ok(())
    }

    /// Queues `CancelAttempt`s for running instances whose mapped task's step failed (75a).
    async fn stop(&mut self, run_id: &str, stops: &[(TaskId, i32)]) -> Result<(), DispatchError> {
        if stops.is_empty() {
            return Ok(());
        }
        let stopping: BTreeSet<(&TaskId, i32)> = stops.iter().map(|(t, i)| (t, *i)).collect();
        let attempts = self.db.open_attempts(None).await?;
        self.stops.extend(
            attempts
                .iter()
                .filter(|a| {
                    a.run_id == run_id
                        && !a.worker_id.is_empty()
                        && stopping.contains(&(&a.task_id, a.map_index))
                })
                .map(|a| cancel(&a.worker_id, &a.hold().to_string())),
        );
        Ok(())
    }

    async fn end(
        &mut self,
        in_round: &InRound,
        attempt_id: &str,
        run_id: &str,
        (task_id, map_index): (&TaskId, i32),
        end: AttemptEnd,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        let result = AttemptResult {
            status: end.status,
            error_kind: end.error_kind.clone(),
            output: None,
            outcome: None,
            cleanup: None,
        };
        self.active.remove(attempt_id);
        if self.db.end_attempt(attempt_id, &end, now).await? {
            self.witnesses.push((attempt_id.to_owned(), Witness::Ended));
            self.metrics.attempt_ended(&end.status);
            let recorded = self
                .execution
                .attempt_finished(in_round, run_id, task_id, map_index, &result, now)
                .await?;
            self.stop(run_id, &recorded.stops).await?;
        }
        Ok(())
    }

    /// Records a worker-specific rejection, or that the worker didn't have the code, and
    /// decides: `unschedulable` once every eligible worker said one or the other, and (if any
    /// said the code is missing) the code has been missing for the code wait; otherwise
    /// queued again, after [`CODE_RETRY_DELAY`] when the code was missing.
    fn not_here(
        &mut self,
        attempt: &StoredAttempt,
        rejected: &pb::Rejected,
        Missing {
            code,
            extension,
            wants,
        }: Missing,
        eligible: Option<&[String]>,
        now: Timestamp,
    ) -> (TaskInstanceState, Option<Timestamp>, Option<String>) {
        let instance = &attempt.instance_id;
        let detail = (attempt.worker_id.clone(), rejected.detail.clone());
        if let Some(wants) = wants {
            self.wants.insert(instance.clone(), wants);
        }
        if code {
            let missing = self
                .code_missing
                .entry(instance.clone())
                .or_insert_with(|| CodeMissing {
                    since: (self.steady)(now),
                    by: BTreeMap::new(),
                    service: BTreeMap::new(),
                });
            if rejected.reason == i32::from(pb::RejectReason::ExtensionNotReady) {
                missing
                    .service
                    .insert(detail.0.clone(), (extension, rejected.service_readies));
                self.refusals_dirty = true;
            } else {
                missing.service.remove(&detail.0);
            }
            missing.by.insert(detail.0, detail.1);
        } else {
            // Its refusal for itself holds whatever comes back: no code or service refusal of
            // its own left to forget (agy's review: re-queued, the task would wait for good).
            if let Some(missing) = self.code_missing.get_mut(instance) {
                missing.by.remove(&detail.0);
                missing.service.remove(&detail.0);
                if missing.by.is_empty() {
                    self.code_missing.remove(instance);
                }
            }
            let by = self.rejections.entry(instance.clone()).or_default();
            by.insert(detail.0, detail.1);
        }
        let specific = self.rejections.get(instance);
        let missing = self.code_missing.get(instance);
        let said = |worker: &str| {
            specific.is_some_and(|r| r.contains_key(worker))
                || missing.is_some_and(|m| m.by.contains_key(worker))
        };
        // No eligible worker at all (none synced yet, say) isn't every one rejecting it.
        let everyone =
            eligible.is_none_or(|workers| !workers.is_empty() && workers.iter().all(|w| said(w)));
        // On the steady clock (B228): a wall clock stepping doesn't skip or stretch the wait.
        let waited = missing.map(|m| (self.steady)(now).duration_since(m.since));
        let code_due = waited.is_none_or(|waited| waited >= self.code_wait);
        if everyone && code_due {
            let mut reasons: Vec<String> = specific
                .into_iter()
                .flatten()
                .map(|(w, d)| format!("{w}: {d}"))
                .collect();
            reasons.extend(
                missing
                    .into_iter()
                    .flat_map(|m| &m.by)
                    .map(|(w, d)| format!("{w}: {d}")),
            );
            let service = rejected.reason == i32::from(pb::RejectReason::ExtensionNotReady);
            let reason = match (specific, waited) {
                (None, Some(waited)) if service => format!(
                    "the extension's service wasn't ready on any eligible worker after {} min ({})",
                    waited.as_mins(),
                    reasons.join("; ")
                ),
                (None, Some(waited)) => format!(
                    "the code is missing on every eligible worker after {} min ({})",
                    waited.as_mins(),
                    reasons.join("; ")
                ),
                _ => format!("every eligible worker rejected it ({})", reasons.join("; ")),
            };
            return (TaskInstanceState::Unschedulable, None, Some(reason));
        }
        if code {
            (
                TaskInstanceState::Queued,
                // Never none: a queued task without `ready_at` is never read as ready.
                Some(
                    now.checked_add(self.code_retry_delay)
                        .unwrap_or(Timestamp::MAX),
                ),
                Some(
                    if rejected.reason == i32::from(pb::RejectReason::ExtensionNotReady) {
                        format!("waiting for the extension's service: {}", rejected.detail)
                    } else {
                        format!("waiting for the code on the workers: {}", rejected.detail)
                    },
                ),
            )
        } else {
            (TaskInstanceState::Queued, Some(now), None)
        }
    }

    /// How the attempt's DAG changed since its run started, if it did: removed, moved to
    /// another file, or without the attempt's task.
    async fn changed_since(&self, attempt: &StoredAttempt) -> Result<Option<String>, DbError> {
        let Some(run) = self.db.run_tasks(&attempt.run_id).await? else {
            return Ok(None);
        };
        let ran = &run.dag;
        let place = |l: &schedr_model::DagLocation| format!("{}:{}", l.root, l.path);
        // This DAG alone (B136: every DAG was read, an unrelated one that doesn't read too).
        let stored = self.db.stored_dag(&ran.id).await?;
        let now = stored
            .as_ref()
            .filter(|d| !d.removed)
            .and_then(|d| d.current.as_ref());
        let task = &attempt.task_id;
        Ok(match now {
            None => Some(format!(
                "DAG `{}` was removed from `{}` after this run started",
                ran.id,
                place(&ran.location)
            )),
            Some(now) if now.dag.location != ran.location => Some(format!(
                "DAG `{}` moved from `{}` to `{}` after this run started",
                ran.id,
                place(&ran.location),
                place(&now.dag.location)
            )),
            Some(now) if now.dag.task(task).is_none() => Some(format!(
                "task `{task}` was removed from DAG `{}` (`{}`) after this run started",
                ran.id,
                place(&ran.location)
            )),
            Some(_) => None,
        })
    }

    /// What a task of `dag` in `queue`, of a parse by schedr `parse_version`, needs of a
    /// worker.
    fn needs<'a>(
        &'a self,
        dag: &'a schedr_model::Dag,
        queue: &'a str,
        parse_version: &str,
    ) -> Needs<'a> {
        let root = dag.location.root.as_str();
        let current = self.current_code.get(root);
        // The run's parse, and the current code's: the code that runs needs both.
        let version = parse_version
            .parse::<SchedrVersion>()
            .ok()
            .max(current.and_then(|(_, version)| *version));
        Needs {
            queue,
            code: current.map(|(hashes, _)| (root, hashes)),
            version,
            extension: None,
            services: &[],
            wait_step: false,
            may_queue: false,
        }
    }

    /// Why no worker could be picked for a task with `needs`: the kind of reason (a metric's
    /// label) and the reason shown with the task.
    fn why_waiting(&self, needs: Needs<'_>, excluded: &BTreeSet<String>) -> (&'static str, String) {
        let queue = needs.queue;
        let serving: Vec<_> = self.workers.serving(queue).collect();
        if serving.is_empty() {
            if self.workers.drained_serving(queue) {
                return (
                    "drained",
                    format!(
                        "the workers serving queue `{queue}` are drained (`schedr workers resume`)"
                    ),
                );
            }
            return (
                "no_worker",
                format!("no active worker serves queue `{queue}`"),
            );
        }
        // Those offering its extension first (agy's review of M5.3d): one behind on code or on
        // schedr waits as that, never as unoffered because another of the queue, offering
        // nothing, is current; and only they count as having rejected it.
        let serving: Vec<_> = serving
            .into_iter()
            .filter(|w| w.offers(needs.extension))
            .collect();
        if let Some((name, version)) = needs.extension
            && serving.is_empty()
        {
            if self.workers.drained_offering(queue, needs.extension) {
                return (
                    "drained",
                    format!(
                        "the workers of queue `{queue}` offering `{name}@{version}` are drained \
                         (`schedr workers resume`)"
                    ),
                );
            }
            return (
                UNOFFERED,
                format!("no worker of queue `{queue}` offers `{name}@{version}`"),
            );
        }
        // The same for the services its code calls (decision 536).
        let serving: Vec<_> = serving
            .into_iter()
            .filter(|w| w.offers_services(needs.services))
            .collect();
        if serving.is_empty() && !needs.services.is_empty() {
            let services = needs
                .services
                .iter()
                .map(|s| format!("`{}` at {}", s.name, s.versions.join(" or ")))
                .collect::<Vec<_>>()
                .join(", ");
            return (
                UNOFFERED,
                format!("no worker of queue `{queue}` offers the services it calls: {services}"),
            );
        }
        let recent: Vec<_> = serving
            .into_iter()
            .filter(|w| w.runs(needs.version))
            .collect();
        if recent.is_empty() {
            let version = needs.version.map(|v| v.to_string()).unwrap_or_default();
            return (
                "schedr_version",
                format!("no worker with schedr ≥ {version} serves queue `{queue}`"),
            );
        }
        let current: Vec<_> = recent
            .into_iter()
            .filter(|w| w.has_code(needs.code))
            .collect();
        if current.is_empty() {
            let root = needs.code.map(|(root, _)| root).unwrap_or_default();
            return (
                "newest_code",
                format!(
                    "waiting for workers serving queue `{queue}` to have the newest code of \
                     root `{root}`"
                ),
            );
        }
        if current.iter().all(|w| excluded.contains(&w.id)) {
            return (
                "rejected",
                format!("every active worker serving queue `{queue}` rejected it"),
            );
        }
        if needs.wait_step {
            return (
                "no_watcher_slot",
                format!("waiting for a free watcher slot on the workers serving queue `{queue}`"),
            );
        }
        (
            "no_slot",
            format!("waiting for a free slot on the workers serving queue `{queue}`"),
        )
    }

    /// The worker to run a DAG's trigger: as a wait step's, on a watcher slot, which it takes.
    /// Gives the assignment and the code it was picked for; `None` when no worker has a free one,
    /// or the root's current code isn't known yet (a parse on its way after a restart).
    pub fn place_trigger(
        &mut self,
        active: &schedr_db::runs::ActiveDag,
        instance: &str,
        (after, failures): (Option<String>, u32),
        now: Timestamp,
    ) -> Option<(Outgoing, String)> {
        let dag = &active.dag;
        let schedr_model::Trigger::Event { task, .. } = &dag.trigger else {
            return None;
        };
        // Not where it was refused while that stands: with no one else, it waits unplaced, no
        // failure of its own (agy's review of M5.3j). Read first: `needs` borrows the rest.
        let refused = self
            .trigger_refusals
            .get(dag.id.as_str())
            .cloned()
            .unwrap_or_default();
        let needs = Needs {
            wait_step: true,
            // A trigger's function calls services too (decision 536).
            services: &task.settings.services,
            ..self.needs(dag, &task.settings.queue, "")
        };
        let root = &dag.location.root;
        self.current_code.get(root)?;
        // Not forgotten when picked (agy's fifth review of M5.3j: two refusers forgetting each
        // other took turns, a third never tried): kept until it has run on a worker
        // ([`Self::trigger_ran`]), or every worker that could take it has refused it, when the
        // round of them starts again.
        let worker_id = if let Some(worker_id) = self.workers.pick(needs, &refused) {
            worker_id.to_owned()
        } else {
            let worker_id = self.workers.pick(needs, &BTreeSet::new())?.to_owned();
            self.trigger_refusals.remove(dag.id.as_str());
            worker_id
        };
        let code = self.workers.get(&worker_id)?.roots.get(root)?.clone();
        let message = pb::AssignTrigger {
            instance_id: instance.to_owned(),
            dag_id: dag.id.to_string(),
            task_json: serde_json::to_vec(&as_sent(task)).unwrap_or_default(),
            dag_file: Some(pb::DagFileRef {
                root: root.clone(),
                path: dag.location.path.clone(),
            }),
            expected_code_hash: code.clone(),
            after,
            failures,
            cancel_grace_ms: u64::try_from(self.trigger_cancel_grace.as_millis())
                .unwrap_or(u64::MAX),
            connections_json: match self.registry(root) {
                Some(registry) if !task.connections.is_empty() => {
                    serde_json::to_vec(&registry.only(&task.connections)).unwrap_or_default()
                }
                _ => Vec::new(),
            },
        };
        self.workers.reserve_trigger(&worker_id, instance, now);
        let outgoing = Outgoing {
            worker_id,
            message: pb::MasterMessage {
                message: Some(pb::master_message::Message::AssignTrigger(message)),
                clock: None,
            },
            stream: None,
        };
        Some((outgoing, code))
    }

    /// A worker: what the trigger pass asks of the one running a trigger.
    #[must_use]
    pub fn worker(&self, id: &str) -> Option<&crate::workers::Worker> {
        self.workers.get(id)
    }

    /// The workers tried last for DAG `dag_id`'s trigger (tests).
    #[cfg(test)]
    pub(crate) fn trigger_refusers(&self, dag_id: &str) -> Option<&BTreeSet<String>> {
        self.trigger_refusals.get(dag_id)
    }

    /// DAG `dag_id`'s trigger ran on a worker (it stopped there for another reason than a
    /// refusal): the workers that refused it before are tried as any other again.
    pub fn trigger_ran(&mut self, dag_id: &str) {
        self.trigger_refusals.remove(dag_id);
    }

    /// A worker wouldn't run DAG `dag_id`'s trigger: tried last when it is placed again
    /// (agy's reviews of M5.3j, the user's A); its wait is in the database.
    pub fn trigger_not_placed(&mut self, dag_id: &str, worker_id: &str) {
        self.trigger_refusals
            .entry(dag_id.to_owned())
            .or_default()
            .insert(worker_id.to_owned());
    }

    /// A trigger keeps its watcher slot on the worker that came back with it.
    pub fn trigger_kept(&mut self, worker: &str, instance: &str, now: Timestamp) {
        self.workers.reserve_trigger(worker, instance, now);
    }

    /// Sets the triggers' watcher slots to what the database holds ([`Workers::set_triggers`]);
    /// a slot freed wakes the trigger loop (another trigger may start there).
    pub fn set_triggers(&mut self, held: &BTreeMap<String, BTreeSet<String>>) {
        if self.workers.set_triggers(held) {
            self.trigger_wake.notify_one();
        }
    }

    /// A trigger gave up its watcher slot: the trigger loop looks (another may start there).
    pub fn trigger_released(&mut self, instance: &str) {
        self.workers.release(instance);
        self.trigger_wake.notify_one();
    }

    /// What the trigger loop waits on besides writes: told when a trigger's state changes in
    /// memory only.
    #[must_use]
    pub fn trigger_wake(&self) -> std::sync::Arc<tokio::sync::Notify> {
        self.trigger_wake.clone()
    }

    /// The trigger loop's next release moment, shared with the round's tick.
    #[must_use]
    pub fn trigger_release_at(&self) -> TriggerReleaseAt {
        self.trigger_release_at.clone()
    }

    /// Stores the next moment the release rule may let a trigger run go (`None`: none held).
    pub fn set_trigger_release_at(&self, at: Option<tokio::time::Instant>) {
        self.trigger_release_at.set(at);
    }

    /// What a run started by an event gets of it: nothing for any other run.
    async fn add_event(
        &self,
        ready: &ReadyInstance,
        message: &mut pb::AssignTask,
    ) -> Result<(), DispatchError> {
        if !ready.dag.trigger.brings_event() {
            return Ok(());
        }
        if let (Some(run), Some(event)) =
            (&mut message.run, self.db.run_event(&ready.run_id).await?)
        {
            run.event_json = serde_json::to_vec(&event).unwrap_or_default();
        }
        Ok(())
    }

    fn assign_message(
        &self,
        ready: &ReadyInstance,
        worker_id: &str,
        attempt_id: &str,
        try_number: u32,
        (inputs, outcomes, params): (Vec<u8>, BTreeMap<String, String>, Vec<u8>),
    ) -> pb::AssignTask {
        let task = ready.dag.task(&ready.task_id);
        let external = inputs.len() > INLINE_INPUTS_LIMIT;
        pb::AssignTask {
            attempt_id: attempt_id.to_owned(),
            task_id: ready.task_id.to_string(),
            map_index: ready.map_index,
            try_number,
            run: Some(pb::RunInfo {
                params_json: params,
                run_id: ready.run_id.clone(),
                kind: run_kind_to_proto(ready.run_kind),
                planned_for: Some(proto_time(ready.planned_for)),
                since: Some(proto_time(ready.since)),
                dag_id: ready.dag.id.to_string(),
                event_json: Vec::new(),
            }),
            task_json: task
                .and_then(|t| serde_json::to_vec(&as_sent(t)).ok())
                .unwrap_or_default(),
            dag_file: Some(pb::DagFileRef {
                root: ready.dag.location.root.clone(),
                path: ready.dag.location.path.clone(),
            }),
            // No current code known yet (a parse on its way after a restart): no check.
            // The hash the worker was picked for (it reported it); none while the root's
            // current code isn't known yet (a parse on its way after a restart): no check.
            expected_code_hash: self
                .current_code
                .get(&ready.dag.location.root)
                .and_then(|_| {
                    self.workers
                        .get(worker_id)?
                        .roots
                        .get(&ready.dag.location.root)
                })
                .cloned()
                .unwrap_or_default(),
            inputs_json: if external { Vec::new() } else { inputs },
            inputs_external: external,
            cancel_grace_ms: u64::try_from(self.cancel_grace.as_millis()).unwrap_or(u64::MAX),
            // The task's own budget and cap (decisions 436, 438); the agent reads them from the
            // task too.
            memory_budget_bytes: task.and_then(|t| t.settings.memory_bytes).unwrap_or(0),
            setrlimit: task.is_some_and(|t| t.settings.hard_memory_limit),
            upstream_outcomes: outcomes.into_iter().collect(),
            // Only what the task declares (decision 179): the agent serves no other, and a
            // root's whole registry could outgrow the worker's 4 MiB message.
            connections_json: match (task, self.registry(&ready.dag.location.root)) {
                (Some(task), Some(registry)) if !task.connections.is_empty() => {
                    serde_json::to_vec(&registry.only(&task.connections)).unwrap_or_default()
                }
                _ => Vec::new(),
            },
            cleanup_only: None,
            resource_cleanup: ready.dag.resource_of_cleanup(&ready.task_id).is_some(),
            first_started: None,
            // Filled with what a script's reader took (`keep_deadline`).
            parcels_json: Vec::new(),
        }
    }
}

/// `task` as an assignment carries it: without what it maps over (B119: a literal list sent with
/// each instance, its square in all); the instance's element comes in its inputs (`$expand`).
/// A protocol timestamp as a time, if it is one.
#[must_use]
pub(crate) fn time_of(time: &prost_types::Timestamp) -> Option<Timestamp> {
    Timestamp::new(time.seconds, time.nanos).ok()
}

fn as_sent(task: &schedr_model::Task) -> schedr_model::Task {
    schedr_model::Task {
        id: task.id.clone(),
        kind: task.kind.clone(),
        settings: task.settings.clone(),
        output_type: task.output_type.clone(),
        outcomes: task.outcomes.clone(),
        group: task.group.clone(),
        expand: None,
        cleanup: task.cleanup.clone(),
        secrets: task.secrets.clone(),
        connections: task.connections.clone(),
        parcels: task.parcels.clone(),
    }
}

fn cancel(worker_id: &str, attempt_id: &str) -> Outgoing {
    Outgoing {
        worker_id: worker_id.to_owned(),
        message: pb::MasterMessage {
            message: Some(pb::master_message::Message::CancelAttempt(
                pb::CancelAttempt {
                    interrupted: false,
                    attempt_id: attempt_id.to_owned(),
                },
            )),
            clock: None,
        },
        stream: None,
    }
}

const fn by_master(status: AttemptStatus) -> AttemptResult {
    AttemptResult {
        status,
        error_kind: None,
        output: None,
        outcome: None,
        cleanup: None,
    }
}

/// An attempt's end and result as `finished` says, with `error_summary` and `cleanup` as read.
/// Whether a `Finished` takes the common path of [`Dispatcher::finished_group`]: its worker's
/// own attempt, not ended, never moved, its whole result (not a rest), its code there.
/// How a `Started` says its task started: forked, or spawned (also when it doesn't say).
fn start_method(started: &pb::Started) -> &'static str {
    match pb::StartMethod::try_from(started.start_method) {
        Ok(pb::StartMethod::Fork) => "fork",
        _ => "spawn",
    }
}

/// Whether `finished` repeats this worker's result already stored for `attempt` (sent again
/// before its acknowledgement came, M5.1d): acknowledged only, as [`Dispatcher::finished`]
/// would end up doing, without its reads and writes.
fn is_repeat(attempt: &StoredAttempt, finished: &pb::Finished, worker_id: &str) -> bool {
    attempt.worker_id == worker_id
        && HoldId::parse(&finished.attempt_id) == attempt.hold()
        && attempt.status.is_some()
        && attempt.cleanup_moves == 0
        && !finished.cleanup.as_ref().is_some_and(|c| c.rest)
}

fn is_common(attempt: &StoredAttempt, finished: &pb::Finished, worker_id: &str) -> bool {
    attempt.worker_id == worker_id
        && HoldId::parse(&finished.attempt_id) == attempt.hold()
        && attempt.status.is_none()
        && attempt.cleanup_moves == 0
        && !finished.cleanup.as_ref().is_some_and(|c| c.rest)
        && !CODE_GONE_ERRORS.contains(&finished.error_kind.as_str())
}

fn ended(
    finished: &pb::Finished,
    status: AttemptStatus,
    error_summary: Option<String>,
    cleanup: Option<CleanupEnd>,
) -> (AttemptEnd, AttemptResult) {
    let output = (status == AttemptStatus::Success)
        .then(|| serde_json::from_slice(&finished.output_json).ok())
        .flatten();
    let end = AttemptEnd {
        status,
        exit_code: finished.exit_code,
        signal: finished.signal,
        // 0: not measured (a worker without `/proc`, or before 2.8).
        peak_memory_bytes: (finished.peak_memory_bytes > 0).then_some(finished.peak_memory_bytes),
        usage: finished.usage.map(|u| ProcessUsage {
            user_cpu_micros: u.user_cpu_micros,
            system_cpu_micros: u.system_cpu_micros,
            peak_rss_bytes: u.peak_rss_bytes,
            major_faults: u.major_faults,
            voluntary_context_switches: u.voluntary_context_switches,
            involuntary_context_switches: u.involuntary_context_switches,
        }),
        core_dumped: finished.core_dumped,
        duration_ms: finished.duration_ms,
        error_kind: non_empty(&finished.error_kind),
        error_summary,
        code_hash: non_empty(&finished.code_hash),
        cleanup,
    };
    let result = AttemptResult {
        status,
        error_kind: end.error_kind.clone(),
        output,
        outcome: non_empty(&finished.outcome),
        cleanup: end.cleanup.as_ref().map(|c| c.result),
    };
    (end, result)
}

/// A result's error summary, as stored.
fn summary_of(finished: &pb::Finished) -> Option<String> {
    (!finished.error_summary_json.is_empty())
        .then(|| String::from_utf8_lossy(&finished.error_summary_json).into_owned())
}

/// Why a run is a yellow success: a cleanup after its end failed (decision 309).
pub const LATE_CLEANUP_FAILED: &str = "late_cleanup_failed";

/// A cleanup standing in when the task's is gone from its DAG.
const fn no_cleanup() -> TaskCleanup {
    TaskCleanup {
        run: CleanupRun::Python,
        timeout_ms: None,
        retries: 0,
        retry_delay_ms: 0,
        handles: None,
        anywhere: false,
    }
}

/// The cleanup of an attempt whose worker is gone: it didn't run, or not to its end, and that
/// fails the run (decision 220).
fn cleanup_not_run(worker_id: &str, wanted: &TaskCleanup) -> CleanupEnd {
    let message = if wanted.anywhere {
        format!(
            "the cleanup didn't run to its end: worker `{worker_id}` is gone, the last of {} it \
             may be moved to",
            wanted.retries.saturating_add(1)
        )
    } else {
        format!(
            "the cleanup didn't run to its end: worker `{worker_id}` is gone; with \
             `cleanup_anywhere=True` it runs on another worker"
        )
    };
    CleanupEnd {
        result: CleanupResult::WorkerLost,
        tries: 0,
        duration_ms: 0,
        error_kind: Some("worker_lost".to_owned()),
        error_summary: Some(ErrorSummary::json("WorkerLost", &message)),
    }
}

/// A `Finished`'s cleanup, read.
fn cleanup_end(cleanup: &pb::CleanupResult, worker_id: &str) -> Result<CleanupEnd, DispatchError> {
    Ok(CleanupEnd {
        result: cleanup_result_from_proto(cleanup.status).map_err(|e| {
            DispatchError::BadMessage {
                worker_id: worker_id.to_owned(),
                reason: e.to_string(),
            }
        })?,
        tries: cleanup.tries,
        duration_ms: cleanup.duration_ms,
        error_kind: non_empty(&cleanup.error_kind),
        error_summary: (!cleanup.error_summary_json.is_empty())
            .then(|| String::from_utf8_lossy(&cleanup.error_summary_json).into_owned()),
    })
}

/// The error summary of an attempt that was running when its worker's agent restarted (the
/// agent doesn't report it again: it may have been killed for using too much memory).
fn restarted_summary(worker_id: &str) -> String {
    ErrorSummary::json(
        "WorkerRestarted",
        &format!("worker `{worker_id}` restarted while the attempt ran (possibly out of memory)"),
    )
}

/// The error summary of an attempt whose worker was lost (no sign of life for the lease).
fn not_started_summary(worker_id: &str) -> String {
    ErrorSummary::json(
        "WorkerLeft",
        &format!("worker `{worker_id}` left before starting the attempt: it runs again"),
    )
}

fn maybe_started_summary(worker_id: &str) -> String {
    ErrorSummary::json(
        "WorkerLost",
        &format!(
            "worker `{worker_id}` stopped answering after the attempt was sent to it, and may \
             have started it (its start not heard)"
        ),
    )
}

fn lost_summary(worker_id: &str) -> String {
    ErrorSummary::json(
        "WorkerLost",
        &format!(
            "worker `{worker_id}` stopped answering while the attempt ran (its pod or node \
             gone, or out of memory)"
        ),
    )
}

/// An error summary (JSON text) with `context` before its message; a new one (`CodeChanged`)
/// without, keeping a summary that doesn't read as its text.
fn with_context(summary: Option<&str>, context: &str) -> String {
    match summary.map(|s| (s, serde_json::from_str::<ErrorSummary>(s))) {
        Some((_, Ok(mut summary))) => {
            summary.message = format!("{context}: {}", summary.message);
            serde_json::to_string(&summary).unwrap_or_default()
        }
        Some((text, Err(_))) => ErrorSummary::json("CodeChanged", &format!("{context}: {text}")),
        None => ErrorSummary::json("CodeChanged", context),
    }
}

/// Why `message` can't go to a worker that takes at most `limit` bytes, if it can't: a run
/// handed to a `wait_for=` function rides in it (decision 353; Grok's and Codex's reviews).
pub(crate) fn too_big_to_send(message: &pb::MasterMessage, limit: usize) -> Option<String> {
    // Unstamped yet: the clock `deliver` adds counts too, at its largest.
    let stamp = message.clock.is_none().then_some(pb::MasterClock {
        timeline: u64::MAX,
        master_ms: i64::MIN,
        heard_sequence: u64::MAX,
        wall_ms: i64::MIN,
        lease_epoch: i64::MIN,
        sequence: u64::MAX,
    });
    let size = prost::Message::encoded_len(message)
        + stamp.map_or(0, |clock| {
            prost::encoding::message::encoded_len(CLOCK_FIELD, &clock)
        });
    (size > limit).then(|| {
        format!(
            "its assignment, with the run it is given, is {size} bytes, over the {limit} a \
             worker takes ([grpc] max_message_size)"
        )
    })
}

fn inputs_too_large() -> AttemptEnd {
    AttemptEnd {
        error_kind: Some(INPUTS_TOO_LARGE.to_owned()),
        ..AttemptEnd::by_master(AttemptStatus::Failed)
    }
}

fn non_empty(text: &str) -> Option<String> {
    (!text.is_empty()).then(|| text.to_owned())
}

fn proto_time(t: Timestamp) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: t.as_second(),
        nanos: t.subsec_nanosecond(),
    }
}

/// The inputs of an open attempt as JSON (what `FetchInputs` streams when they were too big for
/// `AssignTask`); `None` for an unknown or ended attempt. Only reads the database, so it needs
/// none of the master's state, nor its lock: a busy master doesn't hold a task's start up (B11).
///
/// # Errors
///
/// [`DispatchError::Db`] if the database fails.
pub async fn attempt_inputs(
    db: &Database,
    attempt_id: &str,
) -> Result<Option<Vec<u8>>, DispatchError> {
    // Its attempt's, for its current hold only (decision 535; agy's fifth review of B304).
    let hold = HoldId::parse(attempt_id);
    let Some(attempt) = db.attempt(hold.attempt()).await? else {
        return Ok(None);
    };
    if attempt.status.is_some() || attempt.hold() != hold {
        return Ok(None);
    }
    let Some(run) = db.run_tasks(&attempt.run_id).await? else {
        return Ok(None);
    };
    let Some(task) = run.dag.task(&attempt.task_id) else {
        return Ok(Some(b"{}".to_vec()));
    };
    let mut resolved = mapping::Resolved::new();
    let inputs = mapping::inputs(
        db,
        &run.dag,
        &attempt.run_id,
        (task, attempt.map_index),
        &mut resolved,
    )
    .await;
    let inputs = match inputs {
        Ok(inputs) => inputs,
        Err(InputsError::Db(error)) => return Err(error.into()),
        // Ended when it was assigned: never sent.
        Err(InputsError::NotArguments(_)) => return Ok(None),
    };
    Ok(Some(
        serde_json::to_vec(&inputs).unwrap_or_else(|_| b"{}".to_vec()),
    ))
}

/// The outcomes of the upstream tasks the task uses (`""` for a skipped one), for
/// `AssignTask`: `.on(...)` references and `.outcome` read them.
async fn upstream_outcomes(
    db: &Database,
    dag: &schedr_model::Dag,
    run_id: &str,
    task_id: &TaskId,
    read: Option<&mapping::Upstream>,
) -> Result<BTreeMap<String, String>, DispatchError> {
    let Some(task) = dag.task(task_id) else {
        return Ok(BTreeMap::new());
    };
    let used: BTreeSet<&TaskId> = task
        .references()
        .into_iter()
        .filter_map(Reference::upstream_task)
        .collect();
    if used.is_empty() {
        return Ok(BTreeMap::new());
    }
    let wanted: Vec<&TaskId> = used.into_iter().collect();
    let outcomes = match read.filter(|read| read.covers(run_id, &wanted)) {
        Some(read) => read.outcomes(run_id, &wanted),
        None => db.upstream_outcomes(run_id, &wanted).await?,
    };
    Ok(outcomes
        .into_iter()
        .map(|(task, outcome)| (task.to_string(), outcome.unwrap_or_default()))
        .collect())
}

/// Whether `error` is one task's own (data that won't read, a statement the database
/// refuses), so that setting the task aside lets the others go on; not the database gone, a
/// time limit, or the lease lost, which are every task's.
fn task_specific(error: &DispatchError) -> bool {
    let db = match error {
        DispatchError::Db(db) | DispatchError::Execution(ExecutionError::Db(db)) => db,
        DispatchError::Execution(_) | DispatchError::BadMessage { .. } | DispatchError::Redo => {
            return true;
        }
    };
    db.is_data_fault()
}

/// Whether a task waits for another DAG's run before anything runs it: a `wait_for` node, or an
/// `@sensor(wait_for=...)` (decision 353).
/// Whether a task is a `TriggerDagOperator`, which the master carries out (decision 361).
const fn starts_a_run(task: &schedr_model::Task) -> bool {
    matches!(task.kind, TaskKind::TriggerDag { .. })
}

/// Whether a task is a `Parcel` node, which the master carries out (decision 549).
const fn sends_a_parcel(task: &schedr_model::Task) -> bool {
    matches!(task.kind, TaskKind::Parcel { .. })
}

fn waits_for_a_run(task: &schedr_model::Task) -> bool {
    // A task with `parcels=` too: its first attempt waits for them (decision 549).
    task.parcels.is_some()
        || matches!(
            task.kind,
            TaskKind::WaitFor { .. }
                | TaskKind::WaitForEvent { .. }
                | TaskKind::WaitForParcels { .. }
                | TaskKind::Sensor {
                    wait_for: Some(_),
                    ..
                }
        )
}

/// Whether a run found (or its task) has ended, whatever its state: an `@sensor(wait_for=...)`
/// is called for any (`missing`: the run ended without the task).
fn run_ended(state: &str) -> bool {
    matches!(
        state,
        "success" | "failed" | "upstream_failed" | "skipped" | "cancelled" | "missing"
    )
}

/// What the run found says (the newest planned for the moment, or the first to end): its ID
/// when it succeeded, `Failed` when it ended otherwise, nothing while it hasn't ended or none
/// is there.
fn decide(found: Option<&OtherRun>) -> Option<WaitEnd> {
    let run = found?;
    match run.state.as_str() {
        "success" => Some(WaitEnd::Ran {
            run_id: run.run_id.clone(),
        }),
        "failed" | "upstream_failed" | "skipped" | "cancelled" => Some(WaitEnd::Failed {
            state: run.state.clone(),
            run_id: run.run_id.clone(),
        }),
        _ => None,
    }
}

/// Whether a worker's report says its cleanup ran ([`CleanupResult::ran`]): only then does it
/// stand for a cleanup waiting to move or moved (B304); none, one not needed (refused here,
/// decision 504) or a status this master doesn't know, not.
fn cleanup_ran(cleanup: Option<&pb::CleanupResult>) -> bool {
    cleanup.is_some_and(|c| cleanup_result_from_proto(c.status).is_ok_and(CleanupResult::ran))
}

/// The next moment the trigger loop's release rule may let a run go (decision note 52), on the
/// monotonic clock (master time is never compared with the wall's: `crate::clock`), shared by
/// the core that sets it and the round's tick that wakes the loop then.
#[derive(Clone, Debug, Default)]
pub struct TriggerReleaseAt(std::sync::Arc<std::sync::Mutex<Option<tokio::time::Instant>>>);

impl TriggerReleaseAt {
    /// Sets it (`None`: nothing held, nothing to wake for).
    pub fn set(&self, at: Option<tokio::time::Instant>) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = at;
    }

    /// The moment, if any.
    #[must_use]
    pub fn get(&self) -> Option<tokio::time::Instant> {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether it has come.
    #[must_use]
    pub fn has_come(&self) -> bool {
        self.get()
            .is_some_and(|at| at <= tokio::time::Instant::now())
    }
}
