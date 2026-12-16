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
use schedr_model::{
    AttemptId, AttemptStatus, CleanupResult, Dag, DagId, Reference, RunId, SchedrVersion, Task,
    TaskId, TaskInstanceId, TaskInstanceState, TaskKind, WorkerId,
};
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

mod assign;
pub(crate) mod chained;
mod commands;
mod event_wait;
mod loss;
pub mod parcels;
mod results;
mod triggers;
pub use assign::AssignReads;
use assign::{CodeMissing, RoundReads, Wants, extension_of, upstream_outcomes};
pub(crate) use assign::{Waits, time_of, too_big_to_send};
#[cfg(test)]
use assign::{decide, pending_reason};
use commands::cancel;
pub(crate) use event_wait::event_value;

pub use results::{KeptResults, ReadBack, ResultsReads};
use results::{ended, summary_of};
pub use triggers::TriggerReleaseAt;
#[cfg(test)]
mod tests;

/// The worker lease, by default: how long a replaced incarnation's attempts are held
/// (decision 443); the master uses its own ([`DispatchSettings::lease_timeout`]).
pub const DEFAULT_LEASE: SignedDuration = SignedDuration::from_secs(10);

/// How long a task whose assignment failed on its own is left out of the rounds before it is
/// tried again, unless set otherwise (see [`Dispatcher::assign_into`]).
pub const DEFAULT_SET_ASIDE: Duration = Duration::from_mins(1);

/// The acknowledgement of `attempt_id`'s `Finished`, for `worker_id`: its result is stored.
#[must_use]
pub fn finished_ack(worker_id: &WorkerId, attempt_id: &str) -> Outgoing {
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

/// How long an extension task no worker of its queue offers waits before it is `unschedulable`
/// (decision 529; `SCHEDR_HIDDEN__MASTER__UNOFFERED_WAIT`).
pub const DEFAULT_UNOFFERED_WAIT: Duration = Duration::from_mins(10);

/// The timeline lines held between the core's lock being taken and let go (M5.3k): a safety
/// bound only, as they are published at every release; their room after that is the ring's,
/// `MASTER__TIMELINE_QUEUE`.
pub const TIMELINE_PENDING: usize = 10_000;

/// The waiting kind of an extension task no worker of its queue offers.
const UNOFFERED: &str = "unoffered";

/// Why a moved cleanup waits, shown as `unschedulable` (decision 244).
const NO_CLEANUP_WORKER: &str = "no worker for the cleanup";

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
    pub worker_id: WorkerId,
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
        worker_id: WorkerId,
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

/// What the dispatcher is told at the master's start (R1.5.2e): its part of the master's
/// [`crate::core::Settings`], handed to [`Dispatcher::new`] whole.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchSettings {
    /// A worker silent for this long is lost.
    pub lease_timeout: Duration,
    /// The time between SIGTERM and SIGKILL when an attempt is cancelled.
    pub cancel_grace: Duration,
    /// The same for a trigger (`[triggers] cancel_grace`): a lost worker's trigger is placed
    /// elsewhere only after it.
    pub trigger_cancel_grace: Duration,
    /// After how many host kills in a row a wait step is switched off (0: never).
    pub switch_off_after: u32,
    /// How long a wait step without a `max_wait` waits.
    pub sensor_max_wait: Duration,
    /// How long a task's code may be missing on every eligible worker.
    pub code_wait: Duration,
    /// How long an extension task no worker offers waits before it is `unschedulable`
    /// (decision 529).
    pub unoffered_wait: Duration,
    /// How long a task whose assignment fails on its own is set aside.
    pub set_aside: Duration,
    /// The least an `@sensor(wait_for=...)`'s call gets once handed its run (decision 353).
    pub handed_call_min: Duration,
    /// How long a lost worker's cleanup waits before it moves, on top of `cancel_grace`.
    pub cleanup_move_wait: Duration,
    /// How far before the newest event an `EventNamed` trigger acted on it looks again, for one
    /// stored late (`SCHEDR_HIDDEN__MASTER__EVENT_LOOKBACK`, decision 354).
    pub event_lookback: Duration,
    /// How a commit cut off is read back (see [`crate::dispatch::ReadBack`]).
    pub read_back: crate::dispatch::ReadBack,
    /// What sending Parcels needs: `[messages] sender`, `[parcels.contacts]`, `outbox_max`
    /// (decision 549).
    pub parcels: crate::dispatch::parcels::ParcelSettings,
    /// The most instances a mapped task may have (`[mapping] max_instances`).
    pub max_instances: usize,
    /// When a task whose code wasn't on its worker yet is tried again
    /// (`SCHEDR_HIDDEN__MASTER__CODE_RETRY_DELAY`).
    pub code_retry_delay: Duration,
}

/// `duration` as a signed one, saturating.
fn signed(duration: Duration) -> SignedDuration {
    SignedDuration::try_from(duration).unwrap_or(SignedDuration::MAX)
}

impl Default for DispatchSettings {
    fn default() -> Self {
        Self {
            lease_timeout: Duration::from_secs(60),
            cancel_grace: DEFAULT_CANCEL_GRACE,
            trigger_cancel_grace: Duration::from_secs(5),
            switch_off_after: 3,
            sensor_max_wait: Duration::from_hours(24),
            code_wait: DEFAULT_CODE_WAIT,
            unoffered_wait: DEFAULT_UNOFFERED_WAIT,
            set_aside: DEFAULT_SET_ASIDE,
            handed_call_min: DEFAULT_HANDED_CALL_MIN,
            cleanup_move_wait: Duration::from_secs(10),
            event_lookback: Duration::from_mins(1),
            read_back: ReadBack::default(),
            parcels: parcels::ParcelSettings::default(),
            max_instances: crate::execution::DEFAULT_MAX_INSTANCES,
            code_retry_delay: CODE_RETRY_DELAY.unsigned_abs(),
        }
    }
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
    away: BTreeSet<WorkerId>,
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
    rejections: BTreeMap<TaskInstanceId, BTreeMap<WorkerId, String>>,
    /// Task instances a worker gave back from its queue (decision 509): the next assignment
    /// is into a free slot only, never another queue.
    withdrawn: BTreeSet<TaskInstanceId>,
    /// Task instances whose code a worker didn't have: since when, and which workers said so.
    code_missing: BTreeMap<TaskInstanceId, CodeMissing>,
    /// The workers that wouldn't run a DAG's trigger since it last went to one that would
    /// (agy's reviews of M5.3j, the user's A): tried last when it is placed again, a preference
    /// only (its wait is in the database). Rolled back with the rest.
    trigger_refusals: BTreeMap<DagId, BTreeSet<WorkerId>>,
    /// The timeline's lines this round noted (M5.3k), shared with its execution, published
    /// when the core's lock is let go: rolled back with the rest, so a line never tells of what
    /// a failed write undid. At most [`TIMELINE_PENDING`], the oldest going first.
    timeline: crate::timeline::Pending,
    /// Workers with new code of a root since their refusals (B285), at most each worker once:
    /// the next round forgets their "code missing" refusals and queues those tasks again.
    new_code: BTreeSet<WorkerId>,
    /// Whether a worker's state changed since the round last looked at the refusals (a count
    /// risen, new code, a service refusal): rounds with nothing new skip the scan (agy's review).
    refusals_dirty: bool,
    /// What each refused task needs of a worker (its root, queue, parse's version), kept while
    /// it has refusals: a worker with new code eligible for it now gets it (agy's review, B287).
    wants: BTreeMap<TaskInstanceId, Wants>,
    /// When refusals of tasks no longer waiting were last dropped (master time; B286).
    refusals_pruned: Option<Timestamp>,
    code_wait: SignedDuration,
    /// How long an extension task no worker of its queue offers waits before it is
    /// `unschedulable` (decision 529), and since when each has waited so, on the steady clock.
    unoffered_wait: SignedDuration,
    unoffered_since: BTreeMap<TaskInstanceId, Timestamp>,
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
    witnesses: Vec<(AttemptId, Witness)>,
    /// Attempts whose `Started` arrived but waits for the master: never taken back (B11).
    arrivals: Arrivals,
    /// Task instances whose assignment failed on its own, and until when they are left out.
    set_aside: BTreeMap<TaskInstanceId, Timestamp>,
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
    move_not_before: BTreeMap<AttemptId, Timestamp>,
    /// When each attempt a replaced incarnation left behind was marked, in master time
    /// (decision 443): it ends `lost` a lease after; after a restart, from when it is first
    /// seen.
    replaced_since: BTreeMap<AttemptId, Timestamp>,
    /// Until when a deposed master may still answer the workers of before this one took over
    /// (decision 444), in master time: no replaced incarnation's hold counts from earlier.
    answered_until: Option<Timestamp>,
    /// Attempts a registration found its worker never started (B240), with that worker: taken
    /// back by the next round's `Prepare` part, not by the registration (M5.2cB, decision 505:
    /// only the round moves runs).
    take_backs: Vec<(WorkerId, AttemptId)>,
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
    adopted_unrecorded: BTreeSet<AttemptId>,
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
    handing: BTreeMap<TaskInstanceId, serde_json::Value>,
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
    away: BTreeSet<WorkerId>,
    rejections: BTreeMap<TaskInstanceId, BTreeMap<WorkerId, String>>,
    withdrawn: BTreeSet<TaskInstanceId>,
    code_missing: BTreeMap<TaskInstanceId, CodeMissing>,
    trigger_refusals: BTreeMap<DagId, BTreeSet<WorkerId>>,
    new_code: BTreeSet<WorkerId>,
    refusals_dirty: bool,
    wants: BTreeMap<TaskInstanceId, Wants>,
    /// `CancelAttempt`s queued for the next step: a rolled-back change queues none (B51).
    stops: Vec<Outgoing>,
    active: Active,
    /// Rolled back with the round: a wait's end not written isn't forgotten (agy's review of
    /// M5.3d: the 10 minutes started over).
    unoffered_since: BTreeMap<TaskInstanceId, Timestamp>,
}

/// What a write did to an attempt, for a commit cut off to be read back by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Witness {
    /// It recorded the attempt's first start.
    Started,
    /// It recorded the attempt's end.
    Ended,
}

#[cfg(any(test, feature = "testing"))]
impl Dispatcher {
    /// A dispatcher by itself, for tests: what [`Dispatcher::new`] gave one before it took its
    /// part (R1.5.2e), the worker lease [`DEFAULT_LEASE`] and a trigger's grace the cancel
    /// grace, the rest [`DispatchSettings`]' defaults.
    #[must_use]
    pub fn tested(db: Database) -> Self {
        let settings = DispatchSettings {
            lease_timeout: DEFAULT_LEASE.unsigned_abs(),
            trigger_cancel_grace: DEFAULT_CANCEL_GRACE,
            ..DispatchSettings::default()
        };
        Self::new(
            db,
            &settings,
            crate::service::DEFAULT_MAX_MESSAGE_SIZE,
            Arrivals::default(),
        )
    }
}

impl Dispatcher {
    /// A dispatcher over `db` with no workers, told `settings` (its part of the master's,
    /// R1.5.2e), the largest message a worker may send, and what arrives from the workers
    /// (`arrivals`, shared with the core).
    #[must_use]
    pub fn new(
        db: Database,
        settings: &DispatchSettings,
        max_message_size: usize,
        arrivals: Arrivals,
    ) -> Self {
        // The lines of committed writes (M5.3k): `Database::note` holds each with its
        // transaction, so a rolled-back write leaves none, whatever memory is put back.
        let timeline = crate::timeline::Pending::default();
        let committed = timeline.clone();
        db.set_timeline_sink(std::sync::Arc::new(move |lines| {
            for line in lines {
                committed.note(line, TIMELINE_PENDING);
            }
        }));
        let mut execution = Execution::new(db.clone());
        execution.set_max_instances(settings.max_instances);
        Self {
            execution,
            scheduler: crate::scheduler::Scheduler::new(db.clone()),
            db,
            workers: Workers::new(),
            away: BTreeSet::new(),
            cancel_grace: settings.cancel_grace,
            trigger_cancel_grace: settings.trigger_cancel_grace,
            switch_off_after: settings.switch_off_after,
            sensor_max_wait: settings.sensor_max_wait,
            parcels: settings.parcels.clone(),
            rejections: BTreeMap::new(),
            withdrawn: BTreeSet::new(),
            code_missing: BTreeMap::new(),
            trigger_refusals: BTreeMap::new(),
            timeline,
            new_code: BTreeSet::new(),
            refusals_dirty: false,
            wants: BTreeMap::new(),
            refusals_pruned: None,
            code_wait: signed(settings.code_wait),
            unoffered_wait: signed(settings.unoffered_wait),
            unoffered_since: BTreeMap::new(),
            current_code: BTreeMap::new(),
            connections: BTreeMap::new(),
            metrics: MasterMetrics::default(),
            witnesses: Vec::new(),
            arrivals,
            adopted_unrecorded: BTreeSet::new(),
            set_aside: BTreeMap::new(),
            handing: BTreeMap::new(),
            unpark: Unpark::All,
            trigger_wake: std::sync::Arc::default(),
            trigger_release_at: TriggerReleaseAt::default(),
            handed_call_min: settings.handed_call_min,
            max_message_size,
            // The cancel grace first: a lost worker's cleanup moves only after it.
            cleanup_move_wait: signed(
                settings
                    .cancel_grace
                    .saturating_add(settings.cleanup_move_wait),
            ),
            lease: signed(settings.lease_timeout),
            trust_unknown: false,
            steady: crate::clock::as_given,
            wall: None,
            move_not_before: BTreeMap::new(),
            replaced_since: BTreeMap::new(),
            answered_until: None,
            take_backs: Vec::new(),
            no_hold: false,
            weakened: Vec::new(),
            event_lookback: signed(settings.event_lookback),
            set_aside_for: signed(settings.set_aside),
            read_back: settings.read_back,
            stops: Vec::new(),
            resolved: mapping::Resolved::new(),
            round_reads: None,
            assign_reads: None,
            results_reads: ResultsReads::default(),
            read_upstream: None,
            active: Active::new(),
            current_versions: BTreeMap::new(),
            rounds: crate::core::RoundLimits::default(),
            code_retry_delay: signed(settings.code_retry_delay),
        }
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
    pub fn take_witnesses(&mut self) -> Vec<(AttemptId, Witness)> {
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

    /// The dispatcher reading which attempts' `Started` arrived from `arrivals` (the core's, which
    /// the streams' readers fill), so it doesn't take them back as never started.
    #[must_use]
    pub fn with_arrivals(mut self, arrivals: Arrivals) -> Self {
        self.arrivals = arrivals;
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

    /// What the next assign part reads, read before the core lock (M5.2cA).
    pub fn give_reads(&mut self, reads: AssignReads) {
        self.assign_reads = Some(reads);
    }

    /// How much a round does at most (decision 493), its execution's part too.
    pub const fn set_rounds(&mut self, rounds: crate::core::RoundLimits) {
        self.rounds = rounds;
        self.execution.set_rounds(rounds);
    }

    /// The dispatcher with another code wait (see [`DEFAULT_CODE_WAIT`]).
    #[must_use]
    pub fn with_code_wait(mut self, code_wait: Duration) -> Self {
        self.code_wait = SignedDuration::try_from(code_wait).unwrap_or(SignedDuration::MAX);
        self
    }

    /// `worker` offers `extensions`, from its registration (decision 527).
    pub fn set_extensions(
        &mut self,
        worker: &WorkerId,
        extensions: BTreeSet<crate::workers::ExtensionRef>,
    ) {
        self.workers.set_extensions(worker.as_str(), extensions);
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
        worker_id: &WorkerId,
        incarnation: &str,
        queues: &[String],
        slots: u32,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        // Written before memory changes (agy's review): a failed write leaves the worker
        // unknown at this incarnation, so its next registration queues them again.
        let new = !self.workers.known_as(worker_id.as_str(), incarnation);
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
    pub fn worker_disconnected(&mut self, worker_id: &WorkerId) {
        self.workers.disconnected(worker_id.as_str());
    }

    /// A worker a restarted master read back, not registered with it yet (see `away`).
    pub fn worker_away(&mut self, worker_id: &WorkerId) {
        self.away.insert(worker_id.to_owned());
    }

    /// The workers that may still come back with their attempts in their journals: read back
    /// by a restarted master, or disconnected, and not lost yet (their leases running).
    fn may_come_back(&self) -> Vec<WorkerId> {
        let disconnected = self.workers.all().filter(|worker| !worker.connected);
        let mut ids: BTreeSet<WorkerId> = disconnected.map(|worker| worker.id.clone()).collect();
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
    ) -> Result<(WorkerId, String), String> {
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
                .map(|hash| (WorkerId::new(id), hash))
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
    pub fn set_worker_version(&mut self, worker_id: &WorkerId, version: Option<SchedrVersion>) {
        self.workers.set_version(worker_id.as_str(), version);
    }

    /// A worker reported a root's content hash.
    pub fn report_root(&mut self, worker_id: &WorkerId, root: &str, hash: &str) {
        tracing::debug!(
            %worker_id,
            root,
            hash,
            "a worker reported its code of a root"
        );
        if self.workers.report_root(worker_id.as_str(), root, hash) {
            self.new_code.insert(worker_id.to_owned());
            self.refusals_dirty = true;
        }
    }

    /// A worker's heartbeat said how many times each of its services has become ready (DN37):
    /// its state, read by the next rounds (B284).
    pub fn report_services(&mut self, worker_id: &WorkerId, readies: BTreeMap<String, u64>) {
        if self.workers.report_services(worker_id.as_str(), readies) {
            self.refusals_dirty = true;
        }
    }

    /// A worker withdrew a root (decision 303): its tasks no longer go there.
    pub fn withdraw_root(&mut self, worker_id: &WorkerId, root: &str) {
        self.workers.withdraw_root(worker_id.as_str(), root);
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
        worker_id: &WorkerId,
        attempt_id: &AttemptId,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        match self.db.mark_adopted(attempt_id, now).await {
            Ok(()) => {}
            // Refused for its data, it would be refused at every registration, and the worker
            // could never send the attempt's `Finished` (B128, as decision 115): left
            // unrecorded, while its slot is taken all the same (the worker runs it).
            Err(error) if error.is_data_fault() => {
                tracing::warn!(%attempt_id, %worker_id, %error, "can't record an adopted attempt's start");
                self.adopted_unrecorded.insert(attempt_id.to_owned());
            }
            Err(error) => return Err(error.into()),
        }
        // Whatever it held before this reconnect, it holds the slot its kind runs on once.
        self.workers.release(attempt_id.as_str());
        match self.task_of_attempt(attempt_id).await {
            Some(task) => self.take_slot(&task, (worker_id, attempt_id), now),
            None => self.workers.reserve(worker_id, attempt_id, now),
        }
        Ok(())
    }

    /// The task an attempt runs, as its run's DAG has it.
    async fn task_of_attempt(&self, attempt_id: &AttemptId) -> Option<schedr_model::Task> {
        let attempt = self.db.attempt(attempt_id).await.ok().flatten()?;
        let dag = self.db.run_dag(&attempt.run_id).await.ok().flatten()?;
        dag.task(&attempt.task_id).cloned()
    }

    /// The inputs of an open attempt as JSON (see [`attempt_inputs`]).
    ///
    /// # Errors
    ///
    /// [`DispatchError::Db`] if the database fails.
    pub async fn attempt_inputs(&self, hold: &HoldId) -> Result<Option<Vec<u8>>, DispatchError> {
        attempt_inputs(&self.db, hold).await
    }

    /// A worker is draining: it gets no new tasks.
    pub fn draining(&mut self, worker_id: &WorkerId) {
        self.workers.draining(worker_id.as_str());
    }

    /// A worker is drained for maintenance: it gets no new tasks, and its pokes move at once:
    /// the messages that say so.
    pub fn drain(&mut self, worker_id: &WorkerId) -> Vec<Outgoing> {
        self.workers.set_drained(worker_id.as_str(), true);
        let pokes = self
            .workers
            .get(worker_id.as_str())
            .map(|worker| worker.pokes.iter().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        pokes
            .iter()
            .map(|attempt_id| Outgoing {
                worker_id: worker_id.to_owned(),
                message: pb::MasterMessage {
                    message: Some(pb::master_message::Message::CancelAttempt(
                        pb::CancelAttempt {
                            attempt_id: attempt_id.as_str().to_owned(),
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
    pub fn set_drained(&mut self, worker_id: &WorkerId) {
        self.workers.set_drained(worker_id.as_str(), true);
    }

    /// Whether an attempt on a worker is a poke, which a drain moves at once.
    #[must_use]
    pub fn is_poke(&self, worker_id: &WorkerId, attempt_id: &AttemptId) -> bool {
        self.workers
            .get(worker_id.as_str())
            .is_some_and(|worker| worker.pokes.contains(attempt_id))
    }

    /// A worker's watcher slots.
    pub fn set_watcher_slots(&mut self, worker_id: &WorkerId, slots: u32) {
        self.workers.set_watcher_slots(worker_id.as_str(), slots);
    }

    /// How many tasks past its slots a worker keeps waiting (decision 509).
    pub fn set_queue_depth(&mut self, worker_id: &WorkerId, depth: u32) {
        self.workers.set_queue_depth(worker_id.as_str(), depth);
    }

    /// A drained worker is resumed: like a new worker, it gives `unschedulable` tasks
    /// another chance.
    ///
    /// # Errors
    ///
    /// [`DispatchError::Db`] if the database fails.
    pub async fn resume(
        &mut self,
        worker_id: &WorkerId,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        self.workers.set_drained(worker_id.as_str(), false);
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

    /// Times this dispatcher on `steady` (see [`crate::clock`]).
    pub fn set_steady(&mut self, steady: crate::clock::Steady) {
        self.steady = steady;
    }

    /// Reads the wall clock from `wall` where it is compared with master time (M5.1m).
    pub fn set_wall(&mut self, wall: fn() -> Timestamp) {
        self.wall = Some(wall);
    }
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

/// Why a run is a yellow success: a cleanup after its end failed (decision 309).
pub const LATE_CLEANUP_FAILED: &str = "late_cleanup_failed";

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
/// `AssignTask`), for the hold a worker named; `None` for an unknown or ended attempt, or a hold
/// that isn't its current one. Only reads the database, so it needs
/// none of the master's state, nor its lock: a busy master doesn't hold a task's start up (B11).
///
/// # Errors
///
/// [`DispatchError::Db`] if the database fails.
pub async fn attempt_inputs(
    db: &Database,
    hold: &HoldId,
) -> Result<Option<Vec<u8>>, DispatchError> {
    // Its attempt's, for its current hold only (decision 535; agy's fifth review of B304).
    let Some(attempt) = db.attempt(hold.attempt()).await? else {
        return Ok(None);
    };
    if attempt.status.is_some() || attempt.hold() != *hold {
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

impl Dispatcher {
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

    async fn record(
        &mut self,
        in_round: &InRound,
        attempt: &StoredAttempt,
        end: &AttemptEnd,
        result: &AttemptResult,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        self.workers.release(attempt.id.as_str());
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
    async fn stop(&mut self, run_id: &RunId, stops: &[(TaskId, i32)]) -> Result<(), DispatchError> {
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
        attempt_id: &AttemptId,
        run_id: &RunId,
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

    /// The attempts a `CancelAttempt` is queued for, sent at the next step (for the
    /// fault-injection harness's check).
    #[cfg(test)]
    pub(crate) fn queued_cancels(&self) -> Vec<(WorkerId, String)> {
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
