//! The worker agent's main loop: one control stream to the master, attempts and parse jobs,
//! heartbeats and code watching (see archive/PROJECT.md, Worker lifecycle and Task assignment).
//!
//! - **Connecting:** the agent waits for each root's first content hash (it settles too),
//!   registers with them and with the attempts it still runs or hasn't had acknowledged, then
//!   follows the master's decisions for those (continue, ack, kill).
//! - **Assignments:** a free slot, an assignment that reads and the task's code on this worker
//!   at the hash the master expects, or a rejection with the reason; then `Started`, the
//!   attempt runs, and `Finished` (naming the code it ran) is sent until the master
//!   acknowledges it.
//! - **Parse jobs** parse a root's `.py` files and upload the result, if the root still has the
//!   job's hash (otherwise a newer hash was or will be reported).
//! - **The connection drops:** attempts keep running, and the agent connects again with
//!   backoff (up to 30 s).
//! - **Shutdown** (SIGTERM): the agent drains (see [`crate::drain`]): it says `Draining` (again
//!   after any reconnect), rejects new assignments, gives the running attempts until the
//!   termination grace period ends, interrupts the rest, and deregisters once the master has
//!   their results. A second request interrupts at once.
//! - **The journal** on disk backs `Started` and `Finished` (see [`crate::journal`]): an
//!   attempt that can't be recorded is rejected, and on start the agent reports the results
//!   its previous incarnation had and stops the processes it left running. Without `/proc`
//!   it warns once and leaves them.
//!
//! The work itself goes through an [`Executor`]: processes in production
//! ([`ProcessExecutor`]), something simpler in tests.

use schedr_model::TriggerInstanceId;
use schedr_model::WorkId;
use schedr_model::WorkerId;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

use jiff::Timestamp;
use schedr_model::TaskKind;
use schedr_model::beat::Beat;
use schedr_model::connection::Registry;
use schedr_model::runner::{
    CleanupHandle, DAG_FILE_MISSING, ErrorSummary, ParseRequest, ParsedFile,
};
use schedr_model::task::{CleanupRun, TaskCleanup, default_outcomes};
use schedr_model::trigger::{TRIGGER_NOT_PLACED, TRIGGER_TASK_UNREADABLE};
use schedr_proto::PROTOCOL_VERSION;
use schedr_proto::convert::attempt_status_from_proto;
use schedr_proto::convert::{parse_upload_parts, parsed_file_to_proto};
use schedr_proto::pb::master_client::MasterClient;
use schedr_proto::pb::{self, master_message, worker_message};
use tokio::sync::{mpsc, oneshot, watch};

use crate::api::ApiCaller;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::transport::Channel;

use crate::attempt::{
    AttemptSpec, CleanupGate, Gate, NotRun, Pass, Plan, Ran, WorkerSetup, failed_before_start,
    finished, plan, plan_at, use_cleanup_script, with_resource_value,
};
use crate::connection_jobs::ConnectionJob;
use crate::ctx::CtxInfo;
use crate::drain::{Acks, Drain, DrainPeriods, DrainStep};
use crate::fork::ForkServers;
use crate::handles::{AttemptHandles, HandleSink};
use crate::journal::{
    Journal, JournalRecord, KeptAttempt, Orphan, ProcessIdentity, process_identity, stop_orphan,
};
use crate::launch::{AGENT_VERSION, ProcessParseRunner, PythonTask, run_command, run_python};
use crate::mask::Mask;
use crate::master_time::{Local, MasterTime, SharedOutbox};
use crate::memory::{MemorySeen, SharedSeen, over_budget_message, watch_group};
use crate::metrics::AgentMetrics;
use crate::process::ProcessSpec;
use crate::resource::AttemptResource;
use crate::secrets::{AttemptSecrets, SecretStores};
use crate::status::StopReason;
use crate::supervise::{Limits, StopSender, Stops};
use crate::watch::{Poll, RootWatcher};

mod assign;
mod code;
mod executor;
mod journaling;
mod session;
mod shutdown;
mod stream;
#[cfg(test)]
mod tests;
mod triggers;
#[cfg(test)]
use assign::oldest_wait;
use assign::{PendingStart, Queued, Starting};
pub use code::fold_hash;
pub use executor::{
    Executor, MEMORY_EXCEPTION, ParseCode, ProcessExecutor, START_FAILED, with_memory,
};
#[cfg(test)]
use executor::{IdentityWarning, NO_PROC_WARNING, identity_warning};
#[cfg(test)]
use executor::{ended_with_secrets, masked_lines};
use journaling::WaitingCleanup;
#[cfg(test)]
use journaling::sweep_connection_files;
pub use session::{LARGEST_TASKS, MAX_RESEND_GAP, MAX_RESENDS, jittered, reconnect_cap};
#[cfg(test)]
use session::{NOT_REGISTERED, Resends, UNANSWERED};
use triggers::{RunningTrigger, TriggerDone};
#[cfg(test)]
use triggers::{cursor_after, start_after, trigger_stopped, within_budget};

/// The longest wait between attempts to reach the master.
pub const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// How long opening a stream and being registered on it may take (B297).
pub const REGISTER_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a registered stream may go unanswered before the worker leaves it (decision 526).
pub const UNANSWERED_TIMEOUT: Duration = Duration::from_secs(25);

/// How long a process left running by a previous incarnation has between SIGTERM and SIGKILL.
pub const ORPHAN_GRACE: Duration = Duration::from_secs(10);

/// The first wait after the master connection drops; it doubles up to [`MAX_BACKOFF`], and
/// starts again here after a session in which the master registered the worker.
pub const FIRST_BACKOFF: Duration = Duration::from_millis(200);

/// The agent's configuration.
#[derive(Debug, Clone)]
pub struct AgentSettings {
    /// What happened to its extensions while their plugins were found (DN19): sent with its
    /// first heartbeat.
    pub discovered: Vec<schedr_model::extension::ExtensionEvent>,
    /// The worker's ID (stable across restarts).
    pub worker_id: WorkerId,
    /// The queues it serves (none: `default`).
    pub queues: Vec<String>,
    /// Its task slots.
    pub slots: u32,
    /// How many assigned tasks past its slots it keeps waiting (its waiting queue, decision
    /// 509); 0, none.
    pub queue_depth: u32,
    /// Its slots for wait steps (`[watchers] slots`).
    pub watcher_slots: u32,
    /// How tasks run here (roots, interpreter, environment, logs).
    pub setup: WorkerSetup,
    /// How often roots are scanned.
    pub poll_interval: Duration,
    /// How long a changed root must stay unchanged before it is hashed.
    pub settle_time: Duration,
    /// Where the journal is kept (see [`crate::journal`]).
    pub journal_dir: PathBuf,
    /// Where each root's code is copied, a folder per root (decision 102): parse jobs and
    /// tasks import from the copy of the hash they are for.
    pub code_dir: PathBuf,
    /// How long the running attempts get when the agent is asked to stop (the pod's
    /// `terminationGracePeriodSeconds`), and how the end of that time is split.
    pub drain: DrainPeriods,
    /// Where the webserver reaches this worker's log endpoint (e.g.
    /// `https://w-0.schedr-worker.etl.svc.cluster.local:8081`), sent in `Register`.
    pub log_endpoint: String,
    /// The worker as a node of its deployment, sent in `Register` for the Deployments page.
    pub node: NodeIdentity,
    /// Its secret storages (names sent in `Register`).
    pub secrets: Arc<SecretStores>,
}

/// A worker as a node of its deployment (decisions 121-123).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NodeIdentity {
    /// The process it runs in (shared with a master in standalone).
    pub process_id: String,
    /// Its effective configuration as JSON, masked (no secret in clear: it leaves the
    /// process).
    pub config_json: String,
}

/// Told the identity of an attempt's process once it is spawned, and whether it was forked
/// from a fork server: the task's, then each try of its cleanup's.
pub type Spawned = Arc<dyn Fn(ProcessIdentity, bool) + Send + Sync>;

/// Told a task's result when its process has ended and its cleanup starts (decision 229).
pub type TaskEnded = Box<dyn FnOnce(pb::Finished) + Send>;

/// How often the agent's loop beats at least (liveness, see [`Agent::beat`]).
pub const ALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// Why a session with the master ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionEnd {
    /// The agent is stopping.
    Stopped,
    /// The connection failed or the master ended it; connect again.
    Lost(String),
}

/// Something happened in the background.
/// The most results kept in the journal as one group (M4B.5): each a thread writing its file
/// meanwhile.
pub const RESULTS_PER_GROUP: usize = 32;

/// The most assignments whose journal records are written as one group (M5.1b), as many as
/// [`RESULTS_PER_GROUP`] for the same reason: each a thread writing its file meanwhile.
pub const STARTS_PER_GROUP: usize = 32;

/// An assignment checked and planned, its journal record not yet written.
struct Prepared {
    assign: pb::AssignTask,
    spec: AttemptSpec,
    planned: Result<Plan, NotRun>,
    external: Option<Vec<u8>>,
    received: std::time::Instant,
}

/// What a group's assignments before this one take (M5.1b): slots not yet counted as
/// running, and their IDs.
#[derive(Default)]
struct Held {
    tasks: u32,
    wait_steps: u32,
    ids: std::collections::HashSet<WorkId>,
}

impl Held {
    fn add(&mut self, prepared: &Prepared) {
        self.ids
            .insert(WorkId::new(prepared.assign.attempt_id.as_str()));
        if matches!(prepared.planned, Err(NotRun::Rejected { .. })) {
            return;
        }
        if assigned_a_wait_step(&prepared.assign) {
            self.wait_steps += 1;
        } else {
            self.tasks += 1;
        }
    }
}

enum Done {
    Spawned {
        attempt_id: WorkId,
        identity: ProcessIdentity,
        forked: bool,
    },
    /// A task with a cleanup: its process ended and the cleanup starts.
    TaskEnded(pb::Finished),
    /// A handle was journaled: on to the master.
    Handle {
        attempt_id: WorkId,
        position: u32,
        handle: CleanupHandle,
    },
    /// A status or link an attempt reported: on to the master (decision 513).
    Report {
        attempt_id: WorkId,
        /// Its extension and version.
        of: (String, String),
        report: crate::reports::Report,
    },
    Attempt(pb::Finished),
    Trigger(TriggerDone),
    /// A task's API call: on to the master, its answer to `answer` (M4.11h).
    ApiCall {
        call: pb::ApiCall,
        answer: oneshot::Sender<pb::ApiAnswer>,
    },
    /// A cleanup waiting at its barrier: whether it may run here, asked of the master (B255).
    CleanupAsk {
        attempt_id: WorkId,
        rest: bool,
        answer: oneshot::Sender<bool>,
    },
    Parse {
        job_id: String,
        root: pb::RootHash,
        /// The content hashes of the copies it used (kept meanwhile).
        copies: Vec<String>,
        files: Result<Vec<ParsedFile>, String>,
        /// Stopped because its root's code moved on: nothing to report.
        stopped: bool,
    },
    Connections {
        job_id: String,
        /// The hash whose copy of the code it held.
        hash: Option<String>,
        /// A test's attempt, recorded in the journal while its process ran.
        attempt_id: Option<WorkId>,
        reports: Vec<schedr_model::commands::ConnectionReport>,
    },
    /// A journal write the writer handled (M5.2d): what follows it now.
    Journaled(crate::journal_writer::Written<Journaled>),
}

/// What follows a journal write (M5.2d).
enum Journaled {
    /// A result on disk: it is sent (boxed: a result is large).
    Finished(Box<pb::Finished>),
    /// An acknowledged attempt's files removed.
    Acknowledged,
    /// An assignment's `running` record on disk: it is started (boxed: it is large).
    Start(Box<PendingStart>),
    /// A started process's identity on disk; `repeat`: a forked one's `Started` sent again.
    Process { repeat: bool },
}

/// How many connections jobs' answers the agent keeps while no master listens.
pub const UNSENT_ANSWERS: usize = 16;

/// How often its plugins' figures go to the master.
pub const FIGURES_EVERY: Duration = Duration::from_secs(60);

/// The worker agent.
#[derive(Debug)]
pub struct Agent<E> {
    settings: AgentSettings,
    executor: E,
    incarnation: String,
    journal: Journal,
    /// Master time as this session knows it (B225; see [`crate::master_time`]).
    master_time: MasterTime,
    /// The highest lease epoch a master's message carried, and when one of it was last
    /// accepted: a stream from a lower one, a deposed master's, is ended (decision 444),
    /// until a lease passes without word from that epoch (a database restored, its epoch
    /// set back; that leader has counted this worker lost by then).
    leader_epoch: (i64, Option<tokio::time::Instant>),
    /// This session's clock-skew warning, once one sample was past the threshold (decision
    /// 449); sent beside the executor's.
    clock_skew: Option<pb::WorkerWarning>,
    /// The master-time cutoff of the session before, kept over a reconnect until the new one
    /// has a stamp to count from (Grok's review of D445: `open` forgot it, and the cutoff
    /// moved out to the receipt lease).
    carried_cutoff: Option<tokio::time::Instant>,
    /// When the heartbeat of the last sample master time was read from left, on the boot
    /// clock: the sample-age gauge grows from it while no sample is kept (an outage).
    sample_sent: Option<Duration>,
    /// How long an attempt's first journal write takes (tests: a stalled disk, F14), and how
    /// many were delayed so.
    #[cfg(test)]
    journal_stall: (Duration, Arc<std::sync::atomic::AtomicUsize>),
    watchers: BTreeMap<String, RootWatcher>,
    /// The triggers running here, on watcher slots: never attempts, so never journaled, and gone
    /// with the agent.
    triggers: BTreeMap<TriggerInstanceId, RunningTrigger>,
    /// The last trigger whose poke report a heartbeat took: the next starts after it, so a
    /// heartbeat's budget doesn't always go to the same ones (Codex's review).
    poke_cursor: Option<TriggerInstanceId>,
    /// How triggers ended while the master was away: told on the next stream, on which they are
    /// still reported as running, or the master would take them as simply gone.
    triggers_ended: BTreeMap<TriggerInstanceId, pb::TriggerStopped>,
    /// The attempts running, with the way to stop each (taken once it is asked to stop).
    running: BTreeMap<WorkId, StopSender>,
    /// The attempts a fork server forked, until their result is acknowledged: each new session
    /// is told so again, before a result sent again, as that `Started` may not have reached
    /// the master (sent while disconnected, B24).
    forked: BTreeSet<WorkId>,
    /// Those of them that are wait steps, on watcher slots: whether each is a poke.
    wait_steps: BTreeMap<WorkId, bool>,
    /// The attempts in their cleanup, with the task's result (sent again on a reconnect).
    cleaning: BTreeMap<WorkId, pb::Finished>,
    /// Attempts an earlier agent left, whose cleanups wait for the master's `Continue`
    /// (decision 248); in `running` too, for their slots.
    waiting: BTreeMap<WorkId, WaitingCleanup>,
    /// What each running task's cleanup needs of a drain (one try's timeout).
    cleanup_room: BTreeMap<WorkId, Duration>,
    /// The attempts a drain has stopped.
    stopped: std::collections::BTreeSet<WorkId>,
    /// The gate of each running attempt with `cleanup_anywhere`.
    gates: BTreeMap<WorkId, watch::Sender<Gate>>,
    /// The attempts whose cleanup runs on the handles the master didn't have (B169).
    rest_cleaning: BTreeSet<WorkId>,
    /// When the master was last heard from.
    heard: tokio::time::Instant,
    /// `heard` plus the lease, for the cleanup gates (see [`Self::publish_deadline`]).
    deadline: watch::Sender<Option<tokio::time::Instant>>,
    /// The master's worker lease, once it has told it.
    lease: Option<Duration>,
    /// The tasks with `cleanup_anywhere` were stopped; till the next registration.
    cut_off: bool,
    /// The tasks warned of a `cleanup_timeout` that doesn't fit the grace period (decision 250).
    warned_room: std::collections::BTreeSet<(String, String)>,
    unacked: BTreeMap<WorkId, pb::Finished>,
    /// Connections jobs' answers made while no master listened, sent once one does (the
    /// newest [`UNSENT_ANSWERS`]; the master calls an unanswered job lost in time anyway).
    unsent_answers: std::collections::VecDeque<pb::ConnectionJobDone>,
    /// Tasks' API calls not answered yet, by request ID: sent again on a new stream (M4.11h).
    api_calls: BTreeMap<u64, (pb::ApiCall, oneshot::Sender<pb::ApiAnswer>)>,
    /// Cleanups waiting at their barriers for the master's word, by attempt (B255). Not sent
    /// again on a new stream: their processes' waits are short, and a try not answered is made
    /// again.
    cleanup_asks: BTreeMap<WorkId, oneshot::Sender<bool>>,
    /// How long a barrier's process waits: half the lease the master told.
    barrier_wait: watch::Sender<Duration>,
    /// The last API call's request ID.
    api_call_id: u64,
    /// The content hash of each started attempt's root when it started (sent in `Finished`).
    code_hashes: BTreeMap<WorkId, String>,
    /// The content hashes of the other roots' copies a task runs from (its script root, the
    /// other DAG roots on its `sys.path`), while it runs (kept meanwhile).
    other_copies: BTreeMap<WorkId, Vec<String>>,
    /// The script roots each DAG root uses, as the master last said (decision 304).
    uses: BTreeMap<String, std::collections::BTreeSet<String>>,
    /// Each root's hash as last reported to the master (decisions 301, 303; B167); a root
    /// withdrawn, or never reported, isn't in it.
    reported: BTreeMap<String, String>,
    /// The parse jobs running, by the hash they parse (their copy is kept meanwhile).
    parsing: BTreeMap<String, usize>,
    /// The roots and hashes being parsed: a job for one of them sent again (the master gives a
    /// worker connecting again the jobs it held, B235) isn't started twice; the running parse
    /// answers it, the master matching a result by root and hash.
    parses_running: BTreeSet<(String, String)>,
    /// How to stop each running parse, by root and hash: once its root's code moves on, it is
    /// of code this worker no longer has (stress scenario 8: they piled up, starving the
    /// newest one's).
    parse_stops: BTreeMap<(String, String), tokio::sync::oneshot::Sender<()>>,
    /// Held by the connections job running (decision 199: one at a time).
    connection_jobs: Arc<tokio::sync::Mutex<()>>,
    done_tx: mpsc::UnboundedSender<Done>,
    done_rx: mpsc::UnboundedReceiver<Done>,
    /// The journal's writes beside the loop (M5.2d), started on first use.
    writer: Option<crate::journal_writer::Writer<Journaled>>,
    /// Each of the writer's groups delayed this long (tests: a slow disk).
    writer_stall: Duration,
    /// Assignments being started: their `running` records with the writer (M5.2d).
    starting: BTreeMap<WorkId, Starting>,
    /// Assignments taken past the slots, oldest first, each started as a slot frees (its
    /// waiting queue, decision 509): nothing of them is in the journal yet.
    queue: VecDeque<Queued>,
    /// The cluster's slow-equals, as the master's last `HeartbeatAck` said: a queue whose head
    /// waited longer gives back a task each check. Zero, none known.
    slow_equals: Duration,
    /// The writer's last group observed in the journal's metric, by record kind: one
    /// observation a group, as before the writer.
    metered: BTreeMap<&'static str, u64>,
    /// What is wrong with the worker now (the executor's), sent after `Register` and on change.
    warnings: watch::Receiver<Vec<pb::WorkerWarning>>,
    heartbeat: Duration,
    /// Whether the master registered this agent in the current session.
    registered: bool,
    /// This process's connections so far, the latest's number in its `Register` (decision 525).
    connections: u64,
    /// This connection's share of the unanswered limit, 0.8 to 1.0, picked as it opens: workers
    /// whose master went quiet for all at once don't leave together (agy's review of M5.3g).
    unanswered_share: f64,
    /// Tries in a row that ended with no word before a registration (B297).
    silent_tries: u32,
    /// The largest message the master accepts (from `Registered`; gRPC's default before).
    master_limit: usize,
    /// When its plugins' figures were last sent (decision 513).
    figures_at: std::sync::Mutex<Option<Instant>>,
    /// Shutdown requests so far (none in a session run without [`Agent::run`]).
    shutdown: Option<watch::Receiver<u32>>,
    /// The drain, once shutdown was asked for.
    drain: Option<Drain>,
    /// When the agent's event loop last turned (the worker's liveness).
    beat: Beat,
    metrics: AgentMetrics,
}

/// Removes an attempt's connection files; a failure is logged (the next start sweeps them).
async fn remove_connection_files(dir: &Path) {
    match tokio::fs::remove_dir_all(dir).await {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            tracing::warn!(dir = %dir.display(), %error, "can't remove an attempt's connection files");
        }
    }
}

impl<E: Executor> Agent<E> {
    /// An agent with a new incarnation ID.
    #[must_use]
    pub fn new(settings: AgentSettings, executor: E, incarnation: String) -> Self {
        let unacked_kept = settings.setup.timeouts.unacked_messages_kept;
        let sample_window = settings.setup.timeouts.master_sample_window;
        let watchers = settings
            .setup
            .roots
            .iter()
            .chain(&settings.setup.script_roots)
            .map(|(name, dir)| {
                let store = settings.code_dir.join(code_folder(name));
                (
                    name.clone(),
                    RootWatcher::new(dir, store, settings.settle_time),
                )
            })
            .collect();
        let (done_tx, done_rx) = mpsc::unbounded_channel();
        let journal = Journal::new(settings.journal_dir.clone());
        let warnings = executor.warnings();
        Self {
            settings,
            executor,
            master_time: MasterTime::with_window(sample_window).keeping(unacked_kept),
            leader_epoch: (0, None),
            clock_skew: None,
            carried_cutoff: None,
            sample_sent: None,
            #[cfg(test)]
            journal_stall: (Duration::ZERO, Arc::default()),
            writer: None,
            writer_stall: Duration::ZERO,
            starting: BTreeMap::new(),
            queue: VecDeque::new(),
            slow_equals: Duration::ZERO,
            metered: BTreeMap::new(),
            warnings,
            incarnation,
            journal,
            watchers,
            running: BTreeMap::new(),
            forked: BTreeSet::new(),
            triggers: BTreeMap::new(),
            poke_cursor: None,
            triggers_ended: BTreeMap::new(),
            wait_steps: BTreeMap::new(),
            cleaning: BTreeMap::new(),
            waiting: BTreeMap::new(),
            cleanup_room: BTreeMap::new(),
            stopped: std::collections::BTreeSet::new(),
            gates: BTreeMap::new(),
            rest_cleaning: BTreeSet::new(),
            heard: tokio::time::Instant::now(),
            deadline: watch::channel(None).0,
            lease: None,
            cut_off: false,
            warned_room: std::collections::BTreeSet::new(),
            unacked: BTreeMap::new(),
            unsent_answers: std::collections::VecDeque::new(),
            api_calls: BTreeMap::new(),
            cleanup_asks: BTreeMap::new(),
            barrier_wait: watch::channel(crate::barrier::UNTOLD_WAIT).0,
            api_call_id: first_api_call_id(),
            code_hashes: BTreeMap::new(),
            other_copies: BTreeMap::new(),
            uses: BTreeMap::new(),
            reported: BTreeMap::new(),
            parsing: BTreeMap::new(),
            parses_running: BTreeSet::new(),
            parse_stops: BTreeMap::new(),
            connection_jobs: Arc::new(tokio::sync::Mutex::new(())),
            done_tx,
            done_rx,
            heartbeat: Duration::from_secs(10),
            registered: false,
            connections: 0,
            unanswered_share: 1.0,
            silent_tries: 0,
            master_limit: GRPC_DEFAULT_LIMIT,
            figures_at: std::sync::Mutex::new(None),
            shutdown: None,
            drain: None,
            beat: Beat::default(),
            metrics: AgentMetrics::default(),
        }
        .with_metrics(AgentMetrics::default())
    }

    /// The agent recording its metrics in `metrics` (registered by the caller).
    #[must_use]
    pub fn with_metrics(mut self, metrics: AgentMetrics) -> Self {
        // Those found at the start, and any the metrics replaced held already (`new` sets
        // default ones first: the role's replace them).
        let pending = self.metrics.extensions.take_events();
        metrics
            .extensions
            .hold_at_most(self.settings.setup.timeouts.extension_events_pending);
        for event in std::mem::take(&mut self.settings.discovered)
            .into_iter()
            .chain(pending)
        {
            metrics.extensions.event(event);
        }
        metrics.slots.set(i64::from(self.settings.slots));
        metrics
            .watchers
            .slots
            .set(i64::from(self.settings.watcher_slots));
        self.metrics = metrics;
        self
    }

    /// When the agent's event loop last turned: at least every [`ALIVE_INTERVAL`] whether or
    /// not the master is reachable (it is the agent's own health).
    #[must_use]
    pub fn beat(&self) -> Beat {
        self.beat.clone()
    }

    /// The loop is alive: beat, and update the gauges of slots and the journal.
    fn alive(&self) {
        self.beat.beat();
        self.set_slot_gauges();
    }

    /// The gauges of slots and the journal, as things are now.
    fn set_slot_gauges(&self) {
        let running = i64::try_from(self.running.len()).unwrap_or(i64::MAX);
        let unacked = i64::try_from(self.unacked.len()).unwrap_or(i64::MAX);
        self.metrics
            .slots_used
            .set(i64::try_from(self.tasks_running()).unwrap_or(i64::MAX));
        self.metrics
            .watchers
            .slots_used
            .set(i64::try_from(self.wait_steps.len()).unwrap_or(i64::MAX));
        self.metrics.journal_records.set(running + unacked);
    }

    /// The attempts running now.
    #[must_use]
    pub fn running(&self) -> Vec<WorkId> {
        self.running.keys().cloned().collect()
    }

    /// Runs until drained after a shutdown request (`shutdown` counts them; see
    /// [`crate::drain`]): recovers the journal, connects with `connect`, and again whenever
    /// the connection drops, after a backoff with jitter that doubles up to [`MAX_BACKOFF`] and
    /// starts from [`FIRST_BACKOFF`] again after a session in which the master registered it.
    /// Returns once the journal's writes handed to its writer are on disk (M5.2d).
    pub async fn run<C, F>(&mut self, connect: C, shutdown: watch::Receiver<u32>)
    where
        C: Fn(Option<Duration>) -> F,
        F: Future<Output = Result<MasterClient<Channel>, String>>,
    {
        self.sessions(connect, shutdown).await;
        self.flush_journal().await;
    }
}

/// Whether an assignment involves a cleanup (its task has one, or it is one).
fn has_cleanup(prepared: &Prepared) -> bool {
    prepared.spec.task.cleanup.is_some() || prepared.assign.cleanup_only.is_some()
}

/// The `Started` saying a fork server forked `attempt_id` (the master keeps the first start
/// time and takes the method).
fn forked_started(attempt_id: &WorkId) -> pb::WorkerMessage {
    wrap(worker_message::Message::Started(pb::Started {
        attempt_id: attempt_id.to_string(),
        start_method: pb::StartMethod::Fork.into(),
        // The first `Started`'s time is kept: this one says only the method.
        ..pb::Started::default()
    }))
}

/// The slots a worker has: what runs takes one of its kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Slot {
    /// A task's or a cleanup's.
    Task,
    /// A watcher's: a wait step's or a trigger's.
    Watcher,
}

impl Slot {
    /// The slot `assign` takes.
    fn of(assign: &pb::AssignTask) -> Self {
        if assigned_a_wait_step(assign) {
            Self::Watcher
        } else {
            Self::Task
        }
    }
}

/// Whether the hash of an assignment's code was noted for its `Finished` already: before its
/// record was written beside the loop, so the copy is kept meanwhile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CodeNoted {
    Already,
    NotYet,
}

/// Whether an assignment is of a wait step; one that doesn't read is found out later.
fn assigned_a_wait_step(assign: &pb::AssignTask) -> bool {
    serde_json::from_slice::<schedr_model::Task>(&assign.task_json)
        .is_ok_and(|task| matches!(task.kind, schedr_model::TaskKind::Sensor { .. }))
}

/// A heartbeat timer of `period`: a tick missed (the loop busy, the process paused) is
/// delayed, not caught up in a burst.
fn heartbeat_timer(period: Duration) -> tokio::time::Interval {
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

/// The folder of root `name`'s code copies under the code directory: its name with anything
/// but letters, digits, `-` and `_` replaced, and a hash of the real name, so two roots never
/// share one (each root's cleanup removes what its folder holds).
fn code_folder(name: &str) -> String {
    use sha2::Digest as _;
    let readable: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let digest = sha2::Sha256::digest(name.as_bytes());
    format!(
        "{readable}-{:02x}{:02x}{:02x}{:02x}",
        digest[0], digest[1], digest[2], digest[3]
    )
}

/// gRPC's own message limit, assumed until the master says its own in `Registered`.
const GRPC_DEFAULT_LIMIT: usize = 4 << 20;

/// Room a message needs around its largest field (ids, versions, framing).
const MESSAGE_OVERHEAD: usize = 64 << 10;

/// A result that can't reach the master (bigger than its message `limit`) becomes a failed
/// attempt, `output_too_large` (not retried), before it is journalled: sent as it was, it
/// would end the worker's stream, and again on every `Register` (B33). The cleanup's error
/// gives way first: it must not cost the task its result.
fn fit_result(finished: &mut pb::Finished, limit: usize) {
    let fits = |finished: &pb::Finished| {
        prost::Message::encoded_len(finished).saturating_add(MESSAGE_OVERHEAD) <= limit
    };
    if fits(finished) {
        return;
    }
    if let Some(cleanup) = finished.cleanup.as_mut()
        && !cleanup.error_summary_json.is_empty()
    {
        let message = format!(
            "the cleanup's error took {} bytes, too many to report",
            cleanup.error_summary_json.len()
        );
        cleanup.error_summary_json = ErrorSummary::json("ResultTooLarge", &message).into_bytes();
        if fits(finished) {
            return;
        }
    }
    let size = prost::Message::encoded_len(finished);
    let message = format!(
        "the result is {size} bytes, more than the master accepts ({limit} bytes, [grpc] \
         max_message_size): lower the task's max_output_size, or raise the setting"
    );
    tracing::error!(attempt_id = finished.attempt_id.as_str(), %message, "result too large");
    finished.status = pb::AttemptStatus::Failed.into();
    finished.output_json = Vec::new();
    finished.outcome = String::new();
    "output_too_large".clone_into(&mut finished.error_kind);
    finished.error_summary_json = ErrorSummary::json("ResultTooLarge", &message).into_bytes();
}

/// How long a deregistered agent waits for the master to end the stream, at most: until the
/// drain's `deregister_by` (B237) by default, longer than any grace period. A stalled master
/// still takes the `Deregister` once it reads again, the worker then shown offline (B242: a
/// worker gone after 5 s dropped the unsent frame with its connection, and was shown
/// disconnected).
pub const DEREGISTER_WAIT: Duration = Duration::from_hours(1);

/// How often a drain checks its deadline and whether it is done.
pub const DRAIN_TICK: Duration = Duration::from_millis(100);

/// How often the waiting queue's head is compared with the cluster's slow-equals (decision 509).
pub const QUEUE_CHECK: Duration = Duration::from_secs(1);

/// A task's end, as the master hears of it.
fn task_ended_message(result: pb::Finished) -> pb::WorkerMessage {
    wrap(worker_message::Message::TaskEnded(pb::TaskEnded {
        result: Some(result),
    }))
}

const NO_WORD: &str = "no word from the master for the worker lease";

/// The earlier of two moments, either of them maybe none.
fn earliest(
    a: Option<tokio::time::Instant>,
    b: Option<tokio::time::Instant>,
) -> Option<tokio::time::Instant> {
    a.into_iter().chain(b).min()
}

/// Waits until `when`; forever without one.
async fn at(when: Option<tokio::time::Instant>) {
    match when {
        Some(when) => tokio::time::sleep_until(when).await,
        None => std::future::pending().await,
    }
}

/// The handles a moved cleanup came with.
fn moved_handles(only: &pb::CleanupOnly) -> Result<Vec<CleanupHandle>, serde_json::Error> {
    only.handle_json
        .iter()
        .map(|json| serde_json::from_slice(json))
        .collect()
}

const fn wrap(message: worker_message::Message) -> pb::WorkerMessage {
    pb::WorkerMessage {
        message: Some(message),
        clock: None,
    }
}

/// A session's sender to the master: each message numbered, and stamped with the latest of
/// the master's messages handled, as it is queued (B240). Queued in that order, so a message
/// naming the master's message `n` comes after everything sent while handling `n`; its send
/// counted from the queueing, no later than the stream's write (sooner deadlines, never
/// later).
struct ToMaster {
    sender: mpsc::UnboundedSender<pb::WorkerMessage>,
    outbox: SharedOutbox,
}

impl ToMaster {
    const fn new(sender: mpsc::UnboundedSender<pb::WorkerMessage>, outbox: SharedOutbox) -> Self {
        Self { sender, outbox }
    }

    /// Numbers, stamps and queues `message`; the stream closed, it is dropped.
    fn send(&self, mut message: pb::WorkerMessage) -> Result<(), mpsc::error::SendError<()>> {
        // Held over the queueing: numbers in queue order.
        let mut outbox = crate::master_time::lock(&self.outbox);
        message.clock = Some(outbox.stamp(Local::now()));
        self.sender
            .send(message)
            .map_err(|_| mpsc::error::SendError(()))
    }

    /// The master's message numbered `sequence` was handled.
    fn handled(&self, sequence: u64) {
        crate::master_time::lock(&self.outbox).handled(sequence);
    }

    /// The master's message numbered `sequence` was received, to be handled (decision note 53).
    fn received(&self, sequence: u64) {
        crate::master_time::lock(&self.outbox).received(sequence);
    }

    /// The assignment numbered `sequence` is being started (M5.2d): not reported handled
    /// until released.
    fn hold(&self, sequence: u64) {
        crate::master_time::lock(&self.outbox).hold(sequence);
    }

    /// A held assignment's `Started` (or `Rejected`) is queued, or it was dropped.
    fn release(&self, sequence: u64) {
        crate::master_time::lock(&self.outbox).release(sequence);
    }
}

/// An attempt stopped while its secrets were fetched: ended as a stop before its process
/// started is (cancelled, interrupted or timed out).
fn stopped_before_start(
    spec: &AttemptSpec,
    reason: StopReason,
    duration: Duration,
) -> pb::Finished {
    let ran = Ran {
        supervised: crate::supervise::Supervised {
            termination: crate::status::Termination::Unknown,
            stopped: Some(reason),
            killed: false,
        },
        runner_result: None,
        output: None,
        duration,
        start: None,
        forked: false,
        ended: crate::usage::Ended::default(),
        moved_to: None,
        host_lost: None,
        struck: false,
    };
    finished(&spec.attempt_id, &spec.task, &ran)
}

/// The first API call's ID less one: the clock's nanoseconds, so a restarted agent's calls never
/// take the IDs of its last incarnation's, whose answers may still come (Codex's review).
fn first_api_call_id() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_nanos()).unwrap_or(u64::MAX)
        })
}

/// A "service not ready" refusal's text: the master reads the service from it (`extension
/// `<name>`: why`).
fn refusal_detail(name: &str, why: &str) -> String {
    format!("extension `{name}`: {why}")
}
