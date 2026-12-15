//! The master's protocol logic, apart from any transport: registering workers, their messages,
//! disconnects, the periodic tick, parse uploads and inputs (see archive/PROJECT.md, Master–worker
//! protocol and Worker lifecycle).
//!
//! The gRPC service ([`crate::service`]) only moves messages between workers' streams and
//! this core, so everything here is tested without a network.

use schedr_model::hold::HoldId;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use schedr_db::workers::{WatcherHostRecord, WorkerRegistration, WorkerWarning};
use schedr_db::{Database, DbError};
use schedr_model::commands::{
    CONNECTION_ANSWER_MARGIN_MS, ConnectionJobResult, ConnectionReport, ConnectionsResult, JobState,
};
use schedr_model::runner::ErrorSummary;
use schedr_model::{SchedrVersion, WorkerState};
use schedr_proto::convert::parsed_file_from_proto;
use schedr_proto::pb::{self, master_message, worker_message};
use schedr_proto::{PROTOCOL_VERSION, check_worker_version};

use crate::commands::{Applied, CommandError, Commander, parse_connection_job_id};
use crate::core::round::InRound;
use crate::discovery::{Discovery, ParseUpload};
use crate::dispatch::{
    DEFAULT_CANCEL_GRACE, DEFAULT_CODE_WAIT, DispatchError, Dispatcher, KeptResults, Outgoing,
};
use crate::execution::ExecutionError;
use crate::metrics::MasterMetrics;
use crate::parse_jobs::{PARSE_JOB_TIMEOUT, ParseAssignment, ParseJobs, ParseKey};
use crate::quiet::{QuietSettings, Wakes};
use crate::scheduler::{Scheduler, SchedulerError};

pub mod announce;
pub mod round;
pub mod stream_read;
pub mod task_api;
pub(crate) mod triggers;
pub(crate) use triggers::TriggersFailed;
mod arrivals;
mod cleanup;
mod code;
mod messages;
mod registration;
mod round_parts;
use arrivals::StreamRead;
pub use arrivals::{Arrivals, BeforeRegistration, Registering};
use code::{assign_parse, root_uses};
pub use messages::Group;
#[cfg(test)]
use messages::{refusal_landed, result_landed, start_landed};
pub use round_parts::RoundPart;

#[cfg(test)]
mod tests;

/// How often a worker's usage is written from its heartbeats (decision 463): a minute, the
/// samples' own step (decision 464), so the stored figure is never older than a sample needs
/// and a heartbeat adds no statement in between.
pub const USAGE_EVERY: SignedDuration = SignedDuration::from_secs(60);

/// How long a script root may be unreported before it counts as absent (decision 303).
pub const DEFAULT_SCRIPT_ROOT_GRACE: Duration = Duration::from_mins(5);

/// The master's timing, sent to every worker in `Registered` so all behave the same.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    /// How often workers send `Heartbeat`.
    pub heartbeat_interval: Duration,
    /// A worker silent for this long is lost.
    pub lease_timeout: Duration,
    /// How long a deposed leader may still believe it leads, and answer its workers'
    /// heartbeats: its lease period less the query timeout (decision 444). A worker restored
    /// at a takeover is lost only this plus its lease after the takeover.
    pub takeover_wait: Duration,
    /// The time between SIGTERM and SIGKILL when an attempt is cancelled.
    pub cancel_grace: Duration,
    /// The same for a trigger (`[triggers] cancel_grace`): a lost worker's trigger is placed
    /// elsewhere only after it.
    pub trigger_cancel_grace: Duration,
    /// After how many host kills in a row a wait step is switched off (0: never).
    pub switch_off_after: u32,
    /// Queued event runs of a DAG that stop its trigger.
    pub max_queued_events: u32,
    /// The runs of a DAG's trigger kept, the newest, for their logs (B272).
    pub trigger_runs_kept: usize,
    /// Errors in a row that make a trigger `failing`.
    pub failing_after: u32,
    /// How long a wait step without a `max_wait` waits.
    pub sensor_max_wait: Duration,
    /// How long a worker has for a parse job.
    pub parse_job_timeout: Duration,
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
    /// How long no alive worker must report a script root (counted from the master's start
    /// too) before it counts as absent: DAG roots using it are then no longer withdrawn for it
    /// (decision 303).
    pub script_root_grace: Duration,
    /// How far before the newest event an `EventNamed` trigger acted on it looks again, for one
    /// stored late (`SCHEDR_HIDDEN__MASTER__EVENT_LOOKBACK`, decision 354).
    pub event_lookback: Duration,
    /// How a commit cut off is read back (see [`crate::dispatch::ReadBack`]).
    pub read_back: crate::dispatch::ReadBack,
    /// How often to try listening for commands again after it failed to start.
    pub listen_retry: Duration,
    /// How its loop and its parse jobs are paced.
    pub timings: MasterTimings,
    /// Which DAGs a round visits (`[master] quiet_dags`, decision 485).
    pub quiet: QuietSettings,
    /// The largest message a worker may send (`[grpc] max_message_size`).
    pub max_message_size: usize,
    /// What sending Parcels needs: `[messages] sender`, `[parcels.contacts]`, `outbox_max`
    /// (decision 549).
    pub parcels: crate::dispatch::parcels::ParcelSettings,
    /// The most messages of one worker handled in one turn of the core's lock
    /// (`SCHEDR_HIDDEN__MASTER__MESSAGES_PER_TURN`, M4B.3).
    pub messages_per_turn: usize,
    /// The most instances a mapped task may have (`[mapping] max_instances`).
    pub max_instances: usize,
    /// The most fire times a backfill's range may have (`[backfill] max_runs`).
    pub backfill_max_runs: u32,
    /// The most records of one kind, and characters of each text, kept of what a worker
    /// reports (wait step hosts, warnings; B183).
    pub worker_report: ReportLimits,
    /// `[retention]` and its job's timing (decisions 430-435).
    pub retention: crate::retention::RetentionSettings,
    /// How processes are sampled and their samples kept (decision 464).
    pub samples: crate::samples::SampleSettings,
    /// Whether this master's own process runs the webserver too (standalone): its sample says
    /// so, and no webserver samples it again.
    pub with_webserver: bool,
    /// How much one round or pass does at most (decision 493).
    pub rounds: RoundLimits,
    /// How far ahead of the master's clock a run's `--for` may be
    /// (`SCHEDR_HIDDEN__MASTER__FOR_FUTURE_TOLERANCE`).
    pub for_future_tolerance: Duration,
    /// When a task whose code wasn't on its worker yet is tried again
    /// (`SCHEDR_HIDDEN__MASTER__CODE_RETRY_DELAY`).
    pub code_retry_delay: Duration,
    /// The most messages of a failed group handled one by one in a turn
    /// (`SCHEDR_HIDDEN__MASTER__FAILED_GROUP_MESSAGES_PER_TURN`, M4B.3).
    pub failed_group_messages_per_turn: usize,
    /// The messages that wait for a worker before it is taken for one that stopped reading
    /// (`SCHEDR_HIDDEN__MASTER__WORKER_STREAM_BUFFER`).
    pub worker_stream_buffer: usize,
    /// How the cluster's slow-equals is made (decision 509).
    pub slow_equals: crate::slow_equals::SlowEqualsSettings,
    /// How extensions' reports are queued and written off the round (decision 521); its
    /// `records` and `events_kept` come from `worker_report` and `samples`.
    pub extension_reports: crate::extension_reports::ReportSettings,
    /// The timeline's writer's limits (M5.3k).
    pub timeline: crate::timeline::TimelineSettings,
    /// How often a worker's last heartbeat and watcher hosts are written at most, off the
    /// core's lock (decision note 64; `SCHEDR_HIDDEN__MASTER__REGISTRY_FLUSH_INTERVAL`).
    pub registry_flush_interval: Duration,
}

/// How much one round or pass of the master does at most (B18's caps, decision 493), each a
/// `SCHEDR_HIDDEN__MASTER__*` limit: a burst goes over a few rounds instead of holding one up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoundLimits {
    /// Assignments made (`ASSIGNMENTS_PER_ROUND`).
    pub assignments: usize,
    /// Assignments taken back as never started (`EXPIRIES_PER_ROUND`).
    pub expiries: usize,
    /// Waiting reasons written, a statement each (`WAITING_REASONS_PER_ROUND`).
    pub waiting_reasons: usize,
    /// Pending reasons written for the tasks past the cap (`PENDING_REASONS_PER_ROUND`).
    pub pending_reasons: usize,
    /// Commands applied (`COMMANDS_PER_ROUND`).
    pub commands: u32,
    /// Scheduled runs created for one DAG (`SCHEDULED_RUNS_PER_ROUND`).
    pub scheduled_runs: usize,
    /// Task instances created for runs that just started (`STARTED_INSTANCES_PER_ROUND`).
    pub started_instances: usize,
    /// Failed tasks queued again (`RETRIES_PER_ROUND`).
    pub retries: usize,
    /// Runs the scheduler creates for one DAG in one pass (`RUNS_PER_PLANNING_PASS`).
    pub planning_pass_runs: usize,
    /// Runs one pass starts for a DAG started by `RunOf` (`RUN_OF_RUNS_PER_PASS`).
    pub run_of_runs: u32,
}

impl Default for RoundLimits {
    /// The caps measured in the stress runs (B18).
    fn default() -> Self {
        Self {
            assignments: crate::dispatch::ASSIGNMENTS_PER_ROUND,
            expiries: crate::dispatch::EXPIRIES_PER_ROUND,
            waiting_reasons: crate::dispatch::REASONS_PER_ROUND,
            pending_reasons: crate::dispatch::PENDING_PER_ROUND,
            commands: crate::commands::COMMANDS_PER_ROUND,
            scheduled_runs: crate::scheduler::SCHEDULED_PER_ROUND,
            started_instances: crate::execution::INSTANCES_PER_ROUND,
            retries: crate::execution::RETRIES_PER_ROUND,
            planning_pass_runs: crate::planning::MAX_RUNS_PER_PASS,
            run_of_runs: crate::core::triggers::RUNS_OF_A_PASS,
        }
    }
}

/// How the master's loop and its parse jobs are paced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MasterTimings {
    /// A tick at least this long is logged with its parts ("a slow tick", M5.3e); zero, none.
    pub slow_tick_log: Duration,
    /// The wait before a failed trigger starts again; it doubles with each failure in a row.
    pub trigger_restart_backoff: Duration,
    /// The most it waits.
    pub trigger_restart_backoff_max: Duration,
    /// At most one extra round every this long (`round_gap`).
    pub round_gap: Duration,
    /// The least time between a round's end and one finished tasks wake (`task_round_gap`).
    pub task_round_gap: Duration,
    /// How long until failed notifications are tried again (`notification_retry`).
    pub notification_retry: Duration,
    /// How often its loop turns at least while it waits (`alive_interval`).
    pub alive: Duration,
    /// How often its gauges are read (`gauge_refresh`).
    pub gauge_refresh: Duration,
    /// The first wait before a failed parse job is tried again (`parse_retry_first`).
    pub parse_retry_first: Duration,
    /// The longest one (`parse_retry_max`).
    pub parse_retry_max: Duration,
    /// How long its listener waits after a failed accept (`accept_retry`).
    pub accept_retry: Duration,
}

impl Default for MasterTimings {
    /// What every master runs with.
    fn default() -> Self {
        Self {
            round_gap: crate::service::ROUND_GAP,
            task_round_gap: crate::service::TASK_ROUND_GAP,
            notification_retry: crate::service::NOTIFICATION_RETRY,
            alive: crate::service::ALIVE_INTERVAL,
            gauge_refresh: crate::metrics::GAUGE_REFRESH,
            parse_retry_first: crate::parse_jobs::FIRST_RETRY_DELAY,
            parse_retry_max: crate::parse_jobs::MAX_RETRY_DELAY,
            accept_retry: Duration::from_millis(100),
            trigger_restart_backoff: Duration::from_secs(5),
            trigger_restart_backoff_max: Duration::from_mins(5),
            slow_tick_log: Duration::ZERO,
        }
    }
}

impl Default for Settings {
    /// Heartbeat every 10 s, lost after 60 s, 30 s cancel grace, 10 min per parse job, 10 min
    /// for missing code, messages up to 64 MiB.
    fn default() -> Self {
        Self {
            heartbeat_interval: Duration::from_secs(10),
            lease_timeout: Duration::from_secs(60),
            takeover_wait: crate::lease::DEFAULT_LEASE_PERIOD
                .saturating_sub(schedr_db::database::DEFAULT_QUERY_TIMEOUT),
            cancel_grace: DEFAULT_CANCEL_GRACE,
            trigger_cancel_grace: Duration::from_secs(5),
            switch_off_after: 3,
            max_queued_events: 1000,
            trigger_runs_kept: 20,
            failing_after: 5,
            sensor_max_wait: Duration::from_hours(24),
            parse_job_timeout: PARSE_JOB_TIMEOUT,
            code_wait: DEFAULT_CODE_WAIT,
            unoffered_wait: crate::dispatch::DEFAULT_UNOFFERED_WAIT,
            set_aside: crate::dispatch::DEFAULT_SET_ASIDE,
            handed_call_min: crate::dispatch::DEFAULT_HANDED_CALL_MIN,
            cleanup_move_wait: Duration::from_secs(10),
            script_root_grace: DEFAULT_SCRIPT_ROOT_GRACE,
            event_lookback: Duration::from_mins(1),
            read_back: crate::dispatch::ReadBack::default(),
            listen_retry: Duration::from_mins(30),
            timings: MasterTimings::default(),
            quiet: QuietSettings::default(),
            max_message_size: crate::service::DEFAULT_MAX_MESSAGE_SIZE,
            parcels: crate::dispatch::parcels::ParcelSettings::default(),
            messages_per_turn: crate::service::MESSAGES_PER_TURN,
            max_instances: crate::execution::DEFAULT_MAX_INSTANCES,
            backfill_max_runs: crate::scheduler::backfill::DEFAULT_MAX_RUNS,
            worker_report: ReportLimits::default(),
            retention: crate::retention::RetentionSettings::default(),
            samples: crate::samples::SampleSettings::default(),
            with_webserver: false,
            rounds: RoundLimits::default(),
            for_future_tolerance: crate::planning::FOR_TOLERANCE.unsigned_abs(),
            code_retry_delay: crate::dispatch::CODE_RETRY_DELAY.unsigned_abs(),
            failed_group_messages_per_turn: crate::service::ALONE_PER_TURN,
            worker_stream_buffer: crate::service::STREAM_BUFFER,
            slow_equals: crate::slow_equals::SlowEqualsSettings::default(),
            extension_reports: crate::extension_reports::ReportSettings::default(),
            timeline: crate::timeline::TimelineSettings::default(),
            registry_flush_interval: Duration::from_secs(1),
        }
    }
}

/// How much of what a worker reports for people (wait step hosts, warnings) the master keeps
/// (B183): an honest agent sends a few short records; more are dropped, longer texts cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReportLimits {
    /// The most records of one kind.
    pub records: usize,
    /// The most characters of each text.
    pub text: usize,
}

impl Default for ReportLimits {
    /// 256 records, 4096 characters (`SCHEDR_HIDDEN__MASTER__WORKER_REPORT_*`).
    fn default() -> Self {
        Self {
            records: 256,
            text: 4096,
        }
    }
}

impl ReportLimits {
    /// Why a registration is over the limits, if it is (B183): what it says is kept and matched
    /// on (its ID, queues), so it is refused rather than cut. Its configuration, shown only,
    /// may be up to as many texts as records.
    fn oversized(self, register: &pb::Register) -> Option<String> {
        let long = |text: &str| text.chars().count() > self.text;
        let texts = [
            ("worker ID", register.worker_id.as_str()),
            ("incarnation", &register.incarnation_id),
            ("schedr version", &register.schedr_version),
            ("log endpoint", &register.log_endpoint),
            ("process ID", &register.process_id),
        ];
        if let Some((what, _)) = texts.iter().find(|(_, text)| long(text)) {
            return Some(format!("its {what} is over {} characters", self.text));
        }
        for (what, list) in [
            ("queues", &register.queues),
            ("secret storages", &register.secret_storages),
        ] {
            if list.len() > self.records {
                return Some(format!("it has over {} {what}", self.records));
            }
            if list.iter().any(|text| long(text)) {
                return Some(format!(
                    "one of its {what} is over {} characters",
                    self.text
                ));
            }
        }
        // Its triggers, as many as its watcher slots run and the stops not told yet
        // (agy's review of M5.2k: they were kept, however many and however long).
        let triggers = self.triggers(register.watcher_slots);
        if register.running_triggers.len() > triggers {
            return Some(format!("it reports over {triggers} running triggers"));
        }
        if register.running_triggers.iter().any(|text| long(text)) {
            return Some(format!(
                "one of its running triggers is over {} characters",
                self.text
            ));
        }
        let config_limit = self.text.saturating_mul(self.records);
        (register.config_json.len() > config_limit)
            .then(|| format!("its configuration is over {config_limit} bytes"))
    }

    /// `text` cut to the limit, at a character.
    fn cut(self, text: String) -> String {
        match text.char_indices().nth(self.text) {
            Some((end, _)) => text[..end].to_owned(),
            None => text,
        }
    }

    /// `records` within the limit, saying in the log when some were dropped.
    fn take<T>(self, worker_id: &str, what: &str, records: Vec<T>) -> Vec<T> {
        take_up_to(worker_id, what, records, self.records)
    }

    /// The most triggers a worker with `watcher_slots` reports running: its slots twice (the
    /// stops it hasn't told yet beside them), and never fewer than the records.
    fn triggers(self, watcher_slots: u32) -> usize {
        let slots = usize::try_from(watcher_slots).unwrap_or(usize::MAX);
        self.records.max(slots.saturating_mul(2))
    }
}

/// `records`, at most `kept` of them, saying in the log when some were dropped.
fn take_up_to<T>(worker_id: &str, what: &str, mut records: Vec<T>, kept: usize) -> Vec<T> {
    if records.len() > kept {
        tracing::warn!(
            worker_id,
            sent = records.len(),
            kept,
            "worker sent more {what} than the master keeps: the rest are dropped"
        );
        records.truncate(kept);
    }
    records
}

/// Why the master refused or failed something.
#[derive(Debug, thiserror::Error)]
pub enum CoreError {
    /// A registration is refused (the worker is told why and the stream ends).
    #[error("registration refused: {0}")]
    Refused(String),
    /// A message can't be understood.
    #[error("message from worker `{worker_id}`: {reason}")]
    BadMessage {
        /// The worker.
        worker_id: String,
        /// What is wrong.
        reason: String,
    },
    /// The database failed.
    #[error(transparent)]
    Db(#[from] DbError),
    /// Dispatching failed.
    #[error(transparent)]
    Dispatch(#[from] DispatchError),
    /// Applying commands failed.
    #[error(transparent)]
    Command(#[from] CommandError),
    /// The scheduler failed.
    #[error(transparent)]
    Scheduler(#[from] SchedulerError),
}

impl CoreError {
    /// Whether a statement ran past `query_timeout` ([`DbError::is_timeout`]): a stall, the
    /// master's own (frozen, a VM paused) or the database's, that a try again may not meet
    /// (B263).
    #[must_use]
    pub fn is_query_timeout(&self) -> bool {
        match self {
            Self::Db(error)
            | Self::Dispatch(
                DispatchError::Db(error) | DispatchError::Execution(ExecutionError::Db(error)),
            ) => error.is_timeout(),
            _ => false,
        }
    }

    /// Whether the database refused the data a message would store (see
    /// [`DbError::is_data_fault`]): sent again, it is refused again.
    #[must_use]
    pub fn is_data_fault(&self) -> bool {
        match self {
            Self::Db(error)
            | Self::Dispatch(
                DispatchError::Db(error) | DispatchError::Execution(ExecutionError::Db(error)),
            ) => error.is_data_fault(),
            _ => false,
        }
    }
}

/// A connected (or recently disconnected) worker.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Connection {
    incarnation: String,
    /// The highest of its incarnation's connections registered (decision 525); `None` until one
    /// registers with this master (restored from the database: learned, not stored).
    newest: Option<u64>,
    schedr_version: String,
    /// When it was last heard from, in master time (B228; see [`crate::clock`]): its lease
    /// counts from it.
    heard: Timestamp,
    /// When its last sign of life was last written to the registry (at most once per heartbeat
    /// interval).
    persisted: Timestamp,
    live: bool,
    /// The secret storages it has configured (`Register`): a DAG it parses that names another
    /// is refused. None until it registers with this master (restored from the database).
    secret_storages: Option<crate::validate::WorkerStorages>,
    /// The extensions it offers, by name and version (`Register.extensions`, decision 510);
    /// empty until it registers with this master.
    extensions: BTreeSet<(String, String)>,
    /// What its wait step hosts looked like when last written to the registry.
    watcher_hosts: Vec<pb::WatcherHost>,
    /// When what it uses was last written to the registry (decision 463).
    usage_at: Option<Timestamp>,
}

/// The master's state between messages.
#[derive(Debug)]
pub struct MasterCore {
    db: Database,
    /// Boxed: kept off the core's futures, which are large already.
    settings: Box<Settings>,
    discovery: Discovery,
    dispatcher: Dispatcher,
    scheduler: Scheduler,
    commander: Commander,
    connections: BTreeMap<String, Connection>,
    /// Extensions' reports' queue (decision 521), its writer started with the first.
    extension_reports: Option<crate::extension_reports::ExtensionReports>,
    /// The timeline's ring (M5.3k), its writer started at the first lines published.
    timeline: Option<crate::timeline::Timeline>,
    /// A worker's last heartbeat and watcher hosts, handed to their writer (decision note 64),
    /// started with the first.
    registry_writes: Option<crate::registry_writes::RegistryWrites>,
    arrivals: Arrivals,
    /// Each worker's session (its current stream), written here alone, so under the core's
    /// lock, beside its connection and the dispatcher's worker (M5.3i, decision 531).
    sessions: crate::session::SessionWriter,
    metrics: MasterMetrics,
    /// Workers resumed whose follow-up (their parse jobs) failed: tried again each round, as
    /// the resume command isn't applied again (B99).
    unresumed: BTreeSet<String>,
    /// The script roots each DAG root uses as last sent to the live workers (decision 304); a
    /// change goes to them all at the next tick (a worker registering gets them in
    /// `Registered`).
    sent_uses: crate::discovery::ScriptUses,
    /// When an alive worker last reported each script root, and when this master started
    /// looking (decision 303's grace).
    script_roots_seen: (BTreeMap<String, Timestamp>, Option<Timestamp>),
    /// The connection jobs sent and not answered, by job ID, with their worker (lost with
    /// it) and when they are given up on (`schedr connections check` / `test`).
    connection_jobs: BTreeMap<String, (String, Timestamp)>,
    /// Triggers told to stop and not heard of since, by instance, with their worker and DAG: each
    /// keeps its watcher slot, as the worker's own count does, and what it ends with still counts
    /// (a strike for getting its host killed on the way). Rebuilt from the database (its runs
    /// ended and not released) by `sync_triggers`, never edited apart (agy's sixth review of
    /// M5.3j, the user's A); a DAG empty for an instance of no DAG known (decision note 52).
    stopping_triggers: BTreeMap<String, (String, String)>,
    /// What workers said of trigger runs, and when (decision note 52): facts the trigger
    /// loop's release rule reads, never a decision of their own.
    trigger_facts: triggers::TriggerFacts,
    /// The API tasks call through their agents (M4.11h); none: they are refused.
    task_api: Option<Arc<dyn task_api::TaskApi>>,
    /// `[notifications]`.
    notifications: Arc<crate::notifications::Notifications>,
    /// Master time, which its liveness decisions read (B228; see [`crate::clock`]).
    steady: crate::clock::Steady,
}

impl MasterCore {
    /// The master over `db`, with no workers yet.
    #[must_use]
    pub fn new(db: Database, settings: Settings) -> Self {
        let arrivals = Arrivals::default();
        // What changes runs or DAGs marks them, so the scheduler wakes them if quiet.
        let wakes = Wakes::default();
        let mut discovery = Discovery::new(
            db.clone(),
            SchedrVersion::current(),
            ParseJobs::new(settings.parse_job_timeout).with_retry(
                settings.timings.parse_retry_first,
                settings.timings.parse_retry_max,
            ),
        )
        .with_max_message_size(settings.max_message_size)
        .with_contacts(settings.parcels.contacts.keys().cloned().collect());
        discovery.set_wakes(wakes.clone());
        let mut dispatcher = Dispatcher::new(db.clone(), settings.cancel_grace)
            .with_trigger_cancel_grace(settings.trigger_cancel_grace)
            .with_switch_off_after(settings.switch_off_after)
            .with_sensor_max_wait(settings.sensor_max_wait)
            .with_parcels(settings.parcels.clone())
            .with_max_message_size(settings.max_message_size)
            .with_code_wait(settings.code_wait)
            .with_unoffered_wait(settings.unoffered_wait)
            .with_set_aside(settings.set_aside, settings.read_back)
            .with_handed_call_min(settings.handed_call_min)
            .with_cleanup_move_wait(
                settings
                    .cancel_grace
                    .saturating_add(settings.cleanup_move_wait),
            )
            .with_lease(settings.lease_timeout)
            .with_event_lookback(settings.event_lookback)
            .with_code_retry_delay(settings.code_retry_delay)
            .with_arrivals(arrivals.clone());
        dispatcher.set_wakes(wakes.clone());
        dispatcher.set_max_instances(settings.max_instances);
        dispatcher.set_rounds(settings.rounds);
        let scheduler = Scheduler::with_quiet(db.clone(), settings.quiet, wakes)
            .with_limits(&settings.rounds, settings.for_future_tolerance);
        dispatcher.set_scheduler(scheduler.clone());
        Self {
            discovery,
            dispatcher,
            scheduler,
            commander: Commander::new(db.clone())
                .with_backfill_max_runs(settings.backfill_max_runs)
                .with_commands_per_round(settings.rounds.commands),
            connections: BTreeMap::new(),
            extension_reports: None,
            timeline: None,
            registry_writes: None,
            arrivals,
            sessions: crate::session::SessionWriter::default(),
            metrics: MasterMetrics::default(),
            unresumed: BTreeSet::new(),
            sent_uses: crate::discovery::ScriptUses::new(),
            script_roots_seen: (BTreeMap::new(), None),
            connection_jobs: BTreeMap::new(),
            stopping_triggers: BTreeMap::new(),
            trigger_facts: triggers::TriggerFacts::default(),
            task_api: None,
            notifications: Arc::default(),
            steady: crate::clock::as_given,
            settings: Box::new(settings),
            db,
        }
        // One set shared by every part, replaced by the caller's to register them.
        .with_metrics(MasterMetrics::default())
    }

    /// The master deciding liveness on `steady` (production: [`crate::clock::monotonic`], set
    /// by [`crate::service::Hub::new`]; tests: the times they pass).
    #[must_use]
    pub fn with_steady(mut self, steady: crate::clock::Steady) -> Self {
        self.steady = steady;
        self.dispatcher.set_steady(steady);
        self.discovery.jobs_mut().set_steady(steady);
        self
    }

    /// The wall clock read with master time where the two are compared (M5.1m; production:
    /// [`Timestamp::now`], set by [`crate::service::Hub::new`]; tests: the times they pass).
    #[must_use]
    pub fn with_wall(mut self, wall: fn() -> Timestamp) -> Self {
        self.dispatcher.set_wall(wall);
        self
    }

    /// Switches one of its liveness safeguards off (the clock simulator's mutation tests,
    /// decision 446). Never in a master.
    #[doc(hidden)]
    pub fn weaken(&mut self, safeguard: crate::dispatch::Weakened) {
        self.dispatcher.weaken(safeguard);
    }

    /// How it reads master time (see [`crate::clock`]).
    #[must_use]
    pub const fn steady_clock(&self) -> crate::clock::Steady {
        self.steady
    }

    /// The master sending notifications as `notifications` says (`[notifications]`): what
    /// runs, tasks and triggers queue, and the checks on DAGs' `notify=`.
    #[must_use]
    pub fn with_notifications(
        mut self,
        notifications: Arc<crate::notifications::Notifications>,
    ) -> Self {
        self.dispatcher.set_notifications(notifications.clone());
        self.discovery.set_notifications(notifications.clone());
        self.notifications = notifications;
        self
    }

    /// The master serving tasks' REST requests through `api` (M4.11h).
    #[must_use]
    pub fn with_task_api(mut self, api: Arc<dyn task_api::TaskApi>) -> Self {
        self.task_api = Some(api);
        self
    }

    /// The master reporting its catalog's problems (depots whose readers disagree) to
    /// `problems`, the list its heartbeat writes.
    #[must_use]
    pub fn with_problems(mut self, problems: crate::problems::Problems) -> Self {
        self.discovery.set_problems(problems);
        self
    }

    /// The master recording its metrics in `metrics` (registered by the caller).
    #[must_use]
    pub fn with_metrics(mut self, metrics: MasterMetrics) -> Self {
        self.dispatcher.set_metrics(metrics.clone());
        self.discovery.set_metrics(metrics.clone());
        self.commander.set_metrics(metrics.clone());
        self.scheduler.set_metrics(metrics.clone());
        self.metrics = metrics;
        self
    }

    /// Its metrics.
    #[must_use]
    pub const fn metrics(&self) -> &MasterMetrics {
        &self.metrics
    }

    /// Its database.
    #[must_use]
    pub const fn db(&self) -> &Database {
        &self.db
    }

    /// The master's timing.
    #[must_use]
    pub fn settings(&self) -> Settings {
        (*self.settings).clone()
    }

    /// Its master took the lead again: the dispatcher looks at every parked wait next round.
    pub fn lead_taken(&mut self) {
        self.dispatcher.lead_taken();
    }

    /// The dispatcher (its workers, for status and tests).
    #[must_use]
    pub const fn dispatcher(&self) -> &Dispatcher {
        &self.dispatcher
    }

    /// When each worker's latest message arrived, for the streams' readers to record.
    #[must_use]
    pub fn arrivals(&self) -> Arrivals {
        self.arrivals.clone()
    }

    /// The workers' sessions, for the hub's hot paths to read without the core's lock.
    #[must_use]
    pub fn sessions(&self) -> crate::session::Sessions {
        self.sessions.sessions()
    }

    /// The sessions' writer: reached through the core alone, so a session changes only under
    /// the core's lock (decision 531).
    pub fn sessions_mut(&mut self) -> &mut crate::session::SessionWriter {
        &mut self.sessions
    }

    /// Reads the worker registry back at start: every worker not gone counts as disconnected
    /// from `now` plus [`Settings::takeover_wait`], so its lease starts from zero once a
    /// deposed leader can no longer answer it (decision 444; master downtime doesn't count
    /// against workers) and one that never comes back is lost, its attempts with it. Returns
    /// how many workers were restored.
    ///
    /// # Errors
    ///
    /// [`CoreError::Db`] if the database fails.
    pub async fn restore(&mut self, now: Timestamp) -> Result<usize, CoreError> {
        let mut restored = 0;
        let takeover =
            SignedDuration::try_from(self.settings.takeover_wait).unwrap_or(SignedDuration::MAX);
        let heard = (self.steady)(now)
            .checked_add(takeover)
            .unwrap_or(Timestamp::MAX);
        // Every trigger fact this master doesn't have counts from here: what a deposed master
        // heard may still run until then (decision note 52).
        self.trigger_facts.set_floor(heard);
        for worker in self.db.workers().await? {
            if worker.state.is_gone() {
                continue;
            }
            self.db
                .set_worker_state(&worker.id, WorkerState::Disconnected, now)
                .await?;
            self.dispatcher.worker_away(&worker.id);
            self.connections.insert(
                worker.id,
                Connection {
                    incarnation: worker.incarnation,
                    newest: None,
                    schedr_version: worker.schedr_version,
                    heard,
                    persisted: now,
                    live: false,
                    secret_storages: None,
                    extensions: BTreeSet::new(),
                    watcher_hosts: Vec::new(),
                    usage_at: None,
                },
            );
            restored += 1;
        }
        // The jobs a previous master sent: their answers would come to it.
        self.db
            .connections_commands_lost("the master restarted before the answer came")
            .await?;
        Ok(restored)
    }

    /// A worker's last heartbeat and watcher hosts' writer (decision note 64), started on first
    /// use (on the runtime the core's messages are handled on).
    fn registry_writes(&mut self) -> &crate::registry_writes::RegistryWrites {
        let (db, every) = (&self.db, self.settings.registry_flush_interval);
        self.registry_writes
            .get_or_insert_with(|| crate::registry_writes::RegistryWrites::start(db.clone(), every))
    }

    /// Waits until a worker's last heartbeat and watcher hosts handed over so far have had a
    /// write (decision note 64).
    pub async fn registry_flushed(&mut self) {
        self.registry_writes().clone().flushed().await;
    }

    /// Extensions' reports' queue (decision 521), its writer started on first use (on the
    /// runtime the core's messages are handled on).
    fn extension_reports(&mut self) -> &crate::extension_reports::ExtensionReports {
        let settings = crate::extension_reports::ReportSettings {
            records: self.settings.worker_report.records,
            events_kept: self.settings.samples.events_kept,
            ..self.settings.extension_reports
        };
        let (db, metrics) = (&self.db, &self.metrics);
        self.extension_reports.get_or_insert_with(|| {
            crate::extension_reports::ExtensionReports::start(db.clone(), settings, metrics.clone())
        })
    }

    /// Publishes the timeline lines this round noted (M5.3k): called as the core's lock is let
    /// go, when every write of the round has committed or been undone with its lines. The
    /// writer starts at the first (on the runtime the core runs on).
    pub fn publish_timeline(&mut self) {
        let lines = self.dispatcher.take_timeline();
        if lines.is_empty() {
            return;
        }
        let (db, settings) = (&self.db, self.settings.timeline);
        self.timeline
            .get_or_insert_with(|| crate::timeline::Timeline::start(db.clone(), settings))
            .publish(lines);
    }

    /// Waits until the extensions' reports handed over so far are written (or dropped).
    pub async fn extension_reports_flushed(&mut self) {
        self.extension_reports().clone().flushed().await;
    }

    /// The most a round assigns (`ASSIGNMENTS_PER_ROUND`).
    #[must_use]
    pub const fn assignments_per_round(&self) -> usize {
        self.settings.rounds.assignments
    }

    /// Binds each message to its worker's stream current now (none: one no stream has), so it
    /// is sent there or nowhere.
    fn bind_to_streams(&self, outgoing: &mut [Outgoing]) {
        let sessions = self.sessions.sessions();
        for message in outgoing.iter_mut().filter(|m| m.stream.is_none()) {
            // Stream IDs start at 1: 0 is none's.
            message.stream = Some(sessions.current(&message.worker_id).map_or(0, |s| s.id()));
        }
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}
