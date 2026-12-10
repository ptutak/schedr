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

/// A turn's `Started`s and `Finished`s, each kind in its order (M4B.3): stored together by
/// [`MasterCore::handle_group`].
#[derive(Debug, Default)]
pub struct Group {
    /// Its `Started`s, stored first.
    pub started: Vec<pb::Started>,
    /// Its `Finished`s, after them.
    pub finished: Vec<pb::Finished>,
}

impl Group {
    /// Whether it holds nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.started.is_empty() && self.finished.is_empty()
    }

    /// Its messages, `Started`s first, to be handled one by one.
    #[must_use]
    pub fn into_messages(self) -> Vec<worker_message::Message> {
        self.started
            .into_iter()
            .map(worker_message::Message::Started)
            .chain(
                self.finished
                    .into_iter()
                    .map(worker_message::Message::Finished),
            )
            .collect()
    }

    fn attempt_ids(&self) -> impl Iterator<Item = &str> {
        self.started
            .iter()
            .map(|s| s.attempt_id.as_str())
            .chain(self.finished.iter().map(|f| f.attempt_id.as_str()))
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
    pub const fn is_query_timeout(&self) -> bool {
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

/// Whether a `Started` of `hold` cut off at its commit stored what it was for (decision 535;
/// agy's sixth review of B304): nothing to store for a hold that isn't the attempt's current one;
/// the current one started, and a moved cleanup's no longer waiting to be started.
fn start_landed(
    hold: &HoldId,
) -> impl Fn(Option<&schedr_db::attempts::StoredAttempt>) -> bool + '_ {
    move |attempt| attempt.is_some_and(|a| a.hold() != *hold || (a.started && !a.moving))
}

/// Whether a `Rejected` of `hold` from `worker_id` cut off at its commit stored what it was for
/// (agy's sixth review of B304): an assignment undone is deleted; a moved cleanup's waits again,
/// no longer this worker's; nothing to store for a hold that isn't the current one.
fn refusal_landed<'a>(
    worker_id: &'a str,
    hold: &'a HoldId,
) -> impl Fn(Option<&schedr_db::attempts::StoredAttempt>) -> bool + 'a {
    move |attempt| attempt.is_none_or(|a| a.hold() != *hold || a.worker_id != worker_id)
}

/// Whether a `TaskEnded` cut off at its commit stored what it was for: the result kept, or the
/// attempt over (nothing to keep it for).
fn result_landed(attempt: Option<&schedr_db::attempts::StoredAttempt>) -> bool {
    attempt.is_none_or(|a| a.result_kept || a.status.is_some())
}

/// A `Finished` whose result the database refused, as the attempt's failure: kind
/// `result_not_stored` (not retried: the same result would be refused again), what ran kept.
fn not_stored(finished: &pb::Finished, error: &CoreError) -> pb::Finished {
    pb::Finished {
        attempt_id: finished.attempt_id.clone(),
        status: pb::AttemptStatus::Failed.into(),
        exit_code: finished.exit_code,
        signal: finished.signal,
        output_json: Vec::new(),
        outcome: String::new(),
        duration_ms: finished.duration_ms,
        peak_memory_bytes: finished.peak_memory_bytes,
        error_kind: "result_not_stored".to_owned(),
        error_summary_json: ErrorSummary::json(
            "ResultNotStored",
            &format!("the result couldn't be stored: {error}"),
        )
        .into_bytes(),
        // The worker's text, kept, must not be refused again (B127): Postgres stores no NUL.
        code_hash: finished.code_hash.replace('\0', "\u{fffd}"),
        usage: finished.usage,
        core_dumped: finished.core_dumped,
        cleanup: finished.cleanup.clone(),
        wait_step: finished.wait_step,
        struck: finished.struck,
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

/// What has arrived from workers before the master handled it (cheap to clone; clones share
/// it). A stream's reader records each message as it is read, before the message waits for the
/// master's lock, so a busy master doesn't count its own delay against workers:
/// - when each worker's latest message arrived: the lease counts from it, so a master stuck in
///   a slow write doesn't declare workers lost whose messages keep arriving (B6);
/// - which attempts' `Started` (or `Finished`) arrived and wait to be handled: they aren't
///   taken back as never started (B11);
/// - on each worker's current stream, which number each assignment went out with, and the
///   latest of the master's messages a message from it said it had handled (B240): an
///   assignment it had handled without a `Started` before never started there.
#[derive(Debug, Clone, Default)]
pub struct Arrivals(Arc<std::sync::Mutex<Arrived>>);

#[derive(Debug, Default)]
struct Arrived {
    last: BTreeMap<String, Timestamp>,
    /// Attempts whose start arrived and waits to be handled, each with the worker it came
    /// from: one worker's message neither stands for nor clears another's (decision 520,
    /// agy's review of M5.2i14).
    started: BTreeSet<(String, String)>,
    /// Each worker's current stream, as numbered (B240).
    streams: BTreeMap<String, StreamRead>,
    /// The last stream's ID handed out.
    last_stream: u64,
    /// Assignments the master never sent (no stream, or one full or closed), with the worker
    /// they were for: surely never started there (Grok's review of B240).
    unsent: BTreeMap<String, String>,
    /// Each worker's `Register`s waiting for the lock: the latest one's arrival, and how many
    /// wait (B267).
    registering: BTreeMap<String, (Timestamp, usize)>,
    /// The attempts those `Register`s' journals report running, with their worker, and how many
    /// of them report each (B50: none taken back for want of a `Started` while one waits).
    /// Apart from [`Self::started`]: a refused or left one takes its own away, never a stream's
    /// report of the same start (agy's third review of M5.3g).
    registering_starts: BTreeMap<(String, String), usize>,
    /// Trigger assignments the master never sent (no stream, or one full or closed), with the
    /// worker they were for: never started there (decision note 53).
    triggers_unsent: BTreeMap<String, String>,
    /// Set when a stream's word may let a trigger run go (a cancel handled, a report leaving a
    /// run out): the round wakes the trigger loop ([`Arrivals::take_trigger_news`]).
    trigger_news: bool,
}

/// A worker's connection as it was before a registration ([`MasterCore::before_registration`]),
/// if it had one: what an undone registration puts back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BeforeRegistration(Option<Connection>);

/// A worker's `Register` waiting for the lock ([`Arrivals::registering`]): handled once dropped,
/// the starts its journal reports going with it unless [kept](Self::keep).
#[derive(Debug)]
pub struct Registering {
    arrivals: Arrivals,
    worker_id: String,
    starts: Vec<String>,
}

impl Registering {
    /// Its journal's starts kept past it, as a stream's: it failed half-way (the database) or
    /// its worker left with no stream live, and the worker's next try reports the same journal;
    /// nothing else protects those attempts meanwhile. Its registration or loss forgets them.
    pub fn keep(&self) {
        let mut inner = self.arrivals.inner();
        for attempt_id in &self.starts {
            inner
                .started
                .insert((attempt_id.clone(), self.worker_id.clone()));
        }
    }
}

impl Drop for Registering {
    fn drop(&mut self) {
        let mut inner = self.arrivals.inner();
        if let Some(waiting) = inner.registering.get_mut(&self.worker_id) {
            waiting.1 -= 1;
            if waiting.1 == 0 {
                inner.registering.remove(&self.worker_id);
            }
        }
        for attempt_id in &self.starts {
            let key = (attempt_id.clone(), self.worker_id.clone());
            if let Some(count) = inner.registering_starts.get_mut(&key) {
                *count -= 1;
                if *count == 0 {
                    inner.registering_starts.remove(&key);
                }
            }
        }
    }
}

/// What is known of a worker's current stream's numbering (B240).
#[derive(Debug, Default)]
struct StreamRead {
    id: u64,
    /// The highest `MasterClock.sequence` a message from the worker said it had handled.
    read: u64,
    /// The highest `MasterClock.sequence` a message from the worker said it had processed,
    /// assignments it holds unstarted included (`WorkerClock.handled_sequence`, decision note 53):
    /// what a trigger's message needs, never held.
    processed: u64,
    /// The highest it said it had received, processed or not (`WorkerClock.heard_sequence`).
    received: u64,
    /// The number each assignment sent on it went out with, until it is heard starting or
    /// refusing it, or the stream is replaced. (One the master expires stays: few, gone with
    /// the stream.)
    assigned: BTreeMap<String, u64>,
    /// Per trigger run, the numbers its messages went out with on it (decision note 53).
    triggers: BTreeMap<String, stream_read::TriggerSent>,
    /// Its latest heartbeat's report: what the worker had handled when it sent it, and the
    /// triggers it listed.
    report: Option<(u64, BTreeSet<String>)>,
    /// `TriggerStopped`s read on it and not handled yet, per instance: a report leaving a run
    /// out settles nothing while its stop waits.
    stops: BTreeMap<String, usize>,
}

impl Arrivals {
    fn inner(&self) -> std::sync::MutexGuard<'_, Arrived> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// A message from `worker_id` arrived `at`.
    pub fn arrived(&self, worker_id: &str, at: Timestamp) {
        let mut inner = self.inner();
        let last = inner.last.entry(worker_id.to_owned()).or_insert(at);
        *last = (*last).max(at);
    }

    /// When `worker_id`'s current stream's latest message arrived, a registration waiting not
    /// counted (it is a newer process's, perhaps).
    #[must_use]
    pub fn last_arrived(&self, worker_id: &str) -> Option<Timestamp> {
        self.inner().last.get(worker_id).copied()
    }

    /// When the latest message from `worker_id` arrived, if one has since it was forgotten, or
    /// a `Register` of its that still waits for the lock (B267).
    #[must_use]
    pub fn last(&self, worker_id: &str) -> Option<Timestamp> {
        let inner = self.inner();
        let waiting = inner.registering.get(worker_id).map(|(at, _)| *at);
        inner.last.get(worker_id).copied().max(waiting)
    }

    /// How many of `worker_id`'s `Register`s wait, for tests: one handled has let go of its starts.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn registrations_waiting(&self, worker_id: &str) -> usize {
        self.inner()
            .registering
            .get(worker_id)
            .map_or(0, |(_, count)| *count)
    }

    /// A `Register` from `worker_id` arrived `at`: a sign of life while it waits for the lock
    /// (B6: a reconnect during a stall), until the returned guard is dropped, once it is
    /// handled. Not after: a refused one (its worker's old stream still live) would renew that
    /// stream's lease with every try, and the worker be refused forever (B267). An accepted
    /// one is heard by its registration.
    #[must_use]
    pub fn registering(&self, worker_id: &str, at: Timestamp, starts: Vec<String>) -> Registering {
        let mut inner = self.inner();
        let waiting = inner
            .registering
            .entry(worker_id.to_owned())
            .or_insert((at, 0));
        waiting.0 = waiting.0.max(at);
        waiting.1 += 1;
        for attempt_id in &starts {
            *inner
                .registering_starts
                .entry((attempt_id.clone(), worker_id.to_owned()))
                .or_insert(0) += 1;
        }
        Registering {
            arrivals: self.clone(),
            worker_id: worker_id.to_owned(),
            starts,
        }
    }

    /// The ID of `worker_id`'s latest stream (its last registration's), until it is forgotten.
    #[must_use]
    pub fn latest_stream(&self, worker_id: &str) -> Option<u64> {
        self.inner().streams.get(worker_id).map(|read| read.id)
    }

    /// Forgets `worker_id` (it is gone), and the starts of its that wait: their messages won't
    /// be handled any more.
    pub fn forget(&self, worker_id: &str) {
        let mut inner = self.inner();
        inner.last.remove(worker_id);
        inner.started.retain(|(_, worker)| worker != worker_id);
        inner.streams.remove(worker_id);
        inner.unsent.retain(|_, worker| worker != worker_id);
    }

    /// `worker_id` has a new stream (it registered): its ID; what was known of its earlier
    /// stream's numbering is forgotten (B240), and its unsent assignments: its registration,
    /// just before, has taken back or kept each (so the map doesn't grow on a long-lived worker).
    #[must_use]
    pub fn new_stream(&self, worker_id: &str) -> u64 {
        let mut inner = self.inner();
        inner.unsent.retain(|_, worker| worker != worker_id);
        inner.last_stream += 1;
        let id = inner.last_stream;
        inner.streams.insert(
            worker_id.to_owned(),
            StreamRead {
                id,
                ..StreamRead::default()
            },
        );
        id
    }

    /// `worker_id` registered: its new stream's ID, as [`Self::new_stream`], with the starts
    /// its earlier streams reported forgotten, as [`Self::forget_starts`] (its journal is the
    /// whole truth now), under one lock: an older stream's reader records for the latest stream
    /// only, so nothing it brings lands in between (agy's second review of M5.3g).
    #[must_use]
    pub fn registered(&self, worker_id: &str) -> u64 {
        let mut inner = self.inner();
        inner.started.retain(|(_, worker)| worker != worker_id);
        inner.unsent.retain(|_, worker| worker != worker_id);
        inner.last_stream += 1;
        let id = inner.last_stream;
        inner.streams.insert(
            worker_id.to_owned(),
            StreamRead {
                id,
                ..StreamRead::default()
            },
        );
        id
    }

    /// Whether `stream` is `worker_id`'s latest registered stream: what an older one's reader
    /// still brings counts for nothing.
    fn current(inner: &Arrived, worker_id: &str, stream: u64) -> bool {
        inner
            .streams
            .get(worker_id)
            .is_some_and(|read| read.id == stream)
    }

    /// As [`Self::arrived`], for a message read on `worker_id`'s stream `stream`: only its
    /// latest registered stream's counts. Whether it did.
    #[must_use]
    pub fn arrived_on(&self, worker_id: &str, stream: u64, at: Timestamp) -> bool {
        let mut inner = self.inner();
        if !Self::current(&inner, worker_id, stream) {
            return false;
        }
        let last = inner.last.entry(worker_id.to_owned()).or_insert(at);
        *last = (*last).max(at);
        true
    }

    /// As [`Self::start_arrived`], for stream `stream`: only its latest registered stream's.
    pub fn start_arrived_on(&self, worker_id: &str, stream: u64, hold: &HoldId) {
        let attempt_id = &hold.to_string();
        let mut inner = self.inner();
        if Self::current(&inner, worker_id, stream) {
            inner
                .started
                .insert((attempt_id.to_owned(), worker_id.to_owned()));
        }
    }

    /// As [`Self::start_handled`], for stream `stream`: a later stream's start of the same
    /// attempt stays.
    pub fn start_handled_on(&self, worker_id: &str, stream: u64, hold: &HoldId) {
        let attempt_id = &hold.to_string();
        let mut inner = self.inner();
        if Self::current(&inner, worker_id, stream) {
            inner
                .started
                .remove(&(attempt_id.to_owned(), worker_id.to_owned()));
        }
    }

    /// `attempt_id`'s assignment went out as message `number` of `worker_id`'s stream `stream`.
    pub fn assigned(&self, worker_id: &str, stream: u64, hold: &HoldId, number: u64) {
        let attempt_id = &hold.to_string();
        let mut inner = self.inner();
        inner.unsent.remove(attempt_id);
        if let Some(read) = inner.streams.get_mut(worker_id)
            && read.id == stream
        {
            read.assigned.insert(attempt_id.to_owned(), number);
        }
    }

    /// `attempt_id`'s assignment to `worker_id` was never sent: no stream to it, or one full
    /// or closed (Grok's review of B240). It never started there.
    pub fn unsent(&self, worker_id: &str, hold: &HoldId) {
        let attempt_id = &hold.to_string();
        self.inner()
            .unsent
            .insert(attempt_id.to_owned(), worker_id.to_owned());
    }

    /// A message of `worker_id`'s stream `stream` said it had handled the master's messages up
    /// to `number`, those it holds unstarted aside (`WorkerClock`'s settled number, B240).
    pub fn read(&self, worker_id: &str, stream: u64, number: u64) {
        if let Some(read) = self.inner().streams.get_mut(worker_id)
            && read.id == stream
        {
            read.read = read.read.max(number);
        }
    }

    /// `worker_id` started or refused `attempt_id`, as heard: its assignment's number isn't
    /// needed any more.
    pub fn answered(&self, worker_id: &str, hold: &HoldId) {
        let attempt_id = &hold.to_string();
        if let Some(read) = self.inner().streams.get_mut(worker_id) {
            read.assigned.remove(attempt_id);
        }
    }

    /// As [`Self::answered`], heard on `worker_id`'s stream `stream`: only its latest
    /// registered stream's assignments (agy's third review of M5.3g: an older stream's answer
    /// erased a newer stream's assignment of the same attempt, a moved cleanup's).
    pub fn answered_on(&self, worker_id: &str, stream: u64, hold: &HoldId) {
        let attempt_id = &hold.to_string();
        if let Some(read) = self.inner().streams.get_mut(worker_id)
            && read.id == stream
        {
            read.assigned.remove(attempt_id);
        }
    }

    /// Whether `worker_id` surely never started `attempt_id`: a message from it said it had
    /// handled the assignment's message, and no start of it has arrived. What a worker sends
    /// while handling an assignment (`Started`, `Rejected`) is queued before anything naming
    /// it, so a start would have arrived first (B240). Not known (another stream, a message
    /// not heard, an older worker): `false`, it may run there.
    #[must_use]
    pub fn never_started(&self, worker_id: &str, hold: &HoldId) -> bool {
        let attempt_id = &hold.to_string();
        let inner = self.inner();
        let key = (attempt_id.to_owned(), worker_id.to_owned());
        !inner.started.contains(&key)
            && !inner.registering_starts.contains_key(&key)
            && (inner.unsent.get(attempt_id).is_some_and(|w| w == worker_id)
                || inner.streams.get(worker_id).is_some_and(|read| {
                    read.assigned
                        .get(attempt_id)
                        .is_some_and(|number| *number <= read.read)
                }))
    }

    /// A `Started` or `Finished` for `attempt_id` arrived from `worker_id`: the attempt started.
    pub fn start_arrived(&self, worker_id: &str, hold: &HoldId) {
        let _ = self.start_known(worker_id, hold);
    }

    /// As [`Self::start_arrived`]; returns whether the start wasn't known already.
    #[must_use]
    pub fn start_known(&self, worker_id: &str, hold: &HoldId) -> bool {
        let attempt_id = &hold.to_string();
        self.inner()
            .started
            .insert((attempt_id.to_owned(), worker_id.to_owned()))
    }

    /// Whether a `Started` or `Finished` for `attempt_id` arrived and isn't handled yet.
    #[must_use]
    pub fn start_waiting(&self, hold: &HoldId) -> bool {
        let attempt_id = &hold.to_string();
        let inner = self.inner();
        let from = (attempt_id.to_owned(), String::new());
        inner
            .started
            .range(from.clone()..)
            .next()
            .is_some_and(|(attempt, _)| attempt == attempt_id)
            || inner
                .registering_starts
                .range(from..)
                .next()
                .is_some_and(|((attempt, _), _)| attempt == attempt_id)
    }

    /// Forgets the starts of `worker_id`'s that wait: it registered, and its journal is what
    /// stands now.
    pub fn forget_starts(&self, worker_id: &str) {
        self.inner()
            .started
            .retain(|(_, worker)| worker != worker_id);
    }

    /// `worker_id`'s message about `attempt_id`'s start was handled (or failed to be).
    pub fn start_handled(&self, worker_id: &str, hold: &HoldId) {
        let attempt_id = &hold.to_string();
        self.inner()
            .started
            .remove(&(attempt_id.to_owned(), worker_id.to_owned()));
    }
}

/// A part of a round, in the order a round runs them (`master_round_part_seconds`). The service
/// takes the core's lock for each on its own (decision 469).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundPart {
    /// Commands applied, and their follow-ups (drains, resumes).
    Commands,
    /// The scheduler's pass: runs created.
    Scheduler,
    /// Triggers given, moved or stopped.
    Triggers,
    /// Runs prepared, due retries queued.
    Prepare,
    /// Assignments expired, replaced incarnations' attempts ended.
    Expire,
    /// Cleanups, chained runs and assignments.
    Assign,
    /// Parse jobs past their time given again, lost workers forgotten.
    Rest,
}

impl RoundPart {
    /// Every part, in a round's order.
    pub const ALL: [Self; 7] = [
        Self::Commands,
        Self::Scheduler,
        Self::Triggers,
        Self::Prepare,
        Self::Expire,
        Self::Assign,
        Self::Rest,
    ];

    /// Its `part` label.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Commands => "commands",
            Self::Scheduler => "scheduler",
            Self::Triggers => "triggers",
            Self::Prepare => "prepare",
            Self::Expire => "expire",
            Self::Assign => "assign",
            Self::Rest => "rest",
        }
    }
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

    /// What `worker_id`'s connection was before a registration ([`Self::register`] changes
    /// it): what [`Self::registration_undone`] puts back.
    #[must_use]
    pub fn before_registration(&self, worker_id: &str) -> BeforeRegistration {
        BeforeRegistration(self.connections.get(worker_id).cloned())
    }

    /// The one undo of a registration (M5.3i), whichever way it failed: half-way at the
    /// database, accepted but the master no longer leading, or closing before its session was
    /// put in place. The worker not live, at the dispatcher and in its sessions too, nothing
    /// assigned to a stream that isn't there; its connection put back as it was (agy's review of
    /// M5.3i: keeping the new incarnation erased the old one's number, so a held older `Register`
    /// of it was accepted), not live. A worker it didn't know stays as the registration left it:
    /// unknown before the database's write (the registration records the connection only after
    /// it), known and not live after it, so its lease ends it. Memory only: the database's word
    /// is the next leader's.
    pub fn registration_undone(&mut self, worker_id: &str, before: &BeforeRegistration) {
        self.not_live(worker_id);
        match &before.0 {
            Some(connection) => {
                self.connections.insert(
                    worker_id.to_owned(),
                    Connection {
                        live: false,
                        ..connection.clone()
                    },
                );
            }
            None => {
                if let Some(connection) = self.connections.get_mut(worker_id) {
                    connection.newest = None;
                }
            }
        }
    }

    /// The one way a worker's connection goes not live: the core, the dispatcher and its
    /// session together (agy's sixth review of M5.3g: a third place left the worker connected
    /// at the dispatcher, rounds picking a worker with no stream; M5.3i). Whether it was live.
    /// Memory only.
    fn not_live(&mut self, worker_id: &str) -> bool {
        let was = self
            .connections
            .get_mut(worker_id)
            .is_some_and(|connection| std::mem::replace(&mut connection.live, false));
        self.dispatcher.worker_disconnected(worker_id);
        // Its session too: a worker not live has none (M5.3i).
        self.sessions.remove(worker_id, None);
        was
    }

    /// Whether this master knows `worker_id` (registered, or read back): only then does its
    /// loss forget what was kept for it.
    #[must_use]
    pub fn knows(&self, worker_id: &str) -> bool {
        self.connections.contains_key(worker_id)
    }

    /// Why `register` is refused whatever the worker's streams (its protocol, its ID, its size, or
    /// a connection no newer than its incarnation's: decision 525).
    ///
    /// # Errors
    ///
    /// [`CoreError::Refused`] with the reason.
    pub fn check(&self, register: &pb::Register) -> Result<(), CoreError> {
        check_worker_version(PROTOCOL_VERSION, register.protocol)
            .map_err(|e| CoreError::Refused(e.to_string()))?;
        if register.worker_id.is_empty() {
            return Err(CoreError::Refused(
                "the worker sent no worker ID".to_owned(),
            ));
        }
        if let Some(why) = self.settings.worker_report.oversized(register) {
            return Err(CoreError::Refused(why));
        }
        if let Some(why) = self.stale(register) {
            return Err(CoreError::Refused(why));
        }
        Ok(())
    }

    /// Whether `register` is a newer connection of the incarnation whose stream is live, to replace
    /// it (decision 525, B301: an old stream whose end never reached the master).
    #[must_use]
    pub fn replaces(&self, register: &pb::Register) -> bool {
        self.connections
            .get(&register.worker_id)
            .is_some_and(|known| {
                known.live
                    && known.incarnation == register.incarnation_id
                    && known.newest.is_some_and(|n| register.connection > n)
            })
    }

    /// Why `register` is refused as no newer than what its incarnation registered (decision 525,
    /// B302: a `Register` held on its way, its journal older, taken as the truth).
    fn stale(&self, register: &pb::Register) -> Option<String> {
        let known = self.connections.get(&register.worker_id)?;
        let registered = known.newest?;
        (known.incarnation == register.incarnation_id && register.connection <= registered).then(|| {
            format!(
                "connection {} of worker `{}` is no newer than its connection {registered}, already \
                 registered: a registration held on its way, or a worker older than protocol 2.3, \
                 which numbers none (upgrade the workers with the master)",
                register.connection, register.worker_id
            )
        })
    }

    /// Whether a worker has a live stream.
    #[must_use]
    pub fn is_live(&self, worker_id: &str) -> bool {
        self.connections.get(worker_id).is_some_and(|c| c.live)
    }

    /// A worker registers (the first message on its stream). Returns `Registered`, with a
    /// decision per journal entry, and the parse jobs for its roots.
    ///
    /// # Errors
    ///
    /// [`CoreError::Refused`] for an incompatible protocol version or a worker ID that already
    /// has a live stream; [`CoreError::Db`] / [`CoreError::Dispatch`] if the database fails.
    pub async fn register(
        &mut self,
        register: &pb::Register,
        now: Timestamp,
    ) -> Result<(pb::Registered, Vec<Outgoing>), CoreError> {
        self.check(register)?;
        let worker_id = register.worker_id.as_str();
        if self.is_live(worker_id) && !self.replaces(register) {
            return Err(CoreError::Refused(format!(
                "worker `{worker_id}` already has a live stream"
            )));
        }
        // What its connection was, put back if this fails half-way (agy's review of M5.3g: a
        // failed first registration locked a worker sending no number out).
        let before = self.before_registration(worker_id);
        let accepted = match self.accept(register, now).await {
            Ok((registered, mut outgoing)) => {
                // Its report settles only its own process's runs (agy's tenth review of M5.3j:
                // each run records its incarnation).
                let process = (worker_id, register.incarnation_id.as_str());
                let reported = &register.running_triggers[..];
                let triggers = self.triggers_on_register(process, reported, now).await;
                triggers.map(|triggers| {
                    outgoing.extend(triggers);
                    (registered, outgoing)
                })
            }
            Err(error) => Err(error),
        };
        if accepted.is_err() {
            // A registration that failed half-way (the database) leaves no live stream behind:
            // the worker's next attempt is accepted, or its lease runs out.
            self.registration_undone(worker_id, &before);
        }
        accepted
    }

    /// Records the registering worker's node for the Deployments page: this master (the lease's
    /// holder it writes as), the worker's process and its configuration, masked again here
    /// (it came from the worker; one that isn't JSON isn't kept).
    async fn record_node(&self, register: &pb::Register) -> Result<(), CoreError> {
        let config = if register.config_json.is_empty() {
            None
        } else {
            match serde_json::from_str::<serde_json::Value>(&register.config_json) {
                Ok(mut config) => {
                    schedr_config::masked::mask(&mut config);
                    Some(config)
                }
                Err(error) => {
                    tracing::warn!(
                        worker_id = register.worker_id,
                        %error,
                        "the worker's configuration isn't JSON; not shown"
                    );
                    None
                }
            }
        };
        let process_id = Some(register.process_id.as_str()).filter(|id| !id.is_empty());
        self.db
            .set_worker_node(
                &register.worker_id,
                self.db.fenced_as(),
                process_id,
                config.as_ref(),
            )
            .await?;
        Ok(())
    }

    /// A worker came back as a new incarnation: its unreported attempts end lost once the old
    /// one's lease is over (decision 443); its jobs are lost now.
    async fn incarnation_replaced(
        &mut self,
        register: &pb::Register,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let worker_id = register.worker_id.as_str();
        let reported = register
            .journal
            .iter()
            .map(|entry| entry.attempt_id.as_str())
            .collect();
        let ended = self
            .dispatcher
            .incarnation_replaced(worker_id, &reported, now)
            .await?;
        tracing::warn!(
            worker_id,
            unreported = ended,
            "worker restarted (a new incarnation): the attempts it doesn't report end lost once \
             the old one's lease is over (possibly out of memory)"
        );
        // The old incarnation's jobs: none will answer.
        self.connection_jobs_lost(
            worker_id,
            &format!("worker `{worker_id}` restarted before answering"),
        )
        .await
    }

    /// What a registering worker left open here from before: a replaced incarnation's, or the
    /// same process's (or one with nothing open here), whose journal decides what it never
    /// started (B240).
    async fn reconcile(
        &mut self,
        register: &pb::Register,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let worker_id = register.worker_id.as_str();
        let replaced = self
            .connections
            .get(worker_id)
            .is_some_and(|known| known.incarnation != register.incarnation_id);
        if replaced {
            return self.incarnation_replaced(register, now).await;
        }
        let reported = register
            .journal
            .iter()
            .map(|entry| entry.attempt_id.as_str())
            .collect();
        self.dispatcher
            .unreported_unstarted(worker_id, &reported)
            .await?;
        Ok(())
    }

    /// Accepts a registration that passed the checks: reconciles a replaced incarnation,
    /// records the worker, and decides on its journal.
    async fn accept(
        &mut self,
        register: &pb::Register,
        now: Timestamp,
    ) -> Result<(pb::Registered, Vec<Outgoing>), CoreError> {
        let worker_id = register.worker_id.as_str();
        self.reconcile(register, now).await?;
        let protocol = register
            .protocol
            .as_ref()
            .map(|p| format!("{}.{}", p.major, p.minor))
            .unwrap_or_default();
        // The queues it serves, as stored and shown: none configured is `default`.
        let queues = if register.queues.is_empty() {
            vec![crate::workers::DEFAULT_QUEUE.to_owned()]
        } else {
            register.queues.clone()
        };
        self.db
            .register_worker(
                &WorkerRegistration {
                    id: worker_id,
                    incarnation: &register.incarnation_id,
                    protocol_version: &protocol,
                    schedr_version: &register.schedr_version,
                    queues: &queues,
                    slots: register.slots,
                    watcher_slots: register.watcher_slots,
                    log_endpoint: &register.log_endpoint,
                },
                now,
            )
            .await?;
        // Only once its row is written: failing before, a worker this master didn't know stays
        // unknown (agy's review of M5.3i), nothing kept for it that nothing would forget.
        self.connect(register, now);
        self.record_node(register).await?;
        self.dispatcher
            .register(
                worker_id,
                &register.incarnation_id,
                &register.queues,
                register.slots,
                now,
            )
            .await?;
        self.dispatcher
            .set_watcher_slots(worker_id, register.watcher_slots);
        self.dispatcher
            .set_extensions(worker_id, offered_extensions(register));
        self.dispatcher
            .set_queue_depth(worker_id, register.queue_depth);
        // Failing, discovery's memory goes back as it was: the worker registers again with the
        // same reports, and a switch among them is seen again (B91).
        let memory = self.discovery.memory();
        let reported = self.report_roots(register, now).await;
        if reported.is_err() {
            self.discovery.restore(memory);
            self.sync_code();
        }
        let mut outgoing = reported?;
        let reported: Vec<String> = register
            .journal
            .iter()
            .map(|entry| entry.attempt_id.clone())
            .collect();
        self.dispatcher.reported(worker_id, &reported).await?;
        let mut decisions = Vec::with_capacity(register.journal.len());
        for entry in &register.journal {
            let (decision, cleanup_from, cancel) =
                self.journal_decision(worker_id, entry, now).await?;
            decisions.push(pb::JournalDecision {
                attempt_id: entry.attempt_id.clone(),
                decision: decision.into(),
                cleanup_from,
            });
            outgoing.extend(cancel);
        }
        let registered = pb::Registered {
            timing: Some(pb::Timing {
                heartbeat_interval_ms: millis(self.settings.heartbeat_interval),
                lease_timeout_ms: millis(self.settings.lease_timeout),
                cancel_grace_ms: millis(self.settings.cancel_grace),
            }),
            decisions,
            max_message_size: u64::try_from(self.settings.max_message_size).unwrap_or(u64::MAX),
            script_uses: root_uses(&self.script_uses_at(now)),
            // Read by `report_roots` just above (DN33).
            drained: self
                .dispatcher
                .workers()
                .get(&register.worker_id)
                .is_some_and(|worker| worker.drained),
        };
        Ok((registered, outgoing))
    }

    /// A worker is draining: its parsing moves to the others.
    async fn worker_draining(
        &mut self,
        worker_id: &str,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        self.dispatcher.draining(worker_id);
        self.db
            .set_worker_state(worker_id, WorkerState::Draining, now)
            .await?;
        let moved = self.discovery.stop_parsing(worker_id, now);
        Ok(moved.into_iter().map(assign_parse).collect())
    }

    /// A task's process ended and its cleanup starts: the result is kept for a worker lost
    /// meanwhile (decision 229); `Finished` settles the attempt otherwise.
    async fn task_ended(
        &mut self,
        in_round: &InRound,
        worker_id: &str,
        ended: pb::TaskEnded,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let Some(result) = ended.result else {
            return Ok(());
        };
        let (db, memory) = (self.db.clone(), self.dispatcher.memory());
        let id = result.attempt_id.as_str();
        let handled = Box::pin(
            db.atomically(
                self.dispatcher
                    .task_ended(in_round, worker_id, &result, now),
            ),
        )
        .await;
        self.settle(handled, memory, id, result_landed).await?;
        Ok(())
    }

    /// Any message is a sign of life.
    fn heard_from(&mut self, worker_id: &str, now: Timestamp) {
        let heartbeat = SignedDuration::try_from(self.settings.heartbeat_interval)
            .unwrap_or(SignedDuration::MAX);
        let steady = (self.steady)(now);
        if let Some(connection) = self.connections.get_mut(worker_id) {
            connection.heard = steady;
            if now.duration_since(connection.persisted) >= heartbeat {
                connection.persisted = now;
                // A sign of life in the registry is for people: handed to its writer, never
                // waited on under the lock (decision note 64).
                self.registry_writes().seen(worker_id, now);
            }
        }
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

    /// What a worker uses, by part (decision 463), written at most once every [`USAGE_EVERY`]:
    /// for people, a failed write logged (the next heartbeat writes it).
    async fn heard_of_usage(&mut self, worker_id: &str, usage: pb::WorkerUsage, now: Timestamp) {
        let Some(connection) = self.connections.get_mut(worker_id) else {
            return;
        };
        if connection
            .usage_at
            .is_some_and(|at| now.duration_since(at) < USAGE_EVERY)
        {
            return;
        }
        let Some(process) = usage.process else {
            return;
        };
        // Within the limits before anything keeps it (B183).
        let limits = self.settings.worker_report;
        let largest_tasks = limits
            .take(worker_id, "largest tasks", usage.largest_tasks)
            .into_iter()
            .map(|task| schedr_model::usage::TaskMemory {
                // The attempt, as its pages name it: a moved cleanup runs under its hold's ID
                // (decision 535; agy's sixth review of B304).
                attempt_id: limits.cut(HoldId::parse(&task.attempt_id).attempt().to_owned()),
                dag_id: limits.cut(task.dag_id),
                run_id: limits.cut(task.run_id),
                task_id: limits.cut(task.task_id),
                map_index: task.map_index,
                bytes: task.bytes,
            })
            .collect();
        let record = schedr_model::usage::WorkerUsage {
            process: schedr_model::usage::NodeUsage {
                resident_bytes: process.resident_bytes,
                // A worker's own figure: never a NaN or an infinity in the stored JSON.
                cpu_seconds: if process.cpu_seconds.is_finite() {
                    process.cpu_seconds.max(0.0)
                } else {
                    0.0
                },
                container_bytes: process.container_bytes,
                container_limit_bytes: process.container_limit_bytes,
            },
            fork_servers_bytes: usage.fork_servers_bytes,
            watcher_hosts_bytes: usage.watcher_hosts_bytes,
            services_bytes: usage.services_bytes,
            tasks_bytes: usage.tasks_bytes,
            largest_tasks,
        };
        // Housekeeping: nothing a trigger depends on (decision 486).
        match self
            .db
            .quietly(self.db.set_worker_usage(worker_id, &record, now))
            .await
        {
            Ok(()) => connection.usage_at = Some(now),
            Err(error) => tracing::warn!(worker_id, %error, "what the worker uses not recorded"),
        }
    }

    /// For people, like the last heartbeat: a failed write is logged, not the message's failure
    /// (the next heartbeat that differs from what was written writes it).
    fn heard_of_hosts(&mut self, worker_id: &str, hosts: Vec<pb::WatcherHost>) {
        let Some(connection) = self.connections.get_mut(worker_id) else {
            return;
        };
        // Within the limits before anything keeps it: the database and this cache (B183).
        let limits = self.settings.worker_report;
        let hosts: Vec<pb::WatcherHost> = limits
            .take(worker_id, "wait step hosts", hosts)
            .into_iter()
            .map(|host| pb::WatcherHost {
                code: limits.cut(host.code),
                ..host
            })
            .collect();
        if connection.watcher_hosts == hosts {
            return;
        }
        let records: Vec<WatcherHostRecord> = hosts
            .iter()
            .map(|host| WatcherHostRecord {
                code: host.code.clone(),
                wait_steps: host.wait_steps,
                threads: host.threads,
                tied_threads: host.tied_threads.min(host.threads),
                memory_bytes: host.memory_bytes,
                hosts_lost: host.hosts_lost,
            })
            .collect();
        // Handed to their writer (decision note 64), which tries a failed write again.
        connection.watcher_hosts = hosts;
        self.registry_writes().hosts(worker_id, records);
    }

    /// Handles an attempt registered.
    async fn handles_added(
        &mut self,
        worker_id: &str,
        added: &pb::HandlesAdded,
    ) -> Result<Vec<Outgoing>, CoreError> {
        match Box::pin(self.dispatcher.handles_added(worker_id, added)).await {
            // Refused for its data, it would end the stream on every reconnect.
            Err(error) if error.is_data_fault() => {
                tracing::error!(worker_id, %error, "handles the database refuses");
            }
            handled => handled?,
        }
        Ok(Vec::new())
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

    /// A worker's heartbeat: its watcher hosts, its extensions' figures and events (handed to
    /// their writer, never waited on: decision 521), its usage, its triggers.
    async fn heartbeat(
        &mut self,
        worker_id: &str,
        beat: pb::Heartbeat,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        self.heard_of_hosts(worker_id, beat.watcher_hosts);
        // Handed to their writer, never waited on (decision 521).
        if !beat.extension_figures_json.is_empty() {
            self.extension_reports()
                .offer(crate::extension_reports::Report::Figures {
                    worker_id: worker_id.to_owned(),
                    sent: beat.extension_figures_json,
                    now,
                });
        }
        if !beat.extension_events_json.is_empty() {
            self.extension_reports()
                .offer(crate::extension_reports::Report::Events {
                    worker_id: worker_id.to_owned(),
                    sent: beat.extension_events_json,
                    now,
                });
        }
        if let Some(usage) = beat.usage {
            self.heard_of_usage(worker_id, usage, now).await;
        }
        // Within the limits before anything keeps it (B183).
        let limits = self.settings.worker_report;
        let readies = limits
            .take(worker_id, "services", beat.services)
            .into_iter()
            .map(|service| (limits.cut(service.name), service.readies))
            .collect();
        self.dispatcher.report_services(worker_id, readies);
        let slots = self
            .dispatcher
            .workers()
            .get(worker_id)
            .map_or(0, |worker| worker.watcher_slots);
        let most = limits.triggers(slots);
        let running = take_up_to(worker_id, "running triggers", beat.running_triggers, most);
        let pokes = take_up_to(worker_id, "pokes", beat.pokes, most);
        self.heartbeat_triggers(worker_id, &running, &pokes, now)
            .await
    }

    /// A worker's warnings recorded, as many and as long as kept (B183).
    async fn worker_warnings(&self, worker_id: &str, reported: pb::Warnings) {
        let limits = self.settings.worker_report;
        let warnings: Vec<WorkerWarning> = limits
            .take(worker_id, "warnings", reported.warnings)
            .into_iter()
            .map(|w| WorkerWarning {
                kind: limits.cut(w.kind),
                interpreter: limits.cut(w.interpreter),
                message: limits.cut(w.message),
            })
            .collect();
        if let Err(error) = self.db.set_worker_warnings(worker_id, &warnings).await {
            tracing::warn!(worker_id, %error, "worker's warnings not recorded");
        }
    }

    /// A message on a registered worker's stream.
    ///
    /// # Errors
    ///
    /// [`CoreError::BadMessage`] for a message that doesn't fit (a second `Register`, unknown
    /// enum values), or a database failure.
    pub async fn handle(
        &mut self,
        worker_id: &str,
        message: worker_message::Message,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        self.handle_in(None, worker_id, message, now).await
    }

    /// [`Self::handle`], and in a round (`in_round`) also what moves runs forward: a result, a
    /// rejection, a task's end, a worker deregistering (M5.2cB, decision 505). Out of a round
    /// those are refused: the service queues them for the round.
    pub(super) async fn handle_in(
        &mut self,
        in_round: Option<&InRound>,
        worker_id: &str,
        message: worker_message::Message,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        self.heard_from(worker_id, now);
        Ok(match message {
            worker_message::Message::Register(_) => {
                return Err(CoreError::BadMessage {
                    worker_id: worker_id.to_owned(),
                    reason: "`Register` is only the first message".to_owned(),
                });
            }
            worker_message::Message::Heartbeat(beat) => {
                Box::pin(self.heartbeat(worker_id, beat, now)).await?
            }
            message @ (worker_message::Message::TriggerEvent(_)
            | worker_message::Message::TriggerPoked(_)
            | worker_message::Message::TriggerStopped(_)) => {
                self.trigger_message_alone(worker_id, message, now).await?
            }
            // For people, like the last heartbeat: a failed write is logged, not the message's
            // failure (the worker sends them again after its next registration).
            worker_message::Message::Warnings(reported) => {
                self.worker_warnings(worker_id, reported).await;
                Vec::new()
            }
            // A message's writes are one transaction: stored whole or not at all, with one
            // lease check and one commit (T1, 2.10b).
            worker_message::Message::CodeVersionChanged(changed) => match changed.root {
                Some(root) => self.code_version_changed(worker_id, &root, now).await?,
                None => Vec::new(),
            },
            // Rolled back, their changes to memory are put back too; a commit cut off is read
            // back first (D1): stored, memory stays as the message left it.
            worker_message::Message::Started(started) => {
                let (db, memory) = (self.db.clone(), self.dispatcher.memory());
                let handled =
                    Box::pin(db.atomically(self.dispatcher.started(worker_id, &started, now)))
                        .await;
                let id = started.attempt_id.as_str();
                let hold = HoldId::parse(id);
                let landed = start_landed(&hold);
                let settled = self.settle(handled, memory, id, landed).await;
                // Not stored, the start stays known in memory: the attempt runs, and isn't
                // taken back meanwhile; its `Finished` (or a reconnect's journal) settles it.
                if settled.is_ok() {
                    self.arrivals.start_handled(worker_id, &HoldId::parse(id));
                }
                match settled? {
                    Some(out) => out.into_iter().collect(),
                    None => Vec::new(),
                }
            }
            worker_message::Message::Rejected(rejected) => {
                let (db, memory) = (self.db.clone(), self.dispatcher.memory());
                let handled = Box::pin(db.atomically(self.dispatcher.rejected(
                    for_the_round(in_round, worker_id)?,
                    worker_id,
                    &rejected,
                    now,
                )))
                .await;
                let id = rejected.attempt_id.as_str();
                let hold = HoldId::parse(id);
                let landed = refusal_landed(worker_id, &hold);
                self.settle(handled, memory, id, landed).await?;
                Vec::new()
            }
            worker_message::Message::Finished(finished) => {
                let in_round = for_the_round(in_round, worker_id)?;
                self.finished_message(in_round, worker_id, &finished, now)
                    .await?
            }
            worker_message::Message::ApiCall(call) => self.api_call(worker_id, call, now).await?,
            worker_message::Message::CleanupStart(start) => {
                vec![self.cleanup_go(worker_id, start).await?]
            }
            worker_message::Message::HandlesAdded(added) => {
                self.handles_added(worker_id, &added).await?
            }
            // For people (decision 513), handed to their writer, never waited on (decision
            // 521): its owner checked as it is stored, an attempt ended meanwhile included.
            worker_message::Message::AttemptReported(reported) => {
                self.extension_reports()
                    .offer(crate::extension_reports::Report::Attempt {
                        worker_id: worker_id.to_owned(),
                        reported,
                    });
                Vec::new()
            }
            worker_message::Message::TaskEnded(ended) => {
                self.task_ended(for_the_round(in_round, worker_id)?, worker_id, ended, now)
                    .await?;
                Vec::new()
            }
            worker_message::Message::Draining(_) => self.worker_draining(worker_id, now).await?,
            worker_message::Message::Deregister(_) => {
                self.deregistered(for_the_round(in_round, worker_id)?, worker_id, now)
                    .await?
            }
            worker_message::Message::ConnectionJobDone(done) => {
                self.connection_job_done(worker_id, done).await?;
                Vec::new()
            }
        })
    }

    /// A worker answered a connections job: its reports into the command's result.
    async fn connection_job_done(
        &mut self,
        worker_id: &str,
        done: pb::ConnectionJobDone,
    ) -> Result<(), CoreError> {
        let mut reports = Vec::with_capacity(done.report_json.len());
        for json in &done.report_json {
            let report: ConnectionReport =
                serde_json::from_slice(json).map_err(|e| CoreError::BadMessage {
                    worker_id: worker_id.to_owned(),
                    reason: format!("a connection report doesn't read: {e}"),
                })?;
            reports.push(report);
        }
        // Only its own worker's answer, and once stored: until then it can still be lost.
        if self
            .connection_jobs
            .get(&done.job_id)
            .is_some_and(|(worker, _)| worker != worker_id)
        {
            return Ok(());
        }
        self.update_connection_job(&done.job_id, worker_id, |job| {
            job.state = JobState::Done;
            job.connections = reports;
        })
        .await?;
        self.connection_jobs.remove(&done.job_id);
        Ok(())
    }

    /// Changes one job of a connections command's stored result, if it is `worker_id`'s and
    /// still running (an answer after the job was given up on is dropped).
    async fn update_connection_job(
        &self,
        job_id: &str,
        worker_id: &str,
        update: impl FnOnce(&mut ConnectionJobResult),
    ) -> Result<(), CoreError> {
        let Some((command_id, root)) = parse_connection_job_id(job_id) else {
            return Ok(());
        };
        let Some(record) = self.db.command(command_id).await? else {
            return Ok(());
        };
        let Some(mut result) = record
            .result
            .and_then(|value| serde_json::from_value::<ConnectionsResult>(value).ok())
        else {
            return Ok(());
        };
        let Some(job) = result.jobs.iter_mut().find(|job| {
            job.root == root && job.worker == worker_id && job.state == JobState::Running
        }) else {
            return Ok(());
        };
        update(job);
        let value = serde_json::to_value(&result).unwrap_or_default();
        self.db.set_command_result(command_id, &value).await?;
        Ok(())
    }

    /// The connections jobs of a worker that went away (or restarted, `why`): lost, so their
    /// command finishes.
    async fn connection_jobs_lost(&mut self, worker_id: &str, why: &str) -> Result<(), CoreError> {
        let lost: Vec<String> = self
            .connection_jobs
            .iter()
            .filter(|(_, (worker, _))| worker == worker_id)
            .map(|(job, _)| job.clone())
            .collect();
        for job_id in lost {
            self.connection_job_lost(&job_id, worker_id, why.to_owned())
                .await?;
        }
        Ok(())
    }

    async fn connection_job_lost(
        &mut self,
        job_id: &str,
        worker_id: &str,
        why: String,
    ) -> Result<(), CoreError> {
        self.update_connection_job(job_id, worker_id, |job| {
            job.state = JobState::Lost;
            job.reason = Some(why);
        })
        .await?;
        self.connection_jobs.remove(job_id);
        Ok(())
    }

    /// The connections jobs past their time: lost (their answer, if any, went with a stream
    /// that ended).
    async fn connection_jobs_overdue(&mut self, now: Timestamp) -> Result<(), CoreError> {
        let overdue: Vec<(String, String)> = self
            .connection_jobs
            .iter()
            .filter(|(_, (_, deadline))| *deadline <= (self.steady)(now))
            .map(|(job, (worker, _))| (job.clone(), worker.clone()))
            .collect();
        for (job_id, worker_id) in overdue {
            let why = format!("worker `{worker_id}` didn't answer in time");
            self.connection_job_lost(&job_id, &worker_id, why).await?;
        }
        Ok(())
    }

    /// A worker's stream ended: it may reconnect (same incarnation, tasks still running)
    /// within the lease timeout, or it is lost at the next tick after that.
    ///
    /// # Errors
    ///
    /// [`CoreError::Db`] if the registry can't be written.
    pub async fn disconnected(&mut self, worker_id: &str, now: Timestamp) -> Result<(), CoreError> {
        if self.not_live(worker_id) {
            self.db
                .set_worker_state(worker_id, WorkerState::Disconnected, now)
                .await?;
        }
        Ok(())
    }

    /// One pass of the master's loop: commands, the scheduler, dispatching, parse jobs past
    /// their timeout, and workers past their lease.
    ///
    /// # Errors
    ///
    /// The first failure; what was done before it stays done, and the next tick goes on.
    pub(super) async fn tick_in(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        let (outgoing, result) = self.tick_partial_in(in_round, now).await;
        result.map(|()| outgoing)
    }

    /// As [`Self::tick`], with the messages built before a failure: each is built after the
    /// write it stands for is stored, so they are delivered whatever comes after (B7: a cancel
    /// dropped with its failed round was sent again only when the worker reconnected).
    pub(super) async fn tick_partial_in(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> (Vec<Outgoing>, Result<(), CoreError>) {
        let mut outgoing = Vec::new();
        let result = self.tick_into(in_round, &mut outgoing, now).await;
        (outgoing, result)
    }

    async fn tick_into(
        &mut self,
        in_round: &InRound,
        outgoing: &mut Vec<Outgoing>,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        for part in RoundPart::ALL {
            self.round_part_in(in_round, part, now, outgoing).await?;
        }
        Ok(())
    }

    /// What the next assign part reads, read before the core lock (M5.2cA, decision 501).
    pub fn give_assign_reads(&mut self, reads: crate::dispatch::AssignReads) {
        self.dispatcher.give_reads(reads);
    }

    /// The most a round assigns (`ASSIGNMENTS_PER_ROUND`).
    #[must_use]
    pub const fn assignments_per_round(&self) -> usize {
        self.settings.rounds.assignments
    }

    /// One part of a round, its messages into `outgoing` (each built after the write it stands
    /// for is stored). The service takes the core's lock for each part on its own, so a
    /// worker's turn gets in between them (decision 469); [`Self::tick`] runs them all.
    ///
    /// # Errors
    ///
    /// The part's failure: the round's later parts wait for the next round.
    pub(super) async fn round_part_in(
        &mut self,
        in_round: &InRound,
        part: RoundPart,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), CoreError> {
        let started = std::time::Instant::now();
        let result = match part {
            RoundPart::Commands => self.round_commands(in_round, outgoing, now).await,
            RoundPart::Scheduler => (self.scheduler.pass(now).await)
                .map(|_| ())
                .map_err(CoreError::from),
            RoundPart::Triggers => {
                let from = outgoing.len();
                let passed = Box::pin(self.trigger_pass(now, outgoing)).await;
                // Sent only on the streams they were decided for (agy's fourteenth review of
                // M5.3j: delivered after the lock, an assignment landed on a newer stream or a
                // new process's, its run settled meanwhile).
                self.bind_to_streams(&mut outgoing[from..]);
                passed
            }
            RoundPart::Prepare => {
                (self.dispatcher.prepare(in_round, now, outgoing).await).map_err(CoreError::from)
            }
            RoundPart::Expire => {
                (self.dispatcher.expire_round(in_round, now).await).map_err(CoreError::from)
            }
            RoundPart::Assign => (self.dispatcher.assign_round(in_round, now, outgoing).await)
                .map_err(CoreError::from),
            RoundPart::Rest => self.round_rest(in_round, outgoing, now).await,
        };
        self.metrics.round_part_done(part.name(), started.elapsed());
        result
    }

    /// A round's commands applied, with their follow-ups (drains, resumes): the commands part
    /// whole, as [`Self::tick`] runs it; the service takes the lock for each command on its own
    /// (decision 483).
    async fn round_commands(
        &mut self,
        in_round: &InRound,
        outgoing: &mut Vec<Outgoing>,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let pending = self.commands_to_apply(outgoing, now).await?;
        let mut failed = Ok(());
        for command in pending {
            failed = self
                .apply_command_in(in_round, command, outgoing, now)
                .await;
            if failed.is_err() {
                break;
            }
        }
        self.commands_done(outgoing, now).await;
        failed
    }

    /// The commands part's start: the script roots' uses sent, the round's commands read.
    ///
    /// # Errors
    ///
    /// [`CoreError`] if the database fails.
    pub async fn commands_to_apply(
        &mut self,
        outgoing: &mut Vec<Outgoing>,
        now: Timestamp,
    ) -> Result<Vec<schedr_db::commands::PendingCommand>, CoreError> {
        self.send_uses(outgoing, now);
        Ok(self.commander.pending().await?)
    }

    /// One command applied in its own transaction (decision 483), with its follow-ups: the
    /// connection jobs it sent timed, a drain's or resume's parse jobs moved. What a failed
    /// command kept (a commit whose answer was lost) gets its follow-ups too.
    ///
    /// # Errors
    ///
    /// [`CoreError`] if the database fails: the command stays pending, the round's later ones
    /// wait for the next round.
    pub(super) async fn apply_command_in(
        &mut self,
        in_round: &InRound,
        pending: schedr_db::commands::PendingCommand,
        outgoing: &mut Vec<Outgoing>,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let mut applied = Applied::default();
        let result = self
            .commander
            .apply_one(
                in_round,
                pending,
                &self.scheduler,
                &mut self.dispatcher,
                &mut applied,
                now,
            )
            .await;
        outgoing.append(&mut applied.outgoing);
        for job in applied.connection_jobs.drain(..) {
            let deadline = (self.steady)(now)
                .checked_add(job.allowed + Duration::from_millis(CONNECTION_ANSWER_MARGIN_MS))
                .unwrap_or(now);
            self.connection_jobs
                .insert(job.job_id, (job.worker_id, deadline));
        }
        for (worker_id, drained) in std::mem::take(&mut applied.drained) {
            // The worker told, for its extensions' services (DN33).
            outgoing.push(Outgoing {
                worker_id: worker_id.clone(),
                message: pb::MasterMessage {
                    message: Some(master_message::Message::MaintenanceDrained(
                        pb::MaintenanceDrained { drained },
                    )),
                    clock: None,
                },
                stream: None,
            });
            self.follow_up(worker_id, drained, outgoing, now).await;
        }
        result.map_err(CoreError::from)
    }

    /// The commands part's end: overdue connection jobs marked lost, and the resumes whose
    /// follow-up failed tried again (B99), whether or not a command failed.
    pub async fn commands_done(&mut self, outgoing: &mut Vec<Outgoing>, now: Timestamp) {
        if let Err(error) = self.connection_jobs_overdue(now).await {
            tracing::warn!(%error, "overdue connection jobs not marked lost yet");
        }
        // A resume whose follow-up failed is tried again each round until it succeeds, or the
        // worker is drained again (B99).
        for worker_id in std::mem::take(&mut self.unresumed) {
            self.follow_up(worker_id, false, outgoing, now).await;
        }
    }

    /// A drain's (`drained`) or resume's follow-up: the worker's parse jobs moved away, or
    /// given back to it.
    async fn follow_up(
        &mut self,
        worker_id: String,
        drained: bool,
        outgoing: &mut Vec<Outgoing>,
        now: Timestamp,
    ) {
        if drained {
            self.unresumed.remove(&worker_id);
            let moved = self.discovery.stop_parsing(&worker_id, now);
            outgoing.extend(moved.into_iter().map(assign_parse));
        } else if self
            .dispatcher
            .workers()
            .get(&worker_id)
            .is_none_or(|w| w.state == crate::workers::WorkerState::Active)
        {
            // Not if the agent itself is draining (shutting down).
            match self.discovery.allow_parsing(&worker_id, now).await {
                Ok(jobs) => outgoing.extend(jobs.into_iter().map(assign_parse)),
                Err(error) => {
                    // Logged, not failing the round: the rest of it doesn't depend on it.
                    tracing::error!(
                        worker_id,
                        %error,
                        "resumed worker's parse jobs not found: tried again next round"
                    );
                    self.unresumed.insert(worker_id);
                }
            }
        }
    }

    /// A round's last part: parse jobs past their time given again, lost workers forgotten.
    async fn round_rest(
        &mut self,
        in_round: &InRound,
        outgoing: &mut Vec<Outgoing>,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let expired = self.discovery.jobs_mut().expire(now);
        outgoing.extend(expired.into_iter().map(assign_parse));
        let lease =
            SignedDuration::try_from(self.settings.lease_timeout).unwrap_or(SignedDuration::MAX);
        let steady = (self.steady)(now);
        let lost: Vec<String> = self
            .connections
            .iter()
            .filter(|(id, c)| {
                // The later of its last handled message and its last arrived one.
                let seen = self.arrivals.last(id).map_or(c.heard, |a| a.max(c.heard));
                steady.duration_since(seen) > lease
            })
            .map(|(id, _)| id.clone())
            .collect();
        for worker_id in lost {
            self.forget(in_round, &worker_id, WorkerState::Lost, now, outgoing)
                .await?;
        }
        // The runs started and the events posted since, announced (RUN_STARTED, EVENT_POSTED,
        // M5.2i8).
        self.announce_runs(now).await?;
        self.announce_events(now).await
    }

    /// A worker uploads a parse result (unary call).
    ///
    /// # Errors
    ///
    /// [`CoreError::BadMessage`] for a result missing its root or with DAG JSON that doesn't
    /// read; a database failure.
    pub async fn upload(
        &mut self,
        result: pb::ParseResult,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let bad = |reason: String| CoreError::BadMessage {
            worker_id: result.worker_id.clone(),
            reason,
        };
        let root = result
            .root
            .clone()
            .ok_or_else(|| bad("a parse result without its root".to_owned()))?;
        let files = result
            .files
            .iter()
            .cloned()
            .map(parsed_file_from_proto)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| bad(e.to_string()))?;
        let key = ParseKey {
            kind: root.kind(),
            root: root.root.clone(),
            content_hash: root.content_hash.clone(),
            schedr_version: result.schedr_version.clone(),
        };
        if !self.discovery.may_upload(&result.worker_id, &key) {
            tracing::warn!(
                worker_id = result.worker_id,
                root = key.root,
                content_hash = key.content_hash,
                "a parse upload refused: of code this worker didn't report"
            );
            return Err(bad(format!(
                "a parse of root `{}` at `{}` it didn't report and wasn't given",
                key.root, key.content_hash
            )));
        }
        self.discovery
            .parse_uploaded(
                ParseUpload {
                    worker_id: result.worker_id.clone(),
                    key,
                    files,
                    secret_storages: self
                        .connections
                        .get(&result.worker_id)
                        .and_then(|c| c.secret_storages.clone()),
                    // What the live workers offer: one connecting later is told of by its
                    // own parse (decision 510).
                    extensions: Some(
                        self.connections
                            .values()
                            .filter(|c| c.live)
                            .flat_map(|c| c.extensions.iter().cloned())
                            .collect(),
                    ),
                },
                now,
            )
            .await?;
        self.sync_code();
        Ok(())
    }

    /// An open attempt's inputs as JSON (`FetchInputs`); `None` for an unknown or ended one.
    ///
    /// # Errors
    ///
    /// [`CoreError::Dispatch`] if the database fails.
    pub async fn inputs(&self, attempt_id: &str) -> Result<Option<Vec<u8>>, CoreError> {
        Ok(self.dispatcher.attempt_inputs(attempt_id).await?)
    }

    /// A worker's `Finished`, handled in the round; one refused for its data stored as the
    /// attempt's failure (B106).
    async fn finished_message(
        &mut self,
        in_round: &InRound,
        worker_id: &str,
        finished: &pb::Finished,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        let settled = match self.finished(in_round, worker_id, finished, now).await {
            // Refused for its data, it would be refused again after every reconnect,
            // the worker's later results waiting behind it: stored as the attempt's
            // failure instead, and acknowledged (B106).
            Err(error) if error.is_data_fault() => {
                tracing::error!(
                    worker_id,
                    attempt_id = finished.attempt_id,
                    %error,
                    "a result the database refuses is stored as the attempt's failure"
                );
                self.finished(in_round, worker_id, &not_stored(finished, &error), now)
                    .await
            }
            settled => settled,
        };
        let id = finished.attempt_id.as_str();
        // As for `Started`: not stored, the worker sends it again (B41), and the
        // attempt isn't taken back meanwhile.
        if settled.is_ok() {
            self.arrivals.start_handled(worker_id, &HoldId::parse(id));
        }
        Ok(vec![settled?.unwrap_or_else(|| {
            crate::dispatch::finished_ack(worker_id, id)
        })])
    }

    /// What a worker message's handling comes to: its result when stored; when its commit was
    /// cut off and attempt `id` (or its absence) reads back as `landed` (see
    /// [`crate::dispatch::ReadBack`]), `Ok(None)`: stored after all, memory kept; otherwise
    /// the error, memory put back. A read that fails tells nothing.
    /// A worker's `Finished` stored in one transaction (see [`Self::settle`]).
    async fn finished(
        &mut self,
        in_round: &InRound,
        worker_id: &str,
        finished: &pb::Finished,
        now: Timestamp,
    ) -> Result<Option<Outgoing>, CoreError> {
        let (db, memory) = (self.db.clone(), self.dispatcher.memory());
        let handled =
            Box::pin(db.atomically(self.dispatcher.finished(in_round, worker_id, finished, now)))
                .await;
        self.settle(handled, memory, &finished.attempt_id, |a| {
            a.is_some_and(|a| a.status.is_some())
        })
        .await
    }

    /// A turn's `Started`s, then its `Finished`s (M4B.3, decision 397): one transaction, one
    /// lease check and one commit, with one memory snapshot for the group (B48). Counts, wakes
    /// and `arrivals` only once it is stored. A commit cut off is read back once, by the last
    /// message: the group lands whole or not at all.
    ///
    /// # Errors
    ///
    /// The group handed back, its memory put back and nothing of it counted, when it failed
    /// (any message's error, the lease, the commit): the caller handles its messages one by
    /// one, which decides each one's fate as before.
    pub(super) async fn handle_group_in(
        &mut self,
        in_round: &InRound,
        worker_id: &str,
        group: Group,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, Group> {
        self.heard_from(worker_id, now);
        let (db, memory) = (self.db.clone(), self.dispatcher.memory());
        self.metrics.stage();
        self.dispatcher.take_witnesses();
        let dispatcher = &mut self.dispatcher;
        // What the group sends, kept for a commit whose answer is lost: stored, it is all sent
        // (Grok's review: a `Started` that started nothing is answered with a cancel).
        let mut out = Vec::new();
        let handled = Box::pin(db.atomically(async {
            if !group.started.is_empty() {
                out.extend(
                    dispatcher
                        .started_group(worker_id, &group.started, now)
                        .await?,
                );
            }
            if !group.finished.is_empty() {
                out.extend(
                    dispatcher
                        .finished_group(in_round, worker_id, &group.finished, now)
                        .await?,
                );
            }
            Ok::<_, DispatchError>(())
        }))
        .await;
        match handled {
            Ok(()) => {}
            // Read back by the first attempt its writes started or ended (they land together).
            Err(DispatchError::Db(DbError::CommitUnknown)) if self.group_landed().await => {}
            Err(error) => {
                self.metrics.drop_staged();
                self.dispatcher.undo(memory, &error);
                tracing::warn!(
                    worker_id,
                    %error,
                    messages = group.started.len() + group.finished.len(),
                    "a turn's group of messages failed: handled one by one"
                );
                return Err(group);
            }
        }
        self.metrics.count_staged();
        for id in group.attempt_ids() {
            self.arrivals.start_handled(worker_id, &HoldId::parse(id));
        }
        Ok(out)
    }

    /// The workers' `Started`s and `Finished`s a round takes from its queue (M5.2cB, decision
    /// 505), in one transaction: each worker's stretch as [`Self::handle_group`] handles a group, one
    /// lease check and one commit for all, the memory snapshot put back if it fails. The round
    /// is the only place a worker's result is handled, so the only one moving runs forward on
    /// one.
    ///
    /// # Errors
    ///
    /// The batch handed back, its memory put back and nothing of it counted: the caller
    /// handles each worker's run as a group, then message by message.
    pub(super) async fn handle_results_in(
        &mut self,
        in_round: &InRound,
        batch: Vec<(String, Group)>,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, Vec<(String, Group)>> {
        let (db, memory) = (self.db.clone(), self.dispatcher.memory());
        self.metrics.stage();
        self.dispatcher.take_witnesses();
        let dispatcher = &mut self.dispatcher;
        let mut out = Vec::new();
        // Every worker's `Started`s, then every worker's `Finished`s (each worker's in their
        // order), each kind in one set of statements (M5.2cB3).
        let started: Vec<(&str, &[pb::Started])> = batch
            .iter()
            .filter(|(_, g)| !g.started.is_empty())
            .map(|(w, g)| (w.as_str(), g.started.as_slice()))
            .collect();
        let finished: Vec<(&str, &[pb::Finished])> = batch
            .iter()
            .filter(|(_, g)| !g.finished.is_empty())
            .map(|(w, g)| (w.as_str(), g.finished.as_slice()))
            .collect();
        let handled = Box::pin(db.atomically(async {
            if !started.is_empty() {
                out.extend(dispatcher.started_batch(&started, now).await?);
            }
            if !finished.is_empty() {
                out.extend(dispatcher.finished_batch(in_round, &finished, now).await?);
            }
            Ok::<_, DispatchError>(())
        }))
        .await;
        // What was read before the lock served this transaction only.
        self.dispatcher.drop_results_reads();
        match handled {
            Ok(()) => {}
            Err(DispatchError::Db(DbError::CommitUnknown)) if self.group_landed().await => {}
            Err(error) => {
                self.metrics.drop_staged();
                self.dispatcher.undo(memory, &error);
                tracing::warn!(
                    %error,
                    messages = batch
                        .iter()
                        .map(|(_, g)| g.started.len() + g.finished.len())
                        .sum::<usize>(),
                    "a round's results failed together: handled worker by worker"
                );
                return Err(batch);
            }
        }
        self.metrics.count_staged();
        for (worker_id, group) in &batch {
            for id in group.attempt_ids() {
                self.arrivals.start_handled(worker_id, &HoldId::parse(id));
            }
        }
        Ok(out)
    }

    /// Whether a group whose commit was cut off was stored: by the first attempt its writes
    /// started or ended (all of them land or none). With none, it changed no attempt and is
    /// redone one by one, which changes nothing twice.
    async fn group_landed(&mut self) -> bool {
        let Some((id, witness)) = self.dispatcher.take_witnesses().into_iter().next() else {
            return false;
        };
        self.settings
            .read_back
            .stored(|| async {
                self.db.attempt(&id).await.is_ok_and(|attempt| {
                    attempt.is_some_and(|a| match witness {
                        crate::dispatch::Witness::Started => a.started,
                        crate::dispatch::Witness::Ended => a.status.is_some(),
                    })
                })
            })
            .await
    }

    async fn settle<T>(
        &mut self,
        handled: Result<T, DispatchError>,
        memory: crate::dispatch::Memory,
        id: &str,
        landed: impl Fn(Option<&schedr_db::attempts::StoredAttempt>) -> bool,
    ) -> Result<Option<T>, CoreError> {
        match handled {
            Ok(done) => Ok(Some(done)),
            Err(DispatchError::Db(DbError::CommitUnknown))
                if self
                    .settings
                    .read_back
                    .stored(|| async {
                        self.db
                            .attempt(HoldId::parse(id).attempt())
                            .await
                            .is_ok_and(|attempt| landed(attempt.as_ref()))
                    })
                    .await =>
            {
                Ok(None)
            }
            Err(error) => {
                self.dispatcher.undo(memory, &error);
                Err(error.into())
            }
        }
    }

    /// A registered worker's version, maintenance drain and roots: its reports replace what it
    /// reported before. Returns the parse jobs to send.
    async fn report_roots(
        &mut self,
        register: &pb::Register,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        let worker_id = register.worker_id.as_str();
        let mut outgoing = Vec::new();
        // Before anything hands jobs out, so one going back to it goes once (B235).
        let released = self.discovery.release_jobs(worker_id);
        self.dispatcher
            .set_worker_version(worker_id, register.schedr_version.parse().ok());
        // Drained for maintenance stays drained, whatever restarted (until resumed).
        if self.db.worker_drained(worker_id).await? {
            self.dispatcher.set_drained(worker_id);
            let moved = self.discovery.stop_parsing(worker_id, now);
            outgoing.extend(moved.into_iter().map(assign_parse));
        } else {
            outgoing.extend(
                self.discovery
                    .allow_parsing(worker_id, now)
                    .await?
                    .into_iter()
                    .map(assign_parse),
            );
        }
        // Its reports replace what it reported before: a root it no longer has stops counting.
        let keys: Vec<ParseKey> = register
            .roots
            .iter()
            .filter(|root| parsed_kind(root))
            .map(|root| {
                self.dispatcher
                    .report_root(worker_id, &root.root, &root.content_hash);
                ParseKey {
                    kind: root.kind(),
                    root: root.root.clone(),
                    content_hash: root.content_hash.clone(),
                    schedr_version: register.schedr_version.clone(),
                }
            })
            .collect();
        let jobs = self.discovery.registered(worker_id, keys, now).await?;
        outgoing.extend(jobs.into_iter().map(assign_parse));
        let handed = self.discovery.hand_out(&released, now);
        outgoing.extend(handed.into_iter().map(assign_parse));
        self.sync_code();
        Ok(outgoing)
    }

    /// A worker's `CodeVersionChanged`, its writes one transaction.
    async fn code_version_changed(
        &mut self,
        worker_id: &str,
        root: &pb::RootHash,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        let (db, memory) = (self.db.clone(), self.discovery.memory());
        let dispatched = self.dispatcher.memory();
        let handled = Box::pin(db.atomically(self.root_reported(worker_id, root, now))).await;
        if handled.is_err() {
            // Rolled back, discovery's memory too: a retry decides afresh, and records the
            // switch again (B91); the dispatcher's too, so its code is new again then (agy's
            // review of M5.2i13).
            self.discovery.restore(memory);
            self.dispatcher.restore(dispatched);
            self.sync_code();
        }
        handled
    }

    async fn root_reported(
        &mut self,
        worker_id: &str,
        root: &pb::RootHash,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        if !parsed_kind(root) {
            return Ok(Vec::new());
        }
        if root.content_hash.is_empty() {
            // Withdrawn (decision 303).
            self.dispatcher.withdraw_root(worker_id, &root.root);
            self.discovery
                .root_withdrawn(worker_id, &root.root, now)
                .await?;
            self.sync_code();
            return Ok(Vec::new());
        }
        let version = self
            .connections
            .get(worker_id)
            .map(|c| c.schedr_version.clone())
            .unwrap_or_default();
        let key = ParseKey {
            kind: root.kind(),
            root: root.root.clone(),
            content_hash: root.content_hash.clone(),
            schedr_version: version,
        };
        self.dispatcher
            .report_root(worker_id, &root.root, &root.content_hash);
        let assignment = self.discovery.root_reported(worker_id, key, now).await?;
        self.sync_code();
        Ok(assignment.into_iter().map(assign_parse).collect())
    }

    async fn journal_decision(
        &mut self,
        worker_id: &str,
        entry: &pb::JournalEntry,
        now: Timestamp,
    ) -> Result<(pb::AttemptDecision, u32, Option<Outgoing>), CoreError> {
        let hold = HoldId::parse(&entry.attempt_id);
        let Some(mut attempt) = self.db.attempt(hold.attempt()).await? else {
            return Ok((pb::AttemptDecision::Kill, 0, None));
        };
        let finished = entry.state == i32::from(pb::JournalState::Finished);
        // Only the current hold may have it back or go on with it (decision 535): a worker's
        // earlier hold, told `Kill` since, is another ID.
        let holder = hold == attempt.hold();
        if holder
            && attempt.worker_id.is_empty()
            && attempt.status.is_none()
            && self.db.cleanup_moved_from(&attempt.id).await?.as_deref() == Some(worker_id)
        {
            // A cleanup that ended while its worker was away, waiting to move: its
            // `Finished`, sent again, counts and the move is dropped (decision 282). Not
            // adopted: nothing of it runs any more.
            if finished {
                return Ok((pb::AttemptDecision::Continue, 0, None));
            }
            // One not ended, its cleanup still waiting for another worker: it gets it back,
            // adopted below, and cleans up itself, with every handle it holds, the master's or
            // not (B169). Whatever handles it holds (B304, the user's option A, extending
            // decision 308): told `Kill` instead, it reported the cleanup not needed (decision
            // 504) for a try still open, and every place a report settles an attempt had to
            // learn to ignore it.
            if self.take_back(&attempt, worker_id).await? {
                attempt.worker_id = worker_id.to_owned();
            }
        }
        if attempt.worker_id != worker_id || !holder {
            // Its cleanup moved from this worker, which may hold handles the master never got
            // (registered while it was cut off): it cleans those itself, and its result is
            // added to the attempt's (B169). One that ended is sent again for that. Only hold 0,
            // the task's own run, owes it (decision 535; agy's fifth review of B304).
            if hold.ran_the_task()
                && self.db.rest_owed_by(&attempt.id).await?.as_deref() == Some(worker_id)
            {
                if finished {
                    return Ok((pb::AttemptDecision::Continue, 0, None));
                }
                let known = self.known_handles(&attempt.id).await?;
                if entry.handles > known {
                    return Ok((pb::AttemptDecision::CleanRest, known, None));
                }
            }
            return Ok((pb::AttemptDecision::Kill, 0, None));
        }
        let (decision, outgoing) = match (attempt.status, finished) {
            // The master stored its result: the worker can forget it.
            (Some(_), true) => (pb::AttemptDecision::Ack, None),
            // The master ended it (lost, expired) while the worker still runs it.
            (Some(_), false) => (pb::AttemptDecision::Kill, None),
            // Still open: keep running (or send its `Finished` again). A cancel sent while
            // the worker was away was dropped, so it is sent again: the run's or the task's
            // (B43).
            (None, _) => {
                self.dispatcher.adopt(worker_id, &attempt.id, now).await?;
                let cancelling = self
                    .db
                    .run_tasks(&attempt.run_id)
                    .await?
                    .is_some_and(|run| run.cancels_instance(&attempt.instance_id));
                // A poke on a worker drained while it was away missed being moved.
                let moving = !cancelling
                    && self.db.worker_drained(worker_id).await?
                    && self.dispatcher.is_poke(worker_id, &attempt.id);
                let cancel = (cancelling || moving).then(|| Outgoing {
                    worker_id: worker_id.to_owned(),
                    message: pb::MasterMessage {
                        message: Some(master_message::Message::CancelAttempt(pb::CancelAttempt {
                            interrupted: moving,
                            // The hold it reported (decision 535): the attempt's current one.
                            attempt_id: entry.attempt_id.clone(),
                        })),
                        clock: None,
                    },
                    stream: None,
                });
                (pb::AttemptDecision::Continue, cancel)
            }
        };
        Ok((decision, 0, outgoing))
    }

    /// The answer to a cleanup at its barrier (B255, decision 504).
    async fn cleanup_go(
        &self,
        worker_id: &str,
        start: pb::CleanupStart,
    ) -> Result<Outgoing, CoreError> {
        let go = self
            .cleanup_may_start(worker_id, &HoldId::parse(&start.attempt_id), start.rest)
            .await?;
        Ok(Outgoing {
            worker_id: worker_id.to_owned(),
            message: pb::MasterMessage {
                message: Some(master_message::Message::CleanupGo(pb::CleanupGo {
                    attempt_id: start.attempt_id,
                    go,
                })),
                clock: None,
            },
            stream: None,
        })
    }

    /// Whether a cleanup waiting at its barrier may run on `worker_id` (B255, decision 504): its
    /// attempt still open and the cleanup this worker's; the `rest` of its handles while this
    /// worker owes them (B169: as `CLEAN_REST` was given, whether the attempt ended or not; a
    /// worker told `Kill` runs no rest). Read only: the cleanup can't move before this worker
    /// is lost, a lease after this message.
    async fn cleanup_may_start(
        &self,
        worker_id: &str,
        hold: &HoldId,
        rest: bool,
    ) -> Result<bool, CoreError> {
        // The rest is the task's own run's (decision 308): hold 0.
        if rest {
            return Ok(hold.ran_the_task()
                && self.db.rest_owed_by(hold.attempt()).await?.as_deref() == Some(worker_id));
        }
        let Some(attempt) = self.db.attempt(hold.attempt()).await? else {
            return Ok(false);
        };
        // Its current hold only (decision 535).
        Ok(attempt.status.is_none() && attempt.worker_id == worker_id && attempt.hold() == *hold)
    }

    /// Undoes a waiting cleanup's move back to `worker_id` (B169). The task's result the
    /// move kept is the master's own `lost` when the task ran there: dropped, the worker
    /// reports its own.
    async fn take_back(
        &self,
        attempt: &schedr_db::attempts::StoredAttempt,
        worker_id: &str,
    ) -> Result<bool, CoreError> {
        // Hold 0, the task's own run, taking it back (decision 535): the `lost` kept is the
        // master's own then, the task having run there.
        let lost_kept = attempt.hold().ran_the_task()
            && self
                .db
                .task_result(&attempt.id)
                .await?
                .and_then(|kept| <pb::Finished as prost::Message>::decode(kept.as_slice()).ok())
                .is_some_and(|kept| kept.status == i32::from(pb::AttemptStatus::Lost));
        Ok(self
            .db
            .take_back_cleanup(&attempt.id, worker_id, lost_kept)
            .await?)
    }

    /// How many of an attempt's cleanup handles the master has, from the first without a gap.
    async fn known_handles(&self, attempt_id: &str) -> Result<u32, CoreError> {
        Ok(self.db.cleanup_handles_unbroken(attempt_id).await?)
    }

    /// A worker's state and the end of its attempts, in one transaction, memory put back if it
    /// fails.
    async fn store_gone(
        &mut self,
        in_round: &InRound,
        worker_id: &str,
        state: WorkerState,
        results: KeptResults,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let (db, memory) = (self.db.clone(), self.dispatcher.memory());
        let stored = Box::pin(db.atomically(async {
            self.db.set_worker_state(worker_id, state, now).await?;
            // Its trigger runs untouched: let go by the trigger loop's release rule once its
            // process can't run them (decision note 52).
            self.dispatcher
                .worker_lost(in_round, worker_id, results, now)
                .await?;
            Ok::<(), CoreError>(())
        }))
        .await;
        if let Err(error) = stored {
            self.dispatcher.restore(memory);
            if matches!(error, CoreError::Db(DbError::CommitUnknown))
                || matches!(&error, CoreError::Dispatch(e) if e.commit_unknown())
            {
                self.dispatcher.recount();
            }
            return Err(error);
        }
        Ok(())
    }

    /// A worker deregistered (`Offline`) or is lost (`Lost`): its attempts end `lost`, its
    /// parse jobs move on, and the registry keeps it listed in that state.
    async fn forget(
        &mut self,
        in_round: &InRound,
        worker_id: &str,
        state: WorkerState,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), CoreError> {
        // Its state and the end of its attempts in one transaction, memory put back if it
        // fails, and the connection dropped only once everything below is stored: a failure
        // anywhere is retried whole by the next tick's lease check, which looks only at
        // connections (B42); each step can be done again. (`worker_lost` joins this
        // transaction; the snapshot here covers its memory too.)
        let stored = self
            .store_gone(in_round, worker_id, state, KeptResults::Used, now)
            .await;
        match stored {
            // A kept result the database refuses would hold the worker, and those after it,
            // for ever: this time without it.
            Err(error) if error.is_data_fault() => {
                tracing::error!(worker_id, %error, "a kept result the database refuses");
                self.store_gone(in_round, worker_id, state, KeptResults::Refused, now)
                    .await?;
            }
            stored => stored?,
        }
        // Moved in memory: sent whatever fails after (B7).
        let moved = self.discovery.jobs_mut().worker_lost(worker_id, now);
        outgoing.extend(moved.into_iter().map(assign_parse));
        self.discovery.worker_gone(worker_id, now).await?;
        self.sync_code();
        self.retire_process(worker_id, None);
        self.connections.remove(worker_id);
        // Gone, its stream with it (M5.3i: before, its stream stayed until its next message).
        self.sessions.remove(worker_id, None);
        self.arrivals.forget(worker_id);
        // After what is retried: its failure is logged, the CLI giving up after its timeout.
        if let Err(error) = self
            .connection_jobs_lost(
                worker_id,
                &format!("worker `{worker_id}` went away before answering"),
            )
            .await
        {
            tracing::warn!(worker_id, %error, "a lost worker's connection jobs not marked lost");
        }
        Ok(())
    }

    /// The registering worker's connection, as this master knows it from now; a process it
    /// replaces retired first ([`Self::retire_process`]).
    fn connect(&mut self, register: &pb::Register, now: Timestamp) {
        let worker_id = register.worker_id.as_str();
        self.retire_process(worker_id, Some(&register.incarnation_id));
        self.connections.insert(
            worker_id.to_owned(),
            Connection {
                incarnation: register.incarnation_id.clone(),
                newest: Some(register.connection),
                schedr_version: register.schedr_version.clone(),
                heard: (self.steady)(now),
                persisted: now,
                live: true,
                secret_storages: Some(crate::validate::WorkerStorages::of(register)),
                extensions: offered_extensions(register),
                watcher_hosts: Vec::new(),
                usage_at: None,
            },
        );
        // The registration stored no hosts: one of the replaced process's, handed over and not
        // yet written (or being written), is written over by these (agy's review of decision
        // note 64: else the new process's same report was skipped as unchanged).
        if let Some(writes) = &self.registry_writes {
            writes.hosts(worker_id, Vec::new());
        }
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

    /// `worker_id`'s current process stops being its current one (forgotten, or replaced by
    /// `by`, another): when it was last heard from is kept for the trigger release rule (decision
    /// note 52), the later of its last handled and last arrived message, as the lease check reads.
    fn retire_process(&mut self, worker_id: &str, by: Option<&str>) {
        let Some(known) = self.connections.get(worker_id) else {
            return;
        };
        if by == Some(known.incarnation.as_str()) {
            return;
        }
        // Its own stream's messages only: a new process's registration waiting isn't its word
        // (agy's thirteenth review).
        let heard = self
            .arrivals
            .last_arrived(worker_id)
            .map_or(known.heard, |at| at.max(known.heard));
        let longest = self.unknown_hold();
        self.trigger_facts
            .retire(&known.incarnation, heard, longest);
    }

    /// A worker deregistered: forgotten as `Offline`. A failure is retried by the lease check
    /// (the connection stays); the parse jobs already moved go out either way, or they'd wait
    /// for their timeout.
    async fn deregistered(
        &mut self,
        in_round: &InRound,
        worker_id: &str,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        let mut outgoing = Vec::new();
        // A failure is the message's (B263): tried again on a timeout, else its stream ends
        // (decision 115), not dropped with the worker left draining.
        self.forget(
            in_round,
            worker_id,
            WorkerState::Offline,
            now,
            &mut outgoing,
        )
        .await?;
        Ok(outgoing)
    }

    /// Tells the dispatcher each root's current code, as discovery decided it.
    fn sync_code(&mut self) {
        let mut parsed = BTreeMap::new();
        for (root, hash, accepted, version) in self.discovery.current_code() {
            self.dispatcher.set_current_code(root, accepted, version);
            parsed.insert(root.to_owned(), hash.to_owned());
        }
        self.dispatcher
            .set_connections(self.discovery.registries(), &parsed);
    }
}

impl MasterCore {
    /// The script roots each DAG root uses, as workers fold them: those no alive worker has
    /// reported for `script_root_grace` (since this master started, for one never reported)
    /// left out. No worker could fold one, so all would withdraw the DAG root and a fix to it
    /// would never be parsed; a reference to it stays an import error (295). The grace keeps a
    /// restart of the workers having it, or of the master, from dropping it meanwhile.
    fn script_uses_at(&mut self, now: Timestamp) -> crate::discovery::ScriptUses {
        let (seen, started) = &mut self.script_roots_seen;
        let started = *started.get_or_insert(now);
        for root in self.discovery.reported_script_roots() {
            seen.insert(root, now);
        }
        let grace = jiff::SignedDuration::try_from(self.settings.script_root_grace)
            .unwrap_or(jiff::SignedDuration::MAX);
        let present = |script: &str| {
            let since = seen.get(script).copied().unwrap_or(started);
            now.duration_since(since) < grace
        };
        self.discovery
            .script_uses()
            .iter()
            .filter_map(|(root, used)| {
                let used: BTreeSet<String> = used.iter().filter(|s| present(s)).cloned().collect();
                (!used.is_empty()).then(|| (root.clone(), used))
            })
            .collect()
    }

    /// Sends every live worker the script roots each DAG root uses when they changed since
    /// they were last sent (decision 304).
    fn send_uses(&mut self, outgoing: &mut Vec<Outgoing>, now: Timestamp) {
        let uses = self.script_uses_at(now);
        if uses == self.sent_uses {
            return;
        }
        self.sent_uses = uses;
        let roots = root_uses(&self.sent_uses);
        for (worker_id, connection) in &self.connections {
            if connection.live {
                outgoing.push(Outgoing {
                    worker_id: worker_id.clone(),
                    message: pb::MasterMessage {
                        message: Some(master_message::Message::ScriptUses(pb::ScriptUses {
                            roots: roots.clone(),
                        })),
                        clock: None,
                    },
                    stream: None,
                });
            }
        }
    }
}

/// The script roots each DAG root uses, as the protocol sends them (decision 304).
fn root_uses(uses: &crate::discovery::ScriptUses) -> Vec<pb::RootUses> {
    uses.iter()
        .map(|(root, used)| pb::RootUses {
            root: root.clone(),
            script_roots: used.iter().cloned().collect(),
        })
        .collect()
}

fn assign_parse(assignment: ParseAssignment) -> Outgoing {
    Outgoing {
        worker_id: assignment.worker_id,
        message: pb::MasterMessage {
            message: Some(master_message::Message::AssignParse(pb::AssignParse {
                parse_job_id: assignment.job_id,
                root: Some(pb::RootHash {
                    kind: assignment.key.kind.into(),
                    root: assignment.key.root,
                    content_hash: assignment.key.content_hash,
                }),
            })),
            clock: None,
        },
        stream: None,
    }
}

/// A root the master has parsed: DAG roots, and script roots for their `schedr.toml` files
/// (M4.9); not one of a kind it doesn't know.
fn parsed_kind(root: &pb::RootHash) -> bool {
    matches!(root.kind(), pb::RootKind::Dag | pb::RootKind::Script)
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// The round's proof a message that moves runs forward needs (M5.2cB); out of a round, such a
/// message is refused (the service never hands one to a turn).
fn for_the_round<'a>(
    in_round: Option<&'a round::InRound>,
    worker_id: &str,
) -> Result<&'a round::InRound, CoreError> {
    in_round.ok_or_else(|| CoreError::BadMessage {
        worker_id: worker_id.to_owned(),
        reason: "a message the master's round handles, not a turn".to_owned(),
    })
}

/// The extensions `register` offers, by name and version (decision 510).
fn offered_extensions(register: &pb::Register) -> BTreeSet<(String, String)> {
    register
        .extensions
        .iter()
        .flat_map(|offer| {
            offer
                .versions
                .iter()
                .map(|version| (offer.name.clone(), version.clone()))
        })
        .collect()
}
