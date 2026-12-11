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
use crate::drain::{Drain, DrainPeriods, DrainStep};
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

#[cfg(test)]
mod tests;

/// The error kind of an attempt whose process couldn't be started.
pub const START_FAILED: &str = "start_failed";

/// The master's word as it is now, before each try of a cleanup (Codex's reviews of B255): a
/// `CLEAN_REST` given meanwhile leaves out the handles it had, once. Whether it did.
fn take_rest(spec: &mut AttemptSpec, handles: &AttemptHandles) -> bool {
    let Some(Gate::Rest(from)) = spec.cleanup_gate.as_ref().map(|gate| *gate.gate.borrow()) else {
        return false;
    };
    handles.skip(from as usize);
    if spec.cleanup_handles.is_some() {
        spec.cleanup_handles = Some(handles.list());
    }
    true
}

/// How a cleanup's try went at its barrier (`Passed` with none), said in its log when nothing
/// ran.
/// Read once its process has ended (see [`crate::barrier::BarrierWord`]).
async fn barrier_word(
    word: Option<crate::barrier::BarrierWord>,
    log: &Path,
) -> crate::barrier::Word {
    let word = match word {
        Some(word) => word.after_end().await,
        None => crate::barrier::Word::Passed,
    };
    match word {
        crate::barrier::Word::Refused => {
            append_log(log, "cleanup: not this worker's any more (the master)\n").await;
        }
        crate::barrier::Word::Unanswered => {
            append_log(log, "cleanup: no word from the master in time, not run\n").await;
        }
        crate::barrier::Word::Passed | crate::barrier::Word::NeverWaited => {}
    }
    word
}

/// How long a gateless cleanup (moved here, or kept from an earlier agent) waits before trying
/// again when the master's word didn't come in time (B255): no try is counted meanwhile.
const UNANSWERED_AGAIN: Duration = Duration::from_secs(1);

/// A cleanup that didn't start within its timeout: its secrets not read, its services not
/// ready.
const CLEANUP_TIMED_OUT: &str = "timed_out";

/// The longest wait between attempts to reach the master.
pub const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// How long opening a stream and being registered on it may take (B297).
pub const REGISTER_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a registered stream may go unanswered before the worker leaves it (decision 526).
pub const UNANSWERED_TIMEOUT: Duration = Duration::from_secs(25);

/// How often [`REGISTER_TIMEOUT`] doubles at most, tries ending silent.
const MOST_SILENT_TRIES: u32 = 3;

/// How long a process left running by a previous incarnation has between SIGTERM and SIGKILL.
pub const ORPHAN_GRACE: Duration = Duration::from_secs(10);

/// The first wait after the master connection drops; it doubles up to [`MAX_BACKOFF`], and
/// starts again here after a session in which the master registered the worker.
pub const FIRST_BACKOFF: Duration = Duration::from_millis(200);

/// The longest wait between two tries to reach the master: `max`, but at most half the
/// master's worker lease once it has told it (B168), so a worker still alive reaches a master
/// back from a restart before that master's lease on it runs out; else the master would take
/// it for lost and move its cleanups with only the handles it got (a handle registered while
/// the master was away left behind).
#[must_use]
pub fn reconnect_cap(max: Duration, lease: Option<Duration>) -> Duration {
    lease.map_or(max, |lease| max.min(lease / 2))
}

/// A backoff with jitter: between half of `backoff` and all of it, picked by `seed` (so many
/// workers losing the master at once don't come back in lockstep).
#[must_use]
pub fn jittered(backoff: Duration, seed: u32) -> Duration {
    let fraction = 0.5 + 0.5 * f64::from(seed) / f64::from(u32::MAX);
    backoff.mul_f64(fraction)
}

/// The agent's configuration.
#[derive(Debug, Clone)]
pub struct AgentSettings {
    /// What happened to its extensions while their plugins were found (DN19): sent with its
    /// first heartbeat.
    pub discovered: Vec<schedr_model::extension::ExtensionEvent>,
    /// The worker's ID (stable across restarts).
    pub worker_id: String,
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

/// What an attempt's processes share: the task's and each try of its cleanup.
#[derive(Clone, Copy)]
struct Shared<'a> {
    secrets: &'a Arc<AttemptSecrets>,
    handles: &'a Arc<AttemptHandles>,
    /// Its status and links (decision 513).
    reports: &'a Arc<crate::reports::AttemptReports>,
    /// Set when a process starts.
    started: &'a AtomicBool,
    /// Told each process.
    spawned: &'a Spawned,
}

/// The copies of the other roots a parse sees (decision 102).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParseCode {
    /// The script roots, for a `ScriptOperator`'s declaration (decision 293).
    pub scripts: BTreeMap<String, crate::jobs::ScriptRoot>,
    /// The other DAG roots' copies, on `sys.path` in place of their configured paths.
    pub roots: BTreeMap<String, PathBuf>,
}

/// Runs attempts and parse jobs.
pub trait Executor: Clone + Send + Sync + 'static {
    /// Runs a planned attempt until it ends or `stop` says why to stop it (a later reason
    /// may hurry a stop under way, see [`crate::supervise::supervise`]), telling `spawned` its
    /// process, and `ended` the task's result before its cleanup starts; returns its
    /// `Finished`.
    fn run(
        &self,
        spec: AttemptSpec,
        plan: Plan,
        stop: Stops,
        spawned: Spawned,
        ended: TaskEnded,
    ) -> impl Future<Output = pb::Finished> + Send;

    /// Runs the cleanup of an attempt an earlier agent left, whose task ended as `ended`, with
    /// the `handles` the journal kept; returns `ended` with the cleanup's result.
    fn cleanup(
        &self,
        spec: AttemptSpec,
        ended: pb::Finished,
        handles: Vec<CleanupHandle>,
        spawned: Spawned,
    ) -> impl Future<Output = pb::Finished> + Send;

    /// What is wrong with the worker now, as it changes (sent to the master); none by default.
    fn warnings(&self) -> watch::Receiver<Vec<pb::WorkerWarning>> {
        watch::channel(Vec::new()).1
    }

    /// The worker's newest copy of each DAG root: what runs may move to it.
    fn code_changed(&self, _copies: BTreeMap<String, PathBuf>) {}

    /// Folders of code copies in use besides the attempts' own.
    fn code_in_use(&self) -> Vec<String> {
        Vec::new()
    }

    /// Why an attempt of `extension` at `version` can't start here now because its service
    /// isn't ready (decision 518); none when it can, or it has no service.
    fn service_not_ready(&self, _extension: &str, _version: &str) -> Option<(String, u64)> {
        None
    }

    /// Why a Python task calling `extension`'s service at one of `versions` can't start here
    /// now (decision 536): no service for it, or ready at none of them; none when it can.
    fn callers_not_ready(&self, _extension: &str, _versions: &[String]) -> Option<(String, u64)> {
        None
    }

    /// Each extension with a service and how many times it has become ready, for the
    /// heartbeat (DN37).
    fn service_readies(&self) -> Vec<(String, u64)> {
        Vec::new()
    }

    /// Its extensions' services' memory together, as last measured, for the heartbeat (B281).
    fn services_memory(&self) -> u64 {
        0
    }

    /// The worker drained for maintenance, or resumed: its extensions' services told (DN33).
    fn maintenance_drained(&self, _drained: bool) {}

    /// The wait step hosts as last looked at, for the heartbeat: it can't wait.
    fn watcher_hosts(&self) -> Vec<pb::WatcherHost> {
        Vec::new()
    }

    /// Its fork servers' memory together and its running tasks', largest first, as last
    /// measured, for the heartbeat (decision 463): it can't wait.
    fn memory_parts(&self) -> (u64, Vec<schedr_model::usage::TaskMemory>) {
        (0, Vec::new())
    }

    /// Parses `files` of the root `root` in `dir`, with the other roots' copies `code`.
    fn parse(
        &self,
        root: String,
        dir: PathBuf,
        files: Vec<String>,
        code: ParseCode,
    ) -> impl Future<Output = Result<Vec<ParsedFile>, String>> + Send;

    /// Checks a root's connections, or tests one (`schedr connections check` / `test`); a
    /// report for each. An executor without secrets says it can't.
    /// A test tells `spawned` its process, as an attempt does (the journal records it, so
    /// a worker killed meanwhile stops it when it starts again).
    fn connection_job(
        &self,
        job: ConnectionJob,
        spawned: Spawned,
    ) -> impl Future<Output = Vec<schedr_model::commands::ConnectionReport>> + Send {
        drop(spawned);
        async move {
            job.registry
                .connections
                .keys()
                .chain(job.registry.refused.keys())
                .map(|name| {
                    crate::connection_jobs::failed(
                        name,
                        "this worker can't check connections".to_owned(),
                    )
                })
                .collect()
        }
    }
}

/// Warned once when `/proc` is missing, so a crash leaves task processes running.
pub(crate) const NO_PROC_WARNING: &str = "no /proc: orphaned tasks aren't stopped after a crash";

/// Set once [`NO_PROC_WARNING`] has been logged in this process.
static NO_PROC_SAID: AtomicBool = AtomicBool::new(false);

/// How to report that a task's process couldn't be identified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdentityWarning {
    /// `/proc` is not a directory. Logged once per process, as [`NO_PROC_WARNING`].
    NoProc,
    /// Any other failure. Logged for this task.
    ThisTask,
}

/// What to log when [`process_identity`] failed.
///
/// `proc_present` is whether `/proc` is a directory. When it isn't, the failure is that
/// `/proc` is absent (macOS): [`IdentityWarning::NoProc`] the first time (`said` flips), then
/// nothing. When it is, every failure is [`IdentityWarning::ThisTask`] — a process that has
/// already exited is `NotFound` too, and that still warns per task. `said` is the
/// process-wide flag in the agent; a test passes its own.
#[must_use]
pub(crate) fn identity_warning(proc_present: bool, said: &AtomicBool) -> Option<IdentityWarning> {
    if proc_present {
        Some(IdentityWarning::ThisTask)
    } else if said.swap(true, Ordering::Relaxed) {
        None
    } else {
        Some(IdentityWarning::NoProc)
    }
}

/// Logs [`identity_warning`] for this process (`/proc` as it is on this machine).
fn warn_unidentified(pid: i32, error: &std::io::Error) {
    match identity_warning(Path::new("/proc").is_dir(), &NO_PROC_SAID) {
        Some(IdentityWarning::NoProc) => tracing::warn!("{}", NO_PROC_WARNING),
        Some(IdentityWarning::ThisTask) => {
            tracing::warn!(pid, %error, "can't identify the task's process");
        }
        None => {}
    }
}

/// Runs attempts and parse jobs as processes.
#[derive(Debug, Clone)]
pub struct ProcessExecutor {
    /// How tasks run here.
    pub setup: WorkerSetup,
    /// How long one file may take to import, and how many are parsed at once.
    pub parse: crate::parse::ParseLimits,
    /// Where the watchdog's kills are counted.
    pub metrics: AgentMetrics,
    /// From an interrupted task's SIGTERM to its SIGKILL (`[worker] drain_terminate_period`).
    pub drain_terminate_period: Duration,
    /// The DAG interpreter's fork servers, when it has them (`fork_server = true`, Linux).
    pub forks: Option<ForkServers>,
    /// Its extensions' services (decision 518).
    pub services: crate::service::Services,
    /// The hosts running this worker's wait steps.
    pub watchers: crate::watchers::WatcherHosts,
    /// The worker's secret storages.
    pub secrets: Arc<SecretStores>,
    /// Its running tasks' memory, for the heartbeat (decision 463).
    pub running_memory: crate::memory::RunningMemory,
}

impl Executor for ProcessExecutor {
    fn code_changed(&self, copies: BTreeMap<String, PathBuf>) {
        self.watchers.code_changed(&copies);
    }

    fn code_in_use(&self) -> Vec<String> {
        self.watchers.code_in_use()
    }

    fn service_not_ready(&self, extension: &str, version: &str) -> Option<(String, u64)> {
        self.services.not_ready(extension, version)
    }

    fn callers_not_ready(&self, extension: &str, versions: &[String]) -> Option<(String, u64)> {
        self.services.callers_not_ready(extension, versions)
    }

    fn service_readies(&self) -> Vec<(String, u64)> {
        self.services.readies()
    }

    fn services_memory(&self) -> u64 {
        self.services.memory()
    }

    fn maintenance_drained(&self, drained: bool) {
        self.services.maintenance_drained(drained);
    }

    fn watcher_hosts(&self) -> Vec<pb::WatcherHost> {
        self.watchers.reports()
    }

    fn memory_parts(&self) -> (u64, Vec<schedr_model::usage::TaskMemory>) {
        (
            self.forks.as_ref().map_or(0, ForkServers::memory),
            self.running_memory.now(),
        )
    }

    fn warnings(&self) -> watch::Receiver<Vec<pb::WorkerWarning>> {
        self.forks
            .as_ref()
            .map_or_else(|| watch::channel(Vec::new()).1, ForkServers::warnings)
    }

    async fn run(
        &self,
        spec: AttemptSpec,
        plan: Plan,
        stop: Stops,
        spawned: Spawned,
        ended: TaskEnded,
    ) -> pb::Finished {
        let connection_dir = self.setup.connection_dir.join(&spec.attempt_id);
        let has_cleanup = spec.task.cleanup.is_some();
        // Boxed: the attempt's future is large, and every caller would hold it.
        let mut finished = Box::pin(self.run_attempt(spec, plan, stop, spawned, ended)).await;
        // Its process never started: nothing to clean up after (decision 216).
        if has_cleanup && finished.cleanup.is_none() {
            finished.cleanup = Some(pb::CleanupResult {
                status: pb::CleanupStatus::NotNeeded.into(),
                ..pb::CleanupResult::default()
            });
        }
        // Its connections' files go with it (decision 190): whichever way it ended.
        remove_connection_files(&connection_dir).await;
        finished
    }

    async fn cleanup(
        &self,
        mut spec: AttemptSpec,
        mut ended: pb::Finished,
        handles: Vec<CleanupHandle>,
        spawned: Spawned,
    ) -> pb::Finished {
        let connection_dir = self.setup.connection_dir.join(&spec.attempt_id);
        ended.cleanup = Box::pin(self.kept_cleanup(&mut spec, handles, &spawned)).await;
        remove_connection_files(&connection_dir).await;
        ended
    }

    async fn connection_job(
        &self,
        job: ConnectionJob,
        spawned: Spawned,
    ) -> Vec<schedr_model::commands::ConnectionReport> {
        use crate::connection_jobs::{failed, out_of_time};
        // Read fresh: a secret just fixed is what the check or test sees.
        let secrets = Arc::new(self.secrets.uncached());
        let Some((name, _)) = job.test.clone() else {
            let check = crate::connection_jobs::check(&secrets, &job.registry);
            return match tokio::time::timeout_at(job.deadline, check).await {
                Ok(reports) => reports,
                Err(_) => job
                    .registry
                    .names()
                    .map(|name| failed(name, out_of_time("check")))
                    .collect(),
            };
        };
        // What is left of its time once its turn came; all of it, secrets read included.
        let left = job
            .deadline
            .saturating_duration_since(tokio::time::Instant::now());
        let mut spec =
            match crate::connection_jobs::test_spec(&job, &name, left, job.attempt_id.clone()) {
                Ok(spec) => spec,
                Err(why) => return vec![failed(&name, why)],
            };
        spec.stand_in_secrets();
        // At the copy of the code the job was sent for, as a task's (decision 102).
        let planned = match &spec.code_dir {
            Some(dir) => plan_at(&spec, &self.setup, dir),
            None => crate::attempt::plan(&spec, &self.setup),
        };
        let plan = match planned {
            Ok(plan) => plan,
            Err(NotRun::Rejected { detail, .. }) => return vec![failed(&name, detail)],
            Err(NotRun::Failed { message, .. }) => return vec![failed(&name, message)],
        };
        let started = Instant::now();
        let log = self.setup.log_file(&spec.attempt_id);
        let (stop, stops) = Stops::new();
        let fresh = Self {
            secrets,
            ..self.clone()
        };
        let run = fresh.run(spec, plan, stops, spawned, Box::new(|_| {}));
        tokio::pin!(run);
        // The job's deadline also covers planning and waiting for its turn; the attempt's
        // timeout covers its secret reads and process together.
        let finished = tokio::select! {
            finished = &mut run => finished,
            () = tokio::time::sleep_until(job.deadline) => {
                let _ = stop.send(StopReason::TimedOut);
                run.await
            }
        };
        // No task's: nothing serves it.
        let _ = tokio::fs::remove_file(&log).await;
        vec![crate::connection_jobs::test_report(
            &name,
            &finished,
            started.elapsed(),
        )]
    }

    async fn parse(
        &self,
        root: String,
        dir: PathBuf,
        files: Vec<String>,
        code: ParseCode,
    ) -> Result<Vec<ParsedFile>, String> {
        self.parse_files(root, dir, files, code).await
    }
}

impl ProcessExecutor {
    /// Runs a Python task, or an extension's plugin given its private connection to its
    /// service first (decision 518): one that can't be made fails the attempt, its retries
    /// applying.
    ///
    /// The connection is waited for within the attempt's timeout and stops (agy's review: a
    /// slow service held a cancelled attempt, and its plugin started after); a cleanup's try
    /// waited for its services before it got here (`ready_try`). `service_run` gets the run of
    /// the service reached.
    async fn run_with_service(
        &self,
        (spec, process): (&AttemptSpec, &crate::process::ProcessSpec),
        mut task: crate::launch::PythonTask,
        (mut limits, mut stop): (crate::supervise::Limits, Stops),
        (hold, service_run): (&mut Option<crate::fork::GroupHold>, &mut Option<u64>),
        spawned: impl FnOnce(i32, bool),
    ) -> Result<crate::attempt::Ran, crate::launch::LaunchError> {
        let started = std::time::Instant::now();
        let deadline = limits
            .timeout
            .map(|timeout| tokio::time::Instant::now() + timeout);
        let linked =
            crate::launch::unless_stopped(self.service_link(spec), Some((&mut stop, deadline)))
                .await;
        let link = match linked {
            Err(reason) => {
                let supervised = crate::supervise::Supervised {
                    termination: crate::status::Termination::Unknown,
                    stopped: Some(reason),
                    killed: false,
                };
                return Ok(Ran::with_no_process(supervised, None, started.elapsed()));
            }
            Ok(Err(why)) => {
                return Err(crate::launch::LaunchError::Start {
                    what: "the extension's service connection".to_owned(),
                    source: std::io::Error::other(why),
                });
            }
            Ok(Ok(link)) => link,
        };
        *service_run = link.as_ref().map(crate::service::Link::run);
        task.service = link;
        // The wait was the attempt's time.
        limits.timeout = limits
            .timeout
            .map(|timeout| timeout.saturating_sub(started.elapsed()));
        let forks = self.forks.as_ref();
        run_python(process, task, limits, stop, forks, hold, spawned).await
    }

    /// The attempt's `Finished` from how it ran; its start counted, and its end told to its
    /// extension's service: an attempt connected to it timing out counts towards the service
    /// being taken for hung (DN31), ending otherwise starts that count over.
    /// A cleanup's end counts for nothing (agy's review: one succeeding after each timed-out
    /// attempt reset the count), nor does an attempt of an earlier run of the service.
    fn finished_of(
        &self,
        spec: &AttemptSpec,
        ran: Result<Ran, crate::launch::LaunchError>,
        service_run: Option<u64>,
    ) -> pb::Finished {
        if let Ok(Ran {
            start: Some(start),
            forked,
            ..
        }) = &ran
        {
            self.metrics
                .task_started(if *forked { "fork" } else { "spawn" }, start);
        }
        let ran_ok = ran.is_ok();
        let finished = match ran {
            Ok(ran) => finished(&spec.attempt_id, &spec.task, &ran),
            Err(error) => failed_before_start(&spec.attempt_id, START_FAILED, &error.to_string()),
        };
        if ran_ok
            && spec.cleanup_handles.is_none()
            && let (TaskKind::Extension { name, .. }, Some(run)) = (&spec.task.kind, service_run)
        {
            let timed_out = finished.status == i32::from(pb::AttemptStatus::TimedOut);
            self.services.attempt_ended(name, run, timed_out);
        }
        finished
    }

    /// An extension attempt's connection to its service (decision 518); none for any other
    /// attempt, or an extension without one.
    /// A Python task's, sensor's or trigger's calls to the services its DAG says it uses
    /// (decision 536); none when it uses none.
    fn callers(&self, spec: &AttemptSpec) -> Option<Arc<crate::service::Callers>> {
        use schedr_extension::protocol::ServiceCaller;
        let uses: BTreeMap<String, Vec<String>> = spec
            .task
            .settings
            .services
            .iter()
            .map(|service| (service.name.clone(), service.versions.clone()))
            .collect();
        if uses.is_empty() {
            return None;
        }
        // A trigger's function is a task of kind `sensor` too: the trigger first.
        let caller = if spec.trigger.is_some() {
            ServiceCaller::Trigger
        } else if matches!(spec.task.kind, TaskKind::Sensor { .. }) {
            ServiceCaller::Sensor
        } else {
            ServiceCaller::Task
        };
        Some(Arc::new(crate::service::Callers::new(
            self.services.clone(),
            (caller, &spec.attempt_id),
            uses,
        )))
    }

    async fn service_link(
        &self,
        spec: &AttemptSpec,
    ) -> Result<Option<crate::service::Link>, String> {
        let TaskKind::Extension { name, version, .. } = &spec.task.kind else {
            return Ok(None);
        };
        if !self.services.has(name) {
            return Ok(None);
        }
        let task = schedr_extension::protocol::ServiceTask {
            name: name.clone(),
            version: version.clone(),
        };
        self.services
            .connect(&spec.attempt_id, task)
            .await
            .map(Some)
            .map_err(|why| refusal_detail(name, &why))
    }

    /// Where an extension task's metrics go (decision 513); none for any other task.
    fn figured(&self, task: &schedr_model::Task) -> Option<crate::reports::Figured> {
        let schedr_model::TaskKind::Extension { name, version, .. } = &task.kind else {
            return None;
        };
        let plugin = self.setup.extensions.get(name)?;
        Some(crate::reports::Figured {
            figures: self.metrics.extensions.clone(),
            extension: name.clone(),
            version: version.clone(),
            configured: plugin.declarations.clone(),
            max_series: plugin.max_series,
        })
    }

    async fn run_attempt(
        &self,
        mut spec: AttemptSpec,
        mut plan: Plan,
        stop: Stops,
        spawned: Spawned,
        ended: TaskEnded,
    ) -> pb::Finished {
        let fetching = Instant::now();
        let _ = tokio::fs::create_dir_all(&self.setup.log_dir).await;
        let timeout = spec.timeout();
        let mut stop = stop;
        // A slow storage gives way to a cancel, a drain's interrupt or the timeout: nothing
        // has started, so nothing needs stopping.
        let fetched = tokio::select! {
            fetched = self.fetch_secrets(&mut spec, &mut plan) => Ok(fetched),
            reason = stop.next_reason() => Err(reason),
            () = sleep_for(timeout) => Err(StopReason::TimedOut),
        };
        let secrets = match fetched {
            Ok(Ok(secrets)) => secrets,
            Ok(Err(finished)) => return *finished,
            Err(reason) => return stopped_before_start(&spec, reason, fetching.elapsed()),
        };
        let elapsed = fetching.elapsed();
        let timeout = timeout.map(|timeout| timeout.saturating_sub(elapsed));
        // Fetching may finish in the same poll as its deadline: do not start a process
        // with no time left, whichever branch of the select won.
        if timeout.is_some_and(|left| left.is_zero()) {
            return stopped_before_start(&spec, StopReason::TimedOut, elapsed);
        }
        let python = matches!(plan, Plan::Python { .. });
        let mut handles =
            AttemptHandles::new(spec.task.cleanup.as_ref(), Arc::clone(&secrets.mask));
        if let Some(journal) = &spec.journal {
            handles = handles.journaled(journal.clone(), spec.attempt_id.clone());
        }
        if let Some(sink) = &spec.handle_sink {
            handles = handles.forwarded(sink.clone());
        }
        let handles = Arc::new(handles);
        let timeouts = &self.setup.timeouts;
        let mut reports = crate::reports::AttemptReports::new(Arc::clone(&secrets.mask)).limited(
            timeouts.extension_reports_per_second,
            timeouts.extension_reports_at_once,
        );
        if let Some(sink) = &spec.report_sink {
            reports = reports.forwarded(sink.clone());
        }
        if let Some(figured) = self.figured(&spec.task) {
            reports = reports.figured(figured);
        }
        let reports = Arc::new(reports);
        let started = AtomicBool::new(false);
        let shared = Shared {
            secrets: &secrets,
            handles: &handles,
            reports: &reports,
            started: &started,
            spawned: &spawned,
        };
        let mut finished = Box::pin(self.run_planned(&spec, plan, timeout, stop, shared)).await;
        ended_with_secrets(&mut finished, &secrets, python);
        if let Some(cleanup) = &spec.task.cleanup
            && started.load(Ordering::SeqCst)
        {
            ended(finished.clone());
            // Dropped, the attempt is no longer this worker's: what it reports here is ignored.
            let pass = match spec.cleanup_gate.clone() {
                Some(gate) => gate.passes().await,
                None => Some(Pass::All),
            };
            if let Some(pass) = pass {
                if let Pass::From(from) = pass {
                    handles.skip(from);
                }
                let rest = matches!(pass, Pass::From(_));
                // Boxed: a cleanup's future is large, and runs once per attempt.
                finished.cleanup = Box::pin(self.run_cleanup(&spec, cleanup, shared, rest)).await;
            }
        }
        let log = self.setup.log_file(&spec.attempt_id);
        // Read on demand while it ran: too short to mask, warned now.
        let short = too_short_lines(&secrets, self.secrets.min_mask_length);
        append_log(&log, &(short + &masked_lines(&secrets))).await;
        finished
    }

    /// Fetches the secrets the attempt needs, then plans it again with their values (it was
    /// planned with stand-ins). A failure ends it: nothing runs with a missing secret.
    async fn fetch_secrets(
        &self,
        spec: &mut AttemptSpec,
        plan: &mut Plan,
    ) -> Result<Arc<AttemptSecrets>, Box<pb::Finished>> {
        let needed = spec.needed_secrets();
        let fail = |kind: &str, message: &str| {
            Box::new(failed_before_start(&spec.attempt_id, kind, message))
        };
        let secrets = AttemptSecrets::fetch(
            Arc::clone(&self.secrets),
            &needed,
            spec.task.secrets.clone(),
        )
        .await
        .map_err(|e| fail(e.kind(), &e.to_string()))?
        .with_connections(Arc::clone(&spec.connections), spec.task.connections.clone())
        .with_connection_dir(self.setup.connection_dir.join(&spec.attempt_id));
        secrets
            .open_declared()
            .await
            .map_err(|e| fail(e.kind(), &e.to_string()))?;
        if needed.is_empty() && spec.task.secrets.is_empty() && !secrets.has_connections() {
            // Nothing to fetch or mask; kept to remember a read refused as undeclared, the
            // attempt's error kind if it then fails (decision 168).
            return Ok(Arc::new(secrets));
        }
        if let TaskKind::Command { connection_env, .. } = &spec.task.kind {
            spec.connection_env = command_connections(&secrets, connection_env)
                .await
                .map_err(|(kind, message)| fail(kind, &message))?;
        }
        spec.secrets = secrets.fetched();
        spec.mask = Mask(Some(Arc::clone(&secrets.mask)));
        let planned = match &spec.code_dir {
            Some(dir) => plan_at(spec, &self.setup, dir),
            None => crate::attempt::plan(spec, &self.setup),
        };
        *plan = planned.map_err(|not_run| match not_run {
            NotRun::Failed { kind, message } => fail(&kind, &message),
            // Started already: what can't run now fails.
            NotRun::Rejected { detail, .. } => fail(DAG_FILE_MISSING, &detail),
        })?;
        let short = too_short_lines(&secrets, self.secrets.min_mask_length);
        append_log(&self.setup.log_file(&spec.attempt_id), &short).await;
        Ok(Arc::new(secrets))
    }

    /// The cleanup of an attempt an earlier agent left: with its kept code (a missing copy is
    /// a failed cleanup) and its secrets fetched again.
    async fn kept_cleanup(
        &self,
        spec: &mut AttemptSpec,
        handles: Vec<CleanupHandle>,
        spawned: &Spawned,
    ) -> Option<pb::CleanupResult> {
        let failed = |kind: &str, summary: Vec<u8>| {
            Some(pb::CleanupResult {
                status: pb::CleanupStatus::Failed.into(),
                error_kind: kind.to_owned(),
                error_summary_json: summary,
                ..pb::CleanupResult::default()
            })
        };
        let Some(cleanup) = spec.task.cleanup.clone() else {
            return Some(pb::CleanupResult {
                status: pb::CleanupStatus::NotNeeded.into(),
                ..pb::CleanupResult::default()
            });
        };
        // Only the cleanup runs: what the task itself needed doesn't matter here.
        use_cleanup_script(&mut spec.task);
        if let Some(dir) = [&spec.code_dir, &spec.script_dir]
            .into_iter()
            .flatten()
            .find(|dir| !dir.exists())
        {
            let message = format!("the attempt's code is gone from `{}`", dir.display());
            let summary = ErrorSummary::json("CodeGone", &message).into_bytes();
            return failed(DAG_FILE_MISSING, summary);
        }
        let _ = tokio::fs::create_dir_all(&self.setup.log_dir).await;
        spec.stand_in_secrets();
        let planned = match &spec.code_dir {
            Some(dir) => plan_at(spec, &self.setup, dir),
            None => crate::attempt::plan(spec, &self.setup),
        };
        let mut plan = match planned {
            Ok(plan) => plan,
            Err(NotRun::Failed { kind, message }) => {
                return failed(
                    &kind,
                    ErrorSummary::json("CleanupNotRun", &message).into_bytes(),
                );
            }
            Err(NotRun::Rejected { detail, .. }) => {
                let summary = ErrorSummary::json("CleanupNotRun", &detail).into_bytes();
                return failed(DAG_FILE_MISSING, summary);
            }
        };
        // A slow storage can't hold the slot for ever: this is the cleanup's time.
        let timeout = cleanup
            .timeout_ms
            .map_or(self.setup.timeouts.cleanup, Duration::from_millis);
        let secrets = match tokio::time::timeout(timeout, self.fetch_secrets(spec, &mut plan)).await
        {
            Ok(Ok(secrets)) => secrets,
            Ok(Err(finished)) => return failed(&finished.error_kind, finished.error_summary_json),
            Err(_) => {
                let message = "the cleanup's secrets weren't read within its timeout";
                let summary = ErrorSummary::json("CleanupNotRun", message).into_bytes();
                return failed(CLEANUP_TIMED_OUT, summary);
            }
        };
        let handles = Arc::new(AttemptHandles::restored(handles, Arc::clone(&secrets.mask)));
        if let Some(from) = spec.cleanup_rest {
            handles.skip(from as usize);
        }
        // A cleanup's own reports: its status and links are its run's, kept as an attempt's;
        // its metrics its extension's.
        let mut reports = crate::reports::AttemptReports::new(Arc::clone(&secrets.mask));
        if let Some(figured) = self.figured(&spec.task) {
            reports = reports.figured(figured);
        }
        let reports = Arc::new(reports);
        let started = AtomicBool::new(true);
        let shared = Shared {
            secrets: &secrets,
            handles: &handles,
            reports: &reports,
            started: &started,
            spawned,
        };
        Box::pin(self.run_cleanup(spec, &cleanup, shared, spec.cleanup_rest.is_some())).await
    }

    /// Runs the attempt's cleanup, in a fresh process each try, with the same budget and
    /// watchdog as the task. Nothing stops it but its own timeout: a cancel doesn't (decision
    /// 219). The slot stays taken through its tries and delays. `rest`: on the handles the
    /// master didn't have only (B169), as said in its result. `None`: the master said it isn't
    /// this worker's any more (B255), or the gate dropped it; nothing of it ran here.
    async fn run_cleanup(
        &self,
        spec: &AttemptSpec,
        cleanup: &TaskCleanup,
        shared: Shared<'_>,
        mut rest: bool,
    ) -> Option<pb::CleanupResult> {
        shared.handles.close();
        let mut spec = spec.clone();
        spec.task.outcomes = default_outcomes();
        match (&mut spec.task.kind, &cleanup.run) {
            (
                TaskKind::Command {
                    command, resource, ..
                },
                CleanupRun::Command(line),
            ) => {
                command.clone_from(line);
                // A setup's own cleanup (for a setup failing halfway) reports no value.
                *resource = None;
            }
            (TaskKind::Script { .. }, CleanupRun::Script { .. }) => {
                use_cleanup_script(&mut spec.task);
            }
            // An extension's plugin is run again, told its handles (decision 510).
            (TaskKind::Python { .. }, CleanupRun::Python)
            | (TaskKind::Extension { .. }, CleanupRun::Extension) => {
                spec.cleanup_handles = Some(shared.handles.list());
            }
            // Refused when the DAG is stored; run as it is, it would run the task again.
            _ => {
                let message = "the task's cleanup doesn't match its kind";
                return Some(pb::CleanupResult {
                    status: pb::CleanupStatus::Failed.into(),
                    error_kind: "invalid_cleanup".to_owned(),
                    error_summary_json: ErrorSummary::json("InvalidCleanup", message).into_bytes(),
                    ..pb::CleanupResult::default()
                });
            }
        }
        let log = self.setup.log_file(&spec.attempt_id);
        let timeout = cleanup
            .timeout_ms
            .map_or(self.setup.timeouts.cleanup, Duration::from_millis);
        // With `cleanup_anywhere`, each try waits at a barrier for the master's word (B255,
        // decision 504), forked or spawned.
        let barrier = self.cleanup_barrier(&spec, cleanup);
        let mut result = pb::CleanupResult::default();
        let mut try_number = 1;
        let mut unanswered = false;
        while try_number <= cleanup.retries.saturating_add(1) {
            if unanswered {
                // Nothing ran: the master's word is waited for again, not a retry's delay.
                match spec.cleanup_gate.clone() {
                    Some(gate) => {
                        gate.passes().await?;
                    }
                    None => tokio::time::sleep(UNANSWERED_AGAIN).await,
                }
            } else if try_number > 1 {
                tokio::time::sleep(Duration::from_millis(cleanup.retry_delay_ms)).await;
            }
            rest |= take_rest(&mut spec, shared.handles);
            // Its Parcels numbered apart from the task's, from 0 each try (agy's review of
            // M5.5d1 and d3).
            spec.api = spec.api.as_ref().map(ApiCaller::for_cleanup);
            append_log(&log, &format!("cleanup: try {try_number}\n")).await;
            let (planned, word, left) = self
                .ready_try(&spec, (rest, timeout), barrier.as_ref())
                .await;
            let (_sender, stops) = Stops::new();
            let mut ended = match planned {
                Ok(plan) => {
                    let python = matches!(plan, Plan::Python { .. });
                    let mut ended =
                        Box::pin(self.run_planned(&spec, plan, Some(left), stops, shared)).await;
                    ended_with_secrets(&mut ended, shared.secrets, python);
                    ended
                }
                Err(NotRun::Failed { kind, message }) => {
                    failed_before_start(&spec.attempt_id, &kind, &message)
                }
                Err(NotRun::Rejected { detail, .. }) => {
                    failed_before_start(&spec.attempt_id, DAG_FILE_MISSING, &detail)
                }
            };
            match barrier_word(word, &log).await {
                crate::barrier::Word::Refused => return None,
                crate::barrier::Word::Unanswered => {
                    unanswered = true;
                    continue;
                }
                crate::barrier::Word::Passed | crate::barrier::Word::NeverWaited => {}
            }
            unanswered = false;
            result.tries = try_number;
            result.rest = rest;
            result.duration_ms += ended.duration_ms.unwrap_or(0);
            if ended.status == i32::from(pb::AttemptStatus::Success) {
                result.status = pb::CleanupStatus::Ok.into();
                result.error_kind.clear();
                result.error_summary_json.clear();
                return Some(result);
            }
            result.status = pb::CleanupStatus::Failed.into();
            result.error_kind = std::mem::take(&mut ended.error_kind);
            result.error_summary_json = std::mem::take(&mut ended.error_summary_json);
            try_number += 1;
        }
        result.rest = rest;
        Some(result)
    }

    /// A cleanup try once its services are ready ([`Self::plan_try`]), and what is left of its
    /// `timeout`: its services first, all of them ready at once, before anything of the try
    /// starts (its barrier's wait included), the wait within its timeout (B309, decision note
    /// 62; agy's review: a barrier's wait ran out during it, and a wait past the timeout told
    /// of a fork server's shim). Not ready within it, the try fails saying which.
    async fn ready_try(
        &self,
        spec: &AttemptSpec,
        (rest, timeout): (bool, Duration),
        barrier: Option<&Result<(crate::barrier::CleanupAsk, PathBuf), NotRun>>,
    ) -> (
        Result<Plan, NotRun>,
        Option<crate::barrier::BarrierWord>,
        Duration,
    ) {
        // Without services, nothing to wait for (agy's second review: a timeout at its edge
        // blamed none).
        if self.cleanup_services(spec).is_empty() {
            let (planned, word) = self.plan_try(spec, rest, barrier);
            return (planned, word, timeout);
        }
        let waiting = std::time::Instant::now();
        let ready = tokio::time::timeout(timeout, self.cleanup_services_back(spec)).await;
        let left = timeout.saturating_sub(waiting.elapsed());
        if ready.is_ok() && !left.is_zero() {
            let (planned, word) = self.plan_try(spec, rest, barrier);
            return (planned, word, left);
        }
        let failed = NotRun::Failed {
            kind: CLEANUP_TIMED_OUT.to_owned(),
            message: self.services_not_back(spec, timeout),
        };
        (Err(failed), None, left)
    }

    /// The services a cleanup try of `spec` needs: its extension's, and those its code calls
    /// (decision 536).
    fn cleanup_services(&self, spec: &AttemptSpec) -> Vec<String> {
        let own = match &spec.task.kind {
            TaskKind::Extension { name, .. } if self.services.has(name) => Some(name.clone()),
            _ => None,
        };
        let mut names: Vec<String> = own
            .into_iter()
            .chain(spec.task.settings.services.iter().map(|s| s.name.clone()))
            .collect();
        names.sort();
        names.dedup();
        names
    }

    /// Waits until none of a cleanup try's services is coming back (starting, restarting or
    /// turned off) at the same time: each wait ended, all are looked at again (agy's review: one
    /// at a time, the first could crash while the second was waited for).
    async fn cleanup_services_back(&self, spec: &AttemptSpec) {
        let names = self.cleanup_services(spec);
        while let Some(name) = names.iter().find(|name| {
            self.services
                .state(name)
                .is_some_and(|state| state.coming_back())
        }) {
            self.services.back(name).await;
        }
    }

    /// Why a cleanup try didn't start within `timeout`: each of its services still coming back.
    fn services_not_back(&self, spec: &AttemptSpec, timeout: Duration) -> String {
        let waiting: Vec<String> = self
            .cleanup_services(spec)
            .into_iter()
            .filter_map(|name| {
                let state = self.services.state(&name)?;
                state
                    .coming_back()
                    .then(|| format!("`{name}`: {}", state.not_ready("").unwrap_or_default()))
            })
            .collect();
        let timeout = jiff::SignedDuration::try_from(timeout).unwrap_or(jiff::SignedDuration::MAX);
        if waiting.is_empty() {
            // Ready by the time it was looked at again: the wait used up the timeout.
            return format!(
                "its services weren't ready in time: the cleanup's timeout ({timeout:#}) ran out while it waited for them"
            );
        }
        format!(
            "its services weren't ready within the cleanup's timeout ({timeout:#}): {}",
            waiting.join("; ")
        )
    }

    /// A cleanup try's plan, behind its barrier if it has one, and the barrier's word to come.
    fn plan_try(
        &self,
        spec: &AttemptSpec,
        rest: bool,
        barrier: Option<&Result<(crate::barrier::CleanupAsk, PathBuf), NotRun>>,
    ) -> (Result<Plan, NotRun>, Option<crate::barrier::BarrierWord>) {
        let planned = match &spec.code_dir {
            Some(dir) => plan_at(spec, &self.setup, dir),
            None => crate::attempt::plan(spec, &self.setup),
        };
        match (planned, barrier) {
            (Ok(plan), Some(Ok((ask, exec)))) => {
                let drain = self.setup.timeouts.output_drain;
                match crate::barrier::put((&spec.attempt_id, rest), ask, exec, plan, drain) {
                    Ok(put) => (Ok(put.plan), Some(put.word)),
                    Err(not_run) => (Err(not_run), None),
                }
            }
            // No barrier to wait at: it doesn't start (Codex's review).
            (Ok(_), Some(Err(not_run))) => (Err(not_run.clone()), None),
            (planned, _) => (planned, None),
        }
    }

    /// What a `cleanup_anywhere` cleanup's tries ask with, and `schedr task-exec` to wait in
    /// (B255, decision 504); `None` when it asks nothing. Without `schedr` itself, an error: it
    /// can't start unasked (Codex's review).
    fn cleanup_barrier(
        &self,
        spec: &AttemptSpec,
        cleanup: &TaskCleanup,
    ) -> Option<Result<(crate::barrier::CleanupAsk, PathBuf), NotRun>> {
        let ask = spec.cleanup_ask.as_ref().filter(|_| cleanup.anywhere)?;
        Some(match &self.setup.memory.task_exec {
            Some(exec) => Ok((ask.clone(), exec.clone())),
            None => Err(NotRun::Failed {
                kind: START_FAILED.to_owned(),
                message: "can't ask the master before the cleanup: `schedr task-exec` isn't \
                          found"
                    .to_owned(),
            }),
        })
    }

    /// Where `spec`'s watchdog records what it sees, and the task counted in the heartbeat's
    /// memory with it while the second value lives (decision 463).
    fn watched(&self, spec: &AttemptSpec) -> (SharedSeen, crate::memory::Watched) {
        let seen = SharedSeen::default();
        let watched = self.running_memory.watch(
            schedr_model::usage::TaskMemory {
                attempt_id: spec.attempt_id.clone(),
                dag_id: spec.run.dag_id.clone(),
                run_id: spec.run.run_id.clone(),
                task_id: spec.task.id.to_string(),
                map_index: spec.run.map_index,
                bytes: 0,
            },
            seen.clone(),
        );
        (seen, watched)
    }

    /// A command task's context channel: its run, secrets, handles, resource and API.
    fn command_ctx(
        &self,
        spec: &AttemptSpec,
        (secrets, handles): (&Arc<AttemptSecrets>, &Arc<AttemptHandles>),
        resource: Option<&Arc<AttemptResource>>,
        reports: &Arc<crate::reports::AttemptReports>,
    ) -> CtxInfo {
        let mut ctx = CtxInfo::of(&spec.run, AGENT_VERSION);
        ctx.max_connections = self.setup.timeouts.task_connections_open;
        (ctx.secrets, ctx.handles) = (Some(Arc::clone(secrets)), Some(Arc::clone(handles)));
        ctx.resource = resource.cloned();
        ctx.api.clone_from(&spec.api);
        ctx.reports = Some(Arc::clone(reports));
        ctx.parcels.clone_from(&spec.parcels);
        ctx
    }

    async fn run_planned(
        &self,
        spec: &AttemptSpec,
        plan: Plan,
        timeout: Option<Duration>,
        stop: Stops,
        shared: Shared<'_>,
    ) -> pb::Finished {
        let Shared {
            secrets,
            handles,
            reports,
            started,
            spawned: shared_spawned,
        } = shared;
        let limits = Limits {
            timeout,
            grace: spec.cancel_grace,
            interrupt_grace: self.drain_terminate_period,
            poll: self.setup.timeouts.stop_poll,
        };
        let (seen, _reported) = self.watched(spec);
        let memory = self.setup.memory.for_task(spec.task.settings.memory_bytes);
        // The watchdog's kill is one more reason to stop, in the same channel.
        let oom = stop.sender();
        // Declared before the watch, so it is dropped after it on any path (locals go in
        // reverse order), a dropped attempt included.
        let mut hold = None;
        let mut watching = None;
        let spawned = |pid, forked| {
            started.store(true, Ordering::SeqCst);
            // The task's process leads its own group; watched from its first moment.
            watching = Some(watch_group(
                memory.clone(),
                pid,
                seen.clone(),
                oom,
                self.metrics.watchdog_kills.clone(),
                forked,
            ));
            match process_identity(pid) {
                Ok(identity) => shared_spawned(identity, forked),
                Err(error) => warn_unidentified(pid, &error),
            }
        };
        let resource =
            AttemptResource::of(&spec.task, &spec.inputs, Arc::clone(&secrets.mask)).map(Arc::new);
        let callers = self.callers(spec);
        let python_task = |request| PythonTask {
            request,
            secrets: Some(Arc::clone(secrets)),
            handles: Some(Arc::clone(handles)),
            events: None,
            api: spec.api.clone(),
            reports: Some(Arc::clone(reports)),
            service: None,
            callers: callers.clone(),
        };
        let mut service_run = None;
        let ran = match plan {
            // In a process shared with other wait steps: no budget of its own (the host's).
            Plan::Python { process, request }
                if matches!(request.task.kind, schedr_model::TaskKind::Sensor { .. }) =>
            {
                let mut task = python_task(*request);
                task.events = spec.trigger.as_ref().map(|(_, sink)| sink.clone());
                crate::watchers::run_watcher(
                    &self.watchers,
                    &self.setup,
                    &process,
                    task,
                    limits,
                    stop,
                    |pid| {
                        started.store(true, Ordering::SeqCst);
                        match process_identity(pid) {
                            Ok(identity) => shared_spawned(identity, false),
                            Err(error) => warn_unidentified(pid, &error),
                        }
                    },
                )
                .await
            }
            Plan::Python { process, request } => {
                let task = python_task(*request);
                let run = self.run_with_service(
                    (spec, &process),
                    task,
                    (limits, stop),
                    (&mut hold, &mut service_run),
                    spawned,
                );
                Box::pin(run).await
            }
            Plan::Command(process) => {
                let ctx = self.command_ctx(spec, (secrets, handles), resource.as_ref(), reports);
                run_command(&process, Some(ctx), limits, stop, |pid| spawned(pid, false)).await
            }
        };
        // The watchdog stops first; then a forked process's hold goes, and its shim reaps it:
        // nothing signals its group after that.
        drop(watching);
        drop(hold);
        let mut finished = self.finished_of(spec, ran, service_run);
        if let Some(outcome) = resource.as_ref().and_then(|r| r.outcome()) {
            with_resource_value(&mut finished, outcome);
        }
        let seen = *seen.lock().unwrap_or_else(PoisonError::into_inner);
        with_memory(&mut finished, seen, memory.budget);
        finished
    }

    async fn parse_files(
        &self,
        root: String,
        dir: PathBuf,
        files: Vec<String>,
        code: ParseCode,
    ) -> Result<Vec<ParsedFile>, String> {
        // A library in the root is shipped and hashed, never loaded here (decision 305).
        let searched = dir.clone();
        let files =
            tokio::task::spawn_blocking(move || crate::scan::split_dag_files(&searched, files).0)
                .await
                .map_err(|e| e.to_string())?;
        if files.is_empty() {
            return Ok(Vec::new());
        }
        let _ = tokio::fs::create_dir_all(&self.setup.log_dir).await;
        let runner = ProcessParseRunner {
            process: ProcessSpec {
                program: self.setup.python.clone(),
                args: vec![
                    // Not the working directory first: a root's file can't shadow what the runner imports (B178).
                    "-P".to_owned(),
                    "-m".to_owned(),
                    "schedr.runner".to_owned(),
                    "parse".to_owned(),
                ],
                env: self
                    .setup
                    .agent_env
                    .iter()
                    // As a task's (`PYTHONPATH` changes what imports find).
                    .filter(|(name, _)| {
                        crate::env::is_allowed(name) || self.setup.pass_env.contains(name)
                    })
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
                working_dir: dir.clone(),
                log_file: self.setup.log_dir.join(format!("parse-{root}.log")),
                max_output_size: 64 * 1024,
                mask: crate::mask::Mask::default(),
                start_timeout: self.setup.timeouts.runner_start,
                output_drain: self.setup.timeouts.output_drain,
                barrier: None,
            },
            memory: self.setup.memory.clone(),
            kills: self.metrics.watchdog_kills.clone(),
            forks: self.forks.clone(),
        };
        let mut copies = code.roots;
        copies.insert(root.clone(), dir.clone());
        let request = ParseRequest {
            sys_path: self.setup.sys_path_at(&copies),
            root,
            root_dir: dir.to_string_lossy().into_owned(),
            files,
        };
        crate::parse::parse_files_with(&runner, request, self.parse, &code.scripts)
            .await
            .map_err(|e| e.to_string())
    }
}

/// The code an attempt started on, unless it says itself which it ended on: a moved poke
/// (decision 335).
fn with_code_hash(finished: &mut pb::Finished, started_on: String) {
    if finished.code_hash.is_empty() {
        finished.code_hash = started_on;
    }
}

/// Adds what the watchdog saw to an attempt's `Finished`: its peak memory, and for one killed
/// over its budget the error summary saying so.
pub fn with_memory(finished: &mut pb::Finished, seen: MemorySeen, budget: Option<u64>) {
    finished.peak_memory_bytes = seen.peak;
    if let (Some(used), Some(budget)) = (seen.over, budget)
        && finished.status == i32::from(pb::AttemptStatus::OomKilled)
    {
        finished.error_summary_json =
            ErrorSummary::json(MEMORY_EXCEPTION, &over_budget_message(budget, used)).into_bytes();
    }
}

/// How often the agent's loop beats at least (liveness, see [`Agent::beat`]).
pub const ALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// The most heartbeats between two sends of an unacknowledged result: the gap doubles from
/// one (B41), so a long stall of the master queues a few copies of each result, not one a
/// heartbeat.
pub const MAX_RESEND_GAP: u32 = 32;

/// The largest running tasks a heartbeat names (decision 463): what a node's panel lists; the
/// rest are in `tasks_bytes`.
pub const LARGEST_TASKS: usize = 5;

/// How many times a result is sent again over one session before the agent gives the session
/// up and reconnects: its registration's journal then settles the result (acknowledged, or
/// sent again on `Continue`), and no session queues more copies of a result than this.
pub const MAX_RESENDS: u32 = 8;

/// The exception named in the error summary of an attempt killed over its memory budget.
pub const MEMORY_EXCEPTION: &str = "MemoryBudgetExceeded";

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

/// The next message from the master: one read ahead while gathering a burst first.
async fn next_inbound(
    held: &mut Option<Result<Option<pb::MasterMessage>, tonic::Status>>,
    inbound: &mut tonic::Streaming<pb::MasterMessage>,
) -> Result<Option<pb::MasterMessage>, tonic::Status> {
    if let Some(message) = held.take() {
        return message;
    }
    inbound.message().await
}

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

/// How long the queue's oldest has waited: not always its front, a moved cleanup taken in
/// later going ahead of the tasks waiting (decision note 45; agy's review: the front's age hid
/// how long the tasks behind it waited).
fn oldest_wait(queue: &VecDeque<Queued>) -> Option<Duration> {
    queue.iter().map(|queued| queued.since.elapsed()).max()
}

/// An assignment in the worker's waiting queue (decision 509).
#[derive(Debug)]
struct Queued {
    assign: pb::AssignTask,
    /// Its message's number, held unreported until it starts or goes back (B240): once set.
    sequence: Option<u64>,
    /// When it was taken in.
    since: tokio::time::Instant,
}

/// What a group's assignments before this one take (M5.1b): slots not yet counted as
/// running, and their IDs.
#[derive(Default)]
struct Held {
    tasks: u32,
    wait_steps: u32,
    ids: std::collections::HashSet<String>,
}

impl Held {
    fn add(&mut self, prepared: &Prepared) {
        self.ids.insert(prepared.assign.attempt_id.clone());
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
        attempt_id: String,
        identity: ProcessIdentity,
        forked: bool,
    },
    /// A task with a cleanup: its process ended and the cleanup starts.
    TaskEnded(pb::Finished),
    /// A handle was journaled: on to the master.
    Handle {
        attempt_id: String,
        position: u32,
        handle: CleanupHandle,
    },
    /// A status or link an attempt reported: on to the master (decision 513).
    Report {
        attempt_id: String,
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
        attempt_id: String,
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
        attempt_id: Option<String>,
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

/// An assignment whose `running` record is being written (M5.2d).
struct PendingStart {
    prepared: Prepared,
    /// When its session opened (the lease is checked once it is on disk, decision 281).
    opened: tokio::time::Instant,
}

/// An assignment being started (M5.2d): its record handed to the journal writer, its
/// `Started` not yet sent. Its slot is taken.
#[derive(Debug)]
struct Starting {
    /// The master's number of its assignment, held unreported until it is released.
    sequence: Option<u64>,
    /// A wait step (a watcher slot), not a task.
    wait_step: bool,
    /// Cancelled (or interrupted) meanwhile: it isn't launched.
    stop: Option<StopReason>,
    /// Still unstarted when the master may have counted this worker lost: never launched, even
    /// once a later stamp moves the deadline (Codex's second review of DN14).
    expired: bool,
}

/// An attempt an earlier agent left, its cleanup still to run.
#[derive(Debug)]
struct WaitingCleanup {
    spec: AttemptSpec,
    handles: Vec<CleanupHandle>,
    /// The task's result; `None`: it was running, and is `lost`.
    ended: Option<pb::Finished>,
    /// Only the handles the master didn't have, from this one on (`CLEAN_REST`, B169): its
    /// result says so.
    rest_from: Option<u32>,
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
    triggers: BTreeMap<String, RunningTrigger>,
    /// The last trigger whose poke report a heartbeat took: the next starts after it, so a
    /// heartbeat's budget doesn't always go to the same ones (Codex's review).
    poke_cursor: Option<String>,
    /// How triggers ended while the master was away: told on the next stream, on which they are
    /// still reported as running, or the master would take them as simply gone.
    triggers_ended: BTreeMap<String, pb::TriggerStopped>,
    /// The attempts running, with the way to stop each (taken once it is asked to stop).
    running: BTreeMap<String, StopSender>,
    /// The attempts a fork server forked, until their result is acknowledged: each new session
    /// is told so again, before a result sent again, as that `Started` may not have reached
    /// the master (sent while disconnected, B24).
    forked: BTreeSet<String>,
    /// Those of them that are wait steps, on watcher slots: whether each is a poke.
    wait_steps: BTreeMap<String, bool>,
    /// The attempts in their cleanup, with the task's result (sent again on a reconnect).
    cleaning: BTreeMap<String, pb::Finished>,
    /// Attempts an earlier agent left, whose cleanups wait for the master's `Continue`
    /// (decision 248); in `running` too, for their slots.
    waiting: BTreeMap<String, WaitingCleanup>,
    /// What each running task's cleanup needs of a drain (one try's timeout).
    cleanup_room: BTreeMap<String, Duration>,
    /// The attempts a drain has stopped.
    stopped: std::collections::BTreeSet<String>,
    /// The gate of each running attempt with `cleanup_anywhere`.
    gates: BTreeMap<String, watch::Sender<Gate>>,
    /// The attempts whose cleanup runs on the handles the master didn't have (B169).
    rest_cleaning: BTreeSet<String>,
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
    unacked: BTreeMap<String, pb::Finished>,
    /// Connections jobs' answers made while no master listened, sent once one does (the
    /// newest [`UNSENT_ANSWERS`]; the master calls an unanswered job lost in time anyway).
    unsent_answers: std::collections::VecDeque<pb::ConnectionJobDone>,
    /// Tasks' API calls not answered yet, by request ID: sent again on a new stream (M4.11h).
    api_calls: BTreeMap<u64, (pb::ApiCall, oneshot::Sender<pb::ApiAnswer>)>,
    /// Cleanups waiting at their barriers for the master's word, by attempt (B255). Not sent
    /// again on a new stream: their processes' waits are short, and a try not answered is made
    /// again.
    cleanup_asks: BTreeMap<String, oneshot::Sender<bool>>,
    /// How long a barrier's process waits: half the lease the master told.
    barrier_wait: watch::Sender<Duration>,
    /// The last API call's request ID.
    api_call_id: u64,
    /// The content hash of each started attempt's root when it started (sent in `Finished`).
    code_hashes: BTreeMap<String, String>,
    /// The content hashes of the other roots' copies a task runs from (its script root, the
    /// other DAG roots on its `sys.path`), while it runs (kept meanwhile).
    other_copies: BTreeMap<String, Vec<String>>,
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
    starting: BTreeMap<String, Starting>,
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

/// A command's connections given as variables (`connections={"DB": warehouse}`, decision
/// 184): their files written, their variables merged; two giving one variable are refused.
async fn command_connections(
    secrets: &AttemptSecrets,
    given: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, (&'static str, String)> {
    let mut variables: BTreeMap<String, String> = BTreeMap::new();
    let mut from: BTreeMap<String, &str> = BTreeMap::new();
    for (prefix, name) in given {
        let more = secrets
            .connection_env(name, prefix)
            .await
            .map_err(|e| (e.kind(), e.to_string()))?;
        for (variable, value) in more {
            if let Some(other) = from.insert(variable.clone(), prefix) {
                return Err((
                    crate::attempt::RENDER_FAILED,
                    format!(
                        "`{variable}` is a variable of the connections given as {other} and as \
                         {prefix}: use prefixes that don't start one another"
                    ),
                ));
            }
            variables.insert(variable, value);
        }
    }
    Ok(variables)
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

/// Removes the connection files the previous agent's attempts left (decision 190): all
/// but those of the processes it couldn't stop.
async fn sweep_connection_files(dir: &Path, alive: &std::collections::BTreeSet<String>) {
    let mut entries = match tokio::fs::read_dir(dir).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
        Err(error) => {
            tracing::warn!(dir = %dir.display(), %error, "can't read the connection files' folder");
            return;
        }
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !alive.contains(&name) {
            remove_connection_files(&entry.path()).await;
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
    pub fn running(&self) -> Vec<String> {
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

    /// [`Self::run`]'s sessions, one after another until drained.
    async fn sessions<C, F>(&mut self, connect: C, mut shutdown: watch::Receiver<u32>)
    where
        C: Fn(Option<Duration>) -> F,
        F: Future<Output = Result<MasterClient<Channel>, String>>,
    {
        let requested = *shutdown.borrow_and_update();
        self.shutdown = Some(shutdown);
        self.recover().await;
        self.on_shutdown(requested);
        let timeouts = self.settings.setup.timeouts;
        let mut backoff = timeouts.reconnect_first;
        loop {
            self.registered = false;
            // At most a quarter of the lease (told to `connect`, which shares it among the
            // master's addresses; the timeout here covers the rest): an address that answers nothing leaves time for
            // others within it (B296). Waited for as a session's opening is (B300): results to
            // send keep a drain here a while.
            let limit = self.lease.map(|lease| lease / 4);
            let connecting = async {
                match limit {
                    Some(limit) => tokio::time::timeout(limit, connect(Some(limit)))
                        .await
                        .unwrap_or_else(|_| Err(format!("not connected within {limit:?}"))),
                    None => connect(None).await,
                }
            };
            let Some(connected) = self.waiting_for(connecting, true).await else {
                return;
            };
            let end = match connected {
                Ok(client) => self.session(client).await,
                Err(error) => SessionEnd::Lost(error),
            };
            if self.registered {
                self.silent_tries = 0;
            }
            match end {
                SessionEnd::Stopped => return,
                SessionEnd::Lost(reason) => {
                    if !self.registered && reason == NOT_REGISTERED {
                        self.silent_tries = (self.silent_tries + 1).min(MOST_SILENT_TRIES);
                    }
                    tracing::warn!(reason, "master connection lost; connecting again");
                    self.hold_cleanups();
                }
            }
            if self.registered {
                backoff = timeouts.reconnect_first;
            }
            // The clock's nanoseconds (below 10^9), spread over all of u32 by a
            // multiplicative hash, so the jitter covers its whole range.
            let seed = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.subsec_nanos())
                .wrapping_mul(2_654_435_761);
            if self
                .offline(tokio::time::sleep(jittered(
                    backoff.min(reconnect_cap(timeouts.reconnect_max, self.lease)),
                    seed,
                )))
                .await
                .is_none()
            {
                return;
            }
            backoff = (backoff * 2).min(reconnect_cap(timeouts.reconnect_max, self.lease));
        }
    }

    /// Waits for `work` without a master: what ends meanwhile is still journalled (results
    /// are reported in the next `Register`), and a drain goes on. `None` once drained.
    async fn offline<T>(&mut self, work: impl Future<Output = T>) -> Option<T> {
        self.waiting_for(work, false).await
    }

    /// [`Self::offline`] while a session is being opened (`connecting`): a drain then waits for
    /// unacknowledged results as in a session, a while, since they are about to be sent again
    /// (Grok's review of B151).
    async fn waiting_for<T>(
        &mut self,
        work: impl Future<Output = T>,
        connecting: bool,
    ) -> Option<T> {
        tokio::pin!(work);
        let timeouts = self.settings.setup.timeouts;
        let mut tick = tokio::time::interval(timeouts.drain_tick);
        let mut alive = tokio::time::interval(timeouts.alive);
        loop {
            let (cut_off_at, triggers_at) = (self.cut_off_at(), self.triggers_cut_off_at());
            tokio::select! {
                _ = alive.tick() => self.on_alive(),
                () = at(cut_off_at) => self.stop_cut_off(),
                () = at(triggers_at) => self.stop_triggers_cut_off(),
                out = &mut work => return Some(out),
                Some(done) = self.done_rx.recv() => self.on_done_group(done, None, None).await,
                count = next_request(&mut self.shutdown) => {
                    self.on_shutdown(count);
                }
                _ = tick.tick(), if self.drain.is_some() => {
                    if self.drain_step(connecting) == DrainStep::Finish {
                        return None;
                    }
                }
            }
        }
    }

    /// Fetches an attempt's inputs, which can take long, with the session's timers going on:
    /// its loop waits for this. A chunk is word from the master, unless it comes past the
    /// lease (decision 281). `None` when the master went silent for the lease (on a stream
    /// opened at `opened`): the session ends, and nothing is started.
    async fn fetch_with_timers(
        &mut self,
        client: &mut MasterClient<Channel>,
        attempt_id: &str,
        to_master: &ToMaster,
        (heartbeat, opened): (&mut tokio::time::Interval, tokio::time::Instant),
    ) -> Option<Result<Vec<u8>, String>> {
        let (heard, seen) = watch::channel(self.heard.max(opened));
        let fetching = fetch_inputs(client, attempt_id, &heard, self.lease);
        tokio::pin!(fetching);
        loop {
            self.heard = self.heard.max(*seen.borrow());
            self.publish_deadline();
            let give_up_at = earliest(self.cut_off_at(), self.silent_at(opened));
            let triggers_at = self.triggers_cut_off_at();
            tokio::select! {
                () = at(triggers_at) => self.stop_triggers_cut_off(),
                fetched = &mut fetching => {
                    return match fetched {
                        Fetched::Bytes(bytes) => Some(Ok(bytes)),
                        Fetched::Failed(error) => Some(Err(error)),
                        Fetched::Silent => {
                            self.cut_off_if_late();
                            None
                        }
                    };
                }
                _ = heartbeat.tick() => {
                    self.send_beat(to_master);
                }
                () = at(give_up_at) => {
                    self.heard = self.heard.max(*seen.borrow());
                    if self.silent_too_long(opened) {
                        return None;
                    }
                }
            }
        }
    }

    /// Whether this is a `Registered` older than the lease it states: the master may have
    /// counted this worker lost since, moved its cleanups and taken back what it assigned
    /// with it (decision 281), so its decisions no longer stand; a worker without a lease yet
    /// (its first session) included. Asked again, it answers as things are now.
    fn answer_too_late(message: &master_message::Message, age: Duration) -> bool {
        let master_message::Message::Registered(registered) = message else {
            return false;
        };
        registered.timing.as_ref().is_some_and(|t| {
            t.lease_timeout_ms > 0 && age.as_millis() >= u128::from(t.lease_timeout_ms)
        })
    }

    /// The attempts a drain waits for: not a cleanup waiting for the master, with none to
    /// ask. The journal keeps it.
    fn drain_running(&self) -> usize {
        let held = self
            .gates
            .iter()
            .filter(|(id, gate)| *gate.borrow() == Gate::Held && self.cleaning.contains_key(*id))
            .count();
        self.running
            .len()
            .saturating_add(self.triggers.len())
            .saturating_add(self.starting.len())
            .saturating_sub(self.waiting.len().saturating_add(held))
    }

    /// What the master hears at once on a new stream.
    fn send_state(&mut self, to_master: &ToMaster) {
        if self.drain.is_some() {
            let _ = to_master.send(wrap(worker_message::Message::Draining(pb::Draining {})));
        }
        // All of them, after every registration: each report replaces the master's record.
        self.report_warnings(to_master);
    }

    /// The executor's warnings and this session's clock-skew one, to the master.
    /// The warnings changed (`open`) or no one reports any more: reported, or not watched again
    /// (nothing will change); whether they are still watched.
    fn warnings_changed(&mut self, open: bool, to_master: &ToMaster) -> bool {
        if open {
            self.report_warnings(to_master);
        }
        open
    }

    fn report_warnings(&mut self, to_master: &ToMaster) {
        let mut warnings = self.warnings.borrow_and_update().clone();
        warnings.extend(self.clock_skew.clone());
        let _ = to_master.send(wrap(worker_message::Message::Warnings(pb::Warnings {
            warnings,
        })));
    }

    /// The `Register` opening a session.
    fn register_message(&self, roots: Vec<pb::RootHash>) -> pb::Register {
        pb::Register {
            worker_id: self.settings.worker_id.clone(),
            incarnation_id: self.incarnation.clone(),
            protocol: Some(PROTOCOL_VERSION),
            schedr_version: AGENT_VERSION.to_owned(),
            queues: self.settings.queues.clone(),
            slots: self.settings.slots,
            watcher_slots: self.settings.watcher_slots,
            queue_depth: self.queue_depth(),
            running_triggers: self
                .triggers
                .keys()
                .chain(self.triggers_ended.keys())
                .cloned()
                .collect(),
            log_endpoint: self.settings.log_endpoint.clone(),
            roots,
            secret_storages: self.settings.secrets.names(),
            default_secret_storage: self.settings.secrets.reported_default(),
            extensions: crate::extensions::offers(&self.settings.setup.extensions),
            journal: self.journal_entries(),
            connection: self.connections,
            process_id: self.settings.node.process_id.clone(),
            config_json: self.settings.node.config_json.clone(),
        }
    }

    /// A task with `cleanup_anywhere` gets a gate before its cleanup.
    fn set_gate(&mut self, spec: &mut AttemptSpec) {
        if spec.task.cleanup.as_ref().is_some_and(|c| c.anywhere) {
            let (gate, passes) = watch::channel(Gate::Open);
            self.gates.insert(spec.attempt_id.clone(), gate);
            spec.cleanup_gate = Some(CleanupGate {
                gate: passes,
                deadline: self.deadline.subscribe(),
            });
        }
    }

    /// Tells the cleanup gates when the master's word runs out (`heard` plus the lease).
    fn publish_deadline(&self) {
        let deadline = self.lease_deadline();
        self.deadline.send_if_modified(|now| {
            let changed = *now != deadline;
            *now = deadline;
            changed
        });
    }

    /// When the tasks with `cleanup_anywhere` are stopped, with no word from the master: the
    /// worker lease after the last, as the master counts it lost (decision 252).
    fn cut_off_at(&self) -> Option<tokio::time::Instant> {
        if self.cut_off || self.gates.is_empty() {
            return None;
        }
        self.lease_deadline()
    }

    /// The earlier of the worker lease after the last message received and the moment master
    /// time may have passed the last stamp plus the lease (decision 445): a message held on
    /// its way moved the receipt later than the master's own count. What the cleanup gates
    /// read too (Grok's review: they had only the receipt).
    fn lease_deadline(&self) -> Option<tokio::time::Instant> {
        let lease = self.lease?;
        let received = self.heard + lease;
        Some(
            self.master_cutoff(lease)
                .map_or(received, |at| at.min(received)),
        )
    }

    /// The master-time cutoff: this session's bound, or the one carried over a reconnect.
    fn master_cutoff(&self, lease: Duration) -> Option<tokio::time::Instant> {
        let now = tokio::time::Instant::now();
        let by_master = self
            .master_time
            .cutoff_in(lease, Local::now())
            .map(|wait| now + wait);
        match (by_master, self.carried_cutoff) {
            (Some(at), Some(carried)) => Some(at.min(carried)),
            (at, carried) => at.or(carried),
        }
    }

    /// A session opens: master time starts afresh, the cutoff the last session's stamps set
    /// standing until this one's (Grok's review); its opening on the timer clock.
    fn open_session(&mut self) -> tokio::time::Instant {
        self.connections += 1;
        // The clock, the worker and the connection: workers opening on one clock tick differ.
        let mut seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.subsec_nanos())
            ^ u32::try_from(self.connections & 0xFFFF_FFFF).unwrap_or(0);
        for byte in self.settings.worker_id.bytes() {
            seed = (seed ^ u32::from(byte)).wrapping_mul(16_777_619);
        }
        let seed = seed.wrapping_mul(2_654_435_761);
        self.unanswered_share = 0.8 + 0.2 * f64::from(seed) / f64::from(u32::MAX);
        self.carried_cutoff = self.lease.and_then(|lease| self.master_cutoff(lease));
        self.clock_skew = None;
        self.master_time.open()
    }

    /// The alive tick's checks: the lease deadline again (a suspend the timer clock didn't
    /// count leaves a timer late, Grok's review), the cutoff if due, the sample's age.
    fn on_alive(&mut self) {
        self.alive();
        self.publish_master_reading();
        self.publish_deadline();
        self.cut_off_if_late();
    }

    /// When a stream opened at `opened` is given up with no word from the master, whatever
    /// runs: the lease after the master's last word, or after the stream opened. An assignment
    /// held on its way (a one-way cut) is then never started after the master took it back
    /// at the lease (decision 281, B163).
    fn silent_at(&self, opened: tokio::time::Instant) -> Option<tokio::time::Instant> {
        self.lease.map(|lease| self.heard.max(opened) + lease)
    }

    /// When a registered stream opened at `opened` is left for want of answers (decision 526): the
    /// limit after the master's last word, at most half the lease. It ends the connection only:
    /// the last word, the lease and the cutoff stay, and the next connection replaces this one at
    /// the master (decision 525).
    fn unanswered_at(&self, opened: tokio::time::Instant) -> Option<tokio::time::Instant> {
        // Never before two heartbeats could have been answered (agy's review of M5.3g: a heartbeat
        // longer than the limit left every healthy stream), never past half the lease.
        // The share of the limit as half the lease caps it (agy's second review of M5.3g: a
        // cap below 80 % of it left every worker at the same moment).
        let fewest = self.heartbeat.saturating_mul(2);
        let cap = |limit: Duration| self.lease.map_or(limit, |lease| limit.min(lease / 2));
        let limit = cap(self.settings.setup.timeouts.unanswered);
        let limit = cap(limit.mul_f64(self.unanswered_share).max(fewest));
        self.registered.then(|| self.heard.max(opened) + limit)
    }

    /// When a stream opened at `opened` is left for want of a registration (B297: an address
    /// that accepts and says nothing), whatever the lease, known or not. It doubles after each
    /// try that ended so: a master registers behind its round, and one slow for longer than the
    /// limit would otherwise never get to answer. Only waits end by it: a `Registered` that
    /// arrived is judged by the lease.
    fn unregistered_at(&self, opened: tokio::time::Instant) -> Option<tokio::time::Instant> {
        let limit = self.settings.setup.timeouts.register * (1 << self.silent_tries);
        (!self.registered).then(|| opened + limit)
    }

    /// Whether a stream opened at `opened` has been silent for the lease
    /// ([`Self::silent_at`]); past the lease the tasks are cut off ([`Self::cut_off_if_late`]).
    fn silent_too_long(&mut self, opened: tokio::time::Instant) -> bool {
        let silent = self.gone_silent(opened);
        self.cut_off_if_late() || silent
    }

    /// Whether the master may have counted this worker lost by now: past the lease after its
    /// last word, or after the master last heard it (decision 445, B233), with or without tasks
    /// whose cleanup may move. A queued task doesn't start then (the simulator, M5.2e): its
    /// assignment, ended `lost` meanwhile, would run after the master took it back.
    fn may_be_counted_lost(&self) -> bool {
        self.lease_deadline()
            .is_some_and(|at| at <= tokio::time::Instant::now())
    }

    /// Whether the lease has run out with no word from the master ([`Self::silent_at`]).
    fn gone_silent(&self, opened: tokio::time::Instant) -> bool {
        self.silent_at(opened)
            .is_some_and(|at| at <= tokio::time::Instant::now())
    }

    /// Cuts the tasks off ([`Self::stop_cut_off`]) if the lease has run out since the master's
    /// last word; whether it had.
    fn cut_off_if_late(&mut self) -> bool {
        // The deadlines before the time they are judged at: a cutoff passed reads as the
        // moment it is computed (`master_cutoff`: now plus nothing left), never later.
        let (cut_off_at, deadline) = (self.cut_off_at(), self.lease_deadline());
        let now = tokio::time::Instant::now();
        let late = cut_off_at.is_some_and(|at| at <= now);
        if late {
            self.stop_cut_off();
        } else if deadline.is_some_and(|at| at <= now) {
            // With no task whose cleanup may move, its triggers all the same (B290): the master
            // may have counted it lost and started them elsewhere, from their bookmarks. The
            // stream is kept for the master's word, as without triggers.
            self.stop_triggers_cut_off();
        }
        late
    }

    /// When the triggers running here are stopped for the master's silence: its deadline,
    /// while one runs not stopped yet (Grok's and agy's reviews of M5.2k: only the alive tick
    /// did it, up to its interval late, and never during a fetch).
    fn triggers_cut_off_at(&self) -> Option<tokio::time::Instant> {
        if self.triggers.values().all(|trigger| trigger.cut_off) {
            return None;
        }
        self.lease_deadline()
    }

    /// Stops the triggers running here, each once: their bookmarks are the master's, one
    /// elsewhere takes over from there.
    fn stop_triggers_cut_off(&mut self) {
        for trigger in self.triggers.values_mut().filter(|t| !t.cut_off) {
            trigger.cut_off = true;
            let _ = trigger.stop.send(StopReason::CutOff);
        }
    }

    /// Stops the tasks whose cleanup may move: it mustn't run during them. Their cleanups wait
    /// for the master's answer.
    fn stop_cut_off(&mut self) {
        self.cut_off = true;
        self.hold_cleanups();
        self.stop_triggers_cut_off();
        for id in self.gates.keys() {
            if !self.cleaning.contains_key(id)
                && let Some(stop) = self.running.get(id)
            {
                tracing::warn!(
                    attempt_id = id,
                    "no word from the master: stopping the task"
                );
                let _ = stop.send(StopReason::CutOff);
            }
        }
    }

    /// With no master to ask, a cleanup with `cleanup_anywhere` doesn't start here: it may be
    /// moved (decision 254). One under way goes on (decision 255).
    fn hold_cleanups(&self) {
        for gate in self.gates.values() {
            gate.send_if_modified(|gate| {
                let open = *gate == Gate::Open;
                if open {
                    *gate = Gate::Held;
                }
                open
            });
        }
    }

    /// A shutdown request arrived (`count` so far): the first starts the drain, a later one
    /// interrupts at once. Returns whether the drain just started.
    fn on_shutdown(&mut self, count: u32) -> bool {
        let now = Instant::now();
        if let Some(drain) = &mut self.drain {
            drain.force(now);
            tracing::warn!("asked to stop again: interrupting the running tasks");
            return false;
        }
        if count == 0 {
            return false;
        }
        let mut drain = Drain::new(now, self.settings.drain);
        if count > 1 {
            drain.force(now);
        }
        self.drain = Some(drain);
        tracing::info!(
            running = self.running.len(),
            grace = ?self.settings.drain.grace,
            "draining: no new tasks; the running ones get until the grace period ends"
        );
        true
    }

    /// A stop asked during a session: a drain begun is told to the master (`Draining`), and the
    /// queue given back (decision 509).
    fn shutdown_asked(&mut self, count: u32, to_master: &ToMaster) {
        if self.on_shutdown(count) {
            let draining = worker_message::Message::Draining(pb::Draining {});
            let _ = to_master.send(wrap(draining));
            self.give_back_queue("draining", "the worker is draining", to_master);
        }
    }

    /// The drain's next step; stops the attempts still running when their time is up.
    fn drain_step(&mut self, connected: bool) -> DrainStep {
        let running = self.drain_running();
        let Some(drain) = &mut self.drain else {
            return DrainStep::Wait;
        };
        let now = Instant::now();
        let step = drain.step(now, running, self.unacked.len(), connected);
        // As a poke, they run on elsewhere, losing nothing.
        for trigger in self.triggers.values() {
            let _ = trigger.stop.send(StopReason::Interrupted);
        }
        // Each early enough for one try of its cleanup; one in its cleanup isn't stopped. Also
        // those already being stopped (cancelled, timed out): their SIGKILL comes no later than
        // the drain's (B9).
        for (id, stop) in &self.running {
            let room = self.cleanup_room.get(id).copied().unwrap_or_default();
            // A poke goes at once: it runs on elsewhere, losing nothing (decision 335).
            let poke = self.wait_steps.get(id).copied().unwrap_or(false);
            if !self.cleaning.contains_key(id)
                && (poke || drain.stop_due(now, room))
                && self.stopped.insert(id.clone())
            {
                let _ = stop.send(StopReason::Interrupted);
            }
        }
        // Starts still being journaled: interrupted on the same terms, never launched
        // (Codex's review of M5.2d).
        for starting in self.starting.values_mut() {
            if starting.stop.is_none() && drain.stop_due(now, Duration::ZERO) {
                starting.stop = Some(StopReason::Interrupted);
            }
        }
        if step == DrainStep::Interrupt {
            tracing::warn!(
                running = self.running.len(),
                "the grace period is ending: interrupting the running tasks"
            );
        }
        step
    }

    /// Takes over from a previous incarnation: its unacknowledged results are reported again,
    /// and the processes it left running are stopped and their attempts forgotten (the master
    /// ends them `lost`). A journal that can't be read is logged; assignments are then
    /// rejected until it can be written.
    pub async fn recover(&mut self) {
        let journal = self.journal.clone();
        let records = match tokio::task::spawn_blocking(move || journal.recover()).await {
            Ok(Ok(records)) => records,
            Ok(Err(error)) => {
                tracing::error!(dir = %self.journal.dir().display(), %error, "can't read the journal");
                return;
            }
            Err(error) => {
                tracing::error!(%error, "reading the journal failed");
                return;
            }
        };
        let mut orphans = tokio::task::JoinSet::new();
        let mut ended = BTreeMap::new();
        for (attempt_id, record) in records {
            let process = match record {
                JournalRecord::Finished(finished) => {
                    self.unacked.insert(attempt_id, finished);
                    continue;
                }
                JournalRecord::Running(process) => process,
                JournalRecord::Cleaning(finished, process) => {
                    ended.insert(attempt_id.clone(), finished);
                    process
                }
            };
            let timeouts = self.settings.setup.timeouts;
            orphans.spawn(async move {
                let Some(identity) = process else {
                    return Ok(attempt_id);
                };
                match stop_orphan(identity, timeouts.orphan_grace, timeouts.orphan).await {
                    Ok(Orphan::Gone) => {}
                    Ok(how) => tracing::warn!(
                        attempt_id,
                        pgid = identity.pgid,
                        ?how,
                        "stopped a task process left by the previous agent"
                    ),
                    Err(error) => {
                        // Kept in the journal: the next start tries again.
                        tracing::error!(
                            attempt_id,
                            pgid = identity.pgid,
                            %error,
                            "can't stop a task process left by the previous agent"
                        );
                        return Err(attempt_id);
                    }
                }
                Ok(attempt_id)
            });
        }
        let mut alive = std::collections::BTreeSet::new();
        while let Some(stopped) = orphans.join_next().await {
            match stopped {
                Ok(Ok(attempt_id)) => {
                    let ended = ended.remove(&attempt_id);
                    if !self.wait_for_cleanup(&attempt_id, ended).await {
                        self.forget(&attempt_id).await;
                    }
                }
                Ok(Err(attempt_id)) => {
                    alive.insert(attempt_id);
                }
                Err(_) => {}
            }
        }
        sweep_connection_files(&self.settings.setup.connection_dir, &alive).await;
    }

    /// Sets aside the cleanup of an attempt the previous agent left, if the journal kept what
    /// it needs: it runs on the master's `Continue` (decision 248). Returns whether it did.
    async fn wait_for_cleanup(&mut self, attempt_id: &str, ended: Option<pb::Finished>) -> bool {
        let journal = self.journal.clone();
        let id = attempt_id.to_owned();
        let read = tokio::task::spawn_blocking(move || {
            Ok::<_, std::io::Error>((journal.kept(&id)?, journal.handles(&id)?))
        })
        .await;
        let (kept, journaled) = match read {
            Ok(Ok((Some(kept), handles))) => (kept, handles),
            Ok(Ok((None, _))) => return false,
            // Run without what it needs, it could report success and leave them behind: the
            // master ends its cleanup as not run, which fails the run.
            Ok(Err(error)) => {
                tracing::error!(attempt_id, %error, "can't read a kept attempt; no cleanup here");
                return false;
            }
            Err(error) => {
                tracing::error!(attempt_id, %error, "reading a kept attempt failed");
                return false;
            }
        };
        // A moved cleanup's handles came in its assignment, kept whole before it started.
        let handles = match kept.assign.cleanup_only.as_ref().map(moved_handles) {
            None => journaled,
            Some(Ok(handles)) => handles,
            Some(Err(error)) => {
                tracing::error!(attempt_id, %error, "a moved cleanup's handles don't read");
                return false;
            }
        };
        let mut spec = match AttemptSpec::from_assign(&kept.assign, None) {
            Ok(spec) if spec.task.cleanup.is_some() => spec,
            Ok(_) => return false,
            Err(error) => {
                tracing::warn!(attempt_id, %error, "can't read a kept attempt; its cleanup is lost");
                return false;
            }
        };
        spec.code_dir = kept.code_dir;
        spec.root_copies = kept.root_copies;
        // It calls schedr's API as its attempt did (B341: rebuilt without a caller, every call
        // answered 503).
        spec.api = Some(ApiCaller::of_attempt(&spec.attempt_id, self.api_send()));
        self.ask_for(&mut spec);
        // Its gate too: a later `CLEAN_REST` reaches its tries (Codex's review of B255).
        self.set_gate(&mut spec);
        spec.script_dir = kept.script_dir;
        if let Some(hash) = kept.code_hash {
            self.code_hashes.insert(attempt_id.to_owned(), hash);
        }
        self.remember_other_copies(&spec);
        let (stop, _) = Stops::new();
        self.running.insert(attempt_id.to_owned(), stop);
        let waiting = WaitingCleanup {
            spec,
            handles,
            ended,
            rest_from: None,
        };
        self.waiting.insert(attempt_id.to_owned(), waiting);
        true
    }

    /// The master said `Continue`: a cleanup the previous agent left starts; the task's end is
    /// reported first (`lost`, if it hadn't ended).
    async fn start_waiting(
        &mut self,
        attempt_id: &str,
        waiting: WaitingCleanup,
        to_master: &ToMaster,
    ) {
        let ended = waiting.ended.unwrap_or_else(|| restarted(attempt_id));
        let done = self.done_tx.clone();
        let on_spawn = self.done_tx.clone();
        let id = attempt_id.to_owned();
        let spawned: Spawned = Arc::new(move |identity, forked| {
            let _ = on_spawn.send(Done::Spawned {
                attempt_id: id.clone(),
                identity,
                forked,
            });
        });
        self.task_ended(ended.clone(), Some(to_master)).await;
        let executor = self.executor.clone();
        let (mut spec, handles) = (waiting.spec, waiting.handles);
        spec.cleanup_rest = waiting.rest_from;
        tokio::spawn(async move {
            let finished = executor.cleanup(spec, ended, handles, spawned).await;
            let _ = done.send(Done::Attempt(finished));
        });
    }

    /// A task with a cleanup ended: on disk, then reported.
    async fn task_ended(&mut self, mut finished: pb::Finished, to_master: Option<&ToMaster>) {
        fit_result(&mut finished, self.master_limit);
        // A moved poke says itself which code it ended on (decision 335).
        if let (true, Some(hash)) = (
            finished.code_hash.is_empty(),
            self.code_hashes.get(&finished.attempt_id),
        ) {
            finished.code_hash.clone_from(hash);
        }
        let id = finished.attempt_id.clone();
        self.cleanup_room.remove(&id);
        let record = JournalRecord::Cleaning(finished.clone(), None);
        if let Err(error) = self.record(&id, record).await {
            tracing::warn!(attempt_id = id, %error, "can't record the task's end");
        }
        self.cleaning.insert(id, finished.clone());
        if let Some(to_master) = to_master {
            let _ = to_master.send(task_ended_message(finished));
        }
    }

    /// Records `record` for an attempt in the journal.
    async fn record(&self, attempt_id: &str, record: JournalRecord) -> std::io::Result<()> {
        // What the writer holds first: a write of it queued there mustn't land after this.
        self.flush_journal().await;
        let journal = self.journal.clone();
        let attempt_id = attempt_id.to_owned();
        tokio::task::spawn_blocking(move || journal.write(&attempt_id, &record))
            .await
            .map_err(std::io::Error::other)?
    }

    /// A result the master has: no longer kept, the journal's gauge down by it.
    fn acknowledged(&mut self, attempt_id: &str) {
        if self.unacked.remove(attempt_id).is_some() {
            // Its files removed beside the loop (M5.2d): nothing waits on it.
            self.writer().submit(
                attempt_id,
                crate::journal_writer::Op::Remove,
                Journaled::Acknowledged,
            );
            self.set_slot_gauges();
        }
    }

    /// Removes an attempt from the journal; a failure is logged (the file is then reported
    /// again after a restart, and the master decides on it).
    /// The journal writer, started on first use (inside the runtime).
    fn writer(&mut self) -> &crate::journal_writer::Writer<Journaled> {
        let (journal, done, stall) = (
            self.journal.clone(),
            self.done_tx.clone(),
            self.writer_stall,
        );
        self.writer.get_or_insert_with(|| {
            crate::journal_writer::Writer::start(
                journal,
                move |written| {
                    let _ = done.send(Done::Journaled(written));
                },
                stall,
            )
        })
    }

    /// The journal's write metric for `kind`, once per writer group.
    fn journal_metric(&mut self, kind: &'static str, group: u64, took: Duration) {
        if self.metered.insert(kind, group) != Some(group) {
            self.metrics.journal_written(kind, took);
        }
    }

    /// Waits for every journal write handed to the writer to be on disk.
    async fn flush_journal(&self) {
        if let Some(writer) = &self.writer {
            writer.flush().await;
        }
    }

    async fn forget(&self, attempt_id: &str) {
        // What the writer holds first: a write of it queued there mustn't land after this.
        self.flush_journal().await;
        let journal = self.journal.clone();
        let id = attempt_id.to_owned();
        let removed = tokio::task::spawn_blocking(move || journal.remove(&id))
            .await
            .map_err(std::io::Error::other)
            .and_then(|removed| removed);
        if let Err(error) = removed {
            tracing::warn!(attempt_id, %error, "can't remove the attempt from the journal");
        }
    }

    /// The roots' reported hashes, waiting for each to settle the first time; a DAG root
    /// using a script root this worker lacks is left out (decision 303).
    /// The session's stream to the master opened, `outbound` its messages; the session's end
    /// if it doesn't open: given up at the cutoff or a lease of silence, or stopped. Through
    /// [`Self::offline`]: a stop asked for meanwhile is heard, and a drain that finishes ends
    /// the wait (B151).
    async fn open_stream(
        &mut self,
        client: &mut MasterClient<Channel>,
        outbound: mpsc::UnboundedReceiver<pb::WorkerMessage>,
        opened: tokio::time::Instant,
    ) -> Result<tonic::Streaming<pb::MasterMessage>, SessionEnd> {
        let give_up_at = earliest(self.cut_off_at(), self.silent_at(opened));
        let unregistered_at = self.unregistered_at(opened);
        let opening = async {
            tokio::select! {
                biased;
                control = client.control(UnboundedReceiverStream::new(outbound)) => Some(control),
                () = at(give_up_at) => None,
                () = at(unregistered_at) => Some(Err(tonic::Status::deadline_exceeded(NOT_REGISTERED))),
            }
        };
        match self.waiting_for(opening, true).await {
            None => Err(SessionEnd::Stopped),
            Some(Some(Ok(response))) => Ok(response.into_inner()),
            Some(Some(Err(status))) if status.message() == NOT_REGISTERED => {
                Err(SessionEnd::Lost(NOT_REGISTERED.to_owned()))
            }
            Some(Some(Err(status))) => Err(SessionEnd::Lost(status.to_string())),
            Some(None) => {
                self.cut_off_if_late();
                Err(SessionEnd::Lost(NO_WORD.to_owned()))
            }
        }
    }

    /// The roots' hashes once each has settled; `None` once a drain finished meanwhile: the
    /// waits go through [`Self::offline`], so a root that never settles doesn't hold a stop
    /// (B151).
    async fn hashes(&mut self) -> Option<Vec<pb::RootHash>> {
        let names: Vec<String> = self.watchers.keys().cloned().collect();
        for name in names {
            while let Some(watcher) = self.watchers.get_mut(&name) {
                if watcher.hash().is_some() {
                    break;
                }
                let wait = match watcher.poll(Instant::now()) {
                    Ok(Poll::Settling(wait)) => Some(wait),
                    Ok(_) => None,
                    Err(error) => {
                        tracing::warn!(root = name.as_str(), %error, "can't scan the root");
                        Some(self.settings.poll_interval)
                    }
                };
                if let Some(wait) = wait
                    && self
                        .waiting_for(tokio::time::sleep(wait), true)
                        .await
                        .is_none()
                {
                    return None;
                }
            }
        }
        self.reported = self
            .watchers
            .keys()
            .filter_map(|name| Some((name.clone(), self.reported_hash(name)?)))
            .collect();
        Some(
            self.reported
                .iter()
                .map(|(name, hash)| root_hash(&self.settings.setup, name, hash))
                .collect(),
        )
    }

    /// The hash this worker reports for root `name`, `None` before its first scan or for a
    /// DAG root it can't offer (decision 303). A script root's is its content hash marked as
    /// a script root's, so a parse of the same files as a DAG root never counts for it
    /// (B167); a DAG root's folds in the reported hashes of the script roots it uses (decision
    /// 301) and the content hashes of the other DAG roots, all on its `sys.path` (decision 327,
    /// B173), so a change to any of them is new code for it.
    fn reported_hash(&self, name: &str) -> Option<String> {
        let content = self.watchers.get(name)?.hash()?;
        let scripts = &self.settings.setup.script_roots;
        if scripts.contains_key(name) {
            return Some(fold_hash("script", content, &[]));
        }
        let mut folded = Vec::new();
        // Their content hashes, not their reported ones: DAG roots can import each other.
        for other in self
            .settings
            .setup
            .roots
            .keys()
            .filter(|other| *other != name)
        {
            let hash = self.watchers.get(other)?.hash()?;
            folded.push((format!("dag:{other}"), hash.to_owned()));
        }
        for script in self.uses.get(name).into_iter().flatten() {
            if !scripts.contains_key(script) {
                return None;
            }
            folded.push((script.clone(), self.reported_hash(script)?));
        }
        if folded.is_empty() {
            return Some(content.to_owned());
        }
        Some(fold_hash("dag", content, &folded))
    }

    /// Reports each root whose hash changed since it was last reported: a new hash, or an
    /// empty one for a root withdrawn (decision 303).
    fn report_changes(&mut self, to_master: &ToMaster) {
        self.executor.code_changed(
            self.watchers
                .iter()
                .filter(|(name, _)| !self.settings.setup.script_roots.contains_key(*name))
                .filter_map(|(name, watcher)| {
                    Some((name.clone(), watcher.code_dir()?.to_path_buf()))
                })
                .collect(),
        );
        let names: Vec<String> = self.watchers.keys().cloned().collect();
        for name in names {
            let now = self.reported_hash(&name);
            if now.as_ref() == self.reported.get(&name) {
                continue;
            }
            if now.is_none() {
                let missing: Vec<&str> = self
                    .uses
                    .get(&name)
                    .into_iter()
                    .flatten()
                    .filter(|script| !self.settings.setup.script_roots.contains_key(*script))
                    .map(String::as_str)
                    .collect();
                tracing::warn!(
                    root = name.as_str(),
                    missing = missing.join(", "),
                    "DAG root withdrawn: its DAGs use script roots this worker doesn't have"
                );
            }
            let hash = now.clone().unwrap_or_default();
            match now {
                Some(hash) => self.reported.insert(name.clone(), hash),
                None => self.reported.remove(&name),
            };
            self.stop_parses_of_other_code(&name, &hash);
            let changed = worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged {
                root: Some(root_hash(&self.settings.setup, &name, &hash)),
            });
            let _ = to_master.send(wrap(changed));
        }
    }

    /// Stops the running parses of root `name` other than of `hash` (its code now, empty when
    /// withdrawn): their code isn't this worker's any more.
    fn stop_parses_of_other_code(&mut self, name: &str, hash: &str) {
        let others: Vec<(String, String)> = self
            .parse_stops
            .keys()
            .filter(|(root, of)| root == name && of != hash)
            .cloned()
            .collect();
        for key in others {
            if let Some(stop) = self.parse_stops.remove(&key) {
                tracing::debug!(
                    root = name,
                    hash = key.1.as_str(),
                    "parse of old code stopped"
                );
                let _ = stop.send(());
            }
        }
    }

    /// The master said which script roots each DAG root uses (decision 304).
    fn set_uses(&mut self, roots: Vec<pb::RootUses>, to_master: &ToMaster) {
        self.uses = roots
            .into_iter()
            .map(|uses| (uses.root, uses.script_roots.into_iter().collect()))
            .collect();
        self.report_changes(to_master);
    }

    /// One session with the master: register, then handle messages until the connection ends.
    pub async fn session(&mut self, client: MasterClient<Channel>) -> SessionEnd {
        let end = self.session_stream(client).await;
        // Starts still being journaled aren't this worker's any more (M5.2d).
        self.abandon_starts().await;
        // Nor is its queue: nothing of it is in the journal, so the master takes those back as
        // never started at the registration (decision 509).
        self.queue.clear();
        self.set_queue_gauge();
        end
    }

    /// [`Self::session`]'s stream, until it ends.
    #[allow(clippy::too_many_lines)] // one select over the session's waits, read as one
    async fn session_stream(&mut self, mut client: MasterClient<Channel>) -> SessionEnd {
        let Some(roots) = self.hashes().await else {
            return SessionEnd::Stopped;
        };
        // Unbounded: the loop never waits on the master (its liveness is the agent's own); the
        // messages are few and small (heartbeats, results, reports).
        let (sender, outbound) = mpsc::unbounded_channel::<pb::WorkerMessage>();
        // The session's numbering starts with its `Register`, 0 (B240).
        let opened = self.open_session();
        let to_master = ToMaster::new(sender, self.master_time.outbox());
        let register = self.register_message(roots);
        if to_master
            .send(wrap(worker_message::Message::Register(register)))
            .is_err()
        {
            return SessionEnd::Lost("the outbound stream closed".to_owned());
        }
        let mut inbound = match self.open_stream(&mut client, outbound, opened).await {
            Ok(inbound) => inbound,
            Err(end) => return end,
        };
        self.send_state(&to_master);
        // A new stream: the master has the figures' declarations again with the next ones.
        self.metrics.extensions.connected();
        *self
            .figures_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        let mut warnings_open = true;
        let mut heartbeat = heartbeat_timer(self.heartbeat);
        let mut watch = tokio::time::interval(self.settings.poll_interval);
        let timeouts = self.settings.setup.timeouts;
        let mut tick = tokio::time::interval(timeouts.drain_tick);
        let mut alive = tokio::time::interval(timeouts.alive);
        // Missed checks (a slow turn, the queue empty) aren't made up in a burst: one a period
        // (Codex's review of M5.2e).
        let mut queue_check = heartbeat_timer(timeouts.queue_check);
        // The unacknowledged results' resends (B41: the master failed to store one and kept
        // the stream).
        let mut resends = Resends::limited(timeouts.result_resends, timeouts.result_resend_gap_max);
        // A message read while gathering a burst of assignments, not one of them: handled
        // next, in its turn (M5.1b).
        let mut held_message = None;
        loop {
            let give_up_at = earliest(self.cut_off_at(), self.silent_at(opened));
            tokio::select! {
                () = at(give_up_at) => {
                    self.cut_off_if_late();
                    return SessionEnd::Lost(NO_WORD.to_owned());
                }
                () = at(self.unregistered_at(opened)) => {
                    return SessionEnd::Lost(NOT_REGISTERED.to_owned());
                }
                () = at(self.unanswered_at(opened)), if held_message.is_none() => {
                    // What already waits is read first: a worker frozen past the limit finds its
                    // master's words on waking, not its silence (decision 526).
                    match futures_util::FutureExt::now_or_never(inbound.message()) {
                        Some(arrived) => held_message = Some(arrived),
                        None => return SessionEnd::Lost(UNANSWERED.to_owned()),
                    }
                }
                () = at(self.triggers_cut_off_at()) => self.stop_triggers_cut_off(),
                count = next_request(&mut self.shutdown) => self.shutdown_asked(count, &to_master),
                _ = tick.tick(), if self.drain.is_some() => {
                    if self.drain_step(true) == DrainStep::Finish {
                        let bye = worker_message::Message::Deregister(pb::Deregister {});
                        let _ = to_master.send(wrap(bye));
                        // Our side ends; the master's ends once it has handled everything
                        // (not waited for past the end of the grace period).
                        drop(to_master);
                        let left = self.drain.map_or(timeouts.deregister, |drain| {
                            drain.deregister_by().saturating_duration_since(Instant::now())
                        });
                        let _ = tokio::time::timeout(timeouts.deregister.min(left), async {
                            while let Ok(Some(_)) = inbound.message().await {}
                        })
                        .await;
                        return SessionEnd::Stopped;
                    }
                }
                message = next_inbound(&mut held_message, &mut inbound) => match message {
                    Ok(Some(pb::MasterMessage { message: Some(message), clock })) => {
                        if let Err(end) = self.take_in(&message, clock.as_ref(), opened, &to_master) {
                            return end;
                        }
                        let link = (&to_master, &mut client, (&mut heartbeat, opened));
                        let handled =
                            Box::pin(self.handle_inbound(message, clock.as_ref(), &mut inbound, &mut held_message, link));
                        if let Err(end) = handled.await {
                            return end;
                        }
                        // Past the lease while handling it (a slow fetch of inputs).
                        if self.cut_off || self.gone_silent(opened) {
                            return SessionEnd::Lost(NO_WORD.to_owned());
                        }
                    }
                    Ok(Some(_)) => {}
                    Ok(None) => return SessionEnd::Lost("the master ended the stream".to_owned()),
                    Err(status) => return SessionEnd::Lost(status.to_string()),
                },
                Some(done) = self.done_rx.recv() => {
                    self.on_done_group(done, Some(&to_master), Some(&mut client)).await;
                }
                _ = heartbeat.tick() => {
                    if let Some(end) = self.send_heartbeat(&mut resends, &to_master) {
                        return end;
                    }
                }
                _ = watch.tick() => self.watch(&to_master),
                _ = alive.tick() => self.on_alive(),
                _ = queue_check.tick(), if !self.queue.is_empty() => self.check_queue(&to_master),
                changed = self.warnings.changed(), if warnings_open => {
                    warnings_open = self.warnings_changed(changed.is_ok(), &to_master);
                }
            }
            // A slot freed with tasks queued: the head goes in at once, no round between
            // (decision 509).
            let link = (&mut heartbeat, opened);
            if Box::pin(self.start_queued(&to_master, &mut client, link)).await {
                return SessionEnd::Lost(NO_WORD.to_owned());
            }
        }
    }

    /// Why a message ends the session before anything of it counts: a `Registered` past its
    /// lease ([`Self::answer_too_late`]), or a deposed master's ([`Self::older_leader`]).
    fn refused(
        &mut self,
        message: &master_message::Message,
        clock: Option<&pb::MasterClock>,
        opened: tokio::time::Instant,
    ) -> Option<String> {
        if Self::answer_too_late(message, opened.elapsed()) {
            return Some(TOO_LATE.to_owned());
        }
        self.older_leader(clock)
    }

    /// Why a message stamped `clock` is a deposed master's: its lease epoch is lower than one
    /// seen before (decision 444), and nothing of it counts; `None` otherwise, the highest
    /// epoch noted.
    fn older_leader(&mut self, clock: Option<&pb::MasterClock>) -> Option<String> {
        let epoch = clock?.lease_epoch;
        let (highest, heard) = self.leader_epoch;
        let now = tokio::time::Instant::now();
        if epoch < highest {
            let fenced = match (heard, self.lease) {
                (Some(heard), Some(lease)) => now.duration_since(heard) < lease,
                _ => true,
            };
            if fenced {
                self.metrics.older_epoch.inc();
                return Some(format!(
                    "a master leading with lease epoch {epoch}, after epoch {highest}: deposed, \
                     connecting again"
                ));
            }
            tracing::warn!(
                epoch,
                highest,
                "a master with a lower lease epoch, and none of epoch {highest} for a lease: \
                 its database was restored or replaced; following it"
            );
        }
        self.leader_epoch = (epoch, Some(now));
        None
    }

    /// A master message arrived on the live stream: the master's word, and its clock read
    /// (B225).
    fn heard_master(&mut self, clock: Option<&pb::MasterClock>, to_master: &ToMaster) {
        // A queue kept past the moment the master may have counted this worker lost goes back
        // before a new stamp moves the deadline: the master may have ended its tasks `lost` and
        // tried them elsewhere, and a late answer on the old stream (a heartbeat's, as a cut
        // heals) would let them start (Codex's review of DN14: a task run twice).
        // What is being journaled is marked so: it never starts (Codex's second review).
        if self.may_be_counted_lost() {
            if !self.queue.is_empty() {
                self.give_back_queue(
                    "expired",
                    "the master may have counted this worker lost",
                    to_master,
                );
            }
            for starting in self.starting.values_mut() {
                starting.expired = true;
            }
        }
        self.heard = tokio::time::Instant::now();
        if let Some(clock) = clock {
            to_master.received(clock.sequence);
        }
        let skew = clock.and_then(|clock| self.master_time.heard(clock, Local::now()));
        if self
            .lease
            .is_some_and(|lease| self.master_time.cutoff_in(lease, Local::now()).is_some())
        {
            self.carried_cutoff = None;
        }
        self.publish_deadline();
        self.publish_master_reading();
        let threshold = self.settings.setup.timeouts.clock_skew_warning;
        if let Some(skew) = skew
            && skew > threshold
            && self.clock_skew.is_none()
        {
            // Once a session: wall clocks are for people (cron times, logs), never a deadline.
            tracing::warn!(
                skew_ms = skew.as_millis(),
                "this worker's wall clock differs from the master's beyond the round trip"
            );
            self.clock_skew = Some(pb::WorkerWarning {
                kind: "clock_skew".to_owned(),
                interpreter: String::new(),
                message: format!(
                    "this worker's wall clock differs from the master's by {:.1} s beyond the \
                     round trip: times it shows and logs are off by that much (sync its clock)",
                    skew.as_secs_f64()
                ),
            });
            self.report_warnings(to_master);
        }
    }

    /// The age and round trip of the sample master time is read from, as gauges (decision 448).
    fn publish_master_reading(&mut self) {
        let now = Local::now();
        if let Some(reading) = self.master_time.reading(now) {
            self.sample_sent = Some(now.boot.saturating_sub(reading.age));
            self.metrics
                .master_round_trip
                .set(reading.round_trip.as_secs_f64());
        }
        // With no sample kept (between sessions), the age grows from the last one's.
        if let Some(sent) = self.sample_sent {
            self.metrics
                .master_sample_age
                .set(now.boot.saturating_sub(sent).as_secs_f64());
        }
    }

    /// Sends a heartbeat (numbered, as every message, by the session's sender, B225, B240).
    fn send_beat(&mut self, to_master: &ToMaster) {
        self.publish_master_reading();
        let mut beat = self.heartbeat_message();
        // The pokes' reports while they fit in half the master's limit (Codex's review: 500
        // failing pokes' errors together could pass it, and the master would end the stream);
        // the rest wait for the next heartbeat.
        let budget = (self.master_limit / 2).saturating_sub(prost::Message::encoded_len(&beat));
        let pokes = self.poke_reports(budget);
        if let Some(worker_message::Message::Heartbeat(heartbeat)) = beat.message.as_mut() {
            heartbeat.pokes = pokes;
        }
        let _ = to_master.send(beat);
    }

    /// A heartbeat, and the unacknowledged results due to be sent again; the session's end
    /// if one was sent too often already.
    fn heartbeat_message(&self) -> pb::WorkerMessage {
        let watcher_hosts = self.executor.watcher_hosts();
        let usage = self.usage(&watcher_hosts);
        wrap(worker_message::Message::Heartbeat(pb::Heartbeat {
            free_slots: self.free_slots(),
            free_watcher_slots: self.free_watcher_slots(),
            running_attempt_ids: self.running(),
            running_triggers: self.triggers.keys().cloned().collect(),
            watcher_hosts,
            usage,
            queue_head_age_ms: self.queue_head_age_ms(),
            pokes: Vec::new(),
            extension_figures_json: self.extension_figures(),
            extension_events_json: self.extension_events(),
            services: self
                .executor
                .service_readies()
                .into_iter()
                .map(|(name, readies)| pb::ServiceReadies { name, readies })
                .collect(),
        }))
    }

    /// Its extensions' events since the last heartbeat, oldest first, the newest that fit in a
    /// quarter of the master's limit (agy's review of M5.2i5: with the hidden limit on held
    /// events raised, one heartbeat could pass it); the older ones past it are dropped.
    fn extension_events(&self) -> Vec<Vec<u8>> {
        let mut budget = self.master_limit / 4;
        let events = self.metrics.extensions.take_events();
        let mut sent: Vec<Vec<u8>> = Vec::new();
        for event in events.iter().rev() {
            let Ok(json) = serde_json::to_vec(event) else {
                continue;
            };
            if json.len() > budget {
                break;
            }
            budget -= json.len();
            sent.push(json);
        }
        if sent.len() < events.len() {
            tracing::warn!(
                "{} extension events dropped: past the heartbeat's room",
                events.len() - sent.len()
            );
        }
        sent.reverse();
        sent
    }

    /// Its plugins' figures, once a minute (decision 513): the master keeps a minute's.
    fn extension_figures(&self) -> Vec<Vec<u8>> {
        let mut at = self
            .figures_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if at.is_some_and(|then| then.elapsed() < self.settings.setup.timeouts.figures) {
            return Vec::new();
        }
        *at = Some(Instant::now());
        // Within a quarter of the master's limit (Codex's review of M5.2i5: allowed figures
        // could pass it, and the master would end the stream): a version past it is dropped
        // for this minute, said on its page.
        let mut budget = self.master_limit / 4;
        let mut sent = Vec::new();
        for figures in self.metrics.extensions.take_figures() {
            let Ok(json) = serde_json::to_vec(&figures) else {
                continue;
            };
            if json.len() > budget {
                if figures.declarations.is_some() {
                    self.metrics
                        .extensions
                        .unsent(&figures.extension, &figures.version);
                }
                let why = format!(
                    "a minute's figures dropped: {} bytes, past the heartbeat's {budget} left",
                    json.len()
                );
                tracing::warn!(
                    extension = figures.extension,
                    version = figures.version,
                    "{why}"
                );
                self.metrics
                    .extensions
                    .event(schedr_model::extension::ExtensionEvent::now(
                        &figures.extension,
                        Some(&figures.version),
                        schedr_model::extension::EventKind::Dropped,
                        &why,
                    ));
                continue;
            }
            budget -= json.len();
            sent.push(json);
        }
        sent
    }

    /// How many assigned tasks past its slots it keeps waiting (decision 509).
    const fn queue_depth(&self) -> u32 {
        self.settings.queue_depth
    }

    /// How long its waiting queue's oldest has waited, in ms: 0 with an empty queue.
    fn queue_head_age_ms(&self) -> u64 {
        oldest_wait(&self.queue).map_or(0, |waited| {
            u64::try_from(waited.as_millis()).unwrap_or(u64::MAX)
        })
    }

    /// Whether `assign` waits in the queue: a task or a moved cleanup (not a wait step) finding
    /// no free slot (`held`'s taken too), with room in the queue, while not draining.
    fn queues(&self, assign: &pb::AssignTask, held: &Held) -> bool {
        let id = &assign.attempt_id;
        // One already here (running, starting, its result owed, in this group) isn't queued
        // beside itself: `prepare` ignores it (Codex's review of M5.2e: it ran twice).
        let here = self.running.contains_key(id)
            || self.unacked.contains_key(id)
            || self.starting.contains_key(id)
            || held.ids.contains(id);
        !here
            && self.drain.is_none()
            && !assigned_a_wait_step(assign)
            && self.free_slots() <= held.tasks
            && self.queue.len() < usize::try_from(self.settings.queue_depth).unwrap_or(usize::MAX)
            && !self
                .queue
                .iter()
                .any(|q| q.assign.attempt_id == assign.attempt_id)
    }

    fn set_queue_gauge(&self) {
        self.metrics
            .queued
            .set(i64::try_from(self.queue.len()).unwrap_or(i64::MAX));
    }

    /// The queue's head taken into each free slot (the barrier): prepared and journaled as
    /// any assignment, its number then held by its start or released. Whether the session is
    /// over (cut off or past the lease meanwhile).
    async fn start_queued(
        &mut self,
        to_master: &ToMaster,
        client: &mut MasterClient<Channel>,
        (heartbeat, opened): (&mut tokio::time::Interval, tokio::time::Instant),
    ) -> bool {
        if self.queue.is_empty() || self.free_slots() == 0 {
            return false;
        }
        while self.free_slots() > 0
            && !self.cut_off
            && !self.gone_silent(opened)
            && !self.may_be_counted_lost()
            && let Some(queued) = self.queue.pop_front()
        {
            self.metrics
                .queue_wait
                .observe(queued.since.elapsed().as_secs_f64());
            let id = queued.assign.attempt_id.clone();
            Box::pin(self.assign_group(
                vec![queued.assign],
                to_master,
                client,
                (&mut *heartbeat, opened),
            ))
            .await;
            if let Some(sequence) = queued.sequence {
                match self.starting.get_mut(&id) {
                    Some(starting) if starting.sequence.is_none() => {
                        starting.sequence = Some(sequence);
                    }
                    _ => to_master.release(sequence),
                }
            }
        }
        self.set_queue_gauge();
        self.cut_off || self.gone_silent(opened)
    }

    /// A queued task given back, never started here (`Rejected` withdrawn): ready again at the
    /// master, no retry used; its number released.
    fn give_back(&self, queued: Queued, reason: &str, detail: String, to_master: &ToMaster) {
        tracing::info!(
            attempt_id = queued.assign.attempt_id.as_str(),
            reason,
            "a queued task given back"
        );
        let _ = to_master.send(wrap(worker_message::Message::Rejected(pb::Rejected {
            attempt_id: queued.assign.attempt_id,
            reason: pb::RejectReason::Withdrawn.into(),
            detail,
            service_readies: 0,
        })));
        if let Some(sequence) = queued.sequence {
            to_master.release(sequence);
        }
        self.metrics
            .queue_given_back
            .get_or_create(&crate::metrics::GivenBackLabels {
                reason: reason.to_owned(),
            })
            .inc();
    }

    /// The whole queue given back (a drain).
    fn give_back_queue(&mut self, reason: &str, detail: &str, to_master: &ToMaster) {
        while let Some(queued) = self.queue.pop_front() {
            self.give_back(queued, reason, detail.to_owned(), to_master);
        }
        self.set_queue_gauge();
    }

    /// The queue's head compared with the slow-equals: older, one task goes back from the tail.
    fn check_queue(&mut self, to_master: &ToMaster) {
        let Some(waited) = oldest_wait(&self.queue) else {
            return;
        };
        if self.slow_equals.is_zero() || waited <= self.slow_equals {
            return;
        }
        // From the tail: the tasks behind a moved cleanup first, then the cleanup itself, which
        // the master places into a free slot elsewhere (decision note 45, the user's option A).
        if let Some(tail) = self.queue.pop_back() {
            let detail = format!(
                "its queue's oldest task waited {:.1} s, past the cluster's {:.1} s",
                waited.as_secs_f64(),
                self.slow_equals.as_secs_f64()
            );
            self.give_back(tail, "slow", detail, to_master);
        }
        self.set_queue_gauge();
    }

    /// What the worker uses, by part (decision 463); none without `/proc`.
    fn usage(&self, watcher_hosts: &[pb::WatcherHost]) -> Option<pb::WorkerUsage> {
        let node = crate::memory::this_node()?;
        let (fork_servers_bytes, tasks) = self.executor.memory_parts();
        Some(pb::WorkerUsage {
            process: Some(pb::NodeUsage {
                resident_bytes: node.resident_bytes,
                cpu_seconds: node.cpu_seconds,
                container_bytes: node.container_bytes,
                container_limit_bytes: node.container_limit_bytes,
            }),
            fork_servers_bytes,
            watcher_hosts_bytes: watcher_hosts.iter().map(|h| h.memory_bytes).sum(),
            services_bytes: self.executor.services_memory(),
            tasks_bytes: tasks.iter().map(|t| t.bytes).sum(),
            largest_tasks: tasks
                .into_iter()
                .take(LARGEST_TASKS)
                .map(|t| pb::TaskMemory {
                    attempt_id: t.attempt_id,
                    dag_id: t.dag_id,
                    run_id: t.run_id,
                    task_id: t.task_id,
                    map_index: t.map_index,
                    bytes: t.bytes,
                })
                .collect(),
        })
    }

    fn send_heartbeat(
        &mut self,
        resends: &mut Resends,
        to_master: &ToMaster,
    ) -> Option<SessionEnd> {
        self.send_beat(to_master);
        let Some(due) = resends.due(self.unacked.keys()) else {
            return Some(SessionEnd::Lost(format!(
                "a result is still unacknowledged after {} sends; reconnecting, so the \
                 master's reconciliation settles it",
                resends.most
            )));
        };
        for id in due {
            self.send_again(&id, to_master);
        }
        None
    }

    /// A message from the master handled, taken in already: an assignment with the others
    /// already waiting behind it as one group (M5.1b), anything else alone; each counted as
    /// handled once what it sent is queued (B240). A message read ahead that isn't an
    /// assignment is left in `held` for the next turn of the loop.
    async fn handle_inbound(
        &mut self,
        message: master_message::Message,
        clock: Option<&pb::MasterClock>,
        inbound: &mut tonic::Streaming<pb::MasterMessage>,
        held: &mut Option<Result<Option<pb::MasterMessage>, tonic::Status>>,
        (to_master, client, timers): (
            &ToMaster,
            &mut MasterClient<Channel>,
            (&mut tokio::time::Interval, tokio::time::Instant),
        ),
    ) -> Result<(), SessionEnd> {
        let (heartbeat, opened) = timers;
        let sequence = clock.map_or(0, |c| c.sequence);
        let master_message::Message::AssignTask(first) = message else {
            Box::pin(self.on_master(message, to_master, client, (heartbeat, opened))).await;
            // Handled: what it sent is queued, before anything naming it (B240).
            to_master.handled(sequence);
            return Ok(());
        };
        let mut burst = vec![first];
        let mut sequences = vec![sequence];
        while burst.len() < self.settings.setup.timeouts.starts_per_journal_group {
            match futures_util::FutureExt::now_or_never(inbound.message()) {
                Some(Ok(Some(pb::MasterMessage {
                    message: Some(master_message::Message::AssignTask(next)),
                    clock,
                }))) => {
                    let next = master_message::Message::AssignTask(next);
                    if let Err(end) = self.take_in(&next, clock.as_ref(), opened, to_master) {
                        // The session ends with it: those taken in before it go on as they
                        // would have one by one.
                        let ids: Vec<String> = burst.iter().map(|a| a.attempt_id.clone()).collect();
                        for &sequence in &sequences {
                            to_master.hold(sequence);
                        }
                        Box::pin(self.assign_group(burst, to_master, client, (heartbeat, opened)))
                            .await;
                        self.held_until_started(&ids, &sequences, to_master);
                        return Err(end);
                    }
                    let master_message::Message::AssignTask(next) = next else {
                        unreachable!("built as an assignment above")
                    };
                    burst.push(next);
                    sequences.push(clock.as_ref().map_or(0, |c| c.sequence));
                }
                Some(other) => {
                    *held = Some(other);
                    break;
                }
                None => break,
            }
        }
        let ids: Vec<String> = burst.iter().map(|a| a.attempt_id.clone()).collect();
        for &sequence in &sequences {
            to_master.hold(sequence);
        }
        Box::pin(self.assign_group(burst, to_master, client, (heartbeat, opened))).await;
        self.held_until_started(&ids, &sequences, to_master);
        Ok(())
    }

    /// A burst's assignments handled (B240): each whose start is still being journaled
    /// (M5.2d) stays held, unreported, until its `Started` is queued; the rest are released.
    fn held_until_started(&mut self, ids: &[String], sequences: &[u64], to_master: &ToMaster) {
        for (id, &sequence) in ids.iter().zip(sequences) {
            match self.starting.get_mut(id) {
                Some(starting) if starting.sequence.is_none() => starting.sequence = Some(sequence),
                // Queued (decision 509): held until it starts or goes back.
                _ => match self
                    .queue
                    .iter_mut()
                    .find(|q| q.assign.attempt_id == *id && q.sequence.is_none())
                {
                    Some(queued) => queued.sequence = Some(sequence),
                    None => to_master.release(sequence),
                },
            }
            to_master.handled(sequence);
        }
    }

    /// A message from the master taken in: refused (the session ends) if it isn't this
    /// session's or arrives past the lease, else its clock read.
    fn take_in(
        &mut self,
        message: &master_message::Message,
        clock: Option<&pb::MasterClock>,
        opened: tokio::time::Instant,
        to_master: &ToMaster,
    ) -> Result<(), SessionEnd> {
        if let Some(why) = self.refused(message, clock, opened) {
            return Err(SessionEnd::Lost(why));
        }
        // Past the lease, a message (one held while this worker was frozen, B162, or on its
        // way through a one-way cut, B163) doesn't count as the master's word.
        if self.silent_too_long(opened) {
            return Err(SessionEnd::Lost(NO_WORD.to_owned()));
        }
        self.heard_master(clock, to_master);
        Ok(())
    }

    async fn on_master(
        &mut self,
        message: master_message::Message,
        to_master: &ToMaster,
        client: &mut MasterClient<Channel>,
        (heartbeat, opened): (&mut tokio::time::Interval, tokio::time::Instant),
    ) {
        match message {
            master_message::Message::MaintenanceDrained(drained) => {
                self.executor.maintenance_drained(drained.drained);
            }
            master_message::Message::Registered(registered) => {
                self.registered = true;
                // Drained for maintenance or not, its services told (DN33).
                self.executor.maintenance_drained(registered.drained);
                if registered.max_message_size > 0 {
                    self.master_limit =
                        usize::try_from(registered.max_message_size).unwrap_or(usize::MAX);
                }
                if let Some(timing) = registered.timing.filter(|t| t.heartbeat_interval_ms > 0) {
                    self.heartbeat = Duration::from_millis(timing.heartbeat_interval_ms);
                    *heartbeat = heartbeat_timer(self.heartbeat);
                    self.lease = (timing.lease_timeout_ms > 0)
                        .then(|| Duration::from_millis(timing.lease_timeout_ms));
                    if let Some(lease) = self.lease {
                        self.barrier_wait.send_replace(lease / 2);
                    }
                    self.publish_deadline();
                }
                // Asked on the old stream: an answer may never come, the try is made again.
                self.cleanup_asks.clear();
                self.cut_off = false;
                for decision in registered.decisions {
                    self.decide(&decision, to_master).await;
                }
                for event in self.unstored_events() {
                    let _ = to_master.send(event);
                }
                for stopped in std::mem::take(&mut self.triggers_ended).into_values() {
                    let _ = to_master.send(wrap(worker_message::Message::TriggerStopped(stopped)));
                }
                // What went out on the old stream may not have got there.
                for trigger in self.triggers.values_mut() {
                    trigger.poke.unsent = trigger.poke.at.is_some();
                }
                // What went out on the old stream may not have got there, or its answer back.
                self.api_calls.retain(|_, (_, answer)| !answer.is_closed());
                for (call, _) in self.api_calls.values() {
                    let _ = to_master.send(wrap(worker_message::Message::ApiCall(call.clone())));
                }
                for done in self.unsent_answers.drain(..) {
                    let _ = to_master.send(wrap(worker_message::Message::ConnectionJobDone(done)));
                }
                self.set_uses(registered.script_uses, to_master);
            }
            master_message::Message::ScriptUses(uses) => self.set_uses(uses.roots, to_master),
            master_message::Message::AssignTask(assign) => {
                self.assign(assign, to_master, client, (heartbeat, opened))
                    .await;
            }
            master_message::Message::AssignParse(job) => self.parse(job),
            // Heard: its clock was read as it arrived (B225); its slow-equals kept (decision 509).
            master_message::Message::HeartbeatAck(ack) => {
                self.slow_equals = Duration::from_millis(ack.slow_equals_ms);
            }
            master_message::Message::ConnectionJob(job) => self.connection_job(job),
            master_message::Message::AssignTrigger(assign) => self.take_trigger(assign, to_master),
            master_message::Message::CancelTrigger(cancel) => {
                if let Some(trigger) = self.triggers.get(&cancel.instance_id) {
                    let _ = trigger.stop.send(StopReason::Cancelled);
                }
            }
            master_message::Message::ApiAnswer(answer) => {
                if let Some((_, to)) = self.api_calls.remove(&answer.request_id) {
                    let _ = to.send(answer);
                }
            }
            master_message::Message::CleanupGo(go) => {
                if let Some(to) = self.cleanup_asks.remove(&go.attempt_id) {
                    let _ = to.send(go.go);
                }
            }
            master_message::Message::TriggerEventAck(ack) => {
                if let Some(trigger) = self.triggers.get_mut(&ack.instance_id)
                    && let Some((_, stored)) = trigger.unstored.remove(&ack.seq)
                {
                    let _ = stored.send(());
                }
            }
            master_message::Message::CancelAttempt(cancel) => self.cancel(&cancel, to_master),
            master_message::Message::FinishedAck(ack) => {
                self.forked.remove(&ack.attempt_id);
                self.acknowledged(&ack.attempt_id);
            }
        }
    }

    /// The master cancels an attempt here: running, it is stopped (its slot taken until its
    /// process has ended and reported); being journaled, it isn't launched; queued, it goes
    /// back. A repeated cancel changes nothing.
    fn cancel(&mut self, cancel: &pb::CancelAttempt, to_master: &ToMaster) {
        let reason = if cancel.interrupted {
            StopReason::Interrupted
        } else {
            StopReason::Cancelled
        };
        if let Some(stop) = self.running.get(&cancel.attempt_id) {
            let _ = stop.send(reason);
        } else if let Some(starting) = self.starting.get_mut(&cancel.attempt_id) {
            // Its record still being written (M5.2d): not launched once it is.
            starting.stop = Some(reason);
        } else if let Some(at) = self.queue.iter().position(|q| {
            // A cancel doesn't stop a cleanup (decision 219), a moved one queued either (agy's
            // review: evicted, it went back to the master as given back).
            q.assign.attempt_id == cancel.attempt_id && q.assign.cleanup_only.is_none()
        }) && let Some(queued) = self.queue.remove(at)
        {
            // Queued, never started (decision 509): given back, which the master takes as the
            // cancel's end, no try made.
            let detail = "cancelled while it waited in the queue".to_owned();
            self.give_back(queued, "cancelled", detail, to_master);
            self.set_queue_gauge();
        }
    }

    async fn decide(&mut self, decision: &pb::JournalDecision, to_master: &ToMaster) {
        let id = &decision.attempt_id;
        match pb::AttemptDecision::try_from(decision.decision) {
            Ok(pb::AttemptDecision::Ack) => {
                self.forked.remove(id);
                self.acknowledged(id);
            }
            Ok(pb::AttemptDecision::CleanRest) => {
                // Ended, its cleanup moved without the handles from `cleanup_from` on: they
                // are cleaned here, the master adding the result to the attempt's (B169).
                let from = decision.cleanup_from;
                self.rest_cleaning.insert(id.clone());
                if let Some(gate) = self.gates.get(id) {
                    gate.send_replace(Gate::Rest(from));
                }
                if let Some(mut waiting) = self.waiting.remove(id) {
                    // Left out where the handles are cleaned, once (`AttemptHandles::skip`).
                    waiting.rest_from = Some(from);
                    self.start_waiting(id, waiting, to_master).await;
                }
                // The master ended the task: stopped here, the rest cleaned once it stops.
                if let Some(stop) = self.running.get(id) {
                    let _ = stop.send(StopReason::Cancelled);
                }
            }
            Ok(pb::AttemptDecision::Kill) => {
                self.forked.remove(id);
                self.acknowledged(id);
                if let Some(gate) = self.gates.get(id) {
                    gate.send_replace(Gate::Dropped);
                }
                if self.waiting.remove(id).is_some() {
                    // The master ended it, or it moved: its cleanup isn't run here.
                    self.running.remove(id);
                    self.set_slot_gauges();
                    self.release_code(id);
                    self.forget(id).await;
                    self.collect_code();
                }
                if let Some(stop) = self.running.get(id) {
                    let _ = stop.send(StopReason::Cancelled);
                }
            }
            _ => {
                if let Some(gate) = self.gates.get(id) {
                    gate.send_replace(Gate::Open);
                }
                if self.running.contains_key(id) {
                    if self.forked.contains(id) {
                        let _ = to_master.send(forked_started(id));
                    }
                    self.send_handles(id, to_master).await;
                }
                if let Some(waiting) = self.waiting.remove(id) {
                    self.start_waiting(id, waiting, to_master).await;
                } else if let Some(ended) = self.cleaning.get(id) {
                    // Its report may have gone with the old stream; fitted to the limit now,
                    // as a result sent again is (B47).
                    let mut ended = ended.clone();
                    fit_result(&mut ended, self.master_limit);
                    let _ = to_master.send(task_ended_message(ended));
                } else {
                    if self.unacked.contains_key(id) && self.forked.contains(id) {
                        let _ = to_master.send(forked_started(id));
                    }
                    self.send_again(id, to_master);
                }
            }
        }
    }

    /// Sends an attempt's handles again: some may have gone with the old stream, or never
    /// left (decision 242). The master keeps what it has.
    async fn send_handles(&self, attempt_id: &str, to_master: &ToMaster) {
        let journal = self.journal.clone();
        let id = attempt_id.to_owned();
        let read = tokio::task::spawn_blocking(move || journal.handles(&id)).await;
        match read {
            Ok(Ok(handles)) if !handles.is_empty() => {
                let _ = to_master.send(handles_message(attempt_id.to_owned(), 0, &handles));
            }
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                tracing::warn!(attempt_id, %error, "can't read the handles to send them again");
            }
            Err(error) => tracing::warn!(attempt_id, %error, "reading the handles failed"),
        }
    }

    /// Sends unacknowledged result `id` again, fitted to the master's limit now: it was
    /// journalled under the limit of its time, which a master since may have lowered (B47).
    /// The journal keeps it whole, for a master accepting it.
    fn send_again(&self, id: &str, to_master: &ToMaster) {
        if let Some(finished) = self.unacked.get(id) {
            let mut finished = finished.clone();
            fit_result(&mut finished, self.master_limit);
            let _ = to_master.send(wrap(worker_message::Message::Finished(finished)));
        }
    }

    /// An assignment's inputs fetched from the master when they came apart from it: `None`
    /// when it isn't started, rejected (a failed fetch) or the master gone silent (the session
    /// ends, and the master takes it back at the lease).
    async fn external_inputs(
        &mut self,
        assign: &pb::AssignTask,
        to_master: &ToMaster,
        client: &mut MasterClient<Channel>,
        timers: (&mut tokio::time::Interval, tokio::time::Instant),
    ) -> Option<Option<Vec<u8>>> {
        if !assign.inputs_external {
            return Some(None);
        }
        match self
            .fetch_with_timers(client, &assign.attempt_id, to_master, timers)
            .await?
        {
            Ok(bytes) => Some(Some(bytes)),
            Err(detail) => {
                let rejected = pb::Rejected {
                    attempt_id: assign.attempt_id.clone(),
                    reason: pb::RejectReason::InvalidSpecification.into(),
                    detail,
                    service_readies: 0,
                };
                let _ = to_master.send(wrap(worker_message::Message::Rejected(rejected)));
                None
            }
        }
    }

    async fn assign(
        &mut self,
        assign: pb::AssignTask,
        to_master: &ToMaster,
        client: &mut MasterClient<Channel>,
        timers: (&mut tokio::time::Interval, tokio::time::Instant),
    ) {
        Box::pin(self.assign_group(vec![assign], to_master, client, timers)).await;
    }

    /// A burst of assignments (M5.1b): each prepared up to its journal record, their records
    /// written as one group ([`Journal::write_many`]), then each started (or failed, or
    /// rejected) in order. No `Started` goes before its record is on disk.
    async fn assign_group(
        &mut self,
        assigns: Vec<pb::AssignTask>,
        to_master: &ToMaster,
        client: &mut MasterClient<Channel>,
        timers: (&mut tokio::time::Interval, tokio::time::Instant),
    ) {
        let (heartbeat, opened) = timers;
        let mut ready = Vec::new();
        let mut held = Held::default();
        for assign in assigns {
            // Its inputs fetched from the master first: those before it don't wait on the
            // network, they start now.
            if assign.inputs_external && !ready.is_empty() {
                Box::pin(self.start_group(std::mem::take(&mut ready), to_master, opened)).await;
                // Started now, on disk first (M5.2d): not held up by the fetch. The session's
                // timers go on meanwhile (B325).
                let timers = (&mut *heartbeat, opened);
                Box::pin(self.settle_starts(to_master, client, timers)).await;
                held = Held::default();
            }
            // Cut off (a fetch reaching the cutoff, or the alive tick) or past the lease: the
            // session ends, nothing more of the burst is prepared or started. Nor once the master
            // may have counted this worker lost (Codex's second review of DN14): what came is
            // left unstarted, so the master takes it back (B240).
            if self.cut_off || self.gone_silent(opened) || self.may_be_counted_lost() {
                break;
            }
            // No free slot: it waits for one, nothing of it written yet (decision 509).
            if self.queues(&assign, &held) {
                // A moved cleanup ahead of the waiting tasks, behind the cleanups waiting
                // already (decision 246): it takes the next free slot.
                let at = if assign.cleanup_only.is_some() {
                    self.queue
                        .iter()
                        .take_while(|q| q.assign.cleanup_only.is_some())
                        .count()
                } else {
                    self.queue.len()
                };
                self.queue.insert(
                    at,
                    Queued {
                        assign,
                        sequence: None,
                        since: tokio::time::Instant::now(),
                    },
                );
                self.set_queue_gauge();
                continue;
            }
            let prepared = self
                .prepare(assign, to_master, client, (&mut *heartbeat, opened), &held)
                .await;
            if let Some(prepared) = prepared {
                held.add(&prepared);
                ready.push(prepared);
            }
        }
        Box::pin(self.start_group(ready, to_master, opened)).await;
    }

    /// Prepared assignments' `running` records handed to the journal writer (M5.2d), which
    /// writes them together; each is started once its record is on disk
    /// ([`Self::journaled`]). One refused here goes on at once; a cleanup's kept assignment is
    /// written first, here.
    async fn start_group(
        &mut self,
        ready: Vec<Prepared>,
        to_master: &ToMaster,
        opened: tokio::time::Instant,
    ) {
        for prepared in ready {
            if matches!(prepared.planned, Err(NotRun::Rejected { .. })) {
                Box::pin(self.after_journal(prepared, Ok(()), to_master, false)).await;
                continue;
            }
            #[cfg(test)]
            if !self.journal_stall.0.is_zero() {
                tokio::time::sleep(self.journal_stall.0).await;
                self.journal_stall
                    .1
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            if let Err(error) = self.keep_for_cleanup(&prepared).await {
                let why = Some(self.disk_not_writable(&error));
                Box::pin(self.after_journal(prepared, Err(why), to_master, false)).await;
                continue;
            }
            let id = prepared.spec.attempt_id.clone();
            // Its code noted now, as prepared: a watcher's tick before the record is on disk
            // must neither collect it nor take a newer hash for it (Codex's review of M5.2d).
            self.remember_code(&prepared.assign, &prepared.spec);
            self.starting.insert(
                id.clone(),
                Starting {
                    sequence: None,
                    wait_step: assigned_a_wait_step(&prepared.assign),
                    stop: None,
                    expired: false,
                },
            );
            self.writer().submit(
                &id,
                crate::journal_writer::Op::Write(Box::new(JournalRecord::Running(None))),
                Journaled::Start(Box::new(PendingStart { prepared, opened })),
            );
        }
    }

    /// Waits for the journal writer, then handles what it reported (and anything else done
    /// meanwhile, in order): starts handed to it are launched before the loop is held up. The
    /// session's timers go on meanwhile, as during a fetch
    /// ([`Self::fetch_with_timers`]): heartbeats sent, triggers stopped at their cutoff, and the
    /// wait given up once the lease has run out (B325: a slow disk under load sent nothing but
    /// the registration for 10 s). Given up, what the writer reports later is handled in the
    /// loop, where a start past the lease is refused ([`Self::start_journaled`]).
    async fn settle_starts(
        &mut self,
        to_master: &ToMaster,
        client: &mut MasterClient<Channel>,
        (heartbeat, opened): (&mut tokio::time::Interval, tokio::time::Instant),
    ) {
        if let Some(flushed) = self
            .writer
            .as_ref()
            .map(crate::journal_writer::Writer::flushed)
        {
            tokio::pin!(flushed);
            loop {
                self.publish_deadline();
                let give_up_at = earliest(self.cut_off_at(), self.silent_at(opened));
                let triggers_at = self.triggers_cut_off_at();
                tokio::select! {
                    () = &mut flushed => break,
                    () = at(triggers_at) => self.stop_triggers_cut_off(),
                    _ = heartbeat.tick() => self.send_beat(to_master),
                    () = at(give_up_at) => {
                        // Given up: what finished meanwhile is left to the loop, which ends the
                        // session now. Handled here, an end's own journal write would wait on
                        // the same stalled writer, untimed (Codex's review of B325).
                        if self.silent_too_long(opened) {
                            return;
                        }
                    }
                }
            }
        }
        while let Ok(done) = self.done_rx.try_recv() {
            Box::pin(self.on_done(done, Some((to_master, &mut *client)))).await;
        }
    }

    /// Why an assignment is refused when its journal record can't be written.
    fn disk_not_writable(&self, error: &std::io::Error) -> (pb::RejectReason, String) {
        let detail = format!(
            "can't write the journal in `{}`: {error}; check the worker's data directory",
            self.journal.dir().display()
        );
        (pb::RejectReason::DiskNotWritable, detail)
    }

    /// An assignment's `running` record handled by the writer: started as before (the lease
    /// checked, decision 281), refused, or, cancelled meanwhile, ended without its process.
    /// One the session gave up meanwhile ([`Self::abandon_starts`]) is gone already.
    async fn start_journaled(
        &mut self,
        pending: PendingStart,
        result: std::io::Result<()>,
        to_master: Option<&ToMaster>,
    ) {
        let PendingStart { prepared, opened } = pending;
        let id = prepared.spec.attempt_id.clone();
        let Some(starting) = self.starting.remove(&id) else {
            return;
        };
        let Some(to_master) = to_master else {
            // Not in a session (abandoned with it, so not expected): not started.
            self.drop_code(&id);
            self.forget(&id).await;
            return;
        };
        let outcome = match result {
            Err(error) => Err(Some(self.disk_not_writable(&error))),
            // Cut off or past the lease while journaling: not started (decision 281; Grok's
            // review of M5.1b: the cutoff too, not only the lease). Nor once the master may have
            // counted this worker lost (its master-time deadline, any task: the simulator with a
            // queue, M5.2e), which ends the attempt `lost`.
            Ok(())
                if self.cut_off
                    || self.gone_silent(opened)
                    || self.may_be_counted_lost()
                    || starting.expired =>
            {
                tracing::warn!(
                    attempt_id = id.as_str(),
                    "the lease ran out while the attempt was journaled; not started"
                );
                self.forget(&id).await;
                Err(None)
            }
            Ok(()) => Ok(()),
        };
        // No start deadline: the master takes an assignment back only once this worker's
        // messages show it never started it (B240), so however late it came, it is still this
        // worker's to start.
        match (outcome, starting.stop) {
            (Ok(()), Some(reason)) if !has_cleanup(&prepared) => {
                self.stopped_while_journaled(prepared, reason, to_master);
            }
            (Ok(()), Some(reason)) => {
                // A cleanup's attempt goes the usual way, stopped at once (a moved cleanup isn't:
                // a cancel doesn't stop a per-task cleanup, decision 219).
                Box::pin(self.after_journal(prepared, Ok(()), to_master, true)).await;
                if let Some(stop) = self.running.get(&id) {
                    let _ = stop.send(reason);
                }
            }
            // Refused, or not cancelled: as before.
            (outcome, _) => {
                if outcome.is_err() {
                    self.drop_code(&id);
                }
                Box::pin(self.after_journal(prepared, outcome, to_master, true)).await;
            }
        }
        if let Some(sequence) = starting.sequence {
            to_master.release(sequence);
        }
    }

    /// A start that won't happen: the code noted for it is released (and collected if unused).
    fn drop_code(&mut self, attempt_id: &str) {
        if self.release_code(attempt_id).is_some() {
            self.collect_code();
        }
    }

    /// An assignment cancelled while its record was written: `Started`, then ended as a stop
    /// before its process started, never launched.
    fn stopped_while_journaled(
        &mut self,
        prepared: Prepared,
        reason: StopReason,
        to_master: &ToMaster,
    ) {
        let Prepared { spec, received, .. } = prepared;
        let started = self.started(&spec.attempt_id, pb::StartMethod::Spawn);
        let _ = to_master.send(wrap(worker_message::Message::Started(started)));
        self.metrics
            .assign_to_started
            .observe(received.elapsed().as_secs_f64());
        let ended = stopped_before_start(&spec, reason, Duration::ZERO);
        let _ = self.done_tx.send(Done::Attempt(ended));
    }

    /// The session ended with starts still being journaled: none is started (its `Started`
    /// would go to a master that never assigned it on this stream); their records, once
    /// written, are removed. The master takes them back as it does any assignment never
    /// started.
    async fn abandon_starts(&mut self) {
        if self.starting.is_empty() {
            return;
        }
        self.flush_journal().await;
        for id in std::mem::take(&mut self.starting).into_keys() {
            tracing::warn!(
                attempt_id = id.as_str(),
                "the session ended while the attempt was journaled; not started"
            );
            self.drop_code(&id);
            self.forget(&id).await;
        }
        self.set_slot_gauges();
    }

    /// An assignment checked and planned, up to its journal record; `None` when it was
    /// refused (its `Rejected` sent) or ignored. `held`: the group's assignments before it,
    /// whose slots are taken though not yet started.
    async fn prepare(
        &mut self,
        assign: pb::AssignTask,
        to_master: &ToMaster,
        client: &mut MasterClient<Channel>,
        timers: (&mut tokio::time::Interval, tokio::time::Instant),
        held: &Held,
    ) -> Option<Prepared> {
        let received = std::time::Instant::now();
        let reject = |reason: pb::RejectReason, detail: String| {
            wrap(worker_message::Message::Rejected(pb::Rejected {
                attempt_id: assign.attempt_id.clone(),
                reason: reason.into(),
                detail,
                service_readies: 0,
            }))
        };
        // The rest is cleaned under the attempt's own ID, the moved cleanup comes under its
        // hold's (decision 535): the same attempt either way.
        if assign.cleanup_only.is_some()
            && self.cleaning_rest(schedr_model::hold::HoldId::parse(&assign.attempt_id).attempt())
        {
            // Its whole cleanup, given here while this worker cleans the handles the master
            // didn't have (B169): refused, it goes elsewhere or comes back after.
            let detail = "cleaning the rest of this attempt's handles".to_owned();
            let _ = to_master.send(reject(pb::RejectReason::NoFreeSlot, detail));
            return None;
        }
        if self.running.contains_key(&assign.attempt_id)
            || self.unacked.contains_key(&assign.attempt_id)
            || self.starting.contains_key(&assign.attempt_id)
            || held.ids.contains(&assign.attempt_id)
            || self
                .queue
                .iter()
                .any(|q| q.assign.attempt_id == assign.attempt_id)
        {
            // Already started here: its journal entry must not be replaced.
            tracing::warn!(
                attempt_id = assign.attempt_id.as_str(),
                "assignment of an attempt this worker already has; ignored"
            );
            return None;
        }
        if let Some((reason, detail)) = self.cannot_take_held(assigned_a_wait_step(&assign), held) {
            let _ = to_master.send(reject(reason, detail.to_owned()));
            return None;
        }
        let external = self
            .external_inputs(&assign, to_master, client, timers)
            .await?;
        let mut spec = match AttemptSpec::from_assign(&assign, external.as_deref()) {
            Ok(spec) => spec,
            Err(error) => {
                let _ = to_master.send(reject(
                    pb::RejectReason::InvalidSpecification,
                    error.to_string(),
                ));
                return None;
            }
        };
        if let Some(detail) = self.code_mismatch(&assign) {
            let _ = to_master.send(reject(pb::RejectReason::CodeMismatch, detail));
            return None;
        }
        // Its extension's service not ready here (decision 518): waited for as code on its way
        // is (DN29), no try used.
        if let TaskKind::Extension { name, version, .. } = &spec.task.kind
            && let Some((why, readies)) = self.executor.service_not_ready(name, version)
        {
            let detail = refusal_detail(name, &why);
            let mut refusal = reject(pb::RejectReason::ExtensionNotReady, detail);
            if let Some(worker_message::Message::Rejected(rejected)) = refusal.message.as_mut() {
                rejected.service_readies = readies;
            }
            let _ = to_master.send(refusal);
            return None;
        }
        // The same for a service its Python code calls (decision 536): ready at none of the
        // versions it may call.
        if let Some((name, (why, readies))) = self.services_not_ready(&spec.task) {
            let detail = refusal_detail(&name, &why);
            let mut refusal = reject(pb::RejectReason::ExtensionNotReady, detail);
            if let Some(worker_message::Message::Rejected(rejected)) = refusal.message.as_mut() {
                rejected.service_readies = readies;
            }
            let _ = to_master.send(refusal);
            return None;
        }
        // Planned with stand-ins for its secrets (fetched once it is started, so a slow
        // storage never holds up the agent): whether it runs here doesn't depend on them.
        spec.stand_in_secrets();
        let planned = self.plan(&mut spec, &assign);
        Some(Prepared {
            assign,
            spec,
            planned,
            external,
            received,
        })
    }

    /// An assignment whose journal record is on disk (or failed, `journaled`): started,
    /// failed before it could start, or rejected, in the group's order.
    async fn after_journal(
        &mut self,
        prepared: Prepared,
        journaled: Result<(), Option<(pb::RejectReason, String)>>,
        to_master: &ToMaster,
        remembered: bool,
    ) {
        let Prepared {
            assign,
            mut spec,
            planned,
            received,
            ..
        } = prepared;
        let reject = |reason: pb::RejectReason, detail: String| {
            wrap(worker_message::Message::Rejected(pb::Rejected {
                attempt_id: assign.attempt_id.clone(),
                reason: reason.into(),
                detail,
                service_readies: 0,
            }))
        };
        if let Err(why) = journaled {
            if let Some((reason, detail)) = why {
                let _ = to_master.send(reject(reason, detail));
            }
            return;
        }
        if !remembered {
            self.remember_code(&assign, &spec);
        }
        self.note_cleanup(&mut spec, &assign);
        spec.report_sink = Some(self.report_sink(&spec.attempt_id, &spec.task));
        spec.api = Some(ApiCaller::of_attempt(&spec.attempt_id, self.api_send()));
        self.ask_for(&mut spec);
        if let Some(only) = &assign.cleanup_only
            && !matches!(planned, Err(NotRun::Rejected { .. }))
        {
            match moved_handles(only) {
                Ok(handles) => {
                    self.moved_cleanup(spec, handles, to_master, received).await;
                }
                // Run without them, it could report success and leave them behind.
                Err(error) => {
                    self.release_code(&spec.attempt_id);
                    self.forget(&spec.attempt_id).await;
                    let detail = format!("a handle that doesn't read: {error}");
                    let _ = to_master.send(reject(pb::RejectReason::InvalidSpecification, detail));
                }
            }
            return;
        }
        self.start_planned(spec, planned, to_master, received);
    }

    /// A `Started` for `attempt_id` started now by `method`, with the start in master time as
    /// this session estimates it (M5.1m).
    fn started(&self, attempt_id: &str, method: pb::StartMethod) -> pb::Started {
        let estimate = self.master_time.estimate(Local::now());
        pb::Started {
            attempt_id: attempt_id.to_owned(),
            start_method: method.into(),
            started_master_ms: estimate.map(|(_, ms)| ms),
            started_timeline: estimate.map_or(0, |(timeline, _)| timeline),
        }
    }

    /// An assignment journaled: started (`Started`, then launched), failed before it could
    /// start, or rejected, as `planned` says.
    fn start_planned(
        &mut self,
        mut spec: AttemptSpec,
        planned: Result<Plan, NotRun>,
        to_master: &ToMaster,
        received: std::time::Instant,
    ) {
        let started = wrap(worker_message::Message::Started(
            self.started(&spec.attempt_id, pb::StartMethod::Spawn),
        ));
        match planned {
            Err(NotRun::Rejected { reason, detail }) => {
                self.release_code(&spec.attempt_id);
                let _ = to_master.send(wrap(worker_message::Message::Rejected(pb::Rejected {
                    attempt_id: spec.attempt_id.clone(),
                    reason: reason.into(),
                    detail,
                    service_readies: 0,
                })));
            }
            Err(NotRun::Failed { kind, message }) => {
                let _ = to_master.send(started);
                self.metrics
                    .assign_to_started
                    .observe(received.elapsed().as_secs_f64());
                let failed = failed_before_start(&spec.attempt_id, &kind, &message);
                let _ = self.done_tx.send(Done::Attempt(failed));
            }
            Ok(plan) => {
                let (stop, stopped) = Stops::new();
                self.running.insert(spec.attempt_id.clone(), stop);
                self.note_wait_step(&spec);
                self.set_gate(&mut spec);
                let _ = to_master.send(started);
                self.metrics
                    .assign_to_started
                    .observe(received.elapsed().as_secs_f64());
                // At once, not at the next alive tick: a burst of starts shows as it happens.
                self.set_slot_gauges();
                self.launch(spec, plan, stopped);
            }
        }
    }

    /// A trigger given: started, unless the master may have counted this worker lost (Grok's
    /// review of M5.2k, as a task's assignment, decision 281), as it may have placed it
    /// elsewhere. That one is told as a clean end: a master that forgot the run ignores it, one
    /// that didn't places it again, no failure counted.
    fn take_trigger(&mut self, assign: pb::AssignTrigger, to_master: &ToMaster) {
        if !(self.cut_off || self.may_be_counted_lost()) {
            self.start_trigger(&assign, to_master);
            return;
        }
        tracing::warn!(
            instance_id = assign.instance_id,
            "a trigger given past the master's deadline: not started"
        );
        let ended = pb::TriggerStopped {
            dag_id: assign.dag_id,
            instance_id: assign.instance_id,
            ..pb::TriggerStopped::default()
        };
        let _ = to_master.send(wrap(worker_message::Message::TriggerStopped(ended)));
    }

    /// Starts a DAG's trigger here: as a wait step's attempt would run, but no attempt, so nothing
    /// of it is journaled and the master keeps no result of it.
    fn start_trigger(&mut self, assign: &pb::AssignTrigger, to_master: &ToMaster) {
        let stopped = |kind: &str, message: String| {
            wrap(worker_message::Message::TriggerStopped(
                pb::TriggerStopped {
                    dag_id: assign.dag_id.clone(),
                    instance_id: assign.instance_id.clone(),
                    error_kind: kind.to_owned(),
                    message,
                    ..pb::TriggerStopped::default()
                },
            ))
        };
        if let Some((_, detail)) = self.cannot_take(true) {
            let _ = to_master.send(stopped(TRIGGER_NOT_PLACED, detail.to_owned()));
            return;
        }
        if self.triggers.contains_key(&assign.instance_id) {
            return;
        }
        let now = proto_time(Timestamp::now());
        let task_assign = pb::AssignTask {
            attempt_id: assign.instance_id.clone(),
            map_index: -1,
            try_number: 1,
            run: Some(pb::RunInfo {
                run_id: assign.instance_id.clone(),
                kind: "event".to_owned(),
                planned_for: Some(now),
                since: Some(now),
                dag_id: assign.dag_id.clone(),
                ..pb::RunInfo::default()
            }),
            task_json: assign.task_json.clone(),
            dag_file: assign.dag_file.clone(),
            expected_code_hash: assign.expected_code_hash.clone(),
            cancel_grace_ms: assign.cancel_grace_ms,
            connections_json: assign.connections_json.clone(),
            ..pb::AssignTask::default()
        };
        let mut spec = match AttemptSpec::from_assign(&task_assign, None) {
            Ok(spec) => spec,
            // A task this worker can't read won't read the next time either: the trigger's
            // failure, counted and shown as its error, not a placement to try again.
            Err(error) => {
                let _ = to_master.send(stopped(TRIGGER_TASK_UNREADABLE, error.to_string()));
                return;
            }
        };
        if let Some(detail) = self.code_mismatch(&task_assign) {
            let _ = to_master.send(stopped(TRIGGER_NOT_PLACED, detail));
            return;
        }
        // A service its function calls not ready here: not placed, as its code missing is
        // (agy's review of M5.3j: a task's refusal, kept in one place for every caller).
        if let Some(detail) = self.services_refusal(&spec.task) {
            let _ = to_master.send(stopped(TRIGGER_NOT_PLACED, detail));
            return;
        }
        let instance_id = assign.instance_id.clone();
        let sink = self.trigger_sink(&instance_id, batches(&spec.task));
        let start = schedr_model::runner::TriggerStart {
            after: assign.after.clone(),
        };
        spec.trigger = Some((start, sink));
        let send = self.api_send();
        spec.api = Some(ApiCaller::of_trigger(
            &assign.instance_id,
            &assign.dag_id,
            send,
        ));
        spec.stand_in_secrets();
        let plan = match self.plan(&mut spec, &task_assign) {
            Ok(plan) => plan,
            Err(NotRun::Rejected { detail, .. }) => {
                let _ = to_master.send(stopped(TRIGGER_NOT_PLACED, detail));
                return;
            }
            Err(NotRun::Failed { kind, message }) => {
                let _ = to_master.send(stopped(&kind, message));
                return;
            }
        };
        self.remember_code(&task_assign, &spec);
        let (stop, stops) = Stops::new();
        let trigger = RunningTrigger::new(assign.dag_id.clone(), stop, assign.failures);
        self.track_trigger(instance_id.clone(), trigger);
        let executor = self.executor.clone();
        let ended = self.done_tx.clone();
        tokio::spawn(async move {
            let spawned: Spawned = Arc::new(|_, _| {});
            let finished = executor
                .run(spec, plan, stops, spawned, Box::new(|_| {}))
                .await;
            let _ = ended.send(Done::Trigger(TriggerDone::Ended {
                instance_id,
                finished: Box::new(finished),
            }));
        });
    }

    /// A task's result made ready to keep and send: fitted to the master's limit, counted, its
    /// code hash named and its copy of the code let go.
    fn result_ready(&mut self, mut finished: pb::Finished) -> pb::Finished {
        fit_result(&mut finished, self.master_limit);
        let status = attempt_status_from_proto(finished.status)
            .map_or_else(|_| "unknown".to_owned(), |s| s.to_string());
        self.metrics.attempt_ended(&status);
        if let Some(hash) = self.release_code(&finished.attempt_id) {
            with_code_hash(&mut finished, hash);
            self.collect_code();
        }
        finished
    }

    /// A result in the journal: the attempt is done here, and the result goes to the master.
    fn result_recorded(&mut self, finished: pb::Finished, to_master: Option<&ToMaster>) {
        self.ended_running(&finished.attempt_id);
        self.cleaning.remove(&finished.attempt_id);
        self.cleanup_room.remove(&finished.attempt_id);
        self.stopped.remove(&finished.attempt_id);
        self.gates.remove(&finished.attempt_id);
        self.unacked
            .insert(finished.attempt_id.clone(), finished.clone());
        // Now in `unacked`: the journal's gauge counts it again.
        self.set_slot_gauges();
        if let Some(to_master) = to_master {
            let _ = to_master.send(wrap(worker_message::Message::Finished(finished)));
        }
    }

    /// What ended, with the results waiting behind it (M4B.5, B184): those results, up to
    /// [`RESULTS_PER_GROUP`] in a row, are kept in the journal as one group
    /// ([`Journal::write_many`]), then each goes on as alone; the first other news after them
    /// is handled next.
    async fn on_done_group(
        &mut self,
        done: Done,
        to_master: Option<&ToMaster>,
        client: Option<&mut MasterClient<Channel>>,
    ) {
        let link = to_master.zip(client);
        let first = match done {
            Done::Attempt(first) => first,
            Done::Spawned {
                attempt_id,
                identity,
                forked,
            } => {
                let (record, repeat) = self.spawned_record(&attempt_id, identity, forked);
                return Box::pin(self.spawned_group((attempt_id, record, repeat), link)).await;
            }
            other => return self.on_done(other, link).await,
        };
        let mut results = vec![self.result_ready(first)];
        let mut next = None;
        while results.len() < self.settings.setup.timeouts.results_per_journal_group {
            match self.done_rx.try_recv() {
                Ok(Done::Attempt(finished)) => results.push(self.result_ready(finished)),
                Ok(other) => {
                    next = Some(other);
                    break;
                }
                Err(_) => break,
            }
        }
        // Kept in the journal beside the loop (M5.2d), each sent once on disk.
        for finished in results {
            self.record_result(finished);
        }
        if let Some(next) = next {
            Box::pin(self.on_done(next, link)).await;
        }
    }

    /// A started process's identity for its journal record (so a restart can stop it); a
    /// forked one's `Started` sent again with its method (the master keeps the first start
    /// time).
    fn spawned_record(
        &mut self,
        attempt_id: &str,
        identity: ProcessIdentity,
        forked: bool,
    ) -> (JournalRecord, bool) {
        // `Started` went before the process existed, as `spawn`; a repeat sets the method, sent
        // once the identity is on disk (`resend_forked`).
        let ended = self.cleaning.get(attempt_id).cloned();
        let repeat = forked && ended.is_none();
        if repeat {
            self.forked.insert(attempt_id.to_owned());
        }
        let record = match ended {
            Some(ended) => JournalRecord::Cleaning(ended, Some(identity)),
            None => JournalRecord::Running(Some(identity)),
        };
        (record, repeat)
    }

    /// Started processes' identities, the first and those waiting behind it, kept in the
    /// journal as one group (M5.1b); the first other news after them is handled next.
    async fn spawned_group(
        &mut self,
        first: (String, JournalRecord, bool),
        link: Option<(&ToMaster, &mut MasterClient<Channel>)>,
    ) {
        let mut records = vec![first];
        let mut next = None;
        while records.len() < self.settings.setup.timeouts.starts_per_journal_group {
            match self.done_rx.try_recv() {
                Ok(Done::Spawned {
                    attempt_id,
                    identity,
                    forked,
                }) => {
                    let (record, repeat) = self.spawned_record(&attempt_id, identity, forked);
                    records.push((attempt_id, record, repeat));
                }
                Ok(other) => {
                    next = Some(other);
                    break;
                }
                Err(_) => break,
            }
        }
        self.keep_processes(records);
        if let Some(next) = next {
            Box::pin(self.on_done(next, link)).await;
        }
    }

    /// Started processes' identities handed to the journal writer (M5.2d; written together,
    /// M5.1b); a forked one's `Started` is repeated with its method once its identity is on
    /// disk ([`Self::journaled`]).
    fn keep_processes(&mut self, records: Vec<(String, JournalRecord, bool)>) {
        for (attempt_id, record, repeat) in records {
            self.writer().submit(
                &attempt_id,
                crate::journal_writer::Op::Write(Box::new(record)),
                Journaled::Process { repeat },
            );
        }
    }

    /// Hands a result to the journal writer (M5.2d): it goes to the master once on disk
    /// ([`Self::journaled`]), as before, but the loop doesn't wait for the disk meanwhile.
    fn record_result(&mut self, finished: pb::Finished) {
        let record = JournalRecord::Finished(finished.clone());
        let id = finished.attempt_id.clone();
        self.writer().submit(
            &id,
            crate::journal_writer::Op::Write(Box::new(record)),
            Journaled::Finished(Box::new(finished)),
        );
    }

    /// A journal write the writer handled: what follows it now.
    async fn journaled(
        &mut self,
        written: crate::journal_writer::Written<Journaled>,
        to_master: Option<&ToMaster>,
    ) {
        let crate::journal_writer::Written {
            attempt_id,
            then,
            result,
            took,
            group,
        } = written;
        match then {
            Journaled::Finished(finished) => {
                match result {
                    Ok(()) => self.journal_metric("results", group, took),
                    Err(error) => tracing::warn!(
                        attempt_id,
                        %error,
                        "can't record the result; it is lost if the agent restarts before the \
                         master acknowledges it"
                    ),
                }
                self.result_recorded(*finished, to_master);
            }
            Journaled::Acknowledged => {
                if let Err(error) = result {
                    tracing::warn!(attempt_id, %error, "can't remove the attempt from the journal");
                }
            }
            Journaled::Start(pending) => {
                if result.is_ok() {
                    self.journal_metric("start", group, took);
                }
                Box::pin(self.start_journaled(*pending, result, to_master)).await;
            }
            Journaled::Process { repeat } => {
                match result {
                    Ok(()) => self.journal_metric("process", group, took),
                    Err(error) => {
                        tracing::warn!(attempt_id, %error, "can't record the task's process");
                    }
                }
                if repeat && let Some(to_master) = to_master {
                    let _ = to_master.send(forked_started(&attempt_id));
                }
            }
        }
    }

    /// Where a trigger's words go: to [`Self::trigger_done`].
    fn trigger_sink(&self, instance_id: &str, batched: bool) -> crate::watchers::EventSink {
        let done = self.done_tx.clone();
        let found = instance_id.to_owned();
        let poke_done = self.done_tx.clone();
        let poked = instance_id.to_owned();
        crate::watchers::EventSink {
            batched,
            found: Arc::new(move |event| {
                let (stored, answer) = tokio::sync::oneshot::channel();
                let _ = done.send(Done::Trigger(TriggerDone::Found {
                    instance_id: found.clone(),
                    event,
                    stored,
                }));
                answer
            }),
            poked: Arc::new(move |error| {
                let _ = poke_done.send(Done::Trigger(TriggerDone::Poked {
                    instance_id: poked.clone(),
                    error,
                }));
            }),
        }
    }

    /// What a trigger did reaches the master.
    fn trigger_done(&mut self, done: TriggerDone, to_master: Option<&ToMaster>) {
        match done {
            TriggerDone::Found {
                instance_id,
                event,
                stored,
            } => self.trigger_found(instance_id, event, stored, to_master),
            TriggerDone::Poked { instance_id, error } => {
                self.trigger_poked(&instance_id, error, to_master);
            }
            TriggerDone::Ended {
                instance_id,
                finished,
            } => self.trigger_ended(&instance_id, &finished, to_master),
        }
    }

    /// A trigger found something: on to the master; what it hasn't said it has is sent again
    /// on a new stream.
    fn trigger_found(
        &mut self,
        instance_id: String,
        event: crate::watchers::FoundEvent,
        stored: tokio::sync::oneshot::Sender<()>,
        to_master: Option<&ToMaster>,
    ) {
        let Some(trigger) = self.triggers.get_mut(&instance_id) else {
            return;
        };
        trigger.next_seq += 1;
        let message = pb::TriggerEvent {
            dag_id: trigger.dag_id.clone(),
            instance_id,
            seq: trigger.next_seq,
            key: event.key,
            data_json: serde_json::to_vec(&event.data).unwrap_or_default(),
            at: event.at.map(proto_time),
        };
        trigger
            .unstored
            .insert(trigger.next_seq, (message.clone(), stored));
        if let Some(to_master) = to_master {
            let _ = to_master.send(wrap(worker_message::Message::TriggerEvent(message)));
        }
    }

    /// A poke's call ended: told at once when that changes things, with a heartbeat otherwise.
    fn trigger_poked(
        &mut self,
        instance_id: &str,
        error: Option<String>,
        to_master: Option<&ToMaster>,
    ) {
        let Some(trigger) = self.triggers.get_mut(instance_id) else {
            return;
        };
        let changed = trigger.poke.error != error;
        trigger.poke.failures = if error.is_some() {
            trigger.poke.failures.saturating_add(1)
        } else {
            0
        };
        trigger.poke.error = error;
        trigger.poke.at = Some(Timestamp::now());
        trigger.poke.unsent = true;
        if changed && let Some(to_master) = to_master {
            let report = poke_report(instance_id, trigger);
            let _ = to_master.send(wrap(worker_message::Message::TriggerPoked(report)));
            trigger.poke.unsent = false;
        }
    }

    /// The pokes' reports not sent yet, for the next heartbeat (M5.2f), as many as fit in
    /// `budget` bytes (at least one); the rest stay for the next.
    fn poke_reports(&mut self, budget: usize) -> Vec<pb::TriggerPoked> {
        // From the one after the last taken, round to it again.
        let cursor = self.poke_cursor.take();
        let mut unsent: Vec<(&String, &mut RunningTrigger)> = self
            .triggers
            .iter_mut()
            .filter(|(_, t)| t.poke.unsent)
            .collect();
        let ids: Vec<&str> = unsent.iter().map(|(id, _)| id.as_str()).collect();
        let after = start_after(&ids, cursor.as_deref());
        unsent.rotate_left(after);
        let reports: Vec<pb::TriggerPoked> = unsent
            .iter()
            .map(|(instance_id, trigger)| poke_report(instance_id, trigger))
            .collect();
        // Each one's size in the heartbeat: the field's tag and length too.
        let sizes: Vec<usize> = reports
            .iter()
            .map(|r| prost::Message::encoded_len(r).saturating_add(8))
            .collect();
        let taken = within_budget(&sizes, budget);
        let order: Vec<&str> = unsent.iter().map(|(id, _)| id.as_str()).collect();
        let next = cursor_after(&order, &taken).or(cursor);
        let mut sent = Vec::new();
        for (((_, trigger), report), take) in unsent.into_iter().zip(reports).zip(taken) {
            if take {
                trigger.poke.unsent = false;
                sent.push(report);
            }
        }
        self.poke_cursor = next;
        sent
    }

    /// A trigger started here: kept while it runs, its log written though no journal record
    /// names it (B272).
    fn track_trigger(&mut self, instance_id: String, trigger: RunningTrigger) {
        self.settings.setup.live_logs.add(&instance_id);
        self.triggers.insert(instance_id, trigger);
    }

    /// A trigger ended: its slot and its code are free. A master that doesn't hear it learns
    /// from the next registration, which no longer lists it.
    fn trigger_ended(
        &mut self,
        instance_id: &str,
        finished: &pb::Finished,
        to_master: Option<&ToMaster>,
    ) {
        let code = self.release_code(instance_id);
        self.collect_code();
        let Some(trigger) = self.triggers.remove(instance_id) else {
            return;
        };
        self.settings.setup.live_logs.remove(instance_id);
        let mut stopped = trigger_stopped(trigger.dag_id, instance_id.to_owned(), finished);
        if trigger.cut_off && finished.error_kind.is_empty() {
            // Stopped for the master's silence, not failing (Grok's review of M5.2k): a master
            // that still holds it would count a strike and back off. Its host dying stays one.
            stopped.error_kind.clear();
            stopped.message.clear();
        }
        stopped.returned_event = trigger.next_seq > 0;
        if let Some(code) = code {
            stopped.code_hash = code;
        }
        match to_master {
            Some(to_master) => {
                let _ = to_master.send(wrap(worker_message::Message::TriggerStopped(stopped)));
            }
            None => {
                self.triggers_ended.insert(instance_id.to_owned(), stopped);
            }
        }
    }

    /// What it found that the master hasn't said it has: a new session sends it again.
    fn unstored_events(&self) -> impl Iterator<Item = pb::WorkerMessage> {
        self.triggers
            .values()
            .flat_map(|trigger| trigger.unstored.values())
            .map(|(event, _)| wrap(worker_message::Message::TriggerEvent(event.clone())))
    }

    /// Runs the cleanup of an attempt whose worker was lost (decision 243). Its task's result
    /// is the master's: what is reported here only stands for it.
    async fn moved_cleanup(
        &mut self,
        spec: AttemptSpec,
        handles: Vec<CleanupHandle>,
        to_master: &ToMaster,
        received: std::time::Instant,
    ) {
        let id = spec.attempt_id.clone();
        let _ = to_master.send(wrap(worker_message::Message::Started(
            self.started(&id, pb::StartMethod::Spawn),
        )));
        self.metrics
            .assign_to_started
            .observe(received.elapsed().as_secs_f64());
        let (stop, _) = Stops::new();
        self.running.insert(id.clone(), stop);
        self.set_slot_gauges();
        let waiting = WaitingCleanup {
            spec,
            handles,
            ended: None,
            rest_from: None,
        };
        self.start_waiting(&id, waiting, to_master).await;
    }

    /// A cleanup's assignment kept beside its journal record (to run it again after a
    /// restart, decision 248); nothing for a task without a cleanup.
    async fn keep_for_cleanup(&self, prepared: &Prepared) -> std::io::Result<()> {
        let Prepared {
            assign,
            spec,
            external,
            ..
        } = prepared;
        if spec.task.cleanup.is_none() {
            return Ok(());
        }
        let mut assign = assign.clone();
        if let Some(inputs) = external {
            assign.inputs_json.clone_from(inputs);
            assign.inputs_external = false;
        }
        let kept = KeptAttempt {
            assign,
            code_dir: spec.code_dir.clone(),
            code_hash: self.code_hash_of(spec),
            root_copies: spec.root_copies.clone(),
            script_dir: spec.script_dir.clone(),
        };
        let journal = self.journal.clone();
        let id = spec.attempt_id.clone();
        tokio::task::spawn_blocking(move || journal.keep(&id, &kept))
            .await
            .map_err(std::io::Error::other)
            .and_then(|kept| kept)
    }

    /// The hash of the code `spec` was planned against.
    fn code_hash_of(&self, spec: &AttemptSpec) -> Option<String> {
        self.watchers
            .get(&spec.dag_root)
            .and_then(RootWatcher::hash)
            .map(str::to_owned)
    }

    /// A task's API call: given its ID (and a key, if it has none), sent on to the master and
    /// kept until answered; refused here when over the master's limit (M4.11h).
    fn api_call(
        &mut self,
        mut call: pb::ApiCall,
        answer: oneshot::Sender<pb::ApiAnswer>,
        to_master: Option<&ToMaster>,
    ) {
        // Its task gone or out of time: not sent (Grok's review), the call left to its key.
        if answer.is_closed() {
            return;
        }
        self.api_call_id = self.api_call_id.wrapping_add(1);
        call.request_id = self.api_call_id;
        // Over the master's limit, it would end the stream, the other calls with it.
        let size = prost::Message::encoded_len(&call);
        if size > self.master_limit.saturating_sub(1024) {
            let error = format!(
                "the request is {size} bytes, over the {} the master takes ([grpc] \
                 max_message_size)",
                self.master_limit
            );
            let _ = answer.send(pb::ApiAnswer {
                request_id: call.request_id,
                status: 413,
                body_json: serde_json::to_vec(&serde_json::json!({ "error": error }))
                    .unwrap_or_default(),
            });
            return;
        }
        if let Some(to_master) = to_master {
            let _ = to_master.send(wrap(worker_message::Message::ApiCall(call.clone())));
        }
        // Calls given up (their task gone, or out of time) aren't kept.
        self.api_calls.retain(|_, (_, answer)| !answer.is_closed());
        self.api_calls.insert(call.request_id, (call, answer));
    }

    /// A task with `cleanup_anywhere`: each try of its cleanup asks the master through this
    /// loop before it runs (B255, decision 504).
    fn ask_for(&self, spec: &mut AttemptSpec) {
        if !spec.task.cleanup.as_ref().is_some_and(|c| c.anywhere) {
            return;
        }
        let done = self.done_tx.clone();
        spec.cleanup_ask = Some(crate::barrier::CleanupAsk {
            ask: Arc::new(move |attempt_id, rest| {
                let (answer, answered) = oneshot::channel();
                let _ = done.send(Done::CleanupAsk {
                    attempt_id,
                    rest,
                    answer,
                });
                answered
            }),
            wait: self.barrier_wait.subscribe(),
        });
    }

    /// Where a task's API calls go: through the agent's loop, on to the master (M4.11h).
    /// (See [`first_api_call_id`] for their IDs.)
    fn api_send(&self) -> crate::api::ApiSend {
        let done = self.done_tx.clone();
        Arc::new(move |call| {
            let (answer, answered) = oneshot::channel();
            let _ = done.send(Done::ApiCall { call, answer });
            answered
        })
    }

    /// Where an attempt's reports go: the loop, then the master (decision 513).
    fn report_sink(
        &self,
        attempt_id: &str,
        task: &schedr_model::Task,
    ) -> crate::reports::ReportSink {
        let done = self.done_tx.clone();
        let attempt_id = attempt_id.to_owned();
        let of = match &task.kind {
            schedr_model::TaskKind::Extension { name, version, .. } => {
                (name.clone(), version.clone())
            }
            _ => (String::new(), String::new()),
        };
        crate::reports::ReportSink(Arc::new(move |report| {
            let _ = done.send(Done::Report {
                attempt_id: attempt_id.clone(),
                of: of.clone(),
                report: report.clone(),
            });
        }))
    }

    /// A task with a cleanup: its handles go to the journal, a drain leaves room for one try,
    /// and a timeout too long for the grace period is warned of, once per task (decision 250).
    fn note_cleanup(&mut self, spec: &mut AttemptSpec, assign: &pb::AssignTask) {
        let Some(cleanup) = &spec.task.cleanup else {
            return;
        };
        spec.journal = Some(self.journal.clone());
        let done = self.done_tx.clone();
        let attempt_id = spec.attempt_id.clone();
        spec.handle_sink = Some(HandleSink(Arc::new(move |position, handle| {
            let _ = done.send(Done::Handle {
                attempt_id: attempt_id.clone(),
                position,
                handle: handle.clone(),
            });
        })));
        let room = cleanup
            .timeout_ms
            .map_or(self.settings.setup.timeouts.cleanup, Duration::from_millis);
        self.cleanup_room.insert(spec.attempt_id.clone(), room);
        let drain = self.settings.drain;
        let dag = assign.run.as_ref().map_or("", |run| run.dag_id.as_str());
        // The default is said once, at the worker's start: here, what the task itself asks for.
        if cleanup.timeout_ms.is_some()
            && !drain.cleanup_fits(room)
            && self
                .warned_room
                .insert((dag.to_owned(), assign.task_id.clone()))
        {
            tracing::warn!(
                dag,
                task = assign.task_id.as_str(),
                cleanup_timeout = ?room,
                grace = ?drain.grace,
                "the task's `cleanup_timeout` doesn't fit in `termination_grace_period`: whatever \
                 ends the worker at the end of a drain (a pod's kill, a service manager) would \
                 lose its cleanup"
            );
        }
    }

    /// Runs a started attempt in the background; what happens is reported on `done_tx`.
    fn launch(&self, spec: AttemptSpec, plan: Plan, stopped: Stops) {
        let executor = self.executor.clone();
        let done = self.done_tx.clone();
        let on_spawn = self.done_tx.clone();
        let attempt_id = spec.attempt_id.clone();
        let spawned: Spawned = Arc::new(move |identity, forked| {
            let _ = on_spawn.send(Done::Spawned {
                attempt_id: attempt_id.clone(),
                identity,
                forked,
            });
        });
        let on_end = self.done_tx.clone();
        let ended: TaskEnded = Box::new(move |finished| {
            let _ = on_end.send(Done::TaskEnded(finished));
        });
        tokio::spawn(async move {
            let finished = executor.run(spec, plan, stopped, spawned, ended).await;
            let _ = done.send(Done::Attempt(finished));
        });
    }

    /// Keeps the other roots' copies a task was planned against while it runs: its script
    /// root's, the other DAG roots' on its `sys.path` (held by their folder, named after the
    /// hash).
    fn remember_other_copies(&mut self, spec: &AttemptSpec) {
        let held: Vec<String> = spec
            .root_copies
            .values()
            .chain(&spec.script_dir)
            .filter_map(|dir| Some(dir.file_name()?.to_string_lossy().into_owned()))
            .collect();
        if !held.is_empty() {
            self.other_copies.insert(spec.attempt_id.clone(), held);
        }
    }

    fn release_code(&mut self, attempt_id: &str) -> Option<String> {
        self.other_copies.remove(attempt_id);
        self.rest_cleaning.remove(attempt_id);
        self.code_hashes.remove(attempt_id)
    }

    /// Notes the hash of the task's root now, for its `Finished`.
    fn remember_code(&mut self, assign: &pb::AssignTask, spec: &AttemptSpec) {
        let attempt_id = spec.attempt_id.as_str();
        self.remember_other_copies(spec);
        if let Some(hash) = assign
            .dag_file
            .as_ref()
            .and_then(|f| self.watchers.get(&f.root))
            .and_then(RootWatcher::hash)
        {
            self.code_hashes
                .insert(attempt_id.to_owned(), hash.to_owned());
        }
    }

    /// Why this worker takes no new attempt now, if it doesn't: draining, or no free slot.
    fn cannot_take(&self, wait_step: bool) -> Option<(pb::RejectReason, &'static str)> {
        self.cannot_take_held(wait_step, &Held::default())
    }

    /// As [`Self::cannot_take`], with `held`'s slots taken too (a group's assignments not yet
    /// started, M5.1b).
    /// Why `task` can't start here for a service it calls (`extension `<name>`: why`, what the
    /// master reads a refusal's service from); none when each can answer it.
    fn services_refusal(&self, task: &schedr_model::Task) -> Option<String> {
        self.services_not_ready(task)
            .map(|(name, (why, _))| refusal_detail(&name, &why))
    }

    /// The first service `task` calls that can't answer it here now, and why.
    fn services_not_ready(&self, task: &schedr_model::Task) -> Option<(String, (String, u64))> {
        task.settings.services.iter().find_map(|service| {
            self.executor
                .callers_not_ready(&service.name, &service.versions)
                .map(|why| (service.name.clone(), why))
        })
    }

    fn cannot_take_held(
        &self,
        wait_step: bool,
        held: &Held,
    ) -> Option<(pb::RejectReason, &'static str)> {
        if self.drain.is_some() {
            Some((pb::RejectReason::Draining, "the worker is draining"))
        } else if wait_step && self.free_watcher_slots() <= held.wait_steps {
            Some((pb::RejectReason::NoFreeSlot, "no free watcher slot"))
        } else if !wait_step && self.free_slots() <= held.tasks {
            Some((pb::RejectReason::NoFreeSlot, "no free slot"))
        } else {
            None
        }
    }

    /// Plans an attempt here; a DAG file missing from the code the master expects fails it
    /// (the file is gone) instead of rejecting it as "code not there yet".
    fn plan(&self, spec: &mut AttemptSpec, assign: &pb::AssignTask) -> Result<Plan, NotRun> {
        spec.default_timeout(assign, &self.settings.setup.timeouts);
        // The copy of the code the root's reported hash is of (decision 102); the configured
        // path until the root's first scan.
        let code = self
            .watchers
            .get(&spec.dag_root)
            .and_then(RootWatcher::code_dir);
        spec.code_dir = code.map(Path::to_path_buf);
        spec.root_copies = self
            .watchers
            .iter()
            .filter(|(name, _)| {
                **name != spec.dag_root && !self.settings.setup.script_roots.contains_key(*name)
            })
            .filter_map(|(name, watcher)| Some((name.clone(), watcher.code_dir()?.to_path_buf())))
            .collect();
        // A script task's script root: its copy at the hash folded into the task's (301).
        if let TaskKind::Script { job, .. } = &spec.task.kind {
            let root = job.split_once(':').map_or(job.as_str(), |(root, _)| root);
            spec.script_dir = self
                .watchers
                .get(root)
                .filter(|_| self.settings.setup.script_roots.contains_key(root))
                .and_then(RootWatcher::code_dir)
                .map(Path::to_path_buf);
        }
        // A moved cleanup runs only the cleanup: what the task itself needed doesn't matter here.
        let mut moved = None;
        if assign.cleanup_only.is_some() {
            let mut cleanup = spec.clone();
            use_cleanup_script(&mut cleanup.task);
            moved = Some(cleanup);
        }
        let planning = moved.as_ref().unwrap_or(spec);
        let planned = match code {
            Some(dir) => plan_at(planning, &self.settings.setup, dir),
            None => plan(planning, &self.settings.setup),
        };
        match planned {
            Err(NotRun::Rejected {
                reason: pb::RejectReason::DagFileMissing | pb::RejectReason::ScriptReferenceNotFound,
                detail,
            }) if self.has_expected_code(assign) => Err(NotRun::Failed {
                kind: DAG_FILE_MISSING.to_owned(),
                message: format!("{detail}, in the newest code of its root: the file is gone"),
            }),
            planned => planned,
        }
    }

    /// Whether the task's root is here at the hash the master expects.
    fn has_expected_code(&self, assign: &pb::AssignTask) -> bool {
        let expected = assign.expected_code_hash.as_str();
        !expected.is_empty()
            && assign
                .dag_file
                .as_ref()
                .and_then(|f| self.reported_hash(&f.root))
                .as_deref()
                == Some(expected)
    }

    /// Why the task's root here isn't the code the master expects (`None` when it is, or
    /// when the root isn't here at all: planning rejects that).
    fn code_mismatch(&self, assign: &pb::AssignTask) -> Option<String> {
        let root = assign.dag_file.as_ref()?.root.as_str();
        let scanned = self
            .watchers
            .get(root)
            .and_then(RootWatcher::hash)
            .is_some();
        let Some(here) = self.reported_hash(root) else {
            // Withdrawn (303): it lacks a script root the root uses, so runs none of its tasks.
            return scanned.then(|| {
                format!(
                    "root `{root}` is withdrawn here: a script root it uses isn't on this worker"
                )
            });
        };
        let expected = assign.expected_code_hash.as_str();
        (!expected.is_empty() && here != expected)
            .then(|| format!("root `{root}` here is at {here}, the task expects {expected}"))
    }

    /// Removes the copies of code (decision 102) nothing needs any more: each root's but its
    /// current hash's and those a running attempt or parse job imports from.
    fn collect_code(&self) {
        let mut in_use: std::collections::BTreeSet<String> = self
            .code_hashes
            .values()
            .chain(self.other_copies.values().flatten())
            .chain(self.parsing.keys())
            .map(|hash| hash.replace(':', "-"))
            .collect();
        in_use.extend(self.executor.code_in_use());
        for watcher in self.watchers.values() {
            let Ok(entries) = std::fs::read_dir(watcher.store()) else {
                continue;
            };
            let current = watcher.code_dir();
            for entry in entries.flatten() {
                let path = entry.path();
                let name = entry.file_name().to_string_lossy().into_owned();
                if Some(path.as_path()) == current || in_use.contains(&name) {
                    continue;
                }
                if let Err(error) = crate::scan::remove_capture(&path) {
                    tracing::warn!(path = %path.display(), %error, "can't remove old DAG code");
                }
            }
        }
    }

    fn parse(&mut self, job: pb::AssignParse) {
        let Some(root) = job.root else {
            return;
        };
        if self.drain.is_some() {
            // Sent before the master knew: it gives the job to another worker.
            tracing::info!(
                root = root.root.as_str(),
                "parse job while draining; left to others"
            );
            return;
        }
        let Some(watcher) = self.watchers.get(&root.root) else {
            tracing::warn!(
                root = root.root.as_str(),
                "parse job for a root this worker doesn't have"
            );
            return;
        };
        if self.reported_hash(&root.root).as_deref() != Some(root.content_hash.as_str()) {
            // The root changed since: its new hash was (or will be) reported.
            return;
        }
        let Some(copy) = watcher.hash().map(str::to_owned) else {
            return;
        };
        let (Some(snapshot), Some(code)) = (watcher.snapshot(), watcher.code_dir()) else {
            return;
        };
        if !self
            .parses_running
            .insert((root.root.clone(), root.content_hash.clone()))
        {
            tracing::debug!(root = root.root.as_str(), "parse job already running");
            return;
        }
        // The copy of the code that hash is of (decision 102), not the configured path, which
        // git-sync may have moved on (B58).
        let mut files = snapshot.python_files();
        // Only the files chosen, for `schedr dags test` of one file (decision 117).
        if let Some(only) = self.settings.setup.parse_only.get(&root.root) {
            files.retain(|file| only.contains(file));
        }
        let dir = code.to_path_buf();
        let done = self.done_tx.clone();
        if self.settings.setup.script_roots.contains_key(&root.root) {
            // Read here, in Rust, never imported (decision 293).
            let files: Vec<String> = snapshot.files().keys().cloned().collect();
            let wanted: Vec<String> = files
                .iter()
                .filter(|file| crate::jobs::is_config(file))
                .cloned()
                .collect();
            *self.parsing.entry(copy.clone()).or_default() += 1;
            tokio::task::spawn_blocking(move || {
                let parsed = crate::jobs::read_root(&root.root, &dir, (&files, &wanted), None);
                let _ = done.send(Done::Parse {
                    job_id: job.parse_job_id,
                    root,
                    copies: vec![copy],
                    files: Ok(parsed),
                    stopped: false,
                });
            });
            return;
        }
        let (code, mut copies) = self.parse_code(&root.root);
        copies.push(copy);
        for copy in &copies {
            *self.parsing.entry(copy.clone()).or_default() += 1;
        }
        let executor = self.executor.clone();
        let (stop, mut stopped) = tokio::sync::oneshot::channel();
        self.parse_stops
            .insert((root.root.clone(), root.content_hash.clone()), stop);
        tokio::spawn(async move {
            // Stopped: the parse dropped, its runners with it (they are killed on drop).
            let (files, stopped) = tokio::select! {
                parsed = executor.parse(root.root.clone(), dir, files, code) => (parsed, false),
                Ok(()) = &mut stopped => (Err("stopped: the root's code moved on".to_owned()), true),
            };
            let _ = done.send(Done::Parse {
                job_id: job.parse_job_id,
                root,
                copies,
                files,
                stopped,
            });
        });
    }

    /// The copies of the other roots a parse of `root` sees (script roots for a
    /// `ScriptOperator`, DAG roots on `sys.path`), with their content hashes to hold meanwhile.
    fn parse_code(&self, root: &str) -> (ParseCode, Vec<String>) {
        let mut code = ParseCode::default();
        let mut held = Vec::new();
        for (name, watcher) in &self.watchers {
            let (Some(hash), Some(dir)) = (watcher.hash(), watcher.code_dir()) else {
                continue;
            };
            if name == root {
                continue;
            }
            if let Some(configured) = self.settings.setup.script_roots.get(name) {
                code.scripts.insert(
                    name.clone(),
                    crate::jobs::ScriptRoot {
                        configured: configured.clone(),
                        copy: dir.to_path_buf(),
                    },
                );
            } else {
                code.roots.insert(name.clone(), dir.to_path_buf());
            }
            held.push(hash.to_owned());
        }
        (code, held)
    }

    /// A connections job (decisions 174, 193): run beside the tasks, no slot, one at a time;
    /// a job this worker can't run is answered with why.
    fn connection_job(&mut self, job: pb::ConnectionJob) {
        let job_id = job.job_id.clone();
        let root = job.root.unwrap_or_default();
        let registry: Registry = match serde_json::from_slice(&job.connections_json) {
            Ok(registry) => registry,
            Err(e) => {
                tracing::warn!(job_id, error = %e, "a connections job that doesn't read");
                return;
            }
        };
        // The copy of the code it was sent for (a test imports from it), held meanwhile.
        let watcher = self.watchers.get(&root.root);
        let current = self.reported_hash(&root.root).as_deref() == Some(root.content_hash.as_str());
        let code_dir = watcher
            .filter(|_| current)
            .and_then(|w| w.code_dir().map(Path::to_path_buf));
        // The copy's content hash, by which it is kept meanwhile.
        let hash = code_dir
            .as_ref()
            .and_then(|_| watcher.and_then(RootWatcher::hash).map(str::to_owned));
        if let Some(hash) = &hash {
            *self.parsing.entry(hash.clone()).or_default() += 1;
        }
        let test = job
            .test
            .map(|t| (t.name, Duration::from_millis(t.timeout_ms)));
        if test.is_some() && code_dir.is_none() {
            let name = test.map(|(name, _)| name).unwrap_or_default();
            let why = format!(
                "this worker no longer has root `{}` at the code it was sent for: try again",
                root.root
            );
            let _ = self.done_tx.send(Done::Connections {
                job_id,
                hash,
                attempt_id: None,
                reports: vec![crate::connection_jobs::failed(&name, why)],
            });
            return;
        }
        // Its time counts from now, its wait for its turn included: the caller waits no
        // longer than that and a margin.
        let allowed = test.as_ref().map_or(
            Duration::from_millis(schedr_model::commands::CONNECTION_CHECK_TIMEOUT_MS),
            |(_, timeout)| *timeout,
        );
        let deadline = tokio::time::Instant::now() + allowed;
        // A name of its own for its folders and its journal record.
        let attempt_id = format!("connection-test-{}", jiff::Timestamp::now().as_nanosecond());
        let tested = test.is_some().then(|| attempt_id.clone());
        let job = ConnectionJob {
            root: root.root,
            code_dir,
            registry: Arc::new(registry),
            test,
            cancel_grace: self.settings.setup.timeouts.connection_cancel_grace,
            attempt_id: attempt_id.clone(),
            deadline,
        };
        let executor = self.executor.clone();
        let done = self.done_tx.clone();
        let on_spawn = self.done_tx.clone();
        // Recorded as an attempt's process: a worker killed meanwhile stops it on its start.
        let spawned: Spawned = Arc::new(move |identity, _| {
            let _ = on_spawn.send(Done::Spawned {
                attempt_id: attempt_id.clone(),
                identity,
                forked: false,
            });
        });
        let one_at_a_time = Arc::clone(&self.connection_jobs);
        tokio::spawn(async move {
            let reports = match tokio::time::timeout_at(deadline, one_at_a_time.lock()).await {
                Ok(_turn) => executor.connection_job(job, spawned).await,
                Err(_) => job
                    .registry
                    .names()
                    .map(|name| {
                        crate::connection_jobs::failed(
                            name,
                            crate::connection_jobs::out_of_time(
                                "wait for its turn (one connections job at a time per worker)",
                            ),
                        )
                    })
                    .collect(),
            };
            let _ = done.send(Done::Connections {
                job_id,
                hash,
                attempt_id: tested,
                reports,
            });
        });
    }

    /// Records what ended, and reports it over `link` (the outbound stream and the client)
    /// when connected.
    async fn on_done(&mut self, done: Done, link: Option<(&ToMaster, &mut MasterClient<Channel>)>) {
        match done {
            Done::Spawned {
                attempt_id,
                identity,
                forked,
            } => {
                let (record, repeat) = self.spawned_record(&attempt_id, identity, forked);
                self.keep_processes(vec![(attempt_id, record, repeat)]);
            }
            Done::TaskEnded(finished) => {
                self.task_ended(finished, link.map(|(to_master, _)| to_master))
                    .await;
            }
            Done::Handle {
                attempt_id,
                position,
                handle,
            } => {
                if let Some((to_master, _)) = link {
                    let _ = to_master.send(handles_message(attempt_id, position, &[handle]));
                }
            }
            Done::Report {
                attempt_id,
                of,
                report,
            } => {
                if let Some((to_master, _)) = link {
                    let _ = to_master.send(report_message(attempt_id, of, &report));
                }
            }
            Done::Attempt(finished) => {
                let finished = self.result_ready(finished);
                self.record_result(finished);
            }
            Done::Journaled(written) => {
                self.journaled(written, link.map(|(to_master, _)| to_master))
                    .await;
            }
            Done::Trigger(done) => self.trigger_done(done, link.map(|(to, _)| to)),
            Done::ApiCall { call, answer } => {
                self.api_call(call, answer, link.map(|(to, _)| to));
            }
            Done::CleanupAsk {
                attempt_id,
                rest,
                answer,
            } => {
                // No stream: no answer can come in time, the try is made again.
                if let Some((to_master, _)) = link
                    && !answer.is_closed()
                {
                    let start = pb::CleanupStart {
                        attempt_id: attempt_id.clone(),
                        rest,
                    };
                    let _ = to_master.send(wrap(worker_message::Message::CleanupStart(start)));
                    self.cleanup_asks.retain(|_, answer| !answer.is_closed());
                    self.cleanup_asks.insert(attempt_id, answer);
                }
            }
            Done::Parse {
                job_id,
                root,
                copies,
                files,
                stopped,
            } => {
                let key = (root.root.clone(), root.content_hash.clone());
                self.parses_running.remove(&key);
                self.parse_stops.remove(&key);
                for copy in copies {
                    if let Some(count) = self.parsing.get_mut(&copy) {
                        *count -= 1;
                        if *count == 0 {
                            self.parsing.remove(&copy);
                        }
                    }
                }
                self.collect_code();
                // A stopped parse is of code this worker no longer has: the master hands its
                // job to another worker that has it, if any (its `moved_away`).
                if !stopped {
                    self.report_parse(job_id, root, files, link);
                }
            }
            Done::Connections {
                job_id,
                hash,
                attempt_id,
                reports,
            } => {
                self.connections_done(job_id, hash, attempt_id, &reports, link.map(|(to, _)| to))
                    .await;
            }
        }
    }

    /// A connections job ended: its code and journal record let go, its answer sent (kept
    /// while no master listens).
    async fn connections_done(
        &mut self,
        job_id: String,
        hash: Option<String>,
        attempt_id: Option<String>,
        reports: &[schedr_model::commands::ConnectionReport],
        to_master: Option<&ToMaster>,
    ) {
        if let Some(attempt_id) = attempt_id {
            self.forget(&attempt_id).await;
        }
        if let Some(hash) = hash
            && let Some(count) = self.parsing.get_mut(&hash)
        {
            *count -= 1;
            if *count == 0 {
                self.parsing.remove(&hash);
            }
            self.collect_code();
        }
        let report_json = reports
            .iter()
            .filter_map(|report| serde_json::to_vec(report).ok())
            .collect();
        let done = pb::ConnectionJobDone {
            job_id,
            report_json,
        };
        if let Some(to_master) = to_master {
            let _ = to_master.send(wrap(worker_message::Message::ConnectionJobDone(done)));
        } else {
            // Sent once registered again (the master drops an answer it gave up on).
            if self.unsent_answers.len() >= self.settings.setup.timeouts.unsent_connection_answers {
                self.unsent_answers.pop_front();
            }
            self.unsent_answers.push_back(done);
        }
    }

    /// Uploads a parse job's result over `link`, or says why it can't.
    fn report_parse(
        &self,
        job_id: String,
        root: pb::RootHash,
        files: Result<Vec<ParsedFile>, String>,
        link: Option<(&ToMaster, &mut MasterClient<Channel>)>,
    ) {
        match (files, link) {
            (Ok(_), None) => tracing::warn!(
                root = root.root.as_str(),
                "parse result dropped: no master connection (the job is given out again)"
            ),
            (Ok(files), Some((_, client))) => {
                let limit = self.master_limit;
                let result = pb::ParseResult {
                    parse_job_id: job_id,
                    worker_id: self.settings.worker_id.clone(),
                    root: Some(root),
                    schedr_version: AGENT_VERSION.to_owned(),
                    files: files
                        .iter()
                        .map(|file| fitted_file(parsed_file_to_proto(file), limit))
                        .collect(),
                };
                // In a task of its own: a large root's upload takes a while, and the
                // session's loop must keep sending heartbeats meanwhile (B34). A file a
                // message, so only one file's size counts against the limit (B35).
                let parts = tokio_stream::iter(parse_upload_parts(result));
                let mut client = client.clone();
                tokio::spawn(async move {
                    if let Err(status) = client.upload_parse_result(parts).await {
                        tracing::error!(%status, "parse result not uploaded");
                    }
                });
            }
            (Err(error), _) => {
                tracing::error!(root = root.root.as_str(), error, "parse job failed");
            }
        }
    }

    fn watch(&mut self, to_master: &ToMaster) {
        let mut changed_any = false;
        for (name, watcher) in &mut self.watchers {
            match watcher.poll(Instant::now()) {
                Ok(Poll::Changed { .. }) => changed_any = true,
                Ok(_) => {}
                Err(error) => tracing::warn!(root = name.as_str(), %error, "can't scan the root"),
            }
        }
        if changed_any {
            // A script root's change is new code for the DAG roots using it too (decision 301).
            self.report_changes(to_master);
            // The previous code's copy, unless something still runs from it.
            self.collect_code();
        }
    }

    /// Whether this worker cleans the rest of attempt `id`'s handles (`CLEAN_REST`, B169).
    fn cleaning_rest(&self, id: &str) -> bool {
        self.rest_cleaning.contains(id)
    }

    /// How many cleanup handles attempt `id` has journaled: the master compares it with what
    /// it has (B169). Read from the journal, which has a handle before the loop hears of it
    /// (Codex's review of B169: a `Register` built in between said one fewer).
    fn handle_count(&self, id: &str) -> u32 {
        let waiting = self.waiting.get(id).map_or(0, |w| w.handles.len());
        let journaled = self.journal.handles(id).map_or_else(
            |error| {
                tracing::warn!(attempt_id = id, %error, "can't read the journaled handles");
                0
            },
            |handles| handles.len(),
        );
        u32::try_from(journaled.max(waiting)).unwrap_or(u32::MAX)
    }

    fn journal_entries(&self) -> Vec<pb::JournalEntry> {
        let running = self.running.keys().map(|id| pb::JournalEntry {
            attempt_id: id.clone(),
            state: pb::JournalState::Running.into(),
            handles: self.handle_count(id),
        });
        let finished = self.unacked.keys().map(|id| pb::JournalEntry {
            attempt_id: id.clone(),
            state: pb::JournalState::Finished.into(),
            handles: self.handle_count(id),
        });
        running.chain(finished).collect()
    }

    fn free_slots(&self) -> u32 {
        if self.drain.is_some() {
            return 0;
        }
        self.settings
            .slots
            .saturating_sub(u32::try_from(self.tasks_running()).unwrap_or(u32::MAX))
    }

    fn free_watcher_slots(&self) -> u32 {
        if self.drain.is_some() {
            return 0;
        }
        self.settings
            .watcher_slots
            .saturating_sub(u32::try_from(self.wait_steps.len()).unwrap_or(u32::MAX))
            .saturating_sub(u32::try_from(self.triggers.len()).unwrap_or(u32::MAX))
            .saturating_sub(
                u32::try_from(self.starting.values().filter(|s| s.wait_step).count())
                    .unwrap_or(u32::MAX),
            )
    }

    fn note_wait_step(&mut self, spec: &AttemptSpec) {
        if let schedr_model::TaskKind::Sensor { mode, .. } = spec.task.kind {
            self.wait_steps.insert(
                spec.attempt_id.clone(),
                mode == schedr_model::SensorMode::Poke,
            );
        }
    }

    fn ended_running(&mut self, attempt_id: &str) {
        self.running.remove(attempt_id);
        self.wait_steps.remove(attempt_id);
        self.set_slot_gauges();
    }

    /// The attempts running on task slots.
    fn tasks_running(&self) -> usize {
        let starting = self.starting.values().filter(|s| !s.wait_step).count();
        self.running
            .len()
            .saturating_sub(self.wait_steps.len())
            .saturating_add(starting)
    }
}

/// Whether an assignment involves a cleanup (its task has one, or it is one).
fn has_cleanup(prepared: &Prepared) -> bool {
    prepared.spec.task.cleanup.is_some() || prepared.assign.cleanup_only.is_some()
}

/// The `Started` saying a fork server forked `attempt_id` (the master keeps the first start
/// time and takes the method).
fn forked_started(attempt_id: &str) -> pb::WorkerMessage {
    wrap(worker_message::Message::Started(pb::Started {
        attempt_id: attempt_id.to_owned(),
        start_method: pb::StartMethod::Fork.into(),
        // The first `Started`'s time is kept: this one says only the method.
        ..pb::Started::default()
    }))
}

/// What a trigger did.
enum TriggerDone {
    /// It found something: on to the master, `stored` told once it has it.
    Found {
        instance_id: String,
        event: crate::watchers::FoundEvent,
        stored: tokio::sync::oneshot::Sender<()>,
    },
    /// A poke's call ended; why it failed, if it did.
    Poked {
        instance_id: String,
        error: Option<String>,
    },
    /// It ended.
    Ended {
        instance_id: String,
        finished: Box<pb::Finished>,
    },
}

/// How a poke's calls have gone, for the master: at most once a heartbeat unless that changes.
#[derive(Debug, Default)]
struct PokeReport {
    at: Option<Timestamp>,
    error: Option<String>,
    failures: u32,
    unsent: bool,
}

/// A trigger running on this worker.
#[derive(Debug)]
struct RunningTrigger {
    dag_id: String,
    stop: StopSender,
    /// Stopped for no word from the master ([`Agent::stop_triggers_cut_off`]).
    cut_off: bool,
    next_seq: u64,
    /// What it found that the master hasn't said it has, by its place.
    unstored: BTreeMap<u64, (pb::TriggerEvent, tokio::sync::oneshot::Sender<()>)>,
    poke: PokeReport,
}

impl RunningTrigger {
    /// One just started, with its failures in a row so far.
    fn new(dag_id: String, stop: StopSender, failures: u32) -> Self {
        Self {
            dag_id,
            stop,
            cut_off: false,
            next_seq: 0,
            unstored: BTreeMap::new(),
            poke: PokeReport {
                failures,
                ..PokeReport::default()
            },
        }
    }
}

/// Where in `ids` (sorted) a heartbeat's reports start: after `cursor`, the last one the
/// previous heartbeat took, so each gets its turn.
fn start_after(ids: &[&str], cursor: Option<&str>) -> usize {
    cursor.map_or(0, |cursor| ids.partition_point(|id| *id <= cursor))
}

/// The next heartbeat's cursor ([`start_after`]) after taking `taken` of `order`: the last one
/// taken before the first left out, so that one comes first next time (Codex's third review: a
/// later smaller report taken moved the cursor past a skipped larger one, which never came
/// first); none taken, `None` (the cursor stays).
fn cursor_after(order: &[&str], taken: &[bool]) -> Option<String> {
    let skipped = taken.iter().position(|t| !t).unwrap_or(taken.len());
    order[..skipped.min(order.len())]
        .last()
        .map(|id| (*id).to_owned())
}

/// Which of reports of `sizes` bytes go in one message of at most `budget` bytes, in order,
/// a report that doesn't fit left out while a later smaller one may; the first at least, else a
/// single large report would never go (one is no larger than the `TriggerPoked` sent alone for
/// a changed error).
fn within_budget(sizes: &[usize], budget: usize) -> Vec<bool> {
    let mut used = 0usize;
    sizes
        .iter()
        .enumerate()
        .map(|(n, size)| {
            let take = n == 0 || used.saturating_add(*size) <= budget;
            if take {
                used = used.saturating_add(*size);
            }
            take
        })
        .collect()
}

fn poke_report(instance_id: &str, trigger: &RunningTrigger) -> pb::TriggerPoked {
    pb::TriggerPoked {
        dag_id: trigger.dag_id.clone(),
        instance_id: instance_id.to_owned(),
        at: trigger.poke.at.map(proto_time),
        error: trigger.poke.error.clone().unwrap_or_default(),
        failures: trigger.poke.failures,
    }
}

fn proto_time(time: Timestamp) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: time.as_second(),
        nanos: time.subsec_nanosecond(),
    }
}

/// How a trigger ended, as the master hears it: asked to stop, or done with the run it was
/// called for (`@trigger(wait_for=...)`, decision 353), it is no error.
fn trigger_stopped(
    dag_id: String,
    instance_id: String,
    finished: &pb::Finished,
) -> pb::TriggerStopped {
    let asked = finished.status == pb::AttemptStatus::Cancelled as i32
        || finished.status == pb::AttemptStatus::Interrupted as i32
        || finished.status == pb::AttemptStatus::Success as i32;
    let (error_kind, message) = if asked {
        (String::new(), String::new())
    } else {
        let summary: Option<schedr_model::runner::ErrorSummary> =
            serde_json::from_slice(&finished.error_summary_json).ok();
        let kind = if finished.error_kind.is_empty() {
            "trigger_failed".to_owned()
        } else {
            finished.error_kind.clone()
        };
        (
            kind,
            summary.map_or_else(String::new, |s| format!("{}: {}", s.exception, s.message)),
        )
    };
    pb::TriggerStopped {
        dag_id,
        instance_id,
        error_kind,
        message,
        struck: finished.struck,
        code_hash: finished.code_hash.clone(),
        done: finished.status == pb::AttemptStatus::Success as i32,
        returned_event: false,
    }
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

/// When each unacknowledged result is sent again over a session, counted in heartbeats:
/// first at the second heartbeat that finds it unacknowledged (at least one interval after it
/// was sent), then after twice the last gap, up to its `gap_max` ([`MAX_RESEND_GAP`] by
/// default); at most `most` times ([`MAX_RESENDS`]).
#[derive(Debug)]
struct Resends {
    /// Heartbeats so far.
    beat: u64,
    /// Per result: the heartbeat it is due at, the gap after that, and the sends so far.
    due: BTreeMap<String, Resend>,
    /// The most sends of one result.
    most: u32,
    /// The longest gap, in heartbeats.
    gap_max: u32,
}

impl Default for Resends {
    fn default() -> Self {
        Self::limited(MAX_RESENDS, MAX_RESEND_GAP)
    }
}

#[derive(Debug, Clone, Copy)]
struct Resend {
    at: u64,
    gap: u32,
    sent: u32,
}

impl Resends {
    /// None due yet; at most `most` sends of one, gaps of at most `gap_max` heartbeats.
    fn limited(most: u32, gap_max: u32) -> Self {
        Self {
            beat: 0,
            due: BTreeMap::new(),
            most: most.max(1),
            gap_max: gap_max.max(1),
        }
    }

    /// A heartbeat, `unacked` the results unacknowledged now: those due to be sent again; none
    /// when one has been sent `most` times already and is due again (the session is
    /// given up).
    fn due<'a>(&mut self, unacked: impl Iterator<Item = &'a String>) -> Option<Vec<String>> {
        self.beat += 1;
        let beat = self.beat;
        let mut due = BTreeMap::new();
        let mut send = Vec::new();
        for id in unacked {
            let mut resend = self.due.get(id).copied().unwrap_or(Resend {
                at: beat + 1,
                gap: 1,
                sent: 0,
            });
            if resend.at <= beat {
                if resend.sent >= self.most {
                    return None;
                }
                send.push(id.clone());
                resend.gap = resend.gap.saturating_mul(2).min(self.gap_max);
                resend.at = beat + u64::from(resend.gap);
                resend.sent += 1;
            }
            due.insert(id.clone(), resend);
        }
        self.due = due;
        Some(send)
    }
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

/// What a fetch of inputs ended with.
enum Fetched {
    Bytes(Vec<u8>),
    Failed(String),
    /// A chunk came past the `lease` after the master's last word: not word any more.
    Silent,
}

/// Fetches an attempt's inputs, noting each chunk in `heard` (from its value now) unless it
/// came past `lease` after the last.
async fn fetch_inputs(
    client: &mut MasterClient<Channel>,
    attempt_id: &str,
    heard: &watch::Sender<tokio::time::Instant>,
    lease: Option<Duration>,
) -> Fetched {
    let stream = client
        .fetch_inputs(pb::FetchInputsRequest {
            attempt_id: attempt_id.to_owned(),
        })
        .await;
    let mut stream = match stream {
        Ok(response) => response.into_inner(),
        Err(status) => return Fetched::Failed(status.to_string()),
    };
    let mut bytes = Vec::new();
    loop {
        match stream.message().await {
            Ok(Some(chunk)) => {
                let now = tokio::time::Instant::now();
                if lease.is_some_and(|lease| now >= *heard.borrow() + lease) {
                    return Fetched::Silent;
                }
                heard.send_replace(now);
                bytes.extend(chunk.data);
            }
            Ok(None) => return Fetched::Bytes(bytes),
            Err(status) => return Fetched::Failed(status.to_string()),
        }
    }
}

/// A root's hash as reported, of its kind: a script root or a DAG root.
/// A reported hash made from a root's content hash: `kind` (`script` or `dag`) and the
/// reported hashes of the script roots it uses, by name, folded in (decision 301; B167).
#[must_use]
pub fn fold_hash(kind: &str, content: &str, used: &[(String, String)]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(kind.as_bytes());
    hasher.update(b"\n");
    hasher.update(content.as_bytes());
    for (name, hash) in used {
        hasher.update(b"\n");
        hasher.update(name.as_bytes());
        hasher.update(b"=");
        hasher.update(hash.as_bytes());
    }
    let digest = hasher.finalize();
    let mut text = String::with_capacity(crate::scan::HASH_PREFIX.len() + 64);
    text.push_str(crate::scan::HASH_PREFIX);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(text, "{byte:02x}");
    }
    text
}

fn root_hash(setup: &WorkerSetup, name: &str, hash: &str) -> pb::RootHash {
    let kind = if setup.script_roots.contains_key(name) {
        pb::RootKind::Script
    } else {
        pb::RootKind::Dag
    };
    pb::RootHash {
        kind: kind.into(),
        root: name.to_owned(),
        content_hash: hash.to_owned(),
    }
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

/// A parsed file as uploaded: itself, or, when it is too big for the master's message
/// `limit`, an import error saying so and naming the setting (B35).
fn fitted_file(file: pb::ParsedFile, limit: usize) -> pb::ParsedFile {
    let size = prost::Message::encoded_len(&file);
    if size.saturating_add(MESSAGE_OVERHEAD) <= limit {
        return file;
    }
    let message = format!(
        "the file's parse result is {size} bytes, more than the master accepts ({limit} \
         bytes, [grpc] max_message_size): raise the setting, or split the file"
    );
    tracing::error!(path = file.path.as_str(), %message, "parsed file not uploaded");
    pb::ParsedFile {
        path: file.path,
        dag_json: Vec::new(),
        import_error: Some(pb::ImportError {
            exception: schedr_model::runner::PARSE_RESULT_TOO_LARGE_EXCEPTION.to_owned(),
            message,
            traceback: String::new(),
        }),
        connection_json: Vec::new(),
        // Kept: its DAG root still uses them (decision 304).
        script_roots: file.script_roots,
    }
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

/// The next change of the shutdown request count; never, without one (or once it is gone).
async fn next_request(shutdown: &mut Option<watch::Receiver<u32>>) -> u32 {
    if let Some(requests) = shutdown
        && requests.changed().await.is_ok()
    {
        return *requests.borrow();
    }
    std::future::pending().await
}

/// Handles for the master, from place `first` on.
fn handles_message(attempt_id: String, first: u32, handles: &[CleanupHandle]) -> pb::WorkerMessage {
    wrap(worker_message::Message::HandlesAdded(pb::HandlesAdded {
        attempt_id,
        first,
        handle_json: handles
            .iter()
            .filter_map(|handle| serde_json::to_vec(handle).ok())
            .collect(),
    }))
}

/// An attempt's report, as the master hears of it (decision 513).
fn report_message(
    attempt_id: String,
    (extension, extension_version): (String, String),
    report: &crate::reports::Report,
) -> pb::WorkerMessage {
    let report = match report {
        crate::reports::Report::Status(status) => {
            pb::attempt_reported::Report::Status(pb::StatusReport {
                at_ms: status.at.as_millisecond(),
                phase: status.phase.clone(),
                message: status.message.clone(),
                progress: status.progress,
            })
        }
        crate::reports::Report::Link(link) => pb::attempt_reported::Report::Link(pb::LinkReport {
            label: link.label.clone(),
            url: link.url.clone(),
        }),
    };
    wrap(worker_message::Message::AttemptReported(
        pb::AttemptReported {
            attempt_id,
            report: Some(report),
            extension,
            extension_version,
        },
    ))
}

/// A task's end, as the master hears of it.
fn task_ended_message(result: pb::Finished) -> pb::WorkerMessage {
    wrap(worker_message::Message::TaskEnded(pb::TaskEnded {
        result: Some(result),
    }))
}

/// Why a session ends when the master has gone silent.
const UNANSWERED: &str = "the master answered no heartbeat in time";
const NOT_REGISTERED: &str = "the master didn't register this worker in time";
const NO_WORD: &str = "no word from the master for the worker lease";

/// The earlier of two moments, either of them maybe none.
fn earliest(
    a: Option<tokio::time::Instant>,
    b: Option<tokio::time::Instant>,
) -> Option<tokio::time::Instant> {
    a.into_iter().chain(b).min()
}

/// Why a session ends when the answer to its `Register` no longer stands.
const TOO_LATE: &str = "the master's answer came after the worker lease; asking again";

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

/// The result of a task the agent's restart stopped: `lost`, as the master would end it, and
/// using a retry (the crash may have been its own).
fn restarted(attempt_id: &str) -> pb::Finished {
    let message = "the worker's agent restarted while the attempt ran (possibly out of memory)";
    pb::Finished {
        attempt_id: attempt_id.to_owned(),
        status: pb::AttemptStatus::Lost.into(),
        error_summary_json: ErrorSummary::json("WorkerRestarted", message).into_bytes(),
        ..pb::Finished::default()
    }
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

/// The result of an attempt that had secrets: its Python output and error summary masked
/// (a command's are its masked streams already), and a failure after a failed on-demand read
/// given that read's error kind (decision 168).
fn ended_with_secrets(finished: &mut pb::Finished, secrets: &AttemptSecrets, python: bool) {
    if python && !secrets.mask.is_empty() {
        for field in [&mut finished.output_json, &mut finished.error_summary_json] {
            if field.is_empty() {
                continue;
            }
            if let Ok(value) = serde_json::from_slice::<serde_json::Value>(field) {
                *field = serde_json::to_vec(&secrets.mask.mask_json(&value)).unwrap_or_default();
            } else {
                *field = secrets.mask.mask(field);
            }
        }
    }
    let failed = finished.status == i32::from(pb::AttemptStatus::Failed);
    if failed
        && finished.error_kind.is_empty()
        && let Some(kind) = secrets.failed_kind()
    {
        kind.clone_into(&mut finished.error_kind);
    }
}

/// The log's warning for each secret too short to be masked (never its value), once: those
/// noted since the last call.
fn too_short_lines(secrets: &AttemptSecrets, min: usize) -> String {
    use std::fmt::Write as _;
    let short = std::mem::take(
        &mut *secrets
            .too_short
            .lock()
            .unwrap_or_else(PoisonError::into_inner),
    );
    let mut lines = String::new();
    for name in &short {
        let _ = writeln!(
            lines,
            "schedr: `{name}` is too short to be masked (under {min} characters, \
             [secret_storage] min_mask_length): it shows in this log as it is"
        );
    }
    lines
}

/// The log's note of each secret masked (decision 167: an output may have changed).
fn masked_lines(secrets: &AttemptSecrets) -> String {
    use std::fmt::Write as _;
    let mut lines = String::new();
    for (label, count) in secrets.mask.counts() {
        let times = if count == 1 {
            "once".to_owned()
        } else {
            format!("{count} times")
        };
        let _ = writeln!(
            lines,
            "schedr: `{label}` was masked {times} in this task's log and output (`****`): \
             every text equal to its value is masked, also where it isn't the secret"
        );
    }
    // A value can be a word of the note, or its own path or key: masked here too.
    secrets.mask.mask_text(&lines)
}

/// Appends the agent's own lines to a task's log (never through a link, as the log is
/// opened for the task).
async fn append_log(path: &Path, text: &str) {
    if text.is_empty() {
        return;
    }
    match crate::process::open_log_file(path).await {
        Ok(mut file) => {
            use tokio::io::AsyncWriteExt as _;
            let _ = file.write_all(text.as_bytes()).await;
            let _ = file.flush().await;
        }
        Err(error) => tracing::warn!(%error, path = %path.display(), "can't write to a task log"),
    }
}

/// Sleeps for `timeout`; forever without one.
async fn sleep_for(timeout: Option<Duration>) {
    match timeout {
        Some(timeout) => tokio::time::sleep(timeout).await,
        None => std::future::pending().await,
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

/// Whether a trigger's task batches what it finds (`@trigger.poke(batch=...)`, decision 352).
fn batches(task: &schedr_model::Task) -> bool {
    matches!(
        task.kind,
        schedr_model::TaskKind::Sensor {
            batch_ms: Some(_),
            ..
        }
    )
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
