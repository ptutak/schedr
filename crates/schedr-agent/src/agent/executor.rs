//! How an attempt runs: the `Executor` the agent drives and `ProcessExecutor`, the real one
//! (a task's process, its cleanup, secrets and logs).

use super::{
    AGENT_VERSION, AgentMetrics, ApiCaller, Arc, AtomicBool, AttemptHandles, AttemptResource,
    AttemptSecrets, AttemptSpec, BTreeMap, CleanupHandle, CleanupRun, ConnectionJob, CtxInfo,
    DAG_FILE_MISSING, Duration, ErrorSummary, ForkServers, Gate, Instant, Limits, Mask, MemorySeen,
    NotRun, Ordering, ParseRequest, ParsedFile, Pass, Path, PathBuf, Plan, PoisonError,
    ProcessParseRunner, ProcessSpec, PythonTask, Ran, SecretStores, SharedSeen, Spawned,
    StopReason, Stops, TaskCleanup, TaskEnded, TaskKind, WorkerSetup, default_outcomes,
    failed_before_start, finished, over_budget_message, pb, plan_at, process_identity,
    refusal_detail, remove_connection_files, run_command, run_python, stopped_before_start,
    use_cleanup_script, watch, watch_group, with_resource_value,
};

/// The error kind of an attempt whose process couldn't be started.
pub const START_FAILED: &str = "start_failed";

/// The master's word as it is now, before each try of a cleanup (Codex's reviews of B255): a
/// `CLEAN_REST` given meanwhile leaves out the handles it had, once. Whether it did.
pub(super) fn take_rest(spec: &mut AttemptSpec, handles: &AttemptHandles) -> bool {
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
pub(super) async fn barrier_word(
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
pub(super) const UNANSWERED_AGAIN: Duration = Duration::from_secs(1);

/// A cleanup that didn't start within its timeout: its secrets not read, its services not
/// ready.
pub(super) const CLEANUP_TIMED_OUT: &str = "timed_out";

/// What an attempt's processes share: the task's and each try of its cleanup.
#[derive(Clone, Copy)]
pub(super) struct Shared<'a> {
    pub(super) secrets: &'a Arc<AttemptSecrets>,
    pub(super) handles: &'a Arc<AttemptHandles>,
    /// Its status and links (decision 513).
    pub(super) reports: &'a Arc<crate::reports::AttemptReports>,
    /// Set when a process starts.
    pub(super) started: &'a AtomicBool,
    /// Told each process.
    pub(super) spawned: &'a Spawned,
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
pub(super) static NO_PROC_SAID: AtomicBool = AtomicBool::new(false);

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
pub(super) fn warn_unidentified(pid: i32, error: &std::io::Error) {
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
        let connection_dir = self.setup.connection_dir.join(spec.attempt_id.as_str());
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
        let connection_dir = self.setup.connection_dir.join(spec.attempt_id.as_str());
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
    pub(super) async fn run_with_service(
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
    pub(super) fn finished_of(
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
    pub(super) fn callers(&self, spec: &AttemptSpec) -> Option<Arc<crate::service::Callers>> {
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

    pub(super) async fn service_link(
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
    pub(super) fn figured(&self, task: &schedr_model::Task) -> Option<crate::reports::Figured> {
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

    pub(super) async fn run_attempt(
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
    pub(super) async fn fetch_secrets(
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
        .with_connection_dir(self.setup.connection_dir.join(spec.attempt_id.as_str()));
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
    pub(super) async fn kept_cleanup(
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
    pub(super) async fn run_cleanup(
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
    pub(super) async fn ready_try(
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
    pub(super) fn cleanup_services(&self, spec: &AttemptSpec) -> Vec<String> {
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
    pub(super) async fn cleanup_services_back(&self, spec: &AttemptSpec) {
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
    pub(super) fn services_not_back(&self, spec: &AttemptSpec, timeout: Duration) -> String {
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
    pub(super) fn plan_try(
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
    pub(super) fn cleanup_barrier(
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
    pub(super) fn watched(&self, spec: &AttemptSpec) -> (SharedSeen, crate::memory::Watched) {
        let seen = SharedSeen::default();
        let watched = self.running_memory.watch(
            schedr_model::usage::TaskMemory {
                attempt_id: spec.attempt_id.to_string(),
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
    pub(super) fn command_ctx(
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

    pub(super) async fn run_planned(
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
                crate::memory::NoPss::when_forked(forked),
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

    pub(super) async fn parse_files(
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

/// The exception named in the error summary of an attempt killed over its memory budget.
pub const MEMORY_EXCEPTION: &str = "MemoryBudgetExceeded";

/// A command's connections given as variables (`connections={"DB": warehouse}`, decision
/// 184): their files written, their variables merged; two giving one variable are refused.
pub(super) async fn command_connections(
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

/// The result of an attempt that had secrets: its Python output and error summary masked
/// (a command's are its masked streams already), and a failure after a failed on-demand read
/// given that read's error kind (decision 168).
pub(super) fn ended_with_secrets(
    finished: &mut pb::Finished,
    secrets: &AttemptSecrets,
    python: bool,
) {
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
pub(super) fn too_short_lines(secrets: &AttemptSecrets, min: usize) -> String {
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
pub(super) fn masked_lines(secrets: &AttemptSecrets) -> String {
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
pub(super) async fn append_log(path: &Path, text: &str) {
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
pub(super) async fn sleep_for(timeout: Option<Duration>) {
    match timeout {
        Some(timeout) => tokio::time::sleep(timeout).await,
        None => std::future::pending().await,
    }
}
