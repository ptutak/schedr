//! Starting real processes for attempts and parse jobs: the runner with its end of a fresh
//! socket pair, commands as they are, each supervised (timeout, cancel, SIGTERM then SIGKILL).
//!
//! A runner gets its channel to the agent as an **inherited, already connected socket**
//! (`SCHEDR_AGENT_FD`), not a path to connect to: no socket file, no directory, no path-length
//! limit, and no other process can connect (see archive/PROJECT.md, Rust/Python integration).
//!
//! The thin operating-system layer under [`crate::agent`], like [`crate::process`]: exercised
//! by the integration tests (`tests/runner.rs`); the decisions around it are unit-tested in
//! [`crate::attempt`], [`crate::parse`] and [`crate::supervise`].

use std::os::fd::{AsRawFd, OwnedFd};
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

use prometheus_client::metrics::counter::Counter;
use schedr_model::SecretName;
use schedr_model::ctx::CTX_FD_ENV;
use schedr_model::runner::{AgentMessage, ParseRequest, RunnerMessage, RunnerMode, TaskRequest};
use tokio::net::UnixStream;

use crate::attempt::{Ran, StartTimes};
use crate::channel::{ChannelError, accept_runner, read_message, write_message};
use crate::ctx::CtxInfo;
use crate::fork::{ForkServers, Forked, ForkedProcess, GroupHold};
use crate::handles::{AttemptHandles, HandleError};
use crate::memory::{GroupWatch, MemoryWatch, SharedSeen, over_budget_message, watch_group};
use crate::output::TailBuffer;
use crate::parse::{ParseRunner, ParseSession};
use crate::process::{OsProcess, ProcessSpec, spawn, spawn_passing};
use crate::secrets::{AttemptSecrets, ConnectionError, SecretError};
use crate::status::{StopReason, Termination};
use crate::supervise::{Limits, Process, Signal, Stops, Supervised, supervise};

/// The environment variable with the runner's descriptor of its socket to the agent.
pub const FD_ENV: &str = "SCHEDR_AGENT_FD";

/// How long a started runner has to say hello, unless `[worker] runner_start_timeout` says.
pub const RUNNER_START_TIMEOUT: Duration = Duration::from_secs(30);

/// The version runners must have (the same `schedr` package as the agent).
pub const AGENT_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Why a process couldn't be started or talked to.
#[derive(Debug, thiserror::Error)]
pub enum LaunchError {
    /// Starting it, its socket or its log file failed.
    #[error("can't start {what}: {source}")]
    Start {
        /// What was being started.
        what: String,
        /// The error.
        source: std::io::Error,
    },
    /// The runner didn't say hello in time.
    #[error("the runner didn't say hello within {0:?}")]
    NoHello(Duration),
    /// The runner connected in another mode than it was started in.
    #[error("the runner said it is in {got:?} mode, expected {expected:?}")]
    WrongMode {
        /// The mode it was started in.
        expected: RunnerMode,
        /// The mode it said.
        got: RunnerMode,
    },
    /// Talking to the runner failed.
    #[error(transparent)]
    Channel(#[from] ChannelError),
    /// Waiting for or signalling the process failed.
    #[error("supervising the process: {0}")]
    Supervise(std::io::Error),
}

/// A runner that connected and said hello.
#[derive(Debug)]
pub struct Runner {
    /// Its process.
    pub process: OsProcess,
    /// Its socket.
    pub stream: UnixStream,
    /// From starting its process to its hello.
    pub hello_after: Duration,
}

/// Starts the runner described by `spec` in `mode`, handing it its end of a new socket pair,
/// and completes the handshake; `spawned` gets its process ID as soon as it runs.
///
/// # Errors
///
/// [`LaunchError`] if it can't be started, doesn't say hello in time, or is in another mode or
/// version (it was refused then).
pub async fn start_runner(
    spec: &ProcessSpec,
    mode: RunnerMode,
    spawned: impl FnOnce(i32),
) -> Result<Runner, LaunchError> {
    let (process, mut stream, starting) = spawn_runner(spec, None, spawned).await?;
    match handshake(&mut stream, mode, spec.start_timeout, None).await {
        Handshake::Said(Ok(_)) => Ok(Runner {
            process,
            stream,
            hello_after: starting.elapsed(),
        }),
        Handshake::Said(Err(error)) => {
            abandon(process, spec.output_drain).await;
            Err(error)
        }
        // Without stops, the handshake isn't cut short.
        Handshake::Stopped(_) => unreachable!("a handshake without stops isn't stopped"),
    }
}

/// Starts the runner described by `spec`, handing it its end of a new socket pair; `spawned`
/// gets its process ID as soon as it runs. Returns the process, the agent's end of the
/// socket, and when it was started.
async fn spawn_runner(
    spec: &ProcessSpec,
    service: Option<OwnedFd>,
    spawned: impl FnOnce(i32),
) -> Result<(OsProcess, UnixStream, Instant), LaunchError> {
    let start = |what: &str, source| LaunchError::Start {
        what: what.to_owned(),
        source,
    };
    let (ours, theirs) =
        std::os::unix::net::UnixStream::pair().map_err(|e| start("the runner's socket", e))?;
    let mut spec = spec.clone();
    spec.env
        .insert(FD_ENV.to_owned(), theirs.as_raw_fd().to_string());
    let mut pass = vec![OwnedFd::from(theirs)];
    // A plugin's end of its attempt's connection to its service (decision 518).
    if let Some(service) = service {
        spec.env.insert(
            crate::service::SERVICE_FD_ENV.to_owned(),
            service.as_raw_fd().to_string(),
        );
        pass.push(service);
    }
    let starting = Instant::now();
    let process = spawn_passing(&spec, pass)
        .await
        .map_err(|e| start("the runner", e))?;
    spawned(process.id());
    ours.set_nonblocking(true)
        .map_err(|e| start("the runner's socket", e))?;
    let stream = UnixStream::from_std(ours).map_err(|e| start("the runner's socket", e))?;
    Ok((process, stream, starting))
}

/// How a runner's handshake ended.
enum Handshake {
    /// It said hello in `mode` with what it declared (`Ok`), or didn't in time, or said
    /// something else.
    Said(Result<crate::channel::Declared, LaunchError>),
    /// A reason to stop the attempt came first (B56): its cancel, or its deadline passing.
    Stopped(StopReason),
}

/// Waits for the runner's hello in `mode`, for at most `timeout`. With
/// `stops`, an attempt's reasons to stop and its deadline (`None` for none) are raced
/// against it: the first to come ends the wait.
async fn handshake(
    stream: &mut UnixStream,
    mode: RunnerMode,
    timeout: Duration,
    stops: Option<(&mut Stops, Option<tokio::time::Instant>)>,
) -> Handshake {
    let hello = async {
        match tokio::time::timeout(timeout, accept_runner(stream, AGENT_VERSION)).await {
            Ok(Ok((said, declared))) if said == mode => Ok(declared),
            Ok(Ok((said, _))) => Err(LaunchError::WrongMode {
                expected: mode,
                got: said,
            }),
            Ok(Err(error)) => Err(error.into()),
            Err(_) => Err(LaunchError::NoHello(timeout)),
        }
    };
    match unless_stopped(hello, stops).await {
        Ok(said) => Handshake::Said(said),
        Err(reason) => Handshake::Stopped(reason),
    }
}

/// `work`'s result, unless a reason in `stops` or their deadline comes first (reasons first,
/// as in `supervise`); `work` is then dropped. Without `stops`, `work` alone.
pub(crate) async fn unless_stopped<T>(
    work: impl Future<Output = T>,
    stops: Option<(&mut Stops, Option<tokio::time::Instant>)>,
) -> Result<T, StopReason> {
    let Some((stops, deadline)) = stops else {
        return Ok(work.await);
    };
    let deadline = async {
        match deadline {
            Some(deadline) => tokio::time::sleep_until(deadline).await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        biased;
        reason = stops.next_reason() => Err(reason),
        () = deadline => Err(StopReason::TimedOut),
        done = work => Ok(done),
    }
}

/// How long a stopped runner's output may take to reach its log. A process it started in a
/// session of its own outlives the kill and can hold the pipes open; the log is then left
/// as it is rather than waiting forever.
pub const OUTPUT_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Stops a runner (one that failed to start, or a finished parse session) and waits until
/// what it printed is in its log (the caller may show it), for at most
/// `output_drain`.
async fn abandon(mut process: OsProcess, output_drain: Duration) {
    let _ = process.signal(Signal::Kill);
    let _ = process.wait().await;
    let _ = tokio::time::timeout(output_drain, process.output()).await;
}

/// A task's runner process: spawned, or forked from a fork server.
#[derive(Debug)]
pub enum TaskProcess {
    /// A child of the agent.
    Spawned(OsProcess),
    /// A child of a fork server's shim.
    Forked(ForkedProcess),
}

impl TaskProcess {
    /// The end of a task whose leader exited: its output read for at most `drain`, then what
    /// is left of its group killed (B274).
    ///
    /// # Errors
    ///
    /// As [`Self::output`].
    pub async fn finish(self, drain: Duration) -> std::io::Result<(TailBuffer, TailBuffer)> {
        match self {
            Self::Spawned(process) => process.finish(drain).await,
            Self::Forked(process) => process.finish(drain).await,
        }
    }

    /// The captured stdout and stderr, once both pipes are closed.
    ///
    /// # Errors
    ///
    /// Returns an I/O error from reading a pipe or writing the log file.
    pub async fn output(self) -> std::io::Result<(TailBuffer, TailBuffer)> {
        match self {
            Self::Spawned(process) => process.output().await,
            Self::Forked(process) => process.output().await,
        }
    }
}

impl Process for TaskProcess {
    async fn wait(&mut self) -> std::io::Result<Termination> {
        match self {
            Self::Spawned(process) => process.wait().await,
            Self::Forked(process) => process.wait().await,
        }
    }

    fn signal(&mut self, signal: Signal) -> std::io::Result<()> {
        match self {
            Self::Spawned(process) => process.signal(signal),
            Self::Forked(process) => process.signal(signal),
        }
    }

    fn group_alive(&self) -> bool {
        match self {
            Self::Spawned(process) => process.group_alive(),
            Self::Forked(process) => process.group_alive(),
        }
    }

    fn leader_ended(&self) -> bool {
        match self {
            Self::Spawned(process) => process.leader_ended(),
            Self::Forked(process) => process.leader_ended(),
        }
    }

    fn ended(&self) -> crate::usage::Ended {
        match self {
            Self::Spawned(process) => process.ended(),
            Self::Forked(process) => process.ended(),
        }
    }
}

/// A task's runner as its start left it.
enum Start {
    /// It said hello: its process, its socket, how long it took, and what it declared.
    Ready(TaskProcess, UnixStream, Duration, crate::channel::Declared),
    /// A reason to stop the attempt came first (B56): the process still runs, for
    /// `supervise` to stop.
    Stopped(TaskProcess, StopReason),
    /// A reason to stop came while waiting for a fork server: no runner was started.
    NotStarted(StopReason),
}

/// Starts a Python task's runner, forked by `forks` if they can (from the preloaded server
/// only with `preload`), else spawned, and completes the handshake, unless a reason in `stops`
/// or their deadline comes first (an attempt's; a parse runner has none); `spawned` gets its process ID (and whether it was forked) as
/// soon as it runs, and `hold` a forked one's [`GroupHold`]. A forked runner that fails the
/// handshake isn't spawned again: it ran.
async fn start_task_runner(
    spec: &ProcessSpec,
    (mode, service): (RunnerMode, Option<OwnedFd>),
    forks: Option<&ForkServers>,
    preload: bool,
    hold: &mut Option<GroupHold>,
    stops: Option<(&mut Stops, Option<tokio::time::Instant>)>,
    spawned: impl FnOnce(i32, bool),
) -> Result<Start, LaunchError> {
    let starting = Instant::now();
    let mut stops = stops;
    // Waiting for a fork server (another runner's fork may hold it) is part of the start
    // too (B56): a fork abandoned midway is the fork server's to recover from (out of step,
    // restarted), and its runner, its channel closed, ends.
    let forked = match forks {
        Some(forks) => {
            let again = stops
                .as_mut()
                .map(|(stops, deadline)| (&mut **stops, *deadline));
            match unless_stopped(forks.fork(spec, mode, preload), again).await {
                Ok(forked) => forked.ok(),
                Err(reason) => return Ok(Start::NotStarted(reason)),
            }
        }
        None => None,
    };
    let (mut process, mut stream) = if let Some(Forked {
        process,
        stream,
        hold: held,
    }) = forked
    {
        *hold = Some(held);
        spawned(process.id(), true);
        (TaskProcess::Forked(process), stream)
    } else {
        let (process, stream, _) = spawn_runner(spec, service, |pid| spawned(pid, false)).await?;
        (TaskProcess::Spawned(process), stream)
    };
    let error = match handshake(&mut stream, mode, spec.start_timeout, stops).await {
        Handshake::Said(Ok(declared)) => {
            return Ok(Start::Ready(process, stream, starting.elapsed(), declared));
        }
        Handshake::Stopped(reason) => return Ok(Start::Stopped(process, reason)),
        Handshake::Said(Err(error)) => error,
    };
    let _ = process.signal(Signal::Kill);
    let _ = process.wait().await;
    let _ = tokio::time::timeout(spec.output_drain, process.output()).await;
    Err(error)
}

/// A Python task to run: the runner's request, and the attempt's secrets (it may read one
/// under a declared prefix while it runs).
#[derive(Debug)]
pub struct PythonTask {
    /// The request.
    pub request: TaskRequest,
    /// The attempt's secrets; none for a task without any.
    pub secrets: Option<Arc<AttemptSecrets>>,
    /// The attempt's cleanup handles; none outside an attempt.
    pub handles: Option<Arc<AttemptHandles>>,
    /// Where a trigger's events go; none for anything else.
    pub events: Option<crate::watchers::EventSink>,
    /// What it calls schedr's REST API with; none: it can't.
    pub api: Option<crate::api::ApiCaller>,
    /// Where its status and links are kept (decision 513); none: they are dropped.
    pub reports: Option<Arc<crate::reports::AttemptReports>>,
    /// An extension attempt's connection to its service (decision 518): its plugin's end,
    /// passed as `SCHEDR_SERVICE_FD`; none without a service.
    pub service: Option<crate::service::Link>,
    /// A Python task's calls to the services it uses (decision 536); none: it uses none.
    pub callers: Option<Arc<crate::service::Callers>>,
}

impl From<TaskRequest> for PythonTask {
    fn from(request: TaskRequest) -> Self {
        Self {
            request,
            secrets: None,
            handles: None,
            events: None,
            api: None,
            reports: None,
            service: None,
            callers: None,
        }
    }
}

/// The answer to one of a task's asks answered in turn: a secret, a handle, a connection, a
/// service call, an API call.
async fn answer_ask(ask: RunnerMessage, answers: TaskAnswers<'_>) -> AgentMessage {
    let TaskAnswers {
        secrets,
        handles,
        api,
        callers,
        ..
    } = answers;
    match ask {
        RunnerMessage::SecretGet { secret } => secret_answer(secrets, &secret).await,
        RunnerMessage::HandleAdd { handle } => {
            let added = match handles {
                Some(handles) => handles.add(handle).await,
                None => Err(HandleError::NoCleanup),
            };
            added.map_or_else(
                |error| AgentMessage::HandleRefused {
                    message: error.to_string(),
                },
                |()| AgentMessage::HandleAdded,
            )
        }
        RunnerMessage::ConnectionGet { name } => connection_answer(secrets, &name).await,
        // One call at a time per caller (the user, decision 536).
        RunnerMessage::ServiceCall {
            extension,
            versions,
            method,
            args,
            signature,
        } => {
            service_answer(
                callers,
                (&extension, &versions),
                (&method, signature.as_deref()),
                args,
            )
            .await
        }
        RunnerMessage::ApiCall {
            method,
            path,
            body,
            idempotency_key,
        } => {
            let request = crate::api::ApiRequest {
                method,
                path,
                body,
                idempotency_key,
                masked: false,
            };
            plugin_call(api, secrets, request).await
        }
        other => AgentMessage::ServiceFailed {
            message: format!("not an ask answered here: {other:?}"),
        },
    }
}

/// What a task's conversation answers its runner with: its secrets, handles, API caller,
/// reports and service calls, each none where the task has none.
#[derive(Clone, Copy)]
struct TaskAnswers<'a> {
    secrets: Option<&'a AttemptSecrets>,
    handles: Option<&'a AttemptHandles>,
    api: Option<&'a crate::api::ApiCaller>,
    reports: Option<&'a crate::reports::AttemptReports>,
    callers: Option<&'a crate::service::Callers>,
}

/// A [`RunnerMessage::ServiceCall`]'s answer: the call made through the caller's own
/// connections (decision 536), or why not.
pub async fn service_answer(
    callers: Option<&crate::service::Callers>,
    (extension, versions): (&str, &[String]),
    method: (&str, Option<&str>),
    args: serde_json::Value,
) -> AgentMessage {
    let Some(callers) = callers else {
        return AgentMessage::ServiceFailed {
            message: format!(
                "this process calls no service: the `{extension}` service wasn't found among \
                 what it uses when its DAG was read; name it in `uses=`"
            ),
        };
    };
    match callers.call(extension, versions, method, args).await {
        Ok(result) => AgentMessage::ServiceAnswer { result },
        Err(message) => AgentMessage::ServiceFailed { message },
    }
}

/// Sends the task request and serves the runner until its result: its import time, and the
/// secrets it reads (`task_ctx.secret`). Returns the result (`None` if the channel broke)
/// and how long the import took, if it said.
async fn task_conversation(
    stream: &mut UnixStream,
    request: TaskRequest,
    answers: TaskAnswers<'_>,
) -> (Option<RunnerMessage>, Option<Duration>) {
    let TaskAnswers {
        secrets,
        api,
        reports,
        ..
    } = answers;
    let request = if matches!(request.task.kind, schedr_model::TaskKind::Extension { .. }) {
        AgentMessage::ExtensionTask(Box::new(request))
    } else {
        AgentMessage::Task(Box::new(request))
    };
    if write_message(stream, &request).await.is_err() {
        return (None, None);
    }
    let sent = Instant::now();
    let mut import = None;
    // A plugin's notifications' sender, made with its first (M5.2i8).
    let mut notifier = None;
    loop {
        let message: Result<RunnerMessage, ChannelError> = read_message(stream).await;
        match message {
            // The first one counts; a repeat isn't the result.
            Ok(RunnerMessage::TaskImported) => {
                import.get_or_insert_with(|| sent.elapsed());
            }
            // Served in turn: the runner waits for each answer.
            Ok(
                ask @ (RunnerMessage::SecretGet { .. }
                | RunnerMessage::HandleAdd { .. }
                | RunnerMessage::ConnectionGet { .. }
                | RunnerMessage::ServiceCall { .. }
                | RunnerMessage::ApiCall { .. }),
            ) => {
                let answer = answer_ask(ask, answers).await;
                if write_message(stream, &answer).await.is_err() {
                    return (None, import);
                }
            }
            Ok(
                report @ (RunnerMessage::Status { .. }
                | RunnerMessage::Link { .. }
                | RunnerMessage::Metrics { .. }),
            ) => keep_report(reports, report),
            // No answer (M5.2i8): sent on to the master as the task's own notification is, its
            // refusal (over the attempt's quota, the master away) in the worker's log.
            Ok(RunnerMessage::Notify { event, text, data }) => {
                let attempt = (reports, api, secrets);
                notify(&mut notifier, attempt, &event, text.as_deref(), data);
            }
            // Answered in turn, as any request (decision 513): what supervision wrote when it
            // sent SIGTERM, and the grace left.
            Ok(RunnerMessage::StopReasonGet) => {
                let (reason, left) = reports.map_or(
                    (None, Duration::ZERO),
                    crate::reports::AttemptReports::stop_reason,
                );
                let answer = AgentMessage::StopReason {
                    reason,
                    grace_ms: u64::try_from(left.as_millis()).unwrap_or(u64::MAX),
                };
                if write_message(stream, &answer).await.is_err() {
                    return (None, import);
                }
            }
            Ok(message) => return (Some(message), import),
            Err(_) => {
                // A message over the limit, or one that can't be read: the channel is closed
                // both ways, so a runner still writing fails at once instead of blocking with
                // no reader, its slot held until a timeout that may not be set (B275).
                let _ = rustix::net::shutdown(&*stream, rustix::net::Shutdown::Both);
                return (None, import);
            }
        }
    }
}

/// A runner's call to the API, masked, answered. An extension's event goes through `notify`,
/// which checks it is declared (M5.2i8): its form in a call of the runner's own is refused.
async fn plugin_call(
    api: Option<&crate::api::ApiCaller>,
    secrets: Option<&AttemptSecrets>,
    request: crate::api::ApiRequest,
) -> AgentMessage {
    let bare = request
        .path
        .split_once('?')
        .map_or(request.path.as_str(), |(bare, _)| bare);
    let forged = bare.trim_end_matches('/') == crate::reports::NOTIFICATIONS_PATH
        && request
            .body
            .as_ref()
            .is_some_and(|body| body.get("extension_event").is_some());
    if forged {
        return AgentMessage::ApiAnswer {
            status: 403,
            body: serde_json::json!({"error": "an extension's event is sent with `notify`, as \
                one it declared"}),
            note: None,
        };
    }
    crate::api::runner_answer(api, request.masked_by(secrets)).await
}

/// The notifications a conversation may have on their way at once (M5.2i8): the master's
/// default `[notifications] max_per_attempt`, past which it would refuse them anyway.
const NOTIFICATIONS_ON_THEIR_WAY: usize = 100;

/// A notification on its way to the master, and what to record once it is accepted.
type Notifying = (crate::api::ApiRequest, Option<crate::reports::Notified>);

/// A plugin's declared notification (M5.2i8), masked, handed to the conversation's sender, which
/// sends them on to the master one after another without the conversation waiting (agy's review:
/// awaited here, a slow master held the plugin's next messages, its result among them). An
/// undeclared one is dropped, said once in the worker's log and on its extension's page; one past
/// [`NOTIFICATIONS_ON_THEIR_WAY`] is dropped with a warning.
fn notify(
    sender: &mut Option<tokio::sync::mpsc::Sender<Notifying>>,
    (reports, api, secrets): (
        Option<&crate::reports::AttemptReports>,
        Option<&crate::api::ApiCaller>,
        Option<&AttemptSecrets>,
    ),
    event: &str,
    text: Option<&str>,
    data: Option<serde_json::Value>,
) {
    let Some(reports) = reports else {
        return;
    };
    let (body, notified) = match reports.notification(event, text, data) {
        Ok(sent) => sent,
        Err(crate::reports::Refused::UndeclaredAgain) => return,
        Err(why) => {
            tracing::warn!("a plugin's notification: {why}");
            return;
        }
    };
    let request = crate::api::ApiRequest {
        method: "POST".to_owned(),
        path: crate::reports::NOTIFICATIONS_PATH.to_owned(),
        body: Some(body),
        idempotency_key: None,
        masked: false,
    }
    .masked_by(secrets);
    let sender = sender.get_or_insert_with(|| {
        let (sender, mut receiver) =
            tokio::sync::mpsc::channel::<Notifying>(NOTIFICATIONS_ON_THEIR_WAY);
        let api = api.cloned();
        // Ends once the conversation drops its sender and the last one is sent; waited for
        // before the attempt's end is told.
        let sending = tokio::spawn(async move {
            while let Some((request, notified)) = receiver.recv().await {
                match crate::api::runner_answer(api.as_ref(), request).await {
                    AgentMessage::ApiAnswer { status, .. } if (200..300).contains(&status) => {
                        if let Some(notified) = notified {
                            notified.record();
                        }
                    }
                    AgentMessage::ApiAnswer { status, body, .. } => tracing::warn!(
                        status,
                        "a plugin's notification not sent: {}",
                        String::from_utf8_lossy(&serde_json::to_vec(&body).unwrap_or_default())
                    ),
                    _ => {}
                }
            }
        });
        reports.notifying(sending);
        sender
    });
    if sender.try_send((request, notified)).is_err() {
        tracing::warn!(
            "a plugin's notification dropped: {NOTIFICATIONS_ON_THEIR_WAY} on their way already"
        );
    }
}

/// Keeps a report (decision 513), which has no answer; a refused one is said in the worker's
/// log. Metrics come in piece 3 of M5.2i5.
fn keep_report(reports: Option<&crate::reports::AttemptReports>, report: RunnerMessage) {
    let Some(reports) = reports else {
        return;
    };
    let kept = match report {
        RunnerMessage::Status {
            phase,
            message,
            progress,
        } => reports.status(&phase, message.as_deref(), progress),
        RunnerMessage::Link { label, url } => reports.link(&label, &url),
        RunnerMessage::Metrics { points } => {
            reports.metrics(&points);
            Ok(())
        }
        _ => Ok(()),
    };
    if let Err(why) = kept {
        tracing::warn!("a report not kept: {why}");
    }
}

/// The mode `task`'s runner starts in, and the fork servers it may come from: an extension's
/// plugin is its own program (decision 510), spawned, never forked from the Python fork server;
/// a task asking for a fresh process or a hard memory cap is spawned too.
fn runner_mode<'a>(
    task: &schedr_model::Task,
    forks: Option<&'a ForkServers>,
) -> (RunnerMode, Option<&'a ForkServers>) {
    if matches!(task.kind, schedr_model::TaskKind::Extension { .. }) {
        return (RunnerMode::Extension, None);
    }
    let settings = &task.settings;
    let forks = forks.filter(|_| !settings.fresh_process && !settings.hard_memory_limit);
    (RunnerMode::Task, forks)
}

/// Runs a Python task: starts the runner (forked by `forks` when there are any and they can,
/// unless the task asks for a fresh process; only by the bare server with `preload` off),
/// sends the request, and waits for its result while supervising the process; `spawned` gets
/// the runner's process ID, and whether it was forked, as soon as it runs. A forked process's
/// [`GroupHold`] goes to `hold`, on every path (the caller drops it after its watchdog).
///
/// # Errors
///
/// [`LaunchError`] if the runner can't be started or supervised; a runner that dies or sends
/// nothing still gives a [`Ran`] (without a result).
#[expect(
    clippy::too_many_lines,
    reason = "an attempt's one path from its start to its result, read best whole"
)]
pub async fn run_python(
    process: &ProcessSpec,
    task: impl Into<PythonTask>,
    limits: Limits,
    mut stop: Stops,
    forks: Option<&ForkServers>,
    hold: &mut Option<GroupHold>,
    spawned: impl FnOnce(i32, bool),
) -> Result<Ran, LaunchError> {
    let output_drain = process.output_drain;
    let PythonTask {
        request,
        secrets,
        handles,
        events: _,
        api,
        reports,
        service,
        callers,
    } = task.into();
    // Its service connection counted until the attempt has ended (decision 518).
    let (service, _service_hold) = service.map(crate::service::Link::split).unzip();
    let started = Instant::now();
    // The remaining timeout includes the runner's start (B56, B160).
    let deadline = limits
        .timeout
        .map(|timeout| tokio::time::Instant::from_std(started) + timeout);
    // The task's own choice: never forked (`fresh_process`), or not from the preloaded server.
    // A hard memory cap is set by `schedr task-exec` before the runner starts: spawned too.
    let settings = &request.task.settings;
    let (mode, forks) = runner_mode(&request.task, forks);
    let preload = settings.preload;
    let stops = Some((&mut stop, deadline));
    let start = start_task_runner(
        process,
        (mode, service),
        forks,
        preload,
        hold,
        stops,
        spawned,
    );
    let start = match start.await {
        Err(LaunchError::Channel(ChannelError::Refused(why))) => {
            // An extension's events (DN19): its plugin speaks another protocol.
            if let Some(reports) = &reports {
                reports.refused(&why);
            }
            return Err(LaunchError::Channel(ChannelError::Refused(why)));
        }
        start => start?,
    };
    let (mut process, mut stream, hello_after) = match start {
        Start::Ready(process, stream, hello_after, declared) => {
            if let Some(reports) = &reports {
                reports.declared(declared);
            }
            (process, stream, hello_after)
        }
        // Cancelled or timed out before its hello: stopped as a running task is, the reason
        // given back for `supervise` to take first; no request was sent, so no result.
        Start::NotStarted(reason) => {
            let supervised = Supervised {
                termination: Termination::Unknown,
                stopped: Some(reason),
                killed: false,
            };
            return Ok(Ran::with_no_process(supervised, None, started.elapsed()));
        }
        Start::Stopped(mut process, reason) => {
            let forked = matches!(process, TaskProcess::Forked(_));
            stop.give_back(reason);
            let supervised = supervise(&mut process, limits, stop)
                .await
                .map_err(LaunchError::Supervise)?;
            let ended = process.ended();
            // A process it started in a session of its own may hold the pipes open.
            let _ = tokio::time::timeout(output_drain, process.output()).await;
            return Ok(Ran {
                supervised,
                runner_result: None,
                output: None,
                duration: started.elapsed(),
                start: None,
                forked,
                ended,
                moved_to: None,
                host_lost: None,
                struck: false,
            });
        }
    };
    let limits = Limits {
        timeout: deadline
            .map(|deadline| deadline.saturating_duration_since(tokio::time::Instant::now())),
        ..limits
    };
    let forked = matches!(process, TaskProcess::Forked(_));
    // Sent while supervised: a runner that doesn't read is stopped on time all the same (B56).
    let answers = TaskAnswers {
        secrets: secrets.as_deref(),
        handles: handles.as_deref(),
        api: api.as_ref(),
        reports: reports.as_deref(),
        callers: callers.as_deref(),
    };
    let result = task_conversation(&mut stream, request, answers);
    let ((runner_result, import), supervised) = {
        // Boxed: the attempt's future stays small.
        let mut result = Box::pin(result);
        let stop = match reports.as_deref() {
            Some(reports) => stop.noted(reports.stop_note()),
            None => stop,
        };
        let mut supervised = Box::pin(supervise(&mut process, limits, stop));
        // Once the process has ended, its result is in the socket already: a conversation still
        // waiting (on a slow secret storage) is given up after a moment, not awaited.
        tokio::select! {
            conversation = &mut result => (conversation, supervised.await),
            supervised = &mut supervised => {
                let conversation = tokio::time::timeout(output_drain, result)
                    .await
                    .unwrap_or((None, None));
                (conversation, supervised)
            }
        }
    };
    let supervised = supervised.map_err(LaunchError::Supervise)?;
    let ended = process.ended();
    // Nothing it started outlives it, nor holds its output (B274).
    let _ = process.finish(output_drain).await;
    if let Some(reports) = &reports {
        reports.flush();
        reports.notified_by(output_drain).await;
    }
    Ok(Ran {
        supervised,
        runner_result,
        output: None,
        duration: started.elapsed(),
        start: Some(StartTimes {
            runner: hello_after,
            import,
        }),
        forked,
        ended,
        moved_to: None,
        host_lost: None,
        struck: false,
    })
}

/// Runs a command process under supervision, keeping the tails of its output; `spawned` gets
/// its process ID as soon as it runs. With `ctx`, the process (and every process it starts)
/// gets a context channel (`SCHEDR_CTX_FD`, see [`crate::ctx`]), served until it ends.
///
/// # Errors
///
/// [`LaunchError`] if it can't be started or supervised.
pub async fn run_command(
    spec: &ProcessSpec,
    ctx: Option<CtxInfo>,
    limits: Limits,
    stop: Stops,
    spawned: impl FnOnce(i32),
) -> Result<Ran, LaunchError> {
    let started = Instant::now();
    let start = |source| LaunchError::Start {
        what: spec.program.display().to_string(),
        source,
    };
    // A status held past the rate is sent once it ends, as a plugin's is (agy's review of M5.2i6:
    // a command task's last one was lost).
    let reports = ctx.as_ref().and_then(|info| info.reports.clone());
    let (mut process, _serving) = match ctx {
        Some(info) => {
            let (ours, theirs) = crate::ctx::channel().map_err(start)?;
            let mut spec = spec.clone();
            spec.env
                .insert(CTX_FD_ENV.to_owned(), theirs.as_raw_fd().to_string());
            let serving = crate::ctx::serve(ours, info);
            let process = spawn_passing(&spec, vec![theirs]).await.map_err(start)?;
            (process, Some(serving))
        }
        None => (spawn(spec).await.map_err(start)?, None),
    };
    spawned(process.id());
    // The timeout counts from here, as a runner's does: a slow start is part of the attempt.
    let limits = Limits {
        timeout: limits
            .timeout
            .map(|timeout| timeout.saturating_sub(started.elapsed())),
        ..limits
    };
    let supervised = supervise(&mut process, limits, stop)
        .await
        .map_err(LaunchError::Supervise)?;
    let ended = process.ended();
    // Nothing it started (`server &`) outlives it, nor holds its output and its slot (B274).
    let output = process
        .finish(spec.output_drain)
        .await
        .map_err(LaunchError::Supervise)?;
    if let Some(reports) = &reports {
        reports.flush();
    }
    Ok(Ran {
        supervised,
        runner_result: None,
        output: Some(output),
        start: None,
        duration: started.elapsed(),
        forked: false,
        ended,
        moved_to: None,
        host_lost: None,
        struck: false,
    })
}

/// Starts runners in parse mode for one root (see [`crate::parse::parse_files`]).
#[derive(Debug, Clone)]
pub struct ProcessParseRunner {
    /// The runner process (interpreter, `-m schedr.runner parse`, environment, log file).
    pub process: ProcessSpec,
    /// How the memory watchdog watches it (each runner, like a task).
    pub memory: MemoryWatch,
    /// Where the watchdog's kills are counted.
    pub kills: Counter,
    /// The DAG interpreter's fork servers: a parse job forks from them like a task (a fresh
    /// child per job), spawned when they can't.
    pub forks: Option<ForkServers>,
}

/// A parse runner that connected and got its request.
#[derive(Debug)]
pub struct ProcessParseSession {
    process: TaskProcess,
    stream: UnixStream,
    /// The watchdog, killing the runner's group over its budget (stops when dropped).
    watching: Option<GroupWatch>,
    /// A forked runner's hold, let go after the watchdog (see [`GroupHold`]).
    hold: Option<GroupHold>,
    seen: SharedSeen,
    budget: Option<u64>,
    output_drain: Duration,
}

impl ParseSession for ProcessParseSession {
    async fn next(&mut self) -> Result<RunnerMessage, ChannelError> {
        let message = read_message(&mut self.stream).await;
        let over = self
            .seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .over;
        match (message, over, self.budget) {
            (Err(_), Some(used), Some(budget)) => {
                Err(ChannelError::OverMemory(over_budget_message(budget, used)))
            }
            (message, _, _) => message,
        }
    }

    async fn send(&mut self, message: AgentMessage) -> Result<(), ChannelError> {
        write_message(&mut self.stream, &message).await
    }

    async fn stop(self) {
        let Self {
            mut process,
            watching,
            hold,
            output_drain,
            ..
        } = self;
        let _ = process.signal(Signal::Kill);
        let _ = process.wait().await;
        let _ = tokio::time::timeout(output_drain, process.output()).await;
        // The watchdog stops first; then the hold goes, and a fork server's shim reaps it.
        drop(watching);
        drop(hold);
    }
}

impl ParseRunner for ProcessParseRunner {
    type Session = ProcessParseSession;

    async fn start(&self, request: ParseRequest) -> Result<ProcessParseSession, ChannelError> {
        let seen = SharedSeen::default();
        // Declared before the watch, so it is dropped after it on any path (locals go in
        // reverse order), a cancelled start included.
        let mut hold = None;
        let mut watching = None;
        let forks = self.forks.as_ref();
        let started = start_task_runner(
            &self.process,
            (RunnerMode::Parse, None),
            forks,
            true,
            &mut hold,
            None,
            |pgid, forked| {
                // Told through `seen`, read when the runner's connection breaks (no one listens
                // to its reason).
                watching = Some(watch_group(
                    self.memory.clone(),
                    pgid,
                    seen.clone(),
                    Stops::new().0,
                    self.kills.clone(),
                    crate::memory::NoPss::when_forked(forked),
                ));
            },
        )
        .await;
        let (process, stream) = match started {
            Ok(Start::Ready(process, stream, ..)) => (process, stream),
            // Without stops, the handshake isn't cut short.
            Ok(Start::Stopped(..) | Start::NotStarted(_)) => {
                unreachable!("a parse runner's start has no stops")
            }
            Err(error) => {
                drop(watching);
                drop(hold);
                return Err(match error {
                    LaunchError::Channel(channel) => channel,
                    other => ChannelError::Io(std::io::Error::other(other.to_string())),
                });
            }
        };
        let mut session = ProcessParseSession {
            process,
            stream,
            watching,
            hold,
            seen,
            budget: self.memory.budget,
            output_drain: self.process.output_drain,
        };
        if let Err(error) = write_message(&mut session.stream, &AgentMessage::Parse(request)).await
        {
            session.stop().await;
            return Err(error);
        }
        Ok(session)
    }
}

/// The answer to a running Python task's `ConnectionGet` (decision 174).
pub(crate) async fn connection_answer(
    secrets: Option<&AttemptSecrets>,
    name: &str,
) -> AgentMessage {
    let opened = match secrets {
        Some(secrets) => secrets.connection(name).await,
        None => Err(ConnectionError::NotFound(format!(
            "connection `{name}`: no connections are known for this task"
        ))),
    };
    match opened {
        Ok(values) => AgentMessage::Connection { values },
        Err(error) => AgentMessage::ConnectionFailed {
            kind: error.kind().to_owned(),
            message: error.to_string(),
        },
    }
}

/// The answer to a running Python task's `SecretGet`.
pub(crate) async fn secret_answer(
    secrets: Option<&AttemptSecrets>,
    secret: &SecretName,
) -> AgentMessage {
    let read = match secrets {
        Some(secrets) => secrets.read(secret).await,
        None => Err(SecretError::Denied(format!(
            "`{secret}` isn't declared in the task's `secrets=`"
        ))),
    };
    match read {
        Ok(value) => AgentMessage::Secret { value },
        Err(error) => AgentMessage::SecretFailed {
            kind: error.kind().to_owned(),
            message: error.to_string(),
        },
    }
}

#[cfg(test)]
mod notify_tests {
    use super::*;

    /// M5.2i8 (agy's review): an extension's event goes through `notify`, which checks it is
    /// declared; a runner's own call in that form is refused before it reaches the master, and
    /// another notification call is passed on.
    #[tokio::test]
    async fn a_runners_own_call_in_the_extension_event_form_is_refused() {
        let request = |path: &str, body: serde_json::Value| crate::api::ApiRequest {
            method: "POST".to_owned(),
            path: path.to_owned(),
            body: Some(body),
            idempotency_key: None,
            masked: false,
        };
        for path in [
            crate::reports::NOTIFICATIONS_PATH,
            "/api/v1/notifications/",
            "/api/v1/notifications?x=1",
        ] {
            let forged = request(path, serde_json::json!({"extension_event": "job_done"}));
            let AgentMessage::ApiAnswer { status, body, .. } =
                plugin_call(None, None, forged).await
            else {
                panic!("an answer");
            };
            assert_eq!(status, 403, "{path}: {body}");
        }
        // A task's own send goes on (here to no master: 503, not 403).
        let send = request(
            crate::reports::NOTIFICATIONS_PATH,
            serde_json::json!({"channel": "ops"}),
        );
        let AgentMessage::ApiAnswer { status, .. } = plugin_call(None, None, send).await else {
            panic!("an answer");
        };
        assert_ne!(status, 403);
    }
}
