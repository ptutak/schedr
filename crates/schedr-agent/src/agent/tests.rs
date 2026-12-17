use schedr_model::{WorkId, WorkerId};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use pretty_assertions::assert_eq;
use schedr_db::Database;
use schedr_master::core::{MasterCore, Settings};
use schedr_master::service::Hub;
use schedr_model::commands::Command;
use schedr_model::{DagId, RunState};
use serde_json::json;
use tempfile::TempDir;
use tokio::sync::watch;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Endpoint, Server};

use schedr_model::runner::DAG_FILE_MISSING;

use super::*;

mod assign;
mod code;
mod executor;
mod journaling;
mod session;
mod shutdown;
mod triggers;

/// Each copy a cleanup was given, and whether it was there when it ran.
type CopiesSeen = Vec<(PathBuf, bool)>;

/// Parses each file into a DAG named after it, with one Python task; runs tasks at once,
/// except task `wait`, which waits until it is stopped. Each attempt's "process" is one that
/// doesn't exist.
/// Whether a cleanup had a gate, and its rest's boundary.
type GateAndRest = (bool, Option<u32>);

#[derive(Clone, Default)]
struct Fake {
    parsed: Arc<Mutex<Vec<Vec<String>>>>,
    /// The directory of each parse, and each Python task's working directory.
    dirs: Arc<Mutex<Vec<PathBuf>>>,
    /// The handles of each cleanup left by an earlier agent.
    cleanups: Arc<Mutex<Vec<Vec<CleanupHandle>>>>,
    /// Whether each such cleanup could call schedr's API (B341).
    cleanup_apis: Arc<Mutex<Vec<bool>>>,
    /// Whether each such cleanup had a gate, and its rest's boundary (B169, B255).
    cleanup_specs: Arc<Mutex<Vec<GateAndRest>>>,
    /// Why each task named `wait` was stopped.
    stops: Arc<Mutex<Vec<StopReason>>>,
    /// Each Python task's `sys.path`.
    sys_paths: Arc<Mutex<Vec<Vec<String>>>>,
    /// Each cleanup's other roots' copies, and whether each was there when it ran.
    cleanup_copies: Arc<Mutex<Vec<CopiesSeen>>>,
    /// Parses don't end: each is counted in `parses_held`, and in `parses_stopped` if stopped.
    hold_parses: bool,
    parses_held: Arc<std::sync::atomic::AtomicUsize>,
    parses_stopped: Arc<std::sync::atomic::AtomicUsize>,
    /// Why extension `x`'s service isn't ready, if it isn't (decision 518).
    service_not_ready: Option<String>,
}

/// Counts a held parse stopped (its future dropped).
struct StoppedParse(Arc<std::sync::atomic::AtomicUsize>);

impl Drop for StoppedParse {
    fn drop(&mut self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Executor for Fake {
    fn service_not_ready(&self, extension: &str, _version: &str) -> Option<(String, u64)> {
        self.service_not_ready
            .clone()
            .filter(|_| extension == "x")
            .map(|why| (why, 2))
    }

    fn callers_not_ready(&self, extension: &str, _versions: &[String]) -> Option<(String, u64)> {
        self.service_not_ready(extension, "")
    }

    async fn run(
        &self,
        spec: AttemptSpec,
        plan: Plan,
        mut stop: Stops,
        spawned: Spawned,
        ended: TaskEnded,
    ) -> pb::Finished {
        if let Plan::Python { process, request } = &plan {
            self.dirs.lock().unwrap().push(process.working_dir.clone());
            self.sys_paths
                .lock()
                .unwrap()
                .push(request.sys_path.clone());
        }
        // A task named `cleaning` ends, and stays in its cleanup.
        if spec.task.id.as_str() == "cleaning" {
            spawned(NO_PROCESS, false);
            ended(pb::Finished {
                attempt_id: String::from(spec.attempt_id.clone()),
                status: pb::AttemptStatus::Success.into(),
                output_json: b"7".to_vec(),
                ..pb::Finished::default()
            });
            spawned(NO_PROCESS, false);
            std::future::pending::<()>().await;
        }
        // A trigger says what it found, from what it was told, and ends as its name says.
        if let Some((start, sink)) = &spec.trigger {
            let after = start.after.clone().unwrap_or_default();
            drop((sink.found)(crate::watchers::FoundEvent {
                key: format!("after-{after}"),
                data: json!(1),
                at: Some(jiff::Timestamp::UNIX_EPOCH),
            }));
            let (status, kind) = if spec.task.id.as_str() == "breaks" {
                (pb::AttemptStatus::Failed, "trigger_failed")
            } else {
                let reason = stop.next_reason().await;
                self.stops.lock().unwrap().push(reason);
                (pb::AttemptStatus::Cancelled, "")
            };
            (sink.poked)(Some("ValueError: not now".to_owned()));
            return pb::Finished {
                attempt_id: String::from(spec.attempt_id),
                status: status.into(),
                error_kind: kind.to_owned(),
                error_summary_json: if kind.is_empty() {
                    Vec::new()
                } else {
                    br#"{"exception": "ValueError", "message": "no", "traceback": ""}"#.to_vec()
                },
                ..pb::Finished::default()
            };
        }
        // A task named `forked` stands for one forked from a fork server.
        spawned(NO_PROCESS, spec.task.id.as_str() == "forked");
        let status = if spec.task.id.as_str() == "wait" {
            let reason = stop.next_reason().await;
            self.stops.lock().unwrap().push(reason);
            match reason {
                StopReason::Interrupted => pb::AttemptStatus::Interrupted,
                _ => pb::AttemptStatus::Cancelled,
            }
        } else {
            pb::AttemptStatus::Success
        };
        pb::Finished {
            attempt_id: String::from(spec.attempt_id),
            status: status.into(),
            output_json: b"null".to_vec(),
            ..pb::Finished::default()
        }
    }

    async fn cleanup(
        &self,
        spec: AttemptSpec,
        mut ended: pb::Finished,
        handles: Vec<CleanupHandle>,
        _spawned: Spawned,
    ) -> pb::Finished {
        tokio::task::yield_now().await; // a real cleanup starts a process
        let copies = spec
            .root_copies
            .values()
            .chain(&spec.script_dir)
            .map(|dir| (dir.clone(), dir.is_dir()))
            .collect();
        self.cleanup_copies.lock().unwrap().push(copies);
        self.cleanups.lock().unwrap().push(handles);
        self.cleanup_apis.lock().unwrap().push(spec.api.is_some());
        self.cleanup_specs
            .lock()
            .unwrap()
            .push((spec.cleanup_gate.is_some(), spec.cleanup_rest));
        ended.cleanup = Some(pb::CleanupResult {
            status: pb::CleanupStatus::Ok.into(),
            tries: 1,
            ..pb::CleanupResult::default()
        });
        ended
    }

    async fn parse(
        &self,
        root: String,
        dir: PathBuf,
        files: Vec<String>,
        _code: ParseCode,
    ) -> Result<Vec<ParsedFile>, String> {
        tokio::task::yield_now().await; // a real parse starts a runner
        if self.hold_parses {
            self.parses_held
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let _stopped = StoppedParse(Arc::clone(&self.parses_stopped));
            std::future::pending::<()>().await;
        }
        self.dirs.lock().unwrap().push(dir.clone());
        self.parsed.lock().unwrap().push(files.clone());
        Ok(files
            .iter()
            .map(|path| {
                let stem = Path::new(path)
                    .file_stem()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned();
                serde_json::from_value(json!({
                    "path": path,
                    "dags": [{
                        "produced_by": "1.0", "id": stem,
                        "location": {"root": root, "path": path},
                        "trigger": {"kind": "none"}, "initial_since": null, "max_active_runs": 1,
                        "tasks": [{
                            "id": stem, "kind": "python",
                            "settings": {
                                "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                                "queue": "default", "max_output_size": 1_048_576
                            },
                            "output_type": {"type": "none"}
                        }],
                        "edges": []
                    }],
                    "error": null
                }))
                .unwrap()
            })
            .collect())
    }
}

const NO_PROCESS: ProcessIdentity = ProcessIdentity {
    pgid: i32::MAX,
    start_time: 1,
};

struct World {
    _dir: TempDir,
    root: PathBuf,
    db: Database,
    hub: Hub,
    fake: Fake,
    stop: watch::Sender<u32>,
    agent: tokio::task::JoinHandle<()>,
    metrics: AgentMetrics,
}

/// A master over SQLite, and an agent with a fake executor connected to it in process,
/// watching root `etl` (files `sync.py` and `wait.py`).
async fn world() -> World {
    world_in(|dir| {
        let root = dir.join("etl");
        std::fs::create_dir_all(&root).unwrap();
        root
    })
    .await
}

/// As [`world`], with root `etl` where `make_root` puts it in the test's directory (it
/// returns the configured path, e.g. a symbolic link to a revision as git-sync makes).
async fn world_in(make_root: impl FnOnce(&Path) -> PathBuf) -> World {
    world_timed(make_root, &crate::attempt::WorkerTimeouts::default()).await
}

/// As [`world_in`], the agent's timings `timeouts`.
async fn world_timed(
    make_root: impl FnOnce(&Path) -> PathBuf,
    timeouts: &crate::attempt::WorkerTimeouts,
) -> World {
    let dir = TempDir::new().unwrap();
    let root = make_root(dir.path());
    std::fs::write(root.join("sync.py"), "").unwrap();
    std::fs::write(root.join("wait.py"), "").unwrap();
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let hub = Hub::new(MasterCore::new(db.clone(), Settings::default()));
    let (client_io, server_io) = tokio::io::duplex(1 << 20);
    let service = hub.service();
    tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming(tokio_stream::once(Ok::<_, std::io::Error>(server_io)))
            .await
    });
    let mut client_io = Some(client_io);
    let channel = Endpoint::try_from("http://[::]:50051")
        .unwrap()
        .connect_with_connector(tower::service_fn(move |_| {
            let io = client_io.take();
            async move {
                io.map(hyper_util::rt::TokioIo::new)
                    .ok_or_else(|| std::io::Error::other("connected once"))
            }
        }))
        .await
        .unwrap();
    let client = Arc::new(Mutex::new(Some(MasterClient::new(channel))));
    let settings = AgentSettings {
        discovered: Vec::new(),
        watcher_slots: 2,
        worker_id: WorkerId::new("w1"),
        queues: vec![],
        slots: 2,
        queue_depth: 0,
        setup: WorkerSetup {
            roots: BTreeMap::from([("etl".to_owned(), root.clone())]),
            parse_only: BTreeMap::new(),
            script_roots: BTreeMap::new(),
            interpreters: BTreeMap::default(),
            python: PathBuf::from("python3"),
            agent_env: BTreeMap::new(),
            pass_env: vec![],
            log_dir: dir.path().join("logs"),
            connection_dir: dir.path().join("connections"),
            memory: crate::memory::MemoryWatch::default(),
            timeouts: *timeouts,
            fork_server: None,
            extensions: crate::extensions::Plugins::new(),
            live_logs: crate::logs::LiveLogs::default(),
        },
        poll_interval: Duration::from_millis(20),
        settle_time: Duration::ZERO,
        journal_dir: dir.path().join("journal"),
        code_dir: dir.path().join("code"),
        drain: DrainPeriods {
            grace: Duration::from_secs(30),
            ..DrainPeriods::default()
        },
        log_endpoint: String::new(),
        node: NodeIdentity::default(),
        secrets: Arc::new(crate::secrets::SecretStores::none()),
    };
    let fake = Fake::default();
    let metrics = AgentMetrics::default();
    let mut agent =
        Agent::new(settings, fake.clone(), "i1".to_owned()).with_metrics(metrics.clone());
    let (stop, stopped) = watch::channel(0);
    let agent = tokio::spawn(async move {
        let connect = move |_limit: Option<Duration>| {
            let client = client.lock().unwrap().take();
            async move { client.ok_or_else(|| "connected once".to_owned()) }
        };
        agent.run(connect, stopped).await;
    });
    World {
        _dir: dir,
        root,
        db,
        hub,
        fake,
        stop,
        agent,
        metrics,
    }
}

impl Drop for World {
    fn drop(&mut self) {
        // The code copies are read-only: made removable, for the temporary directory.
        let Some(dir) = self.root.parent() else {
            return;
        };
        let Ok(stores) = std::fs::read_dir(dir.join("code")) else {
            return;
        };
        for store in stores.flatten() {
            for copy in std::fs::read_dir(store.path())
                .into_iter()
                .flatten()
                .flatten()
            {
                let _ = crate::scan::remove_capture(&copy.path());
            }
        }
    }
}

/// Ticks the master until `check` holds (or fails after 10 s).
async fn eventually<F, Fut>(world: &World, what: &str, check: F)
where
    F: Fn() -> Fut,
    Fut: Future<Output = bool>,
{
    for _ in 0..500 {
        world.hub.tick().await.unwrap();
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for {what}");
}

async fn dag_ids(db: &Database) -> Vec<String> {
    let mut ids: Vec<String> = db
        .stored_dags()
        .await
        .unwrap()
        .iter()
        .filter(|d| !d.removed)
        .map(|d| d.dag_id.to_string())
        .collect();
    ids.sort();
    ids
}

async fn trigger(db: &Database, dag: &str) -> String {
    let command = Command::TriggerRun {
        event: None,
        params: None,
        dag_id: DagId::new(dag).unwrap(),
        planned_for: None,
    };
    db.insert_command(&command, "anna", jiff::Timestamp::now())
        .await
        .unwrap()
}

async fn run_state(db: &Database, dag: &str) -> Option<RunState> {
    let runs = db
        .dag_runs(&DagId::new(dag).unwrap(), None, 1)
        .await
        .unwrap();
    runs.first().map(|r| r.state)
}

/// Asks the agent to stop and waits until it has drained, the master's rounds going on: they
/// acknowledge the results it waits on (M5.2cB).
async fn shut_down(mut world: World) {
    let _ = world.stop.send(1);
    let mut agent = std::mem::replace(&mut world.agent, tokio::spawn(async {}));
    let drained = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            tokio::select! {
                done = &mut agent => break done,
                () = tokio::time::sleep(Duration::from_millis(20)) => {
                    world.hub.tick().await.unwrap();
                }
            }
        }
    });
    drained.await.expect("the agent drains").unwrap();
}

/// A master that answers `Register` with prepared messages and records what the agent sends.
#[derive(Clone, Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "a test double's independent switches, each defaulting off"
)]
struct Scripted {
    script: Vec<pb::MasterMessage>,
    received: Arc<Mutex<Vec<pb::WorkerMessage>>>,
    /// Also assign a parse of each root `Register` reports, at the hash it reports.
    parse_registered: bool,
    /// Each of those parses assigned twice, as to a worker connecting again (B235).
    parse_twice: bool,
    /// How long an upload takes to answer.
    upload_delay: Duration,
    /// The heartbeats that arrived while each upload waited.
    during_uploads: Arc<Mutex<Vec<usize>>>,
    /// Each parse result uploaded, put back together.
    uploads: Arc<Mutex<Vec<pb::ParseResult>>>,
    /// `FetchInputs` never answers.
    inputs_stuck: bool,
    /// How long `FetchInputs` takes to send its chunk.
    inputs_after: Duration,
    /// How long the stream takes to open.
    answer_after: Duration,
    /// Messages sent after the script, this long after it (held on their way, B163).
    late: Option<(Duration, Vec<pb::MasterMessage>)>,
    /// A second batch, this long after the script.
    later: Option<(Duration, Vec<pb::MasterMessage>)>,
    /// Messages sent once the worker reports this attempt started, not on a timer (B338: a
    /// cancel timed to land on a running task found it still starting under a loaded suite).
    on_started: Option<(String, Vec<pb::MasterMessage>)>,
    /// Each heartbeat answered with a `HeartbeatAck`, as the master does, once this long has
    /// passed since the stream opened (before it, none: a paused master).
    ack_heartbeats: Option<Duration>,
    /// The lease epoch on its stamps (decision 444).
    epoch: i64,
    /// How far its wall clock runs ahead of the worker's, in milliseconds (decision 449).
    wall_ahead_ms: i64,
    /// Its messages numbered 1, 2, ... as the master's are (else all 0; B240).
    numbered: bool,
    /// The slow-equals its `HeartbeatAck`s carry, in ms (decision 509).
    slow_equals_ms: u64,
}

#[tonic::async_trait]
impl pb::master_server::Master for Scripted {
    type ControlStream = ReceiverStream<Result<pb::MasterMessage, tonic::Status>>;
    type FetchInputsStream = ReceiverStream<Result<pb::InputChunk, tonic::Status>>;

    async fn control(
        &self,
        request: tonic::Request<tonic::Streaming<pb::WorkerMessage>>,
    ) -> Result<tonic::Response<Self::ControlStream>, tonic::Status> {
        let mut inbound = request.into_inner();
        tokio::time::sleep(self.answer_after).await;
        let (sender, stream) = mpsc::channel(64);
        // Master time: milliseconds since the stream opened, on one timeline; each message
        // names the latest heartbeat heard (B225), as the master's do.
        let opened = Instant::now();
        let heard = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let numbered = self.numbered;
        let next = Arc::new(std::sync::atomic::AtomicU64::new(1));
        let epoch = self.epoch;
        let wall_ahead_ms = self.wall_ahead_ms;
        let stamp = {
            let heard = Arc::clone(&heard);
            move |mut message: pb::MasterMessage| {
                message.clock = Some(pb::MasterClock {
                    timeline: 7,
                    master_ms: i64::try_from(opened.elapsed().as_millis()).unwrap(),
                    heard_sequence: heard.load(std::sync::atomic::Ordering::SeqCst),
                    wall_ms: i64::try_from(
                        std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap()
                            .as_millis(),
                    )
                    .unwrap()
                        + wall_ahead_ms,
                    lease_epoch: epoch,
                    sequence: if numbered {
                        next.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                    } else {
                        0
                    },
                });
                message
            }
        };
        for message in self.script.clone() {
            sender.send(Ok(stamp(message))).await.unwrap();
        }
        if self.parse_registered {
            let first = inbound.message().await?.expect("a register first");
            if let Some(worker_message::Message::Register(register)) = &first.message {
                for root in &register.roots {
                    for _ in 0..if self.parse_twice { 2 } else { 1 } {
                        let job = master_message::Message::AssignParse(pb::AssignParse {
                            parse_job_id: format!("job-{}", root.root),
                            root: Some(root.clone()),
                        });
                        sender.send(Ok(stamp(to_worker(job)))).await.unwrap();
                    }
                }
            }
            self.received.lock().unwrap().push(first);
        }
        let received = Arc::clone(&self.received);
        for (after, late) in [self.late.clone(), self.later.clone()]
            .into_iter()
            .flatten()
        {
            let sender = sender.clone();
            let stamp = stamp.clone();
            tokio::spawn(async move {
                tokio::time::sleep(after).await;
                for message in late {
                    let _ = sender.send(Ok(stamp(message))).await;
                }
            });
        }
        let ack_heartbeats = self.ack_heartbeats;
        let slow_equals_ms = self.slow_equals_ms;
        let mut on_started = self.on_started.clone();
        tokio::spawn(async move {
            while let Ok(Some(message)) = inbound.message().await {
                if let (Some(worker_message::Message::Started(started)), Some((attempt, _))) =
                    (&message.message, &on_started)
                    && started.attempt_id == *attempt
                    && let Some((_, messages)) = on_started.take()
                {
                    for reply in messages {
                        let _ = sender.send(Ok(stamp(reply))).await;
                    }
                }
                let beat = match &message.message {
                    Some(worker_message::Message::Heartbeat(_)) => {
                        message.clock.as_ref().map(|clock| clock.sequence)
                    }
                    _ => None,
                };
                received.lock().unwrap().push(message);
                let acking = ack_heartbeats.is_some_and(|after| opened.elapsed() >= after);
                if let Some(sequence) = beat.filter(|_| acking) {
                    heard.fetch_max(sequence, std::sync::atomic::Ordering::SeqCst);
                    let ack =
                        master_message::Message::HeartbeatAck(pb::HeartbeatAck { slow_equals_ms });
                    let _ = sender.send(Ok(stamp(to_worker(ack)))).await;
                }
            }
        });
        Ok(tonic::Response::new(ReceiverStream::new(stream)))
    }

    async fn upload_parse_result(
        &self,
        request: tonic::Request<tonic::Streaming<pb::ParseResultPart>>,
    ) -> Result<tonic::Response<pb::ParseResultAck>, tonic::Status> {
        let mut parts = request.into_inner();
        let mut upload = schedr_proto::convert::ParseUpload::default();
        while let Some(part) = parts.message().await? {
            upload.add(part).unwrap();
        }
        self.uploads.lock().unwrap().push(upload.finish().unwrap());
        if !self.upload_delay.is_zero() {
            let before = heartbeats(&self.received.lock().unwrap());
            tokio::time::sleep(self.upload_delay).await;
            let after = heartbeats(&self.received.lock().unwrap());
            self.during_uploads.lock().unwrap().push(after - before);
        }
        Ok(tonic::Response::new(pb::ParseResultAck {}))
    }

    async fn fetch_inputs(
        &self,
        _request: tonic::Request<pb::FetchInputsRequest>,
    ) -> Result<tonic::Response<Self::FetchInputsStream>, tonic::Status> {
        if self.inputs_stuck {
            std::future::pending::<()>().await;
        }
        let (sender, receiver) = mpsc::channel(1);
        tokio::time::sleep(self.inputs_after).await;
        sender
            .send(Ok(pb::InputChunk {
                data: br#"{"extract": 3}"#.to_vec(),
            }))
            .await
            .unwrap();
        Ok(tonic::Response::new(ReceiverStream::new(receiver)))
    }
}

fn to_worker(message: master_message::Message) -> pb::MasterMessage {
    pb::MasterMessage {
        message: Some(message),
        clock: None,
    }
}

fn assign(
    attempt: &str,
    task: &serde_json::Value,
    path: &str,
    external: bool,
) -> pb::MasterMessage {
    to_worker(master_message::Message::AssignTask(pb::AssignTask {
        attempt_id: attempt.to_owned(),
        task_id: "t".to_owned(),
        map_index: -1,
        try_number: 1,
        run: Some(pb::RunInfo {
            event_json: Vec::new(),
            params_json: Vec::new(),
            run_id: "r1".to_owned(),
            kind: "manual".to_owned(),
            planned_for: Some(prost_types::Timestamp::default()),
            since: Some(prost_types::Timestamp::default()),
            dag_id: "sync".to_owned(),
        }),
        task_json: serde_json::to_vec(task).unwrap(),
        dag_file: Some(pb::DagFileRef {
            root: "etl".to_owned(),
            path: path.to_owned(),
        }),
        inputs_external: external,
        ..pb::AssignTask::default()
    }))
}

fn task_json(kind: &serde_json::Value) -> serde_json::Value {
    let mut task = json!({
        "id": "t",
        "settings": {
            "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
            "queue": "default", "max_output_size": 1024
        },
        "output_type": {"type": "any"}
    });
    for (key, value) in kind.as_object().unwrap() {
        task[key] = value.clone();
    }
    task
}

/// A task with a cleanup of `timeout_ms`.
fn task_with_cleanup(timeout_ms: u64) -> serde_json::Value {
    let mut task = task_json(&json!({"kind": "python"}));
    task["cleanup"] = json!({
        "run": "python", "retries": 0, "retry_delay_ms": 0, "timeout_ms": timeout_ms,
    });
    task
}

/// What the journal keeps of an attempt of [`task_with_cleanup`].
fn kept(attempt_id: &str) -> KeptAttempt {
    let task = task_with_cleanup(1000);
    let message = assign(attempt_id, &task, "sync.py", false);
    let Some(master_message::Message::AssignTask(assign)) = message.message else {
        panic!("expected an assignment")
    };
    KeptAttempt {
        assign,
        code_dir: None,
        code_hash: None,
        root_copies: BTreeMap::new(),
        script_dir: None,
    }
}

fn one_handle() -> CleanupHandle {
    CleanupHandle {
        handle_type: "Job".to_owned(),
        value: json!({"id": "j-1"}),
    }
}

/// The journal an agent starts with.
enum Start {
    /// These records (none: a new worker).
    With(Vec<(&'static str, JournalRecord)>),
    /// These records, each of an attempt of a task with a cleanup, and its one handle.
    Kept(Vec<(&'static str, JournalRecord)>),
    /// As `Kept`, the task's cleanup with `cleanup_anywhere`.
    KeptAnywhere(Vec<(&'static str, JournalRecord)>),
    /// A moved cleanup left by the previous agent: its handles in its assignment alone.
    Moved(&'static str),
    /// A journal that can't be written.
    Unwritable,
}

/// Runs an agent with `slots` and journal `start` against a master playing `script`; returns
/// what the agent sent once `done` holds for it, and the attempts left in its journal.
async fn against_script(
    slots: u32,
    start: Start,
    script: Vec<pb::MasterMessage>,
    done: impl Fn(&[pb::WorkerMessage]) -> bool,
) -> (Vec<pb::WorkerMessage>, Vec<String>) {
    against_script_with(slots, start, script, done, |_| {}).await
}

/// [`against_script`], with `tweak` applied to the agent first.
async fn against_script_with(
    slots: u32,
    start: Start,
    script: Vec<pb::MasterMessage>,
    done: impl Fn(&[pb::WorkerMessage]) -> bool,
    tweak: impl FnOnce(&mut Agent<Fake>),
) -> (Vec<pb::WorkerMessage>, Vec<String>) {
    let master = Scripted {
        script,
        ..Scripted::default()
    };
    against_master(slots, start, master, done, tweak).await
}

/// Leaves in the journal what the agent starts with.
fn seed(journal: &Journal, start: Start) {
    match start {
        Start::With(records) => {
            for (attempt_id, record) in records {
                journal.write(&WorkId::new(attempt_id), &record).unwrap();
            }
        }
        Start::Kept(records) => {
            for (attempt_id, record) in records {
                journal.write(&WorkId::new(attempt_id), &record).unwrap();
                journal
                    .keep(&WorkId::new(attempt_id), &kept(attempt_id))
                    .unwrap();
                journal
                    .add_handle(&WorkId::new(attempt_id), &one_handle())
                    .unwrap();
            }
        }
        Start::KeptAnywhere(records) => {
            for (attempt_id, record) in records {
                let mut anywhere = kept(attempt_id);
                let mut task: serde_json::Value =
                    serde_json::from_slice(&anywhere.assign.task_json).unwrap();
                task["cleanup"]["anywhere"] = json!(true);
                anywhere.assign.task_json = serde_json::to_vec(&task).unwrap();
                journal.write(&WorkId::new(attempt_id), &record).unwrap();
                journal.keep(&WorkId::new(attempt_id), &anywhere).unwrap();
                journal
                    .add_handle(&WorkId::new(attempt_id), &one_handle())
                    .unwrap();
            }
        }
        Start::Moved(attempt_id) => {
            let mut left = kept(attempt_id);
            left.assign.cleanup_only = Some(pb::CleanupOnly {
                handle_json: vec![serde_json::to_vec(&one_handle()).unwrap()],
            });
            journal
                .write(&WorkId::new(attempt_id), &JournalRecord::Running(None))
                .unwrap();
            journal.keep(&WorkId::new(attempt_id), &left).unwrap();
        }
        Start::Unwritable => std::fs::write(journal.dir(), "a file").unwrap(),
    }
}

/// [`against_script_with`], against a prepared master.
/// A channel to `master`, served in this process, for one connection.
async fn scripted_channel(master: Scripted) -> Channel {
    let (client_io, server_io) = tokio::io::duplex(1 << 20);
    tokio::spawn(async move {
        Server::builder()
            .add_service(pb::master_server::MasterServer::new(master))
            .serve_with_incoming(tokio_stream::once(Ok::<_, std::io::Error>(server_io)))
            .await
    });
    let mut client_io = Some(client_io);
    Endpoint::try_from("http://[::]:50051")
        .unwrap()
        .connect_with_connector(tower::service_fn(move |_| {
            let io = client_io.take();
            async move {
                io.map(hyper_util::rt::TokioIo::new)
                    .ok_or_else(|| std::io::Error::other("connected once"))
            }
        }))
        .await
        .unwrap()
}

async fn against_master(
    slots: u32,
    start: Start,
    master: Scripted,
    done: impl Fn(&[pb::WorkerMessage]) -> bool,
    tweak: impl FnOnce(&mut Agent<Fake>),
) -> (Vec<pb::WorkerMessage>, Vec<String>) {
    let dir = TempDir::new().unwrap();
    let journal = Journal::new(dir.path().join("journal"));
    seed(&journal, start);
    let root = dir.path().join("etl");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("sync.py"), "").unwrap();
    let received = Arc::clone(&master.received);
    let channel = scripted_channel(master).await;
    let settings = AgentSettings {
        discovered: Vec::new(),
        watcher_slots: 2,
        worker_id: WorkerId::new("w1"),
        queues: vec![],
        slots,
        queue_depth: 0,
        setup: WorkerSetup {
            roots: BTreeMap::from([("etl".to_owned(), root)]),
            parse_only: BTreeMap::new(),
            script_roots: BTreeMap::new(),
            interpreters: BTreeMap::default(),
            python: PathBuf::from("python3"),
            agent_env: BTreeMap::new(),
            pass_env: vec![],
            log_dir: dir.path().join("logs"),
            connection_dir: dir.path().join("connections"),
            memory: crate::memory::MemoryWatch::default(),
            timeouts: crate::attempt::WorkerTimeouts::default(),
            fork_server: None,
            extensions: crate::extensions::Plugins::new(),
            live_logs: crate::logs::LiveLogs::default(),
        },
        poll_interval: Duration::from_millis(20),
        settle_time: Duration::ZERO,
        journal_dir: journal.dir().to_path_buf(),
        code_dir: journal.dir().parent().unwrap().join("code"),
        drain: DrainPeriods {
            grace: Duration::from_secs(30),
            ..DrainPeriods::default()
        },
        log_endpoint: "http://w1:8081".to_owned(),
        node: NodeIdentity {
            process_id: "p-1".to_owned(),
            config_json: r#"{"worker":{"slots":2}}"#.to_owned(),
        },
        secrets: Arc::new(crate::secrets::SecretStores::none()),
    };
    let mut agent = Agent::new(settings, Fake::default(), "i1".to_owned());
    assert_eq!(agent.running(), Vec::<String>::new());
    tweak(&mut agent);
    // The agent's whole loop on this one connection: a session left for want of answers
    // (decision 526) goes on offline, where the lease's cutoff still comes.
    let session = tokio::spawn(async move {
        let connect = connect_once(channel);
        // A test's own shutdown requests, if it set them up.
        let (requests, own) = watch::channel(0);
        let shutdown = agent.shutdown.take().unwrap_or(own);
        agent.run(connect, shutdown).await;
        drop(requests);
    });
    for _ in 0..1000 {
        let seen = received.lock().unwrap().clone();
        if done(&seen) {
            session.abort();
            let _ = session.await;
            let left = journal.records().map_or_else(
                |_| Vec::new(),
                |records| {
                    records
                        .into_iter()
                        .map(|(id, _)| id.into_string())
                        .collect()
                },
            );
            return (seen, left);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "the agent didn't send what was expected: {:?}",
        received.lock().unwrap()
    );
}

/// An agent's `connect` that gives `channel` once, then fails.
fn connect_once(
    channel: Channel,
) -> impl Fn(Option<Duration>) -> std::future::Ready<Result<MasterClient<Channel>, String>> {
    let once = std::sync::Mutex::new(Some(channel));
    move |_limit| {
        let channel = once.lock().unwrap().take();
        std::future::ready(
            channel
                .map(MasterClient::new)
                .ok_or_else(|| "connected once".to_owned()),
        )
    }
}

/// What the agent sent, by kind; heartbeats, warnings and results sent again (B41: until
/// acknowledged, which these scripted masters seldom do) left out.
fn kinds(messages: &[pb::WorkerMessage]) -> Vec<&'static str> {
    let mut results = BTreeSet::new();
    messages
        .iter()
        .filter_map(|m| match m.message.as_ref()? {
            worker_message::Message::Register(_) => Some("register"),
            worker_message::Message::Heartbeat(_) | worker_message::Message::Warnings(_) => None,
            worker_message::Message::TriggerEvent(_) => Some("trigger event"),
            worker_message::Message::TriggerStopped(_) => Some("trigger stopped"),
            worker_message::Message::TriggerPoked(_) => Some("trigger poked"),
            worker_message::Message::CodeVersionChanged(_) => Some("code"),
            worker_message::Message::Started(_) => Some("started"),
            worker_message::Message::TaskEnded(_) => Some("task ended"),
            worker_message::Message::HandlesAdded(_) => Some("handles"),
            worker_message::Message::ApiCall(_) => Some("api call"),
            worker_message::Message::CleanupStart(_) => Some("cleanup start"),
            worker_message::Message::AttemptReported(_) => Some("reported"),
            worker_message::Message::Rejected(r) => {
                Some(match pb::RejectReason::try_from(r.reason) {
                    Ok(pb::RejectReason::NoFreeSlot) => "rejected: no slot",
                    Ok(pb::RejectReason::InvalidSpecification) => "rejected: invalid",
                    Ok(pb::RejectReason::DagFileMissing) => "rejected: missing",
                    Ok(pb::RejectReason::DiskNotWritable) => "rejected: disk",
                    Ok(pb::RejectReason::CodeMismatch) => "rejected: code",
                    Ok(pb::RejectReason::Withdrawn) => "rejected: withdrawn",
                    Ok(pb::RejectReason::Draining) => "rejected: draining",
                    _ => "rejected",
                })
            }
            worker_message::Message::Finished(f) if !results.insert(&f.attempt_id) => None,
            worker_message::Message::Finished(f) => {
                Some(match pb::AttemptStatus::try_from(f.status) {
                    Ok(pb::AttemptStatus::Success) => "finished: success",
                    Ok(pb::AttemptStatus::Interrupted) => "finished: interrupted",
                    _ => "finished: failed",
                })
            }
            worker_message::Message::Draining(_) => Some("draining"),
            worker_message::Message::Deregister(_) => Some("leaving"),
            worker_message::Message::ConnectionJobDone(_) => Some("connections"),
        })
        .collect()
}

/// Asks for a shutdown, once, when `now`: on what the master got, not a time guessed (B353: a
/// `Started` waits for the journal's write, which under load outlasted the 300 ms given it).
fn shut_down_when(now: bool, requests: &watch::Sender<u32>) {
    requests.send_if_modified(|asked| now && std::mem::replace(asked, 1) == 0);
}

/// The one `Rejected` among `seen`.
fn rejection(seen: &[pb::WorkerMessage]) -> &pb::Rejected {
    seen.iter()
        .find_map(|m| match m.message.as_ref()? {
            worker_message::Message::Rejected(rejected) => Some(rejected),
            _ => None,
        })
        .expect("expected Rejected")
}

/// Decision 463: a heartbeat says what the worker uses (a test's process: /proc is there); this
/// executor has neither fork servers nor tasks measured. Its CPU time may be 0: a process a few
/// milliseconds old may not have used a clock tick yet (CI, 2026-11-14).
fn assert_a_heartbeat_says_what_the_worker_uses(seen: &[pb::WorkerMessage]) {
    let usage = seen
        .iter()
        .find_map(|m| match &m.message {
            Some(worker_message::Message::Heartbeat(beat)) => beat.usage.clone(),
            _ => None,
        })
        .expect("a heartbeat with its usage");
    let process = usage.process.expect("the agent's process");
    assert!(
        process.resident_bytes > 0 && process.cpu_seconds.is_finite() && process.cpu_seconds >= 0.0,
        "{process:?}"
    );
    assert_eq!(
        (usage.fork_servers_bytes, usage.tasks_bytes),
        (0, 0),
        "this executor has neither"
    );
}

fn heartbeats(messages: &[pb::WorkerMessage]) -> usize {
    messages
        .iter()
        .filter(|m| matches!(m.message, Some(worker_message::Message::Heartbeat(_))))
        .count()
}

fn success(attempt_id: &str) -> JournalRecord {
    JournalRecord::Finished(pb::Finished {
        attempt_id: attempt_id.to_owned(),
        status: pb::AttemptStatus::Success.into(),
        ..pb::Finished::default()
    })
}

/// Assignments of a Python task `wait` (it runs until stopped), one per ID.
fn waits(ids: &[&str]) -> Vec<pb::MasterMessage> {
    let mut task = task_json(&json!({"kind": "python"}));
    task["id"] = json!("wait");
    ids.iter()
        .map(|id| assign(id, &task, "sync.py", false))
        .collect()
}

/// How many times the journal kept a group of start records.
fn start_groups(metrics: &AgentMetrics) -> u64 {
    let mut registry = prometheus_client::registry::Registry::with_prefix("schedr");
    metrics.register(&mut registry);
    let mut out = String::new();
    prometheus_client::encoding::text::encode(&mut out, &registry).unwrap();
    out.lines()
        .find_map(|line| {
            line.strip_prefix("schedr_worker_journal_write_seconds_count{record=\"start\"} ")
        })
        .map_or(0, |count| count.trim().parse().unwrap())
}

/// Each of the `count` results sent names the code it ran with (one per attempt: a result
/// is sent again until acknowledged).
fn assert_results_name_their_code(seen: &[pb::WorkerMessage], count: usize) {
    let code_hashes: Vec<&str> = seen
        .iter()
        .filter_map(|m| match m.message.as_ref()? {
            worker_message::Message::Finished(f) => Some((&f.attempt_id, f.code_hash.as_str())),
            _ => None,
        })
        .collect::<BTreeMap<_, _>>()
        .into_values()
        .collect();
    assert_eq!(code_hashes.len(), count);
    assert!(
        code_hashes.iter().all(|h| h.starts_with("sha256:")),
        "{code_hashes:?}"
    );
}

/// The master's `Registered`, heartbeats every 20 ms.
fn registered() -> pb::MasterMessage {
    to_worker(master_message::Message::Registered(pb::Registered {
        drained: false,
        script_uses: Vec::new(),
        max_message_size: 0,
        timing: Some(pb::Timing {
            heartbeat_interval_ms: 20,
            lease_timeout_ms: 60_000,
            cancel_grace_ms: 1000,
        }),
        decisions: vec![],
    }))
}

/// Root `etl` as git-sync lays it out: a symbolic link to the revision `rev-a`.
fn git_sync_root(dir: &Path) -> PathBuf {
    let revision = dir.join("rev-a");
    std::fs::create_dir_all(&revision).unwrap();
    let root = dir.join("etl");
    std::os::unix::fs::symlink(&revision, &root).unwrap();
    root
}

/// Never answers in time: a storage that is down without saying so.
#[derive(Debug)]
struct Hanging;

impl crate::secrets::SecretStorage for Hanging {
    fn read<'a>(&'a self, _path: &'a str) -> crate::secrets::ReadFuture<'a> {
        Box::pin(async {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            Err(crate::secrets::SecretError::Unavailable("too late".into()))
        })
    }
}

/// Answers slowly, but successfully: its read must count against the process's time.
#[derive(Debug)]
struct Delayed;

impl crate::secrets::SecretStorage for Delayed {
    fn read<'a>(&'a self, _path: &'a str) -> crate::secrets::ReadFuture<'a> {
        Box::pin(async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            Ok(BTreeMap::from([(
                "password".to_owned(),
                "hunter22".to_owned(),
            )]))
        })
    }
}

fn command_needing_secret(
    storage: Arc<dyn crate::secrets::SecretStorage>,
    timeout_ms: &serde_json::Value,
    command: &[&str],
) -> (ProcessExecutor, AttemptSpec, Plan, TempDir) {
    use crate::secrets::{SecretStores, Storage};
    let dir = TempDir::new().unwrap();
    std::fs::create_dir_all(dir.path().join("etl")).unwrap();
    std::fs::write(dir.path().join("etl/sync.py"), "").unwrap();
    let setup = WorkerSetup {
        roots: std::collections::BTreeMap::from([("etl".to_owned(), dir.path().join("etl"))]),
        parse_only: std::collections::BTreeMap::new(),
        script_roots: std::collections::BTreeMap::new(),
        interpreters: BTreeMap::default(),
        python: std::path::PathBuf::from("/usr/bin/python3"),
        agent_env: std::collections::BTreeMap::from([("PATH".to_owned(), "/usr/bin".to_owned())]),
        pass_env: vec![],
        log_dir: dir.path().join("logs"),
        connection_dir: dir.path().join("connections"),
        memory: crate::memory::MemoryWatch::default(),
        timeouts: crate::attempt::WorkerTimeouts::default(),
        fork_server: None,
        extensions: crate::extensions::Plugins::new(),
        live_logs: crate::logs::LiveLogs::default(),
    };
    let stores = SecretStores::new(
        std::collections::BTreeMap::from([("main".to_owned(), Storage::new(storage))]),
        Some("main".to_owned()),
        5,
    )
    .unwrap();
    let executor = ProcessExecutor {
        services: crate::service::Services::default(),
        setup: setup.clone(),
        parse: crate::parse::ParseLimits::one_at_a_time(std::time::Duration::from_secs(5)),
        metrics: AgentMetrics::default(),
        drain_terminate_period: std::time::Duration::from_secs(1),
        forks: None,
        watchers: crate::watchers::WatcherHosts::default(),
        secrets: Arc::new(stores),
        running_memory: crate::memory::RunningMemory::default(),
    };
    let task = json!({
        "id": "load",
        "kind": "command",
        "command": {"argv": command.iter().map(|arg| json!([{"text": arg}])).collect::<Vec<_>>()},
        "connections": ["db"],
        "connection_env": {"DB": "db"},
        "env": {"PW": [{"ref": {"kind": "secret", "path": "etl/db", "key": "password"}}]},
        "settings": {"retries": 0, "retry_delay_ms": 0, "timeout_ms": timeout_ms,
                     "queue": "default", "max_output_size": 1024, "preload": true,
                     "fresh_process": false},
        "output_type": {"type": "process_result"},
    });
    let connections = json!({"connections": {"db": {"name": "db", "type": "sql", "params": {
        "url": {"literal": "postgresql://etl@db.example.com/etl"},
        "password": {"template": [{"ref": {"kind": "secret", "path": "etl/db", "key": "password"}}]},
    }}}});
    let assign = pb::AssignTask {
        attempt_id: "a1".to_owned(),
        task_id: "load".to_owned(),
        map_index: -1,
        try_number: 1,
        run: Some(pb::RunInfo {
            event_json: Vec::new(),
            params_json: Vec::new(),
            run_id: "r1".to_owned(),
            kind: "manual".to_owned(),
            planned_for: Some(prost_types::Timestamp {
                seconds: 1_792_036_800,
                nanos: 0,
            }),
            since: Some(prost_types::Timestamp {
                seconds: 1_791_950_400,
                nanos: 0,
            }),
            dag_id: "sync".to_owned(),
        }),
        task_json: serde_json::to_vec(&task).unwrap(),
        dag_file: Some(pb::DagFileRef {
            root: "etl".to_owned(),
            path: "sync.py".to_owned(),
        }),
        expected_code_hash: String::new(),
        inputs_json: b"{}".to_vec(),
        inputs_external: false,
        cancel_grace_ms: 1_000,
        memory_budget_bytes: 0,
        setrlimit: false,
        upstream_outcomes: std::collections::HashMap::new(),
        connections_json: serde_json::to_vec(&connections).unwrap(),
        cleanup_only: None,
        resource_cleanup: false,
        first_started: None,
        parcels_json: Vec::new(),
    };
    let mut spec = AttemptSpec::from_assign(&assign, None).unwrap();
    spec.stand_in_secrets();
    let plan = crate::attempt::plan(&spec, &setup).unwrap();
    (executor, spec, plan, dir)
}

/// Returns without yielding after the deadline, so fetching wins the select even though
/// its budget is spent. The executor must check the time again before starting a process.
#[derive(Debug)]
struct CompletesLate;

impl crate::secrets::SecretStorage for CompletesLate {
    fn read<'a>(&'a self, _path: &'a str) -> crate::secrets::ReadFuture<'a> {
        Box::pin(async {
            std::thread::sleep(Duration::from_millis(20));
            Ok(BTreeMap::from([(
                "password".to_owned(),
                "hunter22".to_owned(),
            )]))
        })
    }
}

/// Answers at once, leaving the runtime's only blocking thread busy: starting the process,
/// which opens its log there, then waits past the attempt's timeout.
#[derive(Debug)]
struct BusiesBlockingThread;

impl crate::secrets::SecretStorage for BusiesBlockingThread {
    fn read<'a>(&'a self, _path: &'a str) -> crate::secrets::ReadFuture<'a> {
        Box::pin(async {
            drop(tokio::task::spawn_blocking(|| {
                std::thread::sleep(Duration::from_millis(1200));
            }));
            Ok(BTreeMap::from([(
                "password".to_owned(),
                "hunter22".to_owned(),
            )]))
        })
    }
}

/// A command given the connection `db` (`url`, `password`) as `DB`, with `env`, run by a
/// real executor: what it finished with, and what it wrote in `out`.
async fn command_with_connection(
    script: &str,
    env: serde_json::Value,
) -> (pb::Finished, String, TempDir) {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir_all(dir.path().join("etl")).unwrap();
    std::fs::write(dir.path().join("etl/sync.py"), "").unwrap();
    let setup = WorkerSetup {
        roots: BTreeMap::from([("etl".to_owned(), dir.path().join("etl"))]),
        parse_only: BTreeMap::new(),
        script_roots: BTreeMap::new(),
        interpreters: BTreeMap::default(),
        python: PathBuf::from("/usr/bin/python3"),
        agent_env: BTreeMap::from([("PATH".to_owned(), "/usr/bin:/bin".to_owned())]),
        pass_env: vec![],
        log_dir: dir.path().join("logs"),
        connection_dir: dir.path().join("connections"),
        memory: crate::memory::MemoryWatch::default(),
        timeouts: crate::attempt::WorkerTimeouts::default(),
        fork_server: None,
        extensions: crate::extensions::Plugins::new(),
        live_logs: crate::logs::LiveLogs::default(),
    };
    let executor = ProcessExecutor {
        services: crate::service::Services::default(),
        setup: setup.clone(),
        parse: crate::parse::ParseLimits::one_at_a_time(Duration::from_secs(5)),
        metrics: AgentMetrics::default(),
        drain_terminate_period: Duration::from_secs(1),
        forks: None,
        watchers: crate::watchers::WatcherHosts::default(),
        secrets: Arc::new(crate::secrets::SecretStores::none()),
        running_memory: crate::memory::RunningMemory::default(),
    };
    let task = json!({
        "id": "load",
        "kind": "command",
        "command": {"argv": [[{"text": "sh"}], [{"text": "-c"}], [{"text": script}]]},
        "env": env,
        "connection_env": {"DB": "db"},
        "connections": ["db"],
        "settings": {"retries": 0, "retry_delay_ms": 0, "timeout_ms": 20_000,
                     "queue": "default", "max_output_size": 1024, "preload": true,
                     "fresh_process": false},
        "output_type": {"type": "process_result"},
    });
    let connections = json!({"connections": {"db": {"name": "db", "type": "sql", "params": {
        "url": {"literal": "postgresql://etl@db.example.com/etl"},
        "password": {"literal": "p:w"},
    }}}});
    let assign = pb::AssignTask {
        attempt_id: "a1".to_owned(),
        task_id: "load".to_owned(),
        map_index: -1,
        try_number: 1,
        run: Some(pb::RunInfo {
            event_json: Vec::new(),
            params_json: Vec::new(),
            run_id: "r1".to_owned(),
            kind: "manual".to_owned(),
            planned_for: Some(prost_types::Timestamp {
                seconds: 1_792_036_800,
                nanos: 0,
            }),
            since: Some(prost_types::Timestamp {
                seconds: 1_791_950_400,
                nanos: 0,
            }),
            dag_id: "sync".to_owned(),
        }),
        task_json: serde_json::to_vec(&task).unwrap(),
        dag_file: Some(pb::DagFileRef {
            root: "etl".to_owned(),
            path: "sync.py".to_owned(),
        }),
        expected_code_hash: String::new(),
        inputs_json: b"{}".to_vec(),
        inputs_external: false,
        cancel_grace_ms: 1_000,
        memory_budget_bytes: 0,
        setrlimit: false,
        upstream_outcomes: std::collections::HashMap::new(),
        connections_json: serde_json::to_vec(&connections).unwrap(),
        cleanup_only: None,
        resource_cleanup: false,
        first_started: None,
        parcels_json: Vec::new(),
    };
    let mut spec = crate::attempt::AttemptSpec::from_assign(&assign, None).unwrap();
    spec.stand_in_secrets();
    let plan = crate::attempt::plan(&spec, &setup).unwrap();
    let (_sender, stops) = Stops::new();
    let finished = executor
        .run(spec, plan, stops, Arc::new(|_, _| {}), Box::new(|_| {}))
        .await;
    let out = std::fs::read_to_string(dir.path().join("etl/out")).unwrap_or_default();
    (finished, out, dir)
}

fn offline_agent(dir: &Path) -> Agent<Fake> {
    let settings = AgentSettings {
        discovered: Vec::new(),
        worker_id: WorkerId::new("w1"),
        queues: vec![],
        slots: 1,
        queue_depth: 0,
        watcher_slots: 2,
        setup: WorkerSetup {
            roots: BTreeMap::new(),
            parse_only: BTreeMap::new(),
            script_roots: BTreeMap::new(),
            interpreters: BTreeMap::default(),
            python: PathBuf::from("python3"),
            agent_env: BTreeMap::new(),
            pass_env: vec![],
            log_dir: dir.join("logs"),
            connection_dir: dir.join("connections"),
            memory: crate::memory::MemoryWatch::default(),
            timeouts: crate::attempt::WorkerTimeouts::default(),
            fork_server: None,
            extensions: crate::extensions::Plugins::new(),
            live_logs: crate::logs::LiveLogs::default(),
        },
        poll_interval: Duration::from_millis(20),
        settle_time: Duration::ZERO,
        journal_dir: dir.join("journal"),
        code_dir: dir.join("code"),
        drain: DrainPeriods::default(),
        log_endpoint: String::new(),
        node: NodeIdentity::default(),
        secrets: Arc::new(crate::secrets::SecretStores::none()),
    };
    Agent::new(settings, Fake::default(), "i1".to_owned())
}

/// Waits (the agent handling what ends meanwhile) until `ready` says so.
async fn offline_until(agent: &mut Agent<Fake>, ready: impl Fn(&Agent<Fake>) -> bool) {
    for _ in 0..500 {
        if ready(agent) {
            return;
        }
        agent
            .offline(tokio::time::sleep(Duration::from_millis(10)))
            .await;
    }
    panic!("never ready");
}

/// A real executor and a command attempt with a cleanup; both commands get `OUT`, a file in
/// the returned directory, in their environment.
fn attempt_with_cleanup(
    script: &str,
    cleanup: &str,
    retries: u32,
) -> (ProcessExecutor, AttemptSpec, Plan, TempDir) {
    attempt_with_timed_cleanup(script, cleanup, retries, &serde_json::json!(5_000))
}

/// The same, one try of the cleanup limited to `timeout_ms`.
fn attempt_with_timed_cleanup(
    script: &str,
    cleanup: &str,
    retries: u32,
    timeout_ms: &serde_json::Value,
) -> (ProcessExecutor, AttemptSpec, Plan, TempDir) {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir_all(dir.path().join("etl")).unwrap();
    std::fs::write(dir.path().join("etl/sync.py"), "").unwrap();
    let setup = WorkerSetup {
        roots: BTreeMap::from([("etl".to_owned(), dir.path().join("etl"))]),
        parse_only: BTreeMap::new(),
        script_roots: BTreeMap::new(),
        interpreters: BTreeMap::default(),
        python: PathBuf::from("/usr/bin/python3"),
        agent_env: BTreeMap::from([("PATH".to_owned(), "/usr/bin:/bin".to_owned())]),
        pass_env: vec![],
        log_dir: dir.path().join("logs"),
        connection_dir: dir.path().join("connections"),
        memory: crate::memory::MemoryWatch::default(),
        timeouts: crate::attempt::WorkerTimeouts::default(),
        fork_server: None,
        extensions: crate::extensions::Plugins::new(),
        live_logs: crate::logs::LiveLogs::default(),
    };
    let executor = ProcessExecutor {
        services: crate::service::Services::default(),
        setup: setup.clone(),
        parse: crate::parse::ParseLimits::one_at_a_time(Duration::from_secs(5)),
        metrics: AgentMetrics::default(),
        drain_terminate_period: Duration::from_secs(1),
        forks: None,
        watchers: crate::watchers::WatcherHosts::default(),
        secrets: Arc::new(crate::secrets::SecretStores::none()),
        running_memory: crate::memory::RunningMemory::default(),
    };
    let line = |text: &str| json!({"argv": [[{"text": "sh"}], [{"text": "-c"}], [{"text": text}]]});
    let out = dir.path().join("out").display().to_string();
    let task = json!({
        "id": "load",
        "kind": "command",
        "command": line(script),
        "env": {"OUT": [{"text": out}]},
        "settings": {"retries": 0, "retry_delay_ms": 0, "timeout_ms": 20_000,
                     "queue": "default", "max_output_size": 1024, "preload": true,
                     "fresh_process": false},
        "output_type": {"type": "process_result"},
        "cleanup": {"run": {"command": line(cleanup)}, "timeout_ms": timeout_ms,
                    "retries": retries, "retry_delay_ms": 1},
    });
    let assign = pb::AssignTask {
        attempt_id: "a1".to_owned(),
        task_id: "load".to_owned(),
        map_index: -1,
        try_number: 1,
        run: Some(pb::RunInfo {
            event_json: Vec::new(),
            params_json: Vec::new(),
            run_id: "r1".to_owned(),
            kind: "manual".to_owned(),
            planned_for: Some(prost_types::Timestamp {
                seconds: 1_792_036_800,
                nanos: 0,
            }),
            since: Some(prost_types::Timestamp {
                seconds: 1_791_950_400,
                nanos: 0,
            }),
            dag_id: "sync".to_owned(),
        }),
        task_json: serde_json::to_vec(&task).unwrap(),
        dag_file: Some(pb::DagFileRef {
            root: "etl".to_owned(),
            path: "sync.py".to_owned(),
        }),
        expected_code_hash: String::new(),
        inputs_json: b"{}".to_vec(),
        inputs_external: false,
        cancel_grace_ms: 1_000,
        memory_budget_bytes: 0,
        setrlimit: false,
        upstream_outcomes: std::collections::HashMap::new(),
        connections_json: Vec::new(),
        cleanup_only: None,
        resource_cleanup: false,
        first_started: None,
        parcels_json: Vec::new(),
    };
    let mut spec = AttemptSpec::from_assign(&assign, None).unwrap();
    spec.stand_in_secrets();
    let plan = crate::attempt::plan(&spec, &setup).unwrap();
    (executor, spec, plan, dir)
}

/// Runs an attempt to its end: what it finished with, what `ended` was told, and `OUT`.
async fn run_with_cleanup(
    (executor, spec, plan, dir): (ProcessExecutor, AttemptSpec, Plan, TempDir),
    stops: Stops,
) -> (pb::Finished, Option<pb::Finished>, String) {
    let told = Arc::new(std::sync::Mutex::new(None));
    let telling = Arc::clone(&told);
    let finished = executor
        .run(
            spec,
            plan,
            stops,
            Arc::new(|_, _| {}),
            Box::new(move |ended| *telling.lock().unwrap() = Some(ended)),
        )
        .await;
    let out = std::fs::read_to_string(dir.path().join("out")).unwrap_or_default();
    let ended = told.lock().unwrap().take();
    (finished, ended, out)
}

/// `schedr task-exec`'s barrier as a script (the binary isn't built for these tests; its own
/// barrier is tested in `schedr`): the same exchange, then the program in its place.
const BARRIER_STAND_IN: &str = r#"#!/usr/bin/python3
import os, socket, sys, time
a = sys.argv
path, wait = a[a.index("--barrier") + 1], int(a[a.index("--barrier-wait-ms") + 1]) / 1000
until = time.monotonic() + wait
s = socket.socket(socket.AF_UNIX)
try:
    s.connect(path)
    s.settimeout(max(0.001, until - time.monotonic()))
    word = s.recv(1)
except OSError:
    sys.exit(75)
if word != b"g":
    sys.exit(75)
if time.monotonic() >= until:
    s.sendall(b"l")
    sys.exit(75)
s.sendall(b"p")
s.close()
program = a[a.index("--") + 1:]
os.execvp(program[0], program)
"#;

/// An attempt behind a barrier, its gate, and each question's `rest`.
type Barriered = (
    (ProcessExecutor, AttemptSpec, Plan, TempDir),
    watch::Sender<super::Gate>,
    Arc<Mutex<Vec<bool>>>,
);

/// The master's answers to a barrier's questions, each given after its delay (the last one for
/// every later question).
type Answers = &'static [(bool, std::time::Duration)];

/// A `cleanup_anywhere` attempt whose cleanup writes `OUT`, behind the barrier stand-in; the
/// master answering as `answers` say (a frozen worker's late answer: a delay), the process
/// waiting `wait`. The gate, open, is returned to change, and each question's `rest`.
fn behind_a_barrier(answers: Answers, wait: std::time::Duration) -> Barriered {
    behind_a_barrier_running("echo ran >> \"$OUT\"", 0, answers, wait)
}

/// [`behind_a_barrier`], the cleanup running `cleanup`, `retries` times again if it fails.
fn behind_a_barrier_running(
    cleanup: &str,
    retries: u32,
    answers: Answers,
    wait: std::time::Duration,
) -> Barriered {
    use std::os::unix::fs::PermissionsExt as _;
    let (mut executor, mut spec, plan, dir) =
        attempt_with_timed_cleanup("true", cleanup, retries, &json!(5_000));
    let stand_in = dir.path().join("task-exec");
    std::fs::write(&stand_in, BARRIER_STAND_IN).unwrap();
    std::fs::set_permissions(&stand_in, std::fs::Permissions::from_mode(0o755)).unwrap();
    executor.setup.memory.task_exec = Some(stand_in);
    spec.task.cleanup.as_mut().unwrap().anywhere = true;
    let (gate, gate_rx) = watch::channel(super::Gate::Open);
    let (deadline_tx, deadline_rx) = watch::channel(Some(
        tokio::time::Instant::now() + std::time::Duration::from_secs(3_600),
    ));
    std::mem::forget(deadline_tx);
    spec.cleanup_gate = Some(super::CleanupGate {
        gate: gate_rx,
        deadline: deadline_rx,
    });
    let asked = Arc::new(Mutex::new(Vec::new()));
    let questions = Arc::clone(&asked);
    let (wait_tx, wait_rx) = watch::channel(wait);
    std::mem::forget(wait_tx);
    spec.cleanup_ask = Some(crate::barrier::CleanupAsk {
        ask: Arc::new(move |_, rest| {
            let mut questions = questions.lock().unwrap();
            let (answer, after) = answers[questions.len().min(answers.len() - 1)];
            questions.push(rest);
            let (to, answered) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                tokio::time::sleep(after).await;
                let _ = to.send(answer);
            });
            answered
        }),
        wait: wait_rx,
    });
    ((executor, spec, plan, dir), gate, asked)
}

const AT_ONCE: std::time::Duration = std::time::Duration::ZERO;

/// The master's word turned to `Rest` once the first try has asked through `asked` (B307: a
/// fixed 100 ms before it, a loaded runner reached the gate later and both tries asked as a
/// rest). Its gate handed back at the end.
fn rest_once_asked(
    gate: watch::Sender<super::Gate>,
    asked: &Arc<Mutex<Vec<bool>>>,
) -> tokio::task::JoinHandle<watch::Sender<super::Gate>> {
    let asked = Arc::clone(asked);
    tokio::spawn(async move {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while asked.lock().unwrap().is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the first try asks");
        gate.send_replace(super::Gate::Rest(0));
        gate
    })
}

/// A frozen worker's answer: past a barrier's wait in these tests (1.5 s, as long as the stand-in
/// may take to start on a loaded runner).
const LATE: std::time::Duration = std::time::Duration::from_secs(3);

fn finished_with(output: usize, cleanup_error: usize) -> pb::Finished {
    pb::Finished {
        status: pb::AttemptStatus::Success.into(),
        output_json: vec![b'x'; output],
        cleanup: Some(pb::CleanupResult {
            status: pb::CleanupStatus::Failed.into(),
            error_summary_json: vec![b'y'; cleanup_error],
            ..pb::CleanupResult::default()
        }),
        ..pb::Finished::default()
    }
}

/// The answer to `Register`: `decision` for `attempt_id`.
fn decided(attempt_id: &str, decision: pb::AttemptDecision) -> pb::MasterMessage {
    to_worker(master_message::Message::Registered(pb::Registered {
        drained: false,
        script_uses: Vec::new(),
        max_message_size: 0,
        timing: Some(pb::Timing {
            heartbeat_interval_ms: 20,
            lease_timeout_ms: 60_000,
            cancel_grace_ms: 1000,
        }),
        decisions: vec![pb::JournalDecision {
            cleanup_from: 0,
            attempt_id: attempt_id.to_owned(),
            decision: decision.into(),
        }],
    }))
}

/// The `Finished` among `seen`.
fn result_in(seen: &[pb::WorkerMessage]) -> &pb::Finished {
    seen.iter()
        .find_map(|m| match m.message.as_ref()? {
            worker_message::Message::Finished(finished) => Some(finished),
            _ => None,
        })
        .expect("a result")
}

/// A `Registered` with a lease of 50 ms and `wait`, with a cleanup, `anywhere` as said.
fn silent_master(anywhere: bool) -> Vec<pb::MasterMessage> {
    silent_master_leased(anywhere, 50)
}

/// A lease the first task or trigger starts within on a loaded machine, for the tests whose
/// cutoff must stop it running: at 300 ms a loaded `make check` (load 13) still journaled it at
/// the cutoff, so it was never started (decision 281) and the stop the test waited for never
/// came (2026-11-26).
const STARTS_BEFORE_CUTOFF_MS: u64 = 1500;

/// As [`silent_master`], with a lease of `lease_ms`: one long enough for a loaded machine to
/// handle the `Registered` before the assignment behind it comes past the lease (decision
/// 281: then never started).
fn silent_master_leased(anywhere: bool, lease_ms: u64) -> Vec<pb::MasterMessage> {
    let registered = to_worker(master_message::Message::Registered(pb::Registered {
        drained: false,
        script_uses: Vec::new(),
        timing: Some(pb::Timing {
            heartbeat_interval_ms: 20,
            lease_timeout_ms: lease_ms,
            cancel_grace_ms: 1000,
        }),
        ..pb::Registered::default()
    }));
    let mut task = task_with_cleanup(1000);
    task["id"] = json!("wait");
    task["cleanup"]["anywhere"] = json!(anywhere);
    vec![registered, assign("a1", &task, "sync.py", false)]
}

/// The roots and hashes of the agent's reports, in order: `Register`'s, then each
/// `CodeVersionChanged` (an empty hash: withdrawn).
fn root_reports(messages: &[pb::WorkerMessage]) -> Vec<Vec<(String, String)>> {
    messages
        .iter()
        .filter_map(|m| match m.message.as_ref()? {
            worker_message::Message::Register(r) => Some(
                r.roots
                    .iter()
                    .map(|root| (root.root.clone(), root.content_hash.clone()))
                    .collect(),
            ),
            worker_message::Message::CodeVersionChanged(c) => c
                .root
                .as_ref()
                .map(|root| vec![(root.root.clone(), root.content_hash.clone())]),
            _ => None,
        })
        .collect()
}

fn assign_trigger(instance: &str, task_id: &str) -> pb::MasterMessage {
    let mut task = task_json(&json!({"kind": "sensor", "mode": "loop", "arguments": {}}));
    task["id"] = json!(task_id);
    to_worker(master_message::Message::AssignTrigger(pb::AssignTrigger {
        instance_id: instance.to_owned(),
        dag_id: "sync".to_owned(),
        task_json: serde_json::to_vec(&task).unwrap(),
        dag_file: Some(pb::DagFileRef {
            root: "etl".to_owned(),
            path: "sync.py".to_owned(),
        }),
        after: Some("b".to_owned()),
        cancel_grace_ms: 1000,
        ..pb::AssignTrigger::default()
    }))
}

fn registered_fast() -> pb::MasterMessage {
    to_worker(master_message::Message::Registered(pb::Registered {
        drained: false,
        script_uses: Vec::new(),
        max_message_size: 0,
        timing: Some(pb::Timing {
            heartbeat_interval_ms: 20,
            lease_timeout_ms: 60_000,
            cancel_grace_ms: 1000,
        }),
        decisions: vec![],
    }))
}

fn trigger_events(seen: &[pb::WorkerMessage]) -> Vec<&pb::TriggerEvent> {
    seen.iter()
        .filter_map(|m| match &m.message {
            Some(worker_message::Message::TriggerEvent(event)) => Some(event),
            _ => None,
        })
        .collect()
}

fn trigger_stops(seen: &[pb::WorkerMessage]) -> Vec<&pb::TriggerStopped> {
    seen.iter()
        .filter_map(|m| match &m.message {
            Some(worker_message::Message::TriggerStopped(stopped)) => Some(stopped),
            _ => None,
        })
        .collect()
}

/// An agent whose master time was last read from a heartbeat sent `ago`, stamped then (the
/// master's last word reached it only now), with a 60 s lease.
fn stamped_long_ago(dir: &Path, ago: Duration) -> Agent<Fake> {
    let mut agent = offline_agent(dir);
    agent.lease = Some(Duration::from_secs(60));
    let now = Local::now();
    let then = Local {
        boot: now.boot.checked_sub(ago).unwrap(),
        wall: now.wall.checked_sub(ago).unwrap(),
    };
    let sequence = agent.master_time.sent(then);
    let clock = pb::MasterClock {
        timeline: 7,
        master_ms: 1_000,
        heard_sequence: sequence,
        wall_ms: 0,
        lease_epoch: 1,
        sequence: 0,
    };
    agent.master_time.heard(&clock, then);
    agent.heard = tokio::time::Instant::now();
    agent
}

fn left(at: Option<tokio::time::Instant>) -> Duration {
    at.unwrap()
        .saturating_duration_since(tokio::time::Instant::now())
}

/// What the journal writer handed in so far is on disk, and the loop's part after it done
/// (M5.2d), for tests driving `on_done` without the loop.
async fn journaled(agent: &mut Agent<Fake>) {
    agent.flush_journal().await;
    while let Ok(done) = agent.done_rx.try_recv() {
        agent.on_done(done, None).await;
    }
}

/// An ordinary task's assignment, one that ends at once.
fn quick(ids: &[&str]) -> Vec<pb::MasterMessage> {
    let task = task_json(&json!({"kind": "python"}));
    ids.iter()
        .map(|id| assign(id, &task, "sync.py", false))
        .collect()
}

/// The attempts `seen` says were rejected with `reason`, in order.
fn rejected_as(seen: &[pb::WorkerMessage], reason: pb::RejectReason) -> Vec<String> {
    seen.iter()
        .filter_map(|m| match &m.message {
            Some(worker_message::Message::Rejected(r)) if r.reason == i32::from(reason) => {
                Some(r.attempt_id.clone())
            }
            _ => None,
        })
        .collect()
}

/// Where `attempt`'s `Started` is in `seen`.
fn started_at(seen: &[pb::WorkerMessage], attempt: &str) -> Option<usize> {
    seen.iter().position(
        |m| matches!(&m.message, Some(worker_message::Message::Started(s)) if s.attempt_id == attempt),
    )
}

/// Where `attempt`'s `Finished` is in `seen`.
fn finished_at(seen: &[pb::WorkerMessage], attempt: &str) -> Option<usize> {
    seen.iter().position(
        |m| matches!(&m.message, Some(worker_message::Message::Finished(f)) if f.attempt_id == attempt),
    )
}

fn cancel_of(attempt: &str) -> pb::MasterMessage {
    to_worker(master_message::Message::CancelAttempt(pb::CancelAttempt {
        interrupted: false,
        attempt_id: attempt.to_owned(),
    }))
}

/// A moved cleanup's assignment, under its hold's ID (decision 535).
fn moved_cleanup(hold: &str) -> pb::MasterMessage {
    let python = task_json(&json!({"kind": "python", "cleanup": {"run": "python",
        "timeout_ms": 5_000, "retries": 0, "retry_delay_ms": 1}}));
    let master_message::Message::AssignTask(mut whole) =
        assign(hold, &python, "sync.py", false).message.unwrap()
    else {
        unreachable!()
    };
    whole.cleanup_only = Some(pb::CleanupOnly::default());
    to_worker(master_message::Message::AssignTask(whole))
}
