use pretty_assertions::assert_eq;
use schedr_model::DagId;
use schedr_model::TaskInstanceState;
use schedr_model::commands::CommandStatus;
use schedr_model::runner::ParsedFile;
use schedr_proto::convert::parsed_file_to_proto;
use serde_json::json;

use super::*;

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

const NOW: &str = "2026-10-21T08:00:00Z";

fn later(seconds: i64) -> Timestamp {
    ts(NOW)
        .checked_add(SignedDuration::from_secs(seconds))
        .unwrap()
}

async fn core() -> MasterCore {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    MasterCore::new(db, Settings::default())
}

fn root(hash: &str) -> pb::RootHash {
    pb::RootHash {
        kind: pb::RootKind::Dag.into(),
        root: "etl".to_owned(),
        content_hash: hash.to_owned(),
    }
}

/// A `Register`, each one a connection numbered higher than the last (decision 525).
fn register(worker: &str, incarnation: &str, journal: Vec<pb::JournalEntry>) -> pb::Register {
    static CONNECTION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    pb::Register {
        connection: CONNECTION.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        running_triggers: Vec::new(),
        watcher_slots: 500,
        queue_depth: 0,
        worker_id: worker.to_owned(),
        incarnation_id: incarnation.to_owned(),
        protocol: Some(PROTOCOL_VERSION),
        schedr_version: "1.0.0".to_owned(),
        queues: vec![],
        slots: 2,
        log_endpoint: "127.0.0.1:8081".to_owned(),
        roots: vec![root("h1")],
        secret_storages: vec![],
        default_secret_storage: None,
        extensions: vec![],
        journal,
        process_id: "p-1".to_owned(),
        config_json: r#"{"worker":{"slots":2}}"#.to_owned(),
    }
}

fn dag_file() -> ParsedFile {
    serde_json::from_value(json!({
        "path": "sync.py",
        "dags": [{
            "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "sync.py"},
            "trigger": {"kind": "none"}, "initial_since": null,
            "max_active_runs": 1,
            "tasks": [{
                "id": "extract", "kind": "python",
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
}

fn upload(job_id: &str) -> pb::ParseResult {
    upload_of(job_id, &dag_file())
}

fn upload_of(job_id: &str, file: &ParsedFile) -> pb::ParseResult {
    pb::ParseResult {
        parse_job_id: job_id.to_owned(),
        worker_id: "w1".to_owned(),
        root: Some(root("h1")),
        schedr_version: "1.0.0".to_owned(),
        files: vec![parsed_file_to_proto(file)],
    }
}

/// [`dag_file`], `extract` with a `cleanup_anywhere` cleanup.
fn anywhere_file() -> ParsedFile {
    let mut file = serde_json::to_value(dag_file()).unwrap();
    file["dags"][0]["tasks"][0]["cleanup"] = json!({
        "run": "python", "retries": 0, "retry_delay_ms": 0, "anywhere": true
    });
    serde_json::from_value(file).unwrap()
}

/// [`dag_file`], `extract` an extension task of `spark` at `version`.
fn extension_file(version: &str) -> ParsedFile {
    let mut file = serde_json::to_value(dag_file()).unwrap();
    file["dags"][0]["tasks"][0]["kind"] = json!("extension");
    file["dags"][0]["tasks"][0]["name"] = json!("spark");
    file["dags"][0]["tasks"][0]["version"] = json!(version);
    serde_json::from_value(file).unwrap()
}

/// `worker`'s registration offering `spark` at `versions`.
fn offering(worker: &str, versions: &[&str]) -> pb::Register {
    pb::Register {
        extensions: vec![pb::ExtensionOffer {
            name: "spark".to_owned(),
            versions: versions.iter().map(|v| (*v).to_owned()).collect(),
        }],
        ..register(worker, &format!("i-{worker}"), vec![])
    }
}

/// `sync`'s one task instance: its state and waiting reason.
async fn the_instance(core: &MasterCore) -> (TaskInstanceState, Option<String>) {
    let runs = core
        .db
        .dag_runs(&DagId::new("sync").unwrap(), None, 1)
        .await
        .unwrap();
    let instances = core.db.run_instances(&runs[0].id).await.unwrap();
    (instances[0].state, instances[0].queued_reason.clone())
}

fn message(outgoing: &Outgoing) -> &master_message::Message {
    outgoing.message.message.as_ref().unwrap()
}

/// Registers `w1`, parses its root and stores DAG `sync`; returns the core.
async fn with_dag() -> MasterCore {
    with_dag_of(&dag_file()).await
}

/// As [`with_dag`], the root parsed as `file`.
async fn with_dag_of(file: &ParsedFile) -> MasterCore {
    let mut core = core().await;
    let (_, outgoing) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    core.upload(upload_of(&job.parse_job_id, file), ts(NOW))
        .await
        .unwrap();
    core
}

async fn trigger(core: &mut MasterCore) {
    let command = schedr_model::commands::Command::TriggerRun {
        event: None,
        params: None,
        dag_id: DagId::new("sync").unwrap(),
        planned_for: None,
    };
    core.db
        .insert_command(&command, "anna", ts(NOW))
        .await
        .unwrap();
}

#[tokio::test]
async fn registering_answers_with_the_timing_and_parse_jobs_for_new_roots() {
    let mut core = core().await;
    let (registered, outgoing) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        registered.timing,
        Some(pb::Timing {
            heartbeat_interval_ms: 10_000,
            lease_timeout_ms: 60_000,
            cancel_grace_ms: 30_000,
        })
    );
    assert!(core.is_live("w1"));
    assert_eq!(core.dispatcher().workers().get("w1").unwrap().slots, 2);
    // No queues configured: it serves `default`, and is stored so (the Workers page showed
    // none).
    let stored = core.db.workers().await.unwrap();
    assert_eq!(stored[0].queues, ["default"]);
    assert_eq!(outgoing.len(), 1);
    assert_eq!(outgoing[0].worker_id, "w1");
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    assert_eq!(job.root, Some(root("h1")));
    assert_eq!(core.settings(), Settings::default());
}

#[tokio::test]
async fn an_uploaded_parse_stores_its_dags_and_a_known_hash_needs_no_job() {
    let mut core = with_dag().await;
    let dags = core.db.stored_dags().await.unwrap();
    assert_eq!(dags[0].dag_id.as_str(), "sync");
    let changed = worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged {
        root: Some(root("h1")),
    });
    assert_eq!(
        core.handle_in_round("w1", changed, ts(NOW)).await.unwrap(),
        []
    );
    let new_code = worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged {
        root: Some(root("h2")),
    });
    let out = core.handle_in_round("w1", new_code, ts(NOW)).await.unwrap();
    assert!(matches!(
        message(&out[0]),
        master_message::Message::AssignParse(_)
    ));
    let scripts = worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged {
        root: Some(pb::RootHash {
            kind: pb::RootKind::Script.into(),
            ..root("h3")
        }),
    });
    // A script root is read for its `schedr.toml` files (M4.9): a parse job of its kind.
    let out = core.handle_in_round("w1", scripts, ts(NOW)).await.unwrap();
    let master_message::Message::AssignParse(job) = message(&out[0]) else {
        panic!("expected AssignParse")
    };
    assert_eq!(job.root.as_ref().unwrap().kind(), pb::RootKind::Script);
    let unknown = worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged {
        root: Some(pb::RootHash {
            kind: pb::RootKind::Unspecified.into(),
            ..root("h4")
        }),
    });
    assert_eq!(
        core.handle_in_round("w1", unknown, ts(NOW)).await.unwrap(),
        []
    );
    let empty = worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged { root: None });
    assert_eq!(
        core.handle_in_round("w1", empty, ts(NOW)).await.unwrap(),
        []
    );
}

/// Makes the database refuse writes matching `when` (an SQLite trigger on `table`), as a
/// failing disk or a lost connection would partway through a piece of work.
async fn refuse(core: &MasterCore, table: &str, when: &str) {
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TRIGGER refuse_{table} BEFORE UPDATE ON {table} WHEN {when} \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END"
    )))
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn a_finished_message_is_stored_whole_or_not_at_all() {
    // T1 (2.10b): a worker message's writes were each their own transaction; a failure
    // partway left the first stored (the attempt ended, its run not finished).
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    let started = worker_message::Message::Started(pb::Started {
        attempt_id: assign.attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    });
    core.handle_in_round("w1", started, ts(NOW)).await.unwrap();
    // The run's own write fails: the last of the `Finished`'s writes (and so does the run's
    // failure the master stores instead of a refused result, B106).
    refuse(&core, "runs", "NEW.state IN ('success', 'failed')").await;
    let finished = worker_message::Message::Finished(pb::Finished {
        attempt_id: assign.attempt_id.clone(),
        status: pb::AttemptStatus::Success.into(),
        output_json: b"null".to_vec(),
        ..pb::Finished::default()
    });
    assert!(core.handle_in_round("w1", finished, ts(NOW)).await.is_err());
    let attempt = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!(attempt.status, None, "a part of the `Finished` was stored");
    // Nor in memory (code review): the attempt still runs, so its slot is still taken.
    let w1 = core.dispatcher().workers().get("w1").unwrap();
    assert_eq!(
        w1.free_slots(),
        w1.slots - 1,
        "the slot was freed in memory"
    );
}

#[tokio::test]
async fn a_result_the_database_refuses_is_stored_as_the_attempts_failure() {
    // B106: refused for its data, it was refused again after every reconnect, the worker's
    // later results stuck behind it.
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    refuse(&core, "runs", "NEW.state = 'success'").await;
    let finished = worker_message::Message::Finished(pb::Finished {
        attempt_id: assign.attempt_id.clone(),
        status: pb::AttemptStatus::Success.into(),
        output_json: b"null".to_vec(),
        duration_ms: Some(1500),
        ..pb::Finished::default()
    });
    let ack = core.handle_in_round("w1", finished, ts(NOW)).await.unwrap();
    assert!(matches!(
        message(&ack[0]),
        master_message::Message::FinishedAck(_)
    ));
    let runs = core
        .db
        .dag_runs(&DagId::new("sync").unwrap(), None, 10)
        .await
        .unwrap();
    // Not retried: the same result would be refused again.
    assert_eq!(runs[0].state, schedr_model::RunState::Failed);
    let extract = schedr_model::TaskId::new("extract").unwrap();
    let attempts = core
        .db
        .instance_attempts(&runs[0].id, &extract, -1)
        .await
        .unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(
        attempts[0].status,
        Some(schedr_model::AttemptStatus::Failed)
    );
    assert_eq!(attempts[0].error_kind.as_deref(), Some("result_not_stored"));
    assert_eq!(attempts[0].duration_ms, Some(1500));
    let summary = attempts[0].error_summary.as_deref().unwrap_or_default();
    assert!(
        summary.contains("the result couldn't be stored")
            && summary.contains("refused by the test"),
        "{summary}"
    );
}

#[tokio::test]
async fn a_refused_results_failure_keeps_nothing_that_would_be_refused_again() {
    // B127: the fallback kept the worker's code hash as it was; one holding NUL (which
    // Postgres refuses, stood in for here by a trigger) refused the fallback too, and the
    // `Finished` was dropped unacknowledged, its attempt left running.
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    refuse(&core, "attempts", "instr(NEW.code_hash, char(0)) > 0").await;
    let finished = worker_message::Message::Finished(pb::Finished {
        attempt_id: assign.attempt_id.clone(),
        status: pb::AttemptStatus::Success.into(),
        output_json: b"null".to_vec(),
        code_hash: "sha256-ab\0cd".to_owned(),
        ..pb::Finished::default()
    });
    let ack = core.handle_in_round("w1", finished, ts(NOW)).await.unwrap();
    assert!(matches!(
        message(&ack[0]),
        master_message::Message::FinishedAck(_)
    ));
    let attempt = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!(attempt.status, Some(schedr_model::AttemptStatus::Failed));
}

#[tokio::test]
async fn a_tick_applies_commands_and_assigns_the_task_which_then_runs_to_the_end() {
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    assert_eq!(
        (out[0].worker_id.as_str(), assign.task_id.as_str()),
        ("w1", "extract")
    );
    assert_eq!(assign.expected_code_hash, "h1");
    assert_eq!(
        core.inputs(&assign.attempt_id).await.unwrap(),
        Some(b"{}".to_vec())
    );

    let started = worker_message::Message::Started(pb::Started {
        attempt_id: assign.attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    });
    assert_eq!(
        core.handle_in_round("w1", started, ts(NOW)).await.unwrap(),
        []
    );
    let finished = worker_message::Message::Finished(pb::Finished {
        attempt_id: assign.attempt_id.clone(),
        status: pb::AttemptStatus::Success.into(),
        output_json: b"null".to_vec(),
        ..pb::Finished::default()
    });
    let ack = core.handle_in_round("w1", finished, ts(NOW)).await.unwrap();
    assert!(matches!(
        message(&ack[0]),
        master_message::Message::FinishedAck(_)
    ));
    assert_eq!(core.inputs(&assign.attempt_id).await.unwrap(), None);
    let runs = core
        .db
        .dag_runs(&DagId::new("sync").unwrap(), None, 10)
        .await
        .unwrap();
    assert_eq!(runs[0].state, schedr_model::RunState::Success);
}

#[tokio::test]
async fn what_a_worker_uses_is_kept_at_most_once_a_minute() {
    // Decision 463: from its heartbeats, a statement a minute at most per worker.
    let mut core = with_dag().await;
    let beat = |resident_bytes: u64, cpu_seconds: f64| {
        worker_message::Message::Heartbeat(pb::Heartbeat {
            usage: Some(pb::WorkerUsage {
                process: Some(pb::NodeUsage {
                    resident_bytes,
                    cpu_seconds,
                    container_bytes: Some(900),
                    container_limit_bytes: None,
                }),
                fork_servers_bytes: 10,
                watcher_hosts_bytes: 20,
                tasks_bytes: 30,
                largest_tasks: vec![pb::TaskMemory {
                    attempt_id: "a1".to_owned(),
                    dag_id: "sync".to_owned(),
                    run_id: "r1".to_owned(),
                    task_id: "load".to_owned(),
                    map_index: None,
                    bytes: 30,
                }],
                services_bytes: 0,
            }),
            ..pb::Heartbeat::default()
        })
    };
    let stored = async |core: &MasterCore| {
        core.db.worker_nodes().await.unwrap()[0]
            .usage
            .clone()
            .expect("stored")
    };
    core.handle_in_round("w1", beat(100, 1.5), later(1))
        .await
        .unwrap();
    let first = stored(&core).await;
    assert_eq!(first.process.resident_bytes, 100);
    assert_eq!(first.process.container_bytes, Some(900));
    assert_eq!(
        (
            first.fork_servers_bytes,
            first.watcher_hosts_bytes,
            first.tasks_bytes
        ),
        (10, 20, 30)
    );
    assert_eq!(first.largest_tasks[0].task_id, "load");
    // Within the minute: kept as it was.
    core.handle_in_round("w1", beat(200, 2.0), later(40))
        .await
        .unwrap();
    assert_eq!(stored(&core).await.process.resident_bytes, 100);
    // A minute on: the latest; a figure that isn't one is stored as 0.
    core.handle_in_round("w1", beat(300, f64::NAN), later(61))
        .await
        .unwrap();
    let last = stored(&core).await;
    assert_eq!(
        (last.process.resident_bytes, last.process.cpu_seconds),
        (300, 0.0)
    );
    // A heartbeat without it (an older worker) changes nothing.
    core.handle_in_round(
        "w1",
        worker_message::Message::Heartbeat(pb::Heartbeat::default()),
        later(200),
    )
    .await
    .unwrap();
    assert_eq!(stored(&core).await.process.resident_bytes, 300);
}

#[tokio::test]
async fn what_a_worker_says_of_its_hosts_is_kept_for_people() {
    let mut core = with_dag().await;
    let host = pb::WatcherHost {
        code: "abc".to_owned(),
        wait_steps: 2,
        threads: 31,
        tied_threads: 1,
        memory_bytes: 1024,
        hosts_lost: 3,
    };
    let beat = |hosts: Vec<pb::WatcherHost>| {
        worker_message::Message::Heartbeat(pb::Heartbeat {
            watcher_hosts: hosts,
            ..pb::Heartbeat::default()
        })
    };
    core.handle_in_round("w1", beat(vec![host.clone()]), later(1))
        .await
        .unwrap();
    // Written off the core's lock (decision note 64).
    core.registry_flushed().await;
    let stored = core.db.workers().await.unwrap();
    assert_eq!(stored[0].watcher_hosts.len(), 1);
    assert_eq!(stored[0].watcher_hosts[0].code, "abc");
    assert_eq!(stored[0].watcher_hosts[0].wait_steps, 2);
    assert_eq!(stored[0].watcher_hosts[0].threads, 31);
    assert_eq!(stored[0].watcher_hosts[0].tied_threads, 1);
    assert_eq!(stored[0].watcher_hosts[0].memory_bytes, 1024);
    assert_eq!(stored[0].watcher_hosts[0].hosts_lost, 3);
    let tied_past_its_threads = pb::WatcherHost {
        tied_threads: 99,
        ..host.clone()
    };
    core.handle_in_round("w1", beat(vec![tied_past_its_threads]), later(2))
        .await
        .unwrap();
    core.registry_flushed().await;
    let stored = core.db.workers().await.unwrap();
    assert_eq!(stored[0].watcher_hosts[0].tied_threads, 31);
    core.handle_in_round("w1", beat(Vec::new()), later(3))
        .await
        .unwrap();
    core.registry_flushed().await;
    assert_eq!(core.db.workers().await.unwrap()[0].watcher_hosts, []);
}

#[tokio::test]
async fn rejections_heartbeats_and_draining_are_handled() {
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let heartbeat = worker_message::Message::Heartbeat(pb::Heartbeat::default());
    assert_eq!(
        core.handle_in_round("w1", heartbeat, later(30))
            .await
            .unwrap(),
        []
    );
    let rejected = worker_message::Message::Rejected(pb::Rejected {
        attempt_id: assign.attempt_id.clone(),
        reason: pb::RejectReason::NoFreeSlot.into(),
        detail: String::new(),
        service_readies: 0,
    });
    assert_eq!(
        core.handle_in_round("w1", rejected, later(30))
            .await
            .unwrap(),
        []
    );
    let draining = worker_message::Message::Draining(pb::Draining {});
    core.handle_in_round("w1", draining, later(30))
        .await
        .unwrap();
    assert_eq!(core.tick(later(31)).await.unwrap(), []);
}

#[tokio::test]
async fn a_workers_warnings_replace_the_last_ones() {
    let mut core = with_dag().await;
    let report = |messages: &[&str]| {
        worker_message::Message::Warnings(pb::Warnings {
            warnings: messages
                .iter()
                .map(|m| pb::WorkerWarning {
                    kind: "fork_server_disabled".to_owned(),
                    interpreter: "python".to_owned(),
                    message: (*m).to_owned(),
                })
                .collect(),
        })
    };
    assert_eq!(
        core.handle_in_round("w1", report(&["a", "b"]), later(1))
            .await
            .unwrap(),
        []
    );
    let stored = |core: &MasterCore| {
        let db = core.db.clone();
        async move {
            let workers = db.workers().await.unwrap();
            let w1 = workers.iter().find(|w| w.id == "w1").unwrap();
            w1.warnings
                .iter()
                .map(|w| w.message.clone())
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(stored(&core).await, ["a", "b"]);
    core.handle_in_round("w1", report(&[]), later(2))
        .await
        .unwrap();
    assert_eq!(stored(&core).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_second_register_on_the_stream_is_a_bad_message() {
    let mut core = with_dag().await;
    let again = worker_message::Message::Register(register("w1", "i1", vec![]));
    let error = core
        .handle_in_round("w1", again, ts(NOW))
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "message from worker `w1`: `Register` is only the first message"
    );
}

#[tokio::test]
async fn incompatible_and_duplicate_registrations_are_refused() {
    let mut core = core().await;
    let old = pb::Register {
        protocol: Some(pb::ProtocolVersion { major: 9, minor: 0 }),
        ..register("w1", "i1", vec![])
    };
    let error = core.register(&old, ts(NOW)).await.unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with("registration refused: worker protocol 9.0"),
        "{error}"
    );
    let nameless = register("", "i1", vec![]);
    assert_eq!(
        core.register(&nameless, ts(NOW))
            .await
            .unwrap_err()
            .to_string(),
        "registration refused: the worker sent no worker ID"
    );
    core.register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let error = core
        .register(&register("w1", "i2", vec![]), ts(NOW))
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "registration refused: worker `w1` already has a live stream"
    );
    core.disconnected("w1", ts(NOW)).await.unwrap();
    assert!(!core.is_live("w1"));
    core.register(&register("w1", "i2", vec![]), ts(NOW))
        .await
        .unwrap();
    core.disconnected("ghost", ts(NOW)).await.unwrap();
}

#[tokio::test]
async fn journal_entries_are_continued_acknowledged_or_killed() {
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let open = assign.attempt_id.clone();
    let entry = |id: &str, state: pb::JournalState| pb::JournalEntry {
        handles: 0,
        attempt_id: id.to_owned(),
        state: state.into(),
    };
    core.disconnected("w1", ts(NOW)).await.unwrap();
    let journal = vec![
        entry(&open, pb::JournalState::Running),
        entry(
            "0190a3e5-0000-7000-8000-000000000000",
            pb::JournalState::Running,
        ),
    ];
    let (registered, _) = core
        .register(&register("w1", "i1", journal), later(5))
        .await
        .unwrap();
    let decisions: Vec<i32> = registered.decisions.iter().map(|d| d.decision).collect();
    assert_eq!(
        decisions,
        [
            i32::from(pb::AttemptDecision::Continue),
            i32::from(pb::AttemptDecision::Kill)
        ]
    );
    assert_eq!(
        core.dispatcher().workers().get("w1").unwrap().free_slots(),
        1
    );

    let finished = worker_message::Message::Finished(pb::Finished {
        attempt_id: open.clone(),
        status: pb::AttemptStatus::Success.into(),
        ..pb::Finished::default()
    });
    core.handle_in_round("w1", finished, later(6))
        .await
        .unwrap();
    core.disconnected("w1", ts(NOW)).await.unwrap();
    let journal = vec![
        entry(&open, pb::JournalState::Finished),
        entry(&open, pb::JournalState::Running),
    ];
    let (registered, _) = core
        .register(&register("w1", "i1", journal), later(7))
        .await
        .unwrap();
    let decisions: Vec<i32> = registered.decisions.iter().map(|d| d.decision).collect();
    assert_eq!(
        decisions,
        [
            i32::from(pb::AttemptDecision::Ack),
            i32::from(pb::AttemptDecision::Kill)
        ]
    );
    core.disconnected("w1", ts(NOW)).await.unwrap();
    let (registered, _) = core
        .register(
            &register("w2", "i1", vec![entry(&open, pb::JournalState::Running)]),
            later(8),
        )
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Kill)
    );
}

#[tokio::test]
async fn a_registration_goes_on_when_adopting_an_attempt_is_refused_for_its_data() {
    // B128: the database refusing an open attempt's start, for its data, refused every
    // registration, so the worker could never send that attempt's `Finished` again.
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    core.disconnected("w1", ts(NOW)).await.unwrap();
    refuse(
        &core,
        "attempts",
        "NEW.started_at IS NOT NULL AND OLD.started_at IS NULL AND NEW.status IS NULL",
    )
    .await;
    let journal = vec![pb::JournalEntry {
        handles: 0,
        attempt_id: assign.attempt_id.clone(),
        state: pb::JournalState::Finished.into(),
    }];
    let (registered, _) = core
        .register(&register("w1", "i1", journal), later(5))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Continue)
    );
    // The worker runs it still, as far as the master knows: its slot is taken.
    let w1 = core.dispatcher().workers().get("w1").unwrap();
    assert_eq!(w1.free_slots(), w1.slots - 1);
    let finished = worker_message::Message::Finished(pb::Finished {
        attempt_id: assign.attempt_id.clone(),
        status: pb::AttemptStatus::Success.into(),
        output_json: b"null".to_vec(),
        ..pb::Finished::default()
    });
    core.handle_in_round("w1", finished, later(6))
        .await
        .unwrap();
    let attempt = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!(attempt.status, Some(schedr_model::AttemptStatus::Success));
}

/// Master time for [`a_wall_clock_jump_takes_nothing_back_and_loses_no_one`]: [`NOW`] plus
/// [`STEADY_S`] seconds, whatever wall-clock time the core is handed.
static STEADY_S: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

fn steady_from_now(_wall: Timestamp) -> Timestamp {
    later(STEADY_S.load(std::sync::atomic::Ordering::SeqCst))
}

#[tokio::test]
async fn a_wall_clock_jump_takes_nothing_back_and_loses_no_one() {
    // B228: liveness reads master time, never the wall clock. The wall clock jumps 2 min
    // ahead while master time moves 5 s: the assignment stays, the worker too; once master time
    // is past the lease, both go as usual.
    STEADY_S.store(0, std::sync::atomic::Ordering::SeqCst);
    let mut core = with_dag().await.with_steady(steady_from_now);
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    STEADY_S.store(5, std::sync::atomic::Ordering::SeqCst);
    core.tick(later(120)).await.unwrap();
    let open = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!(open.status, None);
    assert!(core.is_live("w1"));
    STEADY_S.store(70, std::sync::atomic::Ordering::SeqCst);
    core.tick(later(121)).await.unwrap();
    assert!(!core.is_live("w1"));
    let ended = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert!(ended.status.is_some(), "{ended:?}");
}

#[tokio::test]
async fn an_attempt_adopted_unrecorded_isnt_taken_back_while_its_worker_runs_it() {
    // Codex's review of B128: the start left unrecorded, the attempt counted as never started
    // and expired while the worker ran it, and its task was assigned again (run twice).
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    core.disconnected("w1", ts(NOW)).await.unwrap();
    refuse(
        &core,
        "attempts",
        "NEW.started_at IS NOT NULL AND OLD.started_at IS NULL AND NEW.status IS NULL",
    )
    .await;
    let journal = vec![pb::JournalEntry {
        handles: 0,
        attempt_id: assign.attempt_id.clone(),
        state: pb::JournalState::Running.into(),
    }];
    core.register(&register("w1", "i1", journal), later(5))
        .await
        .unwrap();
    let out = core.tick(later(11)).await.unwrap();
    let attempt = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!(attempt.status, None, "{out:?}");
    assert!(
        !out.iter()
            .any(|o| matches!(message(o), master_message::Message::AssignTask(_))),
        "{out:?}"
    );
    // Once its worker is lost, it ends `lost`: its journal said it ran (B240: not known
    // unstarted).
    core.disconnected("w1", later(12)).await.unwrap();
    core.tick(later(73)).await.unwrap();
    let attempt = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!(attempt.status, Some(schedr_model::AttemptStatus::Lost));
}

#[tokio::test]
async fn a_worker_silent_past_its_lease_is_lost_and_its_attempts_with_it() {
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let started = worker_message::Message::Started(pb::Started {
        attempt_id: assign.attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    });
    core.handle_in_round("w1", started, ts(NOW)).await.unwrap();
    core.disconnected("w1", ts(NOW)).await.unwrap();
    core.tick(later(60)).await.unwrap();
    assert!(
        core.dispatcher().workers().get("w1").is_some(),
        "not yet past the lease"
    );
    core.tick(later(61)).await.unwrap();
    assert!(core.dispatcher().workers().get("w1").is_none());
    let attempt = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!(attempt.status, Some(schedr_model::AttemptStatus::Lost));
}

#[tokio::test]
async fn a_lost_workers_unstarted_attempt_whose_cleanup_may_move_waits_as_its_cleanup_would() {
    // B234: cut off as the assignment reached it, the worker may have started it, its
    // `Started` held up, and be stopping it; taken back at the loss, it ran beside itself.
    // Not known unstarted (B240), it is ended as a started one: its cleanup waits, then moves.
    let mut core = with_dag_of(&anywhere_file()).await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    core.disconnected("w1", ts(NOW)).await.unwrap();
    // Lost at 61 s: the cancel grace (30 s) and the move wait (10 s) from then.
    core.tick(later(61)).await.unwrap();
    assert!(core.dispatcher().workers().get("w1").is_none());
    let state = |core: &MasterCore| {
        let (db, id) = (core.db.clone(), assign.attempt_id.clone());
        async move {
            let attempt = db.attempt(&id).await.unwrap().unwrap();
            (attempt.status, attempt.cleanup_moves)
        }
    };
    core.tick(later(100)).await.unwrap();
    assert_eq!(state(&core).await, (None, 1), "its cleanup waiting to move");
    core.tick(later(102)).await.unwrap();
    assert_eq!(state(&core).await, (None, 1), "no other worker to move to");
}

#[tokio::test]
async fn a_new_incarnations_old_unstarted_attempt_whose_cleanup_may_move_waits_for_its_stop() {
    // Grok's review of B234: the `Started` lost with the old stream, a new incarnation back
    // at once: never lost, the attempt was taken back on the start timeout (81 s) while the
    // old process, its cutoff a lease after the assignment, ran on until its kill (90 s).
    // Since B240: not known unstarted, it is held as a started one, then its cleanup moves.
    let mut core = with_dag_of(&anywhere_file()).await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    core.disconnected("w1", later(1)).await.unwrap();
    core.register(&register("w1", "i2", vec![]), later(2))
        .await
        .unwrap();
    let heartbeat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    let state = |core: &MasterCore| {
        let (db, id) = (core.db.clone(), assign.attempt_id.clone());
        async move {
            let attempt = db.attempt(&id).await.unwrap().unwrap();
            (attempt.status, attempt.cleanup_moves)
        }
    };
    // Held from the registration at 2 s for the lease (60 s); then its cleanup moves.
    for at in (10..=60).step_by(10) {
        core.handle_in_round("w1", heartbeat(), later(at))
            .await
            .unwrap();
        core.tick(later(at)).await.unwrap();
        assert_eq!(state(&core).await, (None, 0), "held at {at} s");
    }
    core.handle_in_round("w1", heartbeat(), later(63))
        .await
        .unwrap();
    core.tick(later(63)).await.unwrap();
    assert_eq!(state(&core).await, (None, 1), "its cleanup moved");
}

#[tokio::test]
async fn a_restarted_master_takes_back_a_lost_workers_unstarted_attempt_only_after_its_stop() {
    // Grok's review of B234: the wait armed at the loss was in memory; a restart counted only
    // the start timeout from first sight, short of a long cancel grace (120 s here). Since
    // B240 the loss ends it as a started one, its cleanup moving: stored, kept by a restart.
    let settings = Settings {
        cancel_grace: Duration::from_secs(120),
        ..Settings::default()
    };
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let mut core = MasterCore::new(db.clone(), settings.clone());
    let (_, outgoing) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    core.upload(upload_of(&job.parse_job_id, &anywhere_file()), ts(NOW))
        .await
        .unwrap();
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    core.disconnected("w1", ts(NOW)).await.unwrap();
    core.tick(later(61)).await.unwrap();
    // Killed by 180 s (its cutoff at 60 s, then the grace); a new master from 62 s.
    let mut core = MasterCore::new(db, settings);
    core.restore(later(62)).await.unwrap();
    let state = |core: &MasterCore| {
        let (db, id) = (core.db.clone(), assign.attempt_id.clone());
        async move {
            let attempt = db.attempt(&id).await.unwrap().unwrap();
            (attempt.status, attempt.cleanup_moves)
        }
    };
    core.tick(later(62)).await.unwrap();
    for at in [100, 144, 181, 250, 253] {
        core.tick(later(at)).await.unwrap();
        assert_eq!(state(&core).await, (None, 1), "at {at} s");
    }
}

#[test]
fn an_unsent_assignment_never_started_on_its_worker_until_it_is_sent() {
    // Grok's review of B240: a send that didn't leave is proof for that worker only, and a
    // later real send (to it again, a moved cleanup say) needs the echo once more.
    let arrivals = Arrivals::default();
    arrivals.unsent("w1", &hold("a1"));
    assert!(arrivals.never_started("w1", &hold("a1")));
    assert!(
        !arrivals.never_started("w2", &hold("a1")),
        "another worker's"
    );
    let stream = arrivals.new_stream("w1");
    arrivals.assigned("w1", stream, &hold("a1"), 3);
    assert!(
        !arrivals.never_started("w1", &hold("a1")),
        "sent now: not handled yet"
    );
    arrivals.read("w1", stream, 3);
    assert!(arrivals.never_started("w1", &hold("a1")));
    arrivals.unsent("w1", &hold("a2"));
    arrivals.forget("w1");
    assert!(
        !arrivals.never_started("w1", &hold("a2")),
        "forgotten with its worker"
    );
    arrivals.unsent("w1", &hold("a3"));
    let _ = arrivals.new_stream("w1");
    assert!(
        !arrivals.never_started("w1", &hold("a3")),
        "its registration decided it"
    );
}

#[tokio::test]
async fn a_lost_workers_unstarted_attempt_it_said_it_had_handled_is_taken_back_at_once() {
    // B240: the worker's messages named its assignment's number as handled, with no start
    // before: it never started there, so it goes back without using a retry (B17).
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream("w1");
    arrivals.assigned("w1", stream, &hold(&assign.attempt_id), 4);
    arrivals.read("w1", stream, 4);
    core.disconnected("w1", ts(NOW)).await.unwrap();
    core.tick(later(61)).await.unwrap();
    let attempt = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!(
        attempt.status,
        Some(schedr_model::AttemptStatus::AssignmentExpired)
    );
}

#[tokio::test]
async fn a_lost_workers_attempt_not_known_unstarted_may_have_run_and_ends_lost() {
    // B240: no message named the assignment as handled (its `Started` may be held up on the
    // way): it may run there, so it ends `lost`, using a retry, as a started one.
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream("w1");
    arrivals.assigned("w1", stream, &hold(&assign.attempt_id), 4);
    arrivals.read("w1", stream, 3);
    core.disconnected("w1", ts(NOW)).await.unwrap();
    core.tick(later(61)).await.unwrap();
    let attempt = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!(attempt.status, Some(schedr_model::AttemptStatus::Lost));
}

#[tokio::test]
async fn a_cleanup_that_ended_while_its_worker_was_away_counts_when_it_comes_back() {
    // Codex's review of decision 282: the journal's `Finished` of a cleanup waiting to move
    // was answered `Kill`, the worker dropped the result, and the cleanup ran again elsewhere.
    let mut core = with_dag_of(&anywhere_file()).await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let started = worker_message::Message::Started(pb::Started {
        attempt_id: assign.attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    });
    core.handle_in_round("w1", started, ts(NOW)).await.unwrap();
    core.disconnected("w1", ts(NOW)).await.unwrap();
    core.tick(later(61)).await.unwrap();
    let waiting = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!((waiting.worker_id.as_str(), waiting.status), ("", None));
    let journal = vec![pb::JournalEntry {
        handles: 0,
        attempt_id: assign.attempt_id.clone(),
        state: pb::JournalState::Finished.into(),
    }];
    let (registered, _) = core
        .register(&register("w1", "i1", journal), later(62))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Continue),
        "sent again, not dropped"
    );
    let finished = worker_message::Message::Finished(pb::Finished {
        attempt_id: assign.attempt_id.clone(),
        status: pb::AttemptStatus::Lost.into(),
        cleanup: Some(pb::CleanupResult {
            status: pb::CleanupStatus::Ok.into(),
            tries: 1,
            ..pb::CleanupResult::default()
        }),
        ..pb::Finished::default()
    });
    core.handle_in_round("w1", finished, later(63))
        .await
        .unwrap();
    let ended = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!(ended.status, Some(schedr_model::AttemptStatus::Lost));
    assert_eq!(
        core.db.waiting_cleanups(later(63)).await.unwrap().len(),
        0,
        "it ran: it doesn't move"
    );
}

/// Assigns `sync`'s task with an anywhere cleanup to `w1`, started; `w1` is then lost and
/// its cleanup waits to move. Returns the core and the attempt's ID.
async fn moved_away_from_w1() -> (MasterCore, String) {
    let mut core = with_dag_of(&anywhere_file()).await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let started = worker_message::Message::Started(pb::Started {
        attempt_id: assign.attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    });
    core.handle_in_round("w1", started, ts(NOW)).await.unwrap();
    core.disconnected("w1", ts(NOW)).await.unwrap();
    core.tick(later(61)).await.unwrap();
    let waiting = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!((waiting.worker_id.as_str(), waiting.status), ("", None));
    (core, assign.attempt_id.clone())
}

fn running(attempt_id: &str, handles: u32) -> Vec<pb::JournalEntry> {
    vec![pb::JournalEntry {
        attempt_id: attempt_id.to_owned(),
        state: pb::JournalState::Running.into(),
        handles,
    }]
}

/// `message` (a `Finished`) as from the attempt's hold `holder`, under that hold's ID
/// (decision 535).
fn held(mut message: worker_message::Message, holder: u32) -> worker_message::Message {
    if let worker_message::Message::Finished(finished) = &mut message {
        finished.attempt_id =
            schedr_model::hold::HoldId::new(&finished.attempt_id, holder).to_string();
    }
    message
}

fn finished_with_cleanup(
    attempt_id: &str,
    status: pb::AttemptStatus,
    cleanup: pb::CleanupStatus,
) -> worker_message::Message {
    worker_message::Message::Finished(pb::Finished {
        attempt_id: attempt_id.to_owned(),
        status: status.into(),
        cleanup: Some(pb::CleanupResult {
            status: cleanup.into(),
            tries: 1,
            ..pb::CleanupResult::default()
        }),
        ..pb::Finished::default()
    })
}

#[tokio::test]
async fn a_waiting_cleanup_goes_back_to_its_worker_holding_handles_the_master_lacks() {
    // B169: cut off past its lease, the worker registered a handle the master never got; the
    // cleanup moved with none. Back while the move waits, it is the only one with them all.
    let (mut core, attempt_id) = Box::pin(moved_away_from_w1()).await;
    let (registered, _) = core
        .register(&register("w1", "i1", running(&attempt_id, 1)), later(62))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Continue)
    );
    let back = core.db.attempt(&attempt_id).await.unwrap().unwrap();
    assert_eq!(
        (
            back.worker_id.as_str(),
            back.cleanup_moves,
            back.result_kept
        ),
        ("w1", 0, false),
        "the move is undone, its `lost` result dropped"
    );
    assert!(
        core.db
            .waiting_cleanups(later(600))
            .await
            .unwrap()
            .is_empty(),
        "no other worker gets it"
    );
    let done = finished_with_cleanup(
        &attempt_id,
        pb::AttemptStatus::Success,
        pb::CleanupStatus::Ok,
    );
    core.handle_in_round("w1", done, later(63)).await.unwrap();
    let ended = core.db.attempt(&attempt_id).await.unwrap().unwrap();
    assert_eq!(
        ended.status,
        Some(schedr_model::AttemptStatus::Success),
        "its own result counts"
    );
}

/// The master's answer to `worker` asking, as `attempt_id`'s hold `holder` (decision 535),
/// whether its cleanup (only its `rest`, if said) may start (B255, decision 504).
async fn may_start(
    core: &mut MasterCore,
    (worker, holder): (&str, u32),
    attempt_id: &str,
    rest: bool,
) -> bool {
    let held = schedr_model::hold::HoldId::new(attempt_id, holder).to_string();
    let start = worker_message::Message::CleanupStart(pb::CleanupStart {
        attempt_id: held.clone(),
        rest,
    });
    let out = core
        .handle_in_round(worker, start, later(129))
        .await
        .unwrap();
    let [answer] = out.as_slice() else {
        panic!("one answer: {out:?}")
    };
    let master_message::Message::CleanupGo(go) = message(answer) else {
        panic!("expected CleanupGo: {out:?}")
    };
    assert_eq!(
        (answer.worker_id.as_str(), go.attempt_id.as_str()),
        (worker, held.as_str()),
        "answered to the hold that asked"
    );
    go.go
}

#[tokio::test]
async fn an_extension_task_goes_only_to_a_worker_offering_its_version() {
    // Decision 527 (M5.3d): by its queue it went to w1 first, which gave it back
    // (`EXTENSION_UNDEFINED`), then the next.
    let mut core = with_dag_of(&extension_file("1.0")).await;
    for (worker, versions) in [("w2", &["0.9"][..]), ("w3", &["1.0", "1.1"][..])] {
        core.register(&offering(worker, versions), ts(NOW))
            .await
            .unwrap();
    }
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let assigned: Vec<&str> = out
        .iter()
        .filter(|o| matches!(message(o), master_message::Message::AssignTask(_)))
        .map(|o| o.worker_id.as_str())
        .collect();
    assert_eq!(assigned, ["w3"]);
}

#[tokio::test]
async fn an_extension_task_nobody_offers_waits_then_is_unschedulable_until_one_does() {
    // Decision 529: 10 minutes, its reason said meanwhile; a worker offering it queues it again.
    let mut core = with_dag_of(&extension_file("2.0")).await;
    core.register(&offering("w2", &["1.0"]), ts(NOW))
        .await
        .unwrap();
    trigger(&mut core).await;
    core.tick(ts(NOW)).await.unwrap();
    let (state, reason) = the_instance(&core).await;
    assert_eq!(state, TaskInstanceState::Queued);
    assert_eq!(
        reason.as_deref(),
        Some("no worker of queue `default` offers `spark@2.0`")
    );
    // w2 alive all along: offering another version, it doesn't run the task.
    for at in (30..=570).step_by(30) {
        let heartbeat = worker_message::Message::Heartbeat(pb::Heartbeat::default());
        core.handle_in_round("w2", heartbeat, later(at))
            .await
            .unwrap();
        core.tick(later(at)).await.unwrap();
    }
    assert_eq!(the_instance(&core).await.0, TaskInstanceState::Queued);
    core.dispatcher.take_timeline();
    core.tick(later(601)).await.unwrap();
    assert_eq!(
        the_instance(&core).await.0,
        TaskInstanceState::Unschedulable
    );
    // Its line says so (agy's third review of M5.3k: the change had none).
    let lines = core.dispatcher.take_timeline();
    assert!(
        lines
            .iter()
            .any(|l| l.message.contains("offers `spark@2.0`")),
        "{lines:?}"
    );
    core.register(&offering("w4", &["2.0"]), later(602))
        .await
        .unwrap();
    let out = core.tick(later(603)).await.unwrap();
    assert!(
        out.iter()
            .any(|o| o.worker_id == "w4"
                && matches!(message(o), master_message::Message::AssignTask(_))),
        "{out:?}"
    );
}

#[tokio::test]
async fn a_cleanup_let_through_still_moves_once_its_worker_is_lost() {
    // Decision 528 (M5.3b): at least once. w1 was let through, then lost: it may have died at the
    // cleanup's start, so the cleanup moves after the lease and the move wait, though it may
    // overlap one still running on w1 (a frozen worker).
    let mut core = with_dag_of(&anywhere_file()).await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let attempt_id = assign.attempt_id.clone();
    let started = worker_message::Message::Started(pb::Started {
        attempt_id: attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    });
    core.handle_in_round("w1", started, ts(NOW)).await.unwrap();
    let start = worker_message::Message::CleanupStart(pb::CleanupStart {
        attempt_id: attempt_id.clone(),
        rest: false,
    });
    let out = core.handle_in_round("w1", start, ts(NOW)).await.unwrap();
    let master_message::Message::CleanupGo(go) = message(&out[0]) else {
        panic!("expected CleanupGo: {out:?}")
    };
    assert!(go.go, "w1 let through");
    core.disconnected("w1", ts(NOW)).await.unwrap();
    core.tick(later(61)).await.unwrap();
    core.register(&register("w2", "i2", vec![]), later(62))
        .await
        .unwrap();
    let heartbeat = worker_message::Message::Heartbeat(pb::Heartbeat::default());
    core.handle_in_round("w2", heartbeat, later(100))
        .await
        .unwrap();
    core.tick(later(125)).await.unwrap();
    let moved = core.db.attempt(&attempt_id).await.unwrap().unwrap();
    assert_eq!((moved.worker_id.as_str(), moved.cleanup_moves), ("w2", 1));
    assert!(may_start(&mut core, ("w2", 1), &attempt_id, false).await);
}

#[tokio::test]
async fn a_moved_cleanups_barrier_lets_through_only_its_new_worker_and_a_rest_owed() {
    // Codex's review of B255: a worker told `Kill` was let through on the rest it was owed
    // nothing of, and one owed a rest was refused once the attempt had ended.
    let (mut core, attempt_id) = Box::pin(moved_away_from_w1()).await;
    core.register(&register("w2", "i2", vec![]), later(62))
        .await
        .unwrap();
    let heartbeat = worker_message::Message::Heartbeat(pb::Heartbeat::default());
    core.handle_in_round("w2", heartbeat, later(100))
        .await
        .unwrap();
    core.tick(later(125)).await.unwrap();
    // Moved to w2: its whole cleanup is w2's, not w1's.
    assert!(may_start(&mut core, ("w2", 1), &attempt_id, false).await);
    let (registered, _) = core
        .register(&register("w1", "i1", running(&attempt_id, 0)), later(127))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Kill)
    );
    assert!(
        !may_start(&mut core, ("w1", 0), &attempt_id, false).await,
        "w1 was told Kill"
    );
    // The moved cleanup run on w2 (a report of it not run doesn't end it: B304).
    let cleaned =
        finished_with_cleanup(&attempt_id, pb::AttemptStatus::Lost, pb::CleanupStatus::Ok);
    core.handle_in_round("w2", held(cleaned, 1), later(128))
        .await
        .unwrap();
    assert!(
        !may_start(&mut core, ("w2", 1), &attempt_id, false).await,
        "ended"
    );
    // w1 back with handles the master never got: the rest is its, the attempt ended or not.
    core.disconnected("w1", later(128)).await.unwrap();
    let (registered, _) = core
        .register(&register("w1", "i3", running(&attempt_id, 2)), later(128))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::CleanRest)
    );
    assert!(
        may_start(&mut core, ("w1", 0), &attempt_id, true).await,
        "the rest it owes"
    );
    assert!(
        !may_start(&mut core, ("w2", 1), &attempt_id, true).await,
        "w2 owes no rest"
    );
}

#[tokio::test]
async fn a_worker_back_with_handles_a_moved_cleanup_lacked_cleans_them_and_adds_its_result() {
    // B169: the move ran elsewhere without the handle the master never got.
    let (mut core, attempt_id) = Box::pin(moved_away_from_w1()).await;
    let (_, out) = core
        .register(&register("w2", "i2", vec![]), later(62))
        .await
        .unwrap();
    assert!(out.is_empty(), "{out:?}");
    // Alive past its first lease, when the moved cleanup is given to it.
    let heartbeat = worker_message::Message::Heartbeat(pb::Heartbeat::default());
    core.handle_in_round("w2", heartbeat, later(100))
        .await
        .unwrap();
    let out = core.tick(later(125)).await.unwrap();
    assert!(
        out.iter()
            .any(|o| o.worker_id == "w2"
                && matches!(message(o), master_message::Message::AssignTask(_))),
        "the moved cleanup goes to w2: {out:?}"
    );
    // The moved cleanup run on w2 (a report of it not run doesn't end it: B304).
    let cleaned =
        finished_with_cleanup(&attempt_id, pb::AttemptStatus::Lost, pb::CleanupStatus::Ok);
    core.handle_in_round("w2", held(cleaned, 1), later(126))
        .await
        .unwrap();
    let ended = core.db.attempt(&attempt_id).await.unwrap().unwrap();
    assert_eq!(ended.status, Some(schedr_model::AttemptStatus::Lost));
    // Nothing missing: nothing to clean there.
    let (registered, _) = core
        .register(&register("w1", "i1", running(&attempt_id, 0)), later(127))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Kill)
    );
    core.disconnected("w1", later(128)).await.unwrap();
    let (registered, _) = core
        .register(&register("w1", "i3", running(&attempt_id, 2)), later(128))
        .await
        .unwrap();
    assert_eq!(
        (
            registered.decisions[0].decision,
            registered.decisions[0].cleanup_from
        ),
        (i32::from(pb::AttemptDecision::CleanRest), 0)
    );
    let rest = finished_with_cleanup(
        &attempt_id,
        pb::AttemptStatus::Lost,
        pb::CleanupStatus::Failed,
    );
    core.handle_in_round("w1", rest, later(129)).await.unwrap();
    let run = core.db.run_tasks(&ended.run_id).await.unwrap().unwrap();
    let instance = run
        .instances
        .iter()
        .find(|i| i.id == ended.instance_id)
        .unwrap();
    assert_eq!(
        instance.cleanup_result,
        Some(schedr_model::CleanupResult::Failed),
        "the rest's failure is the instance's"
    );
    // Added once: sent again, or reported again in the journal, it changes nothing.
    assert!(
        !core
            .db
            .add_rest_cleanup(&attempt_id, &rest_end())
            .await
            .unwrap()
    );
    core.disconnected("w1", later(130)).await.unwrap();
    let journal = vec![pb::JournalEntry {
        attempt_id: attempt_id.clone(),
        state: pb::JournalState::Finished.into(),
        handles: 2,
    }];
    let (registered, _) = core
        .register(&register("w1", "i4", journal), later(130))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Kill)
    );
}

#[tokio::test]
async fn a_failed_rest_after_the_runs_success_makes_it_a_yellow_success() {
    // Decision 309 (Codex's review of B169): the run ended `success` before the worker it
    // moved from came back; its rest's failure doesn't change the run's state, it marks it.
    let mut core = with_dag_of(&anywhere_file()).await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let attempt_id = assign.attempt_id.clone();
    let started = worker_message::Message::Started(pb::Started {
        attempt_id: attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    });
    core.handle_in_round("w1", started, ts(NOW)).await.unwrap();
    // The task succeeded; w1 was cut off while it cleaned up.
    let ended = worker_message::Message::TaskEnded(pb::TaskEnded {
        result: Some(pb::Finished {
            attempt_id: attempt_id.clone(),
            status: pb::AttemptStatus::Success.into(),
            ..pb::Finished::default()
        }),
    });
    core.handle_in_round("w1", ended, ts(NOW)).await.unwrap();
    core.disconnected("w1", ts(NOW)).await.unwrap();
    core.tick(later(61)).await.unwrap();
    core.register(&register("w2", "i2", vec![]), later(62))
        .await
        .unwrap();
    let heartbeat = worker_message::Message::Heartbeat(pb::Heartbeat::default());
    core.handle_in_round("w2", heartbeat, later(100))
        .await
        .unwrap();
    core.tick(later(125)).await.unwrap();
    // The moved cleanup run on w2 (a report of it not run doesn't end it: B304).
    let moved = finished_with_cleanup(&attempt_id, pb::AttemptStatus::Lost, pb::CleanupStatus::Ok);
    core.handle_in_round("w2", held(moved, 1), later(126))
        .await
        .unwrap();
    core.tick(later(127)).await.unwrap();
    let attempt = core.db.attempt(&attempt_id).await.unwrap().unwrap();
    let run_id = attempt.run_id.clone();
    let db = core.db.clone();
    let state = || async {
        let run = db.run_record(&run_id).await.unwrap().unwrap();
        (run.state, run.late_failure)
    };
    assert_eq!(state().await, (schedr_model::RunState::Success, None));
    let (registered, _) = core
        .register(&register("w1", "i3", running(&attempt_id, 1)), later(128))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::CleanRest)
    );
    let mut rest = pb::Finished {
        attempt_id: attempt_id.clone(),
        status: pb::AttemptStatus::Lost.into(),
        cleanup: Some(pb::CleanupResult {
            status: pb::CleanupStatus::Failed.into(),
            tries: 1,
            rest: true,
            ..pb::CleanupResult::default()
        }),
        ..pb::Finished::default()
    };
    core.handle_in_round(
        "w1",
        worker_message::Message::Finished(rest.clone()),
        later(129),
    )
    .await
    .unwrap();
    assert_eq!(
        state().await,
        (
            schedr_model::RunState::Success,
            Some("late_cleanup_failed".to_owned())
        ),
        "still a success, marked"
    );
    // A rest said to be one never counts as the whole cleanup, even from the attempt's worker.
    rest.cleanup.as_mut().unwrap().status = pb::CleanupStatus::Ok.into();
    core.handle_in_round("w1", worker_message::Message::Finished(rest), later(130))
        .await
        .unwrap();
    assert_eq!(
        state().await.1.as_deref(),
        Some("late_cleanup_failed"),
        "added once"
    );
}

fn rest_end() -> schedr_db::attempts::CleanupEnd {
    schedr_db::attempts::CleanupEnd {
        result: schedr_model::CleanupResult::Ok,
        tries: 1,
        duration_ms: 1,
        error_kind: None,
        error_summary: None,
    }
}

#[tokio::test]
async fn deregistering_forgets_the_worker() {
    let mut core = with_dag().await;
    let bye = worker_message::Message::Deregister(pb::Deregister {});
    assert_eq!(core.handle_in_round("w1", bye, ts(NOW)).await.unwrap(), []);
    assert!(!core.is_live("w1"));
    assert!(core.dispatcher().workers().get("w1").is_none());
}

#[tokio::test]
async fn uploads_that_dont_read_are_bad_messages() {
    let mut core = core().await;
    let no_root = pb::ParseResult {
        root: None,
        ..upload("j")
    };
    assert_eq!(
        core.upload(no_root, ts(NOW)).await.unwrap_err().to_string(),
        "message from worker `w1`: a parse result without its root"
    );
    let mut bad = upload("j");
    bad.files[0].dag_json.push(b"{}".to_vec());
    assert!(matches!(
        core.upload(bad, ts(NOW)).await.unwrap_err(),
        CoreError::BadMessage { .. }
    ));
}

/// Decision 520 (agy's review of M5.2i14): a worker reporting another worker's attempt as its
/// running trigger, then its stop, frees nothing of the other worker's.
#[tokio::test]
async fn another_workers_attempt_reported_as_a_trigger_stays_its_own() {
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    let attempt = assign.attempt_id.clone();
    let holds = |core: &MasterCore| {
        core.dispatcher()
            .workers()
            .get("w1")
            .is_some_and(|w| w.attempts.contains(&attempt))
    };
    assert!(holds(&core));
    let mut w2 = register("w2", "i2", vec![]);
    w2.running_triggers = vec![attempt.clone()];
    core.register(&w2, ts(NOW)).await.unwrap();
    let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        instance_id: attempt.clone(),
        ..pb::TriggerStopped::default()
    });
    core.handle_in_round("w2", stopped, ts(NOW)).await.unwrap();
    assert!(holds(&core), "w2 freed w1's slot");
    assert!(
        !core
            .dispatcher()
            .workers()
            .get("w2")
            .is_some_and(|w| w.wait_steps.contains(&attempt)),
        "w2 keeps a slot for it"
    );
}

/// Decision 520: a worker uploads a parse only of the code it reported (or a job it was given):
/// another worker's, or a hash it never reported, would define DAGs for code it doesn't hold.
#[tokio::test]
async fn a_parse_upload_of_code_the_worker_didnt_report_is_refused() {
    let mut core = with_dag().await;
    let stranger = pb::ParseResult {
        worker_id: "w9".to_owned(),
        ..upload("j")
    };
    let refused = core
        .upload(stranger, ts(NOW))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        refused.contains("it didn't report and wasn't given"),
        "{refused}"
    );
    let forged = pb::ParseResult {
        root: Some(root("h-forged")),
        ..upload("j")
    };
    assert!(matches!(
        core.upload(forged, ts(NOW)).await.unwrap_err(),
        CoreError::BadMessage { .. }
    ));
    // Its own reported code, again (a retry whose acknowledgement was lost): taken.
    core.upload(upload("j"), ts(NOW)).await.unwrap();
}

#[tokio::test]
async fn a_cancel_missed_while_away_is_sent_again_on_reconnect() {
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let started = worker_message::Message::Started(pb::Started {
        attempt_id: assign.attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    });
    core.handle_in_round("w1", started, ts(NOW)).await.unwrap();
    core.disconnected("w1", ts(NOW)).await.unwrap();
    let runs = core
        .db
        .dag_runs(&DagId::new("sync").unwrap(), None, 1)
        .await
        .unwrap();
    let cancel = schedr_model::commands::Command::CancelRun {
        run_id: runs[0].id.clone(),
    };
    core.db
        .insert_command(&cancel, "anna", ts(NOW))
        .await
        .unwrap();
    core.tick(later(1)).await.unwrap();
    let journal = vec![pb::JournalEntry {
        handles: 0,
        attempt_id: assign.attempt_id.clone(),
        state: pb::JournalState::Running.into(),
    }];
    let (registered, out) = core
        .register(&register("w1", "i1", journal), later(2))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Continue)
    );
    let cancels: Vec<&str> = out
        .iter()
        .filter_map(|o| match message(o) {
            master_message::Message::CancelAttempt(c) => Some(c.attempt_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(cancels, [assign.attempt_id.as_str()]);
}

/// The assign messages among `out`, by task.
fn assigned_tasks(out: &[Outgoing]) -> Vec<&str> {
    out.iter()
        .filter_map(|o| match message(o) {
            master_message::Message::AssignTask(a) => Some(a.task_id.as_str()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn an_assign_parts_reads_made_before_the_lock_dont_assign_what_changed_since() {
    // M5.2cA: the assign part reads before taking the core lock; a task cancelled between the
    // reads and the claim isn't assigned, and its worker's slot stays free for the next.
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let mut out = Vec::new();
    for part in [
        RoundPart::Commands,
        RoundPart::Scheduler,
        RoundPart::Prepare,
    ] {
        core.round_part(part, ts(NOW), &mut out).await.unwrap();
    }
    let reads = crate::dispatch::AssignReads::read(&core.db, ts(NOW), 10)
        .await
        .unwrap();
    let runs = core
        .db
        .dag_runs(&DagId::new("sync").unwrap(), None, 1)
        .await
        .unwrap();
    let cancel = schedr_model::commands::Command::CancelTask {
        run_id: runs[0].id.clone(),
        task_id: schedr_model::TaskId::new("extract").unwrap(),
        map_index: None,
    };
    core.db
        .insert_command(&cancel, "anna", ts(NOW))
        .await
        .unwrap();
    core.round_part(RoundPart::Commands, ts(NOW), &mut out)
        .await
        .unwrap();
    core.give_assign_reads(reads);
    let mut assigned = Vec::new();
    core.round_part(RoundPart::Assign, ts(NOW), &mut assigned)
        .await
        .unwrap();
    assert_eq!(assigned_tasks(&assigned), Vec::<&str>::new());
    // The slot it was picked for is given back.
    let w1 = core.dispatcher().workers().get("w1").unwrap();
    assert_eq!(w1.free_slots(), 2);
    // And the next run's task is assigned as usual.
    trigger(&mut core).await;
    let out = core.tick(later(1)).await.unwrap();
    assert_eq!(assigned_tasks(&out), ["extract"]);
}

#[tokio::test]
async fn a_task_cancelled_while_its_worker_is_away_is_cancelled_on_reconnect() {
    // B43: a `CancelTask` (not the run's) missed while away is sent again too.
    let mut core = with_dag().await;
    let attempt = started_attempt(&mut core).await;
    core.disconnected("w1", ts(NOW)).await.unwrap();
    let runs = core
        .db
        .dag_runs(&DagId::new("sync").unwrap(), None, 1)
        .await
        .unwrap();
    let cancel = schedr_model::commands::Command::CancelTask {
        run_id: runs[0].id.clone(),
        task_id: schedr_model::TaskId::new("extract").unwrap(),
        map_index: None,
    };
    core.db
        .insert_command(&cancel, "anna", ts(NOW))
        .await
        .unwrap();
    core.tick(later(1)).await.unwrap();
    let journal = vec![pb::JournalEntry {
        handles: 0,
        attempt_id: attempt.clone(),
        state: pb::JournalState::Running.into(),
    }];
    let (_, out) = core
        .register(&register("w1", "i1", journal), later(2))
        .await
        .unwrap();
    let cancels: Vec<&str> = out
        .iter()
        .filter_map(|o| match message(o) {
            master_message::Message::CancelAttempt(c) => Some(c.attempt_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(cancels, [attempt.as_str()]);
}

#[tokio::test]
async fn an_attempt_running_on_reconnect_whose_start_was_lost_is_not_assigned_again() {
    // B50: `Started` lost with the stream; the journal says it runs, so it has started.
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    core.disconnected("w1", later(1)).await.unwrap();
    let journal = vec![pb::JournalEntry {
        handles: 0,
        attempt_id: assign.attempt_id.clone(),
        state: pb::JournalState::Running.into(),
    }];
    core.register(&register("w1", "i1", journal), later(2))
        .await
        .unwrap();
    let out = core.tick(later(30)).await.unwrap();
    let attempt = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!(attempt.status, None, "still running, not expired");
    assert!(attempt.started);
    assert!(
        !out.iter()
            .any(|o| matches!(message(o), master_message::Message::AssignTask(_))),
        "{out:?}"
    );
}

#[tokio::test]
async fn a_start_or_result_that_couldnt_be_stored_keeps_the_attempt_from_being_taken_back() {
    // The worker runs it: a failed write of its `Started` (or `Finished`) mustn't let the
    // attempt expire as never started and run again elsewhere.
    for result in [false, true] {
        let mut core = with_dag().await;
        trigger(&mut core).await;
        let out = core.tick(ts(NOW)).await.unwrap();
        let master_message::Message::AssignTask(assign) = message(&out[0]) else {
            panic!("expected AssignTask")
        };
        let id = assign.attempt_id.clone();
        let reported = if result {
            worker_message::Message::Finished(pb::Finished {
                attempt_id: id.clone(),
                status: pb::AttemptStatus::Success.into(),
                ..pb::Finished::default()
            })
        } else {
            worker_message::Message::Started(pb::Started {
                attempt_id: id.clone(),
                start_method: pb::StartMethod::Spawn.into(),
                ..pb::Started::default()
            })
        };
        // As the stream's reader records it on arrival.
        core.arrivals().start_arrived("w1", &hold(&id));
        core.db.fail_write(1);
        assert!(
            core.handle_in_round("w1", reported, later(1))
                .await
                .is_err()
        );
        core.db.count_writes();
        let out = core.tick(later(30)).await.unwrap();
        let attempt = core.db.attempt(&id).await.unwrap().unwrap();
        assert_eq!(attempt.status, None, "taken back (result: {result})");
        assert!(
            !out.iter()
                .any(|o| matches!(message(o), master_message::Message::AssignTask(_))),
            "{out:?}"
        );
    }
}

async fn registry_state(core: &MasterCore, worker: &str) -> (WorkerState, Option<Timestamp>) {
    let record = core
        .db
        .workers()
        .await
        .unwrap()
        .into_iter()
        .find(|w| w.id == worker)
        .unwrap();
    (record.state, record.offline_at)
}

async fn started_attempt(core: &mut MasterCore) -> String {
    trigger(core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let started = worker_message::Message::Started(pb::Started {
        attempt_id: assign.attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    });
    core.handle_in_round("w1", started, ts(NOW)).await.unwrap();
    assign.attempt_id.clone()
}

#[tokio::test]
async fn the_registry_follows_a_worker_through_its_states_and_keeps_it_when_lost() {
    let mut core = with_dag().await;
    assert_eq!(
        registry_state(&core, "w1").await,
        (WorkerState::Active, None)
    );
    let draining = worker_message::Message::Draining(pb::Draining {});
    core.handle_in_round("w1", draining, later(1))
        .await
        .unwrap();
    assert_eq!(registry_state(&core, "w1").await.0, WorkerState::Draining);
    core.disconnected("w1", later(2)).await.unwrap();
    assert_eq!(
        registry_state(&core, "w1").await.0,
        WorkerState::Disconnected
    );
    core.tick(later(70)).await.unwrap();
    assert_eq!(
        registry_state(&core, "w1").await,
        (WorkerState::Lost, Some(later(70)))
    );
}

#[tokio::test]
async fn a_deregistered_worker_stays_listed_as_offline() {
    let mut core = with_dag().await;
    let bye = worker_message::Message::Deregister(pb::Deregister {});
    core.handle_in_round("w1", bye, later(3)).await.unwrap();
    assert_eq!(
        registry_state(&core, "w1").await,
        (WorkerState::Offline, Some(later(3)))
    );
}

#[tokio::test]
async fn signs_of_life_are_written_at_most_once_per_heartbeat_interval() {
    // Written off the core's lock (decision note 64): read once its writer has flushed.
    async fn seen(core: &mut MasterCore) -> Timestamp {
        core.registry_flushed().await;
        core.db.workers().await.unwrap()[0].last_heartbeat_at
    }
    let mut core = with_dag().await;
    let heartbeat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    core.handle_in_round("w1", heartbeat(), later(5))
        .await
        .unwrap();
    assert_eq!(seen(&mut core).await, ts(NOW));
    core.handle_in_round("w1", heartbeat(), later(10))
        .await
        .unwrap();
    assert_eq!(seen(&mut core).await, later(10));
}

#[tokio::test]
async fn a_new_incarnation_ends_the_started_attempts_it_doesnt_report() {
    // Once the old incarnation's lease (60 s) from the registration is over (decision 443,
    // B230): its process may run them until then.
    let mut core = with_dag().await;
    let attempt = started_attempt(&mut core).await;
    core.disconnected("w1", later(1)).await.unwrap();
    core.register(&register("w1", "i2", vec![]), later(5))
        .await
        .unwrap();
    assert!(core.is_live("w1"));
    core.tick(later(64)).await.unwrap();
    let open = core.db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(open.status, None, "held within the old lease");
    core.tick(later(65)).await.unwrap();
    let ended = core.db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(ended.status, Some(schedr_model::AttemptStatus::Lost));
}

#[tokio::test]
async fn an_old_incarnation_reporting_a_held_attempt_keeps_it() {
    // Grok's review of decision 443: the old process registering again with the attempt in
    // its journal is told to continue; the hold mustn't end it a lease later.
    let mut core = with_dag().await;
    let attempt = started_attempt(&mut core).await;
    core.disconnected("w1", later(1)).await.unwrap();
    core.register(&register("w1", "i2", vec![]), later(5))
        .await
        .unwrap();
    core.disconnected("w1", later(8)).await.unwrap();
    let journal = running(&attempt, 0);
    let (registered, _) = core
        .register(&register("w1", "i1", journal), later(10))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Continue)
    );
    // Neither when the first hold would have run out, nor a lease after the master next
    // looks (the mark is cleared, not only forgotten in memory).
    let heartbeat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    for at in [65, 66, 130] {
        // Alive throughout: its heartbeats keep it from being lost.
        core.handle_in_round("w1", heartbeat(), later(at))
            .await
            .unwrap();
        core.tick(later(at)).await.unwrap();
        let open = core.db.attempt(&attempt).await.unwrap().unwrap();
        assert_eq!(open.status, None, "ended at {at} s");
    }
}

#[tokio::test]
async fn another_workers_journal_leaves_a_held_attempt_held() {
    // Grok's review of decision 443: a journal naming another worker's attempt (told to kill
    // it) cleared that worker's hold, and the attempt was never ended.
    let mut core = with_dag().await;
    let attempt = started_attempt(&mut core).await;
    core.disconnected("w1", later(1)).await.unwrap();
    core.register(&register("w1", "i2", vec![]), later(5))
        .await
        .unwrap();
    let (registered, _) = core
        .register(&register("w2", "i1", running(&attempt, 0)), later(6))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Kill)
    );
    let heartbeat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    for at in [30, 60, 65] {
        core.handle_in_round("w1", heartbeat(), later(at))
            .await
            .unwrap();
        core.handle_in_round("w2", heartbeat(), later(at))
            .await
            .unwrap();
    }
    core.tick(later(65)).await.unwrap();
    assert_eq!(
        core.db.attempt(&attempt).await.unwrap().unwrap().status,
        Some(schedr_model::AttemptStatus::Lost),
        "w2's journal cleared w1's hold"
    );
}

#[tokio::test]
async fn a_replaced_incarnations_hold_survives_a_master_restart() {
    // Decision 443: the mark is stored; a restarted master holds it a whole lease from when
    // it first sees it, then ends it.
    let mut first = with_dag().await;
    let attempt = started_attempt(&mut first).await;
    first.disconnected("w1", later(1)).await.unwrap();
    first
        .register(&register("w1", "i2", vec![]), later(5))
        .await
        .unwrap();
    let db = first.db.clone();
    let mut restarted = MasterCore::new(db.clone(), Settings::default());
    restarted.restore(later(30)).await.unwrap();
    restarted.tick(later(30)).await.unwrap();
    restarted.tick(later(89)).await.unwrap();
    assert_eq!(db.attempt(&attempt).await.unwrap().unwrap().status, None);
    restarted.tick(later(90)).await.unwrap();
    assert_eq!(
        db.attempt(&attempt).await.unwrap().unwrap().status,
        Some(schedr_model::AttemptStatus::Lost)
    );
}

#[tokio::test]
async fn a_reconnect_of_the_same_incarnation_keeps_its_attempts() {
    let mut core = with_dag().await;
    let attempt = started_attempt(&mut core).await;
    core.disconnected("w1", later(1)).await.unwrap();
    core.register(&register("w1", "i1", vec![]), later(5))
        .await
        .unwrap();
    let open = core.db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(open.status, None);
}

#[tokio::test]
async fn a_register_held_on_its_way_is_refused_and_takes_nothing_back() {
    // B302: after a disconnect, an older connection's `Register` was accepted, its journal taken
    // as the whole truth: an attempt the worker had started since, its `Started` lost, was taken
    // back and run again elsewhere.
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    core.disconnected("w1", later(1)).await.unwrap();
    let stale = pb::Register {
        connection: 0,
        ..register("w1", "i1", vec![])
    };
    let error = core.register(&stale, later(2)).await.unwrap_err();
    assert!(error.to_string().contains("no newer than"), "{error}");
    core.tick(later(3)).await.unwrap();
    let open = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!(open.status, None, "taken back by a stale journal");
    core.register(&register("w1", "i1", vec![]), later(4))
        .await
        .unwrap();
}

/// Decision 525: within an incarnation a higher number replaces, an equal or lower one is refused,
/// live or not; another incarnation is judged as before.
#[tokio::test]
async fn a_connections_number_decides_who_registers() {
    let mut core = core().await;
    let numbered = |incarnation: &str, connection| pb::Register {
        connection,
        ..register("w1", incarnation, vec![])
    };
    core.register(&numbered("i1", 5), ts(NOW)).await.unwrap();
    // Live: a higher one replaces it; an equal or lower one is refused.
    for refused in [5, 4, 0] {
        let error = core
            .register(&numbered("i1", refused), ts(NOW))
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("no newer than"),
            "{refused}: {error}"
        );
    }
    assert!(core.replaces(&numbered("i1", 6)));
    core.register(&numbered("i1", 6), ts(NOW)).await.unwrap();
    // Not live: still refused below what was registered.
    core.disconnected("w1", later(1)).await.unwrap();
    assert!(core.register(&numbered("i1", 6), later(2)).await.is_err());
    // A new incarnation counts from 1, refused only while the old one's stream lives.
    core.register(&numbered("i2", 1), later(3)).await.unwrap();
    assert!(!core.replaces(&numbered("i3", 9)));
    // A restarted master learns the number from the first it sees.
    let mut restarted = MasterCore::new(core.db.clone(), Settings::default());
    restarted.restore(later(4)).await.unwrap();
    restarted
        .register(&numbered("i2", 2), later(5))
        .await
        .unwrap();
    assert!(
        restarted
            .register(&numbered("i2", 2), later(6))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_new_incarnation_leaves_unstarted_attempts_to_expire() {
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    core.disconnected("w1", later(1)).await.unwrap();
    core.register(&register("w1", "i2", vec![]), later(2))
        .await
        .unwrap();
    let open = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!(open.status, None);
}

#[tokio::test]
async fn a_restarted_master_restores_workers_and_counts_their_lease_from_its_start() {
    // Decision 444 (B231): from its start plus the time a deposed leader may still answer
    // them (20 s by default), then the 60 s lease.
    let mut first = with_dag().await;
    let attempt = started_attempt(&mut first).await;
    let db = first.db.clone();
    let mut restarted = MasterCore::new(db.clone(), Settings::default());
    assert_eq!(restarted.restore(later(100)).await.unwrap(), 1);
    assert!(!restarted.is_live("w1"));
    assert_eq!(
        registry_state(&restarted, "w1").await.0,
        WorkerState::Disconnected
    );
    restarted.tick(later(180)).await.unwrap();
    assert_eq!(db.attempt(&attempt).await.unwrap().unwrap().status, None);
    restarted.tick(later(181)).await.unwrap();
    assert_eq!(
        db.attempt(&attempt).await.unwrap().unwrap().status,
        Some(schedr_model::AttemptStatus::Lost)
    );
    assert_eq!(registry_state(&restarted, "w1").await.0, WorkerState::Lost);
    let mut again = MasterCore::new(db, Settings::default());
    assert_eq!(
        again.restore(later(200)).await.unwrap(),
        0,
        "lost workers stay lost"
    );
}

/// F14: an attempt whose `Started` the old master never stored isn't taken back while its
/// worker has the fresh lease a restart gives it: it may have finished there, and its journal
/// comes when it registers. Its lease run out, it ends as a lost worker's does.
#[tokio::test]
async fn a_restarted_master_takes_back_no_assignment_within_its_workers_lease() {
    let mut first = with_dag().await;
    trigger(&mut first).await;
    let out = first.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let db = first.db.clone();
    let mut restarted = MasterCore::new(db.clone(), Settings::default());
    restarted.restore(later(100)).await.unwrap();
    // The lease from the restart plus the takeover wait (decision 444).
    for at in [100, 130, 160, 180] {
        restarted.tick(later(at)).await.unwrap();
        let open = db.attempt(&assign.attempt_id).await.unwrap().unwrap();
        assert_eq!(open.status, None, "taken back at {at} s");
    }
    // Then its worker is lost, and with nothing heard of its stream since the restart the
    // attempt may have started there: `lost` (B240).
    restarted.tick(later(181)).await.unwrap();
    let ended = db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!(ended.status, Some(schedr_model::AttemptStatus::Lost));
}

/// F14: nor while its worker is disconnected within its lease: it may come back with the
/// attempt in its journal.
#[tokio::test]
async fn no_assignment_is_taken_back_from_a_disconnected_worker_within_its_lease() {
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    // Seen at 50 s, then gone: its lease runs to 110 s; no start deadline takes it back first.
    let heartbeat = worker_message::Message::Heartbeat(pb::Heartbeat::default());
    core.handle_in_round("w1", heartbeat, later(50))
        .await
        .unwrap();
    core.disconnected("w1", later(50)).await.unwrap();
    for at in [61, 100, 110] {
        core.tick(later(at)).await.unwrap();
        let open = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
        assert_eq!(open.status, None, "taken back at {at} s");
    }
}

#[tokio::test]
async fn a_registration_that_fails_half_way_leaves_no_live_stream() {
    let mut core = core().await;
    let schedr_db::database::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!()
    };
    sqlx::query("DROP TABLE workers")
        .execute(pool)
        .await
        .unwrap();
    assert!(
        core.register(&register("w1", "i1", vec![]), ts(NOW))
            .await
            .is_err()
    );
    assert!(
        !core.is_live("w1"),
        "the next registration must not be refused"
    );
}

#[tokio::test]
async fn tasks_go_to_the_worker_with_the_newest_code_until_it_leaves() {
    let mut core = with_dag().await;
    let w1 = core.dispatcher().workers().get("w1").unwrap();
    assert_eq!(w1.version, Some(SchedrVersion::new(1, 0)));
    assert_eq!(w1.roots.get("etl").map(String::as_str), Some("h1"));
    let mut newer = register("w2", "i1", vec![]);
    newer.roots = vec![root("h2")];
    let (_, outgoing) = core.register(&newer, later(60)).await.unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    let parsed = pb::ParseResult {
        worker_id: "w2".to_owned(),
        root: Some(root("h2")),
        ..upload(&job.parse_job_id)
    };
    core.upload(parsed, later(60)).await.unwrap();
    trigger(&mut core).await;
    let out = core.tick(later(60)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    assert_eq!(
        (
            out[0].worker_id.as_str(),
            assign.expected_code_hash.as_str()
        ),
        ("w2", "h2")
    );
    // w2 leaves (its attempt is lost, no retries left): the next run's task goes to w1, on h1.
    let bye = worker_message::Message::Deregister(pb::Deregister {});
    core.handle_in_round("w2", bye, later(61)).await.unwrap();
    trigger(&mut core).await;
    let out = core.tick(later(62)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    assert_eq!(
        (
            out[0].worker_id.as_str(),
            assign.expected_code_hash.as_str()
        ),
        ("w1", "h1")
    );
}

/// B235: the agent drops a parse job's result when its stream goes, so a worker registering
/// again gets the job it held, not a wait for the job's timeout (ten minutes by default).
#[tokio::test]
async fn a_worker_registering_again_gets_the_parse_job_it_held_again() {
    let mut core = core().await;
    let (_, first) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(held) = message(&first[0]) else {
        panic!("expected AssignParse, got {first:?}")
    };
    core.disconnected("w1", later(1)).await.unwrap();
    let (_, again) = core
        .register(&register("w1", "i1", vec![]), later(1))
        .await
        .unwrap();
    let assigned: Vec<_> = again
        .iter()
        .filter_map(|o| match message(o) {
            master_message::Message::AssignParse(job) => Some(job.parse_job_id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        assigned,
        std::slice::from_ref(&held.parse_job_id),
        "{again:?}"
    );
}

/// B235: a worker that said it drains, its stream gone before it deregistered, registering
/// again gets its job once (resuming and registering each handed it out).
#[tokio::test]
async fn a_worker_that_said_it_drains_registering_again_gets_its_job_once() {
    let mut core = core().await;
    core.register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let draining = worker_message::Message::Draining(pb::Draining {});
    core.handle_in_round("w1", draining, ts(NOW)).await.unwrap();
    core.disconnected("w1", later(1)).await.unwrap();
    let (_, again) = core
        .register(&register("w1", "i1", vec![]), later(1))
        .await
        .unwrap();
    let assigned = again
        .iter()
        .filter(|o| matches!(message(o), master_message::Message::AssignParse(_)))
        .count();
    assert_eq!(assigned, 1, "{again:?}");
}

#[tokio::test]
async fn a_drained_worker_stays_drained_when_it_registers_again() {
    let mut core = with_dag().await;
    core.db.set_worker_drained("w1", true).await.unwrap();
    core.disconnected("w1", later(1)).await.unwrap();
    core.register(&register("w1", "i2", vec![]), later(1))
        .await
        .unwrap();
    assert!(core.dispatcher().workers().get("w1").unwrap().drained);
    trigger(&mut core).await;
    let out = core.tick(later(2)).await.unwrap();
    assert!(
        !out.iter()
            .any(|o| matches!(message(o), master_message::Message::AssignTask(_))),
        "{out:?}"
    );
}

#[tokio::test]
async fn a_worker_saying_it_drains_hands_its_parse_jobs_over() {
    let mut core = core().await;
    core.register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    core.register(&register("w2", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let draining = worker_message::Message::Draining(pb::Draining {});
    let out = core.handle_in_round("w1", draining, ts(NOW)).await.unwrap();
    let master_message::Message::AssignParse(job) = message(&out[0]) else {
        panic!("expected AssignParse, got {out:?}")
    };
    assert_eq!(out[0].worker_id, "w2");
    assert_eq!(job.root.as_ref().unwrap().content_hash, "h1");
}

#[test]
fn arrivals_keep_the_latest_per_worker_until_forgotten() {
    let arrivals = Arrivals::default();
    let at = |s: &str| -> Timestamp { s.parse().unwrap() };
    assert_eq!(arrivals.last("w1"), None);
    arrivals.arrived("w1", at("2026-10-23T08:00:10Z"));
    // A message read later can't carry an earlier time back.
    arrivals.arrived("w1", at("2026-10-23T08:00:05Z"));
    arrivals.clone().arrived("w2", at("2026-10-23T08:00:20Z"));
    assert_eq!(arrivals.last("w1"), Some(at("2026-10-23T08:00:10Z")));
    assert_eq!(arrivals.last("w2"), Some(at("2026-10-23T08:00:20Z")));
    arrivals.forget("w1");
    assert_eq!(arrivals.last("w1"), None);
    assert_eq!(arrivals.last("w2"), Some(at("2026-10-23T08:00:20Z")));
}

#[test]
fn arrivals_hold_an_arrived_start_until_it_is_handled() {
    let arrivals = Arrivals::default();
    assert!(!arrivals.start_waiting(&hold("a1")));
    arrivals.clone().start_arrived("w1", &hold("a1"));
    assert!(arrivals.start_waiting(&hold("a1")));
    assert!(!arrivals.start_waiting(&hold("a2")));
    arrivals.start_handled("w1", &hold("a1"));
    assert!(!arrivals.start_waiting(&hold("a1")));
    // A worker forgotten (lost, gone) takes its waiting starts with it.
    arrivals.start_arrived("w1", &hold("a3"));
    arrivals.start_arrived("w2", &hold("a4"));
    arrivals.forget("w1");
    assert!(!arrivals.start_waiting(&hold("a3")));
    assert!(arrivals.start_waiting(&hold("a4")));
    // Handled twice (a `Started`, then its `Finished`): nothing left, nothing wrong.
    arrivals.start_handled("w1", &hold("a1"));
    assert!(!arrivals.start_waiting(&hold("a1")));
    // Another worker's message stands for nothing of w1's, and clears nothing of it (decision
    // 520, agy's review of M5.2i14).
    arrivals.start_arrived("w1", &hold("a5"));
    arrivals.start_arrived("w2", &hold("a5"));
    arrivals.start_handled("w2", &hold("a5"));
    assert!(
        arrivals.start_waiting(&hold("a5")),
        "w2's handling cleared w1's start"
    );
    arrivals.forget_starts("w2");
    assert!(arrivals.start_waiting(&hold("a5")));
}

#[tokio::test]
async fn a_partial_tick_returns_its_messages_with_the_result() {
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let (out, result) = core.tick_partial(ts(NOW)).await;
    assert!(result.is_ok(), "{result:?}");
    assert!(
        matches!(message(&out[0]), master_message::Message::AssignTask(_)),
        "{out:?}"
    );
}

/// The fault-injection harness's scenarios at the core's level (decision 98).
mod faults {
    use super::*;
    use crate::dispatch::Dispatcher;
    use crate::faults::{Scenario, fail_each_write};

    /// `w1` runs `extract`, then goes silent: the tick after its lease runs out forgets it
    /// (`Core::forget`: its state stored, its attempts ended, its connection dropped).
    struct LeaseRunsOut {
        core: MasterCore,
        run_id: String,
    }

    impl Scenario for LeaseRunsOut {
        async fn setup() -> Self {
            let mut core = with_dag().await;
            trigger(&mut core).await;
            let out = core.tick(ts(NOW)).await.unwrap();
            let master_message::Message::AssignTask(assign) = message(&out[0]) else {
                panic!("expected AssignTask, got {out:?}")
            };
            let started = worker_message::Message::Started(pb::Started {
                attempt_id: assign.attempt_id.clone(),
                start_method: pb::StartMethod::Spawn.into(),
                ..pb::Started::default()
            });
            core.handle_in_round("w1", started, ts(NOW)).await.unwrap();
            let run_id = assign.run.as_ref().unwrap().run_id.clone();
            Self { core, run_id }
        }
        async fn run(&mut self) {
            let lease = SignedDuration::try_from(self.core.settings.lease_timeout).unwrap();
            let after = ts(NOW)
                .checked_add(lease)
                .unwrap()
                .checked_add(SignedDuration::from_secs(1))
                .unwrap();
            let _ = self.core.tick(after).await;
        }
        /// The next tick after the lease again: a worker its failure left behind is forgotten.
        async fn recover(&mut self) {
            let lease = SignedDuration::try_from(self.core.settings.lease_timeout).unwrap();
            let later = ts(NOW)
                .checked_add(lease * 2)
                .unwrap()
                .checked_add(SignedDuration::from_secs(2))
                .unwrap();
            let _ = self.core.tick(later).await;
        }
        fn db(&self) -> &Database {
            &self.core.db
        }
        fn run_id(&self) -> &str {
            &self.run_id
        }
        fn dispatcher(&self) -> &Dispatcher {
            &self.core.dispatcher
        }
        /// After the next round, `w1` is forgotten for good: stored lost, its connection gone
        /// (B42: a failure must be retried, not left; a worker stored active keeps its
        /// connection until then, or nothing would retry it).
        async fn extra(&self) -> Vec<String> {
            let workers = self.core.db.workers().await.unwrap();
            let mut found: Vec<String> = workers
                .iter()
                .filter(|w| !matches!(w.state, WorkerState::Lost | WorkerState::Offline))
                .filter(|w| !self.core.connections.contains_key(&w.id))
                .map(|w| {
                    format!(
                        "worker `{}` stored {:?} with no connection left",
                        w.id, w.state
                    )
                })
                .collect();
            let w1 = workers.iter().find(|w| w.id == "w1").unwrap();
            let connected = self.core.connections.contains_key("w1");
            if w1.state != WorkerState::Lost || connected {
                found.push(format!(
                    "`w1` not forgotten after the next round: {:?}, connected {connected}",
                    w1.state
                ));
            }
            found
        }
    }

    /// `w1`'s turn (M4B.3, M4B.4): its `Started` as a group, then its `Finished` as another;
    /// a group that fails is redone message by message, as the hub does.
    struct TurnOfGroups {
        core: MasterCore,
        run_id: String,
        attempt_id: String,
        failed: Vec<crate::core::Group>,
    }

    impl Scenario for TurnOfGroups {
        async fn setup() -> Self {
            let mut core = with_dag().await;
            trigger(&mut core).await;
            let out = core.tick(ts(NOW)).await.unwrap();
            let master_message::Message::AssignTask(assign) = message(&out[0]) else {
                panic!("expected AssignTask, got {out:?}")
            };
            let run_id = assign.run.as_ref().unwrap().run_id.clone();
            Self {
                core,
                run_id,
                attempt_id: assign.attempt_id.clone(),
                failed: Vec::new(),
            }
        }
        async fn run(&mut self) {
            let started = crate::core::Group {
                started: vec![pb::Started {
                    attempt_id: self.attempt_id.clone(),
                    start_method: pb::StartMethod::Spawn.into(),
                    ..pb::Started::default()
                }],
                finished: Vec::new(),
            };
            let finished = crate::core::Group {
                started: Vec::new(),
                finished: vec![pb::Finished {
                    attempt_id: self.attempt_id.clone(),
                    status: pb::AttemptStatus::Success.into(),
                    ..pb::Finished::default()
                }],
            };
            for group in [started, finished] {
                if !self.failed.is_empty() {
                    // Behind a failed group: carried, as the hub does.
                    self.failed.push(group);
                    continue;
                }
                if let Err(group) = self.core.handle_group("w1", group, ts(NOW)).await {
                    self.failed.push(group);
                }
            }
        }
        /// The failed groups' messages, one by one, as the hub redoes them.
        async fn recover(&mut self) {
            for group in std::mem::take(&mut self.failed) {
                for message in group.into_messages() {
                    let _ = self.core.handle_in_round("w1", message, ts(NOW)).await;
                }
            }
        }
        fn db(&self) -> &Database {
            &self.core.db
        }
        fn run_id(&self) -> &str {
            &self.run_id
        }
        fn dispatcher(&self) -> &Dispatcher {
            &self.core.dispatcher
        }
        /// Redone, the attempt is stored ended, whichever write failed.
        async fn extra(&self) -> Vec<String> {
            let attempt = self.core.db.attempt(&self.attempt_id).await.unwrap();
            match attempt.and_then(|a| a.status) {
                Some(_) => Vec::new(),
                None => vec![format!("attempt `{}` left open", self.attempt_id)],
            }
        }
    }

    #[tokio::test]
    async fn a_turns_groups_leave_nothing_half_done_whichever_write_fails() {
        // Decision 98 for M4B.3 and M4B.4's group paths.
        let (writes, found) = Box::pin(fail_each_write::<TurnOfGroups>()).await;
        assert!(found.is_empty(), "{writes} writes:\n{}", found.join("\n"));
    }

    #[tokio::test]
    async fn a_lease_running_out_leaves_nothing_half_done_whichever_write_fails() {
        let (writes, found) = Box::pin(fail_each_write::<LeaseRunsOut>()).await;
        assert!(found.is_empty(), "{writes} writes:\n{}", found.join("\n"));
    }

    /// A Parcels trigger's pass (agy's second review of M5.5d2): a first Parcel's run
    /// started, two more Parcels arrive; the pass starts a run for each, each copy held for
    /// its run, in one transaction.
    struct ParcelsTriggered {
        core: MasterCore,
        run_id: String,
    }

    impl Scenario for ParcelsTriggered {
        async fn setup() -> Self {
            let mut core = with_dag_of(&parcels_file()).await;
            let sync = DagId::new("sync").unwrap();
            core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
            parcel_arrives(&core, "0193a000-0000-7000-8000-000000000001", later(2)).await;
            core.tick(later(3)).await.unwrap();
            let run_id = core.db.dag_runs(&sync, None, 5).await.unwrap()[0]
                .id
                .clone();
            parcel_arrives(&core, "0193a000-0000-7000-8000-000000000002", later(4)).await;
            parcel_arrives(&core, "0193a000-0000-7000-8000-000000000003", later(4)).await;
            Self { core, run_id }
        }
        async fn run(&mut self) {
            let _ = self.core.tick(later(5)).await;
        }
        async fn recover(&mut self) {
            let _ = self.core.tick(later(6)).await;
        }
        fn db(&self) -> &Database {
            &self.core.db
        }
        fn run_id(&self) -> &str {
            &self.run_id
        }
        fn dispatcher(&self) -> &Dispatcher {
            &self.core.dispatcher
        }
        /// A run a Parcel, each copy held for a run that exists, no run without its copy.
        async fn extra(&self) -> Vec<String> {
            let schedr_db::database::Pool::Sqlite(pool) = self.core.db.pool() else {
                unreachable!()
            };
            let mut found = Vec::new();
            let runs = sync_runs(&self.core).await.len();
            if runs != 3 {
                found.push(format!("{runs} runs for 3 Parcels"));
            }
            let held: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM parcel_copies c JOIN runs r ON r.id = c.held_run \
                 WHERE c.state = 'held'",
            )
            .fetch_one(pool)
            .await
            .unwrap();
            if held != 3 {
                found.push(format!("{held} copies held for runs, not 3"));
            }
            found
        }
    }

    #[tokio::test]
    async fn a_parcels_trigger_pass_leaves_nothing_half_done_whichever_write_fails() {
        let (writes, found) = Box::pin(fail_each_write::<ParcelsTriggered>()).await;
        assert!(found.is_empty(), "{writes} writes:\n{}", found.join("\n"));
    }
}

#[tokio::test]
async fn a_code_switch_rolled_back_is_recorded_when_the_worker_reports_it_again() {
    // B91: discovery kept a rolled-back switch in memory, so the retry (the worker registering
    // again) recorded nothing, and a restarted master undid the switch.
    let mut core = with_dag().await;
    let switch = |hash: &str| {
        worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged {
            root: Some(root(hash)),
        })
    };
    let out = core
        .handle_in_round("w1", switch("h2"), later(1))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&out[0]) else {
        panic!("expected AssignParse, got {out:?}")
    };
    let mut parsed = upload(&job.parse_job_id);
    parsed.root = Some(root("h2"));
    core.upload(parsed, later(2)).await.unwrap();
    // A revert to h1, whose second write (h1 current again) fails: rolled back whole.
    core.db.fail_write(2);
    core.handle_in_round("w1", switch("h1"), later(3))
        .await
        .unwrap_err();
    // Its link drops; it registers again, at h1.
    core.disconnected("w1", later(4)).await.unwrap();
    core.register(&register("w1", "i1", vec![]), later(5))
        .await
        .unwrap();
    let switches = core.db.root_hash_switches("etl").await.unwrap();
    assert!(switches["h1"] > switches["h2"], "{switches:?}");
}

#[tokio::test]
async fn a_revert_in_a_registration_that_failed_is_recorded_when_it_registers_again() {
    // Codex's review of B91: registration dropped the worker's earlier reports before its
    // writes; failing, it left them dropped, so the retry didn't see the revert as a switch.
    let mut core = with_dag().await;
    let out = core
        .handle_in_round(
            "w1",
            worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged {
                root: Some(root("h2")),
            }),
            later(1),
        )
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&out[0]) else {
        panic!("expected AssignParse, got {out:?}")
    };
    let mut parsed = upload(&job.parse_job_id);
    parsed.root = Some(root("h2"));
    core.upload(parsed, later(2)).await.unwrap();
    // w1 reverted to h1 while away; its registration's switch can't be stored this time.
    core.disconnected("w1", later(3)).await.unwrap();
    refuse(&core, "root_hashes", "NEW.content_hash = 'h1'").await;
    core.register(&register("w1", "i1", vec![]), later(4))
        .await
        .unwrap_err();
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query("DROP TRIGGER refuse_root_hashes")
        .execute(pool)
        .await
        .unwrap();
    core.disconnected("w1", later(5)).await.unwrap();
    core.register(&register("w1", "i1", vec![]), later(6))
        .await
        .unwrap();
    let switches = core.db.root_hash_switches("etl").await.unwrap();
    assert!(switches["h1"] > switches["h2"], "{switches:?}");
}

async fn rename_table(core: &MasterCore, from: &str, to: &str) {
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE {from} RENAME TO {to}"
    )))
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn a_resume_whose_follow_up_failed_is_retried_in_later_rounds() {
    // B99: the resume command is applied once; its follow-up (the worker's parse jobs) must
    // be tried again until it succeeds.
    let mut core = core().await;
    core.register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let db = core.db.clone();
    let ask = |command| {
        let db = db.clone();
        async move { db.insert_command(&command, "anna", ts(NOW)).await.unwrap() }
    };
    ask(schedr_model::commands::Command::DrainWorker {
        worker_id: "w1".to_owned(),
    })
    .await;
    core.tick(later(1)).await.unwrap();
    ask(schedr_model::commands::Command::ResumeWorker {
        worker_id: "w1".to_owned(),
    })
    .await;
    rename_table(&core, "parse_results", "parse_results_away").await;
    let (out, _) = core.tick_partial(later(2)).await;
    assert!(
        !out.iter()
            .any(|o| matches!(message(o), master_message::Message::AssignParse(_))),
        "{out:?}"
    );
    rename_table(&core, "parse_results_away", "parse_results").await;
    let mut assigned = false;
    for round in 3..6 {
        let out = core.tick(later(round)).await.unwrap();
        assigned |= out.iter().any(|o| {
            o.worker_id == "w1" && matches!(message(o), master_message::Message::AssignParse(_))
        });
    }
    assert!(assigned, "the resumed worker got no parse job");
}

/// Registers `w1` and parses a root defining connection `db`; returns the core.
async fn with_connection() -> MasterCore {
    let mut core = core().await;
    let (_, outgoing) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    let file: ParsedFile = serde_json::from_value(json!({
        "path": "conns.py", "dags": [], "error": null,
        "connections": [{"name": "db", "params": {"url": {"literal": "postgresql://db/x"}}}],
    }))
    .unwrap();
    let mut parsed = upload(&job.parse_job_id);
    parsed.files = vec![parsed_file_to_proto(&file)];
    core.upload(parsed, ts(NOW)).await.unwrap();
    core
}

/// Asks for a check of every root's connections; the job sent, and the command's ID.
async fn check(core: &mut MasterCore) -> (pb::ConnectionJob, String) {
    let command = schedr_model::commands::Command::CheckConnections {
        root: None,
        name: None,
        worker: None,
    };
    let id = core
        .db
        .insert_command(&command, "anna", ts(NOW))
        .await
        .unwrap();
    let out = core.tick(ts(NOW)).await.unwrap();
    let jobs: Vec<_> = out
        .iter()
        .filter_map(|o| match message(o) {
            master_message::Message::ConnectionJob(job) => Some(job.clone()),
            _ => None,
        })
        .collect();
    let [job] = jobs.as_slice() else {
        panic!("expected one ConnectionJob: {out:?}")
    };
    (job.clone(), id)
}

async fn stored(core: &MasterCore, id: &str) -> serde_json::Value {
    core.db.command(id).await.unwrap().unwrap().result.unwrap()
}

#[tokio::test]
async fn a_workers_answer_to_a_connections_job_fills_in_its_command() {
    let mut core = with_connection().await;
    let (job, id) = check(&mut core).await;
    assert_eq!(job.job_id, format!("{id}/etl"));
    let registry: schedr_model::connection::Registry =
        serde_json::from_slice(&job.connections_json).unwrap();
    assert_eq!(registry.files["db"], "conns.py");
    assert_eq!(
        stored(&core, &id).await,
        json!({"jobs": [{"root": "etl", "worker": "w1", "state": "running"}]})
    );
    let report = json!({"name": "db", "ok": false, "error": "secret `etl/db#pw` missing"});
    let done = || pb::ConnectionJobDone {
        job_id: job.job_id.clone(),
        report_json: vec![serde_json::to_vec(&report).unwrap()],
    };
    // Another worker's answer to it is dropped.
    core.handle_in_round(
        "w9",
        worker_message::Message::ConnectionJobDone(done()),
        ts(NOW),
    )
    .await
    .unwrap();
    assert_eq!(stored(&core, &id).await["jobs"][0]["state"], "running");
    core.handle_in_round(
        "w1",
        worker_message::Message::ConnectionJobDone(done()),
        ts(NOW),
    )
    .await
    .unwrap();
    assert_eq!(
        stored(&core, &id).await,
        json!({"jobs": [{"root": "etl", "worker": "w1", "state": "done",
                         "connections": [report]}]})
    );
    // A report that doesn't read is a bad message.
    let bad = pb::ConnectionJobDone {
        job_id: job.job_id.clone(),
        report_json: vec![b"{}".to_vec()],
    };
    assert!(matches!(
        core.handle_in_round(
            "w1",
            worker_message::Message::ConnectionJobDone(bad),
            ts(NOW)
        )
        .await,
        Err(CoreError::BadMessage { .. })
    ));
}

#[tokio::test]
async fn a_connections_job_is_lost_with_its_worker() {
    let mut core = with_connection().await;
    let (_, id) = check(&mut core).await;
    let bye = worker_message::Message::Deregister(pb::Deregister {});
    core.handle_in_round("w1", bye, ts(NOW)).await.unwrap();
    assert_eq!(
        stored(&core, &id).await,
        json!({"jobs": [{"root": "etl", "worker": "w1", "state": "lost",
                         "reason": "worker `w1` went away before answering"}]})
    );
}

/// Lets the database take the writes [`refuse`] made it refuse.
async fn allow(core: &MasterCore, table: &str) {
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP TRIGGER refuse_{table}")))
        .execute(pool)
        .await
        .unwrap();
}

fn connection_jobs(out: &[Outgoing]) -> Vec<pb::ConnectionJob> {
    out.iter()
        .filter_map(|o| match message(o) {
            master_message::Message::ConnectionJob(job) => Some(job.clone()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_connections_job_goes_out_once_its_command_is_decided() {
    // Sent before its decision was stored, it went out again with the next round's.
    let mut core = with_connection().await;
    let command = schedr_model::commands::Command::CheckConnections {
        root: None,
        name: None,
        worker: None,
    };
    let id = core
        .db
        .insert_command(&command, "anna", ts(NOW))
        .await
        .unwrap();
    refuse(&core, "commands", "NEW.status = 'applied'").await;
    let (out, result) = core.tick_partial(ts(NOW)).await;
    assert!(result.is_err());
    assert_eq!(connection_jobs(&out), []);
    allow(&core, "commands").await;
    let out = core.tick(later(1)).await.unwrap();
    assert_eq!(
        connection_jobs(&out)
            .iter()
            .map(|job| job.job_id.clone())
            .collect::<Vec<_>>(),
        [format!("{id}/etl")]
    );
    assert_eq!(connection_jobs(&core.tick(later(2)).await.unwrap()), []);
}

#[tokio::test]
async fn a_connections_job_whose_answer_wasnt_stored_is_still_lost_with_its_worker() {
    let mut core = with_connection().await;
    let (job, id) = check(&mut core).await;
    let done = || {
        worker_message::Message::ConnectionJobDone(pb::ConnectionJobDone {
            job_id: job.job_id.clone(),
            report_json: vec![br#"{"name": "db", "ok": true}"#.to_vec()],
        })
    };
    // Another worker's answer leaves it waiting for its own.
    core.handle_in_round("w9", done(), ts(NOW)).await.unwrap();
    refuse(&core, "commands", "NEW.result LIKE '%done%'").await;
    assert!(core.handle_in_round("w1", done(), ts(NOW)).await.is_err());
    allow(&core, "commands").await;
    let bye = worker_message::Message::Deregister(pb::Deregister {});
    core.handle_in_round("w1", bye, ts(NOW)).await.unwrap();
    assert_eq!(stored(&core, &id).await["jobs"][0]["state"], "lost");
}

#[tokio::test]
async fn a_connections_job_is_lost_when_its_worker_restarts_or_doesnt_answer_in_time() {
    let mut core = with_connection().await;
    let (_, restarted) = check(&mut core).await;
    core.disconnected("w1", later(1)).await.unwrap();
    core.register(&register("w1", "i2", vec![]), later(2))
        .await
        .unwrap();
    assert_eq!(
        stored(&core, &restarted).await["jobs"][0],
        json!({"root": "etl", "worker": "w1", "state": "lost",
               "reason": "worker `w1` restarted before answering"})
    );
    let (_, silent) = check(&mut core).await;
    // A check has 30 s, and its answer 30 s more.
    core.tick(later(59)).await.unwrap();
    assert_eq!(stored(&core, &silent).await["jobs"][0]["state"], "running");
    core.tick(later(61)).await.unwrap();
    assert_eq!(
        stored(&core, &silent).await["jobs"][0],
        json!({"root": "etl", "worker": "w1", "state": "lost",
               "reason": "worker `w1` didn't answer in time"})
    );
}

#[tokio::test]
async fn a_restarted_master_calls_the_jobs_it_sent_before_lost() {
    let mut first = with_connection().await;
    let (_, id) = check(&mut first).await;
    let mut restarted = MasterCore::new(first.db.clone(), Settings::default());
    restarted.restore(later(10)).await.unwrap();
    assert_eq!(
        stored(&restarted, &id).await["jobs"][0],
        json!({"root": "etl", "worker": "w1", "state": "lost",
               "reason": "the master restarted before the answer came"})
    );
}

#[tokio::test]
async fn a_connections_job_goes_to_no_disconnected_worker() {
    let mut core = with_connection().await;
    core.disconnected("w1", later(1)).await.unwrap();
    let command = schedr_model::commands::Command::CheckConnections {
        root: None,
        name: None,
        worker: None,
    };
    let id = core
        .db
        .insert_command(&command, "anna", later(1))
        .await
        .unwrap();
    assert_eq!(connection_jobs(&core.tick(later(2)).await.unwrap()), []);
    let record = core.db.command(&id).await.unwrap().unwrap();
    assert_eq!(
        (record.status, record.reason.as_deref()),
        (
            CommandStatus::Rejected,
            Some("no active worker has root `etl` at its current code")
        )
    );
}

#[tokio::test]
async fn a_kept_result_the_database_refuses_doesnt_hold_its_worker_for_ever() {
    // Stored as bytes it passes; written out when the worker goes, Postgres refuses the NUL.
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    let started = pb::Started {
        attempt_id: assign.attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    };
    core.handle_in_round("w1", worker_message::Message::Started(started), ts(NOW))
        .await
        .unwrap();
    refuse(&core, "attempts", "instr(NEW.code_hash, char(0)) > 0").await;
    let ended = worker_message::Message::TaskEnded(pb::TaskEnded {
        result: Some(pb::Finished {
            attempt_id: assign.attempt_id.clone(),
            status: pb::AttemptStatus::Success.into(),
            code_hash: "sha256-ab\0cd".to_owned(),
            ..pb::Finished::default()
        }),
    });
    core.handle_in_round("w1", ended, ts(NOW)).await.unwrap();
    let gone = worker_message::Message::Deregister(pb::Deregister::default());
    core.handle_in_round("w1", gone, ts(NOW)).await.unwrap();
    let attempt = core.db.attempt(&assign.attempt_id).await.unwrap().unwrap();
    assert_eq!(attempt.status, Some(schedr_model::AttemptStatus::Failed));
}

#[tokio::test]
async fn a_task_end_cut_off_at_its_commit_counts_only_if_its_result_was_kept() {
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    let id = assign.attempt_id.clone();
    let open = core.db.attempt(&id).await.unwrap();
    assert!(!result_landed(open.as_ref()));
    core.db.set_task_result(&id, b"kept").await.unwrap();
    let kept = core.db.attempt(&id).await.unwrap();
    assert!(result_landed(kept.as_ref()));
    assert!(result_landed(None));
}

/// Decisions 303 and 304: the script roots a DAG root's current parse asked about go to the
/// live workers once, and to a worker registering in `Registered`; a worker withdrawing the
/// root no longer has it.
#[tokio::test]
async fn the_script_roots_a_dag_root_uses_go_to_the_workers_and_a_root_can_be_withdrawn() {
    let mut file = dag_file();
    file.script_roots = vec!["jobs".to_owned()];
    let mut core = with_dag_of(&file).await;
    let uses_sent = |out: &[Outgoing]| -> Vec<(String, Vec<pb::RootUses>)> {
        out.iter()
            .filter_map(|o| match message(o) {
                master_message::Message::ScriptUses(uses) => {
                    Some((o.worker_id.clone(), uses.roots.clone()))
                }
                _ => None,
            })
            .collect()
    };
    let expected = vec![pb::RootUses {
        root: "etl".to_owned(),
        script_roots: vec!["jobs".to_owned()],
    }];
    let out = core.tick(later(1)).await.unwrap();
    assert_eq!(uses_sent(&out), [("w1".to_owned(), expected.clone())]);
    assert_eq!(uses_sent(&core.tick(later(2)).await.unwrap()), []);
    let (registered, _) = core
        .register(&register("w2", "i1", vec![]), later(3))
        .await
        .unwrap();
    assert_eq!(registered.script_uses, expected);
    let withdrawn = worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged {
        root: Some(root("")),
    });
    core.handle_in_round("w1", withdrawn, later(4))
        .await
        .unwrap();
    let w1 = core.dispatcher().workers().get("w1").unwrap();
    assert_eq!(w1.roots.get("etl"), None);
    assert_eq!(
        core.dispatcher()
            .workers()
            .get("w2")
            .unwrap()
            .roots
            .get("etl")
            .map(String::as_str),
        Some("h1")
    );
}

#[tokio::test]
async fn a_script_root_no_worker_has_stops_withdrawing_its_dag_roots_after_the_grace() {
    // A typo (`typo`) that no worker has: after the grace, workers no longer fold it, so the
    // DAG root stays reported and a fix to it is parsed (303, the user's refinement).
    let mut file = dag_file();
    file.script_roots = vec!["jobs".to_owned(), "typo".to_owned()];
    let mut core = with_dag_of(&file).await;
    core.settings.script_root_grace = Duration::from_mins(1);
    let mut w2 = register("w2", "i1", vec![]);
    w2.roots.push(pb::RootHash {
        kind: pb::RootKind::Script.into(),
        root: "jobs".to_owned(),
        content_hash: "s1".to_owned(),
    });
    let (registered, _) = core.register(&w2, later(30)).await.unwrap();
    let uses = |roots: &[&str]| {
        vec![pb::RootUses {
            root: "etl".to_owned(),
            script_roots: roots.iter().map(|r| (*r).to_owned()).collect(),
        }]
    };
    // Within the grace from the master's start, a root not reported yet still counts.
    assert_eq!(registered.script_uses, uses(&["jobs", "typo"]));
    let sent = |out: &[Outgoing]| -> Vec<Vec<pb::RootUses>> {
        out.iter()
            .filter_map(|o| match message(o) {
                master_message::Message::ScriptUses(uses) => Some(uses.roots.clone()),
                _ => None,
            })
            .collect()
    };
    core.tick(later(31)).await.unwrap();
    // After it, `typo` is left out; `jobs`, reported by `w2`, stays.
    let out = core.tick(later(61)).await.unwrap();
    assert_eq!(sent(&out), [uses(&["jobs"]), uses(&["jobs"])]);
    // `w2` is lost (its lease ends at the tick of 123 s): `jobs` too counts as absent once
    // the grace has passed since it was last reported, not before.
    core.disconnected("w2", later(62)).await.unwrap();
    core.tick(later(123)).await.unwrap();
    assert!(!core.connections.contains_key("w2"));
    let effective = |core: &mut MasterCore, t| root_uses(&core.script_uses_at(later(t)));
    assert_eq!(effective(&mut core, 180), uses(&["jobs"]));
    assert_eq!(effective(&mut core, 184), []);
}

#[tokio::test]
async fn a_poke_that_missed_its_workers_drain_is_moved_when_it_comes_back() {
    let mut file = dag_file();
    let mut dag = serde_json::to_value(&file.dags[0]).unwrap();
    dag["tasks"] = json!([{
        "id": "wait", "kind": "sensor", "mode": "poke", "every_ms": 1000, "arguments": {},
        "settings": {
            "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
            "queue": "default", "max_output_size": 1_048_576
        },
        "output_type": {"type": "any"}
    }]);
    dag["edges"] = json!([]);
    file.dags[0] = serde_json::from_value(dag).unwrap();
    let mut core = with_dag_of(&file).await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let attempt = assign.attempt_id.clone();
    core.disconnected("w1", ts(NOW)).await.unwrap();
    // Drained while it was away: no message could reach it.
    core.db.set_worker_drained("w1", true).await.unwrap();
    let journal = vec![pb::JournalEntry {
        handles: 0,
        attempt_id: attempt.clone(),
        state: pb::JournalState::Running.into(),
    }];
    let (registered, sent) = core
        .register(&register("w1", "i1", journal), later(5))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Continue)
    );
    let moved = sent
        .iter()
        .find_map(|outgoing| match message(outgoing) {
            master_message::Message::CancelAttempt(cancel) => Some(cancel.clone()),
            _ => None,
        })
        .expect("the poke told to move");
    assert_eq!(
        (moved.attempt_id.as_str(), moved.interrupted),
        (attempt.as_str(), true)
    );
}

/// [`dag_file`], started by a trigger.
fn event_file() -> ParsedFile {
    let mut file = serde_json::to_value(dag_file()).unwrap();
    file["dags"][0]["trigger"] = json!({
        "kind": "event",
        "task": {
            "id": "found", "kind": "sensor", "mode": "loop", "arguments": {},
            "settings": {
                "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                "queue": "default", "max_output_size": 1_048_576
            },
            "output_type": {"type": "none"}
        }
    });
    serde_json::from_value(file).unwrap()
}

/// With a DAG started by a trigger, unpaused, and its trigger given to `w1`.
async fn with_trigger() -> (MasterCore, pb::AssignTrigger) {
    let mut core = with_dag_of(&event_file()).await;
    core.db
        .set_paused(&DagId::new("sync").unwrap(), false)
        .await
        .unwrap();
    let assigned = assign_of(&core.tick(later(1)).await.unwrap());
    (core, assigned.expect("the trigger is given to a worker"))
}

fn assign_of(outgoing: &[Outgoing]) -> Option<pb::AssignTrigger> {
    outgoing.iter().find_map(|o| match message(o) {
        master_message::Message::AssignTrigger(assign) => Some(assign.clone()),
        _ => None,
    })
}

fn found(assign: &pb::AssignTrigger, seq: u64, key: &str) -> worker_message::Message {
    worker_message::Message::TriggerEvent(pb::TriggerEvent {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        seq,
        key: key.to_owned(),
        data_json: b"1".to_vec(),
        at: None,
    })
}

fn ack_of(outgoing: &[Outgoing]) -> Option<u64> {
    outgoing.iter().find_map(|o| match message(o) {
        master_message::Message::TriggerEventAck(ack) => Some(ack.seq),
        _ => None,
    })
}

#[tokio::test]
async fn a_new_key_queues_a_run_and_a_repeat_only_moves_the_bookmark() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    assert_eq!(assign.after, None);
    assert_eq!(assign.failures, 0);
    assert_eq!(assign.dag_id, "sync");
    for (seq, key) in [(1, "a"), (2, "b"), (3, "a")] {
        let answer = core
            .handle_in_round("w1", found(&assign, seq, key), later(2))
            .await
            .unwrap();
        assert_eq!(ack_of(&answer), Some(seq), "acknowledged once stored");
    }
    let runs = core
        .db
        .queued_runs(&DagId::new("sync").unwrap())
        .await
        .unwrap();
    assert_eq!(runs.len(), 2, "{runs:?}");
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.bookmark.as_deref(), Some("a"));
}

#[tokio::test]
async fn a_turns_trigger_messages_together_store_what_each_would_alone() {
    // M5.2h: the same events as above in one transaction: each acknowledged, a run for each
    // new key, the bookmark at the last.
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let messages = [(1, "a"), (2, "b"), (3, "a")]
        .into_iter()
        .map(|(seq, key)| found(&assign, seq, key))
        .collect();
    let answer = core
        .handle_triggers("w1", messages, later(2))
        .await
        .unwrap();
    let acks: Vec<u64> = answer
        .iter()
        .filter_map(|o| match message(o) {
            master_message::Message::TriggerEventAck(ack) => Some(ack.seq),
            _ => None,
        })
        .collect();
    assert_eq!(acks, [1, 2, 3]);
    let runs = core
        .db
        .queued_runs(&DagId::new("sync").unwrap())
        .await
        .unwrap();
    assert_eq!(runs.len(), 2, "{runs:?}");
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.bookmark.as_deref(), Some("a"));
}

#[tokio::test]
async fn trigger_messages_together_that_fail_store_nothing_and_come_back() {
    // M5.2h: the second event's run refused: nothing of the first stays, both are handed back
    // for one by one, and each then stores as it would alone.
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let schedr_db::Pool::Sqlite(pool) = core.db.pool().clone() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query(
        "CREATE TRIGGER refuse_second_run BEFORE INSERT ON runs \
         WHEN (SELECT COUNT(*) FROM runs WHERE dag_id = 'sync') >= 1 \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .execute(&pool)
    .await
    .unwrap();
    let slots = core.dispatcher.worker("w1").unwrap().wait_steps.clone();
    let messages = vec![found(&assign, 1, "a"), found(&assign, 2, "b")];
    let Err(super::TriggersFailed::Again(back)) =
        core.handle_triggers("w1", messages.clone(), later(2)).await
    else {
        panic!("a group rolled back is handed back");
    };
    assert_eq!(back, messages);
    let dag = DagId::new("sync").unwrap();
    assert_eq!(core.db.queued_runs(&dag).await.unwrap(), []);
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.bookmark, None);
    assert_eq!(core.dispatcher.worker("w1").unwrap().wait_steps, slots);
    sqlx::query("DROP TRIGGER refuse_second_run")
        .execute(&pool)
        .await
        .unwrap();
    for message in back {
        core.handle_in_round("w1", message, later(2)).await.unwrap();
    }
    assert_eq!(core.db.queued_runs(&dag).await.unwrap().len(), 2);
}

#[tokio::test]
async fn what_an_old_instance_found_is_acknowledged_and_not_stored() {
    let (mut core, mut assign) = Box::pin(with_trigger()).await;
    assign.instance_id = "someone-else".to_owned();
    let answer = core
        .handle_in_round("w1", found(&assign, 1, "a"), later(2))
        .await
        .unwrap();
    assert_eq!(ack_of(&answer), Some(1));
    let runs = core
        .db
        .queued_runs(&DagId::new("sync").unwrap())
        .await
        .unwrap();
    assert_eq!(runs.len(), 0);
}

#[tokio::test]
async fn pausing_stops_a_trigger_and_it_comes_back_from_its_bookmark() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.handle_in_round("w1", found(&assign, 1, "a"), later(2))
        .await
        .unwrap();
    let dag = DagId::new("sync").unwrap();
    core.db.set_paused(&dag, true).await.unwrap();
    let stopped = core.tick(later(3)).await.unwrap();
    assert!(
        stopped.iter().any(|o| matches!(
            message(o),
            master_message::Message::CancelTrigger(cancel)
                if cancel.instance_id == assign.instance_id
        )),
        "{stopped:?}"
    );
    let ended = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        ..pb::TriggerStopped::default()
    });
    core.handle_in_round("w1", ended, later(3)).await.unwrap();
    assert_eq!(core.dispatcher.worker("w1").unwrap().wait_steps.len(), 0);
    core.db.set_paused(&dag, false).await.unwrap();
    let again = assign_of(&core.tick(later(4)).await.unwrap()).unwrap();
    assert_ne!(again.instance_id, assign.instance_id);
    assert_eq!(again.after.as_deref(), Some("a"));
}

#[tokio::test]
async fn a_failed_trigger_starts_again_only_after_its_wait() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        error_kind: "trigger_failed".to_owned(),
        message: "ValueError: no".to_owned(),
        ..pb::TriggerStopped::default()
    });
    core.handle_in_round("w1", stopped, later(2)).await.unwrap();
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.failures, 1);
    assert_eq!(
        stored.last_error.as_deref(),
        Some("trigger_failed: ValueError: no")
    );
    assert_eq!(core.dispatcher.worker("w1").unwrap().wait_steps.len(), 0);
    assert_eq!(assign_of(&core.tick(later(3)).await.unwrap()), None);
    assert!(assign_of(&core.tick(later(8)).await.unwrap()).is_some());
}

#[tokio::test]
async fn a_lost_worker_gives_up_its_trigger_and_one_it_reports_late_is_stopped() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.register(&register("w2", "i2", vec![]), later(2))
        .await
        .unwrap();
    // `w1` comes back with nothing: what it had has ended.
    core.disconnected("w1", later(3)).await.unwrap();
    core.register(&register("w1", "i1", vec![]), later(3))
        .await
        .unwrap();
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.instance_id, None);
    // A trigger the master doesn't count as running there.
    let beat = worker_message::Message::Heartbeat(pb::Heartbeat {
        running_triggers: vec![assign.instance_id.clone()],
        ..pb::Heartbeat::default()
    });
    let told = core.handle_in_round("w1", beat, later(4)).await.unwrap();
    assert!(
        told.iter().any(|o| matches!(
            message(o),
            master_message::Message::CancelTrigger(cancel)
                if cancel.instance_id == assign.instance_id
        )),
        "{told:?}"
    );
}

#[tokio::test]
async fn a_worker_coming_back_with_its_trigger_keeps_it() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.disconnected("w1", later(2)).await.unwrap();
    let mut back = register("w1", "i1", vec![]);
    back.running_triggers = vec![assign.instance_id.clone()];
    core.register(&back, later(3)).await.unwrap();
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(
        stored.instance_id.as_deref(),
        Some(assign.instance_id.as_str())
    );
    assert_eq!(assign_of(&core.tick(later(4)).await.unwrap()), None);
    assert_eq!(core.dispatcher.worker("w1").unwrap().wait_steps.len(), 1);
}

#[tokio::test]
async fn a_manual_run_of_an_event_dag_is_refused_without_an_event() {
    let (core, _) = Box::pin(with_trigger()).await;
    let refused = core
        .scheduler
        .trigger(&DagId::new("sync").unwrap(), None, "anna", later(2))
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("needs an event"), "{refused}");
}

#[tokio::test]
async fn a_trigger_given_nowhere_keeps_no_slot() {
    let mut core = with_dag_of(&event_file()).await;
    core.db
        .set_paused(&DagId::new("sync").unwrap(), false)
        .await
        .unwrap();
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query(
        "CREATE TRIGGER refuse_triggers BEFORE INSERT ON trigger_progress \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .execute(pool)
    .await
    .unwrap();
    assert!(core.tick(later(1)).await.is_err());
    assert_eq!(core.dispatcher.worker("w1").unwrap().wait_steps.len(), 0);
}

/// The user, 2026-11-24, on Grok's review of M5.2k: a lost worker's trigger runs on there until
/// the worker's deadline, then has a trigger's grace (`[triggers] cancel_grace`, its own, short)
/// to stop; placed elsewhere only after it, not beside one ignoring SIGTERM. Its run is let go by
/// the release rule then, and placed again in the same pass (decision note 52).
#[tokio::test]
async fn a_lost_workers_trigger_goes_elsewhere_only_after_the_cancel_grace() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.register(&register("w2", "i2", vec![]), later(1))
        .await
        .unwrap();
    let secs = |d: std::time::Duration| i64::try_from(d.as_secs()).unwrap();
    let (lease, grace) = (
        secs(core.settings.lease_timeout),
        secs(core.settings.trigger_cancel_grace),
    );
    assert!(
        grace < secs(core.settings.cancel_grace),
        "a trigger's own, shorter"
    );
    assert_eq!(assign.cancel_grace_ms, 5_000, "given with its trigger");
    let beat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    // w1, which runs it, goes silent (last heard by `later(1)`); w2 beats on.
    let mut at = 1;
    while at < 1 + lease + grace + 20 {
        at += 5;
        core.handle_in_round("w2", beat(), later(at)).await.unwrap();
        let given = assign_of(&core.tick(later(at)).await.unwrap());
        if let Some(given) = given {
            assert!(
                at >= lease + grace,
                "given again at {at} s, before its deadline"
            );
            assert!(
                at <= 1 + lease + grace + 5,
                "given again soon after its grace, at {at} s"
            );
            assert_ne!(given.instance_id, assign.instance_id);
            return;
        }
        assert_eq!(
            core.db.trigger("sync").await.unwrap().unwrap().instance_id,
            Some(assign.instance_id.clone()),
            "the old run stands until it is let go, at {at} s"
        );
    }
    panic!("never given again");
}

#[tokio::test]
async fn what_a_trigger_of_an_older_version_found_starts_nothing() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query("UPDATE trigger_progress SET dag_version_id = 'older'")
        .execute(pool)
        .await
        .unwrap();
    let answer = core
        .handle_in_round("w1", found(&assign, 1, "a"), later(2))
        .await
        .unwrap();
    assert_eq!(ack_of(&answer), Some(1));
    let dag = DagId::new("sync").unwrap();
    assert_eq!(core.db.queued_runs(&dag).await.unwrap().len(), 0);
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.bookmark, None);
}

#[tokio::test]
async fn new_code_or_a_withdrawn_root_stops_a_trigger_also_under_a_new_master() {
    let (core, assign) = Box::pin(with_trigger()).await;
    let db = core.db.clone();
    // A new master, over the same data; the worker returns with its trigger, at other code.
    let mut restarted = MasterCore::new(db, Settings::default());
    restarted.restore(later(1)).await.unwrap();
    let mut back = register("w1", "i1", vec![]);
    back.roots = vec![root("h2")];
    back.running_triggers = vec![assign.instance_id.clone()];
    restarted.register(&back, later(2)).await.unwrap();
    let told = restarted.tick(later(3)).await.unwrap();
    assert!(
        told.iter().any(|o| matches!(
            message(o),
            master_message::Message::CancelTrigger(cancel)
                if cancel.instance_id == assign.instance_id
        )),
        "{told:?}"
    );
    core.db
        .trigger("sync")
        .await
        .unwrap()
        .filter(|r| r.instance_id.is_none())
        .expect("ended");
}

#[tokio::test]
async fn only_the_worker_that_has_a_trigger_speaks_for_it() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.register(&register("w2", "i2", vec![]), later(2))
        .await
        .unwrap();
    let answer = core
        .handle_in_round("w2", found(&assign, 1, "planted"), later(3))
        .await
        .unwrap();
    assert_eq!(ack_of(&answer), Some(1));
    let dag = DagId::new("sync").unwrap();
    assert_eq!(core.db.queued_runs(&dag).await.unwrap().len(), 0);
    let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        error_kind: "trigger_failed".to_owned(),
        message: "planted".to_owned(),
        ..pb::TriggerStopped::default()
    });
    core.handle_in_round("w2", stopped, later(3)).await.unwrap();
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(
        stored.instance_id.as_deref(),
        Some(assign.instance_id.as_str())
    );
    assert_eq!(stored.last_error, None);
    // Nor does one free a slot that is someone else's.
    let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: "not-a-trigger".to_owned(),
        instance_id: assign.instance_id.clone(),
        error_kind: String::new(),
        message: String::new(),
        ..pb::TriggerStopped::default()
    });
    core.handle_in_round("w2", stopped, later(3)).await.unwrap();
    assert_eq!(core.dispatcher.worker("w1").unwrap().wait_steps.len(), 1);
}

#[tokio::test]
async fn what_cant_be_an_event_fails_the_trigger_and_stores_nothing() {
    let dag = DagId::new("sync").unwrap();
    for bad in [
        pb::TriggerEvent {
            key: "k".repeat(schedr_model::trigger::MAX_EVENT_KEY + 1),
            data_json: b"1".to_vec(),
            ..pb::TriggerEvent::default()
        },
        pb::TriggerEvent {
            key: "a\0b".to_owned(),
            data_json: b"1".to_vec(),
            ..pb::TriggerEvent::default()
        },
        pb::TriggerEvent {
            key: "a\nb".to_owned(),
            data_json: b"1".to_vec(),
            ..pb::TriggerEvent::default()
        },
        pb::TriggerEvent {
            key: String::new(),
            data_json: b"1".to_vec(),
            ..pb::TriggerEvent::default()
        },
        pb::TriggerEvent {
            key: "k".to_owned(),
            data_json: vec![b'1'; 2_000_000],
            ..pb::TriggerEvent::default()
        },
        pb::TriggerEvent {
            key: "k".to_owned(),
            data_json: b"{not json".to_vec(),
            ..pb::TriggerEvent::default()
        },
    ] {
        let (mut core, assign) = Box::pin(with_trigger()).await;
        let event = pb::TriggerEvent {
            dag_id: assign.dag_id.clone(),
            instance_id: assign.instance_id.clone(),
            seq: 1,
            ..bad
        };
        let answer = core
            .handle_in_round("w1", worker_message::Message::TriggerEvent(event), later(2))
            .await
            .unwrap();
        assert_eq!(ack_of(&answer), None);
        assert!(matches!(
            message(&answer[0]),
            master_message::Message::CancelTrigger(_)
        ));
        assert_eq!(core.db.queued_runs(&dag).await.unwrap().len(), 0);
        let stored = core.db.trigger("sync").await.unwrap().unwrap();
        assert_eq!(stored.instance_id, None);
        assert!(
            stored.last_error.unwrap().starts_with("event_refused"),
            "said why"
        );
        assert_eq!(stored.bookmark, None);
    }
}

#[tokio::test]
async fn a_long_error_is_kept_short() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        error_kind: "trigger_failed".to_owned(),
        message: "x\0".repeat(1_000_000),
        ..pb::TriggerStopped::default()
    });
    core.handle_in_round("w1", stopped, later(2)).await.unwrap();
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    let error = stored.last_error.unwrap();
    assert_eq!(error.chars().count(), 4096);
    assert!(!error.contains('\0'));
}

fn stopped_with(assign: &pb::AssignTrigger, kind: &str, struck: bool) -> worker_message::Message {
    worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        error_kind: kind.to_owned(),
        struck,
        code_hash: "h1".to_owned(),
        ..pb::TriggerStopped::default()
    })
}

#[tokio::test]
async fn a_generator_that_returned_stays_stopped_until_new_code() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.handle_in_round(
        "w1",
        stopped_with(&assign, "trigger_returned", false),
        later(2),
    )
    .await
    .unwrap();
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.stopped_why.as_deref(), Some("returned"));
    assert_eq!(assign_of(&core.tick(later(30)).await.unwrap()), None);
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query("UPDATE trigger_progress SET stopped_on = 'older h0'")
        .execute(pool)
        .await
        .unwrap();
    let again = assign_of(&core.tick(later(31)).await.unwrap());
    assert!(again.is_some(), "a new version starts it");
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.stopped_why, None);
}

#[tokio::test]
async fn too_many_queued_runs_stop_a_trigger_until_they_have_started() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let settings = Settings {
        max_queued_events: 2,
        ..Settings::default()
    };
    let mut core = MasterCore::new(db, settings);
    let (_, outgoing) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    core.upload(upload_of(&job.parse_job_id, &event_file()), ts(NOW))
        .await
        .unwrap();
    let dag = DagId::new("sync").unwrap();
    core.db.set_paused(&dag, false).await.unwrap();
    let assign = assign_of(&core.tick(later(1)).await.unwrap()).unwrap();
    for (seq, key) in [(1, "a"), (2, "b")] {
        core.handle_in_round("w1", found(&assign, seq, key), later(2))
            .await
            .unwrap();
    }
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    let pool = pool.clone();
    // Held as they are, however the scheduler goes on.
    sqlx::query("UPDATE runs SET state = 'queued'")
        .execute(&pool)
        .await
        .unwrap();
    let mut told = Vec::new();
    core.trigger_pass(later(3), &mut told).await.unwrap();
    assert!(matches!(
        message(&told[0]),
        master_message::Message::CancelTrigger(_)
    ));
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.stopped_why.as_deref(), Some("back_pressure"));
    assert_eq!(stored.instance_id, None);
    sqlx::query("UPDATE runs SET state = 'running' WHERE rowid = (SELECT MIN(rowid) FROM runs)")
        .execute(&pool)
        .await
        .unwrap();
    let mut told = Vec::new();
    core.trigger_pass(later(4), &mut told).await.unwrap();
    assert_eq!(assign_of(&told), None, "not until the queue has drained");
    sqlx::query("UPDATE runs SET state = 'running'")
        .execute(&pool)
        .await
        .unwrap();
    let mut told = Vec::new();
    core.trigger_pass(later(5), &mut told).await.unwrap();
    assert_eq!(assign_of(&told).unwrap().after.as_deref(), Some("b"));
}

#[tokio::test]
async fn a_trigger_that_keeps_blocking_is_switched_off_until_new_code() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let mut given = assign;
    for at in [2, 100, 200] {
        core.handle_in_round(
            "w1",
            stopped_with(&given, "blocked_event_loop", true),
            later(at),
        )
        .await
        .unwrap();
        let next = assign_of(&core.tick(later(at + 50)).await.unwrap());
        if at == 200 {
            assert_eq!(next, None, "three in a row: off");
        } else {
            given = next.unwrap();
        }
    }
    let strikes = core.db.wait_step_strikes("sync", "found").await.unwrap();
    assert!(strikes.unwrap().off_at.is_some());
    core.db.clear_wait_step("sync", "found").await.unwrap();
    assert!(assign_of(&core.tick(later(1000)).await.unwrap()).is_some());
}

#[tokio::test]
async fn a_poke_report_is_kept_and_a_call_that_went_well_clears_it() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.db
        .strike_wait_step(("sync", "found"), 3, "h1", later(1))
        .await
        .unwrap();
    let poked = |error: &str, failures| {
        worker_message::Message::TriggerPoked(pb::TriggerPoked {
            dag_id: assign.dag_id.clone(),
            instance_id: assign.instance_id.clone(),
            at: None,
            error: error.to_owned(),
            failures,
        })
    };
    core.handle_in_round("w1", poked("ValueError: no", 2), later(2))
        .await
        .unwrap();
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.failures, 2);
    assert_eq!(stored.last_error.as_deref(), Some("ValueError: no"));
    assert_eq!(stored.last_poked_at, Some(later(2)));
    assert_eq!(
        stored.instance_id.as_deref(),
        Some(assign.instance_id.as_str()),
        "it goes on"
    );
    core.handle_in_round("w1", poked("", 0), later(3))
        .await
        .unwrap();
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.failures, 0);
    assert_eq!(stored.last_error, None);
    assert_eq!(
        core.db.wait_step_strikes("sync", "found").await.unwrap(),
        None
    );
}

#[tokio::test]
async fn a_heartbeats_poke_reports_are_kept_together_and_a_call_that_went_well_clears_them() {
    // M5.2f: the pokes' reports ride in the heartbeat, stored in one transaction, as a
    // `TriggerPoked` stores each; one of another run of the trigger changes nothing.
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.db
        .strike_wait_step(("sync", "found"), 3, "h1", later(1))
        .await
        .unwrap();
    let beat = |pokes: Vec<pb::TriggerPoked>| {
        worker_message::Message::Heartbeat(pb::Heartbeat {
            running_triggers: vec![assign.instance_id.clone()],
            pokes,
            ..pb::Heartbeat::default()
        })
    };
    let poked = |instance: &str, error: &str, failures| pb::TriggerPoked {
        dag_id: assign.dag_id.clone(),
        instance_id: instance.to_owned(),
        at: None,
        error: error.to_owned(),
        failures,
    };
    let told = core
        .handle(
            "w1",
            beat(vec![
                poked(&assign.instance_id, "ValueError: no", 2),
                poked("another", "", 0),
            ]),
            later(2),
        )
        .await
        .unwrap();
    assert!(told.is_empty(), "its trigger runs there: {told:?}");
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.failures, 2);
    assert_eq!(stored.last_error.as_deref(), Some("ValueError: no"));
    assert_eq!(stored.last_poked_at, Some(later(2)));
    assert!(
        core.db
            .wait_step_strikes("sync", "found")
            .await
            .unwrap()
            .is_some(),
        "a failed call keeps its strikes"
    );
    core.handle(
        "w1",
        beat(vec![poked(&assign.instance_id, "", 0)]),
        later(3),
    )
    .await
    .unwrap();
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!((stored.failures, stored.last_error), (0, None));
    assert_eq!(stored.last_poked_at, Some(later(3)));
    assert_eq!(
        core.db.wait_step_strikes("sync", "found").await.unwrap(),
        None
    );
}

#[tokio::test]
async fn a_trigger_message_wakes_the_trigger_loop_though_it_writes_nothing() {
    // Grok's review of M5.1f2: what a trigger message changes may be in memory only (a call
    // done, a trigger stopping and its slot freed): the trigger loop is told, not left to the
    // next write.
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let wake = core.dispatcher().trigger_wake();
    // The pass that gave the trigger out freed nothing; drop any wake from before.
    let _ = tokio::time::timeout(Duration::from_millis(10), wake.notified()).await;
    core.handle_in_round(
        "w1",
        worker_message::Message::TriggerPoked(pb::TriggerPoked {
            dag_id: assign.dag_id.clone(),
            instance_id: assign.instance_id.clone(),
            at: None,
            error: String::new(),
            failures: 0,
        }),
        later(2),
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(1), wake.notified())
        .await
        .expect("the trigger loop told");
}

#[tokio::test]
async fn a_trigger_outside_its_window_is_looked_at_when_it_opens_and_when_it_closes() {
    // Decision 486: the window's edges are stored as when to look next, so nothing reads in
    // between; a trigger past its window has nothing ahead. (Within one worker lease: a worker
    // silent longer is lost, its trigger forgotten.)
    let mut file = serde_json::to_value(event_file()).unwrap();
    file["dags"][0]["trigger"]["start"] = json!(later(10).to_string());
    file["dags"][0]["trigger"]["end"] = json!(later(40).to_string());
    let file = serde_json::from_value(file).unwrap();
    let mut core = with_dag_of(&file).await;
    let dag = DagId::new("sync").unwrap();
    core.db.set_paused(&dag, false).await.unwrap();
    assert_eq!(
        assign_of(&core.tick(later(1)).await.unwrap()),
        None,
        "not open yet"
    );
    assert_eq!(core.db.next_fires().await.unwrap()[&dag], Some(later(10)));
    assert!(
        assign_of(&core.tick(later(10)).await.unwrap()).is_some(),
        "open"
    );
    assert_eq!(core.db.next_fires().await.unwrap()[&dag], Some(later(40)));
    let told = core.tick(later(41)).await.unwrap();
    assert!(
        told.iter()
            .any(|o| matches!(message(o), master_message::Message::CancelTrigger(_))),
        "closed: stopped"
    );
    assert_eq!(
        core.db.next_fires().await.unwrap()[&dag],
        Some(schedr_db::dags::NO_FIRE)
    );
}

#[tokio::test]
async fn a_generator_finding_nothing_for_its_idle_time_starts_again() {
    let mut file = serde_json::to_value(event_file()).unwrap();
    file["dags"][0]["trigger"]["restart_if_idle_ms"] = json!(60_000);
    let file = serde_json::from_value(file).unwrap();
    let mut core = with_dag_of(&file).await;
    core.db
        .set_paused(&DagId::new("sync").unwrap(), false)
        .await
        .unwrap();
    // Decision 486: when to look again is stored, the idle time from its start or last event.
    let look = |core: &MasterCore| {
        let db = core.db.clone();
        async move { db.next_fires().await.unwrap()[&DagId::new("sync").unwrap()] }
    };
    let first = assign_of(&core.tick(later(1)).await.unwrap()).unwrap();
    assert_eq!(look(&core).await, Some(later(61)), "60 s after its start");
    assert_eq!(assign_of(&core.tick(later(30)).await.unwrap()), None);
    core.handle_in_round("w1", found(&first, 1, "a"), later(40))
        .await
        .unwrap();
    assert_eq!(
        assign_of(&core.tick(later(80)).await.unwrap()),
        None,
        "it found one"
    );
    assert_eq!(look(&core).await, Some(later(100)), "60 s after its event");
    // Its worker beats on, running it (decision note 52: a run nothing vouches for is let go).
    let beat = worker_message::Message::Heartbeat(pb::Heartbeat {
        running_triggers: vec![first.instance_id.clone()],
        ..pb::Heartbeat::default()
    });
    core.handle_in_round("w1", beat, later(110)).await.unwrap();
    let told = core.tick(later(120)).await.unwrap();
    assert_eq!(
        look(&core).await,
        Some(later(180)),
        "60 s after its restart"
    );
    assert!(
        told.iter()
            .any(|o| matches!(message(o), master_message::Message::CancelTrigger(_)))
    );
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.last_restart_at, Some(later(120)));
    let again = assign_of(&told).expect("from its bookmark, at once");
    assert_eq!(again.after.as_deref(), Some("a"));
}

#[tokio::test]
async fn a_trigger_told_to_stop_keeps_its_slot_and_its_strike_counts() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let dag = DagId::new("sync").unwrap();
    core.db.set_paused(&dag, true).await.unwrap();
    core.tick(later(2)).await.unwrap();
    assert_eq!(
        core.dispatcher.worker("w1").unwrap().wait_steps.len(),
        1,
        "its worker counts it until it has ended"
    );
    let mut stopped = stopped_with(&assign, "", true);
    let worker_message::Message::TriggerStopped(one) = &mut stopped else {
        unreachable!()
    };
    one.code_hash = String::new();
    core.handle_in_round("w1", stopped, later(3)).await.unwrap();
    assert_eq!(core.dispatcher.worker("w1").unwrap().wait_steps.len(), 0);
    let strikes = core.db.wait_step_strikes("sync", "found").await.unwrap();
    assert_eq!(strikes.unwrap().strikes, 1);
}

#[tokio::test]
async fn a_stop_stored_whose_commit_answer_is_lost_is_not_handled_twice() {
    // Codex's review of M5.2h: the trigger messages' transaction stores a struck stop and its
    // answer is lost. Memory stays as it changed (the slot free, the stop no longer awaited) and
    // the stream ends; the worker's resend then counts no second strike and frees no slot again.
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let dag = DagId::new("sync").unwrap();
    core.db.set_paused(&dag, true).await.unwrap();
    core.tick(later(2)).await.unwrap();
    let mut stopped = stopped_with(&assign, "", true);
    let worker_message::Message::TriggerStopped(one) = &mut stopped else {
        unreachable!()
    };
    one.code_hash = String::new();
    core.db.lose_commit_answer();
    let failed = core
        .handle_triggers("w1", vec![stopped.clone()], later(3))
        .await;
    assert!(matches!(failed, Err(super::TriggersFailed::Unknown(_))));
    assert_eq!(core.dispatcher.worker("w1").unwrap().wait_steps.len(), 0);
    let db = core.db.clone();
    let strikes = || {
        let db = db.clone();
        async move {
            db.wait_step_strikes("sync", "found")
                .await
                .unwrap()
                .unwrap()
                .strikes
        }
    };
    assert_eq!(strikes().await, 1);
    core.handle_in_round("w1", stopped, later(4)).await.unwrap();
    assert_eq!(strikes().await, 1, "the resend counts no second strike");
    assert_eq!(core.dispatcher.worker("w1").unwrap().wait_steps.len(), 0);
}

#[tokio::test]
async fn events_past_the_queue_limit_stop_the_trigger_at_once() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let settings = Settings {
        max_queued_events: 2,
        ..Settings::default()
    };
    let mut core = MasterCore::new(db, settings);
    let (_, outgoing) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    core.upload(upload_of(&job.parse_job_id, &event_file()), ts(NOW))
        .await
        .unwrap();
    let dag = DagId::new("sync").unwrap();
    core.db.set_paused(&dag, false).await.unwrap();
    let assign = assign_of(&core.tick(later(1)).await.unwrap()).unwrap();
    for (seq, key) in [(1, "a"), (2, "b")] {
        let answer = core
            .handle_in_round("w1", found(&assign, seq, key), later(2))
            .await
            .unwrap();
        assert_eq!(ack_of(&answer), Some(seq));
    }
    let answer = core
        .handle_in_round("w1", found(&assign, 3, "c"), later(2))
        .await
        .unwrap();
    assert_eq!(ack_of(&answer), None);
    assert!(matches!(
        message(&answer[0]),
        master_message::Message::CancelTrigger(_)
    ));
    assert_eq!(core.db.queued_runs(&dag).await.unwrap().len(), 2);
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.bookmark.as_deref(), Some("b"));
    assert_eq!(stored.stopped_why.as_deref(), Some("back_pressure"));
}

#[tokio::test]
async fn events_together_past_the_queue_limit_stop_the_trigger_where_alone_they_would() {
    // M5.2h: in one transaction the third event sees the two runs the first two queued. M5.2h2:
    // the fourth, sent behind it before the stop was known, is acknowledged and not stored: the
    // restarted trigger finds it again from its bookmark.
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let settings = Settings {
        max_queued_events: 2,
        ..Settings::default()
    };
    let mut core = MasterCore::new(db, settings);
    let (_, outgoing) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    core.upload(upload_of(&job.parse_job_id, &event_file()), ts(NOW))
        .await
        .unwrap();
    let dag = DagId::new("sync").unwrap();
    core.db.set_paused(&dag, false).await.unwrap();
    let assign = assign_of(&core.tick(later(1)).await.unwrap()).unwrap();
    let messages = [(1, "a"), (2, "b"), (3, "c"), (4, "d")]
        .into_iter()
        .map(|(seq, key)| found(&assign, seq, key))
        .collect();
    let answer = core
        .handle_triggers("w1", messages, later(2))
        .await
        .unwrap();
    let acks: Vec<u64> = answer
        .iter()
        .filter_map(|o| match message(o) {
            master_message::Message::TriggerEventAck(ack) => Some(ack.seq),
            _ => None,
        })
        .collect();
    assert_eq!(acks, [1, 2, 4]);
    assert!(
        answer
            .iter()
            .any(|o| matches!(message(o), master_message::Message::CancelTrigger(_)))
    );
    assert_eq!(core.db.queued_runs(&dag).await.unwrap().len(), 2);
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.bookmark.as_deref(), Some("b"));
    assert_eq!(stored.stopped_why.as_deref(), Some("back_pressure"));
}

/// A trigger's DAG as [`with_trigger`] gives it, with at most `max_queued` queued event runs.
async fn trigger_with_limit(max_queued: u32) -> (MasterCore, pb::AssignTrigger) {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let settings = Settings {
        max_queued_events: max_queued,
        ..Settings::default()
    };
    let mut core = MasterCore::new(db, settings);
    let (_, outgoing) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    core.upload(upload_of(&job.parse_job_id, &event_file()), ts(NOW))
        .await
        .unwrap();
    let dag = DagId::new("sync").unwrap();
    core.db.set_paused(&dag, false).await.unwrap();
    let assign = assign_of(&core.tick(later(1)).await.unwrap()).unwrap();
    (core, assign)
}

/// What a trigger's events left: the runs (kind, state, moment, window, key), the events
/// (key, data, moment) and the trigger's row, without what is random (IDs).
async fn trigger_state(core: &MasterCore) -> Vec<String> {
    let schedr_db::Pool::Sqlite(pool) = core.db.pool().clone() else {
        unreachable!("the tests' database is SQLite")
    };
    let mut state: Vec<String> = sqlx::query_as::<_, (String, String, String, String, String)>(
        "SELECT kind, state, planned_for, since, json_extract(event, '$.key') FROM runs \
         ORDER BY json_extract(event, '$.key')",
    )
    .fetch_all(&pool)
    .await
    .unwrap()
    .into_iter()
    .map(|run| format!("run {run:?}"))
    .collect();
    state.extend(
        sqlx::query_as::<_, (String, String, Option<String>)>(
            "SELECT key, data, at FROM events ORDER BY key",
        )
        .fetch_all(&pool)
        .await
        .unwrap()
        .into_iter()
        .map(|event| format!("event {event:?}")),
    );
    let record = core.db.trigger("sync").await.unwrap().unwrap();
    state.push(format!(
        "trigger bookmark {:?} planned {:?} failures {} stopped {:?} error {:?} held {}",
        record.bookmark,
        record.last_planned_for,
        record.failures,
        record.stopped_why,
        record.last_error,
        record.instance_id.is_some()
    ));
    state
}

/// What the master answered, by kind: acknowledgements by sequence, the rest by name.
fn answered(outgoing: &[Outgoing]) -> Vec<String> {
    outgoing
        .iter()
        .map(|o| match message(o) {
            master_message::Message::TriggerEventAck(ack) => format!("ack {}", ack.seq),
            other => format!("{other:?}").split('(').next().unwrap().to_owned(),
        })
        .collect()
}

/// An event found at `at` seconds past [`NOW`] (`None`: no moment of its own).
fn found_at(assign: &pb::AssignTrigger, seq: u64, key: &str, at: Option<i64>) -> pb::TriggerEvent {
    let worker_message::Message::TriggerEvent(mut event) = found(assign, seq, key) else {
        unreachable!()
    };
    event.at = at.map(|s| prost_types::Timestamp {
        seconds: later(s).as_second(),
        nanos: 0,
    });
    event
}

/// M5.2h3: `events` stored together leave what they leave one by one, answered alike.
async fn together_as_alone(max_queued: u32, events: &[(&str, Option<i64>)]) {
    let (mut together, assign) = Box::pin(trigger_with_limit(max_queued)).await;
    let (mut alone, assign_alone) = Box::pin(trigger_with_limit(max_queued)).await;
    let of = |assign: &pb::AssignTrigger| -> Vec<worker_message::Message> {
        events
            .iter()
            .zip(1..)
            .map(|((key, at), seq)| {
                worker_message::Message::TriggerEvent(found_at(assign, seq, key, *at))
            })
            .collect()
    };
    let batch = together
        .handle_triggers("w1", of(&assign), later(2))
        .await
        .unwrap();
    let mut one_by_one = Vec::new();
    for message in of(&assign_alone) {
        one_by_one.extend(
            alone
                .handle_in_round("w1", message, later(2))
                .await
                .unwrap(),
        );
    }
    assert_eq!(answered(&batch), answered(&one_by_one), "{events:?}");
    assert_eq!(
        trigger_state(&together).await,
        trigger_state(&alone).await,
        "{events:?}"
    );
}

#[tokio::test]
async fn an_instances_events_naming_two_dags_are_stored_as_one_by_one() {
    // Codex's review of M5.2h3: grouped by instance only, both were taken for the first's DAG.
    for wrong_first in [false, true] {
        let (mut together, assign) = Box::pin(trigger_with_limit(0)).await;
        let (mut alone, assign_alone) = Box::pin(trigger_with_limit(0)).await;
        let of = |assign: &pb::AssignTrigger| {
            let right = found_at(assign, 1, "a", None);
            let mut wrong = found_at(assign, 2, "b", None);
            wrong.dag_id = "absent".to_owned();
            let mut both = vec![right, wrong];
            if wrong_first {
                both.reverse();
            }
            both.into_iter()
                .map(worker_message::Message::TriggerEvent)
                .collect::<Vec<_>>()
        };
        together
            .handle_triggers("w1", of(&assign), later(2))
            .await
            .unwrap();
        for message in of(&assign_alone) {
            alone
                .handle_in_round("w1", message, later(2))
                .await
                .unwrap();
        }
        assert_eq!(
            trigger_state(&together).await,
            trigger_state(&alone).await,
            "wrong first: {wrong_first}"
        );
    }
}

#[tokio::test]
async fn a_triggers_events_stored_together_leave_what_one_by_one_leaves() {
    // New keys, a repeat (also within the batch), moments out of order (each run's window from
    // the previous new one's), none at all.
    Box::pin(together_as_alone(
        0,
        &[
            ("a", Some(10)),
            ("b", Some(20)),
            ("a", Some(30)),
            ("c", Some(15)),
        ],
    ))
    .await;
    Box::pin(together_as_alone(
        0,
        &[("a", None), ("b", None), ("b", None)],
    ))
    .await;
    // The queue's limit reached partway: those after it acknowledged, not stored.
    Box::pin(together_as_alone(
        2,
        &[
            ("a", Some(1)),
            ("a", Some(2)),
            ("b", Some(3)),
            ("c", Some(4)),
            ("d", Some(5)),
        ],
    ))
    .await;
    Box::pin(together_as_alone(1, &[("a", None), ("b", None)])).await;
    // An event that can't be one (no key) partway, and first.
    Box::pin(together_as_alone(
        0,
        &[("a", Some(1)), ("", Some(2)), ("b", Some(3))],
    ))
    .await;
    Box::pin(together_as_alone(0, &[("", None), ("a", None)])).await;
}

/// [`dag_file`] with `sync` started by runs of `orders` (`run_of`), and `orders` beside it.
fn run_of_file(run_of: &serde_json::Value) -> ParsedFile {
    let mut file = serde_json::to_value(dag_file()).unwrap();
    let mut orders = file["dags"][0].clone();
    orders["id"] = json!("orders");
    orders["max_active_runs"] = json!(5);
    file["dags"][0]["trigger"] = json!({"kind": "run_of", "run_of": run_of});
    file["dags"][0]["max_active_runs"] = json!(5);
    file["dags"].as_array_mut().unwrap().push(orders);
    serde_json::from_value(file).unwrap()
}

/// A run of `orders` planned for `planned_for` that succeeded at `ended`.
async fn orders_succeeded(core: &MasterCore, planned_for: Timestamp, ended: Timestamp) -> String {
    let orders = DagId::new("orders").unwrap();
    let version = core
        .db
        .stored_dag(&orders)
        .await
        .unwrap()
        .unwrap()
        .current
        .unwrap()
        .version_id;
    let run_id = core
        .db
        .insert_run(&schedr_db::runs::NewRun {
            params: &schedr_db::runs::NO_PARAMS,
            event: None,
            dag_id: &orders,
            dag_version_id: &version,
            kind: schedr_model::RunKind::Manual,
            state: schedr_model::RunState::Running,
            planned_for,
            since: planned_for,
            triggered_at: planned_for,
            triggered_by: "anna",
            parent_run_id: None,
            backfill_id: None,
        })
        .await
        .unwrap()
        .unwrap();
    core.db
        .finish_run(&run_id, schedr_model::RunState::Success, ended)
        .await
        .unwrap();
    run_id
}

async fn sync_runs(core: &MasterCore) -> Vec<(Timestamp, schedr_model::RunKind)> {
    let sync = DagId::new("sync").unwrap();
    let mut runs: Vec<_> = core
        .db
        .dag_runs(&sync, None, 50)
        .await
        .unwrap()
        .into_iter()
        .map(|run| (run.planned_for, run.kind))
        .collect();
    runs.sort_by_key(|(at, _)| *at);
    runs
}

#[tokio::test]
async fn a_dag_started_by_runs_of_another_starts_once_for_each_that_succeeds_while_live() {
    let mut core = with_dag_of(&run_of_file(&json!({"dag": "orders", "lag_ms": 3_600_000}))).await;
    let sync = DagId::new("sync").unwrap();
    // Before it is live: not caught up.
    orders_succeeded(&core, ts("2026-10-20T00:00:00Z"), ts(NOW)).await;
    for dag in ["sync", "orders"] {
        core.db
            .set_paused_at(&DagId::new(dag).unwrap(), false, later(1))
            .await
            .unwrap();
    }
    core.tick(later(1)).await.unwrap();
    core.tick(later(2)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 0);
    let theirs = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(3)).await;
    core.tick(later(4)).await.unwrap();
    core.tick(later(5)).await.unwrap();
    let runs = sync_runs(&core).await;
    assert_eq!(runs.len(), 1, "once, however many passes see it");
    // The run that started it is its parent, linked both ways.
    let started = core.db.dag_runs(&sync, None, 1).await.unwrap().remove(0);
    assert_eq!(started.parent_run_id.as_deref(), Some(theirs.as_str()));
    assert_eq!(
        runs[0].0,
        ts("2026-10-21T01:00:00Z"),
        "planned for its own plus lag"
    );
    // Paused, what ends meanwhile is never caught up.
    core.db.set_paused_at(&sync, true, later(6)).await.unwrap();
    orders_succeeded(&core, ts("2026-10-22T00:00:00Z"), later(7)).await;
    core.tick(later(8)).await.unwrap();
    core.db.set_paused_at(&sync, false, later(9)).await.unwrap();
    core.tick(later(9)).await.unwrap();
    core.tick(later(10)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 1);
}

/// [`dag_file`] with `sync` started by events named `paid` (decision 354).
fn event_named_file() -> ParsedFile {
    let mut file = serde_json::to_value(dag_file()).unwrap();
    file["dags"][0]["trigger"] = json!({"kind": "event_named", "event": {"name": "paid"}});
    file["dags"][0]["max_active_runs"] = json!(5);
    serde_json::from_value(file).unwrap()
}

async fn post(core: &MasterCore, key: &str, at: Timestamp, posted_at: Timestamp) {
    let event = schedr_db::named_events::NewNamedEvent {
        name: "paid",
        key,
        data: &json!({"amount": 40}),
        at,
    };
    core.db
        .post_named_event(&event, "anna", None, posted_at)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_dag_started_by_named_events_starts_once_per_key_posted_while_live() {
    let mut core = with_dag_of(&event_named_file()).await;
    let sync = DagId::new("sync").unwrap();
    // Before it is live: not caught up.
    post(&core, "o-0", ts(NOW), ts(NOW)).await;
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    core.tick(later(1)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 0);
    post(&core, "o-1", ts("2026-10-21T00:00:00Z"), later(2)).await;
    // The same key again (a new event, decision 354), and another one: one run more.
    post(&core, "o-1", ts("2026-10-21T00:00:00Z"), later(3)).await;
    post(&core, "o-2", ts("2026-10-22T00:00:00Z"), later(3)).await;
    core.tick(later(4)).await.unwrap();
    core.tick(later(5)).await.unwrap();
    let runs = sync_runs(&core).await;
    assert_eq!(
        runs.iter().map(|(at, _)| *at).collect::<Vec<_>>(),
        [ts("2026-10-21T00:00:00Z"), ts("2026-10-22T00:00:00Z")],
        "one per key, planned for when it happened"
    );
    let event = core
        .db
        .stored_events_of("sync", "o-1", None)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(event.data, json!({"amount": 40}));
    // Paused, what is posted meanwhile is never caught up.
    core.db.set_paused_at(&sync, true, later(6)).await.unwrap();
    post(&core, "o-3", later(7), later(7)).await;
    core.tick(later(8)).await.unwrap();
    core.db.set_paused_at(&sync, false, later(9)).await.unwrap();
    core.tick(later(9)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 2);
    post(&core, "o-4", later(10), later(10)).await;
    core.tick(later(11)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 3);
}

#[tokio::test]
async fn a_pass_stores_its_named_events_runs_together() {
    // B319: one transaction for each event's run held an `EventNamed` DAG to about 35 runs a
    // second, so a burst of messages waited seconds to start; a pass's runs are stored at once.
    let mut core = with_dag_of(&event_named_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    core.tick(later(1)).await.unwrap();
    let before = core.db.writes_ended();
    core.tick(later(2)).await.unwrap();
    let idle = core.db.writes_ended() - before;
    for n in 0..40 {
        post(&core, &format!("o-{n}"), later(3), later(3)).await;
    }
    let before = core.db.writes_ended();
    core.tick(later(4)).await.unwrap();
    let busy = core.db.writes_ended() - before;
    assert_eq!(sync_runs(&core).await.len(), 40, "a run for each key");
    assert!(
        busy <= idle + 5,
        "40 events' runs took {busy} write transactions, an idle tick {idle}"
    );
}

#[tokio::test]
async fn a_pass_stores_its_run_of_runs_together() {
    // B319's rule for `RunOf` too: a pass's runs stored at once, not one transaction each.
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let mut core = MasterCore::new(db, Settings::default());
    let (_, outgoing) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    let file = run_of_file(&json!({"dag": "orders"}));
    core.upload(upload_of(&job.parse_job_id, &file), ts(NOW))
        .await
        .unwrap();
    core.db
        .set_paused_at(&DagId::new("sync").unwrap(), false, later(1))
        .await
        .unwrap();
    core.tick(later(1)).await.unwrap();
    let before = core.db.writes_ended();
    core.tick(later(2)).await.unwrap();
    let idle = core.db.writes_ended() - before;
    for minute in 0..40 {
        let planned_for = ts(&format!("2026-10-21T00:{minute:02}:00Z"));
        orders_succeeded(&core, planned_for, later(3)).await;
    }
    let before = core.db.writes_ended();
    core.tick(later(4)).await.unwrap();
    let busy = core.db.writes_ended() - before;
    assert_eq!(sync_runs(&core).await.len(), 40, "a run for each");
    assert!(
        busy <= idle + 5,
        "40 runs' runs took {busy} write transactions, an idle tick {idle}"
    );
}

#[tokio::test]
async fn a_dag_started_by_runs_of_another_queues_no_more_than_the_limit_in_one_pass() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let settings = Settings {
        max_queued_events: 2,
        ..Settings::default()
    };
    let mut core = MasterCore::new(db, settings);
    let (_, outgoing) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    let file = run_of_file(&json!({"dag": "orders"}));
    core.upload(upload_of(&job.parse_job_id, &file), ts(NOW))
        .await
        .unwrap();
    core.db
        .set_paused_at(&DagId::new("sync").unwrap(), false, later(1))
        .await
        .unwrap();
    for day in 21..24 {
        let planned_for = ts(&format!("2026-10-{day}T00:00:00Z"));
        orders_succeeded(&core, planned_for, later(2)).await;
    }
    core.tick(later(3)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 2, "the limit, not the three");
}

#[tokio::test]
async fn a_run_of_a_dag_started_by_another_can_be_run_again_by_hand_with_its_event() {
    let mut core = with_dag_of(&run_of_file(&json!({"dag": "orders"}))).await;
    core.db
        .set_paused_at(&DagId::new("sync").unwrap(), false, later(1))
        .await
        .unwrap();
    let other = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    core.tick(later(3)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 1);
    let command = schedr_model::commands::Command::TriggerRun {
        event: Some(schedr_model::commands::AskedEvent::Stored {
            key: other,
            name: None,
        }),
        params: None,
        dag_id: DagId::new("sync").unwrap(),
        planned_for: Some(ts("2026-10-20T00:00:00Z")),
    };
    let id = core
        .db
        .insert_command(&command, "anna", later(4))
        .await
        .unwrap();
    core.tick(later(5)).await.unwrap();
    let record = core.db.command(&id).await.unwrap().unwrap();
    assert_eq!(
        (record.status, record.reason),
        (CommandStatus::Applied, None)
    );
    assert_eq!(sync_runs(&core).await.len(), 2);
}

#[tokio::test]
async fn a_dag_started_by_runs_of_another_starts_once_even_when_the_events_are_gone() {
    let mut core = with_dag_of(&run_of_file(&json!({"dag": "orders"}))).await;
    core.db
        .set_paused_at(&DagId::new("sync").unwrap(), false, later(1))
        .await
        .unwrap();
    orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    orders_succeeded(&core, ts("2026-10-20T00:00:00Z"), later(2)).await;
    core.tick(later(3)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 2);
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    let pool = pool.clone();
    sqlx::query("DELETE FROM events")
        .execute(&pool)
        .await
        .unwrap();
    core.tick(later(4)).await.unwrap();
    core.tick(later(5)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 2, "kept events or not");
}

#[tokio::test]
async fn what_a_worker_reports_for_people_is_kept_within_limits() {
    // B183: a worker that lies could store megabytes of hosts or warnings on each heartbeat.
    let mut core = with_dag().await;
    let host = pb::WatcherHost {
        code: "é".repeat(5000),
        wait_steps: 1,
        threads: 1,
        tied_threads: 0,
        memory_bytes: 0,
        hosts_lost: 0,
    };
    let beat = worker_message::Message::Heartbeat(pb::Heartbeat {
        watcher_hosts: vec![host; 300],
        ..pb::Heartbeat::default()
    });
    core.handle_in_round("w1", beat, later(1)).await.unwrap();
    let warning = pb::WorkerWarning {
        kind: "fork_server_disabled".to_owned(),
        interpreter: "python".to_owned(),
        message: "x".repeat(10_000),
    };
    let report = worker_message::Message::Warnings(pb::Warnings {
        warnings: vec![warning; 300],
    });
    core.handle_in_round("w1", report, later(2)).await.unwrap();
    // The hosts written off the core's lock (decision note 64).
    core.registry_flushed().await;
    let workers = core.db.workers().await.unwrap();
    let w1 = workers.iter().find(|w| w.id == "w1").unwrap();
    assert_eq!(w1.watcher_hosts.len(), 256);
    assert_eq!(
        w1.watcher_hosts[0].code.chars().count(),
        4096,
        "cut at a character"
    );
    assert_eq!(w1.warnings.len(), 256);
    assert_eq!(w1.warnings[0].message.len(), 4096);
    assert_eq!(w1.warnings[0].kind, "fork_server_disabled");
    let cached = &core.connections["w1"].watcher_hosts;
    assert_eq!(
        (cached.len(), cached[0].code.chars().count()),
        (256, 4096),
        "nor kept whole in memory"
    );
    // DN37: its services' counts as many and as long as kept, in the dispatcher's memory.
    let services = (0..300)
        .map(|i| pb::ServiceReadies {
            name: format!("{i:04}{}", "s".repeat(5000)),
            readies: 1,
        })
        .collect();
    let beat = worker_message::Message::Heartbeat(pb::Heartbeat {
        services,
        ..pb::Heartbeat::default()
    });
    core.handle_in_round("w1", beat, later(3)).await.unwrap();
    let readies = &core.dispatcher.worker("w1").unwrap().service_readies;
    assert_eq!(readies.len(), 256);
    assert!(readies.keys().all(|name| name.chars().count() == 4096));
}

#[tokio::test]
async fn a_registration_over_the_limits_is_refused_not_stored() {
    // B183: what a worker registers with is kept and matched on, so it isn't cut but refused.
    let mut core = core().await;
    let long = "q".repeat(4097);
    let cases = [
        pb::Register {
            schedr_version: long.clone(),
            ..register("w1", "i1", vec![])
        },
        pb::Register {
            queues: vec![long.clone()],
            ..register("w1", "i1", vec![])
        },
        pb::Register {
            queues: (0..257).map(|n| format!("q{n}")).collect(),
            ..register("w1", "i1", vec![])
        },
        pb::Register {
            log_endpoint: long.clone(),
            ..register("w1", "i1", vec![])
        },
        pb::Register {
            config_json: format!("\"{}\"", "c".repeat(256 * 4096)),
            ..register("w1", "i1", vec![])
        },
        // Its running triggers too (agy's review of M5.2k): past the records and twice its
        // watcher slots, or one too long.
        pb::Register {
            running_triggers: (0..257).map(|n| format!("t{n}")).collect(),
            watcher_slots: 100,
            ..register("w1", "i1", vec![])
        },
        pb::Register {
            running_triggers: vec![long.clone()],
            ..register("w1", "i1", vec![])
        },
    ];
    for case in cases {
        let refused = core.register(&case, ts(NOW)).await.unwrap_err();
        assert!(matches!(refused, CoreError::Refused(_)), "{refused}");
    }
    assert_eq!(core.db.workers().await.unwrap(), []);
    assert!(
        core.register(&register("w1", "i1", vec![]), ts(NOW))
            .await
            .is_ok()
    );
    // Many watcher slots: as many running triggers as twice them are taken.
    let many = pb::Register {
        running_triggers: (0..600).map(|n| format!("t{n}")).collect(),
        watcher_slots: 300,
        ..register("w2", "i2", vec![])
    };
    assert!(core.register(&many, ts(NOW)).await.is_ok());
}

/// [`run_of_file`] with `sync` started by an `@trigger(wait_for=RunOf("orders"))` instead.
fn waiting_trigger_file(run_retries: Option<u32>) -> ParsedFile {
    let mut file = serde_json::to_value(run_of_file(&json!({"dag": "orders"}))).unwrap();
    let mut trigger = json!({
        "kind": "event",
        "task": {
            "id": "on_orders", "kind": "sensor", "mode": "loop",
            "arguments": {"least": {"literal": 5}},
            "wait_for": {"run_of": {"dag": "orders"}, "param": "run"},
            "settings": {
                "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                "queue": "default", "max_output_size": 1_048_576
            },
            "output_type": {"type": "none"}
        }
    });
    if let Some(retries) = run_retries {
        trigger["run_retries"] = json!(retries);
    }
    file["dags"][0]["trigger"] = trigger;
    serde_json::from_value(file).unwrap()
}

/// A waiting trigger's call that returned: done with its run.
fn returned(assign: &pb::AssignTrigger) -> worker_message::Message {
    worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        done: true,
        ..pb::TriggerStopped::default()
    })
}

/// The run an `AssignTrigger` hands its function, by its ID.
fn handed_run(assign: &pb::AssignTrigger) -> String {
    let task: serde_json::Value = serde_json::from_slice(&assign.task_json).unwrap();
    task["arguments"]["run"]["literal"]["run_id"]
        .as_str()
        .unwrap_or_else(|| panic!("no run handed: {task}"))
        .to_owned()
}

/// `sync` and `orders` live from `later(1)`, with a waiting trigger.
async fn with_waiting_trigger(run_retries: Option<u32>) -> MasterCore {
    let core = with_dag_of(&waiting_trigger_file(run_retries)).await;
    for dag in ["sync", "orders"] {
        core.db
            .set_paused_at(&DagId::new(dag).unwrap(), false, later(1))
            .await
            .unwrap();
    }
    core
}

#[tokio::test]
async fn a_trigger_waiting_for_runs_is_called_once_for_each_that_ends_with_it() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    assert!(
        assign_of(&core.tick(later(2)).await.unwrap()).is_none(),
        "nothing ended: not called"
    );
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(3)).await;
    let second = orders_succeeded(&core, ts("2026-10-22T00:00:00Z"), later(4)).await;
    let assign = assign_of(&core.tick(later(5)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&assign), first, "oldest first");
    let task: serde_json::Value = serde_json::from_slice(&assign.task_json).unwrap();
    assert_eq!(task["arguments"]["least"], json!({"literal": 5}));
    assert!(
        assign_of(&core.tick(later(6)).await.unwrap()).is_none(),
        "one call at a time"
    );
    // Its event, keyed by the run, then a clean end: the next call gets the next run.
    let answer = core
        .handle_in_round("w1", found(&assign, 1, &first), later(6))
        .await
        .unwrap();
    assert_eq!(ack_of(&answer), Some(1));
    core.handle_in_round("w1", returned(&assign), later(6))
        .await
        .unwrap();
    let next = assign_of(&core.tick(later(7)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&next), second);
    core.handle_in_round("w1", returned(&next), later(7))
        .await
        .unwrap();
    assert!(assign_of(&core.tick(later(8)).await.unwrap()).is_none());
    assert_eq!(
        sync_runs(&core).await.len(),
        1,
        "the second call started none"
    );
    let record = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(record.failures, 0);
    // Each call's run ended, passed or not (agy's review of M5.2k: a passed one stayed
    // "running", never pruned).
    let runs = core.db.trigger_runs("sync", 10).await.unwrap();
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|r| r.ended_at.is_some()), "{runs:?}");
}

#[tokio::test]
async fn a_trigger_waiting_for_runs_gets_the_same_run_after_failing_until_its_retries_are_used() {
    let mut core = Box::pin(with_waiting_trigger(Some(1))).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let second = orders_succeeded(&core, ts("2026-10-22T00:00:00Z"), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&assign), first);
    core.handle_in_round(
        "w1",
        stopped_with(&assign, "trigger_failed", false),
        later(3),
    )
    .await
    .unwrap();
    assert!(
        assign_of(&core.tick(later(4)).await.unwrap()).is_none(),
        "after its wait"
    );
    let again = assign_of(&core.tick(later(60)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&again), first, "the same run, tried again");
    core.handle_in_round(
        "w1",
        stopped_with(&again, "trigger_failed", false),
        later(60),
    )
    .await
    .unwrap();
    let record = core.db.trigger("sync").await.unwrap().unwrap();
    let error = record.last_error.unwrap();
    assert!(
        error.contains(&format!("passed run {first}")) && error.contains("failed 2 times"),
        "{error}"
    );
    assert_eq!(record.failures, 0);
    let next = assign_of(&core.tick(later(61)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&next), second, "passed: the next at once");
    // The passed call's run ended with why; the new one runs, the only one open.
    let runs = core.db.trigger_runs("sync", 10).await.unwrap();
    let open: Vec<&str> = runs
        .iter()
        .filter(|r| r.ended_at.is_none())
        .map(|r| r.instance_id.as_str())
        .collect();
    assert_eq!(open, [next.instance_id.as_str()], "{runs:?}");
    let passed = runs
        .iter()
        .find(|r| r.instance_id == again.instance_id)
        .unwrap();
    assert!(
        passed
            .error
            .as_deref()
            .is_some_and(|e| e.contains("failed 2 times")),
        "{passed:?}"
    );
}

#[tokio::test]
async fn skip_passes_the_run_a_trigger_keeps_failing_on_but_not_while_it_is_called() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let second = orders_succeeded(&core, ts("2026-10-22T00:00:00Z"), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    let skip = schedr_model::commands::Command::SkipTriggerRun {
        dag_id: DagId::new("sync").unwrap(),
    };
    let refused = core
        .db
        .insert_command(&skip, "anna", later(4))
        .await
        .unwrap();
    core.tick(later(4)).await.unwrap();
    let record = core.db.command(&refused).await.unwrap().unwrap();
    assert_eq!(record.status, CommandStatus::Rejected);
    assert!(
        record
            .reason
            .as_deref()
            .unwrap_or_default()
            .contains("being called"),
        "{:?}",
        record.reason
    );
    core.handle_in_round(
        "w1",
        stopped_with(&assign, "trigger_failed", false),
        later(4),
    )
    .await
    .unwrap();
    let mut calls = 0;
    for at in [10, 25, 50] {
        let call = assign_of(&core.tick(later(at)).await.unwrap()).unwrap();
        assert_eq!(handed_run(&call), first, "never passed by itself");
        core.handle_in_round(
            "w1",
            stopped_with(&call, "trigger_failed", false),
            later(at),
        )
        .await
        .unwrap();
        calls += 1;
    }
    assert_eq!(calls, 3);
    let skipped = core
        .db
        .insert_command(&skip, "anna", later(55))
        .await
        .unwrap();
    // Applied first in the round, which then calls it for the next run.
    let next = assign_of(&core.tick(later(55)).await.unwrap()).unwrap();
    let record = core.db.command(&skipped).await.unwrap().unwrap();
    assert_eq!(
        (record.status, record.result),
        (CommandStatus::Applied, Some(json!({"run_id": first})))
    );
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert!(stored.last_error.unwrap().starts_with(&format!(
        "passed run {first}: skipped by anna (command {skipped})"
    )));
    assert_eq!(handed_run(&next), second);
}

#[tokio::test]
async fn a_waiting_trigger_interrupted_or_cancelled_keeps_its_run() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    // Asked to stop by its worker (draining): no error, but not done.
    core.handle_in_round("w1", stopped_with(&assign, "", false), later(3))
        .await
        .unwrap();
    let again = assign_of(&core.tick(later(4)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&again), first, "not passed");
}

#[tokio::test]
async fn a_waiting_trigger_s_call_ends_with_its_run_passed_or_not_at_all() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let second = orders_succeeded(&core, ts("2026-10-22T00:00:00Z"), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    core.db.fail_write(1);
    assert!(
        core.handle_in_round("w1", returned(&assign), later(3))
            .await
            .is_err()
    );
    let record = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(
        record.instance_id.as_deref(),
        Some(assign.instance_id.as_str()),
        "the call is still held, so its end can come again"
    );
    core.handle_in_round("w1", returned(&assign), later(4))
        .await
        .unwrap();
    let next = assign_of(&core.tick(later(5)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&next), second);
}

#[tokio::test]
async fn a_new_run_after_a_pause_has_its_own_retries_and_a_return_clears_strikes() {
    let mut core = Box::pin(with_waiting_trigger(Some(1))).await;
    orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    core.handle_in_round(
        "w1",
        stopped_with(&assign, "trigger_failed", true),
        later(3),
    )
    .await
    .unwrap();
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, true, later(4)).await.unwrap();
    core.tick(later(4)).await.unwrap();
    core.db.set_paused_at(&sync, false, later(5)).await.unwrap();
    let fresh = orders_succeeded(&core, ts("2026-10-22T00:00:00Z"), later(6)).await;
    let call = assign_of(&core.tick(later(10)).await.unwrap()).unwrap();
    assert_eq!(
        handed_run(&call),
        fresh,
        "the run from before the pause is dropped"
    );
    assert_eq!(call.failures, 0, "the dropped run's failures aren't its");
    core.handle_in_round(
        "w1",
        stopped_with(&call, "trigger_failed", false),
        later(10),
    )
    .await
    .unwrap();
    let retried = assign_of(&core.tick(later(20)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&retried), fresh, "its one retry");
    core.handle_in_round("w1", returned(&retried), later(20))
        .await
        .unwrap();
    let strikes = core
        .db
        .wait_step_strikes("sync", "on_orders")
        .await
        .unwrap();
    assert!(
        strikes.as_ref().is_none_or(|s| s.strikes == 0),
        "a call that returned clears its strikes: {strikes:?}"
    );
}

#[tokio::test]
async fn a_skip_applied_before_its_decision_was_stored_is_applied_again() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    core.handle_in_round(
        "w1",
        stopped_with(&assign, "trigger_failed", false),
        later(3),
    )
    .await
    .unwrap();
    let skip = schedr_model::commands::Command::SkipTriggerRun {
        dag_id: DagId::new("sync").unwrap(),
    };
    let id = core
        .db
        .insert_command(&skip, "anna", later(4))
        .await
        .unwrap();
    // The round passed the run and was cut before storing the decision.
    core.db.mark_applying(&id, later(4)).await.unwrap();
    let active = core
        .db
        .active_dags_of(&[&DagId::new("sync").unwrap()])
        .await
        .unwrap();
    let why = format!("skipped by anna (command {id})");
    crate::core::triggers::pass_handed_run(&core.db, &active[0].dag, &why, None)
        .await
        .unwrap()
        .unwrap();
    core.tick(later(5)).await.unwrap();
    let record = core.db.command(&id).await.unwrap().unwrap();
    assert_eq!(
        (record.status, record.result),
        (CommandStatus::Applied, Some(json!({"run_id": first})))
    );
}

#[tokio::test]
async fn a_call_being_stopped_is_not_made_again_until_it_has_ended() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    core.register(&register("w2", "i2", vec![]), later(3))
        .await
        .unwrap();
    let drain = schedr_model::commands::Command::DrainWorker {
        worker_id: "w1".to_owned(),
    };
    core.db
        .insert_command(&drain, "anna", later(4))
        .await
        .unwrap();
    let told = core.tick(later(4)).await.unwrap();
    assert!(
        told.iter().any(|o| matches!(
            message(o),
            master_message::Message::CancelTrigger(cancel)
                if cancel.instance_id == assign.instance_id
        )),
        "{told:?}"
    );
    assert!(
        assign_of(&told).is_none(),
        "the run isn't called twice: {told:?}"
    );
    assert!(assign_of(&core.tick(later(5)).await.unwrap()).is_none());
    // Its end, cancelled: the run, kept, is called on the other worker.
    core.handle_in_round("w1", stopped_with(&assign, "", false), later(5))
        .await
        .unwrap();
    let again = core.tick(later(6)).await.unwrap();
    let call = assign_of(&again).unwrap();
    assert_eq!(handed_run(&call), first);
    assert!(again.iter().any(|o| o.worker_id == "w2"));
}

#[tokio::test]
async fn a_worker_being_stopped_cant_pass_another_dags_run() {
    let mut file = serde_json::to_value(waiting_trigger_file(None)).unwrap();
    let mut report = file["dags"][0].clone();
    report["id"] = json!("report");
    file["dags"].as_array_mut().unwrap().push(report);
    let file: ParsedFile = serde_json::from_value(file).unwrap();
    let mut core = with_dag_of(&file).await;
    for dag in ["sync", "orders", "report"] {
        core.db
            .set_paused_at(&DagId::new(dag).unwrap(), false, later(1))
            .await
            .unwrap();
    }
    orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let calls = core.tick(later(3)).await.unwrap();
    let calls: Vec<pb::AssignTrigger> = calls
        .iter()
        .filter_map(|o| match message(o) {
            master_message::Message::AssignTrigger(a) => Some(a.clone()),
            _ => None,
        })
        .collect();
    let of = |dag: &str| calls.iter().find(|a| a.dag_id == dag).unwrap().clone();
    let (sync, report) = (of("sync"), of("report"));
    // `report`'s call fails: between calls, its run handed.
    core.handle_in_round(
        "w1",
        stopped_with(&report, "trigger_failed", false),
        later(3),
    )
    .await
    .unwrap();
    let handed = core.db.trigger_run_handed("report").await.unwrap();
    assert!(handed.is_some());
    core.db
        .set_paused_at(&DagId::new("sync").unwrap(), true, later(4))
        .await
        .unwrap();
    core.tick(later(4)).await.unwrap();
    // Told to stop `sync`'s call, the worker names `report`.
    let lie = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: "report".to_owned(),
        instance_id: sync.instance_id.clone(),
        done: true,
        ..pb::TriggerStopped::default()
    });
    core.handle_in_round("w1", lie, later(5)).await.unwrap();
    assert_eq!(
        core.db.trigger_run_handed("report").await.unwrap(),
        handed,
        "another DAG's run stays"
    );
}

#[tokio::test]
async fn a_run_too_big_to_send_is_a_failed_call_that_run_retries_pass() {
    for (retries, passed) in [(None, false), (Some(0), true)] {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        db.migrate().await.unwrap();
        let settings = Settings {
            // Room for results (64 KiB), less than the assignment below.
            max_message_size: 70 * 1024,
            ..Settings::default()
        };
        let mut core = MasterCore::new(db, settings);
        let (_, outgoing) = core
            .register(&register("w1", "i1", vec![]), ts(NOW))
            .await
            .unwrap();
        let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
            panic!("expected AssignParse")
        };
        // Outputs that fit the small limit, or the DAGs aren't taken.
        let mut file = serde_json::to_value(waiting_trigger_file(retries)).unwrap();
        for dag in file["dags"].as_array_mut().unwrap() {
            for task in dag["tasks"].as_array_mut().unwrap() {
                task["settings"]["max_output_size"] = json!(10);
            }
            if dag["trigger"]["kind"] == "event" {
                dag["trigger"]["task"]["settings"]["max_output_size"] = json!(10);
                // With the run, the whole assignment is over the limit.
                dag["trigger"]["task"]["arguments"]["least"] =
                    json!({"literal": "x".repeat(80 * 1024)});
            }
        }
        let file: ParsedFile = serde_json::from_value(file).unwrap();
        core.upload(upload_of(&job.parse_job_id, &file), ts(NOW))
            .await
            .unwrap();
        for dag in ["sync", "orders"] {
            core.db
                .set_paused_at(&DagId::new(dag).unwrap(), false, later(1))
                .await
                .unwrap();
        }
        let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
        let told = core.tick(later(3)).await.unwrap();
        assert!(
            assign_of(&told).is_none(),
            "never sent: it would end the stream"
        );
        let record = core.db.trigger("sync").await.unwrap().unwrap();
        let error = record.last_error.unwrap_or_default();
        assert!(error.contains("a worker takes"), "{error}");
        let handed = core.db.trigger_run_handed("sync").await.unwrap();
        if passed {
            assert_eq!(handed, None, "run_retries=0: passed at once");
            assert!(error.starts_with(&format!("passed run {first}")), "{error}");
        } else {
            assert_eq!(handed.map(|h| h.run), Some(first), "kept, for a skip");
            assert_eq!(record.failures, 1);
        }
    }
}

#[tokio::test]
async fn a_call_a_restarted_master_doesnt_know_holds_back_waiting_triggers_until_it_ends() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    // A worker coming back with a call this master never gave (its DAG unknown here).
    let mut back = register("w2", "i2", vec![]);
    back.running_triggers = vec!["from-before".to_owned()];
    let (_, told) = core.register(&back, later(3)).await.unwrap();
    assert!(
        told.iter().any(|o| matches!(
            message(o),
            master_message::Message::CancelTrigger(cancel) if cancel.instance_id == "from-before"
        )),
        "{told:?}"
    );
    assert!(
        assign_of(&core.tick(later(3)).await.unwrap()).is_none(),
        "it may be this trigger's call, with this run"
    );
    let ended = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: "sync".to_owned(),
        instance_id: "from-before".to_owned(),
        ..pb::TriggerStopped::default()
    });
    core.handle_in_round("w2", ended, later(4)).await.unwrap();
    let call = assign_of(&core.tick(later(5)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&call), first);
}

/// B279: a worker that never stops a call this master doesn't know (decision 520: it may lie)
/// holds back waiting triggers only for the cancel grace and a lease, alive all along.
#[tokio::test]
async fn an_unknown_call_never_stopped_holds_waiting_triggers_back_for_a_bounded_time() {
    // Either grace the larger (agy's review of M5.2j: whoever gave it may have sent either).
    for trigger_grace in [None, Some(Duration::from_secs(90))] {
        Box::pin(held_for_the_larger_grace(trigger_grace)).await;
    }
}

async fn held_for_the_larger_grace(trigger_grace: Option<Duration>) {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    if let Some(grace) = trigger_grace {
        core.settings.trigger_cancel_grace = grace;
    }
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let mut back = register("w2", "i2", vec![]);
    back.running_triggers = vec!["from-before".to_owned()];
    core.register(&back, later(3)).await.unwrap();
    let held = core
        .settings
        .cancel_grace
        .max(core.settings.trigger_cancel_grace)
        .saturating_add(core.settings.lease_timeout)
        .as_secs();
    let held = i64::try_from(held).unwrap();
    // Alive, never stopping it, still reporting it: held until the bound, then not.
    let beat = || {
        worker_message::Message::Heartbeat(pb::Heartbeat {
            running_triggers: vec!["from-before".to_owned()],
            ..pb::Heartbeat::default()
        })
    };
    let mut at = 3;
    while at < 3 + held - 1 {
        at = (at + 10).min(3 + held - 1);
        for worker in ["w1", "w2"] {
            core.handle_in_round(worker, beat(), later(at))
                .await
                .unwrap();
        }
        assert!(
            assign_of(&core.tick(later(at)).await.unwrap()).is_none(),
            "held at {at} s"
        );
    }
    let past = 3 + held + 1;
    for worker in ["w1", "w2"] {
        core.handle_in_round(worker, beat(), later(past))
            .await
            .unwrap();
    }
    let call = assign_of(&core.tick(later(past)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&call), first);
}

#[tokio::test]
async fn an_unknown_call_held_from_its_first_report_whatever_reconnects_came_between() {
    // agy's review of M5.2k: a worker lost and back, still reporting the call it never
    // stops, started the hold again each time.
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let mut back = register("w2", "i2", vec![]);
    back.running_triggers = vec!["from-before".to_owned()];
    core.register(&back, later(3)).await.unwrap();
    let secs = |d: std::time::Duration| i64::try_from(d.as_secs()).unwrap();
    let held = secs(
        core.settings
            .cancel_grace
            .saturating_add(core.settings.lease_timeout),
    );
    let lease = secs(core.settings.lease_timeout);
    let beat = |triggers: Vec<String>| {
        worker_message::Message::Heartbeat(pb::Heartbeat {
            running_triggers: triggers,
            ..pb::Heartbeat::default()
        })
    };
    // w2 silent past its lease: lost; w1 alive.
    let mut at = 3;
    while at < 3 + lease + 5 {
        at += 10;
        core.handle_in_round("w1", beat(vec![]), later(at))
            .await
            .unwrap();
        assert!(
            assign_of(&core.tick(later(at)).await.unwrap()).is_none(),
            "held at {at} s"
        );
    }
    let mut again = register("w2", "i3", vec![]);
    again.running_triggers = vec!["from-before".to_owned()];
    core.register(&again, later(at)).await.unwrap();
    assert!(
        assign_of(&core.tick(later(at)).await.unwrap()).is_none(),
        "back with it: held still"
    );
    let past = 3 + held + 1;
    for worker in ["w1", "w2"] {
        core.handle_in_round(worker, beat(vec!["from-before".to_owned()]), later(past))
            .await
            .unwrap();
    }
    let call =
        assign_of(&core.tick(later(past)).await.unwrap()).expect("held from its first report");
    assert_eq!(handed_run(&call), first);
}

#[tokio::test]
async fn an_event_stored_behind_the_newest_one_seen_still_starts_its_run() {
    // Codex's review: a post's time is taken before its commit, so one can land behind.
    let mut core = with_dag_of(&event_named_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    post(&core, "o-2", later(5), later(5)).await;
    core.tick(later(6)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 1);
    post(&core, "o-1", later(3), later(3)).await;
    core.tick(later(7)).await.unwrap();
    core.tick(later(8)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 2, "the late one too, once");
}

#[tokio::test]
async fn a_repeated_key_leaves_the_next_run_s_window_as_it_was() {
    // Codex's review: a repeat moved the next run's `since`, depending on the passes.
    let mut core = with_dag_of(&event_named_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    post(&core, "o-1", later(2), later(2)).await;
    core.tick(later(3)).await.unwrap();
    post(&core, "o-1", later(4), later(4)).await;
    post(&core, "o-2", later(6), later(6)).await;
    core.tick(later(7)).await.unwrap();
    let runs = core.db.dag_runs(&sync, None, 50).await.unwrap();
    let second = runs.iter().find(|r| r.planned_for == later(6)).unwrap();
    assert_eq!(
        second.since,
        later(2),
        "from the first run's moment, not the repeat's"
    );
}

#[tokio::test]
async fn an_event_s_data_shaped_like_a_tag_reaches_its_run_as_posted() {
    let mut core = with_dag_of(&event_named_file()).await;
    core.db
        .set_paused_at(&DagId::new("sync").unwrap(), false, later(1))
        .await
        .unwrap();
    let event = schedr_db::named_events::NewNamedEvent {
        name: "paid",
        key: "o-1",
        data: &json!({"$dict": {"amount": 40}}),
        at: later(2),
    };
    core.db
        .post_named_event(&event, "anna", None, later(2))
        .await
        .unwrap();
    core.tick(later(3)).await.unwrap();
    let stored = core
        .db
        .stored_events_of("sync", "o-1", None)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(
        stored.data,
        json!({"$dict": {"$dict": {"amount": 40}}}),
        "escaped"
    );
}

#[tokio::test]
async fn an_event_for_a_moment_before_the_last_one_s_has_an_empty_window_not_an_inverted_one() {
    // Grok's review of M4.11e: `since` came after `planned_for`.
    let mut core = with_dag_of(&event_named_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    post(&core, "o-1", later(100), later(2)).await;
    post(&core, "o-2", later(5), later(3)).await;
    core.tick(later(4)).await.unwrap();
    for run in core.db.dag_runs(&sync, None, 50).await.unwrap() {
        assert!(
            run.since <= run.planned_for,
            "{} > {}",
            run.since,
            run.planned_for
        );
    }
}

/// [`waiting_trigger_file`] waiting for the events named `paid` instead (decision 354).
fn event_waiting_trigger_file() -> ParsedFile {
    let mut file = serde_json::to_value(waiting_trigger_file(None)).unwrap();
    file["dags"][0]["trigger"]["task"]["wait_for"] =
        json!({"event": {"name": "paid"}, "param": "run"});
    serde_json::from_value(file).unwrap()
}

/// A call's end that says it returned an event (`returned_event`).
fn returned_with_event(assign: &pb::AssignTrigger) -> worker_message::Message {
    worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        done: true,
        returned_event: true,
        ..pb::TriggerStopped::default()
    })
}

#[tokio::test]
async fn a_call_s_event_the_master_didn_t_store_hands_its_item_again() {
    // Codex's review of part 2: stopped while its call ran, the event it returned was dropped
    // and its end passed the item for good.
    let mut core = with_dag_of(&event_waiting_trigger_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    post(&core, "o-1", later(2), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    assert_eq!(handed_event(&assign)["key"], json!("o-1"));
    // Its DAG changed while the call ran (as a deploy does): the event is of the old version.
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query("UPDATE trigger_progress SET dag_version_id = 'before'")
        .execute(pool)
        .await
        .unwrap();
    let answer = core
        .handle_in_round("w1", found(&assign, 1, "o-1"), later(4))
        .await
        .unwrap();
    assert_eq!(ack_of(&answer), Some(1), "acknowledged, not stored");
    core.handle_in_round("w1", returned_with_event(&assign), later(4))
        .await
        .unwrap();
    assert_eq!(
        core.db.queued_runs(&sync).await.unwrap().len(),
        0,
        "dropped"
    );
    let again = assign_of(&core.tick(later(5)).await.unwrap()).expect("handed again");
    assert_eq!(handed_event(&again)["key"], json!("o-1"));
    core.handle_in_round("w1", found(&again, 1, "o-1"), later(6))
        .await
        .unwrap();
    core.handle_in_round("w1", returned_with_event(&again), later(6))
        .await
        .unwrap();
    assert_eq!(core.db.queued_runs(&sync).await.unwrap().len(), 1, "stored");
    assert!(
        assign_of(&core.tick(later(7)).await.unwrap()).is_none(),
        "passed once stored"
    );
}

fn handed_event(assign: &pb::AssignTrigger) -> serde_json::Value {
    let task: serde_json::Value = serde_json::from_slice(&assign.task_json).unwrap();
    task["arguments"]["run"]["literal"].clone()
}

#[tokio::test]
async fn a_trigger_waiting_for_events_is_called_once_for_each_posted_while_live() {
    let mut core = with_dag_of(&event_waiting_trigger_file()).await;
    post(&core, "o-0", ts(NOW), ts(NOW)).await;
    core.db
        .set_paused_at(&DagId::new("sync").unwrap(), false, later(1))
        .await
        .unwrap();
    assert!(
        assign_of(&core.tick(later(2)).await.unwrap()).is_none(),
        "one posted before it was live: not called"
    );
    post(&core, "o-1", ts("2026-10-21T00:00:00Z"), later(3)).await;
    post(&core, "o-1", ts("2026-10-21T00:00:00Z"), later(4)).await;
    let assign = assign_of(&core.tick(later(5)).await.unwrap()).unwrap();
    let event = handed_event(&assign);
    assert_eq!(
        (&event["key"], &event["data"]["amount"]),
        (&json!("o-1"), &json!(40))
    );
    core.handle_in_round("w1", returned(&assign), later(5))
        .await
        .unwrap();
    let next = assign_of(&core.tick(later(6)).await.unwrap()).unwrap();
    assert_eq!(
        handed_event(&next)["key"],
        json!("o-1"),
        "each post is an event"
    );
    assert_ne!(next.instance_id, assign.instance_id);
    core.handle_in_round("w1", returned(&next), later(6))
        .await
        .unwrap();
    assert!(assign_of(&core.tick(later(7)).await.unwrap()).is_none());
}

#[tokio::test]
async fn a_trigger_waiting_for_events_is_called_for_one_stored_behind_the_last_once() {
    // Codex's review of part 1: a post's time is taken before its commit.
    let mut core = with_dag_of(&event_waiting_trigger_file()).await;
    core.db
        .set_paused_at(&DagId::new("sync").unwrap(), false, later(1))
        .await
        .unwrap();
    post(&core, "o-2", later(5), later(5)).await;
    let assign = assign_of(&core.tick(later(6)).await.unwrap()).unwrap();
    assert_eq!(handed_event(&assign)["key"], json!("o-2"));
    core.handle_in_round("w1", returned(&assign), later(6))
        .await
        .unwrap();
    post(&core, "o-1", later(3), later(3)).await;
    let late = assign_of(&core.tick(later(7)).await.unwrap()).unwrap();
    assert_eq!(handed_event(&late)["key"], json!("o-1"), "the late one too");
    core.handle_in_round("w1", returned(&late), later(7))
        .await
        .unwrap();
    assert!(
        assign_of(&core.tick(later(8)).await.unwrap()).is_none(),
        "and each once"
    );
}

#[tokio::test]
async fn only_named_events_are_kept_as_passed_and_a_removed_dag_s_are_forgotten() {
    // B186: `RunOf` items were kept and never read; nothing was ever deleted.
    let count = async |core: &MasterCore| -> i64 {
        let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
            unreachable!("the tests' database is SQLite")
        };
        sqlx::query_scalar("SELECT COUNT(*) FROM trigger_progress_passed")
            .fetch_one(pool)
            .await
            .unwrap()
    };
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    core.handle_in_round("w1", returned(&assign), later(3))
        .await
        .unwrap();
    assert_eq!(count(&core).await, 0, "a run of another DAG isn't kept");

    let mut core = with_dag_of(&event_waiting_trigger_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    post(&core, "o-1", later(2), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    core.handle_in_round("w1", returned(&assign), later(3))
        .await
        .unwrap();
    assert_eq!(count(&core).await, 1, "a named event is");
    core.db
        .apply_dag_changes(
            &[schedr_db::dags::DagChange::Remove {
                dag_id: sync.clone(),
            }],
            later(4),
        )
        .await
        .unwrap();
    assert_eq!(count(&core).await, 0, "forgotten with its DAG");
}

#[tokio::test]
async fn an_event_passed_isn_t_handed_again_after_a_late_one_and_the_pruning() {
    // Codex's review of B186: passing a late event moved the cursor back, into a stretch whose
    // passed rows were forgotten, and an event passed long ago came back.
    let mut core = with_dag_of(&event_waiting_trigger_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    let call = async |core: &mut MasterCore, at: i64| -> Option<serde_json::Value> {
        let assign = assign_of(&core.tick(later(at)).await.unwrap())?;
        core.handle_in_round("w1", returned(&assign), later(at))
            .await
            .unwrap();
        Some(handed_event(&assign)["key"].clone())
    };
    // Ticks a second apart (the worker's lease), the posts' times as they would be.
    post(&core, "old", later(59), later(59)).await;
    assert_eq!(call(&mut core, 2).await, Some(json!("old")));
    post(&core, "latest", later(120), later(120)).await;
    assert_eq!(call(&mut core, 3).await, Some(json!("latest")));
    // Committed late: its time was taken before the one before it was stored.
    post(&core, "late", later(118), later(118)).await;
    assert_eq!(call(&mut core, 4).await, Some(json!("late")));
    assert_eq!(call(&mut core, 5).await, None, "`old` stays passed");
}

#[tokio::test]
async fn a_lookback_raised_after_the_pruning_hands_nothing_passed_again() {
    // Grok's review of B186: a wider window reached what was passed and forgotten.
    let mut core = with_dag_of(&event_waiting_trigger_file()).await;
    core.settings.event_lookback = Duration::from_mins(30);
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    let call = async |core: &mut MasterCore, at: i64| -> Option<serde_json::Value> {
        let assign = assign_of(&core.tick(later(at)).await.unwrap())?;
        core.handle_in_round("w1", returned(&assign), later(at))
            .await
            .unwrap();
        Some(handed_event(&assign)["key"].clone())
    };
    post(&core, "early", later(10), later(10)).await;
    assert_eq!(call(&mut core, 2).await, Some(json!("early")));
    post(&core, "an_hour_on", later(3610), later(3610)).await;
    assert_eq!(call(&mut core, 3).await, Some(json!("an_hour_on")));
    post(&core, "after", later(3620), later(3620)).await;
    assert_eq!(
        call(&mut core, 4).await,
        Some(json!("after")),
        "`early` forgotten here"
    );
    core.settings.event_lookback = Duration::from_hours(2);
    assert_eq!(call(&mut core, 5).await, None, "`early` stays passed");
}

/// What a task's API calls reach: the request, as the router got it.
#[derive(Debug, Default)]
struct RecordedApi(std::sync::Mutex<Vec<task_api::TaskApiRequest>>);

impl task_api::TaskApi for RecordedApi {
    fn call(
        &self,
        request: task_api::TaskApiRequest,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = task_api::TaskApiResponse> + Send + '_>>
    {
        self.0.lock().unwrap().push(request);
        Box::pin(async {
            task_api::TaskApiResponse {
                status: 201,
                body: b"{}".to_vec(),
            }
        })
    }
}

/// M4.11h: a task's call reaches the API as the task, from the worker holding its attempt open
/// and on a listed route; anything else is refused (403) and reaches nothing.
#[tokio::test]
async fn a_tasks_api_call_runs_as_the_task_only_from_its_worker_on_a_listed_route() {
    let api = std::sync::Arc::new(RecordedApi::default());
    let mut core = with_dag().await.with_task_api(api.clone());
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    let call = |attempt: &str, method: &str, path: &str| {
        worker_message::Message::ApiCall(pb::ApiCall {
            request_id: 7,
            attempt_id: attempt.to_owned(),
            method: method.to_owned(),
            path: path.to_owned(),
            body_json: br#"{"name": "paid", "key": "o-1"}"#.to_vec(),
            idempotency_key: "k".to_owned(),
            ..pb::ApiCall::default()
        })
    };
    let status = |out: &[Outgoing]| {
        let master_message::Message::ApiAnswer(answer) = message(&out[0]) else {
            panic!("expected ApiAnswer, got {out:?}")
        };
        assert_eq!(answer.request_id, 7);
        answer.status
    };
    let attempt = assign.attempt_id.as_str();
    let posted = core
        .handle_in_round("w1", call(attempt, "post", "/api/v1/events"), ts(NOW))
        .await
        .unwrap();
    assert_eq!(status(&posted), 201);
    let off_list = core
        .handle_in_round(
            "w1",
            call(attempt, "POST", "/api/v1/dags/sync/pause"),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(status(&off_list), 403);
    let another_worker = core
        .handle_in_round("w2", call(attempt, "POST", "/api/v1/events"), ts(NOW))
        .await
        .unwrap();
    assert_eq!(status(&another_worker), 403);
    let unknown = core
        .handle_in_round("w1", call("nope", "POST", "/api/v1/events"), ts(NOW))
        .await
        .unwrap();
    assert_eq!(status(&unknown), 403);
    let run = &core
        .db
        .dag_runs(&DagId::new("sync").unwrap(), None, 1)
        .await
        .unwrap()[0];
    let reached = api.0.lock().unwrap();
    assert_eq!(reached.len(), 1, "{reached:?}");
    assert_eq!(reached[0].caller, format!("task:sync/{}/extract", run.id));
    assert_eq!(
        (
            reached[0].method.as_str(),
            reached[0].idempotency_key.as_deref()
        ),
        ("POST", Some("k"))
    );
}

/// `parcels/addressing/id`, `parcels/replies/box`: a task's Parcel reaches the API with the ID
/// the master computed from the attempt's run, task and map index and the worker's number, and
/// its run; the number taken out of the body; one without a number is refused.
#[tokio::test]
async fn a_tasks_parcel_reaches_the_api_with_its_computed_id_and_run() {
    let api = std::sync::Arc::new(RecordedApi::default());
    let mut core = with_dag().await.with_task_api(api.clone());
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    let call = |body: &str| {
        worker_message::Message::ApiCall(pb::ApiCall {
            request_id: 7,
            attempt_id: assign.attempt_id.clone(),
            method: "POST".to_owned(),
            path: "/api/v1/parcels".to_owned(),
            body_json: body.as_bytes().to_vec(),
            idempotency_key: "k".to_owned(),
            ..pb::ApiCall::default()
        })
    };
    let status = |out: &[Outgoing]| {
        let master_message::Message::ApiAnswer(answer) = message(&out[0]) else {
            panic!("expected ApiAnswer, got {out:?}")
        };
        answer.status
    };
    let sent = core
        .handle_in_round(
            "w1",
            call(r#"{"to": "acme/eu", "depot": "inbox", "data": 1, "sent": 2}"#),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(status(&sent), 201);
    let unnumbered = core
        .handle_in_round(
            "w1",
            call(r#"{"to": "acme/eu", "depot": "inbox", "data": 1}"#),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(status(&unnumbered), 400);
    let run = &core
        .db
        .dag_runs(&DagId::new("sync").unwrap(), None, 1)
        .await
        .unwrap()[0];
    let reached = api.0.lock().unwrap();
    assert_eq!(reached.len(), 1, "{reached:?}");
    assert_eq!(
        reached[0].parcel,
        Some(task_api::TaskParcel {
            id: schedr_db::parcels::parcel_id(
                &run.id,
                "extract",
                -1,
                schedr_db::parcels::SentFrom::Code(schedr_db::parcels::Sent::Content(
                    &serde_json::to_string(&json!({"to": "acme/eu", "depot": "inbox", "data": 1}))
                        .unwrap(),
                    2
                ))
            ),
            run_id: run.id.clone(),
        })
    );
    let body: serde_json::Value = serde_json::from_slice(&reached[0].body).unwrap();
    assert_eq!(body, json!({"to": "acme/eu", "depot": "inbox", "data": 1}));
}

#[tokio::test]
async fn a_poke_trigger_crossing_failing_after_tells_its_channels_once() {
    let mut section = schedr_config::config::NotificationsSection::default();
    section.channels.insert(
        "ops".to_owned(),
        schedr_config::config::ChannelConfig {
            kind: schedr_config::config::ChannelKind::Webhook,
            url: Some("https://hooks.example.com/ops".to_owned()),
            headers_env: BTreeMap::new(),
            body: None,
            to: Vec::new(),
        },
    );
    let settings =
        crate::notifications::Notifications::from_config(&section, &BTreeMap::new()).unwrap();
    let mut file = serde_json::to_value(event_file()).unwrap();
    file["dags"][0]["notify"] =
        json!([{"channel": {"kind": "server", "name": "ops"}, "events": ["TRIGGER_FAILING"]}]);
    let file: ParsedFile = serde_json::from_value(file).unwrap();
    let mut core = core().await.with_notifications(Arc::new(settings));
    let (_, outgoing) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    core.upload(upload_of(&job.parse_job_id, &file), ts(NOW))
        .await
        .unwrap();
    core.db
        .set_paused(&DagId::new("sync").unwrap(), false)
        .await
        .unwrap();
    let assign = assign_of(&core.tick(later(1)).await.unwrap()).expect("the trigger is given");
    let poked = |failures| {
        worker_message::Message::TriggerPoked(pb::TriggerPoked {
            dag_id: assign.dag_id.clone(),
            instance_id: assign.instance_id.clone(),
            at: None,
            error: "ConnectionError: refused".to_owned(),
            failures,
        })
    };
    let queued = |core: &MasterCore| {
        let db = core.db.clone();
        async move { db.due_notifications(later(10_000), 10).await.unwrap() }
    };
    for (failures, expected) in [(4, 0), (5, 1), (6, 1)] {
        core.handle_in_round("w1", poked(failures), later(2))
            .await
            .unwrap();
        assert_eq!(
            queued(&core).await.len(),
            expected,
            "after {failures} failures"
        );
    }
    let sent = &queued(&core).await[0];
    assert_eq!(sent.event, "TRIGGER_FAILING");
    assert!(
        sent.body["text"]
            .as_str()
            .unwrap()
            .contains("its trigger is failing: ConnectionError: refused"),
        "{}",
        sent.body
    );
}

/// B349: a notification is planned as a job, its writes done when it runs, not under the core
/// (a chatty plugin's writes on a slow database held the core's turns up).
#[tokio::test]
async fn a_notification_is_queued_by_its_job_not_by_the_cores_turn() {
    let mut section = schedr_config::config::NotificationsSection::default();
    section.channels.insert(
        "ops".to_owned(),
        schedr_config::config::ChannelConfig {
            kind: schedr_config::config::ChannelKind::Webhook,
            url: Some("https://hooks.example.com/ops".to_owned()),
            headers_env: BTreeMap::new(),
            body: None,
            to: Vec::new(),
        },
    );
    let settings =
        crate::notifications::Notifications::from_config(&section, &BTreeMap::new()).unwrap();
    let mut core = with_dag().await.with_notifications(Arc::new(settings));
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    let call = pb::ApiCall {
        request_id: 7,
        attempt_id: assign.attempt_id.clone(),
        method: "POST".to_owned(),
        path: "/api/v1/notifications".to_owned(),
        body_json: br#"{"channel": "ops", "text": "loaded"}"#.to_vec(),
        idempotency_key: "a".to_owned(),
        ..pb::ApiCall::default()
    };
    let plan = core.plan_api_call("w1", call, ts(NOW)).await.unwrap();
    let crate::core::task_api::ApiCallPlan::Notify(job) = plan else {
        panic!("expected a job to run away from the core, got {plan:?}")
    };
    assert_eq!(
        core.db
            .due_notifications(later(10), 10)
            .await
            .unwrap()
            .len(),
        0,
        "queued by the turn"
    );
    let answer = (*job).run().await;
    let master_message::Message::ApiAnswer(answer) = message(&answer) else {
        panic!("expected ApiAnswer, got {answer:?}")
    };
    assert_eq!((answer.request_id, answer.status), (7, 202));
    assert_eq!(
        core.db
            .due_notifications(later(10), 10)
            .await
            .unwrap()
            .len(),
        1
    );
    // Codex's review: the attempt ended after the plan, before its job wrote: refused, and
    // neither queued nor counted (the ownership checked in the write itself).
    let again = pb::ApiCall {
        request_id: 8,
        attempt_id: assign.attempt_id.clone(),
        method: "POST".to_owned(),
        path: "/api/v1/notifications".to_owned(),
        body_json: br#"{"channel": "ops", "text": "late"}"#.to_vec(),
        idempotency_key: "b".to_owned(),
        ..pb::ApiCall::default()
    };
    let plan = core.plan_api_call("w1", again, ts(NOW)).await.unwrap();
    let crate::core::task_api::ApiCallPlan::Notify(job) = plan else {
        panic!("expected a job, got {plan:?}")
    };
    let lost = schedr_db::attempts::AttemptEnd::by_master(schedr_model::AttemptStatus::Lost);
    assert!(
        core.db
            .end_attempt(&assign.attempt_id, &lost, ts(NOW))
            .await
            .unwrap()
    );
    let answer = (*job).run().await;
    let master_message::Message::ApiAnswer(answer) = message(&answer) else {
        panic!("expected ApiAnswer, got {answer:?}")
    };
    assert_eq!((answer.request_id, answer.status), (8, 403));
    assert_eq!(
        core.db
            .due_notifications(later(10), 10)
            .await
            .unwrap()
            .len(),
        1
    );
}

/// M4.13a (decisions 421, 422): a task's own notification is queued once per call, a call sent
/// again (same key) answered without queueing it twice, and the quota refuses past it, again on
/// a resend; a Python task can't send an extension's event (M5.2i8).
#[tokio::test]
async fn a_tasks_notification_is_queued_once_per_call_within_its_quota() {
    let mut section = schedr_config::config::NotificationsSection {
        max_per_attempt: 1,
        ..Default::default()
    };
    section.channels.insert(
        "ops".to_owned(),
        schedr_config::config::ChannelConfig {
            kind: schedr_config::config::ChannelKind::Webhook,
            url: Some("https://hooks.example.com/ops".to_owned()),
            headers_env: BTreeMap::new(),
            body: Some(json!({"text": "{task}: {text} ({data[rows]})"})),
            to: Vec::new(),
        },
    );
    let settings =
        crate::notifications::Notifications::from_config(&section, &BTreeMap::new()).unwrap();
    let mut core = with_dag().await.with_notifications(Arc::new(settings));
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    let call = |key: &str, body: &str| {
        worker_message::Message::ApiCall(pb::ApiCall {
            request_id: 7,
            attempt_id: assign.attempt_id.clone(),
            method: "POST".to_owned(),
            path: "/api/v1/notifications".to_owned(),
            body_json: body.as_bytes().to_vec(),
            idempotency_key: key.to_owned(),
            ..pb::ApiCall::default()
        })
    };
    let answer = |out: &[Outgoing]| {
        let master_message::Message::ApiAnswer(answer) = message(&out[0]) else {
            panic!("expected ApiAnswer, got {out:?}")
        };
        (
            answer.status,
            String::from_utf8_lossy(&answer.body_json).into_owned(),
        )
    };
    let ok = r#"{"channel": "ops", "text": "loaded", "data": {"rows": 12}}"#;
    let mut statuses = Vec::new();
    for (worker, key, body) in [
        ("w1", "a", ok),
        ("w1", "a", ok),
        ("w1", "b", ok),
        ("w1", "b", ok),
        ("w1", "c", r#"{"channel": "nope"}"#),
        ("w1", "d", r#"{"channel": "ops", "data": {}}"#),
        ("w1", "e", r#"{"channel": "ops", "extra": 1}"#),
        // M5.2i8 (agy's review): an extension's event only from an extension task's plugin;
        // a channel and an event together are neither.
        ("w1", "g", r#"{"extension_event": "job_done"}"#),
        (
            "w1",
            "h",
            r#"{"channel": "ops", "extension_event": "job_done"}"#,
        ),
        ("w2", "f", ok),
    ] {
        let out = core
            .handle_in_round(worker, call(key, body), ts(NOW))
            .await
            .unwrap();
        statuses.push(answer(&out));
    }
    let codes: Vec<u32> = statuses.iter().map(|(code, _)| *code).collect();
    assert_eq!(
        codes,
        [202, 202, 429, 429, 400, 400, 400, 403, 400, 403],
        "{statuses:#?}"
    );
    assert!(
        statuses[7].1.contains("only an extension's plugin"),
        "{}",
        statuses[7].1
    );
    assert!(
        statuses[4].1.contains("no channel `nope`"),
        "{}",
        statuses[4].1
    );
    assert!(
        statuses[5].1.contains("data[\\\"rows\\\"]"),
        "{}",
        statuses[5].1
    );
    let queued = core.db.due_notifications(later(10), 10).await.unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].event, "MESSAGE");
    assert_eq!(queued[0].body, json!({"text": "extract: loaded (12)"}));
}

#[tokio::test]
async fn a_turn_is_refused_what_the_round_handles() {
    // M5.2cB (decision 505): only the round moves runs forward; the service queues these for
    // it, and the turns' way in refuses them.
    let mut core = core().await;
    core.register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    for message in [
        worker_message::Message::Finished(pb::Finished::default()),
        worker_message::Message::TaskEnded(pb::TaskEnded::default()),
        worker_message::Message::Rejected(pb::Rejected::default()),
        worker_message::Message::Deregister(pb::Deregister {}),
    ] {
        let refused = core.handle("w1", message, ts(NOW)).await;
        assert!(
            matches!(refused, Err(CoreError::BadMessage { ref reason, .. }) if reason.contains("round")),
            "{refused:?}"
        );
    }
}

/// Agy's review of M5.3g: a first registration failing half-way kept its number, and a worker
/// sending none (0, older than 2.3) was refused as stale on its retry.
#[tokio::test]
async fn a_registration_that_failed_half_way_keeps_no_number() {
    let mut core = core().await;
    let db = core.db.clone();
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query(
        "CREATE TRIGGER refuse_workers BEFORE INSERT ON workers \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .execute(pool)
    .await
    .unwrap();
    let old = pb::Register {
        connection: 0,
        ..register("w1", "i1", vec![])
    };
    assert!(core.register(&old, ts(NOW)).await.is_err());
    sqlx::query("DROP TRIGGER refuse_workers")
        .execute(pool)
        .await
        .unwrap();
    core.register(&old, later(1))
        .await
        .expect("its retry is no older than nothing registered");
}

/// Agy's third review of M5.3g: an older stream's answer erased the newer stream's assignment of
/// the same attempt (a moved cleanup's), so its never starting went unseen.
#[test]
fn an_older_streams_answer_leaves_the_newer_streams_assignment() {
    let arrivals = Arrivals::default();
    let older = arrivals.new_stream("w1");
    let newer = arrivals.registered("w1");
    arrivals.assigned("w1", newer, &hold("a1"), 5);
    arrivals.answered_on("w1", older, &hold("a1"));
    arrivals.read("w1", newer, 5);
    assert!(
        arrivals.never_started("w1", &hold("a1")),
        "the newer stream's assignment kept"
    );
    // Its own stream's answer still counts.
    arrivals.answered_on("w1", newer, &hold("a1"));
    assert!(!arrivals.never_started("w1", &hold("a1")));
}

/// Agy's fifth review of M5.3g: a registration undone (never put in place) left the worker
/// connected at the dispatcher, and its number forgotten, so an older held `Register` would be
/// accepted on this master still running.
#[tokio::test]
async fn a_registration_undone_restores_the_worker_as_it_was() {
    let mut core = core().await;
    let first = pb::Register {
        connection: 5,
        ..register("w1", "i1", vec![])
    };
    core.register(&first, ts(NOW)).await.unwrap();
    core.disconnected("w1", later(1)).await.unwrap();
    let next = pb::Register {
        connection: 6,
        ..register("w1", "i1", vec![])
    };
    let before = core.before_registration("w1");
    core.register(&next, later(2)).await.unwrap();
    core.registration_undone("w1", &before);
    assert!(!core.is_live("w1"));
    assert!(
        !core.dispatcher().worker("w1").unwrap().connected,
        "not connected at the dispatcher"
    );
    let held = pb::Register {
        connection: 4,
        ..register("w1", "i1", vec![])
    };
    assert!(core.check(&held).is_err(), "an older one still refused");
    assert!(core.check(&next).is_ok(), "its own retry isn't refused");
}

/// Agy's review of M5.3d: the worker offering the extension only behind on code (another of the
/// queue current, offering nothing) read as "nobody offers it", the task unschedulable after
/// the wait though its worker was only catching up.
#[tokio::test]
async fn an_offering_worker_behind_on_code_is_waited_for_as_code() {
    let mut core = with_dag_of(&extension_file("1.0")).await;
    core.register(&offering("w2", &["1.0"]), ts(NOW))
        .await
        .unwrap();
    // w1 (offering nothing) moves on to h2; w2 stays on h1.
    let changed = worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged {
        root: Some(root("h2")),
    });
    let out = core.handle_in_round("w1", changed, ts(NOW)).await.unwrap();
    let master_message::Message::AssignParse(job) = message(&out[0]) else {
        panic!("expected AssignParse: {out:?}")
    };
    let parsed = pb::ParseResult {
        root: Some(root("h2")),
        ..upload_of(&job.parse_job_id, &extension_file("1.0"))
    };
    core.upload(parsed, ts(NOW)).await.unwrap();
    trigger(&mut core).await;
    core.tick(ts(NOW)).await.unwrap();
    let (state, reason) = the_instance(&core).await;
    assert_eq!(state, TaskInstanceState::Queued, "{reason:?}");
    let reason = reason.unwrap();
    assert!(reason.contains("newest code"), "{reason}");
}

/// [`extension_file`] at `1.0`, its cleanup the plugin's, allowed to move.
fn extension_anywhere_file() -> ParsedFile {
    let mut file = serde_json::to_value(extension_file("1.0")).unwrap();
    file["dags"][0]["tasks"][0]["cleanup"] = json!({
        "run": "extension", "retries": 0, "retry_delay_ms": 0, "anywhere": true
    });
    serde_json::from_value(file).unwrap()
}

/// Agy's review of M5.3d: an extension task's moved cleanup went to any worker of its queue, one
/// without the plugin refusing it again and again, never shown as having no worker.
#[tokio::test]
async fn an_extension_tasks_cleanup_moves_only_to_a_worker_offering_it() {
    let mut core = with_dag_of(&extension_anywhere_file()).await;
    let offers = pb::Register {
        incarnation_id: "i1".to_owned(),
        ..offering("w1", &["1.0"])
    };
    core.register(&offers, ts(NOW)).await.unwrap();
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let Some(master_message::Message::AssignTask(assign)) = out
        .iter()
        .map(message)
        .find(|m| matches!(m, master_message::Message::AssignTask(_)))
    else {
        panic!("expected AssignTask: {out:?}")
    };
    let attempt_id = assign.attempt_id.clone();
    let started = worker_message::Message::Started(pb::Started {
        attempt_id: attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    });
    core.handle_in_round("w1", started, ts(NOW)).await.unwrap();
    core.disconnected("w1", ts(NOW)).await.unwrap();
    core.tick(later(61)).await.unwrap();
    core.register(&register("w2", "i2", vec![]), later(62))
        .await
        .unwrap();
    let heartbeat = worker_message::Message::Heartbeat(pb::Heartbeat::default());
    core.handle_in_round("w2", heartbeat, later(100))
        .await
        .unwrap();
    let out = core.tick(later(125)).await.unwrap();
    assert!(
        !out.iter().any(|o| o.worker_id == "w2"),
        "nothing for w2, which hasn't the plugin: {out:?}"
    );
    let attempt = core.db.attempt(&attempt_id).await.unwrap().unwrap();
    let (state, reason) = the_instance(&core).await;
    assert_eq!(
        (
            attempt.worker_id.as_str(),
            attempt.cleanup_moves,
            state,
            reason.as_deref()
        ),
        // Moved off w1, waiting for a worker offering the plugin (decision 244).
        (
            "",
            1,
            TaskInstanceState::CleaningUp,
            Some("no worker for the cleanup")
        )
    );
}

/// Agy's review of M5.3d: the wait of an extension task nobody offers, its run cancelled before
/// the wait ended, was kept for the master's life (as B286's refusals were).
#[tokio::test]
async fn a_cancelled_unoffered_tasks_wait_is_forgotten() {
    let mut core = with_dag_of(&extension_file("2.0")).await;
    trigger(&mut core).await;
    core.tick(ts(NOW)).await.unwrap();
    assert_eq!(core.dispatcher().refusals_kept(), 1, "its wait kept");
    let runs = core
        .db
        .dag_runs(&DagId::new("sync").unwrap(), None, 1)
        .await
        .unwrap();
    let cancel = schedr_model::commands::Command::CancelRun {
        run_id: runs[0].id.clone(),
    };
    core.db
        .insert_command(&cancel, "anna", ts(NOW))
        .await
        .unwrap();
    core.tick(later(1)).await.unwrap();
    // Pruned once a minute.
    core.tick(later(62)).await.unwrap();
    assert_eq!(core.dispatcher().refusals_kept(), 0, "forgotten");
}

/// Agy's sixth review of M5.3g: a registration failing half-way, after the dispatcher had taken
/// the worker as connected, left it so with no stream: rounds picked a worker nobody could reach.
/// The rule: a connection goes not live in one place, which tells the dispatcher too.
#[tokio::test]
async fn a_registration_failing_half_way_leaves_the_worker_disconnected_everywhere() {
    let mut core = with_dag_of(&dag_file()).await;
    core.disconnected("w1", ts(NOW)).await.unwrap();
    // A root it reports anew is recorded after the dispatcher's registration: refused.
    let db = core.db.clone();
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query(
        "CREATE TRIGGER refuse_roots BEFORE INSERT ON root_hashes \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .execute(pool)
    .await
    .unwrap();
    let newer = pb::Register {
        roots: vec![root("h9")],
        ..register("w1", "i1", vec![])
    };
    let again = core.register(&newer, later(1)).await;
    assert!(again.is_err(), "{again:?}");
    assert!(!core.is_live("w1"));
    assert!(
        !core.dispatcher().worker("w1").unwrap().connected,
        "not live in the core, not connected at the dispatcher"
    );
}

/// Refuses every root hash written from now on: a registration reporting a new root fails after
/// the dispatcher has taken the worker (M5.3i's failing exits).
async fn refuse_roots(core: &MasterCore) {
    let db = core.db.clone();
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query(
        "CREATE TRIGGER refuse_roots BEFORE INSERT ON root_hashes \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .execute(pool)
    .await
    .unwrap();
}

/// M5.3i: a new incarnation failing half-way, after it replaced the old one in the core, is
/// undone with no number of its own: its retry, with the same number, is accepted.
#[tokio::test]
async fn a_new_incarnation_failing_half_way_keeps_no_number_and_its_retry_is_accepted() {
    let mut core = with_dag_of(&dag_file()).await;
    core.disconnected("w1", ts(NOW)).await.unwrap();
    refuse_roots(&core).await;
    let newer = pb::Register {
        connection: 1,
        roots: vec![root("h9")],
        ..register("w1", "i2", vec![])
    };
    assert!(core.register(&newer, later(1)).await.is_err());
    assert!(!core.is_live("w1"));
    assert!(!core.dispatcher().worker("w1").unwrap().connected);
    assert!(core.sessions().current("w1").is_none(), "no session");
    assert!(
        core.check(&newer).is_ok(),
        "its retry isn't refused as no newer"
    );
}

/// M5.3i: the same incarnation failing half-way gets its number back: an older `Register` of it
/// still refused, its own retry not.
#[tokio::test]
async fn the_same_incarnation_failing_half_way_gets_its_number_back() {
    let mut core = with_dag_of(&dag_file()).await;
    let first = pb::Register {
        connection: 5,
        ..register("w1", "i1", vec![])
    };
    core.register(&first, later(1)).await.unwrap();
    core.disconnected("w1", later(2)).await.unwrap();
    refuse_roots(&core).await;
    let next = pb::Register {
        connection: 6,
        roots: vec![root("h9")],
        ..register("w1", "i1", vec![])
    };
    assert!(core.register(&next, later(3)).await.is_err());
    assert!(!core.is_live("w1"));
    let older = pb::Register {
        connection: 4,
        ..register("w1", "i1", vec![])
    };
    assert!(core.check(&older).is_err(), "an older one still refused");
    assert!(core.check(&next).is_ok(), "its own retry isn't refused");
}

/// agy's review of M5.3i: a new incarnation failing half-way, after it took the worker's
/// connection in the core, must leave the old incarnation's number: an older, held `Register`
/// of the old incarnation stays refused (rule C: an undone registration leaves the connection as
/// it was).
#[tokio::test]
async fn a_new_incarnation_failing_half_way_leaves_the_old_ones_number() {
    let mut core = with_dag_of(&dag_file()).await;
    let first = pb::Register {
        connection: 5,
        ..register("w1", "i1", vec![])
    };
    core.register(&first, later(1)).await.unwrap();
    core.disconnected("w1", later(2)).await.unwrap();
    refuse_roots(&core).await;
    let newer = pb::Register {
        connection: 1,
        roots: vec![root("h9")],
        ..register("w1", "i2", vec![])
    };
    assert!(core.register(&newer, later(3)).await.is_err());
    let held = pb::Register {
        connection: 3,
        ..register("w1", "i1", vec![])
    };
    assert!(
        core.check(&held).is_err(),
        "the old incarnation's held one still refused"
    );
    assert!(
        core.check(&newer).is_ok(),
        "the new one's retry isn't refused"
    );
}

/// agy's review of M5.3i: a worker this master didn't know, its first registration failing,
/// stays unknown (rule C): nothing would ever forget what was kept for it.
#[tokio::test]
async fn an_unknown_worker_failing_its_first_registration_stays_unknown() {
    let mut core = with_dag_of(&dag_file()).await;
    refuse(&core, "workers", "w9").await;
    assert!(!core.knows("w9"));
    assert!(
        core.register(&register("w9", "i1", vec![]), later(1))
            .await
            .is_err()
    );
    assert!(
        !core.knows("w9"),
        "a failed first registration leaves it unknown"
    );
}

/// B304, the user's option A (2026-11-27, extending decision 308): a worker back while its own
/// cleanup still waits to move, no other worker having it, gets it back whatever handles it
/// holds: told to go on, never `Kill` (which made it report the cleanup not needed, and the try
/// closed with no worker running it). Its cleanup then runs there, and its result ends the try.
#[tokio::test]
async fn a_worker_back_while_its_cleanup_waits_gets_it_back_and_cleans_up() {
    let mut core = with_dag_of(&anywhere_file()).await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let attempt_id = assign.attempt_id.clone();
    let started = worker_message::Message::Started(pb::Started {
        attempt_id: attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    });
    core.handle_in_round("w1", started, ts(NOW)).await.unwrap();
    core.disconnected("w1", ts(NOW)).await.unwrap();
    // Lost: its cleanup waits to move, no worker to take it.
    core.tick(later(61)).await.unwrap();
    let waiting = core.db.attempt(&attempt_id).await.unwrap().unwrap();
    assert_eq!((waiting.worker_id.as_str(), waiting.status), ("", None));
    let (registered, _) = core
        .register(&register("w1", "i1", running(&attempt_id, 0)), later(62))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Continue),
        "its own again"
    );
    let back = core.db.attempt(&attempt_id).await.unwrap().unwrap();
    assert_eq!((back.worker_id.as_str(), back.status), ("w1", None));
    assert!(
        may_start(&mut core, ("w1", 0), &attempt_id, false).await,
        "its cleanup may run there"
    );
    let cleaned =
        finished_with_cleanup(&attempt_id, pb::AttemptStatus::Lost, pb::CleanupStatus::Ok);
    core.handle_in_round("w1", cleaned, later(63))
        .await
        .unwrap();
    core.tick(later(64)).await.unwrap();
    let ended = core.db.attempt(&attempt_id).await.unwrap().unwrap();
    assert_eq!(ended.status, Some(schedr_model::AttemptStatus::Lost));
    let run = core.db.run_tasks(&ended.run_id).await.unwrap().unwrap();
    let instance = run
        .instances
        .iter()
        .find(|i| i.id == ended.instance_id)
        .unwrap();
    assert_eq!(
        instance.cleanup_result,
        Some(schedr_model::CleanupResult::Ok),
        "its cleanup ran"
    );
}

/// w1's cleanup moved to w2 (its holder 1); w1, back, was told `Kill`. Then w2 refused it, and
/// it waits again.
async fn moved_to_w2_and_refused() -> (MasterCore, String) {
    let mut core = with_dag_of(&anywhere_file()).await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let attempt_id = assign.attempt_id.clone();
    let started = worker_message::Message::Started(pb::Started {
        attempt_id: attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    });
    core.handle_in_round("w1", started, ts(NOW)).await.unwrap();
    core.disconnected("w1", ts(NOW)).await.unwrap();
    core.tick(later(61)).await.unwrap();
    core.register(&register("w2", "i2", vec![]), later(62))
        .await
        .unwrap();
    let heartbeat = worker_message::Message::Heartbeat(pb::Heartbeat::default());
    core.handle_in_round("w2", heartbeat, later(100))
        .await
        .unwrap();
    core.tick(later(125)).await.unwrap();
    let given = core.db.attempt(&attempt_id).await.unwrap().unwrap();
    assert_eq!((given.worker_id.as_str(), given.cleanup_holder), ("w2", 1));
    let (registered, _) = core
        .register(&register("w1", "i1", running(&attempt_id, 0)), later(126))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Kill)
    );
    // w2 refuses under its hold's ID (decision 535).
    let rejected = worker_message::Message::Rejected(pb::Rejected {
        attempt_id: format!("{attempt_id}_1"),
        reason: pb::RejectReason::NoFreeSlot.into(),
        detail: String::new(),
        service_readies: 0,
    });
    core.handle_in_round("w2", rejected, later(127))
        .await
        .unwrap();
    core.tick(later(128)).await.unwrap();
    let waiting = core.db.attempt(&attempt_id).await.unwrap().unwrap();
    assert_eq!((waiting.worker_id.as_str(), waiting.status), ("", None));
    (core, attempt_id)
}

/// agy's third review of B304 (decision 534): a worker told `Kill` for a cleanup another held is
/// never its holder again by coming back, even once that one refused it and it waits again; its
/// stale report doesn't end it either.
#[tokio::test]
async fn a_worker_told_kill_never_takes_back_a_cleanup_another_held() {
    let (mut core, attempt_id) = Box::pin(moved_to_w2_and_refused()).await;
    let (registered, _) = core
        .register(&register("w1", "i1", running(&attempt_id, 0)), later(129))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Kill),
        "not its cleanup any more"
    );
    let stale = finished_with_cleanup(
        &attempt_id,
        pb::AttemptStatus::Lost,
        pb::CleanupStatus::NotNeeded,
    );
    core.handle_in_round("w1", stale, later(130)).await.unwrap();
    core.tick(later(131)).await.unwrap();
    let still = core.db.attempt(&attempt_id).await.unwrap().unwrap();
    assert_eq!(
        (still.worker_id.as_str(), still.status),
        ("", None),
        "still waiting for a worker"
    );
}

/// agy's third review of B304: a cleanup taken back by its worker no longer shows as waiting
/// for one.
#[tokio::test]
async fn a_cleanup_taken_back_no_longer_shows_as_waiting_for_a_worker() {
    let mut core = with_dag_of(&anywhere_file()).await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let attempt_id = assign.attempt_id.clone();
    let started = worker_message::Message::Started(pb::Started {
        attempt_id: attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    });
    core.handle_in_round("w1", started, ts(NOW)).await.unwrap();
    core.disconnected("w1", ts(NOW)).await.unwrap();
    core.tick(later(61)).await.unwrap();
    // Past the move's wait, no worker: shown as waiting for one.
    core.tick(later(125)).await.unwrap();
    let attempt = core.db.attempt(&attempt_id).await.unwrap().unwrap();
    let db = core.db.clone();
    let reason = || async {
        db.run_instances(&attempt.run_id)
            .await
            .unwrap()
            .into_iter()
            .find(|i| i.task_id == attempt.task_id)
            .and_then(|i| i.queued_reason)
    };
    assert!(reason().await.is_some(), "waiting for a worker");
    core.register(&register("w1", "i1", running(&attempt_id, 0)), later(126))
        .await
        .unwrap();
    assert_eq!(reason().await, None, "its worker has it again");
}

/// `id`'s hold, as a worker names it (decision 535).
fn hold(id: &str) -> schedr_model::hold::HoldId {
    schedr_model::hold::HoldId::parse(id)
}

/// Decision 535 (agy's fifth review of B304): the rest of the handles is hold 0's, the task's
/// own run's. A journal entry of another hold from the worker that owes the rest is told `Kill`,
/// never `CLEAN_REST`.
#[tokio::test]
async fn only_hold_0_is_told_to_clean_the_rest() {
    let (mut core, attempt_id) = Box::pin(moved_to_w2_and_refused()).await;
    assert_eq!(
        core.db.rest_owed_by(&attempt_id).await.unwrap().as_deref(),
        Some("w1")
    );
    let other = vec![pb::JournalEntry {
        attempt_id: format!("{attempt_id}_1"),
        state: pb::JournalState::Running.into(),
        handles: 5,
    }];
    let (registered, _) = core
        .register(&register("w1", "i1", other), later(129))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Kill),
        "not hold 0"
    );
}

/// agy's sixth review of B304: a commit cut off is read back about the hold it was for.
#[tokio::test]
async fn a_cut_off_commit_is_read_back_about_its_hold() {
    let (core, attempt_id) = Box::pin(moved_to_w2_and_refused()).await;
    let waiting = core.db.attempt(&attempt_id).await.unwrap().unwrap();
    assert_eq!(
        (waiting.cleanup_holder, waiting.worker_id.as_str()),
        (1, "")
    );
    let hold = |n| schedr_model::hold::HoldId::new(&attempt_id, n);
    // w2's refusal of hold 1 landed: the cleanup waits, no longer w2's.
    assert!(super::refusal_landed("w2", &hold(1))(Some(&waiting)));
    assert!(
        super::refusal_landed("w2", &hold(1))(None),
        "an assignment undone"
    );
    let mut given = waiting.clone();
    given.worker_id = "w2".to_owned();
    assert!(
        !super::refusal_landed("w2", &hold(1))(Some(&given)),
        "still w2's: not landed"
    );
    // A start of hold 1: landed only once it no longer waits to be started.
    let mut started = given.clone();
    started.moving = true;
    assert!(
        !super::start_landed(&hold(1))(Some(&started)),
        "still waiting to start"
    );
    started.moving = false;
    assert!(super::start_landed(&hold(1))(Some(&started)));
    // An earlier hold's message stored nothing: nothing to wait for.
    assert!(super::start_landed(&hold(0))(Some(&given)));
    assert!(super::refusal_landed("w1", &hold(0))(Some(&given)));
}

/// B305 (fixed by decision 535): a late `Finished` of an attempt's earlier hold, read on the stream
/// after its moved cleanup was assigned there, doesn't erase that assignment's record: they are
/// two IDs, so the master still tells the cleanup never started.
#[test]
fn an_earlier_holds_late_finished_leaves_the_moved_cleanups_assignment_known() {
    let arrivals = Arrivals::default();
    let stream = arrivals.new_stream("w1");
    arrivals.assigned("w1", stream, &hold("a1_1"), 4);
    arrivals.answered_on("w1", stream, &hold("a1"));
    arrivals.read("w1", stream, 4);
    assert!(
        arrivals.never_started("w1", &hold("a1_1")),
        "the moved cleanup's assignment is still known, and never started"
    );
}

fn not_placed(assign: &pb::AssignTrigger, why: &str) -> worker_message::Message {
    worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        error_kind: schedr_model::trigger::TRIGGER_NOT_PLACED.to_owned(),
        message: why.to_owned(),
        ..pb::TriggerStopped::default()
    })
}

fn assigned_to(outgoing: &[Outgoing]) -> Option<(String, pb::AssignTrigger)> {
    outgoing.iter().find_map(|o| match message(o) {
        master_message::Message::AssignTrigger(assign) => {
            Some((o.worker_id.clone(), assign.clone()))
        }
        _ => None,
    })
}

/// agy's review of M5.3j: a worker that wouldn't run the trigger isn't the trigger failing.
#[tokio::test]
async fn a_trigger_not_placed_counts_no_failure_and_goes_to_another_worker() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.register(&register("w2", "i2", vec![]), later(2))
        .await
        .unwrap();
    let why = "extension `spark`: its service is starting";
    core.handle_in_round("w1", not_placed(&assign, why), later(2))
        .await
        .unwrap();
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!((stored.failures, stored.last_error), (0, None));
    assert_eq!(core.dispatcher.worker("w1").unwrap().wait_steps.len(), 0);
    let run = core
        .db
        .trigger_run("sync", &assign.instance_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        run.error.as_deref(),
        Some(&*format!("not placed on w1: {why}"))
    );
    // Placed again after the first restart wait (5 s), on a worker that didn't refuse it.
    assert_eq!(assigned_to(&core.tick(later(3)).await.unwrap()), None);
    let (worker, again) = assigned_to(&core.tick(later(8)).await.unwrap()).unwrap();
    assert_eq!(worker, "w2");
    assert_ne!(again.instance_id, assign.instance_id);
}

#[tokio::test]
async fn a_trigger_its_only_worker_refused_waits_unplaced_for_the_refusal_then_goes_back() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.handle_in_round("w1", not_placed(&assign, "no free watcher slot"), later(2))
        .await
        .unwrap();
    // No other worker: it waits, counting nothing, until the refusal's time (the restart
    // backoff's first wait, 5 s) is up.
    assert_eq!(assigned_to(&core.tick(later(3)).await.unwrap()), None);
    for _ in 0..3 {
        assert_eq!(assigned_to(&core.tick(later(4)).await.unwrap()), None);
    }
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.failures, 0);
    let (worker, _) = assigned_to(&core.tick(later(8)).await.unwrap()).unwrap();
    assert_eq!(worker, "w1");
}

#[tokio::test]
async fn a_waiting_trigger_not_placed_keeps_its_run_and_uses_no_retry() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let mut core = MasterCore::new(db, Settings::default());
    let (_, outgoing) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    // `run_retries=0`: a failure would pass its run at once.
    core.upload(
        upload_of(&job.parse_job_id, &waiting_trigger_file(Some(0))),
        ts(NOW),
    )
    .await
    .unwrap();
    for dag in ["sync", "orders"] {
        core.db
            .set_paused_at(&DagId::new(dag).unwrap(), false, later(1))
            .await
            .unwrap();
    }
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let (_, assign) = assigned_to(&core.tick(later(3)).await.unwrap()).unwrap();
    core.handle_in_round("w1", not_placed(&assign, "code_mismatch"), later(4))
        .await
        .unwrap();
    let handed = core.db.trigger_run_handed("sync").await.unwrap();
    assert_eq!(
        handed.map(|h| h.run),
        Some(first.clone()),
        "kept, not passed"
    );
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.failures, 0);
    // Placed again once the refusal is up, with the same run.
    let (_, again) = assigned_to(&core.tick(later(10)).await.unwrap()).unwrap();
    assert_ne!(again.instance_id, assign.instance_id);
    let handed = core.db.trigger_run_handed("sync").await.unwrap();
    assert_eq!(handed.map(|h| h.run), Some(first));
}

/// agy's reviews of M5.3j, the user's A: a refused trigger's wait is in the database, its
/// next look its end: never left at "never" though its only worker refused it.
#[tokio::test]
async fn a_trigger_its_only_worker_refused_is_looked_at_again_when_its_wait_ends() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.handle_in_round("w1", not_placed(&assign, "no free watcher slot"), later(2))
        .await
        .unwrap();
    assert_eq!(assigned_to(&core.tick(later(3)).await.unwrap()), None);
    let next = core.db.next_fires().await.unwrap()[&DagId::new("sync").unwrap()];
    assert_eq!(next, Some(later(7)), "the wait's end, not never");
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!((stored.failures, stored.not_before), (0, Some(later(7))));
}

/// agy's review of M5.3j, round 3: the write first, then the memory it makes true.
#[tokio::test]
async fn a_trigger_not_placed_whose_write_fails_keeps_its_slot_and_no_refusal() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.db.fail_write(1);
    let failed = core
        .handle("w1", not_placed(&assign, "no free watcher slot"), later(2))
        .await;
    assert!(failed.is_err(), "{failed:?}");
    assert_eq!(core.dispatcher.worker("w1").unwrap().wait_steps.len(), 1);
    assert_eq!(core.dispatcher.trigger_refusers("sync"), None);
}

/// M5.3k: a DAG's own timeline says where its trigger went, and why it wasn't placed.
#[tokio::test]
async fn a_dags_timeline_says_where_its_trigger_went_and_why_not() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.handle_in_round("w1", not_placed(&assign, "no free watcher slot"), later(2))
        .await
        .unwrap();
    let lines = core.dispatcher.take_timeline();
    let said: Vec<(&str, &str)> = lines
        .iter()
        .map(|l| (l.level.as_str(), l.message.as_str()))
        .collect();
    assert_eq!(
        said,
        [
            ("info", "the trigger given to w1"),
            (
                "warning",
                "not placed on w1: no free watcher slot: placed again at 2026-10-21T08:00:07Z, \
                 other workers first"
            ),
        ]
    );
    let dag = schedr_db::timeline::About::Dag("sync".to_owned());
    assert!(lines.iter().all(|l| l.about == dag), "{lines:?}");
}

/// agy's fourth review of M5.3j: a trigger told to stop whose end can't be written keeps its
/// stop and its slot, so handled again it is completed, not skipped.
#[tokio::test]
async fn a_stop_whose_write_fails_is_kept_for_its_next_handling() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let dag = DagId::new("sync").unwrap();
    core.db.set_paused(&dag, true).await.unwrap();
    core.tick(later(3)).await.unwrap();
    let ended = || {
        worker_message::Message::TriggerStopped(pb::TriggerStopped {
            dag_id: assign.dag_id.clone(),
            instance_id: assign.instance_id.clone(),
            struck: true,
            ..pb::TriggerStopped::default()
        })
    };
    core.db.fail_write(1);
    assert!(core.handle("w1", ended(), later(4)).await.is_err());
    assert_eq!(core.dispatcher.worker("w1").unwrap().wait_steps.len(), 1);
    assert!(core.stopping_triggers.contains_key(&assign.instance_id));
    core.handle("w1", ended(), later(5)).await.unwrap();
    assert_eq!(core.dispatcher.worker("w1").unwrap().wait_steps.len(), 0);
    assert!(!core.stopping_triggers.contains_key(&assign.instance_id));
}

/// agy's fifth review of M5.3j: refusers stay refusers until the trigger has run somewhere, so a
/// third worker with less room is tried once two with more have refused (they took turns,
/// each forgetting the other); once every worker has refused, the round of them starts again.
#[tokio::test]
async fn a_trigger_two_workers_refused_goes_to_a_third_then_starts_the_round_again() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.register(&register("w2", "i2", vec![]), later(2))
        .await
        .unwrap();
    let small = pb::Register {
        watcher_slots: 100,
        ..register("w3", "i3", vec![])
    };
    core.register(&small, later(2)).await.unwrap();
    let why = "extension `spark`: its service is starting";
    core.handle_in_round("w1", not_placed(&assign, why), later(2))
        .await
        .unwrap();
    let (worker, second) = assigned_to(&core.tick(later(8)).await.unwrap()).unwrap();
    assert_eq!(worker, "w2");
    core.handle_in_round("w2", not_placed(&second, why), later(9))
        .await
        .unwrap();
    let (worker, third) = assigned_to(&core.tick(later(15)).await.unwrap()).unwrap();
    assert_eq!(worker, "w3", "both refusers tried last");
    core.handle_in_round("w3", not_placed(&third, why), later(16))
        .await
        .unwrap();
    let (worker, _) = assigned_to(&core.tick(later(22)).await.unwrap()).unwrap();
    assert_eq!(worker, "w1", "every worker refused: the one with most room");
    assert_eq!(
        core.dispatcher.trigger_refusers("sync"),
        None,
        "a new round"
    );
}

/// agy's fifth review of M5.3j: a stop handled alone is one transaction, memory put back with
/// it, so whichever of its writes fails, handled again it ends as it would have: its slot freed,
/// its run ended, its strike counted once.
#[tokio::test]
async fn a_stop_handled_alone_is_one_transaction_whichever_write_fails() {
    let stop = |assign: &pb::AssignTrigger| {
        worker_message::Message::TriggerStopped(pb::TriggerStopped {
            dag_id: assign.dag_id.clone(),
            instance_id: assign.instance_id.clone(),
            struck: true,
            done: true,
            ..pb::TriggerStopped::default()
        })
    };
    let (mut clean, assign) = Box::pin(with_trigger()).await;
    clean.db.count_writes();
    clean.handle("w1", stop(&assign), later(4)).await.unwrap();
    let writes = clean.db.writes();
    assert!(writes > 1, "{writes} writes: nothing to cut between");
    let strikes = |core: &MasterCore| {
        let db = core.db.clone();
        async move {
            let read = db.wait_step_strikes("sync", "found").await.unwrap();
            read.map(|s| s.strikes)
        }
    };
    let expected = strikes(&clean).await;
    assert_eq!(expected, Some(1));
    for nth in 1..=writes {
        let (mut core, assign) = Box::pin(with_trigger()).await;
        core.db.fail_write(nth);
        assert!(
            core.handle("w1", stop(&assign), later(4)).await.is_err(),
            "write {nth}"
        );
        core.handle("w1", stop(&assign), later(5)).await.unwrap();
        let slots = core.dispatcher.worker("w1").unwrap().wait_steps.len();
        assert_eq!(slots, 0, "write {nth} failing: the slot kept");
        assert_eq!(strikes(&core).await, expected, "write {nth} failing");
        let run = core.db.trigger_run("sync", &assign.instance_id).await;
        assert!(
            run.unwrap().unwrap().ended_at.is_some(),
            "write {nth} failing"
        );
    }
}

/// With a DAG started by a trigger, unpaused, its trigger not given yet.
async fn trigger_to_place() -> MasterCore {
    let core = with_dag_of(&event_file()).await;
    core.db
        .set_paused(&DagId::new("sync").unwrap(), false)
        .await
        .unwrap();
    core
}

/// The trigger runs each worker holds: in memory, and in the database (agy's sixth review of
/// M5.3j, the user's A: memory is rebuilt from the database, so the two are always equal).
async fn trigger_slots(
    core: &MasterCore,
) -> (
    BTreeMap<String, BTreeSet<String>>,
    BTreeMap<String, BTreeSet<String>>,
) {
    let mut memory = BTreeMap::new();
    for worker in ["w1", "w2"] {
        if let Some(w) = core.dispatcher.worker(worker) {
            memory.insert(worker.to_owned(), w.triggers.clone());
        }
    }
    let mut stored: BTreeMap<String, BTreeSet<String>> = memory
        .keys()
        .map(|w| (w.clone(), BTreeSet::new()))
        .collect();
    for hold in core.db.trigger_holds().await.unwrap() {
        stored
            .entry(hold.worker_id)
            .or_default()
            .insert(hold.instance_id);
    }
    (memory, stored)
}

/// agy's fifth and sixth reviews of M5.3j: whichever write of placing a trigger fails, memory's
/// trigger slots are what the database holds, and a later pass places it.
#[tokio::test]
async fn a_placement_whose_write_fails_leaves_memory_as_the_database_holds_it() {
    let mut clean = Box::pin(trigger_to_place()).await;
    clean.db.count_writes();
    assert!(assign_of(&clean.tick(later(1)).await.unwrap()).is_some());
    let writes = clean.db.writes();
    assert!(writes > 1, "{writes} writes");
    for nth in 1..=writes {
        let mut core = Box::pin(trigger_to_place()).await;
        core.db.fail_write(nth);
        let failed = core.tick(later(1)).await;
        let (memory, stored) = trigger_slots(&core).await;
        assert_eq!(memory, stored, "write {nth} failing ({failed:?})");
        let placed = assign_of(&core.tick(later(2)).await.unwrap()).is_some()
            || failed.is_ok_and(|out| assign_of(&out).is_some());
        assert!(placed, "write {nth} failing: placed later");
    }
}

/// agy's sixth review of M5.3j: a placement whose commit stored but whose answer was lost sends
/// nothing; its run holds the slot, and once the worker's heartbeats show it never got it (past
/// an assignment's time to arrive) the release rule ends it, not counted, and it is placed again
/// (decision note 52).
#[tokio::test]
async fn a_placement_stored_and_its_answer_lost_is_settled_by_the_heartbeat() {
    let mut core = Box::pin(trigger_to_place()).await;
    core.db.lose_commit_answer();
    assert!(core.tick(later(1)).await.is_err());
    let (memory, stored) = trigger_slots(&core).await;
    assert_eq!(memory, stored);
    assert_eq!(stored["w1"].len(), 1, "stored: its slot held");
    let beat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    // Within an assignment's time to arrive, left as it is.
    core.handle("w1", beat(), later(2)).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap().len(), 1);
    // Past the hold, its worker's report not listing it: the release rule lets it go (decision
    // note 52), at the trigger loop's next look, never at the heartbeat.
    let late = later(2) + core.unknown_hold();
    core.handle("w1", beat(), late).await.unwrap();
    assert_eq!(
        core.db.trigger_holds().await.unwrap().len(),
        1,
        "not at the heartbeat"
    );
    core.release_due(late).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());
    assert_eq!(
        core.dispatcher.worker("w1").unwrap().triggers,
        BTreeSet::new()
    );
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(
        (stored.failures, stored.instance_id),
        (0, None),
        "not the trigger's failure"
    );
    assert!(
        assign_of(&core.tick(late).await.unwrap()).is_some(),
        "placed again"
    );
}

/// agy's sixth review of M5.3j: a placement whose commit stored nothing, its answer lost, leaves
/// no slot held: memory is what the database holds.
#[tokio::test]
async fn a_placement_lost_unstored_holds_no_slot() {
    let mut core = Box::pin(trigger_to_place()).await;
    core.db.lose_commit_unstored();
    assert!(core.tick(later(1)).await.is_err());
    let (memory, stored) = trigger_slots(&core).await;
    assert_eq!(memory, stored);
    assert_eq!(stored["w1"], BTreeSet::new());
    assert!(assign_of(&core.tick(later(2)).await.unwrap()).is_some());
}

/// agy's sixth review of M5.3j: a trigger told to stop that then says it wasn't placed didn't
/// run there: the DAG's refusers stay.
#[tokio::test]
async fn a_stopping_triggers_refusal_keeps_its_dags_refusers() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.register(&register("w2", "i2", vec![]), later(2))
        .await
        .unwrap();
    core.handle_in_round("w1", not_placed(&assign, "a service not ready"), later(2))
        .await
        .unwrap();
    let (worker, second) = assigned_to(&core.tick(later(8)).await.unwrap()).unwrap();
    assert_eq!(worker, "w2");
    core.db
        .set_paused(&DagId::new("sync").unwrap(), true)
        .await
        .unwrap();
    core.tick(later(9)).await.unwrap();
    assert!(core.stopping_triggers.contains_key(&second.instance_id));
    core.handle_in_round("w2", not_placed(&second, "a service not ready"), later(10))
        .await
        .unwrap();
    let refusers = core.dispatcher.trigger_refusers("sync").cloned();
    assert_eq!(refusers, Some(["w1".to_owned()].into()));
    assert!(!core.stopping_triggers.contains_key(&second.instance_id));
}

/// agy's sixth review of M5.3j, the user's A: whichever write of stopping a trigger fails,
/// memory's trigger slots and those stopping are what the database holds.
#[tokio::test]
async fn a_stop_whose_write_fails_leaves_memory_as_the_database_holds_it() {
    let paused = async || {
        let (core, assign) = Box::pin(with_trigger()).await;
        core.db
            .set_paused(&DagId::new("sync").unwrap(), true)
            .await
            .unwrap();
        (core, assign)
    };
    let (mut clean, _) = paused().await;
    clean.db.count_writes();
    clean.tick(later(3)).await.unwrap();
    let writes = clean.db.writes();
    for nth in 1..=writes {
        let (mut core, assign) = paused().await;
        core.db.fail_write(nth);
        let failed = core.tick(later(3)).await;
        let (memory, stored) = trigger_slots(&core).await;
        assert_eq!(memory, stored, "write {nth} failing ({failed:?})");
        let holds = core.db.trigger_holds().await.unwrap();
        let stopping = holds.iter().any(|h| h.stopping);
        assert_eq!(
            core.stopping_triggers.contains_key(&assign.instance_id),
            stopping,
            "write {nth} failing"
        );
    }
}

/// The user, 2026-11-30: a `cleanup_anywhere` cleanup is cancelled by default (each try runs
/// only on the master's `go`, within half a lease from before it asked), so lost during the
/// cleanup, no task left there, it moves once the worker is lost, without the move wait a task
/// still running needs (decision 256); lost during the task, it waits as before.
#[tokio::test]
async fn a_cleanup_lost_during_itself_moves_at_once_and_during_its_task_waits() {
    for task_ended in [true, false] {
        let mut core = with_dag_of(&anywhere_file()).await;
        trigger(&mut core).await;
        let out = core.tick(ts(NOW)).await.unwrap();
        let master_message::Message::AssignTask(assign) = message(&out[0]) else {
            panic!("expected AssignTask")
        };
        let attempt_id = assign.attempt_id.clone();
        let started = worker_message::Message::Started(pb::Started {
            attempt_id: attempt_id.clone(),
            start_method: pb::StartMethod::Spawn.into(),
            ..pb::Started::default()
        });
        core.handle_in_round("w1", started, ts(NOW)).await.unwrap();
        if task_ended {
            let ended = worker_message::Message::TaskEnded(pb::TaskEnded {
                result: Some(pb::Finished {
                    attempt_id: attempt_id.clone(),
                    status: pb::AttemptStatus::Success.into(),
                    ..pb::Finished::default()
                }),
            });
            core.handle_in_round("w1", ended, ts(NOW)).await.unwrap();
        }
        core.disconnected("w1", ts(NOW)).await.unwrap();
        core.tick(later(61)).await.unwrap();
        core.register(&register("w2", "i2", vec![]), later(62))
            .await
            .unwrap();
        // Just past the loss, before the cancel grace and the move wait.
        core.tick(later(63)).await.unwrap();
        let moved = core.db.attempt(&attempt_id).await.unwrap().unwrap();
        let expected = if task_ended { "w2" } else { "" };
        assert_eq!(
            moved.worker_id.as_str(),
            expected,
            "task ended: {task_ended}"
        );
        if task_ended {
            // Given back by w2 from a slow queue: due at once again, not after a new move
            // wait (agy's seventh review of M5.3j).
            let given_back = worker_message::Message::Rejected(pb::Rejected {
                attempt_id: format!("{attempt_id}_1"),
                reason: pb::RejectReason::Withdrawn.into(),
                detail: "its queue was slow".to_owned(),
                ..pb::Rejected::default()
            });
            // A round between: the cleanup isn't waiting then, so its due time is forgotten.
            core.tick(later(64)).await.unwrap();
            core.handle_in_round("w2", given_back, later(65))
                .await
                .unwrap();
            let back = core.db.attempt(&attempt_id).await.unwrap().unwrap();
            assert_eq!(back.worker_id, "");
            core.tick(later(66)).await.unwrap();
            let again = core.db.attempt(&attempt_id).await.unwrap().unwrap();
            assert_eq!(again.worker_id, "w2", "out again at once");
        }
    }
}

/// agy's seventh review of M5.3j: a stop a batch's earlier message made is seen by its later
/// `TriggerStopped` (the decision reads the database inside the transaction): the run is let go.
#[tokio::test]
async fn a_stop_made_earlier_in_a_batch_is_seen_by_its_trigger_stopped() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let settings = Settings {
        max_queued_events: 2,
        ..Settings::default()
    };
    let mut core = MasterCore::new(db, settings);
    let (_, outgoing) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    core.upload(upload_of(&job.parse_job_id, &event_file()), ts(NOW))
        .await
        .unwrap();
    core.db
        .set_paused(&DagId::new("sync").unwrap(), false)
        .await
        .unwrap();
    let assign = assign_of(&core.tick(later(1)).await.unwrap()).unwrap();
    for (seq, key) in [(1, "a"), (2, "b")] {
        core.handle_in_round("w1", found(&assign, seq, key), later(2))
            .await
            .unwrap();
    }
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query("UPDATE runs SET state = 'queued'")
        .execute(pool)
        .await
        .unwrap();
    // A third event hits the back-pressure (the trigger stopped), and the trigger ends at once.
    let ended = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        done: true,
        ..pb::TriggerStopped::default()
    });
    core.handle_triggers("w1", vec![found(&assign, 3, "c"), ended], later(3))
        .await
        .unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new(), "let go");
    assert!(core.stopping_triggers.is_empty());
}

/// agy's seventh review of M5.3j: a worker gone holds no trigger run once its process can't run
/// it; a stopping run a heartbeat doesn't report is held for the hold too, in master time, then
/// let go by the release rule (decision note 52).
#[tokio::test]
async fn a_gone_worker_holds_no_run_and_an_unreported_stop_waits_the_grace() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.db
        .set_paused(&DagId::new("sync").unwrap(), true)
        .await
        .unwrap();
    core.tick(later(3)).await.unwrap();
    assert!(core.stopping_triggers.contains_key(&assign.instance_id));
    let beat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    // A heartbeat sent before the stop arrived: within the grace, still held.
    core.handle("w1", beat(), later(4)).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap().len(), 1);
    let late = later(4) + core.unknown_hold();
    core.handle("w1", beat(), late).await.unwrap();
    core.release_due(late).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());

    // Another run, held by a worker then lost: let go by the release rule once its process was
    // silent for the hold (B290, decision note 52), never at the loss itself (agy's eighth
    // review: released at the loss, its progress pointed at a released run).
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.disconnected("w1", later(2)).await.unwrap();
    core.tick(later(200)).await.unwrap();
    core.tick(later(201)).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_ne!(
        stored.instance_id,
        Some(assign.instance_id),
        "its progress let go too"
    );
}

/// agy's eighth review of M5.3j: a refused event fails its trigger, which the master now tells
/// to stop: its run stays held, stopping, until the worker says it has stopped.
#[tokio::test]
async fn a_refused_events_trigger_keeps_its_slot_until_it_has_stopped() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let bad = worker_message::Message::TriggerEvent(pb::TriggerEvent {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        seq: 1,
        key: String::new(),
        data_json: b"1".to_vec(),
        at: None,
    });
    let out = core.handle("w1", bad, later(2)).await.unwrap();
    assert!(
        out.iter()
            .any(|o| matches!(message(o), master_message::Message::CancelTrigger(_))),
        "{out:?}"
    );
    let holds = core.db.trigger_holds().await.unwrap();
    assert_eq!(holds.len(), 1, "still held");
    assert!(holds[0].stopping);
    let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        ..pb::TriggerStopped::default()
    });
    core.handle("w1", stopped, later(3)).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());
}

/// agy's ninth review of M5.3j: a new incarnation's registration says nothing of what the old one
/// may still run (decision 443): its trigger isn't ended at once (two copies, B290) but once
/// unreported past the hold, then placed again.
#[tokio::test]
async fn a_new_incarnation_leaves_the_old_ones_trigger_to_the_grace() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.disconnected("w1", later(2)).await.unwrap();
    core.register(&register("w1", "i2", vec![]), later(3))
        .await
        .unwrap();
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(
        stored.instance_id.as_deref(),
        Some(assign.instance_id.as_str()),
        "not ended"
    );
    assert_eq!(
        core.db.trigger_holds().await.unwrap().len(),
        1,
        "still held"
    );
    assert!(
        assign_of(&core.tick(later(4)).await.unwrap()).is_none(),
        "no second copy"
    );
    let beat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    core.handle("w1", beat(), later(5)).await.unwrap();
    let late = later(5) + core.unknown_hold();
    core.handle("w1", beat(), late).await.unwrap();
    // The old process silent for the hold: the release rule lets its run go (decision note 52).
    core.release_due(late).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());
    assert!(
        assign_of(&core.tick(late).await.unwrap()).is_some(),
        "placed again"
    );
}

/// agy's ninth review of M5.3j: with no switched-on trigger left (the last made manual while its
/// trigger ran), a running trigger still wakes the trigger pass.
#[tokio::test]
async fn a_running_trigger_wakes_the_pass_with_no_dag_trigger_left() {
    let (core, _) = Box::pin(with_trigger()).await;
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query("DELETE FROM dag_triggers")
        .execute(pool)
        .await
        .unwrap();
    let check = schedr_db::probe::Check::Triggers;
    assert!(core.db.exists(check, later(2)).await.unwrap());
}

/// agy's tenth review of M5.3j, the user's A: a run records the process it was given to, so a
/// new incarnation, registering again or bringing new code, never ends or replaces the old one's
/// run before the grace for unreported runs: one copy at any moment (B290).
#[tokio::test]
async fn an_older_process_run_is_left_to_the_grace_whatever_the_new_one_does() {
    for new_code in [false, true] {
        let (mut core, assign) = Box::pin(with_trigger()).await;
        core.disconnected("w1", later(2)).await.unwrap();
        let next = |hash: &str| pb::Register {
            roots: vec![root(hash)],
            ..register("w1", "i2", vec![])
        };
        let hash = if new_code { "h2" } else { "h1" };
        core.register(&next(hash), later(3)).await.unwrap();
        // Its connection blips: it registers again, the master knowing it now.
        core.disconnected("w1", later(4)).await.unwrap();
        core.register(&next(hash), later(5)).await.unwrap();
        let out = core.tick(later(6)).await.unwrap();
        assert!(
            assign_of(&out).is_none(),
            "new code {new_code}: no second copy: {out:?}"
        );
        let stored = core.db.trigger("sync").await.unwrap().unwrap();
        assert_eq!(
            stored.instance_id.as_deref(),
            Some(assign.instance_id.as_str()),
            "new code {new_code}: the old run stands"
        );
        assert_eq!(core.db.trigger_holds().await.unwrap().len(), 1);
    }
}

/// agy's eleventh review of M5.3j: a new incarnation leaving cleanly doesn't let the older one's
/// trigger start again before that process's deadline: its run stands until the release rule
/// lets it go, past the hold, not the cancel grace alone (B290, decision note 52).
#[tokio::test]
async fn an_older_processs_trigger_waits_its_hold_when_the_new_one_deregisters() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.disconnected("w1", later(2)).await.unwrap();
    core.register(&register("w1", "i2", vec![]), later(3))
        .await
        .unwrap();
    let bye = worker_message::Message::Deregister(pb::Deregister {});
    core.handle_in_round("w1", bye, later(4)).await.unwrap();
    core.register(&register("w2", "i3", vec![]), later(4))
        .await
        .unwrap();
    // Past the cancel grace (5 s), within the hold: the old run stands, no copy (decision
    // note 52: nothing but the release rule lets it go).
    core.tick(later(20)).await.unwrap();
    let early = core.tick(later(30)).await.unwrap();
    assert!(assign_of(&early).is_none(), "{early:?}");
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.instance_id, Some(assign.instance_id));
    let late = later(21) + core.unknown_hold();
    assert!(
        assign_of(&core.tick(late).await.unwrap()).is_some(),
        "placed after the hold"
    );
}

/// agy's twelfth review of M5.3j, decision note 52: a `wait_for` trigger's call told to stop,
/// its worker then lost, holds its DAG until a hold has passed since the stop (the worker's
/// deadline and its grace), never released with the loss; then, a heartbeat later (its stop
/// may be on its way, decision note 53), the next call starts.
#[tokio::test]
async fn a_stopping_call_of_a_lost_worker_holds_its_dag_for_the_hold_from_its_stop() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let call = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, true, later(4)).await.unwrap();
    core.tick(later(4)).await.unwrap();
    assert!(core.stopping_triggers.contains_key(&call.instance_id));
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    core.register(&register("w2", "i2", vec![]), later(4))
        .await
        .unwrap();
    let hold =
        i64::try_from((core.settings.trigger_cancel_grace + core.settings.lease_timeout).as_secs())
            .unwrap();
    let beat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    let mut at = 4;
    while at < 4 + hold - 1 {
        at = (at + 10).min(4 + hold - 1);
        core.handle_in_round("w2", beat(), later(at)).await.unwrap();
        assert!(
            assign_of(&core.tick(later(at)).await.unwrap()).is_none(),
            "w1 lost meanwhile, its stopping call held at {at} s"
        );
    }
    core.handle_in_round("w2", beat(), later(4 + hold + 1))
        .await
        .unwrap();
    assert!(
        assign_of(&core.tick(later(4 + hold + 1)).await.unwrap()).is_none(),
        "let go on time: a heartbeat for its stop on its way (the user's A1, decision note 53)"
    );
    let interval = i64::try_from(core.settings.heartbeat_interval.as_secs()).unwrap();
    let after = 4 + hold + 1 + interval;
    core.handle_in_round("w2", beat(), later(after))
        .await
        .unwrap();
    let again = assign_of(&core.tick(later(after)).await.unwrap());
    assert!(
        again.is_some(),
        "called again past the hold and the heartbeat"
    );
}

/// agy's twelfth review of M5.3j, decision note 52: an older process's unknown instance is a row,
/// so its newer process leaving cleanly doesn't drop it: it holds the `wait_for` DAGs until the
/// hold from when it was told to stop.
#[tokio::test]
async fn an_older_processs_unknown_call_holds_after_the_new_one_deregisters() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let mut back = register("w2", "i2", vec![]);
    back.running_triggers = vec!["from-before".to_owned()];
    core.register(&back, later(3)).await.unwrap();
    core.disconnected("w2", later(4)).await.unwrap();
    core.register(&register("w2", "i3", vec![]), later(5))
        .await
        .unwrap();
    let bye = worker_message::Message::Deregister(pb::Deregister {});
    core.handle_in_round("w2", bye, later(6)).await.unwrap();
    assert!(
        assign_of(&core.tick(later(7)).await.unwrap()).is_none(),
        "held: its process may still run it"
    );
    let past = later(3) + core.unknown_hold() + jiff::SignedDuration::from_secs(1);
    let beat = worker_message::Message::Heartbeat(pb::Heartbeat::default());
    core.handle_in_round("w1", beat, past).await.unwrap();
    assert!(
        assign_of(&core.tick(past).await.unwrap()).is_some(),
        "let go past the hold"
    );
}

/// agy's twelfth review of M5.3j, decision note 52: the moment a held run may be let go is
/// published for the round's tick, so an idle trigger loop looks then; none held, none published.
#[tokio::test]
async fn the_next_release_moment_is_published_for_the_tick() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let release_at = core.dispatcher.trigger_release_at();
    let hold = core.settings.trigger_cancel_grace + core.settings.lease_timeout;
    // On the monotonic clock: a hold after its assignment, as the pass saw it.
    let ahead = release_at
        .get()
        .expect("one held")
        .saturating_duration_since(tokio::time::Instant::now());
    assert!(
        ahead <= hold && ahead + Duration::from_secs(5) > hold,
        "{ahead:?}"
    );
    assert!(!release_at.has_come());
    let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        done: true,
        ..pb::TriggerStopped::default()
    });
    core.handle("w1", stopped, later(2)).await.unwrap();
    core.db
        .set_paused(&DagId::new("sync").unwrap(), true)
        .await
        .unwrap();
    core.tick(later(3)).await.unwrap();
    assert_eq!(release_at.get(), None, "none held");
}

/// agy's thirteenth review of M5.3j: a live worker's heartbeats not listing a run don't let it
/// go: its assignment may sit unread in its stream and start later. Only its silence, or its own
/// word, does (decision note 52).
#[tokio::test]
async fn heartbeats_not_listing_a_run_dont_let_it_go_while_its_worker_lives() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let beat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    let hold =
        i64::try_from((core.settings.trigger_cancel_grace + core.settings.lease_timeout).as_secs())
            .unwrap();
    let mut at = 1;
    while at < 1 + 2 * hold {
        at += 10;
        core.handle_in_round("w1", beat(), later(at)).await.unwrap();
        assert!(
            assign_of(&core.tick(later(at)).await.unwrap()).is_none(),
            "no second copy at {at} s"
        );
    }
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.instance_id, Some(assign.instance_id));
}

/// agy's thirteenth review of M5.3j: the loop stops only a run whose worker is live (a stop to
/// one away was dropped, its hold counted from then); back with the same process, it is stopped
/// on its new stream, and a stopping run it still lists is told again, its hold from then.
#[tokio::test]
async fn a_trigger_is_stopped_only_on_a_live_stream() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.disconnected("w1", later(2)).await.unwrap();
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, true, later(3)).await.unwrap();
    let out = core.tick(later(3)).await.unwrap();
    assert!(
        !out.iter()
            .any(|o| matches!(message(o), master_message::Message::CancelTrigger(_))),
        "{out:?}"
    );
    assert!(core.stopping_triggers.is_empty(), "away: not stopped");
    let mut back = register("w1", "i1", vec![]);
    back.running_triggers = vec![assign.instance_id.clone()];
    core.register(&back, later(40)).await.unwrap();
    let out = core.tick(later(41)).await.unwrap();
    assert!(
        out.iter()
            .any(|o| matches!(message(o), master_message::Message::CancelTrigger(_))),
        "back: stopped on its stream: {out:?}"
    );
    assert!(core.stopping_triggers.contains_key(&assign.instance_id));
    // Its hold from the stop it got, not from when it was away.
    let hold = core.settings.trigger_cancel_grace + core.settings.lease_timeout;
    let early = later(3) + hold + Duration::from_secs(1);
    core.release_due(early).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap().len(), 1, "held");
    core.release_due(later(41) + hold).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());
}

/// agy's thirteenth review of M5.3j: a stop rolled back leaves no time behind; the stop that is
/// stored counts its hold from itself.
#[tokio::test]
async fn a_stop_rolled_back_leaves_its_time_to_none() {
    let sync = DagId::new("sync").unwrap();
    for nth in 1..=12 {
        let (mut core, assign) = Box::pin(with_trigger()).await;
        core.db.set_paused_at(&sync, true, later(3)).await.unwrap();
        core.db.fail_write(nth);
        let failed = core.tick(later(3)).await;
        let stopping = core
            .db
            .trigger_hold(&assign.instance_id)
            .await
            .unwrap()
            .is_some_and(|h| h.stopping);
        if failed.is_ok() || stopping {
            continue;
        }
        // The stop's own write failed: stopped later, its hold from then.
        core.tick(later(50)).await.unwrap();
        assert!(core.stopping_triggers.contains_key(&assign.instance_id));
        let hold = core.settings.trigger_cancel_grace + core.settings.lease_timeout;
        core.release_due(later(4) + hold).await.unwrap();
        assert_eq!(
            core.db.trigger_holds().await.unwrap().len(),
            1,
            "write {nth}: held from the stored stop"
        );
        return;
    }
    panic!("no write of the stop failed alone");
}

/// agy's fourteenth review of M5.3j: the trigger pass binds what it sends to the stream current
/// when it decided (none: one no stream has), so a later stream never gets it.
#[tokio::test]
async fn the_trigger_pass_binds_its_messages_to_the_streams_it_decided_for() {
    let mut core = Box::pin(trigger_to_place()).await;
    assert!(
        core.sessions().current("w1").is_none(),
        "no session in these tests"
    );
    let out = core.tick(later(1)).await.unwrap();
    let assign = out
        .iter()
        .find(|o| matches!(message(o), master_message::Message::AssignTrigger(_)))
        .expect("placed");
    assert_eq!(assign.stream, Some(0), "no stream then: none may get it");
}

/// Decision note 53: a running trigger run whose worker reported, having handled its assignment,
/// without listing it is let go at once (it never started, or ended and said so); a report not
/// covering the assignment, one listing it, or one with a stop of it waiting to be handled
/// settles nothing.
#[tokio::test]
async fn a_run_its_worker_handled_and_doesnt_list_is_let_go_at_once() {
    use crate::core::stream_read::TriggerMessage;
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let id = assign.instance_id.clone();
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream("w1");
    let on = ("w1", stream);
    arrivals.trigger_sent(on, &id, TriggerMessage::Assign, (3, later(0)));
    let held = async |core: &mut MasterCore, at: i64| {
        core.release_due(later(at)).await.unwrap();
        core.db.trigger_holds().await.unwrap().len()
    };
    arrivals.trigger_report(on, 2, &[]);
    assert_eq!(
        held(&mut core, 2).await,
        1,
        "its assignment not handled yet"
    );
    arrivals.processed("w1", stream, 3, (core.steady)(later(3)));
    arrivals.trigger_report(on, 3, std::slice::from_ref(&id));
    assert_eq!(held(&mut core, 3).await, 1, "listed: it runs");
    arrivals.trigger_stop_arrived(on, &id);
    arrivals.trigger_report(on, 4, &[]);
    assert_eq!(held(&mut core, 4).await, 1, "its stop waits to be handled");
    arrivals.trigger_stops_handled(on, std::slice::from_ref(&id));
    assert!(
        arrivals.take_trigger_news(),
        "the round wakes the trigger loop"
    );
    assert_eq!(
        held(&mut core, 5).await,
        0,
        "let go at once, not a hold later"
    );
    let stored = core.db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(stored.instance_id, None, "placed again");
    assert_eq!(stored.failures, 0, "no failure counted");
}

/// Decision note 53: an assignment the master never sent is let go at once.
#[tokio::test]
async fn a_trigger_assignment_never_sent_is_let_go_at_once() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.arrivals().trigger_unsent("w1", &assign.instance_id);
    core.release_due(later(2)).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());
}

/// Decision note 53: a stopping run whose worker handled its cancel is let go the trigger's cancel
/// grace after the master heard so, not a grace and a lease after its stop.
#[tokio::test]
async fn a_stopping_run_whose_cancel_was_handled_is_let_go_a_grace_after() {
    use crate::core::stream_read::TriggerMessage;
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, true, later(3)).await.unwrap();
    let out = core.tick(later(3)).await.unwrap();
    assert!(
        out.iter()
            .any(|o| matches!(message(o), master_message::Message::CancelTrigger(_))),
        "{out:?}"
    );
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream("w1");
    arrivals.trigger_sent(
        ("w1", stream),
        &assign.instance_id,
        TriggerMessage::Cancel,
        (7, later(0)),
    );
    arrivals.processed("w1", stream, 6, (core.steady)(later(4)));
    core.release_due(later(4)).await.unwrap();
    assert_eq!(
        core.db.trigger_holds().await.unwrap().len(),
        1,
        "not handled yet"
    );
    arrivals.processed("w1", stream, 7, (core.steady)(later(5)));
    // Still listed: let go anyway a grace after (B279).
    arrivals.trigger_report(("w1", stream), 7, std::slice::from_ref(&assign.instance_id));
    let grace = core.settings.trigger_cancel_grace;
    core.release_due(later(5) + grace - Duration::from_millis(1))
        .await
        .unwrap();
    assert_eq!(
        core.db.trigger_holds().await.unwrap().len(),
        1,
        "within its grace"
    );
    core.release_due(later(5) + grace).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());
}

/// Decision note 53: what an earlier stream said counts for nothing on the next: the new stream's
/// report, leaving out a run whose messages went out on the old one, settles nothing.
#[tokio::test]
async fn an_earlier_streams_trigger_facts_settle_nothing_on_the_next() {
    use crate::core::stream_read::TriggerMessage;
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let arrivals = core.arrivals();
    let old = arrivals.new_stream("w1");
    arrivals.trigger_sent(
        ("w1", old),
        &assign.instance_id,
        TriggerMessage::Assign,
        (3, later(0)),
    );
    let new = arrivals.new_stream("w1");
    arrivals.processed("w1", new, 5, (core.steady)(later(2)));
    arrivals.trigger_report(("w1", new), 5, &[]);
    core.release_due(later(2)).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap().len(), 1);
}

/// Codex's review of decision note 53: a stream's facts speak only for its own process. A cancel
/// of an older process's run delivered to its worker's new process, handled there and left out of
/// its report, lets nothing go: the older process may still run it.
#[tokio::test]
async fn a_new_process_streams_word_doesnt_settle_an_older_process_run() {
    use crate::core::stream_read::TriggerMessage;
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, true, later(3)).await.unwrap();
    core.tick(later(3)).await.unwrap();
    core.disconnected("w1", later(4)).await.unwrap();
    core.register(&register("w1", "i2", vec![]), later(4))
        .await
        .unwrap();
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream("w1");
    arrivals.trigger_sent(
        ("w1", stream),
        &assign.instance_id,
        TriggerMessage::Cancel,
        (2, later(0)),
    );
    arrivals.processed("w1", stream, 2, (core.steady)(later(5)));
    arrivals.trigger_report(("w1", stream), 2, &[]);
    let grace = core.settings.trigger_cancel_grace;
    core.release_due(later(6) + grace).await.unwrap();
    assert_eq!(
        core.db.trigger_holds().await.unwrap().len(),
        1,
        "the older process's run waits its hold"
    );
}

/// Codex's review of decision note 53: a run whose stop arrived and waits to be handled is let go
/// by no branch of the release rule, its cancel's grace past or its hold: the stop's strike, or
/// its call done, would be lost.
#[tokio::test]
async fn a_run_whose_stop_waits_to_be_handled_is_not_let_go() {
    use crate::core::stream_read::TriggerMessage;
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, true, later(3)).await.unwrap();
    core.tick(later(3)).await.unwrap();
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream("w1");
    arrivals.trigger_sent(
        ("w1", stream),
        &assign.instance_id,
        TriggerMessage::Cancel,
        (2, later(0)),
    );
    arrivals.processed("w1", stream, 2, (core.steady)(later(4)));
    arrivals.trigger_stop_arrived(("w1", stream), &assign.instance_id);
    let hold = core.settings.trigger_cancel_grace + core.settings.lease_timeout;
    core.release_due(later(4) + hold + hold).await.unwrap();
    assert_eq!(
        core.db.trigger_holds().await.unwrap().len(),
        1,
        "its stop waits"
    );
    arrivals.trigger_stops_handled(("w1", stream), std::slice::from_ref(&assign.instance_id));
    core.release_due(later(4) + hold + hold).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());
}

/// Codex's second review of decision note 53, the user's A: a stop on its way when the release
/// rule let its run go still counts, once, from the process the run was given to; a second copy
/// counts nothing.
#[tokio::test]
async fn a_stop_arriving_after_its_run_was_let_go_counts_once() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, true, later(3)).await.unwrap();
    core.tick(later(3)).await.unwrap();
    let hold = core.settings.trigger_cancel_grace + core.settings.lease_timeout;
    core.release_due(later(3) + hold).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new(), "let go");
    let struck = || {
        worker_message::Message::TriggerStopped(pb::TriggerStopped {
            dag_id: assign.dag_id.clone(),
            instance_id: assign.instance_id.clone(),
            struck: true,
            ..pb::TriggerStopped::default()
        })
    };
    let strikes = async |core: &MasterCore| {
        core.db
            .wait_step_strikes("sync", "found")
            .await
            .unwrap()
            .map_or(0, |s| s.strikes)
    };
    let at = later(3) + hold + Duration::from_secs(1);
    core.handle_in_round("w1", struck(), at).await.unwrap();
    assert_eq!(strikes(&core).await, 1, "counted though let go");
    core.handle_in_round("w1", struck(), at).await.unwrap();
    assert_eq!(strikes(&core).await, 1, "once");
}

/// The user's A1 after Codex's second review of decision note 53: a `wait_for` call let go on
/// time (told to stop, its cancel handled, its grace past) doesn't hand its run to a new call in
/// the same pass; its stop, on its way with the call done, passes the run first, and the next
/// call gets the next run, not the same one again.
#[tokio::test]
async fn a_wait_for_call_let_go_on_time_waits_for_its_late_done_before_its_run_is_handed_again() {
    use crate::core::stream_read::TriggerMessage;
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(3)).await;
    let second = orders_succeeded(&core, ts("2026-10-22T00:00:00Z"), later(4)).await;
    let assign = assign_of(&core.tick(later(5)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&assign), first);
    // Told to stop (as for new code, the trigger still on), its cancel handled at 7 s.
    let record = core.db.trigger("sync").await.unwrap().unwrap();
    core.stop_trigger(&record, triggers::Keep::Stop, later(6), &mut Vec::new())
        .await
        .unwrap();
    core.sync_triggers().await;
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream("w1");
    arrivals.trigger_sent(
        ("w1", stream),
        &assign.instance_id,
        TriggerMessage::Cancel,
        (2, later(0)),
    );
    arrivals.processed("w1", stream, 2, (core.steady)(later(7)));
    let grace = i64::try_from(core.settings.trigger_cancel_grace.as_secs()).unwrap();
    let past = 7 + grace;
    assert!(
        assign_of(&core.tick(later(past)).await.unwrap()).is_none(),
        "its run not handed again at once"
    );
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new(), "let go");
    // Its done arrives late: the run passed, the next call gets the next one.
    core.handle_in_round("w1", returned(&assign), later(past + 1))
        .await
        .unwrap();
    let beat = i64::try_from(core.settings.heartbeat_interval.as_secs()).unwrap();
    let next = assign_of(&core.tick(later(past + beat + 1)).await.unwrap())
        .expect("called again after the wait");
    assert_eq!(handed_run(&next), second, "not the run it finished");
}

/// agy's review of decision note 53: a late call done passes only the run that call was handed,
/// never a later one its DAG's trigger now waits on (it was passed unhandled, lost for good).
#[tokio::test]
async fn a_late_call_done_passes_only_the_run_that_call_was_handed() {
    use crate::core::stream_read::TriggerMessage;
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(3)).await;
    let second = orders_succeeded(&core, ts("2026-10-22T00:00:00Z"), later(4)).await;
    let assign = assign_of(&core.tick(later(5)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&assign), first);
    let record = core.db.trigger("sync").await.unwrap().unwrap();
    core.stop_trigger(&record, triggers::Keep::Stop, later(6), &mut Vec::new())
        .await
        .unwrap();
    core.sync_triggers().await;
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream("w1");
    arrivals.trigger_sent(
        ("w1", stream),
        &assign.instance_id,
        TriggerMessage::Cancel,
        (2, later(0)),
    );
    arrivals.processed("w1", stream, 2, (core.steady)(later(7)));
    let grace = i64::try_from(core.settings.trigger_cancel_grace.as_secs()).unwrap();
    core.release_due(later(7 + grace)).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new(), "let go");
    // Meanwhile the trigger moved on: it now waits on `second`.
    let moved = schedr_db::run_of::RunOfSeen {
        run: second.clone(),
        at: later(8),
    };
    core.db.hand_trigger_run("sync", &moved).await.unwrap();
    core.handle_in_round("w1", returned(&assign), later(8 + grace))
        .await
        .unwrap();
    let handed = core.db.trigger_run_handed("sync").await.unwrap();
    assert_eq!(
        handed.map(|h| h.run),
        Some(second),
        "the late done passed a run its call wasn't handed"
    );
}

/// agy's review of decision note 53: a late stop counts only from the process its run was given:
/// one from the worker's next process counts nothing, and leaves the run's mark for its own.
#[tokio::test]
async fn a_late_stop_from_another_process_counts_nothing() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, true, later(3)).await.unwrap();
    core.tick(later(3)).await.unwrap();
    let hold = core.settings.trigger_cancel_grace + core.settings.lease_timeout;
    core.release_due(later(3) + hold).await.unwrap();
    core.disconnected("w1", later(3) + hold).await.unwrap();
    core.register(&register("w1", "i2", vec![]), later(3) + hold)
        .await
        .unwrap();
    let struck = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        struck: true,
        ..pb::TriggerStopped::default()
    });
    let at = later(3) + hold + Duration::from_secs(1);
    core.handle_in_round("w1", struck, at).await.unwrap();
    let strikes = core
        .db
        .wait_step_strikes("sync", "found")
        .await
        .unwrap()
        .map_or(0, |s| s.strikes);
    assert_eq!(strikes, 0, "another process's word");
    assert!(
        core.db
            .take_let_go(&assign.instance_id, ("w1", "i1"))
            .await
            .unwrap()
            .is_some(),
        "its own process's word still counts"
    );
}

/// agy's review of decision note 53: the release step prunes the stream's facts of runs no longer
/// held, even with none held at all, so a finished trigger's never wakes the loop again.
#[tokio::test]
async fn the_release_step_prunes_facts_of_runs_no_longer_held() {
    use crate::core::stream_read::TriggerMessage;
    let mut core = core().await;
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream("w1");
    arrivals.trigger_sent(
        ("w1", stream),
        "gone",
        TriggerMessage::Assign,
        (3, later(0)),
    );
    assert!(arrivals.has_trigger_facts());
    core.release_due(later(1)).await.unwrap();
    assert!(!arrivals.has_trigger_facts());
    arrivals.trigger_report(("w1", stream), 9, &[]);
    assert!(
        !arrivals.take_trigger_news(),
        "an idle heartbeat wakes nothing"
    );
}

/// B308: a running run let go on time (its process silent for a hold) whose stop arrives after
/// counts what it ended with, as its own stop would have, while no new call has started: a
/// failure is counted (its backoff with it), a generator's return stops the trigger.
#[tokio::test]
async fn a_running_runs_late_stop_counts_its_failure_or_return() {
    for kind in ["boom", "trigger_returned"] {
        let (mut core, assign) = Box::pin(with_trigger()).await;
        // Its worker gone silent: no new call can be placed (it's the only worker).
        core.disconnected("w1", later(2)).await.unwrap();
        let hold = core.settings.trigger_cancel_grace + core.settings.lease_timeout;
        core.release_due(later(2) + hold + hold).await.unwrap();
        assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new(), "let go");
        core.register(&register("w1", "i1", vec![]), later(200))
            .await
            .unwrap();
        let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
            dag_id: assign.dag_id.clone(),
            instance_id: assign.instance_id.clone(),
            error_kind: kind.to_owned(),
            ..pb::TriggerStopped::default()
        });
        core.handle_in_round("w1", stopped, later(201))
            .await
            .unwrap();
        let record = core.db.trigger("sync").await.unwrap().unwrap();
        if kind == "trigger_returned" {
            assert_eq!(
                record.stopped_why.as_deref(),
                Some(schedr_db::triggers::STOPPED_RETURNED),
                "its return stops the trigger"
            );
        } else {
            assert_eq!(record.failures, 1, "its failure counted");
            assert!(record.not_before.is_some(), "with its backoff");
        }
    }
}

/// agy's review of decision note 64: what a worker's heartbeat handed to the writer before it
/// registered again lands after the registration at worst, and leaves neither an older last
/// heartbeat nor the replaced process's watcher hosts.
#[tokio::test]
async fn a_registration_isnt_undone_by_writes_handed_over_before_it() {
    let mut core = with_dag().await;
    core.settings.registry_flush_interval = Duration::from_millis(500);
    let beat = |hosts: Vec<pb::WatcherHost>| {
        worker_message::Message::Heartbeat(pb::Heartbeat {
            watcher_hosts: hosts,
            ..pb::Heartbeat::default()
        })
    };
    // A first flush: the next one waits its interval.
    core.handle_in_round("w1", beat(Vec::new()), later(10))
        .await
        .unwrap();
    core.registry_flushed().await;
    let old = pb::WatcherHost {
        code: "old".to_owned(),
        wait_steps: 1,
        threads: 1,
        tied_threads: 0,
        memory_bytes: 1,
        hosts_lost: 0,
    };
    core.handle_in_round("w1", beat(vec![old]), later(20))
        .await
        .unwrap();
    core.disconnected("w1", later(21)).await.unwrap();
    core.register(&register("w1", "i2", vec![]), later(21))
        .await
        .unwrap();
    core.registry_flushed().await;
    let stored = core.db.workers().await.unwrap().remove(0);
    assert_eq!(
        stored.last_heartbeat_at,
        later(21),
        "not back to the older heartbeat"
    );
    assert_eq!(stored.watcher_hosts, [], "not the replaced process's hosts");
}

/// [`dag_file`] with `sync` started by depot `orders`'s Parcels (decision 549).
fn parcels_file() -> ParsedFile {
    let mut file = serde_json::to_value(dag_file()).unwrap();
    file["dags"][0]["trigger"] = json!({"kind": "parcels", "depot": "orders"});
    file["dags"][0]["max_active_runs"] = json!(5);
    file["dags"][0]["depots"] = json!([{
        "name": "orders", "declared": {"file": "depots.py", "line": 1},
        "reader": {"senders": ["acme-us/*"]}
    }]);
    serde_json::from_value(file).unwrap()
}

async fn parcel_arrives(core: &MasterCore, id: &str, at: Timestamp) {
    use schedr_db::parcels::{Deadlines, Delivered, Incoming};
    let data = json!({"n": 1});
    let item = Delivered {
        id,
        what: Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
        federation: "acme-us",
        sender: "prod-us",
        own: false,
        key: None,
        in_reply_to: None,
        deadline: at
            .checked_add(jiff::SignedDuration::from_hours(24))
            .unwrap(),
    };
    let limits = Deadlines {
        skew: jiff::SignedDuration::from_hours(1),
        longest_wait: jiff::SignedDuration::from_hours(24 * 7),
    };
    core.db
        .receive_parcels(&[item], at, std::num::NonZeroU64::new(10).unwrap(), limits)
        .await
        .unwrap();
}

/// `parcels/depots/uses`: a DAG triggered by a depot's reader starts a run per Parcel, the
/// Parcel held for its run as the run is created; none twice.
#[tokio::test]
async fn a_dag_started_by_parcels_starts_a_run_per_parcel_held_for_it() {
    let mut core = with_dag_of(&parcels_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    let first = "0193a000-0000-7000-8000-000000000001";
    let second = "0193a000-0000-7000-8000-000000000002";
    parcel_arrives(&core, first, later(2)).await;
    parcel_arrives(&core, second, later(2)).await;
    core.tick(later(3)).await.unwrap();
    core.tick(later(4)).await.unwrap();
    let runs = sync_runs(&core).await;
    assert_eq!(runs.len(), 2, "{runs:?}");
    let schedr_db::database::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!()
    };
    let held: Vec<(String, String)> =
        sqlx::query_as("SELECT c.parcel_id, c.held_by FROM parcel_copies c ORDER BY c.parcel_id")
            .fetch_all(pool)
            .await
            .unwrap();
    let run_ids: std::collections::BTreeSet<String> = core
        .db
        .dag_runs(&sync, None, 50)
        .await
        .unwrap()
        .into_iter()
        .map(|run| run.id)
        .collect();
    assert_eq!(held.len(), 2);
    assert!(
        held.iter().all(|(_, by)| run_ids.contains(by)),
        "{held:?} {run_ids:?}"
    );
    core.tick(later(5)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 2, "none twice");
}

/// agy's review of M5.5d2: a Parcels trigger's run that fails gives its Parcel back unread, and
/// the next pass starts another run for it (a take of its own: `<Parcel>#1`), the trigger going
/// on for the other Parcels.
#[tokio::test]
async fn a_parcel_whose_run_failed_starts_another_run() {
    let mut core = with_dag_of(&parcels_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    let first = "0193a000-0000-7000-8000-000000000001";
    parcel_arrives(&core, first, later(2)).await;
    core.tick(later(3)).await.unwrap();
    let runs = core.db.dag_runs(&sync, None, 50).await.unwrap();
    assert_eq!(runs.len(), 1);
    let db = core.db.clone();
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query("UPDATE runs SET state = 'failed' WHERE id = $1")
        .bind(&runs[0].id)
        .execute(pool)
        .await
        .unwrap();
    let second = "0193a000-0000-7000-8000-000000000002";
    parcel_arrives(&core, second, later(4)).await;
    core.tick(later(5)).await.unwrap();
    core.tick(later(6)).await.unwrap();
    let runs = core.db.dag_runs(&sync, None, 50).await.unwrap();
    assert_eq!(
        runs.len(),
        3,
        "the returned Parcel's second run, and the new one's"
    );
    let keys: std::collections::BTreeSet<String> =
        sqlx::query_scalar("SELECT key FROM events WHERE dag_id = 'sync'")
            .fetch_all(pool)
            .await
            .unwrap()
            .into_iter()
            .collect();
    assert!(
        keys.contains(&format!("acme-us/prod-us/{first}#1")),
        "{keys:?}"
    );
}

/// agy's second review of M5.5d2: a Parcels trigger's `in_reply_to` written upper case (a DAG
/// JSON not from Python) still matches the Parcel, stored canonical, on SQLite.
#[tokio::test]
async fn a_parcels_triggers_in_reply_to_matches_whatever_its_case() {
    use schedr_db::parcels::{Deadlines, Delivered, Incoming};
    let refers = "0193a000-0000-7000-8000-0000000000ff";
    let mut file = serde_json::to_value(parcels_file()).unwrap();
    file["dags"][0]["depots"][0]["reader"]["in_reply_to"] =
        json!({"literal": refers.to_uppercase()});
    let mut core = with_dag_of(&serde_json::from_value(file).unwrap()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    let data = json!({"n": 1});
    let item = Delivered {
        id: "0193a000-0000-7000-8000-000000000001",
        what: Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
        federation: "acme-us",
        sender: "prod-us",
        own: false,
        key: None,
        in_reply_to: Some(refers),
        deadline: later(2)
            .checked_add(jiff::SignedDuration::from_hours(24))
            .unwrap(),
    };
    let limits = Deadlines {
        skew: jiff::SignedDuration::from_hours(1),
        longest_wait: jiff::SignedDuration::from_hours(24 * 7),
    };
    core.db
        .receive_parcels(
            &[item],
            later(2),
            std::num::NonZeroU64::new(10).unwrap(),
            limits,
        )
        .await
        .unwrap();
    core.tick(later(3)).await.unwrap();
    core.tick(later(4)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 1);
}
