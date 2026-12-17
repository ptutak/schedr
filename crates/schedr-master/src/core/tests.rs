use pretty_assertions::assert_eq;
use schedr_model::commands::CommandStatus;
use schedr_model::runner::ParsedFile;
use schedr_model::{AttemptId, DagId, TaskInstanceState, TriggerInstanceId};
use schedr_proto::convert::parsed_file_to_proto;
use serde_json::json;

use super::said::{TriggerReport, WorkerSaid};
use super::*;
use schedr_proto::pb::worker_message;

mod arrivals;
mod cleanup;
mod code;
mod messages;
mod registration;
mod round_parts;
mod triggers;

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

/// Master time for [`a_wall_clock_jump_takes_nothing_back_and_loses_no_one`]: [`NOW`] plus
/// [`STEADY_S`] seconds, whatever wall-clock time the core is handed.
static STEADY_S: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

fn steady_from_now(_wall: Timestamp) -> Timestamp {
    later(STEADY_S.load(std::sync::atomic::Ordering::SeqCst))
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
    core.handle_in_round(&WorkerId::new("w1"), started, ts(NOW))
        .await
        .unwrap();
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
    core.tick(later(61)).await.unwrap();
    let waiting = core
        .db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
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
        .handle_in_round(&WorkerId::new(worker), start, later(129))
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

fn rest_end() -> schedr_db::attempts::CleanupEnd {
    schedr_db::attempts::CleanupEnd {
        result: schedr_model::CleanupResult::Ok,
        tries: 1,
        duration_ms: 1,
        error_kind: None,
        error_summary: None,
    }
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
    core.handle_in_round(&WorkerId::new("w1"), started, ts(NOW))
        .await
        .unwrap();
    assign.attempt_id.clone()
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
            core.handle_in_round(&WorkerId::new("w1"), started, ts(NOW))
                .await
                .unwrap();
            let run_id = assign.run.as_ref().unwrap().run_id.clone();
            Self { core, run_id }
        }
        async fn run(&mut self) {
            let lease =
                SignedDuration::try_from(self.core.settings.dispatch.lease_timeout).unwrap();
            let after = ts(NOW)
                .checked_add(lease)
                .unwrap()
                .checked_add(SignedDuration::from_secs(1))
                .unwrap();
            let _ = self.core.tick(after).await;
        }
        /// The next tick after the lease again: a worker its failure left behind is forgotten.
        async fn recover(&mut self) {
            let lease =
                SignedDuration::try_from(self.core.settings.dispatch.lease_timeout).unwrap();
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
                if let Err(group) = self
                    .core
                    .handle_group(&WorkerId::new("w1"), group, ts(NOW))
                    .await
                {
                    self.failed.push(group);
                }
            }
        }
        /// The failed groups' messages, one by one, as the hub redoes them.
        async fn recover(&mut self) {
            for group in std::mem::take(&mut self.failed) {
                for message in group.into_messages() {
                    let _ = self
                        .core
                        .handle_round(&WorkerId::new("w1"), message, ts(NOW))
                        .await;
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
            let attempt = self
                .core
                .db
                .attempt(&AttemptId::new(&self.attempt_id))
                .await
                .unwrap();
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
            Self {
                core,
                run_id: String::from(run_id),
            }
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

/// `messages`, a trigger's, as a turn hands them over together.
fn reports(messages: impl IntoIterator<Item = worker_message::Message>) -> Vec<TriggerReport> {
    messages
        .into_iter()
        .map(|message| match message.into() {
            WorkerSaid::Trigger(report) => report,
            other => panic!("not a trigger's: {other:?}"),
        })
        .collect()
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
    let record = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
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
        .handle_triggers(&WorkerId::new("w1"), reports(of(&assign)), later(2))
        .await
        .unwrap();
    let mut one_by_one = Vec::new();
    for message in of(&assign_alone) {
        one_by_one.extend(
            alone
                .handle_in_round(&WorkerId::new("w1"), message, later(2))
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
    String::from(run_id)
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

async fn held_for_the_larger_grace(trigger_grace: Option<Duration>) {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    if let Some(grace) = trigger_grace {
        core.settings.dispatch.trigger_cancel_grace = grace;
    }
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let mut back = register("w2", "i2", vec![]);
    back.running_triggers = vec!["from-before".to_owned()];
    core.register(&back, later(3)).await.unwrap();
    let held = core
        .settings
        .dispatch
        .cancel_grace
        .max(core.settings.dispatch.trigger_cancel_grace)
        .saturating_add(core.settings.dispatch.lease_timeout)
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
            core.handle_in_round(&WorkerId::new(worker), beat(), later(at))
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
        core.handle_in_round(&WorkerId::new(worker), beat(), later(past))
            .await
            .unwrap();
    }
    let call = assign_of(&core.tick(later(past)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&call), first);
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

fn handed_event(assign: &pb::AssignTrigger) -> serde_json::Value {
    let task: serde_json::Value = serde_json::from_slice(&assign.task_json).unwrap();
    task["arguments"]["run"]["literal"].clone()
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

/// [`extension_file`] at `1.0`, its cleanup the plugin's, allowed to move.
fn extension_anywhere_file() -> ParsedFile {
    let mut file = serde_json::to_value(extension_file("1.0")).unwrap();
    file["dags"][0]["tasks"][0]["cleanup"] = json!({
        "run": "extension", "retries": 0, "retry_delay_ms": 0, "anywhere": true
    });
    serde_json::from_value(file).unwrap()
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
    core.handle_in_round(&WorkerId::new("w1"), started, ts(NOW))
        .await
        .unwrap();
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
    core.tick(later(61)).await.unwrap();
    core.register(&register("w2", "i2", vec![]), later(62))
        .await
        .unwrap();
    let heartbeat = worker_message::Message::Heartbeat(pb::Heartbeat::default());
    core.handle_in_round(&WorkerId::new("w2"), heartbeat, later(100))
        .await
        .unwrap();
    core.tick(later(125)).await.unwrap();
    let given = core
        .db
        .attempt(&AttemptId::new(&attempt_id))
        .await
        .unwrap()
        .unwrap();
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
    core.handle_in_round(&WorkerId::new("w2"), rejected, later(127))
        .await
        .unwrap();
    core.tick(later(128)).await.unwrap();
    let waiting = core
        .db
        .attempt(&AttemptId::new(&attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((waiting.worker_id.as_str(), waiting.status), ("", None));
    (core, attempt_id)
}

/// `id`'s hold, as a worker names it (decision 535).
fn hold(id: &str) -> schedr_model::hold::HoldId {
    schedr_model::hold::HoldId::parse(id)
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

fn assigned_to(outgoing: &[Outgoing]) -> Option<(WorkerId, pb::AssignTrigger)> {
    outgoing.iter().find_map(|o| match message(o) {
        master_message::Message::AssignTrigger(assign) => {
            Some((o.worker_id.clone(), assign.clone()))
        }
        _ => None,
    })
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
    BTreeMap<WorkerId, BTreeSet<TriggerInstanceId>>,
    BTreeMap<WorkerId, BTreeSet<TriggerInstanceId>>,
) {
    let mut memory = BTreeMap::new();
    for worker in ["w1", "w2"] {
        if let Some(w) = core.dispatcher.worker(worker) {
            memory.insert(WorkerId::new(worker), w.triggers.clone());
        }
    }
    let mut stored: BTreeMap<WorkerId, BTreeSet<TriggerInstanceId>> = memory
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
