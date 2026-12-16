use pretty_assertions::assert_eq;
use schedr_db::dags::{DagChange, NewParse};
use schedr_db::instances::InstanceUpdate;
use schedr_db::runs::NewRun;
use schedr_model::{Dag, DagId, RunKind, RunState, TaskId};
use serde_json::{Value as Json, json};

use super::*;
use crate::core::round::InRound;
use pb::master_message::Message;

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

fn id(text: &str) -> TaskId {
    TaskId::new(text).unwrap()
}

const NOW: &str = "2026-10-21T08:00:00Z";

fn later(seconds: i64) -> Timestamp {
    ts(NOW)
        .checked_add(SignedDuration::from_secs(seconds))
        .unwrap()
}

/// `worker`'s messages name each of `attempts`' assignments as handled, with no start before
/// (B240): the echo that shows them never started.
fn handled_unstarted(dispatcher: &Dispatcher, worker: &str, attempts: &[&str]) {
    let stream = dispatcher.arrivals.new_stream(&WorkerId::new(worker));
    for (number, attempt) in (1..).zip(attempts) {
        dispatcher
            .arrivals
            .assigned(&WorkerId::new(worker), stream, &hold(attempt), number);
    }
    dispatcher.arrivals.read(
        &WorkerId::new(worker),
        stream,
        u64::try_from(attempts.len()).unwrap(),
    );
}

fn task(name: &str, arguments: &Json, retries: u32) -> Json {
    json!({
        "id": name, "kind": "python", "arguments": arguments,
        "settings": {
            "retries": retries, "retry_delay_ms": 0, "timeout_ms": null,
            "queue": "default", "max_output_size": 1_048_576
        },
        "output_type": {"type": "any"}
    })
}

/// `extract` → `load(rows=extract)`.
fn dag(retries: u32) -> Dag {
    let rows = json!({"rows": {"ref": {"kind": "output", "task": "extract"}}});
    serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1,
        "tasks": [task("extract", &json!({}), retries), task("load", &rows, 0)],
        "edges": [{"from": "extract", "to": "load", "kind": "data"}]
    }))
    .unwrap()
}

/// A DAG of `width` independent tasks, `t000` on.
fn dag_with_tasks(width: usize) -> Dag {
    let tasks: Vec<Json> = (0..width)
        .map(|i| task(&format!("t{i:03}"), &json!({}), 0))
        .collect();
    serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1, "tasks": tasks, "edges": []
    }))
    .unwrap()
}

/// A dispatcher over a database with a running run of `dag`, and worker `w1` (2 slots).
async fn with_run(dag: Dag) -> (Dispatcher, Database, RunId) {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "h1",
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w1"),
            parsed_at: ts(NOW),
            files: &[],
        })
        .await
        .unwrap();
    let change = DagChange::Define {
        dag: Box::new(dag),
        parse_id,
        pause: false,
    };
    db.apply_dag_changes(&[change], ts(NOW)).await.unwrap();
    let version_id = db.active_dags().await.unwrap()[0].version_id.clone();
    let dag_id = DagId::new("sync").unwrap();
    let run_id = db
        .insert_run(&NewRun {
            params: &schedr_db::runs::NO_PARAMS,
            event: None,
            dag_id: &dag_id,
            dag_version_id: &version_id,
            kind: RunKind::Scheduled,
            state: RunState::Running,
            planned_for: ts(NOW),
            since: ts("2026-10-20T08:00:00Z"),
            triggered_at: ts(NOW),
            triggered_by: "scheduler",
            parent_run_id: None,
            backfill_id: None,
        })
        .await
        .unwrap()
        .unwrap();
    let mut dispatcher = Dispatcher::tested(db.clone()).with_cleanup_move_wait(Duration::ZERO);
    dispatcher
        .register(&WorkerId::new("w1"), "i1", &[], 2, ts(NOW))
        .await
        .unwrap();
    // It offers the extension of the tests' extension tasks (decision 527).
    dispatcher.set_extensions(&WorkerId::new("w1"), spark_offer());
    (dispatcher, db, run_id)
}

fn assignment(outgoing: &Outgoing) -> &pb::AssignTask {
    match &outgoing.message.message {
        Some(Message::AssignTask(assign)) => assign,
        other => panic!("expected AssignTask, got {other:?}"),
    }
}

fn cancelled_attempt(outgoing: &Outgoing) -> &str {
    match &outgoing.message.message {
        Some(Message::CancelAttempt(cancel)) => &cancel.attempt_id,
        other => panic!("expected CancelAttempt, got {other:?}"),
    }
}

fn started(attempt_id: &str) -> pb::Started {
    pb::Started {
        attempt_id: attempt_id.to_owned(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    }
}

fn finished(attempt_id: &str, status: pb::AttemptStatus, output: &Json) -> pb::Finished {
    pb::Finished {
        attempt_id: attempt_id.to_owned(),
        status: status.into(),
        output_json: serde_json::to_vec(output).unwrap(),
        outcome: "SUCCESS".to_owned(),
        code_hash: "sha256:abc".to_owned(),
        ..pb::Finished::default()
    }
}

fn rejected(attempt_id: &str, reason: pb::RejectReason, detail: &str) -> pb::Rejected {
    pb::Rejected {
        attempt_id: attempt_id.to_owned(),
        reason: reason.into(),
        detail: detail.to_owned(),
        service_readies: 0,
    }
}

async fn state_of(db: &Database, run_id: &str, task: &str) -> (TaskInstanceState, u32) {
    let run = db.run_tasks(&RunId::new(run_id)).await.unwrap().unwrap();
    let instance = run
        .instances
        .iter()
        .find(|i| i.task_id == id(task))
        .unwrap();
    (instance.state, instance.try_number)
}

/// `extract` → `load(rows=extract)` and `report(rows=extract)`, for one batch of two.
fn dag_two_downstream() -> Dag {
    let rows = json!({"rows": {"ref": {"kind": "output", "task": "extract"}}});
    serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1,
        "tasks": [task("extract", &json!({}), 0), task("load", &rows, 0), task("report", &rows, 0)],
        "edges": [
            {"from": "extract", "to": "load", "kind": "data"},
            {"from": "extract", "to": "report", "kind": "data"}
        ]
    }))
    .unwrap()
}

/// The wall clock read where a start is placed: 35 s after `NOW`, later than the `now` handed.
fn wall_later() -> Timestamp {
    ts(NOW)
        .checked_add(jiff::SignedDuration::from_secs(35))
        .unwrap()
}

/// Master time read at that instant, as production's ignores what it is handed: 1000 s ahead.
fn master_later(_now: Timestamp) -> Timestamp {
    wall_later()
        .checked_add(jiff::SignedDuration::from_secs(1000))
        .unwrap()
}

/// `extract` and `audit`, independent: both ready at once.
fn two_independent() -> Dag {
    serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1,
        "tasks": [task("extract", &json!({}), 0), task("audit", &json!({}), 0)],
        "edges": []
    }))
    .unwrap()
}

/// [`dag`], `extract` with a cleanup.
fn dag_with_cleanup(retries: u32) -> Dag {
    let mut dag = serde_json::to_value(dag(retries)).unwrap();
    dag["tasks"][0]["cleanup"] = json!({"run": "python", "retries": 0, "retry_delay_ms": 0});
    serde_json::from_value(dag).unwrap()
}

async fn extract_instance(db: &Database, run_id: &str) -> schedr_db::instances::StoredInstance {
    let run = db.run_tasks(&RunId::new(run_id)).await.unwrap().unwrap();
    run.instances
        .into_iter()
        .find(|i| i.task_id == id("extract"))
        .unwrap()
}

/// [`dag`], `extract` with a `cleanup_anywhere` cleanup of `retries`.
fn dag_with_anywhere(retries: u32, cleanup_retries: u32) -> Dag {
    let mut dag = serde_json::to_value(dag(retries)).unwrap();
    dag["tasks"][0]["cleanup"] = json!({
        "run": "python", "retries": cleanup_retries, "retry_delay_ms": 0, "anywhere": true
    });
    serde_json::from_value(dag).unwrap()
}

/// A run's first attempt started on `w1`.
async fn started_attempt(dispatcher: &mut Dispatcher) -> String {
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started(&WorkerId::new("w1"), &started(&attempt), ts(NOW))
        .await
        .unwrap();
    attempt
}

fn handles_of(attempt: &str, first: u32, json: &[Json]) -> pb::HandlesAdded {
    pb::HandlesAdded {
        attempt_id: attempt.to_owned(),
        first,
        handle_json: json
            .iter()
            .map(|v| serde_json::to_vec(v).unwrap())
            .collect(),
    }
}

fn job(id: &str) -> Json {
    json!({"handle_type": "Job", "value": {"id": id}})
}

/// `finished` as from the attempt's hold `holder`, under that hold's ID (decision 535): w2,
/// given a moved cleanup, holds it as hold 1.
fn held(mut finished: pb::Finished, holder: u32) -> pb::Finished {
    finished.attempt_id = schedr_model::hold::HoldId::new(&finished.attempt_id, holder).to_string();
    finished
}

fn cleaned(attempt: &str) -> pb::Finished {
    pb::Finished {
        attempt_id: attempt.to_owned(),
        status: pb::AttemptStatus::Lost.into(),
        cleanup: Some(pb::CleanupResult {
            status: pb::CleanupStatus::Ok.into(),
            tries: 1,
            ..pb::CleanupResult::default()
        }),
        ..pb::Finished::default()
    }
}

/// A started attempt whose worker `w1` was lost, its cleanup given to `w2`.
async fn moved_to_w2(dispatcher: &mut Dispatcher) -> String {
    let attempt = started_attempt(dispatcher).await;
    dispatcher
        .worker_lost(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            KeptResults::Used,
            ts(NOW),
        )
        .await
        .unwrap();
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out.len(), 1);
    attempt
}

async fn reason_of(db: &Database, run_id: &str, task: &str) -> Option<String> {
    db.run_instances(&RunId::new(run_id))
        .await
        .unwrap()
        .into_iter()
        .find(|i| i.task_id == id(task))
        .and_then(|i| i.queued_reason)
}

/// `spark` at 1.0, as [`extension_dag`]'s task asks.
fn spark_offer() -> BTreeSet<crate::workers::ExtensionRef> {
    BTreeSet::from([crate::workers::ExtensionRef {
        name: "spark".to_owned(),
        version: "1.0".to_owned(),
    }])
}

/// `extract` an extension task of `spark`, then `load`.
fn extension_dag() -> Dag {
    let mut value = serde_json::to_value(dag(0)).unwrap();
    let extract = &mut value["tasks"][0];
    extract["kind"] = json!("extension");
    extract["name"] = json!("spark");
    extract["version"] = json!("1.0");
    extract["payload"] = json!({});
    extract.as_object_mut().unwrap().remove("arguments");
    serde_json::from_value(value).unwrap()
}

/// Steps until `worker` is given `extract`, and has it refused with `refusal`: from 0 s, 35 s
/// apart; the state each refusal leaves it in, in order.
async fn refused_by(
    dispatcher: &mut Dispatcher,
    db: &Database,
    run_id: &str,
    refusals: &[(&str, pb::RejectReason, &str)],
) -> Vec<TaskInstanceState> {
    let mut states = Vec::new();
    for (at, (worker, reason, detail)) in (0..).step_by(35).zip(refusals) {
        let out = dispatcher
            .step(&InRound::for_tests(), later(at))
            .await
            .unwrap();
        let attempt = out.iter().find(|o| o.worker_id == *worker).map_or_else(
            || panic!("nothing for {worker} at {at} s: {out:?}"),
            |o| assignment(o).attempt_id.clone(),
        );
        dispatcher
            .rejected(
                &InRound::for_tests(),
                &WorkerId::new(*worker),
                &rejected(&attempt, *reason, detail),
                later(at),
            )
            .await
            .unwrap();
        states.push(state_of(db, run_id, "extract").await.0);
    }
    states
}

/// `extract` made `unschedulable` by w1 and w2 refusing it for `spark`'s service, w1 twice
/// (agy's review of M5.2i13: the regressions below start from it).
async fn unschedulable_for_spark() -> (Dispatcher, Database, RunId) {
    let (dispatcher, db, run_id) = with_run(extension_dag()).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_extensions(&WorkerId::new("w2"), spark_offer());
    let off = pb::RejectReason::ExtensionNotReady;
    let why = "extension `spark`: its service is restarting";
    let states = refused_by(
        &mut dispatcher,
        &db,
        run_id.as_str(),
        &[("w1", off, why), ("w2", off, why), ("w1", off, why)],
    )
    .await;
    assert_eq!(states.last(), Some(&TaskInstanceState::Unschedulable));
    (dispatcher, db, run_id)
}

/// Master time that doesn't move, whatever the wall clock says.
fn master_still(_now: Timestamp) -> Timestamp {
    ts(NOW)
}

/// Stores a newer version of DAG `sync` (from parse `h9`) defined as `dag`.
async fn redefine(db: &Database, dag: Dag) {
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "h9",
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w1"),
            parsed_at: ts(NOW),
            files: &[],
        })
        .await
        .unwrap();
    let change = DagChange::Define {
        dag: Box::new(dag),
        parse_id,
        pause: false,
    };
    db.apply_dag_changes(&[change], ts(NOW)).await.unwrap();
}

/// Runs `extract`, which fails with `kind` and `summary`, after `change`; returns the stored
/// error summary.
async fn gone_after(
    change: impl AsyncFnOnce(&Database),
    kind: &str,
    summary: Option<&str>,
) -> Option<ErrorSummary> {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    change(&db).await;
    let failed = pb::Finished {
        error_kind: kind.to_owned(),
        error_summary_json: summary.map(|s| s.as_bytes().to_vec()).unwrap_or_default(),
        ..finished(&attempt, pb::AttemptStatus::Failed, &json!(null))
    };
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &failed,
            ts(NOW),
        )
        .await
        .unwrap();
    db.task_attempts(&run_id, &id("extract")).await.unwrap()[0]
        .error_summary
        .as_deref()
        .map(|s| serde_json::from_str(s).unwrap())
}

mod assign;
mod chained;
mod commands;
mod loss;
mod parcels;
mod results;
mod triggers;

/// The fault-injection harness's scenarios (decision 98): each master operation that writes,
/// run with each of its writes failing, must leave nothing half-done.
mod faults {
    use super::*;
    use crate::faults::{Scenario, fail_each_write};

    /// A run whose `extract` is assigned to `w1` and running.
    struct Running {
        dispatcher: Dispatcher,
        db: Database,
        run_id: String,
        attempt: String,
    }

    impl Running {
        async fn new(start: bool) -> Self {
            let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
            let out = dispatcher
                .step(&InRound::for_tests(), ts(NOW))
                .await
                .unwrap();
            let attempt = assignment(&out[0]).attempt_id.clone();
            if start {
                dispatcher
                    .started(&WorkerId::new("w1"), &started(&attempt), ts(NOW))
                    .await
                    .unwrap();
            }
            Self {
                dispatcher,
                db,
                run_id: String::from(run_id),
                attempt,
            }
        }
    }

    /// An assignment never started, expired by the round (`step_into` calls `expire` with no
    /// transaction around it, as the master does).
    struct Expiry(Running);

    impl Scenario for Expiry {
        async fn setup() -> Self {
            Self(Running::new(false).await)
        }
        async fn run(&mut self) {
            handled_unstarted(&self.0.dispatcher, "w1", &[&self.0.attempt]);
            let _ = self
                .0
                .dispatcher
                .expire(&InRound::for_tests(), ts(NOW))
                .await;
        }
        fn db(&self) -> &Database {
            &self.0.db
        }
        fn run_id(&self) -> &str {
            &self.0.run_id
        }
        fn dispatcher(&self) -> &Dispatcher {
            &self.0.dispatcher
        }
    }

    /// A worker's `Finished`, as the master handles each message: a snapshot of its memory,
    /// one transaction, the snapshot put back if the transaction fails (`Core::handle`).
    struct Finishing(Running);

    impl Scenario for Finishing {
        async fn setup() -> Self {
            Self(Running::new(true).await)
        }
        async fn run(&mut self) {
            let done = finished(&self.0.attempt, pb::AttemptStatus::Success, &json!([1]));
            let (db, memory) = (self.0.db.clone(), self.0.dispatcher.memory());
            let handled = Box::pin(db.atomically(self.0.dispatcher.finished(
                &InRound::for_tests(),
                &WorkerId::new("w1"),
                &done,
                ts(NOW),
            )))
            .await;
            if handled.is_err() {
                self.0.dispatcher.restore(memory);
            }
        }
        fn db(&self) -> &Database {
            &self.0.db
        }
        fn run_id(&self) -> &str {
            &self.0.run_id
        }
        fn dispatcher(&self) -> &Dispatcher {
            &self.0.dispatcher
        }
    }

    /// A worker lost with a started attempt, `worker_lost` alone (the core wraps it in its own
    /// transaction since B42; this checks the dispatcher's part on its own).
    struct Lost(Running);

    impl Scenario for Lost {
        async fn setup() -> Self {
            Self(Running::new(true).await)
        }
        async fn run(&mut self) {
            let _ = self
                .0
                .dispatcher
                .worker_lost(
                    &InRound::for_tests(),
                    &WorkerId::new("w1"),
                    KeptResults::Used,
                    ts(NOW),
                )
                .await;
        }
        fn db(&self) -> &Database {
            &self.0.db
        }
        fn run_id(&self) -> &str {
            &self.0.run_id
        }
        fn dispatcher(&self) -> &Dispatcher {
            &self.0.dispatcher
        }
    }

    /// A worker's agent restarted without its started attempt in the journal (registration:
    /// no transaction around).
    struct Restarted(Running);

    impl Scenario for Restarted {
        async fn setup() -> Self {
            Self(Running::new(true).await)
        }
        async fn run(&mut self) {
            let reported = BTreeSet::new();
            let _ = self
                .0
                .dispatcher
                .incarnation_replaced(&WorkerId::new("w1"), &reported, ts(NOW))
                .await;
        }
        fn db(&self) -> &Database {
            &self.0.db
        }
        fn run_id(&self) -> &str {
            &self.0.run_id
        }
        fn dispatcher(&self) -> &Dispatcher {
            &self.0.dispatcher
        }
    }

    /// Grok's review's shape: `fetch` mapped over three elements (no retries), on two workers;
    /// the worker holding two instances is lost, so its first fails the step and queues a
    /// cancel for the other worker's instance before the second one's writes.
    struct LostMapped {
        dispatcher: Dispatcher,
        db: Database,
        run_id: String,
        lost: String,
    }

    impl Scenario for LostMapped {
        async fn setup() -> Self {
            let mut fetch = task("fetch", &json!({}), 0);
            fetch["expand"] = json!({"product": [{"name": "n", "value": {"literal": [1, 2, 3]}}]});
            let mapped: Dag = serde_json::from_value(json!({
                "produced_by": "1.0", "id": "sync",
                "location": {"root": "etl", "path": "team/sync.py"},
                "trigger": {"kind": "none"}, "initial_since": null, "max_active_runs": 1,
                "tasks": [fetch], "edges": []
            }))
            .unwrap();
            let (mut dispatcher, db, run_id) = with_run(mapped).await;
            dispatcher
                .register(&WorkerId::new("w2"), "i2", &[], 1, ts(NOW))
                .await
                .unwrap();
            let out = dispatcher
                .step(&InRound::for_tests(), ts(NOW))
                .await
                .unwrap();
            let mut by_worker: BTreeMap<String, usize> = BTreeMap::new();
            for o in &out {
                let attempt = &assignment(o).attempt_id;
                dispatcher
                    .started(&o.worker_id, &started(attempt), ts(NOW))
                    .await
                    .unwrap();
                *by_worker
                    .entry(String::from(o.worker_id.clone()))
                    .or_default() += 1;
            }
            pretty_assertions::assert_eq!(out.len(), 3, "three attempts, on two workers");
            let lost = by_worker
                .into_iter()
                .find(|(_, n)| *n >= 2)
                .map(|(w, _)| w)
                .expect("one worker holds two attempts");
            Self {
                dispatcher,
                db,
                run_id: String::from(run_id),
                lost,
            }
        }
        async fn run(&mut self) {
            let lost = self.lost.clone();
            let _ = self
                .dispatcher
                .worker_lost(
                    &InRound::for_tests(),
                    &WorkerId::new(&lost),
                    KeptResults::Used,
                    ts(NOW),
                )
                .await;
        }
        fn db(&self) -> &Database {
            &self.db
        }
        fn run_id(&self) -> &str {
            &self.run_id
        }
        fn dispatcher(&self) -> &Dispatcher {
            &self.dispatcher
        }
    }

    /// A new run prepared by the round (its tasks' rows created and settled; a DAG of empty
    /// tasks finished at once), then the next round, healthy: the run must have moved on.
    struct Preparing {
        dispatcher: Dispatcher,
        db: Database,
        run_id: String,
    }

    impl Scenario for Preparing {
        async fn setup() -> Self {
            let (dispatcher, db, run_id) = with_run(dag(0)).await;
            Self {
                dispatcher,
                db,
                run_id: String::from(run_id),
            }
        }
        async fn run(&mut self) {
            let _ = self.dispatcher.step(&InRound::for_tests(), ts(NOW)).await;
        }
        async fn recover(&mut self) {
            let _ = self.dispatcher.step(&InRound::for_tests(), later(1)).await;
        }
        /// `extract`, the DAG's first task, is no longer waiting: preparing went through.
        async fn extra(&self) -> Vec<String> {
            let run = self
                .db
                .run_tasks(&RunId::new(&self.run_id))
                .await
                .unwrap()
                .unwrap();
            run.instances
                .iter()
                .filter(|i| i.task_id == id("extract") && i.state == TaskInstanceState::Scheduled)
                .map(|_| "`extract` still scheduled after the next round".to_owned())
                .chain(
                    run.instances
                        .is_empty()
                        .then(|| "no task rows after the next round".to_owned()),
                )
                .collect()
        }
        fn db(&self) -> &Database {
            &self.db
        }
        fn run_id(&self) -> &str {
            &self.run_id
        }
        fn dispatcher(&self) -> &Dispatcher {
            &self.dispatcher
        }
    }

    /// A run of one empty task, finished as it is prepared (Codex's F3 case B: the task
    /// stored done, the run's result not).
    struct PreparingEmpty(Preparing);

    impl Scenario for PreparingEmpty {
        async fn setup() -> Self {
            let mut empty = task("empty", &json!({}), 0);
            empty["kind"] = json!("empty");
            empty.as_object_mut().unwrap().remove("arguments");
            let only: Dag = serde_json::from_value(json!({
                "produced_by": "1.0", "id": "sync",
                "location": {"root": "etl", "path": "team/sync.py"},
                "trigger": {"kind": "none"}, "initial_since": null, "max_active_runs": 1,
                "tasks": [empty], "edges": []
            }))
            .unwrap();
            let (dispatcher, db, run_id) = with_run(only).await;
            Self(Preparing {
                dispatcher,
                db,
                run_id: String::from(run_id),
            })
        }
        async fn run(&mut self) {
            self.0.run().await;
        }
        async fn recover(&mut self) {
            self.0.recover().await;
        }
        /// The run ended `success`, its task's row stored.
        async fn extra(&self) -> Vec<String> {
            let run = self
                .0
                .db
                .run_tasks(&RunId::new(&self.0.run_id))
                .await
                .unwrap()
                .unwrap();
            let mut found = Vec::new();
            if run.state != RunState::Success {
                found.push(format!("the run is {:?} after the next round", run.state));
            }
            if run.instances.is_empty() {
                found.push("no task rows after the next round".to_owned());
            }
            found
        }
        fn db(&self) -> &Database {
            &self.0.db
        }
        fn run_id(&self) -> &str {
            &self.0.run_id
        }
        fn dispatcher(&self) -> &Dispatcher {
            &self.0.dispatcher
        }
    }

    #[tokio::test]
    async fn a_run_of_empty_tasks_ends_whichever_write_fails() {
        let (writes, found) = Box::pin(fail_each_write::<PreparingEmpty>()).await;
        assert!(found.is_empty(), "{writes} writes:\n{}", found.join("\n"));
    }

    #[tokio::test]
    async fn a_prepared_run_moves_on_whichever_write_fails() {
        let (writes, found) = Box::pin(fail_each_write::<Preparing>()).await;
        assert!(found.is_empty(), "{writes} writes:\n{}", found.join("\n"));
    }

    #[tokio::test]
    async fn a_lost_worker_failing_a_mapped_step_queues_no_cancel_it_rolled_back() {
        let (writes, found) = Box::pin(fail_each_write::<LostMapped>()).await;
        assert!(found.is_empty(), "{writes} writes:\n{}", found.join("\n"));
    }

    #[tokio::test]
    async fn a_lost_worker_leaves_nothing_half_done_whichever_write_fails() {
        let (writes, found) = Box::pin(fail_each_write::<Lost>()).await;
        assert!(found.is_empty(), "{writes} writes:\n{}", found.join("\n"));
    }

    #[tokio::test]
    async fn a_restarted_worker_leaves_nothing_half_done_whichever_write_fails() {
        let (writes, found) = Box::pin(fail_each_write::<Restarted>()).await;
        assert!(found.is_empty(), "{writes} writes:\n{}", found.join("\n"));
    }

    #[tokio::test]
    async fn an_expired_assignment_leaves_nothing_half_done_whichever_write_fails() {
        let (writes, found) = Box::pin(fail_each_write::<Expiry>()).await;
        assert!(found.is_empty(), "{writes} writes:\n{}", found.join("\n"));
    }

    #[tokio::test]
    async fn a_finished_attempt_leaves_nothing_half_done_whichever_write_fails() {
        let (writes, found) = Box::pin(fail_each_write::<Finishing>()).await;
        assert!(found.is_empty(), "{writes} writes:\n{}", found.join("\n"));
    }
}

/// `fetch`, mapped over 4 elements, its settings with `settings` and the DAG with `top`
/// merged in.
fn limited(settings: &Json, top: &Json) -> Dag {
    let mut fetch = task("fetch", &json!({}), 0);
    fetch["expand"] = json!({"product": [{"name": "n", "value": {"literal": [1, 2, 3, 4]}}]});
    for (key, value) in settings.as_object().unwrap() {
        fetch["settings"][key] = value.clone();
    }
    let mut dag = json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 2, "tasks": [fetch], "edges": []
    });
    for (key, value) in top.as_object().unwrap() {
        dag[key] = value.clone();
    }
    serde_json::from_value(dag).unwrap()
}

/// Another running run of the DAG's current version, planned a day after the first.
async fn another_run(db: &Database) -> RunId {
    let version_id = db.active_dags().await.unwrap()[0].version_id.clone();
    db.insert_run(&NewRun {
        params: &schedr_db::runs::NO_PARAMS,
        event: None,
        dag_id: &DagId::new("sync").unwrap(),
        dag_version_id: &version_id,
        kind: RunKind::Scheduled,
        state: RunState::Running,
        planned_for: later(86_400),
        since: ts(NOW),
        triggered_at: ts(NOW),
        triggered_by: "scheduler",
        parent_run_id: None,
        backfill_id: None,
    })
    .await
    .unwrap()
    .unwrap()
}

/// The waiting reasons of `task`'s instances in `run_id`, in order.
async fn reasons_of(db: &Database, run_id: &str, task: &str) -> Vec<Option<String>> {
    db.run_instances(&RunId::new(run_id))
        .await
        .unwrap()
        .into_iter()
        .filter(|i| i.task_id == id(task) && i.map_index >= 0)
        .map(|i| i.queued_reason)
        .collect()
}

/// Ends `attempt_id` on `w1` with success.
async fn succeed(dispatcher: &mut Dispatcher, attempt_id: &str) {
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &finished(attempt_id, pb::AttemptStatus::Success, &json!(null)),
            ts(NOW),
        )
        .await
        .unwrap();
}

fn assigned(out: &[Outgoing]) -> Vec<String> {
    out.iter()
        .map(|o| assignment(o).attempt_id.clone())
        .collect()
}

/// `tmp`, a resource without setup code (finished by the master), its cleanup
/// `tmp.cleanup`, and `hold` (a user when `hold_uses`, else only after `tmp`); `top` on the DAG.
fn tmp_resource(hold_uses: bool, top: &Json) -> Dag {
    let mut empty = task("tmp", &json!({}), 0);
    empty["kind"] = json!("empty");
    let users = if hold_uses {
        json!(["hold"])
    } else {
        json!([])
    };
    let hold_kind = if hold_uses { "requirement" } else { "order" };
    let mut dag = json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null, "max_active_runs": 2,
        "tasks": [empty, task("tmp.cleanup", &json!({}), 1), task("hold", &json!({}), 0)],
        "edges": [
            {"from": "tmp", "to": "tmp.cleanup", "kind": "requirement"},
            {"from": "tmp", "to": "hold", "kind": hold_kind},
        ],
        "resources": [{"setup": "tmp", "cleanup": "tmp.cleanup", "users": users}],
    });
    for (key, value) in top.as_object().unwrap() {
        dag[key] = value.clone();
    }
    serde_json::from_value(dag).unwrap()
}

fn assigned_tasks(out: &[Outgoing]) -> Vec<String> {
    out.iter().map(|o| assignment(o).task_id.clone()).collect()
}

/// `tmp_resource(true, ...)` with an empty cleanup and `hold` timing out after a minute,
/// left `unschedulable`.
async fn timing_out() -> (Dispatcher, Database, RunId) {
    let mut dag = tmp_resource(true, &json!({}));
    dag.resources[0].unschedulable_timeout_ms = Some(60_000);
    dag.tasks[1].kind = schedr_model::TaskKind::Empty;
    let (mut dispatcher, db, run_id) = with_run(dag).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let no_venv = rejected(
        &attempt,
        pb::RejectReason::InterpreterUndefined,
        "no etl-venv",
    );
    dispatcher
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &no_venv,
            ts(NOW),
        )
        .await
        .unwrap();
    (dispatcher, db, run_id)
}

/// A DAG of one wait step.
fn sensor_dag() -> Dag {
    let mut wait = task("wait", &json!({}), 0);
    wait["kind"] = json!("sensor");
    wait["mode"] = json!("loop");
    serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1,
        "tasks": [wait],
        "edges": []
    }))
    .unwrap()
}

async fn switched_off_on_h1(db: &Database) {
    assert!(
        db.strike_wait_step(
            (&DagId::new("sync").unwrap(), &TaskId::new("wait").unwrap()),
            1,
            "h1",
            ts(NOW)
        )
        .await
        .unwrap()
    );
}

fn accepted(hashes: &[&str]) -> BTreeSet<String> {
    hashes.iter().map(ToString::to_string).collect()
}

fn max_wait_sent(outgoing: &Outgoing) -> Option<u64> {
    let task: schedr_model::Task = serde_json::from_slice(&assignment(outgoing).task_json).unwrap();
    match task.kind {
        schedr_model::TaskKind::Sensor { max_wait_ms, .. } => max_wait_ms,
        _ => None,
    }
}

/// DAG `sync`: `wait` (a `wait_for` with `run_of`), then `after` on its value and, if
/// `routed`, `notify` on `Failed`.
fn waiting_dag(run_of: &Json, routed: bool) -> Dag {
    let mut wait = task("wait", &json!({}), 0);
    wait["kind"] = json!("wait_for");
    wait.as_object_mut().unwrap().remove("arguments");
    wait["run_of"] = run_of.clone();
    wait["max_wait_ms"] = json!(60_000);
    let mut tasks = vec![wait, task("after", &json!({}), 0)];
    let mut edges =
        vec![json!({"from": "wait", "to": "after", "kind": "order", "on": ["SUCCESS"]})];
    if routed {
        tasks.push(task("notify", &json!({}), 0));
        edges.push(json!({"from": "wait", "to": "notify", "kind": "order", "on": ["Failed"]}));
    }
    serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1, "tasks": tasks, "edges": edges
    }))
    .unwrap()
}

/// `sync` with `wait`, a `wait_for(EventNamed("paid", key=...))` (decision 354), then `after`.
fn event_waiting_dag(key: Option<&Json>) -> Dag {
    let mut dag = serde_json::to_value(waiting_dag(&json!({"dag": "orders"}), false)).unwrap();
    let wait = &mut dag["tasks"][0];
    wait.as_object_mut().unwrap().remove("run_of");
    wait["kind"] = json!("wait_for_event");
    wait["event"] = json!({"name": "paid"});
    if let Some(key) = key {
        wait["event"]["key"] = key.clone();
    }
    serde_json::from_value(dag).unwrap()
}

async fn post_paid(db: &Database, key: &str, posted_at: Timestamp) {
    let event = schedr_db::named_events::NewNamedEvent {
        name: "paid",
        key,
        data: &json!({"amount": 40, "$date": "kept as written"}),
        at: ts("2026-10-21T08:00:00Z"),
    };
    db.post_named_event(&event, "anna", None, posted_at)
        .await
        .unwrap();
}

/// A run of DAG `orders` (one task, `load`) planned for `planned_for`, ended `state` at `ended`.
async fn orders_run(
    db: &Database,
    planned_for: Timestamp,
    state: RunState,
    ended: Timestamp,
) -> String {
    let parse_id = db
        .insert_parse(&NewParse {
            root: "shop",
            content_hash: "h2",
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w1"),
            parsed_at: ts(NOW),
            files: &[],
        })
        .await
        .unwrap();
    let orders: Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "orders", "location": {"root": "shop", "path": "orders.py"},
        "trigger": {"kind": "none"}, "initial_since": null, "max_active_runs": 5,
        "tasks": [task("load", &json!({}), 0)], "edges": []
    }))
    .unwrap();
    let change = DagChange::Define {
        dag: Box::new(orders),
        parse_id,
        pause: false,
    };
    db.apply_dag_changes(&[change], ts(NOW)).await.unwrap();
    let orders = DagId::new("orders").unwrap();
    let version = db
        .stored_dag(&orders)
        .await
        .unwrap()
        .unwrap()
        .current
        .unwrap()
        .version_id;
    let run_id = db
        .insert_run(&NewRun {
            params: &schedr_db::runs::NO_PARAMS,
            event: None,
            dag_id: &orders,
            dag_version_id: &version,
            kind: RunKind::Manual,
            state: RunState::Running,
            planned_for,
            since: planned_for,
            triggered_at: ts(NOW),
            triggered_by: "anna",
            parent_run_id: None,
            backfill_id: None,
        })
        .await
        .unwrap()
        .unwrap();
    db.finish_run(&run_id, state, ended).await.unwrap();
    String::from(run_id)
}

async fn output_of(db: &Database, run_id: &str, task: &str) -> Json {
    let wanted = id(task);
    db.outputs_of(&RunId::new(run_id), &[&wanted])
        .await
        .unwrap()
        .remove(&wanted)
        .unwrap_or(Json::Null)
}

#[rstest::rstest]
#[case::none_yet(&[], None)]
#[case::running(&[("r1", "running")], None)]
#[case::queued(&[("r1", "queued")], None)]
#[case::a_success(&[("r2", "success")], Some("ran r2"))]
#[case::skipped(&[("r1", "skipped")], Some("failed skipped r1"))]
#[case::missing_waits(&[("r1", "missing")], None)]
fn what_a_wait_for_decides(#[case] found: &[(&str, &str)], #[case] decided: Option<&str>) {
    let found: Vec<OtherRun> = found
        .iter()
        .map(|(run_id, state)| OtherRun {
            run_id: RunId::new((*run_id).to_owned()),
            state: (*state).to_owned(),
            ended_at: None,
        })
        .collect();
    let shown = decide(found.first()).map(|ended| match ended {
        WaitEnd::Ran { run_id } => format!("ran {run_id}"),
        WaitEnd::Failed { state, run_id } => format!("failed {state} {run_id}"),
        WaitEnd::TimedOut => "timed out".to_owned(),
        WaitEnd::Event { .. } | WaitEnd::Refused { .. } => unreachable!("not a run's"),
    });
    assert_eq!(shown.as_deref(), decided);
}

/// DAG `sync`: `wait`, an `@sensor(wait_for=...)` of `run_of` given the run as `run`.
fn run_sensor_dag(run_of: &Json) -> Dag {
    let mut dag = serde_json::to_value(sensor_dag()).unwrap();
    dag["tasks"][0]["wait_for"] = json!({"run_of": run_of, "param": "run"});
    dag["tasks"][0]["max_wait_ms"] = json!(60_000);
    serde_json::from_value(dag).unwrap()
}

/// The `run` argument an assignment gives its sensor's function.
fn handed_run(outgoing: &Outgoing) -> Json {
    let task: Json = serde_json::from_slice(&assignment(outgoing).task_json).unwrap();
    task["arguments"]["run"]["literal"].clone()
}

/// `orders`'s run planned for `NOW`, ended at `ended`, its `load` stored as `elements` (mapped:
/// each an element's output) or `output`.
async fn orders_with_load(
    db: &Database,
    ended: Timestamp,
    output: Option<&Json>,
    elements: &[Json],
) -> String {
    let run = orders_run(db, ts(NOW), RunState::Success, ended).await;
    let mut instances = vec![(id("load"), -1, TaskInstanceState::Success)];
    instances.extend((0..elements.len()).map(|n| {
        (
            id("load"),
            i32::try_from(n).unwrap(),
            TaskInstanceState::Success,
        )
    }));
    db.create_instances(&RunId::new(&run), &instances, ts(NOW))
        .await
        .unwrap();
    let stored = db.run_tasks(&RunId::new(&run)).await.unwrap().unwrap();
    for instance in &stored.instances {
        let value = match instance.map_index {
            -1 => output.cloned(),
            n => Some(elements[usize::try_from(n).unwrap()].clone()),
        };
        if let Some(value) = value {
            db.store_output(&instance.id, "SUCCESS", &value)
                .await
                .unwrap();
        }
    }
    run
}

/// DAG `sync`: `wait`, an `@sensor(wait_for=EventNamed("paid", key="o-1"))` given the event as
/// `run` (decision 354).
fn event_sensor_dag() -> Dag {
    let mut dag = serde_json::to_value(sensor_dag()).unwrap();
    dag["tasks"][0]["wait_for"] = json!({
        "event": {"name": "paid", "key": {"literal": "o-1"}}, "param": "run"
    });
    dag["tasks"][0]["max_wait_ms"] = json!(60_000);
    serde_json::from_value(dag).unwrap()
}

fn not_yet_of(attempt: &str) -> pb::Finished {
    pb::Finished {
        outcome: "NotYet".to_owned(),
        ..finished(attempt, pb::AttemptStatus::Success, &json!(null))
    }
}

/// Twenty independent tasks, each with a downstream reading its output, all started on `w1`
/// (20 slots): the dispatcher, the database, the run and the attempts.
async fn twenty_started() -> (Dispatcher, Database, RunId, Vec<String>) {
    let (mut dispatcher, db, run_id, attempts) = twenty_assigned().await;
    for attempt in &attempts {
        dispatcher
            .started(&WorkerId::new("w1"), &started(attempt), ts(NOW))
            .await
            .unwrap();
    }
    (dispatcher, db, run_id, attempts)
}

/// [`twenty_started`] before any `Started`.
async fn twenty_assigned() -> (Dispatcher, Database, RunId, Vec<String>) {
    let rows = |n: usize| json!({"rows": {"ref": {"kind": "output", "task": format!("e{n}")}}});
    let mut tasks = Vec::new();
    let mut edges = Vec::new();
    for n in 0..20 {
        tasks.push(task(&format!("e{n}"), &json!({}), 0));
        tasks.push(task(&format!("l{n}"), &rows(n), 0));
        edges.push(json!({"from": format!("e{n}"), "to": format!("l{n}"), "kind": "data"}));
    }
    let dag: Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null, "max_active_runs": 1,
        "tasks": tasks, "edges": edges
    }))
    .unwrap();
    let (mut dispatcher, db, run_id) = with_run(dag).await;
    dispatcher
        .register(&WorkerId::new("w1"), "i1", &[], 20, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempts: Vec<String> = out
        .iter()
        .map(|o| assignment(o).attempt_id.clone())
        .collect();
    assert_eq!(attempts.len(), 20);
    (dispatcher, db, run_id, attempts)
}

/// `id`'s hold, as a worker names it (decision 535).
fn hold(id: &str) -> schedr_model::hold::HoldId {
    schedr_model::hold::HoldId::parse(id)
}

/// A started attempt whose worker `w1` was lost, its cleanup then given back to `w1` itself as
/// hold 1 (no other worker): `w1` holds both its earlier run (the attempt's ID) and the moved
/// cleanup (`<attempt>_1`), which round four of agy's reviews of B304 found mixed up.
async fn moved_back_to_w1(dispatcher: &mut Dispatcher) -> String {
    let attempt = started_attempt(dispatcher).await;
    dispatcher
        .worker_lost(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            KeptResults::Used,
            ts(NOW),
        )
        .await
        .unwrap();
    dispatcher
        .register(&WorkerId::new("w1"), "i2", &[], 2, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), later(600))
        .await
        .unwrap();
    let given = assignment(&out[0]);
    assert_eq!(
        (out[0].worker_id.as_str(), given.attempt_id.clone()),
        ("w1", format!("{attempt}_1"))
    );
    attempt
}

/// `extract` a Python task calling the `spark` service at 1.0 or 1.1 (decision 536), then
/// `load`.
fn service_dag() -> Dag {
    let mut value = serde_json::to_value(dag(0)).unwrap();
    value["tasks"][0]["settings"]["services"] =
        json!([{"name": "spark", "versions": ["1.0", "1.1"]}]);
    serde_json::from_value(value).unwrap()
}

/// R1.5.2e: a dispatcher takes its part of the master's settings whole, each value as it was
/// given (a cleanup's move counted after the cancel grace).
#[tokio::test]
async fn a_dispatcher_takes_its_part_of_the_settings_whole() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    let secs = Duration::from_secs;
    let signed = |s: i64| SignedDuration::from_secs(s);
    let read_back = ReadBack {
        window: secs(17),
        interval: secs(2),
    };
    let parcels = crate::dispatch::parcels::ParcelSettings {
        sender: Some("eu".to_owned()),
        ..crate::dispatch::parcels::ParcelSettings::default()
    };
    let part = DispatchSettings {
        lease_timeout: secs(61),
        cancel_grace: secs(31),
        trigger_cancel_grace: secs(6),
        switch_off_after: 4,
        sensor_max_wait: secs(25),
        code_wait: secs(11),
        unoffered_wait: secs(12),
        set_aside: secs(13),
        handed_call_min: secs(14),
        cleanup_move_wait: secs(15),
        event_lookback: secs(16),
        read_back,
        parcels: parcels.clone(),
        max_instances: 7,
        code_retry_delay: secs(18),
    };
    let arrivals = Arrivals::default();
    let dispatcher = Dispatcher::new(db, &part, 1234, arrivals.clone());
    assert_eq!(dispatcher.lease, signed(61));
    assert_eq!(dispatcher.cancel_grace, secs(31));
    assert_eq!(dispatcher.trigger_cancel_grace, secs(6));
    assert_eq!(dispatcher.switch_off_after, 4);
    assert_eq!(dispatcher.sensor_max_wait, secs(25));
    assert_eq!(dispatcher.code_wait, signed(11));
    assert_eq!(dispatcher.unoffered_wait, signed(12));
    assert_eq!(dispatcher.set_aside_for, signed(13));
    assert_eq!(dispatcher.handed_call_min, secs(14));
    assert_eq!(dispatcher.cleanup_move_wait, signed(31 + 15));
    assert_eq!(dispatcher.event_lookback, signed(16));
    assert_eq!(dispatcher.read_back, read_back);
    assert_eq!(dispatcher.parcels, parcels);
    assert_eq!(dispatcher.code_retry_delay, signed(18));
    assert_eq!(dispatcher.max_message_size, 1234);
    assert_eq!(dispatcher.execution.max_instances(), 7);
    assert!(
        dispatcher.arrivals.same(&arrivals),
        "the core's arrivals, shared"
    );
}

/// A dispatcher by itself in a test has what [`Dispatcher::new`] gave one before R1.5.2e: the
/// lease `DEFAULT_LEASE`, a trigger's grace the cancel grace, a cleanup's move 40 s.
#[tokio::test]
async fn a_tested_dispatcher_has_what_one_by_itself_had() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    let dispatcher = Dispatcher::tested(db);
    assert_eq!(dispatcher.lease, DEFAULT_LEASE);
    assert_eq!(dispatcher.cancel_grace, DEFAULT_CANCEL_GRACE);
    assert_eq!(dispatcher.trigger_cancel_grace, DEFAULT_CANCEL_GRACE);
    assert_eq!(dispatcher.cleanup_move_wait, SignedDuration::from_secs(40));
    assert_eq!(
        dispatcher.max_message_size,
        crate::service::DEFAULT_MAX_MESSAGE_SIZE
    );
}
