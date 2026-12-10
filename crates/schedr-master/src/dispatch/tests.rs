use pretty_assertions::assert_eq;
use schedr_db::dags::{DagChange, NewParse};
use schedr_db::instances::InstanceUpdate;
use schedr_db::runs::NewRun;
use schedr_model::{Dag, DagId, RunKind, RunState};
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
    let stream = dispatcher.arrivals.new_stream(worker);
    for (number, attempt) in (1..).zip(attempts) {
        dispatcher
            .arrivals
            .assigned(worker, stream, &hold(attempt), number);
    }
    dispatcher
        .arrivals
        .read(worker, stream, u64::try_from(attempts.len()).unwrap());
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
async fn with_run(dag: Dag) -> (Dispatcher, Database, String) {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "h1",
            schedr_version: "1.0.0",
            worker_id: "w1",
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
    let mut dispatcher =
        Dispatcher::new(db.clone(), DEFAULT_CANCEL_GRACE).with_cleanup_move_wait(Duration::ZERO);
    dispatcher
        .register("w1", "i1", &[], 2, ts(NOW))
        .await
        .unwrap();
    // It offers the extension of the tests' extension tasks (decision 527).
    dispatcher.set_extensions("w1", spark_offer());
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
    let run = db.run_tasks(run_id).await.unwrap().unwrap();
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

#[tokio::test]
async fn a_batchs_tasks_get_their_inputs_and_outcomes_from_its_one_upstream_read() {
    // M5.2a: the batch's upstream outcomes and outputs are read in one statement; each
    // assignment carries what it did when read task by task.
    let (mut dispatcher, _db, _run_id) = with_run(dag_two_downstream()).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let extract = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&extract), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .finished(
            &InRound::for_tests(),
            "w1",
            &finished(&extract, pb::AttemptStatus::Success, &json!([1, 2])),
            ts(NOW),
        )
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let mut tasks: Vec<&str> = out.iter().map(|o| assignment(o).task_id.as_str()).collect();
    tasks.sort_unstable();
    assert_eq!(tasks, ["load", "report"], "both in one batch");
    for one in &out {
        let assign = assignment(one);
        let inputs: Json = serde_json::from_slice(&assign.inputs_json).unwrap();
        assert_eq!(inputs, json!({"extract": [1, 2]}), "{}", assign.task_id);
        assert_eq!(
            assign.upstream_outcomes,
            std::collections::HashMap::from([(
                "extract".to_owned(),
                schedr_model::DEFAULT_OUTCOME.to_owned()
            )]),
            "{}",
            assign.task_id
        );
    }
}

#[tokio::test]
async fn a_run_goes_through_assignment_start_and_finish() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].worker_id, "w1");
    let assign = assignment(&out[0]);
    assert_eq!(
        (assign.task_id.as_str(), assign.try_number, assign.map_index),
        ("extract", 1, -1)
    );
    let run = assign.run.as_ref().unwrap();
    assert_eq!(
        (run.run_id.as_str(), run.kind.as_str(), run.dag_id.as_str()),
        (run_id.as_str(), "scheduled", "sync")
    );
    assert_eq!(
        run.planned_for.as_ref().unwrap().seconds,
        ts(NOW).as_second()
    );
    assert_eq!(assign.dag_file.as_ref().unwrap().path, "team/sync.py");
    assert_eq!(
        assign.expected_code_hash, "",
        "no current code known: no check"
    );
    assert_eq!(assign.inputs_json, b"{}");
    assert!(!assign.inputs_external);
    assert_eq!(assign.cancel_grace_ms, 30_000);
    let task: schedr_model::Task = serde_json::from_slice(&assign.task_json).unwrap();
    assert_eq!(task.id, id("extract"));
    assert_eq!(dispatcher.workers().get("w1").unwrap().free_slots(), 1);

    let extract_attempt = assign.attempt_id.clone();
    assert_eq!(
        dispatcher
            .started("w1", &started(&extract_attempt), ts(NOW))
            .await
            .unwrap(),
        None
    );
    let ack = dispatcher
        .finished(
            &InRound::for_tests(),
            "w1",
            &finished(&extract_attempt, pb::AttemptStatus::Success, &json!([1, 2])),
            ts(NOW),
        )
        .await
        .unwrap();
    assert!(matches!(ack.message.message, Some(Message::FinishedAck(_))));
    assert_eq!(dispatcher.workers().get("w1").unwrap().free_slots(), 2);

    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let load = assignment(&out[0]);
    assert_eq!(load.task_id, "load");
    let inputs: Json = serde_json::from_slice(&load.inputs_json).unwrap();
    assert_eq!(inputs, json!({"extract": [1, 2]}));
    dispatcher
        .started("w1", &started(&load.attempt_id), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .finished(
            &InRound::for_tests(),
            "w1",
            &finished(&load.attempt_id, pb::AttemptStatus::Success, &json!(null)),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        db.run_tasks(&run_id).await.unwrap().unwrap().state,
        RunState::Success
    );
}

#[tokio::test]
async fn the_duration_is_the_workers_even_when_the_clock_steps_back() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let later = ts(NOW) + jiff::SignedDuration::from_secs(5);
    dispatcher
        .started("w1", &started(&attempt), later)
        .await
        .unwrap();
    let done = pb::Finished {
        duration_ms: Some(300),
        ..finished(&attempt, pb::AttemptStatus::Success, &json!([1]))
    };
    // The master's wall clock stepped back 4 s between `Started` and `Finished`.
    let stepped_back = later - jiff::SignedDuration::from_secs(4);
    dispatcher
        .finished(&InRound::for_tests(), "w1", &done, stepped_back)
        .await
        .unwrap();
    let attempts = db.task_attempts(&run_id, &id("extract")).await.unwrap();
    assert_eq!(attempts[0].duration_ms, Some(300));
    assert!(attempts[0].ended_at < attempts[0].started_at);
    assert_eq!(attempts[0].start_method.as_deref(), Some("spawn"));
}

#[tokio::test]
async fn a_forked_start_is_stored_as_fork() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let forked = pb::Started {
        start_method: pb::StartMethod::Fork.into(),
        ..started(&attempt)
    };
    dispatcher.started("w1", &forked, ts(NOW)).await.unwrap();
    let attempts = db.task_attempts(&run_id, &id("extract")).await.unwrap();
    assert_eq!(attempts[0].start_method.as_deref(), Some("fork"));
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

#[tokio::test]
async fn a_start_is_placed_by_the_wall_and_master_clocks_read_together() {
    // Grok's review of M5.1m: `now` is read before the lock and the transaction; master time
    // later. The worker started at master time 1003 s after `NOW`, so 3 s after it on the wall.
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher.set_steady(master_later);
    dispatcher.set_wall(wall_later);
    let start = pb::Started {
        started_master_ms: Some(
            ts(NOW)
                .checked_add(jiff::SignedDuration::from_secs(1003))
                .unwrap()
                .as_millisecond(),
        ),
        started_timeline: crate::clock::timeline(),
        ..started(&attempt)
    };
    let arrived = ts(NOW)
        .checked_add(jiff::SignedDuration::from_secs(5))
        .unwrap();
    dispatcher.started("w1", &start, arrived).await.unwrap();
    let attempts = db.task_attempts(&run_id, &id("extract")).await.unwrap();
    assert_eq!(
        attempts[0].started_at,
        ts(NOW).checked_add(jiff::SignedDuration::from_secs(3)).ok()
    );
}

#[tokio::test]
async fn a_start_is_recorded_at_the_workers_time_on_this_masters_timeline() {
    // M5.1m: the worker's start in this master's time (here the dispatcher's clock is the time
    // given); none, another timeline, or later than arriving: the arrival; before the
    // assignment: the assignment.
    let at = |ms_after: i64| {
        Some(
            ts(NOW)
                .checked_add(jiff::SignedDuration::from_millis(ms_after))
                .unwrap()
                .as_millisecond(),
        )
    };
    for (said, timeline, recorded) in [
        (at(2_000), crate::clock::timeline(), at(2_000)),
        (
            at(2_000),
            crate::clock::timeline().wrapping_add(1),
            at(5_000),
        ),
        (None, 0, at(5_000)),
        (at(9_000), crate::clock::timeline(), at(5_000)),
        (at(-60_000), crate::clock::timeline(), at(0)),
    ] {
        let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
        let out = dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap();
        let attempt = assignment(&out[0]).attempt_id.clone();
        let start = pb::Started {
            started_master_ms: said,
            started_timeline: timeline,
            ..started(&attempt)
        };
        let arrived = Timestamp::from_millisecond(at(5_000).unwrap()).unwrap();
        // One alone, and in a turn's group.
        dispatcher
            .started_group("w1", &[start], arrived)
            .await
            .unwrap();
        let attempts = db.task_attempts(&run_id, &id("extract")).await.unwrap();
        assert_eq!(
            attempts[0].started_at.map(Timestamp::as_millisecond),
            recorded,
            "said {said:?} on {timeline}"
        );
    }
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let start = pb::Started {
        started_master_ms: at(1_500),
        started_timeline: crate::clock::timeline(),
        ..started(&attempt)
    };
    let arrived = Timestamp::from_millisecond(at(5_000).unwrap()).unwrap();
    dispatcher.started("w1", &start, arrived).await.unwrap();
    let attempts = db.task_attempts(&run_id, &id("extract")).await.unwrap();
    assert_eq!(
        attempts[0].started_at.map(Timestamp::as_millisecond),
        at(1_500)
    );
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

#[tokio::test]
async fn a_rounds_assignments_that_fail_together_are_made_one_at_a_time() {
    // T2 (2.10b): the step's assignments are one transaction. One failing rolls them all back
    // (stored, slots and messages); then they are made one at a time, and the one that fails
    // is set aside (code review: otherwise it stalled every round).
    let (mut dispatcher, db, _run_id) = with_run(two_independent()).await;
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    // The step's second assignment fails, together and alone.
    sqlx::query(
        "CREATE TRIGGER refuse_second BEFORE INSERT ON attempts \
         WHEN (SELECT COUNT(*) FROM attempts) >= 1 \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .execute(pool)
    .await
    .unwrap();
    let mut out = Vec::new();
    dispatcher
        .step_into(&InRound::for_tests(), ts(NOW), &mut out)
        .await
        .unwrap();
    assert_eq!(out.len(), 1, "the first, alone");
    let first = assignment(&out[0]).task_id.clone();
    let other = if first == "extract" {
        "audit"
    } else {
        "extract"
    };
    let attempts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM attempts")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(attempts, 1);
    assert_eq!(dispatcher.workers().get("w1").unwrap().free_slots(), 1);
    sqlx::query("DROP TRIGGER refuse_second")
        .execute(pool)
        .await
        .unwrap();
    // The other, set aside, once its time is up (the first, never started here, has expired
    // by then and goes again too).
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(1))
            .await
            .unwrap(),
        []
    );
    let out = dispatcher
        .step(&InRound::for_tests(), later(61))
        .await
        .unwrap();
    assert!(
        out.iter().any(|o| assignment(o).task_id == other),
        "{out:?}"
    );
}

#[tokio::test]
async fn when_every_task_fails_the_round_fails_and_none_is_set_aside() {
    // The database's trouble, not the tasks': setting them all aside would hold them back
    // a minute after it is over.
    let (mut dispatcher, db, _run_id) = with_run(two_independent()).await;
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query(
        "CREATE TRIGGER refuse_all BEFORE INSERT ON attempts \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .execute(pool)
    .await
    .unwrap();
    let mut out = Vec::new();
    assert!(
        dispatcher
            .step_into(&InRound::for_tests(), ts(NOW), &mut out)
            .await
            .is_err()
    );
    assert_eq!(out, []);
    assert_eq!(dispatcher.workers().get("w1").unwrap().free_slots(), 2);
    sqlx::query("DROP TRIGGER refuse_all")
        .execute(pool)
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(1))
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn a_task_that_always_fails_to_be_assigned_is_set_aside_and_the_rest_go_on() {
    // T2's downside (code review, 2026-10-24): with a round's assignments in one transaction,
    // a task whose assignment failed every time rolled back every other one, round after
    // round: nothing was assigned anywhere.
    let (mut dispatcher, db, _run_id) = with_run(two_independent()).await;
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query(
        "CREATE TRIGGER refuse_audit BEFORE INSERT ON attempts WHEN NEW.task_instance_id = \
         (SELECT id FROM task_instances WHERE task_id = 'audit') \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .execute(pool)
    .await
    .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let assigned: Vec<&str> = out.iter().map(|o| assignment(o).task_id.as_str()).collect();
    assert_eq!(assigned, ["extract"]);
    // Set aside: the next rounds don't try it (nor fail on it).
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(1))
            .await
            .unwrap(),
        []
    );
    // Once its time is up, tried again: assigned now that it can be.
    sqlx::query("DROP TRIGGER refuse_audit")
        .execute(pool)
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), later(61))
        .await
        .unwrap();
    assert_eq!(assignment(&out[0]).task_id, "audit");
}

#[tokio::test]
async fn without_a_free_slot_nothing_is_assigned() {
    let (mut dispatcher, _db, _run_id) = with_run(dag(0)).await;
    dispatcher
        .register("w1", "i2", &[], 0, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    dispatcher
        .register("w1", "i2", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher.draining("w1");
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
}

#[tokio::test]
async fn a_repeated_finish_is_acknowledged_and_changes_nothing() {
    let (mut dispatcher, db, run_id) = with_run(dag(1)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&attempt), ts(NOW))
        .await
        .unwrap();
    let failed = finished(&attempt, pb::AttemptStatus::Failed, &json!(null));
    dispatcher
        .finished(&InRound::for_tests(), "w1", &failed, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::UpForRetry
    );
    let again = dispatcher
        .finished(&InRound::for_tests(), "w1", &failed, ts(NOW))
        .await
        .unwrap();
    assert!(matches!(
        again.message.message,
        Some(Message::FinishedAck(_))
    ));
    let unknown = finished(
        "0190a3e5-0000-7000-8000-000000000000",
        pb::AttemptStatus::Success,
        &json!(1),
    );
    dispatcher
        .finished(&InRound::for_tests(), "w1", &unknown, ts(NOW))
        .await
        .unwrap();
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    assert_eq!(run.instances[0].retries_used, 1);
}

#[tokio::test]
async fn a_finish_from_another_worker_is_acknowledged_but_not_stored() {
    // B46: `w2` knowing `w1`'s attempt ID can't end it, nor free `w1`'s slot.
    let (mut dispatcher, db, run_id) = with_run(dag(1)).await;
    dispatcher
        .register("w2", "i2", &[], 2, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let assigned = assignment(&out[0]);
    let (attempt, owner) = (assigned.attempt_id.clone(), out[0].worker_id.clone());
    let other = if owner == "w1" { "w2" } else { "w1" };
    dispatcher
        .started(&owner, &started(&attempt), ts(NOW))
        .await
        .unwrap();
    let done = finished(&attempt, pb::AttemptStatus::Success, &json!([1]));
    let answer = dispatcher
        .finished(&InRound::for_tests(), other, &done, ts(NOW))
        .await
        .unwrap();
    assert!(matches!(
        answer.message.message,
        Some(Message::FinishedAck(_))
    ));
    assert_eq!(answer.worker_id, other);
    assert_eq!(db.attempt(&attempt).await.unwrap().unwrap().status, None);
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Running
    );
    // Its own worker's finish still counts.
    dispatcher
        .finished(&InRound::for_tests(), &owner, &done, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Success
    );
}

#[tokio::test]
async fn a_batch_of_workers_judges_each_message_by_its_own_sender() {
    // M5.2cB3: a round's batch reads every worker's attempts at once; a start or a finish from
    // the worker an attempt isn't on still changes nothing and is answered to its sender, and
    // its owner's own, later in the batch, still counts (not taken for a repeat).
    let (mut dispatcher, db, run_id) = with_run(dag(1)).await;
    dispatcher
        .register("w2", "i2", &[], 2, ts(NOW))
        .await
        .unwrap();
    let round = InRound::for_tests();
    let out = dispatcher.step(&round, ts(NOW)).await.unwrap();
    let assigned = assignment(&out[0]);
    let (attempt, owner) = (assigned.attempt_id.clone(), out[0].worker_id.clone());
    let other = if owner == "w1" { "w2" } else { "w1" };
    let start = [started(&attempt)];
    let answers = dispatcher
        .started_batch(&[(other, &start), (owner.as_str(), &start)], ts(NOW))
        .await
        .unwrap();
    assert_eq!(answers.len(), 1, "{answers:?}");
    assert_eq!(answers[0].worker_id, other);
    assert_eq!(cancelled_attempt(&answers[0]), attempt);
    assert!(db.attempt(&attempt).await.unwrap().unwrap().started);
    let done = [finished(&attempt, pb::AttemptStatus::Success, &json!([1]))];
    let acks = dispatcher
        .finished_batch(&round, &[(other, &done), (owner.as_str(), &done)], ts(NOW))
        .await
        .unwrap();
    let to: Vec<&str> = acks.iter().map(|a| a.worker_id.as_str()).collect();
    assert_eq!(to, [other, owner.as_str()]);
    assert_eq!(
        db.attempt(&attempt).await.unwrap().unwrap().status,
        Some(AttemptStatus::Success)
    );
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Success
    );
}

#[tokio::test]
async fn a_run_read_before_the_lock_serves_its_first_use_only() {
    // M5.2cB3: the batch's run read before the lock; split by another worker's `Finished`, the
    // run's two results are moved forward in two steps, and the second must see the first's
    // writes (with the first read, `t000` would still be running and the run not end).
    let (mut dispatcher, db, run_id) = with_run(dag_with_tasks(2)).await;
    let round = InRound::for_tests();
    let out = dispatcher.step(&round, ts(NOW)).await.unwrap();
    let (a, b) = (
        assignment(&out[0]).attempt_id.clone(),
        assignment(&out[1]).attempt_id.clone(),
    );
    dispatcher
        .started_batch(&[("w1", &[started(&a), started(&b)])], ts(NOW))
        .await
        .unwrap();
    let reads = ResultsReads::read(&db, &[a.as_str(), b.as_str()])
        .await
        .unwrap();
    dispatcher.give_results_reads(reads);
    let first = [finished(&a, pb::AttemptStatus::Success, &json!([1]))];
    let second = [finished(&b, pb::AttemptStatus::Success, &json!([2]))];
    dispatcher
        .finished_batch(
            &round,
            &[("w1", &first), ("w2", &second), ("w1", &second)],
            ts(NOW),
        )
        .await
        .unwrap();
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    assert_eq!(run.state, RunState::Success);
}

#[tokio::test]
async fn a_start_for_an_attempt_taken_back_is_answered_with_a_cancel() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    // Its worker's echo shows it unstarted: taken back, and assigned again (try 2, no retry
    // used); its `Started` comes anyway (as after a stream the worker had already left).
    handled_unstarted(&dispatcher, "w1", &[&attempt]);
    let out = dispatcher
        .step(&InRound::for_tests(), later(11))
        .await
        .unwrap();
    let second = assignment(&out[0]);
    assert_eq!(second.try_number, 2);
    assert_eq!(
        state_of(&db, &run_id, "extract").await,
        (TaskInstanceState::Running, 2)
    );
    let late = dispatcher
        .started("w1", &started(&attempt), later(12))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cancelled_attempt(&late), attempt);
    let other = dispatcher
        .started("w2", &started(&second.attempt_id), later(12))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(other.worker_id, "w2");
}

#[tokio::test]
async fn an_attempt_whose_start_arrived_is_not_taken_back() {
    let (dispatcher, _db, _run_id) = with_run(dag(0)).await;
    let arrivals = crate::core::Arrivals::default();
    let mut dispatcher = dispatcher.with_arrivals(arrivals.clone());
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    handled_unstarted(&dispatcher, "w1", &[&attempt]);
    // Its `Started` arrived; the master hasn't handled it yet.
    arrivals.start_arrived("w1", &hold(&attempt));
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(11))
            .await
            .unwrap(),
        []
    );
    // Handled, it no longer protects the attempt: with no `Started` stored, it expires.
    arrivals.start_handled("w1", &hold(&attempt));
    let out = dispatcher
        .step(&InRound::for_tests(), later(12))
        .await
        .unwrap();
    assert_eq!(assignment(&out[0]).try_number, 2);
}

#[tokio::test]
async fn temporary_rejections_queue_the_task_again_at_once() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .rejected(
            &InRound::for_tests(),
            "w1",
            &rejected(&attempt, pb::RejectReason::NoFreeSlot, ""),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await,
        (TaskInstanceState::Queued, 0)
    );
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(assignment(&out[0]).try_number, 1);
}

/// Decision 509: a task given back from a worker's queue goes next into a free slot only,
/// never another queue; a task refused for no free slot may queue again.
#[rstest::rstest]
#[case(pb::RejectReason::Withdrawn, false)]
#[case(pb::RejectReason::NoFreeSlot, true)]
#[tokio::test]
async fn a_task_given_back_from_a_queue_waits_for_a_free_slot(
    #[case] reason: pb::RejectReason,
    #[case] queued_again: bool,
) {
    let (mut dispatcher, _db, _run_id) = with_run(dag(0)).await;
    // w1's slots are none of them free; its queue has room.
    dispatcher
        .register("w1", "i1", &[], 0, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_queue_depth("w1", 2);
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    assert_eq!(out[0].worker_id, "w1", "queued");
    dispatcher
        .rejected(
            &InRound::for_tests(),
            "w1",
            &rejected(&attempt, reason, ""),
            ts(NOW),
        )
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(!out.is_empty(), queued_again, "{out:?}");
    if !queued_again {
        // A worker with a free slot takes it.
        dispatcher
            .register("w2", "i1", &[], 1, ts(NOW))
            .await
            .unwrap();
        let out = dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap();
        assert_eq!(out[0].worker_id, "w2");
    }
}

#[tokio::test]
async fn code_not_there_yet_waits_before_the_next_try() {
    let (mut dispatcher, _db, _run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let missing = rejected(
        &attempt,
        pb::RejectReason::DagFileMissing,
        "team/sync.py not found",
    );
    dispatcher
        .rejected(&InRound::for_tests(), "w1", &missing, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(34))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(35))
            .await
            .unwrap()
            .len(),
        1
    );
}

/// Codex's review of M5.2e: a worker that once lacked the code but has a free slot again is
/// picked before a queue elsewhere: a free slot anywhere first.
#[tokio::test]
async fn a_free_slot_on_a_worker_that_lacked_the_code_comes_before_a_queue() {
    let (mut dispatcher, _db, _run_id) = with_run(dag(0)).await;
    // w2: no free slot, room in its queue.
    dispatcher
        .register("w2", "i1", &[], 0, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_queue_depth("w2", 2);
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out[0].worker_id, "w1", "the free slot");
    let attempt = assignment(&out[0]).attempt_id.clone();
    let missing = rejected(&attempt, pb::RejectReason::DagFileMissing, "not yet");
    dispatcher
        .rejected(&InRound::for_tests(), "w1", &missing, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), later(35))
        .await
        .unwrap();
    assert_eq!(out[0].worker_id, "w1", "{out:?}");
}

#[tokio::test]
async fn worker_specific_rejections_try_other_workers_then_make_the_task_unschedulable() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let first = assignment(&out[0]).attempt_id.clone();
    assert_eq!(out[0].worker_id, "w1");
    let no_venv = |a: &str| rejected(a, pb::RejectReason::InterpreterUndefined, "no etl-venv");
    dispatcher
        .rejected(&InRound::for_tests(), "w1", &no_venv(&first), ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out[0].worker_id, "w2");
    let second = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .rejected(&InRound::for_tests(), "w2", &no_venv(&second), ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Unschedulable
    );
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    // A new worker gives it another chance.
    dispatcher
        .register("w3", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Queued
    );
}

#[tokio::test]
async fn rejections_that_dont_match_an_open_assignment_are_ignored() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let reason = rejected(&attempt, pb::RejectReason::NoFreeSlot, "");
    dispatcher
        .rejected(&InRound::for_tests(), "w2", &reason, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .started("w1", &started(&attempt), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .rejected(&InRound::for_tests(), "w1", &reason, ts(NOW))
        .await
        .unwrap();
    let unknown = rejected(
        "0190a3e5-0000-7000-8000-000000000000",
        pb::RejectReason::NoFreeSlot,
        "",
    );
    dispatcher
        .rejected(&InRound::for_tests(), "w1", &unknown, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Running
    );
}

#[tokio::test]
async fn messages_with_unknown_values_are_errors() {
    let (mut dispatcher, _db, _run_id) = with_run(dag(0)).await;
    let bad = pb::Rejected {
        reason: 99,
        ..rejected("a", pb::RejectReason::NoFreeSlot, "")
    };
    let error = dispatcher
        .rejected(&InRound::for_tests(), "w1", &bad, ts(NOW))
        .await
        .unwrap_err();
    assert!(
        error.to_string().starts_with("message from worker `w1`: "),
        "{error}"
    );
    let bad = pb::Finished {
        status: 0,
        ..pb::Finished::default()
    };
    assert!(matches!(
        dispatcher
            .finished(&InRound::for_tests(), "w1", &bad, ts(NOW))
            .await,
        Err(DispatchError::BadMessage { .. })
    ));
}

#[tokio::test]
async fn a_lost_workers_attempts_use_a_retry() {
    let (mut dispatcher, db, run_id) = with_run(dag(1)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&attempt), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    assert_eq!(dispatcher.workers().get("w1"), None);
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::UpForRetry
    );
    assert_eq!(
        db.attempt(&attempt).await.unwrap().unwrap().status,
        Some(AttemptStatus::Lost)
    );
    let shown = db.task_attempts(&run_id, &id("extract")).await.unwrap();
    let summary: ErrorSummary =
        serde_json::from_str(shown[0].error_summary.as_deref().unwrap()).unwrap();
    assert_eq!(summary.exception, "WorkerLost");
    // Its line says why in words, not the summary's JSON (agy's review of M5.3k).
    let lines = dispatcher.take_timeline();
    let lost = lines
        .iter()
        .find(|l| l.message.starts_with("its worker was lost"));
    let lost = &lost.unwrap().message;
    assert!(
        lost.contains(&summary.message) && !lost.contains('{'),
        "{lost}"
    );
}

/// [`dag`], `extract` with a cleanup.
fn dag_with_cleanup(retries: u32) -> Dag {
    let mut dag = serde_json::to_value(dag(retries)).unwrap();
    dag["tasks"][0]["cleanup"] = json!({"run": "python", "retries": 0, "retry_delay_ms": 0});
    serde_json::from_value(dag).unwrap()
}

async fn extract_instance(db: &Database, run_id: &str) -> schedr_db::instances::StoredInstance {
    let run = db.run_tasks(run_id).await.unwrap().unwrap();
    run.instances
        .into_iter()
        .find(|i| i.task_id == id("extract"))
        .unwrap()
}

#[tokio::test]
async fn a_worker_lost_during_the_cleanup_leaves_the_tasks_result() {
    // Decision 229: a finished task isn't run again; its cleanup counts as failed.
    let (mut dispatcher, db, run_id) = with_run(dag_with_cleanup(1)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&attempt), ts(NOW))
        .await
        .unwrap();
    let result = finished(&attempt, pb::AttemptStatus::Success, &json!(7));
    dispatcher
        .task_ended(&InRound::for_tests(), "w1", &result, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        extract_instance(&db, &run_id).await.state,
        TaskInstanceState::CleaningUp
    );
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    let extract = extract_instance(&db, &run_id).await;
    assert_eq!(
        (extract.state, extract.retries_used, extract.cleanup_result),
        (
            TaskInstanceState::Success,
            0,
            Some(CleanupResult::WorkerLost)
        )
    );
    assert_eq!(
        db.attempt(&attempt).await.unwrap().unwrap().status,
        Some(AttemptStatus::Success)
    );
    let outputs = db.run_outputs(&run_id).await.unwrap();
    assert_eq!(outputs.get(&id("extract")), Some(&json!(7)));
    assert_eq!(db.task_result(&attempt).await.unwrap(), None, "let go");
}

#[tokio::test]
async fn a_task_lost_with_its_worker_has_a_failed_cleanup_and_its_retry() {
    // Decision 220: the master can't know what the attempt did.
    let (mut dispatcher, db, run_id) = with_run(dag_with_cleanup(1)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&attempt), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    let extract = extract_instance(&db, &run_id).await;
    assert_eq!(
        (extract.state, extract.cleanup_result),
        (
            TaskInstanceState::UpForRetry,
            Some(CleanupResult::WorkerLost)
        )
    );
    assert_eq!(
        db.attempt(&attempt).await.unwrap().unwrap().status,
        Some(AttemptStatus::Lost)
    );
}

#[tokio::test]
async fn an_attempt_a_restarted_agent_doesnt_report_keeps_its_tasks_result() {
    let (mut dispatcher, db, run_id) = with_run(dag_with_cleanup(1)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&attempt), ts(NOW))
        .await
        .unwrap();
    let result = finished(&attempt, pb::AttemptStatus::Success, &json!(7));
    dispatcher
        .task_ended(&InRound::for_tests(), "w1", &result, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .incarnation_replaced("w1", &BTreeSet::new(), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .end_replaced(&InRound::for_tests(), later(10))
        .await
        .unwrap();
    let extract = extract_instance(&db, &run_id).await;
    assert_eq!(
        (extract.state, extract.cleanup_result),
        (TaskInstanceState::Success, Some(CleanupResult::WorkerLost))
    );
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
        .started("w1", &started(&attempt), ts(NOW))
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

#[tokio::test]
async fn a_cleanup_anywhere_moves_to_another_worker_with_its_handles() {
    let (mut dispatcher, db, run_id) = with_run(dag_with_anywhere(1, 3)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    let added = handles_of(&attempt, 0, &[job("j-1")]);
    dispatcher.handles_added("w1", &added).await.unwrap();
    let result = finished(&attempt, pb::AttemptStatus::Success, &json!(7));
    dispatcher
        .task_ended(&InRound::for_tests(), "w1", &result, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    // No worker: it waits, its attempt open, the reason shown (decisions 221, 244).
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        Vec::new()
    );
    let extract = extract_instance(&db, &run_id).await;
    assert_eq!(extract.state, TaskInstanceState::CleaningUp);
    let waiting = db.waiting_cleanups(ts(NOW)).await.unwrap();
    assert_eq!(
        waiting[0].1.queued_reason.as_deref(),
        Some(NO_CLEANUP_WORKER)
    );
    assert_eq!(db.attempt(&attempt).await.unwrap().unwrap().status, None);

    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!((out.len(), out[0].worker_id.as_str()), (1, "w2"));
    let assigned = assignment(&out[0]);
    assert_eq!(
        assigned.attempt_id,
        format!("{attempt}_1"),
        "under its hold's ID"
    );
    let only = assigned.cleanup_only.as_ref().expect("only the cleanup");
    assert_eq!(only.handle_json, added.handle_json);
    dispatcher
        .started("w2", &started(&format!("{attempt}_1")), ts(NOW))
        .await
        .unwrap();
    // The new worker knows nothing of the task: the kept result stands.
    dispatcher
        .finished(
            &InRound::for_tests(),
            "w2",
            &held(cleaned(&attempt), 1),
            ts(NOW),
        )
        .await
        .unwrap();
    let extract = extract_instance(&db, &run_id).await;
    assert_eq!(
        (extract.state, extract.cleanup_result),
        (TaskInstanceState::Success, Some(CleanupResult::Ok))
    );
    let outputs = db.run_outputs(&run_id).await.unwrap();
    assert_eq!(outputs.get(&id("extract")), Some(&json!(7)));
}

#[tokio::test]
async fn a_task_lost_with_its_worker_is_retried_after_its_moved_cleanup() {
    let (mut dispatcher, db, run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        extract_instance(&db, &run_id).await.state,
        TaskInstanceState::CleaningUp,
        "the retry waits (decision 221)"
    );
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .started("w2", &started(&attempt), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .finished(
            &InRound::for_tests(),
            "w2",
            &held(cleaned(&attempt), 1),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&attempt).await.unwrap().unwrap().status,
        Some(AttemptStatus::Lost)
    );
    assert_eq!(
        extract_instance(&db, &run_id).await.state,
        TaskInstanceState::UpForRetry
    );
}

#[tokio::test]
async fn a_cleanup_that_keeps_losing_workers_ends_worker_lost() {
    // Decision 247: with no retries, one move; the next worker lost ends it.
    let (mut dispatcher, db, run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .started("w2", &started(&attempt), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .worker_lost(&InRound::for_tests(), "w2", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        extract_instance(&db, &run_id).await.cleanup_result,
        Some(CleanupResult::WorkerLost)
    );
    assert_eq!(
        db.attempt(&attempt).await.unwrap().unwrap().status,
        Some(AttemptStatus::Lost)
    );
}

#[tokio::test]
async fn a_replaced_incarnations_cleanup_moves_once() {
    // Grok's review of decision 443: the mark stayed after the hold moved the cleanup, and a
    // lease later it was taken from the worker running it and moved again.
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 3)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    let none = BTreeSet::new();
    dispatcher
        .incarnation_replaced("w1", &none, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .end_replaced(&InRound::for_tests(), later(10))
            .await
            .unwrap(),
        1
    );
    let moved = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!((moved.cleanup_moves, moved.status), (1, None));
    // Moved, assigned again after its wait, and started.
    dispatcher
        .step(&InRound::for_tests(), later(600))
        .await
        .unwrap();
    dispatcher
        .started("w1", &started(&attempt), later(600))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .end_replaced(&InRound::for_tests(), later(700))
            .await
            .unwrap(),
        0
    );
    let kept = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(
        (kept.cleanup_moves, kept.worker_id.as_str(), kept.status),
        (1, "w1", None)
    );
}

#[tokio::test]
async fn a_moved_cleanup_not_started_when_its_worker_restarts_keeps_waiting() {
    // Grok's review of decision 443: assigned to w2 and not started there, it was held for
    // w2's old incarnation, and the hold then ended it `lost` with no move left: the cleanup
    // never ran. Not known unstarted (B240), it is held, then waits for another worker.
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let moving = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!((moving.worker_id.as_str(), moving.moving), ("w2", true));
    assert_eq!(
        dispatcher
            .incarnation_replaced("w2", &BTreeSet::new(), later(9))
            .await
            .unwrap(),
        1,
        "held: the old process may have started it"
    );
    dispatcher
        .end_replaced(&InRound::for_tests(), later(19))
        .await
        .unwrap();
    let waiting = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(
        (
            waiting.cleanup_moves,
            waiting.status,
            waiting.worker_id.as_str()
        ),
        (1, None, "")
    );
}

#[tokio::test]
async fn a_moved_cleanup_its_worker_surely_never_started_waits_again_at_once() {
    // B240: assigned to w2, whose messages show it handled that assignment without starting
    // it, then replaced or lost: it waits for another worker at once, no move used.
    for lost in [false, true] {
        let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 3)).await;
        let attempt = started_attempt(&mut dispatcher).await;
        dispatcher
            .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
            .await
            .unwrap();
        dispatcher
            .register("w2", "i1", &[], 1, ts(NOW))
            .await
            .unwrap();
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap();
        let held = format!("{attempt}_1");
        handled_unstarted(&dispatcher, "w2", &[&held]);
        if lost {
            dispatcher
                .worker_lost(&InRound::for_tests(), "w2", KeptResults::Used, later(9))
                .await
                .unwrap();
        } else {
            let held = dispatcher
                .incarnation_replaced("w2", &BTreeSet::new(), later(9))
                .await
                .unwrap();
            assert_eq!(held, 0, "nothing held");
            // Taken back by the next round (M5.2cB).
            dispatcher
                .prepare(&InRound::for_tests(), later(9), &mut Vec::new())
                .await
                .unwrap();
        }
        let waiting = db.attempt(&attempt).await.unwrap().unwrap();
        assert_eq!(
            (
                waiting.cleanup_moves,
                waiting.moving,
                waiting.status,
                waiting.worker_id.as_str()
            ),
            (1, false, None, ""),
            "lost: {lost}"
        );
    }
}

#[tokio::test]
async fn a_moved_cleanup_never_sent_waits_again_without_a_move() {
    // Grok's review of B240: assigned to w2, not sent (its stream gone), then w2 lost.
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 3)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .arrivals
        .unsent("w2", &hold(&format!("{attempt}_1")));
    dispatcher
        .worker_lost(&InRound::for_tests(), "w2", KeptResults::Used, later(61))
        .await
        .unwrap();
    let waiting = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(
        (
            waiting.cleanup_moves,
            waiting.moving,
            waiting.status,
            waiting.worker_id.as_str()
        ),
        (1, false, None, "")
    );
}

#[tokio::test]
async fn a_lost_workers_held_cleanup_moves_once() {
    // Grok's review of decision 443: the worker lost during the hold moved the cleanup, and the
    // hold's end moved it again; a move clears the mark whichever path made it.
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 3)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    dispatcher
        .incarnation_replaced("w1", &BTreeSet::new(), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, later(1))
        .await
        .unwrap();
    let moved = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!((moved.cleanup_moves, moved.status), (1, None));
    assert_eq!(
        dispatcher
            .end_replaced(&InRound::for_tests(), later(10))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        db.attempt(&attempt).await.unwrap().unwrap().cleanup_moves,
        1
    );
}

#[tokio::test]
async fn a_moved_cleanup_refused_or_never_started_waits_again_without_a_move() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let refused = rejected(
        &format!("{attempt}_1"),
        pb::RejectReason::CodeMismatch,
        "not yet",
    );
    dispatcher
        .rejected(&InRound::for_tests(), "w2", &refused, ts(NOW))
        .await
        .unwrap();
    let stored = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!((stored.worker_id.as_str(), stored.cleanup_moves), ("", 1));
    assert_eq!(dispatcher.workers().get("w2").unwrap().attempts.len(), 0);
    // Its line says why it came back (agy's third review of M5.3k).
    let lines = dispatcher.take_timeline();
    assert!(
        lines
            .iter()
            .any(|l| l.message == "its cleanup came back: w2 gave it back: not yet"),
        "{lines:?}"
    );

    // Past the set-aside it goes out again; never started, as w2 shows, and it comes back.
    let again = later(600);
    let out = dispatcher.step(&InRound::for_tests(), again).await.unwrap();
    assert_eq!(out.len(), 1);
    // The next hold, under its own ID.
    let held = assignment(&out[0]).attempt_id.clone();
    assert_eq!(held, format!("{attempt}_2"));
    handled_unstarted(&dispatcher, "w2", &[&held]);
    let expired = later(1200);
    dispatcher
        .expire(&InRound::for_tests(), expired)
        .await
        .unwrap();
    let stored = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!((stored.worker_id.as_str(), stored.status), ("", None));
}

#[tokio::test]
async fn a_cleanup_reported_by_the_worker_it_moved_from_counts_and_doesnt_move() {
    // Decision 282: cut off while its cleanup ran (255), the worker reports it on its return,
    // before the move took place.
    let (mut dispatcher, db, run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .finished(&InRound::for_tests(), "w1", &cleaned(&attempt), ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&attempt).await.unwrap().unwrap().status,
        Some(AttemptStatus::Lost)
    );
    let extract = extract_instance(&db, &run_id).await;
    assert_eq!(extract.cleanup_result, Some(CleanupResult::Ok));
    assert_eq!(db.waiting_cleanups(ts(NOW)).await.unwrap().len(), 0);
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert!(
        out.iter().all(|o| assignment(o).cleanup_only.is_none()),
        "the cleanup ran: it doesn't move"
    );
}

#[tokio::test]
async fn a_cleanup_reported_by_a_worker_it_moved_from_again_keeps_the_tasks_result() {
    // Codex's review of decision 282: moved twice, the second worker ran the cleanup alone;
    // its report took the place of the task's success, and the task was run again.
    let (mut dispatcher, db, run_id) = with_run(dag_with_anywhere(1, 3)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    let result = finished(&attempt, pb::AttemptStatus::Success, &json!(7));
    dispatcher
        .task_ended(&InRound::for_tests(), "w1", &result, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap()
            .len(),
        1
    );
    dispatcher
        .started("w2", &started(&attempt), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .worker_lost(&InRound::for_tests(), "w2", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    let waiting = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!((waiting.worker_id.as_str(), waiting.cleanup_moves), ("", 2));
    dispatcher
        .finished(
            &InRound::for_tests(),
            "w2",
            &held(cleaned(&attempt), 1),
            ts(NOW),
        )
        .await
        .unwrap();
    let extract = extract_instance(&db, &run_id).await;
    assert_eq!(
        (extract.state, extract.cleanup_result),
        (TaskInstanceState::Success, Some(CleanupResult::Ok))
    );
    assert_eq!(
        db.run_outputs(&run_id).await.unwrap().get(&id("extract")),
        Some(&json!(7))
    );
}

#[tokio::test]
async fn a_cleanup_reported_by_its_old_worker_after_it_moved_is_ignored() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_to_w2(&mut dispatcher).await;
    dispatcher
        .finished(&InRound::for_tests(), "w1", &cleaned(&attempt), ts(NOW))
        .await
        .unwrap();
    let stored = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!((stored.worker_id.as_str(), stored.status), ("w2", None));
}

/// A started attempt whose worker `w1` was lost, its cleanup given to `w2`.
async fn moved_to_w2(dispatcher: &mut Dispatcher) -> String {
    let attempt = started_attempt(dispatcher).await;
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out.len(), 1);
    attempt
}

#[tokio::test]
async fn a_lost_workers_cleanup_waits_for_a_task_it_cant_see_to_stop() {
    let (dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let mut dispatcher = dispatcher.with_cleanup_move_wait(Duration::from_secs(40));
    let attempt = started_attempt(&mut dispatcher).await;
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(39))
            .await
            .unwrap(),
        Vec::new()
    );
    assert_eq!(db.attempt(&attempt).await.unwrap().unwrap().worker_id, "");
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(40))
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(db.attempt(&attempt).await.unwrap().unwrap().worker_id, "w2");
}

#[tokio::test]
async fn a_moved_cleanup_whose_start_arrived_is_not_taken_back() {
    let (dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let arrivals = crate::core::Arrivals::default();
    let mut dispatcher = dispatcher.with_arrivals(arrivals.clone());
    let attempt = moved_to_w2(&mut dispatcher).await;
    let held = format!("{attempt}_1");
    handled_unstarted(&dispatcher, "w2", &[&held]);
    arrivals.start_arrived("w2", &hold(&held));
    dispatcher
        .expire(&InRound::for_tests(), later(1200))
        .await
        .unwrap();
    assert_eq!(db.attempt(&attempt).await.unwrap().unwrap().worker_id, "w2");
    arrivals.start_handled("w2", &hold(&held));
    dispatcher
        .expire(&InRound::for_tests(), later(1200))
        .await
        .unwrap();
    assert_eq!(db.attempt(&attempt).await.unwrap().unwrap().worker_id, "");
}

#[tokio::test]
async fn a_moved_cleanup_adopted_after_a_reconnect_is_not_taken_back() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_to_w2(&mut dispatcher).await;
    dispatcher.adopt("w2", &attempt, later(5)).await.unwrap();
    dispatcher
        .expire(&InRound::for_tests(), later(1200))
        .await
        .unwrap();
    assert_eq!(db.attempt(&attempt).await.unwrap().unwrap().worker_id, "w2");
}

#[tokio::test]
async fn a_moved_cleanup_refused_goes_to_another_worker_and_back_if_none_is_left() {
    let (mut dispatcher, _db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_to_w2(&mut dispatcher).await;
    // Fewer slots than the worker refusing it: picked on room alone, it would never get it.
    dispatcher
        .register("w3", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .register("w2", "i1", &[], 9, ts(NOW))
        .await
        .unwrap();
    let refused = rejected(
        &format!("{attempt}_1"),
        pb::RejectReason::DiskNotWritable,
        "full",
    );
    dispatcher
        .rejected(&InRound::for_tests(), "w2", &refused, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), later(600))
        .await
        .unwrap();
    assert_eq!(out[0].worker_id, "w3");
    // w3's is the next hold, under its own ID.
    let by_w3 = rejected(
        &assignment(&out[0]).attempt_id,
        pb::RejectReason::DiskNotWritable,
        "full",
    );
    dispatcher
        .rejected(&InRound::for_tests(), "w3", &by_w3, later(600))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), later(1200))
        .await
        .unwrap();
    assert_eq!(
        out.len(),
        1,
        "with every worker refusing, one is asked again"
    );
}

#[tokio::test]
async fn handles_sent_again_count_once_so_the_new_ones_still_fit() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_cleanup(1)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    let big = |id: &str| json!({"handle_type": "Job", "value": id.repeat(600_000)});
    let small = json!({"handle_type": "Job", "value": "b".repeat(100_000)});
    let first = handles_of(&attempt, 0, &[big("a")]);
    dispatcher.handles_added("w1", &first).await.unwrap();
    let again = handles_of(&attempt, 0, &[big("a"), small]);
    dispatcher.handles_added("w1", &again).await.unwrap();
    assert_eq!(db.cleanup_handles(&attempt).await.unwrap().len(), 2);
}

#[tokio::test]
async fn the_limit_on_handles_counts_bytes_and_any_first_place_is_safe() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_cleanup(1)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    let wide = json!({"handle_type": "Job", "value": "\u{1F600}".repeat(100_000)});
    for first in 0..5 {
        let one = handles_of(&attempt, first, std::slice::from_ref(&wide));
        dispatcher.handles_added("w1", &one).await.unwrap();
    }
    let kept = db.cleanup_handles(&attempt).await.unwrap();
    let bytes: usize = kept.iter().map(String::len).sum();
    assert!(bytes <= 1 << 20, "{bytes} bytes kept");
    let last = handles_of(&attempt, u32::MAX, &[job("a"), job("b")]);
    dispatcher.handles_added("w1", &last).await.unwrap();
}

#[tokio::test]
async fn handles_are_kept_once_for_the_attempts_own_worker_and_up_to_the_limit() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_cleanup(1)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    let first = handles_of(&attempt, 0, &[job("j-1")]);
    dispatcher.handles_added("w1", &first).await.unwrap();
    // Sent again after a reconnect, with one more; another worker's are ignored.
    let again = handles_of(&attempt, 0, &[job("other"), job("j-2")]);
    dispatcher.handles_added("w1", &again).await.unwrap();
    let forged = handles_of(&attempt, 9, &[job("forged")]);
    dispatcher.handles_added("w9", &forged).await.unwrap();
    let kept = db.cleanup_handles(&attempt).await.unwrap();
    assert_eq!(kept.len(), 2);
    assert!(
        kept[0].contains("j-1") && kept[1].contains("j-2"),
        "{kept:?}"
    );
    let not_a_handle = handles_of(&attempt, 5, &[json!(1)]);
    dispatcher.handles_added("w1", &not_a_handle).await.unwrap();
    let huge = json!({"handle_type": "Job", "value": "x".repeat(2 << 20)});
    let too_much = handles_of(&attempt, 5, &[huge]);
    dispatcher.handles_added("w1", &too_much).await.unwrap();
    assert_eq!(db.cleanup_handles(&attempt).await.unwrap().len(), 2);
}

#[tokio::test]
async fn a_worker_leaving_gives_back_what_it_never_started_without_a_retry() {
    // B17: a worker draining and leaving (or lost) ended every open attempt `lost`, using a
    // retry, though assignments sent as it began draining never ran there: with no retries,
    // their runs failed (stress scenario 7, now and then).
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    // Its worker said it had handled it, with no start before (B240).
    handled_unstarted(&dispatcher, "w1", &[&attempt]);
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&attempt).await.unwrap().unwrap().status,
        Some(AttemptStatus::AssignmentExpired)
    );
    // Queued again, its retries untouched (none here, and the run goes on).
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    let extract = run
        .instances
        .iter()
        .find(|i| i.task_id == id("extract"))
        .unwrap();
    assert_eq!(
        (extract.state, extract.retries_used),
        (TaskInstanceState::Queued, 0)
    );
}

#[tokio::test]
async fn cancelling_a_run_cancels_its_running_attempts() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&attempt), ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .cancel_run(&InRound::for_tests(), &run_id, ts(NOW))
        .await
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(
        (out[0].worker_id.as_str(), cancelled_attempt(&out[0])),
        ("w1", attempt.as_str())
    );
    let done = finished(&attempt, pb::AttemptStatus::Cancelled, &json!(null));
    dispatcher
        .finished(&InRound::for_tests(), "w1", &done, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        db.run_tasks(&run_id).await.unwrap().unwrap().state,
        RunState::Cancelled
    );
}

#[tokio::test]
async fn an_unstarted_assignment_is_taken_back_once_its_worker_shows_it_never_started() {
    // B240: no deadline. However long it waits, an assignment its worker hasn't said it
    // handled stays (its `Started` may be on its way); once a message names it as handled
    // with no start before, it goes back at once.
    let (mut dispatcher, db, _run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .expire(&InRound::for_tests(), later(3_600))
        .await
        .unwrap();
    assert_eq!(db.attempt(&attempt).await.unwrap().unwrap().status, None);
    handled_unstarted(&dispatcher, "w1", &[&attempt]);
    dispatcher
        .expire(&InRound::for_tests(), later(3_600))
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&attempt).await.unwrap().unwrap().status,
        Some(AttemptStatus::AssignmentExpired)
    );
}

#[tokio::test]
async fn a_worker_without_a_stream_is_given_no_task_until_it_registers_again() {
    // Grok's review of B240: given one, its assignment was dropped unrecorded, and its loss a
    // lease later ended the attempt `lost`, using a retry, though it never left the master.
    let (mut dispatcher, _db, _run_id) = with_run(dag(0)).await;
    dispatcher.worker_disconnected("w1");
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap()
            .len(),
        0
    );
    dispatcher
        .register("w1", "i1", &[], 2, later(1))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), later(1))
        .await
        .unwrap();
    assert_eq!(out.len(), 1, "assigned once it is back");
}

#[tokio::test]
async fn an_assignment_that_never_left_the_master_goes_back_without_a_retry() {
    // Grok's review of B240: no stream, or one full or closed, as it was sent.
    let (mut dispatcher, db, _run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher.arrivals.unsent("w1", &hold(&attempt));
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, later(61))
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&attempt).await.unwrap().unwrap().status,
        Some(AttemptStatus::AssignmentExpired)
    );
}

#[tokio::test]
async fn a_replaced_incarnation_loses_only_its_started_unreported_attempts() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let none = BTreeSet::new();
    dispatcher
        .started("w1", &started(&attempt), ts(NOW))
        .await
        .unwrap();
    let reported = BTreeSet::from([attempt.as_str()]);
    assert_eq!(
        dispatcher
            .incarnation_replaced("w1", &reported, ts(NOW))
            .await
            .unwrap(),
        0,
        "reported in the journal: kept"
    );
    assert_eq!(
        dispatcher
            .incarnation_replaced("w1", &none, ts(NOW))
            .await
            .unwrap(),
        1
    );
    // Decision 443 (B230): the old process may still run it until its lease (10 s here) is
    // over in master time.
    assert_eq!(
        dispatcher
            .end_replaced(&InRound::for_tests(), later(9))
            .await
            .unwrap(),
        0
    );
    assert_eq!(db.attempt(&attempt).await.unwrap().unwrap().status, None);
    assert_eq!(dispatcher.metrics.replaced_held.get(), 1, "held, and shown");
    assert_eq!(
        dispatcher
            .end_replaced(&InRound::for_tests(), later(10))
            .await
            .unwrap(),
        1
    );
    assert_eq!(dispatcher.metrics.replaced_held.get(), 0);
    let ended = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(ended.status, Some(AttemptStatus::Lost));
    let task = assignment(&out[0]).task_id.clone();
    let shown = db.task_attempts(&run_id, &id(&task)).await.unwrap();
    let summary: ErrorSummary =
        serde_json::from_str(shown[0].error_summary.as_deref().unwrap()).unwrap();
    assert_eq!(summary.exception, "WorkerRestarted");
    assert_eq!(
        summary.message,
        "worker `w1` restarted while the attempt ran (possibly out of memory)"
    );
}

#[tokio::test]
async fn a_replaced_incarnation_gives_back_what_it_surely_never_started_and_holds_the_rest() {
    // B240: the old stream's echo decides, before the new stream replaces it. One its worker
    // said it had handled with no start before goes back at once, no retry used; one not known
    // unstarted may run in the old process, its `Started` lost with the stream: held as a
    // started one (decision 443).
    let (mut dispatcher, db, _run_id) = with_run(dag_with_tasks(2)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let (known, unknown) = (
        assignment(&out[0]).attempt_id.clone(),
        assignment(&out[1]).attempt_id.clone(),
    );
    let stream = dispatcher.arrivals.new_stream("w1");
    dispatcher.arrivals.assigned("w1", stream, &hold(&known), 1);
    dispatcher
        .arrivals
        .assigned("w1", stream, &hold(&unknown), 2);
    dispatcher.arrivals.read("w1", stream, 1);
    let none = BTreeSet::new();
    let held = dispatcher
        .incarnation_replaced("w1", &none, ts(NOW))
        .await
        .unwrap();
    assert_eq!(held, 1, "the one not known unstarted");
    // Taken back by the next round (M5.2cB).
    dispatcher
        .prepare(&InRound::for_tests(), ts(NOW), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&known).await.unwrap().unwrap().status,
        Some(AttemptStatus::AssignmentExpired)
    );
    assert_eq!(db.attempt(&unknown).await.unwrap().unwrap().status, None);
    assert_eq!(
        dispatcher
            .end_replaced(&InRound::for_tests(), later(10))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        db.attempt(&unknown).await.unwrap().unwrap().status,
        Some(AttemptStatus::Lost)
    );
}

#[tokio::test]
async fn the_same_process_registering_again_gives_back_what_its_journal_lacks() {
    // B240: its journal holds every assignment it accepted; one not in it never started.
    // Found at the registration, taken back by the next round's `Prepare` (M5.2cB).
    let (mut dispatcher, db, _run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let none = BTreeSet::new();
    assert_eq!(
        dispatcher.unreported_unstarted("w1", &none).await.unwrap(),
        1
    );
    assert_eq!(db.attempt(&attempt).await.unwrap().unwrap().status, None);
    assert!(dispatcher.takes_back());
    dispatcher
        .prepare(&InRound::for_tests(), ts(NOW), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&attempt).await.unwrap().unwrap().status,
        Some(AttemptStatus::AssignmentExpired)
    );
    assert!(!dispatcher.takes_back());
}

async fn reason_of(db: &Database, run_id: &str, task: &str) -> Option<String> {
    db.run_instances(run_id)
        .await
        .unwrap()
        .into_iter()
        .find(|i| i.task_id == id(task))
        .and_then(|i| i.queued_reason)
}

#[tokio::test]
async fn a_round_writes_at_most_so_many_waiting_reasons() {
    // B18: a burst of runs left thousands of tasks waiting, and the round that first saw them
    // wrote every one's reason (580 in one round of stress scenario 1, about 2 s of it).
    let width = REASONS_PER_ROUND + 10;
    let tasks: Vec<Json> = (0..width)
        .map(|i| task(&format!("t{i:03}"), &json!({}), 0))
        .collect();
    let wide: Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1, "tasks": tasks, "edges": []
    }))
    .unwrap();
    let (mut dispatcher, db, _run_id) = with_run(wide).await;
    // No worker serves the tasks' queue: every one waits, with a reason.
    dispatcher
        .register("w1", "i2", &["large".to_owned()], 2, ts(NOW))
        .await
        .unwrap();
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    let with_reason = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM task_instances WHERE queued_reason IS NOT NULL",
        )
        .fetch_one(pool)
        .await
        .unwrap()
    };
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        with_reason().await,
        i64::try_from(REASONS_PER_ROUND).unwrap()
    );
    // The rest in the next round.
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(with_reason().await, i64::try_from(width).unwrap());
}

#[tokio::test]
async fn a_task_that_waits_says_why() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    dispatcher
        .register("w1", "i2", &["large".to_owned()], 2, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        reason_of(&db, &run_id, "extract").await.as_deref(),
        Some("no active worker serves queue `default`")
    );
    dispatcher
        .register("w2", "i1", &[], 0, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        reason_of(&db, &run_id, "extract").await.as_deref(),
        Some("waiting for a free slot on the workers serving queue `default`")
    );
    dispatcher
        .register("w2", "i2", &[], 1, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out[0].worker_id, "w2");
    assert_eq!(reason_of(&db, &run_id, "extract").await, None);
}

#[tokio::test]
async fn code_missing_everywhere_for_the_code_wait_makes_the_task_unschedulable() {
    let (dispatcher, db, run_id) = with_run(dag(0)).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    let missing = |a: &str| rejected(a, pb::RejectReason::DagFileMissing, "no team/sync.py");
    let mut at = 0;
    for (worker, expected) in [
        // w2 hasn't said so yet: it is asked next.
        ("w1", TaskInstanceState::Queued),
        // Both have, but not for the code wait yet.
        ("w2", TaskInstanceState::Queued),
        // Still missing everywhere, 70 s after the first: unschedulable.
        ("w1", TaskInstanceState::Unschedulable),
    ] {
        let out = dispatcher
            .step(&InRound::for_tests(), later(at))
            .await
            .unwrap();
        let attempt = out.iter().find(|o| o.worker_id == worker).map_or_else(
            || panic!("nothing for {worker} at {at} s: {out:?}"),
            |o| assignment(o).attempt_id.clone(),
        );
        dispatcher
            .rejected(&InRound::for_tests(), worker, &missing(&attempt), later(at))
            .await
            .unwrap();
        assert_eq!(
            state_of(&db, &run_id, "extract").await.0,
            expected,
            "{at} s"
        );
        at += 35;
    }
    let reason = reason_of(&db, &run_id, "extract").await.unwrap();
    assert_eq!(
        reason,
        "the code is missing on every eligible worker after 1 min \
         (w1: no team/sync.py; w2: no team/sync.py)"
    );
    assert!(matches!(
        dispatcher
            .retry_task(
                &InRound::for_tests(),
                &run_id,
                (&id("extract"), None),
                later(at)
            )
            .await
            .unwrap(),
        TaskRetry::Queued(_)
    ));
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Queued
    );
    assert_eq!(
        dispatcher
            .retry_task(
                &InRound::for_tests(),
                &run_id,
                (&id("extract"), None),
                later(at)
            )
            .await
            .unwrap(),
        TaskRetry::NotUnschedulable(TaskInstanceState::Queued)
    );
    assert_eq!(
        dispatcher
            .retry_task(
                &InRound::for_tests(),
                &run_id,
                (&id("load"), None),
                later(at)
            )
            .await
            .unwrap(),
        TaskRetry::NotUnschedulable(TaskInstanceState::Scheduled)
    );
}

/// `spark` at 1.0, as [`extension_dag`]'s task asks.
fn spark_offer() -> BTreeSet<(String, String)> {
    BTreeSet::from([("spark".to_owned(), "1.0".to_owned())])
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
                worker,
                &rejected(&attempt, *reason, detail),
                later(at),
            )
            .await
            .unwrap();
        states.push(state_of(db, run_id, "extract").await.0);
    }
    states
}

/// B284: a task every worker refused for its extension's service not ready, past the code
/// wait, is `unschedulable`; once a worker's heartbeat says that service is ready again, the
/// next round queues it again and gives it to that worker. Another extension back changes
/// nothing.
#[tokio::test]
async fn a_task_unschedulable_for_its_extensions_service_runs_once_a_service_is_back() {
    let (dispatcher, db, run_id) = with_run(extension_dag()).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_extensions("w2", spark_offer());
    for worker in ["w1", "w2"] {
        dispatcher.report_services(worker, BTreeMap::from([("spark".to_owned(), 0)]));
    }
    let off = pb::RejectReason::ExtensionNotReady;
    let why = "extension `spark`: its service is turned off";
    let states = refused_by(
        &mut dispatcher,
        &db,
        &run_id,
        &[("w1", off, why), ("w2", off, why), ("w1", off, why)],
    )
    .await;
    assert_eq!(
        states,
        [
            TaskInstanceState::Queued,
            TaskInstanceState::Queued,
            TaskInstanceState::Unschedulable
        ]
    );
    // Another extension back on w2, `spark` still where its refusal saw it: nothing.
    dispatcher.report_services(
        "w2",
        BTreeMap::from([("spark".to_owned(), 0), ("other".to_owned(), 3)]),
    );
    let out = dispatcher
        .step(&InRound::for_tests(), later(200))
        .await
        .unwrap();
    assert!(out.iter().all(|o| o.worker_id.is_empty()), "{out:?}");
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Unschedulable
    );
    // `spark` ready again on w2: queued again, and w2 asked first (w1's refusal still holds).
    dispatcher.report_services("w2", BTreeMap::from([("spark".to_owned(), 1)]));
    let out = dispatcher
        .step(&InRound::for_tests(), later(210))
        .await
        .unwrap();
    let given: Vec<&str> = out.iter().map(|o| o.worker_id.as_str()).collect();
    assert_eq!(given, ["w2"], "{out:?}");
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Running
    );
}

/// B285: a task every worker refused for missing code, past the code wait, is `unschedulable`;
/// once a worker reports new code of a root, the next round queues it again for that worker.
/// Its service back changes nothing for a code refusal.
#[tokio::test]
async fn a_task_unschedulable_for_missing_code_runs_once_a_worker_reports_new_code() {
    let (dispatcher, db, run_id) = with_run(dag(0)).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    for worker in ["w1", "w2"] {
        dispatcher.report_root(worker, "etl", "h1");
    }
    let missing = pb::RejectReason::DagFileMissing;
    let why = "no team/sync.py";
    let states = refused_by(
        &mut dispatcher,
        &db,
        &run_id,
        &[
            ("w1", missing, why),
            ("w2", missing, why),
            ("w1", missing, why),
        ],
    )
    .await;
    assert_eq!(states.last(), Some(&TaskInstanceState::Unschedulable));
    // The same code reported again, or a service back: nothing.
    dispatcher.report_root("w1", "etl", "h1");
    dispatcher.report_services("w1", BTreeMap::from([("spark".to_owned(), 1)]));
    let out = dispatcher
        .step(&InRound::for_tests(), later(200))
        .await
        .unwrap();
    assert!(out.iter().all(|o| o.worker_id.is_empty()), "{out:?}");
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Unschedulable
    );
    // New code on w1: queued again, and given to w1.
    dispatcher.report_root("w1", "etl", "h2");
    let out = dispatcher
        .step(&InRound::for_tests(), later(210))
        .await
        .unwrap();
    let given: Vec<&str> = out.iter().map(|o| o.worker_id.as_str()).collect();
    assert_eq!(given, ["w1"], "{out:?}");
}

/// A task every worker refused for a worker-specific reason stays `unschedulable` when a
/// worker is able again for code or a service: those answer only their own refusals.
#[tokio::test]
async fn a_task_every_worker_refused_for_itself_stays_unschedulable_when_one_is_able_again() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let states = refused_by(
        &mut dispatcher,
        &db,
        &run_id,
        &[(
            "w1",
            pb::RejectReason::InterpreterUndefined,
            "no python3.15",
        )],
    )
    .await;
    assert_eq!(states, [TaskInstanceState::Unschedulable]);
    dispatcher.report_root("w1", "etl", "h2");
    dispatcher.report_services("w1", BTreeMap::from([("spark".to_owned(), 1)]));
    dispatcher
        .step(&InRound::for_tests(), later(200))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Unschedulable
    );
}

/// `extract` made `unschedulable` by w1 and w2 refusing it for `spark`'s service, w1 twice
/// (agy's review of M5.2i13: the regressions below start from it).
async fn unschedulable_for_spark() -> (Dispatcher, Database, String) {
    let (dispatcher, db, run_id) = with_run(extension_dag()).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_extensions("w2", spark_offer());
    let off = pb::RejectReason::ExtensionNotReady;
    let why = "extension `spark`: its service is restarting";
    let states = refused_by(
        &mut dispatcher,
        &db,
        &run_id,
        &[("w1", off, why), ("w2", off, why), ("w1", off, why)],
    )
    .await;
    assert_eq!(states.last(), Some(&TaskInstanceState::Unschedulable));
    (dispatcher, db, run_id)
}

/// A service restarting between two heartbeats, never seen not ready in one: a count past the
/// refusal's answers it all the same (its state, not a change of it).
#[tokio::test]
async fn a_service_refusal_never_seen_in_a_heartbeat_is_answered_by_the_next_one() {
    let (mut dispatcher, db, run_id) = unschedulable_for_spark().await;
    dispatcher.report_services("w1", BTreeMap::from([("spark".to_owned(), 1)]));
    let out = dispatcher
        .step(&InRound::for_tests(), later(110))
        .await
        .unwrap();
    let given: Vec<&str> = out.iter().map(|o| o.worker_id.as_str()).collect();
    assert_eq!(given, ["w1"], "{out:?}");
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Running
    );
}

/// A heartbeat with the count its refusal saw answers nothing, whenever it is handled (one sent
/// before the refusal, handled after it: agy's review).
#[tokio::test]
async fn a_count_the_refusal_saw_answers_nothing() {
    let (mut dispatcher, db, run_id) = unschedulable_for_spark().await;
    dispatcher.report_services("w1", BTreeMap::from([("spark".to_owned(), 0)]));
    dispatcher
        .step(&InRound::for_tests(), later(110))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Unschedulable
    );
}

/// The queue's write failing, the refusals answered are still there for the next round: the
/// task is queued once the database works again.
#[tokio::test]
async fn a_failed_requeue_leaves_the_refusals_for_the_next_round() {
    let (mut dispatcher, db, run_id) = unschedulable_for_spark().await;
    dispatcher.report_services("w1", BTreeMap::from([("spark".to_owned(), 1)]));
    db.fail_write(1);
    assert!(
        dispatcher
            .step(&InRound::for_tests(), later(110))
            .await
            .is_err()
    );
    db.fail_write(0);
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Unschedulable
    );
    let out = dispatcher
        .step(&InRound::for_tests(), later(120))
        .await
        .unwrap();
    let given: Vec<&str> = out.iter().map(|o| o.worker_id.as_str()).collect();
    assert_eq!(given, ["w1"], "{out:?}");
}

/// Queued again, the task's code wait starts over: one refusal at once doesn't make it
/// `unschedulable` again.
#[tokio::test]
async fn a_task_queued_again_waits_the_code_wait_anew() {
    let (mut dispatcher, db, run_id) = unschedulable_for_spark().await;
    dispatcher.report_services("w1", BTreeMap::from([("spark".to_owned(), 1)]));
    let out = dispatcher
        .step(&InRound::for_tests(), later(110))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let off = pb::RejectReason::ExtensionNotReady;
    dispatcher
        .rejected(
            &InRound::for_tests(),
            "w1",
            &rejected(
                &attempt,
                off,
                "extension `spark`: its service is restarting",
            ),
            later(115),
        )
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Queued
    );
}

/// A worker that refused the task for missing code, then for itself: its new code answers
/// nothing, the task stays `unschedulable` (queued, it would wait for good).
#[tokio::test]
async fn a_worker_that_refused_for_itself_too_is_never_answered_by_new_code() {
    let (dispatcher, db, run_id) = with_run(dag(0)).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    let states = refused_by(
        &mut dispatcher,
        &db,
        &run_id,
        &[
            ("w1", pb::RejectReason::DagFileMissing, "no team/sync.py"),
            (
                "w1",
                pb::RejectReason::InterpreterUndefined,
                "no python3.15",
            ),
        ],
    )
    .await;
    assert_eq!(states.last(), Some(&TaskInstanceState::Unschedulable));
    dispatcher.report_root("w1", "etl", "h2");
    dispatcher
        .step(&InRound::for_tests(), later(200))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Unschedulable
    );
}

/// A worker reconnecting (the same incarnation) reports the same code again: not new code.
#[tokio::test]
async fn a_reconnect_reporting_the_same_code_answers_nothing() {
    let (dispatcher, db, run_id) = with_run(dag(0)).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    dispatcher.report_root("w1", "etl", "h1");
    let missing = pb::RejectReason::DagFileMissing;
    let states = refused_by(
        &mut dispatcher,
        &db,
        &run_id,
        &[
            ("w1", missing, "no team/sync.py"),
            ("w1", missing, "no team/sync.py"),
            ("w1", missing, "no team/sync.py"),
        ],
    )
    .await;
    assert_eq!(states.last(), Some(&TaskInstanceState::Unschedulable));
    dispatcher
        .register("w1", "i1", &[], 2, later(150))
        .await
        .unwrap();
    dispatcher.report_root("w1", "etl", "h1");
    dispatcher
        .step(&InRound::for_tests(), later(160))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Unschedulable
    );
}

/// A new incarnation's registration whose re-queue fails changes nothing: registering again,
/// the worker is new still, and its `unschedulable` tasks are queued (agy's review of M5.2i13).
#[tokio::test]
async fn a_registration_whose_requeue_fails_queues_them_when_retried() {
    let (dispatcher, db, run_id) = with_run(dag(0)).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    let missing = pb::RejectReason::DagFileMissing;
    let why = "no team/sync.py";
    let states = refused_by(
        &mut dispatcher,
        &db,
        &run_id,
        &[
            ("w1", missing, why),
            ("w1", missing, why),
            ("w1", missing, why),
        ],
    )
    .await;
    assert_eq!(states.last(), Some(&TaskInstanceState::Unschedulable));
    db.fail_write(1);
    assert!(
        dispatcher
            .register("w1", "i2", &[], 2, later(150))
            .await
            .is_err()
    );
    db.fail_write(0);
    dispatcher
        .register("w1", "i2", &[], 2, later(151))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Queued
    );
}

/// New code reported, then rolled back with its message ([`Dispatcher::restore`]): nothing is
/// answered; reported again, it is.
#[tokio::test]
async fn new_code_rolled_back_answers_nothing_until_reported_again() {
    let (dispatcher, db, run_id) = with_run(dag(0)).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    dispatcher.report_root("w1", "etl", "h1");
    let missing = pb::RejectReason::DagFileMissing;
    let why = "no team/sync.py";
    refused_by(
        &mut dispatcher,
        &db,
        &run_id,
        &[
            ("w1", missing, why),
            ("w1", missing, why),
            ("w1", missing, why),
        ],
    )
    .await;
    let memory = dispatcher.memory();
    dispatcher.report_root("w1", "etl", "h2");
    dispatcher.restore(memory);
    dispatcher
        .step(&InRound::for_tests(), later(150))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Unschedulable
    );
    dispatcher.report_root("w1", "etl", "h2");
    let out = dispatcher
        .step(&InRound::for_tests(), later(160))
        .await
        .unwrap();
    let given: Vec<&str> = out.iter().map(|o| o.worker_id.as_str()).collect();
    assert_eq!(given, ["w1"], "{out:?}");
}

/// A worker refusing for its service, then for itself: its service ready again answers
/// nothing (the code case is above).
#[tokio::test]
async fn a_worker_that_refused_for_itself_after_its_service_is_never_answered() {
    let (dispatcher, db, run_id) = with_run(extension_dag()).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    let states = refused_by(
        &mut dispatcher,
        &db,
        &run_id,
        &[
            (
                "w1",
                pb::RejectReason::ExtensionNotReady,
                "extension `spark`: starting",
            ),
            (
                "w1",
                pb::RejectReason::InterpreterUndefined,
                "no python3.15",
            ),
        ],
    )
    .await;
    assert_eq!(states.last(), Some(&TaskInstanceState::Unschedulable));
    dispatcher.report_services("w1", BTreeMap::from([("spark".to_owned(), 1)]));
    dispatcher
        .step(&InRound::for_tests(), later(200))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Unschedulable
    );
}

/// A refusal carries the count it saw: the same count answers nothing, one past it does.
#[tokio::test]
async fn a_refusal_is_answered_only_past_the_count_it_carried() {
    let (dispatcher, db, run_id) = with_run(extension_dag()).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(0));
    let out = dispatcher
        .step(&InRound::for_tests(), later(0))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let mut refusal = rejected(
        &attempt,
        pb::RejectReason::ExtensionNotReady,
        "extension `spark`: its service is restarting",
    );
    refusal.service_readies = 3;
    dispatcher
        .rejected(&InRound::for_tests(), "w1", &refusal, later(1))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Unschedulable
    );
    dispatcher.report_services("w1", BTreeMap::from([("spark".to_owned(), 3)]));
    dispatcher
        .step(&InRound::for_tests(), later(10))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Unschedulable
    );
    dispatcher.report_services("w1", BTreeMap::from([("spark".to_owned(), 4)]));
    let out = dispatcher
        .step(&InRound::for_tests(), later(20))
        .await
        .unwrap();
    let given: Vec<&str> = out.iter().map(|o| o.worker_id.as_str()).collect();
    assert_eq!(given, ["w1"], "{out:?}");
}

/// A worker not eligible when the others refused (on older code), reporting the new code, never
/// refused the task: it is queued again for it (agy's review of M5.2i13).
#[tokio::test]
async fn a_worker_reaching_the_code_after_the_refusals_gets_the_task() {
    let (dispatcher, db, run_id) = with_run(dag(0)).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_current_code("etl", &BTreeSet::from(["h2".to_owned()]), None);
    dispatcher.report_root("w1", "etl", "h2");
    dispatcher.report_root("w2", "etl", "h1");
    let missing = pb::RejectReason::DagFileMissing;
    let why = "no team/sync.py";
    let states = refused_by(
        &mut dispatcher,
        &db,
        &run_id,
        &[
            ("w1", missing, why),
            ("w1", missing, why),
            ("w1", missing, why),
        ],
    )
    .await;
    assert_eq!(states.last(), Some(&TaskInstanceState::Unschedulable));
    dispatcher.report_root("w2", "etl", "h2");
    let out = dispatcher
        .step(&InRound::for_tests(), later(200))
        .await
        .unwrap();
    let given: Vec<&str> = out.iter().map(|o| o.worker_id.as_str()).collect();
    assert_eq!(given, ["w2"], "{out:?}");
}

/// New code on a worker that may not run the task (another queue, or drained) answers
/// nothing: it stays `unschedulable` (agy's review of M5.2i13).
#[tokio::test]
async fn new_code_on_a_worker_not_eligible_answers_nothing() {
    for drained in [false, true] {
        let (dispatcher, db, run_id) = with_run(dag(0)).await;
        let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
        let queues: &[String] = if drained { &[] } else { &["other".to_owned()] };
        dispatcher
            .register("w2", "i1", queues, 1, ts(NOW))
            .await
            .unwrap();
        if drained {
            dispatcher.set_drained("w2");
        }
        dispatcher.set_current_code("etl", &BTreeSet::from(["h2".to_owned()]), None);
        dispatcher.report_root("w1", "etl", "h2");
        dispatcher.report_root("w2", "etl", "h1");
        let missing = pb::RejectReason::DagFileMissing;
        let why = "no team/sync.py";
        let states = refused_by(
            &mut dispatcher,
            &db,
            &run_id,
            &[
                ("w1", missing, why),
                ("w1", missing, why),
                ("w1", missing, why),
            ],
        )
        .await;
        assert_eq!(states.last(), Some(&TaskInstanceState::Unschedulable));
        dispatcher.report_root("w2", "etl", "h2");
        dispatcher
            .step(&InRound::for_tests(), later(200))
            .await
            .unwrap();
        assert_eq!(
            state_of(&db, &run_id, "extract").await.0,
            TaskInstanceState::Unschedulable,
            "drained: {drained}"
        );
    }
}

/// A refusal heard after the worker's count already passed it (the heartbeat first) is
/// answered at the next round all the same.
#[tokio::test]
async fn a_refusal_behind_the_count_already_heard_is_answered() {
    let (dispatcher, db, run_id) = with_run(extension_dag()).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(0));
    dispatcher.report_services("w1", BTreeMap::from([("spark".to_owned(), 2)]));
    let out = dispatcher
        .step(&InRound::for_tests(), later(0))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let mut refusal = rejected(
        &attempt,
        pb::RejectReason::ExtensionNotReady,
        "extension `spark`: its service is restarting",
    );
    refusal.service_readies = 1;
    dispatcher
        .rejected(&InRound::for_tests(), "w1", &refusal, later(2))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Unschedulable
    );
    let out = dispatcher
        .step(&InRound::for_tests(), later(3))
        .await
        .unwrap();
    let given: Vec<&str> = out.iter().map(|o| o.worker_id.as_str()).collect();
    assert_eq!(given, ["w1"], "{out:?}");
}

/// Master time that doesn't move, whatever the wall clock says.
fn master_still(_now: Timestamp) -> Timestamp {
    ts(NOW)
}

/// The code wait runs on master time (B228): the wall clock moving 70 s while master time
/// doesn't, the task waits on.
#[tokio::test]
async fn the_code_wait_runs_on_master_time() {
    let (dispatcher, db, run_id) = with_run(dag(0)).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    dispatcher.set_steady(master_still);
    let missing = pb::RejectReason::DagFileMissing;
    let why = "no team/sync.py";
    let states = refused_by(
        &mut dispatcher,
        &db,
        &run_id,
        &[
            ("w1", missing, why),
            ("w1", missing, why),
            ("w1", missing, why),
        ],
    )
    .await;
    assert_eq!(states.last(), Some(&TaskInstanceState::Queued));
}

/// B287: a task every eligible worker refused for itself, then a worker on older code then
/// reaching the code: it gets the task.
#[tokio::test]
async fn a_worker_reaching_the_code_gets_a_task_the_others_refused_for_themselves() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_current_code("etl", &BTreeSet::from(["h2".to_owned()]), None);
    dispatcher.report_root("w1", "etl", "h2");
    dispatcher.report_root("w2", "etl", "h1");
    let states = refused_by(
        &mut dispatcher,
        &db,
        &run_id,
        &[(
            "w1",
            pb::RejectReason::InterpreterUndefined,
            "no python3.15",
        )],
    )
    .await;
    assert_eq!(states, [TaskInstanceState::Unschedulable]);
    dispatcher.report_root("w2", "etl", "h2");
    let out = dispatcher
        .step(&InRound::for_tests(), later(100))
        .await
        .unwrap();
    let given: Vec<&str> = out.iter().map(|o| o.worker_id.as_str()).collect();
    assert_eq!(given, ["w2"], "{out:?}");
}

/// B286: a cancelled run's refusals are dropped within a minute, whatever else changes.
#[tokio::test]
async fn a_cancelled_runs_refusals_are_dropped() {
    let (dispatcher, db, run_id) = with_run(dag(0)).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    let missing = pb::RejectReason::DagFileMissing;
    refused_by(
        &mut dispatcher,
        &db,
        &run_id,
        &[("w1", missing, "no team/sync.py")],
    )
    .await;
    assert_eq!(dispatcher.refusals_kept(), 1);
    dispatcher
        .cancel_run(&InRound::for_tests(), &run_id, later(10))
        .await
        .unwrap();
    dispatcher
        .step(&InRound::for_tests(), later(20))
        .await
        .unwrap();
    assert_eq!(dispatcher.refusals_kept(), 1, "within the minute: kept");
    dispatcher
        .step(&InRound::for_tests(), later(90))
        .await
        .unwrap();
    assert_eq!(dispatcher.refusals_kept(), 0);
}

/// agy's review of M5.2k: a refused task that started elsewhere kept its wants, offered again
/// to each worker reporting new code while it ran.
#[tokio::test]
async fn a_refused_task_started_elsewhere_keeps_nothing_of_its_refusals() {
    let (dispatcher, db, run_id) = with_run(dag(0)).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    refused_by(
        &mut dispatcher,
        &db,
        &run_id,
        &[(
            "w1",
            pb::RejectReason::InterpreterUndefined,
            "no python3.15",
        )],
    )
    .await;
    assert_eq!(dispatcher.refusals_kept(), 1);
    dispatcher
        .register("w2", "i2", &[], 2, ts(NOW))
        .await
        .unwrap();
    dispatcher.report_root("w2", "etl", "h1");
    let out = dispatcher
        .step(&InRound::for_tests(), later(5))
        .await
        .unwrap();
    let assigned = out
        .iter()
        .find_map(|o| match &o.message.message {
            Some(Message::AssignTask(a)) if o.worker_id == "w2" => Some(a.attempt_id.clone()),
            _ => None,
        })
        .expect("given to w2");
    dispatcher
        .started("w2", &started(&assigned), later(6))
        .await
        .unwrap();
    assert_eq!(
        dispatcher.refusals_kept(),
        0,
        "started: its refusals and wants gone"
    );
}

#[tokio::test]
async fn retrying_needs_a_known_task_of_an_unfinished_run() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    assert_eq!(
        dispatcher
            .retry_task(
                &InRound::for_tests(),
                &run_id,
                (&id("extract"), None),
                ts(NOW)
            )
            .await
            .unwrap(),
        TaskRetry::RunQueued,
        "no instances yet"
    );
    assert!(matches!(
        dispatcher
            .retry_task(
                &InRound::for_tests(),
                &run_id,
                (&id("ghost"), None),
                ts(NOW)
            )
            .await,
        Err(DispatchError::Execution(ExecutionError::UnknownTask { .. }))
    ));
    assert!(matches!(
        dispatcher
            .retry_task(
                &InRound::for_tests(),
                "0190a3e5-0000-7000-8000-000000000000",
                (&id("extract"), None),
                ts(NOW)
            )
            .await,
        Err(DispatchError::Execution(ExecutionError::UnknownRun(_)))
    ));
    db.finish_run(&run_id, RunState::Failed, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .retry_task(
                &InRound::for_tests(),
                &run_id,
                (&id("extract"), None),
                ts(NOW)
            )
            .await
            .unwrap(),
        TaskRetry::RunFinished(RunState::Failed)
    );
}

#[tokio::test]
async fn a_running_task_is_cancelled_through_its_worker() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let (cancelled, out) = dispatcher
        .cancel_task(
            &InRound::for_tests(),
            &run_id,
            (&id("extract"), None),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(cancelled, TaskCancel::Stopping);
    assert_eq!(cancelled_attempt(&out[0]), attempt);
    let done = finished(&attempt, pb::AttemptStatus::Cancelled, &json!(null));
    dispatcher
        .finished(&InRound::for_tests(), "w1", &done, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        db.run_tasks(&run_id).await.unwrap().unwrap().state,
        RunState::Cancelled
    );
    let (cancelled, out) = dispatcher
        .cancel_task(&InRound::for_tests(), &run_id, (&id("load"), None), ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        (cancelled, out.len()),
        (TaskCancel::RunFinished(RunState::Cancelled), 0)
    );
}

#[tokio::test]
async fn a_mapped_task_cancelled_as_a_whole_stops_its_running_instances() {
    let mut fetch = task("fetch", &json!({}), 0);
    fetch["expand"] = json!({"product": [{"name": "n", "value": {"literal": [1, 2]}}]});
    let mapped: Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1, "tasks": [fetch], "edges": []
    }))
    .unwrap();
    // -1, the whole task as the API lists it, is the same as no instance (both stopped).
    for whole in [None, Some(-1)] {
        let (mut dispatcher, _, run_id) = with_run(mapped.clone()).await;
        let out = dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap();
        let mut attempts: Vec<String> = out
            .iter()
            .map(|o| assignment(o).attempt_id.clone())
            .collect();
        assert_eq!(attempts.len(), 2);
        let (cancelled, out) = dispatcher
            .cancel_task(
                &InRound::for_tests(),
                &run_id,
                (&id("fetch"), whole),
                ts(NOW),
            )
            .await
            .unwrap();
        assert_eq!(cancelled, TaskCancel::Stopping, "{whole:?}");
        let mut stopped: Vec<String> = out
            .iter()
            .map(|o| cancelled_attempt(o).to_owned())
            .collect();
        attempts.sort();
        stopped.sort();
        assert_eq!(stopped, attempts, "{whole:?}");
    }
}

#[tokio::test]
async fn an_expand_kwargs_element_that_isnt_a_dict_fails_its_instance_unretried() {
    let mut nums = task("nums", &json!({}), 0);
    nums["expand"] = json!({"product": [{"name": "n", "value": {"literal": [1, 2]}}]});
    // `load.expand_kwargs(nums)`: a lane over `nums`'s instances, retries left.
    let mut load = task("load", &json!({}), 3);
    load["expand"] = json!({"kwargs": {"ref": {"kind": "output", "task": "nums"}}});
    let lanes: Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1, "tasks": [nums, load],
        "edges": [{"from": "nums", "to": "load", "kind": "data"}]
    }))
    .unwrap();
    let (mut dispatcher, db, run_id) = with_run(lanes).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    // `nums[0]` returns a number, `nums[1]` a dict of arguments; `load[0]` is assigned first.
    for (assigned, value) in out.iter().zip([json!(1), json!({"n": 2})]) {
        let attempt = assignment(assigned);
        assert_eq!(attempt.task_id, "nums");
        dispatcher
            .started("w1", &started(&attempt.attempt_id), ts(NOW))
            .await
            .unwrap();
        let done = finished(&attempt.attempt_id, pb::AttemptStatus::Success, &value);
        dispatcher
            .finished(&InRound::for_tests(), "w1", &done, ts(NOW))
            .await
            .unwrap();
    }
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    // `load[0]` is never sent; its failure fails `load` at once, so `load[1]` isn't either.
    assert!(out.is_empty(), "{out:?}");
    // `load[0]` failed without a try on a worker and isn't retried: it would fail again.
    let attempts = db.instance_attempts(&run_id, &id("load"), 0).await.unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].error_kind.as_deref(), Some("input_mismatch"));
    let summary = attempts[0].error_summary.as_deref().unwrap_or_default();
    assert!(
        summary.contains("element 0 of `nums` isn't a dict of arguments"),
        "{summary}"
    );
    let load: Vec<_> = db
        .run_tasks(&run_id)
        .await
        .unwrap()
        .unwrap()
        .instances
        .iter()
        .filter(|i| i.task_id == id("load"))
        .map(|i| (i.map_index, i.state))
        .collect();
    let s = TaskInstanceState::Failed;
    assert_eq!(load, [(-1, s), (0, s), (1, TaskInstanceState::Cancelled)]);
}

#[tokio::test]
async fn a_rejected_assignment_of_a_task_being_cancelled_cancels_it() {
    for whole_run in [false, true] {
        let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
        let out = dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap();
        let attempt = assignment(&out[0]).attempt_id.clone();
        if whole_run {
            dispatcher
                .cancel_run(&InRound::for_tests(), &run_id, ts(NOW))
                .await
                .unwrap();
        } else {
            dispatcher
                .cancel_task(
                    &InRound::for_tests(),
                    &run_id,
                    (&id("extract"), None),
                    ts(NOW),
                )
                .await
                .unwrap();
        }
        let busy = rejected(&attempt, pb::RejectReason::NoFreeSlot, "no free slot");
        dispatcher
            .rejected(&InRound::for_tests(), "w1", &busy, ts(NOW))
            .await
            .unwrap();
        assert_eq!(
            state_of(&db, &run_id, "extract").await,
            (TaskInstanceState::Cancelled, 0),
            "never a try (whole run: {whole_run})"
        );
        assert_eq!(
            db.run_tasks(&run_id).await.unwrap().unwrap().state,
            RunState::Cancelled,
            "B5: the run isn't left running (whole run: {whole_run})"
        );
    }
}

#[tokio::test]
async fn worker_specific_and_code_rejections_together_make_the_task_unschedulable() {
    let (dispatcher, db, run_id) = with_run(dag(0)).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    let mut at = 0;
    for (worker, reason, expected) in [
        (
            "w1",
            pb::RejectReason::InterpreterUndefined,
            TaskInstanceState::Queued,
        ),
        (
            "w2",
            pb::RejectReason::DagFileMissing,
            TaskInstanceState::Queued,
        ),
        (
            "w2",
            pb::RejectReason::DagFileMissing,
            TaskInstanceState::Queued,
        ),
        (
            "w2",
            pb::RejectReason::DagFileMissing,
            TaskInstanceState::Unschedulable,
        ),
    ] {
        let out = dispatcher
            .step(&InRound::for_tests(), later(at))
            .await
            .unwrap();
        assert_eq!(out[0].worker_id, worker, "{at} s");
        let attempt = assignment(&out[0]).attempt_id.clone();
        dispatcher
            .rejected(
                &InRound::for_tests(),
                worker,
                &rejected(&attempt, reason, "no"),
                later(at),
            )
            .await
            .unwrap();
        assert_eq!(
            state_of(&db, &run_id, "extract").await.0,
            expected,
            "{at} s"
        );
        at += 35;
    }
    assert_eq!(
        reason_of(&db, &run_id, "extract").await.as_deref(),
        Some("every eligible worker rejected it (w1: no; w2: no)")
    );
}

#[tokio::test]
async fn a_task_that_started_somewhere_forgets_who_rejected_it() {
    let (dispatcher, db, run_id) = with_run(dag(1)).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    let missing = |a: &str| rejected(a, pb::RejectReason::DagFileMissing, "no team/sync.py");
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let first = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .rejected(&InRound::for_tests(), "w1", &missing(&first), ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), later(35))
        .await
        .unwrap();
    let second = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&second), later(35))
        .await
        .unwrap();
    let failed = finished(&second, pb::AttemptStatus::Failed, &json!(null));
    dispatcher
        .finished(&InRound::for_tests(), "w1", &failed, later(36))
        .await
        .unwrap();
    // The retry, long after the first rejection, meets missing code again: a fresh wait.
    let out = dispatcher
        .step(&InRound::for_tests(), later(600))
        .await
        .unwrap();
    let third = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .rejected(&InRound::for_tests(), "w1", &missing(&third), later(600))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Queued
    );
}

#[tokio::test]
async fn a_task_every_remaining_worker_rejected_says_so() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let no_venv = rejected(&attempt, pb::RejectReason::InterpreterUndefined, "no venv");
    dispatcher
        .rejected(&InRound::for_tests(), "w1", &no_venv, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .worker_lost(&InRound::for_tests(), "w2", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        reason_of(&db, &run_id, "extract").await.as_deref(),
        Some("every active worker serving queue `default` rejected it")
    );
}

#[tokio::test]
async fn only_workers_with_the_newest_code_get_the_task_and_are_told_its_hash() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    dispatcher.report_root("w1", "etl", "h1");
    dispatcher.set_current_code("etl", &BTreeSet::from(["h2".to_owned()]), None);
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        reason_of(&db, &run_id, "extract").await.as_deref(),
        Some("waiting for workers serving queue `default` to have the newest code of root `etl`")
    );
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher.report_root("w2", "etl", "h2");
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out[0].worker_id, "w2");
    assert_eq!(assignment(&out[0]).expected_code_hash, "h2");
}

#[tokio::test]
async fn a_worker_older_than_the_parse_doesnt_get_the_task() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    dispatcher.set_worker_version("w1", Some(SchedrVersion::new(0, 9)));
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        reason_of(&db, &run_id, "extract").await.as_deref(),
        Some("no worker with schedr ≥ 1.0 serves queue `default`")
    );
    dispatcher.set_worker_version("w1", Some(SchedrVersion::new(1, 0)));
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        assignment(&out[0]).expected_code_hash,
        "",
        "no check while the master knows no current code"
    );
}

#[tokio::test]
async fn the_current_codes_version_counts_too() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    dispatcher.set_worker_version("w1", Some(SchedrVersion::new(1, 0)));
    dispatcher.report_root("w1", "etl", "h2");
    dispatcher.set_current_code(
        "etl",
        &BTreeSet::from(["h2".to_owned()]),
        Some(SchedrVersion::new(1, 1)),
    );
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        reason_of(&db, &run_id, "extract").await.as_deref(),
        Some("no worker with schedr ≥ 1.1 serves queue `default`")
    );
}

#[tokio::test]
async fn no_eligible_worker_left_isnt_everyone_rejecting_it() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    dispatcher.report_root("w1", "etl", "h1");
    dispatcher.set_current_code("etl", &BTreeSet::from(["h1".to_owned()]), None);
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    // Meanwhile newer code is current, which w1 hasn't synced: nobody is eligible.
    dispatcher.set_current_code("etl", &BTreeSet::from(["h2".to_owned()]), None);
    let no_venv = rejected(&attempt, pb::RejectReason::InterpreterUndefined, "no venv");
    dispatcher
        .rejected(&InRound::for_tests(), "w1", &no_venv, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Queued
    );
}

/// Stores a newer version of DAG `sync` (from parse `h9`) defined as `dag`.
async fn redefine(db: &Database, dag: Dag) {
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "h9",
            schedr_version: "1.0.0",
            worker_id: "w1",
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
        .finished(&InRound::for_tests(), "w1", &failed, ts(NOW))
        .await
        .unwrap();
    db.task_attempts(&run_id, &id("extract")).await.unwrap()[0]
        .error_summary
        .as_deref()
        .map(|s| serde_json::from_str(s).unwrap())
}

#[tokio::test]
async fn a_task_or_file_gone_since_the_run_started_is_explained() {
    let not_found =
        r#"{"exception": "TaskSetupError", "message": "no task `extract`", "traceback": ""}"#;
    let removed = async |db: &Database| {
        let mut newer = dag(0);
        newer.tasks.retain(|t| t.id.as_str() == "load");
        newer.edges.clear();
        redefine(db, newer).await;
    };
    let summary = gone_after(removed, "task_not_found", Some(not_found))
        .await
        .unwrap();
    assert_eq!(
        (summary.exception.as_str(), summary.message.as_str()),
        (
            "TaskSetupError",
            "task `extract` was removed from DAG `sync` (`etl:team/sync.py`) after this run \
             started: no task `extract`"
        )
    );

    let moved = async |db: &Database| {
        let mut newer = dag(0);
        newer.location.path = "team/other.py".to_owned();
        redefine(db, newer).await;
    };
    let summary = gone_after(moved, "dag_file_missing", None).await.unwrap();
    assert_eq!(
        (summary.exception.as_str(), summary.message.as_str()),
        (
            "CodeChanged",
            "DAG `sync` moved from `etl:team/sync.py` to `etl:team/other.py` after this run \
             started"
        )
    );

    let dropped = async |db: &Database| {
        let gone = DagChange::Remove {
            dag_id: DagId::new("sync").unwrap(),
        };
        db.apply_dag_changes(&[gone], ts(NOW)).await.unwrap();
    };
    let summary = gone_after(dropped, "dag_file_missing", None).await.unwrap();
    assert_eq!(
        summary.message,
        "DAG `sync` was removed from `etl:team/sync.py` after this run started"
    );

    let unchanged = async |_: &Database| {};
    assert_eq!(gone_after(unchanged, "task_not_found", None).await, None);
    let other_failure = async |db: &Database| redefine(db, dag(0)).await;
    assert_eq!(gone_after(other_failure, "import_failed", None).await, None);
}

#[tokio::test]
async fn a_removed_dags_tasks_not_started_are_cancelled() {
    // B192: its runs finish only what they started; a task queued (or ready later) is
    // cancelled, never assigned to a worker still on its code.
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let gone = DagChange::Remove {
        dag_id: DagId::new("sync").unwrap(),
    };
    db.apply_dag_changes(&[gone], ts(NOW)).await.unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert!(
        !out.iter().any(|o| matches!(
            o.message.message,
            Some(pb::master_message::Message::AssignTask(_))
        )),
        "{out:?}"
    );
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Cancelled
    );
}

#[tokio::test]
async fn a_removed_dags_running_task_finishes_and_nothing_after_it_starts() {
    // Codex's review of B192: only ready tasks were cancelled, so a scheduled downstream task
    // outlived the removal and ran once the DAG came back; the running one isn't stopped.
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let extract = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&extract), ts(NOW))
        .await
        .unwrap();
    let gone = DagChange::Remove {
        dag_id: DagId::new("sync").unwrap(),
    };
    db.apply_dag_changes(&[gone], ts(NOW)).await.unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), later(1))
        .await
        .unwrap();
    assert!(out.is_empty(), "nothing assigned, nothing stopped: {out:?}");
    assert_eq!(
        state_of(&db, &run_id, "load").await.0,
        TaskInstanceState::Cancelled
    );
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Running
    );
    redefine(&db, dag(0)).await;
    dispatcher
        .finished(
            &InRound::for_tests(),
            "w1",
            &finished(&extract, pb::AttemptStatus::Success, &json!([1])),
            later(2),
        )
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), later(3))
        .await
        .unwrap();
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Success
    );
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    assert_eq!(run.state, RunState::Cancelled);
}

#[tokio::test]
async fn a_removed_dags_assignment_not_started_is_cancelled() {
    // Codex's review of B192: an assignment whose `Started` hadn't come was left running, so
    // the worker could still start it after the removal.
    let (mut dispatcher, db, _run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let extract = assignment(&out[0]).attempt_id.clone();
    let gone = DagChange::Remove {
        dag_id: DagId::new("sync").unwrap(),
    };
    db.apply_dag_changes(&[gone], ts(NOW)).await.unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), later(1))
        .await
        .unwrap();
    let cancels: Vec<&str> = out
        .iter()
        .filter_map(|o| match &o.message.message {
            Some(Message::CancelAttempt(c)) => Some(c.attempt_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(cancels, [extract.as_str()], "{out:?}");
    assert!(
        dispatcher
            .step(&InRound::for_tests(), later(2))
            .await
            .unwrap()
            .is_empty(),
        "asked once"
    );
}

#[tokio::test]
async fn a_dag_in_an_id_conflict_keeps_its_tasks_queued_until_it_is_resolved() {
    // B193 (decision 107): no task of it is assigned while two places define it; once one
    // does again, they are.
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let conflict = DagChange::Conflict {
        dag_id: DagId::new("sync").unwrap(),
        places: Vec::new(),
        pause: false,
    };
    db.apply_dag_changes(&[conflict], ts(NOW)).await.unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Queued
    );
    assert_eq!(
        reason_of(&db, &run_id, "extract").await.as_deref(),
        Some(DAG_IN_CONFLICT)
    );
    redefine(&db, dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(1))
        .await
        .unwrap();
    assert_eq!(assignment(&out[0]).task_id, "extract");
}

#[tokio::test]
async fn a_worker_on_newer_code_whose_parse_is_on_its_way_gets_the_task() {
    let (mut dispatcher, _db, _run_id) = with_run(dag(0)).await;
    dispatcher.report_root("w1", "etl", "h3");
    let accepted = BTreeSet::from(["h2".to_owned(), "h3".to_owned()]);
    dispatcher.set_current_code("etl", &accepted, None);
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        assignment(&out[0]).expected_code_hash,
        "h3",
        "it checks the hash it reported"
    );
}

#[tokio::test]
async fn resuming_a_worker_gives_unschedulable_tasks_another_chance() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let no_venv = rejected(&attempt, pb::RejectReason::InterpreterUndefined, "no venv");
    dispatcher
        .rejected(&InRound::for_tests(), "w1", &no_venv, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Unschedulable
    );
    dispatcher.drain("w1");
    dispatcher.resume("w1", ts(NOW)).await.unwrap();
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Queued
    );
}

#[tokio::test]
async fn a_queue_whose_workers_are_drained_says_so() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    dispatcher.drain("w1");
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        reason_of(&db, &run_id, "extract").await.as_deref(),
        Some("the workers serving queue `default` are drained (`schedr workers resume`)")
    );
}

#[tokio::test]
async fn memory_put_back_undoes_what_changed_since() {
    let (mut dispatcher, _db, _run_id) = with_run(dag(0)).await;
    let before = dispatcher.memory();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(dispatcher.workers().get("w1").unwrap().free_slots(), 1);
    dispatcher.restore(before);
    assert_eq!(dispatcher.workers().get("w1").unwrap().free_slots(), 2);
}

#[tokio::test]
async fn a_round_assigns_and_takes_back_at_most_so_many_the_rest_in_the_next() {
    // B18: a burst made a round of assignments, and after an outage of expiries, as long as
    // there were tasks and slots.
    let width = ASSIGNMENTS_PER_ROUND + 5;
    let (mut dispatcher, db, _run_id) = with_run(dag_with_tasks(width)).await;
    dispatcher
        .register("w1", "i1", &[], u32::try_from(width * 2).unwrap(), ts(NOW))
        .await
        .unwrap();
    let mut sent = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(sent.len(), ASSIGNMENTS_PER_ROUND);
    let more = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(more.len(), 5);
    sent.extend(more);
    // None starts, as the worker shows: taken back at most EXPIRIES_PER_ROUND a round.
    let attempts: Vec<&str> = sent
        .iter()
        .map(|o| assignment(o).attempt_id.as_str())
        .collect();
    handled_unstarted(&dispatcher, "w1", &attempts);
    dispatcher
        .step(&InRound::for_tests(), later(11))
        .await
        .unwrap();
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    let expired = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM attempts WHERE status = 'assignment_expired'",
        )
        .fetch_one(pool)
        .await
        .unwrap()
    };
    assert_eq!(expired().await, i64::try_from(EXPIRIES_PER_ROUND).unwrap());
    dispatcher
        .step(&InRound::for_tests(), later(12))
        .await
        .unwrap();
    assert_eq!(expired().await, i64::try_from(width).unwrap());
}

#[tokio::test]
async fn the_pending_reason_names_the_configured_cap() {
    // Codex's review of M5.1p: it named the constant, not `MASTER__ASSIGNMENTS_PER_ROUND`.
    let (mut dispatcher, db, _run_id) = with_run(dag_with_tasks(2)).await;
    dispatcher.set_rounds(crate::core::RoundLimits {
        assignments: 1,
        ..crate::core::RoundLimits::default()
    });
    dispatcher
        .register("w1", "i1", &[], 4, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap()
            .len(),
        1
    );
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    let pending: Vec<Option<String>> =
        sqlx::query_scalar("SELECT queued_reason FROM task_instances WHERE state = 'queued'")
            .fetch_all(pool)
            .await
            .unwrap();
    assert_eq!(
        pending,
        [Some(
            "pending: waiting for a round with room (a round assigns at most 1)".to_owned()
        )]
    );
}

#[tokio::test]
async fn the_tasks_past_a_rounds_cap_show_pending_and_go_in_the_next() {
    // Decision 481: once a round has made its assignments it stops going through the ready
    // tasks: the rest show pending, in one write, and go in the next round.
    let width = ASSIGNMENTS_PER_ROUND + 5;
    let (mut dispatcher, db, _run_id) = with_run(dag_with_tasks(width)).await;
    dispatcher
        .register("w1", "i1", &[], u32::try_from(width * 2).unwrap(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap()
            .len(),
        ASSIGNMENTS_PER_ROUND
    );
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    let pending: Vec<Option<String>> =
        sqlx::query_scalar("SELECT queued_reason FROM task_instances WHERE state = 'queued'")
            .fetch_all(pool)
            .await
            .unwrap();
    assert_eq!(pending.len(), 5);
    assert!(
        pending
            .iter()
            .all(|r| r.as_deref() == Some(pending_reason(ASSIGNMENTS_PER_ROUND).as_str())),
        "{pending:?}"
    );
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap()
            .len(),
        5
    );
}

#[tokio::test]
async fn a_batch_redone_one_at_a_time_still_stops_at_the_rounds_cap() {
    // Grok's review of M5.1c1: an assignment the master ends while building it (its message
    // too large to send) redoes the batch one at a time, which went on past the round's cap.
    let big = task("big", &json!({"x": {"literal": "x".repeat(70 * 1024)}}), 0);
    let mut dag = serde_json::to_value(dag_with_tasks(ASSIGNMENTS_PER_ROUND + 5)).unwrap();
    dag["tasks"].as_array_mut().unwrap().insert(0, big);
    let (dispatcher, db, run_id) = with_run(serde_json::from_value(dag).unwrap()).await;
    let mut dispatcher = dispatcher.with_max_message_size(64 * 1024);
    let slots = u32::try_from(ASSIGNMENTS_PER_ROUND * 2).unwrap();
    dispatcher
        .register("w1", "i1", &[], slots, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out.len(), ASSIGNMENTS_PER_ROUND);
    assert_eq!(
        state_of(&db, &run_id, "big").await.0,
        TaskInstanceState::Failed
    );
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    let queued: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM task_instances WHERE state = 'queued'")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(queued, 5, "the rest wait for the next round");
}

#[tokio::test]
async fn starts_waiting_in_memory_dont_fill_a_rounds_expiries() {
    // B52: unstarted attempts are read a round's worth at a time; those whose `Started`
    // waits in memory are left out after reading, so they must not use up the read.
    let width = EXPIRIES_PER_ROUND + 5;
    let tasks: Vec<Json> = (0..width)
        .map(|i| task(&format!("t{i:03}"), &json!({}), 0))
        .collect();
    let wide: Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1, "tasks": tasks, "edges": []
    }))
    .unwrap();
    let (dispatcher, db, _run_id) = with_run(wide).await;
    let arrivals = crate::core::Arrivals::default();
    let mut dispatcher = dispatcher.with_arrivals(arrivals.clone());
    dispatcher
        .register("w1", "i1", &[], u32::try_from(width * 2).unwrap(), ts(NOW))
        .await
        .unwrap();
    while !dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap()
        .is_empty()
    {}
    let unstarted = db.unstarted_attempts(later(11), &[], 1000).await.unwrap();
    assert_eq!(unstarted.len(), width);
    let ids_of: Vec<&str> = unstarted.iter().map(|a| a.id.as_str()).collect();
    handled_unstarted(&dispatcher, "w1", &ids_of);
    // The oldest ones' starts arrived and wait for a busy master.
    for attempt in &unstarted[..EXPIRIES_PER_ROUND] {
        arrivals.start_arrived("w1", &hold(&attempt.id));
    }
    dispatcher
        .step(&InRound::for_tests(), later(11))
        .await
        .unwrap();
    let left = db.unstarted_attempts(later(11), &[], 1000).await.unwrap();
    let ids = |attempts: &[schedr_db::attempts::StoredAttempt]| -> Vec<String> {
        attempts.iter().map(|a| a.id.clone()).collect()
    };
    assert_eq!(ids(&left), ids(&unstarted[..EXPIRIES_PER_ROUND]));
}

#[tokio::test(start_paused = true)]
async fn a_read_back_checks_through_its_window_and_stops_when_it_sees_the_work() {
    let read_back = ReadBack {
        window: Duration::from_secs(3),
        interval: Duration::from_millis(500),
    };
    // Landing on the third check: seen.
    let checks = std::cell::Cell::new(0);
    let seen = read_back
        .stored(|| async {
            checks.set(checks.get() + 1);
            checks.get() == 3
        })
        .await;
    assert!(seen);
    assert_eq!(checks.get(), 3);
    // Never: checked at once and every 500 ms up to 3 s, then not stored.
    let started = tokio::time::Instant::now();
    checks.set(0);
    let seen = read_back
        .stored(|| async {
            checks.set(checks.get() + 1);
            false
        })
        .await;
    assert!(!seen);
    assert_eq!(checks.get(), 7);
    assert_eq!(started.elapsed(), Duration::from_secs(3));
}

mod chained;
mod parcels;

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
                    .started("w1", &started(&attempt), ts(NOW))
                    .await
                    .unwrap();
            }
            Self {
                dispatcher,
                db,
                run_id,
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
                "w1",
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
                .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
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
                .incarnation_replaced("w1", &reported, ts(NOW))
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
                .register("w2", "i2", &[], 1, ts(NOW))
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
                *by_worker.entry(o.worker_id.clone()).or_default() += 1;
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
                run_id,
                lost,
            }
        }
        async fn run(&mut self) {
            let lost = self.lost.clone();
            let _ = self
                .dispatcher
                .worker_lost(&InRound::for_tests(), &lost, KeptResults::Used, ts(NOW))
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
                run_id,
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
            let run = self.db.run_tasks(&self.run_id).await.unwrap().unwrap();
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
                run_id,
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
            let run = self.0.db.run_tasks(&self.0.run_id).await.unwrap().unwrap();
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
async fn another_run(db: &Database) -> String {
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
    db.run_instances(run_id)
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
            "w1",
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

#[tokio::test]
async fn max_active_per_run_holds_a_mapped_tasks_instances_back() {
    // M4.4: 4 instances, 2 at a time, on a worker with slots for all.
    let (mut dispatcher, db, run_id) =
        with_run(limited(&json!({"max_active_per_run": 2}), &json!({}))).await;
    dispatcher
        .register("w1", "i2", &[], 10, ts(NOW))
        .await
        .unwrap();
    let first = assigned(
        &dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
    );
    assert_eq!(first.len(), 2);
    let waiting = Some("waiting: `max_active_per_run` (2) reached".to_owned());
    assert_eq!(
        reasons_of(&db, &run_id, "fetch").await,
        [None, None, waiting.clone(), waiting]
    );
    // Nothing more while both run; one more once one ends.
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    succeed(&mut dispatcher, &first[0]).await;
    assert_eq!(
        assigned(
            &dispatcher
                .step(&InRound::for_tests(), ts(NOW))
                .await
                .unwrap()
        )
        .len(),
        1
    );
    // Another run has its own count.
    let second = another_run(&db).await;
    assert_eq!(
        assigned(
            &dispatcher
                .step(&InRound::for_tests(), ts(NOW))
                .await
                .unwrap()
        )
        .len(),
        2
    );
    assert_eq!(dispatcher.active().of_run_task(&second, &id("fetch")), 2);
}

#[tokio::test]
async fn max_active_and_max_active_tasks_count_across_runs() {
    for (settings, top, name) in [
        (json!({"max_active": 3}), json!({}), "max_active"),
        (
            json!({}),
            json!({"max_active_tasks": 3}),
            "max_active_tasks",
        ),
    ] {
        let (mut dispatcher, db, run_id) = with_run(limited(&settings, &top)).await;
        dispatcher
            .register("w1", "i2", &[], 10, ts(NOW))
            .await
            .unwrap();
        let second = another_run(&db).await;
        let out = assigned(
            &dispatcher
                .step(&InRound::for_tests(), ts(NOW))
                .await
                .unwrap(),
        );
        assert_eq!(out.len(), 3, "{name}");
        // Oldest ready first: three of the first run's, none of the second's.
        let reason = Some(format!("waiting: `{name}` (3) reached"));
        assert_eq!(reasons_of(&db, &run_id, "fetch").await[3], reason, "{name}");
        assert_eq!(
            reasons_of(&db, &second, "fetch").await,
            vec![reason.clone(); 4],
            "{name}"
        );
        // Each a line of its run's timeline (agy's review of M5.3k: limits' waits had none).
        let lines = dispatcher.take_timeline();
        let waiting = lines
            .iter()
            .filter(|l| Some(&l.message) == reason.as_ref())
            .count();
        assert_eq!(waiting, 5, "{name}: {lines:?}");
    }
}

#[tokio::test]
async fn a_limit_lowered_after_the_assign_reads_holds() {
    // Codex's review of M5.2c: the assign part's reads taken, then a parse upload stores a
    // version with a lower limit before the lock; the current versions are read under it.
    let (mut dispatcher, db, _run_id) = with_run(limited(&json!({}), &json!({}))).await;
    dispatcher
        .register("w1", "i2", &[], 10, ts(NOW))
        .await
        .unwrap();
    let round = InRound::for_tests();
    let mut out = Vec::new();
    dispatcher.prepare(&round, ts(NOW), &mut out).await.unwrap();
    let reads = AssignReads::read(&db, ts(NOW), 100).await.unwrap();
    assert!(reads.ready.len() > 1, "several ready when read");
    redefine(&db, limited(&json!({}), &json!({"max_active_tasks": 1}))).await;
    dispatcher.give_reads(reads);
    dispatcher
        .assign_round(&round, ts(NOW), &mut out)
        .await
        .unwrap();
    assert_eq!(assigned(&out).len(), 1);
}

#[tokio::test]
async fn a_start_after_an_adoption_meanwhile_is_no_witness_of_its_commit() {
    // Codex's review of M5.2c: read before the lock unstarted, the attempt is adopted by a
    // registration (started) before the batch; its repeated `Started` changes nothing, so it
    // must not witness the batch's commit (a commit cut off unstored would be taken as stored
    // and its results acknowledged).
    let (mut dispatcher, db, _run_id) = with_run(dag_with_tasks(1)).await;
    let round = InRound::for_tests();
    let out = dispatcher.step(&round, ts(NOW)).await.unwrap();
    let id = assignment(&out[0]).attempt_id.clone();
    let reads = ResultsReads::read(&db, &[id.as_str()]).await.unwrap();
    db.mark_adopted(&id, ts(NOW)).await.unwrap();
    dispatcher.give_results_reads(reads);
    dispatcher.take_witnesses();
    dispatcher
        .started_batch(&[("w1", &[started(&id)])], ts(NOW))
        .await
        .unwrap();
    assert!(
        !dispatcher
            .take_witnesses()
            .iter()
            .any(|(of, w)| of == &id && matches!(w, Witness::Started)),
        "no start witnessed"
    );
}

#[tokio::test]
async fn limits_across_runs_are_the_current_versions() {
    // Decision 87A: raised in a new version, the limit across runs holds for older runs too;
    // `max_active_per_run` stays the run's own.
    let (mut dispatcher, db, _run_id) = with_run(limited(
        &json!({"max_active": 1, "max_active_per_run": 1}),
        &json!({}),
    ))
    .await;
    dispatcher
        .register("w1", "i2", &[], 10, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        assigned(
            &dispatcher
                .step(&InRound::for_tests(), ts(NOW))
                .await
                .unwrap()
        )
        .len(),
        1
    );
    redefine(&db, limited(&json!({"max_active": 10}), &json!({}))).await;
    // The run's own `max_active_per_run` (1) still holds it back.
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    // A new run of the new version has no `max_active_per_run`: its 4 go, 5 open under
    // `max_active` 10.
    let _second = another_run(&db).await;
    assert_eq!(
        assigned(
            &dispatcher
                .step(&InRound::for_tests(), ts(NOW))
                .await
                .unwrap()
        )
        .len(),
        4
    );
}

#[tokio::test]
async fn the_counts_are_read_back_after_a_restart() {
    // Decision 88A: a new master counts what the old one left running.
    let (mut dispatcher, db, run_id) =
        with_run(limited(&json!({"max_active_per_run": 2}), &json!({}))).await;
    dispatcher
        .register("w1", "i2", &[], 10, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        assigned(
            &dispatcher
                .step(&InRound::for_tests(), ts(NOW))
                .await
                .unwrap()
        )
        .len(),
        2
    );
    let mut restarted = Dispatcher::new(db.clone(), DEFAULT_CANCEL_GRACE);
    restarted
        .register("w2", "i1", &[], 10, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        restarted
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    assert_eq!(restarted.active().of_run_task(&run_id, &id("fetch")), 2);
}

#[tokio::test]
async fn a_rejected_or_expired_attempt_stops_counting() {
    let (mut dispatcher, _db, _run_id) =
        with_run(limited(&json!({"max_active_per_run": 1}), &json!({}))).await;
    let first = assigned(
        &dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
    );
    dispatcher
        .rejected(
            &InRound::for_tests(),
            "w1",
            &rejected(&first[0], pb::RejectReason::NoFreeSlot, ""),
            ts(NOW),
        )
        .await
        .unwrap();
    let again = assigned(
        &dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
    );
    assert_eq!(again.len(), 1);
    // Never started, as its worker shows: taken back, and another goes.
    handled_unstarted(&dispatcher, "w1", &[&again[0]]);
    let expiry = 1;
    assert_eq!(
        dispatcher
            .expire(&InRound::for_tests(), later(expiry))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        assigned(
            &dispatcher
                .step(&InRound::for_tests(), later(expiry))
                .await
                .unwrap()
        )
        .len(),
        1
    );
}

#[tokio::test]
async fn an_expiry_whose_commit_answer_was_lost_leaves_no_count_behind() {
    // Codex's review of M4.4: the expiry stored, its commit's answer lost; memory went back
    // to counting the expired attempt, which no query showed again: the DAG's limit held its
    // task back until the master restarted.
    let (mut dispatcher, db, _run_id) =
        with_run(limited(&json!({}), &json!({"max_active_tasks": 1}))).await;
    let first = assigned(
        &dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
    );
    assert_eq!(first.len(), 1);
    handled_unstarted(&dispatcher, "w1", &[&first[0]]);
    let expiry = 1;
    db.lose_commit_answer();
    let expired = dispatcher
        .expire(&InRound::for_tests(), later(expiry))
        .await;
    assert!(
        matches!(expired, Err(DispatchError::Db(DbError::CommitUnknown))),
        "{expired:?}"
    );
    assert_eq!(
        assigned(
            &dispatcher
                .step(&InRound::for_tests(), later(expiry))
                .await
                .unwrap()
        )
        .len(),
        1,
        "the expired attempt no longer counts"
    );
}

#[tokio::test]
async fn an_instance_is_sent_without_what_its_task_maps_over() {
    // B119: a literal list travelled in every instance's task JSON (its square in all).
    let (mut dispatcher, _db, _run_id) = with_run(limited(&json!({}), &json!({}))).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let task: Json = serde_json::from_slice(&assignment(&out[0]).task_json).unwrap();
    assert_eq!(task["id"], "fetch");
    assert_eq!(task.get("expand"), None, "{task}");
}

#[tokio::test]
async fn an_assignment_carries_only_the_connections_its_task_declares() {
    // The agent serves no other (decision 179), and a root's whole registry could outgrow
    // the worker's 4 MiB message.
    let mut declaring = dag(0);
    declaring.tasks[0].connections = ["db", "twice", "gone"].map(str::to_owned).to_vec();
    let (mut dispatcher, _db, _run_id) = with_run(declaring).await;
    let registry: Registry = serde_json::from_value(json!({
        "connections": {
            "db": {"name": "db", "params": {"host": {"literal": "h"}}},
            "other": {"name": "other", "params": {"host": {"literal": "secret-host"}}},
        },
        "refused": {"twice": "defined in a.py and b.py", "elsewhere": "no"},
    }))
    .unwrap();
    dispatcher.set_connections(
        &BTreeMap::from([("etl".to_owned(), Arc::new(registry))]),
        &BTreeMap::new(),
    );
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let sent: Registry = serde_json::from_slice(&assignment(&out[0]).connections_json).unwrap();
    assert_eq!(
        sent,
        serde_json::from_value(json!({
            "connections": {"db": {"name": "db", "params": {"host": {"literal": "h"}}}},
            "refused": {"twice": "defined in a.py and b.py"},
        }))
        .unwrap()
    );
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

#[tokio::test]
async fn a_resources_cleanup_goes_first_and_isnt_held_by_limits() {
    let (mut dispatcher, db, _run_id) =
        with_run(tmp_resource(false, &json!({"max_active_tasks": 1}))).await;
    dispatcher
        .register("w1", "i2", &[], 10, ts(NOW))
        .await
        .unwrap();
    // Both ready together: the cleanup first, then `hold` waits for the DAG's limit.
    assert_eq!(
        assigned_tasks(
            &dispatcher
                .step(&InRound::for_tests(), ts(NOW))
                .await
                .unwrap()
        ),
        ["tmp.cleanup"]
    );
    // With the limit reached, another run's cleanup still goes; its `hold` doesn't.
    another_run(&db).await;
    assert_eq!(
        assigned_tasks(
            &dispatcher
                .step(&InRound::for_tests(), ts(NOW))
                .await
                .unwrap()
        ),
        ["tmp.cleanup"]
    );
}

#[tokio::test]
async fn a_cancelled_run_still_runs_and_retries_its_resources_cleanup() {
    let (mut dispatcher, db, run_id) = with_run(tmp_resource(true, &json!({}))).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(assigned_tasks(&out), ["hold"]);
    let hold = assignment(&out[0]).attempt_id.clone();
    let stops = dispatcher
        .cancel_run(&InRound::for_tests(), &run_id, ts(NOW))
        .await
        .unwrap();
    assert_eq!(cancelled_attempt(&stops[0]), hold);
    let done = finished(&hold, pb::AttemptStatus::Cancelled, &json!(null));
    dispatcher
        .finished(&InRound::for_tests(), "w1", &done, ts(NOW))
        .await
        .unwrap();
    // The user is done: the cleanup runs, and a failure of it is tried again.
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(assigned_tasks(&out), ["tmp.cleanup"]);
    let first = assignment(&out[0]).attempt_id.clone();
    let failed = finished(&first, pb::AttemptStatus::Failed, &json!(null));
    dispatcher
        .finished(&InRound::for_tests(), "w1", &failed, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "tmp.cleanup").await.0,
        TaskInstanceState::UpForRetry
    );
    let out = dispatcher
        .step(&InRound::for_tests(), later(1))
        .await
        .unwrap();
    let second = assignment(&out[0]).attempt_id.clone();
    succeed(&mut dispatcher, &second).await;
    assert_eq!(
        db.run_tasks(&run_id).await.unwrap().unwrap().state,
        RunState::Cancelled
    );
}

#[tokio::test]
async fn a_running_resource_cleanup_is_cancelled_and_its_run_ends_cancelled() {
    // Decision 279: `schedr tasks cancel` stops a resource's cleanup (a run's cancel doesn't).
    let (mut dispatcher, db, run_id) = with_run(tmp_resource(true, &json!({}))).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let hold = assignment(&out[0]).attempt_id.clone();
    assert!(!assignment(&out[0]).resource_cleanup);
    succeed(&mut dispatcher, &hold).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(assigned_tasks(&out), ["tmp.cleanup"]);
    // The worker gives it `resource_cleanup_timeout` when it sets no timeout.
    assert!(assignment(&out[0]).resource_cleanup);
    let cleanup = assignment(&out[0]).attempt_id.clone();
    let (cancelled, stops) = dispatcher
        .cancel_task(
            &InRound::for_tests(),
            &run_id,
            (&id("tmp.cleanup"), None),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(cancelled, TaskCancel::Stopping);
    assert_eq!(cancelled_attempt(&stops[0]), cleanup);
    // Stopped, it reports so: cancelled, without a retry (it has one).
    let done = finished(&cleanup, pb::AttemptStatus::Cancelled, &json!(null));
    dispatcher
        .finished(&InRound::for_tests(), "w1", &done, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "tmp.cleanup").await.0,
        TaskInstanceState::Cancelled
    );
    assert_eq!(
        db.run_tasks(&run_id).await.unwrap().unwrap().state,
        RunState::Cancelled
    );
}

#[tokio::test]
async fn a_resource_cleanup_waiting_for_its_users_or_a_retry_is_cancelled_at_once() {
    // Waiting for its user: cancelled now; the run ends once `hold` has, `cancelled`.
    let (mut dispatcher, db, run_id) = with_run(tmp_resource(true, &json!({}))).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let hold = assignment(&out[0]).attempt_id.clone();
    let (cancelled, out) = dispatcher
        .cancel_task(
            &InRound::for_tests(),
            &run_id,
            (&id("tmp.cleanup"), None),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!((cancelled, out.len()), (TaskCancel::Cancelled(None), 0));
    succeed(&mut dispatcher, &hold).await;
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        db.run_tasks(&run_id).await.unwrap().unwrap().state,
        RunState::Cancelled
    );

    // Waiting to be tried again: cancelled now, and the run ends with it.
    let (mut dispatcher, db, run_id) = with_run(tmp_resource(true, &json!({}))).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let hold = assignment(&out[0]).attempt_id.clone();
    succeed(&mut dispatcher, &hold).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let first = assignment(&out[0]).attempt_id.clone();
    let failed = finished(&first, pb::AttemptStatus::Failed, &json!(null));
    dispatcher
        .finished(&InRound::for_tests(), "w1", &failed, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "tmp.cleanup").await.0,
        TaskInstanceState::UpForRetry
    );
    let (cancelled, _) = dispatcher
        .cancel_task(
            &InRound::for_tests(),
            &run_id,
            (&id("tmp.cleanup"), None),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(cancelled, TaskCancel::Cancelled(Some(RunState::Cancelled)));
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(1))
            .await
            .unwrap(),
        []
    );
}

#[tokio::test]
async fn cancelling_a_blocking_cleanup_cancels_what_follows_its_group_a_non_blocking_one_nothing() {
    for blocking in [true, false] {
        // `after` follows the group of `tmp`: an order edge from the cleanup when blocking.
        let mut dag = tmp_resource(true, &json!({}));
        dag.resources[0].blocking = blocking;
        dag.tasks
            .push(serde_json::from_value(task("after", &json!({}), 0)).unwrap());
        dag.edges.push(
            serde_json::from_value(json!({"from": "hold", "to": "after", "kind": "order"}))
                .unwrap(),
        );
        if blocking {
            dag.edges.push(
                serde_json::from_value(
                    json!({"from": "tmp.cleanup", "to": "after", "kind": "order"}),
                )
                .unwrap(),
            );
        }
        let (mut dispatcher, db, run_id) = with_run(dag).await;
        let out = dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap();
        let hold = assignment(&out[0]).attempt_id.clone();
        dispatcher
            .cancel_task(
                &InRound::for_tests(),
                &run_id,
                (&id("tmp.cleanup"), None),
                ts(NOW),
            )
            .await
            .unwrap();
        succeed(&mut dispatcher, &hold).await;
        let out = dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap();
        let after = state_of(&db, &run_id, "after").await.0;
        if blocking {
            assert_eq!((after, out.len()), (TaskInstanceState::Cancelled, 0));
        } else {
            assert_eq!(assigned_tasks(&out), ["after"], "nothing waits for it");
            let attempt = assignment(&out[0]).attempt_id.clone();
            succeed(&mut dispatcher, &attempt).await;
        }
        // Either way the run ends `cancelled`: what the setup made may be left.
        assert_eq!(
            db.run_tasks(&run_id).await.unwrap().unwrap().state,
            RunState::Cancelled,
            "blocking: {blocking}"
        );
    }
}

#[tokio::test]
async fn a_user_waiting_for_a_worker_past_the_timeout_fails_and_the_cleanup_runs() {
    let mut dag = tmp_resource(true, &json!({}));
    dag.resources[0].unschedulable_timeout_ms = Some(60_000);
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
        .rejected(&InRound::for_tests(), "w1", &no_venv, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "hold").await.0,
        TaskInstanceState::Unschedulable
    );
    // Not before the timeout: it may still get a worker.
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(59))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        state_of(&db, &run_id, "hold").await.0,
        TaskInstanceState::Unschedulable
    );
    let out = dispatcher
        .step(&InRound::for_tests(), later(60))
        .await
        .unwrap();
    assert_eq!(assigned_tasks(&out), ["tmp.cleanup"]);
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    let hold = run
        .instances
        .iter()
        .find(|i| i.task_id == id("hold"))
        .unwrap();
    assert_eq!(hold.state, TaskInstanceState::Failed);
    assert_eq!(
        hold.reason.as_deref(),
        Some("no worker within 1m: it uses a resource whose `unschedulable_timeout` ran out")
    );
}

/// `tmp_resource(true, ...)` with an empty cleanup and `hold` timing out after a minute,
/// left `unschedulable`.
async fn timing_out() -> (Dispatcher, Database, String) {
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
        .rejected(&InRound::for_tests(), "w1", &no_venv, ts(NOW))
        .await
        .unwrap();
    (dispatcher, db, run_id)
}

#[tokio::test]
async fn a_timeout_whose_writes_fail_is_done_whole_next_round() {
    // Codex's review of M4.8c2: the run's end written apart from the task's, a failure
    // between them left a run whose tasks had all ended `running` for ever.
    let (mut dispatcher, db, _) = timing_out().await;
    db.count_writes();
    dispatcher
        .step(&InRound::for_tests(), later(60))
        .await
        .unwrap();
    let writes = db.writes();
    assert!(writes >= 2, "{writes}");
    for nth in 1..=writes {
        let (mut dispatcher, db, run_id) = timing_out().await;
        db.fail_write(nth);
        assert!(
            dispatcher
                .step(&InRound::for_tests(), later(60))
                .await
                .is_err(),
            "write {nth}"
        );
        db.fail_write(0);
        dispatcher
            .step(&InRound::for_tests(), later(61))
            .await
            .unwrap();
        let run = db.run_tasks(&run_id).await.unwrap().unwrap();
        assert_eq!(run.state, RunState::Failed, "write {nth}");
    }
}

#[tokio::test]
async fn a_mapped_user_timing_out_stops_its_running_instances() {
    // Codex's review of M4.8c2: the stops of the failed step were dropped.
    let mut dag = tmp_resource(true, &json!({}));
    dag.resources[0].unschedulable_timeout_ms = Some(60_000);
    dag.tasks[2].expand =
        serde_json::from_value(json!({"product": [{"name": "n", "value": {"literal": [1, 2]}}]}))
            .unwrap();
    let (mut dispatcher, db, run_id) = with_run(dag).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(assigned_tasks(&out), ["hold", "hold"]);
    let first = assignment(&out[0]).attempt_id.clone();
    let running = assignment(&out[1]).attempt_id.clone();
    // Started, so its assignment doesn't expire meanwhile.
    dispatcher
        .started("w1", &started(&running), ts(NOW))
        .await
        .unwrap();
    let no_venv = rejected(
        &first,
        pb::RejectReason::InterpreterUndefined,
        "no etl-venv",
    );
    dispatcher
        .rejected(&InRound::for_tests(), "w1", &no_venv, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), later(60))
        .await
        .unwrap();
    assert_eq!(
        out.iter()
            .filter_map(|o| match &o.message.message {
                Some(Message::CancelAttempt(c)) => Some(c.attempt_id.clone()),
                _ => None,
            })
            .collect::<Vec<_>>(),
        std::slice::from_ref(&running)
    );
    // The cleanup waits for the instance still being stopped.
    assert_eq!(
        state_of(&db, &run_id, "tmp.cleanup").await.0,
        TaskInstanceState::Scheduled
    );
    let done = finished(&running, pb::AttemptStatus::Cancelled, &json!(null));
    dispatcher
        .finished(&InRound::for_tests(), "w1", &done, later(60))
        .await
        .unwrap();
    assert_eq!(
        assigned_tasks(
            &dispatcher
                .step(&InRound::for_tests(), later(60))
                .await
                .unwrap()
        ),
        ["tmp.cleanup"]
    );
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
        db.strike_wait_step(("sync", "wait"), 1, "h1", ts(NOW))
            .await
            .unwrap()
    );
}

fn accepted(hashes: &[&str]) -> BTreeSet<String> {
    hashes.iter().map(ToString::to_string).collect()
}

#[tokio::test]
async fn a_switched_off_wait_step_fails_at_once_even_with_no_worker_to_take_it() {
    let (mut dispatcher, db, run_id) = with_run(sensor_dag()).await;
    switched_off_on_h1(&db).await;
    dispatcher.set_current_code("etl", &accepted(&["h1"]), None);
    // No slot free anywhere.
    dispatcher
        .register("w1", "i2", &[], 0, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out.len(), 0);
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Failed
    );
}

#[tokio::test]
async fn a_switched_off_wait_step_past_the_rounds_cap_still_fails_that_round() {
    // Decision 481: the round doesn't go through the tasks past its cap, but a wait step
    // switched off among them still ends in it (its strikes read once a round, decision 482).
    let mut dag = serde_json::to_value(dag_with_tasks(ASSIGNMENTS_PER_ROUND)).unwrap();
    let wait = serde_json::to_value(&sensor_dag().tasks[0]).unwrap();
    dag["tasks"].as_array_mut().unwrap().push(wait);
    let (mut dispatcher, db, run_id) = with_run(serde_json::from_value(dag).unwrap()).await;
    switched_off_on_h1(&db).await;
    dispatcher.set_current_code("etl", &accepted(&["h1"]), None);
    let slots = u32::try_from(ASSIGNMENTS_PER_ROUND * 2).unwrap();
    dispatcher
        .register("w1", "i2", &[], slots, ts(NOW))
        .await
        .unwrap();
    dispatcher.report_root("w1", "etl", "h1");
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out.len(), ASSIGNMENTS_PER_ROUND);
    assert!(out.iter().all(|o| assignment(o).task_id != "wait"));
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Failed
    );
}

#[tokio::test]
async fn while_its_code_can_still_run_it_stays_off() {
    for known in [&["h1"][..], &["h1", "h2"][..], &[][..]] {
        let (mut dispatcher, db, run_id) = with_run(sensor_dag()).await;
        switched_off_on_h1(&db).await;
        dispatcher.set_current_code("etl", &accepted(known), None);
        assert_eq!(
            dispatcher
                .step(&InRound::for_tests(), ts(NOW))
                .await
                .unwrap()
                .len(),
            0,
            "{known:?}"
        );
        assert_eq!(
            state_of(&db, &run_id, "wait").await.0,
            TaskInstanceState::Failed
        );
    }
}

#[tokio::test]
async fn after_a_restart_with_no_code_known_it_stays_off() {
    let (mut dispatcher, db, run_id) = with_run(sensor_dag()).await;
    switched_off_on_h1(&db).await;
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Failed
    );
}

#[tokio::test]
async fn once_its_code_is_gone_it_has_one_chance() {
    let (mut dispatcher, db, run_id) = with_run(sensor_dag()).await;
    switched_off_on_h1(&db).await;
    dispatcher.set_current_code("etl", &accepted(&["h2"]), None);
    // It isn't failed; no worker has that code yet, so it waits for one.
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Queued
    );
    let on = db.wait_step_strikes("sync", "wait").await.unwrap().unwrap();
    assert_eq!((on.off_at, on.one_chance), (None, true));
}

#[tokio::test]
async fn a_strike_is_of_the_code_the_attempt_ran_and_counted_once() {
    let (mut dispatcher, db, _) = with_run(sensor_dag()).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    // New code came while it ran.
    dispatcher.set_current_code("etl", &accepted(&["h2"]), None);
    let done = pb::Finished {
        wait_step: true,
        struck: true,
        code_hash: "h1".to_owned(),
        ..finished(&attempt, pb::AttemptStatus::Failed, &json!(null))
    };
    let mut dispatcher = dispatcher.with_switch_off_after(1);
    dispatcher
        .finished(&InRound::for_tests(), "w1", &done, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .finished(&InRound::for_tests(), "w1", &done, ts(NOW))
        .await
        .unwrap();
    let off = db.wait_step_strikes("sync", "wait").await.unwrap().unwrap();
    assert_eq!(off.strikes, 1);
    assert_eq!(off.off_code.as_deref(), Some("h1"));
}

#[tokio::test]
async fn a_success_forgets_its_strikes() {
    let (mut dispatcher, db, _) = with_run(sensor_dag()).await;
    assert!(
        !db.strike_wait_step(("sync", "wait"), 3, "h1", ts(NOW))
            .await
            .unwrap()
    );
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let done = pb::Finished {
        wait_step: true,
        ..finished(&attempt, pb::AttemptStatus::Success, &json!(1))
    };
    dispatcher
        .finished(&InRound::for_tests(), "w1", &done, ts(NOW))
        .await
        .unwrap();
    assert_eq!(db.wait_step_strikes("sync", "wait").await.unwrap(), None);
}

#[tokio::test]
async fn a_success_in_a_group_forgets_its_strikes() {
    // M5.1d: a group's wait steps cleared together, as `finished` clears each.
    let (mut dispatcher, db, _) = with_run(sensor_dag()).await;
    db.strike_wait_step(("sync", "wait"), 3, "h1", ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let done = pb::Finished {
        wait_step: true,
        ..finished(&attempt, pb::AttemptStatus::Success, &json!(1))
    };
    dispatcher
        .finished_group(&InRound::for_tests(), "w1", &[done], ts(NOW))
        .await
        .unwrap();
    assert_eq!(db.wait_step_strikes("sync", "wait").await.unwrap(), None);
}

#[tokio::test]
async fn a_strike_after_a_success_of_the_same_wait_step_in_a_group_stays() {
    // Grok's review of M5.1d: two runs of one wait step, the first succeeding and then the
    // second struck, in one group: one by one the success clears the strikes and the strike
    // stays, switching it off at one strike; the group cleared after the strike.
    let mut dag = sensor_dag();
    dag.max_active_runs = Some(2);
    let (dispatcher, db, _) = with_run(dag).await;
    another_run(&db).await;
    let mut dispatcher = dispatcher.with_switch_off_after(1);
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out.len(), 2, "both runs' wait steps assigned");
    let (first, second) = (
        assignment(&out[0]).attempt_id.clone(),
        assignment(&out[1]).attempt_id.clone(),
    );
    for attempt in [&first, &second] {
        dispatcher
            .started("w1", &started(attempt), ts(NOW))
            .await
            .unwrap();
    }
    let success = pb::Finished {
        wait_step: true,
        ..finished(&first, pb::AttemptStatus::Success, &json!(1))
    };
    let struck = pb::Finished {
        wait_step: true,
        struck: true,
        code_hash: "h1".to_owned(),
        ..finished(&second, pb::AttemptStatus::Failed, &json!(null))
    };
    dispatcher
        .finished_group(&InRound::for_tests(), "w1", &[success, struck], ts(NOW))
        .await
        .unwrap();
    let off = db.wait_step_strikes("sync", "wait").await.unwrap().unwrap();
    assert_eq!((off.strikes, off.off_code.as_deref()), (1, Some("h1")));
    assert!(off.off_at.is_some());
}

#[tokio::test]
async fn a_wait_step_takes_a_watcher_slot_and_leaves_the_task_slots_alone() {
    let (mut dispatcher, _db, _) = with_run(sensor_dag()).await;
    dispatcher
        .register("w1", "i2", &[], 0, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out.len(), 1, "no task slot needed");
    let worker = dispatcher.workers().get("w1").unwrap();
    assert_eq!((worker.attempts.len(), worker.wait_steps.len()), (0, 1));
}

#[tokio::test]
async fn with_no_free_watcher_slot_it_waits_saying_so() {
    let (mut dispatcher, db, run_id) = with_run(sensor_dag()).await;
    dispatcher.set_watcher_slots("w1", 0);
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Queued
    );
    let instances = db.run_instances(&run_id).await.unwrap();
    let reason = instances[0].queued_reason.as_deref().unwrap();
    assert!(reason.contains("watcher slot"), "{reason}");
}

fn max_wait_sent(outgoing: &Outgoing) -> Option<u64> {
    let task: schedr_model::Task = serde_json::from_slice(&assignment(outgoing).task_json).unwrap();
    match task.kind {
        schedr_model::TaskKind::Sensor { max_wait_ms, .. } => max_wait_ms,
        _ => None,
    }
}

#[tokio::test]
async fn its_time_runs_from_its_first_start_over_attempts_and_is_sent() {
    let mut dag = sensor_dag();
    dag.tasks[0].settings.retries = 2;
    dag.tasks[0].settings.retry_delay_ms = 0;
    if let schedr_model::TaskKind::Sensor { max_wait_ms, .. } = &mut dag.tasks[0].kind {
        *max_wait_ms = Some(60_000);
    }
    let (mut dispatcher, _db, _) = with_run(dag).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(max_wait_sent(&out[0]), Some(60_000), "nothing has run yet");
    assert_eq!(assignment(&out[0]).first_started, None, "its own start");
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&attempt), ts(NOW))
        .await
        .unwrap();
    let failed = finished(&attempt, pb::AttemptStatus::Failed, &json!(null));
    let at = later(20);
    dispatcher
        .finished(&InRound::for_tests(), "w1", &failed, at)
        .await
        .unwrap();
    let out = dispatcher.step(&InRound::for_tests(), at).await.unwrap();
    assert_eq!(max_wait_sent(&out[0]), Some(40_000));
    // `delay` counts from it too (M4.11g).
    assert_eq!(assignment(&out[0]).first_started, Some(proto_time(ts(NOW))));
}

#[tokio::test]
async fn a_maintenance_drain_moves_pokes_and_leaves_the_others() {
    let mut poke = sensor_dag();
    if let schedr_model::TaskKind::Sensor { mode, .. } = &mut poke.tasks[0].kind {
        *mode = schedr_model::SensorMode::Poke;
    }
    let (mut dispatcher, _db, _) = with_run(poke).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let sent = dispatcher.drain("w1");
    let Some(pb::master_message::Message::CancelAttempt(cancel)) = &sent[0].message.message else {
        panic!("{sent:?}");
    };
    assert_eq!(cancel.attempt_id, attempt);
    assert!(cancel.interrupted);

    let (mut dispatcher, _db, _) = with_run(sensor_dag()).await;
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(dispatcher.drain("w1"), []);
}

#[tokio::test]
async fn a_wait_step_adopted_holds_its_watcher_slot_once() {
    let mut poke = sensor_dag();
    if let schedr_model::TaskKind::Sensor { mode, .. } = &mut poke.tasks[0].kind {
        *mode = schedr_model::SensorMode::Poke;
    }
    let (mut dispatcher, _db, _) = with_run(poke).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher.adopt("w1", &attempt, ts(NOW)).await.unwrap();
    let worker = dispatcher.workers().get("w1").unwrap();
    assert_eq!((worker.attempts.len(), worker.wait_steps.len()), (0, 1));
    assert!(dispatcher.is_poke("w1", &attempt));
}

#[tokio::test]
async fn out_of_time_while_waiting_to_run_again_it_times_out_with_no_worker_free() {
    let mut dag = sensor_dag();
    dag.tasks[0].settings.retries = 1;
    if let schedr_model::TaskKind::Sensor { max_wait_ms, .. } = &mut dag.tasks[0].kind {
        *max_wait_ms = Some(60_000);
    }
    let (mut dispatcher, db, run_id) = with_run(dag).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&attempt), ts(NOW))
        .await
        .unwrap();
    let failed = finished(&attempt, pb::AttemptStatus::Failed, &json!(null));
    dispatcher
        .finished(&InRound::for_tests(), "w1", &failed, later(10))
        .await
        .unwrap();
    dispatcher.set_watcher_slots("w1", 0);
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(20))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Queued
    );
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(61))
            .await
            .unwrap(),
        []
    );
    let instances = db.run_instances(&run_id).await.unwrap();
    assert_eq!(instances[0].state, TaskInstanceState::Success);
    assert_eq!(instances[0].outcome.as_deref(), Some("TimedOut"));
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

#[tokio::test]
async fn a_wait_for_an_event_ends_with_the_first_of_its_key_posted_since_its_run_was_created() {
    let (mut dispatcher, db, run_id) =
        with_run(event_waiting_dag(Some(&json!({"literal": "o-1"})))).await;
    // Before the run: doesn't count.
    post_paid(&db, "o-1", ts("2026-10-21T07:00:00Z")).await;
    dispatcher
        .step_into(&InRound::for_tests(), later(1), &mut Vec::new())
        .await
        .unwrap();
    let (state, _) = state_of(&db, &run_id, "wait").await;
    assert_eq!(state, TaskInstanceState::Queued);
    let reason = reason_of(&db, &run_id, "wait").await;
    assert_eq!(
        reason.as_deref(),
        Some("waiting for event `paid` with key `o-1`")
    );
    // A line of its run's timeline (agy's second review of M5.3k: event waits had none).
    let lines = dispatcher.take_timeline();
    assert!(
        lines
            .iter()
            .any(|l| Some(l.message.as_str()) == reason.as_deref()),
        "{lines:?}"
    );
    post_paid(&db, "o-2", later(2)).await;
    dispatcher
        .step_into(&InRound::for_tests(), later(3), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Queued,
        "another key"
    );
    post_paid(&db, "o-1", later(4)).await;
    dispatcher
        .step_into(&InRound::for_tests(), later(5), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Success
    );
    assert_eq!(
        output_of(&db, &run_id, "wait").await,
        json!({
            "key": "o-1",
            "data": {"amount": 40, "$date": "kept as written"},
            "at": {"$datetime": "2026-10-21T08:00:00Z"},
            "name": "paid",
            "local": true,
            "own": true,
            "federation": null,
            "sender": null,
        })
    );
}

#[rstest::rstest]
#[case::the_run_s_id(Some(json!({"ref": {"kind": "dag_ctx", "field": "run_id"}})), true)]
#[case::any_key(None, true)]
#[case::not_a_string(Some(json!({"literal": 5})), false)]
#[tokio::test]
async fn a_wait_for_an_event_resolves_its_key_in_its_run(
    #[case] key: Option<Json>,
    #[case] ends: bool,
) {
    let (mut dispatcher, db, run_id) = with_run(event_waiting_dag(key.as_ref())).await;
    post_paid(&db, &run_id, later(1)).await;
    dispatcher
        .step_into(&InRound::for_tests(), later(2), &mut Vec::new())
        .await
        .unwrap();
    let want = if ends {
        TaskInstanceState::Success
    } else {
        TaskInstanceState::Failed
    };
    assert_eq!(state_of(&db, &run_id, "wait").await.0, want);
}

#[tokio::test]
async fn a_wait_for_an_event_that_doesnt_come_times_out() {
    let (mut dispatcher, db, run_id) =
        with_run(event_waiting_dag(Some(&json!({"literal": "o-1"})))).await;
    dispatcher
        .step_into(&InRound::for_tests(), ts(NOW), &mut Vec::new())
        .await
        .unwrap();
    dispatcher
        .step_into(&InRound::for_tests(), later(61), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Success
    );
    assert_eq!(
        state_of(&db, &run_id, "after").await.0,
        TaskInstanceState::Skipped
    );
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
            worker_id: "w1",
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
    run_id
}

async fn output_of(db: &Database, run_id: &str, task: &str) -> Json {
    let wanted = id(task);
    db.outputs_of(run_id, &[&wanted])
        .await
        .unwrap()
        .remove(&wanted)
        .unwrap_or(Json::Null)
}

#[tokio::test]
async fn a_waiting_step_is_parked_until_a_run_of_its_dag_ends_or_its_time_runs_out() {
    // Decision 487: no round looks at a `wait_for` step while it waits; a run of the DAG it
    // waits for ending (stored ended, or ending) makes it ready again, and so does its
    // `max_wait` (60 s) running out.
    let (mut dispatcher, db, run_id) =
        with_run(waiting_dag(&json!({"dag": "orders", "lag_ms": 0}), false)).await;
    let ready = |at: Timestamp| {
        let db = db.clone();
        async move {
            db.ready_instances(at)
                .await
                .unwrap()
                .iter()
                .any(|r| r.task_id == id("wait"))
        }
    };
    dispatcher
        .step_into(&InRound::for_tests(), ts(NOW), &mut Vec::new())
        .await
        .unwrap();
    assert!(!ready(later(1)).await, "parked");
    // Another day's run of `orders` ends: looked at, and parked again.
    orders_run(&db, ts("2026-10-20T08:00:00Z"), RunState::Success, later(1)).await;
    assert!(ready(later(1)).await, "a run of its DAG ended");
    dispatcher
        .step_into(&InRound::for_tests(), later(2), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Queued
    );
    assert!(!ready(later(2)).await, "parked again");
    assert!(ready(later(60)).await, "its time ran out");
}

#[tokio::test]
async fn a_wait_for_ends_with_the_run_it_waits_for_and_says_what_it_waits_for_meanwhile() {
    let (mut dispatcher, db, run_id) =
        with_run(waiting_dag(&json!({"dag": "orders", "lag_ms": 0}), false)).await;
    dispatcher
        .step_into(&InRound::for_tests(), ts(NOW), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Queued
    );
    assert_eq!(
        reason_of(&db, &run_id, "wait").await.as_deref(),
        Some("waiting for a run of `orders`; no DAG `orders` is loaded")
    );
    // Another day's run doesn't count; the one planned for the same moment does.
    orders_run(&db, ts("2026-10-20T08:00:00Z"), RunState::Success, later(1)).await;
    dispatcher
        .step_into(&InRound::for_tests(), later(2), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Queued
    );
    let theirs = orders_run(&db, ts(NOW), RunState::Success, later(3)).await;
    dispatcher
        .step_into(&InRound::for_tests(), later(4), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Success
    );
    assert_eq!(output_of(&db, &run_id, "wait").await, json!(theirs));
    assert_ne!(
        state_of(&db, &run_id, "after").await.0,
        TaskInstanceState::Scheduled
    );
}

#[tokio::test]
async fn a_failure_waited_for_fails_the_step_unless_the_dag_takes_it() {
    for routed in [false, true] {
        let (mut dispatcher, db, run_id) =
            with_run(waiting_dag(&json!({"dag": "orders"}), routed)).await;
        dispatcher
            .step_into(&InRound::for_tests(), ts(NOW), &mut Vec::new())
            .await
            .unwrap();
        let theirs = orders_run(&db, ts(NOW), RunState::Failed, later(1)).await;
        dispatcher
            .step_into(&InRound::for_tests(), later(2), &mut Vec::new())
            .await
            .unwrap();
        let (state, _) = state_of(&db, &run_id, "wait").await;
        if routed {
            assert_eq!(state, TaskInstanceState::Success);
            assert_eq!(
                output_of(&db, &run_id, "wait").await,
                json!({"state": "failed", "run_id": theirs})
            );
            assert_eq!(
                state_of(&db, &run_id, "after").await.0,
                TaskInstanceState::Skipped
            );
        } else {
            assert_eq!(state, TaskInstanceState::Failed, "the run goes red");
            assert_eq!(
                state_of(&db, &run_id, "after").await.0,
                TaskInstanceState::UpstreamFailed
            );
        }
    }
}

#[tokio::test]
async fn a_wait_for_with_nothing_to_wait_for_times_out() {
    let (mut dispatcher, db, run_id) = with_run(waiting_dag(
        &json!({"dag": "orders", "task": "load"}),
        false,
    ))
    .await;
    dispatcher
        .step_into(&InRound::for_tests(), ts(NOW), &mut Vec::new())
        .await
        .unwrap();
    dispatcher
        .step_into(&InRound::for_tests(), later(59), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Queued
    );
    dispatcher
        .step_into(&InRound::for_tests(), later(61), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Success
    );
    assert_eq!(
        state_of(&db, &run_id, "after").await.0,
        TaskInstanceState::Skipped
    );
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
            run_id: (*run_id).to_owned(),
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

#[tokio::test]
async fn what_ended_after_its_time_ran_out_doesnt_count_though_seen_late() {
    for lag in [
        json!({"dag": "orders"}),
        json!({"dag": "orders", "lag_ms": 0}),
    ] {
        let (mut dispatcher, db, run_id) = with_run(waiting_dag(&lag, false)).await;
        dispatcher
            .step_into(&InRound::for_tests(), ts(NOW), &mut Vec::new())
            .await
            .unwrap();
        orders_run(&db, ts(NOW), RunState::Success, later(61)).await;
        dispatcher
            .step_into(&InRound::for_tests(), later(62), &mut Vec::new())
            .await
            .unwrap();
        let run = db.run_tasks(&run_id).await.unwrap().unwrap();
        let wait = run
            .instances
            .iter()
            .find(|i| i.task_id == id("wait"))
            .unwrap();
        assert_eq!(
            (wait.state, wait.outcome.as_deref()),
            (TaskInstanceState::Success, Some("TimedOut")),
            "{lag}"
        );
    }
}

#[tokio::test]
async fn a_task_waited_for_counts_once_it_ends_not_when_its_cleanup_reports() {
    let (mut dispatcher, db, run_id) = with_run(waiting_dag(
        &json!({"dag": "orders", "task": "load"}),
        false,
    ))
    .await;
    // `orders` ran before the wait started: its `load` ended then.
    let theirs = orders_run(&db, ts(NOW), RunState::Running, ts(NOW)).await;
    let load = TaskId::new("load").unwrap();
    db.create_instances(
        &theirs,
        &[(load.clone(), -1, TaskInstanceState::Scheduled)],
        ts(NOW),
    )
    .await
    .unwrap();
    let ended = InstanceUpdate {
        task_id: load.clone(),
        map_index: -1,
        state: TaskInstanceState::Success,
        ready_at: None,
        outcome: Some("SUCCESS".to_owned()),
        used_retry: false,
        reason: None,
        map_sizes: None,
    };
    db.update_instances(&theirs, &[ended], ts("2026-10-21T07:59:00Z"))
        .await
        .unwrap();
    dispatcher
        .step_into(&InRound::for_tests(), ts(NOW), &mut Vec::new())
        .await
        .unwrap();
    let instance = db.run_tasks(&theirs).await.unwrap().unwrap().instances[0]
        .id
        .clone();
    db.set_cleanup_result(&instance, schedr_model::CleanupResult::Ok, later(1))
        .await
        .unwrap();
    dispatcher
        .step_into(&InRound::for_tests(), later(2), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Queued
    );
}

#[tokio::test]
async fn a_rerun_on_its_way_is_waited_for() {
    let (mut dispatcher, db, run_id) = with_run(waiting_dag(
        &json!({"dag": "orders", "task": "load", "lag_ms": 0}),
        false,
    ))
    .await;
    let failed = orders_run(&db, ts(NOW), RunState::Running, ts(NOW)).await;
    let load = TaskId::new("load").unwrap();
    db.create_instances(
        &failed,
        &[(load.clone(), -1, TaskInstanceState::Scheduled)],
        ts(NOW),
    )
    .await
    .unwrap();
    let ended = InstanceUpdate {
        task_id: load,
        map_index: -1,
        state: TaskInstanceState::Failed,
        ready_at: None,
        outcome: None,
        used_retry: false,
        reason: None,
        map_sizes: None,
    };
    db.update_instances(&failed, &[ended], ts(NOW))
        .await
        .unwrap();
    db.finish_run(&failed, RunState::Failed, ts(NOW))
        .await
        .unwrap();
    // A rerun for the same moment, queued: its tasks aren't made yet.
    let rerun = orders_run(&db, ts(NOW), RunState::Running, ts(NOW)).await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE runs SET state = 'queued', ended_at = NULL WHERE id = '{rerun}'"
    )))
    .execute(match db.pool() {
        schedr_db::Pool::Sqlite(pool) => pool,
        schedr_db::Pool::Postgres(_) => unreachable!(),
    })
    .await
    .unwrap();
    dispatcher
        .step_into(&InRound::for_tests(), later(1), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Queued
    );
}

#[tokio::test]
async fn a_lag_past_the_times_there_are_matches_nothing() {
    let (mut dispatcher, db, run_id) = with_run(waiting_dag(
        &json!({"dag": "orders", "lag_ms": 9_000_000_000_000_000_i64}),
        false,
    ))
    .await;
    dispatcher
        .step_into(&InRound::for_tests(), ts(NOW), &mut Vec::new())
        .await
        .unwrap();
    orders_run(&db, ts(NOW), RunState::Success, later(1)).await;
    dispatcher
        .step_into(&InRound::for_tests(), later(2), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Queued
    );
}

#[tokio::test]
async fn only_the_newest_run_for_the_moment_decides() {
    // The user's option C: a run started again for the moment replaces the older ones.
    let (mut dispatcher, db, run_id) =
        with_run(waiting_dag(&json!({"dag": "orders", "lag_ms": 0}), false)).await;
    // The newer by `triggered_at` is made first, so the older one has the greater ID: an order
    // by ID alone would pick the older success.
    let again = orders_run(&db, ts(NOW), RunState::Running, ts(NOW)).await;
    let older = orders_run(&db, ts(NOW), RunState::Success, ts(NOW)).await;
    assert!(older > again);
    let pool = match db.pool() {
        schedr_db::Pool::Sqlite(pool) => pool.clone(),
        schedr_db::Pool::Postgres(_) => unreachable!(),
    };
    let earlier = schedr_db::db_time(later(-60));
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE runs SET triggered_at = '{earlier}' WHERE id = '{older}'"
    )))
    .execute(&pool)
    .await
    .unwrap();
    let set = |state: &str, ended: &str| {
        format!("UPDATE runs SET state = '{state}', ended_at = {ended} WHERE id = '{again}'")
    };
    sqlx::query(sqlx::AssertSqlSafe(set("running", "NULL")))
        .execute(&pool)
        .await
        .unwrap();
    dispatcher
        .step_into(&InRound::for_tests(), later(1), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Queued,
        "the older success doesn't count while the newer one runs"
    );
    let ended = format!("'{}'", schedr_db::db_time(later(2)));
    sqlx::query(sqlx::AssertSqlSafe(set("failed", &ended)))
        .execute(&pool)
        .await
        .unwrap();
    dispatcher
        .step_into(&InRound::for_tests(), later(3), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Failed,
        "the newer one failed: not routed, the step fails"
    );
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

#[tokio::test]
async fn a_sensor_waiting_for_a_run_is_called_once_it_ends_and_then_for_a_newer_one() {
    let (mut dispatcher, db, run_id) =
        with_run(run_sensor_dag(&json!({"dag": "orders", "lag_ms": 0}))).await;
    // Nothing of `orders` yet: no call, no slot; it says what it waits for.
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap()
            .len(),
        0
    );
    let (state, _) = state_of(&db, &run_id, "wait").await;
    assert_eq!(state, TaskInstanceState::Queued);
    let failed = orders_run(&db, ts(NOW), RunState::Failed, later(1)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(2))
        .await
        .unwrap();
    assert_eq!(
        out.len(),
        1,
        "called once the run ended, whatever its state"
    );
    let run = handed_run(&out[0]);
    assert_eq!(
        (&run["run_id"], &run["dag_id"], &run["state"]),
        (&json!(failed), &json!("orders"), &json!("failed"))
    );
    assert_eq!(
        run["planned_for"],
        json!({"$datetime": ts(NOW).to_string()})
    );
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&attempt), later(2))
        .await
        .unwrap();
    let not_yet = pb::Finished {
        outcome: "NotYet".to_owned(),
        ..finished(&attempt, pb::AttemptStatus::Success, &json!(null))
    };
    dispatcher
        .finished(&InRound::for_tests(), "w1", &not_yet, later(3))
        .await
        .unwrap();
    let tasks = db.run_tasks(&run_id).await.unwrap().unwrap();
    let wait = tasks
        .instances
        .iter()
        .find(|i| i.task_id == id("wait"))
        .unwrap();
    assert_eq!(
        (wait.state, wait.retries_used),
        (TaskInstanceState::Queued, 0),
        "no retry used"
    );
    // The same run isn't given again: it waits for a newer one for the moment.
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(4))
            .await
            .unwrap()
            .len(),
        0
    );
    let again = orders_run(&db, ts(NOW), RunState::Success, later(5)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(6))
        .await
        .unwrap();
    assert_eq!(handed_run(&out[0])["run_id"], json!(again));
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&attempt), later(6))
        .await
        .unwrap();
    let done = finished(&attempt, pb::AttemptStatus::Success, &json!("rows"));
    dispatcher
        .finished(&InRound::for_tests(), "w1", &done, later(7))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Success
    );
}

#[tokio::test]
async fn a_sensor_waiting_for_a_run_times_out_from_when_it_began_to_wait() {
    let (mut dispatcher, db, run_id) =
        with_run(run_sensor_dag(&json!({"dag": "orders", "task": "load"}))).await;
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap()
            .len(),
        0
    );
    // Without `lag`, the next to end after it began waiting; and its task's output comes too.
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(59))
            .await
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(61))
            .await
            .unwrap()
            .len(),
        0
    );
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    let wait = run
        .instances
        .iter()
        .find(|i| i.task_id.as_str() == "wait")
        .unwrap();
    assert_eq!(
        (wait.state, wait.outcome.as_deref()),
        (TaskInstanceState::Success, Some("TimedOut"))
    );
}

#[tokio::test]
async fn a_sensor_retried_after_its_function_raised_gets_the_same_run() {
    // Codex's review of M4.11d2: the retry got a newer run, hiding the one it failed on.
    let mut dag =
        serde_json::to_value(run_sensor_dag(&json!({"dag": "orders", "lag_ms": 0}))).unwrap();
    dag["tasks"][0]["settings"]["retries"] = json!(1);
    dag["tasks"][0]["settings"]["retry_delay_ms"] = json!(0);
    let (mut dispatcher, db, _) = with_run(serde_json::from_value(dag).unwrap()).await;
    let first = orders_run(&db, ts(NOW), RunState::Failed, later(1)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(2))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&attempt), later(2))
        .await
        .unwrap();
    let raised = finished(&attempt, pb::AttemptStatus::Failed, &json!(null));
    dispatcher
        .finished(&InRound::for_tests(), "w1", &raised, later(3))
        .await
        .unwrap();
    orders_run(&db, ts(NOW), RunState::Success, later(4)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(5))
        .await
        .unwrap();
    assert_eq!(handed_run(&out[0])["run_id"], json!(first));
}

#[tokio::test]
async fn a_sensor_timing_out_while_it_waits_is_done_whole_though_a_write_fails() {
    // Codex's review of M4.11d2: its attempt ended, the step left `running` with none open.
    let waiting = || async {
        let (mut dispatcher, db, run_id) =
            with_run(run_sensor_dag(&json!({"dag": "orders"}))).await;
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap();
        (dispatcher, db, run_id)
    };
    let (mut dispatcher, db, _) = waiting().await;
    db.count_writes();
    dispatcher
        .step(&InRound::for_tests(), later(61))
        .await
        .unwrap();
    let writes = db.writes();
    assert!(writes >= 2, "{writes}");
    for nth in 1..=writes {
        let (mut dispatcher, db, run_id) = waiting().await;
        db.fail_write(nth);
        let _ = dispatcher.step(&InRound::for_tests(), later(61)).await;
        db.fail_write(0);
        dispatcher
            .step(&InRound::for_tests(), later(62))
            .await
            .unwrap();
        let run = db.run_tasks(&run_id).await.unwrap().unwrap();
        let wait = run
            .instances
            .iter()
            .find(|i| i.task_id == id("wait"))
            .unwrap();
        assert_eq!(
            (wait.state, wait.outcome.as_deref()),
            (TaskInstanceState::Success, Some("TimedOut")),
            "write {nth}"
        );
    }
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
    db.create_instances(&run, &instances, ts(NOW))
        .await
        .unwrap();
    let stored = db.run_tasks(&run).await.unwrap().unwrap();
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

#[tokio::test]
async fn a_sensors_run_ending_within_its_wait_is_handed_though_seen_on_the_deadline() {
    // Grok's review of M4.11d2: found, then timed out before the call.
    let (mut dispatcher, db, _) =
        with_run(run_sensor_dag(&json!({"dag": "orders", "lag_ms": 0}))).await;
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let ended = orders_run(&db, ts(NOW), RunState::Success, later(59)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(60))
        .await
        .unwrap();
    assert_eq!(handed_run(&out[0])["run_id"], json!(ended));
    let task: Json = serde_json::from_slice(&assignment(&out[0]).task_json).unwrap();
    assert_eq!(
        task["max_wait_ms"],
        json!(60_000),
        "the call gets the least it is given"
    );
}

#[tokio::test]
async fn a_sensor_is_handed_another_dags_output_masked_and_a_mapped_tasks_as_a_list() {
    // Grok's review of M4.11d2: the API masks what the sensor got whole; a mapped task's came null.
    let (mut dispatcher, db, _) = with_run(run_sensor_dag(
        &json!({"dag": "orders", "task": "load", "lag_ms": 0}),
    ))
    .await;
    let secret = json!({"password": "hunter2", "dsn": "postgres://u:s3cret@db/app", "rows": 3});
    orders_with_load(&db, later(1), Some(&secret), &[]).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(2))
        .await
        .unwrap();
    assert_eq!(
        handed_run(&out[0])["output"],
        json!({"password": "****", "dsn": "postgres://u:****@db/app", "rows": 3})
    );
    let (mut dispatcher, db, _) = with_run(run_sensor_dag(
        &json!({"dag": "orders", "task": "load", "lag_ms": 0}),
    ))
    .await;
    orders_with_load(&db, later(1), None, &[json!({"n": 7}), json!({"n": 8})]).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(2))
        .await
        .unwrap();
    assert_eq!(handed_run(&out[0])["output"], json!([{"n": 7}, {"n": 8}]));
}

#[tokio::test]
async fn a_sensor_waits_from_when_it_was_queued_and_an_idle_round_writes_nothing() {
    // Grok's review of M4.11d2: from the first round that looked, and a write every round.
    let (mut dispatcher, db, run_id) = with_run(run_sensor_dag(&json!({"dag": "orders"}))).await;
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let pool = match db.pool() {
        schedr_db::Pool::Sqlite(pool) => pool.clone(),
        schedr_db::Pool::Postgres(_) => unreachable!(),
    };
    sqlx::query("UPDATE task_instances SET waiting_since = NULL")
        .execute(&pool)
        .await
        .unwrap();
    let tasks = db.run_tasks(&run_id).await.unwrap().unwrap();
    let wait = tasks
        .instances
        .iter()
        .find(|i| i.task_id == id("wait"))
        .unwrap();
    let since = db
        .sensor_wait(&wait.id, later(5), schedr_db::run_of::WaitBy::Turn)
        .await
        .unwrap()
        .unwrap()
        .since;
    assert_eq!(
        since,
        ts(NOW),
        "from when it was queued, not the round that looked"
    );
    db.count_writes();
    dispatcher
        .step(&InRound::for_tests(), later(6))
        .await
        .unwrap();
    assert_eq!(db.writes(), 0, "an idle round only reads");
}

#[test]
fn an_assignment_over_what_a_worker_takes_is_never_sent() {
    let message = pb::MasterMessage {
        message: Some(pb::master_message::Message::AssignTask(pb::AssignTask {
            task_json: vec![b'x'; 2000],
            ..pb::AssignTask::default()
        })),
        clock: None,
    };
    // The clock `deliver` stamps on it counts, at its largest (B157).
    let stamped = pb::MasterMessage {
        clock: Some(pb::MasterClock {
            timeline: u64::MAX,
            master_ms: i64::MIN,
            heard_sequence: u64::MAX,
            wall_ms: i64::MIN,
            lease_epoch: i64::MIN,
            sequence: u64::MAX,
        }),
        ..message.clone()
    };
    let size = prost::Message::encoded_len(&stamped);
    assert_eq!(
        super::too_big_to_send(&message, size),
        None,
        "exactly the limit fits"
    );
    assert_eq!(super::too_big_to_send(&stamped, size), None);
    let why = super::too_big_to_send(&message, size - 1).unwrap();
    assert!(why.contains(&format!("{size} bytes")) && why.contains("[grpc] max_message_size"));
}

#[tokio::test]
async fn inputs_under_the_inline_limit_that_take_the_assignment_over_go_separately() {
    // B157: inputs inline up to 4 MiB, the task and its run on top: over what a worker takes,
    // the task failed `inputs_too_large`; the worker fetches them instead.
    let (dispatcher, db, run_id) = with_run(dag(0)).await;
    let mut dispatcher = dispatcher.with_max_message_size(64 * 1024);
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let extract = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&extract), ts(NOW))
        .await
        .unwrap();
    let big = json!("x".repeat(70 * 1024));
    dispatcher
        .finished(
            &InRound::for_tests(),
            "w1",
            &finished(&extract, pb::AttemptStatus::Success, &big),
            ts(NOW),
        )
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let load = assignment(&out[0]);
    assert_eq!(load.task_id, "load");
    assert!(load.inputs_external && load.inputs_json.is_empty());
    assert_ne!(
        state_of(&db, &run_id, "load").await.0,
        TaskInstanceState::Failed
    );
    let fetched = super::attempt_inputs(&db, &load.attempt_id)
        .await
        .unwrap()
        .unwrap();
    let inputs: Json = serde_json::from_slice(&fetched).unwrap();
    assert_eq!(inputs, json!({"extract": big}));
}

#[tokio::test]
async fn an_event_posted_after_the_wait_ran_out_doesnt_count_though_seen_late() {
    // Codex's review: seen a round late, it ended the wait `SUCCESS`.
    let (mut dispatcher, db, run_id) =
        with_run(event_waiting_dag(Some(&json!({"literal": "o-1"})))).await;
    dispatcher
        .step_into(&InRound::for_tests(), ts(NOW), &mut Vec::new())
        .await
        .unwrap();
    post_paid(&db, "o-1", later(70)).await;
    dispatcher
        .step_into(&InRound::for_tests(), later(75), &mut Vec::new())
        .await
        .unwrap();
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    let wait = run
        .instances
        .iter()
        .find(|i| i.task_id == id("wait"))
        .unwrap();
    assert_eq!(wait.outcome.as_deref(), Some("TimedOut"));
}

#[tokio::test]
async fn a_wait_s_key_from_a_parameter_reads_a_tuple_as_the_runner_does() {
    // Codex's review: a tuple parameter is stored `{"$tuple": [...]}`.
    let key = json!({"ref": {"kind": "param", "path": ["orders", 0]}});
    let (mut dispatcher, db, run_id) = with_run(event_waiting_dag(Some(&key))).await;
    let pool = match db.pool() {
        schedr_db::Pool::Sqlite(pool) => pool.clone(),
        schedr_db::Pool::Postgres(_) => unreachable!(),
    };
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"UPDATE runs SET params = '{{"orders": {{"$tuple": ["o-1"]}}}}' WHERE id = '{run_id}'"#
    )))
    .execute(&pool)
    .await
    .unwrap();
    post_paid(&db, "o-1", later(1)).await;
    dispatcher
        .step_into(&InRound::for_tests(), later(2), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Success
    );
}

#[tokio::test]
async fn a_wait_s_key_from_a_field_named_as_a_secret_is_hidden_in_its_reason() {
    // Grok's review: the run's page hides `params.token`; its reason showed it.
    let key = json!({"ref": {"kind": "param", "path": ["token"]}});
    let (mut dispatcher, db, run_id) = with_run(event_waiting_dag(Some(&key))).await;
    let pool = match db.pool() {
        schedr_db::Pool::Sqlite(pool) => pool.clone(),
        schedr_db::Pool::Postgres(_) => unreachable!(),
    };
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"UPDATE runs SET params = '{{"token": "sk-live-SECRETVALUE"}}' WHERE id = '{run_id}'"#
    )))
    .execute(&pool)
    .await
    .unwrap();
    dispatcher
        .step_into(&InRound::for_tests(), later(1), &mut Vec::new())
        .await
        .unwrap();
    let reason = reason_of(&db, &run_id, "wait").await;
    assert_eq!(
        reason.as_deref(),
        Some("waiting for event `paid` with key `****`")
    );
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

#[tokio::test]
async fn a_sensor_waiting_for_an_event_is_called_with_it_and_then_with_a_later_one() {
    let (mut dispatcher, db, run_id) = with_run(event_sensor_dag()).await;
    post_paid(&db, "o-1", later(-1)).await;
    post_paid(&db, "o-2", later(1)).await;
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(1))
            .await
            .unwrap()
            .len(),
        0,
        "one before its run, and another key"
    );
    post_paid(&db, "o-1", later(2)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(3))
        .await
        .unwrap();
    assert_eq!(out.len(), 1);
    let first = handed_run(&out[0]);
    assert_eq!(
        (&first["key"], &first["data"]["amount"]),
        (&json!("o-1"), &json!(40))
    );
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&attempt), later(3))
        .await
        .unwrap();
    let not_yet = pb::Finished {
        outcome: "NotYet".to_owned(),
        ..finished(&attempt, pb::AttemptStatus::Success, &json!(null))
    };
    dispatcher
        .finished(&InRound::for_tests(), "w1", &not_yet, later(4))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(5))
            .await
            .unwrap()
            .len(),
        0,
        "not the same event again"
    );
    post_paid(&db, "o-1", later(6)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(7))
        .await
        .unwrap();
    assert_eq!(out.len(), 1, "a later one");
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&attempt), later(7))
        .await
        .unwrap();
    let done = finished(&attempt, pb::AttemptStatus::Success, &json!("rows"));
    dispatcher
        .finished(&InRound::for_tests(), "w1", &done, later(8))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, &run_id, "wait").await.0,
        TaskInstanceState::Success
    );
}

#[tokio::test]
async fn a_sensor_that_said_not_yet_still_sees_an_event_committed_late_with_an_earlier_time() {
    // B185: two posts overlap; the later-timed one commits first and is handed, `NOT_YET`; the
    // earlier-timed one, committed after, sat behind the sensor's cursor and was never given.
    let (mut dispatcher, db, _run_id) = with_run(event_sensor_dag()).await;
    post_paid(&db, "o-1", later(5)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(6))
        .await
        .unwrap();
    assert_eq!(out.len(), 1);
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&attempt), later(6))
        .await
        .unwrap();
    let not_yet = pb::Finished {
        outcome: "NotYet".to_owned(),
        ..finished(&attempt, pb::AttemptStatus::Success, &json!(null))
    };
    dispatcher
        .finished(&InRound::for_tests(), "w1", &not_yet, later(7))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(8))
            .await
            .unwrap()
            .len(),
        0,
        "not it again"
    );
    // Posted at 3 s, committed now.
    post_paid(&db, "o-1", later(3)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(9))
        .await
        .unwrap();
    assert_eq!(out.len(), 1, "the late one is handed");
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&attempt), later(9))
        .await
        .unwrap();
    dispatcher
        .finished(
            &InRound::for_tests(),
            "w1",
            &not_yet_of(&attempt),
            later(10),
        )
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(11))
            .await
            .unwrap()
            .len(),
        0,
        "and only once"
    );
}

fn not_yet_of(attempt: &str) -> pb::Finished {
    pb::Finished {
        outcome: "NotYet".to_owned(),
        ..finished(attempt, pb::AttemptStatus::Success, &json!(null))
    }
}

#[tokio::test]
async fn a_sensor_waiting_for_an_event_that_doesnt_come_times_out() {
    let (mut dispatcher, db, run_id) = with_run(event_sensor_dag()).await;
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(61))
            .await
            .unwrap()
            .len(),
        0
    );
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    let wait = run
        .instances
        .iter()
        .find(|i| i.task_id.as_str() == "wait")
        .unwrap();
    assert_eq!(
        (wait.state, wait.outcome.as_deref()),
        (TaskInstanceState::Success, Some("TimedOut"))
    );
}

#[tokio::test]
async fn a_sensor_isn_t_given_an_event_posted_after_its_wait_ran_out() {
    // As for the node (Codex's review of part 1).
    let (mut dispatcher, db, run_id) = with_run(event_sensor_dag()).await;
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap()
            .len(),
        0
    );
    post_paid(&db, "o-1", later(70)).await;
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(75))
            .await
            .unwrap()
            .len(),
        0
    );
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    let wait = run
        .instances
        .iter()
        .find(|i| i.task_id == id("wait"))
        .unwrap();
    assert_eq!(wait.outcome.as_deref(), Some("TimedOut"));
}

/// F14's review: a moved cleanup isn't taken back while its worker may come back with it
/// finished (disconnected, or read back by a restarted master), as an attempt isn't.
#[tokio::test]
async fn a_moved_cleanup_isnt_taken_back_while_its_worker_may_come_back() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_to_w2(&mut dispatcher).await;
    dispatcher.worker_disconnected("w2");
    dispatcher
        .expire(&InRound::for_tests(), later(1200))
        .await
        .unwrap();
    assert_eq!(db.attempt(&attempt).await.unwrap().unwrap().worker_id, "w2");

    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_to_w2(&mut dispatcher).await;
    dispatcher.worker_away("w2");
    dispatcher
        .expire(&InRound::for_tests(), later(1200))
        .await
        .unwrap();
    assert_eq!(db.attempt(&attempt).await.unwrap().unwrap().worker_id, "w2");
}

/// F14's review: the attempts of a worker that may come back don't fill a round's expiries,
/// so a connected worker's assignment it showed it never started is still taken back.
#[tokio::test]
async fn attempts_of_a_worker_that_may_come_back_dont_fill_a_rounds_expiries() {
    let width = EXPIRIES_PER_ROUND + 1;
    let tasks: Vec<Json> = (0..width)
        .map(|i| task(&format!("t{i:03}"), &json!({}), 0))
        .collect();
    let wide: Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1, "tasks": tasks, "edges": []
    }))
    .unwrap();
    let (mut dispatcher, db, _run_id) = with_run(wide).await;
    let slots = u32::try_from(EXPIRIES_PER_ROUND).unwrap();
    dispatcher
        .register("w1", "i1", &[], slots, ts(NOW))
        .await
        .unwrap();
    while !dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap()
        .is_empty()
    {}
    dispatcher.worker_disconnected("w1");
    dispatcher
        .register("w2", "i1", &[], 1, later(1))
        .await
        .unwrap();
    dispatcher
        .step(&InRound::for_tests(), later(1))
        .await
        .unwrap();
    let on_w2 = db.open_attempts(Some("w2")).await.unwrap();
    assert_eq!(on_w2.len(), 1);
    handled_unstarted(&dispatcher, "w2", &[&on_w2[0].id]);
    dispatcher
        .expire(&InRound::for_tests(), later(30))
        .await
        .unwrap();
    let stored = db.attempt(&on_w2[0].id).await.unwrap().unwrap();
    assert_eq!(stored.status, Some(AttemptStatus::AssignmentExpired));
    assert_eq!(
        db.open_attempts(Some("w1")).await.unwrap().len(),
        EXPIRIES_PER_ROUND
    );
}

/// Batch A's review: a moved cleanup adopted while that couldn't be recorded is kept, as an
/// attempt is: its worker runs it.
#[tokio::test]
async fn a_moved_cleanup_adopted_unrecorded_isnt_taken_back() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_to_w2(&mut dispatcher).await;
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query(
        "CREATE TRIGGER refuse_adoption BEFORE UPDATE ON attempts \
         WHEN OLD.moved_at IS NOT NULL AND NEW.moved_at IS NULL \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .execute(pool)
    .await
    .unwrap();
    let _ = dispatcher.adopt("w2", &attempt, later(5)).await;
    dispatcher
        .expire(&InRound::for_tests(), later(1200))
        .await
        .unwrap();
    assert_eq!(db.attempt(&attempt).await.unwrap().unwrap().worker_id, "w2");
}

/// Twenty independent tasks, each with a downstream reading its output, all started on `w1`
/// (20 slots): the dispatcher, the database, the run and the attempts.
async fn twenty_started() -> (Dispatcher, Database, String, Vec<String>) {
    let (mut dispatcher, db, run_id, attempts) = twenty_assigned().await;
    for attempt in &attempts {
        dispatcher
            .started("w1", &started(attempt), ts(NOW))
            .await
            .unwrap();
    }
    (dispatcher, db, run_id, attempts)
}

/// [`twenty_started`] before any `Started`.
async fn twenty_assigned() -> (Dispatcher, Database, String, Vec<String>) {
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
        .register("w1", "i1", &[], 20, ts(NOW))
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

#[tokio::test]
async fn a_turns_starts_take_a_write_for_each_start_method_and_answer_as_one_by_one() {
    // M5.1d: twenty `Started`s (half forked), a repeat and an unknown attempt, together and
    // one by one: the same starts stored, the same cancel answered, two writes instead of one
    // for each.
    let group = |attempts: &[String]| -> Vec<pb::Started> {
        let mut group: Vec<pb::Started> = attempts
            .iter()
            .enumerate()
            .map(|(n, a)| pb::Started {
                start_method: if n % 2 == 0 {
                    pb::StartMethod::Fork
                } else {
                    pb::StartMethod::Spawn
                }
                .into(),
                ..started(a)
            })
            .collect();
        group.push(started(&attempts[0]));
        group.push(started("0190d0b4-0000-7000-8000-000000000000"));
        group
    };
    let stored = |db: Database, attempts: Vec<String>| async move {
        let refs: Vec<&str> = attempts.iter().map(String::as_str).collect();
        let mut rows: Vec<(usize, bool)> = db
            .attempts_by_ids(&refs)
            .await
            .unwrap()
            .into_iter()
            .map(|a| {
                (
                    attempts.iter().position(|id| *id == a.id).unwrap(),
                    a.started,
                )
            })
            .collect();
        rows.sort_unstable();
        rows
    };
    let (mut alone, alone_db, _, alone_attempts) = twenty_assigned().await;
    alone_db.count_writes();
    let mut one_by_one = Vec::new();
    for started in group(&alone_attempts) {
        one_by_one.extend(alone.started("w1", &started, ts(NOW)).await.unwrap());
    }
    let alone_writes = alone_db.writes();
    let (mut together, db, _, attempts) = twenty_assigned().await;
    db.count_writes();
    let answered = together
        .started_group("w1", &group(&attempts), ts(NOW))
        .await
        .unwrap();
    assert!(db.writes() <= 2, "{} writes together", db.writes());
    assert!(alone_writes >= 20, "{alone_writes} writes one by one");
    let cancelled = |out: &[Outgoing]| -> Vec<String> {
        out.iter()
            .map(|o| match &o.message.message {
                Some(pb::master_message::Message::CancelAttempt(c)) => c.attempt_id.clone(),
                other => panic!("expected a cancel: {other:?}"),
            })
            .collect()
    };
    assert_eq!(cancelled(&answered), cancelled(&one_by_one));
    assert_eq!(cancelled(&answered).len(), 1, "the unknown attempt");
    assert_eq!(
        stored(db, attempts).await,
        stored(alone_db, alone_attempts).await
    );
}

#[tokio::test]
async fn a_repeated_finish_in_a_later_group_is_acknowledged_without_a_write() {
    // M5.1d: a result sent again before its acknowledgement came (scenario 23: about 360 of
    // 500) was taken alone, its attempt read again and its end written to no effect.
    let (mut dispatcher, db, run_id, attempts) = twenty_started().await;
    let success = finished(&attempts[0], pb::AttemptStatus::Success, &json!(1));
    dispatcher
        .finished_group(
            &InRound::for_tests(),
            "w1",
            std::slice::from_ref(&success),
            ts(NOW),
        )
        .await
        .unwrap();
    db.count_writes();
    let acks = dispatcher
        .finished_group(&InRound::for_tests(), "w1", &[success], ts(NOW))
        .await
        .unwrap();
    assert_eq!(acks.len(), 1);
    assert_eq!(db.writes(), 0);
    assert_eq!(
        state_of(&db, &run_id, "e0").await.0,
        TaskInstanceState::Success
    );
}

#[tokio::test]
async fn a_turns_finishes_take_a_few_writes_not_a_few_each() {
    // M4B.4 (decision 396, B184): twenty `Finished`s of one run, together: ended in one
    // statement, their outputs in one, the run moved forward once; one by one, several writes
    // each. Both leave the run the same.
    let (mut alone, alone_db, alone_run, attempts) = twenty_started().await;
    alone_db.count_writes();
    for attempt in &attempts {
        alone
            .finished(
                &InRound::for_tests(),
                "w1",
                &finished(attempt, pb::AttemptStatus::Success, &json!(1)),
                ts(NOW),
            )
            .await
            .unwrap();
    }
    let one_by_one = alone_db.writes();
    let (mut together, db, run_id, attempts) = twenty_started().await;
    let group: Vec<pb::Finished> = attempts
        .iter()
        .map(|a| finished(a, pb::AttemptStatus::Success, &json!(1)))
        .collect();
    db.count_writes();
    let acks = together
        .finished_group(&InRound::for_tests(), "w1", &group, ts(NOW))
        .await
        .unwrap();
    let grouped = db.writes();
    assert_eq!(acks.len(), 20);
    assert!(grouped <= 5, "{grouped} writes for 20 together");
    assert!(one_by_one >= 3 * 20, "{one_by_one} writes one by one");
    let states = |run: Option<schedr_db::instances::RunTasks>| -> Vec<(String, i32, String)> {
        let mut states: Vec<_> = run
            .unwrap()
            .instances
            .into_iter()
            .map(|i| (i.task_id.to_string(), i.map_index, i.state.to_string()))
            .collect();
        states.sort();
        states
    };
    assert_eq!(
        states(db.run_tasks(&run_id).await.unwrap()),
        states(alone_db.run_tasks(&alone_run).await.unwrap())
    );
    assert_eq!(
        db.run_task_output(&run_id, &id("e7")).await.unwrap(),
        Some(("SUCCESS".to_owned(), json!(1)))
    );
}

#[tokio::test]
async fn a_group_of_finishes_takes_the_uncommon_ones_alone_and_a_repeat_once() {
    // M4B.4: another worker's result is ignored (B46), a repeat acknowledged, both still
    // answered; the rest stored together.
    let (mut dispatcher, db, run_id, attempts) = twenty_started().await;
    let success = |a: &str| finished(a, pb::AttemptStatus::Success, &json!(1));
    let group = vec![
        success(&attempts[0]),
        success(&attempts[0]),
        success(&attempts[1]),
    ];
    let acks = dispatcher
        .finished_group(&InRound::for_tests(), "w1", &group, ts(NOW))
        .await
        .unwrap();
    assert_eq!(acks.len(), 3);
    let foreign = dispatcher
        .finished_group(
            &InRound::for_tests(),
            "w2",
            &[success(&attempts[2])],
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(foreign.len(), 1);
    assert_eq!(
        state_of(&db, &run_id, "e0").await.0,
        TaskInstanceState::Success
    );
    assert_eq!(
        state_of(&db, &run_id, "e1").await.0,
        TaskInstanceState::Success
    );
    assert_eq!(
        state_of(&db, &run_id, "e2").await.0,
        TaskInstanceState::Running
    );
    assert_eq!(
        db.attempts_by_ids(&[attempts[2].as_str()]).await.unwrap()[0].status,
        None
    );
}

#[tokio::test]
async fn an_uncommon_failure_before_a_siblings_success_isnt_undone_by_the_reads_before_the_lock() {
    // Codex's review of M5.2c: the batch's run read before the lock; instance 0's
    // `task_not_found` (alone, it fails the step and cancels its sibling) comes first, then
    // instance 1's success. The success must see the failure's writes: cancelled, its output
    // not stored, not a success on the run as read before them.
    let mut fetch = task("fetch", &json!({}), 0);
    fetch["expand"] = json!({"product": [{"name": "n", "value": {"literal": [1, 2]}}]});
    let mapped: Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1, "tasks": [fetch], "edges": []
    }))
    .unwrap();
    let (mut dispatcher, db, run_id) = with_run(mapped).await;
    let round = InRound::for_tests();
    let out = dispatcher.step(&round, ts(NOW)).await.unwrap();
    let ids: Vec<String> = out
        .iter()
        .map(|o| assignment(o).attempt_id.clone())
        .collect();
    for id in &ids {
        dispatcher
            .started("w1", &started(id), ts(NOW))
            .await
            .unwrap();
    }
    let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    let by_index: BTreeMap<i32, String> = db
        .attempts_by_ids(&refs)
        .await
        .unwrap()
        .into_iter()
        .map(|a| (a.map_index, a.id))
        .collect();
    dispatcher.give_results_reads(ResultsReads::read(&db, &refs).await.unwrap());
    let gone = pb::Finished {
        error_kind: schedr_model::runner::TASK_NOT_FOUND.to_owned(),
        ..finished(&by_index[&0], pb::AttemptStatus::Failed, &json!(null))
    };
    let success = finished(&by_index[&1], pb::AttemptStatus::Success, &json!(7));
    dispatcher
        .finished_batch(&round, &[("w1", &[gone, success])], ts(NOW))
        .await
        .unwrap();
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    let one = run.instances.iter().find(|i| i.map_index == 1).unwrap();
    assert_eq!(one.state, TaskInstanceState::Cancelled);
    assert_eq!(db.output(&one.id).await.unwrap(), None);
}

#[tokio::test]
async fn an_id_conflict_stored_after_the_assign_reads_holds_its_tasks() {
    // Codex's review of M5.2c: the assign part's reads taken, then a parse upload stores an ID
    // conflict before the lock; the DAGs held are read under it, so its tasks stay queued.
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let round = InRound::for_tests();
    let mut out = Vec::new();
    dispatcher.prepare(&round, ts(NOW), &mut out).await.unwrap();
    let reads = AssignReads::read(&db, ts(NOW), 100).await.unwrap();
    assert_eq!(reads.ready.len(), 1, "`extract` ready when read");
    let conflict = DagChange::Conflict {
        dag_id: DagId::new("sync").unwrap(),
        places: Vec::new(),
        pause: false,
    };
    db.apply_dag_changes(&[conflict], ts(NOW)).await.unwrap();
    dispatcher.give_reads(reads);
    dispatcher
        .assign_round(&round, ts(NOW), &mut out)
        .await
        .unwrap();
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(
        state_of(&db, &run_id, "extract").await.0,
        TaskInstanceState::Queued
    );
}

#[tokio::test]
async fn an_uncommon_failure_after_a_mapped_siblings_success_leaves_the_success() {
    // Grok's review of M4B.4: instance 1's success, then instance 0's `task_not_found` (no
    // retries left: off the common path, it fails the step). Together, the failure was taken
    // first and the success stored `cancelled`, its output dropped; as one by one, it stays.
    let mut fetch = task("fetch", &json!({}), 0);
    fetch["expand"] = json!({"product": [{"name": "n", "value": {"literal": [1, 2]}}]});
    let mapped: Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1, "tasks": [fetch], "edges": []
    }))
    .unwrap();
    let (mut dispatcher, db, run_id) = with_run(mapped).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let ids: Vec<String> = out
        .iter()
        .map(|o| assignment(o).attempt_id.clone())
        .collect();
    for id in &ids {
        dispatcher
            .started("w1", &started(id), ts(NOW))
            .await
            .unwrap();
    }
    let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    let by_index: BTreeMap<i32, String> = db
        .attempts_by_ids(&refs)
        .await
        .unwrap()
        .into_iter()
        .map(|a| (a.map_index, a.id))
        .collect();
    let success = finished(&by_index[&1], pb::AttemptStatus::Success, &json!(7));
    let gone = pb::Finished {
        error_kind: schedr_model::runner::TASK_NOT_FOUND.to_owned(),
        ..finished(&by_index[&0], pb::AttemptStatus::Failed, &json!(null))
    };
    dispatcher
        .finished_group(&InRound::for_tests(), "w1", &[success, gone], ts(NOW))
        .await
        .unwrap();
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    let one = run.instances.iter().find(|i| i.map_index == 1).unwrap();
    assert_eq!(one.state, TaskInstanceState::Success);
    assert_eq!(
        db.output(&one.id).await.unwrap(),
        Some(("SUCCESS".to_owned(), json!(7)))
    );
}

/// B304 (Grok, from chaos seed 7): the worker a cleanup moved from reporting it *not needed*
/// (its gate dropped by the master's `Kill`, so it never ran) doesn't stand for the cleanup: the
/// move still waits, and another worker gets it. Decision 282 counts only a cleanup that ran.
#[tokio::test]
async fn a_not_needed_report_while_a_cleanup_waits_to_move_is_ignored() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    let mut not_needed = cleaned(&attempt);
    not_needed.cleanup = Some(pb::CleanupResult {
        status: pb::CleanupStatus::NotNeeded.into(),
        ..pb::CleanupResult::default()
    });
    dispatcher
        .finished(&InRound::for_tests(), "w1", &not_needed, ts(NOW))
        .await
        .unwrap();
    let stored = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(
        (stored.status, stored.worker_id.as_str()),
        (None, ""),
        "the move still waits"
    );
    // Nor taken as the rest of its handles (agy's review of B304): still owed by w1.
    assert_eq!(
        db.rest_owed_by(&attempt).await.unwrap().as_deref(),
        Some("w1"),
        "the rest still owed"
    );
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert!(
        out.iter().any(|o| assignment(o).cleanup_only.is_some()),
        "another worker gets the cleanup: {out:?}"
    );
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
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .register("w1", "i2", &[], 2, ts(NOW))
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

/// Decision 535: a worker's earlier hold and its moved cleanup's in one batch are two
/// reports, each judged on its own: the stale one changes nothing, the current one ends it
/// (agy's fourth review of B304: the second, the same attempt's, was dropped as a repeat).
#[tokio::test]
async fn a_stale_hold_and_the_current_one_in_one_batch_are_each_judged() {
    let (mut dispatcher, db, run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_back_to_w1(&mut dispatcher).await;
    let mut stale = cleaned(&attempt);
    stale.cleanup = Some(pb::CleanupResult {
        status: pb::CleanupStatus::NotNeeded.into(),
        ..pb::CleanupResult::default()
    });
    let current = held(cleaned(&attempt), 1);
    let group = [stale, current];
    dispatcher
        .finished_batch(&InRound::for_tests(), &[("w1", &group)], later(601))
        .await
        .unwrap();
    let extract = extract_instance(&db, &run_id).await;
    assert_eq!(
        extract.cleanup_result,
        Some(CleanupResult::Ok),
        "the current hold's report ended it"
    );
}

/// Decision 535: handles come only from the attempt's current hold; a dying earlier run's,
/// under the attempt's own ID, aren't added to the moved cleanup's (agy's fourth review).
#[tokio::test]
async fn handles_of_an_earlier_hold_are_not_the_moved_cleanups() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_back_to_w1(&mut dispatcher).await;
    let stale = handles_of(&attempt, 0, &[job("late")]);
    dispatcher.handles_added("w1", &stale).await.unwrap();
    assert_eq!(db.cleanup_handles(&attempt).await.unwrap().len(), 0);
}

/// Decision 535: a worker holding a moved cleanup that reports only its earlier hold at
/// registration hasn't reported the cleanup: unstarted, it is taken back (agy's fourth
/// review: the attempt's ID alone counted as reporting it, and it stayed open).
#[tokio::test]
async fn reporting_an_earlier_hold_is_not_reporting_the_moved_cleanup() {
    let (mut dispatcher, _db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_back_to_w1(&mut dispatcher).await;
    let only_stale = BTreeSet::from([attempt.as_str()]);
    let found = dispatcher
        .unreported_unstarted("w1", &only_stale)
        .await
        .unwrap();
    assert_eq!(found, 1, "the moved cleanup, unreported");
    let held = format!("{attempt}_1");
    let reported = BTreeSet::from([held.as_str()]);
    assert_eq!(
        dispatcher
            .unreported_unstarted("w1", &reported)
            .await
            .unwrap(),
        0
    );
}

/// Decision 535 (agy's fifth review of B304): a sender is its hold, not its worker. The
/// worker given the moved cleanup itself sends hold 0's whole cleanup, failed, which ran while
/// it was cut off: it counts as the rest of the handles, not dropped as another's.
#[tokio::test]
async fn hold_0s_cleanup_from_the_moved_cleanups_own_worker_counts_as_the_rest() {
    let (mut dispatcher, db, run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_back_to_w1(&mut dispatcher).await;
    let mut whole = cleaned(&attempt);
    whole.cleanup = Some(pb::CleanupResult {
        status: pb::CleanupStatus::Failed.into(),
        tries: 1,
        ..pb::CleanupResult::default()
    });
    dispatcher
        .finished(&InRound::for_tests(), "w1", &whole, later(601))
        .await
        .unwrap();
    assert_eq!(
        db.rest_owed_by(&attempt).await.unwrap(),
        None,
        "the rest came"
    );
    assert_eq!(
        extract_instance(&db, &run_id).await.cleanup_result,
        Some(CleanupResult::Failed)
    );
}

/// Decision 535 (agy's fifth review of B304): only the attempt's current hold gets its
/// inputs.
#[tokio::test]
async fn only_the_current_hold_gets_its_attempts_inputs() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_back_to_w1(&mut dispatcher).await;
    assert!(
        attempt_inputs(&db, &format!("{attempt}_1"))
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        attempt_inputs(&db, &attempt).await.unwrap(),
        None,
        "hold 0 isn't current"
    );
}

/// Decision 246 (Grok, on scenario 17): a moved cleanup goes ahead of waiting tasks, a worker's
/// queue too: with no slot free anywhere, it takes the queue's room, and doesn't wait behind
/// the tasks that fill it (on a busy cluster, as long as one keeps it full).
#[tokio::test]
async fn a_moved_cleanup_takes_a_queue_slot_when_no_slot_is_free() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    // w2's slots are none of them free; its queue has room.
    dispatcher
        .register("w2", "i1", &[], 0, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_queue_depth("w2", 1);
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let moved = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(
        (moved.worker_id.as_str(), out.len()),
        ("w2", 1),
        "queued on w2: {out:?}"
    );
    assert!(assignment(&out[0]).cleanup_only.is_some());
}

/// Decision note 45, the user's option A: a moved cleanup given back from a slow queue isn't set
/// aside: it goes into the next free slot, on any worker, never into a queue again.
#[tokio::test]
async fn a_moved_cleanup_given_back_as_slow_goes_into_a_free_slot_at_once() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    dispatcher
        .worker_lost(&InRound::for_tests(), "w1", KeptResults::Used, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .register("w2", "i1", &[], 0, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_queue_depth("w2", 1);
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let hold = assignment(&out[0]).attempt_id.clone();
    // w3: no free slot, room in its queue; w2 gives the cleanup back as slow.
    dispatcher
        .register("w3", "i1", &[], 0, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_queue_depth("w3", 1);
    dispatcher
        .rejected(
            &InRound::for_tests(),
            "w2",
            &rejected(&hold, pb::RejectReason::Withdrawn, "slow"),
            ts(NOW),
        )
        .await
        .unwrap();
    // A slow give-back is temporary: w2 hasn't refused the task (agy's review: recorded, it
    // was kept off the task's next try).
    assert!(
        !dispatcher
            .rejections
            .values()
            .any(|by| by.contains_key("w2")),
        "w2 recorded as refusing it"
    );
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert!(out.is_empty(), "not into a queue again: {out:?}");
    // w4, a free slot: it takes the cleanup at once, no minute set aside.
    dispatcher
        .register("w4", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let moved = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!((moved.worker_id.as_str(), out.len()), ("w4", 1), "{out:?}");
}

/// `extract` a Python task calling the `spark` service at 1.0 or 1.1 (decision 536), then
/// `load`.
fn service_dag() -> Dag {
    let mut value = serde_json::to_value(dag(0)).unwrap();
    value["tasks"][0]["settings"]["services"] =
        json!([{"name": "spark", "versions": ["1.0", "1.1"]}]);
    serde_json::from_value(value).unwrap()
}

/// Decisions 536 and 537: a task calling a service goes only to a worker offering it at one of
/// the versions its DAG lists, any of them (a rolling upgrade runs on both); none offering it,
/// it waits, saying so.
#[tokio::test]
async fn a_task_calling_a_service_goes_to_a_worker_offering_one_of_its_versions() {
    let (mut dispatcher, db, run_id) = with_run(service_dag()).await;
    // w1 offers nothing: the task waits, naming the service.
    dispatcher.set_extensions("w1", BTreeSet::new());
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert!(out.is_empty(), "{out:?}");
    let reason = reason_of(&db, &run_id, "extract").await;
    assert!(
        reason
            .as_deref()
            .is_some_and(|r| r.contains("`spark` at 1.0 or 1.1")),
        "{reason:?}"
    );
    // w2 offers the older of its versions: it takes it.
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_extensions("w2", spark_offer());
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0].worker_id, "w2");
}

/// Rule A of agy's review of M5.3j: each worker's "service not ready" refusal keeps the service
/// it named. A task calling `spark`, refused by w1 for its `spark` starting and by w2 for its
/// code, past the code wait: w1's `spark` ready again queues it for w1, w2's code refusal
/// changing nothing of it (it had erased the service the task waited for).
#[tokio::test]
async fn a_service_refusal_stays_its_workers_whatever_another_worker_refused_for() {
    let (dispatcher, db, run_id) = with_run(service_dag()).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(30));
    dispatcher
        .register("w2", "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    for worker in ["w1", "w2"] {
        dispatcher.set_extensions(worker, spark_offer());
        dispatcher.report_services(worker, BTreeMap::from([("spark".to_owned(), 0)]));
    }
    let off = pb::RejectReason::ExtensionNotReady;
    let code = pb::RejectReason::CodeMismatch;
    let states = refused_by(
        &mut dispatcher,
        &db,
        &run_id,
        &[
            ("w1", off, "extension `spark`: its service is starting"),
            // Last: on its own, it had set the task's one extension to none.
            ("w2", code, "the code isn't here yet"),
        ],
    )
    .await;
    assert_eq!(
        states.last(),
        Some(&TaskInstanceState::Unschedulable),
        "{states:?}"
    );
    dispatcher.report_services("w1", BTreeMap::from([("spark".to_owned(), 1)]));
    let out = dispatcher
        .step(&InRound::for_tests(), later(210))
        .await
        .unwrap();
    let given: Vec<&str> = out.iter().map(|o| o.worker_id.as_str()).collect();
    assert_eq!(given, ["w1"], "{out:?}");
}

/// M5.3k (agy's review): a timeline line goes with the transaction writing what it tells of,
/// dropped when it rolls back, whatever memory is put back; one noted outside a transaction
/// goes at once; those kept are taken once, in order.
#[tokio::test]
async fn a_timeline_line_goes_with_its_transaction() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let line = |message: &str| schedr_db::timeline::TimelineLine {
        about: schedr_db::timeline::About::Run {
            run_id: run_id.clone(),
            task: None,
        },
        at: ts(NOW),
        level: schedr_db::timeline::Level::Info,
        message: message.to_owned(),
    };
    dispatcher.note(line("kept"));
    let undone: Result<(), DbError> = db
        .atomically(async {
            dispatcher.note(line("undone"));
            Err(DbError::TransactionFailed)
        })
        .await;
    assert!(undone.is_err());
    db.atomically(async {
        dispatcher.note(line("after"));
        Ok::<_, DbError>(())
    })
    .await
    .unwrap();
    let taken: Vec<String> = dispatcher
        .take_timeline()
        .into_iter()
        .map(|l| l.message)
        .collect();
    assert_eq!(taken, ["kept", "after"]);
    assert!(dispatcher.take_timeline().is_empty(), "taken once");
}

/// M5.3k: a run's timeline says what happened to its tasks and why, in order: given out,
/// given back and why, given again, failed, retried; the run's end.
#[tokio::test]
async fn a_runs_timeline_says_what_happened_to_its_tasks_and_why() {
    let (mut dispatcher, _db, run_id) = with_run(dag(1)).await;
    let step = async |d: &mut Dispatcher| d.step(&InRound::for_tests(), ts(NOW)).await.unwrap();
    let first = assignment(&step(&mut dispatcher).await[0])
        .attempt_id
        .clone();
    dispatcher
        .rejected(
            &InRound::for_tests(),
            "w1",
            &rejected(&first, pb::RejectReason::NoFreeSlot, "its slots are full"),
            ts(NOW),
        )
        .await
        .unwrap();
    let second = assignment(&step(&mut dispatcher).await[0])
        .attempt_id
        .clone();
    dispatcher
        .started("w1", &started(&second), ts(NOW))
        .await
        .unwrap();
    let failed = pb::Finished {
        error_kind: "ValueError".to_owned(),
        ..finished(&second, pb::AttemptStatus::Failed, &json!(null))
    };
    dispatcher
        .finished(&InRound::for_tests(), "w1", &failed, ts(NOW))
        .await
        .unwrap();
    let lines = dispatcher.take_timeline();
    let said: Vec<(&str, &str)> = lines
        .iter()
        .map(|l| (l.level.as_str(), l.message.as_str()))
        .collect();
    assert_eq!(said[0], ("info", "given to w1 (try 1)"), "{said:?}");
    assert_eq!(
        said[1],
        ("warning", "w1 gave it back (try 1): its slots are full")
    );
    assert_eq!(said[2], ("info", "given to w1 (try 1)"));
    assert_eq!(said[3].0, "warning");
    assert!(
        said[3]
            .1
            .starts_with("failed (try 1): ValueError; retried at "),
        "{said:?}"
    );
    let about = schedr_db::timeline::About::Run {
        run_id: run_id.clone(),
        task: Some(("extract".to_owned(), None)),
    };
    assert!(
        lines.iter().all(|l| l.about == about),
        "the task's, in its run's: {lines:?}"
    );
}

/// agy's review of M5.3k: a run ending as its last attempt's result is stored (the common
/// path, its end held for the batch) says so in its timeline.
#[tokio::test]
async fn a_run_ended_by_its_last_attempt_says_so_in_its_timeline() {
    let (mut dispatcher, _db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started("w1", &started(&attempt), ts(NOW))
        .await
        .unwrap();
    // Failed with no retry: its downstream can't run, so the run ends.
    let done = finished(&attempt, pb::AttemptStatus::Failed, &json!(null));
    dispatcher
        .finished(&InRound::for_tests(), "w1", &done, ts(NOW))
        .await
        .unwrap();
    let lines = dispatcher.take_timeline();
    let last = lines.last().unwrap();
    assert_eq!(last.message, "the run ended: failed", "{lines:?}");
    let about = schedr_db::timeline::About::Run { run_id, task: None };
    assert_eq!(last.about, about);
}

/// agy's reviews of M5.3j, the user's A: the workers that refused a DAG's trigger are tried last
/// when it is placed again, a preference forgotten with the worker and with its incarnation
/// (placing it: the core's tests).
#[tokio::test]
async fn a_triggers_refusers_are_tried_last_and_forgotten_once_it_goes_elsewhere() {
    let (mut dispatcher, _db, _) = with_run(extension_dag()).await;
    dispatcher.trigger_not_placed("sync", "w1");
    dispatcher.trigger_not_placed("other", "w1");
    assert_eq!(
        dispatcher.trigger_refusals.get("sync"),
        Some(&BTreeSet::from(["w1".to_owned()]))
    );
    // Gone with the same incarnation: kept; with another: forgotten.
    dispatcher
        .register("w1", "i1", &[], 2, later(1))
        .await
        .unwrap();
    assert!(dispatcher.trigger_refusals.contains_key("sync"));
    dispatcher
        .register("w1", "i9", &[], 2, later(2))
        .await
        .unwrap();
    assert!(
        dispatcher.trigger_refusals.is_empty(),
        "a new incarnation's are its own"
    );
    dispatcher.trigger_not_placed("sync", "w1");
    dispatcher.forget_refusals_of("w1");
    assert!(
        dispatcher.trigger_refusals.is_empty(),
        "gone with the worker"
    );
}

/// agy's review of M5.3k: a round's assignment whose write fails is rolled back, and says
/// nothing: no "given to" line for an attempt that wasn't stored.
#[tokio::test]
async fn an_assignment_rolled_back_leaves_no_line() {
    let (mut clean, db, _) = with_run(dag(0)).await;
    db.count_writes();
    clean.step(&InRound::for_tests(), ts(NOW)).await.unwrap();
    // The step's last write: its assignments'.
    let last = db.writes();
    let (mut dispatcher, db, _) = with_run(dag(0)).await;
    db.fail_write(last);
    assert!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .is_err()
    );
    let lines = dispatcher.take_timeline();
    assert!(
        lines.iter().all(|l| !l.message.starts_with("given to")),
        "{lines:?}"
    );
}

/// agy's second review of M5.3k: a waiting reason's line is noted only once the reason is
/// written: collected, nothing is noted; a write that fails notes nothing; one that succeeds
/// notes it.
#[tokio::test]
async fn a_waiting_reason_not_written_leaves_no_line() {
    // A step makes its tasks ready; past the limit, the second run's wait.
    let (mut dispatcher, db, _) =
        with_run(limited(&json!({}), &json!({"max_active_tasks": 3}))).await;
    let run_id = another_run(&db).await;
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    dispatcher.take_timeline();
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let ready = ready.into_iter().find(|r| r.run_id == run_id).unwrap();
    let mut waits = Waits::default();
    waits.add(&ready, "waiting: a test".to_owned(), ts(NOW));
    assert_eq!(dispatcher.take_timeline(), Vec::new(), "collected only");
    db.fail_write(1);
    assert!(dispatcher.store_waits(&waits, ts(NOW)).await.is_err());
    assert_eq!(dispatcher.take_timeline(), Vec::new(), "not written");
    dispatcher.store_waits(&waits, ts(NOW)).await.unwrap();
    let lines = dispatcher.take_timeline();
    assert_eq!(lines.len(), 1);
    let stored = reasons_of(&db, &run_id, "fetch").await;
    assert!(
        stored.contains(&Some("waiting: a test".to_owned())),
        "{stored:?}"
    );
}

/// agy's sixteenth review of M5.5d2: an assignment reads the wait of the sensor it just
/// claimed: a sensor waiting 10 s of its 5 min gets what is left, not its whole wait.
#[tokio::test]
async fn a_sensors_assignment_gets_what_is_left_of_its_wait() {
    let mut dag = run_sensor_dag(&json!({"dag": "orders", "lag_ms": 0}));
    if let schedr_model::TaskKind::Sensor { max_wait_ms, .. } = &mut dag.tasks[0].kind {
        *max_wait_ms = Some(300_000);
    }
    let (mut dispatcher, db, _) = with_run(dag).await;
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    orders_run(&db, ts(NOW), RunState::Success, later(5)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(10))
        .await
        .unwrap();
    let task: Json = serde_json::from_slice(&assignment(&out[0]).task_json).unwrap();
    assert_eq!(task["max_wait_ms"], json!(290_000));
}
