use pretty_assertions::assert_eq;
use schedr_db::dags::{DagChange, NewParse};
use schedr_db::runs::NewRun;
use schedr_model::{Dag, DagId, RunId, RunKind, WorkerId};
use serde_json::{Value as Json, json};

use super::*;
use crate::core::round::InRound;
use TaskInstanceState as S;

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

fn id(text: &str) -> TaskId {
    TaskId::new(text).unwrap()
}

fn task(name: &str, kind: &str, retries: u32) -> Json {
    json!({
        "id": name, "kind": kind,
        "settings": {
            "retries": retries, "retry_delay_ms": 60_000, "timeout_ms": null,
            "queue": "default", "max_output_size": 1_048_576
        },
        "output_type": {"type": "none"}
    })
}

fn dag(tasks: &Json, edges: &Json) -> Dag {
    serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "a.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1, "tasks": tasks, "edges": edges
    }))
    .unwrap()
}

/// `start` (empty) → `extract` (1 retry) → `load`.
fn chain() -> Dag {
    dag(
        &json!([
            task("start", "empty", 0),
            task("extract", "python", 1),
            task("load", "python", 0)
        ]),
        &json!([
            {"from": "start", "to": "extract", "kind": "order"},
            {"from": "extract", "to": "load", "kind": "order"}
        ]),
    )
}

const NOW: &str = "2026-10-21T08:00:00Z";

/// Execution over a database with `dag` stored and one run of it in `state`.
async fn with_run(dag: Dag, state: RunState) -> (Execution, Database, RunId) {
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
            kind: RunKind::Manual,
            state,
            planned_for: ts(NOW),
            since: ts(NOW),
            triggered_at: ts(NOW),
            triggered_by: "anna",
            parent_run_id: None,
            backfill_id: None,
        })
        .await
        .unwrap()
        .unwrap();
    (Execution::new(db.clone()), db, run_id)
}

async fn states(db: &Database, run_id: &str) -> Vec<(String, TaskInstanceState)> {
    db.run_tasks(&RunId::new(run_id))
        .await
        .unwrap()
        .unwrap()
        .instances
        .iter()
        .map(|i| (i.task_id.to_string(), i.state))
        .collect()
}

fn expected(list: &[(&str, TaskInstanceState)]) -> Vec<(String, TaskInstanceState)> {
    list.iter().map(|(t, s)| ((*t).to_owned(), *s)).collect()
}

/// What assignment (1.10b) does: the task's attempt starts.
async fn start(db: &Database, run_id: &str, task: &str) {
    let running = InstanceUpdate {
        task_id: id(task),
        map_index: -1,
        state: S::Running,
        ready_at: None,
        outcome: None,
        used_retry: false,
        reason: None,
        map_sizes: None,
    };
    db.update_instances(&RunId::new(run_id), &[running], ts(NOW))
        .await
        .unwrap();
}

fn ended(status: AttemptStatus) -> AttemptResult {
    AttemptResult {
        status,
        error_kind: None,
        output: None,
        outcome: None,
        cleanup: None,
    }
}

async fn run_state(db: &Database, run_id: &str) -> RunState {
    db.run_tasks(&RunId::new(run_id))
        .await
        .unwrap()
        .unwrap()
        .state
}

#[tokio::test]
async fn a_new_run_gets_its_instances_once() {
    let (execution, db, run_id) = with_run(chain(), RunState::Running).await;
    assert_eq!(
        execution
            .prepare_runs(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        std::slice::from_ref(&run_id)
    );
    assert_eq!(
        states(&db, run_id.as_str()).await,
        expected(&[
            ("extract", S::Queued),
            ("load", S::Scheduled),
            ("start", S::Success)
        ])
    );
    assert_eq!(
        execution
            .prepare_runs(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        Vec::<String>::new()
    );
}

#[tokio::test]
async fn a_run_of_empty_tasks_finishes_when_prepared() {
    let only_empty = dag(&json!([task("start", "empty", 0)]), &json!([]));
    let (mut execution, db, run_id) = with_run(only_empty, RunState::Running).await;
    let wakes = crate::quiet::Wakes::default();
    execution.set_wakes(wakes.clone());
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(run_state(&db, run_id.as_str()).await, RunState::Success);
    // Its DAG woken, as any finished run's: a queued run may take its place.
    let woken: Vec<(String, crate::quiet::WakeReason)> = wakes
        .take()
        .into_iter()
        .map(|(dag, reason)| (dag.to_string(), reason))
        .collect();
    assert_eq!(
        woken,
        [("sync".to_owned(), crate::quiet::WakeReason::RunEnded)]
    );
}

fn sorted(mut rows: Vec<(String, TaskInstanceState)>) -> Vec<(String, TaskInstanceState)> {
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

/// A second run of the stored DAG's version, planned an hour after the first.
async fn second_run(db: &Database) -> RunId {
    let version_id = db.active_dags().await.unwrap()[0].version_id.clone();
    db.insert_run(&NewRun {
        params: &schedr_db::runs::NO_PARAMS,
        event: None,
        dag_id: &DagId::new("sync").unwrap(),
        dag_version_id: &version_id,
        kind: RunKind::Manual,
        state: RunState::Running,
        planned_for: ts("2026-10-21T09:00:00Z"),
        since: ts("2026-10-21T09:00:00Z"),
        triggered_at: ts(NOW),
        triggered_by: "anna",
        parent_run_id: None,
        backfill_id: None,
    })
    .await
    .unwrap()
    .unwrap()
}

#[tokio::test]
async fn runs_finished_together_each_move_forward_as_alone() {
    // M5.2g: one run's `extract` and another's `load` in one batch; their writes held and
    // stored together: the first run's `load` queued, the second run ended, both outputs kept.
    let (execution, db, first) = with_run(chain(), RunState::Running).await;
    let second = second_run(&db).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let rows = |n: i64| AttemptResult {
        output: Some(json!({"rows": n})),
        ..ended(AttemptStatus::Success)
    };
    start(&db, second.as_str(), "extract").await;
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &second,
            &id("extract"),
            -1,
            &rows(1),
            ts(NOW),
        )
        .await
        .unwrap();
    start(&db, first.as_str(), "extract").await;
    start(&db, second.as_str(), "load").await;
    let (extract, load) = (id("extract"), id("load"));
    let (one, two) = (rows(3), rows(5));
    let recorded = execution
        .runs_finished(
            &InRound::for_tests(),
            vec![
                (&first, vec![(&extract, -1, &one)], None),
                (&second, vec![(&load, -1, &two)], None),
            ],
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        recorded,
        [
            Recorded {
                state: Some(S::Success),
                run_result: None,
                stops: vec![],
            },
            Recorded {
                state: Some(S::Success),
                run_result: Some(RunState::Success),
                stops: vec![],
            },
        ]
    );
    assert_eq!(
        sorted(states(&db, first.as_str()).await),
        sorted(expected(&[
            ("start", S::Success),
            ("extract", S::Success),
            ("load", S::Queued)
        ]))
    );
    assert_eq!(
        sorted(states(&db, second.as_str()).await),
        sorted(expected(&[
            ("start", S::Success),
            ("extract", S::Success),
            ("load", S::Success)
        ]))
    );
    assert_eq!(run_state(&db, first.as_str()).await, RunState::Running);
    assert_eq!(run_state(&db, second.as_str()).await, RunState::Success);
    for (run_id, task, value) in [(&first, &extract, 3), (&second, &load, 5)] {
        assert_eq!(
            db.outputs_of(run_id, &[task]).await.unwrap().get(task),
            Some(&json!({"rows": value}))
        );
    }
}

#[tokio::test]
async fn successes_move_the_run_forward_and_finish_it() {
    let (execution, db, run_id) = with_run(chain(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start(&db, run_id.as_str(), "extract").await;
    let result = AttemptResult {
        output: Some(json!({"rows": 3})),
        ..ended(AttemptStatus::Success)
    };
    let recorded = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("extract"),
            -1,
            &result,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        recorded,
        Recorded {
            state: Some(S::Success),
            run_result: None,
            stops: vec![],
        }
    );
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    let extract = run
        .instances
        .iter()
        .find(|i| i.task_id == id("extract"))
        .unwrap();
    assert_eq!(
        db.output(&extract.id).await.unwrap(),
        Some((SUCCESS.to_owned(), json!({"rows": 3})))
    );
    assert_eq!(
        states(&db, run_id.as_str()).await[1],
        ("load".to_owned(), S::Queued)
    );

    start(&db, run_id.as_str(), "load").await;
    let recorded = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("load"),
            -1,
            &ended(AttemptStatus::Success),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(recorded.run_result, Some(RunState::Success));
    assert_eq!(run_state(&db, run_id.as_str()).await, RunState::Success);
}

#[tokio::test]
async fn a_failure_with_retries_left_waits_then_queues_again() {
    let (execution, db, run_id) = with_run(chain(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start(&db, run_id.as_str(), "extract").await;
    let recorded = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("extract"),
            -1,
            &ended(AttemptStatus::Failed),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(recorded.state, Some(S::UpForRetry));
    assert_eq!(
        execution
            .queue_due_retries(&InRound::for_tests(), ts("2026-10-21T08:00:59Z"))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        execution
            .queue_due_retries(&InRound::for_tests(), ts("2026-10-21T08:01:00Z"))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        states(&db, run_id.as_str()).await[0],
        ("extract".to_owned(), S::Queued)
    );

    start(&db, run_id.as_str(), "extract").await;
    let recorded = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("extract"),
            -1,
            &ended(AttemptStatus::TimedOut),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(recorded.state, Some(S::Failed));
    assert_eq!(recorded.run_result, Some(RunState::Failed));
    assert_eq!(
        states(&db, run_id.as_str()).await,
        expected(&[
            ("extract", S::Failed),
            ("load", S::UpstreamFailed),
            ("start", S::Success)
        ])
    );
    let extract = &db.run_tasks(&run_id).await.unwrap().unwrap().instances[0];
    assert_eq!(extract.retries_used, 2);
}

#[tokio::test]
async fn an_interrupted_attempt_runs_again_without_a_retry() {
    let (execution, db, run_id) = with_run(chain(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start(&db, run_id.as_str(), "extract").await;
    let recorded = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("extract"),
            -1,
            &ended(AttemptStatus::Interrupted),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(recorded.state, Some(S::Queued));
    let extract = &db.run_tasks(&run_id).await.unwrap().unwrap().instances[0];
    assert_eq!((extract.retries_used, extract.ready_at), (0, Some(ts(NOW))));
}

#[tokio::test]
async fn a_repeated_result_is_ignored() {
    let (execution, db, run_id) = with_run(chain(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start(&db, run_id.as_str(), "extract").await;
    let success = ended(AttemptStatus::Success);
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("extract"),
            -1,
            &success,
            ts(NOW),
        )
        .await
        .unwrap();
    let again = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("extract"),
            -1,
            &success,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        again,
        Recorded {
            state: None,
            run_result: None,
            stops: vec![],
        }
    );
}

#[tokio::test]
async fn unknown_runs_and_tasks_are_errors() {
    let (execution, _db, run_id) = with_run(chain(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let error = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("ghost"),
            -1,
            &ended(AttemptStatus::Success),
            ts(NOW),
        )
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        format!("run `{run_id}` has no task `ghost`")
    );
    let missing = "0190a3e5-0000-7000-8000-000000000000";
    let error = execution
        .cancel_run(&InRound::for_tests(), &RunId::new(missing), ts(NOW))
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), format!("no run `{missing}`"));
}

#[tokio::test]
async fn cancelling_a_queued_run_ends_it_at_once() {
    let (execution, db, run_id) = with_run(chain(), RunState::Queued).await;
    let cancelled = execution
        .cancel_run(&InRound::for_tests(), &run_id, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        cancelled,
        Cancelled {
            running: vec![],
            run_result: Some(RunState::Cancelled)
        }
    );
    assert_eq!(run_state(&db, run_id.as_str()).await, RunState::Cancelled);
    let again = execution
        .cancel_run(&InRound::for_tests(), &run_id, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        again,
        Cancelled {
            running: vec![],
            run_result: None
        }
    );
}

#[tokio::test]
async fn cancelling_a_running_run_stops_the_rest_and_its_attempts_decide_the_result() {
    let (execution, db, run_id) = with_run(chain(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start(&db, run_id.as_str(), "extract").await;
    let cancelled = execution
        .cancel_run(&InRound::for_tests(), &run_id, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        cancelled,
        Cancelled {
            running: vec![(id("extract"), -1)],
            run_result: None
        }
    );
    assert_eq!(
        states(&db, run_id.as_str()).await,
        expected(&[
            ("extract", S::Running),
            ("load", S::Cancelled),
            ("start", S::Success)
        ])
    );
    // The attempt failed before the cancel reached it: a failure isn't retried, and counts.
    let recorded = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("extract"),
            -1,
            &ended(AttemptStatus::Failed),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        recorded,
        Recorded {
            state: Some(S::Failed),
            run_result: Some(RunState::Failed),
            stops: vec![],
        }
    );
}

#[tokio::test]
async fn a_cancelled_attempt_ends_the_run_cancelled() {
    let (execution, db, run_id) = with_run(chain(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start(&db, run_id.as_str(), "extract").await;
    execution
        .cancel_run(&InRound::for_tests(), &run_id, ts(NOW))
        .await
        .unwrap();
    let recorded = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("extract"),
            -1,
            &ended(AttemptStatus::Cancelled),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(recorded.run_result, Some(RunState::Cancelled));
}

#[tokio::test]
async fn cancelling_when_nothing_runs_finishes_the_run() {
    let (execution, db, run_id) = with_run(chain(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let cancelled = execution
        .cancel_run(&InRound::for_tests(), &run_id, ts(NOW))
        .await
        .unwrap();
    assert_eq!(cancelled.run_result, Some(RunState::Cancelled));
    assert_eq!(run_state(&db, run_id.as_str()).await, RunState::Cancelled);
}

#[tokio::test]
async fn a_task_that_hasnt_started_is_cancelled_with_its_downstream() {
    let (execution, db, run_id) = with_run(chain(), RunState::Running).await;
    assert_eq!(
        execution
            .cancel_task(
                &InRound::for_tests(),
                &run_id,
                (&id("extract"), None),
                ts(NOW)
            )
            .await
            .unwrap(),
        TaskCancel::RunQueued,
        "no instances yet"
    );
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        execution
            .cancel_task(
                &InRound::for_tests(),
                &run_id,
                (&id("extract"), None),
                ts(NOW)
            )
            .await
            .unwrap(),
        TaskCancel::Cancelled(Some(RunState::Cancelled))
    );
    assert_eq!(
        states(&db, run_id.as_str()).await,
        expected(&[
            ("extract", S::Cancelled),
            ("load", S::Cancelled),
            ("start", S::Success)
        ])
    );
    assert_eq!(
        execution
            .cancel_task(
                &InRound::for_tests(),
                &run_id,
                (&id("extract"), None),
                ts(NOW)
            )
            .await
            .unwrap(),
        TaskCancel::RunFinished(RunState::Cancelled)
    );
}

#[tokio::test]
async fn a_running_task_is_stopped_and_ends_cancelled_whatever_ends_it() {
    let (execution, db, run_id) = with_run(chain(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        execution
            .cancel_task(
                &InRound::for_tests(),
                &run_id,
                (&id("start"), None),
                ts(NOW)
            )
            .await
            .unwrap(),
        TaskCancel::AlreadyFinished(S::Success)
    );
    start(&db, run_id.as_str(), "extract").await;
    assert_eq!(
        execution
            .cancel_task(
                &InRound::for_tests(),
                &run_id,
                (&id("extract"), None),
                ts(NOW)
            )
            .await
            .unwrap(),
        TaskCancel::Stopping
    );
    assert!(db.run_tasks(&run_id).await.unwrap().unwrap().instances[0].cancel_requested);
    // An expired assignment would run it again; being cancelled, it is cancelled instead.
    let recorded = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("extract"),
            -1,
            &ended(AttemptStatus::AssignmentExpired),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(recorded.state, Some(S::Cancelled));
    assert_eq!(recorded.run_result, Some(RunState::Cancelled));
    assert_eq!(
        states(&db, run_id.as_str()).await,
        expected(&[
            ("extract", S::Cancelled),
            ("load", S::Cancelled),
            ("start", S::Success)
        ])
    );
}

#[tokio::test]
async fn a_failure_of_a_task_being_cancelled_isnt_retried() {
    let (execution, db, run_id) = with_run(chain(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start(&db, run_id.as_str(), "extract").await;
    execution
        .cancel_task(
            &InRound::for_tests(),
            &run_id,
            (&id("extract"), None),
            ts(NOW),
        )
        .await
        .unwrap();
    let recorded = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("extract"),
            -1,
            &ended(AttemptStatus::Failed),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(recorded.state, Some(S::Failed), "extract has a retry left");
}

#[tokio::test]
async fn cancelling_an_unknown_task_is_an_error_and_settling_a_finished_run_does_nothing() {
    let (execution, _db, run_id) = with_run(chain(), RunState::Running).await;
    assert!(matches!(
        execution
            .cancel_task(
                &InRound::for_tests(),
                &run_id,
                (&id("ghost"), None),
                ts(NOW)
            )
            .await,
        Err(ExecutionError::UnknownTask { .. })
    ));
    let (execution, db, run_id) = with_run(chain(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        execution
            .settle(&InRound::for_tests(), &run_id, ts(NOW))
            .await
            .unwrap(),
        None
    );
    db.finish_run(&run_id, RunState::Failed, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        execution
            .settle(&InRound::for_tests(), &run_id, ts(NOW))
            .await
            .unwrap(),
        None
    );
}

/// A DAG of `count` independent Python tasks.
fn wide(count: usize) -> Dag {
    let tasks: Vec<Json> = (0..count)
        .map(|i| task(&format!("t{i:04}"), "python", 0))
        .collect();
    dag(&json!(tasks), &json!([]))
}

#[tokio::test]
async fn a_round_creates_at_most_so_many_instances_a_run_whole() {
    // B18: many runs starting at once had all their instances created in one round (up to
    // 2.2 s in stress scenario 1).
    let width = INSTANCES_PER_ROUND * 3 / 4;
    let (execution, db, first) = with_run(wide(width), RunState::Running).await;
    let version = db.active_dags().await.unwrap()[0].version_id.clone();
    let dag_id = DagId::new("sync").unwrap();
    let second = db
        .insert_run(&NewRun {
            params: &schedr_db::runs::NO_PARAMS,
            event: None,
            dag_id: &dag_id,
            dag_version_id: &version,
            kind: RunKind::Manual,
            state: RunState::Running,
            planned_for: ts(NOW),
            since: ts(NOW),
            triggered_at: ts(NOW),
            triggered_by: "anna",
            parent_run_id: None,
            backfill_id: None,
        })
        .await
        .unwrap()
        .unwrap();
    // Two runs would be over the cap: one this round (never split), the other next.
    let prepared = execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(prepared.len(), 1);
    let next = execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(next.len(), 1);
    assert_ne!(prepared, next);
    for run in [&first, &second] {
        assert_eq!(states(&db, run.as_str()).await.len(), width);
    }
}

#[tokio::test]
async fn a_round_queues_at_most_so_many_retries_the_rest_in_the_next() {
    let count = RETRIES_PER_ROUND + 5;
    let (execution, db, run_id) = with_run(wide(count), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let waiting: Vec<InstanceUpdate> = (0..count)
        .map(|i| InstanceUpdate {
            ready_at: Some(ts(NOW)),
            ..update(&id(&format!("t{i:04}")), -1, TaskInstanceState::UpForRetry)
        })
        .collect();
    db.update_instances(&run_id, &waiting, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        execution
            .queue_due_retries(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        RETRIES_PER_ROUND
    );
    assert_eq!(
        execution
            .queue_due_retries(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        5
    );
}

#[tokio::test]
async fn a_reported_outcome_is_stored_and_routes_the_run() {
    let mut fetch = task("fetch", "python", 0);
    fetch["outcomes"] = json!([{"name": "Rows"}, {"name": "Unavailable"}]);
    let routed = dag(
        &json!([
            fetch,
            task("load", "python", 0),
            task("report", "python", 0)
        ]),
        &json!([
            {"from": "fetch", "to": "load", "kind": "data", "on": ["Rows"]},
            {"from": "fetch", "to": "report", "kind": "data", "on": ["Unavailable"]}
        ]),
    );
    let (execution, db, run_id) = with_run(routed, RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start(&db, run_id.as_str(), "fetch").await;
    let result = AttemptResult {
        output: Some(json!({"reason": "down"})),
        outcome: Some("Unavailable".to_owned()),
        ..ended(AttemptStatus::Success)
    };
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("fetch"),
            -1,
            &result,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        states(&db, run_id.as_str()).await,
        expected(&[
            ("fetch", S::Success),
            ("load", S::Skipped),
            ("report", S::Queued)
        ])
    );
    // Stored with the outcome the worker reported, as the next tasks' inputs read it.
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    let fetched = run
        .instances
        .iter()
        .find(|i| i.task_id == id("fetch"))
        .unwrap();
    assert_eq!(fetched.outcome.as_deref(), Some("Unavailable"));
    let outcomes = db
        .upstream_outcomes(&run_id, &[&id("fetch"), &id("load")])
        .await
        .unwrap();
    assert_eq!(
        outcomes,
        std::collections::BTreeMap::from([
            (id("fetch"), Some("Unavailable".to_owned())),
            (id("load"), None)
        ])
    );
}

#[tokio::test]
async fn a_branchs_stored_choice_routes_the_run() {
    let mut pick = task("pick", "python", 0);
    pick["branch"] = json!(true);
    let branched = dag(
        &json!([pick, task("a", "python", 0), task("b", "python", 0)]),
        &json!([
            {"from": "pick", "to": "a", "kind": "selection"},
            {"from": "pick", "to": "b", "kind": "selection"}
        ]),
    );
    let (execution, db, run_id) = with_run(branched, RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start(&db, run_id.as_str(), "pick").await;
    let result = AttemptResult {
        output: Some(json!(["b"])),
        ..ended(AttemptStatus::Success)
    };
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("pick"),
            -1,
            &result,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        states(&db, run_id.as_str()).await,
        expected(&[("a", S::Skipped), ("b", S::Queued), ("pick", S::Success)])
    );
}

/// `files` (its output a list) → `load` mapped over it with a fixed `bucket` → `check` mapped
/// over `load` element by element → `total` gathering `check`.
fn mapped() -> Dag {
    let python = |name: &str| {
        let mut t = task(name, "python", 0);
        t["module"] = json!("m");
        t["function"] = json!(name);
        t["arguments"] = json!({});
        t
    };
    let output_of = |task: &str| json!({"ref": {"kind": "output", "task": task}});
    let mut load = python("load");
    // Its outcome only: the list isn't needed whole (B83, Codex's review).
    load["arguments"] = json!({
        "bucket": {"literal": "raw"},
        "status": {"ref": {"kind": "outcome", "task": "files"}},
    });
    load["expand"] = json!({"product": [{"name": "path", "value": output_of("files")}]});
    let mut check = python("check");
    check["expand"] = json!({"product": [{"name": "n", "value": output_of("load")}]});
    let mut total = python("total");
    total["arguments"] = json!({"all": output_of("check")});
    dag(
        &json!([python("files"), load, check, total]),
        &json!([
            {"from": "files", "to": "load", "kind": "data"},
            {"from": "load", "to": "check", "kind": "data"},
            {"from": "check", "to": "total", "kind": "data"}
        ]),
    )
}

/// What assignment does to one instance: its attempt starts.
async fn start_instance(db: &Database, run_id: &str, task: &str, map_index: i32) {
    let running = InstanceUpdate {
        map_index,
        ..update(&id(task), map_index, S::Running)
    };
    db.update_instances(&RunId::new(run_id), &[running], ts(NOW))
        .await
        .unwrap();
}

fn with_output(output: Json) -> AttemptResult {
    AttemptResult {
        output: Some(output),
        ..ended(AttemptStatus::Success)
    }
}

async fn rows(db: &Database, run_id: &str) -> Vec<(String, i32, TaskInstanceState)> {
    db.run_tasks(&RunId::new(run_id))
        .await
        .unwrap()
        .unwrap()
        .instances
        .iter()
        .map(|i| (i.task_id.to_string(), i.map_index, i.state))
        .collect()
}

#[tokio::test]
async fn a_mapped_task_expands_over_an_output_and_its_instances_get_their_elements() {
    let dag = mapped();
    let (execution, db, run_id) = with_run(dag.clone(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start_instance(&db, run_id.as_str(), "files", -1).await;
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("files"),
            -1,
            &with_output(json!(["a.csv", "b.csv"])),
            ts(NOW),
        )
        .await
        .unwrap();
    // `load` expanded over the list, `check` over `load`'s instances at once (a lane).
    let s = |t: &str, i: i32, state| (t.to_owned(), i, state);
    assert_eq!(
        rows(&db, run_id.as_str()).await,
        [
            s("check", -1, S::Running),
            s("check", 0, S::Scheduled),
            s("check", 1, S::Scheduled),
            s("files", -1, S::Success),
            s("load", -1, S::Running),
            s("load", 0, S::Queued),
            s("load", 1, S::Queued),
            s("total", -1, S::Scheduled),
        ]
    );
    assert_eq!(
        db.map_sizes(&run_id, &id("load")).await.unwrap(),
        Some(vec![2])
    );
    let load = dag.task(&id("load")).unwrap();
    let mut resolved = mapping::Resolved::new();
    let inputs = mapping::inputs(&db, &dag, &run_id, (load, 1), &mut resolved)
        .await
        .unwrap();
    assert_eq!(inputs["$expand"], json!({"path": "b.csv"}));
    // B83: the list mapped over is sent as each instance's element, not again whole.
    assert!(inputs.get("files").is_none(), "{inputs}");

    // `load[1]` succeeds: `check[1]` is queued with that output as its element.
    start_instance(&db, run_id.as_str(), "load", 1).await;
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("load"),
            1,
            &with_output(json!(7)),
            ts(NOW),
        )
        .await
        .unwrap();
    let check = dag.task(&id("check")).unwrap();
    let inputs = mapping::inputs(&db, &dag, &run_id, (check, 1), &mut resolved)
        .await
        .unwrap();
    assert_eq!(inputs["$expand"], json!({"n": 7}));
    assert_eq!(inputs["$expand_outcomes"], json!({"n": "SUCCESS"}));
    // The lane's upstream isn't an input as a whole.
    assert!(inputs.get("load").is_none(), "{inputs}");

    // `load[0]` fails: the step fails, `check[1]` (queued) is cancelled, `total` doesn't run.
    start_instance(&db, run_id.as_str(), "load", 0).await;
    let failed = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("load"),
            0,
            &ended(AttemptStatus::Failed),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(failed.run_result, Some(RunState::Failed));
    assert_eq!(
        rows(&db, run_id.as_str()).await,
        [
            s("check", -1, S::UpstreamFailed),
            s("check", 0, S::UpstreamFailed),
            s("check", 1, S::Cancelled),
            s("files", -1, S::Success),
            s("load", -1, S::Failed),
            s("load", 0, S::Failed),
            s("load", 1, S::Success),
            s("total", -1, S::UpstreamFailed),
        ]
    );
}

#[tokio::test]
async fn a_mapped_task_that_cant_expand_fails_with_its_reason() {
    for (output, max, reason) in [
        (
            json!(null),
            1024,
            "mapped argument `path`: expected a list, got null",
        ),
        (
            json!(["a", "b"]),
            1,
            "`load` would have 2 instances, more than [mapping] max_instances (1)",
        ),
    ] {
        let (mut execution, db, run_id) = with_run(mapped(), RunState::Running).await;
        execution.set_max_instances(max);
        execution
            .prepare_runs(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap();
        start_instance(&db, run_id.as_str(), "files", -1).await;
        execution
            .attempt_finished(
                &InRound::for_tests(),
                &run_id,
                &id("files"),
                -1,
                &with_output(output),
                ts(NOW),
            )
            .await
            .unwrap();
        let run = db.run_tasks(&run_id).await.unwrap().unwrap();
        let load = run
            .instances
            .iter()
            .find(|i| i.task_id == id("load"))
            .unwrap();
        assert_eq!(
            (load.state, load.reason.as_deref()),
            (S::Failed, Some(reason))
        );
        assert_eq!(run.state, RunState::Failed);
    }
}

#[tokio::test]
async fn cancelling_a_run_cancels_its_instances_and_stops_the_running_ones() {
    let (execution, db, run_id) = with_run(mapped(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start_instance(&db, run_id.as_str(), "files", -1).await;
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("files"),
            -1,
            &with_output(json!(["a", "b"])),
            ts(NOW),
        )
        .await
        .unwrap();
    start_instance(&db, run_id.as_str(), "load", 0).await;
    let cancelled = execution
        .cancel_run(&InRound::for_tests(), &run_id, ts(NOW))
        .await
        .unwrap();
    assert_eq!(cancelled.running, [(id("load"), 0)]);
    assert_eq!(cancelled.run_result, None);
    // The stopped instance reports: `load` and the run end cancelled.
    let ended = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("load"),
            0,
            &ended(AttemptStatus::Cancelled),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(ended.run_result, Some(RunState::Cancelled));
    let states: Vec<(String, i32, TaskInstanceState)> = rows(&db, run_id.as_str()).await;
    assert!(states.iter().all(|(_, _, s)| s.is_final()), "{states:?}");
}

#[tokio::test]
async fn one_instance_is_cancelled_and_the_mapped_task_ends_cancelled_after_the_others() {
    let (execution, db, run_id) = with_run(mapped(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start_instance(&db, run_id.as_str(), "files", -1).await;
    let files = with_output(json!(["a", "b"]));
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("files"),
            -1,
            &files,
            ts(NOW),
        )
        .await
        .unwrap();
    start_instance(&db, run_id.as_str(), "load", 0).await;
    // A running instance is stopped; one that hasn't started is cancelled at once.
    let running = (&id("load"), Some(0));
    assert_eq!(
        execution
            .cancel_task(&InRound::for_tests(), &run_id, running, ts(NOW))
            .await
            .unwrap(),
        TaskCancel::Stopping
    );
    let queued = (&id("load"), Some(1));
    assert_eq!(
        execution
            .cancel_task(&InRound::for_tests(), &run_id, queued, ts(NOW))
            .await
            .unwrap(),
        TaskCancel::Cancelled(None)
    );
    let unknown = execution
        .cancel_task(
            &InRound::for_tests(),
            &run_id,
            (&id("load"), Some(7)),
            ts(NOW),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            unknown,
            ExecutionError::UnknownInstance { map_index: 7, .. }
        ),
        "{unknown}"
    );
    // `load` waits for its stopped instance, then ends cancelled, as the run does.
    let stopped = ended(AttemptStatus::Cancelled);
    let finished = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("load"),
            0,
            &stopped,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(finished.run_result, Some(RunState::Cancelled));
}

/// Runs `sql` on the tests' SQLite database (a trigger that makes a write fail).
async fn sqlite(db: &Database, sql: &str) {
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(pool)
        .await
        .unwrap();
}

#[tokio::test]
async fn an_expansion_is_stored_whole_or_not_at_all() {
    let (execution, db, run_id) = with_run(mapped(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start_instance(&db, run_id.as_str(), "files", -1).await;
    let before = rows(&db, run_id.as_str()).await;
    // The instances are created, then the whole task's row is marked: that second write fails.
    sqlite(
        &db,
        "CREATE TRIGGER refuse_mark BEFORE UPDATE ON task_instances \
         WHEN NEW.task_id = 'load' AND NEW.map_index = -1 \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .await;
    let files = with_output(json!(["a.csv", "b.csv"]));
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("files"),
            -1,
            &files,
            ts(NOW),
        )
        .await
        .unwrap_err();
    assert_eq!(rows(&db, run_id.as_str()).await, before);
    // Once the write works, the result arrives again and expands `load` as usual.
    sqlite(&db, "DROP TRIGGER refuse_mark").await;
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("files"),
            -1,
            &files,
            ts(NOW),
        )
        .await
        .unwrap();
    let load: Vec<_> = rows(&db, run_id.as_str())
        .await
        .into_iter()
        .filter(|(task, _, _)| task == "load")
        .collect();
    let s = |i: i32, state| ("load".to_owned(), i, state);
    assert_eq!(load, [s(-1, S::Running), s(0, S::Queued), s(1, S::Queued)]);
}

#[tokio::test]
async fn instances_that_exist_are_never_expanded_again() {
    let (execution, db, run_id) = with_run(mapped(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start_instance(&db, run_id.as_str(), "files", -1).await;
    let files = with_output(json!(["a.csv", "b.csv"]));
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("files"),
            -1,
            &files,
            ts(NOW),
        )
        .await
        .unwrap();
    start_instance(&db, run_id.as_str(), "load", 0).await;
    // A database left with the instances but the whole task's row unmarked (as before
    // expansions were stored in one transaction): its instances keep their states.
    let unmarked = InstanceUpdate {
        map_index: -1,
        ..update(&id("load"), -1, S::Scheduled)
    };
    db.update_instances(&run_id, &[unmarked], ts(NOW))
        .await
        .unwrap();
    execution
        .settle(&InRound::for_tests(), &run_id, ts(NOW))
        .await
        .unwrap();
    let load: Vec<_> = rows(&db, run_id.as_str())
        .await
        .into_iter()
        .filter(|(task, _, _)| task == "load")
        .collect();
    let s = |i: i32, state| ("load".to_owned(), i, state);
    assert_eq!(load, [s(-1, S::Running), s(0, S::Running), s(1, S::Queued)]);
}

#[tokio::test]
async fn a_result_after_its_mapped_task_failed_is_ignored() {
    let (execution, db, run_id) = with_run(mapped(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start_instance(&db, run_id.as_str(), "files", -1).await;
    let files = with_output(json!(["a.csv", "b.csv"]));
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("files"),
            -1,
            &files,
            ts(NOW),
        )
        .await
        .unwrap();
    start_instance(&db, run_id.as_str(), "load", 0).await;
    start_instance(&db, run_id.as_str(), "load", 1).await;
    // Instance 0 fails: the step fails at once and instance 1 is stopped (decision 75a).
    let failed = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("load"),
            0,
            &ended(AttemptStatus::Failed),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(failed.stops, [(id("load"), 1)]);
    // Its success arrives before the stop does: ignored, the instance ends cancelled.
    let late = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("load"),
            1,
            &with_output(json!(7)),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(late.state, Some(S::Cancelled));
    assert_eq!(
        db.instance_output(&run_id, &id("load"), 1).await.unwrap(),
        None
    );
    let load: Vec<_> = rows(&db, run_id.as_str())
        .await
        .into_iter()
        .filter(|(task, _, _)| task == "load")
        .collect();
    let s = |i: i32, state| ("load".to_owned(), i, state);
    assert_eq!(
        load,
        [s(-1, S::Failed), s(0, S::Failed), s(1, S::Cancelled)]
    );
}

#[tokio::test]
async fn an_expansion_over_an_instance_that_just_finished_sees_its_output() {
    // B78: `pick` expands over `load[1]`'s output (`load` is mapped, `pick` waits for all of
    // it); when `load[1]` is the last to finish, its success isn't stored yet while `pick`
    // expands, which then saw `null` and failed.
    let python = |name: &str| {
        let mut t = task(name, "python", 0);
        t["module"] = json!("m");
        t["function"] = json!(name);
        t["arguments"] = json!({});
        t
    };
    let output_of = |task: &str| json!({"ref": {"kind": "output", "task": task}});
    let mut load = python("load");
    load["expand"] = json!({"product": [{"name": "path", "value": output_of("files")}]});
    let mut pick = python("pick");
    pick["expand"] = json!({"product": [{"name": "x", "value":
        {"ref": {"kind": "output", "task": "load", "path": [1]}}}]});
    let dag = dag(
        &json!([python("files"), load, pick]),
        &json!([
            {"from": "files", "to": "load", "kind": "data"},
            {"from": "load", "to": "pick", "kind": "data"}
        ]),
    );
    let (execution, db, run_id) = with_run(dag, RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start_instance(&db, run_id.as_str(), "files", -1).await;
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("files"),
            -1,
            &with_output(json!(["a", "b"])),
            ts(NOW),
        )
        .await
        .unwrap();
    for index in [0, 1] {
        start_instance(&db, run_id.as_str(), "load", index).await;
        let output = json!([10 * (index + 1), 20 * (index + 1)]);
        execution
            .attempt_finished(
                &InRound::for_tests(),
                &run_id,
                &id("load"),
                index,
                &with_output(output),
                ts(NOW),
            )
            .await
            .unwrap();
    }
    assert_eq!(run_state(&db, run_id.as_str()).await, RunState::Running);
    assert_eq!(
        db.map_sizes(&run_id, &id("pick")).await.unwrap(),
        Some(vec![2]),
        "{:?}",
        rows(&db, run_id.as_str()).await
    );
}

#[tokio::test]
async fn an_expansion_narrowed_to_an_outcome_sees_the_outcome_just_reported() {
    // B78's outcome side: `files` finishes `EMPTY` in the step that expands `load` over its
    // output narrowed to `ROWS`; its outcome isn't stored yet then, and the narrowing was
    // skipped (the list taken) where it stands for null.
    let mut dag_json = serde_json::to_value(mapped()).unwrap();
    for task in dag_json["tasks"].as_array_mut().unwrap() {
        if task["id"] == "load" {
            task["expand"]["product"][0]["value"] =
                json!({"ref": {"kind": "output", "task": "files", "on": ["ROWS"]}});
        }
    }
    let dag: Dag = serde_json::from_value(dag_json).unwrap();
    let (execution, db, run_id) = with_run(dag, RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start_instance(&db, run_id.as_str(), "files", -1).await;
    let result = AttemptResult {
        outcome: Some("EMPTY".to_owned()),
        ..with_output(json!(["a.csv", "b.csv"]))
    };
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("files"),
            -1,
            &result,
            ts(NOW),
        )
        .await
        .unwrap();
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    let load = run
        .instances
        .iter()
        .find(|i| i.task_id == id("load") && i.map_index == -1)
        .unwrap();
    assert_eq!(
        (load.state, load.reason.as_deref()),
        (
            S::Failed,
            Some("mapped argument `path`: expected a list, got null")
        )
    );
}

fn cleaned(status: AttemptStatus, cleanup: CleanupResult) -> AttemptResult {
    AttemptResult {
        cleanup: Some(cleanup),
        ..ended(status)
    }
}

async fn finish(execution: &Execution, run_id: &str, name: &str, result: &AttemptResult) {
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &RunId::new(run_id),
            &id(name),
            -1,
            result,
            ts(NOW),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn a_task_in_its_cleanup_is_cleaning_up_until_it_finishes() {
    let (execution, db, run_id) = with_run(chain(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start(&db, run_id.as_str(), "extract").await;
    execution
        .cleaning_up(&InRound::for_tests(), &run_id, &id("extract"), -1, ts(NOW))
        .await
        .unwrap();
    assert!(
        states(&db, run_id.as_str())
            .await
            .contains(&("extract".to_owned(), S::CleaningUp))
    );
    let result = cleaned(AttemptStatus::Success, CleanupResult::Ok);
    finish(&execution, run_id.as_str(), "extract", &result).await;
    assert!(
        states(&db, run_id.as_str())
            .await
            .contains(&("extract".to_owned(), S::Success))
    );
}

#[tokio::test]
async fn a_failed_cleanup_fails_the_run_though_every_task_succeeded() {
    let (execution, db, run_id) = with_run(chain(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start(&db, run_id.as_str(), "extract").await;
    let failed = cleaned(AttemptStatus::Success, CleanupResult::Failed);
    finish(&execution, run_id.as_str(), "extract", &failed).await;
    start(&db, run_id.as_str(), "load").await;
    finish(
        &execution,
        run_id.as_str(),
        "load",
        &ended(AttemptStatus::Success),
    )
    .await;
    assert_eq!(run_state(&db, run_id.as_str()).await, RunState::Failed);
}

#[tokio::test]
async fn a_failed_cleanup_stays_after_a_retry_whose_cleanup_worked() {
    let (execution, db, run_id) = with_run(chain(), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start(&db, run_id.as_str(), "extract").await;
    let first = cleaned(AttemptStatus::Failed, CleanupResult::Failed);
    finish(&execution, run_id.as_str(), "extract", &first).await;
    let stored = db.run_tasks(&run_id).await.unwrap().unwrap();
    let instance = stored.instances.iter().find(|i| i.task_id == id("extract"));
    assert_eq!(
        instance.unwrap().cleanup_result,
        Some(CleanupResult::Failed)
    );
    let instance_id = instance.unwrap().id.clone();
    db.set_cleanup_result(&instance_id, CleanupResult::Ok, ts(NOW))
        .await
        .unwrap();
    let stored = db.run_tasks(&run_id).await.unwrap().unwrap();
    let instance = stored.instances.iter().find(|i| i.task_id == id("extract"));
    assert_eq!(
        instance.unwrap().cleanup_result,
        Some(CleanupResult::Failed)
    );
}

/// `a` and `b` (the second with `Rows` and `Other` outcomes taken only on `Rows`) lead to `first`,
/// which `after` follows; `count` is `at_least`'s.
fn first_of_dag(count: Option<u32>) -> Dag {
    let mut node = task("first", "first_of", 0);
    if let Some(n) = count {
        node["at_least"] = json!(n);
    }
    dag(
        &json!([
            task("a", "python", 0),
            task("b", "python", 0),
            task("c", "python", 0),
            node,
            task("after", "python", 0)
        ]),
        &json!([
            {"from": "a", "to": "first", "kind": "data", "on": ["Rows"]},
            {"from": "b", "to": "first", "kind": "data"},
            {"from": "c", "to": "first", "kind": "data"},
            {"from": "first", "to": "after", "kind": "data"}
        ]),
    )
}

fn succeeded_with(output: Json, outcome: &str) -> AttemptResult {
    AttemptResult {
        output: Some(output),
        outcome: Some(outcome.to_owned()),
        ..ended(AttemptStatus::Success)
    }
}

async fn state_of(db: &Database, run_id: &str, task: &str) -> S {
    states(db, run_id)
        .await
        .into_iter()
        .find(|(id, _)| id == task)
        .unwrap()
        .1
}

async fn first_output(db: &Database, run_id: &str) -> Json {
    let wanted = id("first");
    db.outputs_of(&RunId::new(run_id), &[&wanted])
        .await
        .unwrap()
        .remove(&wanted)
        .unwrap()
}

#[tokio::test]
async fn a_first_of_ends_with_the_first_task_taken_and_the_others_run_on() {
    let (execution, db, run_id) = with_run(first_of_dag(None), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    for name in ["a", "b", "c"] {
        start(&db, run_id.as_str(), name).await;
    }
    // On an outcome its edge isn't taken on: it doesn't count.
    let other = succeeded_with(json!("other"), "Other");
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("a"),
            -1,
            &other,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(state_of(&db, run_id.as_str(), "first").await, S::Scheduled);

    let won = succeeded_with(json!("b's"), "Rows");
    execution
        .attempt_finished(&InRound::for_tests(), &run_id, &id("b"), -1, &won, ts(NOW))
        .await
        .unwrap();
    assert_eq!(state_of(&db, run_id.as_str(), "first").await, S::Success);
    assert_eq!(state_of(&db, run_id.as_str(), "after").await, S::Queued);
    assert_eq!(
        first_output(&db, run_id.as_str()).await,
        json!({"$value": "b's", "winner": "b"})
    );
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    let node = run
        .instances
        .iter()
        .find(|i| i.task_id == id("first"))
        .unwrap();
    assert_eq!(
        node.outcome.as_deref(),
        Some("Rows"),
        "it reads as its winner did"
    );
    assert_eq!(
        state_of(&db, run_id.as_str(), "c").await,
        S::Running,
        "nothing is cancelled"
    );

    // A loser failing later fails the run, not the node or what followed it.
    start(&db, run_id.as_str(), "after").await;
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("after"),
            -1,
            &ended(AttemptStatus::Success),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(run_state(&db, run_id.as_str()).await, RunState::Running);
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("c"),
            -1,
            &ended(AttemptStatus::Failed),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(state_of(&db, run_id.as_str(), "first").await, S::Success);
    assert_eq!(state_of(&db, run_id.as_str(), "after").await, S::Success);
    assert_eq!(run_state(&db, run_id.as_str()).await, RunState::Failed);
}

#[tokio::test]
async fn at_least_ends_with_its_count_in_the_order_they_ended() {
    let (execution, db, run_id) = with_run(first_of_dag(Some(2)), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    for name in ["a", "b", "c"] {
        start(&db, run_id.as_str(), name).await;
    }
    let result = |value: &str| succeeded_with(json!(value), "SUCCESS");
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("c"),
            -1,
            &result("c's"),
            ts("2026-10-21T08:00:01Z"),
        )
        .await
        .unwrap();
    assert_eq!(state_of(&db, run_id.as_str(), "first").await, S::Scheduled);
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("b"),
            -1,
            &result("b's"),
            ts("2026-10-21T08:00:02Z"),
        )
        .await
        .unwrap();
    assert_eq!(state_of(&db, run_id.as_str(), "first").await, S::Success);
    assert_eq!(
        first_output(&db, run_id.as_str()).await,
        json!({"$value": ["c's", "b's"], "winner": ["c", "b"]})
    );
}

#[tokio::test]
async fn a_first_of_none_can_make_ends_as_what_stopped_them() {
    let (execution, db, run_id) = with_run(first_of_dag(None), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    for name in ["a", "b", "c"] {
        start(&db, run_id.as_str(), name).await;
    }
    let failed = ended(AttemptStatus::Failed);
    for name in ["a", "b"] {
        execution
            .attempt_finished(
                &InRound::for_tests(),
                &run_id,
                &id(name),
                -1,
                &failed,
                ts(NOW),
            )
            .await
            .unwrap();
        assert_eq!(
            state_of(&db, run_id.as_str(), "first").await,
            S::Scheduled,
            "c still can"
        );
    }
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("c"),
            -1,
            &failed,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "first").await,
        S::UpstreamFailed
    );
    assert_eq!(
        state_of(&db, run_id.as_str(), "after").await,
        S::UpstreamFailed
    );
}

#[tokio::test]
async fn a_first_of_held_back_chooses_by_when_they_ended_not_by_its_edges() {
    let mut edges = serde_json::to_value(first_of_dag(None).edges).unwrap();
    edges[0].as_object_mut().unwrap().remove("on");
    edges
        .as_array_mut()
        .unwrap()
        .push(json!({"from": "gate", "to": "first", "kind": "requirement"}));
    let mut tasks = serde_json::to_value(first_of_dag(None).tasks).unwrap();
    tasks
        .as_array_mut()
        .unwrap()
        .push(task("gate", "python", 0));
    let (execution, db, run_id) = with_run(dag(&tasks, &edges), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    for name in ["a", "b", "c", "gate"] {
        start(&db, run_id.as_str(), name).await;
    }
    for (name, at) in [
        ("c", "2026-10-21T08:00:01Z"),
        ("b", "2026-10-21T08:00:02Z"),
        ("a", "2026-10-21T08:00:03Z"),
    ] {
        let result = succeeded_with(json!(name), "SUCCESS");
        execution
            .attempt_finished(
                &InRound::for_tests(),
                &run_id,
                &id(name),
                -1,
                &result,
                ts(at),
            )
            .await
            .unwrap();
    }
    assert_eq!(
        state_of(&db, run_id.as_str(), "first").await,
        S::Scheduled,
        "held back"
    );
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("gate"),
            -1,
            &ended(AttemptStatus::Success),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        first_output(&db, run_id.as_str()).await,
        json!({"$value": "c", "winner": "c"})
    );
}

/// `first_of_dag`'s, every option counting (no `on`), with `extra` tasks and edges.
fn first_of_dag_plain(count: Option<u32>, extra_tasks: &[Json], extra_edges: &[Json]) -> Dag {
    let mut edges = serde_json::to_value(first_of_dag(count).edges).unwrap();
    edges[0].as_object_mut().unwrap().remove("on");
    edges
        .as_array_mut()
        .unwrap()
        .extend(extra_edges.iter().cloned());
    let mut tasks = serde_json::to_value(first_of_dag(count).tasks).unwrap();
    tasks
        .as_array_mut()
        .unwrap()
        .extend(extra_tasks.iter().cloned());
    dag(&tasks, &edges)
}

/// The options' results, as one batch (a worker's turn) in the order given.
async fn finish_together(execution: &Execution, run_id: &str, names: &[&str]) {
    let ids: Vec<TaskId> = names.iter().map(|n| id(n)).collect();
    let results: Vec<AttemptResult> = names
        .iter()
        .map(|n| succeeded_with(json!(n), "SUCCESS"))
        .collect();
    let batch: Vec<(&TaskId, i32, &AttemptResult)> = ids
        .iter()
        .zip(&results)
        .map(|(id, r)| (id, -1, r))
        .collect();
    execution
        .attempts_finished(
            &InRound::for_tests(),
            &RunId::new(run_id),
            &batch,
            None,
            ts(NOW),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn a_first_of_ended_by_one_batch_chooses_the_first_in_it_not_by_its_edges() {
    // M4B.4: c, then a, then b in one batch; its edges are a, b, c.
    let (execution, db, run_id) =
        with_run(first_of_dag_plain(None, &[], &[]), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    for name in ["a", "b", "c"] {
        start(&db, run_id.as_str(), name).await;
    }
    finish_together(&execution, run_id.as_str(), &["c", "a", "b"]).await;
    assert_eq!(
        first_output(&db, run_id.as_str()).await,
        json!({"$value": "c", "winner": "c"})
    );
}

#[tokio::test]
async fn at_least_ended_by_one_batch_keeps_the_order_in_it() {
    let (execution, db, run_id) =
        with_run(first_of_dag_plain(Some(2), &[], &[]), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    for name in ["a", "b", "c"] {
        start(&db, run_id.as_str(), name).await;
    }
    finish_together(&execution, run_id.as_str(), &["c", "a", "b"]).await;
    assert_eq!(
        first_output(&db, run_id.as_str()).await,
        json!({"$value": ["c", "a"], "winner": ["c", "a"]})
    );
}

#[tokio::test]
async fn a_first_of_held_back_after_one_batch_chooses_the_first_in_it_not_by_name() {
    // Stored together, the batch's successes keep its order for a later gate.
    let dag = first_of_dag_plain(
        None,
        &[task("gate", "python", 0)],
        &[json!({"from": "gate", "to": "first", "kind": "requirement"})],
    );
    let (execution, db, run_id) = with_run(dag, RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    for name in ["a", "b", "c", "gate"] {
        start(&db, run_id.as_str(), name).await;
    }
    finish_together(&execution, run_id.as_str(), &["c", "b", "a"]).await;
    assert_eq!(
        state_of(&db, run_id.as_str(), "first").await,
        S::Scheduled,
        "held back"
    );
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("gate"),
            -1,
            &ended(AttemptStatus::Success),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        first_output(&db, run_id.as_str()).await,
        json!({"$value": "c", "winner": "c"})
    );
}

#[tokio::test]
async fn a_mapped_task_expands_over_what_a_first_of_chose() {
    let mut tasks = serde_json::to_value(first_of_dag(None).tasks).unwrap();
    let mut each = task("each", "python", 0);
    each["expand"] = json!({"product": [{"name": "n", "value": {"ref": {
        "kind": "output", "task": "first", "path": ["$value"]
    }}}]});
    tasks.as_array_mut().unwrap().push(each);
    let mut edges = serde_json::to_value(first_of_dag(None).edges).unwrap();
    edges
        .as_array_mut()
        .unwrap()
        .push(json!({"from": "first", "to": "each", "kind": "data"}));
    let (execution, db, run_id) = with_run(dag(&tasks, &edges), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start(&db, run_id.as_str(), "b").await;
    let result = succeeded_with(json!([1, 2, 3]), "SUCCESS");
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("b"),
            -1,
            &result,
            ts(NOW),
        )
        .await
        .unwrap();
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    let instances = run
        .instances
        .iter()
        .filter(|i| i.task_id == id("each") && i.map_index >= 0)
        .count();
    assert_eq!(instances, 3);
}

#[tokio::test]
async fn a_first_of_of_a_first_of_keeps_the_inner_ones_value() {
    let tasks = json!([
        task("a", "python", 0),
        task("b", "python", 0),
        task("c", "python", 0),
        task("inner", "first_of", 0),
        task("outer", "first_of", 0)
    ]);
    let edges = json!([
        {"from": "a", "to": "inner", "kind": "data"},
        {"from": "b", "to": "inner", "kind": "data"},
        {"from": "inner", "to": "outer", "kind": "data"},
        {"from": "c", "to": "outer", "kind": "data"}
    ]);
    let (execution, db, run_id) = with_run(dag(&tasks, &edges), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start(&db, run_id.as_str(), "a").await;
    let result = succeeded_with(json!("a's"), "SUCCESS");
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("a"),
            -1,
            &result,
            ts(NOW),
        )
        .await
        .unwrap();
    let outer = id("outer");
    let stored = db.outputs_of(&run_id, &[&outer]).await.unwrap();
    assert_eq!(
        stored[&outer],
        json!({"$value": {"$value": "a's", "winner": "a"}, "winner": "inner"})
    );
}

#[tokio::test]
async fn a_first_of_whose_choice_is_over_what_its_options_may_give_fails() {
    let mut tasks = serde_json::to_value(first_of_dag(Some(2)).tasks).unwrap();
    for option in 0..3 {
        tasks[option]["settings"]["max_output_size"] = json!(16);
    }
    let edges = serde_json::to_value(first_of_dag(Some(2)).edges).unwrap();
    let (execution, db, run_id) = with_run(dag(&tasks, &edges), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    for name in ["b", "c"] {
        start(&db, run_id.as_str(), name).await;
        let result = succeeded_with(json!("x".repeat(30)), "SUCCESS");
        execution
            .attempt_finished(
                &InRound::for_tests(),
                &run_id,
                &id(name),
                -1,
                &result,
                ts(NOW),
            )
            .await
            .unwrap();
    }
    assert_eq!(state_of(&db, run_id.as_str(), "first").await, S::Failed);
    assert_eq!(
        state_of(&db, run_id.as_str(), "after").await,
        S::UpstreamFailed
    );
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    let node = run
        .instances
        .iter()
        .find(|i| i.task_id == id("first"))
        .unwrap();
    assert!(
        node.reason
            .as_deref()
            .unwrap_or_default()
            .starts_with("output_too_large"),
        "{node:?}"
    );
    let first = id("first");
    assert!(db.outputs_of(&run_id, &[&first]).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_first_of_keeps_what_its_options_were_each_allowed_whatever_its_own_limit() {
    let mut tasks = serde_json::to_value(first_of_dag(Some(2)).tasks).unwrap();
    tasks[3]["settings"]["max_output_size"] = json!(32);
    let edges = serde_json::to_value(first_of_dag(Some(2)).edges).unwrap();
    let (execution, db, run_id) = with_run(dag(&tasks, &edges), RunState::Running).await;
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    for name in ["b", "c"] {
        start(&db, run_id.as_str(), name).await;
        let result = succeeded_with(json!("x".repeat(30)), "SUCCESS");
        execution
            .attempt_finished(
                &InRound::for_tests(),
                &run_id,
                &id(name),
                -1,
                &result,
                ts(NOW),
            )
            .await
            .unwrap();
    }
    assert_eq!(state_of(&db, run_id.as_str(), "first").await, S::Success);
}

/// `[notifications]` with one server webhook, `ops`.
fn ops_notifications() -> Arc<Notifications> {
    let mut section = schedr_config::config::NotificationsSection {
        dag_urls: vec!["https://relay/".to_owned()],
        ..Default::default()
    };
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
    Arc::new(Notifications::from_config(&section, &BTreeMap::new()).unwrap())
}

/// `chain()` telling `ops` of the default events (`RUN_FAILED`) and its own `relay` of retries,
/// failures and cancels, with a body of its own.
fn notifying_chain() -> Dag {
    let mut dag = chain();
    dag.notify = serde_json::from_value(json!([
        {"channel": {"kind": "server", "name": "ops"}},
        {"channel": {"kind": "webhook", "name": "relay", "url": "https://relay/x",
                     "body": {"object": {
                        "title": {"template": [{"ref": {"name": "dag"}}, {"text": " "},
                                               {"ref": {"name": "event"}}]},
                        "who": {"ref": {"name": "task"}}}}},
         "events": ["TASK_RETRY", "RUN_FAILED", "RUN_CANCELLED"]}
    ]))
    .unwrap();
    dag
}

async fn queued(db: &Database) -> Vec<(String, String, Json)> {
    db.due_notifications(ts("2030-01-01T00:00:00Z"), 100)
        .await
        .unwrap()
        .into_iter()
        .map(|n| (n.channel, n.event, n.body))
        .collect()
}

#[tokio::test]
async fn a_retry_and_a_failed_run_queue_what_each_channel_chose() {
    let (mut execution, db, run_id) = with_run(notifying_chain(), RunState::Running).await;
    execution.set_notifications(ops_notifications());
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    start(&db, run_id.as_str(), "extract").await;
    execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("extract"),
            -1,
            &ended(AttemptStatus::Failed),
            ts(NOW),
        )
        .await
        .unwrap();
    let retry = queued(&db).await;
    assert_eq!(
        retry,
        vec![(
            "relay".to_owned(),
            "TASK_RETRY".to_owned(),
            json!({"title": "sync TASK_RETRY", "who": "extract"})
        )]
    );

    execution
        .queue_due_retries(&InRound::for_tests(), ts("2026-10-21T08:01:00Z"))
        .await
        .unwrap();
    start(&db, run_id.as_str(), "extract").await;
    let recorded = execution
        .attempt_finished(
            &InRound::for_tests(),
            &run_id,
            &id("extract"),
            -1,
            &ended(AttemptStatus::Failed),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(recorded.run_result, Some(RunState::Failed));
    let all = queued(&db).await;
    // TASK_FAILED is nobody's; RUN_FAILED is both's.
    let events: Vec<(&str, &str)> = all
        .iter()
        .map(|(c, e, _)| (c.as_str(), e.as_str()))
        .collect();
    assert_eq!(
        events,
        [
            ("relay", "TASK_RETRY"),
            ("ops", "RUN_FAILED"),
            ("relay", "RUN_FAILED")
        ]
    );
    // The server webhook has no body: schedr's fixed JSON, with a text and the failed task.
    let fixed = &all[1].2;
    assert_eq!(fixed["event"], "RUN_FAILED");
    assert_eq!(fixed["dag"], "sync");
    assert_eq!(fixed["run"], run_id.as_str());
    assert_eq!(fixed["planned_for"], NOW);
    assert_eq!(
        fixed["failed_tasks"],
        json!([{"task": "extract", "error": null}])
    );
    assert_eq!(
        fixed["text"],
        format!("DAG `sync`: run {run_id} failed (failed: extract)")
    );
    assert!(fixed.get("data").is_none(), "{fixed}");
}

#[tokio::test]
async fn a_pure_cancel_tells_only_the_channels_that_chose_it() {
    let (mut execution, db, run_id) = with_run(notifying_chain(), RunState::Queued).await;
    execution.set_notifications(ops_notifications());
    execution
        .cancel_run(&InRound::for_tests(), &run_id, ts(NOW))
        .await
        .unwrap();
    let events: Vec<(String, String)> = queued(&db)
        .await
        .into_iter()
        .map(|(c, e, _)| (c, e))
        .collect();
    assert_eq!(events, [("relay".to_owned(), "RUN_CANCELLED".to_owned())]);
}

#[tokio::test]
async fn runs_finished_together_keep_each_runs_notifications_in_their_order() {
    // Codex's review of M5.2g: two runs' last tasks failing in one batch queue each run's task
    // failure before its run failure; across the runs the task failures come first (delivery
    // order isn't guaranteed: docs/03-guide/16-notifications.md).
    let mut dag = notifying_chain();
    dag.notify = serde_json::from_value(json!([
        {"channel": {"kind": "webhook", "name": "relay", "url": "https://relay/x"},
         "events": ["TASK_FAILED", "RUN_FAILED"]}
    ]))
    .unwrap();
    let (mut execution, db, first) = with_run(dag, RunState::Running).await;
    let second = second_run(&db).await;
    execution.set_notifications(ops_notifications());
    execution
        .prepare_runs(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    for run in [&first, &second] {
        start(&db, run.as_str(), "extract").await;
        execution
            .attempt_finished(
                &InRound::for_tests(),
                run,
                &id("extract"),
                -1,
                &ended(AttemptStatus::Success),
                ts(NOW),
            )
            .await
            .unwrap();
        start(&db, run.as_str(), "load").await;
    }
    let (load, failed) = (id("load"), ended(AttemptStatus::Failed));
    execution
        .runs_finished(
            &InRound::for_tests(),
            vec![
                (&first, vec![(&load, -1, &failed)], None),
                (&second, vec![(&load, -1, &failed)], None),
            ],
            ts(NOW),
        )
        .await
        .unwrap();
    let all = queued(&db).await;
    for run in [&first, &second] {
        let events: Vec<&str> = all
            .iter()
            .filter(|(_, _, body)| body.to_string().contains(run.as_str()))
            .map(|(_, e, _)| e.as_str())
            .collect();
        assert_eq!(events, ["TASK_FAILED", "RUN_FAILED"], "{run}");
    }
}

#[tokio::test]
async fn a_dag_without_notify_queues_nothing() {
    let (mut execution, db, run_id) = with_run(chain(), RunState::Queued).await;
    execution.set_notifications(ops_notifications());
    execution
        .cancel_run(&InRound::for_tests(), &run_id, ts(NOW))
        .await
        .unwrap();
    assert_eq!(queued(&db).await, Vec::new());
}
