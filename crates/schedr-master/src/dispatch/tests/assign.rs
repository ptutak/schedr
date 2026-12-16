//! Tests of the round's prepare and assign parts.

use pretty_assertions::assert_eq;
use schedr_model::{AttemptId, DagId, RunId, TaskId, WorkerId};

use super::*;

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
        .started(&WorkerId::new("w1"), &started(&extract), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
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
        .register(&WorkerId::new("w1"), "i2", &[], 0, ts(NOW))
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
        .register(&WorkerId::new("w1"), "i2", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher.draining(&WorkerId::new("w1"));
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
}

#[tokio::test]
async fn a_batch_of_workers_judges_each_message_by_its_own_sender() {
    // M5.2cB3: a round's batch reads every worker's attempts at once; a start or a finish from
    // the worker an attempt isn't on still changes nothing and is answered to its sender, and
    // its owner's own, later in the batch, still counts (not taken for a repeat).
    let (mut dispatcher, db, run_id) = with_run(dag(1)).await;
    dispatcher
        .register(&WorkerId::new("w2"), "i2", &[], 2, ts(NOW))
        .await
        .unwrap();
    let round = InRound::for_tests();
    let out = dispatcher.step(&round, ts(NOW)).await.unwrap();
    let assigned = assignment(&out[0]);
    let (attempt, owner) = (assigned.attempt_id.clone(), out[0].worker_id.clone());
    let other = if owner == "w1" { "w2" } else { "w1" };
    let start = [started(&attempt)];
    let answers = dispatcher
        .started_batch(
            &[(&WorkerId::new(other), &start), (&owner, &start)],
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(answers.len(), 1, "{answers:?}");
    assert_eq!(answers[0].worker_id, other);
    assert_eq!(cancelled_attempt(&answers[0]), attempt);
    assert!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .started
    );
    let done = [finished(&attempt, pb::AttemptStatus::Success, &json!([1]))];
    let acks = dispatcher
        .finished_batch(
            &round,
            &[(&WorkerId::new(other), &done), (&owner, &done)],
            ts(NOW),
        )
        .await
        .unwrap();
    let to: Vec<&str> = acks.iter().map(|a| a.worker_id.as_str()).collect();
    assert_eq!(to, [other, owner.as_str()]);
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
        Some(AttemptStatus::Success)
    );
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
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
        .started_batch(
            &[(&WorkerId::new("w1"), &[started(&a), started(&b)])],
            ts(NOW),
        )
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
            &[
                (&WorkerId::new("w1"), &first),
                (&WorkerId::new("w2"), &second),
                (&WorkerId::new("w1"), &second),
            ],
            ts(NOW),
        )
        .await
        .unwrap();
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    assert_eq!(run.state, RunState::Success);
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
        .register(&WorkerId::new("w1"), "i1", &[], 0, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_queue_depth(&WorkerId::new("w1"), 2);
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    assert_eq!(out[0].worker_id, "w1", "queued");
    dispatcher
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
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
            .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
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
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &missing,
            ts(NOW),
        )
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
        .register(&WorkerId::new("w2"), "i1", &[], 0, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_queue_depth(&WorkerId::new("w2"), 2);
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out[0].worker_id, "w1", "the free slot");
    let attempt = assignment(&out[0]).attempt_id.clone();
    let missing = rejected(&attempt, pb::RejectReason::DagFileMissing, "not yet");
    dispatcher
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &missing,
            ts(NOW),
        )
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), later(35))
        .await
        .unwrap();
    assert_eq!(out[0].worker_id, "w1", "{out:?}");
}

#[tokio::test]
async fn a_worker_without_a_stream_is_given_no_task_until_it_registers_again() {
    // Grok's review of B240: given one, its assignment was dropped unrecorded, and its loss a
    // lease later ended the attempt `lost`, using a retry, though it never left the master.
    let (mut dispatcher, _db, _run_id) = with_run(dag(0)).await;
    dispatcher.worker_disconnected(&WorkerId::new("w1"));
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap()
            .len(),
        0
    );
    dispatcher
        .register(&WorkerId::new("w1"), "i1", &[], 2, later(1))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), later(1))
        .await
        .unwrap();
    assert_eq!(out.len(), 1, "assigned once it is back");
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
        .register(
            &WorkerId::new("w1"),
            "i2",
            &["large".to_owned()],
            2,
            ts(NOW),
        )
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
        .register(
            &WorkerId::new("w1"),
            "i2",
            &["large".to_owned()],
            2,
            ts(NOW),
        )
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
        reason_of(&db, run_id.as_str(), "extract").await.as_deref(),
        Some("no active worker serves queue `default`")
    );
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 0, ts(NOW))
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
        reason_of(&db, run_id.as_str(), "extract").await.as_deref(),
        Some("waiting for a free slot on the workers serving queue `default`")
    );
    dispatcher
        .register(&WorkerId::new("w2"), "i2", &[], 1, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out[0].worker_id, "w2");
    assert_eq!(reason_of(&db, run_id.as_str(), "extract").await, None);
}

#[tokio::test]
async fn code_missing_everywhere_for_the_code_wait_makes_the_task_unschedulable() {
    let (dispatcher, db, run_id) = with_run(dag(0)).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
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
            .rejected(
                &InRound::for_tests(),
                &WorkerId::new(worker),
                &missing(&attempt),
                later(at),
            )
            .await
            .unwrap();
        assert_eq!(
            state_of(&db, run_id.as_str(), "extract").await.0,
            expected,
            "{at} s"
        );
        at += 35;
    }
    let reason = reason_of(&db, run_id.as_str(), "extract").await.unwrap();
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
        state_of(&db, run_id.as_str(), "extract").await.0,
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

/// B284: a task every worker refused for its extension's service not ready, past the code
/// wait, is `unschedulable`; once a worker's heartbeat says that service is ready again, the
/// next round queues it again and gives it to that worker. Another extension back changes
/// nothing.
#[tokio::test]
async fn a_task_unschedulable_for_its_extensions_service_runs_once_a_service_is_back() {
    let (dispatcher, db, run_id) = with_run(extension_dag()).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_extensions(&WorkerId::new("w2"), spark_offer());
    for worker in ["w1", "w2"] {
        dispatcher.report_services(
            &WorkerId::new(worker),
            BTreeMap::from([("spark".to_owned(), 0)]),
        );
    }
    let off = pb::RejectReason::ExtensionNotReady;
    let why = "extension `spark`: its service is turned off";
    let states = refused_by(
        &mut dispatcher,
        &db,
        run_id.as_str(),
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
        &WorkerId::new("w2"),
        BTreeMap::from([("spark".to_owned(), 0), ("other".to_owned(), 3)]),
    );
    let out = dispatcher
        .step(&InRound::for_tests(), later(200))
        .await
        .unwrap();
    assert!(out.iter().all(|o| o.worker_id.is_empty()), "{out:?}");
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Unschedulable
    );
    // `spark` ready again on w2: queued again, and w2 asked first (w1's refusal still holds).
    dispatcher.report_services(
        &WorkerId::new("w2"),
        BTreeMap::from([("spark".to_owned(), 1)]),
    );
    let out = dispatcher
        .step(&InRound::for_tests(), later(210))
        .await
        .unwrap();
    let given: Vec<&str> = out.iter().map(|o| o.worker_id.as_str()).collect();
    assert_eq!(given, ["w2"], "{out:?}");
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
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
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    for worker in ["w1", "w2"] {
        dispatcher.report_root(&WorkerId::new(worker), "etl", "h1");
    }
    let missing = pb::RejectReason::DagFileMissing;
    let why = "no team/sync.py";
    let states = refused_by(
        &mut dispatcher,
        &db,
        run_id.as_str(),
        &[
            ("w1", missing, why),
            ("w2", missing, why),
            ("w1", missing, why),
        ],
    )
    .await;
    assert_eq!(states.last(), Some(&TaskInstanceState::Unschedulable));
    // The same code reported again, or a service back: nothing.
    dispatcher.report_root(&WorkerId::new("w1"), "etl", "h1");
    dispatcher.report_services(
        &WorkerId::new("w1"),
        BTreeMap::from([("spark".to_owned(), 1)]),
    );
    let out = dispatcher
        .step(&InRound::for_tests(), later(200))
        .await
        .unwrap();
    assert!(out.iter().all(|o| o.worker_id.is_empty()), "{out:?}");
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Unschedulable
    );
    // New code on w1: queued again, and given to w1.
    dispatcher.report_root(&WorkerId::new("w1"), "etl", "h2");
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
        run_id.as_str(),
        &[(
            "w1",
            pb::RejectReason::InterpreterUndefined,
            "no python3.15",
        )],
    )
    .await;
    assert_eq!(states, [TaskInstanceState::Unschedulable]);
    dispatcher.report_root(&WorkerId::new("w1"), "etl", "h2");
    dispatcher.report_services(
        &WorkerId::new("w1"),
        BTreeMap::from([("spark".to_owned(), 1)]),
    );
    dispatcher
        .step(&InRound::for_tests(), later(200))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Unschedulable
    );
}

/// A service restarting between two heartbeats, never seen not ready in one: a count past the
/// refusal's answers it all the same (its state, not a change of it).
#[tokio::test]
async fn a_service_refusal_never_seen_in_a_heartbeat_is_answered_by_the_next_one() {
    let (mut dispatcher, db, run_id) = unschedulable_for_spark().await;
    dispatcher.report_services(
        &WorkerId::new("w1"),
        BTreeMap::from([("spark".to_owned(), 1)]),
    );
    let out = dispatcher
        .step(&InRound::for_tests(), later(110))
        .await
        .unwrap();
    let given: Vec<&str> = out.iter().map(|o| o.worker_id.as_str()).collect();
    assert_eq!(given, ["w1"], "{out:?}");
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Running
    );
}

/// A heartbeat with the count its refusal saw answers nothing, whenever it is handled (one sent
/// before the refusal, handled after it: agy's review).
#[tokio::test]
async fn a_count_the_refusal_saw_answers_nothing() {
    let (mut dispatcher, db, run_id) = unschedulable_for_spark().await;
    dispatcher.report_services(
        &WorkerId::new("w1"),
        BTreeMap::from([("spark".to_owned(), 0)]),
    );
    dispatcher
        .step(&InRound::for_tests(), later(110))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Unschedulable
    );
}

/// The queue's write failing, the refusals answered are still there for the next round: the
/// task is queued once the database works again.
#[tokio::test]
async fn a_failed_requeue_leaves_the_refusals_for_the_next_round() {
    let (mut dispatcher, db, run_id) = unschedulable_for_spark().await;
    dispatcher.report_services(
        &WorkerId::new("w1"),
        BTreeMap::from([("spark".to_owned(), 1)]),
    );
    db.fail_write(1);
    assert!(
        dispatcher
            .step(&InRound::for_tests(), later(110))
            .await
            .is_err()
    );
    db.fail_write(0);
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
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
    dispatcher.report_services(
        &WorkerId::new("w1"),
        BTreeMap::from([("spark".to_owned(), 1)]),
    );
    let out = dispatcher
        .step(&InRound::for_tests(), later(110))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    let off = pb::RejectReason::ExtensionNotReady;
    dispatcher
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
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
        state_of(&db, run_id.as_str(), "extract").await.0,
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
        run_id.as_str(),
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
    dispatcher.report_root(&WorkerId::new("w1"), "etl", "h2");
    dispatcher
        .step(&InRound::for_tests(), later(200))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Unschedulable
    );
}

/// A worker reconnecting (the same incarnation) reports the same code again: not new code.
#[tokio::test]
async fn a_reconnect_reporting_the_same_code_answers_nothing() {
    let (dispatcher, db, run_id) = with_run(dag(0)).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    dispatcher.report_root(&WorkerId::new("w1"), "etl", "h1");
    let missing = pb::RejectReason::DagFileMissing;
    let states = refused_by(
        &mut dispatcher,
        &db,
        run_id.as_str(),
        &[
            ("w1", missing, "no team/sync.py"),
            ("w1", missing, "no team/sync.py"),
            ("w1", missing, "no team/sync.py"),
        ],
    )
    .await;
    assert_eq!(states.last(), Some(&TaskInstanceState::Unschedulable));
    dispatcher
        .register(&WorkerId::new("w1"), "i1", &[], 2, later(150))
        .await
        .unwrap();
    dispatcher.report_root(&WorkerId::new("w1"), "etl", "h1");
    dispatcher
        .step(&InRound::for_tests(), later(160))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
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
        run_id.as_str(),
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
            .register(&WorkerId::new("w1"), "i2", &[], 2, later(150))
            .await
            .is_err()
    );
    db.fail_write(0);
    dispatcher
        .register(&WorkerId::new("w1"), "i2", &[], 2, later(151))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Queued
    );
}

/// New code reported, then rolled back with its message ([`Dispatcher::restore`]): nothing is
/// answered; reported again, it is.
#[tokio::test]
async fn new_code_rolled_back_answers_nothing_until_reported_again() {
    let (dispatcher, db, run_id) = with_run(dag(0)).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    dispatcher.report_root(&WorkerId::new("w1"), "etl", "h1");
    let missing = pb::RejectReason::DagFileMissing;
    let why = "no team/sync.py";
    refused_by(
        &mut dispatcher,
        &db,
        run_id.as_str(),
        &[
            ("w1", missing, why),
            ("w1", missing, why),
            ("w1", missing, why),
        ],
    )
    .await;
    let memory = dispatcher.memory();
    dispatcher.report_root(&WorkerId::new("w1"), "etl", "h2");
    dispatcher.restore(memory);
    dispatcher
        .step(&InRound::for_tests(), later(150))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Unschedulable
    );
    dispatcher.report_root(&WorkerId::new("w1"), "etl", "h2");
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
        run_id.as_str(),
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
    dispatcher.report_services(
        &WorkerId::new("w1"),
        BTreeMap::from([("spark".to_owned(), 1)]),
    );
    dispatcher
        .step(&InRound::for_tests(), later(200))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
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
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &refusal,
            later(1),
        )
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Unschedulable
    );
    dispatcher.report_services(
        &WorkerId::new("w1"),
        BTreeMap::from([("spark".to_owned(), 3)]),
    );
    dispatcher
        .step(&InRound::for_tests(), later(10))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Unschedulable
    );
    dispatcher.report_services(
        &WorkerId::new("w1"),
        BTreeMap::from([("spark".to_owned(), 4)]),
    );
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
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_current_code("etl", &BTreeSet::from(["h2".to_owned()]), None);
    dispatcher.report_root(&WorkerId::new("w1"), "etl", "h2");
    dispatcher.report_root(&WorkerId::new("w2"), "etl", "h1");
    let missing = pb::RejectReason::DagFileMissing;
    let why = "no team/sync.py";
    let states = refused_by(
        &mut dispatcher,
        &db,
        run_id.as_str(),
        &[
            ("w1", missing, why),
            ("w1", missing, why),
            ("w1", missing, why),
        ],
    )
    .await;
    assert_eq!(states.last(), Some(&TaskInstanceState::Unschedulable));
    dispatcher.report_root(&WorkerId::new("w2"), "etl", "h2");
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
            .register(&WorkerId::new("w2"), "i1", queues, 1, ts(NOW))
            .await
            .unwrap();
        if drained {
            dispatcher.set_drained(&WorkerId::new("w2"));
        }
        dispatcher.set_current_code("etl", &BTreeSet::from(["h2".to_owned()]), None);
        dispatcher.report_root(&WorkerId::new("w1"), "etl", "h2");
        dispatcher.report_root(&WorkerId::new("w2"), "etl", "h1");
        let missing = pb::RejectReason::DagFileMissing;
        let why = "no team/sync.py";
        let states = refused_by(
            &mut dispatcher,
            &db,
            run_id.as_str(),
            &[
                ("w1", missing, why),
                ("w1", missing, why),
                ("w1", missing, why),
            ],
        )
        .await;
        assert_eq!(states.last(), Some(&TaskInstanceState::Unschedulable));
        dispatcher.report_root(&WorkerId::new("w2"), "etl", "h2");
        dispatcher
            .step(&InRound::for_tests(), later(200))
            .await
            .unwrap();
        assert_eq!(
            state_of(&db, run_id.as_str(), "extract").await.0,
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
    dispatcher.report_services(
        &WorkerId::new("w1"),
        BTreeMap::from([("spark".to_owned(), 2)]),
    );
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
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &refusal,
            later(2),
        )
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Unschedulable
    );
    let out = dispatcher
        .step(&InRound::for_tests(), later(3))
        .await
        .unwrap();
    let given: Vec<&str> = out.iter().map(|o| o.worker_id.as_str()).collect();
    assert_eq!(given, ["w1"], "{out:?}");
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
        run_id.as_str(),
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
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_current_code("etl", &BTreeSet::from(["h2".to_owned()]), None);
    dispatcher.report_root(&WorkerId::new("w1"), "etl", "h2");
    dispatcher.report_root(&WorkerId::new("w2"), "etl", "h1");
    let states = refused_by(
        &mut dispatcher,
        &db,
        run_id.as_str(),
        &[(
            "w1",
            pb::RejectReason::InterpreterUndefined,
            "no python3.15",
        )],
    )
    .await;
    assert_eq!(states, [TaskInstanceState::Unschedulable]);
    dispatcher.report_root(&WorkerId::new("w2"), "etl", "h2");
    let out = dispatcher
        .step(&InRound::for_tests(), later(100))
        .await
        .unwrap();
    let given: Vec<&str> = out.iter().map(|o| o.worker_id.as_str()).collect();
    assert_eq!(given, ["w2"], "{out:?}");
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
        run_id.as_str(),
        &[(
            "w1",
            pb::RejectReason::InterpreterUndefined,
            "no python3.15",
        )],
    )
    .await;
    assert_eq!(dispatcher.refusals_kept(), 1);
    dispatcher
        .register(&WorkerId::new("w2"), "i2", &[], 2, ts(NOW))
        .await
        .unwrap();
    dispatcher.report_root(&WorkerId::new("w2"), "etl", "h1");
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
        .started(&WorkerId::new("w2"), &started(&assigned), later(6))
        .await
        .unwrap();
    assert_eq!(
        dispatcher.refusals_kept(),
        0,
        "started: its refusals and wants gone"
    );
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
            .started(&WorkerId::new("w1"), &started(&attempt.attempt_id), ts(NOW))
            .await
            .unwrap();
        let done = finished(&attempt.attempt_id, pb::AttemptStatus::Success, &value);
        dispatcher
            .finished(&InRound::for_tests(), &WorkerId::new("w1"), &done, ts(NOW))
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
async fn only_workers_with_the_newest_code_get_the_task_and_are_told_its_hash() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    dispatcher.report_root(&WorkerId::new("w1"), "etl", "h1");
    dispatcher.set_current_code("etl", &BTreeSet::from(["h2".to_owned()]), None);
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        reason_of(&db, run_id.as_str(), "extract").await.as_deref(),
        Some("waiting for workers serving queue `default` to have the newest code of root `etl`")
    );
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher.report_root(&WorkerId::new("w2"), "etl", "h2");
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
    dispatcher.set_worker_version(&WorkerId::new("w1"), Some(SchedrVersion::new(0, 9)));
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        reason_of(&db, run_id.as_str(), "extract").await.as_deref(),
        Some("no worker with schedr ≥ 1.0 serves queue `default`")
    );
    dispatcher.set_worker_version(&WorkerId::new("w1"), Some(SchedrVersion::new(1, 0)));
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
    dispatcher.set_worker_version(&WorkerId::new("w1"), Some(SchedrVersion::new(1, 0)));
    dispatcher.report_root(&WorkerId::new("w1"), "etl", "h2");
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
        reason_of(&db, run_id.as_str(), "extract").await.as_deref(),
        Some("no worker with schedr ≥ 1.1 serves queue `default`")
    );
}

#[tokio::test]
async fn no_eligible_worker_left_isnt_everyone_rejecting_it() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    dispatcher.report_root(&WorkerId::new("w1"), "etl", "h1");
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
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &no_venv,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Queued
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
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Queued
    );
    assert_eq!(
        reason_of(&db, run_id.as_str(), "extract").await.as_deref(),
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
    dispatcher.report_root(&WorkerId::new("w1"), "etl", "h3");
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
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &no_venv,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Unschedulable
    );
    dispatcher.drain(&WorkerId::new("w1"));
    dispatcher
        .resume(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Queued
    );
}

#[tokio::test]
async fn a_queue_whose_workers_are_drained_says_so() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    dispatcher.drain(&WorkerId::new("w1"));
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        reason_of(&db, run_id.as_str(), "extract").await.as_deref(),
        Some("the workers serving queue `default` are drained (`schedr workers resume`)")
    );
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
        .register(&WorkerId::new("w1"), "i1", &[], 4, ts(NOW))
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
        .register(
            &WorkerId::new("w1"),
            "i1",
            &[],
            u32::try_from(width * 2).unwrap(),
            ts(NOW),
        )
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
        .register(&WorkerId::new("w1"), "i1", &[], slots, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out.len(), ASSIGNMENTS_PER_ROUND);
    assert_eq!(
        state_of(&db, run_id.as_str(), "big").await.0,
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

#[tokio::test]
async fn max_active_per_run_holds_a_mapped_tasks_instances_back() {
    // M4.4: 4 instances, 2 at a time, on a worker with slots for all.
    let (mut dispatcher, db, run_id) =
        with_run(limited(&json!({"max_active_per_run": 2}), &json!({}))).await;
    dispatcher
        .register(&WorkerId::new("w1"), "i2", &[], 10, ts(NOW))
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
        reasons_of(&db, run_id.as_str(), "fetch").await,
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
            .register(&WorkerId::new("w1"), "i2", &[], 10, ts(NOW))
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
        assert_eq!(
            reasons_of(&db, run_id.as_str(), "fetch").await[3],
            reason,
            "{name}"
        );
        assert_eq!(
            reasons_of(&db, second.as_str(), "fetch").await,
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
        .register(&WorkerId::new("w1"), "i2", &[], 10, ts(NOW))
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
async fn limits_across_runs_are_the_current_versions() {
    // Decision 87A: raised in a new version, the limit across runs holds for older runs too;
    // `max_active_per_run` stays the run's own.
    let (mut dispatcher, db, _run_id) = with_run(limited(
        &json!({"max_active": 1, "max_active_per_run": 1}),
        &json!({}),
    ))
    .await;
    dispatcher
        .register(&WorkerId::new("w1"), "i2", &[], 10, ts(NOW))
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

#[tokio::test]
async fn a_resources_cleanup_goes_first_and_isnt_held_by_limits() {
    let (mut dispatcher, db, _run_id) =
        with_run(tmp_resource(false, &json!({"max_active_tasks": 1}))).await;
    dispatcher
        .register(&WorkerId::new("w1"), "i2", &[], 10, ts(NOW))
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
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &no_venv,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "hold").await.0,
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
        state_of(&db, run_id.as_str(), "hold").await.0,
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
        .started(&WorkerId::new("w1"), &started(&running), ts(NOW))
        .await
        .unwrap();
    let no_venv = rejected(
        &first,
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
        state_of(&db, run_id.as_str(), "tmp.cleanup").await.0,
        TaskInstanceState::Scheduled
    );
    let done = finished(&running, pb::AttemptStatus::Cancelled, &json!(null));
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &done,
            later(60),
        )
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

#[tokio::test]
async fn a_switched_off_wait_step_fails_at_once_even_with_no_worker_to_take_it() {
    let (mut dispatcher, db, run_id) = with_run(sensor_dag()).await;
    switched_off_on_h1(&db).await;
    dispatcher.set_current_code("etl", &accepted(&["h1"]), None);
    // No slot free anywhere.
    dispatcher
        .register(&WorkerId::new("w1"), "i2", &[], 0, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out.len(), 0);
    assert_eq!(
        state_of(&db, run_id.as_str(), "wait").await.0,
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
        .register(&WorkerId::new("w1"), "i2", &[], slots, ts(NOW))
        .await
        .unwrap();
    dispatcher.report_root(&WorkerId::new("w1"), "etl", "h1");
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out.len(), ASSIGNMENTS_PER_ROUND);
    assert!(out.iter().all(|o| assignment(o).task_id != "wait"));
    assert_eq!(
        state_of(&db, run_id.as_str(), "wait").await.0,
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
            state_of(&db, run_id.as_str(), "wait").await.0,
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
        state_of(&db, run_id.as_str(), "wait").await.0,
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
        state_of(&db, run_id.as_str(), "wait").await.0,
        TaskInstanceState::Queued
    );
    let on = db
        .wait_step_strikes(&DagId::new("sync").unwrap(), &TaskId::new("wait").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((on.off_at, on.one_chance), (None, true));
}

#[tokio::test]
async fn a_wait_step_takes_a_watcher_slot_and_leaves_the_task_slots_alone() {
    let (mut dispatcher, _db, _) = with_run(sensor_dag()).await;
    dispatcher
        .register(&WorkerId::new("w1"), "i2", &[], 0, ts(NOW))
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
    dispatcher.set_watcher_slots(&WorkerId::new("w1"), 0);
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        state_of(&db, run_id.as_str(), "wait").await.0,
        TaskInstanceState::Queued
    );
    let instances = db.run_instances(&run_id).await.unwrap();
    let reason = instances[0].queued_reason.as_deref().unwrap();
    assert!(reason.contains("watcher slot"), "{reason}");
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
    dispatcher
        .adopt(&WorkerId::new("w1"), &AttemptId::new(&attempt), ts(NOW))
        .await
        .unwrap();
    let worker = dispatcher.workers().get("w1").unwrap();
    assert_eq!((worker.attempts.len(), worker.wait_steps.len()), (0, 1));
    assert!(dispatcher.is_poke(&WorkerId::new("w1"), &AttemptId::new(&attempt)));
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
        .started(&WorkerId::new("w1"), &started(&attempt), ts(NOW))
        .await
        .unwrap();
    let failed = finished(&attempt, pb::AttemptStatus::Failed, &json!(null));
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &failed,
            later(10),
        )
        .await
        .unwrap();
    dispatcher.set_watcher_slots(&WorkerId::new("w1"), 0);
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(20))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        state_of(&db, run_id.as_str(), "wait").await.0,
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
    let (state, _) = state_of(&db, run_id.as_str(), "wait").await;
    assert_eq!(state, TaskInstanceState::Queued);
    let reason = reason_of(&db, run_id.as_str(), "wait").await;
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
        state_of(&db, run_id.as_str(), "wait").await.0,
        TaskInstanceState::Queued,
        "another key"
    );
    post_paid(&db, "o-1", later(4)).await;
    dispatcher
        .step_into(&InRound::for_tests(), later(5), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "wait").await.0,
        TaskInstanceState::Success
    );
    assert_eq!(
        output_of(&db, run_id.as_str(), "wait").await,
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
    post_paid(&db, run_id.as_str(), later(1)).await;
    dispatcher
        .step_into(&InRound::for_tests(), later(2), &mut Vec::new())
        .await
        .unwrap();
    let want = if ends {
        TaskInstanceState::Success
    } else {
        TaskInstanceState::Failed
    };
    assert_eq!(state_of(&db, run_id.as_str(), "wait").await.0, want);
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
        state_of(&db, run_id.as_str(), "wait").await.0,
        TaskInstanceState::Success
    );
    assert_eq!(
        state_of(&db, run_id.as_str(), "after").await.0,
        TaskInstanceState::Skipped
    );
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
        state_of(&db, run_id.as_str(), "wait").await.0,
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
        state_of(&db, run_id.as_str(), "wait").await.0,
        TaskInstanceState::Queued
    );
    assert_eq!(
        reason_of(&db, run_id.as_str(), "wait").await.as_deref(),
        Some("waiting for a run of `orders`; no DAG `orders` is loaded")
    );
    // Another day's run doesn't count; the one planned for the same moment does.
    orders_run(&db, ts("2026-10-20T08:00:00Z"), RunState::Success, later(1)).await;
    dispatcher
        .step_into(&InRound::for_tests(), later(2), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "wait").await.0,
        TaskInstanceState::Queued
    );
    let theirs = orders_run(&db, ts(NOW), RunState::Success, later(3)).await;
    dispatcher
        .step_into(&InRound::for_tests(), later(4), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "wait").await.0,
        TaskInstanceState::Success
    );
    assert_eq!(output_of(&db, run_id.as_str(), "wait").await, json!(theirs));
    assert_ne!(
        state_of(&db, run_id.as_str(), "after").await.0,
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
        let (state, _) = state_of(&db, run_id.as_str(), "wait").await;
        if routed {
            assert_eq!(state, TaskInstanceState::Success);
            assert_eq!(
                output_of(&db, run_id.as_str(), "wait").await,
                json!({"state": "failed", "run_id": theirs})
            );
            assert_eq!(
                state_of(&db, run_id.as_str(), "after").await.0,
                TaskInstanceState::Skipped
            );
        } else {
            assert_eq!(state, TaskInstanceState::Failed, "the run goes red");
            assert_eq!(
                state_of(&db, run_id.as_str(), "after").await.0,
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
        state_of(&db, run_id.as_str(), "wait").await.0,
        TaskInstanceState::Queued
    );
    dispatcher
        .step_into(&InRound::for_tests(), later(61), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "wait").await.0,
        TaskInstanceState::Success
    );
    assert_eq!(
        state_of(&db, run_id.as_str(), "after").await.0,
        TaskInstanceState::Skipped
    );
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
        &RunId::new(&theirs),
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
    db.update_instances(&RunId::new(&theirs), &[ended], ts("2026-10-21T07:59:00Z"))
        .await
        .unwrap();
    dispatcher
        .step_into(&InRound::for_tests(), ts(NOW), &mut Vec::new())
        .await
        .unwrap();
    let instance = db
        .run_tasks(&RunId::new(&theirs))
        .await
        .unwrap()
        .unwrap()
        .instances[0]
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
        state_of(&db, run_id.as_str(), "wait").await.0,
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
        &RunId::new(&failed),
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
    db.update_instances(&RunId::new(&failed), &[ended], ts(NOW))
        .await
        .unwrap();
    db.finish_run(&RunId::new(&failed), RunState::Failed, ts(NOW))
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
        state_of(&db, run_id.as_str(), "wait").await.0,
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
        state_of(&db, run_id.as_str(), "wait").await.0,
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
        state_of(&db, run_id.as_str(), "wait").await.0,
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
        state_of(&db, run_id.as_str(), "wait").await.0,
        TaskInstanceState::Failed,
        "the newer one failed: not routed, the step fails"
    );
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
    let (state, _) = state_of(&db, run_id.as_str(), "wait").await;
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
        .started(&WorkerId::new("w1"), &started(&attempt), later(2))
        .await
        .unwrap();
    let not_yet = pb::Finished {
        outcome: "NotYet".to_owned(),
        ..finished(&attempt, pb::AttemptStatus::Success, &json!(null))
    };
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &not_yet,
            later(3),
        )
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
        .started(&WorkerId::new("w1"), &started(&attempt), later(6))
        .await
        .unwrap();
    let done = finished(&attempt, pb::AttemptStatus::Success, &json!("rows"));
    dispatcher
        .finished(&InRound::for_tests(), &WorkerId::new("w1"), &done, later(7))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "wait").await.0,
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
        .started(&WorkerId::new("w1"), &started(&attempt), later(2))
        .await
        .unwrap();
    let raised = finished(&attempt, pb::AttemptStatus::Failed, &json!(null));
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &raised,
            later(3),
        )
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
        .started(&WorkerId::new("w1"), &started(&extract), ts(NOW))
        .await
        .unwrap();
    let big = json!("x".repeat(70 * 1024));
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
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
        state_of(&db, run_id.as_str(), "load").await.0,
        TaskInstanceState::Failed
    );
    let fetched = super::attempt_inputs(&db, &hold(&load.attempt_id))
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
        state_of(&db, run_id.as_str(), "wait").await.0,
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
    let reason = reason_of(&db, run_id.as_str(), "wait").await;
    assert_eq!(
        reason.as_deref(),
        Some("waiting for event `paid` with key `****`")
    );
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
        .started(&WorkerId::new("w1"), &started(&attempt), later(3))
        .await
        .unwrap();
    let not_yet = pb::Finished {
        outcome: "NotYet".to_owned(),
        ..finished(&attempt, pb::AttemptStatus::Success, &json!(null))
    };
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &not_yet,
            later(4),
        )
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
        .started(&WorkerId::new("w1"), &started(&attempt), later(7))
        .await
        .unwrap();
    let done = finished(&attempt, pb::AttemptStatus::Success, &json!("rows"));
    dispatcher
        .finished(&InRound::for_tests(), &WorkerId::new("w1"), &done, later(8))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "wait").await.0,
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
        .started(&WorkerId::new("w1"), &started(&attempt), later(6))
        .await
        .unwrap();
    let not_yet = pb::Finished {
        outcome: "NotYet".to_owned(),
        ..finished(&attempt, pb::AttemptStatus::Success, &json!(null))
    };
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &not_yet,
            later(7),
        )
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
        .started(&WorkerId::new("w1"), &started(&attempt), later(9))
        .await
        .unwrap();
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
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
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Queued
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
        .worker_lost(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            KeptResults::Used,
            ts(NOW),
        )
        .await
        .unwrap();
    let mut not_needed = cleaned(&attempt);
    not_needed.cleanup = Some(pb::CleanupResult {
        status: pb::CleanupStatus::NotNeeded.into(),
        ..pb::CleanupResult::default()
    });
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &not_needed,
            ts(NOW),
        )
        .await
        .unwrap();
    let stored = db
        .attempt(&AttemptId::new(&attempt))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (stored.status, stored.worker_id.as_str()),
        (None, ""),
        "the move still waits"
    );
    // Nor taken as the rest of its handles (agy's review of B304): still owed by w1.
    assert_eq!(
        db.rest_owed_by(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .as_ref()
            .map(schedr_model::WorkerId::as_str),
        Some("w1"),
        "the rest still owed"
    );
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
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

/// Decision 535 (agy's fifth review of B304): only the attempt's current hold gets its
/// inputs.
#[tokio::test]
async fn only_the_current_hold_gets_its_attempts_inputs() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_back_to_w1(&mut dispatcher).await;
    assert!(
        attempt_inputs(&db, &hold(&format!("{attempt}_1")))
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        attempt_inputs(&db, &hold(&attempt)).await.unwrap(),
        None,
        "hold 0 isn't current"
    );
}

/// Decisions 536 and 537: a task calling a service goes only to a worker offering it at one of
/// the versions its DAG lists, any of them (a rolling upgrade runs on both); none offering it,
/// it waits, saying so.
#[tokio::test]
async fn a_task_calling_a_service_goes_to_a_worker_offering_one_of_its_versions() {
    let (mut dispatcher, db, run_id) = with_run(service_dag()).await;
    // w1 offers nothing: the task waits, naming the service.
    dispatcher.set_extensions(&WorkerId::new("w1"), BTreeSet::new());
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert!(out.is_empty(), "{out:?}");
    let reason = reason_of(&db, run_id.as_str(), "extract").await;
    assert!(
        reason
            .as_deref()
            .is_some_and(|r| r.contains("`spark` at 1.0 or 1.1")),
        "{reason:?}"
    );
    // w2 offers the older of its versions: it takes it.
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_extensions(&WorkerId::new("w2"), spark_offer());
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
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    for worker in ["w1", "w2"] {
        dispatcher.set_extensions(&WorkerId::new(worker), spark_offer());
        dispatcher.report_services(
            &WorkerId::new(worker),
            BTreeMap::from([("spark".to_owned(), 0)]),
        );
    }
    let off = pb::RejectReason::ExtensionNotReady;
    let code = pb::RejectReason::CodeMismatch;
    let states = refused_by(
        &mut dispatcher,
        &db,
        run_id.as_str(),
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
    dispatcher.report_services(
        &WorkerId::new("w1"),
        BTreeMap::from([("spark".to_owned(), 1)]),
    );
    let out = dispatcher
        .step(&InRound::for_tests(), later(210))
        .await
        .unwrap();
    let given: Vec<&str> = out.iter().map(|o| o.worker_id.as_str()).collect();
    assert_eq!(given, ["w1"], "{out:?}");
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
            &WorkerId::new("w1"),
            &rejected(&first, pb::RejectReason::NoFreeSlot, "its slots are full"),
            ts(NOW),
        )
        .await
        .unwrap();
    let second = assignment(&step(&mut dispatcher).await[0])
        .attempt_id
        .clone();
    dispatcher
        .started(&WorkerId::new("w1"), &started(&second), ts(NOW))
        .await
        .unwrap();
    let failed = pb::Finished {
        error_kind: "ValueError".to_owned(),
        ..finished(&second, pb::AttemptStatus::Failed, &json!(null))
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
    let stored = reasons_of(&db, run_id.as_str(), "fetch").await;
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
