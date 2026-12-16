//! Tests of attempts whose worker went, and cleanups moved.

use pretty_assertions::assert_eq;
use schedr_model::{AttemptId, WorkerId};

use super::*;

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
        state_of(&db, run_id.as_str(), "extract").await,
        (TaskInstanceState::Running, 2)
    );
    let late = dispatcher
        .started(&WorkerId::new("w1"), &started(&attempt), later(12))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cancelled_attempt(&late), attempt);
    let other = dispatcher
        .started(
            &WorkerId::new("w2"),
            &started(&second.attempt_id),
            later(12),
        )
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
    arrivals.start_arrived(&WorkerId::new("w1"), &hold(&attempt));
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(11))
            .await
            .unwrap(),
        []
    );
    // Handled, it no longer protects the attempt: with no `Started` stored, it expires.
    arrivals.start_handled(&WorkerId::new("w1"), &hold(&attempt));
    let out = dispatcher
        .step(&InRound::for_tests(), later(12))
        .await
        .unwrap();
    assert_eq!(assignment(&out[0]).try_number, 2);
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
        .started(&WorkerId::new("w1"), &started(&attempt), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .worker_lost(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            KeptResults::Used,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(dispatcher.workers().get("w1"), None);
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::UpForRetry
    );
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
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
        .started(&WorkerId::new("w1"), &started(&attempt), ts(NOW))
        .await
        .unwrap();
    let result = finished(&attempt, pb::AttemptStatus::Success, &json!(7));
    dispatcher
        .task_ended(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &result,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        extract_instance(&db, run_id.as_str()).await.state,
        TaskInstanceState::CleaningUp
    );
    dispatcher
        .worker_lost(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            KeptResults::Used,
            ts(NOW),
        )
        .await
        .unwrap();
    let extract = extract_instance(&db, run_id.as_str()).await;
    assert_eq!(
        (extract.state, extract.retries_used, extract.cleanup_result),
        (
            TaskInstanceState::Success,
            0,
            Some(CleanupResult::WorkerLost)
        )
    );
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
        Some(AttemptStatus::Success)
    );
    let outputs = db.run_outputs(&run_id).await.unwrap();
    assert_eq!(outputs.get(&id("extract")), Some(&json!(7)));
    assert_eq!(
        db.task_result(&AttemptId::new(&attempt)).await.unwrap(),
        None,
        "let go"
    );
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
        .started(&WorkerId::new("w1"), &started(&attempt), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .worker_lost(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            KeptResults::Used,
            ts(NOW),
        )
        .await
        .unwrap();
    let extract = extract_instance(&db, run_id.as_str()).await;
    assert_eq!(
        (extract.state, extract.cleanup_result),
        (
            TaskInstanceState::UpForRetry,
            Some(CleanupResult::WorkerLost)
        )
    );
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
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
        .started(&WorkerId::new("w1"), &started(&attempt), ts(NOW))
        .await
        .unwrap();
    let result = finished(&attempt, pb::AttemptStatus::Success, &json!(7));
    dispatcher
        .task_ended(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &result,
            ts(NOW),
        )
        .await
        .unwrap();
    dispatcher
        .incarnation_replaced(&WorkerId::new("w1"), &BTreeSet::new(), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .end_replaced(&InRound::for_tests(), later(10))
        .await
        .unwrap();
    let extract = extract_instance(&db, run_id.as_str()).await;
    assert_eq!(
        (extract.state, extract.cleanup_result),
        (TaskInstanceState::Success, Some(CleanupResult::WorkerLost))
    );
}

#[tokio::test]
async fn a_cleanup_anywhere_moves_to_another_worker_with_its_handles() {
    let (mut dispatcher, db, run_id) = with_run(dag_with_anywhere(1, 3)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    let added = handles_of(&attempt, 0, &[job("j-1")]);
    dispatcher
        .handles_added(&WorkerId::new("w1"), &added)
        .await
        .unwrap();
    let result = finished(&attempt, pb::AttemptStatus::Success, &json!(7));
    dispatcher
        .task_ended(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &result,
            ts(NOW),
        )
        .await
        .unwrap();
    dispatcher
        .worker_lost(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            KeptResults::Used,
            ts(NOW),
        )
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
    let extract = extract_instance(&db, run_id.as_str()).await;
    assert_eq!(extract.state, TaskInstanceState::CleaningUp);
    let waiting = db.waiting_cleanups(ts(NOW)).await.unwrap();
    assert_eq!(
        waiting[0].1.queued_reason.as_deref(),
        Some(NO_CLEANUP_WORKER)
    );
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
        None
    );

    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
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
        .started(
            &WorkerId::new("w2"),
            &started(&format!("{attempt}_1")),
            ts(NOW),
        )
        .await
        .unwrap();
    // The new worker knows nothing of the task: the kept result stands.
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w2"),
            &held(cleaned(&attempt), 1),
            ts(NOW),
        )
        .await
        .unwrap();
    let extract = extract_instance(&db, run_id.as_str()).await;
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
        .worker_lost(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            KeptResults::Used,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        extract_instance(&db, run_id.as_str()).await.state,
        TaskInstanceState::CleaningUp,
        "the retry waits (decision 221)"
    );
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .started(&WorkerId::new("w2"), &started(&attempt), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w2"),
            &held(cleaned(&attempt), 1),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
        Some(AttemptStatus::Lost)
    );
    assert_eq!(
        extract_instance(&db, run_id.as_str()).await.state,
        TaskInstanceState::UpForRetry
    );
}

#[tokio::test]
async fn a_cleanup_that_keeps_losing_workers_ends_worker_lost() {
    // Decision 247: with no retries, one move; the next worker lost ends it.
    let (mut dispatcher, db, run_id) = with_run(dag_with_anywhere(1, 0)).await;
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
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .started(&WorkerId::new("w2"), &started(&attempt), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .worker_lost(
            &InRound::for_tests(),
            &WorkerId::new("w2"),
            KeptResults::Used,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        extract_instance(&db, run_id.as_str()).await.cleanup_result,
        Some(CleanupResult::WorkerLost)
    );
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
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
        .incarnation_replaced(&WorkerId::new("w1"), &none, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .end_replaced(&InRound::for_tests(), later(10))
            .await
            .unwrap(),
        1
    );
    let moved = db
        .attempt(&AttemptId::new(&attempt))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((moved.cleanup_moves, moved.status), (1, None));
    // Moved, assigned again after its wait, and started.
    dispatcher
        .step(&InRound::for_tests(), later(600))
        .await
        .unwrap();
    dispatcher
        .started(&WorkerId::new("w1"), &started(&attempt), later(600))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .end_replaced(&InRound::for_tests(), later(700))
            .await
            .unwrap(),
        0
    );
    let kept = db
        .attempt(&AttemptId::new(&attempt))
        .await
        .unwrap()
        .unwrap();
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
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let moving = db
        .attempt(&AttemptId::new(&attempt))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((moving.worker_id.as_str(), moving.moving), ("w2", true));
    assert_eq!(
        dispatcher
            .incarnation_replaced(&WorkerId::new("w2"), &BTreeSet::new(), later(9))
            .await
            .unwrap(),
        1,
        "held: the old process may have started it"
    );
    dispatcher
        .end_replaced(&InRound::for_tests(), later(19))
        .await
        .unwrap();
    let waiting = db
        .attempt(&AttemptId::new(&attempt))
        .await
        .unwrap()
        .unwrap();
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
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap();
        let held = format!("{attempt}_1");
        handled_unstarted(&dispatcher, "w2", &[&held]);
        if lost {
            dispatcher
                .worker_lost(
                    &InRound::for_tests(),
                    &WorkerId::new("w2"),
                    KeptResults::Used,
                    later(9),
                )
                .await
                .unwrap();
        } else {
            let held = dispatcher
                .incarnation_replaced(&WorkerId::new("w2"), &BTreeSet::new(), later(9))
                .await
                .unwrap();
            assert_eq!(held, 0, "nothing held");
            // Taken back by the next round (M5.2cB).
            dispatcher
                .prepare(&InRound::for_tests(), later(9), &mut Vec::new())
                .await
                .unwrap();
        }
        let waiting = db
            .attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap();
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
    dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .arrivals
        .unsent(&WorkerId::new("w2"), &hold(&format!("{attempt}_1")));
    dispatcher
        .worker_lost(
            &InRound::for_tests(),
            &WorkerId::new("w2"),
            KeptResults::Used,
            later(61),
        )
        .await
        .unwrap();
    let waiting = db
        .attempt(&AttemptId::new(&attempt))
        .await
        .unwrap()
        .unwrap();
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
    // hold's end moved it again. The loss leaves it alone now, its old process perhaps running
    // on (B374): the hold's end moves it, once.
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 3)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    dispatcher
        .incarnation_replaced(&WorkerId::new("w1"), &BTreeSet::new(), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .worker_lost(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            KeptResults::Used,
            later(1),
        )
        .await
        .unwrap();
    let moves = async || {
        let held = db.attempt(&AttemptId::new(&attempt)).await;
        let held = held.unwrap().unwrap();
        (held.cleanup_moves, held.status)
    };
    assert_eq!(moves().await, (0, None), "held");
    // The lease is 10 s here.
    for (at, ended, moved) in [(9, 0, 0), (10, 1, 1), (21, 0, 1)] {
        let done = dispatcher
            .end_replaced(&InRound::for_tests(), later(at))
            .await
            .unwrap();
        assert_eq!(done, ended, "at {at} s");
        assert_eq!(moves().await, (moved, None), "at {at} s");
    }
}

/// agy's review of B374: the hold's end is whole or not at all. A moved cleanup's mark cleared
/// without giving it back left it on a worker gone for good; a failed end counted the hold anew.
#[tokio::test]
async fn a_holds_end_failing_at_any_write_is_done_by_the_next_round() {
    /// A dispatcher with an attempt held for a replaced incarnation, its worker gone too.
    async fn held(dag: Dag, moving: bool) -> (Dispatcher, Database, RunId, AttemptId) {
        let round = InRound::for_tests();
        let (mut dispatcher, db, run_id) = with_run(dag).await;
        let attempt = AttemptId::new(started_attempt(&mut dispatcher).await);
        let mut holder = WorkerId::new("w1");
        if moving {
            dispatcher
                .worker_lost(&round, &holder, KeptResults::Used, ts(NOW))
                .await
                .unwrap();
            holder = WorkerId::new("w2");
            dispatcher
                .register(&holder, "i1", &[], 1, ts(NOW))
                .await
                .unwrap();
            dispatcher.step(&round, ts(NOW)).await.unwrap();
        }
        dispatcher
            .incarnation_replaced(&holder, &BTreeSet::new(), ts(NOW))
            .await
            .unwrap();
        dispatcher
            .worker_lost(&round, &holder, KeptResults::Used, later(1))
            .await
            .unwrap();
        (dispatcher, db, run_id, attempt)
    }
    let round = InRound::for_tests();
    let lost = Some(AttemptStatus::Lost);
    for (name, dag, moving, status, moves) in [
        ("a moved cleanup", dag_with_anywhere(1, 3), true, None, 1),
        ("a cleanup to move", dag_with_anywhere(1, 3), false, None, 1),
        ("a task", dag_with_cleanup(1), false, lost, 0),
    ] {
        let (mut dispatcher, db, run_id, _) = held(dag.clone(), moving).await;
        db.count_writes();
        assert_eq!(dispatcher.end_replaced(&round, later(10)).await.unwrap(), 1);
        let writes = db.writes();
        assert!(writes > 0, "{name}");
        assert_eq!(
            crate::faults::half_done(&db, &run_id, &dispatcher).await,
            Vec::<String>::new(),
            "{name}"
        );
        for nth in 1..=writes {
            let (mut dispatcher, db, run_id, attempt) = held(dag.clone(), moving).await;
            let what = format!("{name}, write {nth} of {writes} failing");
            db.fail_write(nth);
            let failed = dispatcher.end_replaced(&round, later(10)).await;
            assert!(failed.is_err(), "{what}");
            db.count_writes();
            let problems = crate::faults::half_done(&db, &run_id, &dispatcher).await;
            assert_eq!(problems, Vec::<String>::new(), "{what}");
            let done = dispatcher.end_replaced(&round, later(11)).await.unwrap();
            assert_eq!(done, 1, "{what}");
            let ended = db.attempt(&attempt).await.unwrap().unwrap();
            assert_eq!(
                (ended.status, ended.cleanup_moves),
                (status, moves),
                "{what}"
            );
            assert_eq!(ended.worker_id.is_empty(), status.is_none(), "{what}");
        }
    }
}

#[tokio::test]
async fn a_moved_cleanup_refused_or_never_started_waits_again_without_a_move() {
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
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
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
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w2"),
            &refused,
            ts(NOW),
        )
        .await
        .unwrap();
    let stored = db
        .attempt(&AttemptId::new(&attempt))
        .await
        .unwrap()
        .unwrap();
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
    let stored = db
        .attempt(&AttemptId::new(&attempt))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((stored.worker_id.as_str(), stored.status), ("", None));
}

#[tokio::test]
async fn a_cleanup_reported_by_the_worker_it_moved_from_counts_and_doesnt_move() {
    // Decision 282: cut off while its cleanup ran (255), the worker reports it on its return,
    // before the move took place.
    let (mut dispatcher, db, run_id) = with_run(dag_with_anywhere(1, 0)).await;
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
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &cleaned(&attempt),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
        Some(AttemptStatus::Lost)
    );
    let extract = extract_instance(&db, run_id.as_str()).await;
    assert_eq!(extract.cleanup_result, Some(CleanupResult::Ok));
    assert_eq!(db.waiting_cleanups(ts(NOW)).await.unwrap().len(), 0);
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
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
        .task_ended(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &result,
            ts(NOW),
        )
        .await
        .unwrap();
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
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap()
            .len(),
        1
    );
    dispatcher
        .started(&WorkerId::new("w2"), &started(&attempt), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .worker_lost(
            &InRound::for_tests(),
            &WorkerId::new("w2"),
            KeptResults::Used,
            ts(NOW),
        )
        .await
        .unwrap();
    let waiting = db
        .attempt(&AttemptId::new(&attempt))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((waiting.worker_id.as_str(), waiting.cleanup_moves), ("", 2));
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w2"),
            &held(cleaned(&attempt), 1),
            ts(NOW),
        )
        .await
        .unwrap();
    let extract = extract_instance(&db, run_id.as_str()).await;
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
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &cleaned(&attempt),
            ts(NOW),
        )
        .await
        .unwrap();
    let stored = db
        .attempt(&AttemptId::new(&attempt))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((stored.worker_id.as_str(), stored.status), ("w2", None));
}

#[tokio::test]
async fn a_lost_workers_cleanup_waits_for_a_task_it_cant_see_to_stop() {
    let (dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let mut dispatcher = dispatcher.with_cleanup_move_wait(Duration::from_secs(40));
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
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(39))
            .await
            .unwrap(),
        Vec::new()
    );
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .worker_id,
        ""
    );
    assert_eq!(
        dispatcher
            .step(&InRound::for_tests(), later(40))
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .worker_id,
        "w2"
    );
}

#[tokio::test]
async fn a_moved_cleanup_whose_start_arrived_is_not_taken_back() {
    let (dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let arrivals = crate::core::Arrivals::default();
    let mut dispatcher = dispatcher.with_arrivals(arrivals.clone());
    let attempt = moved_to_w2(&mut dispatcher).await;
    let held = format!("{attempt}_1");
    handled_unstarted(&dispatcher, "w2", &[&held]);
    arrivals.start_arrived(&WorkerId::new("w2"), &hold(&held));
    dispatcher
        .expire(&InRound::for_tests(), later(1200))
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .worker_id,
        "w2"
    );
    arrivals.start_handled(&WorkerId::new("w2"), &hold(&held));
    dispatcher
        .expire(&InRound::for_tests(), later(1200))
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .worker_id,
        ""
    );
}

#[tokio::test]
async fn a_moved_cleanup_adopted_after_a_reconnect_is_not_taken_back() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_to_w2(&mut dispatcher).await;
    dispatcher
        .adopt(&WorkerId::new("w2"), &AttemptId::new(&attempt), later(5))
        .await
        .unwrap();
    dispatcher
        .expire(&InRound::for_tests(), later(1200))
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .worker_id,
        "w2"
    );
}

#[tokio::test]
async fn a_moved_cleanup_refused_goes_to_another_worker_and_back_if_none_is_left() {
    let (mut dispatcher, _db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_to_w2(&mut dispatcher).await;
    // Fewer slots than the worker refusing it: picked on room alone, it would never get it.
    dispatcher
        .register(&WorkerId::new("w3"), "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 9, ts(NOW))
        .await
        .unwrap();
    let refused = rejected(
        &format!("{attempt}_1"),
        pb::RejectReason::DiskNotWritable,
        "full",
    );
    dispatcher
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w2"),
            &refused,
            ts(NOW),
        )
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
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w3"),
            &by_w3,
            later(600),
        )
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
        .worker_lost(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            KeptResults::Used,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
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
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
        None
    );
    handled_unstarted(&dispatcher, "w1", &[&attempt]);
    dispatcher
        .expire(&InRound::for_tests(), later(3_600))
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
        Some(AttemptStatus::AssignmentExpired)
    );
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
    dispatcher
        .arrivals
        .unsent(&WorkerId::new("w1"), &hold(&attempt));
    dispatcher
        .worker_lost(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            KeptResults::Used,
            later(61),
        )
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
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
        .started(&WorkerId::new("w1"), &started(&attempt), ts(NOW))
        .await
        .unwrap();
    let reported = BTreeSet::from([attempt.as_str()]);
    assert_eq!(
        dispatcher
            .incarnation_replaced(&WorkerId::new("w1"), &reported, ts(NOW))
            .await
            .unwrap(),
        0,
        "reported in the journal: kept"
    );
    assert_eq!(
        dispatcher
            .incarnation_replaced(&WorkerId::new("w1"), &none, ts(NOW))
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
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
        None
    );
    assert_eq!(dispatcher.metrics.replaced_held.get(), 1, "held, and shown");
    assert_eq!(
        dispatcher
            .end_replaced(&InRound::for_tests(), later(10))
            .await
            .unwrap(),
        1
    );
    assert_eq!(dispatcher.metrics.replaced_held.get(), 0);
    let ended = db
        .attempt(&AttemptId::new(&attempt))
        .await
        .unwrap()
        .unwrap();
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
    let stream = dispatcher.arrivals.new_stream(&WorkerId::new("w1"));
    dispatcher
        .arrivals
        .assigned(&WorkerId::new("w1"), stream, &hold(&known), 1);
    dispatcher
        .arrivals
        .assigned(&WorkerId::new("w1"), stream, &hold(&unknown), 2);
    dispatcher.arrivals.read(&WorkerId::new("w1"), stream, 1);
    let none = BTreeSet::new();
    let held = dispatcher
        .incarnation_replaced(&WorkerId::new("w1"), &none, ts(NOW))
        .await
        .unwrap();
    assert_eq!(held, 1, "the one not known unstarted");
    // Taken back by the next round (M5.2cB).
    dispatcher
        .prepare(&InRound::for_tests(), ts(NOW), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&known))
            .await
            .unwrap()
            .unwrap()
            .status,
        Some(AttemptStatus::AssignmentExpired)
    );
    assert_eq!(
        db.attempt(&AttemptId::new(&unknown))
            .await
            .unwrap()
            .unwrap()
            .status,
        None
    );
    assert_eq!(
        dispatcher
            .end_replaced(&InRound::for_tests(), later(10))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        db.attempt(&AttemptId::new(&unknown))
            .await
            .unwrap()
            .unwrap()
            .status,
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
        dispatcher
            .unreported_unstarted(&WorkerId::new("w1"), &none)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
        None
    );
    assert!(dispatcher.takes_back());
    dispatcher
        .prepare(&InRound::for_tests(), ts(NOW), &mut Vec::new())
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
        Some(AttemptStatus::AssignmentExpired)
    );
    assert!(!dispatcher.takes_back());
}

#[tokio::test]
async fn a_round_assigns_and_takes_back_at_most_so_many_the_rest_in_the_next() {
    // B18: a burst made a round of assignments, and after an outage of expiries, as long as
    // there were tasks and slots.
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
        .register(
            &WorkerId::new("w1"),
            "i1",
            &[],
            u32::try_from(width * 2).unwrap(),
            ts(NOW),
        )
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
        arrivals.start_arrived(&WorkerId::new("w1"), &hold(attempt.id.as_str()));
    }
    dispatcher
        .step(&InRound::for_tests(), later(11))
        .await
        .unwrap();
    let left = db.unstarted_attempts(later(11), &[], 1000).await.unwrap();
    let ids = |attempts: &[schedr_db::attempts::StoredAttempt]| -> Vec<AttemptId> {
        attempts.iter().map(|a| a.id.clone()).collect()
    };
    assert_eq!(ids(&left), ids(&unstarted[..EXPIRIES_PER_ROUND]));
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
            &WorkerId::new("w1"),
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
    let sent = dispatcher.drain(&WorkerId::new("w1"));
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
    assert_eq!(dispatcher.drain(&WorkerId::new("w1")), []);
}

/// F14's review: a moved cleanup isn't taken back while its worker may come back with it
/// finished (disconnected, or read back by a restarted master), as an attempt isn't.
#[tokio::test]
async fn a_moved_cleanup_isnt_taken_back_while_its_worker_may_come_back() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_to_w2(&mut dispatcher).await;
    dispatcher.worker_disconnected(&WorkerId::new("w2"));
    dispatcher
        .expire(&InRound::for_tests(), later(1200))
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .worker_id,
        "w2"
    );

    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_to_w2(&mut dispatcher).await;
    dispatcher.worker_away(&WorkerId::new("w2"));
    dispatcher
        .expire(&InRound::for_tests(), later(1200))
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .worker_id,
        "w2"
    );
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
        .register(&WorkerId::new("w1"), "i1", &[], slots, ts(NOW))
        .await
        .unwrap();
    while !dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap()
        .is_empty()
    {}
    dispatcher.worker_disconnected(&WorkerId::new("w1"));
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, later(1))
        .await
        .unwrap();
    dispatcher
        .step(&InRound::for_tests(), later(1))
        .await
        .unwrap();
    let on_w2 = db.open_attempts(Some(&WorkerId::new("w2"))).await.unwrap();
    assert_eq!(on_w2.len(), 1);
    handled_unstarted(&dispatcher, "w2", &[on_w2[0].id.as_str()]);
    dispatcher
        .expire(&InRound::for_tests(), later(30))
        .await
        .unwrap();
    let stored = db.attempt(&on_w2[0].id).await.unwrap().unwrap();
    assert_eq!(stored.status, Some(AttemptStatus::AssignmentExpired));
    assert_eq!(
        db.open_attempts(Some(&WorkerId::new("w1")))
            .await
            .unwrap()
            .len(),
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
    let _ = dispatcher
        .adopt(&WorkerId::new("w2"), &AttemptId::new(&attempt), later(5))
        .await;
    dispatcher
        .expire(&InRound::for_tests(), later(1200))
        .await
        .unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .worker_id,
        "w2"
    );
}

/// Decision 535: handles come only from the attempt's current hold; a dying earlier run's,
/// under the attempt's own ID, aren't added to the moved cleanup's (agy's fourth review).
#[tokio::test]
async fn handles_of_an_earlier_hold_are_not_the_moved_cleanups() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_anywhere(1, 0)).await;
    let attempt = moved_back_to_w1(&mut dispatcher).await;
    let stale = handles_of(&attempt, 0, &[job("late")]);
    dispatcher
        .handles_added(&WorkerId::new("w1"), &stale)
        .await
        .unwrap();
    assert_eq!(
        db.cleanup_handles(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .len(),
        0
    );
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
        .unreported_unstarted(&WorkerId::new("w1"), &only_stale)
        .await
        .unwrap();
    assert_eq!(found, 1, "the moved cleanup, unreported");
    let held = format!("{attempt}_1");
    let reported = BTreeSet::from([held.as_str()]);
    assert_eq!(
        dispatcher
            .unreported_unstarted(&WorkerId::new("w1"), &reported)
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
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &whole,
            later(601),
        )
        .await
        .unwrap();
    assert_eq!(
        db.rest_owed_by(&AttemptId::new(&attempt)).await.unwrap(),
        None,
        "the rest came"
    );
    assert_eq!(
        extract_instance(&db, run_id.as_str()).await.cleanup_result,
        Some(CleanupResult::Failed)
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
        .worker_lost(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            KeptResults::Used,
            ts(NOW),
        )
        .await
        .unwrap();
    // w2's slots are none of them free; its queue has room.
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 0, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_queue_depth(&WorkerId::new("w2"), 1);
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let moved = db
        .attempt(&AttemptId::new(&attempt))
        .await
        .unwrap()
        .unwrap();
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
        .worker_lost(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            KeptResults::Used,
            ts(NOW),
        )
        .await
        .unwrap();
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 0, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_queue_depth(&WorkerId::new("w2"), 1);
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let hold = assignment(&out[0]).attempt_id.clone();
    // w3: no free slot, room in its queue; w2 gives the cleanup back as slow.
    dispatcher
        .register(&WorkerId::new("w3"), "i1", &[], 0, ts(NOW))
        .await
        .unwrap();
    dispatcher.set_queue_depth(&WorkerId::new("w3"), 1);
    dispatcher
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w2"),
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
        .register(&WorkerId::new("w4"), "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let moved = db
        .attempt(&AttemptId::new(&attempt))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((moved.worker_id.as_str(), out.len()), ("w4", 1), "{out:?}");
}
