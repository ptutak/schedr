//! Tests of what workers report of their attempts.

use pretty_assertions::assert_eq;
use schedr_model::{AttemptId, DagId, TaskId, WorkerId};

use super::*;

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
            .started(&WorkerId::new("w1"), &started(&extract_attempt), ts(NOW))
            .await
            .unwrap(),
        None
    );
    let ack = dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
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
        .started(&WorkerId::new("w1"), &started(&load.attempt_id), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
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
        .started(&WorkerId::new("w1"), &started(&attempt), later)
        .await
        .unwrap();
    let done = pb::Finished {
        duration_ms: Some(300),
        ..finished(&attempt, pb::AttemptStatus::Success, &json!([1]))
    };
    // The master's wall clock stepped back 4 s between `Started` and `Finished`.
    let stepped_back = later - jiff::SignedDuration::from_secs(4);
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &done,
            stepped_back,
        )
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
    dispatcher
        .started(&WorkerId::new("w1"), &forked, ts(NOW))
        .await
        .unwrap();
    let attempts = db.task_attempts(&run_id, &id("extract")).await.unwrap();
    assert_eq!(attempts[0].start_method.as_deref(), Some("fork"));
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
    dispatcher
        .started(&WorkerId::new("w1"), &start, arrived)
        .await
        .unwrap();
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
            .started_group(&WorkerId::new("w1"), &[start], arrived)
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
    dispatcher
        .started(&WorkerId::new("w1"), &start, arrived)
        .await
        .unwrap();
    let attempts = db.task_attempts(&run_id, &id("extract")).await.unwrap();
    assert_eq!(
        attempts[0].started_at.map(Timestamp::as_millisecond),
        at(1_500)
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
        .started(&WorkerId::new("w1"), &started(&attempt), ts(NOW))
        .await
        .unwrap();
    let failed = finished(&attempt, pb::AttemptStatus::Failed, &json!(null));
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &failed,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::UpForRetry
    );
    let again = dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &failed,
            ts(NOW),
        )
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
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &unknown,
            ts(NOW),
        )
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
        .register(&WorkerId::new("w2"), "i2", &[], 2, ts(NOW))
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
        .finished(&InRound::for_tests(), &WorkerId::new(other), &done, ts(NOW))
        .await
        .unwrap();
    assert!(matches!(
        answer.message.message,
        Some(Message::FinishedAck(_))
    ));
    assert_eq!(answer.worker_id, other);
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
        None
    );
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Running
    );
    // Its own worker's finish still counts.
    dispatcher
        .finished(&InRound::for_tests(), &owner, &done, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Success
    );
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
            &WorkerId::new("w1"),
            &rejected(&attempt, pb::RejectReason::NoFreeSlot, ""),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await,
        (TaskInstanceState::Queued, 0)
    );
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(assignment(&out[0]).try_number, 1);
}

#[tokio::test]
async fn worker_specific_rejections_try_other_workers_then_make_the_task_unschedulable() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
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
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &no_venv(&first),
            ts(NOW),
        )
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    assert_eq!(out[0].worker_id, "w2");
    let second = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w2"),
            &no_venv(&second),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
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
        .register(&WorkerId::new("w3"), "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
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
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w2"),
            &reason,
            ts(NOW),
        )
        .await
        .unwrap();
    dispatcher
        .started(&WorkerId::new("w1"), &started(&attempt), ts(NOW))
        .await
        .unwrap();
    dispatcher
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &reason,
            ts(NOW),
        )
        .await
        .unwrap();
    let unknown = rejected(
        "0190a3e5-0000-7000-8000-000000000000",
        pb::RejectReason::NoFreeSlot,
        "",
    );
    dispatcher
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &unknown,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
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
        .rejected(&InRound::for_tests(), &WorkerId::new("w1"), &bad, ts(NOW))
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
            .finished(&InRound::for_tests(), &WorkerId::new("w1"), &bad, ts(NOW))
            .await,
        Err(DispatchError::BadMessage { .. })
    ));
}

#[tokio::test]
async fn handles_sent_again_count_once_so_the_new_ones_still_fit() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_cleanup(1)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    let big = |id: &str| json!({"handle_type": "Job", "value": id.repeat(600_000)});
    let small = json!({"handle_type": "Job", "value": "b".repeat(100_000)});
    let first = handles_of(&attempt, 0, &[big("a")]);
    dispatcher
        .handles_added(&WorkerId::new("w1"), &first)
        .await
        .unwrap();
    let again = handles_of(&attempt, 0, &[big("a"), small]);
    dispatcher
        .handles_added(&WorkerId::new("w1"), &again)
        .await
        .unwrap();
    assert_eq!(
        db.cleanup_handles(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn the_limit_on_handles_counts_bytes_and_any_first_place_is_safe() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_cleanup(1)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    let wide = json!({"handle_type": "Job", "value": "\u{1F600}".repeat(100_000)});
    for first in 0..5 {
        let one = handles_of(&attempt, first, std::slice::from_ref(&wide));
        dispatcher
            .handles_added(&WorkerId::new("w1"), &one)
            .await
            .unwrap();
    }
    let kept = db.cleanup_handles(&AttemptId::new(&attempt)).await.unwrap();
    let bytes: usize = kept.iter().map(String::len).sum();
    assert!(bytes <= 1 << 20, "{bytes} bytes kept");
    let last = handles_of(&attempt, u32::MAX, &[job("a"), job("b")]);
    dispatcher
        .handles_added(&WorkerId::new("w1"), &last)
        .await
        .unwrap();
}

#[tokio::test]
async fn handles_are_kept_once_for_the_attempts_own_worker_and_up_to_the_limit() {
    let (mut dispatcher, db, _run_id) = with_run(dag_with_cleanup(1)).await;
    let attempt = started_attempt(&mut dispatcher).await;
    let first = handles_of(&attempt, 0, &[job("j-1")]);
    dispatcher
        .handles_added(&WorkerId::new("w1"), &first)
        .await
        .unwrap();
    // Sent again after a reconnect, with one more; another worker's are ignored.
    let again = handles_of(&attempt, 0, &[job("other"), job("j-2")]);
    dispatcher
        .handles_added(&WorkerId::new("w1"), &again)
        .await
        .unwrap();
    let forged = handles_of(&attempt, 9, &[job("forged")]);
    dispatcher
        .handles_added(&WorkerId::new("w9"), &forged)
        .await
        .unwrap();
    let kept = db.cleanup_handles(&AttemptId::new(&attempt)).await.unwrap();
    assert_eq!(kept.len(), 2);
    assert!(
        kept[0].contains("j-1") && kept[1].contains("j-2"),
        "{kept:?}"
    );
    let not_a_handle = handles_of(&attempt, 5, &[json!(1)]);
    dispatcher
        .handles_added(&WorkerId::new("w1"), &not_a_handle)
        .await
        .unwrap();
    let huge = json!({"handle_type": "Job", "value": "x".repeat(2 << 20)});
    let too_much = handles_of(&attempt, 5, &[huge]);
    dispatcher
        .handles_added(&WorkerId::new("w1"), &too_much)
        .await
        .unwrap();
    assert_eq!(
        db.cleanup_handles(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn worker_specific_and_code_rejections_together_make_the_task_unschedulable() {
    let (dispatcher, db, run_id) = with_run(dag(0)).await;
    let mut dispatcher = dispatcher.with_code_wait(Duration::from_secs(60));
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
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
                &WorkerId::new(worker),
                &rejected(&attempt, reason, "no"),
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
    assert_eq!(
        reason_of(&db, run_id.as_str(), "extract").await.as_deref(),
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
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &missing(&first),
            ts(NOW),
        )
        .await
        .unwrap();
    let out = dispatcher
        .step(&InRound::for_tests(), later(35))
        .await
        .unwrap();
    let second = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started(&WorkerId::new("w1"), &started(&second), later(35))
        .await
        .unwrap();
    let failed = finished(&second, pb::AttemptStatus::Failed, &json!(null));
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &failed,
            later(36),
        )
        .await
        .unwrap();
    // The retry, long after the first rejection, meets missing code again: a fresh wait.
    let out = dispatcher
        .step(&InRound::for_tests(), later(600))
        .await
        .unwrap();
    let third = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .rejected(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &missing(&third),
            later(600),
        )
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Queued
    );
}

#[tokio::test]
async fn a_task_every_remaining_worker_rejected_says_so() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    dispatcher
        .register(&WorkerId::new("w2"), "i1", &[], 1, ts(NOW))
        .await
        .unwrap();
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
        dispatcher
            .step(&InRound::for_tests(), ts(NOW))
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        reason_of(&db, run_id.as_str(), "extract").await.as_deref(),
        Some("every active worker serving queue `default` rejected it")
    );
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
        .started(&WorkerId::new("w1"), &started(&extract), ts(NOW))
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
        state_of(&db, run_id.as_str(), "load").await.0,
        TaskInstanceState::Cancelled
    );
    assert_eq!(
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Running
    );
    redefine(&db, dag(0)).await;
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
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
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Success
    );
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    assert_eq!(run.state, RunState::Cancelled);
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
    db.mark_adopted(&AttemptId::new(&id), ts(NOW))
        .await
        .unwrap();
    dispatcher.give_results_reads(reads);
    dispatcher.take_witnesses();
    dispatcher
        .started_batch(&[(&WorkerId::new("w1"), &[started(&id)])], ts(NOW))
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
async fn the_counts_are_read_back_after_a_restart() {
    // Decision 88A: a new master counts what the old one left running.
    let (mut dispatcher, db, run_id) =
        with_run(limited(&json!({"max_active_per_run": 2}), &json!({}))).await;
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
        2
    );
    let mut restarted = Dispatcher::tested(db.clone());
    restarted
        .register(&WorkerId::new("w2"), "i1", &[], 10, ts(NOW))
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
        .finished(&InRound::for_tests(), &WorkerId::new("w1"), &done, ts(NOW))
        .await
        .unwrap();
    dispatcher
        .finished(&InRound::for_tests(), &WorkerId::new("w1"), &done, ts(NOW))
        .await
        .unwrap();
    let off = db
        .wait_step_strikes(&DagId::new("sync").unwrap(), &TaskId::new("wait").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(off.strikes, 1);
    assert_eq!(off.off_code.as_deref(), Some("h1"));
}

#[tokio::test]
async fn a_success_forgets_its_strikes() {
    let (mut dispatcher, db, _) = with_run(sensor_dag()).await;
    assert!(
        !db.strike_wait_step(
            (&DagId::new("sync").unwrap(), &TaskId::new("wait").unwrap()),
            3,
            "h1",
            ts(NOW)
        )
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
        .finished(&InRound::for_tests(), &WorkerId::new("w1"), &done, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        db.wait_step_strikes(&DagId::new("sync").unwrap(), &TaskId::new("wait").unwrap())
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn a_success_in_a_group_forgets_its_strikes() {
    // M5.1d: a group's wait steps cleared together, as `finished` clears each.
    let (mut dispatcher, db, _) = with_run(sensor_dag()).await;
    db.strike_wait_step(
        (&DagId::new("sync").unwrap(), &TaskId::new("wait").unwrap()),
        3,
        "h1",
        ts(NOW),
    )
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
        .finished_group(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &[done],
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        db.wait_step_strikes(&DagId::new("sync").unwrap(), &TaskId::new("wait").unwrap())
            .await
            .unwrap(),
        None
    );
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
            .started(&WorkerId::new("w1"), &started(attempt), ts(NOW))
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
        .finished_group(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &[success, struck],
            ts(NOW),
        )
        .await
        .unwrap();
    let off = db
        .wait_step_strikes(&DagId::new("sync").unwrap(), &TaskId::new("wait").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((off.strikes, off.off_code.as_deref()), (1, Some("h1")));
    assert!(off.off_at.is_some());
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
        .started(&WorkerId::new("w1"), &started(&attempt), ts(NOW))
        .await
        .unwrap();
    let failed = finished(&attempt, pb::AttemptStatus::Failed, &json!(null));
    let at = later(20);
    dispatcher
        .finished(&InRound::for_tests(), &WorkerId::new("w1"), &failed, at)
        .await
        .unwrap();
    let out = dispatcher.step(&InRound::for_tests(), at).await.unwrap();
    assert_eq!(max_wait_sent(&out[0]), Some(40_000));
    // `delay` counts from it too (M4.11g).
    assert_eq!(assignment(&out[0]).first_started, Some(proto_time(ts(NOW))));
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
        let ids: Vec<AttemptId> = attempts.iter().map(AttemptId::new).collect();
        let refs: Vec<&AttemptId> = ids.iter().collect();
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
        one_by_one.extend(
            alone
                .started(&WorkerId::new("w1"), &started, ts(NOW))
                .await
                .unwrap(),
        );
    }
    let alone_writes = alone_db.writes();
    let (mut together, db, _, attempts) = twenty_assigned().await;
    db.count_writes();
    let answered = together
        .started_group(&WorkerId::new("w1"), &group(&attempts), ts(NOW))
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
            &WorkerId::new("w1"),
            std::slice::from_ref(&success),
            ts(NOW),
        )
        .await
        .unwrap();
    db.count_writes();
    let acks = dispatcher
        .finished_group(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &[success],
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(acks.len(), 1);
    assert_eq!(db.writes(), 0);
    assert_eq!(
        state_of(&db, run_id.as_str(), "e0").await.0,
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
                &WorkerId::new("w1"),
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
        .finished_group(&InRound::for_tests(), &WorkerId::new("w1"), &group, ts(NOW))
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
        .finished_group(&InRound::for_tests(), &WorkerId::new("w1"), &group, ts(NOW))
        .await
        .unwrap();
    assert_eq!(acks.len(), 3);
    let foreign = dispatcher
        .finished_group(
            &InRound::for_tests(),
            &WorkerId::new("w2"),
            &[success(&attempts[2])],
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(foreign.len(), 1);
    assert_eq!(
        state_of(&db, run_id.as_str(), "e0").await.0,
        TaskInstanceState::Success
    );
    assert_eq!(
        state_of(&db, run_id.as_str(), "e1").await.0,
        TaskInstanceState::Success
    );
    assert_eq!(
        state_of(&db, run_id.as_str(), "e2").await.0,
        TaskInstanceState::Running
    );
    assert_eq!(
        db.attempts_by_ids(&[&AttemptId::new(attempts[2].as_str())])
            .await
            .unwrap()[0]
            .status,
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
            .started(&WorkerId::new("w1"), &started(id), ts(NOW))
            .await
            .unwrap();
    }
    let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    let typed: Vec<AttemptId> = refs.iter().map(|id| AttemptId::new(*id)).collect();
    let by_index: BTreeMap<i32, AttemptId> = db
        .attempts_by_ids(&typed.iter().collect::<Vec<_>>())
        .await
        .unwrap()
        .into_iter()
        .map(|a| (a.map_index, a.id))
        .collect();
    dispatcher.give_results_reads(ResultsReads::read(&db, &refs).await.unwrap());
    let gone = pb::Finished {
        error_kind: schedr_model::runner::TASK_NOT_FOUND.to_owned(),
        ..finished(
            by_index[&0].as_str(),
            pb::AttemptStatus::Failed,
            &json!(null),
        )
    };
    let success = finished(by_index[&1].as_str(), pb::AttemptStatus::Success, &json!(7));
    dispatcher
        .finished_batch(&round, &[(&WorkerId::new("w1"), &[gone, success])], ts(NOW))
        .await
        .unwrap();
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    let one = run.instances.iter().find(|i| i.map_index == 1).unwrap();
    assert_eq!(one.state, TaskInstanceState::Cancelled);
    assert_eq!(db.output(&one.id).await.unwrap(), None);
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
            .started(&WorkerId::new("w1"), &started(id), ts(NOW))
            .await
            .unwrap();
    }
    let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    let typed: Vec<AttemptId> = refs.iter().map(|id| AttemptId::new(*id)).collect();
    let by_index: BTreeMap<i32, AttemptId> = db
        .attempts_by_ids(&typed.iter().collect::<Vec<_>>())
        .await
        .unwrap()
        .into_iter()
        .map(|a| (a.map_index, a.id))
        .collect();
    let success = finished(by_index[&1].as_str(), pb::AttemptStatus::Success, &json!(7));
    let gone = pb::Finished {
        error_kind: schedr_model::runner::TASK_NOT_FOUND.to_owned(),
        ..finished(
            by_index[&0].as_str(),
            pb::AttemptStatus::Failed,
            &json!(null),
        )
    };
    dispatcher
        .finished_group(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &[success, gone],
            ts(NOW),
        )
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
        .finished_batch(
            &InRound::for_tests(),
            &[(&WorkerId::new("w1"), &group)],
            later(601),
        )
        .await
        .unwrap();
    let extract = extract_instance(&db, run_id.as_str()).await;
    assert_eq!(
        extract.cleanup_result,
        Some(CleanupResult::Ok),
        "the current hold's report ended it"
    );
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
        .started(&WorkerId::new("w1"), &started(&attempt), ts(NOW))
        .await
        .unwrap();
    // Failed with no retry: its downstream can't run, so the run ends.
    let done = finished(&attempt, pb::AttemptStatus::Failed, &json!(null));
    dispatcher
        .finished(&InRound::for_tests(), &WorkerId::new("w1"), &done, ts(NOW))
        .await
        .unwrap();
    let lines = dispatcher.take_timeline();
    let last = lines.last().unwrap();
    assert_eq!(last.message, "the run ended: failed", "{lines:?}");
    let about = schedr_db::timeline::About::Run { run_id, task: None };
    assert_eq!(last.about, about);
}
