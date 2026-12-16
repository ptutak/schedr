//! Tests of cancel and retry.

use pretty_assertions::assert_eq;
use schedr_model::{RunId, WorkerId};

use super::*;

#[tokio::test]
async fn cancelling_a_run_cancels_its_running_attempts() {
    let (mut dispatcher, db, run_id) = with_run(dag(0)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started(&WorkerId::new("w1"), &started(&attempt), ts(NOW))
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
        .finished(&InRound::for_tests(), &WorkerId::new("w1"), &done, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        db.run_tasks(&run_id).await.unwrap().unwrap().state,
        RunState::Cancelled
    );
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
        run_id.as_str(),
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
                &RunId::new("0190a3e5-0000-7000-8000-000000000000"),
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
        .finished(&InRound::for_tests(), &WorkerId::new("w1"), &done, ts(NOW))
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
            .rejected(&InRound::for_tests(), &WorkerId::new("w1"), &busy, ts(NOW))
            .await
            .unwrap();
        assert_eq!(
            state_of(&db, run_id.as_str(), "extract").await,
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
        state_of(&db, run_id.as_str(), "extract").await.0,
        TaskInstanceState::Cancelled
    );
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
        .finished(&InRound::for_tests(), &WorkerId::new("w1"), &done, ts(NOW))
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
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &failed,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "tmp.cleanup").await.0,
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
        .finished(&InRound::for_tests(), &WorkerId::new("w1"), &done, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "tmp.cleanup").await.0,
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
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &failed,
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "tmp.cleanup").await.0,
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
        let after = state_of(&db, run_id.as_str(), "after").await.0;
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
