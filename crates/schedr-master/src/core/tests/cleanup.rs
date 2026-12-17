//! Tests of a cleanup at its barrier, take-backs and a worker's end.

use pretty_assertions::assert_eq;
use schedr_model::{AttemptId, WorkerId};

use super::*;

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
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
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
    let attempt = core
        .db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(attempt.status, None, "{out:?}");
    assert!(
        !out.iter()
            .any(|o| matches!(message(o), master_message::Message::AssignTask(_))),
        "{out:?}"
    );
    // Once its worker is lost, it ends `lost`: its journal said it ran (B240: not known
    // unstarted).
    core.disconnected(&WorkerId::new("w1"), later(12))
        .await
        .unwrap();
    core.tick(later(73)).await.unwrap();
    let attempt = core
        .db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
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
    core.handle_in_round(&WorkerId::new("w1"), started, ts(NOW))
        .await
        .unwrap();
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
    core.tick(later(60)).await.unwrap();
    assert!(
        core.dispatcher().workers().get("w1").is_some(),
        "not yet past the lease"
    );
    core.tick(later(61)).await.unwrap();
    assert!(core.dispatcher().workers().get("w1").is_none());
    let attempt = core
        .db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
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
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
    // Lost at 61 s: the cancel grace (30 s) and the move wait (10 s) from then.
    core.tick(later(61)).await.unwrap();
    assert!(core.dispatcher().workers().get("w1").is_none());
    let state = |core: &MasterCore| {
        let (db, id) = (core.db.clone(), assign.attempt_id.clone());
        async move {
            let attempt = db.attempt(&AttemptId::new(&id)).await.unwrap().unwrap();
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
    core.disconnected(&WorkerId::new("w1"), later(1))
        .await
        .unwrap();
    core.register(&register("w1", "i2", vec![]), later(2))
        .await
        .unwrap();
    let heartbeat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    let state = |core: &MasterCore| {
        let (db, id) = (core.db.clone(), assign.attempt_id.clone());
        async move {
            let attempt = db.attempt(&AttemptId::new(&id)).await.unwrap().unwrap();
            (attempt.status, attempt.cleanup_moves)
        }
    };
    // Held for the lease (60 s) from the old process's last word, at 0 s (decision note 133); then
    // its cleanup moves.
    for at in [10, 20, 30, 40, 50, 59] {
        core.handle_in_round(&WorkerId::new("w1"), heartbeat(), later(at))
            .await
            .unwrap();
        core.tick(later(at)).await.unwrap();
        assert_eq!(state(&core).await, (None, 0), "held at {at} s");
    }
    core.handle_in_round(&WorkerId::new("w1"), heartbeat(), later(60))
        .await
        .unwrap();
    core.tick(later(60)).await.unwrap();
    assert_eq!(state(&core).await, (None, 1), "its cleanup moved");
}

#[tokio::test]
async fn a_restarted_master_takes_back_a_lost_workers_unstarted_attempt_only_after_its_stop() {
    // Grok's review of B234: the wait armed at the loss was in memory; a restart counted only
    // the start timeout from first sight, short of a long cancel grace (120 s here). Since
    // B240 the loss ends it as a started one, its cleanup moving: stored, kept by a restart.
    let settings = Settings {
        dispatch: crate::dispatch::DispatchSettings {
            cancel_grace: Duration::from_secs(120),
            ..crate::dispatch::DispatchSettings::default()
        },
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
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
    core.tick(later(61)).await.unwrap();
    // Killed by 180 s (its cutoff at 60 s, then the grace); a new master from 62 s.
    let mut core = MasterCore::new(db, settings);
    core.restore(later(62)).await.unwrap();
    let state = |core: &MasterCore| {
        let (db, id) = (core.db.clone(), assign.attempt_id.clone());
        async move {
            let attempt = db.attempt(&AttemptId::new(&id)).await.unwrap().unwrap();
            (attempt.status, attempt.cleanup_moves)
        }
    };
    core.tick(later(62)).await.unwrap();
    for at in [100, 144, 181, 250, 253] {
        core.tick(later(at)).await.unwrap();
        assert_eq!(state(&core).await, (None, 1), "at {at} s");
    }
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
    let stream = arrivals.new_stream(&WorkerId::new("w1"));
    arrivals.assigned(&WorkerId::new("w1"), stream, &hold(&assign.attempt_id), 4);
    arrivals.read(&WorkerId::new("w1"), stream, 4);
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
    core.tick(later(61)).await.unwrap();
    let attempt = core
        .db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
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
    let stream = arrivals.new_stream(&WorkerId::new("w1"));
    arrivals.assigned(&WorkerId::new("w1"), stream, &hold(&assign.attempt_id), 4);
    arrivals.read(&WorkerId::new("w1"), stream, 3);
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
    core.tick(later(61)).await.unwrap();
    let attempt = core
        .db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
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
    core.handle_in_round(&WorkerId::new("w1"), finished, later(63))
        .await
        .unwrap();
    let ended = core
        .db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ended.status, Some(schedr_model::AttemptStatus::Lost));
    assert_eq!(
        core.db.waiting_cleanups(later(63)).await.unwrap().len(),
        0,
        "it ran: it doesn't move"
    );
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
    let back = core
        .db
        .attempt(&AttemptId::new(&attempt_id))
        .await
        .unwrap()
        .unwrap();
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
    core.handle_in_round(&WorkerId::new("w1"), done, later(63))
        .await
        .unwrap();
    let ended = core
        .db
        .attempt(&AttemptId::new(&attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ended.status,
        Some(schedr_model::AttemptStatus::Success),
        "its own result counts"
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
    core.handle_in_round(&WorkerId::new("w1"), started, ts(NOW))
        .await
        .unwrap();
    let start = worker_message::Message::CleanupStart(pb::CleanupStart {
        attempt_id: attempt_id.clone(),
        rest: false,
    });
    let out = core
        .handle_in_round(&WorkerId::new("w1"), start, ts(NOW))
        .await
        .unwrap();
    let master_message::Message::CleanupGo(go) = message(&out[0]) else {
        panic!("expected CleanupGo: {out:?}")
    };
    assert!(go.go, "w1 let through");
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
    let moved = core
        .db
        .attempt(&AttemptId::new(&attempt_id))
        .await
        .unwrap()
        .unwrap();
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
    core.handle_in_round(&WorkerId::new("w2"), heartbeat, later(100))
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
    core.handle_in_round(&WorkerId::new("w2"), held(cleaned, 1), later(128))
        .await
        .unwrap();
    assert!(
        !may_start(&mut core, ("w2", 1), &attempt_id, false).await,
        "ended"
    );
    // w1 back with handles the master never got: the rest is its, the attempt ended or not.
    core.disconnected(&WorkerId::new("w1"), later(128))
        .await
        .unwrap();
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
    core.handle_in_round(&WorkerId::new("w2"), heartbeat, later(100))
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
    core.handle_in_round(&WorkerId::new("w2"), held(cleaned, 1), later(126))
        .await
        .unwrap();
    let ended = core
        .db
        .attempt(&AttemptId::new(&attempt_id))
        .await
        .unwrap()
        .unwrap();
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
    core.disconnected(&WorkerId::new("w1"), later(128))
        .await
        .unwrap();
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
    core.handle_in_round(&WorkerId::new("w1"), rest, later(129))
        .await
        .unwrap();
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
            .add_rest_cleanup(&AttemptId::new(&attempt_id), &rest_end())
            .await
            .unwrap()
    );
    core.disconnected(&WorkerId::new("w1"), later(130))
        .await
        .unwrap();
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
#[expect(
    clippy::too_many_lines,
    reason = "its steps, their typed IDs spelled out"
)]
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
    core.handle_in_round(&WorkerId::new("w1"), started, ts(NOW))
        .await
        .unwrap();
    // The task succeeded; w1 was cut off while it cleaned up.
    let ended = worker_message::Message::TaskEnded(pb::TaskEnded {
        result: Some(pb::Finished {
            attempt_id: attempt_id.clone(),
            status: pb::AttemptStatus::Success.into(),
            ..pb::Finished::default()
        }),
    });
    core.handle_in_round(&WorkerId::new("w1"), ended, ts(NOW))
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
    // The moved cleanup run on w2 (a report of it not run doesn't end it: B304).
    let moved = finished_with_cleanup(&attempt_id, pb::AttemptStatus::Lost, pb::CleanupStatus::Ok);
    core.handle_in_round(&WorkerId::new("w2"), held(moved, 1), later(126))
        .await
        .unwrap();
    core.tick(later(127)).await.unwrap();
    let attempt = core
        .db
        .attempt(&AttemptId::new(&attempt_id))
        .await
        .unwrap()
        .unwrap();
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
        &WorkerId::new("w1"),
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
    core.handle_in_round(
        &WorkerId::new("w1"),
        worker_message::Message::Finished(rest),
        later(130),
    )
    .await
    .unwrap();
    assert_eq!(
        state().await.1.as_deref(),
        Some("late_cleanup_failed"),
        "added once"
    );
}

#[tokio::test]
async fn deregistering_forgets_the_worker() {
    let mut core = with_dag().await;
    let bye = worker_message::Message::Deregister(pb::Deregister {});
    assert_eq!(
        core.handle_in_round(&WorkerId::new("w1"), bye, ts(NOW))
            .await
            .unwrap(),
        []
    );
    assert!(!core.is_live(&WorkerId::new("w1")));
    assert!(core.dispatcher().workers().get("w1").is_none());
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
    core.handle_in_round(&WorkerId::new("w1"), started, ts(NOW))
        .await
        .unwrap();
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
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

#[tokio::test]
async fn a_task_cancelled_while_its_worker_is_away_is_cancelled_on_reconnect() {
    // B43: a `CancelTask` (not the run's) missed while away is sent again too.
    let mut core = with_dag().await;
    let attempt = started_attempt(&mut core).await;
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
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
    core.disconnected(&WorkerId::new("w1"), later(1))
        .await
        .unwrap();
    let journal = vec![pb::JournalEntry {
        handles: 0,
        attempt_id: assign.attempt_id.clone(),
        state: pb::JournalState::Running.into(),
    }];
    core.register(&register("w1", "i1", journal), later(2))
        .await
        .unwrap();
    let out = core.tick(later(30)).await.unwrap();
    let attempt = core
        .db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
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
        core.arrivals()
            .start_arrived(&WorkerId::new("w1"), &hold(&id));
        core.db.fail_write(1);
        assert!(
            core.handle_in_round(&WorkerId::new("w1"), reported, later(1))
                .await
                .is_err()
        );
        core.db.count_writes();
        let out = core.tick(later(30)).await.unwrap();
        let attempt = core
            .db
            .attempt(&AttemptId::new(&id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(attempt.status, None, "taken back (result: {result})");
        assert!(
            !out.iter()
                .any(|o| matches!(message(o), master_message::Message::AssignTask(_))),
            "{out:?}"
        );
    }
}

#[tokio::test]
async fn the_registry_follows_a_worker_through_its_states_and_keeps_it_when_lost() {
    let mut core = with_dag().await;
    assert_eq!(
        registry_state(&core, "w1").await,
        (WorkerState::Active, None)
    );
    let draining = worker_message::Message::Draining(pb::Draining {});
    core.handle_in_round(&WorkerId::new("w1"), draining, later(1))
        .await
        .unwrap();
    assert_eq!(registry_state(&core, "w1").await.0, WorkerState::Draining);
    core.disconnected(&WorkerId::new("w1"), later(2))
        .await
        .unwrap();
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

/// A stream of `worker` in place, as the service puts one: its session and what it is sent.
fn connected_session(
    core: &mut MasterCore,
    worker: &WorkerId,
    stream: u64,
) -> (
    std::sync::Arc<crate::session::Session>,
    tokio::sync::mpsc::Receiver<Result<pb::MasterMessage, tonic::Status>>,
) {
    let (sender, sent) = tokio::sync::mpsc::channel(1);
    let session = std::sync::Arc::new(crate::session::Session::new(worker, stream, sender));
    core.sessions_mut().install(&session).unwrap();
    (session, sent)
}

/// B371: the loss of a silent worker is a transaction, and a heartbeat arriving during it was
/// still answered (its session stood until after it), moving on the cutoff of a worker whose
/// attempts were ending `lost`. Its session goes first.
#[tokio::test]
async fn a_worker_whose_loss_is_being_stored_is_answered_no_more() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("db.sqlite").display()
    );
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    let mut core = MasterCore::new(db, Settings::default());
    let w1 = WorkerId::new("w1");
    core.register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let (session, mut sent) = connected_session(&mut core, &w1, 1);
    let sessions = core.sessions();
    let mut outgoing = Vec::new();
    // Another writer holds the database: the loss waits to be stored.
    let mut holder = sqlx::SqlitePool::connect(&url)
        .await
        .unwrap()
        .acquire()
        .await
        .unwrap();
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *holder)
        .await
        .unwrap();
    {
        let mut rest = Box::pin(core.round_part(RoundPart::Rest, later(70), &mut outgoing));
        let stored = tokio::time::timeout(std::time::Duration::from_millis(200), &mut rest).await;
        assert!(stored.is_err(), "the loss is stored behind the lock");
        assert!(
            !sessions.is_current(&session),
            "its heartbeats still answered"
        );
        let ended = sent.recv().await.unwrap();
        assert_eq!(ended.unwrap_err().code(), tonic::Code::Unavailable);
        sqlx::query("ROLLBACK").execute(&mut *holder).await.unwrap();
        rest.await.unwrap();
    }
    assert_eq!(registry_state(&core, "w1").await.0, WorkerState::Lost);
}

/// B371: a worker heard as its session was taken out (its heartbeat may have been answered) isn't
/// lost: disconnected, its attempts kept, it connects again.
#[tokio::test]
async fn a_worker_heard_as_its_session_goes_is_disconnected_not_lost() {
    let mut core = with_dag().await;
    let w1 = WorkerId::new("w1");
    let attempt = AttemptId::new(started_attempt(&mut core).await);
    let (session, mut sent) = connected_session(&mut core, &w1, 1);
    // Found silent by the round; its heartbeat arrives before its session goes.
    core.arrivals().arrived(&w1, later(70));
    let mut outgoing = Vec::new();
    core.lose_if_silent(&InRound::for_tests(), &w1, &mut outgoing, later(70))
        .await
        .unwrap();
    assert!(!core.sessions().is_current(&session));
    assert!(!core.is_live(&w1));
    assert!(!core.dispatcher.workers().get("w1").unwrap().connected);
    assert!(sent.recv().await.unwrap().is_err(), "told to connect again");
    assert_eq!(
        registry_state(&core, "w1").await.0,
        WorkerState::Disconnected
    );
    let open = core.db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(open.status, None);
    // Silent since for a lease, it is.
    core.lose_if_silent(&InRound::for_tests(), &w1, &mut outgoing, later(140))
        .await
        .unwrap();
    assert_eq!(registry_state(&core, "w1").await.0, WorkerState::Lost);
}

/// agy's review of B371: the loss stored, its commit's answer lost, the worker told meanwhile to
/// connect again. Its attempt ended in the database kept a slot in memory for good.
#[tokio::test]
async fn a_worker_back_after_a_loss_stored_unanswered_holds_no_ended_attempt() {
    for stored in [true, false] {
        let mut core = with_dag().await;
        let w1 = WorkerId::new("w1");
        let attempt = AttemptId::new(started_attempt(&mut core).await);
        if stored {
            core.db.lose_commit_answer();
        } else {
            core.db.lose_commit_unstored();
        }
        let mut outgoing = Vec::new();
        core.lose_if_silent(&InRound::for_tests(), &w1, &mut outgoing, later(70))
            .await
            .unwrap_err();
        core.register(&register("w1", "i1", vec![]), later(71))
            .await
            .unwrap();
        let open = core.db.attempt(&attempt).await.unwrap().unwrap();
        assert_eq!(open.status.is_none(), !stored);
        let worker = core.dispatcher.workers().get("w1").unwrap();
        assert_eq!(worker.attempts.contains(&attempt), !stored);
    }
}

/// agy's review of B371: a message read as its stream's session ended, its loss not stored, was
/// recorded as a sign of life nobody had answered: the worker was lost a whole lease later.
#[tokio::test]
async fn a_message_after_its_session_ended_is_no_sign_of_life() {
    let mut core = with_dag().await;
    let w1 = WorkerId::new("w1");
    let arrivals = core.arrivals();
    let stream = arrivals.registered(&w1);
    let (_session, _sent) = connected_session(&mut core, &w1, stream);
    assert!(arrivals.arrived_on(&w1, stream, later(1)));
    core.db.lose_commit_unstored();
    let mut outgoing = Vec::new();
    core.lose_if_silent(&InRound::for_tests(), &w1, &mut outgoing, later(70))
        .await
        .unwrap_err();
    assert!(!arrivals.arrived_on(&w1, stream, later(70)));
    core.lose_if_silent(&InRound::for_tests(), &w1, &mut outgoing, later(71))
        .await
        .unwrap();
    assert_eq!(registry_state(&core, "w1").await.0, WorkerState::Lost);
    // Connected again, its new stream counts.
    let again = arrivals.registered(&w1);
    assert!(arrivals.arrived_on(&w1, again, later(72)));
}

/// B373 (agy's review of B371): an attempt a replaced incarnation left, marked or first seen while
/// the deposed master may still answer that incarnation, ends a lease after that, not before.
#[tokio::test]
async fn a_replaced_incarnations_hold_counts_from_when_a_deposed_master_is_silent() {
    let mut first = with_dag().await;
    let attempt = AttemptId::new(started_attempt(&mut first).await);
    let mut second = MasterCore::new(first.db.clone(), Settings::default());
    second.restore(later(100)).await.unwrap();
    second
        .register(&register("w1", "i2", vec![]), later(101))
        .await
        .unwrap();
    // 20 s of takeover, then the 60 s lease.
    second.tick(later(179)).await.unwrap();
    let held = second.db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(held.status, None);
    second.tick(later(180)).await.unwrap();
    let ended = second.db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(ended.status, Some(schedr_model::AttemptStatus::Lost));
}

/// Decision note 133: an attempt a replaced incarnation left ends a lease after that incarnation was
/// last heard, not after the new one registered.
#[tokio::test]
async fn a_replaced_incarnations_hold_counts_from_its_last_word() {
    let mut core = with_dag().await;
    let w1 = WorkerId::new("w1");
    let attempt = AttemptId::new(started_attempt(&mut core).await);
    let heartbeat = worker_message::Message::Heartbeat(pb::Heartbeat::default());
    core.handle(&w1, heartbeat, later(10)).await.unwrap();
    core.disconnected(&w1, later(12)).await.unwrap();
    core.register(&register("w1", "i2", vec![]), later(35))
        .await
        .unwrap();
    core.tick(later(69)).await.unwrap();
    let held = core.db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(held.status, None);
    core.tick(later(70)).await.unwrap();
    let ended = core.db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(ended.status, Some(schedr_model::AttemptStatus::Lost));
}

/// agy's review of R1.5.2j: a worker replaced again and again (crash-looping, each process heard a
/// while) moved its first process's hold on with every restart, its attempt never ended.
#[tokio::test]
async fn a_later_replacement_doesnt_move_an_earlier_ones_hold() {
    let mut core = with_dag().await;
    let w1 = WorkerId::new("w1");
    let attempt = AttemptId::new(started_attempt(&mut core).await);
    core.disconnected(&w1, later(1)).await.unwrap();
    for (incarnation, at) in [("i2", 5), ("i3", 50)] {
        core.register(&register("w1", incarnation, vec![]), later(at))
            .await
            .unwrap();
        let heartbeat = worker_message::Message::Heartbeat(pb::Heartbeat::default());
        core.handle(&w1, heartbeat, later(at + 5)).await.unwrap();
        core.disconnected(&w1, later(at + 6)).await.unwrap();
    }
    core.tick(later(59)).await.unwrap();
    let held = core.db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(held.status, None);
    core.tick(later(60)).await.unwrap();
    let ended = core.db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(ended.status, Some(schedr_model::AttemptStatus::Lost));
}

/// agy's second review of R1.5.2j: a hold ended by a commit whose answer was lost left when it
/// began in memory; its process back, its cleanup given back and replaced again, the new hold
/// counted from the old one's beginning and ended at once, beside that process.
#[tokio::test]
async fn a_new_hold_counts_from_its_own_process_after_a_lost_commit_answer() {
    let mut core = with_dag_of(&anywhere_file()).await;
    let w1 = WorkerId::new("w1");
    let id = started_attempt(&mut core).await;
    let attempt = AttemptId::new(id.as_str());
    core.disconnected(&w1, later(1)).await.unwrap();
    core.register(&register("w1", "i2", vec![]), later(5))
        .await
        .unwrap();
    core.disconnected(&w1, later(6)).await.unwrap();
    core.db.lose_commit_answer();
    core.dispatcher
        .end_replaced(&InRound::for_tests(), later(60))
        .await
        .unwrap_err();
    core.register(&register("w1", "i1", running(&id, 0)), later(61))
        .await
        .unwrap();
    let back = core.db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(back.worker_id, "w1", "its cleanup given back");
    let heartbeat = worker_message::Message::Heartbeat(pb::Heartbeat::default());
    core.handle(&w1, heartbeat, later(62)).await.unwrap();
    core.disconnected(&w1, later(63)).await.unwrap();
    core.register(&register("w1", "i3", vec![]), later(64))
        .await
        .unwrap();
    for at in [65, 121] {
        core.tick(later(at)).await.unwrap();
        let held = core.db.attempt(&attempt).await.unwrap().unwrap();
        assert_eq!(held.worker_id, "w1", "held at {at} s");
    }
    core.tick(later(122)).await.unwrap();
    let moved = core.db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(moved.worker_id, "", "its cleanup waits to move");
}

/// B374: the new incarnation gone within the hold (deregistered here) ended the old one's attempts
/// at once, its process perhaps still running them.
#[tokio::test]
async fn a_replaced_incarnations_attempt_outlives_the_new_one_going_away() {
    let mut core = with_dag().await;
    let w1 = WorkerId::new("w1");
    let attempt = AttemptId::new(started_attempt(&mut core).await);
    core.disconnected(&w1, later(1)).await.unwrap();
    core.register(&register("w1", "i2", vec![]), later(5))
        .await
        .unwrap();
    let bye = worker_message::Message::Deregister(pb::Deregister {});
    core.handle_in_round(&w1, bye, later(10)).await.unwrap();
    assert_eq!(registry_state(&core, "w1").await.0, WorkerState::Offline);
    core.tick(later(59)).await.unwrap();
    let held = core.db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(held.status, None);
    core.tick(later(60)).await.unwrap();
    let ended = core.db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(ended.status, Some(schedr_model::AttemptStatus::Lost));
}

/// agy's review of B374: a round's probe taken before the old incarnation was replaced said no
/// attempt is held, and the new one's end, in that round, ended them at once. Held is read with
/// the attempt.
#[tokio::test]
async fn a_held_attempt_is_seen_behind_a_rounds_stale_probe() {
    let mut core = with_dag().await;
    let w1 = WorkerId::new("w1");
    let attempt = AttemptId::new(started_attempt(&mut core).await);
    core.disconnected(&w1, later(1)).await.unwrap();
    let db = core.db.clone();
    let round = db.in_round(later(5), Duration::ZERO, async {
        assert!(db.replaced_attempts().await.unwrap().is_empty(), "probed");
        core.register(&register("w1", "i2", vec![]), later(5))
            .await
            .unwrap();
        let bye = worker_message::Message::Deregister(pb::Deregister {});
        core.handle_in_round(&w1, bye, later(6)).await.unwrap();
    });
    Box::pin(round).await;
    let held = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(held.status, None);
    // The master restarted too, its worker gone: the hold alone ends it.
    let mut restarted = MasterCore::new(db.clone(), Settings::default());
    assert_eq!(restarted.restore(later(10)).await.unwrap(), 0);
    restarted.tick(later(10)).await.unwrap();
    restarted.tick(later(89)).await.unwrap();
    let held = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(held.status, None);
    restarted.tick(later(90)).await.unwrap();
    let ended = db.attempt(&attempt).await.unwrap().unwrap();
    assert_eq!(ended.status, Some(schedr_model::AttemptStatus::Lost));
}

#[tokio::test]
async fn a_deregistered_worker_stays_listed_as_offline() {
    let mut core = with_dag().await;
    let bye = worker_message::Message::Deregister(pb::Deregister {});
    core.handle_in_round(&WorkerId::new("w1"), bye, later(3))
        .await
        .unwrap();
    assert_eq!(
        registry_state(&core, "w1").await,
        (WorkerState::Offline, Some(later(3)))
    );
}

#[tokio::test]
async fn a_replaced_incarnations_hold_survives_a_master_restart() {
    // Decision 443: the mark is stored; a restarted master holds it a whole lease from when
    // a deposed one can't answer any more (20 s after its start, decision 444), then ends it.
    let mut first = with_dag().await;
    let attempt = started_attempt(&mut first).await;
    first
        .disconnected(&WorkerId::new("w1"), later(1))
        .await
        .unwrap();
    first
        .register(&register("w1", "i2", vec![]), later(5))
        .await
        .unwrap();
    let db = first.db.clone();
    let mut restarted = MasterCore::new(db.clone(), Settings::default());
    restarted.restore(later(30)).await.unwrap();
    restarted.tick(later(30)).await.unwrap();
    restarted.tick(later(109)).await.unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
        None
    );
    restarted.tick(later(110)).await.unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
        Some(schedr_model::AttemptStatus::Lost)
    );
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
    assert!(!restarted.is_live(&WorkerId::new("w1")));
    assert_eq!(
        registry_state(&restarted, "w1").await.0,
        WorkerState::Disconnected
    );
    restarted.tick(later(180)).await.unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
        None
    );
    restarted.tick(later(181)).await.unwrap();
    assert_eq!(
        db.attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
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
        let open = db
            .attempt(&AttemptId::new(&assign.attempt_id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(open.status, None, "taken back at {at} s");
    }
    // Then its worker is lost, and with nothing heard of its stream since the restart the
    // attempt may have started there: `lost` (B240).
    restarted.tick(later(181)).await.unwrap();
    let ended = db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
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
    core.handle_in_round(&WorkerId::new("w1"), heartbeat, later(50))
        .await
        .unwrap();
    core.disconnected(&WorkerId::new("w1"), later(50))
        .await
        .unwrap();
    for at in [61, 100, 110] {
        core.tick(later(at)).await.unwrap();
        let open = core
            .db
            .attempt(&AttemptId::new(&assign.attempt_id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(open.status, None, "taken back at {at} s");
    }
}

#[tokio::test]
async fn a_connections_job_is_lost_with_its_worker() {
    let mut core = with_connection().await;
    let (_, id) = check(&mut core).await;
    let bye = worker_message::Message::Deregister(pb::Deregister {});
    core.handle_in_round(&WorkerId::new("w1"), bye, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        stored(&core, &id).await,
        json!({"jobs": [{"root": "etl", "worker": "w1", "state": "lost",
                         "reason": "worker `w1` went away before answering"}]})
    );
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
    core.handle_in_round(&WorkerId::new("w9"), done(), ts(NOW))
        .await
        .unwrap();
    refuse(&core, "commands", "NEW.result LIKE '%done%'").await;
    assert!(
        core.handle_in_round(&WorkerId::new("w1"), done(), ts(NOW))
            .await
            .is_err()
    );
    allow(&core, "commands").await;
    let bye = worker_message::Message::Deregister(pb::Deregister {});
    core.handle_in_round(&WorkerId::new("w1"), bye, ts(NOW))
        .await
        .unwrap();
    assert_eq!(stored(&core, &id).await["jobs"][0]["state"], "lost");
}

#[tokio::test]
async fn a_connections_job_is_lost_when_its_worker_restarts_or_doesnt_answer_in_time() {
    let mut core = with_connection().await;
    let (_, restarted) = check(&mut core).await;
    core.disconnected(&WorkerId::new("w1"), later(1))
        .await
        .unwrap();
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
    core.disconnected(&WorkerId::new("w1"), later(1))
        .await
        .unwrap();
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
    core.disconnected(&WorkerId::new("w1"), later(1))
        .await
        .unwrap();
    let next = pb::Register {
        connection: 6,
        ..register("w1", "i1", vec![])
    };
    let before = core.before_registration(&WorkerId::new("w1"));
    core.register(&next, later(2)).await.unwrap();
    core.registration_undone(&WorkerId::new("w1"), &before);
    assert!(!core.is_live(&WorkerId::new("w1")));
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
    let out = core.tick(later(125)).await.unwrap();
    assert!(
        !out.iter().any(|o| o.worker_id == "w2"),
        "nothing for w2, which hasn't the plugin: {out:?}"
    );
    let attempt = core
        .db
        .attempt(&AttemptId::new(&attempt_id))
        .await
        .unwrap()
        .unwrap();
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

/// Agy's sixth review of M5.3g: a registration failing half-way, after the dispatcher had taken
/// the worker as connected, left it so with no stream: rounds picked a worker nobody could reach.
/// The rule: a connection goes not live in one place, which tells the dispatcher too.
#[tokio::test]
async fn a_registration_failing_half_way_leaves_the_worker_disconnected_everywhere() {
    let mut core = with_dag_of(&dag_file()).await;
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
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
    assert!(!core.is_live(&WorkerId::new("w1")));
    assert!(
        !core.dispatcher().worker("w1").unwrap().connected,
        "not live in the core, not connected at the dispatcher"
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
    core.handle_in_round(&WorkerId::new("w1"), started, ts(NOW))
        .await
        .unwrap();
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
    // Lost: its cleanup waits to move, no worker to take it.
    core.tick(later(61)).await.unwrap();
    let waiting = core
        .db
        .attempt(&AttemptId::new(&attempt_id))
        .await
        .unwrap()
        .unwrap();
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
    let back = core
        .db
        .attempt(&AttemptId::new(&attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((back.worker_id.as_str(), back.status), ("w1", None));
    assert!(
        may_start(&mut core, ("w1", 0), &attempt_id, false).await,
        "its cleanup may run there"
    );
    let cleaned =
        finished_with_cleanup(&attempt_id, pb::AttemptStatus::Lost, pb::CleanupStatus::Ok);
    core.handle_in_round(&WorkerId::new("w1"), cleaned, later(63))
        .await
        .unwrap();
    core.tick(later(64)).await.unwrap();
    let ended = core
        .db
        .attempt(&AttemptId::new(&attempt_id))
        .await
        .unwrap()
        .unwrap();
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
    core.handle_in_round(&WorkerId::new("w1"), stale, later(130))
        .await
        .unwrap();
    core.tick(later(131)).await.unwrap();
    let still = core
        .db
        .attempt(&AttemptId::new(&attempt_id))
        .await
        .unwrap()
        .unwrap();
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
    core.handle_in_round(&WorkerId::new("w1"), started, ts(NOW))
        .await
        .unwrap();
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
    core.tick(later(61)).await.unwrap();
    // Past the move's wait, no worker: shown as waiting for one.
    core.tick(later(125)).await.unwrap();
    let attempt = core
        .db
        .attempt(&AttemptId::new(&attempt_id))
        .await
        .unwrap()
        .unwrap();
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

/// Decision 535 (agy's fifth review of B304): the rest of the handles is hold 0's, the task's
/// own run's. A journal entry of another hold from the worker that owes the rest is told `Kill`,
/// never `CLEAN_REST`.
#[tokio::test]
async fn only_hold_0_is_told_to_clean_the_rest() {
    let (mut core, attempt_id) = Box::pin(moved_to_w2_and_refused()).await;
    assert_eq!(
        core.db
            .rest_owed_by(&AttemptId::new(&attempt_id))
            .await
            .unwrap()
            .as_ref()
            .map(schedr_model::WorkerId::as_str),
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

/// B305 (fixed by decision 535): a late `Finished` of an attempt's earlier hold, read on the stream
/// after its moved cleanup was assigned there, doesn't erase that assignment's record: they are
/// two IDs, so the master still tells the cleanup never started.
#[test]
fn an_earlier_holds_late_finished_leaves_the_moved_cleanups_assignment_known() {
    let arrivals = Arrivals::default();
    let stream = arrivals.new_stream(&WorkerId::new("w1"));
    arrivals.assigned(&WorkerId::new("w1"), stream, &hold("a1_1"), 4);
    arrivals.answered_on(&WorkerId::new("w1"), stream, &hold("a1"));
    arrivals.read(&WorkerId::new("w1"), stream, 4);
    assert!(
        arrivals.never_started(&WorkerId::new("w1"), &hold("a1_1")),
        "the moved cleanup's assignment is still known, and never started"
    );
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
        core.handle_in_round(&WorkerId::new("w1"), started, ts(NOW))
            .await
            .unwrap();
        if task_ended {
            let ended = worker_message::Message::TaskEnded(pb::TaskEnded {
                result: Some(pb::Finished {
                    attempt_id: attempt_id.clone(),
                    status: pb::AttemptStatus::Success.into(),
                    ..pb::Finished::default()
                }),
            });
            core.handle_in_round(&WorkerId::new("w1"), ended, ts(NOW))
                .await
                .unwrap();
        }
        core.disconnected(&WorkerId::new("w1"), ts(NOW))
            .await
            .unwrap();
        core.tick(later(61)).await.unwrap();
        core.register(&register("w2", "i2", vec![]), later(62))
            .await
            .unwrap();
        // Just past the loss, before the cancel grace and the move wait.
        core.tick(later(63)).await.unwrap();
        let moved = core
            .db
            .attempt(&AttemptId::new(&attempt_id))
            .await
            .unwrap()
            .unwrap();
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
            core.handle_in_round(&WorkerId::new("w2"), given_back, later(65))
                .await
                .unwrap();
            let back = core
                .db
                .attempt(&AttemptId::new(&attempt_id))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(back.worker_id, "");
            core.tick(later(66)).await.unwrap();
            let again = core
                .db
                .attempt(&AttemptId::new(&attempt_id))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(again.worker_id, "w2", "out again at once");
        }
    }
}
