//! Tests of a worker's registration.

use pretty_assertions::assert_eq;
use schedr_model::{AttemptId, WorkerId};

use super::*;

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
    assert!(core.is_live(&WorkerId::new("w1")));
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
async fn a_second_register_on_the_stream_is_a_bad_message() {
    let mut core = with_dag().await;
    let again = worker_message::Message::Register(register("w1", "i1", vec![]));
    let error = core
        .handle_in_round(&WorkerId::new("w1"), again, ts(NOW))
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
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
    assert!(!core.is_live(&WorkerId::new("w1")));
    core.register(&register("w1", "i2", vec![]), ts(NOW))
        .await
        .unwrap();
    core.disconnected(&WorkerId::new("ghost"), ts(NOW))
        .await
        .unwrap();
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
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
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
    core.handle_in_round(&WorkerId::new("w1"), finished, later(6))
        .await
        .unwrap();
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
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
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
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
    core.handle_in_round(&WorkerId::new("w1"), finished, later(6))
        .await
        .unwrap();
    let attempt = core
        .db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(attempt.status, Some(schedr_model::AttemptStatus::Success));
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
    let open = core
        .db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(open.status, None);
    assert!(core.is_live(&WorkerId::new("w1")));
    STEADY_S.store(70, std::sync::atomic::Ordering::SeqCst);
    core.tick(later(121)).await.unwrap();
    assert!(!core.is_live(&WorkerId::new("w1")));
    let ended = core
        .db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert!(ended.status.is_some(), "{ended:?}");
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
        core.handle_in_round(&WorkerId::new("w2"), heartbeat, later(at))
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
async fn a_new_incarnation_ends_the_started_attempts_it_doesnt_report() {
    // Once the old incarnation's lease (60 s) from its last word is over (decision 443, its note
    // 133; B230): its process may run them until then.
    let mut core = with_dag().await;
    let attempt = started_attempt(&mut core).await;
    core.disconnected(&WorkerId::new("w1"), later(1))
        .await
        .unwrap();
    core.register(&register("w1", "i2", vec![]), later(5))
        .await
        .unwrap();
    assert!(core.is_live(&WorkerId::new("w1")));
    core.tick(later(59)).await.unwrap();
    let open = core
        .db
        .attempt(&AttemptId::new(&attempt))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(open.status, None, "held within the old lease");
    core.tick(later(60)).await.unwrap();
    let ended = core
        .db
        .attempt(&AttemptId::new(&attempt))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ended.status, Some(schedr_model::AttemptStatus::Lost));
}

#[tokio::test]
async fn an_old_incarnation_reporting_a_held_attempt_keeps_it() {
    // Grok's review of decision 443: the old process registering again with the attempt in
    // its journal is told to continue; the hold mustn't end it a lease later.
    let mut core = with_dag().await;
    let attempt = started_attempt(&mut core).await;
    core.disconnected(&WorkerId::new("w1"), later(1))
        .await
        .unwrap();
    core.register(&register("w1", "i2", vec![]), later(5))
        .await
        .unwrap();
    core.disconnected(&WorkerId::new("w1"), later(8))
        .await
        .unwrap();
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
        core.handle_in_round(&WorkerId::new("w1"), heartbeat(), later(at))
            .await
            .unwrap();
        core.tick(later(at)).await.unwrap();
        let open = core
            .db
            .attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(open.status, None, "ended at {at} s");
    }
}

#[tokio::test]
async fn another_workers_journal_leaves_a_held_attempt_held() {
    // Grok's review of decision 443: a journal naming another worker's attempt (told to kill
    // it) cleared that worker's hold, and the attempt was never ended.
    let mut core = with_dag().await;
    let attempt = started_attempt(&mut core).await;
    core.disconnected(&WorkerId::new("w1"), later(1))
        .await
        .unwrap();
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
        core.handle_in_round(&WorkerId::new("w1"), heartbeat(), later(at))
            .await
            .unwrap();
        core.handle_in_round(&WorkerId::new("w2"), heartbeat(), later(at))
            .await
            .unwrap();
    }
    core.tick(later(65)).await.unwrap();
    assert_eq!(
        core.db
            .attempt(&AttemptId::new(&attempt))
            .await
            .unwrap()
            .unwrap()
            .status,
        Some(schedr_model::AttemptStatus::Lost),
        "w2's journal cleared w1's hold"
    );
}

#[tokio::test]
async fn a_reconnect_of_the_same_incarnation_keeps_its_attempts() {
    let mut core = with_dag().await;
    let attempt = started_attempt(&mut core).await;
    core.disconnected(&WorkerId::new("w1"), later(1))
        .await
        .unwrap();
    core.register(&register("w1", "i1", vec![]), later(5))
        .await
        .unwrap();
    let open = core
        .db
        .attempt(&AttemptId::new(&attempt))
        .await
        .unwrap()
        .unwrap();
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
    core.disconnected(&WorkerId::new("w1"), later(1))
        .await
        .unwrap();
    let stale = pb::Register {
        connection: 0,
        ..register("w1", "i1", vec![])
    };
    let error = core.register(&stale, later(2)).await.unwrap_err();
    assert!(error.to_string().contains("no newer than"), "{error}");
    core.tick(later(3)).await.unwrap();
    let open = core
        .db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(open.status, None, "taken back by a stale journal");
    core.register(&register("w1", "i1", vec![]), later(4))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_new_incarnation_leaves_unstarted_attempts_to_expire() {
    let mut core = with_dag().await;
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
    let open = core
        .db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(open.status, None);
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
        !core.is_live(&WorkerId::new("w1")),
        "the next registration must not be refused"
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
    core.disconnected(&WorkerId::new("w1"), later(1))
        .await
        .unwrap();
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
    core.handle_in_round(&WorkerId::new("w1"), draining, ts(NOW))
        .await
        .unwrap();
    core.disconnected(&WorkerId::new("w1"), later(1))
        .await
        .unwrap();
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
    core.db
        .set_worker_drained(&WorkerId::new("w1"), true)
        .await
        .unwrap();
    core.disconnected(&WorkerId::new("w1"), later(1))
        .await
        .unwrap();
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
async fn a_revert_in_a_registration_that_failed_is_recorded_when_it_registers_again() {
    // Codex's review of B91: registration dropped the worker's earlier reports before its
    // writes; failing, it left them dropped, so the retry didn't see the revert as a switch.
    let mut core = with_dag().await;
    let out = core
        .handle_in_round(
            &WorkerId::new("w1"),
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
    core.disconnected(&WorkerId::new("w1"), later(3))
        .await
        .unwrap();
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
    core.disconnected(&WorkerId::new("w1"), later(5))
        .await
        .unwrap();
    core.register(&register("w1", "i1", vec![]), later(6))
        .await
        .unwrap();
    let switches = core.db.root_hash_switches("etl").await.unwrap();
    assert!(switches["h1"] > switches["h2"], "{switches:?}");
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
    let out = core
        .handle_in_round(&WorkerId::new("w1"), changed, ts(NOW))
        .await
        .unwrap();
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

/// agy's review of M5.3i: a worker this master didn't know, its first registration failing,
/// stays unknown (rule C): nothing would ever forget what was kept for it.
#[tokio::test]
async fn an_unknown_worker_failing_its_first_registration_stays_unknown() {
    let mut core = with_dag_of(&dag_file()).await;
    refuse(&core, "workers", "w9").await;
    assert!(!core.knows(&WorkerId::new("w9")));
    assert!(
        core.register(&register("w9", "i1", vec![]), later(1))
            .await
            .is_err()
    );
    assert!(
        !core.knows(&WorkerId::new("w9")),
        "a failed first registration leaves it unknown"
    );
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
    core.handle_in_round(&WorkerId::new("w1"), beat(Vec::new()), later(10))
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
    core.handle_in_round(&WorkerId::new("w1"), beat(vec![old]), later(20))
        .await
        .unwrap();
    core.disconnected(&WorkerId::new("w1"), later(21))
        .await
        .unwrap();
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
