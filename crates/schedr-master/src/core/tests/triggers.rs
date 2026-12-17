//! Tests of triggers: placement, calls, events and runs they start, stops and holds.

use pretty_assertions::assert_eq;
use schedr_model::{AttemptId, DagId, TaskId, TriggerInstanceId, WorkerId};

use super::*;

/// Decision 520 (agy's review of M5.2i14): a worker reporting another worker's attempt as its
/// running trigger, then its stop, frees nothing of the other worker's.
#[tokio::test]
async fn another_workers_attempt_reported_as_a_trigger_stays_its_own() {
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    let attempt = assign.attempt_id.clone();
    let holds = |core: &MasterCore| {
        core.dispatcher()
            .workers()
            .get("w1")
            .is_some_and(|w| w.attempts.contains(attempt.as_str()))
    };
    assert!(holds(&core));
    let mut w2 = register("w2", "i2", vec![]);
    w2.running_triggers = vec![attempt.clone()];
    core.register(&w2, ts(NOW)).await.unwrap();
    let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        instance_id: attempt.clone(),
        ..pb::TriggerStopped::default()
    });
    core.handle_in_round(&WorkerId::new("w2"), stopped, ts(NOW))
        .await
        .unwrap();
    assert!(holds(&core), "w2 freed w1's slot");
    assert!(
        !core
            .dispatcher()
            .workers()
            .get("w2")
            .is_some_and(|w| w.wait_steps.contains(attempt.as_str())
                || w.triggers.contains(attempt.as_str())),
        "w2 keeps a slot for it"
    );
}

#[tokio::test]
async fn a_poke_that_missed_its_workers_drain_is_moved_when_it_comes_back() {
    let mut file = dag_file();
    let mut dag = serde_json::to_value(&file.dags[0]).unwrap();
    dag["tasks"] = json!([{
        "id": "wait", "kind": "sensor", "mode": "poke", "every_ms": 1000, "arguments": {},
        "settings": {
            "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
            "queue": "default", "max_output_size": 1_048_576
        },
        "output_type": {"type": "any"}
    }]);
    dag["edges"] = json!([]);
    file.dags[0] = serde_json::from_value(dag).unwrap();
    let mut core = with_dag_of(&file).await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let attempt = assign.attempt_id.clone();
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
    // Drained while it was away: no message could reach it.
    core.db
        .set_worker_drained(&WorkerId::new("w1"), true)
        .await
        .unwrap();
    let journal = vec![pb::JournalEntry {
        handles: 0,
        attempt_id: attempt.clone(),
        state: pb::JournalState::Running.into(),
    }];
    let (registered, sent) = core
        .register(&register("w1", "i1", journal), later(5))
        .await
        .unwrap();
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Continue)
    );
    let moved = sent
        .iter()
        .find_map(|outgoing| match message(outgoing) {
            master_message::Message::CancelAttempt(cancel) => Some(cancel.clone()),
            _ => None,
        })
        .expect("the poke told to move");
    assert_eq!(
        (moved.attempt_id.as_str(), moved.interrupted),
        (attempt.as_str(), true)
    );
}

#[tokio::test]
async fn a_new_key_queues_a_run_and_a_repeat_only_moves_the_bookmark() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    assert_eq!(assign.after, None);
    assert_eq!(assign.failures, 0);
    assert_eq!(assign.dag_id, "sync");
    for (seq, key) in [(1, "a"), (2, "b"), (3, "a")] {
        let answer = core
            .handle_in_round(&WorkerId::new("w1"), found(&assign, seq, key), later(2))
            .await
            .unwrap();
        assert_eq!(ack_of(&answer), Some(seq), "acknowledged once stored");
    }
    let runs = core
        .db
        .queued_runs(&DagId::new("sync").unwrap())
        .await
        .unwrap();
    assert_eq!(runs.len(), 2, "{runs:?}");
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.bookmark.as_deref(), Some("a"));
}

#[tokio::test]
async fn a_turns_trigger_messages_together_store_what_each_would_alone() {
    // M5.2h: the same events as above in one transaction: each acknowledged, a run for each
    // new key, the bookmark at the last.
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let messages = [(1, "a"), (2, "b"), (3, "a")]
        .into_iter()
        .map(|(seq, key)| found(&assign, seq, key));
    let messages = reports(messages);
    let answer = core
        .handle_triggers(&WorkerId::new("w1"), messages, later(2))
        .await
        .unwrap();
    let acks: Vec<u64> = answer
        .iter()
        .filter_map(|o| match message(o) {
            master_message::Message::TriggerEventAck(ack) => Some(ack.seq),
            _ => None,
        })
        .collect();
    assert_eq!(acks, [1, 2, 3]);
    let runs = core
        .db
        .queued_runs(&DagId::new("sync").unwrap())
        .await
        .unwrap();
    assert_eq!(runs.len(), 2, "{runs:?}");
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.bookmark.as_deref(), Some("a"));
}

#[tokio::test]
async fn trigger_messages_together_that_fail_store_nothing_and_come_back() {
    // M5.2h: the second event's run refused: nothing of the first stays, both are handed back
    // for one by one, and each then stores as it would alone.
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let schedr_db::Pool::Sqlite(pool) = core.db.pool().clone() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query(
        "CREATE TRIGGER refuse_second_run BEFORE INSERT ON runs \
         WHEN (SELECT COUNT(*) FROM runs WHERE dag_id = 'sync') >= 1 \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .execute(&pool)
    .await
    .unwrap();
    let slots = core.dispatcher.worker("w1").unwrap().triggers.clone();
    assert_eq!(slots.len(), 1);
    let messages = reports([found(&assign, 1, "a"), found(&assign, 2, "b")]);
    let Err(super::TriggersFailed::Again(back)) = core
        .handle_triggers(&WorkerId::new("w1"), messages.clone(), later(2))
        .await
    else {
        panic!("a group rolled back is handed back");
    };
    assert_eq!(back, messages);
    let dag = DagId::new("sync").unwrap();
    assert_eq!(core.db.queued_runs(&dag).await.unwrap(), []);
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.bookmark, None);
    assert_eq!(core.dispatcher.worker("w1").unwrap().triggers, slots);
    sqlx::query("DROP TRIGGER refuse_second_run")
        .execute(&pool)
        .await
        .unwrap();
    for message in back {
        core.handle_trigger(&WorkerId::new("w1"), message, later(2))
            .await
            .unwrap();
    }
    assert_eq!(core.db.queued_runs(&dag).await.unwrap().len(), 2);
}

#[tokio::test]
async fn what_an_old_instance_found_is_acknowledged_and_not_stored() {
    let (mut core, mut assign) = Box::pin(with_trigger()).await;
    assign.instance_id = "someone-else".to_owned();
    let answer = core
        .handle_in_round(&WorkerId::new("w1"), found(&assign, 1, "a"), later(2))
        .await
        .unwrap();
    assert_eq!(ack_of(&answer), Some(1));
    let runs = core
        .db
        .queued_runs(&DagId::new("sync").unwrap())
        .await
        .unwrap();
    assert_eq!(runs.len(), 0);
}

#[tokio::test]
async fn pausing_stops_a_trigger_and_it_comes_back_from_its_bookmark() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.handle_in_round(&WorkerId::new("w1"), found(&assign, 1, "a"), later(2))
        .await
        .unwrap();
    let dag = DagId::new("sync").unwrap();
    core.db.set_paused(&dag, true).await.unwrap();
    let stopped = core.tick(later(3)).await.unwrap();
    assert!(
        stopped.iter().any(|o| matches!(
            message(o),
            master_message::Message::CancelTrigger(cancel)
                if cancel.instance_id == assign.instance_id
        )),
        "{stopped:?}"
    );
    let ended = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        ..pb::TriggerStopped::default()
    });
    core.handle_in_round(&WorkerId::new("w1"), ended, later(3))
        .await
        .unwrap();
    assert_eq!(core.dispatcher.worker("w1").unwrap().watched(), 0);
    core.db.set_paused(&dag, false).await.unwrap();
    let again = assign_of(&core.tick(later(4)).await.unwrap()).unwrap();
    assert_ne!(again.instance_id, assign.instance_id);
    assert_eq!(again.after.as_deref(), Some("a"));
}

#[tokio::test]
async fn a_failed_trigger_starts_again_only_after_its_wait() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        error_kind: "trigger_failed".to_owned(),
        message: "ValueError: no".to_owned(),
        ..pb::TriggerStopped::default()
    });
    core.handle_in_round(&WorkerId::new("w1"), stopped, later(2))
        .await
        .unwrap();
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.failures, 1);
    assert_eq!(
        stored.last_error.as_deref(),
        Some("trigger_failed: ValueError: no")
    );
    assert_eq!(core.dispatcher.worker("w1").unwrap().watched(), 0);
    assert_eq!(assign_of(&core.tick(later(3)).await.unwrap()), None);
    assert!(assign_of(&core.tick(later(8)).await.unwrap()).is_some());
}

#[tokio::test]
async fn a_lost_worker_gives_up_its_trigger_and_one_it_reports_late_is_stopped() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.register(&register("w2", "i2", vec![]), later(2))
        .await
        .unwrap();
    // `w1` comes back with nothing: what it had has ended.
    core.disconnected(&WorkerId::new("w1"), later(3))
        .await
        .unwrap();
    core.register(&register("w1", "i1", vec![]), later(3))
        .await
        .unwrap();
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.instance_id, None);
    // A trigger the master doesn't count as running there.
    let beat = worker_message::Message::Heartbeat(pb::Heartbeat {
        running_triggers: vec![assign.instance_id.clone()],
        ..pb::Heartbeat::default()
    });
    let told = core
        .handle_in_round(&WorkerId::new("w1"), beat, later(4))
        .await
        .unwrap();
    assert!(
        told.iter().any(|o| matches!(
            message(o),
            master_message::Message::CancelTrigger(cancel)
                if cancel.instance_id == assign.instance_id
        )),
        "{told:?}"
    );
}

#[tokio::test]
async fn a_worker_coming_back_with_its_trigger_keeps_it() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.disconnected(&WorkerId::new("w1"), later(2))
        .await
        .unwrap();
    let mut back = register("w1", "i1", vec![]);
    back.running_triggers = vec![assign.instance_id.clone()];
    core.register(&back, later(3)).await.unwrap();
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored
            .instance_id
            .as_ref()
            .map(schedr_model::TriggerInstanceId::as_str),
        Some(assign.instance_id.as_str())
    );
    assert_eq!(assign_of(&core.tick(later(4)).await.unwrap()), None);
    assert_eq!(core.dispatcher.worker("w1").unwrap().watched(), 1);
}

#[tokio::test]
async fn a_manual_run_of_an_event_dag_is_refused_without_an_event() {
    let (core, _) = Box::pin(with_trigger()).await;
    let refused = core
        .scheduler
        .trigger(&DagId::new("sync").unwrap(), None, "anna", later(2))
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("needs an event"), "{refused}");
}

#[tokio::test]
async fn a_trigger_given_nowhere_keeps_no_slot() {
    let mut core = with_dag_of(&event_file()).await;
    core.db
        .set_paused(&DagId::new("sync").unwrap(), false)
        .await
        .unwrap();
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query(
        "CREATE TRIGGER refuse_triggers BEFORE INSERT ON trigger_progress \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .execute(pool)
    .await
    .unwrap();
    assert!(core.tick(later(1)).await.is_err());
    assert_eq!(core.dispatcher.worker("w1").unwrap().watched(), 0);
}

/// The user, 2026-11-24, on Grok's review of M5.2k: a lost worker's trigger runs on there until
/// the worker's deadline, then has a trigger's grace (`[triggers] cancel_grace`, its own, short)
/// to stop; placed elsewhere only after it, not beside one ignoring SIGTERM. Its run is let go by
/// the release rule then, and placed again in the same pass (decision note 52).
#[tokio::test]
async fn a_lost_workers_trigger_goes_elsewhere_only_after_the_cancel_grace() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.register(&register("w2", "i2", vec![]), later(1))
        .await
        .unwrap();
    let secs = |d: std::time::Duration| i64::try_from(d.as_secs()).unwrap();
    let (lease, grace) = (
        secs(core.settings.dispatch.lease_timeout),
        secs(core.settings.dispatch.trigger_cancel_grace),
    );
    assert!(
        grace < secs(core.settings.dispatch.cancel_grace),
        "a trigger's own, shorter"
    );
    assert_eq!(assign.cancel_grace_ms, 5_000, "given with its trigger");
    let beat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    // w1, which runs it, goes silent (last heard by `later(1)`); w2 beats on.
    let mut at = 1;
    while at < 1 + lease + grace + 20 {
        at += 5;
        core.handle_in_round(&WorkerId::new("w2"), beat(), later(at))
            .await
            .unwrap();
        let given = assign_of(&core.tick(later(at)).await.unwrap());
        if let Some(given) = given {
            assert!(
                at >= lease + grace,
                "given again at {at} s, before its deadline"
            );
            assert!(
                at <= 1 + lease + grace + 5,
                "given again soon after its grace, at {at} s"
            );
            assert_ne!(given.instance_id, assign.instance_id);
            return;
        }
        assert_eq!(
            core.db
                .trigger(&DagId::new("sync").unwrap())
                .await
                .unwrap()
                .unwrap()
                .instance_id,
            Some(TriggerInstanceId::new(assign.instance_id.as_str())),
            "the old run stands until it is let go, at {at} s"
        );
    }
    panic!("never given again");
}

#[tokio::test]
async fn what_a_trigger_of_an_older_version_found_starts_nothing() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query("UPDATE trigger_progress SET dag_version_id = 'older'")
        .execute(pool)
        .await
        .unwrap();
    let answer = core
        .handle_in_round(&WorkerId::new("w1"), found(&assign, 1, "a"), later(2))
        .await
        .unwrap();
    assert_eq!(ack_of(&answer), Some(1));
    let dag = DagId::new("sync").unwrap();
    assert_eq!(core.db.queued_runs(&dag).await.unwrap().len(), 0);
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.bookmark, None);
}

#[tokio::test]
async fn new_code_or_a_withdrawn_root_stops_a_trigger_also_under_a_new_master() {
    let (core, assign) = Box::pin(with_trigger()).await;
    let db = core.db.clone();
    // A new master, over the same data; the worker returns with its trigger, at other code.
    let mut restarted = MasterCore::new(db, Settings::default());
    restarted.restore(later(1)).await.unwrap();
    let mut back = register("w1", "i1", vec![]);
    back.roots = vec![root("h2")];
    back.running_triggers = vec![assign.instance_id.clone()];
    restarted.register(&back, later(2)).await.unwrap();
    let told = restarted.tick(later(3)).await.unwrap();
    assert!(
        told.iter().any(|o| matches!(
            message(o),
            master_message::Message::CancelTrigger(cancel)
                if cancel.instance_id == assign.instance_id
        )),
        "{told:?}"
    );
    core.db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .filter(|r| r.instance_id.is_none())
        .expect("ended");
}

#[tokio::test]
async fn only_the_worker_that_has_a_trigger_speaks_for_it() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.register(&register("w2", "i2", vec![]), later(2))
        .await
        .unwrap();
    let answer = core
        .handle_in_round(&WorkerId::new("w2"), found(&assign, 1, "planted"), later(3))
        .await
        .unwrap();
    assert_eq!(ack_of(&answer), Some(1));
    let dag = DagId::new("sync").unwrap();
    assert_eq!(core.db.queued_runs(&dag).await.unwrap().len(), 0);
    let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        error_kind: "trigger_failed".to_owned(),
        message: "planted".to_owned(),
        ..pb::TriggerStopped::default()
    });
    core.handle_in_round(&WorkerId::new("w2"), stopped, later(3))
        .await
        .unwrap();
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored
            .instance_id
            .as_ref()
            .map(schedr_model::TriggerInstanceId::as_str),
        Some(assign.instance_id.as_str())
    );
    assert_eq!(stored.last_error, None);
    // Nor does one free a slot that is someone else's.
    let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: "not-a-trigger".to_owned(),
        instance_id: assign.instance_id.clone(),
        error_kind: String::new(),
        message: String::new(),
        ..pb::TriggerStopped::default()
    });
    core.handle_in_round(&WorkerId::new("w2"), stopped, later(3))
        .await
        .unwrap();
    assert_eq!(core.dispatcher.worker("w1").unwrap().watched(), 1);
}

#[tokio::test]
async fn what_cant_be_an_event_fails_the_trigger_and_stores_nothing() {
    let dag = DagId::new("sync").unwrap();
    for bad in [
        pb::TriggerEvent {
            key: "k".repeat(schedr_model::trigger::MAX_EVENT_KEY + 1),
            data_json: b"1".to_vec(),
            ..pb::TriggerEvent::default()
        },
        pb::TriggerEvent {
            key: "a\0b".to_owned(),
            data_json: b"1".to_vec(),
            ..pb::TriggerEvent::default()
        },
        pb::TriggerEvent {
            key: "a\nb".to_owned(),
            data_json: b"1".to_vec(),
            ..pb::TriggerEvent::default()
        },
        pb::TriggerEvent {
            key: String::new(),
            data_json: b"1".to_vec(),
            ..pb::TriggerEvent::default()
        },
        pb::TriggerEvent {
            key: "k".to_owned(),
            data_json: vec![b'1'; 2_000_000],
            ..pb::TriggerEvent::default()
        },
        pb::TriggerEvent {
            key: "k".to_owned(),
            data_json: b"{not json".to_vec(),
            ..pb::TriggerEvent::default()
        },
    ] {
        let (mut core, assign) = Box::pin(with_trigger()).await;
        let event = pb::TriggerEvent {
            dag_id: assign.dag_id.clone(),
            instance_id: assign.instance_id.clone(),
            seq: 1,
            ..bad
        };
        let answer = core
            .handle_in_round(
                &WorkerId::new("w1"),
                worker_message::Message::TriggerEvent(event),
                later(2),
            )
            .await
            .unwrap();
        assert_eq!(ack_of(&answer), None);
        assert!(matches!(
            message(&answer[0]),
            master_message::Message::CancelTrigger(_)
        ));
        assert_eq!(core.db.queued_runs(&dag).await.unwrap().len(), 0);
        let stored = core
            .db
            .trigger(&DagId::new("sync").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.instance_id, None);
        assert!(
            stored.last_error.unwrap().starts_with("event_refused"),
            "said why"
        );
        assert_eq!(stored.bookmark, None);
    }
}

#[tokio::test]
async fn a_generator_that_returned_stays_stopped_until_new_code() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.handle_in_round(
        &WorkerId::new("w1"),
        stopped_with(&assign, "trigger_returned", false),
        later(2),
    )
    .await
    .unwrap();
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.stopped_why.as_deref(), Some("returned"));
    assert_eq!(assign_of(&core.tick(later(30)).await.unwrap()), None);
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query("UPDATE trigger_progress SET stopped_on = 'older h0'")
        .execute(pool)
        .await
        .unwrap();
    let again = assign_of(&core.tick(later(31)).await.unwrap());
    assert!(again.is_some(), "a new version starts it");
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.stopped_why, None);
}

#[tokio::test]
async fn too_many_queued_runs_stop_a_trigger_until_they_have_started() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let settings = Settings {
        max_queued_events: 2,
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
    for (seq, key) in [(1, "a"), (2, "b")] {
        core.handle_in_round(&WorkerId::new("w1"), found(&assign, seq, key), later(2))
            .await
            .unwrap();
    }
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    let pool = pool.clone();
    // Held as they are, however the scheduler goes on.
    sqlx::query("UPDATE runs SET state = 'queued'")
        .execute(&pool)
        .await
        .unwrap();
    let mut told = Vec::new();
    core.triggers()
        .trigger_pass(later(3), &mut told)
        .await
        .unwrap();
    assert!(matches!(
        message(&told[0]),
        master_message::Message::CancelTrigger(_)
    ));
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.stopped_why.as_deref(), Some("back_pressure"));
    assert_eq!(stored.instance_id, None);
    sqlx::query("UPDATE runs SET state = 'running' WHERE rowid = (SELECT MIN(rowid) FROM runs)")
        .execute(&pool)
        .await
        .unwrap();
    let mut told = Vec::new();
    core.triggers()
        .trigger_pass(later(4), &mut told)
        .await
        .unwrap();
    assert_eq!(assign_of(&told), None, "not until the queue has drained");
    sqlx::query("UPDATE runs SET state = 'running'")
        .execute(&pool)
        .await
        .unwrap();
    let mut told = Vec::new();
    core.triggers()
        .trigger_pass(later(5), &mut told)
        .await
        .unwrap();
    assert_eq!(assign_of(&told).unwrap().after.as_deref(), Some("b"));
}

#[tokio::test]
async fn a_trigger_that_keeps_blocking_is_switched_off_until_new_code() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let mut given = assign;
    for at in [2, 100, 200] {
        core.handle_in_round(
            &WorkerId::new("w1"),
            stopped_with(&given, "blocked_event_loop", true),
            later(at),
        )
        .await
        .unwrap();
        let next = assign_of(&core.tick(later(at + 50)).await.unwrap());
        if at == 200 {
            assert_eq!(next, None, "three in a row: off");
        } else {
            given = next.unwrap();
        }
    }
    let strikes = core
        .db
        .wait_step_strikes(&DagId::new("sync").unwrap(), &TaskId::new("found").unwrap())
        .await
        .unwrap();
    assert!(strikes.unwrap().off_at.is_some());
    core.db
        .clear_wait_step(&DagId::new("sync").unwrap(), &TaskId::new("found").unwrap())
        .await
        .unwrap();
    assert!(assign_of(&core.tick(later(1000)).await.unwrap()).is_some());
}

#[tokio::test]
async fn a_poke_report_is_kept_and_a_call_that_went_well_clears_it() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.db
        .strike_wait_step(
            (&DagId::new("sync").unwrap(), &TaskId::new("found").unwrap()),
            3,
            "h1",
            later(1),
        )
        .await
        .unwrap();
    let poked = |error: &str, failures| {
        worker_message::Message::TriggerPoked(pb::TriggerPoked {
            dag_id: assign.dag_id.clone(),
            instance_id: assign.instance_id.clone(),
            at: None,
            error: error.to_owned(),
            failures,
        })
    };
    core.handle_in_round(&WorkerId::new("w1"), poked("ValueError: no", 2), later(2))
        .await
        .unwrap();
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.failures, 2);
    assert_eq!(stored.last_error.as_deref(), Some("ValueError: no"));
    assert_eq!(stored.last_poked_at, Some(later(2)));
    assert_eq!(
        stored
            .instance_id
            .as_ref()
            .map(schedr_model::TriggerInstanceId::as_str),
        Some(assign.instance_id.as_str()),
        "it goes on"
    );
    core.handle_in_round(&WorkerId::new("w1"), poked("", 0), later(3))
        .await
        .unwrap();
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.failures, 0);
    assert_eq!(stored.last_error, None);
    assert_eq!(
        core.db
            .wait_step_strikes(&DagId::new("sync").unwrap(), &TaskId::new("found").unwrap())
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn a_heartbeats_poke_reports_are_kept_together_and_a_call_that_went_well_clears_them() {
    // M5.2f: the pokes' reports ride in the heartbeat, stored in one transaction, as a
    // `TriggerPoked` stores each; one of another run of the trigger changes nothing.
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.db
        .strike_wait_step(
            (&DagId::new("sync").unwrap(), &TaskId::new("found").unwrap()),
            3,
            "h1",
            later(1),
        )
        .await
        .unwrap();
    let beat = |pokes: Vec<pb::TriggerPoked>| {
        worker_message::Message::Heartbeat(pb::Heartbeat {
            running_triggers: vec![assign.instance_id.clone()],
            pokes,
            ..pb::Heartbeat::default()
        })
    };
    let poked = |instance: &str, error: &str, failures| pb::TriggerPoked {
        dag_id: assign.dag_id.clone(),
        instance_id: instance.to_owned(),
        at: None,
        error: error.to_owned(),
        failures,
    };
    let told = core
        .handle(
            &WorkerId::new("w1"),
            beat(vec![
                poked(&assign.instance_id, "ValueError: no", 2),
                poked("another", "", 0),
            ]),
            later(2),
        )
        .await
        .unwrap();
    assert!(told.is_empty(), "its trigger runs there: {told:?}");
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.failures, 2);
    assert_eq!(stored.last_error.as_deref(), Some("ValueError: no"));
    assert_eq!(stored.last_poked_at, Some(later(2)));
    assert!(
        core.db
            .wait_step_strikes(&DagId::new("sync").unwrap(), &TaskId::new("found").unwrap())
            .await
            .unwrap()
            .is_some(),
        "a failed call keeps its strikes"
    );
    core.handle(
        &WorkerId::new("w1"),
        beat(vec![poked(&assign.instance_id, "", 0)]),
        later(3),
    )
    .await
    .unwrap();
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((stored.failures, stored.last_error), (0, None));
    assert_eq!(stored.last_poked_at, Some(later(3)));
    assert_eq!(
        core.db
            .wait_step_strikes(&DagId::new("sync").unwrap(), &TaskId::new("found").unwrap())
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn a_trigger_message_wakes_the_trigger_loop_though_it_writes_nothing() {
    // Grok's review of M5.1f2: what a trigger message changes may be in memory only (a call
    // done, a trigger stopping and its slot freed): the trigger loop is told, not left to the
    // next write.
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let wake = core.dispatcher().trigger_wake();
    // The pass that gave the trigger out freed nothing; drop any wake from before.
    let _ = tokio::time::timeout(Duration::from_millis(10), wake.notified()).await;
    core.handle_in_round(
        &WorkerId::new("w1"),
        worker_message::Message::TriggerPoked(pb::TriggerPoked {
            dag_id: assign.dag_id.clone(),
            instance_id: assign.instance_id.clone(),
            at: None,
            error: String::new(),
            failures: 0,
        }),
        later(2),
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(1), wake.notified())
        .await
        .expect("the trigger loop told");
}

#[tokio::test]
async fn a_trigger_outside_its_window_is_looked_at_when_it_opens_and_when_it_closes() {
    // Decision 486: the window's edges are stored as when to look next, so nothing reads in
    // between; a trigger past its window has nothing ahead. (Within one worker lease: a worker
    // silent longer is lost, its trigger forgotten.)
    let mut file = serde_json::to_value(event_file()).unwrap();
    file["dags"][0]["trigger"]["start"] = json!(later(10).to_string());
    file["dags"][0]["trigger"]["end"] = json!(later(40).to_string());
    let file = serde_json::from_value(file).unwrap();
    let mut core = with_dag_of(&file).await;
    let dag = DagId::new("sync").unwrap();
    core.db.set_paused(&dag, false).await.unwrap();
    assert_eq!(
        assign_of(&core.tick(later(1)).await.unwrap()),
        None,
        "not open yet"
    );
    assert_eq!(core.db.next_fires().await.unwrap()[&dag], Some(later(10)));
    assert!(
        assign_of(&core.tick(later(10)).await.unwrap()).is_some(),
        "open"
    );
    assert_eq!(core.db.next_fires().await.unwrap()[&dag], Some(later(40)));
    let told = core.tick(later(41)).await.unwrap();
    assert!(
        told.iter()
            .any(|o| matches!(message(o), master_message::Message::CancelTrigger(_))),
        "closed: stopped"
    );
    assert_eq!(
        core.db.next_fires().await.unwrap()[&dag],
        Some(schedr_db::dags::NO_FIRE)
    );
}

#[tokio::test]
async fn a_generator_finding_nothing_for_its_idle_time_starts_again() {
    let mut file = serde_json::to_value(event_file()).unwrap();
    file["dags"][0]["trigger"]["restart_if_idle_ms"] = json!(60_000);
    let file = serde_json::from_value(file).unwrap();
    let mut core = with_dag_of(&file).await;
    core.db
        .set_paused(&DagId::new("sync").unwrap(), false)
        .await
        .unwrap();
    // Decision 486: when to look again is stored, the idle time from its start or last event.
    let look = |core: &MasterCore| {
        let db = core.db.clone();
        async move { db.next_fires().await.unwrap()[&DagId::new("sync").unwrap()] }
    };
    let first = assign_of(&core.tick(later(1)).await.unwrap()).unwrap();
    assert_eq!(look(&core).await, Some(later(61)), "60 s after its start");
    assert_eq!(assign_of(&core.tick(later(30)).await.unwrap()), None);
    core.handle_in_round(&WorkerId::new("w1"), found(&first, 1, "a"), later(40))
        .await
        .unwrap();
    assert_eq!(
        assign_of(&core.tick(later(80)).await.unwrap()),
        None,
        "it found one"
    );
    assert_eq!(look(&core).await, Some(later(100)), "60 s after its event");
    // Its worker beats on, running it (decision note 52: a run nothing vouches for is let go).
    let beat = worker_message::Message::Heartbeat(pb::Heartbeat {
        running_triggers: vec![first.instance_id.clone()],
        ..pb::Heartbeat::default()
    });
    core.handle_in_round(&WorkerId::new("w1"), beat, later(110))
        .await
        .unwrap();
    let told = core.tick(later(120)).await.unwrap();
    assert_eq!(
        look(&core).await,
        Some(later(180)),
        "60 s after its restart"
    );
    assert!(
        told.iter()
            .any(|o| matches!(message(o), master_message::Message::CancelTrigger(_)))
    );
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.last_restart_at, Some(later(120)));
    let again = assign_of(&told).expect("from its bookmark, at once");
    assert_eq!(again.after.as_deref(), Some("a"));
}

#[tokio::test]
async fn a_trigger_told_to_stop_keeps_its_slot_and_its_strike_counts() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let dag = DagId::new("sync").unwrap();
    core.db.set_paused(&dag, true).await.unwrap();
    core.tick(later(2)).await.unwrap();
    assert_eq!(
        core.dispatcher.worker("w1").unwrap().watched(),
        1,
        "its worker counts it until it has ended"
    );
    let mut stopped = stopped_with(&assign, "", true);
    let worker_message::Message::TriggerStopped(one) = &mut stopped else {
        unreachable!()
    };
    one.code_hash = String::new();
    core.handle_in_round(&WorkerId::new("w1"), stopped, later(3))
        .await
        .unwrap();
    assert_eq!(core.dispatcher.worker("w1").unwrap().watched(), 0);
    let strikes = core
        .db
        .wait_step_strikes(&DagId::new("sync").unwrap(), &TaskId::new("found").unwrap())
        .await
        .unwrap();
    assert_eq!(strikes.unwrap().strikes, 1);
}

#[tokio::test]
async fn a_stop_stored_whose_commit_answer_is_lost_is_not_handled_twice() {
    // Codex's review of M5.2h: the trigger messages' transaction stores a struck stop and its
    // answer is lost. Memory stays as it changed (the slot free, the stop no longer awaited) and
    // the stream ends; the worker's resend then counts no second strike and frees no slot again.
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let dag = DagId::new("sync").unwrap();
    core.db.set_paused(&dag, true).await.unwrap();
    core.tick(later(2)).await.unwrap();
    let mut stopped = stopped_with(&assign, "", true);
    let worker_message::Message::TriggerStopped(one) = &mut stopped else {
        unreachable!()
    };
    one.code_hash = String::new();
    core.db.lose_commit_answer();
    let failed = core
        .handle_triggers(&WorkerId::new("w1"), reports([stopped.clone()]), later(3))
        .await;
    assert!(matches!(failed, Err(super::TriggersFailed::Unknown(_))));
    assert_eq!(core.dispatcher.worker("w1").unwrap().watched(), 0);
    let db = core.db.clone();
    let strikes = || {
        let db = db.clone();
        async move {
            db.wait_step_strikes(&DagId::new("sync").unwrap(), &TaskId::new("found").unwrap())
                .await
                .unwrap()
                .unwrap()
                .strikes
        }
    };
    assert_eq!(strikes().await, 1);
    core.handle_in_round(&WorkerId::new("w1"), stopped, later(4))
        .await
        .unwrap();
    assert_eq!(strikes().await, 1, "the resend counts no second strike");
    assert_eq!(core.dispatcher.worker("w1").unwrap().watched(), 0);
}

#[tokio::test]
async fn events_past_the_queue_limit_stop_the_trigger_at_once() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let settings = Settings {
        max_queued_events: 2,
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
    for (seq, key) in [(1, "a"), (2, "b")] {
        let answer = core
            .handle_in_round(&WorkerId::new("w1"), found(&assign, seq, key), later(2))
            .await
            .unwrap();
        assert_eq!(ack_of(&answer), Some(seq));
    }
    let answer = core
        .handle_in_round(&WorkerId::new("w1"), found(&assign, 3, "c"), later(2))
        .await
        .unwrap();
    assert_eq!(ack_of(&answer), None);
    assert!(matches!(
        message(&answer[0]),
        master_message::Message::CancelTrigger(_)
    ));
    assert_eq!(core.db.queued_runs(&dag).await.unwrap().len(), 2);
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.bookmark.as_deref(), Some("b"));
    assert_eq!(stored.stopped_why.as_deref(), Some("back_pressure"));
}

#[tokio::test]
async fn events_together_past_the_queue_limit_stop_the_trigger_where_alone_they_would() {
    // M5.2h: in one transaction the third event sees the two runs the first two queued. M5.2h2:
    // the fourth, sent behind it before the stop was known, is acknowledged and not stored: the
    // restarted trigger finds it again from its bookmark.
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let settings = Settings {
        max_queued_events: 2,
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
    let messages = [(1, "a"), (2, "b"), (3, "c"), (4, "d")]
        .into_iter()
        .map(|(seq, key)| found(&assign, seq, key));
    let messages = reports(messages);
    let answer = core
        .handle_triggers(&WorkerId::new("w1"), messages, later(2))
        .await
        .unwrap();
    let acks: Vec<u64> = answer
        .iter()
        .filter_map(|o| match message(o) {
            master_message::Message::TriggerEventAck(ack) => Some(ack.seq),
            _ => None,
        })
        .collect();
    assert_eq!(acks, [1, 2, 4]);
    assert!(
        answer
            .iter()
            .any(|o| matches!(message(o), master_message::Message::CancelTrigger(_)))
    );
    assert_eq!(core.db.queued_runs(&dag).await.unwrap().len(), 2);
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.bookmark.as_deref(), Some("b"));
    assert_eq!(stored.stopped_why.as_deref(), Some("back_pressure"));
}

#[tokio::test]
async fn an_instances_events_naming_two_dags_are_stored_as_one_by_one() {
    // Codex's review of M5.2h3: grouped by instance only, both were taken for the first's DAG.
    for wrong_first in [false, true] {
        let (mut together, assign) = Box::pin(trigger_with_limit(0)).await;
        let (mut alone, assign_alone) = Box::pin(trigger_with_limit(0)).await;
        let of = |assign: &pb::AssignTrigger| {
            let right = found_at(assign, 1, "a", None);
            let mut wrong = found_at(assign, 2, "b", None);
            wrong.dag_id = "absent".to_owned();
            let mut both = vec![right, wrong];
            if wrong_first {
                both.reverse();
            }
            both.into_iter()
                .map(worker_message::Message::TriggerEvent)
                .collect::<Vec<_>>()
        };
        together
            .handle_triggers(&WorkerId::new("w1"), reports(of(&assign)), later(2))
            .await
            .unwrap();
        for message in of(&assign_alone) {
            alone
                .handle_in_round(&WorkerId::new("w1"), message, later(2))
                .await
                .unwrap();
        }
        assert_eq!(
            trigger_state(&together).await,
            trigger_state(&alone).await,
            "wrong first: {wrong_first}"
        );
    }
}

#[tokio::test]
async fn a_triggers_events_stored_together_leave_what_one_by_one_leaves() {
    // New keys, a repeat (also within the batch), moments out of order (each run's window from
    // the previous new one's), none at all.
    Box::pin(together_as_alone(
        0,
        &[
            ("a", Some(10)),
            ("b", Some(20)),
            ("a", Some(30)),
            ("c", Some(15)),
        ],
    ))
    .await;
    Box::pin(together_as_alone(
        0,
        &[("a", None), ("b", None), ("b", None)],
    ))
    .await;
    // The queue's limit reached partway: those after it acknowledged, not stored.
    Box::pin(together_as_alone(
        2,
        &[
            ("a", Some(1)),
            ("a", Some(2)),
            ("b", Some(3)),
            ("c", Some(4)),
            ("d", Some(5)),
        ],
    ))
    .await;
    Box::pin(together_as_alone(1, &[("a", None), ("b", None)])).await;
    // An event that can't be one (no key) partway, and first.
    Box::pin(together_as_alone(
        0,
        &[("a", Some(1)), ("", Some(2)), ("b", Some(3))],
    ))
    .await;
    Box::pin(together_as_alone(0, &[("", None), ("a", None)])).await;
}

#[tokio::test]
async fn a_dag_started_by_runs_of_another_starts_once_for_each_that_succeeds_while_live() {
    let mut core = with_dag_of(&run_of_file(&json!({"dag": "orders", "lag_ms": 3_600_000}))).await;
    let sync = DagId::new("sync").unwrap();
    // Before it is live: not caught up.
    orders_succeeded(&core, ts("2026-10-20T00:00:00Z"), ts(NOW)).await;
    for dag in ["sync", "orders"] {
        core.db
            .set_paused_at(&DagId::new(dag).unwrap(), false, later(1))
            .await
            .unwrap();
    }
    core.tick(later(1)).await.unwrap();
    core.tick(later(2)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 0);
    let theirs = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(3)).await;
    core.tick(later(4)).await.unwrap();
    core.tick(later(5)).await.unwrap();
    let runs = sync_runs(&core).await;
    assert_eq!(runs.len(), 1, "once, however many passes see it");
    // The run that started it is its parent, linked both ways.
    let started = core.db.dag_runs(&sync, None, 1).await.unwrap().remove(0);
    assert_eq!(
        started
            .parent_run_id
            .as_ref()
            .map(schedr_model::RunId::as_str),
        Some(theirs.as_str())
    );
    assert_eq!(
        runs[0].0,
        ts("2026-10-21T01:00:00Z"),
        "planned for its own plus lag"
    );
    // Paused, what ends meanwhile is never caught up.
    core.db.set_paused_at(&sync, true, later(6)).await.unwrap();
    orders_succeeded(&core, ts("2026-10-22T00:00:00Z"), later(7)).await;
    core.tick(later(8)).await.unwrap();
    core.db.set_paused_at(&sync, false, later(9)).await.unwrap();
    core.tick(later(9)).await.unwrap();
    core.tick(later(10)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 1);
}

#[tokio::test]
async fn a_dag_started_by_named_events_starts_once_per_key_posted_while_live() {
    let mut core = with_dag_of(&event_named_file()).await;
    let sync = DagId::new("sync").unwrap();
    // Before it is live: not caught up.
    post(&core, "o-0", ts(NOW), ts(NOW)).await;
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    core.tick(later(1)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 0);
    post(&core, "o-1", ts("2026-10-21T00:00:00Z"), later(2)).await;
    // The same key again (a new event, decision 354), and another one: one run more.
    post(&core, "o-1", ts("2026-10-21T00:00:00Z"), later(3)).await;
    post(&core, "o-2", ts("2026-10-22T00:00:00Z"), later(3)).await;
    core.tick(later(4)).await.unwrap();
    core.tick(later(5)).await.unwrap();
    let runs = sync_runs(&core).await;
    assert_eq!(
        runs.iter().map(|(at, _)| *at).collect::<Vec<_>>(),
        [ts("2026-10-21T00:00:00Z"), ts("2026-10-22T00:00:00Z")],
        "one per key, planned for when it happened"
    );
    let event = core
        .db
        .stored_events_of(&DagId::new("sync").unwrap(), "o-1", None)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(event.data, json!({"amount": 40}));
    // Paused, what is posted meanwhile is never caught up.
    core.db.set_paused_at(&sync, true, later(6)).await.unwrap();
    post(&core, "o-3", later(7), later(7)).await;
    core.tick(later(8)).await.unwrap();
    core.db.set_paused_at(&sync, false, later(9)).await.unwrap();
    core.tick(later(9)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 2);
    post(&core, "o-4", later(10), later(10)).await;
    core.tick(later(11)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 3);
}

#[tokio::test]
async fn a_pass_stores_its_named_events_runs_together() {
    // B319: one transaction for each event's run held an `EventNamed` DAG to about 35 runs a
    // second, so a burst of messages waited seconds to start; a pass's runs are stored at once.
    let mut core = with_dag_of(&event_named_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    core.tick(later(1)).await.unwrap();
    let before = core.db.writes_ended();
    core.tick(later(2)).await.unwrap();
    let idle = core.db.writes_ended() - before;
    for n in 0..40 {
        post(&core, &format!("o-{n}"), later(3), later(3)).await;
    }
    let before = core.db.writes_ended();
    core.tick(later(4)).await.unwrap();
    let busy = core.db.writes_ended() - before;
    assert_eq!(sync_runs(&core).await.len(), 40, "a run for each key");
    assert!(
        busy <= idle + 5,
        "40 events' runs took {busy} write transactions, an idle tick {idle}"
    );
}

#[tokio::test]
async fn a_pass_stores_its_run_of_runs_together() {
    // B319's rule for `RunOf` too: a pass's runs stored at once, not one transaction each.
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let mut core = MasterCore::new(db, Settings::default());
    let (_, outgoing) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    let file = run_of_file(&json!({"dag": "orders"}));
    core.upload(upload_of(&job.parse_job_id, &file), ts(NOW))
        .await
        .unwrap();
    core.db
        .set_paused_at(&DagId::new("sync").unwrap(), false, later(1))
        .await
        .unwrap();
    core.tick(later(1)).await.unwrap();
    let before = core.db.writes_ended();
    core.tick(later(2)).await.unwrap();
    let idle = core.db.writes_ended() - before;
    for minute in 0..40 {
        let planned_for = ts(&format!("2026-10-21T00:{minute:02}:00Z"));
        orders_succeeded(&core, planned_for, later(3)).await;
    }
    let before = core.db.writes_ended();
    core.tick(later(4)).await.unwrap();
    let busy = core.db.writes_ended() - before;
    assert_eq!(sync_runs(&core).await.len(), 40, "a run for each");
    assert!(
        busy <= idle + 5,
        "40 runs' runs took {busy} write transactions, an idle tick {idle}"
    );
}

#[tokio::test]
async fn a_dag_started_by_runs_of_another_queues_no_more_than_the_limit_in_one_pass() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let settings = Settings {
        max_queued_events: 2,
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
    let file = run_of_file(&json!({"dag": "orders"}));
    core.upload(upload_of(&job.parse_job_id, &file), ts(NOW))
        .await
        .unwrap();
    core.db
        .set_paused_at(&DagId::new("sync").unwrap(), false, later(1))
        .await
        .unwrap();
    for day in 21..24 {
        let planned_for = ts(&format!("2026-10-{day}T00:00:00Z"));
        orders_succeeded(&core, planned_for, later(2)).await;
    }
    core.tick(later(3)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 2, "the limit, not the three");
}

#[tokio::test]
async fn a_run_of_a_dag_started_by_another_can_be_run_again_by_hand_with_its_event() {
    let mut core = with_dag_of(&run_of_file(&json!({"dag": "orders"}))).await;
    core.db
        .set_paused_at(&DagId::new("sync").unwrap(), false, later(1))
        .await
        .unwrap();
    let other = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    core.tick(later(3)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 1);
    let command = schedr_model::commands::Command::TriggerRun {
        event: Some(schedr_model::commands::AskedEvent::Stored {
            key: other,
            name: None,
        }),
        params: None,
        dag_id: DagId::new("sync").unwrap(),
        planned_for: Some(ts("2026-10-20T00:00:00Z")),
    };
    let id = core
        .db
        .insert_command(&command, "anna", later(4))
        .await
        .unwrap();
    core.tick(later(5)).await.unwrap();
    let record = core.db.command(&id).await.unwrap().unwrap();
    assert_eq!(
        (record.status, record.reason),
        (CommandStatus::Applied, None)
    );
    assert_eq!(sync_runs(&core).await.len(), 2);
}

#[tokio::test]
async fn a_dag_started_by_runs_of_another_starts_once_even_when_the_events_are_gone() {
    let mut core = with_dag_of(&run_of_file(&json!({"dag": "orders"}))).await;
    core.db
        .set_paused_at(&DagId::new("sync").unwrap(), false, later(1))
        .await
        .unwrap();
    orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    orders_succeeded(&core, ts("2026-10-20T00:00:00Z"), later(2)).await;
    core.tick(later(3)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 2);
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    let pool = pool.clone();
    sqlx::query("DELETE FROM events")
        .execute(&pool)
        .await
        .unwrap();
    core.tick(later(4)).await.unwrap();
    core.tick(later(5)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 2, "kept events or not");
}

#[tokio::test]
async fn a_trigger_waiting_for_runs_is_called_once_for_each_that_ends_with_it() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    assert!(
        assign_of(&core.tick(later(2)).await.unwrap()).is_none(),
        "nothing ended: not called"
    );
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(3)).await;
    let second = orders_succeeded(&core, ts("2026-10-22T00:00:00Z"), later(4)).await;
    let assign = assign_of(&core.tick(later(5)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&assign), first, "oldest first");
    let task: serde_json::Value = serde_json::from_slice(&assign.task_json).unwrap();
    assert_eq!(task["arguments"]["least"], json!({"literal": 5}));
    assert!(
        assign_of(&core.tick(later(6)).await.unwrap()).is_none(),
        "one call at a time"
    );
    // Its event, keyed by the run, then a clean end: the next call gets the next run.
    let answer = core
        .handle_in_round(&WorkerId::new("w1"), found(&assign, 1, &first), later(6))
        .await
        .unwrap();
    assert_eq!(ack_of(&answer), Some(1));
    core.handle_in_round(&WorkerId::new("w1"), returned(&assign), later(6))
        .await
        .unwrap();
    let next = assign_of(&core.tick(later(7)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&next), second);
    core.handle_in_round(&WorkerId::new("w1"), returned(&next), later(7))
        .await
        .unwrap();
    assert!(assign_of(&core.tick(later(8)).await.unwrap()).is_none());
    assert_eq!(
        sync_runs(&core).await.len(),
        1,
        "the second call started none"
    );
    let record = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.failures, 0);
    // Each call's run ended, passed or not (agy's review of M5.2k: a passed one stayed
    // "running", never pruned).
    let runs = core
        .db
        .trigger_runs(&DagId::new("sync").unwrap(), 10)
        .await
        .unwrap();
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|r| r.ended_at.is_some()), "{runs:?}");
}

fn run_item(run: &str) -> schedr_model::Handed {
    schedr_model::Handed::Run(schedr_model::RunId::new(run))
}

/// A skip applied in a round that failed before its answer was stored finds what it passed in the
/// trigger's last error, whatever its kind.
#[test]
fn what_was_passed_reads_back_from_the_last_error() {
    use crate::core::triggers::{passed, passed_item};
    let why = "skipped by anna (command c1)";
    let event = schedr_model::Handed::Event(schedr_model::EventId::new("e1"));
    for (item, id) in [(run_item("r1"), "r1"), (event, "e1")] {
        assert_eq!(passed_item(&passed(&item, why)), Some((id, why)));
    }
    assert_eq!(passed_item("TimeoutError: nothing: passed"), None);
}

/// Decision 559: a trigger whose `wait_for` changed to another kind passes what it was handed
/// before, saying so, and its cursor doesn't move to it: its next call gets the first item of the
/// new kind, older than the one passed.
#[tokio::test]
async fn a_trigger_changed_to_another_kind_passes_its_old_item_and_starts_from_its_own() {
    let sync = DagId::new("sync").unwrap();
    // Handed later than what its new code waits for, or before it was live (a changed trigger is
    // live anew).
    for (to_events, at) in [(true, 20), (false, 20), (true, 0), (false, 0)] {
        let mut core = if to_events {
            let core = with_dag_of(&event_waiting_trigger_file()).await;
            core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
            core
        } else {
            Box::pin(with_waiting_trigger(None)).await
        };
        core.settings.dispatch.event_lookback = Duration::ZERO;
        let (old, why) = if to_events {
            post(&core, "k1", later(5), later(5)).await;
            (run_item("gone-run"), "its trigger waits for events now")
        } else {
            let event = schedr_model::EventId::new("gone-event");
            (
                schedr_model::Handed::Event(event),
                "its trigger waits for runs now",
            )
        };
        let handed = schedr_db::run_of::HandedItem {
            item: old.clone(),
            at: later(at),
        };
        core.db.hand_trigger_item(&sync, &handed).await.unwrap();
        let first = if to_events {
            None
        } else {
            Some(orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(5)).await)
        };
        let call = assign_of(&core.tick(later(21)).await.unwrap()).unwrap();
        match first {
            Some(run) => assert_eq!(handed_run(&call), run),
            None => assert_eq!(handed_event(&call)["key"], "k1"),
        }
        let record = core.db.trigger(&sync).await.unwrap().unwrap();
        assert_eq!(record.last_error, Some(format!("passed {old}: {why}")));
    }
}

#[tokio::test]
async fn a_trigger_waiting_for_runs_gets_the_same_run_after_failing_until_its_retries_are_used() {
    let mut core = Box::pin(with_waiting_trigger(Some(1))).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let second = orders_succeeded(&core, ts("2026-10-22T00:00:00Z"), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&assign), first);
    core.handle_in_round(
        &WorkerId::new("w1"),
        stopped_with(&assign, "trigger_failed", false),
        later(3),
    )
    .await
    .unwrap();
    assert!(
        assign_of(&core.tick(later(4)).await.unwrap()).is_none(),
        "after its wait"
    );
    let again = assign_of(&core.tick(later(60)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&again), first, "the same run, tried again");
    core.handle_in_round(
        &WorkerId::new("w1"),
        stopped_with(&again, "trigger_failed", false),
        later(60),
    )
    .await
    .unwrap();
    let record = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    let error = record.last_error.unwrap();
    assert!(
        error.contains(&format!("passed run {first}")) && error.contains("failed 2 times"),
        "{error}"
    );
    assert_eq!(record.failures, 0);
    let next = assign_of(&core.tick(later(61)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&next), second, "passed: the next at once");
    // The passed call's run ended with why; the new one runs, the only one open.
    let runs = core
        .db
        .trigger_runs(&DagId::new("sync").unwrap(), 10)
        .await
        .unwrap();
    let open: Vec<&str> = runs
        .iter()
        .filter(|r| r.ended_at.is_none())
        .map(|r| r.instance_id.as_str())
        .collect();
    assert_eq!(open, [next.instance_id.as_str()], "{runs:?}");
    let passed = runs
        .iter()
        .find(|r| r.instance_id == again.instance_id)
        .unwrap();
    assert!(
        passed
            .error
            .as_deref()
            .is_some_and(|e| e.contains("failed 2 times")),
        "{passed:?}"
    );
}

#[tokio::test]
async fn skip_passes_the_run_a_trigger_keeps_failing_on_but_not_while_it_is_called() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let second = orders_succeeded(&core, ts("2026-10-22T00:00:00Z"), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    let skip = schedr_model::commands::Command::SkipTriggerRun {
        dag_id: DagId::new("sync").unwrap(),
    };
    let refused = core
        .db
        .insert_command(&skip, "anna", later(4))
        .await
        .unwrap();
    core.tick(later(4)).await.unwrap();
    let record = core.db.command(&refused).await.unwrap().unwrap();
    assert_eq!(record.status, CommandStatus::Rejected);
    assert!(
        record
            .reason
            .as_deref()
            .unwrap_or_default()
            .contains("being called"),
        "{:?}",
        record.reason
    );
    core.handle_in_round(
        &WorkerId::new("w1"),
        stopped_with(&assign, "trigger_failed", false),
        later(4),
    )
    .await
    .unwrap();
    let mut calls = 0;
    for at in [10, 25, 50] {
        let call = assign_of(&core.tick(later(at)).await.unwrap()).unwrap();
        assert_eq!(handed_run(&call), first, "never passed by itself");
        core.handle_in_round(
            &WorkerId::new("w1"),
            stopped_with(&call, "trigger_failed", false),
            later(at),
        )
        .await
        .unwrap();
        calls += 1;
    }
    assert_eq!(calls, 3);
    let skipped = core
        .db
        .insert_command(&skip, "anna", later(55))
        .await
        .unwrap();
    // Applied first in the round, which then calls it for the next run.
    let next = assign_of(&core.tick(later(55)).await.unwrap()).unwrap();
    let record = core.db.command(&skipped).await.unwrap().unwrap();
    assert_eq!(
        (record.status, record.result),
        (CommandStatus::Applied, Some(json!({"run_id": first})))
    );
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert!(stored.last_error.unwrap().starts_with(&format!(
        "passed run {first}: skipped by anna (command {skipped})"
    )));
    assert_eq!(handed_run(&next), second);
}

#[tokio::test]
async fn a_waiting_trigger_interrupted_or_cancelled_keeps_its_run() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    // Asked to stop by its worker (draining): no error, but not done.
    core.handle_in_round(
        &WorkerId::new("w1"),
        stopped_with(&assign, "", false),
        later(3),
    )
    .await
    .unwrap();
    let again = assign_of(&core.tick(later(4)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&again), first, "not passed");
}

#[tokio::test]
async fn a_waiting_trigger_s_call_ends_with_its_run_passed_or_not_at_all() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let second = orders_succeeded(&core, ts("2026-10-22T00:00:00Z"), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    core.db.fail_write(1);
    assert!(
        core.handle_in_round(&WorkerId::new("w1"), returned(&assign), later(3))
            .await
            .is_err()
    );
    let record = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        record
            .instance_id
            .as_ref()
            .map(schedr_model::TriggerInstanceId::as_str),
        Some(assign.instance_id.as_str()),
        "the call is still held, so its end can come again"
    );
    core.handle_in_round(&WorkerId::new("w1"), returned(&assign), later(4))
        .await
        .unwrap();
    let next = assign_of(&core.tick(later(5)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&next), second);
}

#[tokio::test]
async fn a_new_run_after_a_pause_has_its_own_retries_and_a_return_clears_strikes() {
    let mut core = Box::pin(with_waiting_trigger(Some(1))).await;
    orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    core.handle_in_round(
        &WorkerId::new("w1"),
        stopped_with(&assign, "trigger_failed", true),
        later(3),
    )
    .await
    .unwrap();
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, true, later(4)).await.unwrap();
    core.tick(later(4)).await.unwrap();
    core.db.set_paused_at(&sync, false, later(5)).await.unwrap();
    let fresh = orders_succeeded(&core, ts("2026-10-22T00:00:00Z"), later(6)).await;
    let call = assign_of(&core.tick(later(10)).await.unwrap()).unwrap();
    assert_eq!(
        handed_run(&call),
        fresh,
        "the run from before the pause is dropped"
    );
    assert_eq!(call.failures, 0, "the dropped run's failures aren't its");
    core.handle_in_round(
        &WorkerId::new("w1"),
        stopped_with(&call, "trigger_failed", false),
        later(10),
    )
    .await
    .unwrap();
    let retried = assign_of(&core.tick(later(20)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&retried), fresh, "its one retry");
    core.handle_in_round(&WorkerId::new("w1"), returned(&retried), later(20))
        .await
        .unwrap();
    let strikes = core
        .db
        .wait_step_strikes(
            &DagId::new("sync").unwrap(),
            &TaskId::new("on_orders").unwrap(),
        )
        .await
        .unwrap();
    assert!(
        strikes.as_ref().is_none_or(|s| s.strikes == 0),
        "a call that returned clears its strikes: {strikes:?}"
    );
}

#[tokio::test]
async fn a_skip_applied_before_its_decision_was_stored_is_applied_again() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    core.handle_in_round(
        &WorkerId::new("w1"),
        stopped_with(&assign, "trigger_failed", false),
        later(3),
    )
    .await
    .unwrap();
    let skip = schedr_model::commands::Command::SkipTriggerRun {
        dag_id: DagId::new("sync").unwrap(),
    };
    let id = core
        .db
        .insert_command(&skip, "anna", later(4))
        .await
        .unwrap();
    // The round passed the run and was cut before storing the decision.
    core.db.mark_applying(&id, later(4)).await.unwrap();
    let active = core
        .db
        .active_dags_of(&[&DagId::new("sync").unwrap()])
        .await
        .unwrap();
    let why = format!("skipped by anna (command {id})");
    crate::core::triggers::pass_handed_run(&core.db, &active[0].dag, &why, None)
        .await
        .unwrap()
        .unwrap();
    core.tick(later(5)).await.unwrap();
    let record = core.db.command(&id).await.unwrap().unwrap();
    assert_eq!(
        (record.status, record.result),
        (CommandStatus::Applied, Some(json!({"run_id": first})))
    );
}

#[tokio::test]
async fn a_call_being_stopped_is_not_made_again_until_it_has_ended() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    core.register(&register("w2", "i2", vec![]), later(3))
        .await
        .unwrap();
    let drain = schedr_model::commands::Command::DrainWorker {
        worker_id: WorkerId::new("w1".to_owned()),
    };
    core.db
        .insert_command(&drain, "anna", later(4))
        .await
        .unwrap();
    let told = core.tick(later(4)).await.unwrap();
    assert!(
        told.iter().any(|o| matches!(
            message(o),
            master_message::Message::CancelTrigger(cancel)
                if cancel.instance_id == assign.instance_id
        )),
        "{told:?}"
    );
    assert!(
        assign_of(&told).is_none(),
        "the run isn't called twice: {told:?}"
    );
    assert!(assign_of(&core.tick(later(5)).await.unwrap()).is_none());
    // Its end, cancelled: the run, kept, is called on the other worker.
    core.handle_in_round(
        &WorkerId::new("w1"),
        stopped_with(&assign, "", false),
        later(5),
    )
    .await
    .unwrap();
    let again = core.tick(later(6)).await.unwrap();
    let call = assign_of(&again).unwrap();
    assert_eq!(handed_run(&call), first);
    assert!(again.iter().any(|o| o.worker_id == "w2"));
}

#[tokio::test]
async fn a_worker_being_stopped_cant_pass_another_dags_run() {
    let mut file = serde_json::to_value(waiting_trigger_file(None)).unwrap();
    let mut report = file["dags"][0].clone();
    report["id"] = json!("report");
    file["dags"].as_array_mut().unwrap().push(report);
    let file: ParsedFile = serde_json::from_value(file).unwrap();
    let mut core = with_dag_of(&file).await;
    for dag in ["sync", "orders", "report"] {
        core.db
            .set_paused_at(&DagId::new(dag).unwrap(), false, later(1))
            .await
            .unwrap();
    }
    orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let calls = core.tick(later(3)).await.unwrap();
    let calls: Vec<pb::AssignTrigger> = calls
        .iter()
        .filter_map(|o| match message(o) {
            master_message::Message::AssignTrigger(a) => Some(a.clone()),
            _ => None,
        })
        .collect();
    let of = |dag: &str| calls.iter().find(|a| a.dag_id == dag).unwrap().clone();
    let (sync, report) = (of("sync"), of("report"));
    // `report`'s call fails: between calls, its run handed.
    core.handle_in_round(
        &WorkerId::new("w1"),
        stopped_with(&report, "trigger_failed", false),
        later(3),
    )
    .await
    .unwrap();
    let handed = core
        .db
        .trigger_item_handed(&DagId::new("report").unwrap())
        .await
        .unwrap();
    assert!(handed.is_some());
    core.db
        .set_paused_at(&DagId::new("sync").unwrap(), true, later(4))
        .await
        .unwrap();
    core.tick(later(4)).await.unwrap();
    // Told to stop `sync`'s call, the worker names `report`.
    let lie = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: "report".to_owned(),
        instance_id: sync.instance_id.clone(),
        done: true,
        ..pb::TriggerStopped::default()
    });
    core.handle_in_round(&WorkerId::new("w1"), lie, later(5))
        .await
        .unwrap();
    assert_eq!(
        core.db
            .trigger_item_handed(&DagId::new("report").unwrap())
            .await
            .unwrap(),
        handed,
        "another DAG's run stays"
    );
}

#[tokio::test]
async fn a_run_too_big_to_send_is_a_failed_call_that_run_retries_pass() {
    for (retries, passed) in [(None, false), (Some(0), true)] {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        db.migrate().await.unwrap();
        let settings = Settings {
            // Room for results (64 KiB), less than the assignment below.
            max_message_size: 70 * 1024,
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
        // Outputs that fit the small limit, or the DAGs aren't taken.
        let mut file = serde_json::to_value(waiting_trigger_file(retries)).unwrap();
        for dag in file["dags"].as_array_mut().unwrap() {
            for task in dag["tasks"].as_array_mut().unwrap() {
                task["settings"]["max_output_size"] = json!(10);
            }
            if dag["trigger"]["kind"] == "event" {
                dag["trigger"]["task"]["settings"]["max_output_size"] = json!(10);
                // With the run, the whole assignment is over the limit.
                dag["trigger"]["task"]["arguments"]["least"] =
                    json!({"literal": "x".repeat(80 * 1024)});
            }
        }
        let file: ParsedFile = serde_json::from_value(file).unwrap();
        core.upload(upload_of(&job.parse_job_id, &file), ts(NOW))
            .await
            .unwrap();
        for dag in ["sync", "orders"] {
            core.db
                .set_paused_at(&DagId::new(dag).unwrap(), false, later(1))
                .await
                .unwrap();
        }
        let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
        let told = core.tick(later(3)).await.unwrap();
        assert!(
            assign_of(&told).is_none(),
            "never sent: it would end the stream"
        );
        let record = core
            .db
            .trigger(&DagId::new("sync").unwrap())
            .await
            .unwrap()
            .unwrap();
        let error = record.last_error.unwrap_or_default();
        assert!(error.contains("a worker takes"), "{error}");
        let handed = core
            .db
            .trigger_item_handed(&DagId::new("sync").unwrap())
            .await
            .unwrap();
        if passed {
            assert_eq!(handed, None, "run_retries=0: passed at once");
            assert!(error.starts_with(&format!("passed run {first}")), "{error}");
        } else {
            assert_eq!(
                handed.map(|h| h.item),
                Some(run_item(&first)),
                "kept, for a skip"
            );
            assert_eq!(record.failures, 1);
        }
    }
}

#[tokio::test]
async fn a_call_a_restarted_master_doesnt_know_holds_back_waiting_triggers_until_it_ends() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    // A worker coming back with a call this master never gave (its DAG unknown here).
    let mut back = register("w2", "i2", vec![]);
    back.running_triggers = vec!["from-before".to_owned()];
    let (_, told) = core.register(&back, later(3)).await.unwrap();
    assert!(
        told.iter().any(|o| matches!(
            message(o),
            master_message::Message::CancelTrigger(cancel) if cancel.instance_id == "from-before"
        )),
        "{told:?}"
    );
    assert!(
        assign_of(&core.tick(later(3)).await.unwrap()).is_none(),
        "it may be this trigger's call, with this run"
    );
    let ended = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: "sync".to_owned(),
        instance_id: "from-before".to_owned(),
        ..pb::TriggerStopped::default()
    });
    core.handle_in_round(&WorkerId::new("w2"), ended, later(4))
        .await
        .unwrap();
    let call = assign_of(&core.tick(later(5)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&call), first);
}

/// B279: a worker that never stops a call this master doesn't know (decision 520: it may lie)
/// holds back waiting triggers only for the cancel grace and a lease, alive all along.
#[tokio::test]
async fn an_unknown_call_never_stopped_holds_waiting_triggers_back_for_a_bounded_time() {
    // Either grace the larger (agy's review of M5.2j: whoever gave it may have sent either).
    for trigger_grace in [None, Some(Duration::from_secs(90))] {
        Box::pin(held_for_the_larger_grace(trigger_grace)).await;
    }
}

#[tokio::test]
async fn an_unknown_call_held_from_its_first_report_whatever_reconnects_came_between() {
    // agy's review of M5.2k: a worker lost and back, still reporting the call it never
    // stops, started the hold again each time.
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let mut back = register("w2", "i2", vec![]);
    back.running_triggers = vec!["from-before".to_owned()];
    core.register(&back, later(3)).await.unwrap();
    let secs = |d: std::time::Duration| i64::try_from(d.as_secs()).unwrap();
    let held = secs(
        core.settings
            .dispatch
            .cancel_grace
            .saturating_add(core.settings.dispatch.lease_timeout),
    );
    let lease = secs(core.settings.dispatch.lease_timeout);
    let beat = |triggers: Vec<String>| {
        worker_message::Message::Heartbeat(pb::Heartbeat {
            running_triggers: triggers,
            ..pb::Heartbeat::default()
        })
    };
    // w2 silent past its lease: lost; w1 alive.
    let mut at = 3;
    while at < 3 + lease + 5 {
        at += 10;
        core.handle_in_round(&WorkerId::new("w1"), beat(vec![]), later(at))
            .await
            .unwrap();
        assert!(
            assign_of(&core.tick(later(at)).await.unwrap()).is_none(),
            "held at {at} s"
        );
    }
    let mut again = register("w2", "i3", vec![]);
    again.running_triggers = vec!["from-before".to_owned()];
    core.register(&again, later(at)).await.unwrap();
    assert!(
        assign_of(&core.tick(later(at)).await.unwrap()).is_none(),
        "back with it: held still"
    );
    let past = 3 + held + 1;
    for worker in ["w1", "w2"] {
        core.handle_in_round(
            &WorkerId::new(worker),
            beat(vec!["from-before".to_owned()]),
            later(past),
        )
        .await
        .unwrap();
    }
    let call =
        assign_of(&core.tick(later(past)).await.unwrap()).expect("held from its first report");
    assert_eq!(handed_run(&call), first);
}

#[tokio::test]
async fn an_event_stored_behind_the_newest_one_seen_still_starts_its_run() {
    // Codex's review: a post's time is taken before its commit, so one can land behind.
    let mut core = with_dag_of(&event_named_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    post(&core, "o-2", later(5), later(5)).await;
    core.tick(later(6)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 1);
    post(&core, "o-1", later(3), later(3)).await;
    core.tick(later(7)).await.unwrap();
    core.tick(later(8)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 2, "the late one too, once");
}

#[tokio::test]
async fn a_repeated_key_leaves_the_next_run_s_window_as_it_was() {
    // Codex's review: a repeat moved the next run's `since`, depending on the passes.
    let mut core = with_dag_of(&event_named_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    post(&core, "o-1", later(2), later(2)).await;
    core.tick(later(3)).await.unwrap();
    post(&core, "o-1", later(4), later(4)).await;
    post(&core, "o-2", later(6), later(6)).await;
    core.tick(later(7)).await.unwrap();
    let runs = core.db.dag_runs(&sync, None, 50).await.unwrap();
    let second = runs.iter().find(|r| r.planned_for == later(6)).unwrap();
    assert_eq!(
        second.since,
        later(2),
        "from the first run's moment, not the repeat's"
    );
}

#[tokio::test]
async fn an_event_s_data_shaped_like_a_tag_reaches_its_run_as_posted() {
    let mut core = with_dag_of(&event_named_file()).await;
    core.db
        .set_paused_at(&DagId::new("sync").unwrap(), false, later(1))
        .await
        .unwrap();
    let event = schedr_db::named_events::NewNamedEvent {
        name: "paid",
        key: "o-1",
        data: &json!({"$dict": {"amount": 40}}),
        at: later(2),
    };
    core.db
        .post_named_event(&event, "anna", None, later(2))
        .await
        .unwrap();
    core.tick(later(3)).await.unwrap();
    let stored = core
        .db
        .stored_events_of(&DagId::new("sync").unwrap(), "o-1", None)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(
        stored.data,
        json!({"$dict": {"$dict": {"amount": 40}}}),
        "escaped"
    );
}

#[tokio::test]
async fn an_event_for_a_moment_before_the_last_one_s_has_an_empty_window_not_an_inverted_one() {
    // Grok's review of M4.11e: `since` came after `planned_for`.
    let mut core = with_dag_of(&event_named_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    post(&core, "o-1", later(100), later(2)).await;
    post(&core, "o-2", later(5), later(3)).await;
    core.tick(later(4)).await.unwrap();
    for run in core.db.dag_runs(&sync, None, 50).await.unwrap() {
        assert!(
            run.since <= run.planned_for,
            "{} > {}",
            run.since,
            run.planned_for
        );
    }
}

#[tokio::test]
async fn a_call_s_event_the_master_didn_t_store_hands_its_item_again() {
    // Codex's review of part 2: stopped while its call ran, the event it returned was dropped
    // and its end passed the item for good.
    let mut core = with_dag_of(&event_waiting_trigger_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    post(&core, "o-1", later(2), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    assert_eq!(handed_event(&assign)["key"], json!("o-1"));
    // Its DAG changed while the call ran (as a deploy does): the event is of the old version.
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query("UPDATE trigger_progress SET dag_version_id = 'before'")
        .execute(pool)
        .await
        .unwrap();
    let answer = core
        .handle_in_round(&WorkerId::new("w1"), found(&assign, 1, "o-1"), later(4))
        .await
        .unwrap();
    assert_eq!(ack_of(&answer), Some(1), "acknowledged, not stored");
    core.handle_in_round(&WorkerId::new("w1"), returned_with_event(&assign), later(4))
        .await
        .unwrap();
    assert_eq!(
        core.db.queued_runs(&sync).await.unwrap().len(),
        0,
        "dropped"
    );
    let again = assign_of(&core.tick(later(5)).await.unwrap()).expect("handed again");
    assert_eq!(handed_event(&again)["key"], json!("o-1"));
    core.handle_in_round(&WorkerId::new("w1"), found(&again, 1, "o-1"), later(6))
        .await
        .unwrap();
    core.handle_in_round(&WorkerId::new("w1"), returned_with_event(&again), later(6))
        .await
        .unwrap();
    assert_eq!(core.db.queued_runs(&sync).await.unwrap().len(), 1, "stored");
    assert!(
        assign_of(&core.tick(later(7)).await.unwrap()).is_none(),
        "passed once stored"
    );
}

#[tokio::test]
async fn a_trigger_waiting_for_events_is_called_once_for_each_posted_while_live() {
    let mut core = with_dag_of(&event_waiting_trigger_file()).await;
    post(&core, "o-0", ts(NOW), ts(NOW)).await;
    core.db
        .set_paused_at(&DagId::new("sync").unwrap(), false, later(1))
        .await
        .unwrap();
    assert!(
        assign_of(&core.tick(later(2)).await.unwrap()).is_none(),
        "one posted before it was live: not called"
    );
    post(&core, "o-1", ts("2026-10-21T00:00:00Z"), later(3)).await;
    post(&core, "o-1", ts("2026-10-21T00:00:00Z"), later(4)).await;
    let assign = assign_of(&core.tick(later(5)).await.unwrap()).unwrap();
    let event = handed_event(&assign);
    assert_eq!(
        (&event["key"], &event["data"]["amount"]),
        (&json!("o-1"), &json!(40))
    );
    core.handle_in_round(&WorkerId::new("w1"), returned(&assign), later(5))
        .await
        .unwrap();
    let next = assign_of(&core.tick(later(6)).await.unwrap()).unwrap();
    assert_eq!(
        handed_event(&next)["key"],
        json!("o-1"),
        "each post is an event"
    );
    assert_ne!(next.instance_id, assign.instance_id);
    core.handle_in_round(&WorkerId::new("w1"), returned(&next), later(6))
        .await
        .unwrap();
    assert!(assign_of(&core.tick(later(7)).await.unwrap()).is_none());
}

#[tokio::test]
async fn a_trigger_waiting_for_events_is_called_for_one_stored_behind_the_last_once() {
    // Codex's review of part 1: a post's time is taken before its commit.
    let mut core = with_dag_of(&event_waiting_trigger_file()).await;
    core.db
        .set_paused_at(&DagId::new("sync").unwrap(), false, later(1))
        .await
        .unwrap();
    post(&core, "o-2", later(5), later(5)).await;
    let assign = assign_of(&core.tick(later(6)).await.unwrap()).unwrap();
    assert_eq!(handed_event(&assign)["key"], json!("o-2"));
    core.handle_in_round(&WorkerId::new("w1"), returned(&assign), later(6))
        .await
        .unwrap();
    post(&core, "o-1", later(3), later(3)).await;
    let late = assign_of(&core.tick(later(7)).await.unwrap()).unwrap();
    assert_eq!(handed_event(&late)["key"], json!("o-1"), "the late one too");
    core.handle_in_round(&WorkerId::new("w1"), returned(&late), later(7))
        .await
        .unwrap();
    assert!(
        assign_of(&core.tick(later(8)).await.unwrap()).is_none(),
        "and each once"
    );
}

#[tokio::test]
async fn only_named_events_are_kept_as_passed_and_a_removed_dag_s_are_forgotten() {
    // B186: `RunOf` items were kept and never read; nothing was ever deleted.
    let count = async |core: &MasterCore| -> i64 {
        let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
            unreachable!("the tests' database is SQLite")
        };
        sqlx::query_scalar("SELECT COUNT(*) FROM trigger_progress_passed")
            .fetch_one(pool)
            .await
            .unwrap()
    };
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    core.handle_in_round(&WorkerId::new("w1"), returned(&assign), later(3))
        .await
        .unwrap();
    assert_eq!(count(&core).await, 0, "a run of another DAG isn't kept");

    let mut core = with_dag_of(&event_waiting_trigger_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    post(&core, "o-1", later(2), later(2)).await;
    let assign = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    core.handle_in_round(&WorkerId::new("w1"), returned(&assign), later(3))
        .await
        .unwrap();
    assert_eq!(count(&core).await, 1, "a named event is");
    core.db
        .apply_dag_changes(
            &[schedr_db::dags::DagChange::Remove {
                dag_id: sync.clone(),
            }],
            later(4),
        )
        .await
        .unwrap();
    assert_eq!(count(&core).await, 0, "forgotten with its DAG");
}

#[tokio::test]
async fn an_event_passed_isn_t_handed_again_after_a_late_one_and_the_pruning() {
    // Codex's review of B186: passing a late event moved the cursor back, into a stretch whose
    // passed rows were forgotten, and an event passed long ago came back.
    let mut core = with_dag_of(&event_waiting_trigger_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    let call = async |core: &mut MasterCore, at: i64| -> Option<serde_json::Value> {
        let assign = assign_of(&core.tick(later(at)).await.unwrap())?;
        core.handle_in_round(&WorkerId::new("w1"), returned(&assign), later(at))
            .await
            .unwrap();
        Some(handed_event(&assign)["key"].clone())
    };
    // Ticks a second apart (the worker's lease), the posts' times as they would be.
    post(&core, "old", later(59), later(59)).await;
    assert_eq!(call(&mut core, 2).await, Some(json!("old")));
    post(&core, "latest", later(120), later(120)).await;
    assert_eq!(call(&mut core, 3).await, Some(json!("latest")));
    // Committed late: its time was taken before the one before it was stored.
    post(&core, "late", later(118), later(118)).await;
    assert_eq!(call(&mut core, 4).await, Some(json!("late")));
    assert_eq!(call(&mut core, 5).await, None, "`old` stays passed");
}

#[tokio::test]
async fn a_lookback_raised_after_the_pruning_hands_nothing_passed_again() {
    // Grok's review of B186: a wider window reached what was passed and forgotten.
    let mut core = with_dag_of(&event_waiting_trigger_file()).await;
    core.settings.dispatch.event_lookback = Duration::from_mins(30);
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    let call = async |core: &mut MasterCore, at: i64| -> Option<serde_json::Value> {
        let assign = assign_of(&core.tick(later(at)).await.unwrap())?;
        core.handle_in_round(&WorkerId::new("w1"), returned(&assign), later(at))
            .await
            .unwrap();
        Some(handed_event(&assign)["key"].clone())
    };
    post(&core, "early", later(10), later(10)).await;
    assert_eq!(call(&mut core, 2).await, Some(json!("early")));
    post(&core, "an_hour_on", later(3610), later(3610)).await;
    assert_eq!(call(&mut core, 3).await, Some(json!("an_hour_on")));
    post(&core, "after", later(3620), later(3620)).await;
    assert_eq!(
        call(&mut core, 4).await,
        Some(json!("after")),
        "`early` forgotten here"
    );
    core.settings.dispatch.event_lookback = Duration::from_hours(2);
    assert_eq!(call(&mut core, 5).await, None, "`early` stays passed");
}

/// M4.11h: a task's call reaches the API as the task, from the worker holding its attempt open
/// and on a listed route; anything else is refused (403) and reaches nothing.
#[tokio::test]
async fn a_tasks_api_call_runs_as_the_task_only_from_its_worker_on_a_listed_route() {
    let api = std::sync::Arc::new(RecordedApi::default());
    let mut core = with_dag().await.with_task_api(api.clone());
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    let call = |attempt: &str, method: &str, path: &str| {
        worker_message::Message::ApiCall(pb::ApiCall {
            request_id: 7,
            attempt_id: attempt.to_owned(),
            method: method.to_owned(),
            path: path.to_owned(),
            body_json: br#"{"name": "paid", "key": "o-1"}"#.to_vec(),
            idempotency_key: "k".to_owned(),
            ..pb::ApiCall::default()
        })
    };
    let status = |out: &[Outgoing]| {
        let master_message::Message::ApiAnswer(answer) = message(&out[0]) else {
            panic!("expected ApiAnswer, got {out:?}")
        };
        assert_eq!(answer.request_id, 7);
        answer.status
    };
    let attempt = assign.attempt_id.as_str();
    let posted = core
        .handle_in_round(
            &WorkerId::new("w1"),
            call(attempt, "post", "/api/v1/events"),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(status(&posted), 201);
    let off_list = core
        .handle_in_round(
            &WorkerId::new("w1"),
            call(attempt, "POST", "/api/v1/dags/sync/pause"),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(status(&off_list), 403);
    let another_worker = core
        .handle_in_round(
            &WorkerId::new("w2"),
            call(attempt, "POST", "/api/v1/events"),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(status(&another_worker), 403);
    let unknown = core
        .handle_in_round(
            &WorkerId::new("w1"),
            call("nope", "POST", "/api/v1/events"),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(status(&unknown), 403);
    let run = &core
        .db
        .dag_runs(&DagId::new("sync").unwrap(), None, 1)
        .await
        .unwrap()[0];
    let reached = api.0.lock().unwrap();
    assert_eq!(reached.len(), 1, "{reached:?}");
    assert_eq!(reached[0].caller, format!("task:sync/{}/extract", run.id));
    assert_eq!(
        (
            reached[0].method.as_str(),
            reached[0].idempotency_key.as_deref()
        ),
        ("POST", Some("k"))
    );
}

/// `parcels/addressing/id`, `parcels/replies/box`: a task's Parcel reaches the API with the ID
/// the master computed from the attempt's run, task and map index and the worker's number, and
/// its run; the number taken out of the body; one without a number is refused.
#[tokio::test]
async fn a_tasks_parcel_reaches_the_api_with_its_computed_id_and_run() {
    let api = std::sync::Arc::new(RecordedApi::default());
    let mut core = with_dag().await.with_task_api(api.clone());
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    let call = |body: &str| {
        worker_message::Message::ApiCall(pb::ApiCall {
            request_id: 7,
            attempt_id: assign.attempt_id.clone(),
            method: "POST".to_owned(),
            path: "/api/v1/parcels".to_owned(),
            body_json: body.as_bytes().to_vec(),
            idempotency_key: "k".to_owned(),
            ..pb::ApiCall::default()
        })
    };
    let status = |out: &[Outgoing]| {
        let master_message::Message::ApiAnswer(answer) = message(&out[0]) else {
            panic!("expected ApiAnswer, got {out:?}")
        };
        answer.status
    };
    let sent = core
        .handle_in_round(
            &WorkerId::new("w1"),
            call(r#"{"to": "acme/eu", "depot": "inbox", "data": 1, "sent": 2}"#),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(status(&sent), 201);
    let unnumbered = core
        .handle_in_round(
            &WorkerId::new("w1"),
            call(r#"{"to": "acme/eu", "depot": "inbox", "data": 1}"#),
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(status(&unnumbered), 400);
    let run = &core
        .db
        .dag_runs(&DagId::new("sync").unwrap(), None, 1)
        .await
        .unwrap()[0];
    let reached = api.0.lock().unwrap();
    assert_eq!(reached.len(), 1, "{reached:?}");
    assert_eq!(
        reached[0].parcel,
        Some(task_api::TaskParcel {
            id: schedr_db::parcels::parcel_id(
                &run.id,
                &TaskId::new("extract").unwrap(),
                -1,
                schedr_db::parcels::SentFrom::Code(schedr_db::parcels::Sent::Content(
                    &serde_json::to_string(&json!({"to": "acme/eu", "depot": "inbox", "data": 1}))
                        .unwrap(),
                    2
                ))
            ),
            run_id: run.id.clone(),
        })
    );
    let body: serde_json::Value = serde_json::from_slice(&reached[0].body).unwrap();
    assert_eq!(body, json!({"to": "acme/eu", "depot": "inbox", "data": 1}));
}

#[tokio::test]
async fn a_poke_trigger_crossing_failing_after_tells_its_channels_once() {
    let mut section = schedr_config::config::NotificationsSection::default();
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
    let settings =
        crate::notifications::Notifications::from_config(&section, &BTreeMap::new()).unwrap();
    let mut file = serde_json::to_value(event_file()).unwrap();
    file["dags"][0]["notify"] =
        json!([{"channel": {"kind": "server", "name": "ops"}, "events": ["TRIGGER_FAILING"]}]);
    let file: ParsedFile = serde_json::from_value(file).unwrap();
    let mut core = core().await.with_notifications(Arc::new(settings));
    let (_, outgoing) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    core.upload(upload_of(&job.parse_job_id, &file), ts(NOW))
        .await
        .unwrap();
    core.db
        .set_paused(&DagId::new("sync").unwrap(), false)
        .await
        .unwrap();
    let assign = assign_of(&core.tick(later(1)).await.unwrap()).expect("the trigger is given");
    let poked = |failures| {
        worker_message::Message::TriggerPoked(pb::TriggerPoked {
            dag_id: assign.dag_id.clone(),
            instance_id: assign.instance_id.clone(),
            at: None,
            error: "ConnectionError: refused".to_owned(),
            failures,
        })
    };
    let queued = |core: &MasterCore| {
        let db = core.db.clone();
        async move { db.due_notifications(later(10_000), 10).await.unwrap() }
    };
    for (failures, expected) in [(4, 0), (5, 1), (6, 1)] {
        core.handle_in_round(&WorkerId::new("w1"), poked(failures), later(2))
            .await
            .unwrap();
        assert_eq!(
            queued(&core).await.len(),
            expected,
            "after {failures} failures"
        );
    }
    let sent = &queued(&core).await[0];
    assert_eq!(sent.event, "TRIGGER_FAILING");
    assert!(
        sent.body["text"]
            .as_str()
            .unwrap()
            .contains("its trigger is failing: ConnectionError: refused"),
        "{}",
        sent.body
    );
}

/// B349: a notification is planned as a job, its writes done when it runs, not under the core
/// (a chatty plugin's writes on a slow database held the core's turns up).
#[tokio::test]
async fn a_notification_is_queued_by_its_job_not_by_the_cores_turn() {
    let mut section = schedr_config::config::NotificationsSection::default();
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
    let settings =
        crate::notifications::Notifications::from_config(&section, &BTreeMap::new()).unwrap();
    let mut core = with_dag().await.with_notifications(Arc::new(settings));
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    let call = pb::ApiCall {
        request_id: 7,
        attempt_id: assign.attempt_id.clone(),
        method: "POST".to_owned(),
        path: "/api/v1/notifications".to_owned(),
        body_json: br#"{"channel": "ops", "text": "loaded"}"#.to_vec(),
        idempotency_key: "a".to_owned(),
        ..pb::ApiCall::default()
    };
    let plan = core
        .plan_api_call(&WorkerId::new("w1"), call, ts(NOW))
        .await
        .unwrap();
    let crate::core::task_api::ApiCallPlan::Notify(job) = plan else {
        panic!("expected a job to run away from the core, got {plan:?}")
    };
    assert_eq!(
        core.db
            .due_notifications(later(10), 10)
            .await
            .unwrap()
            .len(),
        0,
        "queued by the turn"
    );
    let answer = (*job).run().await;
    let master_message::Message::ApiAnswer(answer) = message(&answer) else {
        panic!("expected ApiAnswer, got {answer:?}")
    };
    assert_eq!((answer.request_id, answer.status), (7, 202));
    assert_eq!(
        core.db
            .due_notifications(later(10), 10)
            .await
            .unwrap()
            .len(),
        1
    );
    // Codex's review: the attempt ended after the plan, before its job wrote: refused, and
    // neither queued nor counted (the ownership checked in the write itself).
    let again = pb::ApiCall {
        request_id: 8,
        attempt_id: assign.attempt_id.clone(),
        method: "POST".to_owned(),
        path: "/api/v1/notifications".to_owned(),
        body_json: br#"{"channel": "ops", "text": "late"}"#.to_vec(),
        idempotency_key: "b".to_owned(),
        ..pb::ApiCall::default()
    };
    let plan = core
        .plan_api_call(&WorkerId::new("w1"), again, ts(NOW))
        .await
        .unwrap();
    let crate::core::task_api::ApiCallPlan::Notify(job) = plan else {
        panic!("expected a job, got {plan:?}")
    };
    let lost = schedr_db::attempts::AttemptEnd::by_master(schedr_model::AttemptStatus::Lost);
    assert!(
        core.db
            .end_attempt(&AttemptId::new(&assign.attempt_id), &lost, ts(NOW))
            .await
            .unwrap()
    );
    let answer = (*job).run().await;
    let master_message::Message::ApiAnswer(answer) = message(&answer) else {
        panic!("expected ApiAnswer, got {answer:?}")
    };
    assert_eq!((answer.request_id, answer.status), (8, 403));
    assert_eq!(
        core.db
            .due_notifications(later(10), 10)
            .await
            .unwrap()
            .len(),
        1
    );
}

/// M4.13a (decisions 421, 422): a task's own notification is queued once per call, a call sent
/// again (same key) answered without queueing it twice, and the quota refuses past it, again on
/// a resend; a Python task can't send an extension's event (M5.2i8).
#[tokio::test]
async fn a_tasks_notification_is_queued_once_per_call_within_its_quota() {
    let mut section = schedr_config::config::NotificationsSection {
        max_per_attempt: 1,
        ..Default::default()
    };
    section.channels.insert(
        "ops".to_owned(),
        schedr_config::config::ChannelConfig {
            kind: schedr_config::config::ChannelKind::Webhook,
            url: Some("https://hooks.example.com/ops".to_owned()),
            headers_env: BTreeMap::new(),
            body: Some(json!({"text": "{task}: {text} ({data[rows]})"})),
            to: Vec::new(),
        },
    );
    let settings =
        crate::notifications::Notifications::from_config(&section, &BTreeMap::new()).unwrap();
    let mut core = with_dag().await.with_notifications(Arc::new(settings));
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    let call = |key: &str, body: &str| {
        worker_message::Message::ApiCall(pb::ApiCall {
            request_id: 7,
            attempt_id: assign.attempt_id.clone(),
            method: "POST".to_owned(),
            path: "/api/v1/notifications".to_owned(),
            body_json: body.as_bytes().to_vec(),
            idempotency_key: key.to_owned(),
            ..pb::ApiCall::default()
        })
    };
    let answer = |out: &[Outgoing]| {
        let master_message::Message::ApiAnswer(answer) = message(&out[0]) else {
            panic!("expected ApiAnswer, got {out:?}")
        };
        (
            answer.status,
            String::from_utf8_lossy(&answer.body_json).into_owned(),
        )
    };
    let ok = r#"{"channel": "ops", "text": "loaded", "data": {"rows": 12}}"#;
    let mut statuses = Vec::new();
    for (worker, key, body) in [
        ("w1", "a", ok),
        ("w1", "a", ok),
        ("w1", "b", ok),
        ("w1", "b", ok),
        ("w1", "c", r#"{"channel": "nope"}"#),
        ("w1", "d", r#"{"channel": "ops", "data": {}}"#),
        ("w1", "e", r#"{"channel": "ops", "extra": 1}"#),
        // M5.2i8 (agy's review): an extension's event only from an extension task's plugin;
        // a channel and an event together are neither.
        ("w1", "g", r#"{"extension_event": "job_done"}"#),
        (
            "w1",
            "h",
            r#"{"channel": "ops", "extension_event": "job_done"}"#,
        ),
        ("w2", "f", ok),
    ] {
        let out = core
            .handle_in_round(&WorkerId::new(worker), call(key, body), ts(NOW))
            .await
            .unwrap();
        statuses.push(answer(&out));
    }
    let codes: Vec<u32> = statuses.iter().map(|(code, _)| *code).collect();
    assert_eq!(
        codes,
        [202, 202, 429, 429, 400, 400, 400, 403, 400, 403],
        "{statuses:#?}"
    );
    assert!(
        statuses[7].1.contains("only an extension's plugin"),
        "{}",
        statuses[7].1
    );
    assert!(
        statuses[4].1.contains("no channel `nope`"),
        "{}",
        statuses[4].1
    );
    assert!(
        statuses[5].1.contains("data[\\\"rows\\\"]"),
        "{}",
        statuses[5].1
    );
    let queued = core.db.due_notifications(later(10), 10).await.unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].event, "MESSAGE");
    assert_eq!(queued[0].body, json!({"text": "extract: loaded (12)"}));
}

/// agy's review of M5.3j: a worker that wouldn't run the trigger isn't the trigger failing.
#[tokio::test]
async fn a_trigger_not_placed_counts_no_failure_and_goes_to_another_worker() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.register(&register("w2", "i2", vec![]), later(2))
        .await
        .unwrap();
    let why = "extension `spark`: its service is starting";
    core.handle_in_round(&WorkerId::new("w1"), not_placed(&assign, why), later(2))
        .await
        .unwrap();
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((stored.failures, stored.last_error), (0, None));
    assert_eq!(core.dispatcher.worker("w1").unwrap().watched(), 0);
    let run = core
        .db
        .trigger_run(
            &DagId::new("sync").unwrap(),
            &TriggerInstanceId::new(&assign.instance_id),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        run.error.as_deref(),
        Some(&*format!("not placed on w1: {why}"))
    );
    // Placed again after the first restart wait (5 s), on a worker that didn't refuse it.
    assert_eq!(assigned_to(&core.tick(later(3)).await.unwrap()), None);
    let (worker, again) = assigned_to(&core.tick(later(8)).await.unwrap()).unwrap();
    assert_eq!(worker, "w2");
    assert_ne!(again.instance_id, assign.instance_id);
}

#[tokio::test]
async fn a_trigger_its_only_worker_refused_waits_unplaced_for_the_refusal_then_goes_back() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.handle_in_round(
        &WorkerId::new("w1"),
        not_placed(&assign, "no free watcher slot"),
        later(2),
    )
    .await
    .unwrap();
    // No other worker: it waits, counting nothing, until the refusal's time (the restart
    // backoff's first wait, 5 s) is up.
    assert_eq!(assigned_to(&core.tick(later(3)).await.unwrap()), None);
    for _ in 0..3 {
        assert_eq!(assigned_to(&core.tick(later(4)).await.unwrap()), None);
    }
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.failures, 0);
    let (worker, _) = assigned_to(&core.tick(later(8)).await.unwrap()).unwrap();
    assert_eq!(worker, "w1");
}

#[tokio::test]
async fn a_waiting_trigger_not_placed_keeps_its_run_and_uses_no_retry() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let mut core = MasterCore::new(db, Settings::default());
    let (_, outgoing) = core
        .register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    // `run_retries=0`: a failure would pass its run at once.
    core.upload(
        upload_of(&job.parse_job_id, &waiting_trigger_file(Some(0))),
        ts(NOW),
    )
    .await
    .unwrap();
    for dag in ["sync", "orders"] {
        core.db
            .set_paused_at(&DagId::new(dag).unwrap(), false, later(1))
            .await
            .unwrap();
    }
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let (_, assign) = assigned_to(&core.tick(later(3)).await.unwrap()).unwrap();
    core.handle_in_round(
        &WorkerId::new("w1"),
        not_placed(&assign, "code_mismatch"),
        later(4),
    )
    .await
    .unwrap();
    let handed = core
        .db
        .trigger_item_handed(&DagId::new("sync").unwrap())
        .await
        .unwrap();
    assert_eq!(
        handed.map(|h| h.item),
        Some(run_item(&first)),
        "kept, not passed"
    );
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.failures, 0);
    // Placed again once the refusal is up, with the same run.
    let (_, again) = assigned_to(&core.tick(later(10)).await.unwrap()).unwrap();
    assert_ne!(again.instance_id, assign.instance_id);
    let handed = core
        .db
        .trigger_item_handed(&DagId::new("sync").unwrap())
        .await
        .unwrap();
    assert_eq!(handed.map(|h| h.item), Some(run_item(&first)));
}

/// agy's reviews of M5.3j, the user's A: a refused trigger's wait is in the database, its
/// next look its end: never left at "never" though its only worker refused it.
#[tokio::test]
async fn a_trigger_its_only_worker_refused_is_looked_at_again_when_its_wait_ends() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.handle_in_round(
        &WorkerId::new("w1"),
        not_placed(&assign, "no free watcher slot"),
        later(2),
    )
    .await
    .unwrap();
    assert_eq!(assigned_to(&core.tick(later(3)).await.unwrap()), None);
    let next = core.db.next_fires().await.unwrap()[&DagId::new("sync").unwrap()];
    assert_eq!(next, Some(later(7)), "the wait's end, not never");
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((stored.failures, stored.not_before), (0, Some(later(7))));
}

/// agy's review of M5.3j, round 3: the write first, then the memory it makes true.
#[tokio::test]
async fn a_trigger_not_placed_whose_write_fails_keeps_its_slot_and_no_refusal() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.db.fail_write(1);
    let failed = core
        .handle(
            &WorkerId::new("w1"),
            not_placed(&assign, "no free watcher slot"),
            later(2),
        )
        .await;
    assert!(failed.is_err(), "{failed:?}");
    assert_eq!(core.dispatcher.worker("w1").unwrap().watched(), 1);
    assert_eq!(
        core.dispatcher
            .trigger_refusers(&DagId::new("sync").unwrap()),
        None
    );
}

/// M5.3k: a DAG's own timeline says where its trigger went, and why it wasn't placed.
#[tokio::test]
async fn a_dags_timeline_says_where_its_trigger_went_and_why_not() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.handle_in_round(
        &WorkerId::new("w1"),
        not_placed(&assign, "no free watcher slot"),
        later(2),
    )
    .await
    .unwrap();
    let lines = core.dispatcher.take_timeline();
    let said: Vec<(&str, &str)> = lines
        .iter()
        .map(|l| (l.level.as_str(), l.message.as_str()))
        .collect();
    assert_eq!(
        said,
        [
            ("info", "the trigger given to w1"),
            (
                "warning",
                "not placed on w1: no free watcher slot: placed again at 2026-10-21T08:00:07Z, \
                 other workers first"
            ),
        ]
    );
    let dag = schedr_db::timeline::About::Dag("sync".to_owned());
    assert!(lines.iter().all(|l| l.about == dag), "{lines:?}");
}

/// agy's fourth review of M5.3j: a trigger told to stop whose end can't be written keeps its
/// stop and its slot, so handled again it is completed, not skipped.
#[tokio::test]
async fn a_stop_whose_write_fails_is_kept_for_its_next_handling() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let dag = DagId::new("sync").unwrap();
    core.db.set_paused(&dag, true).await.unwrap();
    core.tick(later(3)).await.unwrap();
    let ended = || {
        worker_message::Message::TriggerStopped(pb::TriggerStopped {
            dag_id: assign.dag_id.clone(),
            instance_id: assign.instance_id.clone(),
            struck: true,
            ..pb::TriggerStopped::default()
        })
    };
    core.db.fail_write(1);
    assert!(
        core.handle(&WorkerId::new("w1"), ended(), later(4))
            .await
            .is_err()
    );
    assert_eq!(core.dispatcher.worker("w1").unwrap().watched(), 1);
    assert!(
        core.trigger_state
            .stopping()
            .contains_key(assign.instance_id.as_str())
    );
    core.handle(&WorkerId::new("w1"), ended(), later(5))
        .await
        .unwrap();
    assert_eq!(core.dispatcher.worker("w1").unwrap().watched(), 0);
    assert!(
        !core
            .trigger_state
            .stopping()
            .contains_key(assign.instance_id.as_str())
    );
}

/// agy's fifth review of M5.3j: refusers stay refusers until the trigger has run somewhere, so a
/// third worker with less room is tried once two with more have refused (they took turns,
/// each forgetting the other); once every worker has refused, the round of them starts again.
#[tokio::test]
async fn a_trigger_two_workers_refused_goes_to_a_third_then_starts_the_round_again() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.register(&register("w2", "i2", vec![]), later(2))
        .await
        .unwrap();
    let small = pb::Register {
        watcher_slots: 100,
        ..register("w3", "i3", vec![])
    };
    core.register(&small, later(2)).await.unwrap();
    let why = "extension `spark`: its service is starting";
    core.handle_in_round(&WorkerId::new("w1"), not_placed(&assign, why), later(2))
        .await
        .unwrap();
    let (worker, second) = assigned_to(&core.tick(later(8)).await.unwrap()).unwrap();
    assert_eq!(worker, "w2");
    core.handle_in_round(&WorkerId::new("w2"), not_placed(&second, why), later(9))
        .await
        .unwrap();
    let (worker, third) = assigned_to(&core.tick(later(15)).await.unwrap()).unwrap();
    assert_eq!(worker, "w3", "both refusers tried last");
    core.handle_in_round(&WorkerId::new("w3"), not_placed(&third, why), later(16))
        .await
        .unwrap();
    let (worker, _) = assigned_to(&core.tick(later(22)).await.unwrap()).unwrap();
    assert_eq!(worker, "w1", "every worker refused: the one with most room");
    assert_eq!(
        core.dispatcher
            .trigger_refusers(&DagId::new("sync").unwrap()),
        None,
        "a new round"
    );
}

/// agy's fifth review of M5.3j: a stop handled alone is one transaction, memory put back with
/// it, so whichever of its writes fails, handled again it ends as it would have: its slot freed,
/// its run ended, its strike counted once.
#[tokio::test]
async fn a_stop_handled_alone_is_one_transaction_whichever_write_fails() {
    let stop = |assign: &pb::AssignTrigger| {
        worker_message::Message::TriggerStopped(pb::TriggerStopped {
            dag_id: assign.dag_id.clone(),
            instance_id: assign.instance_id.clone(),
            struck: true,
            done: true,
            ..pb::TriggerStopped::default()
        })
    };
    let (mut clean, assign) = Box::pin(with_trigger()).await;
    clean.db.count_writes();
    clean
        .handle(&WorkerId::new("w1"), stop(&assign), later(4))
        .await
        .unwrap();
    let writes = clean.db.writes();
    assert!(writes > 1, "{writes} writes: nothing to cut between");
    let strikes = |core: &MasterCore| {
        let db = core.db.clone();
        async move {
            let read = db
                .wait_step_strikes(&DagId::new("sync").unwrap(), &TaskId::new("found").unwrap())
                .await
                .unwrap();
            read.map(|s| s.strikes)
        }
    };
    let expected = strikes(&clean).await;
    assert_eq!(expected, Some(1));
    for nth in 1..=writes {
        let (mut core, assign) = Box::pin(with_trigger()).await;
        core.db.fail_write(nth);
        assert!(
            core.handle(&WorkerId::new("w1"), stop(&assign), later(4))
                .await
                .is_err(),
            "write {nth}"
        );
        core.handle(&WorkerId::new("w1"), stop(&assign), later(5))
            .await
            .unwrap();
        let slots = core.dispatcher.worker("w1").unwrap().watched();
        assert_eq!(slots, 0, "write {nth} failing: the slot kept");
        assert_eq!(strikes(&core).await, expected, "write {nth} failing");
        let run = core
            .db
            .trigger_run(
                &DagId::new("sync").unwrap(),
                &TriggerInstanceId::new(&assign.instance_id),
            )
            .await;
        assert!(
            run.unwrap().unwrap().ended_at.is_some(),
            "write {nth} failing"
        );
    }
}

/// agy's fifth and sixth reviews of M5.3j: whichever write of placing a trigger fails, memory's
/// trigger slots are what the database holds, and a later pass places it.
#[tokio::test]
async fn a_placement_whose_write_fails_leaves_memory_as_the_database_holds_it() {
    let mut clean = Box::pin(trigger_to_place()).await;
    clean.db.count_writes();
    assert!(assign_of(&clean.tick(later(1)).await.unwrap()).is_some());
    let writes = clean.db.writes();
    assert!(writes > 1, "{writes} writes");
    for nth in 1..=writes {
        let mut core = Box::pin(trigger_to_place()).await;
        core.db.fail_write(nth);
        let failed = core.tick(later(1)).await;
        let (memory, stored) = trigger_slots(&core).await;
        assert_eq!(memory, stored, "write {nth} failing ({failed:?})");
        let placed = assign_of(&core.tick(later(2)).await.unwrap()).is_some()
            || failed.is_ok_and(|out| assign_of(&out).is_some());
        assert!(placed, "write {nth} failing: placed later");
    }
}

/// agy's sixth review of M5.3j: a placement whose commit stored but whose answer was lost sends
/// nothing; its run holds the slot, and once the worker's heartbeats show it never got it (past
/// an assignment's time to arrive) the release rule ends it, not counted, and it is placed again
/// (decision note 52).
#[tokio::test]
async fn a_placement_stored_and_its_answer_lost_is_settled_by_the_heartbeat() {
    let mut core = Box::pin(trigger_to_place()).await;
    core.db.lose_commit_answer();
    assert!(core.tick(later(1)).await.is_err());
    let (memory, stored) = trigger_slots(&core).await;
    assert_eq!(memory, stored);
    assert_eq!(stored["w1"].len(), 1, "stored: its slot held");
    let beat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    // Within an assignment's time to arrive, left as it is.
    core.handle(&WorkerId::new("w1"), beat(), later(2))
        .await
        .unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap().len(), 1);
    // Past the hold, its worker's report not listing it: the release rule lets it go (decision
    // note 52), at the trigger loop's next look, never at the heartbeat.
    let late = later(2) + core.settings.unknown_trigger_hold();
    core.handle(&WorkerId::new("w1"), beat(), late)
        .await
        .unwrap();
    assert_eq!(
        core.db.trigger_holds().await.unwrap().len(),
        1,
        "not at the heartbeat"
    );
    core.triggers().release_due(late).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());
    assert_eq!(
        core.dispatcher.worker("w1").unwrap().triggers,
        BTreeSet::new()
    );
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (stored.failures, stored.instance_id),
        (0, None),
        "not the trigger's failure"
    );
    assert!(
        assign_of(&core.tick(late).await.unwrap()).is_some(),
        "placed again"
    );
}

/// agy's sixth review of M5.3j: a placement whose commit stored nothing, its answer lost, leaves
/// no slot held: memory is what the database holds.
#[tokio::test]
async fn a_placement_lost_unstored_holds_no_slot() {
    let mut core = Box::pin(trigger_to_place()).await;
    core.db.lose_commit_unstored();
    assert!(core.tick(later(1)).await.is_err());
    let (memory, stored) = trigger_slots(&core).await;
    assert_eq!(memory, stored);
    assert_eq!(stored["w1"], BTreeSet::new());
    assert!(assign_of(&core.tick(later(2)).await.unwrap()).is_some());
}

/// agy's sixth review of M5.3j: a trigger told to stop that then says it wasn't placed didn't
/// run there: the DAG's refusers stay.
#[tokio::test]
async fn a_stopping_triggers_refusal_keeps_its_dags_refusers() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.register(&register("w2", "i2", vec![]), later(2))
        .await
        .unwrap();
    core.handle_in_round(
        &WorkerId::new("w1"),
        not_placed(&assign, "a service not ready"),
        later(2),
    )
    .await
    .unwrap();
    let (worker, second) = assigned_to(&core.tick(later(8)).await.unwrap()).unwrap();
    assert_eq!(worker, "w2");
    core.db
        .set_paused(&DagId::new("sync").unwrap(), true)
        .await
        .unwrap();
    core.tick(later(9)).await.unwrap();
    assert!(
        core.trigger_state
            .stopping()
            .contains_key(second.instance_id.as_str())
    );
    core.handle_in_round(
        &WorkerId::new("w2"),
        not_placed(&second, "a service not ready"),
        later(10),
    )
    .await
    .unwrap();
    let refusers = core
        .dispatcher
        .trigger_refusers(&DagId::new("sync").unwrap())
        .cloned();
    assert_eq!(refusers, Some([WorkerId::new("w1")].into()));
    assert!(
        !core
            .trigger_state
            .stopping()
            .contains_key(second.instance_id.as_str())
    );
}

/// agy's sixth review of M5.3j, the user's A: whichever write of stopping a trigger fails,
/// memory's trigger slots and those stopping are what the database holds.
#[tokio::test]
async fn a_stop_whose_write_fails_leaves_memory_as_the_database_holds_it() {
    let paused = async || {
        let (core, assign) = Box::pin(with_trigger()).await;
        core.db
            .set_paused(&DagId::new("sync").unwrap(), true)
            .await
            .unwrap();
        (core, assign)
    };
    let (mut clean, _) = paused().await;
    clean.db.count_writes();
    clean.tick(later(3)).await.unwrap();
    let writes = clean.db.writes();
    for nth in 1..=writes {
        let (mut core, assign) = paused().await;
        core.db.fail_write(nth);
        let failed = core.tick(later(3)).await;
        let (memory, stored) = trigger_slots(&core).await;
        assert_eq!(memory, stored, "write {nth} failing ({failed:?})");
        let holds = core.db.trigger_holds().await.unwrap();
        let stopping = holds.iter().any(|h| h.stopping);
        assert_eq!(
            core.trigger_state
                .stopping()
                .contains_key(assign.instance_id.as_str()),
            stopping,
            "write {nth} failing"
        );
    }
}

/// agy's seventh review of M5.3j: a stop a batch's earlier message made is seen by its later
/// `TriggerStopped` (the decision reads the database inside the transaction): the run is let go.
#[tokio::test]
async fn a_stop_made_earlier_in_a_batch_is_seen_by_its_trigger_stopped() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let settings = Settings {
        max_queued_events: 2,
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
    core.db
        .set_paused(&DagId::new("sync").unwrap(), false)
        .await
        .unwrap();
    let assign = assign_of(&core.tick(later(1)).await.unwrap()).unwrap();
    for (seq, key) in [(1, "a"), (2, "b")] {
        core.handle_in_round(&WorkerId::new("w1"), found(&assign, seq, key), later(2))
            .await
            .unwrap();
    }
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query("UPDATE runs SET state = 'queued'")
        .execute(pool)
        .await
        .unwrap();
    // A third event hits the back-pressure (the trigger stopped), and the trigger ends at once.
    let ended = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        done: true,
        ..pb::TriggerStopped::default()
    });
    core.handle_triggers(
        &WorkerId::new("w1"),
        reports([found(&assign, 3, "c"), ended]),
        later(3),
    )
    .await
    .unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new(), "let go");
    assert!(core.trigger_state.stopping().is_empty());
}

/// agy's seventh review of M5.3j: a worker gone holds no trigger run once its process can't run
/// it; a stopping run a heartbeat doesn't report is held for the hold too, in master time, then
/// let go by the release rule (decision note 52).
#[tokio::test]
async fn a_gone_worker_holds_no_run_and_an_unreported_stop_waits_the_grace() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.db
        .set_paused(&DagId::new("sync").unwrap(), true)
        .await
        .unwrap();
    core.tick(later(3)).await.unwrap();
    assert!(
        core.trigger_state
            .stopping()
            .contains_key(assign.instance_id.as_str())
    );
    let beat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    // A heartbeat sent before the stop arrived: within the grace, still held.
    core.handle(&WorkerId::new("w1"), beat(), later(4))
        .await
        .unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap().len(), 1);
    let late = later(4) + core.settings.unknown_trigger_hold();
    core.handle(&WorkerId::new("w1"), beat(), late)
        .await
        .unwrap();
    core.triggers().release_due(late).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());

    // Another run, held by a worker then lost: let go by the release rule once its process was
    // silent for the hold (B290, decision note 52), never at the loss itself (agy's eighth
    // review: released at the loss, its progress pointed at a released run).
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.disconnected(&WorkerId::new("w1"), later(2))
        .await
        .unwrap();
    core.tick(later(200)).await.unwrap();
    core.tick(later(201)).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_ne!(
        stored.instance_id,
        Some(TriggerInstanceId::new(assign.instance_id)),
        "its progress let go too"
    );
}

/// R1.5.2f: a message whose DAG ID isn't one is taken as one naming an unknown DAG: an event is
/// acknowledged and not stored, and the trigger the worker runs goes on.
#[tokio::test]
async fn a_message_with_an_invalid_dag_id_names_no_trigger() {
    for dag_id in ["not an id", "unknown"] {
        let (mut core, assign) = Box::pin(with_trigger()).await;
        let mut event = found_at(&assign, 1, "k1", None);
        event.dag_id = dag_id.to_owned();
        let event = worker_message::Message::TriggerEvent(event);
        let out = core
            .handle(&WorkerId::new("w1"), event, later(2))
            .await
            .unwrap();
        assert_eq!(ack_of(&out), Some(1), "{dag_id}: {out:?}");
        assert_eq!(out.len(), 1, "{dag_id}: {out:?}");
        let sync = DagId::new("sync").unwrap();
        assert_eq!(core.db.dag_runs(&sync, None, 10).await.unwrap().len(), 0);
        let poked = worker_message::Message::TriggerPoked(pb::TriggerPoked {
            dag_id: dag_id.to_owned(),
            instance_id: assign.instance_id.clone(),
            ..pb::TriggerPoked::default()
        });
        let out = core
            .handle(&WorkerId::new("w1"), poked, later(3))
            .await
            .unwrap();
        assert_eq!(out.len(), 0, "{dag_id}: {out:?}");
        let holds = core.db.trigger_holds().await.unwrap();
        assert_eq!(holds.len(), 1, "{dag_id}");
        assert!(!holds[0].stopping, "{dag_id}");
    }
}

/// agy's eighth review of M5.3j: a refused event fails its trigger, which the master now tells
/// to stop: its run stays held, stopping, until the worker says it has stopped.
#[tokio::test]
async fn a_refused_events_trigger_keeps_its_slot_until_it_has_stopped() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let bad = worker_message::Message::TriggerEvent(pb::TriggerEvent {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        seq: 1,
        key: String::new(),
        data_json: b"1".to_vec(),
        at: None,
    });
    let out = core
        .handle(&WorkerId::new("w1"), bad, later(2))
        .await
        .unwrap();
    assert!(
        out.iter()
            .any(|o| matches!(message(o), master_message::Message::CancelTrigger(_))),
        "{out:?}"
    );
    let holds = core.db.trigger_holds().await.unwrap();
    assert_eq!(holds.len(), 1, "still held");
    assert!(holds[0].stopping);
    let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        ..pb::TriggerStopped::default()
    });
    core.handle(&WorkerId::new("w1"), stopped, later(3))
        .await
        .unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());
}

/// agy's ninth review of M5.3j: a new incarnation's registration says nothing of what the old one
/// may still run (decision 443): its trigger isn't ended at once (two copies, B290) but once
/// unreported past the hold, then placed again.
#[tokio::test]
async fn a_new_incarnation_leaves_the_old_ones_trigger_to_the_grace() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.disconnected(&WorkerId::new("w1"), later(2))
        .await
        .unwrap();
    core.register(&register("w1", "i2", vec![]), later(3))
        .await
        .unwrap();
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored
            .instance_id
            .as_ref()
            .map(schedr_model::TriggerInstanceId::as_str),
        Some(assign.instance_id.as_str()),
        "not ended"
    );
    assert_eq!(
        core.db.trigger_holds().await.unwrap().len(),
        1,
        "still held"
    );
    assert!(
        assign_of(&core.tick(later(4)).await.unwrap()).is_none(),
        "no second copy"
    );
    let beat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    core.handle(&WorkerId::new("w1"), beat(), later(5))
        .await
        .unwrap();
    let late = later(5) + core.settings.unknown_trigger_hold();
    core.handle(&WorkerId::new("w1"), beat(), late)
        .await
        .unwrap();
    // The old process silent for the hold: the release rule lets its run go (decision note 52).
    core.triggers().release_due(late).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());
    assert!(
        assign_of(&core.tick(late).await.unwrap()).is_some(),
        "placed again"
    );
}

/// agy's ninth review of M5.3j: with no switched-on trigger left (the last made manual while its
/// trigger ran), a running trigger still wakes the trigger pass.
#[tokio::test]
async fn a_running_trigger_wakes_the_pass_with_no_dag_trigger_left() {
    let (core, _) = Box::pin(with_trigger()).await;
    let schedr_db::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query("DELETE FROM dag_triggers")
        .execute(pool)
        .await
        .unwrap();
    let check = schedr_db::probe::Check::Triggers;
    assert!(core.db.exists(check, later(2)).await.unwrap());
}

/// agy's tenth review of M5.3j, the user's A: a run records the process it was given to, so a
/// new incarnation, registering again or bringing new code, never ends or replaces the old one's
/// run before the grace for unreported runs: one copy at any moment (B290).
#[tokio::test]
async fn an_older_process_run_is_left_to_the_grace_whatever_the_new_one_does() {
    for new_code in [false, true] {
        let (mut core, assign) = Box::pin(with_trigger()).await;
        core.disconnected(&WorkerId::new("w1"), later(2))
            .await
            .unwrap();
        let next = |hash: &str| pb::Register {
            roots: vec![root(hash)],
            ..register("w1", "i2", vec![])
        };
        let hash = if new_code { "h2" } else { "h1" };
        core.register(&next(hash), later(3)).await.unwrap();
        // Its connection blips: it registers again, the master knowing it now.
        core.disconnected(&WorkerId::new("w1"), later(4))
            .await
            .unwrap();
        core.register(&next(hash), later(5)).await.unwrap();
        let out = core.tick(later(6)).await.unwrap();
        assert!(
            assign_of(&out).is_none(),
            "new code {new_code}: no second copy: {out:?}"
        );
        let stored = core
            .db
            .trigger(&DagId::new("sync").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            stored
                .instance_id
                .as_ref()
                .map(schedr_model::TriggerInstanceId::as_str),
            Some(assign.instance_id.as_str()),
            "new code {new_code}: the old run stands"
        );
        assert_eq!(core.db.trigger_holds().await.unwrap().len(), 1);
    }
}

/// agy's eleventh review of M5.3j: a new incarnation leaving cleanly doesn't let the older one's
/// trigger start again before that process's deadline: its run stands until the release rule
/// lets it go, past the hold, not the cancel grace alone (B290, decision note 52).
#[tokio::test]
async fn an_older_processs_trigger_waits_its_hold_when_the_new_one_deregisters() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.disconnected(&WorkerId::new("w1"), later(2))
        .await
        .unwrap();
    core.register(&register("w1", "i2", vec![]), later(3))
        .await
        .unwrap();
    let bye = worker_message::Message::Deregister(pb::Deregister {});
    core.handle_in_round(&WorkerId::new("w1"), bye, later(4))
        .await
        .unwrap();
    core.register(&register("w2", "i3", vec![]), later(4))
        .await
        .unwrap();
    // Past the cancel grace (5 s), within the hold: the old run stands, no copy (decision
    // note 52: nothing but the release rule lets it go).
    core.tick(later(20)).await.unwrap();
    let early = core.tick(later(30)).await.unwrap();
    assert!(assign_of(&early).is_none(), "{early:?}");
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored.instance_id,
        Some(TriggerInstanceId::new(assign.instance_id))
    );
    let late = later(21) + core.settings.unknown_trigger_hold();
    assert!(
        assign_of(&core.tick(late).await.unwrap()).is_some(),
        "placed after the hold"
    );
}

/// agy's twelfth review of M5.3j, decision note 52: a `wait_for` trigger's call told to stop,
/// its worker then lost, holds its DAG until a hold has passed since the stop (the worker's
/// deadline and its grace), never released with the loss; then, a heartbeat later (its stop
/// may be on its way, decision note 53), the next call starts.
#[tokio::test]
async fn a_stopping_call_of_a_lost_worker_holds_its_dag_for_the_hold_from_its_stop() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let call = assign_of(&core.tick(later(3)).await.unwrap()).unwrap();
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, true, later(4)).await.unwrap();
    core.tick(later(4)).await.unwrap();
    assert!(
        core.trigger_state
            .stopping()
            .contains_key(call.instance_id.as_str())
    );
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    core.register(&register("w2", "i2", vec![]), later(4))
        .await
        .unwrap();
    let hold = i64::try_from(
        (core.settings.dispatch.trigger_cancel_grace + core.settings.dispatch.lease_timeout)
            .as_secs(),
    )
    .unwrap();
    let beat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    let mut at = 4;
    while at < 4 + hold - 1 {
        at = (at + 10).min(4 + hold - 1);
        core.handle_in_round(&WorkerId::new("w2"), beat(), later(at))
            .await
            .unwrap();
        assert!(
            assign_of(&core.tick(later(at)).await.unwrap()).is_none(),
            "w1 lost meanwhile, its stopping call held at {at} s"
        );
    }
    core.handle_in_round(&WorkerId::new("w2"), beat(), later(4 + hold + 1))
        .await
        .unwrap();
    assert!(
        assign_of(&core.tick(later(4 + hold + 1)).await.unwrap()).is_none(),
        "let go on time: a heartbeat for its stop on its way (the user's A1, decision note 53)"
    );
    let interval = i64::try_from(core.settings.heartbeat_interval.as_secs()).unwrap();
    let after = 4 + hold + 1 + interval;
    core.handle_in_round(&WorkerId::new("w2"), beat(), later(after))
        .await
        .unwrap();
    let again = assign_of(&core.tick(later(after)).await.unwrap());
    assert!(
        again.is_some(),
        "called again past the hold and the heartbeat"
    );
}

/// agy's twelfth review of M5.3j, decision note 52: an older process's unknown instance is a row,
/// so its newer process leaving cleanly doesn't drop it: it holds the `wait_for` DAGs until the
/// hold from when it was told to stop.
#[tokio::test]
async fn an_older_processs_unknown_call_holds_after_the_new_one_deregisters() {
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(2)).await;
    let mut back = register("w2", "i2", vec![]);
    back.running_triggers = vec!["from-before".to_owned()];
    core.register(&back, later(3)).await.unwrap();
    core.disconnected(&WorkerId::new("w2"), later(4))
        .await
        .unwrap();
    core.register(&register("w2", "i3", vec![]), later(5))
        .await
        .unwrap();
    let bye = worker_message::Message::Deregister(pb::Deregister {});
    core.handle_in_round(&WorkerId::new("w2"), bye, later(6))
        .await
        .unwrap();
    assert!(
        assign_of(&core.tick(later(7)).await.unwrap()).is_none(),
        "held: its process may still run it"
    );
    let past = later(3) + core.settings.unknown_trigger_hold() + jiff::SignedDuration::from_secs(1);
    let beat = worker_message::Message::Heartbeat(pb::Heartbeat::default());
    core.handle_in_round(&WorkerId::new("w1"), beat, past)
        .await
        .unwrap();
    assert!(
        assign_of(&core.tick(past).await.unwrap()).is_some(),
        "let go past the hold"
    );
}

/// agy's twelfth review of M5.3j, decision note 52: the moment a held run may be let go is
/// published for the round's tick, so an idle trigger loop looks then; none held, none published.
#[tokio::test]
async fn the_next_release_moment_is_published_for_the_tick() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let release_at = core.dispatcher.trigger_release_at();
    let hold = core.settings.dispatch.trigger_cancel_grace + core.settings.dispatch.lease_timeout;
    // On the monotonic clock: a hold after its assignment, as the pass saw it.
    let ahead = release_at
        .get()
        .expect("one held")
        .saturating_duration_since(tokio::time::Instant::now());
    assert!(
        ahead <= hold && ahead + Duration::from_secs(5) > hold,
        "{ahead:?}"
    );
    assert!(!release_at.has_come());
    let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        done: true,
        ..pb::TriggerStopped::default()
    });
    core.handle(&WorkerId::new("w1"), stopped, later(2))
        .await
        .unwrap();
    core.db
        .set_paused(&DagId::new("sync").unwrap(), true)
        .await
        .unwrap();
    core.tick(later(3)).await.unwrap();
    assert_eq!(release_at.get(), None, "none held");
}

/// agy's thirteenth review of M5.3j: a live worker's heartbeats not listing a run don't let it
/// go: its assignment may sit unread in its stream and start later. Only its silence, or its own
/// word, does (decision note 52).
#[tokio::test]
async fn heartbeats_not_listing_a_run_dont_let_it_go_while_its_worker_lives() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let beat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    let hold = i64::try_from(
        (core.settings.dispatch.trigger_cancel_grace + core.settings.dispatch.lease_timeout)
            .as_secs(),
    )
    .unwrap();
    let mut at = 1;
    while at < 1 + 2 * hold {
        at += 10;
        core.handle_in_round(&WorkerId::new("w1"), beat(), later(at))
            .await
            .unwrap();
        assert!(
            assign_of(&core.tick(later(at)).await.unwrap()).is_none(),
            "no second copy at {at} s"
        );
    }
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored.instance_id,
        Some(TriggerInstanceId::new(assign.instance_id))
    );
}

/// agy's thirteenth review of M5.3j: the loop stops only a run whose worker is live (a stop to
/// one away was dropped, its hold counted from then); back with the same process, it is stopped
/// on its new stream, and a stopping run it still lists is told again, its hold from then.
#[tokio::test]
async fn a_trigger_is_stopped_only_on_a_live_stream() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.disconnected(&WorkerId::new("w1"), later(2))
        .await
        .unwrap();
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, true, later(3)).await.unwrap();
    let out = core.tick(later(3)).await.unwrap();
    assert!(
        !out.iter()
            .any(|o| matches!(message(o), master_message::Message::CancelTrigger(_))),
        "{out:?}"
    );
    assert!(
        core.trigger_state.stopping().is_empty(),
        "away: not stopped"
    );
    let mut back = register("w1", "i1", vec![]);
    back.running_triggers = vec![assign.instance_id.clone()];
    core.register(&back, later(40)).await.unwrap();
    let out = core.tick(later(41)).await.unwrap();
    assert!(
        out.iter()
            .any(|o| matches!(message(o), master_message::Message::CancelTrigger(_))),
        "back: stopped on its stream: {out:?}"
    );
    assert!(
        core.trigger_state
            .stopping()
            .contains_key(assign.instance_id.as_str())
    );
    // Its hold from the stop it got, not from when it was away.
    let hold = core.settings.dispatch.trigger_cancel_grace + core.settings.dispatch.lease_timeout;
    let early = later(3) + hold + Duration::from_secs(1);
    core.triggers().release_due(early).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap().len(), 1, "held");
    core.triggers().release_due(later(41) + hold).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());
}

/// agy's thirteenth review of M5.3j: a stop rolled back leaves no time behind; the stop that is
/// stored counts its hold from itself.
#[tokio::test]
async fn a_stop_rolled_back_leaves_its_time_to_none() {
    let sync = DagId::new("sync").unwrap();
    for nth in 1..=12 {
        let (mut core, assign) = Box::pin(with_trigger()).await;
        core.db.set_paused_at(&sync, true, later(3)).await.unwrap();
        core.db.fail_write(nth);
        let failed = core.tick(later(3)).await;
        let stopping = core
            .db
            .trigger_hold(&TriggerInstanceId::new(&assign.instance_id))
            .await
            .unwrap()
            .is_some_and(|h| h.stopping);
        if failed.is_ok() || stopping {
            continue;
        }
        // The stop's own write failed: stopped later, its hold from then.
        core.tick(later(50)).await.unwrap();
        assert!(
            core.trigger_state
                .stopping()
                .contains_key(assign.instance_id.as_str())
        );
        let hold =
            core.settings.dispatch.trigger_cancel_grace + core.settings.dispatch.lease_timeout;
        core.triggers().release_due(later(4) + hold).await.unwrap();
        assert_eq!(
            core.db.trigger_holds().await.unwrap().len(),
            1,
            "write {nth}: held from the stored stop"
        );
        return;
    }
    panic!("no write of the stop failed alone");
}

/// agy's fourteenth review of M5.3j: the trigger pass binds what it sends to the stream current
/// when it decided (none: one no stream has), so a later stream never gets it.
#[tokio::test]
async fn the_trigger_pass_binds_its_messages_to_the_streams_it_decided_for() {
    let mut core = Box::pin(trigger_to_place()).await;
    assert!(
        core.sessions().current(&WorkerId::new("w1")).is_none(),
        "no session in these tests"
    );
    let out = core.tick(later(1)).await.unwrap();
    let assign = out
        .iter()
        .find(|o| matches!(message(o), master_message::Message::AssignTrigger(_)))
        .expect("placed");
    assert_eq!(assign.stream, Some(0), "no stream then: none may get it");
}

/// Decision note 53: a running trigger run whose worker reported, having handled its assignment,
/// without listing it is let go at once (it never started, or ended and said so); a report not
/// covering the assignment, one listing it, or one with a stop of it waiting to be handled
/// settles nothing.
#[tokio::test]
async fn a_run_its_worker_handled_and_doesnt_list_is_let_go_at_once() {
    use crate::core::stream_read::TriggerMessage;
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let id = assign.instance_id.clone();
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream(&WorkerId::new("w1"));
    let w1 = WorkerId::new("w1");
    let on = (&w1, stream);
    arrivals.trigger_sent(
        on,
        &TriggerInstanceId::new(&id),
        TriggerMessage::Assign,
        (3, later(0)),
    );
    let held = async |core: &mut MasterCore, at: i64| {
        core.triggers().release_due(later(at)).await.unwrap();
        core.db.trigger_holds().await.unwrap().len()
    };
    arrivals.trigger_report(on, 2, &[]);
    assert_eq!(
        held(&mut core, 2).await,
        1,
        "its assignment not handled yet"
    );
    arrivals.processed(&WorkerId::new("w1"), stream, 3, (core.steady)(later(3)));
    arrivals.trigger_report(on, 3, std::slice::from_ref(&id));
    assert_eq!(held(&mut core, 3).await, 1, "listed: it runs");
    arrivals.trigger_stop_arrived(on, &TriggerInstanceId::new(&id));
    arrivals.trigger_report(on, 4, &[]);
    assert_eq!(held(&mut core, 4).await, 1, "its stop waits to be handled");
    arrivals.trigger_stops_handled(on, std::slice::from_ref(&TriggerInstanceId::new(&id)));
    assert!(
        arrivals.take_trigger_news(),
        "the round wakes the trigger loop"
    );
    assert_eq!(
        held(&mut core, 5).await,
        0,
        "let go at once, not a hold later"
    );
    let stored = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.instance_id, None, "placed again");
    assert_eq!(stored.failures, 0, "no failure counted");
}

/// Decision note 53: an assignment the master never sent is let go at once.
#[tokio::test]
async fn a_trigger_assignment_never_sent_is_let_go_at_once() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    core.arrivals().trigger_unsent(
        &WorkerId::new("w1"),
        &TriggerInstanceId::new(&assign.instance_id),
    );
    core.triggers().release_due(later(2)).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());
}

/// Decision note 53: a stopping run whose worker handled its cancel is let go the trigger's cancel
/// grace after the master heard so, not a grace and a lease after its stop.
#[tokio::test]
async fn a_stopping_run_whose_cancel_was_handled_is_let_go_a_grace_after() {
    use crate::core::stream_read::TriggerMessage;
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, true, later(3)).await.unwrap();
    let out = core.tick(later(3)).await.unwrap();
    assert!(
        out.iter()
            .any(|o| matches!(message(o), master_message::Message::CancelTrigger(_))),
        "{out:?}"
    );
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream(&WorkerId::new("w1"));
    arrivals.trigger_sent(
        (&WorkerId::new("w1"), stream),
        &TriggerInstanceId::new(&assign.instance_id),
        TriggerMessage::Cancel,
        (7, later(0)),
    );
    arrivals.processed(&WorkerId::new("w1"), stream, 6, (core.steady)(later(4)));
    core.triggers().release_due(later(4)).await.unwrap();
    assert_eq!(
        core.db.trigger_holds().await.unwrap().len(),
        1,
        "not handled yet"
    );
    arrivals.processed(&WorkerId::new("w1"), stream, 7, (core.steady)(later(5)));
    // Still listed: let go anyway a grace after (B279).
    arrivals.trigger_report(
        (&WorkerId::new("w1"), stream),
        7,
        std::slice::from_ref(&assign.instance_id),
    );
    let grace = core.settings.dispatch.trigger_cancel_grace;
    core.triggers()
        .release_due(later(5) + grace - Duration::from_millis(1))
        .await
        .unwrap();
    assert_eq!(
        core.db.trigger_holds().await.unwrap().len(),
        1,
        "within its grace"
    );
    core.triggers().release_due(later(5) + grace).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());
}

/// Decision note 53: what an earlier stream said counts for nothing on the next: the new stream's
/// report, leaving out a run whose messages went out on the old one, settles nothing.
#[tokio::test]
async fn an_earlier_streams_trigger_facts_settle_nothing_on_the_next() {
    use crate::core::stream_read::TriggerMessage;
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let arrivals = core.arrivals();
    let old = arrivals.new_stream(&WorkerId::new("w1"));
    arrivals.trigger_sent(
        (&WorkerId::new("w1"), old),
        &TriggerInstanceId::new(&assign.instance_id),
        TriggerMessage::Assign,
        (3, later(0)),
    );
    let new = arrivals.new_stream(&WorkerId::new("w1"));
    arrivals.processed(&WorkerId::new("w1"), new, 5, (core.steady)(later(2)));
    arrivals.trigger_report((&WorkerId::new("w1"), new), 5, &[]);
    core.triggers().release_due(later(2)).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap().len(), 1);
}

/// Codex's review of decision note 53: a stream's facts speak only for its own process. A cancel
/// of an older process's run delivered to its worker's new process, handled there and left out of
/// its report, lets nothing go: the older process may still run it.
#[tokio::test]
async fn a_new_process_streams_word_doesnt_settle_an_older_process_run() {
    use crate::core::stream_read::TriggerMessage;
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, true, later(3)).await.unwrap();
    core.tick(later(3)).await.unwrap();
    core.disconnected(&WorkerId::new("w1"), later(4))
        .await
        .unwrap();
    core.register(&register("w1", "i2", vec![]), later(4))
        .await
        .unwrap();
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream(&WorkerId::new("w1"));
    arrivals.trigger_sent(
        (&WorkerId::new("w1"), stream),
        &TriggerInstanceId::new(&assign.instance_id),
        TriggerMessage::Cancel,
        (2, later(0)),
    );
    arrivals.processed(&WorkerId::new("w1"), stream, 2, (core.steady)(later(5)));
    arrivals.trigger_report((&WorkerId::new("w1"), stream), 2, &[]);
    let grace = core.settings.dispatch.trigger_cancel_grace;
    core.triggers().release_due(later(6) + grace).await.unwrap();
    assert_eq!(
        core.db.trigger_holds().await.unwrap().len(),
        1,
        "the older process's run waits its hold"
    );
}

/// Codex's review of decision note 53: a run whose stop arrived and waits to be handled is let go
/// by no branch of the release rule, its cancel's grace past or its hold: the stop's strike, or
/// its call done, would be lost.
#[tokio::test]
async fn a_run_whose_stop_waits_to_be_handled_is_not_let_go() {
    use crate::core::stream_read::TriggerMessage;
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, true, later(3)).await.unwrap();
    core.tick(later(3)).await.unwrap();
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream(&WorkerId::new("w1"));
    arrivals.trigger_sent(
        (&WorkerId::new("w1"), stream),
        &TriggerInstanceId::new(&assign.instance_id),
        TriggerMessage::Cancel,
        (2, later(0)),
    );
    arrivals.processed(&WorkerId::new("w1"), stream, 2, (core.steady)(later(4)));
    arrivals.trigger_stop_arrived(
        (&WorkerId::new("w1"), stream),
        &TriggerInstanceId::new(&assign.instance_id),
    );
    let hold = core.settings.dispatch.trigger_cancel_grace + core.settings.dispatch.lease_timeout;
    core.triggers()
        .release_due(later(4) + hold + hold)
        .await
        .unwrap();
    assert_eq!(
        core.db.trigger_holds().await.unwrap().len(),
        1,
        "its stop waits"
    );
    arrivals.trigger_stops_handled(
        (&WorkerId::new("w1"), stream),
        std::slice::from_ref(&TriggerInstanceId::new(&assign.instance_id)),
    );
    core.triggers()
        .release_due(later(4) + hold + hold)
        .await
        .unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new());
}

/// Codex's second review of decision note 53, the user's A: a stop on its way when the release
/// rule let its run go still counts, once, from the process the run was given to; a second copy
/// counts nothing.
#[tokio::test]
async fn a_stop_arriving_after_its_run_was_let_go_counts_once() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, true, later(3)).await.unwrap();
    core.tick(later(3)).await.unwrap();
    let hold = core.settings.dispatch.trigger_cancel_grace + core.settings.dispatch.lease_timeout;
    core.triggers().release_due(later(3) + hold).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new(), "let go");
    let struck = || {
        worker_message::Message::TriggerStopped(pb::TriggerStopped {
            dag_id: assign.dag_id.clone(),
            instance_id: assign.instance_id.clone(),
            struck: true,
            ..pb::TriggerStopped::default()
        })
    };
    let strikes = async |core: &MasterCore| {
        core.db
            .wait_step_strikes(&DagId::new("sync").unwrap(), &TaskId::new("found").unwrap())
            .await
            .unwrap()
            .map_or(0, |s| s.strikes)
    };
    let at = later(3) + hold + Duration::from_secs(1);
    core.handle_in_round(&WorkerId::new("w1"), struck(), at)
        .await
        .unwrap();
    assert_eq!(strikes(&core).await, 1, "counted though let go");
    core.handle_in_round(&WorkerId::new("w1"), struck(), at)
        .await
        .unwrap();
    assert_eq!(strikes(&core).await, 1, "once");
}

/// B371's rule for the release rule too (agy's review): a running trigger let go on its worker's
/// silence, its session standing, could still be answered, going on beside the run placed next.
#[tokio::test]
async fn a_trigger_let_go_on_silence_has_its_workers_session_ended_first() {
    let (mut core, _) = Box::pin(with_trigger()).await;
    let w1 = WorkerId::new("w1");
    let (sender, mut sent) = tokio::sync::mpsc::channel(1);
    let session = std::sync::Arc::new(crate::session::Session::new(&w1, 1, sender));
    core.sessions_mut().install(&session).unwrap();
    let hold = core.settings.dispatch.trigger_cancel_grace + core.settings.dispatch.lease_timeout;
    let due = 1 + i64::try_from(hold.as_secs()).unwrap();
    core.triggers().release_due(later(due - 1)).await.unwrap();
    assert!(core.sessions().is_current(&session), "not yet");
    core.triggers().release_due(later(due)).await.unwrap();
    assert!(!core.sessions().is_current(&session));
    assert!(!core.is_live(&w1));
    assert!(sent.recv().await.unwrap().is_err(), "told to connect again");
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new(), "let go");
}

/// agy's review of B371's fix: of a worker's triggers due together, heard as its session went, only
/// the first was kept; its session gone, the others were let go unread.
#[tokio::test]
async fn every_trigger_of_a_worker_heard_as_its_session_goes_is_kept() {
    let (mut core, _) = Box::pin(with_trigger()).await;
    let w1 = WorkerId::new("w1");
    let hold = core.db.trigger_holds().await.unwrap().remove(0);
    let grace = core.settings.dispatch.trigger_cancel_grace + core.settings.dispatch.lease_timeout;
    let due = 1 + i64::try_from(grace.as_secs()).unwrap();
    core.arrivals().arrived(&w1, later(due));
    let word = crate::core::stream_read::TriggerWord::Unsettled;
    for which in ["the first", "the next"] {
        let heard = core
            .triggers()
            .heard_as_unanswered(&hold, word, later(due))
            .await;
        assert!(heard.unwrap().is_break(), "{which} is kept");
        assert!(!core.is_live(&w1));
    }
}

/// agy's third review of B371's fix: heard as its session goes, in a report leaving the run out,
/// the run is let go on that word, not on the silence it was found due on.
#[tokio::test]
async fn a_trigger_left_out_of_the_last_report_is_let_go_on_it() {
    use crate::core::stream_read::{TriggerMessage, TriggerWord};
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let w1 = WorkerId::new("w1");
    let hold = core.db.trigger_holds().await.unwrap().remove(0);
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream(&w1);
    let instance = TriggerInstanceId::new(&assign.instance_id);
    arrivals.trigger_sent(
        (&w1, stream),
        &instance,
        TriggerMessage::Assign,
        (2, later(1)),
    );
    let report = pb::WorkerMessage {
        message: Some(worker_message::Message::Heartbeat(pb::Heartbeat::default())),
        clock: Some(pb::WorkerClock {
            handled_sequence: 2,
            ..pb::WorkerClock::default()
        }),
    };
    arrivals.message_read((&w1, stream), &report, later(66));
    let word = core
        .triggers()
        .heard_as_unanswered(&hold, TriggerWord::Unsettled, later(66))
        .await
        .unwrap();
    assert_eq!(word, std::ops::ControlFlow::Continue(TriggerWord::NotThere));
}

/// The user's A1 after Codex's second review of decision note 53: a `wait_for` call let go on
/// time (told to stop, its cancel handled, its grace past) doesn't hand its run to a new call in
/// the same pass; its stop, on its way with the call done, passes the run first, and the next
/// call gets the next run, not the same one again.
#[tokio::test]
async fn a_wait_for_call_let_go_on_time_waits_for_its_late_done_before_its_run_is_handed_again() {
    use crate::core::stream_read::TriggerMessage;
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(3)).await;
    let second = orders_succeeded(&core, ts("2026-10-22T00:00:00Z"), later(4)).await;
    let assign = assign_of(&core.tick(later(5)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&assign), first);
    // Told to stop (as for new code, the trigger still on), its cancel handled at 7 s.
    let record = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    core.triggers()
        .stop_trigger(
            &record,
            crate::core::triggers::Keep::Stop,
            later(6),
            &mut Vec::new(),
        )
        .await
        .unwrap();
    core.triggers().sync_triggers().await;
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream(&WorkerId::new("w1"));
    arrivals.trigger_sent(
        (&WorkerId::new("w1"), stream),
        &TriggerInstanceId::new(&assign.instance_id),
        TriggerMessage::Cancel,
        (2, later(0)),
    );
    arrivals.processed(&WorkerId::new("w1"), stream, 2, (core.steady)(later(7)));
    let grace = i64::try_from(core.settings.dispatch.trigger_cancel_grace.as_secs()).unwrap();
    let past = 7 + grace;
    assert!(
        assign_of(&core.tick(later(past)).await.unwrap()).is_none(),
        "its run not handed again at once"
    );
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new(), "let go");
    // Its done arrives late: the run passed, the next call gets the next one.
    core.handle_in_round(&WorkerId::new("w1"), returned(&assign), later(past + 1))
        .await
        .unwrap();
    let beat = i64::try_from(core.settings.heartbeat_interval.as_secs()).unwrap();
    let next = assign_of(&core.tick(later(past + beat + 1)).await.unwrap())
        .expect("called again after the wait");
    assert_eq!(handed_run(&next), second, "not the run it finished");
}

/// agy's review of decision note 53: a late call done passes only the run that call was handed,
/// never a later one its DAG's trigger now waits on (it was passed unhandled, lost for good).
#[tokio::test]
async fn a_late_call_done_passes_only_the_run_that_call_was_handed() {
    use crate::core::stream_read::TriggerMessage;
    let mut core = Box::pin(with_waiting_trigger(None)).await;
    let first = orders_succeeded(&core, ts("2026-10-21T00:00:00Z"), later(3)).await;
    let second = orders_succeeded(&core, ts("2026-10-22T00:00:00Z"), later(4)).await;
    let assign = assign_of(&core.tick(later(5)).await.unwrap()).unwrap();
    assert_eq!(handed_run(&assign), first);
    let record = core
        .db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    core.triggers()
        .stop_trigger(
            &record,
            crate::core::triggers::Keep::Stop,
            later(6),
            &mut Vec::new(),
        )
        .await
        .unwrap();
    core.triggers().sync_triggers().await;
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream(&WorkerId::new("w1"));
    arrivals.trigger_sent(
        (&WorkerId::new("w1"), stream),
        &TriggerInstanceId::new(&assign.instance_id),
        TriggerMessage::Cancel,
        (2, later(0)),
    );
    arrivals.processed(&WorkerId::new("w1"), stream, 2, (core.steady)(later(7)));
    let grace = i64::try_from(core.settings.dispatch.trigger_cancel_grace.as_secs()).unwrap();
    core.triggers().release_due(later(7 + grace)).await.unwrap();
    assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new(), "let go");
    // Meanwhile the trigger moved on: it now waits on `second`.
    let moved = schedr_db::run_of::HandedItem {
        item: run_item(&second),
        at: later(8),
    };
    core.db
        .hand_trigger_item(&DagId::new("sync").unwrap(), &moved)
        .await
        .unwrap();
    core.handle_in_round(&WorkerId::new("w1"), returned(&assign), later(8 + grace))
        .await
        .unwrap();
    let handed = core
        .db
        .trigger_item_handed(&DagId::new("sync").unwrap())
        .await
        .unwrap();
    assert_eq!(
        handed.map(|h| h.item),
        Some(run_item(&second)),
        "the late done passed a run its call wasn't handed"
    );
}

/// agy's review of decision note 53: a late stop counts only from the process its run was given:
/// one from the worker's next process counts nothing, and leaves the run's mark for its own.
#[tokio::test]
async fn a_late_stop_from_another_process_counts_nothing() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, true, later(3)).await.unwrap();
    core.tick(later(3)).await.unwrap();
    let hold = core.settings.dispatch.trigger_cancel_grace + core.settings.dispatch.lease_timeout;
    core.triggers().release_due(later(3) + hold).await.unwrap();
    core.disconnected(&WorkerId::new("w1"), later(3) + hold)
        .await
        .unwrap();
    core.register(&register("w1", "i2", vec![]), later(3) + hold)
        .await
        .unwrap();
    let struck = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        struck: true,
        ..pb::TriggerStopped::default()
    });
    let at = later(3) + hold + Duration::from_secs(1);
    core.handle_in_round(&WorkerId::new("w1"), struck, at)
        .await
        .unwrap();
    let strikes = core
        .db
        .wait_step_strikes(&DagId::new("sync").unwrap(), &TaskId::new("found").unwrap())
        .await
        .unwrap()
        .map_or(0, |s| s.strikes);
    assert_eq!(strikes, 0, "another process's word");
    assert!(
        core.db
            .take_let_go(
                &TriggerInstanceId::new(&assign.instance_id),
                (&WorkerId::new("w1"), "i1")
            )
            .await
            .unwrap()
            .is_some(),
        "its own process's word still counts"
    );
}

/// agy's review of decision note 53: the release step prunes the stream's facts of runs no longer
/// held, even with none held at all, so a finished trigger's never wakes the loop again.
#[tokio::test]
async fn the_release_step_prunes_facts_of_runs_no_longer_held() {
    use crate::core::stream_read::TriggerMessage;
    let mut core = core().await;
    let arrivals = core.arrivals();
    let stream = arrivals.new_stream(&WorkerId::new("w1"));
    arrivals.trigger_sent(
        (&WorkerId::new("w1"), stream),
        &TriggerInstanceId::new("gone"),
        TriggerMessage::Assign,
        (3, later(0)),
    );
    assert!(arrivals.has_trigger_facts());
    core.triggers().release_due(later(1)).await.unwrap();
    assert!(!arrivals.has_trigger_facts());
    arrivals.trigger_report((&WorkerId::new("w1"), stream), 9, &[]);
    assert!(
        !arrivals.take_trigger_news(),
        "an idle heartbeat wakes nothing"
    );
}

/// B308: a running run let go on time (its process silent for a hold) whose stop arrives after
/// counts what it ended with, as its own stop would have, while no new call has started: a
/// failure is counted (its backoff with it), a generator's return stops the trigger.
#[tokio::test]
async fn a_running_runs_late_stop_counts_its_failure_or_return() {
    for kind in ["boom", "trigger_returned"] {
        let (mut core, assign) = Box::pin(with_trigger()).await;
        // Its worker gone silent: no new call can be placed (it's the only worker).
        core.disconnected(&WorkerId::new("w1"), later(2))
            .await
            .unwrap();
        let hold =
            core.settings.dispatch.trigger_cancel_grace + core.settings.dispatch.lease_timeout;
        core.triggers()
            .release_due(later(2) + hold + hold)
            .await
            .unwrap();
        assert_eq!(core.db.trigger_holds().await.unwrap(), Vec::new(), "let go");
        core.register(&register("w1", "i1", vec![]), later(200))
            .await
            .unwrap();
        let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
            dag_id: assign.dag_id.clone(),
            instance_id: assign.instance_id.clone(),
            error_kind: kind.to_owned(),
            ..pb::TriggerStopped::default()
        });
        core.handle_in_round(&WorkerId::new("w1"), stopped, later(201))
            .await
            .unwrap();
        let record = core
            .db
            .trigger(&DagId::new("sync").unwrap())
            .await
            .unwrap()
            .unwrap();
        if kind == "trigger_returned" {
            assert_eq!(
                record.stopped_why.as_deref(),
                Some(schedr_db::triggers::STOPPED_RETURNED),
                "its return stops the trigger"
            );
        } else {
            assert_eq!(record.failures, 1, "its failure counted");
            assert!(record.not_before.is_some(), "with its backoff");
        }
    }
}

/// `parcels/depots/uses`: a DAG triggered by a depot's reader starts a run per Parcel, the
/// Parcel held for its run as the run is created; none twice.
#[tokio::test]
async fn a_dag_started_by_parcels_starts_a_run_per_parcel_held_for_it() {
    let mut core = with_dag_of(&parcels_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    let first = "0193a000-0000-7000-8000-000000000001";
    let second = "0193a000-0000-7000-8000-000000000002";
    parcel_arrives(&core, first, later(2)).await;
    parcel_arrives(&core, second, later(2)).await;
    core.tick(later(3)).await.unwrap();
    core.tick(later(4)).await.unwrap();
    let runs = sync_runs(&core).await;
    assert_eq!(runs.len(), 2, "{runs:?}");
    let schedr_db::database::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!()
    };
    let held: Vec<(String, String)> =
        sqlx::query_as("SELECT c.parcel_id, c.held_by FROM parcel_copies c ORDER BY c.parcel_id")
            .fetch_all(pool)
            .await
            .unwrap();
    let run_ids: std::collections::BTreeSet<schedr_model::RunId> = core
        .db
        .dag_runs(&sync, None, 50)
        .await
        .unwrap()
        .into_iter()
        .map(|run| run.id)
        .collect();
    assert_eq!(held.len(), 2);
    assert!(
        held.iter().all(|(_, by)| run_ids.contains(by.as_str())),
        "{held:?} {run_ids:?}"
    );
    core.tick(later(5)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 2, "none twice");
}

/// agy's review of M5.5d2: a Parcels trigger's run that fails gives its Parcel back unread, and
/// the next pass starts another run for it (a take of its own: `<Parcel>#1`), the trigger going
/// on for the other Parcels.
#[tokio::test]
async fn a_parcel_whose_run_failed_starts_another_run() {
    let mut core = with_dag_of(&parcels_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    let first = "0193a000-0000-7000-8000-000000000001";
    parcel_arrives(&core, first, later(2)).await;
    core.tick(later(3)).await.unwrap();
    let runs = core.db.dag_runs(&sync, None, 50).await.unwrap();
    assert_eq!(runs.len(), 1);
    let db = core.db.clone();
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query("UPDATE runs SET state = 'failed' WHERE id = $1")
        .bind(&runs[0].id)
        .execute(pool)
        .await
        .unwrap();
    let second = "0193a000-0000-7000-8000-000000000002";
    parcel_arrives(&core, second, later(4)).await;
    core.tick(later(5)).await.unwrap();
    core.tick(later(6)).await.unwrap();
    let runs = core.db.dag_runs(&sync, None, 50).await.unwrap();
    assert_eq!(
        runs.len(),
        3,
        "the returned Parcel's second run, and the new one's"
    );
    let keys: std::collections::BTreeSet<String> =
        sqlx::query_scalar("SELECT key FROM events WHERE dag_id = 'sync'")
            .fetch_all(pool)
            .await
            .unwrap()
            .into_iter()
            .collect();
    assert!(
        keys.contains(&format!("acme-us/prod-us/{first}#1")),
        "{keys:?}"
    );
}

/// agy's second review of M5.5d2: a Parcels trigger's `in_reply_to` written upper case (a DAG
/// JSON not from Python) still matches the Parcel, stored canonical, on SQLite.
#[tokio::test]
async fn a_parcels_triggers_in_reply_to_matches_whatever_its_case() {
    use schedr_db::parcels::{Deadlines, Delivered, Incoming};
    let refers = "0193a000-0000-7000-8000-0000000000ff";
    let mut file = serde_json::to_value(parcels_file()).unwrap();
    file["dags"][0]["depots"][0]["reader"]["in_reply_to"] =
        json!({"literal": refers.to_uppercase()});
    let mut core = with_dag_of(&serde_json::from_value(file).unwrap()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    let data = json!({"n": 1});
    let item = Delivered {
        id: "0193a000-0000-7000-8000-000000000001",
        what: Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
        federation: "acme-us",
        sender: "prod-us",
        own: false,
        key: None,
        in_reply_to: Some(refers),
        deadline: later(2)
            .checked_add(jiff::SignedDuration::from_hours(24))
            .unwrap(),
    };
    let limits = Deadlines {
        skew: jiff::SignedDuration::from_hours(1),
        longest_wait: jiff::SignedDuration::from_hours(24 * 7),
    };
    core.db
        .receive_parcels(
            &[item],
            later(2),
            std::num::NonZeroU64::new(10).unwrap(),
            limits,
        )
        .await
        .unwrap();
    core.tick(later(3)).await.unwrap();
    core.tick(later(4)).await.unwrap();
    assert_eq!(sync_runs(&core).await.len(), 1);
}

/// Decision 557: a task refuses a Parcel its run holds through its worker, its job away from the
/// core's lock; one the run doesn't hold, a reason over the limit and a wrong body are told so.
#[tokio::test]
async fn a_task_refuses_the_parcel_its_run_holds() {
    let mut core = with_dag_of(&parcels_file()).await;
    let sync = DagId::new("sync").unwrap();
    core.db.set_paused_at(&sync, false, later(1)).await.unwrap();
    let held = "0193a000-0000-7000-8000-000000000001";
    parcel_arrives(&core, held, later(2)).await;
    let mut out = core.tick(later(3)).await.unwrap();
    out.extend(core.tick(later(4)).await.unwrap());
    let attempt = out
        .iter()
        .find_map(|sent| match message(sent) {
            master_message::Message::AssignTask(assign) => Some(assign.attempt_id.clone()),
            _ => None,
        })
        .expect("its run's task assigned");
    let mut refuse = async |body: serde_json::Value| {
        let call = pb::ApiCall {
            attempt_id: attempt.clone(),
            method: "POST".to_owned(),
            path: "/api/v1/parcels/refusals".to_owned(),
            body_json: serde_json::to_vec(&body).unwrap(),
            ..pb::ApiCall::default()
        };
        let w1 = WorkerId::new("w1");
        let answered = core.api_call(&w1, call, later(5)).await.unwrap();
        let master_message::Message::ApiAnswer(answer) = message(&answered[0]) else {
            panic!("{answered:?}")
        };
        let said = String::from_utf8(answer.body_json.clone()).unwrap();
        (answer.status, said)
    };
    let another = "0193a000-0000-7000-8000-000000000009";
    for (body, status, why) in [
        (
            json!({"id": another, "reason": "no"}),
            404,
            "holds no Parcel",
        ),
        (json!({"id": held, "reason": " "}), 400, "reason: say why"),
        (
            json!({"id": held, "reason": "x".repeat(201)}),
            400,
            "at most 200",
        ),
        (json!({"id": held, "reason": "a\nb"}), 400, "printable"),
        (json!({"id": "x", "reason": "no"}), 400, "not a Parcel's ID"),
        (json!({"id": held}), 400, "the body is"),
        (
            json!({"id": held, "reason": "no", "why": 1}),
            400,
            "the body is",
        ),
        (
            json!({"id": held, "reason": "no", "sender": "a/b"}),
            404,
            "holds no",
        ),
        (
            json!({"id": held, "reason": "no such customer", "sender": null}),
            200,
            "refused",
        ),
    ] {
        let (got, said) = refuse(body.clone()).await;
        assert_eq!(got, status, "{body}: {said}");
        assert!(said.contains(why), "{body}: {said}");
    }
    let schedr_db::database::Pool::Sqlite(pool) = core.db.pool() else {
        unreachable!()
    };
    let marked: (String, String) = sqlx::query_as("SELECT state, refusal FROM parcel_copies")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(marked, ("held".to_owned(), "no such customer".to_owned()));
}
