//! Tests of the round.

use pretty_assertions::assert_eq;
use schedr_model::{AttemptId, WorkerId};

use super::*;
use crate::service::round::SlowParts;

#[tokio::test]
async fn restoring_counts_from_the_hubs_clock() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let hub = Hub::with_clock(MasterCore::new(db, Settings::default()), || {
        "2026-10-22T08:00:00Z".parse().unwrap()
    });
    assert_eq!(hub.restore().await.unwrap(), 0);
}

#[tokio::test]
async fn a_command_whose_decision_couldnt_be_stored_is_not_applied_again() {
    // B7: applying a command and recording its decision were separate writes; when the second
    // failed, the command stayed pending and the next round applied it again.
    let (hub, db, mut client) = connected().await;
    let (_to_master, _stream) = parsed_worker(&mut client).await;
    db.insert_command(&trigger_sync(), "anna", fixed_now())
        .await
        .unwrap();
    break_db(&db, "UPDATE OF status ON commands").await;
    assert!(hub.tick().await.is_err(), "the round should fail");
    heal(&db).await;
    hub.tick().await.unwrap();
    assert_eq!(count_runs(&db).await, 1, "the trigger was applied twice");
}

#[tokio::test]
async fn a_cancel_reaches_the_worker_when_a_later_step_of_its_round_fails() {
    // B7: a round that failed after applying a cancel dropped the `CancelAttempt` it had
    // built; the cancel was decided, so it was sent again only when the worker reconnected.
    let (hub, db, mut client) = connected().await;
    let (to_master, mut stream) = parsed_worker(&mut client).await;
    db.insert_command(&trigger_sync(), "anna", fixed_now())
        .await
        .unwrap();
    hub.tick().await.unwrap();
    let master_message::Message::AssignTask(assign) = next(&mut stream).await else {
        panic!("expected AssignTask")
    };
    to_master
        .send(wrap(worker_message::Message::Started(pb::Started {
            attempt_id: assign.attempt_id.clone(),
            start_method: pb::StartMethod::Spawn.into(),
            ..pb::Started::default()
        })))
        .await
        .unwrap();
    for _ in 0..100 {
        if db
            .attempt(&AttemptId::new(&assign.attempt_id))
            .await
            .unwrap()
            .unwrap()
            .started
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let run_id = db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap()
        .run_id;
    // The task is cancelled; a command after it fails, and the round with it.
    let cancel = schedr_model::commands::Command::CancelTask {
        run_id,
        task_id: schedr_model::TaskId::new("extract").unwrap(),
        map_index: None,
    };
    db.insert_command(&cancel, "anna", fixed_now())
        .await
        .unwrap();
    db.insert_command(&trigger_sync(), "anna", fixed_now())
        .await
        .unwrap();
    break_db(&db, "INSERT ON runs").await;
    assert!(hub.tick().await.is_err(), "the round should fail");
    heal(&db).await;
    hub.tick().await.unwrap();
    // The worker stays connected all along: the cancel must still reach it.
    let cancelled = tokio::time::timeout(Duration::from_secs(2), async {
        while let Ok(Some(message)) = stream.message().await {
            if let Some(master_message::Message::CancelAttempt(cancel)) = message.message {
                return cancel.attempt_id;
            }
        }
        String::new()
    })
    .await;
    assert_eq!(
        cancelled.ok(),
        Some(assign.attempt_id),
        "the cancel never reached the worker"
    );
}

#[tokio::test]
async fn a_command_applied_before_its_decision_failed_is_decided_applied_on_the_repeat() {
    // B7: a repeat after a failed decision found its own work done and rejected the command
    // ("isn't drained" for a resume that had resumed the worker).
    let (hub, db, mut client) = connected().await;
    let (_to_master, _stream) = parsed_worker(&mut client).await;
    let drain = schedr_model::commands::Command::DrainWorker {
        worker_id: WorkerId::new("w1".to_owned()),
    };
    db.insert_command(&drain, "anna", fixed_now())
        .await
        .unwrap();
    hub.tick().await.unwrap();
    let resume = schedr_model::commands::Command::ResumeWorker {
        worker_id: WorkerId::new("w1".to_owned()),
    };
    let id = db
        .insert_command(&resume, "anna", fixed_now())
        .await
        .unwrap();
    break_db(&db, "UPDATE OF status ON commands").await;
    assert!(hub.tick().await.is_err(), "the round should fail");
    heal(&db).await;
    hub.tick().await.unwrap();
    let decided = db.command(&id).await.unwrap().unwrap();
    assert_eq!(
        (decided.status, decided.reason),
        (schedr_model::commands::CommandStatus::Applied, None)
    );
}

#[tokio::test]
async fn a_rounds_commands_each_take_the_lock_so_others_get_in_between() {
    // Decision 483: the round takes the master's lock for each command on its own, so whoever
    // waits for it (a worker's turn; here the test) gets in between two commands.
    let (hub, db, _client) = connected().await;
    let unknown = |dag: &str| schedr_model::commands::Command::TriggerRun {
        event: None,
        params: None,
        dag_id: DagId::new(dag).unwrap(),
        planned_for: None,
    };
    for dag in ["first", "second"] {
        db.insert_command(&unknown(dag), "anna", fixed_now())
            .await
            .unwrap();
    }
    let core = hub.core();
    let busy = core.lock().await;
    let round = tokio::spawn({
        let hub = hub.clone();
        async move { hub.tick().await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let pending = async || db.pending_commands(10).await.unwrap().len();
    drop(busy);
    // Next in line after the round's reading of its commands: neither applied yet.
    let between = core.lock().await;
    assert_eq!(pending().await, 2);
    drop(between);
    // After its first command: one decided, the other still waiting for the lock.
    let between = core.lock().await;
    assert_eq!(pending().await, 1);
    drop(between);
    round.await.unwrap().unwrap();
    assert_eq!(pending().await, 0);
}

#[tokio::test]
async fn a_read_before_the_lock_that_fails_doesnt_stop_the_round() {
    // Codex's review of M5.2c: a queued message the round's read before the lock fails on (here
    // an attempt's row that can't be read; on Postgres a malformed ID) must not fail every
    // round with the message left queued: it is handled under the lock, the worker's stream
    // ended over it, and the queue moves on.
    let (hub, db, mut client) = connected().await;
    let (_to_master, _stream, assign) = assigned_one(&hub, &db, &mut client).await;
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("expected SQLite")
    };
    let mut connection = pool.acquire().await.unwrap();
    for statement in [
        "PRAGMA ignore_check_constraints = ON",
        "UPDATE attempts SET status = 'bogus' WHERE id = ?",
        "PRAGMA ignore_check_constraints = OFF",
    ] {
        sqlx::query(statement)
            .bind(&assign.attempt_id)
            .execute(&mut *connection)
            .await
            .unwrap();
    }
    drop(connection);
    let outbound = hub.sessions.current(&WorkerId::new("w1")).unwrap();
    hub.queue_results(
        &WorkerId::new("w1"),
        &outbound,
        &mut vec![of_round(finished_msg(&assign.attempt_id))],
    );
    Box::pin(hub.round_results((hub.clock)())).await.unwrap();
    assert!(hub.queued_results().is_empty(), "the queue moved on");
}

#[tokio::test]
async fn a_run_created_in_a_round_is_assigned_by_the_round_it_wakes_not_the_next_tick() {
    // M5.2b: the round's probe is taken once. Its commands part creates the run, after which
    // the prepare and assign parts' reads are skipped on that probe; the round notes it and
    // the loop runs another (and that one another) after the round gap, not a tick later.
    let (hub, db, mut client) = connected().await;
    let (_to_master, mut stream) = parsed_worker(&mut client).await;
    db.insert_command(&trigger_sync(), "anna", fixed_now())
        .await
        .unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let started = std::time::Instant::now();
    let running = tokio::spawn({
        let hub = hub.clone();
        async move {
            hub.run(Duration::from_mins(10), None, async {
                let _ = stopped.await;
            })
            .await;
        }
    });
    let master_message::Message::AssignTask(assign) = next(&mut stream).await else {
        panic!("expected AssignTask")
    };
    assert_eq!(assign.task_id, "extract");
    // Rounds a few gaps apart, not ten minutes.
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    let _ = stop.send(());
    running.await.unwrap();
}

#[tokio::test]
async fn idle_rounds_settle_writing_nothing_and_asking_for_no_follow_up() {
    // Decision 502: any write ending after a round's probe makes a read it skipped wake
    // another round. A round that wrote for itself while idle would so run every round gap
    // for ever (Codex's review found one in the scheduler); a heartbeat between rounds costs
    // nothing, the next round's probe being taken after it.
    let (hub, db, mut client) = connected().await;
    let (_to_master, _stream) = parsed_worker(&mut client).await;
    let mut settled = false;
    for _ in 0..10 {
        if !hub.round(Duration::ZERO, SlowParts::Run).await.unwrap() {
            settled = true;
            break;
        }
    }
    assert!(settled, "the first rounds never settled");
    for n in 0..3 {
        let writes = db.writes_ended();
        assert!(
            !hub.round(Duration::ZERO, SlowParts::Run).await.unwrap(),
            "idle round {n} asked for another"
        );
        assert_eq!(db.writes_ended(), writes, "idle round {n} wrote");
        db.worker_seen(&WorkerId::new("w1"), fixed_now())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_finished_task_starts_its_downstream_at_once_not_at_the_next_tick() {
    let (hub, db, mut client) = connected().await;
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::AssignParse(_)
    ));
    // `extract` then `load`.
    let mut result = parse_result();
    let tasks: Vec<_> = ["extract", "load"]
        .map(|id| {
            json!({
                "id": id, "kind": "python",
                "settings": {
                    "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                    "queue": "default", "max_output_size": 1_048_576
                },
                "output_type": {"type": "none"}
            })
        })
        .into();
    let file: ParsedFile = serde_json::from_value(json!({
        "path": "sync.py",
        "dags": [{
            "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "sync.py"},
            "trigger": {"kind": "none"}, "initial_since": null, "max_active_runs": 1,
            "tasks": tasks,
            "edges": [{"from": "extract", "to": "load", "kind": "order"}]
        }],
        "error": null
    }))
    .unwrap();
    result.files = vec![parsed_file_to_proto(&file)];
    upload(&mut client, result).await.unwrap();
    db.insert_command(&trigger_sync(), "anna", fixed_now())
        .await
        .unwrap();
    // Rounds a minute apart: the first one at once triggers the run and dispatches `extract`.
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn({
        let hub = hub.clone();
        async move {
            hub.run(Duration::from_mins(1), None, async {
                let _ = stopped.await;
            })
            .await;
        }
    });
    let master_message::Message::AssignTask(extract) = next(&mut stream).await else {
        panic!("expected AssignTask")
    };
    assert_eq!(extract.task_id, "extract");
    for message in [
        worker_message::Message::Started(pb::Started {
            attempt_id: extract.attempt_id.clone(),
            start_method: pb::StartMethod::Spawn.into(),
            ..pb::Started::default()
        }),
        worker_message::Message::Finished(pb::Finished {
            attempt_id: extract.attempt_id.clone(),
            status: pb::AttemptStatus::Success.into(),
            ..pb::Finished::default()
        }),
    ] {
        to_master.send(wrap(message)).await.unwrap();
    }
    let finished = std::time::Instant::now();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::FinishedAck(_)
    ));
    // Within moments (`next` waits 5 s at most), not a minute later at the next tick.
    let master_message::Message::AssignTask(load) = next(&mut stream).await else {
        panic!("expected AssignTask")
    };
    assert_eq!(load.task_id, "load");
    assert!(finished.elapsed() < Duration::from_secs(2));
    let _ = stop.send(());
    running.await.unwrap();
}

#[tokio::test]
async fn a_stop_doesnt_wait_for_the_gap_after_a_round() {
    let settings = Settings {
        timings: crate::core::MasterTimings {
            task_round_gap: Duration::from_mins(1),
            ..crate::core::MasterTimings::default()
        },
        ..Settings::default()
    };
    let db = Database::connect("sqlite::memory:").await.unwrap();
    let (hub, _db, mut client) = connected_on_with(db, fixed_now, &settings).await;
    let (to_master, outbound) = mpsc::channel(64);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn({
        let hub = hub.clone();
        async move {
            hub.run(Duration::from_mins(10), None, async {
                let _ = stopped.await;
            })
            .await;
        }
    });
    // Its first round ends, then a finish asks for the next one, a minute from it.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let finished = worker_message::Message::Finished(pb::Finished {
        attempt_id: "unknown".to_owned(),
        status: pb::AttemptStatus::Success.into(),
        ..pb::Finished::default()
    });
    to_master.send(wrap(finished)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let _ = stop.send(());
    tokio::time::timeout(Duration::from_secs(10), running)
        .await
        .expect("stopped during the gap")
        .unwrap();
}

#[tokio::test]
async fn the_slow_parts_run_once_an_interval_and_commands_also_when_announced() {
    // M5.2cB4 (the user's due flags): a round the loop runs skips Commands, Expire and Rest
    // until the tick interval has passed since they ran; Commands also run once announced.
    let (hub, _db, _client) = connected().await;
    // Far longer than any round, so none falls due between them however loaded the machine
    // (B336: 300 ms, and a slow second round ran them again); zero for the last, due at once.
    let every = Duration::from_mins(10);
    let first = (part_runs(&hub, "expire"), part_runs(&hub, "rest"));
    hub.round(every, SlowParts::WhenDue).await.unwrap();
    assert_eq!(
        (part_runs(&hub, "expire"), part_runs(&hub, "rest")),
        (first.0 + 1, first.1 + 1),
        "the first round runs every part"
    );
    hub.round(every, SlowParts::WhenDue).await.unwrap();
    assert_eq!(
        part_runs(&hub, "expire"),
        first.0 + 1,
        "skipped within the interval"
    );
    let commands = part_runs(&hub, "commands");
    hub.commands_due.store(true, Ordering::SeqCst);
    hub.round(every, SlowParts::WhenDue).await.unwrap();
    assert_eq!(
        part_runs(&hub, "commands"),
        commands + 1,
        "announced: run at once"
    );
    assert_eq!(
        part_runs(&hub, "expire"),
        first.0 + 1,
        "the others still not"
    );
    hub.round(Duration::ZERO, SlowParts::WhenDue).await.unwrap();
    assert_eq!(
        part_runs(&hub, "expire"),
        first.0 + 2,
        "due again after the interval"
    );
}

#[tokio::test]
async fn a_stream_of_finishes_runs_rounds_at_most_every_task_round_gap() {
    // M5.2cB4: rounds finishes wake are paced by the task rounds' gap.
    let (hub, _db, mut client) = connected().await;
    let mut registry = prometheus_client::registry::Registry::default();
    hub.metrics.register(&mut registry);
    let (to_master, outbound) = mpsc::channel(64);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn({
        let hub = hub.clone();
        async move {
            hub.run(Duration::from_mins(1), None, async {
                let _ = stopped.await;
            })
            .await;
        }
    });
    // 30 finishes 10 ms apart (of attempts the master doesn't know: only their arrival
    // matters), over 300 ms: one round each without the gap.
    let started = std::time::Instant::now();
    for n in 0..30 {
        let finished = worker_message::Message::Finished(pb::Finished {
            attempt_id: format!("unknown-{n}"),
            status: pb::AttemptStatus::Success.into(),
            ..pb::Finished::default()
        });
        to_master.send(wrap(finished)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(TASK_ROUND_GAP * 2).await;
    let elapsed = started.elapsed();
    let _ = stop.send(());
    running.await.unwrap();
    let mut text = String::new();
    prometheus_client::encoding::text::encode(&mut text, &registry).unwrap();
    let rounds: u128 = text
        .lines()
        .find_map(|line| line.strip_prefix("master_tick_duration_seconds_count "))
        .expect("the rounds counted")
        .parse()
        .unwrap();
    // The first round at once, then at most one every TASK_ROUND_GAP (and one more at the end).
    let most = 2 + elapsed.as_millis() / TASK_ROUND_GAP.as_millis();
    assert!(rounds >= 3, "the finishes woke rounds: {rounds}");
    assert!(
        rounds <= most,
        "{rounds} rounds in {elapsed:?}, at most {most}"
    );
}
