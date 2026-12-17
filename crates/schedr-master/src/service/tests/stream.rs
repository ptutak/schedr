//! Tests of a worker's stream: opening, replacing, serving, reading and delivering.

use pretty_assertions::assert_eq;
use schedr_model::{AttemptId, TriggerInstanceId, WorkerId};

use super::*;

#[tokio::test]
async fn a_worker_registers_parses_runs_a_task_and_is_acknowledged() {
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

    upload(&mut client, parse_result()).await.unwrap();
    let trigger = schedr_model::commands::Command::TriggerRun {
        event: None,
        params: None,
        dag_id: DagId::new("sync").unwrap(),
        planned_for: None,
    };
    db.insert_command(&trigger, "anna", fixed_now())
        .await
        .unwrap();
    hub.tick().await.unwrap();
    let master_message::Message::AssignTask(assign) = next(&mut stream).await else {
        panic!("expected AssignTask")
    };

    let mut inputs = client
        .fetch_inputs(pb::FetchInputsRequest {
            attempt_id: assign.attempt_id.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    let chunk = inputs.message().await.unwrap().unwrap();
    assert_eq!(chunk.data, b"{}");

    to_master
        .send(wrap(worker_message::Message::Started(pb::Started {
            attempt_id: assign.attempt_id.clone(),
            start_method: pb::StartMethod::Spawn.into(),
            ..pb::Started::default()
        })))
        .await
        .unwrap();
    to_master
        .send(wrap(worker_message::Message::Finished(pb::Finished {
            attempt_id: assign.attempt_id.clone(),
            status: pb::AttemptStatus::Success.into(),
            ..pb::Finished::default()
        })))
        .await
        .unwrap();
    results_handled(&hub).await;
    let master_message::Message::FinishedAck(ack) = next(&mut stream).await else {
        panic!("expected FinishedAck")
    };
    assert_eq!(ack.attempt_id, assign.attempt_id);
    // M5.1a: the lock's waits and the parts are recorded where they happen; the `Started` and
    // `Finished` in the round's results part, their turn taking no lock (M5.2cB).
    let mut registry = prometheus_client::registry::Registry::with_prefix("schedr");
    hub.metrics.register(&mut registry);
    let mut scraped = String::new();
    prometheus_client::encoding::text::encode(&mut scraped, &registry).unwrap();
    for series in [
        "schedr_master_core_lock_wait_seconds_count{by=\"round\"}",
        "schedr_master_core_lock_wait_seconds_count{by=\"upload\"}",
        "schedr_master_round_part_seconds_count{part=\"results\"}",
    ] {
        let count = scraped
            .lines()
            .find_map(|line| line.strip_prefix(series))
            .and_then(|rest| rest.trim().parse::<u64>().ok());
        assert!(count.is_some_and(|n| n >= 1), "{series}\n{scraped}");
    }

    let status = client
        .fetch_inputs(pb::FetchInputsRequest {
            attempt_id: assign.attempt_id.clone(),
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::NotFound);

    drop(to_master);
    for _ in 0..100 {
        if !hub.core().lock().await.is_live(&WorkerId::new("w1")) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the worker should be disconnected when its stream ends");
}

#[tokio::test]
async fn a_stream_must_start_with_a_compatible_register() {
    let (_hub, _db, mut client) = connected().await;
    let heartbeat = wrap(worker_message::Message::Heartbeat(pb::Heartbeat::default()));
    let status = client
        .control(tokio_stream::iter(vec![heartbeat]))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    let status = client
        .control(tokio_stream::iter(Vec::<pb::WorkerMessage>::new()))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    let old = register(pb::ProtocolVersion { major: 9, minor: 0 });
    let status = client
        .control(tokio_stream::iter(vec![old]))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
}

#[tokio::test]
async fn every_message_carries_the_masters_clock_and_its_number() {
    // B225: the clock on every message names this master's timeline, master time and the
    // latest worker message heard on the stream; B240: and its own number on the stream (an
    // assignment has no start deadline).
    let (hub, db, mut client) = connected().await;
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    let clock_of = |message: &pb::MasterMessage| message.clock.expect("a clock");
    let registered = tokio::time::timeout(Duration::from_secs(5), stream.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let first = clock_of(&registered);
    assert_eq!(first.timeline, crate::clock::timeline());
    assert_eq!(first.master_ms, fixed_now().as_millisecond());
    assert_eq!(first.heard_sequence, 0);
    assert_eq!(first.wall_ms, fixed_now().as_millisecond());
    assert_eq!(first.lease_epoch, 7, "its lease's epoch (decision 444)");
    to_master
        .send(numbered(
            worker_message::Message::Heartbeat(pb::Heartbeat::default()),
            3,
            1,
        ))
        .await
        .unwrap();
    let mut parse_seen = false;
    loop {
        let message = tokio::time::timeout(Duration::from_secs(5), stream.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match &message.message {
            Some(master_message::Message::AssignParse(_)) => parse_seen = true,
            Some(master_message::Message::HeartbeatAck(_)) => {
                assert_eq!(clock_of(&message).heard_sequence, 3);
                assert_eq!(clock_of(&message).lease_epoch, 7);
                break;
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(parse_seen);
    upload(&mut client, parse_result()).await.unwrap();
    let trigger = schedr_model::commands::Command::TriggerRun {
        event: None,
        params: None,
        dag_id: DagId::new("sync").unwrap(),
        planned_for: None,
    };
    db.insert_command(&trigger, "anna", fixed_now())
        .await
        .unwrap();
    hub.tick().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(5), stream.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Some(master_message::Message::AssignTask(_)) = &message.message else {
        panic!("expected AssignTask")
    };
    assert!(
        clock_of(&message).sequence > 1,
        "numbered on its stream, after `Registered` (B240)"
    );
    assert_eq!(clock_of(&message).heard_sequence, 3);
}

#[tokio::test]
async fn a_stalled_master_doesnt_declare_a_worker_lost_whose_heartbeats_kept_arriving() {
    // B6: the lease counted from the last message the master *handled*, so heartbeats that
    // arrived while it was stuck in a slow write (its lock held) didn't count, and the round
    // waiting for the lock declared a live worker lost.
    let _clock = own_clock().await;
    let (hub, db, mut client) = connected_with(moving_now).await;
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
    // The master is stuck: something holds its lock, and a round waits for it.
    let stuck = hub.core().lock_owned().await;
    let round = tokio::spawn({
        let hub = hub.clone();
        async move { hub.tick().await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    // Meanwhile the worker's heartbeats arrive, well within the 60 s lease of each other.
    let heartbeat = || wrap(worker_message::Message::Heartbeat(pb::Heartbeat::default()));
    for at in [30, 59] {
        move_to(at);
        to_master.send(heartbeat()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // The stall ends 61 s after the worker registered; the round runs first.
    move_to(61);
    drop(stuck);
    round.await.unwrap().unwrap();
    assert!(
        hub.core().lock().await.is_live(&WorkerId::new("w1")),
        "the worker was declared lost"
    );
    let workers = db.workers().await.unwrap();
    assert_eq!(workers[0].state, schedr_model::WorkerState::Active);
}

#[tokio::test]
async fn a_heartbeat_is_answered_as_it_arrives_while_the_master_leads() {
    let (hub, _db, mut client) = connected().await;
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    let mut next = async || stream.message().await.unwrap().unwrap().message;
    while !matches!(next().await, Some(master_message::Message::Registered(_))) {}
    let heartbeat = || wrap(worker_message::Message::Heartbeat(pb::Heartbeat::default()));
    // A master stuck behind its lock still answers: busy isn't lost.
    let stuck = hub.core().lock_owned().await;
    to_master.send(heartbeat()).await.unwrap();
    loop {
        if matches!(next().await, Some(master_message::Message::HeartbeatAck(_))) {
            break;
        }
    }
    drop(stuck);
    // A paused one doesn't: another may lead, and count the worker lost.
    hub.leading.send_replace(false);
    to_master.send(heartbeat()).await.unwrap();
    let silence = tokio::time::timeout(Duration::from_millis(200), next()).await;
    assert!(silence.is_err(), "{silence:?}");
}

#[tokio::test]
async fn a_master_that_isnt_leading_refuses_a_stream_at_once() {
    // B165: a paused master (or one taken over) doesn't hold a worker's stream until it
    // leads again; the worker is told at once, to connect to the master that leads.
    let (hub, db, mut client) = connected().await;
    hub.leading.send_replace(false);
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let refused = tokio::time::timeout(
        Duration::from_secs(5),
        client.control(ReceiverStream::new(outbound)),
    )
    .await
    .expect("refused at once, not held");
    let status = refused.expect_err("a stream to a master that doesn't lead");
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    assert!(status.message().contains("isn't leading"), "{status:?}");
    assert!(
        status.message().contains("no master holds the lease"),
        "{status:?}"
    );
    // Decision 452: the master that leads is named, with when its lease runs out.
    db.create_lease_table().await.unwrap();
    db.take_lease("master-2:7", Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let status = client
        .control(ReceiverStream::new(outbound))
        .await
        .expect_err("a stream to a master that doesn't lead");
    assert!(
        status
            .message()
            .contains("the lease is held by `master-2:7` until 20"),
        "{status:?}"
    );
    // Leading again, it takes streams again.
    hub.leading.send_replace(true);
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
}

#[tokio::test]
async fn a_worker_that_left_while_a_round_held_its_registration_isnt_registered() {
    // agy's review of B297: registered all the same, it was live with no one there, and its next
    // try, in line right behind, was refused ("already has a live stream").
    let (hub, _db, mut client) = connected().await;
    let round = hub.core_for("a slow round").await;
    let (left, outbound) = mpsc::channel(16);
    left.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut leaving = client.clone();
    let first = tokio::spawn(async move { leaving.control(ReceiverStream::new(outbound)).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    first.abort();
    drop(left);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let again = tokio::spawn(async move { client.control(ReceiverStream::new(outbound)).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(round);
    let mut stream = again.await.unwrap().unwrap().into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
}

#[tokio::test]
async fn a_worker_that_gives_up_during_its_registration_can_register_again() {
    // B171: a worker giving up resets its stream, which drops the server's call. Dropped inside
    // the registration, the worker stayed live with no stream behind it, nothing to end it, and
    // each try refused ("already has a live stream"), each refusal also renewing its lease.
    let (_hub, db, mut client) = connected().await;
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("sqlite")
    };
    // The only connection: the registration stops at its first write, the worker marked live.
    let held = pool.acquire().await.unwrap();
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut giving_up = client.clone();
    let opening =
        tokio::spawn(async move { giving_up.control(ReceiverStream::new(outbound)).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!opening.is_finished());
    opening.abort();
    drop(to_master);
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(held);
    // Refused at most while the abandoned registration ends.
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut stream = loop {
        let (to_master, outbound) = mpsc::channel(16);
        to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
        match client.control(ReceiverStream::new(outbound)).await {
            Ok(response) => break response.into_inner(),
            Err(status) => {
                assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status:?}");
                assert!(
                    tokio::time::Instant::now() < until,
                    "still refused: {status:?}"
                );
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
}

#[tokio::test]
async fn a_master_paused_while_a_register_waits_for_the_lock_refuses_it() {
    // Codex's review of B165: the check came before the wait for the lock, behind a round
    // during which the master paused.
    let (hub, _db, mut client) = connected().await;
    let round = hub.core().lock_owned().await;
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let opening = tokio::spawn(async move { client.control(ReceiverStream::new(outbound)).await });
    // Past the first check, waiting for the lock.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!opening.is_finished());
    hub.leading.send_replace(false);
    drop(round);
    let refused = tokio::time::timeout(Duration::from_secs(5), opening)
        .await
        .expect("answered once the lock is free")
        .unwrap();
    let status = refused.expect_err("a stream to a master that paused meanwhile");
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
}

#[tokio::test]
async fn a_stalled_master_counts_a_reconnecting_workers_register_when_it_arrives() {
    // B6, the reconnect: a worker whose connection dropped registers again within its lease
    // while the master is stuck; its `Register` waits for the lock behind a round, which must
    // count it as a sign of life rather than declare the worker lost.
    let _clock = own_clock().await;
    let (hub, db, mut client) = connected_with(moving_now).await;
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
    // The worker runs an attempt…
    upload(&mut client, parse_result()).await.unwrap();
    let trigger = schedr_model::commands::Command::TriggerRun {
        event: None,
        params: None,
        dag_id: DagId::new("sync").unwrap(),
        planned_for: None,
    };
    db.insert_command(&trigger, "anna", moving_now())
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
    // Stored by the round (M5.2cB).
    results_handled(&hub).await;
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
    // …and its connection drops.
    drop(to_master);
    drop(stream);
    for _ in 0..100 {
        if !hub.core().lock().await.is_live(&WorkerId::new("w1")) {
            break;
        }
        // Its end waits behind what it queued, if anything: the round's (M5.2cB).
        Box::pin(hub.round_results(moving_now())).await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !hub.core().lock().await.is_live(&WorkerId::new("w1")),
        "disconnected"
    );
    // The master is stuck, a round waits for it, and the worker comes back 50 s later with
    // its attempt still running.
    let stuck = hub.core().lock_owned().await;
    let round = tokio::spawn({
        let hub = hub.clone();
        async move { hub.tick().await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    move_to(50);
    let mut again = register(PROTOCOL_VERSION);
    if let Some(worker_message::Message::Register(register)) = again.message.as_mut() {
        register.journal = vec![pb::JournalEntry {
            handles: 0,
            attempt_id: assign.attempt_id.clone(),
            state: pb::JournalState::Running.into(),
        }];
    }
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(again).await.unwrap();
    let reconnect = tokio::spawn({
        let mut client = client.clone();
        async move { client.control(ReceiverStream::new(outbound)).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    // The stall ends 61 s after the worker was last heard before it reconnected.
    move_to(61);
    drop(stuck);
    round.await.unwrap().unwrap();
    reconnect.await.unwrap().unwrap();
    let attempt = db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        attempt.status, None,
        "the attempt was ended: the worker was declared lost"
    );
}

#[tokio::test]
async fn a_refused_register_doesnt_keep_the_old_stream_of_its_worker_alive() {
    // B267: each `Register` counted as a sign of life as it arrived, refused or not: a worker
    // whose old stream stayed live (its end not handled) renewed that stream's lease with each
    // try, and was refused forever.
    let _clock = own_clock().await;
    let (hub, _db, mut client) = connected_with(moving_now).await;
    let (old, outbound) = mpsc::channel(16);
    old.send(register(PROTOCOL_VERSION)).await.unwrap();
    let _old_stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    // Refused: older connections (a newer one would replace the stream, decision 525).
    for at in (10..=70).step_by(10) {
        move_to(at);
        let (to_master, outbound) = mpsc::channel(16);
        to_master
            .send(register_as(PROTOCOL_VERSION, 0))
            .await
            .unwrap();
        let status = client
            .control(ReceiverStream::new(outbound))
            .await
            .expect_err("an older connection");
        assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status:?}");
    }
    // 70 s since it was last heard on its old stream, past the lease.
    hub.tick().await.unwrap();
    assert!(
        !hub.core().lock().await.is_live(&WorkerId::new("w1")),
        "the refused registrations kept the old stream's lease"
    );
}

#[tokio::test]
async fn a_newer_connection_replaces_a_stream_whose_end_never_came() {
    // B301: the old connection died without a word, its stream still live here: each new one was
    // refused ("already has a live stream") until the lease ran out, its tasks lost.
    let (hub, _db, mut client) = connected().await;
    let (old, outbound) = mpsc::channel(16);
    old.send(register(PROTOCOL_VERSION)).await.unwrap();
    let _old_stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    let (new, outbound) = mpsc::channel(16);
    new.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .expect("the newer connection replaces the old stream")
        .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    assert!(hub.core().lock().await.is_live(&WorkerId::new("w1")));
}

#[tokio::test]
async fn a_worker_still_live_whose_stream_is_gone_registers_again_at_once() {
    // B267: a stream's end waiting (behind what its worker queued for the round, or for the
    // lock) left the worker live with no stream: its registrations were refused until then.
    let (hub, _db, mut client) = connected().await;
    let (old, outbound) = mpsc::channel(16);
    old.send(register(PROTOCOL_VERSION)).await.unwrap();
    let old_stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    // The stream gone from the hub, its end not handled yet.
    hub.core
        .lock()
        .await
        .sessions_mut()
        .remove(&WorkerId::new("w1"), None);
    assert!(hub.core().lock().await.is_live(&WorkerId::new("w1")));
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .expect("registered in place of the gone stream")
        .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    // The old stream's end, handled now, leaves the new one as it is (B44).
    drop(old);
    drop(old_stream);
    for _ in 0..20 {
        Box::pin(hub.round_results(fixed_now())).await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        hub.core().lock().await.is_live(&WorkerId::new("w1")),
        "the new stream disconnected"
    );
    assert!(hub.sessions.has(&WorkerId::new("w1")));
}

#[tokio::test]
async fn a_task_whose_start_arrived_isnt_taken_back_while_the_master_is_busy() {
    // B11: under load the master handled `Started` after the 10 s start timeout, though the
    // worker sent it in time; the task was taken back and assigned again, which loaded the
    // master more (624 expired attempts for 11 successes in stress scenario 13).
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
    upload(&mut client, parse_result()).await.unwrap();
    let trigger = schedr_model::commands::Command::TriggerRun {
        event: None,
        params: None,
        dag_id: DagId::new("sync").unwrap(),
        planned_for: None,
    };
    db.insert_command(&trigger, "anna", fixed_now())
        .await
        .unwrap();
    hub.tick().await.unwrap();
    let master_message::Message::AssignTask(assign) = next(&mut stream).await else {
        panic!("expected AssignTask")
    };
    // The master is busy (a long round); the worker's `Started` arrives and waits.
    let core = hub.core();
    let mut busy = core.lock().await;
    to_master
        .send(wrap(worker_message::Message::Started(pb::Started {
            attempt_id: assign.attempt_id.clone(),
            start_method: pb::StartMethod::Spawn.into(),
            ..pb::Started::default()
        })))
        .await
        .unwrap();
    // The stream's reader records it at once (an in-memory connection: well within this).
    tokio::time::sleep(Duration::from_millis(200)).await;
    // The next round comes 11 s later, the `Started` still unhandled.
    busy.tick(fixed_now() + Duration::from_secs(11))
        .await
        .unwrap();
    let attempt = db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(attempt.status, None, "a task that started was taken back");
    drop(busy);
}

#[tokio::test]
async fn a_worker_deregistering_after_its_result_is_forgotten_only_after_the_result_is_stored() {
    // M5.2cB: the `Finished` waits for the round; the `Deregister` after it in the same turn
    // waits behind it, so the worker isn't forgotten (its attempt ended `lost`) first.
    let (hub, db, mut client) = connected().await;
    let (to_master, _stream, assign) = assigned_one(&hub, &db, &mut client).await;
    let id = assign.attempt_id.as_str();
    let turn = vec![
        started_msg(id),
        finished_msg(id),
        worker_message::Message::Deregister(pb::Deregister {}),
    ];
    in_one_turn(&hub, &db, &to_master, turn, || {}).await;
    let attempt = db.attempt(&AttemptId::new(id)).await.unwrap().unwrap();
    assert_eq!(attempt.status, Some(schedr_model::AttemptStatus::Success));
    assert_eq!(successes(&hub), 1);
    assert!(
        !hub.core().lock().await.is_live(&WorkerId::new("w1")),
        "then deregistered"
    );
}

#[tokio::test]
async fn what_a_worker_said_before_its_stream_ended_still_counts_and_then_it_is_offline() {
    // M5.2cB (make check's draining test): the worker sends its result and `Deregister`, then
    // closes its stream, all before the round; the stream's end waits behind them, so the
    // result is stored and the worker ends offline, not disconnected (then lost).
    let (hub, db, mut client) = connected().await;
    let (to_master, _stream, assign) = assigned_one(&hub, &db, &mut client).await;
    let id = assign.attempt_id.clone();
    let core = hub.core();
    let busy = core.lock().await;
    for message in [
        started_msg(&id),
        finished_msg(&id),
        worker_message::Message::Deregister(pb::Deregister {}),
    ] {
        to_master.send(wrap(message)).await.unwrap();
    }
    drop(to_master);
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(busy);
    // The stream's end is queued behind them.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !hub
        .queued_results()
        .iter()
        .any(|r| matches!(r.message, Queued::StreamEnded))
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the stream's end queued"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Box::pin(hub.round_results((hub.clock)())).await.unwrap();
    let attempt = db.attempt(&AttemptId::new(&id)).await.unwrap().unwrap();
    assert_eq!(attempt.status, Some(schedr_model::AttemptStatus::Success));
    assert_eq!(
        db.workers().await.unwrap()[0].state,
        schedr_model::WorkerState::Offline
    );
}

#[tokio::test]
async fn an_old_stream_of_a_worker_neither_changes_nor_disconnects_its_new_one() {
    // B44: an old stream whose transport stays open after the worker was taken for gone
    // (here: marked disconnected, as a lost lease does) and registered again.
    let (hub, db, client) = connected().await;
    let open = |message: pb::WorkerMessage| {
        let mut client = client.clone();
        async move {
            let (to_master, outbound) = mpsc::channel(16);
            to_master.send(message).await.unwrap();
            let stream = client
                .control(ReceiverStream::new(outbound))
                .await
                .unwrap()
                .into_inner();
            (to_master, stream)
        }
    };
    let (old, mut old_stream) = open(register(PROTOCOL_VERSION)).await;
    assert!(matches!(
        next(&mut old_stream).await,
        master_message::Message::Registered(_)
    ));
    hub.core()
        .lock()
        .await
        .disconnected(&WorkerId::new("w1"), fixed_now())
        .await
        .unwrap();
    let mut again = register(PROTOCOL_VERSION);
    if let Some(worker_message::Message::Register(register)) = again.message.as_mut() {
        register.incarnation_id = "i2".to_owned();
    }
    let (_new, mut new_stream) = open(again).await;
    assert!(matches!(
        next(&mut new_stream).await,
        master_message::Message::Registered(_)
    ));
    let state = || {
        let db = db.clone();
        async move { db.workers().await.unwrap()[0].state }
    };
    // The old stream's message is dropped, and its end changes nothing (given time to be
    // handled: without the fix this fails well within it). Taken out, it may be closed already
    // (M5.3i: a session taken out ends at once).
    let _ = old
        .send(wrap(worker_message::Message::Draining(pb::Draining {})))
        .await;
    drop(old);
    drop(old_stream);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(state().await, schedr_model::WorkerState::Active);
    assert!(hub.core().lock().await.is_live(&WorkerId::new("w1")));
}

#[tokio::test]
async fn a_replaced_stream_gets_no_more_heartbeat_answers() {
    // Decision 443 (B230): after a new incarnation's registration the master answers the old one
    // no more, so the old process's lease runs out (decision note 133); the new stream is
    // answered.
    let (hub, _db, client) = connected().await;
    let open = |message: pb::WorkerMessage| {
        let mut client = client.clone();
        async move {
            let (to_master, outbound) = mpsc::channel(16);
            to_master.send(message).await.unwrap();
            let stream = client
                .control(ReceiverStream::new(outbound))
                .await
                .unwrap()
                .into_inner();
            (to_master, stream)
        }
    };
    let (old, mut old_stream) = open(register(PROTOCOL_VERSION)).await;
    assert!(matches!(
        next(&mut old_stream).await,
        master_message::Message::Registered(_)
    ));
    // Its transport still open, the old stream taken for gone (a lease run out, B44's case).
    hub.core()
        .lock()
        .await
        .disconnected(&WorkerId::new("w1"), fixed_now())
        .await
        .unwrap();
    let mut again = register(PROTOCOL_VERSION);
    if let Some(worker_message::Message::Register(register)) = again.message.as_mut() {
        register.incarnation_id = "i2".to_owned();
    }
    let (new, mut new_stream) = open(again).await;
    assert!(matches!(
        next(&mut new_stream).await,
        master_message::Message::Registered(_)
    ));
    let beat = |sequence| {
        numbered(
            worker_message::Message::Heartbeat(pb::Heartbeat::default()),
            sequence,
            0,
        )
    };
    // Whether an answer came, or else whether the stream ended (not merely went quiet).
    let acked = async |stream: &mut tonic::Streaming<pb::MasterMessage>| {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            match tokio::time::timeout_at(deadline, stream.message()).await {
                Ok(Ok(Some(message))) => {
                    if matches!(
                        message.message,
                        Some(master_message::Message::HeartbeatAck(_))
                    ) {
                        return (true, false);
                    }
                }
                Ok(_) => return (false, true),
                Err(_) => return (false, false),
            }
        }
    };
    // Closed already, or let go at this heartbeat (M5.3i: a session taken out ends at once).
    let _ = old.send(beat(1)).await;
    // Unanswered, and let go at that heartbeat (Grok's review: a quiet 500 ms passed too).
    assert_eq!(
        acked(&mut old_stream).await,
        (false, true),
        "the old stream"
    );
    new.send(beat(1)).await.unwrap();
    assert_eq!(
        acked(&mut new_stream).await,
        (true, false),
        "the new stream"
    );
}

#[tokio::test]
async fn a_reconnect_waiting_behind_a_round_keeps_its_running_attempts() {
    // B50, through a stall: the round that would take the attempt back as never started runs
    // before the registration reporting it running is handled.
    let _clock = own_clock().await;
    let (hub, db, mut client) = connected_with(moving_now).await;
    let (to_master, stream) = parsed_worker(&mut client).await;
    db.insert_command(&trigger_sync(), "anna", moving_now())
        .await
        .unwrap();
    let mut stream = stream;
    hub.tick().await.unwrap();
    let master_message::Message::AssignTask(assign) = next(&mut stream).await else {
        panic!("expected AssignTask")
    };
    // Its `Started` is lost with the connection.
    drop(to_master);
    drop(stream);
    for _ in 0..100 {
        if !hub.core().lock().await.is_live(&WorkerId::new("w1")) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let stuck = hub.core().lock_owned().await;
    move_to(5);
    let round = tokio::spawn({
        let hub = hub.clone();
        async move { hub.tick().await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut again = register(PROTOCOL_VERSION);
    if let Some(worker_message::Message::Register(register)) = again.message.as_mut() {
        register.journal = vec![pb::JournalEntry {
            handles: 0,
            attempt_id: assign.attempt_id.clone(),
            state: pb::JournalState::Running.into(),
        }];
    }
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(again).await.unwrap();
    let reconnect = tokio::spawn({
        let mut client = client.clone();
        async move { client.control(ReceiverStream::new(outbound)).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    // The round goes first, 11 s later.
    move_to(11);
    drop(stuck);
    round.await.unwrap().unwrap();
    let mut stream = reconnect.await.unwrap().unwrap().into_inner();
    let master_message::Message::Registered(registered) = next(&mut stream).await else {
        panic!("expected Registered")
    };
    assert_eq!(
        registered.decisions[0].decision,
        i32::from(pb::AttemptDecision::Continue)
    );
    let attempt = db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(attempt.status, None);
    assert!(attempt.started);
    drop(to_master);
}

#[tokio::test]
async fn an_open_stream_of_a_worker_taken_for_lost_changes_nothing_and_ends() {
    let _clock = own_clock().await;
    let (hub, db, client) = connected_with(moving_now).await;
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .clone()
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    // Silent past its lease (its transport open).
    move_to(61);
    hub.tick().await.unwrap();
    let state = || {
        let db = db.clone();
        async move { db.workers().await.unwrap()[0].state }
    };
    assert_eq!(state().await, schedr_model::WorkerState::Lost);
    // Ended with its loss already (M5.3i), or at this message.
    let _ = to_master
        .send(wrap(worker_message::Message::Draining(pb::Draining {})))
        .await;
    // The stream ends: the worker registers again and its journal is reconciled.
    let ended = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match stream.message().await {
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => return,
            }
        }
    })
    .await;
    assert!(ended.is_ok(), "the stream stayed open");
    assert_eq!(state().await, schedr_model::WorkerState::Lost);
}

#[tokio::test]
async fn a_worker_that_stops_reading_holds_up_no_delivery() {
    // Deliveries never wait on a worker: one that stops reading backs up only its own
    // messages, not the master's rounds, registrations or other workers' messages.
    let (hub, _db, _client) = connected().await;
    let (slow, _unread) = mpsc::channel(STREAM_BUFFER);
    let (other, mut read) = mpsc::channel(STREAM_BUFFER);
    {
        let mut core = hub.core.lock().await;
        let writer = core.sessions_mut();
        writer
            .install(&Arc::new(Session::new(&WorkerId::new("slow"), 1, slow)))
            .unwrap();
        writer
            .install(&Arc::new(Session::new(&WorkerId::new("other"), 2, other)))
            .unwrap();
    }
    let to = |worker: &str| Outgoing {
        worker_id: WorkerId::new(worker.to_owned()),
        message: pb::MasterMessage::default(),
        stream: None,
    };
    let outgoing: Vec<Outgoing> = (0..5000).map(|_| to("slow")).chain([to("other")]).collect();
    // A delivery can't wait on a worker any more: it is no future (M5.3i).
    hub.deliver(outgoing);
    assert!(read.try_recv().is_ok(), "the other worker got its message");
    // Its messages don't pile up: the stream of the one that stopped reading is dropped.
    assert!(!hub.sessions.has(&WorkerId::new("slow")));
}

#[tokio::test]
async fn a_refused_registration_keeps_no_start_of_its_journal() {
    let (hub, _db, mut client) = connected().await;
    // `a0`'s start known before (a `Started` that couldn't be stored): it stays.
    hub.arrivals
        .start_arrived(&WorkerId::new("w1"), &hold("a0"));
    let mut old = register(pb::ProtocolVersion { major: 9, minor: 0 });
    if let Some(worker_message::Message::Register(register)) = old.message.as_mut() {
        register.journal = ["a0", "a1"]
            .map(|id| pb::JournalEntry {
                handles: 0,
                attempt_id: id.to_owned(),
                state: pb::JournalState::Running.into(),
            })
            .to_vec();
    }
    let status = client
        .control(tokio_stream::iter(vec![old]))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert!(!hub.arrivals.start_waiting(&hold("a1")));
    assert!(hub.arrivals.start_waiting(&hold("a0")));
}

#[tokio::test]
async fn a_start_known_but_not_stored_goes_once_the_worker_registers_without_it() {
    // A `Started` that couldn't be stored keeps its attempt from expiring; once the worker
    // registers again (restarted: the process gone) without it in its journal, it may have
    // run in the old process: held for its lease, then `lost`, as a started one (B240,
    // decision 443).
    let _clock = own_clock().await;
    let (hub, db, mut client) = connected_with(moving_now).await;
    let (to_master, mut stream) = parsed_worker(&mut client).await;
    db.insert_command(&trigger_sync(), "anna", moving_now())
        .await
        .unwrap();
    hub.tick().await.unwrap();
    let master_message::Message::AssignTask(assign) = next(&mut stream).await else {
        panic!("expected AssignTask")
    };
    hub.arrivals
        .start_arrived(&WorkerId::new("w1"), &hold(&assign.attempt_id));
    drop(to_master);
    drop(stream);
    for _ in 0..100 {
        if !hub.core().lock().await.is_live(&WorkerId::new("w1")) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut again = register(PROTOCOL_VERSION);
    if let Some(worker_message::Message::Register(register)) = again.message.as_mut() {
        register.incarnation_id = "i2".to_owned();
    }
    let (_to_master, mut stream) = {
        let (to_master, outbound) = mpsc::channel(16);
        to_master.send(again).await.unwrap();
        let stream = client
            .control(ReceiverStream::new(outbound))
            .await
            .unwrap()
            .into_inner();
        (to_master, stream)
    };
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    // Held for the old incarnation's lease (60 s).
    move_to(11);
    hub.tick().await.unwrap();
    let attempt = db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(attempt.status, None);
    move_to(61);
    hub.tick().await.unwrap();
    let attempt = db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(attempt.status, Some(schedr_model::AttemptStatus::Lost));
}

#[tokio::test]
async fn a_worker_that_stops_reading_is_disconnected() {
    let (hub, _db, mut client) = connected().await;
    let (_to_master, _unread) = parsed_worker(&mut client).await;
    let core = hub.core();
    for _ in 0..100 {
        let flood: Vec<Outgoing> = (0..STREAM_BUFFER)
            .map(|_| Outgoing {
                worker_id: WorkerId::new("w1".to_owned()),
                message: pb::MasterMessage::default(),
                stream: None,
            })
            .collect();
        hub.deliver(flood);
        if !hub.sessions.has(&WorkerId::new("w1")) {
            break;
        }
    }
    assert!(!hub.sessions.has(&WorkerId::new("w1")), "never full");
    for _ in 0..100 {
        if !core.lock().await.is_live(&WorkerId::new("w1")) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the worker stayed live");
}

#[tokio::test]
async fn a_registration_with_more_new_roots_than_a_stream_holds_gets_every_parse() {
    // B45: a registration's own messages (`Registered`, then a parse for each new root) go
    // into its stream before the worker can read any; more than the stream holds once took
    // the worker for one that stopped reading.
    let (hub, _db, mut client) = connected().await;
    let roots = STREAM_BUFFER + 10;
    let mut message = register(PROTOCOL_VERSION);
    let Some(worker_message::Message::Register(registration)) = &mut message.message else {
        unreachable!()
    };
    registration.roots = (0..roots)
        .map(|i| pb::RootHash {
            root: format!("etl{i}"),
            ..root()
        })
        .collect();
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(message).await.unwrap();
    let mut stream = tokio::time::timeout(
        // About 4 s alone; only an upper bound, for a loaded machine.
        Duration::from_secs(60),
        client.control(ReceiverStream::new(outbound)),
    )
    .await
    .expect("registered in time")
    .unwrap()
    .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    for _ in 0..roots {
        assert!(matches!(
            next(&mut stream).await,
            master_message::Message::AssignParse(_)
        ));
    }
    assert!(hub.core().lock().await.is_live(&WorkerId::new("w1")));
    assert!(hub.sessions.has(&WorkerId::new("w1")));
    drop(to_master);
}

#[tokio::test]
async fn a_message_that_cant_be_handled_ends_the_stream() {
    // B101: a report the master failed to handle isn't sent again on the same stream (the
    // agent reports a hash once); ending the stream makes the worker register again,
    // reporting its roots afresh.
    let (_hub, db, client) = connected().await;
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .clone()
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    // A failure of the database's own (not of the data): may pass when sent again.
    db.fail_write(1);
    to_master.send(code_version("h2")).await.unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match stream.message().await {
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => return,
            }
        }
    })
    .await;
    assert!(ended.is_ok(), "the stream stayed open");
    let state = db.workers().await.unwrap()[0].state;
    assert_eq!(state, schedr_model::WorkerState::Disconnected);
}

#[tokio::test]
async fn a_message_the_database_refuses_for_its_data_is_dropped_and_the_stream_goes_on() {
    // B106: ended, the stream came back with the same message after every reconnect, refused
    // again, the worker's later messages behind it.
    let (_hub, db, client) = connected().await;
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .clone()
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    // Only h2 refused: messages are handled in order, so h3's answer comes after h2's drop.
    break_db(&db, "INSERT ON root_hashes WHEN NEW.content_hash = 'h2'").await;
    to_master.send(code_version("h2")).await.unwrap();
    to_master.send(code_version("h3")).await.unwrap();
    loop {
        // The registration's own parse (h1) first.
        if let master_message::Message::AssignParse(job) = next(&mut stream).await
            && job.root.as_ref().unwrap().content_hash != "h1"
        {
            assert_eq!(job.root.unwrap().content_hash, "h3");
            break;
        }
    }
    let state = db.workers().await.unwrap()[0].state;
    assert_eq!(state, schedr_model::WorkerState::Active);
    drop(to_master);
}

/// B200's review: once the master closes its streams, nothing holds a worker stream's sender
/// any more, so the stream ends even when it was too full to take the stopping status
/// (its server used to keep a sender while it waited for the worker's messages).
#[tokio::test]
async fn closing_the_streams_lets_every_sender_of_a_stream_go() {
    let (hub, _db, client) = connected().await;
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .clone()
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    // Its session holds the stream's sender: dropped, nothing does.
    let weak = Arc::downgrade(&hub.sessions.current(&WorkerId::new("w1")).unwrap());
    // The worker's side stays open: its server would wait for its messages for ever.
    hub.close_streams();
    let released = tokio::time::timeout(Duration::from_secs(5), async {
        while weak.upgrade().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(released.is_ok(), "a sender of the stream is still held");
    drop(to_master);
}

/// B219: a stream that hasn't sent `Register` yet ends too when the master closes its streams
/// (its call held tonic's graceful shutdown).
#[tokio::test]
async fn closing_the_streams_ends_one_waiting_for_its_register() {
    let (hub, _db, client) = connected().await;
    let (to_master, outbound) = mpsc::channel(16);
    let call = tokio::spawn(async move {
        let mut client = client.clone();
        client.control(ReceiverStream::new(outbound)).await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    hub.close_streams();
    let ended = tokio::time::timeout(Duration::from_secs(5), call).await;
    let status = ended
        .expect("the call is still waiting")
        .unwrap()
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    drop(to_master);
}

/// B219's review: an upload of a parse result left unfinished ends too when the master
/// closes its streams.
#[tokio::test]
async fn closing_the_streams_ends_an_unfinished_upload() {
    let (hub, _db, client) = connected().await;
    let (to_master, parts) = mpsc::channel::<pb::ParseResultPart>(16);
    let call = tokio::spawn(async move {
        let mut client = client.clone();
        client.upload_parse_result(ReceiverStream::new(parts)).await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    hub.close_streams();
    let ended = tokio::time::timeout(Duration::from_secs(5), call).await;
    let status = ended
        .expect("the upload is still waiting")
        .unwrap()
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    drop(to_master);
}

/// Decision 509: a worker with a queue counts its head's age in the slow-equals its acks
/// carry (the median times 3, at least 1 s); one without a queue gets it and counts nothing.
/// Decision note 127: 0, nothing given back, while no other connected worker has a free slot.
#[rstest::rstest]
#[case(4, 6000)]
#[case(0, 1000)]
#[tokio::test]
async fn a_heartbeat_ack_carries_the_clusters_slow_equals(
    #[case] queue_depth: u32,
    #[case] expected_ms: u64,
) {
    let (hub, _db, mut client) = connected().await;
    let mut busy = with_queue(&mut client, "busy", queue_depth).await;
    // Alone: its own free slots are no other's.
    assert_eq!(slow_equals_after(&mut busy, 1, (3, 2000)).await, 0);
    let mut other = with_queue(&mut client, "other", 0).await;
    slow_equals_after(&mut other, 1, (0, 0)).await;
    assert_eq!(slow_equals_after(&mut busy, 2, (0, 2000)).await, 0);
    slow_equals_after(&mut other, 2, (1, 0)).await;
    assert_eq!(
        slow_equals_after(&mut busy, 3, (0, 2000)).await,
        expected_ms
    );
    // Disconnected, it is given no task, whatever it last said (Codex's review).
    drop(other);
    for _ in 0..500 {
        if !hub.sessions.has(&WorkerId::new("other")) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !hub.sessions.has(&WorkerId::new("other")),
        "its session didn't end"
    );
    assert_eq!(slow_equals_after(&mut busy, 4, (0, 2000)).await, 0);
}

/// Decision 520 (agy's review of M5.2i14): with a worker identity check, `Register`, a parse
/// upload and an attempt's inputs are each refused when the call's certificate doesn't name the
/// worker they are for. The check stands for the certificate here: it names `named`.
#[tokio::test]
async fn with_a_worker_identity_each_call_is_checked_against_the_certificate() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let named = Arc::new(std::sync::Mutex::new("w2".to_owned()));
    let certificate = named.clone();
    let check =
        crate::service::WorkerIdentity(Arc::new(move |_: &tonic::Extensions, worker_id: &str| {
            let name = certificate.lock().unwrap().clone();
            if name == worker_id {
                Ok(())
            } else {
                Err(format!("its certificate names `{name}`"))
            }
        }));
    let hub = Hub::with_clock(MasterCore::new(db.clone(), Settings::default()), fixed_now)
        .with_epoch(7)
        .with_worker_identity(Some(check));
    let mut client = served(&hub).await;
    // w1's registration with w2's certificate: refused.
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let refused = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::PermissionDenied, "{refused}");
    // With its own: registered, its parse uploaded, a task assigned.
    *named.lock().unwrap() = "w1".to_owned();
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
    upload(&mut client, parse_result()).await.unwrap();
    let trigger = schedr_model::commands::Command::TriggerRun {
        event: None,
        params: None,
        dag_id: DagId::new("sync").unwrap(),
        planned_for: None,
    };
    db.insert_command(&trigger, "anna", fixed_now())
        .await
        .unwrap();
    hub.tick().await.unwrap();
    let master_message::Message::AssignTask(assign) = next(&mut stream).await else {
        panic!("expected AssignTask")
    };
    // w2's certificate: neither w1's inputs nor an upload as w1.
    *named.lock().unwrap() = "w2".to_owned();
    let inputs = client
        .fetch_inputs(pb::FetchInputsRequest {
            attempt_id: assign.attempt_id.clone(),
        })
        .await
        .unwrap_err();
    assert_eq!(inputs.code(), tonic::Code::PermissionDenied, "{inputs}");
    let uploaded = upload(&mut client, parse_result()).await.unwrap_err();
    assert_eq!(uploaded.code(), tonic::Code::PermissionDenied, "{uploaded}");
    // w1's own again: its inputs.
    *named.lock().unwrap() = "w1".to_owned();
    let mut inputs = client
        .fetch_inputs(pb::FetchInputsRequest {
            attempt_id: assign.attempt_id.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(inputs.message().await.unwrap().unwrap().data, b"{}");
    drop(to_master);
}

/// agy's review of R1.5.2f: the hold a worker names reaches the check whole. The service once
/// passed on its attempt alone, so a moved cleanup's inputs were refused for ever and a hold that
/// isn't the current one got them.
#[tokio::test]
async fn inputs_are_fetched_by_the_attempts_current_hold_only() {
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
    upload(&mut client, parse_result()).await.unwrap();
    let trigger = schedr_model::commands::Command::TriggerRun {
        event: None,
        params: None,
        dag_id: DagId::new("sync").unwrap(),
        planned_for: None,
    };
    db.insert_command(&trigger, "anna", fixed_now())
        .await
        .unwrap();
    hub.tick().await.unwrap();
    let master_message::Message::AssignTask(assign) = next(&mut stream).await else {
        panic!("expected AssignTask")
    };
    let id = assign.attempt_id;
    let fetch = async |attempt_id: String| {
        let mut client = client.clone();
        let answer = client
            .fetch_inputs(pb::FetchInputsRequest { attempt_id })
            .await;
        match answer {
            Ok(inputs) => Ok(inputs.into_inner().message().await.unwrap().unwrap().data),
            Err(status) => Err(status.code()),
        }
    };
    assert_eq!(fetch(id.clone()).await, Ok(b"{}".to_vec()));
    assert_eq!(
        fetch(format!("{id}_99")).await,
        Err(tonic::Code::NotFound),
        "no such hold"
    );
    // Its cleanup moves to another holder, hold 1.
    let attempt = schedr_model::AttemptId::new(id.as_str());
    db.move_cleanup(&attempt, b"", fixed_now()).await.unwrap();
    assert!(
        db.assign_cleanup(&attempt, &WorkerId::new("w2"), fixed_now())
            .await
            .unwrap()
    );
    assert_eq!(fetch(format!("{id}_1")).await, Ok(b"{}".to_vec()));
    assert_eq!(
        fetch(id).await,
        Err(tonic::Code::NotFound),
        "the earlier hold's"
    );
    drop(to_master);
}

/// Agy's review of M5.3g: a newer connection refused (here its protocol) tore down the worker's
/// live stream before the refusal.
#[tokio::test]
async fn a_refused_newer_connection_leaves_the_live_stream_alone() {
    let (hub, _db, mut client) = connected().await;
    let (live, outbound) = mpsc::channel(16);
    live.send(register(PROTOCOL_VERSION)).await.unwrap();
    let _live_stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    let (bad, outbound) = mpsc::channel(16);
    let newer = pb::ProtocolVersion { major: 9, minor: 0 };
    bad.send(register(newer)).await.unwrap();
    client
        .control(ReceiverStream::new(outbound))
        .await
        .expect_err("an incompatible protocol");
    assert!(hub.core().lock().await.is_live(&WorkerId::new("w1")));
    assert!(hub.sessions.has(&WorkerId::new("w1")));
}

/// Agy's review of M5.3g: the replaced stream went on, its reader renewing the worker's lease
/// with whatever came late; it ends now, for the worker too.
#[tokio::test]
async fn a_replaced_stream_ends() {
    let (_hub, _db, mut client) = connected().await;
    let (old, outbound) = mpsc::channel(16);
    old.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut old_stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next(&mut old_stream).await,
        master_message::Message::Registered(_)
    ));
    let (new, outbound) = mpsc::channel(16);
    new.send(register(PROTOCOL_VERSION)).await.unwrap();
    let _new_stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    let ended = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match old_stream.message().await {
                Ok(Some(_)) => {}
                ended => return ended,
            }
        }
    })
    .await
    .expect("the replaced stream ends");
    let status = ended.expect_err("ended by the master");
    assert_eq!(status.code(), tonic::Code::Aborted, "{status:?}");
    drop(old);
}

/// Agy's review of M5.3g (B267's case kept): a new incarnation whose old stream is already gone
/// from the hub, its end not handled yet, registers at once.
#[tokio::test]
async fn a_new_incarnation_registers_when_the_old_stream_is_gone() {
    let (hub, _db, mut client) = connected().await;
    let (old, outbound) = mpsc::channel(16);
    old.send(register(PROTOCOL_VERSION)).await.unwrap();
    let _old_stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    hub.core
        .lock()
        .await
        .sessions_mut()
        .remove(&WorkerId::new("w1"), None);
    let (to_master, outbound) = mpsc::channel(16);
    let mut message = register(PROTOCOL_VERSION);
    if let Some(worker_message::Message::Register(register)) = &mut message.message {
        register.incarnation_id = "i2".to_owned();
    }
    to_master.send(message).await.unwrap();
    let mut stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .expect("registered in place of the gone stream")
        .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
}

/// Agy's second review of M5.3g: a replaced stream's queued `Started`, dropped, erased the start
/// the worker's new stream had reported for the same attempt.
#[tokio::test]
async fn a_dropped_message_of_a_replaced_stream_leaves_the_new_streams_start() {
    let (hub, _db, mut client) = connected().await;
    let (old, outbound) = mpsc::channel(16);
    old.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut old_stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next(&mut old_stream).await,
        master_message::Message::Registered(_)
    ));
    let replaced = hub.sessions.current(&WorkerId::new("w1")).unwrap();
    let (new, outbound) = mpsc::channel(16);
    new.send(register(PROTOCOL_VERSION)).await.unwrap();
    let _new_stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    // The old stream's `Started` still queued; the new stream's reader reports the same start.
    hub.queued_results().push(QueuedResult {
        worker_id: WorkerId::new("w1".to_owned()),
        stream: replaced,
        message: Queued::Round(of_round(started_msg("a1"))),
    });
    hub.arrivals
        .start_arrived(&WorkerId::new("w1"), &hold("a1"));
    Box::pin(hub.round_results((hub.clock)())).await.unwrap();
    assert!(
        hub.arrivals.start_waiting(&hold("a1")),
        "the new stream's start kept"
    );
    drop((old, new));
}

/// Agy's second review of M5.3g: a stream found full (stuck) and then superseded by a newer
/// registration still had its reader record what it brought.
#[tokio::test]
async fn a_superseded_streams_reader_records_nothing() {
    let (hub, _db, mut client) = connected().await;
    let (old, outbound) = mpsc::channel(16);
    old.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut old_stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next(&mut old_stream).await,
        master_message::Message::Registered(_)
    ));
    // As `deliver` does with a full stream: gone for the hub, nothing told.
    hub.sessions
        .current(&WorkerId::new("w1"))
        .unwrap()
        .mark_stuck();
    let (new, outbound) = mpsc::channel(16);
    new.send(register(PROTOCOL_VERSION)).await.unwrap();
    let _new_stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    // The stuck stream, still the core's to take out, is ended as replaced (M5.3i; before, it
    // was out of the hub already and its reader went on): its start, if it gets through at
    // all, counts for nothing.
    let _ = old.send(wrap(started_msg("a9"))).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !hub.arrivals.start_waiting(&hold("a9")),
        "a superseded stream's start counts for nothing"
    );
    assert!(
        hub.sessions.has(&WorkerId::new("w1")),
        "the new stream in place"
    );
    drop(new);
}

/// Agy's third review of M5.3g: a stale `Register` refused after waiting for the lock erased the
/// start the worker's live stream had reported meanwhile.
#[tokio::test]
async fn a_refused_registration_leaves_the_live_streams_start() {
    let (hub, _db, mut client) = connected().await;
    let (_live, _stream) = live_w1(&mut client).await;
    let core = hub.core();
    let busy = core.lock().await;
    let mut stale_client = client.clone();
    let stale = tokio::spawn(async move {
        stale_client
            .control(tokio_stream::iter(vec![register_running(1, &["a1"])]))
            .await
    });
    until("the stale one waits", || {
        hub.arrivals.start_waiting(&hold("a1"))
    })
    .await;
    // The live stream reports the same attempt's start while the stale one waits.
    hub.arrivals
        .start_arrived(&WorkerId::new("w1"), &hold("a1"));
    drop(busy);
    stale
        .await
        .unwrap()
        .expect_err("no newer than the live connection");
    assert!(
        hub.arrivals.start_waiting(&hold("a1")),
        "the live stream's start kept"
    );
}

/// Agy's third review of M5.3g: a `Register` its worker left while it waited (a newer one
/// registered since) kept its journal's starts for as long as the newer stream lived.
#[tokio::test]
async fn a_left_registration_keeps_no_start_beside_a_live_stream() {
    let (hub, _db, mut client) = connected().await;
    let (_live, _stream) = live_w1(&mut client).await;
    // Another incarnation, admissible but beside the live one: refused, it keeps nothing (agy's
    // sixth review: the stale number used before was refused earlier, by `check`).
    left_while_waiting(
        &hub,
        &client,
        register_running_as("i2", 1, &["a_stale"]),
        "a_stale",
    )
    .await;
    assert!(
        !hub.arrivals.start_waiting(&hold("a_stale")),
        "nothing kept beside the live stream"
    );
}

/// Agy's fourth review of M5.3g: a stale `Register` its worker left while it waited kept its
/// journal's starts because no stream of the worker was live, though it would have been refused.
#[tokio::test]
async fn a_left_stale_registration_keeps_no_start() {
    let (hub, _db, mut client) = connected().await;
    let (live, stream) = live_w1(&mut client).await;
    drop((live, stream));
    let core = hub.core();
    until("w1 disconnected", || {
        core.try_lock()
            .is_ok_and(|core| !core.is_live(&WorkerId::new("w1")))
    })
    .await;
    left_while_waiting(&hub, &client, register_running(1, &["a1"]), "a1").await;
    assert!(
        !hub.arrivals.start_waiting(&hold("a1")),
        "a stale one keeps nothing"
    );
}

/// Agy's fourth review of M5.3g: a newer `Register` its worker left while it waited (its old
/// stream dead but not yet ended at the master) dropped its journal's starts, though it would
/// have replaced the old stream and its next try reports the same journal.
#[tokio::test]
async fn a_left_newer_registration_keeps_its_starts() {
    let (hub, _db, mut client) = connected().await;
    let (_live, _stream) = live_w1(&mut client).await;
    left_while_waiting(&hub, &client, register_running(2_000, &["a1"]), "a1").await;
    assert!(
        hub.arrivals.start_waiting(&hold("a1")),
        "kept for its next try"
    );
}

/// Agy's fifth review of M5.3g: a left `Register` of a worker this master doesn't know kept its
/// journal's starts for ever: nothing forgets an unknown worker.
#[tokio::test]
async fn a_left_registration_of_an_unknown_worker_keeps_nothing() {
    let (hub, _db, client) = connected().await;
    left_while_waiting(&hub, &client, register_running(1, &["a1"]), "a1").await;
    assert!(
        !hub.arrivals.start_waiting(&hold("a1")),
        "nothing kept for an unknown worker"
    );
    assert!(
        !hub.core().lock().await.knows(&WorkerId::new("w1")),
        "it left before registering"
    );
}

/// M5.3i: a registration once the sessions close (the master stopping) is refused before it
/// registers: not live, no session left open for the graceful shutdown to wait for. (One racing
/// the close between its checks and `SessionWriter::install` is undone by the same function as
/// the other failing exits; the race itself is `session::tests::a_registration_racing_the_close_
/// is_closed_or_refused_never_left_open`, agy's review of M5.3i.)
#[tokio::test]
async fn a_registration_once_the_sessions_close_is_refused_before_it_registers() {
    let (hub, _db, client) = connected().await;
    hub.sessions.close_all(&Status::unavailable("stopping"));
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let refused = client
        .clone()
        .control(ReceiverStream::new(outbound))
        .await
        .expect_err("refused while closing");
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    let core = hub.core();
    let core = core.lock().await;
    assert!(!core.is_live(&WorkerId::new("w1")));
    assert!(
        !hub.sessions.has(&WorkerId::new("w1")),
        "no session left open"
    );
}

/// agy's review of M5.3i (rule B): a stuck stream's reader records nothing; reading the start
/// it stops, so its stream ends (no fixed sleep: agy's second review).
#[tokio::test]
async fn a_stuck_streams_reader_records_nothing() {
    let (hub, _db, mut client) = connected().await;
    let (old, outbound) = mpsc::channel(16);
    old.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    let session = hub.sessions.current(&WorkerId::new("w1")).unwrap();
    session.mark_stuck();
    old.send(wrap(started_msg("a9"))).await.unwrap();
    until("its reader read it and stopped", || session.is_ended()).await;
    assert!(
        !hub.arrivals.start_waiting(&hold("a9")),
        "a stuck stream's start counts for nothing"
    );
    drop(old);
}

/// agy's review of M5.3i (rule A): a silent stuck stream is taken out by `disconnect_stuck`,
/// which ends it and disconnects its worker.
#[tokio::test]
async fn a_silent_stuck_stream_is_ended_by_the_core() {
    let (hub, _db, mut client) = connected().await;
    let (old, outbound) = mpsc::channel(16);
    old.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    let id = {
        let session = hub.sessions.current(&WorkerId::new("w1")).unwrap();
        session.mark_stuck();
        session.id()
    };
    assert!(
        hub.core().lock().await.is_live(&WorkerId::new("w1")),
        "nothing else took it out"
    );
    hub.clone()
        .disconnect_stuck(WorkerId::new("w1".to_owned()), id)
        .await;
    let ended = tokio::time::timeout(Duration::from_secs(5), async {
        while let Ok(Some(_)) = stream.message().await {}
    })
    .await;
    assert!(ended.is_ok(), "the stream taken out ends");
    assert!(!hub.core().lock().await.is_live(&WorkerId::new("w1")));
    drop(old);
}

/// agy's second review of M5.3i: an assignment delivered to a session that has just ended is
/// unsent, so the master knows it never started there.
#[tokio::test]
async fn an_assignment_to_a_session_just_ended_is_unsent() {
    let (hub, _db, mut client) = connected().await;
    let (_live, _stream) = live_w1(&mut client).await;
    let session = hub.sessions.current(&WorkerId::new("w1")).unwrap();
    // Its end racing the delivery: ended, still found in the map.
    session.end(Status::aborted("replaced"));
    hub.deliver(vec![Outgoing {
        worker_id: WorkerId::new("w1".to_owned()),
        message: pb::MasterMessage {
            message: Some(master_message::Message::AssignTask(pb::AssignTask {
                attempt_id: "a-lost".to_owned(),
                ..pb::AssignTask::default()
            })),
            clock: None,
        },
        stream: None,
    }]);
    assert!(
        hub.arrivals
            .never_started(&WorkerId::new("w1"), &hold("a-lost")),
        "never sent, so surely never started"
    );
}

/// agy's fourteenth review of M5.3j: a message decided for one stream is sent on that stream or
/// nowhere: a newer stream (a reconnect, a new process) never gets it.
#[tokio::test]
async fn a_message_decided_for_an_earlier_stream_is_dropped() {
    let (hub, _db, mut client) = connected().await;
    let (_live, _stream) = live_w1(&mut client).await;
    let current = hub.sessions.current(&WorkerId::new("w1")).unwrap().id();
    let assign = |attempt: &str, stream: u64| Outgoing {
        worker_id: WorkerId::new("w1".to_owned()),
        message: pb::MasterMessage {
            message: Some(master_message::Message::AssignTask(pb::AssignTask {
                attempt_id: attempt.to_owned(),
                ..pb::AssignTask::default()
            })),
            clock: None,
        },
        stream: Some(stream),
    };
    hub.deliver(vec![
        assign("a-old", current + 1),
        assign("a-here", current),
    ]);
    assert!(
        hub.arrivals
            .never_started(&WorkerId::new("w1"), &hold("a-old")),
        "decided for another stream: never sent"
    );
    assert!(
        !hub.arrivals
            .never_started(&WorkerId::new("w1"), &hold("a-here")),
        "decided for this one: sent"
    );
}

/// Decision note 53: delivery keeps the number a trigger's message went out with, as a task
/// assignment's, and an assignment it drops as never sent.
#[tokio::test]
async fn delivery_keeps_a_trigger_messages_number_and_its_drops() {
    use crate::core::stream_read::TriggerWord;
    let (hub, _db, mut client) = connected().await;
    let trigger_message = |message| Outgoing {
        worker_id: WorkerId::new("w1".to_owned()),
        message: pb::MasterMessage {
            message: Some(message),
            clock: None,
        },
        stream: None,
    };
    hub.deliver(vec![trigger_message(
        master_message::Message::AssignTrigger(pb::AssignTrigger {
            instance_id: "away".to_owned(),
            ..pb::AssignTrigger::default()
        }),
    )]);
    assert_eq!(
        hub.arrivals.trigger_word(
            &WorkerId::new("w1"),
            &TriggerInstanceId::new("away"),
            crate::core::stream_read::StreamOf::ItsProcess
        ),
        TriggerWord::NotThere
    );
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
    hub.deliver(vec![trigger_message(
        master_message::Message::CancelTrigger(pb::CancelTrigger {
            instance_id: "t1".to_owned(),
        }),
    )]);
    let number = loop {
        let message = stream.message().await.unwrap().unwrap();
        if matches!(
            message.message,
            Some(master_message::Message::CancelTrigger(_))
        ) {
            break message.clock.unwrap().sequence;
        }
    };
    assert_eq!(
        hub.arrivals.trigger_word(
            &WorkerId::new("w1"),
            &TriggerInstanceId::new("t1"),
            crate::core::stream_read::StreamOf::ItsProcess
        ),
        TriggerWord::Unsettled
    );
    to_master
        .send(numbered(
            worker_message::Message::Heartbeat(pb::Heartbeat {
                running_triggers: vec!["t1".to_owned()],
                ..pb::Heartbeat::default()
            }),
            1,
            number,
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !matches!(
            hub.arrivals.trigger_word(
                &WorkerId::new("w1"),
                &TriggerInstanceId::new("t1"),
                crate::core::stream_read::StreamOf::ItsProcess
            ),
            TriggerWord::CancelHandled(_)
        ) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("its cancel heard handled");
}

/// B357: a worker's stream that fails is logged as a warning; one that ends by itself isn't.
#[test]
fn a_failed_worker_stream_warns_and_one_that_ended_doesnt() {
    assert_eq!(stream_ended(&WorkerId::new("w1"), None), None);
    assert_eq!(
        stream_ended(
            &WorkerId::new("w1"),
            Some(&Status::unavailable("connection reset"))
        ),
        Some(tracing::Level::WARN)
    );
}
