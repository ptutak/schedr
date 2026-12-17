//! Tests of a worker's turn and the results queue.

use pretty_assertions::assert_eq;
use schedr_model::{AttemptId, TriggerInstanceId, WorkerId};

use super::*;

#[tokio::test]
async fn a_turn_queues_its_starts_and_results_without_waiting_for_the_lock() {
    // M5.2cB (decision 505; decision 480 before it): a turn queues its `Started`s and results
    // for the round without the master's lock, so a round (here the test) holding it doesn't
    // hold them up; the round's results part stores them together, in their order.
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
    // While the master is busy, the task starts and finishes: two messages wait.
    let core = hub.core();
    let busy = core.lock().await;
    for message in [
        worker_message::Message::Started(pb::Started {
            attempt_id: assign.attempt_id.clone(),
            start_method: pb::StartMethod::Spawn.into(),
            ..pb::Started::default()
        }),
        worker_message::Message::Finished(pb::Finished {
            attempt_id: assign.attempt_id.clone(),
            status: pb::AttemptStatus::Success.into(),
            ..pb::Finished::default()
        }),
    ] {
        to_master.send(wrap(message)).await.unwrap();
    }
    // Queued meanwhile, the lock still held: nothing stored yet.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while hub.queued_results().len() < 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "queued under a held lock"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!stored(&db, &assign.attempt_id, false).await);
    drop(busy);
    results_handled(&hub).await;
    assert!(stored(&db, &assign.attempt_id, true).await);
}

#[tokio::test]
async fn a_round_checks_a_queued_messages_stream_as_a_turn_did() {
    // Decision 480, in the round since M5.2cB: between a turn queueing its `Started` and
    // `Finished` and the round handling them, the worker is taken for lost; they change
    // nothing (its stream is let go, B44), as a turn whose stream wasn't served any more.
    let (hub, db, mut client) = connected().await;
    let (to_master, _stream, assign) = assigned_one(&hub, &db, &mut client).await;
    let id = assign.attempt_id.as_str();
    let core = hub.core();
    let busy = core.lock().await;
    to_master.send(wrap(started_msg(id))).await.unwrap();
    to_master.send(wrap(finished_msg(id))).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(busy);
    // Between the turn queueing them and the round.
    let mut between = core.lock().await;
    between
        .disconnected(&WorkerId::new("w1"), fixed_now())
        .await
        .unwrap();
    drop(between);
    results_handled(&hub).await;
    // The round found its stream no longer served and let it go (Grok's review: a sleep alone
    // would pass on a `Finished` stored late).
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while hub.sessions.has(&WorkerId::new("w1")) {
        assert!(std::time::Instant::now() < deadline, "the stream is let go");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let attempt = db.attempt(&AttemptId::new(id)).await.unwrap().unwrap();
    assert_eq!(
        attempt.status, None,
        "the `Finished` of a stream no longer served"
    );
    assert!(!attempt.started, "nor its `Started`");
    assert_eq!(successes(&hub), 0);
}

#[tokio::test]
async fn a_turns_starts_and_finishes_are_one_transaction_of_the_round() {
    // M4B.3 (decision 397), in the round since M5.2cB: five messages, the `Started`s stored
    // before the `Finished`s in one transaction, the attempt ended once.
    let (hub, db, mut client) = connected().await;
    let (to_master, mut stream, assign) = assigned_one(&hub, &db, &mut client).await;
    let id = assign.attempt_id.as_str();
    let turn = vec![
        started_msg(id),
        started_msg(id),
        finished_msg(id),
        started_msg(id),
        finished_msg(id),
    ];
    let commits = in_one_turn(&hub, &db, &to_master, turn, || {}).await;
    assert_eq!(commits, 1);
    let attempt = db.attempt(&AttemptId::new(id)).await.unwrap().unwrap();
    assert_eq!(attempt.status, Some(schedr_model::AttemptStatus::Success));
    assert_eq!(successes(&hub), 1);
    // Each result acknowledged.
    for _ in 0..2 {
        assert!(matches!(
            next(&mut stream).await,
            master_message::Message::FinishedAck(_)
        ));
    }
}

#[tokio::test]
async fn a_failed_batch_is_redone_as_its_workers_group_and_counted_once() {
    // M4B.3, in the round since M5.2cB: the batch fails at its first write; rolled back, the
    // worker's stretch is redone as one group: stored, the end counted once.
    let (hub, db, mut client) = connected().await;
    let (to_master, _stream, assign) = assigned_one(&hub, &db, &mut client).await;
    let id = assign.attempt_id.as_str();
    let turn = vec![started_msg(id), started_msg(id), finished_msg(id)];
    let commits = in_one_turn(&hub, &db, &to_master, turn, || db.fail_write(1)).await;
    // The batch failed (no commit), then the worker's group, `Started`s before the `Finished`.
    assert_eq!(commits, 1);
    assert!(stored(&db, id, true).await);
    assert_eq!(successes(&hub), 1);
}

/// B263, the turn's path (its case in `make test-integration`): a worker's `Draining`, handled
/// in its turn, whose statement runs past `query_timeout` (a master frozen in it) is tried once
/// more instead of ending the stream: the worker is draining, still connected.
#[tokio::test]
async fn a_turns_message_whose_statement_ran_past_its_limit_is_tried_once_more() {
    let (hub, db, mut client) = connected_limited().await;
    let (to_master, _stream, _assign) = assigned_one(&hub, &db, &mut client).await;
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("sqlite")
    };
    let held = pool.acquire().await.unwrap();
    tokio::spawn(async move {
        tokio::time::sleep(QUERY_LIMIT + Duration::from_millis(500)).await;
        drop(held);
    });
    to_master
        .send(wrap(worker_message::Message::Draining(pb::Draining {})))
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        // Its own read waits for the connection held too: not yet.
        let Ok(workers) = db.workers().await else {
            continue;
        };
        let state = workers[0].state;
        if state == schedr_model::WorkerState::Draining {
            break;
        }
        assert_ne!(
            state,
            schedr_model::WorkerState::Disconnected,
            "its stream ended on the timeout"
        );
        assert!(std::time::Instant::now() < deadline, "still {state:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        hub.core().lock().await.is_live(&WorkerId::new("w1")),
        "still connected"
    );
}

/// B263, the round's path: a `Deregister` whose statement runs past `query_timeout` (a master
/// frozen in it, its time counted on the thaw; here the only connection held past the limit)
/// is tried once more instead of being dropped: the worker ends offline, not disconnected.
#[tokio::test]
async fn a_rounds_message_whose_statement_ran_past_its_limit_is_tried_once_more() {
    let (hub, db, mut client) = connected_limited().await;
    let (to_master, _stream, _assign) = assigned_one(&hub, &db, &mut client).await;
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("sqlite")
    };
    let core = hub.core();
    let busy = core.lock().await;
    to_master
        .send(wrap(worker_message::Message::Deregister(pb::Deregister {})))
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while hub.queued_results().is_empty() {
        assert!(std::time::Instant::now() < deadline, "queued");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // The only connection held a little past the limit, as a stall a thaw ends: the round's
    // statement for it times out once, the try again gets the connection.
    let held = pool.acquire().await.unwrap();
    tokio::spawn(async move {
        tokio::time::sleep(QUERY_LIMIT + Duration::from_millis(500)).await;
        drop(held);
    });
    drop(busy);
    Box::pin(hub.round_results((hub.clock)())).await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        // Its own read waits for the connection held too: not yet.
        let Ok(workers) = db.workers().await else {
            continue;
        };
        let state = workers[0].state;
        if state == schedr_model::WorkerState::Offline {
            break;
        }
        assert_ne!(
            state,
            schedr_model::WorkerState::Disconnected,
            "its stream ended on the timeout"
        );
        assert!(std::time::Instant::now() < deadline, "still {state:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn a_queued_message_that_cant_be_handled_ends_the_stream_and_drops_what_came_after() {
    // M5.2cB, as a turn's end did (B101): the stream let go, the worker disconnected (so it
    // registers again), and its `Deregister` after the bad message dropped, not forgetting the
    // worker before what it sent is sorted out.
    let (hub, db, mut client) = connected().await;
    let (_to_master, _stream, _assign) = assigned_one(&hub, &db, &mut client).await;
    let outbound = hub.sessions.current(&WorkerId::new("w1")).unwrap();
    let mut messages = vec![
        worker_message::Message::Rejected(pb::Rejected {
            attempt_id: "01a00000-0000-7000-8000-000000000001".to_owned(),
            reason: 999,
            ..pb::Rejected::default()
        }),
        worker_message::Message::Deregister(pb::Deregister {}),
    ];
    hub.queue_results(&WorkerId::new("w1"), &outbound, &mut messages);
    Box::pin(hub.round_results((hub.clock)())).await.unwrap();
    assert!(!hub.sessions.has(&WorkerId::new("w1")), "the stream let go");
    assert_eq!(
        db.workers().await.unwrap()[0].state,
        schedr_model::WorkerState::Disconnected,
        "disconnected, not forgotten by the `Deregister` after it"
    );
}

#[tokio::test]
async fn nothing_of_a_worker_counts_in_the_round_after_its_message_ended_its_stream() {
    // Codex's review of M5.2c: a malformed `Finished` fails the batch, then alone ends the
    // worker's stream; its `Deregister` after it must not then forget the worker.
    let (hub, db, mut client) = connected().await;
    let (_to_master, _stream, assign) = assigned_one(&hub, &db, &mut client).await;
    let outbound = hub.sessions.current(&WorkerId::new("w1")).unwrap();
    let mut messages = vec![
        worker_message::Message::Finished(pb::Finished {
            attempt_id: assign.attempt_id.clone(),
            status: 999,
            ..pb::Finished::default()
        }),
        worker_message::Message::Deregister(pb::Deregister {}),
    ];
    hub.queue_results(&WorkerId::new("w1"), &outbound, &mut messages);
    Box::pin(hub.round_results((hub.clock)())).await.unwrap();
    assert_eq!(
        db.workers().await.unwrap()[0].state,
        schedr_model::WorkerState::Disconnected,
        "disconnected, not forgotten by the `Deregister` after it"
    );
}

#[tokio::test]
async fn a_queued_message_of_a_replaced_stream_is_dropped_once_the_newer_one_ended_too() {
    // Codex's review of M5.2c: the worker registered again (a newer stream), and that one
    // ended before the round, so no stream is in place; the old stream's queued `Deregister`
    // must not count (it would forget the worker the newer stream belongs to).
    let (hub, db, mut client) = connected().await;
    let (_to_master, _stream, _assign) = assigned_one(&hub, &db, &mut client).await;
    let old = hub.sessions.current(&WorkerId::new("w1")).unwrap();
    // A newer registration's stream, ended since.
    let _newer = hub.arrivals.new_stream(&WorkerId::new("w1"));
    hub.core
        .lock()
        .await
        .sessions_mut()
        .remove(&WorkerId::new("w1"), None);
    let mut messages = vec![worker_message::Message::Deregister(pb::Deregister {})];
    hub.queue_results(&WorkerId::new("w1"), &old, &mut messages);
    Box::pin(hub.round_results((hub.clock)())).await.unwrap();
    assert!(
        hub.core().lock().await.is_live(&WorkerId::new("w1")),
        "not forgotten"
    );
}

#[tokio::test]
async fn a_closing_master_queues_nothing_more_for_the_round() {
    // Codex's review of M5.2c: a turn queueing after `close_streams` emptied the queue would
    // keep its stream's sender, and so the stream, open with no round left to take it.
    let (hub, db, mut client) = connected().await;
    let (_to_master, _stream, assign) = assigned_one(&hub, &db, &mut client).await;
    let outbound = hub.sessions.current(&WorkerId::new("w1")).unwrap();
    hub.close_streams();
    hub.queue_results(
        &WorkerId::new("w1"),
        &outbound,
        &mut vec![finished_msg(&assign.attempt_id)],
    );
    assert!(hub.queued_results().is_empty());
}

#[tokio::test]
async fn a_result_counted_in_a_failed_group_isnt_counted_again_when_redone() {
    // M4B.3: the `Finished`s' group fails after its attempt's end was written (its second
    // write); redone alone, the end is counted once, not once for the rolled-back try too.
    let (hub, db, mut client) = connected().await;
    let (to_master, _stream, assign) = assigned_one(&hub, &db, &mut client).await;
    let id = assign.attempt_id.as_str();
    in_one_turn(&hub, &db, &to_master, vec![started_msg(id)], || {}).await;
    in_one_turn(&hub, &db, &to_master, vec![finished_msg(id)], || {
        db.fail_write(2);
    })
    .await;
    let attempt = db.attempt(&AttemptId::new(id)).await.unwrap().unwrap();
    assert_eq!(attempt.status, Some(schedr_model::AttemptStatus::Success));
    assert_eq!(
        db.writes(),
        2 + 4,
        "failed after its first write, then redone whole"
    );
    assert_eq!(successes(&hub), 1);
}

#[tokio::test]
async fn a_group_whose_commit_answer_was_lost_is_read_back_once_and_counted_once() {
    // M4B.3: the `Finished`s' commit stores but its answer is lost; read back by its last
    // message, it stands: acknowledged, counted once, not redone.
    let (hub, db, mut client) = connected().await;
    let (to_master, mut stream, assign) = assigned_one(&hub, &db, &mut client).await;
    let id = assign.attempt_id.as_str();
    in_one_turn(&hub, &db, &to_master, vec![started_msg(id)], || {}).await;
    let commits = in_one_turn(&hub, &db, &to_master, vec![finished_msg(id)], || {
        db.lose_commit_answer();
    })
    .await;
    assert_eq!(commits, 1, "not redone");
    assert_eq!(successes(&hub), 1);
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::FinishedAck(_)
    ));
}

#[tokio::test]
async fn a_group_cut_off_unstored_isnt_taken_as_stored_by_a_message_that_changed_nothing() {
    // Grok's review of M4B.3: read back by its last message, already ended before, a group
    // whose commit never landed was taken as stored: the fresh result acknowledged and lost.
    let (hub, db, mut client) = connected().await;
    let (to_master, _stream, ended, load) = one_ended_one_started(&hub, &db, &mut client).await;
    let turn = vec![finished_msg(&load), finished_msg(&ended)];
    in_one_turn(&hub, &db, &to_master, turn, || db.lose_commit_unstored()).await;
    let attempt = db.attempt(&AttemptId::new(&load)).await.unwrap().unwrap();
    assert_eq!(
        attempt.status,
        Some(schedr_model::AttemptStatus::Success),
        "redone"
    );
    assert_eq!(successes(&hub), 2);
}

#[tokio::test]
async fn a_group_that_landed_is_counted_though_its_last_message_changed_nothing() {
    // Grok's review of M4B.3: the commit stored, its answer lost, and its last message (an
    // attempt the master doesn't know) changed nothing: it was taken as not stored, and the
    // stored end was never counted.
    let (hub, db, mut client) = connected().await;
    let (to_master, _stream, _ended, load) = one_ended_one_started(&hub, &db, &mut client).await;
    let unknown = "01a00000-0000-7000-8000-000000000000";
    let turn = vec![finished_msg(&load), finished_msg(unknown)];
    let commits = in_one_turn(&hub, &db, &to_master, turn, || db.lose_commit_answer()).await;
    assert_eq!(commits, 1, "read back as stored, not redone");
    assert_eq!(successes(&hub), 2);
}

#[tokio::test]
async fn a_turn_lets_the_stream_go_when_the_master_stops() {
    // Grok's review of M4B.3: a failed group's eleventh message, carried to the next turn,
    // waited for the master to lead again, deaf to its stopping: tonic's graceful shutdown
    // waited on the stream. Since M5.2cB a turn queues them for a round, holding the stream's
    // sender, and a master not leading runs no round: closing lets them go, the stream ends.
    let (hub, db, mut client) = connected().await;
    // What holds the core before the worker's stream: its serving task holds it too.
    let before = Arc::strong_count(&hub.core);
    let (to_master, mut stream, assign) = assigned_one(&hub, &db, &mut client).await;
    let id = assign.attempt_id.as_str();
    let turn: Vec<_> = (0..11).map(|_| started_msg(id)).collect();
    let core = hub.core();
    let busy = core.lock().await;
    for message in turn {
        to_master.send(wrap(message)).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    db.fail_write(1);
    hub.set_leading(false);
    drop(busy);
    drop(core);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!hub.queued_results().is_empty(), "queued for a round");
    hub.close_streams();
    // Their senders let go: a worker that stopped reading (its buffer full, the closing status
    // not sent) has its stream end only once no sender of it is left.
    assert!(hub.queued_results().is_empty(), "let go with the streams");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while Arc::strong_count(&hub.core) > before {
        assert!(
            std::time::Instant::now() < deadline,
            "the stream's task still waits after close_streams"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The worker's stream ends: no sender of it is left.
    let ended = tokio::time::timeout(Duration::from_secs(5), async {
        while let Ok(Some(_)) = stream.message().await {}
    })
    .await;
    assert!(
        ended.is_ok(),
        "the worker's stream ends after close_streams"
    );
}

#[tokio::test]
async fn a_landed_group_whose_answer_was_lost_still_sends_its_cancels() {
    // Grok's review of M4B.3: read back as stored, a `Started` group sent nothing, dropping
    // the cancel of a `Started` for an attempt that isn't the worker's to run.
    let (hub, db, mut client) = connected().await;
    let (to_master, mut stream, assign) = assigned_one(&hub, &db, &mut client).await;
    let unknown = "01a00000-0000-7000-8000-000000000000";
    let turn = vec![started_msg(&assign.attempt_id), started_msg(unknown)];
    let commits = in_one_turn(&hub, &db, &to_master, turn, || db.lose_commit_answer()).await;
    assert_eq!(commits, 1, "read back as stored, not redone");
    let cancelled = loop {
        if let master_message::Message::CancelAttempt(cancel) = next(&mut stream).await {
            break cancel.attempt_id;
        }
    };
    assert_eq!(cancelled, unknown);
}

#[tokio::test]
async fn a_round_handles_at_most_ten_messages_alone_and_leaves_the_rest_in_order_for_the_next() {
    // M5.2cB (as Grok's review of M4B.3 for a turn): messages handled one by one, each its own
    // transaction, hold the lock; past ten a round, the rest wait at the queue's front.
    let (hub, db, mut client) = connected().await;
    let (_to_master, _stream, _assign) = assigned_one(&hub, &db, &mut client).await;
    let outbound = hub.sessions.current(&WorkerId::new("w1")).unwrap();
    let rejected = |n: u32| {
        worker_message::Message::Rejected(pb::Rejected {
            attempt_id: format!("01a00000-0000-7000-8000-0000000000{n:02}"),
            reason: pb::RejectReason::NoFreeSlot.into(),
            ..pb::Rejected::default()
        })
    };
    let mut messages: Vec<_> = (0..12).map(rejected).collect();
    hub.queue_results(&WorkerId::new("w1"), &outbound, &mut messages);
    Box::pin(hub.round_results((hub.clock)())).await.unwrap();
    let left: Vec<String> = hub
        .queued_results()
        .iter()
        .map(|r| match &r.message {
            Some(worker_message::Message::Rejected(r)) => r.attempt_id.clone(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(
        left,
        [
            "01a00000-0000-7000-8000-000000000010",
            "01a00000-0000-7000-8000-000000000011"
        ]
    );
    Box::pin(hub.round_results((hub.clock)())).await.unwrap();
    assert!(hub.queued_results().is_empty(), "the next round's");
}

/// M5.2f: trigger messages are timed as their own part of a turn, the rest not.
#[test]
fn trigger_messages_are_told_apart() {
    use worker_message::Message;
    assert!(is_trigger_message(&Message::TriggerEvent(
        pb::TriggerEvent::default()
    )));
    assert!(is_trigger_message(&Message::TriggerPoked(
        pb::TriggerPoked::default()
    )));
    assert!(is_trigger_message(&Message::TriggerStopped(
        pb::TriggerStopped::default()
    )));
    assert!(!is_trigger_message(&Message::Heartbeat(
        pb::Heartbeat::default()
    )));
}

/// agy's review of M5.3i (rule D): once the master closes, a stream's end waiting behind its
/// results queues nothing holding its session.
#[tokio::test]
async fn a_stream_ending_while_the_master_closes_queues_nothing() {
    let (hub, _db, mut client) = connected().await;
    let (_live, _stream) = live_w1(&mut client).await;
    let session = hub.sessions.current(&WorkerId::new("w1")).unwrap();
    hub.queue_results(
        &WorkerId::new("w1"),
        &session,
        &mut vec![finished_msg("a1")],
    );
    hub.close_streams();
    let core = hub.core();
    let mut core = core.lock().await;
    // As `serve_stream` would, its results still waiting: here, the queue emptied by closing.
    hub.queued_results().push(QueuedResult {
        worker_id: WorkerId::new("w1".to_owned()),
        stream: Arc::clone(&session),
        message: Some(finished_msg("a2")),
    });
    hub.stream_ended(&mut core, &WorkerId::new("w1"), &session)
        .await;
    assert!(
        hub.queued_results().iter().all(|r| r.message.is_some()),
        "no end queued while closing"
    );
}

/// Decision note 53: a task assignment the worker holds unstarted (waiting in its queue) keeps it
/// unsettled, so B240 never takes it for never started, while a trigger's cancel the worker
/// processed after it counts as handled at once.
#[tokio::test]
async fn a_cancel_processed_behind_a_held_assignment_counts_and_the_held_one_stays_unsettled() {
    use crate::core::stream_read::TriggerWord;
    let (hub, _db, mut client) = connected().await;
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
    hub.deliver(vec![Outgoing {
        worker_id: WorkerId::new("w1".to_owned()),
        message: pb::MasterMessage {
            message: Some(master_message::Message::CancelTrigger(pb::CancelTrigger {
                instance_id: "t1".to_owned(),
            })),
            clock: None,
        },
        stream: None,
    }]);
    let number = loop {
        let message = stream.message().await.unwrap().unwrap();
        if matches!(
            message.message,
            Some(master_message::Message::CancelTrigger(_))
        ) {
            break message.clock.unwrap().sequence;
        }
    };
    // As if an assignment had gone out just before the cancel, and waits in the worker's queue.
    let session = hub.arrivals.latest_stream(&WorkerId::new("w1")).unwrap();
    let queued = HoldId::parse("a1_1");
    hub.arrivals
        .assigned(&WorkerId::new("w1"), session, &queued, number - 1);
    to_master
        .send(pb::WorkerMessage {
            message: Some(worker_message::Message::Heartbeat(pb::Heartbeat {
                running_triggers: vec!["t1".to_owned()],
                ..pb::Heartbeat::default()
            })),
            clock: Some(pb::WorkerClock {
                sequence: 1,
                handled_sequence: number,
                heard_sequence: number,
                held_sequences: vec![number - 1],
            }),
        })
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
    .expect("the cancel processed behind the held assignment counts");
    assert!(
        !hub.arrivals.never_started(&WorkerId::new("w1"), &queued),
        "held, it may still start"
    );
}

/// agy's second review of decision note 53: a `TriggerStopped` read on a stream holds its run
/// (the stream's word is that a stop waits) until its turn has handled it.
#[tokio::test]
async fn a_stop_read_on_a_stream_waits_until_its_turn_handles_it() {
    use crate::core::stream_read::TriggerWord;
    let (hub, _db, mut client) = connected().await;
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
    let core = hub.core();
    let busy = core.lock().await;
    let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        instance_id: "t1".to_owned(),
        ..pb::TriggerStopped::default()
    });
    to_master.send(numbered(stopped, 1, 1)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while hub.arrivals.trigger_word(
            &WorkerId::new("w1"),
            &TriggerInstanceId::new("t1"),
            crate::core::stream_read::StreamOf::ItsProcess,
        ) != TriggerWord::StopWaits
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("read, waiting to be handled");
    drop(busy);
    tokio::time::timeout(Duration::from_secs(5), async {
        while hub.arrivals.trigger_word(
            &WorkerId::new("w1"),
            &TriggerInstanceId::new("t1"),
            crate::core::stream_read::StreamOf::ItsProcess,
        ) == TriggerWord::StopWaits
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("handled, no longer waiting");
}

/// M5.2cB: a message served alone while its worker's results wait for the round is queued
/// behind them, so a `Deregister` never overtakes the `Finished` sent before it (B364: the
/// turn tests reached this only when a round was slow).
#[tokio::test]
async fn a_message_behind_waiting_results_is_queued_after_them() {
    let (hub, _db, mut client) = connected().await;
    let (_live, _stream) = live_w1(&mut client).await;
    let session = hub.sessions.current(&WorkerId::new("w1")).unwrap();
    hub.queue_results(
        &WorkerId::new("w1"),
        &session,
        &mut vec![finished_msg("a1")],
    );
    let (end, took) = hub
        .alone_served(
            &WorkerId::new("w1"),
            &session,
            worker_message::Message::Deregister(pb::Deregister {}),
        )
        .await;
    assert!(matches!(end, TurnEnd::Goes));
    assert_eq!(took, std::time::Duration::ZERO, "not served now");
    let queued: Vec<_> = hub
        .queued_results()
        .iter()
        .map(|r| r.message.clone())
        .collect();
    assert_eq!(
        queued,
        vec![
            Some(finished_msg("a1")),
            Some(worker_message::Message::Deregister(pb::Deregister {}))
        ]
    );
}
