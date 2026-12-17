//! Tests of a shutdown: draining, interrupting and deregistering.

use pretty_assertions::assert_eq;
use schedr_model::{WorkId, WorkerId};

use super::*;

#[tokio::test]
async fn a_shutdown_drains_interrupts_what_still_runs_and_deregisters() {
    let mut waiting = task_json(&json!({"kind": "python"}));
    waiting["id"] = json!("wait");
    let script = vec![assign("a1", &waiting, "sync.py", false)];
    let (requests, shutdown) = watch::channel(0);
    let done = |m: &[pb::WorkerMessage]| {
        shut_down_when(kinds(m).contains(&"started"), &requests);
        kinds(m).contains(&"leaving")
    };
    let (seen, left) = against_script_with(2, Start::With(vec![]), script, done, |agent| {
        // No grace: the running attempt is interrupted as soon as the drain starts.
        agent.settings.drain.grace = Duration::ZERO;
        agent.shutdown = Some(shutdown);
    })
    .await;
    assert_eq!(
        kinds(&seen),
        [
            "register",
            "started",
            "draining",
            "finished: interrupted",
            "leaving"
        ]
    );
    assert_eq!(left, ["a1"], "unacknowledged, it stays in the journal");
}

#[tokio::test]
async fn a_draining_agent_rejects_assignments_and_says_so_again_after_a_reconnect() {
    let python = task_json(&json!({"kind": "python"}));
    let script = vec![assign("a1", &python, "sync.py", false)];
    let (seen, _) = against_script_with(
        2,
        Start::With(vec![]),
        script,
        |m| kinds(m).len() >= 3,
        |agent| {
            agent.drain = Some(Drain::new(
                Instant::now(),
                DrainPeriods {
                    grace: Duration::from_secs(600),
                    ..DrainPeriods::default()
                },
            ));
            // Something still runs: the drain isn't over.
            agent.running.insert(WorkId::new("other"), Stops::new().0);
        },
    )
    .await;
    assert_eq!(kinds(&seen), ["register", "draining", "rejected: draining"]);
    let heartbeat = seen.iter().find_map(|m| match m.message.as_ref()? {
        worker_message::Message::Heartbeat(h) => Some(h.free_slots),
        _ => None,
    });
    assert!(heartbeat.is_none_or(|free| free == 0), "{heartbeat:?}");
}

#[test]
fn a_second_shutdown_request_interrupts_at_once() {
    let settings_dir = TempDir::new().unwrap();
    let settings = AgentSettings {
        discovered: Vec::new(),
        worker_id: WorkerId::new("w1"),
        queues: vec![],
        slots: 1,
        queue_depth: 0,
        watcher_slots: 2,
        setup: WorkerSetup {
            roots: BTreeMap::new(),
            parse_only: BTreeMap::new(),
            script_roots: BTreeMap::new(),
            interpreters: BTreeMap::default(),
            python: PathBuf::from("python3"),
            agent_env: BTreeMap::new(),
            pass_env: vec![],
            log_dir: settings_dir.path().join("logs"),
            connection_dir: settings_dir.path().join("connections"),
            memory: crate::memory::MemoryWatch::default(),
            timeouts: crate::attempt::WorkerTimeouts::default(),
            fork_server: None,
            extensions: crate::extensions::Plugins::new(),
            live_logs: crate::logs::LiveLogs::default(),
        },
        poll_interval: Duration::from_millis(20),
        settle_time: Duration::ZERO,
        journal_dir: settings_dir.path().join("journal"),
        code_dir: settings_dir.path().join("code"),
        drain: DrainPeriods {
            grace: Duration::from_secs(600),
            ..DrainPeriods::default()
        },
        log_endpoint: String::new(),
        node: NodeIdentity::default(),
        secrets: Arc::new(crate::secrets::SecretStores::none()),
    };
    let mut agent = Agent::new(settings, Fake::default(), "i1".to_owned());
    assert!(!agent.on_shutdown(0));
    let (stop, mut stopped) = Stops::new();
    agent.running.insert(WorkId::new("a1"), stop);
    assert!(agent.on_shutdown(1));
    assert_eq!(
        agent.drain_step(Acks::Awaited),
        DrainStep::Wait,
        "600 s of grace"
    );
    assert!(!agent.on_shutdown(2));
    assert_eq!(agent.drain_step(Acks::Awaited), DrainStep::Interrupt);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    assert_eq!(
        runtime.block_on(stopped.next_reason()),
        StopReason::Interrupted
    );
}

/// Codex's review of M5.2d: a forced drain interrupts the running attempts; a start still
/// being journaled must be interrupted too, or it launches once its record is on disk.
#[tokio::test]
async fn a_forced_drain_interrupts_a_start_still_being_journaled() {
    let dir = tempfile::tempdir().unwrap();
    let mut agent = offline_agent(dir.path());
    agent.starting.insert(
        WorkId::new("a1"),
        Starting {
            sequence: None,
            wait_step: false,
            stop: None,
            expired: false,
        },
    );
    assert!(agent.on_shutdown(1));
    assert!(!agent.on_shutdown(2), "forced");
    agent.drain_step(Acks::Awaited);
    assert_eq!(
        agent.starting.get("a1").and_then(|s| s.stop),
        Some(StopReason::Interrupted)
    );
}

#[tokio::test]
async fn a_drain_stops_a_task_early_enough_for_one_try_of_its_cleanup() {
    // A grace of 30 s and a cleanup of 60 s: stopped at once. The other task has until 25 s.
    let mut with_cleanup = task_with_cleanup(60_000);
    with_cleanup["id"] = json!("wait");
    let mut plain = task_json(&json!({"kind": "python"}));
    plain["id"] = json!("wait");
    let script = vec![
        assign("a1", &with_cleanup, "sync.py", false),
        assign("a2", &plain, "sync.py", false),
    ];
    let (requests, shutdown) = watch::channel(0);
    let done = |m: &[pb::WorkerMessage]| {
        let both = ["a1", "a2"].iter().all(|id| started_at(m, id).is_some());
        shut_down_when(both, &requests);
        kinds(m).contains(&"finished: interrupted")
    };
    let (seen, _) = against_script_with(2, Start::With(vec![]), script, done, |agent| {
        agent.shutdown = Some(shutdown);
    })
    .await;
    assert_eq!(result_in(&seen).attempt_id, "a1");
}

#[tokio::test]
async fn a_drain_doesnt_wait_for_a_held_cleanup_but_does_for_its_task() {
    let done = |_: &[pb::WorkerMessage]| true;
    against_script_with(2, Start::With(vec![]), vec![], done, |agent| {
        let (stop, _) = Stops::new();
        agent.running.insert(WorkId::new("a1"), stop);
        let (gate, _passes) = watch::channel(Gate::Held);
        agent.gates.insert(WorkId::new("a1"), gate);
        assert_eq!(agent.drain_running(), 1, "its task is still being stopped");
        let ended = pb::Finished::default();
        agent.cleaning.insert(WorkId::new("a1"), ended);
        assert_eq!(agent.drain_running(), 0);
    })
    .await;
}

#[tokio::test]
async fn a_stop_ends_a_session_whose_stream_never_opens() {
    // B151: opening the stream waited for the master (up to a lease) without hearing a stop.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    // Accepts and holds each connection, answering nothing: the stream never opens.
    let held = tokio::spawn(async move {
        let mut sockets = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            sockets.push(socket);
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let mut agent = offline_agent(dir.path());
    agent.settings.drain.grace = Duration::ZERO;
    let (requests, shutdown) = watch::channel(0);
    agent.shutdown = Some(shutdown);
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_lazy();
    let asking = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let _ = requests.send(2);
        tokio::time::sleep(Duration::from_secs(60)).await;
    });
    let ended = tokio::time::timeout(
        Duration::from_secs(10),
        agent.session(MasterClient::new(channel)),
    )
    .await;
    asking.abort();
    held.abort();
    assert!(
        matches!(ended, Ok(SessionEnd::Stopped)),
        "the session didn't end on the stop: {:?}",
        ended.map(|end| matches!(end, SessionEnd::Lost(_)))
    );
}

#[tokio::test]
async fn a_stop_while_connecting_waits_for_an_unacknowledged_result() {
    // Grok's review of B151: a drain finished at once while the stream opened, though a
    // result was still to be acknowledged.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let held = tokio::spawn(async move {
        let mut sockets = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            sockets.push(socket);
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let mut agent = offline_agent(dir.path());
    agent.settings.drain.grace = Duration::from_secs(30);
    let JournalRecord::Finished(finished) = success("a1") else {
        unreachable!()
    };
    agent.unacked.insert(WorkId::new("a1"), finished);
    let (requests, shutdown) = watch::channel(0);
    agent.shutdown = Some(shutdown);
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_lazy();
    let asking = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let _ = requests.send(1);
        tokio::time::sleep(Duration::from_secs(60)).await;
    });
    let ended = tokio::time::timeout(
        Duration::from_secs(2),
        agent.session(MasterClient::new(channel)),
    )
    .await;
    asking.abort();
    held.abort();
    assert!(ended.is_err(), "it stopped with the result unacknowledged");
}

/// Decision 509: a drain gives the queue back, withdrawn.
#[tokio::test]
async fn a_drain_gives_the_queue_back() {
    let (requests, shutdown) = watch::channel(0);
    let master = Scripted {
        script: [vec![registered()], waits(&["a1"]), quick(&["a2"])].concat(),
        ..Scripted::default()
    };
    let (seen, _) = against_master(
        1,
        Start::With(vec![]),
        master,
        |sent| {
            // a1 runs and a2, behind it, is in the queue.
            let queued = sent.iter().any(|m| match &m.message {
                Some(worker_message::Message::Heartbeat(beat)) => beat.queue_head_age_ms > 0,
                _ => false,
            });
            shut_down_when(queued && started_at(sent, "a1").is_some(), &requests);
            !rejected_as(sent, pb::RejectReason::Withdrawn).is_empty()
        },
        |agent| {
            agent.settings.queue_depth = 1;
            agent.shutdown = Some(shutdown);
        },
    )
    .await;
    assert_eq!(rejected_as(&seen, pb::RejectReason::Withdrawn), ["a2"]);
    assert_eq!(started_at(&seen, "a2"), None);
}

/// B300: a drain with a result unacknowledged waits for the connection under way, as for the
/// stream's opening; it exited at its first tick.
#[tokio::test]
async fn a_drain_with_a_result_to_send_waits_for_the_connection() {
    let dir = tempfile::tempdir().unwrap();
    let mut agent = offline_agent(dir.path());
    agent.settings.drain.grace = Duration::from_secs(30);
    let JournalRecord::Finished(finished) = success("a1") else {
        unreachable!()
    };
    agent.unacked.insert(WorkId::new("a1"), finished);
    let (requests, shutdown) = watch::channel(0);
    requests.send(1).unwrap();
    let connected = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = connected.clone();
    let connect = move |_limit: Option<Duration>| {
        let seen = seen.clone();
        async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            seen.store(true, std::sync::atomic::Ordering::SeqCst);
            Err("refused".to_owned())
        }
    };
    tokio::time::timeout(Duration::from_secs(30), agent.run(connect, shutdown))
        .await
        .expect("the drain ended");
    let connected = connected.load(std::sync::atomic::Ordering::SeqCst);
    assert!(connected, "the connection under way was dropped");
}

/// B357: a drain with nothing to send ends while a connection is still under way, the master
/// never answering (reached before only when a test's shutdown came mid-connection).
#[tokio::test]
async fn a_drain_with_nothing_to_send_ends_while_still_connecting() {
    let dir = tempfile::tempdir().unwrap();
    let mut agent = offline_agent(dir.path());
    let (requests, shutdown) = watch::channel(0);
    requests.send(1).unwrap();
    let connect =
        |_limit: Option<Duration>| std::future::pending::<Result<MasterClient<Channel>, String>>();
    tokio::time::timeout(Duration::from_secs(30), agent.run(connect, shutdown))
        .await
        .expect("the drain ended without the master");
}
