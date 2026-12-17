//! Tests of a session with the master: registering, heartbeats, the master's clock and the deadlines.

use pretty_assertions::assert_eq;
use schedr_model::WorkId;

use super::*;

#[tokio::test]
async fn the_agent_registers_parses_its_root_and_runs_a_task_to_the_end() {
    let world = world().await;
    let db = world.db.clone();
    eventually(&world, "the DAGs to be parsed", || {
        let db = db.clone();
        async move { dag_ids(&db).await == ["sync", "wait"] }
    })
    .await;
    assert_eq!(world.fake.parsed.lock().unwrap()[0], ["sync.py", "wait.py"]);

    trigger(&db, "sync").await;
    eventually(&world, "the run to succeed", || {
        let db = db.clone();
        async move { run_state(&db, "sync").await == Some(RunState::Success) }
    })
    .await;
    shut_down(world).await;
}

#[tokio::test]
async fn a_result_sent_again_fits_the_limit_the_master_has_now() {
    // B47: a result journalled under a larger limit, reported to a master accepting less:
    // sent as stored, it would end the stream on every send.
    let big = JournalRecord::Finished(pb::Finished {
        attempt_id: "old-1".to_owned(),
        status: pb::AttemptStatus::Success.into(),
        output_json: vec![b'1'; 4096],
        ..pb::Finished::default()
    });
    let registered = to_worker(master_message::Message::Registered(pb::Registered {
        drained: false,
        script_uses: Vec::new(),
        max_message_size: 1,
        timing: Some(pb::Timing {
            heartbeat_interval_ms: 20,
            lease_timeout_ms: 60_000,
            cancel_grace_ms: 1000,
        }),
        decisions: vec![pb::JournalDecision {
            cleanup_from: 0,
            attempt_id: "old-1".to_owned(),
            decision: pb::AttemptDecision::Continue.into(),
        }],
    }));
    let finished = |m: &[pb::WorkerMessage]| -> Vec<pb::Finished> {
        m.iter()
            .filter_map(|m| match &m.message {
                Some(worker_message::Message::Finished(f)) => Some(f.clone()),
                _ => None,
            })
            .collect()
    };
    // Its `Continue`, then a resend.
    let done = |m: &[pb::WorkerMessage]| finished(m).len() >= 2;
    let start = Start::With(vec![("old-1", big)]);
    let (seen, left) = against_script(2, start, vec![registered], done).await;
    for sent in finished(&seen) {
        assert_eq!(sent.status, i32::from(pb::AttemptStatus::Failed));
        assert_eq!(sent.error_kind, "output_too_large");
        assert_eq!(sent.output_json, Vec::<u8>::new());
    }
    assert_eq!(left, ["old-1"]);
}

#[tokio::test]
async fn a_result_not_acknowledged_is_sent_again_while_the_link_stays_up() {
    // B41: the master failed to store it (a database stall) and keeps the stream; nothing
    // but a reconnect sent it again.
    let registered = to_worker(master_message::Message::Registered(pb::Registered {
        drained: false,
        script_uses: Vec::new(),
        max_message_size: 0,
        timing: Some(pb::Timing {
            heartbeat_interval_ms: 20,
            lease_timeout_ms: 60_000,
            cancel_grace_ms: 1000,
        }),
        decisions: vec![pb::JournalDecision {
            cleanup_from: 0,
            attempt_id: "old-1".to_owned(),
            decision: pb::AttemptDecision::Continue.into(),
        }],
    }));
    let finished = |m: &[pb::WorkerMessage]| {
        m.iter()
            .filter(|m| matches!(m.message, Some(worker_message::Message::Finished(_))))
            .count()
    };
    let start = Start::With(vec![("old-1", success("old-1"))]);
    let done = |m: &[pb::WorkerMessage]| finished(m) >= 3 || heartbeats(m) >= 20;
    let (seen, left) = against_script(1, start, vec![registered], done).await;
    assert!(finished(&seen) >= 3, "{:?}", kinds(&seen));
    // Not with every heartbeat: one interval at least between two sends.
    assert!(heartbeats(&seen) >= 2, "{:?}", kinds(&seen));
    assert_eq!(left, ["old-1"]);
}

#[test]
fn backoffs_have_jitter_between_half_and_all() {
    let backoff = Duration::from_secs(10);
    assert_eq!(jittered(backoff, 0), Duration::from_secs(5));
    assert_eq!(jittered(backoff, u32::MAX), backoff);
    let middle = jittered(backoff, u32::MAX / 2);
    assert!(middle > Duration::from_millis(7_400) && middle < Duration::from_millis(7_600));
    assert!(FIRST_BACKOFF < MAX_BACKOFF);
}

#[tokio::test]
async fn the_workers_warnings_go_after_register_and_on_every_change() {
    let warning = |message: &str| pb::WorkerWarning {
        kind: "fork_server_disabled".to_owned(),
        interpreter: "python".to_owned(),
        message: message.to_owned(),
    };
    let (report, warnings) = watch::channel(vec![warning("at the start")]);
    // The change once the first report was seen, not after a fixed time: on a loaded machine
    // the first report came after it, saw it already, and no second came (B334).
    let first_seen = std::sync::Arc::new(tokio::sync::Notify::new());
    let seen_first = first_seen.clone();
    tokio::spawn(async move {
        seen_first.notified().await;
        report.send_replace(vec![]);
        // Kept: a dropped sender would only stop the reports.
        tokio::time::sleep(Duration::from_secs(60)).await;
    });
    let reported = |m: &[pb::WorkerMessage]| -> Vec<Vec<String>> {
        m.iter()
            .filter_map(|m| match m.message.as_ref()? {
                worker_message::Message::Warnings(w) => {
                    Some(w.warnings.iter().map(|w| w.message.clone()).collect())
                }
                _ => None,
            })
            .collect()
    };
    let (seen, _) = against_script_with(
        1,
        Start::With(vec![]),
        vec![],
        move |m| {
            if !reported(m).is_empty() {
                first_seen.notify_one();
            }
            reported(m).len() >= 2
        },
        |agent| agent.warnings = warnings,
    )
    .await;
    assert_eq!(kinds(&seen)[0], "register");
    assert_eq!(
        reported(&seen),
        [vec!["at the start".to_owned()], Vec::<String>::new()]
    );
}

#[tokio::test]
async fn a_master_wall_clock_far_off_is_warned_of_once_a_session() {
    // Decision 449 (B232): 30 s ahead, past the 2 s threshold: one `clock_skew` warning in the
    // report, however many heartbeats are answered.
    let mut script = silent_master_leased(false, 5000);
    script.truncate(1);
    let master = Scripted {
        script,
        ack_heartbeats: Some(Duration::ZERO),
        wall_ahead_ms: 30_000,
        ..Scripted::default()
    };
    let started = Instant::now();
    let done = move |_: &[pb::WorkerMessage]| started.elapsed() > Duration::from_millis(800);
    let (seen, _) = against_master(1, Start::With(vec![]), master, done, |_| {}).await;
    let reports: Vec<Vec<String>> = seen
        .iter()
        .filter_map(|m| match m.message.as_ref()? {
            worker_message::Message::Warnings(w) => {
                Some(w.warnings.iter().map(|w| w.kind.clone()).collect())
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        reports,
        [vec![], vec!["clock_skew".to_owned()]],
        "{:?}",
        kinds(&seen)
    );
    let beats = seen
        .iter()
        .filter(|m| matches!(m.message, Some(worker_message::Message::Heartbeat(_))))
        .count();
    assert!(beats >= 3, "answered more than once: {:?}", kinds(&seen));
}

#[tokio::test]
async fn heartbeats_go_on_while_a_parse_result_is_uploaded() {
    let timing = to_worker(master_message::Message::Registered(pb::Registered {
        drained: false,
        script_uses: Vec::new(),
        max_message_size: 0,
        timing: Some(pb::Timing {
            heartbeat_interval_ms: 20,
            lease_timeout_ms: 60_000,
            cancel_grace_ms: 1000,
        }),
        decisions: vec![],
    }));
    let master = Scripted {
        script: vec![timing],
        parse_registered: true,
        upload_delay: Duration::from_millis(500),
        ..Scripted::default()
    };
    let during = Arc::clone(&master.during_uploads);
    let uploaded = Arc::clone(&master.during_uploads);
    against_master(
        1,
        Start::With(vec![]),
        master,
        move |_| !uploaded.lock().unwrap().is_empty(),
        |_| {},
    )
    .await;
    // A 500 ms upload at a 20 ms heartbeat: about 25 expected, at least a few under load.
    let counts = during.lock().unwrap().clone();
    assert!(counts[0] >= 5, "heartbeats while uploading: {counts:?}");
}

#[tokio::test]
async fn a_result_past_the_masters_limit_is_sent_as_output_too_large() {
    let registered = to_worker(master_message::Message::Registered(pb::Registered {
        drained: false,
        script_uses: Vec::new(),
        max_message_size: 1,
        timing: None,
        decisions: vec![],
    }));
    let python = task_json(&json!({"kind": "python"}));
    let script = vec![registered, assign("a1", &python, "sync.py", false)];
    let done = |m: &[pb::WorkerMessage]| kinds(m).iter().any(|k| k.starts_with("finished"));
    let (seen, _) = against_script(1, Start::With(vec![]), script, done).await;
    let finished = seen
        .iter()
        .find_map(|m| match &m.message {
            Some(worker_message::Message::Finished(f)) => Some(f),
            _ => None,
        })
        .unwrap();
    assert_eq!(finished.status, i32::from(pb::AttemptStatus::Failed));
    assert_eq!(finished.error_kind, "output_too_large");
    assert_eq!(finished.output_json, Vec::<u8>::new());
    let summary = String::from_utf8(finished.error_summary_json.clone()).unwrap();
    assert!(summary.contains("ResultTooLarge"), "{summary}");
    assert!(summary.contains("[grpc] max_message_size"), "{summary}");
}

#[test]
fn an_unacknowledged_result_is_sent_again_ever_less_often() {
    let mut resends = Resends::default();
    let (a, b) = (WorkId::new("a"), WorkId::new("b"));
    let mut sent_at = Vec::new();
    for beat in 1..=150_u64 {
        // `b` is acknowledged at the 5th heartbeat.
        let unacked: Vec<&WorkId> = if beat < 5 { vec![&a, &b] } else { vec![&a] };
        let due = resends.due(unacked.into_iter()).unwrap();
        if beat == 4 {
            assert_eq!(due, ["a", "b"]);
        }
        assert!(!due.contains(&b) || beat < 5);
        if due.contains(&a) {
            sent_at.push(beat);
        }
    }
    // A heartbeat after the first that found it, then gaps of 2, 4, ... up to the cap.
    assert_eq!(sent_at[..7], [2, 4, 8, 16, 32, 64, 96]);
    assert!(
        sent_at
            .windows(2)
            .all(|w| w[1] - w[0] <= u64::from(MAX_RESEND_GAP))
    );
}

#[tokio::test(start_paused = true)]
async fn heartbeats_missed_while_the_loop_was_stuck_are_not_caught_up() {
    let mut interval = heartbeat_timer(Duration::from_secs(10));
    interval.tick().await;
    tokio::time::advance(Duration::from_secs(300)).await;
    interval.tick().await;
    // The next is a whole period later, not at once.
    let next = tokio::time::timeout(Duration::from_secs(9), interval.tick()).await;
    assert!(next.is_err(), "missed ticks came in a burst");
}

#[test]
fn a_result_sent_again_too_often_gives_the_session_up() {
    let mut resends = Resends::default();
    let a = WorkId::new("a");
    let mut sends = 0;
    let mut beat = 0;
    while let Some(due) = resends.due([&a].into_iter()) {
        beat += 1;
        sends += due.len();
        assert!(beat < 1000, "never given up");
    }
    assert_eq!(sends, usize::try_from(MAX_RESENDS).unwrap());
    // Due a ninth time at the 160th heartbeat (sent at 2, 4, 8, ... 96, 128).
    assert_eq!(beat + 1, 160);
}

#[tokio::test]
async fn a_task_end_sent_again_fits_the_limit_the_master_has_now() {
    // As B47: a result kept under a larger limit, to a master accepting less, would end the
    // stream on every reconnect.
    let big = pb::Finished {
        attempt_id: "a1".to_owned(),
        status: pb::AttemptStatus::Success.into(),
        output_json: vec![b'7'; 1 << 20],
        ..pb::Finished::default()
    };
    let limit = 64 << 10;
    let mut registered = decided("a1", pb::AttemptDecision::Continue);
    if let Some(master_message::Message::Registered(answer)) = &mut registered.message {
        answer.max_message_size = limit;
    }
    let done = |m: &[pb::WorkerMessage]| kinds(m).contains(&"task ended");
    let (seen, _) = against_script_with(2, Start::With(vec![]), vec![registered], done, |agent| {
        agent.cleaning.insert(WorkId::new("a1"), big);
    })
    .await;
    let sent = seen
        .iter()
        .find_map(|m| match m.message.as_ref()? {
            worker_message::Message::TaskEnded(ended) => ended.result.as_ref(),
            _ => None,
        })
        .unwrap();
    assert!(prost::Message::encoded_len(sent) <= usize::try_from(limit).unwrap());
}

#[tokio::test]
async fn a_master_gone_silent_stops_a_task_whose_cleanup_may_move() {
    let stops = Arc::new(Mutex::new(Vec::new()));
    let (seen_stops, stopped) = (Arc::clone(&stops), Arc::clone(&stops));
    let done = move |_: &[pb::WorkerMessage]| !stopped.lock().unwrap().is_empty();
    let script = silent_master_leased(true, STARTS_BEFORE_CUTOFF_MS);
    against_script_with(2, Start::With(vec![]), script, done, |agent| {
        agent.executor.stops = seen_stops;
    })
    .await;
    assert_eq!(*stops.lock().unwrap(), [StopReason::CutOff]);
}

#[tokio::test]
async fn a_stuck_fetch_of_inputs_doesnt_hold_up_the_stop_or_the_heartbeats() {
    let stops = Arc::new(Mutex::new(Vec::new()));
    let (seen_stops, stopped) = (Arc::clone(&stops), Arc::clone(&stops));
    // A lease of several heartbeats: since decision 281 the stream ends at the lease, and the
    // last heartbeats before it may go with it.
    let mut script = silent_master_leased(true, STARTS_BEFORE_CUTOFF_MS);
    let mut other = assign(
        "a2",
        &task_json(&json!({"kind": "python"})),
        "sync.py",
        false,
    );
    let Some(master_message::Message::AssignTask(assigned)) = &mut other.message else {
        panic!("expected an assignment")
    };
    assigned.inputs_external = true;
    script.push(other);
    let master = Scripted {
        script,
        inputs_stuck: true,
        ..Scripted::default()
    };
    // Both, in whatever order a loaded machine gives them: a heartbeat may come after the stop.
    let done = move |seen: &[pb::WorkerMessage]| {
        !stopped.lock().unwrap().is_empty()
            && seen
                .iter()
                .any(|m| matches!(m.message, Some(worker_message::Message::Heartbeat(_))))
    };
    let (seen, _) = against_master(2, Start::With(vec![]), master, done, |agent| {
        agent.executor.stops = seen_stops;
    })
    .await;
    assert_eq!(*stops.lock().unwrap(), [StopReason::CutOff]);
    let beats = seen
        .iter()
        .filter(|m| matches!(m.message, Some(worker_message::Message::Heartbeat(_))))
        .count();
    assert!(beats >= 1, "{:?}", kinds(&seen));
}

#[tokio::test]
async fn an_answer_older_than_the_lease_starts_no_cleanup() {
    // The answer takes longer than the lease it states.
    let mut registered = decided("old-1", pb::AttemptDecision::Continue);
    let Some(master_message::Message::Registered(answer)) = &mut registered.message else {
        panic!("expected a registration")
    };
    answer.timing = Some(pb::Timing {
        heartbeat_interval_ms: 20,
        lease_timeout_ms: 20,
        cancel_grace_ms: 1000,
    });
    let started = Instant::now();
    let done = move |_: &[pb::WorkerMessage]| started.elapsed() > Duration::from_millis(200);
    let cleanups = Arc::new(Mutex::new(Vec::new()));
    let seen_cleanups = Arc::clone(&cleanups);
    let start = Start::Kept(vec![("old-1", JournalRecord::Running(None))]);
    let master = Scripted {
        script: vec![registered],
        answer_after: Duration::from_millis(50),
        ..Scripted::default()
    };
    against_master(2, start, master, done, |agent| {
        agent.executor.cleanups = seen_cleanups;
    })
    .await;
    assert_eq!(*cleanups.lock().unwrap(), Vec::<Vec<CleanupHandle>>::new());
}

#[tokio::test]
async fn a_master_gone_silent_ends_the_stream_and_leaves_other_tasks_running() {
    let stops = Arc::new(Mutex::new(Vec::new()));
    let seen_stops = Arc::clone(&stops);
    let beats = |m: &[pb::WorkerMessage]| {
        m.iter()
            .filter(|m| matches!(m.message, Some(worker_message::Message::Heartbeat(_))))
            .count()
    };
    // Six leases: a stream kept open would have sent fifteen heartbeats (one each 20 ms).
    let started = Instant::now();
    let done = move |_: &[pb::WorkerMessage]| started.elapsed() > Duration::from_millis(300);
    let (seen, _) = against_script_with(
        2,
        Start::With(vec![]),
        silent_master(false),
        done,
        |agent| {
            agent.executor.stops = seen_stops;
        },
    )
    .await;
    assert_eq!(*stops.lock().unwrap(), Vec::<StopReason>::new());
    // Decision 281 (B163): the stream ends at the lease, whatever runs.
    assert!(beats(&seen) < 8, "{} heartbeats", beats(&seen));
}

#[tokio::test]
async fn a_deposed_masters_stream_is_ended_and_nothing_of_it_counts() {
    // Decision 444 (B231): a worker that has heard a master leading with lease epoch 5 ends a
    // stream from one leading with 4, a deposed master still answering: its assignment
    // isn't started.
    let mut script = silent_master_leased(false, 5000);
    let mut task = task_json(&json!({"kind": "python"}));
    task["id"] = json!("deposed");
    script[1] = assign("a1", &task, "sync.py", false);
    let master = Scripted {
        script,
        epoch: 4,
        ..Scripted::default()
    };
    let launched = Arc::new(Mutex::new(Vec::new()));
    let seen_launches = Arc::clone(&launched);
    let started = Instant::now();
    let done = move |_: &[pb::WorkerMessage]| started.elapsed() > Duration::from_millis(600);
    let refused = prometheus_client::metrics::counter::Counter::<u64>::default();
    let counted = refused.clone();
    let (seen, _) = against_master(2, Start::With(vec![]), master, done, |agent| {
        agent.executor.dirs = seen_launches;
        agent.leader_epoch = (5, Some(tokio::time::Instant::now()));
        agent.metrics.older_epoch = counted;
    })
    .await;
    assert!(refused.get() >= 1, "counted (decision 448)");
    assert_eq!(launched.lock().unwrap().len(), 0, "{:?}", kinds(&seen));
    // It did connect and register, more than once (Grok's review: silence passed too): each
    // session ended at the deposed master's `Registered`, before a heartbeat.
    let registers = seen
        .iter()
        .filter(|m| matches!(m.message, Some(worker_message::Message::Register(_))))
        .count();
    assert!(registers >= 1, "{:?}", kinds(&seen));
    assert!(
        !seen
            .iter()
            .any(|m| matches!(m.message, Some(worker_message::Message::Heartbeat(_)))),
        "the session ended at its Registered: {:?}",
        kinds(&seen)
    );
}

#[tokio::test]
async fn a_lower_epoch_is_followed_once_the_higher_has_been_silent_for_a_lease() {
    // Decision 444, a restored database: its epoch set back, every worker would refuse every
    // master. A lease (5 s here) after the last word of epoch 5, epoch 4 is followed.
    let mut script = silent_master_leased(false, 5000);
    let mut task = task_json(&json!({"kind": "python"}));
    task["id"] = json!("restored");
    script[1] = assign("a1", &task, "sync.py", false);
    let master = Scripted {
        script,
        epoch: 4,
        ..Scripted::default()
    };
    let launched = Arc::new(Mutex::new(Vec::new()));
    let seen_launches = Arc::clone(&launched);
    let watched = Arc::clone(&launched);
    let started = Instant::now();
    let done = move |_: &[pb::WorkerMessage]| {
        !watched.lock().unwrap().is_empty() || started.elapsed() > Duration::from_secs(3)
    };
    let (seen, _) = against_master(2, Start::With(vec![]), master, done, |agent| {
        agent.executor.dirs = seen_launches;
        let long_ago = tokio::time::Instant::now()
            .checked_sub(Duration::from_secs(6))
            .unwrap();
        agent.leader_epoch = (5, Some(long_ago));
        agent.lease = Some(Duration::from_secs(5));
    })
    .await;
    assert_eq!(launched.lock().unwrap().len(), 1, "{:?}", kinds(&seen));
}

#[tokio::test]
async fn a_first_registration_older_than_its_lease_isnt_acted_on() {
    // Codex's review of B163: a worker's first session knew no lease yet, took a `Registered`
    // held past it and started the assignment behind it, which the master had taken back.
    let mut task = task_json(&json!({"kind": "python"}));
    task["id"] = json!("cold");
    let mut script = silent_master(false);
    script[1] = assign("a1", &task, "sync.py", false);
    let master = Scripted {
        script,
        answer_after: Duration::from_millis(150),
        ..Scripted::default()
    };
    let started = Instant::now();
    let done = move |_: &[pb::WorkerMessage]| started.elapsed() > Duration::from_millis(500);
    let launched = Arc::new(Mutex::new(Vec::new()));
    let seen_launches = Arc::clone(&launched);
    let (seen, _) = against_master(2, Start::With(vec![]), master, done, |agent| {
        agent.executor.dirs = seen_launches;
    })
    .await;
    assert_eq!(launched.lock().unwrap().len(), 0, "{:?}", kinds(&seen));
    assert!(
        kinds(&seen).iter().all(|k| *k == "register"),
        "{:?}",
        kinds(&seen)
    );
}

#[test]
fn the_reconnect_backoff_stays_under_half_the_masters_lease() {
    // B168: past the lease, a restarted master takes a live worker for lost.
    let max = Duration::from_secs(30);
    assert_eq!(reconnect_cap(max, None), max);
    assert_eq!(reconnect_cap(max, Some(Duration::from_secs(60))), max);
    assert_eq!(
        reconnect_cap(max, Some(Duration::from_secs(4))),
        Duration::from_secs(2)
    );
    // Jitter only shortens a wait.
    for seed in [0, u32::MAX / 2, u32::MAX] {
        assert!(jittered(Duration::from_secs(2), seed) <= Duration::from_secs(2));
    }
}

/// M4.11h: a task's API call not answered on the old stream is sent again once registered on a
/// new one; one its task gave up on is dropped.
#[tokio::test]
async fn an_unanswered_api_call_is_sent_again_on_a_new_stream() {
    let call = |request_id: u64| pb::ApiCall {
        request_id,
        attempt_id: "a1".to_owned(),
        method: "POST".to_owned(),
        path: "/api/v1/events".to_owned(),
        ..pb::ApiCall::default()
    };
    let (waiting, _answer) = tokio::sync::oneshot::channel();
    let (given_up, answer) = tokio::sync::oneshot::channel();
    drop(answer);
    let registered = to_worker(master_message::Message::Registered(
        pb::Registered::default(),
    ));
    let (seen, _) = against_script_with(
        1,
        Start::With(vec![]),
        vec![registered],
        |m| kinds(m).contains(&"api call"),
        |agent| {
            agent.api_calls.insert(1, (call(1), waiting));
            agent.api_calls.insert(2, (call(2), given_up));
        },
    )
    .await;
    let sent: Vec<u64> = seen
        .iter()
        .filter_map(|m| match m.message.as_ref()? {
            worker_message::Message::ApiCall(call) => Some(call.request_id),
            _ => None,
        })
        .collect();
    assert_eq!(sent, [1]);
}

/// Codex's and Grok's reviews of M4.11h: a call's ID is past the last incarnation's, one over
/// the master's limit is answered here, one nobody waits for any more isn't sent.
#[tokio::test]
async fn an_api_call_gets_a_fresh_id_and_one_too_large_or_given_up_isnt_sent() {
    let earlier = super::first_api_call_id();
    let dir = TempDir::new().unwrap();
    let mut agent = offline_agent(dir.path());
    let send = agent.api_send();
    let call = |path: String| pb::ApiCall {
        attempt_id: "a1".to_owned(),
        method: "POST".to_owned(),
        path,
        ..pb::ApiCall::default()
    };
    let _waiting = send(call("/api/v1/events".to_owned()));
    offline_until(&mut agent, |agent| agent.api_calls.len() == 1).await;
    let id = *agent.api_calls.keys().next().unwrap();
    assert!(id > earlier, "{id} after {earlier}");
    drop(send(call("/api/v1/events".to_owned())));
    agent.master_limit = 4096;
    let mut refused = send(call("x".repeat(8192)));
    let answer = loop {
        agent
            .offline(tokio::time::sleep(Duration::from_millis(10)))
            .await;
        if let Ok(answer) = refused.try_recv() {
            break answer;
        }
    };
    assert_eq!(answer.status, 413);
    assert_eq!(
        agent.api_calls.keys().copied().collect::<Vec<_>>(),
        [id],
        "neither the one given up nor the one too large kept to be sent again"
    );
}

#[test]
fn a_reconnect_keeps_the_cutoff_the_last_stamps_set() {
    // Grok's review of D445: the last stamp was 30 s ago in master time, so the cutoff is in
    // about 30 s, not the receipt's 60 s; a new session's opening kept it there only until
    // this fix (it moved out to 60 s). A stamp of the new session counts from then on.
    let dir = TempDir::new().unwrap();
    let mut agent = stamped_long_ago(dir.path(), Duration::from_secs(30));
    assert!(left(agent.lease_deadline()) < Duration::from_secs(31));
    agent.open_session();
    assert!(
        left(agent.lease_deadline()) < Duration::from_secs(31),
        "kept over the reconnect"
    );
    // The session's `Register` (number 0) goes out through its sender, as `session` sends it.
    let (sender, _from_agent) = mpsc::unbounded_channel();
    let to_master = ToMaster::new(sender, agent.master_time.outbox());
    to_master
        .send(wrap(worker_message::Message::Register(
            pb::Register::default(),
        )))
        .unwrap();
    let clock = pb::MasterClock {
        timeline: 8,
        master_ms: 5_000,
        heard_sequence: 0,
        wall_ms: 0,
        lease_epoch: 1,
        sequence: 0,
    };
    agent.heard_master(Some(&clock), &to_master);
    assert!(
        left(agent.lease_deadline()) > Duration::from_secs(55),
        "the new stamp counts"
    );
}

#[test]
fn the_cleanup_gates_read_the_master_time_cutoff() {
    // Grok's review of D445: the deadline the executor's cleanup gates read was the receipt's
    // alone, 60 s out while the master-time cutoff was 30 s.
    let dir = TempDir::new().unwrap();
    let agent = stamped_long_ago(dir.path(), Duration::from_secs(30));
    agent.publish_deadline();
    assert!(left(*agent.deadline.borrow()) < Duration::from_secs(31));
}

#[test]
fn a_worker_past_the_master_time_cutoff_may_be_counted_lost() {
    // M5.2e's 600-case simulator: a start at the instant master time passed its cutoff, the
    // receipt still fresh, ran an attempt the master had ended `lost`. The start checks read
    // the master-time deadline, not only the receipt's.
    let dir = TempDir::new().unwrap();
    assert!(stamped_long_ago(dir.path(), Duration::from_secs(61)).may_be_counted_lost());
    assert!(!stamped_long_ago(dir.path(), Duration::from_secs(30)).may_be_counted_lost());
}

#[test]
fn the_sample_age_grows_while_no_sample_is_kept() {
    // Grok's review of D448: between sessions the gauge stayed at the last sample's age.
    let dir = TempDir::new().unwrap();
    let mut agent = stamped_long_ago(dir.path(), Duration::from_secs(30));
    agent.publish_master_reading();
    let before = agent.metrics.master_sample_age.get();
    assert!(before >= 30.0, "{before}");
    agent.open_session();
    std::thread::sleep(Duration::from_millis(20));
    agent.publish_master_reading();
    assert!(agent.metrics.master_sample_age.get() > before);
}

#[test]
fn a_report_skipped_for_its_size_comes_first_in_the_next_heartbeat() {
    // Codex's third review: sizes 58, 98, 58 against a budget of 116 sent `a` and `c` every
    // time, the cursor past `b`, which never came first.
    let ids = ["a", "b", "c"];
    let sizes = std::collections::BTreeMap::from([("a", 58), ("b", 98), ("c", 58)]);
    let mut cursor: Option<String> = None;
    let mut sent = std::collections::BTreeMap::<&str, u32>::new();
    for _ in 0..6 {
        let at = super::start_after(&ids, cursor.as_deref());
        let order: Vec<&str> = ids[at..].iter().chain(&ids[..at]).copied().collect();
        let order_sizes: Vec<usize> = order.iter().map(|id| sizes[id]).collect();
        let taken = super::within_budget(&order_sizes, 116);
        for (id, take) in order.iter().zip(&taken) {
            if *take {
                *sent.entry(id).or_default() += 1;
            }
        }
        cursor = super::cursor_after(&order, &taken).or(cursor);
    }
    assert!(sent.get("b").copied().unwrap_or(0) >= 2, "{sent:?}");
    assert_eq!(
        super::cursor_after(&["a", "b"], &[true, false]),
        Some("a".to_owned())
    );
    assert_eq!(
        super::cursor_after(&["a", "b"], &[true, true]),
        Some("b".to_owned())
    );
    assert_eq!(super::cursor_after(&[], &[]), None);
}

/// Codex's review of M5.2i5: allowed figures could pass the master's limit, and it would end
/// the stream. A version past the heartbeat's budget is dropped for the minute, said as an
/// event; one that fits is sent.
#[tokio::test]
async fn figures_past_the_heartbeats_budget_are_dropped_and_said() {
    let dir = TempDir::new().unwrap();
    let mut agent = offline_agent(dir.path());
    agent.master_limit = 4096;
    let declarations: schedr_model::extension::Declarations = serde_json::from_value(
        serde_json::json!({"metrics": [{"name": "m", "kind": "counter", "help": "M",
                                        "labels": [{"name": "pod"}]}]}),
    )
    .unwrap();
    let figures = &agent.metrics.extensions;
    figures.declare("wide", "1", declarations.clone(), 100);
    figures.declare("narrow", "1", declarations, 100);
    for n in 0..50 {
        let point = schedr_model::extension::MetricPoint {
            name: "m".to_owned(),
            labels: [("pod".to_owned(), format!("{n:0>100}"))].into(),
            value: 1.0,
        };
        figures.observe("wide", "1", &point).unwrap();
    }
    let sent = agent.extension_figures();
    let names: Vec<String> = sent
        .iter()
        .map(|json| {
            serde_json::from_slice::<serde_json::Value>(json).unwrap()["extension"].to_string()
        })
        .collect();
    assert_eq!(names, ["\"narrow\""]);
    let events = agent.metrics.extensions.take_events();
    assert_eq!(events.len(), 1);
    assert_eq!(
        (events[0].extension.as_str(), events[0].kind),
        ("wide", schedr_model::extension::EventKind::Dropped)
    );
}

/// DN19: what discovery found goes in the first heartbeat, though `new` gives the agent
/// default metrics before the role's replace them (the events were lost with them).
#[tokio::test]
async fn discoverys_events_reach_the_first_heartbeat() {
    let dir = TempDir::new().unwrap();
    let mut agent = offline_agent(dir.path());
    agent.settings.discovered = vec![schedr_model::extension::ExtensionEvent::now(
        "broken",
        None,
        schedr_model::extension::EventKind::Skipped,
        "its --describe ended with exit status: 3",
    )];
    // As `new` does with defaults, then the role with its own.
    let agent = agent
        .with_metrics(AgentMetrics::default())
        .with_metrics(AgentMetrics::default());
    let beat = agent.heartbeat_message();
    let Some(worker_message::Message::Heartbeat(heartbeat)) = beat.message else {
        panic!("a heartbeat");
    };
    assert_eq!(heartbeat.extension_events_json.len(), 1);
}

/// B297: a master's address that accepts and says nothing: the opening ends at the
/// registration's limit, with no lease known or one; it waited forever, or for a lease.
#[rstest::rstest]
#[tokio::test]
async fn a_silent_masters_session_ends_before_a_registration(
    #[values(None, Some(Duration::from_mins(1)))] lease: Option<Duration>,
) {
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
    agent.settings.setup.timeouts.register = Duration::from_millis(300);
    agent.lease = lease;
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_lazy();
    let ended = tokio::time::timeout(
        Duration::from_secs(5),
        agent.session(MasterClient::new(channel)),
    )
    .await
    .expect("the session ended at the limit");
    held.abort();
    assert!(matches!(ended, SessionEnd::Lost(reason) if reason == NOT_REGISTERED));
}

/// A slow master gets longer at each try that ended silent (B297); what it says is judged by the
/// lease alone (agy's review), and the limit is gone once it registered the worker.
#[tokio::test]
async fn the_registrations_limit_doubles_and_only_waits_end_by_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut agent = offline_agent(dir.path());
    agent.settings.setup.timeouts.register = Duration::from_secs(10);
    let opened = agent.heard;
    for (tries, seconds) in [(0, 10), (1, 20), (3, 80)] {
        agent.silent_tries = tries;
        let at = agent.unregistered_at(opened).unwrap();
        assert_eq!(at - opened, Duration::from_secs(seconds));
    }
    agent.lease = Some(Duration::from_mins(1));
    assert_eq!(
        agent.silent_at(opened).unwrap() - opened,
        Duration::from_mins(1)
    );
    agent.registered = true;
    assert_eq!(agent.unregistered_at(opened), None);
}

/// B296: connecting takes a quarter of the lease at most, so other tries fit in it.
#[tokio::test(start_paused = true)]
async fn connecting_takes_a_quarter_of_the_lease_at_most() {
    let dir = tempfile::tempdir().unwrap();
    let mut agent = offline_agent(dir.path());
    agent.lease = Some(Duration::from_secs(4));
    let (requests, shutdown) = watch::channel(0);
    let tries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = tries.clone();
    let connect = move |limit: Option<Duration>| {
        assert_eq!(limit, Some(Duration::from_secs(1)));
        seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        std::future::pending::<Result<MasterClient<Channel>, String>>()
    };
    let _ = tokio::time::timeout(Duration::from_secs(4), agent.run(connect, shutdown)).await;
    drop(requests);
    let tries = tries.load(std::sync::atomic::Ordering::SeqCst);
    assert!(tries >= 2, "{tries} tries in a lease");
}

/// Decision 526: a registered stream without a word for the limit (at most half the lease) is
/// left; the lease's last word stays, so tasks are cut off at the lease as before.
#[tokio::test]
async fn an_unanswered_stream_is_left_at_its_limit_or_half_the_lease() {
    let dir = tempfile::tempdir().unwrap();
    let mut agent = offline_agent(dir.path());
    agent.settings.setup.timeouts.unanswered = Duration::from_secs(25);
    agent.heartbeat = Duration::from_secs(5);
    let opened = agent.heard;
    assert_eq!(
        agent.unanswered_at(opened),
        None,
        "not before a registration"
    );
    agent.registered = true;
    assert_eq!(
        agent.unanswered_at(opened).unwrap() - opened,
        Duration::from_secs(25)
    );
    // Each connection its share, 0.8 to 1.0 of it: workers don't leave together.
    agent.unanswered_share = 0.8;
    assert_eq!(
        agent.unanswered_at(opened).unwrap() - opened,
        Duration::from_secs(20)
    );
    agent.lease = Some(Duration::from_secs(20));
    assert_eq!(
        agent.unanswered_at(opened).unwrap() - opened,
        Duration::from_secs(10)
    );
    assert_eq!(
        agent.silent_at(opened).unwrap() - opened,
        Duration::from_secs(20)
    );
    // Agy's second review of M5.3g: the share applies to the limit as half the lease caps it,
    // else a cap below 80 % of it left every worker at the same moment.
    agent.lease = Some(Duration::from_secs(30));
    assert_eq!(
        agent.unanswered_at(opened).unwrap() - opened,
        Duration::from_secs(12)
    );
    agent.unanswered_share = 1.0;
    assert_eq!(
        agent.unanswered_at(opened).unwrap() - opened,
        Duration::from_secs(15)
    );
    agent.unanswered_share = 0.8;
    // Agy's review of M5.3g: a heartbeat as long as the limit left every healthy stream.
    agent.lease = Some(Duration::from_mins(2));
    agent.heartbeat = Duration::from_secs(30);
    assert_eq!(
        agent.unanswered_at(opened).unwrap() - opened,
        Duration::from_mins(1)
    );
}

/// Agy's review of M5.3g: a scripted master that stops answering after `Registered` is left at
/// the limit, not at the lease, and the session's reason says so.
#[tokio::test]
async fn a_master_that_stops_answering_is_left_before_the_lease() {
    let channel = scripted_channel(Scripted {
        script: silent_master_leased(false, 10_000),
        ..Scripted::default()
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let mut agent = offline_agent(dir.path());
    agent.settings.setup.timeouts.unanswered = Duration::from_millis(300);
    let started = Instant::now();
    let ended = tokio::time::timeout(
        Duration::from_secs(5),
        agent.session(MasterClient::new(channel)),
    )
    .await
    .expect("the session ended");
    assert!(
        matches!(&ended, SessionEnd::Lost(reason) if reason == UNANSWERED),
        "{ended:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
}

/// B163's check where the stream is still open: a message read past the lease since the master's
/// last word is no word from it (agy's review of M5.3g: the stream now ends sooner, so the
/// scripted test no longer reached it).
#[tokio::test]
async fn a_message_read_past_the_lease_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut agent = offline_agent(dir.path());
    agent.lease = Some(Duration::from_millis(50));
    agent.registered = true;
    let opened = tokio::time::Instant::now() - Duration::from_millis(200);
    agent.heard = opened;
    let (sender, _outbound) = mpsc::unbounded_channel();
    let to_master = ToMaster::new(sender, agent.master_time.outbox());
    let late = master_message::Message::HeartbeatAck(pb::HeartbeatAck::default());
    let taken = agent.take_in(&late, None, opened, &to_master);
    assert!(matches!(taken, Err(SessionEnd::Lost(reason)) if reason == NO_WORD));
}

/// Each try is a connection numbered one higher (decision 525).
#[tokio::test]
async fn each_connection_is_numbered_one_higher() {
    let dir = tempfile::tempdir().unwrap();
    let mut agent = offline_agent(dir.path());
    for n in 1..=3 {
        agent.open_session();
        assert_eq!(agent.register_message(vec![]).connection, n);
    }
}
