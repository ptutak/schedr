//! Tests of assignments: queued, refused, taken and started.

use pretty_assertions::assert_eq;
use schedr_model::{WorkId, WorkerId};

use super::*;

#[tokio::test]
async fn a_start_shows_in_the_slots_gauge_and_its_stages_at_once() {
    // An alive tick an hour apart: only the start itself can move the gauge (M5.1a: stress
    // 23 read it for its starts and waited up to an alive interval for it).
    let timeouts = crate::attempt::WorkerTimeouts {
        alive: Duration::from_hours(1),
        ..crate::attempt::WorkerTimeouts::default()
    };
    let world = world_timed(
        |dir| {
            let root = dir.join("etl");
            std::fs::create_dir_all(&root).unwrap();
            root
        },
        &timeouts,
    )
    .await;
    let db = world.db.clone();
    eventually(&world, "the DAGs to be parsed", || {
        let db = db.clone();
        async move { dag_ids(&db).await.len() == 2 }
    })
    .await;
    assert_eq!(world.metrics.slots_used.get(), 0);
    trigger(&db, "wait").await;
    let metrics = world.metrics.clone();
    eventually(&world, "the slot to show as used", || {
        let metrics = metrics.clone();
        async move { metrics.slots_used.get() == 1 }
    })
    .await;
    let mut out = String::new();
    let mut registry = prometheus_client::registry::Registry::with_prefix("schedr");
    world.metrics.register(&mut registry);
    prometheus_client::encoding::text::encode(&mut out, &registry).unwrap();
    for line in [
        "schedr_worker_assign_to_started_seconds_count 1",
        "schedr_worker_journal_write_seconds_count{record=\"start\"} 1",
    ] {
        assert!(out.contains(line), "{line}\n{out}");
    }
    // Not drained: a drain goes by the alive tick, an hour away here.
    world.agent.abort();
}

#[tokio::test]
async fn without_a_free_slot_an_assignment_is_rejected() {
    let python = task_json(&json!({"kind": "python"}));
    let script = vec![assign("a1", &python, "sync.py", false)];
    let (seen, _) = against_script(0, Start::With(vec![]), script, |m| kinds(m).len() >= 2).await;
    assert_eq!(kinds(&seen), ["register", "rejected: no slot"]);
    let worker_message::Message::Register(register) = seen[0].message.as_ref().unwrap() else {
        panic!("expected Register")
    };
    assert_eq!((register.worker_id.as_str(), register.slots), ("w1", 0));
    assert_eq!(register.log_endpoint, "http://w1:8081");
    assert_eq!(register.process_id, "p-1");
    assert_eq!(register.config_json, r#"{"worker":{"slots":2}}"#);
    assert_eq!(register.roots[0].root, "etl");
    assert!(register.roots[0].content_hash.starts_with("sha256:"));
}

#[tokio::test]
async fn bad_and_impossible_assignments_are_rejected_or_failed_and_good_ones_run() {
    let timing = to_worker(master_message::Message::Registered(pb::Registered {
        drained: false,
        script_uses: Vec::new(),
        max_message_size: 0,
        timing: Some(pb::Timing {
            heartbeat_interval_ms: 20,
            lease_timeout_ms: 60_000,
            cancel_grace_ms: 1000,
        }),
        decisions: vec![
            pb::JournalDecision {
                cleanup_from: 0,
                attempt_id: "old-1".to_owned(),
                decision: pb::AttemptDecision::Ack.into(),
            },
            pb::JournalDecision {
                cleanup_from: 0,
                attempt_id: "old-2".to_owned(),
                decision: pb::AttemptDecision::Kill.into(),
            },
            pb::JournalDecision {
                cleanup_from: 0,
                attempt_id: "old-3".to_owned(),
                decision: pb::AttemptDecision::Continue.into(),
            },
        ],
    }));
    let mut invalid = assign("a1", &json!({}), "sync.py", false);
    if let Some(master_message::Message::AssignTask(a)) = invalid.message.as_mut() {
        a.task_json = b"not json".to_vec();
    }
    let python = task_json(&json!({"kind": "python"}));
    let ghost_ref = json!({"kind": "command", "command": {"shell": [{"ref": {"kind": "output", "task": "ghost"}}]}});
    let echo = json!({"kind": "command", "command": {"argv": [[{"text": "true"}]]}});
    let script = vec![
        timing,
        invalid,
        assign("a2", &python, "gone.py", false),
        assign("a3", &task_json(&ghost_ref), "sync.py", false),
        assign("a4", &task_json(&echo), "sync.py", true),
        to_worker(master_message::Message::AssignParse(pb::AssignParse {
            parse_job_id: "j1".to_owned(),
            root: Some(pb::RootHash {
                kind: pb::RootKind::Dag.into(),
                root: "ml".to_owned(),
                content_hash: "h".to_owned(),
            }),
        })),
        to_worker(master_message::Message::AssignParse(pb::AssignParse {
            parse_job_id: "j2".to_owned(),
            root: Some(pb::RootHash {
                kind: pb::RootKind::Dag.into(),
                root: "etl".to_owned(),
                content_hash: "sha256:old".to_owned(),
            }),
        })),
        to_worker(master_message::Message::AssignParse(pb::AssignParse {
            parse_job_id: "j3".to_owned(),
            root: None,
        })),
        to_worker(master_message::Message::CancelAttempt(pb::CancelAttempt {
            interrupted: false,
            attempt_id: "nobody".to_owned(),
        })),
        to_worker(master_message::Message::FinishedAck(pb::FinishedAck {
            attempt_id: "a4".to_owned(),
        })),
    ];
    let done = |m: &[pb::WorkerMessage]| {
        let k = kinds(m);
        k.iter().filter(|k| k.starts_with("finished")).count() == 2
            && m.iter()
                .any(|m| matches!(m.message, Some(worker_message::Message::Heartbeat(_))))
    };
    let (seen, left) = against_script(2, Start::With(vec![]), script, done).await;
    assert_a_heartbeat_says_what_the_worker_uses(&seen);
    // Results arrive from background work, so only the order of what is sent at once holds.
    let mut sent = kinds(&seen);
    sent.sort_unstable();
    assert_eq!(
        sent,
        [
            "finished: failed",
            "finished: success",
            "register",
            "rejected: invalid",
            "rejected: missing",
            "started",
            "started",
        ]
    );
    assert_eq!(
        kinds(&seen)[..3],
        ["register", "rejected: invalid", "rejected: missing"]
    );
    assert!(
        left.contains(&"a3".to_owned()),
        "a result is kept until it is acknowledged: {left:?}"
    );
    assert_results_name_their_code(&seen, 2);
}

#[tokio::test]
async fn a_burst_takes_no_more_slots_than_are_free() {
    // M5.1b: a group's assignments hold their slots before they are started.
    let (seen, left) = against_script(2, Start::With(vec![]), waits(&["a1", "a2", "a3"]), |m| {
        kinds(m).len() >= 4
    })
    .await;
    // The refusal goes as the group is gathered, before the group's `Started`s: each
    // attempt's own messages keep their order, which is what the master reads.
    assert_eq!(
        kinds(&seen),
        ["register", "rejected: no slot", "started", "started"]
    );
    assert_eq!(left, ["a1", "a2"]);
}

#[tokio::test]
async fn an_attempt_assigned_again_is_ignored() {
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
    let echo = task_json(&json!({"kind": "command", "command": {"argv": [[{"text": "true"}]]}}));
    let script = vec![
        timing,
        assign("a1", &echo, "sync.py", false),
        assign("a1", &echo, "sync.py", false),
    ];
    let done = |m: &[pb::WorkerMessage]| kinds(m).len() >= 3 && heartbeats(m) >= 4;
    let (seen, left) = against_script(2, Start::With(vec![]), script, done).await;
    assert_eq!(kinds(&seen), ["register", "started", "finished: success"]);
    assert_eq!(left, ["a1"]);
}

#[tokio::test]
async fn an_assignment_for_other_code_than_the_workers_is_rejected() {
    let python = task_json(&json!({"kind": "python"}));
    let mut stale = assign("a1", &python, "sync.py", false);
    if let Some(master_message::Message::AssignTask(a)) = stale.message.as_mut() {
        a.expected_code_hash = "sha256:newer".to_owned();
    }
    let (seen, _) =
        against_script(2, Start::With(vec![]), vec![stale], |m| kinds(m).len() >= 2).await;
    assert_eq!(kinds(&seen), ["register", "rejected: code"]);
    let rejected = rejection(&seen);
    assert!(
        rejected.detail.starts_with("root `etl` here is at sha256:")
            && rejected.detail.ends_with(", the task expects sha256:newer"),
        "{}",
        rejected.detail
    );
}

#[tokio::test]
async fn a_cancelled_attempt_keeps_its_slot_until_its_process_has_ended() {
    let dir = TempDir::new().unwrap();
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
            log_dir: dir.path().join("logs"),
            connection_dir: dir.path().join("connections"),
            memory: crate::memory::MemoryWatch::default(),
            timeouts: crate::attempt::WorkerTimeouts::default(),
            fork_server: None,
            extensions: crate::extensions::Plugins::new(),
            live_logs: crate::logs::LiveLogs::default(),
        },
        poll_interval: Duration::from_millis(20),
        settle_time: Duration::ZERO,
        journal_dir: dir.path().join("journal"),
        code_dir: dir.path().join("code"),
        drain: DrainPeriods {
            grace: Duration::from_secs(30),
            ..DrainPeriods::default()
        },
        log_endpoint: String::new(),
        node: NodeIdentity::default(),
        secrets: Arc::new(crate::secrets::SecretStores::none()),
    };
    let mut agent = Agent::new(settings, Fake::default(), "i1".to_owned());
    let (stop, mut stopped) = Stops::new();
    agent.running.insert(WorkId::new("a1"), stop);
    let (sender, _outbound) = mpsc::unbounded_channel();
    let to_master = ToMaster::new(sender, SharedOutbox::default());
    let kill = pb::JournalDecision {
        cleanup_from: 0,
        attempt_id: "a1".to_owned(),
        decision: pb::AttemptDecision::Kill.into(),
    };
    agent.decide(&kill, &to_master).await;
    assert_eq!(stopped.next_reason().await, StopReason::Cancelled);
    assert_eq!(agent.running(), ["a1"], "still running until it reports");
    assert_eq!(agent.free_slots(), 0);
}

#[tokio::test]
async fn a_moved_cleanup_counts_as_a_start_in_the_assignment_timer() {
    // Grok's review of M5.1a: a moved cleanup sends `Started` by its own path, which recorded
    // no `assign_to_started`.
    let mut message = assign("a1", &task_with_cleanup(1000), "sync.py", false);
    let Some(master_message::Message::AssignTask(assigned)) = &mut message.message else {
        panic!("expected an assignment")
    };
    assigned.cleanup_only = Some(pb::CleanupOnly {
        handle_json: vec![serde_json::to_vec(&one_handle()).unwrap()],
    });
    let done = |m: &[pb::WorkerMessage]| kinds(m).contains(&"finished: failed");
    let metrics = AgentMetrics::default();
    let given = metrics.clone();
    let (seen, _) = against_script_with(2, Start::With(vec![]), vec![message], done, |agent| {
        agent.metrics = given;
    })
    .await;
    assert!(kinds(&seen).contains(&"started"));
    let mut registry = prometheus_client::registry::Registry::with_prefix("schedr");
    metrics.register(&mut registry);
    let mut out = String::new();
    prometheus_client::encoding::text::encode(&mut out, &registry).unwrap();
    assert!(
        out.contains("schedr_worker_assign_to_started_seconds_count 1"),
        "{out}"
    );
}

#[tokio::test]
async fn an_assignment_behind_a_fetch_cut_off_by_the_lease_is_not_started() {
    // Grok's review of M5.1b: a burst went on after its fetch ended the session at the
    // cutoff, journaling and launching the assignment behind it.
    let stops = Arc::new(Mutex::new(Vec::new()));
    let (seen_stops, stopped) = (Arc::clone(&stops), Arc::clone(&stops));
    let mut script = silent_master_leased(true, STARTS_BEFORE_CUTOFF_MS);
    let mut fetching = assign(
        "a2",
        &task_json(&json!({"kind": "python"})),
        "sync.py",
        false,
    );
    let Some(master_message::Message::AssignTask(assigned)) = &mut fetching.message else {
        panic!("expected an assignment")
    };
    assigned.inputs_external = true;
    script.push(fetching);
    script.extend(waits(&["a3"]));
    let master = Scripted {
        script,
        inputs_stuck: true,
        ..Scripted::default()
    };
    let done = move |_: &[pb::WorkerMessage]| !stopped.lock().unwrap().is_empty();
    let (seen, left) = against_master(2, Start::With(vec![]), master, done, |agent| {
        agent.executor.stops = seen_stops;
    })
    .await;
    assert_eq!(*stops.lock().unwrap(), [StopReason::CutOff]);
    let started: Vec<&str> = seen
        .iter()
        .filter_map(|m| match &m.message {
            Some(worker_message::Message::Started(s)) => Some(s.attempt_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(started, ["a1"], "{:?}", kinds(&seen));
    assert!(!left.iter().any(|id| id == "a3"), "a3 journaled: {left:?}");
}

#[tokio::test]
async fn an_assignment_arriving_after_a_lease_of_silence_isnt_started() {
    // B163: a one-way cut held an assignment while the master took it back at the lease and
    // ran the task elsewhere; delivered at the heal, it mustn't start here.
    let registered = silent_master(false).swap_remove(0);
    let mut task = task_json(&json!({"kind": "python"}));
    task["id"] = json!("late");
    let master = Scripted {
        script: vec![registered],
        late: Some((
            Duration::from_millis(150),
            vec![assign("a1", &task, "sync.py", false)],
        )),
        ..Scripted::default()
    };
    let started = Instant::now();
    let done = move |_: &[pb::WorkerMessage]| started.elapsed() > Duration::from_millis(400);
    let (seen, _) = against_master(2, Start::With(vec![]), master, done, |_| {}).await;
    assert_eq!(kinds(&seen), ["register"]);
}

#[tokio::test]
async fn an_assignment_arriving_late_still_starts() {
    // B240: no start deadline. The master answers the worker's heartbeats (every 20 ms) and
    // sends an assignment 400 ms after the stream opened: it starts, however late, as the
    // master takes it back only once the worker's messages show it never started it.
    let mut script = silent_master_leased(false, 5000);
    let mut task = task_json(&json!({"kind": "python"}));
    task["id"] = json!("anchored");
    let later = assign("a1", &task, "sync.py", false);
    script.truncate(1);
    let master = Scripted {
        script,
        late: Some((Duration::from_millis(400), vec![later])),
        ack_heartbeats: Some(Duration::ZERO),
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
    })
    .await;
    assert!(heartbeats(&seen) > 5, "{:?}", kinds(&seen));
    assert_eq!(launched.lock().unwrap().len(), 1, "{:?}", kinds(&seen));
}

#[tokio::test]
async fn an_assignment_whose_inputs_come_after_a_lease_of_silence_isnt_started() {
    // Codex's review of B163: the fetch of inputs ran without the silence limit, and its
    // assignment started after the master took it back.
    let mut script = silent_master(false);
    let mut task = task_json(&json!({"kind": "python"}));
    task["id"] = json!("fetched");
    let mut external = assign("a1", &task, "sync.py", false);
    let Some(master_message::Message::AssignTask(assigned)) = &mut external.message else {
        panic!("expected an assignment")
    };
    assigned.inputs_external = true;
    script[1] = external;
    let master = Scripted {
        script,
        inputs_after: Duration::from_millis(250),
        ..Scripted::default()
    };
    let started = Instant::now();
    let done = move |_: &[pb::WorkerMessage]| started.elapsed() > Duration::from_millis(600);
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

#[tokio::test]
async fn a_withdrawn_roots_task_is_rejected_even_if_the_master_sent_it_before_knowing() {
    // 303: the worker lacks script root `elsewhere`, which `etl` uses; an assignment the
    // master sent from the root's earlier report must not run.
    let registered = to_worker(master_message::Message::Registered(pb::Registered {
        drained: false,
        script_uses: vec![pb::RootUses {
            root: "etl".to_owned(),
            script_roots: vec!["elsewhere".to_owned()],
        }],
        ..pb::Registered::default()
    }));
    let python = task_json(&json!({"kind": "python"}));
    let mut sent = assign("a1", &python, "sync.py", false);
    if let Some(master_message::Message::AssignTask(a)) = sent.message.as_mut() {
        a.expected_code_hash = "sha256:earlier".to_owned();
    }
    let (seen, _) = against_script(1, Start::With(vec![]), vec![registered, sent], |m| {
        kinds(m)
            .iter()
            .any(|k| k.starts_with("rejected") || k.starts_with("finished"))
    })
    .await;
    let rejected = rejection(&seen);
    assert_eq!(
        rejected.detail,
        "root `etl` is withdrawn here: a script root it uses isn't on this worker"
    );
}

/// Codex's review of DN14: a queue kept past the master-time cutoff (a cut one way: the master
/// heard nothing, ended its tasks `lost`, tried them elsewhere) goes back when the master's next
/// word comes, before that word's stamp moves the deadline: started then, a task ran twice.
#[test]
fn a_queue_kept_past_the_cutoff_goes_back_before_the_next_stamp_counts() {
    let dir = TempDir::new().unwrap();
    let mut agent = stamped_long_ago(dir.path(), Duration::from_secs(61));
    agent.settings.queue_depth = 2;
    agent.queue.push_back(Queued {
        assign: pb::AssignTask {
            attempt_id: "a1".to_owned(),
            ..pb::AssignTask::default()
        },
        sequence: None,
        since: tokio::time::Instant::now(),
    });
    let (sender, mut from_agent) = mpsc::unbounded_channel();
    let to_master = ToMaster::new(sender, agent.master_time.outbox());
    let clock = pb::MasterClock {
        timeline: 8,
        master_ms: 5_000,
        heard_sequence: 0,
        wall_ms: 0,
        lease_epoch: 1,
        sequence: 0,
    };
    agent.heard_master(Some(&clock), &to_master);
    assert!(agent.queue.is_empty(), "given back, not left to start");
    let mut withdrawn = Vec::new();
    while let Ok(message) = from_agent.try_recv() {
        if let Some(worker_message::Message::Rejected(r)) = message.message {
            withdrawn.push((r.attempt_id, r.reason));
        }
    }
    assert_eq!(
        withdrawn,
        [("a1".to_owned(), i32::from(pb::RejectReason::Withdrawn))]
    );
}

/// Decision 509: an assignment past the slots waits in the queue, nothing refused, and starts
/// once a slot frees, with no message from the master between; `Register` says the depth.
#[tokio::test]
async fn an_assignment_past_the_slots_waits_and_starts_when_a_slot_frees() {
    let master = Scripted {
        script: [vec![registered()], waits(&["a1"]), quick(&["a2"])].concat(),
        // Once a1 runs, not at a time: a cancel landing while it still started freed its slot
        // at once, and a2 started before a1's end was told (B338).
        on_started: Some(("a1".to_owned(), vec![cancel_of("a1")])),
        ..Scripted::default()
    };
    let (seen, _) = against_master(
        1,
        Start::With(vec![]),
        master,
        |sent| finished_at(sent, "a2").is_some(),
        |agent| agent.settings.queue_depth = 1,
    )
    .await;
    assert!(
        rejected_as(&seen, pb::RejectReason::NoFreeSlot).is_empty(),
        "{:?}",
        kinds(&seen)
    );
    let register = seen.iter().find_map(|m| match &m.message {
        Some(worker_message::Message::Register(r)) => Some(r.queue_depth),
        _ => None,
    });
    assert_eq!(register, Some(1));
    let freed = finished_at(&seen, "a1").expect("a1 cancelled");
    let queued = started_at(&seen, "a2").expect("a2 started");
    assert!(
        freed < queued,
        "a2 waited for a1's slot: {:?}",
        kinds(&seen)
    );
}

/// Decision 509: past the queue's depth an assignment is refused as before.
#[tokio::test]
async fn an_assignment_past_a_full_queue_is_refused() {
    let master = Scripted {
        script: [vec![registered()], waits(&["a1"]), quick(&["a2", "a3"])].concat(),
        ..Scripted::default()
    };
    let (seen, _) = against_master(
        1,
        Start::With(vec![]),
        master,
        |sent| !rejected_as(sent, pb::RejectReason::NoFreeSlot).is_empty(),
        |agent| agent.settings.queue_depth = 1,
    )
    .await;
    assert_eq!(rejected_as(&seen, pb::RejectReason::NoFreeSlot), ["a3"]);
    assert_eq!(started_at(&seen, "a2"), None, "a2 waits");
}

/// Decision 509: without a queue (depth 0) nothing waits: past the slots it is refused.
#[tokio::test]
async fn without_a_queue_an_assignment_past_the_slots_is_refused() {
    let master = Scripted {
        script: [vec![registered()], waits(&["a1"]), quick(&["a2"])].concat(),
        ..Scripted::default()
    };
    let (seen, _) = against_master(
        1,
        Start::With(vec![]),
        master,
        |sent| !rejected_as(sent, pb::RejectReason::NoFreeSlot).is_empty(),
        |_| {},
    )
    .await;
    assert_eq!(rejected_as(&seen, pb::RejectReason::NoFreeSlot), ["a2"]);
}

/// Decision 509: a queued task cancelled goes back withdrawn, never started here.
#[tokio::test]
async fn a_queued_task_cancelled_goes_back_withdrawn() {
    let master = Scripted {
        script: [vec![registered()], waits(&["a1"]), quick(&["a2"])].concat(),
        late: Some((Duration::from_millis(200), vec![cancel_of("a2")])),
        ..Scripted::default()
    };
    let (seen, _) = against_master(
        1,
        Start::With(vec![]),
        master,
        |sent| !rejected_as(sent, pb::RejectReason::Withdrawn).is_empty(),
        |agent| agent.settings.queue_depth = 1,
    )
    .await;
    assert_eq!(rejected_as(&seen, pb::RejectReason::Withdrawn), ["a2"]);
    assert_eq!(started_at(&seen, "a2"), None);
}

/// agy's second review of decision note 53: a queued task given back releases its hold: held and
/// unsettled until its `Rejected` is queued, neither after it.
#[tokio::test]
async fn a_queued_task_given_back_releases_its_hold() {
    let master = Scripted {
        script: [vec![registered()], waits(&["a1"]), quick(&["a2"])].concat(),
        late: Some((Duration::from_millis(200), vec![cancel_of("a2")])),
        numbered: true,
        ..Scripted::default()
    };
    let rejected = |sent: &[pb::WorkerMessage]| {
        sent.iter().position(|m| {
            matches!(&m.message, Some(worker_message::Message::Rejected(r)) if r.attempt_id == "a2")
        })
    };
    let heartbeat_after = |sent: &[pb::WorkerMessage], at: usize| {
        sent[at + 1..]
            .iter()
            .find(|m| matches!(m.message, Some(worker_message::Message::Heartbeat(_))))
            .and_then(|m| m.clock.clone())
    };
    // a1 holds its own assignment until its `Started`, whose record may be long on its way to a
    // loaded disk: all is settled only after both.
    let both = |sent: &[pb::WorkerMessage]| Some(rejected(sent)?.max(started_at(sent, "a1")?));
    let (seen, _) = against_master(
        1,
        Start::With(vec![]),
        master,
        |sent| both(sent).is_some_and(|at| heartbeat_after(sent, at).is_some()),
        |agent| agent.settings.queue_depth = 1,
    )
    .await;
    // a2's assignment is the master's third message, the cancel its fourth.
    let at = rejected(&seen).unwrap();
    for message in &seen[..at] {
        let settled = message.clock.as_ref().map_or(0, schedr_proto::settled);
        assert!(settled < 3, "settled {settled} while a2 was queued");
    }
    let after = heartbeat_after(&seen, at).unwrap();
    assert!(!after.held_sequences.contains(&3), "{after:?}");
    let settled = heartbeat_after(&seen, both(&seen).unwrap()).unwrap();
    assert!(schedr_proto::settled(&settled) >= 4, "{settled:?}");
}

/// Decision 509: a queue whose head waited longer than the master's slow-equals gives back
/// one task a check, from its tail.
#[tokio::test]
async fn a_queue_slower_than_the_cluster_gives_back_from_its_tail() {
    let master = Scripted {
        script: [vec![registered()], waits(&["a1"]), quick(&["a2", "a3"])].concat(),
        ack_heartbeats: Some(Duration::ZERO),
        slow_equals_ms: 100,
        ..Scripted::default()
    };
    let (seen, _) = against_master(
        1,
        Start::With(vec![]),
        master,
        |sent| rejected_as(sent, pb::RejectReason::Withdrawn).len() == 2,
        |agent| {
            agent.settings.queue_depth = 2;
            agent.settings.setup.timeouts.queue_check = Duration::from_millis(50);
        },
    )
    .await;
    assert_eq!(
        rejected_as(&seen, pb::RejectReason::Withdrawn),
        ["a3", "a2"]
    );
}

/// Decision 509: with no slow-equals known (0), nothing goes back for being slow.
#[tokio::test]
async fn a_queue_keeps_its_tasks_without_a_slow_equals() {
    let master = Scripted {
        script: [vec![registered()], waits(&["a1"]), quick(&["a2"])].concat(),
        ack_heartbeats: Some(Duration::ZERO),
        late: Some((Duration::from_millis(700), vec![cancel_of("a1")])),
        ..Scripted::default()
    };
    let (seen, _) = against_master(
        1,
        Start::With(vec![]),
        master,
        |sent| finished_at(sent, "a2").is_some(),
        |agent| {
            agent.settings.queue_depth = 1;
            agent.settings.setup.timeouts.queue_check = Duration::from_millis(50);
        },
    )
    .await;
    assert_eq!(
        rejected_as(&seen, pb::RejectReason::Withdrawn),
        Vec::<String>::new()
    );
}

/// Decision 509, B240: a queued assignment is never reported handled before it starts, or the
/// master would take it back as never started and run it elsewhere.
#[tokio::test]
async fn a_queued_assignment_is_never_reported_handled_before_it_starts() {
    let master = Scripted {
        script: [vec![registered()], waits(&["a1"]), quick(&["a2"])].concat(),
        late: Some((Duration::from_millis(400), vec![cancel_of("a1")])),
        numbered: true,
        ..Scripted::default()
    };
    let (seen, _) = against_master(
        1,
        Start::With(vec![]),
        master,
        |sent| {
            started_at(sent, "a2").is_some_and(|at| {
                sent[at..]
                    .iter()
                    .any(|m| matches!(m.message, Some(worker_message::Message::Heartbeat(_))))
            })
        },
        |agent| agent.settings.queue_depth = 1,
    )
    .await;
    // a2's assignment is the master's third message.
    let started = started_at(&seen, "a2").unwrap();
    for message in &seen[..started] {
        let heard = message.clock.as_ref().map_or(0, schedr_proto::settled);
        assert!(
            heard < 3,
            "heard {heard} while a2 was queued: {:?}",
            message.message
        );
    }
    // Decision note 53: the cancel after it (the fourth message) handled while a2 waits, a2
    // listed held, what was received at least what was handled.
    assert!(
        seen[..started]
            .iter()
            .filter_map(|m| m.clock.as_ref())
            .any(|c| {
                c.handled_sequence >= 4
                    && c.held_sequences.contains(&3)
                    && c.heard_sequence >= c.handled_sequence
            }),
        "no stamp showed the cancel handled past the queued assignment"
    );
    let after = seen[started..]
        .iter()
        .rev()
        .find(|m| matches!(m.message, Some(worker_message::Message::Heartbeat(_))));
    assert!(
        after
            .and_then(|m| m.clock.as_ref())
            .map_or(0, schedr_proto::settled)
            >= 3,
        "released once started"
    );
}

/// Codex's review of M5.2e: an assignment of an attempt already running here isn't queued
/// beside it: queued, it started again once its result was acknowledged and a slot freed.
#[tokio::test]
async fn an_assignment_of_an_attempt_already_here_isnt_queued() {
    let ack = to_worker(master_message::Message::FinishedAck(pb::FinishedAck {
        attempt_id: "a1".to_owned(),
    }));
    let master = Scripted {
        // a1 runs, a2 queues behind it, a1 again: not queued.
        script: [vec![registered()], waits(&["a1", "a2", "a1"])].concat(),
        // a1 ends and is acknowledged while a2 holds the slot; then a2 ends.
        late: Some((Duration::from_millis(200), vec![cancel_of("a1")])),
        later: Some((Duration::from_millis(500), vec![ack, cancel_of("a2")])),
        ..Scripted::default()
    };
    let (seen, _) = against_master(
        1,
        Start::With(vec![]),
        master,
        |sent| {
            finished_at(sent, "a2").is_some_and(|at| {
                sent[at..]
                    .iter()
                    .any(|m| matches!(m.message, Some(worker_message::Message::Heartbeat(_))))
            })
        },
        |agent| agent.settings.queue_depth = 2,
    )
    .await;
    let starts = seen
        .iter()
        .filter(|m| matches!(&m.message, Some(worker_message::Message::Started(s)) if s.attempt_id == "a1"))
        .count();
    assert_eq!(starts, 1, "{:?}", kinds(&seen));
}

/// Codex's review of M5.2e: missed queue checks aren't made up in a burst.
#[test]
fn the_queue_check_skips_what_it_missed() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let timer = heartbeat_timer(Duration::from_secs(1));
        assert_eq!(
            timer.missed_tick_behavior(),
            tokio::time::MissedTickBehavior::Delay
        );
    });
}

/// Decision 246 (Grok, on scenario 17): a moved cleanup given with no slot free waits in the
/// queue ahead of the tasks already waiting there, and takes the next free slot.
#[tokio::test]
async fn a_moved_cleanup_waits_in_the_queue_ahead_of_its_tasks() {
    let master = Scripted {
        script: [
            vec![registered()],
            waits(&["a1"]),
            quick(&["a2"]),
            vec![moved_cleanup("c1_1")],
        ]
        .concat(),
        late: Some((Duration::from_millis(400), vec![cancel_of("a1")])),
        ..Scripted::default()
    };
    let (seen, _) = against_master(
        1,
        Start::With(vec![]),
        master,
        |sent| finished_at(sent, "a2").is_some(),
        |agent| agent.settings.queue_depth = 2,
    )
    .await;
    let (cleanup, task) = (started_at(&seen, "c1_1"), started_at(&seen, "a2"));
    assert!(
        cleanup.is_some() && cleanup < task,
        "the cleanup first: {cleanup:?}, then the task: {task:?}"
    );
}

/// Decision note 45, the user's option A: a slow queue gives back the tasks behind a moved
/// cleanup first, then the cleanup itself, which the master places into a free slot elsewhere
/// (not behind one worker's long tasks while others are free).
#[tokio::test]
async fn a_slow_queue_gives_back_its_tasks_before_a_moved_cleanup() {
    let master = Scripted {
        script: [
            vec![registered()],
            waits(&["a1"]),
            vec![moved_cleanup("c1_1")],
            quick(&["a2"]),
        ]
        .concat(),
        ack_heartbeats: Some(Duration::ZERO),
        slow_equals_ms: 100,
        late: Some((Duration::from_millis(700), vec![cancel_of("a1")])),
        ..Scripted::default()
    };
    let (seen, _) = against_master(
        1,
        Start::With(vec![]),
        master,
        |sent| rejected_as(sent, pb::RejectReason::Withdrawn).len() == 2,
        |agent| {
            agent.settings.queue_depth = 2;
            agent.settings.setup.timeouts.queue_check = Duration::from_millis(50);
        },
    )
    .await;
    assert_eq!(
        rejected_as(&seen, pb::RejectReason::Withdrawn),
        ["a2", "c1_1"]
    );
    assert_eq!(
        rejected_as(&seen, pb::RejectReason::NoFreeSlot),
        Vec::<String>::new()
    );
}

/// agy's review (decision 219): a cancel of the task doesn't stop its cleanup, a moved one
/// waiting in the queue either: it stays queued, nothing given back.
#[tokio::test]
async fn a_cancel_leaves_a_queued_moved_cleanup_in_the_queue() {
    let master = Scripted {
        script: [
            vec![registered()],
            waits(&["a1"]),
            vec![moved_cleanup("c1_1")],
        ]
        .concat(),
        late: Some((
            Duration::from_millis(300),
            vec![cancel_of("c1_1"), cancel_of("a1")],
        )),
        ..Scripted::default()
    };
    let (seen, _) = against_master(
        1,
        Start::With(vec![]),
        master,
        |sent| started_at(sent, "c1_1").is_some(),
        |agent| agent.settings.queue_depth = 1,
    )
    .await;
    assert_eq!(
        rejected_as(&seen, pb::RejectReason::Withdrawn),
        Vec::<String>::new()
    );
}

/// agy's review: a moved cleanup taken in later goes ahead of the queued tasks; the queue's
/// age is its oldest's, not its front's.
#[tokio::test(start_paused = true)]
async fn a_queues_age_is_its_oldest_not_its_front() {
    let task = super::Queued {
        assign: pb::AssignTask::default(),
        sequence: None,
        since: tokio::time::Instant::now(),
    };
    tokio::time::advance(Duration::from_secs(5)).await;
    let cleanup = super::Queued {
        assign: pb::AssignTask {
            cleanup_only: Some(pb::CleanupOnly::default()),
            ..pb::AssignTask::default()
        },
        sequence: None,
        since: tokio::time::Instant::now(),
    };
    let queue = std::collections::VecDeque::from([cleanup, task]);
    assert_eq!(super::oldest_wait(&queue), Some(Duration::from_secs(5)));
    assert_eq!(super::oldest_wait(&std::collections::VecDeque::new()), None);
}

/// agy's review of M5.3j (rule D): a Python task and a trigger calling a service that isn't ready
/// here are refused as an extension task is: the task given back not ready, naming the service
/// (what the master reads), the trigger not placed.
#[tokio::test]
async fn a_task_or_a_trigger_calling_a_service_not_ready_is_refused() {
    let mut task = task_json(&json!({"kind": "python", "arguments": {}}));
    task["settings"]["services"] = json!([{"name": "x", "versions": ["1.0"]}]);
    let mut trigger = assign_trigger("t1", "found");
    let Some(master_message::Message::AssignTrigger(assign_t)) = &mut trigger.message else {
        unreachable!()
    };
    let mut trigger_task: serde_json::Value = serde_json::from_slice(&assign_t.task_json).unwrap();
    trigger_task["settings"]["services"] = json!([{"name": "x", "versions": ["1.0"]}]);
    assign_t.task_json = serde_json::to_vec(&trigger_task).unwrap();
    let script = vec![
        registered_fast(),
        assign("a1", &task, "sync.py", false),
        trigger,
    ];
    let (seen, _) = against_script_with(
        2,
        Start::With(vec![]),
        script,
        |m| {
            !trigger_stops(m).is_empty()
                && m.iter()
                    .any(|m| matches!(m.message, Some(worker_message::Message::Rejected(_))))
        },
        |agent| agent.executor.service_not_ready = Some("its service is starting".to_owned()),
    )
    .await;
    let rejected = rejection(&seen);
    assert_eq!(
        rejected.reason,
        i32::from(pb::RejectReason::ExtensionNotReady)
    );
    assert_eq!(rejected.detail, "extension `x`: its service is starting");
    let stopped = trigger_stops(&seen);
    assert_eq!(stopped[0].error_kind, "not_placed");
    assert_eq!(stopped[0].message, "extension `x`: its service is starting");
}
