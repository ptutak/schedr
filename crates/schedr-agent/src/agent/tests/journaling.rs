//! Tests of the journal: what is recorded before it is sent, and recovery after a restart.

use pretty_assertions::assert_eq;
use schedr_model::{WorkId, WorkerId};

use super::*;

#[tokio::test]
async fn a_restarted_agent_reports_its_results_again_and_forgets_what_was_running() {
    let start = Start::With(vec![
        ("old-1", success("old-1")),
        ("old-2", success("old-2")),
        ("old-3", JournalRecord::Running(Some(NO_PROCESS))),
        ("old-4", JournalRecord::Running(None)),
    ]);
    let registered = to_worker(master_message::Message::Registered(pb::Registered {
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
                decision: pb::AttemptDecision::Continue.into(),
            },
        ],
    }));
    // A second heartbeat comes after the decisions were followed (the new heartbeat interval
    // ticks at once).
    let done = |m: &[pb::WorkerMessage]| kinds(m).len() >= 2 && heartbeats(m) >= 2;
    let (seen, left) = against_script(2, start, vec![registered], done).await;
    assert_eq!(kinds(&seen), ["register", "finished: success"]);
    let worker_message::Message::Register(register) = seen[0].message.as_ref().unwrap() else {
        panic!("expected Register")
    };
    let finished = i32::from(pb::JournalState::Finished);
    let journal: Vec<(&str, i32)> = register
        .journal
        .iter()
        .map(|e| (e.attempt_id.as_str(), e.state))
        .collect();
    assert_eq!(journal, [("old-1", finished), ("old-2", finished)]);
    assert_eq!(left, ["old-2"]);
}

#[tokio::test]
async fn a_burst_of_assignments_is_journaled_as_one_group_then_started() {
    // M5.1b: the records of assignments already waiting are written together, each `Started`
    // only after the group is on disk.
    let metrics = AgentMetrics::default();
    let given = metrics.clone();
    let started = |m: &[pb::WorkerMessage]| kinds(m).iter().filter(|k| **k == "started").count();
    let (seen, left) = against_script_with(
        3,
        Start::With(vec![]),
        waits(&["a1", "a2", "a3"]),
        |m| started(m) >= 3,
        |agent| agent.metrics = given,
    )
    .await;
    assert_eq!(kinds(&seen), ["register", "started", "started", "started"]);
    assert_eq!(start_groups(&metrics), 1, "one group of three records");
    assert_eq!(left, ["a1", "a2", "a3"]);
}

#[tokio::test]
async fn a_burst_the_journal_cant_record_starts_nothing() {
    // M5.1b: no `Started` for a record not on disk, each assignment refused on its own.
    let (seen, left) = against_script(3, Start::Unwritable, waits(&["a1", "a2"]), |m| {
        kinds(m).len() >= 3
    })
    .await;
    assert_eq!(
        kinds(&seen),
        ["register", "rejected: disk", "rejected: disk"]
    );
    assert!(left.is_empty(), "{left:?}");
}

#[tokio::test]
async fn an_attempt_the_journal_cant_record_is_rejected() {
    let python = task_json(&json!({"kind": "python"}));
    let script = vec![assign("a1", &python, "sync.py", false)];
    let (seen, _) = against_script(2, Start::Unwritable, script, |m| kinds(m).len() >= 2).await;
    assert_eq!(kinds(&seen), ["register", "rejected: disk"]);
    let rejected = rejection(&seen);
    assert!(
        rejected.detail.starts_with("can't write the journal in `"),
        "{}",
        rejected.detail
    );
}

#[tokio::test]
async fn what_ends_while_the_master_is_away_is_journalled() {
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
    let journal = Journal::new(settings.journal_dir.clone());
    let mut agent = Agent::new(settings, Fake::default(), "i1".to_owned());
    let done = agent.done_tx.clone();
    done.send(Done::Spawned {
        attempt_id: WorkId::new("a1"),
        identity: NO_PROCESS,
        forked: false,
    })
    .unwrap();
    done.send(Done::Spawned {
        attempt_id: WorkId::new("a2"),
        identity: NO_PROCESS,
        forked: true,
    })
    .unwrap();
    let JournalRecord::Finished(finished) = success("a2") else {
        unreachable!()
    };
    done.send(Done::Parse {
        job_id: "j1".to_owned(),
        root: pb::RootHash {
            kind: pb::RootKind::Dag.into(),
            root: "etl".to_owned(),
            content_hash: "sha256:h".to_owned(),
        },
        copies: vec!["sha256:h".to_owned()],
        files: Ok(vec![]),
        stopped: false,
    })
    .unwrap();
    done.send(Done::Attempt(finished)).unwrap();
    let expected = [
        (WorkId::new("a1"), JournalRecord::Running(Some(NO_PROCESS))),
        (WorkId::new("a2"), success("a2")),
    ];
    let recorded = async {
        for _ in 0..500 {
            if journal.records().unwrap_or_default() == expected {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("not journalled: {:?}", journal.records());
    };
    agent.offline(recorded).await;
    // On disk; kept as unacknowledged once the loop has the writer's report (M5.2d).
    journaled(&mut agent).await;
    let finished = i32::from(pb::JournalState::Finished);
    assert_eq!(
        agent.journal_entries(),
        [pb::JournalEntry {
            attempt_id: "a2".to_owned(),
            state: finished,
            handles: 0,
        }],
        "reported in the next `Register`"
    );
    // B169 (Codex's review): a handle journaled before the loop hears of it is counted.
    let a3 = WorkId::new("a3");
    journal.add_handle(&a3, &one_handle()).unwrap();
    agent.running.insert(a3, Stops::new().0);
    let entries = agent.journal_entries();
    let a3 = entries.iter().find(|e| e.attempt_id == "a3").unwrap();
    assert_eq!(a3.handles, 1);
}

/// M5.2d: a result's journal write is beside the loop; still, its `Finished` goes only once
/// the record is on disk (a slow disk: when the master has it, the journal holds it).
#[tokio::test]
async fn a_result_is_sent_only_once_it_is_on_disk() {
    let echo = json!({"kind": "command", "command": {"argv": [[{"text": "true"}]]}});
    let master = Scripted {
        script: vec![
            registered(),
            assign("a1", &task_json(&echo), "sync.py", false),
        ],
        ..Scripted::default()
    };
    let journal_dir = Arc::new(Mutex::new(None::<PathBuf>));
    let dir_in = Arc::clone(&journal_dir);
    let on_disk_when_sent = Arc::new(Mutex::new(None::<bool>));
    let seen_on_disk = Arc::clone(&on_disk_when_sent);
    against_master(
        2,
        Start::With(vec![]),
        master,
        move |sent| {
            let finished = sent
                .iter()
                .any(|m| matches!(m.message, Some(worker_message::Message::Finished(_))));
            if finished {
                let mut seen = seen_on_disk.lock().unwrap();
                if seen.is_none() {
                    let dir = journal_dir.lock().unwrap().clone().unwrap();
                    let journal = Journal::new(dir);
                    *seen = Some(journal.records().unwrap().iter().any(|(id, record)| {
                        id == "a1" && matches!(record, JournalRecord::Finished(_))
                    }));
                }
            }
            finished
        },
        move |agent| {
            *dir_in.lock().unwrap() = Some(agent.journal.dir().to_path_buf());
            agent.writer_stall = Duration::from_millis(300);
        },
    )
    .await;
    assert_eq!(*on_disk_when_sent.lock().unwrap(), Some(true));
}

/// M5.2d: a result's slow journal write doesn't hold the loop: an assignment arriving
/// meanwhile is started (its `Started` sent) before the result's `Finished` goes.
#[tokio::test]
async fn an_assignment_isnt_held_by_a_results_journal_write() {
    let echo = json!({"kind": "command", "command": {"argv": [[{"text": "true"}]]}});
    let master = Scripted {
        script: vec![
            registered(),
            assign("a1", &task_json(&echo), "sync.py", false),
        ],
        late: Some((
            Duration::from_millis(150),
            vec![assign("a2", &task_json(&echo), "sync.py", false)],
        )),
        ..Scripted::default()
    };
    let (seen, _) = against_master(
        2,
        Start::With(vec![]),
        master,
        |sent| {
            sent.iter().any(|m| {
                matches!(&m.message, Some(worker_message::Message::Finished(f)) if f.attempt_id == "a1")
            })
        },
        |agent| agent.writer_stall = Duration::from_millis(600),
    )
    .await;
    let position = |wanted: &dyn Fn(&worker_message::Message) -> bool| {
        seen.iter()
            .position(|m| m.message.as_ref().is_some_and(wanted))
            .unwrap()
    };
    let a2_started =
        position(&|m| matches!(m, worker_message::Message::Started(s) if s.attempt_id == "a2"));
    let a1_finished =
        position(&|m| matches!(m, worker_message::Message::Finished(f) if f.attempt_id == "a1"));
    assert!(a2_started < a1_finished, "{:?}", kinds(&seen));
}

/// M5.2d: a start's `running` record is written beside the loop; still, its `Started` goes
/// (and it is launched) only once the record is on disk.
#[tokio::test]
async fn a_start_is_sent_only_once_its_record_is_on_disk() {
    let master = Scripted {
        script: [vec![registered()], waits(&["a1"])].concat(),
        ..Scripted::default()
    };
    let journal_dir = Arc::new(Mutex::new(None::<PathBuf>));
    let dir_in = Arc::clone(&journal_dir);
    let on_disk_when_sent = Arc::new(Mutex::new(None::<bool>));
    let seen_on_disk = Arc::clone(&on_disk_when_sent);
    against_master(
        2,
        Start::With(vec![]),
        master,
        move |sent| {
            let started = sent
                .iter()
                .any(|m| matches!(m.message, Some(worker_message::Message::Started(_))));
            if started {
                let mut seen = seen_on_disk.lock().unwrap();
                if seen.is_none() {
                    let journal = Journal::new(journal_dir.lock().unwrap().clone().unwrap());
                    *seen = Some(journal.records().unwrap().iter().any(|(id, record)| {
                        id == "a1" && matches!(record, JournalRecord::Running(_))
                    }));
                }
            }
            started
        },
        move |agent| {
            *dir_in.lock().unwrap() = Some(agent.journal.dir().to_path_buf());
            agent.writer_stall = Duration::from_millis(300);
        },
    )
    .await;
    assert_eq!(*on_disk_when_sent.lock().unwrap(), Some(true));
}

/// M5.2d, B240: while a start's record is written, the worker's messages (its heartbeats)
/// never say its assignment was handled, or the master would take it back as never started
/// and run it elsewhere.
#[tokio::test]
async fn an_assignment_being_journaled_is_never_reported_handled() {
    let master = Scripted {
        script: [vec![registered()], waits(&["a1"])].concat(),
        numbered: true,
        ..Scripted::default()
    };
    let (seen, _) = against_master(
        2,
        Start::With(vec![]),
        master,
        |sent| {
            // A heartbeat after its `Started` too.
            sent.iter()
                .skip_while(|m| !matches!(m.message, Some(worker_message::Message::Started(_))))
                .any(|m| matches!(m.message, Some(worker_message::Message::Heartbeat(_))))
        },
        |agent| agent.writer_stall = Duration::from_millis(300),
    )
    .await;
    // The assignment is the master's second message.
    let before: Vec<&pb::WorkerMessage> = seen
        .iter()
        .take_while(|m| !matches!(m.message, Some(worker_message::Message::Started(_))))
        .collect();
    let beats = before
        .iter()
        .filter(|m| matches!(m.message, Some(worker_message::Message::Heartbeat(_))))
        .count();
    assert!(beats >= 3, "heartbeats while it was journaled: {beats}");
    for message in before {
        let heard = message.clock.as_ref().map_or(0, schedr_proto::settled);
        assert!(
            heard < 2,
            "heard {heard} before its `Started`: {:?}",
            message.message
        );
    }
    let after = seen
        .iter()
        .rev()
        .find(|m| matches!(m.message, Some(worker_message::Message::Heartbeat(_))));
    assert!(
        after
            .and_then(|m| m.clock.as_ref())
            .map_or(0, schedr_proto::settled)
            >= 2,
        "released once started"
    );
}

/// M5.2d: an assignment being journaled takes its slot: one arriving meanwhile on a worker
/// with one slot is refused.
#[tokio::test]
async fn an_assignment_being_journaled_takes_its_slot() {
    let master = Scripted {
        script: [vec![registered()], waits(&["a1"])].concat(),
        late: Some((Duration::from_millis(100), waits(&["a2"]))),
        ..Scripted::default()
    };
    let (seen, _) = against_master(
        1,
        Start::With(vec![]),
        master,
        |sent| {
            sent.iter()
                .any(|m| matches!(m.message, Some(worker_message::Message::Rejected(_))))
        },
        |agent| agent.writer_stall = Duration::from_millis(400),
    )
    .await;
    let rejected: Vec<&str> = seen
        .iter()
        .filter_map(|m| match &m.message {
            Some(worker_message::Message::Rejected(r)) => Some(r.attempt_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(rejected, ["a2"]);
}

/// M5.2d: an assignment cancelled while its record is written is never launched: `Started`,
/// then ended as cancelled before its process started.
#[tokio::test]
async fn an_assignment_cancelled_while_journaled_is_never_launched() {
    let cancel = to_worker(master_message::Message::CancelAttempt(pb::CancelAttempt {
        interrupted: false,
        attempt_id: "a1".to_owned(),
    }));
    let master = Scripted {
        script: [vec![registered()], waits(&["a1"])].concat(),
        late: Some((Duration::from_millis(100), vec![cancel])),
        ..Scripted::default()
    };
    let launched = Arc::new(Mutex::new(Vec::new()));
    let seen_launches = Arc::clone(&launched);
    let (seen, _) = against_master(
        2,
        Start::With(vec![]),
        master,
        |sent| {
            sent.iter()
                .any(|m| matches!(m.message, Some(worker_message::Message::Finished(_))))
        },
        |agent| {
            agent.executor.dirs = seen_launches;
            agent.writer_stall = Duration::from_millis(400);
        },
    )
    .await;
    assert_eq!(launched.lock().unwrap().len(), 0, "{:?}", kinds(&seen));
    let finished = seen
        .iter()
        .find_map(|m| match &m.message {
            Some(worker_message::Message::Finished(f)) => Some(f.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(finished.status, i32::from(pb::AttemptStatus::Cancelled));
    let order: Vec<&str> = kinds(&seen)
        .into_iter()
        .filter(|k| *k == "started" || k.starts_with("finished"))
        .collect();
    assert_eq!(order.first(), Some(&"started"), "{order:?}");
}

/// M5.2d: the session ending while a start's record is written (the master gone silent past
/// the lease): it isn't started, and its record is removed once written.
#[tokio::test]
async fn an_assignment_journaled_as_the_session_ends_isnt_started() {
    let mut script = silent_master_leased(false, 200);
    script.truncate(1);
    script.extend(waits(&["a1"]));
    let master = Scripted {
        script,
        ..Scripted::default()
    };
    let launched = Arc::new(Mutex::new(Vec::new()));
    let seen_launches = Arc::clone(&launched);
    let began = Instant::now();
    let (seen, left) = against_master(
        2,
        Start::With(vec![]),
        master,
        move |_| began.elapsed() > Duration::from_millis(1200),
        |agent| {
            agent.executor.dirs = seen_launches;
            agent.writer_stall = Duration::from_millis(500);
        },
    )
    .await;
    assert_eq!(launched.lock().unwrap().len(), 0, "{:?}", kinds(&seen));
    assert!(!kinds(&seen).contains(&"started"), "{:?}", kinds(&seen));
    assert_eq!(left, Vec::<String>::new());
}

/// Codex's review of M5.2d: a start's code is the code it was prepared with: the root's code
/// moving on while its record is written doesn't change the hash its result reports.
#[tokio::test]
async fn a_start_keeps_the_code_it_was_prepared_with_while_journaled() {
    let echo = json!({"kind": "command", "command": {"argv": [[{"text": "true"}]]}});
    let master = Scripted {
        script: vec![
            registered(),
            assign("a1", &task_json(&echo), "sync.py", false),
        ],
        ..Scripted::default()
    };
    let (seen, _) = against_master(
        2,
        Start::With(vec![]),
        master,
        |sent| {
            sent.iter()
                .any(|m| matches!(m.message, Some(worker_message::Message::Finished(_))))
        },
        |agent| {
            agent.writer_stall = Duration::from_millis(600);
            // The root's code changes while the start is written.
            let root = agent.settings.setup.roots["etl"].clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(150)).await;
                std::fs::write(root.join("other.py"), "x = 1\n").unwrap();
            });
        },
    )
    .await;
    let prepared_on = seen
        .iter()
        .find_map(|m| match &m.message {
            Some(worker_message::Message::Register(r)) => r
                .roots
                .iter()
                .find(|h| h.root == "etl")
                .map(|h| h.content_hash.clone()),
            _ => None,
        })
        .unwrap();
    let moved_to = seen.iter().find_map(|m| match &m.message {
        Some(worker_message::Message::CodeVersionChanged(c)) => Some(c.clone()),
        _ => None,
    });
    assert!(moved_to.is_some(), "the code moved on: {:?}", kinds(&seen));
    let finished = seen
        .iter()
        .find_map(|m| match &m.message {
            Some(worker_message::Message::Finished(f)) => Some(f.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(finished.code_hash, prepared_on);
}

#[tokio::test]
async fn a_connection_tests_process_is_journalled_and_its_answer_kept_while_offline() {
    // A worker killed mid-test left its process running past its timeout; an answer made
    // while the master was away was dropped, the job running for good.
    let dir = TempDir::new().unwrap();
    let journal = Journal::new(dir.path().join("journal"));
    let mut agent = offline_agent(dir.path());
    let done = agent.done_tx.clone();
    done.send(Done::Spawned {
        attempt_id: WorkId::new("connection-test-1"),
        identity: NO_PROCESS,
        forked: false,
    })
    .unwrap();
    let record = [(
        WorkId::new("connection-test-1"),
        JournalRecord::Running(Some(NO_PROCESS)),
    )];
    offline_until(&mut agent, |_| {
        journal.records().unwrap_or_default() == record
    })
    .await;
    done.send(Done::Connections {
        job_id: "c1/etl".to_owned(),
        hash: None,
        attempt_id: Some(WorkId::new("connection-test-1")),
        reports: vec![crate::connection_jobs::failed("db", "no".to_owned())],
    })
    .unwrap();
    offline_until(&mut agent, |agent| agent.unsent_answers.len() == 1).await;
    assert_eq!(journal.records().unwrap(), []);
    let answer = agent.unsent_answers[0].clone();
    // Sent once registered again.
    let registered = to_worker(master_message::Message::Registered(
        pb::Registered::default(),
    ));
    let (seen, _) = against_script_with(
        1,
        Start::With(vec![]),
        vec![registered],
        |m| kinds(m).contains(&"connections"),
        |agent| agent.unsent_answers.push_back(answer.clone()),
    )
    .await;
    let sent = seen.iter().find_map(|m| match m.message.as_ref()? {
        worker_message::Message::ConnectionJobDone(done) => Some(done.clone()),
        _ => None,
    });
    assert_eq!(sent, Some(answer));
}

#[tokio::test]
async fn a_task_cut_off_by_a_restart_is_lost_and_its_cleanup_runs_on_continue() {
    let start = Start::Kept(vec![("old-1", JournalRecord::Running(None))]);
    let script = vec![decided("old-1", pb::AttemptDecision::Continue)];
    let done = |m: &[pb::WorkerMessage]| kinds(m).contains(&"finished: failed");
    let cleanups = Arc::new(Mutex::new(Vec::new()));
    let seen_cleanups = Arc::clone(&cleanups);
    let apis = Arc::new(Mutex::new(Vec::new()));
    let seen_apis = Arc::clone(&apis);
    let (seen, left) = against_script_with(2, start, script, done, |agent| {
        agent.executor.cleanups = seen_cleanups;
        agent.executor.cleanup_apis = seen_apis;
    })
    .await;
    assert_eq!(
        kinds(&seen),
        ["register", "handles", "task ended", "finished: failed"]
    );
    // B341: it may call schedr's API as a cleanup run without a restart may.
    assert_eq!(*apis.lock().unwrap(), [true]);
    let finished = result_in(&seen);
    assert_eq!(finished.status, i32::from(pb::AttemptStatus::Lost));
    let cleanup = finished.cleanup.as_ref().unwrap();
    assert_eq!(cleanup.status, i32::from(pb::CleanupStatus::Ok));
    assert_eq!(*cleanups.lock().unwrap(), [vec![one_handle()]]);
    assert_eq!(left, ["old-1"], "unacknowledged, it stays in the journal");
}

#[tokio::test]
async fn a_cleanup_cut_off_by_a_restart_runs_again_and_keeps_the_tasks_result() {
    let ended = pb::Finished {
        attempt_id: "old-1".to_owned(),
        status: pb::AttemptStatus::Success.into(),
        output_json: b"7".to_vec(),
        ..pb::Finished::default()
    };
    let start = Start::Kept(vec![(
        "old-1",
        JournalRecord::Cleaning(ended, Some(NO_PROCESS)),
    )]);
    let script = vec![decided("old-1", pb::AttemptDecision::Continue)];
    let done = |m: &[pb::WorkerMessage]| kinds(m).contains(&"finished: success");
    let (seen, _) = against_script_with(2, start, script, done, |_| {}).await;
    let finished = result_in(&seen);
    assert_eq!(finished.output_json, b"7");
    assert!(finished.cleanup.is_some());
}

#[tokio::test]
async fn a_cleanup_the_master_ended_isnt_run_after_a_restart() {
    // Decision 248: it may have been moved, or its attempt ended: its slot goes too.
    let start = Start::Kept(vec![("old-1", JournalRecord::Running(None))]);
    let script = vec![decided("old-1", pb::AttemptDecision::Kill)];
    let free = |m: &pb::WorkerMessage| {
        matches!(
            m.message.as_ref(),
            Some(worker_message::Message::Heartbeat(pb::Heartbeat {
                free_slots: 2,
                ..
            }))
        )
    };
    let done = |m: &[pb::WorkerMessage]| m.iter().any(free);
    let cleanups = Arc::new(Mutex::new(Vec::new()));
    let seen_cleanups = Arc::clone(&cleanups);
    let (seen, left) = against_script_with(2, start, script, done, |agent| {
        agent.executor.cleanups = seen_cleanups;
    })
    .await;
    assert_eq!(kinds(&seen), ["register"]);
    assert_eq!(cleanups.lock().unwrap().len(), 0);
    assert_eq!(left, Vec::<String>::new());
}

#[tokio::test]
async fn a_cleanup_left_by_an_agent_waits_for_the_masters_word_in_a_slot() {
    let start = Start::Kept(vec![("old-1", JournalRecord::Running(None))]);
    let done = |m: &[pb::WorkerMessage]| heartbeats(m) >= 2;
    let registered = decided("other", pb::AttemptDecision::Ack);
    let (seen, left) = against_script(2, start, vec![registered], done).await;
    assert_eq!(kinds(&seen), ["register"]);
    let beat = seen
        .iter()
        .find_map(|m| match m.message.as_ref()? {
            worker_message::Message::Heartbeat(beat) => Some(beat),
            _ => None,
        })
        .unwrap();
    assert_eq!(beat.free_slots, 1);
    assert_eq!(beat.running_attempt_ids, ["old-1"]);
    assert_eq!(left, ["old-1"]);
}

#[tokio::test]
async fn a_task_in_its_cleanup_is_journaled_with_its_result_and_the_cleanups_process() {
    let mut task = task_with_cleanup(1000);
    task["id"] = json!("cleaning");
    let script = vec![assign("a1", &task, "sync.py", false)];
    let journal = Arc::new(Mutex::new(None));
    let seen_journal = Arc::clone(&journal);
    let done = |m: &[pb::WorkerMessage]| {
        let journal = journal.lock().unwrap();
        let journal: &Journal = journal.as_ref().unwrap();
        kinds(m).contains(&"task ended")
            && journal.kept(&WorkId::new("a1")).unwrap().is_some()
            && matches!(
                journal.record(&WorkId::new("a1")).unwrap(),
                Some(JournalRecord::Cleaning(ended, Some(_))) if ended.output_json == b"7"
            )
    };
    let (seen, _) = against_script_with(2, Start::With(vec![]), script, done, |agent| {
        *seen_journal.lock().unwrap() = Some(agent.journal.clone());
    })
    .await;
    assert_eq!(kinds(&seen), ["register", "started", "task ended"]);
}

#[tokio::test]
async fn a_cleanup_after_a_restart_runs_with_its_handles_and_fetches_its_secrets_again() {
    let attempt = attempt_with_cleanup("exit 0", "echo cleanup >> $OUT", 0);
    let (executor, spec, _plan, dir) = attempt;
    let ended = pb::Finished {
        attempt_id: String::from(spec.attempt_id.clone()),
        status: pb::AttemptStatus::Success.into(),
        ..pb::Finished::default()
    };
    let finished = executor
        .cleanup(spec, ended, vec![one_handle()], Arc::new(|_, _| {}))
        .await;
    assert_eq!(finished.status, i32::from(pb::AttemptStatus::Success));
    let cleanup = finished.cleanup.unwrap();
    assert_eq!(
        cleanup.status,
        i32::from(pb::CleanupStatus::Ok),
        "{cleanup:?}"
    );
    let out = std::fs::read_to_string(dir.path().join("out")).unwrap();
    assert_eq!(out, "cleanup\n");
}

#[tokio::test]
async fn the_journal_gauge_follows_finishes_and_acknowledgements() {
    // Grok's review of M5.1a: a finish set the gauge before its result was kept (one short),
    // and an acknowledgement never set it again.
    let dir = TempDir::new().unwrap();
    let mut agent = offline_agent(dir.path());
    for id in ["a1", "a2"] {
        let (stop, _) = Stops::new();
        agent.running.insert(WorkId::new(id), stop);
    }
    agent.set_slot_gauges();
    assert_eq!(agent.metrics.journal_records.get(), 2);
    for id in ["a1", "a2"] {
        let finished = pb::Finished {
            attempt_id: id.to_owned(),
            ..pb::Finished::default()
        };
        agent.result_recorded(finished, None);
    }
    assert_eq!(
        agent.metrics.journal_records.get(),
        2,
        "kept until acknowledged"
    );
    assert_eq!(agent.metrics.slots_used.get(), 0);
    agent.acknowledged(&WorkId::new("a1"));
    assert_eq!(agent.metrics.journal_records.get(), 1);
    agent.acknowledged(&WorkId::new("a2"));
    assert_eq!(agent.metrics.journal_records.get(), 0);
}

/// B325: the journal's wait in front of a fetch keeps the heartbeats going, as the fetch does:
/// with the writer on a slow disk, a burst's first start was all the master heard of nothing.
#[tokio::test]
async fn heartbeats_go_on_while_a_burst_waits_for_the_journal_before_a_fetch() {
    let mut script = silent_master_leased(true, 60_000);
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
    let (seen, _) = against_master(
        2,
        Start::With(vec![]),
        master,
        |seen| started_at(seen, "a1").is_some(),
        |agent| agent.writer_stall = Duration::from_millis(800),
    )
    .await;
    let started = started_at(&seen, "a1").unwrap();
    let beats = seen[..started]
        .iter()
        .filter(|m| matches!(m.message, Some(worker_message::Message::Heartbeat(_))))
        .count();
    assert!(
        beats >= 2,
        "{beats} heartbeats before a1 started: {:?}",
        kinds(&seen)
    );
}

/// Codex's review of B325: the lease out while the journal is stalled, the wait is given up
/// whatever finished meanwhile. A task's end handled there waited, untimed, on the same writer
/// for its own record.
#[tokio::test]
async fn a_wait_for_the_journal_given_up_at_the_lease_handles_nothing_more() {
    let stall = Duration::from_secs(3);
    let dir = tempfile::TempDir::new().unwrap();
    let mut agent = offline_agent(dir.path());
    agent.writer_stall = stall;
    agent.lease = Some(Duration::from_millis(50));
    agent.writer().submit(
        &WorkId::new("a1"),
        crate::journal_writer::Op::Write(Box::new(JournalRecord::Running(None))),
        Journaled::Acknowledged,
    );
    let ended = pb::Finished {
        attempt_id: "a0".to_owned(),
        ..finished_with(1, 1)
    };
    assert!(agent.done_tx.send(Done::TaskEnded(ended)).is_ok());
    let channel = Channel::from_static("http://127.0.0.1:1").connect_lazy();
    let (sender, _received) = mpsc::unbounded_channel();
    let to_master = ToMaster {
        sender,
        outbox: SharedOutbox::default(),
    };
    let mut heartbeat = tokio::time::interval(Duration::from_millis(20));
    let began = Instant::now();
    agent
        .settle_starts(
            &to_master,
            &mut MasterClient::new(channel),
            (&mut heartbeat, tokio::time::Instant::now()),
        )
        .await;
    let took = began.elapsed();
    assert!(took < stall / 2, "given up after {took:?}, the lease 50 ms");
    // Left for the loop, not lost.
    assert!(matches!(agent.done_rx.try_recv(), Ok(Done::TaskEnded(_))));
}

#[tokio::test]
async fn an_assignment_journaled_past_the_lease_isnt_started() {
    // F14: a journal write stalled past the lease returned, and its assignment started after
    // the master took it back and ran it elsewhere.
    let mut script = silent_master(false);
    let mut task = task_json(&json!({"kind": "python"}));
    task["id"] = json!("stalled");
    script[1] = assign("a1", &task, "sync.py", false);
    let master = Scripted {
        script,
        ..Scripted::default()
    };
    let started = Instant::now();
    let done = move |_: &[pb::WorkerMessage]| started.elapsed() > Duration::from_millis(600);
    let launched = Arc::new(Mutex::new(Vec::new()));
    let seen_launches = Arc::clone(&launched);
    let stalled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen_stalls = Arc::clone(&stalled);
    let (seen, left) = against_master(2, Start::With(vec![]), master, done, |agent| {
        agent.executor.dirs = seen_launches;
        agent.journal_stall = (Duration::from_millis(250), seen_stalls);
    })
    .await;
    // The assignment was taken and journaled (its write delayed), then dropped from the
    // journal, never launched (F14's review: the test must see the write happen).
    assert_eq!(stalled.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(left, Vec::<String>::new());
    assert_eq!(launched.lock().unwrap().len(), 0, "{:?}", kinds(&seen));
    assert!(
        kinds(&seen).iter().all(|k| *k == "register"),
        "{:?}",
        kinds(&seen)
    );
}

#[tokio::test]
async fn a_moved_cleanup_cut_off_by_a_restart_keeps_the_handles_of_its_assignment() {
    let script = vec![decided("old-1", pb::AttemptDecision::Continue)];
    let done = |m: &[pb::WorkerMessage]| kinds(m).contains(&"finished: failed");
    let cleanups = Arc::new(Mutex::new(Vec::new()));
    let seen_cleanups = Arc::clone(&cleanups);
    against_script_with(2, Start::Moved("old-1"), script, done, |agent| {
        agent.executor.cleanups = seen_cleanups;
    })
    .await;
    assert_eq!(*cleanups.lock().unwrap(), [vec![one_handle()]]);
}

/// Codex's second review of DN14: an attempt being journaled when the master may have counted
/// this worker lost is marked so before the next stamp moves the deadline: never launched.
#[test]
fn an_attempt_journaled_past_the_cutoff_is_marked_expired() {
    let dir = TempDir::new().unwrap();
    let mut agent = stamped_long_ago(dir.path(), Duration::from_secs(61));
    agent.starting.insert(
        WorkId::new("a1"),
        Starting {
            sequence: None,
            wait_step: false,
            stop: None,
            expired: false,
        },
    );
    let (sender, _from_agent) = mpsc::unbounded_channel();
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
    assert!(agent.starting["a1"].expired);
    // Not past it: left as it is.
    let mut fresh = stamped_long_ago(dir.path(), Duration::from_secs(1));
    fresh.starting.insert(
        WorkId::new("a2"),
        Starting {
            sequence: None,
            wait_step: false,
            stop: None,
            expired: false,
        },
    );
    fresh.heard_master(Some(&clock), &to_master);
    assert!(!fresh.starting["a2"].expired);
}

#[tokio::test]
async fn a_fork_while_disconnected_is_told_to_the_next_session() {
    // B24: the second `Started` (fork) went only on a link up; the next session's `Register`
    // carries no method, so the master kept `spawn`.
    let dir = tempfile::tempdir().unwrap();
    let mut agent = offline_agent(dir.path());
    let (stop, _stopped) = mpsc::unbounded_channel();
    agent.running.insert(WorkId::new("a1"), stop);
    agent
        .on_done(
            Done::Spawned {
                attempt_id: WorkId::new("a1"),
                identity: NO_PROCESS,
                forked: true,
            },
            None,
        )
        .await;
    let (sender, mut sent) = mpsc::unbounded_channel();
    let to_master = ToMaster::new(sender, SharedOutbox::default());
    let decision = pb::JournalDecision {
        attempt_id: "a1".to_owned(),
        decision: pb::AttemptDecision::Continue.into(),
        ..pb::JournalDecision::default()
    };
    agent.decide(&decision, &to_master).await;
    let mut methods = Vec::new();
    while let Ok(message) = sent.try_recv() {
        if let Some(worker_message::Message::Started(started)) = message.message {
            methods.push((started.attempt_id, started.start_method));
        }
    }
    assert_eq!(
        methods,
        [("a1".to_owned(), i32::from(pb::StartMethod::Fork))]
    );
}

#[tokio::test]
async fn a_fork_that_finished_while_disconnected_is_told_before_its_result() {
    // Grok's review of B24: a forked attempt that ended before the reconnect kept `spawn`.
    let dir = tempfile::tempdir().unwrap();
    let mut agent = offline_agent(dir.path());
    let (stop, _stopped) = mpsc::unbounded_channel();
    agent.running.insert(WorkId::new("a1"), stop);
    agent
        .on_done(
            Done::Spawned {
                attempt_id: WorkId::new("a1"),
                identity: NO_PROCESS,
                forked: true,
            },
            None,
        )
        .await;
    let JournalRecord::Finished(finished) = success("a1") else {
        unreachable!()
    };
    agent.on_done(Done::Attempt(finished), None).await;
    journaled(&mut agent).await;
    let (sender, mut sent) = mpsc::unbounded_channel();
    let to_master = ToMaster::new(sender, SharedOutbox::default());
    let decision = pb::JournalDecision {
        attempt_id: "a1".to_owned(),
        decision: pb::AttemptDecision::Continue.into(),
        ..pb::JournalDecision::default()
    };
    agent.decide(&decision, &to_master).await;
    let mut kinds = Vec::new();
    while let Ok(message) = sent.try_recv() {
        match message.message {
            Some(worker_message::Message::Started(s)) => {
                kinds.push(format!("started {}", s.start_method));
            }
            Some(worker_message::Message::Finished(_)) => kinds.push("finished".to_owned()),
            _ => {}
        }
    }
    let fork = i32::from(pb::StartMethod::Fork);
    assert_eq!(kinds, [format!("started {fork}"), "finished".to_owned()]);
}
