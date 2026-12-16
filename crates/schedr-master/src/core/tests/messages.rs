//! Tests of a worker's messages and the results.

use pretty_assertions::assert_eq;
use schedr_model::{AttemptId, DagId, WorkerId};

use super::*;

#[tokio::test]
async fn a_finished_message_is_stored_whole_or_not_at_all() {
    // T1 (2.10b): a worker message's writes were each their own transaction; a failure
    // partway left the first stored (the attempt ended, its run not finished).
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    let started = worker_message::Message::Started(pb::Started {
        attempt_id: assign.attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    });
    core.handle_in_round(&WorkerId::new("w1"), started, ts(NOW))
        .await
        .unwrap();
    // The run's own write fails: the last of the `Finished`'s writes (and so does the run's
    // failure the master stores instead of a refused result, B106).
    refuse(&core, "runs", "NEW.state IN ('success', 'failed')").await;
    let finished = worker_message::Message::Finished(pb::Finished {
        attempt_id: assign.attempt_id.clone(),
        status: pb::AttemptStatus::Success.into(),
        output_json: b"null".to_vec(),
        ..pb::Finished::default()
    });
    assert!(
        core.handle_in_round(&WorkerId::new("w1"), finished, ts(NOW))
            .await
            .is_err()
    );
    let attempt = core
        .db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(attempt.status, None, "a part of the `Finished` was stored");
    // Nor in memory (code review): the attempt still runs, so its slot is still taken.
    let w1 = core.dispatcher().workers().get("w1").unwrap();
    assert_eq!(
        w1.free_slots(),
        w1.slots - 1,
        "the slot was freed in memory"
    );
}

#[tokio::test]
async fn a_result_the_database_refuses_is_stored_as_the_attempts_failure() {
    // B106: refused for its data, it was refused again after every reconnect, the worker's
    // later results stuck behind it.
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    refuse(&core, "runs", "NEW.state = 'success'").await;
    let finished = worker_message::Message::Finished(pb::Finished {
        attempt_id: assign.attempt_id.clone(),
        status: pb::AttemptStatus::Success.into(),
        output_json: b"null".to_vec(),
        duration_ms: Some(1500),
        ..pb::Finished::default()
    });
    let ack = core
        .handle_in_round(&WorkerId::new("w1"), finished, ts(NOW))
        .await
        .unwrap();
    assert!(matches!(
        message(&ack[0]),
        master_message::Message::FinishedAck(_)
    ));
    let runs = core
        .db
        .dag_runs(&DagId::new("sync").unwrap(), None, 10)
        .await
        .unwrap();
    // Not retried: the same result would be refused again.
    assert_eq!(runs[0].state, schedr_model::RunState::Failed);
    let extract = schedr_model::TaskId::new("extract").unwrap();
    let attempts = core
        .db
        .instance_attempts(&runs[0].id, &extract, -1)
        .await
        .unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(
        attempts[0].status,
        Some(schedr_model::AttemptStatus::Failed)
    );
    assert_eq!(attempts[0].error_kind.as_deref(), Some("result_not_stored"));
    assert_eq!(attempts[0].duration_ms, Some(1500));
    let summary = attempts[0].error_summary.as_deref().unwrap_or_default();
    assert!(
        summary.contains("the result couldn't be stored")
            && summary.contains("refused by the test"),
        "{summary}"
    );
}

#[tokio::test]
async fn a_refused_results_failure_keeps_nothing_that_would_be_refused_again() {
    // B127: the fallback kept the worker's code hash as it was; one holding NUL (which
    // Postgres refuses, stood in for here by a trigger) refused the fallback too, and the
    // `Finished` was dropped unacknowledged, its attempt left running.
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    refuse(&core, "attempts", "instr(NEW.code_hash, char(0)) > 0").await;
    let finished = worker_message::Message::Finished(pb::Finished {
        attempt_id: assign.attempt_id.clone(),
        status: pb::AttemptStatus::Success.into(),
        output_json: b"null".to_vec(),
        code_hash: "sha256-ab\0cd".to_owned(),
        ..pb::Finished::default()
    });
    let ack = core
        .handle_in_round(&WorkerId::new("w1"), finished, ts(NOW))
        .await
        .unwrap();
    assert!(matches!(
        message(&ack[0]),
        master_message::Message::FinishedAck(_)
    ));
    let attempt = core
        .db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(attempt.status, Some(schedr_model::AttemptStatus::Failed));
}

#[tokio::test]
async fn what_a_worker_uses_is_kept_at_most_once_a_minute() {
    // Decision 463: from its heartbeats, a statement a minute at most per worker.
    let mut core = with_dag().await;
    let beat = |resident_bytes: u64, cpu_seconds: f64| {
        worker_message::Message::Heartbeat(pb::Heartbeat {
            usage: Some(pb::WorkerUsage {
                process: Some(pb::NodeUsage {
                    resident_bytes,
                    cpu_seconds,
                    container_bytes: Some(900),
                    container_limit_bytes: None,
                }),
                fork_servers_bytes: 10,
                watcher_hosts_bytes: 20,
                tasks_bytes: 30,
                largest_tasks: vec![pb::TaskMemory {
                    attempt_id: "a1".to_owned(),
                    dag_id: "sync".to_owned(),
                    run_id: "r1".to_owned(),
                    task_id: "load".to_owned(),
                    map_index: None,
                    bytes: 30,
                }],
                services_bytes: 0,
            }),
            ..pb::Heartbeat::default()
        })
    };
    let stored = async |core: &MasterCore| {
        core.db.worker_nodes().await.unwrap()[0]
            .usage
            .clone()
            .expect("stored")
    };
    core.handle_in_round(&WorkerId::new("w1"), beat(100, 1.5), later(1))
        .await
        .unwrap();
    let first = stored(&core).await;
    assert_eq!(first.process.resident_bytes, 100);
    assert_eq!(first.process.container_bytes, Some(900));
    assert_eq!(
        (
            first.fork_servers_bytes,
            first.watcher_hosts_bytes,
            first.tasks_bytes
        ),
        (10, 20, 30)
    );
    assert_eq!(first.largest_tasks[0].task_id, "load");
    // Within the minute: kept as it was.
    core.handle_in_round(&WorkerId::new("w1"), beat(200, 2.0), later(40))
        .await
        .unwrap();
    assert_eq!(stored(&core).await.process.resident_bytes, 100);
    // A minute on: the latest; a figure that isn't one is stored as 0.
    core.handle_in_round(&WorkerId::new("w1"), beat(300, f64::NAN), later(61))
        .await
        .unwrap();
    let last = stored(&core).await;
    assert_eq!(
        (last.process.resident_bytes, last.process.cpu_seconds),
        (300, 0.0)
    );
    // A heartbeat without it (an older worker) changes nothing.
    core.handle_in_round(
        &WorkerId::new("w1"),
        worker_message::Message::Heartbeat(pb::Heartbeat::default()),
        later(200),
    )
    .await
    .unwrap();
    assert_eq!(stored(&core).await.process.resident_bytes, 300);
}

#[tokio::test]
async fn what_a_worker_says_of_its_hosts_is_kept_for_people() {
    let mut core = with_dag().await;
    let host = pb::WatcherHost {
        code: "abc".to_owned(),
        wait_steps: 2,
        threads: 31,
        tied_threads: 1,
        memory_bytes: 1024,
        hosts_lost: 3,
    };
    let beat = |hosts: Vec<pb::WatcherHost>| {
        worker_message::Message::Heartbeat(pb::Heartbeat {
            watcher_hosts: hosts,
            ..pb::Heartbeat::default()
        })
    };
    core.handle_in_round(&WorkerId::new("w1"), beat(vec![host.clone()]), later(1))
        .await
        .unwrap();
    // Written off the core's lock (decision note 64).
    core.registry_flushed().await;
    let stored = core.db.workers().await.unwrap();
    assert_eq!(stored[0].watcher_hosts.len(), 1);
    assert_eq!(stored[0].watcher_hosts[0].code, "abc");
    assert_eq!(stored[0].watcher_hosts[0].wait_steps, 2);
    assert_eq!(stored[0].watcher_hosts[0].threads, 31);
    assert_eq!(stored[0].watcher_hosts[0].tied_threads, 1);
    assert_eq!(stored[0].watcher_hosts[0].memory_bytes, 1024);
    assert_eq!(stored[0].watcher_hosts[0].hosts_lost, 3);
    let tied_past_its_threads = pb::WatcherHost {
        tied_threads: 99,
        ..host.clone()
    };
    core.handle_in_round(
        &WorkerId::new("w1"),
        beat(vec![tied_past_its_threads]),
        later(2),
    )
    .await
    .unwrap();
    core.registry_flushed().await;
    let stored = core.db.workers().await.unwrap();
    assert_eq!(stored[0].watcher_hosts[0].tied_threads, 31);
    core.handle_in_round(&WorkerId::new("w1"), beat(Vec::new()), later(3))
        .await
        .unwrap();
    core.registry_flushed().await;
    assert_eq!(core.db.workers().await.unwrap()[0].watcher_hosts, []);
}

#[tokio::test]
async fn rejections_heartbeats_and_draining_are_handled() {
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask")
    };
    let heartbeat = worker_message::Message::Heartbeat(pb::Heartbeat::default());
    assert_eq!(
        core.handle_in_round(&WorkerId::new("w1"), heartbeat, later(30))
            .await
            .unwrap(),
        []
    );
    let rejected = worker_message::Message::Rejected(pb::Rejected {
        attempt_id: assign.attempt_id.clone(),
        reason: pb::RejectReason::NoFreeSlot.into(),
        detail: String::new(),
        service_readies: 0,
    });
    assert_eq!(
        core.handle_in_round(&WorkerId::new("w1"), rejected, later(30))
            .await
            .unwrap(),
        []
    );
    let draining = worker_message::Message::Draining(pb::Draining {});
    core.handle_in_round(&WorkerId::new("w1"), draining, later(30))
        .await
        .unwrap();
    assert_eq!(core.tick(later(31)).await.unwrap(), []);
}

#[tokio::test]
async fn a_workers_warnings_replace_the_last_ones() {
    let mut core = with_dag().await;
    let report = |messages: &[&str]| {
        worker_message::Message::Warnings(pb::Warnings {
            warnings: messages
                .iter()
                .map(|m| pb::WorkerWarning {
                    kind: "fork_server_disabled".to_owned(),
                    interpreter: "python".to_owned(),
                    message: (*m).to_owned(),
                })
                .collect(),
        })
    };
    assert_eq!(
        core.handle_in_round(&WorkerId::new("w1"), report(&["a", "b"]), later(1))
            .await
            .unwrap(),
        []
    );
    let stored = |core: &MasterCore| {
        let db = core.db.clone();
        async move {
            let workers = db.workers().await.unwrap();
            let w1 = workers.iter().find(|w| w.id == "w1").unwrap();
            w1.warnings
                .iter()
                .map(|w| w.message.clone())
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(stored(&core).await, ["a", "b"]);
    core.handle_in_round(&WorkerId::new("w1"), report(&[]), later(2))
        .await
        .unwrap();
    assert_eq!(stored(&core).await, Vec::<String>::new());
}

#[tokio::test]
async fn signs_of_life_are_written_at_most_once_per_heartbeat_interval() {
    // Written off the core's lock (decision note 64): read once its writer has flushed.
    async fn seen(core: &mut MasterCore) -> Timestamp {
        core.registry_flushed().await;
        core.db.workers().await.unwrap()[0].last_heartbeat_at
    }
    let mut core = with_dag().await;
    let heartbeat = || worker_message::Message::Heartbeat(pb::Heartbeat::default());
    core.handle_in_round(&WorkerId::new("w1"), heartbeat(), later(5))
        .await
        .unwrap();
    assert_eq!(seen(&mut core).await, ts(NOW));
    core.handle_in_round(&WorkerId::new("w1"), heartbeat(), later(10))
        .await
        .unwrap();
    assert_eq!(seen(&mut core).await, later(10));
}

#[tokio::test]
async fn a_kept_result_the_database_refuses_doesnt_hold_its_worker_for_ever() {
    // Stored as bytes it passes; written out when the worker goes, Postgres refuses the NUL.
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    let started = pb::Started {
        attempt_id: assign.attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    };
    core.handle_in_round(
        &WorkerId::new("w1"),
        worker_message::Message::Started(started),
        ts(NOW),
    )
    .await
    .unwrap();
    refuse(&core, "attempts", "instr(NEW.code_hash, char(0)) > 0").await;
    let ended = worker_message::Message::TaskEnded(pb::TaskEnded {
        result: Some(pb::Finished {
            attempt_id: assign.attempt_id.clone(),
            status: pb::AttemptStatus::Success.into(),
            code_hash: "sha256-ab\0cd".to_owned(),
            ..pb::Finished::default()
        }),
    });
    core.handle_in_round(&WorkerId::new("w1"), ended, ts(NOW))
        .await
        .unwrap();
    let gone = worker_message::Message::Deregister(pb::Deregister::default());
    core.handle_in_round(&WorkerId::new("w1"), gone, ts(NOW))
        .await
        .unwrap();
    let attempt = core
        .db
        .attempt(&AttemptId::new(&assign.attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(attempt.status, Some(schedr_model::AttemptStatus::Failed));
}

#[tokio::test]
async fn a_task_end_cut_off_at_its_commit_counts_only_if_its_result_was_kept() {
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    let id = assign.attempt_id.clone();
    let open = core.db.attempt(&AttemptId::new(&id)).await.unwrap();
    assert!(!result_landed(open.as_ref()));
    core.db
        .set_task_result(&AttemptId::new(&id), b"kept")
        .await
        .unwrap();
    let kept = core.db.attempt(&AttemptId::new(&id)).await.unwrap();
    assert!(result_landed(kept.as_ref()));
    assert!(result_landed(None));
}

#[tokio::test]
async fn a_long_error_is_kept_short() {
    let (mut core, assign) = Box::pin(with_trigger()).await;
    let stopped = worker_message::Message::TriggerStopped(pb::TriggerStopped {
        dag_id: assign.dag_id.clone(),
        instance_id: assign.instance_id.clone(),
        error_kind: "trigger_failed".to_owned(),
        message: "x\0".repeat(1_000_000),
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
    let error = stored.last_error.unwrap();
    assert_eq!(error.chars().count(), 4096);
    assert!(!error.contains('\0'));
}

#[tokio::test]
async fn what_a_worker_reports_for_people_is_kept_within_limits() {
    // B183: a worker that lies could store megabytes of hosts or warnings on each heartbeat.
    let mut core = with_dag().await;
    let host = pb::WatcherHost {
        code: "é".repeat(5000),
        wait_steps: 1,
        threads: 1,
        tied_threads: 0,
        memory_bytes: 0,
        hosts_lost: 0,
    };
    let beat = worker_message::Message::Heartbeat(pb::Heartbeat {
        watcher_hosts: vec![host; 300],
        ..pb::Heartbeat::default()
    });
    core.handle_in_round(&WorkerId::new("w1"), beat, later(1))
        .await
        .unwrap();
    let warning = pb::WorkerWarning {
        kind: "fork_server_disabled".to_owned(),
        interpreter: "python".to_owned(),
        message: "x".repeat(10_000),
    };
    let report = worker_message::Message::Warnings(pb::Warnings {
        warnings: vec![warning; 300],
    });
    core.handle_in_round(&WorkerId::new("w1"), report, later(2))
        .await
        .unwrap();
    // The hosts written off the core's lock (decision note 64).
    core.registry_flushed().await;
    let workers = core.db.workers().await.unwrap();
    let w1 = workers.iter().find(|w| w.id == "w1").unwrap();
    assert_eq!(w1.watcher_hosts.len(), 256);
    assert_eq!(
        w1.watcher_hosts[0].code.chars().count(),
        4096,
        "cut at a character"
    );
    assert_eq!(w1.warnings.len(), 256);
    assert_eq!(w1.warnings[0].message.len(), 4096);
    assert_eq!(w1.warnings[0].kind, "fork_server_disabled");
    let cached = &core.connections["w1"].watcher_hosts;
    assert_eq!(
        (cached.len(), cached[0].code.chars().count()),
        (256, 4096),
        "nor kept whole in memory"
    );
    // DN37: its services' counts as many and as long as kept, in the dispatcher's memory.
    let services = (0..300)
        .map(|i| pb::ServiceReadies {
            name: format!("{i:04}{}", "s".repeat(5000)),
            readies: 1,
        })
        .collect();
    let beat = worker_message::Message::Heartbeat(pb::Heartbeat {
        services,
        ..pb::Heartbeat::default()
    });
    core.handle_in_round(&WorkerId::new("w1"), beat, later(3))
        .await
        .unwrap();
    let readies = &core.dispatcher.worker("w1").unwrap().service_readies;
    assert_eq!(readies.len(), 256);
    assert!(readies.keys().all(|name| name.chars().count() == 4096));
}
