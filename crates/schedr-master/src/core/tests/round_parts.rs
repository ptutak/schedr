//! Tests of the round, its parts and commands.

use pretty_assertions::assert_eq;
use schedr_model::WorkerId;

use super::*;

#[tokio::test]
async fn a_tick_applies_commands_and_assigns_the_task_which_then_runs_to_the_end() {
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let out = core.tick(ts(NOW)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    assert_eq!(
        (out[0].worker_id.as_str(), assign.task_id.as_str()),
        ("w1", "extract")
    );
    assert_eq!(assign.expected_code_hash, "h1");
    assert_eq!(
        core.inputs(&hold(&assign.attempt_id)).await.unwrap(),
        Some(b"{}".to_vec())
    );

    let started = worker_message::Message::Started(pb::Started {
        attempt_id: assign.attempt_id.clone(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    });
    assert_eq!(
        core.handle_in_round(&WorkerId::new("w1"), started, ts(NOW))
            .await
            .unwrap(),
        []
    );
    let finished = worker_message::Message::Finished(pb::Finished {
        attempt_id: assign.attempt_id.clone(),
        status: pb::AttemptStatus::Success.into(),
        output_json: b"null".to_vec(),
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
    assert_eq!(core.inputs(&hold(&assign.attempt_id)).await.unwrap(), None);
    let runs = core
        .db
        .dag_runs(&DagId::new("sync").unwrap(), None, 10)
        .await
        .unwrap();
    assert_eq!(runs[0].state, schedr_model::RunState::Success);
}

#[test]
fn an_unsent_assignment_never_started_on_its_worker_until_it_is_sent() {
    // Grok's review of B240: a send that didn't leave is proof for that worker only, and a
    // later real send (to it again, a moved cleanup say) needs the echo once more.
    let arrivals = Arrivals::default();
    arrivals.unsent(&WorkerId::new("w1"), &hold("a1"));
    assert!(arrivals.never_started(&WorkerId::new("w1"), &hold("a1")));
    assert!(
        !arrivals.never_started(&WorkerId::new("w2"), &hold("a1")),
        "another worker's"
    );
    let stream = arrivals.new_stream(&WorkerId::new("w1"));
    arrivals.assigned(&WorkerId::new("w1"), stream, &hold("a1"), 3);
    assert!(
        !arrivals.never_started(&WorkerId::new("w1"), &hold("a1")),
        "sent now: not handled yet"
    );
    arrivals.read(&WorkerId::new("w1"), stream, 3);
    assert!(arrivals.never_started(&WorkerId::new("w1"), &hold("a1")));
    arrivals.unsent(&WorkerId::new("w1"), &hold("a2"));
    arrivals.forget(&WorkerId::new("w1"));
    assert!(
        !arrivals.never_started(&WorkerId::new("w1"), &hold("a2")),
        "forgotten with its worker"
    );
    arrivals.unsent(&WorkerId::new("w1"), &hold("a3"));
    let _ = arrivals.new_stream(&WorkerId::new("w1"));
    assert!(
        !arrivals.never_started(&WorkerId::new("w1"), &hold("a3")),
        "its registration decided it"
    );
}

#[tokio::test]
async fn an_assign_parts_reads_made_before_the_lock_dont_assign_what_changed_since() {
    // M5.2cA: the assign part reads before taking the core lock; a task cancelled between the
    // reads and the claim isn't assigned, and its worker's slot stays free for the next.
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let mut out = Vec::new();
    for part in [
        RoundPart::Commands,
        RoundPart::Scheduler,
        RoundPart::Prepare,
    ] {
        core.round_part(part, ts(NOW), &mut out).await.unwrap();
    }
    let reads = crate::dispatch::AssignReads::read(&core.db, ts(NOW), 10)
        .await
        .unwrap();
    let runs = core
        .db
        .dag_runs(&DagId::new("sync").unwrap(), None, 1)
        .await
        .unwrap();
    let cancel = schedr_model::commands::Command::CancelTask {
        run_id: runs[0].id.clone(),
        task_id: schedr_model::TaskId::new("extract").unwrap(),
        map_index: None,
    };
    core.db
        .insert_command(&cancel, "anna", ts(NOW))
        .await
        .unwrap();
    core.round_part(RoundPart::Commands, ts(NOW), &mut out)
        .await
        .unwrap();
    core.give_assign_reads(reads);
    let mut assigned = Vec::new();
    core.round_part(RoundPart::Assign, ts(NOW), &mut assigned)
        .await
        .unwrap();
    assert_eq!(assigned_tasks(&assigned), Vec::<&str>::new());
    // The slot it was picked for is given back.
    let w1 = core.dispatcher().workers().get("w1").unwrap();
    assert_eq!(w1.free_slots(), 2);
    // And the next run's task is assigned as usual.
    trigger(&mut core).await;
    let out = core.tick(later(1)).await.unwrap();
    assert_eq!(assigned_tasks(&out), ["extract"]);
}

#[tokio::test]
async fn a_partial_tick_returns_its_messages_with_the_result() {
    let mut core = with_dag().await;
    trigger(&mut core).await;
    let (out, result) = core.tick_partial(ts(NOW)).await;
    assert!(result.is_ok(), "{result:?}");
    assert!(
        matches!(message(&out[0]), master_message::Message::AssignTask(_)),
        "{out:?}"
    );
}

#[tokio::test]
async fn a_resume_whose_follow_up_failed_is_retried_in_later_rounds() {
    // B99: the resume command is applied once; its follow-up (the worker's parse jobs) must
    // be tried again until it succeeds.
    let mut core = core().await;
    core.register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let db = core.db.clone();
    let ask = |command| {
        let db = db.clone();
        async move { db.insert_command(&command, "anna", ts(NOW)).await.unwrap() }
    };
    ask(schedr_model::commands::Command::DrainWorker {
        worker_id: WorkerId::new("w1".to_owned()),
    })
    .await;
    core.tick(later(1)).await.unwrap();
    ask(schedr_model::commands::Command::ResumeWorker {
        worker_id: WorkerId::new("w1".to_owned()),
    })
    .await;
    rename_table(&core, "parse_results", "parse_results_away").await;
    let (out, _) = core.tick_partial(later(2)).await;
    assert!(
        !out.iter()
            .any(|o| matches!(message(o), master_message::Message::AssignParse(_))),
        "{out:?}"
    );
    rename_table(&core, "parse_results_away", "parse_results").await;
    let mut assigned = false;
    for round in 3..6 {
        let out = core.tick(later(round)).await.unwrap();
        assigned |= out.iter().any(|o| {
            o.worker_id == "w1" && matches!(message(o), master_message::Message::AssignParse(_))
        });
    }
    assert!(assigned, "the resumed worker got no parse job");
}

#[tokio::test]
async fn a_workers_answer_to_a_connections_job_fills_in_its_command() {
    let mut core = with_connection().await;
    let (job, id) = check(&mut core).await;
    assert_eq!(job.job_id, format!("{id}/etl"));
    let registry: schedr_model::connection::Registry =
        serde_json::from_slice(&job.connections_json).unwrap();
    assert_eq!(registry.files["db"], "conns.py");
    assert_eq!(
        stored(&core, &id).await,
        json!({"jobs": [{"root": "etl", "worker": "w1", "state": "running"}]})
    );
    let report = json!({"name": "db", "ok": false, "error": "secret `etl/db#pw` missing"});
    let done = || pb::ConnectionJobDone {
        job_id: job.job_id.clone(),
        report_json: vec![serde_json::to_vec(&report).unwrap()],
    };
    // Another worker's answer to it is dropped.
    core.handle_in_round(
        &WorkerId::new("w9"),
        worker_message::Message::ConnectionJobDone(done()),
        ts(NOW),
    )
    .await
    .unwrap();
    assert_eq!(stored(&core, &id).await["jobs"][0]["state"], "running");
    core.handle_in_round(
        &WorkerId::new("w1"),
        worker_message::Message::ConnectionJobDone(done()),
        ts(NOW),
    )
    .await
    .unwrap();
    assert_eq!(
        stored(&core, &id).await,
        json!({"jobs": [{"root": "etl", "worker": "w1", "state": "done",
                         "connections": [report]}]})
    );
    // A report that doesn't read is a bad message.
    let bad = pb::ConnectionJobDone {
        job_id: job.job_id.clone(),
        report_json: vec![b"{}".to_vec()],
    };
    assert!(matches!(
        core.handle_in_round(
            &WorkerId::new("w1"),
            worker_message::Message::ConnectionJobDone(bad),
            ts(NOW)
        )
        .await,
        Err(CoreError::BadMessage { .. })
    ));
}

#[tokio::test]
async fn a_connections_job_goes_out_once_its_command_is_decided() {
    // Sent before its decision was stored, it went out again with the next round's.
    let mut core = with_connection().await;
    let command = schedr_model::commands::Command::CheckConnections {
        root: None,
        name: None,
        worker: None,
    };
    let id = core
        .db
        .insert_command(&command, "anna", ts(NOW))
        .await
        .unwrap();
    refuse(&core, "commands", "NEW.status = 'applied'").await;
    let (out, result) = core.tick_partial(ts(NOW)).await;
    assert!(result.is_err());
    assert_eq!(connection_jobs(&out), []);
    allow(&core, "commands").await;
    let out = core.tick(later(1)).await.unwrap();
    assert_eq!(
        connection_jobs(&out)
            .iter()
            .map(|job| job.job_id.clone())
            .collect::<Vec<_>>(),
        [format!("{id}/etl")]
    );
    assert_eq!(connection_jobs(&core.tick(later(2)).await.unwrap()), []);
}

#[tokio::test]
async fn a_turn_is_refused_what_the_round_handles() {
    // M5.2cB (decision 505): only the round moves runs forward; the service queues these for
    // it, and the turns' way in refuses them.
    let mut core = core().await;
    core.register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    for message in [
        worker_message::Message::Finished(pb::Finished::default()),
        worker_message::Message::TaskEnded(pb::TaskEnded::default()),
        worker_message::Message::Rejected(pb::Rejected::default()),
        worker_message::Message::Deregister(pb::Deregister {}),
    ] {
        let refused = core.handle(&WorkerId::new("w1"), message, ts(NOW)).await;
        assert!(
            matches!(refused, Err(CoreError::BadMessage { ref reason, .. }) if reason.contains("round")),
            "{refused:?}"
        );
    }
}
