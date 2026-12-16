//! Request keys, nodes, samples, secrets, cleanups, triggers, events and backfills stored.

use pretty_assertions::assert_eq;
use schedr_model::{DagId, RunId, TriggerInstanceId, WorkerId};

use super::*;

#[tokio::test]
async fn a_command_sent_again_with_its_key_is_stored_once() {
    // B140, on Postgres: the conflict target is the partial unique index.
    let db = fresh().await;
    let pause = Command::PauseDag {
        dag_id: sync(),
        cancel_runs: false,
    };
    let first = db
        .submit_command(&pause, "anna", Some("k1"), ts(NOW))
        .await
        .unwrap();
    let Submitted::New(id) = first else {
        panic!("expected a new command")
    };
    assert_eq!(
        db.submit_command(&pause, "anna", Some("k1"), ts(NOW))
            .await
            .unwrap(),
        Submitted::Again(id)
    );
    let cancel = Command::CancelRun {
        run_id: RunId::new("r1".to_owned()),
    };
    assert_eq!(
        db.submit_command(&cancel, "anna", Some("k1"), ts(NOW))
            .await
            .unwrap(),
        Submitted::KeyTaken
    );
    assert_eq!(db.pending_commands(100).await.unwrap().len(), 1);
}

#[tokio::test]
async fn open_attempts_are_read_with_their_dag_for_the_limits() {
    // M4.4 (decision 88A): what the master counts when it starts.
    let (db, run_id) = with_instances().await;
    assert_eq!(db.active_attempts().await.unwrap(), []);
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    assert_eq!(
        ready[0].version_id,
        db.active_dags().await.unwrap()[0].version_id
    );
    let (attempt_id, _) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let active = db.active_attempts().await.unwrap();
    assert_eq!(
        active,
        [schedr_db::attempts::ActiveAttempt {
            attempt_id: attempt_id.clone(),
            dag_id: sync(),
            run_id,
            task_id: id("extract"),
        }]
    );
    db.end_attempt(
        &attempt_id,
        &AttemptEnd::by_master(schedr_model::AttemptStatus::Success),
        ts(NOW),
    )
    .await
    .unwrap();
    assert_eq!(db.active_attempts().await.unwrap(), []);
}

#[tokio::test]
async fn a_deployments_nodes_are_recorded_and_read() {
    use schedr_db::nodes::{MasterNode, WorkerNode};
    use schedr_db::workers::WorkerRegistration;

    let db = fresh().await;
    let config = json!({"database": {"url": "postgres://schedr:****@db/s"}});
    // Its problems go with its row (decision 129).
    let problems = [schedr_db::nodes::NodeProblem {
        error: true,
        message: "a round failed".to_owned(),
    }];
    // Decision 463: what it uses, stored as JSON with its row.
    let usage = schedr_model::usage::NodeUsage {
        resident_bytes: 80 << 20,
        cpu_seconds: 1.25,
        container_bytes: Some(200 << 20),
        container_limit_bytes: None,
    };
    let master = |id: &'static str, now: &str| {
        let master = MasterNode {
            master_id: id,
            process_id: "p1",
            host: "node-a",
            schedr_version: "1.0.0",
            config: &config,
            started_at: ts("2026-11-01T08:00:00Z"),
            problems: &problems,
            usage: Some(&usage),
        };
        let db = &db;
        let now = ts(now);
        async move { db.heartbeat_master(&master, now).await.unwrap() }
    };
    master("gone", "2026-11-01T06:00:00Z").await;
    master("m-a", "2026-11-01T08:00:05Z").await;
    master("m-b", "2026-11-01T08:00:05Z").await;
    db.take_lease("m-b", std::time::Duration::from_secs(30))
        .await
        .unwrap();
    let read = db.masters(ts("2026-11-01T08:00:00Z")).await.unwrap();
    assert_eq!(
        read.iter()
            .map(|m| (m.master_id.as_str(), m.leading))
            .collect::<Vec<_>>(),
        vec![("m-b", true), ("m-a", false)]
    );
    assert_eq!(read[0].config, config);
    assert_eq!(read[0].heard_at, ts("2026-11-01T08:00:05Z"));
    assert_eq!(read[0].problems, problems);
    assert_eq!(
        db.masters(Timestamp::UNIX_EPOCH).await.unwrap().len(),
        2,
        "the gone one removed"
    );

    let queues = vec!["default".to_owned()];
    db.register_worker(
        &WorkerRegistration {
            id: &WorkerId::new("w1"),
            incarnation: "0190a0a0-0000-7000-8000-000000000001",
            protocol_version: "1.0",
            schedr_version: "1.0.0",
            queues: &queues,
            slots: 2,
            watcher_slots: 0,
            log_endpoint: "",
        },
        ts(NOW),
    )
    .await
    .unwrap();
    let worker = json!({"worker": {"slots": 2}});
    db.set_worker_node(&WorkerId::new("w1"), Some("m-b"), Some("p2"), Some(&worker))
        .await
        .unwrap();
    assert_eq!(
        db.worker_nodes().await.unwrap(),
        vec![WorkerNode {
            worker_id: WorkerId::new("w1".to_owned()),
            master_id: Some("m-b".to_owned()),
            process_id: Some("p2".to_owned()),
            config: Some(worker),
            usage: None,
        }]
    );
    let masters = db.masters(ts("2026-11-01T08:00:00Z")).await.unwrap();
    assert!(masters.iter().all(|m| m.usage.as_ref() == Some(&usage)));
    let parts = schedr_model::usage::WorkerUsage {
        process: usage.clone(),
        fork_servers_bytes: 1,
        watcher_hosts_bytes: 2,
        services_bytes: 4,
        tasks_bytes: 3,
        largest_tasks: Vec::new(),
    };
    db.set_worker_usage(&WorkerId::new("w1"), &parts, ts("2026-11-14T10:00:00Z"))
        .await
        .unwrap();
    assert_eq!(db.worker_nodes().await.unwrap()[0].usage, Some(parts));
}

/// A minute sample of `p1` (a worker) at `at`, for the samples' Postgres test.
pub(super) fn minute_sample(
    at: &str,
    resident: u64,
    cpu: Option<f64>,
) -> schedr_db::samples::Sample {
    use schedr_db::samples::MINUTE;
    schedr_db::samples::Sample {
        process_id: "p1".to_owned(),
        step_s: MINUTE,
        at: ts(at),
        roles: BTreeMap::from([("worker".to_owned(), "w1".to_owned())]),
        resident_avg: resident,
        resident_peak: resident,
        memory_avg: resident,
        memory_peak: resident,
        minutes: 1,
        cpu_minutes: u32::from(cpu.is_some()),
        container_minutes: 0,
        covered: 1,
        cpu_seconds: Some(3.5),
        cpu_avg: cpu,
        cpu_peak: cpu,
        container_avg: None,
        container_peak: None,
        container_limit: None,
        parts: Some(schedr_model::usage::WorkerParts {
            fork_servers_bytes: 1,
            watcher_hosts_bytes: 2,
            services_bytes: 4,
            tasks_bytes: 3,
            largest_tasks: Vec::new(),
        }),
    }
}

#[tokio::test]
async fn samples_are_stored_read_and_deleted_on_postgres() {
    // Decision 464: the same statements as on SQLite.
    use schedr_db::samples::{MINUTE, Sample};
    let sample = minute_sample;
    let db = fresh().await;
    let samples = vec![
        sample("2026-11-14T10:00:00Z", 100, None),
        sample("2026-11-14T10:01:00Z", 201, Some(0.25)),
    ];
    db.insert_samples(&samples).await.unwrap();
    db.insert_samples(&samples).await.unwrap();
    let all = |step| db.samples(step, ts("2026-11-14T00:00:00Z"), ts("2026-11-15T00:00:00Z"));
    assert_eq!(all(MINUTE).await.unwrap(), samples);
    assert_eq!(
        db.oldest_minute_sample().await.unwrap(),
        Some(ts("2026-11-14T10:00:00Z"))
    );
    // M5.1j: buckets in SQL, weighted by minutes, rounded as on SQLite (150.5 up), the parts
    // as numbers; one process's only.
    let range = (
        ts("2026-11-14T00:00:00Z"),
        ts("2026-11-14T00:00:00Z"),
        ts("2026-11-15T00:00:00Z"),
    );
    let buckets = db.sample_buckets(range, 360, Some("p1")).await.unwrap();
    assert_eq!(buckets.len(), 1);
    let bucket = &buckets[0];
    assert_eq!(bucket.at, ts("2026-11-14T10:00:00Z"));
    assert_eq!(
        (bucket.minutes, bucket.resident_avg, bucket.resident_peak),
        (2, 151, 201)
    );
    let parts = bucket.parts.map(|p| {
        let bytes = [
            p.fork_servers_bytes,
            p.watcher_hosts_bytes,
            p.services_bytes,
        ];
        (bytes, p.tasks_bytes)
    });
    assert_eq!((bucket.cpu_avg, parts), (Some(0.25), Some(([1, 2, 4], 3))));
    assert_eq!(
        db.sample_buckets(range, 360, Some("nope")).await.unwrap(),
        []
    );
    assert_eq!(
        db.latest_of(range.0, range.2, None).await.unwrap()["p1"].roles["worker"],
        "w1"
    );
    // A process replaced within a rollup's window isn't counted twice (Codex's review): A 7
    // minutes and B 8, 100 bytes each, beside p1's 15 minutes of 300.
    let rollup = |process: &str, minutes, resident| Sample {
        process_id: process.to_owned(),
        step_s: schedr_db::samples::ROLLUP,
        at: ts("2026-11-13T09:45:00Z"),
        minutes,
        covered: 15,
        parts: None,
        ..sample("2026-11-13T09:45:00Z", resident, None)
    };
    db.insert_samples(&[
        rollup("pa", 7, 100),
        rollup("pb", 8, 100),
        rollup("p1", 15, 300),
    ])
    .await
    .unwrap();
    let week = (
        ts("2026-11-13T00:00:00Z"),
        ts("2026-11-14T00:00:00Z"),
        ts("2026-11-15T00:00:00Z"),
    );
    assert_eq!(
        db.memory_totals(week, 2700).await.unwrap(),
        [
            (ts("2026-11-13T09:45:00Z"), 400),
            (ts("2026-11-14T09:45:00Z"), 151)
        ]
    );
    assert_eq!(
        db.delete_old_samples(MINUTE, ts("2026-11-14T11:00:00Z"))
            .await
            .unwrap(),
        2
    );
}

#[tokio::test]
async fn secrets_are_set_merged_listed_read_and_deleted() {
    use schedr_db::secrets::SecretKey;
    let db = fresh().await;
    let key = SecretKey::generate().unwrap();
    let values = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    };
    db.set_secret(
        &key,
        "etl/db",
        &values(&[("user", "etl"), ("password", "pw-1")]),
        ts(NOW),
    )
    .await
    .unwrap();
    db.set_secret(&key, "etl/db", &values(&[("password", "pw-2")]), ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        db.secret(&key, "etl/db").await.unwrap(),
        Some(values(&[("password", "pw-2"), ("user", "etl")]))
    );
    let listed = db.secret_entries("etl/").await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].keys, ["password", "user"]);
    assert!(
        listed[0].updated_at.starts_with("2026-10-21T08:00:00"),
        "{listed:?}"
    );
    assert!(db.delete_secret("etl/db").await.unwrap());
    assert_eq!(db.secret(&key, "etl/db").await.unwrap(), None);
}

#[tokio::test]
async fn writes_to_one_secret_at_once_keep_every_key() {
    // Codex's finding in M4.6c's review: a read, a merge and a write lost keys.
    use schedr_db::secrets::SecretKey;
    let db = fresh().await;
    let key = SecretKey::generate().unwrap();
    for path in ["new", "existing"] {
        if path == "existing" {
            let seed = BTreeMap::from([("seed".to_owned(), "s".to_owned())]);
            db.set_secret(&key, path, &seed, ts(NOW)).await.unwrap();
        }
        let writes = (0..16).map(|i| {
            let (db, key) = (db.clone(), key.clone());
            tokio::spawn(async move {
                let values = BTreeMap::from([(format!("k{i:02}"), format!("v{i}"))]);
                db.set_secret(&key, path, &values, ts(NOW)).await.unwrap();
            })
        });
        for write in writes.collect::<Vec<_>>() {
            write.await.unwrap();
        }
        let stored = db.secret(&key, path).await.unwrap().unwrap();
        let expected = 16 + usize::from(path == "existing");
        assert_eq!(stored.len(), expected, "{path}: {:?}", stored.keys());
    }
}

#[tokio::test]
async fn a_cleanups_end_and_result_are_stored() {
    let (db, run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let instance_id = ready[0].instance_id.clone();
    let (attempt_id, _) = db
        .assign_attempt(&instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let end = AttemptEnd {
        cleanup: Some(CleanupEnd {
            result: CleanupResult::Failed,
            tries: 4,
            duration_ms: 1_500,
            error_kind: Some("timeout".to_owned()),
            // B105: NUL in `jsonb` must not make the attempt's end fail for ever.
            error_summary: Some(json!({"message": "bad\u{0}"}).to_string()),
        }),
        ..AttemptEnd::by_master(AttemptStatus::Success)
    };
    assert!(db.end_attempt(&attempt_id, &end, ts(NOW)).await.unwrap());
    let stored = |db: Database, run_id: String, instance_id: String| async move {
        let tasks = db.run_tasks(&RunId::new(&run_id)).await.unwrap().unwrap();
        let found = tasks.instances.iter().find(|i| i.id == instance_id);
        found.unwrap().cleanup_result
    };
    assert_eq!(
        stored(
            db.clone(),
            String::from(run_id.clone()),
            String::from(instance_id.clone())
        )
        .await,
        None
    );
    db.set_cleanup_result(&instance_id, CleanupResult::Failed, ts(NOW))
        .await
        .unwrap();
    db.set_cleanup_result(&instance_id, CleanupResult::Ok, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        stored(db, String::from(run_id), String::from(instance_id)).await,
        Some(CleanupResult::Failed)
    );
}

#[tokio::test]
async fn a_trigger_s_events_are_stored_together_with_the_new_keys_runs() {
    // M5.2h3 on Postgres: the keys seen read in one, the events (a repeat inside them too) and
    // the new keys' runs inserted multi-row, the bookmark at the last key.
    let (db, version) = with_dag().await;
    db.trigger_assigned(
        &DagId::new("sync").unwrap(),
        &TriggerInstanceId::new("01a00000-0000-7000-8000-000000000001"),
        &WorkerId::new("w1"),
        &version,
        "h1",
        ts(NOW),
    )
    .await
    .unwrap();
    let event = |key: &str| schedr_model::RunEvent {
        key: key.to_owned(),
        data: serde_json::json!({"key": key}),
        at: Some(ts(NOW)),
        ..Default::default()
    };
    let (a, b, c) = (event("a"), event("b"), event("c"));
    let mut first = run(&version, RunKind::Event, RunState::Queued, NOW);
    first.event = Some(&a);
    db.store_event(
        &RunId::new("01a00000-0000-7000-8000-000000000002"),
        &first,
        &a,
    )
    .await
    .unwrap();
    let seen = db
        .seen_event_keys(&DagId::new("sync").unwrap(), &["a", "b", "c"])
        .await
        .unwrap();
    assert_eq!(seen.into_iter().collect::<Vec<_>>(), ["a"]);
    let (mut run_b, mut run_c) = (first.clone(), first.clone());
    run_b.event = Some(&b);
    run_c.event = Some(&c);
    let (id_b, id_c) = (
        "01a00000-0000-7000-8000-000000000003",
        "01a00000-0000-7000-8000-000000000004",
    );
    db.store_events(
        &DagId::new("sync").unwrap(),
        &[&a, &b, &b, &c],
        &[(&RunId::new(id_b), &run_b), (&RunId::new(id_c), &run_c)],
        ts(NOW),
    )
    .await
    .unwrap();
    assert_eq!(
        db.run_event(&RunId::new(id_b)).await.unwrap(),
        Some(b.clone())
    );
    assert_eq!(
        db.run_event(&RunId::new(id_c)).await.unwrap(),
        Some(c.clone())
    );
    let record = db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.bookmark.as_deref(), Some("c"));
    // A key taken for new that was seen: refused, nothing of it stored.
    let mut run_d = first.clone();
    let d = event("d");
    run_d.event = Some(&d);
    assert!(
        db.store_events(
            &DagId::new("sync").unwrap(),
            &[&c, &d],
            &[
                (&RunId::new("01a00000-0000-7000-8000-000000000005"), &run_c),
                (&RunId::new("01a00000-0000-7000-8000-000000000006"), &run_d)
            ],
            ts(NOW),
        )
        .await
        .is_err()
    );
    assert_eq!(
        db.seen_event_keys(&DagId::new("sync").unwrap(), &["d"])
            .await
            .unwrap()
            .len(),
        0,
        "rolled back"
    );
}

#[tokio::test]
async fn a_trigger_s_events_and_bookmark_are_stored() {
    let (db, version) = with_dag().await;
    db.trigger_assigned(
        &DagId::new("sync").unwrap(),
        &TriggerInstanceId::new("01a00000-0000-7000-8000-000000000001"),
        &WorkerId::new("w1"),
        &version,
        "h1",
        ts(NOW),
    )
    .await
    .unwrap();
    let event = schedr_model::RunEvent {
        key: "a".to_owned(),
        data: serde_json::json!({"n": 1}),
        at: Some(ts(NOW)),
        ..Default::default()
    };
    let mut first = run(&version, RunKind::Event, RunState::Queued, NOW);
    first.event = Some(&event);
    let id = "01a00000-0000-7000-8000-000000000002";
    assert_eq!(
        db.store_event(&RunId::new(id), &first, &event)
            .await
            .unwrap()
            .as_ref()
            .map(RunId::as_str),
        Some(id)
    );
    assert_eq!(
        db.run_event(&RunId::new(id)).await.unwrap(),
        Some(event.clone())
    );
    let again = "01a00000-0000-7000-8000-000000000003";
    assert_eq!(
        db.store_event(&RunId::new(again), &first, &event)
            .await
            .unwrap(),
        None
    );
    let record = db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.bookmark.as_deref(), Some("a"));
    assert_eq!(record.last_planned_for, Some(ts(NOW)));
    assert_eq!(record.dag_version_id.as_deref(), Some(version.as_str()));
    assert!(
        !db.trigger_ended(
            Some(&DagId::new("sync").unwrap()),
            &TriggerInstanceId::new("01a00000-0000-7000-8000-000000000009"),
            TriggerEnd::Done,
            None,
            (ts(NOW), 20)
        )
        .await
        .unwrap(),
        "another run of it isn't this one"
    );
    assert!(
        db.trigger_ended(
            Some(&DagId::new("sync").unwrap()),
            &TriggerInstanceId::new("01a00000-0000-7000-8000-000000000001"),
            TriggerEnd::Failed("failed"),
            Some(ts(NOW)),
            (ts(NOW), 20),
        )
        .await
        .unwrap()
    );
    let ended = db.triggers().await.unwrap().remove(0);
    assert_eq!(ended.instance_id, None);
    assert_eq!(ended.failures, 1);
    assert_eq!(ended.not_before, Some(ts(NOW)));
    assert_eq!(ended.bookmark.as_deref(), Some("a"));
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "its steps, their typed IDs spelled out"
)]
async fn the_runs_of_another_dag_are_found_after_a_cursor_on_postgres() {
    use schedr_db::run_of::{HandedItem, Matching, RunOfFrom, RunOfSeen, TriggerSource};
    use schedr_model::{Handed, HandedKind};
    let (db, run_id) = with_instances().await;
    let ended = ts("2026-10-21T08:30:00Z");
    db.update_instances(
        &run_id,
        &[plain_update("extract", TaskInstanceState::Success)],
        ended,
    )
    .await
    .unwrap();
    db.finish_run(&run_id, RunState::Success, ended)
        .await
        .unwrap();
    let before = ts("2026-10-21T00:00:00Z");
    for task in [None, TaskId::new("extract").ok()] {
        let found = db
            .runs_of(
                &DagId::new("sync").unwrap(),
                task.as_ref(),
                Matching::EndedAfter(before),
            )
            .await
            .unwrap();
        assert_eq!(
            (found.len(), found[0].run_id.as_str()),
            (1, run_id.as_str())
        );
        let planned = db
            .runs_of(
                &DagId::new("sync").unwrap(),
                task.as_ref(),
                Matching::PlannedFor(ts("2026-10-21T07:00:00Z")),
            )
            .await
            .unwrap();
        assert_eq!(planned.len(), 1);
        let since = db
            .succeeded_since(
                (&DagId::new("sync").unwrap(), task.as_ref()),
                "sync",
                RunOfFrom::Since(before),
                10,
            )
            .await
            .unwrap();
        assert_eq!(since.len(), 1, "{task:?}");
        assert_eq!(since[0].0, run_id);
        let seen = RunOfSeen {
            at: since[0].2,
            run: run_id.clone(),
        };
        let after = db
            .succeeded_since(
                (&DagId::new("sync").unwrap(), task.as_ref()),
                "sync",
                RunOfFrom::After(&seen),
                10,
            )
            .await
            .unwrap();
        assert_eq!(after, [], "strictly after");
        let earlier = RunOfSeen {
            at: since[0].2,
            run: RunId::new("00000000-0000-0000-0000-000000000000"),
        };
        let tie = db
            .succeeded_since(
                (&DagId::new("sync").unwrap(), task.as_ref()),
                "sync",
                RunOfFrom::After(&earlier),
                10,
            )
            .await
            .unwrap();
        assert_eq!(tie.len(), 1, "the same end, a later run ID");
        let ended = db
            .ended_since(
                (&DagId::new("sync").unwrap(), task.as_ref()),
                RunOfFrom::Since(before),
                10,
            )
            .await
            .unwrap();
        assert_eq!(ended.len(), 1, "{task:?}");
    }
    let seen = RunOfSeen {
        at: ended,
        run: run_id.clone(),
    };
    db.set_run_of_seen(&DagId::new("sync").unwrap(), r#"{"dag":"orders"}"#, &seen)
        .await
        .unwrap();
    assert_eq!(
        db.run_of_seen(&DagId::new("sync").unwrap(), r#"{"dag":"orders"}"#)
            .await
            .unwrap(),
        Some(seen)
    );
    assert_eq!(
        db.run_of_seen(&DagId::new("sync").unwrap(), r#"{"dag":"other"}"#)
            .await
            .unwrap(),
        None
    );
    // An `@trigger(wait_for=...)`'s run handed, then passed (decision 353).
    let source = |kind| TriggerSource {
        source: r#"{"dag":"other"}"#.to_owned(),
        kind,
    };
    let handed = HandedItem {
        at: ended,
        item: Handed::Run(run_id.clone()),
    };
    db.hand_trigger_item(&sync(), &handed).await.unwrap();
    assert_eq!(
        db.trigger_item_handed(&sync()).await.unwrap(),
        Some(handed.clone())
    );
    // Its trigger waits for events now: passed, the cursor left where it was (decision 559).
    let events = source(HandedKind::Event);
    assert!(
        db.pass_trigger_item(&sync(), &events, Some("other kind"), None)
            .await
            .unwrap()
    );
    assert_eq!(db.trigger_item_handed(&sync()).await.unwrap(), None);
    assert_eq!(
        db.event_seen_at(&sync(), &events.source).await.unwrap(),
        None
    );
    db.hand_trigger_item(&sync(), &handed).await.unwrap();
    assert!(
        db.pass_trigger_item(&sync(), &source(HandedKind::Run), Some("skipped"), None)
            .await
            .unwrap()
    );
    assert_eq!(db.trigger_item_handed(&sync()).await.unwrap(), None);
    assert_eq!(
        db.run_of_seen(&sync(), r#"{"dag":"other"}"#).await.unwrap(),
        Some(RunOfSeen {
            at: ended,
            run: run_id.clone(),
        })
    );
    db.set_paused_at(&sync(), true, ts(NOW)).await.unwrap();
    assert_eq!(
        db.live_since(&DagId::new("sync").unwrap()).await.unwrap(),
        None
    );
    db.set_paused_at(&sync(), false, ended).await.unwrap();
    assert_eq!(
        db.live_since(&DagId::new("sync").unwrap()).await.unwrap(),
        Some(ended)
    );
}

#[tokio::test]
async fn posted_events_are_stored_once_per_request_key_and_read_in_order_on_postgres() {
    use schedr_db::named_events::{NewNamedEvent, Posted};
    let db = fresh().await;
    let data = serde_json::json!({"amount": 40});
    let event = |key| NewNamedEvent {
        name: "paid",
        key,
        data: &data,
        at: ts("2026-11-08T10:00:00Z"),
    };
    let now = ts("2026-11-08T10:00:01Z");
    let Posted::New(first) = db
        .post_named_event(&event("o-1"), "anna", Some("k1"), now)
        .await
        .unwrap()
    else {
        panic!("a new event")
    };
    let again = db
        .post_named_event(&event("o-1"), "anna", Some("k1"), now)
        .await
        .unwrap();
    assert_eq!(again, Posted::Again(first.clone()));
    let taken = db
        .post_named_event(&event("o-2"), "anna", Some("k1"), now)
        .await
        .unwrap();
    assert_eq!(taken, Posted::KeyTaken);
    let later = ts("2026-11-08T10:00:02Z");
    db.post_named_event(&event("o-2"), "anna", None, later)
        .await
        .unwrap();
    let all = db
        .named_events_unseen(&paid(), &DagId::new("sync").unwrap(), now, 10)
        .await
        .unwrap();
    assert_eq!(
        all.iter().map(|e| e.key.as_str()).collect::<Vec<_>>(),
        ["o-1", "o-2"]
    );
    let first_unpassed = db
        .named_event_unpassed(&paid(), &DagId::new("sync").unwrap(), now)
        .await
        .unwrap();
    assert_eq!(first_unpassed.map(|e| e.id), Some(first.clone()));
    let found = db
        .first_named_event(&paid(), Some("o-2"), (now, Timestamp::MAX), None)
        .await
        .unwrap();
    assert_eq!(found.map(|e| e.key), Some("o-2".to_owned()));
    let any = db
        .first_named_event(&paid(), None, (later, Timestamp::MAX), None)
        .await
        .unwrap();
    assert_eq!(any.map(|e| e.posted_at), Some(later));
    assert_eq!(db.named_events(None, 10).await.unwrap().len(), 2);
}

#[tokio::test]
async fn a_backfill_its_runs_and_the_times_covered_are_stored_on_postgres() {
    let (db, version) = with_dag().await;
    let backfill_id = "01a1c0a0-0000-7000-8000-000000000001";
    let backfill = schedr_db::backfills::NewBackfill {
        id: backfill_id,
        dag_id: &sync(),
        range_from: ts("2026-10-01T00:00:00Z"),
        range_to: ts("2026-10-04T00:00:00Z"),
        all_fire_times: true,
        requested_by: "anna",
        created_at: ts(NOW),
        fire_times: 3,
        created_runs: 2,
    };
    assert!(db.insert_backfill(&backfill).await.unwrap());
    assert!(!db.insert_backfill(&backfill).await.unwrap(), "stored once");
    let mut ids = Vec::new();
    // Created at once, the later one first: still placed by `planned_for`.
    for at in ["2026-10-03T01:00:00Z", "2026-10-02T01:00:00Z"] {
        let new = NewRun {
            backfill_id: Some(backfill_id),
            triggered_at: ts(NOW),
            ..run(&version, RunKind::Backfill, RunState::Queued, at)
        };
        ids.push(db.insert_run(&new).await.unwrap().unwrap());
    }
    db.insert_run(&run(
        &version,
        RunKind::Manual,
        RunState::Running,
        "2026-10-01T01:00:00Z",
    ))
    .await
    .unwrap()
    .unwrap();
    db.finish_run(&ids[0], RunState::Success, ts(NOW))
        .await
        .unwrap();
    let stored = db.backfill(backfill_id).await.unwrap().unwrap();
    assert_eq!(
        (
            stored.all_fire_times,
            stored.fire_times,
            stored.created_runs
        ),
        (true, 3, 2)
    );
    let mut runs = stored.runs.clone();
    runs.sort_by_key(|(state, _)| state.to_string());
    assert_eq!(runs, [(RunState::Queued, 1), (RunState::Success, 1)]);
    assert_eq!(db.dag_backfills(&sync(), 5).await.unwrap(), [stored]);
    assert_eq!(
        db.unfinished_backfill_runs(backfill_id).await.unwrap(),
        [ids[1].clone()]
    );
    let place = |run: &str| {
        let db = db.clone();
        let run = run.to_owned();
        async move {
            let place = db
                .run_record(&RunId::new(&run))
                .await
                .unwrap()
                .unwrap()
                .backfill
                .unwrap();
            (place.index, place.total)
        }
    };
    assert_eq!(
        (place(ids[1].as_str()).await, place(ids[0].as_str()).await),
        ((1, 2), (2, 2))
    );
    let queued = db.queued_runs(&sync()).await.unwrap();
    assert_eq!(queued[0].planned_for, ts("2026-10-02T01:00:00Z"));
    let covered = db
        .covered_times(
            &sync(),
            ts("2026-10-01T00:00:00Z"),
            ts("2026-10-04T00:00:00Z"),
        )
        .await
        .unwrap();
    assert_eq!(
        covered.into_iter().collect::<Vec<_>>(),
        [
            ts("2026-10-01T01:00:00Z"),
            ts("2026-10-02T01:00:00Z"),
            ts("2026-10-03T01:00:00Z")
        ]
    );
}
