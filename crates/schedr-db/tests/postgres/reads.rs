//! Batched reads and ends, peaks and throughput, connection errors, reports and timelines.

use pretty_assertions::assert_eq;
use schedr_model::AttemptId;
use schedr_model::{DagId, RunId, TaskId, TaskInstanceId, TriggerInstanceId, WorkerId};

use super::*;

#[tokio::test]
async fn attempts_are_read_and_ended_together_on_postgres() {
    let (db, run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let (first, _) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let found = db
        .attempts_by_ids(&[
            &first,
            &AttemptId::new("01a00000-0000-7000-8000-000000000000"),
        ])
        .await
        .unwrap();
    assert_eq!(
        found.iter().map(|a| a.id.as_str()).collect::<Vec<_>>(),
        [first.as_str()]
    );
    let end = AttemptEnd {
        exit_code: Some(3),
        error_kind: Some("input_mismatch".to_owned()),
        error_summary: Some("{}".to_owned()),
        usage: Some(schedr_model::runner::ProcessUsage {
            user_cpu_micros: 1_500_000,
            system_cpu_micros: 250_000,
            peak_rss_bytes: None,
            major_faults: 3,
            voluntary_context_switches: Some(40),
            involuntary_context_switches: Some(7),
        }),
        core_dumped: true,
        ..AttemptEnd::by_master(AttemptStatus::Failed)
    };
    let recorded = db.end_attempts(&[(&first, &end)], ts(NOW)).await.unwrap();
    assert_eq!(
        recorded.into_iter().collect::<Vec<_>>(),
        std::slice::from_ref(&first)
    );
    let stored = db.attempt(&first).await.unwrap().unwrap();
    assert_eq!(stored.status, Some(AttemptStatus::Failed));
    let shown = &db.task_attempts(&run_id, &id("extract")).await.unwrap()[0];
    assert_eq!((shown.usage, shown.core_dumped), (end.usage, true));
    // Ended already: not recorded again.
    let lost = AttemptEnd::by_master(AttemptStatus::Lost);
    assert!(
        db.end_attempts(&[(&first, &lost)], ts(NOW))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        db.attempt(&first).await.unwrap().unwrap().status,
        Some(AttemptStatus::Failed)
    );
}

#[tokio::test]
async fn outputs_are_stored_together_on_postgres() {
    let (db, _run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let a = ready[0].instance_id.as_str();
    db.store_output(&TaskInstanceId::new(a), "SUCCESS", &json!(0))
        .await
        .unwrap();
    let (one, two) = (json!({"rows": 1}), json!({"rows": 2}));
    db.store_outputs(&[
        (&TaskInstanceId::new(a), "SUCCESS", &one),
        (&TaskInstanceId::new(a), "SKIP", &two),
    ])
    .await
    .unwrap();
    assert_eq!(
        db.output(&TaskInstanceId::new(a)).await.unwrap(),
        Some(("SKIP".to_owned(), two))
    );
}

#[tokio::test]
async fn the_lease_holder_and_its_expiry_are_read_on_postgres() {
    // Decision 452: what a master that isn't leading names.
    let db = fresh().await;
    db.create_lease_table().await.unwrap();
    assert_eq!(db.lease_held().await.unwrap(), None);
    db.take_lease("m1:1", std::time::Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    let (holder, until) = db.lease_held().await.unwrap().unwrap();
    assert_eq!(holder, "m1:1");
    assert!(until.parse::<Timestamp>().is_ok(), "{until}");
}

#[tokio::test]
async fn a_tasks_attempt_peaks_and_a_dags_are_read_on_postgres() {
    // M5.1k (decision 467): the window function and the casts on Postgres.
    let (db, run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let (attempt_id, _) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let end = AttemptEnd {
        peak_memory_bytes: Some(5_000_000),
        ..AttemptEnd::by_master(AttemptStatus::OomKilled)
    };
    assert!(db.end_attempt(&attempt_id, &end, ts(NOW)).await.unwrap());
    let peaks = db
        .task_attempt_peaks(
            &DagId::new("sync").unwrap(),
            &TaskId::new("extract").unwrap(),
            30,
            schedr_db::task_memory::PEAKS_PER_TASK,
        )
        .await
        .unwrap();
    assert_eq!(peaks.len(), 1);
    assert_eq!(
        (
            peaks[0].attempt_id.as_str(),
            peaks[0].run_id.as_str(),
            peaks[0].map_index,
            peaks[0].try_number,
            peaks[0].status.as_str(),
            peaks[0].peak_memory_bytes,
        ),
        (
            attempt_id.as_str(),
            run_id.as_str(),
            None,
            1,
            "oom_killed",
            Some(5_000_000)
        )
    );
    let tasks = db
        .dag_task_peaks(
            &DagId::new("sync").unwrap(),
            ts("2026-10-01T00:00:00Z"),
            schedr_db::task_memory::PEAKS_PER_TASK,
        )
        .await
        .unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(
        (
            tasks[0].task_id.as_str(),
            tasks[0].peaks.as_slice(),
            tasks[0].oom_killed
        ),
        ("extract", [5_000_000_u64].as_slice(), 1)
    );
}

#[tokio::test]
async fn the_throughput_and_start_latency_are_read_on_postgres() {
    // M5.1l2 (decision 494): the buckets, the window functions and the milliseconds on
    // Postgres; a start and an end in their minute's last half-second stay in it (Grok's review:
    // the cast of the epoch rounded them into the next).
    let (db, _run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let (attempt_id, _) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    // Assigned at 08:00:00.250, started at 08:00:59.700, ended at 08:00:59.600 (the master's
    // clock, before the worker's start as it estimates it: a bound, not an order).
    let started = ts("2026-10-21T08:00:59.700Z");
    assert!(
        db.mark_started(&attempt_id, "spawn", started)
            .await
            .unwrap()
    );
    let end = AttemptEnd::by_master(AttemptStatus::Failed);
    assert!(
        db.end_attempt(&attempt_id, &end, ts("2026-10-21T08:00:59.600Z"))
            .await
            .unwrap()
    );
    let minute = ts("2026-10-21T08:00:00Z");
    let range = (
        ts(NOW)
            .checked_sub(jiff::SignedDuration::from_hours(1))
            .unwrap(),
        ts(NOW)
            .checked_add(jiff::SignedDuration::from_hours(1))
            .unwrap(),
    );
    let ended = db.attempts_ended(range, 60).await.unwrap();
    assert_eq!(
        ended
            .iter()
            .map(|e| (e.at, e.status.as_str(), e.count))
            .collect::<Vec<_>>(),
        [(minute, "failed", 1)]
    );
    let latency = db.start_latency(range, 60).await.unwrap();
    assert_eq!(
        latency
            .iter()
            .map(|l| (l.at, l.started, l.p50_ms, l.p95_ms))
            .collect::<Vec<_>>(),
        [(minute, 1, 59_450, 59_450)]
    );
}

#[tokio::test]
async fn a_wrong_password_isnt_waited_for() {
    // The user, 2026-11-15 (after B247): a role starting waits for a database it can't reach
    // yet, and exits at once on a setting that won't work.
    let admin = std::env::var("SCHEDR_TEST_POSTGRES_URL").expect("SCHEDR_TEST_POSTGRES_URL");
    // `postgres://user:password@host...`: the password swapped.
    let (credentials, rest) = admin.split_once('@').expect("a URL with credentials");
    let (user, _) = credentials.rsplit_once(':').expect("a password");
    let url = format!("{user}:not-the-password@{rest}");
    let error = Database::connect_with_timeout(&url, std::time::Duration::from_secs(5))
        .await
        .unwrap_err();
    assert!(!error.is_transient(), "{error}");
}

#[tokio::test]
async fn a_statement_timeout_is_waited_for_and_named_without_the_servers_words() {
    // The review of M5.1q: a schema read cut off by `statement_timeout` under load is the
    // database's passing trouble, and the warning gives its code, not the server's text.
    let admin = std::env::var("SCHEDR_TEST_POSTGRES_URL").expect("SCHEDR_TEST_POSTGRES_URL");
    let db = Database::connect(&admin).await.unwrap();
    let Pool::Postgres(pool) = db.pool() else {
        unreachable!("Postgres here")
    };
    let mut conn = pool.acquire().await.unwrap();
    sqlx::query("SET statement_timeout = 10")
        .execute(&mut *conn)
        .await
        .unwrap();
    let error = DbError::from(
        sqlx::query("SELECT pg_sleep(1)")
            .execute(&mut *conn)
            .await
            .unwrap_err(),
    );
    assert!(error.is_transient(), "{error}");
    assert_eq!(error.waiting_reason(), "a statement timed out, error 57014");
}

#[tokio::test]
async fn a_heartbeats_pokes_are_stored_together_on_postgres() {
    // M5.2f: `triggers_poked`'s Postgres statement, each poke on its own run of the trigger.
    let (db, version) = with_dag().await;
    db.trigger_assigned(
        &DagId::new("sync").unwrap(),
        &TriggerInstanceId::new("i1"),
        &WorkerId::new("w1"),
        &version,
        "sha256:h1",
        ts(NOW),
    )
    .await
    .unwrap();
    db.triggers_poked(&[
        Poked {
            dag_id: &DagId::new("sync").unwrap(),
            instance_id: &TriggerInstanceId::new("i1"),
            at: ts("2026-10-21T00:01:00Z"),
            error: Some("boom"),
            failures: 2,
        },
        Poked {
            dag_id: &DagId::new("sync").unwrap(),
            instance_id: &TriggerInstanceId::new("i0"),
            at: ts("2026-10-21T00:02:00Z"),
            error: None,
            failures: 0,
        },
    ])
    .await
    .unwrap();
    let record = db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.last_poked_at, Some(ts("2026-10-21T00:01:00Z")));
    assert_eq!(record.last_error.as_deref(), Some("boom"));
    assert_eq!(record.failures, 2);
    db.triggers_poked(&[Poked {
        dag_id: &DagId::new("sync").unwrap(),
        instance_id: &TriggerInstanceId::new("i1"),
        at: ts("2026-10-21T00:03:00Z"),
        error: None,
        failures: 0,
    }])
    .await
    .unwrap();
    let record = db
        .trigger(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((record.last_error, record.failures), (None, 0));
}

#[tokio::test]
async fn an_attempts_statuses_and_links_are_read_back_with_it() {
    use schedr_db::reports::{AttemptLink, AttemptStatus};
    use schedr_model::extension::{EventKind, ExtensionEvent, KEPT_EVENTS};
    let (db, run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let (attempt_id, _) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let status = AttemptStatus {
        at: ts("2026-11-21T10:00:03.112Z"),
        phase: "pulling".to_owned(),
        message: Some("image".to_owned()),
        progress: Some(0.25),
    };
    db.add_attempt_status(&attempt_id, ("dummy", "1.0"), &status)
        .await
        .unwrap();
    let link = AttemptLink {
        label: "Pod".to_owned(),
        url: "https://dash/pods/a".to_owned(),
    };
    assert!(db.set_attempt_link(&attempt_id, &link).await.unwrap());
    let attempts = db.task_attempts(&run_id, &id("extract")).await.unwrap();
    assert_eq!(
        (attempts[0].statuses.clone(), attempts[0].links.clone()),
        (vec![status.clone()], vec![link])
    );
    // DN19: its extension's attempts, with its latest phase.
    let listed = db
        .extension_attempts("dummy", (None, None), 10)
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(
        db.extension_attempts("dummy", (Some("nobody"), None), 10)
            .await
            .unwrap()
            .len(),
        0
    );
    assert_eq!(listed[0].attempt_id, attempt_id);
    // B292: by its version, alone and with its worker.
    let count = |worker, version| db.extension_attempts("dummy", (worker, Some(version)), 10);
    assert_eq!(count(None, "1.0").await.unwrap().len(), 1);
    assert_eq!(count(Some("w1"), "1.0").await.unwrap().len(), 1);
    assert_eq!(count(None, "1.1").await.unwrap(), []);
    assert_eq!(count(Some("nobody"), "1.0").await.unwrap(), []);
    assert_eq!(listed[0].status, status);
    assert_eq!(
        (listed[0].task_id.as_str(), listed[0].map_index),
        ("extract", -1)
    );
    // And its events, the oldest past the cap trimmed, newest first.
    let at = ts(NOW).as_millisecond();
    let events: Vec<ExtensionEvent> = (0..KEPT_EVENTS + 2)
        .map(|n| ExtensionEvent {
            at_ms: at + i64::try_from(n).unwrap(),
            extension: "dummy".to_owned(),
            version: None,
            kind: EventKind::Refused,
            message: format!("e{n}"),
        })
        .collect();
    db.insert_extension_events(
        &WorkerId::new("w1"),
        &events,
        schedr_model::extension::KEPT_EVENTS,
    )
    .await
    .unwrap();
    let kept = db
        .extension_events("dummy", (None, None), 1000)
        .await
        .unwrap();
    assert_eq!(
        db.extension_events("dummy", (Some("nobody"), None), 1000)
            .await
            .unwrap(),
        []
    );
    assert_eq!(kept.len(), KEPT_EVENTS);
    assert_eq!(kept[0].message, format!("e{}", KEPT_EVENTS + 1));
    assert_eq!(kept[0].version, "");
}

#[tokio::test]
async fn extension_versions_and_samples_are_kept_and_read_back() {
    use schedr_db::extension_samples::{ExtensionSample, SampleData};
    let db = fresh().await;
    let declarations = schedr_model::extension::Declarations::default();
    db.extension_seen(
        "k",
        "1.0",
        &WorkerId::new("w1"),
        Some((&declarations, 50)),
        ts(NOW),
    )
    .await
    .unwrap();
    db.extension_seen("k", "1.0", &WorkerId::new("w1"), None, ts(NOW))
        .await
        .unwrap();
    let versions = db.extension_versions().await.unwrap();
    assert_eq!((versions.len(), versions[0].max_series), (1, 50));
    let sample = ExtensionSample {
        name: "k".to_owned(),
        version: "1.0".to_owned(),
        worker_id: WorkerId::new("w1".to_owned()),
        metric: "m".to_owned(),
        labels: [("a".to_owned(), "b".to_owned())].into(),
        step_s: 60,
        at: ts(NOW),
        data: SampleData::Gauge {
            avg: 1.5,
            peak: 2.0,
            minutes: 1,
            across: None,
        },
    };
    db.insert_extension_samples(&[sample.clone(), sample.clone()])
        .await
        .unwrap();
    let later = ts(NOW)
        .checked_add(jiff::SignedDuration::from_mins(1))
        .unwrap();
    let read = db
        .extension_samples(Some("k"), 60, ts(NOW), later)
        .await
        .unwrap();
    assert_eq!(read, [sample]);
    let all = db
        .extension_samples(None, 60, ts(NOW), later)
        .await
        .unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(db.delete_old_extension_samples(60, later).await.unwrap(), 1);
}

/// M5.2i8: what the round announces, on Postgres: a run started (`RUN_STARTED`) once, an event
/// posted (`EVENT_POSTED`) once, a repeated key too; a queued run cancelled before it started
/// never.
#[tokio::test]
async fn started_runs_and_posted_events_are_announced_once() {
    let db = fresh().await;
    let files = files();
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "sha256:h1",
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w1"),
            parsed_at: ts(NOW),
            files: &files,
        })
        .await
        .unwrap();
    let mut listening = dag();
    listening.trigger =
        serde_json::from_value(json!({"kind": "event_named", "event": {"name": "paid"}})).unwrap();
    db.apply_dag_changes(
        &[DagChange::Define {
            dag: Box::new(listening),
            parse_id,
            pause: false,
        }],
        ts(NOW),
    )
    .await
    .unwrap();
    let version = db.active_dags().await.unwrap()[0].version_id.clone();
    // A new trigger starts paused: live from now on.
    assert!(db.set_paused_at(&sync(), false, ts(NOW)).await.unwrap());
    let run_id = db
        .insert_run(&run(
            &version,
            RunKind::Manual,
            RunState::Running,
            "2026-10-21T01:00:00Z",
        ))
        .await
        .unwrap()
        .unwrap();
    db.insert_run(&run(
        &version,
        RunKind::Manual,
        RunState::Queued,
        "2026-10-21T02:00:00Z",
    ))
    .await
    .unwrap();
    // Cancelled while queued, it never started: never announced (agy's review of M5.2i8).
    let cancelled = db
        .insert_run(&run(
            &version,
            RunKind::Manual,
            RunState::Queued,
            "2026-10-21T03:00:00Z",
        ))
        .await
        .unwrap()
        .unwrap();
    db.finish_run(&cancelled, RunState::Cancelled, ts(NOW))
        .await
        .unwrap();
    let started = db.unannounced_runs(10).await.unwrap();
    assert_eq!(started.len(), 1, "a queued run waits: {started:?}");
    assert_eq!(
        (started[0].id.as_str(), started[0].kind),
        (run_id.as_str(), RunKind::Manual)
    );
    db.mark_announced(&[RunId::new(String::from(run_id))])
        .await
        .unwrap();
    assert_eq!(db.unannounced_runs(10).await.unwrap().len(), 0);

    let later = ts(NOW)
        .checked_add(jiff::SignedDuration::from_secs(60))
        .unwrap();
    // A second apart: posts in one moment are ordered by ID, as the trigger's pass orders them.
    for seconds in [0, 1] {
        let at = later
            .checked_add(jiff::SignedDuration::from_secs(seconds))
            .unwrap();
        let event = schedr_db::named_events::NewNamedEvent {
            name: "paid",
            key: "o-1",
            data: &json!({}),
            at,
        };
        db.post_named_event(&event, "anna", None, at).await.unwrap();
    }
    let posted = db.unannounced_named_events(10).await.unwrap();
    assert_eq!(posted.len(), 2);
    let ids: Vec<String> = posted.into_iter().map(|e| e.id).collect();
    db.mark_events_announced(&ids).await.unwrap();
    assert_eq!(db.unannounced_named_events(10).await.unwrap().len(), 0);
}

#[tokio::test]
async fn a_flush_of_reports_keeps_only_its_workers_attempts_on_postgres() {
    use schedr_db::extension_samples::SeenVersion;
    use schedr_db::reports::{AttemptLink, AttemptStatus, ReportedLink, ReportedStatus};
    let (db, _run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let (attempt_id, _) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let status = |worker: &str, phase: &str| ReportedStatus {
        attempt_id: String::from(attempt_id.clone()),
        worker_id: WorkerId::new(worker.to_owned()),
        extension: "dummy".to_owned(),
        version: "1.0".to_owned(),
        status: AttemptStatus {
            at: ts(NOW),
            phase: phase.to_owned(),
            message: None,
            progress: Some(0.5),
        },
    };
    let link = |worker: &str, url: &str| ReportedLink {
        attempt_id: String::from(attempt_id.clone()),
        worker_id: WorkerId::new(worker.to_owned()),
        link: AttemptLink {
            label: "Pod".to_owned(),
            url: url.to_owned(),
        },
    };
    // Another worker's reports of it aren't kept (decision 521: its owner checked as stored).
    let kept = db
        .add_attempt_reports(
            &[status("w1", "running"), status("w2", "forged")],
            &[link("w1", "https://a"), link("w2", "https://forged")],
        )
        .await
        .unwrap();
    assert_eq!(kept, (1, 1));
    // A label's URL replaced.
    assert_eq!(
        db.add_attempt_reports(&[], &[link("w1", "https://b")])
            .await
            .unwrap(),
        (0, 1)
    );
    let (statuses, links) = db.attempt_reports(&attempt_id).await.unwrap();
    assert_eq!(statuses.len(), 1);
    assert_eq!(statuses[0].phase, "running");
    assert_eq!(links.len(), 1);
    assert_eq!(links[0].url, "https://b");
    db.extensions_seen(
        &[SeenVersion {
            name: "dummy".to_owned(),
            version: "1.0".to_owned(),
            worker_id: WorkerId::new("w1".to_owned()),
            declared: Some((schedr_model::extension::Declarations::default(), 50)),
        }],
        ts(NOW),
    )
    .await
    .unwrap();
    assert_eq!(db.extension_versions().await.unwrap().len(), 1);
}

/// B299: a listening connection lost, its address silent from then on, is an error at the query
/// limit, though the waits are cut short as a master's ticks do; it was tried forever.
#[rstest::rstest]
#[tokio::test]
async fn listening_again_at_a_silent_address_ends_at_the_query_limit(
    #[values(false, true)] changes: bool,
) {
    let url = fresh_url().await;
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    let (front, rest) = url.rsplit_once('@').unwrap();
    let (server, name) = rest.split_once('/').unwrap();
    let server = server.to_owned();
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let through = format!("{front}@{}/{name}", proxy.local_addr().unwrap());
    let (cut, _) = tokio::sync::watch::channel(false);
    let cuts = cut.clone();
    tokio::spawn(async move {
        let mut silent = Vec::new();
        loop {
            let (mut client, _) = proxy.accept().await.unwrap();
            if *cuts.borrow() {
                silent.push(client);
                continue;
            }
            let (server, mut cut) = (server.clone(), cuts.subscribe());
            tokio::spawn(async move {
                let mut upstream = tokio::net::TcpStream::connect(server).await.unwrap();
                tokio::select! {
                    _ = tokio::io::copy_bidirectional(&mut client, &mut upstream) => {}
                    _ = cut.wait_for(|cut| *cut) => {}
                }
            });
        }
    });
    let limit = std::time::Duration::from_secs(2);
    let db = Database::connect_with_timeout(&url, limit)
        .await
        .unwrap()
        .with_notifications(true, Some(through));
    let tick = std::time::Duration::from_millis(300);
    let failed = async {
        if changes {
            let mut followed = db
                .changes_reading(std::time::Duration::from_secs(1), 10)
                .await
                .unwrap()
                .unwrap();
            cut.send_replace(true);
            loop {
                if let Ok(Err(error)) = tokio::time::timeout(tick, followed.next()).await {
                    return error;
                }
            }
        }
        let mut commands = db.command_notifications().await.unwrap().unwrap();
        cut.send_replace(true);
        loop {
            if let Ok(Err(error)) = tokio::time::timeout(tick, commands.next()).await {
                return error;
            }
        }
    };
    let error = tokio::time::timeout(std::time::Duration::from_secs(20), failed)
        .await
        .expect("an error at the query limit");
    assert!(
        matches!(error, DbError::QueryTimeout(of) if of == limit),
        "{error}"
    );
}

#[tokio::test]
async fn a_timeline_is_unlogged_written_read_and_pruned_on_postgres() {
    use schedr_db::timeline::{About, Level, TimelineLine};
    // M5.3k: for people, not durability.
    let db = fresh().await;
    let run = "01a00000-0000-7000-8000-0000000000c1";
    // Past one statement's chunk (1,000), in order; a NUL in a message doesn't fail its chunk
    // (agy's review of M5.3k: `jsonb` refuses it).
    let lines: Vec<TimelineLine> = (0..1_050)
        .map(|n| TimelineLine {
            about: About::Run {
                run_id: RunId::new(run.to_owned()),
                task: Some(("extract".to_owned(), Some(n))),
            },
            at: ts("2026-11-30T10:00:00Z"),
            level: Level::Error,
            message: format!("line {n}\0"),
        })
        .collect();
    assert_eq!(db.add_timeline(&lines).await.unwrap(), 1_050);
    let read = db
        .run_timeline(&RunId::new(run), 1_100, None)
        .await
        .unwrap();
    assert_eq!(read.len(), 1_050);
    assert_eq!(
        read[0].line.message, "line 1049\u{fffd}",
        "as written, newest first"
    );
    assert_eq!(read[1_049].line.message, "line 0\u{fffd}");
    assert_eq!(
        db.prune_timeline(&[RunId::new(run.to_owned())], &[], 1)
            .await
            .unwrap(),
        1_049
    );
    // A DAG's own, read and pruned as a run's.
    let own = |n: usize| TimelineLine {
        about: About::Dag("sync".to_owned()),
        at: ts("2026-11-30T10:00:00Z"),
        level: Level::Warning,
        message: format!("not placed {n}"),
    };
    db.add_timeline(&[own(0), own(1), own(2)]).await.unwrap();
    assert_eq!(
        db.dag_timeline(&DagId::new("sync").unwrap(), 10, None)
            .await
            .unwrap()[0]
            .line,
        own(2)
    );
    assert_eq!(
        db.prune_timeline(&[], &["sync".to_owned()], 2)
            .await
            .unwrap(),
        1
    );
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        unreachable!("a Postgres database")
    };
    let unlogged: String =
        sqlx::query_scalar("SELECT relpersistence::text FROM pg_class WHERE relname = 'timeline'")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(unlogged, "u");
}

/// agy's seventh review of M5.3j asked whether a database (or role, or server) set to another
/// `DateStyle` breaks reading times as text: it doesn't, sqlx setting ISO on each connection it
/// opens. Kept so a change there is seen.
#[tokio::test]
async fn times_read_whatever_the_databases_date_style() {
    let url = fresh_url().await;
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        unreachable!("a Postgres database")
    };
    let name: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(pool)
        .await
        .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "ALTER DATABASE \"{name}\" SET DateStyle = 'SQL, DMY'"
    )))
    .execute(pool)
    .await
    .unwrap();
    // A new pool: its connections get the database's default, then set their own.
    let db = Database::connect(&url).await.unwrap();
    db.trigger_assigned(
        &DagId::new("sync").unwrap(),
        &TriggerInstanceId::new("i1"),
        &WorkerId::new("w1"),
        "v1",
        "h1",
        ts("2026-11-30T10:00:00Z"),
    )
    .await
    .unwrap();
    let holds = db.trigger_holds().await.unwrap();
    assert_eq!(holds[0].started_at, ts("2026-11-30T10:00:00Z"));
}
