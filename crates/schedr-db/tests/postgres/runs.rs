//! Parses, runs, instances and attempts stored and read on Postgres.

use pretty_assertions::assert_eq;
use schedr_model::{AttemptId, DagId, RunId, TaskId, TaskInstanceId, WorkerId};

use super::*;

#[tokio::test]
async fn parses_and_the_dag_list_are_stored() {
    let (db, _) = with_dag().await;
    let parse_id = db
        .find_parse("etl", "sha256:h1", "1.0.0")
        .await
        .unwrap()
        .unwrap();
    let again = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "sha256:h1",
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w2"),
            parsed_at: ts(NOW),
            files: &[],
        })
        .await
        .unwrap();
    assert_eq!(again, parse_id);
    let mut expected = files();
    expected.sort_by(|a, b| a.path.cmp(&b.path));
    assert_eq!(db.parse_files(&parse_id).await.unwrap(), expected);
    // The current parse's import errors (decision 66).
    db.set_current_parse("etl", &parse_id, ts(NOW))
        .await
        .unwrap();
    db.set_current_parse("etl", &parse_id, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        db.current_parses().await.unwrap(),
        BTreeMap::from([("etl".to_owned(), parse_id.clone())])
    );
    let errors = db.current_import_errors().await.unwrap();
    let failed: Vec<&ParsedFile> = expected.iter().filter(|f| f.error.is_some()).collect();
    assert_eq!(
        errors.iter().map(|e| e.path.as_str()).collect::<Vec<_>>(),
        failed.iter().map(|f| f.path.as_str()).collect::<Vec<_>>()
    );
    assert!(
        errors
            .iter()
            .all(|e| e.parsed_at == ts(NOW) && e.worker_id == "w1")
    );

    let stored = db.stored_dags().await.unwrap();
    assert_eq!(stored[0].paused, Some(true));
    assert_eq!(stored[0].current.as_ref().unwrap().dag, dag());
    // Read alone, the same (B136).
    let alone = db.stored_dag(&sync()).await.unwrap().unwrap();
    assert_eq!(alone.current.as_ref().unwrap().dag, dag());
    assert_eq!(alone.paused, Some(true));
    assert!(
        db.stored_dag(&DagId::new("nowhere").unwrap())
            .await
            .unwrap()
            .is_none()
    );
    assert!(db.set_paused(&sync(), false).await.unwrap());
    let places = vec![
        DagLocation {
            root: "etl".to_owned(),
            path: "a.py".to_owned(),
        },
        DagLocation {
            root: "etl".to_owned(),
            path: "b.py".to_owned(),
        },
    ];
    let dup = DagId::new("dup").unwrap();
    db.apply_dag_changes(
        &[
            DagChange::Conflict {
                dag_id: dup.clone(),
                places: places.clone(),
                pause: true,
            },
            DagChange::Remove { dag_id: sync() },
        ],
        ts(NOW),
    )
    .await
    .unwrap();
    let stored = db.stored_dags().await.unwrap();
    assert_eq!(
        (stored[0].dag_id.as_str(), stored[0].conflict.clone()),
        ("dup", Some(places))
    );
    assert!(stored[1].removed);
    assert_eq!(stored[1].paused, Some(false));
    assert_eq!(db.active_dags().await.unwrap(), []);
}

#[tokio::test]
async fn runs_are_created_counted_queued_and_read() {
    let (db, version) = with_dag().await;
    let first = db
        .insert_run(&run(
            &version,
            RunKind::Scheduled,
            RunState::Running,
            "2026-10-21T01:00:00Z",
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        db.insert_run(&run(
            &version,
            RunKind::Scheduled,
            RunState::Running,
            "2026-10-21T01:00:00Z"
        ))
        .await
        .unwrap(),
        None
    );
    let queued = db
        .insert_run(&run(
            &version,
            RunKind::Event,
            RunState::Queued,
            "2026-10-21T07:00:00.5Z",
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        db.last_scheduled_for(&sync()).await.unwrap(),
        Some(ts("2026-10-21T01:00:00Z"))
    );
    assert_eq!(
        db.nearest_earlier_run(&sync(), ts("2026-10-21T08:00:00Z"))
            .await
            .unwrap(),
        Some(ts("2026-10-21T07:00:00.5Z"))
    );
    assert_eq!(db.running_count(&sync()).await.unwrap(), 1);
    let waiting = db.queued_runs(&sync()).await.unwrap();
    assert_eq!(
        (waiting[0].id.clone(), waiting[0].kind),
        (queued.clone(), RunKind::Event)
    );
    assert_eq!(
        db.runs_in_progress(&sync()).await.unwrap(),
        [first.clone(), queued.clone()]
    );
    let overview = db.run_overview().await.unwrap();
    assert_eq!(overview.running(&sync()), 1);
    assert_eq!(
        overview.last_scheduled(&sync()),
        Some(ts("2026-10-21T01:00:00Z"))
    );
    assert_eq!(overview.queued(&sync()), waiting.as_slice());
    // The same for one DAG named, its ID bound as a parameter.
    let other = DagId::new("other").unwrap();
    assert_eq!(
        db.run_overview_of(&[&sync(), &other]).await.unwrap(),
        overview
    );
    assert_eq!(db.active_dags_of(&[&sync()]).await.unwrap().len(), 1);
    assert_eq!(db.active_dags_of(&[&other]).await.unwrap(), []);
    // A manual run's context in one statement (M5.2g), as the three reads above give it.
    assert_eq!(
        db.trigger_context(&sync(), ts("2026-10-21T08:00:00Z"))
            .await
            .unwrap(),
        (Some(ts("2026-10-21T07:00:00.5Z")), 1, waiting.clone())
    );
    // The held DAGs and the current versions in one statement (M5.2g).
    let (held, versions) = db.held_and_versions().await.unwrap();
    assert_eq!(held, std::collections::BTreeMap::new());
    assert_eq!(versions, db.active_dag_versions().await.unwrap());
    db.start_run(&queued, ts(NOW)).await.unwrap();
    assert_eq!(db.running_count(&sync()).await.unwrap(), 2);

    let listed = db.dag_runs(&sync(), None, 10).await.unwrap();
    assert_eq!(listed[0].id, queued);
    assert_eq!(listed[0].started_at, Some(ts(NOW)));
    let on_day = db
        .dag_runs(&sync(), Some(ts("2026-10-21T01:00:00Z")), 10)
        .await
        .unwrap();
    assert_eq!(on_day.len(), 1);
    assert_eq!(
        db.run_record(&first).await.unwrap().unwrap().kind,
        RunKind::Scheduled
    );
}

/// The All view's Previous and Oldest (DN39) on Postgres: oldest first, from a cursor or not.
#[tokio::test]
async fn every_dags_runs_are_listed_oldest_first_from_a_cursor() {
    let (db, run_id) = with_instances().await;
    let version = db.active_dags().await.unwrap()[0].version_id.clone();
    let older = db
        .insert_run(&run(
            &version,
            RunKind::Scheduled,
            RunState::Success,
            "2026-10-21T01:00:00Z",
        ))
        .await
        .unwrap()
        .unwrap();
    let ids =
        |runs: Vec<schedr_db::reads::RunRecord>| runs.into_iter().map(|r| r.id).collect::<Vec<_>>();
    // Oldest first, from a cursor or not (DN39), with and without the DAG part.
    for part in [None, Some("YN")] {
        let oldest = |after: Option<&str>| RunFilter {
            dag_contains: part.map(str::to_owned),
            limit: 10,
            ascending: true,
            after: after.map(ts),
            ..RunFilter::default()
        };
        let all = ids(db.runs(&oldest(None)).await.unwrap());
        assert_eq!(all, [older.as_str(), run_id.as_str()], "{part:?}");
        let after = ids(db
            .runs(&oldest(Some("2026-10-21T01:00:00Z")))
            .await
            .unwrap());
        assert_eq!(after, [run_id.as_str()], "{part:?}");
        assert_eq!(db.runs_ahead(&oldest(None), 10).await.unwrap(), 0);
    }
}

#[tokio::test]
async fn every_dags_runs_are_listed_filtered_and_paged() {
    let (db, run_id) = with_instances().await;
    let version = db.active_dags().await.unwrap()[0].version_id.clone();
    let older = db
        .insert_run(&run(
            &version,
            RunKind::Scheduled,
            RunState::Success,
            "2026-10-21T01:00:00Z",
        ))
        .await
        .unwrap()
        .unwrap();
    let filter = |state, before: Option<&str>| RunFilter {
        dag_id: Some(sync()),
        dag_contains: None,
        state,
        before: before.map(ts),
        before_run: None,
        limit: 10,
        offset: 0,
        ..RunFilter::default()
    };
    let ids =
        |runs: Vec<schedr_db::reads::RunRecord>| runs.into_iter().map(|r| r.id).collect::<Vec<_>>();
    let all = db
        .runs(&RunFilter {
            limit: 10,
            ..RunFilter::default()
        })
        .await;
    assert_eq!(ids(all.unwrap()), [run_id.as_str(), older.as_str()]);
    let done = db.runs(&filter(Some(RunState::Success), None)).await;
    assert_eq!(ids(done.unwrap()), [older.as_str()]);
    let next = db.runs(&filter(None, Some("2026-10-21T07:00:00Z"))).await;
    assert_eq!(ids(next.unwrap()), [older.as_str()]);
    let other = RunFilter {
        dag_id: Some(DagId::new("other").unwrap()),
        limit: 10,
        ..RunFilter::default()
    };
    assert_eq!(db.runs(&other).await.unwrap(), []);
    // Numbered pages (M5.2j), with and without the DAG part (its own statement here).
    for part in [None, Some("YN")] {
        let paged = |offset| RunFilter {
            dag_contains: part.map(str::to_owned),
            limit: 1,
            offset,
            ..RunFilter::default()
        };
        assert_eq!(ids(db.runs(&paged(1)).await.unwrap()), [older.as_str()]);
        assert_eq!(db.runs_ahead(&paged(0), 10).await.unwrap(), 1, "{part:?}");
        assert_eq!(db.runs_ahead(&paged(1), 10).await.unwrap(), 0, "{part:?}");
    }
    // A DAG's own list, newest planned first, on Postgres too.
    let page = db.dag_runs_page(&sync(), None, 1, 1).await.unwrap();
    assert_eq!(ids(page), [older.as_str()]);
    assert_eq!(
        db.dag_runs_ahead(&sync(), None, (1, 0), 10).await.unwrap(),
        1
    );
    assert_eq!(
        db.dag_runs_ahead(&sync(), None, (1, 1), 10).await.unwrap(),
        0
    );
    // A part of the DAG's ID, any case; `_` and `%` are themselves (the user, 2026-11-16).
    let part = |part: &str| RunFilter {
        dag_contains: Some(part.to_owned()),
        limit: 10,
        ..RunFilter::default()
    };
    assert_eq!(
        ids(db.runs(&part("YN")).await.unwrap()),
        [run_id.as_str(), older.as_str()]
    );
    assert_eq!(db.runs(&part("_")).await.unwrap(), []);
    assert_eq!(db.runs(&part("%")).await.unwrap(), []);
    assert_eq!(db.runs(&part("nothing")).await.unwrap(), []);
    // Runs triggered at the same moment page by ID, none skipped.
    let mut together = Vec::new();
    for planned_for in ["2026-10-19T01:00:00Z", "2026-10-20T01:00:00Z"] {
        let new = NewRun {
            triggered_at: ts("2026-10-21T00:00:00Z"),
            ..run(&version, RunKind::Scheduled, RunState::Queued, planned_for)
        };
        together.push(db.insert_run(&new).await.unwrap().unwrap());
    }
    let after_newer = RunFilter {
        before: Some(ts("2026-10-21T00:00:00Z")),
        before_run: Some(together[1].clone()),
        limit: 10,
        ..RunFilter::default()
    };
    assert_eq!(
        ids(db.runs(&after_newer).await.unwrap()),
        [together[0].as_str()]
    );
}

#[tokio::test]
async fn a_runs_graph_output_and_commands_are_read() {
    let (db, run_id) = with_instances().await;
    let version = db.active_dags().await.unwrap()[0].version_id.clone();
    let older = db
        .insert_run(&run(
            &version,
            RunKind::Scheduled,
            RunState::Success,
            "2026-10-21T01:00:00Z",
        ))
        .await
        .unwrap()
        .unwrap();
    let graph = db.run_dag_json(&run_id).await.unwrap().unwrap();
    assert_eq!(graph, serde_json::to_value(dag()).unwrap());
    let unknown = "0190a3e5-0000-7000-8000-000000000000";
    assert_eq!(db.run_dag_json(&RunId::new(unknown)).await.unwrap(), None);
    // Parsed, from the cache (B137); its mapped instances counted (none here).
    assert_eq!(*db.run_dag(&run_id).await.unwrap().unwrap(), dag());
    assert!(db.run_dag(&RunId::new(unknown)).await.unwrap().is_none());
    assert_eq!(
        db.mapped_instances(&run_id, &id("extract")).await.unwrap(),
        0
    );

    assert_eq!(
        db.run_task_output(&run_id, &id("extract")).await.unwrap(),
        None
    );
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    db.store_output(&ready[0].instance_id, "SUCCESS", &json!({"rows": 3}))
        .await
        .unwrap();
    assert_eq!(
        db.run_task_output(&run_id, &id("extract")).await.unwrap(),
        Some(("SUCCESS".to_owned(), json!({"rows": 3})))
    );

    let trigger = db
        .insert_command(
            &Command::TriggerRun {
                event: None,
                params: None,
                dag_id: sync(),
                planned_for: None,
            },
            "anna",
            ts(NOW),
        )
        .await
        .unwrap();
    let result = json!({"run_id": run_id});
    db.decide_command(
        &trigger,
        CommandStatus::Applied,
        None,
        Some(&result),
        ts(NOW),
    )
    .await
    .unwrap();
    let cancel = db
        .insert_command(
            &Command::CancelRun {
                run_id: RunId::new(String::from(run_id.clone())),
            },
            "anna",
            ts("2026-10-21T08:00:01Z"),
        )
        .await
        .unwrap();
    db.insert_command(
        &Command::CancelRun {
            run_id: RunId::new(String::from(older.clone())),
        },
        "anna",
        ts(NOW),
    )
    .await
    .unwrap();
    let paused = db
        .insert_command(
            &Command::PauseDag {
                dag_id: sync(),
                cancel_runs: true,
            },
            "anna",
            ts("2026-10-21T08:00:02Z"),
        )
        .await
        .unwrap();
    let cancelled = json!({"cancelled_runs": [older, run_id]});
    db.decide_command(
        &paused,
        CommandStatus::Applied,
        None,
        Some(&cancelled),
        ts(NOW),
    )
    .await
    .unwrap();
    let commands = db.run_commands(&run_id).await.unwrap();
    let ids: Vec<&str> = commands.iter().map(|c| c.id.as_str()).collect();
    assert_eq!(ids, [trigger.as_str(), cancel.as_str(), paused.as_str()]);
}

#[tokio::test]
async fn an_attempts_usage_and_core_dump_are_stored() {
    let (db, run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let (attempt_id, _) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let end = AttemptEnd {
        usage: Some(schedr_model::runner::ProcessUsage {
            user_cpu_micros: 1_500_000,
            system_cpu_micros: 250_000,
            peak_rss_bytes: Some(80_000_000),
            major_faults: 3,
            voluntary_context_switches: Some(40),
            involuntary_context_switches: Some(7),
        }),
        core_dumped: true,
        ..AttemptEnd::by_master(AttemptStatus::Failed)
    };
    assert!(db.end_attempt(&attempt_id, &end, ts(NOW)).await.unwrap());
    let attempts = db.task_attempts(&run_id, &id("extract")).await.unwrap();
    assert_eq!(
        (attempts[0].usage, attempts[0].core_dumped),
        (end.usage, true)
    );
}

#[tokio::test]
async fn worker_text_holding_nul_is_stored_with_a_replacement_character() {
    // B105: Postgres refuses NUL in `jsonb` and `text`; a task's error message holding one
    // made the attempt's end fail for ever.
    let (db, run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let (attempt_id, _) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let summary = json!({"exception": "ValueError", "message": "bad\u{0}", "k\u{0}": 1});
    let end = AttemptEnd {
        error_summary: Some(summary.to_string()),
        ..AttemptEnd::by_master(AttemptStatus::Failed)
    };
    assert!(db.end_attempt(&attempt_id, &end, ts(NOW)).await.unwrap());
    let attempts = db.task_attempts(&run_id, &id("extract")).await.unwrap();
    let stored: serde_json::Value =
        serde_json::from_str(attempts[0].error_summary.as_deref().unwrap()).unwrap();
    assert_eq!(
        stored,
        json!({"exception": "ValueError", "message": "bad\u{fffd}", "k\u{fffd}": 1})
    );
}

/// A worker that may come back is left out of the expiry's reads (F14's review), on
/// Postgres's JSON list too: `w1` holds the only unstarted attempt.
pub(super) async fn workers_that_may_come_back_are_left_out(db: &Database) {
    let away = [WorkerId::new("w1")];
    assert_eq!(
        db.unstarted_attempts(ts("2026-10-21T09:00:00Z"), &away, 100)
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        db.unstarted_cleanups(ts("2026-10-21T09:00:00Z"), &away, 100)
            .await
            .unwrap(),
        []
    );
}

#[tokio::test]
async fn upstream_of_runs_reads_outcomes_and_outputs_on_postgres() {
    // The batch read over runs (M5.2a): the run's ID through the `uuid` cast both ways.
    let (db, run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    db.store_output(&ready[0].instance_id, "SUCCESS", &json!({"rows": 3}))
        .await
        .unwrap();
    db.update_instances(
        &run_id,
        &[InstanceUpdate {
            outcome: Some("SUCCESS".to_owned()),
            ..plain_update("extract", TaskInstanceState::Success)
        }],
        ts(NOW),
    )
    .await
    .unwrap();
    let wanted = std::collections::BTreeSet::from([
        (run_id.clone(), id("extract")),
        (run_id.clone(), id("load")),
    ]);
    let upstream = db.upstream_of_runs(&wanted).await.unwrap();
    assert_eq!(
        upstream.outcomes,
        BTreeMap::from([((run_id.clone(), id("extract")), Some("SUCCESS".to_owned()))])
    );
    assert_eq!(
        upstream.outputs,
        BTreeMap::from([((run_id, id("extract")), json!({"rows": 3}))])
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "its steps, their typed IDs spelled out"
)]
async fn attempts_and_outputs_move_a_task_forward() {
    let (db, run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    assert_eq!(
        (ready.len(), ready[0].content_hash.as_str()),
        (1, "sha256:h1")
    );
    let (attempt_id, try_number) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(try_number, 1);
    assert_eq!(
        db.open_attempts(Some(&WorkerId::new("w1")))
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(db.open_attempts(None).await.unwrap().len(), 1);
    assert_eq!(
        db.unstarted_attempts(ts("2026-10-21T09:00:00Z"), &[], 100)
            .await
            .unwrap()
            .len(),
        1
    );
    workers_that_may_come_back_are_left_out(&db).await;
    db.undo_assignment(
        &attempt_id,
        TaskInstanceState::Queued,
        Some(ts(NOW)),
        Some("again"),
        ts(NOW),
    )
    .await
    .unwrap();
    assert_eq!(db.attempt(&attempt_id).await.unwrap(), None);

    let (attempt_id, try_number) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(try_number, 1);
    db.mark_adopted(&attempt_id, ts(NOW)).await.unwrap();
    assert!(db.attempt(&attempt_id).await.unwrap().unwrap().started);
    assert!(
        db.mark_started(&attempt_id, "spawn", ts(NOW))
            .await
            .unwrap()
    );
    let end = AttemptEnd {
        exit_code: Some(0),
        peak_memory_bytes: Some(5_000_000_000),
        duration_ms: Some(3_000_000_000),
        code_hash: Some("sha256:h1".to_owned()),
        ..AttemptEnd::by_master(AttemptStatus::Success)
    };
    assert!(db.end_attempt(&attempt_id, &end, ts(NOW)).await.unwrap());
    let attempts = db.task_attempts(&run_id, &id("extract")).await.unwrap();
    assert_eq!(attempts[0].duration_ms, Some(3_000_000_000));
    db.store_output(&ready[0].instance_id, "SUCCESS", &json!({"rows": 3}))
        .await
        .unwrap();
    db.update_instances(
        &run_id,
        &[InstanceUpdate {
            outcome: Some("SUCCESS".to_owned()),
            used_retry: true,
            ..plain_update("extract", TaskInstanceState::Success)
        }],
        ts(NOW),
    )
    .await
    .unwrap();
    assert_eq!(
        db.output(&ready[0].instance_id).await.unwrap(),
        Some(("SUCCESS".to_owned(), json!({"rows": 3})))
    );
    assert_eq!(
        db.run_outputs(&run_id).await.unwrap(),
        BTreeMap::from([(id("extract"), json!({"rows": 3}))])
    );
    assert_eq!(
        db.outputs_of(&run_id, &[&id("extract"), &id("load")])
            .await
            .unwrap(),
        BTreeMap::from([(id("extract"), json!({"rows": 3}))])
    );
    let tasks = db.run_tasks(&run_id).await.unwrap().unwrap();
    assert_eq!(
        (
            tasks.instances[0].retries_used,
            tasks.instances[0].try_number
        ),
        (1, 1)
    );
    let attempts = db.task_attempts(&run_id, &id("extract")).await.unwrap();
    assert_eq!(attempts[0].status, Some(AttemptStatus::Success));
    assert_eq!(
        db.run_instances(&run_id).await.unwrap()[0]
            .outcome
            .as_deref(),
        Some("SUCCESS")
    );
    assert_eq!(attempts[0].error_summary, None);
}

#[tokio::test]
async fn the_rounds_probe_and_stored_next_fire_times_work_on_postgres() {
    // Decision 485: the probe statement, a round skipping by it, the scheduled DAGs' stored
    // next fire times (migration 0002) and the succeeded times read the same as on SQLite.
    use schedr_db::probe::Check;
    let (db, version) = with_dag().await;
    let now = ts(NOW);
    let probe = db.probe(now).await.unwrap();
    assert!(
        Check::ALL.iter().all(|&c| !probe.found(c)),
        "a new trigger starts paused (decision 459): nothing to do, {probe:?}"
    );
    db.set_paused_at(&sync(), false, now).await.unwrap();
    let probe = db.probe(now).await.unwrap();
    assert!(
        Check::ALL
            .iter()
            .all(|&c| probe.found(c) == (c == Check::Scheduled)),
        "only the schedule, its next fire time unknown, is found: {probe:?}"
    );
    assert_eq!(db.scheduled_due(now).await.unwrap(), [(sync(), None)]);
    let next = ts("2026-10-22T01:00:00Z");
    db.set_next_fire(&sync(), next).await.unwrap();
    assert_eq!(db.scheduled_due(now).await.unwrap(), []);
    assert_eq!(
        db.scheduled_due(next).await.unwrap(),
        [(sync(), Some(next))]
    );
    assert_eq!(
        db.next_fires().await.unwrap(),
        [(sync(), Some(next))].into()
    );
    db.set_next_fire(&sync(), schedr_db::dags::NO_FIRE)
        .await
        .unwrap();
    assert_eq!(db.scheduled_due(next).await.unwrap(), []);
    // A round skips a read its probe found empty, still after a write made in it (one probe a
    // round, M5.2b), noting it; the next round sees the write.
    let (found, stale) = db
        .in_round_noting(now, std::time::Duration::ZERO, async {
            assert!(db.skipped(Check::QueuedRuns).await.unwrap());
            db.insert_run(&run(&version, RunKind::Manual, RunState::Queued, NOW))
                .await
                .unwrap();
            db.dags_with_queued_runs().await.unwrap()
        })
        .await;
    assert_eq!((found, stale), (vec![], true));
    let found = db
        .in_round(
            now,
            std::time::Duration::ZERO,
            Box::pin(async { db.dags_with_queued_runs().await.unwrap() }),
        )
        .await;
    assert_eq!(found, [sync()]);
    let done = "2026-10-21T01:00:00Z";
    db.insert_run(&run(&version, RunKind::Scheduled, RunState::Success, done))
        .await
        .unwrap();
    db.insert_run(&run(&version, RunKind::Scheduled, RunState::Failed, NOW))
        .await
        .unwrap();
    assert_eq!(
        db.succeeded_times(&sync(), ts("2026-10-20T00:00:00Z"), next)
            .await
            .unwrap(),
        std::collections::BTreeSet::from([ts(done)])
    );
}

#[tokio::test]
async fn a_parked_wait_is_looked_at_again_when_what_it_waits_for_happens_on_postgres() {
    // Decision 487: migration 0002's row triggers. A step parked waiting for DAG `sync`
    // comes back when a run of `sync` ends or a task of it ends, a step parked waiting for an
    // event when it is posted, and a parked step whose own state changes loses its look.
    let (db, run_id) = with_instances().await;
    let now = ts(NOW);
    let later = ts("2026-10-21T09:00:00Z");
    let extract = db.ready_instances(now).await.unwrap()[0]
        .instance_id
        .clone();
    let ready = |db: Database| async move { db.ready_instances(ts(NOW)).await.unwrap().len() };
    let park = |dag: Option<&'static str>, event: Option<&'static str>| {
        let (db, extract) = (db.clone(), extract.clone());
        async move { db.park_wait(&extract, later, (dag, event)).await.unwrap() }
    };
    park(Some("sync"), None).await;
    assert_eq!(ready(db.clone()).await, 0, "parked");
    // A task of `sync` ends (this run's `load`, skipped).
    db.update_instances(
        &run_id,
        &[InstanceUpdate {
            task_id: id("load"),
            map_index: -1,
            state: TaskInstanceState::Skipped,
            ready_at: None,
            outcome: None,
            used_retry: false,
            reason: None,
            map_sizes: None,
        }],
        now,
    )
    .await
    .unwrap();
    assert_eq!(ready(db.clone()).await, 1, "a task of its DAG ended");
    park(None, Some("paid")).await;
    assert_eq!(ready(db.clone()).await, 0);
    let event = schedr_db::named_events::NewNamedEvent {
        name: "paid",
        key: "o-1",
        data: &json!({}),
        at: now,
    };
    db.post_named_event(&event, "anna", None, now)
        .await
        .unwrap();
    assert_eq!(ready(db.clone()).await, 1, "its event posted");
    park(Some("sync"), None).await;
    db.update_instances(
        &run_id,
        &[InstanceUpdate {
            task_id: id("extract"),
            map_index: -1,
            state: TaskInstanceState::UpForRetry,
            ready_at: Some(now),
            outcome: None,
            used_retry: true,
            reason: None,
            map_sizes: None,
        }],
        now,
    )
    .await
    .unwrap();
    db.update_instances(
        &run_id,
        &[InstanceUpdate {
            task_id: id("extract"),
            map_index: -1,
            state: TaskInstanceState::Queued,
            ready_at: Some(now),
            outcome: None,
            used_retry: false,
            reason: None,
            map_sizes: None,
        }],
        now,
    )
    .await
    .unwrap();
    assert_eq!(
        ready(db.clone()).await,
        1,
        "its own state changed: no look left"
    );
    // A run of `sync` ends.
    park(Some("sync"), None).await;
    let version = db.active_dags().await.unwrap()[0].version_id.clone();
    let other = db
        .insert_run(&run(
            &version,
            RunKind::Manual,
            RunState::Running,
            "2026-10-21T06:00:00Z",
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ready(db.clone()).await, 0);
    db.finish_run(&other, RunState::Success, now).await.unwrap();
    assert_eq!(ready(db.clone()).await, 1, "a run of its DAG ended");
}

#[tokio::test]
async fn a_groups_starts_dags_and_cleared_strikes_are_stored_on_postgres() {
    // M5.1d: a turn's starts in a statement for each start method, the runs' DAGs read at
    // once, a DAG's wait steps' strikes cleared at once.
    let (db, run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let (attempt_id, _) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let unknown = "0190d0b4-0000-7000-8000-000000000000";
    // M5.1m: each with its own time, never before its assignment.
    let before = ts(NOW)
        .checked_sub(jiff::SignedDuration::from_hours(1))
        .unwrap();
    assert_eq!(
        db.mark_started_many(
            &[(&attempt_id, before), (&AttemptId::new(unknown), ts(NOW))],
            "fork"
        )
        .await
        .unwrap(),
        std::collections::BTreeSet::from([attempt_id.clone()])
    );
    assert!(db.attempt(&attempt_id).await.unwrap().unwrap().started);
    let attempts = db
        .instance_attempts(&run_id, &ready[0].task_id, ready[0].map_index)
        .await
        .unwrap();
    assert_eq!(
        attempts[0].started_at,
        Some(ts(NOW)),
        "clamped to its assignment"
    );
    assert_eq!(
        db.run_dag_ids(&[&run_id, &RunId::new(unknown)])
            .await
            .unwrap(),
        BTreeMap::from([(run_id.clone(), DagId::new("sync").unwrap())])
    );
    db.strike_wait_step(
        (
            &DagId::new("sync").unwrap(),
            &TaskId::new("extract").unwrap(),
        ),
        3,
        "sha256:h1",
        ts(NOW),
    )
    .await
    .unwrap();
    db.strike_wait_step(
        (&DagId::new("sync").unwrap(), &TaskId::new("load").unwrap()),
        3,
        "sha256:h1",
        ts(NOW),
    )
    .await
    .unwrap();
    db.clear_wait_steps(&DagId::new("sync").unwrap(), &["extract", "other"])
        .await
        .unwrap();
    assert_eq!(
        db.wait_step_strikes(
            &DagId::new("sync").unwrap(),
            &TaskId::new("extract").unwrap()
        )
        .await
        .unwrap(),
        None
    );
    assert!(
        db.wait_step_strikes(&DagId::new("sync").unwrap(), &TaskId::new("load").unwrap())
            .await
            .unwrap()
            .is_some()
    );
}

/// B286: of the instances named, those still there and not final, on Postgres's own query.
#[tokio::test]
async fn the_instances_not_final_are_told_apart() {
    let (db, run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let extract = ready[0].instance_id.clone();
    let gone = "01920000-0000-7000-8000-000000000000".to_owned();
    assert_eq!(
        db.not_final(&[extract.clone(), TaskInstanceId::new(gone.clone())])
            .await
            .unwrap(),
        std::collections::BTreeSet::from([extract.clone()])
    );
    db.request_cancel(&run_id, ts(NOW)).await.unwrap();
    db.update_instances(
        &run_id,
        &[InstanceUpdate {
            task_id: id("extract"),
            map_index: -1,
            state: TaskInstanceState::Cancelled,
            ready_at: None,
            outcome: None,
            used_retry: false,
            reason: None,
            map_sizes: None,
        }],
        ts(NOW),
    )
    .await
    .unwrap();
    assert_eq!(
        db.not_final(&[extract, TaskInstanceId::new(gone)])
            .await
            .unwrap(),
        std::collections::BTreeSet::new()
    );
}

#[tokio::test]
async fn failures_retries_requeues_and_cancels_are_stored() {
    let (db, run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let (attempt_id, _) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let failed = AttemptEnd {
        exit_code: Some(1),
        error_kind: Some("input_mismatch".to_owned()),
        error_summary: Some(r#"{"exception": "ValueError"}"#.to_owned()),
        ..AttemptEnd::by_master(AttemptStatus::Failed)
    };
    assert!(db.end_attempt(&attempt_id, &failed, ts(NOW)).await.unwrap());
    let attempts = db.task_attempts(&run_id, &id("extract")).await.unwrap();
    let summary: serde_json::Value =
        serde_json::from_str(attempts[0].error_summary.as_deref().unwrap()).unwrap();
    assert_eq!(summary, json!({"exception": "ValueError"}));

    db.update_instances(
        &run_id,
        &[InstanceUpdate {
            task_id: id("load"),
            map_index: -1,
            state: TaskInstanceState::UpForRetry,
            ready_at: Some(ts(NOW)),
            outcome: None,
            used_retry: true,
            reason: None,
            map_sizes: None,
        }],
        ts(NOW),
    )
    .await
    .unwrap();
    assert_eq!(
        db.due_retries(ts(NOW)).await.unwrap(),
        [(run_id.clone(), id("load"), -1)]
    );
    db.update_instances(
        &run_id,
        &[InstanceUpdate {
            task_id: id("load"),
            map_index: -1,
            state: TaskInstanceState::Unschedulable,
            ready_at: None,
            outcome: None,
            used_retry: false,
            reason: None,
            map_sizes: None,
        }],
        ts(NOW),
    )
    .await
    .unwrap();
    // B284/B285: only the instances named, on Postgres's own query (UUIDs from JSON).
    let other = "01920000-0000-7000-8000-000000000000".to_owned();
    assert_eq!(
        db.requeue_unschedulable_of(&[TaskInstanceId::new(other)], ts(NOW))
            .await
            .unwrap(),
        0
    );
    let load = db.run_tasks(&run_id).await.unwrap().unwrap();
    let load = load
        .instances
        .iter()
        .find(|i| i.task_id == id("load"))
        .unwrap()
        .id
        .clone();
    assert_eq!(
        db.requeue_unschedulable_of(std::slice::from_ref(&load), ts(NOW))
            .await
            .unwrap(),
        1
    );
    db.update_instances(
        &run_id,
        &[InstanceUpdate {
            task_id: id("load"),
            map_index: -1,
            state: TaskInstanceState::Unschedulable,
            ready_at: None,
            outcome: None,
            used_retry: false,
            reason: None,
            map_sizes: None,
        }],
        ts(NOW),
    )
    .await
    .unwrap();
    assert_eq!(db.requeue_unschedulable(ts(NOW)).await.unwrap(), 1);
    db.request_cancel(&run_id, ts(NOW)).await.unwrap();
    db.finish_run(&run_id, RunState::Cancelled, ts(NOW))
        .await
        .unwrap();
    let finished = db.run_tasks(&run_id).await.unwrap().unwrap();
    assert!(finished.cancel_requested);
    assert_eq!(finished.state, RunState::Cancelled);
}
