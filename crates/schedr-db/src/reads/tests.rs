use pretty_assertions::assert_eq;
use schedr_model::{AttemptId, Dag, RunId, WorkerId};
use serde_json::json;
use sqlx::AssertSqlSafe;

use super::*;
use crate::attempts::AttemptEnd;
use crate::dags::{DagChange, NewParse};
use crate::runs::NewRun;

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

fn sync() -> DagId {
    DagId::new("sync").unwrap()
}

fn extract() -> TaskId {
    TaskId::new("extract").unwrap()
}

fn dag() -> Dag {
    serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "a.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1,
        "tasks": [{
            "id": "extract", "kind": "python",
            "settings": {
                "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                "queue": "default", "max_output_size": 1_048_576
            },
            "output_type": {"type": "none"}
        }],
        "edges": []
    }))
    .unwrap()
}

/// A database with DAG `sync` and its version's ID.
async fn with_dag() -> (Database, String) {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "h1",
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w1"),
            parsed_at: ts("2026-10-01T00:00:00Z"),
            files: &[],
        })
        .await
        .unwrap();
    let change = DagChange::Define {
        dag: Box::new(dag()),
        parse_id,
        pause: false,
    };
    db.apply_dag_changes(&[change], ts("2026-10-01T00:00:00Z"))
        .await
        .unwrap();
    let version = db.active_dags().await.unwrap()[0].version_id.clone();
    (db, version)
}

async fn add_run(db: &Database, version: &str, planned_for: &str, state: RunState) -> RunId {
    let dag_id = sync();
    db.insert_run(&NewRun {
        params: &crate::runs::NO_PARAMS,
        event: None,
        dag_id: &dag_id,
        dag_version_id: version,
        kind: RunKind::Manual,
        state,
        planned_for: ts(planned_for),
        since: ts("2026-10-01T00:00:00Z"),
        triggered_at: ts(planned_for),
        triggered_by: "anna",
        parent_run_id: None,
        backfill_id: None,
    })
    .await
    .unwrap()
    .unwrap()
}

#[tokio::test]
async fn a_dags_runs_are_listed_newest_first_and_can_be_filtered() {
    let (db, version) = with_dag().await;
    let older = add_run(&db, &version, "2026-10-14T03:00:00Z", RunState::Queued).await;
    let newer = add_run(&db, &version, "2026-10-15T03:00:00Z", RunState::Running).await;
    let runs = db.dag_runs(&sync(), None, 10).await.unwrap();
    let ids: Vec<&str> = runs.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(ids, [newer.as_str(), older.as_str()]);
    let first = &runs[0];
    assert_eq!(
        (
            first.dag_id.as_str(),
            first.kind,
            first.state,
            first.triggered_by.as_str()
        ),
        ("sync", RunKind::Manual, RunState::Running, "anna")
    );
    assert_eq!(first.planned_for, ts("2026-10-15T03:00:00Z"));
    assert_eq!(first.started_at, Some(ts("2026-10-15T03:00:00Z")));
    assert_eq!(runs[1].started_at, None);
    assert_eq!(first.ended_at, None);

    let on_day = db
        .dag_runs(&sync(), Some(ts("2026-10-14T03:00:00Z")), 10)
        .await
        .unwrap();
    assert_eq!(on_day.len(), 1);
    assert_eq!(on_day[0].id, older);
    assert_eq!(db.dag_runs(&sync(), None, 1).await.unwrap().len(), 1);
    assert_eq!(db.run_record(&newer).await.unwrap().unwrap(), runs[0]);
    assert_eq!(
        db.run_record(&RunId::new("0190a3e5-0000-7000-8000-000000000000"))
            .await
            .unwrap(),
        None
    );
}

/// Defines DAG `other` (the same tasks as `sync`) and returns its version's ID.
async fn add_other_dag(db: &Database) -> String {
    let mut other = dag();
    other.id = DagId::new("other").unwrap();
    let change = DagChange::Define {
        dag: Box::new(other),
        parse_id: db
            .insert_parse(&NewParse {
                root: "etl",
                content_hash: "h2",
                schedr_version: "1.0.0",
                worker_id: &WorkerId::new("w1"),
                parsed_at: ts("2026-10-01T00:00:00Z"),
                files: &[],
            })
            .await
            .unwrap(),
        pause: false,
    };
    db.apply_dag_changes(&[change], ts("2026-10-01T00:00:00Z"))
        .await
        .unwrap();
    db.active_dags()
        .await
        .unwrap()
        .into_iter()
        .find(|d| d.dag.id.as_str() == "other")
        .unwrap()
        .version_id
}

/// Numbered pages (M5.2j): an offset, and what follows looked at up to a bound, with and
/// without the DAG part (a statement of its own).
#[tokio::test]
async fn all_runs_are_paged_saying_what_follows() {
    let (db, version) = with_dag().await;
    let mut made = Vec::new();
    for at in [
        "2026-10-16T03:00:00Z",
        "2026-10-15T03:00:00Z",
        "2026-10-14T03:00:00Z",
    ] {
        made.push(add_run(&db, &version, at, RunState::Success).await);
    }
    let ids = |runs: Vec<RunRecord>| runs.into_iter().map(|r| r.id).collect::<Vec<_>>();
    let paged = |offset, dag_contains: Option<&str>| RunFilter {
        dag_contains: dag_contains.map(str::to_owned),
        limit: 1,
        offset,
        ..RunFilter::default()
    };
    assert_eq!(
        ids(db.runs(&paged(1, None)).await.unwrap()),
        [made[1].as_str()]
    );
    assert_eq!(
        ids(db.runs(&paged(3, None)).await.unwrap()),
        Vec::<String>::new()
    );
    assert_eq!(db.runs_ahead(&paged(0, None), 10).await.unwrap(), 2);
    assert_eq!(
        db.runs_ahead(&paged(0, None), 1).await.unwrap(),
        1,
        "at most what's asked"
    );
    assert_eq!(
        db.runs_ahead(&paged(2, None), 10).await.unwrap(),
        0,
        "the last page"
    );
    assert_eq!(
        ids(db.runs(&paged(2, Some("YN"))).await.unwrap()),
        [made[2].as_str()]
    );
    assert_eq!(db.runs_ahead(&paged(1, Some("YN")), 10).await.unwrap(), 1);
    assert_eq!(
        db.runs_ahead(&paged(0, Some("nothing")), 10).await.unwrap(),
        0
    );
    // Oldest first, from a cursor or not (the All view's Previous and Oldest, DN39).
    let oldest =
        |after: Option<&str>, after_run: Option<&str>, dag_contains: Option<&str>| RunFilter {
            dag_contains: dag_contains.map(str::to_owned),
            limit: 2,
            ascending: true,
            after: after.map(ts),
            after_run: (after_run.map(str::to_owned)).map(RunId::new),
            ..RunFilter::default()
        };
    for part in [None, Some("YN")] {
        let first = ids(db.runs(&oldest(None, None, part)).await.unwrap());
        assert_eq!(first, [made[2].as_str(), made[1].as_str()], "{part:?}");
        let after = oldest(Some("2026-10-14T03:00:00Z"), None, part);
        assert_eq!(
            ids(db.runs(&after).await.unwrap()),
            [made[1].as_str(), made[0].as_str()]
        );
        assert_eq!(db.runs_ahead(&after, 10).await.unwrap(), 0);
        assert_eq!(
            db.runs_ahead(&oldest(None, None, part), 10).await.unwrap(),
            1
        );
    }
    // At the cursor's moment, past its run by ID (a round triggers its runs together).
    let same = oldest(Some("2026-10-14T03:00:00Z"), Some(made[2].as_str()), None);
    assert_eq!(ids(db.runs(&same).await.unwrap())[0], made[1]);

    // A DAG's own list, newest planned first.
    let dag = DagId::new("sync").unwrap();
    let page = db.dag_runs_page(&dag, None, 1, 1).await.unwrap();
    assert_eq!(ids(page), [made[1].as_str()]);
    assert_eq!(db.dag_runs_ahead(&dag, None, (1, 1), 10).await.unwrap(), 1);
    assert_eq!(db.dag_runs_ahead(&dag, None, (2, 1), 10).await.unwrap(), 0);
}

#[tokio::test]
async fn all_runs_are_listed_newest_triggered_first_filtered_and_paged() {
    let (db, version) = with_dag().await;
    let other_version = add_other_dag(&db).await;
    let first = add_run(&db, &version, "2026-10-14T03:00:00Z", RunState::Success).await;
    let second = add_run(&db, &version, "2026-10-15T03:00:00Z", RunState::Failed).await;
    let other = db
        .insert_run(&NewRun {
            params: &crate::runs::NO_PARAMS,
            event: None,
            dag_id: &DagId::new("other").unwrap(),
            dag_version_id: &other_version,
            kind: RunKind::Manual,
            state: RunState::Success,
            planned_for: ts("2026-10-16T03:00:00Z"),
            since: ts("2026-10-01T00:00:00Z"),
            triggered_at: ts("2026-10-16T03:00:00Z"),
            triggered_by: "anna",
            parent_run_id: None,
            backfill_id: None,
        })
        .await
        .unwrap()
        .unwrap();
    let ids = |runs: Vec<RunRecord>| runs.into_iter().map(|r| r.id).collect::<Vec<_>>();
    let filter = |dag: Option<&str>, state, before: Option<&str>, limit| RunFilter {
        dag_id: dag.map(|d| DagId::new(d).unwrap()),
        dag_contains: None,
        state,
        before: before.map(ts),
        before_run: None,
        limit,
        offset: 0,
        ..RunFilter::default()
    };

    let all = db.runs(&filter(None, None, None, 10)).await.unwrap();
    assert_eq!(all[0].dag_id.as_str(), "other");
    assert_eq!(ids(all), [other.as_str(), second.as_str(), first.as_str()]);
    let sync_only = db.runs(&filter(Some("sync"), None, None, 10)).await;
    assert_eq!(ids(sync_only.unwrap()), [second.as_str(), first.as_str()]);
    let successes = db
        .runs(&filter(None, Some(RunState::Success), None, 10))
        .await;
    assert_eq!(ids(successes.unwrap()), [other.as_str(), first.as_str()]);
    let page = db.runs(&filter(None, None, None, 2)).await.unwrap();
    let next = db
        .runs(&filter(None, None, Some("2026-10-15T03:00:00Z"), 2))
        .await;
    assert_eq!(ids(page), [other.as_str(), second.as_str()]);
    assert_eq!(ids(next.unwrap()), [first.as_str()]);
    let both = db
        .runs(&filter(Some("sync"), Some(RunState::Failed), None, 10))
        .await;
    assert_eq!(ids(both.unwrap()), [second.as_str()]);
    let capped = db.runs(&filter(None, None, None, u32::MAX)).await;
    assert_eq!(capped.unwrap().len(), 3);

    // A part of the DAG's ID, any case (the Runs page's field, the user 2026-11-16); `%` and
    // `_` are themselves, not a pattern's: `_` would match any letter.
    let part = |part: &str, state| RunFilter {
        dag_contains: Some(part.to_owned()),
        state,
        limit: 10,
        ..RunFilter::default()
    };
    let found = |runs: Result<Vec<RunRecord>, DbError>| ids(runs.unwrap());
    assert_eq!(
        found(db.runs(&part("YN", None)).await),
        [second.as_str(), first.as_str()]
    );
    assert_eq!(found(db.runs(&part("th", None)).await), [other.as_str()]);
    assert_eq!(
        found(db.runs(&part("s", Some(RunState::Failed))).await),
        [second.as_str()]
    );
    assert_eq!(found(db.runs(&part("_", None)).await), Vec::<&str>::new());
    assert_eq!(found(db.runs(&part("%", None)).await), Vec::<&str>::new());
    assert_eq!(
        found(db.runs(&part("nothing", None)).await),
        Vec::<&str>::new()
    );
}

#[tokio::test]
async fn runs_triggered_together_are_paged_by_id_none_skipped() {
    let (db, version) = with_dag().await;
    let together = "2026-10-21T08:00:00Z";
    let mut created = Vec::new();
    for planned_for in [
        "2026-10-18T03:00:00Z",
        "2026-10-19T03:00:00Z",
        "2026-10-20T03:00:00Z",
    ] {
        let run = NewRun {
            params: &crate::runs::NO_PARAMS,
            event: None,
            dag_id: &sync(),
            dag_version_id: &version,
            kind: RunKind::Scheduled,
            state: RunState::Queued,
            planned_for: ts(planned_for),
            since: ts("2026-10-01T00:00:00Z"),
            triggered_at: ts(together),
            triggered_by: "scheduler",
            parent_run_id: None,
            backfill_id: None,
        };
        created.push(db.insert_run(&run).await.unwrap().unwrap());
    }
    let page = |before: Option<&str>, before_run: Option<&RunId>| RunFilter {
        before: before.map(ts),
        before_run: before_run.cloned(),
        limit: 2,
        ..RunFilter::default()
    };
    let first: Vec<RunId> = db
        .runs(&page(None, None))
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.id)
        .collect();
    assert_eq!(first, [created[2].clone(), created[1].clone()]);
    let next = db
        .runs(&page(Some(together), Some(&first[1])))
        .await
        .unwrap();
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].id, created[0]);
    // The time alone skips what is left at that moment.
    assert_eq!(db.runs(&page(Some(together), None)).await.unwrap(), []);
    // Oldest first the same way, by the cursor's run (agy's review: a cursor without it
    // passed every test).
    let back = |after: Option<&str>, after_run: Option<&RunId>| RunFilter {
        ascending: true,
        after: after.map(ts),
        after_run: after_run.cloned(),
        limit: 2,
        ..RunFilter::default()
    };
    let ids = |runs: Vec<RunRecord>| runs.into_iter().map(|r| r.id).collect::<Vec<_>>();
    let oldest = ids(db.runs(&back(None, None)).await.unwrap());
    assert_eq!(oldest, [created[0].clone(), created[1].clone()]);
    let newer = ids(db
        .runs(&back(Some(together), Some(&oldest[1])))
        .await
        .unwrap());
    assert_eq!(newer, [created[2].clone()]);
    assert_eq!(db.runs(&back(Some(together), None)).await.unwrap(), []);
}

#[tokio::test]
async fn a_runs_dag_and_a_tasks_output_are_read() {
    let (db, version) = with_dag().await;
    let run_id = add_run(&db, &version, "2026-10-15T03:00:00Z", RunState::Running).await;
    let stored = db.run_dag_json(&run_id).await.unwrap().unwrap();
    assert_eq!(stored, serde_json::to_value(dag()).unwrap());
    let unknown = "0190a3e5-0000-7000-8000-000000000000";
    assert_eq!(db.run_dag_json(&RunId::new(unknown)).await.unwrap(), None);

    let now = ts("2026-10-15T03:00:01Z");
    db.create_instances(&run_id, &[(extract(), -1, TaskInstanceState::Queued)], now)
        .await
        .unwrap();
    assert_eq!(db.run_task_output(&run_id, &extract()).await.unwrap(), None);
    let instance = db.ready_instances(now).await.unwrap()[0]
        .instance_id
        .clone();
    db.store_output(&instance, "SUCCESS", &json!({"rows": 3}))
        .await
        .unwrap();
    assert_eq!(
        db.run_task_output(&run_id, &extract()).await.unwrap(),
        Some(("SUCCESS".to_owned(), json!({"rows": 3})))
    );
    let missing = TaskId::new("load").unwrap();
    assert_eq!(db.run_task_output(&run_id, &missing).await.unwrap(), None);
    assert_eq!(
        db.run_task_output(&RunId::new(unknown), &extract())
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn a_runs_instances_and_attempts_are_shown() {
    let (db, version) = with_dag().await;
    let run_id = add_run(&db, &version, "2026-10-15T03:00:00Z", RunState::Running).await;
    let now = ts("2026-10-15T03:00:01Z");
    db.create_instances(&run_id, &[(extract(), -1, TaskInstanceState::Queued)], now)
        .await
        .unwrap();
    let ready = db.ready_instances(now).await.unwrap();
    let (attempt_id, _) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), now)
        .await
        .unwrap()
        .unwrap();
    let end = AttemptEnd {
        exit_code: Some(1),
        error_kind: Some("import_failed".to_owned()),
        error_summary: Some("{}".to_owned()),
        duration_ms: Some(1_234),
        code_hash: Some("sha256:a".to_owned()),
        ..AttemptEnd::by_master(AttemptStatus::Failed)
    };
    assert_eq!(
        db.run_code_hashes(&run_id).await.unwrap(),
        Vec::<String>::new()
    );
    db.end_attempt(&attempt_id, &end, now).await.unwrap();
    assert_eq!(db.run_code_hashes(&run_id).await.unwrap(), ["sha256:a"]);

    let instances = db.run_instances(&run_id).await.unwrap();
    assert_eq!(instances.len(), 1);
    assert_eq!(
        (
            instances[0].task_id.as_str(),
            instances[0].state,
            instances[0].try_number
        ),
        ("extract", TaskInstanceState::Running, 1)
    );
    let attempts = db.task_attempts(&run_id, &extract()).await.unwrap();
    assert_eq!(attempts.len(), 1);
    let attempt = &attempts[0];
    assert_eq!(
        (
            attempt.try_number,
            attempt.worker_id.as_ref().map(WorkerId::as_str),
            attempt.status
        ),
        (1, Some("w1"), Some(AttemptStatus::Failed))
    );
    assert_eq!(attempt.exit_code, Some(1));
    assert_eq!(attempt.duration_ms, Some(1_234));
    assert_eq!(attempt.error_kind.as_deref(), Some("import_failed"));
    assert_eq!(attempt.assigned_at, now);
    assert_eq!(attempt.ended_at, Some(now));
    assert_eq!(attempt.started_at, None);
    assert_eq!(attempt.start_method, None);
}

#[tokio::test]
async fn an_attempts_cleanup_and_handles_are_shown() {
    let (db, version) = with_dag().await;
    let run_id = add_run(&db, &version, "2026-10-15T03:00:00Z", RunState::Running).await;
    let now = ts("2026-10-15T03:00:01Z");
    db.create_instances(&run_id, &[(extract(), -1, TaskInstanceState::Queued)], now)
        .await
        .unwrap();
    let ready = db.ready_instances(now).await.unwrap();
    let (attempt_id, _) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), now)
        .await
        .unwrap()
        .unwrap();
    let handles = [
        r#"{"handle_type":"Job","value":{"id":1}}"#.to_owned(),
        r#"{"handle_type":"Job","value":{"id":2}}"#.to_owned(),
    ];
    assert!(
        db.add_cleanup_handles(&attempt_id, 0, &handles, 1 << 20)
            .await
            .unwrap()
    );
    let before = db.task_attempts(&run_id, &extract()).await.unwrap();
    assert_eq!(before[0].cleanup.handles, handles, "shown while it runs");
    assert_eq!(before[0].cleanup.result, None);
    let end = AttemptEnd {
        cleanup: Some(crate::attempts::CleanupEnd {
            result: schedr_model::CleanupResult::Failed,
            tries: 2,
            duration_ms: 70,
            error_kind: Some("exit".to_owned()),
            error_summary: Some(r#"{"exception": "Boom"}"#.to_owned()),
        }),
        ..AttemptEnd::by_master(AttemptStatus::Failed)
    };
    db.end_attempt(&attempt_id, &end, now).await.unwrap();
    let attempts = db.task_attempts(&run_id, &extract()).await.unwrap();
    let cleanup = &attempts[0].cleanup;
    assert_eq!(
        (
            cleanup.result,
            cleanup.tries,
            cleanup.duration_ms,
            cleanup.moves
        ),
        (
            Some(schedr_model::CleanupResult::Failed),
            Some(2),
            Some(70),
            0
        )
    );
    assert_eq!(cleanup.error_kind.as_deref(), Some("exit"));
    assert_eq!(cleanup.handles.len(), 2);
}

#[tokio::test]
async fn stored_values_that_dont_read_are_errors() {
    let (db, version) = with_dag().await;
    let run_id = add_run(&db, &version, "2026-10-15T03:00:00Z", RunState::Running).await;
    db.create_instances(
        &run_id,
        &[(extract(), -1, TaskInstanceState::Queued)],
        ts("2026-10-15T03:00:01Z"),
    )
    .await
    .unwrap();
    let crate::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("expected SQLite")
    };
    for (statement, what) in [
        ("UPDATE runs SET ended_at = 'later'", "runs.ended_at"),
        (
            "UPDATE runs SET ended_at = NULL, dag_id = 'bad id!'",
            "runs.dag_id",
        ),
    ] {
        sqlx::query("PRAGMA foreign_keys = OFF")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query(AssertSqlSafe(statement.to_owned()))
            .execute(pool)
            .await
            .unwrap();
        let error = db.run_record(&run_id).await.unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with(&format!("invalid stored data in {what}: ")),
            "{error}"
        );
    }
    sqlx::query("UPDATE task_instances SET task_id = 'bad id!'")
        .execute(pool)
        .await
        .unwrap();
    let error = db.run_instances(&run_id).await.unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with("invalid stored data in task_instances.task_id: "),
        "{error}"
    );
}

#[tokio::test]
async fn states_are_counted_for_the_masters_gauges() {
    let (db, version) = with_dag().await;
    assert_eq!(db.state_counts().await.unwrap(), StateCounts::default());
    let running = add_run(&db, &version, "2026-10-15T03:00:00Z", RunState::Running).await;
    add_run(&db, &version, "2026-10-14T03:00:00Z", RunState::Success).await;
    let done = add_run(&db, &version, "2026-10-13T03:00:00Z", RunState::Success).await;
    let now = ts("2026-10-15T03:00:01Z");
    db.create_instances(&running, &[(extract(), -1, TaskInstanceState::Queued)], now)
        .await
        .unwrap();
    // A finished run's tasks don't count.
    db.create_instances(&done, &[(extract(), -1, TaskInstanceState::Success)], now)
        .await
        .unwrap();
    db.register_worker(
        &crate::workers::WorkerRegistration {
            id: &WorkerId::new("w1"),
            incarnation: "0190a0a0-0000-7000-8000-000000000001",
            protocol_version: "1.0",
            schedr_version: "1.0.0",
            queues: &[],
            slots: 2,
            watcher_slots: 0,
            log_endpoint: "",
        },
        now,
    )
    .await
    .unwrap();
    assert_eq!(
        db.state_counts().await.unwrap(),
        StateCounts {
            runs: vec![
                ("running".to_owned(), "manual".to_owned(), 1),
                ("success".to_owned(), "manual".to_owned(), 2),
            ],
            tasks: vec![("queued".to_owned(), 1)],
            workers: vec![("active".to_owned(), 1)],
        }
    );
}

/// An attempt of `extract`, assigned to `w1`, in a running run; returns the run and attempt.
async fn assigned(db: &Database, version: &str) -> (RunId, AttemptId) {
    let run_id = add_run(db, version, "2026-10-15T03:00:00Z", RunState::Running).await;
    let now = ts("2026-10-15T03:00:01Z");
    db.create_instances(&run_id, &[(extract(), -1, TaskInstanceState::Queued)], now)
        .await
        .unwrap();
    let ready = db.ready_instances(now).await.unwrap();
    let (attempt_id, _) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), now)
        .await
        .unwrap()
        .unwrap();
    (run_id, attempt_id)
}

fn cleanup_end(result: schedr_model::CleanupResult) -> crate::attempts::CleanupEnd {
    crate::attempts::CleanupEnd {
        result,
        tries: 1,
        duration_ms: 10,
        error_kind: None,
        error_summary: None,
    }
}

#[tokio::test]
async fn the_handles_the_master_has_count_from_the_first_without_a_gap() {
    // Codex's review of B169: a handle stored past a gap isn't one the worker may skip.
    let (db, version) = with_dag().await;
    let (_, attempt_id) = assigned(&db, &version).await;
    let handle = |id: u32| format!(r#"{{"handle_type":"Job","value":{{"id":{id}}}}}"#);
    db.add_cleanup_handles(&attempt_id, 1, &[handle(1)], 1 << 20)
        .await
        .unwrap();
    assert_eq!(db.cleanup_handles_unbroken(&attempt_id).await.unwrap(), 0);
    db.add_cleanup_handles(&attempt_id, 0, &[handle(0)], 1 << 20)
        .await
        .unwrap();
    assert_eq!(db.cleanup_handles_unbroken(&attempt_id).await.unwrap(), 2);
}

#[tokio::test]
async fn a_rest_cleanup_keeps_a_lost_one_failed_whichever_comes_first() {
    // Codex's review of B169: `worker_lost` is a failure; an `ok` rest didn't keep it.
    use schedr_model::CleanupResult::{Ok as Clean, WorkerLost};
    let (db, version) = with_dag().await;
    let now = ts("2026-10-15T03:00:02Z");
    for rest_first in [true, false] {
        let (run_id, attempt_id) = assigned(&db, &version).await;
        let end = AttemptEnd {
            cleanup: Some(cleanup_end(WorkerLost)),
            ..AttemptEnd::by_master(AttemptStatus::Lost)
        };
        if rest_first {
            assert!(
                db.add_rest_cleanup(&attempt_id, &cleanup_end(Clean))
                    .await
                    .unwrap()
            );
            db.end_attempt(&attempt_id, &end, now).await.unwrap();
        } else {
            db.end_attempt(&attempt_id, &end, now).await.unwrap();
            assert!(
                db.add_rest_cleanup(&attempt_id, &cleanup_end(Clean))
                    .await
                    .unwrap()
            );
        }
        assert!(
            !db.add_rest_cleanup(&attempt_id, &cleanup_end(Clean))
                .await
                .unwrap(),
            "added once"
        );
        let attempts = db.task_attempts(&run_id, &extract()).await.unwrap();
        let cleanup = &attempts[0].cleanup;
        assert_eq!(
            (cleanup.result, cleanup.tries),
            (Some(WorkerLost), Some(2)),
            "rest first: {rest_first}"
        );
    }
}

#[tokio::test]
async fn the_rest_is_owed_by_the_worker_the_cleanup_first_moved_from() {
    // Codex's review of B169: a second move made the worker it moved from last the one asked.
    let (db, version) = with_dag().await;
    let (_, attempt_id) = assigned(&db, &version).await;
    let now = ts("2026-10-15T03:00:02Z");
    db.move_cleanup(&attempt_id, b"lost", now).await.unwrap();
    assert!(
        db.assign_cleanup(&attempt_id, &WorkerId::new("w2"), now)
            .await
            .unwrap()
    );
    db.move_cleanup(&attempt_id, b"lost", now).await.unwrap();
    assert_eq!(
        db.rest_owed_by(&attempt_id)
            .await
            .unwrap()
            .as_ref()
            .map(WorkerId::as_str),
        Some("w1")
    );
    assert_eq!(
        db.cleanup_moved_from(&attempt_id)
            .await
            .unwrap()
            .as_ref()
            .map(WorkerId::as_str),
        Some("w2")
    );
}

#[tokio::test]
async fn migration_0003_marks_the_cleanups_and_wait_steps_of_unfinished_runs() {
    // Instances stored before the migration get `cleanup` and `wait_step` from their run's DAG
    // version, only for runs not finished (Codex's review: a history-wide statement could hold
    // SQLite's write lock past the master's lease): its backfill run again on a DAG naming
    // `extract` a resource's cleanup and making it a sensor.
    let (db, version) = with_dag().await;
    let running = add_run(&db, &version, "2026-10-15T03:00:00Z", RunState::Running).await;
    let done = add_run(&db, &version, "2026-10-15T04:00:00Z", RunState::Success).await;
    let now = ts("2026-10-15T03:00:01Z");
    for run in [&running, &done] {
        db.create_instances(run, &[(extract(), -1, TaskInstanceState::Queued)], now)
            .await
            .unwrap();
    }
    let crate::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("SQLite")
    };
    sqlx::query(
        "UPDATE dag_versions SET dag_json = json_set(dag_json, '$.resources', \
         json('[{\"setup\": \"other\", \"cleanup\": \"extract\", \"users\": []}]'), \
         '$.tasks[0].kind', 'sensor')",
    )
    .execute(pool)
    .await
    .unwrap();
    let migration = include_str!("../../migrations/sqlite/0003_cleanup_wait_steps.sql");
    // The backfill: its UPDATEs, not the tables the migration creates after them.
    let after = migration
        .find("-- What a running attempt reported")
        .unwrap_or(migration.len());
    let backfill = &migration[migration.find("UPDATE").unwrap()..after];
    sqlx::raw_sql(sqlx::AssertSqlSafe(backfill))
        .execute(pool)
        .await
        .unwrap();
    let marked = |run: String| async move {
        sqlx::query_as::<_, (i64, i64)>(
            "SELECT cleanup, wait_step FROM task_instances WHERE run_id = $1",
        )
        .bind(run)
        .fetch_one(pool)
        .await
        .unwrap()
    };
    assert_eq!(marked(String::from(running)).await, (1, 1));
    assert_eq!(
        marked(String::from(done)).await,
        (0, 0),
        "a finished run's left as it was"
    );
}

#[tokio::test]
async fn a_runs_cleanups_and_wait_steps_are_marked_as_their_instances_are_made() {
    let (db, version) = with_dag().await;
    let run = add_run(&db, &version, "2026-10-15T03:00:00Z", RunState::Running).await;
    let mut dag = serde_json::to_value(dag()).unwrap();
    dag["tasks"][0]["kind"] = json!("sensor");
    dag["tasks"][0]["mode"] = json!("loop");
    let load = json!({"id": "load", "kind": "python",
        "settings": {"retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
            "queue": "default", "max_output_size": 1_048_576},
        "output_type": {"type": "none"}});
    dag["tasks"].as_array_mut().unwrap().push(load);
    dag["resources"] = json!([{"setup": "extract", "cleanup": "load", "users": []}]);
    let dag: Dag = serde_json::from_value(dag).unwrap();
    let load_id = TaskId::new("load").unwrap();
    db.create_instances_of(
        &run,
        Some(&dag),
        &[
            (extract(), -1, TaskInstanceState::Queued),
            (load_id, -1, TaskInstanceState::Scheduled),
        ],
        ts("2026-10-15T03:00:01Z"),
    )
    .await
    .unwrap();
    let crate::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("SQLite")
    };
    let marks: Vec<(String, i64, i64)> =
        sqlx::query_as("SELECT task_id, cleanup, wait_step FROM task_instances ORDER BY task_id")
            .fetch_all(pool)
            .await
            .unwrap();
    assert_eq!(
        marks,
        [("extract".to_owned(), 0, 1), ("load".to_owned(), 1, 0)]
    );
}
