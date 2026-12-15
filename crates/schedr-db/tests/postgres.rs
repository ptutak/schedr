//! Every query on Postgres (the unit tests run them on SQLite): the same text is typed per
//! backend, so each one must work on both.
//!
//! Needs `SCHEDR_TEST_POSTGRES_URL`, an administrative connection to a Postgres server (`make
//! test-integration` starts one in Docker); each test gets a database of its own.

#![allow(clippy::unwrap_used)] // a test unwraps freely (clippy.toml allows it in unit tests)

use std::collections::BTreeMap;

use jiff::Timestamp;
use pretty_assertions::assert_eq;
use schedr_db::attempts::{AttemptEnd, CleanupEnd};
use schedr_db::commands::Submitted;
use schedr_db::dags::{DagChange, NewParse};
use schedr_db::instances::InstanceUpdate;
use schedr_db::reads::RunFilter;
use schedr_db::runs::NewRun;
use schedr_db::triggers::{Poked, TriggerEnd};
use schedr_db::{Backend, Database, DbError, Pool, SchemaStatus};
use schedr_model::commands::{Command, CommandStatus};
use schedr_model::runner::{ErrorSummary, ParsedFile};
use schedr_model::{
    AttemptStatus, CleanupResult, Dag, DagId, DagLocation, RunKind, RunState, TaskId,
    TaskInstanceState,
};
use serde_json::json;
use sqlx::{AssertSqlSafe, Connection as _};

/// `EventNamed("paid")`, taking messages as by default, as the reads want it.
static PAID: std::sync::LazyLock<(schedr_model::task::EventOf, schedr_model::messages::Accepts)> =
    std::sync::LazyLock::new(|| {
        (
            schedr_model::task::EventOf::Name(schedr_model::EventName::new("paid").unwrap()),
            schedr_model::messages::Accepts::default(),
        )
    });

fn paid() -> schedr_db::named_events::Wanted<'static> {
    schedr_db::named_events::Wanted {
        of: &PAID.0,
        messages: &PAID.1,
    }
}

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

const NOW: &str = "2026-10-21T08:00:00.250Z";

/// A migrated database of this test's own on the test server.
async fn fresh() -> Database {
    let db = Database::connect(&fresh_url().await).await.unwrap();
    assert_eq!(db.backend(), Backend::Postgres);
    db.migrate().await.unwrap();
    db
}

/// A new, empty database of this test's own on the test server: its URL.
async fn fresh_url() -> String {
    fresh_url_as("").await
}

/// [`fresh_url`] created with `options` (`CREATE DATABASE`'s own, e.g. a locale).
async fn fresh_url_as(options: &str) -> String {
    let admin = std::env::var("SCHEDR_TEST_POSTGRES_URL").expect(
        "SCHEDR_TEST_POSTGRES_URL: an administrative Postgres URL (`make test-integration` starts \
         a server and sets it)",
    );
    let name = format!("t_{}", uuid::Uuid::now_v7().simple());
    let pool = sqlx::PgPool::connect(&admin).await.unwrap();
    sqlx::query(AssertSqlSafe(format!("CREATE DATABASE {name} {options}")))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let (server, _) = admin.rsplit_once('/').unwrap();
    format!("{server}/{name}")
}

#[tokio::test]
async fn prepared_statements_keep_a_query_prepared_on_its_connection_only_when_asked() {
    // `[database] prepared_statements` (M5.2b, B256): kept, a query is parsed and planned once
    // per connection; off, each is an unnamed statement, which any pooler passes, and nothing
    // is left on the connection (B256: before, each query was prepared under a new name and
    // kept until the connection retired).
    let url = fresh_url().await;
    // A URL turning sqlx's cache off wins (Codex's review): nothing kept, the setting on or not.
    let uncached = format!("{url}?statement-cache-capacity=0");
    for (url, prepared, kept) in [
        (&url, false, false),
        (&url, true, true),
        (&uncached, true, false),
    ] {
        let db = Database::connect_prepared(url, std::time::Duration::from_secs(10), prepared)
            .await
            .unwrap();
        let held = db.statements_kept().await.unwrap();
        assert_eq!(
            held > 0,
            kept,
            "{url}, prepared_statements = {prepared}: {held} kept"
        );
    }
}

fn sync() -> DagId {
    DagId::new("sync").unwrap()
}

fn id(text: &str) -> TaskId {
    TaskId::new(text).unwrap()
}

fn dag() -> Dag {
    let task = |name: &str, arguments: serde_json::Value| {
        json!({
            "id": name, "kind": "python", "arguments": arguments,
            "settings": {
                "retries": 1, "retry_delay_ms": 0, "timeout_ms": null,
                "queue": "default", "max_output_size": 1_048_576
            },
            "output_type": {"type": "any"}
        })
    };
    serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "sync.py"},
        "trigger": {"kind": "cron", "expression": "0 3 * * *", "timezone": "Europe/Warsaw", "catchup": false},
        "initial_since": null,
        "max_active_runs": 1,
        "tasks": [
            task("extract", json!({})),
            task("load", json!({"rows": {"ref": {"kind": "output", "task": "extract"}}}))
        ],
        "edges": [{"from": "extract", "to": "load", "kind": "data"}]
    }))
    .unwrap()
}

fn files() -> Vec<ParsedFile> {
    vec![
        ParsedFile {
            script_roots: Vec::new(),
            path: "sync.py".to_owned(),
            dags: vec![dag()],
            connections: Vec::new(),
            error: None,
            warnings: Vec::new(),
        },
        ParsedFile {
            script_roots: Vec::new(),
            path: "bad.py".to_owned(),
            dags: vec![],
            connections: Vec::new(),
            error: Some(ErrorSummary {
                exception: "ImportError".to_owned(),
                message: "no module".to_owned(),
                traceback: "...".to_owned(),
            }),
            warnings: Vec::new(),
        },
    ]
}

/// A database with DAG `sync` defined from a parse; returns it with the version's ID.
async fn with_dag() -> (Database, String) {
    let db = fresh().await;
    let files = files();
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "sha256:h1",
            schedr_version: "1.0.0",
            worker_id: "w1",
            parsed_at: ts(NOW),
            files: &files,
        })
        .await
        .unwrap();
    db.apply_dag_changes(
        &[DagChange::Define {
            dag: Box::new(dag()),
            parse_id,
            pause: false,
        }],
        ts(NOW),
    )
    .await
    .unwrap();
    let version = db.active_dags().await.unwrap()[0].version_id.clone();
    (db, version)
}

fn run<'a>(version: &'a str, kind: RunKind, state: RunState, planned_for: &str) -> NewRun<'a> {
    static SYNC: std::sync::OnceLock<DagId> = std::sync::OnceLock::new();
    NewRun {
        params: &schedr_db::runs::NO_PARAMS,
        event: None,
        dag_id: SYNC.get_or_init(sync),
        dag_version_id: version,
        kind,
        state,
        planned_for: ts(planned_for),
        since: ts("2026-10-20T01:00:00Z"),
        triggered_at: ts(planned_for),
        triggered_by: "anna",
        parent_run_id: None,
        backfill_id: None,
    }
}

#[tokio::test]
async fn the_schema_migrates_and_reports_itself() {
    let db = fresh().await;
    assert_eq!(db.schema_status().await.unwrap(), SchemaStatus::UpToDate);
    assert!(db.schema_status().await.unwrap().is_usable());
    assert_eq!(
        db.applied_migrations().await.unwrap(),
        Backend::Postgres.migration_versions()
    );
}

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
            worker_id: "w2",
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

/// A running run of `sync` with its instances: `extract` queued, `load` scheduled.
async fn with_instances() -> (Database, String) {
    let (db, version) = with_dag().await;
    let run_id = db
        .insert_run(&run(
            &version,
            RunKind::Manual,
            RunState::Running,
            "2026-10-21T07:00:00Z",
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(db.newly_running().await.unwrap()[0].run_id, run_id);
    db.create_instances(
        &run_id,
        &[
            (id("extract"), -1, TaskInstanceState::Queued),
            (id("load"), -1, TaskInstanceState::Scheduled),
        ],
        ts(NOW),
    )
    .await
    .unwrap();
    (db, run_id)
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
    assert_eq!(db.run_dag_json(unknown).await.unwrap(), None);
    // Parsed, from the cache (B137); its mapped instances counted (none here).
    assert_eq!(*db.run_dag(&run_id).await.unwrap().unwrap(), dag());
    assert!(db.run_dag(unknown).await.unwrap().is_none());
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
                run_id: run_id.clone(),
            },
            "anna",
            ts("2026-10-21T08:00:01Z"),
        )
        .await
        .unwrap();
    db.insert_command(
        &Command::CancelRun {
            run_id: older.clone(),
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
        .assign_attempt(&ready[0].instance_id, "w1", ts(NOW))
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
        .assign_attempt(&ready[0].instance_id, "w1", ts(NOW))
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
async fn workers_that_may_come_back_are_left_out(db: &Database) {
    let away = ["w1".to_owned()];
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
async fn attempts_and_outputs_move_a_task_forward() {
    let (db, run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    assert_eq!(
        (ready.len(), ready[0].content_hash.as_str()),
        (1, "sha256:h1")
    );
    let (attempt_id, try_number) = db
        .assign_attempt(&ready[0].instance_id, "w1", ts(NOW))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(try_number, 1);
    assert_eq!(db.open_attempts(Some("w1")).await.unwrap().len(), 1);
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
        .assign_attempt(&ready[0].instance_id, "w1", ts(NOW))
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
        .assign_attempt(&ready[0].instance_id, "w1", ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let unknown = "0190d0b4-0000-7000-8000-000000000000";
    // M5.1m: each with its own time, never before its assignment.
    let before = ts(NOW)
        .checked_sub(jiff::SignedDuration::from_hours(1))
        .unwrap();
    assert_eq!(
        db.mark_started_many(&[(attempt_id.as_str(), before), (unknown, ts(NOW))], "fork")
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
        db.run_dag_ids(&[run_id.as_str(), unknown]).await.unwrap(),
        BTreeMap::from([(run_id.clone(), "sync".to_owned())])
    );
    db.strike_wait_step(("sync", "extract"), 3, "sha256:h1", ts(NOW))
        .await
        .unwrap();
    db.strike_wait_step(("sync", "load"), 3, "sha256:h1", ts(NOW))
        .await
        .unwrap();
    db.clear_wait_steps("sync", &["extract", "other"])
        .await
        .unwrap();
    assert_eq!(db.wait_step_strikes("sync", "extract").await.unwrap(), None);
    assert!(
        db.wait_step_strikes("sync", "load")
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
        db.not_final(&[extract.clone(), gone.clone()])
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
        db.not_final(&[extract, gone]).await.unwrap(),
        std::collections::BTreeSet::new()
    );
}

#[tokio::test]
async fn failures_retries_requeues_and_cancels_are_stored() {
    let (db, run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let (attempt_id, _) = db
        .assign_attempt(&ready[0].instance_id, "w1", ts(NOW))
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
        db.requeue_unschedulable_of(&[other], ts(NOW))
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

#[tokio::test]
async fn commands_are_written_decided_and_read_back() {
    let db = fresh().await;
    let id = db
        .insert_command(
            &Command::TriggerRun {
                event: None,
                params: None,
                dag_id: sync(),
                planned_for: Some(ts("2026-10-15T01:00:00Z")),
            },
            "anna",
            ts(NOW),
        )
        .await
        .unwrap();
    let pending = db.pending_commands(100).await.unwrap();
    assert_eq!(pending[0].id, id);
    assert!(pending[0].command.is_ok());
    let result = json!({"run_id": "r1"});
    assert!(
        db.decide_command(&id, CommandStatus::Applied, None, Some(&result), ts(NOW))
            .await
            .unwrap()
    );
    let record = db.command(&id).await.unwrap().unwrap();
    assert_eq!(
        (record.status, record.result),
        (CommandStatus::Applied, Some(result))
    );
    assert_eq!(record.requested_at, ts(NOW));
}

#[tokio::test]
async fn a_new_command_notifies_the_listener() {
    let db = fresh().await;
    let mut notifications = db
        .command_notifications()
        .await
        .unwrap()
        .expect("Postgres has notifications");
    db.insert_command(
        &Command::PauseDag {
            dag_id: sync(),
            cancel_runs: false,
        },
        "anna",
        ts(NOW),
    )
    .await
    .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), notifications.next())
        .await
        .expect("a notification within 10 s")
        .unwrap();
}

#[tokio::test]
async fn a_posted_event_announces_what_it_woke_and_nothing_when_nobody_waits() {
    // Decisions 486 and 487: the events channel says whether triggers or waiting steps wait
    // for the name; an event nobody waits for isn't announced.
    use schedr_db::commands::Notified;
    let (db, _) = with_instances().await;
    let mut notifications = db
        .command_notifications()
        .await
        .unwrap()
        .expect("Postgres has notifications");
    let post = |name: &'static str, key: &'static str| {
        let db = db.clone();
        async move {
            let event = schedr_db::named_events::NewNamedEvent {
                name,
                key,
                data: &json!({}),
                at: ts(NOW),
            };
            db.post_named_event(&event, "anna", None, ts(NOW))
                .await
                .unwrap();
        }
    };
    post("nobody", "k-1").await;
    let extract = db.ready_instances(ts(NOW)).await.unwrap()[0]
        .instance_id
        .clone();
    db.park_wait(&extract, ts("2026-10-21T09:00:00Z"), (None, Some("packed")))
        .await
        .unwrap();
    post("packed", "k-2").await;
    let first = tokio::time::timeout(std::time::Duration::from_secs(10), notifications.next())
        .await
        .expect("a notification within 10 s")
        .unwrap();
    assert_eq!(
        first,
        Notified::Event {
            triggers: false,
            waiters: true
        },
        "the first one announced is the waited-for event: `nobody` sent none"
    );
}

#[tokio::test]
async fn a_post_after_the_trigger_pass_took_its_looks_is_announced_and_its_look_kept() {
    // Grok's second review of M5.1f2: a post while a listener's look was already unknown
    // cleared nothing and announced nothing, and the pass's store hid it. The pass now claims
    // the unknown looks before its scans: a post after that clears one, and is announced.
    use schedr_db::commands::Notified;
    let (db, _) = with_dag().await;
    let mut paid = serde_json::to_value(dag()).unwrap();
    paid["id"] = json!("paid");
    paid["location"]["path"] = json!("paid.py");
    paid["trigger"] = json!({"kind": "event_named", "event": {"name": "paid"}});
    let paid: Dag = serde_json::from_value(paid).unwrap();
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "sha256:h2",
            schedr_version: "1.0.0",
            worker_id: "w1",
            parsed_at: ts(NOW),
            files: &[],
        })
        .await
        .unwrap();
    db.apply_dag_changes(
        &[DagChange::Define {
            dag: Box::new(paid),
            parse_id,
            pause: false,
        }],
        ts(NOW),
    )
    .await
    .unwrap();
    let paid = DagId::new("paid").unwrap();
    db.set_paused_at(&paid, false, ts(NOW)).await.unwrap();
    let looks = db.claim_looks().await.unwrap();
    assert_eq!(looks[&paid], Some(schedr_db::dags::NO_FIRE));
    let mut notifications = db
        .command_notifications()
        .await
        .unwrap()
        .expect("Postgres has notifications");
    let event = schedr_db::named_events::NewNamedEvent {
        name: "paid",
        key: "o-1",
        data: &json!({}),
        at: ts(NOW),
    };
    db.post_named_event(&event, "anna", None, ts(NOW))
        .await
        .unwrap();
    let first = tokio::time::timeout(std::time::Duration::from_secs(10), notifications.next())
        .await
        .expect("a notification within 10 s")
        .unwrap();
    assert_eq!(
        first,
        Notified::Event {
            triggers: true,
            waiters: false
        }
    );
    assert!(
        !db.set_next_fire_if(&paid, schedr_db::dags::NO_FIRE, schedr_db::dags::NO_FIRE)
            .await
            .unwrap()
    );
    assert_eq!(db.next_fires().await.unwrap()[&paid], None);
}

#[tokio::test]
async fn writes_announce_what_changed_once_per_run_dag_and_the_workers() {
    use schedr_db::changes::Change;
    let (db, version) = with_dag().await;
    let mut changes = db
        .changes(schedr_db::changes::POLL_INTERVAL)
        .await
        .unwrap()
        .expect("Postgres listens");
    let run_id = db
        .insert_run(&run(
            &version,
            RunKind::Manual,
            RunState::Running,
            "2026-10-21T07:00:00Z",
        ))
        .await
        .unwrap()
        .unwrap();
    let within = std::time::Duration::from_secs(10);
    let next = async |changes: &mut schedr_db::changes::Changes| {
        tokio::time::timeout(within, changes.next())
            .await
            .expect("changes within 10 s")
            .unwrap()
    };
    let run = Change::Run {
        run_id: run_id.clone(),
        dag_id: sync(),
    };
    assert_eq!(next(&mut changes).await, std::slice::from_ref(&run));
    // Two task instances in one statement: the run once.
    db.create_instances(
        &run_id,
        &[
            (id("extract"), -1, TaskInstanceState::Queued),
            (id("load"), -1, TaskInstanceState::Scheduled),
        ],
        ts(NOW),
    )
    .await
    .unwrap();
    assert_eq!(next(&mut changes).await, std::slice::from_ref(&run));
    db.set_paused(&sync(), true).await.unwrap();
    assert_eq!(next(&mut changes).await, [Change::Dag { dag_id: sync() }]);
    // A heartbeat of a worker not registered changes nothing: no notification.
    db.worker_seen("w1", ts(NOW)).await.unwrap();
    let quiet = tokio::time::timeout(std::time::Duration::from_secs(2), changes.next()).await;
    assert!(quiet.is_err(), "{quiet:?}");
    insert_worker(&db).await;
    assert_eq!(next(&mut changes).await, [Change::Workers]);
}

/// B85: a listening connection lost while a notification waits to be read is reported as
/// missed changes along with it, not swallowed by the read of what already arrived.
#[tokio::test]
async fn a_connection_lost_behind_a_queued_notification_reports_missed_changes() {
    use schedr_db::changes::{CHANGES_CHANNEL, Change};
    let url = fresh_url().await;
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    let mut changes = db
        .changes(schedr_db::changes::POLL_INTERVAL)
        .await
        .unwrap()
        .expect("Postgres listens");
    let other = sqlx::PgPool::connect(&url).await.unwrap();
    sqlx::query("SELECT pg_notify($1, 'workers')")
        .bind(CHANGES_CHANNEL)
        .execute(&other)
        .await
        .unwrap();
    let listening = async || -> Vec<i32> {
        sqlx::query_scalar(
            "SELECT pid FROM pg_stat_activity WHERE datname = current_database() \
             AND pid <> pg_backend_pid() AND query LIKE 'LISTEN %'",
        )
        .fetch_all(&other)
        .await
        .unwrap()
    };
    let pids = listening().await;
    assert_eq!(pids.len(), 1, "one listening connection: {pids:?}");
    // The notification is on the listener's socket before the server ends the connection.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    sqlx::query("SELECT pg_terminate_backend($1)")
        .bind(pids[0])
        .execute(&other)
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let within = std::time::Duration::from_secs(10);
    let mut seen = tokio::time::timeout(within, changes.next())
        .await
        .expect("changes within 10 s")
        .unwrap();
    assert!(seen.contains(&Change::Workers), "{seen:?}");
    if !seen.contains(&Change::Missed) {
        // The loss may be read on its own, right after; it must not be skipped.
        let quiet = tokio::time::timeout(std::time::Duration::from_secs(2), changes.next()).await;
        seen.extend(quiet.ok().map(Result::unwrap).unwrap_or_default());
    }
    assert!(seen.contains(&Change::Missed), "{seen:?}");
    // The feed listens again afterwards.
    sqlx::query("SELECT pg_notify($1, 'workers')")
        .bind(CHANGES_CHANNEL)
        .execute(&other)
        .await
        .unwrap();
    let again = tokio::time::timeout(within, changes.next())
        .await
        .expect("changes within 10 s after the loss")
        .unwrap();
    assert_eq!(again, [Change::Workers]);
}

#[tokio::test]
async fn the_switch_disables_and_enables_the_change_triggers() {
    use schedr_db::changes::Change;
    let (db, version) = with_dag().await;
    assert!(
        db.change_notifications().await.unwrap(),
        "on after the migration"
    );
    assert!(!db.set_change_notifications(true).await.unwrap());
    let mut changes = db
        .changes(schedr_db::changes::POLL_INTERVAL)
        .await
        .unwrap()
        .expect("Postgres listens");
    assert!(db.set_change_notifications(false).await.unwrap());
    assert!(!db.change_notifications().await.unwrap());
    db.insert_run(&run(
        &version,
        RunKind::Manual,
        RunState::Queued,
        "2026-10-21T07:00:00Z",
    ))
    .await
    .unwrap()
    .unwrap();
    let quiet = tokio::time::timeout(std::time::Duration::from_secs(2), changes.next()).await;
    assert!(quiet.is_err(), "off: nothing announced, {quiet:?}");
    assert!(db.set_change_notifications(true).await.unwrap());
    let run_id = db
        .insert_run(&run(
            &version,
            RunKind::Manual,
            RunState::Queued,
            "2026-10-21T08:00:00Z",
        ))
        .await
        .unwrap()
        .unwrap();
    let announced = tokio::time::timeout(std::time::Duration::from_secs(10), changes.next())
        .await
        .expect("on again: announced")
        .unwrap();
    assert_eq!(
        announced,
        [Change::Run {
            run_id,
            dag_id: sync()
        }]
    );
}

#[tokio::test]
async fn a_burst_of_commands_is_taken_with_its_first_notification() {
    let db = fresh().await;
    let mut notifications = db.command_notifications().await.unwrap().unwrap();
    for _ in 0..3 {
        db.insert_command(
            &Command::PauseDag {
                dag_id: sync(),
                cancel_runs: false,
            },
            "anna",
            ts(NOW),
        )
        .await
        .unwrap();
    }
    notifications.next().await.unwrap();
    // Give the other two notifications time to arrive, then take them without waiting.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        notifications.skip_arrived(),
    )
    .await
    .expect("taking arrived notifications doesn't wait");
    let nothing_left =
        tokio::time::timeout(std::time::Duration::from_millis(300), notifications.next()).await;
    assert!(nothing_left.is_err(), "no notification should be left");
}

/// B322: a command's notification waits in Postgres's one lock of notifying commits, behind
/// the master's slow ones; the request that stored it doesn't wait with it, holding a
/// connection, and the notification still goes out once the lock is free.
#[tokio::test]
async fn a_command_is_stored_at_once_while_its_notification_waits() {
    let url = fresh_url().await;
    Database::connect(&url)
        .await
        .unwrap()
        .migrate()
        .await
        .unwrap();
    // A request waiting for its notification takes the whole limit; one that doesn't, well
    // under half, even under a full parallel run's load (B333: 2 s left too little room).
    let limit = std::time::Duration::from_secs(4);
    let db = Database::connect_with_timeout(&url, limit).await.unwrap();
    let mut notifications = db.command_notifications().await.unwrap().unwrap();
    // The pool's connection opened before the clock starts (B333).
    db.command(&uuid::Uuid::now_v7().to_string()).await.unwrap();
    let held = db.hold_notifications().await;
    let began = std::time::Instant::now();
    let id = db
        .insert_command(
            &Command::PauseDag {
                dag_id: sync(),
                cancel_runs: false,
            },
            "anna",
            ts(NOW),
        )
        .await
        .unwrap();
    let took = began.elapsed();
    assert!(
        took < limit / 2,
        "the request waited {took:?} for its notification"
    );
    assert!(db.command(&id).await.unwrap().is_some());
    // Held for less than the query limit: sent once the lock is free.
    tokio::time::sleep(limit / 2).await;
    drop(held);
    tokio::time::timeout(std::time::Duration::from_secs(10), notifications.next())
        .await
        .expect("the notification once it could be sent")
        .unwrap();
}

/// B322 (agy's review): a notification waiting past the query limit is given up, not tried
/// again (more connections behind the same lock), the master's poll taking its command; the
/// next command's still goes out.
#[tokio::test]
async fn a_notification_held_past_the_query_limit_is_left_to_the_poll() {
    let url = fresh_url().await;
    Database::connect(&url)
        .await
        .unwrap()
        .migrate()
        .await
        .unwrap();
    let limit = std::time::Duration::from_secs(2);
    let db = Database::connect_with_timeout(&url, limit).await.unwrap();
    let mut notifications = db.command_notifications().await.unwrap().unwrap();
    let pause = Command::PauseDag {
        dag_id: sync(),
        cancel_runs: false,
    };
    let held = db.hold_notifications().await;
    db.insert_command(&pause, "anna", ts(NOW)).await.unwrap();
    tokio::time::sleep(limit * 2).await;
    drop(held);
    let none = tokio::time::timeout(limit * 2, notifications.next()).await;
    assert!(none.is_err(), "a notification given up was sent: {none:?}");
    db.insert_command(&pause, "anna", ts(NOW)).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), notifications.next())
        .await
        .expect("the next command's notification")
        .unwrap();
}

/// B322 (agy's review): the notifications' connection, kept between sends, closed while idle
/// (a pooler's idle limit, a restart) is replaced at once: the next notification goes out.
#[tokio::test]
async fn a_notification_goes_out_after_its_idle_connection_was_closed() {
    let url = fresh_url().await;
    Database::connect(&url)
        .await
        .unwrap()
        .migrate()
        .await
        .unwrap();
    let db = Database::connect_with_timeout(&url, std::time::Duration::from_secs(2))
        .await
        .unwrap();
    let mut notifications = db.command_notifications().await.unwrap().unwrap();
    let pause = Command::PauseDag {
        dag_id: sync(),
        cancel_runs: false,
    };
    let wait = std::time::Duration::from_secs(10);
    db.insert_command(&pause, "anna", ts(NOW)).await.unwrap();
    tokio::time::timeout(wait, notifications.next())
        .await
        .unwrap()
        .unwrap();
    let admin = Database::connect(&url).await.unwrap();
    let schedr_db::database::Pool::Postgres(pool) = admin.pool() else {
        unreachable!()
    };
    let ended: Vec<bool> = sqlx::query_scalar(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
         WHERE datname = current_database() AND application_name = 'schedr notifications'",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(ended, [true], "the notifications' one connection");
    db.insert_command(&pause, "anna", ts(NOW)).await.unwrap();
    tokio::time::timeout(wait, notifications.next())
        .await
        .expect("the next notification, on a new connection")
        .unwrap();
}

/// B322: a read waits for a connection as long as the pool does (two limits), on Postgres too,
/// prepared or not.
#[tokio::test]
async fn a_read_waits_for_a_postgres_connection_longer_than_one_query_limit() {
    let url = fresh_url().await;
    Database::connect(&url)
        .await
        .unwrap()
        .migrate()
        .await
        .unwrap();
    for prepared in [false, true] {
        let limit = std::time::Duration::from_secs(1);
        let db = Database::connect_prepared(&url, limit, prepared)
            .await
            .unwrap();
        let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
            unreachable!()
        };
        let mut held = Vec::new();
        for _ in 0..pool.options().get_max_connections() {
            held.push(pool.acquire().await.unwrap());
        }
        let release = tokio::spawn(async move {
            tokio::time::sleep(limit * 3 / 2).await;
            drop(held);
        });
        let began = std::time::Instant::now();
        let read = db.command("01a24be0-29f0-758d-b302-55b852809664").await;
        assert!(
            matches!(read, Ok(None)),
            "prepared {prepared}, after {:?}: {read:?}",
            began.elapsed()
        );
        release.await.unwrap();
    }
}

/// B322 (agy's review): the notifications go out on a connection of their own, so one
/// waiting, or tried again, never takes the requests' connections, and requests holding every
/// one of them don't hold the notification back.
#[tokio::test]
async fn a_notification_goes_out_while_requests_hold_every_connection() {
    let url = fresh_url().await;
    Database::connect(&url)
        .await
        .unwrap()
        .migrate()
        .await
        .unwrap();
    let db = Database::connect_with_timeout(&url, std::time::Duration::from_secs(10))
        .await
        .unwrap();
    let mut notifications = db.command_notifications().await.unwrap().unwrap();
    let held = db.hold_notifications().await;
    db.insert_command(
        &Command::PauseDag {
            dag_id: sync(),
            cancel_runs: false,
        },
        "anna",
        ts(NOW),
    )
    .await
    .unwrap();
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        unreachable!()
    };
    // Every connection of the pool (the insert's back in it first).
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let mut taken = Vec::new();
    while pool.size() < pool.options().get_max_connections() || pool.num_idle() > 0 {
        taken.push(pool.acquire().await.unwrap());
    }
    drop(held);
    tokio::time::timeout(std::time::Duration::from_secs(5), notifications.next())
        .await
        .expect("the notification while the pool's connections are taken")
        .unwrap();
    drop(taken);
}

/// B324: reads cut off by the query limit behind a lock close their connections rather than
/// give them back to the pool, which would keep them out of it until Postgres ended the
/// statements: an unrelated read still gets one. Prepared or not.
#[tokio::test]
async fn reads_cut_off_behind_a_lock_leave_the_pool_its_connections() {
    let url = fresh_url().await;
    let admin = Database::connect(&url).await.unwrap();
    admin.migrate().await.unwrap();
    let schedr_db::database::Pool::Postgres(admin_pool) = admin.pool() else {
        unreachable!()
    };
    for prepared in [false, true] {
        let limit = std::time::Duration::from_secs(1);
        let db = Database::connect_prepared(&url, limit, prepared)
            .await
            .unwrap();
        let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
            unreachable!()
        };
        // The pool's connections opened first: the reads then wait on the lock alone.
        let opened: Vec<_> = {
            let mut opened = Vec::new();
            for _ in 0..pool.options().get_max_connections() {
                opened.push(pool.acquire().await.unwrap());
            }
            opened
        };
        drop(opened);
        // Another session holds the commands' table for the whole test.
        let mut locker = admin_pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE commands IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *locker)
            .await
            .unwrap();
        let reads: Vec<_> = (0..pool.options().get_max_connections())
            .map(|_| {
                let db = db.clone();
                tokio::spawn(
                    async move { db.command("01a24be0-29f0-758d-b302-55b852809664").await },
                )
            })
            .collect();
        for read in reads {
            let read = read.await.unwrap();
            assert!(
                matches!(read, Err(schedr_db::database::DbError::QueryTimeout(_))),
                "prepared {prepared}: {read:?}"
            );
        }
        let unrelated = db.workers().await;
        assert!(
            unrelated.is_ok(),
            "prepared {prepared}: idle {} of {}: {unrelated:?}",
            pool.num_idle(),
            pool.size()
        );
        locker.rollback().await.unwrap();
    }
}

/// B331: a delivery's wake runs inside its transaction; a step parked after that wake but
/// before the delivery commits (its look missing the delivery) is still woken. A trigger
/// pauses the post right after its wake, on an advisory lock this test holds, while the step
/// parks and commits.
#[tokio::test]
async fn a_step_parked_between_a_posts_wake_and_its_commit_is_still_woken() {
    let (db, _) = with_instances().await;
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        panic!("expected Postgres")
    };
    let pool = pool.clone();
    let extract = db.ready_instances(ts(NOW)).await.unwrap()[0]
        .instance_id
        .clone();
    let mut holder = pool.acquire().await.unwrap();
    sqlx::query("SELECT pg_advisory_lock(331002)")
        .execute(&mut *holder)
        .await
        .unwrap();
    // The first statement on `task_instances` to take lock 1 (the post's wake: the park's
    // finds it taken) waits for lock 2 until it is let go.
    for statement in [
        "CREATE FUNCTION b331_pause() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         IF pg_try_advisory_xact_lock(331001) THEN PERFORM pg_advisory_xact_lock(331002); \
         END IF; RETURN NULL; END $$",
        "CREATE TRIGGER b331_pause AFTER UPDATE ON task_instances \
         FOR EACH STATEMENT EXECUTE FUNCTION b331_pause()",
    ] {
        sqlx::query(statement).execute(&pool).await.unwrap();
    }
    let post = tokio::spawn({
        let db = db.clone();
        async move {
            let event = schedr_db::named_events::NewNamedEvent {
                name: "packed",
                key: "k-1",
                data: &json!({}),
                at: ts(NOW),
            };
            db.post_named_event(&event, "anna", None, ts(NOW))
                .await
                .unwrap();
        }
    });
    let paused = async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            if waiting > 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), paused)
        .await
        .expect("the post paused after its wake");
    db.park_wait(&extract, ts("2026-10-21T09:00:00Z"), (None, Some("packed")))
        .await
        .unwrap();
    sqlx::query("SELECT pg_advisory_unlock(331002)")
        .execute(&mut *holder)
        .await
        .unwrap();
    post.await.unwrap();
    sqlx::query("DROP TRIGGER b331_pause ON task_instances")
        .execute(&pool)
        .await
        .unwrap();
    let parked: bool =
        sqlx::query_scalar("SELECT look_at IS NOT NULL FROM task_instances WHERE id = $1::uuid")
            .bind(&extract)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!parked, "the step stays asleep though its event is posted");
}

/// agy's third review of M5.5d2: a post repeated with its key (its first answer lost) wakes
/// again what waits for it: a step parked since the first post looks.
#[tokio::test]
async fn a_repeated_post_wakes_a_step_parked_since_the_first() {
    let (db, _) = with_instances().await;
    let extract = db.ready_instances(ts(NOW)).await.unwrap()[0]
        .instance_id
        .clone();
    let event = schedr_db::named_events::NewNamedEvent {
        name: "packed",
        key: "k-1",
        data: &json!({}),
        at: ts(NOW),
    };
    db.post_named_event(&event, "anna", Some("r-1"), ts(NOW))
        .await
        .unwrap();
    db.park_wait(&extract, ts("2026-10-21T09:00:00Z"), (None, Some("packed")))
        .await
        .unwrap();
    db.post_named_event(&event, "anna", Some("r-1"), ts(NOW))
        .await
        .unwrap();
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        panic!("expected Postgres")
    };
    let parked: bool =
        sqlx::query_scalar("SELECT look_at IS NOT NULL FROM task_instances WHERE id = $1::uuid")
            .bind(&extract)
            .fetch_one(pool)
            .await
            .unwrap();
    assert!(!parked, "the repeat woke nothing");
}

/// agy's fourth review of M5.5d2: the wake again of a repeated post reaches a step waiting for
/// a prefix of its name.
#[tokio::test]
async fn a_repeated_post_wakes_a_step_waiting_for_its_prefix() {
    let (db, _) = with_instances().await;
    let extract = db.ready_instances(ts(NOW)).await.unwrap()[0]
        .instance_id
        .clone();
    let event = schedr_db::named_events::NewNamedEvent {
        name: "orders.paid",
        key: "k-1",
        data: &json!({}),
        at: ts(NOW),
    };
    db.post_named_event(&event, "anna", Some("r-1"), ts(NOW))
        .await
        .unwrap();
    db.park_wait(
        &extract,
        ts("2026-10-21T09:00:00Z"),
        (None, Some("orders.")),
    )
    .await
    .unwrap();
    db.post_named_event(&event, "anna", Some("r-1"), ts(NOW))
        .await
        .unwrap();
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        panic!("expected Postgres")
    };
    let parked: bool =
        sqlx::query_scalar("SELECT look_at IS NOT NULL FROM task_instances WHERE id = $1::uuid")
            .bind(&extract)
            .fetch_one(pool)
            .await
            .unwrap();
    assert!(!parked, "the prefix waiter wasn't woken");
}

/// agy's fifth review of M5.5d2: a scope gives its connection back before waking again (which
/// takes one): more posts at once than the pool has connections all finish, none waiting out the
/// acquire limit (twice the query limit) for a connection another post holds.
#[tokio::test]
async fn more_posts_at_once_than_connections_dont_wait_for_each_other() {
    let url = fresh_url().await;
    Database::connect(&url)
        .await
        .unwrap()
        .migrate()
        .await
        .unwrap();
    // Waiting for each other's connections takes the acquire limit, twice this: at least 20 s;
    // not waiting, a few seconds even under a full parallel run (agy's sixth review: 5 s left
    // too little room).
    let limit = std::time::Duration::from_secs(10);
    let db = Database::connect_with_timeout(&url, limit).await.unwrap();
    let began = std::time::Instant::now();
    let posts = (0..14).map(|n| {
        let db = db.clone();
        tokio::spawn(async move {
            let key = format!("k-{n}");
            let event = schedr_db::named_events::NewNamedEvent {
                name: "packed",
                key: &key,
                data: &json!({}),
                at: ts(NOW),
            };
            db.post_named_event(&event, "anna", None, ts(NOW)).await
        })
    });
    for post in posts.collect::<Vec<_>>() {
        post.await.unwrap().unwrap();
    }
    let took = began.elapsed();
    assert!(
        took < limit,
        "14 posts took {took:?}: they waited for each other's connections"
    );
}

/// B322 (agy's review): what was stored while a notification waited goes out together, one
/// notification per channel in one transaction: the first command's send waits (it took its
/// mark), then two more commands and two events a waiting step waits for go in the next, one
/// command's and one event's; nothing more.
#[tokio::test]
async fn what_was_stored_while_notifications_waited_goes_out_together() {
    use schedr_db::commands::Notified;
    let (db, _) = with_instances().await;
    let mut notifications = db.command_notifications().await.unwrap().unwrap();
    let extract = db.ready_instances(ts(NOW)).await.unwrap()[0]
        .instance_id
        .clone();
    db.park_wait(&extract, ts("2026-10-21T09:00:00Z"), (None, Some("packed")))
        .await
        .unwrap();
    let held = db.hold_notifications().await;
    for _ in 0..3 {
        db.insert_command(
            &Command::PauseDag {
                dag_id: sync(),
                cancel_runs: false,
            },
            "anna",
            ts(NOW),
        )
        .await
        .unwrap();
    }
    for key in ["k-1", "k-2"] {
        let event = schedr_db::named_events::NewNamedEvent {
            name: "packed",
            key,
            data: &json!({}),
            at: ts(NOW),
        };
        db.post_named_event(&event, "anna", None, ts(NOW))
            .await
            .unwrap();
    }
    drop(held);
    let wait = std::time::Duration::from_secs(10);
    let mut got = Vec::new();
    for _ in 0..3 {
        got.push(
            tokio::time::timeout(wait, notifications.next())
                .await
                .expect("a notification")
                .unwrap(),
        );
    }
    got.sort_by_key(|notified| matches!(notified, Notified::Event { .. }));
    assert_eq!(
        got,
        [
            Notified::Command,
            Notified::Command,
            Notified::Event {
                triggers: false,
                waiters: true
            }
        ]
    );
    let more =
        tokio::time::timeout(std::time::Duration::from_millis(500), notifications.next()).await;
    assert!(more.is_err(), "one more: {more:?}");
}

/// B324 (agy's review): reads cancelled from outside before their own limit (a shorter timeout
/// around them, a request whose client left) close their connections too.
#[tokio::test]
async fn reads_cancelled_from_outside_behind_a_lock_leave_the_pool_its_connections() {
    let url = fresh_url().await;
    let admin = Database::connect(&url).await.unwrap();
    admin.migrate().await.unwrap();
    let schedr_db::database::Pool::Postgres(admin_pool) = admin.pool() else {
        unreachable!()
    };
    for prepared in [false, true] {
        let db = Database::connect_prepared(&url, std::time::Duration::from_secs(30), prepared)
            .await
            .unwrap();
        let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
            unreachable!()
        };
        // The pool's connections opened first: the reads then wait on the lock alone.
        let opened: Vec<_> = {
            let mut opened = Vec::new();
            for _ in 0..pool.options().get_max_connections() {
                opened.push(pool.acquire().await.unwrap());
            }
            opened
        };
        drop(opened);
        let mut locker = admin_pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE commands IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *locker)
            .await
            .unwrap();
        let reads: Vec<_> = (0..pool.options().get_max_connections())
            .map(|_| {
                let db = db.clone();
                tokio::spawn(async move {
                    tokio::time::timeout(
                        std::time::Duration::from_secs(2),
                        db.command("01a24be0-29f0-758d-b302-55b852809664"),
                    )
                    .await
                })
            })
            .collect();
        for read in reads {
            assert!(
                read.await.unwrap().is_err(),
                "prepared {prepared}: not cut off"
            );
        }
        let unrelated =
            tokio::time::timeout(std::time::Duration::from_secs(10), db.workers()).await;
        assert!(
            matches!(unrelated, Ok(Ok(_))),
            "prepared {prepared}: idle {} of {}: {unrelated:?}",
            pool.num_idle(),
            pool.size()
        );
        locker.rollback().await.unwrap();
    }
}

/// B322 (agy's review): what a database marked just before it was dropped is still sent, and
/// the notifications' connection closes with it.
#[tokio::test]
async fn a_notification_marked_just_before_its_database_was_dropped_goes_out() {
    let url = fresh_url().await;
    let listening = Database::connect(&url).await.unwrap();
    listening.migrate().await.unwrap();
    let mut notifications = listening.command_notifications().await.unwrap().unwrap();
    let writer = Database::connect(&url).await.unwrap();
    writer
        .insert_command(
            &Command::PauseDag {
                dag_id: sync(),
                cancel_runs: false,
            },
            "anna",
            ts(NOW),
        )
        .await
        .unwrap();
    drop(writer);
    tokio::time::timeout(std::time::Duration::from_secs(10), notifications.next())
        .await
        .expect("the dropped database's notification")
        .unwrap();
}

/// B322 (agy's review): the notifications' connection closes once idle as long as the pool
/// keeps none, and the next notification opens another.
#[tokio::test]
async fn the_notifications_idle_connection_closes_with_the_pools_idle_timeout() {
    let url = fresh_url().await;
    let listening = Database::connect(&url).await.unwrap();
    listening.migrate().await.unwrap();
    let mut notifications = listening.command_notifications().await.unwrap().unwrap();
    let schedr_db::database::Pool::Postgres(admin) = listening.pool() else {
        unreachable!()
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .idle_timeout(Some(std::time::Duration::from_millis(500)))
        .connect(&url)
        .await
        .unwrap();
    let db = Database::from(schedr_db::database::Pool::Postgres(pool));
    let sessions = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND application_name = 'schedr notifications'",
        )
        .fetch_one(admin)
        .await
        .unwrap()
    };
    let pause = Command::PauseDag {
        dag_id: sync(),
        cancel_runs: false,
    };
    let wait = std::time::Duration::from_secs(10);
    db.insert_command(&pause, "anna", ts(NOW)).await.unwrap();
    tokio::time::timeout(wait, notifications.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sessions().await, 1);
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    assert_eq!(sessions().await, 0, "closed once idle");
    db.insert_command(&pause, "anna", ts(NOW)).await.unwrap();
    tokio::time::timeout(wait, notifications.next())
        .await
        .expect("the next notification, on a new connection")
        .unwrap();
}

/// B322 (agy's review): a write started in `atomically` waits for a connection as long as the
/// pool does (two query limits), as any write.
#[tokio::test]
async fn an_atomic_write_waits_for_a_connection_longer_than_one_query_limit() {
    let url = fresh_url().await;
    Database::connect(&url)
        .await
        .unwrap()
        .migrate()
        .await
        .unwrap();
    // The connections back past one limit, well within the pool's two: with a 1 s limit and
    // the release at 1.5 s, the 0.5 s left to wake, return them and take one ran out under a
    // loaded suite (B342).
    let limit = std::time::Duration::from_secs(2);
    let db = Database::connect_with_timeout(&url, limit).await.unwrap();
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        unreachable!()
    };
    let mut held = Vec::new();
    for _ in 0..pool.options().get_max_connections() {
        held.push(pool.acquire().await.unwrap());
    }
    let release = tokio::spawn(async move {
        tokio::time::sleep(limit * 6 / 5).await;
        drop(held);
    });
    let began = std::time::Instant::now();
    let done = db
        .atomically(async { Ok::<_, schedr_db::database::DbError>(()) })
        .await;
    assert!(done.is_ok(), "after {:?}: {done:?}", began.elapsed());
    assert!(
        began.elapsed() > limit,
        "it waited past one query limit: {:?}",
        began.elapsed()
    );
    release.await.unwrap();
}

#[tokio::test]
async fn a_query_past_the_query_timeout_is_cut_off_by_schedr() {
    // No `SET statement_timeout` on the connection (it doesn't hold behind a pooler in
    // transaction mode): schedr itself cuts a query off at the limit.
    let url = fresh_url().await;
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    let limited = Database::connect_with_timeout(&url, std::time::Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(limited.query_timeout(), std::time::Duration::from_secs(1));
    // Another session holds the table: the query waits, and is cut off.
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        unreachable!()
    };
    let mut holder = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE commands IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *holder)
        .await
        .unwrap();
    let started = std::time::Instant::now();
    let error = limited.pending_commands(100).await.unwrap_err();
    assert!(
        matches!(error, schedr_db::DbError::QueryTimeout(_)),
        "{error}"
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
    holder.rollback().await.unwrap();
}

#[tokio::test]
async fn states_are_counted_on_postgres() {
    let db = fresh().await;
    assert_eq!(
        db.state_counts().await.unwrap(),
        schedr_db::reads::StateCounts::default()
    );
}

#[tokio::test]
async fn the_lease_has_one_holder_by_the_databases_clock_on_postgres() {
    let db = fresh().await;
    db.create_lease_table().await.unwrap();
    let period = std::time::Duration::from_millis(500);
    assert_eq!(db.take_lease("a", period).await.unwrap(), Some(1));
    assert_eq!(db.take_lease("a", period).await.unwrap(), Some(1));
    assert_eq!(db.take_lease("b", period).await.unwrap(), None);
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
    assert_eq!(db.take_lease("b", period).await.unwrap(), Some(2));
    db.release_lease("b").await.unwrap();
    assert_eq!(db.take_lease("a", period).await.unwrap(), Some(3));
    // The lease holder migrates without the migrator's session lock.
    db.migrate_as_lease_holder().await.unwrap();
    assert_eq!(db.take_lease("a", period).await.unwrap(), Some(3));
}

#[tokio::test]
async fn a_lease_statement_past_the_query_timeout_is_cut_off_too() {
    // A renewal stuck on the database must not keep the master believing it leads.
    let url = fresh_url().await;
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    let limited = Database::connect_with_timeout(&url, std::time::Duration::from_secs(1))
        .await
        .unwrap();
    let mut holder = admin_pool(&db).begin().await.unwrap();
    sqlx::query("LOCK TABLE master_lease IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *holder)
        .await
        .unwrap();
    let period = std::time::Duration::from_secs(30);
    let taken = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        limited.take_lease("a", period),
    )
    .await
    .expect("the lease statement is cut off at the query limit");
    assert!(
        matches!(taken, Err(schedr_db::DbError::QueryTimeout(_))),
        "{taken:?}"
    );
    holder.rollback().await.unwrap();
}

#[tokio::test]
async fn a_write_past_the_query_timeout_is_stopped_by_postgres_too() {
    // Cut off by schedr only, the statement would go on waiting in Postgres, holding its
    // connection (and, once it runs, its locks).
    let url = fresh_url().await;
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    let limited = Database::connect_with_timeout(&url, std::time::Duration::from_secs(1))
        .await
        .unwrap();
    let mut holder = admin_pool(&db).begin().await.unwrap();
    sqlx::query("LOCK TABLE workers IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *holder)
        .await
        .unwrap();
    let error = limited.worker_seen("w1", ts(NOW)).await.unwrap_err();
    assert!(
        matches!(
            error,
            schedr_db::DbError::QueryTimeout(_) | schedr_db::DbError::Sqlx(_)
        ),
        "{error}"
    );
    // The database's trouble (its statement limit, 57014), not the data's: no task is set
    // aside for it.
    assert!(!error.is_data_fault(), "{error}");
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    // Nothing of the cut-off write waits on the lock any more.
    let waiting: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_locks WHERE NOT granted AND relation = 'workers'::regclass",
    )
    .fetch_one(&mut *holder)
    .await
    .unwrap();
    assert_eq!(waiting, 0);
    holder.rollback().await.unwrap();
}

/// The pool of a Postgres database (for statements of the tests' own).
#[tokio::test]
async fn a_transaction_ended_by_its_idle_limit_is_the_databases_trouble() {
    // B289: Postgres ends a write's transaction left idle past `query_timeout` (B10), as when the
    // master stalls between two statements: the data isn't at fault, so the worker's message
    // must be handled again after a reconnect, not dropped.
    let url = fresh_url().await;
    let db = Database::connect(&url).await.unwrap();
    let mut idle = admin_pool(&db).begin().await.unwrap();
    sqlx::query("SET LOCAL idle_in_transaction_session_timeout = '100ms'")
        .execute(&mut *idle)
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let ended = sqlx::query("SELECT 1")
        .execute(&mut *idle)
        .await
        .unwrap_err();
    let code = ended
        .as_database_error()
        .and_then(sqlx::error::DatabaseError::code)
        .map(std::borrow::Cow::into_owned);
    assert_eq!(code.as_deref(), Some("25P03"), "{ended}");
    let error = schedr_db::DbError::Sqlx(ended);
    assert!(!error.is_data_fault(), "{error}");
}

fn admin_pool(db: &Database) -> &sqlx::PgPool {
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        unreachable!()
    };
    pool
}

#[tokio::test]
async fn a_fenced_write_is_refused_once_taken_over_and_its_connection_stays_usable() {
    let db = fresh().await;
    let period = std::time::Duration::from_millis(300);
    assert_eq!(db.take_lease("a", period).await.unwrap(), Some(1));
    let fenced = db.fenced("a", 1);
    fenced.worker_seen("w1", ts(NOW)).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    assert_eq!(db.take_lease("b", period).await.unwrap(), Some(2));
    // More refusals than the pool has connections: each one's connection goes back to it.
    for _ in 0..20 {
        let refused = fenced.worker_seen("w1", ts(NOW)).await;
        assert!(
            matches!(refused, Err(schedr_db::DbError::NotLeading)),
            "{refused:?}"
        );
    }
    let leading = db.fenced("b", 2);
    for _ in 0..20 {
        leading.worker_seen("w1", ts(NOW)).await.unwrap();
    }
}

#[tokio::test]
async fn a_holder_named_with_quotes_and_dollars_is_fenced_as_written() {
    // The fence's values are written into the transaction's start as literals.
    let db = fresh().await;
    let holder = r"it's \ $fence$ '; DROP TABLE workers; --";
    let period = std::time::Duration::from_secs(30);
    assert_eq!(db.take_lease(holder, period).await.unwrap(), Some(1));
    db.fenced(holder, 1)
        .worker_seen("w1", ts(NOW))
        .await
        .unwrap();
    let other = db.fenced("it's", 1).worker_seen("w1", ts(NOW)).await;
    assert!(
        matches!(other, Err(schedr_db::DbError::NotLeading)),
        "{other:?}"
    );
}

#[tokio::test]
async fn several_writes_in_one_transaction_commit_together_or_roll_back_on_postgres() {
    let db = fresh().await;
    let trigger = Command::TriggerRun {
        event: None,
        params: None,
        dag_id: sync(),
        planned_for: None,
    };
    Box::pin(db.atomically(async {
        db.insert_command(&trigger, "anna", ts(NOW)).await?;
        db.insert_command(&trigger, "anna", ts(NOW)).await?;
        // The work reads its own writes.
        assert_eq!(db.pending_commands(100).await?.len(), 2);
        Ok::<_, schedr_db::DbError>(())
    }))
    .await
    .unwrap();
    let failed = Box::pin(db.atomically(async {
        db.insert_command(&trigger, "anna", ts(NOW)).await?;
        Err::<(), _>(schedr_db::DbError::NotLeading)
    }))
    .await;
    assert!(failed.is_err());
    assert_eq!(db.pending_commands(100).await.unwrap().len(), 2);
    // A master whose lease was taken over: refused at the start, nothing stored.
    let period = std::time::Duration::from_millis(300);
    assert_eq!(db.take_lease("a", period).await.unwrap(), Some(1));
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    assert_eq!(db.take_lease("b", period).await.unwrap(), Some(2));
    let master = db.fenced("a", 1);
    let refused = Box::pin(master.atomically(async {
        master.insert_command(&trigger, "anna", ts(NOW)).await?;
        Ok::<_, schedr_db::DbError>(())
    }))
    .await;
    assert!(
        matches!(refused, Err(schedr_db::DbError::NotLeading)),
        "{refused:?}"
    );
    // Its connections are all still usable.
    for _ in 0..20 {
        db.insert_command(&trigger, "anna", ts(NOW)).await.unwrap();
    }
}

#[tokio::test]
async fn a_master_stalled_in_a_write_doesnt_block_the_takeover() {
    // B10: a master whose connection stalls between a write's start (the fence, holding the
    // lease's row) and its commit left that transaction open: the standby's takeover waited on
    // the row for as long as the stall lasted (no master at all meanwhile).
    let url = fresh_url().await;
    let limit = std::time::Duration::from_secs(1);
    let master = Database::connect_with_timeout(&url, limit).await.unwrap();
    master.migrate().await.unwrap();
    let standby = Database::connect_with_timeout(&url, limit).await.unwrap();
    let period = std::time::Duration::from_secs(3);
    assert_eq!(master.take_lease("a", period).await.unwrap(), Some(1));
    let fenced = master.fenced("a", 1);
    // A write begun, then the master stalls with its transaction open.
    let stalled = tokio::spawn(async move {
        Box::pin(fenced.atomically(async {
            fenced.worker_seen("w1", ts(NOW)).await?;
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            Ok::<_, schedr_db::DbError>(())
        }))
        .await
    });
    tokio::time::sleep(period + std::time::Duration::from_millis(500)).await;
    // The lease expired: the standby takes it within a few tries.
    let started = std::time::Instant::now();
    let taken = loop {
        match standby.take_lease("b", period).await {
            Ok(Some(epoch)) => break Some(epoch),
            Ok(None) | Err(schedr_db::DbError::QueryTimeout(_)) => {}
            Err(error) => panic!("{error}"),
        }
        if started.elapsed() > std::time::Duration::from_secs(8) {
            break None;
        }
    };
    assert_eq!(
        taken,
        Some(2),
        "the stalled master's transaction blocked the takeover"
    );
    stalled.abort();
}

#[tokio::test]
async fn straight_to_postgres_the_master_listens_unless_told_not_to() {
    let url = fresh_url().await;
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    // A direct connection keeps its server process: listening is safe.
    let mut y = sqlx::PgConnection::connect(&url).await.unwrap();
    let mut x = sqlx::PgConnection::connect(&url).await.unwrap();
    assert!(
        schedr_db::commands::listening_is_safe(&mut y, &mut x)
            .await
            .unwrap()
    );
    assert!(db.command_notifications().await.unwrap().is_some());
    // Through a separate URL (here the same server).
    let through = db.clone().with_notifications(true, Some(url.clone()));
    assert!(through.command_notifications().await.unwrap().is_some());
    let off = db.with_notifications(false, None);
    assert!(off.command_notifications().await.unwrap().is_none());
}

/// B299: an address for listening that goes silent after the check's two connections ends at the
/// query limit; it held the master's loop for as long as the network did.
#[tokio::test]
async fn a_listening_connection_nobody_answers_ends_at_the_query_limit() {
    let url = fresh_url().await;
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    drop(db);
    let (front, rest) = url.rsplit_once('@').unwrap();
    let (server, name) = rest.split_once('/').unwrap();
    let server = server.to_owned();
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let through = format!("{front}@{}/{name}", proxy.local_addr().unwrap());
    tokio::spawn(async move {
        let mut silent = Vec::new();
        for n in 1..=100 {
            let (mut client, _) = proxy.accept().await.unwrap();
            if n > 2 {
                silent.push(client);
                continue;
            }
            let server = server.clone();
            tokio::spawn(async move {
                let mut upstream = tokio::net::TcpStream::connect(server).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
            });
        }
    });
    let limit = std::time::Duration::from_secs(2);
    let db = Database::connect_with_timeout(&url, limit)
        .await
        .unwrap()
        .with_notifications(true, Some(through));
    let listened = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        db.command_notifications(),
    )
    .await
    .expect("given up at the query limit");
    let Err(error) = listened else {
        panic!("listened through a silent address");
    };
    assert!(
        matches!(error, schedr_db::DbError::QueryTimeout(of) if of == limit),
        "{error}"
    );
}

#[tokio::test]
async fn a_wide_runs_instances_are_all_created_on_postgres() {
    let (db, version) = with_dag().await;
    let run_id = db
        .insert_run(&run(
            &version,
            RunKind::Manual,
            RunState::Running,
            "2026-10-21T02:00:00Z",
        ))
        .await
        .unwrap()
        .unwrap();
    let states: Vec<(TaskId, i32, TaskInstanceState)> = (0..1201)
        .map(|i| (id(&format!("t{i:04}")), -1, TaskInstanceState::Queued))
        .collect();
    db.create_instances(&run_id, &states, ts(NOW))
        .await
        .unwrap();
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    // Several runs read at once read as one does (M5.2cB4); an unknown one is left out.
    let unknown = "00000000-0000-4000-8000-000000000001".to_owned();
    assert_eq!(
        db.runs_tasks(&[run_id.as_str(), unknown.as_str()])
            .await
            .unwrap(),
        BTreeMap::from([(run_id.clone(), run.clone())])
    );
    assert_eq!(run.instances.len(), 1201);
    assert!(run.instances.iter().all(|i| i.ready_at == Some(ts(NOW))));
}

#[tokio::test]
async fn many_updates_change_each_task_on_postgres() {
    let (db, version) = with_dag().await;
    let run_id = db
        .insert_run(&run(
            &version,
            RunKind::Manual,
            RunState::Running,
            "2026-10-21T02:00:00Z",
        ))
        .await
        .unwrap()
        .unwrap();
    let tasks: Vec<(TaskId, i32, TaskInstanceState)> = (0..1201)
        .map(|i| (id(&format!("t{i:04}")), -1, TaskInstanceState::Scheduled))
        .collect();
    db.create_instances(&run_id, &tasks, ts(NOW)).await.unwrap();
    let updates: Vec<InstanceUpdate> = (0..1201)
        .map(|i| InstanceUpdate {
            task_id: id(&format!("t{i:04}")),
            map_index: -1,
            state: if i % 3 == 0 {
                TaskInstanceState::Queued
            } else {
                TaskInstanceState::Success
            },
            ready_at: (i % 3 == 0).then(|| ts(NOW)),
            outcome: (i % 3 != 0).then(|| "SUCCESS".to_owned()),
            used_retry: i % 2 == 0,
            reason: None,
            map_sizes: None,
        })
        .collect();
    db.update_instances(&run_id, &updates, ts(NOW))
        .await
        .unwrap();
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    for (instance, update) in run.instances.iter().zip(&updates) {
        assert_eq!(
            (&instance.task_id, instance.state, instance.ready_at),
            (&update.task_id, update.state, update.ready_at)
        );
        assert_eq!(instance.retries_used, u32::from(update.used_retry));
    }
}

#[tokio::test]
async fn waiting_reasons_are_set_together_on_postgres() {
    let (db, version) = with_dag().await;
    let run_id = db
        .insert_run(&run(
            &version,
            RunKind::Manual,
            RunState::Running,
            "2026-10-21T02:00:00Z",
        ))
        .await
        .unwrap()
        .unwrap();
    let tasks: Vec<(TaskId, i32, TaskInstanceState)> = (0..3)
        .map(|i| (id(&format!("t{i}")), -1, TaskInstanceState::Queued))
        .collect();
    db.create_instances(&run_id, &tasks, ts(NOW)).await.unwrap();
    let instances = db.run_tasks(&run_id).await.unwrap().unwrap().instances;
    let reasons: Vec<(String, String)> = instances
        .iter()
        .map(|i| {
            (
                i.id.clone(),
                format!("reason {}", i.task_id.as_str().len() % 2),
            )
        })
        .collect();
    db.set_queued_reasons(&reasons, ts(NOW)).await.unwrap();
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    assert_eq!(ready.len(), 3);
    assert!(ready.iter().all(|r| r.queued_reason.is_some()));
}

/// A worker row, written straight to the table.
async fn insert_worker(db: &Database) {
    sqlx::query(AssertSqlSafe(
        "INSERT INTO workers (worker_id, incarnation_id, state, protocol_version, \
         schedr_version, queues, slots, log_endpoint, registered_at, last_heartbeat_at) \
         VALUES ('w1', gen_random_uuid(), 'active', '1.0', '0.1.0', '[]', 1, 'x', now(), now())"
            .to_owned(),
    ))
    .execute(admin_pool(db))
    .await
    .unwrap();
}

/// An update of an unmapped task's state alone.
fn plain_update(task: &str, state: TaskInstanceState) -> InstanceUpdate {
    InstanceUpdate {
        task_id: id(task),
        map_index: -1,
        state,
        ready_at: None,
        outcome: None,
        used_retry: false,
        reason: None,
        map_sizes: None,
    }
}

#[tokio::test]
async fn a_write_cancelled_while_its_transaction_starts_leaves_no_open_transaction_behind() {
    // B84: a write waiting in its start (the fence, behind a lock on the lease's row) is
    // cancelled; Postgres then finishes the start. Its connection must not go back to the pool
    // inside that transaction (holding the row's lock and its settings).
    let url = fresh_url().await;
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    let period = std::time::Duration::from_secs(30);
    assert_eq!(db.take_lease("a", period).await.unwrap(), Some(1));
    let fenced = db.fenced("a", 1);
    let mut locker = sqlx::PgConnection::connect(&url).await.unwrap();
    let mut held = locker.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM master_lease FOR UPDATE")
        .execute(&mut *held)
        .await
        .unwrap();
    // Cancelled only once it waits for the lock in its start, not before it got there.
    let mut write = Box::pin(fenced.worker_seen("w1", ts(NOW)));
    let mut probe = sqlx::PgConnection::connect(&url).await.unwrap();
    let mut waits = 0;
    while waits == 0 {
        tokio::select! {
            done = &mut write => panic!("the write didn't wait for the lock: {done:?}"),
            () = tokio::time::sleep(std::time::Duration::from_millis(20)) => {}
        }
        waits = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock'",
        )
        .fetch_one(&mut probe)
        .await
        .unwrap();
    }
    drop(write);
    held.commit().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    // Every connection the pool hands out is outside any transaction.
    let pool = admin_pool(&db);
    let mut connections = Vec::new();
    for _ in 0..8 {
        let Ok(Ok(mut connection)) =
            tokio::time::timeout(std::time::Duration::from_secs(2), pool.acquire()).await
        else {
            break;
        };
        let savepoint = sqlx::query("SAVEPOINT b84").execute(&mut *connection).await;
        assert!(
            savepoint.is_err(),
            "a pooled connection was inside a transaction"
        );
        connections.push(connection);
    }
    assert!(!connections.is_empty());
}

/// A TCP proxy to the test server for `url`: its URL through the proxy, without TLS, and a
/// switch that, once armed, holds the server's answers back from the next `BEGIN` the client
/// sends until released (`send_replace(false)`): a transaction's start cut short.
async fn begin_holding_proxy(
    url: &str,
) -> (
    String,
    std::sync::Arc<std::sync::atomic::AtomicBool>,
    tokio::sync::watch::Sender<bool>,
) {
    use std::sync::atomic::Ordering;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let at = url.find('@').unwrap() + 1;
    let end = at + url[at..].find('/').unwrap();
    let upstream = url[at..end].to_owned();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxied = format!(
        "{}{}{}?sslmode=disable",
        &url[..at],
        listener.local_addr().unwrap(),
        &url[end..]
    );
    let armed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (held, _) = tokio::sync::watch::channel(false);
    let (armed_for_all, held_for_all) = (armed.clone(), held.clone());
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let server = tokio::net::TcpStream::connect(&upstream).await.unwrap();
            let (mut client_read, mut client_write) = client.into_split();
            let (mut server_read, mut server_write) = server.into_split();
            let (armed, held) = (armed_for_all.clone(), held_for_all.clone());
            tokio::spawn(async move {
                let mut buffer = vec![0; 1 << 16];
                // The end of the last read: a `BEGIN` split between two reads is still seen.
                let mut seen = Vec::new();
                while let Ok(read @ 1..) = client_read.read(&mut buffer).await {
                    seen.extend_from_slice(&buffer[..read]);
                    if seen.windows(5).any(|w| w == b"BEGIN") && armed.swap(false, Ordering::SeqCst)
                    {
                        held.send_replace(true);
                    }
                    seen.drain(..seen.len().saturating_sub(4));
                    if server_write.write_all(&buffer[..read]).await.is_err() {
                        break;
                    }
                }
            });
            let mut released = held_for_all.subscribe();
            tokio::spawn(async move {
                let mut buffer = vec![0; 1 << 16];
                while let Ok(read @ 1..) = server_read.read(&mut buffer).await {
                    let _ = released.wait_for(|held| !held).await;
                    if client_write.write_all(&buffer[..read]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    (proxied, armed, held)
}

/// A start of a transaction cut short where it can be, other than a write's (see
/// [`a_write_cancelled_while_its_transaction_starts_leaves_no_open_transaction_behind`]).
#[derive(Debug, Clone, Copy)]
enum Start {
    Lease,
    ChangeNotifications,
    Migration,
    MigrationAsLeaseHolder,
    NotificationProbe,
}

#[rstest::rstest]
#[case(Start::Lease)]
#[case(Start::ChangeNotifications)]
#[case(Start::Migration)]
#[case(Start::MigrationAsLeaseHolder)]
#[case(Start::NotificationProbe)]
#[tokio::test]
async fn a_start_cancelled_before_begin_answers_leaves_no_open_transaction_behind(
    #[case] start: Start,
) {
    // B84, Codex's reviews: the lease's, the change notifications', the migrations' and the
    // notifications' check's own transactions.
    let url = fresh_url().await;
    if !matches!(start, Start::Migration | Start::MigrationAsLeaseHolder) {
        Database::connect(&url)
            .await
            .unwrap()
            .migrate()
            .await
            .unwrap();
    }
    let (proxied, armed, held) = begin_holding_proxy(&url).await;
    let db = Database::connect(&proxied).await.unwrap();
    let on = db.change_notifications().await.unwrap();
    armed.store(true, std::sync::atomic::Ordering::SeqCst);
    let period = std::time::Duration::from_secs(30);
    let started: std::pin::Pin<Box<dyn Future<Output = ()> + Send>> = match start {
        Start::Lease => Box::pin(async {
            let _ = db.take_lease("a", period).await;
        }),
        Start::ChangeNotifications => Box::pin(async {
            let _ = db.set_change_notifications(!on).await;
        }),
        Start::Migration => Box::pin(async {
            let _ = db.migrate().await;
        }),
        Start::MigrationAsLeaseHolder => Box::pin(async {
            let _ = db.migrate_as_lease_holder().await;
        }),
        // Its check that no pooler in transaction mode is in the way (on the pool's own
        // connections).
        Start::NotificationProbe => Box::pin(async {
            let _ = db.command_notifications().await;
        }),
    };
    // Cut short once its `BEGIN` is sent, its answer held back.
    let mut on_hold = held.subscribe();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::select! {
            () = started => panic!("{start:?} ended with its BEGIN unanswered"),
            _ = on_hold.wait_for(|held| *held) => {}
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{start:?} never began a transaction"));
    held.send_replace(false);
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let pool = admin_pool(&db);
    let mut connections = Vec::new();
    for _ in 0..8 {
        let Ok(Ok(mut connection)) =
            tokio::time::timeout(std::time::Duration::from_secs(2), pool.acquire()).await
        else {
            break;
        };
        let savepoint = sqlx::query("SAVEPOINT b84").execute(&mut *connection).await;
        assert!(
            savepoint.is_err(),
            "{start:?}: a pooled connection was inside a transaction"
        );
        connections.push(connection);
    }
    assert!(!connections.is_empty());
}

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
        run_id: "r1".to_owned(),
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
        .assign_attempt(&ready[0].instance_id, "w1", ts(NOW))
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
            id: "w1",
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
    db.set_worker_node("w1", Some("m-b"), Some("p2"), Some(&worker))
        .await
        .unwrap();
    assert_eq!(
        db.worker_nodes().await.unwrap(),
        vec![WorkerNode {
            worker_id: "w1".to_owned(),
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
    db.set_worker_usage("w1", &parts, ts("2026-11-14T10:00:00Z"))
        .await
        .unwrap();
    assert_eq!(db.worker_nodes().await.unwrap()[0].usage, Some(parts));
}

/// A minute sample of `p1` (a worker) at `at`, for the samples' Postgres test.
fn minute_sample(at: &str, resident: u64, cpu: Option<f64>) -> schedr_db::samples::Sample {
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
        .assign_attempt(&instance_id, "w1", ts(NOW))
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
        let tasks = db.run_tasks(&run_id).await.unwrap().unwrap();
        let found = tasks.instances.iter().find(|i| i.id == instance_id);
        found.unwrap().cleanup_result
    };
    assert_eq!(
        stored(db.clone(), run_id.clone(), instance_id.clone()).await,
        None
    );
    db.set_cleanup_result(&instance_id, CleanupResult::Failed, ts(NOW))
        .await
        .unwrap();
    db.set_cleanup_result(&instance_id, CleanupResult::Ok, ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        stored(db, run_id, instance_id).await,
        Some(CleanupResult::Failed)
    );
}

#[tokio::test]
async fn a_trigger_s_events_are_stored_together_with_the_new_keys_runs() {
    // M5.2h3 on Postgres: the keys seen read in one, the events (a repeat inside them too) and
    // the new keys' runs inserted multi-row, the bookmark at the last key.
    let (db, version) = with_dag().await;
    db.trigger_assigned(
        "sync",
        "01a00000-0000-7000-8000-000000000001",
        "w1",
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
    db.store_event("01a00000-0000-7000-8000-000000000002", &first, &a)
        .await
        .unwrap();
    let seen = db.seen_event_keys("sync", &["a", "b", "c"]).await.unwrap();
    assert_eq!(seen.into_iter().collect::<Vec<_>>(), ["a"]);
    let (mut run_b, mut run_c) = (first.clone(), first.clone());
    run_b.event = Some(&b);
    run_c.event = Some(&c);
    let (id_b, id_c) = (
        "01a00000-0000-7000-8000-000000000003",
        "01a00000-0000-7000-8000-000000000004",
    );
    db.store_events(
        "sync",
        &[&a, &b, &b, &c],
        &[(id_b, &run_b), (id_c, &run_c)],
        ts(NOW),
    )
    .await
    .unwrap();
    assert_eq!(db.run_event(id_b).await.unwrap(), Some(b.clone()));
    assert_eq!(db.run_event(id_c).await.unwrap(), Some(c.clone()));
    let record = db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(record.bookmark.as_deref(), Some("c"));
    // A key taken for new that was seen: refused, nothing of it stored.
    let mut run_d = first.clone();
    let d = event("d");
    run_d.event = Some(&d);
    assert!(
        db.store_events(
            "sync",
            &[&c, &d],
            &[
                ("01a00000-0000-7000-8000-000000000005", &run_c),
                ("01a00000-0000-7000-8000-000000000006", &run_d)
            ],
            ts(NOW),
        )
        .await
        .is_err()
    );
    assert_eq!(
        db.seen_event_keys("sync", &["d"]).await.unwrap().len(),
        0,
        "rolled back"
    );
}

#[tokio::test]
async fn a_trigger_s_events_and_bookmark_are_stored() {
    let (db, version) = with_dag().await;
    db.trigger_assigned(
        "sync",
        "01a00000-0000-7000-8000-000000000001",
        "w1",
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
        db.store_event(id, &first, &event).await.unwrap().as_deref(),
        Some(id)
    );
    assert_eq!(db.run_event(id).await.unwrap(), Some(event.clone()));
    let again = "01a00000-0000-7000-8000-000000000003";
    assert_eq!(db.store_event(again, &first, &event).await.unwrap(), None);
    let record = db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(record.bookmark.as_deref(), Some("a"));
    assert_eq!(record.last_planned_for, Some(ts(NOW)));
    assert_eq!(record.dag_version_id.as_deref(), Some(version.as_str()));
    assert!(
        !db.trigger_ended(
            "sync",
            "01a00000-0000-7000-8000-000000000009",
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
            "sync",
            "01a00000-0000-7000-8000-000000000001",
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
async fn the_runs_of_another_dag_are_found_after_a_cursor_on_postgres() {
    use schedr_db::run_of::{Matching, RunOfFrom, RunOfSeen};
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
    for task in [None, Some("extract")] {
        let found = db
            .runs_of("sync", task, Matching::EndedAfter(before))
            .await
            .unwrap();
        assert_eq!(
            (found.len(), found[0].run_id.as_str()),
            (1, run_id.as_str())
        );
        let planned = db
            .runs_of(
                "sync",
                task,
                Matching::PlannedFor(ts("2026-10-21T07:00:00Z")),
            )
            .await
            .unwrap();
        assert_eq!(planned.len(), 1);
        let since = db
            .succeeded_since(("sync", task), "sync", RunOfFrom::Since(before), 10)
            .await
            .unwrap();
        assert_eq!(since.len(), 1, "{task:?}");
        assert_eq!(since[0].0, run_id);
        let seen = RunOfSeen {
            at: since[0].2,
            run: run_id.clone(),
        };
        let after = db
            .succeeded_since(("sync", task), "sync", RunOfFrom::After(&seen), 10)
            .await
            .unwrap();
        assert_eq!(after, [], "strictly after");
        let earlier = RunOfSeen {
            at: since[0].2,
            run: "00000000-0000-0000-0000-000000000000".to_owned(),
        };
        let tie = db
            .succeeded_since(("sync", task), "sync", RunOfFrom::After(&earlier), 10)
            .await
            .unwrap();
        assert_eq!(tie.len(), 1, "the same end, a later run ID");
        let ended = db
            .ended_since(("sync", task), RunOfFrom::Since(before), 10)
            .await
            .unwrap();
        assert_eq!(ended.len(), 1, "{task:?}");
    }
    let seen = RunOfSeen {
        at: ended,
        run: run_id.clone(),
    };
    db.set_run_of_seen("sync", r#"{"dag":"orders"}"#, &seen)
        .await
        .unwrap();
    assert_eq!(
        db.run_of_seen("sync", r#"{"dag":"orders"}"#).await.unwrap(),
        Some(seen)
    );
    assert_eq!(
        db.run_of_seen("sync", r#"{"dag":"other"}"#).await.unwrap(),
        None
    );
    // An `@trigger(wait_for=...)`'s run handed, then passed (decision 353).
    let handed = RunOfSeen {
        at: ended,
        run: run_id.clone(),
    };
    db.hand_trigger_run("sync", &handed).await.unwrap();
    assert_eq!(
        db.trigger_run_handed("sync").await.unwrap(),
        Some(handed.clone())
    );
    assert!(
        db.pass_trigger_run("sync", r#"{"dag":"other"}"#, Some("skipped"), None)
            .await
            .unwrap()
    );
    assert_eq!(db.trigger_run_handed("sync").await.unwrap(), None);
    assert_eq!(
        db.run_of_seen("sync", r#"{"dag":"other"}"#).await.unwrap(),
        Some(handed)
    );
    db.set_paused_at(&sync(), true, ts(NOW)).await.unwrap();
    assert_eq!(db.live_since("sync").await.unwrap(), None);
    db.set_paused_at(&sync(), false, ended).await.unwrap();
    assert_eq!(db.live_since("sync").await.unwrap(), Some(ended));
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
        .named_events_unseen(&paid(), "sync", now, 10)
        .await
        .unwrap();
    assert_eq!(
        all.iter().map(|e| e.key.as_str()).collect::<Vec<_>>(),
        ["o-1", "o-2"]
    );
    let first_unpassed = db.named_event_unpassed(&paid(), "sync", now).await.unwrap();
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
                .run_record(&run)
                .await
                .unwrap()
                .unwrap()
                .backfill
                .unwrap();
            (place.index, place.total)
        }
    };
    assert_eq!(
        (place(&ids[1]).await, place(&ids[0]).await),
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

#[tokio::test]
async fn notifications_are_queued_retried_and_deleted_with_what_their_messages_read() {
    use schedr_db::notifications::{FailedTask, NewNotification};
    let (db, run_id) = with_instances().await;
    let now = ts(NOW);
    db.queue_notifications(
        &[NewNotification {
            dag_id: "sync".into(),
            channel: "ops".into(),
            kind: "webhook".into(),
            url: None,
            event: "RUN_FAILED".into(),
            body: json!({"text": "x", "tasks": [1]}),
        }],
        now,
    )
    .await
    .unwrap();
    let due = db.due_notifications(now, 10).await.unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].body, json!({"text": "x", "tasks": [1]}));
    assert_eq!(due[0].created_at, now);
    db.retry_notification(&due[0].id, ts("2026-10-21T09:00:00Z"), "HTTP 503")
        .await
        .unwrap();
    assert_eq!(db.due_notifications(now, 10).await.unwrap(), []);
    let later = db
        .due_notifications(ts("2026-10-21T09:00:00Z"), 10)
        .await
        .unwrap();
    assert_eq!(later[0].tries, 1);
    db.delete_notification(&due[0].id).await.unwrap();
    assert_eq!(
        db.due_notifications(ts("2030-01-01T00:00:00Z"), 10)
            .await
            .unwrap(),
        []
    );

    db.update_instances(
        &run_id,
        &[plain_update("extract", TaskInstanceState::Failed)],
        now,
    )
    .await
    .unwrap();
    assert_eq!(
        db.failed_tasks(&run_id, 20).await.unwrap(),
        [FailedTask {
            task_id: "extract".into(),
            map_index: -1,
            error: None
        }]
    );
    let instance = &db.run_tasks(&run_id).await.unwrap().unwrap().instances[0];
    assert_eq!(db.instance_error(&instance.id).await.unwrap(), None);
    assert!(!db.previous_run_failed("sync", &run_id).await.unwrap());
    db.finish_run(&run_id, RunState::Failed, now).await.unwrap();
    let other = uuid::Uuid::now_v7().to_string();
    assert!(db.previous_run_failed("sync", &other).await.unwrap());
}

#[tokio::test]
async fn retention_deletes_what_isnt_kept_on_postgres() {
    let (db, version) = with_dag().await;
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        unreachable!()
    };
    let exec = |statement: String| async move {
        sqlx::query(AssertSqlSafe(statement))
            .execute(pool)
            .await
            .unwrap();
    };
    // `a` (old, started `e`), `b` (old, the newest scheduled), `c` (old, the newest).
    let mut ids = Vec::new();
    for (kind, state, planned, ended) in [
        (
            RunKind::Scheduled,
            RunState::Success,
            "2026-01-01T03:00:00Z",
            "2026-01-01T04:00:00Z",
        ),
        (
            RunKind::Scheduled,
            RunState::Failed,
            "2026-01-02T03:00:00Z",
            "2026-01-02T04:00:00Z",
        ),
        (
            RunKind::Manual,
            RunState::Cancelled,
            "2026-01-03T03:00:00Z",
            "2026-01-03T04:00:00Z",
        ),
        (
            RunKind::Chained,
            RunState::Success,
            "2026-01-01T05:00:00Z",
            "2026-01-20T04:00:00Z",
        ),
    ] {
        let id = db
            .insert_run(&run(&version, kind, state, planned))
            .await
            .unwrap()
            .unwrap();
        exec(format!(
            "UPDATE runs SET ended_at = '{ended}' WHERE id = '{id}'"
        ))
        .await;
        let task = uuid::Uuid::now_v7();
        exec(format!(
            "INSERT INTO task_instances (id, run_id, task_id, state, updated_at) VALUES \
             ('{task}', '{id}', 'load', 'success', now())"
        ))
        .await;
        exec(format!(
            "INSERT INTO outputs (task_instance_id, outcome, value, size_bytes) VALUES \
             ('{task}', 'SUCCESS', '42', 2)"
        ))
        .await;
        ids.push(id);
    }
    exec(format!(
        "UPDATE runs SET parent_run_id = '{}' WHERE id = '{}'",
        ids[0], ids[3]
    ))
    .await;
    let cut = ts("2026-01-10T00:00:00Z");
    // `a` and `c`: `c`, cancelled, isn't the last to succeed or fail, but it's the newest.
    assert_eq!(db.delete_old_outputs(cut, 100, ts(NOW)).await.unwrap(), 1);
    assert_eq!(db.delete_old_outputs(cut, 100, ts(NOW)).await.unwrap(), 0);
    assert_eq!(db.delete_old_runs(cut, 100).await.unwrap(), 1);
    assert_eq!(db.delete_old_runs(cut, 100).await.unwrap(), 0);
    let left: Vec<String> = sqlx::query_scalar("SELECT id::text FROM runs ORDER BY id")
        .fetch_all(pool)
        .await
        .unwrap();
    assert_eq!(left, ids[1..].to_vec());
    let linked: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM runs WHERE parent_run_id IS NOT NULL")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(linked, 0);

    // Removed: its runs aren't kept, and it goes with the last.
    exec("UPDATE dags SET removed_at = '2026-01-05T00:00:00Z'".to_owned()).await;
    assert_eq!(
        db.delete_old_runs(ts("2026-02-01T00:00:00Z"), 100)
            .await
            .unwrap(),
        3
    );
    assert_eq!(db.delete_removed_dags(cut).await.unwrap(), 1);
    let dags: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM dags")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(dags, 0);
}

#[tokio::test]
async fn retention_deletes_old_events_and_decided_commands_on_postgres() {
    let (db, _) = with_dag().await;
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        unreachable!()
    };
    let exec = |statement: String| async move {
        sqlx::query(AssertSqlSafe(statement))
            .execute(pool)
            .await
            .unwrap();
    };
    let cut = ts("2026-01-10T00:00:00Z");
    for (key, at) in [
        ("old", "2026-01-01T00:00:00Z"),
        ("new", "2026-01-20T00:00:00Z"),
    ] {
        let event = uuid::Uuid::now_v7();
        exec(format!(
            "INSERT INTO events (dag_id, key, data, received_at) VALUES ('sync', '{key}', '{{}}', \
             '{at}')"
        ))
        .await;
        exec(format!(
            "INSERT INTO named_events (id, name, key, data, at, posted_at, posted_by) VALUES \
             ('{event}', 'packed', '{key}', '{{}}', '{at}', '{at}', 'anna')"
        ))
        .await;
        exec(format!(
            "INSERT INTO commands (id, kind, payload, requested_by, requested_at, status, decided_at) \
             VALUES ('{}', 'pause_dag', '{{}}', 'anna', '{at}', 'applied', '{at}')",
            uuid::Uuid::now_v7()
        ))
        .await;
    }
    // The DAG's only version is its current one.
    assert_eq!(db.delete_unused_versions().await.unwrap(), 0);
    assert_eq!(db.delete_old_events(cut, 100).await.unwrap(), 2);
    assert_eq!(db.delete_old_commands(cut, 100).await.unwrap(), 1);
}

#[tokio::test]
async fn retentions_lock_on_a_dag_lets_its_new_runs_in() {
    let (db, version) = with_dag().await;
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        unreachable!()
    };
    // The lock a retention batch holds (and a definition takes) on the DAG's row.
    let mut batch = pool.begin().await.unwrap();
    sqlx::query("SELECT dag_id FROM dags WHERE dag_id = 'sync' FOR NO KEY UPDATE")
        .execute(&mut *batch)
        .await
        .unwrap();
    let created = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        db.insert_run(&run(&version, RunKind::Manual, RunState::Queued, NOW)),
    )
    .await
    .expect("a new run doesn't wait for the batch");
    assert!(created.unwrap().is_some());
    batch.rollback().await.unwrap();
    // What `FOR UPDATE` did instead: the new run waits for the whole batch.
    let mut batch = pool.begin().await.unwrap();
    sqlx::query("SELECT dag_id FROM dags WHERE dag_id = 'sync' FOR UPDATE")
        .execute(&mut *batch)
        .await
        .unwrap();
    let held = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        db.insert_run(&run(
            &version,
            RunKind::Manual,
            RunState::Queued,
            "2026-10-21T09:00:00Z",
        )),
    )
    .await;
    assert!(held.is_err(), "it waits");
    batch.rollback().await.unwrap();
}

#[tokio::test]
async fn attempts_are_read_and_ended_together_on_postgres() {
    let (db, run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let (first, _) = db
        .assign_attempt(&ready[0].instance_id, "w1", ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let found = db
        .attempts_by_ids(&[first.as_str(), "01a00000-0000-7000-8000-000000000000"])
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
    let recorded = db
        .end_attempts(&[(first.as_str(), &end)], ts(NOW))
        .await
        .unwrap();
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
        db.end_attempts(&[(first.as_str(), &lost)], ts(NOW))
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
    db.store_output(a, "SUCCESS", &json!(0)).await.unwrap();
    let (one, two) = (json!({"rows": 1}), json!({"rows": 2}));
    db.store_outputs(&[(a, "SUCCESS", &one), (a, "SKIP", &two)])
        .await
        .unwrap();
    assert_eq!(db.output(a).await.unwrap(), Some(("SKIP".to_owned(), two)));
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
        .assign_attempt(&ready[0].instance_id, "w1", ts(NOW))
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
            "sync",
            "extract",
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
            "sync",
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
        .assign_attempt(&ready[0].instance_id, "w1", ts(NOW))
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
    db.trigger_assigned("sync", "i1", "w1", &version, "sha256:h1", ts(NOW))
        .await
        .unwrap();
    db.triggers_poked(&[
        Poked {
            dag_id: "sync",
            instance_id: "i1",
            at: ts("2026-10-21T00:01:00Z"),
            error: Some("boom"),
            failures: 2,
        },
        Poked {
            dag_id: "sync",
            instance_id: "i0",
            at: ts("2026-10-21T00:02:00Z"),
            error: None,
            failures: 0,
        },
    ])
    .await
    .unwrap();
    let record = db.trigger("sync").await.unwrap().unwrap();
    assert_eq!(record.last_poked_at, Some(ts("2026-10-21T00:01:00Z")));
    assert_eq!(record.last_error.as_deref(), Some("boom"));
    assert_eq!(record.failures, 2);
    db.triggers_poked(&[Poked {
        dag_id: "sync",
        instance_id: "i1",
        at: ts("2026-10-21T00:03:00Z"),
        error: None,
        failures: 0,
    }])
    .await
    .unwrap();
    let record = db.trigger("sync").await.unwrap().unwrap();
    assert_eq!((record.last_error, record.failures), (None, 0));
}

#[tokio::test]
async fn an_attempts_statuses_and_links_are_read_back_with_it() {
    use schedr_db::reports::{AttemptLink, AttemptStatus};
    use schedr_model::extension::{EventKind, ExtensionEvent, KEPT_EVENTS};
    let (db, run_id) = with_instances().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let (attempt_id, _) = db
        .assign_attempt(&ready[0].instance_id, "w1", ts(NOW))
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
    db.insert_extension_events("w1", &events, schedr_model::extension::KEPT_EVENTS)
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
    db.extension_seen("k", "1.0", "w1", Some((&declarations, 50)), ts(NOW))
        .await
        .unwrap();
    db.extension_seen("k", "1.0", "w1", None, ts(NOW))
        .await
        .unwrap();
    let versions = db.extension_versions().await.unwrap();
    assert_eq!((versions.len(), versions[0].max_series), (1, 50));
    let sample = ExtensionSample {
        name: "k".to_owned(),
        version: "1.0".to_owned(),
        worker_id: "w1".to_owned(),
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
            worker_id: "w1",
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
    db.mark_announced(&[run_id]).await.unwrap();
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
        .assign_attempt(&ready[0].instance_id, "w1", ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let status = |worker: &str, phase: &str| ReportedStatus {
        attempt_id: attempt_id.clone(),
        worker_id: worker.to_owned(),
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
        attempt_id: attempt_id.clone(),
        worker_id: worker.to_owned(),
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
            worker_id: "w1".to_owned(),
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
                run_id: run.to_owned(),
                task: Some(("extract".to_owned(), Some(n))),
            },
            at: ts("2026-11-30T10:00:00Z"),
            level: Level::Error,
            message: format!("line {n}\0"),
        })
        .collect();
    assert_eq!(db.add_timeline(&lines).await.unwrap(), 1_050);
    let read = db.run_timeline(run, 1_100, None).await.unwrap();
    assert_eq!(read.len(), 1_050);
    assert_eq!(
        read[0].line.message, "line 1049\u{fffd}",
        "as written, newest first"
    );
    assert_eq!(read[1_049].line.message, "line 0\u{fffd}");
    assert_eq!(
        db.prune_timeline(&[run.to_owned()], &[], 1).await.unwrap(),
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
        db.dag_timeline("sync", 10, None).await.unwrap()[0].line,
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
    db.trigger_assigned("sync", "i1", "w1", "v1", "h1", ts("2026-11-30T10:00:00Z"))
        .await
        .unwrap();
    let holds = db.trigger_holds().await.unwrap();
    assert_eq!(holds[0].started_at, ts("2026-11-30T10:00:00Z"));
}

mod messages {
    use super::{Database, fresh, fresh_url, json, ts};
    use jiff::SignedDuration;
    use pretty_assertions::assert_eq;
    use schedr_db::messages::{InboxMessage, PostmanLease, Retry, Sent};
    use schedr_db::named_events::NewNamedEvent;
    use sqlx::Connection as _;

    const RETRY: Retry = Retry {
        first: SignedDuration::from_secs(10),
        most: SignedDuration::from_secs(300),
    };

    fn event<'a>(key: &'a str, data: &'a serde_json::Value) -> NewNamedEvent<'a> {
        NewNamedEvent {
            name: "orders.paid",
            key,
            data,
            at: ts("2026-12-02T10:00:00Z"),
        }
    }

    async fn sent(db: &Database, key: &str, at: &str) -> String {
        let data = json!({"key": key});
        match db
            .send_message(&event(key, &data), "anna", None, ts(at), 100)
            .await
            .unwrap()
        {
            Sent::New(message) => message.id,
            other => panic!("{other:?}"),
        }
    }

    fn ids(batch: &[schedr_db::messages::OutboxMessage]) -> Vec<String> {
        batch.iter().map(|m| m.id.clone()).collect()
    }

    /// Decision note 80 on Postgres: one copy holds a postman's lease until it ends, the other
    /// is told who; two copies asking at once see one holder; what each said of itself is kept.
    #[tokio::test]
    async fn a_postmans_lease_is_one_copys_until_it_ends_on_postgres() {
        let db = fresh().await;
        let hold = SignedDuration::from_secs(30);
        let at = ts("2026-12-03T10:00:00Z");
        let (a, b) = tokio::join!(
            db.take_postman_lease(
                "p1",
                "copy-a",
                (Some("acme"), "1.4.0"),
                at,
                (hold, jiff::Timestamp::MIN)
            ),
            db.take_postman_lease(
                "p1",
                "copy-b",
                (Some("acme"), "1.4.0"),
                at,
                (hold, jiff::Timestamp::MIN)
            ),
        );
        let taken = [a.unwrap(), b.unwrap()];
        let holders: Vec<&PostmanLease> = taken
            .iter()
            .filter(|l| matches!(l, PostmanLease::Taken { .. }))
            .collect();
        assert_eq!(holders.len(), 1, "one holder: {taken:?}");
        let over = ts("2026-12-03T10:00:31Z");
        assert!(matches!(
            db.take_postman_lease(
                "p1",
                "copy-b",
                (None, "1.4.1"),
                over,
                (hold, jiff::Timestamp::MIN)
            )
            .await
            .unwrap(),
            PostmanLease::Taken { .. }
        ));
        let pool = super::admin_pool(&db);
        let introduced: (Option<String>, String) =
            sqlx::query_as("SELECT federation, version FROM postman_leases WHERE postman = 'p1'")
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(introduced, (None, "1.4.1".to_owned()));
        sqlx::query("INSERT INTO dags (dag_id, first_seen_at) VALUES ('ship', now())")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO event_listeners (dag_id, listened, messages) \
             VALUES ('ship', 'orders.', '[\"trusted\"]'), ('ship', 'orders.', '[\"trusted\"]')",
        )
        .execute(pool)
        .await
        .unwrap();
        let listening = db.listening().await.unwrap();
        assert_eq!(listening.len(), 1);
        assert_eq!(listening[0].listened, "orders.");
    }

    /// Decision note 68 on Postgres: an unheard ack's line for the rows it removed alone, a
    /// mapped task's with its index; a postman not seen for long forgotten.
    #[tokio::test]
    async fn an_unheard_ack_and_an_old_postman_on_postgres() {
        let db = fresh().await;
        let run = "01930000-0000-7000-8000-000000000002";
        let data = json!({});
        let at = ts("2026-12-03T10:00:00Z");
        let Sent::New(queued) = db
            .send_message(
                &event("a", &data),
                &format!("task:a/b/{run}/notify[2]"),
                None,
                at,
                10,
            )
            .await
            .unwrap()
        else {
            panic!("not queued")
        };
        let ids = [queued.id];
        assert_eq!(db.ack_outbox_unheard(&ids, &ids, at).await.unwrap(), 1);
        assert_eq!(db.ack_outbox_unheard(&ids, &ids, at).await.unwrap(), 0);
        let lines = db.run_timeline(run, 10, None).await.unwrap();
        assert_eq!(lines.len(), 1);
        assert_eq!(
            lines[0].line.about,
            schedr_db::timeline::About::Run {
                run_id: run.to_owned(),
                task: Some(("notify".to_owned(), Some(2))),
            }
        );
        let hold = SignedDuration::from_secs(30);
        let mine = (Some("acme"), "1.4.0");
        db.take_postman_lease(
            "old",
            "c",
            mine,
            ts("2026-11-01T00:00:00Z"),
            (hold, jiff::Timestamp::MIN),
        )
        .await
        .unwrap();
        db.take_postman_lease("p1", "c", mine, at, (hold, ts("2026-11-26T00:00:00Z")))
            .await
            .unwrap();
        let left: Vec<String> = sqlx::query_scalar("SELECT postman FROM postman_leases")
            .fetch_all(super::admin_pool(&db))
            .await
            .unwrap();
        assert_eq!(left, ["p1"]);
    }

    /// Decision notes 90 and 94: a copy's report replaced by its next, old ones forgotten.
    #[tokio::test]
    async fn postman_reports_are_kept_per_copy_on_postgres() {
        let db = fresh().await;
        let none = jiff::Timestamp::MIN;
        for (copy, report, at) in [
            ("a", r#"{"n":1}"#, "2026-12-04T10:00:00Z"),
            ("b", r#"{"n":2}"#, "2026-12-04T10:00:05Z"),
            ("a", r#"{"n":3}"#, "2026-12-04T10:00:30Z"),
        ] {
            db.keep_postman_report(("p1", copy), report, ts(at), none)
                .await
                .unwrap();
        }
        let (seen, reports) = db.postmen().await.unwrap();
        assert_eq!(seen, []);
        let kept: Vec<_> = reports
            .iter()
            .map(|r| (r.copy.as_str(), r.report.as_str(), r.received_at))
            .collect();
        assert_eq!(
            kept,
            [
                ("a", r#"{"n":3}"#, ts("2026-12-04T10:00:30Z")),
                ("b", r#"{"n":2}"#, ts("2026-12-04T10:00:05Z")),
            ]
        );
        db.keep_postman_report(
            ("p1", "a"),
            "{}",
            ts("2026-12-04T11:00:00Z"),
            ts("2026-12-04T10:00:10Z"),
        )
        .await
        .unwrap();
        let (_, reports) = db.postmen().await.unwrap();
        assert_eq!(reports.len(), 1);
    }

    #[tokio::test]
    async fn the_outbox_sends_gives_out_acks_and_caps_on_postgres() {
        let db = fresh().await;
        let data = json!({"amount": 1});
        let at = ts("2026-12-02T10:00:01Z");
        let Sent::New(queued) = db
            .send_message(&event("o1", &data), "anna", Some("k"), at, 2)
            .await
            .unwrap()
        else {
            panic!("not queued")
        };
        let first = queued.id.clone();
        assert_eq!(
            db.send_message(&event("o1", &data), "anna", Some("k"), at, 2)
                .await
                .unwrap(),
            Sent::Again(queued)
        );
        let second = sent(&db, "o2", "2026-12-02T10:00:02Z").await;
        assert_eq!(
            db.send_message(&event("o3", &data), "anna", None, at, 2)
                .await
                .unwrap(),
            Sent::Full(2)
        );
        let now = ts("2026-12-02T10:00:05Z");
        assert_eq!(
            ids(&db.outbox_due(1, now, RETRY).await.unwrap()),
            std::slice::from_ref(&first)
        );
        // Given out, the first waits its next try: the newer one comes past it.
        assert_eq!(ids(&db.outbox_due(10, now, RETRY).await.unwrap()), [second]);
        assert_eq!(
            db.ack_outbox(std::slice::from_ref(&first)).await.unwrap(),
            1
        );
        assert_eq!(db.ack_outbox(&[first]).await.unwrap(), 0);
        assert_eq!(db.outbox_size().await.unwrap(), 1);
        // Decision note 83: its oldest message's time, read back as stored.
        assert_eq!(
            db.outbox_oldest().await.unwrap(),
            Some(ts("2026-12-02T10:00:02Z"))
        );
        assert_eq!(
            db.delete_old_outbox(ts("2026-12-03T00:00:00Z"), 10)
                .await
                .unwrap(),
            1
        );
    }

    /// Decision note 66: a message numbered (and timed) before another but committed after it
    /// is still given out: nothing moves past it, it is fetched once its transaction commits.
    #[tokio::test]
    async fn a_message_committed_late_is_still_given_out() {
        let url = fresh_url().await;
        let db = Database::connect(&url).await.unwrap();
        db.migrate().await.unwrap();
        let mut late = sqlx::PgConnection::connect(&url).await.unwrap();
        let mut tx = late.begin().await.unwrap();
        let early_id = uuid::Uuid::now_v7().to_string();
        sqlx::query(
            "INSERT INTO outbox (id, name, key, data, at, sent_at, sent_by, tries, next_try_at) \
             VALUES ($1::uuid, 'orders.paid', 'late', '{}'::jsonb, $2::timestamptz, \
             $2::timestamptz, 'anna', 0, $2::timestamptz)",
        )
        .bind(&early_id)
        .bind("2026-12-02T10:00:00Z")
        .execute(&mut *tx)
        .await
        .unwrap();
        // Sent and committed after it, though stamped later.
        let after = sent(&db, "after", "2026-12-02T10:00:01Z").await;
        let now = ts("2026-12-02T10:00:05Z");
        assert_eq!(
            ids(&db.outbox_due(10, now, RETRY).await.unwrap()),
            std::slice::from_ref(&after)
        );
        assert_eq!(db.ack_outbox(&[after]).await.unwrap(), 1);
        tx.commit().await.unwrap();
        assert_eq!(
            ids(&db.outbox_due(10, now, RETRY).await.unwrap()),
            [early_id]
        );
    }

    /// Two copies of a postman fetching at once don't take the same rows (`SKIP LOCKED`).
    #[tokio::test]
    async fn rows_another_fetch_holds_are_skipped() {
        let url = fresh_url().await;
        let db = Database::connect(&url).await.unwrap();
        db.migrate().await.unwrap();
        let held = sent(&db, "o1", "2026-12-02T10:00:01Z").await;
        let free = sent(&db, "o2", "2026-12-02T10:00:02Z").await;
        let mut other = sqlx::PgConnection::connect(&url).await.unwrap();
        let mut tx = other.begin().await.unwrap();
        sqlx::query("SELECT id FROM outbox WHERE id = $1::uuid FOR UPDATE")
            .bind(&held)
            .execute(&mut *tx)
            .await
            .unwrap();
        let now = ts("2026-12-02T10:00:05Z");
        assert_eq!(ids(&db.outbox_due(10, now, RETRY).await.unwrap()), [free]);
        tx.rollback().await.unwrap();
        assert_eq!(ids(&db.outbox_due(10, now, RETRY).await.unwrap()), [held]);
    }

    #[tokio::test]
    async fn a_delivered_message_is_stored_once_per_envelope_on_postgres() {
        let db = fresh().await;
        let data = json!({"amount": 5});
        let envelope = uuid::Uuid::now_v7().to_string();
        let delivered = [InboxMessage {
            id: &envelope,
            event: event("o1", &data),
            from: schedr_db::messages::Sender::Verified {
                federation: "acme-eu",
                sender: "prod-eu",
                own: false,
            },
        }];
        let now = ts("2026-12-02T10:00:09Z");
        let pool = super::admin_pool(&db);
        sqlx::query("INSERT INTO dags (dag_id, first_seen_at) VALUES ('ship', now())")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO event_listeners (dag_id, listened, messages) \
             VALUES ('ship', 'orders.', '[\"trusted\"]')",
        )
        .execute(pool)
        .await
        .unwrap();
        assert_eq!(
            db.receive_messages(&delivered, now, std::num::NonZeroU64::new(10_000).unwrap())
                .await
                .unwrap()
                .stored,
            1
        );
        assert_eq!(
            db.receive_messages(&delivered, now, std::num::NonZeroU64::new(10_000).unwrap())
                .await
                .unwrap()
                .repeated,
            1
        );
        let stored = db.named_events(Some("orders.paid"), 10).await.unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].posted_by, "message:acme-eu/prod-eu");
    }

    /// The one table of `messages=` forms holds for the SQL reads on Postgres too.
    #[tokio::test]
    async fn the_reads_of_events_take_what_the_table_says_on_postgres() {
        use schedr_db::messages::Sender;
        use schedr_model::messages::cases::{CASES, accepts};
        let db = fresh().await;
        let pool = super::admin_pool(&db);
        sqlx::query("INSERT INTO dags (dag_id, first_seen_at) VALUES ('store', now())")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO event_listeners (dag_id, listened, messages) \
             VALUES ('store', 'orders.paid', '[\"anyone\"]')",
        )
        .execute(pool)
        .await
        .unwrap();
        let data = serde_json::json!(null);
        let now = ts("2026-12-02T10:00:00Z");
        db.post_named_event(&event("k0", &data), "anna", None, now)
            .await
            .unwrap();
        let delivered = [
            Sender::Verified {
                federation: "acme-eu",
                sender: "prod-eu",
                own: true,
            },
            Sender::Verified {
                federation: "globex",
                sender: "prod-eu",
                own: false,
            },
            Sender::Unverified,
        ];
        for (n, from) in delivered.into_iter().enumerate() {
            let id = uuid::Uuid::now_v7().to_string();
            let key = format!("k{}", n + 1);
            let message = InboxMessage {
                id: &id,
                event: event(&key, &data),
                from,
            };
            assert_eq!(
                db.receive_messages(&[message], now, std::num::NonZeroU64::new(10_000).unwrap())
                    .await
                    .unwrap()
                    .stored,
                1
            );
        }
        let of =
            schedr_model::task::EventOf::Name(schedr_model::EventName::new("orders.paid").unwrap());
        for (forms, want) in CASES {
            let messages = accepts(forms);
            let wanted = schedr_db::named_events::Wanted {
                of: &of,
                messages: &messages,
            };
            let found = db
                .named_events_unseen(&wanted, "ship", ts("2026-12-02T09:00:00Z"), 10)
                .await
                .unwrap();
            let taken = ["k0", "k1", "k2", "k3"].map(|key| found.iter().any(|e| e.key == key));
            assert_eq!(taken, *want, "{forms:?}");
        }
    }

    /// Decision note 77 (agy's third review of M5.4c): in a database whose locale ignores
    /// punctuation when comparing text (as glibc's `en_US.utf8` does), a prefix still reads
    /// every name under it and the inbox's cap under it counts them: names compare as bytes.
    #[tokio::test]
    async fn a_prefix_reads_its_names_whatever_the_databases_locale() {
        let url = super::fresh_url_as(
            "TEMPLATE template0 LOCALE_PROVIDER icu ICU_LOCALE 'und-u-ka-shifted' \
             LOCALE 'C.UTF-8'",
        )
        .await;
        let db = Database::connect(&url).await.unwrap();
        db.migrate().await.unwrap();
        let pool = super::admin_pool(&db);
        let ignoring: bool = sqlx::query_scalar("SELECT 'orders.paid' < 'orders/'")
            .fetch_one(pool)
            .await
            .unwrap();
        assert!(
            !ignoring,
            "the database's own order ignores the punctuation"
        );
        sqlx::query("INSERT INTO dags (dag_id, first_seen_at) VALUES ('ship', now())")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO event_listeners (dag_id, listened, messages) \
             VALUES ('ship', 'orders.', '[\"anyone\"]')",
        )
        .execute(pool)
        .await
        .unwrap();
        let data = serde_json::json!(null);
        let now = ts("2026-12-02T10:00:00Z");
        for name in ["orders.paid", "orders.eu.paid", "ordersx"] {
            let mut posted = event("o-1", &data);
            posted.name = name;
            db.post_named_event(&posted, "anna", None, now)
                .await
                .unwrap();
        }
        let of =
            schedr_model::task::EventOf::Prefix(schedr_model::EventPrefix::new("orders.").unwrap());
        let messages = schedr_model::messages::Accepts::default();
        let wanted = schedr_db::named_events::Wanted {
            of: &of,
            messages: &messages,
        };
        let mut found: Vec<String> = db
            .named_events_unseen(&wanted, "ship", ts("2026-12-02T09:00:00Z"), 10)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        found.sort();
        assert_eq!(found, ["orders.eu.paid", "orders.paid"]);
        // The inbox's cap under the prefix (decision note 76) counts that sender's names under
        // it, and only those (agy's fourth review of M5.4c): `ordersx` isn't under `orders.`.
        sqlx::query(
            "INSERT INTO event_listeners (dag_id, listened, messages) \
             VALUES ('ship', 'ordersx', '[\"anyone\"]')",
        )
        .execute(pool)
        .await
        .unwrap();
        let mut pushed = 0;
        for (n, name) in ["orders.a", "orders.b", "ordersx", "orders.c"]
            .iter()
            .enumerate()
        {
            let id = uuid::Uuid::now_v7().to_string();
            let mut delivered = event("m-1", &data);
            delivered.name = name;
            let message = InboxMessage {
                id: &id,
                event: delivered,
                from: schedr_db::messages::Sender::Unverified,
            };
            let at = now + jiff::SignedDuration::from_secs(i64::try_from(n).unwrap());
            pushed += db
                .receive_messages(&[message], at, std::num::NonZeroU64::new(2).unwrap())
                .await
                .unwrap()
                .pushed_out;
        }
        assert_eq!(pushed, 1, "orders.a, the oldest under the prefix");
        let mut kept: Vec<String> =
            sqlx::query_scalar("SELECT name FROM named_events WHERE NOT local ORDER BY name")
                .fetch_all(pool)
                .await
                .unwrap();
        kept.sort();
        assert_eq!(kept, ["orders.b", "orders.c", "ordersx"]);
    }
}

/// Parcels on Postgres (decision 549): its UUID, time and boolean columns, and two postman copies
/// never given the same repeat.
mod parcels {
    use std::num::NonZeroU64;

    use super::*;
    use jiff::SignedDuration;
    use pretty_assertions::assert_eq;
    use schedr_db::messages::Retry;
    use schedr_db::parcels::{
        Answer, Awaits, CopyDone, Deadlines, Delivered, DepotReader, Due, Expiry, Incoming,
        NewParcel, NotHere, OutState, ReadBy, Receipt, Said, SentParcel,
    };
    use schedr_model::parcels::SenderPattern;

    const REPEAT: Retry = Retry {
        first: SignedDuration::from_secs(10),
        most: SignedDuration::from_secs(300),
    };
    // The tests' deadlines lie up to weeks ahead: a year's limit leaves them in (decision note 109
    // has a test of its own).
    const SKEW: Deadlines = Deadlines {
        skew: SignedDuration::from_hours(1),
        longest_wait: SignedDuration::from_hours(365 * 24),
    };
    const ID: &str = "0193a000-0000-7000-8000-000000000001";
    const ID2: &str = "0193a000-0000-7000-8000-000000000002";
    const RUN: &str = "0193a000-0000-7000-8000-0000000000aa";

    /// One ageing pass as the retention job makes it; (copies expired, rows gone).
    async fn age(db: &Database, now: Timestamp, max_age: SignedDuration) -> (u64, u64) {
        let before = now.checked_sub(max_age).unwrap();
        let expired = db.expire_parcels(before, 1000).await.unwrap();
        let gone = db.forget_received_parcels(now, 1000).await.unwrap()
            + db.forget_sent_parcels(now, 1000).await.unwrap();
        (expired, gone)
    }

    /// Every sender, as a depot reader's: one accepts some, never none.
    static ANY: std::sync::LazyLock<Vec<SenderPattern>> =
        std::sync::LazyLock::new(|| vec![SenderPattern::new("*/*").unwrap()]);

    fn pg(db: &Database) -> &sqlx::PgPool {
        match db.pool() {
            Pool::Postgres(pool) => pool,
            Pool::Sqlite(_) => panic!("expected Postgres"),
        }
    }

    /// A database with DAG `intake` (reading `orders` from `acme-us/*`) and its run `RUN`.
    async fn ready() -> Database {
        let db = fresh().await;
        sqlx::raw_sql(
            "INSERT INTO dags (dag_id, first_seen_at) VALUES ('intake', now()); \
             INSERT INTO parse_results (id, root, content_hash, schedr_version, worker_id, \
             parsed_at) VALUES ('0193a000-0000-7000-8000-0000000000f1', 'etl', 'h1', '1.4', 'w1', now()); \
             INSERT INTO dag_versions (id, dag_id, parse_result_id, dag_json, created_at) \
             VALUES ('0193a000-0000-7000-8000-0000000000f2', 'intake', \
             '0193a000-0000-7000-8000-0000000000f1', '{}', now()); \
             INSERT INTO runs (id, dag_id, dag_version_id, kind, state, planned_for, since, \
             triggered_at, triggered_by) VALUES ('0193a000-0000-7000-8000-0000000000aa', \
             'intake', '0193a000-0000-7000-8000-0000000000f2', 'manual', 'running', now(), now(), \
             now(), 'anna');",
        )
        .execute(pg(&db))
        .await
        .unwrap();
        db.set_depot_readers(
            "intake",
            &[DepotReader {
                depot: "orders".to_owned(),
                senders: vec![SenderPattern::new("acme-us/*").unwrap()],
                read_by: ReadBy::All,
            }],
        )
        .await
        .unwrap();
        db
    }

    fn parcel<'a>(id: &'a str, data: &'a serde_json::Value, awaits: Awaits) -> NewParcel<'a> {
        NewParcel {
            id,
            to_federation: "acme-us",
            to_sender: "prod-us",
            depot: Some("orders"),
            key: Some("o-1"),
            in_reply_to: None,
            data,
            deadline: ts("2026-12-07T11:00:00Z"),
            run_id: Some(RUN),
            awaits,
        }
    }

    fn receipt(said: Said) -> Receipt<'static> {
        Receipt {
            parcel_id: ID,
            said,
            reason: None,
            dag: None,
            federation: "acme-us",
            sender: "prod-us",
            postman: "us-post",
            at: ts("2026-12-07T10:01:00Z"),
        }
    }

    #[tokio::test]
    async fn a_parcel_is_sent_repeated_probed_and_stopped_by_its_receipts() {
        let db = ready().await;
        let data = json!({"order": 1});
        let now = ts("2026-12-07T10:00:00Z");
        let sent = db
            .send_parcel(&parcel(ID, &data, Awaits::Read), "anna", Some("k"), now, 10)
            .await
            .unwrap();
        assert!(
            matches!(sent, SentParcel::New(ref p) if p.state == OutState::Sending),
            "{sent:?}"
        );
        let again = db
            .send_parcel(&parcel(ID, &data, Awaits::Read), "anna", Some("k"), now, 10)
            .await
            .unwrap();
        assert!(matches!(again, SentParcel::Again(_)), "{again:?}");
        let due = db.parcels_due(10, now, REPEAT).await.unwrap();
        assert!(
            matches!(due.as_slice(), [Due::Whole(p)] if p.data == data),
            "{due:?}"
        );
        assert_eq!(
            db.take_receipts(&[receipt(Said::Delivered)]).await.unwrap(),
            vec![true]
        );
        // Delivered, not yet carried by every bus (B340): still whole; carried, a probe.
        let due = db
            .parcels_due(10, ts("2026-12-07T10:05:00Z"), REPEAT)
            .await
            .unwrap();
        assert!(matches!(due.as_slice(), [Due::Whole(_)]), "{due:?}");
        assert_eq!(db.parcels_carried(&[ID.to_owned()]).await.unwrap(), 1);
        let due = db
            .parcels_due(10, ts("2026-12-07T10:10:00Z"), REPEAT)
            .await
            .unwrap();
        assert!(matches!(due.as_slice(), [Due::Probe { .. }]), "{due:?}");
        db.take_receipts(&[receipt(Said::Read)]).await.unwrap();
        assert_eq!(
            db.parcels_due(10, ts("2026-12-07T10:30:00Z"), REPEAT)
                .await
                .unwrap(),
            vec![]
        );
        assert_eq!(
            db.sent_parcel(ID).await.unwrap().unwrap().state,
            OutState::Read
        );
        assert_eq!(db.parcel_receipts(ID).await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn two_copies_asking_at_once_never_get_the_same_repeat() {
        let db = ready().await;
        let data = json!(1);
        let now = ts("2026-12-07T10:00:00Z");
        for n in 0..20 {
            let id = format!("0193a000-0000-7000-8000-0000000001{n:02}");
            db.send_parcel(
                &parcel(&id, &data, Awaits::Delivered),
                "anna",
                None,
                now,
                100,
            )
            .await
            .unwrap();
        }
        let (a, b) = tokio::join!(
            db.parcels_due(20, now, REPEAT),
            db.parcels_due(20, now, REPEAT)
        );
        let mut ids: Vec<String> = a
            .unwrap()
            .into_iter()
            .chain(b.unwrap())
            .map(|due| match due {
                Due::Whole(p) => p.id,
                Due::Probe { id, .. } => id,
            })
            .collect();
        let given = ids.len();
        ids.sort();
        ids.dedup();
        assert_eq!((given, ids.len()), (20, 20));
    }

    #[tokio::test]
    async fn a_delivery_is_stored_once_answered_by_state_and_remembered_past_its_deadline() {
        let db = ready().await;
        let data = json!({"n": 1});
        let now = ts("2026-12-07T10:00:00Z");
        let item = |id: &'static str, what: Incoming<'static>| Delivered {
            id,
            what,
            federation: "acme-us",
            sender: "prod-us",
            own: true,
            key: None,
            in_reply_to: None,
            deadline: ts("2026-12-20T00:00:00Z"),
        };
        let data: &'static serde_json::Value = Box::leak(Box::new(data));
        let cap = NonZeroU64::new(1).unwrap();
        let answers = db
            .receive_parcels(
                &[
                    item(
                        ID,
                        Incoming::Parcel {
                            depot: "orders",
                            data,
                        },
                    ),
                    item(
                        ID,
                        Incoming::Parcel {
                            depot: "orders",
                            data,
                        },
                    ),
                    item(
                        ID2,
                        Incoming::Parcel {
                            depot: "orders",
                            data,
                        },
                    ),
                    item(
                        ID2,
                        Incoming::Parcel {
                            depot: "invoices",
                            data,
                        },
                    ),
                    item("0193a000-0000-7000-8000-000000000003", Incoming::Probe),
                ],
                now,
                cap,
                SKEW,
            )
            .await
            .unwrap();
        assert_eq!(
            answers,
            vec![
                Answer::delivered(),
                Answer::delivered(),
                Answer::Full,
                Answer::NotHere(NotHere::NoDepot),
                Answer::NotHere(NotHere::Unknown),
            ]
        );
        let week = SignedDuration::from_hours(7 * 24);
        assert_eq!(age(&db, ts("2026-12-14T10:00:00Z"), week).await, (1, 0));
        let probe = db
            .receive_parcels(&[item(ID, Incoming::Probe)], now, cap, SKEW)
            .await
            .unwrap();
        assert_eq!(
            probe,
            vec![Answer::Stored(
                OutState::Expired,
                Some(Expiry::Aged),
                vec![("intake".to_owned(), CopyDone::Expired(Expiry::Aged))],
            )]
        );
        assert_eq!(age(&db, ts("2026-12-20T01:00:00Z"), week).await.1, 1);
    }

    #[tokio::test]
    async fn a_reply_is_taken_while_its_run_goes_from_its_addressee_only() {
        let db = ready().await;
        let data = json!(1);
        let now = ts("2026-12-07T10:00:00Z");
        db.send_parcel(
            &parcel(ID, &data, Awaits::Delivered),
            "task:run/a",
            None,
            now,
            10,
        )
        .await
        .unwrap();
        let reply = |id: &'static str, sender: &'static str| Delivered {
            id,
            what: Incoming::Reply {
                data: &serde_json::Value::Null,
            },
            federation: "acme-us",
            sender,
            own: false,
            key: None,
            in_reply_to: Some(ID),
            deadline: ts("2026-12-07T12:00:00Z"),
        };
        let cap = NonZeroU64::new(10).unwrap();
        let answers = db
            .receive_parcels(
                &[
                    reply(ID2, "prod-us"),
                    reply("0193a000-0000-7000-8000-000000000003", "dev"),
                ],
                now,
                cap,
                SKEW,
            )
            .await
            .unwrap();
        assert_eq!(
            answers,
            vec![
                Answer::delivered(),
                Answer::NotHere(NotHere::NotItsAddressee)
            ]
        );
        sqlx::query("UPDATE runs SET state = 'success'")
            .execute(pg(&db))
            .await
            .unwrap();
        let late = db
            .receive_parcels(
                &[reply("0193a000-0000-7000-8000-000000000004", "prod-us")],
                now,
                cap,
                SKEW,
            )
            .await
            .unwrap();
        assert_eq!(late, vec![Answer::NotHere(NotHere::NothingToAnswer)]);
        // The boxes pass closes the ended run's box.
        db.settle_parcels(3, 100, schedr_db::parcels::holds::Settling::Due)
            .await
            .unwrap();
        let week = SignedDuration::from_hours(7 * 24);
        assert_eq!(age(&db, ts("2026-12-07T12:00:00Z"), week).await.1, 1);
    }

    /// agy's review of M5.5c1: receipts taken at once by two webservers move a Parcel once and
    /// forward only, and are kept once (its row locked, the receipts' unique indexes).
    #[tokio::test]
    async fn receipts_taken_at_once_move_a_parcel_once_and_forward_only() {
        let db = ready().await;
        let data = json!(1);
        let now = ts("2026-12-07T10:00:00Z");
        db.send_parcel(&parcel(ID, &data, Awaits::Read), "anna", None, now, 10)
            .await
            .unwrap();
        // One pool, two connections: two transactions at once, as two webservers' are.
        let (read, delivered) = ([receipt(Said::Read)], [receipt(Said::Delivered)]);
        for _ in 0..10 {
            let (a, b) = tokio::join!(db.take_receipts(&read), db.take_receipts(&delivered));
            a.unwrap();
            b.unwrap();
        }
        assert_eq!(
            db.sent_parcel(ID).await.unwrap().unwrap().state,
            OutState::Read
        );
        let kept = db.parcel_receipts(ID).await.unwrap();
        let mut said: Vec<&str> = kept.iter().map(|r| r.said.as_str()).collect();
        said.sort_unstable();
        assert_eq!(said, ["delivered", "read"], "{kept:?}");
    }

    /// Decision note 107 on Postgres (its `paused` a boolean): a paused DAG's unread copy isn't
    /// counted, so the other's read makes the Parcel read; unpaused, it is partly read.
    #[tokio::test]
    async fn a_paused_dags_copy_isnt_counted() {
        let db = ready().await;
        sqlx::raw_sql(
            "INSERT INTO dags (dag_id, first_seen_at) VALUES ('nightly', now()); \
             INSERT INTO dag_triggers (dag_id, kind, paused) VALUES ('nightly', 'schedule', TRUE);",
        )
        .execute(pg(&db))
        .await
        .unwrap();
        db.set_depot_readers(
            "nightly",
            &[DepotReader {
                depot: "orders".to_owned(),
                senders: vec![SenderPattern::new("acme-us/*").unwrap()],
                read_by: ReadBy::All,
            }],
        )
        .await
        .unwrap();
        let data: &'static serde_json::Value = Box::leak(Box::new(json!(1)));
        let item = |what| Delivered {
            id: ID,
            what,
            federation: "acme-us",
            sender: "prod-us",
            own: true,
            key: None,
            in_reply_to: None,
            deadline: ts("2026-12-08T00:00:00Z"),
        };
        let now = ts("2026-12-07T10:00:00Z");
        let cap = NonZeroU64::new(10).unwrap();
        let parcel = item(Incoming::Parcel {
            depot: "orders",
            data,
        });
        db.receive_parcels(&[parcel], now, cap, SKEW).await.unwrap();
        sqlx::query("UPDATE parcel_copies SET state = 'read' WHERE dag_id = 'intake'")
            .execute(pg(&db))
            .await
            .unwrap();
        let state = |answers: Vec<Answer>| match &answers[0] {
            Answer::Stored(state, _, _) => *state,
            other => panic!("not stored: {other:?}"),
        };
        let probe = || item(Incoming::Probe);
        assert_eq!(
            state(
                db.receive_parcels(&[probe()], now, cap, SKEW)
                    .await
                    .unwrap()
            ),
            OutState::Read
        );
        sqlx::query("UPDATE dag_triggers SET paused = FALSE")
            .execute(pg(&db))
            .await
            .unwrap();
        assert_eq!(
            state(
                db.receive_parcels(&[probe()], now, cap, SKEW)
                    .await
                    .unwrap()
            ),
            OutState::PartlyRead
        );
    }
    /// Decision note 110 (agy's fifth review of M5.5c): two senders' Parcels of one ID are two,
    /// promoted, expired, cleared and forgotten apart, as the row values and keys read on
    /// Postgres.
    #[tokio::test]
    async fn two_senders_parcels_of_one_id_are_kept_apart() {
        let db = ready().await;
        let id3 = "0193a000-0000-7000-8000-000000000003";
        let id2 = "0193a000-0000-7000-8000-000000000002";
        for (id, sender, state, keep) in [
            (ID, "prod-a", "unread", "2026-12-08T00:00:00Z"),
            (ID, "prod-b", "unread", "2026-12-30T00:00:00Z"),
            (id3, "prod-b", "unread", "2026-12-30T00:00:00Z"),
            (id2, "prod-a", "waiting", "2026-12-30T00:00:00Z"),
            (id2, "prod-b", "waiting", "2026-12-30T00:00:00Z"),
        ] {
            sqlx::query(
                "INSERT INTO depot_parcels (id, depot, from_federation, from_sender, own, data, \
                 received_at, deadline, keep_until, read_by) VALUES ($1::uuid, 'orders', \
                 'acme-us', $2, FALSE, '1', '2026-12-01T09:00:00Z', $3::timestamptz, \
                 $3::timestamptz, 'all') ON CONFLICT DO NOTHING",
            )
            .bind(id)
            .bind(sender)
            .bind(keep)
            .execute(pg(&db))
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO parcel_copies (parcel_id, dag_id, depot, from_federation, \
                 from_sender, received_at, state, returns) VALUES ($1::uuid, 'intake', 'orders', \
                 'acme-us', $2, '2026-12-01T09:00:00Z', $3, 0)",
            )
            .bind(id)
            .bind(sender)
            .bind(state)
            .execute(pg(&db))
            .await
            .unwrap();
        }
        let senders = db.received_parcel_senders(ID, None).await.unwrap();
        assert_eq!(senders.len(), 2, "{senders:?}");
        // At a cap of 2, prod-a (one open) has room for one, prod-b (two open) none.
        let two = NonZeroU64::new(2).unwrap();
        assert_eq!(db.promote_waiting(two, 10).await.unwrap(), 1);
        let waiting: Vec<String> =
            sqlx::query_scalar("SELECT from_sender FROM parcel_copies WHERE state = 'waiting'")
                .fetch_all(pg(&db))
                .await
                .unwrap();
        assert_eq!(waiting, ["prod-b"]);
        // Aged out one copy at a time: each its sender's alone, its data cleared once none of
        // its copies is open.
        let before = ts("2026-12-07T00:00:00Z");
        let cleared = || async {
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM depot_parcels WHERE data IS NULL")
                .fetch_one(pg(&db))
                .await
                .unwrap()
        };
        assert_eq!(db.expire_parcels(before, 1).await.unwrap(), 1);
        assert_eq!(cleared().await, 1);
        assert_eq!(db.expire_parcels(before, 10).await.unwrap(), 4);
        assert_eq!(cleared().await, 5);
        // prod-a's ID, kept until the 8th, goes; every other stays.
        assert_eq!(
            db.forget_received_parcels(ts("2026-12-09T00:00:00Z"), 10)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            db.received_parcel_senders(ID, None).await.unwrap(),
            [("acme-us".to_owned(), "prod-b".to_owned())]
        );
    }
    /// agy's sixth review of M5.5c: a copy taken (held) while expiry waits for its row stays
    /// held: Postgres checks the update's own conditions again on the row it waited for.
    #[tokio::test]
    async fn a_copy_held_while_expiry_waits_for_it_stays_held() {
        let db = ready().await;
        sqlx::query(
            "INSERT INTO depot_parcels (id, depot, from_federation, from_sender, own, data, \
             received_at, deadline, keep_until, read_by) VALUES ($1::uuid, 'orders', 'acme-us', \
             'prod-us', FALSE, '1', '2026-12-01T09:00:00Z', '2026-12-30T00:00:00Z', \
             '2026-12-30T00:00:00Z', 'all')",
        )
        .bind(ID)
        .execute(pg(&db))
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO parcel_copies (parcel_id, dag_id, depot, from_federation, from_sender, \
             received_at, state, returns) VALUES ($1::uuid, 'intake', 'orders', 'acme-us', \
             'prod-us', '2026-12-01T09:00:00Z', 'unread', 0)",
        )
        .bind(ID)
        .execute(pg(&db))
        .await
        .unwrap();
        // A run takes it, its transaction still open while expiry starts.
        let mut taking = pg(&db).begin().await.unwrap();
        sqlx::query(
            "UPDATE parcel_copies SET state = 'held', held_by = $1::uuid, held_run = $1::uuid",
        )
        .bind(RUN)
        .execute(&mut *taking)
        .await
        .unwrap();
        let expiring = {
            let db = db.clone();
            tokio::spawn(async move { db.expire_parcels(ts("2026-12-07T00:00:00Z"), 10).await })
        };
        // Expiry has read the copy as unread and waits for its row.
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(!expiring.is_finished());
        taking.commit().await.unwrap();
        assert_eq!(expiring.await.unwrap().unwrap(), 0);
        let (state, data): (String, Option<String>) = sqlx::query_as(
            "SELECT c.state, p.data::text FROM parcel_copies c JOIN depot_parcels p \
             ON p.id = c.parcel_id",
        )
        .fetch_one(pg(&db))
        .await
        .unwrap();
        assert_eq!((state.as_str(), data.is_some()), ("held", true));
    }
    /// M5.5d (`parcels/depots/held`): taking on Postgres, its parameters typed: the oldest
    /// copy held, the same again, none for another holder, a key's alone.
    #[tokio::test]
    async fn a_reader_takes_and_holds_on_postgres() {
        use schedr_db::parcels::holds::{Source, Take};
        let db = ready().await;
        let data: &'static serde_json::Value = Box::leak(Box::new(json!({"n": 1})));
        let now = ts("2026-12-07T10:00:00Z");
        for (id, key) in [(ID, "o-1"), ("0193a000-0000-7000-8000-000000000002", "o-2")] {
            let item = Delivered {
                id,
                what: Incoming::Parcel {
                    depot: "orders",
                    data,
                },
                federation: "acme-us",
                sender: "prod-us",
                own: false,
                key: Some(key),
                in_reply_to: None,
                deadline: ts("2026-12-08T00:00:00Z"),
            };
            db.receive_parcels(&[item], now, NonZeroU64::new(10).unwrap(), SKEW)
                .await
                .unwrap();
        }
        let senders = [SenderPattern::new("acme-us/*").unwrap()];
        let take = Take {
            dag_id: "intake",
            source: Source::Depot("orders"),
            senders: &senders,
            key: None,
            in_reply_to: None,
            most: 1,
            settled_by: None,
            after: None,
        };
        let step = "0193a000-0000-7000-8000-0000000000b1";
        let taken = db.take_parcels(step, &take).await.unwrap();
        assert_eq!(taken.len(), 1);
        assert_eq!(taken[0].id, ID);
        assert_eq!(db.take_parcels(step, &take).await.unwrap(), taken);
        let other = "0193a000-0000-7000-8000-0000000000b2";
        let by_key = Take {
            key: Some("o-2"),
            ..take
        };
        let second = db.take_parcels(other, &by_key).await.unwrap();
        assert_eq!(second[0].key.as_deref(), Some("o-2"));
        let replies = Take {
            source: Source::Replies(ID),
            ..take
        };
        assert_eq!(
            db.take_parcels("0193a000-0000-7000-8000-0000000000b3", &replies)
                .await
                .unwrap(),
            []
        );
    }
    /// M5.5d: settling on Postgres: a copy held by a run is read once the run succeeded.
    #[tokio::test]
    async fn a_held_copy_is_read_once_its_run_succeeded_on_postgres() {
        use schedr_db::parcels::holds::{Settled, Source, Take};
        let db = ready().await;
        let data: &'static serde_json::Value = Box::leak(Box::new(json!(1)));
        let item = Delivered {
            id: ID,
            what: Incoming::Parcel {
                depot: "orders",
                data,
            },
            federation: "acme-us",
            sender: "prod-us",
            own: false,
            key: None,
            in_reply_to: None,
            deadline: ts("2026-12-08T00:00:00Z"),
        };
        db.receive_parcels(
            &[item],
            ts("2026-12-07T10:00:00Z"),
            NonZeroU64::new(10).unwrap(),
            SKEW,
        )
        .await
        .unwrap();
        let run = "0193a000-0000-7000-8000-0000000000aa";
        let take = Take {
            dag_id: "intake",
            source: Source::Depot("orders"),
            senders: &ANY,
            key: None,
            in_reply_to: None,
            most: 1,
            settled_by: None,
            after: None,
        };
        assert_eq!(db.take_parcels(run, &take).await.unwrap().len(), 1);
        assert_eq!(
            db.settle_parcels(3, 100, schedr_db::parcels::holds::Settling::Due)
                .await
                .unwrap(),
            Settled::default()
        );
        sqlx::query("UPDATE runs SET state = 'success' WHERE id = $1::uuid")
            .bind(run)
            .execute(pg(&db))
            .await
            .unwrap();
        assert_eq!(
            db.settle_parcels(3, 100, schedr_db::parcels::holds::Settling::Due)
                .await
                .unwrap()
                .read,
            1
        );
    }
    /// agy's second review of M5.5d2: a reader's senders and its cursor in its statement on
    /// Postgres: two senders' Parcels of one ID, the second reached past a cursor on the first,
    /// a sender the reader doesn't take left out.
    #[tokio::test]
    async fn a_readers_senders_and_cursor_select_on_postgres() {
        use schedr_db::parcels::holds::{After, Source, Take};
        let db = ready().await;
        let data: &'static serde_json::Value = Box::leak(Box::new(json!(1)));
        let at = ts("2026-12-07T10:00:00Z");
        for sender in ["prod-a", "prod-b", "dev-x"] {
            let item = Delivered {
                id: ID,
                what: Incoming::Parcel {
                    depot: "orders",
                    data,
                },
                federation: "acme-us",
                sender,
                own: false,
                key: None,
                in_reply_to: None,
                deadline: ts("2026-12-08T00:00:00Z"),
            };
            db.receive_parcels(&[item], at, NonZeroU64::new(10).unwrap(), SKEW)
                .await
                .unwrap();
        }
        let senders = [
            SenderPattern::new("acme-us/prod-a").unwrap(),
            SenderPattern::new("*/prod-b").unwrap(),
        ];
        let take = Take {
            dag_id: "intake",
            source: Source::Depot("orders"),
            senders: &senders,
            key: None,
            in_reply_to: None,
            most: 5,
            settled_by: None,
            after: None,
        };
        let names = |found: Vec<schedr_db::parcels::holds::TakenParcel>| {
            found.into_iter().map(|p| p.sender).collect::<Vec<_>>()
        };
        assert_eq!(
            names(db.unread_parcels(&take).await.unwrap()),
            ["prod-a", "prod-b"]
        );
        let after = After {
            at,
            id: ID,
            federation: "acme-us",
            sender: "prod-a",
        };
        let rest = db
            .unread_parcels(&Take {
                after: Some(after),
                ..take
            })
            .await
            .unwrap();
        assert_eq!(names(rest), ["prod-b"]);
    }
    /// agy's fourth review of M5.5d2: a Parcel delivered again (its first answer lost) wakes its
    /// stored depot's readers once committed, whatever the repeat says, while a copy is unread;
    /// once read, a repeat wakes nothing.
    #[tokio::test]
    async fn a_repeated_parcel_wakes_its_stored_depot_while_unread() {
        let db = ready().await;
        let data: &'static serde_json::Value = Box::leak(Box::new(json!(1)));
        let item = |depot: &'static str| Delivered {
            id: ID,
            what: Incoming::Parcel { depot, data },
            federation: "acme-us",
            sender: "prod-us",
            own: false,
            key: None,
            in_reply_to: None,
            deadline: ts("2026-12-08T00:00:00Z"),
        };
        let at = ts("2026-12-07T10:00:00Z");
        let receive = async |depot| {
            db.receive_parcels(&[item(depot)], at, NonZeroU64::new(10).unwrap(), SKEW)
                .await
                .unwrap()
        };
        receive("orders").await;
        let step = "0193a000-0000-7000-8000-00000000e001";
        sqlx::query(
            "INSERT INTO task_instances (id, run_id, task_id, map_index, state, try_number, \
             updated_at) VALUES ($1::uuid, $2::uuid, 'wait', -1, 'queued', 0, now())",
        )
        .bind(step)
        .bind(RUN)
        .execute(pg(&db))
        .await
        .unwrap();
        let parked = async || {
            db.park_wait(
                step,
                ts("2026-12-09T00:00:00Z"),
                (None, Some("@depot:orders")),
            )
            .await
            .unwrap();
        };
        let still_parked = async || -> bool {
            sqlx::query_scalar("SELECT look_at IS NOT NULL FROM task_instances WHERE id = $1::uuid")
                .bind(step)
                .fetch_one(pg(&db))
                .await
                .unwrap()
        };
        parked().await;
        receive("billing").await;
        assert!(
            !still_parked().await,
            "the repeat woke not its stored depot"
        );
        sqlx::query("UPDATE parcel_copies SET state = 'read'")
            .execute(pg(&db))
            .await
            .unwrap();
        parked().await;
        receive("orders").await;
        assert!(
            still_parked().await,
            "a read Parcel's repeat woke its depot"
        );
    }
    /// B332, decision notes 117 and 120: settling on Postgres: an open run that ended is read
    /// by a round; a copy its `settled_by` step settled waits while its run still goes.
    #[tokio::test]
    async fn settling_reads_only_ended_runs_on_postgres() {
        use schedr_db::parcels::holds::{Source, Take};
        let db = ready().await;
        let data: &'static serde_json::Value = Box::leak(Box::new(json!(1)));
        for id in [ID, ID2] {
            let item = Delivered {
                id,
                what: Incoming::Parcel {
                    depot: "orders",
                    data,
                },
                federation: "acme-us",
                sender: "prod-us",
                own: false,
                key: None,
                in_reply_to: None,
                deadline: ts("2026-12-08T00:00:00Z"),
            };
            db.receive_parcels(
                &[item],
                ts("2026-12-07T10:00:00Z"),
                NonZeroU64::new(10).unwrap(),
                SKEW,
            )
            .await
            .unwrap();
        }
        let take = |settled_by| Take {
            dag_id: "intake",
            source: Source::Depot("orders"),
            senders: &ANY,
            key: None,
            in_reply_to: None,
            most: 1,
            settled_by,
            after: None,
        };
        // The fixture's run holds one, settled by its step `store`.
        assert_eq!(
            db.take_parcels(RUN, &take(Some("store")))
                .await
                .unwrap()
                .len(),
            1
        );
        sqlx::query(
            "INSERT INTO task_instances (id, run_id, task_id, map_index, state, try_number, \
             updated_at) VALUES ('0193a000-0000-7000-8000-00000000d0f1', $1::uuid, 'store', -1, \
             'success', 1, now())",
        )
        .bind(RUN)
        .execute(pg(&db))
        .await
        .unwrap();
        // Decision note 120: its step succeeded, the run still goes: nothing settles yet.
        assert_eq!(
            db.settle_parcels(3, 100, schedr_db::parcels::holds::Settling::Due)
                .await
                .unwrap()
                .read,
            0,
            "its run still goes"
        );
        // Another run holds the other and ends since.
        let other = "0193a000-0000-7000-8000-0000000000ab";
        sqlx::query(
            "INSERT INTO runs (id, dag_id, dag_version_id, kind, state, planned_for, since, \
             triggered_at, triggered_by) VALUES ($1::uuid, 'intake', \
             '0193a000-0000-7000-8000-0000000000f2', 'manual', 'running', now(), now(), now(), \
             'anna')",
        )
        .bind(other)
        .execute(pg(&db))
        .await
        .unwrap();
        assert_eq!(db.take_parcels(other, &take(None)).await.unwrap().len(), 1);
        sqlx::query(
            "UPDATE runs SET state = 'success', ended_at = '2026-12-07T12:00:10Z' \
             WHERE id = $1::uuid",
        )
        .bind(other)
        .execute(pg(&db))
        .await
        .unwrap();
        assert_eq!(
            db.settle_parcels(3, 100, schedr_db::parcels::holds::Settling::Due)
                .await
                .unwrap()
                .read,
            1,
            "ended since"
        );
    }

    /// agy's ninth to twelfth reviews of M5.5d2, decision note 117 (the user's master-only
    /// marks): a delivery of a reply takes no lock on the run it answers, so it neither waits
    /// for a round's settling holding the run nor deadlocks with the master locking a run and
    /// its task instances in either order; the reply's box closes through the run written on
    /// the reply once the run ended, by the boxes pass.
    #[tokio::test]
    async fn a_reply_takes_no_lock_on_its_run() {
        let db = ready().await;
        let data = json!(1);
        let now = ts("2026-12-07T10:00:00Z");
        let mut sent = parcel(ID, &data, Awaits::Delivered);
        sent.run_id = Some(RUN);
        db.send_parcel(&sent, "task:run/a", None, now, 10)
            .await
            .unwrap();
        // The master holding the run (a round's pick), not committed yet.
        let mut round = pg(&db).begin().await.unwrap();
        sqlx::query("SELECT 1 FROM runs WHERE id = $1::uuid FOR UPDATE")
            .bind(RUN)
            .execute(&mut *round)
            .await
            .unwrap();
        let reply_data = json!("seen");
        let reply = Delivered {
            id: ID2,
            what: Incoming::Reply { data: &reply_data },
            federation: "acme-us",
            sender: "prod-us",
            own: false,
            key: None,
            in_reply_to: Some(ID),
            deadline: ts("2026-12-08T00:00:00Z"),
        };
        let answers = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            db.receive_parcels(&[reply], now, NonZeroU64::new(10).unwrap(), SKEW),
        )
        .await
        .expect("the delivery waited on the run")
        .unwrap();
        assert_eq!(answers, vec![Answer::delivered()]);
        sqlx::query("UPDATE runs SET state = 'success', ended_at = now() WHERE id = $1::uuid")
            .bind(RUN)
            .execute(&mut *round)
            .await
            .unwrap();
        round.commit().await.unwrap();
        let closed = db
            .settle_parcels(3, 100, schedr_db::parcels::holds::Settling::Due)
            .await
            .unwrap();
        assert_eq!(closed.expired, 1, "its box closed once its run ended");
    }
}
