use std::time::Duration;

use pretty_assertions::assert_eq;

use sqlx::AssertSqlSafe;

use super::*;

const MEMORY: &str = "sqlite::memory:";

async fn migrated() -> Database {
    let db = Database::connect(MEMORY).await.unwrap();
    db.migrate().await.unwrap();
    db
}

fn pool(db: &Database) -> &SqlitePool {
    match db.pool() {
        crate::database::Pool::Sqlite(pool) => pool,
        crate::database::Pool::Postgres(_) => panic!("expected SQLite"),
    }
}

/// Runs test SQL; the statements are fixed strings written in this file, so they are safe.
async fn execute(db: &Database, sql: &str) -> Result<(), sqlx::Error> {
    sqlx::query(AssertSqlSafe(sql.to_owned()))
        .execute(pool(db))
        .await
        .map(|_| ())
}

/// Inserts a DAG, a parse result and a DAG version, so runs can reference them.
async fn insert_dag(db: &Database) {
    execute(
        db,
        "INSERT INTO dags (dag_id, first_seen_at) VALUES ('sync', '2026-10-21T00:00:00Z')",
    )
    .await
    .unwrap();
    execute(
        db,
        "INSERT INTO parse_results (id, root, content_hash, schedr_version, worker_id, parsed_at) \
         VALUES ('p1', 'etl', 'h1', '0.1', 'w1', '2026-10-21T00:00:00Z')",
    )
    .await
    .unwrap();
    execute(
        db,
        "INSERT INTO dag_versions (id, dag_id, parse_result_id, dag_json, created_at) \
         VALUES ('v1', 'sync', 'p1', '{}', '2026-10-21T00:00:00Z')",
    )
    .await
    .unwrap();
}

fn run_sql(id: &str, kind: &str, planned_for: &str) -> String {
    format!(
        "INSERT INTO runs (id, dag_id, dag_version_id, kind, state, planned_for, since, \
         triggered_at, triggered_by) VALUES ('{id}', 'sync', 'v1', '{kind}', 'queued', \
         '{planned_for}', '2026-10-20T03:00:00Z', '2026-10-21T03:00:00Z', 'scheduler')"
    )
}

#[tokio::test]
async fn connects_to_sqlite_and_reports_the_backend() {
    let db = Database::connect(MEMORY).await.unwrap();
    assert_eq!(db.backend(), Backend::Sqlite);
}

#[tokio::test]
async fn waiting_for_a_connection_is_limited_by_the_query_timeout() {
    // In memory there is one connection: hold it, and the next query can't get one.
    let db = Database::connect_with_timeout(MEMORY, Duration::from_millis(100))
        .await
        .unwrap();
    let crate::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("expected SQLite")
    };
    let _held = pool.acquire().await.unwrap();
    let started = std::time::Instant::now();
    let error = db.state_counts().await.unwrap_err();
    // The pool's wait and schedr's own limit are both the query timeout: either may end it
    // first (under load, schedr's; it failed then when only the pool's was accepted).
    assert!(
        matches!(error, DbError::Sqlx(_) | DbError::QueryTimeout(_)),
        "{error:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(DEFAULT_QUERY_TIMEOUT, Duration::from_secs(10));
}

#[tokio::test]
async fn rejects_unsupported_urls() {
    let err = Database::connect("mysql://u:pw@h/db").await.unwrap_err();
    assert!(matches!(err, DbError::UnsupportedUrl(_)), "{err:?}");
    assert!(!err.to_string().contains("pw"), "{err}");
}

#[tokio::test]
async fn rejects_malformed_sqlite_urls() {
    let err = Database::connect("sqlite:?mode=bogus").await.unwrap_err();
    assert!(matches!(err, DbError::Sqlx(_)), "{err:?}");
}

#[tokio::test]
async fn a_new_database_is_uninitialized_and_not_usable() {
    let db = Database::connect(MEMORY).await.unwrap();
    assert_eq!(db.applied_migrations().await.unwrap(), Vec::<i64>::new());
    let status = db.schema_status().await.unwrap();
    assert_eq!(status, SchemaStatus::Uninitialized);
    assert!(!status.is_usable());
}

#[tokio::test]
async fn migrate_brings_the_schema_up_to_date_and_is_idempotent() {
    let db = migrated().await;
    assert_eq!(
        db.applied_migrations().await.unwrap(),
        Backend::Sqlite.migration_versions()
    );
    assert_eq!(db.schema_status().await.unwrap(), SchemaStatus::UpToDate);
    db.migrate().await.unwrap();
    assert_eq!(db.schema_status().await.unwrap(), SchemaStatus::UpToDate);
}

#[tokio::test]
async fn a_schema_migrated_by_a_newer_schedr_is_still_usable() {
    let db = migrated().await;
    execute(
        &db,
        "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time) \
         VALUES (9999, 'future', TRUE, x'00', 0)",
    )
    .await
    .unwrap();
    let status = db.schema_status().await.unwrap();
    assert!(status.is_usable());
    assert_eq!(
        status,
        SchemaStatus::Newer {
            unknown: vec![9999]
        }
    );
}

#[tokio::test]
async fn a_schema_whose_applied_migration_differs_is_modified_and_not_usable() {
    let db = migrated().await;
    let first = Backend::Sqlite.migration_versions()[0];
    execute(
        &db,
        &format!("UPDATE _sqlx_migrations SET checksum = x'00' WHERE version = {first}"),
    )
    .await
    .unwrap();
    let status = db.schema_status().await.unwrap();
    assert_eq!(
        status,
        SchemaStatus::Modified {
            changed: vec![first]
        }
    );
    assert!(!status.is_usable());
    assert!(db.migrate().await.is_err(), "migrate must refuse it too");
}

#[tokio::test]
async fn migrating_a_database_with_unknown_migrations_fails() {
    let db = migrated().await;
    execute(
        &db,
        "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time) \
         VALUES (9999, 'future', TRUE, x'00', 0)",
    )
    .await
    .unwrap();
    let err = db.migrate().await.unwrap_err();
    assert!(matches!(err, DbError::Migrate(_)), "{err:?}");
    assert!(err.to_string().starts_with("migration failed: "), "{err}");
}

#[tokio::test]
async fn foreign_keys_are_enforced() {
    let db = migrated().await;
    let err = execute(&db, &run_sql("r1", "manual", "2026-10-21T03:00:00Z"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("FOREIGN KEY"), "{err}");
}

#[tokio::test]
async fn new_triggers_are_paused_by_default() {
    let db = migrated().await;
    insert_dag(&db).await;
    sqlx::query("INSERT INTO dag_triggers (dag_id, kind) VALUES ('sync', 'schedule')")
        .execute(pool(&db))
        .await
        .unwrap();
    let paused: i64 = sqlx::query_scalar("SELECT paused FROM dag_triggers WHERE dag_id = 'sync'")
        .fetch_one(pool(&db))
        .await
        .unwrap();
    assert_eq!(paused, 1);
}

#[tokio::test]
async fn a_scheduled_run_can_exist_only_once_per_planned_for() {
    let db = migrated().await;
    insert_dag(&db).await;
    execute(&db, &run_sql("r1", "scheduled", "2026-10-21T03:00:00Z"))
        .await
        .unwrap();
    let err = execute(&db, &run_sql("r2", "scheduled", "2026-10-21T03:00:00Z"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("UNIQUE"), "{err}");
    // Manual runs for the same time are allowed, any number of them.
    execute(&db, &run_sql("r3", "manual", "2026-10-21T03:00:00Z"))
        .await
        .unwrap();
    execute(&db, &run_sql("r4", "manual", "2026-10-21T03:00:00Z"))
        .await
        .unwrap();
}

#[tokio::test]
async fn states_outside_the_model_are_rejected() {
    let db = migrated().await;
    insert_dag(&db).await;
    let err = execute(&db, &run_sql("r1", "sometimes", "2026-10-21T03:00:00Z"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("CHECK"), "{err}");
    execute(&db, &run_sql("r2", "manual", "2026-10-21T03:00:00Z"))
        .await
        .unwrap();
    let err = execute(
        &db,
        "INSERT INTO task_instances (id, run_id, task_id, state, updated_at) \
         VALUES ('t1', 'r2', 'extract', 'paused', '2026-10-21T03:00:00Z')",
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("CHECK"), "{err}");
}

#[tokio::test]
async fn task_instances_are_unique_per_run_task_and_map_index() {
    let db = migrated().await;
    insert_dag(&db).await;
    execute(&db, &run_sql("r1", "manual", "2026-10-21T03:00:00Z"))
        .await
        .unwrap();
    let insert = |id: &str, map_index: i64| {
        format!(
            "INSERT INTO task_instances (id, run_id, task_id, map_index, state, updated_at) \
             VALUES ('{id}', 'r1', 'process', {map_index}, 'scheduled', '2026-10-21T03:00:00Z')"
        )
    };
    execute(&db, &insert("t1", -1)).await.unwrap();
    execute(&db, &insert("t2", 0)).await.unwrap();
    let err = execute(&db, &insert("t3", 0)).await.unwrap_err();
    assert!(err.to_string().contains("UNIQUE"), "{err}");
}

#[tokio::test]
async fn deleting_a_run_deletes_its_task_instances_attempts_and_outputs() {
    let db = migrated().await;
    insert_dag(&db).await;
    execute(&db, &run_sql("r1", "manual", "2026-10-21T03:00:00Z"))
        .await
        .unwrap();
    execute(
        &db,
        "INSERT INTO task_instances (id, run_id, task_id, state, updated_at) \
         VALUES ('t1', 'r1', 'extract', 'success', '2026-10-21T03:00:00Z')",
    )
    .await
    .unwrap();
    execute(
        &db,
        "INSERT INTO attempts (id, task_instance_id, try_number, status, assigned_at) \
         VALUES ('a1', 't1', 1, 'success', '2026-10-21T03:00:00Z')",
    )
    .await
    .unwrap();
    execute(
        &db,
        "INSERT INTO outputs (task_instance_id, outcome, value, size_bytes) \
         VALUES ('t1', 'SUCCESS', '42', 2)",
    )
    .await
    .unwrap();
    execute(&db, "DELETE FROM runs WHERE id = 'r1'")
        .await
        .unwrap();
    for table in ["task_instances", "attempts", "outputs"] {
        let count: i64 = sqlx::query_scalar(AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
            .fetch_one(pool(&db))
            .await
            .unwrap();
        assert_eq!(count, 0, "{table}");
    }
}

#[tokio::test]
async fn commands_start_pending() {
    let db = migrated().await;
    execute(
        &db,
        "INSERT INTO commands (id, kind, payload, requested_by, requested_at) \
         VALUES ('c1', 'pause', '{}', 'anna', '2026-10-21T03:00:00Z')",
    )
    .await
    .unwrap();
    let status: String = sqlx::query_scalar("SELECT status FROM commands WHERE id = 'c1'")
        .fetch_one(pool(&db))
        .await
        .unwrap();
    assert_eq!(status, "pending");
}

#[test]
fn errors_from_sqlx_are_wrapped_with_context() {
    let err = DbError::from(sqlx::Error::RowNotFound);
    assert!(err.to_string().starts_with("database error: "), "{err}");
}

#[test]
fn a_failed_start_is_a_database_error_unless_the_fence_refused_it() {
    // The fence's refusal (SR001) is read on Postgres: tests/postgres/fencing.rs.
    assert!(matches!(
        DbError::from_begin(sqlx::Error::PoolTimedOut),
        DbError::Sqlx(sqlx::Error::PoolTimedOut)
    ));
}

#[tokio::test]
async fn a_dag_version_is_read_and_parsed_once() {
    let db = migrated().await;
    insert_dag(&db).await;
    execute(
        &db,
        r#"UPDATE dag_versions SET dag_json = '{"produced_by": "1.0", "id": "sync",
            "location": {"root": "etl", "path": "a.py"}, "trigger": {"kind": "none"},
            "initial_since": null, "max_active_runs": 1, "tasks": [], "edges": []}'"#,
    )
    .await
    .unwrap();
    let version = "v1";
    let first = db.dag_version(version).await.unwrap();
    assert_eq!(first.id.as_str(), "sync");
    // A clone (the master's components each hold one) shares the cache.
    let again = db.clone().dag_version(version).await.unwrap();
    assert!(Arc::ptr_eq(&first, &again));
    let missing = db.dag_version("0190a3e5-0000-7000-8000-000000000000").await;
    assert!(
        matches!(missing, Err(DbError::InvalidData { .. })),
        "{missing:?}"
    );
}

#[test]
fn a_commit_refused_is_a_rollback_and_one_cut_off_is_unknown() {
    let timed_out = DbError::QueryTimeout(Duration::from_secs(10));
    assert!(matches!(
        DbError::from_commit(timed_out),
        DbError::CommitUnknown
    ));
    let lost = DbError::Sqlx(sqlx::Error::Io(std::io::Error::other("connection reset")));
    assert!(matches!(DbError::from_commit(lost), DbError::CommitUnknown));
    let refused = DbError::Sqlx(sqlx::Error::Protocol("x".to_owned()));
    // A protocol error mid-commit: the connection's state is unknown, so the commit's too.
    assert!(matches!(
        DbError::from_commit(refused),
        DbError::CommitUnknown
    ));
}

#[tokio::test]
async fn a_commit_the_database_refuses_stays_its_error() {
    let db = migrated().await;
    let refused = execute(&db, "INSERT INTO no_such_table VALUES (1)")
        .await
        .unwrap_err();
    let refused = DbError::from_commit(DbError::Sqlx(refused));
    assert!(
        matches!(refused, DbError::Sqlx(sqlx::Error::Database(_))),
        "{refused:?}"
    );
}

#[test]
fn an_unexpected_notification_names_its_probable_cause() {
    // B16: through a pooler in transaction mode, a master's `LISTEN` sent notifications into
    // other clients' queries; the error alone didn't say why.
    let notified = DbError::Sqlx(sqlx::Error::Protocol(
        "execute: unexpected message: NotificationResponse".to_owned(),
    ));
    assert!(
        notified
            .to_string()
            .contains("probably a connection pooler in transaction mode"),
        "{notified}"
    );
    let other = DbError::Sqlx(sqlx::Error::PoolTimedOut);
    assert!(!other.to_string().contains("pooler"), "{other}");
}

/// B206's review: `Debug` of a database hides its notifications URL's password.
#[tokio::test]
async fn debug_hides_the_notifications_urls_password() {
    let db = Database::connect("sqlite::memory:")
        .await
        .unwrap()
        .with_notifications(true, Some("postgres://u:debug_s3cret@db/s".to_owned()));
    let shown = format!("{db:?}");
    assert!(!shown.contains("debug_s3cret"), "{shown}");
    assert!(shown.contains("postgres://u:***@db/s"), "{shown}");
}

#[tokio::test]
async fn a_database_not_reachable_for_now_is_transient_a_wrong_setting_isnt() {
    // The user, 2026-11-15 (after B247): a role starting waits for the first, exits on the
    // second.
    for transient in [
        DbError::QueryTimeout(Duration::from_secs(1)),
        DbError::Sqlx(sqlx::Error::PoolTimedOut),
        DbError::Sqlx(sqlx::Error::PoolClosed),
        DbError::Sqlx(sqlx::Error::Io(std::io::Error::from(
            std::io::ErrorKind::ConnectionRefused,
        ))),
    ] {
        assert!(transient.is_transient(), "{transient}");
    }
    // Nothing listens on port 1: refused, transient.
    let refused = Database::connect_with_timeout(
        "postgres://schedr:schedr@127.0.0.1:1/schedr",
        Duration::from_secs(2),
    )
    .await
    .unwrap_err();
    assert!(refused.is_transient(), "{refused}");
    for lasting in [
        DbError::Sqlx(sqlx::Error::Configuration("bad url".into())),
        DbError::InvalidData {
            what: "runs.state",
            reason: "x".to_owned(),
        },
        DbError::NotLeading,
    ] {
        assert!(!lasting.is_transient(), "{lasting}");
    }
    // A URL not naming a database schedr knows.
    let unsupported = Database::connect("mysql://localhost/schedr")
        .await
        .unwrap_err();
    assert!(!unsupported.is_transient(), "{unsupported}");
}

#[tokio::test]
async fn a_sqlite_file_is_in_wal_mode_a_memory_one_is_not() {
    // B266 (the user's choice, 2026-11-19): a writer appends to `-wal`, readers go on reading.
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("schedr.db").display());
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(pool(&db))
        .await
        .unwrap();
    assert_eq!(mode, "wal");
    // In memory: no WAL (none to have).
    let memory = Database::connect(MEMORY).await.unwrap();
    let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(pool(&memory))
        .await
        .unwrap();
    assert_eq!(mode, "memory");
}

/// B320: a request waits for a connection longer than one query limit, so one queued behind
/// writes holding theirs (up to two limits) gets one rather than failing; the query limit stays
/// what was set.
#[tokio::test]
async fn a_request_waits_for_a_connection_longer_than_one_query_limit() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("db.sqlite").display());
    let db = Database::connect_with_timeout(&url, Duration::from_millis(400))
        .await
        .unwrap();
    assert_eq!(db.query_timeout(), Duration::from_millis(400));
    let pool = pool(&db).clone();
    let mut held = Vec::new();
    for _ in 0..pool.options().get_max_connections() {
        held.push(pool.acquire().await.unwrap());
    }
    // Every connection taken for a limit and a half, then given back.
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(600)).await;
        drop(held);
    });
    let began = std::time::Instant::now();
    let waited = pool.acquire().await;
    assert!(
        waited.is_ok(),
        "no connection after {:?}: {:?}",
        began.elapsed(),
        waited.err()
    );
    release.await.unwrap();
}

/// B322: a read waits for a connection as long as the pool does (B320's two limits), its own
/// work alone under the query limit: one queued behind writes holding theirs gets one rather
/// than failing.
#[tokio::test]
async fn a_read_waits_for_a_connection_longer_than_one_query_limit() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("db.sqlite").display());
    let db = Database::connect_with_timeout(&url, Duration::from_secs(1))
        .await
        .unwrap();
    db.migrate().await.unwrap();
    let pool = pool(&db).clone();
    let mut held = Vec::new();
    for _ in 0..pool.options().get_max_connections() {
        held.push(pool.acquire().await.unwrap());
    }
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        drop(held);
    });
    let began = std::time::Instant::now();
    let read = db.command("01a24be0-29f0-758d-b302-55b852809664").await;
    assert!(
        matches!(read, Ok(None)),
        "after {:?}: {read:?}",
        began.elapsed()
    );
    release.await.unwrap();
}
