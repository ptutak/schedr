//! Tests of reaching the database and waiting for its schema.

use pretty_assertions::assert_eq;

use super::*;

#[tokio::test]
async fn a_role_needs_a_database_url() {
    assert!(matches!(
        connect_database(&config(), "master").await,
        Err(AppError::NoDatabase)
    ));
    let tmp = TempDir::new().unwrap();
    let mut config = config();
    config.database.url = Some(format!(
        "sqlite://{}",
        tmp.path().join("schedr.db").display()
    ));
    // Whatever its schema: the roles decide what to do with one not migrated.
    let db = connect_database(&config, "webserver").await.unwrap();
    assert_eq!(db.backend(), Backend::Sqlite);
}

#[tokio::test]
async fn a_webserver_waits_for_its_schema_to_be_migrated() {
    let tmp = TempDir::new().unwrap();
    let url = format!("sqlite://{}", tmp.path().join("schedr.db").display());
    let db = Database::connect(&url).await.unwrap();
    let waiting = tokio::spawn({
        let db = db.clone();
        async move { wait_for_schema(&db, ("webserver", "memory"), Duration::from_millis(10)).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !waiting.is_finished(),
        "a schema not migrated is waited for"
    );
    db.migrate().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .expect("done once migrated")
        .unwrap()
        .unwrap();
}

/// B236: an earlier schedr's schema is no migration away: the webserver stops, saying so.
#[tokio::test]
async fn a_webserver_stops_on_an_earlier_schedrs_schema() {
    let tmp = TempDir::new().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        tmp.path().join("schedr.db").display()
    );
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
    sqlx::raw_sql("UPDATE _sqlx_migrations SET checksum = x'00'")
        .execute(&pool)
        .await
        .unwrap();
    let waited = tokio::time::timeout(
        Duration::from_secs(5),
        wait_for_schema(&db, ("webserver", "memory"), Duration::from_millis(10)),
    )
    .await
    .expect("not waited for");
    let error = waited.unwrap_err().to_string();
    assert!(error.contains("needs a fresh database"), "{error}");
}

/// The review of M5.1q: a shutdown ends the wait for the database even while a try hangs
/// (a schema read on a connection gone quiet), and one asked for before starts no try.
#[tokio::test(start_paused = true)]
async fn a_shutdown_ends_the_wait_for_the_database_even_mid_try() {
    let (stop, stopped) = watch::channel(0_u32);
    let hanging = tokio::spawn(once_reached(
        ("master", "sqlite::memory:"),
        Duration::from_secs(5),
        stopped.clone(),
        std::future::pending::<Result<(), AppError>>,
    ));
    tokio::time::sleep(Duration::from_secs(1)).await;
    stop.send_replace(1);
    let ended = tokio::time::timeout(Duration::from_secs(1), hanging)
        .await
        .expect("the hanging try was cut by the shutdown")
        .unwrap();
    assert!(matches!(ended, Ok(None)), "{ended:?}");
    let tried = std::sync::atomic::AtomicBool::new(false);
    let ended = once_reached(
        ("master", "sqlite::memory:"),
        Duration::from_secs(5),
        stopped,
        || {
            tried.store(true, std::sync::atomic::Ordering::Relaxed);
            async { Ok::<_, AppError>(()) }
        },
    )
    .await;
    assert!(matches!(ended, Ok(None)), "{ended:?}");
    assert!(
        !tried.load(std::sync::atomic::Ordering::Relaxed),
        "a try after the shutdown"
    );
}

/// The review of M5.1q: a schema read failing for a reason that won't pass (here a migrations
/// table that isn't schedr's) stops the webserver, as a wrong setting does at connecting.
#[tokio::test]
async fn a_webserver_stops_on_a_schema_read_that_wont_work() {
    let tmp = TempDir::new().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        tmp.path().join("schedr.db").display()
    );
    let db = Database::connect(&url).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
    sqlx::raw_sql("CREATE TABLE _sqlx_migrations (other TEXT)")
        .execute(&pool)
        .await
        .unwrap();
    let waited = tokio::time::timeout(
        Duration::from_secs(5),
        wait_for_schema(&db, ("webserver", "memory"), Duration::from_millis(10)),
    )
    .await
    .expect("stopped, not waiting");
    assert!(matches!(waited, Err(AppError::Db(_))), "{waited:?}");
}
