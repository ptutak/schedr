//! Tests of the lease held to migrate.

use super::*;

#[tokio::test]
async fn migrate_fails_when_the_switch_cant_be_applied_to_an_up_to_date_schema() {
    let tmp = TempDir::new().unwrap();
    let url = format!("sqlite://{}", tmp.path().join("schedr.db").display());
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    // The switch's row gone: applying it fails.
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("a SQLite file")
    };
    sqlx::query("DELETE FROM changes_switch")
        .execute(pool)
        .await
        .unwrap();
    let (_stop, stopped) = watch::channel(0);
    let period = Duration::from_secs(30);
    let leading = lead(
        &db,
        &url,
        (period, true, false),
        (stopped, SCHEMA_RETRY),
        ("master", new_master_id()),
    )
    .await
    .unwrap()
    .expect("not stopped");
    assert!(
        leading.await.is_err(),
        "a master led on a switch not applied"
    );
    // The lease was given back: another takes it at once.
    let other = tokio::time::timeout(
        Duration::from_secs(5),
        take_lease(db.clone(), period, "master", new_master_id()),
    )
    .await
    .expect("the lease was released");
    other.release().await;
}

#[tokio::test]
async fn a_failed_migration_gives_the_lease_back() {
    let tmp = TempDir::new().unwrap();
    let url = format!("sqlite://{}", tmp.path().join("schedr.db").display());
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    // The switch's row gone: `schedr db migrate` fails applying it.
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("a SQLite file")
    };
    sqlx::query("DELETE FROM changes_switch")
        .execute(pool)
        .await
        .unwrap();
    let period = Duration::from_secs(30);
    let migrated = migrate_leased(&url, Duration::from_secs(5), (period, false), false).await;
    assert!(migrated.is_err());
    // Given back: taken at once, not after the period.
    let taken = Leadership::try_take(db, "master".to_owned(), period)
        .await
        .unwrap();
    assert!(taken.is_some(), "the lease stayed held");
}
