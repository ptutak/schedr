//! Query limits and timeouts, state counts and the lease.

use pretty_assertions::assert_eq;
use schedr_model::WorkerId;

use super::*;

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
    let error = limited
        .worker_seen(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap_err();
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
