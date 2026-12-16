//! A worker's last heartbeat and watcher hosts written off the core's lock (decision note 64).

use schedr_model::WorkerId;
use std::time::Duration;

use jiff::Timestamp;
use schedr_db::Database;
use schedr_db::workers::{WatcherHostRecord, WorkerRegistration};

use super::*;

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

fn host(code: &str) -> WatcherHostRecord {
    WatcherHostRecord {
        code: code.to_owned(),
        wait_steps: 2,
        threads: 4,
        tied_threads: 1,
        memory_bytes: 1024,
        hosts_lost: 0,
    }
}

/// A database with worker `w1` registered at 00:00.
async fn with_worker() -> Database {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let queues = Vec::new();
    db.register_worker(
        &WorkerRegistration {
            id: &WorkerId::new("w1"),
            incarnation: "0190a0a0-0000-7000-8000-000000000001",
            protocol_version: "1.0",
            schedr_version: "1.0.0",
            queues: &queues,
            slots: 4,
            watcher_slots: 2,
            log_endpoint: "",
        },
        ts("2026-10-01T00:00:00Z"),
    )
    .await
    .unwrap();
    db
}

/// What is stored of `w1`: its last heartbeat and its hosts' codes.
async fn stored(db: &Database) -> (Timestamp, Vec<String>) {
    let worker = db.workers().await.unwrap().remove(0);
    let codes = worker.watcher_hosts.into_iter().map(|h| h.code).collect();
    (worker.last_heartbeat_at, codes)
}

/// Handed over, each worker's newest is written: the later time heard, the last hosts.
#[tokio::test]
async fn a_workers_newest_heartbeat_and_hosts_are_written() {
    let db = with_worker().await;
    let writes = RegistryWrites::start(db.clone(), Duration::from_millis(20));
    writes.seen(&WorkerId::new("w1"), ts("2026-10-01T00:00:10Z"));
    writes.seen(&WorkerId::new("w1"), ts("2026-10-01T00:00:05Z"));
    writes.hosts(&WorkerId::new("w1"), vec![host("old")]);
    writes.hosts(&WorkerId::new("w1"), vec![host("new")]);
    writes.flushed().await;
    assert_eq!(
        stored(&db).await,
        (ts("2026-10-01T00:00:10Z"), vec!["new".to_owned()])
    );
}

/// A failed write is kept and written at the next flush; what came meanwhile wins over it.
#[tokio::test]
async fn a_failed_write_is_tried_again_unless_a_newer_one_came() {
    let db = with_worker().await;
    let writes = RegistryWrites::start(db.clone(), Duration::from_millis(20));
    db.fail_write(1);
    writes.seen(&WorkerId::new("w1"), ts("2026-10-01T00:00:10Z"));
    writes.hosts(&WorkerId::new("w1"), vec![host("first")]);
    writes.flushed().await;
    assert_eq!(
        stored(&db).await,
        (ts("2026-10-01T00:00:00Z"), vec!["first".to_owned()]),
        "the heartbeat's write failed, the hosts' went"
    );
    writes.flushed().await;
    assert_eq!(
        stored(&db).await.0,
        ts("2026-10-01T00:00:10Z"),
        "tried again"
    );
    db.fail_write(1);
    writes.hosts(&WorkerId::new("w1"), vec![host("failed")]);
    writes.flushed().await;
    writes.hosts(&WorkerId::new("w1"), vec![host("newer")]);
    writes.flushed().await;
    assert_eq!(stored(&db).await.1, vec!["newer".to_owned()]);
}

/// Housekeeping: its writes wake no trigger pass (decision 486), and handing over never waits
/// on the database.
#[tokio::test]
async fn its_writes_are_quiet() {
    let db = with_worker().await;
    let writes = RegistryWrites::start(db.clone(), Duration::from_millis(20));
    // The registration's write woke it already: that wake taken first.
    let _ = tokio::time::timeout(Duration::from_millis(50), db.changed()).await;
    let woken = tokio::spawn({
        let db = db.clone();
        async move { db.changed().await }
    });
    tokio::task::yield_now().await;
    writes.seen(&WorkerId::new("w1"), ts("2026-10-01T00:00:10Z"));
    writes.hosts(&WorkerId::new("w1"), vec![host("a")]);
    writes.flushed().await;
    assert_eq!(stored(&db).await.0, ts("2026-10-01T00:00:10Z"));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!woken.is_finished(), "a write woke the trigger loop");
    woken.abort();
}

/// agy's review: the writer ends once its hand-over is gone, and drops a write refused because
/// another master leads (tried again, it failed for good).
#[tokio::test]
async fn the_writer_ends_with_its_hand_over_and_drops_a_deposed_masters_writes() {
    let db = with_worker().await;
    // Dropped after a flush, its next one an hour away, it ends at once (agy's second
    // review: it slept the interval out).
    let writes = RegistryWrites::start(db.clone(), Duration::from_hours(1));
    writes.seen(&WorkerId::new("w1"), ts("2026-10-01T00:00:10Z"));
    writes.flushed().await;
    let mut flushes = writes.flushes.clone();
    flushes.borrow_and_update();
    drop(writes);
    let ended = tokio::time::timeout(Duration::from_secs(2), flushes.changed()).await;
    assert!(matches!(ended, Ok(Err(_))), "the writer ended: {ended:?}");
    assert!(!again(&schedr_db::DbError::NotLeading));
    assert!(again(&schedr_db::DbError::CommitUnknown));
}
