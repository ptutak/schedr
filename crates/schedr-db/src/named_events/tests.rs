use pretty_assertions::assert_eq;
use schedr_model::DagId;
use serde_json::json;

use super::*;

/// `EventNamed("paid")`, taking messages as by default, as the reads want it.
static PAID: std::sync::LazyLock<(schedr_model::task::EventOf, schedr_model::messages::Accepts)> =
    std::sync::LazyLock::new(|| {
        (
            schedr_model::task::EventOf::Name(schedr_model::EventName::new("paid").unwrap()),
            schedr_model::messages::Accepts::default(),
        )
    });

fn paid() -> crate::named_events::Wanted<'static> {
    crate::named_events::Wanted {
        of: &PAID.0,
        messages: &PAID.1,
    }
}

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

async fn db() -> Database {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    db
}

fn event<'a>(key: &'a str, data: &'a serde_json::Value) -> NewNamedEvent<'a> {
    NewNamedEvent {
        name: "paid",
        key,
        data,
        at: ts("2026-11-08T10:00:00Z"),
    }
}

#[tokio::test]
async fn every_post_is_an_event_a_retried_one_is_the_same() {
    let db = db().await;
    let data = json!({"amount": 40});
    let first = db
        .post_named_event(
            &event("o1", &data),
            "anna",
            Some("k1"),
            ts("2026-11-08T10:00:01Z"),
        )
        .await
        .unwrap();
    let Posted::New(first) = first else {
        panic!("{first:?}")
    };
    // The same key again: the answer was lost, it is the same event.
    let again = db
        .post_named_event(
            &event("o1", &data),
            "anna",
            Some("k1"),
            ts("2026-11-08T10:00:02Z"),
        )
        .await
        .unwrap();
    assert_eq!(again, Posted::Again(first.clone()));
    let other = json!({"amount": 41});
    let taken = db
        .post_named_event(
            &event("o1", &other),
            "anna",
            Some("k1"),
            ts("2026-11-08T10:00:03Z"),
        )
        .await
        .unwrap();
    assert_eq!(taken, Posted::KeyTaken);
    // A repeat of the name and key without a request key: a new event.
    let repeat = db
        .post_named_event(
            &event("o1", &data),
            "anna",
            None,
            ts("2026-11-08T10:00:04Z"),
        )
        .await
        .unwrap();
    assert!(
        matches!(repeat, Posted::New(ref id) if *id != first),
        "{repeat:?}"
    );
    assert_eq!(db.named_events(Some("paid"), 10).await.unwrap().len(), 2);
}

#[tokio::test]
async fn a_waiting_step_gets_the_first_since_its_run_started_and_a_trigger_reads_after_a_cursor() {
    let db = db().await;
    let data = json!(null);
    for (key, at) in [
        ("o1", "2026-11-08T09:00:00Z"),
        ("o1", "2026-11-08T10:00:05Z"),
        ("o2", "2026-11-08T10:00:06Z"),
    ] {
        db.post_named_event(&event(key, &data), "anna", None, ts(at))
            .await
            .unwrap();
    }
    let since = ts("2026-11-08T10:00:00Z");
    let found = db
        .first_named_event(&paid(), Some("o1"), (since, Timestamp::MAX), None)
        .await
        .unwrap();
    assert_eq!(
        found.unwrap().posted_at,
        ts("2026-11-08T10:00:05Z"),
        "not the one before"
    );
    assert!(
        db.first_named_event(&paid(), Some("o3"), (since, Timestamp::MAX), None)
            .await
            .unwrap()
            .is_none()
    );
    let any = db
        .first_named_event(&paid(), None, (since, Timestamp::MAX), None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(any.key, "o1");
    // No DAG has seen a key, nor passed an event, yet: both read all from `since`.
    let unseen = db
        .named_events_unseen(&paid(), &DagId::new("sync").unwrap(), since, 10)
        .await
        .unwrap();
    assert_eq!(unseen.len(), 2);
    let unpassed = db
        .named_event_unpassed(&paid(), &DagId::new("sync").unwrap(), since)
        .await
        .unwrap();
    assert_eq!(unpassed.map(|e| e.key), Some("o1".to_owned()));
}

#[tokio::test]
async fn what_a_trigger_passed_behind_its_window_is_forgotten() {
    // B186: `trigger_progress_passed` was never pruned.
    let db = db().await;
    let data = json!(null);
    let mut ids = Vec::new();
    for (key, at) in [
        ("o1", "2026-11-08T09:00:00Z"),
        ("o2", "2026-11-08T10:00:00Z"),
    ] {
        let Posted::New(id) = db
            .post_named_event(&event(key, &data), "anna", None, ts(at))
            .await
            .unwrap()
        else {
            panic!("new");
        };
        ids.push(id);
    }
    let crate::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("SQLite")
    };
    for id in &ids {
        sqlx::query("INSERT INTO trigger_progress_passed (dag_id, item) VALUES ('sync', ?)")
            .bind(id)
            .execute(pool)
            .await
            .unwrap();
    }
    let forgotten = db
        .forget_passed_before(
            &DagId::new("sync").unwrap(),
            &PAID.0,
            ts("2026-11-08T09:30:00Z"),
        )
        .await
        .unwrap();
    assert_eq!(forgotten, 1, "the one behind it only");
    let left: Vec<String> = sqlx::query_scalar("SELECT item FROM trigger_progress_passed")
        .fetch_all(pool)
        .await
        .unwrap();
    assert_eq!(left, [ids[1].clone()]);
}

/// B331, agy's third review of M5.5d2: inside `Database::atomically` what a wake woke is told
/// only once the scope committed, never when it rolled back.
#[tokio::test]
async fn what_a_scope_woke_is_told_only_once_it_committed() {
    let db = db().await;
    let woken = || {
        let mut woken = Woken::default();
        woken.note("paid", false, true);
        woken
    };
    let told = async |db: &Database| {
        tokio::time::timeout(std::time::Duration::from_millis(50), db.waits_due())
            .await
            .is_ok()
    };
    Box::pin(db.atomically(async {
        db.tell_woken(woken()).await;
        assert!(!told(&db).await, "not before its commit");
        Ok::<_, DbError>(())
    }))
    .await
    .unwrap();
    assert!(told(&db).await, "once committed");
    let rolled_back = Box::pin(db.atomically(async {
        db.tell_woken(woken()).await;
        Err::<(), _>(DbError::TransactionFailed)
    }))
    .await;
    assert!(rolled_back.is_err());
    assert!(!told(&db).await, "never, rolled back");
}
