use pretty_assertions::assert_eq;
use serde_json::json;

use super::*;
use crate::named_events::NamedEvent;

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

/// The SQLite pool of `db`, for a test's own statements (fixed strings here).
fn sqlite(db: &Database) -> &sqlx::SqlitePool {
    match db.pool() {
        crate::database::Pool::Sqlite(pool) => pool,
        crate::database::Pool::Postgres(_) => panic!("expected SQLite"),
    }
}

async fn db() -> Database {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    db
}

fn event<'a>(key: &'a str, data: &'a serde_json::Value) -> NewNamedEvent<'a> {
    NewNamedEvent {
        name: "orders.paid",
        key,
        data,
        at: ts("2026-12-02T10:00:00Z"),
    }
}

const RETRY: Retry = Retry {
    first: SignedDuration::from_secs(10),
    most: SignedDuration::from_secs(300),
};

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

#[test]
fn a_retry_waits_double_each_try_up_to_its_most() {
    let waits: Vec<i64> = (1..=7).map(|tries| RETRY.after(tries).as_secs()).collect();
    assert_eq!(waits, [10, 20, 40, 80, 160, 300, 300]);
    assert_eq!(RETRY.after(u32::MAX).as_secs(), 300);
}

#[tokio::test]
async fn a_send_is_queued_once_per_key_and_refused_past_the_cap() {
    let db = db().await;
    let data = json!({"amount": 40});
    let at = ts("2026-12-02T10:00:01Z");
    let Sent::New(first) = db
        .send_message(&event("o1", &data), "anna", Some("k1"), at, 2)
        .await
        .unwrap()
    else {
        panic!("not queued")
    };
    assert_eq!(
        (first.name.as_str(), first.key.as_str()),
        ("orders.paid", "o1")
    );
    assert_eq!(first.data, data);
    assert_eq!(first.sent_at, at);
    // Sent again with its key (the answer lost): the same message.
    let again = db
        .send_message(&event("o1", &data), "anna", Some("k1"), at, 2)
        .await
        .unwrap();
    assert_eq!(again, Sent::Again(first.clone()));
    let other = json!({"amount": 41});
    let taken = db
        .send_message(&event("o1", &other), "anna", Some("k1"), at, 2)
        .await
        .unwrap();
    assert_eq!(taken, Sent::KeyTaken);
    // Another person's key is their own.
    assert!(matches!(
        db.send_message(&event("o1", &data), "ben", Some("k1"), at, 2)
            .await
            .unwrap(),
        Sent::New(_)
    ));
    // Two wait: the cap refuses a third, and keeps what is queued (decision note 67).
    let full = db
        .send_message(&event("o2", &data), "anna", None, at, 2)
        .await
        .unwrap();
    assert_eq!(full, Sent::Full(2));
    assert_eq!(db.outbox_size().await.unwrap(), 2);
    // A retry of a queued one is still found when full.
    let again = db
        .send_message(&event("o1", &data), "anna", Some("k1"), at, 2)
        .await
        .unwrap();
    assert_eq!(again, Sent::Again(first));
}

/// agy's review of M5.4b: a key whose message was delivered and acked is queued again, as a send
/// after its delivery would be, never an error.
#[tokio::test]
async fn a_key_whose_message_was_acked_is_queued_again() {
    let db = db().await;
    let data = json!(1);
    let at = ts("2026-12-02T10:00:01Z");
    let Sent::New(first) = db
        .send_message(&event("o1", &data), "anna", Some("k1"), at, 5)
        .await
        .unwrap()
    else {
        panic!("not queued")
    };
    assert_eq!(
        db.ack_outbox(std::slice::from_ref(&first.id))
            .await
            .unwrap(),
        1
    );
    let Sent::New(second) = db
        .send_message(&event("o1", &data), "anna", Some("k1"), at, 5)
        .await
        .unwrap()
    else {
        panic!("not queued again")
    };
    assert_ne!(second.id, first.id);
}

#[tokio::test]
async fn the_outbox_gives_out_what_is_due_oldest_first_and_moves_its_next_try() {
    let db = db().await;
    let first = sent(&db, "o1", "2026-12-02T10:00:01Z").await;
    let second = sent(&db, "o2", "2026-12-02T10:00:02Z").await;
    let third = sent(&db, "o3", "2026-12-02T10:00:03Z").await;
    let now = ts("2026-12-02T10:00:05Z");
    let batch = db.outbox_due(2, now, RETRY).await.unwrap();
    assert_eq!(
        batch.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
        [first.as_str(), second.as_str()]
    );
    assert_eq!(batch[0].name, "orders.paid");
    assert_eq!(batch[0].key, "o1");
    assert_eq!(batch[0].data, json!({"key": "o1"}));
    assert_eq!(batch[0].sent_at, ts("2026-12-02T10:00:01Z"));
    // Given out, they wait their next try (10 s): the next fetch goes past them to the newer one
    // (decision note 67: a destination down slows only its own).
    let next = db.outbox_due(2, now, RETRY).await.unwrap();
    assert_eq!(
        next.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
        [third.as_str()]
    );
    assert_eq!(db.outbox_due(10, now, RETRY).await.unwrap(), []);
    // Not acked by their next try: given out again, then waiting twice as long.
    let later = ts("2026-12-02T10:00:15Z");
    assert_eq!(db.outbox_due(10, later, RETRY).await.unwrap().len(), 3);
    let doubled = ts("2026-12-02T10:00:34Z");
    assert_eq!(db.outbox_due(10, doubled, RETRY).await.unwrap(), []);
    assert_eq!(
        db.outbox_due(10, ts("2026-12-02T10:00:35Z"), RETRY)
            .await
            .unwrap()
            .len(),
        3
    );
}

#[tokio::test]
async fn an_ack_takes_exactly_the_messages_named_and_repeating_it_changes_nothing() {
    let db = db().await;
    let first = sent(&db, "o1", "2026-12-02T10:00:01Z").await;
    let second = sent(&db, "o2", "2026-12-02T10:00:02Z").await;
    let unknown = Uuid::now_v7().to_string();
    assert_eq!(
        db.ack_outbox(&[first.clone(), unknown.clone()])
            .await
            .unwrap(),
        1
    );
    assert_eq!(db.ack_outbox(&[first, unknown]).await.unwrap(), 0);
    assert_eq!(db.ack_outbox(&[]).await.unwrap(), 0);
    let left = db
        .outbox_due(10, ts("2026-12-02T10:00:05Z"), RETRY)
        .await
        .unwrap();
    assert_eq!(
        left.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
        [second.as_str()]
    );
}

#[tokio::test]
async fn messages_past_the_age_cap_are_deleted_in_batches() {
    let db = db().await;
    sent(&db, "o1", "2026-12-01T10:00:00Z").await;
    sent(&db, "o2", "2026-12-01T11:00:00Z").await;
    let kept = sent(&db, "o3", "2026-12-02T10:00:00Z").await;
    let cut = ts("2026-12-02T00:00:00Z");
    assert_eq!(db.delete_old_outbox(cut, 1).await.unwrap(), 1);
    assert_eq!(db.delete_old_outbox(cut, 10).await.unwrap(), 1);
    assert_eq!(db.delete_old_outbox(cut, 10).await.unwrap(), 0);
    let left = db
        .outbox_due(10, ts("2026-12-02T10:00:05Z"), RETRY)
        .await
        .unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].id, kept);
}

#[tokio::test]
async fn a_delivered_message_is_an_event_never_local_stored_once_per_envelope() {
    let db = db().await;
    let data = json!({"amount": 5});
    let envelope = Uuid::now_v7().to_string();
    let unverified = Uuid::now_v7().to_string();
    let delivered = [
        InboxMessage {
            id: &envelope,
            event: event("o1", &data),
            federation: Some("acme-eu"),
            sender: Some("prod-eu"),
        },
        InboxMessage {
            id: &unverified,
            event: event("o1", &data),
            federation: None,
            sender: Some("prod-eu"),
        },
    ];
    let now = ts("2026-12-02T10:00:09Z");
    assert_eq!(db.receive_messages(&delivered, now).await.unwrap(), 2);
    // The postman's copy of the same envelope: dropped (decision 543).
    assert_eq!(db.receive_messages(&delivered[..1], now).await.unwrap(), 0);
    assert_eq!(db.receive_messages(&[], now).await.unwrap(), 0);
    let stored: Vec<NamedEvent> = db.named_events(Some("orders.paid"), 10).await.unwrap();
    let mut by = stored
        .iter()
        .map(|e| (e.posted_by.as_str(), e.key.as_str(), e.data.to_string()))
        .collect::<Vec<_>>();
    by.sort();
    assert_eq!(
        by,
        [
            ("message:acme-eu/prod-eu", "o1", data.to_string()),
            ("message:unverified", "o1", data.to_string()),
        ]
    );
    let origins = db.event_origins().await.unwrap();
    assert_eq!(
        origins,
        [
            (
                false,
                Some("acme-eu".to_owned()),
                Some("prod-eu".to_owned())
            ),
            (false, None, Some("prod-eu".to_owned())),
        ]
    );
}

#[tokio::test]
async fn a_posted_event_is_local_with_no_federation_or_sender() {
    let db = db().await;
    let data = json!(null);
    db.post_named_event(
        &event("o1", &data),
        "anna",
        None,
        ts("2026-12-02T10:00:00Z"),
    )
    .await
    .unwrap();
    assert_eq!(db.event_origins().await.unwrap(), [(true, None, None)]);
}

#[test]
fn a_delivered_event_names_who_it_came_from() {
    assert_eq!(
        delivered_by(Some("acme-eu"), Some("prod-eu")),
        "message:acme-eu/prod-eu"
    );
    assert_eq!(delivered_by(Some("acme-eu"), None), "message:acme-eu");
    assert_eq!(delivered_by(None, Some("prod-eu")), "message:unverified");
    assert_eq!(delivered_by(None, None), "message:unverified");
}

impl Database {
    /// Each stored event's (local, federation, sender), in envelope order then posting order.
    async fn event_origins(&self) -> Result<Vec<(bool, Option<String>, Option<String>)>, DbError> {
        const READ: &str = "SELECT local, federation, sender FROM named_events \
            ORDER BY envelope_id, posted_at, id";
        let rows = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, READ))
                .fetch_all(pool)
                .await?
        });
        Ok(rows)
    }
}

/// agy's second review of M5.4b: a send whose key is taken and freed again by others each time
/// it tries queues nothing and says so, never a message that isn't there. Each insert is made
/// to find a conflict with no row behind it (an `IGNORE` trigger), as on Postgres when another
/// send's row is acked between the insert and the read.
#[tokio::test]
async fn a_send_that_never_gets_its_row_fails_rather_than_claim_one() {
    let db = db().await;
    sqlx::query("CREATE TRIGGER no_row BEFORE INSERT ON outbox BEGIN SELECT RAISE(IGNORE); END")
        .execute(sqlite(&db))
        .await
        .unwrap();
    let data = json!(1);
    let sent = db
        .send_message(
            &event("o1", &data),
            "anna",
            Some("k1"),
            ts("2026-12-02T10:00:01Z"),
            5,
        )
        .await;
    assert!(matches!(sent, Err(DbError::TransactionFailed)), "{sent:?}");
    assert_eq!(db.outbox_size().await.unwrap(), 0);
}

/// A delivery wakes what waits for each name it stored (decision 486's triggers, decision 487's
/// waiting steps), and nothing for a name it stored nothing of.
#[tokio::test]
async fn a_delivery_wakes_the_triggers_and_steps_waiting_for_its_names() {
    let db = db().await;
    let at = "2026-12-02T09:00:00.000000Z";
    for (dag, name) in [("ship", "orders.paid"), ("bill", "orders.billed")] {
        sqlx::query("INSERT INTO dags (dag_id, first_seen_at) VALUES ($1, $2)")
            .bind(dag)
            .bind(at)
            .execute(sqlite(&db))
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO dag_triggers (dag_id, kind, paused, next_fire_at, event_name) \
             VALUES ($1, 'event', 0, $2, $3)",
        )
        .bind(dag)
        .bind(at)
        .bind(name)
        .execute(sqlite(&db))
        .await
        .unwrap();
    }
    let data = json!(null);
    let first = Uuid::now_v7().to_string();
    let second = Uuid::now_v7().to_string();
    let delivered = [
        InboxMessage {
            id: &first,
            event: event("o1", &data),
            federation: None,
            sender: None,
        },
        InboxMessage {
            id: &second,
            event: event("o2", &data),
            federation: None,
            sender: None,
        },
    ];
    let now = ts("2026-12-02T10:00:00Z");
    assert_eq!(db.receive_messages(&delivered, now).await.unwrap(), 2);
    let next: Vec<(String, Option<String>)> =
        sqlx::query_as("SELECT dag_id, next_fire_at FROM dag_triggers ORDER BY dag_id")
            .fetch_all(sqlite(&db))
            .await
            .unwrap();
    assert_eq!(
        next,
        [
            ("bill".to_owned(), Some(at.to_owned())),
            ("ship".to_owned(), None),
        ]
    );
}
