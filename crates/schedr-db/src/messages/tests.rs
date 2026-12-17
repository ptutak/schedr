use pretty_assertions::assert_eq;
use schedr_model::{DagId, RunId};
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

/// A DAG `dag_id` listening to `listened` (a name, or a prefix ending with `.`) with
/// `messages`, as a parse stores it.
async fn listen(db: &Database, dag_id: &str, listened: &str, messages: &serde_json::Value) {
    sqlx::query("INSERT OR IGNORE INTO dags (dag_id, first_seen_at) VALUES ($1, $2)")
        .bind(dag_id)
        .bind("2026-12-02T09:00:00.000000Z")
        .execute(sqlite(db))
        .await
        .unwrap();
    sqlx::query("INSERT INTO event_listeners (dag_id, listened, messages) VALUES ($1, $2, $3)")
        .bind(dag_id)
        .bind(listened)
        .bind(messages.to_string())
        .execute(sqlite(db))
        .await
        .unwrap();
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
            from: Sender::Verified {
                federation: "acme-eu",
                sender: "prod-eu",
                own: true,
            },
        },
        InboxMessage {
            id: &unverified,
            event: event("o1", &data),
            from: Sender::Unverified,
        },
    ];
    let now = ts("2026-12-02T10:00:09Z");
    listen(&db, "ship", "orders.", &json!(["anyone"])).await;
    let received = db
        .receive_messages(&delivered, now, std::num::NonZeroU64::new(10_000).unwrap())
        .await
        .unwrap();
    assert_eq!((received.stored, received.repeated), (2, 0));
    // The postman's copy of the same envelope: dropped (decision 543).
    let again = db
        .receive_messages(
            &delivered[..1],
            now,
            std::num::NonZeroU64::new(10_000).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!((again.stored, again.repeated), (0, 1));
    assert_eq!(
        db.receive_messages(&[], now, std::num::NonZeroU64::new(10_000).unwrap())
            .await
            .unwrap(),
        Received::default()
    );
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
                Some("prod-eu".to_owned()),
                true
            ),
            (false, None, None, false),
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
    // Decision note 75: from our side.
    assert_eq!(
        db.event_origins().await.unwrap(),
        [(true, None, None, true)]
    );
}

#[test]
fn a_delivered_event_names_who_it_came_from() {
    let verified = Sender::Verified {
        federation: "acme-eu",
        sender: "prod-eu",
        own: false,
    };
    assert_eq!(verified.posted_by(), "message:acme-eu/prod-eu");
    assert_eq!(
        verified.columns(),
        (Some("acme-eu"), Some("prod-eu"), false)
    );
    assert_eq!(Sender::Unverified.posted_by(), "message:unverified");
    assert_eq!(Sender::Unverified.columns(), (None, None, false));
}

type Origin = (bool, Option<String>, Option<String>, bool);

impl Database {
    /// Each stored event's (local, federation, sender, own), in envelope order then posting
    /// order.
    async fn event_origins(&self) -> Result<Vec<Origin>, DbError> {
        const READ: &str = "SELECT local, federation, sender, own FROM named_events \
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
            from: Sender::Unverified,
        },
        InboxMessage {
            id: &second,
            event: event("o2", &data),
            from: Sender::Unverified,
        },
    ];
    let now = ts("2026-12-02T10:00:00Z");
    listen(&db, "ship", "orders.paid", &json!(["anyone"])).await;
    listen(&db, "bill", "orders.billed", &json!(["anyone"])).await;
    assert_eq!(
        db.receive_messages(&delivered, now, std::num::NonZeroU64::new(10_000).unwrap())
            .await
            .unwrap()
            .stored,
        2
    );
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

/// The origins of `cases::ORIGINS` beyond the first, as the postman delivers them.
const DELIVERED: [Sender<'static>; 3] = [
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

/// Decision note 54: the inbox stores a message only where a DAG takes it, the one table of
/// what each `messages=` form takes (the model's) holding here too.
#[tokio::test]
async fn the_inbox_stores_only_what_a_dags_messages_take_as_the_table_says() {
    use schedr_model::messages::cases::{CASES, accepts};
    for (forms, want) in CASES {
        let db = db().await;
        listen(
            &db,
            "ship",
            "orders.paid",
            &serde_json::to_value(accepts(forms)).unwrap(),
        )
        .await;
        let data = json!(null);
        let ids: Vec<String> = DELIVERED
            .iter()
            .map(|_| Uuid::now_v7().to_string())
            .collect();
        for ((from, id), wanted) in DELIVERED.iter().zip(&ids).zip(&want[1..]) {
            let message = InboxMessage {
                id,
                event: event("o1", &data),
                from: *from,
            };
            let received = db
                .receive_messages(
                    &[message],
                    ts("2026-12-02T10:00:00Z"),
                    std::num::NonZeroU64::new(10_000).unwrap(),
                )
                .await
                .unwrap();
            let stored = (received.stored, received.unaccepted);
            assert_eq!(
                stored,
                if *wanted { (1, 0) } else { (0, 1) },
                "{forms:?}, {from:?}"
            );
        }
    }
}

#[tokio::test]
async fn a_message_whose_name_no_dag_listens_to_is_dropped_and_a_prefix_takes_its_names() {
    let db = db().await;
    listen(&db, "ship", "orders.", &json!(["anyone"])).await;
    listen(&db, "quiet", "orders.paid", &json!([])).await;
    let data = json!(null);
    let (paid, refund, other) = (
        Uuid::now_v7().to_string(),
        Uuid::now_v7().to_string(),
        Uuid::now_v7().to_string(),
    );
    let mut refunded = event("o1", &data);
    refunded.name = "orders.eu.refunded";
    let mut elsewhere = event("o1", &data);
    elsewhere.name = "ordersx";
    let delivered = [
        InboxMessage {
            id: &paid,
            event: event("o1", &data),
            from: Sender::Unverified,
        },
        InboxMessage {
            id: &refund,
            event: refunded,
            from: Sender::Unverified,
        },
        InboxMessage {
            id: &other,
            event: elsewhere,
            from: Sender::Unverified,
        },
    ];
    let received = db
        .receive_messages(
            &delivered,
            ts("2026-12-02T10:00:00Z"),
            std::num::NonZeroU64::new(10_000).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        received,
        Received {
            stored: 2,
            repeated: 0,
            unaccepted: 1,
            pushed_out: 0
        }
    );
}

/// The SQL every read of events filters by (`wanted_sql`) takes what the one table of
/// `messages=` forms says, as `Accepts::takes` and the inbox do: the copies can't drift apart.
#[tokio::test]
async fn the_reads_of_events_take_what_the_table_says() {
    use schedr_model::messages::cases::{CASES, accepts};
    let db = db().await;
    listen(&db, "store", "orders.paid", &json!(["anyone"])).await;
    let data = json!(null);
    let now = ts("2026-12-02T10:00:00Z");
    db.post_named_event(&event("k0", &data), "anna", None, now)
        .await
        .unwrap();
    for (n, from) in DELIVERED.iter().enumerate() {
        let id = Uuid::now_v7().to_string();
        let key = format!("k{}", n + 1);
        let message = InboxMessage {
            id: &id,
            event: event(&key, &data),
            from: *from,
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
        let wanted = crate::named_events::Wanted {
            of: &of,
            messages: &messages,
        };
        let found = db
            .named_events_unseen(
                &wanted,
                &DagId::new("ship").unwrap(),
                ts("2026-12-02T09:00:00Z"),
                10,
            )
            .await
            .unwrap();
        let taken = ["k0", "k1", "k2", "k3"].map(|key| found.iter().any(|e| e.key == key));
        assert_eq!(taken, *want, "{forms:?}");
    }
}

/// Decision note 58: past `inbox_per_sender` of one name from one sender the oldest go, every
/// unverified sender counted as one, other senders' kept; one a waiting step works on stays.
#[tokio::test]
async fn the_inbox_keeps_a_name_and_senders_newest_up_to_the_cap() {
    let db = db().await;
    listen(&db, "ship", "orders.paid", &json!(["anyone"])).await;
    let data = json!(null);
    let acme = Sender::Verified {
        federation: "acme-eu",
        sender: "prod-eu",
        own: true,
    };
    let mut pushed = 0;
    for (n, from) in [
        acme,
        acme,
        acme,
        Sender::Unverified,
        Sender::Unverified,
        acme,
    ]
    .into_iter()
    .enumerate()
    {
        let id = Uuid::now_v7().to_string();
        let key = format!("o{n}");
        let message = InboxMessage {
            id: &id,
            event: event(&key, &data),
            from,
        };
        let at = ts("2026-12-02T10:00:00Z") + SignedDuration::from_secs(i64::try_from(n).unwrap());
        pushed += db
            .receive_messages(&[message], at, std::num::NonZeroU64::new(2).unwrap())
            .await
            .unwrap()
            .pushed_out;
    }
    assert_eq!(pushed, 2, "acme's o0 and o1");
    let mut kept: Vec<String> = db
        .named_events(Some("orders.paid"), 10)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.key)
        .collect();
    kept.sort();
    assert_eq!(kept, ["o2", "o3", "o4", "o5"]);
}

/// Decision note 58: messages delivered past `[messages] inbox_max_age` go; events posted
/// here stay for `[retention] events`.
#[tokio::test]
async fn messages_past_the_inbox_age_go_and_posted_events_stay() {
    let db = db().await;
    listen(&db, "ship", "orders.paid", &json!(["anyone"])).await;
    let data = json!(null);
    let old = ts("2026-11-01T10:00:00Z");
    db.post_named_event(&event("posted", &data), "anna", None, old)
        .await
        .unwrap();
    let id = Uuid::now_v7().to_string();
    let message = InboxMessage {
        id: &id,
        event: event("delivered", &data),
        from: Sender::Unverified,
    };
    db.receive_messages(&[message], old, std::num::NonZeroU64::new(10).unwrap())
        .await
        .unwrap();
    assert_eq!(
        db.delete_old_messages(ts("2026-11-25T00:00:00Z"), 100)
            .await
            .unwrap(),
        1
    );
    let left: Vec<String> = db
        .named_events(Some("orders.paid"), 10)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.key)
        .collect();
    assert_eq!(left, ["posted"]);
}

/// Migration 0005's statement naming the events triggers stored before it.
fn events_name_fill(text: &str) -> &str {
    let start = text
        .find("UPDATE events SET name")
        .expect("the fill in migration 0005");
    let end = start + text[start..].find(';').unwrap();
    &text[start..end]
}

/// agy's review of M5.4c: an `EventNamed` trigger's events stored before 0005 had no name, so
/// after the upgrade a key it had seen looked unseen and started a second run. The migration's
/// own statement, run on rows as stored before it: the trigger's name; none for a trigger
/// function's.
#[tokio::test]
async fn migration_0005_names_the_events_an_event_named_trigger_stored_before_it() {
    let db = db().await;
    for (dag, name) in [("ship", Some("orders.paid")), ("watch", None)] {
        sqlx::query("INSERT INTO dags (dag_id, first_seen_at) VALUES ($1, '2026-12-01')")
            .bind(dag)
            .execute(sqlite(&db))
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO dag_triggers (dag_id, kind, paused, event_name) VALUES ($1, 'event', 0, $2)",
        )
        .bind(dag)
        .bind(name)
        .execute(sqlite(&db))
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO events (dag_id, name, key, data, received_at) \
             VALUES ($1, '', 'o-1', 'null', '2026-12-01')",
        )
        .bind(dag)
        .execute(sqlite(&db))
        .await
        .unwrap();
    }
    for migration in [
        include_str!("../../migrations/sqlite/0005_messages.sql"),
        include_str!("../../migrations/postgres/0005_messages.sql"),
    ] {
        assert!(events_name_fill(migration).contains("dag_triggers"));
    }
    let fill = events_name_fill(include_str!("../../migrations/sqlite/0005_messages.sql"));
    sqlx::query(sqlx::AssertSqlSafe(fill.to_owned()))
        .execute(sqlite(&db))
        .await
        .unwrap();
    let names: Vec<(String, String)> =
        sqlx::query_as("SELECT dag_id, name FROM events ORDER BY dag_id")
            .fetch_all(sqlite(&db))
            .await
            .unwrap();
    assert_eq!(
        names,
        [
            ("ship".to_owned(), "orders.paid".to_owned()),
            ("watch".to_owned(), String::new())
        ]
    );
}

/// Decision note 65 (agy's review of M5.4c): of the copies of a name and key a read sees, a
/// verified one first, chosen before the read's limit (a flood of unverified copies of one key
/// hides no verified one), for a trigger and a waiting step alike; a copy posted after a
/// step's deadline is never chosen over one in time.
#[tokio::test]
async fn a_read_takes_one_copy_per_key_a_verified_one_first_by_its_deadline() {
    let db = db().await;
    listen(&db, "ship", "orders.paid", &json!(["anyone"])).await;
    let data = json!(null);
    let start = ts("2026-12-02T10:00:00Z");
    let at = |n: i64| start + SignedDuration::from_secs(n);
    for n in 0..3 {
        let id = Uuid::now_v7().to_string();
        let message = InboxMessage {
            id: &id,
            event: event("o-1", &data),
            from: Sender::Unverified,
        };
        db.receive_messages(&[message], at(n), std::num::NonZeroU64::new(10).unwrap())
            .await
            .unwrap();
    }
    let id = Uuid::now_v7().to_string();
    let verified = InboxMessage {
        id: &id,
        event: event("o-1", &data),
        from: Sender::Verified {
            federation: "acme-eu",
            sender: "prod-eu",
            own: true,
        },
    };
    db.receive_messages(&[verified], at(5), std::num::NonZeroU64::new(10).unwrap())
        .await
        .unwrap();
    let of =
        schedr_model::task::EventOf::Name(schedr_model::EventName::new("orders.paid").unwrap());
    let anyone = schedr_model::messages::cases::accepts(&["ANYONE"]);
    let wanted = crate::named_events::Wanted {
        of: &of,
        messages: &anyone,
    };
    let sender = |found: Option<&crate::named_events::NamedEvent>| {
        found.and_then(|e| e.origin.sender.clone())
    };
    let trigger = db
        .named_events_unseen(&wanted, &DagId::new("ship").unwrap(), start, 1)
        .await
        .unwrap();
    assert_eq!(trigger.len(), 1);
    assert_eq!(
        sender(trigger.first()),
        Some("prod-eu".to_owned()),
        "under a limit of 1"
    );
    let step = db
        .first_named_event(&wanted, Some("o-1"), (start, at(10)), None)
        .await
        .unwrap();
    assert_eq!(sender(step.as_ref()), Some("prod-eu".to_owned()));
    let before = db
        .first_named_event(&wanted, None, (start, at(2)), None)
        .await
        .unwrap();
    assert_eq!(
        sender(before.as_ref()),
        None,
        "the verified one came after its deadline"
    );
    let unpassed = db
        .named_event_unpassed(&wanted, &DagId::new("ship").unwrap(), start)
        .await
        .unwrap();
    assert_eq!(sender(unpassed.as_ref()), Some("prod-eu".to_owned()));
}

/// Decision note 76 (Grok's review of M5.4c): a sender inventing names under a prefix a DAG
/// listens to is capped under that prefix too, not given a fresh cap for each name; another
/// sender keeps its own.
#[tokio::test]
async fn a_sender_under_a_prefix_is_capped_however_many_names_it_invents() {
    let db = db().await;
    listen(&db, "ship", "orders.", &json!(["anyone"])).await;
    let data = json!(null);
    let acme = Sender::Verified {
        federation: "acme-eu",
        sender: "prod-eu",
        own: true,
    };
    let mut pushed = 0;
    for n in 0..4 {
        let id = Uuid::now_v7().to_string();
        let mut named = event("o-1", &data);
        let name = format!("orders.n{n}");
        named.name = &name;
        let message = InboxMessage {
            id: &id,
            event: named,
            from: acme,
        };
        let at = ts("2026-12-02T10:00:00Z") + SignedDuration::from_secs(n);
        pushed += db
            .receive_messages(&[message], at, std::num::NonZeroU64::new(2).unwrap())
            .await
            .unwrap()
            .pushed_out;
    }
    let id = Uuid::now_v7().to_string();
    let other = InboxMessage {
        id: &id,
        event: event("o-2", &data),
        from: Sender::Unverified,
    };
    let at = ts("2026-12-02T10:00:09Z");
    pushed += db
        .receive_messages(&[other], at, std::num::NonZeroU64::new(2).unwrap())
        .await
        .unwrap()
        .pushed_out;
    assert_eq!(pushed, 2, "acme's orders.n0 and orders.n1");
    let mut kept: Vec<String> = sqlx::query_scalar("SELECT name FROM named_events")
        .fetch_all(sqlite(&db))
        .await
        .unwrap();
    kept.sort();
    assert_eq!(kept, ["orders.n2", "orders.n3", "orders.paid"]);
}

/// agy's second review of M5.4c: the copies a read chooses come in the order they were posted,
/// each its own time, so a reader's cursor at the last never passes a key posted before it:
/// key o-2 posted between o-1's unverified and verified copies comes first.
#[tokio::test]
async fn chosen_copies_come_in_the_order_they_were_posted() {
    let db = db().await;
    listen(&db, "ship", "orders.paid", &json!(["anyone"])).await;
    let data = json!(null);
    let start = ts("2026-12-02T10:00:00Z");
    let acme = Sender::Verified {
        federation: "acme-eu",
        sender: "prod-eu",
        own: true,
    };
    for (n, key, from) in [
        (0, "o-1", Sender::Unverified),
        (1, "o-2", Sender::Unverified),
        (300, "o-1", acme),
    ] {
        let id = Uuid::now_v7().to_string();
        let message = InboxMessage {
            id: &id,
            event: event(key, &data),
            from,
        };
        let at = start + SignedDuration::from_secs(n);
        db.receive_messages(&[message], at, std::num::NonZeroU64::new(10).unwrap())
            .await
            .unwrap();
    }
    let of =
        schedr_model::task::EventOf::Name(schedr_model::EventName::new("orders.paid").unwrap());
    let anyone = schedr_model::messages::cases::accepts(&["ANYONE"]);
    let wanted = crate::named_events::Wanted {
        of: &of,
        messages: &anyone,
    };
    let found = db
        .named_events_unseen(&wanted, &DagId::new("ship").unwrap(), start, 10)
        .await
        .unwrap();
    let read: Vec<(&str, bool)> = found
        .iter()
        .map(|e| (e.key.as_str(), e.origin.sender.is_some()))
        .collect();
    assert_eq!(read, [("o-2", false), ("o-1", true)]);
}

/// agy's second review of M5.4c: past its bound a delivery pushes out the oldest past the cap,
/// never the newest of them.
#[tokio::test]
async fn a_delivery_pushes_out_the_oldest_past_the_cap_up_to_its_bound() {
    let db = db().await;
    listen(&db, "ship", "orders.paid", &json!(["anyone"])).await;
    for n in 0..1005 {
        sqlx::query(
            "INSERT INTO named_events (id, name, key, data, at, posted_at, posted_by, local, own) \
             VALUES ($1, 'orders.paid', $2, 'null', '2026-12-01T00:00:00.000000Z', $3, \
             'message:unverified', 0, 0)",
        )
        .bind(Uuid::now_v7().to_string())
        .bind(format!("old-{n:04}"))
        .bind(format!(
            "2026-12-01T{:02}:{:02}:{:02}.000000Z",
            n / 3600,
            n / 60 % 60,
            n % 60
        ))
        .execute(sqlite(&db))
        .await
        .unwrap();
    }
    let data = json!(null);
    let id = Uuid::now_v7().to_string();
    let message = InboxMessage {
        id: &id,
        event: event("new", &data),
        from: Sender::Unverified,
    };
    let received = db
        .receive_messages(
            &[message],
            ts("2026-12-02T10:00:00Z"),
            std::num::NonZeroU64::new(2).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(received.pushed_out, 1000);
    let mut kept: Vec<String> = sqlx::query_scalar("SELECT key FROM named_events")
        .fetch_all(sqlite(&db))
        .await
        .unwrap();
    kept.sort();
    assert_eq!(
        kept,
        [
            "new", "old-1000", "old-1001", "old-1002", "old-1003", "old-1004"
        ]
    );
}

/// Decision note 80: copies of one postman split their sources by a lease each takes when it
/// fetches; the other copy is told who holds it until when, and takes it once it is over. The
/// postman's introduction is kept whether the lease was taken or not.
#[tokio::test]
async fn a_postmans_lease_is_one_copys_until_it_ends_and_its_introduction_always_kept() {
    let db = db().await;
    let hold = SignedDuration::from_secs(30);
    let at = ts("2026-12-03T10:00:00Z");
    let mine = (Some("acme"), "1.4.0");
    assert_eq!(
        db.take_postman_lease("p1", "copy-a", mine, at, (hold, jiff::Timestamp::MIN))
            .await
            .unwrap(),
        PostmanLease::Taken {
            until: ts("2026-12-03T10:00:30Z")
        }
    );
    let later = ts("2026-12-03T10:00:10Z");
    assert_eq!(
        db.take_postman_lease(
            "p1",
            "copy-b",
            (None, "1.4.1"),
            later,
            (hold, jiff::Timestamp::MIN)
        )
        .await
        .unwrap(),
        PostmanLease::HeldBy {
            holder: "copy-a".to_owned(),
            until: ts("2026-12-03T10:00:30Z")
        }
    );
    let introduced: (Option<String>, String) =
        sqlx::query_as("SELECT federation, version FROM postman_leases WHERE postman = 'p1'")
            .fetch_one(sqlite(&db))
            .await
            .unwrap();
    assert_eq!(
        introduced,
        (None, "1.4.1".to_owned()),
        "refused, still introduced"
    );
    assert_eq!(
        db.take_postman_lease("p1", "copy-a", mine, later, (hold, jiff::Timestamp::MIN))
            .await
            .unwrap(),
        PostmanLease::Taken {
            until: ts("2026-12-03T10:00:40Z")
        },
        "its holder renews it"
    );
    let over = ts("2026-12-03T10:00:40Z");
    assert_eq!(
        db.take_postman_lease("p1", "copy-b", mine, over, (hold, jiff::Timestamp::MIN))
            .await
            .unwrap(),
        PostmanLease::Taken {
            until: ts("2026-12-03T10:01:10Z")
        },
        "over, another copy takes it"
    );
    assert_eq!(
        db.take_postman_lease("p2", "copy-c", mine, at, (hold, jiff::Timestamp::MIN))
            .await
            .unwrap(),
        PostmanLease::Taken {
            until: ts("2026-12-03T10:00:30Z")
        },
        "another postman has a lease of its own"
    );
}

/// Decision note 80: what a deployment listens to, each name or prefix with its `messages=`
/// once, in order, whatever DAGs share it.
#[tokio::test]
async fn the_listening_lists_each_name_or_prefix_and_messages_once_in_order() {
    let db = db().await;
    listen(&db, "ship", "orders.paid", &json!(["trusted"])).await;
    listen(&db, "bill", "orders.paid", &json!(["trusted"])).await;
    listen(&db, "audit", "orders.", &json!(["anyone"])).await;
    listen(&db, "own", "orders.paid", &json!(["own"])).await;
    let listening = db.listening().await.unwrap();
    let shown: Vec<(&str, serde_json::Value)> = listening
        .iter()
        .map(|l| {
            (
                l.listened.as_str(),
                serde_json::to_value(&l.messages).unwrap(),
            )
        })
        .collect();
    assert_eq!(
        shown,
        [
            ("orders.", json!(["anyone"])),
            ("orders.paid", json!(["own"])),
            ("orders.paid", json!(["trusted"])),
        ]
    );
}

/// Decision note 68: a message acked with no listener anywhere leaves a line in its sending
/// task's run timeline, a mapped task's with its index; one sent by a person leaves none; an
/// ack of the same message again (another webserver) writes none (agy's and Grok's reviews of
/// M5.4d).
#[tokio::test]
async fn a_message_acked_unheard_says_so_in_its_sending_runs_timeline() {
    let db = db().await;
    let data = json!({});
    let at = ts("2026-12-03T10:00:00Z");
    let run = "01930000-0000-7000-8000-000000000002";
    let mut ids = Vec::new();
    for (key, by) in [
        ("a", format!("task:shop/eu/{run}/notify[2]")),
        ("b", "anna".to_owned()),
    ] {
        let Sent::New(queued) = db
            .send_message(&event(key, &data), &by, None, at, 10)
            .await
            .unwrap()
        else {
            panic!("not queued")
        };
        ids.push(queued.id);
    }
    assert_eq!(db.ack_outbox_unheard(&ids, &ids, at).await.unwrap(), 2);
    assert_eq!(
        db.ack_outbox_unheard(&ids, &ids, at).await.unwrap(),
        0,
        "acked before"
    );
    let lines = db.run_timeline(&RunId::new(run), 10, None).await.unwrap();
    let shown: Vec<_> = lines
        .iter()
        .map(|l| {
            (
                l.line.about.clone(),
                l.line.level.as_str(),
                l.line.message.as_str(),
            )
        })
        .collect();
    assert_eq!(
        shown,
        [(
            crate::timeline::About::Run {
                run_id: RunId::new(run.to_owned()),
                task: Some(("notify".to_owned(), Some(2))),
            },
            "warning",
            "message `orders.paid` had no listener: no deployment's DAGs take it"
        )]
    );
    assert_eq!(
        sending_task(&format!("task:a/b/{run}/group.notify")),
        Some((run, "group.notify", None)),
        "a DAG ID with `/`"
    );
    for not_a_task in [
        "anna".to_owned(),
        format!("task:shop/{run}/"),
        "task:shop/run-1/notify".to_owned(),
        format!("task:/{run}/notify"),
        format!("task:shop/{run}/notify[-1]"),
        format!("task:shop/{run}/notify[x]"),
    ] {
        assert_eq!(sending_task(&not_a_task), None, "{not_a_task}");
    }
}

/// agy's review of M5.4d: a postman not seen since the cutoff is forgotten when another fetches;
/// one seen since stays.
#[tokio::test]
async fn a_postman_not_seen_for_long_is_forgotten() {
    let db = db().await;
    let hold = SignedDuration::from_secs(30);
    let mine = (Some("acme"), "1.4.0");
    for (postman, at) in [
        ("old", "2026-11-01T00:00:00Z"),
        ("recent", "2026-12-02T00:00:00Z"),
    ] {
        db.take_postman_lease(postman, "c", mine, ts(at), (hold, jiff::Timestamp::MIN))
            .await
            .unwrap();
    }
    db.take_postman_lease(
        "p1",
        "c",
        mine,
        ts("2026-12-03T00:00:00Z"),
        (hold, ts("2026-11-26T00:00:00Z")),
    )
    .await
    .unwrap();
    let left: Vec<String> =
        sqlx::query_scalar("SELECT postman FROM postman_leases ORDER BY postman")
            .fetch_all(sqlite(&db))
            .await
            .unwrap();
    assert_eq!(left, ["p1", "recent"]);
}

/// Decision notes 90 and 94: each copy's latest report kept apart, a newer one replacing its
/// copy's only, old ones forgotten; the postmen read with their leases.
#[tokio::test]
async fn each_copys_latest_report_is_kept_with_the_postmen_seen() {
    let db = db().await;
    let none = jiff::Timestamp::MIN;
    let keep = async |copy: &str, report: &str, at: &str, forget: Timestamp| {
        db.keep_postman_report(("p1", copy), report, ts(at), forget)
            .await
            .unwrap();
    };
    keep("a", r#"{"n":1}"#, "2026-12-04T10:00:00Z", none).await;
    keep("b", r#"{"n":2}"#, "2026-12-04T10:00:05Z", none).await;
    keep("a", r#"{"n":3}"#, "2026-12-04T10:00:30Z", none).await;
    db.take_postman_lease(
        "p1",
        "a",
        (Some("acme"), "1.4.0"),
        ts("2026-12-04T10:00:31Z"),
        (SignedDuration::from_secs(30), none),
    )
    .await
    .unwrap();
    let (seen, reports) = db.postmen().await.unwrap();
    assert_eq!(
        seen,
        [PostmanSeen {
            postman: "p1".to_owned(),
            holder: "a".to_owned(),
            federation: Some("acme".to_owned()),
            version: "1.4.0".to_owned(),
            seen_at: ts("2026-12-04T10:00:31Z"),
        }]
    );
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
    // A report received before the cut forgets copy b's.
    keep(
        "a",
        r#"{"n":4}"#,
        "2026-12-04T11:00:00Z",
        ts("2026-12-04T10:00:10Z"),
    )
    .await;
    let (_, reports) = db.postmen().await.unwrap();
    let copies: Vec<_> = reports.iter().map(|r| r.copy.as_str()).collect();
    assert_eq!(copies, ["a"]);
}

/// Decision note 83: the outbox's oldest message, none while empty.
#[tokio::test]
async fn the_outbox_knows_its_oldest_message() {
    let db = db().await;
    assert_eq!(db.outbox_oldest().await.unwrap(), None);
    sent(&db, "o2", "2026-12-02T10:05:00Z").await;
    sent(&db, "o1", "2026-12-02T10:00:00Z").await;
    assert_eq!(
        db.outbox_oldest().await.unwrap(),
        Some(ts("2026-12-02T10:00:00Z"))
    );
}

#[tokio::test]
async fn a_large_delivery_is_stored_as_one_by_one_whatever_it_repeats() {
    // The inbox writes a delivery in statements of many rows: what it stores, drops and counts
    // stays as row by row, across statements, the first copy of a sender's key kept.
    let db = db().await;
    listen(&db, "ship", "orders.", &json!(["anyone"])).await;
    let (first, second) = (json!({"copy": 1}), json!({"copy": 2}));
    let keys: Vec<String> = (0..1200).map(|n| format!("o{n}")).collect();
    let ids: Vec<String> = (0..1203).map(|_| Uuid::now_v7().to_string()).collect();
    let verified = Sender::Verified {
        federation: "acme-eu",
        sender: "prod-eu",
        own: false,
    };
    let mut delivered: Vec<InboxMessage<'_>> = keys
        .iter()
        .zip(&ids)
        .map(|(key, id)| InboxMessage {
            id,
            event: event(key, &first),
            from: verified,
        })
        .collect();
    // The same envelope twice in one delivery; the sender's key again under another envelope,
    // other data; a name no DAG listens to.
    delivered.push(InboxMessage {
        id: &ids[0],
        event: event("o0", &first),
        from: verified,
    });
    delivered.push(InboxMessage {
        id: &ids[1201],
        event: event("o700", &second),
        from: verified,
    });
    let mut unheard = event("o9", &first);
    unheard.name = "billing.paid";
    delivered.push(InboxMessage {
        id: &ids[1202],
        event: unheard,
        from: verified,
    });
    let received = db
        .receive_messages(
            &delivered,
            ts("2026-12-02T10:00:09Z"),
            std::num::NonZeroU64::new(10_000).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        (received.stored, received.repeated, received.unaccepted),
        (1200, 2, 1)
    );
    let stored: Vec<NamedEvent> = db.named_events(Some("orders.paid"), 2000).await.unwrap();
    assert_eq!(stored.len(), 1200);
    let o700 = stored.iter().find(|e| e.key == "o700").unwrap();
    assert_eq!(o700.data, first, "the first copy kept");
}

/// Decision 556: a message's annotations are kept with it until it leaves, and are part of what
/// an `Idempotency-Key` names.
#[tokio::test]
async fn a_messages_annotations_are_kept_in_the_outbox() {
    let db = db().await;
    let data = json!(1);
    let event = event("o1", &data);
    let annotations = Annotations::from_pairs(&["trace.id=ab".to_owned()]).unwrap();
    let annotated = NewMessage {
        event: &event,
        annotations: &annotations,
    };
    let at = ts("2026-12-02T10:00:00Z");
    let sent = db.send_message(annotated, "anna", Some("k"), at, 9).await;
    assert!(matches!(sent.unwrap(), Sent::New(m) if m.annotations == annotations));
    let again = db.send_message(annotated, "anna", Some("k"), at, 9).await;
    assert!(matches!(again.unwrap(), Sent::Again(m) if m.annotations == annotations));
    let bare = db.send_message(&event, "anna", Some("k"), at, 9).await;
    assert_eq!(bare.unwrap(), Sent::KeyTaken);
    let due = db.outbox_due(9, at, RETRY).await.unwrap();
    assert_eq!(due[0].annotations, annotations);
}
