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
    AttemptStatus, CleanupResult, Dag, DagId, DagLocation, RunId, RunKind, RunState, TaskId,
    TaskInstanceId, TaskInstanceState, WorkerId,
};
use serde_json::json;
use sqlx::{AssertSqlSafe, Connection as _};

mod commands;
mod fencing;
mod limits;
mod notifications;
mod reads;
mod retention;
mod runs;
mod stored;
mod writes;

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
            worker_id: &WorkerId::new("w1"),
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

mod messages {
    use super::{Database, fresh, fresh_url, json, ts};
    use jiff::SignedDuration;
    use pretty_assertions::assert_eq;
    use schedr_db::messages::{InboxMessage, PostmanLease, Retry, Sent};
    use schedr_db::named_events::NewNamedEvent;
    use schedr_model::{DagId, RunId};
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
        let lines = db.run_timeline(&RunId::new(run), 10, None).await.unwrap();
        assert_eq!(lines.len(), 1);
        assert_eq!(
            lines[0].line.about,
            schedr_db::timeline::About::Run {
                run_id: RunId::new(run.to_owned()),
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
            .named_events_unseen(
                &wanted,
                &DagId::new("ship").unwrap(),
                ts("2026-12-02T09:00:00Z"),
                10,
            )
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
    static RUN_ID: std::sync::LazyLock<RunId> = std::sync::LazyLock::new(|| RunId::new(RUN));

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
    static INTAKE: std::sync::LazyLock<DagId> =
        std::sync::LazyLock::new(|| DagId::new("intake").unwrap());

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
            &DagId::new("intake").unwrap(),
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
            annotations: &schedr_model::annotations::NONE,
            id,
            to_federation: "acme-us",
            to_sender: "prod-us",
            depot: Some("orders"),
            key: Some("o-1"),
            in_reply_to: None,
            data,
            deadline: ts("2026-12-07T11:00:00Z"),
            run_id: Some(&RUN_ID),
            awaits,
        }
    }

    fn receipt(said: Said<'_>) -> Receipt<'_> {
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
                Some("aged".to_owned()),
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
            &DagId::new("nightly").unwrap(),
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
            dag_id: &INTAKE,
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
            dag_id: &INTAKE,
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

    /// agy's review of R1.5.2o: a refusal committed between settling's read of a held copy and
    /// its write broke the copy's check, the whole pass rolled back. The pass leaves it held, the
    /// next refuses it, however the run ended.
    #[tokio::test]
    async fn a_refusal_beside_settling_is_kept_for_the_next_pass() {
        use schedr_db::parcels::OutState;
        use schedr_db::parcels::holds::{Settled, Settling, Source, Take};
        let run = "0193a000-0000-7000-8000-0000000000aa";
        for end in ["success", "failed"] {
            let db = ready().await;
            let data: &'static serde_json::Value = Box::leak(Box::new(json!(1)));
            let item = |what| Delivered {
                id: ID,
                what,
                federation: "acme-us",
                sender: "prod-us",
                own: false,
                key: None,
                in_reply_to: None,
                deadline: ts("2026-12-08T00:00:00Z"),
            };
            let (now, cap) = (ts("2026-12-07T10:00:00Z"), NonZeroU64::new(10).unwrap());
            let parcel = Incoming::Parcel {
                depot: "orders",
                data,
            };
            db.receive_parcels(&[item(parcel)], now, cap, SKEW)
                .await
                .unwrap();
            let take = Take {
                dag_id: &INTAKE,
                source: Source::Depot("orders"),
                senders: &ANY,
                key: None,
                in_reply_to: None,
                most: 1,
                settled_by: None,
                after: None,
            };
            assert_eq!(db.take_parcels(run, &take).await.unwrap().len(), 1);
            sqlx::query("UPDATE runs SET state = $2 WHERE id = $1::uuid")
                .bind(run)
                .bind(end)
                .execute(pg(&db))
                .await
                .unwrap();
            // A task's refusal, its transaction open while the pass starts.
            let mut refusing = pg(&db).begin().await.unwrap();
            sqlx::query("UPDATE parcel_copies SET refusal = 'no such customer'")
                .execute(&mut *refusing)
                .await
                .unwrap();
            let settling = {
                let db = db.clone();
                tokio::spawn(async move { db.settle_parcels(3, 100, Settling::Due).await })
            };
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            assert!(!settling.is_finished(), "it waits for the copy's row");
            refusing.commit().await.unwrap();
            assert_eq!(settling.await.unwrap().unwrap(), Settled::default());
            let next = db.settle_parcels(3, 100, Settling::Due).await.unwrap();
            assert_eq!(next.refused, 1, "{next:?}");
            let probe = db
                .receive_parcels(&[item(Incoming::Probe)], now, cap, SKEW)
                .await
                .unwrap();
            let Answer::Stored(state, why, _) = &probe[0] else {
                panic!("{probe:?}")
            };
            assert_eq!(*state, OutState::Refused);
            assert_eq!(why.as_deref(), Some("no such customer"));
        }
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
            dag_id: &INTAKE,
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
                &TaskInstanceId::new(step),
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
            dag_id: &INTAKE,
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
        sent.run_id = Some(&RUN_ID);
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

fn admin_pool(db: &Database) -> &sqlx::PgPool {
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        unreachable!()
    };
    pool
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

/// A running run of `sync` with its instances: `extract` queued, `load` scheduled.
async fn with_instances() -> (Database, RunId) {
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
