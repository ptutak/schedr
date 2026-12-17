use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use pretty_assertions::assert_eq;
use schedr_db::Database;
use serde_json::{Value as Json, json};
use tower::ServiceExt;

use super::*;
use crate::router;
use crate::state::Messages;

async fn state(sender: Option<&str>, outbox_max: u64) -> ApiState {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    // A DAG taking any message of the names these tests deliver (decision note 54), as a parse
    // stores it.
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query("INSERT INTO dags (dag_id, first_seen_at) VALUES ('ship', '2026-12-02')")
        .execute(pool)
        .await
        .unwrap();
    for listened in ["orders.", "paid"] {
        sqlx::query(
            "INSERT INTO event_listeners (dag_id, listened, messages) VALUES ('ship', $1, '[\"anyone\"]')",
        )
        .bind(listened)
        .execute(pool)
        .await
        .unwrap();
    }
    ApiState::new(db, Some("x-forwarded-user".to_owned()))
        .with_max_event_size(64)
        .with_messages(Messages {
            sender: sender.map(str::to_owned),
            outbox_max,
            batch: 3,
            ..Messages::default()
        })
}

/// A fetch by copy `A` of postman `p1` (decision note 80).
const FETCH: &str =
    "/outbox?postman=p1&copy=00000000-0000-4000-8000-00000000000a&version=1.4.0&federation=acme";
/// The same postman's other copy.
const OTHER_COPY: &str =
    "/outbox?postman=p1&copy=00000000-0000-4000-8000-00000000000b&version=1.4.0&federation=acme";

/// The mailbox as its port serves it: each request proven the postman's.
fn mailbox(state: ApiState) -> Router {
    mailbox_router(state).layer(axum::middleware::map_request(
        |mut request: axum::extract::Request| async move {
            request.extensions_mut().insert(ProvenPostman);
            request
        },
    ))
}

async fn call(
    app: &Router,
    (method, uri): (Method, &str),
    body: Option<&Json>,
    key: Option<&str>,
) -> (StatusCode, Json) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("x-forwarded-user", "anna")
        .header("content-type", "application/json");
    if let Some(key) = key {
        request = request.header("idempotency-key", key);
    }
    let body = body.map_or_else(Body::empty, |body| Body::from(body.to_string()));
    let response = app
        .clone()
        .oneshot(request.body(body).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap_or(Json::Null))
}

async fn send(app: &Router, body: &Json, key: Option<&str>) -> (StatusCode, Json) {
    call(app, (Method::POST, "/api/v1/messages"), Some(body), key).await
}

#[tokio::test]
async fn a_message_is_queued_once_per_key_checked_as_an_event_is() {
    let api = router(state(Some("prod-eu"), 10).await);
    let message = json!({"name": "orders.paid", "key": "o-1", "data": {"amount": 3}});
    let (status, first) = send(&api, &message, Some("k")).await;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    assert_eq!(first["name"], "orders.paid");
    assert_eq!(first["key"], "o-1");
    assert_eq!(first["data"], json!({"amount": 3}));
    let (status, again) = send(&api, &message, Some("k")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(again["id"], first["id"]);
    let other = json!({"name": "orders.paid", "key": "o-2"});
    let (status, body) = send(&api, &other, Some("k")).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    // An event's checks, the one rule for names among them (decision note 60).
    let cases = [
        (
            json!({"name": "orders:paid", "key": "k"}),
            StatusCode::BAD_REQUEST,
        ),
        (json!({"name": "paid", "key": ""}), StatusCode::BAD_REQUEST),
        (
            json!({"name": "paid", "key": "k", "data": "x".repeat(100)}),
            StatusCode::PAYLOAD_TOO_LARGE,
        ),
        (json!({"name": "paid"}), StatusCode::BAD_REQUEST),
    ];
    for (message, want) in cases {
        let (status, body) = send(&api, &message, None).await;
        assert_eq!(status, want, "{message}: {body}");
    }
}

#[tokio::test]
async fn a_deployment_without_a_sender_name_sends_nothing() {
    let api = router(state(None, 10).await);
    let (status, body) = send(&api, &json!({"name": "paid", "key": "k"}), None).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        body["error"],
        "this deployment sends no messages: set `[messages] sender` to the name it sends under"
    );
}

#[tokio::test]
async fn a_full_outbox_refuses_a_send_and_says_how_many_wait() {
    let api = router(state(Some("prod-eu"), 1).await);
    let (status, _) = send(&api, &json!({"name": "paid", "key": "a"}), None).await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, body) = send(&api, &json!({"name": "paid", "key": "b"}), None).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    let error = body["error"].as_str().unwrap();
    assert!(
        error.starts_with("the outbox holds 1 messages waiting for a postman"),
        "{error}"
    );
    assert!(error.contains("[messages] outbox_max"), "{error}");
}

#[tokio::test]
async fn the_postman_fetches_due_messages_and_acks_them() {
    let state = state(Some("prod-eu"), 10).await;
    let api = router(state.clone());
    let postman = mailbox(state);
    for key in ["a", "b", "c", "d"] {
        let (status, _) = send(&api, &json!({"name": "orders.paid", "key": key}), None).await;
        assert_eq!(status, StatusCode::CREATED);
    }
    // At most the batch (3), oldest first; the sender stamped by the postman, and the inbox's
    // most bytes, said.
    let (status, batch) = call(
        &postman,
        (Method::GET, &format!("{FETCH}&limit=10")),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{batch}");
    assert_eq!(batch["sender"], "prod-eu");
    assert_eq!(batch["inbox_max_bytes"], 64 * 1024 * 1024);
    let keys: Vec<&str> = batch["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["key"].as_str().unwrap())
        .collect();
    assert_eq!(keys, ["a", "b", "c"]);
    let ids: Vec<Json> = batch["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].clone())
        .collect();
    // Given out, they wait their next try: the next fetch gives the fourth.
    let (_, next) = call(&postman, (Method::GET, FETCH), None, None).await;
    assert_eq!(next["messages"].as_array().unwrap().len(), 1);
    assert_eq!(next["messages"][0]["key"], "d");
    let (status, acked) = call(
        &postman,
        (Method::POST, "/outbox/ack"),
        Some(&json!({"ids": ids})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{acked}");
    assert_eq!(acked["acked"], 3);
    let (_, again) = call(
        &postman,
        (Method::POST, "/outbox/ack"),
        Some(&json!({"ids": ids})),
        None,
    )
    .await;
    assert_eq!(again["acked"], 0);
    let (status, body) = call(
        &postman,
        (Method::POST, "/outbox/ack"),
        Some(&json!({"ids": ["not-a-uuid"]})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
}

#[tokio::test]
async fn a_deployment_without_a_sender_name_gives_the_postman_nothing() {
    let postman = mailbox(state(None, 10).await);
    let (status, batch) = call(&postman, (Method::GET, FETCH), None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(batch["sender"], Json::Null);
    assert_eq!(batch["messages"], json!([]));
}

#[tokio::test]
async fn a_delivery_stores_each_envelope_once_and_drops_what_isnt_an_event_here() {
    let state = state(None, 10).await;
    let state = state.clone().with_messages(Messages {
        batch: 10,
        ..state.messages
    });
    let api = router(state.clone());
    let postman = mailbox(state);
    let envelope = uuid::Uuid::now_v7().to_string();
    let delivery = json!({"messages": [
        {"id": envelope, "name": "orders.paid", "key": "o-1", "data": {"n": 1},
         "at": "2026-12-02T10:00:00Z", "federation": "acme-eu", "sender": "prod-eu"},
        {"id": uuid::Uuid::now_v7().to_string(), "name": "orders:paid", "key": "o-2",
         "at": "2026-12-02T10:00:00Z"},
        {"id": uuid::Uuid::now_v7().to_string(), "name": "orders.paid", "key": "o-3",
         "data": "x".repeat(100), "at": "2026-12-02T10:00:00Z"},
        {"id": uuid::Uuid::now_v7().to_string(), "name": "orders.paid", "key": "o-4",
         "at": "2026-12-02T10:00:00Z", "sender": "prod/eu"},
    ]});
    let (status, delivered) = call(&postman, (Method::POST, "/inbox"), Some(&delivery), None).await;
    assert_eq!(status, StatusCode::OK, "{delivered}");
    assert_eq!(
        delivered,
        json!({"stored": 1, "repeated": 0, "dropped": 3, "unaccepted": 0, "pushed_out": 0})
    );
    let (_, again) = call(&postman, (Method::POST, "/inbox"), Some(&delivery), None).await;
    assert_eq!(
        again,
        json!({"stored": 0, "repeated": 1, "dropped": 3, "unaccepted": 0, "pushed_out": 0})
    );
    let (_, listed) = call(
        &api,
        (Method::GET, "/api/v1/events?name=orders.paid"),
        None,
        None,
    )
    .await;
    let events = listed["events"].as_array().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["posted_by"], "message:acme-eu/prod-eu");
    assert_eq!(events[0]["key"], "o-1");
}

#[tokio::test]
async fn a_delivery_over_the_batch_is_refused() {
    let postman = mailbox(state(None, 10).await);
    let one = |key: &str| {
        json!({"id": uuid::Uuid::now_v7().to_string(), "name": "paid", "key": key,
               "at": "2026-12-02T10:00:00Z"})
    };
    let delivery = json!({"messages": [one("a"), one("b"), one("c"), one("d")]});
    let (status, body) = call(&postman, (Method::POST, "/inbox"), Some(&delivery), None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], "messages: 4 given, 3 at most at once");
}

#[tokio::test]
async fn the_mailbox_refuses_a_caller_not_proven_the_postman() {
    // Served without the port's proof: anyone else is refused, every route.
    let unproven = mailbox_router(state(Some("prod-eu"), 10).await);
    for (method, uri) in [
        (Method::GET, "/outbox"),
        (Method::POST, "/outbox/ack"),
        (Method::POST, "/inbox"),
        (Method::GET, "/listening"),
    ] {
        let (status, body) = call(&unproven, (method, uri), Some(&json!({})), None).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}");
        assert_eq!(
            body["error"],
            "the mailbox is for `schedr-postman` alone, proven by its certificate or token"
        );
    }
}

/// agy's review of M5.4b: an envelope ID is stored as one form of its UUID, whichever form it
/// came in: on SQLite, text compared byte for byte; on Postgres, a cast refusing `urn:uuid:`.
#[tokio::test]
async fn an_envelope_id_in_any_form_of_its_uuid_is_one_envelope() {
    let state = state(Some("prod-eu"), 10).await;
    let api = router(state.clone());
    let postman = mailbox(state);
    let id = uuid::Uuid::now_v7();
    let forms = [
        id.hyphenated().to_string(),
        id.hyphenated().to_string().to_uppercase(),
        id.simple().to_string(),
        id.urn().to_string(),
        id.braced().to_string(),
    ];
    for (i, form) in forms.iter().enumerate() {
        let delivery = json!({"messages": [{"id": form, "name": "paid", "key": "o-1",
            "at": "2026-12-02T10:00:00Z"}]});
        let (status, delivered) =
            call(&postman, (Method::POST, "/inbox"), Some(&delivery), None).await;
        assert_eq!(status, StatusCode::OK, "{form}: {delivered}");
        let stored = u64::from(i == 0);
        assert_eq!(delivered["stored"], stored, "{form}: {delivered}");
        assert_eq!(delivered["repeated"], 1 - stored, "{form}: {delivered}");
    }
    let (_, listed) = call(&api, (Method::GET, "/api/v1/events?name=paid"), None, None).await;
    assert_eq!(listed["events"].as_array().unwrap().len(), 1);
    // An ack in another form takes the message all the same.
    let (_, sent) = send(&api, &json!({"name": "paid", "key": "o-2"}), None).await;
    let upper = sent["id"].as_str().unwrap().to_uppercase();
    let (status, acked) = call(
        &postman,
        (Method::POST, "/outbox/ack"),
        Some(&json!({"ids": [upper]})),
        None,
    )
    .await;
    assert_eq!((status, acked["acked"].clone()), (StatusCode::OK, json!(1)));
}

/// agy's review of M5.4b: a message delivered is checked as an event posted here, its time too:
/// none far ahead (a run planned years on), none before year 1 (no database stores it).
#[tokio::test]
async fn a_message_delivered_with_a_time_an_event_cant_have_is_dropped() {
    let postman = mailbox(state(None, 10).await);
    let one = |key: &str, at: &str| json!({"id": uuid::Uuid::now_v7().to_string(), "name": "paid", "key": key, "at": at});
    let delivery = json!({"messages": [
        one("ahead", "2999-01-01T00:00:00Z"),
        one("year-0", "0000-01-01T00:00:00Z"),
        one("now", "2026-12-02T10:00:00Z"),
    ]});
    let (status, delivered) = call(&postman, (Method::POST, "/inbox"), Some(&delivery), None).await;
    assert_eq!(status, StatusCode::OK, "{delivered}");
    assert_eq!(
        delivered,
        json!({"stored": 1, "repeated": 0, "dropped": 2, "unaccepted": 0, "pushed_out": 0})
    );
}

/// agy's review of M5.4b: a retry with the same key and the same `at`, given to the nanosecond,
/// is the message queued (stored to the microsecond), not another one.
#[tokio::test]
async fn a_retry_with_a_time_finer_than_stored_is_the_same_message() {
    let api = router(state(Some("prod-eu"), 10).await);
    let message = json!({"name": "paid", "key": "o-1", "at": "2020-12-02T10:00:00.123456789Z"});
    let (status, first) = send(&api, &message, Some("k")).await;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    let (status, again) = send(&api, &message, Some("k")).await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again["id"], first["id"]);
    // Another time is another message.
    let other = json!({"name": "paid", "key": "o-1", "at": "2020-12-02T10:00:01Z"});
    let (status, _) = send(&api, &other, Some("k")).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

/// A message delivered says nothing of where it is local: the field is refused, so no header of
/// a message makes an event local (decision note 65).
#[tokio::test]
async fn a_delivery_cant_say_a_message_is_local_and_an_ack_takes_a_batch_at_most() {
    let postman = mailbox(state(None, 10).await);
    let delivery = json!({"messages": [{"id": uuid::Uuid::now_v7().to_string(), "name": "paid",
        "key": "o-1", "at": "2026-12-02T10:00:00Z", "local": true}]});
    let (status, body) = call(&postman, (Method::POST, "/inbox"), Some(&delivery), None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let ids: Vec<String> = (0..4).map(|_| uuid::Uuid::now_v7().to_string()).collect();
    let (status, body) = call(
        &postman,
        (Method::POST, "/outbox/ack"),
        Some(&json!({"ids": ids})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], "ids: 4 given, 3 at most at once");
}

/// agy's second review of M5.4b: every mailbox request is bounded by the delivery body limit, an
/// ack too (not by the framework's default).
#[tokio::test]
async fn an_ack_is_bounded_by_the_mailbox_body_limit() {
    let state = state(None, 10).await;
    let small = state.clone().with_messages(Messages {
        body: 64,
        batch: 100,
        ..state.messages
    });
    let postman = mailbox(small);
    let ids: Vec<String> = (0..3).map(|_| uuid::Uuid::now_v7().to_string()).collect();
    let (status, _) = call(
        &postman,
        (Method::POST, "/outbox/ack"),
        Some(&json!({"ids": ids})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
}

/// agy's second review of M5.4b: why a delivered message was dropped is logged masked, as its
/// name is: a secret in a name or a sender isn't written out.
#[tokio::test]
async fn a_dropped_message_is_logged_masked() {
    use std::sync::{Arc, Mutex};
    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let buffer = Buffer::default();
    let writer = buffer.clone();
    let writer_extra = writer.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(move || writer.clone())
        .finish();
    // B316 (Grok's analysis): the callsite cache is process-wide. With one dispatcher, the
    // first thread to drop a message (other tests here, with no subscriber) caches this
    // `warn!` as never and the buffer stays empty. A second dispatcher makes tracing ask every
    // subscriber; this one enables the line, and only this thread's default writes it.
    let extra = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(move || writer_extra.clone())
        .finish();
    let _extra = tracing::Dispatch::new(extra);
    let _logging = tracing::subscriber::set_default(subscriber);
    let postman = mailbox(state(None, 10).await);
    let delivery = json!({"messages": [
        {"id": uuid::Uuid::now_v7().to_string(), "name": "postgres://etl:hunter2@db/dw",
         "key": "o-1", "at": "2026-12-02T10:00:00Z"},
        {"id": uuid::Uuid::now_v7().to_string(), "name": "paid", "key": "o-2",
         "at": "2026-12-02T10:00:00Z", "sender": "password=hunter2"},
    ]});
    let (status, delivered) = call(&postman, (Method::POST, "/inbox"), Some(&delivery), None).await;
    assert_eq!(
        (status, delivered["dropped"].clone()),
        (StatusCode::OK, json!(2))
    );
    let logged = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
    assert_eq!(logged.matches("dropped").count(), 2, "{logged}");
    assert!(!logged.contains("hunter2"), "{logged}");
}

/// Decision note 54: a message no DAG here takes is dropped, still taken, and counted apart.
#[tokio::test]
async fn a_message_no_dag_here_takes_is_counted_as_unaccepted() {
    let postman = mailbox(state(None, 10).await);
    let delivery = json!({"messages": [
        {"id": uuid::Uuid::now_v7().to_string(), "name": "nobody.listens", "key": "o-1",
         "at": "2026-12-02T10:00:00Z", "federation": "acme-eu", "sender": "prod-eu", "own": true},
        {"id": uuid::Uuid::now_v7().to_string(), "name": "orders.paid", "key": "o-1",
         "at": "2026-12-02T10:00:00Z", "sender": "prod-eu"},
    ]});
    let (status, delivered) = call(&postman, (Method::POST, "/inbox"), Some(&delivery), None).await;
    assert_eq!(status, StatusCode::OK, "{delivered}");
    // The second names a sender without its federation: half a stamp, refused (decision note 75).
    assert_eq!(
        delivered,
        json!({"stored": 0, "repeated": 0, "dropped": 1, "unaccepted": 1, "pushed_out": 0})
    );
}

/// Decision note 80: the fetch takes the postman's lease; the same postman's other copy is told
/// who holds it until when, and gets no messages; the batch says what this deployment listens to.
#[tokio::test]
async fn a_fetch_takes_the_postmans_lease_and_its_other_copy_is_told_who_holds_it() {
    let state = state(Some("prod-eu"), 10).await;
    let api = router(state.clone());
    let postman = mailbox(state);
    let (status, _) = send(&api, &json!({"name": "orders.paid", "key": "a"}), None).await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, held) = call(&postman, (Method::GET, OTHER_COPY), None, None).await;
    assert_eq!(status, StatusCode::OK, "the first to ask takes it: {held}");
    let (status, held) = call(&postman, (Method::GET, FETCH), None, None).await;
    assert_eq!(status, StatusCode::CONFLICT, "{held}");
    assert_eq!(held["holder"], "00000000-0000-4000-8000-00000000000b");
    assert!(held["until"].is_string(), "{held}");
    assert!(
        held.get("messages").is_none(),
        "no messages to a copy without the lease"
    );
    let (status, batch) = call(&postman, (Method::GET, OTHER_COPY), None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        batch["listening"],
        json!([
            {"listened": "orders.", "messages": ["anyone"]},
            {"listened": "paid", "messages": ["anyone"]},
        ])
    );
}

/// Decision note 80: a fetch names its postman, copy (a UUID) and version, each checked.
#[tokio::test]
async fn a_fetch_without_its_postman_copy_or_version_is_refused_saying_which() {
    let postman = mailbox(state(Some("prod-eu"), 10).await);
    for (uri, says) in [
        ("/outbox", "a fetch names its `postman`"),
        (
            "/outbox?postman=p1&copy=00000000-0000-4000-8000-00000000000a",
            "names its `version`",
        ),
        (
            "/outbox?postman=p1&copy=c1&version=1",
            "the fetch's `copy` is a UUID",
        ),
        (
            "/outbox?postman=%20&copy=00000000-0000-4000-8000-00000000000a&version=1",
            "the fetch's `postman` ` ` contains ` `",
        ),
        (
            "/outbox?postman=p&copy=00000000-0000-4000-8000-00000000000a&version=1&federation=",
            "the fetch's `federation` is empty",
        ),
    ] {
        let (status, body) = call(&postman, (Method::GET, uri), None, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        let error = body["error"].as_str().unwrap();
        assert!(error.contains(says), "{uri}: {error}");
    }
}

/// Decision note 80: `GET /listening` with an `ETag`; asked again with it, unchanged, `304`;
/// changed, the new list under a new tag.
#[tokio::test]
async fn the_listening_is_served_with_an_etag_and_unchanged_is_a_304() {
    let state = state(None, 10).await;
    let db = state.db.clone();
    let postman = mailbox(state);
    let get = |tag: Option<String>| {
        let postman = postman.clone();
        async move {
            let mut request = Request::builder().method(Method::GET).uri("/listening");
            if let Some(tag) = tag {
                request = request.header("if-none-match", tag);
            }
            let response = postman
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = response.status();
            let tag = response
                .headers()
                .get("etag")
                .map(|t| t.to_str().unwrap().to_owned());
            let body = response.into_body().collect().await.unwrap().to_bytes();
            (status, tag, body)
        }
    };
    let (status, tag, body) = get(None).await;
    assert_eq!(status, StatusCode::OK);
    let view: Json = serde_json::from_slice(&body).unwrap();
    assert_eq!(view["listening"][0]["listened"], "orders.");
    let tag = tag.unwrap();
    let (status, again, body) = get(Some(tag.clone())).await;
    assert_eq!(status, StatusCode::NOT_MODIFIED);
    assert_eq!(again.as_deref(), Some(tag.as_str()));
    assert!(body.is_empty());
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query("DELETE FROM event_listeners WHERE listened = 'paid'")
        .execute(pool)
        .await
        .unwrap();
    let (status, changed, _) = get(Some(tag.clone())).await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(changed.unwrap(), tag);
}

/// Decision note 68: the ack names which of its ids no deployment listened to; one it doesn't
/// ack is refused; the listening says what one delivery may carry (decision note 80).
#[tokio::test]
async fn an_ack_names_its_unheard_ids_among_its_own_and_the_listening_its_limits() {
    let state = state(Some("prod-eu"), 10).await;
    let api = router(state.clone());
    let postman = mailbox(state);
    let (_, sent) = send(&api, &json!({"name": "orders.paid", "key": "a"}), None).await;
    let id = sent["id"].clone();
    let other = "00000000-0000-4000-8000-000000000001";
    let (status, body) = call(
        &postman,
        (Method::POST, "/outbox/ack"),
        Some(&json!({"ids": [id], "unheard": [other]})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("isn't one of the ids acked")
    );
    let (status, acked) = call(
        &postman,
        (Method::POST, "/outbox/ack"),
        Some(&json!({"ids": [id], "unheard": [id]})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{acked}");
    assert_eq!(acked["acked"], 1);
    let (status, listening) = call(&postman, (Method::GET, "/listening"), None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listening["inbox_max_messages"], 3);
    assert_eq!(listening["inbox_max_bytes"], 64 * 1024 * 1024);
}

/// agy's review of M5.4d: what a fetch says of the postman is a name as `[postman] id` is, a
/// printable version, a copy in its one written form, never stored as it came.
#[tokio::test]
async fn a_fetchs_introduction_is_checked_and_its_copy_written_one_way() {
    let state = state(Some("prod-eu"), 10).await;
    let db = state.db.clone();
    let postman = mailbox(state);
    let long = "p".repeat(201);
    for (uri, says) in [
        (
            format!("/outbox?postman={long}&copy=00000000-0000-4000-8000-00000000000a&version=1"),
            "at most 200",
        ),
        (
            "/outbox?postman=p1&copy=00000000-0000-4000-8000-00000000000a&version=1%0A".to_owned(),
            "`version` is printable",
        ),
        (
            "/outbox?postman=p1&copy=00000000-0000-4000-8000-00000000000a&version=1&federation=a.b"
                .to_owned(),
            "the fetch's `federation` `a.b` contains `.`",
        ),
    ] {
        let (status, body) = call(&postman, (Method::GET, &uri), None, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        assert!(
            body["error"].as_str().unwrap().contains(says),
            "{uri}: {body}"
        );
    }
    let upper = "/outbox?postman=p1&copy=00000000-0000-4000-8000-00000000000A&version=1";
    let lower = "/outbox?postman=p1&copy=00000000-0000-4000-8000-00000000000a&version=1";
    assert_eq!(
        call(&postman, (Method::GET, upper), None, None).await.0,
        StatusCode::OK
    );
    assert_eq!(
        call(&postman, (Method::GET, lower), None, None).await.0,
        StatusCode::OK,
        "the same copy, however its UUID is written"
    );
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    let holder: String = sqlx::query_scalar("SELECT holder FROM postman_leases")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(holder, "00000000-0000-4000-8000-00000000000a");
}

/// agy's review of M5.4d: `unheard` names each of the acked ids once; repeats are one.
#[tokio::test]
async fn an_acks_unheard_repeated_counts_once() {
    let state = state(Some("prod-eu"), 10).await;
    let api = router(state.clone());
    let postman = mailbox(state);
    let (_, sent) = send(&api, &json!({"name": "orders.paid", "key": "a"}), None).await;
    let id = sent["id"].clone();
    let (status, acked) = call(
        &postman,
        (Method::POST, "/outbox/ack"),
        Some(&json!({"ids": [id], "unheard": [id, id, id]})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{acked}");
    assert_eq!(acked["acked"], 1);
}

/// Decision notes 90, 94 and 95: a postman's report kept per copy, its federation and version
/// with it, and shown with the postmen fetching on the deployment's view; a report that isn't
/// one, or names no postman, refused.
#[tokio::test]
async fn a_postmans_report_is_kept_per_copy_and_shown_on_the_deployment() {
    let state = state(Some("prod-eu"), 10).await;
    let api = router(state.clone());
    let mail = mailbox(state);
    let (status, _) = call(&mail, (Method::GET, FETCH), None, None).await;
    assert_eq!(status, StatusCode::OK);
    let report = json!({
        "to": "prod-eu",
        "deployments": ["prod-eu", "prod-us"],
        "buses": [{"name": "main", "kind": "kafka", "brokers": ["k:9092"], "prefix": "schedr-"}],
        "peers": [{"name": "globex", "fingerprints": ["ab12cd34"]}],
        "listening": [{"deployment": "prod-us", "listening": [{"listened": "orders.", "messages": ["anyone"]}]}],
        "counts": [{"name": "orders.paid", "from_deployment": "prod-eu", "taken": 3, "delivered": 6}],
        "unverified": [{"bus": "main", "why": "unsigned", "count": 1}],
    });
    let at = |copy: char| {
        format!(
            "/outbox/report?postman=p1&copy=00000000-0000-4000-8000-00000000000{copy}&version=1.4.0&federation=acme"
        )
    };
    for copy in ['a', 'b'] {
        let (status, body) = call(&mail, (Method::POST, &at(copy)), Some(&report), None).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    }
    let (status, view) = call(&api, (Method::GET, "/api/v1/deployment"), None, None).await;
    assert_eq!(status, StatusCode::OK, "{view}");
    assert_eq!(view["postmen"][0]["postman"], "p1");
    assert_eq!(view["postmen"][0]["federation"], "acme");
    let reports = view["postman_reports"].as_array().unwrap();
    assert_eq!(reports.len(), 2, "one per copy");
    assert_eq!(reports[0]["federation"], "acme");
    assert_eq!(reports[0]["version"], "1.4.0");
    assert_eq!(reports[0]["report"], report);
    // A field another version adds is ignored, a list it leaves out empty (agy's review of
    // M5.4f); a field of the wrong kind refused.
    let (status, body) = call(
        &mail,
        (Method::POST, &at('c')),
        Some(&json!({"surprise": 1})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let refused = [
        (at('a'), json!({"deployments": "not a list"})),
        (
            "/outbox/report?copy=00000000-0000-4000-8000-00000000000a&version=1".to_owned(),
            report.clone(),
        ),
    ];
    for (uri, body) in refused {
        let (status, answer) = call(&mail, (Method::POST, &uri), Some(&body), None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri} {body}: {answer}");
    }
}

/// agy's second review of M5.4f: a copy's report is kept the hour its counts cover, not the
/// outbox's age: a copy gone (a restarted postman takes a new one) is forgotten when a report
/// comes an hour later; one leniently read is shown.
#[tokio::test]
async fn a_gone_copys_report_is_forgotten_after_an_hour() {
    let mut early = state(Some("prod-eu"), 10).await;
    early.clock = || "2026-12-05T10:00:00Z".parse().unwrap();
    let mut late = early.clone();
    late.clock = || "2026-12-05T11:00:01Z".parse().unwrap();
    let at = |copy: char| {
        format!(
            "/outbox/report?postman=p1&copy=00000000-0000-4000-8000-00000000000{copy}&version=1.4.0"
        )
    };
    let lenient = json!({"to": "prod-eu", "surprise": 1});
    let (status, _) = call(
        &mailbox(early),
        (Method::POST, &at('a')),
        Some(&lenient),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let api = router(late.clone());
    let (_, view) = call(&api, (Method::GET, "/api/v1/deployment"), None, None).await;
    assert_eq!(
        view["postman_reports"][0]["report"]["to"], "prod-eu",
        "{view}"
    );
    let (status, _) = call(
        &mailbox(late),
        (Method::POST, &at('b')),
        Some(&lenient),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (_, view) = call(&api, (Method::GET, "/api/v1/deployment"), None, None).await;
    let copies: Vec<&str> = view["postman_reports"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r["copy"].as_str())
        .collect();
    assert_eq!(copies, ["00000000-0000-4000-8000-00000000000b"], "{view}");
}

/// Decision note 97: a postman reads back its copies' reports from its deployment, only its own.
#[tokio::test]
async fn a_postman_reads_back_its_copies_reports() {
    let state = state(Some("prod-eu"), 10).await;
    let mail = mailbox(state);
    let report = json!({"to": "prod-eu"});
    for (postman, copy) in [("p1", 'a'), ("p1", 'b'), ("p2", 'c')] {
        let uri = format!(
            "/outbox/report?postman={postman}&copy=00000000-0000-4000-8000-00000000000{copy}&version=1.4.0"
        );
        let (status, _) = call(&mail, (Method::POST, &uri), Some(&report), None).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }
    let (status, read) = call(
        &mail,
        (Method::GET, "/outbox/reports?postman=p1"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{read}");
    let copies: Vec<&str> = read
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r["copy"].as_str())
        .collect();
    assert_eq!(
        copies,
        [
            "00000000-0000-4000-8000-00000000000a",
            "00000000-0000-4000-8000-00000000000b"
        ]
    );
    let (status, _) = call(
        &mail,
        (Method::GET, "/outbox/reports?postman=a%20b"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// Decision 556: annotations are checked as they are sent, given to the postman with the message,
/// and no event's.
#[tokio::test]
async fn a_messages_annotations_are_checked_and_given_to_the_postman() {
    let state = state(Some("prod-eu"), 10).await;
    let (api, post) = (router(state.clone()), mailbox(state));
    let message = json!({"name": "orders.paid", "key": "o-1", "annotations": {"trace.id": "ab"}});
    let (status, sent) = send(&api, &message, None).await;
    assert_eq!(status, StatusCode::CREATED, "{sent}");
    assert_eq!(sent["annotations"], json!({"trace.id": "ab"}));
    let (_, batch) = call(&post, (Method::GET, FETCH), None, None).await;
    assert_eq!(
        batch["messages"][0]["annotations"],
        json!({"trace.id": "ab"})
    );
    let bad = json!({"name": "a", "key": "k", "annotations": {"a b": "x"}});
    let (status, body) = send(&api, &bad, None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.to_string().contains("annotation `a b`"), "{body}");
    let (status, body) = call(&api, (Method::POST, "/api/v1/events"), Some(&message), None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "an event has none: {body}");
}
