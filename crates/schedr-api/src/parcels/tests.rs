use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use pretty_assertions::assert_eq;
use schedr_db::Database;
use schedr_model::DagId;
use schedr_model::RunId;
use serde_json::{Value as Json, json};
use tower::ServiceExt;

use crate::auth::ProvenPostman;
use crate::messages::mailbox_router;
use crate::router;
use crate::state::{ApiState, Messages};

/// The time these tests' deployments go by, before the deadlines written in them.
fn today() -> jiff::Timestamp {
    "2026-12-07T10:00:00Z".parse().unwrap()
}

/// A deployment sending as `sender`; its DAG `intake` reads the depot `orders` from `acme-us/*`.
async fn state(sender: Option<&str>, outbox_max: u64) -> ApiState {
    let parcels = crate::state::Parcels {
        outbox_max,
        ..crate::state::Parcels::default()
    };
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query("INSERT INTO dags (dag_id, first_seen_at) VALUES ('intake', '2026-12-07')")
        .execute(pool)
        .await
        .unwrap();
    db.set_depot_readers(
        &DagId::new("intake").unwrap(),
        &[schedr_db::parcels::DepotReader {
            depot: "orders".to_owned(),
            senders: vec![schedr_model::parcels::SenderPattern::new("acme-us/*").unwrap()],
            read_by: schedr_db::parcels::ReadBy::All,
        }],
    )
    .await
    .unwrap();
    let mut state = ApiState::new(db, Some("x-forwarded-user".to_owned()))
        .with_max_event_size(64)
        .with_messages(Messages {
            sender: sender.map(str::to_owned),
            batch: 3,
            ..Messages::default()
        })
        .with_parcels(parcels);
    state.clock = today;
    state
}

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

const OUT: &str = "/parcels/out?postman=p1&copy=00000000-0000-4000-8000-00000000000a\
    &version=1.4.0&federation=acme-us";

async fn send(app: &Router, body: &Json, key: Option<&str>) -> (StatusCode, Json) {
    call(app, (Method::POST, "/api/v1/parcels"), Some(body), key).await
}

#[tokio::test]
async fn a_parcel_is_queued_once_per_key_and_given_out_until_its_receipt() {
    let sending = state(Some("prod-us"), 10).await;
    let api = router(sending.clone());
    let post = mailbox(sending);
    let parcel =
        json!({"to": "acme-eu/prod-eu", "depot": "orders", "key": "o-1", "data": {"n": 1}});
    let (status, sent) = send(&api, &parcel, Some("k")).await;
    assert_eq!(status, StatusCode::CREATED, "{sent}");
    assert_eq!(sent["state"], "sending");
    assert_eq!(sent["to"], "acme-eu/prod-eu");
    let (status, again) = send(&api, &parcel, Some("k")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(again["id"], sent["id"]);
    let id = sent["id"].as_str().unwrap();
    // The postman takes it whole.
    let (status, batch) = call(&post, (Method::GET, OUT), None, None).await;
    assert_eq!(status, StatusCode::OK, "{batch}");
    assert_eq!(batch["sender"], "prod-us");
    assert_eq!(batch["items"][0]["kind"], "parcel");
    assert_eq!(batch["items"][0]["id"], id);
    assert_eq!(batch["items"][0]["depot"], "orders");
    // A `delivered` receipt from its addressee: no more repeats.
    let receipt = json!({"receipts": [{"parcel_id": id, "said": "delivered",
        "federation": "acme-eu", "sender": "prod-eu", "postman": "eu-post",
        "at": "2026-12-07T10:00:00Z"}]});
    let (status, kept) = call(
        &post,
        (Method::POST, "/parcels/receipts"),
        Some(&receipt),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{kept}");
    assert_eq!(kept["kept"], json!([true]));
    let (status, shown) = call(
        &api,
        (Method::GET, &format!("/api/v1/parcels/{id}")),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(shown["state"], "delivered");
    assert_eq!(shown["receipts"][0]["from"], "acme-eu/prod-eu");
}

#[tokio::test]
async fn a_send_is_checked_and_refused_saying_why() {
    let api = router(state(Some("prod-us"), 10).await);
    let cases = [
        (
            json!({"to": "acme-eu", "depot": "orders"}),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({"to": "*/prod-eu", "depot": "orders"}),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({"to": "acme-eu/prod-eu", "depot": "or*ders"}),
            StatusCode::BAD_REQUEST,
        ),
        (json!({"to": "acme-eu/prod-eu"}), StatusCode::BAD_REQUEST),
        (
            json!({"to": "a/b", "depot": "d", "wait_for": "opened"}),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({"to": "a/b", "depot": "d", "data": "x".repeat(100)}),
            StatusCode::PAYLOAD_TOO_LARGE,
        ),
        (
            json!({"reply_to": "00000000-0000-4000-8000-000000000001"}),
            StatusCode::NOT_FOUND,
        ),
        (
            json!({"reply_to": "x", "to": "a/b"}),
            StatusCode::BAD_REQUEST,
        ),
    ];
    for (parcel, want) in cases {
        let (status, body) = send(&api, &parcel, None).await;
        assert_eq!(status, want, "{parcel}: {body}");
    }
    let quiet = router(state(None, 10).await);
    let (status, body) = send(&quiet, &json!({"to": "a/b", "depot": "d"}), None).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
}

#[tokio::test]
async fn a_full_outbox_refuses_a_parcel() {
    let api = router(state(Some("prod-us"), 1).await);
    let parcel = json!({"to": "a/b", "depot": "d"});
    assert_eq!(send(&api, &parcel, None).await.0, StatusCode::CREATED);
    let (status, body) = send(&api, &parcel, None).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
}

#[tokio::test]
async fn a_delivery_is_answered_item_by_item_with_states_hints_and_refusals() {
    let post = mailbox(state(Some("prod-eu"), 10).await);
    let item = |id: &str, kind: &str, depot: Option<&str>, sender: &str| {
        json!({"kind": kind, "id": id, "federation": "acme-us", "sender": sender,
            "depot": depot, "data": if kind == "probe" { Json::Null } else { json!({"n": 1}) },
            "deadline": "2026-12-08T00:00:00Z"})
    };
    let first = "00000000-0000-4000-8000-000000000001";
    let delivery = json!({"items": [
        item(first, "parcel", Some("orders"), "prod-us"),
        item("00000000-0000-4000-8000-000000000002", "parcel", Some("invoices"), "prod-us"),
        item("not-a-uuid", "parcel", Some("orders"), "prod-us"),
    ]});
    let (status, answered) =
        call(&post, (Method::POST, "/parcels/in"), Some(&delivery), None).await;
    assert_eq!(status, StatusCode::OK, "{answered}");
    let said: Vec<(&str, Option<&str>)> = answered["answers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| (a["said"].as_str().unwrap(), a["reason"].as_str()))
        .collect();
    assert_eq!(said[0], ("delivered", None));
    assert_eq!(said[1], ("not_here", Some("no_depot")));
    // Its own word, never a Parcel's `refused` (decision 557).
    assert_eq!(said[2].0, "unreadable");
    // Every repeat or probe is answered with its state.
    let again = json!({"items": [item(first, "probe", None, "prod-us"), item(first, "parcel", Some("orders"), "prod-us")]});
    let (_, answered) = call(&post, (Method::POST, "/parcels/in"), Some(&again), None).await;
    assert_eq!(answered["answers"][0]["said"], "delivered");
    assert_eq!(answered["answers"][1]["said"], "delivered");
    assert_eq!(answered["answers"][0]["id"], first);
    // A batch past the mailbox's most is refused whole.
    let probe = item(first, "probe", None, "prod-us");
    let many = json!({"items": vec![probe; 4]});
    let (status, _) = call(&post, (Method::POST, "/parcels/in"), Some(&many), None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn a_reply_to_a_received_parcel_goes_back_to_its_sender_with_in_reply_to() {
    let receiving = state(Some("prod-eu"), 10).await;
    let api = router(receiving.clone());
    let post = mailbox(receiving);
    let first = "00000000-0000-4000-8000-000000000001";
    let delivery = json!({"items": [{"kind": "parcel", "id": first, "federation": "acme-us",
        "sender": "prod-us", "depot": "orders", "data": 1, "deadline": "2026-12-08T00:00:00Z"}]});
    call(&post, (Method::POST, "/parcels/in"), Some(&delivery), None).await;
    let (status, reply) = send(
        &api,
        &json!({"reply_to": first, "data": {"ok": true}}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{reply}");
    assert_eq!(reply["to"], "acme-us/prod-us");
    assert_eq!(reply["in_reply_to"], first);
    assert_eq!(reply.get("depot"), None);
    let (_, batch) = call(&post, (Method::GET, OUT), None, None).await;
    assert_eq!(batch["items"][0]["kind"], "reply");
}

#[tokio::test]
async fn receipts_are_checked_and_ones_about_others_parcels_ignored() {
    let post = mailbox(state(Some("prod-us"), 10).await);
    let receipt = |said: &str, sender: &str| {
        json!({"parcel_id": "00000000-0000-4000-8000-000000000001", "said": said,
            "federation": "acme-eu", "sender": sender, "postman": "p", "at": "2026-12-07T10:00:00Z"})
    };
    let (status, kept) = call(
        &post,
        (Method::POST, "/parcels/receipts"),
        Some(&json!({"receipts": [receipt("delivered", "prod-eu")]})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(kept["kept"], json!([false]));
    for bad in [receipt("Opened up", "prod-eu"), receipt("read", "prod eu")] {
        let (status, body) = call(
            &post,
            (Method::POST, "/parcels/receipts"),
            Some(&json!({"receipts": [bad]})),
            None,
        )
        .await;
        // Refused alone, not the batch (agy's review of M5.5c1).
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["kept"], json!([false]), "{body}");
    }
}

#[tokio::test]
async fn the_parcel_paths_are_the_postmans_alone() {
    let app = mailbox_router(state(Some("prod-us"), 10).await);
    for (method, path) in [
        (Method::GET, OUT),
        (Method::POST, "/parcels/in"),
        (Method::POST, "/parcels/receipts"),
    ] {
        let (status, _) = call(&app, (method, path), Some(&json!({})), None).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}");
    }
}

/// A Parcel's data is any JSON, `null` too, which an absent `data` reads as: delivered, stored.
#[tokio::test]
async fn a_parcel_delivered_with_null_data_is_stored() {
    let post = mailbox(state(Some("prod-eu"), 10).await);
    let delivery = json!({"items": [{"kind": "parcel", "id": "00000000-0000-4000-8000-000000000001",
        "federation": "acme-us", "sender": "prod-us", "depot": "orders", "data": null,
        "deadline": "2026-12-08T00:00:00Z"}]});
    let (status, answered) =
        call(&post, (Method::POST, "/parcels/in"), Some(&delivery), None).await;
    assert_eq!(status, StatusCode::OK, "{answered}");
    assert_eq!(answered["answers"][0]["said"], "delivered", "{answered}");
}

/// Decision 131 (agy's review of M5.5c1): the API shows a Parcel's data, key and reasons masked.
#[tokio::test]
async fn a_parcel_is_shown_masked() {
    let api = router(state(Some("prod-us"), 10).await);
    let parcel = json!({"to": "a/b", "depot": "d", "key": "token=s3cr3t",
        "data": {"password": "s3cr3t"}});
    let (status, sent) = send(&api, &parcel, None).await;
    assert_eq!(status, StatusCode::CREATED, "{sent}");
    let shown = sent.to_string();
    assert!(!shown.contains("s3cr3t"), "{shown}");
}

/// agy's review of M5.5c1: one receipt that can't be kept is refused alone, the rest taken; a
/// time before year 1 is refused as an event's is.
#[tokio::test]
async fn a_bad_receipt_is_refused_alone() {
    let sending = state(Some("prod-us"), 10).await;
    let (api, post) = (router(sending.clone()), mailbox(sending));
    let (status, sent) = send(
        &api,
        &json!({"to": "acme-eu/prod-eu", "depot": "orders", "data": 1}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{sent}");
    let id = sent["id"].as_str().unwrap().to_owned();
    let receipt = |said: &str, at: &str| {
        json!({"parcel_id": id, "said": said, "federation": "acme-eu", "sender": "prod-eu",
            "postman": "p", "at": at})
    };
    // agy's second review of M5.5c: an empty DAG would take the Parcel's own receipt's place.
    let mut empty_dag = receipt("read", "2026-12-07T10:00:00Z");
    empty_dag["dag"] = json!("");
    let (status, kept) = call(
        &post,
        (Method::POST, "/parcels/receipts"),
        Some(&json!({"receipts": [
            receipt("read", "0000-06-01T00:00:00Z"),
            empty_dag,
            receipt("delivered", "2026-12-07T10:00:00Z"),
        ]})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{kept}");
    assert_eq!(kept["kept"], json!([false, false, true]));
    let (_, shown) = call(
        &api,
        (Method::GET, &format!("/api/v1/parcels/{id}")),
        None,
        None,
    )
    .await;
    assert_eq!(shown["state"], "delivered", "{shown}");
    // A word this version doesn't know is kept as a hint, its DAG left out (decision note 130);
    // what isn't a word is refused alone.
    let mut newer = receipt("opened", "2026-12-07T10:00:00Z");
    newer["dag"] = json!("intake");
    newer["reason"] = json!("soon");
    let (status, kept) = call(
        &post,
        (Method::POST, "/parcels/receipts"),
        Some(&json!({"receipts": [newer, receipt("Opened!", "2026-12-07T10:00:00Z")]})),
        None,
    )
    .await;
    assert_eq!(
        (status, &kept["kept"]),
        (StatusCode::OK, &json!([true, false])),
        "{kept}"
    );
    let shown_at = format!("/api/v1/parcels/{id}");
    let (_, shown) = call(&api, (Method::GET, &shown_at), None, None).await;
    assert_eq!(shown["state"], "delivered", "{shown}");
    let hint = shown["receipts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["said"] == "opened");
    let hint = hint.unwrap();
    assert_eq!(
        (&hint["reason"], &hint["dag"]),
        (&json!("soon"), &Json::Null),
        "{shown}"
    );
}

/// Decision note 104: an answer lists each DAG's copy that is done.
#[tokio::test]
async fn an_answer_lists_the_copies_done() {
    let receiving = state(Some("prod-eu"), 10).await;
    let post = mailbox(receiving.clone());
    let id = "00000000-0000-4000-8000-000000000001";
    let item = json!({"kind": "parcel", "id": id, "federation": "acme-us", "sender": "prod-us",
        "depot": "orders", "data": 1, "deadline": "2026-12-08T00:00:00Z"});
    call(
        &post,
        (Method::POST, "/parcels/in"),
        Some(&json!({"items": [item]})),
        None,
    )
    .await;
    let schedr_db::database::Pool::Sqlite(pool) = receiving.db.pool() else {
        unreachable!()
    };
    sqlx::query("UPDATE parcel_copies SET state = 'read'")
        .execute(pool)
        .await
        .unwrap();
    let probe = json!({"kind": "probe", "id": id, "federation": "acme-us", "sender": "prod-us",
        "deadline": "2026-12-08T00:00:00Z"});
    let (_, answered) = call(
        &post,
        (Method::POST, "/parcels/in"),
        Some(&json!({"items": [probe]})),
        None,
    )
    .await;
    assert_eq!(answered["answers"][0]["said"], "read", "{answered}");
    assert_eq!(
        answered["answers"][0]["copies"],
        json!([{"dag": "intake", "said": "read"}])
    );
}

/// Decision note 109 (Grok's security review of M5.5c): a Parcel whose deadline lies further
/// than `[parcels] longest_wait` (7 days) and the skew margin from its arrival is answered not
/// here (`too_far`) and never stored; one within it is stored.
#[tokio::test]
async fn a_deadline_further_than_the_longest_wait_is_refused() {
    let receiving = state(Some("prod-eu"), 10).await;
    let post = mailbox(receiving.clone());
    let now = today();
    let item = |id: &str, days: i64| {
        json!({"kind": "parcel", "id": id, "federation": "acme-us", "sender": "prod-us",
            "depot": "orders", "data": 1,
            "deadline": now.checked_add(jiff::SignedDuration::from_hours(24 * days)).unwrap()})
    };
    let (status, answered) = call(
        &post,
        (Method::POST, "/parcels/in"),
        Some(&json!({"items": [
            item("00000000-0000-4000-8000-000000000001", 30),
            item("00000000-0000-4000-8000-000000000002", 7),
        ]})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{answered}");
    let said: Vec<(&str, Option<&str>)> = answered["answers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| (a["said"].as_str().unwrap(), a["reason"].as_str()))
        .collect();
    assert_eq!(said, [("not_here", Some("too_far")), ("delivered", None)]);
    let schedr_db::database::Pool::Sqlite(pool) = receiving.db.pool() else {
        unreachable!()
    };
    let stored: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM depot_parcels")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(stored, 1);
}

/// Decision note 110: Parcels of one ID from two senders are two; a reply naming the ID alone
/// is refused, naming them, never sent to a guess.
#[tokio::test]
async fn a_reply_to_an_id_two_senders_used_is_refused() {
    let receiving = state(Some("prod-eu"), 10).await;
    let (api, post) = (router(receiving.clone()), mailbox(receiving.clone()));
    let id = "00000000-0000-4000-8000-000000000001";
    let deadline = today()
        .checked_add(jiff::SignedDuration::from_hours(24))
        .unwrap();
    let item = |sender: &str| {
        json!({"kind": "parcel", "id": id, "federation": "acme-us", "sender": sender,
            "depot": "orders", "data": 1, "deadline": deadline})
    };
    let (_, answered) = call(
        &post,
        (Method::POST, "/parcels/in"),
        Some(&json!({"items": [item("prod-us"), item("prod-us2")]})),
        None,
    )
    .await;
    assert_eq!(answered["answers"][0]["said"], "delivered", "{answered}");
    assert_eq!(answered["answers"][1]["said"], "delivered", "{answered}");
    let (status, refused) = send(&api, &json!({"reply_to": id, "data": 2}), None).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{refused}");
    // Both named, nothing more implied (agy's fifth review of M5.5c).
    assert!(
        refused
            .to_string()
            .contains("several senders (acme-us/prod-us, acme-us/prod-us2):"),
        "{refused}"
    );
    // A third: named too, past two only said to be more.
    let (_, _) = call(
        &post,
        (Method::POST, "/parcels/in"),
        Some(&json!({"items": [item("prod-us3")]})),
        None,
    )
    .await;
    let (_, refused) = send(&api, &json!({"reply_to": id, "data": 2}), None).await;
    assert!(
        refused
            .to_string()
            .contains("(acme-us/prod-us, acme-us/prod-us2 and more):"),
        "{refused}"
    );
    let schedr_db::database::Pool::Sqlite(pool) = receiving.db.pool() else {
        unreachable!()
    };
    let queued: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM parcels_out")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(queued, 0);
}

/// `parcels/addressing/id`, `parcels/replies/box`: a task's Parcel, as the master's router
/// gives it, is stored under the ID the master computed, with its run (whose end closes its
/// reply box); sent again, it is the same Parcel.
#[tokio::test]
async fn a_tasks_parcel_is_stored_under_the_masters_id_with_its_run() {
    let sending = state(Some("prod-us"), 10).await;
    let db = sending.db.clone();
    let id = "0193a000-0000-8000-8000-0000000000d1";
    let run = "0193a000-0000-7000-8000-0000000000aa";
    let api = router(sending).layer(axum::middleware::map_request(
        move |mut request: axum::extract::Request| async move {
            request.extensions_mut().insert(crate::parcels::TaskParcel {
                id: id.to_owned(),
                run_id: RunId::new(run.to_owned()),
            });
            request
        },
    ));
    let parcel = json!({"to": "acme-eu/prod-eu", "depot": "orders", "data": 1});
    let (status, sent) = send(&api, &parcel, Some("k1")).await;
    assert_eq!(status, StatusCode::CREATED, "{sent}");
    assert_eq!(sent["id"], id);
    let (status, again) = send(&api, &parcel, Some("k2")).await;
    assert_eq!(status, StatusCode::OK, "the same Parcel: {again}");
    let other = json!({"to": "acme-eu/prod-eu", "depot": "orders", "data": 2});
    let (status, _) = send(&api, &other, Some("k3")).await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "a retry sending other contents under the same number"
    );
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    let stored: Option<String> = sqlx::query_scalar("SELECT run_id FROM parcels_out WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(stored.as_deref(), Some(run));
}

/// `parcels/depots/page`: the depots with each DAG reading them, its copies counted.
#[tokio::test]
async fn the_depots_show_their_readers_and_copies() {
    let receiving = state(Some("prod-eu"), 10).await;
    let api = router(receiving.clone());
    let post = mailbox(receiving);
    let delivery = json!({"items": [{"kind": "parcel", "id": "00000000-0000-4000-8000-000000000001",
        "federation": "acme-us", "sender": "prod-us", "depot": "orders", "data": 1,
        "deadline": "2026-12-08T00:00:00Z"}]});
    call(&post, (Method::POST, "/parcels/in"), Some(&delivery), None).await;
    let (status, depots) = call(&api, (Method::GET, "/api/v1/depots"), None, None).await;
    assert_eq!(status, StatusCode::OK, "{depots}");
    assert_eq!(
        depots,
        json!([{"depot": "orders", "read_by": "all", "readers": [
            {"dag": "intake", "read_by": "all", "waiting": 0, "unread": 1, "held": []}]}])
    );
}

/// `parcels/receipts/kinds`, `/hints`: a run's page lists the Parcels it sent, each with its
/// receipts and hints.
#[tokio::test]
async fn a_runs_parcels_are_listed_with_their_receipts() {
    let sending = state(Some("prod-us"), 10).await;
    let id = "0193a000-0000-8000-8000-0000000000d1";
    let run = "0193a000-0000-7000-8000-0000000000aa";
    // A run the page knows: an unknown one is a 404 (agy's review of M5.5d1 and d3).
    let schedr_db::database::Pool::Sqlite(pool) = sending.db.pool() else {
        unreachable!()
    };
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "INSERT INTO parse_results (id, root, content_hash, schedr_version, worker_id, parsed_at) \
         VALUES ('p1', 'etl', 'h1', '1.4', 'w1', '2026-12-07T00:00:00Z'); \
         INSERT INTO dag_versions (id, dag_id, parse_result_id, dag_json, created_at) \
         VALUES ('v1', 'intake', 'p1', '{{}}', '2026-12-07T00:00:00Z'); \
         INSERT INTO runs (id, dag_id, dag_version_id, kind, state, planned_for, since, \
         triggered_at, triggered_by) VALUES ('{run}', 'intake', 'v1', 'manual', 'running', \
         '2026-12-07T00:00:00.000000Z', '2026-12-07T00:00:00.000000Z', \
         '2026-12-07T00:00:00.000000Z', 'anna')"
    )))
    .execute(pool)
    .await
    .unwrap();
    let api = router(sending.clone()).layer(axum::middleware::map_request(
        move |mut request: axum::extract::Request| async move {
            request.extensions_mut().insert(crate::parcels::TaskParcel {
                id: id.to_owned(),
                run_id: RunId::new(run.to_owned()),
            });
            request
        },
    ));
    let post = mailbox(sending);
    let parcel = json!({"to": "acme-eu/prod-eu", "depot": "orders", "data": 1});
    send(&api, &parcel, Some("k1")).await;
    let receipt = json!({"receipts": [{"parcel_id": id, "said": "delivered",
        "federation": "acme-eu", "sender": "prod-eu", "postman": "eu-post",
        "at": "2026-12-07T10:00:00Z"}]});
    call(
        &post,
        (Method::POST, "/parcels/receipts"),
        Some(&receipt),
        None,
    )
    .await;
    let (status, listed) = call(
        &api,
        (Method::GET, &format!("/api/v1/runs/{run}/parcels")),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed[0]["id"], id);
    assert_eq!(listed[0]["state"], "delivered");
    assert_eq!(listed[0]["receipts"][0]["said"], "delivered");
    assert_eq!(listed[0]["receipts"][0]["from"], "acme-eu/prod-eu");
}

/// agy's review of M5.5d1 and d3: an unknown run's Parcels are a 404, as every run page's.
#[tokio::test]
async fn an_unknown_runs_parcels_are_a_404() {
    let api = router(state(Some("prod-us"), 10).await);
    let (status, _) = call(
        &api,
        (
            Method::GET,
            "/api/v1/runs/0193a000-0000-7000-8000-0000000000ab/parcels",
        ),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// B340 (decision note 119): the postman tells a deployment which of its Parcels every bus
/// took; until then a delivered one still goes out whole.
#[tokio::test]
async fn a_parcel_told_carried_stops_going_out_whole() {
    let sending = state(Some("prod-us"), 10).await;
    let api = router(sending.clone());
    let post = mailbox(sending.clone());
    let parcel = json!({"to": "acme-eu/prod-eu", "depot": "orders", "data": 1});
    let (_, sent) = send(&api, &parcel, Some("k1")).await;
    let id = sent["id"].as_str().unwrap().to_owned();
    let delivered = json!({"receipts": [{"parcel_id": id, "said": "delivered",
        "federation": "acme-eu", "sender": "prod-eu", "postman": "eu-post",
        "at": "2026-12-07T10:00:00Z"}]});
    call(
        &post,
        (Method::POST, "/parcels/receipts"),
        Some(&delivered),
        None,
    )
    .await;
    let carried = |db: &schedr_db::database::Database| {
        let db = db.clone();
        async move {
            let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
                unreachable!()
            };
            sqlx::query_scalar::<_, bool>("SELECT carried FROM parcels_out")
                .fetch_one(pool)
                .await
                .unwrap()
        }
    };
    assert!(!carried(&sending.db).await, "delivered, not yet carried");
    let told = json!({"receipts": [], "carried": [id]});
    let (status, _) = call(
        &post,
        (Method::POST, "/parcels/receipts"),
        Some(&told),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(carried(&sending.db).await);
}

/// Decision 556: a Parcel's annotations are given to the postman with it; shown masked; a probe
/// has none.
#[tokio::test]
async fn a_parcels_annotations_are_checked_and_given_to_the_postman() {
    let state = state(Some("prod-us"), 10).await;
    let (api, post) = (router(state.clone()), mailbox(state));
    let mut parcel = json!({"to": "acme-eu/prod-eu", "depot": "orders",
        "annotations": {"trace.id": "ab", "note": "password=hunter22", "api_key": "sk-1"}});
    let (status, sent) = send(&api, &parcel, None).await;
    assert_eq!(status, StatusCode::CREATED, "{sent}");
    assert_eq!(sent["annotations"]["trace.id"], "ab");
    assert!(!sent.to_string().contains("hunter22"), "{sent}");
    assert!(!sent.to_string().contains("sk-1"), "{sent}");
    let (_, batch) = call(&post, (Method::GET, OUT), None, None).await;
    assert_eq!(batch["items"][0]["annotations"], parcel["annotations"]);
    parcel["annotations"] = json!({"a": "x".repeat(1025)});
    let (status, body) = send(&api, &parcel, None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.to_string().contains("over the 1024 allowed"), "{body}");
    // agy's review of R1.5.2n: the most there may be, each byte of a value escaped.
    let most: serde_json::Map<String, serde_json::Value> = (0..32)
        .map(|n| (format!("{n:a>200}"), json!("\u{1}".repeat(1024))))
        .collect();
    parcel["annotations"] = serde_json::Value::Object(most.clone());
    let (status, body) = send(&api, &parcel, None).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let message = json!({"name": "a", "key": "k", "annotations": most});
    let (status, body) = call(
        &api,
        (Method::POST, "/api/v1/messages"),
        Some(&message),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}
