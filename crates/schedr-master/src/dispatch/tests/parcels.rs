//! The `Parcel` node (decision 549, `parcels/sending/node`): the master starts its attempt with
//! its Parcel's ID, queues the Parcel once, and ends it on its sender's receipts or its
//! `max_wait`.

use pretty_assertions::assert_eq;
use schedr_db::parcels::{Receipt, Said};
use schedr_model::RunId;
use schedr_model::{DagId, TaskInstanceId, WorkerId};

use super::*;
use crate::core::round::InRound;
use crate::dispatch::parcels::{PARCEL_REFUSED, ParcelSettings};

/// DAG `sync`: `start`, a `Parcel` node with `extra` over its fields (a minute's `max_wait`),
/// then `after` on its `Delivered` or `Read`.
fn sending_dag(extra: &Json, retries: u32) -> Dag {
    let mut start = task("start", &json!({}), retries);
    let fields = start.as_object_mut().unwrap();
    fields.remove("arguments");
    fields.insert("kind".to_owned(), json!("parcel"));
    fields.insert(
        "address".to_owned(),
        json!({"to": {"to": {"address": "acme-eu/prod-eu"}, "depot": "orders"}}),
    );
    fields.insert("data".to_owned(), json!({"literal": {"n": 1}}));
    fields.insert("max_wait_ms".to_owned(), json!(60_000));
    fields.insert(
        "outcomes".to_owned(),
        json!([{"name": "Delivered"}, {"name": "Read"}, {"name": "TimedOut"}]),
    );
    for (key, value) in extra.as_object().unwrap() {
        if value.is_null() {
            fields.remove(key);
        } else {
            fields.insert(key.clone(), value.clone());
        }
    }
    serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null, "max_active_runs": 1,
        "tasks": [start, task("after", &json!({}), 0)],
        "edges": [{"from": "start", "to": "after", "kind": "order", "on": ["Delivered", "Read"]}]
    }))
    .unwrap()
}

/// A dispatcher sending as `acme-us/prod-us`, with a run of `dag`.
async fn sending(dag: Dag) -> (Dispatcher, Database, RunId) {
    let (dispatcher, db, run_id) = with_run(dag).await;
    let settings = ParcelSettings {
        sender: Some("prod-us".to_owned()),
        contacts: [(
            "billing".to_owned(),
            schedr_model::parcels::Address::new("acme-eu/billing").unwrap(),
        )]
        .into(),
        ..ParcelSettings::default()
    };
    (dispatcher.with_parcels(settings), db, run_id)
}

async fn step(dispatcher: &mut Dispatcher, at: Timestamp) -> Vec<Outgoing> {
    let mut out = Vec::new();
    dispatcher
        .step_into(&InRound::for_tests(), at, &mut out)
        .await
        .unwrap();
    out
}

/// The Parcel IDs of `start`'s attempts, in their order.
async fn parcel_ids(db: &Database) -> Vec<String> {
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query_scalar(
        "SELECT parcel_id FROM attempts WHERE parcel_id IS NOT NULL ORDER BY try_number",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn told(db: &Database, id: &str, said: Said<'_>) {
    let receipt = Receipt {
        parcel_id: id,
        said,
        reason: None,
        dag: None,
        federation: "acme-eu",
        sender: "prod-eu",
        postman: "eu-post",
        at: ts(NOW),
    };
    assert_eq!(db.take_receipts(&[receipt]).await.unwrap(), [true]);
}

#[tokio::test]
async fn a_parcel_node_queues_its_parcel_once_and_ends_delivered() {
    let (mut dispatcher, db, run_id) = sending(sending_dag(&json!({}), 0)).await;
    assert_eq!(
        step(&mut dispatcher, ts(NOW)).await,
        [],
        "no worker is told"
    );
    assert_eq!(
        state_of(&db, run_id.as_str(), "start").await.0,
        TaskInstanceState::Running
    );
    let [id] = &parcel_ids(&db).await[..] else {
        panic!("one attempt")
    };
    let sent = db.sent_parcel(id).await.unwrap().expect("queued");
    assert_eq!(
        (
            sent.to_federation.as_str(),
            sent.to_sender.as_str(),
            sent.depot.as_deref()
        ),
        ("acme-eu", "prod-eu", Some("orders"))
    );
    assert_eq!(sent.data, json!({"n": 1}));
    step(&mut dispatcher, later(1)).await;
    assert_eq!(
        parcel_ids(&db).await.len(),
        1,
        "one attempt, whatever the rounds"
    );
    told(&db, id, Said::Delivered).await;
    step(&mut dispatcher, later(2)).await;
    assert_eq!(
        state_of(&db, run_id.as_str(), "start").await.0,
        TaskInstanceState::Success
    );
    assert_eq!(
        output_of(&db, run_id.as_str(), "start").await,
        json!({"id": id})
    );
}

#[tokio::test]
async fn a_parcel_waiting_for_read_ends_read_or_timed_out() {
    let (mut dispatcher, db, run_id) = sending(sending_dag(&json!({"wait_for": "read"}), 0)).await;
    step(&mut dispatcher, ts(NOW)).await;
    let id = parcel_ids(&db).await.remove(0);
    told(&db, &id, Said::Delivered).await;
    step(&mut dispatcher, later(1)).await;
    assert_eq!(
        state_of(&db, run_id.as_str(), "start").await.0,
        TaskInstanceState::Running,
        "delivered isn't read"
    );
    told(&db, &id, Said::Read).await;
    step(&mut dispatcher, later(2)).await;
    assert_eq!(
        state_of(&db, run_id.as_str(), "start").await.0,
        TaskInstanceState::Success
    );
    // Another run: nothing comes, it ends TimedOut at its `max_wait`, the run going on.
    let (mut dispatcher, db, run_id) = sending(sending_dag(&json!({"wait_for": "read"}), 0)).await;
    step(&mut dispatcher, ts(NOW)).await;
    step(&mut dispatcher, later(59)).await;
    assert_eq!(
        state_of(&db, run_id.as_str(), "start").await.0,
        TaskInstanceState::Running
    );
    step(&mut dispatcher, later(61)).await;
    assert_eq!(
        state_of(&db, run_id.as_str(), "start").await.0,
        TaskInstanceState::Success
    );
    assert_eq!(output_of(&db, run_id.as_str(), "start").await, json!({}));
}

#[tokio::test]
async fn a_contact_is_read_from_the_configuration_and_a_missing_one_refused() {
    let to_billing = json!({"address": {"to": {"to": {"contact": "billing"}, "depot": "orders"}}});
    let (mut dispatcher, db, _) = sending(sending_dag(&to_billing, 0)).await;
    step(&mut dispatcher, ts(NOW)).await;
    let parcel = parcel_ids(&db).await.remove(0);
    let sent = db.sent_parcel(&parcel).await.unwrap().expect("queued");
    assert_eq!(sent.to_sender, "billing");
    let to_none = json!({"address": {"to": {"to": {"contact": "nobody"}, "depot": "orders"}}});
    let (mut dispatcher, db, run_id) = sending(sending_dag(&to_none, 0)).await;
    step(&mut dispatcher, ts(NOW)).await;
    assert_eq!(
        state_of(&db, run_id.as_str(), "start").await.0,
        TaskInstanceState::Failed
    );
    let attempts = db.task_attempts(&run_id, &id("start")).await.unwrap();
    assert_eq!(attempts[0].error_kind.as_deref(), Some(PARCEL_REFUSED));
}

#[tokio::test]
async fn a_refused_parcel_is_not_tried_again() {
    // No sender name: refused, its retries left unused (each would fail the same way; agy's
    // review of M5.5d2).
    let (mut dispatcher, db, run_id) = with_run(sending_dag(&json!({}), 1)).await;
    step(&mut dispatcher, ts(NOW)).await;
    assert_eq!(
        state_of(&db, run_id.as_str(), "start").await,
        (TaskInstanceState::Failed, 1)
    );
}

/// DAG `sync` reading depot `orders` from `acme-us/*`: `start` waits for a Parcel (a minute's
/// `max_wait`), then `after`.
fn reading_dag() -> Dag {
    let mut start = task("start", &json!({}), 0);
    let fields = start.as_object_mut().unwrap();
    fields.remove("arguments");
    fields.insert("kind".to_owned(), json!("wait_for_parcels"));
    fields.insert("reader".to_owned(), json!({"depot": "orders"}));
    fields.insert("max_wait_ms".to_owned(), json!(60_000));
    serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null, "max_active_runs": 1,
        "tasks": [start, task("after", &json!({}), 0)],
        "edges": [{"from": "start", "to": "after", "kind": "data", "on": ["SUCCESS"]}],
        "depots": [{"name": "orders", "declared": {"file": "d.py", "line": 1},
                    "reader": {"senders": ["acme-us/*"]}}]
    }))
    .unwrap()
}

async fn delivered(db: &Database, id: &str) {
    delivered_at(db, id, ts(NOW)).await;
}

async fn delivered_at(db: &Database, id: &str, at: Timestamp) {
    delivered_replying(db, id, at, None).await;
}

async fn delivered_replying(db: &Database, id: &str, at: Timestamp, in_reply_to: Option<&str>) {
    use schedr_db::parcels::{Deadlines, Delivered, Incoming};
    let data = json!({"n": 1});
    let item = Delivered {
        id,
        what: Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
        federation: "acme-us",
        sender: "prod-us",
        own: false,
        key: None,
        in_reply_to,
        deadline: later(3600),
    };
    let skew = Deadlines {
        skew: jiff::SignedDuration::from_hours(1),
        longest_wait: jiff::SignedDuration::from_hours(24 * 7),
    };
    db.receive_parcels(&[item], at, std::num::NonZeroU64::new(10).unwrap(), skew)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_wait_takes_a_parcel_when_one_comes_and_holds_it() {
    let (mut dispatcher, db, run_id) = with_run(reading_dag()).await;
    // Its readers written with its version, as its parse stores it.
    // The run's first round makes it ready; the next looks.
    step(&mut dispatcher, ts(NOW)).await;
    step(&mut dispatcher, ts(NOW)).await;
    let run = db.run_tasks(&run_id).await.unwrap().unwrap();
    let start = run
        .instances
        .iter()
        .find(|i| i.task_id == id("start"))
        .unwrap();
    assert_eq!(start.state, TaskInstanceState::Queued);
    assert_eq!(
        reason_of(&db, run_id.as_str(), "start").await.as_deref(),
        Some("waits for a Parcel in depot `orders`")
    );
    let parcel = "0193a000-0000-7000-8000-000000000001";
    delivered(&db, parcel).await;
    step(&mut dispatcher, later(1)).await;
    assert_eq!(
        state_of(&db, run_id.as_str(), "start").await.0,
        TaskInstanceState::Success
    );
    let value = output_of(&db, run_id.as_str(), "start").await;
    assert_eq!(
        (&value["id"], &value["sender"], &value["data"]),
        (&json!(parcel), &json!("acme-us/prod-us"), &json!({"n": 1}))
    );
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    let (state, held_by): (String, Option<String>) =
        sqlx::query_as("SELECT state, held_by FROM parcel_copies")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(
        (state.as_str(), held_by.as_deref()),
        ("held", Some(start.id.as_str()))
    );
}

/// DAG `sync`: `wait`, an `@sensor(wait_for=orders.parcels("acme-us/*"))` given the Parcel as
/// `run` (decision 549).
fn parcel_sensor_dag() -> Dag {
    let mut dag = serde_json::to_value(sensor_dag()).unwrap();
    dag["tasks"][0]["wait_for"] = json!({"parcels": {"depot": "orders"}, "param": "run"});
    dag["tasks"][0]["max_wait_ms"] = json!(60_000);
    dag["depots"] = json!([{"name": "orders", "declared": {"file": "d.py", "line": 1},
                            "reader": {"senders": ["acme-us/*"]}}]);
    serde_json::from_value(dag).unwrap()
}

#[tokio::test]
async fn a_sensor_reading_a_depot_is_handed_a_parcel_and_after_not_yet_a_later_one() {
    let (mut dispatcher, db, run_id) = with_run(parcel_sensor_dag()).await;
    let none = dispatcher
        .step(&InRound::for_tests(), later(1))
        .await
        .unwrap();
    assert_eq!(none.len(), 0, "nothing came");
    let first = "0193a000-0000-7000-8000-000000000001";
    delivered_at(&db, first, later(1)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(2))
        .await
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(handed_run(&out[0])["id"], json!(first));
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started(&WorkerId::new("w1"), &started(&attempt), later(2))
        .await
        .unwrap();
    let not_yet = pb::Finished {
        outcome: "NotYet".to_owned(),
        ..finished(&attempt, pb::AttemptStatus::Success, &json!(null))
    };
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &not_yet,
            later(3),
        )
        .await
        .unwrap();
    let again = dispatcher
        .step(&InRound::for_tests(), later(4))
        .await
        .unwrap();
    assert_eq!(again.len(), 0, "not the same Parcel again");
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    let state: String = sqlx::query_scalar("SELECT state FROM parcel_copies WHERE parcel_id = $1")
        .bind(first)
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(state, "unread", "given back for others");
    let second = "0193a000-0000-7000-8000-000000000002";
    delivered_at(&db, second, later(5)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(6))
        .await
        .unwrap();
    assert_eq!(out.len(), 1, "a later one");
    assert_eq!(handed_run(&out[0])["id"], json!(second));
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started(&WorkerId::new("w1"), &started(&attempt), later(6))
        .await
        .unwrap();
    let done = finished(&attempt, pb::AttemptStatus::Success, &json!("rows"));
    dispatcher
        .finished(&InRound::for_tests(), &WorkerId::new("w1"), &done, later(7))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "wait").await.0,
        TaskInstanceState::Success
    );
}

/// DAG `sync`: `take`, a `@task(parcels=orders.parcels("acme-us/*"))` whose first parameter
/// `got` is handed the Parcel (decision 549); one retry.
fn taking_dag() -> Dag {
    let mut take = task("take", &json!({}), 1);
    take["parcels"] = json!({"reader": {"depot": "orders"}, "param": "got"});
    serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null, "max_active_runs": 1,
        "tasks": [take], "edges": [],
        "depots": [{"name": "orders", "declared": {"file": "d.py", "line": 1},
                    "reader": {"senders": ["acme-us/*"]}}]
    }))
    .unwrap()
}

fn handed_parcel(outgoing: &Outgoing) -> Json {
    let task: Json = serde_json::from_slice(&assignment(outgoing).task_json).unwrap();
    task["arguments"]["got"]["literal"].clone()
}

/// `parcels/depots/uses`: a task's first attempt starts once its reader takes a Parcel, handed
/// to its parameter, and its retry is handed the same one.
#[tokio::test]
async fn a_task_with_parcels_starts_once_one_comes_and_its_retry_gets_the_same() {
    let (mut dispatcher, db, run_id) = with_run(taking_dag()).await;
    let none = dispatcher
        .step(&InRound::for_tests(), later(1))
        .await
        .unwrap();
    assert_eq!(none.len(), 0, "nothing came: no attempt");
    assert_eq!(
        reason_of(&db, run_id.as_str(), "take").await.as_deref(),
        Some("waits for a Parcel in depot `orders`")
    );
    let parcel = "0193a000-0000-7000-8000-000000000001";
    delivered_at(&db, parcel, later(1)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(2))
        .await
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(handed_parcel(&out[0])["id"], json!(parcel));
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started(&WorkerId::new("w1"), &started(&attempt), later(2))
        .await
        .unwrap();
    let failed = finished(&attempt, pb::AttemptStatus::Failed, &json!(null));
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &failed,
            later(3),
        )
        .await
        .unwrap();
    // Another Parcel meanwhile: the retry still gets the one its step holds.
    delivered_at(&db, "0193a000-0000-7000-8000-000000000002", later(3)).await;
    let mut retried = Vec::new();
    for n in 4..40 {
        retried = dispatcher
            .step(&InRound::for_tests(), later(n))
            .await
            .unwrap();
        if !retried.is_empty() {
            break;
        }
    }
    assert_eq!(retried.len(), 1, "retried");
    assert_eq!(handed_parcel(&retried[0])["id"], json!(parcel));
}

/// DN114: a task with `parcels=` that nothing comes for within its `max_wait` fails, saying so.
#[tokio::test]
async fn a_task_with_parcels_fails_when_none_come_within_its_max_wait() {
    let mut dag = serde_json::to_value(taking_dag()).unwrap();
    dag["tasks"][0]["parcels"]["max_wait_ms"] = json!(5_000);
    let (mut dispatcher, db, run_id) = with_run(serde_json::from_value(dag).unwrap()).await;
    let none = dispatcher
        .step(&InRound::for_tests(), later(1))
        .await
        .unwrap();
    assert_eq!(none.len(), 0);
    let none = dispatcher
        .step(&InRound::for_tests(), later(10))
        .await
        .unwrap();
    assert_eq!(none.len(), 0);
    let take = db
        .run_instances(&run_id)
        .await
        .unwrap()
        .into_iter()
        .find(|i| i.task_id.as_str() == "take")
        .unwrap();
    let reason = take.reason;
    assert_eq!(take.state, TaskInstanceState::Failed);
    assert!(
        reason
            .as_deref()
            .is_some_and(|r| r.contains("no Parcel came within its max_wait")),
        "{reason:?}"
    );
}

/// DN113: a node waiting for `read` ends `PartlyRead` on a `partly_read_final` receipt, not on
/// a `partly_read` one.
#[tokio::test]
async fn a_parcel_waiting_for_read_ends_partly_read_once_final() {
    let (mut dispatcher, db, run_id) = sending(sending_dag(&json!({"wait_for": "read"}), 0)).await;
    step(&mut dispatcher, ts(NOW)).await;
    let id = parcel_ids(&db).await.remove(0);
    told(&db, &id, Said::PartlyRead).await;
    step(&mut dispatcher, later(1)).await;
    assert_eq!(
        state_of(&db, run_id.as_str(), "start").await.0,
        TaskInstanceState::Running,
        "partly_read may still become read"
    );
    told(&db, &id, Said::PartlyReadFinal).await;
    step(&mut dispatcher, later(2)).await;
    assert_eq!(
        state_of(&db, run_id.as_str(), "start").await.0,
        TaskInstanceState::Success
    );
    let instance = db
        .run_instances(&run_id)
        .await
        .unwrap()
        .into_iter()
        .find(|i| i.task_id.as_str() == "start")
        .unwrap();
    assert_eq!(instance.outcome.as_deref(), Some("PartlyRead"));
    assert_eq!(
        output_of(&db, run_id.as_str(), "start").await,
        json!({"id": id})
    );
}

/// agy's review of M5.5d2: a `Parcel` node's attempt is the master's, not a worker's: it takes
/// no place among a DAG's running tasks, so a task beside it under `max_active_tasks = 1` is
/// assigned, and is again after the node ended.
#[tokio::test]
async fn a_parcel_node_takes_no_place_among_running_tasks() {
    let mut dag = serde_json::to_value(sending_dag(&json!({}), 0)).unwrap();
    dag["max_active_tasks"] = json!(1);
    dag["edges"] = json!([]);
    let (mut dispatcher, db, run_id) = sending(serde_json::from_value(dag).unwrap()).await;
    let out = step(&mut dispatcher, ts(NOW)).await;
    assert_eq!(out.len(), 1, "`after` assigned beside the node");
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started(&WorkerId::new("w1"), &started(&attempt), later(1))
        .await
        .unwrap();
    let done = finished(&attempt, pb::AttemptStatus::Success, &json!(null));
    dispatcher
        .finished(&InRound::for_tests(), &WorkerId::new("w1"), &done, later(1))
        .await
        .unwrap();
    assert_eq!(
        state_of(&db, run_id.as_str(), "after").await.0,
        TaskInstanceState::Success
    );
    let id = parcel_ids(&db).await.remove(0);
    told(&db, &id, Said::Delivered).await;
    step(&mut dispatcher, later(2)).await;
    assert_eq!(
        state_of(&db, run_id.as_str(), "start").await.0,
        TaskInstanceState::Success
    );
    assert!(
        db.open_attempts(None).await.unwrap().is_empty(),
        "no open attempt a worker would be told about"
    );
}

async fn look_at(db: &Database, run_id: &str, task: &str) -> Option<String> {
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query_scalar("SELECT look_at FROM task_instances WHERE run_id = $1 AND task_id = $2")
        .bind(run_id)
        .bind(task)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// agy's review of M5.5d2: a task that took its Parcel but wasn't assigned that round (no
/// worker serves its queue) isn't left parked on its depot: it is looked at again next round.
#[tokio::test]
async fn a_task_that_took_its_parcel_isnt_left_parked() {
    let mut dag = serde_json::to_value(taking_dag()).unwrap();
    dag["tasks"][0]["settings"]["queue"] = json!("nowhere");
    let (mut dispatcher, db, run_id) = with_run(serde_json::from_value(dag).unwrap()).await;
    step(&mut dispatcher, later(1)).await;
    assert!(
        look_at(&db, run_id.as_str(), "take").await.is_some(),
        "parked: nothing came"
    );
    delivered_at(&db, "0193a000-0000-7000-8000-000000000001", later(1)).await;
    let out = step(&mut dispatcher, later(2)).await;
    assert_eq!(out.len(), 0, "no worker for its queue");
    assert_eq!(look_at(&db, run_id.as_str(), "take").await, None);
}

/// agy's review of M5.5d2: an `in_reply_to` that isn't a Parcel ID is refused as the step's
/// failure, never sent to the database (Postgres's UUID columns refused the statement, stopping
/// the round).
#[tokio::test]
async fn an_in_reply_to_that_isnt_a_parcel_id_is_refused() {
    let (mut dispatcher, db, run_id) = sending(sending_dag(
        &json!({"in_reply_to": {"literal": "order-42"}}),
        0,
    ))
    .await;
    step(&mut dispatcher, ts(NOW)).await;
    assert_eq!(
        state_of(&db, run_id.as_str(), "start").await.0,
        TaskInstanceState::Failed
    );
    let attempts = db.task_attempts(&run_id, &id("start")).await.unwrap();
    assert_eq!(attempts[0].error_kind.as_deref(), Some(PARCEL_REFUSED));
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    let queued: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM parcels_out")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(queued, 0, "nothing queued");
    let mut dag = serde_json::to_value(reading_dag()).unwrap();
    dag["depots"][0]["reader"]["in_reply_to"] = json!({"literal": "order-42"});
    let (mut dispatcher, db, run_id) = with_run(serde_json::from_value(dag).unwrap()).await;
    step(&mut dispatcher, later(1)).await;
    let start = db
        .run_instances(&run_id)
        .await
        .unwrap()
        .into_iter()
        .find(|i| i.task_id.as_str() == "start")
        .unwrap();
    assert_eq!(start.state, TaskInstanceState::Failed);
    assert!(
        start
            .reason
            .as_deref()
            .is_some_and(|r| r.contains("isn't a Parcel ID")),
        "{:?}",
        start.reason
    );
}

/// agy's review of M5.5d2: a sensor's reader takes only what its `in_reply_to` names.
#[tokio::test]
async fn a_sensors_reader_takes_only_its_in_reply_to() {
    let answered = "0193a000-0000-7000-8000-0000000000ff";
    let mut dag = serde_json::to_value(parcel_sensor_dag()).unwrap();
    dag["depots"][0]["reader"]["in_reply_to"] = json!({"literal": answered});
    let (mut dispatcher, db, _) = with_run(serde_json::from_value(dag).unwrap()).await;
    delivered_at(&db, "0193a000-0000-7000-8000-000000000001", later(1)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(2))
        .await
        .unwrap();
    assert_eq!(out.len(), 0, "not a reply to it");
    let reply = "0193a000-0000-7000-8000-000000000002";
    delivered_replying(&db, reply, later(3), Some(answered)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(4))
        .await
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(handed_run(&out[0])["id"], json!(reply));
}

/// agy's review of M5.5d2: of two Parcel nodes of a run, one refused fails the run; the other,
/// cancelled with it, sends nothing.
#[tokio::test]
async fn a_failed_runs_other_parcel_node_sends_nothing() {
    let mut dag = serde_json::to_value(sending_dag(&json!({}), 0)).unwrap();
    let mut bad = dag["tasks"][0].clone();
    bad["id"] = json!("bad");
    bad["address"] = json!({"to": {"to": {"contact": "nobody"}, "depot": "orders"}});
    // `bad` comes first in the round's list.
    dag["tasks"] = json!([bad, dag["tasks"][0].clone()]);
    dag["edges"] = json!([]);
    let (mut dispatcher, db, run_id) = sending(serde_json::from_value(dag).unwrap()).await;
    step(&mut dispatcher, ts(NOW)).await;
    assert_eq!(
        state_of(&db, run_id.as_str(), "bad").await.0,
        TaskInstanceState::Failed
    );
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    let queued: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM parcels_out")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(queued, 0, "the cancelled sibling queued nothing");
}

// Decision 98, agy's review of M5.5d2: each Parcels write path of a round, run once per write it
// makes with that write failing, then checked for anything half-done a round later.

/// A held copy held by nothing real, or a step left parked though it holds its Parcel.
async fn holds_problems(db: &Database, run_id: &str) -> Vec<String> {
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    let mut found = Vec::new();
    let stray: Vec<String> = sqlx::query_scalar(
        "SELECT parcel_id FROM parcel_copies c WHERE c.state = 'held' \
         AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.id = c.held_run)",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    if !stray.is_empty() {
        found.push(format!("copies held for no run: {stray:?}"));
    }
    let parked: Vec<String> = sqlx::query_scalar(
        "SELECT t.task_id FROM task_instances t WHERE t.run_id = $1 AND t.state = 'queued' \
         AND t.look_at IS NOT NULL AND EXISTS (SELECT 1 FROM parcel_copies c \
         WHERE c.held_by = t.id AND c.state = 'held')",
    )
    .bind(run_id)
    .fetch_all(pool)
    .await
    .unwrap();
    if !parked.is_empty() {
        found.push(format!("parked though holding its Parcel: {parked:?}"));
    }
    found
}

/// A round of `dag`, with `before` done first (deliveries, receipts) and the state of `task` a
/// round later that it must reach.
macro_rules! parcel_scenario {
    ($name:ident, $test:ident, $dag:expr, $before:ident, $task:literal, $reached:expr) => {
        parcel_scenario!($name, $test, $dag, $before, $task, $reached, settled_copies);
    };
    ($name:ident, $test:ident, $dag:expr, $before:ident, $task:literal, $reached:expr,
     $copies:ident) => {
        struct $name {
            dispatcher: Dispatcher,
            db: Database,
            run_id: String,
        }

        impl crate::faults::Scenario for $name {
            async fn setup() -> Self {
                let (mut dispatcher, db, run_id) = sending($dag).await;
                Box::pin($before(&mut dispatcher, &db)).await;
                Self {
                    dispatcher,
                    db,
                    run_id: String::from(run_id),
                }
            }
            async fn run(&mut self) {
                let _ = self
                    .dispatcher
                    .step_into(&InRound::for_tests(), later(10), &mut Vec::new())
                    .await;
            }
            fn db(&self) -> &Database {
                &self.db
            }
            fn run_id(&self) -> &str {
                &self.run_id
            }
            fn dispatcher(&self) -> &Dispatcher {
                &self.dispatcher
            }
            async fn recover(&mut self) {
                let _ = self
                    .dispatcher
                    .step_into(&InRound::for_tests(), later(11), &mut Vec::new())
                    .await;
            }
            async fn extra(&self) -> Vec<String> {
                let mut found = holds_problems(&self.db, &self.run_id).await;
                let (state, _) = state_of(&self.db, &self.run_id, $task).await;
                let reached: &[TaskInstanceState] = &$reached;
                if !reached.contains(&state) {
                    found.push(format!("`{}` {state:?} a round later", $task));
                }
                let schedr_db::database::Pool::Sqlite(pool) = self.db.pool() else {
                    unreachable!()
                };
                let queued: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM parcels_out")
                    .fetch_one(pool)
                    .await
                    .unwrap();
                if queued > 1 {
                    found.push(format!("{queued} Parcels queued"));
                }
                found.extend($copies(&self.db).await);
                found
            }
        }

        #[tokio::test]
        async fn $test() {
            let (writes, found) = Box::pin(crate::faults::fail_each_write::<$name>()).await;
            assert!(found.is_empty(), "{writes} writes:\n{}", found.join("\n"));
        }
    };
}

/// What a round leaves of the copies (agy's second review of M5.5d2: the settling scenario
/// passed on silence): none still held for a run that ended, no Parcel's data kept once every
/// copy of it is read or expired.
async fn settled_copies(db: &Database) -> Vec<String> {
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    let mut found = Vec::new();
    let held: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM parcel_copies c JOIN runs r ON r.id = c.held_run \
         WHERE c.state = 'held' AND r.state IN ('success', 'failed', 'cancelled')",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    if held > 0 {
        found.push(format!("{held} copies still held for ended runs"));
    }
    let kept: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM depot_parcels p WHERE p.data IS NOT NULL \
         AND EXISTS (SELECT 1 FROM parcel_copies c WHERE c.parcel_id = p.id) \
         AND NOT EXISTS (SELECT 1 FROM parcel_copies c WHERE c.parcel_id = p.id \
             AND c.from_federation = p.from_federation AND c.from_sender = p.from_sender \
             AND c.state NOT IN ('read', 'expired'))",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    if kept > 0 {
        found.push(format!("{kept} done Parcels keep their data"));
    }
    found
}

/// [`settled_copies`], and the sensor's first Parcel given back, its second held: what a
/// `NOT_YET` leaves.
async fn not_yet_copies(db: &Database) -> Vec<String> {
    let mut found = settled_copies(db).await;
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    let states: Vec<(String, String)> =
        sqlx::query_as("SELECT parcel_id, state FROM parcel_copies ORDER BY parcel_id")
            .fetch_all(pool)
            .await
            .unwrap();
    let states: Vec<&str> = states.iter().map(|(_, s)| s.as_str()).collect();
    if states != ["unread", "held"] {
        found.push(format!(
            "copies {states:?} after NOT_YET, not unread then held"
        ));
    }
    found
}

/// The sensor handed the first of two Parcels, its function answering `NOT_YET`.
async fn handed_then_not_yet(dispatcher: &mut Dispatcher, db: &Database) {
    one_parcel(dispatcher, db).await;
    delivered_at(db, "0193a000-0000-7000-8000-000000000002", later(1)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(2))
        .await
        .unwrap();
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started(&WorkerId::new("w1"), &started(&attempt), later(2))
        .await
        .unwrap();
    let not_yet = pb::Finished {
        outcome: "NotYet".to_owned(),
        ..finished(&attempt, pb::AttemptStatus::Success, &json!(null))
    };
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &not_yet,
            later(3),
        )
        .await
        .unwrap();
}

/// No setup: the round itself is the scenario.
fn nothing(_: &mut Dispatcher, _: &Database) -> std::future::Ready<()> {
    std::future::ready(())
}

async fn one_parcel(_: &mut Dispatcher, db: &Database) {
    delivered_at(db, "0193a000-0000-7000-8000-000000000001", later(1)).await;
}

async fn sent_and_delivered(dispatcher: &mut Dispatcher, db: &Database) {
    step(dispatcher, ts(NOW)).await;
    let id = parcel_ids(db).await.remove(0);
    told(db, &id, Said::Delivered).await;
}

async fn held_then_succeeded(dispatcher: &mut Dispatcher, db: &Database) {
    one_parcel(dispatcher, db).await;
    step(dispatcher, later(2)).await;
    // The run ended: the round settles its held copy.
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query("UPDATE runs SET state = 'success'")
        .execute(pool)
        .await
        .unwrap();
}

parcel_scenario!(
    Sending,
    sending_a_parcel_leaves_nothing_half_done_whichever_write_fails,
    sending_dag(&json!({}), 0),
    nothing,
    "start",
    [TaskInstanceState::Running]
);
parcel_scenario!(
    SendEnding,
    ending_on_a_receipt_leaves_nothing_half_done_whichever_write_fails,
    sending_dag(&json!({}), 0),
    sent_and_delivered,
    "start",
    [TaskInstanceState::Success]
);
parcel_scenario!(
    WaitTaking,
    a_wait_taking_a_parcel_leaves_nothing_half_done_whichever_write_fails,
    reading_dag(),
    one_parcel,
    "start",
    [TaskInstanceState::Success]
);
parcel_scenario!(
    TaskTaking,
    a_task_taking_its_parcel_leaves_nothing_half_done_whichever_write_fails,
    taking_dag(),
    one_parcel,
    "take",
    [TaskInstanceState::Running]
);
parcel_scenario!(
    SensorTaking,
    a_sensor_handed_a_parcel_leaves_nothing_half_done_whichever_write_fails,
    parcel_sensor_dag(),
    one_parcel,
    "wait",
    [TaskInstanceState::Running]
);
parcel_scenario!(
    SensorNotYet,
    a_sensor_after_not_yet_leaves_nothing_half_done_whichever_write_fails,
    parcel_sensor_dag(),
    handed_then_not_yet,
    "wait",
    [TaskInstanceState::Running],
    not_yet_copies
);
/// [`reading_dag`]'s wait alone.
fn reading_alone() -> Dag {
    let mut dag = serde_json::to_value(reading_dag()).unwrap();
    dag["tasks"] = json!([dag["tasks"][0].clone()]);
    dag["edges"] = json!([]);
    serde_json::from_value(dag).unwrap()
}

async fn event_posted(_: &mut Dispatcher, db: &Database) {
    post_paid(db, "o-1", later(1)).await;
}

// B330: the same for an event (before its fix, write 5 of 7 failing left it parked asleep).
parcel_scenario!(
    EventSensorHanded,
    a_sensor_handed_an_event_leaves_nothing_half_done_whichever_write_fails,
    event_sensor_dag(),
    event_posted,
    "wait",
    [TaskInstanceState::Running]
);

parcel_scenario!(
    Settling,
    settling_a_held_parcel_leaves_nothing_half_done_whichever_write_fails,
    reading_alone(),
    held_then_succeeded,
    "start",
    [TaskInstanceState::Success]
);

/// agy's third review of M5.5d2: a wait whose turn failed after its park, its master then
/// restarted (or another taking the lead), is looked at by the new one's first round, not left
/// asleep to its `max_wait` with its event already stored.
#[tokio::test]
async fn a_wait_parked_by_a_failed_turn_is_looked_at_after_a_restart() {
    let mut left_parked = 0;
    for nth in 1..=8 {
        let (mut dispatcher, db, run_id) = with_run(event_sensor_dag()).await;
        // The first round: nothing posted yet, it parks.
        step(&mut dispatcher, later(1)).await;
        post_paid(&db, "o-1", later(2)).await;
        db.fail_write(nth);
        let _ = dispatcher.step(&InRound::for_tests(), later(3)).await;
        db.fail_write(0);
        let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
            unreachable!()
        };
        let parked = async || -> bool {
            sqlx::query_scalar(
                "SELECT look_at IS NOT NULL AND state = 'queued' FROM task_instances \
                 WHERE run_id = $1 AND task_id = 'wait'",
            )
            .bind(&run_id)
            .fetch_one(pool)
            .await
            .unwrap()
        };
        if parked().await {
            left_parked += 1;
        }
        let mut restarted = Dispatcher::tested(db.clone());
        restarted
            .step(&InRound::for_tests(), later(4))
            .await
            .unwrap();
        assert!(
            !parked().await,
            "write {nth} failing: still asleep after the restart"
        );
    }
    assert!(
        left_parked > 0,
        "no failing write left the wait parked: the test shows nothing"
    );
}

/// agy's fourth review of M5.5d2: its master taking the lead back, a dispatcher looks at every
/// parked wait again: one whose event was stored without waking it (as a wake lost) is handed
/// it, and without the lead taken it would sleep on.
#[tokio::test]
async fn taking_the_lead_back_looks_at_every_parked_wait() {
    let (mut dispatcher, db, run_id) = with_run(event_sensor_dag()).await;
    step(&mut dispatcher, later(1)).await;
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    // Stored, nothing woken.
    sqlx::query(
        "INSERT INTO named_events (id, name, key, data, at, posted_at, posted_by, announced) \
         VALUES ('0193a000-0000-7000-8000-00000000ee01', 'paid', 'o-1', '{}', $1, $1, 'anna', 0)",
    )
    .bind("2026-10-21T08:00:02.000000Z")
    .execute(pool)
    .await
    .unwrap();
    let parked = async || -> bool {
        sqlx::query_scalar(
            "SELECT look_at IS NOT NULL AND state = 'queued' FROM task_instances \
             WHERE run_id = $1 AND task_id = 'wait'",
        )
        .bind(&run_id)
        .fetch_one(pool)
        .await
        .unwrap()
    };
    step(&mut dispatcher, later(3)).await;
    assert!(parked().await, "nothing woke it");
    dispatcher.lead_taken();
    step(&mut dispatcher, later(4)).await;
    assert!(!parked().await, "still asleep after taking the lead back");
}

/// `parcels/depots/uses`: a script's `parcels=` is handed on its assignment, for `schedr-ctx
/// parcels list`, not as an argument.
#[tokio::test]
async fn a_script_with_parcels_is_handed_them_on_its_assignment() {
    let mut dag = serde_json::to_value(taking_dag()).unwrap();
    let take = dag["tasks"][0].as_object_mut().unwrap();
    take.remove("arguments");
    take.insert("kind".to_owned(), json!("script"));
    take.insert("job".to_owned(), json!("r:schedr.toml#j"));
    take.insert("script".to_owned(), json!("run.sh"));
    take.insert("interpreter".to_owned(), json!("bash"));
    take.insert("working_dir".to_owned(), json!("."));
    take.insert(
        "parcels".to_owned(),
        json!({"reader": {"depot": "orders"}, "param": ""}),
    );
    let (mut dispatcher, db, _) = with_run(serde_json::from_value(dag).unwrap()).await;
    let parcel = "0193a000-0000-7000-8000-000000000001";
    delivered_at(&db, parcel, later(1)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(2))
        .await
        .unwrap();
    assert_eq!(out.len(), 1);
    let handed: Json = serde_json::from_slice(&assignment(&out[0]).parcels_json).unwrap();
    assert_eq!(handed["id"], json!(parcel));
}

/// Two copies held for `run_id`, its run then ended long ago (before any round's reach back).
async fn two_held_long_ago(db: &Database, run_id: &str) {
    use schedr_db::parcels::holds::{Source, Take};
    for id in [
        "0193a000-0000-7000-8000-000000000001",
        "0193a000-0000-7000-8000-000000000002",
    ] {
        delivered_at(db, id, later(1)).await;
    }
    let senders = [schedr_model::parcels::SenderPattern::new("*/*").unwrap()];
    let take = Take {
        dag_id: &DagId::new("sync").unwrap(),
        source: Source::Depot("orders"),
        senders: &senders,
        key: None,
        in_reply_to: None,
        most: 2,
        settled_by: None,
        after: None,
    };
    assert_eq!(db.take_parcels(run_id, &take).await.unwrap().len(), 2);
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query("UPDATE runs SET state = 'success', ended_at = '2026-01-01T00:00:00.000000Z'")
        .execute(pool)
        .await
        .unwrap();
}

/// A copy `run_id` holds, settled by its step `store`, which succeeded.
async fn held_settled_by_a_succeeded_step(db: &Database, run_id: &str) {
    use schedr_db::parcels::holds::{Source, Take};
    delivered_at(db, "0193a000-0000-7000-8000-000000000001", later(1)).await;
    let senders = [schedr_model::parcels::SenderPattern::new("*/*").unwrap()];
    let take = Take {
        dag_id: &DagId::new("sync").unwrap(),
        source: Source::Depot("orders"),
        senders: &senders,
        key: None,
        in_reply_to: None,
        most: 1,
        settled_by: Some("store"),
        after: None,
    };
    assert_eq!(db.take_parcels(run_id, &take).await.unwrap().len(), 1);
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query(
        "INSERT INTO task_instances (id, run_id, task_id, map_index, state, try_number, \
         updated_at) VALUES ('0193a000-0000-7000-8000-00000000d0f9', $1, 'store', -1, \
         'success', 1, '2026-01-01T00:00:00.000000Z')",
    )
    .bind(run_id)
    .execute(pool)
    .await
    .unwrap();
}

async fn read_copies(db: &Database) -> i64 {
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query_scalar("SELECT COUNT(*) FROM parcel_copies WHERE state = 'read'")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// B332, decision note 117: a round's settling stopped by its batch leaves the rest of an open
/// run that ended for the next round, however long ago it ended.
#[tokio::test]
async fn settling_stopped_by_its_batch_goes_on_next_round() {
    let (dispatcher, db, run_id) = with_run(taking_dag()).await;
    let mut dispatcher = dispatcher.with_parcels(ParcelSettings {
        settle_batch: 1,
        ..ParcelSettings::default()
    });
    // The start's full pass done first: it would read one beside the round's own.
    step(&mut dispatcher, later(1)).await;
    two_held_long_ago(&db, run_id.as_str()).await;
    step(&mut dispatcher, later(2)).await;
    assert_eq!(read_copies(&db).await, 1, "its batch");
    step(&mut dispatcher, later(3)).await;
    assert_eq!(read_copies(&db).await, 2, "the rest, next round");
}

/// B332, decision note 117: a run that ended long ago (while another master led, say) is
/// settled by the next round's assign part: it is open, whatever its end's time.
#[tokio::test]
async fn a_run_that_ended_long_ago_is_settled_by_the_next_round() {
    let (mut dispatcher, db, run_id) = with_run(taking_dag()).await;
    step(&mut dispatcher, later(1)).await;
    two_held_long_ago(&db, run_id.as_str()).await;
    let in_round = InRound::for_tests();
    let mut outgoing = Vec::new();
    dispatcher
        .prepare(&in_round, later(2), &mut outgoing)
        .await
        .unwrap();
    dispatcher
        .assign_round(&in_round, later(2), &mut outgoing)
        .await
        .unwrap();
    assert_eq!(read_copies(&db).await, 2);
}

/// Decision note 120: a copy its `settled_by` step settled stays held while its run goes, and is
/// read by a round once the run ended, though it failed.
#[tokio::test]
async fn a_copy_its_step_settled_is_read_by_the_round_once_its_run_ended() {
    let (mut dispatcher, db, run_id) = with_run(taking_dag()).await;
    step(&mut dispatcher, later(1)).await;
    held_settled_by_a_succeeded_step(&db, run_id.as_str()).await;
    step(&mut dispatcher, later(2)).await;
    assert_eq!(read_copies(&db).await, 0, "its run still goes");
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query("UPDATE runs SET state = 'failed', ended_at = '2026-01-01T00:00:00.000000Z'")
        .execute(pool)
        .await
        .unwrap();
    step(&mut dispatcher, later(3)).await;
    assert_eq!(read_copies(&db).await, 1);
}

/// agy's thirteenth review of M5.5d2: a sensor's `NOT_YET` gives its Parcel back unread at once,
/// no return counted, though its run is cancelled before the sensor's next turn.
#[tokio::test]
async fn not_yet_gives_the_parcel_back_before_the_run_ends() {
    let (mut dispatcher, db, run_id) = with_run(parcel_sensor_dag()).await;
    step(&mut dispatcher, later(1)).await;
    let first = "0193a000-0000-7000-8000-000000000001";
    delivered_at(&db, first, later(1)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(2))
        .await
        .unwrap();
    assert_eq!(out.len(), 1);
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started(&WorkerId::new("w1"), &started(&attempt), later(2))
        .await
        .unwrap();
    let not_yet = pb::Finished {
        outcome: "NotYet".to_owned(),
        ..finished(&attempt, pb::AttemptStatus::Success, &json!(null))
    };
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &not_yet,
            later(3),
        )
        .await
        .unwrap();
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    let copy = async || -> (String, i64) {
        sqlx::query_as("SELECT state, returns FROM parcel_copies WHERE parcel_id = $1")
            .bind(first)
            .fetch_one(pool)
            .await
            .unwrap()
    };
    assert_eq!(
        copy().await,
        ("unread".to_owned(), 0),
        "given back at its NOT_YET"
    );
    sqlx::query("UPDATE runs SET state = 'cancelled', ended_at = '2026-01-01T00:00:00.000000Z' WHERE id = $1")
        .bind(&run_id)
        .execute(pool)
        .await
        .unwrap();
    step(&mut dispatcher, later(4)).await;
    assert_eq!(copy().await, ("unread".to_owned(), 0), "no return counted");
}

/// agy's thirteenth review of M5.5d2: a sensor cancelled since the round's reads takes nothing.
#[tokio::test]
async fn a_cancelled_holder_takes_nothing() {
    use schedr_db::parcels::holds::{Source, Take};
    let (mut dispatcher, db, run_id) = with_run(parcel_sensor_dag()).await;
    step(&mut dispatcher, later(1)).await;
    delivered_at(&db, "0193a000-0000-7000-8000-000000000001", later(1)).await;
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    let instance: String =
        sqlx::query_scalar("SELECT id FROM task_instances WHERE run_id = $1 LIMIT 1")
            .bind(&run_id)
            .fetch_one(pool)
            .await
            .unwrap();
    sqlx::query("UPDATE task_instances SET state = 'cancelled' WHERE id = $1")
        .bind(&instance)
        .execute(pool)
        .await
        .unwrap();
    let senders = [schedr_model::parcels::SenderPattern::new("*/*").unwrap()];
    let take = Take {
        dag_id: &DagId::new("sync").unwrap(),
        source: Source::Depot("orders"),
        senders: &senders,
        key: None,
        in_reply_to: None,
        most: 1,
        settled_by: None,
        after: None,
    };
    assert_eq!(db.take_parcels(&instance, &take).await.unwrap().len(), 0);
    let state: String = sqlx::query_scalar("SELECT state FROM parcel_copies")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(state, "unread");
}

/// agy's thirteenth and fourteenth reviews of M5.5d2, decision note 117 (mark at send): a round
/// closes the reply box of a run that ended (its unread reply expires), the run marked as it
/// sent, nothing written by the reply.
#[tokio::test]
async fn a_round_closes_a_box_once_its_run_ended() {
    use schedr_db::parcels::{Awaits, Deadlines, Delivered, Incoming, NewParcel};
    let (mut dispatcher, db, run_id) = with_run(taking_dag()).await;
    step(&mut dispatcher, later(1)).await;
    let data = json!(1);
    let sent_id = "0193a000-0000-7000-8000-0000000000e1";
    let sent = NewParcel {
        id: sent_id,
        to_federation: "acme-us",
        to_sender: "prod-us",
        depot: Some("invoices"),
        key: None,
        in_reply_to: None,
        data: &data,
        annotations: &schedr_model::annotations::NONE,
        deadline: later(3600),
        run_id: Some(&RunId::new(run_id.as_str())),
        awaits: Awaits::Delivered,
    };
    db.send_parcel(&sent, "task:run/a", None, later(1), 10)
        .await
        .unwrap();
    let reply = Delivered {
        id: "0193a000-0000-7000-8000-0000000000e2",
        what: Incoming::Reply { data: &data },
        federation: "acme-us",
        sender: "prod-us",
        own: false,
        key: None,
        in_reply_to: Some(sent_id),
        deadline: later(3600),
    };
    let skew = Deadlines {
        skew: jiff::SignedDuration::from_hours(1),
        longest_wait: jiff::SignedDuration::from_hours(24 * 7),
    };
    db.receive_parcels(
        &[reply],
        later(1),
        std::num::NonZeroU64::new(10).unwrap(),
        skew,
    )
    .await
    .unwrap();
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    let reply_state = async || -> String {
        sqlx::query_scalar("SELECT state FROM parcel_copies WHERE depot IS NULL")
            .fetch_one(pool)
            .await
            .unwrap()
    };
    step(&mut dispatcher, later(2)).await;
    assert_eq!(reply_state().await, "unread", "its run still runs");
    sqlx::query("UPDATE runs SET state = 'success', ended_at = '2026-01-01T00:00:00.000000Z'")
        .execute(pool)
        .await
        .unwrap();
    step(&mut dispatcher, later(3)).await;
    assert_eq!(reply_state().await, "expired");
}

/// B335: a sensor's `NOT_YET` while its run is cancelling ends it `cancelled` (queued again, the
/// run never ended), the Parcel it was handed given back unread, no return counted.
#[tokio::test]
async fn not_yet_on_a_cancelling_run_ends_the_sensor() {
    let (mut dispatcher, db, run_id) = with_run(parcel_sensor_dag()).await;
    step(&mut dispatcher, later(1)).await;
    let first = "0193a000-0000-7000-8000-000000000001";
    delivered_at(&db, first, later(1)).await;
    let out = dispatcher
        .step(&InRound::for_tests(), later(2))
        .await
        .unwrap();
    assert_eq!(out.len(), 1);
    let attempt = assignment(&out[0]).attempt_id.clone();
    dispatcher
        .started(&WorkerId::new("w1"), &started(&attempt), later(2))
        .await
        .unwrap();
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query(
        "UPDATE runs SET cancel_requested_at = '2026-01-01T00:00:00.000000Z' WHERE id = $1",
    )
    .bind(&run_id)
    .execute(pool)
    .await
    .unwrap();
    let not_yet = pb::Finished {
        outcome: "NotYet".to_owned(),
        ..finished(&attempt, pb::AttemptStatus::Success, &json!(null))
    };
    dispatcher
        .finished(
            &InRound::for_tests(),
            &WorkerId::new("w1"),
            &not_yet,
            later(3),
        )
        .await
        .unwrap();
    step(&mut dispatcher, later(4)).await;
    let run_state: String = sqlx::query_scalar("SELECT state FROM runs WHERE id = $1")
        .bind(&run_id)
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(run_state, "cancelled", "the run ends");
    let copy: (String, i64) =
        sqlx::query_as("SELECT state, returns FROM parcel_copies WHERE parcel_id = $1")
            .bind(first)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(copy, ("unread".to_owned(), 0));
}

/// agy's review of M5.5d1 and d3: a `Parcel` node's data and key are checked as the API checks a
/// sent Parcel's (size, depth; the key's own rules; a NUL never comes, the database replacing it,
/// decision 114): refused, the attempt failed, nothing queued, never left to the receiver.
#[tokio::test]
async fn a_nodes_data_and_key_are_checked_as_the_apis() {
    let mut deep = json!(1);
    for _ in 0..101 {
        deep = json!([deep]);
    }
    for extra in [
        json!({"data": {"literal": deep}}),
        json!({"key": {"literal": "a\u{1}b"}}),
        json!({"key": {"literal": ""}}),
    ] {
        let (mut dispatcher, db, run_id) = sending(sending_dag(&extra, 0)).await;
        step(&mut dispatcher, ts(NOW)).await;
        assert_eq!(
            state_of(&db, run_id.as_str(), "start").await.0,
            TaskInstanceState::Failed,
            "{extra}"
        );
        let attempts = db.task_attempts(&run_id, &id("start")).await.unwrap();
        assert_eq!(
            attempts[0].error_kind.as_deref(),
            Some(PARCEL_REFUSED),
            "{extra}"
        );
        let parcel = parcel_ids(&db).await.remove(0);
        assert_eq!(db.sent_parcel(&parcel).await.unwrap(), None, "{extra}");
    }
}

/// agy's fifteenth review of M5.5d2: a queued instance that may no longer run (it or its run
/// cancelling, its run ended) takes nothing, has no sensor wait and no turn.
#[tokio::test]
async fn a_queued_instance_that_may_not_run_takes_nothing_and_waits_for_nothing() {
    use schedr_db::parcels::holds::{Source, Take};
    for stopping in [
        "UPDATE runs SET cancel_requested_at = '2026-01-01T00:00:00.000000Z'",
        "UPDATE task_instances SET cancel_requested_at = '2026-01-01T00:00:00.000000Z'",
        "UPDATE runs SET state = 'failed'",
    ] {
        let (mut dispatcher, db, run_id) = with_run(parcel_sensor_dag()).await;
        step(&mut dispatcher, later(1)).await;
        delivered_at(&db, "0193a000-0000-7000-8000-000000000001", later(1)).await;
        let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
            unreachable!()
        };
        let instance: String = sqlx::query_scalar(
            "SELECT id FROM task_instances WHERE run_id = $1 AND state = 'queued' LIMIT 1",
        )
        .bind(&run_id)
        .fetch_one(pool)
        .await
        .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(stopping.to_owned()))
            .execute(pool)
            .await
            .unwrap();
        // Its wait not started yet: nothing starts it (agy's sixteenth review: the start's
        // guard went untested, the wait having started in the first step).
        sqlx::query("UPDATE task_instances SET waiting_since = NULL WHERE id = $1")
            .bind(&instance)
            .execute(pool)
            .await
            .unwrap();
        let senders = [schedr_model::parcels::SenderPattern::new("*/*").unwrap()];
        let take = Take {
            dag_id: &DagId::new("sync").unwrap(),
            source: Source::Depot("orders"),
            senders: &senders,
            key: None,
            in_reply_to: None,
            most: 1,
            settled_by: None,
            after: None,
        };
        assert_eq!(
            db.take_parcels(&instance, &take).await.unwrap().len(),
            0,
            "{stopping}"
        );
        assert_eq!(
            db.sensor_wait(
                &TaskInstanceId::new(&instance),
                later(2),
                schedr_db::run_of::WaitBy::Turn
            )
            .await
            .unwrap(),
            None,
            "{stopping}"
        );
        assert_eq!(
            db.ready_since(&TaskInstanceId::new(&instance))
                .await
                .unwrap(),
            None,
            "{stopping}"
        );
        let since: Option<String> =
            sqlx::query_scalar("SELECT waiting_since FROM task_instances WHERE id = $1")
                .bind(&instance)
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(since, None, "{stopping}: no wait started");
    }
}

/// Decision 556: a node's annotations are literals or from upstream, read for the run and sent
/// with its Parcel; one that isn't a text refuses it, saying which.
#[tokio::test]
async fn a_parcel_nodes_annotations_are_read_for_the_run() {
    let run = json!({"ref": {"kind": "dag_ctx", "field": "run_id"}});
    // agy's review of R1.5.2n: a time is read as the text it is shown as, as a key is.
    let at = json!({"ref": {"kind": "dag_ctx", "field": "planned_for"}});
    let annotated =
        json!({"key": at, "annotations": {"at": at, "by": {"literal": "etl"}, "run.id": run}});
    let (mut dispatcher, db, run_id) = sending(sending_dag(&annotated, 0)).await;
    step(&mut dispatcher, ts(NOW)).await;
    let id = parcel_ids(&db).await.remove(0);
    let sent = db.sent_parcel(&id).await.unwrap().expect("queued");
    let pairs: Vec<_> = sent.annotations.iter().collect();
    let at = sent.key.as_deref().unwrap();
    assert!(at.starts_with("2026-"), "{at}");
    assert_eq!(
        pairs,
        [("at", at), ("by", "etl"), ("run.id", run_id.as_str())]
    );

    let number = json!({"annotations": {"n": {"literal": 3}}});
    let (mut dispatcher, db, run_id) = sending(sending_dag(&number, 0)).await;
    step(&mut dispatcher, ts(NOW)).await;
    let attempts = db.task_attempts(&run_id, &id_of("start")).await.unwrap();
    assert_eq!(attempts[0].error_kind.as_deref(), Some(PARCEL_REFUSED));
}

fn id_of(task: &str) -> schedr_model::TaskId {
    id(task)
}

/// Decision 557: waiting for `Read`, a `refused` receipt ends the node `Refused` with its reason,
/// the run successful; waiting for `Delivered`, it implies it (decision note 130).
#[tokio::test]
async fn a_refused_parcel_ends_its_node_refused_with_its_reason() {
    for (wait_for, outcome) in [("read", "Refused"), ("delivered", "Delivered")] {
        let dag = sending_dag(&json!({"wait_for": wait_for}), 0);
        let (mut dispatcher, db, run_id) = sending(dag).await;
        step(&mut dispatcher, ts(NOW)).await;
        let id = parcel_ids(&db).await.remove(0);
        let refused = |dag| Receipt {
            parcel_id: &id,
            said: Said::Refused,
            reason: Some("no such customer"),
            dag,
            federation: "acme-eu",
            sender: "prod-eu",
            postman: "eu-post",
            at: ts(NOW),
        };
        let receipts = [refused(Some("intake")), refused(None)];
        db.take_receipts(&receipts).await.unwrap();
        step(&mut dispatcher, later(1)).await;
        let instances = db.run_instances(&run_id).await.unwrap();
        let start = instances.iter().find(|i| i.task_id == "start").unwrap();
        assert_eq!(start.state, TaskInstanceState::Success);
        assert_eq!(start.outcome.as_deref(), Some(outcome));
        let mut want = json!({"id": id});
        if outcome == "Refused" {
            want["reason"] = json!("no such customer");
        }
        assert_eq!(output_of(&db, run_id.as_str(), "start").await, want);
    }
}
