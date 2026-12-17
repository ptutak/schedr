use schedr_model::{DagId, RunId, TaskId, TaskInstanceId};
use std::num::NonZeroU64;

use pretty_assertions::assert_eq;
use serde_json::json;

use super::*;
use jiff::SignedDuration;
use schedr_model::parcels::SenderPattern;

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

fn sqlite(db: &Database) -> &sqlx::SqlitePool {
    match db.pool() {
        crate::database::Pool::Sqlite(pool) => pool,
        crate::database::Pool::Postgres(_) => panic!("expected SQLite"),
    }
}

async fn execute(db: &Database, statement: &str) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(statement.to_owned()))
        .execute(sqlite(db))
        .await
        .unwrap();
}

async fn db() -> Database {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    execute(
        &db,
        "INSERT INTO dags (dag_id, first_seen_at) VALUES ('intake', '2026-12-07T00:00:00Z'); \
         INSERT INTO parse_results (id, root, content_hash, schedr_version, worker_id, parsed_at) \
         VALUES ('p1', 'etl', 'h1', '1.4', 'w1', '2026-12-07T00:00:00Z'); \
         INSERT INTO dag_versions (id, dag_id, parse_result_id, dag_json, created_at) \
         VALUES ('v1', 'intake', 'p1', '{}', '2026-12-07T00:00:00Z');",
    )
    .await;
    db
}

/// A run of `intake` in `state`.
async fn run(db: &Database, id: &str, state: &str) {
    execute(
        db,
        &format!(
            "INSERT INTO runs (id, dag_id, dag_version_id, kind, state, planned_for, since, \
             triggered_at, triggered_by) VALUES ('{id}', 'intake', 'v1', 'manual', '{state}', \
             '2026-12-07T00:00:00Z', '2026-12-07T00:00:00Z', '2026-12-07T00:00:00Z', 'anna')"
        ),
    )
    .await;
}

/// Every sender, as a depot reader's: one accepts some, never none.
static INTAKE: std::sync::LazyLock<DagId> =
    std::sync::LazyLock::new(|| DagId::new("intake").unwrap());
static ANY: std::sync::LazyLock<Vec<SenderPattern>> =
    std::sync::LazyLock::new(|| vec![SenderPattern::new("*/*").unwrap()]);

/// `intake` reads `depot` from `senders`.
async fn reads(db: &Database, depot: &str, senders: &[&str]) {
    let senders = senders
        .iter()
        .map(|s| SenderPattern::new(*s).unwrap())
        .collect();
    db.set_depot_readers(
        &DagId::new("intake").unwrap(),
        &[DepotReader {
            depot: depot.to_owned(),
            senders,
            read_by: ReadBy::All,
        }],
    )
    .await
    .unwrap();
}

/// One ageing pass as the retention job makes it: copies unread past `max_age` expire, then
/// what nothing may ask of goes; (copies expired, rows gone).
async fn age(db: &Database, now: Timestamp, max_age: SignedDuration) -> (u64, u64) {
    let before = now.checked_sub(max_age).unwrap();
    let expired = db.expire_parcels(before, 1000).await.unwrap();
    let gone = db.forget_received_parcels(now, 1000).await.unwrap()
        + db.forget_sent_parcels(now, 1000).await.unwrap();
    (expired, gone)
}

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

fn cap(n: u64) -> NonZeroU64 {
    NonZeroU64::new(n).unwrap()
}

const ID: &str = "0193a000-0000-7000-8000-000000000001";
const ID2: &str = "0193a000-0000-7000-8000-000000000002";
const RUN: &str = "0193a000-0000-7000-8000-0000000000aa";
static RUN_ID: std::sync::LazyLock<RunId> = std::sync::LazyLock::new(|| RunId::new(RUN));

fn parcel<'a>(id: &'a str, data: &'a serde_json::Value, awaits: Awaits) -> NewParcel<'a> {
    NewParcel {
        annotations: &schedr_model::annotations::NONE,
        id,
        to_federation: "acme-eu",
        to_sender: "prod-eu",
        depot: Some("orders"),
        key: Some("o-1"),
        in_reply_to: None,
        data,
        deadline: ts("2026-12-07T11:00:00Z"),
        run_id: None,
        awaits,
    }
}

fn arriving<'a>(id: &'a str, what: Incoming<'a>) -> Delivered<'a> {
    Delivered {
        id,
        what,
        federation: "acme-us",
        sender: "prod-us",
        own: false,
        key: Some("o-1"),
        in_reply_to: None,
        deadline: ts("2026-12-07T11:00:00Z"),
    }
}

fn receipt(said: Said<'_>) -> Receipt<'_> {
    Receipt {
        parcel_id: ID,
        said,
        reason: None,
        dag: None,
        federation: "acme-eu",
        sender: "prod-eu",
        postman: "eu-post",
        at: ts("2026-12-07T10:01:00Z"),
    }
}

#[tokio::test]
async fn a_parcel_is_queued_once_per_id_and_key_and_refused_past_the_cap() {
    let db = db().await;
    let data = json!({"order": 1});
    let now = ts("2026-12-07T10:00:00Z");
    let first = db
        .send_parcel(
            &parcel(ID, &data, Awaits::Delivered),
            "anna",
            Some("k1"),
            now,
            2,
        )
        .await
        .unwrap();
    let SentParcel::New(sent) = first else {
        panic!("{first:?}")
    };
    assert_eq!(sent.state, OutState::Sending);
    // The same ID again (a node's retry): that Parcel.
    let again = db
        .send_parcel(&parcel(ID, &data, Awaits::Delivered), "anna", None, now, 2)
        .await
        .unwrap();
    assert_eq!(again, SentParcel::Again(sent.clone()));
    // The same key with other data: taken.
    let other = json!({"order": 2});
    let taken = db
        .send_parcel(
            &parcel(ID2, &other, Awaits::Delivered),
            "anna",
            Some("k1"),
            now,
            2,
        )
        .await
        .unwrap();
    assert_eq!(taken, SentParcel::KeyTaken);
    // A second fills the cap of 2; a third is refused, nothing queued.
    db.send_parcel(
        &parcel(ID2, &other, Awaits::Delivered),
        "anna",
        None,
        now,
        2,
    )
    .await
    .unwrap();
    let third = "0193a000-0000-7000-8000-000000000003";
    let full = db
        .send_parcel(
            &parcel(third, &other, Awaits::Delivered),
            "anna",
            None,
            now,
            2,
        )
        .await
        .unwrap();
    assert_eq!(full, SentParcel::Full(2));
    assert_eq!(db.sent_parcel(third).await.unwrap(), None);
}

#[tokio::test]
async fn a_parcel_repeats_whole_until_delivered_then_probes_until_read_then_stops() {
    let db = db().await;
    let data = json!({"order": 1});
    let now = ts("2026-12-07T10:00:00Z");
    db.send_parcel(&parcel(ID, &data, Awaits::Read), "anna", None, now, 10)
        .await
        .unwrap();
    // Every bus of its postman took it (B340): its receipts alone decide.
    db.parcels_carried(&[ID.to_owned()]).await.unwrap();
    let due = db.parcels_due(10, now, REPEAT).await.unwrap();
    assert!(
        matches!(due.as_slice(), [Due::Whole(p)] if p.id == ID),
        "{due:?}"
    );
    // Not due again before its back-off (10 s after the first try).
    assert_eq!(
        db.parcels_due(10, ts("2026-12-07T10:00:05Z"), REPEAT)
            .await
            .unwrap(),
        vec![]
    );
    let due = db
        .parcels_due(10, ts("2026-12-07T10:00:10Z"), REPEAT)
        .await
        .unwrap();
    assert!(matches!(due.as_slice(), [Due::Whole(_)]), "{due:?}");
    // Delivered: it waits for `read`, so it probes.
    assert_eq!(
        db.take_receipts(&[receipt(Said::Delivered)]).await.unwrap(),
        vec![true]
    );
    let due = db
        .parcels_due(10, ts("2026-12-07T10:05:00Z"), REPEAT)
        .await
        .unwrap();
    assert!(
        matches!(due.as_slice(), [Due::Probe { id, .. }] if id == ID),
        "{due:?}"
    );
    // Read: no more repeats.
    assert_eq!(
        db.take_receipts(&[receipt(Said::Read)]).await.unwrap(),
        vec![true]
    );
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
}

#[tokio::test]
async fn a_parcel_waiting_for_delivered_stops_at_it_and_any_parcel_at_its_deadline() {
    let db = db().await;
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    db.send_parcel(&parcel(ID, &data, Awaits::Delivered), "anna", None, now, 10)
        .await
        .unwrap();
    // Every bus of its postman took it (B340): its receipts alone decide.
    db.parcels_carried(&[ID.to_owned()]).await.unwrap();
    db.send_parcel(
        &parcel(ID2, &data, Awaits::Delivered),
        "anna",
        None,
        now,
        10,
    )
    .await
    .unwrap();
    // Every bus of its postman took it (B340): its receipts alone decide.
    db.parcels_carried(&[ID2.to_owned()]).await.unwrap();
    db.take_receipts(&[receipt(Said::Delivered)]).await.unwrap();
    let due = db.parcels_due(10, now, REPEAT).await.unwrap();
    assert!(
        matches!(due.as_slice(), [Due::Whole(p)] if p.id == ID2),
        "{due:?}"
    );
    // Past the deadline (11:00) nothing repeats, though no receipt came.
    assert_eq!(
        db.parcels_due(10, ts("2026-12-07T11:00:00Z"), REPEAT)
            .await
            .unwrap(),
        vec![]
    );
}

#[tokio::test]
async fn a_parcel_is_stored_once_and_every_repeat_is_answered_with_its_state() {
    let db = db().await;
    reads(&db, "orders", &["acme-us/*"]).await;
    let data = json!({"order": 1});
    let now = ts("2026-12-07T10:00:00Z");
    let item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    let first = db
        .receive_parcels(std::slice::from_ref(&item), now, cap(10), SKEW)
        .await
        .unwrap();
    assert_eq!(first, vec![Answer::delivered()]);
    let again = db
        .receive_parcels(&[item], now, cap(10), SKEW)
        .await
        .unwrap();
    assert_eq!(again, vec![Answer::delivered()]);
    let probe = db
        .receive_parcels(&[arriving(ID, Incoming::Probe)], now, cap(10), SKEW)
        .await
        .unwrap();
    assert_eq!(probe, vec![Answer::delivered()]);
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM depot_parcels")
        .fetch_one(sqlite(&db))
        .await
        .unwrap();
    assert_eq!(count, 1);
    // Another sender probing the ID learns nothing of it.
    let mut foreign = arriving(ID, Incoming::Probe);
    foreign.federation = "evil";
    let answer = db
        .receive_parcels(&[foreign], now, cap(10), SKEW)
        .await
        .unwrap();
    assert_eq!(answer, vec![Answer::NotHere(NotHere::Unknown)]);
}

#[tokio::test]
async fn no_depot_a_sender_not_accepted_and_an_unknown_probe_are_not_here() {
    let db = db().await;
    reads(&db, "orders", &["acme-eu/*"]).await;
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    let answers = db
        .receive_parcels(
            &[
                arriving(
                    ID,
                    Incoming::Parcel {
                        depot: "invoices",
                        data: &data,
                    },
                ),
                arriving(
                    ID2,
                    Incoming::Parcel {
                        depot: "orders",
                        data: &data,
                    },
                ),
                arriving("0193a000-0000-7000-8000-000000000003", Incoming::Probe),
            ],
            now,
            cap(10),
            SKEW,
        )
        .await
        .unwrap();
    assert_eq!(
        answers,
        vec![
            Answer::NotHere(NotHere::NoDepot),
            Answer::NotHere(NotHere::SenderNotAccepted),
            Answer::NotHere(NotHere::Unknown),
        ]
    );
}

#[tokio::test]
async fn a_full_depot_refuses_and_pushes_nothing_out() {
    let db = db().await;
    reads(&db, "orders", &["*/*"]).await;
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    let answers = db
        .receive_parcels(
            &[
                arriving(
                    ID,
                    Incoming::Parcel {
                        depot: "orders",
                        data: &data,
                    },
                ),
                arriving(
                    ID2,
                    Incoming::Parcel {
                        depot: "orders",
                        data: &data,
                    },
                ),
            ],
            now,
            cap(1),
            SKEW,
        )
        .await
        .unwrap();
    assert_eq!(answers, vec![Answer::delivered(), Answer::Full]);
    // The first is still answered with its state.
    let probe = db
        .receive_parcels(&[arriving(ID, Incoming::Probe)], now, cap(1), SKEW)
        .await
        .unwrap();
    assert_eq!(probe, vec![Answer::delivered()]);
}

#[tokio::test]
async fn a_reply_needs_its_parcels_run_going_and_its_addressee() {
    let db = db().await;
    run(&db, RUN, "running").await;
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    // This deployment sent ID to acme-us/prod-us from the run.
    let mut sent = parcel(ID, &data, Awaits::Delivered);
    sent.to_federation = "acme-us";
    sent.to_sender = "prod-us";
    sent.run_id = Some(&RUN_ID);
    db.send_parcel(&sent, "task:run/a", None, now, 10)
        .await
        .unwrap();
    let reply = |id: &'static str| {
        let mut item = arriving(id, Incoming::Reply { data: &data });
        item.in_reply_to = Some(ID);
        item
    };
    let mut stranger = reply("0193a000-0000-7000-8000-000000000003");
    stranger.sender = "dev-us";
    let answers = db
        .receive_parcels(&[reply(ID2), stranger], now, cap(10), SKEW)
        .await
        .unwrap();
    assert_eq!(
        answers,
        vec![
            Answer::delivered(),
            Answer::NotHere(NotHere::NotItsAddressee)
        ]
    );
    // The run ended: its reply box is closed.
    execute(
        &db,
        &format!("UPDATE runs SET state = 'success' WHERE id = '{RUN}'"),
    )
    .await;
    let late = db
        .receive_parcels(
            &[reply("0193a000-0000-7000-8000-000000000004")],
            now,
            cap(10),
            SKEW,
        )
        .await
        .unwrap();
    assert_eq!(late, vec![Answer::NotHere(NotHere::NothingToAnswer)]);
}

#[tokio::test]
async fn receipts_about_parcels_not_ours_or_from_others_are_ignored_and_never_go_back() {
    let db = db().await;
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    db.send_parcel(&parcel(ID, &data, Awaits::Read), "anna", None, now, 10)
        .await
        .unwrap();
    let mut unknown = receipt(Said::Delivered);
    unknown.parcel_id = ID2;
    let mut stranger = receipt(Said::Delivered);
    stranger.sender = "dev-eu";
    assert_eq!(
        db.take_receipts(&[unknown, stranger]).await.unwrap(),
        vec![false, false]
    );
    // Read, then another deployment of the name says expired: read stays.
    db.take_receipts(&[receipt(Said::Read), receipt(Said::Expired)])
        .await
        .unwrap();
    assert_eq!(
        db.sent_parcel(ID).await.unwrap().unwrap().state,
        OutState::Read
    );
    // A late `delivered` doesn't move it back.
    db.take_receipts(&[receipt(Said::Delivered)]).await.unwrap();
    assert_eq!(
        db.sent_parcel(ID).await.unwrap().unwrap().state,
        OutState::Read
    );
}

#[tokio::test]
async fn hints_are_kept_the_latest_per_postman_and_never_move_a_parcel() {
    let db = db().await;
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    db.send_parcel(&parcel(ID, &data, Awaits::Delivered), "anna", None, now, 10)
        .await
        .unwrap();
    let mut first = receipt(Said::NotHere);
    first.reason = Some("no_depot");
    let mut later = first.clone();
    later.at = ts("2026-12-07T10:02:00Z");
    db.take_receipts(&[first, later]).await.unwrap();
    let kept = db.parcel_receipts(ID).await.unwrap();
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert_eq!(kept[0].at, ts("2026-12-07T10:02:00Z"));
    assert_eq!(
        db.sent_parcel(ID).await.unwrap().unwrap().state,
        OutState::Sending
    );
    // Still repeating.
    assert_eq!(db.parcels_due(10, now, REPEAT).await.unwrap().len(), 1);
}

#[tokio::test]
async fn an_unread_parcel_expires_and_its_tombstone_answers_until_its_deadline_and_skew() {
    let db = db().await;
    reads(&db, "orders", &["*/*"]).await;
    let data = json!(1);
    let received = ts("2026-12-07T10:00:00Z");
    let mut item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    item.deadline = ts("2026-12-20T00:00:00Z");
    db.receive_parcels(&[item.clone()], received, cap(10), SKEW)
        .await
        .unwrap();
    let week = SignedDuration::from_hours(7 * 24);
    let (expired, gone) = age(&db, ts("2026-12-14T10:00:00Z"), week).await;
    assert_eq!((expired, gone), (1, 0));
    // A repeat after it expired is answered `expired`, never stored again.
    let again = db
        .receive_parcels(&[item.clone()], ts("2026-12-15T00:00:00Z"), cap(10), SKEW)
        .await
        .unwrap();
    assert_eq!(
        again,
        vec![Answer::Stored(
            OutState::Expired,
            Some("aged".to_owned()),
            vec![("intake".to_owned(), CopyDone::Expired(Expiry::Aged))],
        )]
    );
    // Remembered past its deadline (20th) for the skew (1 h), then forgotten.
    let (_, gone) = age(&db, ts("2026-12-20T00:30:00Z"), week).await;
    assert_eq!(gone, 0);
    let (_, gone) = age(&db, ts("2026-12-20T01:00:00Z"), week).await;
    assert_eq!(gone, 1);
}

#[tokio::test]
async fn a_sent_parcel_is_forgotten_past_its_deadline_once_its_run_ended() {
    let db = db().await;
    run(&db, RUN, "running").await;
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    let mut sent = parcel(ID, &data, Awaits::Delivered);
    sent.run_id = Some(&RUN_ID);
    db.send_parcel(&sent, "task:run/a", None, now, 10)
        .await
        .unwrap();
    let week = SignedDuration::from_hours(7 * 24);
    let after = ts("2026-12-07T12:00:00Z");
    // Past its deadline, its run going: kept for its reply box.
    assert_eq!(age(&db, after, week).await.1, 0);
    execute(
        &db,
        &format!("UPDATE runs SET state = 'failed' WHERE id = '{RUN}'"),
    )
    .await;
    // Its run marked open as it sent (decision note 117): kept until a round closed its box.
    assert_eq!(age(&db, after, week).await.1, 0);
    db.settle_parcels(3, 100, crate::parcels::holds::Settling::Due)
        .await
        .unwrap();
    assert_eq!(age(&db, after, week).await.1, 1);
    assert_eq!(db.sent_parcel(ID).await.unwrap(), None);
}

#[tokio::test]
async fn a_dags_readers_are_replaced_and_removed() {
    let db = db().await;
    reads(&db, "orders", &["*/*"]).await;
    db.set_depot_readers(&DagId::new("intake").unwrap(), &[])
        .await
        .unwrap();
    let data = json!(1);
    let answers = db
        .receive_parcels(
            &[arriving(
                ID,
                Incoming::Parcel {
                    depot: "orders",
                    data: &data,
                },
            )],
            ts("2026-12-07T10:00:00Z"),
            cap(10),
            SKEW,
        )
        .await
        .unwrap();
    assert_eq!(answers, vec![Answer::NotHere(NotHere::NoDepot)]);
}

/// `dag` reads `depot` from every sender, with `read_by`.
async fn dag_reads(db: &Database, dag: &str, depot: &str, read_by: ReadBy) {
    execute(
        db,
        &format!(
            "INSERT OR IGNORE INTO dags (dag_id, first_seen_at) VALUES ('{dag}', '2026-12-07')"
        ),
    )
    .await;
    db.set_depot_readers(
        &DagId::new(dag).unwrap(),
        &[DepotReader {
            depot: depot.to_owned(),
            senders: vec![SenderPattern::new("*/*").unwrap()],
            read_by,
        }],
    )
    .await
    .unwrap();
}

/// Sets `dag`'s copy of `ID` to `state`, as a run settling it would (M5.5d's part).
async fn copy_state(db: &Database, dag: &str, state: &str) {
    execute(
        db,
        &format!("UPDATE parcel_copies SET state = '{state}' WHERE parcel_id = '{ID}' AND dag_id = '{dag}'"),
    )
    .await;
}

async fn probe_answer(db: &Database) -> Answer {
    db.receive_parcels(
        &[arriving(ID, Incoming::Probe)],
        ts("2026-12-07T10:00:00Z"),
        cap(10),
        SKEW,
    )
    .await
    .unwrap()
    .remove(0)
}

/// Decision note 104: each DAG reading a depot gets a copy; with `ReadBy::All` the Parcel is
/// read once every copy is, the copies done listed by DAG.
#[tokio::test]
async fn each_dag_reading_a_depot_gets_a_copy_and_all_settles_it() {
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    dag_reads(&db, "audit", "orders", ReadBy::All).await;
    let data = json!(1);
    let stored = db
        .receive_parcels(
            &[arriving(
                ID,
                Incoming::Parcel {
                    depot: "orders",
                    data: &data,
                },
            )],
            ts("2026-12-07T10:00:00Z"),
            cap(10),
            SKEW,
        )
        .await
        .unwrap();
    assert_eq!(stored, vec![Answer::delivered()]);
    copy_state(&db, "intake", "read").await;
    assert_eq!(
        probe_answer(&db).await,
        Answer::Stored(
            OutState::PartlyRead,
            None,
            vec![("intake".to_owned(), CopyDone::Read)]
        )
    );
    copy_state(&db, "audit", "read").await;
    assert_eq!(
        probe_answer(&db).await,
        Answer::Stored(
            OutState::Read,
            None,
            vec![
                ("audit".to_owned(), CopyDone::Read),
                ("intake".to_owned(), CopyDone::Read)
            ]
        )
    );
}

/// `ReadBy::AtLeastOne`: read once one copy is, never partly read (decision note 107).
#[tokio::test]
async fn at_least_one_is_read_once_one_copy_is() {
    let db = db().await;
    dag_reads(&db, "intake", "alerts", ReadBy::AtLeastOne).await;
    dag_reads(&db, "audit", "alerts", ReadBy::AtLeastOne).await;
    let data = json!(1);
    db.receive_parcels(
        &[arriving(
            ID,
            Incoming::Parcel {
                depot: "alerts",
                data: &data,
            },
        )],
        ts("2026-12-07T10:00:00Z"),
        cap(10),
        SKEW,
    )
    .await
    .unwrap();
    copy_state(&db, "audit", "read").await;
    let Answer::Stored(state, _, _) = probe_answer(&db).await else {
        panic!("not stored")
    };
    assert_eq!(state, OutState::Read);
}

/// The cap counts each DAG's open copies of a sender (decision note 104): one DAG at its cap
/// refuses the Parcel for all, nothing pushed out.
#[tokio::test]
async fn the_cap_counts_each_dags_open_copies() {
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let at = ts("2026-12-07T10:00:00Z");
    let parcel = |id| {
        arriving(
            id,
            Incoming::Parcel {
                depot: "orders",
                data: &data,
            },
        )
    };
    assert_eq!(
        db.receive_parcels(&[parcel(ID)], at, cap(1), SKEW)
            .await
            .unwrap(),
        vec![Answer::delivered()]
    );
    assert_eq!(
        db.receive_parcels(&[parcel(ID2)], at, cap(1), SKEW)
            .await
            .unwrap(),
        vec![Answer::Full]
    );
    // Its copy read, the DAG has room again.
    copy_state(&db, "intake", "read").await;
    assert_eq!(
        db.receive_parcels(&[parcel(ID2)], at, cap(1), SKEW)
            .await
            .unwrap(),
        vec![Answer::delivered()]
    );
}

/// Decision note 104: a copy's `read` is recorded once per deployment and DAG however often a
/// probe brings it, and doesn't move the Parcel; its own state does.
#[tokio::test]
async fn a_copys_read_is_recorded_once_and_moves_nothing() {
    let db = db().await;
    let data = json!(1);
    db.send_parcel(
        &parcel(ID, &data, Awaits::Read),
        "anna",
        None,
        ts("2026-12-07T10:00:00Z"),
        10,
    )
    .await
    .unwrap();
    let mut copy = receipt(Said::Read);
    copy.dag = Some("intake");
    db.take_receipts(&[copy.clone(), copy.clone(), copy])
        .await
        .unwrap();
    let kept = db.parcel_receipts(ID).await.unwrap();
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert_eq!(kept[0].dag.as_deref(), Some("intake"));
    assert_eq!(
        db.sent_parcel(ID).await.unwrap().unwrap().state,
        OutState::Sending
    );
    db.take_receipts(&[receipt(Said::Read)]).await.unwrap();
    assert_eq!(
        db.sent_parcel(ID).await.unwrap().unwrap().state,
        OutState::Read
    );
}

/// agy's review of M5.5c1: a repeat changing `wait_for` isn't the same request.
#[tokio::test]
async fn a_repeat_waiting_for_another_receipt_is_another_parcel() {
    let db = db().await;
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    db.send_parcel(
        &parcel(ID, &data, Awaits::Delivered),
        "anna",
        Some("k"),
        now,
        10,
    )
    .await
    .unwrap();
    let again = db
        .send_parcel(
            &parcel(ID2, &data, Awaits::Read),
            "anna",
            Some("k"),
            now,
            10,
        )
        .await
        .unwrap();
    assert_eq!(again, SentParcel::KeyTaken);
}

/// Decision note 105: Parcels have their own limit, and those past their deadline don't count;
/// messages keep their own (a full Parcel outbox never refuses one).
#[tokio::test]
async fn parcels_have_their_own_limit_and_never_block_messages() {
    let db = db().await;
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    db.send_parcel(&parcel(ID, &data, Awaits::Delivered), "anna", None, now, 1)
        .await
        .unwrap();
    let full = db
        .send_parcel(&parcel(ID2, &data, Awaits::Delivered), "anna", None, now, 1)
        .await
        .unwrap();
    assert_eq!(full, SentParcel::Full(1));
    let event = crate::named_events::NewNamedEvent {
        name: "orders.paid",
        key: "k",
        data: &data,
        at: now,
    };
    let sent = db.send_message(&event, "anna", None, now, 1).await.unwrap();
    assert!(matches!(sent, crate::messages::Sent::New(_)), "{sent:?}");
    // Past the first one's deadline (11:00) it no longer counts.
    let later = db
        .send_parcel(
            &parcel(ID2, &data, Awaits::Delivered),
            "anna",
            None,
            ts("2026-12-07T11:00:00Z"),
            1,
        )
        .await
        .unwrap();
    assert!(matches!(later, SentParcel::New(_)), "{later:?}");
}

/// Decision note 104: one reader per depot in a DAG; the database refuses a second.
#[tokio::test]
async fn a_dag_reads_a_depot_through_one_reader() {
    let db = db().await;
    let reader = DepotReader {
        depot: "orders".to_owned(),
        senders: vec![SenderPattern::new("*/*").unwrap()],
        read_by: ReadBy::All,
    };
    assert!(
        db.set_depot_readers(&DagId::new("intake").unwrap(), &[reader.clone(), reader])
            .await
            .is_err()
    );
}

/// Decision note 106: a DAG at its cap gets its copy waiting, the others theirs at once; it is
/// promoted as the DAG's room frees; `full` only when every DAG reading the depot is at its cap.
#[tokio::test]
async fn a_full_dags_copy_waits_and_is_promoted_as_room_frees() {
    let db = db().await;
    dag_reads(&db, "nightly", "orders", ReadBy::All).await;
    let data = json!(1);
    let at = ts("2026-12-07T10:00:00Z");
    let parcel = |id| {
        arriving(
            id,
            Incoming::Parcel {
                depot: "orders",
                data: &data,
            },
        )
    };
    // nightly alone holds its one: full.
    db.receive_parcels(&[parcel(ID)], at, cap(1), SKEW)
        .await
        .unwrap();
    dag_reads(&db, "fast", "orders", ReadBy::All).await;
    // fast has room: stored, fast's copy unread, nightly's waiting.
    assert_eq!(
        db.receive_parcels(&[parcel(ID2)], at, cap(1), SKEW)
            .await
            .unwrap(),
        vec![Answer::delivered()]
    );
    let states: Vec<(String, String)> = sqlx::query_as(
        "SELECT dag_id, state FROM parcel_copies WHERE parcel_id = $1 ORDER BY dag_id",
    )
    .bind(ID2)
    .fetch_all(sqlite(&db))
    .await
    .unwrap();
    assert_eq!(
        states,
        [
            ("fast".to_owned(), "unread".to_owned()),
            ("nightly".to_owned(), "waiting".to_owned())
        ]
    );
    // Both now at their cap: full.
    let third = "0193a000-0000-7000-8000-000000000003";
    assert_eq!(
        db.receive_parcels(&[parcel(third)], at, cap(1), SKEW)
            .await
            .unwrap(),
        vec![Answer::Full]
    );
    // nightly's first is read: its waiting copy is promoted.
    copy_state(&db, "nightly", "read").await;
    assert_eq!(db.promote_waiting(cap(1), 100).await.unwrap(), 1);
    let promoted: String = sqlx::query_scalar(
        "SELECT state FROM parcel_copies WHERE parcel_id = $1 AND dag_id = 'nightly'",
    )
    .bind(ID2)
    .fetch_one(sqlite(&db))
    .await
    .unwrap();
    assert_eq!(promoted, "unread");
    assert_eq!(db.promote_waiting(cap(1), 100).await.unwrap(), 0);
}

/// agy's second review of M5.5c: promotion takes the keys with room, oldest waiting first, so
/// none starves behind full ones; at most `batch` copies a call.
#[tokio::test]
async fn promotion_skips_full_keys_and_keeps_to_its_batch() {
    let db = db().await;
    dag_reads(&db, "a", "orders", ReadBy::All).await;
    dag_reads(&db, "b", "orders", ReadBy::All).await;
    // Waiting copies of a (still full: an unread one) and of b (room: nothing open), a's first.
    let insert = |id: &str, dag: &str, state: &str, at: &str| {
        format!(
            "INSERT INTO depot_parcels (id, depot, from_federation, from_sender, own, data, \
             received_at, deadline, keep_until, read_by) VALUES ('{id}', 'orders', 'acme-us', \
             'prod-us', 0, '1', '{at}', '2026-12-30T00:00:00Z', '2026-12-30T00:00:00Z', 'all') \
             ON CONFLICT DO NOTHING; \
             INSERT INTO parcel_copies (parcel_id, dag_id, depot, from_federation, from_sender, \
             received_at, state, returns) VALUES ('{id}', '{dag}', 'orders', 'acme-us', \
             'prod-us', '{at}', '{state}', 0)"
        )
    };
    let ids: Vec<String> = (1..=5)
        .map(|n| format!("0193a000-0000-7000-8000-00000000010{n}"))
        .collect();
    for statement in [
        insert(&ids[0], "a", "unread", "2026-12-07T09:00:00Z"),
        insert(&ids[1], "a", "waiting", "2026-12-07T09:01:00Z"),
        insert(&ids[2], "b", "waiting", "2026-12-07T09:02:00Z"),
        insert(&ids[3], "b", "waiting", "2026-12-07T09:03:00Z"),
        insert(&ids[4], "b", "waiting", "2026-12-07T09:04:00Z"),
    ] {
        for one in statement.split("; ") {
            execute(&db, one).await;
        }
    }
    // At its cap of 1, a is full: b's oldest goes first though a's waited longer.
    assert_eq!(db.promote_waiting(cap(1), 1).await.unwrap(), 1);
    let unread: Vec<(String, String)> = sqlx::query_as(
        "SELECT dag_id, parcel_id FROM parcel_copies WHERE state = 'unread' ORDER BY received_at",
    )
    .fetch_all(sqlite(&db))
    .await
    .unwrap();
    assert_eq!(
        unread,
        [
            ("a".to_owned(), ids[0].clone()),
            ("b".to_owned(), ids[2].clone())
        ]
    );
    // With room for all, a call still promotes at most its batch.
    assert_eq!(db.promote_waiting(cap(10), 2).await.unwrap(), 2);
    assert_eq!(db.promote_waiting(cap(10), 2).await.unwrap(), 1);
}

/// Pauses `dag`: its trigger switched off (decision 459).
async fn pause(db: &Database, dag: &str) {
    execute(
        db,
        &format!("INSERT INTO dag_triggers (dag_id, kind, paused) VALUES ('{dag}', 'schedule', 1)"),
    )
    .await;
}

/// Decision note 107: under `ReadBy::All` a paused DAG's open or expired copy isn't counted; a
/// copy read is, paused since or not; `expired` only when no counted copy was read, never after
/// `partly_read`; `partly_read_final` once nothing counted is open (DN113).
#[tokio::test]
async fn paused_dags_arent_counted_and_expired_means_none_read() {
    let db = db().await;
    for dag in ["fast", "slow", "nightly"] {
        dag_reads(&db, dag, "orders", ReadBy::All).await;
    }
    pause(&db, "nightly").await;
    let data = json!(1);
    db.receive_parcels(
        &[arriving(
            ID,
            Incoming::Parcel {
                depot: "orders",
                data: &data,
            },
        )],
        ts("2026-12-07T10:00:00Z"),
        cap(10),
        SKEW,
    )
    .await
    .unwrap();
    let state = |answer: Answer| match answer {
        Answer::Stored(state, why, _) => (state, why),
        other => panic!("not stored: {other:?}"),
    };
    // fast read, slow's copy open, nightly paused: partly read, never expired.
    copy_state(&db, "fast", "read").await;
    assert_eq!(state(probe_answer(&db).await), (OutState::PartlyRead, None));
    // slow's copy expired: nothing counted left open, so final (DN113).
    execute(
        &db,
        "UPDATE parcel_copies SET state = 'expired', expired_why = 'aged' WHERE dag_id = 'slow'",
    )
    .await;
    assert_eq!(
        state(probe_answer(&db).await),
        (OutState::PartlyReadFinal, None)
    );
    // fast paused after reading: its read still counts.
    pause(&db, "fast").await;
    assert_eq!(
        state(probe_answer(&db).await),
        (OutState::PartlyReadFinal, None)
    );
    // Had nothing been read: expired, the paused DAG's unread copy not holding it back.
    execute(
        &db,
        "UPDATE parcel_copies SET state = 'expired', expired_why = 'aged' WHERE dag_id = 'fast'",
    )
    .await;
    assert_eq!(
        state(probe_answer(&db).await),
        (OutState::Expired, Some("aged".to_owned()))
    );
}

/// Decision note 107: every DAG reading a depot paused, nothing is counted: delivered.
#[tokio::test]
async fn with_every_reader_paused_a_parcel_stays_delivered() {
    let db = db().await;
    dag_reads(&db, "nightly", "orders", ReadBy::All).await;
    pause(&db, "nightly").await;
    let data = json!(1);
    db.receive_parcels(
        &[arriving(
            ID,
            Incoming::Parcel {
                depot: "orders",
                data: &data,
            },
        )],
        ts("2026-12-07T10:00:00Z"),
        cap(10),
        SKEW,
    )
    .await
    .unwrap();
    execute(
        &db,
        "UPDATE parcel_copies SET state = 'expired', expired_why = 'aged'",
    )
    .await;
    let Answer::Stored(state, _, _) = probe_answer(&db).await else {
        panic!("not stored")
    };
    assert_eq!(state, OutState::Delivered);
}

/// Decision note 107: the sender's state moves forward only: `partly_read` stops nothing and
/// is never followed by `expired`; `read` follows it.
#[tokio::test]
async fn a_partly_read_parcel_is_never_expired_after() {
    let db = db().await;
    let data = json!(1);
    db.send_parcel(
        &parcel(ID, &data, Awaits::Read),
        "anna",
        None,
        ts("2026-12-07T10:00:00Z"),
        10,
    )
    .await
    .unwrap();
    for (said, state) in [
        (Said::PartlyRead, OutState::PartlyRead),
        (Said::Expired, OutState::PartlyRead),
        (Said::Read, OutState::Read),
    ] {
        db.take_receipts(&[receipt(said)]).await.unwrap();
        let sent = db.sent_parcel(ID).await.unwrap().unwrap();
        assert_eq!(sent.state, state, "after {said:?}");
    }
}

/// agy's third review of M5.5c: a Parcel waiting for `delivered` whose `delivered` receipt was
/// lost stops repeating at `partly_read`; one waiting for `read` probes on.
#[tokio::test]
async fn a_state_past_what_is_awaited_stops_the_repeats() {
    let db = db().await;
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    for (id, awaits) in [(ID, Awaits::Delivered), (ID2, Awaits::Read)] {
        db.send_parcel(&parcel(id, &data, awaits), "anna", None, now, 10)
            .await
            .unwrap();
        // Every bus of its postman took it (B340): its receipts alone decide.
        db.parcels_carried(&[id.to_owned()]).await.unwrap();
        let mut partly = receipt(Said::PartlyRead);
        partly.parcel_id = id;
        db.take_receipts(&[partly]).await.unwrap();
    }
    let repeating: Vec<String> =
        sqlx::query_scalar("SELECT id FROM parcels_out WHERE next_try_at IS NOT NULL")
            .fetch_all(sqlite(&db))
            .await
            .unwrap();
    assert_eq!(repeating, [ID2]);
}

/// Decision note 109 and agy's third review of M5.5c: the limit refuses a new Parcel only; a
/// repeat of one stored is answered with its state whatever its deadline (the limit lowered
/// since, or another webserver's clock).
#[tokio::test]
async fn a_deadline_too_far_refuses_only_a_new_parcel() {
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let at = ts("2026-12-07T10:00:00Z");
    let mut item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    item.deadline = ts("2026-12-20T10:00:00Z");
    let week = Deadlines {
        skew: SignedDuration::from_hours(1),
        longest_wait: SignedDuration::from_hours(7 * 24),
    };
    assert_eq!(
        db.receive_parcels(std::slice::from_ref(&item), at, cap(10), week)
            .await
            .unwrap(),
        [Answer::NotHere(NotHere::TooFar)]
    );
    db.receive_parcels(std::slice::from_ref(&item), at, cap(10), SKEW)
        .await
        .unwrap();
    assert_eq!(
        db.receive_parcels(&[item], at, cap(10), week)
            .await
            .unwrap(),
        [Answer::delivered()]
    );
}

/// Decision note 110 (B329, agy's fourth review of M5.5c): a received Parcel is its sender's:
/// another sender's of the same ID is another Parcel, stored and answered on its own, and an
/// item naming another's ID learns nothing of it (the answer an absent ID gets).
#[tokio::test]
async fn a_received_parcels_id_is_its_senders() {
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let at = ts("2026-12-07T10:00:00Z");
    let mine = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    db.receive_parcels(std::slice::from_ref(&mine), at, cap(10), SKEW)
        .await
        .unwrap();
    copy_state(&db, "intake", "read").await;
    let mut probe = arriving(ID, Incoming::Probe);
    probe.sender = "prod-other";
    // Another sender's probe of the same ID: as for an absent one.
    assert_eq!(
        db.receive_parcels(std::slice::from_ref(&probe), at, cap(10), SKEW)
            .await
            .unwrap(),
        [Answer::NotHere(NotHere::Unknown)]
    );
    let mut theirs = mine.clone();
    theirs.sender = "prod-other";
    assert_eq!(
        db.receive_parcels(std::slice::from_ref(&theirs), at, cap(10), SKEW)
            .await
            .unwrap(),
        [Answer::delivered()]
    );
    let senders = db.received_parcel_senders(ID, None).await.unwrap();
    assert_eq!(senders.len(), 2, "{senders:?}");
    // A run holding one of them answers that one's sender (the user, 2026-12-09: agy's review
    // of M5.5d1 and d3); another run, none held, finds both still.
    execute(
        &db,
        &format!(
            "UPDATE parcel_copies SET state = 'held', held_by = '{RUN}', held_run = '{RUN}' \
             WHERE parcel_id = '{ID}' AND from_sender = 'prod-other'"
        ),
    )
    .await;
    assert_eq!(
        db.received_parcel_senders(ID, Some(&RUN_ID)).await.unwrap(),
        [("acme-us".to_owned(), "prod-other".to_owned())]
    );
    let other = "0193a000-0000-7000-8000-0000000000ff";
    assert_eq!(
        db.received_parcel_senders(ID, Some(&RunId::new(other)))
            .await
            .unwrap()
            .len(),
        2
    );
    execute(
        &db,
        &format!(
            "UPDATE parcel_copies SET state = 'read', held_by = NULL, held_run = NULL \
             WHERE parcel_id = '{ID}' AND from_sender = 'prod-other'"
        ),
    )
    .await;
    // The first sender's is still read.
    let Answer::Stored(state, _, _) = probe_answer(&db).await else {
        panic!("not stored")
    };
    assert_eq!(state, OutState::Read);
}

/// `sender`'s (of `acme-us`) Parcel `id` in `orders`, with `dag`'s copy in `state`, received at
/// `at` and kept until `keep`.
async fn senders_copy(
    db: &Database,
    id: &str,
    sender: &str,
    dag: &str,
    state: &str,
    at: &str,
    keep: &str,
) {
    execute(
        db,
        &format!(
            "INSERT INTO depot_parcels (id, depot, from_federation, from_sender, own, data, \
             received_at, deadline, keep_until, read_by) VALUES ('{id}', 'orders', 'acme-us', \
             '{sender}', 0, '1', '{at}', '{keep}', '{keep}', 'all') ON CONFLICT DO NOTHING"
        ),
    )
    .await;
    execute(
        db,
        &format!(
            "INSERT INTO parcel_copies (parcel_id, dag_id, depot, from_federation, from_sender, \
             received_at, state, returns) VALUES ('{id}', '{dag}', 'orders', 'acme-us', \
             '{sender}', '{at}', '{state}', 0)"
        ),
    )
    .await;
}

/// Each sender's copies of `dag`, by sender and ID: (sender, ID, state).
async fn copies_by_sender(db: &Database, dag: &str) -> Vec<(String, String, String)> {
    sqlx::query_as(
        "SELECT from_sender, parcel_id, state FROM parcel_copies WHERE dag_id = $1 \
         ORDER BY from_sender, parcel_id",
    )
    .bind(dag)
    .fetch_all(sqlite(db))
    .await
    .unwrap()
}

/// agy's fifth review of M5.5c (decision note 110): promotion frees one sender's waiting copy,
/// never another sender's of the same ID, which stays at its cap.
#[tokio::test]
async fn promotion_frees_only_its_senders_copy_of_a_shared_id() {
    let db = db().await;
    dag_reads(&db, "nightly", "orders", ReadBy::All).await;
    let (at, keep) = ("2026-12-07T09:00:00Z", "2026-12-30T00:00:00Z");
    let id3 = "0193a000-0000-7000-8000-000000000003";
    senders_copy(&db, ID, "prod-a", "nightly", "read", at, keep).await;
    senders_copy(&db, ID2, "prod-a", "nightly", "waiting", at, keep).await;
    senders_copy(&db, id3, "prod-b", "nightly", "unread", at, keep).await;
    senders_copy(&db, ID2, "prod-b", "nightly", "waiting", at, keep).await;
    // prod-a has room for one, prod-b (id3 open) none.
    assert_eq!(db.promote_waiting(cap(1), 10).await.unwrap(), 1);
    let s = |a: &str, b: &str, c: &str| (a.to_owned(), b.to_owned(), c.to_owned());
    assert_eq!(
        copies_by_sender(&db, "nightly").await,
        [
            s("prod-a", ID, "read"),
            s("prod-a", ID2, "unread"),
            s("prod-b", ID2, "waiting"),
            s("prod-b", id3, "unread"),
        ]
    );
}

/// agy's fifth review of M5.5c (decision note 110): two senders' Parcels of one ID age apart:
/// a batch of one expires one sender's copy, its data cleared, the other's untouched; each is
/// forgotten by its own `keep_until`.
#[tokio::test]
async fn two_senders_parcels_of_one_id_expire_and_go_apart() {
    let db = db().await;
    dag_reads(&db, "nightly", "orders", ReadBy::All).await;
    let at = "2026-12-01T09:00:00Z";
    senders_copy(
        &db,
        ID,
        "prod-a",
        "nightly",
        "unread",
        at,
        "2026-12-08T00:00:00Z",
    )
    .await;
    senders_copy(
        &db,
        ID,
        "prod-b",
        "nightly",
        "unread",
        at,
        "2026-12-30T00:00:00Z",
    )
    .await;
    let before = ts("2026-12-07T00:00:00Z");
    assert_eq!(db.expire_parcels(before, 1).await.unwrap(), 1);
    let states: Vec<String> = copies_by_sender(&db, "nightly")
        .await
        .into_iter()
        .map(|(_, _, state)| state)
        .collect();
    assert_eq!(
        states.iter().filter(|s| *s == "expired").count(),
        1,
        "{states:?}"
    );
    let data = |sender: &str| {
        sqlx::query_scalar::<_, Option<String>>(
            "SELECT data FROM depot_parcels WHERE id = $1 AND from_sender = $2",
        )
        .bind(ID)
        .bind(sender.to_owned())
        .fetch_one(sqlite(&db))
    };
    let expired = if states[0] == "expired" {
        "prod-a"
    } else {
        "prod-b"
    };
    let open = if expired == "prod-a" {
        "prod-b"
    } else {
        "prod-a"
    };
    assert_eq!(data(expired).await.unwrap(), None);
    assert!(data(open).await.unwrap().is_some());
    assert_eq!(db.expire_parcels(before, 1).await.unwrap(), 1);
    assert_eq!(db.expire_parcels(before, 1).await.unwrap(), 0);
    // prod-a's kept until the 8th, prod-b's the 30th.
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

/// M5.5d (`parcels/depots/held`): a reader takes the oldest unread copy, held by what took it;
/// taking again gives what is held already, and another takes none of it.
#[tokio::test]
async fn a_reader_takes_the_oldest_copy_and_again_the_same() {
    use crate::parcels::holds::{Source, Take};
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!({"n": 1});
    let at = ts("2026-12-07T10:00:00Z");
    for (id, key) in [(ID, "o-1"), (ID2, "o-2")] {
        let mut item = arriving(
            id,
            Incoming::Parcel {
                depot: "orders",
                data: &data,
            },
        );
        item.key = Some(key);
        db.receive_parcels(std::slice::from_ref(&item), at, cap(10), SKEW)
            .await
            .unwrap();
    }
    let senders = [schedr_model::parcels::SenderPattern::new("acme-us/*").unwrap()];
    let take = Take {
        dag_id: &INTAKE,
        source: Source::Depot("orders"),
        senders: &senders,
        key: None,
        in_reply_to: None,
        most: 1,
        settled_by: Some("store"),
        after: None,
    };
    let step = "0193a000-0000-7000-8000-0000000000b1";
    let taken = db.take_parcels(step, &take).await.unwrap();
    assert_eq!(taken.len(), 1);
    assert_eq!(
        (
            taken[0].id.as_str(),
            taken[0].sender.as_str(),
            &taken[0].data
        ),
        (ID, "prod-us", &data)
    );
    assert_eq!(
        db.take_parcels(step, &take).await.unwrap(),
        taken,
        "the same again"
    );
    let other = "0193a000-0000-7000-8000-0000000000b2";
    let by_key = Take {
        key: Some("o-1"),
        ..take
    };
    assert_eq!(
        db.take_parcels(other, &by_key).await.unwrap(),
        [],
        "held by the first"
    );
    let both = Take { most: 10, ..take };
    let rest = db.take_parcels(other, &both).await.unwrap();
    assert_eq!(
        rest.iter().map(|p| p.id.as_str()).collect::<Vec<_>>(),
        [ID2]
    );
    let held: Vec<(String, Option<String>)> =
        sqlx::query_as("SELECT held_by, settled_by FROM parcel_copies ORDER BY parcel_id")
            .fetch_all(sqlite(&db))
            .await
            .unwrap();
    assert_eq!(
        held,
        [
            (step.to_owned(), Some("store".to_owned())),
            (other.to_owned(), Some("store".to_owned()))
        ]
    );
}

/// M5.5d (`parcels/depots/held`, `max-returns`): a held copy is read once its run succeeded,
/// back unread when it failed first, and dropped `expired` (`returned`) at the third return.
#[tokio::test]
async fn held_copies_are_settled_by_their_runs_end() {
    use crate::parcels::holds::{Settled, Source, Take};
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let at = ts("2026-12-07T10:00:00Z");
    for id in [ID, ID2] {
        let item = arriving(
            id,
            Incoming::Parcel {
                depot: "orders",
                data: &data,
            },
        );
        db.receive_parcels(std::slice::from_ref(&item), at, cap(10), SKEW)
            .await
            .unwrap();
    }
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
    let runs = [
        "0193a000-0000-7000-8000-0000000000c1",
        "0193a000-0000-7000-8000-0000000000c2",
    ];
    for holder in runs {
        run(&db, holder, "running").await;
        assert_eq!(db.take_parcels(holder, &take).await.unwrap().len(), 1);
    }
    assert_eq!(
        db.settle_parcels(3, 100, crate::parcels::holds::Settling::Due)
            .await
            .unwrap(),
        Settled::default()
    );
    let end =
        |id: &str, state: &str| format!("UPDATE runs SET state = '{state}' WHERE id = '{id}'");
    execute(&db, &end(runs[0], "success")).await;
    execute(&db, &end(runs[1], "failed")).await;
    assert_eq!(
        db.settle_parcels(3, 100, crate::parcels::holds::Settling::Due)
            .await
            .unwrap(),
        Settled {
            read: 1,
            returned: 1,
            ..Settled::default()
        }
    );
    let states = |db: &Database| {
        let pool = sqlite(db).clone();
        async move {
            sqlx::query_as::<_, (String, String, i32)>(
                "SELECT parcel_id, state, returns FROM parcel_copies ORDER BY parcel_id",
            )
            .fetch_all(&pool)
            .await
            .unwrap()
        }
    };
    assert_eq!(
        states(&db).await,
        [
            (ID.to_owned(), "read".to_owned(), 0),
            (ID2.to_owned(), "unread".to_owned(), 1)
        ]
    );
    // Returned twice more: dropped at the third.
    for n in 3..=4 {
        let holder = format!("0193a000-0000-7000-8000-0000000000c{n}");
        run(&db, &holder, "running").await;
        assert_eq!(db.take_parcels(&holder, &take).await.unwrap().len(), 1);
        execute(&db, &end(&holder, "cancelled")).await;
        db.settle_parcels(3, 100, crate::parcels::holds::Settling::Due)
            .await
            .unwrap();
    }
    assert_eq!(
        states(&db).await[1],
        (ID2.to_owned(), "expired".to_owned(), 3)
    );
}

/// A copy held for a run that doesn't exist (gone) goes back unread with the next settling, a
/// return counted (agy's second review of M5.5d2).
#[tokio::test]
async fn a_copy_held_by_nothing_is_released() {
    use crate::parcels::holds::{Source, Take};
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    db.receive_parcels(&[item], ts("2026-12-07T10:00:00Z"), cap(10), SKEW)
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
    let never_stored = "0193a000-0000-7000-8000-0000000000d1";
    assert_eq!(db.take_parcels(never_stored, &take).await.unwrap().len(), 1);
    assert_eq!(
        db.settle_parcels(3, 100, crate::parcels::holds::Settling::Full)
            .await
            .unwrap()
            .returned,
        1
    );
    let (state, returns): (String, i32) =
        sqlx::query_as("SELECT state, returns FROM parcel_copies")
            .fetch_one(sqlite(&db))
            .await
            .unwrap();
    assert_eq!((state.as_str(), returns), ("unread", 1), "a return counted");
}

/// A sensor's cursor (`NOT_YET` to one copy) is the order copies are taken in: a copy stored in
/// the same instant, after it by ID, is still taken; the one refused isn't.
#[tokio::test]
async fn a_take_after_a_copy_skips_it_but_not_one_stored_in_the_same_instant() {
    use crate::parcels::holds::{Source, Take};
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let at = ts("2026-12-07T10:00:00Z");
    for id in [ID, ID2] {
        let item = arriving(
            id,
            Incoming::Parcel {
                depot: "orders",
                data: &data,
            },
        );
        db.receive_parcels(std::slice::from_ref(&item), at, cap(10), SKEW)
            .await
            .unwrap();
    }
    let take = Take {
        dag_id: &INTAKE,
        source: Source::Depot("orders"),
        senders: &ANY,
        key: None,
        in_reply_to: None,
        most: 1,
        settled_by: None,
        after: Some(crate::parcels::holds::After {
            at,
            id: ID,
            federation: "acme-us",
            sender: "prod-us",
        }),
    };
    let holder = "0193a000-0000-7000-8000-0000000000e1";
    let taken = db.take_parcels(holder, &take).await.unwrap();
    assert_eq!(
        taken.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
        [ID2]
    );
}

/// DN113: `partly_read_final` is final on the sender's side: a later `read` or `expired`
/// moves it no more, and it stops the probes of a Parcel waiting for `read`.
#[tokio::test]
async fn a_partly_read_final_parcel_moves_no_more_and_stops_its_probes() {
    let db = db().await;
    let data = json!(1);
    db.send_parcel(
        &parcel(ID, &data, Awaits::Read),
        "anna",
        None,
        ts("2026-12-07T10:00:00Z"),
        10,
    )
    .await
    .unwrap();
    // Every bus of its postman took it (B340): its receipts alone decide.
    db.parcels_carried(&[ID.to_owned()]).await.unwrap();
    for (said, state) in [
        (Said::PartlyRead, OutState::PartlyRead),
        (Said::PartlyReadFinal, OutState::PartlyReadFinal),
        (Said::Read, OutState::PartlyReadFinal),
        (Said::Expired, OutState::PartlyReadFinal),
    ] {
        db.take_receipts(&[receipt(said)]).await.unwrap();
        let sent = db.sent_parcel(ID).await.unwrap().unwrap();
        assert_eq!(sent.state, state, "after {said:?}");
    }
    let repeating: Vec<String> =
        sqlx::query_scalar("SELECT id FROM parcels_out WHERE next_try_at IS NOT NULL")
            .fetch_all(sqlite(&db))
            .await
            .unwrap();
    assert!(repeating.is_empty(), "{repeating:?}");
}

/// `parcels/addressing/id`: a Parcel's ID is computed from where it is sent: the same for the
/// same run, node or task, map index and count; another for any of them changed.
#[test]
fn a_parcels_id_is_computed_from_where_it_is_sent() {
    use crate::parcels::parcel_id;
    let run = "0193a000-0000-7000-8000-0000000000a1";
    let node = parcel_id(
        &RunId::new(run),
        &TaskId::new("send").unwrap(),
        -1,
        SentFrom::Node,
    );
    assert_eq!(
        node,
        parcel_id(
            &RunId::new(run),
            &TaskId::new("send").unwrap(),
            -1,
            SentFrom::Node
        )
    );
    assert!(uuid::Uuid::parse_str(&node).is_ok());
    let code = |by| {
        parcel_id(
            &RunId::new(run),
            &TaskId::new("send").unwrap(),
            -1,
            SentFrom::Code(by),
        )
    };
    // Decision note 118: a task's send by its key, else its content and its count among them.
    assert_eq!(code(Sent::Key("k")), code(Sent::Key("k")));
    assert_eq!(code(Sent::Content("{}", 0)), code(Sent::Content("{}", 0)));
    let others = [
        parcel_id(
            &RunId::new("0193a000-0000-7000-8000-0000000000a2"),
            &TaskId::new("send").unwrap(),
            -1,
            SentFrom::Node,
        ),
        parcel_id(
            &RunId::new(run),
            &TaskId::new("sent").unwrap(),
            -1,
            SentFrom::Node,
        ),
        parcel_id(
            &RunId::new(run),
            &TaskId::new("send").unwrap(),
            0,
            SentFrom::Node,
        ),
        code(Sent::Key("k")),
        code(Sent::Key("l")),
        code(Sent::Content("{}", 0)),
        code(Sent::Content("{}", 1)),
        code(Sent::Content("[]", 0)),
        parcel_id(
            &RunId::new(run),
            &TaskId::new("send").unwrap(),
            -1,
            SentFrom::Cleanup(Sent::Key("k")),
        ),
        parcel_id(
            &RunId::new(run),
            &TaskId::new("send").unwrap(),
            -1,
            SentFrom::Cleanup(Sent::Content("{}", 0)),
        ),
    ];
    let all: std::collections::BTreeSet<&String> = std::iter::once(&node).chain(&others).collect();
    assert_eq!(all.len(), others.len() + 1, "{all:?}");
}

/// agy's review of M5.5d2: a reader narrowed to fewer senders than its depot's older copies
/// came from still takes the newer copies it accepts: the read pages past the others, which
/// wait (and age) unread.
#[tokio::test]
async fn a_narrowed_reader_pages_past_copies_of_senders_it_no_longer_takes() {
    use crate::parcels::holds::{Source, Take};
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    // 150 old copies from a sender the reader no longer takes: more than one page.
    let olds: Vec<String> = (0..150)
        .map(|n| format!("0193a000-0000-7000-8000-{n:012}"))
        .collect();
    for id in &olds {
        let mut item = arriving(
            id,
            Incoming::Parcel {
                depot: "orders",
                data: &data,
            },
        );
        item.sender = "legacy";
        db.receive_parcels(&[item], ts("2026-12-07T10:00:00Z"), cap(1000), SKEW)
            .await
            .unwrap();
    }
    let item = arriving(
        ID2,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    db.receive_parcels(&[item], ts("2026-12-07T10:00:01Z"), cap(1000), SKEW)
        .await
        .unwrap();
    let senders = [SenderPattern::new("acme-us/prod-us").unwrap()];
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
    let holder = "0193a000-0000-7000-8000-0000000000e1";
    let taken = db.take_parcels(holder, &take).await.unwrap();
    assert_eq!(
        taken.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
        [ID2]
    );
    let unread = db.unread_parcels(&Take { most: 5, ..take }).await.unwrap();
    assert!(
        unread.is_empty(),
        "the others aren't the reader's: {}",
        unread.len()
    );
}

/// agy's review of M5.5d2: a copy settled by a mapped step is read once the step succeeded as a
/// whole (`map_index = -1`), not at its first instance; a read copy holds no more and its
/// Parcel, no copy open, keeps no data (`parcels/receipts/tombstones`).
#[tokio::test]
async fn a_mapped_settling_step_settles_as_a_whole_and_a_read_parcel_keeps_no_data() {
    use crate::parcels::holds::{Source, Take};
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!({"secret": 1});
    let item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    db.receive_parcels(&[item], ts("2026-12-07T10:00:00Z"), cap(10), SKEW)
        .await
        .unwrap();
    let holder = "0193a000-0000-7000-8000-0000000000c1";
    run(&db, holder, "running").await;
    let take = Take {
        dag_id: &INTAKE,
        source: Source::Depot("orders"),
        senders: &ANY,
        key: None,
        in_reply_to: None,
        most: 1,
        settled_by: Some("store"),
        after: None,
    };
    assert_eq!(db.take_parcels(holder, &take).await.unwrap().len(), 1);
    let instance = |n: i32, state: &str| {
        format!(
            "INSERT INTO task_instances (id, run_id, task_id, map_index, state, try_number, \
             updated_at) VALUES ('0193a000-0000-7000-8000-00000000d00{}', '{holder}', 'store', \
             {n}, '{state}', 0, '2026-12-07T00:00:00Z')",
            n + 1
        )
    };
    execute(&db, &instance(-1, "success")).await;
    execute(&db, &instance(0, "success")).await;
    // Decision note 120: nothing settles while the run goes, its step's success or not.
    let settle = || db.settle_parcels(3, 100, crate::parcels::holds::Settling::Due);
    assert_eq!(settle().await.unwrap().read, 0, "the run still goes");
    execute(
        &db,
        &format!("UPDATE runs SET state = 'failed' WHERE id = '{holder}'"),
    )
    .await;
    assert_eq!(
        settle().await.unwrap().read,
        1,
        "its step succeeded as a whole"
    );
    let (held_by, kept): (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT c.held_by, p.data FROM parcel_copies c JOIN depot_parcels p ON p.id = c.parcel_id",
    )
    .fetch_one(sqlite(&db))
    .await
    .unwrap();
    assert_eq!((held_by, kept), (None, None));
}

/// agy's second review of M5.5d2: two senders' Parcels of one ID stored in the same instant are
/// two copies, in a total order: a cursor after the first still reaches the other's.
#[tokio::test]
async fn copies_of_one_id_from_two_senders_are_both_taken_in_order() {
    use crate::parcels::holds::{After, Source, Take};
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let at = ts("2026-12-07T10:00:00Z");
    for sender in ["prod-a", "prod-b"] {
        let mut item = arriving(
            ID,
            Incoming::Parcel {
                depot: "orders",
                data: &data,
            },
        );
        item.sender = sender;
        db.receive_parcels(&[item], at, cap(10), SKEW)
            .await
            .unwrap();
    }
    let take = Take {
        dag_id: &INTAKE,
        source: Source::Depot("orders"),
        senders: &ANY,
        key: None,
        in_reply_to: None,
        most: 5,
        settled_by: None,
        after: None,
    };
    let all = db.unread_parcels(&take).await.unwrap();
    assert_eq!(
        all.iter().map(|p| p.sender.as_str()).collect::<Vec<_>>(),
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
    assert_eq!(
        rest.iter().map(|p| p.sender.as_str()).collect::<Vec<_>>(),
        ["prod-b"]
    );
}

/// agy's second review of M5.5d2: retention keeps a finished run a copy is still held for, until
/// settling reads it; deleted first, the copy came back unread and was read twice.
#[tokio::test]
async fn retention_keeps_a_run_a_copy_is_held_for_until_settled() {
    use crate::parcels::holds::{Source, Take};
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    db.receive_parcels(&[item], ts("2026-12-07T10:00:00Z"), cap(10), SKEW)
        .await
        .unwrap();
    let (held, newer) = (
        "0193a000-0000-7000-8000-0000000000c1",
        "0193a000-0000-7000-8000-0000000000c2",
    );
    run(&db, held, "running").await;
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
    assert_eq!(db.take_parcels(held, &take).await.unwrap().len(), 1);
    // Both ended long ago; the newer one is the one retention keeps anyway.
    run(&db, newer, "success").await;
    execute(
        &db,
        "UPDATE runs SET state = 'success', ended_at = '2026-01-01T00:00:00Z'",
    )
    .await;
    let far = ts("2027-01-01T00:00:00Z");
    db.delete_old_runs(far, 100).await.unwrap();
    let left = |db: &Database| {
        let pool = sqlite(db).clone();
        async move {
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM runs WHERE id = $1")
                .bind(held)
                .fetch_one(&pool)
                .await
                .unwrap()
        }
    };
    assert_eq!(left(&db).await, 1, "kept while its copy is held");
    assert_eq!(
        db.settle_parcels(3, 100, crate::parcels::holds::Settling::Due)
            .await
            .unwrap()
            .read,
        1
    );
    db.delete_old_runs(far, 100).await.unwrap();
    assert_eq!(left(&db).await, 0, "deleted once settled");
}

/// agy's second review of M5.5d2: a reply box closes once no open run holds its Parcel, also
/// when the sent Parcel's record is gone already (the retention job's full pass then).
#[tokio::test]
async fn a_reply_box_closes_when_its_parcel_is_forgotten_first() {
    let db = db().await;
    run(&db, RUN, "running").await;
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    let mut sent = parcel(ID, &data, Awaits::Delivered);
    sent.to_federation = "acme-us";
    sent.to_sender = "prod-us";
    sent.run_id = Some(&RUN_ID);
    db.send_parcel(&sent, "task:run/a", None, now, 10)
        .await
        .unwrap();
    let mut reply = arriving(ID2, Incoming::Reply { data: &data });
    reply.in_reply_to = Some(ID);
    db.receive_parcels(&[reply], now, cap(10), SKEW)
        .await
        .unwrap();
    assert_eq!(
        db.settle_parcels(3, 100, crate::parcels::holds::Settling::Due)
            .await
            .unwrap()
            .expired,
        0,
        "its run runs"
    );
    execute(
        &db,
        &format!("UPDATE runs SET state = 'success' WHERE id = '{RUN}'"),
    )
    .await;
    execute(&db, "DELETE FROM parcels_out").await;
    assert_eq!(
        db.settle_parcels(3, 100, crate::parcels::holds::Settling::Full)
            .await
            .unwrap()
            .expired,
        1
    );
}

/// agy's third review of M5.5d2: a hold whose run is gone settles as a failed run's: at its
/// `max_returns`th return it expires (`returned`) and its Parcel's data is cleared.
#[tokio::test]
async fn a_hold_whose_run_is_gone_expires_at_its_last_return() {
    use crate::parcels::holds::{Source, Take};
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    db.receive_parcels(&[item], ts("2026-12-07T10:00:00Z"), cap(10), SKEW)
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
    let gone = "0193a000-0000-7000-8000-0000000000d1";
    assert_eq!(db.take_parcels(gone, &take).await.unwrap().len(), 1);
    execute(&db, "UPDATE parcel_copies SET returns = 2").await;
    assert_eq!(
        db.settle_parcels(3, 100, crate::parcels::holds::Settling::Full)
            .await
            .unwrap()
            .expired,
        1
    );
    let (state, why, kept): (String, Option<String>, bool) = sqlx::query_as(
        "SELECT c.state, c.expired_why, p.data IS NOT NULL FROM parcel_copies c \
         JOIN depot_parcels p ON p.id = c.parcel_id",
    )
    .fetch_one(sqlite(&db))
    .await
    .unwrap();
    assert_eq!(
        (state.as_str(), why.as_deref(), kept),
        ("expired", Some("returned"), false)
    );
}

/// A step of run [`RUN`] parked on `key` until far ahead: whether it is still parked.
async fn parked_on(db: &Database, key: &str) -> impl AsyncFn(&Database) -> bool {
    let id = "0193a000-0000-7000-8000-00000000e001";
    execute(
        db,
        &format!(
            "INSERT INTO task_instances (id, run_id, task_id, map_index, state, try_number, \
             updated_at) VALUES ('{id}', '{RUN}', 'wait', -1, 'queued', 0, \
             '2026-12-07T00:00:00Z')"
        ),
    )
    .await;
    db.park_wait(
        &TaskInstanceId::new(id),
        ts("2026-12-09T00:00:00Z"),
        (None, Some(key)),
    )
    .await
    .unwrap();
    async move |db: &Database| {
        sqlx::query_scalar::<_, bool>(
            "SELECT look_at IS NOT NULL FROM task_instances WHERE id = $1",
        )
        .bind(id)
        .fetch_one(sqlite(db))
        .await
        .unwrap()
    }
}

/// agy's third review of M5.5d2: a waiting copy promoted wakes the step parked on its depot.
#[tokio::test]
async fn a_promoted_copy_wakes_the_wait_parked_on_its_depot() {
    let db = db().await;
    run(&db, RUN, "running").await;
    // As `a_full_dags_copy_waits_and_is_promoted_as_room_frees`: nightly full, fast with room,
    // so nightly's copy of the second waits.
    dag_reads(&db, "nightly", "orders", ReadBy::All).await;
    let data = json!(1);
    let at = ts("2026-12-07T10:00:00Z");
    let parcel = |id| {
        arriving(
            id,
            Incoming::Parcel {
                depot: "orders",
                data: &data,
            },
        )
    };
    db.receive_parcels(&[parcel(ID)], at, cap(1), SKEW)
        .await
        .unwrap();
    dag_reads(&db, "fast", "orders", ReadBy::All).await;
    db.receive_parcels(&[parcel(ID2)], at, cap(1), SKEW)
        .await
        .unwrap();
    copy_state(&db, "nightly", "read").await;
    let parked = parked_on(&db, "@depot:orders").await;
    assert!(parked(&db).await);
    assert_eq!(db.promote_waiting(cap(1), 100).await.unwrap(), 1);
    assert!(!parked(&db).await, "still asleep though its copy is unread");
}

/// The same rule for a reply given back: its reply box's reader is woken, not a depot's.
#[tokio::test]
async fn a_reply_given_back_wakes_its_reply_boxs_reader() {
    use crate::parcels::holds::{Source, Take};
    let db = db().await;
    run(&db, RUN, "running").await;
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    let mut sent = parcel(ID, &data, Awaits::Delivered);
    sent.to_federation = "acme-us";
    sent.to_sender = "prod-us";
    sent.run_id = Some(&RUN_ID);
    db.send_parcel(&sent, "task:run/a", None, now, 10)
        .await
        .unwrap();
    let mut reply = arriving(ID2, Incoming::Reply { data: &data });
    reply.in_reply_to = Some(ID);
    db.receive_parcels(&[reply], now, cap(10), SKEW)
        .await
        .unwrap();
    let holder = "0193a000-0000-7000-8000-0000000000d2";
    let take = Take {
        dag_id: &INTAKE,
        source: Source::Replies(ID),
        senders: &[],
        key: None,
        in_reply_to: None,
        most: 1,
        settled_by: None,
        after: None,
    };
    assert_eq!(db.take_parcels(holder, &take).await.unwrap().len(), 1);
    let key = format!("@replies:{ID}");
    let parked = parked_on(&db, &key).await;
    assert_eq!(db.release_held(holder).await.unwrap(), 1);
    assert!(!parked(&db).await, "its reply box's reader still asleep");
}

/// agy's fourth review of M5.5d2: a held copy without its run can't be stored (settling finds
/// copies through their run; a NULL in retention's `IN` would keep every run).
#[tokio::test]
async fn a_held_copy_without_its_run_is_refused() {
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    db.receive_parcels(&[item], ts("2026-12-07T10:00:00Z"), cap(10), SKEW)
        .await
        .unwrap();
    let refused = sqlx::query(
        "UPDATE parcel_copies SET state = 'held', held_by = '0193a000-0000-7000-8000-0000000000d3'",
    )
    .execute(sqlite(&db))
    .await;
    assert!(refused.is_err(), "{refused:?}");
}

/// agy's third review of M5.5d2: a depot reader accepting no sender reads none, as none is
/// stored for it.
#[tokio::test]
async fn a_depot_reader_accepting_no_sender_reads_none() {
    use crate::parcels::holds::{Source, Take};
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    db.receive_parcels(&[item], ts("2026-12-07T10:00:00Z"), cap(10), SKEW)
        .await
        .unwrap();
    let take = Take {
        dag_id: &INTAKE,
        source: Source::Depot("orders"),
        senders: &[],
        key: None,
        in_reply_to: None,
        most: 5,
        settled_by: None,
        after: None,
    };
    assert_eq!(db.unread_parcels(&take).await.unwrap().len(), 0);
}

/// B332, decision note 117: a round's settling reads a run marked open (it held a copy) once it
/// ended, then clears its mark.
#[tokio::test]
async fn a_rounds_settling_reads_an_open_run_that_ended_and_clears_its_mark() {
    use crate::parcels::holds::{Source, Take};
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    db.receive_parcels(&[item], ts("2026-12-07T10:00:00Z"), cap(10), SKEW)
        .await
        .unwrap();
    run(&db, RUN, "running").await;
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
    assert_eq!(db.take_parcels(RUN, &take).await.unwrap().len(), 1);
    execute(
        &db,
        &format!(
            "UPDATE runs SET state = 'success', ended_at = '2026-12-07T11:00:00Z' WHERE id = '{RUN}'"
        ),
    )
    .await;
    // However long ago it ended (no time to miss), the round reads it; its run then drops
    // out of the next round's read.
    let settled = db
        .settle_parcels(3, 100, crate::parcels::holds::Settling::Due)
        .await
        .unwrap();
    assert_eq!(settled.read, 1);
    let open: bool = sqlx::query_scalar("SELECT parcels_open FROM runs WHERE id = $1")
        .bind(RUN)
        .fetch_one(sqlite(&db))
        .await
        .unwrap();
    assert!(!open, "its mark cleared once nothing of it is left");
}

/// B332: the full pass reads what ended whenever.
#[tokio::test]
async fn the_full_settling_pass_reads_an_end_of_long_ago() {
    use crate::parcels::holds::{Source, Take};
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    db.receive_parcels(&[item], ts("2026-12-07T10:00:00Z"), cap(10), SKEW)
        .await
        .unwrap();
    run(&db, RUN, "running").await;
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
    assert_eq!(db.take_parcels(RUN, &take).await.unwrap().len(), 1);
    execute(
        &db,
        &format!(
            "UPDATE runs SET state = 'success', ended_at = '2026-01-01T00:00:00Z' WHERE id = '{RUN}'"
        ),
    )
    .await;
    assert_eq!(
        db.settle_parcels(3, 100, crate::parcels::holds::Settling::Full)
            .await
            .unwrap()
            .read,
        1
    );
}

/// agy's fifth review of M5.5d2: a delivery whose commit's answer was lost still tells what it
/// woke (its scope counts it stored).
#[tokio::test]
async fn a_delivery_whose_commit_answer_was_lost_still_tells_its_wake() {
    let db = db().await;
    run(&db, RUN, "running").await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let _parked = parked_on(&db, "@depot:orders").await;
    let data = json!(1);
    let item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    db.lose_commit_answer();
    let lost = db
        .receive_parcels(&[item], ts("2026-12-07T10:00:00Z"), cap(10), SKEW)
        .await;
    assert!(lost.is_err(), "{lost:?}");
    let told = tokio::time::timeout(std::time::Duration::from_secs(1), db.waits_due()).await;
    assert!(told.is_ok(), "the round wasn't told its wait woke");
}

/// Decision note 120: a copy a `settled_by` step settles waits for its run's end, then is read
/// though the run failed.
#[tokio::test]
async fn a_copy_its_step_settled_is_read_at_its_runs_end() {
    use crate::parcels::holds::{Source, Take};
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    db.receive_parcels(&[item], ts("2026-12-07T10:00:00Z"), cap(10), SKEW)
        .await
        .unwrap();
    run(&db, RUN, "running").await;
    let take = Take {
        dag_id: &INTAKE,
        source: Source::Depot("orders"),
        senders: &ANY,
        key: None,
        in_reply_to: None,
        most: 1,
        settled_by: Some("store"),
        after: None,
    };
    assert_eq!(db.take_parcels(RUN, &take).await.unwrap().len(), 1);
    execute(
        &db,
        &format!(
            "INSERT INTO task_instances (id, run_id, task_id, map_index, state, try_number, \
             updated_at) VALUES ('0193a000-0000-7000-8000-00000000d0f1', '{RUN}', 'store', -1, \
             'success', 1, '2026-12-07T00:00:00Z')"
        ),
    )
    .await;
    let settle = || db.settle_parcels(3, 100, crate::parcels::holds::Settling::Due);
    assert_eq!(settle().await.unwrap().read, 0, "the run still goes");
    execute(
        &db,
        &format!("UPDATE runs SET state = 'failed' WHERE id = '{RUN}'"),
    )
    .await;
    assert_eq!(settle().await.unwrap().read, 1);
}

/// agy's fourth review of M5.5d2: a reply held by its run, which then failed, expires once with
/// its box (`aged`), neither given back first nor counted twice.
#[tokio::test]
async fn a_reply_held_by_a_failed_run_expires_once_with_its_box() {
    use crate::parcels::holds::{Settled, Source, Take};
    let db = db().await;
    run(&db, RUN, "running").await;
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    let mut sent = parcel(ID, &data, Awaits::Delivered);
    sent.to_federation = "acme-us";
    sent.to_sender = "prod-us";
    sent.run_id = Some(&RUN_ID);
    db.send_parcel(&sent, "task:run/a", None, now, 10)
        .await
        .unwrap();
    let mut reply = arriving(ID2, Incoming::Reply { data: &data });
    reply.in_reply_to = Some(ID);
    db.receive_parcels(&[reply], now, cap(10), SKEW)
        .await
        .unwrap();
    let take = Take {
        dag_id: &INTAKE,
        source: Source::Replies(ID),
        senders: &[],
        key: None,
        in_reply_to: None,
        most: 1,
        settled_by: None,
        after: None,
    };
    assert_eq!(db.take_parcels(RUN, &take).await.unwrap().len(), 1);
    execute(
        &db,
        &format!("UPDATE runs SET state = 'failed' WHERE id = '{RUN}'"),
    )
    .await;
    assert_eq!(
        db.settle_parcels(3, 100, crate::parcels::holds::Settling::Due)
            .await
            .unwrap(),
        Settled {
            read: 0,
            refused: 0,
            returned: 0,
            expired: 1,
            more: false
        }
    );
    let (state, why, returns): (String, Option<String>, i32) =
        sqlx::query_as("SELECT state, expired_why, returns FROM parcel_copies")
            .fetch_one(sqlite(&db))
            .await
            .unwrap();
    assert_eq!(
        (state.as_str(), why.as_deref(), returns),
        ("expired", Some("aged"), 0)
    );
}

/// agy's fourth review of M5.5d2: with nothing parked, unparking every wait writes nothing.
#[tokio::test]
async fn unparking_every_wait_writes_nothing_when_none_is_parked() {
    let db = db().await;
    db.count_writes();
    db.unpark_all_waits().await.unwrap();
    assert_eq!(db.writes(), 0);
}

/// Decision note 120: a round reads only ended runs' copies; one a `settled_by` step settled in a
/// run still going waits for that run's end.
#[tokio::test]
async fn a_rounds_settling_reads_only_ended_runs() {
    use crate::parcels::holds::{Source, Take};
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    for id in [ID, ID2] {
        let item = arriving(
            id,
            Incoming::Parcel {
                depot: "orders",
                data: &data,
            },
        );
        db.receive_parcels(&[item], ts("2026-12-07T10:00:00Z"), cap(10), SKEW)
            .await
            .unwrap();
    }
    let (stepped, ended) = (RUN, "0193a000-0000-7000-8000-0000000000ab");
    run(&db, stepped, "running").await;
    run(&db, ended, "running").await;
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
    assert_eq!(
        db.take_parcels(stepped, &take(Some("store")))
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(db.take_parcels(ended, &take(None)).await.unwrap().len(), 1);
    execute(
        &db,
        &format!(
            "INSERT INTO task_instances (id, run_id, task_id, map_index, state, try_number, \
             updated_at) VALUES ('0193a000-0000-7000-8000-00000000d0f1', '{stepped}', 'store', \
             -1, 'success', 1, '2026-12-07T00:00:00Z')"
        ),
    )
    .await;
    // The stepped run still runs (the step's branch); the other ended (the ended one's).
    execute(
        &db,
        &format!(
            "UPDATE runs SET state = 'success', ended_at = '2026-12-07T12:00:10Z' \
             WHERE id = '{ended}'"
        ),
    )
    .await;
    let settle = || db.settle_parcels(3, 2, crate::parcels::holds::Settling::Due);
    let ended_pass = settle().await.unwrap();
    assert_eq!(
        (ended_pass.read, ended_pass.returned),
        (1, 0),
        "the ended run's only"
    );
    assert_eq!(
        settle().await.unwrap().read,
        0,
        "the stepped run still goes"
    );
    execute(
        &db,
        &format!("UPDATE runs SET state = 'failed' WHERE id = '{stepped}'"),
    )
    .await;
    let last = settle().await.unwrap();
    assert_eq!((last.read, last.more), (1, false));
}

/// A run that failed after its step settled the copy reads it, in a round's settling.
#[tokio::test]
async fn a_copy_its_step_settled_is_read_though_its_run_then_failed() {
    use crate::parcels::holds::{Source, Take};
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    db.receive_parcels(&[item], ts("2026-12-07T10:00:00Z"), cap(10), SKEW)
        .await
        .unwrap();
    run(&db, RUN, "running").await;
    let take = Take {
        dag_id: &INTAKE,
        source: Source::Depot("orders"),
        senders: &ANY,
        key: None,
        in_reply_to: None,
        most: 1,
        settled_by: Some("store"),
        after: None,
    };
    assert_eq!(db.take_parcels(RUN, &take).await.unwrap().len(), 1);
    execute(
        &db,
        &format!(
            "INSERT INTO task_instances (id, run_id, task_id, map_index, state, try_number, \
             updated_at) VALUES ('0193a000-0000-7000-8000-00000000d0f1', '{RUN}', 'store', -1, \
             'success', 1, '2026-12-07T00:00:00Z')"
        ),
    )
    .await;
    execute(
        &db,
        &format!(
            "UPDATE runs SET state = 'failed', ended_at = '2026-12-07T12:00:05Z' WHERE id = '{RUN}'"
        ),
    )
    .await;
    let settled = db
        .settle_parcels(3, 10, crate::parcels::holds::Settling::Due)
        .await
        .unwrap();
    assert_eq!((settled.read, settled.returned), (1, 0));
}

/// agy's seventh review of M5.5d2: closing reply boxes stopped by the batch is more to do too.
#[tokio::test]
async fn closing_boxes_stopped_by_the_batch_says_more() {
    let db = db().await;
    run(&db, RUN, "running").await;
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    let mut sent = parcel(ID, &data, Awaits::Delivered);
    sent.to_federation = "acme-us";
    sent.to_sender = "prod-us";
    sent.run_id = Some(&RUN_ID);
    db.send_parcel(&sent, "task:run/a", None, now, 10)
        .await
        .unwrap();
    // Three replies, a batch of two: one run, below the batch, so only the boxes it closes say
    // more (agy's fifteenth review: with a batch of one, the run alone said it).
    for reply_id in [
        ID2,
        "0193a000-0000-7000-8000-000000000003",
        "0193a000-0000-7000-8000-000000000004",
    ] {
        let mut reply = arriving(reply_id, Incoming::Reply { data: &data });
        reply.in_reply_to = Some(ID);
        db.receive_parcels(&[reply], now, cap(10), SKEW)
            .await
            .unwrap();
    }
    execute(
        &db,
        &format!("UPDATE runs SET state = 'success' WHERE id = '{RUN}'"),
    )
    .await;
    let first = db
        .settle_parcels(3, 2, crate::parcels::holds::Settling::Due)
        .await
        .unwrap();
    assert_eq!((first.expired, first.more), (2, true));
    let second = db
        .settle_parcels(3, 2, crate::parcels::holds::Settling::Due)
        .await
        .unwrap();
    assert_eq!((second.expired, second.more), (1, false));
}

/// agy's seventh review of M5.5d2, decision note 117: the probe's settling check reads its
/// partial indexes (open runs that ended, copies a step settles), never a whole table.
#[tokio::test]
async fn the_settling_check_reads_its_indexes() {
    let db = db().await;
    let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(concat!(
        "EXPLAIN QUERY PLAN SELECT EXISTS (SELECT 1 ",
        crate::parcels::holds::settle_from!(),
        ")"
    ))
    .fetch_all(sqlite(&db))
    .await
    .unwrap();
    let details: Vec<&str> = plan.iter().map(|(_, _, _, d)| d.as_str()).collect();
    assert!(
        details.iter().all(|d| !d.starts_with("SCAN ")
            || d.contains(" INDEX ")
            || ["SCAN settling", "SCAN CONSTANT ROW"].contains(d)),
        "{details:?}"
    );
    assert!(
        details.iter().any(|d| d.contains("runs_parcels_open")),
        "{details:?}"
    );
}

/// agy's eighth review of M5.5d2, decision note 117: the probe's settling check answers yes for
/// an open run that ended, and no once the round settled it (its mark cleared) or while it runs.
#[tokio::test]
async fn the_settling_check_answers_for_open_runs_that_ended() {
    use crate::parcels::holds::{Settling, Source, Take};
    use crate::probe::Check;
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    let now = ts("2026-12-07T10:00:00Z");
    db.receive_parcels(&[item], now, cap(10), SKEW)
        .await
        .unwrap();
    run(&db, RUN, "running").await;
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
    assert_eq!(db.take_parcels(RUN, &take).await.unwrap().len(), 1);
    let found = async || db.probe(now).await.unwrap().found(Check::ParcelsToSettle);
    assert!(!found().await, "its run still runs");
    execute(
        &db,
        &format!("UPDATE runs SET state = 'success' WHERE id = '{RUN}'"),
    )
    .await;
    assert!(found().await, "its run ended");
    db.settle_parcels(3, 100, Settling::Due).await.unwrap();
    assert!(!found().await, "settled, its mark cleared");
}

/// A Parcel depot copy unread in `intake`'s `orders`, and the take reading it.
async fn one_unread(db: &Database) {
    dag_reads(db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    db.receive_parcels(&[item], ts("2026-12-07T10:00:00Z"), cap(10), SKEW)
        .await
        .unwrap();
}

fn orders_take() -> crate::parcels::holds::Take<'static> {
    crate::parcels::holds::Take {
        dag_id: &INTAKE,
        source: crate::parcels::holds::Source::Depot("orders"),
        senders: &ANY,
        key: None,
        in_reply_to: None,
        most: 1,
        settled_by: None,
        after: None,
    }
}

async fn is_open(db: &Database, run_id: &str) -> bool {
    sqlx::query_scalar("SELECT parcels_open FROM runs WHERE id = $1")
        .bind(run_id)
        .fetch_one(sqlite(db))
        .await
        .unwrap()
}

/// agy's ninth review of M5.5d2, decision note 117: a Parcels trigger's hold marks its run open,
/// and a round settles the run's copy once it ended.
#[tokio::test]
async fn a_triggers_hold_marks_its_run_open() {
    let db = db().await;
    one_unread(&db).await;
    run(&db, RUN, "running").await;
    let unread = db.unread_parcels(&orders_take()).await.unwrap();
    db.hold_parcels(
        &DagId::new("intake").unwrap(),
        None,
        &[(&unread[0], &RunId::new(RUN))],
    )
    .await
    .unwrap();
    assert!(is_open(&db, RUN).await);
    execute(
        &db,
        &format!("UPDATE runs SET state = 'success' WHERE id = '{RUN}'"),
    )
    .await;
    let settled = db
        .settle_parcels(3, 100, crate::parcels::holds::Settling::Due)
        .await
        .unwrap();
    assert_eq!(settled.read, 1);
    assert!(!is_open(&db, RUN).await);
}

/// agy's ninth review of M5.5d2: a step's take (a task instance holding) marks its run; a hold
/// given back (`NOT_YET`) leaves the ended run nothing, its mark cleared and the probe quiet.
#[tokio::test]
async fn a_released_holds_run_is_cleared_once_it_ended() {
    use crate::probe::Check;
    let db = db().await;
    one_unread(&db).await;
    run(&db, RUN, "running").await;
    let task = "0193a000-0000-7000-8000-00000000d0f2";
    execute(
        &db,
        &format!(
            "INSERT INTO task_instances (id, run_id, task_id, map_index, state, try_number, \
             updated_at) VALUES ('{task}', '{RUN}', 'wait', -1, 'queued', 1, \
             '2026-12-07T00:00:00Z')"
        ),
    )
    .await;
    assert_eq!(
        db.take_parcels(task, &orders_take()).await.unwrap().len(),
        1
    );
    assert!(is_open(&db, RUN).await, "marked through its task instance");
    assert_eq!(db.release_held(task).await.unwrap(), 1);
    execute(
        &db,
        &format!("UPDATE runs SET state = 'success' WHERE id = '{RUN}'"),
    )
    .await;
    let now = ts("2026-12-07T11:00:00Z");
    assert!(db.probe(now).await.unwrap().found(Check::ParcelsToSettle));
    db.settle_parcels(3, 100, crate::parcels::holds::Settling::Due)
        .await
        .unwrap();
    assert!(!is_open(&db, RUN).await);
    assert!(!db.probe(now).await.unwrap().found(Check::ParcelsToSettle));
}

/// agy's ninth review of M5.5d2: a round's pass picks its runs through their partial index.
#[tokio::test]
async fn the_pick_reads_its_index() {
    let db = db().await;
    let statement = format!(
        "EXPLAIN QUERY PLAN {}",
        crate::query::sql(crate::backend::Backend::Sqlite, crate::parcels::holds::PICK).0
    );
    let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(statement))
        .bind(10_i64)
        .fetch_all(sqlite(&db))
        .await
        .unwrap();
    let details: Vec<&str> = plan.iter().map(|(_, _, _, d)| d.as_str()).collect();
    assert!(
        details.iter().any(|d| d.contains("runs_parcels_open")),
        "{details:?}"
    );
}

/// agy's tenth review of M5.5d2, decision note 117: a reply's box closes through the run written
/// on it, by a round's pass (its run marked as it sent), though the sent Parcel's row was
/// forgotten first.
#[tokio::test]
async fn a_rounds_pass_closes_a_box_whose_parcel_was_forgotten() {
    let db = db().await;
    run(&db, RUN, "running").await;
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    let mut sent = parcel(ID, &data, Awaits::Delivered);
    sent.to_federation = "acme-us";
    sent.to_sender = "prod-us";
    sent.run_id = Some(&RUN_ID);
    db.send_parcel(&sent, "task:run/a", None, now, 10)
        .await
        .unwrap();
    let mut reply = arriving(ID2, Incoming::Reply { data: &data });
    reply.in_reply_to = Some(ID);
    db.receive_parcels(&[reply], now, cap(10), SKEW)
        .await
        .unwrap();
    execute(
        &db,
        &format!("UPDATE runs SET state = 'success' WHERE id = '{RUN}'"),
    )
    .await;
    execute(&db, "DELETE FROM parcels_out").await;
    let settled = db
        .settle_parcels(3, 100, crate::parcels::holds::Settling::Due)
        .await
        .unwrap();
    assert_eq!(settled.expired, 1, "its box closed");
}

/// agy's thirteenth review of M5.5d2: closing boxes reads the open replies through their index
/// (`parcel_copies_box` or `parcel_copies_replies`), never every copy.
#[tokio::test]
async fn closing_boxes_reads_its_index() {
    let db = db().await;
    // Each with its own binds: the runs and the batch, or the batch alone (agy's fifteenth
    // review: one bind left the first's batch unbound).
    let runs = serde_json::to_string(&[RUN]).unwrap();
    for (statement, runs) in [
        (crate::parcels::holds::BOXES_DUE, Some(runs.as_str())),
        (crate::parcels::holds::BOXES_FULL, None),
    ] {
        let plan_of = format!(
            "EXPLAIN QUERY PLAN {}",
            crate::query::sql(crate::backend::Backend::Sqlite, statement).0
        );
        let query = sqlx::query_as(sqlx::AssertSqlSafe(plan_of));
        let query = match runs {
            Some(runs) => query.bind(runs),
            None => query,
        };
        let plan: Vec<(i64, i64, i64, String)> =
            query.bind(10_i64).fetch_all(sqlite(&db)).await.unwrap();
        let details: Vec<&str> = plan.iter().map(|(_, _, _, d)| d.as_str()).collect();
        assert!(
            details
                .iter()
                .any(|d| d.contains("parcel_copies_box") || d.contains("parcel_copies_replies")),
            "{details:?}"
        );
        assert!(!details.contains(&"SCAN c"), "{details:?}");
    }
}

/// agy's review of M5.5d1 and d3: the depots' page lists held copies at most `most` for each
/// DAG of each depot, so one DAG holding many hides no other's.
#[tokio::test]
async fn the_depots_page_lists_each_dags_held_copies() {
    use std::fmt::Write as _;
    let db = db().await;
    let mut statements = String::from(
        "INSERT INTO dags (dag_id, first_seen_at) VALUES ('audit', '2026-12-07T00:00:00Z'); \
         INSERT INTO depot_readers (dag_id, depot, senders, read_by) VALUES \
         ('intake', 'orders', '[\"*/*\"]', 'all'), ('audit', 'orders', '[\"*/*\"]', 'all');",
    );
    for (n, dag) in [(1, "intake"), (2, "intake"), (3, "intake"), (4, "audit")] {
        let id = format!("0193a000-0000-7000-8000-00000000000{n}");
        write!(
            statements,
            "INSERT INTO depot_parcels (id, depot, from_federation, from_sender, own, data, \
             received_at, deadline, keep_until, read_by) VALUES ('{id}', 'orders', 'acme-us', \
             'prod-us', 0, '{n}', '2026-12-07T00:00:0{n}Z', '2026-12-20T00:00:00Z', \
             '2026-12-20T00:00:00Z', 'all'); \
             INSERT INTO parcel_copies (parcel_id, dag_id, depot, from_federation, from_sender, \
             received_at, state, held_by, held_run) VALUES ('{id}', '{dag}', 'orders', 'acme-us', \
             'prod-us', '2026-12-07T00:00:0{n}Z', 'held', '{RUN}', '{RUN}');"
        )
        .unwrap();
    }
    execute(&db, &statements).await;
    let depots = db.depots(2).await.unwrap();
    let held: Vec<(DagId, usize)> = depots[0]
        .readers
        .iter()
        .map(|r| (r.dag_id.clone(), r.held.len()))
        .collect();
    assert_eq!(
        held,
        [(DagId::new("audit").unwrap(), 1), (INTAKE.clone(), 2)]
    );
}

/// B340 (decision note 119): a Parcel goes out whole until every bus of its postman took it,
/// its `delivered` in or not; its repeats stop once both are in.
#[tokio::test]
async fn a_parcel_repeats_whole_until_carried_and_stops_once_delivered_too() {
    let db = db().await;
    let data = json!({"order": 1});
    let now = ts("2026-12-07T10:00:00Z");
    db.send_parcel(&parcel(ID, &data, Awaits::Delivered), "anna", None, now, 10)
        .await
        .unwrap();
    db.parcels_due(10, now, REPEAT).await.unwrap();
    db.take_receipts(&[receipt(Said::Delivered)]).await.unwrap();
    let due = db
        .parcels_due(10, ts("2026-12-07T10:00:10Z"), REPEAT)
        .await
        .unwrap();
    assert!(
        matches!(due.as_slice(), [Due::Whole(_)]),
        "delivered, not carried: {due:?}"
    );
    assert_eq!(db.parcels_carried(&[ID.to_owned()]).await.unwrap(), 1);
    assert_eq!(
        db.parcels_carried(&[ID.to_owned()]).await.unwrap(),
        0,
        "once"
    );
    assert_eq!(
        db.parcels_due(10, ts("2026-12-07T11:00:00Z"), REPEAT)
            .await
            .unwrap(),
        vec![],
        "delivered and carried: no more repeats"
    );
    // Carried first, delivered after: the receipt stops it.
    db.send_parcel(
        &parcel(ID2, &data, Awaits::Delivered),
        "anna",
        None,
        now,
        10,
    )
    .await
    .unwrap();
    db.parcels_carried(&[ID2.to_owned()]).await.unwrap();
    let mut delivered = receipt(Said::Delivered);
    delivered.parcel_id = ID2;
    db.take_receipts(&[delivered]).await.unwrap();
    assert_eq!(
        db.parcels_due(10, ts("2026-12-07T12:00:00Z"), REPEAT)
            .await
            .unwrap(),
        vec![]
    );
}

/// agy's second review of M5.5d1 and d3: readers disagreeing on a depot's read rule (a second
/// declaration the parse checks missed) store its Parcels read by `all`, whichever comes first.
#[tokio::test]
async fn readers_disagreeing_on_the_rule_store_it_read_by_all() {
    let db = db().await;
    execute(
        &db,
        "INSERT INTO dags (dag_id, first_seen_at) VALUES ('audit', '2026-12-07T00:00:00Z')",
    )
    .await;
    // The first by DAG ID reads `at_least_one`: the first reader's rule alone would store it
    // so (agy's third review: in the other order the test passed without the check).
    for (dag, read_by) in [("audit", ReadBy::AtLeastOne), ("intake", ReadBy::All)] {
        db.set_depot_readers(
            &DagId::new(dag).unwrap(),
            &[DepotReader {
                depot: "orders".to_owned(),
                senders: ANY.clone(),
                read_by,
            }],
        )
        .await
        .unwrap();
    }
    let data = json!(1);
    db.receive_parcels(
        &[arriving(
            ID,
            Incoming::Parcel {
                depot: "orders",
                data: &data,
            },
        )],
        ts("2026-12-07T10:00:00Z"),
        cap(10),
        SKEW,
    )
    .await
    .unwrap();
    let stored: String = sqlx::query_scalar("SELECT read_by FROM depot_parcels WHERE id = $1")
        .bind(ID)
        .fetch_one(sqlite(&db))
        .await
        .unwrap();
    assert_eq!(stored, "all");
    // The depots page tells the rule applied.
    let depots = db.depots(10).await.unwrap();
    assert_eq!(depots[0].read_by, ReadBy::All);
}

/// agy's second review of M5.5d1 and d3: a task's `reply_to` finds its sender through indexes
/// (the held copy by its run, the Parcel by its ID and its DAG's copy by its key), never by
/// reading every copy.
#[tokio::test]
async fn a_tasks_reply_lookup_reads_its_indexes() {
    let db = db().await;
    for statement in [
        crate::parcels::received::SENDERS_HELD,
        crate::parcels::received::SENDERS_OF_DAG,
    ] {
        let plan_of = format!(
            "EXPLAIN QUERY PLAN {}",
            crate::query::sql(crate::backend::Backend::Sqlite, statement).0
        );
        let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(plan_of))
            .bind(ID)
            .bind(RUN)
            .fetch_all(sqlite(&db))
            .await
            .unwrap();
        let details: Vec<&str> = plan.iter().map(|(_, _, _, d)| d.as_str()).collect();
        assert!(
            !details
                .iter()
                .any(|d| d.starts_with("SCAN parcel_copies") || d.starts_with("SCAN c")),
            "{details:?}"
        );
    }
}

/// Decision note 120 (Codex's review of it): a named `settled_by` step alone decides at the
/// run's end, as a whole (`map_index -1`): its success reads the copy though the run failed; a
/// step skipped or failed returns it though the run succeeded, whatever one of its instances did.
#[tokio::test]
async fn a_named_settling_step_alone_decides_at_the_runs_end() {
    use crate::parcels::holds::{Source, Take};
    for (store, instance, run_state, read) in [
        ("success", None, "failed", 1),
        ("skipped", None, "success", 0),
        ("failed", Some("success"), "success", 0),
    ] {
        let db = db().await;
        dag_reads(&db, "intake", "orders", ReadBy::All).await;
        let data = json!(1);
        let item = arriving(
            ID,
            Incoming::Parcel {
                depot: "orders",
                data: &data,
            },
        );
        db.receive_parcels(&[item], ts("2026-12-07T10:00:00Z"), cap(10), SKEW)
            .await
            .unwrap();
        run(&db, RUN, "running").await;
        let take = Take {
            dag_id: &INTAKE,
            source: Source::Depot("orders"),
            senders: &ANY,
            key: None,
            in_reply_to: None,
            most: 1,
            settled_by: Some("store"),
            after: None,
        };
        assert_eq!(db.take_parcels(RUN, &take).await.unwrap().len(), 1);
        let mut rows = vec![(-1, store)];
        rows.extend(instance.map(|state| (0, state)));
        for (n, (map_index, state)) in rows.into_iter().enumerate() {
            execute(
                &db,
                &format!(
                    "INSERT INTO task_instances (id, run_id, task_id, map_index, state, \
                     try_number, updated_at) VALUES ('0193a000-0000-7000-8000-00000000d0f{n}', \
                     '{RUN}', 'store', {map_index}, '{state}', 1, '2026-12-07T00:00:00Z')"
                ),
            )
            .await;
        }
        execute(
            &db,
            &format!("UPDATE runs SET state = '{run_state}' WHERE id = '{RUN}'"),
        )
        .await;
        let settled = db
            .settle_parcels(3, 100, crate::parcels::holds::Settling::Due)
            .await
            .unwrap();
        assert_eq!(
            (settled.read, settled.returned),
            (read, 1 - read),
            "store {store}, run {run_state}"
        );
    }
}

/// Codex's review of DN121: the rule a Parcel is stored with is the one the depots page shows:
/// over every reader of the depot, not only those accepting its sender.
#[tokio::test]
async fn a_parcel_is_stored_with_the_rule_the_page_shows() {
    let db = db().await;
    execute(
        &db,
        "INSERT INTO dags (dag_id, first_seen_at) VALUES ('audit', '2026-12-07T00:00:00Z')",
    )
    .await;
    let only_others = vec![schedr_model::parcels::SenderPattern::new("other/*").unwrap()];
    for (dag, senders, read_by) in [
        ("intake", ANY.clone(), ReadBy::AtLeastOne),
        ("audit", only_others, ReadBy::All),
    ] {
        db.set_depot_readers(
            &DagId::new(dag).unwrap(),
            &[DepotReader {
                depot: "orders".to_owned(),
                senders,
                read_by,
            }],
        )
        .await
        .unwrap();
    }
    let data = json!(1);
    db.receive_parcels(
        &[arriving(
            ID,
            Incoming::Parcel {
                depot: "orders",
                data: &data,
            },
        )],
        ts("2026-12-07T10:00:00Z"),
        cap(10),
        SKEW,
    )
    .await
    .unwrap();
    let stored: String = sqlx::query_scalar("SELECT read_by FROM depot_parcels WHERE id = $1")
        .bind(ID)
        .fetch_one(sqlite(&db))
        .await
        .unwrap();
    let shown = db.depots(10).await.unwrap()[0].read_by;
    assert_eq!((stored.as_str(), shown), ("all", ReadBy::All));
}

/// Decision 556: a Parcel's annotations are kept with it and given with it whole; another Parcel
/// of its ID with others is another content (`parcels/addressing/id`).
#[tokio::test]
async fn a_parcels_annotations_are_part_of_its_content() {
    let db = db().await;
    let data = json!(1);
    let annotations =
        schedr_model::annotations::Annotations::from_pairs(&["hop=1".to_owned()]).unwrap();
    let annotated = NewParcel {
        annotations: &annotations,
        ..parcel(ID, &data, Awaits::Delivered)
    };
    let now = ts("2026-12-07T10:00:00Z");
    let sent = db.send_parcel(&annotated, "anna", None, now, 9).await;
    assert!(matches!(sent.unwrap(), SentParcel::New(p) if p.annotations == annotations));
    let again = db.send_parcel(&annotated, "anna", None, now, 9).await;
    assert!(matches!(again.unwrap(), SentParcel::Again(_)));
    let bare = parcel(ID, &data, Awaits::Delivered);
    let bare = db.send_parcel(&bare, "anna", None, now, 9).await;
    assert_eq!(bare.unwrap(), SentParcel::KeyTaken);
    let due = db.parcels_due(9, now, REPEAT).await.unwrap();
    let [Due::Whole(given)] = &due[..] else {
        panic!("{due:?}")
    };
    assert_eq!(given.annotations, annotations);
}

/// Sets `dag`'s copy of `ID` refused for `why`.
async fn copy_refused(db: &Database, dag: &str, why: &str) {
    execute(
        db,
        &format!(
            "UPDATE parcel_copies SET state = 'refused', expired_why = NULL, refusal = '{why}' \
             WHERE parcel_id = '{ID}' AND dag_id = '{dag}'"
        ),
    )
    .await;
}

/// Decision 557, `parcels/depots/read-by`: refused once no counted copy was read, none is open
/// and one was refused; some read and some refused is partly read for good (`ALL`); read once
/// one is (`AT_LEAST_ONE`).
#[tokio::test]
async fn a_parcel_is_refused_once_none_read_it_and_none_is_open() {
    for read_by in [ReadBy::All, ReadBy::AtLeastOne] {
        let db = db().await;
        for dag in ["audit", "intake"] {
            dag_reads(&db, dag, "orders", read_by).await;
        }
        let data = json!(1);
        let what = Incoming::Parcel {
            depot: "orders",
            data: &data,
        };
        let at = ts("2026-12-07T10:00:00Z");
        db.receive_parcels(&[arriving(ID, what)], at, cap(10), SKEW)
            .await
            .unwrap();
        copy_refused(&db, "intake", "no such customer").await;
        let refused = || CopyDone::Refused("no such customer".to_owned());
        let Answer::Stored(state, why, done) = probe_answer(&db).await else {
            panic!("stored")
        };
        assert_eq!((state, why), (OutState::Delivered, None), "audit's is open");
        assert_eq!(done, [("intake".to_owned(), refused())]);
        execute(
            &db,
            "UPDATE parcel_copies SET state = 'expired', expired_why = 'aged' WHERE dag_id = 'audit'",
        )
        .await;
        let Answer::Stored(state, why, _) = probe_answer(&db).await else {
            panic!("stored")
        };
        assert_eq!(state, OutState::Refused, "{read_by:?}");
        assert_eq!(why.as_deref(), Some("no such customer"));
        execute(
            &db,
            "UPDATE parcel_copies SET state = 'read', expired_why = NULL WHERE dag_id = 'audit'",
        )
        .await;
        let Answer::Stored(state, why, _) = probe_answer(&db).await else {
            panic!("stored")
        };
        let want = match read_by {
            ReadBy::All => OutState::PartlyReadFinal,
            ReadBy::AtLeastOne => OutState::Read,
        };
        assert_eq!((state, why), (want, None));
    }
}

/// The attempt of `RUN` that refuses what it holds, open on `w1`.
const ATTEMPT: &str = "0193a000-0000-7000-8000-0000000000e1";

/// [`RUN`] going, an attempt of it open on `w1`.
async fn run_at_work(db: &Database) {
    run(db, RUN, "running").await;
    let instance = "0193a000-0000-7000-8000-0000000000e2";
    let at = "2026-12-07T00:00:00Z";
    execute(
        db,
        &format!(
            "INSERT INTO task_instances (id, run_id, task_id, map_index, state, updated_at) \
             VALUES ('{instance}', '{RUN}', 'check', -1, 'running', '{at}')"
        ),
    )
    .await;
    execute(
        db,
        &format!(
            "INSERT INTO attempts (id, task_instance_id, try_number, worker_id, assigned_at) \
             VALUES ('{ATTEMPT}', '{instance}', 1, 'w1', '{at}')"
        ),
    )
    .await;
}

/// A refusal of `id` from that attempt, held as `hold` by `worker`.
async fn refused_by(
    db: &Database,
    (worker, hold): (&str, u32),
    (id, sender): (&str, Option<&str>),
    why: &str,
) -> crate::parcels::holds::Refusal {
    let by = crate::parcels::holds::RefusedBy {
        hold: &schedr_model::hold::HoldId::new(ATTEMPT, hold),
        worker_id: &schedr_model::WorkerId::new(worker),
        run_id: &RUN_ID,
    };
    db.refuse_parcel(by, id, sender, why).await.unwrap()
}

/// Decision 557 and its note 129: a refusal outranks a read and a return, whatever its run ends
/// with; the first reason stays, the Parcel's data goes, and a repeat is answered refused.
#[tokio::test]
async fn a_refused_copy_is_never_read_or_returned() {
    use crate::parcels::holds::{Refusal, Settling};
    for end in ["success", "failed", "cancelled"] {
        let db = db().await;
        one_unread(&db).await;
        run_at_work(&db).await;
        let refuse = async |id: &str, sender: Option<&str>, why: &str| {
            refused_by(&db, ("w1", 0), (id, sender), why).await
        };
        assert_eq!(refuse(ID, None, "x").await, Refusal::NotHeld, "not yet");
        assert_eq!(db.take_parcels(RUN, &orders_take()).await.unwrap().len(), 1);
        assert_eq!(refuse(ID2, None, "x").await, Refusal::NotHeld, "another");
        let wrong = refuse(ID, Some("acme-us/other"), "x").await;
        assert_eq!(wrong, Refusal::NotHeld, "another sender's");
        let sender = Some("acme-us/prod-us");
        assert_eq!(refuse(ID, sender, "bad total").await, Refusal::Refused);
        assert_eq!(refuse(ID, None, "another why").await, Refusal::Refused);
        // Held still: its run hasn't ended.
        assert_eq!(probe_answer(&db).await, Answer::delivered());
        execute(
            &db,
            &format!("UPDATE runs SET state = '{end}' WHERE id = '{RUN}'"),
        )
        .await;
        let settled = db.settle_parcels(3, 100, Settling::Due).await.unwrap();
        assert_eq!((settled.refused, settled.read, settled.returned), (1, 0, 0));
        let why = "bad total".to_owned();
        assert_eq!(
            probe_answer(&db).await,
            Answer::Stored(
                OutState::Refused,
                Some(why.clone()),
                vec![("intake".to_owned(), CopyDone::Refused(why))]
            ),
            "{end}"
        );
        let data: Option<String> = sqlx::query_scalar("SELECT data FROM depot_parcels")
            .fetch_one(sqlite(&db))
            .await
            .unwrap();
        assert_eq!(data, None, "a tombstone");
    }
}

/// Decision note 129: a sensor refusing what it was handed and then saying `NOT_YET` gives back
/// nothing.
#[tokio::test]
async fn a_refused_copy_given_back_is_refused() {
    let db = db().await;
    one_unread(&db).await;
    run_at_work(&db).await;
    db.take_parcels(RUN, &orders_take()).await.unwrap();
    refused_by(&db, ("w1", 0), (ID, None), "no").await;
    assert_eq!(db.release_held(RUN).await.unwrap(), 0);
    assert!(matches!(
        probe_answer(&db).await,
        Answer::Stored(OutState::Refused, _, _)
    ));
    assert_eq!(db.take_parcels(RUN, &orders_take()).await.unwrap().len(), 0);
}

/// Decision note 130: `refused` first counts as `delivered` too; it moves no more, and undoes no
/// read; a word this version doesn't know is kept as a hint, the latest a postman.
#[tokio::test]
async fn a_refused_receipt_implies_delivered_and_an_unknown_word_is_a_hint() {
    let db = db().await;
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    for (id, awaits) in [(ID, Awaits::Delivered), (ID2, Awaits::Read)] {
        db.send_parcel(&parcel(id, &data, awaits), "anna", None, now, 9)
            .await
            .unwrap();
    }
    let of = |id, said: Said<'static>, reason| Receipt {
        parcel_id: id,
        reason: Some(reason),
        ..receipt(said)
    };
    let state = async |id: &str| db.sent_parcel(id).await.unwrap().unwrap().state;
    let word = Said::of("postponed").unwrap();
    for why in ["first", "second"] {
        assert_eq!(
            db.take_receipts(&[of(ID, word, why)]).await.unwrap(),
            [true]
        );
    }
    assert_eq!(state(ID).await, OutState::Sending, "a hint moves nothing");
    let kept = db.parcel_receipts(ID).await.unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(
        (kept[0].said.as_str(), kept[0].reason.as_deref()),
        ("postponed", Some("second"))
    );
    db.take_receipts(&[of(ID, Said::Refused, "no")])
        .await
        .unwrap();
    assert_eq!(state(ID).await, OutState::Refused);
    assert!(Awaits::Delivered.met_by(OutState::Refused));
    db.take_receipts(&[of(ID, Said::Read, "")]).await.unwrap();
    assert_eq!(state(ID).await, OutState::Refused, "the first wins");
    db.take_receipts(&[of(ID2, Said::PartlyRead, "")])
        .await
        .unwrap();
    db.take_receipts(&[of(ID2, Said::Refused, "no")])
        .await
        .unwrap();
    assert_eq!(
        state(ID2).await,
        OutState::PartlyRead,
        "a read isn't undone"
    );
    for word in ["", "Opened", "a b", "a-b"] {
        assert_eq!(Said::of(word), None, "{word}");
    }
    assert_eq!(Said::of(&"a".repeat(65)), None);
}

/// Migration 0007 makes the Parcels' tables anew in SQLite (a check can't be changed): their rows
/// stay, a receipt beside its Parcel and a copy beside its own, and go with them as before.
#[tokio::test]
async fn migration_0007_keeps_every_parcel_receipt_and_copy() {
    const SENT: &str = "SELECT COUNT(*) FROM parcels_out WHERE annotations = '{}'";
    const RECEIPTS: &str = "SELECT COUNT(*) FROM parcel_receipts";
    const COPIES: &str = "SELECT COUNT(*) FROM parcel_copies WHERE returns = 2";
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    let all = crate::backend::Backend::Sqlite.migrator();
    let (before, after): (Vec<_>, Vec<_>) = all.iter().partition(|m| m.version < 7);
    for migration in before {
        sqlx::raw_sql(migration.sql.clone())
            .execute(&pool)
            .await
            .unwrap();
    }
    let rows = format!(
        "INSERT INTO parcels_out (id, to_federation, to_sender, data, sent_at, deadline, sent_by, \
            awaits, state) VALUES ('{ID}', 'a', 'b', '1', 't', 't', 'anna', 'read', 'delivered'); \
         INSERT INTO parcel_receipts (parcel_id, said, federation, sender, postman, at) \
            VALUES ('{ID}', 'delivered', 'a', 'b', 'p', 't'), ('{ID}', 'full', 'a', 'b', 'p', 't'); \
         INSERT INTO depot_parcels (id, depot, from_federation, from_sender, own, received_at, \
            deadline, keep_until, read_by) VALUES ('{ID2}', 'd', 'a', 'b', 0, 't', 't', 't', 'all'); \
         INSERT INTO parcel_copies (parcel_id, dag_id, depot, from_federation, from_sender, \
            received_at, state, returns) VALUES ('{ID2}', 'intake', 'd', 'a', 'b', 't', 'unread', 2)"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(rows))
        .execute(&pool)
        .await
        .unwrap();
    for migration in after {
        let mut tx = pool.begin().await.unwrap();
        sqlx::raw_sql(migration.sql.clone())
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    let count =
        async |of: &'static str| -> i64 { sqlx::query_scalar(of).fetch_one(&pool).await.unwrap() };
    assert_eq!(
        (
            count(SENT).await,
            count(RECEIPTS).await,
            count(COPIES).await
        ),
        (1, 2, 1)
    );
    let broken = sqlx::query("PRAGMA foreign_key_check")
        .fetch_all(&pool)
        .await;
    assert_eq!(broken.unwrap().len(), 0);
    for gone in ["DELETE FROM parcels_out", "DELETE FROM depot_parcels"] {
        sqlx::query(gone).execute(&pool).await.unwrap();
    }
    assert_eq!((count(RECEIPTS).await, count(COPIES).await), (0, 0));
}

/// agy's review of R1.5.2o: one of many senders' Parcels of one ID, its sender named, is refused
/// however many there are; none named, three of them are given to choose from.
#[tokio::test]
async fn a_named_senders_parcel_is_refused_among_many_of_its_id() {
    use crate::parcels::holds::Refusal;
    let db = db().await;
    run_at_work(&db).await;
    for sender in ["a", "b", "c", "d"] {
        let (at, keep) = ("2026-12-07", "2026-12-09");
        senders_copy(&db, ID, sender, "intake", "unread", at, keep).await;
    }
    execute(
        &db,
        &format!("UPDATE parcel_copies SET state = 'held', held_by = '{RUN}', held_run = '{RUN}'"),
    )
    .await;
    let refuse = async |sender| refused_by(&db, ("w1", 0), (ID, sender), "no").await;
    let Refusal::Several(named) = refuse(None).await else {
        panic!("several")
    };
    assert_eq!(named, ["acme-us/a", "acme-us/b", "acme-us/c"]);
    assert_eq!(refuse(Some("acme-us/d")).await, Refusal::Refused);
    assert_eq!(refuse(Some("acme-us/e")).await, Refusal::NotHeld);
    assert_eq!(refuse(Some("acme-us")).await, Refusal::NotHeld);
    let marked: Vec<String> =
        sqlx::query_scalar("SELECT from_sender FROM parcel_copies WHERE refusal IS NOT NULL")
            .fetch_all(sqlite(&db))
            .await
            .unwrap();
    assert_eq!(marked, ["d"]);
}
/// A Parcel in a final state before every bus carried it: its repeats stop as it is carried,
/// whichever state it is (`refused` was left out: R1.5.2o).
#[tokio::test]
async fn a_final_parcel_carried_after_its_receipt_repeats_no_more() {
    let data = json!(1);
    let now = ts("2026-12-07T10:00:00Z");
    for said in [
        Said::Read,
        Said::PartlyReadFinal,
        Said::Expired,
        Said::Refused,
    ] {
        let db = db().await;
        let sent = parcel(ID, &data, Awaits::Read);
        db.send_parcel(&sent, "anna", None, now, 10).await.unwrap();
        db.take_receipts(&[receipt(said)]).await.unwrap();
        let state = db.sent_parcel(ID).await.unwrap().unwrap().state;
        assert!(state.is_final(), "{said:?}");
        db.parcels_carried(&[ID.to_owned()]).await.unwrap();
        let later = ts("2026-12-07T10:30:00Z");
        let due = db.parcels_due(10, later, REPEAT).await.unwrap();
        assert_eq!(due, vec![], "{said:?}");
    }
}

/// agy's second review of R1.5.2o: a refusal written after its attempt ended, was lost or had its
/// cleanup moved changes nothing: checked in the write itself.
#[tokio::test]
async fn a_refusal_of_an_attempt_no_longer_open_is_none() {
    use crate::parcels::holds::Refusal;
    let db = db().await;
    one_unread(&db).await;
    run_at_work(&db).await;
    db.take_parcels(RUN, &orders_take()).await.unwrap();
    for (worker, hold) in [("w2", 0), ("w1", 1)] {
        let got = refused_by(&db, (worker, hold), (ID, None), "late").await;
        assert_eq!(got, Refusal::NotOpen, "{worker} {hold}");
    }
    execute(&db, "UPDATE attempts SET status = 'lost'").await;
    let got = refused_by(&db, ("w1", 0), (ID, None), "late").await;
    assert_eq!(got, Refusal::NotOpen);
    let marked: Option<String> = sqlx::query_scalar("SELECT refusal FROM parcel_copies")
        .fetch_one(sqlite(&db))
        .await
        .unwrap();
    assert_eq!(marked, None);
}

/// B375: a Parcel whose copy someone kept, published again (its signature still holds) after it was
/// read and forgotten, was stored as new and ran again. Past its deadline and the skew margin a
/// new one is refused (`too_late`): its sender repeats it no more, and waits for nothing.
#[tokio::test]
async fn a_parcel_past_its_deadline_is_never_stored_as_new() {
    let db = db().await;
    dag_reads(&db, "intake", "orders", ReadBy::All).await;
    let data = json!(1);
    let item = arriving(
        ID,
        Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
    );
    let arrives = async |now: &str| {
        db.receive_parcels(std::slice::from_ref(&item), ts(now), cap(10), SKEW)
            .await
            .unwrap()
            .remove(0)
    };
    assert_eq!(arrives("2026-12-07T10:00:00Z").await, Answer::delivered());
    copy_state(&db, "intake", "read").await;
    // Its deadline is 11:00, the margin an hour: forgotten from 12:00 on, and taken no more.
    let gone = ts("2026-12-07T12:00:00Z");
    assert_eq!(db.forget_received_parcels(gone, 10).await.unwrap(), 1);
    let late = Answer::NotHere(NotHere::TooLate);
    assert_eq!(arrives("2026-12-07T12:00:00Z").await, late);
    assert_eq!(arrives("2026-12-09T00:00:00Z").await, late);
    // Late within the margin, it is still taken: the two clocks may differ.
    assert_eq!(arrives("2026-12-07T11:59:59Z").await, Answer::delivered());
}
