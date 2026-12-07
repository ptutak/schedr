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

/// `intake` reads `depot` from `senders`.
async fn reads(db: &Database, depot: &str, senders: &[&str]) {
    let senders = senders
        .iter()
        .map(|s| SenderPattern::new(*s).unwrap())
        .collect();
    db.set_depot_readers(
        "intake",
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

fn parcel<'a>(id: &'a str, data: &'a serde_json::Value, awaits: Awaits) -> NewParcel<'a> {
    NewParcel {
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

fn receipt(said: Said) -> Receipt<'static> {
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
    db.send_parcel(
        &parcel(ID2, &data, Awaits::Delivered),
        "anna",
        None,
        now,
        10,
    )
    .await
    .unwrap();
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
    sent.run_id = Some(RUN);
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
            Some(Expiry::Aged),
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
    sent.run_id = Some(RUN);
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
    assert_eq!(age(&db, after, week).await.1, 1);
    assert_eq!(db.sent_parcel(ID).await.unwrap(), None);
}

#[tokio::test]
async fn a_dags_readers_are_replaced_and_removed() {
    let db = db().await;
    reads(&db, "orders", &["*/*"]).await;
    db.set_depot_readers("intake", &[]).await.unwrap();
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
        dag,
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
        db.set_depot_readers("intake", &[reader.clone(), reader])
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
/// `partly_read`.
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
    // fast read, slow's copy expired, nightly paused: partly read, never expired.
    copy_state(&db, "fast", "read").await;
    assert_eq!(state(probe_answer(&db).await), (OutState::PartlyRead, None));
    execute(
        &db,
        "UPDATE parcel_copies SET state = 'expired', expired_why = 'aged' WHERE dag_id = 'slow'",
    )
    .await;
    assert_eq!(state(probe_answer(&db).await), (OutState::PartlyRead, None));
    // fast paused after reading: its read still counts.
    pause(&db, "fast").await;
    assert_eq!(state(probe_answer(&db).await), (OutState::PartlyRead, None));
    // Had nothing been read: expired, the paused DAG's unread copy not holding it back.
    execute(
        &db,
        "UPDATE parcel_copies SET state = 'expired', expired_why = 'aged' WHERE dag_id = 'fast'",
    )
    .await;
    assert_eq!(
        state(probe_answer(&db).await),
        (OutState::Expired, Some(Expiry::Aged))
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
    let senders = db.received_parcel_senders(ID).await.unwrap();
    assert_eq!(senders.len(), 2, "{senders:?}");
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
        db.received_parcel_senders(ID).await.unwrap(),
        [("acme-us".to_owned(), "prod-b".to_owned())]
    );
}
