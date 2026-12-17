use pretty_assertions::assert_eq;
use schedr_model::DagId;

use super::*;

const DAY: Duration = Duration::from_hours(24);

fn section(
    runs: Age,
    outputs: Option<Age>,
    events: Option<Age>,
    commands: Age,
) -> RetentionSection {
    RetentionSection {
        runs,
        outputs,
        events,
        commands,
    }
}

#[test]
fn outputs_kept_as_long_as_their_runs_go_with_them() {
    let hour = Duration::from_hours(1);
    let defaults = RetentionSettings::from_config(&RetentionSection::default(), hour, 100);
    assert_eq!(
        (
            defaults.runs,
            defaults.outputs,
            defaults.events,
            defaults.commands
        ),
        (Some(90 * DAY), None, Some(90 * DAY), Some(365 * DAY))
    );
    let shorter = section(
        Age::For(30 * DAY),
        Some(Age::For(7 * DAY)),
        None,
        Age::Forever,
    );
    let set = RetentionSettings::from_config(&shorter, hour, 0);
    assert_eq!(
        (set.outputs, set.events, set.commands),
        (Some(7 * DAY), Some(30 * DAY), None)
    );
    assert_eq!(set.batch, 1, "at least one a transaction");
    let longer = section(
        Age::For(30 * DAY),
        Some(Age::For(60 * DAY)),
        None,
        Age::Forever,
    );
    assert_eq!(
        RetentionSettings::from_config(&longer, hour, 100).outputs,
        None
    );
    // Runs kept forever: their outputs may still go.
    let forever = section(Age::Forever, Some(Age::For(7 * DAY)), None, Age::Forever);
    let set = RetentionSettings::from_config(&forever, hour, 100);
    assert_eq!(
        (set.runs, set.outputs, set.events),
        (None, Some(7 * DAY), None)
    );
}

#[test]
fn an_age_beyond_the_calendar_keeps_everything() {
    let now: Timestamp = "2026-11-10T00:00:00Z".parse().unwrap();
    assert_eq!(cut(now, Duration::from_secs(u64::MAX)), Timestamp::MIN);
    assert_eq!(cut(now, DAY), "2026-11-09T00:00:00Z".parse().unwrap());
}

#[tokio::test]
async fn a_pass_stops_once_this_master_no_longer_leads() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let settings =
        RetentionSettings::from_config(&RetentionSection::default(), Duration::from_hours(1), 100);
    let now = "2026-11-10T00:00:00Z".parse().unwrap();
    let metrics = MasterMetrics::default();
    let calls = std::cell::Cell::new(0);
    let leading = || {
        calls.set(calls.get() + 1);
        false
    };
    assert_eq!(
        pass(&db, &settings, now, leading, &metrics).await.unwrap(),
        Pass::default()
    );
    // Asked before each kind's first batch, and before the removed DAGs: nothing deleted.
    assert_eq!(calls.get(), 5);
    assert_eq!(
        pass(&db, &settings, now, || true, &metrics).await.unwrap(),
        Pass::default()
    );
}

/// Decision note 67: messages no postman took go at the outbox's age cap, counted.
#[tokio::test]
async fn a_pass_deletes_messages_past_the_outbox_age_cap() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let data = serde_json::json!(null);
    for (key, at) in [
        ("old", "2026-11-01T00:00:00Z"),
        ("new", "2026-11-09T12:00:00Z"),
    ] {
        let message = schedr_db::named_events::NewNamedEvent {
            name: "orders.paid",
            key,
            data: &data,
            at: at.parse().unwrap(),
        };
        db.send_message(&message, "anna", None, at.parse().unwrap(), 10)
            .await
            .unwrap();
    }
    let settings = RetentionSettings::default().with_outbox(Duration::from_hours(7 * 24));
    let now = "2026-11-10T00:00:00Z".parse().unwrap();
    let metrics = MasterMetrics::default();
    let done = pass(&db, &settings, now, || true, &metrics).await.unwrap();
    assert_eq!(
        done,
        Pass {
            outbox: 1,
            ..Pass::default()
        }
    );
    assert_eq!(db.outbox_size().await.unwrap(), 1);
}

#[tokio::test]
async fn a_pass_ages_parcels_with_the_inbox_and_forgets_what_no_one_may_ask_of() {
    // Decision 549: unread past `[messages] inbox_max_age` expires; a sent Parcel no run keeps,
    // past its deadline, goes (decision note 101).
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query("INSERT INTO dags (dag_id, first_seen_at) VALUES ('intake', '2026-11-01')")
        .execute(pool)
        .await
        .unwrap();
    db.set_depot_readers(
        &DagId::new("intake").unwrap(),
        &[schedr_db::parcels::DepotReader {
            depot: "orders".to_owned(),
            senders: vec![schedr_model::parcels::SenderPattern::new("*/*").unwrap()],
            read_by: schedr_db::parcels::ReadBy::All,
        }],
    )
    .await
    .unwrap();
    let data = serde_json::json!(1);
    let received = "2026-11-01T00:00:00Z".parse().unwrap();
    let item = schedr_db::parcels::Delivered {
        id: "0193a000-0000-7000-8000-000000000001",
        what: schedr_db::parcels::Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
        federation: "acme",
        sender: "us",
        own: false,
        key: None,
        in_reply_to: None,
        deadline: "2026-11-30T00:00:00Z".parse().unwrap(),
    };
    db.receive_parcels(
        &[item],
        received,
        std::num::NonZeroU64::new(10).unwrap(),
        schedr_db::parcels::Deadlines {
            skew: jiff::SignedDuration::from_hours(1),
            longest_wait: jiff::SignedDuration::from_hours(365 * 24),
        },
    )
    .await
    .unwrap();
    let parcel = schedr_db::parcels::NewParcel {
        id: "0193a000-0000-7000-8000-000000000002",
        to_federation: "acme",
        to_sender: "eu",
        depot: Some("orders"),
        key: None,
        in_reply_to: None,
        data: &data,
        annotations: &schedr_model::annotations::NONE,
        deadline: "2026-11-02T00:00:00Z".parse().unwrap(),
        run_id: None,
        awaits: schedr_db::parcels::Awaits::Delivered,
    };
    db.send_parcel(&parcel, "anna", None, received, 10)
        .await
        .unwrap();
    let settings = RetentionSettings::default().with_inbox(Duration::from_hours(7 * 24));
    let now = "2026-11-10T00:00:00Z".parse().unwrap();
    let metrics = MasterMetrics::default();
    let done = pass(&db, &settings, now, || true, &metrics).await.unwrap();
    assert_eq!(
        done,
        Pass {
            parcels_expired: 1,
            parcels_forgotten: 1,
            ..Pass::default()
        }
    );
}

/// B332, decision note 117: the pass's full settling takes what no round reads, a copy held
/// for a run that is gone: back unread, a return counted.
#[tokio::test]
async fn a_pass_settles_a_copy_whose_run_is_gone() {
    use schedr_db::parcels::holds::{Source, Take};
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query("INSERT INTO dags (dag_id, first_seen_at) VALUES ('intake', '2026-11-01')")
        .execute(pool)
        .await
        .unwrap();
    let senders = vec![schedr_model::parcels::SenderPattern::new("*/*").unwrap()];
    db.set_depot_readers(
        &DagId::new("intake").unwrap(),
        &[schedr_db::parcels::DepotReader {
            depot: "orders".to_owned(),
            senders: senders.clone(),
            read_by: schedr_db::parcels::ReadBy::All,
        }],
    )
    .await
    .unwrap();
    let data = serde_json::json!(1);
    let item = schedr_db::parcels::Delivered {
        id: "0193a000-0000-7000-8000-000000000001",
        what: schedr_db::parcels::Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
        federation: "acme",
        sender: "us",
        own: false,
        key: None,
        in_reply_to: None,
        deadline: "2026-11-30T00:00:00Z".parse().unwrap(),
    };
    db.receive_parcels(
        &[item],
        "2026-11-01T00:00:00Z".parse().unwrap(),
        std::num::NonZeroU64::new(10).unwrap(),
        schedr_db::parcels::Deadlines {
            skew: jiff::SignedDuration::from_hours(1),
            longest_wait: jiff::SignedDuration::from_hours(365 * 24),
        },
    )
    .await
    .unwrap();
    let take = Take {
        dag_id: &DagId::new("intake").unwrap(),
        source: Source::Depot("orders"),
        senders: &senders,
        key: None,
        in_reply_to: None,
        most: 1,
        settled_by: None,
        after: None,
    };
    let gone = "0193a000-0000-7000-8000-0000000000d1";
    assert_eq!(db.take_parcels(gone, &take).await.unwrap().len(), 1);
    let settings = RetentionSettings::default()
        .with_parcel_cap(std::num::NonZeroU64::new(10).unwrap())
        .with_parcel_returns(3);
    let now = "2026-11-02T00:00:00Z".parse().unwrap();
    let metrics = MasterMetrics::default();
    let done = pass(&db, &settings, now, || true, &metrics).await.unwrap();
    assert_eq!(done.parcels_settled, 1);
    let (state, returns): (String, i32) =
        sqlx::query_as("SELECT state, returns FROM parcel_copies")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!((state.as_str(), returns), ("unread", 1));
}

/// agy's ninth review of M5.5d2: the pass settles before it promotes, so the room an orphan's
/// expiry frees under the cap goes to a waiting copy in the same pass.
#[tokio::test]
async fn a_pass_promotes_the_room_its_settling_freed() {
    use schedr_db::parcels::holds::{Source, Take};
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query("INSERT INTO dags (dag_id, first_seen_at) VALUES ('intake', '2026-11-01')")
        .execute(pool)
        .await
        .unwrap();
    let senders = vec![schedr_model::parcels::SenderPattern::new("*/*").unwrap()];
    db.set_depot_readers(
        &DagId::new("intake").unwrap(),
        &[schedr_db::parcels::DepotReader {
            depot: "orders".to_owned(),
            senders: senders.clone(),
            read_by: schedr_db::parcels::ReadBy::All,
        }],
    )
    .await
    .unwrap();
    let data = serde_json::json!(1);
    let item = schedr_db::parcels::Delivered {
        id: "0193a000-0000-7000-8000-000000000001",
        what: schedr_db::parcels::Incoming::Parcel {
            depot: "orders",
            data: &data,
        },
        federation: "acme",
        sender: "us",
        own: false,
        key: None,
        in_reply_to: None,
        deadline: "2026-11-30T00:00:00Z".parse().unwrap(),
    };
    let mut second = item.clone();
    second.id = "0193a000-0000-7000-8000-000000000002";
    db.receive_parcels(
        &[item, second],
        "2026-11-01T00:00:00Z".parse().unwrap(),
        std::num::NonZeroU64::new(10).unwrap(),
        schedr_db::parcels::Deadlines {
            skew: jiff::SignedDuration::from_hours(1),
            longest_wait: jiff::SignedDuration::from_hours(365 * 24),
        },
    )
    .await
    .unwrap();
    let take = Take {
        dag_id: &DagId::new("intake").unwrap(),
        source: Source::Depot("orders"),
        senders: &senders,
        key: None,
        in_reply_to: None,
        most: 1,
        settled_by: None,
        after: None,
    };
    // The second waits for room, as a DAG at its cap of 1 has it wait.
    sqlx::query(
        "UPDATE parcel_copies SET state = 'waiting' \
         WHERE parcel_id = '0193a000-0000-7000-8000-000000000002'",
    )
    .execute(pool)
    .await
    .unwrap();
    let gone = "0193a000-0000-7000-8000-0000000000d1";
    assert_eq!(db.take_parcels(gone, &take).await.unwrap().len(), 1);
    let settings = RetentionSettings::default()
        .with_parcel_cap(std::num::NonZeroU64::new(1).unwrap())
        .with_parcel_returns(1);
    let now = "2026-11-02T00:00:00Z".parse().unwrap();
    let metrics = MasterMetrics::default();
    let done = pass(&db, &settings, now, || true, &metrics).await.unwrap();
    assert_eq!((done.parcels_settled, done.parcels_promoted), (1, 1));
}

/// R1.5.2e: the retention job's settings from the configuration, all of them in one place:
/// `[retention]`, the outbox's and inbox's ages, the Parcels' depot and returns, the hidden
/// interval and batch.
#[test]
fn retention_settings_come_whole_from_the_configuration() {
    let mut config = schedr_config::Config::default();
    config.messages.outbox_max_age = Duration::from_secs(60);
    config.messages.inbox_max_age = Duration::from_secs(120);
    config.parcels.depot_per_sender = 5;
    config.parcels.max_returns = 2;
    config.timings.retention_interval = Duration::from_secs(30);
    config.limits.retention_batch = 77;
    let settings = RetentionSettings::of(&config);
    assert_eq!(settings.outbox, Some(Duration::from_secs(60)));
    assert_eq!(settings.inbox, Some(Duration::from_secs(120)));
    assert_eq!(settings.parcel_cap, std::num::NonZeroU64::new(5));
    assert_eq!(settings.parcel_returns, 2);
    assert_eq!(
        (settings.interval, settings.batch),
        (Duration::from_secs(30), 77)
    );
    assert_eq!(
        settings.runs,
        RetentionSettings::from_config(&config.retention, Duration::ZERO, 1).runs
    );
}
