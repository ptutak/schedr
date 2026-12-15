//! Tests of what keeps the master running.

use std::sync::atomic::{AtomicUsize, Ordering};

use pretty_assertions::assert_eq;

use super::*;

#[tokio::test]
async fn the_loop_ticks_until_stopped() {
    let (hub, db, _client) = connected().await;
    let pause = schedr_model::commands::Command::UnpauseDag {
        dag_id: DagId::new("ghost").unwrap(),
    };
    let id = db
        .insert_command(&pause, "anna", fixed_now())
        .await
        .unwrap();
    let mut registry = prometheus_client::registry::Registry::default();
    hub.metrics.register(&mut registry);
    assert_eq!(hub.beat().since(std::time::Instant::now()), None);
    let stop = tokio::time::sleep(Duration::from_millis(100));
    hub.run(Duration::from_millis(10), None, stop).await;
    let decided = db.command(&id).await.unwrap().unwrap();
    assert_eq!(
        decided.status,
        schedr_model::commands::CommandStatus::Rejected
    );
    // The loop beat, timed its ticks, counted the decision and refreshed the gauges.
    assert!(hub.beat().since(std::time::Instant::now()).unwrap() < Duration::from_secs(1));
    let mut text = String::new();
    prometheus_client::encoding::text::encode(&mut text, &registry).unwrap();
    assert!(text.contains("tick_duration_seconds_count "), "{text}");
    assert!(
        text.contains("commands_total{kind=\"unpause_dag\",decision=\"rejected\"} 1"),
        "{text}"
    );
    assert!(text.contains("command_latency_seconds_count 1"), "{text}");
}

#[tokio::test]
async fn a_posted_event_starts_its_run_from_the_trigger_loop_without_a_tick() {
    // Decisions 485 and 486: the trigger pass is the trigger loop's, woken by a write (on
    // Postgres a notification too), and the run it queues wakes the round: with a tick of ten
    // minutes, the event posted after the first round still has its run running within moments.
    let (hub, db, _client) = connected_with(Timestamp::now).await;
    define_unpaused(
        &db,
        "paid",
        json!({"kind": "event_named", "event": {"name": "paid"}}),
    )
    .await;
    // Running: the round the loop woke (as a `Finished` does) started it.
    let runs_of_paid = |db: Database| async move {
        let filter = schedr_db::reads::RunFilter {
            dag_id: Some(DagId::new("paid").unwrap()),
            state: Some(schedr_model::RunState::Running),
            limit: 10,
            ..Default::default()
        };
        db.runs(&filter).await.unwrap().len()
    };
    let posted = {
        let db = db.clone();
        async move {
            // After the loop's first round and pass.
            tokio::time::sleep(Duration::from_millis(300)).await;
            let event = schedr_db::named_events::NewNamedEvent {
                name: "paid",
                key: "order-1",
                data: &json!({}),
                at: Timestamp::now(),
            };
            db.post_named_event(&event, "anna", None, Timestamp::now())
                .await
                .unwrap();
            let posted = std::time::Instant::now();
            loop {
                if runs_of_paid(db.clone()).await == 1 {
                    return posted.elapsed();
                }
                assert!(
                    posted.elapsed() < Duration::from_secs(5),
                    "no run of `paid`"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    };
    let (took, ()) = tokio::join!(
        posted,
        hub.run(
            Duration::from_mins(10),
            None,
            tokio::time::sleep(Duration::from_secs(6))
        )
    );
    assert!(
        took < Duration::from_secs(1),
        "the event's run took {took:?}"
    );
}

#[tokio::test]
async fn a_failed_trigger_pass_is_tried_again_at_the_next_tick() {
    // Grok's review of M5.1f2: a pass that failed had no wake left (its write consumed); the
    // next tick wakes the loop again, as a failed round is tried at the next.
    let (hub, _db, _client) = connected().await;
    hub.triggers_failed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    hub.tick().await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), hub.triggers_due.notified())
        .await
        .expect("the trigger loop woken");
    assert!(
        !hub.triggers_failed
            .load(std::sync::atomic::Ordering::SeqCst),
        "once"
    );
}

#[tokio::test]
async fn a_refresh_past_its_limit_is_abandoned_and_the_loop_goes_on() {
    // A file: an abandoned query closes its connection, and a new in-memory one would be an
    // empty database.
    let dir = tempfile::TempDir::new().unwrap();
    let db = Database::connect(&format!("sqlite://{}", dir.path().join("s.db").display()))
        .await
        .unwrap();
    db.migrate().await.unwrap();
    let hub = Hub::with_clock(MasterCore::new(db.clone(), Settings::default()), fixed_now)
        .with_refresh_limit(Duration::ZERO);
    let pause = schedr_model::commands::Command::UnpauseDag {
        dag_id: DagId::new("ghost").unwrap(),
    };
    let id = db
        .insert_command(&pause, "anna", fixed_now())
        .await
        .unwrap();
    hub.refresh_gauges().await;
    hub.run(
        Duration::from_millis(10),
        None,
        tokio::time::sleep(Duration::from_millis(100)),
    )
    .await;
    // Ticks are never abandoned: the command was decided.
    let decided = db.command(&id).await.unwrap().unwrap();
    assert_eq!(
        decided.status,
        schedr_model::commands::CommandStatus::Rejected
    );
    assert_eq!(DEFAULT_REFRESH_LIMIT, Duration::from_secs(30));
}

#[tokio::test]
async fn a_master_whose_lease_isnt_renewed_pauses_and_resumes_once_it_is() {
    let (hub, db, _client) = connected_limited().await;
    let period = QUERY_LIMIT * 3;
    let tick = QUERY_LIMIT / 4;
    let leadership =
        crate::lease::Leadership::take(db.clone(), "m1".to_owned(), period, || {}).await;
    // Renewals fail from now on. The lease leads for the period less the query limit; waiting
    // out the whole period passes that. The stop covers this wait, a quiet stretch, and a
    // period more so a renewal after the heal still lands.
    break_db(&db, "UPDATE ON master_lease").await;
    let running = tokio::spawn({
        let hub = hub.clone();
        async move {
            hub.run_leading(tick, None, leadership, tokio::time::sleep(period * 3))
                .await
        }
    });
    tokio::time::sleep(period).await;
    assert_eq!(hub.metrics.leading.get(), 0, "paused");
    let unpause = schedr_model::commands::Command::UnpauseDag {
        dag_id: DagId::new("ghost").unwrap(),
    };
    let id = db
        .insert_command(&unpause, "anna", fixed_now())
        .await
        .unwrap();
    tokio::time::sleep(QUERY_LIMIT).await;
    let waiting = db.command(&id).await.unwrap().unwrap();
    assert_eq!(
        waiting.status,
        schedr_model::commands::CommandStatus::Pending,
        "a paused master applies nothing"
    );
    heal(&db).await;
    let resumed = tokio::time::timeout(period, async {
        loop {
            let decided = db.command(&id).await.unwrap().unwrap();
            if decided.status != schedr_model::commands::CommandStatus::Pending {
                return;
            }
            tokio::time::sleep(tick).await;
        }
    })
    .await;
    assert!(
        resumed.is_ok(),
        "the renewed master didn't apply the command"
    );
    assert_eq!(hub.metrics.leading.get(), 1);
    assert_eq!(running.await.unwrap(), Ok(()));
}

#[tokio::test]
async fn a_master_whose_lease_was_taken_over_stops() {
    let (hub, db, _client) = connected_limited().await;
    let period = QUERY_LIMIT * 3;
    let tick = QUERY_LIMIT / 4;
    let leadership =
        crate::lease::Leadership::take(db.clone(), "m1".to_owned(), period, || {}).await;
    let running = tokio::spawn({
        let hub = hub.clone();
        async move {
            hub.run_leading(tick, None, leadership, std::future::pending())
                .await
        }
    });
    // Another master takes it over (as after this one's lease expired).
    db.release_lease("m1").await.unwrap();
    assert_eq!(db.take_lease("m2", period).await.unwrap(), Some(2));
    // A renewal is every third of the period; several periods covers a late one.
    let ended = tokio::time::timeout(period * 3, running)
        .await
        .expect("the master stops")
        .unwrap();
    assert_eq!(ended, Err(LeaseLost));
    assert_eq!(hub.metrics.leading.get(), 0);
}

#[tokio::test]
async fn a_stopped_master_gives_its_lease_up() {
    let (hub, db, _client) = connected_limited().await;
    let period = QUERY_LIMIT * 3;
    let tick = QUERY_LIMIT / 4;
    let leadership =
        crate::lease::Leadership::take(db.clone(), "m1".to_owned(), period, || {}).await;
    let ended = hub
        .run_leading(tick, None, leadership, tokio::time::sleep(tick * 2))
        .await;
    assert_eq!(ended, Ok(()));
    // Taken at once by the next master, not after the period.
    assert_eq!(db.take_lease("m2", period).await.unwrap(), Some(2));
}

#[tokio::test]
async fn a_long_round_doesnt_hold_the_leases_renewals_up() {
    // The round holds the master's core past the lease's period: renewed meanwhile, the lease
    // stays this master's (not taken over by a standby while the round goes on).
    let (hub, db, _client) = connected_limited().await;
    let period = QUERY_LIMIT * 3;
    let tick = QUERY_LIMIT / 4;
    // Longer than the lease, so only a renewal during the round keeps it.
    let hold = period + QUERY_LIMIT;
    let leadership =
        crate::lease::Leadership::take(db.clone(), "m1".to_owned(), period, || {}).await;
    let running = tokio::spawn({
        let hub = hub.clone();
        async move {
            hub.run_leading(tick, None, leadership, tokio::time::sleep(hold + period))
                .await
        }
    });
    // Leading from the start, before its first renewal (a third of the period).
    tokio::time::sleep(tick).await;
    assert_eq!(hub.metrics.leading.get(), 1);
    let round = hub.core.lock().await;
    tokio::time::sleep(hold).await;
    assert_eq!(db.take_lease("m2", period).await.unwrap(), None);
    drop(round);
    assert_eq!(running.await.unwrap(), Ok(()));
}

#[tokio::test(start_paused = true)]
async fn the_pause_after_a_notifications_failure_ends_by_itself() {
    // Codex's review of the Deployments batch: the failure's problem was cleared only by the
    // next command notification, so a listener that reconnected by itself, with no command
    // since, reported it for good. The pause's end clears it.
    let problems = Problems::default();
    problems.set(ProblemKind::Notifications, false, "failed".to_owned());
    let started = tokio::time::Instant::now();
    let mut paused_until = Some(started + NOTIFICATION_RETRY);
    let waited = tokio::time::timeout(
        NOTIFICATION_RETRY + Duration::from_secs(1),
        next_command(
            None,
            &mut paused_until,
            &problems,
            &tokio::sync::Notify::new(),
        ),
    )
    .await;
    // Without notifications nothing comes; the pause ended meanwhile.
    assert!(waited.is_err());
    assert_eq!(paused_until, None);
    assert_eq!(problems.now(), []);
    // Cut short during the pause: still paused, still reported.
    problems.set(ProblemKind::Notifications, false, "failed".to_owned());
    let until = tokio::time::Instant::now() + NOTIFICATION_RETRY;
    let mut paused_until = Some(until);
    let cut = tokio::time::timeout(
        Duration::from_secs(1),
        next_command(
            None,
            &mut paused_until,
            &problems,
            &tokio::sync::Notify::new(),
        ),
    )
    .await;
    assert!(cut.is_err());
    assert_eq!(paused_until, Some(until));
    assert_eq!(problems.now().len(), 1);
}

/// B219's second review: an upload or a registration waiting for this master to lead again
/// stops waiting once it closes its streams.
#[tokio::test]
async fn a_wait_for_leadership_ends_when_the_streams_close() {
    let (hub, _db, _client) = connected().await;
    hub.set_leading(false);
    let waiting = tokio::spawn({
        let hub = hub.clone();
        async move { hub.leading_unless_closing().await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !waiting.is_finished(),
        "it waits while the master doesn't lead"
    );
    hub.close_streams();
    let ended = tokio::time::timeout(Duration::from_secs(5), waiting).await;
    assert!(!ended.expect("still waiting").unwrap());
}

/// Agy's sixth review of M5.3g: a master stopping while it still leads let a waiting call in
/// about half the time (an unbiased select); closing comes first.
#[tokio::test]
async fn a_master_closing_while_it_leads_lets_nothing_in() {
    let (hub, _db, _client) = connected().await;
    assert!(
        hub.leading_unless_closing().await,
        "leading, not closing: in"
    );
    hub.closing.send_replace(true);
    for _ in 0..50 {
        assert!(!hub.leading_unless_closing().await, "closing first");
    }
}

/// Decision note 83: the gauges show how long the outbox's oldest message has waited, 0 while
/// it is empty.
#[tokio::test]
async fn the_gauges_show_the_outboxs_oldest_message_age() {
    let (hub, db, _client) = connected().await;
    hub.refresh_gauges().await;
    assert_eq!(hub.metrics.outbox_oldest.get(), 0, "empty");
    let data = serde_json::json!(null);
    let message = schedr_db::named_events::NewNamedEvent {
        name: "orders.paid",
        key: "o1",
        data: &data,
        at: "2026-10-21T07:00:00Z".parse().unwrap(),
    };
    db.send_message(
        &message,
        "anna",
        None,
        "2026-10-21T07:00:00Z".parse().unwrap(),
        10,
    )
    .await
    .unwrap();
    hub.refresh_gauges().await;
    assert_eq!(
        hub.metrics.outbox_oldest.get(),
        3600,
        "an hour before the clock"
    );
}

/// B357: the retention loop ends as soon as its stop completes, while it waits to lead (its
/// end was reached only when a whole master's stop happened to come before the test's end).
#[tokio::test]
async fn retention_ends_with_its_stop_while_waiting_to_lead() {
    let (hub, _db, _client) = connected().await;
    hub.leading.send_replace(false);
    let settings = crate::retention::RetentionSettings {
        runs: Some(Duration::from_hours(24)),
        ..Default::default()
    };
    tokio::time::timeout(
        Duration::from_secs(10),
        hub.run_retention(settings, std::future::ready(())),
    )
    .await
    .expect("ended with its stop");
}

/// Clock reads of the retention loop below that deletes: the loop reads it once as each pass
/// starts, so the third read comes after two passes were done and logged.
static DELETING_READS: AtomicUsize = AtomicUsize::new(0);

fn deleting_now() -> Timestamp {
    DELETING_READS.fetch_add(1, Ordering::SeqCst);
    fixed_now()
}

/// As [`DELETING_READS`], for the retention loop that fails.
static FAILING_READS: AtomicUsize = AtomicUsize::new(0);

fn failing_now() -> Timestamp {
    FAILING_READS.fetch_add(1, Ordering::SeqCst);
    fixed_now()
}

/// Once `reads` counts `more` past what it counts now.
fn reads_past(reads: &'static AtomicUsize, more: usize) -> impl Future<Output = ()> {
    let goal = reads.load(Ordering::SeqCst) + more;
    async move {
        while reads.load(Ordering::SeqCst) < goal {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

/// Retention while leading: a pass deleting what is past its age, the next finding nothing,
/// each logged as it ends (B364: a pass ended in a unit test only when a whole master happened
/// to run one before its test ended).
#[tokio::test]
async fn retention_passes_delete_then_find_nothing_and_go_on() {
    let (hub, db, _client) = connected_with(deleting_now).await;
    let day_before: Timestamp = "2026-10-20T08:00:00Z".parse().unwrap();
    let pause = schedr_model::commands::Command::UnpauseDag {
        dag_id: DagId::new("ghost").unwrap(),
    };
    let old = db.insert_command(&pause, "anna", day_before).await.unwrap();
    assert!(
        db.decide_command(
            &old,
            schedr_model::commands::CommandStatus::Rejected,
            Some("no DAG ghost"),
            None,
            day_before,
        )
        .await
        .unwrap()
    );
    let recent = db
        .insert_command(&pause, "anna", fixed_now())
        .await
        .unwrap();
    let settings = crate::retention::RetentionSettings {
        commands: Some(Duration::from_hours(1)),
        interval: Duration::from_millis(10),
        ..Default::default()
    };
    tokio::time::timeout(
        Duration::from_secs(10),
        hub.run_retention(settings, reads_past(&DELETING_READS, 3)),
    )
    .await
    .expect("two passes, then its stop");
    assert_eq!(db.command(&old).await.unwrap(), None, "a day old: deleted");
    assert!(
        db.command(&recent).await.unwrap().is_some(),
        "pending: kept"
    );
}

/// A failing pass is logged and tried again at the next (its table gone here).
#[tokio::test]
async fn a_failing_retention_pass_is_tried_again_at_the_next() {
    use sqlx::Connection as _;
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("db.sqlite").display()
    );
    let db = Database::connect(&url).await.unwrap();
    let (hub, _db, _client) = connected_on(db, failing_now).await;
    let mut other = sqlx::SqliteConnection::connect(&url).await.unwrap();
    sqlx::query("DROP TABLE commands")
        .execute(&mut other)
        .await
        .unwrap();
    let settings = crate::retention::RetentionSettings {
        commands: Some(Duration::from_hours(1)),
        interval: Duration::from_millis(10),
        ..Default::default()
    };
    tokio::time::timeout(
        Duration::from_secs(10),
        hub.run_retention(settings, reads_past(&FAILING_READS, 2)),
    )
    .await
    .expect("a second pass after the failed one, then its stop");
}

/// The gauges' reads held past their limit are abandoned, and the gauges keep their last
/// values (B364: abandoned only when a loaded machine made a zero limit's read slow).
#[tokio::test]
async fn gauge_reads_held_past_their_limit_are_abandoned() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let hub = Hub::with_clock(MasterCore::new(db.clone(), Settings::default()), fixed_now)
        .with_refresh_limit(Duration::from_millis(200));
    hub.metrics.outbox_oldest.set(42);
    // In memory, the pool's one connection: each read waits for it, far past the limit.
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("expected SQLite")
    };
    let held = pool.acquire().await.unwrap();
    let began = std::time::Instant::now();
    hub.refresh_gauges().await;
    let took = began.elapsed();
    assert!(
        took < Duration::from_secs(10),
        "abandoned at the limit, not failed at the pool's wait: {took:?}"
    );
    assert_eq!(hub.metrics.outbox_oldest.get(), 42, "its last value kept");
    drop(held);
}
