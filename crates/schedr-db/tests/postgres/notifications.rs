//! Change notifications: announced, listened to, held, and what the pool does meanwhile.

use pretty_assertions::assert_eq;
use schedr_model::WorkerId;

use super::*;

#[tokio::test]
async fn a_new_command_notifies_the_listener() {
    let db = fresh().await;
    let mut notifications = db
        .command_notifications()
        .await
        .unwrap()
        .expect("Postgres has notifications");
    db.insert_command(
        &Command::PauseDag {
            dag_id: sync(),
            cancel_runs: false,
        },
        "anna",
        ts(NOW),
    )
    .await
    .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), notifications.next())
        .await
        .expect("a notification within 10 s")
        .unwrap();
}

#[tokio::test]
async fn a_posted_event_announces_what_it_woke_and_nothing_when_nobody_waits() {
    // Decisions 486 and 487: the events channel says whether triggers or waiting steps wait
    // for the name; an event nobody waits for isn't announced.
    use schedr_db::commands::Notified;
    let (db, _) = with_instances().await;
    let mut notifications = db
        .command_notifications()
        .await
        .unwrap()
        .expect("Postgres has notifications");
    let post = |name: &'static str, key: &'static str| {
        let db = db.clone();
        async move {
            let event = schedr_db::named_events::NewNamedEvent {
                name,
                key,
                data: &json!({}),
                at: ts(NOW),
            };
            db.post_named_event(&event, "anna", None, ts(NOW))
                .await
                .unwrap();
        }
    };
    post("nobody", "k-1").await;
    let extract = db.ready_instances(ts(NOW)).await.unwrap()[0]
        .instance_id
        .clone();
    db.park_wait(&extract, ts("2026-10-21T09:00:00Z"), (None, Some("packed")))
        .await
        .unwrap();
    post("packed", "k-2").await;
    let first = tokio::time::timeout(std::time::Duration::from_secs(10), notifications.next())
        .await
        .expect("a notification within 10 s")
        .unwrap();
    assert_eq!(
        first,
        Notified::Event {
            triggers: false,
            waiters: true
        },
        "the first one announced is the waited-for event: `nobody` sent none"
    );
}

#[tokio::test]
async fn a_post_after_the_trigger_pass_took_its_looks_is_announced_and_its_look_kept() {
    // Grok's second review of M5.1f2: a post while a listener's look was already unknown
    // cleared nothing and announced nothing, and the pass's store hid it. The pass now claims
    // the unknown looks before its scans: a post after that clears one, and is announced.
    use schedr_db::commands::Notified;
    let (db, _) = with_dag().await;
    let mut paid = serde_json::to_value(dag()).unwrap();
    paid["id"] = json!("paid");
    paid["location"]["path"] = json!("paid.py");
    paid["trigger"] = json!({"kind": "event_named", "event": {"name": "paid"}});
    let paid: Dag = serde_json::from_value(paid).unwrap();
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "sha256:h2",
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w1"),
            parsed_at: ts(NOW),
            files: &[],
        })
        .await
        .unwrap();
    db.apply_dag_changes(
        &[DagChange::Define {
            dag: Box::new(paid),
            parse_id,
            pause: false,
        }],
        ts(NOW),
    )
    .await
    .unwrap();
    let paid = DagId::new("paid").unwrap();
    db.set_paused_at(&paid, false, ts(NOW)).await.unwrap();
    let looks = db.claim_looks().await.unwrap();
    assert_eq!(looks[&paid], Some(schedr_db::dags::NO_FIRE));
    let mut notifications = db
        .command_notifications()
        .await
        .unwrap()
        .expect("Postgres has notifications");
    let event = schedr_db::named_events::NewNamedEvent {
        name: "paid",
        key: "o-1",
        data: &json!({}),
        at: ts(NOW),
    };
    db.post_named_event(&event, "anna", None, ts(NOW))
        .await
        .unwrap();
    let first = tokio::time::timeout(std::time::Duration::from_secs(10), notifications.next())
        .await
        .expect("a notification within 10 s")
        .unwrap();
    assert_eq!(
        first,
        Notified::Event {
            triggers: true,
            waiters: false
        }
    );
    assert!(
        !db.set_next_fire_if(&paid, schedr_db::dags::NO_FIRE, schedr_db::dags::NO_FIRE)
            .await
            .unwrap()
    );
    assert_eq!(db.next_fires().await.unwrap()[&paid], None);
}

#[tokio::test]
async fn writes_announce_what_changed_once_per_run_dag_and_the_workers() {
    use schedr_db::changes::Change;
    let (db, version) = with_dag().await;
    let mut changes = db
        .changes(schedr_db::changes::POLL_INTERVAL)
        .await
        .unwrap()
        .expect("Postgres listens");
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
    let within = std::time::Duration::from_secs(10);
    let next = async |changes: &mut schedr_db::changes::Changes| {
        tokio::time::timeout(within, changes.next())
            .await
            .expect("changes within 10 s")
            .unwrap()
    };
    let run = Change::Run {
        run_id: run_id.clone(),
        dag_id: sync(),
    };
    assert_eq!(next(&mut changes).await, std::slice::from_ref(&run));
    // Two task instances in one statement: the run once.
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
    assert_eq!(next(&mut changes).await, std::slice::from_ref(&run));
    db.set_paused(&sync(), true).await.unwrap();
    assert_eq!(next(&mut changes).await, [Change::Dag { dag_id: sync() }]);
    // A heartbeat of a worker not registered changes nothing: no notification.
    db.worker_seen(&WorkerId::new("w1"), ts(NOW)).await.unwrap();
    let quiet = tokio::time::timeout(std::time::Duration::from_secs(2), changes.next()).await;
    assert!(quiet.is_err(), "{quiet:?}");
    insert_worker(&db).await;
    assert_eq!(next(&mut changes).await, [Change::Workers]);
}

/// B85: a listening connection lost while a notification waits to be read is reported as
/// missed changes along with it, not swallowed by the read of what already arrived.
#[tokio::test]
async fn a_connection_lost_behind_a_queued_notification_reports_missed_changes() {
    use schedr_db::changes::{CHANGES_CHANNEL, Change};
    let url = fresh_url().await;
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    let mut changes = db
        .changes(schedr_db::changes::POLL_INTERVAL)
        .await
        .unwrap()
        .expect("Postgres listens");
    let other = sqlx::PgPool::connect(&url).await.unwrap();
    sqlx::query("SELECT pg_notify($1, 'workers')")
        .bind(CHANGES_CHANNEL)
        .execute(&other)
        .await
        .unwrap();
    let listening = async || -> Vec<i32> {
        sqlx::query_scalar(
            "SELECT pid FROM pg_stat_activity WHERE datname = current_database() \
             AND pid <> pg_backend_pid() AND query LIKE 'LISTEN %'",
        )
        .fetch_all(&other)
        .await
        .unwrap()
    };
    let pids = listening().await;
    assert_eq!(pids.len(), 1, "one listening connection: {pids:?}");
    // The notification is on the listener's socket before the server ends the connection.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    sqlx::query("SELECT pg_terminate_backend($1)")
        .bind(pids[0])
        .execute(&other)
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let within = std::time::Duration::from_secs(10);
    let mut seen = tokio::time::timeout(within, changes.next())
        .await
        .expect("changes within 10 s")
        .unwrap();
    assert!(seen.contains(&Change::Workers), "{seen:?}");
    if !seen.contains(&Change::Missed) {
        // The loss may be read on its own, right after; it must not be skipped.
        let quiet = tokio::time::timeout(std::time::Duration::from_secs(2), changes.next()).await;
        seen.extend(quiet.ok().map(Result::unwrap).unwrap_or_default());
    }
    assert!(seen.contains(&Change::Missed), "{seen:?}");
    // The feed listens again afterwards.
    sqlx::query("SELECT pg_notify($1, 'workers')")
        .bind(CHANGES_CHANNEL)
        .execute(&other)
        .await
        .unwrap();
    let again = tokio::time::timeout(within, changes.next())
        .await
        .expect("changes within 10 s after the loss")
        .unwrap();
    assert_eq!(again, [Change::Workers]);
}

#[tokio::test]
async fn the_switch_disables_and_enables_the_change_triggers() {
    use schedr_db::changes::Change;
    let (db, version) = with_dag().await;
    assert!(
        db.change_notifications().await.unwrap(),
        "on after the migration"
    );
    assert!(!db.set_change_notifications(true).await.unwrap());
    let mut changes = db
        .changes(schedr_db::changes::POLL_INTERVAL)
        .await
        .unwrap()
        .expect("Postgres listens");
    assert!(db.set_change_notifications(false).await.unwrap());
    assert!(!db.change_notifications().await.unwrap());
    db.insert_run(&run(
        &version,
        RunKind::Manual,
        RunState::Queued,
        "2026-10-21T07:00:00Z",
    ))
    .await
    .unwrap()
    .unwrap();
    let quiet = tokio::time::timeout(std::time::Duration::from_secs(2), changes.next()).await;
    assert!(quiet.is_err(), "off: nothing announced, {quiet:?}");
    assert!(db.set_change_notifications(true).await.unwrap());
    let run_id = db
        .insert_run(&run(
            &version,
            RunKind::Manual,
            RunState::Queued,
            "2026-10-21T08:00:00Z",
        ))
        .await
        .unwrap()
        .unwrap();
    let announced = tokio::time::timeout(std::time::Duration::from_secs(10), changes.next())
        .await
        .expect("on again: announced")
        .unwrap();
    assert_eq!(
        announced,
        [Change::Run {
            run_id,
            dag_id: sync()
        }]
    );
}

#[tokio::test]
async fn a_burst_of_commands_is_taken_with_its_first_notification() {
    let db = fresh().await;
    let mut notifications = db.command_notifications().await.unwrap().unwrap();
    for _ in 0..3 {
        db.insert_command(
            &Command::PauseDag {
                dag_id: sync(),
                cancel_runs: false,
            },
            "anna",
            ts(NOW),
        )
        .await
        .unwrap();
    }
    notifications.next().await.unwrap();
    // Give the other two notifications time to arrive, then take them without waiting.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        notifications.skip_arrived(),
    )
    .await
    .expect("taking arrived notifications doesn't wait");
    let nothing_left =
        tokio::time::timeout(std::time::Duration::from_millis(300), notifications.next()).await;
    assert!(nothing_left.is_err(), "no notification should be left");
}

/// B322: a command's notification waits in Postgres's one lock of notifying commits, behind
/// the master's slow ones; the request that stored it doesn't wait with it, holding a
/// connection, and the notification still goes out once the lock is free.
#[tokio::test]
async fn a_command_is_stored_at_once_while_its_notification_waits() {
    let url = fresh_url().await;
    Database::connect(&url)
        .await
        .unwrap()
        .migrate()
        .await
        .unwrap();
    // A request waiting for its notification takes the whole limit; one that doesn't, well
    // under half, even under a full parallel run's load (B333: 2 s left too little room).
    let limit = std::time::Duration::from_secs(4);
    let db = Database::connect_with_timeout(&url, limit).await.unwrap();
    let mut notifications = db.command_notifications().await.unwrap().unwrap();
    // The pool's connection opened before the clock starts (B333).
    db.command(&uuid::Uuid::now_v7().to_string()).await.unwrap();
    let held = db.hold_notifications().await;
    let began = std::time::Instant::now();
    let id = db
        .insert_command(
            &Command::PauseDag {
                dag_id: sync(),
                cancel_runs: false,
            },
            "anna",
            ts(NOW),
        )
        .await
        .unwrap();
    let took = began.elapsed();
    assert!(
        took < limit / 2,
        "the request waited {took:?} for its notification"
    );
    assert!(db.command(&id).await.unwrap().is_some());
    // Held for less than the query limit: sent once the lock is free.
    tokio::time::sleep(limit / 2).await;
    drop(held);
    tokio::time::timeout(std::time::Duration::from_secs(10), notifications.next())
        .await
        .expect("the notification once it could be sent")
        .unwrap();
}

/// B322 (agy's review): a notification waiting past the query limit is given up, not tried
/// again (more connections behind the same lock), the master's poll taking its command; the
/// next command's still goes out.
#[tokio::test]
async fn a_notification_held_past_the_query_limit_is_left_to_the_poll() {
    let url = fresh_url().await;
    Database::connect(&url)
        .await
        .unwrap()
        .migrate()
        .await
        .unwrap();
    let limit = std::time::Duration::from_secs(2);
    let db = Database::connect_with_timeout(&url, limit).await.unwrap();
    let mut notifications = db.command_notifications().await.unwrap().unwrap();
    let pause = Command::PauseDag {
        dag_id: sync(),
        cancel_runs: false,
    };
    let held = db.hold_notifications().await;
    db.insert_command(&pause, "anna", ts(NOW)).await.unwrap();
    tokio::time::sleep(limit * 2).await;
    drop(held);
    let none = tokio::time::timeout(limit * 2, notifications.next()).await;
    assert!(none.is_err(), "a notification given up was sent: {none:?}");
    db.insert_command(&pause, "anna", ts(NOW)).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), notifications.next())
        .await
        .expect("the next command's notification")
        .unwrap();
}

/// B322 (agy's review): the notifications' connection, kept between sends, closed while idle
/// (a pooler's idle limit, a restart) is replaced at once: the next notification goes out.
#[tokio::test]
async fn a_notification_goes_out_after_its_idle_connection_was_closed() {
    let url = fresh_url().await;
    Database::connect(&url)
        .await
        .unwrap()
        .migrate()
        .await
        .unwrap();
    let db = Database::connect_with_timeout(&url, std::time::Duration::from_secs(2))
        .await
        .unwrap();
    let mut notifications = db.command_notifications().await.unwrap().unwrap();
    let pause = Command::PauseDag {
        dag_id: sync(),
        cancel_runs: false,
    };
    let wait = std::time::Duration::from_secs(10);
    db.insert_command(&pause, "anna", ts(NOW)).await.unwrap();
    tokio::time::timeout(wait, notifications.next())
        .await
        .unwrap()
        .unwrap();
    let admin = Database::connect(&url).await.unwrap();
    let schedr_db::database::Pool::Postgres(pool) = admin.pool() else {
        unreachable!()
    };
    let ended: Vec<bool> = sqlx::query_scalar(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
         WHERE datname = current_database() AND application_name = 'schedr notifications'",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(ended, [true], "the notifications' one connection");
    db.insert_command(&pause, "anna", ts(NOW)).await.unwrap();
    tokio::time::timeout(wait, notifications.next())
        .await
        .expect("the next notification, on a new connection")
        .unwrap();
}

/// B322: a read waits for a connection as long as the pool does (two limits), on Postgres too,
/// prepared or not.
#[tokio::test]
async fn a_read_waits_for_a_postgres_connection_longer_than_one_query_limit() {
    let url = fresh_url().await;
    Database::connect(&url)
        .await
        .unwrap()
        .migrate()
        .await
        .unwrap();
    for prepared in [false, true] {
        let limit = std::time::Duration::from_secs(1);
        let db = Database::connect_prepared(&url, limit, prepared)
            .await
            .unwrap();
        let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
            unreachable!()
        };
        let mut held = Vec::new();
        for _ in 0..pool.options().get_max_connections() {
            held.push(pool.acquire().await.unwrap());
        }
        let release = tokio::spawn(async move {
            tokio::time::sleep(limit * 3 / 2).await;
            drop(held);
        });
        let began = std::time::Instant::now();
        let read = db.command("01a24be0-29f0-758d-b302-55b852809664").await;
        assert!(
            matches!(read, Ok(None)),
            "prepared {prepared}, after {:?}: {read:?}",
            began.elapsed()
        );
        release.await.unwrap();
    }
}

/// B322 (agy's review): the notifications go out on a connection of their own, so one
/// waiting, or tried again, never takes the requests' connections, and requests holding every
/// one of them don't hold the notification back.
#[tokio::test]
async fn a_notification_goes_out_while_requests_hold_every_connection() {
    let url = fresh_url().await;
    Database::connect(&url)
        .await
        .unwrap()
        .migrate()
        .await
        .unwrap();
    let db = Database::connect_with_timeout(&url, std::time::Duration::from_secs(10))
        .await
        .unwrap();
    let mut notifications = db.command_notifications().await.unwrap().unwrap();
    let held = db.hold_notifications().await;
    db.insert_command(
        &Command::PauseDag {
            dag_id: sync(),
            cancel_runs: false,
        },
        "anna",
        ts(NOW),
    )
    .await
    .unwrap();
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        unreachable!()
    };
    // Every connection of the pool (the insert's back in it first).
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let mut taken = Vec::new();
    while pool.size() < pool.options().get_max_connections() || pool.num_idle() > 0 {
        taken.push(pool.acquire().await.unwrap());
    }
    drop(held);
    tokio::time::timeout(std::time::Duration::from_secs(5), notifications.next())
        .await
        .expect("the notification while the pool's connections are taken")
        .unwrap();
    drop(taken);
}

/// B324: reads cut off by the query limit behind a lock close their connections rather than
/// give them back to the pool, which would keep them out of it until Postgres ended the
/// statements: an unrelated read still gets one. Prepared or not.
#[tokio::test]
async fn reads_cut_off_behind_a_lock_leave_the_pool_its_connections() {
    let url = fresh_url().await;
    let admin = Database::connect(&url).await.unwrap();
    admin.migrate().await.unwrap();
    let schedr_db::database::Pool::Postgres(admin_pool) = admin.pool() else {
        unreachable!()
    };
    for prepared in [false, true] {
        let limit = std::time::Duration::from_secs(1);
        let db = Database::connect_prepared(&url, limit, prepared)
            .await
            .unwrap();
        let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
            unreachable!()
        };
        // The pool's connections opened first: the reads then wait on the lock alone.
        let opened: Vec<_> = {
            let mut opened = Vec::new();
            for _ in 0..pool.options().get_max_connections() {
                opened.push(pool.acquire().await.unwrap());
            }
            opened
        };
        drop(opened);
        // Another session holds the commands' table for the whole test.
        let mut locker = admin_pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE commands IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *locker)
            .await
            .unwrap();
        let reads: Vec<_> = (0..pool.options().get_max_connections())
            .map(|_| {
                let db = db.clone();
                tokio::spawn(
                    async move { db.command("01a24be0-29f0-758d-b302-55b852809664").await },
                )
            })
            .collect();
        for read in reads {
            let read = read.await.unwrap();
            assert!(
                matches!(read, Err(schedr_db::database::DbError::QueryTimeout(_))),
                "prepared {prepared}: {read:?}"
            );
        }
        let unrelated = db.workers().await;
        assert!(
            unrelated.is_ok(),
            "prepared {prepared}: idle {} of {}: {unrelated:?}",
            pool.num_idle(),
            pool.size()
        );
        locker.rollback().await.unwrap();
    }
}

/// B331: a delivery's wake runs inside its transaction; a step parked after that wake but
/// before the delivery commits (its look missing the delivery) is still woken. A trigger
/// pauses the post right after its wake, on an advisory lock this test holds, while the step
/// parks and commits.
#[tokio::test]
async fn a_step_parked_between_a_posts_wake_and_its_commit_is_still_woken() {
    let (db, _) = with_instances().await;
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        panic!("expected Postgres")
    };
    let pool = pool.clone();
    let extract = db.ready_instances(ts(NOW)).await.unwrap()[0]
        .instance_id
        .clone();
    let mut holder = pool.acquire().await.unwrap();
    sqlx::query("SELECT pg_advisory_lock(331002)")
        .execute(&mut *holder)
        .await
        .unwrap();
    // The first statement on `task_instances` to take lock 1 (the post's wake: the park's
    // finds it taken) waits for lock 2 until it is let go.
    for statement in [
        "CREATE FUNCTION b331_pause() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         IF pg_try_advisory_xact_lock(331001) THEN PERFORM pg_advisory_xact_lock(331002); \
         END IF; RETURN NULL; END $$",
        "CREATE TRIGGER b331_pause AFTER UPDATE ON task_instances \
         FOR EACH STATEMENT EXECUTE FUNCTION b331_pause()",
    ] {
        sqlx::query(statement).execute(&pool).await.unwrap();
    }
    let post = tokio::spawn({
        let db = db.clone();
        async move {
            let event = schedr_db::named_events::NewNamedEvent {
                name: "packed",
                key: "k-1",
                data: &json!({}),
                at: ts(NOW),
            };
            db.post_named_event(&event, "anna", None, ts(NOW))
                .await
                .unwrap();
        }
    });
    let paused = async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            if waiting > 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), paused)
        .await
        .expect("the post paused after its wake");
    db.park_wait(&extract, ts("2026-10-21T09:00:00Z"), (None, Some("packed")))
        .await
        .unwrap();
    sqlx::query("SELECT pg_advisory_unlock(331002)")
        .execute(&mut *holder)
        .await
        .unwrap();
    post.await.unwrap();
    sqlx::query("DROP TRIGGER b331_pause ON task_instances")
        .execute(&pool)
        .await
        .unwrap();
    let parked: bool =
        sqlx::query_scalar("SELECT look_at IS NOT NULL FROM task_instances WHERE id = $1::uuid")
            .bind(&extract)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!parked, "the step stays asleep though its event is posted");
}

/// agy's third review of M5.5d2: a post repeated with its key (its first answer lost) wakes
/// again what waits for it: a step parked since the first post looks.
#[tokio::test]
async fn a_repeated_post_wakes_a_step_parked_since_the_first() {
    let (db, _) = with_instances().await;
    let extract = db.ready_instances(ts(NOW)).await.unwrap()[0]
        .instance_id
        .clone();
    let event = schedr_db::named_events::NewNamedEvent {
        name: "packed",
        key: "k-1",
        data: &json!({}),
        at: ts(NOW),
    };
    db.post_named_event(&event, "anna", Some("r-1"), ts(NOW))
        .await
        .unwrap();
    db.park_wait(&extract, ts("2026-10-21T09:00:00Z"), (None, Some("packed")))
        .await
        .unwrap();
    db.post_named_event(&event, "anna", Some("r-1"), ts(NOW))
        .await
        .unwrap();
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        panic!("expected Postgres")
    };
    let parked: bool =
        sqlx::query_scalar("SELECT look_at IS NOT NULL FROM task_instances WHERE id = $1::uuid")
            .bind(&extract)
            .fetch_one(pool)
            .await
            .unwrap();
    assert!(!parked, "the repeat woke nothing");
}

/// agy's fourth review of M5.5d2: the wake again of a repeated post reaches a step waiting for
/// a prefix of its name.
#[tokio::test]
async fn a_repeated_post_wakes_a_step_waiting_for_its_prefix() {
    let (db, _) = with_instances().await;
    let extract = db.ready_instances(ts(NOW)).await.unwrap()[0]
        .instance_id
        .clone();
    let event = schedr_db::named_events::NewNamedEvent {
        name: "orders.paid",
        key: "k-1",
        data: &json!({}),
        at: ts(NOW),
    };
    db.post_named_event(&event, "anna", Some("r-1"), ts(NOW))
        .await
        .unwrap();
    db.park_wait(
        &extract,
        ts("2026-10-21T09:00:00Z"),
        (None, Some("orders.")),
    )
    .await
    .unwrap();
    db.post_named_event(&event, "anna", Some("r-1"), ts(NOW))
        .await
        .unwrap();
    let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
        panic!("expected Postgres")
    };
    let parked: bool =
        sqlx::query_scalar("SELECT look_at IS NOT NULL FROM task_instances WHERE id = $1::uuid")
            .bind(&extract)
            .fetch_one(pool)
            .await
            .unwrap();
    assert!(!parked, "the prefix waiter wasn't woken");
}

/// agy's fifth review of M5.5d2: a scope gives its connection back before waking again (which
/// takes one): more posts at once than the pool has connections all finish, none waiting out the
/// acquire limit (twice the query limit) for a connection another post holds.
#[tokio::test]
async fn more_posts_at_once_than_connections_dont_wait_for_each_other() {
    let url = fresh_url().await;
    Database::connect(&url)
        .await
        .unwrap()
        .migrate()
        .await
        .unwrap();
    // Waiting for each other's connections takes the acquire limit, twice this: at least 20 s;
    // not waiting, a few seconds even under a full parallel run (agy's sixth review: 5 s left
    // too little room).
    let limit = std::time::Duration::from_secs(10);
    let db = Database::connect_with_timeout(&url, limit).await.unwrap();
    let began = std::time::Instant::now();
    let posts = (0..14).map(|n| {
        let db = db.clone();
        tokio::spawn(async move {
            let key = format!("k-{n}");
            let event = schedr_db::named_events::NewNamedEvent {
                name: "packed",
                key: &key,
                data: &json!({}),
                at: ts(NOW),
            };
            db.post_named_event(&event, "anna", None, ts(NOW)).await
        })
    });
    for post in posts.collect::<Vec<_>>() {
        post.await.unwrap().unwrap();
    }
    let took = began.elapsed();
    assert!(
        took < limit,
        "14 posts took {took:?}: they waited for each other's connections"
    );
}

/// B322 (agy's review): what was stored while a notification waited goes out together, one
/// notification per channel in one transaction: the first command's send waits (it took its
/// mark), then two more commands and two events a waiting step waits for go in the next, one
/// command's and one event's; nothing more.
#[tokio::test]
async fn what_was_stored_while_notifications_waited_goes_out_together() {
    use schedr_db::commands::Notified;
    let (db, _) = with_instances().await;
    let mut notifications = db.command_notifications().await.unwrap().unwrap();
    let extract = db.ready_instances(ts(NOW)).await.unwrap()[0]
        .instance_id
        .clone();
    db.park_wait(&extract, ts("2026-10-21T09:00:00Z"), (None, Some("packed")))
        .await
        .unwrap();
    let held = db.hold_notifications().await;
    for _ in 0..3 {
        db.insert_command(
            &Command::PauseDag {
                dag_id: sync(),
                cancel_runs: false,
            },
            "anna",
            ts(NOW),
        )
        .await
        .unwrap();
    }
    for key in ["k-1", "k-2"] {
        let event = schedr_db::named_events::NewNamedEvent {
            name: "packed",
            key,
            data: &json!({}),
            at: ts(NOW),
        };
        db.post_named_event(&event, "anna", None, ts(NOW))
            .await
            .unwrap();
    }
    drop(held);
    let wait = std::time::Duration::from_secs(10);
    let mut got = Vec::new();
    for _ in 0..3 {
        got.push(
            tokio::time::timeout(wait, notifications.next())
                .await
                .expect("a notification")
                .unwrap(),
        );
    }
    got.sort_by_key(|notified| matches!(notified, Notified::Event { .. }));
    assert_eq!(
        got,
        [
            Notified::Command,
            Notified::Command,
            Notified::Event {
                triggers: false,
                waiters: true
            }
        ]
    );
    let more =
        tokio::time::timeout(std::time::Duration::from_millis(500), notifications.next()).await;
    assert!(more.is_err(), "one more: {more:?}");
}

/// B324 (agy's review): reads cancelled from outside before their own limit (a shorter timeout
/// around them, a request whose client left) close their connections too.
#[tokio::test]
async fn reads_cancelled_from_outside_behind_a_lock_leave_the_pool_its_connections() {
    let url = fresh_url().await;
    let admin = Database::connect(&url).await.unwrap();
    admin.migrate().await.unwrap();
    let schedr_db::database::Pool::Postgres(admin_pool) = admin.pool() else {
        unreachable!()
    };
    for prepared in [false, true] {
        let db = Database::connect_prepared(&url, std::time::Duration::from_secs(30), prepared)
            .await
            .unwrap();
        let schedr_db::database::Pool::Postgres(pool) = db.pool() else {
            unreachable!()
        };
        // The pool's connections opened first: the reads then wait on the lock alone.
        let opened: Vec<_> = {
            let mut opened = Vec::new();
            for _ in 0..pool.options().get_max_connections() {
                opened.push(pool.acquire().await.unwrap());
            }
            opened
        };
        drop(opened);
        let mut locker = admin_pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE commands IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *locker)
            .await
            .unwrap();
        let reads: Vec<_> = (0..pool.options().get_max_connections())
            .map(|_| {
                let db = db.clone();
                tokio::spawn(async move {
                    tokio::time::timeout(
                        std::time::Duration::from_secs(2),
                        db.command("01a24be0-29f0-758d-b302-55b852809664"),
                    )
                    .await
                })
            })
            .collect();
        for read in reads {
            assert!(
                read.await.unwrap().is_err(),
                "prepared {prepared}: not cut off"
            );
        }
        let unrelated =
            tokio::time::timeout(std::time::Duration::from_secs(10), db.workers()).await;
        assert!(
            matches!(unrelated, Ok(Ok(_))),
            "prepared {prepared}: idle {} of {}: {unrelated:?}",
            pool.num_idle(),
            pool.size()
        );
        locker.rollback().await.unwrap();
    }
}

/// B322 (agy's review): what a database marked just before it was dropped is still sent, and
/// the notifications' connection closes with it.
#[tokio::test]
async fn a_notification_marked_just_before_its_database_was_dropped_goes_out() {
    let url = fresh_url().await;
    let listening = Database::connect(&url).await.unwrap();
    listening.migrate().await.unwrap();
    let mut notifications = listening.command_notifications().await.unwrap().unwrap();
    let writer = Database::connect(&url).await.unwrap();
    writer
        .insert_command(
            &Command::PauseDag {
                dag_id: sync(),
                cancel_runs: false,
            },
            "anna",
            ts(NOW),
        )
        .await
        .unwrap();
    drop(writer);
    tokio::time::timeout(std::time::Duration::from_secs(10), notifications.next())
        .await
        .expect("the dropped database's notification")
        .unwrap();
}

/// B322 (agy's review): the notifications' connection closes once idle as long as the pool
/// keeps none, and the next notification opens another.
#[tokio::test]
async fn the_notifications_idle_connection_closes_with_the_pools_idle_timeout() {
    let url = fresh_url().await;
    let listening = Database::connect(&url).await.unwrap();
    listening.migrate().await.unwrap();
    let mut notifications = listening.command_notifications().await.unwrap().unwrap();
    let schedr_db::database::Pool::Postgres(admin) = listening.pool() else {
        unreachable!()
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .idle_timeout(Some(std::time::Duration::from_millis(500)))
        .connect(&url)
        .await
        .unwrap();
    let db = Database::from(schedr_db::database::Pool::Postgres(pool));
    let sessions = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND application_name = 'schedr notifications'",
        )
        .fetch_one(admin)
        .await
        .unwrap()
    };
    let pause = Command::PauseDag {
        dag_id: sync(),
        cancel_runs: false,
    };
    let wait = std::time::Duration::from_secs(10);
    db.insert_command(&pause, "anna", ts(NOW)).await.unwrap();
    tokio::time::timeout(wait, notifications.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sessions().await, 1);
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    assert_eq!(sessions().await, 0, "closed once idle");
    db.insert_command(&pause, "anna", ts(NOW)).await.unwrap();
    tokio::time::timeout(wait, notifications.next())
        .await
        .expect("the next notification, on a new connection")
        .unwrap();
}

/// A worker row, written straight to the table.
pub(super) async fn insert_worker(db: &Database) {
    sqlx::query(AssertSqlSafe(
        "INSERT INTO workers (worker_id, incarnation_id, state, protocol_version, \
         schedr_version, queues, slots, log_endpoint, registered_at, last_heartbeat_at) \
         VALUES ('w1', gen_random_uuid(), 'active', '1.0', '0.1.0', '[]', 1, 'x', now(), now())"
            .to_owned(),
    ))
    .execute(admin_pool(db))
    .await
    .unwrap();
}
