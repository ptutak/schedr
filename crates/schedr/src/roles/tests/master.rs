//! Tests of the master role.

use pretty_assertions::assert_eq;

use super::*;

#[tokio::test]
async fn listen_binds_or_says_why_not() {
    let listener = listen(loopback()).await.unwrap();
    let taken = listener.local_addr().unwrap();
    let error = listen(taken).await.unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with(&format!("can't listen on {taken}: ")),
        "{error}"
    );
}

#[tokio::test]
async fn the_master_and_the_api_serve_until_stopped() {
    let (stop, stopped) = watch::channel(0);
    let health = Health::new(Duration::from_secs(120));
    let db = memory_db().await;
    let master = serve_master(
        db.clone(),
        master_settings(&config()),
        (
            Duration::from_millis(10),
            Problems::default(),
            ApiTimings::of(&Config::default()),
            master_outbox(&config(), &BTreeMap::new()).unwrap(),
        ),
        listen(loopback()).await.unwrap(),
        (None, None),
        // Past three query limits (sqlx's 30 s acquire timeout), as a real lease: else it
        // would be over as taken, and the master never led (nor be ready, B165).
        async { Ok(take_lease(db, Duration::from_secs(120), "master", new_master_id()).await) },
        Observed {
            metrics: MasterMetrics::default(),
            health: &health,
            ready: health.starting("master"),
        },
        stopped.clone(),
    );
    let api = serve_api(
        memory_db().await,
        (
            schedr_api::auth::Auth::default(),
            ApiTimings::of(&Config::default()),
            webserver_node(serde_json::json!({})),
        ),
        (listen(loopback()).await.unwrap(), None, None),
        None,
        None,
        Observed {
            metrics: ApiMetrics::default(),
            health: &health,
            ready: health.starting("webserver"),
        },
        stopped,
    );
    // Until both say they are ready, or 10 s: a fixed 50 ms found the master still starting
    // under a loaded build (B251).
    let later = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut ready = health.not_ready();
        while !ready.is_empty() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
            ready = health.not_ready();
        }
        let _ = stop.send(1);
        ready
    };
    let (master, api, not_ready) = tokio::join!(master, api, later);
    master.unwrap();
    api.unwrap();
    // Both said they were ready while serving; the master's loop beat.
    assert_eq!(not_ready, Vec::<&str>::new());
    assert_eq!(health.stalled(std::time::Instant::now()), None);
}

#[tokio::test]
async fn a_master_refuses_a_schema_to_migrate_unless_asked_to_migrate_it() {
    let tmp = TempDir::new().unwrap();
    let url = format!("sqlite://{}", tmp.path().join("schedr.db").display());
    let db = Database::connect(&url).await.unwrap();
    let (_stop, stopped) = watch::channel(0);
    let period = Duration::from_secs(30);
    let Err(error) = lead(
        &db,
        &url,
        (period, false, true),
        (stopped.clone(), SCHEMA_RETRY),
        ("master", new_master_id()),
    )
    .await
    else {
        panic!("a schema not migrated was accepted");
    };
    assert_eq!(
        error.to_string(),
        "the database schema is uninitialized: run `schedr db migrate`, or start master with \
         `--migrate`"
    );
    // Migrated with `[database] change_notifications = false`: the switch applied with it.
    let leading = lead(
        &db,
        &url,
        (period, true, false),
        (stopped.clone(), SCHEMA_RETRY),
        ("master", new_master_id()),
    )
    .await
    .unwrap();
    let leadership = leading.expect("not stopped").await.unwrap();
    assert!(db.schema_status().await.unwrap().is_usable());
    assert!(leadership.epoch() > 0);
    assert!(!db.change_notifications().await.unwrap());
    leadership.release().await;
    // `--migrate` again on the schema as it is, the setting back on: applied once leading.
    let leading = lead(
        &db,
        &url,
        (period, true, true),
        (stopped, SCHEMA_RETRY),
        ("master", new_master_id()),
    )
    .await
    .unwrap();
    let _leadership = leading.expect("not stopped").await.unwrap();
    assert!(db.change_notifications().await.unwrap());
}

/// B165: a master is ready with the last leading its hub told, and the follower ends with the
/// hub (B364: that end was reached only when a whole master happened to stop before its test
/// ended).
#[tokio::test]
async fn a_master_is_ready_only_while_it_leads_until_its_hub_ends() {
    let health = Health::new(Duration::from_secs(60));
    let (leading, watched) = watch::channel(false);
    leading.send_replace(true);
    drop(leading);
    tokio::time::timeout(
        Duration::from_secs(5),
        ready_while_leading(health.starting("master"), watched),
    )
    .await
    .expect("ended with its hub");
    assert!(health.not_ready().is_empty(), "leading last: ready");

    let (leading, watched) = watch::channel(true);
    leading.send_replace(false);
    drop(leading);
    tokio::time::timeout(
        Duration::from_secs(5),
        ready_while_leading(health.starting("master"), watched),
    )
    .await
    .expect("ended with its hub");
    assert_eq!(
        health.not_ready(),
        ["master"],
        "not leading last: not ready"
    );
}
