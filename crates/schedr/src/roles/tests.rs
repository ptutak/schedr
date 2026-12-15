use std::collections::BTreeMap;
use std::net::Ipv4Addr;

use pretty_assertions::assert_eq;
use schedr_agent::memory::STANDALONE_RESERVE;
use schedr_config::config::Interpreter;
use tempfile::TempDir;

use super::*;

fn config() -> Config {
    let mut config = Config::default();
    // Roles started here bind their ops port: a free one.
    config.ops.port = 0;
    config
        .interpreters
        .insert("python".to_owned(), Interpreter::path("/usr/bin/python3"));
    config
}

fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn loopback() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 0))
}

#[test]
fn the_master_settings_come_from_the_config() {
    let mut config = config();
    config.timings.lease_timeout = Duration::from_secs(90);
    config.grpc.max_message_size = 16 << 20;
    let settings = master_settings(&config);
    assert_eq!(settings.lease_timeout, Duration::from_secs(90));
    assert_eq!(settings.max_message_size, 16 << 20);
    assert_eq!(settings.heartbeat_interval, Duration::from_secs(10));
    assert_eq!(settings.parse_job_timeout, Duration::from_mins(10));
    // Decision 529's wait, a hidden timing (agy's review of M5.3d: never checked).
    assert_eq!(settings.unoffered_wait, Duration::from_mins(10));
}

#[test]
fn the_data_directory_is_configured_or_under_xdg_or_home() {
    let mut configured = config();
    configured.worker.data_dir = Some(PathBuf::from("/srv/schedr"));
    assert_eq!(
        data_dir(&configured, &env(&[])).unwrap(),
        PathBuf::from("/srv/schedr")
    );
    assert_eq!(
        data_dir(&config(), &env(&[("XDG_DATA_HOME", "/x"), ("HOME", "/h")])).unwrap(),
        PathBuf::from("/x/schedr")
    );
    assert_eq!(
        data_dir(&config(), &env(&[("HOME", "/h")])).unwrap(),
        PathBuf::from("/h/.local/share/schedr")
    );
    let error = data_dir(&config(), &env(&[])).unwrap_err();
    assert!(error.to_string().contains("no data directory"), "{error}");
}

#[test]
fn agent_settings_name_the_worker_and_its_interpreter() {
    let mut config = config();
    config.worker.slots = 4;
    let agent = agent_settings(
        &config,
        &env(&[("HOSTNAME", "pod-1")]),
        Path::new("/d"),
        WORKER_RESERVE,
    )
    .unwrap();
    assert_eq!(agent.worker_id, "pod-1");
    assert_eq!(agent.slots, 4);
    assert_eq!(agent.setup.python, PathBuf::from("/usr/bin/python3"));
    assert_eq!(agent.setup.log_dir, PathBuf::from("/d/logs/pod-1"));
    assert_eq!(agent.journal_dir, PathBuf::from("/d/journal/pod-1"));
    for (id, dir) in [
        ("../etl/w 1", "%2E.%2Fetl%2Fw%201"),
        ("pod:1", "pod%3A1"),
        ("pod_1", "pod_1"),
        ("pod%3A1", "pod%253A1"),
        ("", "%"),
    ] {
        config.worker.id = Some(id.to_owned());
        let agent = agent_settings(&config, &env(&[]), Path::new("/d"), WORKER_RESERVE).unwrap();
        assert_eq!(agent.journal_dir, Path::new("/d/journal").join(dir), "{id}");
    }
    config.worker.id = None;
    assert_eq!(
        agent_settings(&config, &env(&[]), Path::new("/d"), WORKER_RESERVE)
            .unwrap()
            .worker_id,
        "localhost"
    );
    config.dags.interpreter = "etl-venv".to_owned();
    let error = agent_settings(&config, &env(&[]), Path::new("/d"), WORKER_RESERVE).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("the DAG interpreter `etl-venv` isn't defined"),
        "{error}"
    );
}

#[test]
fn one_agent_holds_a_journal() {
    let tmp = TempDir::new().unwrap();
    let agent = agent_settings(&config(), &env(&[]), tmp.path(), WORKER_RESERVE).unwrap();
    let held = lock_journal(&agent).unwrap();
    let error = lock_journal(&agent).unwrap_err().to_string();
    assert!(
        error.starts_with("another schedr worker `localhost` is using "),
        "{error}"
    );
    drop(held);
    std::fs::remove_dir_all(tmp.path().join("journal")).unwrap();
    std::fs::write(tmp.path().join("journal"), "a file").unwrap();
    let error = lock_journal(&agent).unwrap_err().to_string();
    assert!(error.starts_with("can't lock the journal in "), "{error}");
}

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

async fn memory_db() -> Database {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    db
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
async fn a_worker_without_a_reachable_master_stops_when_asked() {
    let tmp = TempDir::new().unwrap();
    let agent = agent_settings(&config(), &env(&[]), tmp.path(), WORKER_RESERVE).unwrap();
    let (stop, stopped) = watch::channel(0);
    // Boxed, as in standalone: the worker's future is large.
    let links = WorkerLinks {
        master_url: "http://127.0.0.1:1".to_owned(),
        tls: None,
        log_listener: listen(loopback()).await.unwrap(),
        retention: log_retention(&config()),
        max_message_size: 64 << 20,
        connect_timeout: schedr_tls::CONNECT_TIMEOUT,
    };
    let health = Health::new(Duration::from_secs(120));
    let observed = Observed {
        metrics: AgentMetrics::default(),
        health: &health,
        ready: health.starting("worker"),
    };
    let worker = Box::pin(run_worker(
        agent,
        schedr_agent::parse::ParseLimits::one_at_a_time(Duration::from_secs(1)),
        links,
        observed,
        stopped,
    ));
    let later = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = stop.send(1);
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(worker, later);
    })
    .await
    .expect("the worker stops");
}

#[tokio::test]
async fn a_role_needs_a_database_url() {
    assert!(matches!(
        connect_database(&config(), "master").await,
        Err(AppError::NoDatabase)
    ));
    let tmp = TempDir::new().unwrap();
    let mut config = config();
    config.database.url = Some(format!(
        "sqlite://{}",
        tmp.path().join("schedr.db").display()
    ));
    // Whatever its schema: the roles decide what to do with one not migrated.
    let db = connect_database(&config, "webserver").await.unwrap();
    assert_eq!(db.backend(), Backend::Sqlite);
}

#[tokio::test]
async fn a_webserver_waits_for_its_schema_to_be_migrated() {
    let tmp = TempDir::new().unwrap();
    let url = format!("sqlite://{}", tmp.path().join("schedr.db").display());
    let db = Database::connect(&url).await.unwrap();
    let waiting = tokio::spawn({
        let db = db.clone();
        async move { wait_for_schema(&db, ("webserver", "memory"), Duration::from_millis(10)).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !waiting.is_finished(),
        "a schema not migrated is waited for"
    );
    db.migrate().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .expect("done once migrated")
        .unwrap()
        .unwrap();
}

/// B236: an earlier schedr's schema is no migration away: the webserver stops, saying so.
#[tokio::test]
async fn a_webserver_stops_on_an_earlier_schedrs_schema() {
    let tmp = TempDir::new().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        tmp.path().join("schedr.db").display()
    );
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
    sqlx::raw_sql("UPDATE _sqlx_migrations SET checksum = x'00'")
        .execute(&pool)
        .await
        .unwrap();
    let waited = tokio::time::timeout(
        Duration::from_secs(5),
        wait_for_schema(&db, ("webserver", "memory"), Duration::from_millis(10)),
    )
    .await
    .expect("not waited for");
    let error = waited.unwrap_err().to_string();
    assert!(error.contains("needs a fresh database"), "{error}");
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

#[test]
fn the_master_url_has_the_scheme_of_the_tls_mode_and_a_host() {
    assert_eq!(
        master_host("https://schedr-master:8070", TlsMode::App).unwrap(),
        "schedr-master"
    );
    assert_eq!(
        master_host("http://user:pw@127.0.0.1:8070/", TlsMode::Mesh).unwrap(),
        "127.0.0.1"
    );
    assert_eq!(
        master_host("http://[::1]:8070", TlsMode::Mesh).unwrap(),
        "[::1]"
    );
    for (url, mode, why, example) in [
        (
            "schedr-master:8070",
            TlsMode::Mesh,
            "needs the http:// scheme",
            "http://schedr-master:8070",
        ),
        (
            "http://schedr-master:8070",
            TlsMode::App,
            "needs the https:// scheme with [tls] mode `app`",
            "https://schedr-master:8070",
        ),
        (
            "https://schedr-master:8070",
            TlsMode::Mesh,
            "needs the http:// scheme with [tls] mode `mesh`",
            "http://schedr-master:8070",
        ),
        ("http://", TlsMode::Mesh, "isn't a URL", "http://"),
        ("not a url", TlsMode::App, "isn't a URL", "https://"),
    ] {
        let error = master_host(url, mode).unwrap_err().to_string();
        assert!(
            error.starts_with(&format!("[worker] master_url `{url}` {why}: ")),
            "{error}"
        );
        assert!(error.contains(example), "{error}");
    }
}

#[test]
fn the_log_endpoint_is_the_log_address_or_the_host_name() {
    let mut config = config();
    let env = env(&[("HOSTNAME", "pod-1")]);
    assert_eq!(
        log_endpoint(&config, &env, true, 8081),
        "https://pod-1:8081"
    );
    assert_eq!(
        log_endpoint(&config, &BTreeMap::new(), false, 8081),
        "http://localhost:8081"
    );
    config.worker.log_address = Some("w-0.schedr-worker.etl.svc.cluster.local".to_owned());
    assert_eq!(
        log_endpoint(&config, &env, true, 9000),
        "https://w-0.schedr-worker.etl.svc.cluster.local:9000"
    );
    config.worker.log_address = Some("fd00::7".to_owned());
    assert_eq!(
        log_endpoint(&config, &env, false, 8081),
        "http://[fd00::7]:8081"
    );
}

#[test]
fn log_retention_comes_from_the_config() {
    let mut config = config();
    config.worker.log_max_size = Some(1 << 30);
    assert_eq!(
        log_retention(&config),
        LogRetention {
            max_age: Duration::from_hours(720),
            max_size: Some(1 << 30),
        }
    );
}

/// Decision 520: a worker's ID checked by its certificate needs `app` mode (mesh mode sees
/// none), and is checked by the master only when asked for.
#[test]
fn worker_identity_by_certificate_needs_app_mode() {
    let mut config = config();
    config.tls.mode = TlsMode::Mesh;
    assert!(role_tls(&config).unwrap().is_none());
    assert!(worker_identity(&config).is_none());
    config.tls.worker_identity = schedr_config::config::WorkerIdentity::Certificate;
    let error = role_tls(&config).unwrap_err().to_string();
    assert!(error.contains("needs [tls] mode = \"app\""), "{error}");
    assert!(worker_identity(&config).is_none());
    config.tls.mode = TlsMode::App;
    assert!(worker_identity(&config).is_some());
    config.tls.worker_identity = schedr_config::config::WorkerIdentity::Role;
    assert!(worker_identity(&config).is_none());
}

#[test]
fn app_mode_needs_the_three_files_and_mesh_mode_none() {
    let mut config = config();
    let error = role_tls(&config).unwrap_err().to_string();
    assert!(
        error.starts_with(
            "[tls] mode is `app` (the default), which needs [tls] ca (SCHEDR_CONFIG__TLS__CA); \
             or set [tls] mode = \"mesh\""
        ),
        "{error}"
    );
    let dir = TempDir::new().unwrap();
    let files = schedr_tls::testing::TestCa::new("ca").write(dir.path(), "w", &["schedr-worker"]);
    config.tls.ca = Some(files.ca.clone());
    config.tls.cert = Some(files.cert.clone());
    let error = role_tls(&config).unwrap_err().to_string();
    assert!(
        error.contains("needs [tls] key (SCHEDR_CONFIG__TLS__KEY)"),
        "{error}"
    );
    config.tls.key = Some(dir.path().join("missing.key"));
    let error = role_tls(&config).unwrap_err().to_string();
    assert!(error.starts_with("can't read [tls] key"), "{error}");
    config.tls.key = Some(files.key);
    assert!(role_tls(&config).unwrap().is_some());
    config.tls.reload_interval = Duration::ZERO;
    assert_eq!(
        role_tls(&config).unwrap_err().to_string(),
        "[tls] reload_interval must be longer than 0s (e.g. \"30s\")"
    );
    config.tls.mode = TlsMode::Mesh;
    assert!(role_tls(&config).unwrap().is_none());
}

#[tokio::test]
async fn the_roles_say_what_they_miss() {
    for error in [
        Box::pin(master(&config(), false)).await,
        webserver(&config()).await,
    ] {
        let error = error.unwrap_err().to_string();
        assert!(error.contains("needs [tls] ca"), "{error}");
    }
    let mut mesh = config();
    mesh.tls.mode = TlsMode::Mesh;
    assert!(matches!(
        Box::pin(master(&mesh, false)).await,
        Err(AppError::NoDatabase)
    ));
    assert!(matches!(webserver(&mesh).await, Err(AppError::NoDatabase)));
    let error = Box::pin(worker(&config(), &env(&[("HOME", "/h")])))
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("no master to connect to: set [worker] master_url"),
        "{error}"
    );
    let mut bad_url = config();
    bad_url.worker.master_url = Some("schedr-master:8070".to_owned());
    let error = Box::pin(worker(&bad_url, &env(&[("HOME", "/h")])))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("needs the https:// scheme"),
        "{error}"
    );
    let mut no_certificates = config();
    no_certificates.worker.master_url = Some("https://schedr-master:8070".to_owned());
    let error = Box::pin(worker(&no_certificates, &env(&[("HOME", "/h")])))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("needs [tls] ca"), "{error}");
}

#[tokio::test]
async fn until_completes_once_asked_to_stop() {
    let (stop, stopped) = watch::channel(0);
    let waiting = tokio::spawn(until(stopped));
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());
    stop.send(1).unwrap();
    tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn a_signal_stop_starts_unstopped() {
    // The signal itself is exercised by the integration tests (a real SIGTERM).
    assert_eq!(*stop_on_signal().borrow(), 0);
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

#[test]
fn an_open_api_is_warned_about_with_its_address() {
    assert_eq!(no_auth_warning(loopback(), "x"), None);
    let open = SocketAddr::from(([0, 0, 0, 0], 8080));
    let warning = no_auth_warning(open, "bind 127.0.0.1").unwrap();
    assert_eq!(
        warning,
        "the REST API signs no one in (auth mode `none`) and listens on 0.0.0.0:8080: keep it \
         behind an authenticating proxy or mesh, use the `proxy_header` or `basic` mode, or bind \
         127.0.0.1"
    );
}

#[test]
fn the_memory_watch_takes_the_configured_budget_or_shares_the_limit() {
    let mut config = config();
    let watch = memory_watch(&config, Some(4 << 30), WORKER_RESERVE);
    let limit: u64 = 4 << 30;
    assert_eq!(watch.budget, Some((limit - limit / 100 * 10) / 2));
    assert_eq!(watch.interval, Duration::from_secs(1));
    assert_eq!(memory_watch(&config, None, WORKER_RESERVE).budget, None);
    // Standalone keeps a quarter for its master and API; `memory_reserve` overrides either.
    let standalone = memory_watch(&config, Some(limit), STANDALONE_RESERVE);
    assert_eq!(standalone.budget, Some((limit - limit / 100 * 25) / 2));
    config.worker.memory_reserve = Some(MemoryReserve::Size(1 << 30));
    let reserved = memory_watch(&config, Some(limit), STANDALONE_RESERVE);
    assert_eq!(reserved.budget, Some((limit - (1 << 30)) / 2));
    config.worker.memory_reserve = Some(MemoryReserve::Percent(50));
    let half = memory_watch(&config, Some(limit), WORKER_RESERVE);
    assert_eq!(half.budget, Some((limit - limit / 100 * 50) / 2));
    config.worker.memory_reserve = None;
    config.worker.memory_budget = Some(100 << 20);
    config.timings.memory_check_interval = Duration::from_millis(200);
    let watch = memory_watch(&config, None, WORKER_RESERVE);
    assert_eq!(
        (watch.budget, watch.interval),
        (Some(100 << 20), Duration::from_millis(200))
    );
    assert_eq!(memory_text(&watch), "memory budget 100 MiB per task");
    assert_eq!(
        memory_text(&MemoryWatch::default()),
        "no memory limit found: task memory is measured, never limited"
    );
}

#[test]
fn a_tiny_budget_is_refused() {
    let mut config = config();
    config.worker.memory_budget = Some(1 << 10);
    let error = agent_settings(&config, &env(&[]), Path::new("/d"), WORKER_RESERVE)
        .unwrap_err()
        .to_string();
    assert_eq!(
        error,
        "[worker] memory_budget 1 KiB is too small for any task: give at least 16 MiB"
    );
}

#[test]
fn the_connection_test_timeout_must_be_one_the_api_accepts() {
    let mut config = config();
    config.webserver.connection_test_timeout = Duration::from_hours(1);
    check_timeouts(&config).unwrap();
    for refused in [
        Duration::ZERO,
        Duration::from_micros(500),
        Duration::from_hours(2),
    ] {
        config.webserver.connection_test_timeout = refused;
        let error = check_timeouts(&config).unwrap_err().to_string();
        assert!(
            error.starts_with("[webserver] connection_test_timeout"),
            "{error}"
        );
    }
}

#[test]
fn the_query_timeout_must_be_shorter_than_the_loop_stall_timeout() {
    let mut config = config();
    assert!(check_timeouts(&config).is_ok());
    config.timings.query_timeout = Duration::from_mins(3);
    assert_eq!(
        check_timeouts(&config).unwrap_err().to_string(),
        "query_timeout (180 s) must be at least 1 ms and shorter than loop_stall_timeout (120 s)"
    );
    config.timings.query_timeout = Duration::ZERO;
    assert!(check_timeouts(&config).is_err());
    config.timings.query_timeout = Duration::from_micros(500);
    assert!(check_timeouts(&config).is_err());
}

#[test]
fn the_lease_period_must_be_shorter_than_the_loop_stall_timeout() {
    let mut config = config();
    config.timings.lease_period = Duration::from_mins(2);
    assert_eq!(
        check_timeouts(&config).unwrap_err().to_string(),
        "the master's lease (120 s) must be at least three query_timeout (10 s) and shorter than \
         loop_stall_timeout (120 s)"
    );
    config.timings.lease_period = Duration::from_secs(30);
    assert!(check_timeouts(&config).is_ok());
}

#[test]
fn the_lease_period_must_fit_three_query_timeouts() {
    // A renewal, limited by the query limit, must fit a third of the period.
    let mut config = config();
    config.timings.lease_period = Duration::from_secs(29);
    assert!(check_timeouts(&config).is_err());
    config.timings.query_timeout = Duration::from_millis(300);
    config.timings.lease_period = Duration::from_millis(900);
    assert!(check_timeouts(&config).is_ok());
}

#[tokio::test]
async fn the_ops_port_is_bound_and_logged() {
    let mut config = config();
    config.ops.bind = std::net::IpAddr::from([127, 0, 0, 1]);
    config.ops.port = 0;
    let (stop, stopped) = watch::channel(0);
    let ops = crate::ops::Ops::new(
        prometheus_client::registry::Registry::default(),
        Health::new(Duration::from_secs(120)),
    );
    let (bound, serving) = start_ops(&config, "master", ops, &stopped).await.unwrap();
    assert_ne!(bound.port(), 0);
    stop.send(1).unwrap();
    // Its task ends with the stop: waited for, so the test always sees it end (B357).
    tokio::time::timeout(Duration::from_secs(10), serving)
        .await
        .expect("the ops port stops")
        .unwrap();
}

fn ui_config(deployments: &[(&str, &str)]) -> Config {
    let mut config = config();
    config.ui.deployments = deployments
        .iter()
        .map(|(name, url)| schedr_config::config::UiDeployment {
            name: (*name).to_owned(),
            url: (*url).to_owned(),
            token_file: None,
        })
        .collect();
    config
}

#[test]
fn the_uis_deployments_are_named_plainly_and_once() {
    let ok = ui_deployments(
        &ui_config(&[("etl", "http://etl:8080/"), ("ml_2", "http://ml:8080")]),
        None,
    )
    .unwrap();
    let names: Vec<&str> = ok.iter().map(|d| d.name.as_str()).collect();
    assert_eq!(names, ["etl", "ml_2"]);
    assert_eq!(ok[0].client.transport().server(), "http://etl:8080");
    for (deployments, says) in [
        (vec![], "list them in [ui] deployments"),
        (vec![("e/t", "http://x")], "`e/t` must be letters, digits"),
        (vec![("", "http://x")], "`` must be letters, digits"),
        (
            vec![("etl", "http://a"), ("etl", "http://b")],
            "`etl` is listed twice",
        ),
    ] {
        let error = ui_deployments(&ui_config(&deployments), None).unwrap_err();
        assert!(error.to_string().contains(says), "{error}");
    }
}

#[test]
fn the_docs_are_served_only_from_a_directory_that_exists() {
    let site = TempDir::new().unwrap();
    let mut config = config();
    config.ui.docs_dir = site.path().to_path_buf();
    assert_eq!(docs_dir(&config), Some(site.path().to_path_buf()));
    config.ui.docs_dir = site.path().join("missing");
    assert_eq!(docs_dir(&config), None);
    config.ui.docs_dir = PathBuf::new();
    assert_eq!(docs_dir(&config), None);
}

#[test]
fn the_ui_warns_about_itself_when_it_listens_beyond_loopback() {
    let open = SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), 8082);
    let warning = no_auth_warning_for("the web UI", open, "bind 127.0.0.1").unwrap();
    assert!(
        warning.starts_with("the web UI signs no one in (auth mode `none`)"),
        "{warning}"
    );
    assert_eq!(no_auth_warning_for("the web UI", loopback(), "x"), None);
}

#[test]
fn sign_in_modes_are_refused_where_they_would_be_unsafe() {
    use schedr_config::{AuthMode, AuthSection};
    let open = SocketAddr::from(([0, 0, 0, 0], 8080));
    let proxy = AuthSection {
        mode: AuthMode::ProxyHeader,
        ..AuthSection::default()
    };
    // Beyond loopback, a proxy's header could be forged by anyone reaching it around the proxy.
    let error = role_auth(
        "webserver",
        &proxy,
        open,
        None,
        schedr_api::auth::AuthTimings::default(),
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("could name any user"), "{error}");
    assert!(
        role_auth(
            "webserver",
            &proxy,
            loopback(),
            None,
            schedr_api::auth::AuthTimings::default()
        )
        .is_ok()
    );
    let trusted = AuthSection {
        allow_remote: true,
        ..proxy
    };
    assert!(
        role_auth(
            "webserver",
            &trusted,
            open,
            None,
            schedr_api::auth::AuthTimings::default()
        )
        .is_ok()
    );
    // Basic over plain HTTP beyond loopback: refused unless TLS is ended in front.
    let dir = TempDir::new().unwrap();
    let users = dir.path().join("users");
    std::fs::write(
        &users,
        format!("anna:{}\n", bcrypt::hash("secret", 4).unwrap()),
    )
    .unwrap();
    let basic = AuthSection {
        mode: AuthMode::Basic,
        users_file: Some(users),
        ..AuthSection::default()
    };
    let error = role_auth(
        "ui",
        &basic,
        open,
        None,
        schedr_api::auth::AuthTimings::default(),
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("[ui.auth] mode = \"basic\""), "{error}");
    assert!(error.contains("in the clear"), "{error}");
    let behind = AuthSection {
        behind_tls_proxy: true,
        ..basic
    };
    assert!(
        role_auth(
            "ui",
            &behind,
            open,
            None,
            schedr_api::auth::AuthTimings::default()
        )
        .is_ok()
    );
}

#[test]
fn the_uis_token_is_read_and_must_be_long_enough() {
    let dir = TempDir::new().unwrap();
    let token = dir.path().join("token");
    std::fs::write(&token, "short\n").unwrap();
    let section = schedr_config::AuthSection::default();
    let error = role_auth(
        "webserver",
        &section,
        loopback(),
        Some(&token),
        schedr_api::auth::AuthTimings::default(),
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("shorter than 16 characters"), "{error}");
    std::fs::write(&token, "0123456789abcdef0123\n").unwrap();
    assert!(
        role_auth(
            "webserver",
            &section,
            loopback(),
            Some(&token),
            schedr_api::auth::AuthTimings::default()
        )
        .is_ok()
    );
    let missing = dir.path().join("missing");
    let error = role_auth(
        "webserver",
        &section,
        loopback(),
        Some(&missing),
        schedr_api::auth::AuthTimings::default(),
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("ui_token_file"), "{error}");
}

#[test]
fn a_deployment_over_mtls_needs_the_uis_certificate() {
    let error = ui_deployments(&ui_config(&[("etl", "https://etl:8083")]), None)
        .unwrap_err()
        .to_string();
    assert!(error.contains("reached over mTLS"), "{error}");
    assert!(error.contains("[tls] ui_name"), "{error}");
}

#[tokio::test]
async fn standalones_pages_want_a_sign_in_and_its_api_no_other_sites_writes() {
    use schedr_config::{AuthMode, AuthSection};
    let dir = TempDir::new().unwrap();
    let users = dir.path().join("users");
    std::fs::write(
        &users,
        format!("anna:{}\n", bcrypt::hash("secret", 4).unwrap()),
    )
    .unwrap();
    let section = AuthSection {
        mode: AuthMode::Basic,
        users_file: Some(users),
        ..AuthSection::default()
    };
    let token = "0123456789abcdef0123";
    let token_file = dir.path().join("token");
    std::fs::write(&token_file, format!("{token}\n")).unwrap();
    let auth = schedr_api::auth::Auth::from_config(
        &section,
        Some(schedr_api::auth::read_ui_token(&token_file, schedr_api::auth::RECHECK).unwrap()),
        schedr_api::auth::AuthTimings::default(),
    )
    .unwrap();
    let listener = listen(loopback()).await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = watch::channel(0);
    let health = Health::new(Duration::from_secs(120));
    let api = tokio::spawn(async move {
        let health = Health::new(Duration::from_secs(120));
        serve_api(
            memory_db().await,
            (
                auth,
                ApiTimings::of(&Config::default()),
                webserver_node(serde_json::json!({})),
            ),
            (listener, None, None),
            None,
            Some(LocalUi {
                docs_dir: None,
                timings: schedr_ui::live::UiTimings::default(),
            }),
            Observed {
                metrics: ApiMetrics::default(),
                health: &health,
                ready: health.starting("webserver"),
            },
            stopped,
        )
        .await
    });
    drop(health);
    let http = reqwest::Client::new();
    // The UI's token opens the API, not the pages: they want the person's password.
    let page = http
        .get(format!("{base}/"))
        .header("x-schedr-ui-token", token)
        .send()
        .await
        .unwrap();
    assert_eq!(page.status(), reqwest::StatusCode::UNAUTHORIZED);
    let dags = http
        .get(format!("{base}/api/v1/dags"))
        .header("x-schedr-ui-token", token)
        .send()
        .await
        .unwrap();
    assert_eq!(dags.status(), reqwest::StatusCode::OK);
    // A form on another site, the browser attaching Anna's remembered credentials: refused.
    let drain = |site: &'static str| {
        http.post(format!("{base}/api/v1/workers/w1/drain"))
            .basic_auth("anna", Some("secret"))
            .header("sec-fetch-site", site)
            .send()
    };
    assert_eq!(
        drain("cross-site").await.unwrap().status(),
        reqwest::StatusCode::FORBIDDEN
    );
    assert_eq!(
        drain("same-origin").await.unwrap().status(),
        reqwest::StatusCode::ACCEPTED
    );
    let _ = stop.send(1);
    api.await.unwrap().unwrap();
}

#[tokio::test]
async fn migrate_fails_when_the_switch_cant_be_applied_to_an_up_to_date_schema() {
    let tmp = TempDir::new().unwrap();
    let url = format!("sqlite://{}", tmp.path().join("schedr.db").display());
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    // The switch's row gone: applying it fails.
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("a SQLite file")
    };
    sqlx::query("DELETE FROM changes_switch")
        .execute(pool)
        .await
        .unwrap();
    let (_stop, stopped) = watch::channel(0);
    let period = Duration::from_secs(30);
    let leading = lead(
        &db,
        &url,
        (period, true, false),
        (stopped, SCHEMA_RETRY),
        ("master", new_master_id()),
    )
    .await
    .unwrap()
    .expect("not stopped");
    assert!(
        leading.await.is_err(),
        "a master led on a switch not applied"
    );
    // The lease was given back: another takes it at once.
    let other = tokio::time::timeout(
        Duration::from_secs(5),
        take_lease(db.clone(), period, "master", new_master_id()),
    )
    .await
    .expect("the lease was released");
    other.release().await;
}

#[tokio::test]
async fn a_failed_migration_gives_the_lease_back() {
    let tmp = TempDir::new().unwrap();
    let url = format!("sqlite://{}", tmp.path().join("schedr.db").display());
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    // The switch's row gone: `schedr db migrate` fails applying it.
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("a SQLite file")
    };
    sqlx::query("DELETE FROM changes_switch")
        .execute(pool)
        .await
        .unwrap();
    let period = Duration::from_secs(30);
    let migrated = migrate_leased(&url, Duration::from_secs(5), (period, false), false).await;
    assert!(migrated.is_err());
    // Given back: taken at once, not after the period.
    let taken = Leadership::try_take(db, "master".to_owned(), period)
        .await
        .unwrap();
    assert!(taken.is_some(), "the lease stayed held");
}

#[tokio::test]
async fn in_mesh_mode_the_ui_port_takes_the_uis_name_and_the_api_port_doesnt() {
    let listener = listen(loopback()).await.unwrap();
    let ui_listener = listen(loopback()).await.unwrap();
    let api = format!("http://{}", listener.local_addr().unwrap());
    let ui = format!("http://{}", ui_listener.local_addr().unwrap());
    let (stop, stopped) = watch::channel(0);
    let served = tokio::spawn(async move {
        let health = Health::new(Duration::from_secs(120));
        serve_api(
            memory_db().await,
            (
                schedr_api::auth::Auth::default(),
                ApiTimings::of(&Config::default()),
                webserver_node(serde_json::json!({})),
            ),
            (listener, Some(ui_listener), None),
            None,
            None,
            Observed {
                metrics: ApiMetrics::default(),
                health: &health,
                ready: health.starting("webserver"),
            },
            stopped,
        )
        .await
    });
    let http = reqwest::Client::new();
    let drain = async |base: &str| -> serde_json::Value {
        http.post(format!("{base}/api/v1/workers/w1/drain"))
            .header("x-schedr-user", "anna")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    };
    // Plain HTTP on the UI port (the mesh's policy admits only `schedr ui` there): proven.
    assert_eq!(drain(&ui).await["requested_by"], "anna");
    // The API's port: anyone's claim ignored.
    assert_eq!(drain(&api).await["requested_by"], "anonymous");
    let _ = stop.send(1);
    served.await.unwrap().unwrap();
}

#[test]
fn ui_port_in_mesh_is_refused_in_app_mode() {
    let mut config = config();
    config.tls.mode = TlsMode::App;
    config.webserver.ui_port_in_mesh = true;
    let error = check_ui_port(&config).unwrap_err().to_string();
    assert!(
        error.contains("ui_port_in_mesh is for [tls] mode = \"mesh\""),
        "{error}"
    );
    config.tls.mode = TlsMode::Mesh;
    assert!(check_ui_port(&config).is_ok());
}

#[tokio::test]
async fn an_open_event_stream_doesnt_keep_the_api_from_stopping() {
    let listener = listen(loopback()).await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = watch::channel(0);
    let served = tokio::spawn(async move {
        let health = Health::new(Duration::from_secs(120));
        serve_api(
            memory_db().await,
            (
                schedr_api::auth::Auth::default(),
                ApiTimings::of(&Config::default()),
                webserver_node(serde_json::json!({})),
            ),
            (listener, None, None),
            None,
            Some(LocalUi {
                docs_dir: None,
                timings: schedr_ui::live::UiTimings::default(),
            }),
            Observed {
                metrics: ApiMetrics::default(),
                health: &health,
                ready: health.starting("webserver"),
            },
            stopped,
        )
        .await
    });
    // A page's stream, open (as a browser tab keeps it).
    let stream = reqwest::get(format!("{base}/api/v1/changes"))
        .await
        .unwrap();
    assert_eq!(stream.status(), reqwest::StatusCode::OK);
    let _ = stop.send(1);
    tokio::time::timeout(REQUESTS_GRACE + Duration::from_secs(5), served)
        .await
        .expect("stopped although a stream was open")
        .unwrap()
        .unwrap();
    drop(stream);
}

#[test]
fn the_fixed_timings_defaults_are_each_crates_own() {
    let config = Config::default();
    assert_eq!(
        worker_timeouts(&config),
        schedr_agent::attempt::WorkerTimeouts::default()
    );
    assert_eq!(
        master_settings(&config).timings,
        schedr_master::core::MasterTimings::default()
    );
    assert_eq!(
        ui_timings(&config.timings, &config.limits),
        schedr_ui::live::UiTimings::default()
    );
    assert_eq!(
        auth_timings(&config.timings, &config.limits),
        schedr_api::auth::AuthTimings::default()
    );
    let api = ApiTimings::of(&config);
    assert_eq!(api.events, schedr_api::events::EventTimings::default());
    assert_eq!(api.requests_grace, REQUESTS_GRACE);
    assert_eq!(api.accept_retry, schedr_tls::incoming::ACCEPT_RETRY);
    assert_eq!(config.timings.schema_retry, SCHEMA_RETRY);
    assert_eq!(config.timings.node_heartbeat, crate::node::MASTER_HEARTBEAT);
}

#[test]
fn a_hidden_timing_reaches_what_uses_it() {
    let mut config = Config::default();
    let timings = &mut config.timings;
    timings.fork_backoff_max = Duration::from_secs(1001);
    timings.orphan_kill_wait = Duration::from_secs(1002);
    timings.worker_alive_interval = Duration::from_secs(1003);
    timings.master_alive_interval = Duration::from_secs(1004);
    timings.parse_retry_max = Duration::from_secs(1005);
    timings.ui_coalesce = Duration::from_secs(1006);
    timings.auth_remembered = Duration::from_secs(1007);
    timings.events_keep_alive = Duration::from_secs(1008);
    let worker = worker_timeouts(&config);
    assert_eq!(worker.fork_backoff.max, Duration::from_secs(1001));
    assert_eq!(worker.orphan.kill_wait, Duration::from_secs(1002));
    assert_eq!(worker.alive, Duration::from_secs(1003));
    let master = master_settings(&config).timings;
    assert_eq!(master.alive, Duration::from_secs(1004));
    assert_eq!(master.parse_retry_max, Duration::from_secs(1005));
    assert_eq!(
        ui_timings(&config.timings, &config.limits).coalesce,
        Duration::from_secs(1006)
    );
    assert_eq!(
        auth_timings(&config.timings, &config.limits).remembered,
        Duration::from_secs(1007)
    );
    assert_eq!(
        ApiTimings::of(&config).events.keep_alive,
        Duration::from_secs(1008)
    );
}

#[test]
fn a_webhook_header_s_variable_must_be_set_and_its_body_valid() {
    let mut config = config();
    config.notifications.channels.insert(
        "ops".to_owned(),
        schedr_config::config::ChannelConfig {
            kind: schedr_config::config::ChannelKind::Webhook,
            url: Some("https://hooks.example.com/x".to_owned()),
            headers_env: BTreeMap::from([("Authorization".to_owned(), "OPS_TOKEN".to_owned())]),
            body: Some(serde_json::json!({"text": "{dag} {event}"})),
            to: Vec::new(),
        },
    );
    let missing = master_outbox(&config, &BTreeMap::new()).unwrap_err();
    assert!(
        missing.to_string().contains("OPS_TOKEN, which isn't set"),
        "{missing}"
    );
    let env = BTreeMap::from([("OPS_TOKEN".to_owned(), "Bearer t".to_owned())]);
    let outbox = master_outbox(&config, &env).unwrap();
    assert_eq!(
        outbox.settings.servers["ops"].headers,
        vec![("Authorization".to_owned(), "Bearer t".to_owned())]
    );
    config.notifications.channels.get_mut("ops").unwrap().body =
        Some(serde_json::json!({"text": "{dgа}"}));
    let bad = master_outbox(&config, &env).unwrap_err();
    assert!(
        bad.to_string()
            .contains("[notifications.channels.ops] body: ")
            && bad.to_string().contains("unknown placeholder"),
        "{bad}"
    );
}

#[test]
fn an_unreadable_ca_file_stops_the_master() {
    let mut config = config();
    config.notifications.ca_file = Some("/nonexistent/ca.pem".into());
    let error = master_outbox(&config, &BTreeMap::new()).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("[notifications] ca_file: can't read `/nonexistent/ca.pem`"),
        "{error}"
    );
}

/// What `f` logs at `warn`, as text.
fn warnings_of(f: impl FnOnce()) -> String {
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
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, f);
    let logged = buffer.0.lock().unwrap().clone();
    String::from_utf8(logged).unwrap()
}

/// D476, and Grok's M5.1b2 review: a worker or standalone without DAG or script roots warns;
/// building agent settings alone doesn't, as `dags check` and `dags test` do that (a fork
/// server's) for a path that isn't among the roots.
#[test]
fn only_a_worker_without_dag_directories_warns() {
    let mut config = config();
    let settings = warnings_of(|| {
        agent_settings(&config, &env(&[]), Path::new("/d"), WORKER_RESERVE).unwrap();
    });
    assert_eq!(settings, "");
    let warned = warnings_of(|| assert!(warn_without_dag_roots(&config, false)));
    assert!(warned.contains("no DAG directories"), "{warned}");
    assert!(
        !warned.contains("--dag-path"),
        "a worker has no such option: {warned}"
    );
    let standalone = warnings_of(|| assert!(warn_without_dag_roots(&config, true)));
    assert!(
        standalone.contains("`--dag-path .` in their folder"),
        "{standalone}"
    );
    config.script_roots = vec![schedr_config::roots::Root {
        name: "jobs".to_owned(),
        path: PathBuf::from("/jobs"),
        only: None,
    }];
    let silent = warnings_of(|| assert!(!warn_without_dag_roots(&config, true)));
    assert_eq!(silent, "");
}

/// Decision 493: the hidden settings' defaults are the constants they replaced, so a deployment
/// setting none of them runs as before.
#[test]
fn the_hidden_settings_defaults_are_the_constants_they_replaced() {
    let config = schedr_config::load(None, &BTreeMap::new(), &[]).unwrap();
    let master = master_settings(&config);
    let defaults = schedr_master::core::Settings::default();
    assert_eq!(master.rounds, schedr_master::core::RoundLimits::default());
    assert_eq!(
        (
            master.for_future_tolerance,
            master.code_retry_delay,
            master.failed_group_messages_per_turn,
            master.worker_stream_buffer,
        ),
        (
            defaults.for_future_tolerance,
            defaults.code_retry_delay,
            defaults.failed_group_messages_per_turn,
            defaults.worker_stream_buffer,
        )
    );
    assert_eq!(
        master.samples,
        schedr_master::samples::SampleSettings::default()
    );
    let api = ApiTimings::of(&config);
    assert_eq!(api.limits, schedr_api::state::ApiLimits::default());
    assert_eq!(api.cache, schedr_api::series::cache::CacheLimits::default());
    assert_eq!(api.command_wait, schedr_client::WAIT_TIMEOUT);
    assert_eq!(
        (api.events.backlog, api.events.changes_rows),
        (
            schedr_api::events::EventTimings::default().backlog,
            schedr_db::changes::POLL_ROWS
        )
    );
    assert_eq!(
        worker_timeouts(&config),
        schedr_agent::attempt::WorkerTimeouts::default()
    );
    assert_eq!(client_timeouts(&config), schedr_client::Timeouts::default());
    assert_eq!(
        ui_timings(&config.timings, &config.limits),
        schedr_ui::live::UiTimings::default()
    );
    assert_eq!(
        auth_timings(&config.timings, &config.limits),
        schedr_api::auth::AuthTimings::default()
    );
    assert_eq!(
        master_outbox(&config, &BTreeMap::new()).unwrap().per_pass,
        schedr_master::notifications::sender::BATCH
    );
    assert_eq!(
        (
            config.timings.node_row_kept,
            config.timings.dags_test_run_timeout,
            config.limits.tls_handshakes_at_once,
            config.limits.dag_versions_cached,
        ),
        (
            schedr_db::nodes::MASTER_ROW_KEPT.unsigned_abs(),
            crate::local::TEST_RUN_TIMEOUT,
            schedr_tls::incoming::MAX_HANDSHAKES,
            4096,
        )
    );
}

/// Decision 493: each hidden setting reaches what the roles are built from.
#[test]
#[expect(clippy::too_many_lines, reason = "a check for each role's settings")]
fn the_hidden_settings_reach_the_roles() {
    let vars = [
        ("SCHEDR_HIDDEN__MASTER__ASSIGNMENTS_PER_ROUND", "11"),
        ("SCHEDR_HIDDEN__CLIENT__STREAM_IDLE", "91s"),
        ("SCHEDR_HIDDEN__WORKER__REGISTER_TIMEOUT", "92s"),
        ("SCHEDR_HIDDEN__WORKER__UNANSWERED_TIMEOUT", "93s"),
        ("SCHEDR_HIDDEN__MASTER__EXPIRIES_PER_ROUND", "12"),
        ("SCHEDR_HIDDEN__MASTER__WAITING_REASONS_PER_ROUND", "13"),
        ("SCHEDR_HIDDEN__MASTER__PENDING_REASONS_PER_ROUND", "14"),
        ("SCHEDR_HIDDEN__MASTER__COMMANDS_PER_ROUND", "15"),
        ("SCHEDR_HIDDEN__MASTER__SCHEDULED_RUNS_PER_ROUND", "16"),
        ("SCHEDR_HIDDEN__MASTER__STARTED_INSTANCES_PER_ROUND", "17"),
        ("SCHEDR_HIDDEN__MASTER__RETRIES_PER_ROUND", "18"),
        ("SCHEDR_HIDDEN__MASTER__RUNS_PER_PLANNING_PASS", "19"),
        ("SCHEDR_HIDDEN__MASTER__RUN_OF_RUNS_PER_PASS", "20"),
        (
            "SCHEDR_HIDDEN__MASTER__FAILED_GROUP_MESSAGES_PER_TURN",
            "21",
        ),
        ("SCHEDR_HIDDEN__MASTER__WORKER_STREAM_BUFFER", "22"),
        ("SCHEDR_HIDDEN__MASTER__NOTIFICATIONS_PER_PASS", "23"),
        ("SCHEDR_HIDDEN__MASTER__FOR_FUTURE_TOLERANCE", "24s"),
        ("SCHEDR_HIDDEN__MASTER__CODE_RETRY_DELAY", "25s"),
        ("SCHEDR_HIDDEN__MASTER__SAMPLE_ROLLUP_GRACE", "26s"),
        ("SCHEDR_HIDDEN__MASTER__NODE_HEARTBEAT", "27s"),
        ("SCHEDR_HIDDEN__WEBSERVER__METRICS_FINAL_AFTER", "28m"),
        ("SCHEDR_HIDDEN__WEBSERVER__METRICS_CACHE_KEYS", "29"),
        ("SCHEDR_HIDDEN__WEBSERVER__METRICS_CACHE_BUCKETS", "30"),
        ("SCHEDR_HIDDEN__WEBSERVER__MEMORY_PEAKS_WINDOW", "31h"),
        ("SCHEDR_HIDDEN__WEBSERVER__MEMORY_PEAKS_RUNS", "32"),
        ("SCHEDR_HIDDEN__EVENTS__FUTURE_TOLERANCE", "33s"),
        ("SCHEDR_HIDDEN__WEBSERVER__EVENTS_BACKLOG", "34"),
        ("SCHEDR_HIDDEN__WEBSERVER__AUTH_REMEMBERED_MAX", "35"),
        ("SCHEDR_HIDDEN__DATABASE__CHANGES_POLL_ROWS", "36"),
        ("SCHEDR_HIDDEN__UI__EVENTS_BACKLOG", "37"),
        ("SCHEDR_HIDDEN__CLIENT__CONNECT_TIMEOUT", "38s"),
        ("SCHEDR_HIDDEN__CLIENT__REQUEST_TIMEOUT", "39s"),
        ("SCHEDR_HIDDEN__CLIENT__COMMAND_WAIT", "40s"),
        ("SCHEDR_HIDDEN__WORKER__RESULTS_PER_JOURNAL_GROUP", "41"),
        ("SCHEDR_HIDDEN__WORKER__STARTS_PER_JOURNAL_GROUP", "42"),
        ("SCHEDR_HIDDEN__WORKER__RESULT_RESENDS", "43"),
        ("SCHEDR_HIDDEN__WORKER__RESULT_RESEND_GAP_MAX", "44"),
        ("SCHEDR_HIDDEN__WORKER__UNACKED_MESSAGES_KEPT", "45"),
        ("SCHEDR_HIDDEN__WORKER__UNSENT_CONNECTION_ANSWERS", "46"),
        ("SCHEDR_HIDDEN__WORKER__TASK_CONNECTIONS_OPEN", "47"),
        ("SCHEDR_HIDDEN__WORKER__WATCHER_LOG_BACKLOG", "48"),
        ("SCHEDR_HIDDEN__WORKER__EXTENSION_REPORTS_PER_SECOND", "50"),
        ("SCHEDR_HIDDEN__WORKER__EXTENSION_REPORTS_AT_ONCE", "51"),
        ("SCHEDR_HIDDEN__WORKER__EXTENSION_EVENTS_PENDING", "52"),
        ("SCHEDR_HIDDEN__MASTER__EXTENSION_EVENTS_KEPT", "53"),
        ("SCHEDR_HIDDEN__MASTER__TRIGGER_RUNS_KEPT", "54"),
        ("SCHEDR_HIDDEN__MASTER__SAMPLE_INTERVAL", "49s"),
    ];
    let env: BTreeMap<String, String> = vars
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect();
    let config = schedr_config::load(None, &env, &[]).unwrap();
    let master = master_settings(&config);
    let r = master.rounds;
    assert_eq!(
        (
            [
                r.assignments,
                r.expiries,
                r.waiting_reasons,
                r.pending_reasons
            ],
            [
                r.scheduled_runs,
                r.started_instances,
                r.retries,
                r.planning_pass_runs
            ],
            (r.commands, r.run_of_runs),
        ),
        ([11, 12, 13, 14], [16, 17, 18, 19], (15, 20))
    );
    assert_eq!(
        (
            master.failed_group_messages_per_turn,
            master.worker_stream_buffer
        ),
        (21, 22)
    );
    assert_eq!(
        master_outbox(&config, &BTreeMap::new()).unwrap().per_pass,
        23
    );
    assert_eq!(master.trigger_runs_kept, 54);
    let secs = Duration::from_secs;
    assert_eq!(
        (master.for_future_tolerance, master.code_retry_delay),
        (secs(24), secs(25))
    );
    assert_eq!(
        (master.samples.rollup_grace, master.samples.node_heartbeat),
        (secs(26), secs(27))
    );
    let api = ApiTimings::of(&config);
    let signed = |s: i64| jiff::SignedDuration::from_secs(s);
    assert_eq!(
        api.cache,
        schedr_api::series::cache::CacheLimits {
            final_after: signed(28 * 60),
            keys: 29,
            buckets: 30,
        }
    );
    assert_eq!(
        api.limits,
        schedr_api::state::ApiLimits {
            memory_peaks_window: signed(31 * 3600),
            memory_peaks_runs: 32,
            event_future_tolerance: signed(33),
            masters_heard_within: signed(3 * 27),
            sampled_within: signed(3 * 49),
        }
    );
    assert_eq!((api.events.backlog, api.events.changes_rows), (34, 36));
    assert_eq!(
        auth_timings(&config.timings, &config.limits).remembered_max,
        35
    );
    assert_eq!(ui_timings(&config.timings, &config.limits).backlog, 37);
    assert_eq!(
        client_timeouts(&config),
        schedr_client::Timeouts {
            connect: secs(38),
            request: secs(39),
            command_wait: secs(40),
            stream_idle: secs(91),
        }
    );
    assert_eq!(api.command_wait, secs(40));
    let w = worker_timeouts(&config);
    assert_eq!(
        (
            [w.results_per_journal_group, w.starts_per_journal_group],
            [w.result_resends, w.result_resend_gap_max],
            [w.unacked_messages_kept, w.unsent_connection_answers],
            [w.task_connections_open, w.watcher_log_backlog],
        ),
        ([41, 42], [43, 44], [45, 46], [47, 48])
    );
    assert_eq!(
        [
            w.extension_reports_per_second,
            w.extension_reports_at_once,
            w.extension_events_pending
        ],
        [50, 51, 52]
    );
    assert_eq!(master.samples.events_kept, 53);
    assert_eq!((w.register, w.unanswered), (secs(92), secs(93)));
}

/// The review of M5.1q: a shutdown ends the wait for the database even while a try hangs
/// (a schema read on a connection gone quiet), and one asked for before starts no try.
#[tokio::test(start_paused = true)]
async fn a_shutdown_ends_the_wait_for_the_database_even_mid_try() {
    let (stop, stopped) = watch::channel(0_u32);
    let hanging = tokio::spawn(once_reached(
        ("master", "sqlite::memory:"),
        Duration::from_secs(5),
        stopped.clone(),
        std::future::pending::<Result<(), AppError>>,
    ));
    tokio::time::sleep(Duration::from_secs(1)).await;
    stop.send_replace(1);
    let ended = tokio::time::timeout(Duration::from_secs(1), hanging)
        .await
        .expect("the hanging try was cut by the shutdown")
        .unwrap();
    assert!(matches!(ended, Ok(None)), "{ended:?}");
    let tried = std::sync::atomic::AtomicBool::new(false);
    let ended = once_reached(
        ("master", "sqlite::memory:"),
        Duration::from_secs(5),
        stopped,
        || {
            tried.store(true, std::sync::atomic::Ordering::Relaxed);
            async { Ok::<_, AppError>(()) }
        },
    )
    .await;
    assert!(matches!(ended, Ok(None)), "{ended:?}");
    assert!(
        !tried.load(std::sync::atomic::Ordering::Relaxed),
        "a try after the shutdown"
    );
}

/// The review of M5.1q: a schema read failing for a reason that won't pass (here a migrations
/// table that isn't schedr's) stops the webserver, as a wrong setting does at connecting.
#[tokio::test]
async fn a_webserver_stops_on_a_schema_read_that_wont_work() {
    let tmp = TempDir::new().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        tmp.path().join("schedr.db").display()
    );
    let db = Database::connect(&url).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
    sqlx::raw_sql("CREATE TABLE _sqlx_migrations (other TEXT)")
        .execute(&pool)
        .await
        .unwrap();
    let waited = tokio::time::timeout(
        Duration::from_secs(5),
        wait_for_schema(&db, ("webserver", "memory"), Duration::from_millis(10)),
    )
    .await
    .expect("stopped, not waiting");
    assert!(matches!(waited, Err(AppError::Db(_))), "{waited:?}");
}

#[test]
fn a_worker_connects_for_the_db_storage_only_when_it_asks_for_it() {
    // Decision 511: the opt-in, as the local setups give it through the environment.
    let load = |pairs: &[(&str, &str)]| {
        schedr_config::loader::load(None, &env(pairs), &[])
            .unwrap()
            .secret_storage
    };
    assert!(!wants_db_storage(&load(&[])));
    assert!(wants_db_storage(&load(&[(
        "SCHEDR_CONFIG__SECRET_STORAGE__DB__TYPE",
        "db"
    )])));
    assert!(wants_db_storage(&load(&[(
        "SCHEDR_CONFIG__SECRET_STORAGE__MINE__TYPE",
        "db"
    )])));
}

/// M5.2i9 (DN29, agy's review): extensions' services hold `service_memory` all the time: it
/// comes off what the slots split and off what one task may ask for.
#[test]
fn services_memory_comes_off_the_budget_and_the_ceiling() {
    let mut config = config();
    let limit: u64 = 1 << 30;
    let plain = memory_watch(&config, Some(limit), WORKER_RESERVE);
    let mut plugin: schedr_config::config::ExtensionPlugin =
        serde_json::from_value(serde_json::json!({
            "command": ["/opt/x"], "versions": ["1.0"], "service": ["/opt/x", "--service"]
        }))
        .unwrap();
    plugin.service_memory = 256 << 20;
    config
        .extensions
        .plugins
        .insert("a".to_owned(), plugin.clone());
    config.extensions.plugins.insert("b".to_owned(), plugin);
    assert_eq!(services_memory(&config), 512 << 20);
    let watch = memory_watch(&config, Some(limit), WORKER_RESERVE);
    let room = limit - limit / 100 * 10 - (512 << 20);
    assert_eq!(watch.ceiling, Some(room));
    assert_eq!(watch.budget, Some(room / 2));
    assert_eq!(plain.ceiling, Some(limit - limit / 100 * 10));
}

/// M5.2i9 (decision 518): a configured extension with a service gets its spec: its keys, its
/// versions and declarations, the worker's allow-listed environment, and a private folder of its
/// own under the data directory; one without a service gets none.
#[test]
fn an_extensions_service_is_specified_from_its_config() {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir().unwrap();
    let mut config = config();
    let with: schedr_config::config::ExtensionPlugin = serde_json::from_value(serde_json::json!({
        "command": ["/opt/x"], "versions": ["1.0"], "service": ["/opt/x", "--service"],
        "service_secrets": [{"path": "x/api", "key": "token"}],
        "metrics": [{"name": "jobs", "kind": "counter", "help": "Jobs"}]
    }))
    .unwrap();
    let without: schedr_config::config::ExtensionPlugin =
        serde_json::from_value(serde_json::json!({"command": ["/opt/y"], "versions": ["1.0"]}))
            .unwrap();
    config.extensions.plugins.insert("x".to_owned(), with);
    config.extensions.plugins.insert("y".to_owned(), without);
    let agent = agent_settings(
        &config,
        &env(&[("HOME", "/home/w"), ("SECRET_THING", "no")]),
        dir.path(),
        WORKER_RESERVE,
    )
    .unwrap();
    let specs = service_specs(&agent);
    assert_eq!(specs.len(), 1, "only the extension with a service");
    let spec = &specs[0];
    assert_eq!(spec.extension, "x");
    assert_eq!(spec.config.command, ["/opt/x", "--service"]);
    assert_eq!(spec.config.secrets.len(), 1);
    assert_eq!(spec.declarations.metrics.len(), 1);
    assert!(spec.versions.contains("1.0"));
    assert!(!spec.env.contains_key("SECRET_THING"), "{:?}", spec.env);
    assert!(spec.working_dir.starts_with(dir.path().join("services")));
    let mode = std::fs::metadata(&spec.working_dir)
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o700);
}

/// Decision 532: a task finds this worker's own `schedr-ctx` and `schedr` first on its `PATH`,
/// its other variables as they were; a worker started with no `PATH` gives its folder alone.
#[test]
fn tasks_get_the_workers_folder_first_on_their_path() {
    let own = std::env::current_exe()
        .unwrap()
        .parent()
        .unwrap()
        .display()
        .to_string();
    let env = BTreeMap::from([
        ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
        ("HOME".to_owned(), "/home/w".to_owned()),
    ]);
    let tasks = super::tasks_agent_env(&env);
    assert_eq!(tasks["PATH"], format!("{own}:/usr/bin:/bin"));
    assert_eq!(tasks["HOME"], "/home/w");
    let bare = super::tasks_agent_env(&BTreeMap::new());
    assert_eq!(
        bare["PATH"],
        format!("{own}:/usr/bin:/bin"),
        "the system's default kept"
    );
}

/// Decision note 58: the mailbox port serves the outbox and inbox to `schedr-postman` alone,
/// proven by its token where there is no mTLS (standalone, a mesh without
/// `mailbox_port_in_mesh`), or by the mesh's policy; the API's port has no mailbox.
#[tokio::test]
async fn the_mailbox_port_takes_the_postmans_token_or_the_mesh_and_nothing_else() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("postman-token");
    std::fs::write(&path, "a-postman-token-long-enough\n").unwrap();
    let token = schedr_api::auth::read_postman_token(&path, Duration::from_secs(5)).unwrap();
    let serve = async |proof: MailboxProof| {
        let listener = listen(loopback()).await.unwrap();
        let mailbox = listen(loopback()).await.unwrap();
        let api = format!("http://{}", listener.local_addr().unwrap());
        let mailbox_url = format!("http://{}", mailbox.local_addr().unwrap());
        let (stop, stopped) = watch::channel(0);
        let served = tokio::spawn(async move {
            let health = Health::new(Duration::from_secs(120));
            serve_api(
                memory_db().await,
                (
                    schedr_api::auth::Auth::default(),
                    ApiTimings::of(&Config::default()),
                    webserver_node(serde_json::json!({})),
                ),
                (
                    listener,
                    None,
                    Some(Mailbox {
                        listener: mailbox,
                        proof,
                    }),
                ),
                None,
                None,
                Observed {
                    metrics: ApiMetrics::default(),
                    health: &health,
                    ready: health.starting("webserver"),
                },
                stopped,
            )
            .await
        });
        (api, mailbox_url, stop, served)
    };
    let http = reqwest::Client::new();
    let status = async |url: String, token: Option<&str>| {
        let mut request = http.get(url);
        if let Some(token) = token {
            request = request.header("x-schedr-postman-token", token);
        }
        request.send().await.unwrap().status().as_u16()
    };
    let (api, mailbox, stop, served) = serve(MailboxProof::Token(token)).await;
    assert_eq!(
        status(
            format!("{mailbox}/outbox?postman=p1&copy=00000000-0000-4000-8000-00000000000a&version=1.4.0"),
            Some("a-postman-token-long-enough")
        )
        .await,
        200
    );
    assert_eq!(status(format!("{mailbox}/outbox?postman=p1&copy=00000000-0000-4000-8000-00000000000a&version=1.4.0"), None).await, 403);
    assert_eq!(
        status(
            format!("{mailbox}/outbox?postman=p1&copy=00000000-0000-4000-8000-00000000000a&version=1.4.0"),
            Some("another-token-of-a-length")
        )
        .await,
        403
    );
    // The mailbox's routes aren't the API port's, even with the token.
    assert_eq!(
        status(format!("{api}/outbox"), Some("a-postman-token-long-enough")).await,
        404
    );
    let _ = stop.send(1);
    served.await.unwrap().unwrap();
    // In a mesh with `mailbox_port_in_mesh`: plain HTTP, every request the postman's.
    let (_, mailbox, stop, served) = serve(MailboxProof::Mesh).await;
    assert_eq!(status(format!("{mailbox}/outbox?postman=p1&copy=00000000-0000-4000-8000-00000000000a&version=1.4.0"), None).await, 200);
    let _ = stop.send(1);
    served.await.unwrap().unwrap();
}

#[test]
fn the_mailbox_port_in_the_mesh_is_refused_in_app_mode() {
    let mut config = Config::default();
    config.webserver.mailbox_port_in_mesh = true;
    let error = check_mailbox_port(&config).unwrap_err().to_string();
    assert!(
        error.contains("[webserver] mailbox_port_in_mesh is for [tls] mode = \"mesh\""),
        "{error}"
    );
    config.tls.mode = TlsMode::Mesh;
    assert!(check_mailbox_port(&config).is_ok());
    // agy's review of M5.4b: one proof for the port; with both, the token would be ignored.
    config.webserver.mailbox_token_file = Some("/run/secrets/postman-token".into());
    let error = check_mailbox_port(&config).unwrap_err().to_string();
    assert!(
        error.contains("set one (the mesh's policy, or the token)"),
        "{error}"
    );
    // agy's second review: in app mode the certificate proves the postman; a token is refused.
    config.webserver.mailbox_port_in_mesh = false;
    config.tls.mode = TlsMode::App;
    let error = check_mailbox_port(&config).unwrap_err().to_string();
    assert!(
        error.contains("[webserver] mailbox_token_file is for [tls] mode = \"mesh\""),
        "{error}"
    );
    config.tls.mode = TlsMode::Mesh;
    assert!(check_mailbox_port(&config).is_ok());
}

#[test]
fn a_uis_urls_hold_no_credentials() {
    // Grok's security review of M5.4h: a token as a URL's user, password or query sat in the
    // configuration and went out with every request. A path stays (a gateway's prefix).
    let ok = ui_deployments(&ui_config(&[("etl", "http://gw:80/service/etl")]), None);
    assert!(ok.is_ok(), "a path prefix: {:?}", ok.err());
    for url in [
        "http://reader:secret@etl:8080",
        "http://etl:8080/?token=secret",
        "http://etl:8080/#secret",
        "ftp://etl:8080",
    ] {
        let error = ui_deployments(&ui_config(&[("etl", url)]), None).unwrap_err();
        assert!(
            error.to_string().contains("its token goes in token_file"),
            "{url}: {error}"
        );
        let mut config = config();
        config.ui.postmen = vec![schedr_config::config::UiPostman {
            name: "acme".to_owned(),
            url: url.to_owned(),
            token_file: None,
        }];
        let error = ui_postmen(&config, None).err().unwrap();
        assert!(
            error.to_string().contains("its token goes in token_file"),
            "{url}: {error}"
        );
    }
}
