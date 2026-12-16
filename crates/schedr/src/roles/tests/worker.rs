//! Tests of the worker role.

use pretty_assertions::assert_eq;

use super::*;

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
