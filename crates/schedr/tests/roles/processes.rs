//! Separate processes: their databases, a restart on a kept port, migrations, SIGTERM.

use super::*;

#[test]
fn three_processes_on_postgres_run_a_dag() {
    let mut cluster = Cluster::new(Some(postgres_database()), "100ms");
    cluster.up();
    cluster.run_chain();
    // The log comes from the worker, through the webserver.
    let run_id = cluster
        .cli_json(&["runs", "list", "chain", "--for", "2026-10-15"])
        .unwrap()["runs"][0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (code, out, err) = cluster.cli(&["tasks", "logs", &run_id, "report"]);
    assert_eq!(code, 0, "{err}\n{}", cluster.logs());
    assert_eq!(out, "report loaded 3\n");
}

#[test]
fn three_processes_on_one_sqlite_file_run_a_dag() {
    let mut cluster = Cluster::new(None, "100ms");
    cluster.up();
    cluster.run_chain();
    let master = std::fs::read_to_string(&cluster.roles[0].log).unwrap();
    assert!(
        master.contains("on SQLite: every role must run on this host"),
        "{master}"
    );
}

#[test]
fn a_master_restarted_on_its_kept_port_waits_for_it_to_be_free() {
    // B257: between a master's kill and its restart, another process can be handed its kept
    // port; the test cluster starts it again until the port is free.
    let mut cluster = Cluster::new(None, "100ms");
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    cluster.start("master");
    let port = cluster.grpc_port.unwrap();
    cluster.kill("master");
    let taken = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
    let freed = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_secs(1));
        drop(taken);
    });
    cluster.start("master");
    freed.join().unwrap();
    assert_eq!(cluster.grpc_port_of("master"), port);
    let log = std::fs::read_to_string(&cluster.roles.last().unwrap().log).unwrap();
    assert!(log.contains("schedr master: gRPC on "), "{log}");
}

#[test]
fn on_postgres_a_command_is_applied_at_once_not_at_the_next_tick() {
    // With an hour between ticks, only the notification can make the master apply a command
    // while the CLI waits for it (up to 30 s).
    let mut cluster = Cluster::new(Some(postgres_database()), "1h");
    cluster.up();
    let started = Instant::now();
    let (code, out, err) = cluster.cli(&["runs", "trigger", "chain"]);
    assert_eq!(code, 0, "{out}{err}\n{}", cluster.logs());
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn the_master_refuses_a_database_not_migrated_yet() {
    let cluster = Cluster::new(Some(postgres_database()), "100ms");
    let (code, err) = cluster.schedr(&["master"]);
    assert_eq!(code, 1, "{err}");
    assert!(
        err.contains("run `schedr db migrate`, or start master with `--migrate`"),
        "{err}"
    );
}

#[test]
fn the_master_refuses_an_earlier_schedrs_database_even_with_migrate() {
    let url = postgres_database();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let db = schedr_db::Database::connect(&url).await.unwrap();
        db.migrate().await.unwrap();
        // As a 0.x database looks: a migration applied with other contents than this binary's.
        let pool = sqlx::PgPool::connect(&url).await.unwrap();
        sqlx::raw_sql(
            "UPDATE _sqlx_migrations SET checksum = '\\x00' \
             WHERE version = (SELECT MIN(version) FROM _sqlx_migrations)",
        )
        .execute(&pool)
        .await
        .unwrap();
    });
    let cluster = Cluster::new(Some(url), "100ms");
    let (code, err) = cluster.schedr(&["master", "--migrate"]);
    assert_eq!(code, 1, "{err}");
    assert!(
        err.contains("created by an earlier schedr") && err.contains("needs a fresh database"),
        "{err}"
    );
    assert!(!err.contains("--migrate`"), "{err}");
}

#[test]
fn a_webserver_started_before_the_migration_serves_once_the_master_has_migrated() {
    let mut cluster = Cluster::new(Some(postgres_database()), "100ms");
    cluster.start_unready("webserver", &["webserver"]);
    cluster.wait("the webserver to say it waits for the schema", || {
        cluster.log_of("webserver").contains("waiting for it")
    });
    let (status, body) = cluster.ops_get("webserver", "/readyz");
    assert_eq!(status, 503, "{body}");
    // The chart's `migration: onStart`: the master migrates, holding its lease.
    cluster.start_args("master", &["master", "--migrate"], &[]);
    cluster.wait("the webserver to be ready", || {
        cluster.ops_get("webserver", "/readyz").0 == 200
    });
    cluster.api = cluster
        .log_of("webserver")
        .split("API on http://")
        .nth(1)
        .and_then(|rest| rest.split_whitespace().next())
        .map(|address| format!("http://{}", address.trim_end_matches(',')))
        .expect("the webserver's API address");
    cluster.start("worker");
    cluster.wait("the DAG to be parsed", || {
        cluster
            .cli_json(&["dags", "list"])
            .is_some_and(|dags| dags.to_string().contains("\"chain\""))
    });
    cluster.run_chain();
}

#[test]
fn a_worker_needs_its_master_url() {
    let cluster = Cluster::new(None, "100ms");
    let output = Command::new(BINARY)
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("HOME", cluster.dir.path())
        .arg("worker")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(err.contains("set [worker] master_url"), "{err}");
}

#[test]
fn a_role_stops_on_sigterm() {
    let mut cluster = Cluster::new(None, "100ms");
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    cluster.start("webserver");
    cluster.wait("the API to answer", || {
        cluster.cli_json(&["dags", "list"]).is_some()
    });
    let role = &mut cluster.roles[0];
    let pid = role.child.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success()
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = role.child.try_wait().unwrap() {
            assert!(status.success(), "{status}");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the webserver didn't stop on SIGTERM"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn a_master_with_a_worker_attached_stops_on_sigterm() {
    // B200: the worker's stream used to keep the master's gRPC server, and so the master,
    // waiting for ever once its lease was given back.
    let mut cluster = Cluster::new(None, "100ms");
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    for role in ["master", "webserver", "worker"] {
        cluster.start(role);
    }
    cluster.wait("the worker to register", || {
        cluster.worker_state("w1").as_deref() == Some("active")
    });
    let pid = cluster.roles[0].child.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success()
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = cluster.roles[0].child.try_wait().unwrap() {
            assert!(status.success(), "{status}\n{}", cluster.logs());
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the master didn't stop on SIGTERM with a worker attached\n{}",
            cluster.logs()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}
