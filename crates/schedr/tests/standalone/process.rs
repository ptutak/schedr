//! The standalone process: its CLI, its ports, its data, its stop and a takeover.

use pretty_assertions::assert_eq;

use super::*;

#[test]
fn the_cli_reports_rejections_and_bad_arguments() {
    let standalone = Standalone::start(&[("chain.py", CHAIN)], None);
    standalone.wait("DAG `chain`", || standalone.dag_ids() == ["chain"]);
    let (code, _, err) = standalone.cli(&["dags", "pause", "ghost"]);
    assert_eq!(
        (code, err.as_str()),
        (1, "error: rejected: no DAG `ghost`\n")
    );
    let (code, _, err) =
        standalone.cli(&["runs", "trigger", "chain", "--for", "2999-01-01T00:00:00Z"]);
    assert_eq!(code, 1);
    assert!(
        err.starts_with("error: rejected: `--for` must not be in the future"),
        "{err}"
    );
    let (code, _, err) = standalone.cli(&["runs", "trigger", "chain", "--for", "2026-10-15T03:00"]);
    assert_eq!(code, 0, "{err}");
    assert_eq!(
        err,
        "warning: no offset given: interpreted as 2026-10-15T03:00Z (UTC)\n"
    );
    let (code, _, err) = standalone.cli(&["runs", "list", "chain", "--for", "someday"]);
    assert_eq!(code, 1);
    assert!(err.contains("isn't a date or a date-time"), "{err}");
}

#[test]
fn listen_opens_the_api_beyond_loopback() {
    let standalone = Standalone::start_with(&[("chain.py", CHAIN)], None, &["--listen", "0.0.0.0"]);
    assert!(standalone.get("/api/v1/dags").is_some());
    let log = standalone.log();
    assert!(
        log.contains("the REST API signs no one in (auth mode `none`)"),
        "{log}"
    );
    // The ops port listens there too (probes come from outside the pod), for every part.
    let ops = log
        .split("ops on http://")
        .nth(1)
        .and_then(|rest| rest.split(',').next())
        .unwrap()
        .replacen("0.0.0.0:", "127.0.0.1:", 1);
    assert!(log.contains("ops on http://0.0.0.0:"), "{log}");
    let get = |path: &str| {
        let output = Command::new("curl")
            .args(["-s", &format!("http://{ops}{path}")])
            .output()
            .unwrap();
        String::from_utf8_lossy(&output.stdout).into_owned()
    };
    standalone.wait("standalone to be ready", || get("/readyz") == "ok\n");
    assert_eq!(get("/healthz"), "ok\n");
    let metrics = get("/metrics");
    for name in [
        "schedr_master_tick_duration_seconds",
        "schedr_worker_slots 4",
        "schedr_http_requests_total{route=\"/api/v1/dags\"",
    ] {
        assert!(metrics.contains(name), "{name}\n{metrics}");
    }
}

#[test]
fn a_second_standalone_on_the_same_data_is_refused_and_sigterm_stops_the_first() {
    let mut standalone = Standalone::start(&[("chain.py", CHAIN)], None);
    let second = Command::new(BINARY)
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("HOME", standalone.dir.path())
        .arg("--config")
        .arg(standalone.dir.path().join("config.toml"))
        .arg("standalone")
        .output()
        .unwrap();
    assert_eq!(second.status.code(), Some(1));
    let err = String::from_utf8_lossy(&second.stderr);
    assert!(err.contains("another schedr standalone is using"), "{err}");

    let pid = standalone.child.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success()
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        if let Some(status) = standalone.child.try_wait().unwrap() {
            assert!(status.success(), "{status}\n{}", standalone.log());
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "standalone didn't stop on SIGTERM\n{}",
            standalone.log()
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    // B248: stopped cleanly, it gave the master's lease up, so the next start leads at once
    // instead of waiting it out as a standby.
    let url = format!(
        "sqlite://{}",
        standalone.dir.path().join("data/schedr.db").display()
    );
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let db = schedr_db::Database::connect(&url).await.unwrap();
        let taken = db
            .take_lease("the next start", std::time::Duration::from_secs(60))
            .await
            .unwrap();
        assert!(
            taken.is_some(),
            "the lease is still held\n{}",
            standalone.log()
        );
    });
}

#[test]
fn standalone_ends_when_its_master_is_taken_over() {
    // The master's failure ends the whole process (the pod restarts and waits as a standby),
    // instead of an API and a worker going on with no master.
    let mut standalone = Standalone::start(&[("chain.py", CHAIN)], None);
    standalone.wait("the master to lead", || {
        standalone.log().contains("\"holder\":\"")
    });
    let log = standalone.log();
    let holder = log.split("\"holder\":\"").nth(1).unwrap();
    let holder = holder.split('"').next().unwrap().to_owned();
    let url = format!(
        "sqlite://{}",
        standalone.dir.path().join("data/schedr.db").display()
    );
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let db = schedr_db::Database::connect(&url).await.unwrap();
        db.release_lease(&holder).await.unwrap();
        let taken = db
            .take_lease("intruder", Duration::from_secs(3600))
            .await
            .unwrap();
        assert!(taken.is_some(), "{}", standalone.log());
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(status) = standalone.child.try_wait().unwrap() {
            assert_eq!(status.code(), Some(1), "{}", standalone.log());
            break;
        }
        assert!(
            Instant::now() < deadline,
            "standalone went on without its master\n{}",
            standalone.log()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        standalone.log().contains("took the lease over"),
        "{}",
        standalone.log()
    );
}

#[test]
fn without_migrate_a_database_not_migrated_is_refused() {
    let dir = TempDir::new().unwrap();
    // Port 0, as every standalone test: the defaults (8080, ...) may be taken on the machine
    // running the tests (B23).
    let config = format!(
        "[interpreters]\npython = \"{}\"\n\n[worker]\ndata_dir = \"{}\"\nlog_port = 0\n\n\
         [master]\ngrpc_port = 0\n\n[webserver]\nport = 0\n\n[ops]\nport = 0\n",
        python(),
        dir.path().join("data").display()
    );
    std::fs::write(dir.path().join("config.toml"), config).unwrap();
    let output = Command::new(BINARY)
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("HOME", dir.path())
        .arg("--config")
        .arg(dir.path().join("config.toml"))
        .args(["standalone"])
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{err}");
    assert!(
        err.contains(
            "uninitialized: run `schedr db migrate`, or start standalone with `--migrate`"
        ),
        "{err}"
    );
}

#[test]
fn no_ui_serves_only_the_api() {
    // A federation of standalones: one `schedr ui` elsewhere shows them all.
    let standalone = Standalone::start_with(&[("chain.py", CHAIN)], None, &["--no-ui"]);
    assert!(standalone.get("/api/v1/dags").is_some());
    assert_eq!(standalone.page("/"), None);
    assert_eq!(standalone.page("/runs"), None);
}
