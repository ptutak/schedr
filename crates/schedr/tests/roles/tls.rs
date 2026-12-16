//! mTLS: workers and logs over it, another CA refused, a worker's identity, rotated certificates.

use super::*;

#[test]
fn over_mtls_two_workers_run_a_dag_and_their_logs_come_through_the_webserver() {
    let mut cluster = Cluster::with_tls(Some(postgres_database()));
    let run_id = cluster.mtls_chain_on_two_workers();
    let elsewhere = cluster.dir.path().join("w2");

    // Every task's log, from whichever worker ran it, is the file on that worker.
    for task in ["extract", "load", "report"] {
        let attempt = cluster.attempts(&run_id, task)[0].clone();
        let worker = attempt["worker_id"].as_str().unwrap();
        let data = if worker == "w1" {
            cluster.dir.path().join("data")
        } else {
            elsewhere.clone()
        };
        let file = data.join(format!(
            "logs/{worker}/{}.log",
            attempt["attempt_id"].as_str().unwrap()
        ));
        let (code, out, err) = cluster.cli(&["tasks", "logs", &run_id, task]);
        assert_eq!(code, 0, "{err}\n{}", cluster.logs());
        assert_eq!(
            out,
            std::fs::read_to_string(&file).unwrap(),
            "{task} on {worker}"
        );
    }

    // A deleted log, then a worker gone, say so.
    let attempt = cluster.attempts(&run_id, "report")[0].clone();
    let worker = attempt["worker_id"].as_str().unwrap().to_owned();
    let data = if worker == "w1" {
        cluster.dir.path().join("data")
    } else {
        elsewhere
    };
    std::fs::remove_file(data.join(format!(
        "logs/{worker}/{}.log",
        attempt["attempt_id"].as_str().unwrap()
    )))
    .unwrap();
    let (code, _, err) = cluster.cli(&["tasks", "logs", &run_id, "report"]);
    assert_eq!(code, 1);
    assert!(
        err.contains(&format!(
            "the log file is unavailable at worker `{worker}` (it may have been deleted)"
        )),
        "{err}"
    );
    let name = if worker == "w1" { "worker" } else { "worker2" };
    let role = cluster.roles.iter().find(|r| r.name == name).unwrap();
    assert!(
        Command::new("kill")
            .args(["-TERM", &role.child.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    cluster.wait("the worker to go offline", || {
        cluster.worker_state(&worker).as_deref() == Some("offline")
    });
    let (code, _, err) = cluster.cli(&["tasks", "logs", &run_id, "report"]);
    assert_eq!(code, 1);
    assert!(
        err.contains(&format!(
            "worker `{worker}` is offline: the log of try 1 is unavailable"
        )),
        "{err}"
    );
}

#[test]
fn a_worker_with_a_certificate_from_another_ca_is_refused() {
    let mut cluster = Cluster::with_tls(Some(postgres_database()));
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    cluster.start_tls("master", "master", &["127.0.0.1"], None, &[]);
    cluster.start_tls("webserver", "webserver", &["schedr-webserver"], None, &[]);
    // Its certificate comes from another CA; it trusts the cluster's.
    let files = TestCa::new("someone else").write(
        &cluster.dir.path().join("tls"),
        "foreign",
        &["schedr-worker"],
    );
    std::fs::write(&files.ca, cluster.ca.as_ref().unwrap().pem()).unwrap();
    let (ca, cert, key) = (
        files.ca.display().to_string(),
        files.cert.display().to_string(),
        files.key.display().to_string(),
    );
    cluster.start_as(
        "worker",
        "worker",
        &[
            ("SCHEDR_CONFIG__TLS__CA", &ca),
            ("SCHEDR_CONFIG__TLS__CERT", &cert),
            ("SCHEDR_CONFIG__TLS__KEY", &key),
        ],
    );
    cluster.wait("the master to refuse the worker's certificate", || {
        let master = cluster.log_of("master");
        master.contains("TLS handshake refused") && master.contains("UnknownIssuer")
    });
    cluster.wait("the worker to report why", || {
        cluster.last_log().contains("master connection lost")
    });
    assert_eq!(cluster.worker_state("w1"), None);
}

/// Decision 520: with `[tls] worker_identity = "certificate"`, a worker registers only as the
/// ID its certificate names (`<id>.schedr-worker`): `w1`'s runs a DAG (its parse uploaded, its
/// tasks' inputs fetched), `w2` with `w1`'s certificate is refused, and isn't registered.
#[test]
fn with_worker_identity_a_worker_is_only_the_worker_its_certificate_names() {
    let mut cluster = Cluster::with_tls(Some(postgres_database()));
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    let identity = [("SCHEDR_CONFIG__TLS__WORKER_IDENTITY", "certificate")];
    cluster.start_tls("master", "master", &["127.0.0.1"], None, &identity);
    cluster.start_tls("webserver", "webserver", &["schedr-webserver"], None, &[]);
    let w1 = ["schedr-worker", "w1.schedr-worker"];
    cluster.start_tls("worker", "worker", &w1, None, &[]);
    cluster.wait("w1", || {
        cluster.worker_state("w1").as_deref() == Some("active")
    });
    let elsewhere = cluster.dir.path().join("w2");
    let elsewhere = elsewhere.to_str().unwrap().to_owned();
    cluster.start_tls(
        "worker2",
        "worker",
        &w1,
        None,
        &[
            ("SCHEDR_CONFIG__WORKER__ID", "w2"),
            ("SCHEDR_CONFIG__WORKER__DATA_DIR", &elsewhere),
        ],
    );
    cluster.wait("the master to refuse w2", || {
        let master = cluster.log_of("master");
        master.contains("its certificate isn't this worker's")
            && master.contains("doesn't name `w2.schedr-worker`")
    });
    assert_eq!(cluster.worker_state("w2"), None);
    cluster.wait("DAG `chain`", || {
        cluster
            .cli_json(&["dags", "list"])
            .is_some_and(|d| d["dags"][0]["dag_id"] == "chain")
    });
    let (code, _, err) = cluster.cli(&["runs", "trigger", "chain", "--for", "2026-10-15"]);
    assert_eq!(code, 0, "{err}");
    cluster.wait("the run to succeed on w1", || {
        cluster
            .cli_json(&["runs", "list", "chain", "--for", "2026-10-15"])
            .is_some_and(|runs| runs["runs"][0]["state"] == "success")
    });
}

#[test]
fn the_master_takes_rotated_certificates_without_a_restart() {
    let mut cluster = Cluster::with_tls(Some(postgres_database()));
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    // The master starts on the old CA's certificate and trusts both CAs' workers.
    let old = TestCa::new("old CA");
    let master = cluster.start_tls("master", "master", &["127.0.0.1"], Some(&old), &[]);
    let new = cluster.ca.take().unwrap();
    std::fs::write(&master.ca, format!("{}{}", old.pem(), new.pem())).unwrap();
    cluster.ca = Some(new);
    cluster.start_tls("webserver", "webserver", &["schedr-webserver"], None, &[]);
    // The worker knows only the new CA, so it can't trust the master yet.
    cluster.start_tls("worker", "worker", &["schedr-worker"], None, &[]);
    cluster.wait("the worker to fail to connect", || {
        cluster.last_log().contains("master connection lost")
    });
    assert_eq!(cluster.worker_state("w1"), None);

    let issued = cluster.ca.as_ref().unwrap().issue(&["127.0.0.1"]);
    std::fs::write(&master.key, issued.key).unwrap();
    std::fs::write(&master.cert, issued.cert).unwrap();
    cluster.wait("the worker to register", || {
        cluster.worker_state("w1").as_deref() == Some("active")
    });
    assert!(
        cluster
            .log_of("master")
            .contains("TLS certificates changed"),
        "{}",
        cluster.logs()
    );
}
