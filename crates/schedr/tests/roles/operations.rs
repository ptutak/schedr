//! Memory budgets, the ops port, and a master waiting for its database.

use super::*;

/// A task that allocates (and touches) 400 MiB on its first try, then finishes small.
pub(super) fn greedy_first_try(marker: &std::path::Path) -> String {
    format!(
        r#"
import os, time
from datetime import timedelta
from schedr import Dag, task

@task(retries=1, retry_delay=timedelta(0))
def greedy() -> str:
    marker = {marker:?}
    if not os.path.exists(marker):
        open(marker, "w").close()
        chunks = []
        for _ in range(40):
            chunks.append(b"x" * (10 << 20))
            time.sleep(0.05)
        time.sleep(30)
    return "small"

with Dag("greedy"):
    greedy()
"#,
        marker = marker.display().to_string()
    )
}

#[test]
fn a_task_over_its_memory_budget_is_killed_alone_and_retried() {
    let mut cluster = Cluster::new(None, "100ms");
    let marker = cluster.dir.path().join("marker");
    std::fs::write(cluster.root().join("greedy.py"), greedy_first_try(&marker)).unwrap();
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    cluster.start("master");
    cluster.start("webserver");
    cluster.start_with(
        "worker",
        &[
            ("SCHEDR_CONFIG__WORKER__MEMORY_BUDGET", "100MiB"),
            ("SCHEDR_HIDDEN__WORKER__MEMORY_CHECK_INTERVAL", "100ms"),
        ],
    );
    cluster.wait("the worker to say its budget", || {
        cluster
            .log_of("worker")
            .contains("memory budget 100 MiB per task")
    });
    let run_id = cluster.trigger("greedy");
    cluster.wait("the run to succeed", || {
        cluster.run_state(&run_id) == "success"
    });
    let attempts = cluster.attempts(&run_id, "greedy");
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    assert_eq!(attempts[0]["status"], "oom_killed");
    let message = attempts[0]["error_summary"]["message"].as_str().unwrap();
    assert!(
        message.starts_with("exceeded memory budget 100 MiB ("),
        "{message}"
    );
    assert!(attempts[0]["peak_memory_bytes"].as_u64().unwrap() > 100 << 20);
    assert_eq!(attempts[1]["status"], "success");
    assert_eq!(attempts[1]["start_method"], "spawn");
    // Measured, well under the budget.
    let peak = attempts[1]["peak_memory_bytes"].as_u64().unwrap();
    assert!(peak > 0 && peak < 100 << 20, "{peak}");
    // The worker itself is still there: only the task was killed.
    assert_eq!(cluster.worker_state("w1").as_deref(), Some("active"));
}

#[test]
fn every_roles_ops_port_answers_and_counts_a_run() {
    let mut cluster = Cluster::new(None, "100ms");
    cluster.up();
    cluster.run_chain();
    for role in ["master", "webserver", "worker"] {
        assert_eq!(
            cluster.ops_get(role, "/healthz"),
            (200, "ok\n".to_owned()),
            "{role}"
        );
        cluster.wait(&format!("the {role} to be ready"), || {
            cluster.ops_get(role, "/readyz") == (200, "ok\n".to_owned())
        });
        let (status, metrics) = cluster.ops_get(role, "/metrics");
        assert_eq!(status, 200, "{role}");
        assert!(
            metrics.contains("schedr_build_info{version="),
            "{role}\n{metrics}"
        );
        assert!(
            metrics.contains("process_resident_memory_bytes "),
            "{role}\n{metrics}"
        );
    }
    let (_, master) = cluster.ops_get("master", "/metrics");
    for line in [
        "schedr_runs_finished_total{dag_id=\"chain\",result=\"success\"} 1",
        "schedr_attempts_ended_total{status=\"success\"} 3",
        "schedr_assignments_total 3",
        "schedr_commands_total{kind=\"trigger_run\",decision=\"applied\"} 1",
    ] {
        assert!(master.contains(line), "{line}\n{master}");
    }
    cluster.wait("the gauges to be refreshed", || {
        cluster
            .ops_get("master", "/metrics")
            .1
            .contains("schedr_workers{state=\"active\"} 1")
    });
    let (_, worker) = cluster.ops_get("worker", "/metrics");
    for line in [
        "schedr_worker_attempts_total{status=\"success\"} 3",
        "schedr_worker_slots 4",
    ] {
        assert!(worker.contains(line), "{line}\n{worker}");
    }
    let (_, webserver) = cluster.ops_get("webserver", "/metrics");
    assert!(
        webserver.contains("schedr_http_requests_total{route=\"/api/v1/dags\",status=\"200\"}"),
        "{webserver}"
    );
}

#[test]
fn a_master_waiting_for_its_database_is_alive_but_not_ready() {
    // A "database" that accepts connections and never answers.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = silent.local_addr().unwrap().port();
    let mut cluster = Cluster::new(
        Some(format!("postgres://schedr@127.0.0.1:{port}/schedr")),
        "100ms",
    );
    // Started under another name: only its ops address is waited for (its gRPC address
    // isn't logged before the database answers).
    cluster.start_as(
        "waiting-master",
        "master",
        &[
            ("SCHEDR_HIDDEN__DATABASE__QUERY_TIMEOUT", "20s"),
            ("SCHEDR_HIDDEN__MASTER__LEASE_PERIOD", "60s"),
            // Its lead (60 s less 20 s) under the worker lease (decision 444).
            ("SCHEDR_HIDDEN__MASTER__LEASE_TIMEOUT", "60s"),
        ],
    );
    assert_eq!(
        cluster.ops_get("waiting-master", "/healthz"),
        (200, "ok\n".to_owned())
    );
    assert_eq!(
        cluster.ops_get("waiting-master", "/readyz"),
        (503, "starting: master\n".to_owned())
    );
    drop(silent);
}
