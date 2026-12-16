//! The roles as separate processes (PLAN.md 2.1): `schedr master`, `schedr webserver` and
//! `schedr worker`, each its own process, on Postgres and on one SQLite file, driven through
//! the CLI like any deployment.
//!
//! Needs `SCHEDR_TEST_PYTHON` (a Python with `schedr` installed) and
//! `SCHEDR_TEST_POSTGRES_URL`; `make test-integration` sets both.

#![allow(clippy::unwrap_used)] // a test unwraps freely (clippy.toml allows it in unit tests)

#[path = "../support/mod.rs"]
mod support;

mod async_tasks;
mod cleanups;
mod code;
mod drain;
mod extensions;
mod masters;
mod operations;
mod processes;
mod stopping;
mod tls;
mod workers;

use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};

use schedr_agent::journal::{Journal, JournalRecord};
use schedr_proto::pb;
use schedr_tls::testing::TestCa;
use serde_json::Value;
use support::{BINARY, Cluster, postgres_database};

impl Cluster {
    /// The process ID the first try of `slow` wrote, once it did.
    fn first_try_pid(&self) -> String {
        let marker = self.dir.path().join("marker");
        let mut pid = String::new();
        self.wait("the first try's process ID", || {
            pid = std::fs::read_to_string(&marker).unwrap_or_default();
            !pid.is_empty()
        });
        pid
    }

    /// The worker's journal.
    fn journal(&self) -> Journal {
        Journal::new(self.dir.path().join("data/journal/w1"))
    }
}

impl Cluster {
    fn dag_view(&self, dag: &str) -> Value {
        self.cli_json(&["dags", "list"])
            .and_then(|dags| {
                dags["dags"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|d| d["dag_id"] == dag)
                    .cloned()
            })
            .unwrap_or(Value::Null)
    }
}

impl Cluster {
    /// Over mTLS: master, webserver and workers `w1` and `w2` (its data in `w2/`), with
    /// `chain` run for 2026-10-15: its run ID.
    fn mtls_chain_on_two_workers(&mut self) -> String {
        let (code, err) = self.schedr(&["db", "migrate"]);
        assert_eq!(code, 0, "{err}");
        self.start_tls("master", "master", &["127.0.0.1"], None, &[]);
        self.start_tls("webserver", "webserver", &["schedr-webserver"], None, &[]);
        self.start_tls("worker", "worker", &["schedr-worker"], None, &[]);
        let elsewhere = self.dir.path().join("w2");
        let elsewhere = elsewhere.to_str().unwrap();
        self.start_tls(
            "worker2",
            "worker",
            &["schedr-worker"],
            None,
            &[
                ("SCHEDR_CONFIG__WORKER__ID", "w2"),
                ("SCHEDR_CONFIG__WORKER__DATA_DIR", elsewhere),
            ],
        );
        assert!(self.log_of("master").contains("(mTLS)"), "{}", self.logs());
        self.wait("both workers", || {
            self.worker_state("w1").as_deref() == Some("active")
                && self.worker_state("w2").as_deref() == Some("active")
        });
        let workers = self.cli_json(&["workers", "list"]).unwrap();
        for worker in workers["workers"].as_array().unwrap() {
            let endpoint = worker["log_endpoint"].as_str().unwrap();
            assert!(endpoint.starts_with("https://127.0.0.1:"), "{endpoint}");
        }
        self.wait("DAG `chain`", || {
            self.cli_json(&["dags", "list"])
                .is_some_and(|d| d["dags"][0]["dag_id"] == "chain")
        });
        let (code, _, err) = self.cli(&["runs", "trigger", "chain", "--for", "2026-10-15"]);
        assert_eq!(code, 0, "{err}");
        self.wait("the run to succeed", || {
            self.cli_json(&["runs", "list", "chain", "--for", "2026-10-15"])
                .is_some_and(|runs| runs["runs"][0]["state"] == "success")
        });
        self.chain_run()
    }
}

/// A task that registers a handle and runs on; its cleanup writes the handle to `marker`.
fn left_behind(marker: &std::path::Path, anywhere: bool) -> String {
    let anywhere = if anywhere { "True" } else { "False" };
    let marker = marker.display();
    format!(
        r#"
import time
from dataclasses import dataclass
from schedr import Dag, cleanup_handle, task

@dataclass
class Job:
    id: str

def undo(handles: list[Job]) -> None:
    with open("{marker}", "w") as out:
        out.write(handles[0].id)

@task(cleanup=undo, cleanup_anywhere={anywhere})
def work() -> str:
    cleanup_handle(Job("j-1"))
    time.sleep(10)
    return "done"

with Dag("left_behind"):
    work()
"#,
    )
}

/// `dag` (a [`left_behind`]) whose task says it runs (a file beside `marker`), then registers its
/// handle only once told ([`tell_to_register`]): after what the test does in between, however
/// slowly its Python starts (B352).
fn registering_once_told(dag: &str, marker: &std::path::Path) -> String {
    let (up, told) = (marker.with_extension("up"), marker.with_extension("told"));
    let waits = format!(
        "    import os\n    open(\"{}\", \"w\").close()\n    while not os.path.exists(\"{}\"):\n        \
         time.sleep(0.05)\n    cleanup_handle(Job",
        up.display(),
        told.display()
    );
    let told = dag.replace("    cleanup_handle(Job", &waits);
    assert_ne!(told, dag, "the DAG registers no handle");
    told
}

/// Waits until the task of [`registering_once_told`] runs.
fn up(cluster: &Cluster, marker: &std::path::Path) {
    cluster.wait("the task's code to run", || {
        marker.with_extension("up").exists()
    });
}

/// A cluster on Postgres with `dag` as its only DAG, one worker, and a run of it under way.
fn running(dag: &str) -> (Cluster, String) {
    let mut cluster = Cluster::new(Some(postgres_database()), "100ms");
    std::fs::write(cluster.root().join("left_behind.py"), dag).unwrap();
    std::fs::remove_file(cluster.root().join("chain.py")).unwrap();
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    for role in ["master", "webserver", "worker"] {
        cluster.start(role);
    }
    cluster.wait("the worker", || {
        cluster.worker_state("w1").as_deref() == Some("active")
    });
    let run_id = cluster.trigger("left_behind");
    cluster.wait("the task to start", || {
        cluster
            .attempts(&run_id, "work")
            .first()
            .is_some_and(|a| !a["started_at"].is_null())
    });
    (cluster, run_id)
}
