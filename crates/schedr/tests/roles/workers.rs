//! Workers restarted, lost, refused, given queues, and a task cancelled.

use super::*;

/// A task that runs long on its first try (leaving a marker with its process ID) and returns
/// at once after.
pub(super) fn slow_first_try(marker: &std::path::Path) -> String {
    format!(
        r#"
import os, time
from datetime import timedelta
from schedr import Dag, task

@task(retries=1, retry_delay=timedelta(0))
def work() -> str:
    marker = {marker:?}
    if not os.path.exists(marker):
        with open(marker, "w") as file:
            file.write(str(os.getpid()))
        time.sleep(15)
    return "done"

with Dag("slow"):
    work()
"#,
        marker = marker.display().to_string()
    )
}

pub(super) fn slow_cluster() -> Cluster {
    let mut cluster = Cluster::new(Some(postgres_database()), "100ms");
    let marker = cluster.dir.path().join("marker");
    std::fs::write(cluster.root().join("slow.py"), slow_first_try(&marker)).unwrap();
    std::fs::remove_file(cluster.root().join("chain.py")).unwrap();
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    for role in ["master", "webserver", "worker"] {
        cluster.start(role);
    }
    cluster
}

#[test]
fn a_restarted_worker_stops_the_task_it_left_running_whose_attempt_is_lost_and_retried() {
    let mut cluster = slow_cluster();
    let run_id = cluster.trigger("slow");
    cluster.wait("the first attempt to start", || {
        cluster
            .attempts(&run_id, "work")
            .first()
            .is_some_and(|a| !a["started_at"].is_null())
    });
    let pid = cluster.first_try_pid();
    cluster.kill("worker");
    assert!(
        PathBuf::from(format!("/proc/{pid}")).exists(),
        "the task outlives its agent"
    );
    cluster.start("worker");
    cluster.wait("the task the previous agent left to be stopped", || {
        !PathBuf::from(format!("/proc/{pid}")).exists()
    });
    cluster.wait("the retry to succeed", || {
        cluster
            .cli_json(&["runs", "list", "slow"])
            .is_some_and(|runs| runs["runs"][0]["state"] == "success")
    });
    let statuses: Vec<Value> = cluster
        .attempts(&run_id, "work")
        .iter()
        .map(|a| a["status"].clone())
        .collect();
    assert_eq!(statuses, ["lost", "success"], "{}", cluster.logs());
    let lost = &cluster.attempts(&run_id, "work")[0];
    assert_eq!(lost["error_summary"]["exception"], "WorkerRestarted");
    assert_eq!(cluster.worker_state("w1").as_deref(), Some("active"));
    assert_eq!(
        cluster.journal().records().unwrap(),
        [],
        "everything acknowledged"
    );
}

#[test]
fn a_result_the_master_didnt_acknowledge_survives_a_worker_restart() {
    let mut cluster = slow_cluster();
    let run_id = cluster.trigger("slow");
    let journal = cluster.journal();
    let mut recorded = Vec::new();
    cluster.wait("the first try's process in the journal", || {
        recorded = journal.records().unwrap_or_default();
        matches!(recorded.as_slice(), [(_, JournalRecord::Running(Some(_)))])
    });
    let [(attempt_id, JournalRecord::Running(Some(process)))] = recorded.as_slice() else {
        unreachable!()
    };
    assert_eq!(process.pgid.to_string(), cluster.first_try_pid());
    // The agent dies just after the task ended and its result was journalled, before the
    // master acknowledged it.
    cluster.kill("worker");
    let group = rustix::process::Pid::from_raw(process.pgid).unwrap();
    rustix::process::kill_process_group(group, rustix::process::Signal::KILL).unwrap();
    let finished = pb::Finished {
        attempt_id: attempt_id.clone(),
        status: pb::AttemptStatus::Success.into(),
        output_json: br#""done""#.to_vec(),
        ..pb::Finished::default()
    };
    journal
        .write(attempt_id, &JournalRecord::Finished(finished))
        .unwrap();
    cluster.start("worker");
    cluster.wait("the run to succeed", || {
        cluster
            .cli_json(&["runs", "list", "slow"])
            .is_some_and(|runs| runs["runs"][0]["state"] == "success")
    });
    let statuses: Vec<Value> = cluster
        .attempts(&run_id, "work")
        .iter()
        .map(|a| a["status"].clone())
        .collect();
    assert_eq!(statuses, ["success"], "not lost: {}", cluster.logs());
    cluster.wait("the result to be acknowledged", || {
        journal.records().is_ok_and(|records| records.is_empty())
    });
}

#[test]
fn a_worker_that_never_comes_back_is_lost_and_stays_listed() {
    let mut cluster = slow_cluster();
    let run_id = cluster.trigger("slow");
    cluster.wait("the first attempt to start", || {
        cluster
            .attempts(&run_id, "work")
            .first()
            .is_some_and(|a| !a["started_at"].is_null())
    });
    cluster.kill("worker");
    cluster.wait("the worker to be lost", || {
        cluster.worker_state("w1").as_deref() == Some("lost")
    });
    cluster.wait("its attempt to end lost", || {
        cluster
            .attempts(&run_id, "work")
            .first()
            .is_some_and(|a| a["status"] == "lost")
    });
    let (code, out, _) = cluster.cli(&["workers", "list"]);
    assert_eq!(code, 0);
    assert!(out.contains("w1") && out.contains("lost"), "{out}");
}

#[test]
fn a_running_task_survives_a_master_restart() {
    let mut cluster = Cluster::new(Some(postgres_database()), "100ms");
    std::fs::write(
        cluster.root().join("pause.py"),
        "import time\nfrom schedr import Dag, task\n\n@task\ndef pause() -> int:\n    time.sleep(4)\n    return 1\n\nwith Dag(\"pause\"):\n    pause()\n",
    )
    .unwrap();
    std::fs::remove_file(cluster.root().join("chain.py")).unwrap();
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    for role in ["master", "webserver", "worker"] {
        cluster.start(role);
    }
    let run_id = cluster.trigger("pause");
    cluster.wait("the attempt to start", || {
        cluster
            .attempts(&run_id, "pause")
            .first()
            .is_some_and(|a| !a["started_at"].is_null())
    });
    cluster.kill("master");
    cluster.start("master");
    cluster.wait("the run to succeed after the restart", || {
        cluster
            .cli_json(&["runs", "list", "pause"])
            .is_some_and(|runs| runs["runs"][0]["state"] == "success")
    });
    // A failed read is an empty list (`attempts`): read until one answers, as a busy machine
    // may time one out (it failed once so in make check, 2026-11-20).
    let mut attempts = Vec::new();
    cluster.wait("the attempts to be read", || {
        attempts = cluster.attempts(&run_id, "pause");
        !attempts.is_empty()
    });
    let statuses: Vec<Value> = attempts.iter().map(|a| a["status"].clone()).collect();
    assert_eq!(
        statuses,
        ["success"],
        "one attempt, continued: {}",
        cluster.logs()
    );
}

#[test]
fn a_second_worker_with_the_same_id_is_refused() {
    let mut cluster = Cluster::new(None, "100ms");
    cluster.up();
    let last_log = |cluster: &Cluster| {
        std::fs::read_to_string(&cluster.roles.last().unwrap().log).unwrap_or_default()
    };
    cluster.start("worker");
    cluster.wait("the second worker to be refused its journal", || {
        last_log(&cluster).contains("another schedr worker `w1` is using")
    });
    let elsewhere = cluster.dir.path().join("elsewhere");
    cluster.start_with(
        "worker",
        &[(
            "SCHEDR_CONFIG__WORKER__DATA_DIR",
            elsewhere.to_str().unwrap(),
        )],
    );
    cluster.wait("the third worker to be refused by the master", || {
        last_log(&cluster).contains("already has a live stream")
    });
    assert_eq!(cluster.worker_state("w1").as_deref(), Some("active"));
}

/// `small` (the default queue) → `big` (queue `large`) → `rare` (queue `gpu`), and `pause`,
/// which sleeps, → `after`.
pub(super) const QUEUES: &str = r#"
import time
from schedr import Dag, task

@task
def small() -> int:
    return 1

@task(queue="large")
def big(n: int) -> int:
    return n + 1

@task(queue="gpu")
def rare(n: int) -> int:
    return n + 1

with Dag("queues"):
    rare(big(small()))

@task
def pause() -> int:
    time.sleep(60)
    return 1

@task
def after(n: int) -> int:
    return n

with Dag("slow"):
    after(pause())
"#;

#[test]
fn tasks_go_to_the_workers_serving_their_queue_and_wait_for_one() {
    let mut cluster = Cluster::new(Some(postgres_database()), "100ms");
    std::fs::write(cluster.root().join("queues.py"), QUEUES).unwrap();
    std::fs::remove_file(cluster.root().join("chain.py")).unwrap();
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    for role in ["master", "webserver", "worker"] {
        cluster.start(role);
    }
    cluster.start_worker("worker-large", "w2", r#"["large"]"#);
    cluster.wait("both workers", || {
        cluster.worker_state("w2").as_deref() == Some("active")
    });
    let run_id = cluster.trigger("queues");
    cluster.wait("`big` to succeed and `rare` to wait", || {
        cluster.task(&run_id, "big")["state"] == "success"
            && cluster.task(&run_id, "rare")["reason"] == "no active worker serves queue `gpu`"
    });
    let worker_of = |task: &str| cluster.attempts(&run_id, task)[0]["worker_id"].clone();
    assert_eq!(worker_of("small"), "w1");
    assert_eq!(worker_of("big"), "w2");
    assert_eq!(cluster.task(&run_id, "rare")["state"], "queued");

    cluster.start_worker("worker-gpu", "w3", r#"["gpu"]"#);
    cluster.wait("the run to succeed", || {
        cluster.run_state(&run_id) == "success"
    });
    assert_eq!(
        cluster.attempts(&run_id, "rare")[0]["worker_id"],
        "w3",
        "{}",
        cluster.logs()
    );
}

#[test]
fn a_running_task_is_cancelled_with_what_follows_it() {
    let mut cluster = Cluster::new(Some(postgres_database()), "100ms");
    std::fs::write(cluster.root().join("queues.py"), QUEUES).unwrap();
    std::fs::remove_file(cluster.root().join("chain.py")).unwrap();
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    for role in ["master", "webserver", "worker"] {
        cluster.start(role);
    }
    let run_id = cluster.trigger("slow");
    cluster.wait("`pause` to start", || {
        cluster
            .attempts(&run_id, "pause")
            .first()
            .is_some_and(|a| !a["started_at"].is_null())
    });
    let (code, out, err) = cluster.cli(&["tasks", "retry", &run_id, "pause"]);
    assert_ne!(code, 0);
    assert!(err.contains("is running, not unschedulable"), "{err}");
    let (code, out2, err) = cluster.cli(&["tasks", "cancel", &run_id, "pause"]);
    assert_eq!(code, 0, "{out}{err}");
    assert_eq!(
        out2,
        format!("cancelling task pause of run {run_id} (being stopped)\n")
    );
    cluster.wait("the run to end cancelled", || {
        cluster.run_state(&run_id) == "cancelled"
    });
    assert_eq!(cluster.task(&run_id, "pause")["state"], "cancelled");
    assert_eq!(cluster.task(&run_id, "after")["state"], "cancelled");
    assert_eq!(cluster.attempts(&run_id, "pause")[0]["status"], "cancelled");
    let (code, _, err) = cluster.cli(&["tasks", "cancel", &run_id, "after"]);
    assert_ne!(code, 0);
    assert!(err.contains("already finished (cancelled)"), "{err}");
}
