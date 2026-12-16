//! Stopping within the grace period: a task ignoring SIGTERM, a stalled master, a cancel near the end.

use super::*;

/// A DAG whose task ignores SIGTERM on its first try (it stops only for SIGKILL), noting each
/// one in `<marker>.term`, and succeeds on the next.
pub(super) fn ignores_sigterm_first_try(marker: &std::path::Path) -> String {
    format!(
        r#"
import os, signal, time
from schedr import Dag, task

@task
def work() -> str:
    marker = {marker:?}
    if not os.path.exists(marker):
        # The handler first: `marker` says the task now ignores SIGTERM.
        signal.signal(signal.SIGTERM, lambda *_: open(marker + ".term", "w").close())
        open(marker, "w").close()
        time.sleep(120)
    return "done"

with Dag("stubborn"):
    work()
"#,
        marker = marker.display().to_string()
    )
}

#[test]
fn a_drained_task_that_ignores_sigterm_is_interrupted_within_the_pods_grace_period() {
    // B8: the drain's SIGTERM came at the grace period minus 5 s, but SIGKILL only after the
    // master's cancel grace (30 s), long after the pod is killed; the task then ended `lost`
    // (using a retry) instead of `interrupted`.
    let mut cluster = Cluster::new(Some(postgres_database()), "100ms");
    let marker = cluster.dir.path().join("marker");
    std::fs::write(
        cluster.root().join("stubborn.py"),
        ignores_sigterm_first_try(&marker),
    )
    .unwrap();
    std::fs::remove_file(cluster.root().join("chain.py")).unwrap();
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    cluster.start("master");
    cluster.start("webserver");
    // The pod's terminationGracePeriodSeconds, matched in the worker's configuration.
    let grace = Duration::from_secs(8);
    let worker_env = [("SCHEDR_CONFIG__WORKER__TERMINATION_GRACE_PERIOD", "8s")];
    cluster.start_with("worker", &worker_env);
    let run_id = cluster.trigger("stubborn");
    cluster.wait("the first try to start", || {
        cluster
            .attempts(&run_id, "work")
            .first()
            .is_some_and(|a| !a["started_at"].is_null())
    });
    // `started` comes before the runner reaches the task's code: under load, the drain's SIGTERM
    // could kill it before it ignored SIGTERM, and its retry then slept its 120 s (B282).
    cluster.wait("the task to ignore SIGTERM", || marker.exists());
    // Kubernetes: SIGTERM, then SIGKILL when the grace period is over.
    let exited = cluster.terminate_within("worker", grace);
    // SIGKILL if still running (the kubelet), and gone from the cluster's roles either way.
    cluster.kill("worker");
    // The pod comes back (a new incarnation, the journal on its volume).
    cluster.start_as("worker-again", "worker", &worker_env);
    cluster.wait("the run to end", || {
        ["success", "failed", "cancelled"].contains(&cluster.run_state(&run_id).as_str())
    });
    let statuses: Vec<Value> = cluster
        .attempts(&run_id, "work")
        .iter()
        .map(|a| a["status"].clone())
        .collect();
    assert_eq!(statuses, ["interrupted", "success"], "{}", cluster.logs());
    assert!(
        exited.is_some_and(|s| s.success()),
        "the worker didn't stop within the grace period: {exited:?}\n{}",
        cluster.logs()
    );
    // The drain's SIGTERM reached the task that ignored it (Grok's B282 hunt).
    assert!(
        std::path::Path::new(&format!("{}.term", marker.display())).exists(),
        "the task never got the drain's SIGTERM\n{}",
        cluster.logs()
    );
}

#[test]
fn a_stopping_worker_waits_for_a_stalled_master_to_take_its_deregister() {
    // B239, B242: the worker waits until `deregister_by` for the master to take its
    // `Deregister` (a worker gone after 1 s dropped the frame with its connection, and was
    // shown disconnected); a master stalled meanwhile (here frozen) reads it once it runs again
    // and marks it offline, and the worker exits then.
    let mut cluster = Cluster::new(None, "100ms");
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    // Frozen 8 s, past the old 5 s wait (B242), so the leases are longer than the harness's:
    // the worker's (30 s) and the master's own (20 s), or the thawed master would find the
    // worker lost, or its lead gone.
    cluster.start_with(
        "master",
        &[
            ("SCHEDR_HIDDEN__MASTER__LEASE_TIMEOUT", "30s"),
            ("SCHEDR_HIDDEN__MASTER__LEASE_PERIOD", "20s"),
        ],
    );
    cluster.start("webserver");
    cluster.start_with(
        "worker",
        &[("SCHEDR_CONFIG__WORKER__TERMINATION_GRACE_PERIOD", "25s")],
    );
    cluster.wait("the worker to register", || {
        cluster.worker_state("w1").as_deref() == Some("active")
    });
    cluster.signal("master", "STOP");
    // The one origin: the thaw's 8 s and the worker's wait both count from the freeze.
    let frozen = Instant::now();
    let master = cluster.pid("master").to_string();
    let thaw = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(8));
        let status = std::process::Command::new("kill")
            .args(["-s", "CONT", &master])
            .status();
        assert!(
            status.as_ref().is_ok_and(std::process::ExitStatus::success),
            "{status:?}"
        );
    });
    let exited = cluster.terminate_within("worker", Duration::from_secs(25));
    // When it exited, not when the thaw thread ends.
    let took = frozen.elapsed();
    thaw.join().unwrap();
    assert!(
        exited.is_some_and(|s| s.success()),
        "{exited:?}\n{}",
        cluster.logs()
    );
    // It waited for the master, frozen 8 s, instead of leaving after 5 s as before.
    assert!(
        took >= Duration::from_secs(8),
        "the worker left after {took:?}\n{}",
        cluster.logs()
    );
    cluster.wait_for("the worker to leave", Duration::from_secs(20), || {
        cluster.worker_state("w1").as_deref() != Some("draining")
    });
    assert_eq!(
        cluster.worker_state("w1").as_deref(),
        Some("offline"),
        "{}",
        cluster.logs()
    );
}

#[test]
fn a_draining_worker_stops_a_task_already_being_cancelled_near_its_grace_not_the_cancels() {
    // B9: a task already being stopped (here cancelled, so on the master's 30 s cancel grace)
    // when the drain's time is up kept that grace: the worker outlived the pod's deadline and
    // never deregistered.
    let mut cluster = Cluster::new(Some(postgres_database()), "100ms");
    let marker = cluster.dir.path().join("marker");
    std::fs::write(
        cluster.root().join("stubborn.py"),
        ignores_sigterm_first_try(&marker),
    )
    .unwrap();
    std::fs::remove_file(cluster.root().join("chain.py")).unwrap();
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    cluster.start("master");
    cluster.start("webserver");
    let grace = Duration::from_secs(8);
    cluster.start_with(
        "worker",
        &[("SCHEDR_CONFIG__WORKER__TERMINATION_GRACE_PERIOD", "8s")],
    );
    let run_id = cluster.trigger("stubborn");
    cluster.wait("the first try to start", || {
        cluster
            .attempts(&run_id, "work")
            .first()
            .is_some_and(|a| !a["started_at"].is_null())
    });
    // The task is cancelled once it ignores SIGTERM (`started` comes before the runner reaches
    // the task's code), then the pod is asked to stop once the cancel's SIGTERM has reached
    // it, so the cancel's grace is running.
    cluster.wait("the task to ignore SIGTERM", || marker.exists());
    let (code, out, err) = cluster.cli(&["tasks", "cancel", &run_id, "work"]);
    assert_eq!(code, 0, "{out}{err}");
    let terminated = cluster.dir.path().join("marker.term");
    cluster.wait("the cancel's SIGTERM to reach the task", || {
        terminated.exists()
    });
    // Its grace and a few seconds for the process to end on a loaded machine (B22: 8 s alone
    // ran out twice): still far below the cancel's 30 s, which B9 kept.
    let exited = cluster.terminate_within("worker", grace + Duration::from_secs(5));
    assert!(
        exited.is_some_and(|s| s.success()),
        "the worker didn't stop within its grace and 5 s: {exited:?}\n{}",
        cluster.logs()
    );
    // The master records the `Deregister` it took, perhaps only after the worker exited: a
    // master behind (B239, an I/O stall) marks it offline a moment later, never `lost`.
    cluster.wait_for("the worker to leave", Duration::from_secs(20), || {
        cluster.worker_state("w1").as_deref() != Some("draining")
    });
    assert_eq!(
        cluster.worker_state("w1").as_deref(),
        Some("offline"),
        "{}",
        cluster.logs()
    );
    let statuses: Vec<Value> = cluster
        .attempts(&run_id, "work")
        .iter()
        .map(|a| a["status"].clone())
        .collect();
    assert_eq!(statuses, ["cancelled"], "{}", cluster.logs());
}
