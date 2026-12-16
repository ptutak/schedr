//! Many sensors and plain pokes.

use super::*;

/// Scenario 23: many wait steps at once (decision 353's sizing question): 500 on one worker, the
/// default `[watchers] slots`, plain `@sensor`s awaiting a file and pokes checking for it, held
/// until all are in. The worker's memory with all its watcher hosts (proportional, so what they
/// share counts once), per wait step, and what the hosts report; then the file comes and every
/// run succeeds.
#[test]
fn stress_23_many_sensors() {
    const DAGS: usize = 50;
    const PER_DAG: usize = 10;
    const POKES_PER_DAG: usize = 2;
    let mut stress = Stress::new(Some(postgres_database()));
    let mut report = Report::new("23_many_sensors");
    let gate = stress.cluster.dir.path().join("gate");
    let dags: Vec<String> = (1..=DAGS)
        .map(|i| {
            let id = format!("waits{i:03}");
            stress.write_dag(&id, &sensors_dag(&id, &gate, PER_DAG, POKES_PER_DAG));
            id
        })
        .collect();
    let steps = DAGS * PER_DAG;
    stress.start_core("master", &[]);
    stress.start_workers(1, 2, &[]);
    stress.wait_for_dags(DAGS, 10 * MINUTE);
    let worker = pid_of(&stress.cluster, "w01");
    let idle_kib = tree_pss_kib(worker);
    stress.trigger(&dags, 1);
    let started = std::time::Instant::now();
    let mut held: Option<(f64, u64, f64, f64)> = None;
    let mut opened = 0.0;
    stress.wait_for_runs(DAGS, 15 * MINUTE, |stress| {
        if held.is_some() {
            return;
        }
        let (_, metrics) = stress.cluster.ops_get("w01", "/metrics");
        let used = gauge(&metrics, "schedr_worker_watcher_slots_used");
        #[expect(clippy::cast_precision_loss, reason = "500 wait steps")]
        let all_in = used >= steps as f64;
        if all_in {
            // Taken before the settling wait (M5.1a): it measures the starts only.
            let took = started.elapsed().as_secs_f64();
            // A few seconds in: their imports done, their loops waiting.
            std::thread::sleep(Duration::from_secs(5));
            let (_, metrics) = stress.cluster.ops_get("w01", "/metrics");
            held = Some((
                took,
                tree_pss_kib(worker),
                gauge(&metrics, "schedr_worker_watcher_memory_bytes"),
                gauge(&metrics, "schedr_worker_watcher_hosts"),
            ));
            opened = check::now_s();
            std::fs::write(&gate, b"go").unwrap();
        }
    });
    stress.stages(&mut report, "master");
    // The rounds this scenario's one worker's turns wait behind (M5.1a).
    let (_, metrics) = stress.cluster.ops_get("master", "/metrics");
    for (q, key) in [(0.5, "round_p50_s"), (0.99, "round_p99_s")] {
        let round = check::histogram_quantile(&metrics, "schedr_master_tick_duration_seconds", q);
        report.set(key, round);
    }
    let Some((took, kib, hosts_bytes, hosts)) = held else {
        report.broken(vec![format!("never {steps} wait steps running at once")]);
        finish(&stress, report, &["success"]);
        return;
    };
    #[expect(
        clippy::cast_precision_loss,
        reason = "memory in KiB and a few hundred steps"
    )]
    {
        let mib = |kib: u64| kib as f64 / 1024.0;
        report.set("wait_steps", steps as f64);
        report.set("all_in_s", took);
        report.set("worker_idle_mib", mib(idle_kib));
        report.set("worker_held_mib", mib(kib));
        report.set(
            "per_wait_step_kib",
            kib.saturating_sub(idle_kib) as f64 / steps as f64,
        );
        report.set("hosts_reported_mib", hosts_bytes / (1024.0 * 1024.0));
        report.set("watcher_hosts", hosts);
        // Under `[watchers] memory_budget` (1 GiB), or the largest host is killed.
        report.at_most(
            "hosts_reported_mib",
            hosts_bytes / (1024.0 * 1024.0),
            1024.0,
        );
    }
    println!(
        "{steps} wait steps: worker {} MiB idle, {} MiB held, hosts report {:.0} MiB in {hosts} \
         hosts",
        idle_kib / 1024,
        kib / 1024,
        hosts_bytes / (1024.0 * 1024.0)
    );
    response_times(&stress, &mut report, opened);
    let ok = stress
        .db
        .count("SELECT COUNT(*) FROM task_instances WHERE state = 'success'");
    if ok != i64::try_from(steps).unwrap() {
        report.broken(vec![format!("{ok} wait steps succeeded of {steps}")]);
    }
    finish(&stress, report, &["success"]);
}

/// Scenario 23b: 100 plain `def` pokes on one worker (decision 489, M5.1o), each call blocking
/// for 1 s as a blocking client does, every 5 s: on Python's default pool (at most 32 threads)
/// their calls would queue and overrun; on the host's pool, sized from its wait steps, each runs
/// on time. All succeed, and each sees the file within its `every` and its call's second.
#[test]
fn stress_23b_plain_pokes() {
    const DAGS: usize = 10;
    const PER_DAG: usize = 10;
    let mut stress = Stress::new(Some(postgres_database()));
    let mut report = Report::new("23b_plain_pokes");
    let gate = stress.cluster.dir.path().join("gate");
    let dags: Vec<String> = (1..=DAGS)
        .map(|i| {
            let id = format!("plain{i:03}");
            stress.write_dag(&id, &plain_pokes_dag(&id, &gate, PER_DAG));
            id
        })
        .collect();
    let steps = DAGS * PER_DAG;
    stress.start_core("master", &[]);
    stress.start_workers(1, 2, &[]);
    stress.wait_for_dags(DAGS, 10 * MINUTE);
    stress.trigger(&dags, 1);
    let mut opened = 0.0;
    stress.wait_for_runs(DAGS, 15 * MINUTE, |stress| {
        if opened > 0.0 {
            return;
        }
        let (_, metrics) = stress.cluster.ops_get("w01", "/metrics");
        #[expect(clippy::cast_precision_loss, reason = "100 wait steps")]
        if gauge(&metrics, "schedr_worker_watcher_slots_used") >= steps as f64 {
            // A few rounds of calls first: the overruns would show by then.
            std::thread::sleep(Duration::from_secs(20));
            opened = check::now_s();
            std::fs::write(&gate, b"go").unwrap();
        }
    });
    #[expect(clippy::cast_precision_loss, reason = "100 wait steps")]
    report.set("wait_steps", steps as f64);
    response_times(&stress, &mut report, opened);
    if let Some(p99) = report.get("poke_response_p99_s") {
        // Its `every` (5 s) and its call's second, with a second's room.
        report.at_most("poke_response_p99_s", p99, 7.0);
    }
    let ok = stress
        .db
        .count("SELECT COUNT(*) FROM task_instances WHERE state = 'success'");
    if ok != i64::try_from(steps).unwrap() {
        report.broken(vec![format!("{ok} plain pokes succeeded of {steps}")]);
    }
    finish(&stress, report, &["success"]);
}

/// A DAG of `count` plain `def` pokes waiting for `gate`, each call blocking 1 s.
pub(super) fn plain_pokes_dag(id: &str, gate: &std::path::Path, count: usize) -> String {
    let gate = gate.display();
    let mut source = format!(
        r#"import time
from datetime import timedelta
from pathlib import Path

from schedr import Dag, sensor
from schedr.sensors import NOT_YET, NotYet

GATE = Path("{gate}")
"#
    );
    for i in 0..count {
        let _ = write!(
            source,
            r"
@sensor.poke(every=timedelta(seconds=5), max_wait=timedelta(minutes=30), retries=0)
def poke{i}() -> int | NotYet:
    time.sleep(1)
    return 1 if GATE.exists() else NOT_YET
"
        );
    }
    let _ = write!(source, "\nwith Dag(\"{id}\"):\n");
    for i in 0..count {
        let _ = writeln!(source, "    poke{i}()");
    }
    source
}

/// How soon each of scenario 23's wait steps saw the file opened at `opened` and ended: its own
/// check (1 s awaiting, 5 s poking), the runner's answer and the master's recording of it.
pub(super) fn response_times(stress: &Stress, report: &mut Report, opened: f64) {
    for (kind, like) in [("await", "wait%"), ("poke", "poke%")] {
        let seen: Vec<f64> = stress
            .db
            .floats(&format!(
                "SELECT {} FROM task_instances WHERE task_id LIKE '{like}' AND ended_at IS NOT NULL",
                stress.db.epoch("ended_at")
            ))
            .into_iter()
            .map(|ended| ended - opened)
            .collect();
        report.set(&format!("{kind}_response_p50_s"), quantile(&seen, 0.5));
        report.set(&format!("{kind}_response_p99_s"), quantile(&seen, 0.99));
        report.set(
            &format!("{kind}_response_max_s"),
            seen.iter().copied().fold(0.0, f64::max),
        );
    }
}

/// A DAG of `count` wait steps waiting for `gate` to exist: `pokes` of them `@sensor.poke`s
/// checking every 5 s, the rest plain `@sensor`s awaiting it.
pub(super) fn sensors_dag(id: &str, gate: &std::path::Path, count: usize, pokes: usize) -> String {
    let gate = gate.display();
    let mut source = format!(
        r#"import asyncio
from datetime import timedelta
from pathlib import Path

from schedr import Dag, sensor
from schedr.sensors import NOT_YET, NotYet

GATE = Path("{gate}")
"#
    );
    for i in 0..count {
        if i < pokes {
            let _ = write!(
                source,
                r"
@sensor.poke(every=timedelta(seconds=5), max_wait=timedelta(minutes=30))
async def poke{i}() -> int | NotYet:
    return 1 if GATE.exists() else NOT_YET
"
            );
        } else {
            let _ = write!(
                source,
                r"
@sensor(max_wait=timedelta(minutes=30))
async def wait{i}() -> int:
    while not GATE.exists():
        await asyncio.sleep(1)
    return 1
"
            );
        }
    }
    let _ = write!(source, "\nwith Dag(\"{id}\"):\n");
    for i in 0..count {
        let name = if i < pokes { "poke" } else { "wait" };
        let _ = writeln!(source, "    {name}{i}()");
    }
    source
}
