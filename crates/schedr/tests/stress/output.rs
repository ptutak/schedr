//! Heavy output and logs, and the memory watchdog.

use super::*;

/// Scenario 11: Heavy output: tasks writing big logs while the API reads them, and Python outputs near
/// their size limit.
#[test]
fn stress_11_heavy_output() {
    let mut stress = Stress::new(Some(postgres_database()));
    let size = stress.size;
    let mut report = Report::new("11_heavy_output");
    let loud = command_dags(
        &stress,
        "loud",
        size.n(4, 20),
        4,
        "yes xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx | head -c 5000000",
        0,
    );
    stress.write_dag("big", BIG_OUTPUT);
    stress.start_core("master", &[]);
    stress.start_workers(2, 4, &[]);
    stress.wait_for_dags(loud.len() + 1, 10 * MINUTE);
    let mut all = loud.clone();
    all.push("big".to_owned());
    stress.trigger(&all, size.n(2, 5));
    let runs = all.len() * size.n(2, 5);
    stress.wait_for_runs(runs, size.time(20 * MINUTE, 60 * MINUTE), |_| {});
    // Every log read back through the webserver, four readers at once.
    let api = stress.cluster.api.clone();
    let logs = loud_logs(&stress);
    let times = std::thread::scope(|scope| {
        logs.chunks(logs.len().div_ceil(4).max(1))
            .map(|part| {
                let api = api.clone();
                scope.spawn(move || {
                    part.iter()
                        .map(|(run, task)| read_log(&api, run, task))
                        .collect::<Vec<_>>()
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    let short = times.iter().filter(|(_, bytes)| *bytes < 5_000_000).count();
    if short != 0 {
        report.broken(vec![format!("{short} logs read back shorter than written")]);
    }
    let seconds: Vec<f64> = times.iter().map(|(s, _)| *s).collect();
    report.at_most("log_read_p99_s", quantile(&seconds, 0.99), 30.0);
    let outputs = stress
        .db
        .count("SELECT COUNT(*) FROM outputs WHERE size_bytes > 900000");
    report.set("big_outputs", f64::from(u32::try_from(outputs).unwrap()));
    stress.measure(&mut report, "master", 0.1);
    finish(&stress, report, &["success"]);
}

pub(super) const BIG_OUTPUT: &str = r#"from schedr import Dag, task

@task
def big() -> str:
    return "x" * 1_000_000

@task
def size(text: str) -> int:
    return len(text)

with Dag("big"):
    size(big())
"#;

/// The (run, task) of every loud task of `loud0001`.
pub(super) fn loud_logs(stress: &Stress) -> Vec<(String, String)> {
    stress
        .db
        .run_ids("loud0001")
        .into_iter()
        .flat_map(|id| (0..4).map(move |k| (id.clone(), format!("c{k:04}"))))
        .collect()
}

/// Reads a task's whole log (try 1) through the API, part by part: seconds and bytes.
pub(super) fn read_log(api: &str, run: &str, task: &str) -> (f64, u64) {
    let started = std::time::Instant::now();
    let (mut from, mut bytes) = (0_u64, 0_u64);
    loop {
        let output = std::process::Command::new("curl")
            .args([
                "-sf",
                &format!("{api}/api/v1/runs/{run}/tasks/{task}/attempts/1/log?from={from}"),
            ])
            .output()
            .unwrap();
        let Ok(chunk) = serde_json::from_slice::<serde_json::Value>(&output.stdout) else {
            break;
        };
        let next = chunk["next"].as_u64().unwrap_or(from);
        bytes += next - from;
        if next >= chunk["size"].as_u64().unwrap_or(0) || next == from {
            break;
        }
        from = next;
    }
    (started.elapsed().as_secs_f64(), bytes)
}

/// Scenario 12: The memory watchdog under load: many tasks over their budget at once, beside normal
/// ones on the same workers.
#[test]
fn stress_12_memory_watchdog() {
    let mut stress = Stress::new(Some(postgres_database()));
    let size = stress.size;
    let mut report = Report::new("12_memory_watchdog");
    stress.write_dag("greedy", GREEDY);
    let normal = command_dags(&stress, "calm", 4, 4, "sleep 1", 0);
    stress.start_core("master", &[]);
    let budget = [
        ("SCHEDR_CONFIG__WORKER__MEMORY_BUDGET", "100MiB"),
        ("SCHEDR_HIDDEN__WORKER__MEMORY_CHECK_INTERVAL", "100ms"),
    ];
    stress.start_workers(2, 4, &budget);
    stress.wait_for_dags(normal.len() + 1, 10 * MINUTE);
    let rounds = size.n(3, 10);
    let mut all = normal.clone();
    all.push("greedy".to_owned());
    stress.trigger(&all, rounds);
    stress.wait_for_runs(
        all.len() * rounds,
        size.time(20 * MINUTE, 60 * MINUTE),
        |_| {},
    );
    let greedy_runs = i64::try_from(rounds).unwrap();
    let killed = stress
        .db
        .count("SELECT COUNT(*) FROM attempts WHERE status = 'oom_killed'");
    if killed != greedy_runs * 2 {
        report.broken(vec![format!(
            "{killed} attempts killed over their budget, {} expected",
            greedy_runs * 2
        )]);
    }
    let workers = stress
        .db
        .count("SELECT COUNT(*) FROM workers WHERE state = 'active'");
    if workers != 2 {
        report.broken(vec![format!(
            "{workers} workers active of 2 after the kills"
        )]);
    }
    report.set("oom_killed", f64::from(u32::try_from(killed).unwrap()));
    stress.measure(&mut report, "master", 0.1);
    finish(&stress, report, &["success", "failed"]);
}

pub(super) const GREEDY: &str = r#"import time

from schedr import Dag, task

def grow() -> int:
    chunks = []
    for _ in range(40):
        chunks.append(b"x" * (10 << 20))
        time.sleep(0.05)
    time.sleep(30)
    return len(chunks)

@task(retries=0)
def greedy_a() -> int:
    return grow()

@task(retries=0)
def greedy_b() -> int:
    return grow()

with Dag("greedy"):
    greedy_a()
    greedy_b()
"#;
