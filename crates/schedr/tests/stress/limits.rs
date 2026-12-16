//! Concurrency limits and parsing many files.

use super::*;

/// Scenario 16: concurrency limits (M4.4, decision 92B): DAGs of two mapped tasks, two runs
/// each at once, on far more slots than the limits allow. From the attempts afterwards, the
/// most ever open at once (assigned to ended, as the master counts them) never goes over
/// `max_active_per_run` (a run's task), `max_active` (a task across runs) or
/// `max_active_tasks` (the DAG); every run succeeds. Written in M4.4, run with the suite.
#[test]
fn stress_16_concurrency_limits() {
    let mut stress = Stress::new(Some(postgres_database()));
    let size = stress.size;
    let mut report = Report::new("16_concurrency_limits");
    let count = size.n(4, 20);
    let width = size.n(12, 40);
    let dags: Vec<String> = (1..=count)
        .map(|i| {
            let id = format!("lim{i:03}");
            stress.write_dag(&id, &limited_dag(&id, width));
            id
        })
        .collect();
    stress.start_core("master", &[]);
    stress.start_workers(size.n(2, 6), 8, &[]);
    stress.wait_for_dags(count, 10 * MINUTE);
    stress.trigger(&dags, 2);
    stress.wait_for_runs(2 * count, size.time(20 * MINUTE, 60 * MINUTE), |_| {});
    // For each attempt, how many of its group were open when it was assigned (itself
    // included): the largest is the most ever open at once.
    let most = |same: &str| {
        stress.db.count(&format!(
            "SELECT COALESCE(MAX(open), 0) FROM (SELECT (SELECT COUNT(*) FROM attempts b \
             JOIN task_instances tb ON tb.id = b.task_instance_id \
             JOIN runs rb ON rb.id = tb.run_id \
             WHERE {same} AND b.assigned_at <= a.assigned_at \
             AND (b.ended_at IS NULL OR b.ended_at > a.assigned_at)) AS open \
             FROM attempts a JOIN task_instances ta ON ta.id = a.task_instance_id \
             JOIN runs ra ON ra.id = ta.run_id) counted"
        ))
    };
    let per_run = most("tb.run_id = ta.run_id AND tb.task_id = 'fetch' AND ta.task_id = 'fetch'");
    let per_task = most("rb.dag_id = ra.dag_id AND tb.task_id = 'fetch' AND ta.task_id = 'fetch'");
    let per_dag = most("rb.dag_id = ra.dag_id");
    let mut over = Vec::new();
    for (limit, most, value) in [
        ("max_active_per_run", per_run, 3),
        ("max_active", per_task, 5),
        ("max_active_tasks", per_dag, 6),
    ] {
        report.set(
            &format!("most_{limit}"),
            f64::from(u32::try_from(most).unwrap_or(u32::MAX)),
        );
        if most > value {
            over.push(format!("{most} open at once over `{limit}` ({value})"));
        }
    }
    if !over.is_empty() {
        report.broken(over);
    }
    // The DAG's limit was reached (else the load proved nothing).
    let reached = f64::from(u32::try_from(per_dag).unwrap_or(u32::MAX));
    report.at_least("most_max_active_tasks_reached", reached, 6.0);
    stress.measure(&mut report, "master", 0.5);
    finish(&stress, report, &["success"]);
}

/// A DAG of two mapped tasks over `width` elements, each instance a fifth of a second:
/// `fetch` limited per run (3) and across runs (5), the DAG to 6 tasks at once.
pub(super) fn limited_dag(id: &str, width: usize) -> String {
    format!(
        r#"import time

from schedr import Dag, task

@task(max_active_per_run=3, max_active=5)
def fetch(n: int) -> int:
    time.sleep(0.2)
    return n

@task
def push(n: int) -> int:
    time.sleep(0.2)
    return n

with Dag("{id}", max_active_tasks=6, max_active_runs=2):
    fetch.expand(n=list(range({width})))
    push.expand(n=list(range({width})))
"#
    )
}

/// Scenario 22: what a parse takes: `schedr dags check` over many files importing a shared helper
/// package and a slow library, spawned and forked, one file at a time and four at once: seconds,
/// and peak memory of all its processes. Each file's process starts afresh (decision 326), so
/// this is the price of that.
#[test]
fn stress_22_parse_many_files() {
    let size = load::Size::get();
    let mut report = Report::new("22_parse_many_files");
    let cores = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
    report.set("cores", f64::from(u32::try_from(cores).unwrap_or(u32::MAX)));
    let mut slowest = [0.0_f64; 2];
    for files in [size.n(20, 100), size.n(50, 500), size.n(100, 1000)] {
        for concurrency in [1, 4] {
            for fork in [false, true] {
                let method = if fork { "fork" } else { "spawn" };
                let name = format!("{method}_{files}_files_{concurrency}_at_once");
                let took = timed_check(&mut report, &name, fork, concurrency, files);
                let per_file = took / f64::from(u32::try_from(files).unwrap_or(u32::MAX));
                slowest[usize::from(fork)] = slowest[usize::from(fork)].max(per_file);
            }
        }
    }
    // Only a gross regression: the numbers are in the report.
    report.at_most("slowest_spawn_s_per_file", slowest[0], 5.0);
    report.at_most("slowest_fork_s_per_file", slowest[1], 1.0);
    report.finish(String::new);
}

/// One `schedr dags check` of `files` new files: its seconds and peak memory go in the report,
/// under `name`, and any file not parsed fails the scenario. Returns the seconds.
pub(super) fn timed_check(
    report: &mut Report,
    name: &str,
    fork: bool,
    concurrency: u32,
    files: usize,
) -> f64 {
    let python = support::python();
    let dir = tempfile::TempDir::new().unwrap();
    let root = dir.path().join("etl");
    std::fs::create_dir_all(root.join("common")).unwrap();
    std::fs::write(
        root.join("common/__init__.py"),
        "import pydantic\n\nfrom schedr import Dag, task\n",
    )
    .unwrap();
    for file in 0..files {
        std::fs::write(
            root.join(format!("d{file}.py")),
            format!(
                "from common import Dag, task\n\n\
                 @task\ndef work() -> int:\n    return 1\n\n\
                 with Dag(\"d{file}\"):\n    work()\n# schedr\n"
            ),
        )
        .unwrap();
    }
    let interpreter = if fork {
        format!(
            "[interpreters.python]\npath = \"{python}\"\nfork_server = true\n\
             preload = [\"pydantic\"]\n"
        )
    } else {
        format!("[interpreters]\npython = \"{python}\"\n")
    };
    std::fs::write(
        dir.path().join("config.toml"),
        format!("{interpreter}[dags]\nparse_concurrency = {concurrency}\n"),
    )
    .unwrap();
    let started = std::time::Instant::now();
    let child = std::process::Command::new(support::BINARY)
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("HOME", dir.path())
        .env("TZ", "UTC")
        .arg("--config")
        .arg(dir.path().join("config.toml"))
        .args(["dags", "check"])
        .arg(&root)
        .current_dir(dir.path())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id();
    let done = AtomicBool::new(false);
    let (ended, kib) = std::thread::scope(|scope| {
        let sampler = scope.spawn(|| {
            let mut peak = 0;
            while !done.load(Ordering::Relaxed) {
                peak = peak.max(tree_pss_kib(pid));
                std::thread::sleep(Duration::from_millis(50));
            }
            peak
        });
        let output = child.wait_with_output().unwrap();
        done.store(true, Ordering::Relaxed);
        (output, sampler.join().unwrap())
    });
    let took = started.elapsed().as_secs_f64();
    let mib = f64::from(u32::try_from(kib / 1024).unwrap_or(u32::MAX));
    let stdout = String::from_utf8_lossy(&ended.stdout);
    let parsed = format!("{files} DAG(s), 0 error(s)");
    if !ended.status.success() || !stdout.contains(&parsed) {
        report.broken(vec![format!(
            "{name}: {} expected `{parsed}`: {stdout} {}",
            ended.status,
            String::from_utf8_lossy(&ended.stderr)
        )]);
    }
    report.set(&format!("{name}_s"), took);
    report.set(&format!("{name}_peak_mib"), mib);
    println!("{name}: {took:.1} s, peak {mib:.0} MiB");
    took
}
