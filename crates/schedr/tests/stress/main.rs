//! The stress suite (PLAN.md 2.10b; see archive/PROJECT.md, stress suite, and the guide's "Stress
//! tests"): the real binary under load and trouble, each scenario ending with the same
//! invariants and a report in `target/stress/`. Not part of `make check` or the CI run on each
//! push: `make stress` locally, nightly in CI.
//!
//! Needs what the integration tests need (`SCHEDR_TEST_PYTHON`, `SCHEDR_TEST_POSTGRES_URL`) and
//! `SCHEDR_TEST_PGBOUNCER` (`host:port` of a `PgBouncer` in transaction pooling in front of the
//! same server, any database name passed through); `make stress` sets them. The size:
//! `SCHEDR_STRESS_PROFILE` (`quick` or `full`, see [`load::Size`]).

#![allow(clippy::unwrap_used)] // a test unwraps freely (clippy.toml allows it in unit tests)

#[path = "../support/mod.rs"]
mod support;

mod chaos;
mod check;
mod cuts;
mod extensions;
mod flow;
mod limits;
mod load;
mod masters;
mod messages;
mod output;
mod parcels;
mod python;
mod quiet;
mod sensors;
mod signals;
mod standalone;
mod statements;
mod triggers;

use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chaos::{Proxy, follow_ready_master, pid_of, pod_death, signal};
use check::{Report, overlapping_tries, quantile};
use load::{Lcg, Size, Stress, cli_many, command_dags};
use support::postgres_database;

const MINUTE: Duration = Duration::from_secs(60);

/// Ends a scenario: the invariants (runs in `final_states`), tries that overlapped by the
/// tasks' marks, and the report.
fn finish(stress: &Stress, mut report: Report, final_states: &[&str]) {
    report.broken(stress.db.invariants(final_states));
    report.broken(overlapping_tries(&stress.db, &stress.marks, &stress.killed));
    report.diagnose(stress.db.diagnosis());
    report.finish(|| stress.cluster.logs());
}

/// The test Postgres server's database `url` reached through `SCHEDR_TEST_PGBOUNCER` instead.
fn through_pgbouncer(url: &str) -> String {
    let bouncer = std::env::var("SCHEDR_TEST_PGBOUNCER").expect(
        "SCHEDR_TEST_PGBOUNCER: `host:port` of a `PgBouncer` in transaction pooling (`make stress` \
         starts one)",
    );
    let (credentials, rest) = url.rsplit_once('@').unwrap();
    let (_, database) = rest.split_once('/').unwrap();
    format!("{credentials}@{bouncer}/{database}")
}

/// Scenario 1's load: many DAGs of a few short tasks, and one wide DAG.
#[derive(Debug, Clone, Copy)]
struct Load {
    dags: usize,
    tasks_each: usize,
    wide: usize,
}

impl Load {
    /// Scenario 1's own: 20,000 tasks in the full profile.
    fn whole(size: Size) -> Self {
        Self {
            dags: size.n(50, 1000),
            tasks_each: size.n(10, 15),
            wide: size.n(200, 5000),
        }
    }

    /// Scenario 25's, for each of its six parts: in the full profile a quarter of scenario 1's
    /// (the user, 2026-11-25: six whole ones didn't end within CI's 150 minutes).
    fn quarter(size: Size) -> Self {
        Self {
            dags: size.n(50, 250),
            tasks_each: size.n(10, 15),
            wide: size.n(200, 1250),
        }
    }
}

/// Scenario 1: Throughput: many DAGs of short tasks, and one wide DAG, on a few workers. Its
/// tasks a second.
fn throughput(
    database_url: String,
    scenario: &'static str,
    pooled: bool,
    load: fn(Size) -> Load,
    round_limit_s: f64,
) -> f64 {
    let mut stress = Stress::new(Some(database_url));
    let size = stress.size;
    let load = load(size);
    let mut report = Report::new(scenario);
    let mut dags = command_dags(&stress, "many", load.dags, load.tasks_each, "sleep 0.1", 0);
    dags.extend(command_dags(&stress, "wide", 1, load.wide, "sleep 0.1", 0));
    stress.start_core("master", &[]);
    stress.start_workers(size.n(2, 8), size.n(4, 8), &[]);
    let parsed = stress.wait_for_dags(dags.len(), 10 * MINUTE);
    report.set("parse_all_s", parsed.as_secs_f64());
    stress.trigger(&dags, 1);
    stress.wait_for_runs(dags.len(), size.time(20 * MINUTE, 90 * MINUTE), |_| {});
    stress.measure_rounds_within(&mut report, "master", 1.0, round_limit_s);
    if pooled {
        report.broken(pooler_not_found(&stress, &["master"]));
    }
    let tasks_per_s = report.get("tasks_per_s").unwrap_or(0.0);
    finish(&stress, report, &["success"]);
    tasks_per_s
}

/// What the master's log says when the connection it would listen through passes a pooler in
/// transaction mode (B16).
const POOLER_FOUND: &str = "passes a connection pooler in transaction mode";

/// The masters among `names` whose logs don't say they found the pooler.
fn pooler_not_found(stress: &Stress, names: &[&str]) -> Vec<String> {
    names
        .iter()
        .filter(|name| !stress.cluster.log_of(name).contains(POOLER_FOUND))
        .map(|name| format!("{name} didn't find the pooler in transaction mode it goes through"))
        .collect()
}

/// A DAG of Python tasks: five branches of `double` → `add_one` chains, summed.
fn python_dag(id: &str) -> String {
    format!(
        r#"from schedr import Dag, task

@task
def seed(k: int) -> list[int]:
    return [k] * 4

@task
def double(values: list[int]) -> list[int]:
    return [v * 2 for v in values]

@task
def add_one(values: list[int]) -> int:
    return sum(values)

@task
def total(parts: list[int]) -> int:
    return sum(parts)

with Dag("{id}"):
    total([
        add_one.override(task_id=f"add_one_{{k}}")(
            double.override(task_id=f"double_{{k}}")(seed.override(task_id=f"seed_{{k}}")(k))
        )
        for k in range(1, 6)
    ])
"#
    )
}

/// A DAG `id` with `trigger` and one quick command task between its marks.
fn one_task_dag(id: &str, trigger: &str, marks: &std::path::Path) -> String {
    let command = check::marked(marks, "true");
    format!(
        r#"from datetime import timedelta

from schedr import CommandOperator, Cron, Dag, Every

with Dag("{id}", trigger={trigger}):
    CommandOperator("tick", {command:?})
"#
    )
}

/// Unpauses `dags`, many CLI calls at once.
fn unpause(stress: &Stress, dags: &[String]) {
    let calls = dags
        .iter()
        .map(|d| vec!["dags".to_owned(), "unpause".to_owned(), d.clone()])
        .collect();
    stress.expect_ok(&cli_many(&stress.cluster.api, calls, 16));
}

/// Rounds from `schedr_master_tick_duration_seconds`: how many, their total time, and the
/// cumulative buckets.
struct Rounds {
    count: f64,
    sum: f64,
    buckets: Vec<(f64, f64)>,
    /// The busy and quiet DAGs at the scrape (`schedr_master_dags`).
    dags: (f64, f64),
}

impl Rounds {
    const NAME: &str = "schedr_master_tick_duration_seconds";

    fn scraped(metrics: &str) -> Self {
        let value = |suffix: &str| {
            let prefix = format!("{}{suffix} ", Self::NAME);
            metrics
                .lines()
                .find_map(|line| line.strip_prefix(&prefix)?.trim().parse().ok())
                .unwrap_or(0.0)
        };
        let bucket = format!("{}_bucket{{le=\"", Self::NAME);
        let buckets = metrics
            .lines()
            .filter_map(|line| {
                let (le, count) = line.strip_prefix(&bucket)?.split_once("\"}")?;
                let le = if le == "+Inf" {
                    f64::INFINITY
                } else {
                    le.parse().ok()?
                };
                Some((le, count.trim().parse().ok()?))
            })
            .collect();
        let dags = |state: &str| {
            let prefix = format!("schedr_master_dags{{state=\"{state}\"}} ");
            metrics
                .lines()
                .find_map(|line| line.strip_prefix(&prefix)?.trim().parse().ok())
                .unwrap_or(0.0)
        };
        Self {
            count: value("_count"),
            sum: value("_sum"),
            buckets,
            dags: (dags("busy"), dags("quiet")),
        }
    }

    fn since(&self, earlier: &Self) -> Self {
        Self {
            count: self.count - earlier.count,
            sum: self.sum - earlier.sum,
            buckets: self
                .buckets
                .iter()
                .zip(&earlier.buckets)
                .map(|(&(le, now), &(_, then))| (le, now - then))
                .collect(),
            dags: self.dags,
        }
    }

    fn mean(&self) -> f64 {
        self.sum / self.count.max(1.0)
    }

    /// The upper bound of the bucket holding the `q` quantile.
    fn quantile(&self, q: f64) -> f64 {
        self.buckets
            .iter()
            .find(|(_, count)| *count >= q * self.count)
            .map_or(0.0, |(le, _)| *le)
    }
}

/// The memory of a process and all below it (KiB): proportional set sizes, so what forked
/// processes share counts once.
fn tree_pss_kib(root: u32) -> u64 {
    let mut parents = Vec::new();
    for entry in std::fs::read_dir("/proc").into_iter().flatten().flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|n| n.parse::<u32>().ok())
        else {
            continue;
        };
        // `pid (name) state ppid ...`: the name can hold anything, up to its last `)`.
        let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
            continue;
        };
        let parent = stat
            .rsplit_once(')')
            .and_then(|(_, rest)| rest.split_whitespace().nth(1))
            .and_then(|ppid| ppid.parse::<u32>().ok());
        if let Some(parent) = parent {
            parents.push((pid, parent));
        }
    }
    let mut tree = vec![root];
    let mut at = 0;
    while let Some(&pid) = tree.get(at) {
        at += 1;
        tree.extend(parents.iter().filter(|(_, p)| *p == pid).map(|(c, _)| *c));
    }
    tree.iter()
        .filter_map(|pid| std::fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).ok())
        .filter_map(|rollup| {
            let line = rollup.lines().find(|l| l.starts_with("Pss:"))?.to_owned();
            line.split_whitespace().nth(1)?.parse::<u64>().ok()
        })
        .sum()
}

/// A gauge's value in Prometheus text: the sum over its labels.
fn gauge(metrics: &str, name: &str) -> f64 {
    metrics
        .lines()
        .filter(|line| {
            line.strip_prefix(name)
                .is_some_and(|rest| rest.starts_with(' ') || rest.starts_with('{'))
        })
        .filter_map(|line| line.rsplit_once(' ')?.1.parse::<f64>().ok())
        .sum()
}
