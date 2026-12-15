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
mod load;
mod messages;
mod parcels;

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

#[test]
fn stress_01_throughput() {
    // Its round's p99 up to 7 s (the user, 2026-11-26): 5 s lay between the histogram's steps
    // 4.10 and 5.79, and CI's runs read either.
    throughput(
        postgres_database(),
        "01_throughput",
        false,
        Load::whole,
        7.0,
    );
}

/// Scenario 26 (M5.4h): messages between two deployments beside scenario 1's load; the four
/// paths' latency and throughput (see [`messages`]).
#[test]
fn stress_26_messages() {
    messages::messages("26_messages", messages::scenario_1_dags);
}

/// Scenario 27 (M5.5d5): Parcels between two deployments over the postman alone, Kafka and
/// RabbitMQ: latency, throughput, each taken once (see [`parcels::parcels`]).
#[test]
fn stress_27_parcels() {
    parcels::parcels("27_parcels");
}

/// Scenario 28 (M5.5d5): Parcels over Kafka while the postmen and the taking master are killed
/// and started again: each still taken once, none lost (see [`parcels::parcels_chaos`]).
#[test]
fn stress_28_parcels_chaos() {
    parcels::parcels_chaos("28_parcels_chaos", "kafka");
}

/// Scenario 28b (M5.5e, the user, 2026-12-10): scenario 28 over RabbitMQ.
#[test]
fn stress_28b_parcels_chaos_rabbitmq() {
    parcels::parcels_chaos("28b_parcels_chaos_rabbitmq", "rabbitmq");
}

/// Scenario 1c (M5.2e, decision 509): short tasks and long ones together, the long ones in
/// clumps (whole DAGs of them), on scenario 1's cluster: queues behind long tasks give their
/// work back to workers that freed up. `SCHEDR_STRESS_SLOW_EQUALS_FACTOR` and
/// `SCHEDR_STRESS_SLOW_EQUALS_FLOOR` (e.g. `3`, `1s`) set the master's slow-equals, for a sweep.
#[test]
fn stress_01c_mixed_lengths() {
    let mut stress = Stress::new(Some(postgres_database()));
    let size = stress.size;
    let mut report = Report::new("01c_mixed_lengths");
    let mut dags = command_dags(&stress, "short", size.n(20, 200), 10, "sleep 0.1", 0);
    dags.extend(command_dags(
        &stress,
        "long",
        size.n(4, 40),
        10,
        "sleep 5",
        0,
    ));
    let factor = std::env::var("SCHEDR_STRESS_SLOW_EQUALS_FACTOR").ok();
    let floor = std::env::var("SCHEDR_STRESS_SLOW_EQUALS_FLOOR").ok();
    let mut env: Vec<(&str, &str)> = Vec::new();
    if let Some(factor) = &factor {
        env.push(("SCHEDR_HIDDEN__MASTER__SLOW_EQUALS_FACTOR", factor));
    }
    if let Some(floor) = &floor {
        env.push(("SCHEDR_HIDDEN__MASTER__SLOW_EQUALS_FLOOR", floor));
    }
    stress.start_core("master", &env);
    stress.start_workers(size.n(2, 8), size.n(4, 8), &[]);
    stress.wait_for_dags(dags.len(), 10 * MINUTE);
    let started = std::time::Instant::now();
    stress.trigger(&dags, 1);
    stress.wait_for_runs(dags.len(), size.time(20 * MINUTE, 90 * MINUTE), |_| {});
    report.set("all_done_s", started.elapsed().as_secs_f64());
    stress.measure(&mut report, "master", 1.0);
    let (_, metrics) = stress.cluster.ops_get("master", "/metrics");
    let given_back: f64 = metrics
        .lines()
        .filter(|l| l.starts_with("schedr_master_rejections_total") && l.contains("withdrawn"))
        .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
        .sum();
    report.set("given_back", given_back);
    finish(&stress, report, &["success"]);
}

/// Scenario 2: Command bursts: many triggers at once, a pause/unpause storm, and cancelling many
/// running runs at once.
#[test]
fn stress_02_command_burst() {
    let mut stress = Stress::new(Some(postgres_database()));
    let size = stress.size;
    let mut report = Report::new("02_command_burst");
    let burst = command_dags(&stress, "burst", 1, 1, "true", 0);
    // A trigger to switch (decision 459: a DAG without one has nothing to pause), firing first
    // in 2099, so no unpause of the storm creates a run.
    let flip = ["flip0001".to_owned()];
    let yearly = r#"Cron("0 0 1 1 *", start="2099-01-01")"#;
    stress.write_dag(&flip[0], &one_task_dag(&flip[0], yearly, &stress.marks));
    let long = command_dags(&stress, "long", 1, 1, "sleep 600", 0);
    stress.start_core("master", &[]);
    let slots = size.n(4, 8);
    stress.start_workers(2, slots, &[]);
    stress.wait_for_dags(3, 5 * MINUTE);
    let api = stress.cluster.api.clone();
    // Long runs first, so their tasks hold the slots by the time they are cancelled.
    let cancels = size.n(10, 50);
    stress.trigger(&long, cancels);
    let triggers = size.n(150, 1000);
    let started = std::time::Instant::now();
    stress.trigger(&burst, triggers);
    report.set(
        "trigger_calls_per_s",
        f64::from(u32::try_from(triggers).unwrap()) / started.elapsed().as_secs_f64(),
    );
    let flips = (0..100)
        .map(|i| {
            vec![
                "dags".to_owned(),
                if i % 2 == 0 { "pause" } else { "unpause" }.to_owned(),
                flip[0].clone(),
            ]
        })
        .collect();
    stress.expect_ok(&cli_many(&api, flips, 16));
    // Cancel every long run while some of them run.
    stress.cluster.wait("long tasks running", || {
        stress
            .db
            .count("SELECT COUNT(*) FROM attempts WHERE status IS NULL AND started_at IS NOT NULL")
            > 0
    });
    let cancel_calls: Vec<Vec<String>> = stress
        .db
        .run_ids(&long[0])
        .into_iter()
        .map(|id| vec!["runs".to_owned(), "cancel".to_owned(), id])
        .collect();
    assert_eq!(cancel_calls.len(), cancels);
    stress.expect_ok(&cli_many(&api, cancel_calls, 16));
    stress.wait_for_runs(cancels + triggers, 15 * MINUTE, |_| {});
    let applied = stress
        .db
        .count("SELECT COUNT(*) FROM commands WHERE kind = 'trigger_run' AND status = 'applied'");
    let manual = stress
        .db
        .count("SELECT COUNT(*) FROM runs WHERE kind = 'manual'");
    if applied != manual || manual != i64::try_from(cancels + triggers).unwrap() {
        report.broken(vec![format!(
            "{applied} triggers applied, {manual} manual runs, {} asked",
            cancels + triggers
        )]);
    }
    let cancelled = stress
        .db
        .count("SELECT COUNT(*) FROM runs WHERE state = 'cancelled'");
    if cancelled != i64::try_from(cancels).unwrap() {
        report.broken(vec![format!("{cancelled} runs cancelled of {cancels}")]);
    }
    let latency = stress.db.floats(&format!(
        "SELECT ({}) - ({}) FROM commands WHERE decided_at IS NOT NULL",
        stress.db.epoch("decided_at"),
        stress.db.epoch("requested_at")
    ));
    report.at_most("command_decided_p99_s", quantile(&latency, 0.99), 30.0);
    finish(&stress, report, &["success", "cancelled"]);
}

/// Scenario 3: Many workers, with churn: random workers die with their tasks (`kill -9` of the whole
/// tree) and come back a little later.
#[test]
fn stress_03_worker_churn() {
    let mut stress = Stress::new(Some(postgres_database()));
    let size = stress.size;
    let mut report = Report::new("03_worker_churn");
    let dags = command_dags(&stress, "churn", size.n(15, 60), 10, "sleep 2", 20);
    stress.start_core("master", &[]);
    let workers = size.n(6, 30);
    stress.start_workers(workers, 2, &[]);
    stress.wait_for_dags(dags.len(), 10 * MINUTE);
    stress.trigger(&dags, 1);
    let mut random = Lcg::new(3);
    let mut down: Vec<(String, std::time::Instant)> = Vec::new();
    let mut deaths = 0_u32;
    stress.wait_for_runs(dags.len(), size.time(25 * MINUTE, 90 * MINUTE), |stress| {
        // One worker dies every 5 s or so; each comes back after 3 s.
        let now = std::time::Instant::now();
        let back: Vec<String> = down
            .iter()
            .filter(|(_, at)| now >= *at)
            .map(|(id, _)| id.clone())
            .collect();
        down.retain(|(_, at)| now < *at);
        for id in back {
            stress.start_worker(&id, 2, &[]);
        }
        if random.below(5) == 0 && down.len() < workers / 2 {
            let id = format!("w{:02}", random.below(workers) + 1);
            if !down.iter().any(|(d, _)| *d == id)
                && stress.cluster.roles.iter().any(|r| r.name == id)
            {
                let killed = pod_death(&mut stress.cluster, &id);
                stress.killed.extend(killed);
                down.push((id, now + Duration::from_secs(3)));
                deaths += 1;
            }
        }
    });
    report.set("worker_deaths", f64::from(deaths));
    report.set(
        "lost_attempts",
        f64::from(
            u32::try_from(
                stress
                    .db
                    .count("SELECT COUNT(*) FROM attempts WHERE status = 'lost'"),
            )
            .unwrap(),
        ),
    );
    stress.measure(&mut report, "master", 0.2);
    finish(&stress, report, &["success"]);
}

/// Two masters reached through a proxy that follows the ready one, as a Service would; the
/// workers' master URL.
struct Masters {
    proxy: Proxy,
    list: Arc<Mutex<Vec<(SocketAddr, SocketAddr)>>>,
    stop: Arc<AtomicBool>,
    follower: Option<std::thread::JoinHandle<()>>,
}

impl Masters {
    fn new() -> Self {
        let proxy = Proxy::new(None);
        let list = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let follower = Some(follow_ready_master(&proxy, list.clone(), stop.clone()));
        Self {
            proxy,
            list,
            stop,
            follower,
        }
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.proxy.port)
    }

    /// Starts master `name` (its own gRPC port) with `env`, and puts it behind the proxy.
    fn start(&self, stress: &mut Stress, name: &str, env: &[(&str, &str)]) {
        let mut all = load::ROLE_ENV.to_vec();
        all.push(("SCHEDR_CONFIG__MASTER__GRPC_PORT", "0"));
        all.extend_from_slice(env);
        stress.cluster.start_as(name, "master", &all);
        let grpc = stress.cluster.grpc_port_of(name);
        let ops = &stress
            .cluster
            .ops
            .iter()
            .find(|(n, _)| n == name)
            .unwrap()
            .1;
        let entry = (
            SocketAddr::from(([127, 0, 0, 1], grpc)),
            ops.parse().unwrap(),
        );
        let mut list = self.list.lock().unwrap();
        list.retain(|(g, _)| g.port() != grpc);
        list.push(entry);
    }
}

impl Drop for Masters {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(follower) = self.follower.take() {
            let _ = follower.join();
        }
    }
}

/// Short leases for the failover scenarios: a master leads 6 s after a renewal, less the 2 s
/// query limit.
const SHORT_LEASE: &[(&str, &str)] = &[
    ("SCHEDR_HIDDEN__MASTER__LEASE_PERIOD", "6s"),
    ("SCHEDR_HIDDEN__DATABASE__QUERY_TIMEOUT", "2s"),
];

/// Waits until the role `name` exits; its exit code.
fn exit_code(stress: &mut Stress, name: &str, limit: Duration) -> Option<i32> {
    let deadline = std::time::Instant::now() + limit;
    while std::time::Instant::now() < deadline {
        let role = stress.cluster.roles.iter_mut().find(|r| r.name == name)?;
        if let Some(status) = role.child.try_wait().unwrap() {
            return status.code();
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    None
}

/// Scenario 4: Master failover under load: the leading master killed, then the next one frozen past
/// its lease and thawed (its late writes refused: it exits).
fn failover(database_url: String, scenario: &'static str, pooled: bool) {
    let mut stress = Stress::new(Some(database_url));
    let size = stress.size;
    let mut report = Report::new(scenario);
    let dags = command_dags(&stress, "fail", size.n(15, 60), 10, "sleep 1", 10);
    let masters = Masters::new();
    masters.start(&mut stress, "m1", SHORT_LEASE);
    stress
        .cluster
        .start_as("webserver", "webserver", load::ROLE_ENV);
    masters.start(&mut stress, "m2", SHORT_LEASE);
    let url = masters.url();
    stress.start_workers(
        size.n(3, 8),
        4,
        &[("SCHEDR_CONFIG__WORKER__MASTER_URL", &url)],
    );
    stress.wait_for_dags(dags.len(), 10 * MINUTE);
    stress.trigger(&dags, 1);
    stress.cluster.wait("tasks under way", || {
        stress
            .db
            .count("SELECT COUNT(*) FROM attempts WHERE status = 'success'")
            > 10
    });
    // m1 leads (it started first): it dies; m2 takes over once its lease expires.
    let killed = pod_death(&mut stress.cluster, "m1");
    stress.killed.extend(killed);
    stress.cluster.wait("m2 to lead", || {
        stress.cluster.ops_get("m2", "/readyz").0 == 200
    });
    masters.start(&mut stress, "m1", SHORT_LEASE);
    std::thread::sleep(Duration::from_secs(5));
    // m2 freezes past its lease: m1 takes over; thawed, m2's writes are refused and it exits.
    let frozen = pid_of(&stress.cluster, "m2");
    signal(frozen, "STOP");
    stress.cluster.wait("m1 to lead again", || {
        stress.cluster.ops_get("m1", "/readyz").0 == 200
    });
    signal(frozen, "CONT");
    match exit_code(&mut stress, "m2", MINUTE) {
        Some(1) => {}
        other => report.broken(vec![format!(
            "the thawed master m2 ended with {other:?}, not 1"
        )]),
    }
    stress.wait_for_runs(dags.len(), size.time(20 * MINUTE, 60 * MINUTE), |_| {});
    stress.measure(&mut report, "m1", 0.2);
    drop(masters);
    if pooled {
        report.broken(pooler_not_found(&stress, &["m1", "m2"]));
    }
    finish(&stress, report, &["success"]);
}

#[test]
fn stress_04_master_failover() {
    failover(postgres_database(), "04_master_failover", false);
}

/// Scenario 5: Database trouble: the leading master's connection to Postgres stalls, first shorter than
/// its lease (it goes on), then longer (the standby takes over; the stalled master exits).
#[test]
fn stress_05_database_stall() {
    let url = postgres_database();
    let (credentials, rest) = url.rsplit_once('@').unwrap();
    let (server, database) = rest.split_once('/').unwrap();
    let to_db = Proxy::new(Some(server.parse().unwrap_or_else(|_| {
        use std::net::ToSocketAddrs;
        server.to_socket_addrs().unwrap().next().unwrap()
    })));
    let stalled_url = format!("{credentials}@127.0.0.1:{}/{database}", to_db.port);
    let mut stress = Stress::new(Some(url));
    let size = stress.size;
    let mut report = Report::new("05_database_stall");
    let dags = command_dags(&stress, "stall", size.n(15, 60), 10, "sleep 1", 10);
    let masters = Masters::new();
    let mut m1_env = SHORT_LEASE.to_vec();
    m1_env.push(("SCHEDR_CONFIG__DATABASE__URL", &stalled_url));
    masters.start(&mut stress, "m1", &m1_env);
    stress
        .cluster
        .start_as("webserver", "webserver", load::ROLE_ENV);
    masters.start(&mut stress, "m2", SHORT_LEASE);
    let master_url = masters.url();
    stress.start_workers(
        size.n(3, 8),
        4,
        &[("SCHEDR_CONFIG__WORKER__MASTER_URL", &master_url)],
    );
    stress.wait_for_dags(dags.len(), 10 * MINUTE);
    stress.trigger(&dags, 1);
    stress.cluster.wait("tasks under way", || {
        stress
            .db
            .count("SELECT COUNT(*) FROM attempts WHERE status = 'success'")
            > 10
    });
    // Past the query limit, short of the lease: m1 keeps leading.
    to_db.freeze(true);
    std::thread::sleep(Duration::from_secs(3));
    to_db.freeze(false);
    std::thread::sleep(Duration::from_secs(5));
    if stress.cluster.ops_get("m1", "/readyz").0 != 200 {
        report.broken(vec![
            "m1 lost the lead over a stall shorter than its lease".to_owned(),
        ]);
    }
    // Past the lease: m2 takes over, and m1 exits once it can tell.
    to_db.freeze(true);
    stress.cluster.wait("m2 to lead", || {
        stress.cluster.ops_get("m2", "/readyz").0 == 200
    });
    to_db.freeze(false);
    match exit_code(&mut stress, "m1", MINUTE) {
        Some(1) => {}
        other => report.broken(vec![format!(
            "the stalled master m1 ended with {other:?}, not 1"
        )]),
    }
    stress.wait_for_runs(dags.len(), size.time(20 * MINUTE, 60 * MINUTE), |_| {});
    let lost = stress
        .db
        .count("SELECT COUNT(*) FROM attempts WHERE status = 'lost'");
    if lost != 0 {
        report.broken(vec![format!(
            "{lost} attempts lost: the stall made live workers lost"
        )]);
    }
    stress.measure(&mut report, "m2", 0.2);
    drop(masters);
    finish(&stress, report, &["success"]);
}

/// Scenario 6: Through `PgBouncer` in transaction pooling: throughput and failover again, the
/// masters finding the pooler and polling instead of listening (B16).
#[test]
fn stress_06_pgbouncer_throughput() {
    throughput(
        through_pgbouncer(&postgres_database()),
        "06_pgbouncer_throughput",
        true,
        Load::whole,
        7.0, // As scenario 1's.
    );
}

#[test]
fn stress_06_pgbouncer_failover() {
    failover(
        through_pgbouncer(&postgres_database()),
        "06_pgbouncer_failover",
        true,
    );
}

/// Scenario 7: Rolling restart: workers stopped with SIGTERM one by one (drained) while tasks run, each
/// started again; no task may fail (an interrupted task runs again without a retry).
#[test]
fn stress_07_rolling_restart() {
    let mut stress = Stress::new(Some(postgres_database()));
    let size = stress.size;
    let mut report = Report::new("07_rolling_restart");
    let dags = command_dags(&stress, "roll", size.n(15, 60), 8, "sleep 3", 0);
    stress.start_core("master", &[]);
    let workers = size.n(3, 8);
    stress.start_workers(workers, 4, &[]);
    stress.wait_for_dags(dags.len(), 10 * MINUTE);
    stress.trigger(&dags, 1);
    let mut next = 0;
    let mut restarts = 0_u32;
    stress.wait_for_runs(dags.len(), size.time(25 * MINUTE, 90 * MINUTE), |stress| {
        let id = format!("w{:02}", next % workers + 1);
        next += 1;
        let status = stress.cluster.terminate(&id);
        assert!(
            status.success(),
            "{id} ended with {status} on SIGTERM\n{}",
            stress.cluster.logs()
        );
        stress.cluster.kill(&id);
        stress.start_worker(&id, 4, &[]);
        restarts += 1;
        std::thread::sleep(Duration::from_secs(2));
    });
    report.set("restarts", f64::from(restarts));
    report.set(
        "interrupted_attempts",
        f64::from(
            u32::try_from(
                stress
                    .db
                    .count("SELECT COUNT(*) FROM attempts WHERE status = 'interrupted'"),
            )
            .unwrap(),
        ),
    );
    stress.measure(&mut report, "master", 0.2);
    finish(&stress, report, &["success"]);
}

/// Scenario 8: Code churn: many DAG files, the code changing every few seconds while runs go on.
#[test]
fn stress_08_code_churn() {
    let mut stress = Stress::new(Some(postgres_database()));
    let size = stress.size;
    let mut report = Report::new("08_code_churn");
    let files = size.n(300, 1000);
    let dags = command_dags(&stress, "code", files, 1, "true", 2);
    stress.start_core("master", &[]);
    stress.start_workers(size.n(2, 4), 4, &[]);
    // Bounds by the profile (the user, 2026-11-18): a quick run stalled (the parses of old
    // code piling up) fails within minutes, not a quarter of an hour.
    let parsed = stress.wait_for_dags(files, size.time(5 * MINUTE, 15 * MINUTE));
    report.at_most(
        "parse_all_s",
        parsed.as_secs_f64(),
        if size.full { 900.0 } else { 300.0 },
    );
    let mut random = Lcg::new(8);
    let churn_until = std::time::Instant::now() + size.time(MINUTE, 5 * MINUTE);
    let mut changes = 0_u32;
    let mut triggered = 0;
    let mut last_change = check::now_s();
    while std::time::Instant::now() < churn_until {
        for _ in 0..10 {
            let id = &dags[random.below(files)];
            let path = stress.cluster.root().join(format!("{id}.py"));
            let mut source = std::fs::read_to_string(&path).unwrap();
            let _ = writeln!(source, "# change {changes}");
            std::fs::write(&path, source).unwrap();
            changes += 1;
        }
        // When the code last changed: a parse from then on has it (taken after the 2 s sleep
        // below, it failed parses that had it).
        last_change = check::now_s();
        let some: Vec<String> = (0..5).map(|_| dags[random.below(files)].clone()).collect();
        stress.trigger(&some, 1);
        triggered += some.len();
        std::thread::sleep(Duration::from_secs(2));
    }
    stress.wait_for_runs(triggered, size.time(5 * MINUTE, 15 * MINUTE), |_| {});
    let caught_up = std::time::Instant::now();
    let parses_at_last_change = stress.db.count("SELECT COUNT(*) FROM parse_results");
    let newest_parse = || {
        let newest = stress.db.floats(&format!(
            "SELECT MAX({}) FROM parse_results",
            stress.db.epoch("parsed_at")
        ));
        newest.first().copied().unwrap_or(0.0)
    };
    while newest_parse() < last_change && caught_up.elapsed() < size.time(5 * MINUTE, 10 * MINUTE) {
        std::thread::sleep(Duration::from_secs(2));
    }
    // How the parses went, whether they caught up or not.
    let parse_count = stress.db.count("SELECT COUNT(*) FROM parse_results");
    report.set("parses", f64::from(u32::try_from(parse_count).unwrap()));
    report.set(
        "parses_after_last_change",
        f64::from(u32::try_from(parse_count - parses_at_last_change).unwrap()),
    );
    report.set(
        "newest_parse_behind_last_change_s",
        last_change - newest_parse(),
    );
    report.at_most("parse_catch_up_s", caught_up.elapsed().as_secs_f64(), 300.0);
    report.set("code_changes", f64::from(changes));
    let listed = stress
        .db
        .count("SELECT COUNT(*) FROM dags WHERE removed_at IS NULL");
    if listed != i64::try_from(files).unwrap() {
        report.broken(vec![format!("{listed} DAGs listed of {files}")]);
    }
    finish(&stress, report, &["success"]);
}

/// Scenario 9: Standalone on SQLite under load, 8 slots.
#[test]
fn stress_09_standalone_sqlite() {
    standalone_sqlite("09_standalone_sqlite", "8");
}

/// Scenario 9b: as 9 with 32 slots, scenario 1's: where standalone's own limit is, not its
/// slots' (9 runs at 8 ÷ its slot cycle; the user, 2026-11-18).
#[test]
fn stress_09b_standalone_sqlite_32_slots() {
    standalone_sqlite("09b_standalone_sqlite_32_slots", "32");
}

/// Scenario 9's load on `schedr standalone` with `slots`.
fn standalone_sqlite(scenario: &'static str, slots: &'static str) {
    let mut stress = Stress::new(None);
    let size = stress.size;
    let mut report = Report::new(scenario);
    let dags = command_dags(&stress, "lite", size.n(20, 100), 10, "sleep 0.1", 0);
    let mut env = load::ROLE_ENV.to_vec();
    env.push(("SCHEDR_CONFIG__WORKER__SLOTS", slots));
    stress
        .cluster
        .start_args("standalone", &["standalone", "--migrate"], &env);
    stress.wait_for_dags(dags.len(), 10 * MINUTE);
    stress.trigger(&dags, 1);
    stress.wait_for_runs(dags.len(), size.time(20 * MINUTE, 60 * MINUTE), |_| {});
    stress.measure(&mut report, "standalone", 1.0);
    let locked = stress.cluster.logs().matches("database is locked").count();
    if locked != 0 {
        report.broken(vec![format!(
            "`database is locked` {locked} times in the logs"
        )]);
    }
    finish(&stress, report, &["success"]);
}

/// A role's resident memory (KiB) and open files, from `/proc`.
fn usage(pid: u32) -> Option<(u64, u64)> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let rss = status
        .lines()
        .find(|l| l.starts_with("VmRSS:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()?;
    let files = std::fs::read_dir(format!("/proc/{pid}/fd")).ok()?.count();
    Some((rss, u64::try_from(files).ok()?))
}

/// Scenario 10: Soak: a steady load for a while (3 minutes quick, an hour full); the roles' memory and
/// open files must stay flat once warmed up.
#[test]
fn stress_10_soak() {
    let mut stress = Stress::new(Some(postgres_database()));
    let size = stress.size;
    let mut report = Report::new("10_soak");
    let dags = command_dags(&stress, "soak", 10, 5, "sleep 0.5", 0);
    stress.start_core("master", &[]);
    stress.start_workers(2, 4, &[]);
    stress.wait_for_dags(dags.len(), 10 * MINUTE);
    stress.trigger(&dags, 1);
    let roles = ["master", "webserver", "w01", "w02"];
    let mut samples: Vec<Vec<(u64, u64)>> = vec![Vec::new(); roles.len()];
    let until = std::time::Instant::now() + size.time(3 * MINUTE, 60 * MINUTE);
    let mut runs = dags.len();
    while std::time::Instant::now() < until {
        stress.trigger(&dags, 1);
        runs += dags.len();
        for (role, list) in roles.iter().zip(&mut samples) {
            list.extend(usage(pid_of(&stress.cluster, role)));
        }
        std::thread::sleep(Duration::from_secs(10));
    }
    stress.wait_for_runs(runs, 15 * MINUTE, |_| {});
    for (role, list) in roles.iter().zip(&samples) {
        // The first quarter warms up; then the last quarter against the second.
        let quarter = list.len() / 4;
        if quarter == 0 {
            continue;
        }
        let mean = |part: &[(u64, u64)], pick: fn(&(u64, u64)) -> u64| {
            part.iter().map(pick).sum::<u64>() / u64::try_from(part.len()).unwrap()
        };
        let (early, late) = (&list[quarter..2 * quarter], &list[list.len() - quarter..]);
        let (rss_early, rss_late) = (mean(early, |s| s.0), mean(late, |s| s.0));
        let (fds_early, fds_late) = (mean(early, |s| s.1), mean(late, |s| s.1));
        report.set(
            &format!("{role}_rss_mib"),
            f64::from(u32::try_from(rss_late >> 10).unwrap()),
        );
        report.at_most(
            &format!("{role}_rss_growth_mib"),
            f64::from(u32::try_from(rss_late.saturating_sub(rss_early) >> 10).unwrap()),
            f64::from(u32::try_from((rss_early >> 10) / 2 + 50).unwrap()),
        );
        report.at_most(
            &format!("{role}_open_files_growth"),
            f64::from(u32::try_from(fds_late.saturating_sub(fds_early)).unwrap()),
            50.0,
        );
    }
    stress.measure(&mut report, "master", 0.5);
    finish(&stress, report, &["success"]);
}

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

const BIG_OUTPUT: &str = r#"from schedr import Dag, task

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
fn loud_logs(stress: &Stress) -> Vec<(String, String)> {
    stress
        .db
        .run_ids("loud0001")
        .into_iter()
        .flat_map(|id| (0..4).map(move |k| (id.clone(), format!("c{k:04}"))))
        .collect()
}

/// Reads a task's whole log (try 1) through the API, part by part: seconds and bytes.
fn read_log(api: &str, run: &str, task: &str) -> (f64, u64) {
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

const GREEDY: &str = r#"import time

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

/// Scenario 13: Python tasks as the load: chains of `@task` functions passing their outputs on, a
/// Python process for each, spawned (a new interpreter each).
#[test]
fn stress_13_python_tasks() {
    python_tasks("13_python_tasks", false);
}

/// Scenario 13, forked: the same load with the workers' fork servers on (M2.5; a short preload
/// list, as this Python has none of the image's libraries); every task forked, and how long
/// the starts took next to the spawned run's.
#[test]
fn stress_13_python_tasks_forked() {
    python_tasks("13_python_tasks_forked", true);
}

/// Scenario 13's load, with the workers' fork servers on when `forked`.
fn python_tasks(name: &'static str, forked: bool) {
    let mut stress = Stress::new(Some(postgres_database()));
    let size = stress.size;
    let mut report = Report::new(name);
    let count = size.n(20, 200);
    let dags: Vec<String> = (1..=count)
        .map(|i| {
            let id = format!("py{i:04}");
            stress.write_dag(&id, &python_dag(&id));
            id
        })
        .collect();
    let python = support::python();
    let fork_env = [
        ("SCHEDR_CONFIG__INTERPRETERS__PYTHON__PATH", python.as_str()),
        ("SCHEDR_CONFIG__INTERPRETERS__PYTHON__FORK_SERVER", "true"),
        (
            "SCHEDR_CONFIG__INTERPRETERS__PYTHON__PRELOAD",
            r#"["json", "decimal"]"#,
        ),
    ];
    let workers = size.n(2, 8);
    stress.start_core("master", &[]);
    stress.start_workers(workers, 4, if forked { &fork_env } else { &[] });
    stress.wait_for_dags(count, 10 * MINUTE);
    stress.trigger(&dags, 1);
    stress.wait_for_runs(count, size.time(20 * MINUTE, 60 * MINUTE), |_| {});
    let wrong = stress.db.count("SELECT COUNT(*) FROM outputs o JOIN task_instances ti ON ti.id = o.task_instance_id WHERE ti.task_id = 'total' AND o.value::text <> '120'");
    if wrong != 0 {
        report.broken(vec![format!(
            "{wrong} totals wrong: outputs passed on badly"
        )]);
    }
    let method = if forked { "fork" } else { "spawn" };
    let attempts = stress.db.count("SELECT COUNT(*) FROM attempts");
    let by_method = stress.db.count(&format!(
        "SELECT COUNT(*) FROM attempts WHERE start_method = '{method}'"
    ));
    #[expect(
        clippy::cast_precision_loss,
        reason = "a share of a few thousand attempts"
    )]
    let share = by_method as f64 / attempts.max(1) as f64;
    report.at_least(&format!("{method}_share"), share, 0.99);
    // The start's runner phase (to the runner's hello) on the first worker.
    let (status, metrics) = stress.cluster.ops_get("w01", "/metrics");
    let labels = format!("method=\"{method}\",phase=\"runner\"");
    let name = "schedr_worker_task_start_seconds";
    let p50 = check::labelled_quantile(&metrics, name, &labels, 0.5);
    let p99 = check::labelled_quantile(&metrics, name, &labels, 0.99);
    if status != 200 || p50 <= 0.0 {
        // Read nothing: not a fast start.
        report.broken(vec![format!(
            "no `{method}` start times on w01 (HTTP {status})"
        )]);
    }
    report.set("start_runner_p50_s", p50);
    report.set("start_runner_p99_s", p99);
    stress.measure(&mut report, "master", 0.5);
    finish(&stress, report, &["success"]);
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

/// Scenario 14: Quiet DAGs: a few busy DAGs, measured alone and then beside many daily DAGs
/// that don't fire meanwhile (archive/PROJECT.md, "Quiet DAGs"). The rounds' times beside the quiet
/// ones, over their times alone: 7.1 before M2.5.2, at most 2 since.
#[test]
fn stress_14_quiet_dags() {
    let mut stress = Stress::new(Some(postgres_database()));
    let size = stress.size;
    let mut report = Report::new("14_quiet_dags");
    let window = size.time(MINUTE, 5 * MINUTE);
    let busy: Vec<String> = (1..=size.n(5, 10))
        .map(|i| {
            let id = format!("busy{i:04}");
            let every = "Every(timedelta(seconds=10))";
            stress.write_dag(&id, &one_task_dag(&id, every, &stress.marks));
            id
        })
        .collect();
    stress.start_core("master", &[]);
    stress.start_workers(2, 4, &[]);
    stress.wait_for_dags(busy.len(), 5 * MINUTE);
    unpause(&stress, &busy);
    let alone = rounds_over(&stress, &mut report, "alone", window, busy.len());

    // Daily, 12 hours from now: none fires while the scenario lasts.
    let hour = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        / 3600
        % 24;
    let daily = format!(r#"Cron("0 {} * * *")"#, (hour + 12) % 24);
    let quiet: Vec<String> = (1..=size.n(300, 1000))
        .map(|i| {
            let id = format!("quiet{i:04}");
            stress.write_dag(&id, &one_task_dag(&id, &daily, &stress.marks));
            id
        })
        .collect();
    let parsed = stress.wait_for_dags(busy.len() + quiet.len(), 15 * MINUTE);
    report.set("parse_quiet_s", parsed.as_secs_f64());
    unpause(&stress, &quiet);
    // The steady state: every one of them quiet (idle, each turns quiet when next visited).
    let unpaused = std::time::Instant::now();
    let want = f64::from(u32::try_from(quiet.len()).unwrap());
    stress
        .cluster
        .wait_for("the quiet DAGs quiet", 3 * MINUTE, || {
            let (_, body) = stress.cluster.ops_get("master", "/metrics");
            Rounds::scraped(&body).dags.1 >= want
        });
    report.set("quiet_after_unpause_s", unpaused.elapsed().as_secs_f64());
    let beside = rounds_over(&stress, &mut report, "beside_quiet", window, busy.len());

    report.set("quiet_dags", f64::from(u32::try_from(quiet.len()).unwrap()));
    report.set("rounds_alone", alone.count);
    report.set("rounds_beside_quiet", beside.count);
    report.set("round_mean_alone_ms", alone.mean() * 1000.0);
    report.set("round_mean_beside_quiet_ms", beside.mean() * 1000.0);
    report.set("round_p99_alone_s", alone.quantile(0.99));
    report.set("round_p99_beside_quiet_s", beside.quantile(0.99));
    // Quiet DAGs (M2.5.2): the rounds beside them cost about what they cost alone (7.1 times
    // as much before), the slowest too: the p99s are bucket edges √2 apart, so 1.5 allows one
    // bucket worse (noise at an edge), not two (the full pass's 2x).
    report.at_most(
        "round_mean_ratio",
        beside.mean() / alone.mean().max(1e-6),
        2.0,
    );
    // Read from buckets a square root of 2 apart, so the ratio steps 1, 1.41, 2, 2.83: two
    // steps allowed (B291: 1.5 failed a runner's one bucket of noise more).
    report.at_most(
        "round_p99_ratio",
        beside.quantile(0.99) / alone.quantile(0.99).max(1e-6),
        2.0,
    );
    // No quiet DAG fired.
    let fired = stress
        .db
        .count("SELECT COUNT(DISTINCT dag_id) FROM runs WHERE kind = 'scheduled'");
    if fired != i64::try_from(busy.len()).unwrap() {
        report.broken(vec![format!(
            "{fired} DAGs had scheduled runs, expected the {} busy ones",
            busy.len()
        )]);
    }
    let calls = busy
        .iter()
        .map(|d| vec!["dags".to_owned(), "pause".to_owned(), d.clone()])
        .collect();
    stress.expect_ok(&cli_many(&stress.cluster.api, calls, 16));
    let runs = usize::try_from(stress.db.runs()).unwrap();
    stress.wait_for_runs(runs, 5 * MINUTE, |_| {});
    finish(&stress, report, &["success"]);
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

/// How long the rounds settle before a window: the unpause commands just sent each woke one.
/// Scenario 15: What announcing changes costs the master (M3.3; archive/PROJECT.md, "How M3.3
/// follows changes"), on Postgres: scenario 1's load four times, each on a database of its own, the
/// triggers that announce what changed off, on, on, off (so a drift over the scenario, other load
/// on the machine, weighs on both alike); with them on a client follows the webserver's events (as
/// a live page does, so the notifications are listened to). The rounds' mean and p99 and the tasks
/// a second, with over without.
#[test]
fn stress_15_change_signals() {
    change_signals("15_change_signals", Backend::Postgres);
}

/// Scenario 15b: as 15, on SQLite through `schedr standalone` (scenario 9's load), the
/// triggers there writing the `changes` table: switched off for the runs without, as
/// `[database] change_notifications = false` leaves them (each still reads the switch).
#[test]
fn stress_15b_change_signals_sqlite() {
    change_signals("15b_change_signals_sqlite", Backend::Sqlite);
}

/// Scenario 15c: as 15, with scenario 13's load (Python tasks passing outputs on, spawned): a
/// load bound by the CPU, where the triggers' work at commit competes with the tasks' starts
/// rather than hiding behind the disk's flush as with 15's `sleep` commands.
#[test]
fn stress_15c_change_signals_python() {
    change_signals("15c_change_signals_python", Backend::PostgresPython);
}

/// Scenario 15's database and load.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Backend {
    /// Postgres, scenario 1's load.
    Postgres,
    /// SQLite through standalone, scenario 9's load.
    Sqlite,
    /// Postgres, scenario 13's Python tasks, spawned.
    PostgresPython,
}

fn change_signals(scenario: &'static str, backend: Backend) {
    // Before the runs, as every scenario's: the I/O stall it reads spans them, so a stalled
    // runner's ratios are taken for noise and run again (agy's review of R1.5.2d0).
    let mut report = Report::new(scenario);
    let runs: Vec<(bool, SignalRun)> = [false, true, true, false]
        .into_iter()
        .enumerate()
        .map(|(i, on)| (on, signal_load(scenario, i + 1, backend, on)))
        .collect();
    let mean = |on: bool, value: &dyn Fn(&SignalRun) -> f64| {
        let values: Vec<f64> = runs
            .iter()
            .filter(|(o, _)| *o == on)
            .map(|(_, r)| value(r))
            .collect();
        values.iter().sum::<f64>() / f64::from(u32::try_from(values.len()).unwrap())
    };
    let round_mean = |r: &SignalRun| r.rounds.mean();
    let round_p99 = |r: &SignalRun| r.rounds.quantile(0.99);
    let tasks_per_s = |r: &SignalRun| r.done.tasks_per_s;
    let start_p99 = |r: &SignalRun| r.done.start_p99_s;
    for (name, on) in [("without", false), ("with", true)] {
        report.set(
            &format!("round_mean_{name}_ms"),
            mean(on, &round_mean) * 1000.0,
        );
        report.set(&format!("round_p99_{name}_s"), mean(on, &round_p99));
        report.set(&format!("tasks_per_s_{name}"), mean(on, &tasks_per_s));
        report.set(
            &format!("assigned_to_started_p99_{name}_s"),
            mean(on, &start_p99),
        );
    }
    for (i, (on, run)) in runs.iter().enumerate() {
        let name = if *on { "with" } else { "without" };
        report.set(
            &format!("run{}_{name}_round_mean_ms", i + 1),
            run.rounds.mean() * 1000.0,
        );
        report.set(
            &format!("run{}_{name}_tasks_per_s", i + 1),
            run.done.tasks_per_s,
        );
    }
    // The triggers did announce: each run's changes reached the client.
    let events_per_run = mean(true, &|r| r.run_events / r.runs);
    report.at_least("run_events_with_per_run", events_per_run, 1.0);
    // Measured 2026-10-28 (quick, four runs each): on Postgres 1.02 / 1.00 / 0.97, on SQLite
    // 0.94 / 1.17 / 0.98, all within run-to-run noise (two runs alike differed by 8%). The
    // limits catch a change that makes announcing expensive, not the noise: the p99s are
    // bucket edges √2 apart, so 1.5 allows one bucket worse. The round mean's ratio over the
    // nightly runs of 2026-11-05 to 11-10 (15, 15b, 15c: 18 ratios): 0.85 to 1.17, two runs
    // alike differing by up to 31%; 1.15 failed on noise (B166), so 1.3, about three times it:
    // announcing made expensive would cost far more. The tasks a second's ratio over CI's
    // Stress runs of 2026-11-26 to 12-15 (15, 15b, 15c: 17 runs each): 0.93 to 1.09 on
    // Postgres, its plain tasks and its Python tasks alike, so 0.9 there; 0.80 to 1.15 on
    // SQLite (B365: 0.9 failed on that noise), so 0.75 there, under every run measured.
    report.at_most(
        "round_mean_ratio",
        mean(true, &round_mean) / mean(false, &round_mean).max(1e-6),
        1.3,
    );
    report.at_most(
        "round_p99_ratio",
        mean(true, &round_p99) / mean(false, &round_p99).max(1e-6),
        1.5,
    );
    report.at_least(
        "tasks_per_s_ratio",
        mean(true, &tasks_per_s) / mean(false, &tasks_per_s).max(1e-6),
        match backend {
            Backend::Postgres | Backend::PostgresPython => 0.9,
            Backend::Sqlite => 0.75,
        },
    );
    report.finish(String::new);
}

/// One run of scenario 15's load, and what it measured.
struct SignalRun {
    rounds: Rounds,
    done: load::Throughput,
    runs: f64,
    run_events: f64,
}

/// Run `number` of scenario 15's load (1's on Postgres, 9's on SQLite, 13's Python) on a database
/// of its own, the change triggers `on` or not; with them on, a client follows `GET
/// /api/v1/changes` meanwhile, counting `run` events.
fn signal_load(scenario: &str, number: usize, backend: Backend, on: bool) -> SignalRun {
    let mut stress = Stress::new(match backend {
        Backend::Postgres | Backend::PostgresPython => Some(postgres_database()),
        Backend::Sqlite => None,
    });
    let size = stress.size;
    let name = format!(
        "{scenario}_run{number}_{}",
        if on { "with" } else { "without" }
    );
    let mut report = Report::new(Box::leak(name.into_boxed_str()));
    if !on {
        match backend {
            Backend::Postgres | Backend::PostgresPython => {
                for table in ["runs", "task_instances", "attempts", "dags", "workers"] {
                    stress
                        .db
                        .execute(&format!("ALTER TABLE {table} DISABLE TRIGGER USER"));
                }
            }
            // As `[database] change_notifications = false` leaves it: the triggers there, each
            // reading the switch.
            Backend::Sqlite => stress.db.execute("UPDATE changes_switch SET notify = 0"),
        }
    }
    let master = match backend {
        Backend::Postgres | Backend::PostgresPython => "master",
        Backend::Sqlite => "standalone",
    };
    let mut dags = match backend {
        Backend::Postgres => command_dags(
            &stress,
            "many",
            size.n(50, 1000),
            size.n(10, 15),
            "sleep 0.1",
            0,
        ),
        Backend::Sqlite => command_dags(&stress, "lite", size.n(20, 100), 10, "sleep 0.1", 0),
        Backend::PostgresPython => (1..=size.n(20, 200))
            .map(|i| {
                let id = format!("py{i:04}");
                stress.write_dag(&id, &python_dag(&id));
                id
            })
            .collect(),
    };
    match backend {
        Backend::Postgres => {
            dags.extend(command_dags(
                &stress,
                "wide",
                1,
                size.n(200, 5000),
                "sleep 0.1",
                0,
            ));
            stress.start_core("master", &[]);
            stress.start_workers(size.n(2, 8), size.n(4, 8), &[]);
        }
        Backend::Sqlite => {
            let mut env = load::ROLE_ENV.to_vec();
            env.push(("SCHEDR_CONFIG__WORKER__SLOTS", "8"));
            stress
                .cluster
                .start_args("standalone", &["standalone", "--migrate"], &env);
        }
        // As scenario 13: spawned, 4 slots a worker.
        Backend::PostgresPython => {
            stress.start_core("master", &[]);
            stress.start_workers(size.n(2, 8), 4, &[]);
        }
    }
    stress.wait_for_dags(dags.len(), 10 * MINUTE);
    let scrape = |stress: &Stress| {
        let (status, body) = stress.cluster.ops_get(master, "/metrics");
        assert_eq!(status, 200, "{master}'s metrics: {body}");
        Rounds::scraped(&body)
    };
    let stop = Arc::new(AtomicBool::new(false));
    let follower = on.then(|| follow_events(&stress.cluster.api, Arc::clone(&stop)));
    let before = scrape(&stress);
    stress.trigger(&dags, 1);
    stress.wait_for_runs(dags.len(), size.time(20 * MINUTE, 90 * MINUTE), |_| {});
    let rounds = scrape(&stress).since(&before);
    stop.store(true, Ordering::Relaxed);
    let run_events = follower.map_or(0.0, |f| f.join().unwrap());
    let done = stress.throughput();
    report.set("tasks_per_s", done.tasks_per_s);
    report.set("round_mean_ms", rounds.mean() * 1000.0);
    report.set("run_events", run_events);
    let runs = f64::from(u32::try_from(stress.db.runs()).unwrap());
    finish(&stress, report, &["success"]);
    SignalRun {
        rounds,
        done,
        runs,
        run_events,
    }
}

/// Follows the webserver's `GET /api/v1/changes` (the API's `http://host:port`) until `stop`,
/// counting its `run` events.
fn follow_events(api: &str, stop: Arc<AtomicBool>) -> std::thread::JoinHandle<f64> {
    use std::io::{Read as _, Write as _};
    let address = api
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_owned();
    std::thread::spawn(move || {
        let mut stream = std::net::TcpStream::connect(&address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        write!(
            stream,
            "GET /api/v1/changes HTTP/1.1\r\nHost: {address}\r\nAccept: text/event-stream\r\n\r\n"
        )
        .unwrap();
        let (mut events, mut tail) = (0_u32, Vec::new());
        let mut buffer = [0_u8; 16 * 1024];
        while !stop.load(Ordering::Relaxed) {
            match stream.read(&mut buffer) {
                Ok(0) => break,
                Ok(read) => {
                    // Counted over what was read, with the end of the last read in front (an
                    // event's name cut between reads).
                    tail.extend_from_slice(&buffer[..read]);
                    let text = String::from_utf8_lossy(&tail).into_owned();
                    let whole = text.rfind('\n').map_or(0, |at| at + 1);
                    events += u32::try_from(text[..whole].matches("event: run").count()).unwrap();
                    tail = text.as_bytes()[whole..].to_vec();
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) => {}
                Err(e) => panic!("the events stream failed: {e}"),
            }
        }
        f64::from(events)
    })
}

const SETTLE: Duration = Duration::from_secs(20);

/// The master's rounds over the next `window` (named `name`), after [`SETTLE`]: the
/// difference of its tick histogram between two scrapes. Broken in `report` unless rounds
/// were counted and each of the `busy` DAGs had a scheduled run in it.
fn rounds_over(
    stress: &Stress,
    report: &mut Report,
    name: &str,
    window: Duration,
    busy: usize,
) -> Rounds {
    std::thread::sleep(SETTLE);
    let scrape = || {
        let (status, body) = stress.cluster.ops_get("master", "/metrics");
        assert_eq!(status, 200, "the master's metrics: {body}");
        Rounds::scraped(&body)
    };
    let started = check::now_s();
    let before = scrape();
    std::thread::sleep(window);
    let after = scrape();
    for (at, scraped) in [("start", &before), ("end", &after)] {
        report.set(&format!("{name}_busy_dags_at_{at}"), scraped.dags.0);
        report.set(&format!("{name}_quiet_dags_at_{at}"), scraped.dags.1);
    }
    let rounds = after.since(&before);
    if rounds.count < 1.0 || rounds.buckets.is_empty() {
        report.broken(vec![format!(
            "no rounds counted in the {name} window ({} before, {} after: did the master restart?)",
            before.count, after.count
        )]);
    }
    let fired = stress.db.count(&format!(
        "SELECT COUNT(DISTINCT dag_id) FROM runs WHERE kind = 'scheduled' AND {} >= {started}",
        stress.db.epoch("triggered_at")
    ));
    if fired < i64::try_from(busy).unwrap() {
        report.broken(vec![format!(
            "{fired} of the {busy} busy DAGs fired in the {name} window"
        )]);
    }
    rounds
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
fn limited_dag(id: &str, width: usize) -> String {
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
fn timed_check(report: &mut Report, name: &str, fork: bool, concurrency: u32, files: usize) -> f64 {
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
fn plain_pokes_dag(id: &str, gate: &std::path::Path, count: usize) -> String {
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
fn response_times(stress: &Stress, report: &mut Report, opened: f64) {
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
fn sensors_dag(id: &str, gate: &std::path::Path, count: usize, pokes: usize) -> String {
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

/// A DAG `id` whose `@trigger.poke` finds nothing each second: it only reports `TriggerPoked`
/// (with every heartbeat), never starts a run.
fn idle_poke_dag(id: &str) -> String {
    format!(
        r#"from datetime import timedelta

from schedr import CommandOperator, Dag, Event, trigger


@trigger.poke(every=timedelta(seconds=1))
async def nothing(after: str | None) -> list[Event[int]]:
    return []


with Dag("{id}", trigger=nothing()):
    CommandOperator("c", "true")
"#
    )
}

/// A DAG `id` whose `@trigger` yields `count` events, one each `every` seconds (its data and
/// `at` the wall time it was found), then waits; each event starts a run of one command task
/// `work`.
fn firing_dag(id: &str, count: usize, every: f64, work: &str) -> String {
    format!(
        r#"import asyncio
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime

from schedr import CommandOperator, Dag, Event, trigger


@trigger
async def ticks(after: str | None) -> AsyncIterator[Event[float]]:
    start = 0 if after is None else int(after) + 1
    for n in range(start, {count}):
        yield Event(f"{{n:06}}", time.time(), at=datetime.now(UTC))
        await asyncio.sleep({every})
    await asyncio.sleep(86400)


with Dag("{id}", trigger=ticks()):
    CommandOperator("c", "{work}")
"#
    )
}

/// The count in the environment variable `name`, or `default`.
fn count_from_env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .map_or(default, |v| v.parse().unwrap())
}

/// Each trigger's own pace and how far apart they began (M5.2h2): a span stretched by triggers
/// starting late isn't a slow event path.
fn trigger_paces(db: &crate::check::Db, report: &mut Report) {
    let firsts = db.floats(&format!(
        "SELECT MIN({}) FROM events GROUP BY dag_id",
        db.epoch("received_at")
    ));
    let spread = firsts.iter().copied().fold(f64::NAN, f64::max)
        - firsts.iter().copied().fold(f64::NAN, f64::min);
    report.set("trigger_start_spread_s", spread);
    let rates = db.floats(&format!(
        "SELECT (COUNT(*) - 1) / NULLIF(MAX({e}) - MIN({e}), 0) FROM events \
         GROUP BY dag_id HAVING COUNT(*) > 1",
        e = db.epoch("received_at")
    ));
    report.set("trigger_rate_p50", quantile(&rates, 0.5));
    // Where the spread is: the master giving the triggers to workers, or each one's way from
    // there to its first event (its watcher host, its DAG file imported).
    let assigned = db.floats(&format!(
        "SELECT {} FROM trigger_progress p WHERE p.started_at IS NOT NULL \
         AND EXISTS (SELECT 1 FROM events e WHERE e.dag_id = p.dag_id)",
        db.epoch("p.started_at")
    ));
    report.set(
        "trigger_assign_spread_s",
        assigned.iter().copied().fold(f64::NAN, f64::max)
            - assigned.iter().copied().fold(f64::NAN, f64::min),
    );
    let to_first = db.floats(&format!(
        "SELECT MIN({}) - {} FROM events e JOIN trigger_progress p ON p.dag_id = e.dag_id \
         WHERE p.started_at IS NOT NULL GROUP BY e.dag_id, p.started_at",
        db.epoch("e.received_at"),
        db.epoch("p.started_at")
    ));
    report.set("trigger_assign_to_event_p50_s", quantile(&to_first, 0.5));
    // How long the master took to apply each `dags unpause` (the CLI waits for it, polling).
    let decided = db.floats(&format!(
        "SELECT {} - {} FROM commands WHERE kind = 'unpause_dag' AND decided_at IS NOT NULL",
        db.epoch("decided_at"),
        db.epoch("requested_at")
    ));
    report.set("unpause_decided_p50_s", quantile(&decided, 0.5));
    report.set(
        "unpause_decided_max_s",
        decided.iter().copied().fold(f64::NAN, f64::max),
    );
    report.set(
        "trigger_assign_to_event_max_s",
        to_first.iter().copied().fold(f64::NAN, f64::max),
    );
}

/// Scenario 24's triggers switched on: the pokes first, then the firing ones all at once, so
/// they fire together (one after another, 16 at a time, spread their starts over 30 s); each
/// stage timed.
fn switch_on(stress: &Stress, idle: &[String], fires: &[String], report: &mut Report) {
    let unpausing = std::time::Instant::now();
    stress.trigger(idle, 0);
    report.set("unpause_idle_s", unpausing.elapsed().as_secs_f64());
    let unpausing = std::time::Instant::now();
    stress.trigger_together(fires, 0);
    report.set("unpause_firing_s", unpausing.elapsed().as_secs_f64());
}

/// How often each of `firing` triggers fires, and how many events, for 100 events a second in
/// all over `lasting`.
fn firing_pace(firing: usize, lasting: Duration) -> (f64, usize) {
    #[expect(clippy::cast_precision_loss, reason = "a few dozen triggers")]
    let every = firing.max(1) as f64 / 100.0;
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "a few thousand events"
    )]
    let events_each = (lasting.as_secs_f64() / every).round() as usize;
    (every, events_each)
}

/// Scenario 24 (M5.2f): many DAG triggers beside a task load. Idle `@trigger.poke`s fill the
/// watcher slots, each reporting `TriggerPoked` with every heartbeat; `@trigger`s fire steadily,
/// together offering 100 events a second (M5.2h2: more than one event in flight a trigger
/// lets out; was 20), each event a run of one task; scenario 1's kind of DAGs run beside them. It measures how long
/// trigger messages hold the master's lock, events a second, an event's way to its run and to
/// its task's start, and the tasks a second of it all. `SCHEDR_STRESS_POKES` and
/// `SCHEDR_STRESS_FIRING` set the counts (0: none of that kind), for a comparison.
#[test]
fn stress_24_many_triggers() {
    let mut stress = Stress::new(Some(postgres_database()));
    let size = stress.size;
    let mut report = Report::new("24_many_triggers");
    let pokes = count_from_env("SCHEDR_STRESS_POKES", size.n(100, 500));
    let firing = count_from_env("SCHEDR_STRESS_FIRING", size.n(10, 50));
    let (every, events_each) = firing_pace(
        firing,
        size.time(Duration::from_secs(15), Duration::from_secs(60)),
    );
    let work = crate::check::marked(&stress.marks, "sleep 0.1");
    let mut idle = Vec::new();
    for i in 1..=pokes {
        let id = format!("idle{i:04}");
        stress.write_dag(&id, &idle_poke_dag(&id));
        idle.push(id);
    }
    let mut fires = Vec::new();
    for i in 1..=firing {
        let id = format!("fires{i:04}");
        stress.write_dag(&id, &firing_dag(&id, events_each, every, &work));
        fires.push(id);
    }
    let load = command_dags(&stress, "load", size.n(25, 500), 10, "sleep 0.1", 0);
    stress.start_core("master", &[]);
    stress.start_workers(size.n(2, 8), size.n(4, 8), &[]);
    stress.wait_for_dags(idle.len() + fires.len() + load.len(), 10 * MINUTE);
    let started = std::time::Instant::now();
    switch_on(&stress, &idle, &fires, &mut report);
    stress.trigger(&load, 1);
    let runs = firing * events_each + load.len();
    stress.wait_for_runs(runs, size.time(20 * MINUTE, 90 * MINUTE), |_| {});
    let wall = started.elapsed().as_secs_f64();
    report.set("all_done_s", wall);
    #[expect(clippy::cast_precision_loss, reason = "a few thousand")]
    {
        report.set("pokes", pokes as f64);
        report.set("firing", firing as f64);
    }
    // 7 s (the user, 2026-11-27, M5.3e): its slow rounds wait for the core's lock behind workers'
    // turns and trigger passes queued during the burst (the full run on CI: 4.1 s at p99).
    stress.measure_rounds_within(&mut report, "master", 1.0, 7.0);
    // An event's way: found on the worker (its own wall time, `at`), received by the master, its
    // run made, its task started (one machine: one wall clock).
    let db = &stress.db;
    let received = db.floats(&format!(
        "SELECT {} - {} FROM events WHERE at IS NOT NULL",
        db.epoch("received_at"),
        db.epoch("at")
    ));
    let to_run = db.floats(&format!(
        "SELECT {} - {} FROM runs r JOIN events e ON e.dag_id = r.dag_id \
         AND e.key = r.event->>'key' WHERE e.at IS NOT NULL",
        db.epoch("r.triggered_at"),
        db.epoch("e.at")
    ));
    let to_start = db.floats(&format!(
        "SELECT {} - {} FROM attempts a JOIN task_instances t ON t.id = a.task_instance_id \
         JOIN runs r ON r.id = t.run_id JOIN events e ON e.dag_id = r.dag_id \
         AND e.key = r.event->>'key' WHERE e.at IS NOT NULL AND a.started_at IS NOT NULL",
        db.epoch("a.started_at"),
        db.epoch("e.at")
    ));
    for (values, key) in [
        (&received, "event_received"),
        (&to_run, "event_to_run"),
        (&to_start, "event_to_started"),
    ] {
        report.set(&format!("{key}_p50_s"), quantile(values, 0.5));
        report.set(&format!("{key}_p99_s"), quantile(values, 0.99));
    }
    let span = db.floats(&format!(
        "SELECT MAX({}) - MIN({}) FROM events",
        db.epoch("received_at"),
        db.epoch("received_at")
    ));
    trigger_paces(db, &mut report);
    let events = db.count("SELECT COUNT(*) FROM events");
    #[expect(clippy::cast_precision_loss, reason = "a few thousand events")]
    report.set(
        "events_per_s",
        events as f64 / span.first().copied().unwrap_or(0.0).max(0.001),
    );
    // How long trigger messages held the lock, beside the rest (sums over the whole run).
    let (_, metrics) = stress.cluster.ops_get("master", "/metrics");
    let sum = |series: &str| gauge(&metrics, series);
    let part = |part: &str, what: &str| {
        sum(&format!(
            "schedr_master_turn_part_seconds_{what}{{part=\"{part}\"}}"
        ))
    };
    let trigger_messages = part("triggers", "count");
    report.set("trigger_messages", trigger_messages);
    report.set("trigger_lock_s", part("triggers", "sum"));
    report.set("rest_lock_s", part("rest", "sum"));
    report.set("rounds_s", sum("schedr_master_tick_duration_seconds_sum"));
    report.set("trigger_lock_share", part("triggers", "sum") / wall);
    // A poke's reports ride in the heartbeat (M5.2f): only events are trigger messages.
    if firing > 0 && trigger_messages == 0.0 {
        report.broken(vec!["no trigger message timed".to_owned()]);
    }
    let wanted = i64::try_from(firing * events_each).unwrap();
    if events < wanted {
        report.broken(vec![format!("{events} events of {wanted}")]);
    }
    finish(&stress, report, &["success"]);
}

/// Scenario 6c: the statements outside a transaction (the lease's, the schema's, the change
/// notifications' check) from two processes' pools at once through `PgBouncer` in transaction
/// mode (B264): unnamed, each was sent in two syncs, and the pooler could bind one on another
/// server connection, the other client's statement there: a panic decoding a row, or
/// "unnamed prepared statement does not exist". Each now runs in a transaction of its own.
#[test]
fn stress_06c_pgbouncer_statements_outside_a_transaction() {
    let direct = postgres_database();
    let bounced = through_pgbouncer(&direct);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let failures = runtime.block_on(async {
        schedr_db::Database::connect(&direct)
            .await
            .unwrap()
            .migrate()
            .await
            .unwrap();
        let mut tasks = Vec::new();
        for _ in 0..2 {
            let db = schedr_db::Database::connect(&bounced).await.unwrap();
            db.create_lease_table().await.unwrap();
            for kind in 0..4 {
                let db = db.clone();
                tasks.push(tokio::spawn(async move {
                    let mut failed = Vec::new();
                    for _ in 0..300 {
                        let done = match kind {
                            0 => db.schema_status().await.map(drop),
                            1 => db
                                .renew_lease("nobody", 1, Duration::from_secs(30))
                                .await
                                .map(drop),
                            2 => db.lease_holder().await.map(drop),
                            _ => db.change_notifications().await.map(drop),
                        };
                        if let Err(error) = done {
                            failed.push(error.to_string());
                        }
                    }
                    failed
                }));
            }
        }
        let mut failures = Vec::new();
        for task in tasks {
            match task.await {
                Ok(failed) => failures.extend(failed),
                Err(panic) => failures.push(format!("a task panicked: {panic}")),
            }
        }
        failures
    });
    assert!(
        failures.is_empty(),
        "{} failures, first: {:?}",
        failures.len(),
        failures.first()
    );
}

/// Scenario 25 (M5.2i12): scenario 1's shape (in the full profile at a quarter of its size,
/// [`Load::quarter`]) run six times on the same machine, each on a fresh cluster, so an extension
/// task's cost is read apart from its work's: plain command tasks (`_plain`, scenario 1's); Python
/// `@task`s sleeping as long (`_python`: an interpreter per task, no extension), and the same
/// forked from the workers' fork servers (`_python_forked`, M5.2i13); extension tasks all the
/// dummy's Python plugin doing what the run below does (`_extension_python`, M5.2i13: a plugin in
/// Python beside a `@task`); extension tasks that only return (`_noop`: the extension's own floor:
/// the plugin's start, its hello, the service's connection, its end); and extension tasks doing
/// what real plugins do (this one): half the dummy's Python plugin, half a shell script through
/// `schedr extension shell`, each reporting a status, a link, a metric point and a notification,
/// the dummy calling its service. Beside it: the master's extension queries (decision 521), what
/// was stored of the reports, each plugin's run, and the extension page's reads under that load.
#[test]
fn stress_25_extension_throughput() {
    let plain = throughput(
        postgres_database(),
        "25_extension_throughput_plain",
        false,
        Load::quarter,
        5.0,
    );
    let python = sleeping_tasks("25_extension_throughput_python", Work::Python);
    let forked = sleeping_tasks("25_extension_throughput_python_forked", Work::PythonForked);
    let extension_python = sleeping_tasks(
        "25_extension_throughput_extension_python",
        Work::ExtensionPython,
    );
    let noop = sleeping_tasks("25_extension_throughput_noop", Work::ExtensionNoop);
    let mut stress = Stress::new(Some(postgres_database()));
    let size = stress.size;
    let mut report = Report::new("25_extension_throughput");
    let dags = work_cluster(&mut stress, Work::Extension, &mut report);
    let reads = std::cell::RefCell::new(Vec::new());
    stress.wait_for_runs(dags, size.time(20 * MINUTE, 90 * MINUTE), |stress| {
        // The extension's page under load, as a person watching it reads it.
        for path in [
            "/api/v1/extensions/dummy",
            "/api/v1/extensions/dummy/metrics?range=1h",
        ] {
            let began = std::time::Instant::now();
            if stress.cluster.api_get(path).is_some() {
                reads.borrow_mut().push(began.elapsed().as_secs_f64());
            }
        }
    });
    stress.measure(&mut report, "master", 1.0);
    let tasks_per_s = report.get("tasks_per_s").unwrap_or(0.0);
    for (name, baseline) in [
        ("plain", plain),
        ("python", python),
        ("python_forked", forked),
        ("extension_python", extension_python),
        ("noop", noop),
    ] {
        report.set(&format!("{name}_tasks_per_s"), baseline);
        report.set(
            &format!("tasks_per_s_vs_{name}"),
            tasks_per_s / baseline.max(1e-9),
        );
    }
    let reads = reads.into_inner();
    report.set(
        "page_reads",
        f64::from(u32::try_from(reads.len()).unwrap_or(u32::MAX)),
    );
    report.set("page_read_p50_s", quantile(&reads, 0.5));
    report.at_most("page_read_p99_s", quantile(&reads, 0.99), 10.0);
    extension_figures(&stress, &mut report, Work::Extension);
    finish(&stress, report, &["success"]);
}

/// What scenario 25's variants run in each task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Work {
    /// A Python `@task` sleeping 0.1 s.
    Python,
    /// The same, the workers' fork servers on.
    PythonForked,
    /// An extension task reporting as real plugins do, then sleeping 0.1 s, all the dummy's
    /// Python plugin.
    ExtensionPython,
    /// An extension task that only returns.
    ExtensionNoop,
    /// An extension task reporting as real plugins do, then sleeping 0.1 s.
    Extension,
}

/// Scenario 1's cluster and its DAGs at [`Load::quarter`], every task `work`: the DAGs' count.
fn work_cluster(stress: &mut Stress, work: Work, report: &mut Report) -> usize {
    let size = stress.size;
    if !matches!(work, Work::Python | Work::PythonForked) {
        let config = extension_config(stress);
        let path = stress.cluster.dir.path().join("config.toml");
        let mut text = std::fs::read_to_string(&path).unwrap();
        text.push_str(&config);
        std::fs::write(&path, text).unwrap();
    }
    let load = Load::quarter(size);
    let mut dags = work_dags(stress, "many", load.dags, load.tasks_each, work);
    dags.extend(work_dags(stress, "wide", 1, load.wide, work));
    let python = support::python();
    let fork_env = [
        ("SCHEDR_CONFIG__INTERPRETERS__PYTHON__PATH", python.as_str()),
        ("SCHEDR_CONFIG__INTERPRETERS__PYTHON__FORK_SERVER", "true"),
    ];
    let env: &[(&str, &str)] = if work == Work::PythonForked {
        &fork_env
    } else {
        &[]
    };
    stress.start_core("master", &[]);
    stress.start_workers(size.n(2, 8), size.n(4, 8), env);
    let parsed = stress.wait_for_dags(dags.len(), 10 * MINUTE);
    report.set("parse_all_s", parsed.as_secs_f64());
    stress.trigger(&dags, 1);
    dags.len()
}

/// One of scenario 25's baselines, `work` on scenario 1's shape: its tasks a second.
fn sleeping_tasks(name: &'static str, work: Work) -> f64 {
    let mut stress = Stress::new(Some(postgres_database()));
    let size = stress.size;
    let mut report = Report::new(name);
    let dags = work_cluster(&mut stress, work, &mut report);
    stress.wait_for_runs(dags, size.time(20 * MINUTE, 90 * MINUTE), |_| {});
    // A baseline: its rate is what it's for, its rounds not limited (B293).
    stress.measure_baseline(&mut report, "master", 1.0);
    if matches!(work, Work::ExtensionNoop | Work::ExtensionPython) {
        extension_figures(&stress, &mut report, work);
    }
    if work == Work::PythonForked {
        // Forked, not spawned for want of a fork server (agy's review: else the run measures
        // spawned tasks under the forked name), as scenario 13 checks.
        let attempts = stress.db.count("SELECT COUNT(*) FROM attempts");
        let forked = stress
            .db
            .count("SELECT COUNT(*) FROM attempts WHERE start_method = 'fork'");
        #[expect(
            clippy::cast_precision_loss,
            reason = "a share of a few thousand attempts"
        )]
        let share = forked as f64 / attempts.max(1) as f64;
        report.at_least("fork_share", share, 0.99);
    }
    let tasks_per_s = report.get("tasks_per_s").unwrap_or(0.0);
    finish(&stress, report, &["success"]);
    tasks_per_s
}

/// The extensions scenario 25 runs: the dummy's Python plugin and its service, and a shell
/// script, each declaring the metric and the notification its tasks report.
fn extension_config(stress: &Stress) -> String {
    let python = support::python();
    let dummy = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/extensions/dummy/schedr-ext-dummy")
        .canonicalize()
        .unwrap();
    let script = stress.cluster.dir.path().join("stress-ext.sh");
    let bin = support::BINARY;
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\nset -eu\n\
             case \"$(cat)\" in *noop*) exit 0;; esac\n\
             {bin} task-ctx status working --progress 0.5\n\
             {bin} task-ctx link Job \"https://example.invalid/$SCHEDR_RUN_ID\"\n\
             {bin} task-ctx extension metric steps 1 --label step=shell\n\
             {bin} task-ctx extension notify job_done --text done\n\
             sleep 0.1\n\
             {bin} task-ctx extension output set 1\n"
        ),
    )
    .unwrap();
    std::process::Command::new("chmod")
        .args(["+x", &script.display().to_string()])
        .status()
        .unwrap();
    let dummy = dummy.display();
    let script = script.display();
    format!(
        "\n[extensions.dummy]\ncommand = [\"{python}\", \"{dummy}\"]\n\
         service = [\"{python}\", \"{dummy}\", \"--service\"]\nversions = [\"1.0\"]\n\
         \n[extensions.shellstress]\ncommand = [\"{bin}\", \"extension\", \"shell\", \"--\", \
         \"{script}\"]\nversions = [\"1.0\"]\nmetrics = [{{name = \"steps\", kind = \
         \"counter\", help = \"Steps done\", labels = [{{name = \"step\"}}]}}]\n\
         notifications = [{{name = \"job_done\", help = \"A task done\"}}]\n"
    )
}

/// `count` DAGs `<prefix>0001`, … of `tasks` tasks each doing `work`: for extension tasks,
/// every other one the dummy's, the rest the shell script's (all the dummy's for
/// `ExtensionPython`); their IDs.
fn work_dags(stress: &Stress, prefix: &str, count: usize, tasks: usize, work: Work) -> Vec<String> {
    (1..=count)
        .map(|i| {
            let id = format!("{prefix}{i:04}");
            let source = match work {
                Work::Python | Work::PythonForked => format!(
                    r#"import time

from schedr import Dag, task

@task
def work(k: int) -> int:
    time.sleep(0.1)
    return k

with Dag("{id}"):
    for k in range({tasks}):
        work.override(task_id=f"e{{k:04}}")(k)
"#
                ),
                Work::ExtensionNoop | Work::Extension | Work::ExtensionPython => {
                    let (dummy, shell) = if work == Work::ExtensionNoop {
                        ("[{\"return\": 1}]", "{\"noop\": True}")
                    } else {
                        ("STEPS", "{}")
                    };
                    let python_only = if work == Work::ExtensionPython {
                        "True"
                    } else {
                        "False"
                    };
                    format!(
                        r#"from schedr import Dag, ExtensionTask

STEPS = [
    {{"status": ["working", 0.5]}},
    {{"link": ["Job", "https://example.invalid/job"]}},
    {{"metric": ["steps", 1, {{"step": "python"}}]}},
    {{"notify": ["job_done", "done", {{}}]}},
    {{"service": ["count", {{}}]}},
    {{"sleep": 0.1}},
    {{"return": 1}},
]

with Dag("{id}"):
    for k in range({tasks}):
        if {python_only} or k % 2 == 0:
            ExtensionTask(f"e{{k:04}}", name="dummy", version="1.0", payload={dummy})
        else:
            ExtensionTask(f"e{{k:04}}", name="shellstress", version="1.0", payload={shell})
"#
                    )
                }
            };
            stress.write_dag(&id, &source);
            id
        })
        .collect()
}

/// What the master stored of the extensions' reports and how long its queries took: rows a
/// second over the run, the minute samples the points were folded into, the reports dropped, and
/// each query's p99 and total. Each plugin's run apart: the dummy's Python (all of them for
/// `ExtensionPython`) and the shell script's.
fn extension_figures(stress: &Stress, report: &mut Report, work: Work) {
    let span = stress
        .db
        .floats(&format!(
            "SELECT ({}) - ({}) FROM (SELECT MIN(started_at) AS a, MAX(ended_at) AS b \
             FROM attempts) t",
            stress.db.epoch("b"),
            stress.db.epoch("a")
        ))
        .first()
        .copied()
        .unwrap_or(0.0)
        .max(1e-9);
    #[expect(clippy::cast_precision_loss, reason = "row counts, far below 2^52")]
    let count = |sql: &str| stress.db.count(sql) as f64;
    let tasks = count("SELECT COUNT(*) FROM attempts WHERE status = 'success'");
    let statuses = count("SELECT COUNT(*) FROM attempt_statuses");
    let links = count("SELECT COUNT(*) FROM attempt_links");
    let events = count("SELECT COUNT(*) FROM extension_events");
    report.set("statuses_stored", statuses);
    report.set("links_stored", links);
    report.set("events_stored", events);
    report.set("reports_per_s", (statuses + links + events) / span);
    report.set(
        "sample_rows",
        count("SELECT COUNT(*) FROM extension_samples"),
    );
    report.set("tasks_succeeded", tasks);
    // Each plugin's run on its worker: the dummy's Python (even task numbers) and the shell
    // script's (odd), where the gap with plain tasks is spent.
    let kinds: &[(&str, &str)] = if work == Work::ExtensionPython {
        &[("python", "'0','1','2','3','4','5','6','7','8','9'")]
    } else {
        &[
            ("python", "'0','2','4','6','8'"),
            ("shell", "'1','3','5','7','9'"),
        ]
    };
    for (kind, digits) in kinds {
        let runs = stress.db.floats(&format!(
            "SELECT ({}) - ({}) FROM attempts a JOIN task_instances ti \
             ON ti.id = a.task_instance_id WHERE a.ended_at IS NOT NULL \
             AND substr(ti.task_id, 5, 1) IN ({digits})",
            stress.db.epoch("a.ended_at"),
            stress.db.epoch("a.started_at")
        ));
        report.set(&format!("run_{kind}_p50_s"), quantile(&runs, 0.5));
        report.set(&format!("run_{kind}_p99_s"), quantile(&runs, 0.99));
    }
    let (_, metrics) = stress.cluster.ops_get("master", "/metrics");
    // Before decision 521, the attempt's read and its status or link were timed apart.
    for query in [
        "attempt", "statuses", "links", "reports", "seen", "series", "minutes", "events",
    ] {
        let labels = format!("query=\"{query}\"");
        report.set(
            &format!("query_{query}_p99_s"),
            check::labelled_quantile(
                &metrics,
                "schedr_master_extension_query_seconds",
                &labels,
                0.99,
            ),
        );
        report.set(
            &format!("query_{query}_total_s"),
            metric_value(
                &metrics,
                &format!("schedr_master_extension_query_seconds_sum{{{labels}}}"),
            ),
        );
    }
    for reason in ["full", "failed", "slow", "many"] {
        report.set(
            &format!("dropped_{reason}"),
            metric_value(
                &metrics,
                &format!("schedr_master_extension_reports_dropped_total{{reason=\"{reason}\"}}"),
            ),
        );
    }
}

/// The value of the `/metrics` line that starts with `series` (its name and labels), or 0.
fn metric_value(metrics: &str, series: &str) -> f64 {
    metrics
        .lines()
        .find_map(|line| line.strip_prefix(series)?.trim().parse().ok())
        .unwrap_or(0.0)
}
