//! The masters and the database: failover, a stall, `PgBouncer`, a rolling restart, code churn.

use super::*;

/// Two masters reached through a proxy that follows the ready one, as a Service would; the
/// workers' master URL.
pub(super) struct Masters {
    proxy: Proxy,
    list: Arc<Mutex<Vec<(SocketAddr, SocketAddr)>>>,
    stop: Arc<AtomicBool>,
    follower: Option<std::thread::JoinHandle<()>>,
}

impl Masters {
    pub(super) fn new() -> Self {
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

    pub(super) fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.proxy.port)
    }

    /// Starts master `name` (its own gRPC port) with `env`, and puts it behind the proxy.
    pub(super) fn start(&self, stress: &mut Stress, name: &str, env: &[(&str, &str)]) {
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
pub(super) const SHORT_LEASE: &[(&str, &str)] = &[
    ("SCHEDR_HIDDEN__MASTER__LEASE_PERIOD", "6s"),
    ("SCHEDR_HIDDEN__DATABASE__QUERY_TIMEOUT", "2s"),
];

/// Waits until the role `name` exits; its exit code.
pub(super) fn exit_code(stress: &mut Stress, name: &str, limit: Duration) -> Option<i32> {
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
pub(super) fn failover(database_url: String, scenario: &'static str, pooled: bool) {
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
