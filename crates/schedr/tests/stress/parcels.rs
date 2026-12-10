//! Scenarios 27 and 28 (M5.5d5, the user, 2026-12-08): Parcels between two deployments.
//! Deployment `a` sends, `b` takes: tasks on `a` send Parcels (`schedr task-ctx parcels send`)
//! to a depot of `b`, whose DAG a Parcels trigger starts, one run per Parcel. Scenario 27
//! measures the latency (from a send to the run it starts: p50, p95, p99) and the throughput
//! over three paths, one after another: the postman alone, Kafka and RabbitMQ (`a` and `b` in
//! two federations). Scenario 28 sends over Kafka while the harness kills each postman and
//! `b`'s master, each started again. Both check that each Parcel started exactly one run, that
//! every copy was read once its run ended, and that the sender was told of each.
//!
//! The buses as scenario 26 takes them (`SCHEDR_TEST_KAFKA`, `SCHEDR_TEST_RABBITMQ`); `make
//! stress` and the Stress workflow start both for these scenarios.

use std::time::{Duration, Instant};

use crate::check::Report;
use crate::load::{Size, Stress, cli, cli_many};
use crate::messages::{
    ARRIVE_WITHIN, Deployment, Measured, as_f64, postmen_for, record, unpause_calls,
};
use crate::support::BINARY;

/// The paths of scenario 27, in the order they run.
const PATHS: [&str; 3] = ["postman", "kafka", "rabbitmq"];

/// The key of each path's first Parcel, sent alone and waited for before the measured ones, as
/// scenario 26's warm-up message.
const WARM_UP: &str = "warm-up";

/// `b`'s address on `path`: one federation with the postman alone, two over a bus (scenario
/// 26's postmen, `postmen_for`).
fn address_of_b(path: &str) -> &'static str {
    if path == "postman" {
        "stress/stress-b"
    } else {
        "fb/stress-b"
    }
}

/// A sending DAG `id`: `tasks` command tasks, each sending `each` Parcels to `to`'s `depot`,
/// keyed by task and number, its data the time it was sent.
fn sending_dag(id: &str, to: &str, depot: &str, tasks: usize, each: usize) -> String {
    format!(
        r#"from schedr import CommandOperator, Dag

with Dag("{id}"):
    for k in range({tasks}):
        CommandOperator(
            f"s{{k:03}}",
            ["sh", "-c", f'for i in $(seq 1 {each}); do {BINARY} task-ctx parcels send --to {to} --depot {depot} --key k{{k}}-$i --data "{{{{\\"sent\\": $(date +%s.%N)}}}}" > /dev/null || exit 1; done'],
        )
"#
    )
}

/// The taking DAG `id`: a run per Parcel of its depot `depot`, its task `work`, as many at once
/// as the workers take (one at a time by default: 800 runs of a second took 17 minutes).
fn taking_dag(id: &str, depot: &str, work: &str) -> String {
    format!(
        r#"from schedr import CommandOperator, Dag, Depot

box = Depot("{depot}")

with Dag("{id}", trigger=box.parcels("*/*"), max_active_runs=None):
    CommandOperator("took", ["sh", "-c", "{work}"])
"#
    )
}

/// Each Parcel of `dag`'s runs on `taker` from its send to the run it started: the run's
/// `triggered_at` less the time in its data (the Parcel, as a trigger's run brings it).
fn measured(taker: &Stress, dag: &str) -> Measured {
    let of_dag = format!("dag_id = '{dag}' AND event->'data'->>'key' <> '{WARM_UP}'");
    let latencies = taker.db.floats(&format!(
        "SELECT EXTRACT(EPOCH FROM triggered_at)::float8 \
         - (event->'data'->'data'->>'sent')::float8 FROM runs WHERE {of_dag}"
    ));
    let first_sent = taker.db.floats(&format!(
        "SELECT MIN((event->'data'->'data'->>'sent')::float8) FROM runs WHERE {of_dag}"
    ));
    let last_triggered = taker.db.floats(&format!(
        "SELECT EXTRACT(EPOCH FROM MAX(triggered_at))::float8 FROM runs WHERE {of_dag}"
    ));
    let span = match (first_sent.first(), last_triggered.first()) {
        (Some(first), Some(last)) if last > first => last - first,
        _ => f64::NAN,
    };
    let per_s = as_f64(latencies.len()) / span;
    Measured { latencies, per_s }
}

/// Waits until `taker` started `count` runs of `dag`, up to [`ARRIVE_WITHIN`]; at once a
/// failure when `sender`'s run of `sending` ended other than successful.
fn wait_for_taken(taker: &Stress, dag: &str, count: usize, (sender, sending): (&Stress, &str)) {
    let want = i64::try_from(count).unwrap();
    let deadline = Instant::now() + ARRIVE_WITHIN;
    loop {
        let arrived = taker
            .db
            .count(&format!("SELECT COUNT(*) FROM runs WHERE dag_id = '{dag}'"));
        if arrived >= want {
            return;
        }
        let ended_badly = sender.db.count(&format!(
            "SELECT COUNT(*) FROM runs WHERE dag_id = '{sending}' AND state IN ('failed', 'cancelled')"
        ));
        assert!(
            ended_badly == 0,
            "{dag}: {sending} ended without sending everything ({arrived} of {count} arrived)\n{}",
            sender.cluster.logs()
        );
        assert!(
            Instant::now() < deadline,
            "{dag}: {arrived} of {count} Parcels arrived within {ARRIVE_WITHIN:?}\n{}",
            taker.cluster.logs()
        );
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// What must hold once `count` Parcels went to `depot` (`dag` taking them on `b`): one run
/// each, every copy read, and the sender told of each (`delivered` or later). Waits up to
/// `within` for the copies' settling and the receipts, which follow the runs' ends.
fn exactly_once(a: &Stress, b: &Stress, dag: &str, depot: &str, count: usize) -> Vec<String> {
    let want = i64::try_from(count).unwrap();
    let mut broken = Vec::new();
    let runs =
        b.db.count(&format!("SELECT COUNT(*) FROM runs WHERE dag_id = '{dag}'"));
    let parcels = b.db.count(&format!(
        "SELECT COUNT(DISTINCT event->'data'->>'id') FROM runs WHERE dag_id = '{dag}'"
    ));
    if runs != want || parcels != want {
        broken.push(format!(
            "{dag}: {runs} runs for {parcels} Parcels, {want} sent: each Parcel starts one run"
        ));
    }
    let deadline = Instant::now() + Duration::from_mins(5);
    loop {
        let unread = b.db.count(&format!(
            "SELECT COUNT(*) FROM parcel_copies WHERE dag_id = '{dag}' AND state <> 'read'"
        ));
        let untold = a.db.count(&format!(
            "SELECT COUNT(*) FROM parcels_out WHERE depot = '{depot}' AND state IN ('sending', 'expired')"
        ));
        if unread == 0 && untold == 0 {
            break;
        }
        if Instant::now() > deadline {
            broken.push(format!(
                "{dag}: {unread} copies not read after their runs ended, {untold} Parcels \
                 never told `delivered` (or expired)"
            ));
            break;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    broken
}

/// Into `report` how often `a` sent `depot`'s Parcels (`<path>_tries_mean`, `_tries_max`): one
/// each when nothing was lost; more, repeats waiting out their back-off (10 s doubling to 5 min).
fn repeats(report: &mut Report, a: &Stress, path: &str, depot: &str) {
    for (name, of) in [("mean", "AVG"), ("max", "MAX")] {
        let value = a.db.floats(&format!(
            "SELECT {of}(tries)::float8 FROM parcels_out WHERE depot = '{depot}'"
        ));
        report.set(
            &format!("{path}_tries_{name}"),
            value.first().copied().unwrap_or(f64::NAN),
        );
    }
}

/// Into `report` how long `a`'s run of `sending` took (`<path>_sending_s`) and its tasks' most
/// tries (`<path>_sending_tries_max`): a slow send apart from a slow carriage.
fn sending_run(report: &mut Report, a: &Stress, path: &str, sending: &str) {
    let took = a.db.floats(&format!(
        "SELECT EXTRACT(EPOCH FROM ended_at - started_at)::float8 FROM runs \
         WHERE dag_id = '{sending}'"
    ));
    report.set(
        &format!("{path}_sending_s"),
        took.first().copied().unwrap_or(f64::NAN),
    );
    let tries = a.db.floats(&format!(
        "SELECT MAX(t.try_number)::float8 FROM task_instances t JOIN runs r ON r.id = t.run_id \
         WHERE r.dag_id = '{sending}'"
    ));
    report.set(
        &format!("{path}_sending_tries_max"),
        tries.first().copied().unwrap_or(f64::NAN),
    );
}

/// How many Parcels a path sends: `tasks` tasks of `each`.
fn sizes(size: Size) -> (usize, usize) {
    (size.n(4, 8), size.n(50, 250))
}

/// Sends `path`'s warm-up Parcel from `a` and waits for its run on `b`.
fn warm_up(a: &Stress, b: &Stress, path: &str, dag: &str, depot: &str) {
    let call: Vec<String> = [
        "parcels",
        "send",
        "--to",
        address_of_b(path),
        "--depot",
        depot,
        "--key",
        WARM_UP,
        "--data",
        "{\"sent\": 0}",
    ]
    .iter()
    .map(|word| (*word).to_owned())
    .collect();
    let (code, _, err) = cli(&a.cluster.api, &call);
    assert_eq!(code, 0, "{path}: the warm-up Parcel: {err}");
    wait_for_taken(b, dag, 1, (a, "-"));
}

/// The two deployments with each path's sending and taking DAGs, `work` each taking run's
/// task; the taking DAGs unpaused.
fn deployments(paths: &[&str], tasks: usize, each: usize, work: &str) -> (Deployment, Deployment) {
    let size = Size::get();
    let a = Deployment::start("stress-a", size.n(2, 8), size.n(4, 8));
    let b = Deployment::start("stress-b", 2, 8);
    let mut taking = Vec::new();
    for path in paths {
        let depot = format!("orders_{path}");
        a.stress.write_dag(
            &format!("send_{path}"),
            &sending_dag(
                &format!("send_{path}"),
                address_of_b(path),
                &depot,
                tasks,
                each,
            ),
        );
        b.stress.write_dag(
            &format!("take_{path}"),
            &taking_dag(&format!("take_{path}"), &depot, work),
        );
        taking.push(format!("take_{path}"));
    }
    a.stress.wait_for_dags(paths.len(), 10 * crate::MINUTE);
    b.stress.wait_for_dags(paths.len(), 10 * crate::MINUTE);
    b.stress
        .expect_ok(&cli_many(&b.stress.cluster.api, unpause_calls(&taking), 4));
    (a, b)
}

/// Scenario 27: Parcels between two deployments over the postman alone, Kafka and RabbitMQ:
/// each path's latency and throughput, each Parcel taken once.
pub fn parcels(scenario: &'static str) {
    let size = Size::get();
    let (tasks, each) = sizes(size);
    let count = tasks * each;
    let mut report = Report::new(scenario);
    report.set("parcels_each_path", as_f64(count));
    let (a, mut b) = deployments(&PATHS, tasks, each, "true");
    let dir = a.stress.cluster.dir.path().to_owned();
    for path in PATHS {
        let postmen = postmen_for(path, &a, &b, &dir);
        let (dag, depot) = (format!("take_{path}"), format!("orders_{path}"));
        warm_up(&a.stress, &b.stress, path, &dag, &depot);
        a.stress.trigger(&[format!("send_{path}")], 1);
        wait_for_taken(
            &b.stress,
            &dag,
            count + 1,
            (&a.stress, &format!("send_{path}")),
        );
        record(&mut report, path, "parcels", &measured(&b.stress, &dag));
        b.stress
            .wait_for_runs(count + 1, 30 * crate::MINUTE, |_| {});
        report.broken(exactly_once(&a.stress, &b.stress, &dag, &depot, count + 1));
        repeats(&mut report, &a.stress, path, &depot);
        sending_run(&mut report, &a.stress, path, &format!("send_{path}"));
        drop(postmen);
    }
    report.broken(b.stress.db.invariants(&["success"]));
    crate::finish(&a.stress, report, &["success"]);
}

/// Scenarios 28 and 28b: Parcels over `bus` (`kafka`, `rabbitmq`: M5.5e, the user, 2026-12-10)
/// under chaos: as they flow, the sending postman killed and started again, then `b`'s master
/// (holding copies for its runs), then the taking postman; each Parcel still taken once, every
/// copy read, the sender told of each.
pub fn parcels_chaos(scenario: &'static str, bus: &str) {
    let size = Size::get();
    let (tasks, each) = sizes(size);
    let count = tasks * each;
    let mut report = Report::new(scenario);
    report.set("parcels", as_f64(count));
    // A taking run lasts a while, so copies are held as the master dies.
    let (a, mut b) = deployments(&[bus], tasks, each, "sleep 1");
    let dir = a.stress.cluster.dir.path().to_owned();
    let mut postmen = postmen_for(bus, &a, &b, &dir);
    let (dag, depot, send) = (
        format!("take_{bus}"),
        format!("orders_{bus}"),
        format!("send_{bus}"),
    );
    let (dag, depot) = (dag.as_str(), depot.as_str());
    warm_up(&a.stress, &b.stress, bus, dag, depot);
    let began = Instant::now();
    a.stress.trigger(std::slice::from_ref(&send), 1);
    let sending = (&a.stress, send.as_str());
    let at = |part: usize| 1 + count * part / 4;
    wait_for_taken(&b.stress, dag, at(1), sending);
    postmen[0].restart(Duration::from_secs(5));
    report.set("sender_postman_killed_s", began.elapsed().as_secs_f64());
    wait_for_taken(&b.stress, dag, at(2), sending);
    let killed = b.restart_master();
    b.stress.killed.extend(killed);
    report.set("taker_master_killed_s", began.elapsed().as_secs_f64());
    wait_for_taken(&b.stress, dag, at(3), sending);
    postmen[1].restart(Duration::from_secs(5));
    report.set("taker_postman_killed_s", began.elapsed().as_secs_f64());
    wait_for_taken(&b.stress, dag, count + 1, sending);
    b.stress
        .wait_for_runs(count + 1, 30 * crate::MINUTE, |_| {});
    report.set("all_taken_s", began.elapsed().as_secs_f64());
    report.broken(exactly_once(&a.stress, &b.stress, dag, depot, count + 1));
    repeats(&mut report, &a.stress, bus, depot);
    sending_run(&mut report, &a.stress, bus, &send);
    let late = b.stress.db.floats(&format!(
        "SELECT EXTRACT(EPOCH FROM triggered_at)::float8 \
         - (event->'data'->'data'->>'sent')::float8 FROM runs \
         WHERE dag_id = '{dag}' AND event->'data'->>'key' <> '{WARM_UP}'"
    ));
    for (q, name) in [(0.5, "p50"), (0.95, "p95"), (1.0, "max")] {
        report.set(
            &format!("latency_{name}_s"),
            crate::check::quantile(&late, q),
        );
    }
    drop(postmen);
    report.broken(b.stress.db.invariants(&["success"]));
    crate::finish(&a.stress, report, &["success"]);
}
