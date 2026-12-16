//! Throughput: plain runs, messages, Parcels, mixed lengths, a command burst, worker churn.

use super::*;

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
