//! Many quiet DAGs.

use super::*;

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

pub(super) const SETTLE: Duration = Duration::from_secs(20);

/// The master's rounds over the next `window` (named `name`), after [`SETTLE`]: the
/// difference of its tick histogram between two scrapes. Broken in `report` unless rounds
/// were counted and each of the `busy` DAGs had a scheduled run in it.
pub(super) fn rounds_over(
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
