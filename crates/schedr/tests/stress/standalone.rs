//! A standalone on SQLite, and a soak.

use super::*;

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
pub(super) fn standalone_sqlite(scenario: &'static str, slots: &'static str) {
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
pub(super) fn usage(pid: u32) -> Option<(u64, u64)> {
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
