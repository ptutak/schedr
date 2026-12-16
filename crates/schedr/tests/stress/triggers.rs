//! Many triggers.

use super::*;

/// A DAG `id` whose `@trigger.poke` finds nothing each second: it only reports `TriggerPoked`
/// (with every heartbeat), never starts a run.
pub(super) fn idle_poke_dag(id: &str) -> String {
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
pub(super) fn firing_dag(id: &str, count: usize, every: f64, work: &str) -> String {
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
pub(super) fn count_from_env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .map_or(default, |v| v.parse().unwrap())
}

/// Each trigger's own pace and how far apart they began (M5.2h2): a span stretched by triggers
/// starting late isn't a slow event path.
pub(super) fn trigger_paces(db: &crate::check::Db, report: &mut Report) {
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
pub(super) fn switch_on(stress: &Stress, idle: &[String], fires: &[String], report: &mut Report) {
    let unpausing = std::time::Instant::now();
    stress.trigger(idle, 0);
    report.set("unpause_idle_s", unpausing.elapsed().as_secs_f64());
    let unpausing = std::time::Instant::now();
    stress.trigger_together(fires, 0);
    report.set("unpause_firing_s", unpausing.elapsed().as_secs_f64());
}

/// How often each of `firing` triggers fires, and how many events, for 100 events a second in
/// all over `lasting`.
pub(super) fn firing_pace(firing: usize, lasting: Duration) -> (f64, usize) {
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
