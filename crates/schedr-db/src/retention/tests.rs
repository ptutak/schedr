use pretty_assertions::assert_eq;
use schedr_model::{Dag, DagId, RunId, TriggerInstanceId, WorkerId};
use serde_json::json;
use sqlx::AssertSqlSafe;

use super::*;
use crate::dags::{DagChange, NewParse};

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

/// A migrated database with DAG `sync` stored; returns it with the version's ID.
async fn with_dag() -> (Database, String) {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "h1",
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w1"),
            parsed_at: ts("2026-01-01T00:00:00Z"),
            files: &[],
        })
        .await
        .unwrap();
    let dag: Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "a.py"},
        "trigger": {"kind": "cron", "expression": "0 3 * * *", "timezone": "UTC",
                    "catchup": true},
        "initial_since": null, "max_active_runs": 1, "tasks": [], "edges": []
    }))
    .unwrap();
    let change = DagChange::Define {
        dag: Box::new(dag),
        parse_id,
        pause: false,
    };
    db.apply_dag_changes(&[change], ts("2026-01-01T00:00:00Z"))
        .await
        .unwrap();
    let version_id = db.active_dags().await.unwrap()[0].version_id.clone();
    (db, version_id)
}

async fn exec(db: &Database, statement: String) {
    let crate::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("expected SQLite")
    };
    sqlx::query(AssertSqlSafe(statement))
        .execute(pool)
        .await
        .unwrap();
}

async fn count(db: &Database, query: &str) -> i64 {
    let crate::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("expected SQLite")
    };
    sqlx::query_scalar(AssertSqlSafe(query.to_owned()))
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Run `id` of `sync`: `kind`, `state`, planned for and ended at the given days of 2026-01
/// (`None`: not ended), started by `parent`.
async fn run(
    db: &Database,
    version: &str,
    (id, kind, state): (&str, &str, &str),
    planned_day: u8,
    ended_day: Option<u8>,
    parent: Option<&str>,
) {
    let day = |d: u8| db_time(ts(&format!("2026-01-{d:02}T03:00:00Z")));
    let ended = ended_day.map_or("NULL".to_owned(), |d| format!("'{}'", day(d)));
    let parent = parent.map_or("NULL".to_owned(), |p| format!("'{p}'"));
    exec(
        db,
        format!(
            "INSERT INTO runs (id, dag_id, dag_version_id, kind, state, planned_for, since, \
             triggered_at, triggered_by, parent_run_id, ended_at) VALUES ('{id}', 'sync', \
             '{version}', '{kind}', '{state}', '{p}', '{p}', '{p}', 'test', {parent}, {ended})",
            p = day(planned_day),
        ),
    )
    .await;
    // A task with an output, so its run's deletion reaches every table under it.
    exec(
        db,
        format!(
            "INSERT INTO task_instances (id, run_id, task_id, state, updated_at) VALUES \
             ('{id}-t', '{id}', 'load', 'success', '{p}')",
            p = day(planned_day),
        ),
    )
    .await;
    exec(
        db,
        format!(
            "INSERT INTO outputs (task_instance_id, outcome, value, size_bytes) VALUES \
             ('{id}-t', 'SUCCESS', '42', 2)"
        ),
    )
    .await;
}

async fn runs_left(db: &Database) -> Vec<String> {
    let crate::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("expected SQLite")
    };
    sqlx::query_scalar("SELECT id FROM runs ORDER BY id")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn old_finished_runs_go_but_those_their_dag_still_needs_and_a_child_loses_its_link() {
    let (db, version) = with_dag().await;
    run(
        &db,
        &version,
        ("a", "scheduled", "success"),
        1,
        Some(1),
        None,
    )
    .await;
    // The newest scheduled run: the scheduler's chain.
    run(
        &db,
        &version,
        ("b", "scheduled", "failed"),
        2,
        Some(2),
        None,
    )
    .await;
    // The newest run: a manual run's `since`.
    run(
        &db,
        &version,
        ("c", "manual", "cancelled"),
        3,
        Some(3),
        None,
    )
    .await;
    // Ended before `b`, which is the last to end `success` or `failed`.
    run(
        &db,
        &version,
        ("d", "backfill", "success"),
        1,
        Some(1),
        None,
    )
    .await;
    // Started by `a`, ended after the cut.
    run(
        &db,
        &version,
        ("e", "chained", "success"),
        1,
        Some(20),
        Some("a"),
    )
    .await;
    // Not finished, however old.
    run(&db, &version, ("f", "manual", "running"), 1, None, None).await;
    let cut = ts("2026-01-10T00:00:00Z");

    // One at a time: the oldest first.
    assert_eq!(db.delete_old_runs(cut, 1).await.unwrap(), 1);
    assert_eq!(db.delete_old_runs(cut, 100).await.unwrap(), 1);
    assert_eq!(db.delete_old_runs(cut, 100).await.unwrap(), 0);
    assert_eq!(runs_left(&db).await, ["b", "c", "e", "f"]);
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM runs WHERE parent_run_id IS NOT NULL"
        )
        .await,
        0
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM task_instances").await, 4);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM outputs").await, 4);
}

#[tokio::test]
async fn a_removed_dag_keeps_no_run_and_goes_with_its_last() {
    let (db, version) = with_dag().await;
    run(
        &db,
        &version,
        ("a", "scheduled", "success"),
        1,
        Some(1),
        None,
    )
    .await;
    exec(
        &db,
        "INSERT INTO events (dag_id, key, data, received_at) VALUES ('sync', 'k', '{}', \
         '2026-01-01T00:00:00.000000Z')"
            .to_owned(),
    )
    .await;
    // Its timeline and its run's go with them; another DAG's stays (agy's review of M5.3k).
    let line = |about| crate::timeline::TimelineLine {
        about,
        at: ts("2026-01-02T00:00:00Z"),
        level: crate::timeline::Level::Info,
        message: "a line".to_owned(),
    };
    let of_run = crate::timeline::About::Run {
        run_id: RunId::new("a".to_owned()),
        task: None,
    };
    let lines = [
        line(of_run),
        line(crate::timeline::About::Dag("sync".to_owned())),
        line(crate::timeline::About::Dag("other".to_owned())),
    ];
    db.add_timeline(&lines).await.unwrap();
    // A run of its trigger (B272): gone with it too (agy's review of M5.2k).
    db.trigger_assigned(
        &DagId::new("sync").unwrap(),
        &TriggerInstanceId::new("inst-1"),
        &WorkerId::new("w1"),
        "v1",
        "h1",
        ts("2026-01-02T00:00:00Z"),
    )
    .await
    .unwrap();
    let cut = ts("2026-01-10T00:00:00Z");
    // Not removed yet: its only run is kept, and so is the DAG.
    assert_eq!(db.delete_old_runs(cut, 100).await.unwrap(), 0);
    assert_eq!(db.delete_removed_dags(cut).await.unwrap(), 0);

    exec(
        &db,
        format!(
            "UPDATE dags SET removed_at = '{}'",
            db_time(ts("2026-01-05T00:00:00Z"))
        ),
    )
    .await;
    // Removed after the cut: not yet.
    assert_eq!(
        db.delete_removed_dags(ts("2026-01-04T00:00:00Z"))
            .await
            .unwrap(),
        0
    );
    assert_eq!(db.delete_old_runs(cut, 100).await.unwrap(), 1);
    assert_eq!(db.delete_removed_dags(cut).await.unwrap(), 1);
    for table in ["dags", "dag_versions", "events", "runs", "trigger_runs"] {
        assert_eq!(
            count(&db, &format!("SELECT COUNT(*) FROM {table}")).await,
            0,
            "{table}"
        );
    }
    let left = "SELECT COUNT(*) FROM timeline WHERE dag_id = 'other'";
    assert_eq!(count(&db, "SELECT COUNT(*) FROM timeline").await, 1);
    assert_eq!(count(&db, left).await, 1);
}

#[tokio::test]
async fn old_outputs_go_their_runs_and_tasks_stay_marked() {
    let (db, version) = with_dag().await;
    run(
        &db,
        &version,
        ("a", "scheduled", "success"),
        1,
        Some(1),
        None,
    )
    .await;
    run(
        &db,
        &version,
        ("b", "scheduled", "success"),
        2,
        Some(2),
        None,
    )
    .await;
    let cut = ts("2026-01-10T00:00:00Z");
    let now = ts("2026-01-11T00:00:00Z");
    assert_eq!(db.delete_old_outputs(cut, 100, now).await.unwrap(), 1);
    assert_eq!(
        db.delete_old_outputs(cut, 100, now).await.unwrap(),
        0,
        "marked once"
    );
    assert_eq!(runs_left(&db).await, ["a", "b"]);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM task_instances").await, 2);
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM outputs WHERE task_instance_id = 'b-t'"
        )
        .await,
        1,
        "the newest run's stays"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM runs WHERE outputs_deleted_at IS NOT NULL"
        )
        .await,
        1
    );
}

#[tokio::test]
async fn old_events_and_decided_commands_go_with_what_triggers_passed() {
    let (db, _) = with_dag().await;
    let old = db_time(ts("2026-01-01T00:00:00Z"));
    let new = db_time(ts("2026-01-20T00:00:00Z"));
    for (key, at) in [("old", &old), ("new", &new)] {
        exec(
            &db,
            format!(
                "INSERT INTO events (dag_id, key, data, received_at) VALUES \
             ('sync', '{key}', '{{}}', '{at}')"
            ),
        )
        .await;
        exec(
            &db,
            format!(
                "INSERT INTO named_events (id, name, key, data, at, posted_at, \
             posted_by) VALUES ('{key}-id', 'packed', '{key}', '{{}}', '{at}', '{at}', 'anna')"
            ),
        )
        .await;
        exec(
            &db,
            format!(
                "INSERT INTO trigger_progress_passed (dag_id, item) VALUES ('sync', '{key}-id')"
            ),
        )
        .await;
    }
    for (id, status, at) in [
        ("c1", "applied", &old),
        ("c2", "pending", &old),
        ("c3", "rejected", &new),
    ] {
        exec(
            &db,
            format!(
                "INSERT INTO commands (id, kind, payload, requested_by, requested_at, \
             status) VALUES ('{id}', 'pause_dag', '{{}}', 'anna', '{at}', '{status}')"
            ),
        )
        .await;
    }
    let cut = ts("2026-01-10T00:00:00Z");
    assert_eq!(db.delete_old_events(cut, 100).await.unwrap(), 2);
    assert_eq!(db.delete_old_commands(cut, 100).await.unwrap(), 1);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM events WHERE key = 'new'").await,
        1
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM named_events").await, 1);
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM trigger_progress_passed WHERE item = 'new-id'"
        )
        .await,
        1
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM trigger_progress_passed").await,
        1
    );
    // A pending command stays, however old.
    assert_eq!(count(&db, "SELECT COUNT(*) FROM commands").await, 2);
}

#[tokio::test]
async fn a_run_something_unfinished_reads_is_kept_however_old() {
    let (db, version) = with_dag().await;
    for id in ["started", "handed", "triggered", "free"] {
        run(&db, &version, (id, "manual", "success"), 1, Some(1), None).await;
    }
    run(
        &db,
        &version,
        ("newest", "manual", "success"),
        2,
        Some(2),
        None,
    )
    .await;
    // Still running: a `TriggerDagOperator` waiting for `started`, a sensor handed `handed`.
    run(
        &db,
        &version,
        ("waiting", "manual", "running"),
        3,
        None,
        None,
    )
    .await;
    exec(
        &db,
        "INSERT INTO attempts (id, task_instance_id, try_number, assigned_at, \
         chained_run_id) VALUES ('at1', 'waiting-t', 1, '2026-01-03T00:00:00.000000Z', 'started')"
            .to_owned(),
    )
    .await;
    exec(
        &db,
        "UPDATE task_instances SET state = 'up_for_retry', handed_run = 'handed', \
         handed_kind = 'run' WHERE id = 'waiting-t'"
            .to_owned(),
    )
    .await;
    // A trigger handed `triggered`, not passed yet.
    exec(
        &db,
        "INSERT INTO trigger_progress (dag_id, run_of_handed_run, run_of_handed_kind) \
         VALUES ('sync', 'triggered', 'run')"
            .to_owned(),
    )
    .await;
    let cut = ts("2026-01-10T00:00:00Z");
    while db.delete_old_runs(cut, 100).await.unwrap() > 0 {}
    assert_eq!(
        runs_left(&db).await,
        ["handed", "newest", "started", "triggered", "waiting"]
    );
    assert_eq!(
        db.delete_old_outputs(cut, 100, cut).await.unwrap(),
        0,
        "nor their outputs"
    );
}

#[tokio::test]
async fn runs_catchup_counts_as_done_ahead_of_the_newest_scheduled_one_are_kept() {
    let (db, version) = with_dag().await;
    run(
        &db,
        &version,
        ("a", "scheduled", "success"),
        1,
        Some(1),
        None,
    )
    .await;
    // Backfilled ahead of the scheduler, while the DAG was paused: catchup skips their times.
    run(
        &db,
        &version,
        ("b", "backfill", "success"),
        2,
        Some(2),
        None,
    )
    .await;
    run(&db, &version, ("c", "backfill", "failed"), 3, Some(3), None).await;
    run(
        &db,
        &version,
        ("d", "backfill", "success"),
        4,
        Some(4),
        None,
    )
    .await;
    run(&db, &version, ("e", "manual", "success"), 5, Some(5), None).await;
    let cut = ts("2026-01-10T00:00:00Z");
    while db.delete_old_runs(cut, 100).await.unwrap() > 0 {}
    // `c` failed: catchup runs its time again, as it would have.
    assert_eq!(runs_left(&db).await, ["a", "b", "d", "e"]);
}

#[tokio::test]
async fn a_named_event_a_waiting_step_was_handed_is_kept() {
    let (db, version) = with_dag().await;
    run(&db, &version, ("w", "manual", "running"), 1, None, None).await;
    for key in ["handed", "free"] {
        exec(
            &db,
            format!(
                "INSERT INTO named_events (id, name, key, data, at, posted_at, \
             posted_by) VALUES ('{key}', 'packed', '{key}', '{{}}', \
             '2026-01-01T00:00:00.000000Z', '2026-01-01T00:00:00.000000Z', 'anna')"
            ),
        )
        .await;
    }
    exec(
        &db,
        "UPDATE task_instances SET state = 'queued', handed_run = 'handed', \
         handed_kind = 'event'"
            .to_owned(),
    )
    .await;
    assert_eq!(
        db.delete_old_events(ts("2026-01-10T00:00:00Z"), 100)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM named_events WHERE id = 'handed'").await,
        1
    );
}

#[tokio::test]
async fn a_version_nothing_uses_goes_one_a_run_uses_stays() {
    let (db, old) = with_dag().await;
    run(&db, &old, ("a", "scheduled", "success"), 1, Some(1), None).await;
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "h2",
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w1"),
            parsed_at: ts("2026-01-02T00:00:00Z"),
            files: &[],
        })
        .await
        .unwrap();
    let dag: Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "a.py"},
        "trigger": {"kind": "cron", "expression": "0 4 * * *", "timezone": "UTC",
                    "catchup": true},
        "initial_since": null, "max_active_runs": 1, "tasks": [], "edges": []
    }))
    .unwrap();
    let change = DagChange::Define {
        dag: Box::new(dag),
        parse_id,
        pause: false,
    };
    db.apply_dag_changes(&[change], ts("2026-01-02T00:00:00Z"))
        .await
        .unwrap();
    // The old version: run `a` uses it.
    assert_eq!(db.delete_unused_versions().await.unwrap(), 0);
    exec(&db, "DELETE FROM runs".to_owned()).await;
    assert_eq!(db.delete_unused_versions().await.unwrap(), 1);
    assert_eq!(db.delete_unused_versions().await.unwrap(), 0);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM dag_versions").await,
        1,
        "the current one"
    );
}

#[tokio::test]
async fn a_dag_never_scheduled_keeps_its_backfills_not_its_manual_runs() {
    let (db, version) = with_dag().await;
    // Paused since it appeared, backfilled: unpaused with catchup, it starts from `start`.
    run(
        &db,
        &version,
        ("b1", "backfill", "success"),
        1,
        Some(1),
        None,
    )
    .await;
    run(
        &db,
        &version,
        ("b2", "backfill", "failed"),
        2,
        Some(2),
        None,
    )
    .await;
    run(&db, &version, ("m1", "manual", "success"), 3, Some(3), None).await;
    run(&db, &version, ("m2", "manual", "success"), 4, Some(4), None).await;
    let cut = ts("2026-01-10T00:00:00Z");
    while db.delete_old_runs(cut, 100).await.unwrap() > 0 {}
    assert_eq!(runs_left(&db).await, ["b1", "m2"]);
}

#[tokio::test]
async fn a_dag_removed_lately_keeps_what_it_needs() {
    let (db, version) = with_dag().await;
    run(
        &db,
        &version,
        ("a", "scheduled", "success"),
        1,
        Some(1),
        None,
    )
    .await;
    run(
        &db,
        &version,
        ("b", "scheduled", "success"),
        2,
        Some(2),
        None,
    )
    .await;
    // Its file missing since yesterday (a bad sync): when it comes back, its chain is there.
    exec(
        &db,
        format!(
            "UPDATE dags SET removed_at = '{}'",
            db_time(ts("2026-01-09T00:00:00Z"))
        ),
    )
    .await;
    let cut = ts("2026-01-05T00:00:00Z");
    while db.delete_old_runs(cut, 100).await.unwrap() > 0 {}
    assert_eq!(runs_left(&db).await, ["b"]);
    assert_eq!(db.delete_removed_dags(cut).await.unwrap(), 0);
}

/// A condition's text for SQLite, with what it reads named as retention names it.
fn lite(condition: &'static str) -> String {
    crate::query::sql(crate::backend::Backend::Sqlite, condition)
        .0
        .clone()
}

/// agy's review of R1.5.2f2: filtered by kind alone, what sensors were handed was found by reading
/// every task instance there is; its index holds only those handed something.
#[tokio::test]
async fn what_sensors_were_handed_is_found_by_its_index() {
    let (db, _) = with_dag().await;
    let crate::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("expected SQLite")
    };
    for query in [
        format!("SELECT r.id FROM runs r WHERE {}", lite(HELD)),
        format!(
            "SELECT n.id FROM named_events n WHERE {}",
            lite(crate::named_events::NOT_HANDED)
        ),
    ] {
        let steps: Vec<(i64, i64, i64, String)> =
            sqlx::query_as(AssertSqlSafe(format!("EXPLAIN QUERY PLAN {query}")))
                .fetch_all(pool)
                .await
                .unwrap();
        let plan: Vec<String> = steps.into_iter().map(|step| step.3).collect();
        assert!(
            plan.iter()
                .any(|step| step.contains("task_instances_handed")),
            "{plan:?}"
        );
    }
}

/// Decision 559: one ID handed as a run holds no event, and as an event no run; a Parcel neither.
#[tokio::test]
async fn an_item_handed_holds_only_what_it_is() {
    let (db, version) = with_dag().await;
    run(&db, &version, ("w", "manual", "running"), 1, None, None).await;
    run(&db, &version, ("x", "manual", "success"), 1, Some(1), None).await;
    exec(
        &db,
        "INSERT INTO named_events (id, name, key, data, at, posted_at, posted_by) VALUES \
         ('x', 'paid', 'k', '{}', '2026-01-01T00:00:00.000000Z', \
         '2026-01-01T00:00:00.000000Z', 'anna')"
            .to_owned(),
    )
    .await;
    let runs = format!(
        "SELECT COUNT(*) FROM runs r WHERE r.id = 'x' AND ({})",
        lite(HELD)
    );
    let events = format!(
        "SELECT COUNT(*) FROM named_events n WHERE NOT ({})",
        lite(crate::named_events::NOT_HANDED)
    );
    for (kind, held) in [("run", (1, 0)), ("event", (0, 1)), ("parcel", (0, 0))] {
        let sensor = format!(
            "UPDATE task_instances SET state = 'queued', handed_run = 'x', handed_kind = '{kind}' \
             WHERE run_id = 'w'"
        );
        exec(&db, sensor).await;
        let found = (count(&db, &runs).await, count(&db, &events).await);
        assert_eq!(found, held, "a sensor handed a {kind}");
        let none = "UPDATE task_instances SET handed_run = NULL, handed_kind = NULL";
        exec(&db, none.to_owned()).await;
        let trigger = format!(
            "INSERT INTO trigger_progress (dag_id, run_of_handed_run, run_of_handed_kind) \
             VALUES ('sync', 'x', '{kind}')"
        );
        exec(&db, trigger).await;
        let found = (count(&db, &runs).await, count(&db, &events).await);
        assert_eq!(found, held, "a trigger handed a {kind}");
        exec(&db, "DELETE FROM trigger_progress".to_owned()).await;
    }
}

/// Decision 559: the database refuses an item without its kind, a kind without its item and a
/// kind there isn't, on every pair.
#[tokio::test]
async fn an_item_and_its_kind_are_stored_together_or_not_at_all() {
    let (db, version) = with_dag().await;
    run(&db, &version, ("w", "manual", "running"), 1, None, None).await;
    for row in [
        "INSERT INTO trigger_progress (dag_id) VALUES ('sync')",
        "INSERT INTO trigger_runs (instance_id, dag_id, worker_id, started_at) VALUES \
         ('t', 'sync', 'w1', '2026-01-01T00:00:00.000000Z')",
    ] {
        exec(&db, row.to_owned()).await;
    }
    let crate::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("expected SQLite")
    };
    for (table, item, kind) in [
        ("task_instances", "handed_run", "handed_kind"),
        ("task_instances", "waited_run", "waited_kind"),
        (
            "trigger_progress",
            "run_of_handed_run",
            "run_of_handed_kind",
        ),
        ("trigger_runs", "handed_run", "handed_kind"),
    ] {
        for (values, stored) in [
            (("'x'", "NULL"), false),
            (("NULL", "'run'"), false),
            (("'x'", "'thing'"), false),
            (("'x'", "'parcel'"), true),
            (("NULL", "NULL"), true),
        ] {
            let update = format!(
                "UPDATE {table} SET {item} = {}, {kind} = {}",
                values.0, values.1
            );
            let done = sqlx::query(AssertSqlSafe(update)).execute(pool).await;
            assert_eq!(done.is_ok(), stored, "{table}.{item}: {values:?}: {done:?}");
            if let Ok(done) = done {
                assert!(done.rows_affected() > 0, "{table} has a row");
            }
        }
    }
}

/// Grok's review of M5.4c: an event an `@trigger(wait_for=EventNamed(...))` call still works on
/// (`trigger_progress.run_of_handed_run`) is held as one a waiting step was handed: neither the
/// age caps nor retention take it.
#[tokio::test]
async fn a_named_event_a_trigger_call_works_on_is_kept() {
    let (db, _) = with_dag().await;
    for key in ["handed", "free"] {
        exec(
            &db,
            format!(
                "INSERT INTO named_events (id, name, key, data, at, posted_at, posted_by, local) \
                 VALUES ('{key}', 'packed', '{key}', '{{}}', '2026-01-01T00:00:00.000000Z', \
                 '2026-01-01T00:00:00.000000Z', 'message:unverified', 0)"
            ),
        )
        .await;
    }
    exec(
        &db,
        "INSERT INTO trigger_progress (dag_id, run_of_handed_run, run_of_handed_kind) \
         VALUES ('sync', 'handed', 'event')"
            .to_owned(),
    )
    .await;
    assert_eq!(
        db.delete_old_messages(ts("2026-01-10T00:00:00Z"), 100)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM named_events WHERE id = 'handed'").await,
        1
    );
}

/// B311 (Grok's review of M5.4c): the mark that a trigger saw a name and key goes only once no
/// copy of that event is left; while a waiting step still holds one, the next pass would find
/// it unseen and start a second run.
#[tokio::test]
async fn a_seen_mark_stays_while_a_copy_of_its_event_is_held() {
    let (db, version) = with_dag().await;
    run(&db, &version, ("w", "manual", "running"), 1, None, None).await;
    exec(
        &db,
        "INSERT INTO named_events (id, name, key, data, at, posted_at, posted_by) VALUES \
         ('handed', 'paid', 'k1', '{}', '2026-01-01T00:00:00.000000Z', \
         '2026-01-01T00:00:00.000000Z', 'anna')"
            .to_owned(),
    )
    .await;
    for (name, key) in [("paid", "k1"), ("paid", "k2"), ("", "k3")] {
        exec(
            &db,
            format!(
                "INSERT INTO events (dag_id, name, key, data, received_at) VALUES \
                 ('sync', '{name}', '{key}', 'null', '2026-01-01T00:00:00.000000Z')"
            ),
        )
        .await;
    }
    exec(
        &db,
        "UPDATE task_instances SET state = 'queued', handed_run = 'handed', \
         handed_kind = 'event'"
            .to_owned(),
    )
    .await;
    db.delete_old_events(ts("2026-01-10T00:00:00Z"), 100)
        .await
        .unwrap();
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM events WHERE key = 'k1'").await,
        1,
        "its copy is held"
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM events").await, 1);
}
