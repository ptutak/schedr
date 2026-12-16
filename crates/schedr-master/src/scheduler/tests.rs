use pretty_assertions::assert_eq;
use schedr_db::dags::{DagChange, NewParse};
use schedr_model::{Dag, RunId, WorkerId};
use serde_json::{Value as Json, json};
use sqlx::AssertSqlSafe;

use super::*;

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

fn sync() -> DagId {
    DagId::new("sync").unwrap()
}

/// A daily 03:00 UTC DAG from 2026-10-01, changed by `changes`.
fn dag(changes: &Json) -> Dag {
    let mut dag = json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "a.py"},
        "trigger": {"kind": "cron", "expression": "0 3 * * *", "timezone": "UTC", "catchup": false, "start": "2026-10-01T00:00:00Z"},
        "initial_since": null,
        "max_active_runs": 1, "tasks": [], "edges": []
    });
    for (key, value) in changes.as_object().unwrap() {
        dag[key] = value.clone();
    }
    serde_json::from_value(dag).unwrap()
}

/// A scheduler over a fresh database holding `dag` (paused, as new DAGs are).
async fn scheduler_with(dag: Dag) -> (Scheduler, Database) {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "h1",
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w1"),
            parsed_at: ts("2026-09-15T00:00:00Z"),
            files: &[],
        })
        .await
        .unwrap();
    let change = DagChange::Define {
        dag: Box::new(dag),
        parse_id,
        pause: false,
    };
    db.apply_dag_changes(&[change], ts("2026-09-15T00:00:00Z"))
        .await
        .unwrap();
    (Scheduler::new(db.clone()), db)
}

/// Runs test SQL; the statements are fixed strings written in this file, so they are safe.
async fn execute(db: &Database, query: &str) {
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("expected SQLite")
    };
    sqlx::query(AssertSqlSafe(query.to_owned()))
        .execute(pool)
        .await
        .unwrap();
}

fn planned(pass: &Pass) -> Vec<String> {
    pass.created
        .iter()
        .map(|r| r.times.planned_for.to_string())
        .collect()
}

#[tokio::test]
async fn a_paused_dag_gets_no_scheduled_runs() {
    let (scheduler, _db) = scheduler_with(dag(&json!({}))).await;
    let pass = scheduler.pass(ts("2026-10-21T08:00:00Z")).await.unwrap();
    assert_eq!(planned(&pass), Vec::<String>::new());
}

#[tokio::test]
async fn an_unpaused_dag_gets_its_most_recent_fire_time_once() {
    let (scheduler, db) = scheduler_with(dag(&json!({}))).await;
    db.set_paused(&sync(), false).await.unwrap();
    let now = ts("2026-10-21T08:00:00Z");
    let pass = scheduler.pass(now).await.unwrap();
    assert_eq!(planned(&pass), ["2026-10-21T03:00:00Z"]);
    let run = &pass.created[0];
    assert_eq!(run.kind, RunKind::Scheduled);
    assert_eq!(run.times.since, ts("2026-10-20T03:00:00Z"));
    assert_eq!(db.running_count(&sync()).await.unwrap(), 1);
    assert_eq!(
        planned(&scheduler.pass(now).await.unwrap()),
        Vec::<String>::new()
    );
}

#[tokio::test]
async fn a_fire_time_at_the_limit_is_missed_and_the_latest_runs_when_a_place_frees() {
    let (scheduler, db) = scheduler_with(dag(&json!({}))).await;
    db.set_paused(&sync(), false).await.unwrap();
    scheduler.pass(ts("2026-10-20T03:00:00Z")).await.unwrap();
    // Still running a day and a half later: 10-21 is missed.
    assert_eq!(
        planned(&scheduler.pass(ts("2026-10-21T15:00:00Z")).await.unwrap()),
        Vec::<String>::new()
    );
    execute(&db, "UPDATE runs SET state = 'success'").await;
    assert_eq!(
        planned(&scheduler.pass(ts("2026-10-22T04:00:00Z")).await.unwrap()),
        ["2026-10-22T03:00:00Z"]
    );
}

#[tokio::test]
async fn with_catchup_missed_fire_times_run_in_order() {
    let (scheduler, db) = scheduler_with(dag(&json!({"trigger": {
            "kind": "cron", "expression": "0 3 * * *", "timezone": "UTC", "catchup": true,
            "start": "2026-10-01T00:00:00Z"
        }, "max_active_runs": 2})))
    .await;
    db.set_paused(&sync(), false).await.unwrap();
    let now = ts("2026-10-04T08:00:00Z");
    assert_eq!(
        planned(&scheduler.pass(now).await.unwrap()),
        ["2026-10-01T03:00:00Z", "2026-10-02T03:00:00Z"]
    );
    execute(&db, "UPDATE runs SET state = 'success'").await;
    assert_eq!(
        planned(&scheduler.pass(now).await.unwrap()),
        ["2026-10-03T03:00:00Z", "2026-10-04T03:00:00Z"]
    );
}

#[tokio::test]
async fn while_due_runs_wait_the_stored_time_is_the_first_of_them_and_isnt_rewritten() {
    // Decision 485: a DAG catching up at its `max_active_runs` stays due by its first waiting
    // fire time, the same each round (no write a round), and once caught up its next one.
    let (scheduler, db) = scheduler_with(dag(&json!({"trigger": {
            "kind": "cron", "expression": "0 3 * * *", "timezone": "UTC", "catchup": true,
            "start": "2026-10-01T00:00:00Z"
        }, "max_active_runs": 2})))
    .await;
    db.set_paused(&sync(), false).await.unwrap();
    let now = ts("2026-10-04T08:00:00Z");
    scheduler.pass(now).await.unwrap();
    let waiting = [(sync(), Some(ts("2026-10-03T03:00:00Z")))].into();
    assert_eq!(db.next_fires().await.unwrap(), waiting);
    for second in 1..3 {
        let later = now + jiff::SignedDuration::from_secs(second);
        assert_eq!(
            planned(&scheduler.pass(later).await.unwrap()),
            Vec::<String>::new()
        );
        assert_eq!(
            db.next_fires().await.unwrap(),
            waiting,
            "no place: the same time"
        );
    }
    execute(&db, "UPDATE runs SET state = 'success'").await;
    scheduler.pass(now).await.unwrap();
    assert_eq!(
        db.next_fires().await.unwrap(),
        [(sync(), Some(ts("2026-10-05T03:00:00Z")))].into(),
        "caught up: its next fire time"
    );
}

#[tokio::test]
async fn a_fire_time_a_backfill_or_manual_run_covers_gets_no_scheduled_run() {
    // Codex's case: the latest fire time backfilled (or run by hand) before the pass reaches
    // it, with a place free: no second run of the same period.
    let (scheduler, db) = scheduler_with(dag(&json!({"max_active_runs": 2}))).await;
    db.set_paused(&sync(), false).await.unwrap();
    let now = ts("2026-10-21T08:00:00Z");
    scheduler
        .trigger(&sync(), Some(ts("2026-10-21T03:00:00Z")), "anna", now)
        .await
        .unwrap();
    assert_eq!(
        planned(&scheduler.pass(now).await.unwrap()),
        Vec::<String>::new()
    );
    // A failed one doesn't cover it.
    execute(&db, "UPDATE runs SET state = 'failed'").await;
    assert_eq!(
        planned(&scheduler.pass(now).await.unwrap()),
        ["2026-10-21T03:00:00Z"]
    );
}

#[tokio::test]
async fn with_catchup_covered_fire_times_are_passed_over_taking_no_place() {
    // A paused DAG backfilled, then unpaused: catch-up runs only the days not run already,
    // and one place (`max_active_runs=1`) isn't held up by the covered ones.
    let (scheduler, db) = scheduler_with(dag(&json!({"trigger": {
        "kind": "cron", "expression": "0 3 * * *", "timezone": "UTC", "catchup": true,
        "start": "2026-10-01T00:00:00Z"
    }})))
    .await;
    let now = ts("2026-10-04T08:00:00Z");
    for day in ["2026-10-01T03:00:00Z", "2026-10-02T03:00:00Z"] {
        scheduler
            .trigger(&sync(), Some(ts(day)), "anna", now)
            .await
            .unwrap();
        execute(&db, "UPDATE runs SET state = 'success'").await;
    }
    db.set_paused(&sync(), false).await.unwrap();
    assert_eq!(
        planned(&scheduler.pass(now).await.unwrap()),
        ["2026-10-03T03:00:00Z"]
    );
    execute(&db, "UPDATE runs SET state = 'success'").await;
    assert_eq!(
        planned(&scheduler.pass(now).await.unwrap()),
        ["2026-10-04T03:00:00Z"]
    );
}

#[tokio::test]
async fn manual_runs_of_a_paused_dag_run_and_wait_for_a_place() {
    let (scheduler, db) = scheduler_with(dag(&json!({}))).await;
    let now = ts("2026-10-21T08:00:00Z");
    let first = scheduler.trigger(&sync(), None, "anna", now).await.unwrap();
    assert_eq!(first.kind, RunKind::Manual);
    assert_eq!(first.times.planned_for, now);
    assert_eq!(first.times.since, ts("2026-10-21T03:00:00Z"));
    assert_eq!(db.running_count(&sync()).await.unwrap(), 1);

    let later = ts("2026-10-21T09:00:00Z");
    let second = scheduler
        .trigger(&sync(), None, "anna", later)
        .await
        .unwrap();
    assert_eq!(second.times.since, now, "since the nearest earlier run");
    assert_eq!(db.queued_runs(&sync()).await.unwrap().len(), 1);

    execute(
        &db,
        "UPDATE runs SET state = 'success' WHERE state = 'running'",
    )
    .await;
    let pass = scheduler.pass(later).await.unwrap();
    assert_eq!(pass.started, [second.run_id]);
    assert_eq!(db.queued_runs(&sync()).await.unwrap(), []);
}

#[tokio::test]
async fn a_manual_run_joins_the_queue_at_the_precision_stored() {
    // Codex's review of M5.2g: the new run goes into the queue read before it was stored, its
    // times as a read gives them back (microseconds). Queued A and new B triggered in the same
    // microsecond, B planned earlier: B starts first, as when the queue was read after B.
    let (scheduler, db) = scheduler_with(dag(&json!({}))).await;
    let running = scheduler
        .trigger(&sync(), None, "anna", ts("2026-10-21T07:00:00Z"))
        .await
        .unwrap();
    let a = scheduler
        .trigger(&sync(), None, "anna", ts("2026-10-21T08:00:00.123456Z"))
        .await
        .unwrap();
    execute(
        &db,
        "UPDATE runs SET state = 'success' WHERE state = 'running'",
    )
    .await;
    // B: triggered later within the same microsecond, for a moment before A's.
    let b = scheduler
        .trigger(
            &sync(),
            Some(ts("2026-10-21T07:30:00Z")),
            "anna",
            ts("2026-10-21T08:00:00.123456789Z"),
        )
        .await
        .unwrap();
    let state = |id: String| {
        let db = db.clone();
        async move {
            db.run_record(&RunId::new(&id))
                .await
                .unwrap()
                .unwrap()
                .state
        }
    };
    assert_eq!(state(String::from(running.run_id)).await, RunState::Success);
    assert_eq!(state(String::from(b.run_id)).await, RunState::Running);
    assert_eq!(state(String::from(a.run_id)).await, RunState::Queued);
}

/// Makes a parse of `hash` whose `a.py` (the DAG's file) fails with `exception`, or loads,
/// `etl`'s current parse.
async fn current_parse(db: &Database, hash: &str, exception: Option<&str>) {
    let file = schedr_model::runner::ParsedFile {
        script_roots: Vec::new(),
        path: "a.py".to_owned(),
        dags: Vec::new(),
        connections: Vec::new(),
        error: exception.map(|e| schedr_model::runner::ErrorSummary {
            exception: e.to_owned(),
            message: "No module named 'pandas'".to_owned(),
            traceback: String::new(),
        }),
        warnings: Vec::new(),
    };
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: hash,
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w1"),
            parsed_at: ts("2026-10-20T00:00:00Z"),
            files: &[file],
        })
        .await
        .unwrap();
    db.set_current_parse("etl", &parse_id, ts("2026-10-20T00:00:00Z"))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_dag_whose_file_fails_to_import_is_held() {
    let (scheduler, db) = scheduler_with(dag(&json!({}))).await;
    // One run running, one queued (before the hold).
    let now = ts("2026-10-21T08:00:00Z");
    scheduler.trigger(&sync(), None, "anna", now).await.unwrap();
    let queued = scheduler.trigger(&sync(), None, "anna", now).await.unwrap();
    current_parse(&db, "h2", Some("ModuleNotFoundError")).await;
    execute(
        &db,
        "UPDATE runs SET state = 'success' WHERE state = 'running'",
    )
    .await;

    // The queued run waits (72.1), and a manual trigger is refused.
    let pass = scheduler.pass(now).await.unwrap();
    assert_eq!((planned(&pass), pass.started), (vec![], vec![]));
    assert_eq!(db.queued_runs(&sync()).await.unwrap().len(), 1);
    let error = scheduler
        .trigger(&sync(), None, "anna", now)
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "DAG `sync` is held, no runs are created and it can't be triggered: its file `a.py` \
         fails to import with schedr 1.0.0 (ModuleNotFoundError: No module named 'pandas'), so \
         its tasks couldn't run. Every DAG of the file is held until it imports: fix the file, \
         or, if it stopped importing when schedr was upgraded, roll back"
    );

    // A transient error holds nothing (72.2): the queued run starts.
    current_parse(&db, "h3", Some("ParseTimeout")).await;
    let pass = scheduler.pass(now).await.unwrap();
    assert_eq!(pass.started, [queued.run_id]);
    execute(
        &db,
        "UPDATE runs SET state = 'success' WHERE state = 'running'",
    )
    .await;

    // Unpaused, held over a fire time: missed (no catchup); fixed, the next one runs.
    db.set_paused(&sync(), false).await.unwrap();
    current_parse(&db, "h4", Some("ModuleNotFoundError")).await;
    let pass = scheduler.pass(ts("2026-10-22T03:30:00Z")).await.unwrap();
    assert_eq!(planned(&pass), Vec::<String>::new());
    current_parse(&db, "h5", None).await;
    let pass = scheduler.pass(ts("2026-10-22T04:00:00Z")).await.unwrap();
    assert_eq!(planned(&pass), ["2026-10-22T03:00:00Z"]);
}

#[tokio::test]
async fn scheduled_runs_take_a_freed_place_before_queued_ones() {
    let (scheduler, db) = scheduler_with(dag(&json!({}))).await;
    db.set_paused(&sync(), false).await.unwrap();
    scheduler.pass(ts("2026-10-20T04:00:00Z")).await.unwrap();
    scheduler
        .trigger(
            &sync(),
            Some(ts("2026-10-18T03:00:00Z")),
            "anna",
            ts("2026-10-20T05:00:00Z"),
        )
        .await
        .unwrap();
    execute(
        &db,
        "UPDATE runs SET state = 'success' WHERE state = 'running'",
    )
    .await;
    let pass = scheduler.pass(ts("2026-10-21T04:00:00Z")).await.unwrap();
    assert_eq!(planned(&pass), ["2026-10-21T03:00:00Z"]);
    assert_eq!(pass.started, Vec::<String>::new());
    assert_eq!(db.queued_runs(&sync()).await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_manual_run_for_a_fire_time_gets_its_period() {
    let (scheduler, _db) = scheduler_with(dag(&json!({}))).await;
    let run = scheduler
        .trigger(
            &sync(),
            Some(ts("2026-10-15T03:00:00Z")),
            "anna",
            ts("2026-10-21T08:00:00Z"),
        )
        .await
        .unwrap();
    assert_eq!(run.times.since, ts("2026-10-14T03:00:00Z"));
}

#[tokio::test]
async fn triggers_that_cant_run_are_errors() {
    let (scheduler, _db) = scheduler_with(dag(&json!({}))).await;
    let now = ts("2026-10-21T08:00:00Z");
    let error = scheduler
        .trigger(&sync(), Some(ts("2026-10-22T00:00:00Z")), "anna", now)
        .await
        .unwrap_err();
    assert!(matches!(error, SchedulerError::ManualRun(_)), "{error}");
    let other = DagId::new("other").unwrap();
    let error = scheduler
        .trigger(&other, None, "anna", now)
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "DAG `other` can't run: it doesn't exist, was removed or is in conflict"
    );
}

#[tokio::test]
async fn a_dag_whose_schedule_cant_be_evaluated_is_skipped() {
    let broken = json!({"kind": "cron", "expression": "0 3 * * *", "timezone": "Mars/Base", "catchup": false});
    let (scheduler, db) = scheduler_with(dag(&json!({"trigger": broken}))).await;
    db.set_paused(&sync(), false).await.unwrap();
    let pass = scheduler.pass(ts("2026-10-21T08:00:00Z")).await.unwrap();
    assert_eq!(pass.created, []);
    assert_eq!(
        pass.skipped[0].to_string(),
        "DAG `sync`: unknown time zone `Mars/Base`"
    );
    // B154: logged once, not every round it stays skipped.
    assert_eq!(pass.newly_skipped, [sync()]);
    let again = scheduler.pass(ts("2026-10-21T08:01:00Z")).await.unwrap();
    assert_eq!(again.skipped.len(), 1);
    assert_eq!(again.newly_skipped, Vec::<DagId>::new());
    let error = scheduler
        .trigger(&sync(), None, "anna", ts("2026-10-21T08:00:00Z"))
        .await
        .unwrap_err();
    assert!(matches!(error, SchedulerError::FireTimes { .. }), "{error}");
}

#[tokio::test]
async fn a_manual_run_triggered_again_with_its_id_is_the_same_run() {
    // B7: `trigger_run` passes its command's ID, so applying it again creates nothing new.
    let (scheduler, db) = scheduler_with(dag(&json!({}))).await;
    let now = ts("2026-10-21T08:00:00Z");
    let id = "01a16884-4f28-7563-9d35-7d0555a017f1";
    let first = scheduler
        .trigger_as(
            Some(&RunId::new(id)),
            &sync(),
            None,
            (None, None),
            "anna",
            now,
        )
        .await
        .unwrap();
    let again = scheduler
        .trigger_as(
            Some(&RunId::new(id)),
            &sync(),
            None,
            (None, None),
            "anna",
            now,
        )
        .await
        .unwrap();
    assert_eq!((first.run_id.as_str(), again.run_id.as_str()), (id, id));
    assert_eq!(db.running_count(&sync()).await.unwrap(), 1);
}

#[tokio::test]
async fn a_dag_catching_up_gets_at_most_so_many_runs_a_round() {
    // B18: a DAG catching up after a long pause had every due run created in one round.
    let (scheduler, db) = scheduler_with(dag(&json!({
        "trigger": {"kind": "cron", "expression": "0 * * * *", "timezone": "UTC",
                    "catchup": true, "start": "2026-10-01T00:00:00Z"},
        "max_active_runs": 1000
    })))
    .await;
    execute(&db, "UPDATE dag_triggers SET paused = FALSE").await;
    let now = ts("2026-10-03T00:30:00Z");
    assert_eq!(
        planned(&scheduler.pass(now).await.unwrap()).len(),
        SCHEDULED_PER_ROUND
    );
    assert_eq!(
        planned(&scheduler.pass(now).await.unwrap()).len(),
        SCHEDULED_PER_ROUND
    );
}

/// The comparison test's DAGs (archive/PROJECT.md, "Quiet DAGs"): each kind of trigger, some quiet
/// most of the time.
fn timeline_dags() -> Vec<Dag> {
    let cron = |expression: &str, catchup: bool, start: &str| {
        json!({"kind": "cron", "expression": expression, "timezone": "UTC",
               "catchup": catchup, "start": start})
    };
    let every =
        |seconds: u64| json!({"kind": "every", "interval_ms": seconds * 1000, "catchup": false});
    [
        ("daily", cron("0 3 * * *", false, "2026-10-01T00:00:00Z")),
        ("every5", every(300)),
        ("every90", every(90)),
        ("hourly", cron("0 * * * *", true, "2026-10-26T20:00:00Z")),
        (
            "once",
            json!({"kind": "once", "at": "2026-10-27T02:30:00Z"}),
        ),
        ("manual", json!({"kind": "none"})),
        ("later", cron("*/20 * * * *", false, "2026-10-01T00:00:00Z")),
    ]
    .into_iter()
    .map(|(id, trigger)| {
        let mut dag = dag(&json!({"trigger": trigger}));
        dag.id = DagId::new(id).unwrap();
        dag
    })
    .collect()
}

/// A database holding the timeline's DAGs, every one unpaused but `later`.
async fn timeline_db() -> Database {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "h1",
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w1"),
            parsed_at: ts("2026-10-27T00:00:00Z"),
            files: &[],
        })
        .await
        .unwrap();
    let changes: Vec<DagChange> = timeline_dags()
        .into_iter()
        .map(|dag| DagChange::Define {
            dag: Box::new(dag),
            parse_id: parse_id.clone(),
            pause: false,
        })
        .collect();
    db.apply_dag_changes(&changes, ts("2026-10-27T00:00:00Z"))
        .await
        .unwrap();
    for dag in timeline_dags().iter().filter(|d| d.id.as_str() != "later") {
        db.set_paused(&dag.id, false).await.unwrap();
    }
    db
}

/// The IDs of the running runs, in one query.
async fn running(db: &Database) -> Vec<String> {
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("expected SQLite")
    };
    sqlx::query_scalar("SELECT id FROM runs WHERE state = 'running'")
        .fetch_all(pool)
        .await
        .unwrap()
}

/// Three hours of rounds every 20 s through `scheduler`: runs end 30 s after they start
/// (waking their DAG, as execution does), `manual` is triggered twice and `later` unpaused
/// (waking it, as the commander does). Every run at the end, without its ID.
async fn timeline(scheduler: &Scheduler, db: &Database) -> Vec<String> {
    timeline_marking(scheduler, db, true).await
}

/// As [`timeline`], the unpause marked only if `mark_unpause` (else a missed mark).
async fn timeline_marking(scheduler: &Scheduler, db: &Database, mark_unpause: bool) -> Vec<String> {
    let start = ts("2026-10-27T01:00:00Z");
    let manual = DagId::new("manual").unwrap();
    let later = DagId::new("later").unwrap();
    for step in 0..=540 {
        let now = start + jiff::SignedDuration::from_secs(step * 20);
        match step {
            90 | 285 => {
                scheduler.trigger(&manual, None, "me", now).await.unwrap();
            }
            210 => {
                db.set_paused(&later, false).await.unwrap();
                if mark_unpause {
                    scheduler.wakes().wake(&later, WakeReason::Command);
                }
            }
            _ => {}
        }
        scheduler.pass(now).await.unwrap();
        for run_id in running(db).await {
            let run = db.run_record(&RunId::new(&run_id)).await.unwrap().unwrap();
            let ran_long = run
                .started_at
                .is_some_and(|at| now.duration_since(at) >= jiff::SignedDuration::from_secs(30));
            if ran_long {
                db.finish_run(&RunId::new(&run_id), RunState::Success, now)
                    .await
                    .unwrap();
                scheduler.wakes().wake(&run.dag_id, WakeReason::RunEnded);
            }
        }
    }
    let mut runs = Vec::new();
    for dag in timeline_dags() {
        for run in db.dag_runs(&dag.id, None, 1000).await.unwrap() {
            runs.push(format!(
                "{} {} for {} at {} started {:?} ended {:?} {}",
                run.dag_id,
                run.kind,
                run.planned_for,
                run.triggered_at,
                run.started_at,
                run.ended_at,
                run.state
            ));
        }
    }
    runs.sort();
    runs
}

#[tokio::test]
async fn quiet_dags_create_the_same_runs_at_the_same_times_as_visiting_every_dag() {
    let every_round = QuietSettings { enabled: false };
    let db = timeline_db().await;
    let full = timeline(
        &Scheduler::with_quiet(db.clone(), every_round, Wakes::default()),
        &db,
    )
    .await;
    let db = timeline_db().await;
    let quiet = Scheduler::with_quiet(db.clone(), QuietSettings::default(), Wakes::default());
    let metrics = crate::metrics::MasterMetrics::default();
    quiet.set_metrics(metrics.clone());
    let split = timeline(&quiet, &db).await;
    // The quiet path was taken: DAGs turned quiet and were woken by their timers and marks,
    // and the sweep never found one a mark had missed.
    let wakes = |reason: &str| {
        metrics
            .dag_wakes
            .get_or_create(&crate::metrics::ReasonLabels {
                reason: reason.to_owned(),
            })
            .get()
    };
    assert!(wakes("timer") > 0, "no timer wakes");
    assert!(wakes("run_ended") + wakes("command") > 0, "no marks");
    assert_eq!(wakes("sweep"), 0);
    // Every DAG ran: the timeline exercises each trigger.
    for dag in timeline_dags() {
        assert!(
            full.iter()
                .any(|run| run.starts_with(&format!("{} ", dag.id))),
            "{} never ran:\n{full:#?}",
            dag.id
        );
    }
    assert!(full.len() > 100, "{}", full.len());
    assert_eq!(split, full);
}

#[tokio::test]
async fn a_queued_run_wakes_its_quiet_dag_whatever_stored_it() {
    let (scheduler, db) = scheduler_with(dag(&json!({"trigger": {"kind": "none"}}))).await;
    db.set_paused(&sync(), false).await.unwrap();
    let start = ts("2026-10-27T12:00:00Z");
    let after = |seconds| start + jiff::SignedDuration::from_secs(seconds);
    scheduler.pass(start).await.unwrap();
    scheduler.pass(after(60)).await.unwrap();
    // Quiet now; a chained or event run (M4) is stored queued without a mark.
    let active = db.active_dags().await.unwrap().remove(0);
    let times = RunTimes {
        planned_for: after(61),
        since: after(61),
    };
    let no_params = serde_json::json!({});
    let mut run = new_run(
        &active,
        RunKind::Event,
        times,
        after(61),
        "an event",
        &no_params,
    );
    run.state = RunState::Queued;
    let run_id = db.insert_run(&run).await.unwrap().unwrap();
    // The next round starts it: the queued run woke its DAG.
    let pass = scheduler.pass(after(62)).await.unwrap();
    assert_eq!(pass.started, [run_id]);
}

#[tokio::test]
async fn a_scheduled_dag_visited_for_its_queued_run_isnt_written_again_unchanged() {
    // Codex's review of M5.2b: a scheduled DAG held by `max_active_runs`, its queued run
    // waiting, was visited for that run every round and its unchanged next fire time written
    // each time; a write wakes another round (decision 502), so rounds never settled.
    let (scheduler, db) = scheduler_with(dag(&json!({}))).await;
    db.set_paused(&sync(), false).await.unwrap();
    let start = ts("2026-10-21T08:00:00Z");
    let after = |seconds| start + jiff::SignedDuration::from_secs(seconds);
    // The day's run starts and holds the one place.
    scheduler.pass(start).await.unwrap();
    let active = db.active_dags().await.unwrap().remove(0);
    let times = RunTimes {
        planned_for: after(1),
        since: after(1),
    };
    let no_params = serde_json::json!({});
    let mut run = new_run(
        &active,
        RunKind::Manual,
        times,
        after(1),
        "anna",
        &no_params,
    );
    run.state = RunState::Queued;
    db.insert_run(&run).await.unwrap().unwrap();
    // The first visit for the queued run may store what changed; later ones write nothing.
    scheduler.pass(after(2)).await.unwrap();
    let writes = db.writes_ended();
    for n in 3..6 {
        let pass = scheduler.pass(after(n)).await.unwrap();
        assert!(pass.started.is_empty(), "the queued run stays held");
    }
    assert_eq!(
        db.writes_ended(),
        writes,
        "visits that changed nothing wrote"
    );
}

#[tokio::test]
async fn an_unpause_whose_mark_is_missed_is_found_by_its_cleared_fire_time() {
    // Decision 485: unpausing clears the DAG's stored next fire time, so the next round
    // visits it whatever marked it: the same runs at the same times as visiting every DAG.
    let every_round = QuietSettings { enabled: false };
    let db = timeline_db().await;
    let full = timeline(
        &Scheduler::with_quiet(db.clone(), every_round, Wakes::default()),
        &db,
    )
    .await;
    let db = timeline_db().await;
    let quiet = Scheduler::with_quiet(db.clone(), QuietSettings::default(), Wakes::default());
    let metrics = crate::metrics::MasterMetrics::default();
    quiet.set_metrics(metrics.clone());
    let missed = timeline_marking(&quiet, &db, false).await;
    let unknown = metrics
        .dag_wakes
        .get_or_create(&crate::metrics::ReasonLabels {
            reason: "unknown".to_owned(),
        })
        .get();
    assert!(unknown >= 1, "no visit for a cleared fire time");
    assert_eq!(missed, full);
    // What is stored is what a visit of every DAG from scratch stores: nothing changes.
    let stored = db.next_fires().await.unwrap();
    assert!(
        stored.values().all(Option::is_some),
        "every scheduled DAG's next fire time stored: {stored:?}"
    );
    let end = ts("2026-10-27T01:00:00Z") + jiff::SignedDuration::from_secs(540 * 20);
    Scheduler::with_quiet(
        db.clone(),
        QuietSettings { enabled: false },
        Wakes::default(),
    )
    .pass(end)
    .await
    .unwrap();
    assert_eq!(db.next_fires().await.unwrap(), stored);
}

/// R1.5.2e: a scheduler told by the master's settings, its bounds and how far ahead a run's
/// `--for` may be.
#[tokio::test]
async fn a_scheduler_takes_its_share_of_the_settings() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    let mut settings = crate::core::Settings {
        for_future_tolerance: std::time::Duration::from_secs(90),
        ..crate::core::Settings::default()
    };
    settings.rounds.scheduled_runs = 11;
    settings.rounds.planning_pass_runs = 12;
    settings.quiet.enabled = false;
    let wakes = Wakes::default();
    let scheduler = Scheduler::of(db, &settings, wakes.clone());
    assert!(
        !scheduler.quiet.lock().unwrap().enabled(),
        "every DAG every round"
    );
    let etl = DagId::new("etl").unwrap();
    wakes.wake(&etl, crate::quiet::WakeReason::Command);
    assert!(
        scheduler.wakes().take().contains_key(&etl),
        "woken through what changes runs"
    );
    assert_eq!(scheduler.scheduled_per_round, 11);
    assert_eq!(scheduler.plan_limits.runs_per_pass, 12);
    assert_eq!(
        scheduler.plan_limits.for_tolerance,
        jiff::SignedDuration::from_secs(90)
    );
}
