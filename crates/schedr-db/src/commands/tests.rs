use pretty_assertions::assert_eq;
use schedr_model::{DagId, RunId};
use serde_json::json;
use sqlx::AssertSqlSafe;

use super::*;

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

async fn migrated() -> Database {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    db
}

fn pause() -> Command {
    Command::PauseDag {
        dag_id: DagId::new("sync").unwrap(),
        cancel_runs: false,
    }
}

#[tokio::test]
async fn commands_wait_as_pending_oldest_first() {
    let db = migrated().await;
    let second = db
        .insert_command(&pause(), "anna", ts("2026-10-21T08:00:01Z"))
        .await
        .unwrap();
    let first = db
        .insert_command(
            &Command::CancelRun {
                run_id: RunId::new("r1".to_owned()),
            },
            "piotr",
            ts("2026-10-21T08:00:00Z"),
        )
        .await
        .unwrap();
    let pending = db.pending_commands(100).await.unwrap();
    let ids: Vec<&str> = pending.iter().map(|c| c.id.as_str()).collect();
    assert_eq!(ids, [first.as_str(), second.as_str()]);
    assert_eq!(pending[1].command, Ok(pause()));
    assert_eq!(pending[1].requested_by, "anna");
    assert_eq!(pending[0].requested_at, ts("2026-10-21T08:00:00Z"));
    let record = db.command(&second).await.unwrap().unwrap();
    assert_eq!(
        (record.kind.as_str(), record.status, record.decided_at),
        ("pause_dag", CommandStatus::Pending, None)
    );
    assert_eq!(record.requested_at, ts("2026-10-21T08:00:01Z"));
}

#[tokio::test]
async fn pending_commands_are_read_so_many_at_a_time() {
    // B52: a backlog read a round's worth at a time, the oldest first.
    let db = migrated().await;
    let mut ids = Vec::new();
    for second in 0..3 {
        let at = ts(&format!("2026-10-21T08:00:0{second}Z"));
        ids.push(db.insert_command(&pause(), "anna", at).await.unwrap());
    }
    let pending = db.pending_commands(2).await.unwrap();
    let read: Vec<&str> = pending.iter().map(|c| c.id.as_str()).collect();
    assert_eq!(read, [ids[0].as_str(), ids[1].as_str()]);
}

#[tokio::test]
async fn a_command_is_decided_once() {
    let db = migrated().await;
    let id = db
        .insert_command(&pause(), "anna", ts("2026-10-21T08:00:00Z"))
        .await
        .unwrap();
    let result = json!({"run_id": "r1"});
    let now = ts("2026-10-21T08:00:02Z");
    assert!(
        db.decide_command(&id, CommandStatus::Applied, None, Some(&result), now)
            .await
            .unwrap()
    );
    assert!(
        !db.decide_command(&id, CommandStatus::Rejected, Some("late"), None, now)
            .await
            .unwrap()
    );
    let record = db.command(&id).await.unwrap().unwrap();
    assert_eq!(record.status, CommandStatus::Applied);
    assert_eq!(record.result, Some(result));
    assert_eq!(record.reason, None);
    assert_eq!(record.decided_at, Some(now));
    assert_eq!(db.pending_commands(100).await.unwrap(), []);
    assert_eq!(
        db.command("0190a3e5-0000-7000-8000-000000000000")
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn payloads_that_dont_read_are_reported_for_rejection() {
    let db = migrated().await;
    let id = db
        .insert_command(&pause(), "anna", ts("2026-10-21T08:00:00Z"))
        .await
        .unwrap();
    let crate::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("expected SQLite")
    };
    sqlx::query(AssertSqlSafe(
        "UPDATE commands SET payload = '{\"kind\": \"drop_everything\"}'".to_owned(),
    ))
    .execute(pool)
    .await
    .unwrap();
    let pending = db.pending_commands(100).await.unwrap();
    assert_eq!(pending[0].id, id);
    assert!(pending[0].command.is_err());
    // Damaged outside schedr: the index over `result` (evaluated on every write) refuses
    // anything but JSON, so it goes first.
    sqlx::query("DROP INDEX commands_by_result_run")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query(AssertSqlSafe(
        "UPDATE commands SET status = 'applied', result = 'not json'".to_owned(),
    ))
    .execute(pool)
    .await
    .unwrap();
    let error = db.command(&id).await.unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with("invalid stored data in commands.result: "),
        "{error}"
    );
}

#[tokio::test]
async fn sqlite_has_no_command_notifications() {
    let db = migrated().await;
    assert!(db.command_notifications().await.unwrap().is_none());
    assert_eq!(COMMANDS_CHANNEL, "schedr_commands");
}

#[tokio::test]
async fn a_command_marked_applying_reads_so_until_decided() {
    let db = migrated().await;
    let id = db
        .insert_command(&pause(), "anna", ts("2026-10-21T08:00:00Z"))
        .await
        .unwrap();
    assert!(!db.pending_commands(100).await.unwrap()[0].applying);
    db.mark_applying(&id, ts("2026-10-21T08:00:01Z"))
        .await
        .unwrap();
    assert!(db.pending_commands(100).await.unwrap()[0].applying);
    db.decide_command(
        &id,
        CommandStatus::Applied,
        None,
        None,
        ts("2026-10-21T08:00:02Z"),
    )
    .await
    .unwrap();
    // A decided command isn't marked again.
    db.mark_applying(&id, ts("2026-10-21T08:00:03Z"))
        .await
        .unwrap();
    assert_eq!(db.pending_commands(100).await.unwrap(), []);
}

#[tokio::test]
async fn a_runs_commands_are_those_naming_it_and_its_trigger() {
    let db = migrated().await;
    let run = "0190a3e5-0000-7000-8000-000000000001";
    let other = "0190a3e5-0000-7000-8000-000000000002";
    let trigger = db
        .insert_command(
            &Command::TriggerRun {
                event: None,
                params: None,
                dag_id: DagId::new("sync").unwrap(),
                planned_for: None,
            },
            "anna",
            ts("2026-10-21T08:00:00Z"),
        )
        .await
        .unwrap();
    db.decide_command(
        &trigger,
        CommandStatus::Applied,
        None,
        Some(&json!({"run_id": run})),
        ts("2026-10-21T08:00:01Z"),
    )
    .await
    .unwrap();
    let retry = db
        .insert_command(
            &Command::RetryTask {
                run_id: RunId::new(run.to_owned()),
                task_id: schedr_model::TaskId::new("extract").unwrap(),
                map_index: None,
            },
            "piotr",
            ts("2026-10-21T08:00:03Z"),
        )
        .await
        .unwrap();
    let cancel = db
        .insert_command(
            &Command::CancelRun {
                run_id: RunId::new(run.to_owned()),
            },
            "piotr",
            ts("2026-10-21T08:00:02Z"),
        )
        .await
        .unwrap();
    db.insert_command(
        &Command::CancelRun {
            run_id: RunId::new(other.to_owned()),
        },
        "piotr",
        ts("2026-10-21T08:00:02Z"),
    )
    .await
    .unwrap();
    db.insert_command(&pause(), "anna", ts("2026-10-21T08:00:02Z"))
        .await
        .unwrap();
    // A pause that cancelled it (and another run) lists it in its result.
    let paused = db
        .insert_command(
            &Command::PauseDag {
                dag_id: DagId::new("sync").unwrap(),
                cancel_runs: true,
            },
            "anna",
            ts("2026-10-21T08:00:04Z"),
        )
        .await
        .unwrap();
    db.decide_command(
        &paused,
        CommandStatus::Applied,
        None,
        Some(&json!({"cancelled_runs": [other, run]})),
        ts("2026-10-21T08:00:05Z"),
    )
    .await
    .unwrap();

    let commands = db.run_commands(&RunId::new(run)).await.unwrap();
    let ids: Vec<&str> = commands.iter().map(|c| c.id.as_str()).collect();
    assert_eq!(
        ids,
        [
            trigger.as_str(),
            cancel.as_str(),
            retry.as_str(),
            paused.as_str()
        ]
    );
    assert_eq!(commands[0].result, Some(json!({"run_id": run})));
    assert_eq!(commands[0].status, CommandStatus::Applied);
    assert_eq!(db.run_commands(&RunId::new(other)).await.unwrap().len(), 2);
    assert_eq!(
        db.run_commands(&RunId::new("0190a3e5-0000-7000-8000-000000000003"))
            .await
            .unwrap(),
        []
    );
}

#[tokio::test]
async fn a_command_sent_again_with_its_key_is_stored_once() {
    // B140: a request whose answer was lost, sent again with its `Idempotency-Key`.
    let db = migrated().await;
    let now = ts("2026-10-21T08:00:00Z");
    let Submitted::New(first) = db
        .submit_command(&pause(), "anna", Some("k1"), now)
        .await
        .unwrap()
    else {
        panic!("expected a new command")
    };
    assert_eq!(
        db.submit_command(&pause(), "anna", Some("k1"), now)
            .await
            .unwrap(),
        Submitted::Again(first.clone())
    );
    // Another person's key is theirs; the same person's key for another command is refused.
    let theirs = db
        .submit_command(&pause(), "piotr", Some("k1"), now)
        .await
        .unwrap();
    assert!(matches!(theirs, Submitted::New(id) if id != first));
    let cancel = Command::CancelRun {
        run_id: RunId::new("r1".to_owned()),
    };
    assert_eq!(
        db.submit_command(&cancel, "anna", Some("k1"), now)
            .await
            .unwrap(),
        Submitted::KeyTaken
    );
    // Without a key, each is new.
    for _ in 0..2 {
        assert!(matches!(
            db.submit_command(&pause(), "anna", None, now)
                .await
                .unwrap(),
            Submitted::New(_)
        ));
    }
    assert_eq!(db.pending_commands(100).await.unwrap().len(), 4);
}

/// B322 (agy's review): the notifications' task ended while the database lives on (its runtime
/// stopped): the next announcement starts it again, and it takes what was marked, rather than
/// sending into a closed channel, which would lose every later notification.
#[tokio::test]
async fn an_ended_announcing_task_is_started_again() {
    // Never connected: the task fails to send, which is the master's poll's to make up.
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://nobody@127.0.0.1:1/none")
        .unwrap();
    let db = Database::from(Pool::Postgres(pool));
    let (closed, _) = tokio::sync::mpsc::channel(1);
    *db.announcer().wake.lock().unwrap() = Some(closed);
    db.announce(Announcer::COMMAND);
    assert!(
        !db.announcer()
            .wake
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .is_closed()
    );
    // The new task is woken and takes the mark.
    assert!(
        taken(&db).await,
        "the started task never took what was marked"
    );
    let wake = db.announcer().wake.lock().unwrap().clone().unwrap();
    // Its send fails (no Postgres there) and it waits for the next: a second mark is taken
    // only once that failure has run its course (B364: the test ended before it, sometimes),
    // by the same task (agy's review of R1.5.2d0: not one started again). The same mark, so
    // no line is the second send's alone.
    db.announce(Announcer::COMMAND);
    assert!(
        taken(&db).await,
        "the task never came back for the next mark"
    );
    let now = db.announcer().wake.lock().unwrap().clone().unwrap();
    assert!(
        !wake.is_closed() && wake.same_channel(&now),
        "the same task"
    );
}

/// Whether the announcing task takes what was marked within five seconds.
async fn taken(db: &Database) -> bool {
    for _ in 0..500 {
        if db.announcer().pending.load(Ordering::SeqCst) == 0 {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}
