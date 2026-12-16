use pretty_assertions::assert_eq;
use schedr_model::{DagId, RunId};

use super::*;

const RUN: &str = "01a00000-0000-7000-8000-000000000001";
const OTHER_RUN: &str = "01a00000-0000-7000-8000-000000000002";

async fn db() -> Database {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    db
}

fn at(second: u32) -> Timestamp {
    format!("2026-11-30T10:00:{second:02}Z").parse().unwrap()
}

fn line(run: Option<&str>, n: u32) -> TimelineLine {
    let about = match run {
        Some(run) => About::Run {
            run_id: RunId::new(run.to_owned()),
            task: Some(("extract".to_owned(), None)),
        },
        None => About::Dag("etl".to_owned()),
    };
    TimelineLine {
        about,
        at: at(n),
        level: if n.is_multiple_of(2) {
            Level::Info
        } else {
            Level::Warning
        },
        message: format!("line {n}"),
    }
}

fn messages(lines: &[StoredLine]) -> Vec<String> {
    lines.iter().map(|l| l.line.message.clone()).collect()
}

#[tokio::test]
async fn a_runs_and_a_dags_lines_are_read_newest_first_and_paged() {
    let db = db().await;
    let mut lines: Vec<TimelineLine> = (0..4).map(|n| line(Some(RUN), n)).collect();
    lines.push(line(None, 10));
    lines.push(line(Some(OTHER_RUN), 11));
    assert_eq!(db.add_timeline(&lines).await.unwrap(), 6);
    let run = db.run_timeline(&RunId::new(RUN), 3, None).await.unwrap();
    assert_eq!(messages(&run), ["line 3", "line 2", "line 1"]);
    assert_eq!(run[0].line, line(Some(RUN), 3), "as written");
    let older = db
        .run_timeline(&RunId::new(RUN), 3, Some(run[2].id))
        .await
        .unwrap();
    assert_eq!(messages(&older), ["line 0"]);
    // A DAG's own: no run's.
    let own = db
        .dag_timeline(&DagId::new("etl").unwrap(), 10, None)
        .await
        .unwrap();
    assert_eq!(messages(&own), ["line 10"]);
    assert_eq!(db.add_timeline(&[]).await.unwrap(), 0);
}

#[tokio::test]
async fn pruning_keeps_the_newest_of_each_and_nothing_else_is_touched() {
    let db = db().await;
    let mut lines: Vec<TimelineLine> = (0..5).map(|n| line(Some(RUN), n)).collect();
    lines.extend((20..23).map(|n| line(None, n)));
    lines.extend((30..32).map(|n| line(Some(OTHER_RUN), n)));
    db.add_timeline(&lines).await.unwrap();
    let gone = db
        .prune_timeline(&[RunId::new(RUN.to_owned())], &["etl".to_owned()], 2)
        .await
        .unwrap();
    assert_eq!(gone, 3 + 1);
    assert_eq!(
        messages(&db.run_timeline(&RunId::new(RUN), 10, None).await.unwrap()),
        ["line 4", "line 3"]
    );
    assert_eq!(
        messages(
            &db.dag_timeline(&DagId::new("etl").unwrap(), 10, None)
                .await
                .unwrap()
        ),
        ["line 22", "line 21"]
    );
    assert_eq!(
        messages(
            &db.run_timeline(&RunId::new(OTHER_RUN), 10, None)
                .await
                .unwrap()
        ),
        ["line 31", "line 30"],
        "not named: not pruned"
    );
    // Fewer than kept: nothing goes.
    let none = db
        .prune_timeline(&[RunId::new(OTHER_RUN.to_owned())], &[], 5)
        .await
        .unwrap();
    assert_eq!(none, 0);
}

#[tokio::test]
async fn many_lines_go_in_chunks_their_order_kept() {
    let db = db().await;
    let lines: Vec<TimelineLine> = (0..250).map(|n| line(Some(RUN), n % 60)).collect();
    assert_eq!(db.add_timeline(&lines).await.unwrap(), 250);
    let read = db.run_timeline(&RunId::new(RUN), 300, None).await.unwrap();
    assert_eq!(read.len(), 250);
    let ids: Vec<i64> = read.iter().map(|l| l.id).collect();
    assert!(
        ids.windows(2).all(|w| w[0] > w[1]),
        "newest first, one order"
    );
    assert_eq!(read[0].line, lines[249]);
    assert_eq!(read[249].line, lines[0]);
}

#[tokio::test]
async fn on_sqlite_the_writer_has_a_connection_of_its_own_its_order_kept() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("t.db").display());
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    let mut writer = db.timeline_writer(std::time::Duration::from_secs(2)).await;
    assert!(writer.own.is_some(), "a file: its own connection");
    let lines: Vec<TimelineLine> = (0..120).map(|n| line(Some(RUN), n % 60)).collect();
    let done = writer.add(&lines, in_secs(5)).await;
    assert_eq!(
        done,
        Done {
            count: 120,
            stopped: None
        }
    );
    // Read through the pool: what the writer committed on its own connection.
    let read = db.run_timeline(&RunId::new(RUN), 200, None).await.unwrap();
    assert_eq!(read.len(), 120);
    assert_eq!(read[0].line, lines[119]);
    assert_eq!(read[119].line, lines[0]);
}

/// agy's reviews of M5.3k: the writer waits for this process's turn to write (B266) before a
/// statement starts, until its deadline: past it, nothing starts, so nothing commits later.
#[tokio::test]
async fn a_write_given_up_while_the_round_writes_is_never_committed_later() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("t.db").display());
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    let mut writer = db.timeline_writer(std::time::Duration::from_secs(2)).await;
    let round = db.sqlite_writer().await.unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(50);
    let done = writer.add(&[line(Some(RUN), 0)], deadline).await;
    assert_eq!(done.count, 0, "it waits for the round's turn: {done:?}");
    assert!(done.stopped.is_some());
    drop(round);
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert_eq!(
        db.run_timeline(&RunId::new(RUN), 10, None).await.unwrap(),
        Vec::new()
    );
}

fn in_secs(seconds: u64) -> tokio::time::Instant {
    tokio::time::Instant::now() + std::time::Duration::from_secs(seconds)
}

/// agy's second review of M5.3k: pruning says how far it got, DAGs first, then runs; past its
/// deadline it starts nothing.
#[tokio::test]
async fn the_writer_prunes_dags_then_runs_and_says_how_far_it_got() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let mut writer = db.timeline_writer(std::time::Duration::from_secs(2)).await;
    let lines: Vec<TimelineLine> = (0..3).map(|n| line(Some(RUN), n)).collect();
    writer.add(&lines, in_secs(5)).await;
    let past = tokio::time::Instant::now();
    let none = writer
        .prune(&[], &[RunId::new(RUN.to_owned())], 1, past)
        .await;
    assert_eq!(none.count, 0);
    assert!(none.stopped.is_some());
    assert_eq!(
        db.run_timeline(&RunId::new(RUN), 10, None)
            .await
            .unwrap()
            .len(),
        3
    );
    let dag = "sync".to_owned();
    let done = writer
        .prune(&[dag], &[RunId::new(RUN.to_owned())], 1, in_secs(5))
        .await;
    assert_eq!(
        done,
        Done {
            count: 2,
            stopped: None
        }
    );
    assert_eq!(
        db.run_timeline(&RunId::new(RUN), 10, None)
            .await
            .unwrap()
            .len(),
        1
    );
}
