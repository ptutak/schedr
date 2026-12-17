use schedr_model::WorkId;
use std::sync::Mutex;

use pretty_assertions::assert_eq;
use schedr_proto::pb;

use super::*;

fn finished(attempt_id: &str) -> JournalRecord {
    JournalRecord::Finished(pb::Finished {
        attempt_id: attempt_id.to_owned(),
        ..pb::Finished::default()
    })
}

/// What the writer reported, in order: (attempt, tag, on disk).
type Reported = Arc<Mutex<Vec<(WorkId, &'static str, bool)>>>;

/// A writer over a fresh journal, and what it reported.
fn writer(stall: Duration) -> (tempfile::TempDir, Journal, Writer<&'static str>, Reported) {
    let dir = tempfile::TempDir::new().unwrap();
    let journal = Journal::new(dir.path().join("journal"));
    let reported = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&reported);
    let writer = Writer::start(
        journal.clone(),
        move |w: Written<&'static str>| {
            seen.lock()
                .unwrap()
                .push((w.attempt_id, w.then, w.result.is_ok()));
        },
        stall,
    );
    (dir, journal, writer, reported)
}

fn ids(journal: &Journal) -> Vec<String> {
    let mut ids: Vec<String> = journal
        .records()
        .unwrap()
        .into_iter()
        .map(|(id, _)| id.into_string())
        .collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn each_request_is_on_disk_when_it_is_reported() {
    let (_dir, journal, writer, reported) = writer(Duration::ZERO);
    writer.submit(
        &WorkId::new("a1"),
        Op::Write(Box::new(finished("a1"))),
        "a1 written",
    );
    writer.submit(
        &WorkId::new("a2"),
        Op::Write(Box::new(finished("a2"))),
        "a2 written",
    );
    writer.flush().await;
    assert_eq!(ids(&journal), ["a1", "a2"]);
    let mut seen = reported.lock().unwrap().clone();
    seen.sort();
    assert_eq!(
        seen,
        [
            (WorkId::new("a1"), "a1 written", true),
            (WorkId::new("a2"), "a2 written", true),
        ]
    );
}

#[tokio::test]
async fn an_attempts_requests_keep_their_order() {
    // Its `running`, then its `finished`, then its removal, handed in at once: each waits for
    // the group after the one before it (in one group, two writes of one file would race, and
    // the removal could come before them).
    let (_dir, journal, writer, reported) = writer(Duration::from_millis(20));
    writer.submit(
        &WorkId::new("a1"),
        Op::Write(Box::new(JournalRecord::Running(None))),
        "running",
    );
    writer.submit(
        &WorkId::new("a1"),
        Op::Write(Box::new(finished("a1"))),
        "finished",
    );
    writer.submit(
        &WorkId::new("a2"),
        Op::Write(Box::new(finished("a2"))),
        "other",
    );
    writer.flush().await;
    let records = journal.records().unwrap();
    let a1 = records.iter().find(|(id, _)| id == "a1").map(|(_, r)| r);
    assert_eq!(a1, Some(&finished("a1")), "the later write last");
    writer.submit(&WorkId::new("a1"), Op::Remove, "removed");
    writer.submit(
        &WorkId::new("a1"),
        Op::Write(Box::new(finished("a1"))),
        "written again",
    );
    writer.flush().await;
    let order: Vec<&str> = reported
        .lock()
        .unwrap()
        .iter()
        .filter(|(id, _, _)| id == "a1")
        .map(|(_, tag, _)| *tag)
        .collect();
    assert_eq!(order, ["running", "finished", "removed", "written again"]);
    assert_eq!(
        ids(&journal),
        ["a1", "a2"],
        "the write after the removal stays"
    );
}

#[tokio::test]
async fn requests_pending_together_are_written_as_one_group() {
    // A slow disk: the first request's group holds the writer; the five that arrive meanwhile
    // go out together, not one by one (six groups). Counted by their group numbers, not timed
    // (B294: a slow runner took 471 ms for two groups' 200).
    let stall = Duration::from_millis(100);
    let dir = tempfile::TempDir::new().unwrap();
    let journal = Journal::new(dir.path().join("journal"));
    let groups = Arc::new(Mutex::new(std::collections::BTreeSet::new()));
    let seen = Arc::clone(&groups);
    let writer = Writer::start(
        journal.clone(),
        move |w: Written<&'static str>| {
            seen.lock().unwrap().insert(w.group);
        },
        stall,
    );
    writer.submit(
        &WorkId::new("a0"),
        Op::Write(Box::new(finished("a0"))),
        "first",
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    for id in ["a1", "a2", "a3", "a4", "a5"] {
        writer.submit(&WorkId::new(id), Op::Write(Box::new(finished(id))), "later");
    }
    writer.flush().await;
    assert_eq!(ids(&journal).len(), 6);
    // Two, or three when the runner is slow enough that a1 starts a group of its own before
    // the rest arrive: never one per request.
    let count = groups.lock().unwrap().len();
    assert!((2..=3).contains(&count), "{count} groups for six requests");
}

#[tokio::test]
async fn flush_waits_for_what_is_still_being_written() {
    let (_dir, journal, writer, _reported) = writer(Duration::from_millis(100));
    writer.submit(
        &WorkId::new("a1"),
        Op::Write(Box::new(finished("a1"))),
        "written",
    );
    writer.flush().await;
    assert_eq!(ids(&journal), ["a1"]);
}

#[tokio::test]
async fn a_removal_of_files_never_written_is_no_error() {
    let (_dir, _journal, writer, reported) = writer(Duration::ZERO);
    writer.submit(&WorkId::new("gone"), Op::Remove, "removed");
    writer.flush().await;
    assert_eq!(
        reported.lock().unwrap().clone(),
        [(WorkId::new("gone"), "removed", true)]
    );
}

#[tokio::test]
async fn another_attempts_request_doesnt_wait_for_a_group_in_flight() {
    // Two groups at once: a2, handed in while a1's group is on a slow disk, is written beside
    // it, not after it. Told by the gap between their reports, not the whole run's time (a
    // loaded `make check` stretched that past its bound, 1.703 s against 1.7, 2026-11-26): one
    // after the other, a2 comes a whole stall after a1; beside it, within a small part of one.
    let stall = Duration::from_secs(1);
    let dir = tempfile::TempDir::new().unwrap();
    let journal = Journal::new(dir.path().join("journal"));
    let when: Arc<Mutex<Vec<(String, Instant)>>> = Arc::default();
    let seen = Arc::clone(&when);
    let writer = Writer::start(
        journal.clone(),
        move |w: Written<&'static str>| {
            seen.lock()
                .unwrap()
                .push((String::from(w.attempt_id), Instant::now()));
        },
        stall,
    );
    writer.submit(
        &WorkId::new("a1"),
        Op::Write(Box::new(finished("a1"))),
        "first",
    );
    tokio::time::sleep(Duration::from_millis(30)).await;
    writer.submit(
        &WorkId::new("a2"),
        Op::Write(Box::new(finished("a2"))),
        "second",
    );
    writer.flush().await;
    assert_eq!(ids(&journal), ["a1", "a2"]);
    let when = when.lock().unwrap().clone();
    let at = |id: &str| when.iter().find(|(i, _)| *i == id).unwrap().1;
    // After it, a2's write starts when a1's group ends: a whole stall after a1's report at
    // least. Beside it, a2's group lags a1's only by how late it started, which a loaded suite
    // stretched to 0.6 s (B339: the half-stall bound counted that as waiting).
    let gap = at("a2").saturating_duration_since(at("a1"));
    assert!(
        gap < stall * 9 / 10,
        "beside it, not after it: a2 reported {gap:?} after a1"
    );
}
