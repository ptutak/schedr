use super::*;
use schedr_model::RunId;

const RUN: &str = "01a00000-0000-7000-8000-000000000001";

fn line(run: Option<&str>, n: usize) -> TimelineLine {
    let about = match run {
        Some(run) => About::Run {
            run_id: RunId::new(run.to_owned()),
            task: None,
        },
        None => About::Dag("etl".to_owned()),
    };
    TimelineLine {
        about,
        at: "2026-11-30T10:00:00Z".parse().unwrap(),
        level: Level::Info,
        message: format!("line {n}"),
    }
}

fn messages(lines: &[TimelineLine]) -> Vec<String> {
    lines.iter().map(|l| l.message.clone()).collect()
}

#[test]
fn a_full_ring_lets_its_oldest_go_counted_never_the_newest() {
    let timeline = Timeline::new(3);
    timeline.publish((0..5).map(|n| line(Some(RUN), n)));
    timeline.publish([line(None, 5)]);
    let (lines, dropped) = timeline.take();
    assert_eq!(messages(&lines), ["line 3", "line 4", "line 5"]);
    assert_eq!(
        dropped,
        BTreeMap::from([(
            About::Run {
                run_id: RunId::new(RUN.to_owned()),
                task: None
            },
            3
        )])
    );
    let (lines, dropped) = timeline.take();
    assert!(lines.is_empty() && dropped.is_empty(), "taken whole");
}

#[tokio::test]
async fn half_the_room_used_wakes_the_writer() {
    let timeline = Timeline::new(4);
    timeline.publish([line(None, 0)]);
    let woken = tokio::time::timeout(Duration::from_millis(50), timeline.inner.wake.notified());
    assert!(woken.await.is_err(), "a quarter: not yet");
    timeline.publish([line(None, 1)]);
    let woken = tokio::time::timeout(Duration::from_secs(1), timeline.inner.wake.notified());
    assert!(woken.await.is_ok(), "half: woken");
}

#[tokio::test]
async fn the_writer_says_what_was_dropped_first_then_writes_and_prunes_what_it_touched() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let settings = TimelineSettings {
        queue: 2,
        kept: 2,
        ..TimelineSettings::default()
    };
    let timeline = Timeline::new(settings.queue);
    let mut writer = Writer::new(db.clone(), settings);
    timeline.publish((0..4).map(|n| line(Some(RUN), n)));
    let mut to_db = db.timeline_writer(std::time::Duration::from_secs(2)).await;
    writer
        .flush(
            &mut to_db,
            timeline.take(),
            "2026-11-30T10:00:01Z".parse().unwrap(),
        )
        .await;
    let stored = db.run_timeline(&RunId::new(RUN), 10, None).await.unwrap();
    let read: Vec<&str> = stored.iter().map(|s| s.line.message.as_str()).collect();
    assert_eq!(read.len(), 3, "{read:?}");
    assert_eq!(read[..2], ["line 3", "line 2"]);
    assert!(
        read[2].starts_with("2 line(s) of this timeline dropped"),
        "{read:?}"
    );
    writer.prune(&mut to_db).await;
    assert_eq!(
        db.run_timeline(&RunId::new(RUN), 10, None)
            .await
            .unwrap()
            .len(),
        2
    );
    assert!(writer.touched.0.is_empty(), "forgotten once pruned");
}

/// agy's review of M5.3k: the writer ends once its ring is gone (its master's core dropped),
/// its connection with it, rather than looping on for the process's life.
#[tokio::test]
async fn the_writer_ends_once_its_ring_is_dropped() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let settings = TimelineSettings {
        flush_interval: std::time::Duration::from_secs(3_600),
        ..TimelineSettings::default()
    };
    let timeline = Timeline::new(settings.queue);
    let ring = std::sync::Arc::downgrade(&timeline.inner);
    let writer = tokio::spawn(Writer::new(db, settings).run(ring));
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    assert!(!writer.is_finished(), "it writes while the ring is there");
    drop(timeline);
    // At once, not at its next flush (agy's third review: an hour's interval held it an hour).
    let ended = tokio::time::timeout(std::time::Duration::from_millis(500), writer).await;
    assert!(ended.is_ok(), "the writer outlived its ring");
}

/// agy's third review of M5.3k: what a cut-off prune didn't reach goes first next time, before
/// names written to again.
#[test]
fn a_prunes_carried_names_go_first() {
    let touched: BTreeSet<String> = ["a", "c"].map(str::to_owned).into();
    let order = carried_first(vec!["b".to_owned(), "c".to_owned()], touched);
    assert_eq!(order, ["b", "c", "a"]);
}
