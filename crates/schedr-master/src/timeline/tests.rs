use super::*;

const RUN: &str = "01a00000-0000-7000-8000-000000000001";

fn line(run: Option<&str>, n: usize) -> TimelineLine {
    let about = match run {
        Some(run) => About::Run {
            run_id: run.to_owned(),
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
                run_id: RUN.to_owned(),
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
    let mut writer = Writer::new(db.clone(), settings, timeline.clone());
    timeline.publish((0..4).map(|n| line(Some(RUN), n)));
    let mut to_db = db.timeline_writer().await;
    writer
        .flush(&mut to_db, "2026-11-30T10:00:01Z".parse().unwrap())
        .await;
    let stored = db.run_timeline(RUN, 10, None).await.unwrap();
    let read: Vec<&str> = stored.iter().map(|s| s.line.message.as_str()).collect();
    assert_eq!(read.len(), 3, "{read:?}");
    assert_eq!(read[..2], ["line 3", "line 2"]);
    assert!(
        read[2].starts_with("2 line(s) of this timeline dropped"),
        "{read:?}"
    );
    writer.prune().await;
    assert_eq!(db.run_timeline(RUN, 10, None).await.unwrap().len(), 2);
    assert!(writer.touched.0.is_empty(), "forgotten once pruned");
}
