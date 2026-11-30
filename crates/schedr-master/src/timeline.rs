//! The timeline's lines off the master's round (M5.3k): what the master did about a run or a
//! DAG's trigger and why, for people, not durability.
//!
//! A round notes its lines in the dispatcher's memory (rolled back with a failed transaction);
//! when the core's lock is let go they are published here: a ring of a bounded size whose
//! oldest line goes when a new one has no room, never the newest, and never the round waiting.
//! A writer of its own takes the whole ring at once, at its interval or sooner when half of it
//! is used, and stores it in one transaction within a time limit; a failed or slow write drops
//! its lines. What was dropped is said, per run or DAG, by a line of its own in the next write;
//! the runs and DAGs written to are pruned to their newest lines at the prune interval.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use jiff::Timestamp;
use schedr_db::Database;
use schedr_db::timeline::{About, Level, TimelineLine};
use tokio::sync::Notify;

#[cfg(test)]
mod tests;

/// The lines noted under the core's lock, not published yet: one list the dispatcher and its
/// execution share, so a line is noted where its state is decided; the dispatcher's memory
/// snapshots its contents and puts them back with the rest after a failed write.
#[derive(Debug, Clone, Default)]
pub struct Pending(Arc<Mutex<VecDeque<TimelineLine>>>);

impl Pending {
    /// Notes `line`, after the write that makes it true: at most `bound` held, the oldest
    /// going first.
    pub fn note(&self, line: TimelineLine, bound: usize) {
        let mut lines = self.lock();
        lines.push_back(line);
        if lines.len() > bound {
            lines.pop_front();
        }
    }

    /// What is held, for the dispatcher's memory.
    #[must_use]
    pub fn snapshot(&self) -> VecDeque<TimelineLine> {
        self.lock().clone()
    }

    /// Puts back what [`Self::snapshot`] gave.
    pub fn restore(&self, lines: VecDeque<TimelineLine>) {
        *self.lock() = lines;
    }

    /// Every line held, oldest first, none left.
    #[must_use]
    pub fn take(&self) -> Vec<TimelineLine> {
        std::mem::take(&mut *self.lock()).into()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, VecDeque<TimelineLine>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A line of a task's, in its run's timeline (its map index if a mapped one's).
#[must_use]
pub fn of_task(
    (run_id, task_id, map_index): (&str, &schedr_model::TaskId, i32),
    level: Level,
    message: String,
    now: Timestamp,
) -> TimelineLine {
    TimelineLine {
        about: About::Run {
            run_id: run_id.to_owned(),
            task: Some((task_id.to_string(), (map_index >= 0).then_some(map_index))),
        },
        at: now,
        level,
        message,
    }
}

/// A line of a run's own, in its timeline.
#[must_use]
pub fn of_run(run_id: &str, level: Level, message: String, now: Timestamp) -> TimelineLine {
    TimelineLine {
        about: About::Run {
            run_id: run_id.to_owned(),
            task: None,
        },
        at: now,
        level,
        message,
    }
}

/// A line of a DAG's own (its trigger's), in its timeline.
#[must_use]
pub fn of_dag(dag_id: &str, level: Level, message: String, now: Timestamp) -> TimelineLine {
    TimelineLine {
        about: About::Dag(dag_id.to_owned()),
        at: now,
        level,
        message,
    }
}

/// The writer's limits (`SCHEDR_HIDDEN__MASTER__TIMELINE_*`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimelineSettings {
    /// The lines held at most; past them, the oldest go.
    pub queue: usize,
    /// Writes at most this often, sooner when half of `queue` is used.
    pub flush_interval: Duration,
    /// The longest a write may take; past it, its lines are dropped.
    pub write_timeout: Duration,
    /// How often the runs and DAGs written to since are pruned.
    pub prune_interval: Duration,
    /// The lines kept per run and per DAG, the newest.
    pub kept: usize,
}

impl Default for TimelineSettings {
    fn default() -> Self {
        Self {
            queue: 10_000,
            flush_interval: Duration::from_secs(1),
            write_timeout: Duration::from_secs(2),
            prune_interval: Duration::from_mins(1),
            kept: 500,
        }
    }
}

/// A run's or a DAG's own lines: what a drop is counted against (a task's, its run's).
type Of = About;

/// The most runs and DAGs whose drops are counted between two writes: past them, a drop is
/// only logged (the count's own memory bounded).
const DROPS_COUNTED: usize = 1_000;

#[derive(Debug, Default)]
struct Held {
    lines: VecDeque<TimelineLine>,
    /// Lines dropped since the last write, by whose they were.
    dropped: BTreeMap<Of, u64>,
}

#[derive(Debug)]
struct Inner {
    held: Mutex<Held>,
    wake: Notify,
    room: usize,
}

/// The ring's handle: [`Timeline::publish`] never waits on the database.
#[derive(Debug, Clone)]
pub struct Timeline {
    inner: Arc<Inner>,
}

impl Timeline {
    /// A ring of `room` lines, no writer (tests read it with [`Timeline::take`]).
    #[must_use]
    pub fn new(room: usize) -> Self {
        Self {
            inner: Arc::new(Inner {
                held: Mutex::new(Held::default()),
                wake: Notify::new(),
                room: room.max(1),
            }),
        }
    }

    /// A ring and its writer over `db` (on the current runtime).
    #[must_use]
    pub fn start(db: Database, settings: TimelineSettings) -> Self {
        let timeline = Self::new(settings.queue);
        tokio::spawn(Writer::new(db, settings, timeline.clone()).run());
        timeline
    }

    /// Adds `lines`, in order: the oldest held go when there is no room, counted against
    /// their run or DAG; half the room used, the writer is woken.
    pub fn publish(&self, lines: impl IntoIterator<Item = TimelineLine>) {
        let wake = {
            let mut held = self.lock();
            for line in lines {
                held.lines.push_back(line);
                if held.lines.len() > self.inner.room
                    && let Some(old) = held.lines.pop_front()
                {
                    count_drop(&mut held.dropped, &old);
                }
            }
            held.lines.len() * 2 >= self.inner.room
        };
        if wake {
            self.inner.wake.notify_one();
        }
    }

    /// Every line held, oldest first, and the drops counted since the last take: the ring
    /// left empty.
    #[must_use]
    pub fn take(&self) -> (Vec<TimelineLine>, BTreeMap<Of, u64>) {
        let mut held = self.lock();
        let lines = std::mem::take(&mut held.lines).into();
        (lines, std::mem::take(&mut held.dropped))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Held> {
        self.inner
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

fn count_drop(dropped: &mut BTreeMap<Of, u64>, line: &TimelineLine) {
    let of = match &line.about {
        About::Run { run_id, .. } => About::Run {
            run_id: run_id.clone(),
            task: None,
        },
        dag @ About::Dag(_) => dag.clone(),
    };
    if dropped.len() < DROPS_COUNTED || dropped.contains_key(&of) {
        *dropped.entry(of).or_default() += 1;
    }
}

/// The line saying how many of a run's or a DAG's were dropped, at `now`.
fn dropped_line(about: Of, count: u64, now: Timestamp) -> TimelineLine {
    TimelineLine {
        about,
        at: now,
        level: Level::Warning,
        message: format!(
            "{count} line(s) of this timeline dropped: the master held more than it could write"
        ),
    }
}

struct Writer {
    db: Database,
    settings: TimelineSettings,
    timeline: Timeline,
    /// The runs and DAGs written to since the last prune.
    touched: (BTreeSet<String>, BTreeSet<String>),
    pruned_at: Instant,
}

impl Writer {
    fn new(db: Database, settings: TimelineSettings, timeline: Timeline) -> Self {
        Self {
            db,
            settings,
            timeline,
            touched: (BTreeSet::new(), BTreeSet::new()),
            pruned_at: Instant::now(),
        }
    }

    async fn run(mut self) {
        let mut writer = self.db.timeline_writer().await;
        loop {
            tokio::select! {
                () = tokio::time::sleep(self.settings.flush_interval) => {}
                () = self.timeline.inner.wake.notified() => {}
            }
            self.flush(&mut writer, Timestamp::now()).await;
            if self.pruned_at.elapsed() >= self.settings.prune_interval {
                self.prune().await;
            }
        }
    }

    /// Writes what is held, the drops said first; a failed or slow write drops it, logged.
    async fn flush(&mut self, writer: &mut schedr_db::timeline::TimelineWriter, now: Timestamp) {
        let (lines, dropped) = self.timeline.take();
        let mut batch: Vec<TimelineLine> = dropped
            .into_iter()
            .map(|(of, count)| dropped_line(of, count, now))
            .collect();
        batch.extend(lines);
        if batch.is_empty() {
            return;
        }
        for line in &batch {
            match &line.about {
                About::Run { run_id, .. } => self.touched.0.insert(run_id.clone()),
                About::Dag(dag) => self.touched.1.insert(dag.clone()),
            };
        }
        let written = tokio::time::timeout(self.settings.write_timeout, writer.add(&batch)).await;
        let why = match written {
            Ok(Ok(_)) => return,
            Ok(Err(error)) => error.to_string(),
            Err(_) => format!("not written within {:?}", self.settings.write_timeout),
        };
        tracing::warn!(lines = batch.len(), why, "timeline lines dropped (M5.3k)");
    }

    /// Keeps the newest lines of each run and DAG written to since the last prune.
    async fn prune(&mut self) {
        self.pruned_at = Instant::now();
        let (runs, dags) = std::mem::take(&mut self.touched);
        let (runs, dags): (Vec<String>, Vec<String>) =
            (runs.into_iter().collect(), dags.into_iter().collect());
        if let Err(error) = self
            .db
            .prune_timeline(&runs, &dags, self.settings.kept)
            .await
        {
            tracing::warn!(%error, "timeline not pruned: tried again at the next interval");
            // Kept for the next prune: what wasn't pruned stays named.
            self.touched.0.extend(runs);
            self.touched.1.extend(dags);
        }
    }
}
