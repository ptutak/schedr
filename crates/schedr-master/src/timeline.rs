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

use schedr_model::{DagId, RunId};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use jiff::Timestamp;
use schedr_db::Database;
use schedr_db::timeline::{About, Level, TimelineLine};
use tokio::sync::Notify;

#[cfg(test)]
mod tests;

/// The lines of committed writes, not published yet (the database's timeline sink sends them
/// here; published as the core's lock is let go).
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
    (run_id, task_id, map_index): (&RunId, &schedr_model::TaskId, i32),
    level: Level,
    message: String,
    now: Timestamp,
) -> TimelineLine {
    TimelineLine {
        about: About::Run {
            run_id: RunId::new(run_id.to_owned()),
            task: Some((task_id.to_string(), (map_index >= 0).then_some(map_index))),
        },
        at: now,
        level,
        message,
    }
}

/// A line of a run's own, in its timeline.
#[must_use]
pub fn of_run(run_id: &RunId, level: Level, message: String, now: Timestamp) -> TimelineLine {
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
pub fn of_dag(dag_id: &DagId, level: Level, message: String, now: Timestamp) -> TimelineLine {
    TimelineLine {
        about: About::Dag(dag_id.as_str().to_owned()),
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

/// The most runs and DAGs whose drops are counted between two writes: past them, a drop goes
/// uncounted (the count's own memory bounded).
const DROPS_COUNTED: usize = 1_000;

/// The most runs and DAGs named for the next prune: past them, a run or DAG goes unpruned
/// until it is written to again (retention removes a run's lines with it in any case).
const TOUCHED_KEPT: usize = 10_000;

#[derive(Debug, Default)]
struct Held {
    lines: VecDeque<TimelineLine>,
    /// Lines dropped since the last write, by whose they were.
    dropped: BTreeMap<Of, u64>,
}

#[derive(Debug)]
struct Inner {
    held: Mutex<Held>,
    /// Shared with the writer, which holds it and not the ring (agy's second review of
    /// M5.3k): dropped, the ring goes, and the writer ends at its next look.
    wake: Arc<Notify>,
    room: usize,
}

impl Drop for Inner {
    /// The writer, asleep until its next flush, ends at once (agy's third review of M5.3k).
    fn drop(&mut self) {
        self.wake.notify_one();
    }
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
                wake: Arc::new(Notify::new()),
                room: room.max(1),
            }),
        }
    }

    /// A ring and its writer over `db` (on the current runtime).
    #[must_use]
    pub fn start(db: Database, settings: TimelineSettings) -> Self {
        let timeline = Self::new(settings.queue);
        let ring = Arc::downgrade(&timeline.inner);
        tokio::spawn(Writer::new(db, settings).run(ring));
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

/// `name` added to `set`, a run's or a DAG's, while it holds fewer than [`TOUCHED_KEPT`].
fn touch_one<T: Ord>(set: &mut BTreeSet<T>, name: T) {
    if set.len() < TOUCHED_KEPT || set.contains(&name) {
        set.insert(name);
    }
}

/// `carried` in its order, then the names of `touched` not among them.
fn carried_first<T: Ord>(carried: Vec<T>, touched: BTreeSet<T>) -> Vec<T> {
    let seen: BTreeSet<&T> = carried.iter().collect();
    let new: Vec<T> = touched
        .into_iter()
        .filter(|name| !seen.contains(name))
        .collect();
    carried.into_iter().chain(new).collect()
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
    /// The runs and DAGs written to since the last prune.
    touched: (BTreeSet<RunId>, BTreeSet<String>),
    /// The runs and DAGs a cut-off prune didn't reach, in its order: pruned first next time,
    /// so those written to again can't keep them waiting (agy's third review of M5.3k).
    carried: (Vec<RunId>, Vec<String>),
    pruned_at: Instant,
}

impl Writer {
    fn new(db: Database, settings: TimelineSettings) -> Self {
        Self {
            db,
            settings,
            touched: (BTreeSet::new(), BTreeSet::new()),
            carried: (Vec::new(), Vec::new()),
            pruned_at: Instant::now(),
        }
    }

    /// Writes the ring's lines until the ring is gone (its master's core dropped: agy's review
    /// of M5.3k, the writer and its connection outlived it), then ends.
    async fn run(mut self, ring: std::sync::Weak<Inner>) {
        let Some(wake) = ring.upgrade().map(|inner| Arc::clone(&inner.wake)) else {
            return;
        };
        let mut writer = self.db.timeline_writer(self.settings.write_timeout).await;
        loop {
            tokio::select! {
                () = tokio::time::sleep(self.settings.flush_interval) => {}
                () = wake.notified() => {}
            }
            // Held only to take its lines, never while waiting or writing.
            let Some(inner) = ring.upgrade() else {
                return;
            };
            let taken = Timeline { inner }.take();
            self.flush(&mut writer, taken, Timestamp::now()).await;
            if self.pruned_at.elapsed() >= self.settings.prune_interval {
                self.prune(&mut writer).await;
            }
        }
    }

    /// Writes what was taken, the drops said first, within the write limit; what it couldn't
    /// write is dropped, logged, and only what it stored is pruned later.
    async fn flush(
        &mut self,
        writer: &mut schedr_db::timeline::TimelineWriter,
        (lines, dropped): (Vec<TimelineLine>, BTreeMap<Of, u64>),
        now: Timestamp,
    ) {
        let mut batch: Vec<TimelineLine> = dropped
            .into_iter()
            .map(|(of, count)| dropped_line(of, count, now))
            .collect();
        batch.extend(lines);
        if batch.is_empty() {
            return;
        }
        let deadline = tokio::time::Instant::now() + self.settings.write_timeout;
        let done = writer.add(&batch, deadline).await;
        let left = batch.len() - done.count;
        batch.truncate(done.count);
        let (runs, dags) = batch
            .into_iter()
            .partition(|l| matches!(l.about, About::Run { .. }));
        self.touch(runs, dags);
        if let Some(why) = done.stopped {
            tracing::warn!(lines = left, why, "timeline lines dropped (M5.3k)");
        }
    }

    /// Names the runs and DAGs of stored lines for the next prune, at most [`TOUCHED_KEPT`].
    fn touch(&mut self, runs: Vec<TimelineLine>, dags: Vec<TimelineLine>) {
        let names = runs.into_iter().chain(dags).map(|line| line.about);
        for about in names {
            match about {
                About::Run { run_id, .. } => touch_one(&mut self.touched.0, run_id),
                About::Dag(dag) => touch_one(&mut self.touched.1, dag),
            }
        }
    }

    /// Keeps the newest lines of each run and DAG written to since the last prune, within the
    /// write limit as a write is; what it didn't reach stays named for the next prune (agy's
    /// second review of M5.3k: a prune cut off started over, never getting through).
    async fn prune(&mut self, writer: &mut schedr_db::timeline::TimelineWriter) {
        self.pruned_at = Instant::now();
        let (touched_runs, touched_dags) = std::mem::take(&mut self.touched);
        let (carried_runs, carried_dags) = std::mem::take(&mut self.carried);
        let runs = carried_first(carried_runs, touched_runs);
        let dags = carried_first(carried_dags, touched_dags);
        let deadline = tokio::time::Instant::now() + self.settings.write_timeout;
        let done = writer
            .prune(&dags, &runs, self.settings.kept, deadline)
            .await;
        let Some(why) = done.stopped else {
            return;
        };
        tracing::warn!(why, "timeline partly pruned: the rest at the next interval");
        // DAGs first, then runs: those not reached first next time, within the bound.
        let dags_done = done.count.min(dags.len());
        let runs_done = done.count - dags_done;
        self.carried.1 = dags
            .into_iter()
            .skip(dags_done)
            .take(TOUCHED_KEPT)
            .collect();
        self.carried.0 = runs
            .into_iter()
            .skip(runs_done)
            .take(TOUCHED_KEPT)
            .collect();
    }
}
