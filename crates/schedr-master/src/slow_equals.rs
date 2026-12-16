//! The cluster's slow-equals (decision 509): how long a worker's waiting queue's head may wait
//! before the worker gives back a task. Each heartbeat reports its queue's head age; the master
//! answers with the median of the latest age of every worker with a queue (an empty one counting
//! 0; a worker without a queue, which says 0 busy or not, not counted) times a factor, never
//! below a floor. Only while another worker says it has a free slot: a task given back goes into
//! a free slot only, so with none elsewhere (one worker, or all of them busy) it would wait at the
//! master for what it waited for in the queue (decision note 127); the answer is then zero,
//! nothing given back. At a burst's end idle workers free slots and pull the median down, and a
//! queue still holding work hands it over.

use schedr_model::WorkerId;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

/// The factor over the median (`SCHEDR_HIDDEN__MASTER__SLOW_EQUALS_FACTOR`).
pub const FACTOR: u32 = 3;

/// The floor (`SCHEDR_HIDDEN__MASTER__SLOW_EQUALS_FLOOR`): below about four give-backs' cost
/// (a round, an assignment and a start, ~250 ms each) a give-back can't pay.
pub const FLOOR: Duration = Duration::from_secs(1);

/// How the slow-equals is made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlowEqualsSettings {
    /// The factor over the median of the workers' head ages.
    pub factor: u32,
    /// The least it is.
    pub floor: Duration,
    /// An age older than this is left out: its worker is gone or silent (three heartbeats).
    pub stale_after: Duration,
}

impl Default for SlowEqualsSettings {
    fn default() -> Self {
        Self {
            factor: FACTOR,
            floor: FLOOR,
            stale_after: Duration::from_secs(30),
        }
    }
}

/// What a worker's heartbeat says of its slots and its queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Beat {
    /// The session it came on: it counts while that is its worker's current one.
    pub session: u64,
    /// How long its queue's head waited (zero: empty); `None`: it has no queue, so no age counts.
    pub head_age: Option<Duration>,
    /// Its free slots.
    pub free_slots: u32,
}

/// Each worker's latest [`Beat`], shared by every stream's reader (not behind the master's lock).
#[derive(Debug, Default)]
pub struct SlowEquals {
    settings: SlowEqualsSettings,
    beats: Mutex<BTreeMap<WorkerId, (Beat, Instant)>>,
}

impl SlowEquals {
    /// None heard yet.
    #[must_use]
    pub fn new(settings: SlowEqualsSettings) -> Self {
        Self {
            settings,
            beats: Mutex::default(),
        }
    }

    /// `worker_id`'s heartbeat said `beat`: the slow-equals now, returned for its
    /// `HeartbeatAck`; zero (nothing given back) while no other worker has a free slot. Only
    /// what workers said on a session still `current` counts (Codex's review of DN127: one
    /// disconnected, which is given no task, held its free slot until it was stale).
    pub fn heard(
        &self,
        worker_id: &WorkerId,
        beat: Beat,
        now: Instant,
        current: impl Fn(&WorkerId, u64) -> bool,
    ) -> Duration {
        let mut beats = self
            .beats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        beats.insert(worker_id.to_owned(), (beat, now));
        let stale = self.settings.stale_after;
        beats.retain(|id, (beat, at)| {
            now.saturating_duration_since(*at) <= stale && current(id, beat.session)
        });
        let free_elsewhere = beats
            .iter()
            .any(|(id, (beat, _))| id != worker_id && beat.free_slots > 0);
        if !free_elsewhere {
            return Duration::ZERO;
        }
        let mut ages: Vec<Duration> = beats.values().filter_map(|(b, _)| b.head_age).collect();
        ages.sort_unstable();
        median(&ages)
            .saturating_mul(self.settings.factor)
            .max(self.settings.floor)
    }
}

/// The median of sorted `ages` (the mean of the middle two for an even count); zero for none.
fn median(ages: &[Duration]) -> Duration {
    match ages.len() {
        0 => Duration::ZERO,
        n if n % 2 == 1 => ages[n / 2],
        n => (ages[n / 2 - 1] + ages[n / 2]) / 2,
    }
}

#[cfg(test)]
mod tests;
