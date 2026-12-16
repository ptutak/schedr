//! What a worker's streams brought, read without the core's lock (B240, M5.3i): `Arrivals`,
//! and a registration's place in it.

use super::{Arc, BTreeMap, BTreeSet, Connection, HoldId, Timestamp, stream_read};
use schedr_model::{TriggerInstanceId, WorkerId};

/// What has arrived from workers before the master handled it (cheap to clone; clones share
/// it). A stream's reader records each message as it is read, before the message waits for the
/// master's lock, so a busy master doesn't count its own delay against workers:
/// - when each worker's latest message arrived: the lease counts from it, so a master stuck in
///   a slow write doesn't declare workers lost whose messages keep arriving (B6);
/// - which attempts' `Started` (or `Finished`) arrived and wait to be handled: they aren't
///   taken back as never started (B11);
/// - on each worker's current stream, which number each assignment went out with, and the
///   latest of the master's messages a message from it said it had handled (B240): an
///   assignment it had handled without a `Started` before never started there.
#[derive(Debug, Clone, Default)]
pub struct Arrivals(pub(super) Arc<std::sync::Mutex<Arrived>>);

#[derive(Debug, Default)]
pub(super) struct Arrived {
    pub(super) last: BTreeMap<WorkerId, Timestamp>,
    /// Attempts whose start arrived and waits to be handled, each with the worker it came
    /// from: one worker's message neither stands for nor clears another's (decision 520,
    /// agy's review of M5.2i14).
    pub(super) started: BTreeSet<(String, WorkerId)>,
    /// Each worker's current stream, as numbered (B240).
    pub(super) streams: BTreeMap<WorkerId, StreamRead>,
    /// The last stream's ID handed out.
    pub(super) last_stream: u64,
    /// Assignments the master never sent (no stream, or one full or closed), with the worker
    /// they were for: surely never started there (Grok's review of B240).
    pub(super) unsent: BTreeMap<String, WorkerId>,
    /// Each worker's `Register`s waiting for the lock: the latest one's arrival, and how many
    /// wait (B267).
    pub(super) registering: BTreeMap<WorkerId, (Timestamp, usize)>,
    /// The attempts those `Register`s' journals report running, with their worker, and how many
    /// of them report each (B50: none taken back for want of a `Started` while one waits).
    /// Apart from [`Self::started`]: a refused or left one takes its own away, never a stream's
    /// report of the same start (agy's third review of M5.3g).
    pub(super) registering_starts: BTreeMap<(String, WorkerId), usize>,
    /// Trigger assignments the master never sent (no stream, or one full or closed), with the
    /// worker they were for: never started there (decision note 53).
    pub(super) triggers_unsent: BTreeMap<TriggerInstanceId, WorkerId>,
    /// Set when a stream's word may let a trigger run go (a cancel handled, a report leaving a
    /// run out): the round wakes the trigger loop ([`Arrivals::take_trigger_news`]).
    pub(super) trigger_news: bool,
}

/// A worker's connection as it was before a registration ([`MasterCore::before_registration`](super::MasterCore::before_registration)),
/// if it had one: what an undone registration puts back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BeforeRegistration(pub(super) Option<Connection>);

/// A worker's `Register` waiting for the lock ([`Arrivals::registering`]): handled once dropped,
/// the starts its journal reports going with it unless [kept](Self::keep).
#[derive(Debug)]
pub struct Registering {
    pub(super) arrivals: Arrivals,
    pub(super) worker_id: WorkerId,
    pub(super) starts: Vec<String>,
}

impl Registering {
    /// Its journal's starts kept past it, as a stream's: it failed half-way (the database) or
    /// its worker left with no stream live, and the worker's next try reports the same journal;
    /// nothing else protects those attempts meanwhile. Its registration or loss forgets them.
    pub fn keep(&self) {
        let mut inner = self.arrivals.inner();
        for attempt_id in &self.starts {
            inner
                .started
                .insert((attempt_id.clone(), self.worker_id.clone()));
        }
    }
}

impl Drop for Registering {
    fn drop(&mut self) {
        let mut inner = self.arrivals.inner();
        if let Some(waiting) = inner.registering.get_mut(&self.worker_id) {
            waiting.1 -= 1;
            if waiting.1 == 0 {
                inner.registering.remove(&self.worker_id);
            }
        }
        for attempt_id in &self.starts {
            let key = (attempt_id.clone(), self.worker_id.clone());
            if let Some(count) = inner.registering_starts.get_mut(&key) {
                *count -= 1;
                if *count == 0 {
                    inner.registering_starts.remove(&key);
                }
            }
        }
    }
}

/// What is known of a worker's current stream's numbering (B240).
#[derive(Debug, Default)]
pub(super) struct StreamRead {
    pub(super) id: u64,
    /// Whether its session ended: what it still brings is no sign of life, as nothing answers it.
    pub(super) closed: bool,
    /// The highest `MasterClock.sequence` a message from the worker said it had handled.
    pub(super) read: u64,
    /// The highest `MasterClock.sequence` a message from the worker said it had processed,
    /// assignments it holds unstarted included (`WorkerClock.handled_sequence`, decision note 53):
    /// what a trigger's message needs, never held.
    pub(super) processed: u64,
    /// The highest it said it had received, processed or not (`WorkerClock.heard_sequence`).
    pub(super) received: u64,
    /// The number each assignment sent on it went out with, until it is heard starting or
    /// refusing it, or the stream is replaced. (One the master expires stays: few, gone with
    /// the stream.)
    pub(super) assigned: BTreeMap<String, u64>,
    /// Per trigger run, the numbers its messages went out with on it (decision note 53).
    pub(super) triggers: BTreeMap<TriggerInstanceId, stream_read::TriggerSent>,
    /// Its latest heartbeat's report: what the worker had handled when it sent it, and the
    /// triggers it listed.
    pub(super) report: Option<(u64, BTreeSet<TriggerInstanceId>)>,
    /// `TriggerStopped`s read on it and not handled yet, per instance: a report leaving a run
    /// out settles nothing while its stop waits.
    pub(super) stops: BTreeMap<TriggerInstanceId, usize>,
}

#[cfg(test)]
impl Arrivals {
    /// Whether `other` is a handle on the same arrivals, for tests.
    pub(crate) fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Arrivals {
    pub(super) fn inner(&self) -> std::sync::MutexGuard<'_, Arrived> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// A message from `worker_id` arrived `at`.
    pub fn arrived(&self, worker_id: &WorkerId, at: Timestamp) {
        let mut inner = self.inner();
        let last = inner.last.entry(worker_id.to_owned()).or_insert(at);
        *last = (*last).max(at);
    }

    /// When `worker_id`'s current stream's latest message arrived, a registration waiting not
    /// counted (it is a newer process's, perhaps).
    #[must_use]
    pub fn last_arrived(&self, worker_id: &WorkerId) -> Option<Timestamp> {
        self.inner().last.get(worker_id).copied()
    }

    /// When the latest message from `worker_id` arrived, if one has since it was forgotten, or
    /// a `Register` of its that still waits for the lock (B267).
    #[must_use]
    pub fn last(&self, worker_id: &WorkerId) -> Option<Timestamp> {
        let inner = self.inner();
        let waiting = inner.registering.get(worker_id).map(|(at, _)| *at);
        inner.last.get(worker_id).copied().max(waiting)
    }

    /// How many of `worker_id`'s `Register`s wait, for tests: one handled has let go of its starts.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn registrations_waiting(&self, worker_id: &WorkerId) -> usize {
        self.inner()
            .registering
            .get(worker_id)
            .map_or(0, |(_, count)| *count)
    }

    /// A `Register` from `worker_id` arrived `at`: a sign of life while it waits for the lock
    /// (B6: a reconnect during a stall), until the returned guard is dropped, once it is
    /// handled. Not after: a refused one (its worker's old stream still live) would renew that
    /// stream's lease with every try, and the worker be refused forever (B267). An accepted
    /// one is heard by its registration.
    #[must_use]
    pub fn registering(
        &self,
        worker_id: &WorkerId,
        at: Timestamp,
        starts: Vec<String>,
    ) -> Registering {
        let mut inner = self.inner();
        let waiting = inner
            .registering
            .entry(worker_id.to_owned())
            .or_insert((at, 0));
        waiting.0 = waiting.0.max(at);
        waiting.1 += 1;
        for attempt_id in &starts {
            *inner
                .registering_starts
                .entry((attempt_id.clone(), worker_id.to_owned()))
                .or_insert(0) += 1;
        }
        Registering {
            arrivals: self.clone(),
            worker_id: worker_id.to_owned(),
            starts,
        }
    }

    /// The ID of `worker_id`'s latest stream (its last registration's), until it is forgotten.
    #[must_use]
    pub fn latest_stream(&self, worker_id: &WorkerId) -> Option<u64> {
        self.inner().streams.get(worker_id).map(|read| read.id)
    }

    /// Forgets `worker_id` (it is gone), and the starts of its that wait: their messages won't
    /// be handled any more.
    pub fn forget(&self, worker_id: &WorkerId) {
        let mut inner = self.inner();
        inner.last.remove(worker_id);
        inner.started.retain(|(_, worker)| worker != worker_id);
        inner.streams.remove(worker_id);
        inner.unsent.retain(|_, worker| worker != worker_id);
    }

    /// `worker_id` has a new stream (it registered): its ID; what was known of its earlier
    /// stream's numbering is forgotten (B240), and its unsent assignments: its registration,
    /// just before, has taken back or kept each (so the map doesn't grow on a long-lived worker).
    #[must_use]
    pub fn new_stream(&self, worker_id: &WorkerId) -> u64 {
        let mut inner = self.inner();
        inner.unsent.retain(|_, worker| worker != worker_id);
        inner.last_stream += 1;
        let id = inner.last_stream;
        inner.streams.insert(
            worker_id.to_owned(),
            StreamRead {
                id,
                ..StreamRead::default()
            },
        );
        id
    }

    /// `worker_id` registered: its new stream's ID, as [`Self::new_stream`], with the starts
    /// its earlier streams reported forgotten, as [`Self::forget_starts`] (its journal is the
    /// whole truth now), under one lock: an older stream's reader records for the latest stream
    /// only, so nothing it brings lands in between (agy's second review of M5.3g).
    #[must_use]
    pub fn registered(&self, worker_id: &WorkerId) -> u64 {
        let mut inner = self.inner();
        inner.started.retain(|(_, worker)| worker != worker_id);
        inner.unsent.retain(|_, worker| worker != worker_id);
        inner.last_stream += 1;
        let id = inner.last_stream;
        inner.streams.insert(
            worker_id.to_owned(),
            StreamRead {
                id,
                ..StreamRead::default()
            },
        );
        id
    }

    /// Whether `stream` is `worker_id`'s latest registered stream: what an older one's reader
    /// still brings counts for nothing.
    pub(super) fn current(inner: &Arrived, worker_id: &WorkerId, stream: u64) -> bool {
        inner
            .streams
            .get(worker_id)
            .is_some_and(|read| read.id == stream)
    }

    /// `worker_id`'s stream's session ended: no message read on it counts as a sign of life any
    /// more. What it said before stays.
    pub fn close_stream(&self, worker_id: &WorkerId) {
        if let Some(read) = self.inner().streams.get_mut(worker_id) {
            read.closed = true;
        }
    }

    /// As [`Self::arrived`], for a message read on `worker_id`'s stream `stream`: only its
    /// latest registered stream's counts, until its session ends. Whether it did.
    #[must_use]
    pub fn arrived_on(&self, worker_id: &WorkerId, stream: u64, at: Timestamp) -> bool {
        let mut inner = self.inner();
        let open = |read: &StreamRead| read.id == stream && !read.closed;
        if !inner.streams.get(worker_id).is_some_and(open) {
            return false;
        }
        let last = inner.last.entry(worker_id.to_owned()).or_insert(at);
        *last = (*last).max(at);
        true
    }

    /// As [`Self::start_arrived`], for stream `stream`: only its latest registered stream's.
    pub fn start_arrived_on(&self, worker_id: &WorkerId, stream: u64, hold: &HoldId) {
        let attempt_id = &hold.to_string();
        let mut inner = self.inner();
        if Self::current(&inner, worker_id, stream) {
            inner
                .started
                .insert((attempt_id.to_owned(), worker_id.to_owned()));
        }
    }

    /// As [`Self::start_handled`], for stream `stream`: a later stream's start of the same
    /// attempt stays.
    pub fn start_handled_on(&self, worker_id: &WorkerId, stream: u64, hold: &HoldId) {
        let attempt_id = &hold.to_string();
        let mut inner = self.inner();
        if Self::current(&inner, worker_id, stream) {
            inner
                .started
                .remove(&(attempt_id.to_owned(), worker_id.to_owned()));
        }
    }

    /// `attempt_id`'s assignment went out as message `number` of `worker_id`'s stream `stream`.
    pub fn assigned(&self, worker_id: &WorkerId, stream: u64, hold: &HoldId, number: u64) {
        let attempt_id = &hold.to_string();
        let mut inner = self.inner();
        inner.unsent.remove(attempt_id);
        if let Some(read) = inner.streams.get_mut(worker_id)
            && read.id == stream
        {
            read.assigned.insert(attempt_id.to_owned(), number);
        }
    }

    /// `attempt_id`'s assignment to `worker_id` was never sent: no stream to it, or one full
    /// or closed (Grok's review of B240). It never started there.
    pub fn unsent(&self, worker_id: &WorkerId, hold: &HoldId) {
        let attempt_id = &hold.to_string();
        self.inner()
            .unsent
            .insert(attempt_id.to_owned(), worker_id.to_owned());
    }

    /// A message of `worker_id`'s stream `stream` said it had handled the master's messages up
    /// to `number`, those it holds unstarted aside (`WorkerClock`'s settled number, B240).
    pub fn read(&self, worker_id: &WorkerId, stream: u64, number: u64) {
        if let Some(read) = self.inner().streams.get_mut(worker_id)
            && read.id == stream
        {
            read.read = read.read.max(number);
        }
    }

    /// `worker_id` started or refused `attempt_id`, as heard: its assignment's number isn't
    /// needed any more.
    pub fn answered(&self, worker_id: &WorkerId, hold: &HoldId) {
        let attempt_id = &hold.to_string();
        if let Some(read) = self.inner().streams.get_mut(worker_id) {
            read.assigned.remove(attempt_id);
        }
    }

    /// As [`Self::answered`], heard on `worker_id`'s stream `stream`: only its latest
    /// registered stream's assignments (agy's third review of M5.3g: an older stream's answer
    /// erased a newer stream's assignment of the same attempt, a moved cleanup's).
    pub fn answered_on(&self, worker_id: &WorkerId, stream: u64, hold: &HoldId) {
        let attempt_id = &hold.to_string();
        if let Some(read) = self.inner().streams.get_mut(worker_id)
            && read.id == stream
        {
            read.assigned.remove(attempt_id);
        }
    }

    /// Whether `worker_id` surely never started `attempt_id`: a message from it said it had
    /// handled the assignment's message, and no start of it has arrived. What a worker sends
    /// while handling an assignment (`Started`, `Rejected`) is queued before anything naming
    /// it, so a start would have arrived first (B240). Not known (another stream, a message
    /// not heard, an older worker): `false`, it may run there.
    #[must_use]
    pub fn never_started(&self, worker_id: &WorkerId, hold: &HoldId) -> bool {
        let attempt_id = &hold.to_string();
        let inner = self.inner();
        let key = (attempt_id.to_owned(), worker_id.to_owned());
        !inner.started.contains(&key)
            && !inner.registering_starts.contains_key(&key)
            && (inner.unsent.get(attempt_id).is_some_and(|w| w == worker_id)
                || inner.streams.get(worker_id).is_some_and(|read| {
                    read.assigned
                        .get(attempt_id)
                        .is_some_and(|number| *number <= read.read)
                }))
    }

    /// A `Started` or `Finished` for `attempt_id` arrived from `worker_id`: the attempt started.
    pub fn start_arrived(&self, worker_id: &WorkerId, hold: &HoldId) {
        let _ = self.start_known(worker_id, hold);
    }

    /// As [`Self::start_arrived`]; returns whether the start wasn't known already.
    #[must_use]
    pub fn start_known(&self, worker_id: &WorkerId, hold: &HoldId) -> bool {
        let attempt_id = &hold.to_string();
        self.inner()
            .started
            .insert((attempt_id.to_owned(), worker_id.to_owned()))
    }

    /// Whether a `Started` or `Finished` for `attempt_id` arrived and isn't handled yet.
    #[must_use]
    pub fn start_waiting(&self, hold: &HoldId) -> bool {
        let attempt_id = &hold.to_string();
        let inner = self.inner();
        let from = (attempt_id.to_owned(), WorkerId::new(String::new()));
        inner
            .started
            .range(from.clone()..)
            .next()
            .is_some_and(|(attempt, _)| attempt == attempt_id)
            || inner
                .registering_starts
                .range(from..)
                .next()
                .is_some_and(|((attempt, _), _)| attempt == attempt_id)
    }

    /// Forgets the starts of `worker_id`'s that wait: it registered, and its journal is what
    /// stands now.
    pub fn forget_starts(&self, worker_id: &WorkerId) {
        self.inner()
            .started
            .retain(|(_, worker)| worker != worker_id);
    }

    /// `worker_id`'s message about `attempt_id`'s start was handled (or failed to be).
    pub fn start_handled(&self, worker_id: &WorkerId, hold: &HoldId) {
        let attempt_id = &hold.to_string();
        self.inner()
            .started
            .remove(&(attempt_id.to_owned(), worker_id.to_owned()));
    }
}
