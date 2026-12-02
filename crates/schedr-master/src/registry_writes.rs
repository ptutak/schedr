//! What a worker's heartbeats tell people of it, written off the core's lock (decision note
//! 64): when it was last heard from (`workers.last_heartbeat_at`) and its watcher hosts
//! (`workers.watcher_hosts`). Nothing the master decides reads them (the Workers page, the API
//! and the metrics' samples do), so the turn only hands them over and a writer of their own
//! stores them, the newest of each worker's at most once a flush interval, quietly (decision
//! 486: they wake no trigger pass). A failed write is kept and tried again at the next flush,
//! unless a newer one of the same worker replaced it; what waits is one entry per worker.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use jiff::Timestamp;
use schedr_db::Database;
use schedr_db::workers::WatcherHostRecord;
use tokio::sync::{Notify, watch};

#[cfg(test)]
mod tests;

/// One worker's writes waiting: the newest of each.
#[derive(Debug, Default, Clone, PartialEq)]
struct Pending {
    seen: Option<Timestamp>,
    hosts: Option<Vec<WatcherHostRecord>>,
}

impl Pending {
    /// `newer` over what waited: the later time heard, and its hosts if it has some.
    fn merge(&mut self, newer: Self) {
        self.seen = self.seen.max(newer.seen);
        if newer.hosts.is_some() {
            self.hosts = newer.hosts;
        }
    }
}

#[derive(Debug, Default)]
struct Shared {
    /// The writes waiting, and how many flushes have taken theirs so far.
    pending: Mutex<(BTreeMap<String, Pending>, u64)>,
    /// Told when something is handed over.
    wake: Notify,
}

/// The writes' hand-over: [`RegistryWrites::seen`] and [`RegistryWrites::hosts`] never wait.
#[derive(Debug, Clone)]
pub struct RegistryWrites {
    shared: Arc<Shared>,
    /// Counts the flushes done, for [`RegistryWrites::flushed`].
    flushes: watch::Receiver<u64>,
}

impl RegistryWrites {
    /// Starts the writer over `db` (on the current runtime), writing at most once `every`.
    #[must_use]
    pub fn start(db: Database, every: Duration) -> Self {
        let shared = Arc::new(Shared::default());
        let (done, flushes) = watch::channel(0);
        tokio::spawn(write_on(db, Arc::clone(&shared), every, done));
        Self { shared, flushes }
    }

    /// Worker `worker_id` heard from at `now`.
    pub fn seen(&self, worker_id: &str, now: Timestamp) {
        self.hand_over(
            worker_id,
            Pending {
                seen: Some(now),
                hosts: None,
            },
        );
    }

    /// Worker `worker_id`'s watcher hosts as it reported them.
    pub fn hosts(&self, worker_id: &str, hosts: Vec<WatcherHostRecord>) {
        self.hand_over(
            worker_id,
            Pending {
                seen: None,
                hosts: Some(hosts),
            },
        );
    }

    fn hand_over(&self, worker_id: &str, newer: Pending) {
        self.shared
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .0
            .entry(worker_id.to_owned())
            .or_default()
            .merge(newer);
        self.shared.wake.notify_one();
    }

    /// Waits until what was handed over before this call has had a write (stored, or failed and
    /// waiting for the next): the flush that takes it, the next one when it still waits, else
    /// the one that took it, perhaps under way.
    pub async fn flushed(&self) {
        let target = {
            let pending = self
                .shared
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let (waiting, taken) = (&pending.0, pending.1);
            if waiting.is_empty() {
                taken
            } else {
                taken.saturating_add(1)
            }
        };
        self.shared.wake.notify_one();
        let mut flushes = self.flushes.clone();
        let _ = flushes.wait_for(|done| *done >= target).await;
    }
}

/// The writer: waits for something handed over, at most once `every` takes all of it, writes
/// each worker's, and keeps what failed for the next flush.
async fn write_on(db: Database, shared: Arc<Shared>, every: Duration, done: watch::Sender<u64>) {
    let mut last: Option<tokio::time::Instant> = None;
    loop {
        shared.wake.notified().await;
        if let Some(last) = last {
            tokio::time::sleep_until(last + every).await;
        }
        last = Some(tokio::time::Instant::now());
        let taken = {
            let mut pending = shared
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            pending.1 = pending.1.wrapping_add(1);
            std::mem::take(&mut pending.0)
        };
        let mut failed = BTreeMap::new();
        for (worker_id, pending) in taken {
            if let Some(left) = write(&db, &worker_id, pending).await {
                failed.insert(worker_id, left);
            }
        }
        if !failed.is_empty() {
            let mut pending = shared
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for (worker_id, mut left) in failed {
                // What came meanwhile is newer: it wins over the failed write.
                if let Some(newer) = pending.0.remove(&worker_id) {
                    left.merge(newer);
                }
                pending.0.insert(worker_id, left);
            }
            drop(pending);
            // Tried again at the next flush, whether or not more comes.
            shared.wake.notify_one();
        }
        // The flushes done, as many as taken: this one's number.
        done.send_modify(|count| *count = count.wrapping_add(1));
    }
}

/// Writes one worker's `pending`, quietly; what failed, if anything, to try again.
async fn write(db: &Database, worker_id: &str, pending: Pending) -> Option<Pending> {
    let mut left = Pending::default();
    if let Some(now) = pending.seen
        && let Err(error) = db.quietly(db.worker_seen(worker_id, now)).await
    {
        tracing::warn!(worker_id, %error, "worker's last heartbeat not recorded; tried again");
        left.seen = Some(now);
    }
    if let Some(hosts) = pending.hosts
        && let Err(error) = db.quietly(db.set_worker_hosts(worker_id, &hosts)).await
    {
        tracing::warn!(worker_id, %error, "worker's watcher hosts not recorded; tried again");
        left.hosts = Some(hosts);
    }
    (left != Pending::default()).then_some(left)
}
