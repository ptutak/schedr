//! The workers' connections as another part of the core is given them: which process a worker is,
//! and its session ended; nothing else of them is read or changed there.

use super::{Arrivals, BTreeMap, Connection, CoreError, Timestamp, WorkerState};
use crate::dispatch::Dispatcher;
use crate::session::SessionWriter;
use schedr_db::Database;
use schedr_model::WorkerId;

/// The workers' connections, by reference: never a copy of them.
#[derive(Debug)]
pub(super) struct Links<'a> {
    connections: &'a mut BTreeMap<WorkerId, Connection>,
    sessions: &'a mut SessionWriter,
    arrivals: &'a Arrivals,
}

impl<'a> Links<'a> {
    /// The view of the core's `connections`, with each worker's session and what it brought.
    pub(super) const fn new(
        connections: &'a mut BTreeMap<WorkerId, Connection>,
        sessions: &'a mut SessionWriter,
        arrivals: &'a Arrivals,
    ) -> Self {
        Self {
            connections,
            sessions,
            arrivals,
        }
    }

    /// `worker_id`'s current process (its incarnation), if this master knows the worker.
    pub(super) fn process(&self, worker_id: &WorkerId) -> Option<&str> {
        self.connections
            .get(worker_id)
            .map(|known| known.incarnation.as_str())
    }

    /// As [`Self::process`], while it is connected.
    pub(super) fn live_process(&self, worker_id: &WorkerId) -> Option<&str> {
        self.connections
            .get(worker_id)
            .filter(|known| known.live)
            .map(|known| known.incarnation.as_str())
    }

    /// The one way a worker's connection goes not live: the core, the dispatcher and its
    /// session together (agy's sixth review of M5.3g: a third place left the worker connected
    /// at the dispatcher, rounds picking a worker with no stream; M5.3i). Whether it was live.
    /// Memory only.
    pub(super) fn not_live(&mut self, dispatcher: &mut Dispatcher, worker_id: &WorkerId) -> bool {
        let was = self
            .connections
            .get_mut(worker_id)
            .is_some_and(|connection| std::mem::replace(&mut connection.live, false));
        dispatcher.worker_disconnected(worker_id);
        // Its session too: a worker not live has none (M5.3i), and what its stream still brings
        // is no sign of life (agy's review of B371).
        self.sessions.remove(worker_id, None);
        self.arrivals.close_stream(worker_id);
        was
    }

    /// `worker_id`'s session ended, and it written as disconnected if it was live.
    pub(super) async fn disconnected(
        &mut self,
        (db, dispatcher): (&Database, &mut Dispatcher),
        worker_id: &WorkerId,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        if self.not_live(dispatcher, worker_id) {
            db.set_worker_state(worker_id, WorkerState::Disconnected, now)
                .await?;
        }
        Ok(())
    }
}
