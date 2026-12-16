//! A cleanup at its barrier, a task taken back, and a worker's end: disconnected, lost,
//! deregistered.

use super::{
    CoreError, DbError, HoldId, InRound, KeptResults, MasterCore, Outgoing, Timestamp, WorkerState,
    assign_parse, master_message, pb,
};
use schedr_model::{AttemptId, WorkerId};

impl MasterCore {
    /// A worker's stream ended: it may reconnect (same incarnation, tasks still running)
    /// within the lease timeout, or it is lost at the next tick after that.
    ///
    /// # Errors
    ///
    /// [`CoreError::Db`] if the registry can't be written.
    pub async fn disconnected(
        &mut self,
        worker_id: &WorkerId,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        if self.not_live(worker_id) {
            self.db
                .set_worker_state(worker_id, WorkerState::Disconnected, now)
                .await?;
        }
        Ok(())
    }

    /// The answer to a cleanup at its barrier (B255, decision 504).
    pub(super) async fn cleanup_go(
        &self,
        worker_id: &WorkerId,
        start: pb::CleanupStart,
    ) -> Result<Outgoing, CoreError> {
        let go = self
            .cleanup_may_start(worker_id, &HoldId::parse(&start.attempt_id), start.rest)
            .await?;
        Ok(Outgoing {
            worker_id: worker_id.to_owned(),
            message: pb::MasterMessage {
                message: Some(master_message::Message::CleanupGo(pb::CleanupGo {
                    attempt_id: start.attempt_id,
                    go,
                })),
                clock: None,
            },
            stream: None,
        })
    }

    /// Whether a cleanup waiting at its barrier may run on `worker_id` (B255, decision 504): its
    /// attempt still open and the cleanup this worker's; the `rest` of its handles while this
    /// worker owes them (B169: as `CLEAN_REST` was given, whether the attempt ended or not; a
    /// worker told `Kill` runs no rest). Read only: the cleanup can't move before this worker
    /// is lost, a lease after this message.
    pub(super) async fn cleanup_may_start(
        &self,
        worker_id: &WorkerId,
        hold: &HoldId,
        rest: bool,
    ) -> Result<bool, CoreError> {
        // The rest is the task's own run's (decision 308): hold 0.
        if rest {
            return Ok(hold.ran_the_task()
                && self.db.rest_owed_by(hold.attempt()).await?.as_ref() == Some(worker_id));
        }
        let Some(attempt) = self.db.attempt(hold.attempt()).await? else {
            return Ok(false);
        };
        // Its current hold only (decision 535).
        Ok(attempt.status.is_none() && attempt.worker_id == worker_id && attempt.hold() == *hold)
    }

    /// Undoes a waiting cleanup's move back to `worker_id` (B169). The task's result the
    /// move kept is the master's own `lost` when the task ran there: dropped, the worker
    /// reports its own.
    pub(super) async fn take_back(
        &self,
        attempt: &schedr_db::attempts::StoredAttempt,
        worker_id: &WorkerId,
    ) -> Result<bool, CoreError> {
        // Hold 0, the task's own run, taking it back (decision 535): the `lost` kept is the
        // master's own then, the task having run there.
        let lost_kept = attempt.hold().ran_the_task()
            && self
                .db
                .task_result(&attempt.id)
                .await?
                .and_then(|kept| <pb::Finished as prost::Message>::decode(kept.as_slice()).ok())
                .is_some_and(|kept| kept.status == i32::from(pb::AttemptStatus::Lost));
        Ok(self
            .db
            .take_back_cleanup(&attempt.id, worker_id, lost_kept)
            .await?)
    }

    /// How many of an attempt's cleanup handles the master has, from the first without a gap.
    pub(super) async fn known_handles(&self, attempt_id: &AttemptId) -> Result<u32, CoreError> {
        Ok(self.db.cleanup_handles_unbroken(attempt_id).await?)
    }

    /// A worker's state and the end of its attempts, in one transaction, memory put back if it
    /// fails.
    pub(super) async fn store_gone(
        &mut self,
        in_round: &InRound,
        worker_id: &WorkerId,
        state: WorkerState,
        results: KeptResults,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let (db, memory) = (self.db.clone(), self.dispatcher.memory());
        let stored = Box::pin(db.atomically(async {
            self.db.set_worker_state(worker_id, state, now).await?;
            // Its trigger runs untouched: let go by the trigger loop's release rule once its
            // process can't run them (decision note 52).
            self.dispatcher
                .worker_lost(in_round, worker_id, results, now)
                .await?;
            Ok::<(), CoreError>(())
        }))
        .await;
        if let Err(error) = stored {
            self.dispatcher.restore(memory);
            if matches!(error, CoreError::Db(DbError::CommitUnknown))
                || matches!(&error, CoreError::Dispatch(e) if e.commit_unknown())
            {
                self.dispatcher.recount();
            }
            return Err(error);
        }
        Ok(())
    }

    /// A worker deregistered (`Offline`) or is lost (`Lost`): its attempts end `lost`, its
    /// parse jobs move on, and the registry keeps it listed in that state.
    pub(super) async fn forget(
        &mut self,
        in_round: &InRound,
        worker_id: &WorkerId,
        state: WorkerState,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), CoreError> {
        // Its state and the end of its attempts in one transaction, memory put back if it
        // fails, and the connection dropped only once everything below is stored: a failure
        // anywhere is retried whole by the next tick's lease check, which looks only at
        // connections (B42); each step can be done again. (`worker_lost` joins this
        // transaction; the snapshot here covers its memory too.)
        let stored = self
            .store_gone(in_round, worker_id, state, KeptResults::Used, now)
            .await;
        match stored {
            // A kept result the database refuses would hold the worker, and those after it,
            // for ever: this time without it.
            Err(error) if error.is_data_fault() => {
                tracing::error!(%worker_id, %error, "a kept result the database refuses");
                self.store_gone(in_round, worker_id, state, KeptResults::Refused, now)
                    .await?;
            }
            stored => stored?,
        }
        // Moved in memory: sent whatever fails after (B7).
        let moved = self.discovery.jobs_mut().worker_lost(worker_id, now);
        outgoing.extend(moved.into_iter().map(assign_parse));
        self.discovery.worker_gone(worker_id, now).await?;
        self.sync_code();
        self.retire_process(worker_id, None);
        self.connections.remove(worker_id);
        // Gone, its stream with it (M5.3i: before, its stream stayed until its next message).
        self.sessions.remove(worker_id, None);
        self.arrivals.forget(worker_id);
        // After what is retried: its failure is logged, the CLI giving up after its timeout.
        if let Err(error) = self
            .connection_jobs_lost(
                worker_id,
                &format!("worker `{worker_id}` went away before answering"),
            )
            .await
        {
            tracing::warn!(%worker_id, %error, "a lost worker's connection jobs not marked lost");
        }
        Ok(())
    }

    /// `worker_id`'s current process stops being its current one (forgotten, or replaced by
    /// `by`, another): when it was last heard from is kept for the trigger release rule (decision
    /// note 52), the later of its last handled and last arrived message, as the lease check reads.
    pub(super) fn retire_process(&mut self, worker_id: &WorkerId, by: Option<&str>) {
        let Some(known) = self.connections.get(worker_id) else {
            return;
        };
        if by == Some(known.incarnation.as_str()) {
            return;
        }
        // Its own stream's messages only: a new process's registration waiting isn't its word
        // (agy's thirteenth review).
        let heard = self
            .arrivals
            .last_arrived(worker_id)
            .map_or(known.heard, |at| at.max(known.heard));
        let longest = self.unknown_hold();
        self.trigger_facts
            .retire(&known.incarnation, heard, longest);
    }

    /// A worker deregistered: forgotten as `Offline`. A failure is retried by the lease check
    /// (the connection stays); the parse jobs already moved go out either way, or they'd wait
    /// for their timeout.
    pub(super) async fn deregistered(
        &mut self,
        in_round: &InRound,
        worker_id: &WorkerId,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        let mut outgoing = Vec::new();
        // A failure is the message's (B263): tried again on a timeout, else its stream ends
        // (decision 115), not dropped with the worker left draining.
        self.forget(
            in_round,
            worker_id,
            WorkerState::Offline,
            now,
            &mut outgoing,
        )
        .await?;
        Ok(outgoing)
    }
}
