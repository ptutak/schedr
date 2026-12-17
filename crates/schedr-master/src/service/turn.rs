//! A worker's turn: its messages handled in order, the results queued for the round, and those
//! handled alone.

use super::{
    ApiCallPlan, Arc, BTreeSet, CoreError, Group, Held, Hub, MasterCore, Outgoing, Session,
    Timestamp, VecDeque, mpsc, watch,
};
use crate::core::said::{RoundMessage, TriggerReport, TurnMessage, WorkerSaid};
use schedr_model::{TriggerInstanceId, WorkerId};

/// A turn from `first`: what is queued after it, up to `limit`.
pub(super) fn fill_turn(
    first: WorkerSaid,
    queued: &mut mpsc::UnboundedReceiver<WorkerSaid>,
    limit: usize,
) -> Vec<WorkerSaid> {
    let mut turn = vec![first];
    while turn.len() < limit {
        let Some(next) = queued.try_recv().ok() else {
            break;
        };
        turn.push(next);
    }
    turn
}

/// What the round's queue holds of a worker's stream.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Queued {
    /// A message of the round's own.
    Round(RoundMessage),
    /// One of the worker's turn, behind its results: it never overtakes them.
    Behind(TurnMessage),
    /// The stream's end, which waits behind what the worker said before.
    StreamEnded,
}

impl From<RoundMessage> for Queued {
    fn from(message: RoundMessage) -> Self {
        Self::Round(message)
    }
}

impl From<TurnMessage> for Queued {
    fn from(message: TurnMessage) -> Self {
        Self::Behind(message)
    }
}

/// What a worker said, waiting for the round (M5.2cB), with the stream it came on.
#[derive(Debug)]
pub(super) struct QueuedResult {
    pub(super) worker_id: WorkerId,
    pub(super) stream: Arc<Session>,
    pub(super) message: Queued,
}

/// A worker's consecutive `Started`s and `Finished`s in a round's batch.
pub(super) struct Stretch {
    pub(super) worker_id: WorkerId,
    pub(super) stream: Arc<Session>,
    pub(super) group: Group,
}

/// The group `worker_id`'s next `Started` or `Finished` joins: that worker's in the batch, or
/// a new one. A batch holds only these, so each worker's keep their order; between workers it
/// doesn't matter (decision 505).
pub(super) fn stretch_of<'a>(
    batch: &'a mut Vec<Stretch>,
    worker_id: &WorkerId,
    stream: &Arc<Session>,
) -> &'a mut Group {
    let at = batch
        .iter()
        .position(|s| s.worker_id == worker_id)
        .unwrap_or_else(|| {
            batch.push(Stretch {
                worker_id: worker_id.to_owned(),
                stream: stream.clone(),
                group: Group::default(),
            });
            batch.len() - 1
        });
    &mut batch[at].group
}

/// What a round's results part has come to.
pub(super) struct Handling {
    pub(super) outgoing: Vec<Outgoing>,
    /// How many more it may handle alone.
    pub(super) alone_left: usize,
    /// What goes back to the queue, for the next round, in order.
    pub(super) back: Vec<QueuedResult>,
    /// The workers whose stream a message ended this round: their later messages are dropped
    /// (the worker registers again and sends them again), as a turn's were.
    pub(super) ended: BTreeSet<WorkerId>,
}

impl Handling {
    pub(super) fn put_back(
        &mut self,
        worker_id: &WorkerId,
        stream: &Arc<Session>,
        messages: impl IntoIterator<Item = impl Into<Queued>>,
    ) {
        self.back
            .extend(messages.into_iter().map(|message| QueuedResult {
                worker_id: worker_id.to_owned(),
                stream: stream.clone(),
                message: message.into(),
            }));
    }
}

/// A worker's message the core handles on its own.
pub(super) trait HandledAlone: Clone + Send {
    /// It handled, and what it sends.
    fn handled(
        self,
        hub: &Hub,
        core: &mut MasterCore,
        worker_id: &WorkerId,
    ) -> impl Future<Output = Result<Vec<Outgoing>, CoreError>> + Send;
}

impl HandledAlone for RoundMessage {
    async fn handled(
        self,
        hub: &Hub,
        core: &mut MasterCore,
        worker_id: &WorkerId,
    ) -> Result<Vec<Outgoing>, CoreError> {
        core.handle_round(worker_id, self, (hub.clock)()).await
    }
}

impl HandledAlone for TriggerReport {
    async fn handled(
        self,
        hub: &Hub,
        core: &mut MasterCore,
        worker_id: &WorkerId,
    ) -> Result<Vec<Outgoing>, CoreError> {
        core.handle_trigger(worker_id, self, (hub.clock)()).await
    }
}

impl HandledAlone for TurnMessage {
    /// A task's API call is checked here and run outside the lock (a request may take a while;
    /// M4.11h), its answer delivered when it comes.
    async fn handled(
        self,
        hub: &Hub,
        core: &mut MasterCore,
        worker_id: &WorkerId,
    ) -> Result<Vec<Outgoing>, CoreError> {
        let Self::ApiCall(call) = self else {
            return core.handle_turn(worker_id, self, (hub.clock)()).await;
        };
        match core.plan_api_call(worker_id, call, (hub.clock)()).await? {
            ApiCallPlan::Answered(answer) => Ok(vec![*answer]),
            ApiCallPlan::Run(job) => {
                let hub = hub.clone();
                tokio::spawn(async move {
                    let answer = (*job).run().await;
                    hub.deliver(vec![answer]);
                });
                Ok(Vec::new())
            }
            // A refusal's too: one row of its own run's.
            ApiCallPlan::Refuse(job) => {
                let hub = hub.clone();
                tokio::spawn(async move {
                    let answer = (*job).run().await;
                    hub.deliver(vec![answer]);
                });
                Ok(Vec::new())
            }
            // A notification's writes away from the lock too, in no particular order (B349; the
            // user, 2026-12-11: notifications needn't keep their order).
            ApiCallPlan::Notify(job) => {
                let hub = hub.clone();
                tokio::spawn(async move {
                    let answer = (*job).run().await;
                    hub.deliver(vec![answer]);
                });
                Ok(Vec::new())
            }
        }
    }
}

/// What ends a stretch of a turn's results and heartbeats.
#[expect(
    clippy::large_enum_variant,
    reason = "one at a time on the stack; boxing would cost an allocation a message"
)]
enum Barrier {
    /// A message of the turn's, handled alone.
    Alone(TurnMessage),
    /// A run of trigger messages, handled together.
    Triggers(Vec<TriggerReport>),
    /// The turn's end.
    End,
}

/// How a turn ended.
pub(super) enum TurnEnd {
    /// The stream goes on.
    Goes,
    /// The stream no longer carries its worker's messages (replaced, or the worker taken for
    /// lost): let go, the worker not written as disconnected.
    Dropped,
    /// A message wasn't handled: the stream ends, the worker disconnected.
    Unhandled,
}

/// What a worker's stream's server does next.
pub(super) enum Next {
    /// Handles this message (boxed: a message is far larger than the other cases).
    Message(Box<WorkerSaid>),
    /// The worker's stream ended.
    Ended,
    /// The master closes its streams.
    Closing,
    /// A newer connection of its worker replaced it.
    Replaced,
}

impl Hub {
    /// The worker's next message, once this master leads (not while paused: another master
    /// may be leading), unless the master closes its streams first.
    pub(super) async fn next_to_handle(
        &self,
        queued: &mut mpsc::UnboundedReceiver<WorkerSaid>,
        (closing, replaced): (&mut watch::Receiver<bool>, &mut watch::Receiver<bool>),
    ) -> Next {
        let next = async {
            let Some(message) = queued.recv().await else {
                return Next::Ended;
            };
            self.while_leading().await;
            Next::Message(Box::new(message))
        };
        // Its end first: a replaced stream's messages still queued count for nothing.
        tokio::select! {
            biased;
            _ = closing.wait_for(|closing| *closing) => Next::Closing,
            _ = replaced.wait_for(|replaced| *replaced) => Next::Replaced,
            next = next => next,
        }
    }

    /// One turn of a worker's messages: its `Started`s and results queued for the round, which
    /// handles them (M5.2cB, decision 505); heartbeats and warnings after them, each alone; any
    /// other message ends the stretch (what came before it queued first) and is handled alone,
    /// or queued behind the worker's results still waiting ([`Self::alone_served`]). The core's
    /// lock is taken for each message on its own and the stream checked again each time, so
    /// rounds and other workers' turns get in between (decision 480).
    pub(super) async fn turn(
        &self,
        (worker_id, stream): (&WorkerId, &Arc<Session>),
        turn: Vec<WorkerSaid>,
    ) -> TurnEnd {
        let mut results = Vec::new();
        let mut after = Vec::new();
        let mut messages = turn.into_iter().peekable();
        loop {
            let barrier = match messages.next() {
                Some(WorkerSaid::Round(message)) => {
                    results.push(message);
                    continue;
                }
                Some(WorkerSaid::Turn(
                    message @ (TurnMessage::Heartbeat(_) | TurnMessage::Warnings(_)),
                )) => {
                    after.push(message);
                    continue;
                }
                Some(WorkerSaid::Turn(message)) => Barrier::Alone(message),
                // The trigger messages that follow it, up to the first other one, with it: one
                // transaction for them all (M5.2h).
                Some(WorkerSaid::Trigger(first)) => {
                    let mut group = vec![first];
                    while let Some(WorkerSaid::Trigger(next)) =
                        messages.next_if(|next| matches!(next, WorkerSaid::Trigger(_)))
                    {
                        group.push(next);
                    }
                    Barrier::Triggers(group)
                }
                None => Barrier::End,
            };
            self.queue_results(worker_id, stream, &mut results);
            // A trigger's message timed as its own part (M5.2f's scenario: what triggers cost).
            let rest = after.len() + usize::from(matches!(barrier, Barrier::Alone(_)));
            let mut held = std::time::Duration::ZERO;
            for message in after.drain(..) {
                let (end, took) = self.alone_served(worker_id, stream, message).await;
                held += took;
                if !matches!(end, TurnEnd::Goes) {
                    self.metrics.turn_part_done("rest", rest, held);
                    return end;
                }
            }
            let end = match barrier {
                Barrier::Triggers(group) => {
                    let count = group.len();
                    let (end, took) =
                        Box::pin(self.triggers_served(worker_id, stream, group)).await;
                    self.metrics.turn_part_done("triggers", count, took);
                    Some(end)
                }
                Barrier::Alone(message) => {
                    let (end, took) = self.alone_served(worker_id, stream, message).await;
                    held += took;
                    Some(end)
                }
                Barrier::End => None,
            };
            if rest > 0 {
                self.metrics.turn_part_done("rest", rest, held);
            }
            match end {
                // The barrier handled: on to the messages after it.
                Some(TurnEnd::Goes) => {}
                Some(end) => return end,
                None => return TurnEnd::Goes,
            }
        }
    }

    /// A turn's results, queued for the next round, which is woken (M5.2cB, decision 505).
    pub(super) fn queue_results(
        &self,
        worker_id: &WorkerId,
        stream: &Arc<Session>,
        results: &mut Vec<RoundMessage>,
    ) {
        if results.is_empty() {
            return;
        }
        let queued = results.drain(..).map(|message| QueuedResult {
            worker_id: worker_id.to_owned(),
            stream: stream.clone(),
            message: Queued::Round(message),
        });
        self.enqueue(|queue| queue.extend(queued));
    }

    /// The one way into the round's queue: `change` applied under the queue's lock, unless the
    /// master closes (nothing more queued: the queue holding a stream's session would keep the
    /// stream open, Codex's review of M5.2c, agy's review of M5.3i). Asked under the queue's
    /// lock, which `close_streams` empties it under after setting it: one or the other. The
    /// round woken. Whether it was queued.
    pub(super) fn enqueue(&self, change: impl FnOnce(&mut Vec<QueuedResult>)) -> bool {
        let mut queue = self.queued_results();
        if *self.closing.borrow() {
            return false;
        }
        change(&mut queue);
        drop(queue);
        self.finished.notify_one();
        true
    }

    pub(super) fn queued_results(&self) -> std::sync::MutexGuard<'_, Vec<QueuedResult>> {
        self.results
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether `worker_id` has results waiting for the round: its later messages wait behind
    /// them (M5.2cB), so a `Deregister` never overtakes the `Finished` sent before it. Asked
    /// under the core's lock, which the round takes the queue under.
    pub(super) fn results_waiting(&self, worker_id: &WorkerId) -> bool {
        self.queued_results()
            .iter()
            .any(|r| r.worker_id == worker_id)
    }

    /// The round's results part (M5.2cB, decision 505): the workers' `Started`s and results
    /// queued since the last round, in the order they arrived. Each run of `Started`s and
    /// `Finished`s, whatever their worker, is one transaction ([`MasterCore::handle_results`]);
    /// any other message is handled alone after the ones before it. One from a replaced
    /// stream, or a worker taken for lost, changes nothing (B44): the worker sends it again.
    /// What they send goes out after the lock.
    pub(super) async fn round_results(&self, now: Timestamp) -> Result<(), CoreError> {
        if self.queued_results().is_empty() {
            return Ok(());
        }
        let reads = self.results_reads().await;
        // Taken under the lock: a turn finds a worker's results still queued, or handled.
        let mut core = self.core_for("round").await;
        core.give_results_reads(reads);
        let mut queued: VecDeque<QueuedResult> = std::mem::take(&mut *self.queued_results()).into();
        let began = std::time::Instant::now();
        let mut handling = Handling {
            outgoing: Vec::new(),
            alone_left: self.alone_per_turn,
            back: Vec::new(),
            ended: BTreeSet::new(),
        };
        let mut batch: Vec<Stretch> = Vec::new();
        while let Some(QueuedResult {
            worker_id,
            stream,
            message,
        }) = queued.pop_front()
        {
            if !handling.back.is_empty() {
                handling.back.push(QueuedResult {
                    worker_id,
                    stream,
                    message,
                });
                continue;
            }
            // A replaced stream's, or a lost worker's, changes nothing (B44); one that has
            // ended since still counts (it said this before its end). After one of its messages
            // ended its stream this round, nothing more of the worker's counts.
            if handling.ended.contains(&worker_id)
                || !self.queued_served(&core, &worker_id, &stream)
            {
                // Its start, if any, stays: its worker's registration or loss forgets it, and a
                // newer stream's report of the same start isn't this one's to erase.
                continue;
            }
            match message {
                // Its stream ended after the rest: the worker disconnected, in order.
                Queued::StreamEnded => {
                    let ended = std::mem::take(&mut batch);
                    Box::pin(self.results_batch(&mut core, ended, now, &mut handling)).await;
                    if !handling.back.is_empty() {
                        handling.back.push(QueuedResult {
                            worker_id,
                            stream,
                            message: Queued::StreamEnded,
                        });
                    } else if handling.ended.contains(&worker_id) {
                        // Ended by a message of its own in the flush: disconnected already.
                    } else if let Err(error) = core.disconnected(&worker_id, now).await {
                        tracing::error!(%worker_id, %error, "worker disconnect not recorded");
                    }
                }
                Queued::Round(RoundMessage::Started(started)) => {
                    stretch_of(&mut batch, &worker_id, &stream)
                        .started
                        .push(started);
                }
                Queued::Round(RoundMessage::Finished(finished)) => {
                    stretch_of(&mut batch, &worker_id, &stream)
                        .finished
                        .push(finished);
                }
                Queued::Round(other) => {
                    let ended = std::mem::take(&mut batch);
                    Box::pin(self.results_batch(&mut core, ended, now, &mut handling)).await;
                    self.result_alone(&mut core, (&worker_id, &stream), other, &mut handling)
                        .await;
                }
                Queued::Behind(other) => {
                    let ended = std::mem::take(&mut batch);
                    Box::pin(self.results_batch(&mut core, ended, now, &mut handling)).await;
                    self.result_alone(&mut core, (&worker_id, &stream), other, &mut handling)
                        .await;
                }
            }
        }
        Box::pin(self.results_batch(&mut core, batch, now, &mut handling)).await;
        core.drop_results_reads();
        self.metrics.round_part_done("results", began.elapsed());
        if !handling.back.is_empty() {
            // What a failed batch left unhandled: first in the next round, which is woken.
            let back = std::mem::take(&mut handling.back);
            self.enqueue(|queue| {
                let later = std::mem::take(queue);
                queue.extend(back);
                queue.extend(later);
            });
        }
        drop(core);
        self.deliver(handling.outgoing);
        Ok(())
    }

    /// What the round's results part reads before the core's lock, for its first batch.
    async fn results_reads(&self) -> crate::dispatch::ResultsReads {
        // The queued `Started`s' and `Finished`s' attempts and runs read before the lock
        // (M5.2cB3): true until the batch writes, only the round moving runs forward. One
        // queued after this is read under the lock.
        let ids: Vec<String> = self
            .queued_results()
            .iter()
            .filter_map(|r| match &r.message {
                Queued::Round(RoundMessage::Started(s)) => Some(s.attempt_id.clone()),
                Queued::Round(RoundMessage::Finished(f)) => Some(f.attempt_id.clone()),
                _ => None,
            })
            .collect();
        let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
        // A failed read changes nothing: the batch reads under the lock instead (Codex's
        // review of M5.2c: a message the read fails on, a malformed ID, would else stop every
        // round before it is taken off the queue).
        match crate::dispatch::ResultsReads::read(&self.db, &ids).await {
            Ok(reads) => reads,
            Err(error) => {
                tracing::warn!(%error, "the round's results read before the lock failed");
                crate::dispatch::ResultsReads::default()
            }
        }
    }

    /// A round's run of `Started`s and `Finished`s in one transaction; failing, each worker's
    /// stretch as a group, then message by message, at most [`ALONE_PER_TURN`](super::ALONE_PER_TURN) alone a round
    /// (by default): the rest go back, for the next round.
    pub(super) async fn results_batch(
        &self,
        core: &mut MasterCore,
        batch: Vec<Stretch>,
        now: Timestamp,
        handling: &mut Handling,
    ) {
        if batch.is_empty() {
            return;
        }
        let (streams, groups): (Vec<_>, Vec<_>) = batch
            .into_iter()
            .map(|s| ((s.worker_id.clone(), s.stream), (s.worker_id, s.group)))
            .unzip();
        let failed = match core.handle_results(groups, now).await {
            Ok(out) => {
                handling.outgoing.extend(out);
                return;
            }
            Err(failed) => failed,
        };
        for ((worker_id, group), (_, stream)) in failed.into_iter().zip(streams) {
            if !handling.back.is_empty() {
                handling.put_back(&worker_id, &stream, group.into_messages());
                continue;
            }
            match core.handle_group(&worker_id, group, now).await {
                Ok(out) => handling.outgoing.extend(out),
                Err(group) => {
                    for message in group.into_messages() {
                        self.result_alone(core, (&worker_id, &stream), message, handling)
                            .await;
                    }
                }
            }
        }
    }

    /// One message handled alone in the round, as a turn handles one ([`Self::alone`]): one
    /// that can't be handled ends its worker's stream, so it registers again (B101). Past the
    /// round's share of them, or after one put back, it goes back too.
    pub(super) async fn result_alone(
        &self,
        core: &mut MasterCore,
        (worker_id, stream): (&WorkerId, &Arc<Session>),
        message: impl HandledAlone + Into<Queued>,
        handling: &mut Handling,
    ) {
        // After one of its messages ended its stream, nothing more of the worker's counts
        // (Codex's review of M5.2c: a fallback's later messages, a barrier after a flush).
        if handling.ended.contains(worker_id) {
            return;
        }
        if !handling.back.is_empty() || handling.alone_left == 0 {
            handling.put_back(worker_id, stream, [message]);
            return;
        }
        handling.alone_left -= 1;
        // What was read before the lock is no longer true once this writes (Codex's review of
        // M5.2c: a `Deregister` before a batch of the same run's results).
        core.drop_results_reads();
        if let Some(outgoing) = self.alone(core, worker_id, message).await {
            handling.outgoing.extend(outgoing);
        } else {
            // As a turn's end then: the stream let go and the worker disconnected, so it
            // registers again; what it queued after this is dropped, and sent again (B101).
            core.sessions_mut().remove(worker_id, Some(stream.id()));
            if let Err(error) = core.disconnected(worker_id, (self.clock)()).await {
                tracing::error!(%worker_id, %error, "worker disconnect not recorded");
            }
            handling.ended.insert(WorkerId::new(worker_id.to_owned()));
        }
    }

    /// Whether a queued message still counts when the round comes to it (under the core's
    /// lock): not once a newer stream of its worker is in place (B44), nor once the worker was
    /// taken for lost (its lease) while it waited, the stream then let go, as a turn would. Its
    /// stream having ended since is no reason: what it said came before its end, which waits
    /// behind it (M5.2cB).
    pub(super) fn queued_served(
        &self,
        core: &MasterCore,
        worker_id: &WorkerId,
        stream: &Arc<Session>,
    ) -> bool {
        let current = self.sessions.current(worker_id);
        // A replaced stream's: another in place, or, the newer one ended too (its end waiting
        // in the queue), another registered after it (Codex's review of M5.2c).
        if current.as_ref().is_some_and(|s| s.id() != stream.id())
            || (current.is_none() && self.arrivals.latest_stream(worker_id) != Some(stream.id()))
        {
            tracing::warn!(%worker_id, "a queued message of a replaced stream dropped");
            return false;
        }
        // Not live, it has no session (`MasterCore::not_live`, its loss): nothing to let go.
        if !core.is_live(worker_id) {
            tracing::warn!(
                %worker_id,
                "a queued message of a worker taken for lost dropped"
            );
            return false;
        }
        true
    }

    pub(super) async fn served_core(
        &self,
        worker_id: &WorkerId,
        stream: &Arc<Session>,
    ) -> Option<Held<'_>> {
        let core = self.core_for("turn").await;
        self.still_served(&core, worker_id, stream).then_some(core)
    }

    /// `message` handled alone, under the core's lock taken for it ([`Self::alone`]), what it
    /// sends delivered after the lock is let go; with how long the lock was held.
    pub(super) async fn alone_served(
        &self,
        worker_id: &WorkerId,
        stream: &Arc<Session>,
        message: TurnMessage,
    ) -> (TurnEnd, std::time::Duration) {
        let Some(core) = self.served_core(worker_id, stream).await else {
            return (TurnEnd::Dropped, std::time::Duration::ZERO);
        };
        if self.results_waiting(worker_id)
            && !matches!(
                message,
                TurnMessage::Heartbeat(_) | TurnMessage::Warnings(_)
            )
        {
            drop(core);
            let behind = QueuedResult {
                worker_id: worker_id.to_owned(),
                stream: stream.clone(),
                message: Queued::Behind(message),
            };
            self.enqueue(|queue| queue.push(behind));
            return (TurnEnd::Goes, std::time::Duration::ZERO);
        }
        self.alone_under(core, worker_id, message).await
    }

    /// `message` handled alone under the core's lock, already taken: what it sends delivered
    /// after the lock is let go; with how long it was held.
    async fn alone_under(
        &self,
        mut core: Held<'_>,
        worker_id: &WorkerId,
        message: impl HandledAlone,
    ) -> (TurnEnd, std::time::Duration) {
        let began = std::time::Instant::now();
        let handled = self.alone(&mut core, worker_id, message).await;
        let took = began.elapsed();
        drop(core);
        let Some(outgoing) = handled else {
            return (TurnEnd::Unhandled, took);
        };
        self.deliver(outgoing);
        (TurnEnd::Goes, took)
    }

    /// A worker's trigger messages that came one after another (M5.2h), one or more: one
    /// transaction for them all under the core's lock ([`MasterCore::handle_triggers`]), where
    /// a message's writes were each their own; when that fails, each on its own as before
    /// ([`Self::alone_under`]). They don't wait behind the worker's results: nothing of them
    /// depends on these, and a heartbeat carrying pokes each second outran the round's ten a
    /// round behind them, the results waiting past their resends (B268).
    pub(super) async fn triggers_served(
        &self,
        worker_id: &WorkerId,
        stream: &Arc<Session>,
        group: Vec<TriggerReport>,
    ) -> (TurnEnd, std::time::Duration) {
        // Its stops, each holding its run until handled (decision note 53).
        let stops: Vec<TriggerInstanceId> = group
            .iter()
            .filter_map(|message| match message {
                TriggerReport::Stopped(stopped) => {
                    Some(TriggerInstanceId::new(stopped.instance_id.as_str()))
                }
                _ => None,
            })
            .collect();
        // Cleared only once handled: a failed or uncertain handling ends the stream, and the
        // stop keeps its run held until then (Codex's second review of decision note 53).
        let handled_all = || {
            if !stops.is_empty() {
                self.arrivals
                    .trigger_stops_handled((worker_id, stream.id()), &stops);
            }
        };
        let Some(mut core) = self.served_core(worker_id, stream).await else {
            return (TurnEnd::Dropped, std::time::Duration::ZERO);
        };
        let began = std::time::Instant::now();
        let handled = core.handle_triggers(worker_id, group, (self.clock)()).await;
        let mut took = began.elapsed();
        drop(core);
        let group = match handled {
            Ok(outgoing) => {
                handled_all();
                self.deliver(outgoing);
                return (TurnEnd::Goes, took);
            }
            Err(crate::core::TriggersFailed::Again(group)) => group,
            Err(crate::core::TriggersFailed::Unknown(error)) => {
                // As one message alone failing so: not sent again on this stream, so the
                // worker registers again and sends what wasn't acknowledged.
                tracing::error!(
                    %worker_id,
                    %error,
                    "a turn's trigger messages may not be stored: its stream is ended, so the \
                     worker registers again"
                );
                return (TurnEnd::Unhandled, took);
            }
        };
        for message in group {
            let Some(core) = self.served_core(worker_id, stream).await else {
                return (TurnEnd::Dropped, took);
            };
            let (end, one) = self.alone_under(core, worker_id, message).await;
            took += one;
            if !matches!(end, TurnEnd::Goes) {
                return (end, took);
            }
        }
        handled_all();
        (TurnEnd::Goes, took)
    }

    /// One message handled on its own, as every message was before M4B.3: what it sends; none:
    /// not handled, the stream ends.
    pub(super) async fn alone(
        &self,
        core: &mut MasterCore,
        worker_id: &WorkerId,
        message: impl HandledAlone,
    ) -> Option<Vec<Outgoing>> {
        // A statement cut off at `query_timeout` is tried once more at once, a fresh one (B263:
        // a master frozen in a statement counts the stall on its thaw, and the try again finds
        // the database as it is): a second ends the stream as any database failure does
        // (decision 115). Safe: the cut-off transaction is rolled back, and a message handled
        // again is what a reconnect's resending already does (B101).
        let again = message.clone();
        let handled = match message.handled(self, core, worker_id).await {
            Err(error) if error.is_query_timeout() => {
                tracing::warn!(
                    %worker_id,
                    %error,
                    "a worker message's statement ran past its limit: tried once more"
                );
                again.handled(self, core, worker_id).await
            }
            other => other,
        };
        match handled {
            Ok(out) => Some(out),
            // Refused for its data, it would be refused again after a reconnect, and the
            // worker's later messages with it: dropped, the stream goes on (B106; a `Finished`
            // is stored as the attempt's failure instead).
            Err(error) if error.is_data_fault() => {
                tracing::error!(
                    %worker_id,
                    %error,
                    "worker message dropped: the database refuses its data"
                );
                Some(Vec::new())
            }
            Err(error) => {
                // Not sent again on this stream (a code report is sent once): ended, so the
                // worker registers again and reports afresh (B101).
                tracing::error!(
                    %worker_id,
                    %error,
                    "worker message not handled: its stream is ended, so the worker registers \
                     again"
                );
                None
            }
        }
    }

    /// Whether `stream` still carries its worker's messages (under the core's lock); not, it
    /// is let go.
    pub(super) fn still_served(
        &self,
        core: &MasterCore,
        worker_id: &WorkerId,
        stream: &Arc<Session>,
    ) -> bool {
        if !self.sessions.is_current(stream) {
            // Replaced by a newer stream of the worker: what this one still says is out of
            // date, and must not change the newer one's state (B44).
            tracing::warn!(%worker_id, "messages of a replaced stream dropped");
            return false;
        }
        if !core.is_live(worker_id) {
            // The worker was taken for lost (its lease) while this stream stayed open: ended,
            // so it registers again and its journal is reconciled; meanwhile its messages
            // change nothing. Its session went with its loss (`MasterCore::not_live`).
            tracing::warn!(%worker_id, "stream of a worker taken for lost ended");
            return false;
        }
        true
    }
}
