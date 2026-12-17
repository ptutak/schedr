//! The stream loop: what the master sends, handled, and what is done answered.

use super::{
    Agent, Channel, CleanupHandle, Done, Duration, Executor, Gate, MasterClient, NO_WORD,
    SessionEnd, StopReason, ToMaster, fit_result, forked_started, heartbeat_timer, master_message,
    pb, task_ended_message, worker_message, wrap,
};
use schedr_model::WorkId;

/// Handles for the master, from place `first` on.
pub(super) fn handles_message(
    attempt_id: WorkId,
    first: u32,
    handles: &[CleanupHandle],
) -> pb::WorkerMessage {
    wrap(worker_message::Message::HandlesAdded(pb::HandlesAdded {
        attempt_id: attempt_id.into_string(),
        first,
        handle_json: handles
            .iter()
            .filter_map(|handle| serde_json::to_vec(handle).ok())
            .collect(),
    }))
}

/// An attempt's report, as the master hears of it (decision 513).
pub(super) fn report_message(
    attempt_id: WorkId,
    (extension, extension_version): (String, String),
    report: &crate::reports::Report,
) -> pb::WorkerMessage {
    let report = match report {
        crate::reports::Report::Status(status) => {
            pb::attempt_reported::Report::Status(pb::StatusReport {
                at_ms: status.at.as_millisecond(),
                phase: status.phase.clone(),
                message: status.message.clone(),
                progress: status.progress,
            })
        }
        crate::reports::Report::Link(link) => pb::attempt_reported::Report::Link(pb::LinkReport {
            label: link.label.clone(),
            url: link.url.clone(),
        }),
    };
    wrap(worker_message::Message::AttemptReported(
        pb::AttemptReported {
            attempt_id: attempt_id.into_string(),
            report: Some(report),
            extension,
            extension_version,
        },
    ))
}

impl<E: Executor> Agent<E> {
    /// A message from the master handled, taken in already: an assignment with the others
    /// already waiting behind it as one group (M5.1b), anything else alone; each counted as
    /// handled once what it sent is queued (B240). A message read ahead that isn't an
    /// assignment is left in `held` for the next turn of the loop.
    pub(super) async fn handle_inbound(
        &mut self,
        message: master_message::Message,
        clock: Option<&pb::MasterClock>,
        inbound: &mut tonic::Streaming<pb::MasterMessage>,
        held: &mut Option<Result<Option<pb::MasterMessage>, tonic::Status>>,
        (to_master, client, timers): (
            &ToMaster,
            &mut MasterClient<Channel>,
            (&mut tokio::time::Interval, tokio::time::Instant),
        ),
    ) -> Result<(), SessionEnd> {
        let (heartbeat, opened) = timers;
        let sequence = clock.map_or(0, |c| c.sequence);
        let master_message::Message::AssignTask(first) = message else {
            Box::pin(self.on_master(message, to_master, client, (heartbeat, opened))).await;
            // Handled: what it sent is queued, before anything naming it (B240).
            to_master.handled(sequence);
            return Ok(());
        };
        let mut burst = vec![first];
        let mut sequences = vec![sequence];
        while burst.len() < self.settings.setup.timeouts.starts_per_journal_group {
            match futures_util::FutureExt::now_or_never(inbound.message()) {
                Some(Ok(Some(pb::MasterMessage {
                    message: Some(master_message::Message::AssignTask(next)),
                    clock,
                }))) => {
                    let next = master_message::Message::AssignTask(next);
                    if let Err(end) = self.take_in(&next, clock.as_ref(), opened, to_master) {
                        // The session ends with it: those taken in before it go on as they
                        // would have one by one.
                        let ids: Vec<String> = burst.iter().map(|a| a.attempt_id.clone()).collect();
                        for &sequence in &sequences {
                            to_master.hold(sequence);
                        }
                        Box::pin(self.assign_group(burst, to_master, client, (heartbeat, opened)))
                            .await;
                        self.held_until_started(&ids, &sequences, to_master);
                        return Err(end);
                    }
                    let master_message::Message::AssignTask(next) = next else {
                        unreachable!("built as an assignment above")
                    };
                    burst.push(next);
                    sequences.push(clock.as_ref().map_or(0, |c| c.sequence));
                }
                Some(other) => {
                    *held = Some(other);
                    break;
                }
                None => break,
            }
        }
        let ids: Vec<String> = burst.iter().map(|a| a.attempt_id.clone()).collect();
        for &sequence in &sequences {
            to_master.hold(sequence);
        }
        Box::pin(self.assign_group(burst, to_master, client, (heartbeat, opened))).await;
        self.held_until_started(&ids, &sequences, to_master);
        Ok(())
    }

    /// A burst's assignments handled (B240): each whose start is still being journaled
    /// (M5.2d) stays held, unreported, until its `Started` is queued; the rest are released.
    pub(super) fn held_until_started(
        &mut self,
        ids: &[String],
        sequences: &[u64],
        to_master: &ToMaster,
    ) {
        for (id, &sequence) in ids.iter().zip(sequences) {
            match self.starting.get_mut(id.as_str()) {
                Some(starting) if starting.sequence.is_none() => starting.sequence = Some(sequence),
                // Queued (decision 509): held until it starts or goes back.
                _ => match self
                    .queue
                    .iter_mut()
                    .find(|q| q.assign.attempt_id == *id && q.sequence.is_none())
                {
                    Some(queued) => queued.sequence = Some(sequence),
                    None => to_master.release(sequence),
                },
            }
            to_master.handled(sequence);
        }
    }

    /// A message from the master taken in: refused (the session ends) if it isn't this
    /// session's or arrives past the lease, else its clock read.
    pub(super) fn take_in(
        &mut self,
        message: &master_message::Message,
        clock: Option<&pb::MasterClock>,
        opened: tokio::time::Instant,
        to_master: &ToMaster,
    ) -> Result<(), SessionEnd> {
        if let Some(why) = self.refused(message, clock, opened) {
            return Err(SessionEnd::Lost(why));
        }
        // Past the lease, a message (one held while this worker was frozen, B162, or on its
        // way through a one-way cut, B163) doesn't count as the master's word.
        if self.silent_too_long(opened) {
            return Err(SessionEnd::Lost(NO_WORD.to_owned()));
        }
        self.heard_master(clock, to_master);
        Ok(())
    }

    pub(super) async fn on_master(
        &mut self,
        message: master_message::Message,
        to_master: &ToMaster,
        client: &mut MasterClient<Channel>,
        (heartbeat, opened): (&mut tokio::time::Interval, tokio::time::Instant),
    ) {
        match message {
            master_message::Message::MaintenanceDrained(drained) => {
                self.executor.maintenance_drained(drained.drained);
            }
            master_message::Message::Registered(registered) => {
                self.registered = true;
                // Drained for maintenance or not, its services told (DN33).
                self.executor.maintenance_drained(registered.drained);
                if registered.max_message_size > 0 {
                    self.master_limit =
                        usize::try_from(registered.max_message_size).unwrap_or(usize::MAX);
                }
                if let Some(timing) = registered.timing.filter(|t| t.heartbeat_interval_ms > 0) {
                    self.heartbeat = Duration::from_millis(timing.heartbeat_interval_ms);
                    *heartbeat = heartbeat_timer(self.heartbeat);
                    self.lease = (timing.lease_timeout_ms > 0)
                        .then(|| Duration::from_millis(timing.lease_timeout_ms));
                    if let Some(lease) = self.lease {
                        self.barrier_wait.send_replace(lease / 2);
                    }
                    self.publish_deadline();
                }
                // Asked on the old stream: an answer may never come, the try is made again.
                self.cleanup_asks.clear();
                self.cut_off = false;
                for decision in registered.decisions {
                    self.decide(&decision, to_master).await;
                }
                for event in self.unstored_events() {
                    let _ = to_master.send(event);
                }
                for stopped in std::mem::take(&mut self.triggers_ended).into_values() {
                    let _ = to_master.send(wrap(worker_message::Message::TriggerStopped(stopped)));
                }
                // What went out on the old stream may not have got there.
                for trigger in self.triggers.values_mut() {
                    trigger.poke.unsent = trigger.poke.at.is_some();
                }
                // What went out on the old stream may not have got there, or its answer back.
                self.api_calls.retain(|_, (_, answer)| !answer.is_closed());
                for (call, _) in self.api_calls.values() {
                    let _ = to_master.send(wrap(worker_message::Message::ApiCall(call.clone())));
                }
                for done in self.unsent_answers.drain(..) {
                    let _ = to_master.send(wrap(worker_message::Message::ConnectionJobDone(done)));
                }
                self.set_uses(registered.script_uses, to_master);
            }
            master_message::Message::ScriptUses(uses) => self.set_uses(uses.roots, to_master),
            master_message::Message::AssignTask(assign) => {
                self.assign(assign, to_master, client, (heartbeat, opened))
                    .await;
            }
            master_message::Message::AssignParse(job) => self.parse(job),
            // Heard: its clock was read as it arrived (B225); its slow-equals kept (decision 509).
            master_message::Message::HeartbeatAck(ack) => {
                self.slow_equals = Duration::from_millis(ack.slow_equals_ms);
            }
            master_message::Message::ConnectionJob(job) => self.connection_job(job),
            master_message::Message::AssignTrigger(assign) => self.take_trigger(assign, to_master),
            master_message::Message::CancelTrigger(cancel) => {
                if let Some(trigger) = self.triggers.get(cancel.instance_id.as_str()) {
                    let _ = trigger.stop.send(StopReason::Cancelled);
                }
            }
            master_message::Message::ApiAnswer(answer) => {
                if let Some((_, to)) = self.api_calls.remove(&answer.request_id) {
                    let _ = to.send(answer);
                }
            }
            master_message::Message::CleanupGo(go) => {
                if let Some(to) = self.cleanup_asks.remove(go.attempt_id.as_str()) {
                    let _ = to.send(go.go);
                }
            }
            master_message::Message::TriggerEventAck(ack) => {
                if let Some(trigger) = self.triggers.get_mut(ack.instance_id.as_str())
                    && let Some((_, stored)) = trigger.unstored.remove(&ack.seq)
                {
                    let _ = stored.send(());
                }
            }
            master_message::Message::CancelAttempt(cancel) => self.cancel(&cancel, to_master),
            master_message::Message::FinishedAck(ack) => {
                let id = WorkId::new(ack.attempt_id);
                self.forked.remove(&id);
                self.acknowledged(&id);
            }
        }
    }

    /// The master cancels an attempt here: running, it is stopped (its slot taken until its
    /// process has ended and reported); being journaled, it isn't launched; queued, it goes
    /// back. A repeated cancel changes nothing.
    pub(super) fn cancel(&mut self, cancel: &pb::CancelAttempt, to_master: &ToMaster) {
        let reason = if cancel.interrupted {
            StopReason::Interrupted
        } else {
            StopReason::Cancelled
        };
        if let Some(stop) = self.running.get(cancel.attempt_id.as_str()) {
            let _ = stop.send(reason);
        } else if let Some(starting) = self.starting.get_mut(cancel.attempt_id.as_str()) {
            // Its record still being written (M5.2d): not launched once it is.
            starting.stop = Some(reason);
        } else if let Some(at) = self.queue.iter().position(|q| {
            // A cancel doesn't stop a cleanup (decision 219), a moved one queued either (agy's
            // review: evicted, it went back to the master as given back).
            q.assign.attempt_id == cancel.attempt_id && q.assign.cleanup_only.is_none()
        }) && let Some(queued) = self.queue.remove(at)
        {
            // Queued, never started (decision 509): given back, which the master takes as the
            // cancel's end, no try made.
            let detail = "cancelled while it waited in the queue".to_owned();
            self.give_back(queued, "cancelled", detail, to_master);
            self.set_queue_gauge();
        }
    }

    pub(super) async fn decide(&mut self, decision: &pb::JournalDecision, to_master: &ToMaster) {
        let id = &WorkId::new(decision.attempt_id.as_str());
        match pb::AttemptDecision::try_from(decision.decision) {
            Ok(pb::AttemptDecision::Ack) => {
                self.forked.remove(id);
                self.acknowledged(id);
            }
            Ok(pb::AttemptDecision::CleanRest) => {
                // Ended, its cleanup moved without the handles from `cleanup_from` on: they
                // are cleaned here, the master adding the result to the attempt's (B169).
                let from = decision.cleanup_from;
                self.rest_cleaning.insert(id.clone());
                if let Some(gate) = self.gates.get(id) {
                    gate.send_replace(Gate::Rest(from));
                }
                if let Some(mut waiting) = self.waiting.remove(id) {
                    // Left out where the handles are cleaned, once (`AttemptHandles::skip`).
                    waiting.rest_from = Some(from);
                    self.start_waiting(id, waiting, to_master).await;
                }
                // The master ended the task: stopped here, the rest cleaned once it stops.
                if let Some(stop) = self.running.get(id) {
                    let _ = stop.send(StopReason::Cancelled);
                }
            }
            Ok(pb::AttemptDecision::Kill) => {
                self.forked.remove(id);
                self.acknowledged(id);
                if let Some(gate) = self.gates.get(id) {
                    gate.send_replace(Gate::Dropped);
                }
                if self.waiting.remove(id).is_some() {
                    // The master ended it, or it moved: its cleanup isn't run here.
                    self.running.remove(id);
                    self.set_slot_gauges();
                    self.release_code(id.as_str());
                    self.forget(id).await;
                    self.collect_code();
                }
                if let Some(stop) = self.running.get(id) {
                    let _ = stop.send(StopReason::Cancelled);
                }
            }
            _ => {
                if let Some(gate) = self.gates.get(id) {
                    gate.send_replace(Gate::Open);
                }
                if self.running.contains_key(id) {
                    if self.forked.contains(id) {
                        let _ = to_master.send(forked_started(id));
                    }
                    self.send_handles(id, to_master).await;
                }
                if let Some(waiting) = self.waiting.remove(id) {
                    self.start_waiting(id, waiting, to_master).await;
                } else if let Some(ended) = self.cleaning.get(id) {
                    // Its report may have gone with the old stream; fitted to the limit now,
                    // as a result sent again is (B47).
                    let mut ended = ended.clone();
                    fit_result(&mut ended, self.master_limit);
                    let _ = to_master.send(task_ended_message(ended));
                } else {
                    if self.unacked.contains_key(id) && self.forked.contains(id) {
                        let _ = to_master.send(forked_started(id));
                    }
                    self.send_again(id, to_master);
                }
            }
        }
    }

    /// Sends an attempt's handles again: some may have gone with the old stream, or never
    /// left (decision 242). The master keeps what it has.
    pub(super) async fn send_handles(&self, attempt_id: &WorkId, to_master: &ToMaster) {
        let journal = self.journal.clone();
        let id = attempt_id.to_owned();
        let read = tokio::task::spawn_blocking(move || journal.handles(&id)).await;
        match read {
            Ok(Ok(handles)) if !handles.is_empty() => {
                let _ = to_master.send(handles_message(attempt_id.to_owned(), 0, &handles));
            }
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                tracing::warn!(%attempt_id, %error, "can't read the handles to send them again");
            }
            Err(error) => tracing::warn!(%attempt_id, %error, "reading the handles failed"),
        }
    }

    /// Sends unacknowledged result `id` again, fitted to the master's limit now: it was
    /// journalled under the limit of its time, which a master since may have lowered (B47).
    /// The journal keeps it whole, for a master accepting it.
    pub(super) fn send_again(&self, id: &WorkId, to_master: &ToMaster) {
        if let Some(finished) = self.unacked.get(id) {
            let mut finished = finished.clone();
            fit_result(&mut finished, self.master_limit);
            let _ = to_master.send(wrap(worker_message::Message::Finished(finished)));
        }
    }

    /// What ended, with the results waiting behind it (M4B.5, B184): those results, up to
    /// [`RESULTS_PER_GROUP`] in a row, are kept in the journal as one group
    /// ([`Journal::write_many`]), then each goes on as alone; the first other news after them
    /// is handled next.
    ///
    /// [`RESULTS_PER_GROUP`]: super::RESULTS_PER_GROUP
    /// [`Journal::write_many`]: crate::journal::Journal::write_many
    pub(super) async fn on_done_group(
        &mut self,
        done: Done,
        to_master: Option<&ToMaster>,
        client: Option<&mut MasterClient<Channel>>,
    ) {
        let link = to_master.zip(client);
        let first = match done {
            Done::Attempt(first) => first,
            Done::Spawned {
                attempt_id,
                identity,
                forked,
            } => {
                let (record, repeat) = self.spawned_record(&attempt_id, identity, forked);
                return Box::pin(self.spawned_group((attempt_id, record, repeat), link)).await;
            }
            other => return self.on_done(other, link).await,
        };
        let mut results = vec![self.result_ready(first)];
        let mut next = None;
        while results.len() < self.settings.setup.timeouts.results_per_journal_group {
            match self.done_rx.try_recv() {
                Ok(Done::Attempt(finished)) => results.push(self.result_ready(finished)),
                Ok(other) => {
                    next = Some(other);
                    break;
                }
                Err(_) => break,
            }
        }
        // Kept in the journal beside the loop (M5.2d), each sent once on disk.
        for finished in results {
            self.record_result(finished);
        }
        if let Some(next) = next {
            Box::pin(self.on_done(next, link)).await;
        }
    }

    /// Records what ended, and reports it over `link` (the outbound stream and the client)
    /// when connected.
    pub(super) async fn on_done(
        &mut self,
        done: Done,
        link: Option<(&ToMaster, &mut MasterClient<Channel>)>,
    ) {
        match done {
            Done::Spawned {
                attempt_id,
                identity,
                forked,
            } => {
                let (record, repeat) = self.spawned_record(&attempt_id, identity, forked);
                self.keep_processes(vec![(attempt_id, record, repeat)]);
            }
            Done::TaskEnded(finished) => {
                self.task_ended(finished, link.map(|(to_master, _)| to_master))
                    .await;
            }
            Done::Handle {
                attempt_id,
                position,
                handle,
            } => {
                if let Some((to_master, _)) = link {
                    let _ = to_master.send(handles_message(attempt_id, position, &[handle]));
                }
            }
            Done::Report {
                attempt_id,
                of,
                report,
            } => {
                if let Some((to_master, _)) = link {
                    let _ = to_master.send(report_message(attempt_id, of, &report));
                }
            }
            Done::Attempt(finished) => {
                let finished = self.result_ready(finished);
                self.record_result(finished);
            }
            Done::Journaled(written) => {
                self.journaled(written, link.map(|(to_master, _)| to_master))
                    .await;
            }
            Done::Trigger(done) => self.trigger_done(done, link.map(|(to, _)| to)),
            Done::ApiCall { call, answer } => {
                self.api_call(call, answer, link.map(|(to, _)| to));
            }
            Done::CleanupAsk {
                attempt_id,
                rest,
                answer,
            } => {
                // No stream: no answer can come in time, the try is made again.
                if let Some((to_master, _)) = link
                    && !answer.is_closed()
                {
                    let start = pb::CleanupStart {
                        attempt_id: attempt_id.to_string(),
                        rest,
                    };
                    let _ = to_master.send(wrap(worker_message::Message::CleanupStart(start)));
                    self.cleanup_asks.retain(|_, answer| !answer.is_closed());
                    self.cleanup_asks.insert(attempt_id, answer);
                }
            }
            Done::Parse {
                job_id,
                root,
                copies,
                files,
                stopped,
            } => {
                let key = (root.root.clone(), root.content_hash.clone());
                self.parses_running.remove(&key);
                self.parse_stops.remove(&key);
                for copy in copies {
                    if let Some(count) = self.parsing.get_mut(&copy) {
                        *count -= 1;
                        if *count == 0 {
                            self.parsing.remove(&copy);
                        }
                    }
                }
                self.collect_code();
                // A stopped parse is of code this worker no longer has: the master hands its
                // job to another worker that has it, if any (its `moved_away`).
                if !stopped {
                    self.report_parse(job_id, root, files, link);
                }
            }
            Done::Connections {
                job_id,
                hash,
                attempt_id,
                reports,
            } => {
                self.connections_done(job_id, hash, attempt_id, &reports, link.map(|(to, _)| to))
                    .await;
            }
        }
    }
}
