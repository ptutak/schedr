//! Assignments: queued, refused or taken, prepared, journaled and started, and their
//! results.

use super::{
    Agent, ApiCaller, Arc, AttemptSpec, Channel, CleanupGate, CodeNoted, DAG_FILE_MISSING, Done,
    Duration, Executor, Gate, HandleSink, Held, JournalRecord, Journaled, Local, MasterClient,
    NotRun, Path, Plan, Prepared, ProcessIdentity, RootWatcher, Slot, Spawned, StopReason, Stops,
    TaskEnded, TaskKind, ToMaster, VecDeque, assigned_a_wait_step, at, attempt_status_from_proto,
    earliest, failed_before_start, fit_result, has_cleanup, moved_handles, oneshot, pb, plan,
    plan_at, refusal_detail, stopped_before_start, use_cleanup_script, watch, worker_message, wrap,
};
use schedr_model::WorkId;

/// The code an attempt started on, unless it says itself which it ended on: a moved poke
/// (decision 335).
pub(super) fn with_code_hash(finished: &mut pb::Finished, started_on: String) {
    if finished.code_hash.is_empty() {
        finished.code_hash = started_on;
    }
}

/// How long the queue's oldest has waited: not always its front, a moved cleanup taken in
/// later going ahead of the tasks waiting (decision note 45; agy's review: the front's age hid
/// how long the tasks behind it waited).
pub(super) fn oldest_wait(queue: &VecDeque<Queued>) -> Option<Duration> {
    queue.iter().map(|queued| queued.since.elapsed()).max()
}

/// An assignment in the worker's waiting queue (decision 509).
#[derive(Debug)]
pub(super) struct Queued {
    pub(super) assign: pb::AssignTask,
    /// Its message's number, held unreported until it starts or goes back (B240): once set.
    pub(super) sequence: Option<u64>,
    /// When it was taken in.
    pub(super) since: tokio::time::Instant,
}

/// An assignment whose `running` record is being written (M5.2d).
pub(super) struct PendingStart {
    pub(super) prepared: Prepared,
    /// When its session opened (the lease is checked once it is on disk, decision 281).
    pub(super) opened: tokio::time::Instant,
}

/// An assignment being started (M5.2d): its record handed to the journal writer, its
/// `Started` not yet sent. Its slot is taken.
#[derive(Debug)]
pub(super) struct Starting {
    /// The master's number of its assignment, held unreported until it is released.
    pub(super) sequence: Option<u64>,
    /// A wait step (a watcher slot), not a task.
    pub(super) wait_step: bool,
    /// Cancelled (or interrupted) meanwhile: it isn't launched.
    pub(super) stop: Option<StopReason>,
    /// Still unstarted when the master may have counted this worker lost: never launched, even
    /// once a later stamp moves the deadline (Codex's second review of DN14).
    pub(super) expired: bool,
}

impl<E: Executor> Agent<E> {
    /// A task with `cleanup_anywhere` gets a gate before its cleanup.
    pub(super) fn set_gate(&mut self, spec: &mut AttemptSpec) {
        if spec.task.cleanup.as_ref().is_some_and(|c| c.anywhere) {
            let (gate, passes) = watch::channel(Gate::Open);
            self.gates.insert(spec.attempt_id.clone(), gate);
            spec.cleanup_gate = Some(CleanupGate {
                gate: passes,
                deadline: self.deadline.subscribe(),
            });
        }
    }

    /// How many assigned tasks past its slots it keeps waiting (decision 509).
    pub(super) const fn queue_depth(&self) -> u32 {
        self.settings.queue_depth
    }

    /// How long its waiting queue's oldest has waited, in ms: 0 with an empty queue.
    pub(super) fn queue_head_age_ms(&self) -> u64 {
        oldest_wait(&self.queue).map_or(0, |waited| {
            u64::try_from(waited.as_millis()).unwrap_or(u64::MAX)
        })
    }

    /// Whether `assign` waits in the queue: a task or a moved cleanup (not a wait step) finding
    /// no free slot (`held`'s taken too), with room in the queue, while not draining.
    pub(super) fn queues(&self, assign: &pb::AssignTask, held: &Held) -> bool {
        let id = assign.attempt_id.as_str();
        // One already here (running, starting, its result owed, in this group) isn't queued
        // beside itself: `prepare` ignores it (Codex's review of M5.2e: it ran twice).
        let here = self.running.contains_key(id)
            || self.unacked.contains_key(id)
            || self.starting.contains_key(id)
            || held.ids.contains(id);
        !here
            && self.drain.is_none()
            && !assigned_a_wait_step(assign)
            && self.free_slots() <= held.tasks
            && self.queue.len() < usize::try_from(self.settings.queue_depth).unwrap_or(usize::MAX)
            && !self
                .queue
                .iter()
                .any(|q| q.assign.attempt_id == assign.attempt_id)
    }

    pub(super) fn set_queue_gauge(&self) {
        self.metrics
            .queued
            .set(i64::try_from(self.queue.len()).unwrap_or(i64::MAX));
    }

    /// The queue's head taken into each free slot (the barrier): prepared and journaled as
    /// any assignment, its number then held by its start or released. Whether the session is
    /// over (cut off or past the lease meanwhile).
    pub(super) async fn start_queued(
        &mut self,
        to_master: &ToMaster,
        client: &mut MasterClient<Channel>,
        (heartbeat, opened): (&mut tokio::time::Interval, tokio::time::Instant),
    ) -> bool {
        if self.queue.is_empty() || self.free_slots() == 0 {
            return false;
        }
        while self.free_slots() > 0
            && !self.cut_off
            && !self.gone_silent(opened)
            && !self.may_be_counted_lost()
            && let Some(queued) = self.queue.pop_front()
        {
            self.metrics
                .queue_wait
                .observe(queued.since.elapsed().as_secs_f64());
            let id = queued.assign.attempt_id.clone();
            Box::pin(self.assign_group(
                vec![queued.assign],
                to_master,
                client,
                (&mut *heartbeat, opened),
            ))
            .await;
            if let Some(sequence) = queued.sequence {
                match self.starting.get_mut(id.as_str()) {
                    Some(starting) if starting.sequence.is_none() => {
                        starting.sequence = Some(sequence);
                    }
                    _ => to_master.release(sequence),
                }
            }
        }
        self.set_queue_gauge();
        self.cut_off || self.gone_silent(opened)
    }

    /// A queued task given back, never started here (`Rejected` withdrawn): ready again at the
    /// master, no retry used; its number released.
    pub(super) fn give_back(
        &self,
        queued: Queued,
        reason: &str,
        detail: String,
        to_master: &ToMaster,
    ) {
        tracing::info!(
            attempt_id = queued.assign.attempt_id.as_str(),
            reason,
            "a queued task given back"
        );
        let _ = to_master.send(wrap(worker_message::Message::Rejected(pb::Rejected {
            attempt_id: queued.assign.attempt_id,
            reason: pb::RejectReason::Withdrawn.into(),
            detail,
            service_readies: 0,
        })));
        if let Some(sequence) = queued.sequence {
            to_master.release(sequence);
        }
        self.metrics
            .queue_given_back
            .get_or_create(&crate::metrics::GivenBackLabels {
                reason: reason.to_owned(),
            })
            .inc();
    }

    /// The whole queue given back (a drain).
    pub(super) fn give_back_queue(&mut self, reason: &str, detail: &str, to_master: &ToMaster) {
        while let Some(queued) = self.queue.pop_front() {
            self.give_back(queued, reason, detail.to_owned(), to_master);
        }
        self.set_queue_gauge();
    }

    /// The queue's head compared with the slow-equals: older, one task goes back from the tail.
    pub(super) fn check_queue(&mut self, to_master: &ToMaster) {
        let Some(waited) = oldest_wait(&self.queue) else {
            return;
        };
        if self.slow_equals.is_zero() || waited <= self.slow_equals {
            return;
        }
        // From the tail: the tasks behind a moved cleanup first, then the cleanup itself, which
        // the master places into a free slot elsewhere (decision note 45, the user's option A).
        if let Some(tail) = self.queue.pop_back() {
            let detail = format!(
                "its queue's oldest task waited {:.1} s, past the cluster's {:.1} s",
                waited.as_secs_f64(),
                self.slow_equals.as_secs_f64()
            );
            self.give_back(tail, "slow", detail, to_master);
        }
        self.set_queue_gauge();
    }

    /// An assignment's inputs fetched from the master when they came apart from it: `None`
    /// when it isn't started, rejected (a failed fetch) or the master gone silent (the session
    /// ends, and the master takes it back at the lease).
    pub(super) async fn external_inputs(
        &mut self,
        assign: &pb::AssignTask,
        to_master: &ToMaster,
        client: &mut MasterClient<Channel>,
        timers: (&mut tokio::time::Interval, tokio::time::Instant),
    ) -> Option<Option<Vec<u8>>> {
        if !assign.inputs_external {
            return Some(None);
        }
        match self
            .fetch_with_timers(client, assign.attempt_id.clone(), to_master, timers)
            .await?
        {
            Ok(bytes) => Some(Some(bytes)),
            Err(detail) => {
                let rejected = pb::Rejected {
                    attempt_id: assign.attempt_id.clone(),
                    reason: pb::RejectReason::InvalidSpecification.into(),
                    detail,
                    service_readies: 0,
                };
                let _ = to_master.send(wrap(worker_message::Message::Rejected(rejected)));
                None
            }
        }
    }

    pub(super) async fn assign(
        &mut self,
        assign: pb::AssignTask,
        to_master: &ToMaster,
        client: &mut MasterClient<Channel>,
        timers: (&mut tokio::time::Interval, tokio::time::Instant),
    ) {
        Box::pin(self.assign_group(vec![assign], to_master, client, timers)).await;
    }

    /// A burst of assignments (M5.1b): each prepared up to its journal record, their records
    /// written as one group ([`Journal::write_many`]), then each started (or failed, or
    /// rejected) in order. No `Started` goes before its record is on disk.
    ///
    /// [`Journal::write_many`]: crate::journal::Journal::write_many
    pub(super) async fn assign_group(
        &mut self,
        assigns: Vec<pb::AssignTask>,
        to_master: &ToMaster,
        client: &mut MasterClient<Channel>,
        timers: (&mut tokio::time::Interval, tokio::time::Instant),
    ) {
        let (heartbeat, opened) = timers;
        let mut ready = Vec::new();
        let mut held = Held::default();
        for assign in assigns {
            // Its inputs fetched from the master first: those before it don't wait on the
            // network, they start now.
            if assign.inputs_external && !ready.is_empty() {
                Box::pin(self.start_group(std::mem::take(&mut ready), to_master, opened)).await;
                // Started now, on disk first (M5.2d): not held up by the fetch. The session's
                // timers go on meanwhile (B325).
                let timers = (&mut *heartbeat, opened);
                Box::pin(self.settle_starts(to_master, client, timers)).await;
                held = Held::default();
            }
            // Cut off (a fetch reaching the cutoff, or the alive tick) or past the lease: the
            // session ends, nothing more of the burst is prepared or started. Nor once the master
            // may have counted this worker lost (Codex's second review of DN14): what came is
            // left unstarted, so the master takes it back (B240).
            if self.cut_off || self.gone_silent(opened) || self.may_be_counted_lost() {
                break;
            }
            // No free slot: it waits for one, nothing of it written yet (decision 509).
            if self.queues(&assign, &held) {
                // A moved cleanup ahead of the waiting tasks, behind the cleanups waiting
                // already (decision 246): it takes the next free slot.
                let at = if assign.cleanup_only.is_some() {
                    self.queue
                        .iter()
                        .take_while(|q| q.assign.cleanup_only.is_some())
                        .count()
                } else {
                    self.queue.len()
                };
                self.queue.insert(
                    at,
                    Queued {
                        assign,
                        sequence: None,
                        since: tokio::time::Instant::now(),
                    },
                );
                self.set_queue_gauge();
                continue;
            }
            let prepared = self
                .prepare(assign, to_master, client, (&mut *heartbeat, opened), &held)
                .await;
            if let Some(prepared) = prepared {
                held.add(&prepared);
                ready.push(prepared);
            }
        }
        Box::pin(self.start_group(ready, to_master, opened)).await;
    }

    /// Prepared assignments' `running` records handed to the journal writer (M5.2d), which
    /// writes them together; each is started once its record is on disk
    /// ([`Self::journaled`]). One refused here goes on at once; a cleanup's kept assignment is
    /// written first, here.
    pub(super) async fn start_group(
        &mut self,
        ready: Vec<Prepared>,
        to_master: &ToMaster,
        opened: tokio::time::Instant,
    ) {
        for prepared in ready {
            if matches!(prepared.planned, Err(NotRun::Rejected { .. })) {
                Box::pin(self.after_journal(prepared, Ok(()), to_master, CodeNoted::NotYet)).await;
                continue;
            }
            #[cfg(test)]
            if !self.journal_stall.0.is_zero() {
                tokio::time::sleep(self.journal_stall.0).await;
                self.journal_stall
                    .1
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            if let Err(error) = self.keep_for_cleanup(&prepared).await {
                let why = Some(self.disk_not_writable(&error));
                Box::pin(self.after_journal(prepared, Err(why), to_master, CodeNoted::NotYet))
                    .await;
                continue;
            }
            let id = prepared.spec.attempt_id.clone();
            // Its code noted now, as prepared: a watcher's tick before the record is on disk
            // must neither collect it nor take a newer hash for it (Codex's review of M5.2d).
            self.remember_code(&prepared.assign, &prepared.spec);
            self.starting.insert(
                id.clone(),
                Starting {
                    sequence: None,
                    wait_step: assigned_a_wait_step(&prepared.assign),
                    stop: None,
                    expired: false,
                },
            );
            self.writer().submit(
                &id,
                crate::journal_writer::Op::Write(Box::new(JournalRecord::Running(None))),
                Journaled::Start(Box::new(PendingStart { prepared, opened })),
            );
        }
    }

    /// Waits for the journal writer, then handles what it reported (and anything else done
    /// meanwhile, in order): starts handed to it are launched before the loop is held up. The
    /// session's timers go on meanwhile, as during a fetch
    /// ([`Self::fetch_with_timers`]): heartbeats sent, triggers stopped at their cutoff, and the
    /// wait given up once the lease has run out (B325: a slow disk under load sent nothing but
    /// the registration for 10 s). Given up, what the writer reports later is handled in the
    /// loop, where a start past the lease is refused ([`Self::start_journaled`]).
    pub(super) async fn settle_starts(
        &mut self,
        to_master: &ToMaster,
        client: &mut MasterClient<Channel>,
        (heartbeat, opened): (&mut tokio::time::Interval, tokio::time::Instant),
    ) {
        if let Some(flushed) = self
            .writer
            .as_ref()
            .map(crate::journal_writer::Writer::flushed)
        {
            tokio::pin!(flushed);
            loop {
                self.publish_deadline();
                let give_up_at = earliest(self.cut_off_at(), self.silent_at(opened));
                let triggers_at = self.triggers_cut_off_at();
                tokio::select! {
                    () = &mut flushed => break,
                    () = at(triggers_at) => self.stop_triggers_cut_off(),
                    _ = heartbeat.tick() => self.send_beat(to_master),
                    () = at(give_up_at) => {
                        // Given up: what finished meanwhile is left to the loop, which ends the
                        // session now. Handled here, an end's own journal write would wait on
                        // the same stalled writer, untimed (Codex's review of B325).
                        if self.silent_too_long(opened) {
                            return;
                        }
                    }
                }
            }
        }
        while let Ok(done) = self.done_rx.try_recv() {
            Box::pin(self.on_done(done, Some((to_master, &mut *client)))).await;
        }
    }

    /// Why an assignment is refused when its journal record can't be written.
    pub(super) fn disk_not_writable(&self, error: &std::io::Error) -> (pb::RejectReason, String) {
        let detail = format!(
            "can't write the journal in `{}`: {error}; check the worker's data directory",
            self.journal.dir().display()
        );
        (pb::RejectReason::DiskNotWritable, detail)
    }

    /// An assignment's `running` record handled by the writer: started as before (the lease
    /// checked, decision 281), refused, or, cancelled meanwhile, ended without its process.
    /// One the session gave up meanwhile ([`Self::abandon_starts`]) is gone already.
    pub(super) async fn start_journaled(
        &mut self,
        pending: PendingStart,
        result: std::io::Result<()>,
        to_master: Option<&ToMaster>,
    ) {
        let PendingStart { prepared, opened } = pending;
        let id = prepared.spec.attempt_id.clone();
        let Some(starting) = self.starting.remove(&id) else {
            return;
        };
        let Some(to_master) = to_master else {
            // Not in a session (abandoned with it, so not expected): not started.
            self.drop_code(&id);
            self.forget(&id).await;
            return;
        };
        let outcome = match result {
            Err(error) => Err(Some(self.disk_not_writable(&error))),
            // Cut off or past the lease while journaling: not started (decision 281; Grok's
            // review of M5.1b: the cutoff too, not only the lease). Nor once the master may have
            // counted this worker lost (its master-time deadline, any task: the simulator with a
            // queue, M5.2e), which ends the attempt `lost`.
            Ok(())
                if self.cut_off
                    || self.gone_silent(opened)
                    || self.may_be_counted_lost()
                    || starting.expired =>
            {
                tracing::warn!(
                    attempt_id = id.as_str(),
                    "the lease ran out while the attempt was journaled; not started"
                );
                self.forget(&id).await;
                Err(None)
            }
            Ok(()) => Ok(()),
        };
        // No start deadline: the master takes an assignment back only once this worker's
        // messages show it never started it (B240), so however late it came, it is still this
        // worker's to start.
        match (outcome, starting.stop) {
            (Ok(()), Some(reason)) if !has_cleanup(&prepared) => {
                self.stopped_while_journaled(prepared, reason, to_master);
            }
            (Ok(()), Some(reason)) => {
                // A cleanup's attempt goes the usual way, stopped at once (a moved cleanup isn't:
                // a cancel doesn't stop a per-task cleanup, decision 219).
                Box::pin(self.after_journal(prepared, Ok(()), to_master, CodeNoted::Already)).await;
                if let Some(stop) = self.running.get(&id) {
                    let _ = stop.send(reason);
                }
            }
            // Refused, or not cancelled: as before.
            (outcome, _) => {
                if outcome.is_err() {
                    self.drop_code(&id);
                }
                Box::pin(self.after_journal(prepared, outcome, to_master, CodeNoted::Already))
                    .await;
            }
        }
        if let Some(sequence) = starting.sequence {
            to_master.release(sequence);
        }
    }

    /// A start that won't happen: the code noted for it is released (and collected if unused).
    pub(super) fn drop_code(&mut self, attempt_id: &WorkId) {
        if self.release_code(attempt_id.as_str()).is_some() {
            self.collect_code();
        }
    }

    /// An assignment cancelled while its record was written: `Started`, then ended as a stop
    /// before its process started, never launched.
    pub(super) fn stopped_while_journaled(
        &mut self,
        prepared: Prepared,
        reason: StopReason,
        to_master: &ToMaster,
    ) {
        let Prepared { spec, received, .. } = prepared;
        let started = self.started(&spec.attempt_id, pb::StartMethod::Spawn);
        let _ = to_master.send(wrap(worker_message::Message::Started(started)));
        self.metrics
            .assign_to_started
            .observe(received.elapsed().as_secs_f64());
        let ended = stopped_before_start(&spec, reason, Duration::ZERO);
        let _ = self.done_tx.send(Done::Attempt(ended));
    }

    /// The session ended with starts still being journaled: none is started (its `Started`
    /// would go to a master that never assigned it on this stream); their records, once
    /// written, are removed. The master takes them back as it does any assignment never
    /// started.
    pub(super) async fn abandon_starts(&mut self) {
        if self.starting.is_empty() {
            return;
        }
        self.flush_journal().await;
        for id in std::mem::take(&mut self.starting).into_keys() {
            tracing::warn!(
                attempt_id = id.as_str(),
                "the session ended while the attempt was journaled; not started"
            );
            self.drop_code(&id);
            self.forget(&id).await;
        }
        self.set_slot_gauges();
    }

    /// An assignment checked and planned, up to its journal record; `None` when it was
    /// refused (its `Rejected` sent) or ignored. `held`: the group's assignments before it,
    /// whose slots are taken though not yet started.
    pub(super) async fn prepare(
        &mut self,
        assign: pb::AssignTask,
        to_master: &ToMaster,
        client: &mut MasterClient<Channel>,
        timers: (&mut tokio::time::Interval, tokio::time::Instant),
        held: &Held,
    ) -> Option<Prepared> {
        let received = std::time::Instant::now();
        let reject = |reason: pb::RejectReason, detail: String| {
            wrap(worker_message::Message::Rejected(pb::Rejected {
                attempt_id: assign.attempt_id.clone(),
                reason: reason.into(),
                detail,
                service_readies: 0,
            }))
        };
        // The rest is cleaned under the attempt's own ID, the moved cleanup comes under its
        // hold's (decision 535): the same attempt either way.
        if assign.cleanup_only.is_some()
            && self.cleaning_rest(
                schedr_model::hold::HoldId::parse(&assign.attempt_id)
                    .attempt()
                    .as_str(),
            )
        {
            // Its whole cleanup, given here while this worker cleans the handles the master
            // didn't have (B169): refused, it goes elsewhere or comes back after.
            let detail = "cleaning the rest of this attempt's handles".to_owned();
            let _ = to_master.send(reject(pb::RejectReason::NoFreeSlot, detail));
            return None;
        }
        let id = assign.attempt_id.as_str();
        if self.running.contains_key(id)
            || self.unacked.contains_key(id)
            || self.starting.contains_key(id)
            || held.ids.contains(id)
            || self
                .queue
                .iter()
                .any(|q| q.assign.attempt_id == assign.attempt_id)
        {
            // Already started here: its journal entry must not be replaced.
            tracing::warn!(
                attempt_id = assign.attempt_id.as_str(),
                "assignment of an attempt this worker already has; ignored"
            );
            return None;
        }
        if let Some((reason, detail)) = self.cannot_take_held(Slot::of(&assign), held) {
            let _ = to_master.send(reject(reason, detail.to_owned()));
            return None;
        }
        let external = self
            .external_inputs(&assign, to_master, client, timers)
            .await?;
        let mut spec = match AttemptSpec::from_assign(&assign, external.as_deref()) {
            Ok(spec) => spec,
            Err(error) => {
                let _ = to_master.send(reject(
                    pb::RejectReason::InvalidSpecification,
                    error.to_string(),
                ));
                return None;
            }
        };
        if let Some(detail) = self.code_mismatch(&assign) {
            let _ = to_master.send(reject(pb::RejectReason::CodeMismatch, detail));
            return None;
        }
        // Its extension's service not ready here (decision 518): waited for as code on its way
        // is (DN29), no try used.
        if let TaskKind::Extension { name, version, .. } = &spec.task.kind
            && let Some((why, readies)) = self.executor.service_not_ready(name, version)
        {
            let detail = refusal_detail(name, &why);
            let mut refusal = reject(pb::RejectReason::ExtensionNotReady, detail);
            if let Some(worker_message::Message::Rejected(rejected)) = refusal.message.as_mut() {
                rejected.service_readies = readies;
            }
            let _ = to_master.send(refusal);
            return None;
        }
        // The same for a service its Python code calls (decision 536): ready at none of the
        // versions it may call.
        if let Some((name, (why, readies))) = self.services_not_ready(&spec.task) {
            let detail = refusal_detail(&name, &why);
            let mut refusal = reject(pb::RejectReason::ExtensionNotReady, detail);
            if let Some(worker_message::Message::Rejected(rejected)) = refusal.message.as_mut() {
                rejected.service_readies = readies;
            }
            let _ = to_master.send(refusal);
            return None;
        }
        // Planned with stand-ins for its secrets (fetched once it is started, so a slow
        // storage never holds up the agent): whether it runs here doesn't depend on them.
        spec.stand_in_secrets();
        let planned = self.plan(&mut spec, &assign);
        Some(Prepared {
            assign,
            spec,
            planned,
            external,
            received,
        })
    }

    /// An assignment whose journal record is on disk (or failed, `journaled`): started,
    /// failed before it could start, or rejected, in the group's order.
    pub(super) async fn after_journal(
        &mut self,
        prepared: Prepared,
        journaled: Result<(), Option<(pb::RejectReason, String)>>,
        to_master: &ToMaster,
        code: CodeNoted,
    ) {
        let Prepared {
            assign,
            mut spec,
            planned,
            received,
            ..
        } = prepared;
        let reject = |reason: pb::RejectReason, detail: String| {
            wrap(worker_message::Message::Rejected(pb::Rejected {
                attempt_id: assign.attempt_id.clone(),
                reason: reason.into(),
                detail,
                service_readies: 0,
            }))
        };
        if let Err(why) = journaled {
            if let Some((reason, detail)) = why {
                let _ = to_master.send(reject(reason, detail));
            }
            return;
        }
        if code == CodeNoted::NotYet {
            self.remember_code(&assign, &spec);
        }
        self.note_cleanup(&mut spec, &assign);
        spec.report_sink = Some(self.report_sink(&spec.attempt_id, &spec.task));
        spec.api = Some(ApiCaller::of_attempt(&spec.attempt_id, self.api_send()));
        self.ask_for(&mut spec);
        if let Some(only) = &assign.cleanup_only
            && !matches!(planned, Err(NotRun::Rejected { .. }))
        {
            match moved_handles(only) {
                Ok(handles) => {
                    self.moved_cleanup(spec, handles, to_master, received).await;
                }
                // Run without them, it could report success and leave them behind.
                Err(error) => {
                    self.release_code(spec.attempt_id.as_str());
                    self.forget(&spec.attempt_id).await;
                    let detail = format!("a handle that doesn't read: {error}");
                    let _ = to_master.send(reject(pb::RejectReason::InvalidSpecification, detail));
                }
            }
            return;
        }
        self.start_planned(spec, planned, to_master, received);
    }

    /// A `Started` for `attempt_id` started now by `method`, with the start in master time as
    /// this session estimates it (M5.1m).
    pub(super) fn started(&self, attempt_id: &WorkId, method: pb::StartMethod) -> pb::Started {
        let estimate = self.master_time.estimate(Local::now());
        pb::Started {
            attempt_id: attempt_id.as_str().to_owned(),
            start_method: method.into(),
            started_master_ms: estimate.map(|(_, ms)| ms),
            started_timeline: estimate.map_or(0, |(timeline, _)| timeline),
        }
    }

    /// An assignment journaled: started (`Started`, then launched), failed before it could
    /// start, or rejected, as `planned` says.
    pub(super) fn start_planned(
        &mut self,
        mut spec: AttemptSpec,
        planned: Result<Plan, NotRun>,
        to_master: &ToMaster,
        received: std::time::Instant,
    ) {
        let started = wrap(worker_message::Message::Started(
            self.started(&spec.attempt_id, pb::StartMethod::Spawn),
        ));
        match planned {
            Err(NotRun::Rejected { reason, detail }) => {
                self.release_code(spec.attempt_id.as_str());
                let _ = to_master.send(wrap(worker_message::Message::Rejected(pb::Rejected {
                    attempt_id: spec.attempt_id.to_string(),
                    reason: reason.into(),
                    detail,
                    service_readies: 0,
                })));
            }
            Err(NotRun::Failed { kind, message }) => {
                let _ = to_master.send(started);
                self.metrics
                    .assign_to_started
                    .observe(received.elapsed().as_secs_f64());
                let failed = failed_before_start(&spec.attempt_id, &kind, &message);
                let _ = self.done_tx.send(Done::Attempt(failed));
            }
            Ok(plan) => {
                let (stop, stopped) = Stops::new();
                self.running.insert(spec.attempt_id.clone(), stop);
                self.note_wait_step(&spec);
                self.set_gate(&mut spec);
                let _ = to_master.send(started);
                self.metrics
                    .assign_to_started
                    .observe(received.elapsed().as_secs_f64());
                // At once, not at the next alive tick: a burst of starts shows as it happens.
                self.set_slot_gauges();
                self.launch(spec, plan, stopped);
            }
        }
    }

    /// A task's result made ready to keep and send: fitted to the master's limit, counted, its
    /// code hash named and its copy of the code let go.
    pub(super) fn result_ready(&mut self, mut finished: pb::Finished) -> pb::Finished {
        fit_result(&mut finished, self.master_limit);
        let status = attempt_status_from_proto(finished.status)
            .map_or_else(|_| "unknown".to_owned(), |s| s.to_string());
        self.metrics.attempt_ended(&status);
        if let Some(hash) = self.release_code(&finished.attempt_id) {
            with_code_hash(&mut finished, hash);
            self.collect_code();
        }
        finished
    }

    /// A result in the journal: the attempt is done here, and the result goes to the master.
    pub(super) fn result_recorded(&mut self, finished: pb::Finished, to_master: Option<&ToMaster>) {
        let id = WorkId::new(finished.attempt_id.as_str());
        self.ended_running(&id);
        self.cleaning.remove(&id);
        self.cleanup_room.remove(&id);
        self.stopped.remove(&id);
        self.gates.remove(&id);
        self.unacked.insert(id, finished.clone());
        // Now in `unacked`: the journal's gauge counts it again.
        self.set_slot_gauges();
        if let Some(to_master) = to_master {
            let _ = to_master.send(wrap(worker_message::Message::Finished(finished)));
        }
    }

    /// A started process's identity for its journal record (so a restart can stop it); a
    /// forked one's `Started` sent again with its method (the master keeps the first start
    /// time).
    pub(super) fn spawned_record(
        &mut self,
        attempt_id: &WorkId,
        identity: ProcessIdentity,
        forked: bool,
    ) -> (JournalRecord, bool) {
        // `Started` went before the process existed, as `spawn`; a repeat sets the method, sent
        // once the identity is on disk (`resend_forked`).
        let ended = self.cleaning.get(attempt_id).cloned();
        let repeat = forked && ended.is_none();
        if repeat {
            self.forked.insert(attempt_id.to_owned());
        }
        let record = match ended {
            Some(ended) => JournalRecord::Cleaning(ended, Some(identity)),
            None => JournalRecord::Running(Some(identity)),
        };
        (record, repeat)
    }

    /// Started processes' identities, the first and those waiting behind it, kept in the
    /// journal as one group (M5.1b); the first other news after them is handled next.
    pub(super) async fn spawned_group(
        &mut self,
        first: (WorkId, JournalRecord, bool),
        link: Option<(&ToMaster, &mut MasterClient<Channel>)>,
    ) {
        let mut records = vec![first];
        let mut next = None;
        while records.len() < self.settings.setup.timeouts.starts_per_journal_group {
            match self.done_rx.try_recv() {
                Ok(Done::Spawned {
                    attempt_id,
                    identity,
                    forked,
                }) => {
                    let (record, repeat) = self.spawned_record(&attempt_id, identity, forked);
                    records.push((attempt_id, record, repeat));
                }
                Ok(other) => {
                    next = Some(other);
                    break;
                }
                Err(_) => break,
            }
        }
        self.keep_processes(records);
        if let Some(next) = next {
            Box::pin(self.on_done(next, link)).await;
        }
    }

    /// Started processes' identities handed to the journal writer (M5.2d; written together,
    /// M5.1b); a forked one's `Started` is repeated with its method once its identity is on
    /// disk ([`Self::journaled`]).
    pub(super) fn keep_processes(&mut self, records: Vec<(WorkId, JournalRecord, bool)>) {
        for (attempt_id, record, repeat) in records {
            self.writer().submit(
                &attempt_id,
                crate::journal_writer::Op::Write(Box::new(record)),
                Journaled::Process { repeat },
            );
        }
    }

    /// Hands a result to the journal writer (M5.2d): it goes to the master once on disk
    /// ([`Self::journaled`]), as before, but the loop doesn't wait for the disk meanwhile.
    pub(super) fn record_result(&mut self, finished: pb::Finished) {
        let record = JournalRecord::Finished(finished.clone());
        let id = WorkId::new(finished.attempt_id.as_str());
        self.writer().submit(
            &id,
            crate::journal_writer::Op::Write(Box::new(record)),
            Journaled::Finished(Box::new(finished)),
        );
    }

    /// A task's API call: given its ID (and a key, if it has none), sent on to the master and
    /// kept until answered; refused here when over the master's limit (M4.11h).
    pub(super) fn api_call(
        &mut self,
        mut call: pb::ApiCall,
        answer: oneshot::Sender<pb::ApiAnswer>,
        to_master: Option<&ToMaster>,
    ) {
        // Its task gone or out of time: not sent (Grok's review), the call left to its key.
        if answer.is_closed() {
            return;
        }
        self.api_call_id = self.api_call_id.wrapping_add(1);
        call.request_id = self.api_call_id;
        // Over the master's limit, it would end the stream, the other calls with it.
        let size = prost::Message::encoded_len(&call);
        if size > self.master_limit.saturating_sub(1024) {
            let error = format!(
                "the request is {size} bytes, over the {} the master takes ([grpc] \
                 max_message_size)",
                self.master_limit
            );
            let _ = answer.send(pb::ApiAnswer {
                request_id: call.request_id,
                status: 413,
                body_json: serde_json::to_vec(&serde_json::json!({ "error": error }))
                    .unwrap_or_default(),
            });
            return;
        }
        if let Some(to_master) = to_master {
            let _ = to_master.send(wrap(worker_message::Message::ApiCall(call.clone())));
        }
        // Calls given up (their task gone, or out of time) aren't kept.
        self.api_calls.retain(|_, (_, answer)| !answer.is_closed());
        self.api_calls.insert(call.request_id, (call, answer));
    }

    /// A task with `cleanup_anywhere`: each try of its cleanup asks the master through this
    /// loop before it runs (B255, decision 504).
    pub(super) fn ask_for(&self, spec: &mut AttemptSpec) {
        if !spec.task.cleanup.as_ref().is_some_and(|c| c.anywhere) {
            return;
        }
        let done = self.done_tx.clone();
        spec.cleanup_ask = Some(crate::barrier::CleanupAsk {
            ask: Arc::new(move |attempt_id, rest| {
                let (answer, answered) = oneshot::channel();
                let _ = done.send(Done::CleanupAsk {
                    attempt_id,
                    rest,
                    answer,
                });
                answered
            }),
            wait: self.barrier_wait.subscribe(),
        });
    }

    /// Where a task's API calls go: through the agent's loop, on to the master (M4.11h).
    /// (See [`first_api_call_id`] for their IDs.)
    ///
    /// [`first_api_call_id`]: super::first_api_call_id
    pub(super) fn api_send(&self) -> crate::api::ApiSend {
        let done = self.done_tx.clone();
        Arc::new(move |call| {
            let (answer, answered) = oneshot::channel();
            let _ = done.send(Done::ApiCall { call, answer });
            answered
        })
    }

    /// Where an attempt's reports go: the loop, then the master (decision 513).
    pub(super) fn report_sink(
        &self,
        attempt_id: &WorkId,
        task: &schedr_model::Task,
    ) -> crate::reports::ReportSink {
        let done = self.done_tx.clone();
        let attempt_id = attempt_id.to_owned();
        let of = match &task.kind {
            schedr_model::TaskKind::Extension { name, version, .. } => {
                (name.clone(), version.clone())
            }
            _ => (String::new(), String::new()),
        };
        crate::reports::ReportSink(Arc::new(move |report| {
            let _ = done.send(Done::Report {
                attempt_id: attempt_id.clone(),
                of: of.clone(),
                report: report.clone(),
            });
        }))
    }

    /// A task with a cleanup: its handles go to the journal, a drain leaves room for one try,
    /// and a timeout too long for the grace period is warned of, once per task (decision 250).
    pub(super) fn note_cleanup(&mut self, spec: &mut AttemptSpec, assign: &pb::AssignTask) {
        let Some(cleanup) = &spec.task.cleanup else {
            return;
        };
        spec.journal = Some(self.journal.clone());
        let done = self.done_tx.clone();
        let attempt_id = spec.attempt_id.clone();
        spec.handle_sink = Some(HandleSink(Arc::new(move |position, handle| {
            let _ = done.send(Done::Handle {
                attempt_id: attempt_id.clone(),
                position,
                handle: handle.clone(),
            });
        })));
        let room = cleanup
            .timeout_ms
            .map_or(self.settings.setup.timeouts.cleanup, Duration::from_millis);
        self.cleanup_room.insert(spec.attempt_id.clone(), room);
        let drain = self.settings.drain;
        let dag = assign.run.as_ref().map_or("", |run| run.dag_id.as_str());
        // The default is said once, at the worker's start: here, what the task itself asks for.
        if cleanup.timeout_ms.is_some()
            && !drain.cleanup_fits(room)
            && self
                .warned_room
                .insert((dag.to_owned(), assign.task_id.clone()))
        {
            tracing::warn!(
                dag,
                task = assign.task_id.as_str(),
                cleanup_timeout = ?room,
                grace = ?drain.grace,
                "the task's `cleanup_timeout` doesn't fit in `termination_grace_period`: whatever \
                 ends the worker at the end of a drain (a pod's kill, a service manager) would \
                 lose its cleanup"
            );
        }
    }

    /// Runs a started attempt in the background; what happens is reported on `done_tx`.
    pub(super) fn launch(&self, spec: AttemptSpec, plan: Plan, stopped: Stops) {
        let executor = self.executor.clone();
        let done = self.done_tx.clone();
        let on_spawn = self.done_tx.clone();
        let attempt_id = spec.attempt_id.clone();
        let spawned: Spawned = Arc::new(move |identity, forked| {
            let _ = on_spawn.send(Done::Spawned {
                attempt_id: attempt_id.clone(),
                identity,
                forked,
            });
        });
        let on_end = self.done_tx.clone();
        let ended: TaskEnded = Box::new(move |finished| {
            let _ = on_end.send(Done::TaskEnded(finished));
        });
        tokio::spawn(async move {
            let finished = executor.run(spec, plan, stopped, spawned, ended).await;
            let _ = done.send(Done::Attempt(finished));
        });
    }

    /// Why this worker takes no new attempt now, if it doesn't: draining, or no free slot.
    pub(super) fn cannot_take(&self, slot: Slot) -> Option<(pb::RejectReason, &'static str)> {
        self.cannot_take_held(slot, &Held::default())
    }

    /// Why `task` can't start here for a service it calls (`extension `<name>`: why`, what the
    /// master reads a refusal's service from); none when each can answer it.
    pub(super) fn services_refusal(&self, task: &schedr_model::Task) -> Option<String> {
        self.services_not_ready(task)
            .map(|(name, (why, _))| refusal_detail(&name, &why))
    }

    /// The first service `task` calls that can't answer it here now, and why.
    pub(super) fn services_not_ready(
        &self,
        task: &schedr_model::Task,
    ) -> Option<(String, (String, u64))> {
        task.settings.services.iter().find_map(|service| {
            self.executor
                .callers_not_ready(&service.name, &service.versions)
                .map(|why| (service.name.clone(), why))
        })
    }

    /// As [`Self::cannot_take`], with `held`'s slots taken too (a group's assignments not yet
    /// started, M5.1b).
    pub(super) fn cannot_take_held(
        &self,
        slot: Slot,
        held: &Held,
    ) -> Option<(pb::RejectReason, &'static str)> {
        if self.drain.is_some() {
            Some((pb::RejectReason::Draining, "the worker is draining"))
        } else if slot == Slot::Watcher && self.free_watcher_slots() <= held.wait_steps {
            Some((pb::RejectReason::NoFreeSlot, "no free watcher slot"))
        } else if slot == Slot::Task && self.free_slots() <= held.tasks {
            Some((pb::RejectReason::NoFreeSlot, "no free slot"))
        } else {
            None
        }
    }

    /// Plans an attempt here; a DAG file missing from the code the master expects fails it
    /// (the file is gone) instead of rejecting it as "code not there yet".
    pub(super) fn plan(
        &self,
        spec: &mut AttemptSpec,
        assign: &pb::AssignTask,
    ) -> Result<Plan, NotRun> {
        spec.default_timeout(assign, &self.settings.setup.timeouts);
        // The copy of the code the root's reported hash is of (decision 102); the configured
        // path until the root's first scan.
        let code = self
            .watchers
            .get(&spec.dag_root)
            .and_then(RootWatcher::code_dir);
        spec.code_dir = code.map(Path::to_path_buf);
        spec.root_copies = self
            .watchers
            .iter()
            .filter(|(name, _)| {
                **name != spec.dag_root && !self.settings.setup.script_roots.contains_key(*name)
            })
            .filter_map(|(name, watcher)| Some((name.clone(), watcher.code_dir()?.to_path_buf())))
            .collect();
        // A script task's script root: its copy at the hash folded into the task's (301).
        if let TaskKind::Script { job, .. } = &spec.task.kind {
            let root = job.split_once(':').map_or(job.as_str(), |(root, _)| root);
            spec.script_dir = self
                .watchers
                .get(root)
                .filter(|_| self.settings.setup.script_roots.contains_key(root))
                .and_then(RootWatcher::code_dir)
                .map(Path::to_path_buf);
        }
        // A moved cleanup runs only the cleanup: what the task itself needed doesn't matter here.
        let mut moved = None;
        if assign.cleanup_only.is_some() {
            let mut cleanup = spec.clone();
            use_cleanup_script(&mut cleanup.task);
            moved = Some(cleanup);
        }
        let planning = moved.as_ref().unwrap_or(spec);
        let planned = match code {
            Some(dir) => plan_at(planning, &self.settings.setup, dir),
            None => plan(planning, &self.settings.setup),
        };
        match planned {
            Err(NotRun::Rejected {
                reason: pb::RejectReason::DagFileMissing | pb::RejectReason::ScriptReferenceNotFound,
                detail,
            }) if self.has_expected_code(assign) => Err(NotRun::Failed {
                kind: DAG_FILE_MISSING.to_owned(),
                message: format!("{detail}, in the newest code of its root: the file is gone"),
            }),
            planned => planned,
        }
    }

    pub(super) fn free_slots(&self) -> u32 {
        if self.drain.is_some() {
            return 0;
        }
        self.settings
            .slots
            .saturating_sub(u32::try_from(self.tasks_running()).unwrap_or(u32::MAX))
    }

    pub(super) fn note_wait_step(&mut self, spec: &AttemptSpec) {
        if let schedr_model::TaskKind::Sensor { mode, .. } = spec.task.kind {
            self.wait_steps.insert(
                spec.attempt_id.clone(),
                mode == schedr_model::SensorMode::Poke,
            );
        }
    }

    pub(super) fn ended_running(&mut self, attempt_id: &WorkId) {
        self.running.remove(attempt_id);
        self.wait_steps.remove(attempt_id);
        self.set_slot_gauges();
    }

    /// The attempts running on task slots.
    pub(super) fn tasks_running(&self) -> usize {
        let starting = self.starting.values().filter(|s| !s.wait_step).count();
        self.running
            .len()
            .saturating_sub(self.wait_steps.len())
            .saturating_add(starting)
    }
}
