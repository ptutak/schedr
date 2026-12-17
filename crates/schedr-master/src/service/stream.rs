//! A worker's stream: opened, replaced, served and read; what is delivered on it, stamped with
//! the master's clock; the heartbeats' acknowledgements.

use super::{
    Arc, Arrivals, CoreError, Duration, HoldId, Hub, MasterCore, Next, Outgoing, Queued,
    QueuedResult, ReceiverStream, Response, Session, Sessions, Status, Streaming, Timestamp,
    TriggerMessage, TurnEnd, fill_turn, master_message, mpsc, oneshot, pb, watch, worker_message,
};
use crate::core::said::{RoundMessage, WorkerSaid};
use schedr_model::{TriggerInstanceId, WorkerId};

/// Why a worker's stream ends when this master stops.
pub(super) const STOPPING: &str = "this master is stopping: connect again";

impl Hub {
    /// The refusal of a stream while this master doesn't lead, naming the master that holds
    /// the lease and until when, for whoever reads the worker's log (decision 452); as before
    /// when the database doesn't say within [`LEADER_LOOKUP`].
    pub(super) async fn not_leading(&self) -> Status {
        let held = tokio::time::timeout(LEADER_LOOKUP, self.db.lease_held()).await;
        let message = match held {
            Ok(Ok(Some((holder, until)))) => {
                format!("{NOT_LEADING}; the lease is held by `{holder}` until {until}")
            }
            Ok(Ok(None)) => format!("{NOT_LEADING}; no master holds the lease now"),
            Ok(Err(_)) | Err(_) => NOT_LEADING.to_owned(),
        };
        Status::unavailable(message)
    }
}

/// The longest a refusal waits to name the leader.
pub(super) const LEADER_LOOKUP: Duration = Duration::from_secs(1);

/// Why a stream opened while this master doesn't lead is refused.
pub(super) const NOT_LEADING: &str = "this master isn't leading (its database lease isn't renewed, or another \
     master took it over): connect again";

/// The master's clock to stamp on a message (B225): this process's timeline, master time
/// and the wall clock now, the latest heartbeat heard on the worker's stream, and the lease
/// epoch it leads with (decision 444).
pub(super) fn stamp_of(
    (wall, steady): (fn() -> Timestamp, crate::clock::Steady),
    heard: u64,
    epoch: i64,
) -> pb::MasterClock {
    let wall = wall();
    pb::MasterClock {
        timeline: crate::clock::timeline(),
        master_ms: steady(wall).as_millisecond(),
        heard_sequence: heard,
        wall_ms: wall.as_millisecond(),
        lease_epoch: epoch,
        // Its number, set as it is queued on its stream (B240).
        sequence: 0,
    }
}

/// Answers a worker's heartbeats as they arrive, before they wait for the lock: a busy master
/// isn't a lost one. Not while paused: another master may be leading, and may count the worker
/// lost. The session is held weakly, for this reader not to keep its stream open.
pub(super) struct HeartbeatAcks {
    /// Its stream's session: its numbering (B240) and its heartbeats heard (B225).
    pub(super) session: std::sync::Weak<Session>,
    /// The stream's ID, for [`Arrivals::read`].
    pub(super) stream_id: u64,
    pub(super) leading: watch::Receiver<bool>,
    /// The master's wall clock and master time, for the stamp.
    pub(super) clocks: (fn() -> Timestamp, crate::clock::Steady),
    /// The lease epoch on the stamp.
    pub(super) epoch: i64,
    /// The workers' sessions: answered only while this is its worker's current one (decision
    /// 443).
    pub(super) sessions: Sessions,
    /// The workers' queue head ages, shared by every stream (decision 509), and whether this
    /// worker has a queue: one without counts no age (it would always say 0, busy or not).
    pub(super) slow_equals: (Arc<crate::slow_equals::SlowEquals>, bool),
}

impl HeartbeatAcks {
    /// The message numbered `sequence` arrived: noted (the latest's number goes on the
    /// master's next stamps, B225), and a heartbeat (`Some`: its queue's head age, free slots) answered
    /// with it on the answer's stamp, and the cluster's slow-equals (decision 509).
    pub(super) fn heard(&self, sequence: u64, heartbeat: Option<(Duration, u32)>) {
        let Some(session) = self.session.upgrade() else {
            return;
        };
        session.hear(sequence);
        let heard = session.heard();
        if let Some((head_age, free_slots)) = heartbeat
            && *self.leading.borrow()
            && self.sessions.is_current(&session)
        {
            let (slow_equals, has_queue) = &self.slow_equals;
            let slow = slow_equals.heard(
                session.worker_id(),
                crate::slow_equals::Beat {
                    session: session.id(),
                    head_age: has_queue.then_some(head_age),
                    free_slots,
                },
                tokio::time::Instant::now(),
                |id, on| self.sessions.current(id).is_some_and(|s| s.id() == on),
            );
            let ack = pb::MasterMessage {
                message: Some(master_message::Message::HeartbeatAck(pb::HeartbeatAck {
                    slow_equals_ms: u64::try_from(slow.as_millis()).unwrap_or(u64::MAX),
                })),
                clock: Some(stamp_of(self.clocks, heard, self.epoch)),
            };
            // Full, the worker isn't reading: the next heartbeat tries again.
            let _ = session.send(ack);
        }
    }

    /// Whether its session is still its worker's current one.
    pub(super) fn is_current(&self) -> bool {
        self.session
            .upgrade()
            .is_some_and(|session| self.sessions.is_current(&session))
    }

    /// Master time now (a message's arrival).
    pub(super) fn steady_now(&self) -> Timestamp {
        (self.clocks.1)((self.clocks.0)())
    }
}

/// Reads a worker's stream until it ends: records when each message arrived and queues it
/// for handling.
pub(super) async fn read_stream(
    worker_id: WorkerId,
    mut inbound: Streaming<pb::WorkerMessage>,
    arrivals: Arrivals,
    queue: mpsc::UnboundedSender<WorkerSaid>,
    acks: HeartbeatAcks,
) {
    loop {
        match inbound.message().await {
            Ok(Some(message)) => {
                // Superseded by a newer registration (replaced, or taken out of the hub and
                // registered again): what it still brings is no sign of life and starts
                // nothing (agy's second review of M5.3g).
                // Not current any more (replaced, stuck or taken out): it records nothing, under
                // the sessions' word first and Arrivals' lock then (agy's review of M5.3i).
                if !acks.is_current()
                    || !arrivals.arrived_on(&worker_id, acks.stream_id, acks.steady_now())
                {
                    return;
                }
                // A heartbeat is answered whatever it carries; its numbers count when stamped.
                let heartbeat = match &message.message {
                    Some(worker_message::Message::Heartbeat(beat)) => Some((
                        Duration::from_millis(beat.queue_head_age_ms),
                        beat.free_slots,
                    )),
                    _ => None,
                };
                acks.heard(message.clock.as_ref().map_or(0, |c| c.sequence), heartbeat);
                // What it says of the master's messages and of its triggers, in one update
                // (decision note 53): settled for B240, processed, received, its report, a stop.
                arrivals.message_read((&worker_id, acks.stream_id), &message, acks.steady_now());
                if let Some(
                    worker_message::Message::Started(pb::Started { attempt_id, .. })
                    | worker_message::Message::Finished(pb::Finished { attempt_id, .. }),
                ) = &message.message
                {
                    arrivals.start_arrived_on(
                        &worker_id,
                        acks.stream_id,
                        &HoldId::parse(attempt_id),
                    );
                    arrivals.answered_on(&worker_id, acks.stream_id, &HoldId::parse(attempt_id));
                }
                if let Some(worker_message::Message::Rejected(pb::Rejected {
                    attempt_id, ..
                })) = &message.message
                {
                    arrivals.answered_on(&worker_id, acks.stream_id, &HoldId::parse(attempt_id));
                }
                if let Some(message) = message.message
                    && let Err(mpsc::error::SendError(unsent)) = queue.send(message.into())
                {
                    // Never to be handled: its start mustn't keep protecting the attempt.
                    if let WorkerSaid::Round(
                        RoundMessage::Started(pb::Started { attempt_id, .. })
                        | RoundMessage::Finished(pb::Finished { attempt_id, .. }),
                    ) = &unsent
                    {
                        arrivals.start_handled_on(
                            &worker_id,
                            acks.stream_id,
                            &HoldId::parse(attempt_id),
                        );
                    }
                    return;
                }
            }
            ended @ (Ok(None) | Err(_)) => {
                stream_ended(&worker_id, ended.err().as_ref());
                return;
            }
        }
    }
}

/// A worker's stream ended: by its own end (`None`), or failing, which is logged. The level it
/// was logged at, if it was. Apart from the read loop so each way is tested, whichever a test's
/// stop gives (B357).
pub(super) fn stream_ended(
    worker_id: &WorkerId,
    failure: Option<&Status>,
) -> Option<tracing::Level> {
    let status = failure?;
    tracing::warn!(%worker_id, %status, "worker stream failed");
    Some(tracing::Level::WARN)
}

impl Hub {
    /// Sends messages to their workers' streams; one for a worker without a live stream is
    /// dropped (an assignment then recorded as never sent, so it is taken back without a retry
    /// once the worker registers again or is lost; a cancel is sent again when the worker
    /// comes back and reports the attempt in its journal).
    ///
    /// A send never waits: a worker [`STREAM_BUFFER`](super::STREAM_BUFFER) messages behind has stopped reading.
    /// Its stream is dropped and the worker disconnected, so it registers again and its
    /// journal is reconciled; it never holds up the master's rounds, registrations or other
    /// workers' messages, nor its messages pile up.
    ///
    /// Each is stamped with the master's clock as it is sent (B225).
    pub(super) fn deliver(&self, outgoing: Vec<Outgoing>) {
        let mut stuck = Vec::new();
        for Outgoing {
            worker_id,
            mut message,
            stream: decided_for,
        } in outgoing
        {
            let assigned = match &message.message {
                Some(master_message::Message::AssignTask(assign)) => {
                    Some(assign.attempt_id.clone())
                }
                _ => None,
            };
            // A trigger's message, its number kept as a task assignment's (decision note 53).
            let trigger = match &message.message {
                Some(master_message::Message::AssignTrigger(assign)) => Some((
                    TriggerInstanceId::new(assign.instance_id.as_str()),
                    TriggerMessage::Assign,
                )),
                Some(master_message::Message::CancelTrigger(cancel)) => Some((
                    TriggerInstanceId::new(cancel.instance_id.as_str()),
                    TriggerMessage::Cancel,
                )),
                _ => None,
            };
            // An assignment that doesn't leave never started there (Grok's review of B240), a
            // trigger's either (decision note 53).
            let unsent = |attempt: Option<&String>| {
                if let Some(attempt_id) = attempt {
                    self.arrivals.unsent(&worker_id, &HoldId::parse(attempt_id));
                }
                if let Some((instance, TriggerMessage::Assign)) = &trigger {
                    self.arrivals.trigger_unsent(&worker_id, instance);
                }
            };
            let Some(stream) = self.sessions.current(&worker_id) else {
                tracing::warn!(%worker_id, "no stream for worker; message dropped");
                unsent(assigned.as_ref());
                continue;
            };
            if decided_for.is_some_and(|id| id != stream.id()) {
                tracing::info!(%worker_id, "its stream changed since; message dropped");
                unsent(assigned.as_ref());
                continue;
            }
            message.clock = Some(self.stamp(stream.heard()));
            match stream.send(message) {
                Ok(number) => {
                    if let Some((instance, kind)) = &trigger {
                        let at = (self.steady)((self.clock)());
                        self.arrivals.trigger_sent(
                            (&worker_id, stream.id()),
                            instance,
                            *kind,
                            (number, at),
                        );
                    }
                    if let Some(attempt_id) = assigned {
                        self.arrivals.assigned(
                            &worker_id,
                            stream.id(),
                            &HoldId::parse(&attempt_id),
                            number,
                        );
                    }
                }
                Err(mpsc::error::TrySendError::Full(())) => {
                    unsent(assigned.as_ref());
                    // Received ahead of processed: it takes the master's messages and doesn't get
                    // through one; level: they don't reach it, or it doesn't take them (decision
                    // note 53).
                    let (processed, received) = self
                        .arrivals
                        .processed_and_received(&worker_id, stream.id())
                        .unwrap_or_default();
                    tracing::error!(
                        %worker_id,
                        processed,
                        received,
                        "worker doesn't read its stream ({} messages waiting): \
                         disconnected",
                        self.stream_buffer
                    );
                    // Gone for every reader at once; the core takes it out (under its lock).
                    stream.mark_stuck();
                    stuck.push((worker_id, stream.id()));
                }
                Err(mpsc::error::TrySendError::Closed(())) => {
                    unsent(assigned.as_ref());
                    tracing::warn!(%worker_id, "worker stream closed; message dropped");
                }
            }
        }
        for (worker_id, id) in stuck {
            // Not here: the caller may hold the core's lock.
            tokio::spawn(self.clone().disconnect_stuck(worker_id, id));
        }
    }

    /// The master's clock to stamp on a message (B225), `heard` the latest heartbeat heard on
    /// the worker's stream.
    pub(super) fn stamp(&self, heard: u64) -> pb::MasterClock {
        stamp_of((self.clock, self.steady), heard, self.epoch)
    }

    /// Takes out a worker's session found full (stuck, for not being read) and disconnects the
    /// worker, unless it has registered again since (another session, `id` no longer its). (Its
    /// stream's reader stops at its next message, which ends the worker's side.)
    pub(super) async fn disconnect_stuck(self, worker_id: WorkerId, id: u64) {
        let mut core = self.core_for("stream").await;
        if core.sessions_mut().remove(&worker_id, Some(id)).is_none() {
            return;
        }
        if let Err(error) = core.disconnected(&worker_id, (self.clock)()).await {
            tracing::error!(%worker_id, %error, "worker disconnect not recorded");
        }
    }

    /// A stream's end, under the core's lock: the worker disconnected now, or once the round has
    /// handled what it queued before its end (M5.2cB), so that, a `Deregister`, still counts.
    pub(super) async fn stream_ended(
        &self,
        core: &mut MasterCore,
        worker_id: &WorkerId,
        stream: &Arc<Session>,
    ) {
        // Behind its results, under one look at the queue; closing, nothing queued and nothing
        // written (the master is stopping: its lease given back).
        let mut behind = false;
        let open = self.enqueue(|queue| {
            behind = queue.iter().any(|r| r.worker_id == worker_id);
            if behind {
                queue.push(QueuedResult {
                    worker_id: worker_id.to_owned(),
                    stream: stream.clone(),
                    message: Queued::StreamEnded,
                });
            }
        });
        if !open || behind {
            return;
        }
        if let Err(error) = core.disconnected(worker_id, (self.clock)()).await {
            tracing::error!(%worker_id, %error, "worker disconnect not recorded");
        }
    }

    pub(super) async fn serve_stream(
        self,
        worker_id: WorkerId,
        stream: Arc<Session>,
        inbound: Streaming<pb::WorkerMessage>,
        has_queue: bool,
    ) {
        // Read apart from handling: while the master is stuck behind its lock, the worker's
        // messages still arrive, are recorded and wait in order (B6).
        let (queue, mut queued) = mpsc::unbounded_channel();
        let reader = tokio::spawn(read_stream(
            worker_id.clone(),
            inbound,
            self.arrivals.clone(),
            queue,
            HeartbeatAcks {
                session: Arc::downgrade(&stream),
                stream_id: stream.id(),
                leading: self.leading.subscribe(),
                clocks: (self.clock, self.steady),
                epoch: self.epoch,
                sessions: self.sessions.clone(),
                slow_equals: (Arc::clone(&self.slow_equals), has_queue),
            },
        ));
        let mut closing = self.closing.subscribe();
        let mut replaced = stream.ended();
        loop {
            let first = match self
                .next_to_handle(&mut queued, (&mut closing, &mut replaced))
                .await
            {
                Next::Message(first) => *first,
                Next::Ended => break,
                // The master stopping: this stream's sender let go, its worker not written
                // as disconnected (the lease is given back), as the master's end. Or its
                // worker's newer stream in place: this one's end changes nothing.
                Next::Closing | Next::Replaced => {
                    reader.abort();
                    return;
                }
            };
            // Everything already queued, up to the turn's limit, in one turn of the lock: one
            // message per turn left a worker's messages behind every round in between (B12).
            let turn = fill_turn(first, &mut queued, self.messages_per_turn);
            match Box::pin(self.turn((&worker_id, &stream), turn)).await {
                TurnEnd::Goes => {}
                TurnEnd::Dropped => {
                    reader.abort();
                    return;
                }
                TurnEnd::Unhandled => {
                    reader.abort();
                    break;
                }
            }
        }
        if let Err(error) = reader.await
            && !error.is_cancelled()
        {
            tracing::error!(%worker_id, %error, "worker stream reader failed");
        }
        // Only the worker's current stream ending disconnects it: a replaced one's end says
        // nothing of the newer stream (B44). Checked and removed under the core's lock, which
        // a registration holds while it puts its stream in place.
        let mut core = self.core_for("stream").await;
        if core
            .sessions_mut()
            .remove(&worker_id, Some(stream.id()))
            .is_none()
        {
            return;
        }
        self.stream_ended(&mut core, &worker_id, &stream).await;
    }

    /// A newer connection of a live worker, or one whose stream is gone (B267), puts its old
    /// stream aside before registering: it is ended and the worker disconnected (decision 525).
    pub(super) async fn replace_stream(
        &self,
        core: &mut MasterCore,
        register: &pb::Register,
    ) -> Result<(), Status> {
        // Only a registration the core would accept (agy's review of M5.3g: a refused one tore the
        // live stream down). One look at the streams: present or gone, and the old one taken
        // out. Not while the master stops: its streams emptied then are no worker's gone stream.
        // The worker's ID as the master holds it, from here on.
        let worker = WorkerId::new(register.worker_id.as_str());
        let admissible = core.check(register).is_ok();
        // Refused, not registered after all, while the master stops (agy's third review of
        // M5.3g): its sessions are being closed.
        if !*self.leading.borrow() || *self.closing.borrow() || self.sessions.is_closing() {
            return Err(Status::unavailable(NOT_LEADING));
        }
        let gone = !self.sessions.has(&worker);
        let replacing = admissible && core.is_live(&worker) && (core.replaces(register) || gone);
        if replacing && core.sessions_mut().replace_out(&worker).is_some() {
            tracing::warn!(
                worker_id = register.worker_id,
                connection = register.connection,
                "a newer connection of the worker replaces its stream"
            );
        }
        if replacing && let Err(error) = core.disconnected(&worker, (self.clock)()).await {
            tracing::error!(worker_id = register.worker_id, %error, "worker disconnect not recorded");
        }
        Ok(())
    }

    /// Registers a worker on its stream, and serves the stream from then on. Not to be cancelled
    /// half-way: it changes the core's state in steps (B171).
    pub(super) async fn open_stream(
        self,
        register: pb::Register,
        inbound: Streaming<pb::WorkerMessage>,
        caller: oneshot::Sender<()>,
    ) -> Result<Response<ReceiverStream<Result<pb::MasterMessage, Status>>>, Status> {
        // The worker's ID as the master holds it, from here on.
        let worker = WorkerId::new(register.worker_id.as_str());
        // A sign of life as it arrives, before it waits for the lock (B6: a reconnect during
        // a stall), while it waits only (B267: a refused one renews nothing); and the attempts
        // its journal reports have started, so none is taken back for want of a `Started`
        // meanwhile (B50: lost with the old stream). Adopted, they are marked started, after
        // which the reconciliation's decision stands.
        // Its journal's starts are the guard's own: refused or left, it takes them away, never a
        // stream's report of the same start (agy's third review of M5.3g).
        let waiting = self.arrivals.registering(
            &worker,
            (self.steady)((self.clock)()),
            register
                .journal
                .iter()
                .map(|entry| entry.attempt_id.clone())
                .collect(),
        );
        let leads = self.leading_unless_closing().await;
        let mut core = self.core_for("register").await;
        // Declared after the core's guard, dropped before it on every way out: a round sees a
        // registration's starts while it waits, never after (agy's fourth review of M5.3g).
        let waiting = waiting;
        // Paused while it waited for the lock (behind a round), or stopping: refused as
        // above, what it added gone.
        if !leads || !*self.leading.borrow() || *self.closing.borrow() {
            return Err(Status::unavailable(NOT_LEADING));
        }
        // The worker left while this waited for the lock (its registration's limit, B297): it
        // asks again, perhaps already in line behind this, and registered here would be refused
        // as live. Its starts stay, as at a database failure, while no stream of its is live:
        // its next try reports the same journal, and nothing else protects its attempts
        // meanwhile. Beside a live stream (a newer connection registered), that stream's
        // registration was the whole truth (agy's third review of M5.3g).
        // Kept only for a registration that would have been accepted: none refused (stale, say)
        // keeps anything, and one that would have replaced a live stream keeps its starts as
        // one beside no live stream does (agy's fourth review of M5.3g).
        if caller.is_closed() {
            let gone = !self.sessions.has(&worker);
            // A worker this master doesn't know keeps nothing: nothing would ever forget it.
            if core.knows(&worker)
                && core.check(&register).is_ok()
                && (!core.is_live(&worker) || core.replaces(&register) || gone)
            {
                waiting.keep();
            }
            return Err(Status::cancelled("the worker left before its registration"));
        }
        // A newer connection of the worker replaces its stream: an old one whose end never
        // reached the master (B301), or is still waiting for the lock or behind what it queued for
        // the round (B267). That end, handled after this registration, finds a newer stream and
        // changes nothing (B44); its messages are a replaced stream's from here. An older or equal
        // connection is refused below (decision 525).
        self.replace_stream(&mut core, &register).await?;
        // The worker's old stream, no longer live (a live one refuses this registration), is
        // answered no more from here (decision 443): a replaced incarnation's lease runs out
        // from this registration, the master's last word to it, whatever the old process
        // still sends.
        // (Not live, it has no session: `MasterCore::not_live`.)
        let before = core.before_registration(&worker);
        let registered = core.register(&register, (self.clock)()).await;
        if core.dispatcher().takes_back() {
            // What it never started is the next round's to take back (M5.2cB).
            self.finished.notify_one();
        }
        // Accepted, its journal is the whole truth, older starts forgotten as the stream is
        // numbered (below). Refused, its starts go with the guard; a start known before (a
        // `Started` that couldn't be stored, its stream still live) stays. A database failure:
        // the worker registers again with the same journal; kept till then (and gone with the
        // worker if it never comes back, by its lease).
        if let Err(error) = &registered
            && !matches!(error, CoreError::Refused(_))
            && core.knows(&worker)
        {
            waiting.keep();
        }
        let (registered, outgoing) = registered.map_err(|error| match error {
            CoreError::Refused(reason) => Status::failed_precondition(reason),
            other => Status::internal(other.to_string()),
        })?;
        // Room for the registration's own messages (`Registered` and a parse for each new
        // root, all sent before the worker reads any) on top of the usual buffer (B45).
        let own = outgoing
            .iter()
            .filter(|message| message.worker_id == register.worker_id)
            .count();
        let (sender, receiver) = mpsc::channel(self.stream_buffer + 1 + own);
        let first = pb::MasterMessage {
            message: Some(master_message::Message::Registered(registered)),
            clock: Some(self.stamp(0)),
        };
        // The worker's stream from now on, put in place before the lock is let go: a message
        // of the old stream handled after this registration is known to be the old one's
        // (B44).
        // A master stopping meanwhile closes it or refuses it, never leaving it open for its
        // graceful shutdown to wait for (B200's review): `SessionWriter::install` checks the
        // closing under its compare-and-swap, as `Sessions::close_all` sets it first.
        if !*self.leading.borrow() || *self.closing.borrow() || self.sessions.is_closing() {
            // Registered all the same, it would be live with no stream, and its number known:
            // a worker sending none locked out till its lease (agy's fourth review of M5.3g).
            // Undone in memory, as a restart leaves it; the database's word is the next
            // leader's.
            core.registration_undone(&worker, &before);
            return Err(Status::unavailable(NOT_LEADING));
        }
        // Numbered only now, certain to be put in place, under the core's lock as the
        // registration: an older stream's reader records nothing more (B240), and a
        // registration refused for not leading leaves the live stream current (agy's third
        // review of M5.3g). Its journal is the whole truth: older starts go with it.
        let stream = Arc::new(Session::new(
            &worker,
            self.arrivals.registered(&worker),
            sender,
        ));
        stream
            .send(first)
            .map_err(|_| Status::internal("the stream closed at once"))?;
        if core.sessions_mut().install(&stream).is_err() {
            // Closing began meanwhile: as above.
            core.registration_undone(&worker, &before);
            return Err(Status::unavailable(NOT_LEADING));
        }
        // Its starts the reconciliation's now, under the core's lock.
        drop(waiting);
        drop(core);
        self.deliver(outgoing);
        tokio::spawn(self.clone().serve_stream(
            WorkerId::new(register.worker_id),
            stream,
            inbound,
            register.queue_depth > 0,
        ));
        Ok(Response::new(ReceiverStream::new(receiver)))
    }

    /// Ends every worker's stream with `UNAVAILABLE`, for the master to stop: tonic's graceful
    /// shutdown waits for open calls, which a worker's stream never ends by itself, and each
    /// worker connects again, to the master that leads (B200).
    pub fn close_streams(&self) {
        // Each stream's server lets its sender go: a full one ends once its worker read it.
        self.closing.send_replace(true);
        // Full, a worker isn't reading: its stream ends when its other senders go.
        self.sessions.close_all(&Status::unavailable(STOPPING));
        // What waits for a round holds its stream's sender too: let go, or the stream never
        // ends (Grok's review of M4B.3); the worker sends it again to the next leader.
        drop(std::mem::take(&mut *self.queued_results()));
    }
}
