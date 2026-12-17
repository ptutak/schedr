//! A session with the master: opening the stream, registering, heartbeats, the master's clock
//! and the deadlines that end a session.

use super::{
    AGENT_VERSION, Acks, Agent, BTreeMap, Channel, DrainStep, Duration, Executor, Instant, Local,
    MasterClient, NO_WORD, PROTOCOL_VERSION, SessionEnd, StopReason, ToMaster,
    UnboundedReceiverStream, at, earliest, heartbeat_timer, master_message, mpsc, pb, watch,
    worker_message, wrap,
};
use schedr_model::WorkId;

/// How often [`REGISTER_TIMEOUT`] doubles at most, tries ending silent.
///
/// [`REGISTER_TIMEOUT`]: super::REGISTER_TIMEOUT
pub(super) const MOST_SILENT_TRIES: u32 = 3;

/// The longest wait between two tries to reach the master: `max`, but at most half the
/// master's worker lease once it has told it (B168), so a worker still alive reaches a master
/// back from a restart before that master's lease on it runs out; else the master would take
/// it for lost and move its cleanups with only the handles it got (a handle registered while
/// the master was away left behind).
#[must_use]
pub fn reconnect_cap(max: Duration, lease: Option<Duration>) -> Duration {
    lease.map_or(max, |lease| max.min(lease / 2))
}

/// A backoff with jitter: between half of `backoff` and all of it, picked by `seed` (so many
/// workers losing the master at once don't come back in lockstep).
#[must_use]
pub fn jittered(backoff: Duration, seed: u32) -> Duration {
    let fraction = 0.5 + 0.5 * f64::from(seed) / f64::from(u32::MAX);
    backoff.mul_f64(fraction)
}

/// The most heartbeats between two sends of an unacknowledged result: the gap doubles from
/// one (B41), so a long stall of the master queues a few copies of each result, not one a
/// heartbeat.
pub const MAX_RESEND_GAP: u32 = 32;

/// The largest running tasks a heartbeat names (decision 463): what a node's panel lists; the
/// rest are in `tasks_bytes`.
pub const LARGEST_TASKS: usize = 5;

/// How many times a result is sent again over one session before the agent gives the session
/// up and reconnects: its registration's journal then settles the result (acknowledged, or
/// sent again on `Continue`), and no session queues more copies of a result than this.
pub const MAX_RESENDS: u32 = 8;

/// The next message from the master: one read ahead while gathering a burst first.
pub(super) async fn next_inbound(
    held: &mut Option<Result<Option<pb::MasterMessage>, tonic::Status>>,
    inbound: &mut tonic::Streaming<pb::MasterMessage>,
) -> Result<Option<pb::MasterMessage>, tonic::Status> {
    if let Some(message) = held.take() {
        return message;
    }
    inbound.message().await
}

/// When each unacknowledged result is sent again over a session, counted in heartbeats:
/// first at the second heartbeat that finds it unacknowledged (at least one interval after it
/// was sent), then after twice the last gap, up to its `gap_max` ([`MAX_RESEND_GAP`] by
/// default); at most `most` times ([`MAX_RESENDS`]).
#[derive(Debug)]
pub(super) struct Resends {
    /// Heartbeats so far.
    pub(super) beat: u64,
    /// Per result: the heartbeat it is due at, the gap after that, and the sends so far.
    pub(super) due: BTreeMap<WorkId, Resend>,
    /// The most sends of one result.
    pub(super) most: u32,
    /// The longest gap, in heartbeats.
    pub(super) gap_max: u32,
}

impl Default for Resends {
    fn default() -> Self {
        Self::limited(MAX_RESENDS, MAX_RESEND_GAP)
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Resend {
    pub(super) at: u64,
    pub(super) gap: u32,
    pub(super) sent: u32,
}

impl Resends {
    /// None due yet; at most `most` sends of one, gaps of at most `gap_max` heartbeats.
    pub(super) fn limited(most: u32, gap_max: u32) -> Self {
        Self {
            beat: 0,
            due: BTreeMap::new(),
            most: most.max(1),
            gap_max: gap_max.max(1),
        }
    }

    /// A heartbeat, `unacked` the results unacknowledged now: those due to be sent again; none
    /// when one has been sent `most` times already and is due again (the session is
    /// given up).
    pub(super) fn due<'a>(
        &mut self,
        unacked: impl Iterator<Item = &'a WorkId>,
    ) -> Option<Vec<WorkId>> {
        self.beat += 1;
        let beat = self.beat;
        let mut due = BTreeMap::new();
        let mut send = Vec::new();
        for id in unacked {
            let mut resend = self.due.get(id).copied().unwrap_or(Resend {
                at: beat + 1,
                gap: 1,
                sent: 0,
            });
            if resend.at <= beat {
                if resend.sent >= self.most {
                    return None;
                }
                send.push(id.clone());
                resend.gap = resend.gap.saturating_mul(2).min(self.gap_max);
                resend.at = beat + u64::from(resend.gap);
                resend.sent += 1;
            }
            due.insert(id.clone(), resend);
        }
        self.due = due;
        Some(send)
    }
}

/// What a fetch of inputs ended with.
pub(super) enum Fetched {
    Bytes(Vec<u8>),
    Failed(String),
    /// A chunk came past the `lease` after the master's last word: not word any more.
    Silent,
}

/// Fetches an attempt's inputs, noting each chunk in `heard` (from its value now) unless it
/// came past `lease` after the last.
pub(super) async fn fetch_inputs(
    client: &mut MasterClient<Channel>,
    attempt_id: String,
    heard: &watch::Sender<tokio::time::Instant>,
    lease: Option<Duration>,
) -> Fetched {
    let stream = client
        .fetch_inputs(pb::FetchInputsRequest { attempt_id })
        .await;
    let mut stream = match stream {
        Ok(response) => response.into_inner(),
        Err(status) => return Fetched::Failed(status.to_string()),
    };
    let mut bytes = Vec::new();
    loop {
        match stream.message().await {
            Ok(Some(chunk)) => {
                let now = tokio::time::Instant::now();
                if lease.is_some_and(|lease| now >= *heard.borrow() + lease) {
                    return Fetched::Silent;
                }
                heard.send_replace(now);
                bytes.extend(chunk.data);
            }
            Ok(None) => return Fetched::Bytes(bytes),
            Err(status) => return Fetched::Failed(status.to_string()),
        }
    }
}

/// The next change of the shutdown request count; never, without one (or once it is gone).
pub(super) async fn next_request(shutdown: &mut Option<watch::Receiver<u32>>) -> u32 {
    if let Some(requests) = shutdown
        && requests.changed().await.is_ok()
    {
        return *requests.borrow();
    }
    std::future::pending().await
}

/// Why a session ends when the master has gone silent.
pub(super) const UNANSWERED: &str = "the master answered no heartbeat in time";

pub(super) const NOT_REGISTERED: &str = "the master didn't register this worker in time";

/// Why a session ends when the answer to its `Register` no longer stands.
pub(super) const TOO_LATE: &str = "the master's answer came after the worker lease; asking again";

impl<E: Executor> Agent<E> {
    /// [`Self::run`]'s sessions, one after another until drained.
    pub(super) async fn sessions<C, F>(&mut self, connect: C, mut shutdown: watch::Receiver<u32>)
    where
        C: Fn(Option<Duration>) -> F,
        F: Future<Output = Result<MasterClient<Channel>, String>>,
    {
        let requested = *shutdown.borrow_and_update();
        self.shutdown = Some(shutdown);
        self.recover().await;
        self.on_shutdown(requested);
        let timeouts = self.settings.setup.timeouts;
        let mut backoff = timeouts.reconnect_first;
        loop {
            self.registered = false;
            // At most a quarter of the lease (told to `connect`, which shares it among the
            // master's addresses; the timeout here covers the rest): an address that answers nothing leaves time for
            // others within it (B296). Waited for as a session's opening is (B300): results to
            // send keep a drain here a while.
            let limit = self.lease.map(|lease| lease / 4);
            let connecting = async {
                match limit {
                    Some(limit) => tokio::time::timeout(limit, connect(Some(limit)))
                        .await
                        .unwrap_or_else(|_| Err(format!("not connected within {limit:?}"))),
                    None => connect(None).await,
                }
            };
            let Some(connected) = self.waiting_for(connecting, Acks::Awaited).await else {
                return;
            };
            let end = match connected {
                Ok(client) => self.session(client).await,
                Err(error) => SessionEnd::Lost(error),
            };
            if self.registered {
                self.silent_tries = 0;
            }
            match end {
                SessionEnd::Stopped => return,
                SessionEnd::Lost(reason) => {
                    if !self.registered && reason == NOT_REGISTERED {
                        self.silent_tries = (self.silent_tries + 1).min(MOST_SILENT_TRIES);
                    }
                    tracing::warn!(reason, "master connection lost; connecting again");
                    self.hold_cleanups();
                }
            }
            if self.registered {
                backoff = timeouts.reconnect_first;
            }
            // The clock's nanoseconds (below 10^9), spread over all of u32 by a
            // multiplicative hash, so the jitter covers its whole range.
            let seed = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.subsec_nanos())
                .wrapping_mul(2_654_435_761);
            if self
                .offline(tokio::time::sleep(jittered(
                    backoff.min(reconnect_cap(timeouts.reconnect_max, self.lease)),
                    seed,
                )))
                .await
                .is_none()
            {
                return;
            }
            backoff = (backoff * 2).min(reconnect_cap(timeouts.reconnect_max, self.lease));
        }
    }

    /// Waits for `work` without a master: what ends meanwhile is still journalled (results
    /// are reported in the next `Register`), and a drain goes on. `None` once drained.
    pub(super) async fn offline<T>(&mut self, work: impl Future<Output = T>) -> Option<T> {
        self.waiting_for(work, Acks::NotAwaited).await
    }

    /// [`Self::offline`] while a session is being opened ([`Acks::Awaited`]): a drain then waits for
    /// unacknowledged results as in a session, a while, since they are about to be sent again
    /// (Grok's review of B151).
    pub(super) async fn waiting_for<T>(
        &mut self,
        work: impl Future<Output = T>,
        acks: Acks,
    ) -> Option<T> {
        tokio::pin!(work);
        let timeouts = self.settings.setup.timeouts;
        let mut tick = tokio::time::interval(timeouts.drain_tick);
        let mut alive = tokio::time::interval(timeouts.alive);
        loop {
            let (cut_off_at, triggers_at) = (self.cut_off_at(), self.triggers_cut_off_at());
            tokio::select! {
                _ = alive.tick() => self.on_alive(),
                () = at(cut_off_at) => self.stop_cut_off(),
                () = at(triggers_at) => self.stop_triggers_cut_off(),
                out = &mut work => return Some(out),
                Some(done) = self.done_rx.recv() => self.on_done_group(done, None, None).await,
                count = next_request(&mut self.shutdown) => {
                    self.on_shutdown(count);
                }
                _ = tick.tick(), if self.drain.is_some() => {
                    if self.drain_step(acks) == DrainStep::Finish {
                        return None;
                    }
                }
            }
        }
    }

    /// Fetches an attempt's inputs, which can take long, with the session's timers going on:
    /// its loop waits for this. A chunk is word from the master, unless it comes past the
    /// lease (decision 281). `None` when the master went silent for the lease (on a stream
    /// opened at `opened`): the session ends, and nothing is started.
    pub(super) async fn fetch_with_timers(
        &mut self,
        client: &mut MasterClient<Channel>,
        attempt_id: String,
        to_master: &ToMaster,
        (heartbeat, opened): (&mut tokio::time::Interval, tokio::time::Instant),
    ) -> Option<Result<Vec<u8>, String>> {
        let (heard, seen) = watch::channel(self.heard.max(opened));
        let fetching = fetch_inputs(client, attempt_id, &heard, self.lease);
        tokio::pin!(fetching);
        loop {
            self.heard = self.heard.max(*seen.borrow());
            self.publish_deadline();
            let give_up_at = earliest(self.cut_off_at(), self.silent_at(opened));
            let triggers_at = self.triggers_cut_off_at();
            tokio::select! {
                () = at(triggers_at) => self.stop_triggers_cut_off(),
                fetched = &mut fetching => {
                    return match fetched {
                        Fetched::Bytes(bytes) => Some(Ok(bytes)),
                        Fetched::Failed(error) => Some(Err(error)),
                        Fetched::Silent => {
                            self.cut_off_if_late();
                            None
                        }
                    };
                }
                _ = heartbeat.tick() => {
                    self.send_beat(to_master);
                }
                () = at(give_up_at) => {
                    self.heard = self.heard.max(*seen.borrow());
                    if self.silent_too_long(opened) {
                        return None;
                    }
                }
            }
        }
    }

    /// Whether this is a `Registered` older than the lease it states: the master may have
    /// counted this worker lost since, moved its cleanups and taken back what it assigned
    /// with it (decision 281), so its decisions no longer stand; a worker without a lease yet
    /// (its first session) included. Asked again, it answers as things are now.
    pub(super) fn answer_too_late(message: &master_message::Message, age: Duration) -> bool {
        let master_message::Message::Registered(registered) = message else {
            return false;
        };
        registered.timing.as_ref().is_some_and(|t| {
            t.lease_timeout_ms > 0 && age.as_millis() >= u128::from(t.lease_timeout_ms)
        })
    }

    /// What the master hears at once on a new stream.
    pub(super) fn send_state(&mut self, to_master: &ToMaster) {
        if self.drain.is_some() {
            let _ = to_master.send(wrap(worker_message::Message::Draining(pb::Draining {})));
        }
        // All of them, after every registration: each report replaces the master's record.
        self.report_warnings(to_master);
    }

    /// The executor's warnings and this session's clock-skew one, to the master.
    /// The warnings changed (`open`) or no one reports any more: reported, or not watched again
    /// (nothing will change); whether they are still watched.
    pub(super) fn warnings_changed(&mut self, open: bool, to_master: &ToMaster) -> bool {
        if open {
            self.report_warnings(to_master);
        }
        open
    }

    pub(super) fn report_warnings(&mut self, to_master: &ToMaster) {
        let mut warnings = self.warnings.borrow_and_update().clone();
        warnings.extend(self.clock_skew.clone());
        let _ = to_master.send(wrap(worker_message::Message::Warnings(pb::Warnings {
            warnings,
        })));
    }

    /// The `Register` opening a session.
    pub(super) fn register_message(&self, roots: Vec<pb::RootHash>) -> pb::Register {
        pb::Register {
            worker_id: self.settings.worker_id.to_string(),
            incarnation_id: self.incarnation.clone(),
            protocol: Some(PROTOCOL_VERSION),
            schedr_version: AGENT_VERSION.to_owned(),
            queues: self.settings.queues.clone(),
            slots: self.settings.slots,
            watcher_slots: self.settings.watcher_slots,
            queue_depth: self.queue_depth(),
            running_triggers: self
                .triggers
                .keys()
                .chain(self.triggers_ended.keys())
                .map(ToString::to_string)
                .collect(),
            log_endpoint: self.settings.log_endpoint.clone(),
            roots,
            secret_storages: self.settings.secrets.names(),
            default_secret_storage: self.settings.secrets.reported_default(),
            extensions: crate::extensions::offers(&self.settings.setup.extensions),
            journal: self.journal_entries(),
            connection: self.connections,
            process_id: self.settings.node.process_id.clone(),
            config_json: self.settings.node.config_json.clone(),
        }
    }

    /// Tells the cleanup gates when the master's word runs out (`heard` plus the lease).
    pub(super) fn publish_deadline(&self) {
        let deadline = self.lease_deadline();
        self.deadline.send_if_modified(|now| {
            let changed = *now != deadline;
            *now = deadline;
            changed
        });
    }

    /// When the tasks with `cleanup_anywhere` are stopped, with no word from the master: the
    /// worker lease after the last, as the master counts it lost (decision 252).
    pub(super) fn cut_off_at(&self) -> Option<tokio::time::Instant> {
        if self.cut_off || self.gates.is_empty() {
            return None;
        }
        self.lease_deadline()
    }

    /// The earlier of the worker lease after the last message received and the moment master
    /// time may have passed the last stamp plus the lease (decision 445): a message held on
    /// its way moved the receipt later than the master's own count. What the cleanup gates
    /// read too (Grok's review: they had only the receipt).
    pub(super) fn lease_deadline(&self) -> Option<tokio::time::Instant> {
        let lease = self.lease?;
        let received = self.heard + lease;
        Some(
            self.master_cutoff(lease)
                .map_or(received, |at| at.min(received)),
        )
    }

    /// The master-time cutoff: this session's bound, or the one carried over a reconnect.
    pub(super) fn master_cutoff(&self, lease: Duration) -> Option<tokio::time::Instant> {
        let now = tokio::time::Instant::now();
        let by_master = self
            .master_time
            .cutoff_in(lease, Local::now())
            .map(|wait| now + wait);
        match (by_master, self.carried_cutoff) {
            (Some(at), Some(carried)) => Some(at.min(carried)),
            (at, carried) => at.or(carried),
        }
    }

    /// A session opens: master time starts afresh, the cutoff the last session's stamps set
    /// standing until this one's (Grok's review); its opening on the timer clock.
    pub(super) fn open_session(&mut self) -> tokio::time::Instant {
        self.connections += 1;
        // The clock, the worker and the connection: workers opening on one clock tick differ.
        let mut seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.subsec_nanos())
            ^ u32::try_from(self.connections & 0xFFFF_FFFF).unwrap_or(0);
        for byte in self.settings.worker_id.as_str().bytes() {
            seed = (seed ^ u32::from(byte)).wrapping_mul(16_777_619);
        }
        let seed = seed.wrapping_mul(2_654_435_761);
        self.unanswered_share = 0.8 + 0.2 * f64::from(seed) / f64::from(u32::MAX);
        self.carried_cutoff = self.lease.and_then(|lease| self.master_cutoff(lease));
        self.clock_skew = None;
        self.master_time.open()
    }

    /// The alive tick's checks: the lease deadline again (a suspend the timer clock didn't
    /// count leaves a timer late, Grok's review), the cutoff if due, the sample's age.
    pub(super) fn on_alive(&mut self) {
        self.alive();
        self.publish_master_reading();
        self.publish_deadline();
        self.cut_off_if_late();
    }

    /// When a stream opened at `opened` is given up with no word from the master, whatever
    /// runs: the lease after the master's last word, or after the stream opened. An assignment
    /// held on its way (a one-way cut) is then never started after the master took it back
    /// at the lease (decision 281, B163).
    pub(super) fn silent_at(&self, opened: tokio::time::Instant) -> Option<tokio::time::Instant> {
        self.lease.map(|lease| self.heard.max(opened) + lease)
    }

    /// When a registered stream opened at `opened` is left for want of answers (decision 526): the
    /// limit after the master's last word, at most half the lease. It ends the connection only:
    /// the last word, the lease and the cutoff stay, and the next connection replaces this one at
    /// the master (decision 525).
    pub(super) fn unanswered_at(
        &self,
        opened: tokio::time::Instant,
    ) -> Option<tokio::time::Instant> {
        // Never before two heartbeats could have been answered (agy's review of M5.3g: a heartbeat
        // longer than the limit left every healthy stream), never past half the lease.
        // The share of the limit as half the lease caps it (agy's second review of M5.3g: a
        // cap below 80 % of it left every worker at the same moment).
        let fewest = self.heartbeat.saturating_mul(2);
        let cap = |limit: Duration| self.lease.map_or(limit, |lease| limit.min(lease / 2));
        let limit = cap(self.settings.setup.timeouts.unanswered);
        let limit = cap(limit.mul_f64(self.unanswered_share).max(fewest));
        self.registered.then(|| self.heard.max(opened) + limit)
    }

    /// When a stream opened at `opened` is left for want of a registration (B297: an address
    /// that accepts and says nothing), whatever the lease, known or not. It doubles after each
    /// try that ended so: a master registers behind its round, and one slow for longer than the
    /// limit would otherwise never get to answer. Only waits end by it: a `Registered` that
    /// arrived is judged by the lease.
    pub(super) fn unregistered_at(
        &self,
        opened: tokio::time::Instant,
    ) -> Option<tokio::time::Instant> {
        let limit = self.settings.setup.timeouts.register * (1 << self.silent_tries);
        (!self.registered).then(|| opened + limit)
    }

    /// Whether a stream opened at `opened` has been silent for the lease
    /// ([`Self::silent_at`]); past the lease the tasks are cut off ([`Self::cut_off_if_late`]).
    pub(super) fn silent_too_long(&mut self, opened: tokio::time::Instant) -> bool {
        let silent = self.gone_silent(opened);
        self.cut_off_if_late() || silent
    }

    /// Whether the master may have counted this worker lost by now: past the lease after its
    /// last word, or after the master last heard it (decision 445, B233), with or without tasks
    /// whose cleanup may move. A queued task doesn't start then (the simulator, M5.2e): its
    /// assignment, ended `lost` meanwhile, would run after the master took it back.
    pub(super) fn may_be_counted_lost(&self) -> bool {
        self.lease_deadline()
            .is_some_and(|at| at <= tokio::time::Instant::now())
    }

    /// Whether the lease has run out with no word from the master ([`Self::silent_at`]).
    pub(super) fn gone_silent(&self, opened: tokio::time::Instant) -> bool {
        self.silent_at(opened)
            .is_some_and(|at| at <= tokio::time::Instant::now())
    }

    /// Cuts the tasks off ([`Self::stop_cut_off`]) if the lease has run out since the master's
    /// last word; whether it had.
    pub(super) fn cut_off_if_late(&mut self) -> bool {
        // The deadlines before the time they are judged at: a cutoff passed reads as the
        // moment it is computed (`master_cutoff`: now plus nothing left), never later.
        let (cut_off_at, deadline) = (self.cut_off_at(), self.lease_deadline());
        let now = tokio::time::Instant::now();
        let late = cut_off_at.is_some_and(|at| at <= now);
        if late {
            self.stop_cut_off();
        } else if deadline.is_some_and(|at| at <= now) {
            // With no task whose cleanup may move, its triggers all the same (B290): the master
            // may have counted it lost and started them elsewhere, from their bookmarks. The
            // stream is kept for the master's word, as without triggers.
            self.stop_triggers_cut_off();
        }
        late
    }

    /// When the triggers running here are stopped for the master's silence: its deadline,
    /// while one runs not stopped yet (Grok's and agy's reviews of M5.2k: only the alive tick
    /// did it, up to its interval late, and never during a fetch).
    pub(super) fn triggers_cut_off_at(&self) -> Option<tokio::time::Instant> {
        if self.triggers.values().all(|trigger| trigger.cut_off) {
            return None;
        }
        self.lease_deadline()
    }

    /// Stops the triggers running here, each once: their bookmarks are the master's, one
    /// elsewhere takes over from there.
    pub(super) fn stop_triggers_cut_off(&mut self) {
        for trigger in self.triggers.values_mut().filter(|t| !t.cut_off) {
            trigger.cut_off = true;
            let _ = trigger.stop.send(StopReason::CutOff);
        }
    }

    /// Stops the tasks whose cleanup may move: it mustn't run during them. Their cleanups wait
    /// for the master's answer.
    pub(super) fn stop_cut_off(&mut self) {
        self.cut_off = true;
        self.hold_cleanups();
        self.stop_triggers_cut_off();
        for id in self.gates.keys() {
            if !self.cleaning.contains_key(id)
                && let Some(stop) = self.running.get(id)
            {
                tracing::warn!(
                    attempt_id = %id,
                    "no word from the master: stopping the task"
                );
                let _ = stop.send(StopReason::CutOff);
            }
        }
    }

    /// The roots' reported hashes, waiting for each to settle the first time; a DAG root
    /// using a script root this worker lacks is left out (decision 303).
    /// The session's stream to the master opened, `outbound` its messages; the session's end
    /// if it doesn't open: given up at the cutoff or a lease of silence, or stopped. Through
    /// [`Self::offline`]: a stop asked for meanwhile is heard, and a drain that finishes ends
    /// the wait (B151).
    pub(super) async fn open_stream(
        &mut self,
        client: &mut MasterClient<Channel>,
        outbound: mpsc::UnboundedReceiver<pb::WorkerMessage>,
        opened: tokio::time::Instant,
    ) -> Result<tonic::Streaming<pb::MasterMessage>, SessionEnd> {
        let give_up_at = earliest(self.cut_off_at(), self.silent_at(opened));
        let unregistered_at = self.unregistered_at(opened);
        let opening = async {
            tokio::select! {
                biased;
                control = client.control(UnboundedReceiverStream::new(outbound)) => Some(control),
                () = at(give_up_at) => None,
                () = at(unregistered_at) => Some(Err(tonic::Status::deadline_exceeded(NOT_REGISTERED))),
            }
        };
        match self.waiting_for(opening, Acks::Awaited).await {
            None => Err(SessionEnd::Stopped),
            Some(Some(Ok(response))) => Ok(response.into_inner()),
            Some(Some(Err(status))) if status.message() == NOT_REGISTERED => {
                Err(SessionEnd::Lost(NOT_REGISTERED.to_owned()))
            }
            Some(Some(Err(status))) => Err(SessionEnd::Lost(status.to_string())),
            Some(None) => {
                self.cut_off_if_late();
                Err(SessionEnd::Lost(NO_WORD.to_owned()))
            }
        }
    }

    /// One session with the master: register, then handle messages until the connection ends.
    pub async fn session(&mut self, client: MasterClient<Channel>) -> SessionEnd {
        let end = self.session_stream(client).await;
        // Starts still being journaled aren't this worker's any more (M5.2d).
        self.abandon_starts().await;
        // Nor is its queue: nothing of it is in the journal, so the master takes those back as
        // never started at the registration (decision 509).
        self.queue.clear();
        self.set_queue_gauge();
        end
    }

    /// [`Self::session`]'s stream, until it ends.
    #[allow(clippy::too_many_lines)] // one select over the session's waits, read as one
    pub(super) async fn session_stream(&mut self, mut client: MasterClient<Channel>) -> SessionEnd {
        let Some(roots) = self.hashes().await else {
            return SessionEnd::Stopped;
        };
        // Unbounded: the loop never waits on the master (its liveness is the agent's own); the
        // messages are few and small (heartbeats, results, reports).
        let (sender, outbound) = mpsc::unbounded_channel::<pb::WorkerMessage>();
        // The session's numbering starts with its `Register`, 0 (B240).
        let opened = self.open_session();
        let to_master = ToMaster::new(sender, self.master_time.outbox());
        let register = self.register_message(roots);
        if to_master
            .send(wrap(worker_message::Message::Register(register)))
            .is_err()
        {
            return SessionEnd::Lost("the outbound stream closed".to_owned());
        }
        let mut inbound = match self.open_stream(&mut client, outbound, opened).await {
            Ok(inbound) => inbound,
            Err(end) => return end,
        };
        self.send_state(&to_master);
        // A new stream: the master has the figures' declarations again with the next ones.
        self.metrics.extensions.connected();
        *self
            .figures_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        let mut warnings_open = true;
        let mut heartbeat = heartbeat_timer(self.heartbeat);
        let mut watch = tokio::time::interval(self.settings.poll_interval);
        let timeouts = self.settings.setup.timeouts;
        let mut tick = tokio::time::interval(timeouts.drain_tick);
        let mut alive = tokio::time::interval(timeouts.alive);
        // Missed checks (a slow turn, the queue empty) aren't made up in a burst: one a period
        // (Codex's review of M5.2e).
        let mut queue_check = heartbeat_timer(timeouts.queue_check);
        // The unacknowledged results' resends (B41: the master failed to store one and kept
        // the stream).
        let mut resends = Resends::limited(timeouts.result_resends, timeouts.result_resend_gap_max);
        // A message read while gathering a burst of assignments, not one of them: handled
        // next, in its turn (M5.1b).
        let mut held_message = None;
        loop {
            let give_up_at = earliest(self.cut_off_at(), self.silent_at(opened));
            tokio::select! {
                () = at(give_up_at) => {
                    self.cut_off_if_late();
                    return SessionEnd::Lost(NO_WORD.to_owned());
                }
                () = at(self.unregistered_at(opened)) => {
                    return SessionEnd::Lost(NOT_REGISTERED.to_owned());
                }
                () = at(self.unanswered_at(opened)), if held_message.is_none() => {
                    // What already waits is read first: a worker frozen past the limit finds its
                    // master's words on waking, not its silence (decision 526).
                    match futures_util::FutureExt::now_or_never(inbound.message()) {
                        Some(arrived) => held_message = Some(arrived),
                        None => return SessionEnd::Lost(UNANSWERED.to_owned()),
                    }
                }
                () = at(self.triggers_cut_off_at()) => self.stop_triggers_cut_off(),
                count = next_request(&mut self.shutdown) => self.shutdown_asked(count, &to_master),
                _ = tick.tick(), if self.drain.is_some() => {
                    if self.drain_step(Acks::Awaited) == DrainStep::Finish {
                        let bye = worker_message::Message::Deregister(pb::Deregister {});
                        let _ = to_master.send(wrap(bye));
                        // Our side ends; the master's ends once it has handled everything
                        // (not waited for past the end of the grace period).
                        drop(to_master);
                        let left = self.drain.map_or(timeouts.deregister, |drain| {
                            drain.deregister_by().saturating_duration_since(Instant::now())
                        });
                        let _ = tokio::time::timeout(timeouts.deregister.min(left), async {
                            while let Ok(Some(_)) = inbound.message().await {}
                        })
                        .await;
                        return SessionEnd::Stopped;
                    }
                }
                message = next_inbound(&mut held_message, &mut inbound) => match message {
                    Ok(Some(pb::MasterMessage { message: Some(message), clock })) => {
                        if let Err(end) = self.take_in(&message, clock.as_ref(), opened, &to_master) {
                            return end;
                        }
                        let link = (&to_master, &mut client, (&mut heartbeat, opened));
                        let handled =
                            Box::pin(self.handle_inbound(message, clock.as_ref(), &mut inbound, &mut held_message, link));
                        if let Err(end) = handled.await {
                            return end;
                        }
                        // Past the lease while handling it (a slow fetch of inputs).
                        if self.cut_off || self.gone_silent(opened) {
                            return SessionEnd::Lost(NO_WORD.to_owned());
                        }
                    }
                    Ok(Some(_)) => {}
                    Ok(None) => return SessionEnd::Lost("the master ended the stream".to_owned()),
                    Err(status) => return SessionEnd::Lost(status.to_string()),
                },
                Some(done) = self.done_rx.recv() => {
                    self.on_done_group(done, Some(&to_master), Some(&mut client)).await;
                }
                _ = heartbeat.tick() => {
                    if let Some(end) = self.send_heartbeat(&mut resends, &to_master) {
                        return end;
                    }
                }
                _ = watch.tick() => self.watch(&to_master),
                _ = alive.tick() => self.on_alive(),
                _ = queue_check.tick(), if !self.queue.is_empty() => self.check_queue(&to_master),
                changed = self.warnings.changed(), if warnings_open => {
                    warnings_open = self.warnings_changed(changed.is_ok(), &to_master);
                }
            }
            // A slot freed with tasks queued: the head goes in at once, no round between
            // (decision 509).
            let link = (&mut heartbeat, opened);
            if Box::pin(self.start_queued(&to_master, &mut client, link)).await {
                return SessionEnd::Lost(NO_WORD.to_owned());
            }
        }
    }

    /// Why a message ends the session before anything of it counts: a `Registered` past its
    /// lease ([`Self::answer_too_late`]), or a deposed master's ([`Self::older_leader`]).
    pub(super) fn refused(
        &mut self,
        message: &master_message::Message,
        clock: Option<&pb::MasterClock>,
        opened: tokio::time::Instant,
    ) -> Option<String> {
        if Self::answer_too_late(message, opened.elapsed()) {
            return Some(TOO_LATE.to_owned());
        }
        self.older_leader(clock)
    }

    /// Why a message stamped `clock` is a deposed master's: its lease epoch is lower than one
    /// seen before (decision 444), and nothing of it counts; `None` otherwise, the highest
    /// epoch noted.
    pub(super) fn older_leader(&mut self, clock: Option<&pb::MasterClock>) -> Option<String> {
        let epoch = clock?.lease_epoch;
        let (highest, heard) = self.leader_epoch;
        let now = tokio::time::Instant::now();
        if epoch < highest {
            let fenced = match (heard, self.lease) {
                (Some(heard), Some(lease)) => now.duration_since(heard) < lease,
                _ => true,
            };
            if fenced {
                self.metrics.older_epoch.inc();
                return Some(format!(
                    "a master leading with lease epoch {epoch}, after epoch {highest}: deposed, \
                     connecting again"
                ));
            }
            tracing::warn!(
                epoch,
                highest,
                "a master with a lower lease epoch, and none of epoch {highest} for a lease: \
                 its database was restored or replaced; following it"
            );
        }
        self.leader_epoch = (epoch, Some(now));
        None
    }

    /// A master message arrived on the live stream: the master's word, and its clock read
    /// (B225).
    pub(super) fn heard_master(&mut self, clock: Option<&pb::MasterClock>, to_master: &ToMaster) {
        // A queue kept past the moment the master may have counted this worker lost goes back
        // before a new stamp moves the deadline: the master may have ended its tasks `lost` and
        // tried them elsewhere, and a late answer on the old stream (a heartbeat's, as a cut
        // heals) would let them start (Codex's review of DN14: a task run twice).
        // What is being journaled is marked so: it never starts (Codex's second review).
        if self.may_be_counted_lost() {
            if !self.queue.is_empty() {
                self.give_back_queue(
                    "expired",
                    "the master may have counted this worker lost",
                    to_master,
                );
            }
            for starting in self.starting.values_mut() {
                starting.expired = true;
            }
        }
        self.heard = tokio::time::Instant::now();
        if let Some(clock) = clock {
            to_master.received(clock.sequence);
        }
        let skew = clock.and_then(|clock| self.master_time.heard(clock, Local::now()));
        if self
            .lease
            .is_some_and(|lease| self.master_time.cutoff_in(lease, Local::now()).is_some())
        {
            self.carried_cutoff = None;
        }
        self.publish_deadline();
        self.publish_master_reading();
        let threshold = self.settings.setup.timeouts.clock_skew_warning;
        if let Some(skew) = skew
            && skew > threshold
            && self.clock_skew.is_none()
        {
            // Once a session: wall clocks are for people (cron times, logs), never a deadline.
            tracing::warn!(
                skew_ms = skew.as_millis(),
                "this worker's wall clock differs from the master's beyond the round trip"
            );
            self.clock_skew = Some(pb::WorkerWarning {
                kind: "clock_skew".to_owned(),
                interpreter: String::new(),
                message: format!(
                    "this worker's wall clock differs from the master's by {:.1} s beyond the \
                     round trip: times it shows and logs are off by that much (sync its clock)",
                    skew.as_secs_f64()
                ),
            });
            self.report_warnings(to_master);
        }
    }

    /// The age and round trip of the sample master time is read from, as gauges (decision 448).
    pub(super) fn publish_master_reading(&mut self) {
        let now = Local::now();
        if let Some(reading) = self.master_time.reading(now) {
            self.sample_sent = Some(now.boot.saturating_sub(reading.age));
            self.metrics
                .master_round_trip
                .set(reading.round_trip.as_secs_f64());
        }
        // With no sample kept (between sessions), the age grows from the last one's.
        if let Some(sent) = self.sample_sent {
            self.metrics
                .master_sample_age
                .set(now.boot.saturating_sub(sent).as_secs_f64());
        }
    }

    /// Sends a heartbeat (numbered, as every message, by the session's sender, B225, B240).
    pub(super) fn send_beat(&mut self, to_master: &ToMaster) {
        self.publish_master_reading();
        let mut beat = self.heartbeat_message();
        // The pokes' reports while they fit in half the master's limit (Codex's review: 500
        // failing pokes' errors together could pass it, and the master would end the stream);
        // the rest wait for the next heartbeat.
        let budget = (self.master_limit / 2).saturating_sub(prost::Message::encoded_len(&beat));
        let pokes = self.poke_reports(budget);
        if let Some(worker_message::Message::Heartbeat(heartbeat)) = beat.message.as_mut() {
            heartbeat.pokes = pokes;
        }
        let _ = to_master.send(beat);
    }

    /// A heartbeat, and the unacknowledged results due to be sent again; the session's end
    /// if one was sent too often already.
    pub(super) fn heartbeat_message(&self) -> pb::WorkerMessage {
        let watcher_hosts = self.executor.watcher_hosts();
        let usage = self.usage(&watcher_hosts);
        wrap(worker_message::Message::Heartbeat(pb::Heartbeat {
            free_slots: self.free_slots(),
            free_watcher_slots: self.free_watcher_slots(),
            running_attempt_ids: self
                .running
                .keys()
                .map(|id| id.as_str().to_owned())
                .collect(),
            running_triggers: self
                .triggers
                .keys()
                .map(|id| id.as_str().to_owned())
                .collect(),
            watcher_hosts,
            usage,
            queue_head_age_ms: self.queue_head_age_ms(),
            pokes: Vec::new(),
            extension_figures_json: self.extension_figures(),
            extension_events_json: self.extension_events(),
            services: self
                .executor
                .service_readies()
                .into_iter()
                .map(|(name, readies)| pb::ServiceReadies { name, readies })
                .collect(),
        }))
    }

    /// Its extensions' events since the last heartbeat, oldest first, the newest that fit in a
    /// quarter of the master's limit (agy's review of M5.2i5: with the hidden limit on held
    /// events raised, one heartbeat could pass it); the older ones past it are dropped.
    pub(super) fn extension_events(&self) -> Vec<Vec<u8>> {
        let mut budget = self.master_limit / 4;
        let events = self.metrics.extensions.take_events();
        let mut sent: Vec<Vec<u8>> = Vec::new();
        for event in events.iter().rev() {
            let Ok(json) = serde_json::to_vec(event) else {
                continue;
            };
            if json.len() > budget {
                break;
            }
            budget -= json.len();
            sent.push(json);
        }
        if sent.len() < events.len() {
            tracing::warn!(
                "{} extension events dropped: past the heartbeat's room",
                events.len() - sent.len()
            );
        }
        sent.reverse();
        sent
    }

    /// Its plugins' figures, once a minute (decision 513): the master keeps a minute's.
    pub(super) fn extension_figures(&self) -> Vec<Vec<u8>> {
        let mut at = self
            .figures_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if at.is_some_and(|then| then.elapsed() < self.settings.setup.timeouts.figures) {
            return Vec::new();
        }
        *at = Some(Instant::now());
        // Within a quarter of the master's limit (Codex's review of M5.2i5: allowed figures
        // could pass it, and the master would end the stream): a version past it is dropped
        // for this minute, said on its page.
        let mut budget = self.master_limit / 4;
        let mut sent = Vec::new();
        for figures in self.metrics.extensions.take_figures() {
            let Ok(json) = serde_json::to_vec(&figures) else {
                continue;
            };
            if json.len() > budget {
                if figures.declarations.is_some() {
                    self.metrics
                        .extensions
                        .unsent(&figures.extension, &figures.version);
                }
                let why = format!(
                    "a minute's figures dropped: {} bytes, past the heartbeat's {budget} left",
                    json.len()
                );
                tracing::warn!(
                    extension = figures.extension,
                    version = figures.version,
                    "{why}"
                );
                self.metrics
                    .extensions
                    .event(schedr_model::extension::ExtensionEvent::now(
                        &figures.extension,
                        Some(&figures.version),
                        schedr_model::extension::EventKind::Dropped,
                        &why,
                    ));
                continue;
            }
            budget -= json.len();
            sent.push(json);
        }
        sent
    }

    /// What the worker uses, by part (decision 463); none without `/proc`.
    pub(super) fn usage(&self, watcher_hosts: &[pb::WatcherHost]) -> Option<pb::WorkerUsage> {
        let node = crate::memory::this_node()?;
        let (fork_servers_bytes, tasks) = self.executor.memory_parts();
        Some(pb::WorkerUsage {
            process: Some(pb::NodeUsage {
                resident_bytes: node.resident_bytes,
                cpu_seconds: node.cpu_seconds,
                container_bytes: node.container_bytes,
                container_limit_bytes: node.container_limit_bytes,
            }),
            fork_servers_bytes,
            watcher_hosts_bytes: watcher_hosts.iter().map(|h| h.memory_bytes).sum(),
            services_bytes: self.executor.services_memory(),
            tasks_bytes: tasks.iter().map(|t| t.bytes).sum(),
            largest_tasks: tasks
                .into_iter()
                .take(LARGEST_TASKS)
                .map(|t| pb::TaskMemory {
                    attempt_id: t.attempt_id,
                    dag_id: t.dag_id,
                    run_id: t.run_id,
                    task_id: t.task_id,
                    map_index: t.map_index,
                    bytes: t.bytes,
                })
                .collect(),
        })
    }

    pub(super) fn send_heartbeat(
        &mut self,
        resends: &mut Resends,
        to_master: &ToMaster,
    ) -> Option<SessionEnd> {
        self.send_beat(to_master);
        let Some(due) = resends.due(self.unacked.keys()) else {
            return Some(SessionEnd::Lost(format!(
                "a result is still unacknowledged after {} sends; reconnecting, so the \
                 master's reconciliation settles it",
                resends.most
            )));
        };
        for id in due {
            self.send_again(&id, to_master);
        }
        None
    }
}
