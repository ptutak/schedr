//! A worker's registration: checked, recorded, its journal reconciled and accepted.

use super::{
    BTreeSet, BeforeRegistration, Connection, CoreError, HoldId, MasterCore, Outgoing,
    PROTOCOL_VERSION, Timestamp, WorkerRegistration, check_worker_version, master_message, millis,
    pb, root_uses,
};
use schedr_model::{TriggerInstanceId, WorkerId};

use crate::workers::ExtensionRef;

/// The extensions `register` offers, by name and version (decision 510).
pub(super) fn offered_extensions(register: &pb::Register) -> BTreeSet<ExtensionRef> {
    register
        .extensions
        .iter()
        .flat_map(|offer| {
            offer.versions.iter().map(|version| ExtensionRef {
                name: offer.name.clone(),
                version: version.clone(),
            })
        })
        .collect()
}

impl MasterCore {
    /// What `worker_id`'s connection was before a registration ([`Self::register`] changes
    /// it): what [`Self::registration_undone`] puts back.
    #[must_use]
    pub fn before_registration(&self, worker_id: &WorkerId) -> BeforeRegistration {
        let known = self.connections.get(worker_id).cloned();
        BeforeRegistration(known.map(|known| (known, self.arrivals.process(worker_id))))
    }

    /// The one undo of a registration (M5.3i), whichever way it failed: half-way at the
    /// database, accepted but the master no longer leading, or closing before its session was
    /// put in place. The worker not live, at the dispatcher and in its sessions too, nothing
    /// assigned to a stream that isn't there; its connection put back as it was (agy's review of
    /// M5.3i: keeping the new incarnation erased the old one's number, so a held older `Register`
    /// of it was accepted), not live. A worker it didn't know stays as the registration left it:
    /// unknown before the database's write (the registration records the connection only after
    /// it), known and not live after it, so its lease ends it. Memory only: the database's word
    /// is the next leader's.
    pub fn registration_undone(&mut self, worker_id: &WorkerId, before: &BeforeRegistration) {
        self.not_live(worker_id);
        match &before.0 {
            Some((connection, process)) => {
                if let Some(process) = process {
                    self.arrivals.process_back(worker_id, process.clone());
                }
                self.connections.insert(
                    worker_id.to_owned(),
                    Connection {
                        live: false,
                        ..connection.clone()
                    },
                );
            }
            None => {
                if let Some(connection) = self.connections.get_mut(worker_id) {
                    connection.newest = None;
                }
            }
        }
    }

    /// The one way a worker's connection goes not live: the core, the dispatcher and its
    /// session together (agy's sixth review of M5.3g: a third place left the worker connected
    /// at the dispatcher, rounds picking a worker with no stream; M5.3i). Whether it was live.
    /// Memory only.
    pub(super) fn not_live(&mut self, worker_id: &WorkerId) -> bool {
        let was = self
            .connections
            .get_mut(worker_id)
            .is_some_and(|connection| std::mem::replace(&mut connection.live, false));
        self.dispatcher.worker_disconnected(worker_id);
        // Its session too: a worker not live has none (M5.3i), and what its stream still brings
        // is no sign of life (agy's review of B371).
        self.sessions.remove(worker_id, None);
        self.arrivals.close_stream(worker_id);
        was
    }

    /// Whether this master knows `worker_id` (registered, or read back): only then does its
    /// loss forget what was kept for it.
    #[must_use]
    pub fn knows(&self, worker_id: &WorkerId) -> bool {
        self.connections.contains_key(worker_id)
    }

    /// Why `register` is refused whatever the worker's streams (its protocol, its ID, its size, or
    /// a connection no newer than its incarnation's: decision 525).
    ///
    /// # Errors
    ///
    /// [`CoreError::Refused`] with the reason.
    pub fn check(&self, register: &pb::Register) -> Result<(), CoreError> {
        check_worker_version(PROTOCOL_VERSION, register.protocol)
            .map_err(|e| CoreError::Refused(e.to_string()))?;
        if register.worker_id.is_empty() {
            return Err(CoreError::Refused(
                "the worker sent no worker ID".to_owned(),
            ));
        }
        if let Some(why) = self.settings.worker_report.oversized(register) {
            return Err(CoreError::Refused(why));
        }
        if let Some(why) = self.stale(register) {
            return Err(CoreError::Refused(why));
        }
        Ok(())
    }

    /// Whether `register` is a newer connection of the incarnation whose stream is live, to replace
    /// it (decision 525, B301: an old stream whose end never reached the master).
    #[must_use]
    pub fn replaces(&self, register: &pb::Register) -> bool {
        self.connections
            .get(register.worker_id.as_str())
            .is_some_and(|known| {
                known.live
                    && known.incarnation == register.incarnation_id
                    && known.newest.is_some_and(|n| register.connection > n)
            })
    }

    /// Why `register` is refused as no newer than what its incarnation registered (decision 525,
    /// B302: a `Register` held on its way, its journal older, taken as the truth).
    pub(super) fn stale(&self, register: &pb::Register) -> Option<String> {
        let known = self.connections.get(register.worker_id.as_str())?;
        let registered = known.newest?;
        (known.incarnation == register.incarnation_id && register.connection <= registered).then(|| {
            format!(
                "connection {} of worker `{}` is no newer than its connection {registered}, already \
                 registered: a registration held on its way, or a worker older than protocol 2.3, \
                 which numbers none (upgrade the workers with the master)",
                register.connection, register.worker_id
            )
        })
    }

    /// Whether a worker has a live stream.
    #[must_use]
    pub fn is_live(&self, worker_id: &WorkerId) -> bool {
        self.connections.get(worker_id).is_some_and(|c| c.live)
    }

    /// A worker registers (the first message on its stream). Returns `Registered`, with a
    /// decision per journal entry, and the parse jobs for its roots.
    ///
    /// # Errors
    ///
    /// [`CoreError::Refused`] for an incompatible protocol version or a worker ID that already
    /// has a live stream; [`CoreError::Db`] / [`CoreError::Dispatch`] if the database fails.
    pub async fn register(
        &mut self,
        register: &pb::Register,
        now: Timestamp,
    ) -> Result<(pb::Registered, Vec<Outgoing>), CoreError> {
        self.check(register)?;
        let worker_id = &WorkerId::new(register.worker_id.as_str());
        if self.is_live(worker_id) && !self.replaces(register) {
            return Err(CoreError::Refused(format!(
                "worker `{worker_id}` already has a live stream"
            )));
        }
        // What its connection was, put back if this fails half-way (agy's review of M5.3g: a
        // failed first registration locked a worker sending no number out).
        let before = self.before_registration(worker_id);
        let accepted = match self.accept(register, now).await {
            Ok((registered, mut outgoing)) => {
                // Its report settles only its own process's runs (agy's tenth review of M5.3j:
                // each run records its incarnation).
                let process = (worker_id, register.incarnation_id.as_str());
                let reported: Vec<TriggerInstanceId> = register
                    .running_triggers
                    .iter()
                    .map(|instance| TriggerInstanceId::new(instance.as_str()))
                    .collect();
                let triggers = self.triggers_on_register(process, &reported, now).await;
                triggers.map(|triggers| {
                    outgoing.extend(triggers);
                    (registered, outgoing)
                })
            }
            Err(error) => Err(error),
        };
        if accepted.is_err() {
            // A registration that failed half-way (the database) leaves no live stream behind:
            // the worker's next attempt is accepted, or its lease runs out.
            self.registration_undone(worker_id, &before);
        }
        accepted
    }

    /// Records the registering worker's node for the Deployments page: this master (the lease's
    /// holder it writes as), the worker's process and its configuration, masked again here
    /// (it came from the worker; one that isn't JSON isn't kept).
    pub(super) async fn record_node(&self, register: &pb::Register) -> Result<(), CoreError> {
        let config = if register.config_json.is_empty() {
            None
        } else {
            match serde_json::from_str::<serde_json::Value>(&register.config_json) {
                Ok(mut config) => {
                    schedr_config::masked::mask(&mut config);
                    Some(config)
                }
                Err(error) => {
                    tracing::warn!(
                        worker_id = register.worker_id,
                        %error,
                        "the worker's configuration isn't JSON; not shown"
                    );
                    None
                }
            }
        };
        let process_id = Some(register.process_id.as_str()).filter(|id| !id.is_empty());
        self.db
            .set_worker_node(
                &WorkerId::new(register.worker_id.as_str()),
                self.db.fenced_as(),
                process_id,
                config.as_ref(),
            )
            .await?;
        Ok(())
    }

    /// A worker came back as a new incarnation: its unreported attempts end lost once the old
    /// one's lease is over (decision 443); its jobs are lost now.
    pub(super) async fn incarnation_replaced(
        &mut self,
        register: &pb::Register,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let worker_id = &WorkerId::new(register.worker_id.as_str());
        let reported = register
            .journal
            .iter()
            .map(|entry| entry.attempt_id.as_str())
            .collect();
        let ended = self
            .dispatcher
            .incarnation_replaced(worker_id, &reported, now)
            .await?;
        tracing::warn!(
            %worker_id,
            unreported = ended,
            "worker restarted (a new incarnation): the attempts it doesn't report end lost once \
             the old one's lease is over (possibly out of memory)"
        );
        // The old incarnation's jobs: none will answer.
        self.connection_jobs_lost(
            worker_id,
            &format!("worker `{worker_id}` restarted before answering"),
        )
        .await
    }

    /// What a registering worker left open here from before: a replaced incarnation's, or the
    /// same process's (or one with nothing open here), whose journal decides what it never
    /// started (B240).
    pub(super) async fn reconcile(
        &mut self,
        register: &pb::Register,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let worker_id = &WorkerId::new(register.worker_id.as_str());
        let replaced = self
            .connections
            .get(worker_id)
            .is_some_and(|known| known.incarnation != register.incarnation_id);
        if replaced {
            return self.incarnation_replaced(register, now).await;
        }
        let reported = register
            .journal
            .iter()
            .map(|entry| entry.attempt_id.as_str())
            .collect();
        self.dispatcher
            .unreported_unstarted(worker_id, &reported)
            .await?;
        Ok(())
    }

    /// Accepts a registration that passed the checks: reconciles a replaced incarnation,
    /// records the worker, and decides on its journal.
    pub(super) async fn accept(
        &mut self,
        register: &pb::Register,
        now: Timestamp,
    ) -> Result<(pb::Registered, Vec<Outgoing>), CoreError> {
        let worker_id = &WorkerId::new(register.worker_id.as_str());
        self.reconcile(register, now).await?;
        let protocol = register
            .protocol
            .as_ref()
            .map(|p| format!("{}.{}", p.major, p.minor))
            .unwrap_or_default();
        // The queues it serves, as stored and shown: none configured is `default`.
        let queues = if register.queues.is_empty() {
            vec![crate::workers::DEFAULT_QUEUE.to_owned()]
        } else {
            register.queues.clone()
        };
        self.db
            .register_worker(
                &WorkerRegistration {
                    id: worker_id,
                    incarnation: &register.incarnation_id,
                    protocol_version: &protocol,
                    schedr_version: &register.schedr_version,
                    queues: &queues,
                    slots: register.slots,
                    watcher_slots: register.watcher_slots,
                    log_endpoint: &register.log_endpoint,
                },
                now,
            )
            .await?;
        // Only once its row is written: failing before, a worker this master didn't know stays
        // unknown (agy's review of M5.3i), nothing kept for it that nothing would forget.
        self.connect(register, now);
        self.record_node(register).await?;
        self.dispatcher
            .register(
                worker_id,
                &register.incarnation_id,
                &register.queues,
                register.slots,
                now,
            )
            .await?;
        self.dispatcher
            .set_watcher_slots(worker_id, register.watcher_slots);
        self.dispatcher
            .set_extensions(worker_id, offered_extensions(register));
        self.dispatcher
            .set_queue_depth(worker_id, register.queue_depth);
        // Failing, discovery's memory goes back as it was: the worker registers again with the
        // same reports, and a switch among them is seen again (B91).
        let memory = self.discovery.memory();
        let reported = self.report_roots(register, now).await;
        if reported.is_err() {
            self.discovery.restore(memory);
            self.sync_code();
        }
        let mut outgoing = reported?;
        let reported: Vec<String> = register
            .journal
            .iter()
            .map(|entry| entry.attempt_id.clone())
            .collect();
        self.dispatcher.reported(worker_id, &reported).await?;
        let mut decisions = Vec::with_capacity(register.journal.len());
        for entry in &register.journal {
            let (decision, cleanup_from, cancel) =
                self.journal_decision(worker_id, entry, now).await?;
            decisions.push(pb::JournalDecision {
                attempt_id: entry.attempt_id.clone(),
                decision: decision.into(),
                cleanup_from,
            });
            outgoing.extend(cancel);
        }
        let registered = pb::Registered {
            timing: Some(pb::Timing {
                heartbeat_interval_ms: millis(self.settings.heartbeat_interval),
                lease_timeout_ms: millis(self.settings.dispatch.lease_timeout),
                cancel_grace_ms: millis(self.settings.dispatch.cancel_grace),
            }),
            decisions,
            max_message_size: u64::try_from(self.settings.max_message_size).unwrap_or(u64::MAX),
            script_uses: root_uses(&self.script_uses_at(now)),
            // Read by `report_roots` just above (DN33).
            drained: self
                .dispatcher
                .workers()
                .get(register.worker_id.as_str())
                .is_some_and(|worker| worker.drained),
        };
        Ok((registered, outgoing))
    }

    pub(super) async fn journal_decision(
        &mut self,
        worker_id: &WorkerId,
        entry: &pb::JournalEntry,
        now: Timestamp,
    ) -> Result<(pb::AttemptDecision, u32, Option<Outgoing>), CoreError> {
        let hold = HoldId::parse(&entry.attempt_id);
        let Some(mut attempt) = self.db.attempt(hold.attempt()).await? else {
            return Ok((pb::AttemptDecision::Kill, 0, None));
        };
        let finished = entry.state == i32::from(pb::JournalState::Finished);
        // Only the current hold may have it back or go on with it (decision 535): a worker's
        // earlier hold, told `Kill` since, is another ID.
        let holder = hold == attempt.hold();
        if holder
            && attempt.worker_id.is_empty()
            && attempt.status.is_none()
            && self.db.cleanup_moved_from(&attempt.id).await?.as_ref() == Some(worker_id)
        {
            // A cleanup that ended while its worker was away, waiting to move: its
            // `Finished`, sent again, counts and the move is dropped (decision 282). Not
            // adopted: nothing of it runs any more.
            if finished {
                return Ok((pb::AttemptDecision::Continue, 0, None));
            }
            // One not ended, its cleanup still waiting for another worker: it gets it back,
            // adopted below, and cleans up itself, with every handle it holds, the master's or
            // not (B169). Whatever handles it holds (B304, the user's option A, extending
            // decision 308): told `Kill` instead, it reported the cleanup not needed (decision
            // 504) for a try still open, and every place a report settles an attempt had to
            // learn to ignore it.
            if self.take_back(&attempt, worker_id).await? {
                attempt.worker_id = worker_id.to_owned();
            }
        }
        if attempt.worker_id != worker_id || !holder {
            // Its cleanup moved from this worker, which may hold handles the master never got
            // (registered while it was cut off): it cleans those itself, and its result is
            // added to the attempt's (B169). One that ended is sent again for that. Only hold 0,
            // the task's own run, owes it (decision 535; agy's fifth review of B304).
            if hold.ran_the_task()
                && self.db.rest_owed_by(&attempt.id).await?.as_ref() == Some(worker_id)
            {
                if finished {
                    return Ok((pb::AttemptDecision::Continue, 0, None));
                }
                let known = self.known_handles(&attempt.id).await?;
                if entry.handles > known {
                    return Ok((pb::AttemptDecision::CleanRest, known, None));
                }
            }
            return Ok((pb::AttemptDecision::Kill, 0, None));
        }
        let (decision, outgoing) = match (attempt.status, finished) {
            // The master stored its result: the worker can forget it.
            (Some(_), true) => (pb::AttemptDecision::Ack, None),
            // The master ended it (lost, expired) while the worker still runs it.
            (Some(_), false) => (pb::AttemptDecision::Kill, None),
            // Still open: keep running (or send its `Finished` again). A cancel sent while
            // the worker was away was dropped, so it is sent again: the run's or the task's
            // (B43).
            (None, _) => {
                self.dispatcher.adopt(worker_id, &attempt.id, now).await?;
                let cancelling = self
                    .db
                    .run_tasks(&attempt.run_id)
                    .await?
                    .is_some_and(|run| run.cancels_instance(&attempt.instance_id));
                // A poke on a worker drained while it was away missed being moved.
                let moving = !cancelling
                    && self.db.worker_drained(worker_id).await?
                    && self.dispatcher.is_poke(worker_id, &attempt.id);
                let cancel = (cancelling || moving).then(|| Outgoing {
                    worker_id: worker_id.to_owned(),
                    message: pb::MasterMessage {
                        message: Some(master_message::Message::CancelAttempt(pb::CancelAttempt {
                            interrupted: moving,
                            // The hold it reported (decision 535): the attempt's current one.
                            attempt_id: entry.attempt_id.clone(),
                        })),
                        clock: None,
                    },
                    stream: None,
                });
                (pb::AttemptDecision::Continue, cancel)
            }
        };
        Ok((decision, 0, outgoing))
    }

    /// The registering worker's connection, as this master knows it from now; a process it
    /// replaces gone (its last word kept).
    pub(super) fn connect(&mut self, register: &pb::Register, now: Timestamp) {
        let worker_id = &WorkerId::new(register.worker_id.as_str());
        self.arrivals.process_is(
            worker_id,
            &register.incarnation_id,
            (self.steady)(now),
            self.unknown_hold(),
        );
        self.connections.insert(
            WorkerId::new(worker_id.to_owned()),
            Connection {
                incarnation: register.incarnation_id.clone(),
                newest: Some(register.connection),
                schedr_version: register.schedr_version.clone(),
                persisted: now,
                live: true,
                secret_storages: Some(crate::validate::WorkerStorages::of(register)),
                extensions: offered_extensions(register),
                watcher_hosts: Vec::new(),
                usage_at: None,
            },
        );
        // The registration stored no hosts: one of the replaced process's, handed over and not
        // yet written (or being written), is written over by these (agy's review of decision
        // note 64: else the new process's same report was skipped as unchanged).
        if let Some(writes) = &self.registry_writes {
            writes.hosts(worker_id, Vec::new());
        }
    }
}
