//! The round: the tick, its parts, the commands and what follows them.

use super::{
    Applied, CONNECTION_ANSWER_MARGIN_MS, CoreError, Duration, InRound, MasterCore, Outgoing,
    SignedDuration, Timestamp, WorkerState, assign_parse, master_message, pb,
};
use schedr_model::WorkerId;

/// A part of a round, in the order a round runs them (`master_round_part_seconds`). The service
/// takes the core's lock for each on its own (decision 469).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundPart {
    /// Commands applied, and their follow-ups (drains, resumes).
    Commands,
    /// The scheduler's pass: runs created.
    Scheduler,
    /// Triggers given, moved or stopped.
    Triggers,
    /// Runs prepared, due retries queued.
    Prepare,
    /// Assignments expired, replaced incarnations' attempts ended.
    Expire,
    /// Cleanups, chained runs and assignments.
    Assign,
    /// Parse jobs past their time given again, lost workers forgotten.
    Rest,
}

impl RoundPart {
    /// Every part, in a round's order.
    pub const ALL: [Self; 7] = [
        Self::Commands,
        Self::Scheduler,
        Self::Triggers,
        Self::Prepare,
        Self::Expire,
        Self::Assign,
        Self::Rest,
    ];

    /// Its `part` label.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Commands => "commands",
            Self::Scheduler => "scheduler",
            Self::Triggers => "triggers",
            Self::Prepare => "prepare",
            Self::Expire => "expire",
            Self::Assign => "assign",
            Self::Rest => "rest",
        }
    }
}

impl MasterCore {
    /// The connections jobs past their time: lost (their answer, if any, went with a stream
    /// that ended).
    pub(super) async fn connection_jobs_overdue(
        &mut self,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let overdue: Vec<(String, WorkerId)> = self
            .connection_jobs
            .iter()
            .filter(|(_, (_, deadline))| *deadline <= (self.steady)(now))
            .map(|(job, (worker, _))| (job.clone(), worker.clone()))
            .collect();
        for (job_id, worker_id) in overdue {
            let why = format!("worker `{worker_id}` didn't answer in time");
            self.connection_job_lost(&job_id, &worker_id, why).await?;
        }
        Ok(())
    }

    /// One pass of the master's loop: commands, the scheduler, dispatching, parse jobs past
    /// their timeout, and workers past their lease.
    ///
    /// # Errors
    ///
    /// The first failure; what was done before it stays done, and the next tick goes on.
    pub(crate) async fn tick_in(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        let (outgoing, result) = self.tick_partial_in(in_round, now).await;
        result.map(|()| outgoing)
    }

    /// As [`Self::tick`], with the messages built before a failure: each is built after the
    /// write it stands for is stored, so they are delivered whatever comes after (B7: a cancel
    /// dropped with its failed round was sent again only when the worker reconnected).
    pub(crate) async fn tick_partial_in(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> (Vec<Outgoing>, Result<(), CoreError>) {
        let mut outgoing = Vec::new();
        let result = self.tick_into(in_round, &mut outgoing, now).await;
        (outgoing, result)
    }

    pub(super) async fn tick_into(
        &mut self,
        in_round: &InRound,
        outgoing: &mut Vec<Outgoing>,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        for part in RoundPart::ALL {
            self.round_part_in(in_round, part, now, outgoing).await?;
        }
        Ok(())
    }

    /// What the next assign part reads, read before the core lock (M5.2cA, decision 501).
    pub fn give_assign_reads(&mut self, reads: crate::dispatch::AssignReads) {
        self.dispatcher.give_reads(reads);
    }

    /// One part of a round, its messages into `outgoing` (each built after the write it stands
    /// for is stored). The service takes the core's lock for each part on its own, so a
    /// worker's turn gets in between them (decision 469); [`Self::tick`] runs them all.
    ///
    /// # Errors
    ///
    /// The part's failure: the round's later parts wait for the next round.
    pub(crate) async fn round_part_in(
        &mut self,
        in_round: &InRound,
        part: RoundPart,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), CoreError> {
        let started = std::time::Instant::now();
        let result = match part {
            RoundPart::Commands => self.round_commands(in_round, outgoing, now).await,
            RoundPart::Scheduler => (self.scheduler.pass(now).await)
                .map(|_| ())
                .map_err(CoreError::from),
            RoundPart::Triggers => {
                let from = outgoing.len();
                let passed = Box::pin(self.trigger_pass(now, outgoing)).await;
                // Sent only on the streams they were decided for (agy's fourteenth review of
                // M5.3j: delivered after the lock, an assignment landed on a newer stream or a
                // new process's, its run settled meanwhile).
                self.bind_to_streams(&mut outgoing[from..]);
                passed
            }
            RoundPart::Prepare => {
                (self.dispatcher.prepare(in_round, now, outgoing).await).map_err(CoreError::from)
            }
            RoundPart::Expire => {
                (self.dispatcher.expire_round(in_round, now).await).map_err(CoreError::from)
            }
            RoundPart::Assign => (self.dispatcher.assign_round(in_round, now, outgoing).await)
                .map_err(CoreError::from),
            RoundPart::Rest => self.round_rest(in_round, outgoing, now).await,
        };
        self.metrics.round_part_done(part.name(), started.elapsed());
        result
    }

    /// A round's commands applied, with their follow-ups (drains, resumes): the commands part
    /// whole, as [`Self::tick`] runs it; the service takes the lock for each command on its own
    /// (decision 483).
    pub(super) async fn round_commands(
        &mut self,
        in_round: &InRound,
        outgoing: &mut Vec<Outgoing>,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let pending = self.commands_to_apply(outgoing, now).await?;
        let mut failed = Ok(());
        for command in pending {
            failed = self
                .apply_command_in(in_round, command, outgoing, now)
                .await;
            if failed.is_err() {
                break;
            }
        }
        self.commands_done(outgoing, now).await;
        failed
    }

    /// The commands part's start: the script roots' uses sent, the round's commands read.
    ///
    /// # Errors
    ///
    /// [`CoreError`] if the database fails.
    pub async fn commands_to_apply(
        &mut self,
        outgoing: &mut Vec<Outgoing>,
        now: Timestamp,
    ) -> Result<Vec<schedr_db::commands::PendingCommand>, CoreError> {
        self.send_uses(outgoing, now);
        Ok(self.commander.pending().await?)
    }

    /// One command applied in its own transaction (decision 483), with its follow-ups: the
    /// connection jobs it sent timed, a drain's or resume's parse jobs moved. What a failed
    /// command kept (a commit whose answer was lost) gets its follow-ups too.
    ///
    /// # Errors
    ///
    /// [`CoreError`] if the database fails: the command stays pending, the round's later ones
    /// wait for the next round.
    pub(crate) async fn apply_command_in(
        &mut self,
        in_round: &InRound,
        pending: schedr_db::commands::PendingCommand,
        outgoing: &mut Vec<Outgoing>,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let mut applied = Applied::default();
        let result = self
            .commander
            .apply_one(
                in_round,
                pending,
                &self.scheduler,
                &mut self.dispatcher,
                &mut applied,
                now,
            )
            .await;
        outgoing.append(&mut applied.outgoing);
        for job in applied.connection_jobs.drain(..) {
            let deadline = (self.steady)(now)
                .checked_add(job.allowed + Duration::from_millis(CONNECTION_ANSWER_MARGIN_MS))
                .unwrap_or(now);
            self.connection_jobs
                .insert(job.job_id, (job.worker_id, deadline));
        }
        for (worker_id, drained) in std::mem::take(&mut applied.drained) {
            // The worker told, for its extensions' services (DN33).
            outgoing.push(Outgoing {
                worker_id: WorkerId::new(worker_id.clone()),
                message: pb::MasterMessage {
                    message: Some(master_message::Message::MaintenanceDrained(
                        pb::MaintenanceDrained { drained },
                    )),
                    clock: None,
                },
                stream: None,
            });
            let worker_id = WorkerId::from(worker_id);
            if drained {
                self.follow_drain(&worker_id, outgoing, now);
            } else {
                self.follow_resume(worker_id, outgoing, now).await;
            }
        }
        result.map_err(CoreError::from)
    }

    /// The commands part's end: overdue connection jobs marked lost, and the resumes whose
    /// follow-up failed tried again (B99), whether or not a command failed.
    pub async fn commands_done(&mut self, outgoing: &mut Vec<Outgoing>, now: Timestamp) {
        if let Err(error) = self.connection_jobs_overdue(now).await {
            tracing::warn!(%error, "overdue connection jobs not marked lost yet");
        }
        // A resume whose follow-up failed is tried again each round until it succeeds, or the
        // worker is drained again (B99).
        for worker_id in std::mem::take(&mut self.unresumed) {
            self.follow_resume(worker_id, outgoing, now).await;
        }
    }

    /// A drain's follow-up: the worker's parse jobs moved away.
    fn follow_drain(&mut self, worker_id: &WorkerId, outgoing: &mut Vec<Outgoing>, now: Timestamp) {
        self.unresumed.remove(worker_id);
        let moved = self.discovery.stop_parsing(worker_id, now);
        outgoing.extend(moved.into_iter().map(assign_parse));
    }

    /// A resume's follow-up: parse jobs given back to the worker.
    async fn follow_resume(
        &mut self,
        worker_id: WorkerId,
        outgoing: &mut Vec<Outgoing>,
        now: Timestamp,
    ) {
        if self
            .dispatcher
            .workers()
            .get(worker_id.as_str())
            .is_none_or(|w| w.state == crate::workers::WorkerState::Active)
        {
            // Not if the agent itself is draining (shutting down).
            match self.discovery.allow_parsing(&worker_id, now).await {
                Ok(jobs) => outgoing.extend(jobs.into_iter().map(assign_parse)),
                Err(error) => {
                    // Logged, not failing the round: the rest of it doesn't depend on it.
                    tracing::error!(
                        %worker_id,
                        %error,
                        "resumed worker's parse jobs not found: tried again next round"
                    );
                    self.unresumed.insert(worker_id);
                }
            }
        }
    }

    /// Whether `worker_id`, known here, has been silent for over the lease: since the later of its
    /// last handled message and its last arrived one.
    fn is_silent(&self, worker_id: &WorkerId, now: Timestamp) -> bool {
        let Some(connection) = self.connections.get(worker_id) else {
            return false;
        };
        let lease = SignedDuration::try_from(self.settings.dispatch.lease_timeout)
            .unwrap_or(SignedDuration::MAX);
        let heard = connection.heard;
        let seen = self
            .arrivals
            .last(worker_id)
            .map_or(heard, |a| a.max(heard));
        (self.steady)(now).duration_since(seen) > lease
    }

    /// The rule of a worker's loss (B371): it is judged lost only once nothing answers it any
    /// more. Its session goes first, then its last word is read again: a stream's reader notes
    /// an arrival before it answers, and answers only a current session, so a worker answered
    /// meanwhile (its cutoff moved on) is seen here. It is disconnected then, and connects
    /// again; silent still, it is lost.
    pub(super) async fn lose_if_silent(
        &mut self,
        in_round: &InRound,
        worker_id: &WorkerId,
        outgoing: &mut Vec<Outgoing>,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let was_live = self.not_live(worker_id);
        if self.is_silent(worker_id, now) {
            return self
                .forget(in_round, worker_id, WorkerState::Lost, now, outgoing)
                .await;
        }
        if was_live {
            self.db
                .set_worker_state(worker_id, WorkerState::Disconnected, now)
                .await?;
        }
        Ok(())
    }

    /// A round's last part: parse jobs past their time given again, lost workers forgotten.
    pub(super) async fn round_rest(
        &mut self,
        in_round: &InRound,
        outgoing: &mut Vec<Outgoing>,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let expired = self.discovery.jobs_mut().expire(now);
        outgoing.extend(expired.into_iter().map(assign_parse));
        let silent: Vec<WorkerId> = self
            .connections
            .keys()
            .filter(|id| self.is_silent(id, now))
            .cloned()
            .collect();
        for worker_id in silent {
            self.lose_if_silent(in_round, &worker_id, outgoing, now)
                .await?;
        }
        // The runs started and the events posted since, announced (RUN_STARTED, EVENT_POSTED,
        // M5.2i8).
        self.announce_runs(now).await?;
        self.announce_events(now).await
    }
}
