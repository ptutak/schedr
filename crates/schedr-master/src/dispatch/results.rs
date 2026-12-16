//! What workers report of their attempts: started, finished, rejected, a task ended, handles
//! added; the reads the round makes for them and a cut-off commit read back.

use super::*;
use schedr_model::{AttemptId, DagId, RunId, WorkerId};

use crate::workers::ExtensionRef;

/// What a round's results part reads before the core lock (M5.2cB3, decision 505): the queued
/// `Started`s' and `Finished`s' attempts and their runs. True until the batch writes, since only
/// the round moves runs forward (`InRound`); taken by the batch's transaction only (a fallback
/// after a failure reads afresh), each run on its first use only (one touched again in the same
/// transaction is read after its own writes).
#[derive(Debug, Default)]
pub struct ResultsReads {
    pub(super) attempts: BTreeMap<AttemptId, StoredAttempt>,
    pub(super) runs: BTreeMap<RunId, RunTasks>,
}

impl ResultsReads {
    /// The attempts `ids` name and the runs they belong to.
    ///
    /// # Errors
    ///
    /// [`DispatchError::Db`] if the database fails.
    pub async fn read(db: &Database, ids: &[&str]) -> Result<Self, DispatchError> {
        // By attempt: a hold's ID names its attempt (decision 535).
        let holds: Vec<HoldId> = ids.iter().map(|id| HoldId::parse(id)).collect();
        let attempt_ids: Vec<&AttemptId> = holds.iter().map(HoldId::attempt).collect();
        let ids = attempt_ids.as_slice();
        let mut reads = Self::default();
        if ids.is_empty() {
            return Ok(reads);
        }
        for attempt in db.attempts_by_ids(ids).await? {
            reads.attempts.insert(attempt.id.clone(), attempt);
        }
        // Their runs in one read (M5.2cB4).
        let runs: BTreeSet<&RunId> = reads.attempts.values().map(|a| &a.run_id).collect();
        let runs: Vec<&RunId> = runs.into_iter().collect();
        reads.runs = db.runs_tasks(&runs).await?;
        Ok(reads)
    }

    /// The attempts of `ids`, if every one was read (one missing may have arrived since).
    pub(super) fn attempts_of(
        &self,
        ids: &[&AttemptId],
    ) -> Option<BTreeMap<AttemptId, StoredAttempt>> {
        ids.iter()
            .all(|id| self.attempts.contains_key(*id))
            .then(|| {
                ids.iter()
                    .filter_map(|id| self.attempts.get(*id))
                    .map(|a| (a.id.clone(), a.clone()))
                    .collect()
            })
    }
}

/// What is done with the task results kept for a worker's attempts as it goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeptResults {
    /// They end the attempts.
    Used,
    /// The database refused one: left out, the attempts fail instead (else the worker could
    /// never be retired, nor the workers after it).
    Refused,
}

/// How a commit cut off by the time limit or a lost connection is read back: whether the work
/// is stored, checked at once, then every `interval` for up to `window`, since a server slow
/// enough to have cut it off may still be committing it (`read_back_window`,
/// `read_back_interval`). Never seen meanwhile: not stored (a stored round's attempts then
/// never left the master: taken back with their worker's return or loss, B240). The master
/// holds its lock meanwhile:
/// only after a commit cut off, a database incident.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadBack {
    /// How long it goes on.
    pub window: Duration,
    /// How often it checks (zero is taken as 1 ms).
    pub interval: Duration,
}

impl Default for ReadBack {
    /// For 3 s, every 500 ms.
    fn default() -> Self {
        Self {
            window: Duration::from_secs(3),
            interval: Duration::from_millis(500),
        }
    }
}

impl ReadBack {
    /// Whether the work is stored, by `stored` (true once it is).
    pub async fn stored<F, Fut>(self, mut stored: F) -> bool
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = bool>,
    {
        let interval = self.interval.max(Duration::from_millis(1));
        let deadline = tokio::time::Instant::now() + self.window;
        loop {
            if stored().await {
                return true;
            }
            if tokio::time::Instant::now() + interval > deadline {
                return false;
            }
            tokio::time::sleep(interval).await;
        }
    }
}

/// An attempt's end and result as `finished` says, with `error_summary` and `cleanup` as read.
/// Whether a `Finished` takes the common path of [`Dispatcher::finished_group`]: its worker's
/// own attempt, not ended, never moved, its whole result (not a rest), its code there.
/// How a `Started` says its task started: forked, or spawned (also when it doesn't say).
pub(super) fn start_method(started: &pb::Started) -> &'static str {
    match pb::StartMethod::try_from(started.start_method) {
        Ok(pb::StartMethod::Fork) => "fork",
        _ => "spawn",
    }
}

/// Whether `finished` repeats this worker's result already stored for `attempt` (sent again
/// before its acknowledgement came, M5.1d): acknowledged only, as [`Dispatcher::finished`]
/// would end up doing, without its reads and writes.
pub(super) fn is_repeat(
    attempt: &StoredAttempt,
    finished: &pb::Finished,
    worker_id: &WorkerId,
) -> bool {
    attempt.worker_id == worker_id
        && HoldId::parse(&finished.attempt_id) == attempt.hold()
        && attempt.status.is_some()
        && attempt.cleanup_moves == 0
        && !finished.cleanup.as_ref().is_some_and(|c| c.rest)
}

pub(super) fn is_common(
    attempt: &StoredAttempt,
    finished: &pb::Finished,
    worker_id: &WorkerId,
) -> bool {
    attempt.worker_id == worker_id
        && HoldId::parse(&finished.attempt_id) == attempt.hold()
        && attempt.status.is_none()
        && attempt.cleanup_moves == 0
        && !finished.cleanup.as_ref().is_some_and(|c| c.rest)
        && !CODE_GONE_ERRORS.contains(&finished.error_kind.as_str())
}

pub(super) fn ended(
    finished: &pb::Finished,
    status: AttemptStatus,
    error_summary: Option<String>,
    cleanup: Option<CleanupEnd>,
) -> (AttemptEnd, AttemptResult) {
    let output = (status == AttemptStatus::Success)
        .then(|| serde_json::from_slice(&finished.output_json).ok())
        .flatten();
    let end = AttemptEnd {
        status,
        exit_code: finished.exit_code,
        signal: finished.signal,
        // 0: not measured (a worker without `/proc`, or before 2.8).
        peak_memory_bytes: (finished.peak_memory_bytes > 0).then_some(finished.peak_memory_bytes),
        usage: finished.usage.map(|u| ProcessUsage {
            user_cpu_micros: u.user_cpu_micros,
            system_cpu_micros: u.system_cpu_micros,
            peak_rss_bytes: u.peak_rss_bytes,
            major_faults: u.major_faults,
            voluntary_context_switches: u.voluntary_context_switches,
            involuntary_context_switches: u.involuntary_context_switches,
        }),
        core_dumped: finished.core_dumped,
        duration_ms: finished.duration_ms,
        error_kind: non_empty(&finished.error_kind),
        error_summary,
        code_hash: non_empty(&finished.code_hash),
        cleanup,
    };
    let result = AttemptResult {
        status,
        error_kind: end.error_kind.clone(),
        output,
        outcome: non_empty(&finished.outcome),
        cleanup: end.cleanup.as_ref().map(|c| c.result),
    };
    (end, result)
}

/// A result's error summary, as stored.
pub(super) fn summary_of(finished: &pb::Finished) -> Option<String> {
    (!finished.error_summary_json.is_empty())
        .then(|| String::from_utf8_lossy(&finished.error_summary_json).into_owned())
}

/// A `Finished`'s cleanup, read.
pub(super) fn cleanup_end(
    cleanup: &pb::CleanupResult,
    worker_id: &WorkerId,
) -> Result<CleanupEnd, DispatchError> {
    Ok(CleanupEnd {
        result: cleanup_result_from_proto(cleanup.status).map_err(|e| {
            DispatchError::BadMessage {
                worker_id: worker_id.to_owned(),
                reason: e.to_string(),
            }
        })?,
        tries: cleanup.tries,
        duration_ms: cleanup.duration_ms,
        error_kind: non_empty(&cleanup.error_kind),
        error_summary: (!cleanup.error_summary_json.is_empty())
            .then(|| String::from_utf8_lossy(&cleanup.error_summary_json).into_owned()),
    })
}

/// Whether a worker's report says its cleanup ran ([`CleanupResult::ran`]): only then does it
/// stand for a cleanup waiting to move or moved (B304); none, one not needed (refused here,
/// decision 504) or a status this master doesn't know, not.
pub(super) fn cleanup_ran(cleanup: Option<&pb::CleanupResult>) -> bool {
    cleanup.is_some_and(|c| cleanup_result_from_proto(c.status).is_ok_and(CleanupResult::ran))
}

impl Dispatcher {
    /// When `started` began, received `now`: the worker's start in this master's time
    /// (M5.1m) turned into the wall clock `now` is on, never after `now`; `now` itself from an
    /// older worker, without its estimate, or on another master's timeline.
    pub(super) fn start_time(&self, started: &pb::Started, now: Timestamp) -> Timestamp {
        let Some(ms) = started.started_master_ms else {
            return now;
        };
        if started.started_timeline != crate::clock::timeline() {
            return now;
        }
        let Ok(at) = Timestamp::from_millisecond(ms) else {
            return now;
        };
        // How long ago in master time, the same span ago on the wall clock, both read now:
        // `now` was read earlier, before the lock and the transaction (Grok's review of M5.1m).
        let wall = self.wall.map_or(now, |wall| wall());
        let ago = (self.steady)(wall).duration_since(at);
        if ago.is_negative() {
            return now;
        }
        self.metrics.start_recorded.observe(ago.as_secs_f64());
        wall.checked_sub(ago).map_or(now, |start| start.min(now))
    }

    /// A worker reported `Started`. Returns a `CancelAttempt` if the attempt was taken back,
    /// ended or belongs to another worker.
    ///
    /// # Errors
    ///
    /// [`DispatchError::Db`] if the database fails.
    pub async fn started(
        &mut self,
        worker_id: &WorkerId,
        started: &pb::Started,
        now: Timestamp,
    ) -> Result<Option<Outgoing>, DispatchError> {
        let method = start_method(started);
        let at = self.start_time(started, now);
        // Its current hold only (decision 535): a worker's earlier hold of it is not it.
        let hold = HoldId::parse(&started.attempt_id);
        let attempt = self.db.attempt(hold.attempt()).await?;
        if let Some(attempt) = attempt.filter(|a| a.worker_id == worker_id && a.hold() == hold)
            && self.db.mark_started(&attempt.id, method, at).await?
        {
            // A start already recorded changes only the method: no witness of this write.
            if !attempt.started {
                self.witnesses.push((attempt.id.clone(), Witness::Started));
            }
            // It found a worker: who rejected it before doesn't matter any more.
            self.rejections.remove(&attempt.instance_id);
            self.code_missing.remove(&attempt.instance_id);
            self.wants.remove(&attempt.instance_id);
            return Ok(None);
        }
        Ok(Some(cancel(worker_id, &started.attempt_id)))
    }

    /// A turn's `Started`s together (M5.1d), as [`Self::started`] handles each: the attempts
    /// read in one query, their starts recorded in a statement for each start method. One that
    /// isn't this worker's, or is no longer running, is answered with a cancel.
    ///
    /// # Errors
    ///
    /// [`DispatchError::Db`] if the database fails: the caller's transaction rolls back, and
    /// the messages are handled one by one.
    pub async fn started_group(
        &mut self,
        worker_id: &WorkerId,
        group: &[pb::Started],
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, DispatchError> {
        self.started_batch(&[(worker_id, group)], now).await
    }

    /// What the round's results part read before the lock, for its batch's transaction.
    pub fn give_results_reads(&mut self, reads: ResultsReads) {
        self.results_reads = reads;
    }

    /// Drops what was read before the lock: past the batch's transaction (a fallback reads
    /// afresh).
    pub fn drop_results_reads(&mut self) {
        self.results_reads = ResultsReads::default();
    }

    /// `ids`' attempts: as read before the lock if every one was, else read now.
    pub(super) async fn batch_attempts(
        &self,
        ids: &[&AttemptId],
    ) -> Result<BTreeMap<AttemptId, StoredAttempt>, DispatchError> {
        if let Some(read) = self.results_reads.attempts_of(ids) {
            return Ok(read);
        }
        Ok(self
            .db
            .attempts_by_ids(ids)
            .await?
            .into_iter()
            .map(|a| (a.id.clone(), a))
            .collect())
    }

    /// Workers' `Started`s together (M5.2cB3: a round's batch, every worker's), as
    /// [`Self::started_group`] handles one worker's: the attempts read in one query, their
    /// starts recorded in a statement for each start method. One that isn't its sender's, or
    /// is no longer running, is answered to its sender with a cancel.
    ///
    /// # Errors
    ///
    /// [`DispatchError::Db`] if the database fails: the caller's transaction rolls back.
    pub async fn started_batch(
        &mut self,
        batch: &[(&WorkerId, &[pb::Started])],
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, DispatchError> {
        // By attempt; each start counts only from its attempt's current hold (decision 535).
        let holds: Vec<HoldId> = batch
            .iter()
            .flat_map(|(_, group)| group.iter().map(|s| HoldId::parse(&s.attempt_id)))
            .collect();
        let ids: Vec<&AttemptId> = holds.iter().map(HoldId::attempt).collect();
        // Read under the lock, not before it (Codex's review of M5.2c): a registration's
        // adoption may have started one meanwhile, and a start's witness of the commit
        // (`Witness::Started`) must say what this write changed.
        let attempts: BTreeMap<AttemptId, StoredAttempt> = self
            .db
            .attempts_by_ids(&ids)
            .await?
            .into_iter()
            .map(|a| (a.id.clone(), a))
            .collect();
        let theirs = |worker_id: &WorkerId, wire: &str| {
            let hold = HoldId::parse(wire);
            attempts
                .get(hold.attempt())
                .is_some_and(|a| a.worker_id == worker_id && a.hold() == hold)
        };
        // Each attempt's last start method, as one by one would leave it, and its first
        // `Started`'s time (a later one is kept by the database anyway).
        let mut methods: BTreeMap<AttemptId, (&str, Timestamp)> = BTreeMap::new();
        for &(worker_id, group) in batch {
            for started in group {
                if theirs(worker_id, &started.attempt_id) {
                    let at = self.start_time(started, now);
                    methods
                        .entry(HoldId::parse(&started.attempt_id).attempt().clone())
                        .and_modify(|(method, _)| *method = start_method(started))
                        .or_insert((start_method(started), at));
                }
            }
        }
        let mut running = BTreeSet::new();
        for method in ["fork", "spawn"] {
            let of: Vec<(&AttemptId, Timestamp)> = methods
                .iter()
                .filter(|&(_, (m, _))| *m == method)
                .map(|(id, (_, at))| (id, *at))
                .collect();
            running.extend(self.db.mark_started_many(&of, method).await?);
        }
        for id in &running {
            let attempt = &attempts[id];
            // A start already recorded changes only the method: no witness of this write.
            if !attempt.started {
                self.witnesses.push((attempt.id.clone(), Witness::Started));
            }
            // It found a worker: who rejected it before doesn't matter any more.
            self.rejections.remove(&attempt.instance_id);
            self.code_missing.remove(&attempt.instance_id);
            self.wants.remove(&attempt.instance_id);
        }
        Ok(batch
            .iter()
            .flat_map(|&(worker_id, group)| {
                group
                    .iter()
                    .filter(|s| {
                        !(running.contains(HoldId::parse(&s.attempt_id).attempt())
                            && theirs(worker_id, &s.attempt_id))
                    })
                    .map(move |s| cancel(worker_id, &s.attempt_id))
            })
            .collect())
    }

    /// Whether `worker_id` surely never started `attempt_id`, as its messages' echo says
    /// ([`crate::core::Arrivals::never_started`], B240).
    pub(super) fn never_started(&self, worker_id: &WorkerId, attempt: &StoredAttempt) -> bool {
        // Its current hold: a moved cleanup's is assigned under its own ID (decision 535).
        self.trust_unknown || self.arrivals.never_started(worker_id, &attempt.hold())
    }

    /// A worker rejected an assignment.
    ///
    /// # Errors
    ///
    /// [`DispatchError::BadMessage`] for an unknown reason, or [`DispatchError::Db`].
    pub async fn rejected(
        &mut self,
        in_round: &InRound,
        worker_id: &WorkerId,
        rejected: &pb::Rejected,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        let reaction = reject_reaction(rejected.reason).map_err(|e| DispatchError::BadMessage {
            worker_id: worker_id.to_owned(),
            reason: e.to_string(),
        })?;
        let hold = HoldId::parse(&rejected.attempt_id);
        let Some(attempt) = self.db.attempt(hold.attempt()).await? else {
            return Ok(());
        };
        // An earlier hold's refusal is not the current holder's (decision 535).
        if attempt.hold() != hold {
            return Ok(());
        }
        if attempt.moving && attempt.worker_id == worker_id && attempt.status.is_none() {
            return self
                .moved_cleanup_refused(&attempt, worker_id, rejected, now)
                .await;
        }
        if attempt.worker_id != worker_id || attempt.status.is_some() || attempt.started {
            return Ok(());
        }
        let reason = pb::RejectReason::try_from(rejected.reason)
            .map_or("unknown", |r| r.as_str_name())
            .trim_start_matches("REJECT_REASON_")
            .to_lowercase();
        self.metrics
            .rejections
            .get_or_create(&ReasonLabels { reason })
            .inc();
        self.workers.release(attempt.id.as_str());
        self.active.remove(&attempt.id);
        let run = self.db.run_tasks(&attempt.run_id).await?;
        let cancelling = run
            .as_ref()
            .is_some_and(|run| run.cancels_instance(&attempt.instance_id));
        if cancelling {
            // Never a try, and nothing runs again: the task is cancelled (B5).
            self.db
                .undo_assignment(&attempt.id, TaskInstanceState::Cancelled, None, None, now)
                .await?;
            self.execution
                .settle(in_round, &attempt.run_id, now)
                .await?;
            return Ok(());
        }
        // Given back from a queue: next into a free slot only (decision 509).
        if rejected.reason == i32::from(pb::RejectReason::Withdrawn) {
            self.withdrawn.insert(attempt.instance_id.clone());
        }
        // The workers that could run it: once each has rejected it, it is unschedulable.
        let task = run.as_ref().and_then(|run| run.dag.task(&attempt.task_id));
        let eligible: Option<Vec<WorkerId>> = run.as_ref().zip(task).map(|(run, task)| {
            let needs = Needs {
                extension: extension_of(task),
                services: &task.settings.services,
                ..self.needs(&run.dag, &task.settings.queue, &run.parse_version)
            };
            self.workers.eligible(needs).map(|w| w.id.clone()).collect()
        });
        // The service a "not ready" refusal names, to forget it once that service is back: the
        // agent's `extension `<name>`: why`, an extension task's own or one a Python task calls
        // (decision 536); a name the task doesn't use is none.
        let extension = task.and_then(|task| refused_service(task, &rejected.detail));
        let wants = run.as_ref().zip(task).map(|(run, task)| Wants {
            extension: extension_of(task).map(|(name, version)| ExtensionRef {
                name: name.to_owned(),
                version: version.to_owned(),
            }),
            services: task.settings.services.clone(),
            root: run.dag.location.root.clone(),
            queue: task.settings.queue.clone(),
            parse_version: run.parse_version.clone(),
        });
        let missing = Missing {
            code: false,
            extension,
            wants,
        };
        let (state, ready_at, reason) = match reaction {
            RejectReaction::Temporary => (TaskInstanceState::Queued, Some(now), None),
            RejectReaction::CodeNotThereYet => self.not_here(
                &attempt,
                rejected,
                Missing {
                    code: true,
                    ..missing
                },
                eligible.as_deref(),
                now,
            ),
            RejectReaction::WorkerSpecific => {
                self.not_here(&attempt, rejected, missing, eligible.as_deref(), now)
            }
        };
        self.db
            .undo_assignment(&attempt.id, state, ready_at, reason.as_deref(), now)
            .await?;
        self.note_given_back(&attempt, worker_id, &rejected.detail, now);
        Ok(())
    }

    /// The timeline line of an attempt a worker gave back, saying why (M5.3k).
    pub(super) fn note_given_back(
        &mut self,
        attempt: &StoredAttempt,
        worker_id: &WorkerId,
        detail: &str,
        now: Timestamp,
    ) {
        let why = if detail.is_empty() {
            "no reason given"
        } else {
            detail
        };
        let message = format!(
            "{worker_id} gave it back (try {}): {why}",
            attempt.try_number
        );
        self.note(crate::timeline::of_task(
            (&attempt.run_id, &attempt.task_id, attempt.map_index),
            Level::Warning,
            message,
            now,
        ));
    }

    /// A worker's task ended and its cleanup starts: the instance is `cleaning_up`, its
    /// attempt open until `Finished`, and the task's result kept, for a worker lost meanwhile
    /// (decision 229). Only from the worker it was assigned to (B46).
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn task_ended(
        &mut self,
        in_round: &InRound,
        worker_id: &WorkerId,
        result: &pb::Finished,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        let hold = HoldId::parse(&result.attempt_id);
        if let Some(attempt) = self.db.attempt(hold.attempt()).await?
            && attempt.worker_id == worker_id
            && attempt.hold() == hold
            && attempt.status.is_none()
        {
            self.db
                .set_task_result(&attempt.id, &result.encode_to_vec())
                .await?;
            self.execution
                .cleaning_up(
                    in_round,
                    &attempt.run_id,
                    &attempt.task_id,
                    attempt.map_index,
                    now,
                )
                .await?;
        }
        Ok(())
    }

    /// A worker reported `Finished`: stored once (only from the worker the attempt was assigned
    /// to, B46), and always acknowledged.
    ///
    /// # Errors
    ///
    /// [`DispatchError::BadMessage`] for an unknown status, or a database failure.
    pub async fn finished(
        &mut self,
        in_round: &InRound,
        worker_id: &WorkerId,
        finished: &pb::Finished,
        now: Timestamp,
    ) -> Result<Outgoing, DispatchError> {
        let status =
            attempt_status_from_proto(finished.status).map_err(|e| DispatchError::BadMessage {
                worker_id: worker_id.to_owned(),
                reason: e.to_string(),
            })?;
        let hold = HoldId::parse(&finished.attempt_id);
        if let Some(attempt) = self.db.attempt(hold.attempt()).await? {
            // A cleanup under way when its worker was cut off (decision 255), reported when it
            // came back, while the cleanup waits to move: it ran, so it counts and doesn't
            // move (decision 282). The worker ran the task too, if it is the first move: its
            // own result stands (see `kept` below). Only one that ran: not needed (the master
            // dropped its gate, or its process never started) it never ran, and the move still
            // waits (B304).
            let ran = cleanup_ran(finished.cleanup.as_ref());
            // Only the current hold ends it (decision 535): a worker's earlier hold, told `Kill`
            // since, reports under its own ID, whatever it says.
            let holder = hold == attempt.hold();
            let left_by_it = holder
                && attempt.worker_id.is_empty()
                && attempt.status.is_none()
                && ran
                && self.db.cleanup_moved_from(&attempt.id).await?.as_ref() == Some(worker_id);
            // The handles the master never got, cleaned by the worker its cleanup first moved
            // from (B169): added to the attempt's cleanup, ended or not. Said to be a rest, it
            // never counts as the whole cleanup, even from the attempt's worker now.
            let rest_only = finished.cleanup.as_ref().is_some_and(|c| c.rest);
            // Only a rest that ran (agy's review of B304: one not needed was added as the rest,
            // and the rest then owed by nobody), and only hold 0's, the task's own run's
            // (decision 308). Any report not from the current hold may be it: a sender is its
            // hold, not its worker (agy's fifth review: the worker given the moved cleanup
            // itself sent hold 0's whole cleanup, and it was dropped).
            if (rest_only || (!holder && !left_by_it))
                && ran
                && hold.ran_the_task()
                && let Some(rest) = &finished.cleanup
                && self.db.rest_owed_by(&attempt.id).await?.as_ref() == Some(worker_id)
            {
                let rest = cleanup_end(rest, worker_id)?;
                if self.db.add_rest_cleanup(&attempt.id, &rest).await? {
                    self.rest_cleaned(in_round, &attempt, &rest, now).await?;
                }
                return Ok(finished_ack(worker_id, &finished.attempt_id));
            }
            if rest_only {
                // Added already, or not this worker's to clean: ignored.
                return Ok(finished_ack(worker_id, &finished.attempt_id));
            }
            if (attempt.worker_id != worker_id || !holder) && !left_by_it {
                // Not its attempt (B46): only the worker it was assigned to ran it, as its
                // current holder (decision 534). Acknowledged so the sender stops resending,
                // never stored, as `Started` is refused.
                tracing::warn!(
                    %worker_id,
                    attempt_id = %finished.attempt_id,
                    owner = %attempt.worker_id,
                    "a worker reported the end of another worker's attempt; ignored"
                );
                return Ok(finished_ack(worker_id, &finished.attempt_id));
            }
            self.count_strike(&attempt, finished, status, now).await?;
            let mut error_summary = (!finished.error_summary_json.is_empty())
                .then(|| String::from_utf8_lossy(&finished.error_summary_json).into_owned());
            // Only for a result not stored yet (a repeated one is dropped anyway).
            if attempt.status.is_none()
                && CODE_GONE_ERRORS.contains(&finished.error_kind.as_str())
                && let Some(context) = self.changed_since(&attempt).await?
            {
                error_summary = Some(with_context(error_summary.as_deref(), &context));
            }
            let cleanup = finished
                .cleanup
                .as_ref()
                .map(|c| cleanup_end(c, worker_id))
                .transpose()?;
            // A cleanup that moved knows nothing of the task: its result is the kept one
            // (a refused one is reported as `result_not_stored`, and stands). Only hold 0, the
            // task's own run, ran the task; any later hold ran the cleanup alone (decision 535).
            let kept = if attempt.cleanup_moves > 0
                && !hold.ran_the_task()
                && finished.error_kind != RESULT_NOT_STORED
            {
                self.kept_result(&attempt).await?
            } else {
                None
            };
            let (end, result) = if let Some((kept, status)) = kept {
                ended(&kept, status, summary_of(&kept), cleanup)
            } else {
                ended(finished, status, error_summary, cleanup)
            };
            self.record(in_round, &attempt, &end, &result, now).await?;
        }
        Ok(finished_ack(worker_id, &finished.attempt_id))
    }

    /// Common `Finished`s, as one batch (see [`Self::finished_group`]).
    pub(super) async fn finish_common(
        &mut self,
        in_round: &InRound,
        common: &[(&WorkerId, &StoredAttempt, &pb::Finished)],
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        if common.is_empty() {
            return Ok(());
        }
        let mut ends = Vec::with_capacity(common.len());
        let mut results = Vec::with_capacity(common.len());
        let mut cleared = Vec::new();
        for &(worker_id, attempt, finished) in common {
            let status = attempt_status_from_proto(finished.status).map_err(|e| {
                DispatchError::BadMessage {
                    worker_id: WorkerId::new(worker_id.to_owned()),
                    reason: e.to_string(),
                }
            })?;
            // A wait step's success clears its strikes: the group's together, below, but
            // before any strike after it (Grok's review: two runs of one wait step, a success
            // then a struck failure, keep the strike, as one by one).
            if finished.wait_step && !finished.struck && status == AttemptStatus::Success {
                cleared.push(attempt);
            } else {
                if finished.wait_step && finished.struck {
                    self.clear_wait_steps(&std::mem::take(&mut cleared)).await?;
                }
                self.count_strike(attempt, finished, status, now).await?;
            }
            let cleanup = finished
                .cleanup
                .as_ref()
                .map(|c| cleanup_end(c, worker_id))
                .transpose()?;
            let (end, result) = ended(finished, status, summary_of(finished), cleanup);
            self.workers.release(attempt.id.as_str());
            self.active.remove(&attempt.id);
            ends.push(end);
            results.push((attempt, result));
        }
        let rows: Vec<(&AttemptId, &AttemptEnd)> = common
            .iter()
            .zip(&ends)
            .map(|((_, attempt, _), end)| (&attempt.id, end))
            .collect();
        self.clear_wait_steps(&cleared).await?;
        let recorded = self.db.end_attempts(&rows, now).await?;
        let mut by_run: BTreeMap<&RunId, Vec<(&TaskId, i32, &AttemptResult)>> = BTreeMap::new();
        for ((attempt, result), end) in results.iter().zip(&ends) {
            if recorded.contains(&attempt.id) {
                self.witnesses.push((attempt.id.clone(), Witness::Ended));
                self.metrics.attempt_ended(&end.status);
                by_run.entry(&attempt.run_id).or_default().push((
                    &attempt.task_id,
                    attempt.map_index,
                    result,
                ));
            }
        }
        // The runs moved forward together, their writes in a few statements (M5.2g).
        let runs: Vec<_> = by_run
            .into_iter()
            .map(|(run_id, results)| {
                let read = self.results_reads.runs.remove(run_id);
                (run_id, results, read)
            })
            .collect();
        let ids: Vec<&RunId> = runs.iter().map(|(run_id, _, _)| *run_id).collect();
        let done = self.execution.runs_finished(in_round, runs, now).await?;
        for (run_id, done) in ids.into_iter().zip(done) {
            self.stop(run_id, &done.stops).await?;
        }
        Ok(())
    }

    /// A turn's `Finished`s together (M4B.4, B184): the attempts read in one query, the
    /// common case (the worker's own attempt, not moved, its first result) ended in one
    /// statement, its outputs in another, each run read and moved forward once. Any other
    /// (a moved cleanup's, a rest, another worker's, code gone missing, a repeat) goes through
    /// [`Self::finished`] alone, first. Each is acknowledged.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if a message is malformed or the database fails: the caller's
    /// transaction rolls back, and the messages are handled one by one.
    pub async fn finished_group(
        &mut self,
        in_round: &InRound,
        worker_id: &WorkerId,
        group: &[pb::Finished],
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, DispatchError> {
        self.finished_batch(in_round, &[(worker_id, group)], now)
            .await
    }

    /// Workers' `Finished`s together (M5.2cB3: a round's batch, every worker's), as
    /// [`Self::finished_group`] handles one worker's: the attempts read in one query, the
    /// common case ended in one statement, its outputs in another, each run read and moved
    /// forward once; any other handled by [`Self::finished`] alone, in its place. Each is
    /// acknowledged to its sender.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if a message is malformed or the database fails: the caller's
    /// transaction rolls back.
    pub async fn finished_batch(
        &mut self,
        in_round: &InRound,
        batch: &[(&WorkerId, &[pb::Finished])],
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, DispatchError> {
        // By attempt: a hold's ID names its attempt (decision 535).
        let holds: Vec<HoldId> = batch
            .iter()
            .flat_map(|(_, group)| group.iter().map(|f| HoldId::parse(&f.attempt_id)))
            .collect();
        let ids: Vec<&AttemptId> = holds.iter().map(HoldId::attempt).collect();
        let attempts = self.batch_attempts(&ids).await?;
        // A repeat is a worker's second `Finished` for an attempt; another worker's is its own
        // (a moved cleanup's rest).
        let mut seen = BTreeSet::new();
        let mut common = Vec::new();
        for &(worker_id, group) in batch {
            for finished in group {
                let first = seen.insert((worker_id, finished.attempt_id.as_str()));
                match attempts.get(HoldId::parse(&finished.attempt_id).attempt()) {
                    Some(attempt) if first && is_common(attempt, finished, worker_id) => {
                        common.push((worker_id, attempt, finished));
                    }
                    // Gone, or a repeat: acknowledged only (as `finished` does).
                    None => {}
                    Some(_) if !first => {}
                    Some(attempt) if is_repeat(attempt, finished, worker_id) => {}
                    // In its place (Grok's review): what came before it stored first, so a
                    // mapped sibling's success before an uncommon failure stays a success, as
                    // one by one.
                    Some(_) => {
                        self.finish_common(in_round, &std::mem::take(&mut common), now)
                            .await?;
                        // It writes runs on its own reads: those read before the lock are no
                        // longer true (Codex's review of M5.2c).
                        self.results_reads.runs.clear();
                        self.finished(in_round, worker_id, finished, now).await?;
                    }
                }
            }
        }
        self.finish_common(in_round, &common, now).await?;
        Ok(batch
            .iter()
            .flat_map(|&(worker_id, group)| {
                group
                    .iter()
                    .map(move |f| finished_ack(worker_id, &f.attempt_id))
            })
            .collect())
    }

    /// The strikes of wait steps that succeeded cleared, as [`Self::count_strike`] does each:
    /// their DAGs read in one query, a statement for each DAG. A run that can't be read is
    /// left as `count_strike` leaves it.
    pub(super) async fn clear_wait_steps(
        &self,
        succeeded: &[&StoredAttempt],
    ) -> Result<(), DispatchError> {
        if succeeded.is_empty() {
            return Ok(());
        }
        let runs: BTreeSet<&RunId> = succeeded.iter().map(|a| &a.run_id).collect();
        let runs: Vec<&RunId> = runs.into_iter().collect();
        let dags = self.db.run_dag_ids(&runs).await.unwrap_or_default();
        let mut by_dag: BTreeMap<&DagId, BTreeSet<&str>> = BTreeMap::new();
        for attempt in succeeded {
            if let Some(dag_id) = dags.get(&attempt.run_id) {
                by_dag
                    .entry(dag_id)
                    .or_default()
                    .insert(attempt.task_id.as_str());
            }
        }
        for (dag_id, tasks) in by_dag {
            let tasks: Vec<&str> = tasks.into_iter().collect();
            self.db.clear_wait_steps(dag_id, &tasks).await?;
        }
        Ok(())
    }

    /// Counts how a wait step's attempt ended, the first time it is told (decision 338).
    pub(super) async fn count_strike(
        &self,
        attempt: &StoredAttempt,
        finished: &pb::Finished,
        status: AttemptStatus,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        if !finished.wait_step
            || attempt.status.is_some()
            || !(finished.struck || status == AttemptStatus::Success)
        {
            return Ok(());
        }
        let Some(dag) = self.db.run_dag(&attempt.run_id).await.ok().flatten() else {
            return Ok(());
        };
        let (dag_id, task_id) = (&dag.id, &attempt.task_id);
        if !finished.struck {
            self.db.clear_wait_step(dag_id, task_id).await?;
            return Ok(());
        }
        // The code it ran: an old attempt says nothing of what came since.
        let code = finished.code_hash.as_str();
        let limit = self.switch_off_after;
        if self
            .db
            .strike_wait_step((dag_id, task_id), limit, code, now)
            .await?
        {
            tracing::warn!(%dag_id, %task_id, "a wait step was switched off");
        }
        Ok(())
    }

    /// The cleanup of the handles the master never got, added to `attempt`'s (B169): the
    /// instance's cleanup result takes a failed or `ok` one, and a failure fails the run if it
    /// is still open; an ended `success` turns a yellow one (decision 309), logged as an error
    /// and counted.
    pub(super) async fn rest_cleaned(
        &self,
        in_round: &InRound,
        attempt: &StoredAttempt,
        rest: &CleanupEnd,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        if rest.result == CleanupResult::NotNeeded {
            return Ok(());
        }
        self.db
            .set_cleanup_result(&attempt.instance_id, rest.result, now)
            .await?;
        if !rest.result.fails_the_run() {
            return Ok(());
        }
        if let Some(dag_id) = self
            .db
            .mark_late_failure(&attempt.run_id, LATE_CLEANUP_FAILED)
            .await?
        {
            tracing::error!(
                %dag_id,
                run_id = %attempt.run_id,
                task_id = %attempt.task_id,
                attempt_id = %attempt.id,
                error_kind = rest.error_kind.as_deref().unwrap_or_default(),
                "a cleanup after the run's success failed: handles may be left behind; the run \
                 is a yellow success (late_cleanup_failed)"
            );
            self.metrics
                .run_late_failed(dag_id.as_str(), LATE_CLEANUP_FAILED);
            let error = rest
                .error_summary
                .as_deref()
                .map(schedr_db::notifications::readable);
            self.execution
                .late_cleanup_failed(in_round, &attempt.run_id, &attempt.task_id, error, now)
                .await?;
        }
        Ok(())
    }

    /// Handles an attempt registered, kept for a cleanup on another worker (decision 242). Only
    /// from the worker it is assigned to (B46), while it is open, and up to what an attempt
    /// may hold (decision 228); a handle that doesn't read is left out.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn handles_added(
        &mut self,
        worker_id: &WorkerId,
        added: &pb::HandlesAdded,
    ) -> Result<(), DispatchError> {
        let hold = HoldId::parse(&added.attempt_id);
        let Some(attempt) = self.db.attempt(hold.attempt()).await? else {
            return Ok(());
        };
        // The task's run registers handles: only its current hold's (agy's fourth review of
        // B304: a dying earlier hold's came in under a moved cleanup's).
        if attempt.worker_id != worker_id || attempt.hold() != hold || attempt.status.is_some() {
            return Ok(());
        }
        let handles: Option<Vec<String>> = added
            .handle_json
            .iter()
            .map(|json| {
                serde_json::from_slice::<CleanupHandle>(json).ok()?;
                String::from_utf8(json.clone()).ok()
            })
            .collect();
        let Some(handles) = handles else {
            tracing::warn!(
                %worker_id,
                attempt_id = %attempt.id,
                "a handle that doesn't read"
            );
            return Ok(());
        };
        let limit = MAX_CTX_MESSAGE_SIZE as usize;
        let fitted = self
            .db
            .add_cleanup_handles(&attempt.id, added.first, &handles, limit)
            .await?;
        if !fitted {
            tracing::warn!(
                %worker_id,
                attempt_id = %attempt.id,
                "more handles than an attempt may hold"
            );
        }
        Ok(())
    }

    /// Records a worker-specific rejection, or that the worker didn't have the code, and
    /// decides: `unschedulable` once every eligible worker said one or the other, and (if any
    /// said the code is missing) the code has been missing for the code wait; otherwise
    /// queued again, after [`CODE_RETRY_DELAY`] when the code was missing.
    pub(super) fn not_here(
        &mut self,
        attempt: &StoredAttempt,
        rejected: &pb::Rejected,
        Missing {
            code,
            extension,
            wants,
        }: Missing,
        eligible: Option<&[WorkerId]>,
        now: Timestamp,
    ) -> (TaskInstanceState, Option<Timestamp>, Option<String>) {
        let instance = &attempt.instance_id;
        let detail = (attempt.worker_id.clone(), rejected.detail.clone());
        if let Some(wants) = wants {
            self.wants.insert(instance.clone(), wants);
        }
        if code {
            let missing = self
                .code_missing
                .entry(instance.clone())
                .or_insert_with(|| CodeMissing {
                    since: (self.steady)(now),
                    by: BTreeMap::new(),
                    service: BTreeMap::new(),
                });
            if rejected.reason == i32::from(pb::RejectReason::ExtensionNotReady) {
                missing
                    .service
                    .insert(detail.0.clone(), (extension, rejected.service_readies));
                self.refusals_dirty = true;
            } else {
                missing.service.remove(&detail.0);
            }
            missing.by.insert(detail.0, detail.1);
        } else {
            // Its refusal for itself holds whatever comes back: no code or service refusal of
            // its own left to forget (agy's review: re-queued, the task would wait for good).
            if let Some(missing) = self.code_missing.get_mut(instance) {
                missing.by.remove(&detail.0);
                missing.service.remove(&detail.0);
                if missing.by.is_empty() {
                    self.code_missing.remove(instance);
                }
            }
            let by = self.rejections.entry(instance.clone()).or_default();
            by.insert(detail.0, detail.1);
        }
        let specific = self.rejections.get(instance);
        let missing = self.code_missing.get(instance);
        let said = |worker: &WorkerId| {
            specific.is_some_and(|r| r.contains_key(worker))
                || missing.is_some_and(|m| m.by.contains_key(worker))
        };
        // No eligible worker at all (none synced yet, say) isn't every one rejecting it.
        let everyone =
            eligible.is_none_or(|workers| !workers.is_empty() && workers.iter().all(said));
        // On the steady clock (B228): a wall clock stepping doesn't skip or stretch the wait.
        let waited = missing.map(|m| (self.steady)(now).duration_since(m.since));
        let code_due = waited.is_none_or(|waited| waited >= self.code_wait);
        if everyone && code_due {
            let mut reasons: Vec<String> = specific
                .into_iter()
                .flatten()
                .map(|(w, d)| format!("{w}: {d}"))
                .collect();
            reasons.extend(
                missing
                    .into_iter()
                    .flat_map(|m| &m.by)
                    .map(|(w, d)| format!("{w}: {d}")),
            );
            let service = rejected.reason == i32::from(pb::RejectReason::ExtensionNotReady);
            let reason = match (specific, waited) {
                (None, Some(waited)) if service => format!(
                    "the extension's service wasn't ready on any eligible worker after {} min ({})",
                    waited.as_mins(),
                    reasons.join("; ")
                ),
                (None, Some(waited)) => format!(
                    "the code is missing on every eligible worker after {} min ({})",
                    waited.as_mins(),
                    reasons.join("; ")
                ),
                _ => format!("every eligible worker rejected it ({})", reasons.join("; ")),
            };
            return (TaskInstanceState::Unschedulable, None, Some(reason));
        }
        if code {
            (
                TaskInstanceState::Queued,
                // Never none: a queued task without `ready_at` is never read as ready.
                Some(
                    now.checked_add(self.code_retry_delay)
                        .unwrap_or(Timestamp::MAX),
                ),
                Some(
                    if rejected.reason == i32::from(pb::RejectReason::ExtensionNotReady) {
                        format!("waiting for the extension's service: {}", rejected.detail)
                    } else {
                        format!("waiting for the code on the workers: {}", rejected.detail)
                    },
                ),
            )
        } else {
            (TaskInstanceState::Queued, Some(now), None)
        }
    }

    /// How the attempt's DAG changed since its run started, if it did: removed, moved to
    /// another file, or without the attempt's task.
    pub(super) async fn changed_since(
        &self,
        attempt: &StoredAttempt,
    ) -> Result<Option<String>, DbError> {
        let Some(run) = self.db.run_tasks(&attempt.run_id).await? else {
            return Ok(None);
        };
        let ran = &run.dag;
        let place = |l: &schedr_model::DagLocation| format!("{}:{}", l.root, l.path);
        // This DAG alone (B136: every DAG was read, an unrelated one that doesn't read too).
        let stored = self.db.stored_dag(&ran.id).await?;
        let now = stored
            .as_ref()
            .filter(|d| !d.removed)
            .and_then(|d| d.current.as_ref());
        let task = &attempt.task_id;
        Ok(match now {
            None => Some(format!(
                "DAG `{}` was removed from `{}` after this run started",
                ran.id,
                place(&ran.location)
            )),
            Some(now) if now.dag.location != ran.location => Some(format!(
                "DAG `{}` moved from `{}` to `{}` after this run started",
                ran.id,
                place(&ran.location),
                place(&now.dag.location)
            )),
            Some(now) if now.dag.task(task).is_none() => Some(format!(
                "task `{task}` was removed from DAG `{}` (`{}`) after this run started",
                ran.id,
                place(&ran.location)
            )),
            Some(_) => None,
        })
    }
}

/// The service a "not ready" refusal names, if `task` uses it: the agent's `extension
/// `<name>`: why`, an extension task's own or one its function calls (decision 536); a name the
/// task doesn't use is none. Read the same for a task's refusal and a trigger's.
pub(super) fn refused_service(task: &schedr_model::Task, detail: &str) -> Option<String> {
    let named = detail
        .strip_prefix("extension `")
        .and_then(|rest| rest.split_once('`'))
        .map(|(name, _)| name)?;
    let own = matches!(&task.kind, schedr_model::TaskKind::Extension { name, .. } if name == named);
    let called = task.settings.services.iter().any(|s| s.name == named);
    (own || called).then(|| named.to_owned())
}

/// A refusal's kind, for [`Dispatcher::not_here`]: the code (or the extension's service) not
/// there yet, or a worker-specific reason; the task's extension, if it is one's, and what it
/// needs of a worker.
pub(super) struct Missing {
    pub(super) code: bool,
    pub(super) extension: Option<String>,
    pub(super) wants: Option<Wants>,
}

/// An error summary (JSON text) with `context` before its message; a new one (`CodeChanged`)
/// without, keeping a summary that doesn't read as its text.
pub(super) fn with_context(summary: Option<&str>, context: &str) -> String {
    match summary.map(|s| (s, serde_json::from_str::<ErrorSummary>(s))) {
        Some((_, Ok(mut summary))) => {
            summary.message = format!("{context}: {}", summary.message);
            serde_json::to_string(&summary).unwrap_or_default()
        }
        Some((text, Err(_))) => ErrorSummary::json("CodeChanged", &format!("{context}: {text}")),
        None => ErrorSummary::json("CodeChanged", context),
    }
}
