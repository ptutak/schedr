//! Attempts whose worker went: expired, a replaced incarnation's, a lost worker's, taken back;
//! cleanups moved to another worker.

use super::*;
use schedr_model::{AttemptId, WorkerId};

/// A cleanup standing in when the task's is gone from its DAG.
pub(super) const fn no_cleanup() -> TaskCleanup {
    TaskCleanup {
        run: CleanupRun::Python,
        timeout_ms: None,
        retries: 0,
        retry_delay_ms: 0,
        handles: None,
        anywhere: false,
    }
}

/// The cleanup of an attempt whose worker is gone: it didn't run, or not to its end, and that
/// fails the run (decision 220).
pub(super) fn cleanup_not_run(worker_id: &WorkerId, wanted: &TaskCleanup) -> CleanupEnd {
    let message = if wanted.anywhere {
        format!(
            "the cleanup didn't run to its end: worker `{worker_id}` is gone, the last of {} it \
             may be moved to",
            wanted.retries.saturating_add(1)
        )
    } else {
        format!(
            "the cleanup didn't run to its end: worker `{worker_id}` is gone; with \
             `cleanup_anywhere=True` it runs on another worker"
        )
    };
    CleanupEnd {
        result: CleanupResult::WorkerLost,
        tries: 0,
        duration_ms: 0,
        error_kind: Some("worker_lost".to_owned()),
        error_summary: Some(ErrorSummary::json("WorkerLost", &message)),
    }
}

/// The error summary of an attempt that was running when its worker's agent restarted (the
/// agent doesn't report it again: it may have been killed for using too much memory).
pub(super) fn restarted_summary(worker_id: &WorkerId) -> String {
    ErrorSummary::json(
        "WorkerRestarted",
        &format!("worker `{worker_id}` restarted while the attempt ran (possibly out of memory)"),
    )
}

/// The error summary of an attempt whose worker was lost (no sign of life for the lease).
pub(super) fn not_started_summary(worker_id: &WorkerId) -> String {
    ErrorSummary::json(
        "WorkerLeft",
        &format!("worker `{worker_id}` left before starting the attempt: it runs again"),
    )
}

pub(super) fn maybe_started_summary(worker_id: &WorkerId) -> String {
    ErrorSummary::json(
        "WorkerLost",
        &format!(
            "worker `{worker_id}` stopped answering after the attempt was sent to it, and may \
             have started it (its start not heard)"
        ),
    )
}

pub(super) fn lost_summary(worker_id: &WorkerId) -> String {
    ErrorSummary::json(
        "WorkerLost",
        &format!(
            "worker `{worker_id}` stopped answering while the attempt ran (its pod or node \
             gone, or out of memory)"
        ),
    )
}

impl Dispatcher {
    /// A round's part: assignments past their worker's echo expired, replaced incarnations'
    /// attempts ended.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn expire_round(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        self.expire(in_round, now).await?;
        self.end_replaced(in_round, now).await?;
        Ok(())
    }

    /// Takes back assignments the worker's echo shows it never started (B240): a message from
    /// it named the assignment's number as handled, with no `Started` (or `Finished`) before.
    /// They end `assignment_expired` and their tasks run again without using a retry; a moved
    /// cleanup never started goes on waiting for another worker. One not known unstarted
    /// stays: its worker hasn't handled it yet (it does, in order), or its lease runs out
    /// ([`Self::worker_lost`] decides), or it registers again (its journal decides,
    /// [`Self::unreported_unstarted`]). Returns how many attempts ended.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn expire(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> Result<usize, DispatchError> {
        // Adopted attempts whose start wasn't recorded are kept while a worker holds them.
        let workers = &self.workers;
        self.adopted_unrecorded
            .retain(|attempt| workers.all().any(|w| w.attempts.contains(attempt)));
        // Nor those of a worker that may come back (F14): nothing of its stream is known.
        let coming_back = self.may_come_back();
        let unstarted = self
            .db
            .unstarted_attempts(Timestamp::MAX, &coming_back, u32::MAX)
            .await?;
        let cleanups = self
            .db
            .unstarted_cleanups(Timestamp::MAX, &coming_back, u32::MAX)
            .await?;
        let mut expired = Vec::new();
        let mut taken_back = Vec::new();
        for (attempt, cleanup) in unstarted
            .into_iter()
            .map(|a| (a, false))
            .chain(cleanups.into_iter().map(|a| (a, true)))
        {
            if self.adopted_unrecorded.contains(&attempt.id)
                || !self.never_started(&attempt.worker_id, &attempt)
            {
                continue;
            }
            if cleanup {
                taken_back.push(attempt);
            } else if expired.len() < self.rounds.expiries {
                expired.push(attempt);
            }
        }
        for attempt in &taken_back {
            self.take_back_cleanup(attempt, "its worker didn't start it in time", now)
                .await?;
        }
        for attempt in &expired {
            let end = AttemptEnd::by_master(AttemptStatus::AssignmentExpired);
            let result = by_master(AttemptStatus::AssignmentExpired);
            // Whole or not at all, memory with it (B49): ending the attempt and moving its
            // task are separate writes, and the slot is freed in memory before them.
            self.whole(async |dispatcher| {
                dispatcher
                    .record(in_round, attempt, &end, &result, now)
                    .await
            })
            .await?;
        }
        Ok(expired.len())
    }

    /// From when, in master time, nothing has answered a process last heard `word` (decision note
    /// 133): not known, from `now`; no earlier than a deposed master's last answers (B373).
    fn unanswered_from(&self, word: Option<Timestamp>, now: Timestamp) -> Timestamp {
        word.unwrap_or_else(|| (self.steady)(now))
            .max(self.arrivals.deposed_until())
    }

    /// A worker's agent restarted (a new incarnation), before its stream replaces the old
    /// one's: the attempts the old process may run and the new one doesn't report are marked,
    /// and end `lost` with a `WorkerRestarted` error summary once the old incarnation's lease
    /// is over in master time (decision 443, B230: the old process may still run them
    /// meanwhile; see [`Self::end_replaced`]), each using a retry, as for a lost worker (the
    /// crash may have been the task's own; see archive/PROJECT.md, Worker lifecycle). Those
    /// are the started ones, and the unstarted ones the old stream's echo doesn't show it
    /// never started (B240: its `Started` may have been lost with its stream). Those it shows
    /// never started are taken back now, without using a retry; a moved cleanup among them
    /// waits for another worker. Returns how many were marked.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn incarnation_replaced(
        &mut self,
        worker_id: &WorkerId,
        reported: &BTreeSet<&str>,
        now: Timestamp,
    ) -> Result<usize, DispatchError> {
        let mut left = Vec::new();
        let mut never = Vec::new();
        for attempt in self.db.open_attempts(Some(worker_id)).await? {
            // One held already is an earlier process's, its hold counted from that one's word
            // (agy's review of R1.5.2j: a crash-looping worker moved it on for ever).
            if attempt.held || reported.contains(attempt.hold().to_string().as_str()) {
                continue;
            }
            // Not started here: the task never heard starting, or a moved cleanup assigned
            // here and not started (the task's own start was elsewhere).
            if (!attempt.started || attempt.moving) && self.never_started(worker_id, &attempt) {
                never.push(attempt);
            } else {
                left.push(attempt.id);
            }
        }
        self.db.mark_replaced(&left, now).await?;
        // Its process is the worker's current one still: the new one is recorded after this.
        let word = self.arrivals.own_word(worker_id);
        let since = self.unanswered_from(word, now);
        // Newly marked, each of them: what memory has is an earlier hold's (agy's review).
        for attempt_id in &left {
            self.replaced_since.insert(attempt_id.clone(), since);
        }
        self.take_backs
            .extend(never.into_iter().map(|a| (worker_id.to_owned(), a.id)));
        Ok(left.len())
    }

    /// What registrations found never started (`take_backs`), taken back: each that is still
    /// open, still its worker's and still not started (or a moved cleanup's), read afresh.
    /// One the database fails on stays for the next round.
    pub(super) async fn take_back_found(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        while let Some((worker_id, attempt_id)) = self.take_backs.first().cloned() {
            let attempt = self.db.attempt(&attempt_id).await?;
            if let Some(attempt) = attempt.filter(|a| {
                a.status.is_none() && a.worker_id == worker_id && (!a.started || a.moving)
            }) {
                self.take_back_unstarted(in_round, &attempt, now).await?;
            }
            self.take_backs.remove(0);
        }
        Ok(())
    }

    /// Whether a registration left attempts for the round to take back.
    #[must_use]
    pub fn takes_back(&self) -> bool {
        !self.take_backs.is_empty()
    }

    /// Takes back `attempt`, which its worker never started (B240): a moved cleanup waits for
    /// another worker; a task's attempt ends `assignment_expired`, its task queued again
    /// without using a retry (B17).
    pub(super) async fn take_back_unstarted(
        &mut self,
        in_round: &InRound,
        attempt: &StoredAttempt,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        if attempt.moving {
            return self
                .take_back_cleanup(attempt, "its worker didn't start it in time", now)
                .await;
        }
        let status = AttemptStatus::AssignmentExpired;
        let end = AttemptEnd {
            error_summary: Some(not_started_summary(&attempt.worker_id)),
            ..AttemptEnd::by_master(status)
        };
        // Whole or not at all, memory with it (B49).
        self.whole(async |dispatcher| {
            dispatcher
                .record(in_round, attempt, &end, &by_master(status), now)
                .await
        })
        .await
    }

    /// The same process registered again (a stream broken, the worker running on): its
    /// journal holds every assignment it accepted, so one not started and not in it never
    /// started there, and is taken back by the next round (B240, decision 505; what its old
    /// stream still carries, it drops). Not one held for a replaced incarnation (decision 443):
    /// this process's journal can't know what only the old one accepted, which may run it; it
    /// ends `lost` once the old lease is over (B260). Returns how many.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn unreported_unstarted(
        &mut self,
        worker_id: &WorkerId,
        reported: &BTreeSet<&str>,
    ) -> Result<usize, DispatchError> {
        let open = self.db.open_attempts(Some(worker_id)).await?;
        // What ended while it was away is none of its work any more: a loss stored, its commit's
        // answer lost, was put back in memory (agy's review of B371).
        let held = open.iter().map(|a| &a.id).collect();
        self.workers.keep_only(worker_id, &held);
        let unstarted: Vec<StoredAttempt> = open
            .into_iter()
            // Its current hold reported: a worker's earlier hold is another ID (decision 535).
            .filter(|a| {
                !a.held
                    && (!a.started || a.moving)
                    && !reported.contains(a.hold().to_string().as_str())
            })
            .collect();
        let found = unstarted.len();
        self.take_backs
            .extend(unstarted.into_iter().map(|a| (worker_id.to_owned(), a.id)));
        Ok(found)
    }

    /// The attempts `worker_id`'s journal reports at its registration: alive there, none of
    /// its own is held for a replaced incarnation any more (Grok's review of decision 443: one
    /// told to continue was still ended when the hold ran out). Another worker's, which its
    /// journal can't keep, stays held.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn reported(
        &mut self,
        worker_id: &WorkerId,
        attempt_ids: &[String],
    ) -> Result<(), DispatchError> {
        if attempt_ids.is_empty() {
            return Ok(());
        }
        let own: Vec<AttemptId> = self
            .db
            .open_attempts(Some(worker_id))
            .await?
            .into_iter()
            // Its current hold reported (decision 535).
            .filter(|attempt| attempt_ids.contains(&attempt.hold().to_string()))
            .map(|attempt| attempt.id)
            .collect();
        // After a restart the hold isn't in memory yet: cleared in the database all the same.
        self.db.clear_replaced(&own).await?;
        for id in &own {
            self.replaced_since.remove(id);
        }
        Ok(())
    }

    /// Ends `lost` the attempts a replaced incarnation left behind whose lease is over in master
    /// time (decision 443), each whole or not at all; a kept result the database refuses is
    /// dropped, as for a lost worker. Returns how many ended.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn end_replaced(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> Result<usize, DispatchError> {
        let left = self.db.replaced_attempts().await?;
        let steady = (self.steady)(now);
        let first_seen = self.unanswered_from(None, now);
        self.replaced_since.retain(|id, _| left.contains(id));
        let mut ended = 0;
        for attempt_id in left {
            let since = *self
                .replaced_since
                .entry(attempt_id.clone())
                .or_insert(first_seen);
            if !self.no_hold && steady.duration_since(since) < self.lease {
                continue;
            }
            let Some(attempt) = self.db.attempt(&attempt_id).await? else {
                continue;
            };
            // A moved cleanup never heard starting there: the old process has stopped, so it
            // waits for another worker again, no move used (Grok's review of decision 443: ended
            // `lost` with no move left, it never ran).
            if attempt.moving {
                // The mark goes with its worker, in one statement: cleared apart, a failure
                // between left the cleanup on a worker gone for good (agy's review of B374).
                self.take_back_cleanup(&attempt, "its worker restarted before starting it", now)
                    .await?;
                self.replaced_since.remove(&attempt_id);
                ended += 1;
                continue;
            }
            let summary = restarted_summary(&attempt.worker_id);
            // `end_lost` clears the mark with it: a cleanup moved stays open, and mustn't be
            // moved again a lease later (Grok's review).
            let done = self
                .whole(async |dispatcher| {
                    dispatcher
                        .end_lost(in_round, &attempt, summary.clone(), KeptResults::Used, now)
                        .await
                })
                .await;
            match done {
                Err(error) if error.is_data_fault() => {
                    tracing::error!(%attempt_id, %error, "a kept result the database refuses");
                    self.whole(async |dispatcher| {
                        dispatcher
                            .end_lost(
                                in_round,
                                &attempt,
                                summary.clone(),
                                KeptResults::Refused,
                                now,
                            )
                            .await
                    })
                    .await?;
                }
                done => done?,
            }
            self.replaced_since.remove(&attempt_id);
            ended += 1;
        }
        self.metrics
            .replaced_held
            .set(i64::try_from(self.replaced_since.len()).unwrap_or(i64::MAX));
        Ok(ended)
    }

    /// A worker is lost or gone: its started attempts end `lost` with a `WorkerLost` error
    /// summary (each uses a retry), the ones it never started `assignment_expired` with a
    /// `WorkerLeft` one (queued again, no retry), and it is forgotten.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn worker_lost(
        &mut self,
        in_round: &InRound,
        worker_id: &WorkerId,
        results: KeptResults,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        // Whole or not at all, memory with it (B49): the worker is forgotten in memory first.
        self.whole(async |dispatcher| {
            dispatcher
                .forget_worker(in_round, worker_id, results, now)
                .await
        })
        .await
    }

    pub(super) async fn forget_worker(
        &mut self,
        in_round: &InRound,
        worker_id: &WorkerId,
        results: KeptResults,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        self.workers.remove(worker_id.as_str());
        self.away.remove(worker_id);
        // Its refusals go with it (agy's review of M5.2i13: kept, they were scanned each round
        // and named in reasons for good; back, it registers anew and all are forgotten anyway).
        self.forget_refusals_of(worker_id);
        let open = self.db.open_attempts(Some(worker_id)).await?;
        // A replaced incarnation's, its process perhaps running on though the new one is gone:
        // `end_replaced` alone ends them, once its lease is over (B374).
        for attempt in open.into_iter().filter(|a| !a.held) {
            if attempt.started && !attempt.moving {
                self.end_lost(in_round, &attempt, lost_summary(worker_id), results, now)
                    .await?;
                continue;
            }
            // Not heard starting: if the worker said it had handled the assignment and no start
            // came before, it never started there (B240). Otherwise it may run there, its
            // `Started` held up on the way (a one-way cut): as a started one, `lost` using a
            // retry, its cleanup moving if it may (B234), the worker running on with an
            // ordinary task (decision 252).
            if !self.never_started(worker_id, &attempt) {
                self.end_lost(
                    in_round,
                    &attempt,
                    maybe_started_summary(worker_id),
                    results,
                    now,
                )
                .await?;
                continue;
            }
            // A moved cleanup never started there waits for another worker.
            if attempt.moving {
                self.take_back_cleanup(&attempt, "its worker was lost before starting it", now)
                    .await?;
                continue;
            }
            // Taken back like an expired assignment, queued again without using a retry (B17).
            self.note(crate::timeline::of_task(
                (&attempt.run_id, &attempt.task_id, attempt.map_index),
                Level::Warning,
                format!("{worker_id} was lost before starting it: given out again, no try used"),
                now,
            ));
            let status = AttemptStatus::AssignmentExpired;
            let end = AttemptEnd {
                error_summary: Some(not_started_summary(worker_id)),
                ..AttemptEnd::by_master(status)
            };
            self.record(in_round, &attempt, &end, &by_master(status), now)
                .await?;
        }
        Ok(())
    }

    /// Ends a started attempt whose worker can't report it any more: with the task's result if
    /// its process's end was reported (decision 229: it isn't run again), else `lost`, with
    /// `summary`. Its cleanup, if the task has one, didn't run (decision 220).
    pub(super) async fn end_lost(
        &mut self,
        in_round: &InRound,
        attempt: &StoredAttempt,
        summary: String,
        results: KeptResults,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        // Ended or moved here, a replaced incarnation's hold on it is over (Grok's review of
        // decision 443: a lost worker's moved cleanup moved again). When it began is forgotten
        // once this is committed, by `end_replaced`: rolled back, the hold doesn't count anew.
        self.db
            .clear_replaced(std::slice::from_ref(&attempt.id))
            .await?;
        // Its message, not the summary's JSON (agy's review of M5.3k).
        let why = ErrorSummary::message_of(&summary);
        self.note(crate::timeline::of_task(
            (&attempt.run_id, &attempt.task_id, attempt.map_index),
            Level::Error,
            format!("its worker was lost (try {}): {why}", attempt.try_number),
            now,
        ));
        if results == KeptResults::Refused && attempt.result_kept {
            return self.end_refused(in_round, attempt, now).await;
        }
        let task_cleanup = self.task_cleanup(attempt).await?;
        let kept = self.kept_result(attempt).await?;
        if let Some(wanted) = &task_cleanup
            && wanted.anywhere
            && attempt.cleanup_moves <= wanted.retries
        {
            // Lost during its cleanup (the task's end reported, or a cleanup moved already):
            // only cleanup tries can be left there, cancelled by default at their barrier.
            let task_ended = kept.is_some() || attempt.moving;
            return self
                .move_cleanup(in_round, attempt, (&summary, task_ended), now)
                .await;
        }
        let cleanup = task_cleanup
            .as_ref()
            .map(|wanted| cleanup_not_run(&attempt.worker_id, wanted));
        let (end, result) = if let Some((finished, status)) = kept {
            ended(&finished, status, summary_of(&finished), cleanup)
        } else {
            let result = AttemptResult {
                cleanup: cleanup.as_ref().map(|c| c.result),
                ..by_master(AttemptStatus::Lost)
            };
            let end = AttemptEnd {
                error_summary: Some(summary),
                cleanup,
                ..AttemptEnd::by_master(AttemptStatus::Lost)
            };
            (end, result)
        };
        self.record(in_round, attempt, &end, &result, now).await
    }

    /// Ends an attempt whose kept result the database refuses, as a refused `Finished` is
    /// (B106): failed, not retried, the same data would be refused again.
    pub(super) async fn end_refused(
        &mut self,
        in_round: &InRound,
        attempt: &StoredAttempt,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        let wanted = self.task_cleanup(attempt).await?.unwrap_or_else(no_cleanup);
        let cleanup = cleanup_not_run(&attempt.worker_id, &wanted);
        let kind = RESULT_NOT_STORED.to_owned();
        let result = AttemptResult {
            error_kind: Some(kind.clone()),
            cleanup: Some(cleanup.result),
            ..by_master(AttemptStatus::Failed)
        };
        let end = AttemptEnd {
            error_kind: Some(kind),
            error_summary: Some(ErrorSummary::json(
                "ResultNotStored",
                "the task's result couldn't be stored, and its worker is gone",
            )),
            cleanup: Some(cleanup),
            ..AttemptEnd::by_master(AttemptStatus::Failed)
        };
        self.record(in_round, attempt, &end, &result, now).await
    }

    /// The cleanup of the attempt's task.
    pub(super) async fn task_cleanup(
        &self,
        attempt: &StoredAttempt,
    ) -> Result<Option<TaskCleanup>, DispatchError> {
        let run = self.db.run_tasks(&attempt.run_id).await?;
        Ok(run.and_then(|run| run.dag.task(&attempt.task_id)?.cleanup.clone()))
    }

    /// The task's result kept for an attempt, and its status.
    pub(super) async fn kept_result(
        &self,
        attempt: &StoredAttempt,
    ) -> Result<Option<(pb::Finished, AttemptStatus)>, DispatchError> {
        Ok(self
            .db
            .task_result(&attempt.id)
            .await?
            .and_then(|bytes| pb::Finished::decode(bytes.as_slice()).ok())
            .and_then(|finished| {
                let status = attempt_status_from_proto(finished.status).ok()?;
                Some((finished, status))
            }))
    }

    /// Moves an attempt's cleanup off a lost worker (`cleanup_anywhere`, decision 243): the
    /// attempt stays open, its instance `cleaning_up`, the task `lost` unless it reported its
    /// end, and a later round gives it to another worker.
    pub(super) async fn move_cleanup(
        &mut self,
        in_round: &InRound,
        attempt: &StoredAttempt,
        (summary, task_ended): (&str, bool),
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        self.workers.release(attempt.id.as_str());
        let lost = pb::Finished {
            attempt_id: attempt.id.as_str().to_owned(),
            status: pb::AttemptStatus::Lost.into(),
            error_summary_json: summary.as_bytes().to_vec(),
            ..pb::Finished::default()
        };
        // A worker only cut off is stopping the task meanwhile (decision 256): the cleanup
        // waits for it. Lost during the cleanup, no task is left there, and a try of the
        // cleanup runs only on the master's `go` within half a lease from before it asked, so
        // a lease after the worker was last heard none can start any more: it moves at once
        // (the user, 2026-11-30: cancelled by default). Kept in master time (B228); the
        // stored one is for people.
        let wait = if task_ended {
            SignedDuration::ZERO
        } else {
            self.cleanup_move_wait
        };
        let not_before = now.checked_add(wait).unwrap_or(Timestamp::MAX);
        let steady = (self.steady)(now)
            .checked_add(wait)
            .unwrap_or(Timestamp::MAX);
        self.move_not_before.insert(attempt.id.clone(), steady);
        self.db
            .move_cleanup(&attempt.id, &lost.encode_to_vec(), not_before)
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
        Ok(())
    }

    /// A moved cleanup refused by the worker holding it.
    pub(super) async fn moved_cleanup_refused(
        &mut self,
        attempt: &StoredAttempt,
        worker_id: &WorkerId,
        rejected: &pb::Rejected,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        // A moved cleanup goes on waiting. Given back from a slow queue (decision note 45):
        // into a free slot only, at once, as a task given back is (decision 509), and, as
        // for a task, not a refusal by this worker (agy's review: recorded, it kept the
        // worker off the task's next try). Any other refusal is recorded and sets it aside.
        let why = format!("{worker_id} gave it back: {}", rejected.detail);
        if rejected.reason == i32::from(pb::RejectReason::Withdrawn) {
            self.workers.release(attempt.id.as_str());
            self.cleanup_back(attempt, &why, now).await?;
            self.withdrawn.insert(attempt.instance_id.clone());
        } else {
            self.rejections
                .entry(attempt.instance_id.clone())
                .or_default()
                .insert(worker_id.to_owned(), rejected.detail.clone());
            self.take_back_cleanup(attempt, &why, now).await?;
        }
        Ok(())
    }

    /// A moved cleanup's worker refused it or never started it: it waits again, and that
    /// worker's slot is free.
    pub(super) async fn take_back_cleanup(
        &mut self,
        attempt: &StoredAttempt,
        why: &str,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        self.workers.release(attempt.id.as_str());
        self.cleanup_back(attempt, why, now).await?;
        let until = now
            .checked_add(self.set_aside_for)
            .unwrap_or(Timestamp::MAX);
        self.set_aside.insert(attempt.instance_id.clone(), until);
        Ok(())
    }

    /// A moved cleanup back to waiting, written, then its timeline line saying why (agy's third
    /// review of M5.3k: given back or lost, its timeline said nothing).
    pub(super) async fn cleanup_back(
        &mut self,
        attempt: &StoredAttempt,
        why: &str,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        self.db.unassign_cleanup(&attempt.id).await?;
        // Its task ended long since (it moved once already): due at once, whenever its worker
        // gives it back (agy's seventh review of M5.3j: it got the whole move wait again).
        self.move_not_before
            .insert(attempt.id.clone(), (self.steady)(now));
        let task = (&attempt.run_id, &attempt.task_id, attempt.map_index);
        let line = format!("its cleanup came back: {why}");
        self.note(crate::timeline::of_task(task, Level::Warning, line, now));
        Ok(())
    }

    /// Gives the moved cleanups waiting to workers, ahead of the tasks waiting and not held by
    /// limits (decision 246): their attempts are counted already.
    pub(super) async fn assign_cleanups(
        &mut self,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        let mut reasons = Waits::default();
        // All that wait, each moving once its wait in master time is over (B228): after a
        // restart, a whole wait from when this master first sees it.
        let waiting = self.db.waiting_cleanups(Timestamp::MAX).await?;
        let steady = (self.steady)(now);
        let first_seen = steady
            .checked_add(self.cleanup_move_wait)
            .unwrap_or(Timestamp::MAX);
        self.move_not_before
            .retain(|id, _| waiting.iter().any(|(waiting, _)| waiting == id));
        for (attempt_id, ready) in waiting {
            let not_before = *self
                .move_not_before
                .entry(attempt_id.clone())
                .or_insert(first_seen);
            if steady < not_before || self.set_aside.contains_key(&ready.instance_id) {
                continue;
            }
            let Some(task) = ready.dag.task(&ready.task_id) else {
                continue;
            };
            // An extension task's cleanup is its plugin's: only a worker offering it can run it
            // (agy's review of M5.3d), none showing as no worker for the cleanup.
            // Ahead of waiting tasks (decision 246), a worker's queue too: placed before this
            // round's tasks, it takes a queue's room when no slot is free, and goes first in the
            // worker's queue (Grok, on scenario 17: behind the queues kept full, it waited).
            let needs = Needs {
                extension: extension_of(task),
                services: &task.settings.services,
                // Not once given back from a slow queue: a free slot then (decision note 45).
                may_queue: !self.withdrawn.contains(&ready.instance_id),
                ..self.needs(&ready.dag, &task.settings.queue, &ready.parse_version)
            };
            // A worker that refused it may take it yet: it does when no other can.
            let refused: BTreeSet<WorkerId> = self
                .rejections
                .get(&ready.instance_id)
                .map(|by| by.keys().cloned().collect())
                .unwrap_or_default();
            let Some(worker_id) = self
                .workers
                .pick(needs, &refused)
                .or_else(|| self.workers.pick(needs, &BTreeSet::new()))
                .cloned()
            else {
                if ready.queued_reason.as_deref() != Some(NO_CLEANUP_WORKER) {
                    reasons.add(&ready, NO_CLEANUP_WORKER.to_owned(), now);
                }
                continue;
            };
            if !self.db.assign_cleanup(&attempt_id, &worker_id, now).await? {
                continue;
            }
            let message = self
                .cleanup_message(&ready, &worker_id, &attempt_id)
                .await?;
            self.workers.reserve(&worker_id, &attempt_id, now);
            self.withdrawn.remove(&ready.instance_id);
            self.note(crate::timeline::of_task(
                (&ready.run_id, &ready.task_id, ready.map_index),
                Level::Info,
                format!("its cleanup given to {worker_id}"),
                now,
            ));
            outgoing.push(Outgoing {
                worker_id,
                message: pb::MasterMessage {
                    message: Some(pb::master_message::Message::AssignTask(message)),
                    clock: None,
                },
                stream: None,
            });
        }
        if !reasons.is_empty() {
            self.store_waits(&reasons, now).await?;
        }
        Ok(())
    }

    /// The assignment of a moved cleanup: its task's, with its handles.
    pub(super) async fn cleanup_message(
        &mut self,
        ready: &ReadyInstance,
        worker_id: &WorkerId,
        attempt_id: &AttemptId,
    ) -> Result<pb::AssignTask, DispatchError> {
        let task = ready.dag.task(&ready.task_id);
        let inputs = match task {
            Some(task) => {
                let inputs = mapping::inputs(
                    &self.db,
                    &ready.dag,
                    &ready.run_id,
                    (task, ready.map_index),
                    &mut self.resolved,
                )
                .await;
                match inputs {
                    Ok(inputs) => serde_json::to_vec(&inputs).unwrap_or_else(|_| b"{}".to_vec()),
                    Err(InputsError::Db(error)) => return Err(error.into()),
                    // It ran with them: what can't be read now fails on the worker, if at all.
                    Err(InputsError::NotArguments(_)) => b"{}".to_vec(),
                }
            }
            None => b"{}".to_vec(),
        };
        let outcomes =
            upstream_outcomes(&self.db, &ready.dag, &ready.run_id, &ready.task_id, None).await?;
        let params = self.params_json(ready).await?;
        let handles = self.db.cleanup_handles(attempt_id).await?;
        let mut message = self.assign_message(
            ready,
            worker_id,
            attempt_id,
            ready.try_number,
            (inputs, outcomes, params),
        );
        self.add_event(ready, &mut message).await?;
        // Under its hold's own ID, numbered when assigned (decision 535): the worker keeps it
        // apart from any earlier hold of the attempt, and only it counts.
        if let Some(attempt) = self.db.attempt(attempt_id).await? {
            message.attempt_id = attempt.hold().to_string();
        }
        message.cleanup_only = Some(pb::CleanupOnly {
            handle_json: handles.into_iter().map(String::into_bytes).collect(),
        });
        Ok(message)
    }
}
