//! The round: the tick, its parts and the commands it applies.

#[cfg(any(test, feature = "testing"))]
use super::FOLLOW_UP_ROUNDS;
use super::{AssignReads, CoreError, Duration, Hub, Ordering, RoundPart, lock_slow};

/// Whether a round runs the slow parts (Commands, Expire, Rest).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SlowParts {
    /// Whatever the time since they last ran.
    Run,
    /// Only once they are due.
    WhenDue,
}

/// The parts one round runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Parts {
    /// The slow ones too.
    All,
    /// Those of every round, and the commands: one was announced.
    FastAndCommands,
    /// Those of every round.
    Fast,
}

impl Hub {
    /// Reads the worker registry back (see [`MasterCore::restore`](super::MasterCore::restore)) at the hub's clock, the
    /// one its lease checks use.
    ///
    /// # Errors
    ///
    /// The core's failure.
    pub async fn restore(&self) -> Result<usize, CoreError> {
        let now = (self.clock)();
        self.core_for("restore").await.restore(now).await
    }

    /// One tick of the master's loop, its messages delivered; its probe looks no time ahead.
    /// With the rounds a read skipped on a stale probe asks for (M5.2b), one after the other,
    /// as the loop runs them after its round gap: at most [`FOLLOW_UP_ROUNDS`] more. For tests
    /// only: the loop runs [`Self::tick_ahead`], one round, and its follow-ups after the gap.
    ///
    /// # Errors
    ///
    /// The core's failure (the next tick goes on).
    #[cfg(any(test, feature = "testing"))]
    pub async fn tick(&self) -> Result<(), CoreError> {
        for _ in 0..=FOLLOW_UP_ROUNDS {
            if !self.round(Duration::ZERO, SlowParts::Run).await? {
                break;
            }
        }
        Ok(())
    }

    /// One round, as the tests' `tick` runs, its probe looking `ahead` (the loop's tick interval: what comes due
    /// before the next tick is found, so the round's parts share one probe, decision 485),
    /// and one round only: one that skipped a read on a stale probe wakes the loop for another
    /// after the round gap (M5.2b).
    ///
    /// # Errors
    ///
    /// The core's failure (the next tick goes on).
    pub async fn tick_ahead(&self, ahead: Duration) -> Result<(), CoreError> {
        if self.round(ahead, SlowParts::WhenDue).await? {
            // As for a stored `Finished`: another round after the gap, for what a write made
            // possible after the probe.
            self.finished.notify_one();
        }
        Ok(())
    }

    /// One round, looking `ahead`: whether it skipped a read on a probe a write had made
    /// stale (M5.2b), so another round should follow. Results, the Scheduler, Prepare and Assign
    /// run in every round; the slow parts (Commands, Expire, Rest) as `slow` says: due once `ahead`
    /// (the tick interval) has passed since they last ran, Commands also once a command was
    /// announced (M5.2cB4, the user's due flags). A failed round leaves them due.
    pub(super) async fn round(&self, ahead: Duration, slow: SlowParts) -> Result<bool, CoreError> {
        let slow = slow == SlowParts::Run || self.slow_due(ahead);
        let announced = self.commands_due.swap(false, Ordering::SeqCst);
        let parts = match (slow, announced) {
            (true, _) => Parts::All,
            (false, true) => Parts::FastAndCommands,
            (false, false) => Parts::Fast,
        };
        let done = self.round_parts(ahead, parts).await;
        if done.is_err() {
            if parts == Parts::All {
                *lock_slow(&self.slow_last) = None;
            }
            if parts != Parts::Fast {
                self.commands_due.store(true, Ordering::SeqCst);
            }
        }
        done
    }

    /// Whether the slow parts are due (a tick interval since they last ran, or never): if so,
    /// they count as run now.
    pub(super) fn slow_due(&self, every: Duration) -> bool {
        let mut last = lock_slow(&self.slow_last);
        let due = last.is_none_or(|ran| ran.elapsed() >= every);
        if due {
            *last = Some(std::time::Instant::now());
        }
        due
    }

    /// The round's parts (see [`Self::round`]).
    pub(super) async fn round_parts(
        &self,
        ahead: Duration,
        parts: Parts,
    ) -> Result<bool, CoreError> {
        // The lock taken for each part on its own, so a worker's turn gets in between them
        // (decision 469), each part at the time it runs. What a part built before a failure is
        // delivered too (B7); a failed part ends the round, as before. The round's reads the
        // probe finds empty are skipped (decision 485): an idle tick is one statement. The probe
        // is taken once a round (M5.2b); a read skipped on it after a write wakes another round.
        let (result, stale) = Box::pin(self.db.in_round_noting((self.clock)(), ahead, async {
            // The trigger pass is the trigger loop's (decision 486): woken when a trigger's
            // stored moment has come, its release rule's moment (decision note 52), or its last
            // pass failed.
            if self
                .triggers_failed
                .swap(false, std::sync::atomic::Ordering::SeqCst)
                || self.trigger_release_at.has_come()
                || self.arrivals.take_trigger_news()
                || !self
                    .db
                    .skipped_at(schedr_db::probe::Check::TriggersDue, (self.clock)())
                    .await?
            {
                self.triggers_due.notify_one();
            }
            if self.lead_taken.swap(false, Ordering::SeqCst) {
                self.core_for("round").await.lead_taken();
            }
            // The workers' results first: their runs moved forward here (M5.2cB), before any
            // other part (M5.2cB4).
            Box::pin(self.round_results((self.clock)())).await?;
            for part in RoundPart::ALL {
                match part {
                    RoundPart::Triggers => continue,
                    RoundPart::Commands => {
                        if parts != Parts::Fast {
                            self.commands().await?;
                        }
                        continue;
                    }
                    RoundPart::Expire | RoundPart::Rest if parts != Parts::All => {
                        continue;
                    }
                    _ => {}
                }
                let mut outgoing = Vec::new();
                let now = (self.clock)();
                // The assign part's reads before the core lock (M5.2cA, decision 501): under
                // it only what the batch decides is checked again, and claimed.
                let reads = if part == RoundPart::Assign {
                    Some(AssignReads::read(&self.db, now, self.assignments_per_round).await?)
                } else {
                    None
                };
                let mut core = self.core_for("round").await;
                if let Some(reads) = reads {
                    core.give_assign_reads(reads);
                }
                let result = core.round_part(part, now, &mut outgoing).await;
                drop(core);
                self.deliver(outgoing);
                result?;
            }
            Ok(())
        }))
        .await;
        result.map(|()| stale)
    }

    /// The round's commands part, the core's lock taken for each command on its own (decision
    /// 483): each command is one transaction, so a worker's turn waits for one at most. Timed
    /// as the part's time under the lock.
    pub(super) async fn commands(&self) -> Result<(), CoreError> {
        let mut held = std::time::Duration::ZERO;
        let mut outgoing = Vec::new();
        let pending = {
            let mut core = self.core_for("round").await;
            let began = std::time::Instant::now();
            let pending = core.commands_to_apply(&mut outgoing, (self.clock)()).await;
            held += began.elapsed();
            pending
        };
        self.deliver(std::mem::take(&mut outgoing));
        let mut failed = Ok(());
        for command in pending? {
            let applied = {
                let mut core = self.core_for("round").await;
                let began = std::time::Instant::now();
                let applied = core
                    .apply_command(command, &mut outgoing, (self.clock)())
                    .await;
                held += began.elapsed();
                applied
            };
            self.deliver(std::mem::take(&mut outgoing));
            if applied.is_err() {
                failed = applied;
                break;
            }
        }
        {
            let mut core = self.core_for("round").await;
            let began = std::time::Instant::now();
            core.commands_done(&mut outgoing, (self.clock)()).await;
            held += began.elapsed();
        }
        self.deliver(outgoing);
        self.metrics
            .round_part_done(RoundPart::Commands.name(), held);
        failed
    }
}
