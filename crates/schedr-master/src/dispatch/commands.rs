//! Commands on tasks and runs: cancel and retry.

use super::*;
use schedr_model::{RunId, WorkerId};

pub(super) fn cancel(worker_id: &WorkerId, attempt_id: &str) -> Outgoing {
    Outgoing {
        worker_id: worker_id.to_owned(),
        message: pb::MasterMessage {
            message: Some(pb::master_message::Message::CancelAttempt(
                pb::CancelAttempt {
                    interrupted: false,
                    attempt_id: attempt_id.to_owned(),
                },
            )),
            clock: None,
        },
        stream: None,
    }
}

impl Dispatcher {
    /// Cancels one task of a run (see [`Execution::cancel_task`]); a `CancelAttempt` for its
    /// attempt if it runs.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] for an unknown run or task, or a database failure.
    pub async fn cancel_task(
        &mut self,
        in_round: &InRound,
        run_id: &RunId,
        (task_id, map_index): (&TaskId, Option<i32>),
        now: Timestamp,
    ) -> Result<(TaskCancel, Vec<Outgoing>), DispatchError> {
        // -1 is the whole task, as the API lists it: every instance (execution agrees).
        let map_index = map_index.filter(|i| *i >= 0);
        let cancelled = self
            .execution
            .cancel_task(in_round, run_id, (task_id, map_index), now)
            .await?;
        if cancelled != TaskCancel::Stopping {
            return Ok((cancelled, Vec::new()));
        }
        let stopping = self
            .db
            .open_attempts(None)
            .await?
            .into_iter()
            .filter(|a| a.run_id == run_id && &a.task_id == task_id)
            .filter(|a| map_index.is_none_or(|i| a.map_index == i))
            .map(|a| cancel(&a.worker_id, &a.hold().to_string()))
            .collect();
        Ok((cancelled, stopping))
    }

    /// Queues an `unschedulable` task of an unfinished run again (see
    /// [`Execution::retry_task`]), forgetting which workers rejected it (`schedr tasks retry`).
    ///
    /// # Errors
    ///
    /// [`DispatchError`] for an unknown run or task, or a database failure.
    pub async fn retry_task(
        &mut self,
        in_round: &InRound,
        run_id: &RunId,
        (task_id, map_index): (&TaskId, Option<i32>),
        now: Timestamp,
    ) -> Result<TaskRetry, DispatchError> {
        let retried = self
            .execution
            .retry_task(in_round, run_id, (task_id, map_index), now)
            .await?;
        if let TaskRetry::Queued(instance_id) = &retried {
            self.rejections.remove(instance_id.as_str());
            self.code_missing.remove(instance_id.as_str());
            self.wants.remove(instance_id.as_str());
        }
        Ok(retried)
    }

    /// Cancels a run; returns a `CancelAttempt` for each of its running attempts.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] for an unknown run or a database failure.
    pub async fn cancel_run(
        &mut self,
        in_round: &InRound,
        run_id: &RunId,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, DispatchError> {
        let cancelled = self.execution.cancel_run(in_round, run_id, now).await?;
        let running: BTreeSet<(&TaskId, i32)> =
            cancelled.running.iter().map(|(t, i)| (t, *i)).collect();
        Ok(self
            .db
            .open_attempts(None)
            .await?
            .into_iter()
            .filter(|a| a.run_id == run_id && running.contains(&(&a.task_id, a.map_index)))
            .map(|a| cancel(&a.worker_id, &a.hold().to_string()))
            .collect())
    }
}
