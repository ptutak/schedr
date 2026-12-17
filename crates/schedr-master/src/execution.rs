//! Moving runs forward: task instances for new runs, results of attempts, retries whose delay
//! passed, cancelling, and the run result (the rules are in [`crate::progress`]).
//!
//! Every change is stored as it is decided, a new run's preparation in one transaction (B79).
//! Assigning tasks to workers and the messages of the
//! protocol use these operations (see archive/PROJECT.md, Task assignment).

use schedr_db::timeline::Level;
use schedr_model::{
    AttemptStatus, CleanupResult, Dag, Reference, RunId, RunState, TaskId, TaskInstanceId,
    TaskInstanceState, TaskKind,
};

use crate::core::round::InRound;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use jiff::Timestamp;
use schedr_db::instances::{InstanceUpdate, NewlyRunning, RunTasks, StoredInstance};
use schedr_db::{Database, DbError};

use schedr_model::notify::NotifyEvent;
use serde_json::json;

use crate::notifications::{Event, MAX_FAILED_TASKS, Notifications};

/// What an `@sensor(wait_for=...)`'s attempt ends with when its function returned `NOT_YET` for
/// the run it was given (decision 353): it waits for a later one.
pub const NOT_YET_OUTCOME: &str = "NotYet";

/// `wait_for`'s outcome for a run, or task, it waited for that didn't succeed.
pub const FAILED: &str = "Failed";

/// A wait step's outcome when its time ran out.
pub const TIMED_OUT: &str = "TimedOut";

/// How a `wait_for` step ends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitEnd {
    /// The run, or its task, succeeded.
    Ran {
        /// That run's ID.
        run_id: RunId,
    },
    /// It ended otherwise.
    Failed {
        /// How: `failed`, `upstream_failed`, `skipped`, `cancelled`.
        state: String,
        /// That run's ID.
        run_id: RunId,
    },
    /// Its `max_wait` ran out first.
    TimedOut,
    /// The event a `wait_for(EventNamed(...))` waited for came (decision 354): its value.
    Event {
        /// The event, as the node's output (`Event[Json]`).
        value: serde_json::Value,
    },
    /// It can't wait: its key isn't one (decision 354); it fails with this reason.
    Refused {
        /// Why.
        reason: String,
    },
}

/// Why a `first_of` failed whose output didn't fit, as an attempt's error kind says it.
const OUTPUT_TOO_LARGE: &str = "output_too_large";

use crate::mapping::{self, Dim};
use crate::metrics::MasterMetrics;
use crate::progress::{AfterAttempt, Expansion, Instances, RunProgress, Snapshot, after_attempt};
use crate::quiet::{WakeReason, Wakes};

/// The most task instances a round creates for runs that just started (whole runs only, at
/// least one): many runs starting at once go over a few rounds (B18).
pub const INSTANCES_PER_ROUND: usize = 2000;

/// The most failed tasks a round queues again once their retry delay passed (B18).
pub const RETRIES_PER_ROUND: usize = 100;

/// `[mapping] max_instances` by default.
pub const DEFAULT_MAX_INSTANCES: usize = 1024;
#[cfg(test)]
mod tests;

/// The outcome of every successful task until outcome types arrive (milestone M4).
pub const SUCCESS: &str = "SUCCESS";

/// Why an execution operation failed.
#[derive(Debug, thiserror::Error)]
pub enum ExecutionError {
    /// The database failed.
    #[error(transparent)]
    Db(#[from] DbError),
    /// No such run.
    #[error("no run `{0}`")]
    UnknownRun(String),
    /// No such task in the run.
    #[error("run `{run_id}` has no task `{task_id}`")]
    UnknownTask {
        /// The run.
        run_id: RunId,
        /// The task.
        task_id: TaskId,
    },
    /// No such instance of the task in the run (not mapped, not expanded, out of range).
    #[error("task `{task_id}` of run `{run_id}` has no instance {map_index}")]
    UnknownInstance {
        /// The run.
        run_id: RunId,
        /// The task.
        task_id: TaskId,
        /// The instance asked for.
        map_index: i32,
    },
}

/// How an attempt ended, as the master needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptResult {
    /// The attempt's status.
    pub status: AttemptStatus,
    /// The error kind schedr recognised, for failures.
    pub error_kind: Option<String>,
    /// The output (stored JSON) on success.
    pub output: Option<serde_json::Value>,
    /// The outcome on success, as the worker reported it (`SUCCESS` when it named none).
    pub outcome: Option<String>,
    /// How its cleanup ended, if the task has one.
    pub cleanup: Option<CleanupResult>,
}

/// What recording an attempt's result did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recorded {
    /// The task's new state; `None` when the task wasn't running (a repeated result).
    pub state: Option<TaskInstanceState>,
    /// The run's result, if it finished now.
    pub run_result: Option<RunState>,
    /// Running instances to stop, by `map_index`: their mapped task's step failed (75a).
    pub stops: Vec<(TaskId, i32)>,
}

/// A run's results for [`Execution::runs_finished`]: its ID, each result's task, map index and
/// result, and the run if read before the core lock.
pub type RunResults<'a> = (
    &'a RunId,
    Vec<(&'a TaskId, i32, &'a AttemptResult)>,
    Option<RunTasks>,
);

/// What [`Execution::runs_finished`] holds until its runs have all moved forward: each run's
/// instances' changes, and the runs that ended (with their DAG, for the metrics and the wake).
#[derive(Debug, Default)]
struct Held {
    updates: Vec<(RunId, Vec<InstanceUpdate>)>,
    ends: Vec<(RunId, schedr_model::DagId, RunState)>,
}

/// One result's change to its instance ([`Execution::result_update`]).
struct Planned {
    update: InstanceUpdate,
    /// `(instance ID, outcome, value)`, for a success.
    output: Option<(TaskInstanceId, String, serde_json::Value)>,
}

/// What cancelling a run did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cancelled {
    /// Tasks and instances still running, by `map_index`: their attempts are to be cancelled.
    pub running: Vec<(TaskId, i32)>,
    /// The run's result, if it finished now.
    pub run_result: Option<RunState>,
}

/// What cancelling one task did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskCancel {
    /// It hadn't started: it is `cancelled` now, with the tasks downstream of it; the run's
    /// result, if it finished now.
    Cancelled(Option<RunState>),
    /// It runs: its attempt is to be stopped, and it ends `cancelled` when it reports.
    Stopping,
    /// It had already finished, in this state: nothing to do.
    AlreadyFinished(TaskInstanceState),
    /// The run had already finished, in this state.
    RunFinished(RunState),
    /// The run is queued: its tasks don't exist yet (cancel the run instead).
    RunQueued,
}

/// What retrying an `unschedulable` task did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskRetry {
    /// It is queued again (this task instance).
    Queued(String),
    /// It isn't `unschedulable` (it is in this state).
    NotUnschedulable(TaskInstanceState),
    /// The run had already finished, in this state.
    RunFinished(RunState),
    /// The run's tasks don't exist yet.
    RunQueued,
}

/// Runs moved forward in a database.
#[derive(Debug, Clone)]
pub struct Execution {
    db: Database,
    metrics: MasterMetrics,
    wakes: Wakes,
    /// `[mapping] max_instances`.
    max_instances: usize,
    /// `[notifications]`.
    notifications: Arc<Notifications>,
    /// How much a round does at most (decision 493).
    rounds: crate::core::RoundLimits,
}

impl Execution {
    /// Execution over `db`.
    #[must_use]
    pub fn new(db: Database) -> Self {
        Self {
            db,
            metrics: MasterMetrics::default(),
            wakes: Wakes::default(),
            max_instances: DEFAULT_MAX_INSTANCES,
            notifications: Arc::default(),
            rounds: crate::core::RoundLimits::default(),
        }
    }

    /// Notes `line` in the timeline (M5.3k), with the transaction writing what it tells of
    /// ([`schedr_db::Database::note`]).
    fn note(&self, line: schedr_db::timeline::TimelineLine) {
        self.db.note(line);
    }

    /// A run's end, wherever it is written (agy's review of M5.3k: the ends held for a batch had
    /// none).
    fn note_run_ended(&self, run_id: &RunId, result: RunState, now: Timestamp) {
        let level = match result {
            RunState::Success => Level::Info,
            RunState::Failed => Level::Error,
            _ => Level::Warning,
        };
        let line = format!("the run ended: {result}");
        self.note(crate::timeline::of_run(run_id, level, line, now));
    }

    /// The line of a task's attempt ended: what it did, and what comes of it.
    fn note_after_attempt(
        &self,
        run_id: &RunId,
        instance: &StoredInstance,
        state: TaskInstanceState,
        (result, ready_at): (&AttemptResult, Option<Timestamp>),
        now: Timestamp,
    ) {
        let tried = format!("try {}", instance.try_number);
        let why = result
            .error_kind
            .as_deref()
            .filter(|kind| !kind.is_empty())
            .unwrap_or("an error");
        let (level, message) = match state {
            TaskInstanceState::Success => (Level::Info, format!("succeeded ({tried})")),
            TaskInstanceState::UpForRetry => (
                Level::Warning,
                match ready_at {
                    Some(at) => format!("failed ({tried}): {why}; retried at {at}"),
                    None => format!("failed ({tried}): {why}; retried"),
                },
            ),
            TaskInstanceState::Failed => (Level::Error, format!("failed ({tried}): {why}")),
            TaskInstanceState::Queued => (Level::Info, format!("queued again ({tried})")),
            other => (Level::Info, format!("{other} ({tried})")),
        };
        let task = (run_id, &instance.task_id, instance.map_index);
        self.note(crate::timeline::of_task(task, level, message, now));
    }

    /// Wakes a finished run's DAG through `wakes` (a queued run may take its place).
    pub fn set_wakes(&mut self, wakes: Wakes) {
        self.wakes = wakes;
    }

    /// Counts finished runs in `metrics`.
    pub fn set_metrics(&mut self, metrics: MasterMetrics) {
        self.metrics = metrics;
    }

    /// What finished runs and tasks notify (`[notifications]`).
    pub fn set_notifications(&mut self, notifications: Arc<Notifications>) {
        self.notifications = notifications;
    }

    /// The most instances a mapped task may have, for tests.
    #[cfg(test)]
    pub(crate) const fn max_instances(&self) -> usize {
        self.max_instances
    }

    /// The most instances a mapped task may have (`[mapping] max_instances`).
    pub const fn set_max_instances(&mut self, max_instances: usize) {
        self.max_instances = max_instances;
    }

    /// How much a round does at most (decision 493).
    pub const fn set_rounds(&mut self, rounds: crate::core::RoundLimits) {
        self.rounds = rounds;
    }

    /// Finishes run `run_id` of `dag` with `result`, queues its notifications with it (decision
    /// 410), and counts it.
    async fn finish(
        &self,
        run_id: &RunId,
        dag: &Dag,
        result: RunState,
        now: Timestamp,
    ) -> Result<(), ExecutionError> {
        Box::pin(self.db.atomically(async {
            self.db.finish_run(run_id, result, now).await?;
            self.notify_run(run_id, dag, result, now).await
        }))
        .await?;
        self.note_run_ended(run_id, result, now);
        self.metrics.run_finished(dag.id.as_str(), &result);
        self.wakes.wake(&dag.id, WakeReason::RunEnded);
        Ok(())
    }

    /// Queues what run `run_id` ending `result` tells its DAG's channels.
    async fn notify_run(
        &self,
        run_id: &RunId,
        dag: &Dag,
        result: RunState,
        now: Timestamp,
    ) -> Result<(), ExecutionError> {
        if dag.notify.is_empty() {
            return Ok(());
        }
        let kinds = match result {
            RunState::Failed => vec![NotifyEvent::RunFailed],
            RunState::Cancelled => vec![NotifyEvent::RunCancelled],
            RunState::Success if self.db.previous_run_failed(&dag.id, run_id).await? => {
                vec![NotifyEvent::RunSucceeded, NotifyEvent::RunRecovered]
            }
            RunState::Success => vec![NotifyEvent::RunSucceeded],
            RunState::Queued | RunState::Running => return Ok(()),
        };
        let state = result.to_string();
        let mut event = Event::new(dag, now);
        event.run_id = Some(run_id);
        event.state = Some(&state);
        event.planned_for = self.db.run_record(run_id).await?.map(|r| r.planned_for);
        if result == RunState::Failed {
            event.failed_tasks = self.db.failed_tasks(run_id, MAX_FAILED_TASKS).await?;
        }
        let queued: Vec<_> = kinds
            .into_iter()
            .flat_map(|kind| self.notifications.queued(&event, kind, &self.metrics))
            .collect();
        self.db.queue_notifications(&queued, now).await?;
        Ok(())
    }

    /// Queues `LATE_CLEANUP_FAILED` for run `run_id`: a cleanup of `task` failed after the run
    /// had succeeded (decision 309).
    ///
    /// # Errors
    ///
    /// [`ExecutionError`] for an unknown run or a database failure.
    pub async fn late_cleanup_failed(
        &self,
        _: &InRound,
        run_id: &RunId,
        task: &TaskId,
        error: Option<String>,
        now: Timestamp,
    ) -> Result<(), ExecutionError> {
        let run = self.run(run_id).await?;
        if run.dag.notify.is_empty() {
            return Ok(());
        }
        let mut event = Event::new(&run.dag, now);
        event.run_id = Some(run_id);
        event.state = Some(schedr_model::RunState::Success.as_str());
        event.task = Some(task.as_str());
        event.error = error;
        event.planned_for = self.db.run_record(run_id).await?.map(|r| r.planned_for);
        let queued =
            self.notifications
                .queued(&event, NotifyEvent::LateCleanupFailed, &self.metrics);
        self.db.queue_notifications(&queued, now).await?;
        Ok(())
    }

    /// Queues what a task's attempt ending `state` tells its DAG's channels: `TASK_FAILED`
    /// after its last retry, `TASK_RETRY` before another.
    async fn notify_task(
        &self,
        (run_id, dag): (&RunId, &Dag),
        instance: &StoredInstance,
        state: TaskInstanceState,
        now: Timestamp,
    ) -> Result<(), ExecutionError> {
        let kind = match state {
            TaskInstanceState::Failed => NotifyEvent::TaskFailed,
            TaskInstanceState::UpForRetry => NotifyEvent::TaskRetry,
            _ => return Ok(()),
        };
        if dag.notify.is_empty() {
            return Ok(());
        }
        let task = if instance.map_index >= 0 {
            format!("{}[{}]", instance.task_id, instance.map_index)
        } else {
            instance.task_id.to_string()
        };
        let state = state.to_string();
        let mut event = Event::new(dag, now);
        event.run_id = Some(run_id);
        event.state = Some(&state);
        event.task = Some(&task);
        event.attempt = Some(instance.try_number);
        event.error = self.db.instance_error(&instance.id).await?;
        event.planned_for = self.db.run_record(run_id).await?.map(|r| r.planned_for);
        let queued = self.notifications.queued(&event, kind, &self.metrics);
        self.db.queue_notifications(&queued, now).await?;
        Ok(())
    }

    /// Creates the task instances of runs that started: empty tasks are completed, tasks with
    /// no upstream tasks are queued, mapped tasks with nothing to wait for expanded. Returns
    /// the runs prepared.
    ///
    /// # Errors
    ///
    /// [`ExecutionError::Db`] if the database fails.
    pub async fn prepare_runs(
        &self,
        _: &InRound,
        now: Timestamp,
    ) -> Result<Vec<RunId>, ExecutionError> {
        let mut prepared = Vec::new();
        let mut created = 0;
        for run in self.db.newly_running().await? {
            // At most so many instances a round (a run is never split, and one is always
            // made): many runs starting at once go over a few rounds (B18).
            let tasks = run.dag.tasks.len();
            if !prepared.is_empty() && created + tasks > self.rounds.started_instances {
                break;
            }
            created += tasks;
            // Whole or not at all (B79): a run is found again only while it has no task rows.
            Box::pin(self.db.atomically(self.prepare(&run, now))).await?;
            prepared.push(run.run_id);
        }
        Ok(prepared)
    }

    /// A newly running run's task rows, settled (and the run finished if that ends it).
    async fn prepare(&self, run: &NewlyRunning, now: Timestamp) -> Result<(), ExecutionError> {
        let first: Vec<(TaskId, i32, TaskInstanceState)> = run
            .dag
            .tasks
            .iter()
            .map(|t| (t.id.clone(), -1, TaskInstanceState::Scheduled))
            .collect();
        // Its cleanups and wait steps marked on their rows (migration 0003).
        self.db
            .create_instances_of(&run.run_id, Some(&run.dag), &first, now)
            .await?;
        let mut progress = RunProgress::new(&run.dag, BTreeMap::new());
        let before = progress.snapshot();
        self.settle_all(&run.run_id, &run.dag, &mut progress, &[])
            .await?;
        self.store(&run.run_id, &mut progress, &before, Vec::new(), now)
            .await?;
        if let Some(result) = progress.result() {
            self.finish(&run.run_id, &run.dag, result, now).await?;
        }
        Ok(())
    }

    /// Records how an attempt of a running task instance ended, moves the run forward and
    /// finishes it when every task has. A result for an instance that isn't running is
    /// ignored (delivery is at least once).
    ///
    /// # Errors
    ///
    /// [`ExecutionError`] for an unknown run or task, or a database failure.
    pub async fn attempt_finished(
        &self,
        in_round: &InRound,
        run_id: &RunId,
        task_id: &TaskId,
        map_index: i32,
        result: &AttemptResult,
        now: Timestamp,
    ) -> Result<Recorded, ExecutionError> {
        self.attempts_finished(in_round, run_id, &[(task_id, map_index, result)], None, now)
            .await
    }

    /// Records how several attempts of one run's running instances ended, as
    /// [`Self::attempt_finished`] does one, reading the run once and moving it forward once
    /// (M4B.4, B184): their outputs stored in one statement, their instances and what follows
    /// from them in one advance. `state` is the last result's. A result for an instance that
    /// isn't running, or for one already given here, is ignored.
    ///
    /// Results that arrived together are taken as if in the order that keeps each: a mapped
    /// instance's success beside another's failure of the same step stays a success (in turn,
    /// had the failure come first, it was cancelled, decision 75a); either order is what
    /// arrived.
    ///
    /// # Errors
    ///
    /// [`ExecutionError`] for an unknown run or task, or a database failure.
    pub async fn attempts_finished(
        &self,
        in_round: &InRound,
        run_id: &RunId,
        results: &[(&TaskId, i32, &AttemptResult)],
        read: Option<RunTasks>,
        now: Timestamp,
    ) -> Result<Recorded, ExecutionError> {
        let mut recorded = self
            .runs_finished(in_round, vec![(run_id, results.to_vec(), read)], now)
            .await?;
        Ok(recorded.pop().unwrap_or(Recorded {
            state: None,
            run_result: None,
            stops: Vec::new(),
        }))
    }

    /// Records how several runs' attempts ended, as [`Self::attempts_finished`] does one run's,
    /// with their writes together (M5.2g): every run's outputs in one statement, before any run
    /// moves forward (a `@branch`'s or a `first_of`'s reads its own run's), then each run moved
    /// forward with its instances' changes and its end held, those stored together once all have
    /// (one statement each, where it was one a run), all in one transaction. A run whose DAG sends notifications stores
    /// what is held first and ends at once, as before: its notification reads its run's tasks and
    /// its DAG's earlier runs. The runs are independent: none reads another's held writes. Returns
    /// each run's [`Recorded`], in the order given.
    ///
    /// # Errors
    ///
    /// [`ExecutionError`] for an unknown run or task, or a database failure: nothing is stored
    /// then if the caller's transaction rolls back (the round's does).
    pub async fn runs_finished(
        &self,
        _: &InRound,
        runs: Vec<RunResults<'_>>,
        now: Timestamp,
    ) -> Result<Vec<Recorded>, ExecutionError> {
        // One transaction (the round's, joined): a run's created instances and its held
        // changes stored together or not at all, as one run's `store` did.
        Box::pin(self.db.atomically(self.runs_finished_in(runs, now))).await
    }

    async fn runs_finished_in(
        &self,
        runs: Vec<RunResults<'_>>,
        now: Timestamp,
    ) -> Result<Vec<Recorded>, ExecutionError> {
        // Every run together, those whose DAG notifies too: each run's task notification is
        // queued before its run's, but across runs the batch's task notifications come first
        // (Codex's review; the user, 2026-11-20: delivery order isn't guaranteed, retries
        // reorder it anyway, docs/03-guide/16-notifications.md).
        self.batch_finished(runs, now).await
    }

    /// [`Self::runs_finished`]'s work for runs taken together.
    async fn batch_finished(
        &self,
        runs: Vec<RunResults<'_>>,
        now: Timestamp,
    ) -> Result<Vec<Recorded>, ExecutionError> {
        if runs.is_empty() {
            return Ok(Vec::new());
        }
        let mut planned = Vec::with_capacity(runs.len());
        let mut outputs: Vec<(TaskInstanceId, String, serde_json::Value)> = Vec::new();
        for (run_id, results, read) in runs {
            // The run as read before the core lock (M5.2cB3), true until this writes; else now.
            let mut run = if let Some(run) = read {
                run
            } else {
                self.run(run_id).await?
            };
            let mut updates = Vec::with_capacity(results.len());
            let mut state_now = None;
            for &(task_id, map_index, result) in &results {
                if updates
                    .iter()
                    .any(|u: &InstanceUpdate| &u.task_id == task_id && u.map_index == map_index)
                {
                    continue;
                }
                let Some(one) = self
                    .result_update(run_id, &mut run, (task_id, map_index), result, now)
                    .await?
                else {
                    continue;
                };
                state_now = Some(one.update.state);
                outputs.extend(one.output);
                updates.push(one.update);
            }
            planned.push((run_id, run, updates, state_now));
        }
        if !outputs.is_empty() {
            let rows: Vec<(&TaskInstanceId, &str, &serde_json::Value)> = outputs
                .iter()
                .map(|(id, outcome, value)| (id, outcome.as_str(), value))
                .collect();
            self.db.store_outputs(&rows).await?;
        }
        let mut held = Held::default();
        let mut recorded = Vec::with_capacity(planned.len());
        for (run_id, run, updates, state_now) in planned {
            if updates.is_empty() {
                recorded.push(Recorded {
                    state: None,
                    run_result: None,
                    stops: Vec::new(),
                });
                continue;
            }
            let (run_result, stops) = self
                .advance_in(run_id, &run, updates, now, Some(&mut held))
                .await?;
            recorded.push(Recorded {
                state: state_now,
                run_result,
                stops,
            });
        }
        self.store_held(&mut held, now).await?;
        Ok(recorded)
    }

    /// Stores what [`Self::runs_finished`] held: the instances' changes, then the runs' ends.
    async fn store_held(&self, held: &mut Held, now: Timestamp) -> Result<(), ExecutionError> {
        let updates = std::mem::take(&mut held.updates);
        let ends = std::mem::take(&mut held.ends);
        let runs: Vec<(&RunId, &[InstanceUpdate])> = updates
            .iter()
            .map(|(run_id, updates)| (run_id, updates.as_slice()))
            .collect();
        self.db.update_instances_of_runs(&runs, now).await?;
        let rows: Vec<(&RunId, RunState)> = ends
            .iter()
            .map(|(run_id, _, result)| (run_id, *result))
            .collect();
        self.db.finish_runs(&rows, now).await?;
        for (run_id, dag_id, result) in &ends {
            self.note_run_ended(run_id, *result, now);
            self.metrics.run_finished(dag_id.as_str(), result);
            self.wakes.wake(dag_id, WakeReason::RunEnded);
        }
        Ok(())
    }

    /// What one result changes of its instance: its update, and its output to store; `None`
    /// for an instance that isn't running. Its cleanup's result, an `@sensor(wait_for=...)`'s
    /// `NOT_YET` and a notification are written here.
    async fn result_update(
        &self,
        run_id: &RunId,
        run: &mut RunTasks,
        (task_id, map_index): (&TaskId, i32),
        result: &AttemptResult,
        now: Timestamp,
    ) -> Result<Option<Planned>, ExecutionError> {
        let unknown = || ExecutionError::UnknownTask {
            run_id: run_id.to_owned(),
            task_id: task_id.clone(),
        };
        let instance = run
            .instances
            .iter_mut()
            .find(|i| &i.task_id == task_id && i.map_index == map_index)
            .ok_or_else(unknown)?;
        if !matches!(
            instance.state,
            TaskInstanceState::Running | TaskInstanceState::CleaningUp
        ) {
            return Ok(None);
        }
        if let Some(cleanup) = result.cleanup {
            self.db
                .set_cleanup_result(&instance.id, cleanup, now)
                .await?;
            if !instance
                .cleanup_result
                .is_some_and(CleanupResult::fails_the_run)
            {
                instance.cleanup_result = Some(cleanup);
            }
        }
        let instance = instance.clone();
        let task = run.dag.task(task_id).ok_or_else(unknown)?;
        let next = after_attempt(
            result.status,
            result.error_kind.as_deref(),
            instance.retries_used,
            &task.settings,
            run.cancels(&instance),
            now,
        );
        // An instance whose mapped task already failed was being stopped: its result is
        // ignored, whatever it is (decision 75a).
        let step_ended = map_index >= 0
            && run
                .instances
                .iter()
                .any(|i| &i.task_id == task_id && i.map_index == -1 && i.state.is_final());
        let next = if step_ended {
            AfterAttempt::Cancelled
        } else {
            next
        };
        let (mut state, ready_at) = match next {
            AfterAttempt::Succeeded => (TaskInstanceState::Success, None),
            AfterAttempt::RetryAt(at) => (TaskInstanceState::UpForRetry, Some(at)),
            AfterAttempt::Failed => (TaskInstanceState::Failed, None),
            AfterAttempt::Requeue => (TaskInstanceState::Queued, Some(now)),
            AfterAttempt::Cancelled => (TaskInstanceState::Cancelled, None),
        };
        let outcome = result
            .outcome
            .as_deref()
            .filter(|o| !o.is_empty())
            .unwrap_or(SUCCESS);
        // An `@sensor(wait_for=...)` saying `NOT_YET` to its run waits for a later one, as it
        // waited for the first: queued again, no retry used (decision 353).
        let waits = matches!(
            task.kind,
            TaskKind::Sensor {
                wait_for: Some(_),
                ..
            }
        );
        if waits && state == TaskInstanceState::Success && outcome == NOT_YET_OUTCOME {
            self.db.not_yet(&instance.id).await?;
            // A Parcel it was handed goes back unread, no return counted, in the same
            // transaction: at its next turn, the run may have ended (agy's thirteenth review of
            // M5.5d2: its run's end counted a return).
            self.db.release_held(instance.id.as_str()).await?;
            // Asked to stop (its run or itself cancelling), it ends cancelled: queued again, it
            // waited on and its run never ended (B335).
            if !run.cancels(&instance) {
                return Ok(Some(Planned {
                    update: InstanceUpdate {
                        ready_at: Some(now),
                        ..update(task_id, map_index, TaskInstanceState::Queued)
                    },
                    output: None,
                }));
            }
            state = TaskInstanceState::Cancelled;
        }
        self.notify_task((run_id, &run.dag), &instance, state, now)
            .await?;
        self.note_after_attempt(run_id, &instance, state, (result, ready_at), now);
        let output = (state == TaskInstanceState::Success).then(|| {
            (
                instance.id.clone(),
                outcome.to_owned(),
                result.output.clone().unwrap_or(serde_json::Value::Null),
            )
        });
        Ok(Some(Planned {
            update: InstanceUpdate {
                ready_at,
                outcome: (state == TaskInstanceState::Success).then(|| outcome.to_owned()),
                used_retry: next.uses_retry(),
                ..update(task_id, map_index, state)
            },
            output,
        }))
    }

    /// A running instance's task ended and its cleanup runs: its attempt stays open, and
    /// nothing downstream moves, until the attempt's result.
    ///
    /// # Errors
    ///
    /// [`ExecutionError::Db`] if the database fails.
    pub async fn cleaning_up(
        &self,
        _: &InRound,
        run_id: &RunId,
        task_id: &TaskId,
        map_index: i32,
        now: Timestamp,
    ) -> Result<(), ExecutionError> {
        let cleaning = update(task_id, map_index, TaskInstanceState::CleaningUp);
        self.db.update_instances(run_id, &[cleaning], now).await?;
        Ok(())
    }

    /// Queues the task instances whose retry delay has passed. Returns how many.
    ///
    /// # Errors
    ///
    /// [`ExecutionError::Db`] if the database fails.
    pub async fn queue_due_retries(
        &self,
        _: &InRound,
        now: Timestamp,
    ) -> Result<usize, ExecutionError> {
        let mut due = self.db.due_retries(now).await?;
        // At most so many a round, the earliest due first; the rest in the next ones (B18).
        due.truncate(self.rounds.retries);
        for (run_id, task_id, map_index) in &due {
            let queued = InstanceUpdate {
                ready_at: Some(now),
                ..update(task_id, *map_index, TaskInstanceState::Queued)
            };
            self.db.update_instances(run_id, &[queued], now).await?;
        }
        Ok(due.len())
    }

    /// Cancels a run: a queued run ends `cancelled` at once; in a running one every task and
    /// instance that hasn't started is cancelled, and the running ones are returned to be
    /// stopped (their results still count, and a failure among them isn't retried).
    ///
    /// # Errors
    ///
    /// [`ExecutionError`] for an unknown run or a database failure.
    pub async fn cancel_run(
        &self,
        _: &InRound,
        run_id: &RunId,
        now: Timestamp,
    ) -> Result<Cancelled, ExecutionError> {
        let run = self.run(run_id).await?;
        if run.state.is_final() {
            return Ok(Cancelled {
                running: Vec::new(),
                run_result: None,
            });
        }
        self.db.request_cancel(run_id, now).await?;
        if run.state == RunState::Queued {
            self.finish(run_id, &run.dag, RunState::Cancelled, now)
                .await?;
            return Ok(Cancelled {
                running: Vec::new(),
                run_result: Some(RunState::Cancelled),
            });
        }
        let mut progress = progress_of(&run);
        let before = progress.snapshot();
        let (_, running) = progress.cancel();
        // A mapped task whose instances are all cancelled now ends as a whole.
        self.settle_all(run_id, &run.dag, &mut progress, &[])
            .await?;
        self.store(run_id, &mut progress, &before, Vec::new(), now)
            .await?;
        let run_result = progress.result();
        if let Some(result) = run_result {
            self.finish(run_id, &run.dag, result, now).await?;
        }
        Ok(Cancelled {
            running,
            run_result,
        })
    }

    /// Winds down a run of a removed DAG (B192; archive/PROJECT.md, DAG code delivery: "attempts
    /// already running finish; tasks not started yet are cancelled"): a queued run ends
    /// `cancelled`; in a running one every task and instance not started is cancelled, as
    /// [`Self::cancel_run`] does, but nothing running is stopped or marked. A resource's
    /// cleanup still runs. Returns the run's result, if it finished now.
    ///
    /// # Errors
    ///
    /// [`ExecutionError`] for an unknown run or a database failure.
    pub async fn wind_down(
        &self,
        _: &InRound,
        run_id: &RunId,
        now: Timestamp,
    ) -> Result<Option<RunState>, ExecutionError> {
        let run = self.run(run_id).await?;
        if run.state.is_final() {
            return Ok(None);
        }
        if run.state == RunState::Queued {
            self.finish(run_id, &run.dag, RunState::Cancelled, now)
                .await?;
            return Ok(Some(RunState::Cancelled));
        }
        let mut progress = progress_of(&run);
        let before = progress.snapshot();
        let _ = progress.cancel();
        self.settle_all(run_id, &run.dag, &mut progress, &[])
            .await?;
        self.store(run_id, &mut progress, &before, Vec::new(), now)
            .await?;
        let result = progress.result();
        if let Some(result) = result {
            self.finish(run_id, &run.dag, result, now).await?;
        }
        Ok(result)
    }

    /// Cancels one task of a run: one that hasn't started becomes `cancelled` at once, one
    /// that runs is marked so that whatever its attempt reports (or a rejection, an expired
    /// assignment, a lost worker) ends it `cancelled` without a retry, a failure staying a
    /// failure. The tasks downstream of it are cancelled when it is. For a mapped task, every
    /// instance of it.
    ///
    /// # Errors
    ///
    /// [`ExecutionError`] for an unknown run or task, or a database failure.
    pub async fn cancel_task(
        &self,
        _: &InRound,
        run_id: &RunId,
        (task_id, map_index): (&TaskId, Option<i32>),
        now: Timestamp,
    ) -> Result<TaskCancel, ExecutionError> {
        use TaskInstanceState as S;
        let run = self.run(run_id).await?;
        if run.state.is_final() {
            return Ok(TaskCancel::RunFinished(run.state));
        }
        if run.dag.task(task_id).is_none() {
            return Err(ExecutionError::UnknownTask {
                run_id: run_id.to_owned(),
                task_id: task_id.clone(),
            });
        }
        if let Some(index) = map_index.filter(|i| *i >= 0) {
            return self
                .cancel_instance(run_id, &run, (task_id, index), now)
                .await;
        }
        // A run that just started may not have its instances yet either.
        let Some(state) = run
            .instances
            .iter()
            .find(|i| &i.task_id == task_id && i.map_index == -1)
            .map(|i| i.state)
        else {
            return Ok(TaskCancel::RunQueued);
        };
        let instances: Vec<(usize, S)> = run
            .instances
            .iter()
            .filter(|i| &i.task_id == task_id && i.map_index >= 0)
            .filter_map(|i| Some((usize::try_from(i.map_index).ok()?, i.state)))
            .collect();
        if state == S::Running && !instances.is_empty() {
            // An expanded mapped task: its instances that haven't started are cancelled, the
            // running ones stopped; it ends as a whole once they have.
            let mut progress = progress_of(&run);
            let before = progress.snapshot();
            let mut running = false;
            for (index, instance) in instances {
                match instance {
                    S::Scheduled | S::Queued | S::UpForRetry | S::Unschedulable => {
                        progress.set_instance(task_id, index, S::Cancelled);
                    }
                    S::Running | S::CleaningUp => running = true,
                    _ => {}
                }
            }
            if running {
                self.db.request_task_cancel(run_id, task_id, now).await?;
            }
            self.settle_all(run_id, &run.dag, &mut progress, &[])
                .await?;
            self.store(run_id, &mut progress, &before, Vec::new(), now)
                .await?;
            let result = progress.result();
            if let Some(result) = result {
                self.finish(run_id, &run.dag, result, now).await?;
            }
            return Ok(if running {
                TaskCancel::Stopping
            } else {
                TaskCancel::Cancelled(result)
            });
        }
        match state {
            S::Running | S::CleaningUp => {
                self.db.request_task_cancel(run_id, task_id, now).await?;
                Ok(TaskCancel::Stopping)
            }
            S::Scheduled | S::Queued | S::UpForRetry | S::Unschedulable => {
                let first = vec![update(task_id, -1, S::Cancelled)];
                Ok(TaskCancel::Cancelled(
                    self.advance(run_id, &run, first, now).await?.0,
                ))
            }
            S::Success | S::Failed | S::Cancelled | S::Skipped | S::UpstreamFailed => {
                Ok(TaskCancel::AlreadyFinished(state))
            }
        }
    }

    /// Cancels one instance of a mapped task (decision 82): one that hasn't started is
    /// cancelled at once (the task as a whole ends cancelled once its others have), a running
    /// one is stopped.
    async fn cancel_instance(
        &self,
        run_id: &RunId,
        run: &RunTasks,
        (task_id, map_index): (&TaskId, i32),
        now: Timestamp,
    ) -> Result<TaskCancel, ExecutionError> {
        use TaskInstanceState as S;
        let instance = run
            .instances
            .iter()
            .find(|i| &i.task_id == task_id && i.map_index == map_index)
            .ok_or_else(|| ExecutionError::UnknownInstance {
                run_id: run_id.to_owned(),
                task_id: task_id.clone(),
                map_index,
            })?;
        match instance.state {
            S::Running | S::CleaningUp => {
                self.db
                    .request_instance_cancel(run_id, task_id, map_index, now)
                    .await?;
                Ok(TaskCancel::Stopping)
            }
            S::Scheduled | S::Queued | S::UpForRetry | S::Unschedulable => {
                let first = vec![update(task_id, map_index, S::Cancelled)];
                Ok(TaskCancel::Cancelled(
                    self.advance(run_id, run, first, now).await?.0,
                ))
            }
            state => Ok(TaskCancel::AlreadyFinished(state)),
        }
    }

    /// Queues an `unschedulable` task again (`schedr tasks retry`); for a mapped task, its
    /// `unschedulable` instances.
    ///
    /// # Errors
    ///
    /// [`ExecutionError`] for an unknown run or task, or a database failure.
    pub async fn retry_task(
        &self,
        _: &InRound,
        run_id: &RunId,
        (task_id, map_index): (&TaskId, Option<i32>),
        now: Timestamp,
    ) -> Result<TaskRetry, ExecutionError> {
        let run = self.run(run_id).await?;
        if run.state.is_final() {
            return Ok(TaskRetry::RunFinished(run.state));
        }
        if run.dag.task(task_id).is_none() {
            return Err(ExecutionError::UnknownTask {
                run_id: run_id.to_owned(),
                task_id: task_id.clone(),
            });
        }
        let mut of_task = run
            .instances
            .iter()
            .filter(|i| &i.task_id == task_id)
            .filter(|i| map_index.is_none_or(|m| i.map_index == m));
        let Some(instance) = of_task
            .clone()
            .find(|i| i.state == TaskInstanceState::Unschedulable)
            .or_else(|| of_task.next())
        else {
            if let Some(map_index) = map_index.filter(|_| !run.instances.is_empty()) {
                return Err(ExecutionError::UnknownInstance {
                    run_id: run_id.to_owned(),
                    task_id: task_id.clone(),
                    map_index,
                });
            }
            return Ok(TaskRetry::RunQueued);
        };
        if instance.state == TaskInstanceState::Unschedulable
            && self
                .db
                .retry_unschedulable(run_id, (task_id, map_index), now)
                .await?
        {
            return Ok(TaskRetry::Queued(instance.id.as_str().to_owned()));
        }
        Ok(TaskRetry::NotUnschedulable(instance.state))
    }

    /// Fails a resource's user that waited too long for a worker, so the cleanup can run
    /// (decision 273); nothing if it isn't `unschedulable` any more. Returns the run's result,
    /// if it finished now, and the instances to stop (a mapped task's others, its step failed).
    ///
    /// # Errors
    ///
    /// [`ExecutionError`] for an unknown run or a database failure.
    pub async fn fail_unschedulable(
        &self,
        _: &InRound,
        run_id: &RunId,
        (task_id, map_index): (&TaskId, i32),
        reason: String,
        now: Timestamp,
    ) -> Result<(Option<RunState>, Vec<(TaskId, i32)>), ExecutionError> {
        let run = self.run(run_id).await?;
        let waiting = run.instances.iter().any(|i| {
            &i.task_id == task_id
                && i.map_index == map_index
                && i.state == TaskInstanceState::Unschedulable
        });
        if run.state.is_final() || !waiting {
            return Ok((None, Vec::new()));
        }
        let mut failed = update(task_id, map_index, TaskInstanceState::Failed);
        failed.reason = Some(reason);
        self.advance(run_id, &run, vec![failed], now).await
    }

    /// Ends a `wait_for` step (decision 353): with the other run's ID; `Failed` where the DAG
    /// routes it, or else the step fails (the user's B); `TimedOut`. Nothing if it isn't
    /// `queued` any more. Returns the run's result, if it finished now, and the instances to stop.
    ///
    /// # Errors
    ///
    /// [`ExecutionError`] for an unknown run or a database failure.
    pub async fn wait_ended(
        &self,
        _: &InRound,
        run_id: &RunId,
        task_id: &TaskId,
        ended: WaitEnd,
        now: Timestamp,
    ) -> Result<(Option<RunState>, Vec<(TaskId, i32)>), ExecutionError> {
        let run = self.run(run_id).await?;
        let instance = run
            .instances
            .iter()
            .find(|i| &i.task_id == task_id && i.map_index == -1);
        let Some(instance) = instance.filter(|i| i.state == TaskInstanceState::Queued) else {
            return Ok((None, Vec::new()));
        };
        if run.state.is_final() {
            return Ok((None, Vec::new()));
        }
        let routed = |outcome: &str| {
            run.dag
                .edges
                .iter()
                .any(|e| &e.from == task_id && e.on.iter().any(|on| on == outcome))
        };
        let (outcome, value) = match ended {
            WaitEnd::Ran { run_id } => (SUCCESS.to_owned(), json!(run_id)),
            WaitEnd::Failed {
                state,
                run_id: other,
            } => {
                if !routed(FAILED) {
                    let mut failed = update(task_id, -1, TaskInstanceState::Failed);
                    failed.reason = Some(format!(
                        "the run `{other}` it waits for ended `{state}`, and nothing here takes \
                         `.on(Failed)`"
                    ));
                    return self.advance(run_id, &run, vec![failed], now).await;
                }
                (FAILED.to_owned(), json!({"state": state, "run_id": other}))
            }
            WaitEnd::TimedOut => (TIMED_OUT.to_owned(), json!({})),
            WaitEnd::Event { value } => (SUCCESS.to_owned(), value),
            WaitEnd::Refused { reason } => {
                let mut failed = update(task_id, -1, TaskInstanceState::Failed);
                failed.reason = Some(reason);
                return self.advance(run_id, &run, vec![failed], now).await;
            }
        };
        self.db.store_output(&instance.id, &outcome, &value).await?;
        let ended = InstanceUpdate {
            outcome: Some(outcome),
            ..update(task_id, -1, TaskInstanceState::Success)
        };
        self.advance(run_id, &run, vec![ended], now).await
    }

    /// Moves a run forward after a task's state was changed directly (an assignment of a
    /// task being cancelled taken back as `cancelled`). Returns the run's result, if it
    /// finished now.
    ///
    /// # Errors
    ///
    /// [`ExecutionError`] for an unknown run or a database failure.
    pub async fn settle(
        &self,
        _: &InRound,
        run_id: &RunId,
        now: Timestamp,
    ) -> Result<Option<RunState>, ExecutionError> {
        let run = self.run(run_id).await?;
        if run.state.is_final() {
            return Ok(None);
        }
        Ok(self.advance(run_id, &run, Vec::new(), now).await?.0)
    }

    async fn run(&self, run_id: &RunId) -> Result<RunTasks, ExecutionError> {
        self.db
            .run_tasks(run_id)
            .await?
            .ok_or_else(|| ExecutionError::UnknownRun(run_id.to_string()))
    }

    /// Applies `first`, settles the run's other tasks, stores everything and finishes the run
    /// if it is done. Returns the run's result, if it finished, and the instances to stop.
    async fn advance(
        &self,
        run_id: &RunId,
        run: &RunTasks,
        first: Vec<InstanceUpdate>,
        now: Timestamp,
    ) -> Result<(Option<RunState>, Vec<(TaskId, i32)>), ExecutionError> {
        self.advance_in(run_id, run, first, now, None).await
    }

    /// As [`Self::advance`], its instances' changes and its end put in `held` when given
    /// ([`Self::runs_finished`]).
    async fn advance_in(
        &self,
        run_id: &RunId,
        run: &RunTasks,
        first: Vec<InstanceUpdate>,
        now: Timestamp,
        mut held: Option<&mut Held>,
    ) -> Result<(Option<RunState>, Vec<(TaskId, i32)>), ExecutionError> {
        let chosen = self.chosen_of(run_id, run, &first).await?;
        let mut progress = progress_of(run).with_chosen(chosen);
        let before = progress.snapshot();
        for change in &first {
            if let Ok(index) = usize::try_from(change.map_index) {
                progress.set_instance(&change.task_id, index, change.state);
                if let Some(outcome) = &change.outcome {
                    progress.set_instance_outcome(&change.task_id, index, outcome);
                }
                continue;
            }
            progress.set(&change.task_id, change.state);
            if let Some(outcome) = &change.outcome {
                progress.set_outcome(&change.task_id, outcome);
            }
        }
        // The successes now, in the order they arrived: after every stored one (M4B.4).
        let ending: Vec<TaskId> = first
            .iter()
            .filter(|u| u.map_index == -1 && u.state == TaskInstanceState::Success)
            .map(|u| u.task_id.clone())
            .collect();
        self.settle_all(run_id, &run.dag, &mut progress, &ending)
            .await?;
        let stops = self
            .store_in(
                run_id,
                &mut progress,
                &before,
                first,
                now,
                held.as_deref_mut(),
            )
            .await?;
        let result = progress.result();
        if let Some(result) = result {
            match held {
                Some(held) if run.dag.notify.is_empty() => {
                    held.ends
                        .push((run_id.to_owned(), run.dag.id.clone(), result));
                }
                Some(held) => {
                    self.store_held(held, now).await?;
                    self.finish(run_id, &run.dag, result, now).await?;
                }
                None => self.finish(run_id, &run.dag, result, now).await?,
            }
        }
        Ok((result, stops))
    }

    /// Settles a run, expanding each mapped task as it becomes ready, until nothing changes.
    async fn settle_all(
        &self,
        run_id: &RunId,
        dag: &Dag,
        progress: &mut RunProgress<'_>,
        ending: &[TaskId],
    ) -> Result<(), ExecutionError> {
        loop {
            progress.settle();
            let chose = self
                .store_first_of_outputs(run_id, progress, ending)
                .await?;
            let ready = progress.take_expansions();
            if ready.is_empty() {
                if chose {
                    continue;
                }
                return Ok(());
            }
            for task_id in ready {
                let expansion = self.expansion(run_id, dag, &task_id, progress).await?;
                progress.expand(&task_id, expansion);
            }
        }
    }

    /// How a mapped task expands: its dimensions' sizes from what it is mapped over (a lane:
    /// its upstream's instances), or why it can't (not a list, too many instances).
    async fn expansion(
        &self,
        run_id: &RunId,
        dag: &Dag,
        task_id: &TaskId,
        progress: &RunProgress<'_>,
    ) -> Result<Expansion, ExecutionError> {
        let Some(task) = dag.task(task_id) else {
            return Ok(Expansion::Fail(format!("no task `{task_id}`")));
        };
        let dims = mapping::dims(dag, task);
        let used: BTreeSet<&TaskId> = dims
            .iter()
            .filter_map(|(_, dim)| match dim {
                Dim::Values(value) => Some(value.references()),
                Dim::Lane(_) => None,
            })
            .flatten()
            .filter_map(Reference::upstream_task)
            .collect();
        // The states as this step has them: a result it applies isn't stored yet (B78).
        let known = |task: &TaskId, index: i32| {
            let index = usize::try_from(index).ok()?;
            progress.instances(task)?.states.get(index).copied()
        };
        let mut sources = mapping::sources(&self.db, dag, run_id, &used, known).await?;
        // Each whole task's outcome as this step has it too: `None` for skipped, absent while
        // it hasn't ended.
        for task in &used {
            match progress.states().get(*task) {
                Some(TaskInstanceState::Success) => {
                    let outcome = progress
                        .outcome(task)
                        .unwrap_or(schedr_model::DEFAULT_OUTCOME);
                    sources
                        .outcomes
                        .insert((*task).clone(), Some(outcome.to_owned()));
                }
                Some(TaskInstanceState::Skipped) => {
                    sources.outcomes.insert((*task).clone(), None);
                }
                _ => {
                    sources.outcomes.remove(*task);
                }
            }
        }
        let mut sizes = Vec::with_capacity(dims.len());
        for (name, dim) in &dims {
            let what = name.map_or_else(
                || "`.expand_kwargs()`".to_owned(),
                |name| format!("mapped argument `{name}`"),
            );
            let size = match dim {
                Dim::Lane(upstream) => progress.instances(upstream).map_or(0, |i| i.states.len()),
                Dim::Values(value) => match mapping::resolve_mapped(value, &sources) {
                    Ok(serde_json::Value::Array(items)) => {
                        if name.is_none() && items.iter().any(|item| !item.is_object()) {
                            return Ok(Expansion::Fail(format!(
                                "{what}: every element must be a dict of arguments"
                            )));
                        }
                        items.len()
                    }
                    Ok(other) => {
                        return Ok(Expansion::Fail(format!(
                            "{what}: expected a list, got {}",
                            mapping::kind_of(&other)
                        )));
                    }
                    Err(error) => return Ok(Expansion::Fail(format!("{what}: {error}"))),
                },
            };
            sizes.push(size);
        }
        Ok(match mapping::count(&sizes) {
            Some(n) if n <= self.max_instances => Expansion::Sizes(sizes),
            n => Expansion::Fail(format!(
                "`{task_id}` would have {} instances, more than [mapping] max_instances ({})",
                n.map_or_else(|| "too many".to_owned(), |n| n.to_string()),
                self.max_instances
            )),
        })
    }

    /// Stores what changed since `before` (`first` as given: the attempt's own change) and
    /// marks the instances to stop, in one transaction (an expansion's instances and its
    /// whole task's row together). Returns those.
    async fn store(
        &self,
        run_id: &RunId,
        progress: &mut RunProgress<'_>,
        before: &Snapshot,
        first: Vec<InstanceUpdate>,
        now: Timestamp,
    ) -> Result<Vec<(TaskId, i32)>, ExecutionError> {
        self.store_in(run_id, progress, before, first, now, None)
            .await
    }

    /// As [`Self::store`], the instances' changes put in `held` when given.
    async fn store_in(
        &self,
        run_id: &RunId,
        progress: &mut RunProgress<'_>,
        before: &Snapshot,
        first: Vec<InstanceUpdate>,
        now: Timestamp,
        held: Option<&mut Held>,
    ) -> Result<Vec<(TaskId, i32)>, ExecutionError> {
        let writes = self.write_changes(run_id, progress, before, first, now, held);
        Box::pin(self.db.atomically(writes)).await
    }

    /// Stores what each `first_of` that ended now keeps, `{"$value": ..., "winner": ...}`, with
    /// the first of what can have ended it in the order they ended. At once, as a mapped task
    /// after it expands over it (a crash here stores it again: nothing has read it).
    /// Returns whether one ended. One whose values are over what its options may give together
    /// (the sum of their `max_output_size`) fails instead. `ending` are the successes not
    /// stored yet, in the order they arrived: they ended after the stored ones.
    async fn store_first_of_outputs(
        &self,
        run_id: &RunId,
        progress: &mut RunProgress<'_>,
        ending: &[TaskId],
    ) -> Result<bool, ExecutionError> {
        let ended = progress.take_winners();
        let chose = !ended.is_empty();
        for (task_id, mut winners) in ended {
            let Some(task) = progress.dag().task(&task_id) else {
                continue;
            };
            // What each option may give, together (the user's, 2026-11-07): never smaller than
            // what they were each allowed, still bounded.
            let limit = progress
                .dag()
                .edges_into(&task_id)
                .filter(|edge| edge.kind != schedr_model::EdgeKind::Requirement)
                .filter_map(|edge| progress.dag().task(&edge.from))
                .map(|option| option.settings.max_output_size)
                .fold(0_u64, u64::saturating_add);
            let at_least = match &task.kind {
                TaskKind::FirstOf { at_least } => *at_least,
                _ => None,
            };
            let names: Vec<&TaskId> = winners.iter().collect();
            let order = self.db.ended_in_order(run_id, &names).await?;
            let rank = |winner: &TaskId| {
                order
                    .iter()
                    .position(|e| e == winner)
                    .or_else(|| {
                        let at = ending.iter().position(|e| e == winner)?;
                        Some(order.len() + at)
                    })
                    .unwrap_or(usize::MAX)
            };
            winners.sort_by_key(rank);
            winners.truncate(crate::progress::need_of(at_least));
            let names: Vec<&TaskId> = winners.iter().collect();
            let outputs = self.db.outputs_of(run_id, &names).await?;
            let value = |winner: &TaskId| {
                outputs
                    .get(winner)
                    .cloned()
                    .unwrap_or(serde_json::Value::Null)
            };
            let (output, outcome) = if at_least.is_some() {
                let values: Vec<_> = winners.iter().map(value).collect();
                (
                    json!({"$value": values, "winner": winners}),
                    SUCCESS.to_owned(),
                )
            } else {
                let winner = winners.first();
                let outcome = winner.and_then(|w| progress.outcome(w)).unwrap_or(SUCCESS);
                (
                    json!({
                        "$value": winner.map_or(serde_json::Value::Null, value),
                        "winner": winner.map(TaskId::as_str),
                    }),
                    outcome.to_owned(),
                )
            };
            let size = serde_json::to_vec(&output["$value"]).map_or(0, |bytes| bytes.len());
            if u64::try_from(size).unwrap_or(u64::MAX) > limit {
                let reason = format!(
                    "{OUTPUT_TOO_LARGE}: what it chose is {size} bytes, over the {limit} its \
                     options may give together"
                );
                progress.fail_first_of(&task_id, reason);
                continue;
            }
            self.db
                .store_task_output(run_id, &task_id, &outcome, &output)
                .await?;
            progress.set_outcome(&task_id, &outcome);
        }
        Ok(chose)
    }

    async fn write_changes(
        &self,
        run_id: &RunId,
        progress: &mut RunProgress<'_>,
        before: &Snapshot,
        first: Vec<InstanceUpdate>,
        now: Timestamp,
        held: Option<&mut Held>,
    ) -> Result<Vec<(TaskId, i32)>, ExecutionError> {
        let changes = progress.changes_since(before);
        if !changes.created.is_empty() {
            self.db
                .create_instances_of(run_id, Some(progress.dag()), &changes.created, now)
                .await?;
        }
        let mut updates = first;
        for (task_id, map_index, state) in changes.updated {
            let given = updates
                .iter()
                .any(|u| u.task_id == task_id && u.map_index == map_index && u.state == state);
            if given {
                continue;
            }
            let mut next = update(&task_id, map_index, state);
            if state == TaskInstanceState::Queued {
                next.ready_at = Some(now);
            }
            if map_index == -1 {
                if is_first_of(progress.dag(), &task_id) && state == TaskInstanceState::Success {
                    next.outcome = progress.outcome(&task_id).map(str::to_owned);
                }
                next.reason = progress.reason(&task_id).map(str::to_owned);
                next.map_sizes = progress.instances(&task_id).map(|i| i.sizes.clone());
            }
            updates.push(next);
        }
        // Held, the changes are stored after the instances' cancels below: they set apart
        // columns (`cancel_requested_at`), so either order stores the same.
        if let Some(held) = held {
            held.updates.push((run_id.to_owned(), updates));
        } else {
            self.db.update_instances(run_id, &updates, now).await?;
        }
        let mut stops = Vec::new();
        for (task_id, index) in progress.take_stops() {
            let map_index = i32::try_from(index).unwrap_or(i32::MAX);
            self.db
                .request_instance_cancel(run_id, &task_id, map_index, now)
                .await?;
            stops.push((task_id, map_index));
        }
        Ok(stops)
    }
}

impl Execution {
    /// What the run's `@branch` tasks chose (their outputs), for those that have succeeded or
    /// succeed with `first`.
    async fn chosen_of(
        &self,
        run_id: &RunId,
        run: &RunTasks,
        first: &[InstanceUpdate],
    ) -> Result<BTreeMap<TaskId, Vec<TaskId>>, ExecutionError> {
        let succeeded = |task: &TaskId| {
            first
                .iter()
                .any(|c| &c.task_id == task && c.state == TaskInstanceState::Success)
                || run
                    .instances
                    .iter()
                    .any(|i| &i.task_id == task && i.state == TaskInstanceState::Success)
        };
        let branches: Vec<&TaskId> = run
            .dag
            .tasks
            .iter()
            .filter(|t| matches!(t.kind, TaskKind::Python { branch: true, .. }))
            .map(|t| &t.id)
            .filter(|id| succeeded(id))
            .collect();
        if branches.is_empty() {
            return Ok(BTreeMap::new());
        }
        let outputs = self.db.outputs_of(run_id, &branches).await?;
        Ok(outputs
            .into_iter()
            .map(|(task, output)| {
                let chosen = output
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|id| id.as_str().and_then(|id| TaskId::new(id).ok()))
                    .collect();
                (task, chosen)
            })
            .collect())
    }
}

/// A run's progress as stored: its tasks (the `-1` rows) and the instances of the mapped
/// tasks that expanded.
fn is_first_of(dag: &Dag, task: &TaskId) -> bool {
    dag.task(task)
        .is_some_and(|task| matches!(task.kind, TaskKind::FirstOf { .. }))
}

fn progress_of(run: &RunTasks) -> RunProgress<'_> {
    let mut instances: BTreeMap<TaskId, Instances> = BTreeMap::new();
    for row in run.instances.iter().filter(|i| i.map_index >= 0) {
        let entry = instances
            .entry(row.task_id.clone())
            .or_insert_with(|| Instances {
                sizes: Vec::new(),
                states: Vec::new(),
                outcomes: Vec::new(),
            });
        entry.states.push(row.state);
        entry.outcomes.push(row.outcome.clone());
    }
    for row in run.instances.iter().filter(|i| i.map_index == -1) {
        if let Some(entry) = instances.get_mut(&row.task_id) {
            entry.sizes = row
                .map_sizes
                .clone()
                .unwrap_or_else(|| vec![entry.states.len()]);
        }
    }
    RunProgress::new(&run.dag, states_of(run))
        .with_cancelling(run.cancel_requested)
        .with_failed_cleanup(
            run.instances
                .iter()
                .any(|i| i.cleanup_result.is_some_and(CleanupResult::fails_the_run)),
        )
        .with_outcomes(outcomes_of(run))
        .with_instances(instances)
}

fn outcomes_of(run: &RunTasks) -> BTreeMap<TaskId, String> {
    run.instances
        .iter()
        .filter(|i| i.map_index == -1)
        .filter_map(|i| Some((i.task_id.clone(), i.outcome.clone()?)))
        .collect()
}

fn states_of(run: &RunTasks) -> BTreeMap<TaskId, TaskInstanceState> {
    run.instances
        .iter()
        .filter(|i| i.map_index == -1)
        .map(|i| (i.task_id.clone(), i.state))
        .collect()
}

/// A plain state change; empty tasks (and mapped tasks as a whole) that succeed get the
/// success outcome.
fn update(task_id: &TaskId, map_index: i32, state: TaskInstanceState) -> InstanceUpdate {
    InstanceUpdate {
        task_id: task_id.clone(),
        map_index,
        state,
        ready_at: None,
        outcome: (state == TaskInstanceState::Success).then(|| SUCCESS.to_owned()),
        used_retry: false,
        reason: None,
        map_sizes: None,
    }
}
