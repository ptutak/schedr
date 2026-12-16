//! The fault-injection harness (decision 98): a master operation run once per write it makes,
//! that write failing as a database error would, each time from a fresh state, then checked
//! for anything left half-done, in the database and against the master's memory. A path that
//! can leave half a state fails its test the day it is written.

use std::collections::BTreeSet;

use schedr_db::Database;
use schedr_db::attempts::StoredAttempt;
use schedr_db::instances::RunTasks;
use schedr_model::{RunId, TaskId, TaskInstanceId, TaskInstanceState, WorkerState};

use crate::dispatch::Dispatcher;

/// One master operation to put through [`fail_each_write`]: how to set its state up, how to
/// run it (as the master does: inside a transaction where the master opens one), and where
/// to look afterwards.
pub(crate) trait Scenario: Sized {
    /// A fresh state for the operation.
    async fn setup() -> Self;
    /// The operation; its error is ignored (a failed write is expected to make it fail).
    async fn run(&mut self);
    /// Its database.
    fn db(&self) -> &Database;
    /// The run it works on.
    fn run_id(&self) -> &str;
    /// The master's memory to compare with the database.
    fn dispatcher(&self) -> &Dispatcher;
    /// Checks of its own beyond [`half_done`] (the core's connections, say).
    async fn extra(&self) -> Vec<String> {
        Vec::new()
    }
    /// What the master does next, healthy, after a failed run (its next round): for a state
    /// that is consistent but never looked at again, [`Self::extra`] then checks that it moved.
    async fn recover(&mut self) {}
}

/// Runs the scenario once to count its writes (it must leave nothing half-done), then once per
/// write with that write failing. Returns the writes counted and every half-done state found,
/// each with the write that failed.
///
/// # Panics
///
/// If the scenario makes no write (the test would prove nothing), or leaves a half-done state
/// without any failure.
pub(crate) async fn fail_each_write<S: Scenario>() -> (u64, Vec<String>) {
    let mut clean = S::setup().await;
    clean.db().count_writes();
    clean.run().await;
    let writes = clean.db().writes();
    clean.recover().await;
    assert!(writes > 0, "the scenario makes no write: it proves nothing");
    let mut baseline = half_done(clean.db(), &RunId::new(clean.run_id()), clean.dispatcher()).await;
    baseline.extend(clean.extra().await);
    assert!(
        baseline.is_empty(),
        "half-done without any failure: {baseline:?}"
    );
    let mut found = Vec::new();
    for nth in 1..=writes {
        let mut scenario = S::setup().await;
        scenario.db().fail_write(nth);
        scenario.run().await;
        scenario.db().count_writes();
        scenario.recover().await;
        let mut problems = half_done(
            scenario.db(),
            &RunId::new(scenario.run_id()),
            scenario.dispatcher(),
        )
        .await;
        problems.extend(scenario.extra().await);
        for problem in problems {
            found.push(format!("write {nth} of {writes} failing: {problem}"));
        }
    }
    (writes, found)
}

/// What is half-done in `run_id` and its workers: a task running (or cleaning up) without
/// exactly one open attempt, or not running with one; a finished run with work left; an open
/// attempt the master's memory doesn't hold a slot for, or a slot held for an ended attempt;
/// a cancel queued with no reason stored for it; the limits' counts other than the open
/// attempts.
pub(crate) async fn half_done(
    db: &Database,
    run_id: &RunId,
    dispatcher: &Dispatcher,
) -> Vec<String> {
    use TaskInstanceState as S;
    let mut found = Vec::new();
    let Some(run) = db.run_tasks(run_id).await.expect("the run reads") else {
        return vec![format!("run `{run_id}` is gone")];
    };
    let open: Vec<_> = db
        .open_attempts(None)
        .await
        .expect("the attempts read")
        .into_iter()
        .filter(|a| a.run_id == run_id)
        .collect();
    // A `TriggerDagOperator`'s attempt is open too, with no worker and no slot, and so is a
    // `Parcel` node's.
    let mut chained: Vec<TaskInstanceId> = db
        .chained_attempts()
        .await
        .expect("the attempts read")
        .into_iter()
        .filter(|a| a.run_id == run_id)
        .map(|a| a.instance_id)
        .collect();
    chained.extend(
        db.parcel_attempts()
            .await
            .expect("the attempts read")
            .into_iter()
            .filter(|a| a.run_id == run_id)
            .map(|a| a.instance_id),
    );
    let mapped: BTreeSet<&TaskId> = run
        .dag
        .tasks
        .iter()
        .filter(|t| t.expand.is_some())
        .map(|t| &t.id)
        .collect();
    for instance in &run.instances {
        // A mapped task's own row stands for its instances: it runs with no attempt.
        if instance.map_index == -1 && mapped.contains(&instance.task_id) {
            continue;
        }
        let attempts = open.iter().filter(|a| a.instance_id == instance.id).count()
            + chained.iter().filter(|a| **a == instance.id).count();
        let active = matches!(instance.state, S::Running | S::CleaningUp);
        let name = if instance.map_index >= 0 {
            format!("`{}[{}]`", instance.task_id, instance.map_index)
        } else {
            format!("`{}`", instance.task_id)
        };
        if active && attempts != 1 {
            found.push(format!(
                "{name} is {:?} with {attempts} open attempts",
                instance.state
            ));
        }
        if !active && attempts > 0 {
            found.push(format!(
                "{name} is {:?} with an open attempt",
                instance.state
            ));
        }
    }
    if run.state.is_final() {
        let left: Vec<String> = run
            .instances
            .iter()
            .filter(|i| !i.state.is_final())
            .map(|i| format!("`{}`", i.task_id))
            .collect();
        if !left.is_empty() {
            found.push(format!(
                "the run ended {:?} with {} unfinished",
                run.state,
                left.join(", ")
            ));
        }
    }
    cancel_problems(&run, &open, dispatcher, &mut found);
    slot_problems(db, run_id, &open, dispatcher, &mut found).await;
    count_problems(db, dispatcher, &mut found).await;
    found
}

/// Once read, the concurrency limits' counts hold exactly the open attempts (decision 88A:
/// a rolled-back change leaves them as stored).
async fn count_problems(db: &Database, dispatcher: &Dispatcher, found: &mut Vec<String>) {
    let active = dispatcher.active();
    if !active.is_loaded() {
        return;
    }
    let all_open = db.open_attempts(None).await.expect("the attempts read");
    let open: BTreeSet<&str> = all_open.iter().map(|a| a.id.as_str()).collect();
    let counted = active.attempt_ids();
    for attempt in open.difference(&counted) {
        found.push(format!(
            "attempt `{attempt}` open, not counted for the limits"
        ));
    }
    for attempt in counted.difference(&open) {
        found.push(format!(
            "attempt `{attempt}` counted for the limits, not open"
        ));
    }
}

/// A cancel queued for the next step must have its reason stored: the task or the run being
/// cancelled, or its mapped step failed (B51: a rolled-back change queued one anyway).
fn cancel_problems(
    run: &RunTasks,
    open: &[StoredAttempt],
    dispatcher: &Dispatcher,
    found: &mut Vec<String>,
) {
    use TaskInstanceState as S;
    for (worker, attempt_id) in dispatcher.queued_cancels() {
        // Queued under its hold's ID (decision 535): found by its attempt, and only its current
        // hold (agy's sixth review of B304).
        let hold = schedr_model::hold::HoldId::parse(&attempt_id);
        let Some(attempt) = open
            .iter()
            .find(|a| a.id == hold.attempt() && a.hold() == hold)
        else {
            continue;
        };
        let step_failed = run.instances.iter().any(|i| {
            i.task_id == attempt.task_id
                && i.map_index == -1
                && attempt.map_index >= 0
                && matches!(i.state, S::Failed | S::UpstreamFailed)
        });
        let justified = run.cancels_instance(&attempt.instance_id) || step_failed;
        if !justified {
            found.push(format!(
                "a cancel of `{}` queued for `{worker}`, with no cancel or failure stored",
                attempt.task_id
            ));
        }
    }
}

/// The master's memory holds a slot for every open attempt of the run, and none for one that
/// ended; a worker stored as gone (lost, offline) has no open attempt.
async fn slot_problems(
    db: &Database,
    run_id: &RunId,
    open: &[StoredAttempt],
    dispatcher: &Dispatcher,
    found: &mut Vec<String>,
) {
    // A moved cleanup waiting for a worker holds no slot, nor what a replaced incarnation left.
    for attempt in open.iter().filter(|a| !a.worker_id.is_empty() && !a.held) {
        // A task's slot, or a wait step's watcher slot (a sensor's).
        let held = dispatcher
            .workers()
            .get(attempt.worker_id.as_str())
            .is_some_and(|w| {
                w.attempts.contains(&attempt.id) || w.wait_steps.contains(&attempt.id)
            });
        if !held {
            found.push(format!(
                "attempt of `{}` open in the database, no slot held on `{}` in memory",
                attempt.task_id, attempt.worker_id
            ));
        }
    }
    let open_ids: BTreeSet<&str> = open.iter().map(|a| a.id.as_str()).collect();
    // A gone worker's open attempts of any run, not only this one.
    let all_open = db.open_attempts(None).await.expect("the attempts read");
    for worker in db.workers().await.expect("the workers read") {
        let gone = matches!(worker.state, WorkerState::Lost | WorkerState::Offline);
        // But what a replaced incarnation left, until its hold's end (B374).
        if gone && all_open.iter().any(|a| a.worker_id == worker.id && !a.held) {
            found.push(format!(
                "worker `{}` stored {:?} with an attempt still open",
                worker.id, worker.state
            ));
        }
        let Some(memory) = dispatcher.workers().get(worker.id.as_str()) else {
            continue;
        };
        for attempt in &memory.attempts {
            let of_run = db
                .attempt(attempt)
                .await
                .expect("the attempt reads")
                .is_some_and(|a| a.run_id == run_id);
            if of_run && !open_ids.contains(attempt.as_str()) {
                found.push(format!(
                    "a slot held on `{}` in memory for an attempt that ended",
                    worker.id
                ));
            }
        }
    }
}
