//! Attempts: one try of a task instance on a worker.
//!
//! An assignment is stored **before** `AssignTask` is sent: the task instance becomes
//! `running` and its try number goes up, in one transaction that only succeeds while it is
//! `queued` (two passes can't assign it twice). An attempt's first end wins: delivery is at
//! least once, so a repeated `Finished` changes nothing (see archive/PROJECT.md, Task assignment).

use schedr_model::TaskInstanceId;
use schedr_model::{
    AttemptId, AttemptStatus, CleanupResult, Dag, DagId, RunId, RunKind, TaskId, TaskInstanceState,
    WorkerId,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use jiff::Timestamp;
use uuid::Uuid;

use crate::database::{Database, DbError, VersionCode};
use crate::query::{db_time, from_json, from_name, in_tx, on_pool, parse_time, sql, sql_text};

/// An attempt a worker runs, not one the master holds (a `TriggerDagOperator`'s, waiting for
/// its run, or a `Parcel` node's, for its receipts): only these take a slot, count among a
/// DAG's running tasks or are told to a worker (agy's review of M5.5d2).
macro_rules! worker_attempt {
    () => {
        "a.chained_run_id IS NULL AND a.parcel_id IS NULL"
    };
}
pub(crate) use worker_attempt;

/// The rows of open assignments not started yet, whenever and wherever (the read's cutoff and
/// workers left out: its check says yes more often, never less; decision 485).
macro_rules! unstarted_any_time_from {
    () => {
        concat!(
            "FROM attempts a WHERE a.status IS NULL AND ",
            $crate::attempts::worker_attempt!(),
            " AND a.started_at IS NULL"
        )
    };
}
pub(crate) use unstarted_any_time_from;

/// The rows of moved cleanups not started yet, whenever and wherever (as above).
macro_rules! unstarted_cleanups_any_time_from {
    () => {
        concat!(
            "FROM attempts a WHERE a.status IS NULL AND ",
            $crate::attempts::worker_attempt!(),
            " AND a.moved_at IS NOT NULL"
        )
    };
}
pub(crate) use unstarted_cleanups_any_time_from;

/// The rows of a replaced incarnation's open attempts: the read's `FROM ... WHERE` and its probe check's (decision 485).
macro_rules! replaced_from {
    () => {
        "FROM attempts WHERE status IS NULL AND replaced_at IS NOT NULL"
    };
}
pub(crate) use replaced_from;

/// The rows of unschedulable instances of running runs: the read's `FROM ... WHERE` and its probe check's (decision 485).
macro_rules! unschedulable_from {
    () => {
        "FROM task_instances t JOIN runs r ON r.id = t.run_id WHERE t.state = 'unschedulable' AND r.state = 'running'"
    };
}
pub(crate) use unschedulable_from;

/// The rows of open `TriggerDagOperator` attempts: the read's `FROM ... WHERE` and its probe check's (decision 485).
macro_rules! chained_from {
    () => {
        "FROM attempts a JOIN task_instances t ON t.id = a.task_instance_id JOIN runs r ON r.id = t.run_id LEFT JOIN runs c ON c.id = a.chained_run_id WHERE a.status IS NULL AND a.chained_run_id IS NOT NULL"
    };
}
pub(crate) use chained_from;

/// The rows queued for assignment at `$1`: the read's `FROM ... WHERE` and its probe check's (decision 485).
/// Only `runs` is joined (M5.2g): a run's version and that version's parse always exist
/// (foreign keys, enforced on both databases), so joining them filtered nothing; what was read
/// of them comes from the cache ([`Database::version_code`]).
macro_rules! ready_from {
    () => {
        "FROM task_instances t JOIN runs r ON r.id = t.run_id WHERE t.state = 'queued' AND t.ready_at <= $1{ts} AND (t.look_at IS NULL OR t.look_at <= $1{ts}) AND r.state = 'running' AND t.cancel_requested_at IS NULL"
    };
}
pub(crate) use ready_from;

/// The rows of moved cleanups waiting for a worker, whenever they may go: the read's `FROM ... WHERE` and its probe check's (decision 485).
macro_rules! waiting_cleanups_any_time_from {
    () => {
        concat!(
            "FROM attempts a WHERE a.status IS NULL AND a.worker_id IS NULL AND ",
            $crate::attempts::worker_attempt!()
        )
    };
}
pub(crate) use waiting_cleanups_any_time_from;

mod assign;
mod cleanups;
mod ends;
mod outputs;
mod starts;
#[cfg(test)]
mod tests;
pub use assign::{ChainedAttempt, ReadyInstance, Unschedulable};
use assign::{ReadyRow, ready};
pub use ends::{AttemptEnd, CleanupEnd, ENDS_PER_STATEMENT};
use outputs::OUTPUTS_PER_QUERY;
pub use outputs::{InstanceResult, UpstreamReads};
pub use starts::ActiveAttempt;
#[cfg(test)]
use starts::UNSTARTED_ATTEMPTS;

/// A stored attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent facts of one row, each its own column"
)]
pub struct StoredAttempt {
    /// Its ID.
    pub id: AttemptId,
    /// Its task instance.
    pub instance_id: TaskInstanceId,
    /// The run.
    pub run_id: RunId,
    /// The task.
    pub task_id: TaskId,
    /// Its try number.
    pub try_number: u32,
    /// The worker it was assigned to.
    pub worker_id: WorkerId,
    /// How it ended; `None` while it runs.
    pub status: Option<AttemptStatus>,
    /// Whether the worker reported `Started`.
    pub started: bool,
    /// Its task instance's place among a mapped task's instances; -1 for an unmapped task.
    pub map_index: i32,
    /// Whether the task's result is kept while its cleanup runs.
    pub result_kept: bool,
    /// How many times its cleanup moved to another worker.
    pub cleanup_moves: u32,
    /// Its cleanup's current holder (decision 534): 0 the task's own run, one more for each
    /// worker a moved cleanup was given to. Only that holder's reports of the cleanup count.
    pub cleanup_holder: u32,
    /// Whether its moved cleanup was assigned, and hasn't been started yet.
    pub moving: bool,
    /// Whether a replaced incarnation left it behind (decision 443): its process may run on, so
    /// only the hold's end (`end_replaced`) ends it.
    pub held: bool,
}

impl StoredAttempt {
    /// Its current hold (decision 535): the task's own run, or its moved cleanup's current
    /// holder. What a worker holding it names it by.
    #[must_use]
    pub fn hold(&self) -> schedr_model::hold::HoldId {
        schedr_model::hold::HoldId::new(self.id.as_str(), self.cleanup_holder)
    }
}

type AttemptRow = (
    String,
    String,
    String,
    String,
    i32,
    Option<String>,
    Option<String>,
    bool,
    i32,
    bool,
    i32,
    i32,
    bool,
    bool,
);

const ATTEMPT_BY_ID: &str = "SELECT a.id{text}, a.task_instance_id{text}, t.run_id{text}, \
    t.task_id, a.try_number, a.worker_id, a.status, a.started_at IS NOT NULL, \
    t.map_index, a.task_result IS NOT NULL, a.cleanup_moves, a.cleanup_holder, \
    a.moved_at IS NOT NULL, a.replaced_at IS NOT NULL \
    FROM attempts a JOIN task_instances t ON t.id = a.task_instance_id \
    WHERE a.id = $1{uuid}";
const OPEN_ATTEMPTS: &str = concat!(
    "SELECT a.id{text}, a.task_instance_id{text}, t.run_id{text}, \
    t.task_id, a.try_number, a.worker_id, a.status, a.started_at IS NOT NULL, \
    t.map_index, a.task_result IS NOT NULL, a.cleanup_moves, a.cleanup_holder, \
    a.moved_at IS NOT NULL, a.replaced_at IS NOT NULL \
    FROM attempts a JOIN task_instances t ON t.id = a.task_instance_id \
    WHERE a.status IS NULL AND ",
    worker_attempt!(),
    " AND ($1 IS NULL OR a.worker_id = $1) \
    ORDER BY a.assigned_at, a.id"
);

impl Database {
    /// An attempt by its ID.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the statement fails or a row doesn't read.
    pub async fn attempt(&self, attempt_id: &AttemptId) -> Result<Option<StoredAttempt>, DbError> {
        let query = ATTEMPT_BY_ID;
        let row: Option<AttemptRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, query))
                .bind(attempt_id)
                .fetch_optional(pool)
                .await?
        });
        row.map(stored_attempt).transpose()
    }

    /// Attempts still running (no end recorded), of one worker or of every worker.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn open_attempts(
        &self,
        worker_id: Option<&WorkerId>,
    ) -> Result<Vec<StoredAttempt>, DbError> {
        let query = OPEN_ATTEMPTS;
        let rows: Vec<AttemptRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, query))
                .bind(worker_id)
                .fetch_all(pool)
                .await?
        });
        rows.into_iter().map(stored_attempt).collect()
    }

    /// Several attempts by ID (M4B.4: a turn's `Finished`s read in one query); those that
    /// don't exist are left out.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn attempts_by_ids(&self, ids: &[&AttemptId]) -> Result<Vec<StoredAttempt>, DbError> {
        const BY_IDS: &str = "SELECT a.id{text}, a.task_instance_id{text}, t.run_id{text}, \
            t.task_id, a.try_number, a.worker_id, a.status, a.started_at IS NOT NULL, \
            t.map_index, a.task_result IS NOT NULL, a.cleanup_moves, a.cleanup_holder, \
            a.moved_at IS NOT NULL, a.replaced_at IS NOT NULL \
            FROM attempts a JOIN task_instances t ON t.id = a.task_instance_id \
            WHERE a.id IN (SELECT value{uuid} FROM {json_each}($1{json}))";
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let list = crate::query::to_json(&ids);
        let rows: Vec<AttemptRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, BY_IDS))
                .bind(&list)
                .fetch_all(pool)
                .await?
        });
        rows.into_iter().map(stored_attempt).collect()
    }
}

fn task_id_of(text: String) -> Result<TaskId, DbError> {
    TaskId::new(text).map_err(|e| DbError::InvalidData {
        what: "task_instances.task_id",
        reason: e.to_string(),
    })
}

fn stored_attempt(row: AttemptRow) -> Result<StoredAttempt, DbError> {
    let (
        id,
        instance_id,
        run_id,
        task_id,
        try_number,
        worker_id,
        status,
        started,
        map_index,
        kept,
        moves,
        holder,
        moving,
        held,
    ) = row;
    Ok(StoredAttempt {
        id: id.into(),
        instance_id: instance_id.into(),
        run_id: run_id.into(),
        task_id: task_id_of(task_id)?,
        try_number: u32::try_from(try_number).unwrap_or(0),
        worker_id: WorkerId::new(worker_id.unwrap_or_default()),
        status: status
            .map(|s| from_name("attempts.status", s))
            .transpose()?,
        started,
        map_index,
        result_kept: kept,
        cleanup_moves: u32::try_from(moves).unwrap_or(0),
        cleanup_holder: u32::try_from(holder).unwrap_or(0),
        moving,
        held,
    })
}
