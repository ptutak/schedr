//! The `Parcel` node's attempts (M5.5d): the master carries one as a `TriggerDagOperator`'s
//! (decision 361), its Parcel's ID recorded with the attempt when it starts, so a master stopped
//! in between queues it once (`send_parcel` keeps one per ID); a retry takes the ID its first
//! attempt recorded, so the receiving depot drops the repeat.

use schedr_model::AttemptId;
use schedr_model::{Dag, RunId, RunKind, TaskId, TaskInstanceId};
use std::sync::Arc;

use jiff::Timestamp;
use uuid::Uuid;

use super::OutState;
use crate::database::{Database, DbError};
use crate::query::{db_time, from_name, in_tx, on_pool, parse_time, sql};

/// The open `Parcel` attempts, as the probe checks them too (decision 502): `FROM ... WHERE`.
macro_rules! parcel_attempts_from {
    () => {
        "FROM attempts a JOIN task_instances t ON t.id = a.task_instance_id JOIN runs r ON r.id = t.run_id LEFT JOIN parcels_out p ON p.id = a.parcel_id WHERE a.status IS NULL AND a.parcel_id IS NOT NULL"
    };
}
pub(crate) use parcel_attempts_from;

/// A `Parcel` node's open attempt, with its Parcel's state as its sender knows it.
#[derive(Debug, Clone)]
pub struct ParcelAttempt {
    /// The attempt's ID.
    pub id: AttemptId,
    /// Its task instance.
    pub instance_id: TaskInstanceId,
    /// Its run.
    pub run_id: RunId,
    /// Its task.
    pub task_id: TaskId,
    /// Its instance's map index (-1: not mapped).
    pub map_index: i32,
    /// When the attempt started.
    pub started_at: Timestamp,
    /// The Parcel's ID, recorded at its start.
    pub parcel_id: String,
    /// The Parcel's state in the outbox; `None` while it isn't queued yet.
    pub state: Option<OutState>,
    /// The run's DAG version.
    pub dag: Arc<Dag>,
    /// Its run or its task was asked to cancel.
    pub cancel_requested: bool,
    /// The run's kind.
    pub run_kind: RunKind,
    /// The run's `planned_for`.
    pub planned_for: Timestamp,
    /// The run's `since`.
    pub since: Timestamp,
}

impl Database {
    /// Starts a queued `Parcel` node's attempt: the instance `running`, its try counted, its
    /// Parcel's ID `parcel_id` recorded on it ([`parcel_id`](super::parcel_id), the same for
    /// each try). With the attempt's ID, its try and the Parcel's ID; `None` when it isn't
    /// queued any more (another round took it).
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails.
    pub async fn start_parcel_attempt(
        &self,
        instance_id: &TaskInstanceId,
        parcel_id: &str,
        now: Timestamp,
    ) -> Result<Option<(AttemptId, u32, String)>, DbError> {
        const CLAIM: &str = "UPDATE task_instances SET state = 'running', \
            try_number = try_number + 1, ready_at = NULL, queued_reason = NULL, updated_at = $1{ts} \
            WHERE id = $2{uuid} AND state = 'queued'";
        const TRY: &str = "SELECT try_number FROM task_instances WHERE id = $1{uuid}";
        const INSERT: &str = "INSERT INTO attempts \
            (id, task_instance_id, try_number, assigned_at, started_at, parcel_id) \
            VALUES ($1{uuid}, $2{uuid}, $3, $4{ts}, $4{ts}, $5{uuid})";
        let id = Uuid::now_v7().to_string();
        let now = db_time(now);
        let started: Option<(i32, String)> = in_tx!(self, |tx, backend| {
            let claimed = crate::query::query(sql(backend, CLAIM))
                .bind(&now)
                .bind(instance_id)
                .execute(&mut *tx)
                .await?
                .rows_affected();
            if claimed == 1 {
                let try_number: i32 = crate::query::query_scalar(sql(backend, TRY))
                    .bind(instance_id)
                    .fetch_one(&mut *tx)
                    .await?;
                crate::query::query(sql(backend, INSERT))
                    .bind(&id)
                    .bind(instance_id)
                    .bind(try_number)
                    .bind(&now)
                    .bind(parcel_id)
                    .execute(&mut *tx)
                    .await?;
                Some((try_number, parcel_id.to_owned()))
            } else {
                None
            }
        });
        Ok(started
            .map(|(n, parcel_id)| (AttemptId::new(id), u32::try_from(n).unwrap_or(0), parcel_id)))
    }

    /// The `Parcel` nodes' attempts still open, each with its Parcel's state in the outbox.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or a row doesn't read.
    pub async fn parcel_attempts(&self) -> Result<Vec<ParcelAttempt>, DbError> {
        const OPEN: &str = concat!(
            "SELECT a.id{text}, t.id{text}, t.run_id{text}, t.task_id, t.map_index, \
            {ts<}a.assigned_at{>ts}, a.parcel_id{text}, p.state, r.dag_version_id{text}, \
            (r.cancel_requested_at IS NOT NULL OR t.cancel_requested_at IS NOT NULL), \
            r.kind, {ts<}r.planned_for{>ts}, {ts<}r.since{>ts} ",
            parcel_attempts_from!(),
            " ORDER BY a.assigned_at, a.id"
        );
        type Row = (
            String,
            String,
            String,
            String,
            i32,
            String,
            String,
            Option<String>,
            String,
            bool,
            String,
            String,
            String,
        );
        if self.skipped(crate::probe::Check::ParcelAttempts).await? {
            return Ok(Vec::new());
        }
        let rows: Vec<Row> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, OPEN))
                .fetch_all(pool)
                .await?
        });
        let mut found = Vec::with_capacity(rows.len());
        for row in rows {
            found.push(ParcelAttempt {
                id: row.0.into(),
                instance_id: row.1.into(),
                run_id: row.2.into(),
                task_id: TaskId::new(&row.3).map_err(|e| DbError::InvalidData {
                    what: "task_instances.task_id",
                    reason: e.to_string(),
                })?,
                map_index: row.4,
                started_at: parse_time("attempts.assigned_at", &row.5)?,
                parcel_id: row.6,
                state: row.7.as_deref().map(OutState::parse).transpose()?,
                dag: self.dag_version(&row.8).await?,
                cancel_requested: row.9,
                run_kind: from_name("runs.kind", row.10)?,
                planned_for: parse_time("runs.planned_for", &row.11)?,
                since: parse_time("runs.since", &row.12)?,
            });
        }
        Ok(found)
    }

    /// The ID of the Parcel `task` (a `Parcel` node) of run `run_id` sent, once its attempt
    /// started: what its replies come to.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails.
    pub async fn parcel_id_of(
        &self,
        run_id: &RunId,
        task_id: &TaskId,
    ) -> Result<Option<String>, DbError> {
        const SENT: &str = "SELECT a.parcel_id{text} FROM attempts a \
            JOIN task_instances t ON t.id = a.task_instance_id \
            WHERE t.run_id = $1{uuid} AND t.task_id = $2 AND a.parcel_id IS NOT NULL \
            ORDER BY a.try_number LIMIT 1";
        let found: Option<String> = on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, SENT))
                .bind(run_id)
                .bind(task_id)
                .fetch_optional(pool)
                .await?
        });
        Ok(found)
    }
}
