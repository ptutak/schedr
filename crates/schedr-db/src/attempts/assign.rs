//! Ready instances assigned and claimed, chained attempts started, an assignment undone; the unschedulable requeued.

use super::{
    Arc, BTreeMap, BTreeSet, Dag, Database, DbError, RunKind, TaskId, TaskInstanceState, Timestamp,
    Uuid, VersionCode, db_time, from_name, in_tx, on_pool, parse_time, sql, sql_text, task_id_of,
};
use schedr_model::{AttemptId, RunId, TaskInstanceId, WorkerId};

/// The most instances claimed by one statement (and attempts inserted, four parameters each).
pub(super) const CLAIMS_PER_STATEMENT: usize = 200;

/// A task instance of a running run waiting for a worker (`unschedulable`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unschedulable {
    /// The run's ID.
    pub run_id: RunId,
    /// The task.
    pub task_id: TaskId,
    /// Its place among a mapped task's instances; -1 for an unmapped task.
    pub map_index: i32,
    /// The DAG version the run runs.
    pub dag: Arc<Dag>,
    /// Since when it is `unschedulable`.
    pub since: Timestamp,
}

/// An open `TriggerDagOperator` attempt (see [`Database::chained_attempts`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainedAttempt {
    /// The attempt's ID.
    pub id: AttemptId,
    /// Its task instance's ID.
    pub instance_id: TaskInstanceId,
    /// The run it belongs to (the parent of the run it starts).
    pub run_id: RunId,
    /// Its task.
    pub task_id: TaskId,
    /// Its instance (-1: the whole task).
    pub map_index: i32,
    /// When it started.
    pub started_at: Timestamp,
    /// The run it starts.
    pub chained_run_id: RunId,
    /// That run's state; `None` while it isn't created.
    pub chained_state: Option<schedr_model::RunState>,
    /// When that run ended, if it has.
    pub chained_ended_at: Option<Timestamp>,
    /// The parent run's DAG.
    pub dag: Arc<Dag>,
    /// Whether the parent run, or this task of it, is being cancelled.
    pub cancel_requested: bool,
    /// The parent run's kind.
    pub run_kind: RunKind,
    /// The parent run's `planned_for`.
    pub planned_for: Timestamp,
    /// The parent run's `since`.
    pub since: Timestamp,
}

/// A queued task instance of a running run, ready to be assigned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadyInstance {
    /// The task instance's ID.
    pub instance_id: TaskInstanceId,
    /// The run's ID.
    pub run_id: RunId,
    /// The task.
    pub task_id: TaskId,
    /// Its try number so far (the next attempt is this plus one).
    pub try_number: u32,
    /// The run's kind.
    pub run_kind: RunKind,
    /// The moment the run is for.
    pub planned_for: Timestamp,
    /// The start of the run's window.
    pub since: Timestamp,
    /// The DAG version the run runs (shared: the cache's, see [`Database::dag_version`]).
    pub dag: Arc<Dag>,
    /// That version's ID.
    pub version_id: String,
    /// The content hash of the code that version was parsed from (the worker reports what it
    /// actually ran).
    pub content_hash: String,
    /// Why it waits, as shown.
    pub queued_reason: Option<String>,
    /// The schedr version of the parse its DAG version came from: workers older than this
    /// don't get it.
    pub parse_version: String,
    /// Its place among a mapped task's instances; -1 for an unmapped task.
    pub map_index: i32,
}

pub(super) type ReadyRow = (
    String,
    String,
    String,
    i32,
    String,
    String,
    String,
    String,
    Option<String>,
    i32,
    bool,
);

pub(super) fn ready(
    row: ReadyRow,
    dag: Arc<Dag>,
    code: &VersionCode,
) -> Result<ReadyInstance, DbError> {
    let (
        instance_id,
        run_id,
        task_id,
        try_number,
        kind,
        planned_for,
        since,
        version_id,
        queued_reason,
        map_index,
        _,
    ) = row;
    Ok(ReadyInstance {
        instance_id: instance_id.into(),
        run_id: run_id.into(),
        task_id: task_id_of(task_id)?,
        try_number: u32::try_from(try_number).unwrap_or(0),
        run_kind: from_name("runs.kind", kind)?,
        planned_for: parse_time("runs.planned_for", &planned_for)?,
        since: parse_time("runs.since", &since)?,
        dag,
        version_id,
        content_hash: code.content_hash.clone(),
        queued_reason,
        parse_version: code.parse_version.clone(),
        map_index,
    })
}

impl Database {
    /// Queued task instances of running runs not being cancelled, ready at `now`: resources'
    /// cleanups first (a cancelled run's too, decision 277), then oldest ready first.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn ready_instances(&self, now: Timestamp) -> Result<Vec<ReadyInstance>, DbError> {
        const READY: &str = concat!(
            "SELECT t.id{text}, r.id{text}, t.task_id, t.try_number, r.kind, \
            {ts<}r.planned_for{>ts}, {ts<}r.since{>ts}, r.dag_version_id{text}, \
            t.queued_reason, t.map_index, r.cancel_requested_at IS NOT NULL ",
            ready_from!(),
            " ORDER BY t.ready_at, t.id"
        );
        if self.skipped_at(crate::probe::Check::Ready, now).await? {
            return Ok(Vec::new());
        }
        let rows: Vec<ReadyRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, READY))
                .bind(db_time(now))
                .fetch_all(pool)
                .await?
        });
        // Each run's DAG from the cache, by version: a row no longer brings the whole
        // definition along, once per ready task (B13).
        let mut ready_list = Vec::with_capacity(rows.len());
        for row in rows {
            let run_cancelling = row.10;
            let dag = self.dag_version(&row.7).await?;
            let code = self.version_code(&row.7).await?;
            let cleanup = dag
                .resource_of_cleanup(&task_id_of(row.2.clone())?)
                .is_some();
            // A cancelled run's tasks don't start, but its resources' cleanups do (decision 277).
            if run_cancelling && !cleanup {
                continue;
            }
            ready_list.push((cleanup, ready(row, dag, &code)?));
        }
        // Cleanups first, a paid cluster going before queued work (decision 225); the sort is
        // stable, so the oldest first among each.
        ready_list.sort_by_key(|(cleanup, _)| !*cleanup);
        Ok(ready_list.into_iter().map(|(_, r)| r).collect())
    }

    /// Assigns a queued task instance to a worker: it becomes `running` with a new attempt.
    /// Returns the attempt's ID and try number; `None` if the instance isn't queued any more.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails (nothing is stored then).
    pub async fn assign_attempt(
        &self,
        instance_id: &TaskInstanceId,
        worker_id: &WorkerId,
        now: Timestamp,
    ) -> Result<Option<(AttemptId, u32)>, DbError> {
        const CLAIM: &str = "UPDATE task_instances SET state = 'running', \
            try_number = try_number + 1, ready_at = NULL, queued_reason = NULL, updated_at = $1{ts} \
            WHERE id = $2{uuid} AND state = 'queued'";
        const TRY: &str = "SELECT try_number FROM task_instances WHERE id = $1{uuid}";
        const INSERT: &str = "INSERT INTO attempts \
            (id, task_instance_id, try_number, worker_id, assigned_at) \
            VALUES ($1{uuid}, $2{uuid}, $3, $4, $5{ts})";
        let id = Uuid::now_v7().to_string();
        let now = db_time(now);
        let try_number: Option<i32> = in_tx!(self, |tx, backend| {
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
                    .bind(worker_id)
                    .bind(&now)
                    .execute(&mut *tx)
                    .await?;
                Some(try_number)
            } else {
                None
            }
        });
        Ok(try_number.map(|n| (AttemptId::new(id), u32::try_from(n).unwrap_or(0))))
    }

    /// [`Self::assign_attempt`] for a round's whole batch (decision 482): each
    /// `(instance, worker, attempt)` whose instance is still queued becomes `running` with that
    /// new attempt, in two statements over many rows (the claim, then the attempts). Returns the
    /// try number of each instance claimed; one no longer queued is left out.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails (nothing is stored then).
    pub async fn claim_attempts(
        &self,
        claims: &[(&TaskInstanceId, &WorkerId, &AttemptId)],
        now: Timestamp,
    ) -> Result<BTreeMap<TaskInstanceId, u32>, DbError> {
        // One transaction for every chunk (Grok's review): never part of a batch stored.
        Box::pin(self.atomically(self.claim_chunks(claims, now))).await
    }

    pub(super) async fn claim_chunks(
        &self,
        claims: &[(&TaskInstanceId, &WorkerId, &AttemptId)],
        now: Timestamp,
    ) -> Result<BTreeMap<TaskInstanceId, u32>, DbError> {
        let now = db_time(now);
        let mut tries: BTreeMap<TaskInstanceId, u32> = BTreeMap::new();
        for chunk in claims.chunks(CLAIMS_PER_STATEMENT) {
            let ids: Vec<String> = (2..chunk.len() + 2)
                .map(|n| format!("${n}{{uuid}}"))
                .collect();
            let claim = format!(
                "UPDATE task_instances SET state = 'running', try_number = try_number + 1, \
                 ready_at = NULL, queued_reason = NULL, updated_at = $1{{ts}} \
                 WHERE state = 'queued' AND id IN ({}) RETURNING id{{text}}, try_number",
                ids.join(", ")
            );
            // The claim and its attempts in one transaction: never one without the other.
            let claimed: BTreeMap<TaskInstanceId, u32> = in_tx!(self, |tx, backend| {
                let mut query =
                    crate::query::query_as::<_, (TaskInstanceId, i32)>(sql_text(backend, &claim))
                        .bind(&now);
                for (instance, _, _) in chunk {
                    query = query.bind(*instance);
                }
                let claimed: BTreeMap<TaskInstanceId, u32> = query
                    .fetch_all(&mut *tx)
                    .await?
                    .into_iter()
                    .map(|(id, n)| (id, u32::try_from(n).unwrap_or(0)))
                    .collect();
                let rows: Vec<&(&TaskInstanceId, &WorkerId, &AttemptId)> = chunk
                    .iter()
                    .filter(|(instance, _, _)| claimed.contains_key(*instance))
                    .collect();
                if !rows.is_empty() {
                    let values: Vec<String> = (0..rows.len())
                        .map(|i| {
                            let n = i * 4 + 2;
                            format!(
                                "(${n}{{uuid}}, ${}{{uuid}}, ${}, ${}, $1{{ts}})",
                                n + 1,
                                n + 2,
                                n + 3
                            )
                        })
                        .collect();
                    let insert = format!(
                        "INSERT INTO attempts (id, task_instance_id, try_number, worker_id, \
                         assigned_at) VALUES {}",
                        values.join(", ")
                    );
                    let mut query = crate::query::query(sql_text(backend, &insert)).bind(&now);
                    for (instance, worker, attempt) in &rows {
                        let try_number = i32::try_from(claimed[*instance]).unwrap_or(i32::MAX);
                        query = query
                            .bind(*attempt)
                            .bind(*instance)
                            .bind(try_number)
                            .bind(*worker);
                    }
                    query.execute(&mut *tx).await?;
                }
                claimed
            });
            tries.extend(claimed);
        }
        Ok(tries)
    }

    /// Starts a `TriggerDagOperator`'s attempt (decisions 361, 380): the queued instance becomes
    /// `running` with a new attempt that no worker runs, started at once, recording the run it
    /// starts (`chained_run_id`) before that run is created. Returns the attempt's ID and try
    /// number; `None` if the instance isn't queued any more.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails (nothing is stored then).
    pub async fn start_chained_attempt(
        &self,
        instance_id: &TaskInstanceId,
        chained_run_id: &RunId,
        now: Timestamp,
    ) -> Result<Option<(AttemptId, u32)>, DbError> {
        const CLAIM: &str = "UPDATE task_instances SET state = 'running', \
            try_number = try_number + 1, ready_at = NULL, queued_reason = NULL, updated_at = $1{ts} \
            WHERE id = $2{uuid} AND state = 'queued'";
        const TRY: &str = "SELECT try_number FROM task_instances WHERE id = $1{uuid}";
        const INSERT: &str = "INSERT INTO attempts \
            (id, task_instance_id, try_number, assigned_at, started_at, chained_run_id) \
            VALUES ($1{uuid}, $2{uuid}, $3, $4{ts}, $4{ts}, $5{uuid})";
        let id = Uuid::now_v7().to_string();
        let now = db_time(now);
        let try_number: Option<i32> = in_tx!(self, |tx, backend| {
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
                    .bind(chained_run_id)
                    .execute(&mut *tx)
                    .await?;
                Some(try_number)
            } else {
                None
            }
        });
        Ok(try_number.map(|n| (AttemptId::new(id), u32::try_from(n).unwrap_or(0))))
    }

    /// The `TriggerDagOperator` attempts still open (decision 361), each with the run it
    /// started (`None` while that run isn't created yet: a master stopped in between) and its
    /// parent run's state.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or a row doesn't read.
    pub async fn chained_attempts(&self) -> Result<Vec<ChainedAttempt>, DbError> {
        const OPEN: &str = concat!(
            "SELECT a.id{text}, t.id{text}, t.run_id{text}, t.task_id, \
            t.map_index, {ts<}a.assigned_at{>ts}, a.chained_run_id{text}, c.state, \
            r.dag_version_id{text}, \
            (r.cancel_requested_at IS NOT NULL OR t.cancel_requested_at IS NOT NULL), \
            r.kind, {ts<}r.planned_for{>ts}, {ts<}r.since{>ts}, {ts<}c.ended_at{>ts} ",
            chained_from!(),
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
            Option<String>,
        );
        if self.skipped(crate::probe::Check::ChainedAttempts).await? {
            return Ok(Vec::new());
        }
        let rows: Vec<Row> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, OPEN))
                .fetch_all(pool)
                .await?
        });
        let mut found = Vec::with_capacity(rows.len());
        for row in rows {
            let (id, instance_id, run_id, task_id, map_index, at, chained, state, version, cancel) = (
                row.0, row.1, row.2, row.3, row.4, row.5, row.6, row.7, row.8, row.9,
            );
            found.push(ChainedAttempt {
                id: id.into(),
                instance_id: instance_id.into(),
                run_id: run_id.into(),
                task_id: TaskId::new(&task_id).map_err(|e| DbError::InvalidData {
                    what: "task_instances.task_id",
                    reason: e.to_string(),
                })?,
                map_index,
                started_at: parse_time("attempts.assigned_at", &at)?,
                chained_run_id: chained.into(),
                chained_state: state.map(|s| from_name("runs.state", s)).transpose()?,
                dag: self.dag_version(&version).await?,
                cancel_requested: cancel,
                run_kind: from_name("runs.kind", row.10)?,
                planned_for: parse_time("runs.planned_for", &row.11)?,
                since: parse_time("runs.since", &row.12)?,
                chained_ended_at: row
                    .13
                    .map(|at| parse_time("runs.ended_at", &at))
                    .transpose()?,
            });
        }
        Ok(found)
    }

    /// Takes back an assignment the worker rejected: the attempt is deleted (a rejection is
    /// not a try), the try number goes back, and the instance gets `state` (`queued`, ready at
    /// `ready_at`, or `unschedulable`) with `reason` to show.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails (nothing is stored then).
    pub async fn undo_assignment(
        &self,
        attempt_id: &AttemptId,
        state: TaskInstanceState,
        ready_at: Option<Timestamp>,
        reason: Option<&str>,
        now: Timestamp,
    ) -> Result<(), DbError> {
        const RESET: &str = "UPDATE task_instances SET state = $1, ready_at = $2{ts}, \
            queued_reason = $3, try_number = try_number - 1, updated_at = $4{ts} \
            WHERE id = (SELECT task_instance_id FROM attempts WHERE id = $5{uuid}) \
            AND state = 'running'";
        const DELETE: &str = "DELETE FROM attempts WHERE id = $1{uuid} AND status IS NULL";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, RESET))
                .bind(state.to_string())
                .bind(ready_at.map(db_time))
                .bind(reason)
                .bind(db_time(now))
                .bind(attempt_id)
                .execute(&mut *tx)
                .await?;
            crate::query::query(sql(backend, DELETE))
                .bind(attempt_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// The `unschedulable` task instances of running runs: each one's run, task, `map_index`,
    /// DAG version and since when it waits (decision 273).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn unschedulable_instances(&self) -> Result<Vec<Unschedulable>, DbError> {
        const WAITING: &str = concat!(
            "SELECT r.id{text}, t.task_id, t.map_index, \
            r.dag_version_id{text}, {ts<}t.updated_at{>ts} ",
            unschedulable_from!(),
            " ORDER BY t.updated_at"
        );
        if self.skipped(crate::probe::Check::Unschedulable).await? {
            return Ok(Vec::new());
        }
        let rows: Vec<(String, String, i32, String, String)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, WAITING))
                .fetch_all(pool)
                .await?
        });
        let mut waiting = Vec::with_capacity(rows.len());
        for (run_id, task_id, map_index, version_id, since) in rows {
            waiting.push(Unschedulable {
                run_id: run_id.into(),
                task_id: task_id_of(task_id)?,
                map_index,
                dag: self.dag_version(&version_id).await?,
                since: parse_time("task_instances.updated_at", &since)?,
            });
        }
        Ok(waiting)
    }

    /// Queues every `unschedulable` task instance again (the set of workers changed).
    /// Returns how many.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn requeue_unschedulable(&self, now: Timestamp) -> Result<u64, DbError> {
        const REQUEUE: &str = "UPDATE task_instances SET state = 'queued', ready_at = $1{ts}, \
            queued_reason = NULL, updated_at = $1{ts} WHERE state = 'unschedulable'";
        let updated = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, REQUEUE))
                .bind(db_time(now))
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(updated)
    }

    /// Of these task instances, those still there and not in a final state (a moved cleanup's,
    /// `cleaning_up`, or one being assigned, `running`, included): what the dispatcher keeps
    /// their refusals for (B286).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the database fails.
    pub async fn not_final(
        &self,
        instance_ids: &[TaskInstanceId],
    ) -> Result<BTreeSet<TaskInstanceId>, DbError> {
        const SQLITE: &str = "SELECT id FROM task_instances WHERE state NOT IN ('success', \
            'failed', 'cancelled', 'skipped', 'upstream_failed') \
            AND id IN (SELECT value FROM json_each($1))";
        const POSTGRES: &str = "SELECT id::text FROM task_instances WHERE state NOT IN \
            ('success', 'failed', 'cancelled', 'skipped', 'upstream_failed') \
            AND id IN (SELECT value::uuid FROM jsonb_array_elements_text($1::jsonb))";
        if instance_ids.is_empty() {
            return Ok(BTreeSet::new());
        }
        let list = crate::query::to_json(&instance_ids);
        let waiting: Vec<TaskInstanceId> = in_tx!(self, |tx, backend| {
            let query = match backend {
                crate::backend::Backend::Sqlite => SQLITE,
                crate::backend::Backend::Postgres => POSTGRES,
            };
            crate::query::query_scalar(sql(backend, query))
                .bind(&list)
                .fetch_all(&mut *tx)
                .await?
        });
        Ok(waiting.into_iter().collect())
    }

    /// Puts these `unschedulable` task instances back in the queue, ready at `now` (B284,
    /// B285: a worker became able to run them); others are left as they are. How many.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the database fails.
    pub async fn requeue_unschedulable_of(
        &self,
        instance_ids: &[TaskInstanceId],
        now: Timestamp,
    ) -> Result<u64, DbError> {
        const SQLITE: &str = "UPDATE task_instances SET state = 'queued', ready_at = $1{ts}, \
            queued_reason = NULL, updated_at = $1{ts} WHERE state = 'unschedulable' \
            AND id IN (SELECT value FROM json_each($2))";
        const POSTGRES: &str = "UPDATE task_instances SET state = 'queued', ready_at = $1{ts}, \
            queued_reason = NULL, updated_at = $1{ts} WHERE state = 'unschedulable' \
            AND id IN (SELECT value::uuid FROM jsonb_array_elements_text($2::jsonb))";
        if instance_ids.is_empty() {
            return Ok(0);
        }
        let list = crate::query::to_json(&instance_ids);
        let updated = in_tx!(self, |tx, backend| {
            let query = match backend {
                crate::backend::Backend::Sqlite => SQLITE,
                crate::backend::Backend::Postgres => POSTGRES,
            };
            crate::query::query(sql(backend, query))
                .bind(db_time(now))
                .bind(&list)
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(updated)
    }
}
