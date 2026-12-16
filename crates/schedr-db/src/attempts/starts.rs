//! Attempts started, adopted, active or not started yet, and replaced.

use super::{
    AttemptRow, BTreeMap, BTreeSet, DagId, Database, DbError, OUTPUTS_PER_QUERY, StoredAttempt,
    TaskId, Timestamp, db_time, in_tx, on_pool, parse_time, sql, sql_text, stored_attempt,
    task_id_of,
};
use schedr_model::{AttemptId, RunId, TaskInstanceId, WorkerId};

/// An open attempt, as the concurrency limits count it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveAttempt {
    /// The attempt's ID.
    pub attempt_id: AttemptId,
    /// Its run's DAG.
    pub dag_id: DagId,
    /// Its run.
    pub run_id: RunId,
    /// Its task.
    pub task_id: TaskId,
}

pub(super) const ACTIVE_ATTEMPTS: &str = concat!(
    "SELECT a.id{text}, r.dag_id, t.run_id{text}, t.task_id \
    FROM attempts a JOIN task_instances t ON t.id = a.task_instance_id \
    JOIN runs r ON r.id = t.run_id WHERE a.status IS NULL AND ",
    worker_attempt!(),
    " \
    ORDER BY a.id"
);

pub(super) const UNSTARTED_ATTEMPTS: &str = concat!(
    "SELECT a.id{text}, a.task_instance_id{text}, t.run_id{text}, \
    t.task_id, a.try_number, a.worker_id, a.status, a.started_at IS NOT NULL, \
    t.map_index, a.task_result IS NOT NULL, a.cleanup_moves, a.cleanup_holder, \
    a.moved_at IS NOT NULL, a.replaced_at IS NOT NULL \
    FROM attempts a JOIN task_instances t ON t.id = a.task_instance_id \
    WHERE a.status IS NULL AND ",
    worker_attempt!(),
    " AND a.started_at IS NULL \
    AND a.assigned_at < $1{ts} \
    AND a.worker_id NOT IN (SELECT value FROM {json_each}($3{json})) \
    ORDER BY a.assigned_at, a.id LIMIT $2"
);

impl Database {
    /// An attempt by ID.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    /// When an instance's first attempt started: a wait step's `max_wait` runs from then
    /// (decision 321).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the statement fails or a time doesn't read.
    pub async fn first_start(
        &self,
        instance_id: &TaskInstanceId,
    ) -> Result<Option<Timestamp>, DbError> {
        const FIRST: &str = "SELECT {ts<}started_at{>ts} FROM attempts \
            WHERE task_instance_id = $1{uuid} AND started_at IS NOT NULL \
            ORDER BY started_at LIMIT 1";
        let first: Option<String> = on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, FIRST))
                .bind(instance_id)
                .fetch_optional(pool)
                .await?
        });
        first
            .map(|at| parse_time("attempts.started_at", &at))
            .transpose()
    }

    /// [`Self::first_start`] of each of `instance_ids` at once (a round's ready wait steps,
    /// decision 482): the instances never started are absent.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails or a time doesn't read.
    pub async fn first_starts(
        &self,
        instance_ids: &[&TaskInstanceId],
    ) -> Result<BTreeMap<TaskInstanceId, Timestamp>, DbError> {
        let mut first = BTreeMap::new();
        for chunk in instance_ids.chunks(OUTPUTS_PER_QUERY) {
            let wanted: Vec<String> = (1..=chunk.len()).map(|n| format!("${n}{{uuid}}")).collect();
            let text = format!(
                "SELECT task_instance_id{{text}}, {{ts<}}MIN(started_at){{>ts}} FROM attempts \
                 WHERE started_at IS NOT NULL AND task_instance_id IN ({}) \
                 GROUP BY task_instance_id",
                wanted.join(", ")
            );
            let rows: Vec<(TaskInstanceId, String)> = on_pool!(self, |pool, backend| {
                let mut query = crate::query::query_as(sql_text(backend, &text));
                for id in chunk {
                    query = query.bind(*id);
                }
                query.fetch_all(pool).await?
            });
            for (instance_id, at) in rows {
                first.insert(instance_id, parse_time("attempts.started_at", &at)?);
            }
        }
        Ok(first)
    }

    /// Marks open attempts as left behind by a replaced incarnation (decision 443): they end
    /// `lost` once its lease is over. A mark already made stands.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a write fails.
    pub async fn mark_replaced(
        &self,
        attempt_ids: &[AttemptId],
        now: Timestamp,
    ) -> Result<(), DbError> {
        const MARK: &str = "UPDATE attempts SET replaced_at = COALESCE(replaced_at, $1{ts}) \
            WHERE id = $2{uuid} AND status IS NULL";
        in_tx!(self, |tx, backend| {
            for attempt_id in attempt_ids {
                crate::query::query(sql(backend, MARK))
                    .bind(db_time(now))
                    .bind(attempt_id)
                    .execute(&mut *tx)
                    .await?;
            }
        });
        Ok(())
    }

    /// Clears the marks of [`Self::mark_replaced`]: the hold did its work (ended or moved the
    /// attempt), or a worker's journal reports it, alive (Grok's review of decision 443).
    ///
    /// # Errors
    ///
    /// [`DbError`] if a write fails.
    pub async fn clear_replaced(&self, attempt_ids: &[AttemptId]) -> Result<(), DbError> {
        const CLEAR: &str = "UPDATE attempts SET replaced_at = NULL \
            WHERE id = $1{uuid} AND replaced_at IS NOT NULL";
        in_tx!(self, |tx, backend| {
            for attempt_id in attempt_ids {
                crate::query::query(sql(backend, CLEAR))
                    .bind(attempt_id)
                    .execute(&mut *tx)
                    .await?;
            }
        });
        Ok(())
    }

    /// The open attempts a replaced incarnation left behind ([`Self::mark_replaced`]).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails.
    pub async fn replaced_attempts(&self) -> Result<Vec<AttemptId>, DbError> {
        const REPLACED: &str = concat!(
            "SELECT id{text} ",
            replaced_from!(),
            " ORDER BY replaced_at, id"
        );
        if self.skipped(crate::probe::Check::ReplacedAttempts).await? {
            return Ok(Vec::new());
        }
        Ok(on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, REPLACED))
                .fetch_all(pool)
                .await?
        }))
    }

    /// Every open attempt (no end recorded) with its DAG, run and task: what the concurrency
    /// limits count (decision 88A), read when the master starts dispatching.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn active_attempts(&self) -> Result<Vec<ActiveAttempt>, DbError> {
        let query = ACTIVE_ATTEMPTS;
        let rows: Vec<(String, String, String, String)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, query))
                .fetch_all(pool)
                .await?
        });
        rows.into_iter()
            .map(|(attempt_id, dag_id, run_id, task_id)| {
                Ok(ActiveAttempt {
                    attempt_id: attempt_id.into(),
                    dag_id: DagId::new(dag_id).map_err(|e| DbError::InvalidData {
                        what: "runs.dag_id",
                        reason: e.to_string(),
                    })?,
                    run_id: run_id.into(),
                    task_id: task_id_of(task_id)?,
                })
            })
            .collect()
    }

    /// The open attempts of `dag_id`'s runs, counted by run and task: `(run, task, count)`
    /// (the DAG page's limits with their counts, decision 96).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn active_counts(
        &self,
        dag_id: &DagId,
    ) -> Result<Vec<(RunId, TaskId, u32)>, DbError> {
        const COUNTS: &str = concat!(
            "SELECT t.run_id{text}, t.task_id, COUNT(*) \
            FROM attempts a JOIN task_instances t ON t.id = a.task_instance_id \
            JOIN runs r ON r.id = t.run_id WHERE a.status IS NULL AND ",
            worker_attempt!(),
            " \
            AND r.dag_id = $1 \
            GROUP BY t.run_id, t.task_id ORDER BY t.run_id, t.task_id"
        );
        let rows: Vec<(String, String, i64)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, COUNTS))
                .bind(dag_id.as_str())
                .fetch_all(pool)
                .await?
        });
        rows.into_iter()
            .map(|(run, task, count)| {
                Ok((
                    RunId::new(run),
                    task_id_of(task)?,
                    u32::try_from(count).unwrap_or(u32::MAX),
                ))
            })
            .collect()
    }

    /// The oldest `limit` attempts assigned before `cutoff` that never reported `Started`, but
    /// those of `except_workers` (workers that may come back: left out before the limit, so
    /// they can't fill it, F14's review),
    /// oldest assigned first (a backlog read a round's worth at a time, B52).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn unstarted_attempts(
        &self,
        cutoff: Timestamp,
        except_workers: &[WorkerId],
        limit: u32,
    ) -> Result<Vec<StoredAttempt>, DbError> {
        if self.skipped(crate::probe::Check::Unstarted).await? {
            return Ok(Vec::new());
        }
        let except = serde_json::to_string(except_workers).unwrap_or_else(|_| "[]".to_owned());
        let query = UNSTARTED_ATTEMPTS;
        let rows: Vec<AttemptRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, query))
                .bind(db_time(cutoff))
                .bind(i64::from(limit))
                .bind(&except)
                .fetch_all(pool)
                .await?
        });
        rows.into_iter().map(stored_attempt).collect()
    }

    /// Records `Started` for a running attempt, started `at` (the worker's start in master
    /// time, M5.1m, never before its assignment; a start already recorded is kept). Returns
    /// whether it is still running.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn mark_started(
        &self,
        attempt_id: &AttemptId,
        start_method: &str,
        at: Timestamp,
    ) -> Result<bool, DbError> {
        const START: &str = "UPDATE attempts SET started_at = COALESCE(started_at, \
            CASE WHEN $1{ts} < assigned_at THEN assigned_at ELSE $1{ts} END), \
            start_method = $2, moved_at = NULL WHERE id = $3{uuid} AND status IS NULL";
        let now = at;
        let updated = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, START))
                .bind(db_time(now))
                .bind(start_method)
                .bind(attempt_id)
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(updated == 1)
    }

    /// Records `Started` for several running attempts started by `start_method`, each `at` its
    /// own time, as [`Self::mark_started`] does each, in one statement (M5.1d, M5.1m). Returns
    /// the IDs still running.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn mark_started_many(
        &self,
        starts: &[(&AttemptId, Timestamp)],
        start_method: &str,
    ) -> Result<BTreeSet<AttemptId>, DbError> {
        // Each start a pair `[id, time]` of a JSON list, read as rows on each database.
        const SQLITE: &str = "UPDATE attempts SET started_at = COALESCE(attempts.started_at, \
            CASE WHEN p.at < attempts.assigned_at THEN attempts.assigned_at ELSE p.at END), \
            start_method = $1, moved_at = NULL \
            FROM (SELECT json_extract(value, '$[0]') AS id, json_extract(value, '$[1]') AS at \
            FROM json_each($2)) p \
            WHERE attempts.id = p.id AND attempts.status IS NULL RETURNING attempts.id";
        const POSTGRES: &str = "UPDATE attempts a SET started_at = COALESCE(a.started_at, \
            CASE WHEN p.at < a.assigned_at THEN a.assigned_at ELSE p.at END), \
            start_method = $1, moved_at = NULL \
            FROM (SELECT (value->>0)::uuid AS id, (value->>1)::timestamptz AS at \
            FROM jsonb_array_elements($2::jsonb)) p \
            WHERE a.id = p.id AND a.status IS NULL RETURNING a.id::text";
        if starts.is_empty() {
            return Ok(BTreeSet::new());
        }
        let pairs: Vec<(&str, String)> = starts
            .iter()
            .map(|(id, at)| (id.as_str(), db_time(*at)))
            .collect();
        let list = crate::query::to_json(&pairs);
        let started: Vec<AttemptId> = in_tx!(self, |tx, backend| {
            let query = match backend {
                crate::backend::Backend::Sqlite => SQLITE,
                crate::backend::Backend::Postgres => POSTGRES,
            };
            crate::query::query_scalar(sql(backend, query))
                .bind(start_method)
                .bind(&list)
                .fetch_all(&mut *tx)
                .await?
        });
        Ok(started.into_iter().collect())
    }

    /// Records that a running attempt has started, with no start method: its worker
    /// reconnected with it in its journal, its `Started` perhaps lost (B50). A start already
    /// recorded is kept.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn mark_adopted(
        &self,
        attempt_id: &AttemptId,
        now: Timestamp,
    ) -> Result<(), DbError> {
        const START: &str = "UPDATE attempts SET started_at = COALESCE(started_at, $1{ts}), \
            moved_at = NULL WHERE id = $2{uuid} AND status IS NULL";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, START))
                .bind(db_time(now))
                .bind(attempt_id)
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(())
    }
}
