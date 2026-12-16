//! Cleanups: their handles, moved, taken back, assigned and waiting.

use super::{
    AttemptRow, BTreeSet, CleanupEnd, Database, DbError, ReadyInstance, ReadyRow, StoredAttempt,
    Timestamp, db_time, in_tx, on_pool, ready, sql, stored_attempt,
};
use schedr_model::{AttemptId, TaskInstanceId, WorkerId};

pub(super) const UNSTARTED_CLEANUPS: &str = concat!(
    "SELECT a.id{text}, a.task_instance_id{text}, t.run_id{text}, \
    t.task_id, a.try_number, a.worker_id, a.status, a.started_at IS NOT NULL, \
    t.map_index, a.task_result IS NOT NULL, a.cleanup_moves, a.cleanup_holder, \
    a.moved_at IS NOT NULL, a.replaced_at IS NOT NULL \
    FROM attempts a JOIN task_instances t ON t.id = a.task_instance_id \
    WHERE a.status IS NULL AND ",
    worker_attempt!(),
    " AND a.moved_at < $1{ts} \
    AND a.worker_id NOT IN (SELECT value FROM {json_each}($3{json})) \
    ORDER BY a.moved_at LIMIT $2"
);

impl Database {
    /// Adds handles an attempt registered, from place `first` on, keeping what is there (they
    /// are sent again after a reconnect), up to `limit` bytes in all. Returns whether all
    /// fitted.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails.
    pub async fn add_cleanup_handles(
        &self,
        attempt_id: &AttemptId,
        first: u32,
        handles: &[String],
        limit: usize,
    ) -> Result<bool, DbError> {
        const STORED: &str = "SELECT position, CAST(OCTET_LENGTH(handle) AS BIGINT) \
            FROM cleanup_handles WHERE attempt_id = $1{uuid}";
        const ADD: &str = "INSERT INTO cleanup_handles (attempt_id, position, handle) \
            VALUES ($1{uuid}, $2, $3) ON CONFLICT (attempt_id, position) DO NOTHING";
        let fitted = in_tx!(self, |tx, backend| {
            let stored: Vec<(i32, i64)> = crate::query::query_as(sql(backend, STORED))
                .bind(attempt_id)
                .fetch_all(&mut *tx)
                .await?;
            let mut size = stored.iter().fold(0_usize, |size, (_, bytes)| {
                size.saturating_add(usize::try_from(*bytes).unwrap_or(usize::MAX))
            });
            let taken: BTreeSet<i32> = stored.into_iter().map(|(position, _)| position).collect();
            let mut fitted = true;
            for (index, handle) in handles.iter().enumerate() {
                // From a worker: `first` may be anything.
                let index = u32::try_from(index).unwrap_or(u32::MAX);
                let position = i32::try_from(first.saturating_add(index)).unwrap_or(i32::MAX);
                // Sent again: what is kept counts once, and what follows it still fits.
                if taken.contains(&position) {
                    continue;
                }
                size = size.saturating_add(handle.len());
                if size > limit {
                    fitted = false;
                    break;
                }
                crate::query::query(sql(backend, ADD))
                    .bind(attempt_id)
                    .bind(position)
                    .bind(handle)
                    .execute(&mut *tx)
                    .await?;
            }
            fitted
        });
        Ok(fitted)
    }

    /// How many of an attempt's handles the master has from the first on without a gap: a
    /// worker holding more cleans those after them (B169). One stored past a gap is cleaned
    /// there again rather than one in the gap left behind (Codex's review of B169).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails.
    pub async fn cleanup_handles_unbroken(&self, attempt_id: &AttemptId) -> Result<u32, DbError> {
        const POSITIONS: &str = "SELECT position FROM cleanup_handles \
            WHERE attempt_id = $1{uuid} ORDER BY position";
        let rows: Vec<(i32,)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, POSITIONS))
                .bind(attempt_id)
                .fetch_all(pool)
                .await?
        });
        let unbroken = rows
            .iter()
            .zip(0_i32..)
            .take_while(|((position,), expected)| position == expected)
            .count();
        Ok(u32::try_from(unbroken).unwrap_or(u32::MAX))
    }

    /// An attempt's handles, each as JSON text, in registration order.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails.
    pub async fn cleanup_handles(&self, attempt_id: &AttemptId) -> Result<Vec<String>, DbError> {
        const HANDLES: &str = "SELECT handle FROM cleanup_handles WHERE attempt_id = $1{uuid} \
            ORDER BY position";
        let rows: Vec<(String,)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, HANDLES))
                .bind(attempt_id)
                .fetch_all(pool)
                .await?
        });
        Ok(rows.into_iter().map(|(handle,)| handle).collect())
    }

    /// Takes an attempt's cleanup off its worker, to wait for another (decision 243), with
    /// the task's result if none is kept yet, counting a move (decision 247).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the write fails.
    pub async fn move_cleanup(
        &self,
        attempt_id: &AttemptId,
        result: &[u8],
        not_before: Timestamp,
    ) -> Result<(), DbError> {
        const MOVE: &str = "UPDATE attempts SET moved_from = worker_id, worker_id = NULL, \
            cleanup_origin = COALESCE(cleanup_origin, worker_id), \
            moved_at = NULL, cleanup_moves = cleanup_moves + 1, \
            task_result = COALESCE(task_result, $1), \
            cleanup_not_before = $2{ts} WHERE id = $3{uuid} AND status IS NULL";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, MOVE))
                .bind(result)
                .bind(db_time(not_before))
                .bind(attempt_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Gives a cleanup waiting to move back to the worker it moved from, which came back
    /// holding handles the master never got (B169): the move is undone, and with
    /// `drop_result` the task's result the move kept goes too (the worker reports its own).
    /// `false` if it no longer waits for a worker, or moved from another.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn take_back_cleanup(
        &self,
        attempt_id: &AttemptId,
        worker_id: &WorkerId,
        drop_result: bool,
    ) -> Result<bool, DbError> {
        const BACK: &str = "UPDATE attempts SET worker_id = $1, moved_from = NULL, \
            moved_at = NULL, cleanup_not_before = NULL, cleanup_moves = cleanup_moves - 1, \
            cleanup_origin = CASE WHEN cleanup_moves = 1 THEN NULL ELSE cleanup_origin END, \
            task_result = CASE WHEN $2 THEN NULL ELSE task_result END \
            WHERE id = $3{uuid} AND status IS NULL AND worker_id IS NULL AND moved_from = $1 \
            AND cleanup_moves > 0";
        // Its worker has it again: no longer waiting for one (agy's third review of B304).
        const REASON: &str = "UPDATE task_instances SET queued_reason = NULL \
            WHERE id = (SELECT task_instance_id FROM attempts WHERE id = $1{uuid})";
        let updated = in_tx!(self, |tx, backend| {
            let updated = crate::query::query(sql(backend, BACK))
                .bind(worker_id)
                .bind(drop_result)
                .bind(attempt_id)
                .execute(&mut *tx)
                .await?
                .rows_affected();
            if updated == 1 {
                crate::query::query(sql(backend, REASON))
                    .bind(attempt_id)
                    .execute(&mut *tx)
                    .await?;
            }
            updated
        });
        Ok(updated == 1)
    }

    /// The worker an attempt's cleanup first moved from (the one that ran its task), while no
    /// rest of its cleanup was added (B169): handles it registered that the master never got
    /// are cleaned there. Moves after the first don't change it (Codex's review of B169).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the read fails.
    pub async fn rest_owed_by(&self, attempt_id: &AttemptId) -> Result<Option<WorkerId>, DbError> {
        const FROM: &str = "SELECT cleanup_origin FROM attempts \
            WHERE id = $1{uuid} AND NOT rest_cleaned";
        let row: Option<(Option<WorkerId>,)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, FROM))
                .bind(attempt_id)
                .fetch_optional(pool)
                .await?
        });
        Ok(row.and_then(|(from,)| from))
    }

    /// The worker an open attempt's cleanup moved from, while it waits for another (no worker
    /// yet): that worker's late result still counts (decision 282).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the read fails.
    pub async fn cleanup_moved_from(
        &self,
        attempt_id: &AttemptId,
    ) -> Result<Option<WorkerId>, DbError> {
        const FROM: &str = "SELECT moved_from FROM attempts \
            WHERE id = $1{uuid} AND status IS NULL AND worker_id IS NULL";
        let row: Option<(Option<WorkerId>,)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, FROM))
                .bind(attempt_id)
                .fetch_optional(pool)
                .await?
        });
        Ok(row.and_then(|(from,)| from))
    }

    /// Gives a moved cleanup to `worker_id`, if it still waits. Returns whether it did.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the write fails.
    pub async fn assign_cleanup(
        &self,
        attempt_id: &AttemptId,
        worker_id: &WorkerId,
        now: Timestamp,
    ) -> Result<bool, DbError> {
        // The next holder (decision 534): the earlier ones' reports no longer count.
        const ASSIGN: &str = "UPDATE attempts SET worker_id = $1, moved_at = $2{ts}, \
            cleanup_holder = cleanup_holder + 1, moved_from = NULL \
            WHERE id = $3{uuid} AND status IS NULL AND worker_id IS NULL";
        const REASON: &str = "UPDATE task_instances SET queued_reason = NULL \
            WHERE id = (SELECT task_instance_id FROM attempts WHERE id = $1{uuid})";
        let updated = in_tx!(self, |tx, backend| {
            let updated = crate::query::query(sql(backend, ASSIGN))
                .bind(worker_id)
                .bind(db_time(now))
                .bind(attempt_id)
                .execute(&mut *tx)
                .await?
                .rows_affected();
            // Only once it has a worker (agy's fourth review of B304).
            if updated == 1 {
                crate::query::query(sql(backend, REASON))
                    .bind(attempt_id)
                    .execute(&mut *tx)
                    .await?;
            }
            updated
        });
        Ok(updated == 1)
    }

    /// Takes back a moved cleanup its worker refused or never started: it waits again, no
    /// move counted.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the write fails.
    pub async fn unassign_cleanup(&self, attempt_id: &AttemptId) -> Result<(), DbError> {
        // Taken back, no worker runs it: no replaced incarnation's hold on it either.
        const BACK: &str = "UPDATE attempts SET worker_id = NULL, moved_at = NULL, \
            replaced_at = NULL WHERE id = $1{uuid} AND status IS NULL";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, BACK))
                .bind(attempt_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// The moved cleanups assigned before `cutoff` and not started, but those of
    /// `except_workers`.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn unstarted_cleanups(
        &self,
        cutoff: Timestamp,
        except_workers: &[WorkerId],
        limit: u32,
    ) -> Result<Vec<StoredAttempt>, DbError> {
        if self.skipped(crate::probe::Check::UnstartedCleanups).await? {
            return Ok(Vec::new());
        }
        let except = serde_json::to_string(except_workers).unwrap_or_else(|_| "[]".to_owned());
        let query = UNSTARTED_CLEANUPS;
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

    /// The moved cleanups waiting for a worker, oldest first: each attempt's ID, and what an
    /// assignment needs.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn waiting_cleanups(
        &self,
        now: Timestamp,
    ) -> Result<Vec<(AttemptId, ReadyInstance)>, DbError> {
        const WAITING: &str = concat!(
            "SELECT t.id{text}, r.id{text}, t.task_id, t.try_number, r.kind, \
            {ts<}r.planned_for{>ts}, {ts<}r.since{>ts}, r.dag_version_id{text}, \
            t.queued_reason, t.map_index, r.cancel_requested_at IS NOT NULL \
            FROM attempts a JOIN task_instances t ON t.id = a.task_instance_id \
            JOIN runs r ON r.id = t.run_id \
            WHERE a.status IS NULL AND a.worker_id IS NULL AND ",
            worker_attempt!(),
            " \
            AND a.cleanup_not_before <= $1{ts} \
            ORDER BY a.assigned_at, a.id"
        );
        const IDS: &str = concat!(
            "SELECT a.id{text}, a.task_instance_id{text} ",
            waiting_cleanups_any_time_from!()
        );
        if self.skipped(crate::probe::Check::WaitingCleanups).await? {
            return Ok(Vec::new());
        }
        let rows: Vec<ReadyRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, WAITING))
                .bind(db_time(now))
                .fetch_all(pool)
                .await?
        });
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<(AttemptId, TaskInstanceId)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, IDS))
                .fetch_all(pool)
                .await?
        });
        let mut waiting = Vec::with_capacity(rows.len());
        for row in rows {
            let dag = self.dag_version(&row.7).await?;
            let code = self.version_code(&row.7).await?;
            let instance = ready(row, dag, &code)?;
            if let Some((attempt, _)) = ids.iter().find(|(_, i)| *i == instance.instance_id) {
                waiting.push((attempt.clone(), instance));
            }
        }
        Ok(waiting)
    }

    /// Adds the cleanup of the handles a moved cleanup didn't have (B169: registered while
    /// the master couldn't hear the worker, which ran it on its return) to the attempt's: a
    /// failure of either (`failed`, `worker_lost`) is the result, else either's `ok`; tries and time add up, the rest's
    /// error is kept. Before the attempt ends, its end combines with it. Once only: `false`
    /// if a rest was added already.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn add_rest_cleanup(
        &self,
        attempt_id: &AttemptId,
        rest: &CleanupEnd,
    ) -> Result<bool, DbError> {
        const ADD: &str = "UPDATE attempts SET \
            cleanup_result = CASE WHEN cleanup_result IN ('failed', 'worker_lost') \
                THEN cleanup_result \
                WHEN $1 IN ('failed', 'worker_lost') THEN $1 \
                WHEN cleanup_result = 'ok' OR $1 = 'ok' THEN 'ok' ELSE $1 END, \
            cleanup_tries = COALESCE(cleanup_tries, 0) + $2, \
            cleanup_duration_ms = COALESCE(cleanup_duration_ms, 0) + $3, \
            cleanup_error_kind = COALESCE($4, cleanup_error_kind), \
            cleanup_error_summary = COALESCE($5{json}, cleanup_error_summary), \
            rest_cleaned = $7 \
            WHERE id = $6{uuid} AND NOT rest_cleaned";
        let updated = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, ADD))
                .bind(rest.result.to_string())
                .bind(i64::from(rest.tries))
                .bind(i64::try_from(rest.duration_ms).unwrap_or(i64::MAX))
                .bind(rest.error_kind.as_deref())
                .bind(rest.error_summary.clone().map(crate::query::storable_json))
                .bind(attempt_id)
                .bind(true)
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(updated == 1)
    }
}
