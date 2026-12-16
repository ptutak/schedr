//! Attempts ended, and their task results.

use super::{
    AttemptStatus, BTreeSet, CleanupResult, Database, DbError, Timestamp, db_time, in_tx, on_pool,
    sql, sql_text,
};
use schedr_model::AttemptId;

/// How an attempt ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptEnd {
    /// Its status.
    pub status: AttemptStatus,
    /// The process's exit code, if it exited.
    pub exit_code: Option<i32>,
    /// The signal that killed it, if one did.
    pub signal: Option<i32>,
    /// The peak memory of its process tree.
    pub peak_memory_bytes: Option<u64>,
    /// What its process used (its parent's view at its exit), if the worker read it.
    pub usage: Option<schedr_model::runner::ProcessUsage>,
    /// Whether its process dumped core.
    pub core_dumped: bool,
    /// How long it ran, measured by the worker with a monotonic clock (the start and end
    /// timestamps come from the master's wall clock, which can step).
    pub duration_ms: Option<u64>,
    /// The error kind schedr recognised.
    pub error_kind: Option<String>,
    /// The structured error summary, as JSON text.
    pub error_summary: Option<String>,
    /// The content hash the code ran with.
    pub code_hash: Option<String>,
    /// How its cleanup ended; `None` for a task without one.
    pub cleanup: Option<CleanupEnd>,
}

/// How an attempt's cleanup ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CleanupEnd {
    /// Its result.
    pub result: CleanupResult,
    /// How many tries it took.
    pub tries: u32,
    /// How long its tries ran, in milliseconds.
    pub duration_ms: u64,
    /// The error kind of its last try.
    pub error_kind: Option<String>,
    /// The error summary of its last try, as JSON text.
    pub error_summary: Option<String>,
}

impl AttemptEnd {
    /// An end decided by the master (`lost`, `assignment_expired`): only a status.
    #[must_use]
    pub const fn by_master(status: AttemptStatus) -> Self {
        Self {
            status,
            exit_code: None,
            signal: None,
            peak_memory_bytes: None,
            usage: None,
            core_dumped: false,
            duration_ms: None,
            error_kind: None,
            error_summary: None,
            code_hash: None,
            cleanup: None,
        }
    }
}

/// The attempt queries (sqlx needs `'static` text, so the shared columns are written out).
/// The most attempt ends one statement records (16 parameters each: well under either
/// database's limit).
pub const ENDS_PER_STATEMENT: usize = 100;

impl Database {
    /// Keeps the task's result of an open attempt while its cleanup runs (decision 229).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the write fails.
    pub async fn set_task_result(
        &self,
        attempt_id: &AttemptId,
        result: &[u8],
    ) -> Result<(), DbError> {
        // The first stands: a cleanup that moved reports no result of its own.
        const SET: &str = "UPDATE attempts SET task_result = $1 \
            WHERE id = $2{uuid} AND status IS NULL AND task_result IS NULL";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, SET))
                .bind(result)
                .bind(attempt_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// The task's result kept for an attempt, if its process's end was reported.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails.
    pub async fn task_result(&self, attempt_id: &AttemptId) -> Result<Option<Vec<u8>>, DbError> {
        const GET: &str = "SELECT task_result FROM attempts WHERE id = $1{uuid}";
        let row: Option<(Option<Vec<u8>>,)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, GET))
                .bind(attempt_id)
                .fetch_optional(pool)
                .await?
        });
        Ok(row.and_then(|(result,)| result))
    }

    /// Records how several attempts ended, as [`Self::end_attempt`] does each, in statements of
    /// up to [`ENDS_PER_STATEMENT`] (M4B.4, B184). Returns the IDs whose end this call recorded
    /// (not those ended already). Each ID at most once.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails.
    pub async fn end_attempts(
        &self,
        ends: &[(&AttemptId, &AttemptEnd)],
        now: Timestamp,
    ) -> Result<BTreeSet<AttemptId>, DbError> {
        let now = db_time(now);
        let mut recorded: BTreeSet<AttemptId> = BTreeSet::new();
        in_tx!(self, |tx, backend| {
            for chunk in ends.chunks(ENDS_PER_STATEMENT) {
                let rows: Vec<String> = (0..chunk.len())
                    .map(|i| {
                        let n = 1 + i * 16;
                        format!(
                            "(${}{{uuid}}, ${}, ${}, ${}, ${}, ${}, ${}{{json}}, ${}, ${}, \
                             ${}{{json}}, ${}, ${}, ${}, ${}, ${}, ${}{{json}})",
                            n + 1,
                            n + 2,
                            n + 3,
                            n + 4,
                            n + 5,
                            n + 6,
                            n + 7,
                            n + 8,
                            n + 9,
                            n + 10,
                            n + 11,
                            n + 12,
                            n + 13,
                            n + 14,
                            n + 15,
                            n + 16
                        )
                    })
                    .collect();
                // As `end_attempt`'s, joined to a list of values: `columnN` names them.
                let text = format!(
                    "UPDATE attempts AS t SET status = v.column2, exit_code = v.column3, \
                     signal = v.column4, peak_memory_bytes = v.column5, error_kind = v.column6, \
                     error_summary = v.column7, code_hash = v.column8, ended_at = $1{{ts}}, \
                     duration_ms = v.column9, usage = v.column10, core_dumped = v.column11, \
                     cleanup_result = CASE WHEN NOT t.rest_cleaned THEN v.column12 \
                         WHEN t.cleanup_result IN ('failed', 'worker_lost') THEN t.cleanup_result \
                         WHEN v.column12 IN ('failed', 'worker_lost') THEN v.column12 \
                         WHEN t.cleanup_result = 'ok' OR v.column12 = 'ok' THEN 'ok' \
                         ELSE COALESCE(v.column12, t.cleanup_result) END, \
                     cleanup_tries = CASE WHEN NOT t.rest_cleaned THEN v.column13 \
                         ELSE COALESCE(t.cleanup_tries, 0) + COALESCE(v.column13, 0) END, \
                     cleanup_duration_ms = CASE WHEN NOT t.rest_cleaned THEN v.column14 \
                         ELSE COALESCE(t.cleanup_duration_ms, 0) + COALESCE(v.column14, 0) END, \
                     cleanup_error_kind = CASE WHEN NOT t.rest_cleaned THEN v.column15 \
                         ELSE COALESCE(t.cleanup_error_kind, v.column15) END, \
                     cleanup_error_summary = CASE WHEN NOT t.rest_cleaned THEN v.column16 \
                         ELSE COALESCE(t.cleanup_error_summary, v.column16) END, \
                     task_result = NULL \
                     FROM (VALUES {}) AS v \
                     WHERE t.id = v.column1 AND t.status IS NULL RETURNING id{{text}}",
                    rows.join(", ")
                );
                let mut update =
                    crate::query::query_scalar::<_, AttemptId>(sql_text(backend, &text)).bind(&now);
                for (attempt_id, end) in chunk {
                    let cleanup = end.cleanup.as_ref();
                    update = update
                        .bind(*attempt_id)
                        .bind(end.status.to_string())
                        .bind(end.exit_code)
                        .bind(end.signal)
                        .bind(
                            end.peak_memory_bytes
                                .map(|b| i64::try_from(b).unwrap_or(i64::MAX)),
                        )
                        .bind(end.error_kind.as_deref())
                        .bind(end.error_summary.clone().map(crate::query::storable_json))
                        .bind(end.code_hash.as_deref())
                        .bind(
                            end.duration_ms
                                .map(|ms| i64::try_from(ms).unwrap_or(i64::MAX)),
                        )
                        .bind(end.usage.as_ref().map(crate::query::to_json))
                        .bind(end.core_dumped)
                        .bind(cleanup.map(|c| c.result.to_string()))
                        .bind(cleanup.map(|c| i64::from(c.tries)))
                        .bind(cleanup.map(|c| i64::try_from(c.duration_ms).unwrap_or(i64::MAX)))
                        .bind(cleanup.and_then(|c| c.error_kind.as_deref()))
                        .bind(
                            cleanup
                                .and_then(|c| c.error_summary.clone())
                                .map(crate::query::storable_json),
                        );
                }
                recorded.extend(update.fetch_all(&mut *tx).await?);
            }
        });
        Ok(recorded)
    }

    /// Records how an attempt ended, unless an end is already recorded. Returns whether this
    /// call recorded it. A rest cleanup added before (B169, [`Self::add_rest_cleanup`]) is
    /// kept: the two cleanups' results combine as there.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn end_attempt(
        &self,
        attempt_id: &AttemptId,
        end: &AttemptEnd,
        now: Timestamp,
    ) -> Result<bool, DbError> {
        const END: &str = "UPDATE attempts SET status = $1, exit_code = $2, signal = $3, \
            peak_memory_bytes = $4, error_kind = $5, error_summary = $6{json}, code_hash = $7, \
            ended_at = $8{ts}, duration_ms = $9, usage = $10{json}, core_dumped = $11, \
            cleanup_result = CASE WHEN NOT rest_cleaned THEN $12 \
                WHEN cleanup_result IN ('failed', 'worker_lost') THEN cleanup_result \
                WHEN $12 IN ('failed', 'worker_lost') THEN $12 \
                WHEN cleanup_result = 'ok' OR $12 = 'ok' THEN 'ok' \
                ELSE COALESCE($12, cleanup_result) END, \
            cleanup_tries = CASE WHEN NOT rest_cleaned THEN $13 \
                ELSE COALESCE(cleanup_tries, 0) + COALESCE($13, 0) END, \
            cleanup_duration_ms = CASE WHEN NOT rest_cleaned THEN $14 \
                ELSE COALESCE(cleanup_duration_ms, 0) + COALESCE($14, 0) END, \
            cleanup_error_kind = CASE WHEN NOT rest_cleaned THEN $15 \
                ELSE COALESCE(cleanup_error_kind, $15) END, \
            cleanup_error_summary = CASE WHEN NOT rest_cleaned THEN $16{json} \
                ELSE COALESCE(cleanup_error_summary, $16{json}) END, \
            task_result = NULL \
            WHERE id = $17{uuid} AND status IS NULL";
        let cleanup = end.cleanup.as_ref();
        let updated = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, END))
                .bind(end.status.to_string())
                .bind(end.exit_code)
                .bind(end.signal)
                .bind(
                    end.peak_memory_bytes
                        .map(|b| i64::try_from(b).unwrap_or(i64::MAX)),
                )
                .bind(end.error_kind.as_deref())
                .bind(end.error_summary.clone().map(crate::query::storable_json))
                .bind(end.code_hash.as_deref())
                .bind(db_time(now))
                .bind(
                    end.duration_ms
                        .map(|ms| i64::try_from(ms).unwrap_or(i64::MAX)),
                )
                .bind(end.usage.as_ref().map(crate::query::to_json))
                .bind(end.core_dumped)
                .bind(cleanup.map(|c| c.result.to_string()))
                .bind(cleanup.map(|c| i64::from(c.tries)))
                .bind(cleanup.map(|c| i64::try_from(c.duration_ms).unwrap_or(i64::MAX)))
                .bind(cleanup.and_then(|c| c.error_kind.as_deref()))
                .bind(
                    cleanup
                        .and_then(|c| c.error_summary.clone())
                        .map(crate::query::storable_json),
                )
                .bind(attempt_id)
                .bind(true)
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(updated == 1)
    }
}
