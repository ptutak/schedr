//! Notifications to deliver (decision 410): the outbox. A notification is written in the
//! transaction that records its event; the master's sender delivers it and deletes it, or
//! retries it later, or gives up on it.

use jiff::Timestamp;
use schedr_model::{AttemptId, DagId, RunId, TaskId, TaskInstanceId, WorkerId};
use uuid::Uuid;

use crate::database::{Database, DbError};
use crate::query::{db_time, from_json, in_tx, on_pool, parse_time, sql, to_json};

#[cfg(test)]
mod tests;

/// A notification to queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewNotification {
    /// The DAG it is about.
    pub dag_id: DagId,
    /// The channel's name.
    pub channel: String,
    /// How it is sent: `webhook` (the body is posted) or `email` (the body holds the email).
    pub kind: String,
    /// A DAG webhook's URL; `None` for a server channel, looked up when it is sent.
    pub url: Option<String>,
    /// The event's name (`RUN_FAILED`, `MESSAGE`).
    pub event: String,
    /// The JSON to post, filled in.
    pub body: serde_json::Value,
}

/// A notification waiting to be delivered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notification {
    /// Its ID.
    pub id: String,
    /// The DAG it is about.
    pub dag_id: DagId,
    /// The channel's name.
    pub channel: String,
    /// How it is sent: `webhook` or `email`.
    pub kind: String,
    /// A DAG webhook's URL; `None` for a server channel.
    pub url: Option<String>,
    /// The event's name.
    pub event: String,
    /// The JSON to post.
    pub body: serde_json::Value,
    /// When it was queued.
    pub created_at: Timestamp,
    /// How many deliveries failed so far.
    pub tries: u32,
}

/// A failed task of a run, for a message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedTask {
    /// Its ID.
    pub task_id: TaskId,
    /// Its instance's index, for a mapped task; -1 otherwise.
    pub map_index: i32,
    /// Its last attempt's error summary (masked by the agent), if any.
    pub error: Option<String>,
}

type Row = (
    String,
    String,
    String,
    String,
    Option<String>,
    String,
    String,
    String,
    i32,
);

impl Database {
    /// Queues `notifications`, due now.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails.
    pub async fn queue_notifications(
        &self,
        notifications: &[NewNotification],
        now: Timestamp,
    ) -> Result<(), DbError> {
        const INSERT: &str = "INSERT INTO notifications \
            (id, dag_id, channel, kind, url, event, body, created_at, next_try_at) \
            VALUES ($1{uuid}, $2, $3, $4, $5, $6, $7{json}, $8{ts}, $8{ts})";
        if notifications.is_empty() {
            return Ok(());
        }
        in_tx!(self, |tx, backend| {
            for notification in notifications {
                crate::query::query(sql(backend, INSERT))
                    .bind(Uuid::now_v7().to_string())
                    .bind(&notification.dag_id)
                    .bind(&notification.channel)
                    .bind(&notification.kind)
                    .bind(&notification.url)
                    .bind(&notification.event)
                    .bind(to_json(&notification.body))
                    .bind(db_time(now))
                    .execute(&mut *tx)
                    .await?;
            }
        });
        Ok(())
    }

    /// At most `limit` notifications due at `now`, the earliest due first.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or a row doesn't read.
    pub async fn due_notifications(
        &self,
        now: Timestamp,
        limit: u32,
    ) -> Result<Vec<Notification>, DbError> {
        const DUE: &str = "SELECT id{text}, dag_id, channel, kind, url, event, body{text}, \
            created_at{text}, tries FROM notifications WHERE next_try_at <= $1{ts} \
            ORDER BY next_try_at, id LIMIT $2";
        let rows: Vec<Row> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, DUE))
                .bind(db_time(now))
                .bind(i64::from(limit))
                .fetch_all(pool)
                .await?
        });
        rows.into_iter()
            .map(
                |(id, dag_id, channel, kind, url, event, body, created_at, tries)| {
                    Ok(Notification {
                        id,
                        dag_id: crate::runs::dag_id_of(dag_id)?,
                        channel,
                        kind,
                        url,
                        event,
                        body: from_json("notifications.body", &body)?,
                        created_at: parse_time("notifications.created_at", &created_at)?,
                        tries: u32::try_from(tries).unwrap_or(0),
                    })
                },
            )
            .collect()
    }

    /// Deletes notification `id`: delivered, or given up on.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn delete_notification(&self, id: &str) -> Result<(), DbError> {
        const DELETE: &str = "DELETE FROM notifications WHERE id = $1{uuid}";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, DELETE))
                .bind(id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Notification `id` failed with `error`: tried again from `next_try_at`.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn retry_notification(
        &self,
        id: &str,
        next_try_at: Timestamp,
        error: &str,
    ) -> Result<(), DbError> {
        const RETRY: &str = "UPDATE notifications SET tries = tries + 1, \
            next_try_at = $1{ts}, last_error = $2 WHERE id = $3{uuid}";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, RETRY))
                .bind(db_time(next_try_at))
                .bind(error)
                .bind(id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Counts a notification the attempt `hold` names sends itself, if it is still open on
    /// `worker_id` under that hold and has sent fewer than `max`. Checked in the write itself
    /// (Codex's review of B349: checked before it, off the core's lock, an attempt ended or its
    /// cleanup moved in between still had its notification counted).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails.
    pub async fn count_attempt_notification(
        &self,
        hold: &schedr_model::hold::HoldId,
        worker_id: &WorkerId,
        max: u32,
    ) -> Result<NotificationCount, DbError> {
        const COUNT: &str = "UPDATE attempts SET notifications_sent = notifications_sent + 1 \
            WHERE id = $1{uuid} AND status IS NULL AND worker_id = $2 AND cleanup_holder = $3 \
            AND notifications_sent < $4";
        const OPEN: &str = "SELECT COUNT(*) FROM attempts \
            WHERE id = $1{uuid} AND status IS NULL AND worker_id = $2 AND cleanup_holder = $3";
        let holder = i64::from(hold.holder());
        let (counted, open) = in_tx!(self, |tx, backend| {
            let counted = crate::query::query(sql(backend, COUNT))
                .bind(hold.attempt())
                .bind(worker_id)
                .bind(holder)
                .bind(i64::from(max))
                .execute(&mut *tx)
                .await?
                .rows_affected();
            let open: i64 = if counted == 1 {
                1
            } else {
                crate::query::query_scalar(sql(backend, OPEN))
                    .bind(hold.attempt())
                    .bind(worker_id)
                    .bind(holder)
                    .fetch_one(&mut *tx)
                    .await?
            };
            (counted, open)
        });
        Ok(match (counted, open) {
            (1, _) => NotificationCount::Counted,
            (_, 0) => NotificationCount::NotOpen,
            _ => NotificationCount::OverQuota,
        })
    }

    /// Records attempt `attempt_id`'s call `request_key`: whether it is new (one sent again
    /// isn't).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn first_notification_request(
        &self,
        attempt_id: &AttemptId,
        request_key: &str,
    ) -> Result<bool, DbError> {
        const INSERT: &str = "INSERT INTO notification_requests (attempt_id, request_key) \
            VALUES ($1{uuid}, $2) ON CONFLICT DO NOTHING";
        let inserted = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, INSERT))
                .bind(attempt_id)
                .bind(request_key)
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(inserted == 1)
    }

    /// Whether the DAG's run that ended last before `run_id` failed (for `RUN_RECOVERED`).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the query fails.
    pub async fn previous_run_failed(
        &self,
        dag_id: &DagId,
        run_id: &RunId,
    ) -> Result<bool, DbError> {
        const PREVIOUS: &str = "SELECT state FROM runs WHERE dag_id = $1 AND id <> $2{uuid} \
            AND ended_at IS NOT NULL AND state IN ('success', 'failed') \
            ORDER BY ended_at DESC, id DESC LIMIT 1";
        let state: Option<(String,)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, PREVIOUS))
                .bind(dag_id)
                .bind(run_id)
                .fetch_optional(pool)
                .await?
        });
        Ok(state.is_some_and(|(state,)| state == schedr_model::RunState::Failed.as_str()))
    }

    /// At most `limit` failed tasks of run `run_id`, with their last attempt's error summary:
    /// a mapped task's failed instances one by one (its own row only when none of them failed:
    /// it failed as a whole, its expansion say).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the query fails.
    pub async fn failed_tasks(
        &self,
        run_id: &RunId,
        limit: u32,
    ) -> Result<Vec<FailedTask>, DbError> {
        const FAILED: &str = "SELECT ti.task_id, ti.map_index, \
            (SELECT a.error_summary{text} FROM attempts a WHERE a.task_instance_id = ti.id \
             ORDER BY a.try_number DESC LIMIT 1) \
            FROM task_instances ti WHERE ti.run_id = $1{uuid} AND ti.state = 'failed' \
            AND (ti.map_index >= 0 OR NOT EXISTS (SELECT 1 FROM task_instances c \
                 WHERE c.run_id = ti.run_id AND c.task_id = ti.task_id AND c.map_index >= 0 \
                 AND c.state = 'failed')) \
            ORDER BY ti.task_id, ti.map_index LIMIT $2";
        let rows: Vec<(TaskId, i32, Option<String>)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, FAILED))
                .bind(run_id)
                .bind(i64::from(limit))
                .fetch_all(pool)
                .await?
        });
        Ok(rows
            .into_iter()
            .map(|(task_id, map_index, error)| FailedTask {
                task_id,
                map_index,
                error: error.as_deref().map(readable),
            })
            .collect())
    }

    /// The error summary of task instance `instance_id`'s last attempt, if it has one.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the query fails.
    pub async fn instance_error(
        &self,
        instance_id: &TaskInstanceId,
    ) -> Result<Option<String>, DbError> {
        const ERROR: &str = "SELECT error_summary{text} FROM attempts \
            WHERE task_instance_id = $1{uuid} ORDER BY try_number DESC LIMIT 1";
        let row: Option<(Option<String>,)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, ERROR))
                .bind(instance_id)
                .fetch_optional(pool)
                .await?
        });
        Ok(row.and_then(|(error,)| error).as_deref().map(readable))
    }
}

/// An error summary as one line of text: `exception: message` (stored as JSON).
#[must_use]
pub fn readable(stored: &str) -> String {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(stored) else {
        return stored.to_owned();
    };
    let field = |name: &str| value.get(name).and_then(serde_json::Value::as_str);
    match (field("exception"), field("message")) {
        (Some(exception), Some(message)) if !message.is_empty() => {
            format!("{exception}: {message}")
        }
        (Some(exception), _) => exception.to_owned(),
        _ => value
            .as_str()
            .map_or_else(|| stored.to_owned(), str::to_owned),
    }
}

/// A run started and not yet announced (M5.2i8, DN18): what its `RUN_STARTED` says of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartedRun {
    /// The run.
    pub id: RunId,
    /// The DAG version it runs.
    pub dag_version_id: String,
    /// How it was created.
    pub kind: schedr_model::states::RunKind,
    /// Who or what created it.
    pub triggered_by: String,
    /// The moment it is for.
    pub planned_for: Timestamp,
    /// The key of the event that started it (an event trigger's or a `RunOf`'s run).
    pub event_key: Option<String>,
    /// The run that started it, and that run's DAG (a chained or `RunOf` run).
    pub parent: Option<(RunId, DagId)>,
    /// Its backfill and the backfill's range.
    pub backfill: Option<(String, Timestamp, Timestamp)>,
}

impl Database {
    /// At most `limit` runs that started and weren't announced yet, the earliest started first:
    /// a run with a `started_at` (a queued run cancelled before it started has none: agy's
    /// review of M5.2i8).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn unannounced_runs(&self, limit: u32) -> Result<Vec<StartedRun>, DbError> {
        // Each backend's literal, so its partial index (`runs_unannounced`) applies.
        const SQLITE: &str = "SELECT r.id{text}, r.dag_version_id{text}, r.kind, r.triggered_by, \
            {ts<}r.planned_for{>ts}, r.event{text}, r.parent_run_id{text}, p.dag_id, \
            r.backfill_id{text}, {ts<}b.range_from{>ts}, {ts<}b.range_to{>ts} \
            FROM runs r LEFT JOIN runs p ON p.id = r.parent_run_id \
            LEFT JOIN backfills b ON b.id = r.backfill_id \
            WHERE r.announced = 0 AND r.started_at IS NOT NULL ORDER BY r.started_at, r.id LIMIT $1";
        const POSTGRES: &str = "SELECT r.id{text}, r.dag_version_id{text}, r.kind, r.triggered_by, \
            {ts<}r.planned_for{>ts}, r.event{text}, r.parent_run_id{text}, p.dag_id, \
            r.backfill_id{text}, {ts<}b.range_from{>ts}, {ts<}b.range_to{>ts} \
            FROM runs r LEFT JOIN runs p ON p.id = r.parent_run_id \
            LEFT JOIN backfills b ON b.id = r.backfill_id \
            WHERE NOT r.announced AND r.started_at IS NOT NULL ORDER BY r.started_at, r.id LIMIT $1";
        type Row = (
            String,
            String,
            String,
            String,
            String,
            Option<String>,
            Option<RunId>,
            Option<DagId>,
            Option<String>,
            Option<String>,
            Option<String>,
        );
        let rows: Vec<Row> = on_pool!(self, |pool, backend| {
            let text = if backend == crate::Backend::Postgres {
                POSTGRES
            } else {
                SQLITE
            };
            crate::query::query_as(sql(backend, text))
                .bind(i64::from(limit))
                .fetch_all(pool)
                .await?
        });
        rows.into_iter()
            .map(
                |(
                    id,
                    version,
                    kind,
                    by,
                    planned_for,
                    event,
                    parent,
                    parent_dag,
                    backfill,
                    from,
                    to,
                )| {
                    let event_key = event
                        .map(|text| from_json::<schedr_model::RunEvent>("runs.event", &text))
                        .transpose()?
                        .map(|event| event.key);
                    let backfill = match (backfill, from, to) {
                        (Some(id), Some(from), Some(to)) => Some((
                            id,
                            parse_time("backfills.range_from", &from)?,
                            parse_time("backfills.range_to", &to)?,
                        )),
                        _ => None,
                    };
                    Ok(StartedRun {
                        id: id.into(),
                        dag_version_id: version,
                        kind: crate::query::from_name("runs.kind", kind)?,
                        triggered_by: by,
                        planned_for: parse_time("runs.planned_for", &planned_for)?,
                        event_key,
                        parent: parent.zip(parent_dag),
                        backfill,
                    })
                },
            )
            .collect()
    }

    /// Runs `ids` marked announced: their `RUN_STARTED` queued, or none to queue.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails.
    pub async fn mark_announced(&self, ids: &[RunId]) -> Result<(), DbError> {
        const MARK: &str = "UPDATE runs SET announced = $1 \
            WHERE id IN (SELECT value{uuid} FROM {json_each}($2{json}))";
        if ids.is_empty() {
            return Ok(());
        }
        let list = to_json(&ids);
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, MARK))
                .bind(true)
                .bind(&list)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }
}

/// What counting an attempt's own notification found ([`Database::count_attempt_notification`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotificationCount {
    /// Counted: it may send it.
    Counted,
    /// It has sent `[notifications] max_per_attempt` already.
    OverQuota,
    /// It is no longer open on that worker under that hold (ended, or its cleanup moved).
    NotOpen,
}
