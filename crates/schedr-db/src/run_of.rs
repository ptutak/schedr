//! What a `wait_for(RunOf(...))` step reads of another DAG's runs (decision 353).

use jiff::Timestamp;
use schedr_model::{DagId, EventId, Handed, HandedKind, RunId, TaskId, TaskInstanceId};

use crate::database::{Database, DbError};
use crate::query::{db_time, in_tx, on_pool, parse_time, sql};

/// A run of the DAG waited for, as far as the step needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtherRun {
    /// The run's ID.
    pub run_id: RunId,
    /// The run's state, or its task's when the step waits for a task (`queued` for a run whose
    /// tasks aren't made yet, `missing` for a run that ended without that task).
    pub state: String,
    /// When it ended, if it did.
    pub ended_at: Option<Timestamp>,
}

/// Which runs of the other DAG count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Matching {
    /// The runs planned for this moment (`lag` given).
    PlannedFor(Timestamp),
    /// The first to end at or after this moment (no `lag`).
    EndedAfter(Timestamp),
    /// The first to end strictly after this run, which ended at this moment (an `@sensor`'s
    /// next after the one it returned `NOT_YET` for).
    EndedAfterRun(Timestamp, RunId),
}

/// Where an `@sensor(wait_for=RunOf(...))` stands (decision 353).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SensorWait {
    /// Since when it waits: its `max_wait` runs from here.
    pub since: Timestamp,
    /// What was last handed to its function, and when: a run's (or its task's) end, an event's
    /// posting, a Parcel's arrival.
    pub handed: Option<(Handed, Timestamp)>,
    /// What it last returned `NOT_YET` for, and when that was, as for `handed`.
    pub waited: Option<(Handed, Timestamp)>,
}

/// Who reads a sensor's wait: a turn, only for an instance that may still run, or an
/// assignment, for the instance it just claimed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitBy {
    /// A wait turn's, the instance queued.
    Turn,
    /// An assignment's, the instance claimed in its transaction.
    Claimed,
}

impl Database {
    /// The run of `dag` that `matching` picks (the newest planned for the moment, or the first to
    /// end after it), with its state, or `task`'s state in it; none yet: empty.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails.
    pub async fn runs_of(
        &self,
        dag: &DagId,
        task: Option<&TaskId>,
        matching: Matching,
    ) -> Result<Vec<OtherRun>, DbError> {
        // Of the runs planned for the moment only the newest counts (the user's, option C): a
        // run started again for it replaces the older ones, as Airflow's clear would.
        const RUNS_FOR: &str = "SELECT id{text}, state, {ts<}ended_at{>ts} FROM runs \
            WHERE dag_id = $1 AND planned_for = $2{ts} ORDER BY triggered_at DESC, id DESC LIMIT 1";
        // A run whose tasks aren't made yet (queued) still counts: a rerun on its way.
        const TASKS_FOR: &str = "SELECT r.id{text}, COALESCE(t.state, CASE WHEN r.state IN \
            ('queued', 'running') THEN 'queued' ELSE 'missing' END), {ts<}t.ended_at{>ts} \
            FROM runs r LEFT JOIN task_instances t \
            ON t.run_id = r.id AND t.task_id = $3 AND t.map_index = -1 \
            WHERE r.dag_id = $1 AND r.planned_for = $2{ts} \
            ORDER BY r.triggered_at DESC, r.id DESC LIMIT 1";
        const RUN_ENDED: &str = "SELECT id{text}, state, {ts<}ended_at{>ts} FROM runs \
            WHERE dag_id = $1 AND ended_at >= $2{ts} ORDER BY ended_at, id LIMIT 1";
        const TASK_ENDED: &str = "SELECT r.id{text}, t.state, {ts<}t.ended_at{>ts} \
            FROM task_instances t JOIN runs r ON r.id = t.run_id \
            WHERE t.task_id = $3 AND t.map_index = -1 AND t.ended_at >= $2{ts} AND r.dag_id = $1 \
            ORDER BY t.ended_at, r.id LIMIT 1";
        const RUN_AFTER: &str = "SELECT id{text}, state, {ts<}ended_at{>ts} FROM runs \
            WHERE dag_id = $1 AND ended_at >= $2{ts} AND (ended_at > $2{ts} OR id > $4{uuid}) \
            ORDER BY ended_at, id LIMIT 1";
        const TASK_AFTER: &str = "SELECT r.id{text}, t.state, {ts<}t.ended_at{>ts} \
            FROM task_instances t JOIN runs r ON r.id = t.run_id \
            WHERE t.task_id = $3 AND t.map_index = -1 AND t.ended_at >= $2{ts} AND r.dag_id = $1 \
            AND (t.ended_at > $2{ts} OR r.id > $4{uuid}) ORDER BY t.ended_at, r.id LIMIT 1";
        let (query, at, after) = match (matching, task.is_some()) {
            (Matching::PlannedFor(at), false) => (RUNS_FOR, at, None),
            (Matching::PlannedFor(at), true) => (TASKS_FOR, at, None),
            (Matching::EndedAfter(at), false) => (RUN_ENDED, at, None),
            (Matching::EndedAfter(at), true) => (TASK_ENDED, at, None),
            (Matching::EndedAfterRun(at, run), false) => (RUN_AFTER, at, Some(run)),
            (Matching::EndedAfterRun(at, run), true) => (TASK_AFTER, at, Some(run)),
        };
        let rows: Vec<(String, String, Option<String>)> = on_pool!(self, |pool, backend| {
            let mut statement = crate::query::query_as(sql(backend, query))
                .bind(dag)
                .bind(db_time(at))
                .bind(task.map_or("", TaskId::as_str));
            if let Some(after) = &after {
                statement = statement.bind(after);
            }
            statement.fetch_all(pool).await?
        });
        rows.into_iter()
            .map(|(run_id, state, ended_at)| {
                Ok(OtherRun {
                    run_id: run_id.into(),
                    state,
                    ended_at: ended_at.map(|at| parse_time("ended_at", &at)).transpose()?,
                })
            })
            .collect()
    }

    /// Unparks every parked wait step, so the next round looks at each once (a look finding
    /// nothing parks it again): a master taking the lead doesn't know which turns another, or
    /// it before its lease lapsed, left parked after failing (agy's third review of M5.5d2).
    /// Reads first: writes nothing when none is parked.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails.
    pub async fn unpark_all_waits(&self) -> Result<(), DbError> {
        const ANY: &str = "SELECT EXISTS (SELECT 1 FROM task_instances \
            WHERE state = 'queued' AND look_at IS NOT NULL)";
        const UNPARK: &str = "UPDATE task_instances SET look_at = NULL \
            WHERE state = 'queued' AND look_at IS NOT NULL";
        let any: bool = crate::query::on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, ANY))
                .fetch_one(pool)
                .await?
        });
        if any {
            in_tx!(self, |tx, backend| {
                crate::query::query(sql(backend, UNPARK))
                    .execute(&mut *tx)
                    .await?;
            });
        }
        Ok(())
    }

    /// Unparks wait steps still queued (`ids`), so the next round looks at them: their turn
    /// failed after their park (B330). Writes nothing when none is parked.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the statement fails.
    pub async fn unpark_waits(&self, ids: &[&str]) -> Result<(), DbError> {
        const UNPARK: &str = "UPDATE task_instances SET look_at = NULL \
            WHERE id IN (SELECT value{uuid} FROM {json_each}($1{json})) \
            AND state = 'queued' AND look_at IS NOT NULL";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, UNPARK))
                .bind(crate::query::to_json(&ids))
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Parks a `wait_for` step the master holds before looking at it (decision 487): the round
    /// skips it until `look_at` (its `max_wait` deadline), or until what it waits for, run or
    /// task of DAG `waits_dag` ending or event `waits_event` posted, clears it. Stored first, so
    /// what ends after the look clears it, and what ended before is seen by the look. Only a
    /// queued instance is parked.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn park_wait(
        &self,
        instance_id: &TaskInstanceId,
        look_at: Timestamp,
        (waits_dag, waits_event): (Option<&str>, Option<&str>),
    ) -> Result<(), DbError> {
        const PARK: &str = "UPDATE task_instances SET look_at = $1{ts}, waits_dag = $2, \
            waits_event = $3 WHERE id = $4{uuid} AND state = 'queued'";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, PARK))
                .bind(db_time(look_at))
                .bind(waits_dag)
                .bind(waits_event)
                .bind(instance_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Since when a queued task instance is ready, if it is.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the stored time doesn't read.
    pub async fn ready_since(
        &self,
        instance_id: &TaskInstanceId,
    ) -> Result<Option<Timestamp>, DbError> {
        // Only while it may still run: a cancelling one has no turn (agy's fifteenth review of
        // M5.5d2: it timed out as a success).
        const SINCE: &str = concat!(
            "SELECT {ts<}t.ready_at{>ts} FROM task_instances t JOIN runs r ON r.id = t.run_id \
             WHERE t.id = $1{uuid} AND t.ready_at IS NOT NULL AND ",
            crate::query::may_run!()
        );
        let row: Option<(String,)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, SINCE))
                .bind(instance_id)
                .fetch_optional(pool)
                .await?
        });
        row.map(|(at,)| parse_time("task_instances.ready_at", &at))
            .transpose()
    }

    /// The runs of `dag` (or of its `task`) that succeeded after `after` (or, without it, since
    /// `since`), oldest first, to `limit`, that haven't started a run of `started` yet
    /// (decision 353): with each its `planned_for` and when it (or its task) ended. `after` is
    /// strict, by end and run ID, so a run is never read twice, events kept or not.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or a stored time doesn't read.
    pub async fn succeeded_since(
        &self,
        of: (&DagId, Option<&TaskId>),
        started: &str,
        from: RunOfFrom<'_>,
        limit: u32,
    ) -> Result<Vec<(RunId, Timestamp, Timestamp)>, DbError> {
        self.runs_since(of, started, from, limit, false).await
    }

    /// As [`Self::succeeded_since`], every run that ended, whatever its state: what an
    /// `@trigger(wait_for=...)`'s function is called for.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or a stored time doesn't read.
    pub async fn ended_since(
        &self,
        of: (&DagId, Option<&TaskId>),
        from: RunOfFrom<'_>,
        limit: u32,
    ) -> Result<Vec<(RunId, Timestamp, Timestamp)>, DbError> {
        self.runs_since(of, "", from, limit, true).await
    }

    async fn runs_since(
        &self,
        (dag, task): (&DagId, Option<&TaskId>),
        started: &str,
        from: RunOfFrom<'_>,
        limit: u32,
        any_end: bool,
    ) -> Result<Vec<(RunId, Timestamp, Timestamp)>, DbError> {
        const RUNS_ENDED: &str = "SELECT r.id{text}, {ts<}r.planned_for{>ts}, {ts<}r.ended_at{>ts} FROM runs r \
            WHERE r.dag_id = $1 AND r.state IN ('success', 'failed', 'cancelled') AND r.ended_at >= $2{ts} \
            AND (r.ended_at > $2{ts} OR $4 IS NULL OR r.id > $4{uuid}) \
            ORDER BY r.ended_at, r.id LIMIT $3";
        const TASKS_ENDED: &str = "SELECT r.id{text}, {ts<}r.planned_for{>ts}, {ts<}t.ended_at{>ts} \
            FROM task_instances t JOIN runs r ON r.id = t.run_id \
            WHERE t.task_id = $5 AND t.map_index = -1 \
            AND t.state IN ('success', 'failed', 'cancelled', 'skipped', 'upstream_failed') \
            AND t.ended_at >= $2{ts} AND r.dag_id = $1 \
            AND (t.ended_at > $2{ts} OR $4 IS NULL OR r.id > $4{uuid}) \
            ORDER BY t.ended_at, r.id LIMIT $3";
        const RUNS: &str = "SELECT r.id{text}, {ts<}r.planned_for{>ts}, {ts<}r.ended_at{>ts} FROM runs r \
            WHERE r.dag_id = $1 AND r.state = 'success' AND r.ended_at >= $2{ts} \
            AND (r.ended_at > $2{ts} OR $5 IS NULL OR r.id > $5{uuid}) \
            AND NOT EXISTS (SELECT 1 FROM events e WHERE e.dag_id = $3 AND e.key = r.id{text}) \
            ORDER BY r.ended_at, r.id LIMIT $4";
        const TASKS: &str = "SELECT r.id{text}, {ts<}r.planned_for{>ts}, {ts<}t.ended_at{>ts} \
            FROM task_instances t JOIN runs r ON r.id = t.run_id \
            WHERE t.task_id = $6 AND t.map_index = -1 AND t.state = 'success' \
            AND t.ended_at >= $2{ts} AND r.dag_id = $1 \
            AND (t.ended_at > $2{ts} OR $5 IS NULL OR r.id > $5{uuid}) \
            AND NOT EXISTS (SELECT 1 FROM events e WHERE e.dag_id = $3 AND e.key = r.id{text}) \
            ORDER BY t.ended_at, r.id LIMIT $4";
        let (since, after_run) = match from {
            RunOfFrom::Since(at) => (at, None),
            RunOfFrom::After(seen) => (seen.at, Some(seen.run.as_str())),
        };
        let rows: Vec<(RunId, String, String)> = on_pool!(self, |pool, backend| {
            // What ended for a function is never deduplicated by its events: it may start none,
            // or key them its own way; its cursor alone says what it has had.
            let query = match (task.is_some(), any_end) {
                (true, false) => TASKS,
                (false, false) => RUNS,
                (true, true) => TASKS_ENDED,
                (false, true) => RUNS_ENDED,
            };
            let mut statement = crate::query::query_as(sql(backend, query))
                .bind(dag)
                .bind(db_time(since));
            if !any_end {
                statement = statement.bind(started);
            }
            statement = statement.bind(i64::from(limit)).bind(after_run);
            if let Some(task) = task {
                statement = statement.bind(task);
            }
            statement.fetch_all(pool).await?
        });
        rows.into_iter()
            .map(|(id, at, ended)| {
                Ok::<_, DbError>((
                    id,
                    parse_time("runs.planned_for", &at)?,
                    parse_time("ended_at", &ended)?,
                ))
            })
            .collect()
    }

    /// Since when a DAG has been live: unpaused and defined without a break (decision 353).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the stored time doesn't read.
    pub async fn live_since(&self, dag: &DagId) -> Result<Option<Timestamp>, DbError> {
        const SINCE: &str = "SELECT {ts<}live_since{>ts} FROM dag_triggers WHERE dag_id = $1 \
             AND live_since IS NOT NULL";
        let row: Option<(String,)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, SINCE))
                .bind(dag)
                .fetch_optional(pool)
                .await?
        });
        row.map(|(at,)| parse_time("dag_triggers.live_since", &at))
            .transpose()
    }

    /// How far a trigger waiting for runs of `source` has looked: the last run it started one
    /// for, or passed. A cursor of another source (the trigger changed) counts as none.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the stored time doesn't read.
    pub async fn run_of_seen(
        &self,
        dag: &DagId,
        source: &str,
    ) -> Result<Option<RunOfSeen>, DbError> {
        let seen = self.trigger_cursor(dag, source).await?;
        Ok(seen.map(|(at, run)| RunOfSeen {
            at,
            run: RunId::new(run),
        }))
    }

    /// As [`Self::run_of_seen`], for a trigger waiting for the events of `source`: when the last
    /// one it passed was posted.
    ///
    /// # Errors
    ///
    /// As [`Self::run_of_seen`].
    pub async fn event_seen_at(
        &self,
        dag: &DagId,
        source: &str,
    ) -> Result<Option<Timestamp>, DbError> {
        Ok(self.trigger_cursor(dag, source).await?.map(|(at, _)| at))
    }

    /// `dag`'s trigger's cursor over `source`: the moment and the ID of the last item it passed.
    async fn trigger_cursor(
        &self,
        dag: &DagId,
        source: &str,
    ) -> Result<Option<(Timestamp, String)>, DbError> {
        const SEEN: &str = "SELECT {ts<}run_of_seen_at{>ts}, run_of_seen_run FROM trigger_progress \
            WHERE dag_id = $1 AND run_of_source = $2 AND run_of_seen_at IS NOT NULL \
            AND run_of_seen_run IS NOT NULL";
        let row: Option<(String, String)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, SEEN))
                .bind(dag)
                .bind(source)
                .fetch_optional(pool)
                .await?
        });
        row.map(|(at, item)| Ok((parse_time("trigger_progress.run_of_seen_at", &at)?, item)))
            .transpose()
    }

    /// Records the last run a `trigger=RunOf(...)` reading `source` started one for, on its
    /// `triggers` row.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn set_run_of_seen(
        &self,
        dag: &DagId,
        source: &str,
        seen: &RunOfSeen,
    ) -> Result<(), DbError> {
        self.set_trigger_cursor(dag, source, (seen.at, seen.run.as_str()))
            .await
    }

    /// As [`Self::set_run_of_seen`], for a `trigger=EventNamed(...)`: the last event it acted
    /// on, posted `at`.
    ///
    /// # Errors
    ///
    /// As [`Self::set_run_of_seen`].
    pub async fn set_event_seen(
        &self,
        dag: &DagId,
        source: &str,
        (at, event): (Timestamp, &EventId),
    ) -> Result<(), DbError> {
        self.set_trigger_cursor(dag, source, (at, event.as_str()))
            .await
    }

    /// Moves `dag`'s trigger's cursor over `source` to the item `id` of `at`.
    async fn set_trigger_cursor(
        &self,
        dag: &DagId,
        source: &str,
        (at, id): (Timestamp, &str),
    ) -> Result<(), DbError> {
        const SET: &str = "INSERT INTO trigger_progress \
            (dag_id, failures, run_of_source, run_of_seen_at, run_of_seen_run) \
            VALUES ($1, 0, $2, $3{ts}, $4) ON CONFLICT (dag_id) DO UPDATE SET \
            run_of_source = excluded.run_of_source, run_of_seen_at = excluded.run_of_seen_at, \
            run_of_seen_run = excluded.run_of_seen_run";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, SET))
                .bind(dag)
                .bind(source)
                .bind(db_time(at))
                .bind(id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }
}

/// The last run a `trigger=RunOf(...)` started one for: when it (or its task) ended, and its ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunOfSeen {
    /// When it (or its task) ended.
    pub at: Timestamp,
    /// Its run ID.
    pub run: RunId,
}

/// What an `@trigger(wait_for=...)`'s call was handed, and when that was: a run's (or its
/// task's) end, an event's posting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandedItem {
    /// When it was.
    pub at: Timestamp,
    /// The item.
    pub item: Handed,
}

/// What an `@trigger(wait_for=...)` reads its items from, as its cursor is stored with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerSource {
    /// Its `wait_for`, as JSON.
    pub source: String,
    /// The kind of item it gives.
    pub kind: HandedKind,
}

/// The item of a kind column and its item's, both or neither (the database's check).
pub(crate) fn stored_item(
    kind: Option<&str>,
    item: Option<&str>,
    what: &'static str,
) -> Result<Option<Handed>, DbError> {
    kind.zip(item)
        .map(|(kind, item)| {
            Handed::stored(kind, item).map_err(|reason| DbError::InvalidData { what, reason })
        })
        .transpose()
}

/// Passing the item a trigger was handed: done with it, and its failures start again. The cursor
/// moves to it, unless it is of another kind than the trigger waits for now (`$2` its source,
/// `$3` that kind: decision 559), or an event behind the cursor: an event's never moves back, as
/// one handed late would reopen a stretch whose passed rows are forgotten (Codex's review of
/// B186). A run's moves as it was handed.
macro_rules! item_passed {
    ($rest:literal) => {
        concat!(
            "UPDATE trigger_progress SET \
             run_of_source = CASE WHEN run_of_handed_kind = $3 THEN $2 ELSE run_of_source END, \
             run_of_seen_at = CASE WHEN run_of_handed_kind <> $3 OR (run_of_handed_kind = 'event' \
                 AND run_of_seen_at IS NOT NULL AND run_of_seen_at > run_of_handed_at) \
                 THEN run_of_seen_at ELSE run_of_handed_at END, \
             run_of_seen_run = CASE WHEN run_of_handed_kind <> $3 OR (run_of_handed_kind = 'event' \
                 AND run_of_seen_at IS NOT NULL AND run_of_seen_at > run_of_handed_at) \
                 THEN run_of_seen_run ELSE run_of_handed_run END, \
             run_of_handed_run = NULL, run_of_handed_kind = NULL, run_of_handed_at = NULL, \
             failures = 0, not_before = NULL",
            $rest
        )
    };
}

/// Where a pass of `trigger=RunOf(...)` reads from.
#[derive(Debug, Clone, Copy)]
pub enum RunOfFrom<'a> {
    /// From this moment on, inclusive: when the DAG became live.
    Since(Timestamp),
    /// Strictly after this run.
    After(&'a RunOfSeen),
}

impl Database {
    /// Where an `@sensor(wait_for=RunOf(...))` instance stands, its waiting starting `now` if
    /// it hadn't (decision 353).
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails or a stored time doesn't read.
    pub async fn sensor_wait(
        &self,
        instance_id: &TaskInstanceId,
        now: Timestamp,
        by: WaitBy,
    ) -> Result<Option<SensorWait>, DbError> {
        // From when it was queued, not when a round first looked (a round's write may have
        // failed); written once, then only read (Grok's review of M4.11d2).
        // A turn's, only while it may still run: one cancelling, or cancelled since the round's
        // reads, has nothing to start (agy's fourteenth and fifteenth reviews of M5.5d2). An
        // assignment's acts on the instance it just claimed, running (agy's sixteenth: with the
        // turn's condition its deadline read nothing, and the sensor got the shortest wait).
        macro_rules! start {
            ($holder:expr) => {
                concat!(
                    "UPDATE task_instances SET waiting_since = COALESCE(ready_at, $2{ts}) \
                     WHERE id = $1{uuid} AND waiting_since IS NULL AND EXISTS (SELECT 1 \
                     FROM task_instances t JOIN runs r ON r.id = t.run_id \
                     WHERE t.id = $1{uuid} AND ",
                    $holder,
                    ")"
                )
            };
        }
        macro_rules! read {
            ($holder:expr) => {
                concat!(
                    "SELECT {ts<}t.waiting_since{>ts}, t.handed_kind, t.handed_run, \
                     {ts<}t.handed_at{>ts}, t.waited_kind, t.waited_run, {ts<}t.waited_at{>ts} \
                     FROM task_instances t \
                     JOIN runs r ON r.id = t.run_id \
                     WHERE t.id = $1{uuid} AND t.waiting_since IS NOT NULL AND ",
                    $holder
                )
            };
        }
        type Row = (
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        );
        let (starting, reading) = match by {
            WaitBy::Turn => (
                start!(crate::query::may_run!()),
                read!(crate::query::may_run!()),
            ),
            WaitBy::Claimed => (start!("t.state = 'running'"), read!("t.state = 'running'")),
        };
        let read: Option<Row> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, reading))
                .bind(instance_id)
                .fetch_optional(pool)
                .await?
        });
        let row = if let Some(row) = read {
            Some(row)
        } else {
            in_tx!(self, |tx, backend| {
                let started = crate::query::query(sql(backend, starting))
                    .bind(instance_id)
                    .bind(db_time(now))
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();
                // Nothing started: it may not wait (agy's sixteenth review: no second read).
                if started == 0 {
                    None
                } else {
                    crate::query::query_as(sql(backend, reading))
                        .bind(instance_id)
                        .fetch_optional(&mut *tx)
                        .await?
                }
            })
        };
        let pair = |item: Option<Handed>, at: Option<String>, what| match (item, at) {
            (Some(item), Some(at)) => parse_time(what, &at).map(|at| Some((item, at))),
            _ => Ok(None),
        };
        row.map(|(since, h_kind, h_item, h_at, w_kind, w_item, w_at)| {
            let handed = stored_item(
                h_kind.as_deref(),
                h_item.as_deref(),
                "task_instances.handed_run",
            )?;
            let waited = stored_item(
                w_kind.as_deref(),
                w_item.as_deref(),
                "task_instances.waited_run",
            )?;
            let handed = pair(handed, h_at, "task_instances.handed_at")?;
            let waited = pair(waited, w_at, "task_instances.waited_at")?;
            Ok(SensorWait {
                since: parse_time("task_instances.waiting_since", &since)?,
                handed,
                waited,
            })
        })
        .transpose()
    }

    /// Records what was handed to an `@sensor(wait_for=...)`'s function as it is assigned, and
    /// when that was (see [`SensorWait::handed`]). It waits no more: its park is dropped (decision 487), so a
    /// round that couldn't assign it (no free slot, the round's assignments made) leaves it for
    /// the next (Grok's review of M5.1f2).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn hand_item(
        &self,
        instance_id: &TaskInstanceId,
        handed: &Handed,
        at: Timestamp,
    ) -> Result<(), DbError> {
        const HAND: &str = "UPDATE task_instances SET handed_run = $2, handed_kind = $4, \
            handed_at = $3{ts}, look_at = NULL WHERE id = $1{uuid}";
        // Fenced: a master that lost its lease doesn't overwrite what the leader handed.
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, HAND))
                .bind(instance_id)
                .bind(handed.item())
                .bind(db_time(at))
                .bind(handed.kind().as_str())
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Records that the function returned `NOT_YET` for what it was handed: the next call is
    /// for a later one.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn not_yet(&self, instance_id: &TaskInstanceId) -> Result<(), DbError> {
        const SEEN: &str = "UPDATE task_instances SET waited_run = handed_run, \
             waited_kind = handed_kind, waited_at = handed_at WHERE id = $1{uuid}";
        // A named event handed is kept as passed, in the same transaction: read back behind
        // the cursor, it isn't handed again (B185). Looked up by its ID as a UUID, so the
        // event's index serves it (Codex's review: a cast column scanned every event).
        const HANDED: &str = "SELECT handed_run FROM task_instances WHERE id = $1{uuid} \
            AND handed_kind = 'event'";
        const PASS: &str = "INSERT INTO sensor_passed (instance_id, item) \
            SELECT $1{uuid}, id FROM named_events WHERE id = $2{uuid} \
            ON CONFLICT (instance_id, item) DO NOTHING";
        in_tx!(self, |tx, backend| {
            let event: Option<String> = crate::query::query_scalar(sql(backend, HANDED))
                .bind(instance_id)
                .fetch_optional(&mut *tx)
                .await?;
            // Gone meanwhile (retention), it is not in `named_events`: nothing to keep.
            if let Some(item) = event {
                crate::query::query(sql(backend, PASS))
                    .bind(instance_id)
                    .bind(item)
                    .execute(&mut *tx)
                    .await?;
            }
            crate::query::query(sql(backend, SEEN))
                .bind(instance_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// What an `@sensor(wait_for=...)`'s function is given of `run_id` (its `RunResult`):
    /// the run's ID, DAG, `planned_for`, state and end, and with `task` that task's state,
    /// outcome and output (a mapped task's, the list of its elements'). `None` for a run gone.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a query fails or what is stored doesn't read.
    pub async fn run_result(
        &self,
        run_id: &RunId,
        task: Option<&schedr_model::TaskId>,
    ) -> Result<Option<serde_json::Value>, DbError> {
        const RUN: &str = "SELECT dag_id, {ts<}planned_for{>ts}, state, {ts<}ended_at{>ts} \
            FROM runs WHERE id = $1{uuid}";
        const TASK: &str = "SELECT state, outcome, {ts<}ended_at{>ts} FROM task_instances \
            WHERE run_id = $1{uuid} AND task_id = $2 AND map_index = -1";
        let run: Option<(String, String, String, Option<String>)> =
            on_pool!(self, |pool, backend| {
                crate::query::query_as(sql(backend, RUN))
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?
            });
        let Some((dag_id, planned_for, state, ended_at)) = run else {
            return Ok(None);
        };
        // Tagged as the Python API stores a `datetime` (`{"$datetime": ...}`), to decode as one.
        let time = |what, at: &str| {
            parse_time(what, at).map(|t| serde_json::json!({"$datetime": t.to_string()}))
        };
        let mut result = serde_json::json!({
            "run_id": run_id,
            "dag_id": dag_id,
            "planned_for": time("runs.planned_for", &planned_for)?,
            "state": state,
            "ended_at": ended_at.as_deref().map(|at| time("runs.ended_at", at)).transpose()?,
        });
        let Some(task) = task else {
            return Ok(Some(result));
        };
        let found: Option<(String, Option<String>, Option<String>)> =
            on_pool!(self, |pool, backend| {
                crate::query::query_as(sql(backend, TASK))
                    .bind(run_id)
                    .bind(task.as_str())
                    .fetch_optional(pool)
                    .await?
            });
        // A mapped task's values are its elements', in order: the list a downstream reads.
        let mut output = self.outputs_of(run_id, &[task]).await?.remove(task);
        if output.is_none() {
            let elements = self.instance_results(run_id, task).await?;
            output = (!elements.is_empty()).then(|| {
                serde_json::Value::Array(
                    elements
                        .into_iter()
                        .map(|e| e.output.unwrap_or(serde_json::Value::Null))
                        .collect(),
                )
            });
        }
        result["task_id"] = serde_json::json!(task.as_str());
        result["task_state"] = serde_json::json!(found.as_ref().map(|(state, ..)| state));
        result["outcome"] =
            serde_json::json!(found.as_ref().and_then(|(_, outcome, _)| outcome.as_ref()));
        result["output"] = output.unwrap_or(serde_json::Value::Null);
        Ok(Some(result))
    }
}

impl Database {
    /// Records what an `@trigger(wait_for=...)` of `dag` was given, as it is placed: what its
    /// clean end moves it past, or a skip passes (decision 353).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn hand_trigger_item(&self, dag: &DagId, handed: &HandedItem) -> Result<(), DbError> {
        // Another item than the one it failed on starts with no failures (Codex's review): those
        // were the dropped one's.
        const HAND: &str = "INSERT INTO trigger_progress (dag_id, failures, run_of_handed_run, \
            run_of_handed_kind, run_of_handed_at) VALUES ($1, 0, $2, $4, $3{ts}) ON CONFLICT (dag_id) DO UPDATE SET \
            failures = CASE WHEN trigger_progress.run_of_handed_run = excluded.run_of_handed_run \
                AND trigger_progress.run_of_handed_kind = excluded.run_of_handed_kind \
                THEN trigger_progress.failures ELSE 0 END, \
            not_before = CASE WHEN trigger_progress.run_of_handed_run = excluded.run_of_handed_run \
                AND trigger_progress.run_of_handed_kind = excluded.run_of_handed_kind \
                THEN trigger_progress.not_before ELSE NULL END, \
            run_of_handed_run = excluded.run_of_handed_run, \
            run_of_handed_kind = excluded.run_of_handed_kind, \
            run_of_handed_at = excluded.run_of_handed_at";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, HAND))
                .bind(dag)
                .bind(handed.item.item())
                .bind(db_time(handed.at))
                .bind(handed.item.kind().as_str())
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// What an `@trigger(wait_for=...)` of `dag` was last given and hasn't passed yet.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the stored time doesn't read.
    pub async fn trigger_item_handed(&self, dag: &DagId) -> Result<Option<HandedItem>, DbError> {
        const READ: &str = "SELECT run_of_handed_kind, run_of_handed_run, \
            {ts<}run_of_handed_at{>ts} FROM trigger_progress WHERE dag_id = $1 \
            AND run_of_handed_run IS NOT NULL AND run_of_handed_at IS NOT NULL";
        let row: Option<(String, String, String)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, READ))
                .bind(dag)
                .fetch_optional(pool)
                .await?
        });
        row.map(|(kind, item, at)| {
            Ok(HandedItem {
                at: parse_time("trigger_progress.run_of_handed_at", &at)?,
                item: Handed::stored(&kind, &item).map_err(|reason| DbError::InvalidData {
                    what: "trigger_progress.run_of_handed_run",
                    reason,
                })?,
            })
        })
        .transpose()
    }

    /// Moves an `@trigger(wait_for=...)` of `dag` reading `source` past what it was given: done
    /// with it, or passing it (`skipped`: why, kept as its last error). Its failures in a row
    /// start again; an item of another kind than `source` gives leaves the cursor (decision 559).
    /// With `call`, ends that call in the same statement, so the call can't end without it passed (Codex's review); without, only while no call runs. Gives
    /// whether it was passed.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn pass_trigger_item(
        &self,
        dag: &DagId,
        source: &TriggerSource,
        skipped: Option<&str>,
        call: Option<&str>,
    ) -> Result<bool, DbError> {
        const PASS: &str = item_passed!(
            ", last_error = COALESCE($4, last_error) \
             WHERE dag_id = $1 AND run_of_handed_run IS NOT NULL AND instance_id IS NULL"
        );
        const END_AND_PASS: &str = item_passed!(
            ", last_error = COALESCE($4, last_error), instance_id = NULL, worker_id = NULL, \
             dag_version_id = NULL, code_hash = NULL \
             WHERE dag_id = $1 AND run_of_handed_run IS NOT NULL AND instance_id = $5"
        );
        // Kept as passed in the same transaction, under the same conditions (decision 354): a
        // named event only, the one ever read back (B186).
        const KEEP: &str = "INSERT INTO trigger_progress_passed (dag_id, item) \
            SELECT dag_id, run_of_handed_run FROM trigger_progress t WHERE dag_id = $1 \
            AND run_of_handed_kind = 'event' AND ($2 IS NULL AND instance_id IS NULL \
            OR instance_id = $2) AND EXISTS (SELECT 1 FROM named_events e \
            WHERE e.id = t.run_of_handed_run{uuid}) ON CONFLICT (dag_id, item) DO NOTHING";
        let passed = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, KEEP))
                .bind(dag)
                .bind(call)
                .execute(&mut *tx)
                .await?;
            let statement = match call {
                Some(call) => crate::query::query(sql(backend, END_AND_PASS))
                    .bind(dag)
                    .bind(&source.source)
                    .bind(source.kind.as_str())
                    .bind(skipped)
                    .bind(call),
                None => crate::query::query(sql(backend, PASS))
                    .bind(dag)
                    .bind(&source.source)
                    .bind(source.kind.as_str())
                    .bind(skipped),
            };
            statement.execute(&mut *tx).await?.rows_affected()
        });
        Ok(passed == 1)
    }
}

impl Database {
    /// An `@trigger(wait_for=...)` of `dag` whose call `call` returned an event the master has
    /// stored: its item is passed, the call left running (its end passes nothing more). Gives
    /// whether it was passed.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn pass_trigger_item_stored(
        &self,
        dag: &DagId,
        source: &TriggerSource,
        call: &str,
    ) -> Result<bool, DbError> {
        const PASS: &str = item_passed!(
            " WHERE dag_id = $1 AND run_of_handed_run IS NOT NULL AND instance_id = $4"
        );
        const KEEP: &str = "INSERT INTO trigger_progress_passed (dag_id, item) \
            SELECT dag_id, run_of_handed_run FROM trigger_progress t WHERE dag_id = $1 \
            AND run_of_handed_kind = 'event' AND instance_id = $2 \
            AND EXISTS (SELECT 1 FROM named_events e WHERE e.id = t.run_of_handed_run{uuid}) \
            ON CONFLICT (dag_id, item) DO NOTHING";
        let passed = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, KEEP))
                .bind(dag)
                .bind(call)
                .execute(&mut *tx)
                .await?;
            crate::query::query(sql(backend, PASS))
                .bind(dag)
                .bind(&source.source)
                .bind(source.kind.as_str())
                .bind(call)
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(passed == 1)
    }

    /// An `@trigger(wait_for=...)` of `dag` whose call couldn't be made for its run (too big to
    /// send): a failure with `error`, not started again before `not_before`.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn trigger_call_refused(
        &self,
        dag: &DagId,
        error: &str,
        not_before: Option<Timestamp>,
    ) -> Result<(), DbError> {
        const REFUSED: &str = "UPDATE trigger_progress SET last_error = $2, failures = failures + 1, \
            not_before = $3{ts} WHERE dag_id = $1 AND instance_id IS NULL";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, REFUSED))
                .bind(dag)
                .bind(error)
                .bind(not_before.map(db_time))
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }
}
