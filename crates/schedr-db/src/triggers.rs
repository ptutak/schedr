//! Event-triggered DAGs' triggers and what they found (M4.11b): each new key starts a run, and the
//! last key acted on is the bookmark a trigger starts again from.

use schedr_model::{DagId, Handed, RunEvent, RunId, TriggerInstanceId, WorkerId};
use std::collections::BTreeSet;

use jiff::Timestamp;

use crate::database::{Database, DbError};
use crate::query::{db_time, in_tx, on_pool, optional_time, parse_time, sql, sql_text, to_json};
use crate::runs::NewRun;

/// A trigger's bookmark moved to the key acted on, its failures cleared, the last run's moment
/// kept unless a run was made (`$3`): [`Database::store_event`]'s and [`Database::store_events`]'.
const BOOKMARK: &str = "INSERT INTO trigger_progress \
    (dag_id, bookmark, last_planned_for, failures, last_event_at) \
    VALUES ($1, $2, $3{ts}, 0, $4{ts}) ON CONFLICT (dag_id) DO UPDATE SET \
    bookmark = excluded.bookmark, failures = 0, last_error = NULL, \
    last_event_at = excluded.last_event_at, \
    last_planned_for = COALESCE(excluded.last_planned_for, trigger_progress.last_planned_for)";

/// The rows of queued event runs: the read's `FROM ... WHERE` and its probe check's (decision 485).
macro_rules! queued_event_from {
    () => {
        "FROM runs WHERE state = 'queued' AND kind = 'event'"
    };
}
pub(crate) use queued_event_from;

/// The rows the master's trigger pass looks after: a switched-on trigger of an event or `RunOf` DAG, or a trigger running on a worker: the read's `FROM ... WHERE` and its probe check's (decision 485).
macro_rules! trigger_pass_from {
    () => {
        // Not hung off `dag_triggers`' rows: with none left (the last triggered DAG made manual
        // while its trigger ran), a running or held trigger still wakes the pass (agy's ninth
        // review of M5.3j).
        "FROM (SELECT 1) AS one WHERE EXISTS (SELECT 1 FROM dag_triggers WHERE NOT paused AND kind IN ('run_of', 'event')) OR EXISTS (SELECT 1 FROM trigger_progress p WHERE p.instance_id IS NOT NULL) OR EXISTS (SELECT 1 FROM trigger_runs r WHERE r.released_at IS NULL)"
    };
}
pub(crate) use trigger_pass_from;

/// The rows of the triggers the trigger loop looks after (`RunOf`, events) switched on whose
/// stored next moment has come or isn't known (decision 486): what the tick's probe wakes
/// the loop for.
macro_rules! triggers_due_from {
    () => {
        "FROM dag_triggers WHERE kind IN ('run_of', 'event') AND NOT paused AND (next_fire_at IS NULL OR next_fire_at <= $1{ts})"
    };
}
pub(crate) use triggers_due_from;

#[cfg(test)]
mod tests;

/// An event as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredEvent {
    /// The event.
    pub event: RunEvent,
    /// When the master got it.
    pub received_at: Timestamp,
}

type EventRow = (
    String,
    String,
    String,
    Option<String>,
    String,
    Option<String>,
);

fn stored_event(
    (name, key, data, at, received_at, message): EventRow,
) -> Result<StoredEvent, DbError> {
    Ok(StoredEvent {
        event: RunEvent {
            key,
            data: crate::query::from_json("events.data", &data)?,
            at: optional_time("events.at", at)?,
            // A trigger function's events have none ('').
            name: (!name.is_empty()).then_some(name),
            message: message
                .map(|m| crate::query::from_json("events.message", &m))
                .transpose()?,
        },
        received_at: crate::query::parse_time("events.received_at", &received_at)?,
    })
}

/// A poke's report, as [`Database::triggers_poked`] stores it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Poked<'a> {
    /// Its DAG.
    pub dag_id: &'a DagId,
    /// The trigger's run it is of: another's changes nothing.
    pub instance_id: &'a TriggerInstanceId,
    /// When its call ended.
    pub at: Timestamp,
    /// Why its last call failed; `None` when it went well.
    pub error: Option<&'a str>,
    /// Its failures in a row.
    pub failures: u32,
}

/// A `trigger_runs` row as a hold reads it: instance, DAG, worker, start, stopping, process.
type HoldRow = (String, Option<DagId>, String, String, bool, Option<String>);

/// A trigger run holding its worker's watcher slot ([`Database::trigger_holds`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerHold {
    /// The run.
    pub instance_id: TriggerInstanceId,
    /// Its DAG; `None` when none is known (an instance of no DAG it remembers).
    pub dag_id: Option<DagId>,
    /// The worker holding it.
    pub worker_id: WorkerId,
    /// When it was given.
    pub started_at: Timestamp,
    /// Ended by the master, the worker told to stop it, its word not come yet.
    pub stopping: bool,
    /// The process it was given to; `None` for a run given before that was recorded (an older
    /// process's to every process asking).
    pub incarnation: Option<String>,
}

/// A DAG's trigger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerRecord {
    /// Its DAG.
    pub dag_id: DagId,
    /// This run of it, while a worker has it.
    pub instance_id: Option<TriggerInstanceId>,
    /// The worker that has it.
    pub worker_id: Option<WorkerId>,
    /// The DAG version it runs: a new one starts it again.
    pub dag_version_id: Option<String>,
    /// The hash of the root it runs from: other code starts it again.
    pub code_hash: Option<String>,
    /// The last key acted on: its `after` when it starts.
    pub bookmark: Option<String>,
    /// `planned_for` of the last event's run: the next one's `since`.
    pub last_planned_for: Option<Timestamp>,
    /// Why it ended last, if it failed.
    pub last_error: Option<String>,
    /// Its failures in a row.
    pub failures: u32,
    /// Not started again before this moment.
    pub not_before: Option<Timestamp>,
    /// Why it isn't to run although its DAG wants it.
    pub stopped_why: Option<String>,
    /// What it stopped on: its DAG version and code.
    pub stopped_on: Option<String>,
    /// When this run of it started.
    pub started_at: Option<Timestamp>,
    /// When it last found something, new or not.
    pub last_event_at: Option<Timestamp>,
    /// When it was last started again for finding nothing for too long.
    pub last_restart_at: Option<Timestamp>,
    /// When a poke's call last ended.
    pub last_poked_at: Option<Timestamp>,
    /// Why the last worker given it wouldn't run it ([`TriggerEnd::NotPlaced`]), until it is
    /// given to a worker again: however that run ends (agy's review of M5.3j: a `wait_for`
    /// trigger's clean end goes another way, and left it).
    pub not_placed: Option<String>,
}

impl TriggerRecord {
    /// `dag_id`'s trigger as it is before it ever ran: nothing recorded.
    #[must_use]
    pub const fn unrecorded(dag_id: DagId) -> Self {
        Self {
            dag_id,
            instance_id: None,
            worker_id: None,
            dag_version_id: None,
            code_hash: None,
            bookmark: None,
            last_planned_for: None,
            last_error: None,
            not_before: None,
            stopped_why: None,
            stopped_on: None,
            started_at: None,
            last_event_at: None,
            last_restart_at: None,
            last_poked_at: None,
            not_placed: None,
            failures: 0,
        }
    }
}

/// One run of a DAG's trigger on a worker (B272): where its log is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerRun {
    /// The instance the worker ran it as: its log file's name there.
    pub instance_id: TriggerInstanceId,
    /// Its DAG.
    pub dag_id: DagId,
    /// The worker that ran it.
    pub worker_id: WorkerId,
    /// When it was given to the worker.
    pub started_at: Timestamp,
    /// When it ended; `None` while it runs.
    pub ended_at: Option<Timestamp>,
    /// Why it ended, if it failed.
    pub error: Option<String>,
}

type RunRow = (
    String,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
);

fn trigger_run(row: RunRow) -> Result<TriggerRun, DbError> {
    let (instance_id, dag_id, worker_id, started_at, ended_at, error) = row;
    Ok(TriggerRun {
        instance_id: instance_id.into(),
        dag_id: crate::runs::dag_id_of(dag_id)?,
        worker_id: worker_id.into(),
        started_at: parse_time("trigger_runs.started_at", &started_at)?,
        ended_at: optional_time("trigger_runs.ended_at", ended_at)?,
        error,
    })
}

/// A trigger run's columns, as [`trigger_run`] reads them.
const RUN_COLUMNS: &str = "instance_id, dag_id, worker_id, {ts<}started_at{>ts}, \
    {ts<}ended_at{>ts}, error FROM trigger_runs";

/// Why a trigger isn't to run: too many queued event runs, until they have started.
pub const STOPPED_BACK_PRESSURE: &str = "back_pressure";
/// Why a trigger isn't to run: its generator returned, until a new version or new code.
pub const STOPPED_RETURNED: &str = "returned";

/// A trigger run the master's release rule let go, its late word taken ([`Database::take_let_go`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LetGo {
    /// Its DAG; `None` when none is known.
    pub dag_id: Option<DagId>,
    /// What a `wait_for` call was handed.
    pub handed: Option<Handed>,
    /// Whether it was running when let go (not stopping).
    pub running: bool,
}

/// How a run of a trigger ended, for [`Database::trigger_ended`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerEnd<'a> {
    /// It ended without an error.
    Done,
    /// It failed, why: a failure counted, the trigger's last error.
    Failed(&'a str),
    /// A worker wouldn't run it, why (its code, its slots, a service not ready there): the
    /// run's error, no failure of the trigger's.
    NotPlaced(&'a str),
}

/// A trigger's row, by the query's columns (more than a tuple reads).
#[derive(sqlx::FromRow)]
struct Row {
    dag_id: DagId,
    instance_id: Option<TriggerInstanceId>,
    worker_id: Option<WorkerId>,
    dag_version_id: Option<String>,
    code_hash: Option<String>,
    bookmark: Option<String>,
    last_planned_for: Option<String>,
    last_error: Option<String>,
    failures: i32,
    not_before: Option<String>,
    stopped_why: Option<String>,
    stopped_on: Option<String>,
    started_at: Option<String>,
    last_event_at: Option<String>,
    last_restart_at: Option<String>,
    last_poked_at: Option<String>,
    not_placed: Option<String>,
}

fn record(row: Row) -> Result<TriggerRecord, DbError> {
    Ok(TriggerRecord {
        dag_id: row.dag_id,
        instance_id: row.instance_id,
        worker_id: row.worker_id,
        dag_version_id: row.dag_version_id,
        code_hash: row.code_hash,
        bookmark: row.bookmark,
        last_planned_for: optional_time("trigger_progress.last_planned_for", row.last_planned_for)?,
        last_error: row.last_error,
        failures: u32::try_from(row.failures).unwrap_or(0),
        not_before: optional_time("trigger_progress.not_before", row.not_before)?,
        stopped_why: row.stopped_why,
        stopped_on: row.stopped_on,
        started_at: optional_time("trigger_progress.started_at", row.started_at)?,
        last_event_at: optional_time("trigger_progress.last_event_at", row.last_event_at)?,
        last_restart_at: optional_time("trigger_progress.last_restart_at", row.last_restart_at)?,
        last_poked_at: optional_time("trigger_progress.last_poked_at", row.last_poked_at)?,
        not_placed: row.not_placed,
    })
}

/// A trigger's columns, as [`record`] reads them: each named, a time read as text keeping its.
const COLUMNS: &str = "dag_id, instance_id{text} AS instance_id, worker_id, \
    dag_version_id{text} AS dag_version_id, code_hash, bookmark, \
    {ts<}last_planned_for{>ts} AS last_planned_for, last_error, failures, \
    {ts<}not_before{>ts} AS not_before, stopped_why, stopped_on, \
    {ts<}started_at{>ts} AS started_at, {ts<}last_event_at{>ts} AS last_event_at, \
    {ts<}last_restart_at{>ts} AS last_restart_at, {ts<}last_poked_at{>ts} AS last_poked_at, \
    not_placed FROM trigger_progress";

impl Database {
    /// Every trigger the master has run, by DAG.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn triggers(&self) -> Result<Vec<TriggerRecord>, DbError> {
        let all = format!("SELECT {COLUMNS} ORDER BY dag_id");
        let rows: Vec<Row> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql_text(backend, &all))
                .fetch_all(pool)
                .await?
        });
        rows.into_iter().map(record).collect()
    }

    /// The triggers a heartbeat reads ([`Self::triggers`], fewer): those running on `worker_id`
    /// and those of `dag_ids`, by DAG.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn triggers_for(
        &self,
        worker_id: &WorkerId,
        dag_ids: &[&str],
    ) -> Result<Vec<TriggerRecord>, DbError> {
        let some = format!(
            "SELECT {COLUMNS} WHERE worker_id = $1 \
             OR dag_id IN (SELECT value FROM {{json_each}}($2{{json}})) ORDER BY dag_id"
        );
        let list = crate::query::to_json(&dag_ids);
        let rows: Vec<Row> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql_text(backend, &some))
                .bind(worker_id)
                .bind(&list)
                .fetch_all(pool)
                .await?
        });
        rows.into_iter().map(record).collect()
    }

    /// A DAG's trigger, if it has run or found anything.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn trigger(&self, dag_id: &DagId) -> Result<Option<TriggerRecord>, DbError> {
        let one = format!("SELECT {COLUMNS} WHERE dag_id = $1");
        let row: Option<Row> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql_text(backend, &one))
                .bind(dag_id)
                .fetch_optional(pool)
                .await?
        });
        row.map(record).transpose()
    }

    /// Records that a worker was given a DAG's trigger.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn trigger_assigned(
        &self,
        dag_id: &DagId,
        instance_id: &TriggerInstanceId,
        worker_id: &WorkerId,
        dag_version_id: &str,
        code_hash: &str,
        now: Timestamp,
    ) -> Result<(), DbError> {
        let to = (worker_id, None);
        self.trigger_assigned_to(dag_id, instance_id, to, (dag_version_id, code_hash), now)
            .await
    }

    /// As [`Self::trigger_assigned`], the run recording the process (`incarnation`) it was
    /// given to, whose word alone settles it.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn trigger_assigned_to(
        &self,
        dag_id: &DagId,
        instance_id: &TriggerInstanceId,
        (worker_id, incarnation): (&WorkerId, Option<&str>),
        (dag_version_id, code_hash): (&str, &str),
        now: Timestamp,
    ) -> Result<(), DbError> {
        const SET: &str = "INSERT INTO trigger_progress \
            (dag_id, instance_id, worker_id, dag_version_id, code_hash, started_at) \
            VALUES ($1, $2, $3, $4, $5, $6{ts}) ON CONFLICT (dag_id) DO UPDATE SET \
            instance_id = excluded.instance_id, worker_id = excluded.worker_id, \
            dag_version_id = excluded.dag_version_id, code_hash = excluded.code_hash, \
            started_at = excluded.started_at, stopped_why = NULL, stopped_on = NULL, \
            not_placed = NULL";
        const RUN: &str = "INSERT INTO trigger_runs (instance_id, dag_id, worker_id, started_at, \
            incarnation_id) VALUES ($1, $2, $3, $4{ts}, $5) ON CONFLICT (instance_id) DO NOTHING";
        // A new run means the ones before it ended, if nothing said so (a master stopped between
        // two writes): none stays "running", unpruned, for good (agy's review of M5.2k).
        const CLOSE: &str = "UPDATE trigger_runs SET ended_at = $3{ts} \
            WHERE dag_id = $1 AND ended_at IS NULL AND instance_id <> $2";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, SET))
                .bind(dag_id)
                .bind(instance_id)
                .bind(worker_id)
                .bind(dag_version_id)
                .bind(code_hash)
                .bind(db_time(now))
                .execute(&mut *tx)
                .await?;
            crate::query::query(sql(backend, RUN))
                .bind(instance_id)
                .bind(dag_id)
                .bind(worker_id)
                .bind(db_time(now))
                .bind(incarnation)
                .execute(&mut *tx)
                .await?;
            crate::query::query(sql(backend, CLOSE))
                .bind(dag_id)
                .bind(instance_id)
                .bind(db_time(now))
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Records that this run of a DAG's trigger ended, how ([`TriggerEnd`]), and when it may
    /// start again; what isn't this run any more is left alone. Gives whether it was. The run
    /// is kept among its DAG's trigger runs, ended at `now`, of which the newest `kept` stay.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn trigger_ended(
        &self,
        dag_id: Option<&DagId>,
        instance_id: &TriggerInstanceId,
        end: TriggerEnd<'_>,
        not_before: Option<Timestamp>,
        (now, kept): (Timestamp, usize),
    ) -> Result<bool, DbError> {
        const RUN_ENDED: &str = "UPDATE trigger_runs SET ended_at = COALESCE(ended_at, $1{ts}), \
            error = COALESCE(error, $2) WHERE instance_id = $3";
        // Never one holding its worker's slot still (released: the worker let it go).
        const PRUNE: &str = "DELETE FROM trigger_runs WHERE dag_id = $1 AND ended_at IS NOT NULL \
            AND released_at IS NOT NULL AND instance_id NOT IN (SELECT instance_id FROM trigger_runs WHERE dag_id = $1 \
            ORDER BY started_at DESC, instance_id DESC LIMIT $2)";
        const END: &str = "UPDATE trigger_progress SET instance_id = NULL, worker_id = NULL, \
            dag_version_id = NULL, code_hash = NULL, last_error = COALESCE($1, last_error), \
            failures = failures + $2, not_before = $3{ts}, not_placed = $6 \
            WHERE dag_id = $4 AND instance_id = $5";
        let kept = i64::try_from(kept).unwrap_or(i64::MAX);
        // A failure is the trigger's: counted, its last error. Not placed is the worker's: the
        // run says why, the trigger's count and last error stay (agy's review of M5.3j).
        let (failed, error, not_placed) = match end {
            TriggerEnd::Done => (None, None, None),
            TriggerEnd::Failed(why) => (Some(why), Some(why), None),
            TriggerEnd::NotPlaced(why) => (None, Some(why), Some(why)),
        };
        let ended = in_tx!(self, |tx, backend| {
            let ended = crate::query::query(sql(backend, END))
                .bind(failed)
                .bind(i32::from(failed.is_some()))
                .bind(not_before.map(db_time))
                .bind(dag_id)
                .bind(instance_id)
                .bind(not_placed)
                .execute(&mut *tx)
                .await?
                .rows_affected();
            crate::query::query(sql(backend, RUN_ENDED))
                .bind(db_time(now))
                .bind(error)
                .bind(instance_id)
                .execute(&mut *tx)
                .await?;
            crate::query::query(sql(backend, PRUNE))
                .bind(dag_id)
                .bind(kept)
                .execute(&mut *tx)
                .await?;
            ended
        });
        Ok(ended == 1)
    }

    /// The trigger runs holding their workers' watcher slots (not released): running, or ended
    /// by the master and not yet let go by the worker (stopping). What the master's memory of
    /// the triggers' slots is rebuilt from (agy's sixth review of M5.3j, the user's A).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or a stored time doesn't read.
    pub async fn trigger_holds(&self) -> Result<Vec<TriggerHold>, DbError> {
        const READ: &str = "SELECT instance_id, dag_id, worker_id, \
            started_at{text}, ended_at IS NOT NULL, incarnation_id FROM trigger_runs WHERE released_at IS NULL";
        let rows: Vec<HoldRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, READ))
                .fetch_all(pool)
                .await?
        });
        rows.into_iter()
            .map(
                |(instance_id, dag_id, worker_id, started, stopping, incarnation)| {
                    Ok(TriggerHold {
                        started_at: parse_time("trigger_runs.started_at", &started)?,
                        instance_id: instance_id.into(),
                        dag_id,
                        worker_id: worker_id.into(),
                        stopping,
                        incarnation,
                    })
                },
            )
            .collect()
    }

    /// One trigger run holding its worker's slot, if it does: what a decision inside a
    /// transaction reads, never a map rebuilt after it (agy's seventh review of M5.3j).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or a stored time doesn't read.
    pub async fn trigger_hold(
        &self,
        instance_id: &TriggerInstanceId,
    ) -> Result<Option<TriggerHold>, DbError> {
        const READ: &str = "SELECT instance_id, dag_id, worker_id, \
            started_at{text}, ended_at IS NOT NULL, incarnation_id FROM trigger_runs WHERE instance_id = $1 AND released_at IS NULL";
        let row: Option<HoldRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, READ))
                .bind(instance_id)
                .fetch_optional(pool)
                .await?
        });
        row.map(
            |(instance_id, dag_id, worker_id, started, stopping, incarnation)| {
                Ok(TriggerHold {
                    started_at: parse_time("trigger_runs.started_at", &started)?,
                    instance_id: instance_id.into(),
                    dag_id,
                    worker_id: worker_id.into(),
                    stopping,
                    incarnation,
                })
            },
        )
        .transpose()
    }

    /// Which of `instances` a trigger run holds ([`Self::trigger_holds`], only those asked
    /// about): what a heartbeat's report is checked against.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails.
    pub async fn held_among(
        &self,
        instances: &[TriggerInstanceId],
    ) -> Result<std::collections::BTreeSet<TriggerInstanceId>, DbError> {
        const READ: &str = "SELECT instance_id FROM trigger_runs WHERE released_at IS NULL \
            AND instance_id IN (SELECT value FROM {json_each}($1{json}))";
        if instances.is_empty() {
            return Ok(std::collections::BTreeSet::new());
        }
        let list = crate::query::to_json(&instances);
        let held: Vec<TriggerInstanceId> = on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, READ))
                .bind(&list)
                .fetch_all(pool)
                .await?
        });
        Ok(held.into_iter().collect())
    }

    /// The trigger runs holding `worker_id`'s slots ([`Self::trigger_holds`], one worker's).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or a stored time doesn't read.
    pub async fn trigger_holds_of(
        &self,
        worker_id: &WorkerId,
    ) -> Result<Vec<TriggerHold>, DbError> {
        const READ: &str = "SELECT instance_id, dag_id, worker_id, \
            started_at{text}, ended_at IS NOT NULL, incarnation_id FROM trigger_runs WHERE worker_id = $1 AND released_at IS NULL";
        let rows: Vec<HoldRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, READ))
                .bind(worker_id)
                .fetch_all(pool)
                .await?
        });
        rows.into_iter()
            .map(
                |(instance_id, dag_id, worker_id, started, stopping, incarnation)| {
                    Ok(TriggerHold {
                        started_at: parse_time("trigger_runs.started_at", &started)?,
                        instance_id: instance_id.into(),
                        dag_id,
                        worker_id: worker_id.into(),
                        stopping,
                        incarnation,
                    })
                },
            )
            .collect()
    }

    /// These trigger runs let go (their worker stopped them, or the master's release rule:
    /// decision note 52): ended now if they weren't, their slots free.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the statement fails.
    pub async fn release_trigger_runs(
        &self,
        instances: &[TriggerInstanceId],
        now: Timestamp,
    ) -> Result<(), DbError> {
        const RELEASE: &str = "UPDATE trigger_runs SET released_at = $1{ts}, \
            ended_at = COALESCE(ended_at, $1{ts}) WHERE instance_id = $2 AND released_at IS NULL";
        for instance in instances {
            in_tx!(self, |tx, backend| {
                crate::query::query(sql(backend, RELEASE))
                    .bind(db_time(now))
                    .bind(instance)
                    .execute(&mut *tx)
                    .await?;
            });
        }
        Ok(())
    }

    /// `instance` let go by the master's release rule at `now` (decision note 53): a
    /// `TriggerStopped` of its process arriving later still counts, once
    /// ([`Self::take_let_go`]).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn trigger_let_go(
        &self,
        instance: &TriggerInstanceId,
        (now, running): (Timestamp, bool),
    ) -> Result<(), DbError> {
        const MARK: &str = "UPDATE trigger_runs SET let_go_at = $1{ts}, let_go_running = $3 \
            WHERE instance_id = $2";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, MARK))
                .bind(db_time(now))
                .bind(instance)
                .bind(running)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// `dag`'s trigger not started again before `until` (a later moment already set stays):
    /// the release rule let a call of it go on time, and its stop may be on its way (decision
    /// note 53).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn hold_trigger_back(&self, dag: &DagId, until: Timestamp) -> Result<(), DbError> {
        const HOLD: &str = "UPDATE trigger_progress SET not_before = $2{ts} WHERE dag_id = $1 \
            AND (not_before IS NULL OR not_before < $2{ts})";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, HOLD))
                .bind(dag)
                .bind(db_time(until))
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// `instance`, a `wait_for` call, was handed `item` (decision note 53): a late word about it
    /// passes only that item.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn trigger_item_handed_to(
        &self,
        instance: &TriggerInstanceId,
        item: &Handed,
    ) -> Result<(), DbError> {
        const HANDED: &str = "UPDATE trigger_runs SET handed_run = $2, handed_kind = $3 \
            WHERE instance_id = $1";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, HANDED))
                .bind(instance)
                .bind(item.item())
                .bind(item.kind().as_str())
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// The DAG of `instance` (`None`: none known) and what it was handed, if the master's
    /// release rule let it go and the word about it comes from the process it was given
    /// (`worker_id`'s `incarnation`): taken, so a second word finds nothing (decision note 53).
    /// `None` otherwise.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn take_let_go(
        &self,
        instance: &TriggerInstanceId,
        (worker_id, incarnation): (&WorkerId, &str),
    ) -> Result<Option<LetGo>, DbError> {
        const TAKE: &str = "UPDATE trigger_runs SET let_go_at = NULL WHERE instance_id = $1 \
            AND worker_id = $2 AND incarnation_id = $3 AND let_go_at IS NOT NULL \
            RETURNING dag_id, handed_kind, handed_run, COALESCE(let_go_running, FALSE)";
        type Row = (Option<DagId>, Option<String>, Option<String>, bool);
        let taken = in_tx!(self, |tx, backend| {
            crate::query::query_as::<_, Row>(sql(backend, TAKE))
                .bind(instance)
                .bind(worker_id)
                .bind(incarnation)
                .fetch_optional(&mut *tx)
                .await?
        });
        taken
            .map(|(dag_id, kind, item, running)| {
                let handed = crate::run_of::stored_item(
                    kind.as_deref(),
                    item.as_deref(),
                    "trigger_runs.handed_run",
                )?;
                Ok(LetGo {
                    dag_id,
                    handed,
                    running,
                })
            })
            .transpose()
    }

    /// A failure of `dag`'s trigger, `why`, counted while no call of it runs (B308: a run the
    /// release rule let go, its stop arriving after), its next start not before `not_before`.
    /// Whether it was counted (a call started since: no, its own outcome decides).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn trigger_failed_late(
        &self,
        dag: &DagId,
        why: &str,
        not_before: Timestamp,
    ) -> Result<bool, DbError> {
        const FAILED: &str = "UPDATE trigger_progress SET failures = failures + 1, \
            not_before = $3{ts}, last_error = $2 WHERE dag_id = $1 AND instance_id IS NULL";
        let counted = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, FAILED))
                .bind(dag)
                .bind(why)
                .bind(db_time(not_before))
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(counted == 1)
    }

    /// Forgets the runs of no DAG (unknown instances, decision note 52) released before
    /// `before`: kept released until then, so a worker reporting one again doesn't hold it
    /// afresh (agy's review of M5.2k); nothing else prunes them.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn forget_unknown_triggers(&self, before: Timestamp) -> Result<(), DbError> {
        const FORGET: &str = "DELETE FROM trigger_runs WHERE dag_id IS NULL \
            AND released_at < $1{ts}";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, FORGET))
                .bind(db_time(before))
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// An instance a worker reports that the database doesn't know (decision note 52): held as a
    /// stopping run of no DAG, given to `worker_id`'s process `incarnation`, until that process
    /// says it stopped or the master's release rule lets it go. Known already, nothing changes.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn trigger_unknown(
        &self,
        instance_id: &TriggerInstanceId,
        (worker_id, incarnation): (&WorkerId, &str),
        now: Timestamp,
    ) -> Result<(), DbError> {
        const ADD: &str = "INSERT INTO trigger_runs (instance_id, dag_id, worker_id, started_at, \
            ended_at, incarnation_id) VALUES ($1, NULL, $2, $3{ts}, $3{ts}, $4) \
            ON CONFLICT (instance_id) DO NOTHING";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, ADD))
                .bind(instance_id)
                .bind(worker_id)
                .bind(db_time(now))
                .bind(incarnation)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// A DAG's trigger runs, the newest first, at most `limit` (B272).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn trigger_runs(
        &self,
        dag_id: &DagId,
        limit: usize,
    ) -> Result<Vec<TriggerRun>, DbError> {
        let query = format!(
            "SELECT {RUN_COLUMNS} WHERE dag_id = $1 ORDER BY started_at DESC, instance_id DESC \
             LIMIT $2"
        );
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows: Vec<RunRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql_text(backend, &query))
                .bind(dag_id)
                .bind(limit)
                .fetch_all(pool)
                .await?
        });
        rows.into_iter().map(trigger_run).collect()
    }

    /// One of a DAG's trigger runs, by its instance (B272).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn trigger_run(
        &self,
        dag_id: &DagId,
        instance_id: &TriggerInstanceId,
    ) -> Result<Option<TriggerRun>, DbError> {
        let query = format!("SELECT {RUN_COLUMNS} WHERE dag_id = $1 AND instance_id = $2");
        let row: Option<RunRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql_text(backend, &query))
                .bind(dag_id)
                .bind(instance_id)
                .fetch_optional(pool)
                .await?
        });
        row.map(trigger_run).transpose()
    }

    /// Stores what a trigger found, in one transaction: the event; for a key not seen before,
    /// `run`; and the key as the bookmark, whichever it was. Gives the run's ID, `None` for a
    /// repeat.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails.
    pub async fn store_event(
        &self,
        run_id: &RunId,
        run: &NewRun<'_>,
        event: &RunEvent,
    ) -> Result<Option<RunId>, DbError> {
        const EVENT: &str = "INSERT INTO events (dag_id, key, data, at, received_at, name, message) \
            VALUES ($1, $2, $3{json}, $4{ts}, $5{ts}, $6, $7{json}) \
            ON CONFLICT (dag_id, name, key) DO NOTHING";
        let dag_id = run.dag_id.as_str();
        Box::pin(self.atomically(async {
            let new = in_tx!(self, |tx, backend| {
                crate::query::query(sql(backend, EVENT))
                    .bind(dag_id)
                    .bind(&event.key)
                    .bind(to_json(&event.data))
                    .bind(event.at.map(db_time))
                    .bind(db_time(run.triggered_at))
                    .bind(event.name.as_deref().unwrap_or_default())
                    .bind(event.message.as_ref().map(to_json))
                    .execute(&mut *tx)
                    .await?
                    .rows_affected()
            }) == 1;
            if new {
                self.insert_run_as(run_id, run).await?;
            }
            in_tx!(self, |tx, backend| {
                crate::query::query(sql(backend, BOOKMARK))
                    .bind(dag_id)
                    .bind(&event.key)
                    .bind(new.then(|| db_time(run.planned_for)))
                    .bind(db_time(run.triggered_at))
                    .execute(&mut *tx)
                    .await?;
            });
            Ok(new.then(|| run_id.to_owned()))
        }))
        .await
    }

    /// Which of `keys` the DAG has an event for already (M5.2h3): its new ones are the others.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the query fails.
    pub async fn seen_event_keys(
        &self,
        dag_id: &DagId,
        keys: &[&str],
    ) -> Result<BTreeSet<String>, DbError> {
        const KEYS_PER_STATEMENT: usize = 500;
        let mut seen = BTreeSet::new();
        for chunk in keys.chunks(KEYS_PER_STATEMENT) {
            let list: Vec<String> = (2..chunk.len() + 2).map(|n| format!("${n}")).collect();
            let text = format!(
                // A trigger function's: no name.
                "SELECT key FROM events WHERE dag_id = $1 AND name = '' AND key IN ({})",
                list.join(", ")
            );
            let found: Vec<String> = on_pool!(self, |pool, backend| {
                let mut query =
                    crate::query::query_scalar::<_, String>(sql_text(backend, &text)).bind(dag_id);
                for key in chunk {
                    query = query.bind(*key);
                }
                query.fetch_all(pool).await?
            });
            seen.extend(found);
        }
        Ok(seen)
    }

    /// [`Self::store_event`] for a trigger's events in order (M5.2h3), in a few statements:
    /// each event (a repeat's kept as first stored), the runs of the new keys (`runs`, the
    /// caller's from [`Self::seen_event_keys`]), and the last key as the bookmark, with the
    /// last run's moment.
    ///
    /// # Errors
    ///
    /// [`DbError::InvalidData`] when the events stored as new aren't the runs' (a key the caller
    /// took for new was seen meanwhile): the caller rolls back; [`DbError::Sqlx`] if a statement
    /// fails.
    pub async fn store_events(
        &self,
        dag_id: &DagId,
        events: &[&RunEvent],
        runs: &[(&RunId, &NewRun<'_>)],
        now: Timestamp,
    ) -> Result<(), DbError> {
        const EVENTS_PER_STATEMENT: usize = 500;
        let Some(last) = events.last() else {
            return Ok(());
        };
        let received_at = db_time(now);
        Box::pin(self.atomically(async {
            let mut new = 0;
            for chunk in events.chunks(EVENTS_PER_STATEMENT) {
                let values: Vec<String> = (0..chunk.len())
                    .map(|i| {
                        let n = i * 7;
                        format!(
                            "(${}, ${}, ${}{{json}}, ${}{{ts}}, ${}{{ts}}, ${}, ${}{{json}})",
                            n + 1,
                            n + 2,
                            n + 3,
                            n + 4,
                            n + 5,
                            n + 6,
                            n + 7
                        )
                    })
                    .collect();
                let text = format!(
                    "INSERT INTO events (dag_id, key, data, at, received_at, name, message) \
                     VALUES {} \
                     ON CONFLICT (dag_id, name, key) DO NOTHING",
                    values.join(", ")
                );
                new += in_tx!(self, |tx, backend| {
                    let mut insert = crate::query::query(sql_text(backend, &text));
                    for event in chunk {
                        insert = insert
                            .bind(dag_id)
                            .bind(&event.key)
                            .bind(to_json(&event.data))
                            .bind(event.at.map(db_time))
                            .bind(&received_at)
                            .bind(event.name.as_deref().unwrap_or_default())
                            .bind(event.message.as_ref().map(to_json));
                    }
                    insert.execute(&mut *tx).await?.rows_affected()
                });
            }
            if new != runs.len() as u64 {
                return Err(DbError::InvalidData {
                    what: "events.key",
                    reason: format!(
                        "{new} of a trigger's events stored as new, {} runs for them",
                        runs.len()
                    ),
                });
            }
            self.insert_runs_as(runs).await?;
            let planned_for = runs.last().map(|(_, run)| db_time(run.planned_for));
            in_tx!(self, |tx, backend| {
                crate::query::query(sql(backend, BOOKMARK))
                    .bind(dag_id)
                    .bind(&last.key)
                    .bind(planned_for)
                    .bind(&received_at)
                    .execute(&mut *tx)
                    .await?;
            });
            Ok(())
        }))
        .await
    }

    /// Stores a batch a trigger found (`@trigger.poke(batch=...)`, decision 352), in one
    /// transaction: each item as an event of its own; for the items whose keys weren't seen
    /// before, `run`, its event their list as stored (`raw`), keyed by the last of them; and the
    /// batch's `key`, its last item's, as the bookmark. Gives the run's ID, `None` when every item
    /// was seen before (B188: a window ending with a repeat lost the new items before it).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails.
    pub async fn store_batch(
        &self,
        run_id: &RunId,
        run: &NewRun<'_>,
        key: &str,
        items: &[(RunEvent, serde_json::Value)],
    ) -> Result<Option<RunId>, DbError> {
        const EVENT: &str = "INSERT INTO events (dag_id, key, data, at, received_at, name, message) \
            VALUES ($1, $2, $3{json}, $4{ts}, $5{ts}, $6, $7{json}) \
            ON CONFLICT (dag_id, name, key) DO NOTHING";
        const BOOKMARK: &str = "INSERT INTO trigger_progress \
            (dag_id, bookmark, last_planned_for, failures, last_event_at) \
            VALUES ($1, $2, $3{ts}, 0, $4{ts}) ON CONFLICT (dag_id) DO UPDATE SET \
            bookmark = excluded.bookmark, failures = 0, last_error = NULL, \
            last_event_at = excluded.last_event_at, \
            last_planned_for = COALESCE(excluded.last_planned_for, trigger_progress.last_planned_for)";
        let dag_id = run.dag_id.as_str();
        Box::pin(self.atomically(async {
            let mut new = Vec::new();
            for (item, raw) in items {
                let stored = in_tx!(self, |tx, backend| {
                    crate::query::query(sql(backend, EVENT))
                        .bind(dag_id)
                        .bind(&item.key)
                        .bind(to_json(&item.data))
                        .bind(item.at.map(db_time))
                        .bind(db_time(run.triggered_at))
                        .bind(item.name.as_deref().unwrap_or_default())
                        .bind(item.message.as_ref().map(to_json))
                        .execute(&mut *tx)
                        .await?
                        .rows_affected()
                }) == 1;
                if stored {
                    new.push((item, raw));
                }
            }
            let started = new.last().map(|(last, _)| RunEvent {
                key: last.key.clone(),
                data: serde_json::Value::Array(new.iter().map(|(_, raw)| (*raw).clone()).collect()),
                at: None,
                name: None,
                message: None,
            });
            if let Some(event) = &started {
                let run = NewRun {
                    event: Some(event),
                    ..run.clone()
                };
                self.insert_run_as(run_id, &run).await?;
            }
            in_tx!(self, |tx, backend| {
                crate::query::query(sql(backend, BOOKMARK))
                    .bind(dag_id)
                    .bind(key)
                    .bind(started.is_some().then(|| db_time(run.planned_for)))
                    .bind(db_time(run.triggered_at))
                    .execute(&mut *tx)
                    .await?;
            });
            Ok(started.map(|_| run_id.to_owned()))
        }))
        .await
    }

    /// Says why a trigger isn't to run although its DAG wants it, and on what it stopped; `None`:
    /// it may run again.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn set_trigger_stopped(
        &self,
        dag_id: &DagId,
        why: Option<(&str, &str)>,
    ) -> Result<(), DbError> {
        const SET: &str =
            "UPDATE trigger_progress SET stopped_why = $1, stopped_on = $2 WHERE dag_id = $3";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, SET))
                .bind(why.map(|(why, _)| why))
                .bind(why.map(|(_, on)| on))
                .bind(dag_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Records that a trigger was started again for finding nothing for too long.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn trigger_idle_restart(
        &self,
        dag_id: &DagId,
        now: Timestamp,
    ) -> Result<(), DbError> {
        const SET: &str = "UPDATE trigger_progress SET last_restart_at = $1{ts} WHERE dag_id = $2";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, SET))
                .bind(db_time(now))
                .bind(dag_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// [`Self::trigger_poked`] for several pokes in one statement (M5.2f): a heartbeat's.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn triggers_poked(&self, pokes: &[Poked<'_>]) -> Result<(), DbError> {
        // Each poke a list `[dag, instance, at, error, failures]` of a JSON list, read as rows
        // on each database.
        const SQLITE: &str = "UPDATE trigger_progress SET last_poked_at = p.at, \
            last_error = p.error, failures = p.failures \
            FROM (SELECT json_extract(value, '$[0]') AS dag_id, \
            json_extract(value, '$[1]') AS instance_id, json_extract(value, '$[2]') AS at, \
            json_extract(value, '$[3]') AS error, json_extract(value, '$[4]') AS failures \
            FROM json_each($1)) p \
            WHERE trigger_progress.dag_id = p.dag_id AND trigger_progress.instance_id = p.instance_id";
        const POSTGRES: &str = "UPDATE trigger_progress t SET last_poked_at = p.at, \
            last_error = p.error, failures = p.failures \
            FROM (SELECT value->>0 AS dag_id, value->>1 AS instance_id, \
            (value->>2)::timestamptz AS at, value->>3 AS error, (value->>4)::integer AS failures \
            FROM jsonb_array_elements($1::jsonb)) p \
            WHERE t.dag_id = p.dag_id AND t.instance_id = p.instance_id";
        if pokes.is_empty() {
            return Ok(());
        }
        let rows: Vec<serde_json::Value> = pokes
            .iter()
            .map(|poke| {
                serde_json::json!([
                    poke.dag_id,
                    poke.instance_id,
                    db_time(poke.at),
                    poke.error,
                    i32::try_from(poke.failures).unwrap_or(i32::MAX),
                ])
            })
            .collect();
        let list = crate::query::to_json(&rows);
        in_tx!(self, |tx, backend| {
            let query = match backend {
                crate::backend::Backend::Sqlite => SQLITE,
                crate::backend::Backend::Postgres => POSTGRES,
            };
            crate::query::query(sql(backend, query))
                .bind(&list)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// How a poke's calls have gone: its failures in a row, and why the last one failed; one that
    /// went well clears them.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn trigger_poked(
        &self,
        dag_id: &DagId,
        instance_id: &TriggerInstanceId,
        at: Timestamp,
        error: Option<&str>,
        failures: u32,
    ) -> Result<(), DbError> {
        const SET: &str = "UPDATE trigger_progress SET last_poked_at = $1{ts}, last_error = $2, \
            failures = $3 WHERE dag_id = $4 AND instance_id = $5";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, SET))
                .bind(db_time(at))
                .bind(error)
                .bind(i32::try_from(failures).unwrap_or(i32::MAX))
                .bind(dag_id)
                .bind(instance_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// The queued runs of kind `event`, by DAG.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the query fails.
    pub async fn queued_event_runs(&self) -> Result<Vec<(DagId, i64)>, DbError> {
        const COUNT: &str = concat!(
            "SELECT dag_id, COUNT(*) ",
            queued_event_from!(),
            " GROUP BY dag_id"
        );
        if self.skipped(crate::probe::Check::QueuedEventRuns).await? {
            return Ok(Vec::new());
        }
        let rows: Vec<(DagId, i64)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, COUNT))
                .fetch_all(pool)
                .await?
        });
        Ok(rows)
    }

    /// Asks for a trigger to start again, whatever stopped it: what it waited for is forgotten,
    /// and one running looks as if of an older version, so the next pass stops it. `None` when it
    /// never ran.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn restart_trigger(&self, dag_id: &DagId) -> Result<(), DbError> {
        const SET: &str = "UPDATE trigger_progress SET stopped_why = NULL, stopped_on = NULL, \
            not_before = NULL, dag_version_id = NULL WHERE dag_id = $1";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, SET))
                .bind(dag_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// A DAG's events of `key` as stored, with their origin (Grok's review of M5.4c), by
    /// name; of that name only, if given (none: a trigger function's). Several names for one
    /// key are a prefix's.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn stored_events_of(
        &self,
        dag_id: &DagId,
        key: &str,
        name: Option<&str>,
    ) -> Result<Vec<RunEvent>, DbError> {
        const OF: &str = "SELECT name, key, data{text}, {ts<}at{>ts}, {ts<}received_at{>ts}, \
            message{text} FROM events WHERE dag_id = $1 AND key = $2 \
            AND ($3{text} IS NULL OR name = $3) ORDER BY name";
        let rows: Vec<EventRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, OF))
                .bind(dag_id)
                .bind(key)
                .bind(name)
                .fetch_all(pool)
                .await?
        });
        rows.into_iter()
            .map(|row| stored_event(row).map(|found| found.event))
            .collect()
    }

    /// A DAG's events, newest received first (then by key and name: one key has a name each of
    /// a prefix's), to `limit`; those after the one at `after`, its time, key and name (none:
    /// after every name of that key, Grok's second review of M5.4c).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn events(
        &self,
        dag_id: &DagId,
        limit: u32,
        after: Option<(Timestamp, &str, Option<&str>)>,
    ) -> Result<Vec<StoredEvent>, DbError> {
        const ALL: &str = "SELECT name, key, data{text}, {ts<}at{>ts}, {ts<}received_at{>ts}, \
            message{text} FROM events WHERE dag_id = $1 AND ($2{ts} IS NULL OR received_at < $2{ts} \
                OR (received_at = $2{ts} AND (key > $3{text} \
                    OR (key = $3{text} AND $5{text} IS NOT NULL AND name > $5)))) \
            ORDER BY received_at DESC, key, name LIMIT $4";
        let rows: Vec<EventRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, ALL))
                .bind(dag_id)
                .bind(after.map(|(at, _, _)| db_time(at)))
                .bind(after.map(|(_, key, _)| key))
                .bind(i64::from(limit))
                .bind(after.map(|(_, _, name)| name))
                .fetch_all(pool)
                .await?
        });
        rows.into_iter().map(stored_event).collect()
    }

    /// A DAG's queued runs of kind `event`.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the query fails.
    pub async fn queued_event_runs_of(&self, dag_id: &DagId) -> Result<i64, DbError> {
        const COUNT: &str = "SELECT COUNT(*) FROM runs \
            WHERE state = 'queued' AND kind = 'event' AND dag_id = $1";
        let count: i64 = on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, COUNT))
                .bind(dag_id)
                .fetch_one(pool)
                .await?
        });
        Ok(count)
    }

    /// The event that started a run; `None` for a run no event started.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn run_event(&self, run_id: &RunId) -> Result<Option<RunEvent>, DbError> {
        const EVENT: &str = "SELECT event{text} FROM runs WHERE id = $1{uuid}";
        let text: Option<Option<String>> = on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, EVENT))
                .bind(run_id)
                .fetch_optional(pool)
                .await?
        });
        text.flatten()
            .map(|t| crate::query::from_json("runs.event", &t))
            .transpose()
    }
}
