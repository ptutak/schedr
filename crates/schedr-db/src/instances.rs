//! Task instances of runs: created when a run starts, moved forward by the master, and the
//! run's result when they have all finished.

use schedr_model::RunId;
use schedr_model::{CleanupResult, Dag, RunState, TaskId, TaskInstanceId, TaskInstanceState};
use std::collections::BTreeMap;
use std::sync::Arc;

use jiff::Timestamp;
use uuid::Uuid;

use crate::database::{Database, DbError};
use crate::query::{
    db_time, from_json, from_name, in_tx, on_pool, parse_time, sql, sql_text, to_json,
};

/// The rows of running runs without instances: the read's `FROM ... WHERE` and its probe check's (decision 485).
macro_rules! newly_running_from {
    () => {
        "FROM runs r WHERE r.state = 'running' AND NOT EXISTS (SELECT 1 FROM task_instances t WHERE t.run_id = r.id)"
    };
}
pub(crate) use newly_running_from;

/// The rows up for retry and due at `$1`: the read's `FROM ... WHERE` and its probe check's (decision 485).
macro_rules! due_retries_from {
    () => {
        "FROM task_instances WHERE state = 'up_for_retry' AND ready_at <= $1{ts}"
    };
}
pub(crate) use due_retries_from;

#[cfg(test)]
mod tests;

/// A running run whose task instances aren't created yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewlyRunning {
    /// The run's ID.
    pub run_id: RunId,
    /// The DAG version it runs.
    pub dag: Arc<Dag>,
}

/// A stored task instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredInstance {
    /// Its ID.
    pub id: TaskInstanceId,
    /// The task.
    pub task_id: TaskId,
    /// Its place among a mapped task's instances; -1 for an unmapped task, and for a mapped
    /// task as a whole (decision 74).
    pub map_index: i32,
    /// Its state.
    pub state: TaskInstanceState,
    /// Attempts made so far.
    pub try_number: u32,
    /// Attempts that used a retry.
    pub retries_used: u32,
    /// When it became (or becomes) ready to run.
    pub ready_at: Option<Timestamp>,
    /// Whether a user asked to cancel it (`schedr tasks cancel`).
    pub cancel_requested: bool,
    /// Its outcome, once it succeeded.
    pub outcome: Option<String>,
    /// Why it ended without an attempt, when it did (decision 78).
    pub reason: Option<String>,
    /// A mapped task as a whole, once expanded: the size of each dimension of its instances.
    pub map_sizes: Option<Vec<usize>>,
    /// How its cleanups ended, if it has any: the last, unless one failed.
    pub cleanup_result: Option<CleanupResult>,
}

/// A run with its task instances.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunTasks {
    /// The run's state.
    pub state: RunState,
    /// Whether a user asked to cancel it.
    pub cancel_requested: bool,
    /// The DAG version it runs.
    pub dag: Arc<Dag>,
    /// The schedr version of the parse that DAG version came from.
    pub parse_version: String,
    /// Its task instances, in task ID order, then `map_index` order.
    pub instances: Vec<StoredInstance>,
}

impl RunTasks {
    /// Whether an attempt of `instance` is being cancelled: it was asked to be, or its run was,
    /// unless it is a resource's cleanup, which a run's cancel keeps (decision 277).
    #[must_use]
    pub fn cancels(&self, instance: &StoredInstance) -> bool {
        instance.cancel_requested
            || (self.cancel_requested && self.dag.resource_of_cleanup(&instance.task_id).is_none())
    }

    /// As [`Self::cancels`], by the instance's ID (`false` for one not in the run).
    #[must_use]
    pub fn cancels_instance(&self, instance_id: &TaskInstanceId) -> bool {
        self.instances
            .iter()
            .find(|i| i.id == *instance_id)
            .is_some_and(|i| self.cancels(i))
    }
}

/// A change to a task instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceUpdate {
    /// The task.
    pub task_id: TaskId,
    /// Which of its instances (-1: an unmapped task, or a mapped one as a whole).
    pub map_index: i32,
    /// Its new state.
    pub state: TaskInstanceState,
    /// When it is ready to run (`queued`, `up_for_retry`); cleared otherwise.
    pub ready_at: Option<Timestamp>,
    /// Its outcome, on success.
    pub outcome: Option<String>,
    /// Whether the attempt that led here used a retry.
    pub used_retry: bool,
    /// Why it ends without an attempt (decision 78); kept when `None`.
    pub reason: Option<String>,
    /// A mapped task that expanded: its dimensions' sizes; kept when `None`.
    pub map_sizes: Option<Vec<usize>>,
}

type InstanceRow = (
    String,
    String,
    String,
    i32,
    i32,
    Option<String>,
    bool,
    Option<String>,
    i32,
    Option<String>,
    Option<String>,
    Option<String>,
);
/// A run's row with its ID first (see [`RunRow`]).
type RunsRow = (RunId, String, bool, String, String);

/// A run's state, whether it is being cancelled, its DAG version and its parse's version.
type RunRow = (String, bool, String, String);

/// `updates` with one entry per instance, in the order each first appears: one given
/// twice ends as its last update says, its used retries added up, as one statement each in
/// turn did (one statement for many rows would apply one of them, any).
fn merged(updates: &[InstanceUpdate]) -> Vec<(&InstanceUpdate, i32)> {
    let mut merged: Vec<(&InstanceUpdate, i32)> = Vec::with_capacity(updates.len());
    let mut at: std::collections::HashMap<(&TaskId, i32), usize> = std::collections::HashMap::new();
    for update in updates {
        let retries = i32::from(update.used_retry);
        let key = (&update.task_id, update.map_index);
        if let Some(&i) = at.get(&key) {
            let used = merged[i].1 + retries;
            merged[i] = (update, used);
        } else {
            at.insert(key, merged.len());
            merged.push((update, retries));
        }
    }
    merged
}

/// The most task instances one `UPDATE` changes (eight parameters each).
const UPDATES_PER_STATEMENT: usize = 500;

/// The most task instances one `INSERT` creates (nine parameters each: well under SQLite's
/// 32,766 and Postgres's 65,535).
const INSTANCES_PER_STATEMENT: usize = 500;

impl Database {
    /// Running runs with no task instances yet, oldest first.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or a stored DAG doesn't read.
    pub async fn newly_running(&self) -> Result<Vec<NewlyRunning>, DbError> {
        const NEW: &str = concat!(
            "SELECT r.id{text}, r.dag_version_id{text} ",
            newly_running_from!(),
            " ORDER BY r.started_at, r.id"
        );
        if self.skipped(crate::probe::Check::NewlyRunning).await? {
            return Ok(Vec::new());
        }
        let rows: Vec<(String, String)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, NEW))
                .fetch_all(pool)
                .await?
        });
        let mut runs = Vec::with_capacity(rows.len());
        for (run_id, version_id) in rows {
            let dag = self.dag_version(&version_id).await?;
            runs.push(NewlyRunning {
                run_id: run_id.into(),
                dag,
            });
        }
        Ok(runs)
    }

    /// Creates task instances of a run in their first states: (task, `map_index`, state); a
    /// run's own when it starts, a mapped task's when it expands.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails (nothing is stored then).
    pub async fn create_instances(
        &self,
        run_id: &RunId,
        states: &[(TaskId, i32, TaskInstanceState)],
        now: Timestamp,
    ) -> Result<(), DbError> {
        self.create_instances_of(run_id, None, states, now).await
    }

    /// As [`Self::create_instances`], each marked from `dag` (migration 0003): whether a
    /// resource's cleanup (`cleanup`) and whether a wait step (`wait_step`).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails (nothing is stored then).
    pub async fn create_instances_of(
        &self,
        run_id: &RunId,
        dag: Option<&Dag>,
        states: &[(TaskId, i32, TaskInstanceState)],
        now: Timestamp,
    ) -> Result<(), DbError> {
        let marks = |task_id: &TaskId| {
            dag.map_or((false, false), |dag| {
                let cleanup = dag.resource_of_cleanup(task_id).is_some();
                let wait_step = dag
                    .task(task_id)
                    .is_some_and(|task| matches!(task.kind, schedr_model::TaskKind::Sensor { .. }));
                (cleanup, wait_step)
            })
        };
        let now_text = db_time(now);
        // Many rows a statement (a run of a wide DAG was one statement a task, B18), in chunks
        // that stay under SQLite's and Postgres's limits on parameters.
        in_tx!(self, |tx, backend| {
            for chunk in states.chunks(INSTANCES_PER_STATEMENT) {
                let rows: Vec<String> = (0..chunk.len())
                    .map(|i| {
                        let n = i * 9;
                        format!(
                            "(${}{{uuid}}, ${}{{uuid}}, ${}, ${}, ${}, ${}{{ts}}, ${}{{ts}}, ${}, \
                             ${})",
                            n + 1,
                            n + 2,
                            n + 3,
                            n + 4,
                            n + 5,
                            n + 6,
                            n + 7,
                            n + 8,
                            n + 9
                        )
                    })
                    .collect();
                let text = format!(
                    "INSERT INTO task_instances \
                     (id, run_id, task_id, map_index, state, ready_at, updated_at, cleanup, \
                     wait_step) VALUES {}",
                    rows.join(", ")
                );
                let text = sql_text(backend, &text);
                let mut insert = crate::query::query(text);
                for (task_id, map_index, state) in chunk {
                    let ready = (*state == TaskInstanceState::Queued).then(|| now_text.clone());
                    let (cleanup, wait_step) = marks(task_id);
                    insert = insert
                        .bind(Uuid::now_v7().to_string())
                        .bind(run_id)
                        .bind(task_id.as_str())
                        .bind(*map_index)
                        .bind(state.to_string())
                        .bind(ready)
                        .bind(&now_text)
                        .bind(cleanup)
                        .bind(wait_step);
                }
                insert.execute(&mut *tx).await?;
            }
        });
        Ok(())
    }

    /// A run with its DAG version and task instances; `None` for an unknown run.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a query fails or stored data doesn't read.
    pub async fn run_tasks(&self, run_id: &RunId) -> Result<Option<RunTasks>, DbError> {
        const RUN: &str = "SELECT r.state, r.cancel_requested_at IS NOT NULL, v.id{text}, \
            p.schedr_version FROM runs r JOIN dag_versions v ON v.id = r.dag_version_id \
            JOIN parse_results p ON p.id = v.parse_result_id WHERE r.id = $1{uuid}";
        const INSTANCES: &str = "SELECT id{text}, task_id, state, try_number, retries_used, \
            {ts<}ready_at{>ts}, cancel_requested_at IS NOT NULL, outcome, map_index, reason, \
            map_sizes{text}, cleanup_result FROM task_instances WHERE run_id = $1{uuid} \
            ORDER BY task_id, map_index";
        let (run, rows): (Option<RunRow>, Vec<InstanceRow>) = on_pool!(self, |pool, backend| {
            let run = crate::query::query_as(sql(backend, RUN))
                .bind(run_id)
                .fetch_optional(&mut *pool)
                .await?;
            let rows = crate::query::query_as(sql(backend, INSTANCES))
                .bind(run_id)
                .fetch_all(&mut *pool)
                .await?;
            (run, rows)
        });
        let Some((state, cancel_requested, version_id, parse_version)) = run else {
            return Ok(None);
        };
        let dag = self.dag_version(&version_id).await?;
        Ok(Some(RunTasks {
            state: from_name("runs.state", state)?,
            cancel_requested,
            dag,
            parse_version,
            instances: rows.into_iter().map(instance).collect::<Result<_, _>>()?,
        }))
    }

    /// Several runs with their task instances, as [`Self::run_tasks`] reads one, in one
    /// statement for all of them (M5.2cB4; M5.2g: the runs joined to their instances, where it
    /// was two): a run not found is left out.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the statement fails or a row can't be read.
    pub async fn runs_tasks(
        &self,
        run_ids: &[&RunId],
    ) -> Result<BTreeMap<RunId, RunTasks>, DbError> {
        // A run with no instances yet comes once, its instance's columns NULL.
        const JOINED: &str = "SELECT r.id{text}, r.state, r.cancel_requested_at IS NOT NULL, \
            v.id{text}, p.schedr_version, t.id{text}, t.task_id, t.state, t.try_number, \
            t.retries_used, {ts<}t.ready_at{>ts}, t.cancel_requested_at IS NOT NULL, t.outcome, \
            t.map_index, t.reason, t.map_sizes{text}, t.cleanup_result FROM runs r \
            JOIN dag_versions v ON v.id = r.dag_version_id \
            JOIN parse_results p ON p.id = v.parse_result_id \
            LEFT JOIN task_instances t ON t.run_id = r.id \
            WHERE r.id IN (SELECT value{uuid} FROM {json_each}($1{json})) \
            ORDER BY r.id, t.task_id, t.map_index";
        let mut found = BTreeMap::new();
        if run_ids.is_empty() {
            return Ok(found);
        }
        let list = crate::query::to_json(&run_ids);
        // Wider than sqlx's tuples go (16): read by position.
        let rows: Vec<(RunsRow, Option<InstanceRow>)> = on_pool!(self, |pool, backend| {
            use sqlx::Row as _;
            let rows = crate::query::query(sql(backend, JOINED))
                .bind(&list)
                .fetch_all(&mut *pool)
                .await?;
            let mut read = Vec::with_capacity(rows.len());
            for row in &rows {
                let run: RunsRow = (
                    row.try_get(0)?,
                    row.try_get(1)?,
                    row.try_get(2)?,
                    row.try_get(3)?,
                    row.try_get(4)?,
                );
                let instance: Option<String> = row.try_get(5)?;
                let instance = match instance {
                    None => None,
                    Some(id) => Some((
                        id,
                        row.try_get(6)?,
                        row.try_get(7)?,
                        row.try_get(8)?,
                        row.try_get(9)?,
                        row.try_get(10)?,
                        row.try_get(11)?,
                        row.try_get(12)?,
                        row.try_get(13)?,
                        row.try_get(14)?,
                        row.try_get(15)?,
                        row.try_get(16)?,
                    )),
                };
                read.push((run, instance));
            }
            read
        });
        let mut runs: Vec<RunsRow> = Vec::new();
        let mut instances: BTreeMap<RunId, Vec<StoredInstance>> = BTreeMap::new();
        for (run, row) in rows {
            if runs.last().is_none_or(|last| last.0 != run.0) {
                runs.push(run.clone());
            }
            let list = instances.entry(run.0).or_default();
            if let Some(row) = row {
                list.push(instance(row)?);
            }
        }
        for (run_id, state, cancel_requested, version_id, parse_version) in runs {
            let dag = self.dag_version(&version_id).await?;
            let instances = instances.remove(&run_id).unwrap_or_default();
            found.insert(
                run_id,
                RunTasks {
                    state: from_name("runs.state", state)?,
                    cancel_requested,
                    dag,
                    parse_version,
                    instances,
                },
            );
        }
        Ok(found)
    }

    /// Records how a cleanup of an instance ended. A failure stays: a later attempt's
    /// cleanup succeeding doesn't undo it (it fails the run, see archive/PROJECT.md, Run result).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn set_cleanup_result(
        &self,
        instance_id: &TaskInstanceId,
        result: CleanupResult,
        now: Timestamp,
    ) -> Result<(), DbError> {
        const SET: &str = "UPDATE task_instances SET cleanup_result = $1, updated_at = $2{ts} \
            WHERE id = $3{uuid} AND (cleanup_result IS NULL \
            OR cleanup_result NOT IN ('failed', 'worker_lost'))";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, SET))
                .bind(result.to_string())
                .bind(db_time(now))
                .bind(instance_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Stores changes to a run's task instances, all or none.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails.
    pub async fn update_instances(
        &self,
        run_id: &RunId,
        updates: &[InstanceUpdate],
        now: Timestamp,
    ) -> Result<(), DbError> {
        self.update_instances_of_runs(&[(run_id, updates)], now)
            .await
    }

    /// Stores changes to several runs' task instances, all or none, as
    /// [`Self::update_instances`] does each run's (M5.2g: a results batch's runs in one
    /// statement, where it was one a run).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails.
    pub async fn update_instances_of_runs(
        &self,
        runs: &[(&RunId, &[InstanceUpdate])],
        now: Timestamp,
    ) -> Result<(), DbError> {
        // Each run's rows a microsecond after the one before, in the order given: what ended in
        // one write keeps that order (`ended_in_order`, a `first_of` decided later; M4B.4).
        let mut rows: Vec<(&RunId, &InstanceUpdate, i32, String)> = Vec::new();
        for &(run_id, updates) in runs {
            for (k, (one, retries)) in merged(updates).into_iter().enumerate() {
                let step = jiff::SignedDuration::from_micros(i64::try_from(k).unwrap_or(i64::MAX));
                rows.push((
                    run_id,
                    one,
                    retries,
                    db_time(now.checked_add(step).unwrap_or(now)),
                ));
            }
        }
        if rows.is_empty() {
            return Ok(());
        }
        // Many rows a statement, joined to a list of values (a finished task in a wide DAG
        // changes many at once, B18); `columnN` names the list's columns on both backends.
        in_tx!(self, |tx, backend| {
            for chunk in rows.chunks(UPDATES_PER_STATEMENT) {
                let values: Vec<String> = (0..chunk.len())
                    .map(|i| {
                        let n = i * 10;
                        format!(
                            "(${}{{uuid}}, ${}, ${}, ${}, ${}{{ts}}, ${}, ${}, ${}, ${}{{json}}, ${}{{ts}})",
                            n + 1,
                            n + 2,
                            n + 3,
                            n + 4,
                            n + 5,
                            n + 6,
                            n + 7,
                            n + 8,
                            n + 9,
                            n + 10
                        )
                    })
                    .collect();
                let text = format!(
                    "UPDATE task_instances AS t SET state = v.column4, ready_at = v.column5, \
                     outcome = v.column6, retries_used = t.retries_used + v.column7, \
                     reason = COALESCE(v.column8, t.reason), \
                     map_sizes = COALESCE(v.column9, t.map_sizes), updated_at = v.column10, \
                     ended_at = CASE WHEN v.column4 IN ('success', 'failed', 'upstream_failed', \
                         'skipped', 'cancelled') THEN v.column10 END \
                     FROM (VALUES {}) AS v \
                     WHERE t.run_id = v.column1 AND t.task_id = v.column2 \
                     AND t.map_index = v.column3",
                    values.join(", ")
                );
                let mut update = crate::query::query(sql_text(backend, &text));
                for (run_id, one, retries, at) in chunk {
                    update = update
                        .bind(*run_id)
                        .bind(one.task_id.as_str())
                        .bind(one.map_index)
                        .bind(one.state.to_string())
                        .bind(one.ready_at.map(db_time))
                        .bind(one.outcome.as_deref())
                        .bind(*retries)
                        .bind(one.reason.as_deref())
                        .bind(one.map_sizes.as_ref().map(to_json))
                        .bind(at);
                }
                update.execute(&mut *tx).await?;
            }
        });
        Ok(())
    }

    /// Makes queued `instances` `unschedulable`, each with its reason: extension tasks no worker
    /// offers (decisions 527 and 529). A worker's registration queues them again.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails.
    pub async fn set_unoffered(
        &self,
        instances: &[(TaskInstanceId, String)],
        now: Timestamp,
    ) -> Result<(), DbError> {
        // One statement per distinct reason and 500 instances, as the waiting reasons (B18;
        // agy's review of M5.3d: one per instance).
        let mut by_reason: std::collections::BTreeMap<&str, Vec<&str>> =
            std::collections::BTreeMap::new();
        for (instance_id, reason) in instances {
            by_reason
                .entry(reason)
                .or_default()
                .push(instance_id.as_str());
        }
        if by_reason.is_empty() {
            return Ok(());
        }
        let now = db_time(now);
        in_tx!(self, |tx, backend| {
            for (reason, instances) in &by_reason {
                for chunk in instances.chunks(UPDATES_PER_STATEMENT) {
                    let ids: Vec<String> = (3..chunk.len() + 3)
                        .map(|n| format!("${n}{{uuid}}"))
                        .collect();
                    let text = format!(
                        "UPDATE task_instances SET state = 'unschedulable', ready_at = NULL, \
                         queued_reason = $1, updated_at = $2{{ts}} \
                         WHERE state = 'queued' AND id IN ({})",
                        ids.join(", ")
                    );
                    let mut update = crate::query::query(sql_text(backend, &text))
                        .bind(*reason)
                        .bind(&now);
                    for id in chunk {
                        update = update.bind(*id);
                    }
                    update.execute(&mut *tx).await?;
                }
            }
        });
        Ok(())
    }

    /// Sets the waiting reasons of queued task instances (`(instance ID, reason)`): one
    /// statement per distinct reason and 500 instances, where it was one
    /// per instance (B18); most waiting tasks share a few reasons.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails.
    pub async fn set_queued_reasons(
        &self,
        reasons: &[(TaskInstanceId, String)],
        now: Timestamp,
    ) -> Result<(), DbError> {
        let mut by_reason: std::collections::BTreeMap<&str, Vec<&str>> =
            std::collections::BTreeMap::new();
        for (instance_id, reason) in reasons {
            by_reason
                .entry(reason)
                .or_default()
                .push(instance_id.as_str());
        }
        let now = db_time(now);
        in_tx!(self, |tx, backend| {
            for (reason, instances) in &by_reason {
                for chunk in instances.chunks(UPDATES_PER_STATEMENT) {
                    let ids: Vec<String> = (3..chunk.len() + 3)
                        .map(|n| format!("${n}{{uuid}}"))
                        .collect();
                    let text = format!(
                        "UPDATE task_instances SET queued_reason = $1, updated_at = $2{{ts}} \
                         WHERE state IN ('queued', 'cleaning_up') AND id IN ({})",
                        ids.join(", ")
                    );
                    let mut update = crate::query::query(sql_text(backend, &text))
                        .bind(*reason)
                        .bind(&now);
                    for id in chunk {
                        update = update.bind(*id);
                    }
                    update.execute(&mut *tx).await?;
                }
            }
        });
        Ok(())
    }

    /// Records a run's result.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn finish_run(
        &self,
        run_id: &RunId,
        state: RunState,
        now: Timestamp,
    ) -> Result<(), DbError> {
        const FINISH: &str = "UPDATE runs SET state = $1, ended_at = $2{ts} WHERE id = $3{uuid}";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, FINISH))
                .bind(state.to_string())
                .bind(db_time(now))
                .bind(run_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Records several runs' results, as [`Self::finish_run`] does each (M5.2g: a results
    /// batch's ended runs in one statement).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails.
    pub async fn finish_runs(
        &self,
        runs: &[(&RunId, RunState)],
        now: Timestamp,
    ) -> Result<(), DbError> {
        if runs.is_empty() {
            return Ok(());
        }
        let now = db_time(now);
        in_tx!(self, |tx, backend| {
            for chunk in runs.chunks(UPDATES_PER_STATEMENT) {
                let values: Vec<String> = (0..chunk.len())
                    .map(|i| format!("(${}{{uuid}}, ${})", 2 + i * 2, 3 + i * 2))
                    .collect();
                let text = format!(
                    "UPDATE runs AS r SET state = v.column2, ended_at = $1{{ts}} \
                     FROM (VALUES {}) AS v WHERE r.id = v.column1",
                    values.join(", ")
                );
                let mut update = crate::query::query(sql_text(backend, &text)).bind(&now);
                for (run_id, state) in chunk {
                    update = update.bind(*run_id).bind(state.to_string());
                }
                update.execute(&mut *tx).await?;
            }
        });
        Ok(())
    }

    /// Marks a run as being cancelled (the first request counts).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn request_cancel(&self, run_id: &RunId, now: Timestamp) -> Result<(), DbError> {
        const CANCEL: &str = "UPDATE runs SET cancel_requested_at = $1{ts} \
            WHERE id = $2{uuid} AND cancel_requested_at IS NULL";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, CANCEL))
                .bind(db_time(now))
                .bind(run_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Marks a running task as being cancelled (the first request counts).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn request_task_cancel(
        &self,
        run_id: &RunId,
        task_id: &TaskId,
        now: Timestamp,
    ) -> Result<(), DbError> {
        const CANCEL: &str = "UPDATE task_instances SET cancel_requested_at = $1{ts} \
            WHERE run_id = $2{uuid} AND task_id = $3 AND cancel_requested_at IS NULL";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, CANCEL))
                .bind(db_time(now))
                .bind(run_id)
                .bind(task_id.as_str())
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// A mapped task's dimensions' sizes in a run, once it expanded.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the stored sizes don't read.
    pub async fn map_sizes(
        &self,
        run_id: &RunId,
        task_id: &TaskId,
    ) -> Result<Option<Vec<usize>>, DbError> {
        const SIZES: &str = "SELECT map_sizes{text} FROM task_instances \
            WHERE run_id = $1{uuid} AND task_id = $2 AND map_index = -1";
        let row: Option<(Option<String>,)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, SIZES))
                .bind(run_id)
                .bind(task_id.as_str())
                .fetch_optional(pool)
                .await?
        });
        row.and_then(|(sizes,)| sizes)
            .map(|s| from_json("task_instances.map_sizes", &s))
            .transpose()
    }

    /// Marks one running task instance as being cancelled (a mapped task's step that failed,
    /// decision 75a), the first request counting.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn request_instance_cancel(
        &self,
        run_id: &RunId,
        task_id: &TaskId,
        map_index: i32,
        now: Timestamp,
    ) -> Result<(), DbError> {
        const CANCEL: &str = "UPDATE task_instances SET cancel_requested_at = $1{ts} \
            WHERE run_id = $2{uuid} AND task_id = $3 AND map_index = $4 \
            AND cancel_requested_at IS NULL";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, CANCEL))
                .bind(db_time(now))
                .bind(run_id)
                .bind(task_id.as_str())
                .bind(map_index)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Queues an `unschedulable` task again (`schedr tasks retry`); whether it was one.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn retry_unschedulable(
        &self,
        run_id: &RunId,
        (task_id, map_index): (&TaskId, Option<i32>),
        now: Timestamp,
    ) -> Result<bool, DbError> {
        const RETRY: &str = "UPDATE task_instances SET state = 'queued', ready_at = $1{ts}, \
            queued_reason = NULL, updated_at = $1{ts} \
            WHERE run_id = $2{uuid} AND task_id = $3 AND state = 'unschedulable' \
            AND ($4 IS NULL OR map_index = $4)";
        let updated = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, RETRY))
                .bind(db_time(now))
                .bind(run_id)
                .bind(task_id.as_str())
                .bind(map_index)
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(updated > 0)
    }

    /// The task instances whose retry delay has passed: (run ID, task ID, `map_index`), oldest
    /// first.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or a stored ID doesn't read.
    pub async fn due_retries(&self, now: Timestamp) -> Result<Vec<(RunId, TaskId, i32)>, DbError> {
        const DUE: &str = concat!(
            "SELECT run_id{text}, task_id, map_index ",
            due_retries_from!(),
            " ORDER BY ready_at, id"
        );
        if self
            .skipped_at(crate::probe::Check::DueRetries, now)
            .await?
        {
            return Ok(Vec::new());
        }
        let rows: Vec<(String, String, i32)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, DUE))
                .bind(db_time(now))
                .fetch_all(pool)
                .await?
        });
        rows.into_iter()
            .map(|(run_id, task_id, map_index)| {
                Ok((RunId::new(run_id), task_id_of(task_id)?, map_index))
            })
            .collect()
    }

    /// Stores a task instance's output (stored JSON) with its outcome.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn store_output(
        &self,
        instance_id: &TaskInstanceId,
        outcome: &str,
        value: &serde_json::Value,
    ) -> Result<(), DbError> {
        const OUTPUT: &str = "INSERT INTO outputs (task_instance_id, outcome, value, size_bytes) \
            VALUES ($1{uuid}, $2, $3{json}, $4) ON CONFLICT (task_instance_id) DO UPDATE \
            SET outcome = excluded.outcome, value = excluded.value, size_bytes = excluded.size_bytes";
        let text = to_json(value);
        let size = i64::try_from(text.len()).unwrap_or(i64::MAX);
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, OUTPUT))
                .bind(instance_id)
                .bind(outcome)
                .bind(&text)
                .bind(size)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Stores several instances' outputs, as [`Self::store_output`] does each, in statements of
    /// up to `UPDATES_PER_STATEMENT` rows (M4B.4, B184). An instance named twice keeps the
    /// later.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails.
    pub async fn store_outputs(
        &self,
        outputs: &[(&TaskInstanceId, &str, &serde_json::Value)],
    ) -> Result<(), DbError> {
        // One row per instance: a statement may not change a row twice (Postgres refuses).
        let mut rows: Vec<(&str, &str, String)> = Vec::with_capacity(outputs.len());
        for (instance_id, outcome, value) in outputs {
            rows.retain(|(id, _, _)| *id != instance_id.as_str());
            rows.push((instance_id.as_str(), outcome, to_json(value)));
        }
        in_tx!(self, |tx, backend| {
            for chunk in rows.chunks(UPDATES_PER_STATEMENT) {
                let values: Vec<String> = (0..chunk.len())
                    .map(|i| {
                        let n = i * 4;
                        format!(
                            "(${}{{uuid}}, ${}, ${}{{json}}, ${})",
                            n + 1,
                            n + 2,
                            n + 3,
                            n + 4
                        )
                    })
                    .collect();
                let text = format!(
                    "INSERT INTO outputs (task_instance_id, outcome, value, size_bytes) VALUES {} \
                     ON CONFLICT (task_instance_id) DO UPDATE SET outcome = excluded.outcome, \
                     value = excluded.value, size_bytes = excluded.size_bytes",
                    values.join(", ")
                );
                let mut insert = crate::query::query(sql_text(backend, &text));
                for (instance_id, outcome, text) in chunk {
                    insert = insert
                        .bind(*instance_id)
                        .bind(*outcome)
                        .bind(text)
                        .bind(i64::try_from(text.len()).unwrap_or(i64::MAX));
                }
                insert.execute(&mut *tx).await?;
            }
        });
        Ok(())
    }

    /// Stores the output of a task that isn't mapped, by its ID in the run (a task the master
    /// ended itself: no attempt knows its instance).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn store_task_output(
        &self,
        run_id: &RunId,
        task_id: &TaskId,
        outcome: &str,
        value: &serde_json::Value,
    ) -> Result<(), DbError> {
        const OUTPUT: &str = "INSERT INTO outputs (task_instance_id, outcome, value, size_bytes) \
            SELECT id, $3, $4{json}, $5 FROM task_instances \
            WHERE run_id = $1{uuid} AND task_id = $2 AND map_index = -1 \
            ON CONFLICT (task_instance_id) DO UPDATE \
            SET outcome = excluded.outcome, value = excluded.value, size_bytes = excluded.size_bytes";
        let text = to_json(value);
        let size = i64::try_from(text.len()).unwrap_or(i64::MAX);
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, OUTPUT))
                .bind(run_id)
                .bind(task_id.as_str())
                .bind(outcome)
                .bind(&text)
                .bind(size)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// A task instance's output and outcome, if stored.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the stored value doesn't read.
    pub async fn output(
        &self,
        instance_id: &TaskInstanceId,
    ) -> Result<Option<(String, serde_json::Value)>, DbError> {
        const OUTPUT: &str =
            "SELECT outcome, value{text} FROM outputs WHERE task_instance_id = $1{uuid}";
        let row: Option<(String, String)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, OUTPUT))
                .bind(instance_id)
                .fetch_optional(pool)
                .await?
        });
        row.map(|(outcome, value)| Ok((outcome, from_json("outputs.value", &value)?)))
            .transpose()
    }
}

fn task_id_of(text: String) -> Result<TaskId, DbError> {
    TaskId::new(text).map_err(|e| DbError::InvalidData {
        what: "task_instances.task_id",
        reason: e.to_string(),
    })
}

fn instance(row: InstanceRow) -> Result<StoredInstance, DbError> {
    let (
        id,
        task_id,
        state,
        try_number,
        retries_used,
        ready_at,
        cancel_requested,
        outcome,
        map_index,
        reason,
        map_sizes,
        cleanup_result,
    ) = row;
    Ok(StoredInstance {
        id: id.into(),
        task_id: task_id_of(task_id)?,
        map_index,
        state: from_name("task_instances.state", state)?,
        try_number: u32::try_from(try_number).unwrap_or(0),
        retries_used: u32::try_from(retries_used).unwrap_or(0),
        ready_at: ready_at
            .map(|t| parse_time("task_instances.ready_at", &t))
            .transpose()?,
        cancel_requested,
        outcome,
        reason,
        map_sizes: map_sizes
            .map(|s| from_json("task_instances.map_sizes", &s))
            .transpose()?,
        cleanup_result: cleanup_result
            .map(|name| from_name("task_instances.cleanup_result", name))
            .transpose()?,
    })
}
