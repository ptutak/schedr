//! What ended attempts left: outputs, upstream outcomes and instance results.

use super::{
    BTreeMap, BTreeSet, Database, DbError, TaskId, TaskInstanceState, from_json, from_name,
    on_pool, sql, sql_text, task_id_of,
};
use schedr_model::RunId;

/// The most tasks one query reads the outputs of.
pub(super) const OUTPUTS_PER_QUERY: usize = 500;

/// Upstream tasks' outcomes and outputs over many runs ([`Database::upstream_of_runs`]), by
/// run and task.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct UpstreamReads {
    /// Of those that succeeded (`Some`, their outcome) or were skipped (`None`).
    pub outcomes: BTreeMap<(RunId, TaskId), Option<String>>,
    /// Their stored outputs.
    pub outputs: BTreeMap<(RunId, TaskId), serde_json::Value>,
}

/// One instance of a mapped task, as its downstream tasks see it.
#[derive(Debug, Clone, PartialEq)]
pub struct InstanceResult {
    /// Its place, from 0.
    pub map_index: i32,
    /// Its state.
    pub state: TaskInstanceState,
    /// Its outcome, once it succeeded.
    pub outcome: Option<String>,
    /// Its output (stored JSON), once it succeeded.
    pub output: Option<serde_json::Value>,
}

impl Database {
    /// The outputs stored for a run's tasks, by task ID (what downstream tasks get as inputs).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn run_outputs(
        &self,
        run_id: &RunId,
    ) -> Result<BTreeMap<TaskId, serde_json::Value>, DbError> {
        const OUTPUTS: &str = "SELECT t.task_id, o.value{text} FROM outputs o \
            JOIN task_instances t ON t.id = o.task_instance_id \
            WHERE t.run_id = $1{uuid} AND t.map_index = -1";
        let rows: Vec<(String, String)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, OUTPUTS))
                .bind(run_id)
                .fetch_all(pool)
                .await?
        });
        rows.into_iter()
            .map(|(task_id, value)| Ok((task_id_of(task_id)?, from_json("outputs.value", &value)?)))
            .collect()
    }

    /// What `tasks` of a run ended with, for a task that uses them: by task ID, the outcome
    /// of one that succeeded, `None` for one that was skipped (each of its edges counts as
    /// not taken). Tasks in any other state are left out.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn upstream_outcomes(
        &self,
        run_id: &RunId,
        tasks: &[&TaskId],
    ) -> Result<BTreeMap<TaskId, Option<String>>, DbError> {
        let mut outcomes = BTreeMap::new();
        for chunk in tasks.chunks(OUTPUTS_PER_QUERY) {
            let wanted: Vec<String> = (2..chunk.len() + 2).map(|n| format!("${n}")).collect();
            let text = format!(
                "SELECT task_id, state, outcome FROM task_instances \
                 WHERE run_id = $1{{uuid}} AND state IN ('success', 'skipped') \
                 AND map_index = -1 AND task_id IN ({})",
                wanted.join(", ")
            );
            let rows: Vec<(String, String, Option<String>)> = on_pool!(self, |pool, backend| {
                let mut query = crate::query::query_as(sql_text(backend, &text)).bind(run_id);
                for task in chunk {
                    query = query.bind(task.as_str());
                }
                query.fetch_all(pool).await?
            });
            for (task_id, state, outcome) in rows {
                let outcome = (state == schedr_model::TaskInstanceState::Success.as_str())
                    .then(|| outcome.unwrap_or_else(|| schedr_model::DEFAULT_OUTCOME.to_owned()));
                outcomes.insert(task_id_of(task_id)?, outcome);
            }
        }
        Ok(outcomes)
    }

    /// What the `wanted` upstream tasks (each a run and a task of it) ended with and stored,
    /// in one statement for an assign round's batch (M5.2a): by run and task, the outcome as
    /// [`Self::upstream_outcomes`] gives it (asked but not succeeded or skipped: absent) and
    /// the output as [`Self::outputs_of`] does (none stored: absent). Read over every run and
    /// task named; the pairs not asked are dropped.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn upstream_of_runs(
        &self,
        wanted: &BTreeSet<(RunId, TaskId)>,
    ) -> Result<UpstreamReads, DbError> {
        type Row = (String, String, String, Option<String>, Option<String>);
        const READ: &str = "SELECT t.run_id{text}, t.task_id, t.state, t.outcome, o.value{text} \
            FROM task_instances t LEFT JOIN outputs o ON o.task_instance_id = t.id \
            WHERE t.map_index = -1 \
            AND t.run_id IN (SELECT value{uuid} FROM {json_each}($1{json})) \
            AND t.task_id IN (SELECT value FROM {json_each}($2{json})) \
            AND t.run_id{text} || ' ' || t.task_id IN (SELECT value FROM {json_each}($3{json}))";
        let mut reads = UpstreamReads::default();
        if wanted.is_empty() {
            return Ok(reads);
        }
        let runs: BTreeSet<&str> = wanted.iter().map(|(run, _)| run.as_str()).collect();
        let tasks: BTreeSet<&str> = wanted.iter().map(|(_, task)| task.as_str()).collect();
        let runs = serde_json::to_string(&runs).unwrap_or_else(|_| "[]".to_owned());
        let tasks = serde_json::to_string(&tasks).unwrap_or_else(|_| "[]".to_owned());
        // The pairs themselves, so no output is read for a run and a task asked for apart
        // (Codex's review: 50 pairs read 2,500 outputs). A task ID has no space.
        let pairs: Vec<String> = wanted
            .iter()
            .map(|(run, task)| format!("{run} {task}"))
            .collect();
        let pairs = serde_json::to_string(&pairs).unwrap_or_else(|_| "[]".to_owned());
        let rows: Vec<Row> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, READ))
                .bind(&runs)
                .bind(&tasks)
                .bind(&pairs)
                .fetch_all(pool)
                .await?
        });
        for (run_id, task_id, state, outcome, value) in rows {
            let key = (RunId::new(run_id), task_id_of(task_id)?);
            if !wanted.contains(&key) {
                continue;
            }
            match schedr_model::TaskInstanceState::named(&state) {
                Some(schedr_model::TaskInstanceState::Success) => {
                    let outcome =
                        outcome.unwrap_or_else(|| schedr_model::DEFAULT_OUTCOME.to_owned());
                    reads.outcomes.insert(key.clone(), Some(outcome));
                }
                Some(schedr_model::TaskInstanceState::Skipped) => {
                    reads.outcomes.insert(key.clone(), None);
                }
                _ => {}
            }
            if let Some(value) = value {
                reads
                    .outputs
                    .insert(key, from_json("outputs.value", &value)?);
            }
        }
        Ok(reads)
    }

    /// The outputs stored for `tasks` of a run, by task ID: what one task gets as inputs,
    /// without reading every other task's (a wide DAG's assignment read the whole run's, B18).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn outputs_of(
        &self,
        run_id: &RunId,
        tasks: &[&TaskId],
    ) -> Result<BTreeMap<TaskId, serde_json::Value>, DbError> {
        let mut outputs = BTreeMap::new();
        for chunk in tasks.chunks(OUTPUTS_PER_QUERY) {
            let wanted: Vec<String> = (2..chunk.len() + 2).map(|n| format!("${n}")).collect();
            let text = format!(
                "SELECT t.task_id, o.value{{text}} FROM outputs o \
                 JOIN task_instances t ON t.id = o.task_instance_id \
                 WHERE t.run_id = $1{{uuid}} AND t.map_index = -1 AND t.task_id IN ({})",
                wanted.join(", ")
            );
            let rows: Vec<(String, String)> = on_pool!(self, |pool, backend| {
                let mut query = crate::query::query_as(sql_text(backend, &text)).bind(run_id);
                for task in chunk {
                    query = query.bind(task.as_str());
                }
                query.fetch_all(pool).await?
            });
            for (task_id, value) in rows {
                outputs.insert(task_id_of(task_id)?, from_json("outputs.value", &value)?);
            }
        }
        Ok(outputs)
    }

    /// `tasks` of a run whose success is stored, in the order they ended (`ended_at`: each row
    /// of one write a microsecond apart, in its order; a later cleanup result moves only
    /// `updated_at`). Those succeeding now aren't among them yet: they ended last.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or a stored ID doesn't read.
    pub async fn ended_in_order(
        &self,
        run_id: &RunId,
        tasks: &[&TaskId],
    ) -> Result<Vec<TaskId>, DbError> {
        let mut ended: Vec<TaskId> = Vec::new();
        // Small: the tasks one `first_of` chooses from. One query, ordered by the database (a
        // time as text would follow Postgres's `DateStyle`).
        let wanted: Vec<String> = (2..tasks.len() + 2).map(|n| format!("${n}")).collect();
        let text = format!(
            "SELECT task_id FROM task_instances \
             WHERE run_id = $1{{uuid}} AND map_index = -1 AND state = 'success' \
             AND task_id IN ({}) ORDER BY ended_at, task_id",
            wanted.join(", ")
        );
        if tasks.is_empty() {
            return Ok(ended);
        }
        let rows: Vec<(String,)> = on_pool!(self, |pool, backend| {
            let mut query = crate::query::query_as(sql_text(backend, &text)).bind(run_id);
            for task in tasks {
                query = query.bind(task.as_str());
            }
            query.fetch_all(pool).await?
        });
        for (task_id,) in rows {
            ended.push(task_id_of(task_id)?);
        }
        Ok(ended)
    }

    /// A mapped task's instances in a run, in `map_index` order: each one's state, and its
    /// outcome and output once it succeeded (what a mapped task's whole output and its lanes
    /// are made of, decisions 70 and 77).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn instance_results(
        &self,
        run_id: &RunId,
        task: &TaskId,
    ) -> Result<Vec<InstanceResult>, DbError> {
        const RESULTS: &str = "SELECT t.map_index, t.state, t.outcome, o.value{text} \
            FROM task_instances t LEFT JOIN outputs o ON o.task_instance_id = t.id \
            WHERE t.run_id = $1{uuid} AND t.task_id = $2 AND t.map_index >= 0 \
            ORDER BY t.map_index";
        let rows: Vec<(i32, String, Option<String>, Option<String>)> =
            on_pool!(self, |pool, backend| {
                crate::query::query_as(sql(backend, RESULTS))
                    .bind(run_id)
                    .bind(task.as_str())
                    .fetch_all(pool)
                    .await?
            });
        rows.into_iter()
            .map(|(map_index, state, outcome, value)| {
                Ok(InstanceResult {
                    map_index,
                    state: from_name("task_instances.state", state)?,
                    outcome,
                    output: value.map(|v| from_json("outputs.value", &v)).transpose()?,
                })
            })
            .collect()
    }

    /// One instance of a mapped task in a run: its state, and its outcome and output once it
    /// succeeded (what a lane gives its downstream instance).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn instance_result(
        &self,
        run_id: &RunId,
        task: &TaskId,
        map_index: i32,
    ) -> Result<Option<InstanceResult>, DbError> {
        const RESULT: &str = "SELECT t.state, t.outcome, o.value{text} \
            FROM task_instances t LEFT JOIN outputs o ON o.task_instance_id = t.id \
            WHERE t.run_id = $1{uuid} AND t.task_id = $2 AND t.map_index = $3";
        let row: Option<(String, Option<String>, Option<String>)> =
            on_pool!(self, |pool, backend| {
                crate::query::query_as(sql(backend, RESULT))
                    .bind(run_id)
                    .bind(task.as_str())
                    .bind(map_index)
                    .fetch_optional(pool)
                    .await?
            });
        row.map(|(state, outcome, value)| {
            Ok(InstanceResult {
                map_index,
                state: from_name("task_instances.state", state)?,
                outcome,
                output: value.map(|v| from_json("outputs.value", &v)).transpose()?,
            })
        })
        .transpose()
    }
}
