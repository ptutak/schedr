//! What the webserver reads: runs, their task instances and attempts, as shown to people.
//!
//! The webserver reads the database directly (with a read-only role in production) and never
//! writes scheduling state; actions are command rows (see archive/PROJECT.md, Web UI and CLI).

use schedr_model::AttemptId;
use schedr_model::{
    AttemptStatus, CleanupResult, DagId, RunId, RunKind, RunState, TaskId, TaskInstanceState,
    WorkerId,
};
use std::collections::BTreeMap;

use jiff::Timestamp;

use crate::database::{Database, DbError};
use crate::query::{
    db_time, from_json, from_name, on_pool, optional_time, parse_time, sql, to_json,
};

#[cfg(test)]
mod tests;

/// How many runs, tasks and workers are in each state (the master's gauges).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StateCounts {
    /// Runs by state and kind: `(state, kind, count)`.
    pub runs: Vec<(String, String, i64)>,
    /// Task instances of unfinished runs, by state.
    pub tasks: Vec<(String, i64)>,
    /// Workers in the registry, by state.
    pub workers: Vec<(String, i64)>,
}

/// The most runs one list returns.
pub const MAX_RUNS: u32 = 500;

/// A run, as listed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunRecord {
    /// Its ID.
    pub id: RunId,
    /// The DAG.
    pub dag_id: DagId,
    /// Who or what created it.
    pub kind: RunKind,
    /// Where it stands.
    pub state: RunState,
    /// The moment it is for.
    pub planned_for: Timestamp,
    /// The start of its window.
    pub since: Timestamp,
    /// When it was created.
    pub triggered_at: Timestamp,
    /// `scheduler`, a user name, the parent run, or `trigger`.
    pub triggered_by: String,
    /// When it started running.
    pub started_at: Option<Timestamp>,
    /// When it finished.
    pub ended_at: Option<Timestamp>,
    /// Why it turned a yellow success after its end (decision 309): `late_cleanup_failed`.
    pub late_failure: Option<String>,
    /// The run whose `TriggerDagOperator` started it (a `chained` run), or whose success started
    /// it (a `RunOf` trigger's).
    pub parent_run_id: Option<RunId>,
    /// Its backfill and its place in it (a `backfill` run).
    pub backfill: Option<BackfillPlace>,
}

/// A backfill run's backfill, and its place among the backfill's runs, oldest first
/// (`backfill 3/31`, decision 403).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillPlace {
    /// The backfill's ID.
    pub id: String,
    /// Its place, from 1.
    pub index: u32,
    /// How many runs the backfill has.
    pub total: u32,
}

/// A task instance, as shown.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceRecord {
    /// The task.
    pub task_id: TaskId,
    /// Its place among a mapped task's instances; -1 for an unmapped task, and for a mapped
    /// task as a whole.
    pub map_index: i32,
    /// Why it ended without an attempt (a mapped task that couldn't expand).
    pub reason: Option<String>,
    /// Its state.
    pub state: TaskInstanceState,
    /// Its outcome, on success.
    pub outcome: Option<String>,
    /// Attempts made.
    pub try_number: u32,
    /// Why it is waiting or unschedulable.
    pub queued_reason: Option<String>,
    /// How its cleanups ended: the last, unless one failed; `None` for a task without one, or
    /// before its first cleanup ends.
    pub cleanup_result: Option<CleanupResult>,
    /// When it last changed.
    pub updated_at: Timestamp,
}

/// An attempt's cleanup, as shown.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CleanupRecord {
    /// How it ended; `None` while it hasn't (or for a task without one).
    pub result: Option<CleanupResult>,
    /// The tries it made.
    pub tries: Option<u32>,
    /// How long its tries ran, measured by the worker.
    pub duration_ms: Option<u64>,
    /// The error kind of its last failed try.
    pub error_kind: Option<String>,
    /// The structured error summary of its last failed try (JSON text).
    pub error_summary: Option<String>,
    /// How many times it moved to another worker (`cleanup_anywhere`).
    pub moves: u32,
    /// Its current holder (decision 535): 0 the task's own run; a moved cleanup's worker keeps
    /// its log under its hold's ID.
    pub holder: u32,
    /// The handles the attempt registered, each as JSON text (masked), in order.
    pub handles: Vec<String>,
}

impl CleanupRecord {
    /// Whether there is anything to show: a task without a cleanup has nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// An attempt, as shown.
#[derive(Debug, Clone, PartialEq)]
pub struct AttemptRecord {
    /// Its ID.
    pub id: AttemptId,
    /// Its try number.
    pub try_number: u32,
    /// The worker it ran on.
    pub worker_id: Option<WorkerId>,
    /// How it ended; `None` while it runs.
    pub status: Option<AttemptStatus>,
    /// The process's exit code.
    pub exit_code: Option<i32>,
    /// The error kind schedr recognised.
    pub error_kind: Option<String>,
    /// The structured error summary (JSON text).
    pub error_summary: Option<String>,
    /// When it was assigned.
    pub assigned_at: Timestamp,
    /// When the worker started it.
    pub started_at: Option<Timestamp>,
    /// When it ended.
    pub ended_at: Option<Timestamp>,
    /// How long it ran, measured by the worker (see [`crate::attempts::AttemptEnd`]).
    pub duration_ms: Option<u64>,
    /// The peak memory of its process group, sampled by the worker's watchdog.
    pub peak_memory_bytes: Option<u64>,
    /// How the worker started its process (`spawn` or `fork`); `None` until it started.
    pub start_method: Option<String>,
    /// What its process used (its parent's view at its exit), if the worker read it.
    pub usage: Option<schedr_model::runner::ProcessUsage>,
    /// Whether its process dumped core.
    pub core_dumped: bool,
    /// Its cleanup (empty for a task without one).
    pub cleanup: CleanupRecord,
    /// The run a `TriggerDagOperator`'s attempt started (no worker runs it).
    pub chained_run_id: Option<RunId>,
    /// The statuses it reported, oldest first (decision 513).
    pub statuses: Vec<crate::reports::AttemptStatus>,
    /// The links it reported.
    pub links: Vec<crate::reports::AttemptLink>,
}

type RunRow = (
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    i64,
    i64,
);

type InstanceRow = (
    String,
    String,
    Option<String>,
    i32,
    Option<String>,
    String,
    i32,
    Option<String>,
    Option<String>,
);

type CleanupRow = (
    String,
    Option<String>,
    Option<i32>,
    Option<i64>,
    Option<String>,
    Option<String>,
    i32,
    i32,
);

type AttemptRow = (
    String,
    i32,
    Option<String>,
    Option<String>,
    Option<i32>,
    Option<String>,
    Option<String>,
    String,
    Option<String>,
    Option<String>,
    Option<i64>,
    Option<i64>,
    Option<String>,
    Option<String>,
    bool,
    Option<String>,
);

const RUN_COLUMNS_ONE: &str = "SELECT id{text}, dag_id, kind, state, {ts<}planned_for{>ts}, \
    {ts<}since{>ts}, {ts<}triggered_at{>ts}, triggered_by, {ts<}started_at{>ts}, \
    {ts<}ended_at{>ts}, late_failure, parent_run_id{text}, backfill_id{text}, \
    (SELECT COUNT(*) FROM runs b WHERE b.backfill_id = runs.backfill_id \
     AND (b.planned_for < runs.planned_for OR (b.planned_for = runs.planned_for AND b.id <= runs.id))), \
    (SELECT COUNT(*) FROM runs b WHERE b.backfill_id = runs.backfill_id) FROM runs WHERE id = $1{uuid}";

const RUN_COLUMNS_OF_DAG: &str = "SELECT id{text}, dag_id, kind, state, {ts<}planned_for{>ts}, \
    {ts<}since{>ts}, {ts<}triggered_at{>ts}, triggered_by, {ts<}started_at{>ts}, \
    {ts<}ended_at{>ts}, late_failure, parent_run_id{text}, backfill_id{text}, \
    (SELECT COUNT(*) FROM runs b WHERE b.backfill_id = runs.backfill_id \
     AND (b.planned_for < runs.planned_for OR (b.planned_for = runs.planned_for AND b.id <= runs.id))), \
    (SELECT COUNT(*) FROM runs b WHERE b.backfill_id = runs.backfill_id) FROM runs \
    WHERE runs.id IN (SELECT id FROM runs WHERE dag_id = $1 AND ($2{ts} IS NULL OR planned_for = $2{ts}) \
    ORDER BY planned_for DESC, triggered_at DESC, id DESC LIMIT $3 OFFSET $4) \
    ORDER BY planned_for DESC, triggered_at DESC, runs.id DESC";

/// How many of a DAG's runs [`RUN_COLUMNS_OF_DAG`] would list from `$4` on, at most `$3`
/// (M5.2j's look-ahead). The page's runs are chosen first there, then counted in their
/// backfills: counted in the one statement, every run an `OFFSET` passed was counted too
/// (page 1,000 over 250,000 runs: 2.1 s against 30 ms, measured for M5.2j).
const RUNS_OF_DAG_AHEAD: &str = "SELECT COUNT(*) FROM (SELECT id FROM runs WHERE dag_id = $1 \
    AND ($2{ts} IS NULL OR planned_for = $2{ts}) \
    ORDER BY planned_for DESC, triggered_at DESC, id DESC LIMIT $3 OFFSET $4) chosen";

/// The IDs of the runs chosen, newest triggered first (`$order` `DESC`, `$cmp` `<`: before the
/// cursor) or oldest first (`ASC`, `>`: after it), filtered by `$dag` (an SQL condition on
/// `dag_id`), the state and the cursor (`$3` its moment, `$5` its run; no cursor is the far end
/// of time), from the `$offset`th on (M5.2j's pages), at most `$4`. The cursor is one row
/// comparison, a range of `runs_by_trigger`: as `$3 IS NULL OR triggered_at < $3 OR ...` it was
/// filtered from the far end (a cursor near the oldest of 250,000 runs: 512 ms, measured for
/// M5.2j).
macro_rules! runs_chosen {
    ($dag:expr, $offset:literal, $cmp:literal, $order:literal) => {
        concat!(
            "SELECT id FROM runs WHERE ",
            $dag,
            " AND ($2 IS NULL OR state = $2) AND (triggered_at, id) ",
            $cmp,
            " ($3{ts}, $5{uuid}) ORDER BY triggered_at ",
            $order,
            ", id ",
            $order,
            " LIMIT $4 OFFSET ",
            $offset
        )
    };
}

/// The runs listed in [`runs_chosen`]'s order, as it chooses them. The page's runs are chosen
/// first, then each one's place in its backfill counted: counted before the `LIMIT`, every
/// matching run of a large backfill was counted (quadratic; Codex's review of D500: 4.3 s over
/// 4,000 runs of one backfill).
macro_rules! runs_listed {
    ($dag:expr, $offset:literal, $cmp:literal, $order:literal) => {
        concat!(
            "SELECT id{text}, dag_id, kind, state, {ts<}planned_for{>ts}, \
    {ts<}since{>ts}, {ts<}triggered_at{>ts}, triggered_by, {ts<}started_at{>ts}, \
    {ts<}ended_at{>ts}, late_failure, parent_run_id{text}, backfill_id{text}, \
    (SELECT COUNT(*) FROM runs b WHERE b.backfill_id = runs.backfill_id \
     AND (b.planned_for < runs.planned_for OR (b.planned_for = runs.planned_for AND b.id <= runs.id))), \
    (SELECT COUNT(*) FROM runs b WHERE b.backfill_id = runs.backfill_id) FROM runs \
    WHERE runs.id IN (",
            runs_chosen!($dag, $offset, $cmp, $order),
            ") ORDER BY triggered_at ",
            $order,
            ", runs.id ",
            $order
        )
    };
}

/// How many runs [`runs_chosen`] chooses (M5.2j's look-ahead: at most `$4`, never all).
macro_rules! runs_counted {
    ($dag:expr, $offset:literal, $cmp:literal, $order:literal) => {
        concat!(
            "SELECT COUNT(*) FROM (",
            runs_chosen!($dag, $offset, $cmp, $order),
            ") chosen"
        )
    };
}

/// Every DAG's runs, or `$1`'s.
macro_rules! any_dag {
    () => {
        "($1 IS NULL OR dag_id = $1)"
    };
}

/// The runs of the DAGs in `$6` ([`DAGS_HOLDING`]'s answer), by `runs_by_dag_trigger`; on
/// SQLite a JSON list. The DAGs are read first: in one statement Postgres planned the subquery
/// as a join and walked every run by trigger time even when no DAG matched (Codex's review of
/// D500: 96 ms over 250,000 runs; none matched now asks nothing).
macro_rules! of_dags_sqlite {
    () => {
        "($1 IS NULL OR dag_id = $1) AND dag_id IN (SELECT value FROM json_each($6))"
    };
}

/// As [`of_dags_sqlite`], `$6` the IDs joined by commas (no DAG ID holds one): an array the
/// planner sees, not a JSON list it can't count (measured with `runs_by_dag_trigger`, 250,000
/// runs: no match 0.16 ms against 144 ms, a rare DAG 0.4 ms against 57 ms).
macro_rules! of_dags_postgres {
    () => {
        "($1 IS NULL OR dag_id = $1) AND dag_id = ANY(string_to_array($6{text}, ','))"
    };
}

/// The DAG IDs holding a part (`$1`, a [`contains_pattern`]), from `dags`: every DAG ID a run
/// has, removed ones too.
const DAGS_HOLDING: &str = "SELECT dag_id FROM dags WHERE LOWER(dag_id) LIKE $1 ESCAPE '\\'";

/// The statements of [`Database::runs`] (`LISTED`) and [`Database::runs_ahead`] (`COUNTED`):
/// newest first then oldest first, each for any DAG, DAGs by name on SQLite, on Postgres.
const LISTED: [[&str; 3]; 2] = [
    [
        runs_listed!(any_dag!(), "$6", "<", "DESC"),
        runs_listed!(of_dags_sqlite!(), "$7", "<", "DESC"),
        runs_listed!(of_dags_postgres!(), "$7", "<", "DESC"),
    ],
    [
        runs_listed!(any_dag!(), "$6", ">", "ASC"),
        runs_listed!(of_dags_sqlite!(), "$7", ">", "ASC"),
        runs_listed!(of_dags_postgres!(), "$7", ">", "ASC"),
    ],
];
const COUNTED: [[&str; 3]; 2] = [
    [
        runs_counted!(any_dag!(), "$6", "<", "DESC"),
        runs_counted!(of_dags_sqlite!(), "$7", "<", "DESC"),
        runs_counted!(of_dags_postgres!(), "$7", "<", "DESC"),
    ],
    [
        runs_counted!(any_dag!(), "$6", ">", "ASC"),
        runs_counted!(of_dags_sqlite!(), "$7", ">", "ASC"),
        runs_counted!(of_dags_postgres!(), "$7", ">", "ASC"),
    ],
];

/// The statement of `table` for `filter`'s order, its DAGs by name or not, on `postgres`.
fn runs_statement(
    table: &'static [[&'static str; 3]; 2],
    filter: &RunFilter,
    by_name: bool,
    postgres: bool,
) -> &'static str {
    let kind = match (by_name, postgres) {
        (false, _) => 0,
        (true, false) => 1,
        (true, true) => 2,
    };
    table[usize::from(filter.ascending)][kind]
}

/// The DAG IDs as [`RUNS_OF_DAGS_POSTGRES`] (joined by commas) or [`RUNS_OF_DAGS_SQLITE`] (a
/// JSON list) bind them.
fn dag_list(dags: &[String], postgres: bool) -> String {
    if postgres {
        dags.join(",")
    } else {
        to_json(&dags)
    }
}

/// A `LIKE` pattern matching any text holding `part`, in any case: lower-cased, its `%`, `_`
/// and `\` escaped (with `ESCAPE '\'`).
fn contains_pattern(part: &str) -> String {
    let mut pattern = String::from("%");
    for c in part.to_lowercase().chars() {
        if matches!(c, '%' | '_' | '\\') {
            pattern.push('\\');
        }
        pattern.push(c);
    }
    pattern.push('%');
    pattern
}

/// Which runs [`Database::runs`] lists.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunFilter {
    /// Only this DAG's.
    pub dag_id: Option<DagId>,
    /// Only the DAGs whose ID holds this, in any case (the Runs page's DAG field).
    pub dag_contains: Option<String>,
    /// Only runs in this state.
    pub state: Option<RunState>,
    /// Only runs listed after this point: triggered before this moment, or at it with a
    /// lower ID than `before_run` (the next page: the last run shown's `triggered_at` and ID;
    /// a scheduler round triggers its runs at the same moment).
    pub before: Option<Timestamp>,
    /// The last run shown, with `before` (ignored without it).
    pub before_run: Option<RunId>,
    /// At most this many (capped at [`MAX_RUNS`]).
    pub limit: u32,
    /// Past this many first (a numbered page's runs, M5.2j); 0 for the first.
    pub offset: u64,
    /// Oldest triggered first, from `after` (the All view's Previous and Oldest, M5.2j);
    /// `before` and `before_run` are then not read.
    pub ascending: bool,
    /// With `ascending`: only runs listed after this point, triggered after this moment or at
    /// it with a greater ID than `after_run`.
    pub after: Option<Timestamp>,
    /// The run at `after` (ignored without it).
    pub after_run: Option<RunId>,
}

impl RunFilter {
    /// The cursor the order reads, as [`runs_chosen`] binds it: `before` newest first, `after`
    /// oldest first; its run, else the one past every ID at that moment (all of the moment's
    /// runs are past the cursor); no cursor, the far end of time.
    fn cursor(&self) -> (String, &str) {
        const LOWEST: &str = "00000000-0000-0000-0000-000000000000";
        const HIGHEST: &str = "ffffffff-ffff-ffff-ffff-ffffffffffff";
        // Both databases read these (Postgres not jiff's year -9999), in `db_time`'s form.
        const FIRST: &str = "0001-01-01T00:00:00.000000Z";
        const LAST: &str = "9999-12-31T23:59:59.999999Z";
        let (at, run, end, edge) = if self.ascending {
            (
                self.after,
                self.after_run.as_ref().map(RunId::as_str),
                FIRST,
                HIGHEST,
            )
        } else {
            (
                self.before,
                self.before_run.as_ref().map(RunId::as_str),
                LAST,
                LOWEST,
            )
        };
        match at {
            Some(at) => (db_time(at), run.unwrap_or(edge)),
            None => (end.to_owned(), edge),
        }
    }
}

impl Database {
    /// Runs of every DAG (or one), newest triggered first (or oldest, `filter.ascending`),
    /// filtered by `filter`.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn runs(&self, filter: &RunFilter) -> Result<Vec<RunRecord>, DbError> {
        let Some(dags) = self.dags_holding(filter).await? else {
            return Ok(Vec::new());
        };
        let offset = i64::try_from(filter.offset).unwrap_or(i64::MAX);
        let rows: Vec<RunRow> = on_pool!(self, |pool, backend| {
            let postgres = matches!(backend, crate::backend::Backend::Postgres);
            let query = crate::query::query_as(sql(
                backend,
                runs_statement(&LISTED, filter, dags.is_some(), postgres),
            ))
            .bind(filter.dag_id.as_ref().map(DagId::as_str))
            .bind(filter.state.map(|s| s.to_string()))
            .bind(filter.cursor().0)
            .bind(i64::from(filter.limit.min(MAX_RUNS)))
            .bind(filter.cursor().1);
            match &dags {
                Some(dags) => {
                    query
                        .bind(dag_list(dags, postgres))
                        .bind(offset)
                        .fetch_all(pool)
                        .await?
                }
                None => query.bind(offset).fetch_all(pool).await?,
            }
        });
        rows.into_iter().map(run_record).collect()
    }

    /// How many runs `filter` lists past its own (from `filter.offset` plus `filter.limit`),
    /// at most `at_most` (M5.2j's look-ahead: the pages after one, never counted whole).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails.
    pub async fn runs_ahead(&self, filter: &RunFilter, at_most: u32) -> Result<u64, DbError> {
        let Some(dags) = self.dags_holding(filter).await? else {
            return Ok(0);
        };
        let past = filter
            .offset
            .saturating_add(u64::from(filter.limit.min(MAX_RUNS)));
        let past = i64::try_from(past).unwrap_or(i64::MAX);
        let count: i64 = on_pool!(self, |pool, backend| {
            let postgres = matches!(backend, crate::backend::Backend::Postgres);
            let query = crate::query::query_scalar(sql(
                backend,
                runs_statement(&COUNTED, filter, dags.is_some(), postgres),
            ))
            .bind(filter.dag_id.as_ref().map(DagId::as_str))
            .bind(filter.state.map(|s| s.to_string()))
            .bind(filter.cursor().0)
            .bind(i64::from(at_most))
            .bind(filter.cursor().1);
            match &dags {
                Some(dags) => {
                    query
                        .bind(dag_list(dags, postgres))
                        .bind(past)
                        .fetch_one(pool)
                        .await?
                }
                None => query.bind(past).fetch_one(pool).await?,
            }
        });
        Ok(u64::try_from(count).unwrap_or(0))
    }

    /// The DAG IDs `filter.dag_contains` matches: `Some(None)` for no such filter, `None` when
    /// it matches none (nothing to ask).
    async fn dags_holding(
        &self,
        filter: &RunFilter,
    ) -> Result<Option<Option<Vec<String>>>, DbError> {
        let Some(part) = filter.dag_contains.as_deref() else {
            return Ok(Some(None));
        };
        let dags: Vec<String> = on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, DAGS_HOLDING))
                .bind(contains_pattern(part))
                .fetch_all(pool)
                .await?
        });
        Ok((!dags.is_empty()).then_some(Some(dags)))
    }

    /// The DAG JSON of the version a run ran with (its graph); `None` for an unknown run.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the stored JSON doesn't read.
    pub async fn run_dag_json(&self, run_id: &RunId) -> Result<Option<serde_json::Value>, DbError> {
        const DAG: &str = "SELECT v.dag_json{text} FROM runs r \
            JOIN dag_versions v ON v.id = r.dag_version_id WHERE r.id = $1{uuid}";
        let row: Option<(String,)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, DAG))
                .bind(run_id)
                .fetch_optional(pool)
                .await?
        });
        row.map(|(json,)| from_json("dag_versions.dag_json", &json))
            .transpose()
    }

    /// The DAG a run runs, parsed once per version (the cache's, see
    /// [`Database::dag_version`]); `None` for no such run (B137: each task read parsed it).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the stored DAG doesn't read.
    pub async fn run_dag(
        &self,
        run_id: &RunId,
    ) -> Result<Option<std::sync::Arc<schedr_model::Dag>>, DbError> {
        const VERSION: &str = "SELECT dag_version_id{text} FROM runs WHERE id = $1{uuid}";
        let version: Option<String> = on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, VERSION))
                .bind(run_id)
                .fetch_optional(pool)
                .await?
        });
        match version {
            Some(version) => Ok(Some(self.dag_version(&version).await?)),
            None => Ok(None),
        }
    }

    /// The DAG of each of `run_ids` that exists, by run (M5.1d: a group's wait steps cleared
    /// with one read, where [`Self::run_dag`] reads a run's DAG whole).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails.
    pub async fn run_dag_ids(&self, run_ids: &[&RunId]) -> Result<BTreeMap<RunId, DagId>, DbError> {
        const DAGS: &str = "SELECT id{text}, dag_id FROM runs \
            WHERE id IN (SELECT value{uuid} FROM {json_each}($1{json}))";
        if run_ids.is_empty() {
            return Ok(BTreeMap::new());
        }
        let list = to_json(&run_ids);
        let rows: Vec<(RunId, DagId)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, DAGS))
                .bind(&list)
                .fetch_all(pool)
                .await?
        });
        Ok(rows.into_iter().collect())
    }

    /// How many instances mapped task `task_id` has in a run (its whole row not counted).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails.
    pub async fn mapped_instances(
        &self,
        run_id: &RunId,
        task_id: &TaskId,
    ) -> Result<usize, DbError> {
        const COUNT: &str = "SELECT COUNT(*) FROM task_instances \
            WHERE run_id = $1{uuid} AND task_id = $2 AND map_index >= 0";
        let count: i64 = on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, COUNT))
                .bind(run_id)
                .bind(task_id.as_str())
                .fetch_one(pool)
                .await?
        });
        Ok(usize::try_from(count).unwrap_or(0))
    }

    /// A task's stored output in a run, with its outcome; `None` when it has none (yet).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the stored value doesn't read.
    pub async fn run_task_output(
        &self,
        run_id: &RunId,
        task_id: &TaskId,
    ) -> Result<Option<(String, serde_json::Value)>, DbError> {
        self.instance_output(run_id, task_id, -1).await
    }

    /// One task instance's stored output in a run, with its outcome; `None` when it has none
    /// (yet).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the stored value doesn't read.
    pub async fn instance_output(
        &self,
        run_id: &RunId,
        task_id: &TaskId,
        map_index: i32,
    ) -> Result<Option<(String, serde_json::Value)>, DbError> {
        const OUTPUT: &str = "SELECT o.outcome, o.value{text} FROM outputs o \
            JOIN task_instances t ON t.id = o.task_instance_id \
            WHERE t.run_id = $1{uuid} AND t.task_id = $2 AND t.map_index = $3";
        let row: Option<(String, String)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, OUTPUT))
                .bind(run_id)
                .bind(task_id.as_str())
                .bind(map_index)
                .fetch_optional(pool)
                .await?
        });
        row.map(|(outcome, value)| Ok((outcome, from_json("outputs.value", &value)?)))
            .transpose()
    }

    /// Whether `[retention] outputs` deleted run `run_id`'s outputs (decision 435).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the query fails.
    pub async fn outputs_deleted(&self, run_id: &RunId) -> Result<bool, DbError> {
        const DELETED: &str = "SELECT 1 FROM runs WHERE id = $1{uuid} \
            AND outputs_deleted_at IS NOT NULL";
        let found: Option<i32> = on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, DELETED))
                .bind(run_id)
                .fetch_optional(pool)
                .await?
        });
        Ok(found.is_some())
    }

    /// A DAG's runs, newest `planned_for` first, at most `limit` (capped at [`MAX_RUNS`]);
    /// only those for `planned_for` when given.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn dag_runs(
        &self,
        dag_id: &DagId,
        planned_for: Option<Timestamp>,
        limit: u32,
    ) -> Result<Vec<RunRecord>, DbError> {
        self.dag_runs_page(dag_id, planned_for, limit, 0).await
    }

    /// As [`Self::dag_runs`], past `offset` of them first (a numbered page, M5.2j).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn dag_runs_page(
        &self,
        dag_id: &DagId,
        planned_for: Option<Timestamp>,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<RunRecord>, DbError> {
        let rows: Vec<RunRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, RUN_COLUMNS_OF_DAG))
                .bind(dag_id.as_str())
                .bind(planned_for.map(db_time))
                .bind(i64::from(limit.min(MAX_RUNS)))
                .bind(i64::try_from(offset).unwrap_or(i64::MAX))
                .fetch_all(pool)
                .await?
        });
        rows.into_iter().map(run_record).collect()
    }

    /// How many of a DAG's runs follow a page of [`Self::dag_runs_page`] (from `offset` plus
    /// `limit`), at most `at_most`.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails.
    pub async fn dag_runs_ahead(
        &self,
        dag_id: &DagId,
        planned_for: Option<Timestamp>,
        (limit, offset): (u32, u64),
        at_most: u32,
    ) -> Result<u64, DbError> {
        let past = offset.saturating_add(u64::from(limit.min(MAX_RUNS)));
        let count: i64 = on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, RUNS_OF_DAG_AHEAD))
                .bind(dag_id.as_str())
                .bind(planned_for.map(db_time))
                .bind(i64::from(at_most))
                .bind(i64::try_from(past).unwrap_or(i64::MAX))
                .fetch_one(pool)
                .await?
        });
        Ok(u64::try_from(count).unwrap_or(0))
    }

    /// A run by ID.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn run_record(&self, run_id: &RunId) -> Result<Option<RunRecord>, DbError> {
        let row: Option<RunRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, RUN_COLUMNS_ONE))
                .bind(run_id)
                .fetch_optional(pool)
                .await?
        });
        row.map(run_record).transpose()
    }

    /// A run's task instances, in task ID order, then `map_index` order (a mapped task as a
    /// whole first).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn run_instances(&self, run_id: &RunId) -> Result<Vec<InstanceRecord>, DbError> {
        const INSTANCES: &str = "SELECT task_id, state, outcome, try_number, queued_reason, \
            {ts<}updated_at{>ts}, map_index, reason, cleanup_result FROM task_instances \
            WHERE run_id = $1{uuid} ORDER BY task_id, map_index";
        let rows: Vec<InstanceRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, INSTANCES))
                .bind(run_id)
                .fetch_all(pool)
                .await?
        });
        rows.into_iter()
            .map(
                |(
                    task_id,
                    state,
                    outcome,
                    try_number,
                    queued_reason,
                    updated_at,
                    map_index,
                    reason,
                    cleanup_result,
                )| {
                    Ok(InstanceRecord {
                        task_id: task_id_of(task_id)?,
                        map_index,
                        reason,
                        state: from_name("task_instances.state", state)?,
                        outcome,
                        try_number: u32::try_from(try_number).unwrap_or(0),
                        queued_reason,
                        cleanup_result: cleanup_result
                            .map(|name| from_name("task_instances.cleanup_result", name))
                            .transpose()?,
                        updated_at: parse_time("task_instances.updated_at", &updated_at)?,
                    })
                },
            )
            .collect()
    }

    /// The code hashes a run's attempts ran with, in the order first used (more than one:
    /// its tasks ran on different code).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the query fails.
    pub async fn run_code_hashes(&self, run_id: &RunId) -> Result<Vec<String>, DbError> {
        const HASHES: &str = "SELECT a.code_hash FROM attempts a \
            JOIN task_instances t ON t.id = a.task_instance_id \
            WHERE t.run_id = $1{uuid} AND a.code_hash IS NOT NULL AND a.code_hash <> '' \
            GROUP BY a.code_hash ORDER BY MIN(COALESCE(a.started_at, a.assigned_at)), a.code_hash";
        let hashes = on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, HASHES))
                .bind(run_id)
                .fetch_all(pool)
                .await?
        });
        Ok(hashes)
    }

    /// How many runs (by state and kind), task instances of unfinished runs and workers (by
    /// state) there are.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a query fails.
    pub async fn state_counts(&self) -> Result<StateCounts, DbError> {
        const RUNS: &str =
            "SELECT state, kind, COUNT(*) FROM runs GROUP BY state, kind ORDER BY state, kind";
        const TASKS: &str = "SELECT t.state, COUNT(*) FROM task_instances t \
            JOIN runs r ON r.id = t.run_id WHERE r.state IN ('queued', 'running') \
            GROUP BY t.state ORDER BY t.state";
        const WORKERS: &str = "SELECT state, COUNT(*) FROM workers GROUP BY state ORDER BY state";
        let (runs, tasks, workers) = on_pool!(self, |pool, backend| {
            (
                crate::query::query_as(sql(backend, RUNS))
                    .fetch_all(&mut *pool)
                    .await?,
                crate::query::query_as(sql(backend, TASKS))
                    .fetch_all(&mut *pool)
                    .await?,
                crate::query::query_as(sql(backend, WORKERS))
                    .fetch_all(&mut *pool)
                    .await?,
            )
        });
        Ok(StateCounts {
            runs,
            tasks,
            workers,
        })
    }

    /// The attempts of a run's task, oldest first.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn task_attempts(
        &self,
        run_id: &RunId,
        task_id: &TaskId,
    ) -> Result<Vec<AttemptRecord>, DbError> {
        self.instance_attempts(run_id, task_id, -1).await
    }

    /// The attempts of one task instance of a run, oldest first.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn instance_attempts(
        &self,
        run_id: &RunId,
        task_id: &TaskId,
        map_index: i32,
    ) -> Result<Vec<AttemptRecord>, DbError> {
        const ATTEMPTS: &str = "SELECT a.id{text}, a.try_number, a.worker_id, a.status, \
            a.exit_code, a.error_kind, a.error_summary{text}, {ts<}a.assigned_at{>ts}, \
            {ts<}a.started_at{>ts}, {ts<}a.ended_at{>ts}, a.duration_ms, a.peak_memory_bytes, \
            a.start_method, a.usage{text}, a.core_dumped, a.chained_run_id{text} FROM attempts a \
            JOIN task_instances t ON t.id = a.task_instance_id \
            WHERE t.run_id = $1{uuid} AND t.task_id = $2 AND t.map_index = $3 \
            ORDER BY a.try_number";
        const CLEANUPS: &str = "SELECT a.id{text}, a.cleanup_result, a.cleanup_tries, \
            a.cleanup_duration_ms, a.cleanup_error_kind, a.cleanup_error_summary{text}, \
            a.cleanup_moves, a.cleanup_holder FROM attempts a \
            JOIN task_instances t ON t.id = a.task_instance_id \
            WHERE t.run_id = $1{uuid} AND t.task_id = $2 AND t.map_index = $3";
        const HANDLES: &str = "SELECT h.attempt_id{text}, h.handle FROM cleanup_handles h \
            JOIN attempts a ON a.id = h.attempt_id \
            JOIN task_instances t ON t.id = a.task_instance_id \
            WHERE t.run_id = $1{uuid} AND t.task_id = $2 AND t.map_index = $3 \
            ORDER BY h.attempt_id, h.position";
        let (rows, cleanups, handles): (Vec<AttemptRow>, Vec<CleanupRow>, Vec<(String, String)>) =
            on_pool!(self, |pool, backend| {
                (
                    crate::query::query_as(sql(backend, ATTEMPTS))
                        .bind(run_id)
                        .bind(task_id.as_str())
                        .bind(map_index)
                        .fetch_all(&mut *pool)
                        .await?,
                    crate::query::query_as(sql(backend, CLEANUPS))
                        .bind(run_id)
                        .bind(task_id.as_str())
                        .bind(map_index)
                        .fetch_all(&mut *pool)
                        .await?,
                    crate::query::query_as(sql(backend, HANDLES))
                        .bind(run_id)
                        .bind(task_id.as_str())
                        .bind(map_index)
                        .fetch_all(&mut *pool)
                        .await?,
                )
            });
        let mut by_attempt: BTreeMap<String, CleanupRecord> = BTreeMap::new();
        for (id, result, tries, duration_ms, error_kind, error_summary, moves, holder) in cleanups {
            by_attempt.insert(
                id,
                CleanupRecord {
                    result: result
                        .map(|name| from_name("attempts.cleanup_result", name))
                        .transpose()?,
                    tries: tries.and_then(|n| u32::try_from(n).ok()),
                    duration_ms: duration_ms.and_then(|ms| u64::try_from(ms).ok()),
                    error_kind,
                    error_summary,
                    moves: u32::try_from(moves).unwrap_or(0),
                    holder: u32::try_from(holder).unwrap_or(0),
                    handles: Vec::new(),
                },
            );
        }
        for (id, handle) in handles {
            by_attempt.entry(id).or_default().handles.push(handle);
        }
        let mut records = rows
            .into_iter()
            .map(|row| {
                let mut record = attempt_record(row)?;
                record.cleanup = by_attempt.remove(record.id.as_str()).unwrap_or_default();
                Ok(record)
            })
            .collect::<Result<Vec<_>, DbError>>()?;
        for record in &mut records {
            (record.statuses, record.links) = self.attempt_reports(&record.id).await?;
        }
        Ok(records)
    }
}

fn task_id_of(text: String) -> Result<TaskId, DbError> {
    TaskId::new(text).map_err(|e| DbError::InvalidData {
        what: "task_instances.task_id",
        reason: e.to_string(),
    })
}

fn run_record(row: RunRow) -> Result<RunRecord, DbError> {
    let (
        id,
        dag_id,
        kind,
        state,
        planned_for,
        since,
        triggered_at,
        triggered_by,
        started,
        ended,
        late_failure,
        parent_run_id,
        backfill_id,
        backfill_index,
        backfill_total,
    ) = row;
    Ok(RunRecord {
        id: id.into(),
        dag_id: DagId::new(dag_id).map_err(|e| DbError::InvalidData {
            what: "runs.dag_id",
            reason: e.to_string(),
        })?,
        kind: from_name("runs.kind", kind)?,
        state: from_name("runs.state", state)?,
        planned_for: parse_time("runs.planned_for", &planned_for)?,
        since: parse_time("runs.since", &since)?,
        triggered_at: parse_time("runs.triggered_at", &triggered_at)?,
        triggered_by,
        started_at: optional_time("runs.started_at", started)?,
        ended_at: optional_time("runs.ended_at", ended)?,
        late_failure,
        parent_run_id: parent_run_id.map(Into::into),
        backfill: backfill_id.map(|id| BackfillPlace {
            id,
            index: u32::try_from(backfill_index).unwrap_or(0),
            total: u32::try_from(backfill_total).unwrap_or(0),
        }),
    })
}

fn attempt_record(row: AttemptRow) -> Result<AttemptRecord, DbError> {
    let (
        id,
        try_number,
        worker_id,
        status,
        exit_code,
        error_kind,
        error_summary,
        assigned,
        started,
        ended,
        duration_ms,
        peak_memory,
        start_method,
        usage,
        core_dumped,
        chained_run_id,
    ) = row;
    Ok(AttemptRecord {
        id: id.into(),
        try_number: u32::try_from(try_number).unwrap_or(0),
        worker_id: worker_id.map(Into::into),
        status: status
            .map(|s| from_name("attempts.status", s))
            .transpose()?,
        exit_code,
        error_kind,
        error_summary,
        assigned_at: parse_time("attempts.assigned_at", &assigned)?,
        started_at: optional_time("attempts.started_at", started)?,
        ended_at: optional_time("attempts.ended_at", ended)?,
        duration_ms: duration_ms.and_then(|ms| u64::try_from(ms).ok()),
        peak_memory_bytes: peak_memory.and_then(|bytes| u64::try_from(bytes).ok()),
        start_method,
        usage: usage
            .map(|json| from_json("attempts.usage", &json))
            .transpose()?,
        core_dumped,
        cleanup: CleanupRecord::default(),
        chained_run_id: chained_run_id.map(Into::into),
        statuses: Vec::new(),
        links: Vec::new(),
    })
}
