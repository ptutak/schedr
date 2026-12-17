//! Runs, their tasks, instances, resources and sensors; how runs are asked for and listed.

use super::{
    Deserialize, InstanceRecord, IntoParams, RunRecord, RunState, Serialize, Timestamp, ToSchema,
};
use schedr_model::{DagId, RunId};

/// A run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RunView {
    /// Its ID (a UUIDv7).
    #[schema(value_type = String)]
    pub run_id: RunId,
    /// The DAG.
    pub dag_id: String,
    /// `scheduled`, `manual`, `backfill`, `chained` or `event`.
    pub kind: String,
    /// `queued`, `running`, `success`, `failed` or `cancelled`.
    pub state: String,
    /// The moment it is for.
    pub planned_for: Timestamp,
    /// The start of its window, `(since, planned_for]`.
    pub since: Timestamp,
    /// When it was created.
    pub triggered_at: Timestamp,
    /// `scheduler`, a user name, the parent run, or `trigger`.
    pub triggered_by: String,
    /// When it started running.
    pub started_at: Option<Timestamp>,
    /// When it finished.
    pub ended_at: Option<Timestamp>,
    /// A `success` that learnt of a failure after its end, shown yellow (decision 309): why,
    /// `late_cleanup_failed` for now.
    pub late_failure: Option<String>,
    /// The run whose `TriggerDagOperator` started it, for a `chained` run, or whose success
    /// started it, for a run of a `RunOf` trigger.
    #[serde(default)]
    #[schema(value_type = Option<String>)]
    pub parent_run_id: Option<RunId>,
    /// Its backfill and its place in it, for a `backfill` run (`backfill 3/31`).
    #[serde(default)]
    pub backfill: Option<RunBackfillView>,
}

/// A backfill run's backfill and its place among the backfill's runs, oldest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RunBackfillView {
    /// The backfill's ID.
    pub backfill_id: String,
    /// Its place, from 1.
    pub index: u32,
    /// How many runs the backfill has.
    pub total: u32,
}

impl RunView {
    /// Its kind as people read it: a backfill's run with its place among the backfill's runs,
    /// oldest first (`backfill 3/31`, decision 403).
    #[must_use]
    pub fn kind_label(&self) -> String {
        match &self.backfill {
            Some(place) => format!("{} {}/{}", self.kind, place.index, place.total),
            None => self.kind.clone(),
        }
    }
}

impl From<&RunRecord> for RunView {
    fn from(run: &RunRecord) -> Self {
        Self {
            run_id: run.id.clone(),
            dag_id: run.dag_id.to_string(),
            kind: run.kind.to_string(),
            state: run.state.to_string(),
            planned_for: run.planned_for,
            since: run.since,
            triggered_at: run.triggered_at,
            triggered_by: run.triggered_by.clone(),
            started_at: run.started_at,
            ended_at: run.ended_at,
            late_failure: run.late_failure.clone(),
            parent_run_id: run.parent_run_id.clone(),
            backfill: run.backfill.as_ref().map(|b| RunBackfillView {
                backfill_id: b.id.clone(),
                index: b.index,
                total: b.total,
            }),
        }
    }
}

/// Runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RunList {
    /// Newest first: a DAG's by `planned_for`; the list over every DAG by `triggered_at`, then
    /// run ID.
    pub runs: Vec<RunView>,
    /// What follows this page (M5.2j; none from a webserver older than 1.2).
    #[serde(default, flatten, skip_serializing_if = "Option::is_none")]
    pub ahead: Option<Ahead>,
}

/// What follows a page of a list (decision 517 as DN23 corrects it): nothing counted whole, only
/// looked at up to two pages and a row past it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Ahead {
    /// Whether a next page exists.
    pub more: bool,
    /// How many pages are known to follow: 0, 1 or 2.
    pub pages_ahead: u32,
    /// Whether rows follow past those two (the numbers' `...`).
    pub more_past: bool,
}

impl Ahead {
    /// What `following` rows past a page of `limit` say (at most two pages and one row looked
    /// at).
    #[must_use]
    pub fn of(following: u64, limit: u32) -> Self {
        let limit = u64::from(limit.max(1));
        let pages = following.min(limit * 2).div_ceil(limit);
        Self {
            more: following > 0,
            pages_ahead: u32::try_from(pages).unwrap_or(2),
            more_past: following > limit * 2,
        }
    }

    /// The rows to look at past a page of `limit`: two pages and one.
    #[must_use]
    pub fn looked_at(limit: u32) -> u32 {
        limit.max(1).saturating_mul(2).saturating_add(1)
    }
}

/// A task of a run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TaskView {
    /// The task's ID.
    pub task_id: String,
    /// Which instance of a mapped task, from 0; -1 for an unmapped task, and for a mapped
    /// task as a whole (decision 80).
    #[serde(default = "unmapped")]
    pub map_index: i32,
    /// A mapped task as a whole: how many instances it has (0 before it expands, or for an
    /// empty list); `null` for an unmapped task and for an instance.
    #[serde(default)]
    pub instances: Option<usize>,
    /// Its state (`scheduled`, `queued`, `running`, `success`, ...).
    pub state: String,
    /// Its outcome, on success.
    pub outcome: Option<String>,
    /// Attempts made.
    pub try_number: u32,
    /// Why it waits or can't be scheduled, or why a mapped task failed without an attempt
    /// (too many instances, a mapped value that isn't a list).
    pub reason: Option<String>,
    /// How its cleanups ended (`ok`, `failed`, `worker_lost`, `not_needed`): the last, unless
    /// one failed; none for a task without a cleanup, or before its first one ends.
    #[serde(default)]
    pub cleanup: Option<String>,
    /// When it last changed.
    pub updated_at: Timestamp,
}

/// The `map_index` of a task that isn't mapped (read from an answer that leaves it out).
pub(super) const fn unmapped() -> i32 {
    -1
}

impl TaskView {
    /// The view of `instance`; `instances` for a mapped task as a whole.
    #[must_use]
    pub fn of(instance: &InstanceRecord, instances: Option<usize>) -> Self {
        Self {
            task_id: instance.task_id.to_string(),
            map_index: instance.map_index,
            instances,
            state: instance.state.to_string(),
            outcome: instance.outcome.clone(),
            try_number: instance.try_number,
            reason: instance
                .reason
                .clone()
                .or_else(|| instance.queued_reason.clone()),
            cleanup: instance.cleanup_result.map(|r| r.to_string()),
            updated_at: instance.updated_at,
        }
    }
}

/// Which instance of a mapped task (decisions 81, 82).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct InstanceQuery {
    /// The instance, from 0 (a mapped task only). For an output, none gives the mapped task's
    /// whole list; for a cancel, the whole task; attempts, logs and a retry need it.
    #[serde(default)]
    pub map_index: Option<i32>,
}

/// A run with its tasks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RunDetail {
    /// The run.
    pub run: RunView,
    /// Its tasks, in task ID order.
    pub tasks: Vec<TaskView>,
    /// The code hashes its attempts ran with, in the order first used. More than one: its
    /// tasks ran on different code (it changed during the run).
    pub code_hashes: Vec<String>,
    /// Its parameters as JSON, masked like a task's output (decision 134); `{}` for a DAG
    /// that takes none.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub params: serde_json::Value,
    /// Its resources, in the DAG's order (decision 275: each one's state from its two tasks).
    #[serde(default)]
    pub resources: Vec<ResourceView>,
}

/// A run's resources.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ResourceList {
    /// In the DAG's order.
    pub resources: Vec<ResourceView>,
}

/// A wait step switched off for getting its host killed too many times in a row (decision 338).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SensorView {
    /// Its DAG.
    pub dag_id: String,
    /// The wait step.
    pub sensor: String,
    /// Its host kills in a row.
    pub strikes: u32,
    /// When it was switched off (RFC 3339).
    pub switched_off_at: String,
}

/// The wait steps switched off.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SensorList {
    /// By DAG and task.
    pub sensors: Vec<SensorView>,
}

/// A resource of a run: its setup, its cleanup and its users.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ResourceView {
    /// Its name: its setup's task ID.
    pub setup: String,
    /// Its cleanup's task ID.
    pub cleanup: String,
    /// The tasks that use it, in the DAG's order.
    pub users: Vec<String>,
    /// Whether what follows its group waits for its cleanup.
    pub blocking: bool,
    /// `setting_up`, `waiting_for_users`, `cleaning_up`, `cleaned`, `cleanup_failed`,
    /// `cleanup_cancelled` (cancelled by hand: what the setup made may be left) or `not_needed`.
    pub state: String,
}

/// A manual run to start.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct TriggerRequest {
    /// The moment the run is for (`--for`); now if not given. Must not be in the future.
    #[serde(default)]
    pub planned_for: Option<Timestamp>,
    /// Values for the run's parameters, as JSON (`{"region": "us"}`), over the DAG's
    /// defaults; checked by the master against the DAG's schema (decision 133).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub params: Option<serde_json::Map<String, serde_json::Value>>,
    /// For a DAG a trigger starts: the key of an event it found, to run again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    /// And its name, when the key has events of several names (a prefix's).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_name: Option<String>,
    /// Or an event given here: its key. It is never stored as an event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_key: Option<String>,
    /// And its data, as JSON of any kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_data: Option<serde_json::Value>,
    /// And when it happened; the run's moment otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_at: Option<Timestamp>,
}

/// Which runs to list.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct RunsQuery {
    /// Only the runs for this moment (`--for`).
    #[serde(default, rename = "for")]
    #[param(rename = "for", value_type = Option<String>, format = DateTime)]
    pub planned_for: Option<Timestamp>,
    /// At most this many (default 50, at most 500).
    #[serde(default)]
    pub limit: Option<u32>,
    /// The page, from 1 (decision 517); 1 by default. The answer says what follows.
    #[serde(default)]
    pub page: Option<u32>,
}

/// Which runs to list, over every DAG.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct AllRunsQuery {
    /// Only this DAG's runs.
    #[serde(default)]
    #[param(value_type = Option<String>)]
    pub dag: Option<DagId>,
    /// Only the runs of DAGs whose ID holds this, in any case (`sync` matches `sync_orders`
    /// and `Daily_Sync`).
    #[serde(default)]
    pub dag_contains: Option<String>,
    /// Only runs in this state: `queued`, `running`, `success`, `failed` or `cancelled`.
    #[serde(default)]
    #[param(value_type = Option<String>)]
    pub state: Option<RunState>,
    /// Only runs triggered before this moment: the last listed run's `triggered_at`, for the
    /// next page (with `before_run`).
    #[serde(default)]
    #[param(value_type = Option<String>, format = DateTime)]
    pub before: Option<Timestamp>,
    /// With `before`: the last listed run's ID, so runs triggered at that same moment (a
    /// scheduler round triggers its runs together) are listed after it, by ID, not skipped.
    #[serde(default)]
    pub before_run: Option<String>,
    /// At most this many (default 50, at most 500).
    #[serde(default)]
    pub limit: Option<u32>,
    /// The page, from 1: past `(page - 1) * limit` runs (decision 517); 1 by default. The
    /// answer says what follows (`more`, `pages_ahead`, `more_past`).
    #[serde(default)]
    pub page: Option<u32>,
    /// `asc`: oldest triggered first, listed in that order (the UI's Previous and Oldest);
    /// `desc` (the default) newest first.
    #[serde(default)]
    #[param(value_type = Option<String>)]
    pub order: Option<ListOrder>,
    /// With `order=asc`: only runs triggered after this moment, the first listed run's
    /// `triggered_at` (with `after_run`), for the page before it.
    #[serde(default)]
    #[param(value_type = Option<String>, format = DateTime)]
    pub after: Option<Timestamp>,
    /// With `after`: the first listed run's ID, so runs triggered at that same moment are
    /// listed before it, by ID, not skipped.
    #[serde(default)]
    pub after_run: Option<String>,
}

/// A list's order by trigger time.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum ListOrder {
    /// Newest first.
    #[default]
    Desc,
    /// Oldest first.
    Asc,
}

/// A task's stored output in a run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OutputView {
    /// The outcome the task finished with.
    pub outcome: String,
    /// The value it returned, masked (decision 131: its texts' secrets, and a field whose
    /// name has a word naming a secret); downstream tasks get it as stored.
    pub value: serde_json::Value,
}
