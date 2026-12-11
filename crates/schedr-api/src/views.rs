//! The JSON shapes of the REST API: what it returns and what it accepts.
//!
//! They are the API's own types, apart from the database's and the model's, so the API
//! changes only on purpose (within `/api/v1`, additively). Times are UTC, RFC 3339; kinds and
//! states are their model names (clients treat them as open: new values may appear).

use std::collections::{BTreeMap, HashMap};

use jiff::Timestamp;
use schedr_config::masked::mask_text;
use schedr_db::backfills::BackfillRecord;
use schedr_db::commands::CommandRecord;
use schedr_db::dags::StoredDag;
use schedr_db::reads::{AttemptRecord, InstanceRecord, RunRecord};
use schedr_db::runs::Held;
use schedr_db::workers::WorkerRecord;
use schedr_model::{DagId, DagLocation, RunState};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

mod form;
#[cfg(test)]
mod tests;

pub use form::{ParamFieldView, ParamKind};

/// An error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ErrorBody {
    /// What went wrong.
    pub error: String,
}

/// Where a DAG is defined.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct LocationView {
    /// The DAG root.
    pub root: String,
    /// The file, relative to the root.
    pub path: String,
}

impl From<&DagLocation> for LocationView {
    fn from(location: &DagLocation) -> Self {
        Self {
            root: location.root.clone(),
            path: location.path.clone(),
        }
    }
}

/// A DAG's trigger's switch (decision 459).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TriggerState {
    /// Switched off: it starts no runs; runs started by hand still run.
    Paused,
    /// Switched on.
    Active,
}

impl TriggerState {
    /// As `dags list` shows it, `manual` without a trigger.
    #[must_use]
    pub const fn shown(state: Option<Self>) -> &'static str {
        match state {
            Some(Self::Paused) => "paused",
            Some(Self::Active) => "active",
            None => "manual",
        }
    }
}

/// A DAG.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct DagView {
    /// Its ID.
    pub dag_id: String,
    /// Its trigger's switch (decision 459): `paused` or `active`; `null` without a trigger (it
    /// runs only when started by hand).
    pub trigger_state: Option<TriggerState>,
    /// Where its current version is defined (none for a DAG only ever seen in conflict).
    pub location: Option<LocationView>,
    /// Every place defining it, while it is in conflict (then it can't run).
    pub conflict: Option<Vec<LocationView>>,
    /// Its trigger as in DAG JSON.
    #[schema(value_type = Option<Object>)]
    pub trigger: Option<serde_json::Value>,
    /// Its description.
    pub description: Option<String>,
    /// Its tags.
    pub tags: Vec<String>,
    /// Why it is held, while its file fails to import in its root's current code (decision
    /// 72): the scheduler creates no runs of it and manual triggers are refused until it
    /// imports again. Not set for a timeout or a runner that died (the file is parsed again).
    pub held: Option<HeldView>,
    /// The concurrency limits its current version sets, each with how many run now (decision
    /// 96): only on one DAG's view (`GET /api/v1/dags/{dag_id}`), not in the list.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub limits: Vec<LimitView>,
    /// The run parameters its current version takes, as the UI's trigger form shows them
    /// (decision 149): only on one DAG's view, not in the list; none when it takes none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub params: Vec<ParamFieldView>,
    /// What is wrong with its current version that shows only when a run reaches it: a
    /// connection a task declares that its root's current files don't define, or define twice
    /// (decision 179). Only on one DAG's view, not in the list.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// The messages its current version takes from other deployments (decision 551): each
    /// event its trigger or a wait step waits for, with the senders it takes. Events posted in
    /// its own deployment are always taken, so not listed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub messages: Vec<MessagesView>,
    /// The Parcels its current version takes (decision 551): each depot it reads, and each of
    /// its `Parcel` nodes' reply boxes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parcels: Vec<ParcelsView>,
}

/// Messages a DAG takes from other deployments: an event its trigger or a wait step waits for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct MessagesView {
    /// The event's name, or the prefix of the names it takes, as written.
    pub event: String,
    /// Whether `event` is a prefix: every name starting with it.
    pub prefix: bool,
    /// The wait step waiting for it; none for its trigger.
    pub task_id: Option<String>,
    /// Whom it takes them from, beside the senders named: `trusted` (any verified sender),
    /// `anyone` (unverified too), `own` (its own federation's).
    pub from: Vec<String>,
    /// The senders `messages=` names: `prod-eu`, `acme-eu/prod-eu`, `acme-eu/*`, `*/prod-eu`.
    /// Apart from `from`: a sender may be named `anyone`.
    pub senders: Vec<String>,
}

/// Parcels a DAG takes: from a depot, or into a `Parcel` node's reply box.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ParcelsView {
    /// The depot; none for a reply box.
    pub depot: Option<String>,
    /// The `Parcel` node whose replies it takes; none for a depot.
    pub replies_to: Option<String>,
    /// Whether the DAG reads them: a `Parcel` node's replies are kept while its run lives, read
    /// by a `.replies()` or not. Always for a depot.
    pub read: bool,
    /// The senders its reader takes (`acme-eu/prod-eu`, `acme-eu/*`, ...); none for a reply
    /// box, which takes whoever its Parcel was sent to.
    pub senders: Vec<String>,
    /// Only Parcels of this key: its value (a secret in it masked), or `set for each run` when
    /// the run decides it; none for any key.
    pub key: Option<String>,
}

impl MessagesView {
    /// What `dag` takes from other deployments as messages.
    #[must_use]
    pub fn of(dag: &schedr_model::Dag) -> Vec<Self> {
        dag.listened_at()
            .into_iter()
            .filter(|(event, _)| event.messages.takes_messages())
            .map(|(event, step)| {
                let (mut from, mut senders) = (Vec::new(), Vec::new());
                for accept in &event.messages.0 {
                    match accept {
                        schedr_model::messages::Accept::Trusted => from.push("trusted".to_owned()),
                        schedr_model::messages::Accept::Anyone => from.push("anyone".to_owned()),
                        schedr_model::messages::Accept::Own => from.push("own".to_owned()),
                        schedr_model::messages::Accept::Sender(form) => {
                            senders.push(form.to_string());
                        }
                    }
                }
                Self {
                    event: event.of.as_str().to_owned(),
                    prefix: matches!(event.of, schedr_model::task::EventOf::Prefix(_)),
                    task_id: step.map(ToString::to_string),
                    from,
                    senders,
                }
            })
            .collect()
    }
}

impl ParcelsView {
    /// What `dag` takes as Parcels: the depots it reads, then its `Parcel` nodes' reply boxes.
    #[must_use]
    pub fn of(dag: &schedr_model::Dag) -> Vec<Self> {
        // Masked, as every view of a Parcel's key (Codex's review of M5.5f).
        let key = |reader: &schedr_model::parcels::Reader| {
            reader.key.as_ref().map(|key| match key {
                schedr_model::value::Value::Literal(serde_json::Value::String(text)) => {
                    mask_text(text)
                }
                schedr_model::value::Value::Literal(value) => mask_text(&value.to_string()),
                _ => "set for each run".to_owned(),
            })
        };
        let depots = dag.depots.iter().map(|depot| Self {
            depot: Some(depot.name.as_str().to_owned()),
            replies_to: None,
            read: true,
            senders: depot
                .reader
                .senders
                .iter()
                .map(ToString::to_string)
                .collect(),
            key: key(&depot.reader),
        });
        // Every `Parcel` node's, read or not: its replies are stored while its run lives. By
        // node once: the DAG list makes this view of every DAG at each refresh.
        let readers: HashMap<_, _> = dag.replies.iter().map(|r| (&r.parcel, &r.reader)).collect();
        let replies = dag
            .tasks
            .iter()
            .filter(|task| matches!(task.kind, schedr_model::TaskKind::Parcel { .. }))
            .map(|task| {
                let reader = readers.get(&task.id);
                Self {
                    depot: None,
                    replies_to: Some(task.id.to_string()),
                    read: reader.is_some(),
                    senders: Vec::new(),
                    key: reader.and_then(|reader| key(reader)),
                }
            });
        depots.chain(replies).collect()
    }
}

/// A concurrency limit and how many of what it limits run now: open attempts (assigned, not
/// yet started, running, cleaning up), as the master counts them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct LimitView {
    /// `max_active_tasks`, `max_active` or `max_active_per_run`.
    pub limit: String,
    /// The task it is set on; none for `max_active_tasks` (the DAG's).
    pub task_id: Option<String>,
    /// Its value.
    pub value: u32,
    /// How many run now: the DAG's tasks, the task's instances across runs, or, for
    /// `max_active_per_run`, the most in any one run.
    pub running: u32,
}

impl LimitView {
    /// The limits `dag` sets, counted from `counts` (`(run, task, open attempts)` of its runs).
    #[must_use]
    pub fn of(
        dag: &schedr_model::Dag,
        counts: &[(String, schedr_model::TaskId, u32)],
    ) -> Vec<Self> {
        let mut limits = Vec::new();
        if let Some(value) = dag.max_active_tasks {
            limits.push(Self {
                limit: "max_active_tasks".to_owned(),
                task_id: None,
                value,
                running: counts.iter().map(|c| c.2).sum(),
            });
        }
        for task in &dag.tasks {
            let of_task = || counts.iter().filter(|c| c.1 == task.id).map(|c| c.2);
            if let Some(value) = task.settings.max_active {
                limits.push(Self {
                    limit: "max_active".to_owned(),
                    task_id: Some(task.id.to_string()),
                    value,
                    running: of_task().sum(),
                });
            }
            if let Some(value) = task.settings.max_active_per_run {
                limits.push(Self {
                    limit: "max_active_per_run".to_owned(),
                    task_id: Some(task.id.to_string()),
                    value,
                    running: of_task().max().unwrap_or(0),
                });
            }
        }
        limits
    }
}

/// Why a DAG is held: its file's import error. The error is the **file's**, so every DAG of
/// the file is held (decision 72.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct HeldView {
    /// What happened and what to do, for people: that the file failed (not only this DAG),
    /// why, and how to fix it.
    pub reason: String,
    /// The file, relative to its root.
    pub path: String,
    /// The error's exception class name, e.g. `ModuleNotFoundError`.
    pub exception: String,
    /// The error's message.
    pub message: String,
}

impl DagView {
    /// The view of `dag`, held if its file is among `held` ([`Held::by_file`] of the current
    /// import errors).
    #[must_use]
    pub fn of(dag: &StoredDag, held: &HashMap<(String, String), Held>) -> Self {
        let current = dag.current.as_ref().map(|c| &c.dag);
        Self {
            dag_id: dag.dag_id.to_string(),
            trigger_state: dag.paused.map(|paused| {
                if paused {
                    TriggerState::Paused
                } else {
                    TriggerState::Active
                }
            }),
            location: current.map(|d| (&d.location).into()),
            conflict: dag
                .conflict
                .as_ref()
                .map(|places| places.iter().map(Into::into).collect()),
            trigger: current.and_then(|d| serde_json::to_value(&d.trigger).ok()),
            description: current.and_then(|d| d.description.clone()),
            tags: current.map(|d| d.tags.clone()).unwrap_or_default(),
            held: current.and_then(|d| Held::of(d, held)).map(|h| HeldView {
                reason: h.reason(dag.dag_id.as_str()),
                path: h.path,
                exception: h.exception,
                message: mask_text(&h.message),
            }),
            limits: Vec::new(),
            params: Vec::new(),
            warnings: Vec::new(),
            messages: current.map(MessagesView::of).unwrap_or_default(),
            parcels: current.map(ParcelsView::of).unwrap_or_default(),
        }
    }
}

/// The DAGs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct DagList {
    /// Every DAG not removed, in ID order (a page of them when asked for one).
    pub dags: Vec<DagView>,
    /// What follows a page asked for (none for the whole list).
    #[serde(default, flatten, skip_serializing_if = "Option::is_none")]
    pub ahead: Option<Ahead>,
}

/// Which DAGs to list: every one, or a page of them (M5.2j).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct DagsQuery {
    /// The page, from 1 (decision 517). With neither it nor `limit`, every DAG.
    #[serde(default)]
    pub page: Option<u32>,
    /// At most this many a page (default 50, at most 500).
    #[serde(default)]
    pub limit: Option<u32>,
}

/// A run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RunView {
    /// Its ID (a UUIDv7).
    pub run_id: String,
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
    pub parent_run_id: Option<String>,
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
const fn unmapped() -> i32 {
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

/// An attempt of a task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct AttemptView {
    /// Its ID.
    pub attempt_id: String,
    /// Its try number.
    pub try_number: u32,
    /// The worker it ran on.
    pub worker_id: Option<String>,
    /// How it ended (`success`, `failed`, `timed_out`, ...); none while it runs.
    pub status: Option<String>,
    /// The process's exit code.
    pub exit_code: Option<i32>,
    /// The error kind schedr recognised.
    pub error_kind: Option<String>,
    /// The structured error summary (exception, message, traceback).
    #[schema(value_type = Option<Object>)]
    pub error_summary: Option<serde_json::Value>,
    /// When it was assigned.
    pub assigned_at: Timestamp,
    /// When the worker started it.
    pub started_at: Option<Timestamp>,
    /// When it ended.
    pub ended_at: Option<Timestamp>,
    /// How long it ran, measured by the worker (the timestamps come from the master's wall
    /// clock, so don't subtract them); none while it runs or for attempts ended by the master.
    pub duration_ms: Option<u64>,
    /// The peak memory of its processes, sampled by the worker (about once a second); none
    /// when it wasn't measured.
    pub peak_memory_bytes: Option<u64>,
    /// How the worker started it: `spawn` (a new process: an interpreter for a Python task,
    /// the command for a command task) or `fork` (from the fork server); none until the
    /// worker reported its start.
    pub start_method: Option<String>,
    /// What its process used, with the children it reaped (its parent's view at its exit);
    /// none while it runs, when the worker couldn't read it, or for attempts ended by the
    /// master.
    pub usage: Option<UsageView>,
    /// Whether its process dumped core (ended by a signal).
    pub core_dumped: bool,
    /// Its cleanup; none for a task without one.
    #[serde(default)]
    pub cleanup: Option<CleanupView>,
    /// The run a `TriggerDagOperator`'s attempt started (no worker runs it).
    #[serde(default)]
    pub chained_run_id: Option<String>,
    /// The statuses it reported, oldest first (an extension task's phases; decision 513):
    /// at most 100, the first and the latest kept.
    #[serde(default)]
    pub statuses: Vec<AttemptStatusView>,
    /// The links it reported (a pod's page, a console), at most 10.
    #[serde(default)]
    pub links: Vec<AttemptLinkView>,
}

/// A status an attempt reported.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct AttemptStatusView {
    /// When its worker got it.
    pub at: Timestamp,
    /// Its phase.
    pub phase: String,
    /// More about it.
    pub message: Option<String>,
    /// How far along, 0 to 1.
    pub progress: Option<f64>,
}

/// A link an attempt reported.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AttemptLinkView {
    /// What it links to.
    pub label: String,
    /// Its URL, http or https.
    pub url: String,
}

/// An attempt's cleanup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CleanupView {
    /// How it ended (`ok`, `failed`, `worker_lost`, `not_needed`); none until it has.
    pub result: Option<String>,
    /// The tries it made.
    pub tries: Option<u32>,
    /// How long its tries ran, measured by the worker.
    pub duration_ms: Option<u64>,
    /// The error kind of its last failed try.
    pub error_kind: Option<String>,
    /// The structured error summary of its last failed try.
    #[schema(value_type = Option<Object>)]
    pub error_summary: Option<serde_json::Value>,
    /// How many times it moved to another worker (`cleanup_anywhere`).
    pub moves: u32,
    /// The handles the attempt registered (`{"handle_type": ..., "value": ...}`), masked, in
    /// order.
    #[schema(value_type = Vec<Object>)]
    pub handles: Vec<serde_json::Value>,
}

/// What an attempt's process used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct UsageView {
    /// CPU time in user mode, in microseconds.
    pub user_cpu_micros: u64,
    /// CPU time in the kernel, in microseconds.
    pub system_cpu_micros: u64,
    /// The peak resident set size, in bytes; for a forked process it includes the pages it
    /// shares with the fork server (`peak_memory_bytes`, the watchdog's PSS, doesn't); none
    /// for a spawned process (its memory is gone when the worker reads it).
    pub peak_rss_bytes: Option<u64>,
    /// Page faults that needed I/O.
    pub major_faults: u64,
    /// Times it gave up the CPU (waiting for I/O or a lock), with its threads and reaped
    /// children; none for a spawned process (only its leader thread's could be read).
    pub voluntary_context_switches: Option<u64>,
    /// Times it was preempted; none as for `voluntary_context_switches`.
    pub involuntary_context_switches: Option<u64>,
}

impl From<&AttemptRecord> for AttemptView {
    fn from(attempt: &AttemptRecord) -> Self {
        Self {
            attempt_id: attempt.id.clone(),
            try_number: attempt.try_number,
            worker_id: attempt.worker_id.clone(),
            status: attempt.status.map(|s| s.to_string()),
            exit_code: attempt.exit_code,
            error_kind: attempt.error_kind.clone(),
            error_summary: attempt
                .error_summary
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok())
                .map(|mut summary| {
                    schedr_config::masked::mask(&mut summary);
                    summary
                }),
            assigned_at: attempt.assigned_at,
            started_at: attempt.started_at,
            ended_at: attempt.ended_at,
            duration_ms: attempt.duration_ms,
            peak_memory_bytes: attempt.peak_memory_bytes,
            start_method: attempt.start_method.clone(),
            usage: attempt.usage.map(|u| UsageView {
                user_cpu_micros: u.user_cpu_micros,
                system_cpu_micros: u.system_cpu_micros,
                peak_rss_bytes: u.peak_rss_bytes,
                major_faults: u.major_faults,
                voluntary_context_switches: u.voluntary_context_switches,
                involuntary_context_switches: u.involuntary_context_switches,
            }),
            core_dumped: attempt.core_dumped,
            cleanup: (!attempt.cleanup.is_empty()).then(|| CleanupView {
                result: attempt.cleanup.result.map(|r| r.to_string()),
                tries: attempt.cleanup.tries,
                duration_ms: attempt.cleanup.duration_ms,
                error_kind: attempt.cleanup.error_kind.clone(),
                error_summary: attempt
                    .cleanup
                    .error_summary
                    .as_deref()
                    .and_then(|s| serde_json::from_str(s).ok())
                    .map(|mut summary| {
                        schedr_config::masked::mask(&mut summary);
                        summary
                    }),
                moves: attempt.cleanup.moves,
                handles: attempt
                    .cleanup
                    .handles
                    .iter()
                    .map(|h| shown_handle(h))
                    .collect(),
            }),
            chained_run_id: attempt.chained_run_id.clone(),
            statuses: attempt
                .statuses
                .iter()
                // Masked by pattern too, as handles are (agy's review of M5.2i5).
                .map(|s| AttemptStatusView {
                    at: s.at,
                    phase: mask_text(&s.phase),
                    message: s.message.as_deref().map(mask_text),
                    progress: s.progress,
                })
                .collect(),
            links: attempt
                .links
                .iter()
                .map(|l| AttemptLinkView {
                    label: mask_text(&l.label),
                    url: mask_text(&l.url),
                })
                .collect(),
        }
    }
}

/// A stored handle as shown: masked as a task's data, by its field names and texts (the agent
/// masked only the secrets the attempt read); one that doesn't parse is shown as `{"unreadable": <text>}`,
/// masked, rather than left out.
fn shown_handle(stored: &str) -> serde_json::Value {
    let mut value = serde_json::from_str(stored)
        .unwrap_or_else(|_| serde_json::json!({ "unreadable": mask_text(stored) }));
    schedr_config::masked::mask_data(&mut value);
    value
}

/// A task's attempts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct AttemptList {
    /// Oldest first.
    pub attempts: Vec<AttemptView>,
}

/// A command: an action the master applies, then marks `applied` or `rejected`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CommandView {
    /// Its ID; poll `GET /api/v1/commands/{command_id}` for the decision.
    pub command_id: String,
    /// `trigger_run`, `cancel_run`, `pause_dag` or `unpause_dag`.
    pub kind: String,
    /// `pending`, `applied` or `rejected`.
    pub status: String,
    /// Why it was rejected.
    pub reason: Option<String>,
    /// What it produced when applied, e.g. `{"run_id": ...}` for a trigger.
    #[schema(value_type = Option<Object>)]
    pub result: Option<serde_json::Value>,
    /// Who asked for it.
    pub requested_by: String,
    /// When.
    pub requested_at: Timestamp,
    /// When the master decided it.
    pub decided_at: Option<Timestamp>,
}

impl From<&CommandRecord> for CommandView {
    fn from(command: &CommandRecord) -> Self {
        Self {
            command_id: command.id.clone(),
            kind: command.kind.clone(),
            status: serde_json::to_value(command.status)
                .ok()
                .and_then(|v| v.as_str().map(str::to_owned))
                .unwrap_or_default(),
            // A reason may quote a value given (a run's parameter, decision 134).
            reason: command
                .reason
                .as_deref()
                .map(schedr_config::masked::mask_text),
            result: command.result.clone(),
            requested_by: command.requested_by.clone(),
            requested_at: command.requested_at,
            decided_at: command.decided_at,
        }
    }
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

/// A backfill to create (`schedr runs backfill`, decisions 363, 364, 400-404): a run per fire
/// time of `[from, to]` with no successful, queued or running run, oldest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct BackfillRequest {
    /// The range's first moment (inclusive).
    pub from: Timestamp,
    /// Its last moment (inclusive); now if not given, and a later one ends at now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<Timestamp>,
    /// A run for every fire time of the range, not only the missing ones (`--all`).
    #[serde(default)]
    pub all: bool,
    /// Values for every run's parameters, as JSON, over the DAG's defaults; checked once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub params: Option<serde_json::Map<String, serde_json::Value>>,
    /// Count only: the command's result says what would be created, and nothing is.
    #[serde(default)]
    pub dry_run: bool,
}

/// A backfill's runs by state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct BackfillRunCounts {
    /// Waiting for `max_active_runs`, behind the other kinds of runs.
    pub queued: u32,
    /// Running.
    pub running: u32,
    /// Succeeded.
    pub success: u32,
    /// Failed.
    pub failed: u32,
    /// Cancelled.
    pub cancelled: u32,
}

/// A backfill (decision 403).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct BackfillView {
    /// Its ID (the command's that created it).
    pub backfill_id: String,
    /// Its DAG.
    pub dag_id: String,
    /// The range's first moment.
    pub from: Timestamp,
    /// Its last moment (now, when it was asked for one later).
    pub to: Timestamp,
    /// Whether every fire time got a run (`--all`).
    pub all: bool,
    /// Who asked for it.
    pub requested_by: String,
    /// When.
    pub created_at: Timestamp,
    /// The fire times of its range.
    pub fire_times: u32,
    /// How many of them got a run; the others were skipped.
    pub created_runs: u32,
    /// Its runs by state.
    pub runs: BackfillRunCounts,
    /// Whether some of its runs are queued or running: what cancelling it would cancel.
    pub unfinished: bool,
}

impl From<&BackfillRecord> for BackfillView {
    fn from(backfill: &BackfillRecord) -> Self {
        let mut runs = BackfillRunCounts::default();
        for (state, count) in &backfill.runs {
            let slot = match state {
                RunState::Queued => &mut runs.queued,
                RunState::Running => &mut runs.running,
                RunState::Success => &mut runs.success,
                RunState::Failed => &mut runs.failed,
                RunState::Cancelled => &mut runs.cancelled,
            };
            *slot += count;
        }
        Self {
            backfill_id: backfill.id.clone(),
            dag_id: backfill.dag_id.to_string(),
            from: backfill.range_from,
            to: backfill.range_to,
            all: backfill.all_fire_times,
            requested_by: backfill.requested_by.clone(),
            created_at: backfill.created_at,
            fire_times: backfill.fire_times,
            created_runs: backfill.created_runs,
            runs,
            unfinished: backfill.unfinished(),
        }
    }
}

/// A DAG's backfills, newest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct BackfillList {
    /// The backfills.
    pub backfills: Vec<BackfillView>,
}

/// A DAG's trigger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TriggerView {
    /// Its DAG.
    pub dag_id: String,
    /// Its function.
    pub trigger: String,
    /// `running`, `waiting` (for a free watcher slot or to start again), `stopped` (see
    /// `stopped_why`), `switched_off` or `paused` (its DAG's, or outside its `start` and `end`).
    pub state: String,
    /// The worker running it.
    pub worker: Option<String>,
    /// The last key acted on: what it starts from.
    pub bookmark: Option<String>,
    /// Why it isn't running although its DAG wants it: `back_pressure` or `returned`.
    pub stopped_why: Option<String>,
    /// Its errors in a row.
    pub failures: u32,
    /// Its last error.
    pub last_error: Option<String>,
    /// Not started again before this moment.
    pub not_before: Option<Timestamp>,
    /// When this run of it started.
    pub started_at: Option<Timestamp>,
    /// When it last found something.
    pub last_event_at: Option<Timestamp>,
    /// When a poke's call last ended.
    pub last_poked_at: Option<Timestamp>,
    /// When it was last started again for finding nothing for its `restart_if_idle`.
    pub last_restart_at: Option<Timestamp>,
    /// A running poke trigger none of whose calls has ended for over three times its `every`
    /// plus a heartbeat: its worker may hang; `schedr triggers restart` starts it again.
    #[serde(default)]
    pub stuck: bool,
    /// `@trigger(wait_for=...)` (decision 353): the run of the other DAG it is called for and
    /// hasn't ended well with yet; `schedr triggers skip` passes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub called_for: Option<String>,
    /// The run of it a worker has now (B272): its log is `GET .../trigger/runs/{instance}/log`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    /// While it waits: why the last worker given it wouldn't run it (`not placed on w1:
    /// extension `spark`: its service is starting`), placed again elsewhere or later. The
    /// worker's, not the trigger's failing: that is `last_error`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_placed: Option<String>,
}

/// The triggers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TriggerList {
    /// By DAG.
    pub triggers: Vec<TriggerView>,
}

/// An event a trigger found.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct EventView {
    /// Its name, for an `EventNamed`'s (what a prefix matched); none for a trigger function's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Its key.
    pub key: String,
    /// Its data, JSON of any kind.
    pub data: serde_json::Value,
    /// When it happened, if it said.
    pub at: Option<Timestamp>,
    /// When the master got it.
    pub received_at: Timestamp,
    /// Where a message came from (decision note 75); none for an event posted here or one a
    /// trigger function found.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub message: Option<schedr_model::MessageOrigin>,
}

/// An event to post (`POST /api/v1/events`, decision 354).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct PostEventRequest {
    /// Its name: ASCII letters, digits, `_`, `-` and `.` (between non-empty segments), at most
    /// 200 bytes.
    pub name: String,
    /// Its key: a trigger starts one run per key, a waiting step matches its own key.
    pub key: String,
    /// Its data, JSON of any kind; `null` if not given.
    #[serde(default)]
    pub data: serde_json::Value,
    /// When it happened; now if not given. A run it starts is planned for it.
    #[serde(default)]
    pub at: Option<Timestamp>,
}

/// An event posted through the API.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct NamedEventView {
    /// Its ID.
    pub id: String,
    /// Its name.
    pub name: String,
    /// Its key.
    pub key: String,
    /// Its data, masked as an output is.
    pub data: serde_json::Value,
    /// When it happened.
    pub at: Timestamp,
    /// When it was posted.
    pub posted_at: Timestamp,
    /// Who posted it.
    pub posted_by: String,
    /// Posted in this deployment, not a message (decision note 65).
    pub local: bool,
    /// From this deployment's side: posted here, or a message of its postman's own federation
    /// (decision note 75).
    pub own: bool,
    /// A verified message's federation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub federation: Option<String>,
    /// A verified message's sender.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender: Option<String>,
}

/// A message sent to other deployments, as the outbox holds it (decision 543).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SentMessageView {
    /// Its envelope ID.
    pub id: String,
    /// Its event's name.
    pub name: String,
    /// Its event's key.
    pub key: String,
    /// Its event's data.
    pub data: serde_json::Value,
    /// When its event happened.
    pub at: Timestamp,
    /// When it was sent.
    pub sent_at: Timestamp,
}

/// Posted events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct NamedEventList {
    /// Newest posted first.
    pub events: Vec<NamedEventView>,
}

/// A trigger's events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct EventList {
    /// Newest received first.
    pub events: Vec<EventView>,
}

/// Connections to check on a worker (`schedr connections check`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CheckConnectionsRequest {
    /// The root; every root with connections if not given.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    /// One connection; all of the root's if not given.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The worker to run it on; one the master picks if not given.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<String>,
}

/// A connection to test on a worker (`schedr connections test`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct TestConnectionRequest {
    /// Its root; the one root defining it if not given.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    /// The worker to run it on; one the master picks if not given.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<String>,
    /// How long it may take, in milliseconds: `[webserver] connection_test_timeout` if not given.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

/// Pausing a DAG.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct PauseRequest {
    /// Also cancel its queued and running runs.
    #[serde(default)]
    pub cancel_runs: bool,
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

/// The commands about a run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CommandList {
    /// Oldest first.
    pub commands: Vec<CommandView>,
}

/// Which part of a log to read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct LogQuery {
    /// The first byte wanted (0 by default): the `next` of the previous part, to follow a log.
    #[serde(default)]
    pub from: Option<u64>,
    /// At most this many bytes (1 MiB by default; between 4 bytes, one character, and that).
    #[serde(default)]
    pub limit: Option<u64>,
    /// The instance of a mapped task, from 0 (required for one).
    #[serde(default)]
    pub map_index: Option<i32>,
}

/// A part of an attempt's log, read from the worker that ran it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct LogChunk {
    /// The attempt.
    pub attempt_id: String,
    /// Its try number.
    pub try_number: u32,
    /// The worker it ran on (and that answered).
    pub worker_id: String,
    /// The first byte of `content`: the one asked for, or past it, at the start of the next
    /// line, when that one is inside a line.
    pub from: u64,
    /// Where the next part starts: the byte after `content`, or past it, after the part of
    /// a line longer than a part that isn't shown.
    pub next: u64,
    /// The log's size when it was read.
    pub size: u64,
    /// Whether the attempt still runs (its log may grow).
    pub running: bool,
    /// The log's text, whole lines only (a running attempt's last line once it ends), with
    /// its secrets masked: a password in an address, a value after a name like `password=`
    /// (invalid UTF-8 replaced by `U+FFFD`). A line longer than the part asked for is shown
    /// to its last whitespace in it, then `… (the rest of this line is not shown: it is over
    /// N bytes)`, its rest passed over.
    pub content: String,
}

/// The query of a trigger run's log: as [`LogQuery`], with no mapped instance.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct TriggerLogQuery {
    /// The first byte wanted (0 by default): the `next` of the previous part, to follow a log.
    #[serde(default)]
    pub from: Option<u64>,
    /// At most this many bytes (1 MiB by default; between 4 bytes, one character, and that).
    #[serde(default)]
    pub limit: Option<u64>,
}

/// One run of a DAG's trigger on a worker (B272): where its log is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TriggerRunView {
    /// The instance it ran as: its log's name on the worker.
    pub instance_id: String,
    /// The worker that ran it.
    pub worker_id: String,
    /// When it was given to the worker.
    pub started_at: Timestamp,
    /// When it ended; `None` while it runs.
    pub ended_at: Option<Timestamp>,
    /// Why it ended, if it failed.
    pub error: Option<String>,
}

/// A DAG's trigger runs, the newest first (the master keeps the newest 20 by default).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TriggerRunList {
    /// The runs.
    pub runs: Vec<TriggerRunView>,
}

/// A part of a trigger run's log, read from the worker that ran it, masked as a task's log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TriggerLogChunk {
    /// Its DAG.
    pub dag_id: String,
    /// The trigger run.
    pub instance_id: String,
    /// The worker it ran on (and that answered).
    pub worker_id: String,
    /// The first byte of `content` (see [`LogChunk::from`]).
    pub from: u64,
    /// Where the next part starts (see [`LogChunk::next`]).
    pub next: u64,
    /// The log's size when it was read.
    pub size: u64,
    /// Whether the trigger still runs there (its log may grow).
    pub running: bool,
    /// The log's text, as [`LogChunk::content`].
    pub content: String,
}

/// A worker in the registry (kept after it is gone, so its logs can be found).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerView {
    /// Its ID.
    pub worker_id: String,
    /// `active`, `draining`, `disconnected`, `offline` or `lost`.
    pub state: String,
    /// The incarnation of its agent process it last registered with.
    pub incarnation_id: String,
    /// The queues it serves.
    pub queues: Vec<String>,
    /// Its task slots.
    pub slots: u32,
    /// Its tasks still running, against `slots` (its wait steps apart).
    pub running: u32,
    /// Its wait steps still running, against `watcher_slots` (0 from an older webserver).
    #[serde(default)]
    pub running_wait_steps: u32,
    /// Its schedr version.
    pub schedr_version: String,
    /// Its protocol version (`major.minor`).
    pub protocol_version: String,
    /// Where its log endpoint listens (where a gone worker's logs were served).
    pub log_endpoint: String,
    /// When it last registered.
    pub registered_at: Timestamp,
    /// The last sign of life the master recorded (at most once per heartbeat interval).
    pub last_heartbeat_at: Timestamp,
    /// When it went offline or was lost.
    pub offline_at: Option<Timestamp>,
    /// Drained for maintenance (`schedr workers drain`): no new tasks until resumed.
    pub drained: bool,
    /// What is wrong with it now, as it last reported (e.g. a disabled fork server).
    #[serde(default)]
    pub warnings: Vec<WarningView>,
    /// The master it registered with last (a master's ID, as on `GET /api/v1/deployment`):
    /// kept while it is disconnected; none from an older agent's registration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub master_id: Option<String>,
    /// Its slots for wait steps.
    #[serde(default)]
    pub watcher_slots: u32,
    /// The processes running its wait steps, as its last heartbeat said (decision 343), and
    /// code sets whose hosts were lost.
    #[serde(default)]
    pub watcher_hosts: Vec<WatcherHostView>,
    /// Its memory as it last said (M5.1j, the Workers page's Memory column); none from an
    /// older worker, or one that hasn't said yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<WorkerMemoryView>,
}

/// A worker's memory, as it last said (at most a minute old while it heartbeats).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerMemoryView {
    /// Its whole memory, in bytes: the agent, its fork servers, wait step hosts and running
    /// tasks.
    pub whole_bytes: u64,
    /// Its running tasks' together.
    pub tasks_bytes: u64,
    /// Its container's memory; none outside a cgroup v2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_bytes: Option<u64>,
    /// Its container's limit; none when unlimited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_limit_bytes: Option<u64>,
}

impl From<&schedr_model::usage::WorkerUsage> for WorkerMemoryView {
    fn from(usage: &schedr_model::usage::WorkerUsage) -> Self {
        Self {
            whole_bytes: usage
                .process
                .resident_bytes
                .saturating_add(usage.fork_servers_bytes)
                .saturating_add(usage.watcher_hosts_bytes)
                .saturating_add(usage.services_bytes)
                .saturating_add(usage.tasks_bytes),
            tasks_bytes: usage.tasks_bytes,
            container_bytes: usage.process.container_bytes,
            container_limit_bytes: usage.process.container_limit_bytes,
        }
    }
}

/// A process running a worker's wait steps, or a code set whose hosts were lost.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WatcherHostView {
    /// The code it runs: its folders' names, the copies' hashes.
    pub code: String,
    /// The wait steps on it (none: no host runs this code now).
    pub wait_steps: u32,
    /// Its process's threads, the wait steps' among them.
    pub threads: u32,
    /// Those a wait step is tied to: running its `to_thread` calls, or started by it. The rest
    /// of the process, a library's pools among them, can't be told apart.
    pub tied_threads: u32,
    /// The memory it uses.
    pub memory_bytes: u64,
    /// Hosts of this code lost since the agent started: crashes and memory kills.
    pub hosts_lost: u64,
}

/// Something wrong with a worker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WarningView {
    /// What kind: `fork_server_disabled`.
    pub kind: String,
    /// The interpreter it concerns; empty if none.
    pub interpreter: String,
    /// What it means for tasks.
    pub message: String,
}

impl From<&WorkerRecord> for WorkerView {
    fn from(worker: &WorkerRecord) -> Self {
        Self {
            worker_id: worker.id.clone(),
            state: worker.state.to_string(),
            incarnation_id: worker.incarnation.clone(),
            queues: worker.queues.clone(),
            slots: worker.slots,
            running: worker.running,
            running_wait_steps: worker.running_wait_steps,
            schedr_version: worker.schedr_version.clone(),
            protocol_version: worker.protocol_version.clone(),
            log_endpoint: worker.log_endpoint.clone(),
            registered_at: worker.registered_at,
            last_heartbeat_at: worker.last_heartbeat_at,
            offline_at: worker.offline_at,
            drained: worker.drained,
            warnings: worker
                .warnings
                .iter()
                .map(|w| WarningView {
                    kind: w.kind.clone(),
                    interpreter: w.interpreter.clone(),
                    message: mask_text(&w.message),
                })
                .collect(),
            master_id: None,
            memory: None,
            watcher_slots: worker.watcher_slots,
            watcher_hosts: worker
                .watcher_hosts
                .iter()
                .map(|host| WatcherHostView {
                    code: host.code.clone(),
                    wait_steps: host.wait_steps,
                    threads: host.threads,
                    tied_threads: host.tied_threads,
                    memory_bytes: host.memory_bytes,
                    hosts_lost: host.hosts_lost,
                })
                .collect(),
        }
    }
}

/// The deployment this webserver serves, as nodes (decisions 121-123): its own, its masters
/// (leader and standbys) and its workers, each with its effective configuration, masked by the
/// node itself before it left its process (no secret in clear).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct DeploymentView {
    /// The webserver answering (one of the deployment's, if it has several).
    pub webserver: NodeView,
    /// The masters heard from lately: the leader (the lease's holder) first.
    pub masters: Vec<MasterView>,
    /// Every worker the master has seen, gone ones included.
    pub workers: Vec<WorkerNodeView>,
    /// Who this request was made as, as the webserver sees it (`anonymous` without
    /// authentication; the person the web UI passed on, from the UI).
    pub user: String,
    /// The postmen fetching its outbox (decision notes 80 and 94): the page links it to each.
    #[serde(default)]
    pub postmen: Vec<PostmanSeenView>,
    /// Each copy's latest report of its postman (decision notes 90 and 94).
    #[serde(default)]
    pub postman_reports: Vec<PostmanReportView>,
    /// When its outbox's oldest message was sent; none while empty (decision note 83).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox_oldest: Option<Timestamp>,
}

/// A postman fetching a deployment's outbox, as its lease says (decision note 80).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PostmanSeenView {
    /// Its id (`[postman] id`).
    pub postman: String,
    /// The copy holding its lease.
    pub holder: String,
    /// Its federation, as it said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub federation: Option<String>,
    /// Its version, as it said.
    pub version: String,
    /// When it last fetched.
    pub seen_at: Timestamp,
}

/// A copy's latest report of its postman (decision notes 90, 94 and 95).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PostmanReportView {
    /// The postman's id.
    pub postman: String,
    /// The copy that sent it.
    pub copy: String,
    /// When it came.
    pub received_at: Timestamp,
    /// The postman's federation, as the copy said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub federation: Option<String>,
    /// The postman's version.
    pub version: String,
    /// The report.
    pub report: crate::messages::PostmanReport,
}

/// A process of the deployment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct NodeView {
    /// The process (shared by a master and a worker in standalone).
    pub process_id: String,
    /// Its host.
    pub host: String,
    /// Its schedr version.
    pub schedr_version: String,
    /// Its effective configuration, masked.
    #[schema(value_type = Object)]
    pub config: serde_json::Value,
    /// What its process uses (decision 463): the webserver's now, a master's as its row last
    /// said; none when not known (no `/proc`, an older node).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<NodeUsageView>,
}

/// A schedr process's memory and CPU, and its container's (decision 463).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct NodeUsageView {
    /// Resident memory, in bytes.
    pub resident_bytes: u64,
    /// CPU time used (user and system) since it started, in seconds.
    pub cpu_seconds: f64,
    /// Its cgroup's memory now; none outside a cgroup v2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_bytes: Option<u64>,
    /// Its container's memory limit; none when unlimited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_limit_bytes: Option<u64>,
}

impl From<schedr_model::usage::NodeUsage> for NodeUsageView {
    fn from(usage: schedr_model::usage::NodeUsage) -> Self {
        Self {
            resident_bytes: usage.resident_bytes,
            cpu_seconds: usage.cpu_seconds,
            container_bytes: usage.container_bytes,
            container_limit_bytes: usage.container_limit_bytes,
        }
    }
}

/// A worker's memory by part (decision 463), as it last said (written at most once a minute).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct WorkerUsageView {
    /// The agent's own process (in standalone the master's and the webserver's too).
    pub process: NodeUsageView,
    /// Its fork servers', together.
    pub fork_servers_bytes: u64,
    /// Its wait step hosts', together.
    pub watcher_hosts_bytes: u64,
    /// Its extensions' services', together (0 from an older worker or webserver).
    #[serde(default)]
    pub services_bytes: u64,
    /// Its running tasks', together.
    pub tasks_bytes: u64,
    /// The largest of them, largest first.
    #[serde(default)]
    pub largest_tasks: Vec<TaskMemoryView>,
}

/// A running task's memory, named.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TaskMemoryView {
    /// The attempt.
    pub attempt_id: String,
    /// Its DAG.
    pub dag_id: String,
    /// Its run.
    pub run_id: String,
    /// Its task.
    pub task_id: String,
    /// Its map index; none for an unmapped task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub map_index: Option<u32>,
    /// Its memory, in bytes.
    pub bytes: u64,
}

impl From<schedr_model::usage::WorkerUsage> for WorkerUsageView {
    fn from(usage: schedr_model::usage::WorkerUsage) -> Self {
        Self {
            process: usage.process.into(),
            fork_servers_bytes: usage.fork_servers_bytes,
            watcher_hosts_bytes: usage.watcher_hosts_bytes,
            services_bytes: usage.services_bytes,
            tasks_bytes: usage.tasks_bytes,
            largest_tasks: usage
                .largest_tasks
                .into_iter()
                .map(TaskMemoryView::from)
                .collect(),
        }
    }
}

impl From<schedr_model::usage::TaskMemory> for TaskMemoryView {
    fn from(t: schedr_model::usage::TaskMemory) -> Self {
        Self {
            attempt_id: t.attempt_id,
            dag_id: t.dag_id,
            run_id: t.run_id,
            task_id: t.task_id,
            map_index: t.map_index,
            bytes: t.bytes,
        }
    }
}

/// Samples of each process over a range (decisions 464, 465), in buckets: the Metrics page's
/// charts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct SampleSeriesList {
    /// The range asked: `1h`, `24h`, `7d` or `30d`.
    pub range: String,
    /// Each point's width, in seconds.
    pub step_s: u32,
    /// The range's start (the first bucket's).
    pub from: Timestamp,
    /// Its end: when it was asked.
    pub to: Timestamp,
    /// Each process sampled in it, by ID.
    pub processes: Vec<ProcessSamplesView>,
    /// The minutes the deployment was sampled in each bucket (asked for every process): a
    /// deployment's total in a bucket is its processes' averages weighted by their minutes over
    /// these, so a process replaced within a bucket isn't counted twice.
    #[serde(default)]
    pub coverage: Vec<CoverageView>,
}

/// The minutes the deployment was sampled in a bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CoverageView {
    /// The bucket's start.
    pub at: Timestamp,
    /// Its minutes in which any process was sampled.
    pub minutes: u32,
}

/// A process's points over a range.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct ProcessSamplesView {
    /// The process.
    pub process_id: String,
    /// What it runs (`master`, `worker`, `webserver`), each with its node's ID, as sampled
    /// last.
    pub roles: BTreeMap<String, String>,
    /// Its buckets with samples, oldest first.
    pub points: Vec<SamplePointView>,
    /// Its container's memory limit as its latest sample says; none when unlimited (or not
    /// in a container).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_limit: Option<u64>,
    /// A worker's memory by part and its largest tasks, as sampled last (within a few
    /// minutes); none for another process.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parts: Option<WorkerPartsView>,
    /// Whether it has ended: no sample within three of the master's sample intervals before
    /// the samples were asked for (stopped, restarted as a new process, or lost).
    #[serde(default)]
    pub ended: bool,
}

/// A bucket of a process's samples: averages and peaks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct SamplePointView {
    /// The bucket's start.
    pub at: Timestamp,
    /// Resident memory, in bytes, on average: the process itself.
    pub resident_avg: u64,
    /// The highest.
    pub resident_peak: u64,
    /// Its whole memory, in bytes, on average: itself and, for a worker, its fork servers,
    /// wait step hosts and running tasks.
    pub memory_avg: u64,
    /// The highest.
    pub memory_peak: u64,
    /// The minutes this process was sampled in the bucket: its averages' weight in a
    /// deployment's total (see [`SampleSeriesList::coverage`]).
    pub minutes: u32,
    /// Cores used, on average; none before a second sample.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_avg: Option<f64>,
    /// The highest minute's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_peak: Option<f64>,
    /// Its container's memory, on average; none outside a cgroup v2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_avg: Option<u64>,
    /// The highest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_peak: Option<u64>,
    /// Its container's highest limit in the bucket; none when unlimited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_limit: Option<u64>,
    /// A worker's parts on average over the bucket's minutes (0 where it ran no worker).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parts: Option<PartsPointView>,
}

/// A worker's memory by part in a bucket, on average.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PartsPointView {
    /// Its fork servers'.
    pub fork_servers_bytes: u64,
    /// Its wait step hosts'.
    pub watcher_hosts_bytes: u64,
    /// Its extensions' services' (0 from an older webserver).
    #[serde(default)]
    pub services_bytes: u64,
    /// Its running tasks'.
    pub tasks_bytes: u64,
}

/// A worker's memory by part and its largest tasks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct WorkerPartsView {
    /// When sampled.
    pub at: Timestamp,
    /// Its fork servers', together.
    pub fork_servers_bytes: u64,
    /// Its wait step hosts', together.
    pub watcher_hosts_bytes: u64,
    /// Its extensions' services', together (0 from an older worker or webserver).
    #[serde(default)]
    pub services_bytes: u64,
    /// Its running tasks', together.
    pub tasks_bytes: u64,
    /// The largest of them, largest first.
    #[serde(default)]
    pub largest_tasks: Vec<TaskMemoryView>,
}

/// Every process's memory together over a range (decision 462's sparkline).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct MemoryTotals {
    /// Each point's width, in seconds.
    pub step_s: u32,
    /// The range's start.
    pub from: Timestamp,
    /// Its end: when it was asked.
    pub to: Timestamp,
    /// The whole memory, in bytes, of each bucket with samples, oldest first: the
    /// average of its minutes'.
    pub points: Vec<MemoryPointView>,
}

/// A bucket's total memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct MemoryPointView {
    /// The bucket's start.
    pub at: Timestamp,
    /// Every process's whole memory together, in bytes.
    pub resident: u64,
}

/// A problem a node has now (decision 129): shown on its node, yellow for a warning, red for
/// an error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ProblemView {
    /// An error; a warning otherwise.
    pub error: bool,
    /// What it is, for people.
    pub message: String,
}

impl From<schedr_db::nodes::NodeProblem> for ProblemView {
    fn from(problem: schedr_db::nodes::NodeProblem) -> Self {
        Self {
            error: problem.error,
            message: mask_text(&problem.message),
        }
    }
}

/// A master, leading or standing by.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct MasterView {
    /// Its ID: the lease holder it takes the lease as.
    pub master_id: String,
    /// `leader` (it holds the lease) or `standby`.
    pub role: String,
    /// Where it runs, and its configuration.
    #[serde(flatten)]
    pub node: NodeView,
    /// When it started.
    pub started_at: Timestamp,
    /// When it was last heard from (it writes its row every 10 s).
    pub heard_at: Timestamp,
    /// Its problems as it last wrote them: its lease renewed late, a round failing, its
    /// command notifications failing.
    #[serde(default)]
    pub problems: Vec<ProblemView>,
}

/// A worker as a node of the deployment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct WorkerNodeView {
    /// Its ID.
    pub worker_id: String,
    /// `active`, `draining`, `disconnected`, `offline` or `lost`.
    pub state: String,
    /// Its schedr version.
    pub schedr_version: String,
    /// The master it registered with last; none from an older agent.
    pub master_id: Option<String>,
    /// The process it runs in; none from an older agent.
    pub process_id: Option<String>,
    /// Its effective configuration, masked; none from an older agent.
    #[schema(value_type = Option<Object>)]
    pub config: Option<serde_json::Value>,
    /// The queues it serves.
    #[serde(default)]
    pub queues: Vec<String>,
    /// Its task slots (decision 462; 0 from an older webserver).
    #[serde(default)]
    pub slots: u32,
    /// Its tasks still running, against `slots` (its wait steps apart).
    #[serde(default)]
    pub running: u32,
    /// Its watcher slots, for wait steps.
    #[serde(default)]
    pub watcher_slots: u32,
    /// Its wait steps still running, against `watcher_slots`.
    #[serde(default)]
    pub running_wait_steps: u32,
    /// What it uses, by part, as it last said (decision 463); none from an older worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<WorkerUsageView>,
    /// Its problems now: lost or offline (errors), what it reports wrong, the import errors
    /// of files it parsed (warnings).
    #[serde(default)]
    pub problems: Vec<ProblemView>,
}

impl From<schedr_db::nodes::MasterRecord> for MasterView {
    fn from(master: schedr_db::nodes::MasterRecord) -> Self {
        Self {
            master_id: master.master_id,
            role: if master.leading { "leader" } else { "standby" }.to_owned(),
            node: NodeView {
                process_id: master.process_id,
                host: master.host,
                schedr_version: master.schedr_version,
                config: master.config,
                usage: master.usage.map(NodeUsageView::from),
            },
            started_at: master.started_at,
            heard_at: master.heard_at,
            problems: master.problems.into_iter().map(ProblemView::from).collect(),
        }
    }
}

/// A file of a DAG root's current code that failed to import (decision 66).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ImportErrorView {
    /// The DAG root.
    pub root: String,
    /// The file, relative to the root.
    pub path: String,
    /// The root's content hash that was parsed.
    pub content_hash: String,
    /// When it was parsed.
    pub parsed_at: Timestamp,
    /// The worker that parsed it.
    pub worker_id: String,
    /// The master that stored the parse; none when not known (stored before it was kept).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub master_id: Option<String>,
    /// That worker's schedr version.
    pub schedr_version: String,
    /// The exception's class name (`ParseTimeout`, `RunnerDied` or `ParseResultTooLarge` when
    /// the worker stopped the file; `InvalidDag` when the master refused a DAG).
    pub exception: String,
    /// The message.
    pub message: String,
    /// The traceback's last lines.
    pub traceback: String,
}

impl From<&schedr_db::dags::ImportErrorRecord> for ImportErrorView {
    fn from(record: &schedr_db::dags::ImportErrorRecord) -> Self {
        Self {
            root: record.root.clone(),
            path: record.path.clone(),
            content_hash: record.content_hash.clone(),
            parsed_at: record.parsed_at,
            worker_id: record.worker_id.clone(),
            master_id: record.master_id.clone(),
            schedr_version: record.schedr_version.clone(),
            exception: record.error.exception.clone(),
            message: mask_text(&record.error.message),
            traceback: mask_text(&record.error.traceback),
        }
    }
}

/// The import errors of each DAG root's current code.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ImportErrorList {
    /// By root, then path.
    pub errors: Vec<ImportErrorView>,
}

/// Each DAG root's connections, in its current code (decision 211): what the UI lists, never
/// a value.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ConnectionList {
    /// By root.
    pub roots: Vec<RootConnections>,
}

/// One root's connections.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RootConnections {
    /// The DAG root.
    pub root: String,
    /// By name: those its files define, and those its tasks declare without one.
    pub connections: Vec<ConnectionInfo>,
}

/// A connection, as its root's current parse records it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ConnectionInfo {
    /// Its name.
    pub name: String,
    /// A typed connection's type (`http`, `ssh`, `mongo`, `sql`, `generic`); none for a
    /// `@connection` function, or one that can't be used.
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// The file defining it, relative to the root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    /// Why it can't be used: defined twice, invalid, or defined nowhere (a task declares it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused: Option<String>,
    /// The DAGs whose tasks declare it, by DAG.
    #[serde(default)]
    pub used_by: Vec<ConnectionUse>,
}

/// The tasks of one DAG declaring a connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ConnectionUse {
    /// The DAG.
    pub dag_id: String,
    /// Its tasks declaring it, in the DAG's order.
    pub tasks: Vec<String>,
}

impl ConnectionList {
    /// The list of each root's `registries` (root to its current parse's), with the tasks of
    /// `dags` (their current versions, those not removed) declaring each.
    #[must_use]
    pub fn of(
        registries: &std::collections::BTreeMap<String, schedr_model::connection::Registry>,
        dags: &[StoredDag],
    ) -> Self {
        use std::collections::BTreeMap;
        // Root, then connection, then DAG: its tasks.
        let mut uses: BTreeMap<&str, BTreeMap<&str, BTreeMap<String, Vec<String>>>> =
            BTreeMap::new();
        for dag in dags.iter().filter(|d| !d.removed) {
            let Some(current) = &dag.current else {
                continue;
            };
            let root = current.dag.location.root.as_str();
            for task in &current.dag.tasks {
                for name in &task.connections {
                    uses.entry(root)
                        .or_default()
                        .entry(name.as_str())
                        .or_default()
                        .entry(dag.dag_id.to_string())
                        .or_default()
                        .push(task.id.to_string());
                }
            }
        }
        let empty = schedr_model::connection::Registry::default();
        let mut roots: Vec<&str> = registries.keys().map(String::as_str).collect();
        roots.extend(uses.keys().filter(|r| !registries.contains_key(**r)));
        roots.sort_unstable();
        roots.dedup();
        let mut list = Self::default();
        for root in roots {
            let registry = registries.get(root).unwrap_or(&empty);
            let declared = uses.get(root);
            let mut names: Vec<&str> = registry.names().map(String::as_str).collect();
            names.extend(declared.into_iter().flat_map(|d| d.keys().copied()));
            names.sort_unstable();
            names.dedup();
            if names.is_empty() {
                continue;
            }
            let connections = names
                .into_iter()
                .map(|name| {
                    let found = registry.get(name);
                    ConnectionInfo {
                        name: name.to_owned(),
                        kind: found
                            .as_ref()
                            .ok()
                            .and_then(|def| def.kind)
                            .map(connection_type),
                        file: registry.files.get(name).cloned(),
                        refused: found.err(),
                        used_by: declared
                            .and_then(|d| d.get(name))
                            .map(|by_dag| {
                                by_dag
                                    .iter()
                                    .map(|(dag_id, tasks)| ConnectionUse {
                                        dag_id: dag_id.clone(),
                                        tasks: tasks.clone(),
                                    })
                                    .collect()
                            })
                            .unwrap_or_default(),
                    }
                })
                .collect();
            list.roots.push(RootConnections {
                root: root.to_owned(),
                connections,
            });
        }
        list
    }
}

/// A connection type as the DAG JSON writes it.
fn connection_type(kind: schedr_model::connection::ConnectionType) -> String {
    use schedr_model::connection::ConnectionType;
    match kind {
        ConnectionType::Http => "http",
        ConnectionType::Ssh => "ssh",
        ConnectionType::Mongo => "mongo",
        ConnectionType::Sql => "sql",
        ConnectionType::Generic => "generic",
        ConnectionType::Schedr => "schedr",
    }
    .to_owned()
}

/// The workers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerList {
    /// Every worker the master has seen, in ID order.
    pub workers: Vec<WorkerView>,
}

/// A task's last ended attempts' peak memory (decision 467): the task panel's chart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AttemptMemoryList {
    /// The task.
    pub task_id: String,
    /// Its memory budget in the DAG's current version (`memory=`), in bytes; none: the
    /// worker's share, which differs by worker.
    pub limit_bytes: Option<u64>,
    /// Its last ended attempts, all its runs and instances, the oldest first.
    pub attempts: Vec<AttemptMemoryView>,
}

/// An ended attempt's peak memory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AttemptMemoryView {
    /// The attempt.
    pub attempt_id: String,
    /// Its run.
    pub run_id: String,
    /// Its instance of a mapped task; none for a task that isn't mapped.
    pub map_index: Option<u32>,
    /// Its try.
    pub try_number: u32,
    /// How it ended (`success`, `oom_killed`, ...).
    pub status: String,
    /// Its peak memory (the watchdog's PSS), in bytes; none when it wasn't read.
    pub peak_memory_bytes: Option<u64>,
    /// When it ended.
    pub ended_at: Timestamp,
}

/// Each task's p95 peak memory over its recent attempts against its limit (decision 467):
/// the DAG page's table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct DagMemoryList {
    /// Attempts ended since this (30 days before the request), of the DAG's 1000 runs ended
    /// last since then and those still going, are counted.
    pub since: Timestamp,
    /// The tasks with such attempts: those with a limit closest to it first, then the
    /// others by their p95, highest first.
    pub tasks: Vec<TaskPeakView>,
}

/// A task's peaks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct TaskPeakView {
    /// The task.
    pub task_id: String,
    /// The attempts counted: those with a peak, the newest 1000 at most.
    pub attempts: u32,
    /// The 95th percentile of their peaks (nearest rank), in bytes.
    pub p95_bytes: u64,
    /// The highest, in bytes.
    pub max_bytes: u64,
    /// Of them, how many were killed for their memory.
    pub oom_killed: u32,
    /// Its memory budget in the DAG's current version, in bytes; none: the worker's share.
    pub limit_bytes: Option<u64>,
    /// `p95_bytes` over `limit_bytes`; none without a limit.
    pub of_limit: Option<f64>,
}

/// The attempts of a range in buckets (decision 494): how many ended, by how, and how long
/// those started took from their assignment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TaskFlowList {
    /// The range asked: `1h`, `24h`, `7d` or `30d`.
    pub range: String,
    /// Each point's width, in seconds.
    pub step_s: u32,
    /// The range's start (the first bucket's).
    pub from: Timestamp,
    /// Its end: when it was asked.
    pub to: Timestamp,
    /// Every bucket of the range, oldest first, empty ones included.
    pub buckets: Vec<TaskFlowView>,
}

/// One bucket's attempts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TaskFlowView {
    /// The bucket's start.
    pub at: Timestamp,
    /// Attempts that ended in it and succeeded.
    pub succeeded: u64,
    /// Those that failed: `failed`, `timed_out`, `oom_killed`.
    pub failed: u64,
    /// Those stopped by something else: `cancelled`, `interrupted`, `lost`,
    /// `assignment_expired`.
    pub stopped: u64,
    /// Attempts that started in it.
    pub started: u64,
    /// Their median time from assignment to start, in milliseconds (none: none started).
    pub start_p50_ms: Option<u64>,
    /// Their 95th percentile, in milliseconds.
    pub start_p95_ms: Option<u64>,
}

/// A line of a run's or a DAG's timeline (M5.3k): what the master did and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TimelineLineView {
    /// Larger is newer: `before=` it lists those older.
    pub id: i64,
    /// When, master time.
    pub at: Timestamp,
    /// `info`, `warning` (held back by something outside it) or `error`.
    pub level: String,
    /// The task it is about, in a run's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// That task's map index, a mapped one's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub map_index: Option<i32>,
    /// What happened and why, masked.
    pub message: String,
}

/// A page of a timeline, newest first. Not durable: the master may drop lines when it can't
/// write them, and keeps the newest few hundred.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TimelineList {
    /// The lines.
    pub lines: Vec<TimelineLineView>,
}
