//! DAGs: listed, read, paused; their message and Parcel limits, and import errors.

use super::{
    Ahead, Deserialize, HashMap, Held, IntoParams, LocationView, ParamFieldView, Serialize,
    StoredDag, Timestamp, ToSchema, TriggerState, mask_text,
};
use schedr_model::WorkerId;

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
        counts: &[(schedr_model::RunId, schedr_model::TaskId, u32)],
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
                reason: h.reason(&dag.dag_id),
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

/// Pausing a DAG.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct PauseRequest {
    /// Also cancel its queued and running runs.
    #[serde(default)]
    pub cancel_runs: bool,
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
    #[schema(value_type = String)]
    pub worker_id: WorkerId,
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
