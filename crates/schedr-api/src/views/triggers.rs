//! Triggers, their runs and logs.

use super::{Deserialize, IntoParams, Serialize, Timestamp, ToSchema};
#[cfg(doc)]
use super::{LogChunk, LogQuery};
use schedr_model::{TriggerInstanceId, WorkerId};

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
    #[schema(value_type = Option<String>)]
    pub worker: Option<WorkerId>,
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
    #[schema(value_type = Option<String>)]
    pub instance_id: Option<TriggerInstanceId>,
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
    #[schema(value_type = String)]
    pub instance_id: TriggerInstanceId,
    /// The worker that ran it.
    #[schema(value_type = String)]
    pub worker_id: WorkerId,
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
    #[schema(value_type = String)]
    pub instance_id: TriggerInstanceId,
    /// The worker it ran on (and that answered).
    #[schema(value_type = String)]
    pub worker_id: WorkerId,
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
