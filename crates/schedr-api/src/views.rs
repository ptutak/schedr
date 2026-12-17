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
use schedr_model::{DagLocation, RunState};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

mod attempts;
mod backfills;
mod commands;
mod connections;
mod dags;
mod deployment;
mod events;
mod form;
mod metrics;
mod runs;
#[cfg(test)]
mod tests;
mod timeline;
mod triggers;
pub use attempts::{
    AttemptLinkView, AttemptList, AttemptStatusView, AttemptView, CleanupView, LogChunk, LogQuery,
    UsageView,
};
pub use backfills::{BackfillList, BackfillRequest, BackfillRunCounts, BackfillView};
pub use commands::{CommandList, CommandView};
pub use connections::{
    CheckConnectionsRequest, ConnectionInfo, ConnectionList, ConnectionUse, RootConnections,
    TestConnectionRequest,
};
pub use dags::{
    DagList, DagView, DagsQuery, HeldView, ImportErrorList, ImportErrorView, LimitView,
    MessagesView, ParcelsView, PauseRequest,
};
pub use deployment::{
    DeploymentView, MasterView, NodeUsageView, NodeView, PostmanReportView, PostmanSeenView,
    ProblemView, TaskMemoryView, WarningView, WatcherHostView, WorkerList, WorkerMemoryView,
    WorkerNodeView, WorkerUsageView, WorkerView,
};
pub use events::{
    EventList, EventView, NamedEventList, NamedEventView, PostEventRequest, SendMessageRequest,
    SentMessageView,
};
pub use metrics::{
    AttemptMemoryList, AttemptMemoryView, CoverageView, DagMemoryList, MemoryPointView,
    MemoryTotals, PartsPointView, ProcessSamplesView, SamplePointView, SampleSeriesList,
    TaskFlowList, TaskFlowView, TaskPeakView, WorkerPartsView,
};
pub use runs::{
    Ahead, AllRunsQuery, InstanceQuery, ListOrder, OutputView, ResourceList, ResourceView,
    RunBackfillView, RunDetail, RunList, RunView, RunsQuery, SensorList, SensorView, TaskView,
    TriggerRequest,
};
pub use timeline::{TimelineLineView, TimelineList};
pub use triggers::{
    TriggerList, TriggerLogChunk, TriggerLogQuery, TriggerRunList, TriggerRunView, TriggerState,
    TriggerView,
};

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
