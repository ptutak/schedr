//! Shared model of schedr: DAG JSON, run and task states, and the JSON Schema generated from them.
//!
//! These Rust types are the reference for every shape that crosses a process boundary (see
//! archive/PROJECT.md, Rust/Python integration: shared model and schemas). The Python package
//! writes DAG JSON by hand-written code that is validated against the schema generated from here.

pub mod annotations;
pub mod beat;
pub mod commands;
pub mod connection;
pub mod ctx;
pub mod dag;
pub mod extension;
pub mod handed;
pub mod hold;
pub mod ids;
pub mod log_line;
pub mod logs;
pub mod messages;
pub mod metric_doc;
pub mod notify;
pub mod params;
pub mod parcels;
pub mod runner;
pub mod schema;
pub mod secret;
pub mod states;
pub mod task;
pub mod times;
pub mod trigger;
pub mod types;
pub mod usage;
pub mod value;
pub mod version;

pub use connection::ConnectionDef;
pub use dag::{Dag, DagLocation, Edge, EdgeKind, Group, Params, Resource, ResourceState};
pub use handed::{Handed, HandedKind, ParcelIdentity};
pub use ids::{
    AttemptId, DagId, EventId, EventName, EventPrefix, IdError, RunId, TaskId, TaskInstanceId,
    TriggerInstanceId, WorkId, WorkerId,
};
pub use notify::{
    Body, ChannelRef, NotifyEntry, NotifyEvent, Part, PathKey, Placeholder, Ref, WebhookChannel,
};
pub use secret::{SecretDecl, SecretName};
pub use states::{
    AttemptStatus, CleanupResult, RetryRule, RunKind, RunState, TaskInstanceState, WorkerState,
};
pub use task::{
    CommandLine, DEFAULT_OUTCOME, Expand, Mapped, OutcomeDecl, ResourceRole, RunIf, SensorMode,
    Task, TaskKind, TaskSettings, default_outcomes,
};
pub use trigger::{MessageOrigin, RunEvent, Trigger};
pub use types::{Field, TypeDesc};
pub use value::{
    DagCtxField, Encoding, PathElem, Reference, Template, TemplatePart, TemplateRef, Value,
};
pub use version::{SchedrVersion, VersionError};
