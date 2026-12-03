//! Values in DAG JSON: references, templates and task arguments.
//!
//! Python records everything the DAG body declared as plain data: literal values, references to
//! upstream outputs or the run's context, and t-strings as literal text plus references (see
//! archive/PROJECT.md, Airflow compatibility, Scope: Templating). The agent and the runner fill
//! them in at run time.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::ids::TaskId;
use crate::secret::SecretName;

#[cfg(test)]
mod tests;

/// One step of a path into an output: a field or key, or a list / tuple index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum PathElem {
    /// A dataclass field or dictionary key.
    Field(String),
    /// A list or tuple index.
    Index(u64),
}

/// A field of the run's context, `dag_ctx.run.*` and `dag_ctx.dag_id`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum DagCtxField {
    /// `dag_ctx.run.id`.
    RunId,
    /// `dag_ctx.run.kind`.
    RunKind,
    /// `dag_ctx.run.planned_for`.
    PlannedFor,
    /// `dag_ctx.run.since`.
    Since,
    /// `dag_ctx.dag_id`.
    DagId,
    /// `dag_ctx.event.key`.
    EventKey,
    /// `dag_ctx.event.data`.
    EventData,
    /// `dag_ctx.event.at`.
    EventAt,
    /// `dag_ctx.event.name`: an `EventNamed`'s, what a prefix matched; `None` for a trigger
    /// function's.
    EventName,
    /// `dag_ctx.event.federation`: a verified message's federation (decision note 57).
    EventFederation,
    /// `dag_ctx.event.sender`: a message's sender.
    EventSender,
    /// `dag_ctx.event.local`: posted in this deployment, or found by its trigger function
    /// (decision note 65).
    EventLocal,
    /// `dag_ctx.event.verified`: local, or a message with a sender (decision note 75).
    EventVerified,
    /// `dag_ctx.event.own`: posted here, or a message of the delivering postman's own federation
    /// (decision note 75).
    EventOwn,
}

impl DagCtxField {
    /// Whether it is a field of `dag_ctx.event`, known only in a run an event started.
    #[must_use]
    pub const fn is_event(self) -> bool {
        matches!(
            self,
            Self::EventKey
                | Self::EventData
                | Self::EventAt
                | Self::EventName
                | Self::EventFederation
                | Self::EventSender
                | Self::EventLocal
                | Self::EventVerified
                | Self::EventOwn
        )
    }
}

/// A reference to data known only at run time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Reference {
    /// An upstream task's output, or a part of it.
    Output {
        /// The upstream task.
        task: TaskId,
        /// The path into the output; empty for the whole output.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        path: Vec<PathElem>,
        /// The outcomes it was narrowed to (`.on(...)`); empty for any. On another outcome,
        /// or a skipped upstream task, it stands for `null`.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        on: Vec<String>,
    },
    /// An upstream task's outcome itself (`.outcome`), as its name.
    Outcome {
        /// The upstream task.
        task: TaskId,
    },
    /// A field of the run's context.
    DagCtx {
        /// Which field.
        field: DagCtxField,
    },
    /// The run's parameters, or a part of them (`dag_ctx.params.region`, decision 138).
    Param {
        /// The path into the parameters; empty for all of them.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        path: Vec<PathElem>,
    },
    /// A secret from a secret storage (`secrets['etl/db']['password']`), fetched by the agent
    /// that runs the task, never by the master (see archive/PROJECT.md, Secret storage).
    Secret(SecretName),
}

impl Reference {
    /// The upstream task this reference depends on, if any.
    #[must_use]
    pub fn upstream_task(&self) -> Option<&TaskId> {
        match self {
            Self::Output { task, .. } | Self::Outcome { task } => Some(task),
            Self::DagCtx { .. } | Self::Param { .. } | Self::Secret { .. } => None,
        }
    }
}

/// A reference inside a template, with its optional format spec (e.g. `%Y-%m-%d`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct TemplateRef {
    /// What is filled in.
    #[serde(flatten)]
    pub reference: Reference,
    /// The t-string format spec, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    /// How the text is written into the template, if not as it is (decision 188).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encode: Option<Encoding>,
}

/// How a reference's text is written into its template.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Encoding {
    /// Percent-encoded, every byte but RFC 3986's unreserved ones (`A-Z a-z 0-9 - . _ ~`):
    /// a value in a URL (a typed connection's) is only the text it stands for, never the
    /// URL's structure (another host, a query).
    Url,
}

impl Encoding {
    /// `text` written this way.
    #[must_use]
    pub fn apply(self, text: &str) -> String {
        match self {
            Self::Url => {
                let mut out = String::with_capacity(text.len());
                for byte in text.bytes() {
                    if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
                        out.push(char::from(byte));
                    } else {
                        let _ = write!(out, "%{byte:02X}"); // writing to a `String` can't fail
                    }
                }
                out
            }
        }
    }
}

/// One part of a template: literal text, or a reference filled in at run time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum TemplatePart {
    /// Literal text.
    Text(String),
    /// A reference, rendered at run time.
    Ref(TemplateRef),
}

/// A t-string as data: its parts in order.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(transparent)]
pub struct Template(pub Vec<TemplatePart>);

impl Template {
    /// A template that is only literal text.
    #[must_use]
    pub fn text(text: impl Into<String>) -> Self {
        Self(vec![TemplatePart::Text(text.into())])
    }

    /// The references in this template, in order.
    pub fn references(&self) -> impl Iterator<Item = &Reference> {
        self.0.iter().filter_map(|part| match part {
            TemplatePart::Text(_) => None,
            TemplatePart::Ref(r) => Some(&r.reference),
        })
    }
}

/// A task argument: a literal, a reference, a template, or a container of values (so
/// references inside lists and dictionaries stay visible).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Value {
    /// A JSON value as encoded by the Python API (with tagged extra types such as
    /// `{"$datetime": "..."}`), passed as is.
    Literal(serde_json::Value),
    /// A reference, passed with its type (a `date` stays a `date`).
    Ref(Reference),
    /// A t-string, rendered to a string.
    Template(Template),
    /// A list whose elements may contain references.
    List(Vec<Value>),
    /// A dictionary (string keys) whose values may contain references.
    Map(BTreeMap<String, Value>),
}

impl Value {
    /// Every reference in this value, at any depth, in order.
    #[must_use]
    pub fn references(&self) -> Vec<&Reference> {
        let mut found = Vec::new();
        self.collect_references(&mut found);
        found
    }

    /// Appends the references in this value to `found`.
    fn collect_references<'a>(&'a self, found: &mut Vec<&'a Reference>) {
        match self {
            Self::Literal(_) => {}
            Self::Ref(r) => found.push(r),
            Self::Template(t) => found.extend(t.references()),
            Self::List(items) => items.iter().for_each(|v| v.collect_references(found)),
            Self::Map(entries) => entries.values().for_each(|v| v.collect_references(found)),
        }
    }
}
