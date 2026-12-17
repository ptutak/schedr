//! Parcels between deployments (decision 549): an address (`federation/sender`), and the senders
//! a depot's reader accepts (`acme-us/prod-us`, `acme-us/*`, `*/prod-us`, `*/*`). Every Parcel
//! is verified, so a pattern needs no trust of its own (no `Messages` values).

use std::fmt;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

/// Whether `name` is a federation's or a sender's: ASCII letters, digits, `-` and `_`, not
/// empty, at most 200 characters (decision note 57).
fn is_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 200
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// A deployment's address, `federation/sender`, both named, no wildcard (decision 549). Read only
/// through [`Address::new`].
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, JsonSchema,
)]
#[serde(try_from = "String", into = "String")]
pub struct Address(String);

impl Address {
    /// Checks `text` is `federation/sender`.
    ///
    /// # Errors
    ///
    /// What is wrong, naming the value and the form.
    pub fn new(text: impl Into<String>) -> Result<Self, String> {
        let text = text.into();
        match text.split_once('/') {
            Some((federation, sender)) if is_name(federation) && is_name(sender) => Ok(Self(text)),
            _ => Err(format!(
                "`{text}` isn't an address: `federation/sender`, e.g. `acme-eu/prod-eu` (names of \
                 ASCII letters, digits, `-` and `_`; no wildcard: a Parcel goes to one deployment)"
            )),
        }
    }

    /// Its federation and sender.
    #[must_use]
    pub fn parts(&self) -> (&str, &str) {
        self.0.split_once('/').unwrap_or((&self.0, ""))
    }

    /// The address as written.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for Address {
    type Error = String;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        Self::new(text)
    }
}

impl From<Address> for String {
    fn from(address: Address) -> Self {
        address.0
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A sender a depot's reader accepts (decision 549): `acme-us/prod-us`, `acme-us/*`, `*/prod-us`
/// or `*/*` (any trusted sender). Read only through [`SenderPattern::new`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "String", into = "String")]
pub struct SenderPattern(String);

impl SenderPattern {
    /// Checks `text` is one of the four forms.
    ///
    /// # Errors
    ///
    /// What is wrong, naming the value and the forms.
    pub fn new(text: impl Into<String>) -> Result<Self, String> {
        let text = text.into();
        let valid = match text.split_once('/') {
            Some(("*", "*")) => true,
            Some(("*", sender)) => is_name(sender),
            Some((federation, "*")) => is_name(federation),
            Some((federation, sender)) => is_name(federation) && is_name(sender),
            None => false,
        };
        if valid {
            Ok(Self(text))
        } else {
            Err(format!(
                "`{text}` isn't a sender: `acme-us/prod-us`, `acme-us/*`, `*/prod-us` or `*/*` \
                 (names of ASCII letters, digits, `-` and `_`)"
            ))
        }
    }

    /// Whether a Parcel from `federation`'s `sender` matches.
    #[must_use]
    pub fn matches(&self, federation: &str, sender: &str) -> bool {
        match self.0.split_once('/') {
            Some((f, s)) => (f == "*" || f == federation) && (s == "*" || s == sender),
            None => false,
        }
    }

    /// The pattern as written.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Its federation and sender, each a name or `*` (any).
    #[must_use]
    pub fn parts(&self) -> (&str, &str) {
        self.0.split_once('/').unwrap_or((self.0.as_str(), "*"))
    }
}

impl TryFrom<String> for SenderPattern {
    type Error = String;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        Self::new(text)
    }
}

impl From<SenderPattern> for String {
    fn from(pattern: SenderPattern) -> Self {
        pattern.0
    }
}

impl fmt::Display for SenderPattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Whether any of `patterns` accepts a Parcel from `federation`'s `sender`.
#[must_use]
pub fn accepted(patterns: &[SenderPattern], federation: &str, sender: &str) -> bool {
    patterns.iter().any(|p| p.matches(federation, sender))
}

/// A depot's name (decision 549): as an event name, ASCII letters, digits, `-`, `.` and `_`, at
/// most 200 bytes, no `.` at either end, no empty segment; no wildcard.
///
/// # Errors
///
/// What is wrong, naming the value.
pub fn check_depot(name: &str) -> Result<(), String> {
    crate::EventName::new(name.to_owned())
        .map(|_| ())
        .map_err(|why| format!("depot `{name}`: {why}"))
}

/// A depot's name (decision 549): an event name's rules ([`check_depot`]).
pub type DepotName = crate::EventName;

/// When a depot's Parcel counts as read (decision notes 104, 107): its one declaration says.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ReadBy {
    /// Once every counted copy is read (`partly_read` before).
    #[default]
    All,
    /// At the first counted copy read.
    AtLeastOne,
}

/// Where a `Depot(...)` is declared: two of one name in a deployment are an error naming both
/// (decision note 105), one imported by several DAGs is one.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub struct Declared {
    /// The file, as the DAG's location has it.
    pub file: String,
    /// Its line, from 1.
    pub line: u32,
}

/// The most Parcels a reader with `all=True` takes at once by default.
pub const READER_MOST: u32 = 1000;

const fn reader_most() -> u32 {
    READER_MOST
}

/// A reader of a depot or of a reply box (decision note 104): which Parcels it takes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Reader {
    /// The senders it accepts (a reply box's: whoever was sent the Parcel; none written).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub senders: Vec<SenderPattern>,
    /// Only Parcels of this key: a literal or resolved for the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<crate::value::Value>,
    /// Only replies to this Parcel ID: a literal or resolved for the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<crate::value::Value>,
    /// Every unread match, at most `most`, as a list; else the oldest one.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub all: bool,
    /// With `all`, the most taken at once.
    #[serde(default = "reader_most")]
    pub most: u32,
    /// The step settling what it takes; `None`: the run's end (decision note 103).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled_by: Option<crate::TaskId>,
}

/// A depot a DAG reads, with its one reader (decision note 104: a second reader of the depot in
/// a DAG can't be written).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DagDepot {
    /// Its name.
    pub name: DepotName,
    /// Its declaration's read rule.
    #[serde(default)]
    pub read_by: ReadBy,
    /// Where it is declared.
    pub declared: Declared,
    /// The DAG's reader of it.
    pub reader: Reader,
}

/// A sent Parcel's reply box a DAG reads (decision note 104), with its one reader.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DagReplies {
    /// The `Parcel` node whose replies it reads.
    pub parcel: crate::TaskId,
    /// The reader.
    pub reader: Reader,
}

/// Which of the DAG's readers a trigger, a wait, a sensor or a task uses.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ReaderRef {
    /// The reader of this depot.
    Depot(DepotName),
    /// The reader of this `Parcel` node's replies.
    Replies(crate::TaskId),
}

/// Where a `Parcel` node sends (decision 549, decision note 103).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ParcelAddress {
    /// To a depot of one deployment.
    To {
        /// The deployment.
        to: ParcelTo,
        /// Its depot.
        depot: DepotName,
    },
    /// A reply: to the sender of a received Parcel upstream (a wait's or a reader's value), on
    /// that Parcel's ID.
    ReplyTo(crate::value::Value),
}

/// A `Parcel`'s `to=` (`parcels/addressing/to`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ParcelTo {
    /// Written out.
    Address(Address),
    /// A name of `[parcels.contacts]`, checked when the master validates the parse.
    Contact(String),
    /// From upstream: an address read for the run (a received Parcel's `sender`).
    Value(crate::value::Value),
}

/// Which receipt a `Parcel` node waits for (decision note 107).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ParcelAwaits {
    /// `delivered`: a depot stored it.
    #[default]
    Delivered,
    /// `read`: its depot's rule met (`PartlyRead` once nothing counted is left open).
    Read,
}

/// `@task(parcels=orders.parcels(...))` (decision 549): the reader whose Parcels the task's
/// first attempt takes, and the parameter they are handed to (its function's first).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskParcels {
    /// Which of the DAG's readers.
    pub reader: ReaderRef,
    /// The parameter given them.
    pub param: String,
    /// How long its first attempt waits for them (DN114); none: `[sensors] default_max_wait`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_wait_ms: Option<u64>,
}

/// How deep a Parcel's data may nest (decision note 102).
pub const MOST_DATA_DEPTH: usize = 100;

/// Why some data can't be a Parcel's (decision note 102), however it is sent: the API, a task, a
/// `Parcel` node (agy's review of M5.5d1 and d3: a node's went unchecked).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DataProblem {
    /// Text holding NUL, which no database stores.
    Nul,
    /// Its JSON is this many bytes, over `[events] max_size` (the second).
    TooLarge(usize, usize),
    /// Nested deeper than [`MOST_DATA_DEPTH`].
    TooDeep,
}

impl fmt::Display for DataProblem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Nul => f.write_str("data: text containing NUL (\\u0000) can't be stored"),
            Self::TooLarge(size, most) => write!(
                f,
                "the Parcel's data is {size} bytes, over the {most} taken ([events] max_size)"
            ),
            Self::TooDeep => write!(f, "data: nested deeper than {MOST_DATA_DEPTH} levels"),
        }
    }
}

/// What is wrong with `data` as a Parcel's, at most `max_size` bytes of JSON; `None`: nothing.
#[must_use]
pub fn data_problem(data: &serde_json::Value, max_size: usize) -> Option<DataProblem> {
    if crate::params::nul_at(data).is_some() {
        return Some(DataProblem::Nul);
    }
    let size = serde_json::to_vec(data).map_or(usize::MAX, |bytes| bytes.len());
    if size > max_size {
        return Some(DataProblem::TooLarge(size, max_size));
    }
    (depth(data) > MOST_DATA_DEPTH).then_some(DataProblem::TooDeep)
}

/// How deep `value` nests.
fn depth(value: &serde_json::Value) -> usize {
    match value {
        serde_json::Value::Array(items) => 1 + items.iter().map(depth).max().unwrap_or(0),
        serde_json::Value::Object(fields) => 1 + fields.values().map(depth).max().unwrap_or(0),
        _ => 0,
    }
}

/// The most characters of a receipt's reason, a refusal's among them.
pub const REASON_MOST: usize = 200;

/// Whether `text` is a receipt's reason: printable, at most [`REASON_MOST`] characters.
#[must_use]
pub fn is_reason(text: &str) -> bool {
    text.chars().count() <= REASON_MOST && !text.chars().any(char::is_control)
}
