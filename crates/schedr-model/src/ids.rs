//! Identifiers: DAG IDs, task IDs and event names.
//!
//! Both are validated when created, so a value of these types is always well formed. They
//! serialize as plain strings.

use std::borrow::Cow;
use std::fmt;
use std::str::FromStr;

use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::{Deserialize, Serialize};

mod assigned;
#[cfg(test)]
mod tests;

pub use assigned::{
    AttemptId, EventId, RunId, TaskInstanceId, TriggerInstanceId, WorkId, WorkerId,
};

/// The longest allowed identifier, in bytes.
pub const MAX_ID_LEN: usize = 250;

/// The longest allowed event name, in bytes (decision note 60): a name's first segment is a
/// Kafka topic and the bus-prefixed name a `RabbitMQ` routing key (255 bytes), leaving 55 for the
/// prefix.
pub const MAX_EVENT_NAME_LEN: usize = 200;

/// Whether `text` is a UUID as schedr writes one: 36 characters, hex digits with `-` at 8, 13, 18
/// and 23, in any case.
#[must_use]
pub fn is_uuid(text: &str) -> bool {
    text.len() == 36
        && text.bytes().enumerate().all(|(i, b)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                b == b'-'
            } else {
                b.is_ascii_hexdigit()
            }
        })
}

/// Characters allowed in a DAG ID, as shown in error messages.
const DAG_ID_ALLOWED: &str = "ASCII letters, digits and `_ . - : / #`";

/// Characters allowed in a task ID, as shown in error messages.
const TASK_ID_ALLOWED: &str = "ASCII letters, digits and `_ . -`";

/// Characters allowed in an event name, as shown in error messages (decision note 60).
const EVENT_NAME_ALLOWED: &str = "ASCII letters, digits and `_ . -`";

/// Why a string isn't a valid identifier.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IdError {
    /// The identifier is empty.
    #[error("{kind} is empty")]
    Empty {
        /// Which kind of identifier ("DAG ID", "task ID").
        kind: &'static str,
    },
    /// The identifier is longer than its kind's limit ([`MAX_ID_LEN`],
    /// [`MAX_EVENT_NAME_LEN`]).
    #[error("{kind} `{id}` is longer than {max} bytes")]
    TooLong {
        /// Which kind of identifier.
        kind: &'static str,
        /// The rejected identifier.
        id: String,
        /// The most bytes its kind takes.
        max: usize,
    },
    /// The identifier contains a character that isn't allowed.
    #[error("{kind} `{id}` contains `{ch}`; allowed are {allowed}")]
    InvalidChar {
        /// Which kind of identifier.
        kind: &'static str,
        /// The rejected identifier.
        id: String,
        /// The first character that isn't allowed.
        ch: char,
        /// A description of the allowed characters.
        allowed: &'static str,
    },
    /// A DAG ID that is `.` or `..`: a URL path segment URL parsing removes, so the API
    /// couldn't be asked about it (decision 127).
    #[error(
        "DAG ID `{id}` can't be addressed: `.` and `..` mean the current and parent paths in a URL"
    )]
    DotSegment {
        /// The rejected identifier.
        id: String,
    },
    /// A task ID has an empty part around a `.` (group separator).
    #[error("task ID `{id}` has an empty group or task name around `.`")]
    EmptyPart {
        /// The rejected identifier.
        id: String,
    },
    /// An event prefix not ending with `.` (decision note 72): it is whole segments of a name.
    #[error(
        "event prefix `{prefix}` doesn't end with `.`: a prefix is whole segments of a name \
         (`orders.` for `orders.paid`)"
    )]
    PrefixEnd {
        /// The rejected prefix.
        prefix: String,
    },
    /// An event name starting or ending with `.`, or with `..` in it: `.` separates its
    /// segments, none of which may be empty (decision note 60).
    #[error(
        "event name `{name}` has an empty segment: `.` separates segments, so it can't start or \
         end with `.` or hold `..`; allowed are {EVENT_NAME_ALLOWED}"
    )]
    EmptySegment {
        /// The rejected name.
        name: String,
    },
}

/// Checks length and characters shared by every identifier kind.
fn check_chars(
    (kind, max): (&'static str, usize),
    id: &str,
    allowed: &'static str,
    is_allowed: fn(char) -> bool,
) -> Result<(), IdError> {
    if id.is_empty() {
        return Err(IdError::Empty { kind });
    }
    if id.len() > max {
        return Err(IdError::TooLong {
            kind,
            id: id.to_owned(),
            max,
        });
    }
    if let Some(ch) = id.chars().find(|&c| !is_allowed(c)) {
        return Err(IdError::InvalidChar {
            kind,
            id: id.to_owned(),
            ch,
            allowed,
        });
    }
    Ok(())
}

/// The ID of a DAG: a native DAG's explicit ID, or a standalone job's reference
/// (`etl-repo:team_a/schedr.toml#report_daily`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct DagId(String);

impl DagId {
    /// Validates `id` and wraps it.
    ///
    /// # Errors
    ///
    /// Returns an [`IdError`] if `id` is empty, too long, contains a character that isn't
    /// allowed, or is `.` or `..` (a URL couldn't name it).
    pub fn new(id: impl Into<String>) -> Result<Self, IdError> {
        let id = id.into();
        check_chars(("DAG ID", MAX_ID_LEN), &id, DAG_ID_ALLOWED, |c| {
            c.is_ascii_alphanumeric() || "_.-:/#".contains(c)
        })?;
        if id == "." || id == ".." {
            return Err(IdError::DotSegment { id });
        }
        Ok(Self(id))
    }

    /// The ID as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The name of an event, posted, waited for or sent as a message (decision 354, decision note
/// 60): ASCII letters, digits, `_`, `-` and `.`, at most [`MAX_EVENT_NAME_LEN`] bytes, `.`
/// separating segments none of which is empty. One rule for every name, so any event can go on
/// a bus as it is (a Kafka topic, a `RabbitMQ` routing key).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct EventName(String);

impl EventName {
    /// Validates `name` and wraps it.
    ///
    /// # Errors
    ///
    /// Returns an [`IdError`] if `name` is empty, too long, contains a character that isn't
    /// allowed, or has an empty segment (a `.` at either end, or `..`).
    pub fn new(name: impl Into<String>) -> Result<Self, IdError> {
        let name = name.into();
        check_chars(
            ("event name", MAX_EVENT_NAME_LEN),
            &name,
            EVENT_NAME_ALLOWED,
            |c| c.is_ascii_alphanumeric() || "_.-".contains(c),
        )?;
        if name.split('.').any(str::is_empty) {
            return Err(IdError::EmptySegment { name });
        }
        Ok(Self(name))
    }

    /// The name as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The start of event names an `EventNamed(prefix=...)` waits for (decision notes 59 and 72):
/// one or more whole segments of a name, ending with `.` (`orders.`, `orders.eu.`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct EventPrefix(String);

impl EventPrefix {
    /// Validates `prefix` and wraps it.
    ///
    /// # Errors
    ///
    /// Returns an [`IdError`] if it doesn't end with `.`, or what is before the `.` isn't an
    /// event name (decision note 60).
    pub fn new(prefix: impl Into<String>) -> Result<Self, IdError> {
        let prefix = prefix.into();
        let Some(segments) = prefix.strip_suffix('.') else {
            return Err(IdError::PrefixEnd { prefix });
        };
        EventName::new(segments)?;
        Ok(Self(prefix))
    }

    /// The prefix as a string slice, its `.` included.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether `name` starts with it (whole segments: `orders.` matches `orders.paid`, never
    /// `ordersx`).
    #[must_use]
    pub fn matches(&self, name: &str) -> bool {
        name.starts_with(&self.0)
    }
}

/// The ID of a task within its DAG, `group.task` for tasks in groups.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct TaskId(String);

impl TaskId {
    /// Validates `id` and wraps it.
    ///
    /// # Errors
    ///
    /// Returns an [`IdError`] if `id` is empty, too long, contains a character that isn't
    /// allowed, or has an empty part around a `.`.
    pub fn new(id: impl Into<String>) -> Result<Self, IdError> {
        let id = id.into();
        check_chars(("task ID", MAX_ID_LEN), &id, TASK_ID_ALLOWED, |c| {
            c.is_ascii_alphanumeric() || "_.-".contains(c)
        })?;
        if id.split('.').any(str::is_empty) {
            return Err(IdError::EmptyPart { id });
        }
        Ok(Self(id))
    }

    /// The ID as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Implements the string conversions and the JSON Schema shared by both identifier types.
macro_rules! id_conversions {
    ($ty:ident, $pattern:literal, $max:expr) => {
        impl fmt::Display for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl FromStr for $ty {
            type Err = IdError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Self::new(s)
            }
        }

        impl TryFrom<String> for $ty {
            type Error = IdError;

            fn try_from(s: String) -> Result<Self, Self::Error> {
                Self::new(s)
            }
        }

        impl From<$ty> for String {
            fn from(id: $ty) -> Self {
                id.0
            }
        }

        impl JsonSchema for $ty {
            fn schema_name() -> Cow<'static, str> {
                stringify!($ty).into()
            }

            fn json_schema(_: &mut SchemaGenerator) -> Schema {
                json_schema!({
                    "type": "string",
                    "minLength": 1,
                    "maxLength": $max,
                    "pattern": $pattern,
                })
            }
        }
    };
}

/// `$ty` as SQL text, as its string was (`sqlx`, schedr-db's feature): a stored one is checked
/// as it is read, a row holding one that isn't valid failing to decode, naming its column.
#[cfg(feature = "sqlx")]
macro_rules! bound_as_text {
    ($ty:ident) => {
        impl<DB: sqlx::Database> sqlx::Type<DB> for $ty
        where
            String: sqlx::Type<DB>,
        {
            fn type_info() -> DB::TypeInfo {
                <String as sqlx::Type<DB>>::type_info()
            }

            fn compatible(ty: &DB::TypeInfo) -> bool {
                <String as sqlx::Type<DB>>::compatible(ty)
            }
        }

        impl<'q, DB: sqlx::Database> sqlx::Encode<'q, DB> for $ty
        where
            String: sqlx::Encode<'q, DB>,
        {
            fn encode_by_ref(
                &self,
                buf: &mut <DB as sqlx::Database>::ArgumentBuffer,
            ) -> Result<sqlx::encode::IsNull, sqlx::error::BoxDynError> {
                self.0.encode_by_ref(buf)
            }

            fn size_hint(&self) -> usize {
                self.0.size_hint()
            }
        }

        impl<'r, DB: sqlx::Database> sqlx::Decode<'r, DB> for $ty
        where
            String: sqlx::Decode<'r, DB>,
        {
            fn decode(
                value: <DB as sqlx::Database>::ValueRef<'r>,
            ) -> Result<Self, sqlx::error::BoxDynError> {
                Ok(Self::new(<String as sqlx::Decode<'r, DB>>::decode(value)?)?)
            }
        }
    };
}

#[cfg(feature = "sqlx")]
bound_as_text!(DagId);
#[cfg(feature = "sqlx")]
bound_as_text!(TaskId);

/// `$ty` compared with the string it holds, either way round.
macro_rules! compared_with_strings {
    ($ty:ident) => {
        impl PartialEq<str> for $ty {
            fn eq(&self, other: &str) -> bool {
                self.0 == other
            }
        }

        impl PartialEq<&str> for $ty {
            fn eq(&self, other: &&str) -> bool {
                self.0 == *other
            }
        }

        impl PartialEq<String> for $ty {
            fn eq(&self, other: &String) -> bool {
                &self.0 == other
            }
        }

        impl PartialEq<$ty> for str {
            fn eq(&self, other: &$ty) -> bool {
                self == other.0
            }
        }

        impl PartialEq<$ty> for &str {
            fn eq(&self, other: &$ty) -> bool {
                *self == other.0
            }
        }

        impl PartialEq<$ty> for String {
            fn eq(&self, other: &$ty) -> bool {
                *self == other.0
            }
        }
    };
}

compared_with_strings!(DagId);
compared_with_strings!(TaskId);

id_conversions!(DagId, r"^[A-Za-z0-9_.:/#-]+$", MAX_ID_LEN);
id_conversions!(
    EventName,
    r"^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$",
    MAX_EVENT_NAME_LEN
);
id_conversions!(
    EventPrefix,
    r"^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*\.$",
    MAX_EVENT_NAME_LEN + 1
);
id_conversions!(TaskId, r"^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$", MAX_ID_LEN);
