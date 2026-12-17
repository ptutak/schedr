//! The IDs schedr assigns as it runs, or a worker gives itself: a worker's, an attempt's, a
//! run's, a task instance's, a trigger instance's and a named event's. Each is the same string it always was,
//! given a type so one can't be passed where another is meant: serialized, in its JSON schema,
//! in SQL and on the wire it is that string, unchanged. They are not checked: a worker's ID or
//! a UUID comes from where it is made, and a lookup by one never builds anything (`Borrow<str>`).
//! With the `sqlx` feature (schedr-db's) each is bound and read as SQL text, as its string was.

use std::borrow::Borrow;
use std::fmt;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

macro_rules! assigned_id {
    ($(#[$doc:meta])* $ty:ident) => {
        $(#[$doc])*
        #[derive(
            Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
        )]
        #[serde(transparent)]
        #[schemars(transparent)]
        #[cfg_attr(feature = "sqlx", derive(sqlx::Type), sqlx(transparent))]
        pub struct $ty(String);

        impl $ty {
            /// `id` as this kind of ID.
            #[must_use]
            pub fn new(id: impl Into<String>) -> Self {
                Self(id.into())
            }

            /// The ID as a string slice.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }

            /// Whether it is empty: what a record holding none of this kind of ID keeps, as
            /// its string did (an attempt not given to a worker).
            #[must_use]
            pub fn is_empty(&self) -> bool {
                self.0.is_empty()
            }

            /// The ID's string, taken out.
            #[must_use]
            pub fn into_string(self) -> String {
                self.0
            }
        }

        impl fmt::Display for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl Borrow<str> for $ty {
            fn borrow(&self) -> &str {
                &self.0
            }
        }

        impl AsRef<str> for $ty {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl From<String> for $ty {
            fn from(id: String) -> Self {
                Self(id)
            }
        }

        impl From<&str> for $ty {
            fn from(id: &str) -> Self {
                Self(id.to_owned())
            }
        }

        impl From<$ty> for String {
            fn from(id: $ty) -> Self {
                id.0
            }
        }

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

        impl PartialEq<&$ty> for $ty {
            fn eq(&self, other: &&$ty) -> bool {
                self == *other
            }
        }

        impl PartialEq<$ty> for String {
            fn eq(&self, other: &$ty) -> bool {
                *self == other.0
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
    };
}

assigned_id!(
    /// A worker's ID, as the worker names itself when it registers.
    WorkerId
);
assigned_id!(
    /// A task attempt's ID (a UUID).
    AttemptId
);
assigned_id!(
    /// A DAG run's ID (a UUID).
    RunId
);
assigned_id!(
    /// A task instance's ID (a UUID): one task of one run, across its attempts.
    TaskInstanceId
);
assigned_id!(
    /// A trigger instance's ID (a UUID): one trigger's watch, across its runs.
    TriggerInstanceId
);
assigned_id!(
    /// A named event's ID (a UUID).
    EventId
);
assigned_id!(
    /// What a worker runs, as it names it: an attempt's hold (its wire form,
    /// [`HoldId`](crate::hold::HoldId)), a trigger instance, or a connection's test. Its log, its
    /// journal record and its folders go by it; which of the three it is, the worker doesn't
    /// read from it.
    WorkId
);

impl From<&crate::hold::HoldId> for WorkId {
    fn from(hold: &crate::hold::HoldId) -> Self {
        Self(hold.to_string())
    }
}

impl From<&TriggerInstanceId> for WorkId {
    fn from(instance: &TriggerInstanceId) -> Self {
        Self(instance.0.clone())
    }
}
