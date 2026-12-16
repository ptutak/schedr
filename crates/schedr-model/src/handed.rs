//! What a `wait_for` was handed (decision 559): the one item its function was given, a run, an
//! event or a Parcel, stored with its kind so nothing has to guess it.

use std::borrow::Cow;
use std::fmt;

use crate::{EventId, RunId};

#[cfg(test)]
mod tests;

/// A Parcel's whole identity: two senders may send one ID.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ParcelIdentity {
    /// Its sender's federation.
    pub federation: String,
    /// Its sender.
    pub sender: String,
    /// Its ID.
    pub id: String,
}

impl fmt::Display for ParcelIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}/{}", self.federation, self.sender, self.id)
    }
}

/// The kind of what a wait is handed, as stored beside it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum HandedKind {
    /// Another DAG's run.
    Run,
    /// A named event.
    Event,
    /// A Parcel.
    Parcel,
}

impl HandedKind {
    /// As it is stored.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Run => "run",
            Self::Event => "event",
            Self::Parcel => "parcel",
        }
    }
}

/// What a wait was handed. Shown with its kind (`run 0190...`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Handed {
    /// Another DAG's run.
    Run(RunId),
    /// A named event.
    Event(EventId),
    /// A Parcel.
    Parcel(ParcelIdentity),
}

impl Handed {
    /// Its kind.
    #[must_use]
    pub const fn kind(&self) -> HandedKind {
        match self {
            Self::Run(_) => HandedKind::Run,
            Self::Event(_) => HandedKind::Event,
            Self::Parcel(_) => HandedKind::Parcel,
        }
    }

    /// The item as it is stored beside its kind.
    #[must_use]
    pub fn item(&self) -> Cow<'_, str> {
        match self {
            Self::Run(id) => Cow::Borrowed(id.as_str()),
            Self::Event(id) => Cow::Borrowed(id.as_str()),
            Self::Parcel(parcel) => Cow::Owned(parcel.to_string()),
        }
    }

    /// The stored `item` of `kind`.
    ///
    /// # Errors
    ///
    /// Why it is none: a kind that isn't one, a Parcel without its whole identity.
    pub fn stored(kind: &str, item: &str) -> Result<Self, String> {
        match kind {
            "run" => Ok(Self::Run(RunId::new(item))),
            "event" => Ok(Self::Event(EventId::new(item))),
            "parcel" => {
                let mut parts = item.splitn(3, '/');
                match (parts.next(), parts.next(), parts.next()) {
                    (Some(federation), Some(sender), Some(id)) => {
                        Ok(Self::Parcel(ParcelIdentity {
                            federation: federation.to_owned(),
                            sender: sender.to_owned(),
                            id: id.to_owned(),
                        }))
                    }
                    _ => Err(format!("`{item}` isn't a Parcel's `federation/sender/id`")),
                }
            }
            _ => Err(format!("`{kind}` isn't a kind of item a wait is handed")),
        }
    }
}

impl fmt::Display for Handed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Run(id) => write!(f, "run {id}"),
            Self::Event(id) => write!(f, "event {id}"),
            Self::Parcel(parcel) => write!(f, "Parcel {parcel}"),
        }
    }
}
