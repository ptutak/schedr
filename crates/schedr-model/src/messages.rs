//! Which messages from other deployments a DAG takes (decision notes 57, 65 and 72): an
//! `EventNamed`'s `messages=`. An event posted in its own deployment (`local`) is always taken;
//! a message only as these say.

use std::fmt;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

/// One form `messages=` takes.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Accept {
    /// `Messages.TRUSTED`: any verified sender (decision note 75).
    Trusted,
    /// `Messages.ANYONE`: unverified ones too.
    Anyone,
    /// `Messages.OWN`: every sender of the delivering postman's own federation.
    Own,
    /// A sender, by its name (`"prod-eu"`, of the own federation), with its federation
    /// (`"acme-eu/prod-eu"`), every sender of a federation (`"acme-eu/*"`), or a sender of that
    /// name in any federation, verified only (`"*/prod-eu"`).
    Sender(SenderForm),
}

/// A sender form of `messages=`, as written: `prod-eu`, `acme-eu/prod-eu`, `acme-eu/*` or
/// `*/prod-eu`. Read only through [`SenderForm::new`], so a value is always one of them.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "String", into = "String")]
pub struct SenderForm(String);

/// What a [`SenderForm`] matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SenderMatch<'a> {
    /// That sender of the deployment's own federation.
    OwnFederation(&'a str),
    /// That sender of that federation.
    Exact(&'a str, &'a str),
    /// Every sender of that federation.
    Federation(&'a str),
    /// A sender of that name in any federation (verified only).
    AnyFederation(&'a str),
}

/// Whether `name` is a federation's or a sender's: ASCII letters, digits, `-` and `_`, not
/// empty (decision note 57).
fn is_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

impl SenderForm {
    /// Checks `text` is one of the sender forms.
    ///
    /// # Errors
    ///
    /// What is wrong with it, naming it and the forms: `*/*` points to `Messages.TRUSTED`.
    pub fn new(text: impl Into<String>) -> Result<Self, String> {
        let text = text.into();
        let valid = match text.split_once('/') {
            None => is_name(&text),
            Some(("*", "*")) => {
                return Err(format!(
                    "messages: `{text}` is every verified sender: write Messages.TRUSTED"
                ));
            }
            Some(("*", sender)) => is_name(sender),
            Some((federation, "*")) => is_name(federation),
            Some((federation, sender)) => is_name(federation) && is_name(sender),
        };
        if valid {
            Ok(Self(text))
        } else {
            Err(format!(
                "messages: `{text}` isn't a sender: `prod-eu`, `acme-eu/prod-eu`, `acme-eu/*` or \
                 `*/prod-eu` (names of ASCII letters, digits, `-` and `_`), or Messages.TRUSTED, \
                 ANYONE or OWN"
            ))
        }
    }

    /// What it matches.
    #[must_use]
    pub fn matches(&self) -> SenderMatch<'_> {
        match self.0.split_once('/') {
            None => SenderMatch::OwnFederation(&self.0),
            Some(("*", sender)) => SenderMatch::AnyFederation(sender),
            Some((federation, "*")) => SenderMatch::Federation(federation),
            Some((federation, sender)) => SenderMatch::Exact(federation, sender),
        }
    }

    /// The form as written.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for SenderForm {
    type Error = String;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        Self::new(text)
    }
}

impl From<SenderForm> for String {
    fn from(form: SenderForm) -> Self {
        form.0
    }
}

impl fmt::Display for SenderForm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// An `EventNamed`'s `messages=`: the forms it takes, any of them enough; none (`False`, `[]`):
/// only events posted in its own deployment.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(transparent)]
pub struct Accepts(pub Vec<Accept>);

impl Default for Accepts {
    /// `Messages.TRUSTED` (decision note 57).
    fn default() -> Self {
        Self(vec![Accept::Trusted])
    }
}

impl Accepts {
    /// Whether it is the default, left out of DAG JSON.
    #[must_use]
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }

    /// Whether an event of this origin is taken: one posted here always; a message as a form
    /// says (decision note 75: a verified one has a federation and a sender, `own` when that
    /// federation is the delivering postman's; an unverified one neither).
    #[must_use]
    pub fn takes(&self, origin: &Origin<'_>) -> bool {
        if origin.local {
            return true;
        }
        self.0.iter().any(|accept| match accept {
            Accept::Anyone => true,
            Accept::Trusted => origin.sender.is_some(),
            Accept::Own => origin.own,
            Accept::Sender(form) => match form.matches() {
                SenderMatch::OwnFederation(sender) => origin.own && origin.sender == Some(sender),
                SenderMatch::Exact(federation, sender) => {
                    origin.federation == Some(federation) && origin.sender == Some(sender)
                }
                SenderMatch::Federation(federation) => origin.federation == Some(federation),
                SenderMatch::AnyFederation(sender) => origin.sender == Some(sender),
            },
        })
    }

    /// Whether it takes any message at all (decision note 54: a DAG taking none adds no name
    /// to what its deployment listens to).
    #[must_use]
    pub fn takes_messages(&self) -> bool {
        !self.0.is_empty()
    }
}

/// Where an event came from (decision notes 57 and 65).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Origin<'a> {
    /// Posted in this deployment.
    pub local: bool,
    /// A verified message's federation (decision note 75).
    pub federation: Option<&'a str>,
    /// A verified message's sender; none for an unverified one (decision note 75).
    pub sender: Option<&'a str>,
    /// From this deployment's side: posted here, or a message of the delivering postman's own
    /// federation (decision note 75).
    pub own: bool,
}

impl Origin<'_> {
    /// Verified: local, or a message with a sender (decision note 75).
    #[must_use]
    pub const fn verified(&self) -> bool {
        self.local || self.sender.is_some()
    }
}

/// The one table of what each `messages=` form takes (decision notes 57 and 75), shared by the
/// tests of every copy of the rule: [`Accepts::takes`] here, the database's reads and the inbox,
/// so they can't drift apart.
pub mod cases {
    use super::{Accept, Accepts, Origin, SenderForm};

    /// The four origins, in [`CASES`]' order: posted here, a message of the own federation
    /// `acme-eu`, one of another federation, an unverified one.
    pub const ORIGINS: [Origin<'static>; 4] = [
        Origin {
            local: true,
            federation: None,
            sender: None,
            own: true,
        },
        Origin {
            local: false,
            federation: Some("acme-eu"),
            sender: Some("prod-eu"),
            own: true,
        },
        Origin {
            local: false,
            federation: Some("globex"),
            sender: Some("prod-eu"),
            own: false,
        },
        Origin {
            local: false,
            federation: None,
            sender: None,
            own: false,
        },
    ];

    /// Each list of forms (`TRUSTED`, `ANYONE`, `OWN` or a sender) and whether it takes each
    /// of [`ORIGINS`].
    pub const CASES: &[(&[&str], [bool; 4])] = &[
        (&["TRUSTED"], [true, true, true, false]),
        (&["ANYONE"], [true, true, true, true]),
        (&["OWN"], [true, true, false, false]),
        (&[], [true, false, false, false]),
        (&["prod-eu"], [true, true, false, false]),
        (&["other"], [true, false, false, false]),
        (&["globex/prod-eu"], [true, false, true, false]),
        (&["globex/*"], [true, false, true, false]),
        (&["acme-eu/*"], [true, true, false, false]),
        (&["acme-eu/prod-eu"], [true, true, false, false]),
        (&["*/prod-eu"], [true, true, true, false]),
        (&["globex/*", "OWN"], [true, true, true, false]),
    ];

    /// The forms as `messages=`.
    ///
    /// # Panics
    ///
    /// For a sender form that isn't one: the table's own mistake.
    #[must_use]
    pub fn accepts(forms: &[&str]) -> Accepts {
        Accepts(
            forms
                .iter()
                .map(|form| match *form {
                    "TRUSTED" => Accept::Trusted,
                    "ANYONE" => Accept::Anyone,
                    "OWN" => Accept::Own,
                    sender => Accept::Sender(
                        SenderForm::new(sender).expect("the table's sender forms are valid"),
                    ),
                })
                .collect(),
        )
    }
}
