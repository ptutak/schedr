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
