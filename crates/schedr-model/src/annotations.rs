//! The annotations of a message, a Parcel or a reply (decision 556): short texts by name, for the
//! programs that carry it on a bus. They travel in its signed JSON; the receiving postman verifies
//! it with them and delivers it without them, so nothing in a deployment is decided by them.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

/// The most annotations one may carry.
pub const MOST: usize = 32;

/// The most bytes an annotation's value takes.
pub const VALUE_MOST: usize = 1024;

/// The most bytes a request's annotations take as JSON: each name an event name's, each byte of
/// a value an escape of six at worst, with the punctuation around them; half as much again for
/// the whitespace of one laid out for reading.
pub const JSON_MOST: usize = MOST * (crate::ids::MAX_EVENT_NAME_LEN + 6 * VALUE_MOST + 16) / 2 * 3;

/// What a message, a Parcel or a reply is annotated with, checked: at most [`MOST`], each key
/// named as an event is (decision note 132), each value a text of at most [`VALUE_MOST`] bytes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    try_from = "BTreeMap<String, String>",
    into = "BTreeMap<String, String>"
)]
pub struct Annotations(BTreeMap<String, String>);

/// No annotations.
pub static NONE: Annotations = Annotations(BTreeMap::new());

impl Annotations {
    /// `given`, checked.
    ///
    /// # Errors
    ///
    /// What is wrong, naming the annotation and the limit.
    pub fn new(given: BTreeMap<String, String>) -> Result<Self, String> {
        check_count(given.len())?;
        for (key, value) in &given {
            check_key(key)?;
            check_value(key, value)?;
        }
        Ok(Self(given))
    }

    /// Those given as `key=value` texts, as a command line takes them; a value may hold `=`.
    ///
    /// # Errors
    ///
    /// As [`Self::new`]; or a text that isn't `key=value`, or a key given twice.
    pub fn from_pairs(pairs: &[String]) -> Result<Self, String> {
        let mut given = BTreeMap::new();
        for pair in pairs {
            let (key, value) = pair
                .split_once('=')
                .ok_or_else(|| format!("annotation `{pair}`: give `key=value`"))?;
            if given.insert(key.to_owned(), value.to_owned()).is_some() {
                return Err(format!("annotation `{key}` is given twice"));
            }
        }
        Self::new(given)
    }

    /// Whether there are none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Each key and its value, in the keys' order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }
}

impl TryFrom<BTreeMap<String, String>> for Annotations {
    type Error = String;

    fn try_from(given: BTreeMap<String, String>) -> Result<Self, String> {
        Self::new(given)
    }
}

impl From<Annotations> for BTreeMap<String, String> {
    fn from(annotations: Annotations) -> Self {
        annotations.0
    }
}

/// Whether one may carry `count` annotations.
///
/// # Errors
///
/// That there are too many, naming the limit.
pub fn check_count(count: usize) -> Result<(), String> {
    if count > MOST {
        return Err(format!("{count} annotations, over the {MOST} allowed"));
    }
    Ok(())
}

/// Whether `key` names an annotation: an event name's rule (decision note 132).
///
/// # Errors
///
/// What is wrong, naming the key.
pub fn check_key(key: &str) -> Result<(), String> {
    crate::EventName::new(key)
        .map(|_| ())
        .map_err(|why| format!("annotation `{key}`: {why}"))
}

/// Whether `value` may be the annotation `key`'s.
///
/// # Errors
///
/// What is wrong, naming the key, never the value.
pub fn check_value(key: &str, value: &str) -> Result<(), String> {
    if value.len() > VALUE_MOST {
        return Err(format!(
            "annotation `{key}`: its value is {} bytes, over the {VALUE_MOST} allowed",
            value.len()
        ));
    }
    if value.contains('\0') {
        return Err(format!(
            "annotation `{key}`: text containing NUL (\\u0000) can't be stored"
        ));
    }
    Ok(())
}
