//! `[retention]`.

use super::{Deserialize, Duration, JsonSchema, Serialize, serialize_duration};

/// `[retention]`: how long the database keeps what runs left behind (decisions 430-435). The
/// master deletes what is older every hour, in batches; never an unfinished run, nor a DAG's
/// newest scheduled run, its newest run, or the last that ended `success` or `failed`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionSection {
    /// Finished runs older than this (by their end) are deleted with their tasks, attempts and
    /// outputs; `"forever"` keeps them.
    pub runs: Age,
    /// A finished run's outputs older than this are deleted, its tasks and their outcomes
    /// kept; the same as `runs` by default. Longer than `runs` changes nothing.
    pub outputs: Option<Age>,
    /// Events triggers found and events posted through the API older than this are deleted;
    /// the same as `runs` by default.
    pub events: Option<Age>,
    /// Commands (the audit trail) decided longer ago than this are deleted, whatever their
    /// runs' age.
    pub commands: Age,
}

impl Default for RetentionSection {
    /// 90 days of runs (their outputs and events the same), 365 days of commands.
    fn default() -> Self {
        Self {
            runs: Age::For(Duration::from_hours(90 * 24)),
            outputs: None,
            events: None,
            commands: Age::For(Duration::from_hours(365 * 24)),
        }
    }
}

impl RetentionSection {
    /// How long outputs are kept: `outputs`, else `runs`.
    #[must_use]
    pub fn outputs(&self) -> Age {
        self.outputs.unwrap_or(self.runs)
    }

    /// How long events are kept: `events`, else `runs`.
    #[must_use]
    pub fn events(&self) -> Age {
        self.events.unwrap_or(self.runs)
    }
}

/// How long something is kept: a duration (`"90d"`) or `"forever"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Age {
    /// Deleted once older than this.
    For(Duration),
    /// Never deleted.
    Forever,
}

impl Serialize for Age {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::For(duration) => serialize_duration(duration, s),
            Self::Forever => s.serialize_str("forever"),
        }
    }
}

impl<'de> Deserialize<'de> for Age {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        if text == "forever" {
            return Ok(Self::Forever);
        }
        let duration = crate::units::parse_duration(&text).map_err(serde::de::Error::custom)?;
        if duration.is_zero() {
            return Err(serde::de::Error::custom(
                "a zero age would delete everything; \"forever\" keeps it",
            ));
        }
        Ok(Self::For(duration))
    }
}

impl JsonSchema for Age {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Age".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "description": "A duration such as `90d` or `12h`, or `forever`.",
            "examples": ["90d", "forever"]
        })
    }
}
