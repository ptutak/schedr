//! `[log]`.

use super::{Deserialize, JsonSchema, Serialize};

/// `[log] format`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    /// JSON when stdout isn't a terminal, readable text when it is.
    #[default]
    Auto,
    /// Always JSON.
    Json,
    /// Always readable text.
    Text,
}

/// `[log]`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct LogSection {
    /// The output format.
    pub format: LogFormat,
    /// The level, with per-module filters in the `RUST_LOG` style.
    pub level: String,
}

impl Default for LogSection {
    /// `auto` format at level `info`.
    fn default() -> Self {
        Self {
            format: LogFormat::Auto,
            level: "info".to_owned(),
        }
    }
}
