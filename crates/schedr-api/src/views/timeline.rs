//! Timelines.

use super::{Deserialize, Serialize, Timestamp, ToSchema};

/// A line of a run's or a DAG's timeline (M5.3k): what the master did and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TimelineLineView {
    /// Larger is newer: `before=` it lists those older.
    pub id: i64,
    /// When, master time.
    pub at: Timestamp,
    /// `info`, `warning` (held back by something outside it) or `error`.
    pub level: String,
    /// The task it is about, in a run's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// That task's map index, a mapped one's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub map_index: Option<i32>,
    /// What happened and why, masked.
    pub message: String,
}

/// A page of a timeline, newest first. Not durable: the master may drop lines when it can't
/// write them, and keeps the newest few hundred.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TimelineList {
    /// The lines.
    pub lines: Vec<TimelineLineView>,
}
