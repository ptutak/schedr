//! Backfills.

use super::{BackfillRecord, Deserialize, RunState, Serialize, Timestamp, ToSchema};

/// A backfill to create (`schedr runs backfill`, decisions 363, 364, 400-404): a run per fire
/// time of `[from, to]` with no successful, queued or running run, oldest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct BackfillRequest {
    /// The range's first moment (inclusive).
    pub from: Timestamp,
    /// Its last moment (inclusive); now if not given, and a later one ends at now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<Timestamp>,
    /// A run for every fire time of the range, not only the missing ones (`--all`).
    #[serde(default)]
    pub all: bool,
    /// Values for every run's parameters, as JSON, over the DAG's defaults; checked once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub params: Option<serde_json::Map<String, serde_json::Value>>,
    /// Count only: the command's result says what would be created, and nothing is.
    #[serde(default)]
    pub dry_run: bool,
}

/// A backfill's runs by state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct BackfillRunCounts {
    /// Waiting for `max_active_runs`, behind the other kinds of runs.
    pub queued: u32,
    /// Running.
    pub running: u32,
    /// Succeeded.
    pub success: u32,
    /// Failed.
    pub failed: u32,
    /// Cancelled.
    pub cancelled: u32,
}

/// A backfill (decision 403).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct BackfillView {
    /// Its ID (the command's that created it).
    pub backfill_id: String,
    /// Its DAG.
    pub dag_id: String,
    /// The range's first moment.
    pub from: Timestamp,
    /// Its last moment (now, when it was asked for one later).
    pub to: Timestamp,
    /// Whether every fire time got a run (`--all`).
    pub all: bool,
    /// Who asked for it.
    pub requested_by: String,
    /// When.
    pub created_at: Timestamp,
    /// The fire times of its range.
    pub fire_times: u32,
    /// How many of them got a run; the others were skipped.
    pub created_runs: u32,
    /// Its runs by state.
    pub runs: BackfillRunCounts,
    /// Whether some of its runs are queued or running: what cancelling it would cancel.
    pub unfinished: bool,
}

impl From<&BackfillRecord> for BackfillView {
    fn from(backfill: &BackfillRecord) -> Self {
        let mut runs = BackfillRunCounts::default();
        for (state, count) in &backfill.runs {
            let slot = match state {
                RunState::Queued => &mut runs.queued,
                RunState::Running => &mut runs.running,
                RunState::Success => &mut runs.success,
                RunState::Failed => &mut runs.failed,
                RunState::Cancelled => &mut runs.cancelled,
            };
            *slot += count;
        }
        Self {
            backfill_id: backfill.id.clone(),
            dag_id: backfill.dag_id.to_string(),
            from: backfill.range_from,
            to: backfill.range_to,
            all: backfill.all_fire_times,
            requested_by: backfill.requested_by.clone(),
            created_at: backfill.created_at,
            fire_times: backfill.fire_times,
            created_runs: backfill.created_runs,
            runs,
            unfinished: backfill.unfinished(),
        }
    }
}

/// A DAG's backfills, newest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct BackfillList {
    /// The backfills.
    pub backfills: Vec<BackfillView>,
}
