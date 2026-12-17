//! Attempts, their cleanups and usage, and their logs.

use super::{AttemptRecord, Deserialize, IntoParams, Serialize, Timestamp, ToSchema, mask_text};
use schedr_model::{AttemptId, RunId, WorkerId};

/// An attempt of a task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct AttemptView {
    /// Its ID.
    #[schema(value_type = String)]
    pub attempt_id: AttemptId,
    /// Its try number.
    pub try_number: u32,
    /// The worker it ran on.
    #[schema(value_type = Option<String>)]
    pub worker_id: Option<WorkerId>,
    /// How it ended (`success`, `failed`, `timed_out`, ...); none while it runs.
    pub status: Option<String>,
    /// The process's exit code.
    pub exit_code: Option<i32>,
    /// The error kind schedr recognised.
    pub error_kind: Option<String>,
    /// The structured error summary (exception, message, traceback).
    #[schema(value_type = Option<Object>)]
    pub error_summary: Option<serde_json::Value>,
    /// When it was assigned.
    pub assigned_at: Timestamp,
    /// When the worker started it.
    pub started_at: Option<Timestamp>,
    /// When it ended.
    pub ended_at: Option<Timestamp>,
    /// How long it ran, measured by the worker (the timestamps come from the master's wall
    /// clock, so don't subtract them); none while it runs or for attempts ended by the master.
    pub duration_ms: Option<u64>,
    /// The peak memory of its processes, sampled by the worker (about once a second); none
    /// when it wasn't measured.
    pub peak_memory_bytes: Option<u64>,
    /// How the worker started it: `spawn` (a new process: an interpreter for a Python task,
    /// the command for a command task) or `fork` (from the fork server); none until the
    /// worker reported its start.
    pub start_method: Option<String>,
    /// What its process used, with the children it reaped (its parent's view at its exit);
    /// none while it runs, when the worker couldn't read it, or for attempts ended by the
    /// master.
    pub usage: Option<UsageView>,
    /// Whether its process dumped core (ended by a signal).
    pub core_dumped: bool,
    /// Its cleanup; none for a task without one.
    #[serde(default)]
    pub cleanup: Option<CleanupView>,
    /// The run a `TriggerDagOperator`'s attempt started (no worker runs it).
    #[serde(default)]
    #[schema(value_type = Option<String>)]
    pub chained_run_id: Option<RunId>,
    /// The statuses it reported, oldest first (an extension task's phases; decision 513):
    /// at most 100, the first and the latest kept.
    #[serde(default)]
    pub statuses: Vec<AttemptStatusView>,
    /// The links it reported (a pod's page, a console), at most 10.
    #[serde(default)]
    pub links: Vec<AttemptLinkView>,
}

/// A status an attempt reported.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct AttemptStatusView {
    /// When its worker got it.
    pub at: Timestamp,
    /// Its phase.
    pub phase: String,
    /// More about it.
    pub message: Option<String>,
    /// How far along, 0 to 1.
    pub progress: Option<f64>,
}

/// A link an attempt reported.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AttemptLinkView {
    /// What it links to.
    pub label: String,
    /// Its URL, http or https.
    pub url: String,
}

/// An attempt's cleanup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CleanupView {
    /// How it ended (`ok`, `failed`, `worker_lost`, `not_needed`); none until it has.
    pub result: Option<String>,
    /// The tries it made.
    pub tries: Option<u32>,
    /// How long its tries ran, measured by the worker.
    pub duration_ms: Option<u64>,
    /// The error kind of its last failed try.
    pub error_kind: Option<String>,
    /// The structured error summary of its last failed try.
    #[schema(value_type = Option<Object>)]
    pub error_summary: Option<serde_json::Value>,
    /// How many times it moved to another worker (`cleanup_anywhere`).
    pub moves: u32,
    /// The handles the attempt registered (`{"handle_type": ..., "value": ...}`), masked, in
    /// order.
    #[schema(value_type = Vec<Object>)]
    pub handles: Vec<serde_json::Value>,
}

/// What an attempt's process used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct UsageView {
    /// CPU time in user mode, in microseconds.
    pub user_cpu_micros: u64,
    /// CPU time in the kernel, in microseconds.
    pub system_cpu_micros: u64,
    /// The peak resident set size, in bytes; for a forked process it includes the pages it
    /// shares with the fork server (`peak_memory_bytes`, the watchdog's PSS, doesn't); none
    /// for a spawned process (its memory is gone when the worker reads it).
    pub peak_rss_bytes: Option<u64>,
    /// Page faults that needed I/O.
    pub major_faults: u64,
    /// Times it gave up the CPU (waiting for I/O or a lock), with its threads and reaped
    /// children; none for a spawned process (only its leader thread's could be read).
    pub voluntary_context_switches: Option<u64>,
    /// Times it was preempted; none as for `voluntary_context_switches`.
    pub involuntary_context_switches: Option<u64>,
}

impl From<&AttemptRecord> for AttemptView {
    fn from(attempt: &AttemptRecord) -> Self {
        Self {
            attempt_id: attempt.id.clone(),
            try_number: attempt.try_number,
            worker_id: attempt.worker_id.clone(),
            status: attempt.status.map(|s| s.to_string()),
            exit_code: attempt.exit_code,
            error_kind: attempt.error_kind.clone(),
            error_summary: attempt
                .error_summary
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok())
                .map(|mut summary| {
                    schedr_config::masked::mask(&mut summary);
                    summary
                }),
            assigned_at: attempt.assigned_at,
            started_at: attempt.started_at,
            ended_at: attempt.ended_at,
            duration_ms: attempt.duration_ms,
            peak_memory_bytes: attempt.peak_memory_bytes,
            start_method: attempt.start_method.clone(),
            usage: attempt.usage.map(|u| UsageView {
                user_cpu_micros: u.user_cpu_micros,
                system_cpu_micros: u.system_cpu_micros,
                peak_rss_bytes: u.peak_rss_bytes,
                major_faults: u.major_faults,
                voluntary_context_switches: u.voluntary_context_switches,
                involuntary_context_switches: u.involuntary_context_switches,
            }),
            core_dumped: attempt.core_dumped,
            cleanup: (!attempt.cleanup.is_empty()).then(|| CleanupView {
                result: attempt.cleanup.result.map(|r| r.to_string()),
                tries: attempt.cleanup.tries,
                duration_ms: attempt.cleanup.duration_ms,
                error_kind: attempt.cleanup.error_kind.clone(),
                error_summary: attempt
                    .cleanup
                    .error_summary
                    .as_deref()
                    .and_then(|s| serde_json::from_str(s).ok())
                    .map(|mut summary| {
                        schedr_config::masked::mask(&mut summary);
                        summary
                    }),
                moves: attempt.cleanup.moves,
                handles: attempt
                    .cleanup
                    .handles
                    .iter()
                    .map(|h| shown_handle(h))
                    .collect(),
            }),
            chained_run_id: attempt.chained_run_id.clone(),
            statuses: attempt
                .statuses
                .iter()
                // Masked by pattern too, as handles are (agy's review of M5.2i5).
                .map(|s| AttemptStatusView {
                    at: s.at,
                    phase: mask_text(&s.phase),
                    message: s.message.as_deref().map(mask_text),
                    progress: s.progress,
                })
                .collect(),
            links: attempt
                .links
                .iter()
                .map(|l| AttemptLinkView {
                    label: mask_text(&l.label),
                    url: mask_text(&l.url),
                })
                .collect(),
        }
    }
}

/// A stored handle as shown: masked as a task's data, by its field names and texts (the agent
/// masked only the secrets the attempt read); one that doesn't parse is shown as `{"unreadable": <text>}`,
/// masked, rather than left out.
pub(super) fn shown_handle(stored: &str) -> serde_json::Value {
    let mut value = serde_json::from_str(stored)
        .unwrap_or_else(|_| serde_json::json!({ "unreadable": mask_text(stored) }));
    schedr_config::masked::mask_data(&mut value);
    value
}

/// A task's attempts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct AttemptList {
    /// Oldest first.
    pub attempts: Vec<AttemptView>,
}

/// Which part of a log to read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct LogQuery {
    /// The first byte wanted (0 by default): the `next` of the previous part, to follow a log.
    #[serde(default)]
    pub from: Option<u64>,
    /// At most this many bytes (1 MiB by default; between 4 bytes, one character, and that).
    #[serde(default)]
    pub limit: Option<u64>,
    /// The instance of a mapped task, from 0 (required for one).
    #[serde(default)]
    pub map_index: Option<i32>,
}

/// A part of an attempt's log, read from the worker that ran it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct LogChunk {
    /// The attempt.
    #[schema(value_type = String)]
    pub attempt_id: AttemptId,
    /// Its try number.
    pub try_number: u32,
    /// The worker it ran on (and that answered).
    #[schema(value_type = String)]
    pub worker_id: WorkerId,
    /// The first byte of `content`: the one asked for, or past it, at the start of the next
    /// line, when that one is inside a line.
    pub from: u64,
    /// Where the next part starts: the byte after `content`, or past it, after the part of
    /// a line longer than a part that isn't shown.
    pub next: u64,
    /// The log's size when it was read.
    pub size: u64,
    /// Whether the attempt still runs (its log may grow).
    pub running: bool,
    /// The log's text, whole lines only (a running attempt's last line once it ends), with
    /// its secrets masked: a password in an address, a value after a name like `password=`
    /// (invalid UTF-8 replaced by `U+FFFD`). A line longer than the part asked for is shown
    /// to its last whitespace in it, then `… (the rest of this line is not shown: it is over
    /// N bytes)`, its rest passed over.
    pub content: String,
}
