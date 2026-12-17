//! Samples and memory: series, coverage, parts, peaks and flows.

use super::{BTreeMap, Deserialize, Serialize, TaskMemoryView, Timestamp, ToSchema};
use schedr_model::{AttemptId, RunId};

/// Samples of each process over a range (decisions 464, 465), in buckets: the Metrics page's
/// charts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct SampleSeriesList {
    /// The range asked: `1h`, `24h`, `7d` or `30d`.
    pub range: String,
    /// Each point's width, in seconds.
    pub step_s: u32,
    /// The range's start (the first bucket's).
    pub from: Timestamp,
    /// Its end: when it was asked.
    pub to: Timestamp,
    /// Each process sampled in it, by ID.
    pub processes: Vec<ProcessSamplesView>,
    /// The minutes the deployment was sampled in each bucket (asked for every process): a
    /// deployment's total in a bucket is its processes' averages weighted by their minutes over
    /// these, so a process replaced within a bucket isn't counted twice.
    #[serde(default)]
    pub coverage: Vec<CoverageView>,
}

/// The minutes the deployment was sampled in a bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CoverageView {
    /// The bucket's start.
    pub at: Timestamp,
    /// Its minutes in which any process was sampled.
    pub minutes: u32,
}

/// A process's points over a range.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct ProcessSamplesView {
    /// The process.
    pub process_id: String,
    /// What it runs (`master`, `worker`, `webserver`), each with its node's ID, as sampled
    /// last.
    pub roles: BTreeMap<String, String>,
    /// Its buckets with samples, oldest first.
    pub points: Vec<SamplePointView>,
    /// Its container's memory limit as its latest sample says; none when unlimited (or not
    /// in a container).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_limit: Option<u64>,
    /// A worker's memory by part and its largest tasks, as sampled last (within a few
    /// minutes); none for another process.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parts: Option<WorkerPartsView>,
    /// Whether it has ended: no sample within three of the master's sample intervals before
    /// the samples were asked for (stopped, restarted as a new process, or lost).
    #[serde(default)]
    pub ended: bool,
}

/// A bucket of a process's samples: averages and peaks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct SamplePointView {
    /// The bucket's start.
    pub at: Timestamp,
    /// Resident memory, in bytes, on average: the process itself.
    pub resident_avg: u64,
    /// The highest.
    pub resident_peak: u64,
    /// Its whole memory, in bytes, on average: itself and, for a worker, its fork servers,
    /// wait step hosts and running tasks.
    pub memory_avg: u64,
    /// The highest.
    pub memory_peak: u64,
    /// The minutes this process was sampled in the bucket: its averages' weight in a
    /// deployment's total (see [`SampleSeriesList::coverage`]).
    pub minutes: u32,
    /// Cores used, on average; none before a second sample.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_avg: Option<f64>,
    /// The highest minute's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_peak: Option<f64>,
    /// Its container's memory, on average; none outside a cgroup v2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_avg: Option<u64>,
    /// The highest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_peak: Option<u64>,
    /// Its container's highest limit in the bucket; none when unlimited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_limit: Option<u64>,
    /// A worker's parts on average over the bucket's minutes (0 where it ran no worker).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parts: Option<PartsPointView>,
}

/// A worker's memory by part in a bucket, on average.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PartsPointView {
    /// Its fork servers'.
    pub fork_servers_bytes: u64,
    /// Its wait step hosts'.
    pub watcher_hosts_bytes: u64,
    /// Its extensions' services' (0 from an older webserver).
    #[serde(default)]
    pub services_bytes: u64,
    /// Its running tasks'.
    pub tasks_bytes: u64,
}

/// A worker's memory by part and its largest tasks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct WorkerPartsView {
    /// When sampled.
    pub at: Timestamp,
    /// Its fork servers', together.
    pub fork_servers_bytes: u64,
    /// Its wait step hosts', together.
    pub watcher_hosts_bytes: u64,
    /// Its extensions' services', together (0 from an older worker or webserver).
    #[serde(default)]
    pub services_bytes: u64,
    /// Its running tasks', together.
    pub tasks_bytes: u64,
    /// The largest of them, largest first.
    #[serde(default)]
    pub largest_tasks: Vec<TaskMemoryView>,
}

/// Every process's memory together over a range (decision 462's sparkline).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct MemoryTotals {
    /// Each point's width, in seconds.
    pub step_s: u32,
    /// The range's start.
    pub from: Timestamp,
    /// Its end: when it was asked.
    pub to: Timestamp,
    /// The whole memory, in bytes, of each bucket with samples, oldest first: the
    /// average of its minutes'.
    pub points: Vec<MemoryPointView>,
}

/// A bucket's total memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct MemoryPointView {
    /// The bucket's start.
    pub at: Timestamp,
    /// Every process's whole memory together, in bytes.
    pub resident: u64,
}

/// A task's last ended attempts' peak memory (decision 467): the task panel's chart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AttemptMemoryList {
    /// The task.
    pub task_id: String,
    /// Its memory budget in the DAG's current version (`memory=`), in bytes; none: the
    /// worker's share, which differs by worker.
    pub limit_bytes: Option<u64>,
    /// Its last ended attempts, all its runs and instances, the oldest first.
    pub attempts: Vec<AttemptMemoryView>,
}

/// An ended attempt's peak memory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AttemptMemoryView {
    /// The attempt.
    #[schema(value_type = String)]
    pub attempt_id: AttemptId,
    /// Its run.
    #[schema(value_type = String)]
    pub run_id: RunId,
    /// Its instance of a mapped task; none for a task that isn't mapped.
    pub map_index: Option<u32>,
    /// Its try.
    pub try_number: u32,
    /// How it ended (`success`, `oom_killed`, ...).
    pub status: String,
    /// Its peak memory (the watchdog's PSS), in bytes; none when it wasn't read.
    pub peak_memory_bytes: Option<u64>,
    /// When it ended.
    pub ended_at: Timestamp,
}

/// Each task's p95 peak memory over its recent attempts against its limit (decision 467):
/// the DAG page's table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct DagMemoryList {
    /// Attempts ended since this (30 days before the request), of the DAG's 1000 runs ended
    /// last since then and those still going, are counted.
    pub since: Timestamp,
    /// The tasks with such attempts: those with a limit closest to it first, then the
    /// others by their p95, highest first.
    pub tasks: Vec<TaskPeakView>,
}

/// A task's peaks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct TaskPeakView {
    /// The task.
    pub task_id: String,
    /// The attempts counted: those with a peak, the newest 1000 at most.
    pub attempts: u32,
    /// The 95th percentile of their peaks (nearest rank), in bytes.
    pub p95_bytes: u64,
    /// The highest, in bytes.
    pub max_bytes: u64,
    /// Of them, how many were killed for their memory.
    pub oom_killed: u32,
    /// Its memory budget in the DAG's current version, in bytes; none: the worker's share.
    pub limit_bytes: Option<u64>,
    /// `p95_bytes` over `limit_bytes`; none without a limit.
    pub of_limit: Option<f64>,
}

/// The attempts of a range in buckets (decision 494): how many ended, by how, and how long
/// those started took from their assignment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TaskFlowList {
    /// The range asked: `1h`, `24h`, `7d` or `30d`.
    pub range: String,
    /// Each point's width, in seconds.
    pub step_s: u32,
    /// The range's start (the first bucket's).
    pub from: Timestamp,
    /// Its end: when it was asked.
    pub to: Timestamp,
    /// Every bucket of the range, oldest first, empty ones included.
    pub buckets: Vec<TaskFlowView>,
}

/// One bucket's attempts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TaskFlowView {
    /// The bucket's start.
    pub at: Timestamp,
    /// Attempts that ended in it and succeeded.
    pub succeeded: u64,
    /// Those that failed: `failed`, `timed_out`, `oom_killed`.
    pub failed: u64,
    /// Those stopped by something else: `cancelled`, `interrupted`, `lost`,
    /// `assignment_expired`.
    pub stopped: u64,
    /// Attempts that started in it.
    pub started: u64,
    /// Their median time from assignment to start, in milliseconds (none: none started).
    pub start_p50_ms: Option<u64>,
    /// Their 95th percentile, in milliseconds.
    pub start_p95_ms: Option<u64>,
}
