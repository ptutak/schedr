//! `[worker]`.

use super::{
    Deserialize, Duration, DurationText, IpAddr, Ipv4Addr, JsonSchema, MemoryReserve, PathBuf,
    Serialize, SizeText, deserialize_duration, deserialize_mode_text,
    deserialize_optional_duration, deserialize_optional_size, serialize_duration,
    serialize_optional_duration, serialize_optional_size,
};

/// How a worker stores its tasks' structured log lines (`[worker] log_format`, decision 514).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum TaskLogFormat {
    /// Each as the JSON line its task wrote.
    #[default]
    Json,
    /// Each as schedr's readable line.
    Plain,
}

/// `[worker]`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct WorkerSection {
    /// The worker's ID, stable across restarts; the host name when not set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Task slots.
    pub slots: u32,
    /// Whether the worker keeps a waiting queue: ready tasks assigned past its slots, each
    /// started as a slot frees, with no round between (decision 509). A queued task that waits
    /// longer than the cluster's usual is given back. `false`: tasks are assigned only into
    /// free slots.
    pub queue: bool,
    /// The queues served; none serves `default`.
    pub queues: Vec<String>,
    /// Where task logs, the journal (`journal/<id>`; keep it across restarts), the copies of
    /// the DAG roots' code that parse jobs and tasks import from (`code/<id>`, one or two per
    /// root, read-only) and (in standalone) the SQLite database go; `$XDG_DATA_HOME/schedr`
    /// (else `~/.local/share/schedr`) when not set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_dir: Option<PathBuf>,
    /// Where commands' connection files go while their attempts run (`.pgpass`, SSH keys:
    /// secrets as files their tools read), in a folder per worker; the worker's user's own,
    /// mode 0700, or the worker refuses to start. In memory when not set: under `/dev/shm`
    /// where it exists, else `connections/` in `data_dir`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection_dir: Option<PathBuf>,
    /// Agent environment variables passed to tasks besides the allow-list.
    pub pass_env: Vec<String>,
    /// The master's gRPC URL, e.g. `https://schedr-master:8070` (`http://` with `[tls] mode =
    /// "mesh"`); required by `schedr worker`
    /// (`schedr standalone` connects to its own master).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub master_url: Option<String>,
    /// How long running tasks get when the worker is asked to stop (SIGTERM): match the
    /// pod's `terminationGracePeriodSeconds`.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub termination_grace_period: Duration,
    /// For a task still running when a drain's time is up: from its SIGTERM to its SIGKILL
    /// (the drain's own, instead of `[master] cancel_grace`). The running tasks get
    /// `termination_grace_period` minus this and `drain_report_period`, whose sum must not
    /// exceed it.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub drain_terminate_period: Duration,
    /// The address the log endpoint listens on (all interfaces by default; `schedr
    /// standalone` always listens on 127.0.0.1).
    pub log_bind: IpAddr,
    /// The log endpoint's port (0: a free one).
    pub log_port: u16,
    /// The host the webserver reaches the log endpoint at, sent to the master (e.g. the pod's
    /// DNS name through a headless Service); the host name when not set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_address: Option<String>,
    /// Task logs older than this are deleted.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub log_retention: Duration,
    /// Beyond this many bytes of logs the oldest are deleted; no limit when not set.
    #[serde(
        deserialize_with = "deserialize_optional_size",
        serialize_with = "serialize_optional_size",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<SizeText>")]
    pub log_max_size: Option<u64>,
    /// The mode of the log files the worker creates (task, attempt, parse and watcher-host
    /// logs), in octal: owner-only `"0600"` by default, as the journal and connection files. A
    /// log shipper reading them under another uid needs them opened on purpose: `"0640"` for
    /// one in the worker's group. At most `"0644"`, and the owner always reads and writes.
    #[serde(deserialize_with = "deserialize_mode_text")]
    pub log_mode: String,
    /// How a task's structured log lines (decision 514) are stored in its log: `"json"` (the
    /// default), each the JSON line its task wrote, for a log shipper to read; `"plain"`, each
    /// as schedr's readable line (time, level, message, fields). The UI shows both alike, and a
    /// log stored as JSON downloads either way.
    pub log_format: TaskLogFormat,
    /// Each task's memory budget; when not set, (the pod's limit − 10 %) ÷ slots.
    #[serde(
        deserialize_with = "deserialize_optional_size",
        serialize_with = "serialize_optional_size",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<SizeText>")]
    pub memory_budget: Option<u64>,
    /// The part of the pod's memory limit kept out of task budgets (for schedr's own process):
    /// a percentage (`25%`) or a size (`1GiB`); when not set, 10 % for `schedr worker` and 25 %
    /// for `schedr standalone` (whose process also runs the master and the API). Not used when
    /// `memory_budget` is set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_reserve: Option<MemoryReserve>,
    /// How long a started Python runner has to say hello. Raise it where the interpreter is
    /// slow to start (cold storage, a loaded machine); a runner that can't start is noticed
    /// this much later.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub runner_start_timeout: Duration,
    /// How long a fork server may take to import its preloaded libraries. Raise it for large
    /// preload lists or slow storage; until it is up, tasks are spawned instead.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub fork_server_preload_timeout: Duration,
    /// How long one try of a cleanup may run, for a task that doesn't set `cleanup_timeout`.
    /// The attempt holds its slot meanwhile: raise it if your cleanups wait on slow systems,
    /// lower it to free slots sooner. When not set, 5 minutes or what a drain leaves of
    /// `termination_grace_period` for a cleanup, whichever is shorter (25 s with the defaults;
    /// B252: a longer one is lost when the pod is killed at the grace period's end), at least
    /// 1 s.
    #[serde(
        deserialize_with = "deserialize_optional_duration",
        serialize_with = "serialize_optional_duration",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<DurationText>")]
    pub cleanup_timeout: Option<Duration>,
    /// How long one try of a resource's cleanup may run, for one that doesn't set `timeout`.
    /// It ends a cleanup hung on a system that never answers, which can't be cancelled with
    /// its run and holds the run (and its `max_active_runs` slot) until it ends. Raise it for
    /// teardowns that take longer (a cluster's deletion), lower it to notice a hang sooner.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub resource_cleanup_timeout: Duration,
    /// How long a fork server whose preloaded library fails to import is retried (with
    /// backoff, from the first failure), for what isn't ready when the pod starts (a
    /// sidecar's network, a mount); `0s`: not retried. Threads after preloading and a version
    /// mismatch are never retried (they don't change until the image does).
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub fork_server_import_retry: Duration,
}

impl Default for WorkerSection {
    /// The host name, 2 slots, the `default` queue, the default data directory, 30 s of grace
    /// (Kubernetes' default) of which the last 5 s stop and report what still runs (3 s to
    /// SIGKILL, 2 s to report), the log endpoint on port 8081 of every interface, logs kept for
    /// 30 days and mode 0600, the memory budget from the pod's limit, sampled every second, 30 s for a runner
    /// to start, 5 minutes for a fork server to preload and for a cleanup's try, 30 minutes for
    /// a resource cleanup's try, a fork server's failing import retried for 20 minutes.
    fn default() -> Self {
        Self {
            id: None,
            slots: 2,
            queue: true,
            queues: Vec::new(),
            data_dir: None,
            connection_dir: None,
            pass_env: Vec::new(),
            termination_grace_period: Duration::from_secs(30),
            drain_terminate_period: Duration::from_secs(3),
            master_url: None,
            log_bind: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            log_port: 8081,
            log_address: None,
            log_retention: Duration::from_hours(24 * 30),
            log_max_size: None,
            log_mode: "0600".to_owned(),
            log_format: TaskLogFormat::Json,
            memory_budget: None,
            memory_reserve: None,
            runner_start_timeout: Duration::from_secs(30),
            fork_server_preload_timeout: Duration::from_mins(5),
            cleanup_timeout: None,
            resource_cleanup_timeout: Duration::from_mins(30),
            fork_server_import_retry: Duration::from_mins(20),
        }
    }
}

/// `[worker] log_mode` as a mode: octal, within 0644, with the owner's read and write; `None`
/// for one that isn't.
#[must_use]
pub fn log_mode(text: &str) -> Option<u32> {
    let digits = text.strip_prefix("0o").unwrap_or(text);
    if digits.is_empty() || digits.len() > 4 {
        return None;
    }
    let mode = u32::from_str_radix(digits, 8).ok()?;
    (mode & !0o644 == 0 && mode & 0o600 == 0o600).then_some(mode)
}
