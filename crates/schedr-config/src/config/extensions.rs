//! `[extensions]`.

use super::{
    BTreeMap, Deserialize, Duration, DurationText, JsonSchema, Serialize, SizeText,
    deserialize_duration, deserialize_size, serialize_duration, serialize_size,
};

/// `[extensions]`: the plugins that run a worker's extension tasks (decision 510), each a table
/// named by its extension (`[extensions.spark]`), beside the section's own `discover`.
#[derive(Debug, Clone, PartialEq, Default, Deserialize, Serialize, JsonSchema)]
#[serde(default)]
pub struct ExtensionsSection {
    /// Also offer each `schedr-ext-*` executable on `PATH`, as its `--describe` says (a plugin
    /// configured here wins for its name). Off by default: what a worker runs is what its
    /// configuration names.
    pub discover: bool,
    /// The plugins, by extension name.
    #[serde(flatten)]
    pub plugins: BTreeMap<String, ExtensionPlugin>,
}

/// `[extensions.<name>]`: the plugin that runs an extension's tasks, as its own process in a
/// task slot.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExtensionPlugin {
    /// The plugin's program and its arguments, each one argument (never a shell string): the
    /// first an absolute path, or a name found on `PATH`.
    pub command: Vec<String>,
    /// The versions of the extension it serves, matched exactly against a task's.
    pub versions: Vec<String>,
    /// Its metrics' declarations (decision 513); set, they win over its hello's.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub metrics: Vec<schedr_model::extension::MetricDeclaration>,
    /// Its page's panels; set, they win over its hello's.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub panels: Vec<schedr_model::extension::Panel>,
    /// Its notification events (M5.2i8); set, they win over its hello's.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notifications: Vec<schedr_model::extension::NotificationDeclaration>,
    /// The most series each of its metrics keeps before new ones are folded into `other`.
    #[serde(default = "default_max_series")]
    pub max_series: u32,
    /// Its service (decision 518): one long-running process per worker for what its attempts
    /// share (a client, a watch, a warm session), its program and arguments as `command`'s;
    /// none, no service.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub service: Vec<String>,
    /// How long the service has to say `ready` after it starts; past it, it counts as crashed.
    #[serde(
        default = "default_service_ready_timeout",
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub service_ready_timeout: Duration,
    /// The memory the service's process group may use; past it, it is killed and restarted.
    /// Taken off the memory the worker's task budgets are split from (DN29).
    #[serde(
        default = "default_service_memory",
        deserialize_with = "deserialize_size",
        serialize_with = "serialize_size"
    )]
    #[schemars(with = "SizeText")]
    pub service_memory: u64,
    /// How many restarts within `service_settle` the service may have; one more and the
    /// extension is turned off on that worker until `service_settle` has passed since the first.
    #[serde(default = "default_service_restarts")]
    pub service_restarts: u32,
    /// How long the service has to answer an attempt's connection (`attempt_accepted`, DN32);
    /// unanswered, the attempt fails and counts towards `service_timeouts`.
    #[serde(
        default = "default_service_accept_timeout",
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub service_accept_timeout: Duration,
    /// How many of its attempts timing out in a row, or their connections going unanswered,
    /// count as the service's crash (DN31, DN32): it is killed and started again, counting
    /// towards `service_restarts`. 0: never.
    #[serde(default = "default_service_timeouts")]
    pub service_timeouts: u32,
    /// The window `service_restarts` counts in, and how long the extension stays turned off.
    #[serde(
        default = "default_service_settle",
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub service_settle: Duration,
    /// The secrets the service is given: read by the worker at each start and sent in its
    /// welcome, never in its environment; the service may ask for one of them again.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub service_secrets: Vec<schedr_model::secret::SecretName>,
    /// The built-in service metrics collected for its service: `true` (all three), `false`
    /// (none), or the names of those kept (`["service_memory_bytes"]`); one left out isn't
    /// collected at all.
    #[serde(default)]
    pub builtin_service_metrics: BuiltinServiceMetrics,
}

/// `[extensions.<name>] builtin_service_metrics`: all, none, or the ones named.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum BuiltinServiceMetrics {
    /// `true`: all three; `false`: none.
    All(bool),
    /// The names of those kept.
    Named(Vec<String>),
}

impl Default for BuiltinServiceMetrics {
    fn default() -> Self {
        Self::All(true)
    }
}

impl BuiltinServiceMetrics {
    /// The names of those kept, in [`schedr_model::extension::BUILTIN_SERVICE_METRICS`]'s
    /// order; a name not among them is left out (refused when the configuration is read).
    #[must_use]
    pub fn kept(&self) -> Vec<&'static str> {
        schedr_model::extension::BUILTIN_SERVICE_METRICS
            .into_iter()
            .filter(|name| match self {
                Self::All(all) => *all,
                Self::Named(named) => named.iter().any(|n| n == name),
            })
            .collect()
    }
}

pub(super) const fn default_max_series() -> u32 {
    schedr_model::extension::DEFAULT_MAX_SERIES
}

pub(super) const fn default_service_ready_timeout() -> Duration {
    Duration::from_mins(1)
}

pub(super) const fn default_service_memory() -> u64 {
    256 * 1024 * 1024
}

pub(super) const fn default_service_restarts() -> u32 {
    5
}

pub(super) const fn default_service_accept_timeout() -> Duration {
    Duration::from_secs(10)
}

pub(super) const fn default_service_timeouts() -> u32 {
    3
}

pub(super) const fn default_service_settle() -> Duration {
    Duration::from_hours(24)
}
