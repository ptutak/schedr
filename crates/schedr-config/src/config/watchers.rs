//! `[watchers]`, `[triggers]` and `[sensors]`.

use super::{
    Deserialize, Duration, DurationText, JsonSchema, Serialize, SizeText, deserialize_duration,
    deserialize_size, serialize_duration, serialize_size,
};

/// `[watchers]`: the worker's watcher hosts, which run wait steps.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct WatchersSection {
    /// How many wait steps a worker runs at once, apart from `[worker] slots`. 0: none.
    pub slots: u32,
    /// How long a wait step may hold its host's event loop before reaching an `await`. Past it
    /// the host is killed: the wait step fails with `blocked_event_loop`, and the others on the
    /// host start again without using a retry.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub block_limit: Duration,
    /// The memory all of a worker's hosts may use together. Past it the largest is killed: its
    /// wait steps end `lost`, each using a retry.
    #[serde(
        deserialize_with = "deserialize_size",
        serialize_with = "serialize_size"
    )]
    #[schemars(with = "SizeText")]
    pub memory_budget: u64,
    /// After how many times in a row a wait step gets its host killed it is switched off: its
    /// attempts then fail at once, until it succeeds on new code or `schedr sensors switch-on`.
    /// 0: never.
    pub switch_off_after: u32,
    /// After how many calls in a row that each ran past its `every` a sensor's poke fails
    /// (`PokeTooSlowError`). A call may run on past `every` to three times it, then it is
    /// cancelled and fails at once. 1 (or 0): at the first.
    pub poke_overruns: u32,
}

impl Default for WatchersSection {
    fn default() -> Self {
        Self {
            slots: 500,
            block_limit: Duration::from_secs(30),
            memory_budget: 1024 * 1024 * 1024,
            switch_off_after: 3,
            poke_overruns: 3,
        }
    }
}

/// `[triggers]`: event triggers (`@trigger`, `@trigger.poke`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct TriggersSection {
    /// How many queued event runs a DAG may have before its trigger is stopped. It starts again
    /// from its bookmark once they have all started: the events wait in the source, not in
    /// schedr's database.
    pub max_queued_events: u32,
    /// How many errors in a row make a trigger `failing`.
    pub failing_after: u32,
    /// The time between SIGTERM and SIGKILL when a trigger is stopped (a restart, a cancel, a
    /// maintenance drain, its worker losing the master; a worker shutting down gives it
    /// `[worker] drain_terminate_period`): short, as a trigger's work is its source's, read
    /// again from its bookmark. A lost worker's trigger is started elsewhere only after it, so
    /// one never runs in two places. Tasks and wait steps keep `[master] cancel_grace`.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub cancel_grace: Duration,
}

impl Default for TriggersSection {
    fn default() -> Self {
        Self {
            max_queued_events: 1000,
            failing_after: 5,
            cancel_grace: Duration::from_secs(5),
        }
    }
}

/// `[sensors]`: wait steps (`@sensor`, `@sensor.poke`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct SensorsSection {
    /// How long a wait step without a `max_wait` of its own waits, before it ends with the
    /// `TimedOut` outcome.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub default_max_wait: Duration,
}

impl Default for SensorsSection {
    fn default() -> Self {
        Self {
            default_max_wait: Duration::from_hours(24),
        }
    }
}
