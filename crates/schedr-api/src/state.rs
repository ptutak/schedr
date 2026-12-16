//! What every request handler shares.

use std::sync::Arc;

use jiff::Timestamp;
use schedr_db::Database;
use schedr_model::SchedrVersion;

use crate::auth::Auth;
use crate::events::Feed;
use crate::logs::{HttpLogSource, LogSource};
use crate::metrics::ApiMetrics;

#[cfg(test)]
mod tests;

pub use crate::auth::ANONYMOUS;

/// The webserver's shared state.
#[derive(Debug, Clone)]
pub struct ApiState {
    /// The database (read directly; actions are command rows).
    pub db: Database,
    /// The server's version, for the version check.
    pub version: SchedrVersion,
    /// The server's full version, sent in `Schedr-Server-Version`.
    pub version_text: &'static str,
    /// Who the user is (`[webserver.auth]`, and the UI's proof: see [`crate::auth`]).
    pub auth: Auth,
    /// The clock (replaced in tests).
    pub clock: fn() -> Timestamp,
    /// Where task logs come from (the workers).
    pub logs: Arc<dyn LogSource>,
    /// The webserver's metrics.
    pub metrics: ApiMetrics,
    /// How long a connection test may take when its request doesn't say.
    pub connection_test_timeout: std::time::Duration,
    /// The workers' heartbeat interval: a poke trigger whose last call ended longer ago than
    /// three times its `every` plus this is stuck.
    pub heartbeat_interval: std::time::Duration,
    /// What changed, for `GET /api/v1/changes`.
    pub feed: Feed,
    /// The largest posted event's data (`[events] max_size`).
    pub max_event_size: usize,
    /// This webserver as a node of its deployment (`GET /api/v1/deployment`), its
    /// configuration masked.
    pub node: Arc<crate::views::NodeView>,
    /// What this process uses now (decision 463); none by default (the binary reads `/proc`).
    pub usage: fn() -> Option<schedr_model::usage::NodeUsage>,
    /// The Metrics endpoints' final buckets, kept between requests.
    pub series: Arc<crate::series::cache::SeriesCache>,
    /// The Metrics page's throughput and start latency's final buckets, kept the same way.
    pub flow: Arc<crate::task_flow::FlowCache>,
    /// How far its reads reach and what they allow (decision 493).
    pub limits: ApiLimits,
    /// This deployment's messages to others (decision 543): its sender name and its outbox's.
    pub messages: Messages,
    /// `[parcels]` and their timings (decision 549).
    pub parcels: Parcels,
}

/// What the webserver needs of `[messages]` and the mailbox's hidden settings (decision notes
/// 57, 58 and 67).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Messages {
    /// `[messages] sender`: unset, this deployment sends nothing.
    pub sender: Option<String>,
    /// `[messages] outbox_max`: past it a send is refused.
    pub outbox_max: u64,
    /// `[messages] inbox_per_sender`: past it the oldest of a name and sender go.
    pub inbox_per_sender: std::num::NonZeroU64,
    /// The most messages the outbox gives a postman at once, and a delivery takes
    /// (`WEBSERVER__MAILBOX_BATCH`).
    pub batch: usize,
    /// How long a message given out waits before it is given out again.
    pub retry: schedr_db::messages::Retry,
    /// The most bytes one delivery to the inbox may carry (`WEBSERVER__MAILBOX_BODY`).
    pub body: usize,
    /// How long a postman's lease on the outbox lasts (`WEBSERVER__POSTMAN_LEASE`, decision
    /// note 80).
    pub postman_lease: jiff::SignedDuration,
    /// `[messages] outbox_max_age`: a postman not seen for as long is forgotten.
    pub outbox_max_age: jiff::SignedDuration,
}

/// What the API needs of `[parcels]` (decision 549).
#[derive(Debug, Clone)]
pub struct Parcels {
    /// `[parcels] max_returns`: how many times a Parcel comes back unread before it expires.
    pub max_returns: u32,
    /// `[parcels] outbox_max`: past it a Parcel send is refused.
    pub outbox_max: u64,
    /// `[parcels] longest_wait`: a Parcel received with a deadline further is refused.
    pub longest_wait: jiff::SignedDuration,
    /// `[parcels] depot_per_sender`: past it a depot refuses a sender's new Parcel (`full`).
    pub depot_per_sender: std::num::NonZeroU64,
    /// How long a Parcel sent waits for its receipt before it is repeated, doubling
    /// (`WEBSERVER__PARCEL_REPEAT_FIRST`, `_MOST`).
    pub repeat: schedr_db::messages::Retry,
    /// How long past its sender's deadline a Parcel received is remembered
    /// (`WEBSERVER__PARCEL_SKEW`, decision note 101).
    pub skew: jiff::SignedDuration,
}

impl Default for Parcels {
    /// The configuration's defaults.
    fn default() -> Self {
        Self {
            max_returns: 3,
            outbox_max: 100_000,
            longest_wait: jiff::SignedDuration::from_hours(7 * 24),
            depot_per_sender: std::num::NonZeroU64::new(10_000)
                .unwrap_or(std::num::NonZeroU64::MIN),
            repeat: schedr_db::messages::Retry {
                first: jiff::SignedDuration::from_secs(10),
                most: jiff::SignedDuration::from_mins(5),
            },
            skew: jiff::SignedDuration::from_hours(1),
        }
    }
}

impl Default for Messages {
    /// The configuration's defaults: no sender.
    fn default() -> Self {
        Self {
            sender: None,
            outbox_max: 100_000,
            inbox_per_sender: std::num::NonZeroU64::new(10_000)
                .unwrap_or(std::num::NonZeroU64::MIN),
            batch: 500,
            retry: schedr_db::messages::Retry {
                first: jiff::SignedDuration::from_secs(10),
                most: jiff::SignedDuration::from_mins(5),
            },
            body: 64 * 1024 * 1024,
            postman_lease: jiff::SignedDuration::from_secs(30),
            outbox_max_age: jiff::SignedDuration::from_hours(7 * 24),
        }
    }
}

/// What the webserver is told at its start (R1.5.2e): its timings and limits, and what it
/// serves of `[messages]` and `[parcels]`, handed to [`ApiState::with_settings`] whole.
#[derive(Debug, Clone)]
pub struct ApiSettings {
    /// How the database's changes are followed.
    pub events: crate::events::EventTimings,
    /// `refresh_interval`: how often refresh events go out while change notifications are off.
    pub refresh: std::time::Duration,
    /// `connection_test_timeout`.
    pub connection_test: std::time::Duration,
    /// The workers' heartbeat interval: the slack before a poke trigger counts as stuck.
    pub heartbeat: std::time::Duration,
    /// `[events] max_size`.
    pub max_event_size: usize,
    /// How far its reads reach and what they allow (decision 493).
    pub limits: ApiLimits,
    /// Its Metrics cache's (decision 493).
    pub cache: crate::series::cache::CacheLimits,
    /// This deployment's messages: its sender name and its outbox's (decision 543).
    pub messages: Messages,
    /// This deployment's Parcels' settings (decision 549).
    pub parcels: Parcels,
}

impl ApiState {
    /// State over `db` for this build of schedr, with the system clock, reading logs from
    /// workers over plain HTTP (see [`Self::with_logs`]).
    #[must_use]
    pub fn new(db: Database, identity_header: Option<String>) -> Self {
        let feed = Feed::new(db.clone());
        Self {
            db,
            version: SchedrVersion::current(),
            version_text: env!("CARGO_PKG_VERSION"),
            auth: Auth::identity(identity_header),
            clock: Timestamp::now,
            logs: Arc::new(HttpLogSource::new(None)),
            metrics: ApiMetrics::default(),
            connection_test_timeout: crate::routes::CONNECTION_TEST_TIMEOUT,
            // The configuration's default; the webserver passes its own.
            heartbeat_interval: std::time::Duration::from_secs(10),
            feed,
            max_event_size: crate::named_events::DEFAULT_MAX_EVENT_SIZE,
            node: Arc::new(crate::views::NodeView {
                process_id: String::new(),
                host: String::new(),
                schedr_version: env!("CARGO_PKG_VERSION").to_owned(),
                config: serde_json::json!({}),
                usage: None,
            }),
            usage: || None,
            series: Arc::default(),
            flow: Arc::default(),
            limits: ApiLimits::default(),
            messages: Messages::default(),
            parcels: Parcels::default(),
        }
    }

    /// This state with what the webserver is told at its start, whole (R1.5.2e).
    #[must_use]
    pub fn with_settings(self, settings: ApiSettings) -> Self {
        Self {
            feed: self
                .feed
                .clone()
                .with_timings(settings.events)
                .with_refresh(settings.refresh),
            connection_test_timeout: settings.connection_test,
            heartbeat_interval: settings.heartbeat,
            max_event_size: settings.max_event_size,
            limits: settings.limits,
            series: Arc::new(crate::series::cache::SeriesCache::new(settings.cache)),
            messages: settings.messages,
            parcels: settings.parcels,
            ..self
        }
    }

    /// This state with this deployment's messages' settings.
    #[must_use]
    pub fn with_messages(self, messages: Messages) -> Self {
        Self { messages, ..self }
    }

    /// This state with the Parcels' settings (decision 549).
    #[must_use]
    pub fn with_parcels(self, parcels: Parcels) -> Self {
        Self { parcels, ..self }
    }

    /// This state with the webserver's limits, its Metrics cache's included (decision 493).
    #[must_use]
    pub fn with_limits(self, limits: ApiLimits, cache: crate::series::cache::CacheLimits) -> Self {
        Self {
            limits,
            series: Arc::new(crate::series::cache::SeriesCache::new(cache)),
            ..self
        }
    }

    /// This state, giving a connection test `timeout` when its request doesn't say.
    #[must_use]
    pub fn with_connection_test_timeout(self, timeout: std::time::Duration) -> Self {
        Self {
            connection_test_timeout: timeout,
            ..self
        }
    }

    /// This state, refusing posted events whose data is over `bytes` (`[events] max_size`).
    #[must_use]
    pub fn with_max_event_size(self, bytes: usize) -> Self {
        Self {
            max_event_size: bytes,
            ..self
        }
    }

    /// This state reading what its process uses with `usage` (decision 463).
    #[must_use]
    pub fn with_usage(self, usage: fn() -> Option<schedr_model::usage::NodeUsage>) -> Self {
        Self { usage, ..self }
    }

    /// This state's webserver shown as `node` (its configuration masked by the caller).
    #[must_use]
    pub fn with_node(self, node: crate::views::NodeView) -> Self {
        Self {
            node: Arc::new(node),
            ..self
        }
    }

    /// This state recording its metrics in `metrics` (registered by the caller).
    #[must_use]
    pub fn with_metrics(self, metrics: ApiMetrics) -> Self {
        Self { metrics, ..self }
    }

    /// This state's live pages refreshed every `interval` when the database's changes can't be
    /// followed (`refresh_interval`).
    #[must_use]
    pub fn with_refresh(self, interval: std::time::Duration) -> Self {
        Self {
            feed: self.feed.clone().with_refresh(interval),
            ..self
        }
    }

    /// This state telling who the user is by `auth`.
    #[must_use]
    pub fn with_auth(self, auth: Auth) -> Self {
        Self { auth, ..self }
    }

    /// This state reading logs from `logs` (over TLS in `app` mode).
    #[must_use]
    pub fn with_logs(self, logs: Arc<dyn LogSource>) -> Self {
        Self { logs, ..self }
    }
}

/// How far the webserver's reads reach and what its writes allow, each a
/// `SCHEDR_HIDDEN__WEBSERVER__*` value (decision 493).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApiLimits {
    /// How far back the DAG page's memory p95s reach (`MEMORY_PEAKS_WINDOW`).
    pub memory_peaks_window: jiff::SignedDuration,
    /// The runs, and one task's attempts, a p95 is taken from at most (`MEMORY_PEAKS_RUNS`).
    pub memory_peaks_runs: u32,
    /// How far ahead of now a posted event's `at` may be (`SCHEDR_HIDDEN__EVENTS__FUTURE_TOLERANCE`).
    pub event_future_tolerance: jiff::SignedDuration,
    /// A master heard from within this long is on the Deployments page: three of its node
    /// heartbeats (`SCHEDR_HIDDEN__MASTER__NODE_HEARTBEAT`).
    pub masters_heard_within: jiff::SignedDuration,
    /// A process with no sample within this long has ended (the Metrics page folds it): three
    /// of the master's sample intervals (`SCHEDR_HIDDEN__MASTER__SAMPLE_INTERVAL`).
    pub sampled_within: jiff::SignedDuration,
}

impl Default for ApiLimits {
    fn default() -> Self {
        Self {
            memory_peaks_window: crate::attempt_memory::PEAKS_OVER,
            memory_peaks_runs: schedr_db::task_memory::PEAKS_PER_TASK,
            event_future_tolerance: crate::named_events::AT_TOLERANCE,
            masters_heard_within: crate::routes::MASTERS_HEARD_WITHIN,
            sampled_within: crate::routes::SAMPLED_WITHIN,
        }
    }
}
