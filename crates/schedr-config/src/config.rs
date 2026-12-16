//! The configuration sections and their defaults.
//!
//! Only the keys the first milestones need exist so far; sections grow additively. Unknown
//! keys are an error, so a typo never passes silently.

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;
use std::time::Duration;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::roots::{PathList, Root};
use crate::units::{
    DurationText, MemoryReserve, SizeText, deserialize_duration, deserialize_mode_text,
    deserialize_optional_duration, deserialize_optional_size, deserialize_size, serialize_duration,
    serialize_optional_duration, serialize_optional_size, serialize_size,
};

mod dags;
mod database;
mod extensions;
mod log;
mod master;
mod messages;
mod notifications;
mod ops;
mod retention;
mod secrets;
#[cfg(test)]
mod tests;
mod timings;
mod tls;
mod watchers;
mod webserver;
mod worker;
use dags::InterpreterRepr;
pub use dags::{BUILTIN_PYTHON_ORIGIN, DagsSection, Interpreter, ScriptsSection};
pub use database::{DatabaseSection, url_has_password};
pub use extensions::{BuiltinServiceMetrics, ExtensionPlugin, ExtensionsSection};
pub use log::{LogFormat, LogSection};
pub use master::MasterSection;
pub use messages::{
    BusKind, EventsSection, MESSAGE_NAME_MOST, MessagesSection, ParcelsSection, PostmanBus,
    PostmanDeployment, PostmanPeer, PostmanSection, RabbitMqBus, check_address, check_message_name,
};
pub use notifications::{ChannelConfig, ChannelKind, NotificationsSection, SmtpSection, SmtpTls};
pub use ops::{BackfillSection, MappingSection, OpsSection};
pub use retention::{Age, RetentionSection};
pub use secrets::{
    SecretStorageConfig, SecretStorageSection, SecretStorageType, VaultAuthConfig, VaultAuthMethod,
};
pub use timings::{HiddenLimits, Timings};
pub use tls::{GrpcSection, TlsMode, TlsSection, WorkerIdentity};
pub use watchers::{SensorsSection, TriggersSection, WatchersSection};
pub use webserver::{AuthMode, AuthSection, UiDeployment, UiPostman, UiSection, WebserverSection};
pub use worker::{TaskLogFormat, WorkerSection, log_mode};

/// The interpreter name used for parsing DAGs and running Python tasks unless configured.
pub const DEFAULT_DAG_INTERPRETER: &str = "python";

/// The executable behind the built-in `python` interpreter when `[interpreters]` doesn't
/// define one.
pub const BUILTIN_PYTHON: &str = "python3";

/// The start of the environment variables that set a timing of [`Timings`]:
/// `SCHEDR_HIDDEN__MASTER__TICK_INTERVAL=100ms`. Not configuration, and unsupported: the tests
/// need them, and anyone may experiment at their own risk. The name keeps them from being set by
/// accident; a file can't set them, and each one set is warned about.
pub const HIDDEN_PREFIX: &str = "SCHEDR_HIDDEN__";

/// The whole configuration, after loading and validation.
#[derive(Debug, Clone, PartialEq, Default, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// `[dags]`: where DAG files are and how they are parsed.
    pub dags: DagsSection,
    /// `[scripts]`: where plain scripts are.
    pub scripts: ScriptsSection,
    /// `[interpreters]`: interpreter names and their executables.
    #[schemars(with = "BTreeMap<String, InterpreterRepr>")]
    pub interpreters: BTreeMap<String, Interpreter>,
    /// `[log]`: schedr's own logs.
    pub log: LogSection,
    /// `[ops]`: the ops port (health and metrics).
    pub ops: OpsSection,
    /// `[database]`: the state database.
    pub database: DatabaseSection,
    /// `[master]`: the master's port and timing.
    pub master: MasterSection,
    /// `[mapping]`: mapped tasks (`.expand()`).
    pub mapping: MappingSection,
    /// `[backfill]`: backfills (`schedr runs backfill`).
    pub backfill: BackfillSection,
    /// `[webserver]`: the REST API (and later the UI).
    pub webserver: WebserverSection,
    /// `[ui]`: the web UI (`schedr ui`, and the one `schedr standalone` serves).
    pub ui: UiSection,
    /// `[worker]`: this worker's identity, capacity and data directory.
    pub worker: WorkerSection,
    /// `[sensors]`: wait steps (`@sensor`, `@sensor.poke`).
    pub watchers: WatchersSection,
    /// `[sensors]`.
    pub sensors: SensorsSection,
    /// Event triggers.
    pub triggers: TriggersSection,
    /// `[grpc]`: the link between the master and its workers, both ends.
    pub grpc: GrpcSection,
    /// `[events]`: events posted through the API (decision 354).
    pub events: EventsSection,
    /// `[messages]`: this deployment's messages to others, through `schedr-postman` (decision
    /// 543).
    pub messages: MessagesSection,
    /// `[parcels]`: Parcels between deployments, confirmed and resent (decision 549).
    pub parcels: ParcelsSection,
    /// `[postman]`: `schedr-postman`'s own settings (decision note 80); other roles ignore it.
    pub postman: PostmanSection,
    /// `[notifications]`: what the master sends when runs and tasks end (decisions 408-429).
    pub notifications: NotificationsSection,
    /// `[retention]`: how long the database keeps runs, outputs, events and commands
    /// (decisions 430-435).
    pub retention: RetentionSection,
    /// `[tls]`: mTLS on the internal links (master ↔ worker, webserver → worker logs).
    pub tls: TlsSection,
    /// `[secret_storage]`: where a worker's tasks get their secrets (workers only).
    pub secret_storage: SecretStorageSection,
    /// `[extensions]`: the plugins a worker runs extension tasks with (workers only, decision
    /// 510).
    pub extensions: ExtensionsSection,
    /// The DAG roots, resolved from `dags.path` and `dags.roots` when loading.
    #[serde(skip)]
    pub dag_roots: Vec<Root>,
    /// The script roots, resolved from `scripts.path` and `scripts.roots` when loading.
    #[serde(skip)]
    pub script_roots: Vec<Root>,
    /// How the `python` interpreter was chosen when `[interpreters]` doesn't define it: set to
    /// [`BUILTIN_PYTHON_ORIGIN`] when loading, and by the binary when it looks for a better
    /// one (e.g. `project venv`); `None` when `python` is configured.
    #[serde(skip)]
    pub builtin_python: Option<String>,
    /// The fixed timings, as `SCHEDR_HIDDEN__*` left them.
    #[serde(skip)]
    pub timings: Timings,
    /// The fixed limits, as `SCHEDR_HIDDEN__*` left them.
    #[serde(skip)]
    pub limits: HiddenLimits,
}

impl Config {
    /// The longest a cleanup's try fits in a drain: the grace period less the drain's
    /// terminate and report periods (25 s of the default 30 s).
    #[must_use]
    pub const fn cleanup_room(&self) -> Duration {
        self.worker
            .termination_grace_period
            .saturating_sub(self.worker.drain_terminate_period)
            .saturating_sub(self.timings.drain_report_period)
    }

    /// `[worker] cleanup_timeout`, or when not set the shorter of 5 minutes and
    /// [`Self::cleanup_room`] (B252: the defaults agree with each other), at least 1 s: a
    /// grace period the drain takes whole leaves none, and a zero would end every cleanup at
    /// once.
    #[must_use]
    pub fn cleanup_timeout(&self) -> Duration {
        self.worker.cleanup_timeout.unwrap_or_else(|| {
            self.cleanup_room()
                .min(Duration::from_mins(5))
                .max(Duration::from_secs(1))
        })
    }
}

/// The JSON Schema of the configuration file: every key with its doc comment, type and
/// default (the configuration reference in the documentation is generated from it).
#[must_use]
pub fn config_schema() -> schemars::Schema {
    schemars::schema_for!(Config)
}
