//! Database schema, migrations and queries of schedr (SQLite and Postgres).
//!
//! All persistent state lives in the database (see archive/PROJECT.md, State storage). The schema
//! is upgraded by `schedr db migrate`; the roles refuse to start against an outdated schema.

pub mod attempts;
pub mod backend;
pub mod backfills;
pub mod changes;
pub mod commands;
pub mod dags;
pub mod database;
pub mod extension_samples;
#[cfg(any(test, feature = "testing"))]
mod faults;
pub mod instances;
pub mod lease;
pub mod messages;
pub mod named_events;
pub mod nodes;
pub mod notifications;
pub mod parcels;
pub mod probe;
mod query;
pub mod reads;
pub mod reports;
pub mod retention;
pub mod run_of;
pub mod runs;
pub mod samples;
mod scope;
pub mod secrets;
pub mod status;
pub mod strikes;
pub mod task_flow;
pub mod task_memory;
pub mod timeline;
pub mod triggers;
pub mod workers;

pub use backend::{Backend, UnsupportedUrl, database_place, redact_password};
pub use database::{Database, DbError, Pool, VersionCode};
pub use query::{db_time, stored_time};
pub use status::SchemaStatus;

/// A UUID given in any form as it is stored: lowercase, hyphenated (SQLite compares text, Postgres
/// casts); none for one that isn't a UUID, which Postgres would refuse in a statement.
#[must_use]
pub fn canonical_uuid(text: &str) -> Option<String> {
    uuid::Uuid::parse_str(text)
        .ok()
        .map(|id| id.hyphenated().to_string())
}
