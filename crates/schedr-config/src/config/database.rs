//! `[database]`.

use super::{Deserialize, JsonSchema, Serialize};

/// `[database]`.
#[derive(Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct DatabaseSection {
    /// The connection URL (`sqlite:...` or `postgres://...`). A URL with a password must come
    /// from `SCHEDR_CONFIG__DATABASE__URL`, never the file (see archive/PROJECT.md, Configuration:
    /// secrets).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// Whether the master listens for new commands on Postgres (`LISTEN`), applying them at
    /// once rather than at its next round. A connection pooler in transaction mode (`PgBouncer`
    /// or similar) can't carry it: the master checks the connection it listens through, and
    /// behind such a pooler it warns, turns notifications off and polls. Off: polling only;
    /// the webserver doesn't notify either.
    pub notifications: bool,
    /// A connection for the master's listening only, straight to Postgres past a pooler, so
    /// commands stay immediate behind one; the main URL when not set. With a password, it must
    /// come from `SCHEDR_CONFIG__DATABASE__NOTIFICATIONS_URL`, never the file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notifications_url: Option<String>,
    /// Whether the writes announce what changed, for the web UI's live pages (triggers in the
    /// database; about 2-3% of the master's throughput under heavy load, measured by stress
    /// scenarios 15 and 15b). Applied by `schedr db migrate` and `--migrate`, not by a running
    /// master. Off: the pages refresh every `refresh_interval` instead.
    pub change_notifications: bool,
    /// Whether queries on Postgres are prepared once per connection and kept (at most 100 a
    /// connection, the least used closed): a query then costs one round trip and no planning
    /// after its first use, instead of two round trips and a plan each time (M5.2b: the
    /// master's round probe planned in 5-9 ms and executed in 1-2). On by default. Off, each
    /// query is an unnamed statement, for a connection pooler in transaction mode that doesn't
    /// carry prepared statements (`PgBouncer` before 1.21, or `max_prepared_statements = 0`):
    /// it lends each transaction another server connection, where a kept statement doesn't
    /// exist. SQLite keeps its statements whatever it says.
    pub prepared_statements: bool,
}

impl Default for DatabaseSection {
    /// No URL, queries limited to 10 s, notifications on (through the main URL), changes
    /// announced, queries kept prepared.
    fn default() -> Self {
        Self {
            url: None,
            notifications: true,
            notifications_url: None,
            change_notifications: true,
            prepared_statements: true,
        }
    }
}

/// Whether a URL has a password: in its user-info part (`scheme://user:password@host`) or as
/// a query parameter naming one (`?password=...`, any case, the name percent-decoded; B203).
#[must_use]
pub fn url_has_password(url: &str) -> bool {
    // As its client reads it: `postgres:\n//u:p@db` is `postgres://u:p@db` (B216's review).
    let url = crate::masked::url_as_read(url);
    let Some((_, rest)) = url.split_once("://") else {
        return false;
    };
    let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
    let authority = rest.split('/').next().unwrap_or_default();
    let in_user_info = authority
        .rsplit_once('@')
        .is_some_and(|(user_info, _)| user_info.contains(':'));
    let query = query.split('#').next().unwrap_or_default();
    in_user_info
        || query.split('&').any(|pair| {
            pair.split_once('=').is_some_and(|(name, _)| {
                crate::masked::percent_decoded(name)
                    .to_ascii_lowercase()
                    .ends_with("password")
            })
        })
}

impl std::fmt::Debug for DatabaseSection {
    /// The URLs with their passwords masked (B206).
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let masked = |url: &Option<String>| url.as_deref().map(crate::masked::mask_url);
        f.debug_struct("DatabaseSection")
            .field("url", &masked(&self.url))
            .field("notifications", &self.notifications)
            .field("notifications_url", &masked(&self.notifications_url))
            .field("change_notifications", &self.change_notifications)
            .field("prepared_statements", &self.prepared_statements)
            .finish()
    }
}
