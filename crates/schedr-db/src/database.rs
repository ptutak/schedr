//! A connection pool to the schedr database, and schema migration and checks.

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use sqlx::migrate::MigrateError;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions};

use crate::backend::{Backend, UnsupportedUrl};
use crate::query::Starting;
use crate::status::SchemaStatus;

/// A migration's end on its connection: given back to the pool once it ran; failed, its
/// transaction's rollback, which sqlx only queues, run now, awaited (B150): the connection is
/// then closed in the background, and SQLite's write lock held till that rollback would make
/// the lease's release that follows wait, past its query limit on a loaded machine.
async fn finish_migration<DB: sqlx::Database>(
    whole: &mut Starting<DB>,
    ran: Result<(), sqlx::migrate::MigrateError>,
) -> Result<(), DbError>
where
    DB::Connection: sqlx::Connection<Database = DB>,
{
    match ran {
        Ok(()) => {
            whole.completed();
            Ok(())
        }
        Err(error) => {
            let _ = sqlx::Connection::ping(whole.conn()).await;
            Err(error.into())
        }
    }
}
#[cfg(test)]
mod tests;

/// The longest a query may take by default (`query_timeout`).
pub const DEFAULT_QUERY_TIMEOUT: Duration = Duration::from_secs(10);

/// Why a database operation failed.
#[derive(Debug, thiserror::Error)]
pub enum DbError {
    /// The URL doesn't name a supported database.
    #[error(transparent)]
    UnsupportedUrl(#[from] UnsupportedUrl),
    /// A query or connection failed.
    #[error("database error: {0}{hint}", hint = pooler_hint(.0))]
    Sqlx(#[from] sqlx::Error),
    /// Applying migrations failed.
    #[error("migration failed: {0}")]
    Migrate(#[from] MigrateError),
    /// Stored data doesn't read back as the model (written by hand, or by an incompatible
    /// version).
    #[error("invalid stored data in {what}: {reason}")]
    InvalidData {
        /// The table and column.
        what: &'static str,
        /// Why it doesn't read.
        reason: String,
    },
    /// A query took longer than the limit ([`Database::connect_with_timeout`]): cut off here.
    #[error("a database query took longer than {} s (`query_timeout`)", .0.as_secs_f64())]
    QueryTimeout(Duration),
    /// The `COMMIT` of a [`Database::atomically`] transaction was cut off by the time limit or
    /// lost with its connection: whether the transaction is stored isn't known (read it back).
    #[error("the transaction's commit was cut off; whether it is stored is unknown")]
    CommitUnknown,
    /// A statement of a [`Database::atomically`] transaction failed or was cut off, though the
    /// work went on: the transaction was rolled back, nothing of it stored.
    #[error("a statement of this transaction failed; nothing of it is stored")]
    TransactionFailed,
    /// A master's write found the lease no longer its own (another master took it over): it
    /// was refused, nothing of it stored ([`Database::fenced`]).
    #[error("this master no longer holds the database's lease (another took it over)")]
    NotLeading,
}

/// A connection pool to the schedr database, and the lease its writes are fenced by, if any.
#[derive(Debug, Clone)]
pub struct Database {
    pool: Pool,
    /// The query limit (`[database] query_timeout`): kept apart from the pool's wait for a
    /// connection, which outlasts a write's hold on one (B320).
    query_limit: Duration,
    fence: Option<Arc<Fence>>,
    /// DAG definitions by version, parsed once (shared by clones; see [`DagCache`]).
    dags: Arc<DagCache>,
    /// The same for every clone: which database a transaction of
    /// [`Database::atomically`] belongs to.
    identity: Arc<()>,
    /// How the master learns of new commands (see [`Database::with_notifications`]).
    notifications: Arc<Notifications>,
    /// Write transactions ended (shared by clones): a round's probe taken before one is taken
    /// again (decision 485, [`crate::probe`]).
    writes: Arc<std::sync::atomic::AtomicU64>,
    /// Told when a write transaction ended outside [`Database::quietly`] (shared by clones):
    /// what the master's trigger loop waits on (decision 486).
    changed: Arc<tokio::sync::Notify>,
    /// Told when a named event posted here cleared waiting steps' looks (decision 487): the
    /// master's round looks at once, not at its next tick.
    waits: Arc<tokio::sync::Notify>,
    /// Writes made to fail, for tests (shared by clones; decision 98).
    #[cfg(any(test, feature = "testing"))]
    faults: Arc<crate::faults::Faults>,
    /// Whether its queries stay prepared on their connections (B256): always on SQLite, on
    /// Postgres by `[database] prepared_statements`; otherwise each is an unnamed statement.
    prepared: bool,
    /// On SQLite, this process's writers in line for the file's one write lock (shared by
    /// clones; B266): taken before `BEGIN IMMEDIATE` until the end, so they queue here, in
    /// turn, rather than each in SQLite's busy handler, which gives up at the busy timeout.
    writer: Arc<tokio::sync::Mutex<()>>,
    /// Where timeline lines go once what they tell of is stored (shared by clones; M5.3k):
    /// see [`Database::note`].
    timeline_sink: Arc<SinkSlot>,
    /// What new commands and events wait to announce, sent by a task of its own (shared by
    /// clones; B322): see [`Database::announce`].
    announcer: Arc<crate::commands::Announcer>,
}

/// Where a database's timeline lines go, if anywhere.
#[derive(Default)]
struct SinkSlot(std::sync::Mutex<Option<TimelineSink>>);

impl std::fmt::Debug for SinkSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SinkSlot")
    }
}

/// Takes timeline lines whose writes committed (M5.3k): the master's queue for its writer.
pub type TimelineSink = Arc<dyn Fn(Vec<crate::timeline::TimelineLine>) + Send + Sync>;

/// `[database] notifications` and `notifications_url`.
#[derive(Clone)]
pub(crate) struct Notifications {
    /// On: a new command is announced, and the master listens.
    pub(crate) on: bool,
    /// The connection the master listens through, if not this database's own.
    pub(crate) url: Option<String>,
}

impl std::fmt::Debug for Notifications {
    /// The URL's password hidden (B206's review).
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Notifications")
            .field("on", &self.on)
            .field(
                "url",
                &self.url.as_deref().map(crate::backend::redact_password),
            )
            .finish()
    }
}

impl Default for Notifications {
    fn default() -> Self {
        Self {
            on: true,
            url: None,
        }
    }
}

/// DAG definitions by version ID, each parsed once: a version never changes once stored, so
/// what is cached never goes stale. Rounds read many rows of the same few versions (a wide
/// DAG's ready tasks, every active DAG); each brought and parsed its whole definition (B13).
/// Cleared when it holds its most versions ([`DagCache::MAX`] by default,
/// `SCHEDR_HIDDEN__DATABASE__DAG_VERSIONS_CACHED`): the current ones come back at once.
/// Beside each definition, what the ready read used to join for (M5.2g): the version's
/// [`VersionCode`], kept under the same bound.
#[derive(Debug)]
pub(crate) struct DagCache(
    std::sync::Mutex<std::collections::HashMap<String, Arc<schedr_model::Dag>>>,
    usize,
    std::sync::Mutex<std::collections::HashMap<String, Arc<VersionCode>>>,
);

/// The code a DAG version was parsed from, as a ready task is sent with it: never changing
/// once the version is stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionCode {
    /// The content hash of the code (the worker reports what it actually ran).
    pub content_hash: String,
    /// The schedr version of the parse: workers older than this don't get its tasks.
    pub parse_version: String,
}

impl Default for DagCache {
    fn default() -> Self {
        Self::keeping(Self::MAX)
    }
}

impl DagCache {
    /// The most versions kept before clearing, by default.
    pub(crate) const MAX: usize = 4096;

    /// An empty cache keeping at most `most` versions.
    pub(crate) fn keeping(most: usize) -> Self {
        Self(
            std::sync::Mutex::default(),
            most.max(1),
            std::sync::Mutex::default(),
        )
    }

    pub(crate) fn get(&self, version_id: &str) -> Option<Arc<schedr_model::Dag>> {
        self.map().get(version_id).cloned()
    }

    pub(crate) fn insert(&self, version_id: &str, dag: Arc<schedr_model::Dag>) {
        let mut map = self.map();
        if map.len() >= self.1 {
            map.clear();
        }
        map.insert(version_id.to_owned(), dag);
    }

    pub(crate) fn code(&self, version_id: &str) -> Option<Arc<VersionCode>> {
        self.codes().get(version_id).cloned()
    }

    pub(crate) fn insert_code(&self, version_id: &str, code: Arc<VersionCode>) {
        let mut codes = self.codes();
        if codes.len() >= self.1 {
            codes.clear();
        }
        codes.insert(version_id.to_owned(), code);
    }

    fn codes(
        &self,
    ) -> std::sync::MutexGuard<'_, std::collections::HashMap<String, Arc<VersionCode>>> {
        self.2
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn map(
        &self,
    ) -> std::sync::MutexGuard<'_, std::collections::HashMap<String, Arc<schedr_model::Dag>>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The connection pool of a [`Database`].
#[derive(Debug, Clone)]
pub enum Pool {
    /// SQLite.
    Sqlite(SqlitePool),
    /// Postgres.
    Postgres(PgPool),
}

/// The lease a master's writes need (see [`Database::fenced`]).
#[derive(Debug)]
pub(crate) struct Fence {
    /// The master's name in the lease.
    pub(crate) holder: String,
    /// The takeover counter when it took the lease.
    pub(crate) epoch: i32,
}

/// Whether a database error code is the database's own trouble rather than a statement's data:
/// on Postgres (SQLSTATE) the classes of transaction rollback (40: deadlock, serialization),
/// insufficient resources (53), object not ready (55: lock not available), operator
/// intervention (57: a statement cancelled at its limit, a shutdown), connection (08) and
/// system errors (58), and a transaction ended for its time (25P03: idle past the limit set
/// at its `BEGIN`, a master stalled between two statements, B289; 25P04: Postgres 17's
/// `transaction_timeout`); on SQLite (a number) busy, locked, I/O, full and can't open.
fn databases_trouble(postgres: bool, code: &str) -> bool {
    if postgres {
        // SQLSTATE: five characters, often all digits (57014), so told by the backend.
        return ["40", "53", "55", "57", "08", "58"]
            .iter()
            .any(|class| code.starts_with(class))
            || matches!(code, "25P03" | "25P04");
    }
    code.parse::<i64>()
        .is_ok_and(|sqlite| matches!(sqlite & 0xff, 5 | 6 | 10 | 13 | 14))
}

/// The likely cause of an error showing a notification where a query's answer was expected:
/// a connection pooler in transaction mode lends a server connection that someone `LISTEN`s
/// on to other clients (B16); empty for any other error.
fn pooler_hint(error: &sqlx::Error) -> &'static str {
    if error.to_string().contains("NotificationResponse") {
        " (probably a connection pooler in transaction mode, PgBouncer or similar, in front of \
         Postgres while a master listens for notifications: set `[database] notifications = \
         false`, or `notifications_url` to a connection straight to Postgres)"
    } else {
        ""
    }
}

impl DbError {
    /// What a failed `COMMIT` means: refused by the database (a constraint checked at commit,
    /// a serialization failure: rolled back, the error as it is), or cut off or its connection
    /// lost ([`Self::CommitUnknown`]: it may be stored).
    #[must_use]
    pub fn from_commit(error: Self) -> Self {
        match error {
            Self::Sqlx(sqlx::Error::Database(_)) => error,
            _ => Self::CommitUnknown,
        }
    }

    /// Whether the database couldn't be reached for now, so a role starting should wait and
    /// try again rather than exit (the user, 2026-11-15, after B247): a time limit (a query's,
    /// or the pool's wait for a connection), a connection refused, reset or lost, a pool closed,
    /// or Postgres saying it can't take connections yet (starting up, shutting down, too many
    /// connections, a connection exception). Not a wrong URL, password or TLS setting, a schema
    /// to migrate or anything about data: those fail the same way again.
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::QueryTimeout(_)
            | Self::Sqlx(
                sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed | sqlx::Error::Io(_),
            ) => true,
            // The database's own trouble, as a statement's retry tells it (the review of
            // M5.1q): a connection lost or refused (08: PgBouncer's own refusals too, a full
            // pool among them), out of connections or resources, starting or shutting down,
            // a statement timeout, a lock not given; SQLite busy, locked, full or unopenable.
            // Not a wrong password, database or TLS setting.
            Self::Sqlx(sqlx::Error::Database(error)) => {
                let postgres = error
                    .try_downcast_ref::<sqlx::postgres::PgDatabaseError>()
                    .is_some();
                error
                    .code()
                    .is_some_and(|code| databases_trouble(postgres, &code))
            }
            _ => false,
        }
    }

    /// What a role waiting for its database says about this error: no text the database
    /// server wrote (it may name the user: "too many connections for role ..."), only the
    /// error's kind or code (the user, 2026-11-15: the warning names only the host).
    #[must_use]
    pub fn waiting_reason(&self) -> String {
        match self {
            Self::QueryTimeout(limit) => format!("no answer within {limit:?}"),
            Self::Sqlx(sqlx::Error::PoolTimedOut) => "no connection in time".to_owned(),
            Self::Sqlx(sqlx::Error::PoolClosed) => "its connection pool is closed".to_owned(),
            // The operating system's words (refused, unreachable, a name not found).
            Self::Sqlx(sqlx::Error::Io(error)) => error.to_string(),
            Self::Sqlx(sqlx::Error::Database(error)) => {
                let code = error.code().unwrap_or_default();
                let named = match &*code {
                    "57P03" => "it is starting up",
                    "57P01" | "57P02" => "it is shutting down",
                    "53300" => "too many connections",
                    "57014" => "a statement timed out",
                    "5" | "517" => "it is busy",
                    "6" | "262" => "it is locked",
                    _ => "",
                };
                match (named, &*code) {
                    ("", "") => "an error with no code".to_owned(),
                    ("", code) => format!("error {code}"),
                    (named, code) => format!("{named}, error {code}"),
                }
            }
            // Its kind's name only (`Sqlx(Tls`, `NotLeading`): the rest may carry server text.
            other => {
                let named = format!("{other:?}");
                let kind = named.split([' ', '{', '"', ',']).next().unwrap_or_default();
                kind.trim_end_matches('(').to_owned()
            }
        }
    }

    /// Whether a statement or the wait for a connection ran past the query limit
    /// ([`Self::QueryTimeout`], or the pool's own wait, set to the same limit): a stall, which a
    /// statement tried again may not meet (B263). SQLite's own wait for another's write lock
    /// counts too: its busy timeout is the query limit, so either may end first (B354).
    #[must_use]
    pub fn is_timeout(&self) -> bool {
        match self {
            Self::QueryTimeout(_) | Self::Sqlx(sqlx::Error::PoolTimedOut) => true,
            Self::Sqlx(sqlx::Error::Database(error)) => {
                error
                    .try_downcast_ref::<sqlx::sqlite::SqliteError>()
                    .is_some()
                    && error.code().as_deref() == Some(SQLITE_BUSY)
            }
            _ => false,
        }
    }

    /// Whether this is about the data a statement touched (stored data that won't read, a
    /// statement the database refuses for its data: a constraint, a trigger), not the
    /// database's own trouble (unreachable, a time limit, its own statement limit, a deadlock
    /// or serialization failure, a lock it couldn't get, an operator's shutdown, a busy SQLite,
    /// a full disk) or the lease: retrying the same statement fails the same way, while other
    /// statements may go through.
    #[must_use]
    pub fn is_data_fault(&self) -> bool {
        match self {
            Self::InvalidData { .. }
            | Self::Sqlx(sqlx::Error::Decode(_) | sqlx::Error::ColumnDecode { .. }) => true,
            Self::Sqlx(sqlx::Error::Database(error)) => {
                let postgres = error
                    .try_downcast_ref::<sqlx::postgres::PgDatabaseError>()
                    .is_some();
                !error
                    .code()
                    .is_some_and(|code| databases_trouble(postgres, &code))
            }
            _ => false,
        }
    }

    /// A failed start of a write's transaction on Postgres: [`Self::NotLeading`] if it was the
    /// fence that refused it ([`Database::begin_postgres`]).
    pub(crate) fn from_begin(error: sqlx::Error) -> Self {
        match &error {
            sqlx::Error::Database(e) if e.code().as_deref() == Some(crate::lease::NOT_LEADING) => {
                Self::NotLeading
            }
            _ => Self::Sqlx(error),
        }
    }
}

impl From<Pool> for Database {
    fn from(pool: Pool) -> Self {
        // SQLite's statements are this process's own: kept, whatever the setting.
        let prepared = matches!(pool, Pool::Sqlite(_));
        // A pool made elsewhere: its wait is the limit, as it always was.
        let query_limit = match &pool {
            Pool::Sqlite(pool) => pool.options().get_acquire_timeout(),
            Pool::Postgres(pool) => pool.options().get_acquire_timeout(),
        };
        Self {
            prepared,
            query_limit,
            pool,
            fence: None,
            dags: Arc::default(),
            identity: Arc::default(),
            notifications: Arc::default(),
            writes: Arc::default(),
            changed: Arc::default(),
            waits: Arc::default(),
            #[cfg(any(test, feature = "testing"))]
            faults: Arc::default(),
            writer: Arc::default(),
            timeline_sink: Arc::default(),
            announcer: Arc::default(),
        }
    }
}

/// SQLite's code for a lock another connection kept past the busy timeout.
const SQLITE_BUSY: &str = "5";

tokio::task_local! {
    /// Set inside [`Database::quietly`]: its writes don't tell [`Database::changed`].
    static QUIET: ();
}

/// How a connection to Postgres keeps the queries it ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Statements {
    /// Prepared, for their next use.
    Prepared,
    /// Not kept: each an unnamed statement.
    Unnamed,
}

impl Database {
    /// On SQLite, this process's turn to write (B266, [`Self::writer`]), waited for up to the
    /// query limit, as SQLite's busy handler waited before.
    ///
    /// # Errors
    ///
    /// [`DbError::QueryTimeout`] if it doesn't come within the limit.
    pub(crate) async fn sqlite_writer(&self) -> Result<tokio::sync::OwnedMutexGuard<()>, DbError> {
        let limit = self.query_timeout();
        tokio::time::timeout(limit, Arc::clone(&self.writer).lock_owned())
            .await
            .map_err(|_| DbError::QueryTimeout(limit))
    }

    /// The writes made to fail (tests only).
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn faults(&self) -> &crate::faults::Faults {
        &self.faults
    }

    /// The faults, shared, for a task of the database's own.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn shared_faults(&self) -> Arc<crate::faults::Faults> {
        self.faults.clone()
    }

    /// What waits to be announced (B322).
    pub(crate) fn announcer(&self) -> &Arc<crate::commands::Announcer> {
        &self.announcer
    }

    /// Connects to the database a URL names. SQLite files are created if missing, and
    /// foreign keys are enforced. An in-memory SQLite database (`sqlite::memory:`) uses a
    /// single connection, since each connection would otherwise see its own empty database.
    ///
    /// # Errors
    ///
    /// Returns [`DbError::UnsupportedUrl`] for an unknown scheme, or [`DbError::Sqlx`] if the
    /// URL is malformed or the connection fails.
    pub async fn connect(url: &str) -> Result<Self, DbError> {
        Self::open(url, None, Statements::Unnamed).await
    }

    /// Connects to the database at `url`, no query (or wait for a connection) taking longer
    /// than `query_timeout`, enforced here around each query ([`DbError::QueryTimeout`]; a
    /// server-side `statement_timeout`, set by the DBA, stops the work in Postgres too), and
    /// SQLite's busy timeout. The roles use it; migrations don't (a long migration must
    /// finish). It works through any connection pooler: nothing is set on the session.
    ///
    /// # Errors
    ///
    /// As [`Self::connect`].
    pub async fn connect_with_timeout(url: &str, query_timeout: Duration) -> Result<Self, DbError> {
        Self::open(url, Some(query_timeout), Statements::Unnamed).await
    }

    /// As [`Self::connect_with_timeout`], keeping each query prepared on its connection when
    /// `prepared_statements` (`[database] prepared_statements`, Postgres only): one round trip
    /// and no planning after a query's first use. Not through a connection pooler in
    /// transaction mode that doesn't carry prepared statements.
    ///
    /// # Errors
    ///
    /// As [`Self::connect`].
    pub async fn connect_prepared(
        url: &str,
        query_timeout: Duration,
        prepared_statements: bool,
    ) -> Result<Self, DbError> {
        let statements = if prepared_statements {
            Statements::Prepared
        } else {
            Statements::Unnamed
        };
        Self::open(url, Some(query_timeout), statements).await
    }

    async fn open(
        url: &str,
        query_timeout: Option<Duration>,
        statements: Statements,
    ) -> Result<Self, DbError> {
        // Without a limit, sqlx's default wait for a connection.
        let limit = query_timeout.unwrap_or(Duration::from_secs(30));
        // A request waits for a connection as long as an ordinary write may hold one (B320: a
        // burst of run triggers, each waiting one limit behind writes holding theirs for up to
        // two, failed with "the database failed" while only queued). A batch's longer write
        // (`BATCH_LIMITS`) is rare: one parse at a time.
        let acquire = limit * crate::query::WRITE_LIMITS;
        match Backend::from_url(url)? {
            Backend::Sqlite => {
                let mut options = SqliteConnectOptions::from_str(url)?
                    .create_if_missing(true)
                    .foreign_keys(true);
                if let Some(timeout) = query_timeout {
                    options = options.busy_timeout(timeout);
                }
                let in_memory = url.contains(":memory:");
                // A file in WAL mode (B266, the user's choice, 2026-11-19): a writer appends to
                // `<file>-wal`, so readers go on reading what was committed instead of waiting
                // for its commit; one writer at a time still. Kept in the file (`-wal` and
                // `-shm` beside it, to be backed up with it); on a local filesystem only.
                // `synchronous` stays `FULL`: a commit is on disk when it returns.
                if !in_memory {
                    options = options.journal_mode(sqlx::sqlite::SqliteJournalMode::Wal);
                }
                let max_connections = if in_memory { 1 } else { 8 };
                let pool = SqlitePoolOptions::new()
                    .max_connections(max_connections)
                    .acquire_timeout(acquire)
                    .connect_with(options)
                    .await?;
                let mut db = Self::from(Pool::Sqlite(pool));
                db.query_limit = limit;
                Ok(db)
            }
            Backend::Postgres => {
                // No session state (see `crate::lease`): no `SET` on the connection. Named
                // prepared statements only with `prepared_statements` (B256): a pooler in
                // transaction mode keeps them only if it carries prepared statements.
                for name in crate::backend::unknown_postgres_parameters(url) {
                    tracing::warn!(
                        parameter = %name,
                        "the database URL's parameter `{name}` is ignored: the Postgres client \
                         doesn't know it (a typo?)"
                    );
                }
                // Kept, each query is prepared once per connection (sqlx's cache, the least
                // used closed past 100); otherwise every query is an unnamed statement, parsed
                // and planned each time, which every pooler passes (`crate::query::query`).
                // A URL that turns the cache off (`statement-cache-capacity=0`) wins: a query
                // left persistent without a cache would be prepared under a new name each time
                // and never closed (B256; Codex's review of M5.2b).
                let prepared_statements = statements == Statements::Prepared
                    && crate::backend::statement_cache_capacity(url) != Some(0);
                let options = PgConnectOptions::from_str(url)?;
                let options = if prepared_statements {
                    options
                } else {
                    options.statement_cache_capacity(0)
                };
                // No ping before each use (a round trip per query): a connection that died
                // in the pool fails its query instead, and the caller's next try gets another.
                let pool = PgPoolOptions::new()
                    .test_before_acquire(false)
                    .acquire_timeout(acquire)
                    .connect_with(options)
                    .await?;
                let mut db = Self::from(Pool::Postgres(pool));
                db.prepared = prepared_statements;
                db.query_limit = limit;
                Ok(db)
            }
        }
    }

    /// Whether its queries stay prepared on their connections (B256).
    #[must_use]
    pub(crate) const fn keeps_prepared(&self) -> bool {
        self.prepared
    }

    /// How many prepared statements one of its Postgres connections holds after a query with
    /// a parameter ran on it twice, built as every query of this crate is (B256's test): none
    /// unless it keeps them.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails (on SQLite, which has no `pg_prepared_statements`).
    #[cfg(any(test, feature = "testing"))]
    pub async fn statements_kept(&self) -> Result<i64, DbError> {
        Ok(crate::query::on_pool!(self, |pool, backend| {
            let _ = backend;
            for _ in 0..2 {
                crate::query::query_scalar::<_, i32>("SELECT $1")
                    .bind(1_i32)
                    .fetch_one(&mut *pool)
                    .await?;
            }
            crate::query::query_scalar::<_, i64>("SELECT count(*) FROM pg_prepared_statements")
                .fetch_one(&mut *pool)
                .await?
        }))
    }

    /// The connection pool.
    #[must_use]
    pub const fn pool(&self) -> &Pool {
        &self.pool
    }

    /// The lease holder this database is [fenced](Self::fenced) for (a master's ID): `None`
    /// if it isn't.
    #[must_use]
    pub fn fenced_as(&self) -> Option<&str> {
        self.fence.as_ref().map(|fence| fence.holder.as_str())
    }

    /// This database for the master holding the lease as `holder` with takeover counter
    /// `epoch`: each of its writes checks, in its own transaction, that the lease is still
    /// that, and is refused ([`DbError::NotLeading`]) once another master took it over. On
    /// Postgres the check holds the lease's row until the write commits, so a takeover waits
    /// for it; SQLite runs one write at a time anyway. A write sent before a takeover but
    /// reaching the database after it (held up by the network or a pooler's queue) is refused
    /// too: what the master's own clock can't rule out (see archive/PROJECT.md, production path).
    #[must_use]
    pub fn fenced(&self, holder: &str, epoch: i64) -> Self {
        Self {
            pool: self.pool.clone(),
            query_limit: self.query_limit,
            dags: self.dags.clone(),
            identity: self.identity.clone(),
            notifications: self.notifications.clone(),
            writes: self.writes.clone(),
            changed: self.changed.clone(),
            waits: self.waits.clone(),
            #[cfg(any(test, feature = "testing"))]
            faults: self.faults.clone(),
            prepared: self.prepared,
            writer: self.writer.clone(),
            timeline_sink: self.timeline_sink.clone(),
            announcer: self.announcer.clone(),
            fence: Some(Arc::new(Fence {
                holder: holder.to_owned(),
                epoch: i32::try_from(epoch).unwrap_or(i32::MAX),
            })),
        }
    }

    /// The DAG of version `version_id`, from the cache or read and parsed once (B13).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the stored DAG doesn't read; [`DbError::InvalidData`]
    /// for an unknown version.
    pub async fn dag_version(&self, version_id: &str) -> Result<Arc<schedr_model::Dag>, DbError> {
        const JSON: &str = "SELECT dag_json{text} FROM dag_versions WHERE id = $1{uuid}";
        if let Some(dag) = self.dags.get(version_id) {
            return Ok(dag);
        }
        let json: Option<String> = crate::query::on_pool!(self, |pool, backend| {
            crate::query::query_scalar(crate::query::sql(backend, JSON))
                .bind(version_id)
                .fetch_optional(pool)
                .await?
        });
        let json = json.ok_or_else(|| DbError::InvalidData {
            what: "dag_versions.id",
            reason: format!("no DAG version `{version_id}`"),
        })?;
        let dag = Arc::new(crate::query::from_json::<schedr_model::Dag>(
            "dag_versions.dag_json",
            &json,
        )?);
        self.dags.insert(version_id, dag.clone());
        Ok(dag)
    }

    /// The code DAG version `version_id` was parsed from, read once (the cache's, as
    /// [`Self::dag_version`]).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or there is no such version.
    pub async fn version_code(&self, version_id: &str) -> Result<Arc<VersionCode>, DbError> {
        const CODE: &str = "SELECT p.content_hash, p.schedr_version FROM dag_versions v \
            JOIN parse_results p ON p.id = v.parse_result_id WHERE v.id = $1{uuid}";
        if let Some(code) = self.dags.code(version_id) {
            return Ok(code);
        }
        let row: Option<(String, String)> = crate::query::on_pool!(self, |pool, backend| {
            crate::query::query_as(crate::query::sql(backend, CODE))
                .bind(version_id)
                .fetch_optional(pool)
                .await?
        });
        let (content_hash, parse_version) = row.ok_or_else(|| DbError::InvalidData {
            what: "dag_versions.id",
            reason: format!("no DAG version `{version_id}`"),
        })?;
        let code = Arc::new(VersionCode {
            content_hash,
            parse_version,
        });
        self.dags.insert_code(version_id, code.clone());
        Ok(code)
    }

    /// This database with notifications of new commands `on` or off (`[database]
    /// notifications`), the master listening through `url` if given (`notifications_url`) or
    /// through this database's own connections. Off: commands aren't announced, and the master
    /// polls (see [`Database::command_notifications`]).
    #[must_use]
    pub fn with_notifications(mut self, on: bool, url: Option<String>) -> Self {
        self.notifications = Arc::new(Notifications { on, url });
        self
    }

    /// This database keeping at most `most` DAG versions parsed (decision 493), a cache of its
    /// own (made before its clones).
    #[must_use]
    pub fn with_dag_versions_cached(mut self, most: usize) -> Self {
        self.dags = Arc::new(DagCache::keeping(most));
        self
    }

    /// Whether notifications are on, and the connection the master listens through.
    pub(crate) fn notifications(&self) -> &Notifications {
        &self.notifications
    }

    /// A write transaction ended, stored or not (decision 485): a round's probe is taken again
    /// before its next read, and, outside [`Database::quietly`], [`Database::changed`] is told
    /// (decision 486).
    pub(crate) fn wrote(&self) {
        self.writes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if QUIET.try_with(|()| ()).is_err() {
            self.changed.notify_one();
        }
    }

    /// Waits until a write transaction ended outside [`Database::quietly`] since the last wait
    /// returned (writes in between are one wake): the master's trigger loop (decision 486).
    pub async fn changed(&self) {
        self.changed.notified().await;
    }

    /// A named event posted cleared waiting steps' looks.
    pub(crate) fn waits_woken(&self) {
        self.waits.notify_one();
    }

    /// Waits until a named event posted in this process cleared waiting steps' looks since the
    /// last wait returned (decision 487): the master's round looks at them at once.
    pub async fn waits_due(&self) {
        self.waits.notified().await;
    }

    /// Runs `work` with its writes left out of [`Database::changed`]: housekeeping that changes
    /// nothing a trigger depends on (the lease, the master's row, a worker's last heartbeat),
    /// and the trigger loop's own writes.
    pub async fn quietly<F: std::future::Future>(&self, work: F) -> F::Output {
        QUIET.scope((), work).await
    }

    /// Write transactions ended so far, in this process (shared by clones).
    #[must_use]
    pub fn writes_ended(&self) -> u64 {
        self.write_ends()
    }

    /// Write transactions ended so far.
    pub(crate) fn write_ends(&self) -> u64 {
        self.writes.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The same for every clone of this database (see [`Database::atomically`]).
    pub(crate) const fn identity(&self) -> &Arc<()> {
        &self.identity
    }

    /// Whether the work now running is inside a transaction of [`Database::atomically`] on this
    /// database: what it reads there isn't committed yet.
    #[must_use]
    pub fn in_transaction(&self) -> bool {
        crate::scope::current(self).is_some()
    }

    /// Sends this database's timeline lines (its clones' too) to `sink` (M5.3k).
    pub fn set_timeline_sink(&self, sink: TimelineSink) {
        *self.lock_sink() = Some(sink);
    }

    /// Notes a timeline line about what the work now running writes (M5.3k; agy's review: lines
    /// held in the master's memory outlived writes rolled back where only part of that memory
    /// was put back). In a transaction of [`Database::atomically`], held by it: sent on when it
    /// commits (or its commit's answer is lost: it may have), dropped when it rolls back.
    /// Outside one, sent on at once. Without a sink, dropped.
    pub fn note(&self, line: crate::timeline::TimelineLine) {
        match crate::scope::current(self) {
            Some(scope) => scope.hold_line(line),
            None => self.send_lines(vec![line]),
        }
    }

    /// Sends `lines` to the sink, if there is one.
    pub(crate) fn send_lines(&self, lines: Vec<crate::timeline::TimelineLine>) {
        if lines.is_empty() {
            return;
        }
        let sink = self.lock_sink().clone();
        if let Some(sink) = sink {
            sink(lines);
        }
    }

    fn lock_sink(&self) -> std::sync::MutexGuard<'_, Option<TimelineSink>> {
        self.timeline_sink
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The lease this database's writes are fenced by, if any.
    pub(crate) fn fence(&self) -> Option<&Fence> {
        self.fence.as_deref()
    }

    /// The longest a query may take: the pool's wait for a connection, which
    /// [`Self::connect_with_timeout`] sets to the query limit (sqlx's 30 s default otherwise).
    #[must_use]
    pub fn query_timeout(&self) -> Duration {
        self.query_limit
    }

    /// `work` cut off after `limit` ([`DbError::QueryTimeout`]). Marked cut off before it is
    /// dropped, so a connection taken in it closes rather than going back to the pool
    /// mid-statement (B324, [`crate::query::Starting`]).
    pub(crate) async fn limited<T>(
        &self,
        limit: Duration,
        work: impl Future<Output = Result<T, DbError>>,
    ) -> Result<T, DbError> {
        let cut = crate::query::Cut::inside_current();
        let work = crate::query::CUT_OFF.scope(cut.clone(), work);
        let mut work = std::pin::pin!(work);
        // Declared after `work`, so dropped before it: the work is marked cut off when this is
        // dropped before it ended, by this limit or from outside (a shorter timeout around
        // this one, a request whose client left), and its connections close (B324).
        let mut unfinished = crate::query::CutOnDrop(Some(cut));
        let done = tokio::time::timeout(limit, &mut work).await;
        if done.is_ok() {
            unfinished.0 = None;
        }
        done.unwrap_or(Err(DbError::QueryTimeout(limit)))
    }

    /// The backend of this database.
    #[must_use]
    pub const fn backend(&self) -> Backend {
        match &self.pool {
            Pool::Sqlite(_) => Backend::Sqlite,
            Pool::Postgres(_) => Backend::Postgres,
        }
    }

    /// Applies the migrations not applied yet (what `schedr db migrate` does).
    ///
    /// # Errors
    ///
    /// Returns [`DbError::Migrate`] if a migration fails or the applied migrations don't match
    /// the built-in ones.
    pub async fn migrate(&self) -> Result<(), DbError> {
        let migrator = self.backend().migrator();
        // As in `migrate`: on a guarded connection (B84). `run_direct` is what `run` does after
        // acquiring, without its "`Acquire` is not general enough" error on a connection
        // (sqlx's own words; doc-hidden, pinned with sqlx).
        match &self.pool {
            Pool::Sqlite(pool) => {
                let mut whole = Starting::new(pool.acquire().await?);
                let ran = migrator.run_direct(None, whole.conn(), false).await;
                finish_migration(&mut whole, ran).await?;
            }
            Pool::Postgres(pool) => {
                let mut whole = Starting::new(pool.acquire().await?);
                let ran = migrator.run_direct(None, whole.conn(), false).await;
                finish_migration(&mut whole, ran).await?;
            }
        }
        Box::pin(self.listening_rebuilt()).await
    }

    /// As [`Self::migrate`], without the migrator's own lock (a session advisory lock on
    /// Postgres, which connection poolers in transaction mode don't keep): for a master holding
    /// the lease, which already rules out a second one migrating (see [`crate::lease`]).
    ///
    /// # Errors
    ///
    /// As [`Self::migrate`].
    pub async fn migrate_as_lease_holder(&self) -> Result<(), DbError> {
        // `Migrator` isn't `Clone`: a copy from its (public, semver-exempt) fields, checked by
        // the tests at the pinned sqlx version.
        let locked = self.backend().migrator();
        let mut migrator = sqlx::migrate::Migrator {
            migrations: locked.migrations.clone(),
            ignore_missing: locked.ignore_missing,
            locking: locked.locking,
            no_tx: locked.no_tx,
            table_name: locked.table_name.clone(),
            create_schemas: locked.create_schemas.clone(),
        };
        migrator.set_locking(false);
        // As in `migrate`: on a guarded connection (B84).
        match &self.pool {
            Pool::Sqlite(pool) => {
                let mut whole = Starting::new(pool.acquire().await?);
                let ran = migrator.run_direct(None, whole.conn(), false).await;
                finish_migration(&mut whole, ran).await?;
            }
            Pool::Postgres(pool) => {
                let mut whole = Starting::new(pool.acquire().await?);
                let ran = migrator.run_direct(None, whole.conn(), false).await;
                finish_migration(&mut whole, ran).await?;
            }
        }
        Box::pin(self.listening_rebuilt()).await
    }

    /// After migrating: what each current DAG listens to written again from its stored
    /// version (a database migrated to 0005 had none, one stored before B310's fix no trigger
    /// function's name), and said when it changed.
    async fn listening_rebuilt(&self) -> Result<(), DbError> {
        // Part of migrating, not a change for a loop to wake for.
        let listening = Box::pin(self.quietly(self.rebuild_listening())).await?;
        if !listening.added.is_empty() || !listening.dropped.is_empty() {
            tracing::info!(
                added = ?listening.added,
                dropped = ?listening.dropped,
                "the inbox listens to other names (a prefix ends with `.`), rebuilt from the \
                 current DAGs"
            );
        }
        Ok(())
    }

    /// The versions of the migrations applied successfully, in order; empty if none.
    ///
    /// # Errors
    ///
    /// Returns [`DbError::Sqlx`] if the query fails.
    pub async fn applied_migrations(&self) -> Result<Vec<i64>, DbError> {
        Ok(self
            .applied_checksums()
            .await?
            .into_iter()
            .map(|(version, _)| version)
            .collect())
    }

    /// The applied migrations' versions and checksums, in order (none before the first migration).
    async fn applied_checksums(&self) -> Result<Vec<(i64, Vec<u8>)>, DbError> {
        const EXISTS_SQLITE: &str =
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = '_sqlx_migrations'";
        const EXISTS_POSTGRES: &str =
            "SELECT COUNT(*) FROM pg_tables WHERE tablename = '_sqlx_migrations'";
        const APPLIED: &str =
            "SELECT version, checksum FROM _sqlx_migrations WHERE success ORDER BY version";
        let applied = match &self.pool {
            Pool::Sqlite(pool) => {
                let exists: i64 = crate::query::query_scalar(EXISTS_SQLITE)
                    .fetch_one(pool)
                    .await?;
                if exists == 0 {
                    return Ok(Vec::new());
                }
                crate::query::query_as(APPLIED).fetch_all(pool).await?
            }
            // Both in one transaction of their own, so a pooler keeps them on one server (B264).
            Pool::Postgres(pool) => crate::query::pg_alone!(pool, |connection| {
                let exists: i64 = crate::query::query_scalar(EXISTS_POSTGRES)
                    .fetch_one(&mut *connection)
                    .await?;
                if exists == 0 {
                    Vec::new()
                } else {
                    crate::query::query_as(APPLIED)
                        .fetch_all(connection)
                        .await?
                }
            }),
        };
        Ok(applied)
    }

    /// How the database's schema compares with this binary's migrations.
    ///
    /// # Errors
    ///
    /// Returns [`DbError::Sqlx`] if reading the applied migrations fails.
    pub async fn schema_status(&self) -> Result<SchemaStatus, DbError> {
        // Within the query limit: a read hung on a quiet connection is tried again (the review
        // of M5.1q), not waited for while the role stays starting.
        let applied = self
            .limited(self.query_timeout(), self.applied_checksums())
            .await?;
        let embedded: Vec<(i64, &[u8])> = self
            .backend()
            .migrator()
            .iter()
            .map(|m| (m.version, m.checksum.as_ref()))
            .collect();
        let applied: Vec<(i64, &[u8])> = applied.iter().map(|(v, c)| (*v, c.as_slice())).collect();
        Ok(SchemaStatus::compare_checksums(&embedded, &applied))
    }
}
