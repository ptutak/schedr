//! What the query modules share: one query text for both backends, and how times are stored.
//!
//! Queries are written once. `{uuid}`, `{ts}` and `{json}` after a parameter cast it for
//! Postgres (whose columns are typed) and vanish for SQLite (text columns); `{text}` after a
//! column reads it as text; `{ts<}expr{>ts}` reads a time as stored text (see [`db_time`]).
//! `INTEGER` columns are read as `i32`: Postgres keeps them in four bytes and refuses a wider
//! Rust type, SQLite reads either.

use jiff::Timestamp;
use sqlx::AssertSqlSafe;

use crate::backend::Backend;
use crate::database::DbError;

tokio::task_local! {
    /// Whether the queries built in this task stay prepared on their connections: their
    /// database's [`Database::keeps_prepared`], set by [`on_pool`] and [`in_tx`] (B256).
    ///
    /// [`Database::keeps_prepared`]: crate::database::Database::keeps_prepared
    pub(crate) static PREPARED: bool;
}

tokio::task_local! {
    /// The work of a [`Database::limited`] running in this task: marked cut off when its
    /// limit passes, before the work is dropped, so a [`Starting`] in it closes its
    /// connection (B324).
    ///
    /// [`Database::limited`]: crate::database::Database::limited
    pub(crate) static CUT_OFF: std::sync::Arc<Cut>;
}

/// Whether a limited work was cut off, or one it runs inside (nested limits).
#[derive(Debug, Default)]
pub(crate) struct Cut {
    cut: std::sync::atomic::AtomicBool,
    outer: Option<std::sync::Arc<Cut>>,
}

impl Cut {
    /// A new limited work's, inside the one running in this task, if any.
    pub(crate) fn inside_current() -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            cut: std::sync::atomic::AtomicBool::new(false),
            outer: CUT_OFF.try_with(std::sync::Arc::clone).ok(),
        })
    }

    /// Its limit passed: the work is about to be dropped.
    pub(crate) fn cut_off(&self) {
        self.cut.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether this work, or one it runs inside, was cut off.
    pub(crate) fn is_cut_off(&self) -> bool {
        self.cut.load(std::sync::atomic::Ordering::SeqCst)
            || self.outer.as_ref().is_some_and(|outer| outer.is_cut_off())
    }
}

/// Marks its [`Cut`] cut off when dropped, unless taken out first: the work it guards ended.
pub(crate) struct CutOnDrop(pub(crate) Option<std::sync::Arc<Cut>>);

impl Drop for CutOnDrop {
    fn drop(&mut self) {
        if let Some(cut) = self.0.take() {
            cut.cut_off();
        }
    }
}

/// Whether a query built here stays prepared: as its [`on_pool`] or [`in_tx`] says; outside
/// them, not (an unnamed statement, which every pooler passes). Outside them are the lease's
/// statements and the migrations' (Codex's review of M5.2b): a few a minute, left unnamed.
fn prepared() -> bool {
    PREPARED.try_with(|prepared| *prepared).unwrap_or(false)
}

/// `sqlx::query`, prepared or unnamed as its database keeps them ([`PREPARED`], B256): with
/// sqlx's statement cache off, a query left persistent is prepared under a new name each time
/// and never closed.
pub(crate) fn query<'a, DB: sqlx::Database + sqlx::database::HasStatementCache>(
    sql: impl sqlx::SqlSafeStr,
) -> sqlx::query::Query<'a, DB, <DB as sqlx::Database>::Arguments> {
    sqlx::query(sql).persistent(prepared())
}

/// `sqlx::query_as`, as [`query`].
pub(crate) fn query_as<'a, DB, O>(
    sql: impl sqlx::SqlSafeStr,
) -> sqlx::query::QueryAs<'a, DB, O, <DB as sqlx::Database>::Arguments>
where
    DB: sqlx::Database + sqlx::database::HasStatementCache,
    O: for<'r> sqlx::FromRow<'r, DB::Row>,
{
    sqlx::query_as(sql).persistent(prepared())
}

/// `sqlx::query_scalar`, as [`query`].
pub(crate) fn query_scalar<'a, DB, O>(
    sql: impl sqlx::SqlSafeStr,
) -> sqlx::query::QueryScalar<'a, DB, O, <DB as sqlx::Database>::Arguments>
where
    DB: sqlx::Database + sqlx::database::HasStatementCache,
    (O,): for<'r> sqlx::FromRow<'r, DB::Row>,
{
    sqlx::query_scalar(sql).persistent(prepared())
}

/// Runs `$body` with `$pool` bound to a connection (`&mut` the backend's connection type) and
/// `$backend` to its [`Backend`], once per backend (the queries are the same text, typed per
/// driver), within the database's query limit (its wait for a pool's connection apart, the
/// pool's own: B320, B322): past it, the enclosing function returns
/// [`DbError::QueryTimeout`] (the query is cut off here, whatever pooler is between; see
/// archive/PROJECT.md, production path). Inside [`Database::atomically`] on this database the
/// connection is that transaction's, so the work reads its own writes; otherwise one from the
/// pool. For reads: writes go through [`in_tx`]. A body using `$pool` twice reborrows it
/// (`&mut *pool`).
///
/// [`Database::atomically`]: crate::database::Database::atomically
macro_rules! on_pool {
    ($db:expr, |$pool:ident, $backend:ident| $body:expr) => {{
        let db: &$crate::database::Database = $db;
        let limit = db.query_timeout();
        let run = $crate::query::PREPARED.scope(db.keeps_prepared(), async {
            if let Some(scope) = $crate::scope::current(db) {
                return db
                    .limited(limit, async {
                        // Marked broken until it succeeds: a failed or cut-off query voids the
                        // transaction (see `Database::atomically`).
                        let mut guard = scope.connection.lock().await;
                        let scoped = &mut *guard;
                        let was_broken = std::mem::replace(&mut scoped.broken, true);
                        let done = async {
                            Ok::<_, $crate::database::DbError>(match &mut scoped.connection {
                                $crate::scope::Connection::Sqlite(connection) => {
                                    let $pool: &mut sqlx::SqliteConnection = &mut **connection;
                                    let $backend = $crate::backend::Backend::Sqlite;
                                    $body
                                }
                                $crate::scope::Connection::Postgres(connection) => {
                                    let $pool: &mut sqlx::PgConnection = &mut **connection;
                                    let $backend = $crate::backend::Backend::Postgres;
                                    $body
                                }
                            })
                        }
                        .await;
                        if done.is_ok() {
                            scoped.broken = was_broken;
                        }
                        done
                    })
                    .await;
            }
            // The wait for a connection is the pool's, as long as a write may hold one (B320),
            // not the query's: a read queued behind writes gets one (B322). The query limit is
            // the read's own work.
            match db.pool() {
                $crate::database::Pool::Sqlite(pool) => {
                    let mut connection = pool.acquire().await?;
                    db.limited(limit, async {
                        let $pool: &mut sqlx::SqliteConnection = &mut *connection;
                        let $backend = $crate::backend::Backend::Sqlite;
                        Ok::<_, $crate::database::DbError>($body)
                    })
                    .await
                }
                $crate::database::Pool::Postgres(pool) if db.keeps_prepared() => {
                    let connection = pool.acquire().await?;
                    db.limited(limit, async {
                        // Taken into the limited work: closed if it is cut off (B324).
                        let mut starting = $crate::query::Starting::new(connection);
                        starting.completed();
                        let $pool: &mut sqlx::PgConnection = starting.conn();
                        let $backend = $crate::backend::Backend::Postgres;
                        Ok::<_, $crate::database::DbError>($body)
                    })
                    .await
                }
                // Unnamed statements, each in a transaction: else a pooler may bind one on
                // another server connection (B264, `pg_alone`).
                $crate::database::Pool::Postgres(pool) => {
                    let connection = pool.acquire().await?;
                    db.limited(limit, async {
                        Ok::<_, $crate::database::DbError>($crate::query::pg_alone_on!(
                            connection,
                            |$pool| {
                                let $backend = $crate::backend::Backend::Postgres;
                                $body
                            }
                        ))
                    })
                    .await
                }
            }
        });
        run.await?
    }};
}
pub(crate) use on_pool;

/// The condition a waiting step acts on, over its instance `t` joined with its run `r`: it may
/// still run, queued, nothing cancelling it or its run, its run going (agy's fourteenth and
/// fifteenth reviews of M5.5d2: a queued instance of a cancelling run took a Parcel, and timed
/// out as a success). One place for takes, a sensor's wait and a wait's turn.
macro_rules! may_run {
    () => {
        "t.state = 'queued' AND t.cancel_requested_at IS NULL AND r.state = 'running' \
         AND r.cancel_requested_at IS NULL"
    };
}
pub(crate) use may_run;

/// Runs `$body` with `$connection` bound to a Postgres connection of `$pool` in a transaction
/// of its own, committed after it (rolled back if it returns early). For a statement outside
/// [`on_pool`] and [`in_tx`] (the lease's, the schema's, notifications): those are unnamed,
/// which sqlx sends in two syncs (parse, then bind), and a pooler in transaction mode may give
/// the second another server connection outside a transaction, whose unnamed statement is
/// another client's: rows decoded with another statement's columns (a panic in sqlx), or
/// "unnamed prepared statement does not exist" (B264).
macro_rules! pg_alone {
    ($pool:expr, |$connection:ident| $body:expr) => {
        $crate::query::pg_alone_on!($pool.acquire().await?, |$connection| $body)
    };
}
pub(crate) use pg_alone;

/// As [`pg_alone`], on `$taken`, a connection taken from the pool already.
macro_rules! pg_alone_on {
    ($taken:expr, |$connection:ident| $body:expr) => {{
        // Not `pool.begin()`: a start cut short mustn't go back to the pool (B84).
        let mut starting = $crate::query::Starting::new($taken);
        let mut transaction = starting.begin("BEGIN").await?;
        let value = {
            let $connection: &mut sqlx::PgConnection = &mut *transaction;
            $body
        };
        transaction.commit().await?;
        value
    }};
}
pub(crate) use pg_alone_on;

/// How many query limits a write's transaction may take in all, by default: its statements
/// are each limited by Postgres itself (and SQLite's busy timeout); this bounds the whole,
/// waits for a connection and the network included.
pub(crate) const WRITE_LIMITS: u32 = 2;

/// As [`WRITE_LIMITS`], for a write of many statements (a parse's files, a code version's
/// DAG changes).
pub(crate) const BATCH_LIMITS: u32 = 6;

/// Runs `$body` in a transaction, `$tx` bound to it and `$backend` to its [`Backend`]: the
/// database's writes. A master's are fenced first (see [`Database::fenced`]); on Postgres
/// each statement is limited by the query limit in Postgres too (`statement_timeout` for this
/// transaction only, so it holds through any pooler, and a statement cut off stops there
/// instead of running on); the whole by `$limits` query limits ([`WRITE_LIMITS`] if not
/// given); on SQLite it takes the write lock at its start (`BEGIN IMMEDIATE`). The transaction
/// commits when `$body` ends without an error.
///
/// On Postgres the transaction's start, its limit and the fence are one message to the
/// server ([`Database::begin_postgres`]), so a write costs one round trip more than its own
/// statements (the `COMMIT`). A connection whose start failed may be left in an aborted
/// transaction, so it is closed rather than given back to the pool.
///
/// [`Database::fenced`]: crate::database::Database::fenced
macro_rules! in_tx {
    ($db:expr, |$tx:ident, $backend:ident| $body:expr) => {
        $crate::query::in_tx!($db, $crate::query::WRITE_LIMITS, |$tx, $backend| $body)
    };
    ($db:expr, $limits:expr, |$tx:ident, $backend:ident| $body:expr) => {{
        let db: &$crate::database::Database = $db;
        let run = $crate::query::PREPARED.scope(db.keeps_prepared(), async {
            // Inside `Database::atomically` on this database: its transaction (begun, limited
            // and fenced already; committed at its end).
            if let Some(scope) = $crate::scope::current(db) {
                // Marked broken until it succeeds: a write failed or cut off voids the
                // transaction, even if its error is handled (see `Database::atomically`).
                let mut guard = scope.connection.lock().await;
                let scoped = &mut *guard;
                let was_broken = std::mem::replace(&mut scoped.broken, true);
                // A write a test made fail leaves the transaction broken, as a real one would.
                #[cfg(any(test, feature = "testing"))]
                db.faults().before_write()?;
                let done = async {
                    Ok::<_, $crate::database::DbError>(match &mut scoped.connection {
                        $crate::scope::Connection::Sqlite(connection) => {
                            let $backend = $crate::backend::Backend::Sqlite;
                            let $tx: &mut sqlx::SqliteConnection = &mut **connection;
                            $body
                        }
                        $crate::scope::Connection::Postgres(connection) => {
                            let $backend = $crate::backend::Backend::Postgres;
                            let $tx: &mut sqlx::PgConnection = &mut **connection;
                            $body
                        }
                    })
                }
                .await;
                if done.is_ok() {
                    scoped.broken = was_broken;
                }
                return done;
            }
            #[cfg(any(test, feature = "testing"))]
            db.faults().before_write()?;
            Ok::<_, $crate::database::DbError>(match db.pool() {
                $crate::database::Pool::Sqlite(pool) => {
                    let $backend = $crate::backend::Backend::Sqlite;
                    // The write lock at once, waiting for it under the busy timeout: a
                    // transaction begun deferred that reads first (the fence) fails at once if
                    // another connection writes before it does (B14).
                    // This process's writers in line first, not in the busy handler (B266).
                    let _writing = db.sqlite_writer().await?;
                    let mut starting = $crate::query::Starting::new(pool.acquire().await?);
                    let mut $tx = starting.begin("BEGIN IMMEDIATE").await?;
                    db.check_fence_sqlite(&mut *$tx).await?;
                    let done = $body;
                    $tx.commit().await?;
                    done
                }
                $crate::database::Pool::Postgres(pool) => {
                    let $backend = $crate::backend::Backend::Postgres;
                    let mut starting = $crate::query::Starting::new(pool.acquire().await?);
                    let mut $tx = starting
                        .begin(db.begin_postgres())
                        .await
                        .map_err($crate::database::DbError::from_begin)?;
                    let done = $body;
                    $tx.commit().await?;
                    done
                }
            })
        });
        let ended = db.limited(db.query_timeout() * $limits, run).await;
        // Inside `atomically`, its end counts the write instead.
        if $crate::scope::current(db).is_none() {
            db.wrote();
        }
        ended?
    }};
}
pub(crate) use in_tx;

/// A pooled connection whose transaction is starting: closed, not returned to the pool,
/// unless the start completed. A start that failed may have left the connection in an
/// unknown state, and one cut short (its write cancelled: a timeout) is finished by the
/// database afterwards, the connection then inside a transaction sqlx doesn't know of, which
/// no rollback ends (B84): on Postgres holding the lease's row and the transaction's settings.
/// (On SQLite, whose `BEGIN IMMEDIATE` waits for the write lock, a test didn't show it; the
/// same guard costs nothing there.)
/// Every transaction this crate starts starts here, a migration's too.
pub(crate) struct Starting<DB: sqlx::Database> {
    conn: sqlx::pool::PoolConnection<DB>,
    /// The start completed: from here on, the transaction rolls itself back if dropped.
    begun: bool,
    /// The limited work it was taken in, if any (B324).
    cut: Option<std::sync::Arc<Cut>>,
}

impl<DB: sqlx::Database> Starting<DB> {
    pub(crate) fn new(conn: sqlx::pool::PoolConnection<DB>) -> Self {
        Self {
            conn,
            begun: false,
            cut: CUT_OFF.try_with(std::sync::Arc::clone).ok(),
        }
    }

    /// The connection, for work that begins transactions of its own (a migration's run);
    /// [`Self::completed`] once it has completed.
    pub(crate) fn conn(&mut self) -> &mut DB::Connection {
        &mut self.conn
    }

    /// The work on [`Self::conn`] completed: the connection goes back to the pool.
    pub(crate) const fn completed(&mut self) {
        self.begun = true;
    }

    /// Begins the transaction with `statement`; the connection goes back to the pool once
    /// it has.
    pub(crate) fn begin(
        &mut self,
        statement: impl sqlx::SqlSafeStr,
    ) -> impl Future<Output = Result<sqlx::Transaction<'_, DB>, sqlx::Error>> + Send + '_ {
        let statement = statement.into_sql_str();
        async move {
            let tx = sqlx::Connection::begin_with(&mut *self.conn, statement).await?;
            self.begun = true;
            Ok(tx)
        }
    }
}

impl<DB: sqlx::Database> Drop for Starting<DB> {
    fn drop(&mut self) {
        // Cut off by its limit mid-statement (B324), on Postgres: given back, the pool would
        // keep it out until Postgres ended the statement (sqlx's return waits for it, with no
        // limit), and reads cut off behind a lock would take every connection. Not SQLite's:
        // an in-memory database's one connection is the database, and a statement there ends
        // in this process.
        let cut_off =
            DB::NAME == "PostgreSQL" && self.cut.as_ref().is_some_and(|cut| cut.is_cut_off());
        if !self.begun || cut_off {
            self.conn.close_on_drop();
        }
    }
}

#[cfg(test)]
mod tests;

/// The format times are stored in: UTC, always six fraction digits, so SQLite compares the
/// text in time order.
const TIME_FORMAT: &str = "%Y-%m-%dT%H:%M:%S%.6fZ";

/// A query in this crate's dialect, for one backend.
pub(crate) fn sql(backend: Backend, query: &'static str) -> AssertSqlSafe<String> {
    sql_text(backend, query)
}

/// As [`sql`], for a query built at run time from this crate's fixed text (placeholders and
/// casts only, never values: those are bound).
pub(crate) fn sql_text(backend: Backend, query: &str) -> AssertSqlSafe<String> {
    // `{json_each}($n{json})`: a bound JSON list's items, as rows of one column `value`.
    let casts: [(&str, &str); 7] = match backend {
        Backend::Sqlite => [
            ("{json_each}", "json_each"),
            ("{uuid}", ""),
            ("{ts}", ""),
            ("{json}", ""),
            ("{text}", ""),
            ("{ts<}", ""),
            ("{>ts}", ""),
        ],
        Backend::Postgres => [
            ("{json_each}", "jsonb_array_elements_text"),
            ("{uuid}", "::uuid"),
            ("{ts}", "::timestamptz"),
            ("{json}", "::jsonb"),
            ("{text}", "::text"),
            ("{ts<}", "to_char(("),
            (
                "{>ts}",
                r#") AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')"#,
            ),
        ],
    };
    let text = casts.iter().fold(query.to_owned(), |text, (marker, cast)| {
        text.replace(marker, cast)
    });
    // Safe: built only from the static queries of this crate and fixed casts.
    AssertSqlSafe(text)
}

/// A time as stored: `2026-10-21T08:00:00.000000Z` (microseconds, as Postgres keeps them).
#[must_use]
pub fn db_time(t: Timestamp) -> String {
    t.strftime(TIME_FORMAT).to_string()
}

/// `t` at the precision it is stored with ([`db_time`]: microseconds, the rest cut), as a read
/// gives it back.
#[must_use]
pub fn stored_time(t: Timestamp) -> Timestamp {
    db_time(t).parse().unwrap_or(t)
}

/// A stored time read back.
pub(crate) fn parse_time(what: &'static str, text: &str) -> Result<Timestamp, DbError> {
    text.parse().map_err(|e: jiff::Error| DbError::InvalidData {
        what,
        reason: e.to_string(),
    })
}

/// Reads an optional stored time (see [`parse_time`]).
pub(crate) fn optional_time(
    what: &'static str,
    text: Option<String>,
) -> Result<Option<Timestamp>, DbError> {
    text.map(|t| parse_time(what, &t)).transpose()
}

/// Stored JSON of model types.
pub(crate) fn to_json(value: &impl serde::Serialize) -> String {
    storable_json(serde_json::to_string(value).expect("model types always serialize"))
}

/// JSON text as stored: NUL, which Postgres refuses in `jsonb` and `text`, replaced with
/// U+FFFD in every string and key (B105, decision 114). Text a worker sent (an error's
/// message, an import error, a warning) may hold one; refusing it would refuse the attempt's
/// end. Unchanged, and not parsed, when it holds none (JSON writes NUL only as `\u0000`).
pub(crate) fn storable_json(text: String) -> String {
    if !text.contains("\\u0000") {
        return text;
    }
    let Ok(value) = serde_json::from_str::<serde_json::Value>(&text) else {
        return text;
    };
    serde_json::to_string(&without_nul(value)).expect("JSON values always serialize")
}

fn without_nul(value: serde_json::Value) -> serde_json::Value {
    use serde_json::Value;
    let clean = |text: String| {
        if text.contains('\0') {
            text.replace('\0', "\u{fffd}")
        } else {
            text
        }
    };
    match value {
        Value::String(text) => Value::String(clean(text)),
        Value::Array(items) => Value::Array(items.into_iter().map(without_nul).collect()),
        Value::Object(fields) => Value::Object(
            fields
                .into_iter()
                .map(|(key, item)| (clean(key), without_nul(item)))
                .collect(),
        ),
        other => other,
    }
}

/// Stored JSON read back.
pub(crate) fn from_json<T: serde::de::DeserializeOwned>(
    what: &'static str,
    text: &str,
) -> Result<T, DbError> {
    serde_json::from_str(text).map_err(|e| DbError::InvalidData {
        what,
        reason: e.to_string(),
    })
}

/// A stored enum name (a run kind, a state) read back.
pub(crate) fn from_name<T: serde::de::DeserializeOwned>(
    what: &'static str,
    name: String,
) -> Result<T, DbError> {
    serde_json::from_value(serde_json::Value::String(name)).map_err(|e| DbError::InvalidData {
        what,
        reason: e.to_string(),
    })
}
