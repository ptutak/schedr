//! Several writes in one transaction: [`Database::atomically`] runs a piece of work with every
//! query of this database (writes and reads, so it sees its own writes) going through one
//! transaction, committed once at its end or rolled back on an error. The master uses it for a
//! worker message's writes and for a round's assignments: one lease check and one commit
//! instead of one per write (see archive/PROJECT.md, "Found by the stress suite").
//!
//! The transaction is found through a task-local: only the work's own future uses it, never
//! another task on the same database (the lease's renewals, a gauge refresh, an input fetch).

use std::future::Future;
use std::sync::Arc;

use sqlx::pool::PoolConnection;
use sqlx::{AssertSqlSafe, Postgres, Sqlite};

use crate::database::{Database, DbError, Pool};

tokio::task_local! {
    static CURRENT: Scope;
}

/// The transaction of the work running in this task, and the database it belongs to.
#[derive(Debug, Clone)]
pub(crate) struct Scope {
    database: Arc<()>,
    pub(crate) connection: Arc<tokio::sync::Mutex<Scoped>>,
    /// The timeline lines its work noted ([`Database::note`]): sent on with its commit,
    /// dropped with its rollback.
    lines: Arc<std::sync::Mutex<Vec<crate::timeline::TimelineLine>>>,
    /// What its wakes cleared, and the names they woke: woken again and told once it
    /// committed (B331), dropped with its rollback.
    woken: Arc<std::sync::Mutex<crate::named_events::Woken>>,
}

impl Scope {
    /// Holds what a wake inside the transaction woke until it ends.
    pub(crate) fn hold_woken(&self, woken: crate::named_events::Woken) {
        self.woken
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .merge(woken);
    }

    fn take_woken(&self) -> crate::named_events::Woken {
        std::mem::take(
            &mut *self
                .woken
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// Holds `line` until the transaction ends.
    pub(crate) fn hold_line(&self, line: crate::timeline::TimelineLine) {
        self.lines
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(line);
    }

    /// Its lines, taken.
    fn take_lines(&self) -> Vec<crate::timeline::TimelineLine> {
        std::mem::take(
            &mut *self
                .lines
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }
}

/// The connection holding the transaction. Dropped while still open (the work was cancelled),
/// it is closed rather than given back to the pool in the middle of a transaction.
#[derive(Debug)]
pub(crate) struct Scoped {
    pub(crate) connection: Connection,
    open: bool,
    /// A query of the work failed or was cut off: the transaction is void (on Postgres
    /// aborted, its `COMMIT` a silent rollback; on SQLite partly done), even if the work
    /// handled the error and went on.
    pub(crate) broken: bool,
    /// On SQLite, this process's turn to write, held to the end (B266). Dropped after the
    /// connection's end: declared last.
    _writing: Option<tokio::sync::OwnedMutexGuard<()>>,
}

/// One of the two backends' pooled connections.
#[derive(Debug)]
pub(crate) enum Connection {
    Sqlite(PoolConnection<Sqlite>),
    Postgres(PoolConnection<Postgres>),
}

impl Drop for Scoped {
    fn drop(&mut self) {
        if self.open {
            match &mut self.connection {
                Connection::Sqlite(connection) => connection.close_on_drop(),
                Connection::Postgres(connection) => connection.close_on_drop(),
            }
        }
    }
}

/// The transaction of the work running in this task, if it is on `db`.
pub(crate) fn current(db: &Database) -> Option<Scope> {
    CURRENT
        .try_with(Scope::clone)
        .ok()
        .filter(|scope| Arc::ptr_eq(&scope.database, db.identity()))
}

impl Scoped {
    /// Runs `statement` on the connection.
    async fn run(&mut self, statement: AssertSqlSafe<String>) -> Result<(), sqlx::Error> {
        match &mut self.connection {
            Connection::Sqlite(connection) => sqlx::raw_sql(statement)
                .execute(&mut **connection)
                .await
                .map(drop),
            Connection::Postgres(connection) => sqlx::raw_sql(statement)
                .execute(&mut **connection)
                .await
                .map(drop),
        }
    }

    /// Ends the transaction with `statement` (`COMMIT` or `ROLLBACK`); the connection goes back
    /// to the pool only if that worked (else it is closed, see [`Scoped`]'s `Drop`).
    async fn end(&mut self, statement: &str) -> Result<(), sqlx::Error> {
        self.run(AssertSqlSafe(statement.to_owned())).await?;
        self.open = false;
        Ok(())
    }
}

impl Database {
    /// Runs `work` in one transaction of this database: every query it makes on it (writes and
    /// reads) goes through the transaction, which commits when `work` returns `Ok` and rolls
    /// back when it returns `Err` (then nothing of it is stored). A fenced database checks its
    /// lease once, at the start, and on Postgres holds the lease's row until the end (see
    /// [`Database::fenced`]). Already inside one on this database, `work` joins it.
    ///
    /// # Errors
    ///
    /// `work`'s error, or [`DbError`] if the transaction can't start or commit
    /// ([`DbError::NotLeading`] for a master whose lease was taken over;
    /// [`DbError::CommitUnknown`] for a commit cut off, which may have stored it).
    pub async fn atomically<T, E>(&self, work: impl Future<Output = Result<T, E>>) -> Result<T, E>
    where
        E: From<DbError>,
    {
        if current(self).is_some() {
            return work.await;
        }
        // As any write's start: its wait for a connection included, as long as the pool's (two
        // limits, B320; `in_tx`).
        let scoped = self
            .limited(
                self.query_timeout() * crate::query::WRITE_LIMITS,
                self.begin_scope(),
            )
            .await?;
        let scope = Scope {
            database: self.identity().clone(),
            connection: Arc::new(tokio::sync::Mutex::new(scoped)),
            lines: Arc::default(),
            woken: Arc::default(),
        };
        let result = CURRENT.scope(scope.clone(), work).await;
        // What its work noted goes on only if it may have stored (M5.3k).
        let (result, stored) = self.end_scope(&scope, result).await;
        let (lines, woken) = (scope.take_lines(), scope.take_woken());
        // Its connection back to the pool first: waking again takes one (agy's fifth review of
        // M5.5d2: held, ten scopes waking at once on a pool of ten waited out the acquire limit).
        drop(scope);
        if stored {
            self.send_lines(lines);
            self.woken_committed(woken).await;
        }
        result
    }

    /// Ends `scope`'s transaction as [`Self::atomically`] says, with whether it may have
    /// stored: committed, or its commit's answer lost.
    async fn end_scope<T, E>(&self, scope: &Scope, mut result: Result<T, E>) -> (Result<T, E>, bool)
    where
        E: From<DbError>,
    {
        // Stored or not, the round's probe is taken again (decision 485).
        let _wrote = Wrote(self);
        let mut scoped = scope.connection.lock().await;
        if result.is_ok() && scoped.broken {
            result = Err(DbError::TransactionFailed.into());
        }
        // A test's commit cut off before it stored: rolled back, its answer lost (see
        // `Database::lose_commit_unstored`).
        #[cfg(any(test, feature = "testing"))]
        if result.is_ok() && self.faults().commit_lost_unstored() {
            let _ = scoped.end("ROLLBACK").await;
            return (Err(DbError::CommitUnknown.into()), true);
        }
        if result.is_ok() {
            let committed = self
                .limited(self.query_timeout(), async {
                    Ok(scoped.end("COMMIT").await?)
                })
                .await
                .map_err(DbError::from_commit);
            if let Err(error) = committed {
                let unknown = matches!(error, DbError::CommitUnknown);
                return (Err(error.into()), unknown);
            }
            // A test's commit stored, its answer lost (see `Database::lose_commit_answer`).
            #[cfg(any(test, feature = "testing"))]
            self.faults().committed();
            #[cfg(any(test, feature = "testing"))]
            if self.faults().commit_answer_lost() {
                return (Err(DbError::CommitUnknown.into()), true);
            }
            (result, true)
        } else {
            // Nothing of it is stored either way: a rollback that fails closes the connection.
            let _ = self
                .limited(self.query_timeout(), async {
                    Ok(scoped.end("ROLLBACK").await?)
                })
                .await;
            (result, false)
        }
    }

    /// A connection with a transaction begun on it: on Postgres in one message with the
    /// statement limit and the fence ([`Database::begin_postgres`]); on SQLite taking the write
    /// lock at once (`BEGIN IMMEDIATE`), then the fence.
    async fn begin_scope(&self) -> Result<Scoped, DbError> {
        match self.pool() {
            Pool::Sqlite(pool) => {
                // This process's writers in line first, not in the busy handler (B266).
                let writing = self.sqlite_writer().await?;
                let mut scoped = Scoped {
                    connection: Connection::Sqlite(pool.acquire().await?),
                    open: true,
                    broken: false,
                    _writing: Some(writing),
                };
                scoped
                    .run(AssertSqlSafe("BEGIN IMMEDIATE".to_owned()))
                    .await?;
                let Connection::Sqlite(connection) = &mut scoped.connection else {
                    unreachable!("an SQLite pool gives SQLite connections")
                };
                self.check_fence_sqlite(connection).await?;
                Ok(scoped)
            }
            Pool::Postgres(pool) => {
                let mut scoped = Scoped {
                    connection: Connection::Postgres(pool.acquire().await?),
                    open: true,
                    broken: false,
                    _writing: None,
                };
                let begin = self.begin_postgres();
                scoped
                    .run(AssertSqlSafe(begin.0))
                    .await
                    .map_err(DbError::from_begin)?;
                Ok(scoped)
            }
        }
    }
}

#[cfg(test)]
mod tests;

/// Counts a write transaction's end when dropped: on every return of `atomically` after the
/// work ran, its commit or rollback included (decision 485).
struct Wrote<'a>(&'a Database);

impl Drop for Wrote<'_> {
    fn drop(&mut self) {
        self.0.wrote();
    }
}
