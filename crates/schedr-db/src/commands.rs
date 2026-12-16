//! Command rows: written by the webserver, applied by the master, kept as the audit trail.
//!
//! A command is decided once: `pending` becomes `applied` (with what it produced) or
//! `rejected` (with a reason), and never changes again.
//!
//! On Postgres a new command also sends a notification on [`COMMANDS_CHANNEL`], so the master
//! picks it up at once ([`Database::command_notifications`]); polling stays the fallback, and
//! the only way on SQLite (see archive/PROJECT.md, Web UI and CLI).

use schedr_model::RunId;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use jiff::Timestamp;
use schedr_model::commands::{Command, CommandStatus};
use sqlx::Connection as _;
use sqlx::postgres::PgListener;
use uuid::Uuid;

use crate::database::{Database, DbError, Pool};
use crate::query::{
    Starting, db_time, from_json, from_name, in_tx, on_pool, parse_time, sql, to_json,
};

/// The rows of pending commands: the read's `FROM ... WHERE` and its probe check's (decision 485).
macro_rules! pending_from {
    () => {
        "FROM commands WHERE status = 'pending'"
    };
}
pub(crate) use pending_from;

#[cfg(test)]
mod tests;

/// How many times [`listening_is_safe`] tries to catch a pooler.
const PROBE_ROUNDS: usize = 5;

/// The check's time limit, in query limits (two connections opened and a few queries a round).
const PROBE_LIMITS: u32 = 4;

/// Whether a `LISTEN` on connection `y` would stay on one Postgres server process, as directly
/// or through a pooler in session mode; `false` behind a pooler in transaction mode (B16).
/// Each round it reads `y`'s server process, opens a transaction on `x` (a pooler then usually
/// lends `x` the server connection `y` just gave back), and reads `y`'s again while `x` holds
/// it: `x` on `y`'s process (two clients on one server process: only a pooler does that) or
/// `y` on another one is a pooler in transaction mode. Repeated, so a pooler that happens to
/// lend other connections still shows.
///
/// # Errors
///
/// [`sqlx::Error`] if a query fails.
pub async fn listening_is_safe(
    y: &mut sqlx::PgConnection,
    x: &mut sqlx::PgConnection,
) -> Result<bool, sqlx::Error> {
    const PROCESS: &str = "SELECT pg_backend_pid()";
    for _ in 0..PROBE_ROUNDS {
        // A simple query, in one message: outside a transaction on purpose, so an unnamed
        // statement's two syncs could land on two servers (B264).
        let before: i32 = sqlx::Row::try_get(
            &sqlx::raw_sql(sqlx::AssertSqlSafe(PROCESS))
                .fetch_one(&mut *y)
                .await?,
            0,
        )?;
        let mut held = sqlx::Connection::begin(&mut *x).await?;
        let other: i32 = crate::query::query_scalar(PROCESS)
            .fetch_one(&mut *held)
            .await?;
        let after: i32 = crate::query::query_scalar(PROCESS)
            .fetch_one(&mut *y)
            .await?;
        held.rollback().await?;
        if other == before || after != before {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The Postgres notification channel a new command is announced on.
pub const COMMANDS_CHANNEL: &str = "schedr_commands";

/// The channel a named event posted through the API is announced on (decision 486): the
/// master's trigger loop looks at once. A lost one is found by the next tick's probe (the post
/// cleared its listeners' stored time).
pub const EVENTS_CHANNEL: &str = "schedr_events";

/// Notifications of new commands and posted named events (Postgres only): a dedicated
/// connection listening on [`COMMANDS_CHANNEL`] and [`EVENTS_CHANNEL`].
#[derive(Debug)]
pub struct CommandNotifications {
    listener: PgListener,
    /// The connection was lost and isn't listening again yet.
    lost: bool,
    again: Again,
}

/// Listening again on a lost connection, within a limit counted from the first try: a caller's
/// wait cut short (a tick) starts the connection over, never the limit (agy's review of B299: an
/// address that drops packets was tried forever, and never said so).
#[derive(Debug)]
pub(crate) struct Again {
    limit: Duration,
    until: Option<tokio::time::Instant>,
}

impl Again {
    pub(crate) const fn within(limit: Duration) -> Self {
        Self { limit, until: None }
    }

    /// Listens again on `listener`, its channels kept.
    pub(crate) async fn listen(&mut self, listener: &mut PgListener) -> Result<(), DbError> {
        let until = *self
            .until
            .get_or_insert_with(|| tokio::time::Instant::now() + self.limit);
        let outcome =
            tokio::time::timeout_at(until, listener.listen_all(std::iter::empty::<&str>())).await;
        self.until = None;
        Ok(outcome.map_err(|_| DbError::QueryTimeout(self.limit))??)
    }
}

/// What new commands and events wait to announce, and the task sending them (B322): see
/// [`Database::announce`].
#[derive(Debug, Default)]
pub(crate) struct Announcer {
    /// What waits to be sent: [`Self::COMMAND`], [`Self::TRIGGERS`], [`Self::WAITERS`].
    /// Shared with the task, which sends what is left after the database is gone too.
    pending: Arc<AtomicU8>,
    /// Wakes the task, started by the first announcement; dropped with the last clone of
    /// the database, which ends it. Started again if it ended while the database lives on
    /// (its runtime stopped): a closed channel would lose every later notification.
    wake: std::sync::Mutex<Option<tokio::sync::mpsc::Sender<()>>>,
}

impl Announcer {
    /// A new command ([`COMMANDS_CHANNEL`]).
    pub(crate) const COMMAND: u8 = 1;
    /// An event triggers wait for ([`EVENTS_CHANNEL`], `t`).
    pub(crate) const TRIGGERS: u8 = 2;
    /// An event waiting steps wait for ([`EVENTS_CHANNEL`], `w`).
    pub(crate) const WAITERS: u8 = 4;
}

/// What the announcing task works with.
struct Announcing {
    /// [`Announcer::pending`], not the announcer: the task mustn't keep the database's state
    /// alive.
    pending: Arc<AtomicU8>,
    /// How to connect: the pool's own settings.
    options: sqlx::postgres::PgConnectOptions,
    /// A connection of its own, kept between sends (see [`send`]), closed once idle as long
    /// as the pool closes its own.
    connection: Option<sqlx::PgConnection>,
    /// The pool's idle timeout, if it has one.
    idle: Option<Duration>,
    /// The query limit, connecting included.
    limit: Duration,
    #[cfg(any(test, feature = "testing"))]
    faults: Arc<crate::faults::Faults>,
    woken: tokio::sync::mpsc::Receiver<()>,
}

/// Sends what [`Database::announce`] marked until the database is gone (what it marked last
/// included): all marked since the last send, one notification per channel, in one
/// transaction (Postgres's lock taken once).
async fn announcing(mut task: Announcing) {
    loop {
        let woken = match (task.idle, task.connection.is_some()) {
            (Some(idle), true) => {
                let Ok(woken) = tokio::time::timeout(idle, task.woken.recv()).await else {
                    // Idle as long as the pool keeps none: closed, opened again when needed.
                    task.connection = None;
                    continue;
                };
                woken
            }
            _ => task.woken.recv().await,
        };
        if woken.is_none() {
            return;
        }
        let what = task.pending.swap(0, Ordering::SeqCst);
        if what == 0 {
            continue;
        }
        if let Err(error) = send(&mut task, what).await {
            // Only a wake-up: the master's next poll takes what it announced (at most its
            // round later).
            tracing::warn!(%error, "stored, its notification failed");
        }
    }
}

/// The notifications of `what` on the task's own connection, not the pool's: one waiting in
/// Postgres's lock, or cut off there, takes nothing from the requests, and a connection cut off
/// mid-commit and given back to the pool stays out of it until the commit ends. In a
/// transaction of their own (a pooler in transaction mode: B264), within the query limit,
/// connecting included. The connection is kept for the next send; one that fails is dropped,
/// closed, and a kept one failing (a pooler or the network closed it while idle) is replaced
/// once at once. Past the limit, not tried again: that would only stack connections in Postgres
/// behind the same lock, and the master polls anyway.
async fn send(task: &mut Announcing, what: u8) -> Result<(), DbError> {
    let events = match (
        what & Announcer::TRIGGERS != 0,
        what & Announcer::WAITERS != 0,
    ) {
        (true, true) => Some("tw"),
        (true, false) => Some("t"),
        (false, true) => Some("w"),
        (false, false) => None,
    };
    let commands = (what & Announcer::COMMAND != 0).then_some("");
    let sends = [(COMMANDS_CHANNEL, commands), (EVENTS_CHANNEL, events)];
    let limit = task.limit;
    let sent = async {
        #[cfg(any(test, feature = "testing"))]
        task.faults.before_notifying().await;
        if let Some(mut connection) = task.connection.take()
            && notify(&mut connection, &sends).await.is_ok()
        {
            task.connection = Some(connection);
            return Ok(());
        }
        let mut connection = sqlx::PgConnection::connect_with(&task.options).await?;
        notify(&mut connection, &sends).await?;
        task.connection = Some(connection);
        Ok::<_, sqlx::Error>(())
    };
    tokio::time::timeout(limit, sent)
        .await
        .map_err(|_| DbError::QueryTimeout(limit))?
        .map_err(DbError::from)
}

/// `sends`' notifications on `connection`, in one transaction (Postgres's lock taken once).
async fn notify(
    connection: &mut sqlx::PgConnection,
    sends: &[(&str, Option<&str>)],
) -> Result<(), sqlx::Error> {
    use sqlx::Connection as _;
    let mut transaction = connection.begin().await?;
    for &(channel, payload) in sends {
        if let Some(payload) = payload {
            crate::query::query("SELECT pg_notify($1, $2)")
                .bind(channel)
                .bind(payload)
                .execute(&mut *transaction)
                .await?;
        }
    }
    transaction.commit().await
}

/// What a notification announced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Notified {
    /// A new command ([`COMMANDS_CHANNEL`]).
    Command,
    /// A named event posted ([`EVENTS_CHANNEL`], decisions 486 and 487): whether it cleared
    /// triggers' looks (the trigger loop's), and waiting steps' (the round's).
    Event {
        /// Triggers waiting for its name.
        triggers: bool,
        /// Steps waiting for it.
        waiters: bool,
    },
}

impl CommandNotifications {
    /// Waits for the next notification. A lost connection is re-established (a notification
    /// sent meanwhile is lost; polling picks the command up, the probe the event).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the connection fails and can't be re-established;
    /// [`DbError::QueryTimeout`] if nothing answers within the query limit.
    pub async fn next(&mut self) -> Result<Notified, DbError> {
        // Reconnected here, not inside the read that finds it lost (B85).
        let received = if self.lost {
            None
        } else {
            self.listener.try_recv().await?
        };
        let Some(notification) = received else {
            self.lost = true;
            self.again.listen(&mut self.listener).await?;
            self.lost = false;
            // Commands may have come meanwhile.
            return Ok(Notified::Command);
        };
        Ok(if notification.channel() == EVENTS_CHANNEL {
            let payload = notification.payload();
            Notified::Event {
                triggers: payload.contains('t'),
                waiters: payload.contains('w'),
            }
        } else {
            Notified::Command
        })
    }

    /// Takes the notifications that already arrived, without waiting: one tick handles every
    /// pending command, so a burst needs one tick, not one per command. Returns whether an
    /// event was among them.
    pub async fn skip_arrived(&mut self) -> bool {
        let mut event = false;
        while !self.lost {
            match tokio::time::timeout(Duration::ZERO, self.listener.try_recv()).await {
                Ok(Ok(Some(notification))) => event |= notification.channel() == EVENTS_CHANNEL,
                Ok(Ok(None) | Err(_)) => self.lost = true,
                Err(_) => break,
            }
        }
        event
    }
}

/// Whether there is a connection to listen through ([`Database::checked_listener`]).
#[derive(Debug)]
pub(crate) enum Listening {
    /// SQLite: nothing to listen to.
    NotPostgres,
    /// `[database] notifications = false`.
    Off,
    /// The connection passes a pooler in transaction mode, through this setting's URL.
    Unsafe {
        /// `url` or `notifications_url`.
        through: &'static str,
    },
    /// A connection, checked.
    Ready(PgListener),
}

/// A pending command, as the master reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingCommand {
    /// Its ID.
    pub id: String,
    /// The command, or why its stored payload doesn't read (then it is rejected).
    pub command: Result<Command, String>,
    /// Who asked for it.
    pub requested_by: String,
    /// When.
    pub requested_at: Timestamp,
    /// Whether it was being applied when a round failed (see [`Database::mark_applying`]).
    pub applying: bool,
}

/// A command row, as the CLI and the UI read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandRecord {
    /// Its ID.
    pub id: String,
    /// Its kind (`trigger_run`, ...).
    pub kind: String,
    /// Where it stands.
    pub status: CommandStatus,
    /// Why it was rejected.
    pub reason: Option<String>,
    /// What it produced when applied (e.g. `{"run_id": ...}`).
    pub result: Option<serde_json::Value>,
    /// Who asked for it.
    pub requested_by: String,
    /// When.
    pub requested_at: Timestamp,
    /// When the master decided it.
    pub decided_at: Option<Timestamp>,
}

/// What [`Database::submit_command`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Submitted {
    /// Stored: the new command's ID.
    New(String),
    /// Sent before with this key: the command stored then, unchanged.
    Again(String),
    /// The key was used by the same person for another command: nothing stored.
    KeyTaken,
}

type RecordRow = (
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    String,
    String,
    Option<String>,
);

impl Database {
    /// Writes a command for the master; returns its ID.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn insert_command(
        &self,
        command: &Command,
        requested_by: &str,
        now: Timestamp,
    ) -> Result<String, DbError> {
        match self
            .submit_command(command, requested_by, None, now)
            .await?
        {
            Submitted::New(id) | Submitted::Again(id) => Ok(id),
            Submitted::KeyTaken => unreachable!("a command without a key is always new"),
        }
    }

    /// Writes a command for the master, once per `key` (the client's `Idempotency-Key`, B140):
    /// a request sent again after its answer was lost finds the command it stored, as long as
    /// the same person sends the same command with it.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails or the stored command doesn't read.
    pub async fn submit_command(
        &self,
        command: &Command,
        requested_by: &str,
        key: Option<&str>,
        now: Timestamp,
    ) -> Result<Submitted, DbError> {
        const INSERT: &str = "INSERT INTO commands \
            (id, kind, payload, requested_by, requested_at, request_key) \
            VALUES ($1{uuid}, $2, $3{json}, $4, $5{ts}, $6) \
            ON CONFLICT (requested_by, request_key) WHERE request_key IS NOT NULL DO NOTHING";
        const BY_KEY: &str = "SELECT id{text}, payload{text} FROM commands \
            WHERE requested_by = $1 AND request_key = $2";
        let id = Uuid::now_v7().to_string();
        let payload = to_json(command);
        let earlier: Option<(String, String)> = in_tx!(self, |tx, backend| {
            let inserted = crate::query::query(sql(backend, INSERT))
                .bind(&id)
                .bind(command.kind())
                .bind(&payload)
                .bind(requested_by)
                .bind(db_time(now))
                .bind(key)
                .execute(&mut *tx)
                .await?
                .rows_affected();
            if inserted == 1 {
                None
            } else {
                Some(
                    crate::query::query_as(sql(backend, BY_KEY))
                        .bind(requested_by)
                        .bind(key)
                        .fetch_one(&mut *tx)
                        .await?,
                )
            }
        });
        if let Some((earlier, stored)) = earlier {
            // The same command again (its payload names its kind), or another under its key.
            let stored: serde_json::Value = from_json("commands.payload", &stored)?;
            let sent: serde_json::Value = from_json("commands.payload", &payload)?;
            return Ok(if stored == sent {
                Submitted::Again(earlier)
            } else {
                Submitted::KeyTaken
            });
        }
        self.announce(Announcer::COMMAND);
        Ok(Submitted::New(id))
    }

    /// Announces what was stored already (Postgres, notifications on): `what` is
    /// [`Announcer::COMMAND`], [`Announcer::TRIGGERS`] or [`Announcer::WAITERS`], or several.
    /// The caller doesn't wait: Postgres sends notifying commits one at a time, behind a lock
    /// held through each one's flush, the master's slow ones too, and a request waiting there
    /// held its connection while others waited for one (B322). A task of the database's own
    /// sends what was announced since its last send, one notification per channel: a burst
    /// costs one wait. A notification failing or waiting past the query limit only delays it
    /// to the master's next poll, so it isn't an error (a retried request would store it
    /// twice).
    pub(crate) fn announce(&self, what: u8) {
        let Pool::Postgres(pool) = self.pool() else {
            return;
        };
        if what == 0 || !self.notifications().on {
            return;
        }
        let announcer = self.announcer();
        announcer.pending.fetch_or(what, Ordering::SeqCst);
        let mut wake = announcer
            .wake
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Full: a wake-up is waiting already, and takes what was just marked.
        if let Some(sender) = wake.as_ref()
            && !matches!(
                sender.try_send(()),
                Err(tokio::sync::mpsc::error::TrySendError::Closed(()))
            )
        {
            return;
        }
        let (sender, woken) = tokio::sync::mpsc::channel(1);
        tokio::spawn(announcing(Announcing {
            pending: announcer.pending.clone(),
            idle: pool.options().get_idle_timeout(),
            // Named, so `pg_stat_activity` tells it from the pool's.
            options: (*pool.connect_options())
                .clone()
                .application_name("schedr notifications"),
            connection: None,
            limit: self.query_timeout(),
            #[cfg(any(test, feature = "testing"))]
            faults: self.shared_faults(),
            woken,
        }));
        let _ = sender.try_send(());
        *wake = Some(sender);
    }

    /// Listens for new commands: notifications on Postgres, through `notifications_url` if
    /// set, else this database's own connections; `None` (the master polls) on SQLite, which
    /// has none, with notifications off, or when the connection it would listen through
    /// passes a pooler in transaction mode: there a `LISTEN` holds on to a server connection
    /// that the pooler lends to other clients, whose queries then fail on notifications they
    /// don't expect (B16). That is checked first ([`listening_is_safe`]); found, it says so
    /// and how to have notifications all the same.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the listening connection can't be opened or checked.
    pub async fn command_notifications(&self) -> Result<Option<CommandNotifications>, DbError> {
        let mut listener = match self.checked_listener().await? {
            Listening::NotPostgres => return Ok(None),
            Listening::Off => {
                tracing::info!(
                    "notifications off (`[database] notifications = false`): new commands are \
                     picked up by polling, every round"
                );
                return Ok(None);
            }
            Listening::Unsafe { through } => {
                tracing::warn!(
                    through,
                    "the connection the master would listen through passes a connection pooler \
                     in transaction mode (PgBouncer or similar), where listening breaks other \
                     connections: notifications off, new commands are picked up by polling, \
                     every round. For immediate commands set `[database] notifications_url` to \
                     a connection straight to Postgres; `notifications = false` silences this"
                );
                return Ok(None);
            }
            Listening::Ready(listener) => listener,
        };
        self.limited(self.query_timeout(), async {
            Ok(listener
                .listen_all([COMMANDS_CHANNEL, EVENTS_CHANNEL])
                .await?)
        })
        .await?;
        // [`CommandNotifications::next`] listens again itself.
        listener.eager_reconnect(false);
        Ok(Some(CommandNotifications {
            listener,
            lost: false,
            again: Again::within(self.query_timeout()),
        }))
    }

    /// A connection to listen through (Postgres's `LISTEN`), once it is checked not to pass a
    /// connection pooler in transaction mode ([`listening_is_safe`]); or why there is none.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the connection can't be opened or checked;
    /// [`DbError::QueryTimeout`] if the check can't finish in time (the database may only be
    /// slow: the caller polls and tries again later).
    pub(crate) async fn checked_listener(&self) -> Result<Listening, DbError> {
        let Pool::Postgres(pool) = self.pool() else {
            return Ok(Listening::NotPostgres);
        };
        let notifications = self.notifications();
        if !notifications.on {
            return Ok(Listening::Off);
        }
        let url = notifications.url.as_deref();
        let checked = self
            .limited(self.query_timeout() * PROBE_LIMITS, async {
                Ok(if let Some(url) = url {
                    let mut y = sqlx::PgConnection::connect(url).await?;
                    let mut x = sqlx::PgConnection::connect(url).await?;
                    listening_is_safe(&mut y, &mut x).await?
                } else {
                    // Guarded: a check cut short (its time up) closes them, never handing back
                    // `x` inside the transaction it was starting (B84).
                    let mut y = Starting::new(pool.acquire().await?);
                    let mut x = Starting::new(pool.acquire().await?);
                    let safe = listening_is_safe(y.conn(), x.conn()).await?;
                    y.completed();
                    x.completed();
                    safe
                })
            })
            .await;
        // A check that can't finish isn't a verdict: the database may only be slow (a pooler
        // with one server connection can't pass it either). The caller polls, and tries again
        // later (`Hub::with_listen_retry`).
        let safe = match checked {
            Ok(safe) => safe,
            Err(error @ DbError::QueryTimeout(_)) => {
                tracing::warn!(
                    %error,
                    "couldn't check whether a listening connection passes a connection pooler \
                     in transaction mode (the database answered too slowly): polling for now"
                );
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        if !safe {
            return Ok(Listening::Unsafe {
                through: if url.is_some() {
                    "notifications_url"
                } else {
                    "url"
                },
            });
        }
        // Limited too (B299): a direct address that drops packets held the master's loop for the
        // kernel's retries.
        let listener = self
            .limited(self.query_timeout(), async {
                Ok(match url {
                    Some(url) => PgListener::connect(url).await?,
                    None => PgListener::connect_with(pool).await?,
                })
            })
            .await?;
        Ok(Listening::Ready(listener))
    }

    /// The oldest `limit` pending commands, oldest first: a backlog is read a round's worth at
    /// a time, not whole each round (B52).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the query fails.
    pub async fn pending_commands(&self, limit: u32) -> Result<Vec<PendingCommand>, DbError> {
        const PENDING: &str = concat!(
            "SELECT id{text}, payload{text}, requested_by, \
            {ts<}requested_at{>ts}, {ts<}applying_at{>ts} ",
            pending_from!(),
            " ORDER BY requested_at, id LIMIT $1"
        );
        type Row = (String, String, String, String, Option<String>);
        if self.skipped(crate::probe::Check::Commands).await? {
            return Ok(Vec::new());
        }
        let rows: Vec<Row> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, PENDING))
                .bind(i64::from(limit))
                .fetch_all(pool)
                .await?
        });
        rows.into_iter()
            .map(|(id, payload, requested_by, requested_at, applying_at)| {
                Ok(PendingCommand {
                    id,
                    command: serde_json::from_str(&payload).map_err(|e| e.to_string()),
                    requested_by,
                    requested_at: parse_time("commands.requested_at", &requested_at)?,
                    applying: applying_at.is_some(),
                })
            })
            .collect()
    }

    /// Marks a pending command as being applied, before its first write: if its round fails
    /// before it is decided, the next one knows it may find its own work done (B7).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn mark_applying(&self, id: &str, now: Timestamp) -> Result<(), DbError> {
        const MARK: &str = "UPDATE commands SET applying_at = $1{ts} \
            WHERE id = $2{uuid} AND status = 'pending'";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, MARK))
                .bind(db_time(now))
                .bind(id)
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(())
    }

    /// Decides a pending command: `applied` with its result, or `rejected` with a reason.
    /// Returns whether it was still pending.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn decide_command(
        &self,
        id: &str,
        status: CommandStatus,
        reason: Option<&str>,
        result: Option<&serde_json::Value>,
        now: Timestamp,
    ) -> Result<bool, DbError> {
        const DECIDE: &str = "UPDATE commands SET status = $1, reason = $2, result = $3{json}, \
            decided_at = $4{ts} WHERE id = $5{uuid} AND status = 'pending'";
        let decided = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, DECIDE))
                .bind(
                    serde_json::to_value(status)
                        .ok()
                        .and_then(|v| v.as_str().map(str::to_owned)),
                )
                .bind(reason)
                .bind(result.map(to_json))
                .bind(db_time(now))
                .bind(id)
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(decided == 1)
    }

    /// Replaces an applied command's result: a connections command's, as its workers answer
    /// (the master the only writer, one answer at a time). Whether it was applied.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the update fails.
    pub async fn set_command_result(
        &self,
        id: &str,
        result: &serde_json::Value,
    ) -> Result<bool, DbError> {
        const SET: &str =
            "UPDATE commands SET result = $1{json} WHERE id = $2{uuid} AND status = 'applied'";
        let set = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, SET))
                .bind(to_json(result))
                .bind(id)
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(set == 1)
    }

    /// A command row by ID.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn command(&self, id: &str) -> Result<Option<CommandRecord>, DbError> {
        const ONE: &str = "SELECT id{text}, kind, status, reason, result{text}, requested_by, \
            {ts<}requested_at{>ts}, {ts<}decided_at{>ts} FROM commands WHERE id = $1{uuid}";
        let row: Option<RecordRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, ONE))
                .bind(id)
                .fetch_optional(pool)
                .await?
        });
        row.map(record).transpose()
    }

    /// The commands about a run, oldest first: those naming it (cancel it, cancel or retry one
    /// of its tasks), the trigger that made it (its result names it) and a pause that cancelled
    /// it (its result lists it). `run_id` as schedr writes IDs (lowercase).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn run_commands(&self, run_id: &RunId) -> Result<Vec<CommandRecord>, DbError> {
        const OF_RUN: &str = "SELECT id{text}, kind, status, reason, result{text}, \
            requested_by, {ts<}requested_at{>ts}, {ts<}decided_at{>ts} FROM commands \
            WHERE payload ->> 'run_id' = $1 OR result ->> 'run_id' = $1 \
            OR (kind = 'pause_dag' AND result{text} LIKE $2) \
            ORDER BY requested_at, commands.id";
        let rows: Vec<RecordRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, OF_RUN))
                .bind(run_id)
                // A UUID has no `%` or `_`; quoted, it is one element of `cancelled_runs`.
                .bind(format!("%\"{run_id}\"%"))
                .fetch_all(pool)
                .await?
        });
        rows.into_iter().map(record).collect()
    }

    /// Marks every job still `running` in a connections command's result `lost`, with
    /// `why`: at a master's start, the answers to an earlier master's jobs never come. How
    /// many commands it changed.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a query fails or stored data doesn't read.
    pub async fn connections_commands_lost(&self, why: &str) -> Result<usize, DbError> {
        const RUNNING: &str = "SELECT id{text}, kind, status, reason, result{text}, \
            requested_by, {ts<}requested_at{>ts}, {ts<}decided_at{>ts} FROM commands \
            WHERE status = 'applied' AND kind IN ('check_connections', 'test_connection') \
            AND result{text} LIKE '%\"running\"%'";
        let rows: Vec<RecordRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, RUNNING))
                .fetch_all(pool)
                .await?
        });
        let mut changed = 0;
        for row in rows {
            let command = record(row)?;
            let Some(mut result) = command.result else {
                continue;
            };
            let mut lost = false;
            let jobs = result
                .get_mut("jobs")
                .and_then(serde_json::Value::as_array_mut);
            for job in jobs.into_iter().flatten() {
                if job.get("state").and_then(serde_json::Value::as_str) == Some("running") {
                    job["state"] = "lost".into();
                    job["reason"] = why.into();
                    lost = true;
                }
            }
            if lost && self.set_command_result(&command.id, &result).await? {
                changed += 1;
            }
        }
        Ok(changed)
    }
}

fn record(row: RecordRow) -> Result<CommandRecord, DbError> {
    let (id, kind, status, reason, result, requested_by, requested_at, decided_at) = row;
    Ok(CommandRecord {
        id,
        kind,
        status: from_name("commands.status", status)?,
        reason,
        result: result
            .map(|r| from_json("commands.result", &r))
            .transpose()?,
        requested_by,
        requested_at: parse_time("commands.requested_at", &requested_at)?,
        decided_at: decided_at
            .map(|t| parse_time("commands.decided_at", &t))
            .transpose()?,
    })
}
