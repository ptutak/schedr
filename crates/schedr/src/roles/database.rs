//! Reaching the database at a role's start and waiting for its schema.

use super::{
    AppError, Backend, Config, Database, Duration, SchemaStatus, describe_status, redact_password,
    until, watch,
};

/// Connects to the database of the master or the webserver, whatever its schema:
/// `[database] url` is required, SQLite is for one host (it warns).
///
/// # Errors
///
/// [`AppError::NoDatabase`] without a URL; [`AppError::Db`] if it can't be reached.
pub async fn connect_database(config: &Config, role: &str) -> Result<Database, AppError> {
    let url = config.database.url.as_deref().ok_or(AppError::NoDatabase)?;
    let db = Database::connect_prepared(
        url,
        config.timings.query_timeout,
        config.database.prepared_statements,
    )
    .await?
    .with_notifications(
        config.database.notifications,
        config.database.notifications_url.clone(),
    )
    .with_dag_versions_cached(config.limits.dag_versions_cached);
    if db.backend() == Backend::Sqlite {
        tracing::warn!(
            "schedr {role} on SQLite: every role must run on this host, on a local disk; \
             use Postgres for anything distributed"
        );
    }
    tracing::info!(database = %redact_password(url), "schedr {role}: database ready");
    Ok(db)
}

/// How often a webserver checks again for a schema it can use.
pub const SCHEMA_RETRY: Duration = Duration::from_secs(5);

/// Waits until `db`'s schema is usable by this binary, checking every `retry` and saying what
/// it waits for whenever that changes (the database unreachable, then a schema to migrate, …;
/// the master, or `schedr db migrate`, migrates it), so a webserver started before the
/// migration serves once it is done instead of failing.
///
/// # Errors
///
/// [`AppError::BadArgument`] for an earlier schedr's schema, which no migration makes usable.
pub async fn wait_for_schema(
    db: &Database,
    (role, place): (&str, &str),
    retry: Duration,
) -> Result<(), AppError> {
    const AGAIN: Duration = Duration::from_mins(1);
    let mut said: Option<(String, tokio::time::Instant)> = None;
    loop {
        let (waiting, error) = match db.schema_status().await {
            Ok(status) if status.is_usable() => return Ok(()),
            Ok(status @ SchemaStatus::Modified { .. }) => return Err(modified(&status)),
            Ok(status) => (describe_status(&status), false),
            // Codes only: the server's text may name the user (the review of M5.1q).
            Err(error) if error.is_transient() => {
                (format!("unreadable ({})", error.waiting_reason()), true)
            }
            // A setting that won't work (a password changed meanwhile) exits, as at connecting.
            Err(error) => return Err(AppError::Db(error)),
        };
        let now = tokio::time::Instant::now();
        // Said again when it changes, and an error every minute while it lasts.
        if said.as_ref().is_none_or(|(before, at)| {
            *before != waiting || (error && now.duration_since(*at) >= AGAIN)
        }) {
            let line = format!(
                "schedr {role}: the database schema at {place} is {waiting}; waiting for it \
                 (checked every {} s)",
                retry.as_secs()
            );
            if error {
                tracing::warn!("{line}");
            } else {
                tracing::info!("{line}");
            }
            said = Some((waiting, now));
        }
        tokio::time::sleep(retry).await;
    }
}

/// `attempt`'s output once the database at `url` answers: while it fails because the database
/// can't be reached for now ([`schedr_db::DbError::is_transient`]: down, starting, busy, a time
/// limit), tried again every `retry`. A role starting before its database waits for it instead
/// of exiting (the user, 2026-11-15, after B247); a wrong host or port fails the same way, so the
/// warning names where it looks (the host and port, or the file: never the user or password)
/// and why (codes only), at once and again every minute while it waits. `None` once a shutdown
/// is asked for, before or during a try.
///
/// # Errors
///
/// `attempt`'s error when it isn't transient (a wrong URL, password or TLS setting).
pub async fn once_reached<T, F, Fut>(
    (role, url): (&str, &str),
    retry: Duration,
    mut stop: watch::Receiver<u32>,
    mut attempt: F,
) -> Result<Option<T>, AppError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, AppError>>,
{
    const AGAIN: Duration = Duration::from_mins(1);
    let place = schedr_db::database_place(url);
    let mut said: Option<(String, tokio::time::Instant)> = None;
    loop {
        // A shutdown asked for before or during a try ends the wait: a try can stall (a
        // schema read on a connection that went quiet) as long as the database lets it.
        if *stop.borrow_and_update() > 0 {
            return Ok(None);
        }
        let tried = tokio::select! {
            tried = attempt() => tried,
            () = until(stop.clone()) => return Ok(None),
        };
        let error = match tried {
            Ok(done) => {
                if said.is_some() {
                    tracing::info!("schedr {role}: the database at {place} answers");
                }
                return Ok(Some(done));
            }
            Err(AppError::Db(error)) if error.is_transient() => error,
            Err(error) => return Err(error),
        };
        let why = error.waiting_reason();
        let now = tokio::time::Instant::now();
        if said
            .as_ref()
            .is_none_or(|(before, at)| *before != why || now.duration_since(*at) >= AGAIN)
        {
            tracing::warn!(
                "schedr {role}: can't reach the database at {place} ({why}); trying again every \
                 {} s. If the host or port is wrong, correct `[database] url`",
                retry.as_secs_f64()
            );
            said = Some((why, now));
        }
        tokio::select! {
            () = tokio::time::sleep(retry) => {}
            () = until(stop.clone()) => return Ok(None),
        }
    }
}

/// The error for an earlier schedr's schema (B236), which no migration makes usable.
pub(super) fn modified(status: &SchemaStatus) -> AppError {
    AppError::BadArgument(format!(
        "the database schema is {}",
        describe_status(status)
    ))
}
