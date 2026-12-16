//! The master's lease: taken, led under, and held to migrate.

use super::{
    AppError, Database, Duration, Leadership, LeaseLost, Renewal, SchemaStatus, describe_status,
    modified, once_reached, until, watch,
};

/// Waits for the master's lease (see [`Leadership::take`]) as `holder` (a new incarnation of
/// the master of `role`: [`crate::node::new_master_id`]), logging once that it waits as a
/// standby.
pub async fn take_lease(
    db: Database,
    period: Duration,
    role: &'static str,
    holder: String,
) -> Leadership {
    Leadership::take(db, holder, period, move || {
        tracing::info!("schedr {role}: another master holds the lease; waiting as a standby");
    })
    .await
}

/// The master's lease, being taken (see [`take_lease`]).
pub type LeaseFuture = std::pin::Pin<Box<dyn Future<Output = Result<Leadership, AppError>> + Send>>;

/// The master's lease for `role` (`master` or `standalone`), being taken while the role's
/// other parts start when the schema is usable; else, with `--migrate`, taken now (a standby
/// waits) and the schema migrated by its holder; taken as `holder` (the master's ID). `None`
/// when a shutdown is asked for while waiting. With `--migrate`, `[database] change_notifications` is applied by the holder.
///
/// # Errors
///
/// [`AppError::BadArgument`] for a schema to migrate without `--migrate`, as
/// [`migrate_holding`], or [`AppError::Db`] if the schema can't be read; the lease future
/// fails (the lease released) when the switch can't be applied to an up-to-date schema.
pub async fn lead(
    db: &Database,
    url: &str,
    (period, migrate, change_notifications): (Duration, bool, bool),
    (shutdown, retry): (watch::Receiver<u32>, Duration),
    (role, holder): (&'static str, String),
) -> Result<Option<LeaseFuture>, AppError> {
    // Read again while the database can't be reached (`retry` apart), as when connecting.
    let read = once_reached((role, url), retry, shutdown.clone(), || async {
        Ok(db.schema_status().await?)
    });
    let Some(status) = read.await? else {
        return Ok(None);
    };
    if status.is_usable() {
        let db = db.clone();
        return Ok(Some(Box::pin(async move {
            let mut lead = take_lease(db.clone(), period, role, holder).await;
            // `--migrate` on an up-to-date schema: the switch only, holding the lease; failing
            // as a migration does.
            if migrate
                && let Err(error) = while_holding(
                    &mut lead,
                    apply_change_notifications(&db, change_notifications),
                )
                .await
            {
                lead.release().await;
                return Err(error);
            }
            Ok(lead)
        })));
    }
    if let SchemaStatus::Modified { .. } = status {
        return Err(modified(&status));
    }
    if !migrate {
        return Err(AppError::BadArgument(format!(
            "the database schema is {}, or start {role} with `--migrate`",
            describe_status(&status)
        )));
    }
    let lease = take_lease(db.clone(), period, role, holder);
    let Some(lead) = until_stopped(lease, shutdown).await else {
        return Ok(None);
    };
    let lead = migrate_holding(lead, &unlimited(url, db).await?, change_notifications).await?;
    Ok(Some(Box::pin(std::future::ready(Ok(lead)))))
}

/// `work`'s output, or `None` once a shutdown is asked for.
pub async fn until_stopped<T>(
    work: impl Future<Output = T>,
    stop: watch::Receiver<u32>,
) -> Option<T> {
    tokio::select! {
        done = work => Some(done),
        () = until(stop) => None,
    }
}

/// `schedr db migrate`: migrates the database at `url` holding the master's lease, so no master
/// runs on the schema meanwhile and no other migration runs at once (sqlx's own lock is a
/// session lock, which a pooler in transaction mode doesn't keep). Refused while a master
/// holds it, unless `wait`.
///
/// # Errors
///
/// [`AppError::BadArgument`] when a master holds the lease (and not `wait`), else as
/// [`migrate_holding`].
pub async fn migrate_leased(
    url: &str,
    query_timeout: Duration,
    (period, wait): (Duration, bool),
    change_notifications: bool,
) -> Result<(), AppError> {
    let db = Database::connect_with_timeout(url, query_timeout).await?;
    let unlimited = unlimited(url, &db).await?;
    let holder = format!("migrate-{}", uuid::Uuid::now_v7());
    let lead = if wait {
        Leadership::take(db, holder, period, || {
            tracing::info!("a master holds the database's lease; waiting for it");
        })
        .await
    } else {
        Leadership::try_take(db, holder, period)
            .await?
            .ok_or_else(|| {
                AppError::BadArgument(
                    "a master holds the database's lease: stop it first, or wait for it with \
                 `schedr db migrate --wait`"
                        .to_owned(),
                )
            })?
    };
    let lead = migrate_holding(lead, &unlimited, change_notifications).await?;
    lead.release().await;
    Ok(())
}

/// The database at `url` without a query limit, for a migration (a long one must finish);
/// `limited` itself in memory, where another connection would be another database.
///
/// # Errors
///
/// [`AppError::Db`] if it can't be connected to.
pub async fn unlimited(url: &str, limited: &Database) -> Result<Database, AppError> {
    if url.contains(":memory:") {
        Ok(limited.clone())
    } else {
        Ok(Database::connect(url).await?)
    }
}

/// Migrates `db` (see [`unlimited`]) while holding `lead`, renewing it as the migration runs.
///
/// # Errors
///
/// [`AppError::Db`] if the migration fails (the lease given back), [`AppError::BadArgument`]
/// if another master took the lease over meanwhile.
pub async fn migrate_holding(
    mut lead: Leadership,
    db: &Database,
    change_notifications: bool,
) -> Result<Leadership, AppError> {
    // sqlx would refuse it too, without saying what to do (B236).
    if let Ok(status @ SchemaStatus::Modified { .. }) = db.schema_status().await {
        lead.release().await;
        return Err(modified(&status));
    }
    let applied = async {
        while_holding(&mut lead, async {
            db.migrate_as_lease_holder().await.map_err(AppError::from)
        })
        .await?;
        while_holding(
            &mut lead,
            apply_change_notifications(db, change_notifications),
        )
        .await
    }
    .await;
    // Failing, the lease given back at once: a retry, or a master, needn't wait for it to
    // expire.
    if let Err(error) = applied {
        lead.release().await;
        return Err(error);
    }
    Ok(lead)
}

/// Runs `work` while renewing the lease, as a migration's holder must (B204: a switch of
/// `change_notifications` waiting on a lock let the lease lapse): [`LeaseLost`] when another
/// master took it over, or its time ran out with renewals failing (the database not
/// answering this master: another may take it), meanwhile or by the time `work` ended.
///
/// # Errors
///
/// What `work` returns, or [`AppError::BadArgument`] with [`LeaseLost`].
pub(super) async fn while_holding<T>(
    lead: &mut Leadership,
    work: impl Future<Output = Result<T, AppError>>,
) -> Result<T, AppError> {
    tokio::pin!(work);
    loop {
        tokio::select! {
            done = &mut work => {
                let value = done?;
                return still_held(lead).await.map(|()| value);
            }
            () = tokio::time::sleep(lead.period() / 3) => still_held(lead).await?,
        }
    }
}

/// Renews the lease: [`LeaseLost`] when it was taken over, or is no longer held in time (a
/// failed renewal past the last one's period: B204's review).
pub(super) async fn still_held(lead: &mut Leadership) -> Result<(), AppError> {
    let held = match lead.renew(std::time::Instant::now()).await {
        Renewal::Held => true,
        Renewal::TakenOver => false,
        // Not renewed: held while the last renewal's time lasts, no longer.
        Renewal::Failed => lead.leads(std::time::Instant::now()),
    };
    if !held {
        return Err(AppError::BadArgument(LeaseLost.to_string()));
    }
    Ok(())
}

/// Turns the database's change triggers on or off as `[database] change_notifications` says
/// (decision 38A'), logging a change; done where migrations are, holding the master's lease.
///
/// # Errors
///
/// [`AppError::Db`] if the statements fail.
pub async fn apply_change_notifications(db: &Database, on: bool) -> Result<(), AppError> {
    if db.set_change_notifications(on).await? {
        tracing::info!(
            "the database's change notifications turned {} (`[database] change_notifications`)",
            if on { "on" } else { "off" }
        );
    }
    Ok(())
}
