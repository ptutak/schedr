//! The master role.

use super::{
    ApiTimings, AppError, Config, CoreError, Database, Duration, Health, Hub, Leadership,
    MasterCore, MasterIdentity, MasterMetrics, MasterOutbox, Observed, Ops, ProblemKind, Problems,
    Protocol, Registry, Sender, Settings, SocketAddr, Starting, TcpListener, Tls, check_timeouts,
    connect_database, heartbeat_master, incoming, lead, links_text, listen, masked, master_outbox,
    master_settings, new_master_id, once_reached, role_tls, start_ops, stop_on_signal, until,
    watch, watch_tls, worker_identity,
};

/// Starts the notification sender, unless `outbox` keeps them (`dags test`). Its HTTP client
/// is built there, off the way to ready (loading TLS roots takes a while).
pub(super) fn spawn_sender(
    hub: &Hub,
    (db, metrics): (Database, MasterMetrics),
    outbox: MasterOutbox,
    stop: watch::Receiver<u32>,
) {
    if !outbox.deliver {
        return;
    }
    let hub = hub.clone();
    tokio::spawn(async move {
        match Sender::new(db, outbox.settings, metrics, outbox.backoff) {
            Ok(sender) => {
                let sender = sender.with_per_pass(outbox.per_pass);
                hub.run_sender(sender, outbox.poll, until(stop)).await;
            }
            Err(error) => tracing::error!(%error, "notifications can't be sent"),
        }
    });
}

/// Serves the master: its gRPC service on `listener` (over mTLS with `tls`) and its loop,
/// until `stop`, once `leadership` has taken the lease (a standby waits there).
///
/// # Errors
///
/// [`AppError`] if the gRPC server fails, the lease can't be taken, or another master took it
/// over.
#[expect(clippy::too_many_arguments, reason = "the parts of one role, named")]
pub async fn serve_master(
    db: Database,
    settings: Settings,
    (tick, problems, api, outbox): (Duration, Problems, ApiTimings, MasterOutbox),
    listener: TcpListener,
    (tls, identity): (Option<Tls>, Option<schedr_master::service::WorkerIdentity>),
    leadership: impl Future<Output = Result<Leadership, AppError>>,
    observed: Observed<'_, MasterMetrics>,
    stop: watch::Receiver<u32>,
) -> Result<(), AppError> {
    // Nothing of the master's before the lease: a standby waits here, its readiness
    // "starting".
    let leadership = tokio::select! {
        taken = leadership => taken?,
        () = until(stop.clone()) => return Ok(()),
    };
    tracing::info!(
        epoch = leadership.epoch(),
        holder = leadership.holder(),
        "schedr master: leading (the lease is this master's)"
    );
    let connections = incoming(listener, tls, Protocol::Grpc, settings.timings.accept_retry)
        .map_err(|e| AppError::BadArgument(format!("gRPC server: {e}")))?;
    let listen_retry = settings.listen_retry;
    let retention = settings.retention;
    let sampling = (settings.samples, settings.with_webserver);
    let (notifications, retry) = match db.command_notifications().await {
        Ok(notifications) => (notifications, false),
        Err(error) => {
            tracing::warn!(
                %error,
                "can't listen for commands; polling every tick, trying again in {} min",
                listen_retry.as_secs() / 60
            );
            problems.set(
                ProblemKind::Notifications,
                false,
                format!("it can't listen for commands ({error}): polling"),
            );
            (None, true)
        }
    };
    let task_api = task_api(&leadership, &api, &settings);
    // Its writes through the lease: refused once another master took it over.
    let sending = (leadership.fenced_db(), observed.metrics.clone());
    let mut hub = Hub::new(
        MasterCore::new(leadership.fenced_db(), settings)
            .with_problems(problems.clone())
            .with_metrics(observed.metrics)
            .with_task_api(std::sync::Arc::new(task_api))
            .with_notifications(outbox.settings.clone()),
    )
    .with_refresh_limit(observed.health.stall() / 2)
    .with_epoch(leadership.epoch())
    .with_problems(problems)
    .with_worker_identity(identity);
    if retry {
        hub = hub.with_listen_retry(listen_retry);
    }
    observed.health.watch_loop("scheduling loop", hub.beat());
    let restored = hub.restore().await.map_err(|e| match e {
        CoreError::Db(db) => AppError::Db(db),
        other => AppError::BadArgument(format!("can't read the worker registry: {other}")),
    })?;
    if restored > 0 {
        tracing::info!(
            restored,
            "workers restored as disconnected; their leases start once a deposed master can no \
             longer answer them"
        );
    }
    observed.ready.ready();
    tokio::spawn(ready_while_leading(observed.ready.clone(), hub.leading()));
    spawn_sender(&hub, sending, outbox, stop.clone());
    tokio::spawn({
        let (hub, stop) = (hub.clone(), stop.clone());
        async move { hub.run_retention(retention, until(stop)).await }
    });
    tokio::spawn({
        let (hub, stop) = (hub.clone(), stop.clone());
        let own = (crate::node::process_id().to_owned(), sampling.1);
        async move { hub.run_samples(sampling.0, own, until(stop)).await }
    });
    let grpc = tonic::transport::Server::builder()
        .add_service(hub.service())
        .serve_with_incoming_shutdown(connections, until(stop.clone()));
    let master_loop = hub.run_leading(tick, notifications, leadership, until(stop));
    tokio::pin!(grpc, master_loop);
    // The server ends first only by failing (both end together on `stop`): the role must
    // then end too, not go on with a loop no worker can reach.
    tokio::select! {
        result = &mut grpc => {
            result.map_err(|e| AppError::BadArgument(format!("gRPC server: {e}")))?;
            // Stopped (the server ends cleanly only on `stop`): the loop ends on the same stop
            // and gives the lease up. Awaited, or the process could exit first and the next
            // start wait the lease out as a standby.
            master_loop.await.map_err(|lost| AppError::BadArgument(lost.to_string()))
        }
        ended = &mut master_loop => {
            // The workers' streams ended, or the server's graceful shutdown waits for them
            // forever (B200).
            hub.close_streams();
            ended.map_err(|lost| AppError::BadArgument(lost.to_string()))?;
            grpc.await.map_err(|e| AppError::BadArgument(format!("gRPC server: {e}")))
        }
    }
}

/// Keeps a master `ready` only while it leads (B165): a paused master, or one whose lease was
/// taken over, gets no new workers from a Service, as a standby gets none. Ends with its hub.
pub(super) async fn ready_while_leading(ready: Starting, mut leading: watch::Receiver<bool>) {
    loop {
        ready.set(*leading.borrow_and_update());
        if leading.changed().await.is_err() {
            break;
        }
    }
}

/// `schedr master`: the gRPC service and the loop, until Ctrl-C or SIGTERM.
///
/// # Errors
///
/// As [`connect_database`], [`lead`], [`listen`] and [`serve_master`].
pub async fn master(config: &Config, migrate: bool) -> Result<(), AppError> {
    let stop = stop_on_signal();
    let tls = role_tls(config)?;
    check_timeouts(config)?;
    let outbox = master_outbox(config, &std::env::vars().collect())?;
    let health = Health::new(config.timings.loop_stall_timeout);
    let ready = health.starting("master");
    let metrics = MasterMetrics::default();
    let mut registry = Registry::default();
    metrics.register(registry.sub_registry_with_prefix("schedr"));
    start_ops(config, "master", Ops::new(registry, health.clone()), &stop).await?;
    let retry = config.timings.schema_retry;
    let url = config.database.url.as_deref().unwrap_or_default();
    let connected = once_reached(("master", url), retry, stop.clone(), || {
        connect_database(config, "master")
    });
    let Some(db) = connected.await? else {
        return Ok(());
    };
    let period = (
        config.timings.lease_period,
        migrate,
        config.database.change_notifications,
    );
    // Its row on the Deployments page, from now on: a standby's too.
    let problems = Problems::default();
    let identity = MasterIdentity {
        master_id: new_master_id(),
        config: masked(config),
        problems: problems.clone(),
        heartbeat: config.timings.node_heartbeat,
        row_kept: config.timings.node_row_kept,
    };
    let master_id = identity.master_id.clone();
    tokio::spawn(heartbeat_master(db.clone(), identity, stop.clone()));
    let Some(leadership) = lead(
        &db,
        url,
        period,
        (stop.clone(), retry),
        ("master", master_id),
    )
    .await?
    else {
        return Ok(());
    };
    let address = SocketAddr::new(config.master.bind, config.master.grpc_port);
    let listener = listen(address).await?;
    let bound = listener.local_addr().unwrap_or(address);
    tracing::info!(
        "schedr master: gRPC on {bound} ({})",
        links_text(tls.as_ref())
    );
    watch_tls(tls.as_ref(), config, &stop);
    // Boxed: the role's future is large.
    Box::pin(serve_master(
        db,
        master_settings(config),
        (
            config.timings.tick_interval,
            problems,
            ApiTimings::of(config),
            outbox,
        ),
        listener,
        (tls, worker_identity(config)),
        leadership,
        Observed {
            metrics,
            health: &health,
            ready,
        },
        stop,
    ))
    .await
}

/// Tasks' requests to the API (M4.11h): answered in one message to their worker, with room
/// for its envelope; fenced as the master's writes, so a call checked before another master
/// took over writes nothing after (Codex's review). Its API takes what the webserver's does:
/// both from `api`.
pub(super) fn task_api(
    leadership: &Leadership,
    api: &ApiTimings,
    settings: &Settings,
) -> crate::task_api::RouterTaskApi {
    crate::task_api::RouterTaskApi::new(
        leadership.fenced_db(),
        api,
        settings.max_message_size.saturating_sub(4096),
    )
}
