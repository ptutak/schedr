//! The webserver role: the API and the mailbox port.

use super::{
    ApiMetrics, ApiState, ApiTimings, AppError, Auth, AuthMode, Config, Database, Duration, Health,
    HttpLogSource, LOCAL_DEPLOYMENT, LocalUi, NodeView, Observed, Ops, Protocol, Registry,
    TcpListener, Tls, TlsMode, auth_timings, check_timeouts, check_ui_port, connect_database,
    incoming, links_text, listen, masked, no_auth_warning, once_reached, role_auth, role_tls,
    router, served, start_ops, stop_on_signal, until, until_stopped, wait_for_schema, watch,
    watch_tls, webserver_node,
};

/// Serves the REST API on `listener` until `stop`, reading task logs from workers (over mTLS
/// with `tls`), showing this webserver as `node` (`GET /api/v1/deployment`); with `ui`, the
/// web UI too, at `/`, calling this API in process.
///
/// # Errors
///
/// [`AppError::BadArgument`] if the HTTP server fails.
pub async fn serve_api(
    db: Database,
    (auth, timings, node): (Auth, ApiTimings, NodeView),
    (listener, ui_port, mailbox): (TcpListener, Option<TcpListener>, Option<Mailbox>),
    tls: Option<Tls>,
    ui: Option<LocalUi>,
    observed: Observed<'_, ApiMetrics>,
    stop: watch::Receiver<u32>,
) -> Result<(), AppError> {
    // Its pages ask the person to sign in: the UI's token opens only the API.
    let ui_auth = auth.without_ui_token();
    let ui_config = node.config.clone();
    // Its UI runs in this process: drawn inside it.
    let (ui_process, ui_host) = (node.process_id.clone(), node.host.clone());
    let state = ApiState::new(db, None)
        .with_auth(auth)
        .with_event_timings(timings.events)
        .with_refresh(timings.refresh)
        .with_node(node)
        .with_usage(schedr_agent::memory::this_node)
        .with_logs(std::sync::Arc::new(
            HttpLogSource::new(tls.clone())
                .with_timeouts(timings.worker_connect, timings.worker_request),
        ))
        .with_connection_test_timeout(timings.connection_test)
        .with_heartbeat_interval(timings.heartbeat)
        .with_max_event_size(timings.max_event_size)
        .with_limits(timings.limits, timings.cache)
        .with_messages(timings.messages.clone())
        .with_parcels(timings.parcels.clone())
        .with_metrics(observed.metrics);
    observed.ready.ready();
    let mailbox_routes = schedr_api::messages::mailbox_router(state.clone());
    let api = router(state);
    let app = match ui {
        Some(local) => {
            let client = schedr_client::Client::new(
                schedr_client::RouterTransport::new(api.clone()),
                schedr_client::POLL_INTERVAL,
                timings.command_wait,
            );
            let deployments = vec![schedr_ui::Deployment {
                name: LOCAL_DEPLOYMENT.to_owned(),
                client,
                proof: "in process",
            }];
            // One port: its pages sign in as its API does (`[webserver.auth]`).
            api.clone().merge(schedr_ui::router(schedr_ui::Ui {
                deployments,
                postmen: Vec::new(),
                docs_dir: local.docs_dir,
                timings: local.timings,
                auth: ui_auth,
                config: ui_config,
                process_id: ui_process,
                host: ui_host,
            }))
        }
        None => api.clone(),
    };
    let http = |e: std::io::Error| AppError::BadArgument(format!("HTTP server: {e}"));
    let public = served(
        axum::serve(listener, app).with_graceful_shutdown(until(stop.clone())),
        stop.clone(),
        timings.requests_grace,
    );
    // The UI port: the same API, its requests marked proven (decision 36): in `app` mode only
    // `schedr ui`'s certificate gets through the handshake; in `mesh` mode
    // (`ui_port_in_mesh`) the mesh's policy lets only `schedr ui` reach it (40A).
    let ui_server = match ui_port {
        Some(ui_listener) => {
            let proven = api.layer(axum::middleware::map_request(
                |mut request: axum::extract::Request| async move {
                    request.extensions_mut().insert(schedr_api::auth::ProvenUi);
                    request
                },
            ));
            let connections =
                incoming(ui_listener, tls.clone(), Protocol::Ui, timings.accept_retry)
                    .map_err(http)?;
            Some(served(
                axum::serve(connections, proven).with_graceful_shutdown(until(stop.clone())),
                stop.clone(),
                timings.requests_grace,
            ))
        }
        None => None,
    };
    // The mailbox port (decision note 58): the outbox and inbox for `schedr-postman` alone.
    let mailbox_server = mailbox.map(|mailbox| {
        serve_mailbox(
            mailbox,
            mailbox_routes,
            (timings.accept_retry, timings.requests_grace),
            stop,
        )
    });
    let ui_server = async {
        match ui_server {
            Some(server) => server.await,
            None => Ok(()),
        }
    };
    let mailbox_server = async {
        match mailbox_server {
            Some(server) => server.await,
            None => Ok(()),
        }
    };
    tokio::try_join!(public, ui_server, mailbox_server).map_err(http)?;
    Ok(())
}

/// Serves `routes` on `mailbox`'s port until `stop`, each request proven the postman's as its
/// proof says: by the handshake (mTLS), by the mesh, or by its token.
pub(super) async fn serve_mailbox(
    Mailbox { listener, proof }: Mailbox,
    routes: axum::Router,
    (accept_retry, grace): (Duration, Duration),
    stop: watch::Receiver<u32>,
) -> std::io::Result<()> {
    let (tls, routes) = match proof {
        MailboxProof::Certificate(tls) => (Some(tls), proven_postman(routes)),
        MailboxProof::Mesh => (None, proven_postman(routes)),
        MailboxProof::Token(token) => (
            None,
            routes.layer(axum::middleware::map_request(
                move |mut request: axum::extract::Request| {
                    let proven = schedr_api::auth::postman_token_matches(&token, request.headers());
                    async move {
                        if proven {
                            request
                                .extensions_mut()
                                .insert(schedr_api::auth::ProvenPostman);
                        }
                        request
                    }
                },
            )),
        ),
    };
    let connections = incoming(listener, tls, Protocol::Postman, accept_retry)?;
    served(
        axum::serve(connections, routes).with_graceful_shutdown(until(stop.clone())),
        stop,
        grace,
    )
    .await
}

/// How a webserver's mailbox port proves its caller is `schedr-postman` (decision note 58).
#[derive(Debug, Clone)]
pub enum MailboxProof {
    /// mTLS (`[tls] mode = "app"`) with this material: only a certificate naming
    /// `[tls] postman_name` gets through the handshake.
    Certificate(Tls),
    /// The mesh's policy (`[webserver] mailbox_port_in_mesh`): plain HTTP, every request
    /// trusted to be the postman's.
    Mesh,
    /// Its token (`[webserver] mailbox_token_file`): plain HTTP, a request presenting it is the
    /// postman's.
    Token(schedr_api::auth::UiToken),
}

/// A webserver's mailbox port: its listener, and how it proves the postman.
#[derive(Debug)]
pub struct Mailbox {
    /// The port's listener.
    pub listener: TcpListener,
    /// How a request on it is proven the postman's.
    pub proof: MailboxProof,
}

/// `routes` with every request marked proven the postman's (by the port it came through).
pub(super) fn proven_postman(routes: axum::Router) -> axum::Router {
    routes.layer(axum::middleware::map_request(
        |mut request: axum::extract::Request| async move {
            request
                .extensions_mut()
                .insert(schedr_api::auth::ProvenPostman);
            request
        },
    ))
}

/// `schedr webserver`: the REST API, until Ctrl-C or SIGTERM.
///
/// # Errors
///
/// As [`connect_database`], [`listen`] and [`serve_api`]. A schema it can't use yet is waited
/// for (see [`wait_for_schema`]), not ready meanwhile.
pub async fn webserver(config: &Config) -> Result<(), AppError> {
    let stop = stop_on_signal();
    let tls = role_tls(config)?;
    check_timeouts(config)?;
    check_ui_port(config)?;
    check_mailbox_port(config)?;
    let health = Health::new(config.timings.loop_stall_timeout);
    let ready = health.starting("webserver");
    let metrics = ApiMetrics::default();
    let mut registry = Registry::default();
    metrics.register(registry.sub_registry_with_prefix("schedr"));
    start_ops(
        config,
        "webserver",
        Ops::new(registry, health.clone()),
        &stop,
    )
    .await?;
    let retry = config.timings.schema_retry;
    let url = config.database.url.as_deref().unwrap_or_default();
    let connected = once_reached(("webserver", url), retry, stop.clone(), || {
        connect_database(config, "webserver")
    });
    let Some(db) = connected.await? else {
        return Ok(());
    };
    let place = schedr_db::database_place(url);
    let waiting = wait_for_schema(&db, ("webserver", &place), retry);
    match until_stopped(waiting, stop.clone()).await {
        None => return Ok(()),
        Some(waited) => waited?,
    }
    // Its own sample a minute (decision 464): in a process of its own, no master samples it.
    tokio::spawn(schedr_master::samples::sample_webserver(
        db.clone(),
        config.timings.sample_interval,
        crate::node::process_id().to_owned(),
        schedr_agent::memory::this_node,
        until(stop.clone()),
    ));
    let address = config.webserver.api_address();
    let listener = listen(address).await?;
    let bound = listener.local_addr().unwrap_or(address);
    let auth = role_auth(
        "webserver",
        &config.webserver.auth,
        bound,
        config.webserver.ui_token_file.as_deref(),
        auth_timings(&config.timings, &config.limits),
    )?;
    if config.webserver.auth.mode == AuthMode::None
        && let Some(warning) = no_auth_warning(bound, "set [webserver] api_bind = \"127.0.0.1\"")
    {
        tracing::warn!("{warning}");
    }
    tracing::info!(
        "schedr webserver: API on http://{bound} (worker logs: {})",
        links_text(tls.as_ref())
    );
    watch_tls(tls.as_ref(), config, &stop);
    let ui_port = match (&tls, config.webserver.ui_port_in_mesh) {
        (Some(_), _) => {
            let address = config.webserver.ui_address();
            let ui_listener = listen(address).await?;
            tracing::info!(
                "schedr webserver: the API for `schedr ui` on https://{} (mTLS, its \
                 certificate naming `{}`)",
                ui_listener.local_addr().unwrap_or(address),
                config.tls.ui_name
            );
            Some(ui_listener)
        }
        (None, true) => {
            let address = config.webserver.ui_address();
            let ui_listener = listen(address).await?;
            tracing::warn!(
                "schedr webserver: the API for `schedr ui` on http://{} trusting the mesh \
                 (`[webserver] ui_port_in_mesh`): only a mesh policy keeps others from naming \
                 any user there",
                ui_listener.local_addr().unwrap_or(address)
            );
            Some(ui_listener)
        }
        (None, false) => None,
    };
    let mailbox = mailbox_port(config, tls.as_ref()).await?;
    serve_api(
        db,
        (auth, ApiTimings::of(config), webserver_node(masked(config))),
        (listener, ui_port, mailbox),
        tls,
        None,
        Observed {
            metrics,
            health: &health,
            ready,
        },
        stop,
    )
    .await
}

/// The webserver's mailbox port (decision note 58), as `config` has it proven: by the postman's
/// certificate in `app` mode (with `tls`), by the mesh with `mailbox_port_in_mesh`, else by its token
/// (`mailbox_token_file`); none of them: not served, said once.
///
/// # Errors
///
/// As [`listen`], or the token file can't be read.
pub async fn mailbox_port(config: &Config, tls: Option<&Tls>) -> Result<Option<Mailbox>, AppError> {
    let address = config.webserver.mailbox_address();
    let proof = if let Some(tls) = tls {
        MailboxProof::Certificate(tls.clone())
    } else if config.webserver.mailbox_port_in_mesh {
        MailboxProof::Mesh
    } else if let Some(path) = &config.webserver.mailbox_token_file {
        let token = schedr_api::auth::read_postman_token(path, config.timings.auth_recheck)
            .map_err(|e| AppError::BadArgument(format!("[webserver] mailbox_token_file: {e}")))?;
        MailboxProof::Token(token)
    } else {
        tracing::info!(
            "schedr webserver: no mailbox port for `schedr-postman` (in [tls] mode = \"mesh\" set \
             [webserver] mailbox_port_in_mesh or mailbox_token_file to serve it)"
        );
        return Ok(None);
    };
    let listener = listen(address).await?;
    let bound = listener.local_addr().unwrap_or(address);
    match &proof {
        MailboxProof::Certificate(_) => tracing::info!(
            "schedr webserver: the mailbox for `schedr-postman` on https://{bound} (mTLS, its \
             certificate naming `{}`)",
            config.tls.postman_name
        ),
        MailboxProof::Mesh => tracing::warn!(
            "schedr webserver: the mailbox for `schedr-postman` on http://{bound} trusting the mesh \
             (`[webserver] mailbox_port_in_mesh`): only a mesh policy keeps others from sending \
             and taking this deployment's messages there"
        ),
        MailboxProof::Token(_) => tracing::info!(
            "schedr webserver: the mailbox for `schedr-postman` on http://{bound} (its token, \
             `[webserver] mailbox_token_file`)"
        ),
    }
    Ok(Some(Mailbox { listener, proof }))
}

/// Checks that `[webserver] mailbox_port_in_mesh` is set only in `[tls] mode = "mesh"`.
///
/// # Errors
///
/// [`AppError::BadArgument`] in `app` mode, where the mailbox port proves `schedr-postman` by its
/// certificate, or with `mailbox_token_file` too.
pub fn check_mailbox_port(config: &Config) -> Result<(), AppError> {
    // One proof for the port (agy's review of M5.4b): with both, the token would be ignored.
    if config.webserver.mailbox_port_in_mesh && config.webserver.mailbox_token_file.is_some() {
        return Err(AppError::BadArgument(
            "[webserver] mailbox_port_in_mesh and mailbox_token_file are two ways to prove the \
             postman on one port: set one (the mesh's policy, or the token)"
                .to_owned(),
        ));
    }
    if config.webserver.mailbox_token_file.is_some() && config.tls.mode == TlsMode::App {
        return Err(AppError::BadArgument(
            "[webserver] mailbox_token_file is for [tls] mode = \"mesh\" (or standalone): in \
             \"app\" mode the mailbox port proves `schedr-postman` by its certificate"
                .to_owned(),
        ));
    }
    if config.webserver.mailbox_port_in_mesh && config.tls.mode == TlsMode::App {
        return Err(AppError::BadArgument(
            "[webserver] mailbox_port_in_mesh is for [tls] mode = \"mesh\": in \"app\" mode the \
             mailbox port proves `schedr-postman` by its certificate"
                .to_owned(),
        ));
    }
    Ok(())
}
