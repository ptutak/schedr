//! The worker role.

use super::{
    Agent, AgentMetrics, AgentSettings, AppError, BTreeMap, Config, Duration, ForkServers, Health,
    Journal, LogEndpoint, LogRetention, MasterClient, Observed, Ops, ParseLimits, Path, PathBuf,
    ProcessExecutor, Protocol, Registry, SocketAddr, TcpListener, Tls, WORKER_RESERVE,
    agent_settings, connect_database, data_dir, discover_plugins, file_name, incoming, links_text,
    listen, log_endpoint, log_mode, log_retention, master_host, memory_text, role_config, role_tls,
    secure_logs, start_ops, stop_on_signal, sweep_logs, until, warn_without_dag_roots, watch,
    watch_tls,
};

/// Takes the worker's journal lock for as long as the returned file is open: one agent per
/// worker ID and data directory.
///
/// # Errors
///
/// [`AppError::BadArgument`] if another agent holds it, or it can't be created.
pub fn lock_journal(agent: &AgentSettings) -> Result<std::fs::File, AppError> {
    let dir = &agent.journal_dir;
    Journal::new(dir.clone()).lock().map_err(|e| {
        if e.kind() == std::io::ErrorKind::WouldBlock {
            AppError::BadArgument(format!(
                "another schedr worker `{}` is using {}: give each worker on this host its own \
                 [worker] id or data_dir",
                agent.worker_id,
                dir.display()
            ))
        } else {
            AppError::BadArgument(format!(
                "can't lock the journal in {}: {e} (the data directory must be writable)",
                dir.display()
            ))
        }
    })
}

/// How a worker reaches the master and serves its logs.
#[derive(Debug)]
pub struct WorkerLinks {
    /// The master's gRPC URL.
    pub master_url: String,
    /// The TLS material (`app` mode), for both.
    pub tls: Option<Tls>,
    /// Where the log endpoint listens (`agent.log_endpoint` says how it is reached).
    pub log_listener: TcpListener,
    /// What logs to keep.
    pub retention: LogRetention,
    /// The largest message taken from the master (`[grpc] max_message_size`): an assignment
    /// carries another DAG's run result (Grok's review of M4.11d2).
    pub max_message_size: usize,
    /// How long the master's address may take to answer (B296).
    pub connect_timeout: Duration,
}

/// What a worker's log endpoint serves: its log folder, its journal, its triggers' logs.
pub(super) fn served_logs(agent: &AgentSettings) -> LogEndpoint {
    LogEndpoint {
        worker_id: agent.worker_id.clone(),
        log_dir: agent.setup.log_dir.clone(),
        journal: Journal::new(agent.journal_dir.clone()),
        live: agent.setup.live_logs.clone(),
    }
}

/// Runs a worker agent connected to the master until it has drained after a stop request
/// (`stop` counts them; see [`schedr_agent::drain`]), with its log endpoint and log
/// retention beside it until then.
pub async fn run_worker(
    agent: AgentSettings,
    parse: ParseLimits,
    links: WorkerLinks,
    observed: Observed<'_, AgentMetrics>,
    stop: watch::Receiver<u32>,
) {
    let WorkerLinks {
        master_url,
        tls,
        log_listener,
        retention,
        max_message_size,
        connect_timeout,
    } = links;
    let timeouts = agent.setup.timeouts;
    let endpoint = served_logs(&agent);
    let (done, finished) = watch::channel(0);
    let logs = match incoming(
        log_listener,
        tls.clone(),
        Protocol::Http,
        timeouts.accept_retry,
    ) {
        Ok(connections) => Some(tokio::spawn(
            axum::serve(connections, schedr_agent::logs::router(endpoint.clone()))
                .with_graceful_shutdown(until(finished.clone()))
                .into_future(),
        )),
        Err(error) => {
            tracing::error!(%error, "can't serve task logs");
            None
        }
    };
    let sweeping = tokio::spawn(sweep_logs(
        endpoint.log_dir,
        (endpoint.journal, endpoint.live),
        retention,
        observed.metrics.clone(),
        timeouts.log_sweep,
        until(finished),
    ));
    if let Some(warning) = agent
        .drain
        .default_cleanup_warning(agent.setup.timeouts.cleanup)
    {
        tracing::warn!("{warning}");
    }
    // Its extensions' services (decision 518), kept up while it runs.
    let (stop_services, services_stopping) = watch::channel(false);
    let services = schedr_agent::service::Services::start(
        service_specs(&agent),
        &schedr_agent::service::ServiceDeps {
            secrets: std::sync::Arc::clone(&agent.secrets),
            figures: observed.metrics.extensions.clone(),
            proc_root: PathBuf::from("/proc"),
            memory_interval: agent.setup.memory.interval,
        },
        &services_stopping,
    );
    let executor = ProcessExecutor {
        setup: agent.setup.clone(),
        services: services.clone(),
        parse,
        metrics: observed.metrics.clone(),
        drain_terminate_period: agent.drain.terminate_period,
        forks: ForkServers::for_worker(&agent.setup, &observed.metrics.fork),
        watchers: schedr_agent::watchers::WatcherHosts::with_metrics(
            observed.metrics.watchers.clone(),
        ),
        secrets: std::sync::Arc::clone(&agent.secrets),
        running_memory: schedr_agent::memory::RunningMemory::default(),
    };
    let mut agent = Agent::new(agent, executor, uuid::Uuid::now_v7().to_string())
        .with_metrics(observed.metrics);
    observed.health.watch_loop("worker agent", agent.beat());
    observed.ready.ready();
    agent
        .run(
            move |limit| {
                let url = master_url.clone();
                let tls = tls.clone();
                let limit = limit.map_or(connect_timeout, |limit| connect_timeout.min(limit));
                async move {
                    schedr_tls::channel_within(&url, tls.as_ref(), limit)
                        .await
                        .map(|channel| {
                            MasterClient::new(channel).max_decoding_message_size(max_message_size)
                        })
                }
            },
            stop,
        )
        .await;
    // Drained: no attempt is connected any more; each service gets its stop.
    let _ = stop_services.send(true);
    services.stopped(timeouts.service_stop).await;
    let _ = done.send(1);
    let _ = sweeping.await;
    if let Some(Ok(Err(error))) = match logs {
        Some(logs) => Some(logs.await),
        None => None,
    } {
        tracing::warn!(%error, "the log endpoint failed");
    }
}

/// The services of `agent`'s extensions (decision 518): each in its own folder under the data
/// directory (`services/<worker>/<extension>`, only the worker's user's), with the worker's
/// allow-listed environment.
pub(super) fn service_specs(agent: &AgentSettings) -> Vec<schedr_agent::service::ServiceSpec> {
    // `<data>/code/<worker>`: the data directory two levels up.
    let data = agent
        .code_dir
        .parent()
        .and_then(Path::parent)
        .unwrap_or(&agent.code_dir);
    let worker = agent.code_dir.file_name().unwrap_or_default();
    let env: BTreeMap<String, String> = agent
        .setup
        .agent_env
        .iter()
        .filter(|(name, _)| {
            schedr_agent::env::is_allowed(name) || agent.setup.pass_env.contains(name)
        })
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    agent
        .setup
        .extensions
        .iter()
        .filter_map(|(name, plugin)| {
            let config = plugin.service.clone()?;
            let working_dir = data.join("services").join(worker).join(file_name(name));
            if let Err(error) = private_dir(&working_dir) {
                tracing::error!(extension = name, %error, "the extension's service has no folder");
            }
            Some(schedr_agent::service::ServiceSpec {
                extension: name.clone(),
                config,
                versions: plugin.versions.clone(),
                env: env.clone(),
                working_dir,
                grace: agent.drain.terminate_period,
                timings: agent.setup.timeouts.service,
                declarations: plugin.declarations.clone(),
                max_series: plugin.max_series,
            })
        })
        .collect()
}

/// Creates `dir` and the folders above it it needs, for the worker's user alone.
pub(super) fn private_dir(dir: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt as _;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
}

/// Whether a worker's configuration asks for the `db` secret storage (decision 511): a storage
/// of that type, or `db` as the default.
pub(super) fn wants_db_storage(section: &schedr_config::config::SecretStorageSection) -> bool {
    section
        .storages
        .values()
        .any(|s| s.kind == schedr_config::config::SecretStorageType::Db)
        || section.default.as_deref() == Some(schedr_config::loader::DB_STORAGE)
}

/// `schedr worker`: the agent connected to `[worker] master_url`, until Ctrl-C or SIGTERM.
///
/// # Errors
///
/// [`AppError::BadArgument`] without a master URL, a data directory or a usable DAG
/// interpreter.
pub async fn worker(config: &Config, env: &BTreeMap<String, String>) -> Result<(), AppError> {
    let stop = stop_on_signal();
    let master_url = config.worker.master_url.clone().ok_or_else(|| {
        AppError::BadArgument(
            "no master to connect to: set [worker] master_url \
             (SCHEDR_CONFIG__WORKER__MASTER_URL), e.g. https://schedr-master:8070"
                .to_owned(),
        )
    })?;
    master_host(&master_url, config.tls.mode)?;
    let tls = role_tls(config)?;
    let health = Health::new(config.timings.loop_stall_timeout);
    let ready = health.starting("worker");
    let metrics = AgentMetrics::default();
    let mut registry = Registry::default();
    metrics.register(registry.sub_registry_with_prefix("schedr"));
    start_ops(config, "worker", Ops::new(registry, health.clone()), &stop).await?;
    let config = role_config(config, env, crate::interpreter::FoundIn::HostOnly)?;
    let data_dir = data_dir(&config, env)?;
    tokio::fs::create_dir_all(&data_dir)
        .await
        .map_err(|e| AppError::BadArgument(format!("can't create {}: {e}", data_dir.display())))?;
    warn_without_dag_roots(&config, super::WorkerOf::WorkerRole);
    let mut agent = agent_settings(&config, env, &data_dir, WORKER_RESERVE)?;
    discover_plugins(&mut agent, &config, env).await;
    secure_logs(log_mode(&config), &agent.setup.log_dir)?;
    schedr_agent::process::set_log_plain(
        config.worker.log_format == schedr_config::config::TaskLogFormat::Plain,
    );
    // Secrets go there as files: a folder another user made first is refused (decision 201).
    schedr_agent::connection_env::prepare(&agent.setup.connection_dir)
        .map_err(AppError::BadArgument)?;
    // A database only for the `db` storage, and only when asked for it (decision 511): any
    // task here can then reach it, so it is said loudly.
    let secrets_db = if wants_db_storage(&config.secret_storage) {
        let db = connect_database(&config, "worker").await?;
        tracing::warn!(
            "schedr worker: the `db` secret storage (decision 511): this worker holds the \
             database's credentials and the secret key, so any task on it can read every secret \
             and the database; use Vault in production"
        );
        Some(db)
    } else {
        None
    };
    agent.secrets = std::sync::Arc::new(
        crate::secret_storage::SecretPlan::new(&config.secret_storage, env)
            .renewing(&config.timings)
            .stores(secrets_db.as_ref())?,
    );
    if agent
        .secrets
        .reported_default()
        .is_some_and(|name| name.is_empty())
    {
        tracing::warn!(
            "schedr worker: no default secret storage: a DAG reading `secrets[...]` without a \
             storage is refused when this worker parses it; configure Vault (`[secret_storage]`), \
             or the `db` storage with `[database] url` and `SCHEDR_SECRET_KEY` (decision 511)"
        );
    }
    let _lock = lock_journal(&agent)?;
    let address = SocketAddr::new(config.worker.log_bind, config.worker.log_port);
    let log_listener = listen(address).await?;
    let port = log_listener
        .local_addr()
        .map_or(address.port(), |a| a.port());
    agent.log_endpoint = log_endpoint(&config, env, tls.is_some(), port);
    tracing::info!(
        "schedr worker {}: master {master_url} ({}), {}, data in {}, logs on {}",
        agent.worker_id,
        links_text(tls.as_ref()),
        memory_text(&agent.setup.memory),
        data_dir.display(),
        agent.log_endpoint
    );
    watch_tls(tls.as_ref(), &config, &stop);
    let links = WorkerLinks {
        master_url,
        tls,
        log_listener,
        retention: log_retention(&config),
        max_message_size: usize::try_from(config.grpc.max_message_size).unwrap_or(usize::MAX),
        connect_timeout: config.timings.master_connect_timeout,
    };
    let observed = Observed {
        metrics,
        health: &health,
        ready,
    };
    Box::pin(run_worker(
        agent,
        ParseLimits::configured(
            config.dags.parse_file_timeout,
            config.dags.parse_concurrency,
        ),
        links,
        observed,
        stop,
    ))
    .await;
    Ok(())
}
