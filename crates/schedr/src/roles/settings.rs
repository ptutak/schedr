//! Settings built from the configuration: the master's, the agent's, the API's timings, logs and memory.

use super::{
    AgentSettings, AppError, BTreeMap, Backoff, Config, DrainPeriods, Duration, ForkConfig,
    HiddenLimits, LogRetention, MIN_BUDGET, MemoryReserve, MemoryWatch, NodeIdentity,
    Notifications, Path, PathBuf, Reserve, Settings, Timings, WorkerSetup, ceiling, cgroup_limit,
    masked, show_size,
};

/// How long what a worker starts may take, and how it is paced.
#[must_use]
pub fn worker_timeouts(config: &Config) -> schedr_agent::attempt::WorkerTimeouts {
    schedr_agent::attempt::WorkerTimeouts {
        runner_start: config.worker.runner_start_timeout,
        fork_preload: config.worker.fork_server_preload_timeout,
        cleanup: config.cleanup_timeout(),
        resource_cleanup: config.worker.resource_cleanup_timeout,
        sensor_max_wait: config.sensors.default_max_wait,
        watcher_block_limit: config.watchers.block_limit,
        watcher_import_limit: config.dags.parse_file_timeout,
        watcher_memory_budget: config.watchers.memory_budget,
        watcher_poke_overruns: config.watchers.poke_overruns,
        output_drain: config.timings.output_drain_timeout,
        fork_answer: config.timings.fork_answer_timeout,
        fork_backoff: schedr_agent::fork::ForkBackoff {
            first: config.timings.fork_backoff_first,
            max: config.timings.fork_backoff_max,
            reset_after: config.timings.fork_backoff_reset_after,
        },
        service: schedr_agent::service::ServiceTimings {
            backoff_first: config.timings.service_backoff_first,
            backoff_max: config.timings.service_backoff_max,
        },
        service_stop: config.worker.drain_terminate_period + Duration::from_secs(5),
        log_sweep: config.timings.log_sweep_interval,
        orphan: schedr_agent::journal::OrphanWaits {
            poll: config.timings.orphan_poll,
            kill_wait: config.timings.orphan_kill_wait,
        },
        orphan_grace: config.timings.orphan_grace,
        reconnect_first: config.timings.reconnect_backoff_first,
        register: config.timings.register_timeout,
        unanswered: config.timings.unanswered_timeout,
        reconnect_max: config.timings.reconnect_backoff_max,
        alive: config.timings.worker_alive_interval,
        deregister: config.timings.deregister_wait,
        drain_tick: config.timings.drain_tick,
        queue_check: config.timings.queue_check_interval,
        figures: config.timings.extension_figures_interval,
        stop_poll: config.timings.stop_poll,
        connection_cancel_grace: config.timings.connection_job_cancel_grace,
        accept_retry: config.timings.accept_retry,
        master_sample_window: config.timings.master_sample_window,
        clock_skew_warning: config.timings.clock_skew_warning,
        results_per_journal_group: config.limits.results_per_journal_group,
        starts_per_journal_group: config.limits.starts_per_journal_group,
        result_resends: limit_u32(config.limits.result_resends),
        result_resend_gap_max: limit_u32(config.limits.result_resend_gap_max),
        unacked_messages_kept: config.limits.unacked_messages_kept,
        unsent_connection_answers: config.limits.unsent_connection_answers,
        task_connections_open: config.limits.task_connections_open,
        watcher_log_backlog: config.limits.watcher_log_backlog,
        extension_reports_per_second: config.limits.extension_reports_per_second,
        extension_reports_at_once: config.limits.extension_reports_at_once,
        extension_events_pending: config.limits.extension_events_pending,
    }
}

/// A hidden limit as a `u32`, the largest when it doesn't fit.
pub(super) const fn limit_u32(limit: usize) -> u32 {
    if limit > u32::MAX as usize {
        u32::MAX
    } else {
        #[expect(clippy::cast_possible_truncation, reason = "checked just above")]
        let limit = limit as u32;
        limit
    }
}

/// The master's notifications: `[notifications]` checked, with its sender's timings.
#[derive(Debug, Clone)]
pub struct MasterOutbox {
    /// `[notifications]`, header values read from the environment.
    pub settings: std::sync::Arc<Notifications>,
    /// The waits between deliveries of a failing notification.
    pub backoff: Backoff,
    /// How often the sender looks for notifications to deliver.
    pub poll: Duration,
    /// Whether they are delivered: `dags test` keeps them, to list (its run notifies no one).
    pub deliver: bool,
    /// The most delivered in one pass (`SCHEDR_HIDDEN__MASTER__NOTIFICATIONS_PER_PASS`).
    pub per_pass: u32,
}

/// `[notifications]` with the values its webhooks' headers read from `env`.
///
/// # Errors
///
/// [`AppError::BadArgument`] for a bad setting or a header's variable not set (the message
/// names the key).
pub fn master_outbox(
    config: &Config,
    env: &BTreeMap<String, String>,
) -> Result<MasterOutbox, AppError> {
    let mut settings =
        Notifications::from_config(&config.notifications, env).map_err(AppError::BadArgument)?;
    settings.max_body = config.limits.notification_body;
    if let Some(path) = &config.notifications.ca_file {
        let pem = std::fs::read(path).map_err(|e| {
            AppError::BadArgument(format!(
                "[notifications] ca_file: can't read `{}`: {e}",
                path.display()
            ))
        })?;
        // Checked here: the sender's client is built later, once the master serves.
        match reqwest::Certificate::from_pem_bundle(&pem) {
            Ok(certs) if !certs.is_empty() => {}
            Ok(_) => {
                return Err(AppError::BadArgument(format!(
                    "[notifications] ca_file: `{}` holds no certificate",
                    path.display()
                )));
            }
            Err(e) => {
                return Err(AppError::BadArgument(format!(
                    "[notifications] ca_file: `{}` isn't PEM certificates: {e}",
                    path.display()
                )));
            }
        }
        settings.extra_roots = Some(pem);
    }
    Ok(MasterOutbox {
        settings: std::sync::Arc::new(settings),
        backoff: Backoff {
            first: config.timings.outbox_retry_first,
            max: config.timings.outbox_retry_max,
        },
        poll: config.timings.outbox_poll,
        deliver: true,
        per_pass: u32::try_from(config.limits.notifications_per_pass).unwrap_or(u32::MAX),
    })
}

/// The timeline's writer's limits (M5.3k), from `SCHEDR_HIDDEN__MASTER__TIMELINE_*`.
pub(super) fn timeline_settings(config: &Config) -> schedr_master::timeline::TimelineSettings {
    schedr_master::timeline::TimelineSettings {
        queue: config.limits.timeline_queue,
        flush_interval: config.timings.timeline_flush_interval,
        write_timeout: config.timings.timeline_write_timeout,
        prune_interval: config.timings.timeline_prune_interval,
        kept: config.limits.timeline_kept,
    }
}

/// What the master needs to send Parcels (decision 549): the sender name, the contacts (each
/// checked when the configuration loaded), the outbox's limit.
pub(super) fn parcel_settings(config: &Config) -> schedr_master::dispatch::parcels::ParcelSettings {
    schedr_master::dispatch::parcels::ParcelSettings {
        sender: config.messages.sender.clone(),
        contacts: config
            .parcels
            .contacts
            .iter()
            .filter_map(|(name, address)| {
                schedr_model::parcels::Address::new(address.clone())
                    .ok()
                    .map(|address| (name.clone(), address))
            })
            .collect(),
        outbox_max: config.parcels.outbox_max,
        max_returns: config.parcels.max_returns,
        settle_batch: u32::try_from(config.limits.retention_batch).unwrap_or(u32::MAX),
        max_data_size: usize::try_from(config.events.max_size).unwrap_or(usize::MAX),
    }
}

/// The retention job's settings: `[retention]`, the outbox's and inbox's ages, and the Parcels'
/// cap its passes promote waiting copies under (decision note 106).
pub(super) fn retention_settings(config: &Config) -> schedr_master::retention::RetentionSettings {
    schedr_master::retention::RetentionSettings::from_config(
        &config.retention,
        config.timings.retention_interval,
        config.limits.retention_batch,
    )
    .with_outbox(config.messages.outbox_max_age)
    .with_inbox(config.messages.inbox_max_age)
    // 0 is refused when the configuration loads.
    .with_parcel_cap(
        std::num::NonZeroU64::new(config.parcels.depot_per_sender)
            .unwrap_or(std::num::NonZeroU64::MIN),
    )
    .with_parcel_returns(config.parcels.max_returns)
}

/// The master's timing, from the configuration.
#[must_use]
pub fn master_settings(config: &Config) -> Settings {
    Settings {
        heartbeat_interval: config.timings.heartbeat_interval,
        lease_timeout: config.timings.lease_timeout,
        takeover_wait: config
            .timings
            .lease_period
            .saturating_sub(config.timings.query_timeout),
        cancel_grace: config.master.cancel_grace,
        trigger_cancel_grace: config.triggers.cancel_grace,
        switch_off_after: config.watchers.switch_off_after,
        max_queued_events: config.triggers.max_queued_events,
        trigger_runs_kept: config.limits.trigger_runs_kept,
        failing_after: config.triggers.failing_after,
        sensor_max_wait: config.sensors.default_max_wait,
        parse_job_timeout: config.master.parse_job_timeout,
        code_wait: config.master.code_wait,
        unoffered_wait: config.timings.unoffered_wait,
        set_aside: config.timings.set_aside,
        handed_call_min: config.timings.handed_call_min,
        cleanup_move_wait: config.timings.cleanup_move_wait,
        script_root_grace: config.timings.script_root_grace,
        event_lookback: config.timings.event_lookback,
        timings: schedr_master::core::MasterTimings {
            slow_tick_log: config.timings.slow_tick_log,
            round_gap: config.timings.round_gap,
            task_round_gap: config.timings.task_round_gap,
            notification_retry: config.timings.notification_retry,
            alive: config.timings.master_alive_interval,
            gauge_refresh: config.timings.gauge_refresh,
            parse_retry_first: config.timings.parse_retry_first,
            parse_retry_max: config.timings.parse_retry_max,
            accept_retry: config.timings.accept_retry,
            trigger_restart_backoff: config.timings.trigger_restart_backoff,
            trigger_restart_backoff_max: config.timings.trigger_restart_backoff_max,
        },
        read_back: schedr_master::dispatch::ReadBack {
            window: config.timings.read_back_window,
            interval: config.timings.read_back_interval,
        },
        listen_retry: config.timings.listen_retry,
        quiet: schedr_master::quiet::QuietSettings {
            enabled: config.master.quiet_dags,
        },
        // At most 1 GiB (checked when the configuration is read).
        max_message_size: usize::try_from(config.grpc.max_message_size).unwrap_or(usize::MAX),
        parcels: parcel_settings(config),
        max_instances: usize::try_from(config.mapping.max_instances).unwrap_or(usize::MAX),
        messages_per_turn: config.limits.messages_per_turn,
        backfill_max_runs: config.backfill.max_runs,
        worker_report: schedr_master::core::ReportLimits {
            records: config.limits.worker_report_records,
            text: config.limits.worker_report_text,
        },
        retention: retention_settings(config),
        samples: schedr_master::samples::SampleSettings {
            interval: config.timings.sample_interval,
            minutes_kept: config.timings.samples_kept,
            rollups_kept: config.timings.rollups_kept,
            rollup_grace: config.timings.sample_rollup_grace,
            node_heartbeat: config.timings.node_heartbeat,
            events_kept: config.limits.extension_events_kept,
        },
        // Standalone sets it: its webserver is this process.
        with_webserver: false,
        rounds: schedr_master::core::RoundLimits {
            assignments: config.limits.assignments_per_round,
            expiries: config.limits.expiries_per_round,
            waiting_reasons: config.limits.waiting_reasons_per_round,
            pending_reasons: config.limits.pending_reasons_per_round,
            commands: u32::try_from(config.limits.commands_per_round).unwrap_or(u32::MAX),
            scheduled_runs: config.limits.scheduled_runs_per_round,
            started_instances: config.limits.started_instances_per_round,
            retries: config.limits.retries_per_round,
            planning_pass_runs: config.limits.runs_per_planning_pass,
            run_of_runs: u32::try_from(config.limits.run_of_runs_per_pass).unwrap_or(u32::MAX),
        },
        for_future_tolerance: config.timings.for_future_tolerance,
        code_retry_delay: config.timings.code_retry_delay,
        failed_group_messages_per_turn: config.limits.failed_group_messages_per_turn,
        worker_stream_buffer: config.limits.worker_stream_buffer,
        slow_equals: schedr_master::slow_equals::SlowEqualsSettings {
            factor: u32::try_from(config.limits.slow_equals_factor).unwrap_or(u32::MAX),
            floor: config.timings.slow_equals_floor,
            // Three heartbeats unheard: gone or silent.
            stale_after: config.timings.heartbeat_interval.saturating_mul(3),
        },
        extension_reports: schedr_master::extension_reports::ReportSettings {
            queue: config.limits.extension_queue,
            flush_interval: config.timings.extension_flush_interval,
            write_timeout: config.timings.extension_write_timeout,
            events_per_flush: config.limits.extension_events_per_flush,
            // Set from `worker_report` and `samples` by the master.
            ..schedr_master::extension_reports::ReportSettings::default()
        },
        timeline: timeline_settings(config),
        registry_flush_interval: config.timings.registry_flush_interval,
    }
}

/// Where task logs (and standalone's SQLite file) go: `[worker] data_dir`, else
/// `$XDG_DATA_HOME/schedr`, else `~/.local/share/schedr`.
///
/// # Errors
///
/// [`AppError::BadArgument`] when none of them is set.
pub fn data_dir(config: &Config, env: &BTreeMap<String, String>) -> Result<PathBuf, AppError> {
    config
        .worker
        .data_dir
        .clone()
        .or_else(|| {
            env.get("XDG_DATA_HOME")
                .map(|d| PathBuf::from(d).join("schedr"))
        })
        .or_else(|| {
            env.get("HOME")
                .map(|h| PathBuf::from(h).join(".local/share/schedr"))
        })
        .ok_or_else(|| {
            AppError::BadArgument("no data directory: set [worker] data_dir (or HOME)".to_owned())
        })
}

/// The worker's memory watch, refused when it leaves a task less than [`MIN_BUDGET`].
/// The worker's waiting queue's depth (decision 509): ceil(slots x the hidden factor), none
/// with `[worker] queue = false`.
pub(super) fn queue_depth(config: &Config) -> u32 {
    if !config.worker.queue {
        return 0;
    }
    let hundredths =
        u64::from(config.worker.slots) * u64::from(config.limits.queue_factor_hundredths);
    u32::try_from(hundredths.div_ceil(100)).unwrap_or(u32::MAX)
}

pub(super) fn checked_memory(
    config: &Config,
    default_reserve: Reserve,
) -> Result<MemoryWatch, AppError> {
    if let Some(budget) = config.worker.memory_budget
        && budget < MIN_BUDGET
    {
        return Err(AppError::BadArgument(format!(
            "[worker] memory_budget {} is too small for any task: give at least {}",
            show_size(budget),
            show_size(MIN_BUDGET)
        )));
    }
    let limit = cgroup_limit(Path::new("/proc"), Path::new("/sys/fs/cgroup"))
        .ok()
        .flatten();
    let memory = memory_watch(config, limit, default_reserve);
    if config.worker.memory_budget.is_none()
        && let Some(budget) = memory.budget
        && budget < MIN_BUDGET
    {
        return Err(AppError::BadArgument(format!(
            "[worker] memory_reserve leaves {} per task of the pod's {} limit: give at least {} \
             (a smaller reserve, fewer slots, or more memory)",
            show_size(budget),
            show_size(limit.unwrap_or_default()),
            show_size(MIN_BUDGET)
        )));
    }
    Ok(memory)
}

/// Warns when a worker (or a standalone's) watches no directory (D476). Not an error: it starts
/// and serves, but nothing is there to run, which a first start otherwise only shows as an empty
/// UI. Only the roles that run a worker call it: `dags check` and `dags test` build agent
/// settings too (a fork server's), for a path that isn't among the roots.
/// A standalone's says `--dag-path` too (decision 488).
pub(crate) fn warn_without_dag_roots(config: &Config, standalone: bool) -> bool {
    let none = config.dag_roots.is_empty() && config.script_roots.is_empty();
    if none {
        let option = if standalone {
            ", or start it with `--dag-path .` in their folder"
        } else {
            ""
        };
        tracing::warn!(
            "no DAG directories: this worker watches none, so it has nothing to parse or run; \
             set SCHEDR_DAG_PATH (or [dags] path) to the directories of your DAG files{option}"
        );
    }
    none
}

/// The worker agent's settings, from the configuration; its journal is
/// `<data_dir>/journal/<worker ID>` and its logs `<data_dir>/logs/<worker ID>` (other bytes
/// than letters, digits, `-`, `_` and `.`, and a leading `.`, as `%XX`), so workers sharing a
/// data directory never see each other's (retention, the log endpoint). Without `[worker]
/// memory_reserve`, the task budgets leave `default_reserve` of the pod's limit out.
///
/// # Errors
///
/// [`AppError::BadArgument`] if the DAG interpreter isn't defined, the memory check interval
/// is 0, or the memory budget (set, or what the reserve leaves) below [`MIN_BUDGET`].
pub fn agent_settings(
    config: &Config,
    env: &BTreeMap<String, String>,
    data_dir: &Path,
    default_reserve: Reserve,
) -> Result<AgentSettings, AppError> {
    let python = config
        .interpreters
        .get(&config.dags.interpreter)
        .map(|i| i.path.clone())
        .ok_or_else(|| {
            AppError::BadArgument(format!(
                "the DAG interpreter `{}` isn't defined in [interpreters]",
                config.dags.interpreter
            ))
        })?;
    let worker_id = config
        .worker
        .id
        .clone()
        .or_else(|| env.get("HOSTNAME").cloned())
        .unwrap_or_else(|| "localhost".to_owned());
    let memory = checked_memory(config, default_reserve)?;
    Ok(AgentSettings {
        discovered: Vec::new(),
        queues: config.worker.queues.clone(),
        slots: config.worker.slots,
        queue_depth: queue_depth(config),
        watcher_slots: config.watchers.slots,
        setup: WorkerSetup {
            timeouts: worker_timeouts(config),
            roots: config
                .dag_roots
                .iter()
                .map(|r| (r.name.clone(), r.path.clone()))
                .collect(),
            parse_only: config
                .dag_roots
                .iter()
                .filter_map(|r| Some((r.name.clone(), r.only.clone()?)))
                .collect(),
            script_roots: config
                .script_roots
                .iter()
                .map(|r| (r.name.clone(), r.path.clone()))
                .collect(),
            interpreters: config
                .interpreters
                .iter()
                .map(|(name, interpreter)| (name.clone(), interpreter.path.clone()))
                .collect(),
            python,
            agent_env: tasks_agent_env(env),
            pass_env: config.worker.pass_env.clone(),
            log_dir: data_dir.join("logs").join(file_name(&worker_id)),
            connection_dir: config
                .worker
                .connection_dir
                .clone()
                .unwrap_or_else(|| {
                    schedr_agent::connection_env::default_dir(
                        data_dir,
                        Path::new("/dev/shm"),
                        rustix::process::geteuid().as_raw(),
                    )
                })
                .join(file_name(&worker_id)),
            memory,
            fork_server: fork_config(config),
            // Those discovered are added by the role, which may run them (`discover_plugins`).
            extensions: configured_plugins(config),
            live_logs: schedr_agent::logs::LiveLogs::default(),
        },
        poll_interval: config.dags.poll_interval,
        settle_time: config.dags.settle_time,
        journal_dir: data_dir.join("journal").join(file_name(&worker_id)),
        code_dir: data_dir.join("code").join(file_name(&worker_id)),
        drain: DrainPeriods {
            grace: config.worker.termination_grace_period,
            terminate_period: config.worker.drain_terminate_period,
            report_period: config.timings.drain_report_period,
            ack_wait: config.timings.drain_ack_wait,
        },
        // Known once the log endpoint listens (see [`log_endpoint`]).
        log_endpoint: String::new(),
        node: NodeIdentity {
            process_id: crate::node::process_id().to_owned(),
            config_json: masked(config).to_string(),
        },
        worker_id,
        // Made by the role, which knows whether it has a database (`SecretPlan::stores`).
        secrets: std::sync::Arc::new(schedr_agent::secrets::SecretStores::none()),
    })
}

/// The plugins `[extensions.<name>]` configures (decision 510).
pub(super) fn configured_plugins(config: &Config) -> schedr_agent::extensions::Plugins {
    config
        .extensions
        .plugins
        .iter()
        .map(|(name, plugin)| {
            let plugin = schedr_agent::extensions::Plugin {
                command: plugin.command.clone(),
                versions: plugin.versions.iter().cloned().collect(),
                // Its config's, winning over its hello's (decision 513).
                declarations: schedr_model::extension::Declarations {
                    metrics: plugin.metrics.clone(),
                    panels: plugin.panels.clone(),
                    notifications: plugin.notifications.clone(),
                },
                max_series: plugin.max_series,
                service: (!plugin.service.is_empty()).then(|| {
                    schedr_agent::service::ServiceConfig {
                        command: plugin.service.clone(),
                        ready_timeout: plugin.service_ready_timeout,
                        memory: plugin.service_memory,
                        restarts: plugin.service_restarts,
                        timeouts: plugin.service_timeouts,
                        accept_timeout: plugin.service_accept_timeout,
                        settle: plugin.service_settle,
                        secrets: plugin.service_secrets.clone(),
                        builtin_metrics: plugin
                            .builtin_service_metrics
                            .kept()
                            .into_iter()
                            .map(str::to_owned)
                            .collect(),
                    }
                }),
            };
            (name.clone(), plugin)
        })
        .collect()
}

/// `agent`'s plugins with those `[extensions] discover = true` finds on the role's `PATH`.
pub async fn discover_plugins(
    agent: &mut AgentSettings,
    config: &Config,
    env: &BTreeMap<String, String>,
) {
    let configured = std::mem::take(&mut agent.setup.extensions);
    let path = env.get("PATH").map_or("", String::as_str);
    let (plugins, events) =
        schedr_agent::extensions::plugins(configured, config.extensions.discover, path).await;
    agent.setup.extensions = plugins;
    agent.discovered = events;
}

/// The DAG interpreter's fork server settings, when `fork_server = true`.
pub(crate) fn fork_config(config: &Config) -> Option<ForkConfig> {
    let interpreter = config.interpreters.get(&config.dags.interpreter)?;
    interpreter.fork_server.then(|| ForkConfig {
        interpreter: config.dags.interpreter.clone(),
        preload: interpreter.preload.clone(),
        import_retry: config.worker.fork_server_import_retry,
    })
}

/// The memory the configured extensions' services may use together (`service_memory`, DN29).
#[must_use]
pub fn services_memory(config: &Config) -> u64 {
    config
        .extensions
        .plugins
        .values()
        .filter(|plugin| !plugin.service.is_empty())
        .map(|plugin| plugin.service_memory)
        .sum()
}

/// How the memory watchdog watches tasks: `[worker] memory_budget`, else (`limit` − the
/// reserve − the services' memory) ÷ slots, the reserve `[worker] memory_reserve` or `default_reserve`; without a
/// budget or a limit it only measures.
#[must_use]
pub fn memory_watch(config: &Config, limit: Option<u64>, default_reserve: Reserve) -> MemoryWatch {
    let reserve = config
        .worker
        .memory_reserve
        .map_or(default_reserve, |reserve| match reserve {
            MemoryReserve::Percent(percent) => Reserve::Percent(percent),
            MemoryReserve::Size(bytes) => Reserve::Bytes(bytes),
        });
    // Its extensions' services hold theirs all the time (DN29): off what the tasks split.
    let services = services_memory(config);
    MemoryWatch {
        budget: config.worker.memory_budget.or_else(|| {
            let ceiling = ceiling(limit?, reserve).saturating_sub(services);
            Some(ceiling / u64::from(config.worker.slots.max(1)))
        }),
        // What one task may ask for (`memory=`) leaves the services' room too (agy's review).
        ceiling: limit.map(|limit| ceiling(limit, reserve).saturating_sub(services)),
        // The binary running the agent: `schedr task-exec` (decision 50).
        task_exec: std::env::current_exe().ok(),
        interval: config.timings.memory_check_interval,
        ..MemoryWatch::default()
    }
}

/// What the watchdog does, for the worker's startup line.
#[must_use]
pub fn memory_text(watch: &MemoryWatch) -> String {
    match watch.budget {
        Some(budget) => format!("memory budget {} per task", show_size(budget)),
        None => "no memory limit found: task memory is measured, never limited".to_owned(),
    }
}

/// `[worker] log_mode` as a mode (the loader checked it).
#[must_use]
pub fn log_mode(config: &Config) -> u32 {
    schedr_config::config::log_mode(&config.worker.log_mode).unwrap_or(0o600)
}

/// Readies the worker's logs for `mode` (`[worker] log_mode`, B182), as it starts: the logs it creates
/// get it, and its log directory and the logs already in it are given it.
///
/// # Errors
///
/// [`AppError::BadArgument`] when the directory or a log's mode can't be set.
pub fn secure_logs(mode: u32, log_dir: &Path) -> Result<(), AppError> {
    schedr_agent::process::set_log_mode(mode);
    schedr_agent::process::secure_log_dir(log_dir, mode).map_err(|e| {
        AppError::BadArgument(format!(
            "can't set the mode of the logs in {}: {e}",
            log_dir.display()
        ))
    })
}

/// The worker's log retention, from the configuration.
#[must_use]
pub const fn log_retention(config: &Config) -> LogRetention {
    LogRetention {
        max_age: config.worker.log_retention,
        max_size: config.worker.log_max_size,
    }
}

/// Where the webserver reaches this worker's log endpoint listening on `port`: `[worker]
/// log_address` (else the host name), over https with TLS.
#[must_use]
pub fn log_endpoint(
    config: &Config,
    env: &BTreeMap<String, String>,
    tls: bool,
    port: u16,
) -> String {
    let host = config
        .worker
        .log_address
        .clone()
        .or_else(|| env.get("HOSTNAME").cloned())
        .unwrap_or_else(|| "localhost".to_owned());
    // An IPv6 address goes in brackets.
    let host = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host
    };
    let scheme = if tls { "https" } else { "http" };
    format!("{scheme}://{host}:{port}")
}

/// How long the UI waits for its webservers (`SCHEDR_HIDDEN__CLIENT__*`, decision 493).
#[must_use]
pub const fn client_timeouts(config: &Config) -> schedr_client::Timeouts {
    schedr_client::Timeouts {
        connect: config.timings.client_connect_timeout,
        request: config.timings.client_request_timeout,
        command_wait: config.timings.client_command_wait,
        stream_idle: config.timings.client_stream_idle,
    }
}

/// How a UI's live pages are paced, by `timings`, and how far a browser may fall behind.
#[must_use]
pub const fn ui_timings(timings: &Timings, limits: &HiddenLimits) -> schedr_ui::live::UiTimings {
    schedr_ui::live::UiTimings {
        keep_alive: timings.ui_keep_alive,
        coalesce: timings.ui_coalesce,
        tail_interval: timings.ui_tail_interval,
        tail_give_up: timings.ui_tail_give_up,
        slow_read: timings.ui_slow_read,
        slow_read_wait: timings.ui_slow_read_wait,
        retry_first: timings.ui_relay_retry_first,
        retry_max: timings.ui_relay_retry_max,
        postman_stale: timings.ui_postman_stale,
        backlog: limits.ui_events_backlog,
    }
}

/// How the users and the UI's token are followed, by `timings`, and how much is remembered.
#[must_use]
pub const fn auth_timings(
    timings: &Timings,
    limits: &HiddenLimits,
) -> schedr_api::auth::AuthTimings {
    schedr_api::auth::AuthTimings {
        recheck: timings.auth_recheck,
        remembered: timings.auth_remembered,
        remembered_max: limits.auth_remembered_max,
    }
}

/// How long the webserver waits and refreshes, and what it serves of `[messages]`.
#[derive(Debug, Clone)]
pub struct ApiTimings {
    /// How the database's changes are followed.
    pub events: schedr_api::events::EventTimings,
    /// How long open requests get once a stop is asked for (`requests_grace`).
    pub requests_grace: Duration,
    /// How long its listener waits after a failed accept (`accept_retry`).
    pub accept_retry: Duration,
    /// `refresh_interval`.
    pub refresh: Duration,
    /// `worker_connect_timeout`.
    pub worker_connect: Duration,
    /// `worker_request_timeout`.
    pub worker_request: Duration,
    /// `connection_test_timeout`.
    pub connection_test: Duration,
    /// The workers' heartbeat interval: the slack before a poke trigger counts as stuck.
    pub heartbeat: Duration,
    /// `[events] max_size`.
    pub max_event_size: usize,
    /// How far its reads reach and what they allow (decision 493).
    pub limits: schedr_api::state::ApiLimits,
    /// Its Metrics cache's (decision 493).
    pub cache: schedr_api::series::cache::CacheLimits,
    /// How long its own UI waits for a command's decision (`CLIENT__COMMAND_WAIT`).
    pub command_wait: Duration,
    /// This deployment's messages: its sender name and its outbox's (decision 543).
    pub messages: schedr_api::state::Messages,
    /// This deployment's Parcels' settings (decision 549).
    pub parcels: schedr_api::state::Parcels,
}

impl ApiTimings {
    /// The ones `config` sets.
    #[must_use]
    pub fn of(config: &Config) -> Self {
        let signed = |duration: Duration| {
            jiff::SignedDuration::try_from(duration).unwrap_or(jiff::SignedDuration::MAX)
        };
        Self {
            requests_grace: config.timings.requests_grace,
            accept_retry: config.timings.accept_retry,
            events: schedr_api::events::EventTimings {
                recheck: config.timings.events_recheck,
                keep_alive: config.timings.events_keep_alive,
                retry: config.timings.events_retry,
                changes_poll: config.timings.changes_poll_interval,
                changes_rows: config.limits.changes_poll_rows,
                backlog: config.limits.webserver_events_backlog,
            },
            refresh: config.timings.refresh_interval,
            worker_connect: config.timings.worker_connect_timeout,
            worker_request: config.webserver.worker_request_timeout,
            connection_test: config.webserver.connection_test_timeout,
            heartbeat: config.timings.heartbeat_interval,
            #[expect(
                clippy::cast_possible_truncation,
                reason = "a size in bytes, a few MiB, on a 64-bit host"
            )]
            max_event_size: config.events.max_size as usize,
            limits: schedr_api::state::ApiLimits {
                memory_peaks_window: signed(config.timings.memory_peaks_window),
                memory_peaks_runs: u32::try_from(config.limits.memory_peaks_runs)
                    .unwrap_or(u32::MAX),
                event_future_tolerance: signed(config.timings.event_future_tolerance),
                masters_heard_within: signed(
                    config
                        .timings
                        .node_heartbeat
                        .saturating_mul(schedr_master::samples::MASTERS_HEARD_BEATS),
                ),
                sampled_within: signed(
                    config
                        .timings
                        .sample_interval
                        .saturating_mul(schedr_api::routes::SAMPLED_INTERVALS),
                ),
            },
            cache: schedr_api::series::cache::CacheLimits {
                final_after: signed(config.timings.metrics_final_after),
                keys: config.limits.metrics_cache_keys,
                buckets: config.limits.metrics_cache_buckets,
            },
            command_wait: config.timings.client_command_wait,
            messages: schedr_api::state::Messages {
                sender: config.messages.sender.clone(),
                outbox_max: config.messages.outbox_max,
                // 0 is refused when the configuration loads.
                inbox_per_sender: std::num::NonZeroU64::new(config.messages.inbox_per_sender)
                    .unwrap_or(std::num::NonZeroU64::MIN),
                batch: config.limits.mailbox_batch,
                retry: schedr_db::messages::Retry {
                    first: signed(config.timings.mailbox_retry_first),
                    most: signed(config.timings.mailbox_retry_most),
                },
                body: config.limits.mailbox_body,
                postman_lease: signed(config.timings.postman_lease),
                outbox_max_age: signed(config.messages.outbox_max_age),
            },
            parcels: schedr_api::state::Parcels {
                max_returns: config.parcels.max_returns,
                outbox_max: config.parcels.outbox_max,
                longest_wait: jiff::SignedDuration::try_from(config.parcels.longest_wait)
                    .unwrap_or(jiff::SignedDuration::MAX),
                // 0 is refused when the configuration loads.
                depot_per_sender: std::num::NonZeroU64::new(config.parcels.depot_per_sender)
                    .unwrap_or(std::num::NonZeroU64::MIN),
                repeat: schedr_db::messages::Retry {
                    first: signed(config.timings.parcel_repeat_first),
                    most: signed(config.timings.parcel_repeat_most),
                },
                skew: signed(config.timings.parcel_skew),
            },
        }
    }
}

/// Checks that `query_timeout` and `lease_period` are shorter than
/// `loop_stall_timeout`, so one hung query doesn't look like a stuck loop, and a stuck master
/// doesn't lead past its restart.
///
/// # Errors
///
/// [`AppError::BadArgument`] when it isn't.
pub fn check_timeouts(config: &Config) -> Result<(), AppError> {
    // A test asked for without a timeout gets this one, and the API refuses what's outside this.
    let most = Duration::from_millis(schedr_model::commands::MAX_CONNECTION_TEST_MS);
    let test = config.webserver.connection_test_timeout;
    if test.as_millis() == 0 || test > most {
        return Err(AppError::BadArgument(format!(
            "[webserver] connection_test_timeout ({} s) must be at least 1 ms and at most {} s",
            test.as_secs_f64(),
            most.as_secs_f64()
        )));
    }
    // Below 1 ms every query would be cut off at once.
    if config.timings.query_timeout >= config.timings.loop_stall_timeout
        || config.timings.query_timeout.as_millis() == 0
    {
        return Err(AppError::BadArgument(format!(
            "query_timeout ({} s) must be at least 1 ms and shorter than loop_stall_timeout ({} s)",
            config.timings.query_timeout.as_secs_f64(),
            config.timings.loop_stall_timeout.as_secs_f64()
        )));
    }
    // A paused master keeps its loop beating, but a lease longer than the stall limit would
    // leave a stuck one leading past its restart. A renewal (limited by the query limit) must
    // fit a third of it, and leading stops a query limit before it ends.
    if config.timings.lease_period >= config.timings.loop_stall_timeout
        || config.timings.lease_period < config.timings.query_timeout * 3
    {
        return Err(AppError::BadArgument(format!(
            "the master's lease ({} s) must be at least three query_timeout ({} s) and shorter \
             than loop_stall_timeout ({} s)",
            config.timings.lease_period.as_secs_f64(),
            config.timings.query_timeout.as_secs_f64(),
            config.timings.loop_stall_timeout.as_secs_f64()
        )));
    }
    Ok(())
}

/// `name` as one safe path component, different for different names: bytes other than
/// letters, digits, `-`, `_` and `.` become `%XX`, and so does a leading `.`; an empty name is
/// `%`.
pub(super) fn file_name(name: &str) -> String {
    use std::fmt::Write as _;
    if name.is_empty() {
        return "%".to_owned();
    }
    let mut safe = String::new();
    for (i, b) in name.bytes().enumerate() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || (b == b'.' && i > 0) {
            safe.push(char::from(b));
        } else {
            let _ = write!(safe, "%{b:02X}");
        }
    }
    safe
}

/// The worker's environment as its tasks see it: its own program's folder first on `PATH`
/// (decision 532), so the `schedr-ctx` and `schedr` a task finds are this worker's build, as a
/// shell plugin's were already ([`crate::shell_plugin::script_path`]).
pub(super) fn tasks_agent_env(env: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut env = env.clone();
    if let Some(path) = crate::shell_plugin::script_path(env.get("PATH").map(String::as_str)) {
        env.insert("PATH".to_owned(), path);
    }
    env
}
