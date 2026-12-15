//! The server roles as processes of their own (M2.1): `schedr master`, `schedr webserver` and
//! `schedr worker`, and the pieces `schedr standalone` runs together in one process.
//!
//! - **master:** the gRPC service workers connect to and the master's loop, on the database
//!   (Postgres, or SQLite on one host); it refuses an outdated schema (`schedr db migrate`
//!   runs first) and picks commands up at once on Postgres (`LISTEN/NOTIFY`), else by polling.
//! - **webserver:** the REST API on the same database.
//! - **worker:** the agent, connected to `[worker] master_url`, and its log endpoint (the
//!   webserver reads task logs from it), with log retention; no database.
//!
//! The internal links (worker → master, webserver → worker logs) use mTLS in `[tls] mode =
//! "app"` (the default: each role needs `[tls] ca`, `cert` and `key`, read again when they
//! change) and plain traffic in `mesh` mode, where a service mesh encrypts. SIGTERM and Ctrl-C
//! stop a role (a worker drains first). See archive/PROJECT.md, Architecture: Components and roles.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::ops::{Health, Ops, Starting, ops_line, serve_ops};
use prometheus_client::registry::Registry;
use schedr_agent::agent::{Agent, AgentSettings, NodeIdentity, ProcessExecutor};
use schedr_agent::attempt::WorkerSetup;
use schedr_agent::drain::DrainPeriods;
use schedr_agent::fork::{ForkConfig, ForkServers};
use schedr_agent::journal::Journal;
use schedr_agent::logs::LogEndpoint;
use schedr_agent::memory::{
    MIN_BUDGET, MemoryWatch, Reserve, WORKER_RESERVE, ceiling, cgroup_limit, show_size,
};
use schedr_agent::metrics::AgentMetrics;
use schedr_agent::parse::ParseLimits;
use schedr_agent::retention::{LogRetention, sweep_logs};
use schedr_api::auth::Auth;
use schedr_api::logs::HttpLogSource;
use schedr_api::metrics::ApiMetrics;
use schedr_api::{ApiState, router};
use schedr_config::config::{HiddenLimits, Timings};
use schedr_config::{AuthMode, AuthSection, Config, MemoryReserve, TlsMode};
use schedr_db::{Backend, Database, SchemaStatus, redact_password};
use schedr_master::core::{CoreError, MasterCore, Settings};
use schedr_master::lease::{Leadership, Renewal};
use schedr_master::metrics::MasterMetrics;
use schedr_master::notifications::Notifications;
use schedr_master::notifications::sender::{Backoff, Sender};
use schedr_master::problems::{ProblemKind, Problems};
use schedr_master::service::{Hub, LeaseLost};
use schedr_proto::pb::master_client::MasterClient;
use schedr_tls::{Protocol, Tls, TlsFiles, incoming};
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::app::{AppError, describe_status, role_config};
use crate::node::{MasterIdentity, heartbeat_master, new_master_id, webserver_node};
use schedr_api::views::NodeView;
use schedr_config::masked::masked;

#[cfg(test)]
mod tests;

/// Completes once `stop` turns `true`: how every part of a role learns to stop.
pub async fn until(mut stop: watch::Receiver<u32>) {
    let _ = stop.wait_for(|requests| *requests > 0).await;
}

/// How long open requests get once a stop is asked for, before they are cut: an event stream
/// never ends by itself, and a page reconnects to the next server (B26).
pub const REQUESTS_GRACE: Duration = Duration::from_secs(3);

/// `server` (shutting down gracefully on `stop`) until it ends; once `stop` asks, its open
/// requests get `grace` and are then cut.
///
/// # Errors
///
/// As the server.
pub async fn served(
    server: impl std::future::IntoFuture<Output = std::io::Result<()>>,
    stop: watch::Receiver<u32>,
    grace: Duration,
) -> std::io::Result<()> {
    let server = server.into_future();
    tokio::pin!(server);
    tokio::select! {
        done = &mut server => return done,
        () = until(stop) => {}
    }
    if let Ok(done) = tokio::time::timeout(grace, server).await {
        return done;
    }
    tracing::info!(
        "open requests (the pages' event streams) cut {}s after the stop",
        grace.as_secs()
    );
    Ok(())
}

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
const fn limit_u32(limit: usize) -> u32 {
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
fn timeline_settings(config: &Config) -> schedr_master::timeline::TimelineSettings {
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
fn parcel_settings(config: &Config) -> schedr_master::dispatch::parcels::ParcelSettings {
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
fn retention_settings(config: &Config) -> schedr_master::retention::RetentionSettings {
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
fn queue_depth(config: &Config) -> u32 {
    if !config.worker.queue {
        return 0;
    }
    let hundredths =
        u64::from(config.worker.slots) * u64::from(config.limits.queue_factor_hundredths);
    u32::try_from(hundredths.div_ceil(100)).unwrap_or(u32::MAX)
}

fn checked_memory(config: &Config, default_reserve: Reserve) -> Result<MemoryWatch, AppError> {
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
fn configured_plugins(config: &Config) -> schedr_agent::extensions::Plugins {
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

/// The role's TLS material by `[tls]`: none in `mesh` mode; in `app` mode the files, which
/// must be configured and usable.
///
/// # Errors
///
/// [`AppError::BadArgument`] when a file isn't configured, or can't be read or used.
pub fn role_tls(config: &Config) -> Result<Option<Tls>, AppError> {
    if config.tls.mode == TlsMode::Mesh {
        // No certificate reaches schedr there: the mesh's policy says who may call (decision 520).
        if config.tls.worker_identity == schedr_config::config::WorkerIdentity::Certificate {
            return Err(AppError::BadArgument(
                "[tls] worker_identity = \"certificate\" needs [tls] mode = \"app\": in mesh mode \
                 schedr sees no certificate; let only the workers' service account reach the \
                 master's gRPC port (an AuthorizationPolicy) instead"
                    .to_owned(),
            ));
        }
        return Ok(None);
    }
    if config.tls.reload_interval.is_zero() {
        return Err(AppError::BadArgument(
            "[tls] reload_interval must be longer than 0s (e.g. \"30s\")".to_owned(),
        ));
    }
    let file = |path: &Option<PathBuf>, key: &str| {
        path.clone().ok_or_else(|| {
            AppError::BadArgument(format!(
                "[tls] mode is `app` (the default), which needs [tls] {key} \
                 (SCHEDR_CONFIG__TLS__{}); or set [tls] mode = \"mesh\" behind a service mesh \
                 that encrypts the traffic between pods",
                key.to_uppercase()
            ))
        })
    };
    let files = TlsFiles {
        ca: file(&config.tls.ca, "ca")?,
        cert: file(&config.tls.cert, "cert")?,
        key: file(&config.tls.key, "key")?,
    };
    let names = schedr_tls::RoleNames::new(
        &config.tls.worker_name,
        &config.tls.ui_name,
        &config.tls.postman_name,
    );
    Tls::load(files, &names)
        .map(|tls| {
            tls.with_handshake_timeout(config.timings.handshake_timeout)
                .with_handshakes_at_once(config.limits.tls_handshakes_at_once)
        })
        .map(Some)
        .map_err(|e| AppError::BadArgument(e.to_string()))
}

/// Tasks' requests to the API (M4.11h): answered in one message to their worker, with room
/// for its envelope; fenced as the master's writes, so a call checked before another master
/// took over writes nothing after (Codex's review). Its API takes what the webserver's does:
/// both from `api`.
fn task_api(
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

/// The master's check that a worker call's certificate names the worker it says it is
/// (decision 520, `[tls] worker_identity = "certificate"` in `app` mode); none otherwise.
#[must_use]
pub fn worker_identity(config: &Config) -> Option<schedr_master::service::WorkerIdentity> {
    if config.tls.mode != TlsMode::App
        || config.tls.worker_identity != schedr_config::config::WorkerIdentity::Certificate
    {
        return None;
    }
    let worker_name = config.tls.worker_name.clone();
    Some(schedr_master::service::WorkerIdentity(std::sync::Arc::new(
        move |extensions: &tonic::Extensions, worker_id: &str| {
            extensions
                .get::<schedr_tls::Peer>()
                .ok_or_else(|| "the connection carries no certificate".to_owned())
                .and_then(|peer| peer.names_worker(worker_id, &worker_name))
        },
    )))
}

/// Reads the role's certificates again every `[tls] reload_interval` until `stop`.
pub fn watch_tls(tls: Option<&Tls>, config: &Config, stop: &watch::Receiver<u32>) {
    if let Some(tls) = tls {
        tokio::spawn(
            tls.clone()
                .watch(config.tls.reload_interval, until(stop.clone())),
        );
    }
}

/// `name` as one safe path component, different for different names: bytes other than
/// letters, digits, `-`, `_` and `.` become `%XX`, and so does a leading `.`; an empty name is
/// `%`.
fn file_name(name: &str) -> String {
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

/// Binds a TCP listener.
///
/// # Errors
///
/// [`AppError::BadArgument`] if the address can't be bound.
pub async fn listen(address: SocketAddr) -> Result<TcpListener, AppError> {
    TcpListener::bind(address)
        .await
        .map_err(|e| AppError::BadArgument(format!("can't listen on {address}: {e}")))
}

/// Starts the notification sender, unless `outbox` keeps them (`dags test`). Its HTTP client
/// is built there, off the way to ready (loading TLS roots takes a while).
fn spawn_sender(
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

/// The deployments `[ui] deployments` names, each with a client of its webserver's API.
///
/// # Errors
///
/// [`AppError::BadArgument`] for none, a name that isn't letters, digits, `-` and `_`, a name
/// given twice, a URL holding a credential, an unreadable token file, or an `https://` URL (a
/// webserver's UI port, over mTLS) without `tls`.
pub fn ui_deployments(
    config: &Config,
    tls: Option<&Tls>,
) -> Result<Vec<schedr_ui::Deployment<schedr_client::HttpTransport>>, AppError> {
    let listed = &config.ui.deployments;
    if listed.is_empty() {
        return Err(AppError::BadArgument(
            "`schedr ui` shows deployments: list them in [ui] deployments \
             ([[ui.deployments]] name = \"etl\", url = \"http://schedr-webserver.etl.svc:8080\")"
                .to_owned(),
        ));
    }
    let mut seen = std::collections::BTreeSet::new();
    listed
        .iter()
        .map(|d| {
            let plain = !d.name.is_empty()
                && d.name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
            if !plain {
                return Err(AppError::BadArgument(format!(
                    "[ui] deployments: `{}` must be letters, digits, `-` and `_` (it is in the \
                     UI's URLs)",
                    d.name
                )));
            }
            if !seen.insert(d.name.as_str()) {
                return Err(AppError::BadArgument(format!(
                    "[ui] deployments: `{}` is listed twice",
                    d.name
                )));
            }
            ui_target("deployments", &d.name, &d.url)?;
            let mut transport =
                schedr_client::HttpTransport::new(&d.url, schedr_client::Auth::None)
                    .with_timeouts(client_timeouts(config));
            if let Some(path) = &d.token_file {
                let token = schedr_api::auth::read_ui_token(path, config.timings.auth_recheck)
                    .map_err(|e| {
                        AppError::BadArgument(format!(
                            "[ui] deployments: `{}`'s token_file: {e}",
                            d.name
                        ))
                    })?;
                transport = transport.with_ui_token(token);
            }
            if d.url.starts_with("https://") {
                let tls = tls.ok_or_else(|| {
                    AppError::BadArgument(format!(
                        "[ui] deployments: `{}` is reached over mTLS (https://): set [tls] \
                         mode = \"app\" with this UI's certificate ([tls] ca, cert, key), \
                         named [tls] ui_name for the webserver",
                        d.name
                    ))
                })?;
                transport = transport.with_tls(tls.clone());
            }
            let proof = match (d.token_file.is_some(), d.url.starts_with("https://")) {
                (false, false) => "none",
                (true, false) => "token",
                (false, true) => "mTLS",
                (true, true) => "token and mTLS",
            };
            Ok(schedr_ui::Deployment {
                name: d.name.clone(),
                client: schedr_client::Client::new(
                    transport,
                    schedr_client::POLL_INTERVAL,
                    config.timings.client_command_wait,
                ),
                proof,
            })
        })
        .collect()
}

/// A URL a UI calls (`[[ui.deployments]]`, `[[ui.postmen]]`): `http://` or `https://`, a path
/// allowed (a gateway's prefix), but no user, password, query or fragment, which would sit in
/// the configuration and go out with every request (Grok's security review of M5.4h).
fn ui_target(list: &str, name: &str, url: &str) -> Result<(), AppError> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"));
    let authority = rest.map(|rest| rest.split('/').next().unwrap_or(rest));
    let plain = authority.is_some_and(|a| !a.is_empty() && !a.contains('@'))
        && !url.contains('?')
        && !url.contains('#');
    if plain {
        Ok(())
    } else {
        Err(AppError::BadArgument(format!(
            "[ui] {list}: `{name}`'s url {url:?} is `http://` or `https://`, a host, a port and \
             a path at most, with no user, password, query or fragment: its token goes in \
             token_file"
        )))
    }
}

/// The postmen of `[ui] postmen` (decision note 97), each with its view port's transport.
///
/// # Errors
///
/// [`AppError::BadArgument`] for a name that isn't letters, digits, `-` and `_`, a name given
/// twice, a URL holding a credential, an unreadable token file, or an `https://` URL without
/// `tls`.
pub fn ui_postmen(
    config: &Config,
    tls: Option<&Tls>,
) -> Result<Vec<schedr_ui::Postman<schedr_client::HttpTransport>>, AppError> {
    let mut seen = std::collections::BTreeSet::new();
    config
        .ui
        .postmen
        .iter()
        .map(|p| {
            let plain = !p.name.is_empty()
                && p.name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
            if !plain {
                return Err(AppError::BadArgument(format!(
                    "[ui] postmen: `{}` must be letters, digits, `-` and `_`",
                    p.name
                )));
            }
            if !seen.insert(p.name.as_str()) {
                return Err(AppError::BadArgument(format!(
                    "[ui] postmen: `{}` is listed twice",
                    p.name
                )));
            }
            ui_target("postmen", &p.name, &p.url)?;
            let mut transport =
                schedr_client::HttpTransport::new(&p.url, schedr_client::Auth::None)
                    .with_timeouts(client_timeouts(config));
            if let Some(path) = &p.token_file {
                let token = schedr_api::auth::read_ui_token(path, config.timings.auth_recheck)
                    .map_err(|e| {
                        AppError::BadArgument(format!(
                            "[ui] postmen: `{}`'s token_file: {e}",
                            p.name
                        ))
                    })?;
                transport = transport.with_ui_token(token);
            }
            if p.url.starts_with("https://") {
                let tls = tls.ok_or_else(|| {
                    AppError::BadArgument(format!(
                        "[ui] postmen: `{}` is reached over mTLS (https://): set [tls] mode = \
                         \"app\" with this UI's certificate ([tls] ca, cert, key), named [tls] \
                         ui_name for the postman",
                        p.name
                    ))
                })?;
                transport = transport.with_tls(tls.clone());
            }
            let proof = match (p.token_file.is_some(), p.url.starts_with("https://")) {
                (false, false) => "none",
                (true, false) => "token",
                (false, true) => "mTLS",
                (true, true) => "token and mTLS",
            };
            Ok(schedr_ui::Postman {
                name: p.name.clone(),
                transport,
                proof,
            })
        })
        .collect()
}

/// Runs `schedr ui`: the web UI over the webservers of `[ui] deployments`, until a signal.
///
/// # Errors
///
/// [`AppError::BadArgument`] for bad `[ui]` settings, a port that can't be bound, or the
/// HTTP server failing.
pub async fn ui(config: &Config) -> Result<(), AppError> {
    // Certificates only where a deployment or postman is reached over mTLS (`app` is the
    // default mode).
    let mtls = config
        .ui
        .deployments
        .iter()
        .map(|d| &d.url)
        .chain(config.ui.postmen.iter().map(|p| &p.url))
        .any(|url| url.starts_with("https://"));
    let tls = if mtls { role_tls(config)? } else { None };
    let (deployments, postmen) = if config.ui.postmen.is_empty() {
        (ui_deployments(config, tls.as_ref())?, Vec::new())
    } else {
        if !config.ui.deployments.is_empty() {
            return Err(AppError::BadArgument(
                "[ui] lists both deployments and postmen: a UI shows deployments, or postmen as \
                 the federated postman UI (decision note 97); run one `schedr ui` for each"
                    .to_owned(),
            ));
        }
        (Vec::new(), ui_postmen(config, tls.as_ref())?)
    };
    let stop = stop_on_signal();
    watch_tls(tls.as_ref(), config, &stop);
    let health = Health::new(config.timings.loop_stall_timeout);
    let ready = health.starting("ui");
    let ops = Ops::new(Registry::default(), health.clone());
    start_ops(config, "ui", ops, &stop).await?;
    let address = SocketAddr::new(config.ui.bind, config.ui.port);
    let listener = listen(address).await?;
    let bound = listener.local_addr().unwrap_or(address);
    let auth = role_auth(
        "ui",
        &config.ui.auth,
        bound,
        None,
        auth_timings(&config.timings, &config.limits),
    )?;
    if config.ui.auth.mode == AuthMode::None
        && let Some(warning) =
            no_auth_warning_for("the web UI", bound, "set [ui] bind = \"127.0.0.1\"")
    {
        tracing::warn!("{warning}");
    }
    let names: Vec<&str> = deployments
        .iter()
        .map(|d| d.name.as_str())
        .chain(postmen.iter().map(|p| p.name.as_str()))
        .collect();
    tracing::info!(
        "schedr ui: on http://{bound} ({}: {})",
        if postmen.is_empty() {
            "deployments"
        } else {
            "postmen, the federated postman UI"
        },
        names.join(", ")
    );
    let app = schedr_ui::router(schedr_ui::Ui {
        deployments,
        postmen,
        docs_dir: docs_dir(config),
        timings: ui_timings(&config.timings, &config.limits),
        auth,
        config: masked(config),
        process_id: crate::node::process_id().to_owned(),
        host: crate::node::host_name(),
    });
    ready.ready();
    let server = axum::serve(listener, app).with_graceful_shutdown(until(stop.clone()));
    served(server, stop, config.timings.requests_grace)
        .await
        .map_err(|e| AppError::BadArgument(format!("HTTP server: {e}")))
}

/// The web UI `schedr standalone` serves next to its API, over its own deployment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalUi {
    /// The documentation site, when there is one (see [`docs_dir`]).
    pub docs_dir: Option<PathBuf>,
    /// How its live pages are paced.
    pub timings: schedr_ui::live::UiTimings,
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

/// The name of the deployment `schedr standalone`'s UI shows (in its URLs).
pub const LOCAL_DEPLOYMENT: &str = "default";

/// `[ui] docs_dir` when it is a directory; `None` otherwise (`""`, or not there: no `/docs`).
#[must_use]
pub fn docs_dir(config: &Config) -> Option<PathBuf> {
    let dir = &config.ui.docs_dir;
    (!dir.as_os_str().is_empty() && dir.is_dir()).then(|| dir.clone())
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
async fn serve_mailbox(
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
fn proven_postman(routes: axum::Router) -> axum::Router {
    routes.layer(axum::middleware::map_request(
        |mut request: axum::extract::Request| async move {
            request
                .extensions_mut()
                .insert(schedr_api::auth::ProvenPostman);
            request
        },
    ))
}

/// How a part of a role is observed: its metrics (registered by the caller), the health it
/// reports its loops to, and the readiness it sets once started.
#[derive(Debug)]
pub struct Observed<'a, M> {
    /// The part's metrics.
    pub metrics: M,
    /// The role's health.
    pub health: &'a Health,
    /// The part's readiness.
    pub ready: Starting,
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
fn served_logs(agent: &AgentSettings) -> LogEndpoint {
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
fn service_specs(agent: &AgentSettings) -> Vec<schedr_agent::service::ServiceSpec> {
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
fn private_dir(dir: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt as _;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
}

/// Whether a worker's configuration asks for the `db` secret storage (decision 511): a storage
/// of that type, or `db` as the default.
fn wants_db_storage(section: &schedr_config::config::SecretStorageSection) -> bool {
    section
        .storages
        .values()
        .any(|s| s.kind == schedr_config::config::SecretStorageType::Db)
        || section.default.as_deref() == Some(schedr_config::loader::DB_STORAGE)
}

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
fn modified(status: &SchemaStatus) -> AppError {
    AppError::BadArgument(format!(
        "the database schema is {}",
        describe_status(status)
    ))
}

/// The warning for the REST API listening on `address` beyond loopback: it has no
/// authentication of its own until the auth modes (M3.5). `alternative` says how to keep it
/// local.
#[must_use]
pub fn no_auth_warning(address: SocketAddr, alternative: &str) -> Option<String> {
    no_auth_warning_for("the REST API", address, alternative)
}

/// As [`no_auth_warning`], for `what` (`the REST API`, `the web UI`).
#[must_use]
pub fn no_auth_warning_for(what: &str, address: SocketAddr, alternative: &str) -> Option<String> {
    (!address.ip().is_loopback()).then(|| {
        format!(
            "{what} signs no one in (auth mode `none`) and listens on {address}: keep it \
             behind an authenticating proxy or mesh, use the `proxy_header` or `basic` mode, \
             or {alternative}"
        )
    })
}

/// Who the user is for the role `what` (`webserver`, `ui`) listening on `address`, by `section`; a
/// UI trusted by the token in `ui_token_file`. The safety rules (see archive/PROJECT.md,
/// Authentication): `proxy_header` beyond a loopback address only with `allow_remote` (anything
/// reaching it around the proxy could name any user), `basic` only with `behind_tls_proxy`
/// (passwords would cross the network in the clear).
///
/// # Errors
///
/// [`AppError::BadArgument`] when a rule refuses it, or the token or users can't be read.
pub fn role_auth(
    what: &str,
    section: &AuthSection,
    address: SocketAddr,
    ui_token_file: Option<&std::path::Path>,
    timings: schedr_api::auth::AuthTimings,
) -> Result<Auth, AppError> {
    let remote = !address.ip().is_loopback();
    match section.mode {
        AuthMode::ProxyHeader if remote && !section.allow_remote => {
            return Err(AppError::BadArgument(format!(
                "[{what}.auth] mode = \"proxy_header\" on {address}, beyond a loopback address: \
                 anything reaching it around the sign-in proxy could name any user. Listen on \
                 127.0.0.1 behind the proxy, or set [{what}.auth] allow_remote = true when only \
                 the proxy can reach it"
            )));
        }
        AuthMode::Basic if remote && !section.behind_tls_proxy => {
            return Err(AppError::BadArgument(format!(
                "[{what}.auth] mode = \"basic\" on {address}, beyond a loopback address, over \
                 plain HTTP: passwords would cross the network in the clear. End TLS in a proxy \
                 in front and set [{what}.auth] behind_tls_proxy = true, or listen on 127.0.0.1"
            )));
        }
        _ => {}
    }
    let token = ui_token_file
        .map(|path| {
            schedr_api::auth::read_ui_token(path, timings.recheck)
                .map_err(|e| AppError::BadArgument(format!("[webserver] ui_token_file: {e}")))
        })
        .transpose()?;
    Auth::from_config(section, token, timings)
        .map_err(|e| AppError::BadArgument(format!("[{what}.auth] {e}")))
}

/// Checks `[worker] master_url` and returns its host: an `https://` URL with a host in `app`
/// mode (the master's certificate must name the host), an `http://` one in `mesh` mode.
///
/// # Errors
///
/// [`AppError::BadArgument`] for anything else, saying what is expected.
pub fn master_host(url: &str, mode: TlsMode) -> Result<String, AppError> {
    let (scheme, example, mode_name) = match mode {
        TlsMode::App => ("https", "https://schedr-master:8070", "app"),
        TlsMode::Mesh => ("http", "http://schedr-master:8070", "mesh"),
    };
    let bad = |why: &str| {
        AppError::BadArgument(format!(
            "[worker] master_url `{url}` {why}: give the master's gRPC URL, e.g. {example}"
        ))
    };
    let uri = url
        .parse::<tonic::transport::Uri>()
        .map_err(|_| bad("isn't a URL"))?;
    match uri.scheme_str() {
        Some(given) if given == scheme => {}
        Some("http" | "https") => {
            return Err(bad(&format!(
                "needs the {scheme}:// scheme with [tls] mode `{mode_name}`"
            )));
        }
        _ => return Err(bad(&format!("needs the {scheme}:// scheme"))),
    }
    uri.host()
        .map(str::to_owned)
        .ok_or_else(|| bad("has no host"))
}

/// Keeps a master `ready` only while it leads (B165): a paused master, or one whose lease was
/// taken over, gets no new workers from a Service, as a standby gets none. Ends with its hub.
async fn ready_while_leading(ready: Starting, mut leading: watch::Receiver<bool>) {
    loop {
        ready.set(*leading.borrow_and_update());
        if leading.changed().await.is_err() {
            break;
        }
    }
}

/// A count of stop requests (Ctrl-C or SIGTERM): the first stops a role (a worker drains), a
/// second makes a draining worker interrupt its tasks at once. The SIGTERM handler is
/// registered before this returns, so a SIGTERM right after start still stops the role
/// gracefully.
#[must_use]
pub fn stop_on_signal() -> watch::Receiver<u32> {
    let (stop, stopped) = watch::channel(0);
    let terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate());
    tokio::spawn(async move {
        let mut terminate = terminate
            .map_err(|error| tracing::warn!(%error, "can't watch SIGTERM; Ctrl-C only"))
            .ok();
        let mut ctrl_c = true;
        loop {
            let sigterm = async {
                match &mut terminate {
                    Some(signal) => signal.recv().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                watched = tokio::signal::ctrl_c(), if ctrl_c => {
                    if let Err(error) = watched {
                        tracing::warn!(%error, "can't watch Ctrl-C; SIGTERM only");
                        ctrl_c = false;
                        continue;
                    }
                }
                Some(()) = sigterm => {}
            }
            stop.send_modify(|requests| *requests += 1);
        }
    });
    stopped
}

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
async fn while_holding<T>(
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
async fn still_held(lead: &mut Leadership) -> Result<(), AppError> {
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

/// Binds the ops port (`[ops] bind` : `port`) and serves `ops` there until `stop`, logging
/// the address as `schedr <role>: ops on http://<address>`. The address bound, and the
/// server's task, ended once it stopped (the roles leave it running; a test waits for it).
///
/// # Errors
///
/// [`AppError::BadArgument`] if the address can't be bound.
pub async fn start_ops(
    config: &Config,
    role: &str,
    ops: Ops,
    stop: &watch::Receiver<u32>,
) -> Result<(SocketAddr, tokio::task::JoinHandle<()>), AppError> {
    let address = SocketAddr::new(config.ops.bind, config.ops.port);
    let listener = listen(address).await?;
    let bound = listener.local_addr().unwrap_or(address);
    tracing::info!("schedr {role}: {}", ops_line(bound));
    let stop = stop.clone();
    let serving = tokio::spawn(async move {
        if let Err(error) = serve_ops(listener, ops, stop).await {
            tracing::error!(%error, "the ops port failed");
        }
    });
    Ok((bound, serving))
}

/// How a role's internal links are protected, for its startup line.
fn links_text(tls: Option<&Tls>) -> &'static str {
    if tls.is_some() {
        "mTLS"
    } else {
        "plain: tls mode `mesh`"
    }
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

/// Checks that `[webserver] ui_port_in_mesh` is set only in `[tls] mode = "mesh"`.
///
/// # Errors
///
/// [`AppError::BadArgument`] in `app` mode, where the UI port proves `schedr ui` by its
/// certificate.
pub fn check_ui_port(config: &Config) -> Result<(), AppError> {
    if config.webserver.ui_port_in_mesh && config.tls.mode == TlsMode::App {
        return Err(AppError::BadArgument(
            "[webserver] ui_port_in_mesh is for [tls] mode = \"mesh\": in \"app\" mode the UI \
             port proves `schedr ui` by its certificate"
                .to_owned(),
        ));
    }
    Ok(())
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
    let config = role_config(config, env, false)?;
    let data_dir = data_dir(&config, env)?;
    tokio::fs::create_dir_all(&data_dir)
        .await
        .map_err(|e| AppError::BadArgument(format!("can't create {}: {e}", data_dir.display())))?;
    warn_without_dag_roots(&config, false);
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

/// The worker's environment as its tasks see it: its own program's folder first on `PATH`
/// (decision 532), so the `schedr-ctx` and `schedr` a task finds are this worker's build, as a
/// shell plugin's were already ([`crate::shell_plugin::script_path`]).
fn tasks_agent_env(env: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut env = env.clone();
    if let Some(path) = crate::shell_plugin::script_path(env.get("PATH").map(String::as_str)) {
        env.insert("PATH".to_owned(), path);
    }
    env
}
