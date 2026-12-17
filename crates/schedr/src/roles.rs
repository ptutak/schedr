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

mod access;
mod database;
mod lease;
mod master;
mod settings;
#[cfg(test)]
mod tests;
mod ui;
mod webserver;
mod worker;
pub use access::{
    master_host, no_auth_warning, no_auth_warning_for, role_auth, role_tls, watch_tls,
    worker_identity,
};
use database::modified;
pub use database::{SCHEMA_RETRY, connect_database, once_reached, wait_for_schema};
pub use lease::{
    LeaseFuture, apply_change_notifications, lead, migrate_holding, migrate_leased, take_lease,
    unlimited, until_stopped,
};
#[cfg(test)]
use master::ready_while_leading;
pub use master::{master, serve_master};
use settings::file_name;
#[cfg(test)]
use settings::tasks_agent_env;
pub use settings::{
    ApiTimings, MasterOutbox, agent_settings, auth_timings, check_timeouts, client_timeouts,
    data_dir, discover_plugins, log_endpoint, log_mode, log_retention, master_outbox,
    master_settings, memory_text, memory_watch, secure_logs, services_memory, ui_timings,
    worker_timeouts,
};
pub(crate) use settings::{WorkerOf, fork_config, warn_without_dag_roots};
pub use ui::{LOCAL_DEPLOYMENT, LocalUi, check_ui_port, docs_dir, ui, ui_deployments, ui_postmen};
pub use webserver::{
    Mailbox, MailboxProof, check_mailbox_port, mailbox_port, serve_api, webserver,
};
pub use worker::{WorkerLinks, lock_journal, run_worker, worker};
#[cfg(test)]
use worker::{service_specs, wants_db_storage};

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
