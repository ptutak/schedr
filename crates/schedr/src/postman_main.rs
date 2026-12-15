//! The `schedr-postman` executable (decision 543, decision notes 78 to 80): beside `schedr` and
//! `schedr-ctx` in the wheel and the images (decision note 79). Its work is the
//! `schedr_postman` crate's; only this executable uses it, so `schedr` never links it nor the
//! buses' libraries. The configuration, logging and ops port are every schedr role's, its
//! certificate from `[tls]` where a deployment is reached over `https://`.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::{self, IsTerminal as _, Write};
use std::path::{Path, PathBuf};

use clap::{Parser, Subcommand};
use prometheus_client::registry::Registry;
use schedr_config::config::Config;
use schedr_postman::http::{HttpMailbox, Introduction, Timeouts};

use schedr_bin::VERSION;
use schedr_bin::app::{self, AppError};
use schedr_bin::ops::{Health, Ops};
use schedr_bin::roles;

/// `schedr-postman`: carries messages between the deployments of its federation.
#[derive(Debug, Parser)]
#[command(name = "schedr-postman", version = VERSION)]
struct Cli {
    /// The configuration file (`[postman]`, `[tls]`, `[log]`, `[ops]`), as schedr's roles read
    /// theirs: `SCHEDR_CONFIG` names one too, `SCHEDR_CONFIG__*` overrides it.
    #[arg(long, short = 'c', global = true)]
    config: Option<PathBuf>,
    /// Without one, it runs.
    #[command(subcommand)]
    command: Option<Command>,
}

/// What it does besides running.
#[derive(Debug, Subcommand)]
enum Command {
    /// Its Ed25519 key pair.
    Keys {
        /// What to do with it.
        #[command(subcommand)]
        command: KeysCommand,
    },
}

/// `schedr-postman keys ...`.
#[derive(Debug, Subcommand)]
enum KeysCommand {
    /// Makes a key pair: writes the private key to FILE (a new file, mode 0600) for
    /// `[postman] key_file`, and prints the public key for other federations' postmen to list.
    New {
        /// Where the private key goes.
        file: PathBuf,
    },
}

/// Runs `schedr-postman` with `args`; its exit code.
fn run(
    args: impl IntoIterator<Item = OsString>,
    env: &BTreeMap<String, String>,
    read: impl Fn(&Path) -> io::Result<String>,
    stdout_is_terminal: bool,
    out: &mut impl Write,
    err: &mut impl Write,
) -> u8 {
    let cli = match Cli::try_parse_from(args) {
        Ok(cli) => cli,
        Err(e) => {
            let code = if e.use_stderr() { 2 } else { 0 };
            let _ = if e.use_stderr() {
                write!(err, "{e}")
            } else {
                write!(out, "{e}")
            };
            return code;
        }
    };
    if let Some(Command::Keys {
        command: KeysCommand::New { file },
    }) = &cli.command
    {
        return match schedr_postman::keys::Keys::create(file) {
            Ok(keys) => {
                let _ = writeln!(
                    out,
                    "{}\nthe public key of {}: list it in other federations' \
                     [[postman.peers]] keys",
                    keys.public(),
                    file.display()
                );
                0
            }
            Err(e) => report(err, &e.to_string()),
        };
    }
    let config = match app::load_config(cli.config.as_deref(), env, read) {
        Ok(config) => config,
        Err(e) => return report(err, &e.to_string()),
    };
    if let Err(message) = schedr_bin::logging::init(&config.log, stdout_is_terminal) {
        return report(err, &message);
    }
    for name in config
        .timings
        .overridden
        .iter()
        .chain(&config.limits.overridden)
    {
        tracing::warn!("{name} is set: an unsupported setting, at your own risk");
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => return report(err, &format!("can't start the async runtime: {e}")),
    };
    match runtime.block_on(serve(&config)) {
        Ok(()) => 0,
        Err(e) => report(err, &e.to_string()),
    }
}

fn report(err: &mut impl Write, message: &str) -> u8 {
    let _ = writeln!(err, "error: {message}");
    1
}

/// The postman until SIGTERM or SIGINT: its ops port first, then its rounds.
///
/// # Errors
///
/// [`AppError::BadArgument`] when `[postman]` or a file it names can't be used, and the ops
/// port's or `[tls]`'s errors.
async fn serve(config: &Config) -> Result<(), AppError> {
    let plan =
        schedr_postman::Plan::of(config).map_err(|e| AppError::BadArgument(e.to_string()))?;
    // Certificates where a deployment is reached over mTLS, or the view port proves the UI by
    // its certificate: in `app` mode with `[tls]`'s files given (decision note 97). Without
    // them the view is proven by its token: `app` is the default mode, and a postman reaching
    // its deployments over plain HTTP has no certificate (a regression caught in M5.4g).
    let mtls = plan.targets.iter().any(|t| t.url.starts_with("https://"));
    let certified =
        config.tls.mode == schedr_config::config::TlsMode::App && config.tls.ca.is_some();
    let tls = if mtls || certified {
        roles::role_tls(config)?
    } else {
        None
    };
    // An https:// deployment with no certificate to present can't work: said at the start, as
    // `schedr ui` says it (agy's review of M5.4d).
    if let Some(target) = plan.targets.iter().find(|t| t.url.starts_with("https://"))
        && tls.is_none()
    {
        return Err(AppError::BadArgument(format!(
            "[[postman.deployments]] `{}` is reached over mTLS (https://): set [tls] mode = \
             \"app\" with this postman's certificate ([tls] ca, cert, key), named [tls] \
             postman_name for the webserver, or use http:// in a mesh",
            target.name
        )));
    }
    let stop = roles::stop_on_signal();
    roles::watch_tls(tls.as_ref(), config, &stop);
    let health = Health::new(config.timings.loop_stall_timeout);
    let ready = health.starting("postman");
    let mut registry = Registry::default();
    let metrics = schedr_postman::metrics::Metrics::registered(&mut registry);
    roles::start_ops(config, "postman", Ops::new(registry, health.clone()), &stop).await?;
    let copy = uuid::Uuid::now_v7().to_string();
    let mailbox_of = || {
        HttpMailbox::new(
            Timeouts {
                connect: config.timings.client_connect_timeout,
                request: config.timings.client_request_timeout,
            },
            tls.clone(),
            Introduction {
                postman: plan.id.clone(),
                copy: copy.clone(),
                federation: plan.settings.federation.clone(),
                version: VERSION.to_owned(),
            },
        )
    };
    let mailbox = mailbox_of();
    let view_tx = start_view(
        config,
        &plan,
        (&copy, tls.clone()),
        mailbox_of(),
        stop.clone(),
    )
    .await?;
    let names: Vec<&str> = plan.targets.iter().map(|t| t.name.as_str()).collect();
    tracing::info!(
        "schedr-postman {}: federation {}, copy {copy}, deployments: {}{}",
        plan.id,
        plan.settings.federation,
        names.join(", "),
        plan.keys
            .as_ref()
            .map(|k| format!(", public key {}", k.public()))
            .unwrap_or_default()
    );
    let mut buses = Vec::new();
    for bus in &plan.buses {
        let driver = bus
            .open(plan.bus_most.0, plan.bus_timing)
            .map_err(|e| AppError::BadArgument(e.to_string()))?;
        tracing::info!(bus = %bus.name, prefix = %bus.prefix, reader = %bus.reader, "a bus: {bus:?}");
        buses.push((bus.name.clone(), driver));
    }
    let postman = schedr_postman::Postman::new(mailbox, plan.settings, plan.targets, metrics)
        .with_buses(
            buses,
            schedr_postman::Carry {
                id: plan.id.clone(),
                keys: plan.keys,
                peers: plan.peers,
                waiting_most: plan.bus_most.0,
                read_most: plan.bus_most.1,
            },
        )
        .with_reporting(schedr_postman::report::Reporting::new(
            plan.reporting.0,
            plan.reporting.1,
            (std::time::Instant::now(), plan.reporting.2),
        ));
    let postman = match view_tx {
        Some(view) => postman.with_view(view),
        None => postman,
    };
    ready.ready();
    schedr_postman::run(postman, plan.round, plan.peek, roles::until(stop)).await;
    tracing::info!("schedr-postman: stopped");
    Ok(())
}

fn main() {
    let env: BTreeMap<String, String> = schedr_bin::ctx::env_from(std::env::vars_os());
    let code = run(
        std::env::args_os(),
        &env,
        |path| std::fs::read_to_string(path),
        std::io::stdout().is_terminal(),
        &mut std::io::stdout(),
        &mut std::io::stderr(),
    );
    // Not glibc's exit: the Kafka bus's threads may still be closing librdkafka's clients, never
    // waited for (decision note 112), and that exit isn't safe beside them (B359, decision 553).
    schedr_exit::exit_now(code)
}

#[cfg(test)]
#[path = "postman_main/tests.rs"]
mod tests;

/// Each round's snapshot (none before the first round ends).
type Snapshots = tokio::sync::watch::Receiver<Option<schedr_postman::view::Snapshot>>;

/// Its copies' reports as a deployment last gave them (none: none answered with this copy's).
type CopiesReports =
    tokio::sync::watch::Receiver<Option<Vec<schedr_api::views::PostmanReportView>>>;

/// What the view port answers from: each round's snapshot, who answers, and its copies'
/// reports as [`read_reports`] last read them. A request calls no deployment (agy's review of
/// M5.4g: one hung deployment held every answer past the UI's wait).
#[derive(Clone)]
struct View {
    snapshot: Snapshots,
    reports: CopiesReports,
    who: schedr_postman::view::Who,
    fresh_for: std::time::Duration,
}

/// `GET /view`: this postman's view, its counts its copies' (decision note 97).
///
/// # Errors
///
/// 503 until its first round ends: before it, the view would say it serves nothing, on no bus,
/// trusting no one (agy's review of M5.4g).
async fn answer_view(
    axum::extract::State(view): axum::extract::State<View>,
) -> Result<axum::Json<schedr_api::messages::PostmanView>, schedr_api::error::ApiError> {
    let Some(snapshot) = view.snapshot.borrow().clone() else {
        return Err(schedr_api::error::ApiError::Unavailable(
            "the postman is starting: its first round hasn't ended yet (its buses open first); \
             ask again in a moment"
                .to_owned(),
        ));
    };
    let reports = view.reports.borrow().clone();
    Ok(axum::Json(schedr_postman::view::view(
        &view.who,
        &snapshot,
        reports.as_deref(),
        (jiff::Timestamp::now(), view.fresh_for),
    )))
}

/// Reads its copies' reports back once a report period, until `stop`: from the first
/// deployment whose answer holds this copy's own fresh report, those not down first; none
/// such, none (the view then gives this copy's own counts, said so). Each call within the
/// client's timeouts, off the view's requests.
async fn read_reports(
    (mailbox, targets): (HttpMailbox, Vec<schedr_postman::Target>),
    (snapshot, who, fresh_for, every): (
        Snapshots,
        schedr_postman::view::Who,
        std::time::Duration,
        std::time::Duration,
    ),
    reports: tokio::sync::watch::Sender<Option<Vec<schedr_api::views::PostmanReportView>>>,
    mut stop: tokio::sync::watch::Receiver<u32>,
) {
    loop {
        let down: std::collections::BTreeSet<String> = snapshot
            .borrow()
            .iter()
            .flat_map(|s| &s.deployments)
            .filter(|d| d.down.is_some())
            .map(|d| d.name.clone())
            .collect();
        let mut ordered: Vec<&schedr_postman::Target> = targets.iter().collect();
        ordered.sort_by_key(|t| down.contains(&t.name));
        let read = mailbox
            .first_reports(&ordered, |given| {
                schedr_postman::view::holds(given, &who, (jiff::Timestamp::now(), fresh_for))
            })
            .await;
        reports.send_replace(read);
        tokio::select! {
            () = tokio::time::sleep(every) => {}
            _ = stop.changed() => return,
        }
    }
}

/// How the view port takes `schedr ui`.
enum ViewProof<'a, T> {
    /// By its certificate, this postman's `[tls]`.
    Certificate(T),
    /// By its token, in this file.
    Token(&'a std::path::Path),
    /// Not at all: the view isn't served.
    None,
}

/// How the view port is proven, as the mailbox port is (`messages/postman-ui/view`): in `app`
/// mode by the UI's certificate, this postman's `tls`, never a token; elsewhere (a mesh) by
/// `token_file`'s token; neither, not served. An `app`-mode postman without its certificate
/// (its deployments over plain HTTP) still runs, its view not served.
///
/// # Errors
///
/// A token file in `app` mode: ignored without a word otherwise (agy's review of M5.4g).
fn view_proof<T>(
    app: bool,
    tls: Option<T>,
    token_file: Option<&std::path::Path>,
) -> Result<ViewProof<'_, T>, AppError> {
    match (app, tls, token_file) {
        (true, _, Some(_)) => Err(AppError::BadArgument(
            "[postman] view_token_file is set, but [tls] mode is \"app\" (the default), where \
             the view port takes only schedr ui's certificate, as the mailbox port does: remove \
             view_token_file and give this postman its certificate ([tls] ca, cert, key; the UI's \
             names [tls] ui_name), or set [tls] mode = \"mesh\" behind a mesh"
                .to_owned(),
        )),
        (true, Some(tls), None) => Ok(ViewProof::Certificate(tls)),
        (false, _, Some(path)) => Ok(ViewProof::Token(path)),
        (true | false, _, None) => Ok(ViewProof::None),
    }
}

/// `routes` answering only a request carrying `token` (`X-Schedr-Ui-Token`); any other, a 403
/// saying why, in JSON as every port's errors are (agy's review of M5.4g: plain text read as
/// `null` in the UI).
fn token_guarded(routes: axum::Router, token: schedr_api::auth::UiToken) -> axum::Router {
    routes.layer(axum::middleware::from_fn(
        move |request: axum::extract::Request, next: axum::middleware::Next| {
            let proven = schedr_api::auth::ui_token_matches(&token, request.headers());
            async move {
                if proven {
                    next.run(request).await
                } else {
                    use axum::response::IntoResponse as _;
                    schedr_api::error::ApiError::Forbidden(
                        "the view is for `schedr ui` alone, proven by its token ([[ui.postmen]] \
                         token_file, the one in [postman] view_token_file): none was given, or \
                         another"
                            .to_owned(),
                    )
                    .into_response()
                }
            }
        },
    ))
}

/// The view port (decision note 97), as `config` has it proven: by the UI's certificate in
/// `app` mode (with `tls`), else by its token (`[postman] view_token_file`); neither: not
/// served, said once. Its server, to run until `stop`.
///
/// # Errors
///
/// The port can't be bound or its token file read.
async fn view_server(
    config: &Config,
    tls: Option<schedr_tls::Tls>,
    view: View,
    stop: tokio::sync::watch::Receiver<u32>,
) -> Result<Option<impl std::future::Future<Output = std::io::Result<()>> + use<>>, AppError> {
    let routes = axum::Router::new()
        .route(
            schedr_api::messages::VIEW_PATH,
            axum::routing::get(answer_view),
        )
        .with_state(view);
    let app = config.tls.mode == schedr_config::config::TlsMode::App;
    let (tls, routes, how) = match view_proof(app, tls, config.postman.view_token_file.as_deref())?
    {
        ViewProof::Certificate(tls) => (Some(tls), routes, "mTLS, the UI's certificate"),
        ViewProof::Token(path) => {
            let token = schedr_api::auth::read_ui_token(path, config.timings.auth_recheck)
                .map_err(|e| AppError::BadArgument(format!("[postman] view_token_file: {e}")))?;
            (
                None,
                token_guarded(routes, token),
                "its token, [postman] view_token_file",
            )
        }
        ViewProof::None => {
            tracing::info!(
                "schedr-postman: no view port for the federated postman UI (to serve it: its \
                 certificate in [tls] mode = \"app\", or [postman] view_token_file in a mesh)"
            );
            return Ok(None);
        }
    };
    let address = view_address(config);
    let listener = roles::listen(address).await?;
    let bound = listener.local_addr().unwrap_or(address);
    tracing::info!("schedr-postman: its view for the federated postman UI on {bound} ({how})");
    let connections = schedr_tls::incoming(
        listener,
        tls,
        schedr_tls::Protocol::Ui,
        config.timings.accept_retry,
    )
    .map_err(|e| AppError::BadArgument(format!("the view port: {e}")))?;
    let grace = config.timings.requests_grace;
    Ok(Some(roles::served(
        axum::serve(connections, routes).with_graceful_shutdown(roles::until(stop.clone())),
        stop,
        grace,
    )))
}

/// Where the view port listens: `[postman] bind` and `view_port` (Grok's security review of
/// M5.4h: it listened on every interface whatever the config said).
fn view_address(config: &Config) -> std::net::SocketAddr {
    std::net::SocketAddr::new(config.postman.bind, config.postman.view_port)
}

/// Starts the view port, if served (decision note 97), its server and its reports' reader on
/// tasks of their own; where each round's snapshot goes (none: not served).
///
/// # Errors
///
/// As [`view_server`].
async fn start_view(
    config: &Config,
    plan: &schedr_postman::Plan,
    (copy, tls): (&str, Option<schedr_tls::Tls>),
    mailbox: HttpMailbox,
    stop: tokio::sync::watch::Receiver<u32>,
) -> Result<Option<tokio::sync::watch::Sender<Option<schedr_postman::view::Snapshot>>>, AppError> {
    let (view_tx, view_rx) = tokio::sync::watch::channel(None);
    let (reports_tx, reports_rx) = tokio::sync::watch::channel(None);
    let who = schedr_postman::view::Who {
        id: plan.id.clone(),
        federation: plan.settings.federation.clone(),
        version: VERSION.to_owned(),
        copy: copy.to_owned(),
    };
    // A copy's report older than four of its periods is a copy gone.
    let (every, fresh_for) = (plan.reporting.0, plan.reporting.0.saturating_mul(4));
    let view = View {
        snapshot: view_rx.clone(),
        reports: reports_rx,
        who: who.clone(),
        fresh_for,
    };
    let Some(server) = view_server(config, tls, view, stop.clone()).await? else {
        return Ok(None);
    };
    tokio::spawn(async move {
        if let Err(error) = server.await {
            tracing::error!(%error, "schedr-postman: the view port failed");
        }
    });
    tokio::spawn(read_reports(
        (mailbox, plan.targets.clone()),
        (view_rx, who, fresh_for, every),
        reports_tx,
        stop,
    ));
    Ok(Some(view_tx))
}
