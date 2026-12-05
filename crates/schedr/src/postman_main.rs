//! The `schedr-postman` executable (decision 543, decision notes 78 to 80): beside `schedr` and
//! `schedr-ctx` in the wheel and the images (decision note 79). Its work is the
//! `schedr_postman` crate's; only this executable uses it, so `schedr` never links it nor the
//! buses' libraries. The configuration, logging and ops port are every schedr role's, its
//! certificate from `[tls]` where a deployment is reached over `https://`.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::{self, IsTerminal as _, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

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
    // Certificates only where a deployment is reached over mTLS.
    let mtls = plan.targets.iter().any(|t| t.url.starts_with("https://"));
    let tls = if mtls { roles::role_tls(config)? } else { None };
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
    let mailbox = HttpMailbox::new(
        Timeouts {
            connect: config.timings.client_connect_timeout,
            request: config.timings.client_request_timeout,
        },
        tls,
        Introduction {
            postman: plan.id.clone(),
            copy: copy.clone(),
            federation: plan.settings.federation.clone(),
            version: VERSION.to_owned(),
        },
    );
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
            .open(plan.bus_most.0, plan.bus_timeout)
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
    ready.ready();
    schedr_postman::run(postman, plan.round, roles::until(stop)).await;
    tracing::info!("schedr-postman: stopped");
    Ok(())
}

fn main() -> ExitCode {
    let env: BTreeMap<String, String> = schedr_bin::ctx::env_from(std::env::vars_os());
    ExitCode::from(run(
        std::env::args_os(),
        &env,
        |path| std::fs::read_to_string(path),
        std::io::stdout().is_terminal(),
        &mut std::io::stdout(),
        &mut std::io::stderr(),
    ))
}

#[cfg(test)]
#[path = "postman_main/tests.rs"]
mod tests;
