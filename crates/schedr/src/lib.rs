//! The schedr binary's library part: everything `main.rs` runs, kept here so it can be tested.
//!
//! [`run`] takes the arguments, the environment, a file reader and the output streams as
//! inputs, so the whole command line can be exercised in unit tests.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::{self, Write};
use std::path::Path;

use clap::Parser;
use clap::error::ErrorKind;

pub mod app;
pub mod cli;
pub use schedr_client as client;
/// The in-task CLI, in its own crate for the small `schedr-ctx` program (M5.3c).
pub use schedr_ctx as ctx;
pub mod interpreter;
pub mod local;
pub mod logging;
pub mod node;
pub mod ops;
pub mod private_files;
pub mod roles;
pub mod secret_storage;
pub mod secrets;
pub mod shell_plugin;
pub mod standalone;
pub mod task_api;
pub use schedr_client::times;
pub mod user;

#[cfg(test)]
mod tests;

/// The schedr version, shared by the binary and the Python package.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Exit code for wrong usage (unknown command, bad arguments).
pub const EXIT_USAGE: u8 = 2;

/// Decision 520: standalone's configuration file, on the machine it runs on, warned of when
/// others may read it.
fn warn_open_config(cli: &cli::Cli, env: &BTreeMap<String, String>) {
    if matches!(cli.command, cli::Command::Standalone { .. }) {
        let file = schedr_config::sources::config_file(cli.config.as_deref(), env);
        let path = file.path();
        for warning in private_files::secret_files(&[("the configuration file", Some(path))]) {
            tracing::warn!("{warning}");
        }
    }
}

/// Runs `schedr` with the given arguments (including the program name) and returns the
/// process exit code: 0 on success, 1 on an error, 2 on wrong usage.
pub fn run<I, T>(
    args: I,
    env: &BTreeMap<String, String>,
    read_file: impl Fn(&Path) -> io::Result<String>,
    stdout_is_terminal: bool,
    out: &mut impl Write,
    err: &mut impl Write,
) -> u8
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let args: Vec<OsString> = args.into_iter().map(Into::into).collect();
    let mut cli = match cli::Cli::try_parse_from(&args) {
        Ok(cli) => cli,
        Err(e) if matches!(e.kind(), ErrorKind::DisplayHelp | ErrorKind::DisplayVersion) => {
            return report(out, &e.to_string(), 0);
        }
        // clap quotes what it refused, and a `secrets` argument may be a value (`get etl/db
        // password=...`): only the kind of mistake (Grok's finding in M4.6c's review).
        Err(e) if args.iter().skip(1).any(|a| a == "secrets") => {
            let message = format!(
                "error: {}\n\nRun `schedr secrets --help` (the arguments aren't shown: one may \
                 be a secret's value)\n",
                e.kind()
            );
            return report(err, &message, EXIT_USAGE);
        }
        Err(e) => return report(err, &e.to_string(), EXIT_USAGE),
    };
    // Inside a task, before the configuration: a task may have none, and the call is one
    // request on the task's channel (decision 147: the descriptor is adopted before any
    // thread starts).
    // A task's start under a hard memory cap: nothing else first, its program replaces this.
    if let cli::Command::TaskExec {
        data_limit,
        barrier,
        barrier_wait_ms,
        command,
    } = &cli.command
    {
        if let (Some(socket), Some(wait)) = (barrier, barrier_wait_ms)
            && !barrier_passed(socket, std::time::Duration::from_millis(*wait))
        {
            return report(
                err,
                "cleanup not started: the master didn't confirm in time that it is still this \
                 worker's\n",
                BARRIER_CLOSED,
            );
        }
        return task_exec(*data_limit, command, err);
    }
    if let cli::Command::Extension {
        command: cli::ExtensionCommand::Shell { command },
    } = &cli.command
    {
        return shell_plugin::run(command, env, err);
    }
    if let cli::Command::DagCtx { command } = &cli.command {
        return match ctx::run_dag_ctx(command, env, VERSION, out) {
            Ok(()) => 0,
            Err(message) => report(err, &format!("error: {message}\n"), 1),
        };
    }
    if let cli::Command::TaskCtx { command } = &cli.command {
        return match ctx::run_task_ctx(command, env, VERSION, (&mut *out, &mut *err)) {
            Ok(()) => 0,
            Err(message) => report(err, &format!("error: {message}\n"), 1),
        };
    }
    // The working folder, for `--dag-path .`; none (removed) leaves `.` unnamed, refused.
    let cwd = std::env::current_dir().unwrap_or_default();
    let overrides = match cli.command.overrides(&cwd) {
        Ok(overrides) => overrides,
        Err(message) => return report(err, &format!("error: {message}\n"), EXIT_USAGE),
    };
    let config = match app::load_config_with(cli.config.as_deref(), env, read_file, &overrides) {
        Ok(config) => config,
        Err(e) => return report(err, &format!("error: {e}\n"), e.exit_code()),
    };
    if let Some(client) = cli.command.client_args_mut() {
        client.timeouts = schedr_client::Timeouts {
            connect: config.timings.client_connect_timeout,
            request: config.timings.client_request_timeout,
            command_wait: config.timings.client_command_wait,
            stream_idle: config.timings.client_stream_idle,
        };
    }
    if let Err(message) = logging::init(&config.log, stdout_is_terminal) {
        return report(err, &format!("error: {message}\n"), 1);
    }
    warn_open_config(&cli, env);
    for name in &config.timings.overridden {
        tracing::warn!("{name} is set: an unsupported timing, at your own risk");
    }
    for name in &config.limits.overridden {
        tracing::warn!("{name} is set: an unsupported limit, at your own risk");
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            return report(
                err,
                &format!("error: can't start the async runtime: {e}\n"),
                1,
            );
        }
    };
    match runtime.block_on(app::execute(&cli.command, &config, env, out, err)) {
        Ok(()) => 0,
        Err(e) => report(err, &format!("error: {e}\n"), e.exit_code()),
    }
}

/// Writes `message` to `stream` and returns `code` (a failed write can't be reported anyway).
fn report(stream: &mut impl Write, message: &str, code: u8) -> u8 {
    let _ = stream.write_all(message.as_bytes());
    code
}

/// `schedr task-exec`'s exit when its barrier didn't let it through (B255): nothing ran.
pub const BARRIER_CLOSED: u8 = 75;

/// A `cleanup_anywhere` cleanup's barrier (B255, decision 504): says it waits by connecting to
/// `socket`, then waits at most `wait`, counted from before that, for a `g`, and replies `p`
/// once through. Anything else (no worker listening, the connection closed, the time over)
/// keeps it shut: the master may have moved the cleanup, and only a word given within `wait`
/// is sure it hadn't. The socket is closed on exec.
///
/// The window is real time: its end on the boot clock, which counts a suspend, and on the wall
/// clock, which also counts a pause the boot clock doesn't see (a virtual machine stopped);
/// either one past it closes the barrier. A monotonic clock let a machine woken from sleep pass
/// a lease after the question, its cleanup moved meanwhile.
fn barrier_passed(socket: &std::path::Path, wait: std::time::Duration) -> bool {
    use std::io::{Read as _, Write as _};
    let window = Window::new(wait);
    let Ok(mut stream) = std::os::unix::net::UnixStream::connect(socket) else {
        return false;
    };
    let mut word = [0_u8; 1];
    loop {
        let left = window.left();
        if left.is_zero() || stream.set_read_timeout(Some(left)).is_err() {
            return false;
        }
        match stream.read(&mut word) {
            // Its reply: `p`, passed (it runs now: the cleanup started), or `l`, too late.
            Ok(1) if word[0] == b'g' => {
                let passed = !window.left().is_zero();
                return stream.write_all(if passed { b"p" } else { b"l" }).is_ok() && passed;
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            _ => return false,
        }
    }
}

/// A barrier's window (B255): `wait` from when it was made, in real time (see
/// [`barrier_passed`]).
struct Window {
    boot: std::time::Duration,
    wall: std::time::SystemTime,
    wait: std::time::Duration,
}

impl Window {
    fn new(wait: std::time::Duration) -> Self {
        Self {
            boot: schedr_agent::master_time::boot_now(),
            wall: std::time::SystemTime::now(),
            wait,
        }
    }

    /// What is left of it by the clock that has run further: none once either is past it, or
    /// the wall clock went back (its time can't be told then: shut, the safe way).
    fn left(&self) -> std::time::Duration {
        let booted = schedr_agent::master_time::boot_now().saturating_sub(self.boot);
        let Ok(walked) = std::time::SystemTime::now().duration_since(self.wall) else {
            return std::time::Duration::ZERO;
        };
        self.wait.saturating_sub(booted.max(walked))
    }
}

/// `schedr task-exec`: sets `RLIMIT_DATA` to `limit` if given (current and maximum: the task
/// can't raise it) and runs `command` in this process's place, so its pid, process group,
/// environment and inherited descriptors stay the worker's to watch. Returns only when that
/// fails.
fn task_exec(limit: Option<u64>, command: &[std::ffi::OsString], err: &mut impl Write) -> u8 {
    use std::os::unix::process::CommandExt as _;
    if let Some(limit) = limit {
        let cap = rustix::process::Rlimit {
            current: Some(limit),
            maximum: Some(limit),
        };
        if let Err(error) = rustix::process::setrlimit(rustix::process::Resource::Data, cap) {
            return report(
                err,
                &format!("error: can't cap the task's memory: {error}\n"),
                1,
            );
        }
    }
    let Some((program, args)) = command.split_first() else {
        return report(err, "error: task-exec: no program given\n", EXIT_USAGE);
    };
    let error = std::process::Command::new(program).args(args).exec();
    report(
        err,
        &format!(
            "error: can't start `{}`: {error}\n",
            program.to_string_lossy()
        ),
        127,
    )
}
