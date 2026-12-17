//! The command-line interface: the server roles, `db`, the user CLI and the in-task CLI
//! (see archive/PROJECT.md, Web UI and CLI; In-task CLI).

use schedr_model::{RunId, TriggerInstanceId, WorkerId};
use std::path::{Component, Path, PathBuf};

use clap::{Args, Parser, Subcommand};
use schedr_config::{Override, OverrideValue};

#[cfg(test)]
mod tests;

/// The `schedr` command line.
#[derive(Debug, Parser)]
#[command(
    name = "schedr",
    version,
    about = "A job scheduler for Python scripts, Bash and DAGs."
)]
pub struct Cli {
    /// The configuration file (otherwise `SCHEDR_CONFIG_FILE`, then /etc/schedr/config.toml).
    #[arg(long, global = true, value_name = "PATH")]
    pub config: Option<PathBuf>,
    /// What to do.
    #[command(subcommand)]
    pub command: Command,
}

/// The top-level commands.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run the master: scheduling loop, state in the database, internal API for workers.
    Master {
        /// Migrate the database at start, holding the master's lease, when its schema isn't up
        /// to date, instead of refusing it: for a deployment that can't migrate as a step of
        /// its own (e.g. an init container without a mesh's sidecar).
        #[arg(long)]
        migrate: bool,
    },
    /// Run a worker agent.
    Worker,
    /// Run the webserver: the REST API used by the web UI and the CLI.
    Webserver,
    /// Run the web UI over webservers' APIs (`[ui] deployments`).
    Ui,
    /// Run every role in one process (SQLite or Postgres): local development, or one pod in
    /// production.
    Standalone {
        /// The address the REST API listens on (default 127.0.0.1); e.g. 0.0.0.0 in a pod
        /// behind a Service. The master's gRPC stays on loopback.
        #[arg(long, value_name = "ADDRESS")]
        listen: Option<std::net::IpAddr>,
        /// Migrate the database at start (as `schedr db migrate` does) instead of refusing a
        /// schema that isn't up to date: for a laptop. In production, migrate as a step of its
        /// own (the Helm chart's init container).
        #[arg(long)]
        migrate: bool,
        /// Serve only the API on its port, not the web UI: one deployment of a `schedr ui`
        /// elsewhere (a federation of standalones).
        #[arg(long)]
        no_ui: bool,
        /// A folder of DAG files, repeated for more; `.` is the working folder. Given, these
        /// are the DAG roots instead of `SCHEDR_DAG_PATH` and `[dags] path`, each named after
        /// its folder.
        #[arg(long = "dag-path", value_name = "PATH")]
        dag_path: Vec<PathBuf>,
        /// A folder of scripts, repeated for more; `.` is the working folder. Given, these are
        /// the script roots instead of `SCHEDR_SCRIPT_PATH` and `[scripts] path`.
        #[arg(long = "script-path", value_name = "PATH")]
        script_path: Vec<PathBuf>,
    },
    /// Manage the database schema.
    Db {
        /// The database command.
        #[command(subcommand)]
        command: DbCommand,
    },
    /// Set, list, read and export the secrets of standalone's `db` storage (straight in the
    /// database, as `db` is; values encrypted under `SCHEDR_SECRET_KEY`).
    Secrets {
        /// The secrets command.
        #[command(subcommand)]
        command: SecretsCommand,
    },
    /// List, pause, check and test DAGs.
    Dags {
        /// How to reach the server.
        #[command(flatten)]
        client: ClientArgs,
        /// The DAG command.
        #[command(subcommand)]
        command: DagsCommand,
    },
    /// Trigger, list, show, cancel and backfill runs.
    Runs {
        /// How to reach the server.
        #[command(flatten)]
        client: ClientArgs,
        /// The run command.
        #[command(subcommand)]
        command: RunsCommand,
    },
    /// Cancel or retry single tasks of a run, or read their attempts, logs and outputs.
    Tasks {
        /// How to reach the server.
        #[command(flatten)]
        client: ClientArgs,
        /// The task command.
        #[command(subcommand)]
        command: TasksCommand,
    },
    /// Check a deployment's connections, or test one, on a worker.
    Connections {
        /// How to reach the server.
        #[command(flatten)]
        client: ClientArgs,
        /// The connections command.
        #[command(subcommand)]
        command: ConnectionsCommand,
    },
    /// Wait steps switched off for getting their host killed.
    Sensors {
        /// How to reach the server.
        #[command(flatten)]
        client: ClientArgs,
        /// The sensor command.
        #[command(subcommand)]
        command: SensorsCommand,
    },
    /// Event triggers: see them, and start them again.
    Triggers {
        /// How to reach the server.
        #[command(flatten)]
        client: ClientArgs,
        /// The sensor command.
        #[command(subcommand)]
        command: TriggersCommand,
    },
    /// Events posted for `EventNamed` triggers and waiting steps (decision 354).
    Events {
        /// How to reach the server.
        #[command(flatten)]
        client: ClientArgs,
        /// The events command.
        #[command(subcommand)]
        command: EventsCommand,
    },
    /// Messages to other deployments, through `schedr-postman` (decision 543).
    Messages {
        /// How to reach the server.
        #[command(flatten)]
        client: ClientArgs,
        /// The messages command.
        #[command(subcommand)]
        command: MessagesCommand,
    },
    /// Parcels to another deployment's depot, through `schedr-postman` (decision 549).
    Parcels {
        /// How to reach the server.
        #[command(flatten)]
        client: ClientArgs,
        /// The parcels command.
        #[command(subcommand)]
        command: ParcelsCommand,
    },
    /// A run's resources.
    Resources {
        /// How to reach the server.
        #[command(flatten)]
        client: ClientArgs,
        /// The resource command.
        #[command(subcommand)]
        command: ResourcesCommand,
    },
    /// Drain and resume workers.
    Workers {
        /// How to reach the server.
        #[command(flatten)]
        client: ClientArgs,
        /// The worker command.
        #[command(subcommand)]
        command: WorkersCommand,
    },
    /// Inside a running task: cleanup handles, resource values, declared secrets.
    TaskCtx {
        /// The task context command.
        #[command(subcommand)]
        command: TaskCtxCommand,
    },
    /// An extension's plugin made of a script (M5.2i6): configured as the extension's command,
    /// started by a worker.
    Extension {
        /// The extension command.
        #[command(subcommand)]
        command: ExtensionCommand,
    },
    /// Inside a running task: the run's parameters and run information.
    DagCtx {
        /// The DAG context command.
        #[command(subcommand)]
        command: DagCtxCommand,
    },
    /// Internal, started by a worker: runs the task's program in its place, first capping the
    /// process's data (`RLIMIT_DATA`, `hard_memory_limit=True`, decisions 50, 438) or waiting
    /// at a `cleanup_anywhere` cleanup's barrier for the worker's word (B255, decision 504).
    #[command(hide = true)]
    TaskExec {
        /// The cap, in bytes.
        #[arg(long)]
        data_limit: Option<u64>,
        /// The barrier's socket: connected to say it waits, then a `g` lets it through.
        #[arg(long, requires = "barrier_wait_ms")]
        barrier: Option<std::path::PathBuf>,
        /// How long it waits at the barrier, from just before it says so.
        #[arg(long)]
        barrier_wait_ms: Option<u64>,
        /// The program and its arguments, after `--`.
        #[arg(last = true, required = true, value_parser = clap::value_parser!(std::ffi::OsString))]
        command: Vec<std::ffi::OsString>,
    },
}

/// `schedr extension ...`.
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum ExtensionCommand {
    /// Runs a script as the extension's plugin (decision 519): the payload as JSON on its stdin,
    /// the run as `SCHEDR_*` variables, its output, secrets, handles, status, links and metrics
    /// through `schedr task-ctx`, exit 0 succeeding; a cleanup runs it with `SCHEDR_CLEANUP=1`.
    Shell {
        /// The script and its arguments, after `--`.
        #[arg(last = true, required = true, value_parser = clap::value_parser!(std::ffi::OsString))]
        command: Vec<std::ffi::OsString>,
    },
}

/// `schedr db ...`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Subcommand)]
pub enum DbCommand {
    /// Apply the migrations not applied yet, holding the master's lease (refused while a
    /// master holds it).
    Migrate {
        /// Wait until no master holds the lease (one stopped, or dead and its lease expiring)
        /// instead of refusing.
        #[arg(long)]
        wait: bool,
    },
    /// Show whether the schema fits this version of schedr.
    Status,
}

/// `schedr secrets ...`: the `db` secret storage (see archive/PROJECT.md, Secret storage). Only
/// `get` prints a value.
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum SecretsCommand {
    /// Set keys of the secret at PATH (made if there is none); its other keys are kept.
    Set {
        /// The secret's path, e.g. `etl/db`.
        path: String,
        /// `key=value`; `key=@FILE` for a file's content (exactly), `key=-` for standard input
        /// (one trailing newline dropped). A value starting with `@` is set with `-`.
        #[arg(required = true, value_name = "KEY=VALUE")]
        values: Vec<String>,
    },
    /// List the secrets' paths and key names (never the values).
    List {
        /// Only the paths starting with it, e.g. `etl/`.
        prefix: Option<String>,
    },
    /// Print one value (`path#key`), or a whole secret as a JSON object (`path`).
    Get {
        /// `path#key` or `path`.
        secret: String,
    },
    /// Delete the secret at PATH, all its keys.
    Delete {
        /// The secret's path.
        path: String,
    },
    /// Write every secret for Vault: `DIR/<path>.json` each (mode 0600), loaded with `vault
    /// kv put secret/<path> @DIR/<path>.json`. DIR must be empty or missing.
    Export {
        /// The directory to write (made if missing).
        #[arg(long, value_name = "DIR")]
        to: PathBuf,
    },
    /// Print a new random key for `SCHEDR_SECRET_KEY`.
    NewKey,
}

/// How the user CLI reaches the webserver (credentials are only sent, never validated here).
#[derive(Debug, Clone, PartialEq, Eq, Args)]
pub struct ClientArgs {
    /// The webserver's URL.
    #[arg(
        long,
        env = "SCHEDR_SERVER",
        default_value = "http://localhost:8080",
        global = true
    )]
    pub server: String,
    /// A bearer token (e.g. from Keycloak).
    #[arg(long, env = "SCHEDR_TOKEN", global = true, hide_env_values = true)]
    pub token: Option<String>,
    /// A user name for HTTP Basic (the password comes from `SCHEDR_PASSWORD`).
    #[arg(long, env = "SCHEDR_USER", global = true)]
    pub user: Option<String>,
    /// Print JSON instead of human-readable output.
    #[arg(long, global = true)]
    pub json: bool,
    /// How long it waits for the webserver: from the configuration once it is read
    /// (`SCHEDR_HIDDEN__CLIENT__*`), never a flag.
    #[arg(skip)]
    pub timeouts: schedr_client::Timeouts,
}

/// `schedr dags ...`.
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
#[expect(
    clippy::large_enum_variant,
    reason = "parsed once, at the start of a command"
)]
pub enum DagsCommand {
    /// List DAGs: every one, or a page of them with `--page` or `--limit`.
    List {
        /// The page, from 1 (`--limit` a page, 50 by default).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
        page: Option<u32>,
        /// At most this many a page (1 to 500).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=500))]
        limit: Option<u32>,
    },
    /// Stop the scheduler creating runs of a DAG.
    Pause {
        /// The DAG's ID.
        dag: String,
    },
    /// Let the scheduler create runs of a DAG again.
    Unpause {
        /// The DAG's ID.
        dag: String,
    },
    /// Parse DAG files and `schedr.toml` files locally and report errors.
    Check {
        /// A file or directory.
        path: PathBuf,
        /// Fail if an active worker at this server runs an older schedr (major.minor) than this
        /// one.
        #[arg(long, value_name = "SERVER_URL")]
        against: Option<String>,
    },
    /// Run one real run of a DAG locally and report each task (no server).
    Test {
        /// The DAG's ID.
        dag: String,
        /// The moment the run is for (UTC without an offset).
        #[arg(long = "for", value_name = "TIME")]
        planned_for: Option<String>,
        /// A run parameter: `key=value` or `key:=json`.
        #[arg(short = 'p', long = "param", value_name = "FIELD")]
        params: Vec<String>,
        /// All run parameters as one JSON object.
        #[arg(long = "params", value_name = "JSON", conflicts_with = "params")]
        params_json: Option<String>,
        /// A secret value for the run: `path#key=value`.
        #[arg(long = "secret", value_name = "SECRET")]
        secrets: Vec<String>,
        /// For a DAG a trigger starts: the event's key.
        #[arg(long, value_name = "KEY")]
        event_key: Option<String>,
        /// And its data: JSON, or `@file.json`.
        #[arg(long, value_name = "JSON", requires = "event_key")]
        event_data: Option<String>,
        /// And when it happened (as `--for`); the run's moment otherwise.
        #[arg(long, value_name = "TIME", requires = "event_key")]
        event_at: Option<String>,
        /// A connection's values for the run, given instead of its own: `name={"param":
        /// value}` (stored JSON); its function runs with them.
        #[arg(long = "connection", value_name = "CONNECTION")]
        connections: Vec<String>,
        /// Run only this task and its upstream tasks.
        #[arg(long, value_name = "TASK_ID")]
        task: Option<String>,
        /// The DAG files: a directory (a DAG root) or one file; default: the configured DAG
        /// roots (`SCHEDR_DAG_PATH`), else the current directory.
        #[arg(long, value_name = "PATH")]
        path: Option<PathBuf>,
    },
}

/// `schedr runs ...`.
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum RunsCommand {
    /// Trigger a manual run.
    Trigger {
        /// The DAG's ID.
        dag: String,
        /// The moment the run is for (UTC without an offset); default: now.
        #[arg(long = "for", value_name = "TIME")]
        planned_for: Option<String>,
        /// A run parameter: `key=value` or `key:=json`.
        #[arg(short = 'p', long = "param", value_name = "FIELD")]
        params: Vec<String>,
        /// All run parameters as one JSON object.
        #[arg(long = "params", value_name = "JSON", conflicts_with = "params")]
        params_json: Option<String>,
        /// For a DAG a trigger starts: run again an event it found, by key.
        #[arg(long, value_name = "KEY", conflicts_with_all = ["event_key", "event_data", "event_at"])]
        event: Option<String>,
        /// And by its name, when the key has events of several names (a prefix's).
        #[arg(long, value_name = "NAME", requires = "event")]
        event_name: Option<String>,
        /// Or give an event: its key. It is never stored as an event.
        #[arg(long, value_name = "KEY")]
        event_key: Option<String>,
        /// And its data: JSON, or `@file.json`.
        #[arg(long, value_name = "JSON", requires = "event_key")]
        event_data: Option<String>,
        /// And when it happened (as `--for`); the run's moment otherwise.
        #[arg(long, value_name = "TIME", requires = "event_key")]
        event_at: Option<String>,
    },
    /// List the runs of a DAG, newest first, a page at a time.
    List {
        /// The DAG's ID.
        dag: String,
        /// Only the runs for this moment.
        #[arg(long = "for", value_name = "TIME")]
        planned_for: Option<String>,
        /// The page, from 1.
        #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
        page: u32,
        /// At most this many a page (50 by default, 1 to 500).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=500))]
        limit: Option<u32>,
    },
    /// Show a run and its tasks (a mapped task's instances as `fetch[0]`, `fetch[1]`, ...).
    Show {
        /// The run's ID.
        run_id: RunId,
    },
    /// Cancel a run, or what's left of a backfill.
    #[command(group(clap::ArgGroup::new("target").required(true).args(["run_id", "backfill"])))]
    Cancel {
        /// The run's ID.
        run_id: Option<RunId>,
        /// Cancel the remaining runs of this backfill instead.
        #[arg(long, value_name = "BACKFILL_ID")]
        backfill: Option<String>,
    },
    /// Create one run per fire time in a range.
    Backfill {
        /// The DAG's ID.
        dag: String,
        /// The range's first moment (inclusive; UTC without an offset).
        #[arg(long, value_name = "TIME")]
        from: String,
        /// Its last moment (inclusive); default: now, and a later one ends at now.
        #[arg(long, value_name = "TIME")]
        to: Option<String>,
        /// A run for every fire time, also those with a successful, queued or running run.
        #[arg(long)]
        all: bool,
        /// A run parameter, for every run: `key=value` or `key:=json`.
        #[arg(short = 'p', long = "param", value_name = "FIELD")]
        params: Vec<String>,
        /// All run parameters as one JSON object.
        #[arg(long = "params", value_name = "JSON", conflicts_with = "params")]
        params_json: Option<String>,
        /// Only count the fire times and the runs it would create.
        #[arg(long)]
        dry_run: bool,
    },
}

/// The task a `schedr tasks` command acts on.
#[derive(Debug, Clone, PartialEq, Eq, Args)]
pub struct TaskTarget {
    /// The run's ID.
    pub run_id: RunId,
    /// The task's ID.
    pub task_id: String,
    /// The instance of a mapped task.
    #[arg(long, value_name = "N")]
    pub map_index: Option<u32>,
}

/// `schedr tasks logs ...`.
#[derive(Debug, Clone, PartialEq, Eq, Args)]
pub struct LogsArgs {
    /// The task.
    #[command(flatten)]
    pub target: TaskTarget,
    /// The attempt's try number (the latest by default).
    #[arg(long = "try", value_name = "N")]
    pub try_number: Option<u32>,
    /// Keep printing the log while the task runs.
    #[arg(long, short)]
    pub follow: bool,
}

/// `schedr tasks ...`.
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum TasksCommand {
    /// Cancel one running task.
    Cancel(TaskTarget),
    /// Retry an `unschedulable` task of an unfinished run.
    Retry(TaskTarget),
    /// Print an attempt's log, read from the worker that ran it.
    Logs(LogsArgs),
    /// List a task's attempts (of one instance, for a mapped task).
    Attempts(TaskTarget),
    /// Print a task's output (a mapped task's gathered list, or one instance's).
    Output(TaskTarget),
}

/// `schedr connections ...` (decisions 174, 193, 198-200): run on a worker, through the
/// master.
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum ConnectionsCommand {
    /// Render every connection of a root (all roots if none is given) with the worker's
    /// storages: each secret present or missing, never a value. Fails when one isn't.
    Check {
        /// The root; every root with connections if not given.
        root: Option<String>,
        /// Only this connection.
        #[arg(long)]
        name: Option<String>,
        /// The worker to run it on; one having the root's current code otherwise.
        #[arg(long)]
        worker: Option<WorkerId>,
    },
    /// Open a connection on a worker and run its check (or open and close it, without one).
    /// Fails when it doesn't work.
    Test {
        /// The connection.
        name: String,
        /// Its root, when several define one by that name.
        #[arg(long)]
        root: Option<String>,
        /// The worker to run it on; one having the root's current code otherwise.
        #[arg(long)]
        worker: Option<WorkerId>,
        /// How long it may take (`30s`, `2m`); `[webserver] connection_test_timeout` if not
        /// given.
        #[arg(long, value_parser = test_timeout)]
        timeout: Option<std::time::Duration>,
    },
}

fn test_timeout(text: &str) -> Result<std::time::Duration, String> {
    let timeout = schedr_config::units::parse_duration(text).map_err(|e| e.to_string())?;
    let most = std::time::Duration::from_millis(schedr_model::commands::MAX_CONNECTION_TEST_MS);
    if timeout.is_zero() || timeout > most {
        return Err(format!("1 ms to {} s", most.as_secs()));
    }
    Ok(timeout)
}

/// `schedr triggers ...` (decision 340's reasons: they are not tasks).
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum TriggersCommand {
    /// List every DAG's trigger.
    List,
    /// Show a DAG's trigger.
    Show {
        /// Its DAG.
        dag: String,
    },
    /// List what a DAG's trigger found, newest first.
    Events {
        /// Its DAG.
        dag: String,
        /// How many at most.
        #[arg(long, default_value_t = 50)]
        limit: u32,
    },
    /// List a DAG's trigger runs, newest first: the worker each ran on, its end and error.
    Runs {
        /// Its DAG.
        dag: String,
    },
    /// Print a run of a DAG's trigger's log, read from its worker (the newest run by default).
    Logs {
        /// Its DAG.
        dag: String,
        /// The run (its instance, as `schedr triggers runs` lists it).
        #[arg(long)]
        run: Option<TriggerInstanceId>,
        /// Keep printing while the trigger runs.
        #[arg(short, long)]
        follow: bool,
    },
    /// Start a DAG's trigger again from its bookmark, whatever stopped it.
    Restart {
        /// Its DAG.
        dag: String,
    },
    /// Pass the run an `@trigger(wait_for=...)` keeps failing on: it is called for the next.
    Skip {
        /// Its DAG.
        dag: String,
    },
    /// Switch a DAG's trigger back on, forgetting its strikes.
    SwitchOn {
        /// Its DAG.
        dag: String,
    },
}

/// `schedr events ...` (decision 354).
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum EventsCommand {
    /// Post an event: a trigger on its name starts a run per key, a step waiting for it in a
    /// run goes on.
    Post {
        /// Its name: ASCII letters, digits, `_`, `-` and `.` (between non-empty segments), at
        /// most 200 bytes
        #[arg(allow_hyphen_values = true)]
        name: String,
        /// Its key.
        #[arg(long, allow_hyphen_values = true)]
        key: String,
        /// Its data: JSON, or `@file.json`.
        #[arg(long, value_name = "JSON", allow_hyphen_values = true)]
        data: Option<String>,
        /// When it happened (UTC without an offset); now otherwise.
        #[arg(long, value_name = "TIME")]
        at: Option<String>,
    },
    /// List the events posted, newest first.
    List {
        /// Only those of this name.
        #[arg(long, allow_hyphen_values = true)]
        name: Option<String>,
        /// How many at most.
        #[arg(long, default_value_t = 50)]
        limit: u32,
    },
}

/// `schedr messages ...` (decision 543).
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum MessagesCommand {
    /// Send a message: an event under its name, delivered by a postman to the deployments
    /// whose DAGs accept it (this one's too), once; needs `[messages] sender`.
    Send {
        /// Its name: ASCII letters, digits, `_`, `-` and `.` (between non-empty segments), at
        /// most 200 bytes
        #[arg(allow_hyphen_values = true)]
        name: String,
        /// Its key: a trigger starts one run per key, wherever it arrives.
        #[arg(long, allow_hyphen_values = true)]
        key: String,
        /// Its data: JSON, or `@file.json`.
        #[arg(long, value_name = "JSON", allow_hyphen_values = true)]
        data: Option<String>,
        /// A text by name for the programs carrying it on a bus, never given to the receiving
        /// deployment; repeat it for more.
        #[arg(
            long = "annotation",
            value_name = "KEY=VALUE",
            allow_hyphen_values = true
        )]
        annotations: Vec<String>,
        /// When it happened (UTC without an offset); now otherwise.
        #[arg(long, value_name = "TIME")]
        at: Option<String>,
    },
}

/// `schedr parcels ...` (decision 549, DN115): what `schedr-ctx parcels` does in a script.
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum ParcelsCommand {
    /// Send a Parcel: to a depot of one deployment (`--to`, `--depot`), or a reply to one
    /// received here (`--reply-to`); repeated until its receipt comes. Needs `[messages]
    /// sender`. Prints its ID.
    Send {
        /// The deployment: `federation/sender`.
        #[arg(long, required_unless_present = "reply_to", requires = "depot")]
        to: Option<String>,
        /// The depot there.
        #[arg(long, requires = "to")]
        depot: Option<String>,
        /// A Parcel received here this one answers: sent to its sender, `in_reply_to` filled.
        #[arg(long, conflicts_with_all = ["to", "depot", "in_reply_to"])]
        reply_to: Option<String>,
        /// Its data: JSON, or `@file.json`.
        #[arg(long, value_name = "JSON", allow_hyphen_values = true)]
        data: Option<String>,
        /// Its key, your own.
        #[arg(long, allow_hyphen_values = true)]
        key: Option<String>,
        /// A Parcel this one refers to, by its ID.
        #[arg(long)]
        in_reply_to: Option<String>,
        /// A text by name for the programs carrying it on a bus, never given to the receiving
        /// deployment; repeat it for more.
        #[arg(
            long = "annotation",
            value_name = "KEY=VALUE",
            allow_hyphen_values = true
        )]
        annotations: Vec<String>,
        /// The receipt that stops its repeats: `delivered` (the default) or `read`.
        #[arg(long, value_parser = ["delivered", "read"])]
        wait_for: Option<String>,
    },
    /// Show a Parcel this deployment sent: its state and receipts.
    Show {
        /// Its ID.
        id: String,
    },
}

/// `schedr sensors ...` (decision 338).
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum SensorsCommand {
    /// List the wait steps switched off.
    SwitchedOff,
    /// Switch a wait step back on, forgetting its strikes.
    SwitchOn {
        /// Its DAG.
        dag: String,
        /// The wait step's task ID.
        sensor: String,
    },
}

/// `schedr resources ...` (decision 340).
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum ResourcesCommand {
    /// List a run's resources.
    List {
        /// The run.
        run: RunId,
    },
}

/// `schedr workers ...`.
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum WorkersCommand {
    /// List the workers the master has seen, with their state (gone ones included).
    List,
    /// Drain a worker for maintenance: it finishes its tasks and stays idle.
    Drain {
        /// The worker's ID.
        worker: WorkerId,
    },
    /// Let a drained worker take tasks again.
    Resume {
        /// The worker's ID.
        worker: WorkerId,
    },
}

/// The in-task CLI's commands, shared with the small `schedr-ctx` program (M5.3c).
pub use schedr_ctx::cli::{
    CleanupCommand, ConnectionArgs, DagCtxCommand, ExtensionCtxCommand, FieldArg, GetCommand,
    OutputCommand, ResourceCommand, SecretCommand, TaskCtxCommand, TaskEventsCommand,
};

impl Command {
    /// The configuration its options give, over the file and the environment: `standalone`'s
    /// `--dag-path` and `--script-path` (decision 488), each path as [`root_path`] makes it.
    ///
    /// # Errors
    ///
    /// A path that isn't UTF-8, naming the flag: the configuration's paths are text, and a
    /// lossy copy could name another folder (Codex's review of M5.1n).
    pub fn overrides(&self, cwd: &Path) -> Result<Vec<Override>, String> {
        let Self::Standalone {
            dag_path,
            script_path,
            ..
        } = self
        else {
            return Ok(Vec::new());
        };
        let mut overrides = Vec::new();
        for (key, flag, paths) in [
            ("dags.path", "--dag-path", dag_path),
            ("scripts.path", "--script-path", script_path),
        ] {
            if paths.is_empty() {
                continue;
            }
            let mut list = Vec::new();
            for path in paths {
                let root = root_path(cwd, path);
                let text = root.to_str().ok_or_else(|| {
                    format!(
                        "{flag}: `{}` isn't UTF-8; rename the folder",
                        root.display()
                    )
                })?;
                list.push(text.to_owned());
            }
            overrides.push(Override {
                key: key.to_owned(),
                value: OverrideValue::List(list),
                flag: flag.to_owned(),
            });
        }
        Ok(overrides)
    }

    /// Its webserver client's arguments, for a command reaching one.
    pub const fn client_args_mut(&mut self) -> Option<&mut ClientArgs> {
        match self {
            Self::Dags { client, .. }
            | Self::Runs { client, .. }
            | Self::Tasks { client, .. }
            | Self::Connections { client, .. }
            | Self::Sensors { client, .. }
            | Self::Triggers { client, .. }
            | Self::Events { client, .. }
            | Self::Messages { client, .. }
            | Self::Parcels { client, .. }
            | Self::Resources { client, .. }
            | Self::Workers { client, .. } => Some(client),
            _ => None,
        }
    }

    /// The milestone in which this command starts working (see archive/PROJECT.md, Roadmap), or
    /// `None` if it works already.
    #[must_use]
    pub const fn milestone(&self) -> Option<&'static str> {
        match self {
            Self::Db { .. }
            | Self::Secrets { .. }
            | Self::Dags { .. }
            | Self::Runs { .. }
            | Self::Standalone { .. }
            | Self::Master { .. }
            | Self::Worker
            | Self::Webserver
            | Self::Ui
            | Self::Tasks { .. }
            | Self::Workers { .. }
            | Self::Sensors { .. }
            | Self::Triggers { .. }
            | Self::Events { .. }
            | Self::Messages { .. }
            | Self::Parcels { .. }
            | Self::Resources { .. }
            | Self::Connections { .. }
            | Self::DagCtx { .. }
            | Self::TaskExec { .. }
            | Self::Extension { .. }
            | Self::TaskCtx { .. } => None,
        }
    }

    /// The command's name as typed, e.g. `master` or `runs`, for messages.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Master { .. } => "master",
            Self::Worker => "worker",
            Self::Webserver => "webserver",
            Self::Ui => "ui",
            Self::Standalone { .. } => "standalone",
            Self::Db { .. } => "db",
            Self::Secrets { .. } => "secrets",
            Self::Dags { .. } => "dags",
            Self::Runs { .. } => "runs",
            Self::Tasks { .. } => "tasks",
            Self::Workers { .. } => "workers",
            Self::Sensors { .. } => "sensors",
            Self::Triggers { .. } => "triggers",
            Self::Events { .. } => "events",
            Self::Messages { .. } => "messages",
            Self::Parcels { .. } => "parcels",
            Self::Resources { .. } => "resources",
            Self::Connections { .. } => "connections",
            Self::TaskCtx { .. } => "task-ctx",
            Self::DagCtx { .. } => "dag-ctx",
            Self::TaskExec { .. } => "task-exec",
            Self::Extension { .. } => "extension",
        }
    }
}

/// The root a `--dag-path` names: the path as given (its `.` components dropped), as the
/// variable's entries are, so a rename in `[dags.roots]` matches it; only a path with no name of
/// its own is resolved: `.` is `cwd`, and one ending in `..` its real path on the filesystem (a
/// lexical `..` would be wrong past a symbolic link; a missing one is left, and refused unnamed).
#[must_use]
pub fn root_path(cwd: &Path, path: &Path) -> PathBuf {
    let kept: PathBuf = path
        .components()
        .filter(|c| !matches!(c, Component::CurDir))
        .collect();
    match kept.components().next_back() {
        None => cwd.to_path_buf(),
        Some(Component::ParentDir) => {
            let joined = cwd.join(&kept);
            std::fs::canonicalize(&joined).unwrap_or(joined)
        }
        Some(_) => kept,
    }
}
