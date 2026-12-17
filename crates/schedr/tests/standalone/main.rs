//! The real `schedr` binary end to end (PLAN.md 1.8, 1.10, 1.11, 1.13, 1.14): `schedr
//! standalone` over a temporary DAG root, driven through the CLI and the REST API, with the
//! real Python runner.
//!
//! Needs `SCHEDR_TEST_PYTHON` (a Python with `schedr` installed) and, for the Postgres test,
//! `SCHEDR_TEST_POSTGRES_URL`; `make test-integration` sets both.

#![allow(clippy::unwrap_used)] // a test unwraps freely (clippy.toml allows it in unit tests)

use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use pretty_assertions::assert_eq;
use serde_json::{Value, json};
use tempfile::TempDir;

mod code;
mod dags;
mod extensions;
mod go_library;
mod messages;
mod notifications;
mod operations;
mod params;
mod process;
mod runs;
mod triggers;
use notifications::{Received, webhook_receiver};
use runs::a_chain_runs_end_to_end;
use triggers::walk_for;

const BINARY: &str = env!("CARGO_BIN_EXE_schedr");

fn python() -> String {
    std::env::var("SCHEDR_TEST_PYTHON").expect(
        "SCHEDR_TEST_PYTHON: the Python with schedr installed (`make test-integration` sets it)",
    )
}

/// The REST API's address from standalone's banner in `log` (`... API on http://ADDR, ...`),
/// waiting up to a minute for it; `None` if the process logged none. 0.0.0.0 is reached on
/// 127.0.0.1.
fn api_from_banner(log: &Path) -> Option<String> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while std::time::Instant::now() < deadline {
        let text = std::fs::read_to_string(log).unwrap_or_default();
        if let Some(rest) = text.split("API on http://").nth(1) {
            let address = rest.split(',').next().unwrap();
            return Some(format!(
                "http://{}",
                address.replacen("0.0.0.0:", "127.0.0.1:", 1)
            ));
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    None
}

/// A running `schedr standalone` with its own directory, DAG root and ports.
struct Standalone {
    dir: TempDir,
    child: Child,
    api: String,
}

impl Standalone {
    /// Starts standalone over the DAG files given, on SQLite or the database given.
    fn start(files: &[(&str, &str)], database_url: Option<&str>) -> Self {
        Self::start_with(files, database_url, &[])
    }

    /// Starts standalone as [`Self::start`] does, with more `standalone` arguments.
    fn start_with(files: &[(&str, &str)], database_url: Option<&str>, extra: &[&str]) -> Self {
        Self::start_configured(files, database_url, extra, "", &[])
    }

    /// Starts standalone as [`Self::start_with`] does, with more configuration (TOML appended
    /// to the file) and environment variables.
    fn start_configured(
        files: &[(&str, &str)],
        database_url: Option<&str>,
        extra: &[&str],
        more_config: &str,
        more_env: &[(&str, &str)],
    ) -> Self {
        Self::launch(files, database_url, (extra, more_config, more_env), false)
    }

    /// Starts standalone in its DAG root with `--dag-path .`, `SCHEDR_DAG_PATH` naming another
    /// folder (`dags/elsewhere`, with a DAG of its own) that the option replaces (decision 488).
    fn start_in_root(files: &[(&str, &str)]) -> Self {
        Self::launch(files, None, (&["--dag-path", "."], "", &[]), true)
    }

    fn launch(
        files: &[(&str, &str)],
        database_url: Option<&str>,
        (extra, more_config, more_env): (&[&str], &str, &[(&str, &str)]),
        in_root: bool,
    ) -> Self {
        let dir = TempDir::new().unwrap();
        let root = dir.path().join("dags/etl");
        std::fs::create_dir_all(&root).unwrap();
        // A file under `../shared/` makes a second DAG root.
        let dag_path = if files.iter().any(|(name, _)| name.starts_with("../shared/")) {
            format!(
                "{}:{}",
                root.display(),
                dir.path().join("dags/shared").display()
            )
        } else {
            root.display().to_string()
        };
        for (name, text) in files {
            let file = root.join(name);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, text).unwrap();
        }
        // Port 0: standalone binds free ports itself and its banner says which (picking free
        // ports for it races with the tests running in parallel; B3).
        let config = format!(
            "[dags]\npoll_interval = \"200ms\"\nsettle_time = \"0s\"\n\n\
             [interpreters]\npython = \"{python}\"\n\n\
             [worker]\ndata_dir = \"{data}\"\nslots = 4\nlog_port = 0\n\n\
             [master]\ngrpc_port = 0\n\n\
             [webserver]\nport = 0\n\n\
             [ops]\nport = 0\n{more_config}",
            python = python(),
            data = dir.path().join("data").display(),
        );
        std::fs::write(dir.path().join("config.toml"), config).unwrap();
        let log = std::fs::File::create(dir.path().join("standalone.log")).unwrap();
        let mut command = Command::new(BINARY);
        command.env_clear();
        let dag_path = if in_root {
            let elsewhere = dir.path().join("dags/elsewhere");
            std::fs::create_dir_all(&elsewhere).unwrap();
            std::fs::write(
                elsewhere.join("decoy.py"),
                "from schedr import Dag, task\n\n\n@task\ndef decoy() -> None:\n    pass\n\n\n\
                 with Dag(\"decoy\"):\n    decoy()\n",
            )
            .unwrap();
            command.current_dir(&root);
            elsewhere.display().to_string()
        } else {
            dag_path
        };
        if let Some(url) = database_url {
            // A URL with a password is a secret: from the environment, never the file.
            command.env("SCHEDR_CONFIG__DATABASE__URL", url);
        }
        // The test's own PATH, when it gives one (a plugin to discover), wins.
        command.env("PATH", std::env::var("PATH").unwrap_or_default());
        command.envs(more_env.iter().copied());
        let child = command
            .arg("--config")
            .arg(dir.path().join("config.toml"))
            .args(["standalone", "--migrate"])
            .args(extra)
            .env("HOME", dir.path())
            .env("SCHEDR_DAG_PATH", &dag_path)
            .env("SCHEDR_HIDDEN__MASTER__TICK_INTERVAL", "100ms")
            .env("SCHEDR_SECRET_KEY", SECRET_KEY)
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap();
        let log = dir.path().join("standalone.log");
        let api = api_from_banner(&log).unwrap_or_else(|| {
            panic!(
                "standalone logged no banner:\n{}",
                std::fs::read_to_string(&log).unwrap_or_default()
            )
        });
        let standalone = Self { dir, child, api };
        standalone.wait("the API to answer", || {
            standalone.get("/api/v1/dags").is_some()
        });
        standalone
    }

    fn root(&self) -> PathBuf {
        self.dir.path().join("dags/etl")
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("standalone.log")).unwrap_or_default()
    }

    /// Runs the CLI against this standalone: exit code, stdout, stderr.
    fn cli(&self, args: &[&str]) -> (i32, String, String) {
        let (group, rest) = args.split_first().unwrap();
        let output = Command::new(BINARY)
            .arg(group)
            .args(["--server", &self.api])
            .args(rest)
            .env("TZ", "UTC")
            .output()
            .unwrap();
        (
            output.status.code().unwrap_or(-1),
            String::from_utf8_lossy(&output.stdout).into_owned(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    }

    /// `schedr secrets ...` on this standalone's database (its SQLite file, or the URL
    /// given): exit code, stdout, stderr.
    fn secrets(&self, database_url: Option<&str>, args: &[&str]) -> (i32, String, String) {
        let mut command = Command::new(BINARY);
        command.env_clear();
        if let Some(url) = database_url {
            command.env("SCHEDR_CONFIG__DATABASE__URL", url);
        }
        let output = command
            .arg("--config")
            .arg(self.dir.path().join("config.toml"))
            .arg("secrets")
            .args(args)
            .env("HOME", self.dir.path())
            .env("SCHEDR_SECRET_KEY", SECRET_KEY)
            .output()
            .unwrap();
        (
            output.status.code().unwrap_or(-1),
            String::from_utf8_lossy(&output.stdout).into_owned(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    }

    /// The CLI's `--json` output, failing the test if the command fails.
    fn cli_json(&self, args: &[&str]) -> Value {
        let mut with_json = args.to_vec();
        with_json.insert(1, "--json");
        let (code, out, err) = self.cli(&with_json);
        assert_eq!(code, 0, "schedr {args:?} failed: {err}\n{}", self.log());
        serde_json::from_str(&out).unwrap()
    }

    /// `GET` on the API; `None` until it answers.
    fn get(&self, path: &str) -> Option<Value> {
        let output = Command::new("curl")
            .args(["-sf", &format!("{}{path}", self.api)])
            .output()
            .ok()?;
        output
            .status
            .success()
            .then(|| serde_json::from_slice(&output.stdout).ok())
            .flatten()
    }

    /// `GET` of a web UI page (HTML); `None` unless it answers 200.
    fn page(&self, path: &str) -> Option<String> {
        let output = Command::new("curl")
            .args(["-sf", &format!("{}{path}", self.api)])
            .output()
            .ok()?;
        output
            .status
            .success()
            .then(|| String::from_utf8_lossy(&output.stdout).into_owned())
    }

    fn dags(&self) -> Vec<(String, Value)> {
        self.cli_json(&["dags", "list"])["dags"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| (d["dag_id"].as_str().unwrap().to_owned(), d.clone()))
            .collect()
    }

    fn dag_ids(&self) -> Vec<String> {
        self.dags().into_iter().map(|(id, _)| id).collect()
    }

    fn runs(&self, dag: &str) -> Vec<Value> {
        self.cli_json(&["runs", "list", dag])["runs"]
            .as_array()
            .unwrap()
            .clone()
    }

    fn run(&self, run_id: &str) -> Value {
        self.get(&format!("/api/v1/runs/{run_id}")).unwrap()
    }

    fn trigger(&self, dag: &str) -> String {
        let command = self.cli_json(&["runs", "trigger", dag]);
        command["result"]["run_id"].as_str().unwrap().to_owned()
    }

    fn wait_for_state(&self, run_id: &str, state: &str) -> Value {
        let mut last = Value::Null;
        self.wait(&format!("run {run_id} to be {state}"), || {
            last = self.run(run_id);
            last["run"]["state"] == state
        });
        last
    }

    /// Waits up to 60 s for `check`, showing standalone's log on failure.
    fn wait(&self, what: &str, mut check: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline {
            if check() {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        panic!(
            "timed out waiting for {what}\n--- standalone log ---\n{}",
            self.log()
        );
    }
}

impl Drop for Standalone {
    fn drop(&mut self) {
        let _ = Command::new("kill")
            .args(["-INT", &self.child.id().to_string()])
            .status();
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if self.child.try_wait().ok().flatten().is_some() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn task_states(run: &Value) -> Vec<(String, String)> {
    run["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            (
                t["task_id"].as_str().unwrap().to_owned(),
                t["state"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

fn pairs(list: &[(&str, &str)]) -> Vec<(String, String)> {
    list.iter()
        .map(|(a, b)| ((*a).to_owned(), (*b).to_owned()))
        .collect()
}

const CHAIN: &str = r#"
from schedr import CommandOperator, Dag, task

@task
def extract() -> dict[str, int]:
    return {"rows": 3}

@task
def load(rows: int) -> str:
    return f"loaded {rows}"

with Dag("chain"):
    done = load(extract()["rows"])
    CommandOperator("report", ["echo", t"report {done}"])
"#;

/// Standalone's `SCHEDR_SECRET_KEY` (the `db` secret storage's).
const SECRET_KEY: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

/// Reads a secret of the `db` storage, set with `schedr secrets set`.
const SECRETS: &str = r#"
from schedr import CommandOperator, Dag, secrets, task, task_ctx

@task(secrets=["etl/db#user"])
def check(password: str) -> int:
    assert password == "hunter22-pw", "the password"
    assert task_ctx.secret("etl/db", "user") == "etl-user"
    print("password is", password)
    return len(password)

with Dag("secrets"):
    n = check(secrets["etl/db"]["password"])
    CommandOperator("cmd", ["sh", "-c", 'echo "env $PW"; echo "len $0"', t"{n}"],
        env={"PW": secrets["etl/db"]["password"]})
"#;

/// A task reads secrets set with the CLI, masked in its log; the table holds no value.
fn secrets_set_with_the_cli_reach_a_task(standalone: &Standalone, database_url: Option<&str>) {
    let (code, out, err) = standalone.secrets(
        database_url,
        &["set", "etl/db", "password=hunter22-pw", "user=etl-user"],
    );
    assert_eq!(code, 0, "{out}{err}");
    let (code, out, err) = standalone.secrets(database_url, &["list"]);
    assert_eq!(code, 0, "{err}");
    assert!(out.starts_with("etl/db\tpassword,user\t"), "{out}");
    standalone.wait("DAG `secrets`", || standalone.dag_ids() == ["secrets"]);
    let run_id = standalone.trigger("secrets");
    standalone.wait_for_state(&run_id, "success");
    let logs = logs(standalone.dir.path());
    assert!(
        logs.contains("password is ****") && logs.contains("env ****") && logs.contains("len 11"),
        "{logs}"
    );
    assert!(!logs.contains("hunter22-pw"), "{logs}");
}

/// Every task log, of every worker (`data/logs/<worker ID>/`).
fn logs(dir: &Path) -> String {
    let mut text = String::new();
    for worker in std::fs::read_dir(dir.join("data/logs")).unwrap() {
        for entry in std::fs::read_dir(worker.unwrap().path()).unwrap() {
            text.push_str(&std::fs::read_to_string(entry.unwrap().path()).unwrap_or_default());
        }
    }
    text
}

/// A new database on the test Postgres (`SCHEDR_TEST_POSTGRES_URL`): its URL.
fn postgres_database() -> String {
    let admin = std::env::var("SCHEDR_TEST_POSTGRES_URL").expect(
        "SCHEDR_TEST_POSTGRES_URL: an administrative Postgres URL (`make test-integration` sets it)",
    );
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let name = format!("e2e_{}_{nanos}", std::process::id());
    let created = Command::new("psql")
        .args([admin.as_str(), "-c", &format!("CREATE DATABASE {name}")])
        .output()
        .unwrap();
    assert!(
        created.status.success(),
        "{}",
        String::from_utf8_lossy(&created.stderr)
    );
    let (server, _) = admin.rsplit_once('/').unwrap();
    format!("{server}/{name}")
}
