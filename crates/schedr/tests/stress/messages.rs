//! Scenario 26 (M5.4h, the user, 2026-12-04): messages between two deployments, beside
//! scenario 1's load. Deployment `a` sends, `b` takes: tasks on `a` send messages (`schedr
//! task-ctx messages send`), each starting one run of an `EventNamed` DAG on `b`. From a send to
//! the run it starts, the latency (p50, p95, p99) and the throughput (messages a second, the
//! first sent to the last triggered) over four paths, one after another: the bare deployment
//! (an event posted on `b` starting `b`'s own run, the baseline), the postman alone (one
//! postman between `a` and `b`), Kafka and RabbitMQ (`a` and `b` in two federations, each with
//! its postman, signing and verifying). Only one path's postmen run at a time: another
//! postman's lease would carry its messages too.
//!
//! The buses: `SCHEDR_TEST_KAFKA` and `SCHEDR_TEST_RABBITMQ` (with
//! `SCHEDR_TEST_RABBITMQ_PASSWORD_FILE`), as the integration tests take them; `make stress` and
//! the Stress workflow start both for this scenario (Q40 A).

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use crate::check::{Report, quantile};
use crate::load::{ROLE_ENV, Size, Stress, cli, cli_many, command_dags};
use crate::support::{BINARY, postgres_database};

/// The paths, in the order they run, and the event name each one's messages go under.
const PATHS: [&str; 4] = ["bare", "postman", "kafka", "rabbitmq"];

/// The key of each path's first message, sent alone and waited for before the measured ones:
/// what a path takes to start (a postman connecting to its bus, a reader joining) isn't its
/// steady latency, so it is left out of the numbers.
const WARM_UP: &str = "warm-up";

/// How long a path's messages may take to arrive, at most.
pub const ARRIVE_WITHIN: Duration = Duration::from_mins(20);

/// A deployment with its mailbox port open: its cluster, its mailbox's URL and token file.
pub struct Deployment {
    pub stress: Stress,
    pub mailbox: String,
    pub token: PathBuf,
    /// Its sender name.
    sender: String,
}

impl Deployment {
    /// A distributed deployment sending as `sender` on its own database: a master, a webserver
    /// with its mailbox port (a token), `workers` workers of `slots`.
    pub fn start(sender: &str, workers: usize, slots: usize) -> Self {
        let mut stress = Stress::new(Some(postgres_database()));
        let token = stress.cluster.dir.path().join("mailbox-token");
        std::fs::write(&token, format!("{sender}-mailbox-token-long-enough")).unwrap();
        let token_file = token.display().to_string();
        let named = [("SCHEDR_CONFIG__MESSAGES__SENDER", sender)];
        let mut master = ROLE_ENV.to_vec();
        master.extend_from_slice(&named);
        let mut webserver = master.clone();
        webserver.extend_from_slice(&[
            ("SCHEDR_CONFIG__WEBSERVER__MAILBOX_PORT", "0"),
            ("SCHEDR_CONFIG__WEBSERVER__MAILBOX_TOKEN_FILE", &token_file),
        ]);
        stress.cluster.start_as("master", "master", &master);
        stress
            .cluster
            .start_as("webserver", "webserver", &webserver);
        stress.start_workers(workers, slots, &named);
        let mailbox = mailbox_of(&stress);
        Self {
            stress,
            mailbox,
            token,
            sender: sender.to_owned(),
        }
    }

    /// Its master killed with everything it started, as a pod dying (scenario 28), then
    /// started again on its port, taking the lead again.
    pub fn restart_master(&mut self) -> std::collections::HashMap<u32, u128> {
        let killed = crate::chaos::pod_death(&mut self.stress.cluster, "master");
        let mut env = ROLE_ENV.to_vec();
        env.push(("SCHEDR_CONFIG__MESSAGES__SENDER", self.sender.as_str()));
        self.stress.cluster.start_as("master", "master", &env);
        killed
    }

    /// This deployment as a postman's `[[postman.deployments]]` entry, named `name`.
    fn served_as(&self, name: &str) -> String {
        format!(
            "[[postman.deployments]]\nname = \"{name}\"\nurl = \"{}\"\ntoken_file = \"{}\"\n",
            self.mailbox,
            self.token.display()
        )
    }
}

/// The mailbox's URL, from the webserver's log line about it (its port; the address bound is
/// every interface's).
fn mailbox_of(stress: &Stress) -> String {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let log = stress.cluster.log_of("webserver");
        let port = log
            .split("the mailbox for `schedr-postman` on http://")
            .nth(1)
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|address| address.rsplit(':').next())
            .map(str::to_owned);
        if let Some(port) = port {
            return format!("http://127.0.0.1:{port}");
        }
        assert!(
            Instant::now() < deadline,
            "the webserver didn't say where its mailbox is:\n{log}"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// A `schedr-postman` process, its log kept; killed when dropped.
pub struct Postman {
    child: Child,
    log: PathBuf,
    /// Its configuration file, to start it again.
    config: PathBuf,
}

impl Postman {
    /// Starts `schedr-postman` as `name` in `dir` with `config`.
    fn start(dir: &Path, name: &str, config: &str) -> Self {
        let file = dir.join(format!("{name}.toml"));
        std::fs::write(&file, config).unwrap();
        let log = dir.join(format!("{name}.log"));
        let child = Self::spawn(&file, &log);
        Self {
            child,
            log,
            config: file,
        }
    }

    fn spawn(config: &Path, log: &Path) -> Child {
        let out = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(log)
            .unwrap();
        Command::new(env!("CARGO_BIN_EXE_schedr-postman"))
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .arg("--config")
            .arg(config)
            .stdout(Stdio::from(out.try_clone().unwrap()))
            .stderr(Stdio::from(out))
            .spawn()
            .unwrap()
    }

    /// Killed (`kill -9`), down for `down`, and started again with its configuration
    /// (scenario 28): what it held in memory is gone.
    pub fn restart(&mut self, down: Duration) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        std::thread::sleep(down);
        self.child = Self::spawn(&self.config, &self.log);
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Waits up to a minute until its log says `what`.
    fn wait_for_log(&self, what: &str) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !self.log().contains(what) {
            assert!(
                Instant::now() < deadline,
                "the postman didn't say `{what}`:\n{}",
                self.log()
            );
            std::thread::sleep(Duration::from_millis(200));
        }
    }
}

impl Drop for Postman {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A key pair of `schedr-postman keys new` in `dir`: its file and its public key.
fn key(dir: &Path, name: &str) -> (PathBuf, String) {
    let file = dir.join(format!("{name}.key"));
    let out = Command::new(env!("CARGO_BIN_EXE_schedr-postman"))
        .args(["keys", "new"])
        .arg(&file)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let public = String::from_utf8(out.stdout).unwrap();
    (file, public.lines().next().unwrap().trim().to_owned())
}

/// A sending DAG `id`: `tasks` command tasks, each sending (or, `post`, posting) `each` under
/// `name`, keyed by task and number, its data the time it was sent.
fn sending_dag(id: &str, name: &str, tasks: usize, each: usize, post: bool) -> String {
    let how = if post { "events post" } else { "messages send" };
    format!(
        r#"from schedr import CommandOperator, Dag

with Dag("{id}"):
    for k in range({tasks}):
        CommandOperator(
            f"s{{k:03}}",
            ["sh", "-c", f'for i in $(seq 1 {each}); do {BINARY} task-ctx {how} {name} --key k{{k}}-$i --data "{{{{\\"sent\\": $(date +%s.%N)}}}}" > /dev/null || exit 1; done'],
        )
"#
    )
}

/// The taking DAG `id`: a run per message under `name`, one quick task.
fn taking_dag(id: &str, name: &str) -> String {
    format!(
        r#"from schedr import CommandOperator, Dag, EventNamed

with Dag("{id}", trigger=EventNamed("{name}")):
    CommandOperator("took", "true")
"#
    )
}

/// What a path's messages measured: each one's latency (seconds), and the messages a second.
pub struct Measured {
    pub latencies: Vec<f64>,
    pub per_s: f64,
}

/// Each message of `name` from its send to the run it started on `taker`: the run's
/// `triggered_at` less the time in its data.
fn measured(taker: &Stress, dag: &str) -> Measured {
    let latencies = taker.db.floats(&format!(
        "SELECT EXTRACT(EPOCH FROM triggered_at)::float8 - (event->'data'->>'sent')::float8 \
         FROM runs WHERE dag_id = '{dag}' AND event->>'key' <> '{WARM_UP}'"
    ));
    let first_sent = taker.db.floats(&format!(
        "SELECT MIN((event->'data'->>'sent')::float8) FROM runs \
         WHERE dag_id = '{dag}' AND event->>'key' <> '{WARM_UP}'"
    ));
    let last_triggered = taker.db.floats(&format!(
        "SELECT EXTRACT(EPOCH FROM MAX(triggered_at))::float8 FROM runs \
         WHERE dag_id = '{dag}' AND event->>'key' <> '{WARM_UP}'"
    ));
    let span = match (first_sent.first(), last_triggered.first()) {
        (Some(first), Some(last)) if last > first => last - first,
        _ => f64::NAN,
    };
    let per_s = as_f64(latencies.len()) / span;
    Measured { latencies, per_s }
}

/// Waits until `taker` started `count` runs of `dag`, up to [`ARRIVE_WITHIN`]; at once a
/// failure when `sender`'s run of `sending` ended other than successful (nothing more comes).
fn wait_for_taken(taker: &Stress, dag: &str, count: usize, (sender, sending): (&Stress, &str)) {
    let want = i64::try_from(count).unwrap();
    let deadline = Instant::now() + ARRIVE_WITHIN;
    loop {
        let arrived = taker
            .db
            .count(&format!("SELECT COUNT(*) FROM runs WHERE dag_id = '{dag}'"));
        if arrived >= want {
            return;
        }
        let ended_badly = sender.db.count(&format!(
            "SELECT COUNT(*) FROM runs WHERE dag_id = '{sending}' AND state IN ('failed', 'cancelled')"
        ));
        assert!(
            ended_badly == 0,
            "{dag}: {sending} ended without sending everything ({arrived} of {count} arrived)\n{}",
            sender.cluster.logs()
        );
        assert!(
            Instant::now() < deadline,
            "{dag}: {arrived} of {count} messages arrived within {ARRIVE_WITHIN:?}\n{}",
            taker.cluster.logs()
        );
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// Into `report` a path's numbers for `what` (`messages`, `parcels`): `<path>_<what>`,
/// `_latency_p50_s`, `_p95_s`, `_p99_s`, `_<what>_per_s`.
pub fn record(report: &mut Report, path: &str, what: &str, measured: &Measured) {
    report.set(&format!("{path}_{what}"), as_f64(measured.latencies.len()));
    for (q, name) in [(0.5, "p50"), (0.95, "p95"), (0.99, "p99")] {
        report.set(
            &format!("{path}_latency_{name}_s"),
            quantile(&measured.latencies, q),
        );
    }
    report.set(&format!("{path}_{what}_per_s"), measured.per_s);
}

/// How many messages a path sends: `tasks` tasks of `each`.
fn sizes(size: Size) -> (usize, usize) {
    (size.n(4, 8), size.n(50, 250))
}

/// The bus settings for `kind` (`kafka`, else RabbitMQ), a prefix of their own.
fn bus(kind: &str) -> String {
    let prefix = format!("s{}-", uuid::Uuid::now_v7().simple());
    if kind == "kafka" {
        let servers = std::env::var("SCHEDR_TEST_KAFKA").expect(
            "SCHEDR_TEST_KAFKA: a Kafka broker's host:port (`make stress` starts one for \
             scenario 26)",
        );
        format!(
            "[[postman.buses]]\nname = \"main\"\nkind = \"kafka\"\nprefix = \"{prefix}\"\n\
             [postman.buses.kafka]\n\"bootstrap.servers\" = \"{servers}\"\n\
             \"auto.offset.reset\" = \"earliest\"\n"
        )
    } else {
        let url = std::env::var("SCHEDR_TEST_RABBITMQ").expect(
            "SCHEDR_TEST_RABBITMQ: a RabbitMQ broker's amqp:// URL (`make stress` starts one \
             for scenario 26)",
        );
        let password = std::env::var("SCHEDR_TEST_RABBITMQ_PASSWORD_FILE")
            .expect("SCHEDR_TEST_RABBITMQ_PASSWORD_FILE: its user's password in a file");
        format!(
            "[[postman.buses]]\nname = \"main\"\nkind = \"rabbitmq\"\nprefix = \"{prefix}\"\n\
             [postman.buses.rabbitmq]\nurl = \"{url}\"\npassword_file = \"{password}\"\n"
        )
    }
}

/// The postmen carrying `path` between `a` and `b`, each reading what its deployments listen
/// to before anything is sent (a bus carries what is published once its reader is there).
pub fn postmen_for(path: &str, a: &Deployment, b: &Deployment, dir: &Path) -> Vec<Postman> {
    let head = |id: &str, federation: &str, key: &str| {
        format!(
            "[ops]\nport = 0\n[tls]\nmode = \"mesh\"\n\
             [postman]\nid = \"{id}\"\nfederation = \"{federation}\"\n{key}"
        )
    };
    match path {
        "bare" => Vec::new(),
        "postman" => {
            let config =
                head("stress-postman", "stress", "") + &a.served_as("a") + &b.served_as("b");
            let postman = Postman::start(dir, "postman", &config);
            postman.wait_for_log("schedr-postman stress-postman");
            vec![postman]
        }
        kind => {
            let (key_a, public_a) = key(dir, &format!("{kind}-a"));
            let (key_b, public_b) = key(dir, &format!("{kind}-b"));
            let bus = bus(kind);
            let config = |federation: &str, key: &Path, deployment: String, peer: (&str, &str)| {
                head(
                    &format!("stress-{kind}-{federation}"),
                    federation,
                    &format!("key_file = \"{}\"\n", key.display()),
                ) + &deployment
                    + &format!(
                        "[[postman.peers]]\nname = \"{}\"\nkeys = [\"{}\"]\n",
                        peer.0, peer.1
                    )
                    + &bus
            };
            let sender = Postman::start(
                dir,
                &format!("{kind}-a"),
                &config("fa", &key_a, a.served_as("a"), ("fb", &public_b)),
            );
            let taker = Postman::start(
                dir,
                &format!("{kind}-b"),
                &config("fb", &key_b, b.served_as("b"), ("fa", &public_a)),
            );
            taker.wait_for_log("the bus reads what the deployments listen to");
            vec![sender, taker]
        }
    }
}

/// Scenario 26: messages between two deployments beside scenario 1's load on the sending one;
/// the four paths' latency and throughput, and the sending master's rounds within scenario
/// 1's limit (7 s at the 99th percentile).
pub fn messages(scenario: &'static str, load_dags: impl FnOnce(&Stress) -> Vec<String>) {
    let size = Size::get();
    let (tasks, each) = sizes(size);
    let count = tasks * each;
    let mut report = Report::new(scenario);
    report.set("messages_each_path", as_f64(count));
    let mut a = Deployment::start("stress-a", size.n(2, 8), size.n(4, 8));
    let mut b = Deployment::start("stress-b", 2, 8);
    let dir = a.stress.cluster.dir.path().to_owned();
    let mut taking = Vec::new();
    for path in PATHS {
        let name = format!("stress.{path}");
        let sender = if path == "bare" { &b } else { &a };
        sender.stress.write_dag(
            &format!("send_{path}"),
            &sending_dag(&format!("send_{path}"), &name, tasks, each, path == "bare"),
        );
        b.stress.write_dag(
            &format!("take_{path}"),
            &taking_dag(&format!("take_{path}"), &name),
        );
        taking.push(format!("take_{path}"));
    }
    let load = load_dags(&a.stress);
    a.stress
        .wait_for_dags(load.len() + PATHS.len() - 1, 10 * crate::MINUTE);
    b.stress.wait_for_dags(PATHS.len() + 1, 10 * crate::MINUTE);
    b.stress
        .expect_ok(&cli_many(&b.stress.cluster.api, unpause_calls(&taking), 4));
    // The runs `a` has had: each path's load and its sending run.
    let mut a_runs = 0;
    for path in PATHS {
        let postmen = postmen_for(path, &a, &b, &dir);
        if path != "bare" {
            // Scenario 1's load on the sending deployment, beside each path's messages, the same
            // for each (Codex's review of M5.4h: started once, it had ended before the buses').
            a.stress.trigger(&load, 1);
            a_runs += load.len() + 1;
        }
        let sender = if path == "bare" { &b } else { &a };
        let dag = format!("take_{path}");
        let (noun, verb) = if path == "bare" {
            ("events", "post")
        } else {
            ("messages", "send")
        };
        let call: Vec<String> = [noun, verb, &format!("stress.{path}"), "--key", WARM_UP]
            .iter()
            .map(|word| (*word).to_owned())
            .chain(["--data".to_owned(), "{\"sent\": 0}".to_owned()])
            .collect();
        let (code, _, err) = cli(&sender.stress.cluster.api, &call);
        assert_eq!(code, 0, "{path}: the warm-up message: {err}");
        wait_for_taken(&b.stress, &dag, 1, (&sender.stress, "-"));
        sender.stress.trigger(&[format!("send_{path}")], 1);
        wait_for_taken(
            &b.stress,
            &dag,
            count + 1,
            (&sender.stress, &format!("send_{path}")),
        );
        record(&mut report, path, "messages", &measured(&b.stress, &dag));
        drop(postmen);
        if path != "bare" {
            // The load ended before the next path's starts.
            a.stress.wait_for_runs(
                a_runs,
                size.time(20 * crate::MINUTE, 90 * crate::MINUTE),
                |_| {},
            );
        }
    }
    b.stress
        .wait_for_runs((count + 1) * PATHS.len() + 1, 30 * crate::MINUTE, |_| {});
    a.stress
        .measure_rounds_within(&mut report, "master", 1.0, 7.0);
    report.broken(b.stress.db.invariants(&["success"]));
    crate::finish(&a.stress, report, &["success"]);
}

/// A count of messages as a float, for a report.
#[allow(
    clippy::cast_precision_loss,
    reason = "a count of messages, far below 2^52"
)]
pub fn as_f64(count: usize) -> f64 {
    count as f64
}

/// `dags unpause` of each of `dags`.
pub fn unpause_calls(dags: &[String]) -> Vec<Vec<String>> {
    dags.iter()
        .map(|d| vec!["dags".to_owned(), "unpause".to_owned(), d.clone()])
        .collect()
}

/// Scenario 1's DAGs on `stress`, for scenario 26's sending deployment: a quarter of its load in
/// the full profile, as scenario 25's parts (it runs once, beside the messages).
pub fn scenario_1_dags(stress: &Stress) -> Vec<String> {
    let size = stress.size;
    let mut dags = command_dags(
        stress,
        "many",
        size.n(50, 250),
        size.n(10, 15),
        "sleep 0.1",
        0,
    );
    dags.extend(command_dags(
        stress,
        "wide",
        1,
        size.n(200, 1250),
        "sleep 0.1",
        0,
    ));
    dags
}
