//! Params, connections and cleanups.

use pretty_assertions::assert_eq;

use super::*;

#[test]
fn a_runs_params_reach_python_tasks_and_commands_and_are_shown_masked() {
    let dag = r#"
from dataclasses import dataclass
from datetime import date
from typing import Literal
from schedr import CommandOperator, Dag, dag_ctx, task

@dataclass
class ReportParams:
    name: str
    region: Literal["eu", "us"] = "eu"
    day: date | None = None
    db_password: str = ""
    start: date = date(2026, 1, 1)

@task
def extract(region: str, day: date | None) -> str:
    return f"{region} {day.year if day else None}"

@task
def inside() -> str:
    p = dag_ctx.params(ReportParams)
    return f"{p.name} {dag_ctx.params.region} {len(p.db_password)}"

with Dag("report", params=ReportParams):
    extract(region=dag_ctx.params.region, day=dag_ctx.params.day)
    inside()
    CommandOperator("publish", ["echo", t"{dag_ctx.params.start:%Y/%m}", t"{dag_ctx.params.name}"])
"#;
    let standalone = Standalone::start(&[("report.py", dag)], None);
    standalone.wait("DAG `report`", || standalone.dag_ids() == ["report"]);
    let command = standalone.cli_json(&[
        "runs",
        "trigger",
        "report",
        "-p",
        "name=q3",
        "-p",
        "region=us",
        "-p",
        "day=2026-10-01",
        "-p",
        "db_password=hunter2",
        "-p",
        "start=2026-10-01",
    ]);
    let run_id = command["result"]["run_id"].as_str().unwrap().to_owned();
    let run = standalone.wait_for_state(&run_id, "success");
    // Shown masked (decision 134): a field named by a secret word.
    assert_eq!(
        run["params"],
        json!({"name": "q3", "region": "us", "day": "2026-10-01", "db_password": "****",
               "start": "2026-10-01"})
    );
    let output = |task: &str| {
        standalone
            .get(&format!("/api/v1/runs/{run_id}/tasks/{task}/output"))
            .unwrap()["value"]
            .clone()
    };
    // A typed argument (a date stays a date), the class read in the task, a t-string.
    assert_eq!(output("extract"), "us 2026");
    assert_eq!(output("inside"), "q3 us 7");
    assert_eq!(output("publish")["stdout"], "2026/10 q3\n");
    let (code, out, err) = standalone.cli(&["runs", "show", &run_id]);
    assert_eq!(code, 0, "{err}");
    assert!(
        out.contains("params: day=2026-10-01 db_password=**** name=q3 region=us start=2026-10-01"),
        "{out}"
    );
    // The defaults fill in what a trigger leaves out; `--params` takes one object.
    let command =
        standalone.cli_json(&["runs", "trigger", "report", "--params", r#"{"name": "x"}"#]);
    let run_id = command["result"]["run_id"].as_str().unwrap().to_owned();
    let run = standalone.wait_for_state(&run_id, "success");
    assert_eq!(
        run["params"],
        json!({"name": "x", "region": "eu", "day": null, "db_password": "",
               "start": "2026-01-01"})
    );
    // Refused before a run exists, with the master's reason.
    for (given, reason) in [
        (vec!["-p", "name=x", "-p", "region=asia"], "`region`: "),
        (
            vec!["-p", "name=x", "-p", "nope=1"],
            "unknown parameter `nope`",
        ),
        (vec!["-p", "region=us"], "`name` is required"),
        (vec!["-p", "name=x", "-p", "day=someday"], "`day`: "),
        (
            vec!["-p", "name=x", "-p", "db_password:=5"],
            "`db_password`: doesn't fit its schema (the value isn't shown)",
        ),
    ] {
        let mut args = vec!["runs", "trigger", "report"];
        args.extend(given);
        let (code, _, err) = standalone.cli(&args);
        assert_eq!(code, 1, "{args:?}: {err}");
        assert!(err.starts_with("error: rejected: DAG `report`: "), "{err}");
        assert!(err.contains(reason), "{args:?}: {err}");
    }
    let (code, _, err) = standalone.cli(&["runs", "trigger", "report", "-p", "name"]);
    assert_eq!(code, 1);
    assert!(err.contains("give `name=text` or `name:=json`"), "{err}");
}

/// A DAG whose command, script and Python task read the run's context (`@SCHEDR@`: the
/// binary's path, quoted).
pub(super) const CTX_DAG: &str = r#"
import subprocess
import sys
from dataclasses import dataclass
from datetime import date, timedelta
from schedr import CommandOperator, Dag, task

SCHEDR = @SCHEDR@

@dataclass
class P:
    name: str
    day: date = date(2026, 1, 1)
    window: timedelta = timedelta(hours=1, minutes=30)
    pair: tuple[int, str] = (1, "a")

SCRIPT = (
    "from dataclasses import dataclass\n"
    "from datetime import date, timedelta\n"
    "from schedr.script import dag_ctx\n"
    "@dataclass\n"
    "class P:\n"
    "    name: str\n"
    "    day: date\n"
    "    window: timedelta\n"
    "    pair: tuple[int, str]\n"
    "p = dag_ctx.params\n"
    "print(type(p.day).__name__, p.day, type(p.window).__name__, p.window, p.pair, p.name)\n"
    "print(dag_ctx.run.id, dag_ctx.run.kind, dag_ctx.run.planned_for.isoformat(), dag_ctx.dag_id)\n"
    "print(dag_ctx.params(P).day.year)\n"
)
CHILD = (
    "import subprocess, sys\n"
    "r = subprocess.run([sys.argv[1], 'dag-ctx', 'params', 'get'], capture_output=True, text=True)\n"
    "print(r.returncode, r.stderr.strip())\n"
)

@task
def python_child() -> str:
    r = subprocess.run([SCHEDR, "dag-ctx", "run", "get"], capture_output=True, text=True)
    return f"{r.returncode} {r.stderr.strip()}"

with Dag("ctx", params=P):
    CommandOperator("cli", ["sh", "-c",
        f"{SCHEDR} dag-ctx params get && {SCHEDR} dag-ctx run get"
        f" && {SCHEDR} dag-ctx run get --field id && {SCHEDR} dag-ctx params get --field day"])
    CommandOperator("script", [sys.executable, "-c", SCRIPT])
    CommandOperator("child", [sys.executable, "-c", CHILD, SCHEDR])
    python_child()
"#;

#[test]
fn a_command_and_a_plain_script_read_the_same_params_and_run() {
    // A command (`schedr dag-ctx`), a Python script it runs (`schedr.script`), a Python script
    // starting `schedr dag-ctx` without `pass_fds`, and a Python task's subprocess (no channel).
    let dag = CTX_DAG.replace("@SCHEDR@", &format!("{BINARY:?}"));
    let standalone = Standalone::start(&[("ctx.py", &dag)], None);
    standalone.wait("DAG `ctx`", || standalone.dag_ids() == ["ctx"]);
    let command = standalone.cli_json(&[
        "runs",
        "trigger",
        "ctx",
        "-p",
        "name=q3",
        "-p",
        "day=2026-10-01",
    ]);
    let run_id = command["result"]["run_id"].as_str().unwrap().to_owned();
    let run = standalone.wait_for_state(&run_id, "success");
    let planned_for = run["run"]["planned_for"].as_str().unwrap().to_owned();
    let stdout = |task: &str| {
        standalone
            .get(&format!("/api/v1/runs/{run_id}/tasks/{task}/output"))
            .unwrap()["value"]["stdout"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let cli = stdout("cli");
    let lines: Vec<&str> = cli.lines().collect();
    assert_eq!(lines.len(), 4, "{cli}");
    assert_eq!(
        serde_json::from_str::<Value>(lines[0]).unwrap(),
        json!({"name": "q3", "day": "2026-10-01", "window": "P0DT5400.000000S",
               "pair": [1, "a"]})
    );
    let run_info: Value = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(run_info["id"], run_id.as_str());
    assert_eq!(run_info["dag_id"], "ctx");
    assert_eq!(run_info["kind"], "manual");
    assert_eq!(lines[2], run_id);
    assert_eq!(lines[3], "2026-10-01");
    // The script reads the same values, decoded as in a task.
    let script = stdout("script");
    let script: Vec<&str> = script.lines().collect();
    assert_eq!(script[0], "date 2026-10-01 timedelta 1:30:00 (1, 'a') q3");
    let planned: jiff::Timestamp = planned_for.parse().unwrap();
    let said: jiff::Timestamp = script[1].split(' ').nth(2).unwrap().parse().unwrap();
    assert_eq!(said, planned);
    assert_eq!(
        script[1].split(' ').collect::<Vec<_>>()[..2],
        [run_id.as_str(), "manual"]
    );
    assert!(script[1].ends_with(" ctx"), "{}", script[1]);
    assert_eq!(script[2], "2026");
    // Python's subprocess closes the descriptor: the message says how to pass it.
    let child = stdout("child");
    assert!(child.starts_with("1 error: "), "{child}");
    assert!(child.contains("pass_fds=["), "{child}");
    // A Python task's processes have no channel.
    let output = standalone
        .get(&format!("/api/v1/runs/{run_id}/tasks/python_child/output"))
        .unwrap()["value"]
        .clone();
    let output = output.as_str().unwrap();
    assert!(
        output.starts_with("1 error: `schedr dag-ctx` must be run inside a schedr task"),
        "{output}"
    );
}

/// Connections of the test Postgres, its password a secret; `api`'s token never stored.
pub(super) fn connections_file() -> String {
    let admin = std::env::var("SCHEDR_TEST_POSTGRES_URL").expect(
        "SCHEDR_TEST_POSTGRES_URL: an administrative Postgres URL (`make test-integration` sets it)",
    );
    let (userinfo, place) = admin
        .trim_start_matches("postgres://")
        .trim_start_matches("postgresql://")
        .split_once('@')
        .expect("a URL with a user");
    let user = userinfo.split(':').next().unwrap_or_default();
    format!(
        r#"
from schedr import secrets
from schedr.connections import SQL, Generic

warehouse = SQL(
    "warehouse",
    url="postgresql://{place}?sslmode=disable",
    user="{user}",
    password=secrets["etl/db"]["password"],
)
api = Generic("api", token=secrets["etl/api"]["token"])
region = Generic("region", name="eu-west")
"#
    )
}

/// The password the test Postgres takes.
pub(super) fn postgres_password() -> String {
    let admin = std::env::var("SCHEDR_TEST_POSTGRES_URL").unwrap_or_default();
    let userinfo = admin.split_once("://").unwrap_or_default().1;
    let userinfo = userinfo.split_once('@').unwrap_or_default().0;
    userinfo.split_once(':').unwrap_or_default().1.to_owned()
}

#[test]
fn connections_are_checked_and_tested_on_a_worker() {
    let standalone = Standalone::start(&[("conns.py", &connections_file())], None);
    let (code, out, err) = standalone.secrets(None, &["set", "etl/db", "password=wrong-pw-123"]);
    assert_eq!(code, 0, "{out}{err}");
    // Once parsed: the root's connections known to the master.
    let mut last = (0, String::new(), String::new());
    standalone.wait("the connections to be known", || {
        last = standalone.cli(&["connections", "check", "--json"]);
        !last.2.contains("no root defines connections") && !last.2.contains("no parsed code")
    });
    let (code, out, err) = last;
    assert_eq!(code, 1, "a missing secret fails the check: {out}{err}");
    let result: Value = serde_json::from_str(&out).unwrap();
    let job = &result["jobs"][0];
    assert_eq!(
        (job["root"].as_str(), job["state"].as_str()),
        (Some("etl"), Some("done"))
    );
    let reports: Vec<(String, bool, Vec<String>)> = job["connections"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            let secrets = r["secrets"]
                .as_array()
                .map(|s| {
                    s.iter()
                        .map(|s| {
                            format!(
                                "{} {}",
                                s["secret"].as_str().unwrap(),
                                s["state"].as_str().unwrap()
                            )
                        })
                        .collect()
                })
                .unwrap_or_default();
            (
                r["name"].as_str().unwrap().to_owned(),
                r["ok"].as_bool().unwrap(),
                secrets,
            )
        })
        .collect();
    assert_eq!(
        reports,
        [
            (
                "api".to_owned(),
                false,
                vec!["secrets['etl/api']['token'] missing".to_owned()]
            ),
            ("region".to_owned(), true, vec![]),
            (
                "warehouse".to_owned(),
                true,
                vec!["secrets['etl/db']['password'] present".to_owned()]
            ),
        ]
    );
    assert!(!out.contains("wrong-pw-123"), "{out}");
    // The table names what is missing.
    let (code, table, _) = standalone.cli(&["connections", "check", "etl", "--name", "api"]);
    assert_eq!(code, 1);
    assert!(
        table.contains("api: secret `secrets['etl/api']['token']` missing"),
        "{table}"
    );

    // A wrong password fails the test, its message masked; the right one passes.
    let (code, out, err) =
        standalone.cli(&["connections", "test", "warehouse", "--timeout", "30s"]);
    assert_eq!(code, 1, "{out}{err}\n{}", standalone.log());
    assert!(out.contains("password authentication failed"), "{out}");
    assert!(!out.contains("wrong-pw-123"), "{out}");
    let right = format!("password={}", postgres_password());
    let (code, out, err) = standalone.secrets(None, &["set", "etl/db", &right]);
    assert_eq!(code, 0, "{out}{err}");
    let (code, out, err) = standalone.cli(&["connections", "test", "warehouse"]);
    assert_eq!(code, 0, "{out}{err}\n{}", standalone.log());
    assert!(out.contains("warehouse") && out.contains("ok ("), "{out}");
    // Without a check of its own, opened and closed (decision 198).
    let (code, out, err) = standalone.cli(&["connections", "test", "region"]);
    assert_eq!(code, 0, "{out}{err}");
    // An unknown one is refused by the master.
    let (code, _, err) = standalone.cli(&["connections", "test", "nope"]);
    assert_eq!(code, 1);
    assert!(err.contains("no root defines connection `nope`"), "{err}");
}

pub(super) const CLEANUPS: &str = r#"
import time
from datetime import timedelta

from schedr import Dag, task

def slow_and_failing() -> None:
    time.sleep(1.5)
    raise ValueError("can't clean")

@task(cleanup=slow_and_failing, cleanup_retries=1, cleanup_retry_delay=timedelta(0))
def works() -> int:
    return 1

with Dag("cleanups"):
    works()
"#;

#[test]
fn on_postgres_a_cleanup_shows_cleaning_up_and_its_failure_fails_the_run() {
    let url = postgres_database();
    let standalone = Standalone::start(&[("cleanups.py", CLEANUPS)], Some(&url));
    let query = |sql: &str| {
        let out = Command::new("psql")
            .args([url.as_str(), "-tAc", sql])
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };
    standalone.wait("DAG `cleanups`", || standalone.dag_ids() == ["cleanups"]);
    let run_id = standalone.trigger("cleanups");
    standalone.wait("the instance in its cleanup", || {
        query("SELECT state FROM task_instances") == "cleaning_up"
    });
    standalone.wait_for_state(&run_id, "failed");
    assert_eq!(
        query("SELECT state, cleanup_result FROM task_instances"),
        "success|failed"
    );
    assert_eq!(
        query(
            "SELECT status, cleanup_result, cleanup_tries, cleanup_error_kind IS NULL FROM attempts"
        ),
        "success|failed|2|t"
    );
    assert!(
        query("SELECT cleanup_error_summary FROM attempts").contains("can't clean"),
        "the cleanup's error is stored"
    );
}
