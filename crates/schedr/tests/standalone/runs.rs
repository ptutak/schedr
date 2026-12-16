//! Runs end to end: secrets, chains, Postgres, outcomes, mapped tasks, branches, retries and cancels.

use pretty_assertions::assert_eq;

use super::*;

#[test]
fn a_task_reads_secrets_set_with_the_cli() {
    let standalone = Standalone::start(&[("secret_reads.py", SECRETS)], None);
    secrets_set_with_the_cli_reach_a_task(&standalone, None);
    // Encrypted at rest: no value in the SQLite files.
    for entry in std::fs::read_dir(standalone.dir.path().join("data")).unwrap() {
        let path = entry.unwrap().path();
        if path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("schedr.db")
        {
            // A journal listed can be gone by now (SQLite removes it at a commit's end).
            let bytes = match std::fs::read(&path) {
                Ok(bytes) => bytes,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => panic!("{}: {e}", path.display()),
            };
            assert!(
                !bytes.windows(11).any(|w| w == b"hunter22-pw"),
                "{} holds the value",
                path.display()
            );
        }
    }
}

/// Reads a secret from Vault: the default storage, and by name.
pub(super) const VAULT_SECRETS: &str = r#"
from schedr import CommandOperator, Dag, secrets, task

@task
def check(password: str, port: str) -> int:
    assert password == "hunter22-vault", "the password"
    assert port == "5432", "a number as its JSON text"
    print("password is", password)
    return len(password)

with Dag("vault"):
    check(secrets["PATH"]["password"], secrets.vault["PATH"]["port"])
    CommandOperator("cmd", ["sh", "-c", 'echo "env $PW"'], env={"PW": secrets["PATH"]["password"]})
"#;

#[test]
fn a_task_reads_secrets_from_vault() {
    let url = std::env::var("SCHEDR_TEST_VAULT_URL")
        .expect("SCHEDR_TEST_VAULT_URL: a Vault in dev mode (`make test-integration` starts one)");
    let token = std::env::var("SCHEDR_TEST_VAULT_TOKEN").unwrap_or_else(|_| "root".to_owned());
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = format!("e2e-{}-{nanos}/db", std::process::id());
    let written = Command::new("curl")
        .args([
            "-sf",
            "-X",
            "POST",
            "-H",
            &format!("X-Vault-Token: {token}"),
        ])
        .args([
            "-d",
            r#"{"data": {"password": "hunter22-vault", "port": 5432}}"#,
        ])
        .arg(format!("{url}/v1/secret/data/{path}"))
        .status()
        .unwrap();
    assert!(written.success());
    let dag = VAULT_SECRETS.replace("PATH", &path);
    let config = format!(
        "\n[secret_storage.vault]\ntype = \"vault\"\naddress = \"{url}\"\n\
         auth = {{ method = \"token\" }}\n"
    );
    let standalone = Standalone::start_configured(
        &[("vault.py", &dag)],
        None,
        &[],
        &config,
        &[("SCHEDR_CONFIG__SECRET_STORAGE__VAULT__TOKEN", &token)],
    );
    standalone.wait("DAG `vault`", || standalone.dag_ids() == ["vault"]);
    let run_id = standalone.trigger("vault");
    standalone.wait_for_state(&run_id, "success");
    let logs = logs(standalone.dir.path());
    assert!(
        logs.contains("password is ****") && logs.contains("env ****"),
        "{logs}"
    );
    assert!(!logs.contains("hunter22-vault"), "{logs}");
}

pub(super) fn a_chain_runs_end_to_end(standalone: &Standalone) {
    standalone.wait("DAG `chain`", || standalone.dag_ids() == ["chain"]);
    let (_, chain) = &standalone.dags()[0];
    assert_eq!(chain["trigger_state"], Value::Null, "no trigger, no switch");
    assert_eq!(chain["location"]["path"], "chain.py");
    let run_id = standalone.trigger("chain");
    let run = standalone.wait_for_state(&run_id, "success");
    assert_eq!(
        task_states(&run),
        pairs(&[
            ("extract", "success"),
            ("load", "success"),
            ("report", "success")
        ])
    );
    assert!(logs(standalone.dir.path()).contains("report loaded 3"));
    // The same log through the API, from standalone's worker.
    let (code, out, err) = standalone.cli(&["tasks", "logs", &run_id, "report", "--try", "1"]);
    assert_eq!((code, out.as_str()), (0, "report loaded 3\n"), "{err}");
    let (code, out, _) = standalone.cli(&["runs", "list", "chain"]);
    assert_eq!(code, 0);
    assert!(
        out.contains(&run_id) && out.contains("manual") && out.contains("success"),
        "{out}"
    );
    // The web UI, served next to the API over the same deployment.
    let list = standalone.page("/").expect("the UI's DAG list");
    assert!(
        list.contains(r#"href="/d/default/dags/chain""#) && list.contains("Manual"),
        "{list}"
    );
    let page = standalone
        .page("/d/default/dags/chain")
        .expect("the UI's DAG page");
    assert!(
        page.contains(&run_id) && page.contains(r#"class="state success""#),
        "{page}"
    );
}

#[test]
fn a_chain_with_data_flow_into_a_command_runs_end_to_end() {
    let standalone = Standalone::start(&[("chain.py", CHAIN)], None);
    a_chain_runs_end_to_end(&standalone);
}

#[test]
fn the_same_run_works_on_postgres() {
    let standalone = Standalone::start(&[("chain.py", CHAIN)], Some(&postgres_database()));
    a_chain_runs_end_to_end(&standalone);
}

#[test]
fn a_task_reads_secrets_set_with_the_cli_on_postgres() {
    let url = postgres_database();
    let standalone = Standalone::start(&[("secret_reads.py", SECRETS)], Some(&url));
    secrets_set_with_the_cli_reach_a_task(&standalone, Some(&url));
    let stored = Command::new("psql")
        .args([url.as_str(), "-tAc", "SELECT data FROM secrets"])
        .output()
        .unwrap();
    let stored = String::from_utf8_lossy(&stored.stdout);
    assert!(stored.contains("\"password\": \"v1:"), "{stored}");
    assert!(!stored.contains("hunter22-pw"), "{stored}");
}

#[test]
fn a_standalones_deployment_is_one_process_holding_its_master_and_worker() {
    // M4.4b: one rectangle on the Deployments page, the process, holding both.
    let standalone = Standalone::start(&[("chain.py", CHAIN)], None);
    let mut deployment = None;
    for _ in 0..200 {
        deployment = standalone
            .get("/api/v1/deployment")
            .filter(|d| d["masters"].as_array().is_some_and(|m| !m.is_empty()))
            .filter(|d| d["workers"][0]["process_id"].is_string());
        if deployment.is_some() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let deployment = deployment.expect("the master's row and the worker's registration");
    let process = &deployment["webserver"]["process_id"];
    assert_eq!(deployment["masters"][0]["role"], "leader", "{deployment}");
    assert_eq!(&deployment["masters"][0]["process_id"], process);
    assert_eq!(&deployment["workers"][0]["process_id"], process);
    assert_eq!(
        deployment["workers"][0]["master_id"],
        deployment["masters"][0]["master_id"]
    );
    // Each part's configuration: the process's.
    assert!(deployment["workers"][0]["config"]["worker"].is_object());
    assert!(deployment["masters"][0]["config"]["master"].is_object());
    let page = Command::new("curl")
        .args(["-sf", &format!("{}/deployments", standalone.api)])
        .output()
        .unwrap();
    let page = String::from_utf8_lossy(&page.stdout);
    // One process: its UI, webserver, master and worker, with no line between them.
    assert_eq!(page.matches("<g class=\"process\">").count(), 1, "{page}");
    for kind in ["ui", "webserver", "master", "worker"] {
        let node = format!("<a class=\"node {kind}\"");
        assert_eq!(page.matches(&node).count(), 1, "{kind}: {page}");
    }
    assert_eq!(page.matches("<path class=\"edge ").count(), 0, "{page}");
}

#[test]
fn outcomes_route_a_run_from_python_and_from_exit_codes() {
    let dag = r#"
from dataclasses import dataclass
from schedr import CommandOperator, Dag, Outcome, task

@dataclass
class Rows:
    rows: list[int]

@dataclass
class Unavailable:
    reason: str

class Check(Outcome):
    CHANGED = 0
    UNCHANGED = 3

@task
def fetch() -> Rows | Unavailable:
    return Unavailable("down")

@task
def load(data: Rows) -> int:
    return len(data.rows)

@task
def report(why: Unavailable) -> str:
    return why.reason

@task
def react(outcome: Check) -> str:
    return outcome.name

with Dag("routed"):
    fetched = fetch()
    load(fetched.on(Rows))
    report(fetched.on(Unavailable))
    probe = CommandOperator("probe", "exit 3", outcomes=Check)
    probe.on(Check.CHANGED) >> CommandOperator("on_change", "true")
    react(probe.outcome)
"#;
    let standalone = Standalone::start(&[("routed.py", dag)], None);
    standalone.wait("DAG `routed`", || standalone.dag_ids() == ["routed"]);
    let run_id = standalone.trigger("routed");
    let run = standalone.wait_for_state(&run_id, "success");
    assert_eq!(
        task_states(&run),
        pairs(&[
            ("fetch", "success"),
            ("load", "skipped"),
            ("on_change", "skipped"),
            ("probe", "success"),
            ("react", "success"),
            ("report", "success"),
        ])
    );
    let output = |task: &str| {
        standalone
            .get(&format!("/api/v1/runs/{run_id}/tasks/{task}/output"))
            .unwrap()
    };
    // The outcome union's member reached `report` decoded; the exit code 3 is UNCHANGED.
    assert_eq!(output("report")["value"], "down", "{}", output("report"));
    assert_eq!(output("react")["value"], "UNCHANGED", "{}", output("react"));
    assert_eq!(
        output("fetch")["outcome"],
        "Unavailable",
        "{}",
        output("fetch")
    );
    assert_eq!(
        output("probe")["outcome"],
        "UNCHANGED",
        "{}",
        output("probe")
    );
}

#[test]
fn a_mapped_task_runs_its_instances_and_lanes_and_the_gathers_get_their_lists() {
    let dag = r#"
from schedr import Dag, Data, task

class Rows(Data):
    count: int

class Missing(Data):
    reason: str

@task
def list_files() -> list[str]:
    return ["a.csv", "missing.csv", "bb.csv"]

@task
def fetch(bucket: str, path: str) -> Rows | Missing:
    if path.startswith("missing"):
        return Missing(reason=f"{bucket}/{path} not found")
    return Rows(count=len(path))

@task
def count(rows: Rows) -> int:
    return rows.count * 10

@task
def total(counts: list[int | None]) -> list[int | None]:
    return counts

@task
def summary(results: list[Rows | Missing]) -> list[str]:
    return [type(r).__name__ for r in results]

with Dag("mapped"):
    results = fetch.partial(bucket="raw").expand(path=list_files())
    total(count.expand(rows=results.on(Rows)))
    summary(results)
"#;
    let standalone = Standalone::start(&[("mapped.py", dag)], None);
    standalone.wait("DAG `mapped`", || standalone.dag_ids() == ["mapped"]);
    let run_id = standalone.trigger("mapped");
    standalone.wait_for_state(&run_id, "success");
    let output = |task: &str| {
        standalone
            .get(&format!("/api/v1/runs/{run_id}/tasks/{task}/output"))
            .unwrap()
    };
    // `count` ran for the two `Rows` lanes (its instance for `Missing` was skipped: `None`
    // in the gathered list), in the order of the files.
    assert_eq!(
        output("total")["value"],
        serde_json::json!([50, null, 60]),
        "{}",
        output("total")
    );
    // A gather of the whole union sees every instance, each decoded as its own member.
    assert_eq!(
        output("summary")["value"],
        serde_json::json!(["Rows", "Missing", "Rows"]),
        "{}",
        output("summary")
    );

    mapped_run_per_instance(&standalone, &run_id);
}

/// The mapped run of the test above, per instance (decisions 80-86): the API, the CLI and the
/// UI.
pub(super) fn mapped_run_per_instance(standalone: &Standalone, run_id: &str) {
    let output = |task: &str| {
        standalone
            .get(&format!("/api/v1/runs/{run_id}/tasks/{task}/output"))
            .unwrap()
    };
    // The run's tasks list the whole task, then its instances.
    let run = standalone.get(&format!("/api/v1/runs/{run_id}")).unwrap();
    let rows: Vec<(String, i64, Value)> = run["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|t| t["task_id"] == "fetch")
        .map(|t| {
            (
                t["state"].as_str().unwrap().to_owned(),
                t["map_index"].as_i64().unwrap(),
                t["instances"].clone(),
            )
        })
        .collect();
    let row = |state: &str, index, instances| (state.to_owned(), index, instances);
    assert_eq!(
        rows,
        [
            row("success", -1, serde_json::json!(3)),
            row("success", 0, Value::Null),
            row("success", 1, Value::Null),
            row("success", 2, Value::Null),
        ]
    );
    // The whole task's output is the gathered list; one instance's, its own.
    assert_eq!(output("count")["value"], serde_json::json!([50, null, 60]));
    let second = standalone
        .get(&format!(
            "/api/v1/runs/{run_id}/tasks/fetch/output?map_index=1"
        ))
        .unwrap();
    assert_eq!(
        (&second["outcome"], &second["value"]["reason"]),
        (
            &serde_json::json!("Missing"),
            &serde_json::json!("raw/missing.csv not found")
        )
    );
    // Attempts need an instance (a 400 without one); the CLI takes `--map-index`.
    let attempts = |query: &str| {
        standalone.get(&format!(
            "/api/v1/runs/{run_id}/tasks/fetch/attempts{query}"
        ))
    };
    assert_eq!(attempts(""), None);
    assert_eq!(
        attempts("?map_index=2").unwrap()["attempts"][0]["status"],
        "success"
    );
    let (code, _, err) = standalone.cli(&["tasks", "logs", run_id, "fetch", "--map-index", "0"]);
    assert_eq!(code, 0, "{err}");
    mapped_run_in_the_cli(standalone, run_id);
    // The UI: the mapped task's panel lists its instances.
    let panel = standalone
        .page(&format!("/d/default/runs/{run_id}?task=fetch"))
        .expect("the run page with the mapped task's panel");
    assert!(
        panel.contains("fetch ×3") && panel.contains("Instances") && panel.contains("[2]"),
        "{panel}"
    );
    let one = standalone
        .page(&format!(
            "/d/default/runs/{run_id}?task=fetch&map_index=1&tab=output"
        ))
        .expect("an instance's panel");
    assert!(one.contains("fetch[1]") && one.contains("Missing"), "{one}");
    // The instance's panel names the graph's node, so the node stays selected on a swap.
    assert!(
        one.contains(r#"<div class="panel-head" data-task="fetch">"#),
        "{one}"
    );
    // A download names an instance it can read, never the gathered list instead.
    let download = format!("/d/default/runs/{run_id}/tasks/fetch/output.json");
    assert!(
        standalone
            .page(&format!("{download}?map_index=1"))
            .is_some()
    );
    assert_eq!(standalone.page(&format!("{download}?map_index=nope")), None);
}

/// The mapped run in the CLI's reads (decision 86, M4.3d): `runs show`, `tasks attempts` and
/// `tasks output`.
pub(super) fn mapped_run_in_the_cli(standalone: &Standalone, run_id: &str) {
    // `runs show` lists the whole task, then its instances (decision 86).
    let (code, out, err) = standalone.cli(&["runs", "show", run_id]);
    assert_eq!(code, 0, "{err}");
    let names: Vec<&str> = out
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .filter(|name| name.starts_with("fetch"))
        .collect();
    assert_eq!(
        names,
        ["fetch", "fetch[0]", "fetch[1]", "fetch[2]"],
        "{out}"
    );
    let whole = out.lines().find(|l| l.starts_with("fetch ")).unwrap();
    assert_eq!(
        whole.split_whitespace().collect::<Vec<_>>(),
        ["fetch", "success", "SUCCESS", "0", "3"],
        "{out}"
    );
    // Attempts of an instance; a mapped task needs one.
    let (code, out, err) =
        standalone.cli(&["tasks", "attempts", run_id, "fetch", "--map-index", "2"]);
    assert_eq!(code, 0, "{err}");
    assert!(
        out.lines()
            .nth(1)
            .is_some_and(|l| l.starts_with("1    success")),
        "{out}"
    );
    // That instance's attempt, not another's: every instance succeeded, so compare IDs.
    let api = |index: u32| {
        standalone
            .get(&format!(
                "/api/v1/runs/{run_id}/tasks/fetch/attempts?map_index={index}"
            ))
            .unwrap()["attempts"][0]["attempt_id"]
            .clone()
    };
    let cli = standalone.cli_json(&["tasks", "attempts", run_id, "fetch", "--map-index", "2"]);
    assert_eq!(cli["attempts"][0]["attempt_id"], api(2), "{cli}");
    assert_ne!(api(2), api(0));
    let (code, _, err) = standalone.cli(&["tasks", "attempts", run_id, "fetch"]);
    assert_ne!(code, 0);
    assert!(err.contains("map_index"), "{err}");
    // The gathered list as JSON, ready for a pipe; one instance's output and outcome.
    let (code, out, err) = standalone.cli(&["tasks", "output", run_id, "count"]);
    assert_eq!(code, 0, "{err}");
    assert_eq!(
        serde_json::from_str::<Value>(&out).unwrap(),
        serde_json::json!([50, null, 60])
    );
    let one = standalone.cli_json(&["tasks", "output", run_id, "fetch", "--map-index", "1"]);
    assert_eq!(one["outcome"], "Missing", "{one}");
    assert_eq!(one["value"]["reason"], "raw/missing.csv not found", "{one}");
    // A task the run doesn't have is an error, not an empty table.
    let (code, _, err) = standalone.cli(&["tasks", "attempts", run_id, "ghost"]);
    assert_ne!(code, 0);
    assert!(err.contains("no task `ghost` in run"), "{err}");
}

#[test]
fn a_branch_runs_only_the_targets_it_chose() {
    let dag = r#"
from schedr import CommandOperator, Dag, Task, branch

@branch
def targets() -> list[Task]:
    return [to_b]

with Dag("branched"):
    chooser = targets()
    to_a = CommandOperator("to_a", "true")
    to_b = CommandOperator("to_b", "true")
    chooser >> [to_a, to_b]
"#;
    let standalone = Standalone::start(&[("branched.py", dag)], None);
    standalone.wait("DAG `branched`", || standalone.dag_ids() == ["branched"]);
    let run_id = standalone.trigger("branched");
    let run = standalone.wait_for_state(&run_id, "success");
    assert_eq!(
        task_states(&run),
        pairs(&[
            ("targets", "success"),
            ("to_a", "skipped"),
            ("to_b", "success")
        ])
    );
    let chosen = standalone
        .get(&format!("/api/v1/runs/{run_id}/tasks/targets/output"))
        .unwrap();
    assert_eq!(chosen["value"], serde_json::json!(["to_b"]), "{chosen}");
}

#[test]
fn a_failure_is_retried_then_fails_the_run_and_its_downstream_task() {
    let dag = r#"
from datetime import timedelta
from schedr import Dag, task

@task(retries=1, retry_delay=timedelta(milliseconds=200))
def flaky() -> int:
    raise ValueError("source is down")

@task
def after(value: int) -> None: ...

with Dag("flaky"):
    after(flaky())
"#;
    let standalone = Standalone::start(&[("flaky.py", dag)], None);
    standalone.wait("DAG `flaky`", || standalone.dag_ids() == ["flaky"]);
    let run_id = standalone.trigger("flaky");
    let run = standalone.wait_for_state(&run_id, "failed");
    assert_eq!(
        task_states(&run),
        pairs(&[("after", "upstream_failed"), ("flaky", "failed")])
    );
    let attempts = standalone
        .get(&format!("/api/v1/runs/{run_id}/tasks/flaky/attempts"))
        .unwrap();
    let attempts = attempts["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 2);
    for attempt in attempts {
        assert_eq!(attempt["status"], "failed");
        assert_eq!(attempt["error_summary"]["message"], "source is down");
    }
}

#[test]
fn a_running_task_is_stopped_when_its_run_is_cancelled() {
    let dag = r#"
import time
from schedr import Dag, task

@task
def slow() -> None:
    time.sleep(120)

with Dag("slow"):
    slow()
"#;
    let standalone = Standalone::start(&[("slow.py", dag)], None);
    standalone.wait("DAG `slow`", || standalone.dag_ids() == ["slow"]);
    let run_id = standalone.trigger("slow");
    standalone.wait("the task to run", || {
        let attempts = standalone.get(&format!("/api/v1/runs/{run_id}/tasks/slow/attempts"));
        attempts.is_some_and(|a| a["attempts"].as_array().is_some_and(|a| !a.is_empty()))
    });
    let (code, out, err) = standalone.cli(&["runs", "cancel", &run_id]);
    assert_eq!(code, 0, "{err}");
    assert!(
        out.starts_with(&format!("cancelling run {run_id}")),
        "{out}"
    );
    let run = standalone.wait_for_state(&run_id, "cancelled");
    assert_eq!(task_states(&run), pairs(&[("slow", "cancelled")]));
    let attempts = standalone
        .get(&format!("/api/v1/runs/{run_id}/tasks/slow/attempts"))
        .unwrap();
    assert_eq!(attempts["attempts"][0]["status"], "cancelled");
}
