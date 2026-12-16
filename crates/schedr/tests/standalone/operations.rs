//! Retention, memory budgets and a folder of DAGs as the root.

use pretty_assertions::assert_eq;

use super::*;

#[test]
fn retention_deletes_an_old_run_but_keeps_the_newest() {
    let dag = r#"
from schedr import Dag, task

@task
def one() -> int:
    return 1

with Dag("kept"):
    one()
"#;
    let standalone = Standalone::start_configured(
        &[("kept.py", dag)],
        None,
        &[],
        "\n[retention]\nruns = \"1s\"\n",
        &[("SCHEDR_HIDDEN__MASTER__RETENTION_INTERVAL", "200ms")],
    );
    standalone.wait("the DAG", || standalone.dag_ids() == ["kept"]);
    let first = standalone.trigger("kept");
    standalone.wait_for_state(&first, "success");
    let second = standalone.trigger("kept");
    standalone.wait_for_state(&second, "success");
    // The first ended over a second ago and isn't the newest: deleted.
    let ids = || {
        standalone.get("/api/v1/dags/kept/runs").map(|list| {
            list["runs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|run| run["run_id"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        })
    };
    standalone.wait("the old run deleted", || {
        ids().is_some_and(|ids| ids == [second.clone()])
    });
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(ids(), Some(vec![second]), "the newest stays");
}

#[test]
fn a_task_over_its_own_memory_budget_is_killed_a_capped_one_fails_inside() {
    let dag = r#"
import time
from schedr import Dag, task

@task(memory="64MiB")
def greedy() -> None:
    held = bytearray(400 << 20)
    time.sleep(10)

@task(memory="64MiB", hard_memory_limit=True)
def capped() -> None:
    bytearray(400 << 20)

with Dag("greedy"):
    greedy()

with Dag("capped"):
    capped()
"#;
    let standalone = Standalone::start(&[("memory.py", dag)], None);
    standalone.wait("the DAGs", || standalone.dag_ids() == ["capped", "greedy"]);
    let attempt = |run: &str, task: &str| {
        standalone
            .get(&format!("/api/v1/runs/{run}/tasks/{task}/attempts"))
            .unwrap()["attempts"][0]
            .clone()
    };
    let greedy = standalone.trigger("greedy");
    standalone.wait_for_state(&greedy, "failed");
    let killed = attempt(&greedy, "greedy");
    assert_eq!(killed["status"], "oom_killed", "{killed}");
    assert!(
        killed.to_string().contains("exceeded memory budget 64 MiB"),
        "{killed}"
    );

    let capped = standalone.trigger("capped");
    standalone.wait_for_state(&capped, "failed");
    let failed = attempt(&capped, "capped");
    assert_eq!(failed["status"], "failed", "{failed}");
    assert!(failed.to_string().contains("MemoryError"), "{failed}");
}

/// `schedr standalone --dag-path .` in a folder of DAG files (decision 488): the folder is the
/// one DAG root, named after it, instead of `SCHEDR_DAG_PATH`'s; a module beside the DAG file
/// imports with no script root.
#[test]
fn standalone_in_a_folder_of_dags_takes_it_as_its_root() {
    let helpers = "def greeting(name: str) -> str:\n    return f\"hello {name}\"\n";
    let pipeline = "\
from helpers import greeting
from schedr import Dag, task


@task
def greet() -> str:
    print(greeting(\"folder\"))
    return greeting(\"folder\")


with Dag(\"pipeline\"):
    greet()
";
    let standalone =
        Standalone::start_in_root(&[("helpers.py", helpers), ("pipeline.py", pipeline)]);
    standalone.wait("DAG `pipeline`", || standalone.dag_ids() == ["pipeline"]);
    let (_, dag) = &standalone.dags()[0];
    assert_eq!(
        dag["location"]["root"], "etl",
        "named after the folder `.` is"
    );
    assert_eq!(dag["location"]["path"], "pipeline.py");
    let run_id = standalone.trigger("pipeline");
    let run = standalone.wait_for_state(&run_id, "success");
    assert_eq!(task_states(&run), pairs(&[("greet", "success")]));
    let (code, out, err) = standalone.cli(&["tasks", "logs", &run_id, "greet", "--try", "1"]);
    assert_eq!((code, out.as_str()), (0, "hello folder\n"), "{err}");
    assert_eq!(
        standalone.dag_ids(),
        ["pipeline"],
        "SCHEDR_DAG_PATH's DAG isn't there"
    );
}
