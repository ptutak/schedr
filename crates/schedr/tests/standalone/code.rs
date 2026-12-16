//! New code: libraries in other roots, pokes moving to it, wait steps switched off, a drain.

use pretty_assertions::assert_eq;

use super::*;

/// A DAG reading a flag of a library in the other root, into its description.
pub(super) const USES_SHARED: &str = r#"from flags_lib import FLAG

from schedr import Dag, task

@task
def uses() -> str:
    import flags_lib

    return flags_lib.FLAG

with Dag("uses_shared", description=FLAG):
    uses()
"#;

pub(super) fn description(standalone: &Standalone, dag: &str) -> Option<String> {
    standalone.dags().into_iter().find_map(|(id, value)| {
        (id == dag).then(|| value["description"].as_str().unwrap_or_default().to_owned())
    })
}

pub(super) fn other_root_library_is_used_by_tasks_and_a_change_reparses(
    more_config: &str,
    env: &[(&str, &str)],
) {
    let standalone = Standalone::start_configured(
        &[
            ("uses.py", USES_SHARED),
            ("../shared/flags_lib.py", "FLAG = \"one\"\n# schedr\n"),
        ],
        None,
        &[],
        more_config,
        env,
    );
    standalone.wait("the DAG", || {
        description(&standalone, "uses_shared").as_deref() == Some("one")
    });
    // B174: the task finds the other root's module however it starts.
    let run = standalone.trigger("uses_shared");
    standalone.wait_for_state(&run, "success");
    // B173: a change in the other root alone reparses the DAG that imports it.
    let library = standalone.dir.path().join("dags/shared/flags_lib.py");
    std::fs::write(library, "FLAG = \"two\"\n# schedr\n").unwrap();
    standalone.wait("the new library in the DAG", || {
        description(&standalone, "uses_shared").as_deref() == Some("two")
    });
}

#[test]
fn a_library_in_another_root_is_used_and_reparses_spawned() {
    other_root_library_is_used_by_tasks_and_a_change_reparses("", &[]);
}

#[test]
fn a_library_in_another_root_is_used_and_reparses_forked() {
    other_root_library_is_used_by_tasks_and_a_change_reparses(
        &format!(
            "\n[interpreters.forked]\npath = \"{}\"\nfork_server = true\npreload = [\"wave\"]\n",
            python()
        ),
        &[("SCHEDR_CONFIG__DAGS__INTERPRETER", "forked")],
    );
}

pub(super) const POLLS: &str = r#"from datetime import timedelta
from pathlib import Path

from schedr import NOT_YET, Dag, NotYet, sensor, task

READY = "READY_FILE"
CODE = "old"

# Calls running past `every` fail the poke (D458): 100 ms failed the run under a loaded check (B238).
@sensor.poke(every=timedelta(seconds=1), max_wait=timedelta(seconds=60))
async def polls() -> str | NotYet:
    Path(READY + ".called").write_text("yes")
    return CODE if Path(READY).exists() else NOT_YET

@task
def after(seen: str) -> str:
    return seen

with Dag("moves"):
    after(polls().on(str))
"#;

pub(super) fn poke_on_changing_code(
    new_code: impl FnOnce(&str) -> String,
    log_says: &str,
) -> (Standalone, String) {
    let ready_dir = TempDir::new().unwrap();
    let ready = ready_dir.path().join("ready");
    // `ready.called` is `READY + ".called"`.
    let old = POLLS.replace("READY_FILE", ready.to_str().unwrap());
    let standalone = Standalone::start(&[("moves.py", &old)], None);
    standalone.wait("the DAG", || {
        standalone.dag_ids().contains(&"moves".to_owned())
    });
    let run = standalone.trigger("moves");
    // Its first call made: what it is told about new code it hears on its old code.
    standalone.wait("the poke to run", || {
        ready.with_extension("called").exists()
    });
    std::fs::write(standalone.root().join("moves.py"), new_code(&old)).unwrap();
    // Until the log says it, or the run ends without it: then the run says why (B238).
    let mut ended = Value::Null;
    standalone.wait("the move to be made or refused", || {
        let state = standalone.run(&run);
        if ["success", "failed", "cancelled"]
            .contains(&state["run"]["state"].as_str().unwrap_or(""))
        {
            ended = state;
            return true;
        }
        poke_log(&standalone, &run, "polls").contains(log_says)
    });
    assert!(
        ended.is_null(),
        "the run ended before {log_says:?}: {ended}"
    );
    std::fs::write(&ready, "").unwrap();
    standalone.wait_for_state(&run, "success");
    (standalone, run)
}

pub(super) fn poke_log(standalone: &Standalone, run: &str, task: &str) -> String {
    let (_, out, _) = standalone.cli(&["tasks", "logs", run, task]);
    out
}

#[test]
fn a_running_poke_moves_to_new_code_on_a_real_worker() {
    let (standalone, run) = poke_on_changing_code(
        |old| old.replace("CODE = \"old\"", "CODE = \"new\""),
        "moved to new code",
    );
    // The poke's value and its task after it ran on the new code: only it is recorded.
    let recorded = standalone.run(&run)["code_hashes"].clone();
    assert_eq!(recorded.as_array().unwrap().len(), 1, "{recorded}");
    let hash = recorded[0].as_str().unwrap();
    let folder = hash.replace(':', "-");
    let copies = standalone.dir.path().join("data/code");
    let found = walk_for(&copies, &folder).expect("the copy it names");
    assert!(
        std::fs::read_to_string(found.join("moves.py"))
            .unwrap()
            .contains("CODE = \"new\""),
        "{hash}"
    );
}

#[test]
fn a_poke_renamed_in_new_code_finishes_its_run_on_a_real_worker() {
    // The user's example: a run polling `polls` while new code calls it `renamed`.
    poke_on_changing_code(
        |old| old.replace("polls", "renamed"),
        "it stays on its code",
    );
}

pub(super) const BLOCKS: &str = r#"import time

from schedr import Dag, sensor

@sensor
async def blocks() -> int:
    time.sleep(600)
    return 1

with Dag("blocking"):
    blocks()
"#;

pub(super) fn run_blocks_with_kind(standalone: &Standalone, kind: &str) {
    let run = standalone.trigger("blocking");
    standalone.wait_for_state(&run, "failed");
    let attempts: Value = standalone
        .get(&format!("/api/v1/runs/{run}/tasks/blocks/attempts"))
        .unwrap();
    assert_eq!(attempts["attempts"][0]["error_kind"], kind, "{attempts}");
    assert_eq!(
        attempts["attempts"].as_array().unwrap().len(),
        1,
        "{attempts}"
    );
}

#[test]
fn a_wait_step_that_keeps_blocking_is_switched_off_until_new_code_or_by_hand() {
    keeps_blocking(None);
}

#[test]
fn a_wait_step_that_keeps_blocking_is_switched_off_on_postgres() {
    keeps_blocking(Some(&postgres_database()));
}

pub(super) fn keeps_blocking(url: Option<&str>) {
    let config = "[watchers]\nblock_limit = \"1s\"\nswitch_off_after = 2\n";
    let standalone = Standalone::start_configured(&[("blocks.py", BLOCKS)], url, &[], config, &[]);
    standalone.wait("the DAG", || {
        standalone.dag_ids().contains(&"blocking".to_owned())
    });
    run_blocks_with_kind(&standalone, "blocked_event_loop");
    run_blocks_with_kind(&standalone, "blocked_event_loop");
    run_blocks_with_kind(&standalone, "switched_off");
    let off = standalone.cli_json(&["sensors", "switched-off"]);
    assert_eq!(off["sensors"][0]["sensor"], "blocks", "{off}");
    for (dag, sensor) in [("blocking", "nothing"), ("nothing", "blocks")] {
        let (code, _, err) = standalone.cli(&["sensors", "switch-on", dag, sensor]);
        assert_ne!(code, 0, "{dag} {sensor}");
        assert!(err.contains("no "), "{err}");
    }
    // By hand: the full count again.
    let (code, out, err) = standalone.cli(&["sensors", "switch-on", "blocking", "blocks"]);
    assert_eq!(code, 0, "{out}{err}");
    assert!(out.contains("switched on"), "{out}");
    let off = standalone.cli_json(&["sensors", "switched-off"]);
    assert_eq!(off["sensors"], json!([]), "{off}");
    run_blocks_with_kind(&standalone, "blocked_event_loop");
    run_blocks_with_kind(&standalone, "blocked_event_loop");
    run_blocks_with_kind(&standalone, "switched_off");
    // New code: one chance.
    std::fs::write(
        standalone.root().join("blocks.py"),
        format!("{BLOCKS}\n# new code\n"),
    )
    .unwrap();
    standalone.wait("it to be on again on new code", || {
        let run = standalone.trigger("blocking");
        standalone.wait_for_state(&run, "failed");
        let attempts: Value = standalone
            .get(&format!("/api/v1/runs/{run}/tasks/blocks/attempts"))
            .unwrap();
        attempts["attempts"][0]["error_kind"] == "blocked_event_loop"
    });
    run_blocks_with_kind(&standalone, "switched_off");
}

#[test]
fn a_drain_moves_a_poke_using_no_retry_and_it_keeps_its_deadline() {
    let ready_dir = TempDir::new().unwrap();
    let ready = ready_dir.path().join("ready");
    let source = POLLS.replace("READY_FILE", ready.to_str().unwrap());
    let standalone = Standalone::start(&[("moves.py", &source)], None);
    standalone.wait("the DAG", || {
        standalone.dag_ids().contains(&"moves".to_owned())
    });
    let run = standalone.trigger("moves");
    standalone.wait("the poke to run", || {
        ready.with_extension("called").exists()
    });
    let workers = standalone.cli_json(&["workers", "list"]);
    let worker = workers["workers"][0]["worker_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (code, out, err) = standalone.cli(&["workers", "drain", &worker]);
    assert_eq!(code, 0, "{out}{err}");
    let attempts = |standalone: &Standalone| -> Value {
        standalone
            .get(&format!("/api/v1/runs/{run}/tasks/polls/attempts"))
            .unwrap()
    };
    standalone.wait("the poke to be interrupted", || {
        attempts(&standalone)["attempts"][0]["status"] == "interrupted"
    });
    let (code, out, err) = standalone.cli(&["workers", "resume", &worker]);
    assert_eq!(code, 0, "{out}{err}");
    standalone.wait("it to run again", || {
        attempts(&standalone)["attempts"].as_array().unwrap().len() == 2
    });
    std::fs::write(&ready, "").unwrap();
    standalone.wait_for_state(&run, "success");
}
