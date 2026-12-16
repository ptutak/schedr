//! DAG files and script jobs found, parsed and scheduled.

use pretty_assertions::assert_eq;

use super::*;

#[test]
fn files_added_changed_and_removed_update_the_dag_list() {
    let dag = |id: &str| format!("from schedr import Dag\nwith Dag('{id}'):\n    pass\n");
    let standalone = Standalone::start(&[("a.py", &dag("a"))], None);
    let root = standalone.root();
    standalone.wait("DAG `a`", || standalone.dag_ids() == ["a"]);
    std::fs::write(root.join("b.py"), dag("b")).unwrap();
    standalone.wait("DAG `b` added", || standalone.dag_ids() == ["a", "b"]);
    std::fs::write(root.join("a.py"), dag("a2")).unwrap();
    standalone.wait("`a` renamed to `a2`", || {
        standalone.dag_ids() == ["a2", "b"]
    });
    std::fs::remove_file(root.join("b.py")).unwrap();
    standalone.wait("`b` removed", || standalone.dag_ids() == ["a2"]);
    std::fs::write(root.join("a.py"), "# schedr\nthis is not python").unwrap();
    std::fs::write(root.join("c.py"), dag("c")).unwrap();
    standalone.wait("`c` added", || {
        standalone.dag_ids().contains(&"c".to_owned())
    });
    assert_eq!(
        standalone.dag_ids(),
        ["a2", "c"],
        "a broken file keeps its DAGs"
    );
    std::fs::write(root.join("d.py"), dag("c")).unwrap();
    standalone.wait("`c` in conflict", || {
        standalone
            .dags()
            .iter()
            .any(|(id, d)| id == "c" && d["conflict"].as_array().is_some_and(|p| p.len() == 2))
    });
    let (_, out, _) = standalone.cli(&["dags", "list"]);
    assert!(out.contains("CONFLICT: 2 places"), "{out}");
}

/// M4.9a: a scheduled job in a script root's `schedr.toml` is found as a one-task DAG, paused
/// when new, listed and reachable by its encoded ID; an unknown key is an import error naming
/// it.
#[test]
fn a_scheduled_script_job_is_found_paused_and_listed_and_a_bad_key_is_an_import_error() {
    let scripts = TempDir::new().unwrap();
    let root = scripts.path().join("jobs");
    std::fs::create_dir_all(root.join("team")).unwrap();
    std::fs::write(root.join("team/report.py"), "print('report')\n").unwrap();
    let job = "[jobs.daily]\nscript = \"report.py\"\ninterpreter = \"python\"\n\
               schedule = \"0 3 * * *\"\n";
    std::fs::write(root.join("team/schedr.toml"), job).unwrap();
    let standalone = Standalone::start_configured(
        &[],
        None,
        &[],
        "",
        &[("SCHEDR_SCRIPT_PATH", root.to_str().unwrap())],
    );
    let id = "jobs:team/schedr.toml#daily";
    standalone.wait("the script job", || standalone.dag_ids() == [id]);
    let (_, dag) = &standalone.dags()[0];
    assert_eq!(dag["trigger_state"], "paused");
    assert_eq!(dag["location"]["root"], "jobs");
    assert_eq!(dag["location"]["path"], "team/schedr.toml");
    let shown = standalone
        .get("/api/v1/dags/jobs%3Ateam%2Fschedr.toml%23daily")
        .expect("the job by its encoded ID");
    assert_eq!(shown["dag_id"], id, "{shown}");

    std::fs::write(
        root.join("team/schedr.toml"),
        format!("{job}colour = \"blue\"\n"),
    )
    .unwrap();
    let mut errors = Value::Null;
    standalone.wait("the import error", || {
        errors = standalone.get("/api/v1/import-errors").unwrap_or_default();
        errors["errors"]
            .as_array()
            .is_some_and(|list| !list.is_empty())
    });
    let error = &errors["errors"][0];
    assert_eq!(error["root"], "jobs");
    assert_eq!(error["path"], "team/schedr.toml");
    assert!(
        error.to_string().contains("colour"),
        "names the key: {error}"
    );
}

pub(super) const SCRIPT_DAG: &str = r#"
from schedr import Dag, ScriptOperator, dag_ctx

with Dag("uses_script"):
    ScriptOperator(
        "clean",
        "jobs:team/schedr.toml#daily",
        args=["--run", dag_ctx.run.id],
        env={"MODE": "from-dag"},
    )
"#;

#[test]
fn a_script_runs_as_its_own_job_and_from_a_dag_with_its_library() {
    let scripts = TempDir::new().unwrap();
    let root = scripts.path().join("jobs");
    std::fs::create_dir_all(root.join("team")).unwrap();
    // A library at the script root, found through PYTHONPATH (its copy).
    std::fs::write(root.join("shared.py"), "GREETING = 'hello'\n").unwrap();
    std::fs::write(
        root.join("team/report.py"),
        "import os, sys\nimport shared\n\
         print(shared.GREETING, os.environ['MODE'], os.environ['LEVEL'], *sys.argv[1:])\n",
    )
    .unwrap();
    std::fs::write(
        root.join("team/schedr.toml"),
        "[jobs.daily]\nscript = \"report.py\"\ninterpreter = \"python\"\n\
         schedule = \"0 3 * * *\"\nargs = [\"--declared\"]\n\
         env = { MODE = \"declared\", LEVEL = \"info\" }\n",
    )
    .unwrap();
    let standalone = Standalone::start_configured(
        &[("uses.py", SCRIPT_DAG)],
        None,
        &[],
        "",
        &[("SCHEDR_SCRIPT_PATH", root.to_str().unwrap())],
    );
    let job = "jobs:team/schedr.toml#daily";
    standalone.wait("the job and the DAG", || {
        standalone.dag_ids() == [job, "uses_script"]
    });
    let stdout = |run_id: &str, task: &str| {
        let output = standalone
            .get(&format!("/api/v1/runs/{run_id}/tasks/{task}/output"))
            .unwrap_or_default();
        output["value"]["stdout"]
            .as_str()
            .unwrap_or_default()
            .to_owned()
    };
    // The job on its own: everything as declared.
    let run_id = standalone.trigger(job);
    standalone.wait_for_state(&run_id, "success");
    assert_eq!(stdout(&run_id, "daily"), "hello declared info --declared\n");
    // From a DAG: args= replaces, env= merges (decision 302).
    let run_id = standalone.trigger("uses_script");
    standalone.wait_for_state(&run_id, "success");
    assert_eq!(
        stdout(&run_id, "clean"),
        format!("hello from-dag info --run {run_id}\n")
    );
}

pub(super) const SCRIPT_REST_DAG: &str = r#"
from dataclasses import dataclass
from schedr import Dag, EmptyOperator, Outcome, ScriptOperator, ScriptResource

class Check(Outcome):
    SUCCESS = 0
    NO_DATA = 3

@dataclass
class Info:
    cluster_id: str

with Dag("rest"):
    check = ScriptOperator("check", "jobs:team/schedr.toml#check", outcomes=Check)
    routed = EmptyOperator("routed")
    check.on(Check.NO_DATA) >> routed
    plain = ScriptOperator("plain", "jobs:team/schedr.toml#check", cleanup_retries=0)
    cluster = ScriptResource("cluster", "jobs:team/schedr.toml#make", value=Info)
    cluster.cleanup_script("jobs:team/schedr.toml#drop", args=[t"{cluster.cluster_id}"])
    ScriptOperator("load", "jobs:team/schedr.toml#noop", uses=[cluster])
"#;

/// M4.9c: params, outcomes and a cleanup on a job and from a DAG; a script as a resource.
#[test]
fn a_script_has_params_outcomes_a_cleanup_and_can_be_a_resource() {
    let scripts = TempDir::new().unwrap();
    let root = scripts.path().join("jobs");
    std::fs::create_dir_all(root.join("team")).unwrap();
    let marks = scripts.path().join("marks");
    let write =
        |name: &str, body: &str| std::fs::write(root.join("team").join(name), body).unwrap();
    write(
        "work.py",
        "import sys\nfrom schedr.script import dag_ctx\n\
         print(dag_ctx.params.region, dag_ctx.params.limit)\nsys.exit(3)\n",
    );
    write(
        "mark.py",
        "import sys\nwith open(sys.argv[1], 'a') as f:\n    print(*sys.argv[2:], file=f)\n",
    );
    write("exit3.py", "import sys\nsys.exit(3)\n");
    write("noop.py", "");
    write(
        "make.py",
        "import os, subprocess, sys\n\
         fd = int(os.environ['SCHEDR_CTX_FD'])\n\
         subprocess.run([sys.argv[1], 'task-ctx', 'resource', 'set', 'cluster_id=c-8'],\n\
         check=True, pass_fds=[fd])\n",
    );
    let marks_path = marks.to_str().unwrap();
    let schedr = env!("CARGO_BIN_EXE_schedr");
    write(
        "schedr.toml",
        &format!(
            "[jobs.daily]\nscript = \"work.py\"\ninterpreter = \"python\"\n\
             schedule = \"0 3 * * *\"\n\
             [jobs.daily.outcomes]\nSUCCESS = 0\nNO_DATA = 3\n\
             [jobs.daily.params]\nregion = \"eu\"\nlimit = 5\n\
             [jobs.daily.cleanup]\nscript = \"mark.py\"\ninterpreter = \"python\"\n\
             args = [\"{marks_path}\", \"daily-cleanup\"]\nretries = 0\n\
             [jobs.check]\nscript = \"exit3.py\"\ninterpreter = \"python\"\n\
             [jobs.check.outcomes]\nSUCCESS = 0\nNO_DATA = 3\n\
             [jobs.check.cleanup]\nscript = \"mark.py\"\ninterpreter = \"python\"\n\
             args = [\"{marks_path}\", \"check-cleanup\"]\n\
             [jobs.make]\nscript = \"make.py\"\ninterpreter = \"python\"\n\
             args = [\"{schedr}\"]\n\
             [jobs.drop]\nscript = \"mark.py\"\ninterpreter = \"python\"\n\
             args = [\"{marks_path}\", \"dropped\"]\n\
             [jobs.noop]\nscript = \"noop.py\"\ninterpreter = \"python\"\n"
        ),
    );
    // `cleanup_script`'s `args=` replaces the declared ones: the marks' path comes first.
    let dag = SCRIPT_REST_DAG.replace(
        "args=[t\"{cluster.cluster_id}\"]",
        &format!("args=[{marks_path:?}, \"dropped\", t\"{{cluster.cluster_id}}\"]"),
    );
    let standalone = Standalone::start_configured(
        &[("rest.py", &dag)],
        None,
        &[],
        "",
        &[("SCHEDR_SCRIPT_PATH", root.to_str().unwrap())],
    );
    let job = "jobs:team/schedr.toml#daily";
    standalone.wait("the job and the DAG", || {
        standalone.dag_ids() == [job, "rest"]
    });
    let stdout = |run_id: &str, task: &str| {
        let output = standalone
            .get(&format!("/api/v1/runs/{run_id}/tasks/{task}/output"))
            .unwrap_or_default();
        output["value"]["stdout"]
            .as_str()
            .unwrap_or_default()
            .to_owned()
    };
    let marked = || std::fs::read_to_string(&marks).unwrap_or_default();

    // The job: its defaults, a declared exit code a success, and its cleanup.
    let run_id = standalone.trigger(job);
    standalone.wait_for_state(&run_id, "success");
    assert_eq!(stdout(&run_id, "daily"), "eu 5\n");
    standalone.wait("the job's cleanup", || marked().contains("daily-cleanup"));
    // A trigger's value, checked against the types the defaults gave.
    let command =
        standalone.cli_json(&["runs", "trigger", job, "-p", "region=us", "-p", "limit:=7"]);
    let run_id = command["result"]["run_id"].as_str().unwrap().to_owned();
    standalone.wait_for_state(&run_id, "success");
    assert_eq!(stdout(&run_id, "daily"), "us 7\n");
    let (code, _, err) = standalone.cli(&["runs", "trigger", job, "-p", "limit=many"]);
    assert_ne!(code, 0, "a string for an integer: {err}");

    // From a DAG: routed with the enum, the declared exit code a success without it too, each
    // with its cleanup; the script resource's value reaches its users' cleanup.
    let run_id = standalone.trigger("rest");
    let run = standalone.wait_for_state(&run_id, "success");
    let done = task_states(&run);
    for task in ["routed", "plain", "load"] {
        assert!(
            done.contains(&(task.to_owned(), "success".to_owned())),
            "{task}: {done:?}"
        );
    }
    let lines = marked();
    assert_eq!(lines.matches("check-cleanup").count(), 2, "{lines}");
    assert_eq!(lines.matches("dropped c-8").count(), 1, "{lines}");
    resources_have_their_own_endpoints(&standalone, &run_id, &run);
}

/// M4.9d (decision 305): a package with relative imports in a root, imported by a DAG.
#[test]
fn a_library_in_a_root_is_never_parsed_and_a_dag_file_must_mention_schedr() {
    let dag = r#"
from mylib.core import greeting
from schedr import Dag, task

@task
def hello() -> str:
    return greeting()

with Dag("uses_library"):
    hello()
"#;
    let standalone = Standalone::start(
        &[
            ("uses_library.py", dag),
            ("mylib/__init__.py", ""),
            ("mylib/util.py", "VALUE = 'hi'\n"),
            // Loaded by its path on its own, it would be an import error.
            (
                "mylib/core.py",
                "from .util import VALUE\n\ndef greeting():\n    return VALUE\n",
            ),
            // Run by a parse, it would be one too.
            ("not_a_dag.py", "raise ValueError('run by a parse')\n"),
            ("shim.py", "from schedr import Dag\n"),
            // Its text doesn't say `schedr`: skipped, whatever it would define.
            (
                "without_mention.py",
                "from shim import Dag\n\nwith Dag('never_found'):\n    pass\n",
            ),
            (
                "with_mention.py",
                "# schedr\nfrom shim import Dag\n\nwith Dag('found'):\n    pass\n",
            ),
        ],
        None,
    );
    standalone.wait("the DAGs", || {
        standalone.dag_ids() == ["found", "uses_library"]
    });
    let errors = standalone.get("/api/v1/import-errors").unwrap_or_default();
    assert_eq!(
        errors["errors"].as_array().map_or(0, Vec::len),
        0,
        "{errors}"
    );
    let run_id = standalone.trigger("uses_library");
    standalone.wait_for_state(&run_id, "success");
    let output = standalone
        .get(&format!("/api/v1/runs/{run_id}/tasks/hello/output"))
        .unwrap();
    assert_eq!(output["value"], "hi");
}

#[test]
fn an_unpaused_dag_gets_scheduled_runs_until_paused() {
    let dag = r#"
from datetime import timedelta
from schedr import Dag, Every, task

@task
def tick() -> None: ...

with Dag("ticker", trigger=Every(timedelta(seconds=1))):
    tick()
"#;
    let standalone = Standalone::start(&[("ticker.py", dag)], None);
    standalone.wait("DAG `ticker`", || standalone.dag_ids() == ["ticker"]);
    assert_eq!(
        standalone.runs("ticker"),
        Vec::<Value>::new(),
        "paused when new"
    );
    let (code, out, _) = standalone.cli(&["dags", "unpause", "ticker"]);
    assert_eq!((code, out.as_str()), (0, "unpaused ticker\n"));
    standalone.wait("two successful scheduled runs", || {
        standalone
            .runs("ticker")
            .iter()
            .filter(|r| r["kind"] == "scheduled" && r["state"] == "success")
            .count()
            >= 2
    });
    let (code, _, _) = standalone.cli(&["dags", "pause", "ticker"]);
    assert_eq!(code, 0);
    std::thread::sleep(Duration::from_millis(500));
    let before = standalone.runs("ticker").len();
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(
        standalone.runs("ticker").len(),
        before,
        "no runs while paused"
    );
}

pub(super) fn resources_have_their_own_endpoints(
    standalone: &Standalone,
    run_id: &str,
    run: &Value,
) {
    // Resources have their own endpoints (decision 340), as the run's detail shows them.
    let listed = standalone
        .get(&format!("/api/v1/runs/{run_id}/resources"))
        .unwrap();
    assert_eq!(listed["resources"], run["resources"], "{listed}");
    let name = listed["resources"][0]["setup"].as_str().unwrap();
    let one = standalone
        .get(&format!("/api/v1/runs/{run_id}/resources/{name}"))
        .unwrap();
    assert_eq!(one, listed["resources"][0]);
    assert!(
        standalone
            .get(&format!("/api/v1/runs/{run_id}/resources/nothing"))
            .is_none()
    );
    let (code, out, err) = standalone.cli(&["resources", "list", run_id]);
    assert_eq!(code, 0, "{out}{err}");
    assert!(out.contains(name), "{out}");
}
