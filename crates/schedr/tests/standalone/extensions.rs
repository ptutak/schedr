//! Extensions: plugins, their events, logs, metrics and services.

use pretty_assertions::assert_eq;

use super::*;

/// `task`'s first attempt of `run` once it has `statuses` statuses and a link: written off the
/// master's round (decision 521), they come a moment after the run's end.
pub(super) fn with_reports(
    standalone: &Standalone,
    run: &str,
    task: &str,
    statuses: usize,
) -> Value {
    let mut attempts = Value::Null;
    standalone.wait("its statuses and link", || {
        attempts = standalone
            .get(&format!("/api/v1/runs/{run}/tasks/{task}/attempts"))
            .unwrap();
        let attempt = &attempts["attempts"][0];
        attempt["statuses"].as_array().map(Vec::len) == Some(statuses)
            && attempt["links"].as_array().is_some_and(|l| !l.is_empty())
    });
    attempts["attempts"][0].clone()
}

/// The dummy extension's plugin (examples/extensions/dummy), run by the test's Python.
pub(super) fn dummy_plugin() -> String {
    let plugin = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/extensions/dummy/schedr-ext-dummy")
        .canonicalize()
        .unwrap();
    format!(
        "\n[extensions.dummy]\ncommand = [\"{}\", \"{}\"]\nversions = [\"1.0\"]\n",
        python(),
        plugin.display()
    )
}

/// M5.2i (decision 510): an extension task runs in its plugin, its lines in the attempt's log and
/// its output a downstream task's input; one asking for a version no worker offers is never
/// assigned (decision 527), no try counted, and ends unschedulable after the wait (decision 529:
/// here half a second; agy's review of M5.3d found this test waiting the default 10 minutes).
#[test]
fn an_extension_task_runs_in_its_plugin_and_one_no_worker_serves_is_unschedulable() {
    const DAG: &str = r#"
from schedr import Dag, ExtensionTask, task


@task
def rows(found: dict[str, int]) -> int:
    print(f"rows: {found['rows']}")
    return found["rows"]


with Dag("extended"):
    job = ExtensionTask(
        "job",
        name="dummy",
        version="1.0",
        payload=[
            {"log": "the dummy plugin runs"},
            {"status": ["pulling", 0.25]},
            {"link": ["Pod", "https://dash.example/pods/job-1"]},
            {"status": ["running", None]},
            {"return": {"rows": 3}},
        ],
        returns=dict[str, int],
    )
    rows(job.output)

with Dag("unserved"):
    ExtensionTask("job", name="dummy", version="9.9", payload={"return": 1})
"#;
    let standalone = Standalone::start_configured(
        &[("extended.py", DAG)],
        None,
        &[],
        &dummy_plugin(),
        &[("SCHEDR_HIDDEN__MASTER__UNOFFERED_WAIT", "500ms")],
    );
    standalone.wait("the DAGs to be found", || {
        let ids = standalone.dag_ids();
        ids.contains(&"extended".to_owned()) && ids.contains(&"unserved".to_owned())
    });
    let run = standalone.trigger("extended");
    let done = standalone.wait_for_state(&run, "success");
    assert_eq!(
        task_states(&done),
        [
            ("job".to_owned(), "success".to_owned()),
            ("rows".to_owned(), "success".to_owned())
        ]
    );
    let output = standalone
        .get(&format!("/api/v1/runs/{run}/tasks/job/output"))
        .unwrap();
    assert_eq!(output["value"], serde_json::json!({"rows": 3}), "{output}");
    // Decision 513: its statuses and links, with the attempt.
    let attempt = &with_reports(&standalone, &run, "job", 2);
    let phases: Vec<&str> = attempt["statuses"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["phase"].as_str().unwrap())
        .collect();
    assert_eq!(phases, ["pulling", "running"], "{attempt}");
    assert_eq!(attempt["statuses"][0]["progress"], 0.25, "{attempt}");
    assert_eq!(
        attempt["links"],
        serde_json::json!([{"label": "Pod", "url": "https://dash.example/pods/job-1"}])
    );
    let logs = logs(standalone.dir.path());
    assert!(logs.contains("the dummy plugin runs\n"), "{logs}");
    assert!(logs.contains("rows: 3\n"), "{logs}");
    let log = standalone.log();
    assert!(
        log.contains("no connected worker offers extension `dummy` 9.9"),
        "the master warns: {log}"
    );
    let run = standalone.trigger("unserved");
    standalone.wait("the unserved task to be unschedulable", || {
        task_states(&standalone.run(&run)) == [("job".to_owned(), "unschedulable".to_owned())]
    });
    let job = &standalone.run(&run)["tasks"][0];
    assert_eq!(job["try_number"], 0, "never assigned: no try: {job}");
}

/// M5.2i8 (decision 515, DN19, DN20): a plugin's declared event reaches a channel subscribed to
/// `EXTENSION_EVENT`, its extension, version and event in `details`; an undeclared one is
/// dropped, warned of once; both are on the extension's events panel.
#[test]
fn a_plugins_declared_event_is_told_and_an_undeclared_one_dropped_once() {
    const DAG: &str = r#"
from schedr import Dag, ExtensionTask, Notify

with Dag("extended", notify={"ops": [Notify.EXTENSION_EVENT]}):
    ExtensionTask(
        "job",
        name="dummy",
        version="1.0",
        payload=[
            {"notify": ["job_done", "the job is done", {"rows": 3}]},
            {"notify": ["made_up", None, None]},
            {"notify": ["made_up", None, None]},
            {"return": 1},
        ],
    )
"#;
    let (base, got) = webhook_receiver();
    let config = format!(
        "{}\n[notifications.channels.ops]\ntype = \"webhook\"\nurl = \"{base}/ops\"\n",
        dummy_plugin()
    );
    let standalone = Standalone::start_configured(
        &[("extended.py", DAG)],
        None,
        &[],
        &config,
        &[("SCHEDR_HIDDEN__MASTER__OUTBOX_POLL", "100ms")],
    );
    standalone.wait("the DAG", || standalone.dag_ids() == ["extended"]);
    let run = standalone.trigger("extended");
    standalone.wait_for_state(&run, "success");
    standalone.wait("the extension's event", || got.lock().unwrap().len() == 1);
    let (path, sent) = got.lock().unwrap()[0].clone();
    assert_eq!(path, "/ops");
    assert_eq!(sent["event"], "EXTENSION_EVENT", "{sent}");
    assert_eq!(sent["run"], run.as_str());
    assert_eq!(sent["task"], "job");
    assert_eq!(sent["text"], "the job is done");
    assert_eq!(sent["data"], json!({"rows": 3}));
    assert_eq!(
        sent["details"],
        json!({"extension": "dummy", "version": "1.0", "event": "job_done"})
    );
    let mut seen = Value::Null;
    standalone.wait("both on the events panel", || {
        seen = standalone
            .get("/api/v1/extensions/dummy")
            .unwrap_or_default();
        seen["events"].as_array().is_some_and(|e| e.len() >= 2)
    });
    let events: Vec<(String, String)> = seen["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| {
            (
                e["kind"].as_str().unwrap().to_owned(),
                e["message"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert!(
        events.contains(&(
            "notified".to_owned(),
            "job_done: the job is done".to_owned()
        )),
        "{events:?}"
    );
    let dropped: Vec<_> = events
        .iter()
        .filter(|(kind, _)| kind == "dropped")
        .collect();
    assert_eq!(dropped.len(), 1, "once: {events:?}");
    assert!(
        dropped[0]
            .1
            .contains("`made_up` isn't one its plugin declared"),
        "{events:?}"
    );
    let log = standalone.log();
    assert_eq!(log.matches("notification `made_up`").count(), 1, "{log}");
    // A few sender passes: nothing more.
    std::thread::sleep(Duration::from_millis(800));
    assert_eq!(got.lock().unwrap().len(), 1);
}

/// Decision 514: a Python task's `logging` is structured with no change to its code, as is
/// `schedr task-ctx log`; the Logs tab shows the lines with their level, and the log downloads
/// readable or as stored.
#[test]
fn a_tasks_logging_is_structured_shown_with_its_level_and_downloaded_both_ways() {
    const DAG: &str = r#"
import logging

from schedr import Dag, task

log = logging.getLogger("etl.load")


@task
def load() -> None:
    print("a plain line")
    log.info("loaded %d rows", 3, extra={"table": "sales"})
    log.debug("not at INFO")


@task
def big() -> None:
    log.info("big", extra={"blob": "x" * (2 << 20)})


with Dag("logged"):
    load()
    big()
"#;
    let standalone = Standalone::start(&[("logged.py", DAG)], None);
    standalone.wait("the DAG to be found", || {
        standalone.dag_ids().contains(&"logged".to_owned())
    });
    let run = standalone.trigger("logged");
    standalone.wait_for_state(&run, "success");
    let (_, log, _) = standalone.cli(&["tasks", "logs", &run, "load", "--try", "1"]);
    assert!(log.contains("a plain line\n"), "{log}");
    let structured = log
        .lines()
        .find_map(schedr_model::log_line::LogLine::parse)
        .unwrap_or_else(|| panic!("no structured line: {log}"));
    assert_eq!(structured.message, "loaded 3 rows");
    assert_eq!(structured.fields["table"], "sales");
    assert_eq!(structured.fields["logger"], "etl.load");
    assert!(!log.contains("not at INFO"), "{log}");
    let panel = standalone
        .page(&format!("/d/default/runs/{run}?task=load&tab=logs"))
        .unwrap();
    assert!(panel.contains("<span class=\"sl lv-info\">"), "{panel}");
    assert!(
        panel.contains("format=json"),
        "a JSON download is offered: {panel}"
    );
    let plain = standalone
        .page(&format!(
            "/d/default/runs/{run}/tasks/load/log.txt?try=1&format=plain"
        ))
        .unwrap();
    assert!(
        plain.contains("INFO     loaded 3 rows  logger=etl.load  table=sales"),
        "{plain}"
    );
    let json = standalone
        .page(&format!(
            "/d/default/runs/{run}/tasks/load/log.txt?try=1&format=json"
        ))
        .unwrap();
    assert_eq!(json, log, "as stored");
    // A line longer than the view's parts, whole both ways (Codex's review of M5.2i5: cut).
    let download = |format: &str| {
        standalone
            .page(&format!(
                "/d/default/runs/{run}/tasks/big/log.txt?try=1&format={format}"
            ))
            .unwrap()
    };
    let (json, plain) = (download("json"), download("plain"));
    let big = json
        .lines()
        .filter_map(schedr_model::log_line::LogLine::parse)
        .find(|line| line.message == "big")
        .expect("the big line");
    assert_eq!(big.fields["blob"].as_str().map(str::len), Some(2 << 20));
    let blob = "x".repeat(2 << 20);
    assert!(
        plain.contains(&format!("blob={blob}")),
        "the plain one whole too"
    );
}

/// Decision 514: with `[worker] log_format = "plain"`, a structured line is stored readable, and
/// `schedr task-ctx log` writes one from a command task.
#[test]
fn a_plain_log_format_stores_structured_lines_readable() {
    const DAG: &str = r#"
from schedr import CommandOperator, Dag

with Dag("plainly"):
    CommandOperator("say", [SCHEDR, "task-ctx", "log", "copied", "--level", "warning", "--field", "rows=3"])
"#;
    let dag = DAG.replace("SCHEDR", &format!("{BINARY:?}"));
    let standalone = Standalone::start_configured(
        &[("plainly.py", &dag)],
        None,
        &[],
        "",
        &[("SCHEDR_CONFIG__WORKER__LOG_FORMAT", "plain")],
    );
    standalone.wait("the DAG to be found", || {
        standalone.dag_ids().contains(&"plainly".to_owned())
    });
    let run = standalone.trigger("plainly");
    standalone.wait_for_state(&run, "success");
    let (_, log, err) = standalone.cli(&["tasks", "logs", &run, "say", "--try", "1"]);
    assert!(log.contains("WARNING  copied  rows=3"), "{log}{err}");
    assert!(!log.contains("schedr_log"), "stored readable: {log}");
}

/// Decision 513: a plugin's metrics, declared in its hello, are on the worker's `/metrics` and
/// reach the master: the Extensions API has its declarations, page and a minute's samples.
/// DN19: the dropped point an event of the extension, and the attempt's latest phase, both on
/// its view for its events panel.
pub(super) fn a_dropped_point_and_the_phase_are_on_its_page(standalone: &Standalone) {
    let mut seen = serde_json::Value::Null;
    standalone.wait("the dropped point's event", || {
        seen = standalone
            .get("/api/v1/extensions/dummy")
            .unwrap_or_default();
        seen["events"].as_array().is_some_and(|e| !e.is_empty())
    });
    let (events, attempts) = (&seen["events"], &seen["attempts"]);
    assert_eq!(events[0]["kind"], "dropped", "{events}");
    assert!(
        events[0]["message"]
            .as_str()
            .unwrap()
            .contains("metric `undeclared` isn't declared"),
        "{events}"
    );
    assert_eq!(attempts[0]["phase"], "measuring", "{attempts}");
    assert_eq!(attempts[0]["dag_id"], "measured", "{attempts}");
}

#[test]
fn a_plugins_declared_metrics_are_served_and_sampled() {
    const DAG: &str = r#"
from schedr import Dag, ExtensionTask

with Dag("measured"):
    ExtensionTask(
        "job",
        name="dummy",
        version="1.0",
        payload=[
            {"metric": ["steps", 1, {"step": "log"}]},
            {"metric": ["steps", 2, {"step": "log"}]},
            {"metric": ["sleep_seconds", 0.5, {}]},
            {"metric": ["undeclared", 1, {}]},
            {"status": ["measuring", 0.5]},
        ],
    )
"#;
    let standalone = Standalone::start_configured(
        &[("measured.py", DAG)],
        None,
        &[],
        &dummy_plugin(),
        &[("SCHEDR_HIDDEN__WORKER__EXTENSION_FIGURES_INTERVAL", "1s")],
    );
    standalone.wait("the DAG to be found", || {
        standalone.dag_ids().contains(&"measured".to_owned())
    });
    let run = standalone.trigger("measured");
    standalone.wait_for_state(&run, "success");
    let log = standalone.log();
    let ops = log
        .split("ops on http://")
        .nth(1)
        .and_then(|rest| rest.split([',', ' ', '\n']).next())
        .unwrap()
        .replacen("0.0.0.0:", "127.0.0.1:", 1);
    let metrics = || {
        let output = Command::new("curl")
            .args(["-s", &format!("http://{ops}/metrics")])
            .output()
            .unwrap();
        String::from_utf8_lossy(&output.stdout).into_owned()
    };
    let served = metrics();
    assert!(
        served.contains(
            "schedr_extension_dummy_steps_total{step=\"log\",extension_version=\"1.0\"} 3"
        ),
        "{served}"
    );
    assert!(
        served.contains("schedr_extension_dummy_sleep_seconds_count"),
        "{served}"
    );
    standalone.wait("the extension to be listed", || {
        standalone
            .get("/api/v1/extensions")
            .is_some_and(|list| list["extensions"][0]["name"] == "dummy")
    });
    let extension = standalone.get("/api/v1/extensions/dummy").unwrap();
    let panels: Vec<(&str, u64, &str)> = extension["panels"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| {
            (
                p["title"].as_str().unwrap(),
                p["row"].as_u64().unwrap(),
                p["cell"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        panels,
        [
            ("In flight", 1, "left"),
            ("Steps", 1, "center"),
            ("Jobs by outcome", 1, "right"),
            ("Sleeps", 2, "left"),
            ("Sleep quantiles", 2, "right"),
            ("Queue depth", 3, "left"),
            ("Queues now", 3, "right"),
            ("Events", 4, "full"),
            // No panel shows `bytes_read`: a row of its own below them, titled by its help.
            ("Bytes the made-up jobs read", 5, "full"),
        ],
        "{extension}"
    );
    assert!(
        log.contains("a metric point dropped: metric `undeclared` isn't declared"),
        "{log}"
    );
    a_dropped_point_and_the_phase_are_on_its_page(&standalone);
    the_first_figures_are_sampled(&standalone);
    one_workers_figures_are_its_own_and_kept_a_day(&standalone);
}

/// DN21: `?worker=` gives that worker's figures (the only one's: all of them), another's none,
/// and a range past a day is refused; the page shows the extension in a tab, the worker in a
/// sub-tab, and a worker's longer range as its last day.
pub(super) fn one_workers_figures_are_its_own_and_kept_a_day(standalone: &Standalone) {
    let extension = standalone.get("/api/v1/extensions/dummy").unwrap();
    let worker = extension["workers"][0]["worker_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let all = standalone
        .get("/api/v1/extensions/dummy/metrics?range=1h")
        .unwrap();
    let mine = standalone
        .get(&format!(
            "/api/v1/extensions/dummy/metrics?range=1h&worker={worker}"
        ))
        .unwrap();
    // Read twice, a minute's figures may have come between: the steps' series, one each (agy's
    // review of M5.2i5: none would pass too).
    assert!(
        mine["metrics"][0]["series"]
            .as_array()
            .is_some_and(|s| !s.is_empty()),
        "{mine}"
    );
    assert_eq!(
        mine["metrics"][0]["series"].as_array().map(Vec::len),
        all["metrics"][0]["series"].as_array().map(Vec::len),
        "{mine}\n{all}"
    );
    // Its events and attempts: its own, another's none (agy's review of M5.2i5: a worker's tab
    // showed every worker's attempts).
    let its = standalone
        .get(&format!("/api/v1/extensions/dummy?worker={worker}"))
        .unwrap();
    assert!(
        its["attempts"].as_array().is_some_and(|a| !a.is_empty()),
        "{its}"
    );
    let nobodys = standalone
        .get("/api/v1/extensions/dummy?worker=nobody")
        .unwrap();
    assert_eq!(
        (&nobodys["attempts"], &nobodys["events"]),
        (&serde_json::json!([]), &serde_json::json!([])),
        "{nobodys}"
    );
    assert_eq!(nobodys["workers"], its["workers"], "its workers all listed");
    let other = standalone
        .get("/api/v1/extensions/dummy/metrics?range=1h&worker=nobody")
        .unwrap();
    assert_eq!(
        other["metrics"][0]["series"],
        serde_json::json!([]),
        "{other}"
    );
    assert!(
        standalone
            .get(&format!(
                "/api/v1/extensions/dummy/metrics?range=7d&worker={worker}"
            ))
            .is_none(),
        "a worker's figures past a day are refused"
    );
    let page = standalone
        .page(&format!("/extensions/dummy?range=7d&worker={worker}"))
        .unwrap();
    assert!(page.contains("class=\"tab open\""), "{page}");
    assert!(page.contains(">All workers</a>"), "{page}");
    assert!(
        page.contains(&format!(
            "class=\"current\" aria-current=\"true\"><span class=\"mono\">{worker}</span>"
        )),
        "{page}"
    );
    assert!(
        !page.contains(">7d</a>"),
        "a worker's ranges stop at a day: {page}"
    );
    // The list goes to the first extension's tab.
    let output = Command::new("curl")
        .args([
            "-s",
            "-o",
            "/dev/null",
            "-w",
            "%{http_code} %{redirect_url}",
            &format!("{}/extensions", standalone.api),
        ])
        .output()
        .unwrap();
    let answer = String::from_utf8_lossy(&output.stdout);
    assert!(
        answer.starts_with("303 ") && answer.contains("/extensions/dummy"),
        "{answer}"
    );
}

/// A worker's first figures count whole (Codex's review of M5.2i5: they were a baseline, lost):
/// the three steps and the sleep reach the samples.
pub(super) fn the_first_figures_are_sampled(standalone: &Standalone) {
    let mut sampled = serde_json::Value::Null;
    standalone.wait("the steps sampled", || {
        sampled = standalone
            .get("/api/v1/extensions/dummy/metrics?range=1h")
            .unwrap_or_default();
        let grown: f64 = sampled["metrics"][0]["series"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|s| s["points"].as_array().cloned().unwrap_or_default())
            .filter_map(|p| p["value"].as_f64())
            .sum();
        grown >= 3.0
    });
    assert_eq!(sampled["metrics"][0]["name"], "steps", "{sampled}");
    assert_eq!(sampled["bucket_s"], 60, "{sampled}");
    let sleeps = &sampled["metrics"][1];
    assert_eq!(sleeps["name"], "sleep_seconds", "{sampled}");
    assert_eq!(
        sleeps["series"][0]["points"][0]["counts"]
            .as_array()
            .map(|c| c.iter().filter_map(serde_json::Value::as_u64).sum::<u64>()),
        Some(1),
        "{sampled}"
    );
}

/// DN19 and Codex's second review of M5.2i5: a plugin skipped at discovery (its `--describe`
/// fails) is known by its event: listed, its page found, the event on it.
#[test]
fn a_plugin_skipped_at_discovery_is_listed_and_its_event_shown() {
    use std::os::unix::fs::PermissionsExt as _;
    let plugins = tempfile::TempDir::new().unwrap();
    let broken = plugins.path().join("schedr-ext-broken");
    std::fs::write(&broken, "#!/bin/sh\nexit 3\n").unwrap();
    std::fs::set_permissions(&broken, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!(
        "{}:{}",
        plugins.path().display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let standalone = Standalone::start_configured(
        &[],
        None,
        &[],
        "",
        &[
            ("SCHEDR_CONFIG__EXTENSIONS__DISCOVER", "true"),
            ("PATH", &path),
        ],
    );
    standalone.wait("the skipped plugin listed", || {
        standalone
            .get("/api/v1/extensions")
            .is_some_and(|list| list["extensions"].to_string().contains("\"broken\""))
    });
    let extension = standalone.get("/api/v1/extensions/broken").unwrap();
    assert_eq!(extension["version"], "", "{extension}");
    assert_eq!(extension["events"][0]["kind"], "skipped", "{extension}");
    // agy's review of M5.2i5: its workers are its events' (none were listed), and the list stays
    // by name with it in it.
    assert_eq!(
        extension["workers"][0]["worker_id"], extension["events"][0]["worker_id"],
        "{extension}"
    );
    let names: Vec<String> = standalone.get("/api/v1/extensions").unwrap()["extensions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["name"].as_str().unwrap().to_owned())
        .collect();
    let mut sorted = names.clone();
    sorted.sort();
    assert_eq!(names, sorted);
    let metrics = standalone
        .get("/api/v1/extensions/broken/metrics?range=1h")
        .unwrap();
    assert_eq!(metrics["metrics"], serde_json::json!([]), "{metrics}");
    let page = standalone.page("/extensions/broken").unwrap();
    assert!(page.contains("What happened"), "{page}");
    assert!(page.contains("schedr-ext-broken"), "{page}");
}

/// M5.2i: a plugin is supervised as the Python runner is: one that hangs is stopped at the task's
/// timeout, and one that fails fails the attempt with its error.
#[test]
fn an_extension_plugin_that_hangs_is_timed_out_and_one_that_fails_fails() {
    const DAG: &str = r#"
from datetime import timedelta

from schedr import Dag, ExtensionTask

with Dag("hangs"):
    # Past the plugin's start under load: a SIGTERM before its handler exists ends it at once,
    # with nothing to say (`make check` once took over 2 s).
    ExtensionTask(
        "job", name="dummy", version="1.0", payload={"hang": True}, timeout=timedelta(seconds=10)
    )

with Dag("fails"):
    ExtensionTask("job", name="dummy", version="1.0", payload={"fail": "the cluster said no"})
"#;
    let standalone =
        Standalone::start_configured(&[("extended.py", DAG)], None, &[], &dummy_plugin(), &[]);
    standalone.wait("the DAGs to be found", || {
        let ids = standalone.dag_ids();
        ids.contains(&"hangs".to_owned()) && ids.contains(&"fails".to_owned())
    });
    let hangs = standalone.trigger("hangs");
    let fails = standalone.trigger("fails");
    let hung = standalone.wait_for_state(&hangs, "failed");
    let job = &hung["tasks"][0];
    assert_eq!(job["state"], "failed", "{job}");
    standalone.wait_for_state(&fails, "failed");
    let attempts = standalone
        .get(&format!("/api/v1/runs/{fails}/tasks/job/attempts"))
        .unwrap();
    let text = attempts.to_string();
    assert!(text.contains("the cluster said no"), "{text}");
    let hung_attempts = standalone
        .get(&format!("/api/v1/runs/{hangs}/tasks/job/attempts"))
        .unwrap()
        .to_string();
    assert!(
        hung_attempts.contains("timed_out") || hung_attempts.contains("timeout"),
        "{hung_attempts}"
    );
    // Decision 513: SIGTERM reached it as a cancellation, and it asked why: a timeout, with
    // the grace (`cancel_grace`, 30 s) left.
    let (_, log, err) = standalone.cli(&["tasks", "logs", &hangs, "job", "--try", "1"]);
    assert!(log.contains("stopped: timeout, "), "{log}{err}");
    // It was let finish within its grace: no SIGKILL, so the attempt ended at once.
    let stopped_left: u64 = log
        .split("stopped: timeout, ")
        .nth(1)
        .and_then(|rest| rest.split(' ').next())
        .and_then(|seconds| seconds.parse().ok())
        .unwrap_or(0);
    assert!(stopped_left > 10, "{log}");
}

/// M5.2i: an extension task's cleanup runs its plugin again after the attempt, whatever its end,
/// with the handles it registered, in order.
#[test]
fn an_extension_tasks_cleanup_runs_its_plugin_again_with_its_handles() {
    const DAG: &str = r#"
from schedr import Dag, ExtensionTask

with Dag("cleaned"):
    ExtensionTask(
        "job",
        name="dummy",
        version="1.0",
        payload=[{"handle": {"id": "job-1"}}, {"handle": {"id": "job-2"}}, {"fail": "midway"}],
        cleanup=True,
    )
"#;
    let standalone =
        Standalone::start_configured(&[("cleaned.py", DAG)], None, &[], &dummy_plugin(), &[]);
    standalone.wait("the DAG to be found", || {
        standalone.dag_ids().contains(&"cleaned".to_owned())
    });
    let run = standalone.trigger("cleaned");
    standalone.wait_for_state(&run, "failed");
    standalone.wait("the cleanup to have run", || {
        logs(standalone.dir.path()).contains("cleaning up job: {'id': 'job-2'}")
    });
    let logs = logs(standalone.dir.path());
    let first = logs.find("cleaning up job: {'id': 'job-1'}").expect(&logs);
    let second = logs.find("cleaning up job: {'id': 'job-2'}").expect(&logs);
    assert!(first < second, "in registration order: {logs}");
}

/// The Rust example plugin (crates/schedr-extension/examples/hello-plugin.rs), built into this
/// workspace's target (cargo builds a crate's examples only for its own tests).
pub(super) fn hello_plugin() -> String {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let status = Command::new(env!("CARGO"))
        .args([
            "build",
            "-q",
            "-p",
            "schedr-extension",
            "--example",
            "hello-plugin",
        ])
        .current_dir(&workspace)
        .status()
        .unwrap();
    assert!(status.success(), "the example plugin builds");
    let target = std::env::var_os("CARGO_TARGET_DIR")
        .map_or_else(|| workspace.join("target"), PathBuf::from);
    let plugin = target
        .join("debug/examples/hello-plugin")
        .canonicalize()
        .unwrap();
    format!(
        "\n[extensions.hello]\ncommand = [\"{}\"]\nversions = [\"1.0\"]\n",
        plugin.display()
    )
}

/// M5.2i: plugins in two languages in one DAG, the Python dummy and the Rust example, their
/// outputs read by one Python task.
#[test]
fn plugins_in_python_and_rust_run_side_by_side() {
    let dag = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/extensions/dummy_extension.py"),
    )
    .unwrap();
    let config = format!("{}{}", dummy_plugin(), hello_plugin());
    let standalone =
        Standalone::start_configured(&[("dummy_extension.py", &dag)], None, &[], &config, &[]);
    standalone.wait("the DAG to be found", || {
        standalone
            .dag_ids()
            .contains(&"extension_two_languages".to_owned())
    });
    let run = standalone.trigger("extension_two_languages");
    let done = standalone.wait_for_state(&run, "success");
    assert_eq!(task_states(&done).len(), 3, "{done}");
    let output = standalone
        .get(&format!("/api/v1/runs/{run}/tasks/together/output"))
        .unwrap();
    assert_eq!(output["value"], "hello, schedr: 3 rows", "{output}");
    let logs = logs(standalone.dir.path());
    assert!(
        logs.contains("hello, schedr\n"),
        "the Rust plugin's own line: {logs}"
    );
}

/// B275: a plugin announcing a message over the protocol's limit is cut off: its channel closed,
/// its write fails, and the attempt ends, even with no timeout.
#[test]
fn a_plugin_announcing_a_message_over_the_limit_is_cut_off() {
    const PLUGIN: &str = r#"
import json, os, socket, sys

sock = socket.socket(fileno=int(os.environ["SCHEDR_AGENT_FD"]))

def send(message):
    data = json.dumps(message).encode()
    sock.sendall(len(data).to_bytes(4, "big") + data)

def receive():
    size = int.from_bytes(sock.recv(4, socket.MSG_WAITALL), "big")
    return json.loads(sock.recv(size, socket.MSG_WAITALL))

send({"type": "hello", "schedr_version": "0", "mode": "extension", "protocol": 1})
receive()
receive()
sock.sendall((64 * 1024 * 1024 + 1).to_bytes(4, "big"))
try:
    while True:
        sock.sendall(b"x" * 65536)
except OSError as error:
    print(f"cut off: {error}", flush=True)
    sys.exit(1)
"#;
    const DAG: &str = r#"
from schedr import Dag, ExtensionTask

with Dag("oversized"):
    ExtensionTask("job", name="loud", version="1.0", payload=None)
"#;
    let dir = TempDir::new().unwrap();
    let plugin = dir.path().join("loud.py");
    std::fs::write(&plugin, PLUGIN).unwrap();
    let config = format!(
        "\n[extensions.loud]\ncommand = [\"{}\", \"{}\"]\nversions = [\"1.0\"]\n",
        python(),
        plugin.display()
    );
    let standalone =
        Standalone::start_configured(&[("oversized.py", DAG)], None, &[], &config, &[]);
    standalone.wait("the DAG to be found", || {
        standalone.dag_ids().contains(&"oversized".to_owned())
    });
    let run = standalone.trigger("oversized");
    standalone.wait_for_state(&run, "failed");
    let logs = logs(standalone.dir.path());
    assert!(logs.contains("cut off:"), "{logs}");
}

/// M5.2i8: the backup script's declared event, through `task-ctx extension notify`, delivered
/// (agy's review: the page alone would pass on a notification never sent) and on its page.
pub(super) fn the_scripts_event_is_delivered_and_listed(
    standalone: &Standalone,
    got: &Received,
    run: &str,
) {
    standalone.wait("the script's event delivered", || {
        !got.lock().unwrap().is_empty()
    });
    let (_, sent) = got.lock().unwrap()[0].clone();
    assert_eq!(
        (
            sent["event"].clone(),
            sent["details"].clone(),
            sent["text"].clone()
        ),
        (
            json!("EXTENSION_EVENT"),
            json!({"extension": "backup", "version": "1.0", "event": "backup_done"}),
            json!(format!("snapshot snap-{run} taken"))
        ),
        "{sent}"
    );
    standalone.wait("the script's event", || {
        standalone
            .get("/api/v1/extensions/backup")
            .is_some_and(|page| {
                page["events"].as_array().is_some_and(|events| {
                    events.iter().any(|e| {
                        e["kind"] == "notified"
                            && e["message"] == format!("backup_done: snapshot snap-{run} taken")
                    })
                })
            })
    });
}

/// `dag`'s command reported its status and its link through the in-task CLI.
pub(super) fn a_command_reports_a_status_and_a_link(standalone: &Standalone, dag: &str) {
    let command = standalone.trigger(dag);
    standalone.wait_for_state(&command, "success");
    let attempt = &with_reports(standalone, &command, "report", 1);
    assert_eq!(
        attempt["statuses"][0]["phase"], "working",
        "{dag}: {attempt}"
    );
    assert_eq!(attempt["statuses"][0]["progress"], 0.5, "{dag}: {attempt}");
    assert_eq!(attempt["links"][0]["label"], "Docs", "{dag}: {attempt}");
}

/// The backup extension's DAGs and two command DAGs reporting through the in-task CLI.
pub(super) const SHELL_PLUGIN_DAGS: &str = r#"
from schedr import CommandOperator, Dag, ExtensionTask, Notify

for dag_id, payload in [("backups", {"source": "/data"}), ("slow_backups", {"slow": True}),
                        ("failing_backups", {"fail": True})]:
    # Told of its plugin's events (M5.2i8): `backups` only.
    told = {"ops": [Notify.EXTENSION_EVENT]} if dag_id == "backups" else {}
    with Dag(dag_id, notify=told):
        ExtensionTask("nightly", name="backup", version="1.0", payload=payload,
                      secrets=["backup/target"], cleanup=True)

with Dag("reporting_command"):
    CommandOperator("report", ["sh", "-c", "{bin} task-ctx status working --progress 0.5"
                               " && {bin} task-ctx link Docs https://docs.example/x"
                               " && ! {bin} task-ctx extension metric x 1 2>&1"])

# The same through the small program, by its name alone: the worker's folder is first on the
# task's PATH (decision 532).
with Dag("reporting_small"):
    CommandOperator("report", ["sh", "-c", "schedr-ctx status working --progress 0.5"
                               " && schedr-ctx link Docs https://docs.example/x"
                               " && ! schedr-ctx extension metric x 1 2>&1"])
"#;

/// M5.2i6 (decision 519): `schedr extension shell` runs a script as an extension's plugin: the
/// payload on its stdin, a declared secret, a handle and its cleanup, statuses, a link and a
/// metric point through `schedr task-ctx`, its output set; a failing exit fails the attempt, and
/// a cancel reaches the script, which asks why. A command task reports a status and a link too,
/// and is refused a metric.
#[test]
fn a_shell_script_is_an_extensions_plugin_through_task_ctx() {
    let (base, got) = webhook_receiver();
    let script = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/extensions/backup/backup.sh")
        .canonicalize()
        .unwrap();
    let config = format!(
        "\n[extensions.backup]\ncommand = [\"{BINARY}\", \"extension\", \"shell\", \"--\", \
         \"{}\"]\nversions = [\"1.0\"]\nmetrics = [{{name = \"files_copied\", kind = \
         \"counter\", help = \"Files copied\", labels = [{{name = \"kind\"}}]}}]\n\
         notifications = [{{name = \"backup_done\", help = \"A snapshot taken\"}}]\n\
         \n[notifications.channels.ops]\ntype = \"webhook\"\nurl = \"{base}/ops\"\n",
        script.display()
    );
    let dag = SHELL_PLUGIN_DAGS.replace("{bin}", BINARY);
    let standalone = Standalone::start_configured(
        &[("backups.py", dag.as_str())],
        None,
        &[],
        &config,
        &[("SCHEDR_HIDDEN__MASTER__OUTBOX_POLL", "100ms")],
    );
    let (code, out, err) =
        standalone.secrets(None, &["set", "backup/target", "token=s3cret-token-99"]);
    assert_eq!(code, 0, "{out}{err}");
    standalone.wait("the DAGs to be found", || standalone.dag_ids().len() == 5);

    let run = standalone.trigger("backups");
    standalone.wait_for_state(&run, "success");
    let output = standalone
        .get(&format!("/api/v1/runs/{run}/tasks/nightly/output"))
        .unwrap();
    assert_eq!(
        output["value"],
        serde_json::json!({"snapshot": format!("snap-{run}"), "files": 3}),
        "{output}"
    );
    let attempt = &with_reports(&standalone, &run, "nightly", 3);
    let phases: Vec<&str> = attempt["statuses"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["phase"].as_str().unwrap())
        .collect();
    assert_eq!(phases, ["preparing", "copying", "done"], "{attempt}");
    assert_eq!(
        attempt["links"][0]["url"],
        format!("https://backups.example/snapshots/snap-{run}"),
        "{attempt}"
    );
    standalone.wait("the cleanup to remove the snapshot", || {
        logs(standalone.dir.path()).contains(&format!("removing snapshot snap-{run}"))
    });
    let logs_now = logs(standalone.dir.path());
    assert!(
        logs_now.contains(r#"backing up {"source":"/data"}"#),
        "the payload on stdin: {logs_now}"
    );
    assert!(
        logs_now.contains("the target's token has 15 characters"),
        "{logs_now}"
    );
    assert!(!logs_now.contains("s3cret-token-99"), "{logs_now}");
    the_scripts_event_is_delivered_and_listed(&standalone, &got, &run);
    let log = standalone.log();
    let ops = log
        .split("ops on http://")
        .nth(1)
        .and_then(|rest| rest.split([',', ' ', '\n']).next())
        .unwrap()
        .replacen("0.0.0.0:", "127.0.0.1:", 1);
    let served = Command::new("curl")
        .args(["-s", &format!("http://{ops}/metrics")])
        .output()
        .unwrap();
    let served = String::from_utf8_lossy(&served.stdout);
    assert!(
        served.contains(
            "schedr_extension_backup_files_copied_total{kind=\"full\",extension_version=\"1.0\"} 3"
        ),
        "{served}"
    );

    a_shell_plugin_fails_and_stops_and_a_command_task_reports(&standalone);
}

/// A failing script fails the attempt; a cancel reaches it, and it asks why; a command task
/// reports a status and a link, and is refused a metric.
pub(super) fn a_shell_plugin_fails_and_stops_and_a_command_task_reports(standalone: &Standalone) {
    let failing = standalone.trigger("failing_backups");
    standalone.wait_for_state(&failing, "failed");
    let attempts = standalone
        .get(&format!("/api/v1/runs/{failing}/tasks/nightly/attempts"))
        .unwrap();
    assert_eq!(
        attempts["attempts"][0]["error_summary"]["message"], "the script exited with 3",
        "{attempts}"
    );

    let slow = standalone.trigger("slow_backups");
    standalone.wait("the slow backup to copy", || {
        standalone
            .get(&format!("/api/v1/runs/{slow}/tasks/nightly/attempts"))
            .is_some_and(|a| a.to_string().contains("\"copying\""))
    });
    let (code, _, err) = standalone.cli(&["runs", "cancel", &slow]);
    assert_eq!(code, 0, "{err}");
    standalone.wait_for_state(&slow, "cancelled");
    standalone.wait("the script to say why it stopped", || {
        logs(standalone.dir.path()).contains("stopped: cancel")
    });

    for dag in ["reporting_command", "reporting_small"] {
        a_command_reports_a_status_and_a_link(standalone, dag);
    }
    assert!(
        logs(standalone.dir.path()).contains("a metric is an extension's"),
        "the refusal printed"
    );
}

/// Decision 520: standalone's gRPC port is under mTLS made in memory: another process on the
/// machine, speaking plain gRPC or TLS with a certificate of its own, can't connect, while
/// standalone's own worker runs a DAG through it.
/// What it created (its data directory, its SQLite file) is its user's alone.
#[test]
fn another_process_cant_reach_standalones_grpc_port() {
    use std::io::{Read as _, Write as _};
    let standalone = Standalone::start(&[("chain.py", CHAIN)], None);
    let log = standalone.log();
    // Its API, signing no one in, is every local user's: said at start (Grok's review).
    assert!(
        log.contains("every user of this machine can reach it"),
        "{log}"
    );
    let master = log
        .split("master on ")
        .nth(1)
        .and_then(|rest| rest.split(',').next())
        .unwrap()
        .to_owned();
    // Plain HTTP/2: not answered as gRPC (a TLS alert, or the connection closed).
    let mut tcp = std::net::TcpStream::connect(&master).unwrap();
    tcp.set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .unwrap();
    tcp.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").unwrap();
    let mut answer = [0u8; 16];
    let read = tcp.read(&mut answer).unwrap_or(0);
    assert!(
        read == 0 || answer[0] == 0x15,
        "a plain client got {:?}",
        &answer[..read]
    );
    // TLS with a certificate standalone's CA didn't sign.
    let dir = TempDir::new().unwrap();
    let ca = schedr_tls::testing::TestCa::new("another CA");
    let other = schedr_tls::Tls::load(
        ca.write(dir.path(), "other", &["schedr-worker"]),
        &schedr_tls::RoleNames::new("schedr-worker", "schedr-ui", "schedr-postman"),
    )
    .unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let refused = runtime
        .block_on(schedr_tls::channel(
            &format!("https://{master}"),
            Some(&other),
        ))
        .unwrap_err();
    assert!(refused.contains("UnknownIssuer"), "{refused}");
    // The servers themselves ask for a client certificate (agy's review of M5.2i14): a client
    // trusting any server, presenting none, is refused by the gRPC port and the log endpoint.
    let master: std::net::SocketAddr = master.parse().unwrap();
    let grpc = runtime.block_on(schedr_tls::testing::without_a_certificate(
        master,
        b"h2",
        b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
    ));
    assert!(
        grpc.as_ref()
            .is_err_and(|e| e.contains("CertificateRequired")),
        "{grpc:?}"
    );
    standalone.wait("the worker's log endpoint", || {
        standalone
            .get("/api/v1/workers")
            .is_some_and(|w| w["workers"][0]["log_endpoint"].is_string())
    });
    let workers = standalone.get("/api/v1/workers").unwrap();
    let endpoint = workers["workers"][0]["log_endpoint"]
        .as_str()
        .unwrap()
        .to_owned();
    let logs: std::net::SocketAddr = endpoint.trim_start_matches("https://").parse().unwrap();
    let http = runtime.block_on(schedr_tls::testing::without_a_certificate(
        logs,
        b"http/1.1",
        b"GET / HTTP/1.1\r\nHost: x\r\n\r\n",
    ));
    assert!(
        http.as_ref()
            .is_err_and(|e| e.contains("CertificateRequired")),
        "{http:?}"
    );
    a_chain_runs_end_to_end(&standalone);
    // What it created is its user's alone.
    let mode = |path: &Path| {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    };
    let data = standalone.dir.path().join("data");
    assert_eq!(mode(&data), 0o700);
    assert_eq!(mode(&data.join("schedr.db")), 0o600);
    for side in ["schedr.db-wal", "schedr.db-shm"] {
        let file = data.join(side);
        if file.exists() {
            assert_eq!(mode(&file), 0o600, "{side}");
        }
    }
}

/// The dummy extension with its service (decision 518), `more` keys added to its table; its
/// restarts quick for the tests.
pub(super) fn dummy_with_service(more: &str) -> String {
    let plugin = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/extensions/dummy/schedr-ext-dummy")
        .canonicalize()
        .unwrap();
    format!(
        "{}service = [\"{}\", \"{}\", \"--service\"]\n{more}",
        dummy_plugin(),
        python(),
        plugin.display()
    )
}

pub(super) const QUICK_RESTARTS: [(&str, &str); 2] = [
    ("SCHEDR_HIDDEN__WORKER__SERVICE_BACKOFF_FIRST", "100ms"),
    ("SCHEDR_HIDDEN__WORKER__SERVICE_BACKOFF_MAX", "200ms"),
];

/// Waits for standalone's log to hold `text`.
pub(super) fn wait_log(standalone: &Standalone, text: &str) {
    standalone.wait(text, || standalone.log().contains(text));
}

/// M5.2i9 (decision 518): attempts at once share one service, its counter giving each its own
/// number; a crash fails its attempt and the retry lands once the service is ready again; on
/// SIGTERM it is stopped after the last attempt.
#[test]
fn attempts_share_a_service_and_one_crashing_it_is_retried_once_it_is_ready() {
    const DAG: &str = r#"
from datetime import timedelta

from schedr import Dag, ExtensionTask

with Dag("shared"):
    for name in ["a", "b", "c"]:
        ExtensionTask(name, name="dummy", version="1.0", payload=[{"service": ["count", None]}])

with Dag("crashing"):
    ExtensionTask(
        "job",
        name="dummy",
        version="1.0",
        payload=[{"service": ["crash_once", None]}],
        retries=2,
        retry_delay=timedelta(seconds=1),
    )
"#;
    let mut standalone = Standalone::start_configured(
        &[("service.py", DAG)],
        None,
        &[],
        &dummy_with_service(""),
        &QUICK_RESTARTS,
    );
    wait_log(&standalone, "the extension's service is ready");
    assert!(
        standalone.log().contains("service started with 0 secrets"),
        "{}",
        standalone.log()
    );
    standalone.wait("the DAGs", || standalone.dag_ids().len() == 2);
    let run = standalone.trigger("shared");
    standalone.wait_for_state(&run, "success");
    let mut counted: Vec<i64> = ["a", "b", "c"]
        .iter()
        .map(|task| {
            standalone
                .get(&format!("/api/v1/runs/{run}/tasks/{task}/output"))
                .unwrap()["value"]
                .as_i64()
                .unwrap()
        })
        .collect();
    counted.sort_unstable();
    assert_eq!(counted, [1, 2, 3], "one service, its counter shared");
    let run = standalone.trigger("crashing");
    let done = standalone.wait_for_state(&run, "success");
    assert_eq!(done["tasks"][0]["try_number"], 2, "{done}");
    let log = standalone.log();
    assert!(log.contains("the extension's service crashed"), "{log}");
    // SIGTERM: drained, its service stopped after the last attempt.
    let pid = standalone.child.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success()
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    while standalone.child.try_wait().unwrap().is_none() {
        assert!(
            Instant::now() < deadline,
            "standalone didn't stop\n{}",
            standalone.log()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        standalone.log().contains("service stopped by the worker"),
        "{}",
        standalone.log()
    );
}

/// M5.2i9 (decision 518, DN31): a service past its memory is killed and its attempt fails; past
/// `service_restarts`, the extension is turned off, and its tasks wait for it as for code.
#[test]
fn a_service_past_its_memory_is_killed_and_past_its_restarts_turned_off() {
    const DAG: &str = r#"
from schedr import Dag, ExtensionTask

with Dag("greedy"):
    ExtensionTask(
        "job", name="dummy", version="1.0", payload=[{"service": ["grow", 64]}], retries=0
    )

with Dag("crash"):
    ExtensionTask(
        "job", name="dummy", version="1.0", payload=[{"service": ["crash", None]}], retries=0
    )
"#;
    let standalone = Standalone::start_configured(
        &[("service.py", DAG)],
        None,
        &[],
        &dummy_with_service("service_memory = \"32MiB\"\nservice_restarts = 1\n"),
        &QUICK_RESTARTS,
    );
    wait_log(&standalone, "the extension's service is ready");
    standalone.wait("the DAGs", || standalone.dag_ids().len() == 2);
    let run = standalone.trigger("greedy");
    standalone.wait_for_state(&run, "failed");
    wait_log(&standalone, "past its service_memory of 32 MiB");
    // A second end within the settle: one more than its one restart, turned off.
    standalone.wait("the service ready again", || {
        standalone
            .log()
            .matches("the extension's service is ready")
            .count()
            >= 2
    });
    let run = standalone.trigger("crash");
    standalone.wait_for_state(&run, "failed");
    wait_log(
        &standalone,
        "the extension's service turned off on this worker",
    );
    // Its next task waits for it, no try used.
    let run = standalone.trigger("crash");
    standalone.wait("the task waiting for the service", || {
        let job = &standalone.run(&run)["tasks"][0];
        job["state"] == "queued" && job["try_number"] == 0
    });
}

/// M5.2i9 (DN32): a service whose loop is stuck leaves attempts' connections unanswered; each
/// such attempt fails at once, and `service_timeouts` of them in a row take it for hung.
#[test]
fn a_stuck_service_leaves_attempts_unanswered_and_is_taken_for_hung() {
    const DAG: &str = r#"
from schedr import Dag, ExtensionTask

with Dag("stuck"):
    ExtensionTask("staller", name="dummy", version="1.0", payload=[{"service": ["stall", 60]}])

with Dag("waiting"):
    ExtensionTask(
        "job", name="dummy", version="1.0", payload=[{"service": ["count", None]}], retries=0
    )
"#;
    let standalone = Standalone::start_configured(
        &[("service.py", DAG)],
        None,
        &[],
        &dummy_with_service("service_accept_timeout = \"1s\"\nservice_timeouts = 2\n"),
        &QUICK_RESTARTS,
    );
    wait_log(&standalone, "the extension's service is ready");
    standalone.wait("the DAGs", || standalone.dag_ids().len() == 2);
    standalone.trigger("stuck");
    // The staller's call is in once the service says so: its loop is blocked from here (agy's
    // review: a blind wait raced it under load).
    wait_log(&standalone, "service: stalling its loop");
    for _ in 0..2 {
        let run = standalone.trigger("waiting");
        standalone.wait_for_state(&run, "failed");
        let attempts = standalone
            .get(&format!("/api/v1/runs/{run}/tasks/job/attempts"))
            .unwrap();
        let message = attempts["attempts"][0]["error_summary"]["message"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        assert!(
            message.contains("didn't accept the attempt within its service_accept_timeout"),
            "{attempts}"
        );
    }
    wait_log(
        &standalone,
        "connections unanswered in a row: taken for hung",
    );
}

/// DN33: a maintenance drain is told to the worker's services, which keep running, and so is
/// the resume.
#[test]
fn a_maintenance_drain_and_resume_are_told_to_a_service() {
    let standalone = Standalone::start_configured(
        &[("chain.py", CHAIN)],
        None,
        &[],
        &dummy_with_service(""),
        &QUICK_RESTARTS,
    );
    wait_log(&standalone, "the extension's service is ready");
    let workers = standalone.get("/api/v1/workers").unwrap();
    let worker = workers["workers"][0]["worker_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (code, _, err) = standalone.cli(&["workers", "drain", &worker]);
    assert_eq!(code, 0, "{err}");
    wait_log(&standalone, "service told: drained");
    let (code, _, err) = standalone.cli(&["workers", "resume", &worker]);
    assert_eq!(code, 0, "{err}");
    wait_log(&standalone, "service told: resumed");
    assert_eq!(
        standalone
            .log()
            .matches("the extension's service is ready")
            .count(),
        1,
        "kept running"
    );
}

/// The counter extension (examples/extensions/counter): its plugin and its service, the
/// second offering methods to Python tasks (decision 536).
pub(super) fn counter_extension() -> String {
    let program = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/extensions/counter/schedr-ext-counter")
        .canonicalize()
        .unwrap();
    format!(
        "\n[extensions.counter]\ncommand = [\"{python}\", \"{program}\"]\n\
         service = [\"{python}\", \"{program}\", \"--service\"]\nversions = [\"1.0\"]\n",
        python = python(),
        program = program.display()
    )
}

/// M5.3j (decisions 536 to 538): a Python task and a sensor (from the watcher host) call the
/// extension's service through their worker, typed (the service found from their code, said in
/// the parse's log), sharing the service's state across runs, the service told when each caller
/// ends; the extension's typed plugin takes an upstream output as its argument, and its outcome
/// routes the task after it.
#[test]
fn a_python_task_calls_a_service_and_a_typed_plugin_takes_an_upstream_output() {
    const DAG: &str = r#"
from datetime import timedelta

from counter_api import Count, counter, tally

from schedr import NOT_YET, Dag, NotYet, sensor, task

with Dag("counted"):

    @task
    async def visit() -> int:
        return (await counter.add("visits")).value

    # A sensor calls it too, from the worker's watcher host: once a visit is counted.
    @sensor.poke(every=timedelta(milliseconds=100), max_wait=timedelta(seconds=30))
    async def visited() -> int | NotYet:
        counted = (await counter.read("visits")).value
        return counted if counted else NOT_YET

    @task
    def seen() -> list[int]:
        return [1, 2, 3]

    @task
    def told(count: Count) -> str:
        return f"{count.name}: {count.value}"

    visit() >> visited()
    told(tally(name="seen", seen=seen()).on(Count))
"#;
    let api = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../examples/extensions/counter/counter_api.py"),
    )
    .unwrap();
    let standalone = Standalone::start_configured(
        &[("counted.py", DAG), ("counter_api.py", &api)],
        None,
        &[],
        &counter_extension(),
        &QUICK_RESTARTS,
    );
    wait_log(&standalone, "the extension's service is ready");
    standalone.wait("the DAG", || standalone.dag_ids().len() == 1);
    let output = |run: &str, task: &str| {
        standalone
            .get(&format!("/api/v1/runs/{run}/tasks/{task}/output"))
            .unwrap()["value"]
            .clone()
    };
    let first = standalone.trigger("counted");
    standalone.wait_for_state(&first, "success");
    assert_eq!(output(&first, "visit"), 1);
    assert_eq!(output(&first, "visited"), 1, "a sensor's call");
    assert_eq!(output(&first, "told"), "seen: 3");
    let second = standalone.trigger("counted");
    standalone.wait_for_state(&second, "success");
    assert_eq!(output(&second, "visit"), 2, "one service, its state kept");
    // Each caller told its own kind, and its end (`on_closed`): the task's, the sensor's.
    for caller in ["task", "sensor"] {
        wait_log(&standalone, &format!("caller {caller} of "));
    }
    // Found from its code, said in its parse's log (decision 537).
    let parsed = logs(standalone.dir.path());
    assert!(
        parsed.contains("task `visit` of DAG `counted` calls the service of counter"),
        "{parsed}"
    );
}

/// The Rust counter service (crates/schedr-extension/examples/counter-service.rs), built into
/// this workspace's target, configured as the counter extension's service beside its Python
/// plugin.
pub(super) fn rust_counter_service() -> String {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let status = Command::new(env!("CARGO"))
        .args([
            "build",
            "-q",
            "-p",
            "schedr-extension",
            "--example",
            "counter-service",
        ])
        .current_dir(&workspace)
        .status()
        .unwrap();
    assert!(status.success(), "the example service builds");
    let target = std::env::var_os("CARGO_TARGET_DIR")
        .map_or_else(|| workspace.join("target"), PathBuf::from);
    let service = target
        .join("debug/examples/counter-service")
        .canonicalize()
        .unwrap();
    let program = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/extensions/counter/schedr-ext-counter")
        .canonicalize()
        .unwrap();
    format!(
        "\n[extensions.counter]\ncommand = [\"{}\", \"{}\"]\nservice = [\"{}\"]\n\
         versions = [\"1.0\"]\n",
        python(),
        program.display(),
        service.display()
    )
}

/// M5.3j (decision 539): a service in another language (Rust) is called through the same typed
/// shell as the Python one, by a Python task and by a trigger, in the stored JSON form; the
/// trigger's calls are its own caller's.
#[test]
fn a_task_and_a_trigger_call_a_rust_service_through_a_python_shell() {
    const DAG: &str = r#"
from datetime import timedelta

from counter_api import counter

from schedr import Dag, Event, dag_ctx, task, trigger


# The next event from `after`, not from the count: a call cut off at `every` after the service
# counted is simply made again (B306: under make check's load, a count-keyed t2 was lost).
@trigger.poke(every=timedelta(milliseconds=500))
async def ticks(after: str | None) -> list[Event[int]]:
    await counter.add("ticks")
    tick = 1 if after is None else int(after.removeprefix("t")) + 1
    return [Event(f"t{tick}", tick)] if tick <= 2 else []


@task
async def visit(key: str) -> int:
    return (await counter.add("visits", by=10)).value


with Dag("ticked", trigger=ticks()):
    visit(dag_ctx.event.key)
"#;
    let api = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../examples/extensions/counter/counter_api.py"),
    )
    .unwrap();
    let standalone = Standalone::start_configured(
        &[("ticked.py", DAG), ("counter_api.py", &api)],
        None,
        &[],
        &rust_counter_service(),
        &QUICK_RESTARTS,
    );
    wait_log(&standalone, "the extension's service is ready");
    standalone.wait("the DAG", || standalone.dag_ids().len() == 1);
    let (code, _, err) = standalone.cli(&["dags", "unpause", "ticked"]);
    assert_eq!(code, 0, "{err}");
    standalone.wait("a run for each of the trigger's events", || {
        standalone.runs("ticked").len() == 2
    });
    let mut values: Vec<i64> = Vec::new();
    for run in standalone.runs("ticked") {
        let id = run["run_id"].as_str().unwrap().to_owned();
        standalone.wait_for_state(&id, "success");
        values.push(
            standalone
                .get(&format!("/api/v1/runs/{id}/tasks/visit/output"))
                .unwrap()["value"]
                .as_i64()
                .unwrap(),
        );
    }
    values.sort_unstable();
    assert_eq!(values, [10, 20], "one service, by=10 each");
    wait_log(&standalone, "caller Some(Trigger) of ");
    wait_log(&standalone, "caller Some(Task) of ");
    // A task's connection closed with its attempt.
    wait_log(&standalone, " closed");
}
