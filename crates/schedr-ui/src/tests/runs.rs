//! The run pages: the merged runs list, a run with its graph, and a task's panel.

use pretty_assertions::assert_eq;
use schedr_model::RunId;

use super::*;
use crate::runs::OUTPUT_TAIL;

/// A run of `dag` triggered `seconds` after 01:00 on 2026-10-15.
fn run_at(id: &str, dag: &str, state: &str, seconds: u32) -> Value {
    json!({
        "run_id": id, "dag_id": dag, "kind": "scheduled", "state": state,
        "planned_for": "2026-10-15T01:00:00Z", "since": "2026-10-14T01:00:00Z",
        "triggered_at": format!("2026-10-15T01:{:02}:{:02}Z", seconds / 60, seconds % 60),
        "triggered_by": "scheduler", "started_at": null, "ended_at": null
    })
}

fn scripted(answers: &[(&str, u16, Value)]) -> Scripted {
    Scripted {
        answers: answers
            .iter()
            .map(|(path, status, body)| ((*path).to_owned(), (*status, body.clone())))
            .collect(),
        ..Scripted::default()
    }
}

#[tokio::test]
async fn the_runs_of_every_deployment_are_merged_newest_first() {
    let etl = scripted(&[(
        "/api/v1/runs?limit=51",
        200,
        json!({"runs": [run_at("e2", "sync", "running", 30), run_at("e1", "sync", "success", 10)]}),
    )]);
    let ml = scripted(&[(
        "/api/v1/runs?limit=51",
        200,
        json!({"runs": [run_at("m1", "train", "failed", 20)]}),
    )]);
    let app = ui(vec![deployment("etl", etl), deployment("ml", ml)]);
    let (status, html) = get(&app, "/runs", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        texts(&html, "table.runs tbody td:first-child a"),
        ["e2", "m1", "e1"]
    );
    assert_eq!(
        attrs(&html, "table.runs tbody td:first-child a", "href"),
        ["/d/etl/runs/e2", "/d/ml/runs/m1", "/d/etl/runs/e1"]
    );
    assert!(texts(&html, "table.runs th .th-filters > span").contains(&"Deployment".to_owned()));
    assert_eq!(
        texts(&html, "table.runs .state"),
        ["running", "failed", "success"]
    );
    // Fewer than a page from each: the buttons there, none of them a link.
    assert_eq!(attrs(&html, ".pager a", "href"), Vec::<String>::new());
}

/// M5.2j (decision 517, DN23): `< 1 2 [3] 4 5 ... >` from what each deployment says follows its
/// page, a page asked of each by its number, the filters kept in every link.
#[tokio::test]
async fn pages_are_numbered_from_what_the_deployments_say_follows() {
    let runs: Vec<Value> = (0..50)
        .map(|i| run_at(&format!("r{:02}", 99 - i), "sync", "success", 3000 - i))
        .collect();
    let ahead = |pages: u32, past: bool| json!({"more": pages > 0, "pages_ahead": pages, "more_past": past});
    let mut first = json!({ "runs": runs });
    first
        .as_object_mut()
        .unwrap()
        .extend(ahead(2, true).as_object().unwrap().clone());
    let mut third = json!({"runs": [run_at("r01", "sync", "success", 1)]});
    third
        .as_object_mut()
        .unwrap()
        .extend(ahead(0, false).as_object().unwrap().clone());
    let etl = scripted(&[
        ("/api/v1/runs?dag_contains=sync&limit=50", 200, first),
        ("/api/v1/runs?dag_contains=sync&limit=50&page=3", 200, third),
    ]);
    let app = ui(vec![deployment("etl", etl)]);
    let (_, html) = get(&app, "/runs?dag=sync&state=", &[]).await;
    assert_eq!(texts(&html, "table.runs tbody tr").len(), 50);
    assert_eq!(texts(&html, ".pager .page.current"), ["1"]);
    assert_eq!(
        attrs(&html, ".pager a", "href"),
        [
            "/runs?dag=sync&page=2",
            "/runs?dag=sync&page=3",
            "/runs?dag=sync&page=2"
        ],
        "2, 3, then Next"
    );
    assert_eq!(texts(&html, ".pager .more"), ["..."], "more past 3");
    let (status, html) = get(&app, "/runs?dag=sync&page=3", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(texts(&html, "table.runs tbody td:first-child a"), ["r01"]);
    assert_eq!(texts(&html, ".pager .page.current"), ["3"]);
    assert_eq!(
        attrs(&html, ".pager a[rel=prev]", "href"),
        ["/runs?dag=sync&page=2"]
    );
    assert!(
        attrs(&html, ".pager a[rel=next]", "href").is_empty(),
        "the last page"
    );
    assert_eq!(texts(&html, ".pager .more"), Vec::<String>::new());
    // The filter is kept and shown.
    assert_eq!(attrs(&html, "input[name=dag]", "value"), ["sync"]);
}

/// A cursor's moment in an address: `seconds` after 01:00 on 2026-10-15, escaped.
fn moment(seconds: u32) -> String {
    format!("2026-10-15T01%3A{:02}%3A{:02}Z", seconds / 60, seconds % 60)
}

/// 30 runs named `prefix` and their number, triggered every 2 s from `first` back: etl's from
/// 1000 and ml's from 999 alternate.
fn alternating(prefix: &str, first: u32) -> Vec<(String, u32)> {
    (0..30)
        .map(|i| (format!("{prefix}{i:02}"), first - 2 * i))
        .collect()
}

/// A deployment of `runs` answering the All view's reads the cursor test makes.
fn cursor_answers(runs: &[(String, u32)]) -> Scripted {
    let body = |keep: &dyn Fn(u32) -> bool| {
        let runs: Vec<Value> = runs
            .iter()
            .filter(|(_, at)| keep(*at))
            .map(|(id, at)| run_at(id, "sync", "success", *at))
            .collect();
        json!({ "runs": runs })
    };
    let next = format!(
        "/api/v1/runs?before={}&before_run=m24&limit=51",
        moment(951)
    );
    let previous = format!(
        "/api/v1/runs?limit=51&order=asc&after={}&after_run=e25",
        moment(950)
    );
    scripted(&[
        ("/api/v1/runs?limit=51", 200, body(&|_| true)),
        (&next, 200, body(&|at| at < 951)),
        (&previous, 200, body(&|at| at > 950)),
        ("/api/v1/runs?limit=51&order=asc", 200, body(&|_| true)),
    ])
}

fn run_ids(html: &str) -> Vec<String> {
    texts(html, "table.runs tbody td:first-child a")
}

fn cursor_link(html: &str, which: &str) -> Vec<String> {
    attrs(html, &format!(".pager a.{which}"), "href")
}

/// The user, 2026-11-24 (DN39): every deployment's runs from a cursor, Newest, Previous, Next
/// and Oldest, the 50 nearest of each deployment's page and one more merged: exact at any depth.
#[tokio::test]
async fn the_all_view_moves_by_cursor_through_every_deployments_runs() {
    let (etl, ml) = (alternating("e", 1000), alternating("m", 999));
    let app = ui(vec![
        deployment("etl", cursor_answers(&etl)),
        deployment("ml", cursor_answers(&ml)),
    ]);
    let (ids, nav) = (run_ids, cursor_link);
    // Newest: the 50 newest of both, e00 m00 e01 ... m24; no number anywhere.
    let (_, newest) = get(&app, "/runs", &[]).await;
    assert_eq!(ids(&newest).len(), 50);
    assert_eq!(
        (ids(&newest)[0].as_str(), ids(&newest)[49].as_str()),
        ("e00", "m24")
    );
    assert_eq!(texts(&newest, ".pager .page.current"), Vec::<String>::new());
    assert_eq!(nav(&newest, "newest"), Vec::<String>::new());
    assert_eq!(nav(&newest, "previous"), Vec::<String>::new());
    let next = nav(&newest, "next");
    assert_eq!(
        next,
        [format!("/runs?before={}&before_run=m24", moment(951))]
    );
    assert_eq!(nav(&newest, "oldest"), ["/runs?oldest=1"]);
    // Next: the ten left, the end; Previous from its first.
    let (_, older) = get(&app, &next[0], &[]).await;
    assert_eq!(
        ids(&older),
        [
            "e25", "m25", "e26", "m26", "e27", "m27", "e28", "m28", "e29", "m29"
        ]
    );
    assert_eq!(nav(&older, "next"), Vec::<String>::new());
    assert_eq!(nav(&older, "oldest"), Vec::<String>::new());
    assert_eq!(nav(&older, "newest"), ["/runs"]);
    let previous = nav(&older, "previous");
    assert_eq!(
        previous,
        [format!("/runs?after={}&after_run=e25", moment(950))]
    );
    // Previous: fifty newer, no more than a page: the newest page itself, by its own address
    // (so the live update reads the newest runs; agy's review).
    let (status, _) = get(&app, &previous[0], &[]).await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    // Oldest: the 50 oldest, shown newest first: e05 m05 ... m29.
    let (_, oldest) = get(&app, "/runs?oldest=1", &[]).await;
    assert_eq!(ids(&oldest).len(), 50);
    assert_eq!(
        (ids(&oldest)[0].as_str(), ids(&oldest)[49].as_str()),
        ("e05", "m29")
    );
    assert_eq!(nav(&oldest, "next"), Vec::<String>::new());
    assert_eq!(
        nav(&oldest, "previous"),
        [format!("/runs?after={}&after_run=e05", moment(990))]
    );
    assert_eq!(nav(&oldest, "newest"), ["/runs"]);
    // One deployment chosen: numbered, as before.
    let (_, one) = get(&app, "/runs?deployment=etl", &[]).await;
    assert_eq!(nav(&one, "newest"), Vec::<String>::new());
}

/// agy's review of the All view: a deployment down on Previous shows what the others have, no
/// jump to the newest, Newest still offered; an empty page away from the newest says so.
#[tokio::test]
async fn the_all_view_with_a_deployment_down_stays_where_it_is() {
    let down = Scripted {
        down: true,
        ..Scripted::default()
    };
    let half = ui(vec![
        deployment("etl", cursor_answers(&alternating("e", 1000))),
        deployment("ml", down),
    ]);
    let (ids, nav) = (run_ids, cursor_link);
    let previous = format!("/runs?after={}&after_run=e25", moment(950));
    let (status, html) = get(&half, &previous, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ids(&html).len(), 25, "etl's 25 newer");
    assert_eq!(nav(&html, "newest"), ["/runs"]);
    assert_eq!(texts(&html, ".banner.warning").len(), 1);
    // An empty page away from the newest says so.
    let (_, html) = get(
        &half,
        &format!("/runs?before={}&before_run=zz", moment(1)),
        &[],
    )
    .await;
    assert!(texts(&html, "table.runs td.empty")[0].contains("on this page"));
}

/// A webserver older than paging says nothing of what follows and refuses `page`: no Next is
/// made up for it, and a later page asked of it (an old link, another deployment's pages) says
/// so apart from a deployment that is down (agy's review of M5.2j).
#[tokio::test]
async fn an_older_webserver_lists_only_its_first_page_and_is_said_so() {
    let runs: Vec<Value> = (0..50)
        .map(|i| run_at(&format!("r{:02}", 99 - i), "sync", "success", 3000 - i))
        .collect();
    let refused = json!({"error": "Failed to deserialize query string: unknown field `page`"});
    let etl = scripted(&[
        ("/api/v1/runs?limit=50", 200, json!({ "runs": runs })),
        ("/api/v1/runs?limit=50&page=2", 400, refused),
    ]);
    let app = ui(vec![deployment("etl", etl)]);
    let (_, html) = get(&app, "/runs", &[]).await;
    assert_eq!(texts(&html, "table.runs tbody tr").len(), 50);
    assert_eq!(
        attrs(&html, ".pager a[rel=next]", "href"),
        Vec::<String>::new()
    );
    let (status, html) = get(&app, "/runs?page=2", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        texts(&html, ".banner.warning"),
        Vec::<String>::new(),
        "not down"
    );
    let banners = texts(&html, ".banner");
    assert!(banners[0].contains("missing from this page"), "{banners:?}");
}

#[tokio::test]
async fn filters_go_to_the_api_and_a_deployment_filter_asks_only_that_one() {
    let etl = scripted(&[
        (
            "/api/v1/runs?dag_contains=etl%3Aa%2Fb.py%23sync&state=failed&limit=50",
            200,
            json!({"runs": [run_at("e1", "etl:a/b.py#sync", "failed", 1)]}),
        ),
        (
            "/api/v1/runs?state=failed&limit=51",
            200,
            json!({"runs": []}),
        ),
    ]);
    let down = Scripted {
        down: true,
        ..Scripted::default()
    };
    let app = ui(vec![deployment("etl", etl), deployment("ml", down)]);
    let (status, html) = get(
        &app,
        "/runs?deployment=etl&dag=etl%3Aa%2Fb.py%23sync&state=failed",
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        texts(&html, ".banner"),
        Vec::<String>::new(),
        "ml wasn't asked"
    );
    assert_eq!(texts(&html, "table.runs tbody td:first-child a"), ["e1"]);
    // The filters in the table's header (the user, 2026-11-16): the radio chosen in each
    // dropdown, its name on the dropdown's button, the DAG in its field.
    assert_eq!(
        attrs(&html, "#run-state-menu input[checked]", "value"),
        ["failed"]
    );
    assert_eq!(texts(&html, "#run-state-menu summary"), ["failed"]);
    assert_eq!(
        attrs(&html, "#run-deployment-menu input[checked]", "value"),
        ["etl"]
    );
    assert_eq!(attrs(&html, "#run-dag", "value"), ["etl:a/b.py#sync"]);
    // What the page follows, on the part a swap replaces too: choosing another deployment in
    // the header swaps only that part (Codex's review of D500).
    let events = attrs(&html, "#live", "data-events");
    assert!(
        events[0].starts_with("/events?kinds=run&deployment=etl&"),
        "{events:?}"
    );
    assert_eq!(
        texts(&html, "#run-state-menu label"),
        ["any", "queued", "running", "success", "failed", "cancelled"]
    );
    // Every deployment asked: the one down is named, the others listed.
    let (status, html) = get(&app, "/runs?state=failed", &[]).await;
    assert_eq!(status, StatusCode::OK);
    let banners = texts(&html, ".banner.warning");
    assert_eq!(banners.len(), 1);
    // The page says its runs are missing, not just late.
    assert!(banners[0].contains("Its runs are missing"), "{banners:?}");
    // An old link's cursor (before 1.2's pages) is ignored: its first page.
    for bad in ["/runs?state=done", "/runs?page=x"] {
        let (status, _) = get(&app, bad, &[]).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
    }
}

fn task(id: &str, state: &str, outcome: Option<&str>, reason: Option<&str>) -> Value {
    json!({
        "task_id": id, "state": state, "outcome": outcome, "try_number": 2,
        "reason": reason, "updated_at": "2026-10-15T01:05:00Z"
    })
}

fn attempt(try_number: u32, status: Option<&str>) -> Value {
    json!({
        "attempt_id": format!("a{try_number}"), "try_number": try_number, "worker_id": "w1",
        "status": status, "exit_code": 1, "error_kind": "task_failed",
        "error_summary": {"exception": "ValueError", "message": "no rows",
                          "traceback": "Traceback (most recent call last):\n  <here>"},
        "assigned_at": "2026-10-15T01:01:00Z", "started_at": "2026-10-15T01:01:01Z",
        "ended_at": "2026-10-15T01:01:05Z", "duration_ms": 4_200,
        "peak_memory_bytes": 52_428_800, "start_method": "fork", "usage": null,
        "core_dumped": false
    })
}

fn log(from: u64, size: u64, content: &str) -> Value {
    json!({"attempt_id": "a2", "try_number": 2, "worker_id": "w1", "from": from,
           "next": size, "size": size, "running": false, "content": content})
}

/// A failed run `r2` of `sync`: extract -> load (data) -> report (order), load failed.
fn failed_run() -> Vec<(&'static str, u16, Value)> {
    vec![
        (
            "/api/v1/runs/r2",
            200,
            json!({
                "run": run_at("r2", "sync", "failed", 2),
                "tasks": [
                    task("extract", "success", Some("SUCCESS"), None),
                    task("load", "failed", None, None),
                    task("report", "upstream_failed", None, None),
                ],
                "code_hashes": ["sha256:a", "sha256:b"],
                // Masked by the webserver; masked again here, as if it hadn't been.
                "params": {"region": "us", "api_key": "abc", "limits": [1, 2],
                           "url": "postgres://u:pw@db/x"}
            }),
        ),
        (
            "/api/v1/runs/r2/dag",
            200,
            json!({
                "id": "sync",
                "tasks": [{"id": "extract"}, {"id": "load"}, {"id": "report"}],
                "edges": [
                    {"from": "extract", "to": "load", "kind": "data"},
                    {"from": "load", "to": "report", "kind": "order"}
                ]
            }),
        ),
        (
            "/api/v1/runs/r2/commands",
            200,
            json!({"commands": [{
                "command_id": "c1", "kind": "retry_task", "status": "rejected",
                "reason": "`load` isn't unschedulable", "result": null,
                "requested_by": "anna", "requested_at": "2026-10-15T01:06:00Z",
                "decided_at": "2026-10-15T01:06:01Z"
            }]}),
        ),
        (
            "/api/v1/runs/r2/tasks/load/attempts",
            200,
            json!({"attempts": [attempt(1, Some("failed")), attempt(2, Some("failed"))]}),
        ),
        (
            "/api/v1/runs/r2/tasks/report/attempts",
            200,
            json!({"attempts": []}),
        ),
        (
            "/api/v1/runs/r2/tasks/extract/output",
            200,
            json!({"outcome": "SUCCESS", "value": {"rows": 3}}),
        ),
        (
            "/api/v1/runs/r2/tasks/load/attempts/2/log?from=0&limit=4",
            200,
            log(0, 2_000_000, "star"),
        ),
        (
            // The last 1 MiB (2_000_000 - 1_048_576).
            "/api/v1/runs/r2/tasks/load/attempts/2/log?from=951424&limit=1048576",
            200,
            // The API starts a cut part at a line (after "cut line\n").
            log(951_433, 2_000_000, "\u{1b}[31mERROR\u{1b}[0m <boom>\n"),
        ),
    ]
}

#[tokio::test]
async fn a_run_shows_its_params_masked() {
    let app = ui(vec![deployment("etl", scripted(&failed_run()))]);
    let (status, html) = get(&app, "/d/etl/runs/r2", &[]).await;
    assert_eq!(status, StatusCode::OK);
    let params = html
        .split("<dt>Params</dt>")
        .nth(1)
        .and_then(|rest| rest.split("</dd>").next())
        .expect("a Params fact");
    for shown in [
        "region</span> = <span class=\"mono\">us",
        "api_key</span> = <span class=\"mono\">****",
        "limits</span> = <span class=\"mono\">[1,2]",
        "url</span> = <span class=\"mono\">postgres://u:****@db/x",
    ] {
        assert!(params.contains(shown), "{shown} in {params}");
    }
    assert!(!html.contains("abc") && !html.contains(":pw@"), "{html}");
}

#[tokio::test]
async fn a_run_shows_its_graph_tasks_and_commands() {
    let app = ui(vec![deployment("etl", scripted(&failed_run()))]);
    let (status, html) = get(&app, "/d/etl/runs/r2", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(texts(&html, "h1 .state"), ["failed"]);
    assert_eq!(texts(&html, ".summary"), ["failed: task load failed"]);
    // Two code versions: named.
    assert_eq!(texts(&html, ".banner.warning li"), ["sha256:a", "sha256:b"]);
    // The graph: a node per task, coloured by state, top to bottom; an edge per dependency.
    assert_eq!(
        attrs(&html, "svg.dag a.node", "data-task"),
        ["extract", "load", "report"]
    );
    assert_eq!(
        attrs(&html, "svg.dag rect.box", "class"),
        ["box success", "box failed", "box upstream_failed"]
    );
    let tops: Vec<f64> = attrs(&html, "svg.dag rect.box", "y")
        .iter()
        .map(|y| y.parse().unwrap())
        .collect();
    assert!(tops[0] < tops[1] && tops[1] < tops[2], "{tops:?}");
    assert_eq!(
        attrs(&html, "svg.dag path.edge", "class"),
        ["edge data", "edge order"]
    );
    // Clicking a task opens its panel beside the graph (htmx), or the page with it open.
    assert_eq!(
        attrs(&html, "svg.dag a.node", "hx-get"),
        [
            "/d/etl/runs/r2/tasks/extract",
            "/d/etl/runs/r2/tasks/load",
            "/d/etl/runs/r2/tasks/report"
        ]
    );
    assert_eq!(
        attrs(&html, "svg.dag a.node", "href")[1],
        "/d/etl/runs/r2?task=load"
    );
    assert_eq!(texts(&html, "#task-panel .empty").len(), 1);
    assert_eq!(
        texts(&html, "table.tasks .state"),
        ["success", "failed", "upstream_failed"]
    );
    assert_eq!(
        texts(&html, "table.commands tbody td"),
        [
            "2026-10-15 01:06 UTC",
            "anna",
            "retry_task",
            "rejected `load` isn't unschedulable"
        ]
    );
    assert_eq!(
        attrs(&html, "script[src]", "src"),
        [
            "/assets/htmx-2.0.11.min.js",
            "/assets/panzoom-4.6.2.min.js",
            "/assets/pan-zoom.js"
        ]
    );
    // Live: it follows its run, and reads its live parts again (without the panel) on a change.
    assert_eq!(events_followed(&html), "/events?deployment=etl&run=r2");
    assert_eq!(attrs(&html, "#live-head", "hx-get"), ["/d/etl/runs/r2"]);
    // Every change counts: a change during a read is read again after it.
    assert_eq!(
        attrs(&html, "#live-head", "hx-trigger"),
        ["live:change[!schedrDialogOpen()]"]
    );
    assert_eq!(attrs(&html, "#live-head", "hx-sync"), ["this:queue last"]);
    assert_eq!(
        attrs(&html, "#live-head", "hx-select-oob"),
        ["#live-graph,#live-tasks"]
    );
    assert_eq!(texts(&html, "#live-graph svg.dag a.node").len(), 3);
    assert_eq!(texts(&html, "#live-tasks table.tasks").len(), 1);
}

#[tokio::test]
async fn a_wait_step_pulses_at_work_and_a_timeout_looks_skipped() {
    let tasks = [
        task("working", "running", None, None),
        task("heard", "success", Some("TimedOut"), None),
        task("unheard", "success", Some("TimedOut"), None),
        task("broken", "failed", None, None),
        task("plain", "running", None, None),
        task("returned_it", "success", Some("TimedOut"), None),
        task("found", "success", Some("SUCCESS"), None),
        task("alert", "scheduled", None, None),
        task("parcel", "success", Some("Refused"), None),
        task("late_parcel", "success", Some("TimedOut"), None),
        task("event", "queued", None, None),
        task("review", "success", Some("Refused"), None),
    ];
    let sensor = |id: &str| json!({"id": id, "kind": "sensor"});
    let answers = scripted(&[
        (
            "/api/v1/runs/r1",
            200,
            json!({
                "run": run_at("r1", "sync", "running", 2),
                "tasks": tasks, "code_hashes": [],
            }),
        ),
        (
            "/api/v1/runs/r1/dag",
            200,
            json!({
                "id": "sync",
                "tasks": [
                    sensor("working"), sensor("heard"), sensor("unheard"), sensor("broken"), sensor("found"),
                    {"id": "plain", "kind": "python"}, {"id": "returned_it", "kind": "python"},
                    {"id": "alert", "kind": "python"},
                    {"id": "parcel", "kind": "parcel"}, {"id": "late_parcel", "kind": "parcel"},
                    {"id": "event", "kind": "wait_for_event"}, sensor("review"),
                ],
                "edges": [
                    {"from": "heard", "to": "alert", "kind": "order", "on": ["TimedOut"]},
                    {"from": "unheard", "to": "alert", "kind": "order", "on": ["SUCCESS"]},
                ],
            }),
        ),
    ]);
    let mut answers = answers;
    answers.answers.insert(
        "/api/v1/runs/r1/commands".to_owned(),
        (200, json!({"commands": []})),
    );
    let app = ui(vec![deployment("etl", answers)]);
    let (status, html) = get(&app, "/d/etl/runs/r1", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        attrs(&html, "table.tasks tbody .state", "class"),
        [
            "state running waiting",
            "state skipped waited-out",
            "state skipped waited-out",
            "state failed",
            "state running",
            "state success",
            "state success",
            "state scheduled",
            // Decision 557: a `Parcel` node refused or out of time, grey as a wait step.
            "state skipped waited-out",
            "state skipped waited-out",
            "state running waiting",
            // A sensor's own outcome of that name, an ordinary end.
            "state success",
        ]
    );
    assert_eq!(
        attrs(&html, "svg.dag rect.box.waiting", "class"),
        ["box running waiting", "box running waiting"]
    );
    // Whether a task takes the timeout or not: not taking it is the author's to choose.
    assert_eq!(
        attrs(&html, "svg.dag rect.box.waited-out", "class").len(),
        4
    );
    assert!(
        texts(&html, "table.tasks tbody .state").contains(&"success · TimedOut".to_owned()),
        "it says what happened, whatever it looks like"
    );
}

#[tokio::test]
async fn a_tasks_panel_shows_its_attempts_with_their_errors() {
    let app = ui(vec![deployment("etl", scripted(&failed_run()))]);
    // As htmx asks for it: the fragment alone.
    let (status, html) = get(&app, "/d/etl/runs/r2/tasks/load", &[("hx-request", "true")]).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!html.contains("<html"), "a fragment, not a page");
    assert_eq!(texts(&html, ".panel-head h2"), ["load"]);
    assert_eq!(attrs(&html, ".panel-head", "data-task"), ["load"]);
    // Read again on a change, unless something else is loading into the panel; a click on a
    // tab replaces a refresh in flight (it would swap the tab it was for).
    assert_eq!(attrs(&html, ".panel-live", "hx-sync"), ["#task-panel:drop"]);
    assert_eq!(
        attrs(&html, ".panel-live", "hx-trigger"),
        ["live:change[!schedrDialogOpen()]"]
    );
    let tab_syncs = attrs(&html, ".tabs a.tab", "hx-sync");
    assert_eq!(tab_syncs, ["#task-panel:replace"; 5]);
    assert_eq!(attrs(&html, ".tabs .tab.open", "data-tab"), ["attempts"]);
    assert_eq!(
        texts(&html, "table.attempts tbody td:first-child"),
        ["1", "", "2", ""]
    );
    assert_eq!(
        texts(&html, ".error"),
        [
            "task_failed · ValueError: no rows",
            "task_failed · ValueError: no rows"
        ]
    );
    assert!(texts(&html, "table.attempts td").contains(&"4.2 s".to_owned()));
    assert!(texts(&html, "table.attempts td").contains(&"50.0 MiB".to_owned()));
    // As a browser asks for it: the run page with the panel open.
    let (status, page) = get(&app, "/d/etl/runs/r2/tasks/load?tab=logs", &[]).await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    assert_eq!(page, "");
    let (status, page) = get(&app, "/d/etl/runs/r2?task=load", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(texts(&page, "#task-panel .panel-head h2"), ["load"]);
    assert_eq!(
        attrs(&page, "svg.dag a.node.selected", "data-task"),
        ["load"]
    );
    let (status, _) = get(&app, "/d/etl/runs/r2?task=ghost", &[]).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    // A malformed query, asked for by htmx: a fragment too.
    let (status, html) = get(
        &app,
        "/d/etl/runs/r2/tasks/load?try=nope",
        &[("hx-request", "true")],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(!html.contains("<html"), "a fragment, not a page");
    assert_eq!(texts(&html, ".banner.warning strong"), ["Bad request"]);
    // Asked for by htmx, a panel that can't be shown says why inside the panel.
    let (status, html) = get(
        &app,
        "/d/etl/runs/r2/tasks/ghost",
        &[("hx-request", "true")],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(!html.contains("<html"), "a fragment, not a page");
    assert_eq!(
        texts(&html, ".banner.warning"),
        ["Not found: There is no task `ghost` in run `r2`."]
    );
}

#[tokio::test]
async fn the_output_tab_says_an_output_was_deleted_by_retention() {
    let mut answers = failed_run();
    answers.push((
        "/api/v1/runs/r2/tasks/report/output",
        410,
        json!({"error": "the output of `report` in run `r2` was deleted by retention"}),
    ));
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let fragment = [("hx-request", "true")];
    let (_, html) = get(&app, "/d/etl/runs/r2/tasks/report?tab=output", &fragment).await;
    assert_eq!(
        texts(&html, ".tab-body .empty"),
        ["Output deleted by retention."]
    );
}

#[tokio::test]
async fn the_output_tab_shows_the_value_and_its_download() {
    let mut answers = failed_run();
    let big = "x".repeat(70_000);
    answers.push((
        "/api/v1/runs/r2/tasks/load/output",
        200,
        json!({"outcome": "Empty", "value": big}),
    ));
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let fragment = [("hx-request", "true")];
    let (_, html) = get(&app, "/d/etl/runs/r2/tasks/extract?tab=output", &fragment).await;
    assert_eq!(texts(&html, "pre.output"), ["{\n  \"rows\": 3\n}"]);
    assert_eq!(
        attrs(&html, "a[download]", "href"),
        ["/d/etl/runs/r2/tasks/extract/output.json"]
    );
    // A large one: its end, marked.
    let (_, html) = get(&app, "/d/etl/runs/r2/tasks/load?tab=output", &fragment).await;
    let shown = &texts(&html, "pre.output")[0];
    assert_eq!(shown.len(), OUTPUT_TAIL);
    assert!(shown.ends_with("x\""));
    assert!(html.contains("Only its end is shown"));
    // None yet.
    let (_, html) = get(&app, "/d/etl/runs/r2/tasks/report?tab=output", &fragment).await;
    assert_eq!(texts(&html, ".tab-body .empty"), ["No output (yet)."]);
    // The download: the whole value.
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/d/etl/runs/r2/tasks/extract/output.json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[axum::http::header::CONTENT_DISPOSITION],
        "attachment; filename=\"extract.json\""
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"rows": 3})
    );
}

#[tokio::test]
async fn the_log_tab_shows_the_end_of_the_last_try_in_colour() {
    let mut answers = failed_run();
    answers.push((
        "/api/v1/runs/r2/tasks/load/attempts/1/log?from=0&limit=4",
        503,
        json!({"error": "worker `w1` is gone"}),
    ));
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let fragment = [("hx-request", "true")];
    let (status, html) = get(&app, "/d/etl/runs/r2/tasks/load?tab=logs", &fragment).await;
    assert_eq!(status, StatusCode::OK);
    // The last try's end, colours as spans, text escaped.
    assert_eq!(texts(&html, ".tries .try.open"), ["2"]);
    assert_eq!(texts(&html, "pre.log"), ["ERROR <boom>"]);
    assert_eq!(texts(&html, "pre.log .fg-1"), ["ERROR"]);
    assert!(html.contains("Only its end is shown"));
    // An earlier try whose log can't be read says why.
    let (_, html) = get(&app, "/d/etl/runs/r2/tasks/load?tab=logs&try=1", &fragment).await;
    assert_eq!(
        texts(&html, ".tab-body .empty"),
        ["No log to show: worker `w1` is gone"]
    );
    // Not tried yet.
    let (_, html) = get(&app, "/d/etl/runs/r2/tasks/report?tab=logs", &fragment).await;
    assert_eq!(
        texts(&html, ".tab-body .empty"),
        ["No log to show: It hasn't been tried yet."]
    );
}

#[tokio::test]
async fn an_unknown_run_is_a_404_and_a_deployment_down_a_502() {
    let down = Scripted {
        down: true,
        ..Scripted::default()
    };
    let app = ui(vec![
        deployment("etl", scripted(&failed_run())),
        deployment("ml", down),
    ]);
    for path in [
        "/d/etl/runs/ghost",
        "/d/nowhere/runs/r2",
        "/d/etl/runs/r2/tasks/ghost/output.json",
    ] {
        let (status, _) = get(&app, path, &[]).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
    }
    let (status, html) = get(&app, "/d/ml/runs/r2", &[]).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(texts(&html, "p")[0].starts_with("ml: can't reach"));
}

#[tokio::test]
async fn the_dag_page_links_its_runs() {
    let app = ui(vec![deployment("etl", etl())]);
    let (_, html) = get(&app, "/d/etl/dags/sync", &[]).await;
    assert_eq!(
        attrs(&html, "table.runs tbody a", "href"),
        ["/d/etl/runs/r2", "/d/etl/runs/r1"]
    );
    assert_eq!(
        attrs(&html, "h2 a.more", "href"),
        ["/runs?deployment=etl&dag=sync"]
    );
}

#[tokio::test]
async fn a_log_tail_that_is_one_long_line_is_shown_from_the_cut() {
    for content in ["the end of one long line", "the end of one long line\n"] {
        let mut answers = failed_run();
        answers.retain(|(path, _, _)| !path.contains("from=951424"));
        answers.push((
            "/api/v1/runs/r2/tasks/load/attempts/2/log?from=951424&limit=1048576",
            200,
            log(951_424, 2_000_000, content),
        ));
        let app = ui(vec![deployment("etl", scripted(&answers))]);
        let (_, html) = get(
            &app,
            "/d/etl/runs/r2/tasks/load?tab=logs",
            &[("hx-request", "true")],
        )
        .await;
        assert_eq!(
            texts(&html, "pre.log"),
            ["the end of one long line"],
            "{content:?}"
        );
    }
}

#[tokio::test]
async fn two_dependencies_between_the_same_tasks_are_one_line_drawn_as_data() {
    let mut answers = failed_run();
    answers.retain(|(path, _, _)| *path != "/api/v1/runs/r2/dag");
    answers.push((
        "/api/v1/runs/r2/dag",
        200,
        json!({
            "id": "sync",
            "tasks": [{"id": "extract"}, {"id": "load"}, {"id": "report"}],
            "edges": [
                {"from": "extract", "to": "load", "kind": "order"},
                {"from": "extract", "to": "load", "kind": "data"},
                {"from": "load", "to": "report", "kind": "order"},
                {"from": "load", "to": "report", "kind": "order"}
            ]
        }),
    ));
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let (_, html) = get(&app, "/d/etl/runs/r2", &[]).await;
    assert_eq!(
        attrs(&html, "svg.dag path.edge", "class"),
        ["edge data", "edge order"]
    );
}

#[tokio::test]
async fn an_edge_on_outcomes_is_labelled_and_faint_once_not_taken() {
    let mut answers = failed_run();
    answers.retain(|(path, _, _)| *path != "/api/v1/runs/r2/dag");
    for (path, _, value) in &mut answers {
        if *path == "/api/v1/runs/r2" {
            value["tasks"] = json!([
                task("extract", "success", Some("Unavailable"), None),
                task("load", "skipped", None, None),
                task("report", "success", None, None),
            ]);
        }
    }
    answers.push((
        "/api/v1/runs/r2/dag",
        200,
        json!({
            "id": "sync",
            "tasks": [{"id": "extract"}, {"id": "load"}, {"id": "report"}],
            "edges": [
                {"from": "extract", "to": "load", "kind": "data", "on": ["Rows"]},
                {"from": "extract", "to": "report", "kind": "data", "on": ["Unavailable"]},
                {"from": "extract", "to": "report", "kind": "order", "on": ["Rows"]}
            ]
        }),
    ));
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let (_, html) = get(&app, "/d/etl/runs/r2", &[]).await;
    // One line per pair, its outcomes together; the one whose outcome didn't happen faint.
    assert_eq!(
        texts(&html, "svg.dag text.edge-on"),
        ["Rows", "Unavailable | Rows"]
    );
    assert_eq!(
        attrs(&html, "svg.dag path.edge", "class"),
        ["edge data not-taken", "edge data"]
    );
    assert_eq!(
        texts(&html, "svg.dag path.edge title"),
        ["on Rows (not taken)", "on Unavailable | Rows"]
    );
}

/// A run whose branch `pick` chose `a` of `a`, `b` and `c`; `c` ran anyway on its order edge
/// from `other` (decision 55B). `chose` is the branch's stored output, if it can be read.
fn branch_run(chose: Option<Value>) -> Vec<(&'static str, u16, Value)> {
    let mut answers = failed_run();
    answers.retain(|(path, _, _)| *path != "/api/v1/runs/r2/dag");
    for (path, _, value) in &mut answers {
        if *path == "/api/v1/runs/r2" {
            value["tasks"] = json!([
                task("pick", "success", None, None),
                task("other", "success", None, None),
                task("a", "success", None, None),
                task("b", "skipped", None, None),
                task("c", "success", None, None),
            ]);
        }
    }
    answers.push((
        "/api/v1/runs/r2/dag",
        200,
        json!({
            "id": "sync",
            "tasks": [
                {"id": "pick", "kind": "python", "branch": true},
                {"id": "other"}, {"id": "a"}, {"id": "b"}, {"id": "c"}
            ],
            "edges": [
                {"from": "pick", "to": "a", "kind": "selection"},
                {"from": "pick", "to": "b", "kind": "selection"},
                {"from": "pick", "to": "c", "kind": "selection"},
                {"from": "other", "to": "c", "kind": "order"}
            ]
        }),
    ));
    if let Some(chose) = chose {
        answers.push((
            "/api/v1/runs/r2/tasks/pick/output",
            200,
            json!({"outcome": "SUCCESS", "value": chose}),
        ));
    }
    answers
}

#[tokio::test]
async fn a_branchs_edge_to_a_target_it_didnt_choose_is_faint() {
    let app = ui(vec![deployment(
        "etl",
        scripted(&branch_run(Some(json!(["a"])))),
    )]);
    let (_, html) = get(&app, "/d/etl/runs/r2", &[]).await;
    assert_eq!(
        attrs(&html, "svg.dag path.edge", "class"),
        [
            "edge selection",
            "edge selection not-taken",
            "edge selection not-taken",
            "edge order"
        ]
    );
    // An output that isn't a list chose nothing, as the master reads it.
    let app = ui(vec![deployment(
        "etl",
        scripted(&branch_run(Some(json!(null)))),
    )]);
    let (_, html) = get(&app, "/d/etl/runs/r2", &[]).await;
    assert_eq!(
        attrs(&html, "svg.dag path.edge", "class"),
        [
            "edge selection not-taken",
            "edge selection not-taken",
            "edge selection not-taken",
            "edge order"
        ]
    );
    // Without the branch's output, what it chose isn't known: every edge drawn solid.
    let app = ui(vec![deployment("etl", scripted(&branch_run(None)))]);
    let (status, html) = get(&app, "/d/etl/runs/r2", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        attrs(&html, "svg.dag path.edge", "class"),
        [
            "edge selection",
            "edge selection",
            "edge selection",
            "edge order"
        ]
    );
}

#[tokio::test]
async fn a_dags_groups_are_drawn_as_labelled_boxes_around_their_tasks() {
    let mut answers = failed_run();
    answers.retain(|(path, _, _)| *path != "/api/v1/runs/r2/dag");
    answers.push((
        "/api/v1/runs/r2/dag",
        200,
        json!({
            "id": "sync",
            "groups": [{"id": "load"}, {"id": "load.eu", "parent": "load"}],
            "tasks": [
                {"id": "extract"},
                {"id": "load.eu.x", "group": "load.eu"},
                {"id": "load.y", "group": "load"},
                {"id": "report"}
            ],
            "edges": [
                {"from": "extract", "to": "load.eu.x", "kind": "data"},
                {"from": "load.eu.x", "to": "load.y", "kind": "data"},
                {"from": "load.y", "to": "report", "kind": "order"}
            ]
        }),
    ));
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let (_, html) = get(&app, "/d/etl/runs/r2", &[]).await;
    assert_eq!(texts(&html, "svg.dag text.group-label"), ["load", "eu"]);
    assert_eq!(
        texts(&html, "svg.dag g.group title"),
        ["group load", "group load.eu"]
    );
    // Boxes come before the tasks, so tasks are drawn over them.
    let group_at = html.find("class=\"group\"").unwrap();
    let node_at = html.find("class=\"node").unwrap();
    assert!(group_at < node_at);
}

fn import_error(path: &str) -> Value {
    json!({
        "root": "etl", "path": path, "content_hash": "sha256:9f1c2b3a4d5e6f708192",
        "parsed_at": "2026-10-29T10:42:00Z", "worker_id": "w1", "schedr_version": "1.0.0",
        "exception": "ModuleNotFoundError", "message": "No module named 'pandas'",
        "traceback": "  File \"broken.py\", line 1"
    })
}

#[tokio::test]
async fn import_errors_are_listed_counted_in_the_nav_and_noticed_on_the_dag_list() {
    // One stored before its master was kept (none).
    let mut stored = import_error("broken.py");
    stored["master_id"] = json!("0190a0a0-0000-7000-8000-00000000000a");
    let etl = scripted(&[(
        "/api/v1/import-errors",
        200,
        json!({"errors": [stored, import_error("other.py")]}),
    )]);
    let ml = scripted(&[("/api/v1/import-errors", 200, json!({"errors": []}))]);
    let app = ui(vec![deployment("etl", etl), deployment("ml", ml)]);
    let (status, html) = get(&app, "/import-errors", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        texts(&html, "table.import-errors td.mono"),
        [
            "etl",
            "broken.py",
            "0000000a",
            "w1",
            "etl",
            "other.py",
            "-",
            "w1"
        ]
    );
    // Each links to its node on the Deployments page.
    assert_eq!(
        attrs(&html, "table.import-errors td.mono a", "href"),
        [
            "/deployments#node.etl.master.0190a0a0-0000-7000-8000-00000000000a",
            "/deployments#node.etl.worker.w1",
            "/deployments#node.etl.worker.w1"
        ]
    );
    assert_eq!(
        texts(&html, "table.import-errors .error-kind"),
        ["ModuleNotFoundError", "ModuleNotFoundError"]
    );
    assert_eq!(
        texts(&html, "table.import-errors .sub"),
        ["9f1c2b3a4d5e", "9f1c2b3a4d5e"]
    );
    assert_eq!(
        texts(&html, "pre.traceback")[0],
        "File \"broken.py\", line 1"
    );
    let (_, count) = get(&app, "/import-errors/count", &[]).await;
    assert_eq!(count, r#"<span class="count failed">2</span>"#);
    let (_, notice) = get(&app, "/import-errors/notice", &[]).await;
    assert!(
        notice.contains(
            "2 files failed to import: their DAGs are held (no runs) until they are fixed"
        ),
        "{notice}"
    );
    assert!(notice.contains(r#"href="/import-errors""#), "{notice}");
}

#[tokio::test]
async fn the_notice_says_held_only_of_files_that_hold_their_dags() {
    let mut timed_out = import_error("slow.py");
    timed_out["exception"] = json!("ParseTimeout");
    let mut died = import_error("crashed.py");
    died["exception"] = json!("RunnerDied");
    let answer = |errors: Vec<Value>| {
        let etl = scripted(&[("/api/v1/import-errors", 200, json!({"errors": errors}))]);
        ui(vec![deployment("etl", etl)])
    };
    let notice = |app| async move { get(&app, "/import-errors/notice", &[]).await.1 };
    // Only transient failures: nothing is held, the files are parsed again.
    let only = notice(answer(vec![timed_out.clone(), died.clone()])).await;
    assert!(!only.contains("held"), "{only}");
    assert!(
        only.contains(
            "2 files failed to import for now (a timeout or a runner that died): parsed again"
        ),
        "{only}"
    );
    // Both kinds: each said of its own files.
    let both = notice(answer(vec![import_error("broken.py"), timed_out])).await;
    assert!(
        both.contains("1 file failed to import: its DAGs are held (no runs) until it is fixed"),
        "{both}"
    );
    assert!(
        both.contains(
            "1 file failed to import for now (a timeout or a runner that died): parsed again, \
             its DAGs keep their last good version"
        ),
        "{both}"
    );
}

#[tokio::test]
async fn without_import_errors_the_nav_and_dag_list_say_nothing() {
    let etl = scripted(&[("/api/v1/import-errors", 200, json!({"errors": []}))]);
    let app = ui(vec![deployment("etl", etl)]);
    let (_, html) = get(&app, "/import-errors", &[]).await;
    assert_eq!(texts(&html, "p.empty"), ["No import errors."]);
    assert_eq!(get(&app, "/import-errors/count", &[]).await.1, "");
    assert_eq!(get(&app, "/import-errors/notice", &[]).await.1, "");
    // A deployment that is down is said so, and the others still counted.
    let down = ui(vec![deployment(
        "etl",
        Scripted {
            down: true,
            ..Scripted::default()
        },
    )]);
    let (_, html) = get(&down, "/import-errors", &[]).await;
    assert!(texts(&html, ".banner.warning")[0].starts_with("Unavailable: etl"));
}

#[tokio::test]
async fn a_log_that_grew_past_its_part_before_its_attempt_ended_is_followed_to_its_end() {
    // B146: the size read first, then the part from there; the attempt wrote more and ended
    // in between, so the part stops short of the log's end.
    let mut answers = failed_run();
    answers.retain(|(path, _, _)| !path.contains("/log?"));
    answers.push((
        "/api/v1/runs/r2/tasks/load/attempts/2/log?from=0&limit=4",
        200,
        log(0, 200_000, "star"),
    ));
    let mut part = log(0, 300_000, "the first part\n");
    part["next"] = json!(262_144);
    answers.push((
        "/api/v1/runs/r2/tasks/load/attempts/2/log?from=0&limit=1048576",
        200,
        part,
    ));
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let (_, html) = get(
        &app,
        "/d/etl/runs/r2/tasks/load?tab=logs",
        &[("hx-request", "true")],
    )
    .await;
    assert_eq!(
        attrs(&html, "pre.log .log-tail", "hx-get"),
        ["/d/etl/runs/r2/tasks/load/tail?try=2&from=262144"]
    );
}

#[tokio::test]
async fn a_followed_log_goes_on_in_the_colour_in_force_where_the_panel_ends() {
    let mut answers = failed_run();
    answers.retain(|(path, _, _)| !path.contains("/log?"));
    answers.push((
        "/api/v1/runs/r2/tasks/load/attempts/2/log?from=0&limit=4",
        200,
        log(0, 200_000, "star"),
    ));
    let mut part = log(0, 300_000, "\u{1b}[1;31mred and bold\n");
    part["next"] = json!(262_144);
    answers.push((
        "/api/v1/runs/r2/tasks/load/attempts/2/log?from=0&limit=1048576",
        200,
        part,
    ));
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let (_, html) = get(
        &app,
        "/d/etl/runs/r2/tasks/load?tab=logs",
        &[("hx-request", "true")],
    )
    .await;
    assert_eq!(
        attrs(&html, "pre.log .log-tail", "hx-get"),
        ["/d/etl/runs/r2/tasks/load/tail?try=2&from=262144&style=1%3B31"]
    );
}

/// Answers each branch's output after `DELAY`, counting the reads in flight at once.
#[derive(Default)]
struct SlowOutputs {
    in_flight: std::sync::atomic::AtomicUsize,
    most: std::sync::atomic::AtomicUsize,
}

impl Transport for SlowOutputs {
    async fn send(&self, request: ApiRequest) -> Result<ApiResponse, ClientError> {
        use std::sync::atomic::Ordering::SeqCst;
        let now = self.in_flight.fetch_add(1, SeqCst) + 1;
        self.most.fetch_max(now, SeqCst);
        tokio::time::sleep(Duration::from_millis(40)).await;
        self.in_flight.fetch_sub(1, SeqCst);
        let branch = request
            .path
            .split('/')
            .nth(6)
            .unwrap_or_default()
            .to_owned();
        Ok(ApiResponse {
            status: 200,
            body: json!({"outcome": "SUCCESS", "value": [format!("{branch}-target")]}),
        })
    }
}

#[tokio::test]
async fn a_runs_branches_are_read_together() {
    // B147: four branches read one at a time made each refresh their latencies' sum.
    let ids = ["b1", "b2", "b3", "b4"];
    let dag = json!({"tasks": ids.iter().map(|id| json!({"id": id, "branch": true})).collect::<Vec<_>>()});
    let tasks: Vec<schedr_api::views::TaskView> = ids
        .iter()
        .map(|id| serde_json::from_value(task(id, "success", Some("SUCCESS"), None)).unwrap())
        .collect();
    let deployment = Deployment {
        name: "etl".to_owned(),
        client: Client::new(
            SlowOutputs::default(),
            Duration::from_millis(1),
            Duration::from_secs(1),
        ),
        proof: "none",
    };
    let chosen =
        crate::runs::chosen_by_branches(&deployment, &RunId::new("r2"), &dag, &tasks).await;
    assert_eq!(chosen.keys().map(String::as_str).collect::<Vec<_>>(), ids);
    assert_eq!(chosen["b3"], ["b3-target"]);
    let most = deployment
        .client
        .transport()
        .most
        .load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(most, ids.len(), "reads at once");
}

#[test]
fn a_logs_end_is_its_last_256_kib_from_a_line_or_its_last_line_whole() {
    use crate::runs::{LOG_TAIL, log_end};
    assert_eq!(log_end("a\nb\n"), ("a\nb\n", false));
    // Many short lines: from the first line starting in the last 256 KiB.
    let line = "x".repeat(99) + "\n";
    let many = line.repeat(3000);
    let (end, cut) = log_end(&many);
    assert!(cut && end.len() <= LOG_TAIL && end.len() > LOG_TAIL - 100);
    assert!(end.starts_with('x') && many.ends_with(end));
    // A last line longer than 256 KiB: shown whole (B: it was dropped).
    let long = format!("first\n{}\n", "a".repeat(300 * 1024));
    assert_eq!(log_end(&long), (&long[6..], true));
    // One line only, longer: all of it.
    let one = format!("{}\n", "a".repeat(300 * 1024));
    assert_eq!(log_end(&one), (one.as_str(), false));
}

#[tokio::test]
async fn a_last_line_longer_than_a_part_is_said_not_shown() {
    // The API shows no line from inside it, and the panel can't know where it starts.
    let mut answers = failed_run();
    answers.retain(|(path, _, _)| !path.contains("from=951424"));
    answers.push((
        "/api/v1/runs/r2/tasks/load/attempts/2/log?from=951424&limit=1048576",
        200,
        {
            let mut part = log(2_000_000, 2_000_000, "");
            part["running"] = json!(false);
            part
        },
    ));
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let (_, html) = get(
        &app,
        "/d/etl/runs/r2/tasks/load?tab=logs",
        &[("hx-request", "true")],
    )
    .await;
    assert_eq!(
        texts(&html, "pre.log"),
        ["… (its last line is longer than 1 MiB: not shown here)"]
    );
}

/// A run `r3` with two resources: `w.cluster` in group `w`, used by `w.load` then `w.warm`,
/// with `after` following the group; and `tmp`, used by `tmp.user`, nothing waiting for its
/// cleanup (`blocking=False`), which failed.
fn resourced_run() -> Vec<(&'static str, u16, Value)> {
    let mut failed_cleanup = task("tmp.user", "success", None, None);
    failed_cleanup["cleanup"] = json!("failed");
    vec![
        (
            "/api/v1/runs/r3",
            200,
            json!({
                "run": run_at("r3", "sync", "running", 2),
                "tasks": [
                    task("w.cluster", "success", None, None),
                    task("w.load", "success", None, None),
                    task("w.warm", "running", None, None),
                    task("w.cluster.cleanup", "scheduled", None, None),
                    task("after", "scheduled", None, None),
                    task("tmp", "success", None, None),
                    failed_cleanup,
                    task("tmp.cleanup", "failed", None, None),
                ],
                "code_hashes": [],
                "resources": [
                    {"setup": "w.cluster", "cleanup": "w.cluster.cleanup",
                     "users": ["w.load", "w.warm"], "blocking": true,
                     "state": "waiting_for_users"},
                    {"setup": "tmp", "cleanup": "tmp.cleanup", "users": ["tmp.user"],
                     "blocking": false, "state": "cleanup_failed"}
                ]
            }),
        ),
        (
            "/api/v1/runs/r3/dag",
            200,
            json!({
                "id": "sync",
                "groups": [{"id": "w"}],
                "tasks": [
                    {"id": "w.cluster", "group": "w"},
                    {"id": "w.load", "group": "w"},
                    {"id": "w.warm", "group": "w"},
                    {"id": "w.cluster.cleanup", "group": "w"},
                    {"id": "after"},
                    {"id": "tmp"},
                    {"id": "tmp.user"},
                    {"id": "tmp.cleanup"}
                ],
                "edges": [
                    {"from": "w.cluster", "to": "w.load", "kind": "requirement"},
                    {"from": "w.cluster", "to": "w.warm", "kind": "requirement"},
                    {"from": "w.cluster", "to": "w.cluster.cleanup", "kind": "requirement"},
                    {"from": "w.load", "to": "w.warm", "kind": "data"},
                    {"from": "w.warm", "to": "after", "kind": "order"},
                    {"from": "w.cluster.cleanup", "to": "after", "kind": "order"},
                    {"from": "tmp", "to": "tmp.user", "kind": "requirement"},
                    {"from": "tmp", "to": "tmp.cleanup", "kind": "requirement"}
                ],
                "resources": [
                    {"setup": "w.cluster", "cleanup": "w.cluster.cleanup",
                     "users": ["w.load", "w.warm"]},
                    {"setup": "tmp", "cleanup": "tmp.cleanup", "users": ["tmp.user"],
                     "blocking": false}
                ]
            }),
        ),
        ("/api/v1/runs/r3/commands", 200, json!({"commands": []})),
    ]
}

/// The graph's lines as `from -> to: class`, sorted.
fn lines(html: &str) -> Vec<String> {
    let (from, to, class) = (
        attrs(html, "svg.dag path.edge", "data-from"),
        attrs(html, "svg.dag path.edge", "data-to"),
        attrs(html, "svg.dag path.edge", "class"),
    );
    let mut lines: Vec<String> = (from.iter().zip(&to).zip(&class))
        .map(|((f, t), c)| format!("{f} -> {t}: {c}"))
        .collect();
    lines.sort();
    lines
}

#[tokio::test]
async fn a_resource_is_two_caps_on_a_rail_its_cleanup_reached_from_its_last_users() {
    let app = ui(vec![deployment("etl", scripted(&resourced_run()))]);
    let (status, html) = get(&app, "/d/etl/runs/r3", &[]).await;
    assert_eq!(status, StatusCode::OK);
    // Decision 262: the cleanup reached from the last user only, not the setup; decision 272:
    // what follows the group drawn from the cleanup alone; a cleanup nothing waits for dashed.
    // Decision 291: `w.cluster`'s users share group `w`: one line into its box and one out,
    // the lines to and from each user shown on hover only.
    assert_eq!(
        lines(&html),
        [
            "tmp -> tmp.user: edge requirement",
            "tmp.user -> tmp.cleanup: edge requirement released",
            "w -> w.cluster.cleanup: edge requirement resource-summary",
            "w.cluster -> w.load: edge requirement resource-detail",
            "w.cluster -> w.warm: edge requirement resource-detail",
            "w.cluster -> w: edge requirement resource-summary",
            "w.cluster.cleanup -> after: edge order",
            "w.load -> w.warm: edge data",
            "w.warm -> w.cluster.cleanup: edge requirement resource-detail",
        ]
    );
    // Hovering the resource shows them: they and the summaries are named by it.
    assert_eq!(
        attrs(&html, "svg.dag path.edge[data-resource]", "data-resource"),
        ["w.cluster"; 5]
    );
    // A dot on each user.
    assert_eq!(
        attrs(&html, "svg.dag circle.uses-dot", "data-resource"),
        ["w.cluster", "w.cluster", "tmp"]
    );
    // The caps: the setup's and the cleanup's, named by their resource; the rails.
    assert_eq!(
        attrs(&html, "svg.dag a.node[data-resource]", "data-task"),
        ["w.cluster", "w.cluster.cleanup", "tmp", "tmp.cleanup"]
    );
    assert_eq!(texts(&html, "svg.dag path.box.cap").len(), 4);
    assert_eq!(
        attrs(&html, "svg.dag path.rail", "data-resource"),
        ["w.cluster", "tmp"]
    );
    assert_eq!(texts(&html, "svg.dag line.cap-band").len(), 4);
}

#[tokio::test]
async fn a_runs_resources_are_listed_and_a_failed_cleanup_is_in_the_tasks_status() {
    let app = ui(vec![deployment("etl", scripted(&resourced_run()))]);
    let (_, html) = get(&app, "/d/etl/runs/r3", &[]).await;
    assert_eq!(
        texts(&html, "table.resources tbody tr td:first-child"),
        ["w.cluster", "tmp"]
    );
    assert_eq!(
        texts(&html, "table.resources .resource-state"),
        ["waiting for users", "cleanup failed"]
    );
    assert_eq!(
        texts(&html, "table.resources td.cleanup .state"),
        ["scheduled", "failed"]
    );
    assert_eq!(
        texts(&html, "table.resources td:nth-child(5)"),
        ["w.load, w.warm", "tmp.user"]
    );
    assert!(
        texts(&html, "table.resources td:nth-child(2)")[1].contains("not waited for"),
        "a cleanup nothing waits for says so"
    );
    // state · outcome · cleanup (only when it says something).
    assert!(texts(&html, "table.tasks .state").contains(&"success · cleanup failed".to_owned()));
}

#[tokio::test]
async fn the_cleanup_tab_shows_each_attempts_cleanup_and_handles_masked() {
    let mut answers = resourced_run();
    let mut cleaned = attempt(1, Some("success"));
    cleaned["cleanup"] = json!({
        "result": "failed", "tries": 2, "duration_ms": 1_500, "error_kind": "exit",
        "error_summary": {"exception": "OSError", "message": "gone",
                          "traceback": "Traceback: here"},
        "moves": 1,
        "handles": [{"handle_type": "Job", "value": {"id": "j-1", "password": "hunter2"}}]
    });
    let quiet = attempt(2, Some("success"));
    answers.push((
        "/api/v1/runs/r3/tasks/tmp.user/attempts",
        200,
        json!({"attempts": [cleaned, quiet]}),
    ));
    answers.push((
        "/api/v1/runs/r3/tasks/tmp/attempts",
        200,
        json!({"attempts": [attempt(1, Some("success"))]}),
    ));
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let (_, html) = get(
        &app,
        "/d/etl/runs/r3/tasks/tmp.user?tab=cleanup",
        &[("hx-request", "true")],
    )
    .await;
    // Only the attempt that has a cleanup.
    assert_eq!(texts(&html, "table.cleanups .cleanup"), ["failed"]);
    assert_eq!(
        texts(&html, "table.cleanups tbody tr:first-child td"),
        ["1", "failed", "2 tries · moved once", "1.5 s"]
    );
    assert_eq!(
        texts(&html, "table.cleanups .error"),
        ["exit · OSError: gone"]
    );
    let handles = texts(&html, "ul.handles li");
    assert_eq!(handles.len(), 1);
    assert!(handles[0].starts_with("Job "), "{handles:?}");
    assert!(!handles[0].contains("hunter2"), "{handles:?}");
    assert!(
        texts(&html, "p.resource-note").is_empty(),
        "a user isn't a resource's part"
    );

    // A setup names its cleanup; without cleanups, the tab says why.
    let (_, html) = get(
        &app,
        "/d/etl/runs/r3/tasks/tmp?tab=cleanup",
        &[("hx-request", "true")],
    )
    .await;
    let note = texts(&html, "p.resource-note");
    assert!(
        note[0].starts_with("It sets up resource tmp; its cleanup is tmp.cleanup failed"),
        "{note:?}"
    );
    assert_eq!(texts(&html, "table.cleanups").len(), 0);
    assert_eq!(
        texts(&html, "p.empty"),
        ["No cleanup has run after its attempts (yet)."]
    );
}

#[tokio::test]
async fn cancelling_a_resources_cleanup_warns_of_what_may_be_left() {
    // Decision 279: the cleanup's Cancel dialog says what cancelling it does.
    let mut answers = resourced_run();
    for path in [
        "/api/v1/runs/r3/tasks/w.cluster.cleanup/attempts",
        "/api/v1/runs/r3/tasks/w.warm/attempts",
    ] {
        answers.push((path, 200, json!({"attempts": []})));
    }
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let dialog = |html: &str| texts(html, "dialog.confirm p");
    let (_, html) = get(
        &app,
        "/d/etl/runs/r3/tasks/w.cluster.cleanup",
        &[("hx-request", "true")],
    )
    .await;
    assert_eq!(
        dialog(&html),
        [
            "It stops freeing resource w.cluster: what its setup made may be left behind, and \
          what follows its group is cancelled. The run ends cancelled, or failed if a task of \
          it failed."
        ]
    );
    let (_, html) = get(
        &app,
        "/d/etl/runs/r3/tasks/w.warm",
        &[("hx-request", "true")],
    )
    .await;
    assert_eq!(
        dialog(&html),
        [
            "Stopped if it runs, cancelled at once if it hasn't started; the tasks downstream of \
          it are cancelled."
        ]
    );
}

#[tokio::test]
async fn users_in_no_shared_group_keep_the_lines_to_the_first_and_from_the_last() {
    let mut answers = resourced_run();
    let (_, _, dag) = answers
        .iter_mut()
        .find(|(path, _, _)| *path == "/api/v1/runs/r3/dag")
        .unwrap();
    // `w.warm` out of group `w`: the users share no group.
    for task in dag["tasks"].as_array_mut().unwrap() {
        if task["id"] == "w.warm" {
            task.as_object_mut().unwrap().remove("group");
        }
    }
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let (_, html) = get(&app, "/d/etl/runs/r3", &[]).await;
    let drawn = lines(&html);
    for line in [
        "w.cluster -> w.load: edge requirement",
        "w.cluster -> w.warm: edge requirement resource-detail",
        "w.warm -> w.cluster.cleanup: edge requirement",
    ] {
        assert!(drawn.contains(&line.to_owned()), "{line} not in {drawn:?}");
    }
    assert!(
        !drawn.iter().any(|l| l.contains("resource-summary")),
        "{drawn:?}"
    );
}

#[tokio::test]
async fn a_data_edge_to_what_follows_stays_and_an_unused_resources_link_is_dashed() {
    let mut answers = resourced_run();
    let (_, _, dag) = answers
        .iter_mut()
        .find(|(path, _, _)| *path == "/api/v1/runs/r3/dag")
        .unwrap();
    // `after` takes `w.warm`'s output; `tmp` has no users and nothing waits for its cleanup.
    for edge in dag["edges"].as_array_mut().unwrap() {
        if edge["from"] == "w.warm" && edge["to"] == "after" {
            edge["kind"] = json!("data");
        }
    }
    dag["edges"]
        .as_array_mut()
        .unwrap()
        .retain(|e| e["to"] != "tmp.user");
    dag["resources"][1]["users"] = json!([]);
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let (_, html) = get(&app, "/d/etl/runs/r3", &[]).await;
    let drawn = lines(&html);
    assert!(
        drawn.contains(&"w.warm -> after: edge data".to_owned()),
        "{drawn:?}"
    );
    assert!(
        drawn.contains(&"tmp -> tmp.cleanup: edge requirement released".to_owned()),
        "{drawn:?}"
    );
}

/// A run of a DAG where `a` and `b` lead to a `first_of` that `b` won, `after` following it.
fn first_of_run(tasks: &Value, edges: &Value) -> Scripted {
    scripted(&[
        (
            "/api/v1/runs/r2",
            200,
            json!({
                "run": run_at("r2", "sync", "running", 2),
                "tasks": [
                    task("a", "running", None, None),
                    task("b", "success", Some("SUCCESS"), None),
                    task("first", "success", Some("SUCCESS"), None),
                    task("after", "queued", None, None),
                ],
                "code_hashes": ["sha256:a"],
                "params": {}
            }),
        ),
        (
            "/api/v1/runs/r2/dag",
            200,
            json!({"id": "sync", "tasks": tasks, "edges": edges}),
        ),
        ("/api/v1/runs/r2/commands", 200, json!({"commands": []})),
        (
            "/api/v1/runs/r2/tasks/first/output",
            200,
            json!({"outcome": "SUCCESS", "value": {"$value": 1, "winner": "b"}}),
        ),
    ])
}

fn first_of_edges() -> Value {
    json!([
        {"from": "a", "to": "first", "kind": "data"},
        {"from": "b", "to": "first", "kind": "data"},
        {"from": "first", "to": "after", "kind": "data"}
    ])
}

#[tokio::test]
async fn what_a_first_of_chooses_from_is_one_box_with_one_dashed_line() {
    let tasks = json!([
        {"id": "a"}, {"id": "b"}, {"id": "first", "kind": "first_of"}, {"id": "after"}
    ]);
    let app = ui(vec![deployment(
        "etl",
        first_of_run(&tasks, &first_of_edges()),
    )]);
    let (status, html) = get(&app, "/d/etl/runs/r2", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        attrs(&html, "svg.dag rect.group-box", "class"),
        ["group-box options"]
    );
    assert_eq!(texts(&html, "svg.dag text.group-label"), ["first of"]);
    assert_eq!(
        attrs(&html, "svg.dag path.edge", "class"),
        ["edge data", "edge option"],
        "one line out of the box"
    );
    assert_eq!(
        attrs(&html, "svg.dag a.node.won", "data-task"),
        ["b"],
        "the winner is outlined"
    );
    assert_eq!(
        attrs(&html, "svg.dag a.node.first-of", "data-task"),
        ["first"]
    );
    assert!(
        texts(&html, "svg.dag a.node.first-of text.sub")[0].contains('b'),
        "{html}"
    );
}

#[tokio::test]
async fn at_least_says_its_count_on_its_box() {
    let tasks = json!([
        {"id": "a"}, {"id": "b"}, {"id": "first", "kind": "first_of", "at_least": 2}, {"id": "after"}
    ]);
    let app = ui(vec![deployment(
        "etl",
        first_of_run(&tasks, &first_of_edges()),
    )]);
    let (_, html) = get(&app, "/d/etl/runs/r2", &[]).await;
    assert_eq!(texts(&html, "svg.dag text.group-label"), ["at least 2 of"]);
}

#[tokio::test]
async fn options_at_different_depths_keep_a_dashed_line_each() {
    let tasks = json!([
        {"id": "a"}, {"id": "b"}, {"id": "first", "kind": "first_of"}, {"id": "after"}
    ]);
    let edges = json!([
        {"from": "a", "to": "b", "kind": "order"},
        {"from": "a", "to": "first", "kind": "data"},
        {"from": "b", "to": "first", "kind": "data"},
        {"from": "first", "to": "after", "kind": "data"}
    ]);
    let app = ui(vec![deployment("etl", first_of_run(&tasks, &edges))]);
    let (_, html) = get(&app, "/d/etl/runs/r2", &[]).await;
    assert_eq!(
        attrs(&html, "svg.dag rect.group-box", "class"),
        Vec::<String>::new()
    );
    let classes = attrs(&html, "svg.dag path.edge", "class");
    assert_eq!(
        classes.iter().filter(|c| *c == "edge option").count(),
        2,
        "{classes:?}"
    );
}

#[tokio::test]
async fn a_task_given_to_two_nodes_keeps_a_dashed_line_to_each() {
    let tasks = json!([
        {"id": "a"}, {"id": "b"}, {"id": "first", "kind": "first_of"},
        {"id": "after", "kind": "first_of"}
    ]);
    let edges = json!([
        {"from": "a", "to": "first", "kind": "data"},
        {"from": "b", "to": "first", "kind": "data"},
        {"from": "a", "to": "after", "kind": "data"},
        {"from": "b", "to": "after", "kind": "data"}
    ]);
    let app = ui(vec![deployment("etl", first_of_run(&tasks, &edges))]);
    let (_, html) = get(&app, "/d/etl/runs/r2", &[]).await;
    assert_eq!(
        attrs(&html, "svg.dag rect.group-box", "class"),
        Vec::<String>::new()
    );
    let classes = attrs(&html, "svg.dag path.edge", "class");
    assert_eq!(
        classes.iter().filter(|c| *c == "edge option").count(),
        4,
        "{classes:?}"
    );
}

/// Run `c1` of `orders`, started by run `r2`'s `start`, a `TriggerDagOperator` whose attempt
/// started it.
fn chained_runs() -> Vec<(&'static str, u16, Value)> {
    let mut child = run_at("c1", "orders", "running", 1);
    child["kind"] = json!("chained");
    child["triggered_by"] = json!("r2");
    child["parent_run_id"] = json!("r2");
    let mut started = attempt(1, None);
    started["worker_id"] = Value::Null;
    started["exit_code"] = Value::Null;
    started["error_kind"] = Value::Null;
    started["error_summary"] = Value::Null;
    started["chained_run_id"] = json!("c1");
    vec![
        (
            "/api/v1/runs/c1",
            200,
            json!({"run": child, "tasks": [], "code_hashes": []}),
        ),
        (
            "/api/v1/runs/c1/dag",
            200,
            json!({"id": "orders", "tasks": [], "edges": []}),
        ),
        ("/api/v1/runs/c1/commands", 200, json!({"commands": []})),
        (
            "/api/v1/runs/r2",
            200,
            json!({
                "run": run_at("r2", "sync", "running", 1),
                "tasks": [task("start", "running", None, None)],
                "code_hashes": []
            }),
        ),
        (
            "/api/v1/runs/r2/dag",
            200,
            json!({"id": "sync", "tasks": [{"id": "start"}], "edges": []}),
        ),
        ("/api/v1/runs/r2/commands", 200, json!({"commands": []})),
        (
            "/api/v1/runs/r2/tasks/start/attempts",
            200,
            json!({"attempts": [started]}),
        ),
    ]
}

#[tokio::test]
async fn a_chained_run_and_the_attempt_that_started_it_link_each_other() {
    let app = ui(vec![deployment("etl", scripted(&chained_runs()))]);
    let (status, page) = get(&app, "/d/etl/runs/c1", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(texts(&page, ".facts a.mono"), ["run r2"]);
    assert_eq!(attrs(&page, ".facts a.mono", "href"), ["/d/etl/runs/r2"]);
    let (status, html) = get(
        &app,
        "/d/etl/runs/r2/tasks/start",
        &[("hx-request", "true")],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(texts(&html, "table.attempts td a"), ["run c1"]);
    assert_eq!(
        attrs(&html, "table.attempts td a", "href"),
        ["/d/etl/runs/c1"]
    );
}

#[tokio::test]
async fn a_tasks_memory_tab_charts_its_last_attempts_peaks_against_its_limit() {
    // M5.1k (decision 467): a bar an attempt, coloured by how it ended, the OOM kill marked,
    // each linking to its run; the limit dashed.
    let mut answers = failed_run();
    let attempt = |id: &str, run: &str, index: Option<u32>, status: &str, peak: Option<u64>| {
        json!({
            "attempt_id": id, "run_id": run, "map_index": index, "try_number": 1,
            "status": status, "peak_memory_bytes": peak, "ended_at": "2026-11-14T10:00:00Z"
        })
    };
    answers.push((
        "/api/v1/dags/sync/tasks/load/memory",
        200,
        json!({
            "task_id": "load", "limit_bytes": 100 << 20,
            "attempts": [
                attempt("a1", "r1", None, "success", Some(40 << 20)),
                attempt("a2", "r2", None, "oom_killed", Some(99 << 20)),
                attempt("a3", "r/3", Some(2), "lost", None),
            ]
        }),
    ));
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let (status, html) = get(
        &app,
        "/d/etl/runs/r2/tasks/load?tab=memory",
        &[("hx-request", "true")],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(attrs(&html, ".tabs .tab.open", "data-tab"), ["memory"]);
    assert_eq!(
        attrs(&html, "svg.chart.bars path.bar", "class"),
        ["bar ok", "bar failed"],
        "the lost attempt has no peak: no bar"
    );
    assert_eq!(texts(&html, "svg.chart.bars text.mark"), ["✕"]);
    assert_eq!(
        attrs(&html, "svg.chart.bars a", "href"),
        [
            "/d/etl/runs/r1?task=load&tab=attempts",
            "/d/etl/runs/r2?task=load&tab=attempts",
            "/d/etl/runs/r%2F3?task=load&tab=attempts&map_index=2",
        ]
    );
    let titles = texts(&html, "svg.chart.bars a > title");
    assert_eq!(titles.len(), 3);
    assert!(
        titles[1].ends_with("try 1, oom killed, 99.0 MiB"),
        "{titles:?}"
    );
    assert!(
        titles[2].contains("try 1 of instance 2, lost, no peak read"),
        "{titles:?}"
    );
    assert_eq!(
        texts(&html, "svg.chart.bars line.limit title"),
        ["its memory limit: 100.0 MiB"]
    );
    let key = texts(&html, ".chart-key");
    assert!(key[0].contains("killed for its memory"), "{key:?}");
    assert!(key[0].contains("its limit, 100.0 MiB"), "{key:?}");

    // None ended yet, and no limit of its own.
    let mut answers = failed_run();
    answers.push((
        "/api/v1/dags/sync/tasks/load/memory",
        200,
        json!({"task_id": "load", "limit_bytes": null, "attempts": []}),
    ));
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let (_, html) = get(
        &app,
        "/d/etl/runs/r2/tasks/load?tab=memory",
        &[("hx-request", "true")],
    )
    .await;
    assert_eq!(texts(&html, "p.empty"), ["No attempt of it has ended yet."]);
    assert_eq!(attrs(&html, "svg.chart", "class").len(), 0);
}

#[tokio::test]
async fn a_chained_runs_by_is_a_short_link_to_the_run_that_started_it() {
    // The user, 2026-11-16: the parent's whole ID made the row tall.
    let parent = "01a1e3b8-d854-72ad-b257-f540d3600f89";
    let mut chained = run_at("c1", "report", "success", 20);
    chained["kind"] = json!("chained");
    chained["triggered_by"] = json!(parent);
    chained["parent_run_id"] = json!(parent);
    let etl = scripted(&[(
        "/api/v1/runs?limit=50",
        200,
        json!({"runs": [chained, run_at("e1", "sync", "success", 10)]}),
    )]);
    let app = ui(vec![deployment("etl", etl)]);
    let (_, html) = get(&app, "/runs", &[]).await;
    assert_eq!(
        texts(&html, "table.runs tbody td:nth-child(7)"),
        ["run …d3600f89", "scheduler"]
    );
    assert_eq!(
        attrs(&html, "table.runs tbody td:nth-child(7) a", "href"),
        [format!("/d/etl/runs/{parent}")]
    );
    assert_eq!(
        attrs(&html, "table.runs tbody td:nth-child(7) a", "title"),
        [format!("Started by run {parent}")]
    );
}

#[tokio::test]
async fn a_slow_read_makes_the_page_read_again_less_often() {
    // The user, 2026-11-16: a name filter over long histories reads slowly; such a page reads
    // again on a change every 5 s, not every second.
    let answers = || {
        scripted(&[(
            "/api/v1/runs?limit=50",
            200,
            json!({"runs": [run_at("e1", "sync", "success", 10)]}),
        )])
    };
    let live = |html: &str| attrs(html, "#live", "data-live-every");
    let (_, html) = get(&ui(vec![deployment("etl", answers())]), "/runs", &[]).await;
    assert_eq!(
        live(&html),
        Vec::<String>::new(),
        "a quick read: every second"
    );
    let slow = router(Ui {
        deployments: vec![deployment("etl", answers())],
        postmen: Vec::new(),
        docs_dir: None,
        timings: crate::live::UiTimings {
            slow_read: Duration::ZERO,
            ..crate::live::UiTimings::default()
        },
        auth: schedr_api::auth::Auth::default(),
        config: json!({}),
        process_id: String::new(),
        host: String::new(),
    });
    let (_, html) = get(&slow, "/runs", &[]).await;
    assert_eq!(live(&html), ["5000"]);
}

#[tokio::test]
async fn an_older_webserver_is_asked_for_the_whole_dag_id_and_the_page_says_so() {
    // Codex's review of D500: a webserver older than `dag_contains` refuses it; its runs are
    // asked by the whole ID rather than the deployment shown as unavailable.
    let refused = json!({"error": "Failed to deserialize query string: unknown field `dag_contains`, expected one of `dag`, `state`, `before`, `before_run`, `limit`"});
    let old = scripted(&[
        (
            "/api/v1/runs?dag_contains=sync&limit=51",
            400,
            refused.clone(),
        ),
        (
            "/api/v1/runs?dag=sync&limit=51",
            200,
            json!({"runs": [run_at("o1", "sync", "success", 10)]}),
        ),
        ("/api/v1/runs?dag_contains=no%20id&limit=50", 400, refused),
    ]);
    let new = scripted(&[(
        "/api/v1/runs?dag_contains=sync&limit=51",
        200,
        json!({"runs": [run_at("n1", "daily_sync", "success", 20)]}),
    )]);
    let app = ui(vec![deployment("new", new), deployment("old", old)]);
    let (status, html) = get(&app, "/runs?dag=sync", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        texts(&html, "table.runs tbody td:first-child a"),
        ["n1", "o1"]
    );
    assert_eq!(texts(&html, ".banner.warning"), Vec::<String>::new());
    let notes = texts(&html, ".banner");
    assert_eq!(notes.len(), 1);
    assert!(notes[0].starts_with("Older webserver (old)"), "{notes:?}");
    // Not a DAG ID at all: nothing of that deployment matches it.
    let (_, html) = get(&app, "/runs?deployment=old&dag=no+id", &[]).await;
    assert_eq!(
        texts(&html, "table.runs td.empty"),
        ["No runs match these filters."]
    );
    // Another refusal stays the deployment's error.
    let (_, html) = get(&app, "/runs?state=failed", &[]).await;
    assert_eq!(texts(&html, ".banner.warning").len(), 2);
}

/// M5.3k: a run's page shows its timeline, newest first, each line's task and its colour; an
/// older webserver without one is said so, the page shown all the same.
#[tokio::test]
async fn a_runs_page_shows_its_timeline_and_says_when_there_is_none() {
    let base = [
        (
            "/api/v1/runs/r1",
            200,
            json!({"run": run_at("r1", "sync", "running", 2), "tasks": [], "code_hashes": []}),
        ),
        (
            "/api/v1/runs/r1/dag",
            200,
            json!({"id": "sync", "tasks": [], "edges": []}),
        ),
        ("/api/v1/runs/r1/commands", 200, json!({"commands": []})),
    ];
    let mut answers = base.to_vec();
    answers.push((
        "/api/v1/runs/r1/timeline?limit=100",
        200,
        json!({"lines": [
            {"id": 3, "at": "2026-10-15T01:00:09Z", "level": "error", "task_id": "extract",
             "map_index": 2, "message": "failed (try 2): ValueError"},
            {"id": 2, "at": "2026-10-15T01:00:05Z", "level": "warning", "task_id": "extract",
             "message": "w1 gave it back (try 1): its slots are full"},
            {"id": 1, "at": "2026-10-15T01:00:04Z", "level": "info",
             "message": "the run ended: failed"},
        ]}),
    ));
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let (status, html) = get(&app, "/d/etl/runs/r1", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        attrs(&html, "table.timeline tbody tr", "class"),
        ["error", "warning", "info"]
    );
    assert!(html.contains("extract[2]"), "{html}");
    assert!(
        html.contains("w1 gave it back (try 1): its slots are full"),
        "{html}"
    );
    let app = ui(vec![deployment("etl", scripted(&base))]);
    let (status, html) = get(&app, "/d/etl/runs/r1", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        html.contains("has no timeline (older than 1.3.0)"),
        "{html}"
    );
}

/// `parcels/receipts/kinds`, `/hints`: a run's page lists the Parcels it sent with their
/// receipts and hints; a run that sent none (or an older webserver) shows no such section.
#[tokio::test]
async fn a_runs_page_shows_the_parcels_it_sent_with_their_receipts() {
    let base = [
        (
            "/api/v1/runs/r1",
            200,
            json!({"run": run_at("r1", "sync", "running", 2), "tasks": [], "code_hashes": []}),
        ),
        (
            "/api/v1/runs/r1/dag",
            200,
            json!({"id": "sync", "tasks": [], "edges": []}),
        ),
        ("/api/v1/runs/r1/commands", 200, json!({"commands": []})),
    ];
    let mut answers = base.to_vec();
    answers.push((
        "/api/v1/runs/r1/parcels",
        200,
        json!([{"id": "p1", "to": "acme-eu/prod-eu", "depot": "orders", "data": 1,
                "sent_at": "2026-10-15T01:00:00Z", "deadline": "2026-10-16T01:00:00Z",
                "state": "partly_read",
                "receipts": [
                    {"said": "delivered", "from": "acme-eu/prod-eu", "postman": "eu-post",
                     "at": "2026-10-15T01:00:02Z"},
                    {"said": "not_here", "reason": "no_reader", "from": "acme-eu/dev-eu",
                     "postman": "eu-post", "at": "2026-10-15T01:00:03Z"}]}]),
    ));
    let app = ui(vec![deployment("etl", scripted(&answers))]);
    let (status, html) = get(&app, "/d/etl/runs/r1", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(texts(&html, "table.parcels .parcel-state"), ["partly read"]);
    let receipts = texts(&html, "table.parcels .receipt");
    assert_eq!(receipts.len(), 2, "{receipts:?}");
    assert!(receipts[0].starts_with("delivered from acme-eu/prod-eu by eu-post"));
    assert!(receipts[1].starts_with("not here (no_reader) from acme-eu/dev-eu"));
    let app = ui(vec![deployment("etl", scripted(&base))]);
    let (status, html) = get(&app, "/d/etl/runs/r1", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(texts(&html, "table.parcels"), Vec::<String>::new());
}
