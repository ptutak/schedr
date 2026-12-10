//! The Deployments page (M4.4b, decisions 128-129), and the Workers page's Master column.

use pretty_assertions::assert_eq;

use super::*;

use std::time::Duration;

use crate::deployments::{Asked, Level, UiSide, Wire, graph, pretty};

const LEADER: &str = "0190a0a0-0000-7000-8000-00000000000a";
const STANDBY: &str = "0190a0a0-0000-7000-8000-00000000000b";

fn master(id: &str, role: &str, process: &str, config: &Value) -> Value {
    json!({
        "master_id": id, "role": role, "process_id": process, "host": format!("host-{process}"),
        "schedr_version": "1.0.0", "config": config,
        "started_at": "2026-10-15T01:00:00Z", "heard_at": "2026-10-15T01:00:05Z"
    })
}

fn worker(id: &str, state: &str, master: Option<&str>, process: Option<&str>) -> Value {
    json!({
        "worker_id": id, "state": state, "schedr_version": "1.0.0", "master_id": master,
        "process_id": process, "config": process.map(|_| json!({"worker": {"slots": 2}}))
    })
}

/// A distributed deployment: a leader and a standby, two workers (one from an older agent,
/// which sent no process or configuration).
fn distributed() -> Value {
    let secret = json!({"database": {"url": "postgres://schedr:****@db:5432/schedr"}});
    json!({
        "webserver": {"process_id": "p-web", "host": "web-0", "schedr_version": "1.0.0",
                      "config": {"webserver": {"port": 8080}}},
        "masters": [master(LEADER, "leader", "p-m1", &secret),
                    master(STANDBY, "standby", "p-m2", &secret)],
        "workers": [worker("w1", "active", Some(LEADER), Some("p-w1")),
                    worker("w2", "disconnected", None, None)],
        "user": "anna"
    })
}

fn with_deployment(view: Value) -> Scripted {
    let mut etl = etl();
    etl.answers
        .insert("/api/v1/deployment".to_owned(), (200, view));
    etl
}

fn asked(name: &str, view: Value) -> Asked {
    Asked {
        name: name.to_owned(),
        proof: "token",
        answer: Ok(serde_json::from_value(view).unwrap()),
        took: Duration::from_millis(3),
        memory: None,
    }
}

fn side(process_id: &str) -> UiSide {
    UiSide {
        process_id: process_id.to_owned(),
        host: "ui-host".to_owned(),
        version: "1.0.0".to_owned(),
        user: "anna".to_owned(),
        config: json!({"ui": {"port": 8082, "docs_dir": null}}),
        now: "2026-12-04T12:00:00Z".parse().unwrap(),
        postman_stale: Duration::from_secs(120),
    }
}

fn standalone() -> Value {
    json!({
        "webserver": {"process_id": "p", "host": "h", "schedr_version": "1.0.0", "config": {}},
        "masters": [master(LEADER, "leader", "p", &json!({}))],
        "workers": [worker("standalone", "active", Some(LEADER), Some("p"))],
        "user": "anonymous"
    })
}

#[test]
fn in_standalone_the_ui_is_drawn_inside_the_one_process_with_no_lines_in_it() {
    let (graph, panels) = graph(&side("p"), &[asked("default", standalone())]);
    assert_eq!(graph.processes.len(), 1);
    assert_eq!(graph.frames.len(), 1);
    assert_eq!(graph.frames[0].title, "default");
    assert_eq!(
        graph
            .nodes
            .iter()
            .map(|n| (n.kind, n.anchor.as_str()))
            .collect::<Vec<_>>(),
        [
            ("ui", "node.ui"),
            ("webserver", "node.default.webserver"),
            ("master", &*format!("node.default.master.{LEADER}")),
            ("worker", "node.default.worker.standalone"),
        ]
    );
    // Stacked inside their process's rectangle, inside the deployment's frame.
    let (p, f) = (&graph.processes[0], &graph.frames[0]);
    assert!(graph.nodes.windows(2).all(|n| n[1].y > n[0].y));
    assert!(graph.nodes.iter().all(|n| n.x > p.x
        && n.y > p.y
        && n.y + crate::deployments::NODE_HEIGHT <= p.y + p.height));
    assert!(p.x > f.x && p.y > f.y && p.y + p.height <= f.y + f.height);
    // All in one process: no line.
    assert_eq!(graph.edges, []);
    assert_eq!(panels[0].anchor, "node.ui");
}

#[test]
fn a_distributed_deployment_is_drawn_in_rows_linked_by_database_and_grpc() {
    let mut view = distributed();
    view["workers"]
        .as_array_mut()
        .unwrap()
        .push(worker("w3", "lost", Some(STANDBY), Some("p-w3")));
    let (graph, _) = graph(&side("p-ui"), &[asked("etl", view)]);
    // The UI's own process on top, then the webserver's, the masters', the workers'.
    assert_eq!(
        graph
            .processes
            .iter()
            .map(|p| p.title.as_str())
            .collect::<Vec<_>>(),
        [
            "ui-host · p-ui",
            "web-0 · p-web",
            "host-p-m1 · p-m1",
            "host-p-m2 · p-m2",
            "process · p-w1",
            "process",
            "process · p-w3"
        ]
    );
    let y = |i: usize| graph.processes[i].y;
    assert!(y(0) < graph.frames[0].y);
    assert!(y(1) < y(2) && y(2) == y(3) && y(3) < y(4) && y(4) == y(5) && y(5) == y(6));
    assert_eq!(
        graph
            .edges
            .iter()
            .map(|e| (e.kind, e.dashed))
            .collect::<Vec<_>>(),
        [
            ("database", false),
            ("database", false),
            ("grpc", false),
            ("grpc", true),
        ]
    );
    // The UI linked to nothing (decision note 96).
    assert!(graph.edges.iter().all(|e| e.kind != "http"));
    assert!(
        graph.edges[3]
            .title
            .contains("w3 isn't connected to master 0000000b")
    );
    // Wide and tall enough for all of it.
    assert!(
        graph
            .processes
            .iter()
            .all(|p| p.x + p.width <= graph.width && p.y + p.height <= graph.height)
    );
}

#[test]
fn an_unreachable_deployment_is_a_red_webserver_and_the_ui_says_so() {
    let down = Asked {
        name: "ml".to_owned(),
        proof: "mTLS",
        answer: Err("connection refused".to_owned()),
        took: Duration::from_millis(5),
        memory: None,
    };
    let mut newer = distributed();
    newer["webserver"]["schedr_version"] = json!("9.9.9");
    let (graph, panels) = graph(&side(""), &[asked("etl", newer), down]);
    let ml = graph
        .nodes
        .iter()
        .find(|n| n.anchor == "node.ml.webserver")
        .unwrap();
    assert_eq!(ml.classes(), "box unreachable error");
    let ui = &graph.nodes[0];
    assert_eq!((ui.kind, ui.level), ("ui", Level::Error));
    assert_eq!(
        panels[0]
            .problems
            .iter()
            .map(|p| (p.error, p.message.as_str()))
            .collect::<Vec<_>>(),
        [
            (
                false,
                "`etl`'s webserver is version 9.9.9; this UI is 1.0.0"
            ),
            (true, "can't reach `ml`'s webserver: connection refused")
        ]
    );
    // No line from the UI to it (decision note 96): its webserver says it is unreachable.
    assert!(graph.edges.iter().all(|e| !e.title.contains("`ml`")));
    // Its frames side by side.
    assert!(graph.frames[1].x >= graph.frames[0].x + graph.frames[0].width);
}

#[test]
fn a_configuration_is_shown_as_toml_without_its_unset_values() {
    let config = json!({
        "ui": {"port": 8082, "docs_dir": null, "deployments": [{"name": "etl", "token_file": null}]},
        "log_level": "info",
        "database": {"url": "postgres://schedr:hunter2@db/schedr"}
    });
    let shown = pretty(&config);
    assert!(
        !shown.contains("null") && !shown.contains("docs_dir") && !shown.contains("token_file"),
        "{shown}"
    );
    assert!(!shown.contains("hunter2"), "{shown}");
    assert!(shown.contains("log_level = \"info\""), "{shown}");
    assert!(shown.contains("[ui]\nport = 8082"), "{shown}");
    assert!(
        shown.contains("[[ui.deployments]]\nname = \"etl\""),
        "{shown}"
    );
    // Not a table: JSON.
    assert_eq!(pretty(&json!([1, null])), "[\n  1\n]");
}

/// A UI with `etl` (a distributed deployment whose nodes have problems) and `ml` (down).
fn two_deployments() -> axum::Router {
    let mut view = distributed();
    view["workers"][0]["queues"] = json!(["default", "large"]);
    view["workers"][1]["problems"] = json!([{"error": false, "message": "disconnected: lost unless it comes back within its lease"}]);
    view["masters"][1]["problems"] =
        json!([{"error": true, "message": "a round failed: the database is gone"}]);
    let mut etl = with_deployment(view);
    // Every process's memory together over 24 h: 1 GiB, then 3 GiB now.
    etl.answers.insert(
        "/api/v1/metrics/memory?range=24h".to_owned(),
        (
            200,
            json!({
                "step_s": 360,
                "from": "2026-11-13T10:00:00Z",
                "to": "2026-11-14T10:00:00Z",
                "points": [
                    {"at": "2026-11-14T09:48:00Z", "resident": 1_073_741_824_u64},
                    {"at": "2026-11-14T09:54:00Z", "resident": 3_221_225_472_u64}
                ]
            }),
        ),
    );
    ui(vec![
        deployment("etl", etl),
        deployment(
            "ml",
            Scripted {
                down: true,
                ..Scripted::default()
            },
        ),
    ])
}

#[tokio::test]
async fn the_deployments_page_draws_everything_with_each_nodes_panel() {
    let app = two_deployments();
    let (status, html) = get(&app, "/deployments", &[]).await;
    assert_eq!(status, StatusCode::OK);
    let anchors = attrs(&html, "svg.deployment a.node", "href");
    assert_eq!(
        anchors,
        [
            "#node.ui".to_owned(),
            "#node.etl.webserver".to_owned(),
            format!("#node.etl.master.{LEADER}"),
            format!("#node.etl.master.{STANDBY}"),
            "#node.etl.worker.w1".to_owned(),
            "#node.etl.worker.w2".to_owned(),
            "#node.ml.webserver".to_owned(),
        ]
    );
    assert_eq!(
        attrs(&html, "svg.deployment rect.box", "class"),
        [
            "box error",
            "box",
            "box leader",
            "box standby error",
            "box active",
            "box disconnected warning",
            "box unreachable error",
        ]
    );
    assert_eq!(
        texts(&html, "svg.deployment text.mark"),
        ["×", "×", "!", "×"]
    );
    assert_eq!(
        texts(&html, "svg.deployment text.frame-label"),
        ["etl", "ml"]
    );
    assert!(texts(&html, "svg.deployment text.sub").contains(&"queues: default, large".to_owned()));
    // Each node's panel, shown when its node is clicked (the URL's target).
    assert_eq!(
        attrs(&html, "section.node-config", "id"),
        [
            "node.ui",
            "node.etl.webserver",
            &*format!("node.etl.master.{LEADER}"),
            &*format!("node.etl.master.{STANDBY}"),
            "node.etl.worker.w1",
            "node.etl.worker.w2",
            "node.ml.webserver",
        ]
    );
    let problems = texts(&html, "section.node-config ul.problems li");
    assert!(
        problems.contains(&"Error: a round failed: the database is gone".to_owned()),
        "{problems:?}"
    );
    assert!(
        problems.contains(
            &"Warning: disconnected: lost unless it comes back within its lease".to_owned()
        )
    );
    let configs = texts(&html, "section.node-config pre.config");
    assert!(
        configs
            .iter()
            .any(|c| c.contains("url = \"postgres://schedr:****@db:5432/schedr\"")),
        "{configs:?}"
    );
    assert!(
        configs
            .iter()
            .any(|c| c.contains("[webserver]\nport = 8080")),
        "{configs:?}"
    );
    assert_eq!(
        texts(&html, "section.node-config .empty"),
        ["It sent no configuration (an older agent)."]
    );
}

#[tokio::test]
async fn the_ui_and_webserver_panels_say_how_the_ui_reaches_each_deployment() {
    let app = two_deployments();
    let (_, html) = get(&app, "/deployments", &[]).await;
    // The UI's panel: who is signed in, its version, its connections.
    let ui_facts = texts(&html, "section[id='node.ui'] dl.facts dd");
    assert_eq!(ui_facts[..2], ["anonymous", env!("CARGO_PKG_VERSION")]);
    let etl = texts(
        &html,
        "section[id='node.ui'] table.connections tbody tr:first-child td",
    );
    assert_eq!(etl[0], "etl");
    assert_eq!(etl[3], "none");
    assert_eq!(etl[4], "anna");
    assert!(etl[2].ends_with(" ms"));
    assert_eq!(
        attrs(&html, "section[id='node.ui'] table.connections a", "href"),
        ["#node.etl.webserver", "#node.ml.webserver"]
    );
    assert!(
        texts(&html, "section[id='node.ui'] table.connections .error")[0]
            .starts_with("Unreachable: ")
    );
    // The webserver's: who it took the UI's requests as.
    let web: Vec<String> = texts(&html, "section[id='node.etl.webserver'] dl.facts dd");
    assert!(web.contains(&"anna".to_owned()), "{web:?}");
    // Live with the workers, and read again every 15 s for the masters, whose heartbeats
    // send no event (a takeover, a new or a gone master, their problems).
    assert_eq!(attrs(&html, "#live", "hx-get"), ["/deployments"]);
    assert_eq!(
        attrs(&html, "#live", "hx-trigger"),
        ["live:change, every 15s"]
    );
    // An open panel stays open across a refresh, the page not moved (marked again, not
    // navigated to; the browser test checks it).
    assert!(html.contains("document.addEventListener(\"htmx:afterSettle\", show)"));
    assert!(!html.contains("location.replace"));
    // In the navigation, in its place; the Config page and each deployment's page are gone.
    assert_eq!(
        texts(&html, "header nav a")[..8],
        [
            "DAGs",
            "Runs",
            "Deployments",
            "Metrics",
            "Extensions",
            "Workers",
            "Connections",
            "Import errors"
        ]
    );
    for gone in ["/config", "/deployments/etl"] {
        let (status, _) = get(&app, gone, &[]).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{gone}");
    }
}

#[tokio::test]
async fn no_secret_a_node_sent_in_clear_is_shown() {
    // The user's requirement (2026-10-31): a secret, a database URL's password first, is never
    // shown in clear. Each node masks its own; one that didn't (an older or altered node) is
    // masked here again.
    let mut view = distributed();
    view["masters"][0]["config"] = json!({"database": {"url": "postgres://schedr:hunter2@db:5432/schedr?sslpassword=hunter2"}});
    view["workers"][0]["config"] = json!({"worker": {"api_token": "hunter2"}});
    view["webserver"]["config"] = json!({"webserver": {"secret": "hunter2"}});
    let app = router(Ui {
        deployments: vec![deployment("etl", with_deployment(view))],
        postmen: Vec::new(),
        docs_dir: None,
        timings: crate::live::UiTimings::default(),
        auth: schedr_api::auth::Auth::default(),
        config: json!({"ui": {"deployments": [{"url": "https://u:hunter2@etl:8443"}]}}),
        process_id: String::new(),
        host: String::new(),
    });
    let (status, html) = get(&app, "/deployments", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!html.contains("hunter2"), "{html}");
    assert!(html.contains("postgres://schedr:****@db:5432/schedr"));
}

#[tokio::test]
async fn the_workers_page_shows_each_ones_master_and_the_dialogs_name_them() {
    let mut etl = etl();
    let mut w1 = super::actions::worker("w1", "active", false, &json!([]));
    w1["master_id"] = json!(LEADER);
    let mut w2 = super::actions::worker("w2", "disconnected", false, &json!([]));
    w2["master_id"] = json!(STANDBY);
    let w3 = super::actions::worker("w3", "active", false, &json!([]));
    etl.answers.insert(
        "/api/v1/workers".to_owned(),
        (200, json!({"workers": [w1, w2, w3]})),
    );
    let app = ui(vec![deployment("etl", etl)]);
    let (_, html) = get(&app, "/workers", &[]).await;
    assert_eq!(
        attrs(&html, "table.workers td a", "href"),
        [
            format!("/deployments#node.etl.master.{LEADER}"),
            format!("/deployments#node.etl.master.{STANDBY}"),
        ]
    );
    assert_eq!(texts(&html, "table.workers td a"), ["0000000a", "0000000b"]);
    // The last one a disconnected worker was registered with: greyed.
    assert_eq!(attrs(&html, "table.workers td a.stale", "href").len(), 1);
    // Drain names the deployment and the master, and what holds across a takeover.
    let dialogs = texts(&html, "dialog p");
    assert!(
        dialogs[0].contains("Deployment etl's leading master applies it (the worker is registered with master 0000000a)"),
        "{dialogs:?}"
    );
    assert!(dialogs[0].contains("a takeover by another master"));
    assert_eq!(texts(&html, "dialog h3")[0], "Drain worker w1 of etl?");
}

#[test]
fn masters_made_together_get_different_short_ids() {
    // UUIDv7s begin with their time: two masters started within a minute share 8 characters.
    assert_eq!(&LEADER[..8], &STANDBY[..8]);
    assert_ne!(
        crate::deployments::short(LEADER),
        crate::deployments::short(STANDBY)
    );
    let a = uuid::Uuid::now_v7().to_string();
    let b = uuid::Uuid::now_v7().to_string();
    assert_ne!(crate::deployments::short(&a), crate::deployments::short(&b));
}

#[test]
fn no_two_nodes_share_an_anchor_whatever_their_names() {
    // Codex's review of the Deployments batch: `prod`'s worker `a-webserver` and
    // `prod-worker-a`'s webserver were both `node-prod-worker-a-webserver`.
    let mut prod = distributed();
    prod["workers"][0]["worker_id"] = json!("a-webserver");
    prod["workers"][1]["worker_id"] = json!("a.b/c");
    let (graph, panels) = graph(
        &side(""),
        &[asked("prod", prod), asked("prod-worker-a", distributed())],
    );
    let anchors: std::collections::BTreeSet<&str> =
        panels.iter().map(|p| p.anchor.as_str()).collect();
    assert_eq!(anchors.len(), panels.len(), "{anchors:?}");
    assert!(anchors.contains("node.prod.worker.a-webserver"));
    assert!(anchors.contains("node.prod-worker-a.webserver"));
    assert!(anchors.contains("node.prod.worker.a%2Eb%2Fc"));
    // Each line found both of its ends: 4 database, 2 gRPC.
    assert_eq!(graph.edges.len(), 6);
}

#[tokio::test]
async fn a_problem_an_older_webserver_sent_in_clear_is_masked() {
    let mut view = distributed();
    view["masters"][0]["problems"] =
        json!([{"error": true, "message": "a round failed: postgres://u:hunter2@db/s"}]);
    let app = ui(vec![deployment("etl", with_deployment(view))]);
    let (_, html) = get(&app, "/deployments", &[]).await;
    assert!(!html.contains("hunter2"), "{html}");
    assert!(html.contains("a round failed: postgres://u:****@db/s"));
}

#[test]
fn the_status_block_counts_each_deployments_masters_workers_slots_problems_and_versions() {
    // Decision 462: a line per deployment, in their order.
    use crate::deployments::status;
    let mut etl = distributed();
    etl["workers"][0]["slots"] = json!(8);
    etl["workers"][0]["running"] = json!(3);
    let workers = etl["workers"].as_array_mut().unwrap();
    // A draining worker's slots aren't offered; a lost one's version is no longer run.
    let mut draining = worker("w4", "draining", Some(LEADER), Some("p-w4"));
    draining["slots"] = json!(4);
    draining["running"] = json!(1);
    workers.push(draining);
    let mut lost = worker("w3", "lost", None, None);
    lost["schedr_version"] = json!("0.9.0");
    lost["problems"] = json!([{"error": true, "message": "lost: it stopped answering"}]);
    workers.push(lost);
    etl["workers"][1]["problems"] =
        json!([{"error": false, "message": "disconnected: lost unless it comes back"}]);
    etl["masters"][1]["problems"] =
        json!([{"error": true, "message": "a round failed: postgres://u:hunter2@db/s"}]);
    let rows = status(&[asked("etl", etl)], side("").now);
    let row = &rows[0];
    assert_eq!((row.leaders, row.standbys, row.leaderless()), (1, 1, false));
    assert_eq!(
        row.workers,
        [
            ("active", 1),
            ("draining", 1),
            ("disconnected", 1),
            ("lost", 1)
        ]
    );
    assert_eq!((row.running, row.slots), (3, 8), "active workers only");
    assert_eq!((row.errors(), row.warnings()), (2, 1));
    assert_eq!(
        row.problems
            .iter()
            .map(|p| (
                p.error,
                p.node.as_str(),
                p.message.as_str(),
                p.href.as_str()
            ))
            .collect::<Vec<_>>(),
        [
            (
                true,
                "master 0000000b",
                "a round failed: postgres://u:****@db/s",
                &*format!("#node.etl.master.{STANDBY}")
            ),
            (
                true,
                "worker w3",
                "lost: it stopped answering",
                "#node.etl.worker.w3"
            ),
            (
                false,
                "worker w2",
                "disconnected: lost unless it comes back",
                "#node.etl.worker.w2"
            ),
        ],
        "errors first, masked, each opening its node's panel"
    );
    assert_eq!(row.versions, [("1.0.0".to_owned(), 6)]);
    assert!(!row.mixed(), "the lost worker's 0.9.0 isn't run any more");
}

#[test]
fn the_status_block_warns_of_no_leader_mixed_versions_and_an_unreachable_deployment() {
    use crate::deployments::status;
    let mut etl = distributed();
    etl["masters"][0]["role"] = json!("standby");
    etl["workers"][0]["schedr_version"] = json!("1.1.0");
    // An older webserver sends no slots: counted as none.
    let down = Asked {
        name: "ml".to_owned(),
        proof: "mTLS",
        answer: Err("connection refused".to_owned()),
        took: Duration::from_millis(1500),
        memory: None,
    };
    let rows = status(&[asked("etl", etl), down], side("").now);
    assert!(rows[0].leaderless());
    assert_eq!((rows[0].running, rows[0].slots), (0, 0));
    assert!(rows[0].mixed());
    assert_eq!(
        rows[0].versions,
        [("1.0.0".to_owned(), 4), ("1.1.0".to_owned(), 1)]
    );
    assert_eq!(rows[1].unreachable.as_deref(), Some("connection refused"));
    assert_eq!(rows[1].took, "1500 ms");
    assert!(!rows[1].leaderless(), "not known: not said");
    assert_eq!(rows[1].href, "#node.ml.webserver");
}

#[tokio::test]
async fn the_deployments_page_shows_the_status_block_above_the_graph() {
    let app = two_deployments();
    let (_, html) = get(&app, "/deployments", &[]).await;
    assert!(
        html.find("status-block").unwrap() < html.find("svg class=\"deployment\"").unwrap(),
        "above the graph"
    );
    let cells = texts(&html, "table.status-block tbody tr:first-child td");
    assert_eq!(cells[0], "etl");
    assert_eq!(cells[1], "1 leading · 1 standing by");
    assert_eq!(cells[2], "1 active · 1 disconnected");
    assert_eq!(cells[3], "0 / 0");
    // Memory now, tasks included, with its sparkline, linking to the Metrics page.
    assert!(cells[4].starts_with("3.0 GiB"), "{}", cells[4]);
    assert_eq!(
        attrs(&html, "table.status-block td.status-memory a", "href"),
        ["/metrics?deployment=etl"]
    );
    assert!(html.contains(r#"<svg class="sparkline""#));
    assert!(cells[5].starts_with("1 error · 1 warning"), "{}", cells[5]);
    assert_eq!(
        attrs(&html, "table.status-block .status-problems a", "href"),
        [
            format!("#node.etl.master.{STANDBY}"),
            "#node.etl.worker.w2".to_owned()
        ]
    );
    assert_eq!(cells[6], "1.0.0");
    let down = texts(&html, "table.status-block tbody tr:nth-child(2) td");
    assert_eq!(down[0], "ml");
    assert!(down[1].starts_with("Unreachable: "), "{}", down[1]);
    assert!(down[1].contains("gave up after"), "{}", down[1]);
}

#[tokio::test]
async fn the_status_blocks_no_leader_and_mixed_versions_are_marked() {
    let mut view = distributed();
    view["masters"][0]["role"] = json!("standby");
    view["workers"][0]["schedr_version"] = json!("1.1.0");
    let app = ui(vec![deployment("etl", with_deployment(view))]);
    let (_, html) = get(&app, "/deployments", &[]).await;
    assert_eq!(
        texts(&html, "table.status-block td.error"),
        ["no leader · 2 standing by"]
    );
    assert_eq!(
        texts(&html, "table.status-block td.mono"),
        ["mixed 1.0.0 (4), 1.1.0 (1)"]
    );
}

/// A deployment fetched by `postmen` (id, copy, federation), each with a report from that copy
/// received at `received`, addressed to `to`, its buses `buses` (kind, broker, prefix).
fn fetched(
    to: &str,
    postmen: &[(&str, &str, &str)],
    received: &str,
    buses: &[(&str, &str, &str)],
    counts: &Value,
) -> Value {
    let mut view = standalone();
    view["postmen"] = postmen
        .iter()
        .map(|(id, copy, fed)| {
            json!({"postman": id, "holder": copy, "federation": fed, "version": "1.4.0",
                   "seen_at": received})
        })
        .collect();
    let listening: Vec<Value> = ["eu", "us", "asia"]
        .iter()
        .map(|d| json!({"deployment": d, "listening": [{"listened": "orders.", "messages": ["anyone"]}]}))
        .collect();
    view["postman_reports"] = postmen
        .iter()
        .map(|(id, copy, fed)| {
            json!({"postman": id, "copy": copy, "received_at": received, "federation": fed,
                   "version": "1.4.0", "report": {
                "to": to, "deployments": [to],
                "buses": buses.iter().map(|(kind, broker, prefix)| json!({
                    "name": kind, "kind": kind, "brokers": [broker], "prefix": prefix}))
                    .collect::<Vec<_>>(),
                "peers": [{"name": "globex", "fingerprints": ["ab12cd34"]}],
                // One copy's report names every deployment it serves.
                "listening": listening,
                "counts": counts, "unverified": []}})
        })
        .collect();
    view
}

/// Decision notes 94 and 96: buses along the top, a bus its kind, brokers and prefix; each
/// deployment hanging off them by its postman's wire; a federation's deployments in its block;
/// a postman without a bus joining its own; the majority's buses, one differing warned; fan
/// marks; the counts of a stale copy left out; a peer not heard from warned.
#[test]
fn the_postmen_draw_buses_wires_and_federations() {
    let kafka = ("kafka", "k:9092", "schedr-");
    let other_prefix = ("kafka", "k:9092", "acme-");
    let now = "2026-12-04T12:00:00Z";
    let sent =
        json!([{"name": "orders.paid", "from_deployment": "eu", "taken": 4, "delivered": 0}]);
    let none = json!([]);
    let deployments = [
        asked(
            "eu",
            fetched("eu", &[("p1", "c1", "acme")], now, &[kafka], &sent),
        ),
        asked(
            "us",
            fetched("us", &[("p1", "c1", "acme")], now, &[kafka], &none),
        ),
        // The minority: another prefix is another bus.
        asked(
            "asia",
            fetched("asia", &[("p1", "c1", "acme")], now, &[other_prefix], &none),
        ),
        asked(
            "lab",
            fetched("lab", &[("p2", "c9", "globex")], now, &[], &none),
        ),
        asked("solo", standalone()),
    ];
    let (graph, panels) = graph(&side(""), &deployments);
    // One bus line: the majority's; p2 has none and gets its own thin line.
    let buses: Vec<&str> = graph.buses.iter().map(|b| b.title.as_str()).collect();
    assert_eq!(buses, ["kafka k:9092 · schedr-"]);
    let frame = |name: &str| graph.frames.iter().find(|f| f.title == name).unwrap();
    let blocks: Vec<&str> = graph.blocks.iter().map(|b| b.title.as_str()).collect();
    assert_eq!(blocks, ["acme", "globex"]);
    let acme = &graph.blocks[0];
    for name in ["eu", "us", "asia"] {
        let f = frame(name);
        assert!(
            f.x > acme.x && f.x + f.width < acme.x + acme.width,
            "{name} in acme"
        );
    }
    assert!(
        frame("solo").x > graph.blocks[1].x + graph.blocks[1].width,
        "no federation last"
    );
    // A wire from the bus into each of p1's deployments, labelled once; p2's own line.
    let p1: Vec<&Wire> = graph.wires.iter().filter(|w| w.label == "p1").collect();
    assert_eq!(p1.len(), 3);
    assert!(p1.iter().all(|w| w.label_at.is_some() && !w.own_line));
    assert!(graph.buses[0].y < frame("eu").y);
    let p2: Vec<&Wire> = graph.wires.iter().filter(|w| w.label == "p2").collect();
    assert_eq!(p2.iter().filter(|w| w.own_line).count(), 1);
    assert!(p2.iter().all(|w| w.anchor == "postman.p2"));
    // The bus thicker than a wire is the stylesheet's; here, fan marks and the panel.
    assert_eq!(frame("eu").marks, "⇣ in ⇡ out");
    assert_eq!(frame("us").marks, "⇣ in");
    assert_eq!(frame("solo").marks, "");
    let panel = panels.iter().find(|p| p.anchor == "postman.p1").unwrap();
    assert_eq!(panel.title, "Postman p1 · acme");
    let messages: Vec<&str> = panel.problems.iter().map(|p| p.message.as_str()).collect();
    assert!(
        messages
            .iter()
            .any(|m| m.contains("`asia` has postman p1 on buses [kafka k:9092 · acme-]")),
        "{messages:?}"
    );
    assert!(
        messages.iter().any(|m| m.contains("trusted peer `globex`")),
        "{messages:?}"
    );
    assert!(
        panel
            .facts
            .iter()
            .any(|(k, v)| k == "Last hour · orders.paid" && v == "taken 4 · delivered 0")
    );
    assert!(p1.iter().all(|w| w.level == Level::Warning));
}

/// Decision note 94: a copy's report older than the stale age is shown stale, its counts left
/// out; decision note 83: an outbox's oldest message over an hour warns on its webserver.
#[test]
fn a_stale_report_is_left_out_and_an_old_outbox_warned() {
    let sent = json!([{"name": "paid", "from_deployment": "eu", "taken": 4, "delivered": 0}]);
    let mut eu = fetched(
        "eu",
        &[("p1", "c1", "acme")],
        "2026-12-04T11:50:00Z",
        &[],
        &sent,
    );
    eu["outbox_oldest"] = json!("2026-12-04T10:30:00Z");
    let eu_again = eu.clone();
    let (graph, panels) = graph(&side(""), &[asked("eu", eu)]);
    let panel = panels.iter().find(|p| p.anchor == "postman.p1").unwrap();
    assert!(panel.problems.iter().any(|p| p.message.contains("stale")));
    assert!(!panel.facts.iter().any(|(k, _)| k.starts_with("Last hour")));
    assert_eq!(
        graph.frames[0].marks, "",
        "a stale report says nothing of now"
    );
    let ws = panels
        .iter()
        .find(|p| p.anchor == "node.eu.webserver")
        .unwrap();
    assert!(
        ws.problems[0].message.contains("waited 90 min"),
        "{:?}",
        ws.problems
    );
    let node = graph
        .nodes
        .iter()
        .find(|n| n.anchor == "node.eu.webserver")
        .unwrap();
    assert_eq!(node.level, Level::Warning);
    // The Status block says it too (agy's review of M5.4f).
    let rows = crate::deployments::status(&[asked("eu", eu_again)], side("").now);
    let said: Vec<_> = rows[0]
        .problems
        .iter()
        .map(|p| (p.node.as_str(), p.href.as_str()))
        .collect();
    assert_eq!(said, [("webserver", "#node.eu.webserver")]);
    assert!(rows[0].problems[0].message.contains("waited 90 min"));
}

/// agy's review of M5.4f: a stale copy beside a fresh one (a restarted postman) is said, not
/// warned; the buses are voted on by the fresh reports, a deployment whose report went stale
/// on another bus outvoting no one.
#[test]
fn a_restarted_copy_isnt_warned_and_stale_reports_dont_vote() {
    let kafka = ("kafka", "k:9092", "schedr-");
    let old_bus = ("rabbitmq", "mq:5672/", "schedr-");
    let none = json!([]);
    let fresh = "2026-12-04T11:59:50Z";
    let stale = "2026-12-04T11:30:00Z";
    let mut eu = fetched("eu", &[("p1", "c2", "acme")], fresh, &[kafka], &none);
    // The copy before the restart, on the bus it used then.
    let before = fetched("eu", &[("p1", "c1", "acme")], stale, &[old_bus], &none);
    eu["postman_reports"]
        .as_array_mut()
        .unwrap()
        .push(before["postman_reports"][0].clone());
    let gone = |name: &str| fetched(name, &[("p1", "c1", "acme")], stale, &[old_bus], &none);
    let deployments = [
        asked("eu", eu),
        asked("old-1", gone("old-1")),
        asked("old-2", gone("old-2")),
    ];
    let (graph, panels) = graph(&side(""), &deployments);
    let panel = panels.iter().find(|p| p.anchor == "postman.p1").unwrap();
    let messages: Vec<&str> = panel.problems.iter().map(|p| p.message.as_str()).collect();
    assert!(
        !messages.iter().any(|m| m.contains("stale")),
        "{messages:?}"
    );
    let buses: Vec<&str> = graph.buses.iter().map(|b| b.title.as_str()).collect();
    assert_eq!(
        buses,
        ["kafka k:9092 · schedr-"],
        "eu's fresh report decides"
    );
    assert!(
        panel
            .facts
            .iter()
            .any(|(k, v)| k == "Copy c1" && v.contains("stale"))
    );
}

/// agy's second review of M5.4f: a long postman ID's label runs up its wire between the last
/// bus line and the frame, never across a line nor off the graph; one without a bus is
/// labelled once, its label within the graph.
#[test]
fn long_postman_ids_fit_between_the_buses_and_the_frames() {
    let kafka = ("kafka", "k:9092", "schedr-");
    let none = json!([]);
    let long = "acme-postman-in-the-eu-region";
    let deployments = [
        asked(
            "eu",
            fetched(
                "eu",
                &[(long, "c1", "acme")],
                "2026-12-04T11:59:50Z",
                &[kafka],
                &none,
            ),
        ),
        asked(
            "lab",
            fetched(
                "lab",
                &[("globex-postman-of-the-lab", "c9", "globex")],
                "2026-12-04T11:59:50Z",
                &[],
                &none,
            ),
        ),
    ];
    let (graph, _) = graph(&side("p-ui"), &deployments);
    let bus_bottom = graph.buses[0].y + 3;
    let eu = graph.frames.iter().find(|f| f.title == "eu").unwrap();
    let wire = graph
        .wires
        .iter()
        .find(|w| w.label_at.is_some() && !w.own_line)
        .unwrap();
    let (_, y) = wire.label_at.unwrap();
    let chars = u32::try_from(wire.label.chars().count()).unwrap();
    assert_eq!(wire.label.chars().count(), 24, "cut: {}", wire.label);
    assert!(
        y - chars * 7 > bus_bottom,
        "{y} - {chars}×7 crosses the bus at {bus_bottom}"
    );
    assert!(y < eu.y);
    let lab: Vec<&Wire> = graph
        .wires
        .iter()
        .filter(|w| w.anchor.contains("globex"))
        .filter(|w| w.label_at.is_some())
        .collect();
    assert_eq!(lab.len(), 1, "labelled once, on its own line");
    let (x, _) = lab[0].label_at.unwrap();
    assert!(x + u32::try_from(lab[0].label.chars().count()).unwrap() * 7 <= graph.width);
}

/// agy's second review of M5.4f: two fresh copies of one postman on different buses are warned
/// about, whichever reported last; the postman's version is its newest fetch's.
#[test]
fn copies_apart_are_warned_and_the_newest_version_shown() {
    let k1 = ("kafka", "k1:9092", "schedr-");
    let k2 = ("kafka", "k2:9092", "schedr-");
    let none = json!([]);
    let mut eu = fetched(
        "eu",
        &[("p1", "c1", "acme")],
        "2026-12-04T11:59:40Z",
        &[k1],
        &none,
    );
    let other = fetched(
        "eu",
        &[("p1", "c2", "acme")],
        "2026-12-04T11:59:50Z",
        &[k2],
        &none,
    );
    eu["postman_reports"]
        .as_array_mut()
        .unwrap()
        .push(other["postman_reports"][0].clone());
    eu["postmen"][0]["version"] = json!("1.5.0");
    let mut old = fetched(
        "old",
        &[("p1", "c1", "acme")],
        "2026-12-01T00:00:00Z",
        &[k1],
        &none,
    );
    old["postmen"][0]["version"] = json!("1.4.0");
    old["postman_reports"] = json!([]);
    let (_, panels) = graph(&side(""), &[asked("eu", eu), asked("old", old)]);
    let panel = panels.iter().find(|p| p.anchor == "postman.p1").unwrap();
    let messages: Vec<&str> = panel.problems.iter().map(|p| p.message.as_str()).collect();
    assert!(
        messages
            .iter()
            .any(|m| m.contains("copy c1 of postman p1 is on buses [kafka k1:9092")),
        "{messages:?}"
    );
    assert!(
        panel
            .facts
            .iter()
            .any(|(k, v)| k == "Version" && v == "1.5.0"),
        "{:?}",
        panel.facts
    );
}

/// agy's third review of M5.4f: a deployment's federation is its newest fetch's: a postman it
/// left, its lease row kept and its ID first in order, names none.
#[test]
fn a_deployments_federation_is_its_newest_postmans() {
    let none = json!([]);
    let mut eu = fetched(
        "eu",
        &[("a-old", "c1", "acme")],
        "2026-12-01T00:00:00Z",
        &[],
        &none,
    );
    let now = fetched(
        "eu",
        &[("z-new", "c2", "globex")],
        "2026-12-04T11:59:50Z",
        &[],
        &none,
    );
    eu["postmen"]
        .as_array_mut()
        .unwrap()
        .push(now["postmen"][0].clone());
    let (graph, _) = graph(&side(""), &[asked("eu", eu)]);
    let blocks: Vec<&str> = graph.blocks.iter().map(|b| b.title.as_str()).collect();
    assert_eq!(blocks, ["globex"]);
}

/// Decision note 98: federations trusting each other both ways, as the reports show, sit in one
/// outline; trust on one side only is warned about on the trusting postman, and no outline.
#[test]
fn federations_trusting_both_ways_share_an_outline_and_one_way_is_warned() {
    let kafka = ("kafka", "k:9092", "schedr-");
    let now = "2026-12-04T12:00:00Z";
    let none = json!([]);
    // Every report trusts globex; globex's own trusts `back`.
    let with = |back: Value| {
        let mut lab = fetched("lab", &[("p2", "c9", "globex")], now, &[kafka], &none);
        lab["postman_reports"][0]["report"]["peers"] = back;
        [
            asked(
                "eu",
                fetched("eu", &[("p1", "c1", "acme")], now, &[kafka], &none),
            ),
            asked("lab", lab),
        ]
    };
    let (one_way, panels) = graph(&side(""), &with(json!([])));
    assert!(one_way.outlines.is_empty(), "one way only");
    let p1 = panels.iter().find(|p| p.anchor == "postman.p1").unwrap();
    assert!(
        p1.problems.iter().any(|p| p
            .message
            .contains("`acme` trusts `globex`, but `globex`'s postmen don't trust `acme`")),
        "{:?}",
        p1.problems
    );
    let (both, panels) = graph(
        &side(""),
        &with(json!([{"name": "acme", "fingerprints": ["ee11"]}])),
    );
    assert_eq!(both.outlines.len(), 1);
    let outline = &both.outlines[0];
    assert_eq!(outline.title, "trust both ways: acme, globex");
    for block in &both.blocks {
        assert!(
            outline.x <= block.x
                && block.x + block.width <= outline.x + outline.width
                && outline.y <= block.y
                && block.y + block.height <= outline.y + outline.height,
            "{} inside",
            block.title
        );
    }
    let p1 = panels.iter().find(|p| p.anchor == "postman.p1").unwrap();
    assert!(
        !p1.problems
            .iter()
            .any(|p| p.message.contains("don't trust")),
        "{:?}",
        p1.problems
    );
}

/// Decision note 98 (the user): one broker's buses (its prefixes) in one band named by it, each
/// line labelled with its prefix; another broker a band of its own.
#[test]
fn one_brokers_buses_sit_in_its_band_each_line_its_prefix() {
    let now = "2026-12-04T12:00:00Z";
    let none = json!([]);
    let deployments = [
        asked(
            "eu",
            fetched(
                "eu",
                &[("p1", "c1", "acme")],
                now,
                &[("kafka", "k:9092", "acme-")],
                &none,
            ),
        ),
        asked(
            "lab",
            fetched(
                "lab",
                &[("p2", "c9", "globex")],
                now,
                &[
                    ("kafka", "k:9092", "globex-"),
                    ("rabbitmq", "r:5672", "schedr-"),
                ],
                &none,
            ),
        ),
    ];
    let (graph, _) = graph(&side(""), &deployments);
    let bands: Vec<&str> = graph.bands.iter().map(|b| b.title.as_str()).collect();
    assert_eq!(bands, ["kafka k:9092", "rabbitmq r:5672"]);
    let labels: Vec<&str> = graph.buses.iter().map(|b| b.label.as_str()).collect();
    assert_eq!(labels, ["acme-", "globex-", "schedr-"]);
    for (bus, band) in graph.buses.iter().zip([0, 0, 1]) {
        let b = &graph.bands[band];
        assert!(
            b.y < bus.y && bus.y < b.y + b.height && b.x <= bus.x1 && bus.x2 <= b.x + b.width,
            "{} in {}",
            bus.label,
            b.title
        );
    }
}

/// Codex's fourth round on decision note 98: a broker named by long addresses: its band's label
/// cut, the band as wide as the label, the graph as wide as the band.
#[test]
fn a_long_brokers_band_label_is_cut_and_fits_the_graph() {
    let now = "2026-12-04T12:00:00Z";
    let none = json!([]);
    let brokers = "kafka-0.kafka-headless.production.svc.cluster.local:9092,kafka-1.kafka-headless.production.svc.cluster.local:9092";
    let deployments = [asked(
        "eu",
        fetched(
            "eu",
            &[("p1", "c1", "acme")],
            now,
            &[("kafka", brokers, "acme-")],
            &none,
        ),
    )];
    let (graph, _) = graph(&side(""), &deployments);
    let band = &graph.bands[0];
    assert_eq!(band.label.chars().count(), 60);
    assert!(band.label.ends_with('…'));
    assert!(band.width >= crate::postman_map::band_label_width(&band.label));
    assert!(
        band.x + band.width <= graph.width,
        "{} past {}",
        band.x + band.width,
        graph.width
    );
}

/// The user, 2026-12-05 (the panel's chart blinked at each refresh): its element kept across
/// refreshes by an id htmx can find with a CSS selector (no dots), one per node.
#[test]
fn a_node_panels_chart_id_is_a_plain_css_id() {
    use crate::deployments::chart_id;
    let id = chart_id("node.s1.webserver", "deployment=s1&process=a");
    assert_eq!(
        id,
        "chart-6e6f64652e73312e7765627365727665720064657\
         06c6f796d656e743d73312670726f636573733d61"
            .replace(char::is_whitespace, "")
    );
    assert!(id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'));
    assert_ne!(id, chart_id("node.s1.master", "deployment=s1&process=a"));
    // A restart, another process: another chart, never the old one kept (Codex's review).
    assert_ne!(id, chart_id("node.s1.webserver", "deployment=s1&process=b"));
}

/// `parcels/depots/page`: each deployment's depots, a row per DAG reading one, with its
/// copies and the run holding each held one; none shown when no deployment has a depot.
#[tokio::test]
async fn the_deployments_page_lists_each_deployments_depots() {
    let mut etl = with_deployment(distributed());
    etl.answers.insert(
        "/api/v1/depots".to_owned(),
        (
            200,
            json!([{"depot": "orders", "read_by": "at_least_one", "readers": [
                {"dag": "intake", "read_by": "at_least_one", "waiting": 2, "unread": 5, "held": [
                    {"parcel": "p1", "sender": "acme-us/prod-us", "run": "r1"}]},
                {"dag": "audit", "read_by": "at_least_one", "waiting": 0, "unread": 0,
                 "held": []}]}]),
        ),
    );
    let app = ui(vec![deployment("etl", etl)]);
    let (_, html) = get(&app, "/deployments", &[]).await;
    let rows = texts(&html, "table.depots tbody tr td:nth-child(4)");
    assert_eq!(rows, ["intake", "audit"]);
    assert_eq!(
        texts(&html, "table.depots tbody tr:first-child td:nth-child(3)"),
        ["at least one"]
    );
    assert_eq!(
        attrs(&html, "table.depots .held a", "href"),
        ["/d/etl/runs/r1"]
    );
    assert_eq!(
        texts(&html, "table.depots .warning-text"),
        Vec::<String>::new(),
        "readers agree: no problem shown"
    );
    let app = ui(vec![deployment("etl", with_deployment(distributed()))]);
    let (_, html) = get(&app, "/deployments", &[]).await;
    assert_eq!(texts(&html, "table.depots"), Vec::<String>::new());
}

/// Decision note 124: a depot whose readers declare different read rules (in parses not
/// checked against each other) shows it on each reader's row, the depot read `all`.
#[tokio::test]
async fn a_depot_whose_readers_disagree_shows_it() {
    let mut etl = with_deployment(distributed());
    etl.answers.insert(
        "/api/v1/depots".to_owned(),
        (
            200,
            json!([{"depot": "orders", "read_by": "all", "readers": [
                {"dag": "intake", "read_by": "at_least_one", "waiting": 0, "unread": 0, "held": []},
                {"dag": "audit", "read_by": "all", "waiting": 0, "unread": 0, "held": []}]}]),
        ),
    );
    let app = ui(vec![deployment("etl", etl)]);
    let (_, html) = get(&app, "/deployments", &[]).await;
    assert_eq!(
        texts(&html, "table.depots .warning-text"),
        [
            "(readers disagree: this DAG declares at least one)",
            "(readers disagree: this DAG declares all)"
        ]
    );
}
