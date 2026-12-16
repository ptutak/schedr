//! A standby master, a deployment's view, and one UI over a federation.

use super::*;

#[test]
fn a_second_master_waits_as_a_standby_and_takes_over_when_the_first_dies() {
    // One master per database (2.10): the lease, renewed by one statement, works through any
    // pooler; a second master waits, and takes over once the first's lease expires.
    let mut cluster = Cluster::new(Some(postgres_database()), "100ms");
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    // The harness's lease (6 s) and query timeout (2 s, the pool's acquire timeout too): 1 s
    // gave up at the master's start under the suite's I/O stall (B247), and a longer one would
    // make the master's lead outlast the harness's 5 s worker lease.
    cluster.start("master");
    cluster.start("webserver");
    cluster.wait("the first master to lead", || {
        cluster.ops_get("master", "/readyz") == (200, "ok\n".to_owned())
    });
    // A command is decided: some master leads.
    let decided = |cluster: &Cluster| {
        let (code, _, err) = cluster.cli(&["workers", "drain", "ghost"]);
        code != 0 && err.contains("rejected")
    };
    assert!(decided(&cluster), "{}", cluster.logs());
    // Its own port (the cluster gives a master the first one's, for restarts).
    cluster.start_as(
        "master-2",
        "master",
        &[("SCHEDR_CONFIG__MASTER__GRPC_PORT", "0")],
    );
    let standby_log = cluster.dir.path().join("master-2.log");
    cluster.wait("the second master to wait as a standby", || {
        std::fs::read_to_string(&standby_log).is_ok_and(|log| log.contains("waiting as a standby"))
    });
    assert_eq!(
        cluster.ops_get("master-2", "/readyz"),
        (503, "starting: master\n".to_owned())
    );
    // The first dies without giving its lease up: the second takes over once it expires.
    cluster.kill("master");
    cluster.wait("the second master to lead", || {
        cluster.ops_get("master-2", "/readyz") == (200, "ok\n".to_owned())
    });
    assert!(decided(&cluster), "{}", cluster.logs());
    let (_, metrics) = cluster.ops_get("master-2", "/metrics");
    assert!(metrics.contains("schedr_master_leading 1"), "{metrics}");
}

#[test]
fn a_deployment_shows_its_leader_standby_and_workers_with_their_configurations_masked() {
    // M4.4b (decisions 121-123): every master heartbeats its row, standbys too; each worker
    // sends its configuration in `Register`; the webserver shows them all, each masked by its
    // node: the database URL's password never in clear (the user's requirement).
    let url = postgres_database();
    let (_, rest) = url.split_once("://").unwrap();
    let (credentials, _) = rest.split_once('@').unwrap();
    let password = credentials.split_once(':').unwrap().1.to_owned();
    let mut cluster = Cluster::new(Some(url), "100ms");
    let (code, err) = cluster.schedr(&["db", "migrate"]);
    assert_eq!(code, 0, "{err}");
    cluster.start("master");
    cluster.start("webserver");
    cluster.wait("the first master to lead", || {
        cluster.ops_get("master", "/readyz") == (200, "ok\n".to_owned())
    });
    cluster.start_as(
        "master-2",
        "master",
        &[("SCHEDR_CONFIG__MASTER__GRPC_PORT", "0")],
    );
    cluster.start("worker");
    cluster.start_as("worker-2", "worker", &[("SCHEDR_CONFIG__WORKER__ID", "w2")]);
    let mut deployment = Value::Null;
    cluster.wait("both masters and both workers on the deployment", || {
        deployment = cluster.api_get("/api/v1/deployment").unwrap_or_default();
        deployment["masters"]
            .as_array()
            .is_some_and(|m| m.len() == 2)
            && deployment["workers"]
                .as_array()
                .is_some_and(|w| w.len() == 2 && w.iter().all(|w| w["config"].is_object()))
    });
    let roles: Vec<&str> = deployment["masters"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["role"].as_str().unwrap())
        .collect();
    assert_eq!(roles, ["leader", "standby"], "{deployment}");
    let leader = &deployment["masters"][0]["master_id"];
    for worker in deployment["workers"].as_array().unwrap() {
        assert_eq!(&worker["master_id"], leader, "{deployment}");
    }
    // A process each.
    let mut processes: Vec<&str> = deployment["masters"]
        .as_array()
        .unwrap()
        .iter()
        .chain(deployment["workers"].as_array().unwrap())
        .chain([&deployment["webserver"]])
        .map(|node| node["process_id"].as_str().unwrap())
        .collect();
    processes.sort_unstable();
    processes.dedup();
    assert_eq!(processes.len(), 5, "{deployment}");
    // The masters' and the webserver's database URL, the password masked.
    for url in [
        &deployment["masters"][0]["config"]["database"]["url"],
        &deployment["masters"][1]["config"]["database"]["url"],
        &deployment["webserver"]["config"]["database"]["url"],
    ] {
        let url = url.as_str().unwrap();
        assert!(url.contains(":****@"), "{url}");
    }
    let text = deployment.to_string();
    assert!(!text.contains(&format!(":{password}@")), "{text}");
}

/// `curl` of the UI at `ui`: `POST` when `form` is given (an action from its own page, as
/// `x-forwarded-user` names the person); the body.
pub(super) fn ui_call(ui: &str, path: &str, form: Option<&str>) -> String {
    let mut command = Command::new("curl");
    command.args([
        "-s",
        "-H",
        "x-forwarded-user: anna",
        "-H",
        "sec-fetch-site: same-origin",
    ]);
    if let Some(form) = form {
        command.args(["-X", "POST", "--data", form]);
    }
    let output = command.arg(format!("{ui}{path}")).output().unwrap();
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// The command ID in an action's fragment (its `data-command`, there whether the master has
/// decided yet or not).
pub(super) fn command_id(fragment: &str) -> String {
    fragment
        .split("data-command=\"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .unwrap_or_else(|| panic!("no command in {fragment}"))
        .to_owned()
}

/// `/deployments` of the federation's UI: each standalone one process (its webserver, master
/// and worker in it), the distributed one a process per role, the one down a placeholder.
pub(super) fn one_graph_of_them_all(ui: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    let graph = loop {
        let page = ui_call(ui, "/deployments", None);
        let complete = ["lite", "pg", "dist"].iter().all(|d| {
            ["webserver\"", "master.", "worker."]
                .iter()
                .all(|kind| page.contains(&format!("id=\"node.{d}.{kind}")))
        });
        if complete {
            break page;
        }
        assert!(Instant::now() < deadline, "not every node: {page}");
        std::thread::sleep(Duration::from_millis(200));
    };
    assert!(graph.contains("id=\"node.gone.webserver\""), "{graph}");
    // The UI's own, a standalone's each, the distributed one's three or more.
    let processes = graph.matches("<g class=\"process\">").count();
    assert!(processes >= 6, "{processes} processes: {graph}");
}

#[test]
fn one_ui_shows_a_federation_of_standalones_and_a_distributed_deployment() {
    // Standalones on SQLite and on Postgres: their APIs only, trusting the UI's token.
    let token = "federation-token-0123456789";
    let standalone = |database: Option<String>| {
        let mut cluster = Cluster::new(database, "100ms");
        let file = cluster.root().parent().unwrap().join("ui-token");
        std::fs::write(&file, token).unwrap();
        cluster.start_args(
            "standalone",
            &["standalone", "--migrate", "--no-ui"],
            &[(
                "SCHEDR_CONFIG__WEBSERVER__UI_TOKEN_FILE",
                file.to_str().unwrap(),
            )],
        );
        cluster
    };
    let lite = standalone(None);
    let pg = standalone(Some(postgres_database()));
    // A distributed one, whose webserver wasn't given the token.
    let mut distributed = Cluster::new(Some(postgres_database()), "100ms");
    distributed.up();
    // The UI over the three, and a fourth that is down; the person named by a header.
    let dir = tempfile::TempDir::new().unwrap();
    let token_file = dir.path().join("token");
    std::fs::write(&token_file, token).unwrap();
    let deployment = |name: &str, url: &str| {
        format!(
            "[[ui.deployments]]\nname = \"{name}\"\nurl = \"{url}\"\ntoken_file = \"{}\"\n\n",
            token_file.display()
        )
    };
    let config = format!(
        "[ui]\nbind = \"127.0.0.1\"\nport = 0\ndocs_dir = \"\"\n\n\
         [ui.auth]\nidentity_header = \"x-forwarded-user\"\n\n\
         [ops]\nbind = \"127.0.0.1\"\nport = 0\n\n{}{}{}{}",
        deployment("lite", &lite.api),
        deployment("pg", &pg.api),
        deployment("dist", &distributed.api),
        deployment("gone", "http://127.0.0.1:9"),
    );
    std::fs::write(dir.path().join("config.toml"), config).unwrap();
    let log = dir.path().join("ui.log");
    let mut ui_process = Command::new(BINARY)
        .arg("--config")
        .arg(dir.path().join("config.toml"))
        .arg("ui")
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .stdout(std::fs::File::create(&log).unwrap())
        .stderr(std::fs::File::options().append(true).open(&log).unwrap())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let ui = loop {
        let text = std::fs::read_to_string(&log).unwrap_or_default();
        if let Some(address) = text
            .split("schedr ui: on http://")
            .nth(1)
            .and_then(|rest| rest.split_whitespace().next())
        {
            break format!("http://{address}");
        }
        assert!(Instant::now() < deadline, "no banner: {text}");
        std::thread::sleep(Duration::from_millis(100));
    };
    // Every deployment's DAG in one list (with a Deployment column), the one down named.
    let deadline = Instant::now() + Duration::from_secs(60);
    let list = loop {
        let page = ui_call(&ui, "/", None);
        let shown = ["lite", "pg", "dist"]
            .iter()
            .all(|d| page.contains(&format!("href=\"/d/{d}/dags/chain\"")));
        if shown {
            break page;
        }
        assert!(
            Instant::now() < deadline,
            "not every deployment's DAG: {page}"
        );
        std::thread::sleep(Duration::from_millis(200));
    };
    assert!(list.contains("Unavailable: gone:"), "{list}");
    assert!(list.contains("<th>Deployment</th>"), "{list}");
    // An action goes to its deployment. A standalone trusts the UI's token: the person's
    // name is recorded; the distributed webserver doesn't: anonymous.
    let paused = ui_call(&ui, "/d/lite/dags/chain/pause", Some(""));
    let command = lite.api_get(&format!("/api/v1/commands/{}", command_id(&paused)));
    assert_eq!(command.unwrap()["requested_by"], "anna", "{paused}");
    let paused = ui_call(&ui, "/d/dist/dags/chain/pause", Some(""));
    let command = distributed.api_get(&format!("/api/v1/commands/{}", command_id(&paused)));
    assert_eq!(command.unwrap()["requested_by"], "anonymous", "{paused}");
    one_graph_of_them_all(&ui);
    ui_process.kill().unwrap();
    ui_process.wait().unwrap();
    drop((lite, pg, distributed));
}
