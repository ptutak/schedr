//! Messages and Parcels between deployments through postmen.

use pretty_assertions::assert_eq;

use super::*;

/// M5.4b: a task sends with `schedr.send`, a command with `task-ctx messages send`; `ship` runs
/// on a message the postman delivers.
pub(super) const MESSAGES: &str = r#"
import schedr
from schedr import CommandOperator, Dag, EventNamed, dag_ctx, task

SCHEDR = @SCHEDR@

@task
def notify_paid() -> None:
    sent = schedr.send("orders.paid", {"amount": 40}, key="o-1", idempotency_key="pay-o-1")
    again = schedr.send("orders.paid", {"amount": 40}, key="o-1", idempotency_key="pay-o-1")
    print("same message", sent.id == again.id)

with Dag("order"):
    notify_paid() >> CommandOperator("pack", ["sh", "-c",
        f"{SCHEDR} task-ctx messages send orders.packed --key o-1 --data '{{\"box\": 3}}'"])

@task
def ship(order: str, sender: str | None, own: bool, verified: bool) -> None:
    print("shipped", order, "from", sender, "own", own, "verified", verified)

with Dag("ship", trigger=EventNamed("orders.shipped")):
    ship(dag_ctx.event.key, dag_ctx.event.sender, dag_ctx.event.own, dag_ctx.event.verified)
"#;

/// The mailbox's address, from standalone's log line about it.
pub(super) fn mailbox_from_log(standalone: &Standalone) -> String {
    let mut address = None;
    standalone.wait("the mailbox's address", || {
        address = standalone
            .log()
            .split("the mailbox for `schedr-postman` on http://")
            .nth(1)
            .and_then(|rest| rest.split_whitespace().next())
            .map(|address| format!("http://{address}"));
        address.is_some()
    });
    address.unwrap()
}

/// A call to the mailbox with `token` (none: without it): its status and JSON.
pub(super) fn mailbox_call(url: &str, token: Option<&str>, body: Option<&Value>) -> (u16, Value) {
    let mut command = Command::new("curl");
    command.args(["-s", "-o", "-", "-w", "\n%{http_code}", url]);
    if let Some(token) = token {
        command.args(["-H", &format!("x-schedr-postman-token: {token}")]);
    }
    if let Some(body) = body {
        command.args([
            "-X",
            "POST",
            "-H",
            "content-type: application/json",
            "--data",
            &body.to_string(),
        ]);
    }
    let output = command.output().unwrap();
    let text = String::from_utf8_lossy(&output.stdout).into_owned();
    let (body, status) = text.rsplit_once('\n').unwrap();
    (
        status.trim().parse().unwrap(),
        serde_json::from_str(body).unwrap_or(Value::Null),
    )
}

/// M5.4b (decision 543, decision notes 58, 66 and 69): what tasks, commands and the CLI send
/// waits in the outbox; the postman, proven by its token on the mailbox port, takes it, acks it,
/// and delivers a message that starts a run of the DAG listening for its name.
#[test]
fn messages_sent_wait_for_the_postman_and_one_delivered_starts_a_run() {
    let token_dir = TempDir::new().unwrap();
    let token_file = token_dir.path().join("postman-token");
    let token = "a-postman-token-long-enough";
    std::fs::write(&token_file, token).unwrap();
    let dag = MESSAGES.replace("@SCHEDR@", &format!("{BINARY:?}"));
    let standalone = Standalone::start_configured(
        &[("order.py", &dag)],
        None,
        &[],
        "\n[messages]\nsender = \"prod-eu\"\n",
        &[
            ("SCHEDR_CONFIG__WEBSERVER__MAILBOX_PORT", "0"),
            (
                "SCHEDR_CONFIG__WEBSERVER__MAILBOX_TOKEN_FILE",
                token_file.to_str().unwrap(),
            ),
        ],
    );
    standalone.wait("DAGs", || standalone.dag_ids() == ["order", "ship"]);
    let sent = standalone.cli_json(&[
        "messages",
        "send",
        "orders.paid",
        "--key",
        "o-cli",
        "--data",
        "{\"amount\": 7}",
    ]);
    assert_eq!(sent["name"], "orders.paid", "{sent}");
    let command = standalone.cli_json(&["runs", "trigger", "order"]);
    let order = command["result"]["run_id"].as_str().unwrap().to_owned();
    standalone.wait_for_state(&order, "success");
    let ran = logs(standalone.dir.path());
    assert!(ran.contains("same message True"), "{ran}");
    let mailbox = mailbox_from_log(&standalone);
    let outbox = format!(
        "{mailbox}/outbox?postman=p1&copy=00000000-0000-4000-8000-00000000000a&version=1.4.0"
    );
    // Without its token: refused.
    assert_eq!(mailbox_call(&outbox, None, None).0, 403);
    let (status, batch) = mailbox_call(&outbox, Some(token), None);
    assert_eq!(status, 200, "{batch}");
    assert_eq!(batch["sender"], "prod-eu");
    let mut sent: Vec<(String, String)> = batch["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            (
                m["name"].as_str().unwrap().to_owned(),
                m["key"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    sent.sort();
    assert_eq!(
        sent,
        [
            ("orders.packed".to_owned(), "o-1".to_owned()),
            ("orders.paid".to_owned(), "o-1".to_owned()),
            ("orders.paid".to_owned(), "o-cli".to_owned()),
        ]
    );
    let ids: Vec<Value> = batch["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].clone())
        .collect();
    let (status, acked) = mailbox_call(
        &format!("{mailbox}/outbox/ack"),
        Some(token),
        Some(&json!({"ids": ids})),
    );
    assert_eq!((status, acked["acked"].as_u64()), (200, Some(3)), "{acked}");
    a_delivery_starts_one_run_from_its_trusted_copy(&standalone, &mailbox, token);
}

/// A message delivered starts a run of `ship`; its copy (the same envelope) doesn't; an
/// unverified copy of its key isn't kept: `ship` takes `Messages.TRUSTED` (decision note 54).
pub(super) fn a_delivery_starts_one_run_from_its_trusted_copy(
    standalone: &Standalone,
    mailbox: &str,
    token: &str,
) {
    let (code, _, err) = standalone.cli(&["dags", "unpause", "ship"]);
    assert_eq!(code, 0, "{err}");
    let delivery = json!({"messages": [
        {"id": "0193a4f0-0000-7000-8000-000000000002", "name": "orders.shipped", "key": "o-9",
         "data": {"carrier": "forged"}, "at": "2026-12-02T10:00:00Z"},
        {"id": "0193a4f0-0000-7000-8000-000000000001", "name": "orders.shipped", "key": "o-9",
         "data": {"carrier": "x"}, "at": "2026-12-02T10:00:00Z",
         "federation": "globex", "sender": "prod-us"}]});
    let inbox = format!("{mailbox}/inbox");
    let (status, delivered) = mailbox_call(&inbox, Some(token), Some(&delivery));
    assert_eq!(status, 200, "{delivered}");
    assert_eq!(
        delivered,
        json!({"stored": 1, "repeated": 0, "dropped": 0, "unaccepted": 1, "pushed_out": 0})
    );
    let (_, again) = mailbox_call(&inbox, Some(token), Some(&delivery));
    assert_eq!(
        (again["repeated"].as_u64(), again["unaccepted"].as_u64()),
        (Some(1), Some(1))
    );
    standalone.wait("a run of ship", || standalone.runs("ship").len() == 1);
    let run = standalone.runs("ship")[0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    standalone.wait_for_state(&run, "success");
    let ran = logs(standalone.dir.path());
    assert!(
        ran.contains("shipped o-9 from prod-us own False verified True"),
        "{ran}"
    );
    let listed = standalone.cli_json(&["events", "list", "--name", "orders.shipped"]);
    let events = listed["events"].as_array().unwrap();
    assert_eq!(events.len(), 1, "{listed}");
    assert_eq!(events[0]["posted_by"], "message:globex/prod-us");
    assert_eq!(
        (
            &events[0]["federation"],
            &events[0]["sender"],
            &events[0]["own"],
            &events[0]["local"]
        ),
        (
            &json!("globex"),
            &json!("prod-us"),
            &json!(false),
            &json!(false)
        )
    );
}

/// A deployment of the postman tests (decision note 80): `sender`, a mailbox port with a token,
/// a DAG `ship` started by `orders.paid` and a DAG `invoice` by `orders.packed`; the mailbox's
/// next try after 200 ms, so a message not acked comes again soon.
pub(super) fn messaging(sender: &str, token_dir: &Path) -> Standalone {
    const DAGS: &str = r#"
from schedr import Dag, EventNamed, dag_ctx, task

@task
def ship(key: str, sender: str | None, own: bool, verified: bool) -> None:
    print("shipped", key, "from", sender, "own", own, "verified", verified)

with Dag("ship", trigger=EventNamed("orders.paid")):
    ship(dag_ctx.event.key, dag_ctx.event.sender, dag_ctx.event.own, dag_ctx.event.verified)

@task
def invoice(key: str, sender: str | None) -> None:
    print("invoiced", key, "from", sender)

with Dag("invoice", trigger=EventNamed("orders.packed")):
    invoice(dag_ctx.event.key, dag_ctx.event.sender)
"#;
    let token_file = token_dir.join(format!("{sender}-token"));
    std::fs::write(&token_file, format!("{sender}-postman-token-long-enough")).unwrap();
    let standalone = Standalone::start_configured(
        &[("orders.py", DAGS)],
        None,
        &[],
        &format!("\n[messages]\nsender = \"{sender}\"\n"),
        &[
            ("SCHEDR_CONFIG__WEBSERVER__MAILBOX_PORT", "0"),
            (
                "SCHEDR_CONFIG__WEBSERVER__MAILBOX_TOKEN_FILE",
                token_file.to_str().unwrap(),
            ),
            ("SCHEDR_HIDDEN__WEBSERVER__MAILBOX_RETRY_FIRST", "200ms"),
        ],
    );
    standalone.wait("DAGs", || standalone.dag_ids() == ["invoice", "ship"]);
    // Both triggers on: a paused trigger takes no events.
    for dag in ["invoice", "ship"] {
        standalone.cli_json(&["dags", "unpause", dag]);
    }
    standalone
}

/// The `[postman]` section serving `deployments` (name, mailbox, token file).
pub(super) fn postman_config(id: &str, deployments: &[(&str, &str, PathBuf)]) -> String {
    let mut config = format!("[postman]\nid = \"{id}\"\nfederation = \"acme\"\n[ops]\nport = 0\n");
    for (name, mailbox, token) in deployments {
        use std::fmt::Write as _;
        let _ = write!(
            config,
            "[[postman.deployments]]\nname = \"{name}\"\nurl = \"{mailbox}\"\n\
             token_file = \"{}\"\n",
            token.display()
        );
    }
    config
}

/// A `schedr-postman` process, stopped when dropped.
pub(super) struct PostmanProcess {
    child: Child,
    log: PathBuf,
}

impl PostmanProcess {
    pub(super) fn start(dir: &Path, name: &str, config: &str) -> Self {
        let file = dir.join(format!("{name}.toml"));
        std::fs::write(&file, config).unwrap();
        let log = dir.join(format!("{name}.log"));
        let out = std::fs::File::create(&log).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_schedr-postman"))
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("SCHEDR_HIDDEN__POSTMAN__ROUND", "100ms")
            .env("SCHEDR_CONFIG__LOG__LEVEL", "info,schedr_postman=debug")
            .arg("--config")
            .arg(&file)
            .stdout(Stdio::from(out.try_clone().unwrap()))
            .stderr(Stdio::from(out))
            .spawn()
            .unwrap();
        Self { child, log }
    }

    pub(super) fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Waits up to 60 s for `check`, showing the postman's log and the deployment's on failure.
    pub(super) fn wait(&self, on: &Standalone, what: &str, mut check: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline {
            if check() {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        panic!(
            "timed out waiting for {what}\n--- postman ---\n{}\n--- deployment ---\n{}",
            self.log(),
            on.log()
        );
    }
}

impl Drop for PostmanProcess {
    fn drop(&mut self) {
        let _ = Command::new("kill")
            .args(["-INT", &self.child.id().to_string()])
            .status();
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if self.child.try_wait().ok().flatten().is_some() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// How many runs of `dag` succeeded.
pub(super) fn succeeded(standalone: &Standalone, dag: &str) -> usize {
    standalone
        .runs(dag)
        .iter()
        .filter(|r| r["state"] == "success")
        .count()
}

/// M5.4d: two deployments exchange messages through a postman; each is stamped with its
/// sender, verified and of the postman's own federation (decision note 75).
#[test]
fn two_deployments_exchange_messages_through_a_postman() {
    let tokens = TempDir::new().unwrap();
    let eu = messaging("prod-eu", tokens.path());
    let us = messaging("prod-us", tokens.path());
    let config = postman_config(
        "p1",
        &[
            (
                "eu",
                &mailbox_from_log(&eu),
                tokens.path().join("prod-eu-token"),
            ),
            (
                "us",
                &mailbox_from_log(&us),
                tokens.path().join("prod-us-token"),
            ),
        ],
    );
    let postman = PostmanProcess::start(tokens.path(), "postman", &config);
    eu.cli_json(&["messages", "send", "orders.paid", "--key", "o-1"]);
    us.cli_json(&["messages", "send", "orders.packed", "--key", "o-1"]);
    postman.wait(&us, "a ship on us", || succeeded(&us, "ship") == 1);
    postman.wait(&eu, "a ship on eu too, its own", || {
        succeeded(&eu, "ship") == 1
    });
    postman.wait(&eu, "an invoice on eu", || succeeded(&eu, "invoice") == 1);
    // Waited for, as the others: read at once after eu's, a loaded suite found it still on its
    // way (0 of 1, B350).
    postman.wait(&us, "an invoice on us, its own packed message", || {
        succeeded(&us, "invoice") == 1
    });
    assert_eq!(
        succeeded(&us, "invoice"),
        1,
        "us got its own packed message too, once"
    );
    let shipped = logs(us.dir.path());
    assert!(
        shipped.contains("shipped o-1 from prod-eu own True verified True"),
        "{shipped}\n--- postman ---\n{}",
        postman.log()
    );
    assert!(logs(eu.dir.path()).contains("invoiced o-1 from prod-us"));
}

/// A key pair made by `schedr-postman keys new` in `dir`: its file and its public key.
pub(super) fn postman_key(dir: &Path, name: &str) -> (PathBuf, String) {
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
    // Its first line; a second says where to list it.
    let stdout = String::from_utf8(out.stdout).unwrap();
    let public = stdout.lines().next().unwrap().trim().to_owned();
    (file, public)
}

/// The `[postman]` of federation `federation` serving `deployment` (name, mailbox, token file),
/// signing with `key`, trusting `peer`'s public key, on the bus `bus` (its TOML).
pub(super) fn federated_postman_config(
    id: &str,
    federation: &str,
    key: &Path,
    peer: (&str, &str),
    deployment: (&str, &str, &Path),
    bus: &str,
) -> String {
    format!(
        "[ops]\nport = 0\n\
         [tls]\nmode = \"mesh\"\n\
         [postman]\nid = \"{id}\"\nfederation = \"{federation}\"\nkey_file = \"{}\"\n\
         view_port = 0\nview_token_file = \"{}\"\n\
         [[postman.deployments]]\nname = \"{}\"\nurl = \"{}\"\ntoken_file = \"{}\"\n\
         [[postman.peers]]\nname = \"{}\"\nkeys = [\"{}\"]\n\
         {bus}",
        key.display(),
        key.with_file_name("view-token").display(),
        deployment.0,
        deployment.1,
        deployment.2.display(),
        peer.0,
        peer.1,
    )
}

/// M5.4e: two federations, each a deployment and its postman, exchange messages over `bus`
/// (decision notes 57, 58, 75, 87): each postman signs what it publishes, the other verifies
/// it against its peer's key, and the receiving DAG (`messages=TRUSTED`) runs with the
/// sender's federation and name, not its own.
pub(super) fn two_federations_exchange_messages_over(bus: &str) {
    let dir = TempDir::new().unwrap();
    let eu = messaging("prod-eu", dir.path());
    let us = messaging("prod-us", dir.path());
    let (acme_key, acme_public) = postman_key(dir.path(), "acme");
    // The federated postman UI's token, each postman's view port taking it (decision note 97).
    std::fs::write(dir.path().join("view-token"), VIEW_TOKEN).unwrap();
    let (globex_key, globex_public) = postman_key(dir.path(), "globex");
    let acme = PostmanProcess::start(
        dir.path(),
        "acme",
        &federated_postman_config(
            "acme-postman",
            "acme",
            &acme_key,
            ("globex", &globex_public),
            (
                "eu",
                &mailbox_from_log(&eu),
                &dir.path().join("prod-eu-token"),
            ),
            bus,
        ),
    );
    let globex = PostmanProcess::start(
        dir.path(),
        "globex",
        &federated_postman_config(
            "globex-postman",
            "globex",
            &globex_key,
            ("acme", &acme_public),
            (
                "us",
                &mailbox_from_log(&us),
                &dir.path().join("prod-us-token"),
            ),
            bus,
        ),
    );
    // A bus carries what is published once its reader is there (a queue bound, a group
    // subscribed): each postman reads what its deployment listens to first.
    for (postman, on) in [(&acme, &eu), (&globex, &us)] {
        postman.wait(on, "the bus read for its deployment", || {
            postman
                .log()
                .contains("the bus reads what the deployments listen to")
                && postman.log().contains("orders.paid")
        });
    }
    eu.cli_json(&["messages", "send", "orders.paid", "--key", "o-1"]);
    globex.wait(&us, "a ship on us, from acme", || {
        succeeded(&us, "ship") == 1
    });
    acme.wait(&eu, "a ship on eu, its own, delivered once", || {
        succeeded(&eu, "ship") == 1
    });
    let shipped = logs(us.dir.path());
    assert!(
        shipped.contains("shipped o-1 from prod-eu own False verified True"),
        "{shipped}\n--- acme ---\n{}\n--- globex ---\n{}",
        acme.log(),
        globex.log()
    );
    assert!(
        logs(eu.dir.path()).contains("shipped o-1 from prod-eu own True verified True"),
        "eu's own, through its postman, not back over the bus"
    );
    // Neither postman delivers its own back: eu runs `ship` once.
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(succeeded(&eu, "ship"), 1, "{}", acme.log());
    let listed = us.cli_json(&["events", "list", "--name", "orders.paid"]);
    let events = listed["events"].as_array().unwrap();
    assert_eq!(events.len(), 1, "{listed}");
    assert_eq!(
        (
            &events[0]["federation"],
            &events[0]["sender"],
            &events[0]["own"]
        ),
        (&json!("acme"), &json!("prod-eu"), &json!(false)),
        "{listed}"
    );
    // Its postman's report kept by the deployment, for the Deployments page (decision notes 90,
    // 94, 95): addressed to it by the postman's name for it, its bus and trusted peer.
    let view = eu.get("/api/v1/deployment").expect("eu's deployment");
    assert_eq!(view["postmen"][0]["postman"], "acme-postman", "{view}");
    assert_eq!(view["postmen"][0]["federation"], "acme", "{view}");
    let kept = &view["postman_reports"][0];
    assert_eq!(kept["federation"], "acme", "{view}");
    assert_eq!(kept["report"]["to"], "eu", "{view}");
    let kind = kept["report"]["buses"][0]["kind"]
        .as_str()
        .unwrap_or_default();
    assert!(bus.contains(&format!("kind = \"{kind}\"")), "{view}");
    assert_eq!(kept["report"]["buses"][0]["name"], "main", "{view}");
    // Its configured peer alone, by its short fingerprint (agy's review of M5.4f).
    assert_eq!(
        kept["report"]["peers"].as_array().map(Vec::len),
        Some(1),
        "{view}"
    );
    assert_eq!(kept["report"]["peers"][0]["name"], "globex", "{view}");
    let print = kept["report"]["peers"][0]["fingerprints"][0]
        .as_str()
        .unwrap_or_default();
    assert_eq!(print.len(), 12, "{view}");
    federated_ui_draws(dir.path(), (&acme, &globex), &eu);
}

/// The token of the federated postman UI in these tests.
pub(super) const VIEW_TOKEN: &str = "the-federated-postman-ui-token";

/// The port `postman`'s view is on, from its log.
pub(super) fn view_port(postman: &PostmanProcess) -> u16 {
    let log = postman.log();
    let line = log
        .lines()
        .find(|l| l.contains("its view for the federated postman UI on"))
        .unwrap_or_else(|| panic!("no view port in the log:\n{log}"));
    let after = line.split("UI on ").nth(1).unwrap_or_default();
    let address = after.split_whitespace().next().unwrap_or_default();
    address
        .rsplit(':')
        .next()
        .unwrap_or_default()
        .parse()
        .unwrap()
}

/// Decision note 97: each postman's view, proven by the UI's token (refused without it), its
/// counts its copies'; a `schedr ui` listing both postmen draws both federations, their bus
/// and the trust between them.
pub(super) fn federated_ui_draws(
    dir: &Path,
    (acme, globex): (&PostmanProcess, &PostmanProcess),
    eu: &Standalone,
) {
    let (acme_port, globex_port) = (view_port(acme), view_port(globex));
    let view_url = format!("http://127.0.0.1:{acme_port}/view");
    let refused = Command::new("curl")
        .args(["-s", "-o", "/dev/null", "-w", "%{http_code}", &view_url])
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&refused.stdout), "403");
    let read = || -> Option<Value> {
        let out = Command::new("curl")
            .args([
                "-sf",
                "-H",
                &format!("x-schedr-ui-token: {VIEW_TOKEN}"),
                &view_url,
            ])
            .output()
            .ok()?;
        serde_json::from_slice(&out.stdout).ok()
    };
    let mut view = Value::Null;
    acme.wait(eu, "acme's view summing its copies' reports", || {
        view = read().unwrap_or(Value::Null);
        view["counted"] == "copies"
    });
    assert_eq!(view["id"], "acme-postman", "{view}");
    assert_eq!(view["federation"], "acme", "{view}");
    assert_eq!(view["key"].as_str().map(str::len), Some(12), "{view}");
    assert_eq!(view["peers"][0]["name"], "globex", "{view}");
    assert_eq!(view["deployments"][0]["name"], "eu", "{view}");
    assert_eq!(view["deployments"][0]["sender"], "prod-eu", "{view}");
    // The federated UI over both.
    let config = dir.join("federated-ui.toml");
    std::fs::write(
        &config,
        format!(
            "[ui]\nbind = \"127.0.0.1\"\nport = 0\n[ops]\nport = 0\n\
             [[ui.postmen]]\nname = \"acme\"\nurl = \"http://127.0.0.1:{acme_port}\"\ntoken_file = \"{token}\"\n\
             [[ui.postmen]]\nname = \"globex\"\nurl = \"http://127.0.0.1:{globex_port}\"\ntoken_file = \"{token}\"\n",
            token = dir.join("view-token").display()
        ),
    )
    .unwrap();
    let log = dir.join("federated-ui.log");
    let out = std::fs::File::create(&log).unwrap();
    let mut ui = Command::new(env!("CARGO_BIN_EXE_schedr"))
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .args(["--config"])
        .arg(&config)
        .arg("ui")
        .stdout(Stdio::from(out.try_clone().unwrap()))
        .stderr(Stdio::from(out))
        .spawn()
        .unwrap();
    let mut page = String::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline && !page.contains("globex-postman") {
        let text = std::fs::read_to_string(&log).unwrap_or_default();
        if let Some(url) = text
            .split("schedr ui: on ")
            .nth(1)
            .and_then(|rest| rest.split_whitespace().next())
        {
            let out = Command::new("curl").args(["-sf", url]).output().unwrap();
            page = String::from_utf8_lossy(&out.stdout).into_owned();
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    let _ = ui.kill();
    let _ = ui.wait();
    for drawn in [
        "acme-postman",
        "globex-postman",
        "class=\"trust",
        "federation-label",
    ] {
        assert!(
            page.contains(drawn),
            "{drawn} missing:\n{page}\n--- ui ---\n{}",
            std::fs::read_to_string(&log).unwrap_or_default()
        );
    }
}

/// A fresh name for a test's topics or routing keys, so a broker shared by tests (and runs)
/// gives each test only its own.
pub(super) fn bus_prefix() -> String {
    format!("t{}-", uuid::Uuid::now_v7().simple())
}

/// M5.4e over Kafka (`SCHEDR_TEST_KAFKA`, a broker's `host:port`; `make test-integration`
/// starts one): its own topics read from their start, as a new group reads only what comes
/// after it joined.
#[test]
fn two_federations_exchange_messages_over_kafka() {
    let servers = std::env::var("SCHEDR_TEST_KAFKA").expect(
        "SCHEDR_TEST_KAFKA: a Kafka broker's host:port (`make test-integration` starts one)",
    );
    two_federations_exchange_messages_over(&format!(
        "[[postman.buses]]\nname = \"main\"\nkind = \"kafka\"\nprefix = \"{}\"\n\
         [postman.buses.kafka]\n\"bootstrap.servers\" = \"{servers}\"\n\
         \"auto.offset.reset\" = \"earliest\"\n",
        bus_prefix()
    ));
}

/// M5.4e over RabbitMQ (`SCHEDR_TEST_RABBITMQ`, an `amqp://user@host:port/vhost` URL, and
/// `SCHEDR_TEST_RABBITMQ_PASSWORD_FILE`; `make test-integration` starts one).
#[test]
fn two_federations_exchange_messages_over_rabbitmq() {
    let url = std::env::var("SCHEDR_TEST_RABBITMQ").expect(
        "SCHEDR_TEST_RABBITMQ: a RabbitMQ broker's amqp:// URL (`make test-integration` starts one)",
    );
    let password = std::env::var("SCHEDR_TEST_RABBITMQ_PASSWORD_FILE")
        .expect("SCHEDR_TEST_RABBITMQ_PASSWORD_FILE: its user's password in a file");
    two_federations_exchange_messages_over(&format!(
        "[[postman.buses]]\nname = \"main\"\nkind = \"rabbitmq\"\nprefix = \"{}\"\n\
         [postman.buses.rabbitmq]\nurl = \"{url}\"\npassword_file = \"{password}\"\n",
        bus_prefix()
    ));
}

/// A mailbox whose acks never arrive: the postman delivered, then died before acking.
pub(super) struct DiesBeforeAck(schedr_postman::http::HttpMailbox);

impl schedr_postman::Mailbox for DiesBeforeAck {
    fn fetch(
        &self,
        target: &schedr_postman::Target,
    ) -> impl Future<Output = Result<schedr_postman::round::Fetched, String>> + Send {
        self.0.fetch(target)
    }

    fn listening(
        &self,
        target: &schedr_postman::Target,
        tag: Option<&str>,
    ) -> impl Future<Output = Result<schedr_postman::round::Listened, String>> + Send {
        self.0.listening(target, tag)
    }

    fn deliver(
        &self,
        target: &schedr_postman::Target,
        delivery: &schedr_api::messages::Delivery,
    ) -> impl Future<Output = Result<(), String>> + Send {
        self.0.deliver(target, delivery)
    }

    fn ack(
        &self,
        _target: &schedr_postman::Target,
        _ids: &[String],
        _unheard: &[String],
    ) -> impl Future<Output = Result<(), String>> + Send {
        std::future::ready(Err("the postman died before its ack".to_owned()))
    }

    fn report(
        &self,
        target: &schedr_postman::Target,
        report: &schedr_api::messages::PostmanReport,
    ) -> impl Future<Output = Result<(), String>> + Send {
        self.0.report(target, report)
    }

    fn parcels_out(
        &self,
        target: &schedr_postman::Target,
    ) -> impl Future<Output = Result<schedr_api::parcels::OutBatch, String>> + Send {
        self.0.parcels_out(target)
    }

    fn parcels_in(
        &self,
        target: &schedr_postman::Target,
        delivery: &schedr_api::parcels::InDelivery,
    ) -> impl Future<Output = Result<schedr_api::parcels::InAnswers, String>> + Send {
        self.0.parcels_in(target, delivery)
    }

    fn parcels_receipts(
        &self,
        target: &schedr_postman::Target,
        receipts: &schedr_api::parcels::Receipts,
    ) -> impl Future<Output = Result<(), String>> + Send {
        self.0.parcels_receipts(target, receipts)
    }
}

pub(super) fn http_mailbox(copy: &str) -> schedr_postman::http::HttpMailbox {
    schedr_postman::http::HttpMailbox::new(
        schedr_postman::http::Timeouts {
            connect: Duration::from_secs(5),
            request: Duration::from_secs(10),
        },
        None,
        schedr_postman::http::Introduction {
            postman: "p1".to_owned(),
            copy: copy.to_owned(),
            federation: "acme".to_owned(),
            version: "test".to_owned(),
        },
    )
}

/// M5.4d: a postman dying between its delivery and its ack leaves the message in the outbox; the
/// next postman delivers it again, and the inbox, storing each envelope once, starts no second
/// run.
#[test]
fn a_crash_between_delivery_and_ack_delivers_again_without_a_second_run() {
    let tokens = TempDir::new().unwrap();
    let eu = messaging("prod-eu", tokens.path());
    let us = messaging("prod-us", tokens.path());
    let target = |name: &str, standalone: &Standalone, sender: &str| schedr_postman::Target {
        name: name.to_owned(),
        url: mailbox_from_log(standalone),
        token: Some(std::sync::Arc::new(schedr_api::auth::Followed::fixed(
            format!("{sender}-postman-token-long-enough"),
        ))),
    };
    let targets = vec![target("eu", &eu, "prod-eu"), target("us", &us, "prod-us")];
    let settings = schedr_postman::Settings {
        federation: "acme".to_owned(),
        refusals_before_out: 3,
        out_first: Duration::from_secs(10),
        out_most: Duration::from_mins(10),
        seen: (100, Duration::from_mins(10)),
    };
    eu.cli_json(&["messages", "send", "orders.paid", "--key", "o-1"]);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let metrics = schedr_postman::metrics::Metrics::default();
    let mut dying = schedr_postman::Postman::new(
        DiesBeforeAck(http_mailbox("00000000-0000-4000-8000-00000000000a")),
        settings.clone(),
        targets.clone(),
        metrics.clone(),
    );
    let turned = runtime.block_on(dying.round(std::time::Instant::now()));
    assert_eq!(turned.acked, 0, "{turned:?}");
    us.wait("a ship on us", || succeeded(&us, "ship") == 1);
    // The next postman, a copy of the same one after its lease: nothing remembered.
    std::thread::sleep(Duration::from_millis(300));
    let mut next = schedr_postman::Postman::new(
        http_mailbox("00000000-0000-4000-8000-00000000000a"),
        settings,
        targets,
        metrics,
    );
    let mut acked = 0;
    us.wait("the message delivered again and acked", || {
        acked += runtime
            .block_on(next.round(std::time::Instant::now()))
            .acked;
        acked > 0
    });
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(us.runs("ship").len(), 1, "no second run");
    assert_eq!(eu.runs("ship").len(), 1, "nor on the sender's own");
}

/// M5.4d: two copies of one postman split the outboxes by the lease; every message starts one
/// run, never two.
#[test]
fn two_copies_of_one_postman_start_each_run_once() {
    let tokens = TempDir::new().unwrap();
    let eu = messaging("prod-eu", tokens.path());
    let us = messaging("prod-us", tokens.path());
    let config = postman_config(
        "p1",
        &[
            (
                "eu",
                &mailbox_from_log(&eu),
                tokens.path().join("prod-eu-token"),
            ),
            (
                "us",
                &mailbox_from_log(&us),
                tokens.path().join("prod-us-token"),
            ),
        ],
    );
    let first = PostmanProcess::start(tokens.path(), "first", &config);
    let second = PostmanProcess::start(tokens.path(), "second", &config);
    let keys: Vec<String> = (1..=5).map(|n| format!("o-{n}")).collect();
    for key in &keys {
        eu.cli_json(&["messages", "send", "orders.paid", "--key", key]);
    }
    first.wait(&us, "five ships on us", || {
        succeeded(&us, "ship") == keys.len()
    });
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(
        us.runs("ship").len(),
        5,
        "--- first ---\n{}\n--- second ---\n{}",
        first.log(),
        second.log()
    );
    assert_eq!(eu.runs("ship").len(), 5);
    let both = format!("{}{}", first.log(), second.log());
    assert!(
        both.contains("another copy of this postman serves its outbox"),
        "one copy met the other's lease: {both}"
    );
}

/// A deployment sending as `sender` whose Parcels repeat within a second or two, its DAG `ship`
/// started by the Parcels of its depot `orders` from `acme/*` (decision 549, M5.5d: its parse
/// writes the reader), paused as a new DAG is, its depots holding one Parcel per sender; a run
/// refuses a Parcel whose data says `bad`, with that as why.
pub(super) fn parcelling(sender: &str, token_dir: &Path) -> Standalone {
    parcelling_from(sender, "acme/*", token_dir)
}

/// [`parcelling`], its depot read from `senders`.
pub(super) fn parcelling_from(sender: &str, senders: &str, token_dir: &Path) -> Standalone {
    let token_file = token_dir.join(format!("{sender}-token"));
    std::fs::write(&token_file, format!("{sender}-postman-token-long-enough")).unwrap();
    let standalone = Standalone::start_configured(
        &[(
            "orders.py",
            &"from schedr import Dag, Depot, ReceivedParcel, dag_ctx, task\n\n\
             ORDERS = Depot(\"orders\")\n\n\
             @task\ndef ship(order: ReceivedParcel) -> None:\n\
             \x20   if isinstance(order.data, dict) and \"bad\" in order.data:\n\
             \x20       order.refuse(order.data[\"bad\"])\n\n\
             with Dag(\"ship\", trigger=ORDERS.parcels(\"acme/*\")):\n\
             \x20   ship(dag_ctx.event.data)\n"
                .replace("acme/*", senders),
        )],
        None,
        &[],
        &format!("\n[messages]\nsender = \"{sender}\"\n[parcels]\ndepot_per_sender = 1\n"),
        &[
            ("SCHEDR_CONFIG__WEBSERVER__MAILBOX_PORT", "0"),
            (
                "SCHEDR_CONFIG__WEBSERVER__MAILBOX_TOKEN_FILE",
                token_file.to_str().unwrap(),
            ),
            ("SCHEDR_HIDDEN__WEBSERVER__PARCEL_REPEAT_FIRST", "1s"),
            ("SCHEDR_HIDDEN__WEBSERVER__PARCEL_REPEAT_MOST", "2s"),
        ],
    );
    standalone.wait("DAGs", || standalone.dag_ids() == ["ship"]);
    standalone
}

/// `POST` of `body` on `standalone`'s API: its status and JSON.
pub(super) fn post_json(standalone: &Standalone, path: &str, body: &Value) -> (u16, Value) {
    let output = Command::new("curl")
        .args([
            "-s",
            "-o",
            "-",
            "-w",
            "\n%{http_code}",
            "-X",
            "POST",
            "-H",
            "content-type: application/json",
            "-d",
        ])
        .arg(body.to_string())
        .arg(format!("{}{path}", standalone.api))
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&output.stdout).into_owned();
    let (json, status) = text.rsplit_once('\n').unwrap_or((&text, "0"));
    (
        status.trim().parse().unwrap_or(0),
        serde_json::from_str(json).unwrap_or(Value::Null),
    )
}

/// How many Parcels of `id` `standalone` keeps received.
pub(super) fn received_parcels(standalone: &Standalone, id: &str) -> i64 {
    let url = format!(
        "sqlite://{}",
        standalone.dir.path().join("data/schedr.db").display()
    );
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let db = schedr_db::Database::connect(&url).await.unwrap();
        let schedr_db::Pool::Sqlite(pool) = db.pool() else {
            unreachable!()
        };
        sqlx::query_scalar("SELECT COUNT(*) FROM depot_parcels WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap()
    })
}

/// M5.5c (decision 549, `parcels/guarantee/no-silent-loss`): two federations exchange Parcels
/// over `bus`. A Parcel sent while the addressed federation's postman isn't there yet (the bus
/// gives it to no one) comes again until `delivered`, and is stored once; one to a depot no DAG
/// reads gets `not here`, one past the depot's cap `full`, neither stored; a reply to a Parcel
/// sent by no run gets `not here` back across the bus.
pub(super) fn two_federations_exchange_parcels_over(bus: &str) {
    let dir = TempDir::new().unwrap();
    let eu = parcelling("prod-eu", dir.path());
    let us = parcelling("prod-us", dir.path());
    std::fs::write(dir.path().join("view-token"), VIEW_TOKEN).unwrap();
    let (acme_key, acme_public) = postman_key(dir.path(), "acme");
    let (globex_key, globex_public) = postman_key(dir.path(), "globex");
    let acme = PostmanProcess::start(
        dir.path(),
        "acme",
        &federated_postman_config(
            "acme-postman",
            "acme",
            &acme_key,
            ("globex", &globex_public),
            (
                "eu",
                &mailbox_from_log(&eu),
                &dir.path().join("prod-eu-token"),
            ),
            bus,
        ),
    );
    let (status, sent) = post_json(
        &eu,
        "/api/v1/parcels",
        &json!({"to": "globex/prod-us", "depot": "orders", "key": "o-1", "data": {"n": 1}}),
    );
    assert_eq!(status, 201, "{sent}");
    let id = sent["id"].as_str().unwrap().to_owned();
    // Published, and repeated, while globex has no postman: nobody reads it yet.
    std::thread::sleep(Duration::from_secs(2));
    let globex = PostmanProcess::start(
        dir.path(),
        "globex",
        &federated_postman_config(
            "globex-postman",
            "globex",
            &globex_key,
            ("acme", &acme_public),
            (
                "us",
                &mailbox_from_log(&us),
                &dir.path().join("prod-us-token"),
            ),
            bus,
        ),
    );
    let state = |parcel: &str| {
        eu.get(&format!("/api/v1/parcels/{parcel}"))
            .unwrap_or(Value::Null)
    };
    globex.wait(&us, "the Parcel delivered, its receipt back", || {
        state(&id)["state"] == "delivered"
    });
    assert_eq!(
        received_parcels(&us, &id),
        1,
        "stored once\n{}",
        globex.log()
    );
    let shown = state(&id);
    assert_eq!(shown["receipts"][0]["from"], "globex/prod-us", "{shown}");
    hints_and_replies_come_back((&eu, &us), (&acme, &globex), &id);
}

/// After `id` was delivered from eu to us: a depot no DAG reads gets `not here`, one past its cap
/// `full`, neither stored; us's reply to `id`, sent by no run, gets `not here` back.
pub(super) fn hints_and_replies_come_back(
    (eu, us): (&Standalone, &Standalone),
    (acme, globex): (&PostmanProcess, &PostmanProcess),
    id: &str,
) {
    let state = |parcel: &str| {
        eu.get(&format!("/api/v1/parcels/{parcel}"))
            .unwrap_or(Value::Null)
    };
    // A depot no DAG reads, and one past its cap: hints, nothing stored, still repeating.
    let (_, nowhere) = post_json(
        eu,
        "/api/v1/parcels",
        &json!({"to": "globex/prod-us", "depot": "invoices"}),
    );
    let (_, crowded) = post_json(
        eu,
        "/api/v1/parcels",
        &json!({"to": "globex/prod-us", "depot": "orders"}),
    );
    let hinted = |parcel: &Value, said: &str| {
        let parcel = parcel["id"].as_str().unwrap_or_default().to_owned();
        let shown = state(&parcel);
        shown["state"] == "sending"
            && shown["receipts"]
                .as_array()
                .is_some_and(|r| r.iter().any(|r| r["said"] == said))
    };
    globex.wait(us, "not here for no depot", || hinted(&nowhere, "not_here"));
    globex.wait(us, "full past the cap", || hinted(&crowded, "full"));
    for parcel in [&nowhere, &crowded] {
        assert_eq!(received_parcels(us, parcel["id"].as_str().unwrap()), 0);
    }
    // us answers the Parcel; eu's sender was no run, so nothing waits for the reply.
    let (status, reply) = post_json(
        us,
        "/api/v1/parcels",
        &json!({"reply_to": id, "data": {"ok": true}}),
    );
    assert_eq!(status, 201, "{reply}");
    let reply_id = reply["id"].as_str().unwrap().to_owned();
    let reply_state = || {
        us.get(&format!("/api/v1/parcels/{reply_id}"))
            .unwrap_or(Value::Null)
    };
    acme.wait(eu, "the reply's not-here back across the bus", || {
        reply_state()["receipts"].as_array().is_some_and(|r| {
            r.iter()
                .any(|r| r["said"] == "not_here" && r["reason"] == "nothing_to_answer")
        })
    });
    parcels_start_runs_and_come_back_read((eu, us), globex);
}

/// M5.5d (`parcels/depots/uses`, `held`): us's `ship` switched on, the Parcel waiting in its
/// depot starts a run, which reads it once it succeeds; one sent waiting for `read` comes back
/// `read` at eu; the one refused `full` comes again once there is room, and runs too.
pub(super) fn parcels_start_runs_and_come_back_read(
    (eu, us): (&Standalone, &Standalone),
    globex: &PostmanProcess,
) {
    let (code, out, err) = us.cli(&["dags", "unpause", "ship"]);
    assert_eq!(code, 0, "{out}{err}");
    globex.wait(us, "a run for the Parcel waiting", || {
        us.runs("ship").iter().any(|run| run["state"] == "success")
    });
    let (status, sent) = post_json(
        eu,
        "/api/v1/parcels",
        &json!({"to": "globex/prod-us", "depot": "orders", "key": "o-2", "wait_for": "read"}),
    );
    assert_eq!(status, 201, "{sent}");
    let id = sent["id"].as_str().unwrap().to_owned();
    globex.wait(us, "its run read it, read back at eu", || {
        eu.get(&format!("/api/v1/parcels/{id}"))
            .is_some_and(|shown| shown["state"] == "read")
    });
    // A run per Parcel: the one waiting, this one, and the one refused `full` before, which
    // came again until the depot had room (`parcels/guarantee/no-silent-loss`).
    globex.wait(us, "a run per Parcel, each read", || {
        let runs = us.runs("ship");
        runs.len() == 3 && runs.iter().all(|run| run["state"] == "success")
    });
    // Decision 557: refused by its run, which succeeds; eu hears it, with why and by which DAG,
    // and a repeat after it is told the same.
    let (status, sent) = post_json(
        eu,
        "/api/v1/parcels",
        &json!({"to": "globex/prod-us", "depot": "orders", "key": "o-3", "wait_for": "read",
            "data": {"bad": "no such customer"}}),
    );
    assert_eq!(status, 201, "{sent}");
    let shown_at = format!("/api/v1/parcels/{}", sent["id"].as_str().unwrap());
    globex.wait(us, "its run refused it, refused back at eu", || {
        eu.get(&shown_at)
            .is_some_and(|shown| shown["state"] == "refused")
    });
    let shown = eu.get(&shown_at).unwrap();
    let refused: Vec<(&str, Option<&str>)> = shown["receipts"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["said"] == "refused")
        .map(|r| (r["reason"].as_str().unwrap_or_default(), r["dag"].as_str()))
        .collect();
    for dag in [None, Some("ship")] {
        assert!(refused.contains(&("no such customer", dag)), "{shown}");
    }
    let runs = us.runs("ship");
    assert!(runs.iter().all(|run| run["state"] == "success"), "{runs:?}");
}

#[test]
fn two_federations_exchange_parcels_over_kafka() {
    let servers = std::env::var("SCHEDR_TEST_KAFKA").expect(
        "SCHEDR_TEST_KAFKA: a Kafka broker's host:port (`make test-integration` starts one)",
    );
    two_federations_exchange_parcels_over(&format!(
        "[[postman.buses]]\nname = \"main\"\nkind = \"kafka\"\nprefix = \"{}\"\n\
         [postman.buses.kafka]\n\"bootstrap.servers\" = \"{servers}\"\n\
         \"auto.offset.reset\" = \"latest\"\n",
        bus_prefix()
    ));
}

#[test]
fn two_federations_exchange_parcels_over_rabbitmq() {
    let url = std::env::var("SCHEDR_TEST_RABBITMQ").expect(
        "SCHEDR_TEST_RABBITMQ: a RabbitMQ broker's amqp:// URL (`make test-integration` starts one)",
    );
    let password = std::env::var("SCHEDR_TEST_RABBITMQ_PASSWORD_FILE")
        .expect("SCHEDR_TEST_RABBITMQ_PASSWORD_FILE: its user's password in a file");
    two_federations_exchange_parcels_over(&format!(
        "[[postman.buses]]\nname = \"main\"\nkind = \"rabbitmq\"\nprefix = \"{}\"\n\
         [postman.buses.rabbitmq]\nurl = \"{url}\"\npassword_file = \"{password}\"\n",
        bus_prefix()
    ));
}
