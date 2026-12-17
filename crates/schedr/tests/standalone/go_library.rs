//! A federation made with the Go library (`go/`) alone, its test program `go/internal/peer`, beside
//! a schedr deployment behind a real postman, over real buses (`messages/bus/wire`: the format is a
//! contract other programs implement).

use std::io::Write as _;

use pretty_assertions::assert_eq;

use super::messages::{
    PostmanProcess, bus_prefix, mailbox_from_log, parcelling_from, post_json, postman_key,
};
use super::*;

/// The Go program running as a federation, what it said so far in `said`.
struct GoPeer {
    child: Child,
    said: PathBuf,
}

impl GoPeer {
    fn program() -> String {
        std::env::var("SCHEDR_TEST_GO_PEER").expect(
            "SCHEDR_TEST_GO_PEER: the built `go/internal/peer` (`make test-integration` builds it)",
        )
    }

    fn start(dir: &Path, config: &Value) -> Self {
        let file = dir.join("peer.json");
        std::fs::write(&file, config.to_string()).unwrap();
        let said = dir.join("peer.log");
        let out = std::fs::File::create(&said).unwrap();
        let child = Command::new(Self::program())
            .arg("run")
            .arg(&file)
            .stdout(Stdio::from(out.try_clone().unwrap()))
            .stderr(Stdio::from(out))
            .spawn()
            .unwrap();
        Self { child, said }
    }

    /// What it said, a JSON object a line, its errors left out.
    fn lines(&self) -> Vec<Value> {
        std::fs::read_to_string(&self.said)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect()
    }
}

impl Drop for GoPeer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A postman's configuration as the library writes it, from `config`.
fn postman_toml(dir: &Path, config: &Value) -> String {
    let file = dir.join("postman.json");
    let mut written = std::fs::File::create(&file).unwrap();
    written.write_all(config.to_string().as_bytes()).unwrap();
    let out = Command::new(GoPeer::program())
        .arg("config")
        .arg(&file)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    String::from_utf8(out.stdout).unwrap()
}

/// Federation `globex` is the Go program, its Parcels from `globex/prod-go` to acme's eu, whose
/// postman's configuration the library wrote. Its Parcel starts a run in eu and is read, the one
/// eu's run refuses comes back `refused` with why, naming the DAG; eu's Parcels are taken, read and
/// refused there, repeats and probes answered; one to a depot it hasn't is hinted at.
fn a_go_federation_exchanges_parcels(bus: &Value, postman_bus: &Value) {
    let dir = TempDir::new().unwrap();
    let eu = parcelling_from("prod-eu", "globex/prod-go", dir.path());
    let (code, out, err) = eu.cli(&["dags", "unpause", "ship"]);
    assert_eq!(code, 0, "{out}{err}");
    let (acme_key, acme_public) = postman_key(dir.path(), "acme");
    let (go_key, go_public) = postman_key(dir.path(), "globex");
    let view_port = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .unwrap()
        .port();
    let written = postman_toml(
        dir.path(),
        &json!({
            "ID": "acme-postman", "Federation": "acme", "KeyFile": acme_key, "ViewPort": view_port,
            "Deployments": [{"Name": "eu", "URL": mailbox_from_log(&eu),
                "TokenFile": dir.path().join("prod-eu-token")}],
            "Peers": [{"Name": "globex", "Keys": [go_public]}],
            "Buses": [postman_bus],
        }),
    );
    let config = format!("[ops]\nport = 0\n[tls]\nmode = \"mesh\"\n{written}");
    let acme = PostmanProcess::start(dir.path(), "acme", &config);
    let mut peer = json!({"federation": "globex", "sender": "prod-go", "postman": "go-postman",
        "key_file": go_key, "peer_name": "acme", "peer_key": acme_public, "to": "acme/prod-eu"});
    for (name, value) in bus.as_object().unwrap() {
        peer[name] = value.clone();
    }
    let go = GoPeer::start(dir.path(), &peer);
    let both = |what: &str, check: &dyn Fn() -> bool| {
        let deadline = Instant::now() + Duration::from_secs(90);
        while !check() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {what}\n--- go ---\n{:#?}\n{}\n--- postman ---\n{}\n--- eu ---\n{}",
                go.lines(),
                std::fs::read_to_string(&go.said).unwrap_or_default(),
                acme.log(),
                eu.log()
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    };
    let heard = |data: &Value, state: &str, reason: &str| {
        go.lines()
            .iter()
            .any(|l| l["sent"] == *data && l["state"] == state && l["reason"] == reason)
    };
    both("the Go program's Parcel read in eu", &|| {
        heard(&json!({"from": "go"}), "read", "")
    });
    let bad = json!({"bad": "not from go"});
    both("its other one refused, saying why", &|| {
        heard(&bad, "refused", "not from go")
    });
    both("which DAG refused it", &|| {
        go.lines()
            .iter()
            .any(|l| l["sent"] == bad && l["said"] == "refused" && l["dag"] == "ship")
    });
    let runs = eu.runs("ship");
    assert_eq!(runs.len(), 2, "each taken once: {runs:?}");
    // The other way: eu's Parcels to the Go program.
    let send = |depot: &str, data: Value| {
        let (status, sent) = post_json(
            &eu,
            "/api/v1/parcels",
            &json!({"to": "globex/prod-go", "depot": depot, "wait_for": "read", "data": data,
                "annotations": {"trace.id": "ab"}}),
        );
        assert_eq!(status, 201, "{sent}");
        format!("/api/v1/parcels/{}", sent["id"].as_str().unwrap())
    };
    let read = send("orders", json!({"n": 1}));
    let refused = send("orders", json!({"bad": "no such customer"}));
    let nowhere = send("invoices", json!(1));
    let shown = |at: &str| eu.get(at).unwrap_or(Value::Null);
    both("eu's Parcel read by the Go program", &|| {
        shown(&read)["state"] == "read"
    });
    both("eu's other one refused by it", &|| {
        shown(&refused)["state"] == "refused"
    });
    let has = |at: &str, said: &str, reason: &str| {
        shown(at)["receipts"]
            .as_array()
            .is_some_and(|r| r.iter().any(|r| r["said"] == said && r["reason"] == reason))
    };
    assert!(
        has(&refused, "refused", "no such customer"),
        "{}",
        shown(&refused)
    );
    both("a hint for a depot it hasn't", &|| {
        has(&nowhere, "not_here", "no_depot")
    });
    let took = go.lines();
    let took = took.iter().filter(|l| !l["took"].is_null()).count();
    assert_eq!(took, 2, "each taken once: {:#?}", go.lines());
}

#[test]
fn a_go_federation_exchanges_parcels_over_kafka() {
    let servers = std::env::var("SCHEDR_TEST_KAFKA").expect(
        "SCHEDR_TEST_KAFKA: a Kafka broker's host:port (`make test-integration` starts one)",
    );
    let prefix = bus_prefix();
    a_go_federation_exchanges_parcels(
        &json!({"kafka": servers, "prefix": prefix}),
        &json!({"Name": "main", "Prefix": prefix,
            "Kafka": {"bootstrap.servers": servers, "auto.offset.reset": "latest"}}),
    );
}

#[test]
fn a_go_federation_exchanges_parcels_over_rabbitmq() {
    let url = std::env::var("SCHEDR_TEST_RABBITMQ").expect(
        "SCHEDR_TEST_RABBITMQ: a RabbitMQ broker's amqp:// URL (`make test-integration` starts one)",
    );
    let password = std::env::var("SCHEDR_TEST_RABBITMQ_PASSWORD_FILE")
        .expect("SCHEDR_TEST_RABBITMQ_PASSWORD_FILE: its user's password in a file");
    let prefix = bus_prefix();
    a_go_federation_exchanges_parcels(
        &json!({"rabbitmq": url, "password_file": password, "prefix": prefix}),
        &json!({"Name": "main", "Prefix": prefix,
            "RabbitMQ": {"URL": url, "PasswordFile": password}}),
    );
}
