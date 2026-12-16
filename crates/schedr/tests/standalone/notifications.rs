//! Notifications: webhooks and mail.

use pretty_assertions::assert_eq;

use super::*;

/// What a webhook receiver got: each POST's path and body.
pub(super) type Received = std::sync::Arc<std::sync::Mutex<Vec<(String, Value)>>>;

/// A webhook receiver on 127.0.0.1: answers 200 to each POST, keeping its path and body.
pub(super) fn webhook_receiver() -> (String, Received) {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let got = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let kept = got.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut request = Vec::new();
            let mut buffer = [0; 8192];
            let (head, body) = loop {
                let Ok(read) = stream.read(&mut buffer) else {
                    break (String::new(), String::new());
                };
                if read == 0 {
                    break (String::new(), String::new());
                }
                request.extend_from_slice(&buffer[..read]);
                let text = String::from_utf8_lossy(&request).into_owned();
                if let Some((head, body)) = text.split_once("\r\n\r\n") {
                    let length = head
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                        })
                        .unwrap_or(0);
                    if body.len() >= length {
                        break (head.to_owned(), body.to_owned());
                    }
                }
            };
            let path = head.split(' ').nth(1).unwrap_or_default().to_owned();
            if let Ok(value) = serde_json::from_str(&body) {
                kept.lock().unwrap().push((path, value));
            }
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
        }
    });
    (base, got)
}

#[test]
fn a_failed_run_sends_its_webhooks_a_pure_cancel_none_and_a_task_its_own() {
    let (base, got) = webhook_receiver();
    let schedr = format!("{BINARY:?}");
    let dag = format!(
        r#"
import time
from schedr import CommandOperator, Dag, Notify, WebhookChannel, notify, task

relay = WebhookChannel(
    "relay",
    url="{base}/relay",
    body={{"title": t"[etl] {{notify.dag}} {{notify.event}}", "tasks": notify.failed_tasks,
          "rows": notify.data["rows"]}},
)

@task
def broken() -> None:
    raise ValueError("source is down")

@task
def report() -> None:
    relay.send("loaded", data={{"rows": 12}})

@task
def slow() -> None:
    time.sleep(120)

with Dag("fails", notify=[relay, "ops"]):
    broken()

with Dag("reports", notify={{relay: [Notify.RUN_FAILED]}}):
    report() >> CommandOperator("tell", [{schedr}, "task-ctx", "notify", "relay", "--text", "told",
                                         "--data", '{{"rows": 3}}'])

with Dag("cancelled", notify=[relay, "ops"]):
    slow()
"#
    );
    let config = format!(
        "\n[notifications]\ndag_urls = [\"{base}/\"]\n\n\
         [notifications.channels.ops]\ntype = \"webhook\"\nurl = \"{base}/ops\"\n"
    );
    let standalone = Standalone::start_configured(
        &[("notify.py", &dag)],
        None,
        &[],
        &config,
        &[("SCHEDR_HIDDEN__MASTER__OUTBOX_POLL", "100ms")],
    );
    standalone.wait("the DAGs", || {
        standalone.dag_ids() == ["cancelled", "fails", "reports"]
    });

    let failed = standalone.trigger("fails");
    standalone.wait_for_state(&failed, "failed");
    standalone.wait("two webhooks", || got.lock().unwrap().len() == 2);
    let mut sent = got.lock().unwrap().clone();
    sent.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(sent[0].0, "/ops");
    assert_eq!(sent[0].1["event"], "RUN_FAILED");
    assert_eq!(sent[0].1["run"], failed.as_str());
    assert_eq!(
        sent[0].1["failed_tasks"],
        json!([{"task": "broken", "error": "ValueError: source is down"}])
    );
    assert_eq!(sent[1].0, "/relay");
    assert_eq!(
        sent[1].1,
        json!({"title": "[etl] fails RUN_FAILED",
               "tasks": [{"task": "broken", "error": "ValueError: source is down"}],
               "rows": null})
    );

    let reports = standalone.trigger("reports");
    standalone.wait_for_state(&reports, "success");
    standalone.wait("the tasks' messages", || got.lock().unwrap().len() == 4);
    assert_eq!(
        got.lock().unwrap()[2..],
        [
            (
                "/relay".to_owned(),
                json!({"title": "[etl] reports MESSAGE", "tasks": [], "rows": 12})
            ),
            (
                "/relay".to_owned(),
                json!({"title": "[etl] reports MESSAGE", "tasks": [], "rows": 3})
            ),
        ]
    );

    let cancelled = standalone.trigger("cancelled");
    standalone.wait("the task to run", || {
        let attempts = standalone.get(&format!("/api/v1/runs/{cancelled}/tasks/slow/attempts"));
        attempts.is_some_and(|a| a["attempts"].as_array().is_some_and(|a| !a.is_empty()))
    });
    let (code, _, err) = standalone.cli(&["runs", "cancel", &cancelled]);
    assert_eq!(code, 0, "{err}");
    standalone.wait_for_state(&cancelled, "cancelled");
    // A few sender passes: nothing more arrives.
    std::thread::sleep(Duration::from_millis(800));
    assert_eq!(got.lock().unwrap().len(), 4);
}

/// M5.2i8 (DN18, DN28): `RUN_STARTED` tells of each run with its reason, `EVENT_POSTED` of each
/// event posted to the DAGs listening for its name, a repeat of a key too; `details` holds
/// both, a manual run's DAG gets its own once.
#[test]
fn a_run_started_and_an_event_posted_are_told_with_their_details() {
    let (base, got) = webhook_receiver();
    let dag = r#"
from schedr import Dag, EventNamed, Notify, dag_ctx, task, wait_for

@task
def ship(order: str) -> None:
    print("shipped", order)

# Listens by a wait step only, no run of it going (agy's review of M5.2i8).
with Dag("packer", notify={"ops": [Notify.EVENT_POSTED]}):
    wait_for(EventNamed("paid"))

@task
def hello() -> None:
    print("hello")

with Dag("ship", trigger=EventNamed("paid"),
         notify={"ops": [Notify.RUN_STARTED, Notify.EVENT_POSTED]}):
    ship(dag_ctx.event.key)

with Dag("plain", notify={"ops": [Notify.RUN_STARTED]}):
    hello()
"#;
    let config =
        format!("\n[notifications.channels.ops]\ntype = \"webhook\"\nurl = \"{base}/ops\"\n");
    let standalone = Standalone::start_configured(
        &[("started.py", dag)],
        None,
        &[],
        &config,
        &[("SCHEDR_HIDDEN__MASTER__OUTBOX_POLL", "100ms")],
    );
    standalone.wait("the DAGs", || {
        standalone.dag_ids() == ["packer", "plain", "ship"]
    });
    let (code, _, err) = standalone.cli(&["dags", "unpause", "ship"]);
    assert_eq!(code, 0, "{err}");

    let plain = standalone.trigger("plain");
    standalone.wait_for_state(&plain, "success");
    standalone.wait("RUN_STARTED", || got.lock().unwrap().len() == 1);
    let sent = got.lock().unwrap()[0].1.clone();
    assert_eq!(sent["event"], "RUN_STARTED", "{sent}");
    assert_eq!(sent["run"], plain.as_str());
    assert_eq!(sent["details"]["reason"], "manual", "{sent}");

    let post = |key: &str| {
        let event = standalone.cli_json(&["events", "post", "paid", "--key", key]);
        assert_eq!(event["name"], "paid", "{event}");
    };
    post("o-1");
    standalone.wait("a run of ship", || standalone.runs("ship").len() == 1);
    standalone.wait("EVENT_POSTED twice and RUN_STARTED", || {
        got.lock().unwrap().len() == 4
    });
    // A key seen before starts none: still told of.
    post("o-1");
    standalone.wait("the repeat's EVENT_POSTED", || {
        got.lock().unwrap().len() == 6
    });
    let sent: Vec<Value> = got.lock().unwrap()[1..]
        .iter()
        .map(|(_, b)| b.clone())
        .collect();
    let of = |event: &str| -> Vec<&Value> { sent.iter().filter(|b| b["event"] == event).collect() };
    let posted = of("EVENT_POSTED");
    let to =
        |dag: &str| -> Vec<&Value> { posted.iter().copied().filter(|b| b["dag"] == dag).collect() };
    let (ship, packer) = (to("ship"), to("packer"));
    assert_eq!((ship.len(), packer.len()), (2, 2), "{sent:?}");
    assert_eq!(ship[0]["run"], Value::Null);
    assert_eq!(
        ship[0]["details"],
        json!({"name": "paid", "key": "o-1", "listens": "trigger",
               "posted_by": ship[0]["details"]["posted_by"]})
    );
    assert_eq!(ship[1]["details"], ship[0]["details"], "{sent:?}");
    assert_eq!(packer[0]["details"]["listens"], "wait_step", "{sent:?}");
    let started = of("RUN_STARTED");
    assert_eq!(started.len(), 1, "{sent:?}");
    assert_eq!(
        started[0]["details"],
        json!({"reason": "trigger", "key": "o-1"})
    );
    assert_eq!(started[0]["run"], standalone.runs("ship")[0]["run_id"]);
    // A few sender passes: nothing more.
    std::thread::sleep(Duration::from_millis(800));
    assert_eq!(got.lock().unwrap().len(), 6);
}

/// A mail server on 127.0.0.1 speaking just enough SMTP, keeping each message's DATA.
pub(super) fn smtp_receiver() -> (u16, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
    use std::io::{BufRead, BufReader, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let got = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let kept = got.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let Ok(reader) = stream.try_clone() else {
                continue;
            };
            let mut lines = BufReader::new(reader).lines();
            let _ = stream.write_all(b"220 test ready\r\n");
            while let Some(Ok(line)) = lines.next() {
                let upper = line.to_ascii_uppercase();
                if upper.starts_with("DATA") {
                    let _ = stream.write_all(b"354 go on\r\n");
                    let mut data = String::new();
                    for line in lines.by_ref() {
                        let Ok(line) = line else { break };
                        if line == "." {
                            break;
                        }
                        data.push_str(&line);
                        data.push('\n');
                    }
                    kept.lock().unwrap().push(data);
                    let _ = stream.write_all(b"250 queued\r\n");
                } else if upper.starts_with("QUIT") {
                    let _ = stream.write_all(b"221 bye\r\n");
                    break;
                } else {
                    let _ = stream.write_all(b"250 ok\r\n");
                }
            }
        }
    });
    (port, got)
}

#[test]
fn a_failed_run_mails_its_email_channel_a_pure_cancel_doesnt_and_a_task_mails_its_own() {
    let (port, got) = smtp_receiver();
    let dag = r#"
import time
from schedr import Dag, api, task

@task
def broken() -> None:
    raise ValueError("source is down")

@task
def report() -> None:
    api.notify("oncall", text="report ready", data={"rows": 12})

@task
def slow() -> None:
    time.sleep(120)

with Dag("fails", notify=["oncall"]):
    broken()

with Dag("reports"):
    report()

with Dag("cancelled", notify=["oncall"]):
    slow()
"#;
    let config = format!(
        "\n[notifications.smtp]\nhost = \"127.0.0.1\"\nport = {port}\ntls = \"none\"\n\
         from = \"schedr <schedr@example.com>\"\n\n\
         [notifications.channels.oncall]\ntype = \"email\"\nto = [\"oncall@example.com\"]\n"
    );
    let standalone = Standalone::start_configured(
        &[("mail.py", dag)],
        None,
        &[],
        &config,
        &[("SCHEDR_HIDDEN__MASTER__OUTBOX_POLL", "100ms")],
    );
    standalone.wait("the DAGs", || {
        standalone.dag_ids() == ["cancelled", "fails", "reports"]
    });

    let failed = standalone.trigger("fails");
    standalone.wait_for_state(&failed, "failed");
    standalone.wait("an email", || got.lock().unwrap().len() == 1);
    // Long headers are folded onto the next line, starting with a space.
    let mail = got.lock().unwrap()[0].replace("\n ", " ");
    for part in [
        "To: oncall@example.com",
        &format!("Subject: DAG `fails`: run {failed} failed (failed: broken)"),
        "broken: ValueError: source is down",
    ] {
        assert!(mail.contains(part), "{part} in:\n{mail}");
    }

    let reports = standalone.trigger("reports");
    standalone.wait_for_state(&reports, "success");
    standalone.wait("the task's email", || got.lock().unwrap().len() == 2);
    let mail = got.lock().unwrap()[1].clone();
    assert!(mail.contains("Subject: report ready"), "{mail}");
    assert!(mail.contains("\"rows\": 12"), "{mail}");

    let cancelled = standalone.trigger("cancelled");
    standalone.wait("the task to run", || {
        let attempts = standalone.get(&format!("/api/v1/runs/{cancelled}/tasks/slow/attempts"));
        attempts.is_some_and(|a| a["attempts"].as_array().is_some_and(|a| !a.is_empty()))
    });
    let (code, _, err) = standalone.cli(&["runs", "cancel", &cancelled]);
    assert_eq!(code, 0, "{err}");
    standalone.wait_for_state(&cancelled, "cancelled");
    std::thread::sleep(Duration::from_millis(800));
    assert_eq!(got.lock().unwrap().len(), 2);
}
