use super::*;
use schedr_extension::protocol::ServiceCaller;
use schedr_model::WorkId;

#[test]
fn restarts_wait_longer_each_time_up_to_the_most() {
    let timings = ServiceTimings::default();
    let first = timings.next(None);
    assert_eq!(first, Duration::from_secs(1));
    assert_eq!(timings.next(Some(first)), Duration::from_secs(2));
    assert_eq!(
        timings.next(Some(Duration::from_secs(50))),
        Duration::from_mins(1)
    );
}

/// Grok's review: a service's line with no end is logged in pieces, never held whole.
#[tokio::test]
async fn a_long_line_is_read_in_pieces() {
    let mut text = vec![b'a'; 40 * 1024];
    text.extend_from_slice(b"\nend\n");
    let mut lines: Vec<usize> = Vec::new();
    read_lines(text.as_slice(), |line| lines.push(line.len())).await;
    assert_eq!(lines, [MAX_LINE, MAX_LINE, 40 * 1024 - 2 * MAX_LINE + 1, 4]);
}

#[test]
fn versions_compare_by_their_numbers() {
    assert_eq!(version_order("1.10", "1.2"), std::cmp::Ordering::Greater);
    assert_eq!(version_order("2.0", "10.0"), std::cmp::Ordering::Less);
}

// The supervisor against a fake service in plain Python speaking the control protocol: the
// faults agy's review of M5.2i9 found, each proved here.

use schedr_model::extension::{Declarations, EventKind, ExtensionEvent};
use tempfile::TempDir;

use crate::secrets::MemoryStorage;

/// A Python 3: the fake service imports nothing of schedr.
fn python() -> PathBuf {
    std::env::var_os("SCHEDR_TEST_PYTHON").map_or_else(|| PathBuf::from("python3"), PathBuf::from)
}

/// The fake service: `MODE` says what it does after its hello.
const FAKE: &str = r#"
import json, os, socket, struct, sys, threading, time
s = socket.socket(fileno=int(os.environ["SCHEDR_SERVICE_FD"]))
def send(m):
    b = json.dumps(m).encode()
    s.sendall(struct.pack(">I", len(b)) + b)
def recv():
    h = b""
    while len(h) < 4:
        c = s.recv(4 - len(h))
        if not c:
            sys.exit(0)
        h += c
    n = struct.unpack(">I", h)[0]
    b = b""
    while len(b) < n:
        b += s.recv(n - len(b))
    return json.loads(b)
mode = os.environ["MODE"]
hello = {"type": "hello", "schedr_version": "x", "mode": "service", "protocol": 1,
         "name": "fake", "versions": ["1.0", "2.0"]}
if mode in ("offer", "offer-twice"):
    hello["methods"] = ["echo", "fail", "slow"] + (["echo"] if mode == "offer-twice" else [])
    hello["signatures"] = {"echo": "fp-echo"}
send(hello)
welcome = recv()
if mode == "never_ready":
    time.sleep(60)
if mode == "grow_starting":
    grown = bytearray(64 << 20)
    grown[::4096] = b"x" * len(grown[::4096])
    time.sleep(60)
if mode == "slow_ready":
    time.sleep(1.5)
send({"type": "ready"})
if mode == "crash_once" and not os.path.exists("crashed"):
    open("crashed", "w").close()
    sys.exit(1)
if mode == "flood":
    for _ in range(50000):
        send({"type": "secret_get", "secret": {"path": "svc", "key": "token"}})
CONNECTIONS = [0]
def answer_calls(fd, caller, version):
    # A caller's connection: each call answered with its arguments, who it is, the version and
    # which connection it came on; `fail` fails, `slow` answers after 2 s.
    CONNECTIONS[0] += 1
    connection = CONNECTIONS[0]
    c = socket.socket(fileno=fd)
    while True:
        h = b""
        while len(h) < 4:
            got = c.recv(4 - len(h))
            if not got:
                return
            h += got
        n = struct.unpack(">I", h)[0]
        b = b""
        while len(b) < n:
            b += c.recv(n - len(b))
        m = json.loads(b)
        if m["method"] == "fail":
            r = {"type": "call_failed", "id": m["id"], "message": "upstream connection broke"}
        else:
            if m["method"] == "slow":
                time.sleep(2)
            r = {"type": "answer", "id": m["id"],
                 "result": {"args": m["args"], "caller": caller, "version": version,
                            "connection": connection}}
        r = json.dumps(r).encode()
        try:
            c.sendall(struct.pack(">I", len(r)) + r)
        except OSError:
            return
if mode in ("serve", "offer", "offer-twice", "crash_once"):
    while True:
        h, anc, _, _ = s.recvmsg(4, socket.CMSG_SPACE(4))
        if not h:
            sys.exit(0)
        while len(h) < 4:
            h += s.recv(4 - len(h))
        n = struct.unpack(">I", h)[0]
        b = b""
        while len(b) < n:
            b += s.recv(n - len(b))
        m = json.loads(b)
        if m["type"] == "attempt_connected":
            if mode in ("offer", "offer-twice"):
                fd = struct.unpack("i", anc[0][2][:4])[0]
                threading.Thread(target=answer_calls,
                                 args=(fd, m.get("caller"), m["task"]["version"]),
                                 daemon=True).start()
            send({"type": "attempt_accepted", "attempt_id": m["attempt_id"]})
        elif m["type"] in ("drained", "resumed"):
            send({"type": "status", "phase": m["type"]})
if mode == "tell":
    token = welcome["secrets"][0]["value"]
    send({"type": "status", "phase": "connecting", "message": "using " + token})
    send({"type": "metrics", "points": [{"name": "jobs", "labels": {"detail": token}, "value": 1}]})
time.sleep(60)
"#;

pub(crate) struct Fake {
    _dir: TempDir,
    pub(crate) services: Services,
    figures: Figures,
    pub(crate) stop: watch::Sender<bool>,
}

pub(crate) fn start(mode: &str, change: impl FnOnce(&mut ServiceSpec)) -> Fake {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("fake.py");
    std::fs::write(&script, FAKE).unwrap();
    let mut spec = ServiceSpec {
        extension: "fake".to_owned(),
        config: ServiceConfig {
            command: vec![
                python().to_string_lossy().into_owned(),
                script.to_string_lossy().into_owned(),
            ],
            ready_timeout: Duration::from_secs(30),
            memory: 256 << 20,
            restarts: 5,
            timeouts: 2,
            accept_timeout: Duration::from_millis(500),
            settle: Duration::from_hours(24),
            secrets: Vec::new(),
            builtin_metrics: schedr_model::extension::BUILTIN_SERVICE_METRICS
                .map(str::to_owned)
                .to_vec(),
        },
        versions: BTreeSet::from(["1.0".to_owned(), "2.0".to_owned()]),
        env: BTreeMap::from([
            ("MODE".to_owned(), mode.to_owned()),
            ("PATH".to_owned(), std::env::var("PATH").unwrap_or_default()),
        ]),
        working_dir: dir.path().to_owned(),
        grace: Duration::from_secs(1),
        timings: ServiceTimings {
            backoff_first: Duration::from_secs(10),
            backoff_max: Duration::from_secs(10),
        },
        declarations: Declarations::default(),
        max_series: 10,
    };
    change(&mut spec);
    let secret = MemoryStorage::new([(
        schedr_model::secret::SecretName::new("svc", Some("token")),
        "TOPSECRET_VALUE_1".to_owned(),
    )]);
    let figures = Figures::default();
    let deps = ServiceDeps {
        secrets: Arc::new(SecretStores::for_test(secret)),
        figures: figures.clone(),
        proc_root: PathBuf::from("/proc"),
        memory_interval: Duration::from_millis(200),
    };
    let (stop, stopping) = watch::channel(false);
    let services = Services::start(vec![spec], &deps, &stopping);
    Fake {
        _dir: dir,
        services,
        figures,
        stop,
    }
}

impl Fake {
    pub(crate) fn state(&self) -> State {
        self.services.state("fake").unwrap()
    }

    pub(crate) async fn until(&self, what: &str, mut check: impl FnMut(&Self) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while !check(self) {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {what}: {:?}",
                self.state()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// Events of `kind` seen so far, kept across calls in `seen`.
fn events(figures: &Figures, seen: &mut Vec<ExtensionEvent>, kind: EventKind) -> Vec<String> {
    seen.extend(figures.take_events());
    seen.iter()
        .filter(|e| e.kind == kind)
        .map(|e| e.message.clone())
        .collect()
}

/// A worker stopping while its service starts stops it, not waiting for its ready.
#[tokio::test]
async fn a_service_starting_is_stopped_with_the_worker() {
    let fake = start("never_ready", |_| {});
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(fake.state(), State::Starting);
    fake.stop.send_replace(true);
    fake.until("the service stopped", |f| f.state() == State::Stopped)
        .await;
}

/// A service not reading its control socket is taken for crashed once a write past its bound
/// fails, not waited on for ever.
#[tokio::test]
async fn a_service_not_reading_its_socket_is_taken_for_crashed() {
    let fake = start("flood", |_| {});
    let mut seen = Vec::new();
    fake.until("the crash", |f| {
        !events(&f.figures, &mut seen, EventKind::ServiceCrashed).is_empty()
    })
    .await;
    let crashed = events(&fake.figures, &mut seen, EventKind::ServiceCrashed);
    assert!(crashed[0].contains("not read within"), "{crashed:?}");
}

/// What a service tells is masked with its secrets; its metric points are kept under its
/// configured declarations, no plugin needed.
#[tokio::test]
async fn a_services_status_and_labels_are_masked_and_its_points_kept() {
    let fake = start("tell", |spec| {
        spec.config.secrets = vec![schedr_model::secret::SecretName::new("svc", Some("token"))];
        spec.declarations = serde_json::from_value(serde_json::json!({
            "metrics": [{"name": "jobs", "kind": "counter", "help": "Jobs",
                         "labels": [{"name": "detail"}]}]
        }))
        .unwrap();
    });
    let mut seen = Vec::new();
    fake.until("its status", |f| {
        !events(&f.figures, &mut seen, EventKind::ServiceStatus).is_empty()
    })
    .await;
    let status = events(&fake.figures, &mut seen, EventKind::ServiceStatus);
    assert!(!status[0].contains("TOPSECRET_VALUE_1"), "{status:?}");
    let figures = serde_json::to_string(&fake.figures.take_figures()).unwrap();
    assert!(figures.contains("\"jobs\""), "kept: {figures}");
    assert!(!figures.contains("TOPSECRET_VALUE_1"), "masked: {figures}");
}

/// Timed-out attempts count per run, and a permit left from an earlier streak doesn't reset a
/// live count: two in a row after a success take it for hung.
#[tokio::test]
async fn timeouts_count_per_run_and_an_old_streak_resets_nothing() {
    let fake = start("slow_ready", |_| {});
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(fake.state(), State::Starting);
    // A streak reaching the limit while it starts (a permit left), then a success.
    fake.services.attempt_ended("fake", 1, true);
    fake.services.attempt_ended("fake", 1, true);
    fake.services.attempt_ended("fake", 1, false);
    fake.until("ready", |f| matches!(f.state(), State::Ready(_)))
        .await;
    // Another run's attempts count for nothing.
    fake.services.attempt_ended("fake", 7, true);
    fake.services.attempt_ended("fake", 7, true);
    fake.services.attempt_ended("fake", 1, true);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        matches!(fake.state(), State::Ready(_)),
        "{:?}",
        fake.state()
    );
    fake.services.attempt_ended("fake", 1, true);
    let mut seen = Vec::new();
    fake.until("taken for hung", |f| {
        !events(&f.figures, &mut seen, EventKind::ServiceCrashed).is_empty()
    })
    .await;
    let crashed = events(&fake.figures, &mut seen, EventKind::ServiceCrashed);
    assert!(crashed[0].contains("timed out in a row"), "{crashed:?}");
}

/// A service growing past its memory while it starts is killed then, not once ready.
#[tokio::test]
async fn a_service_past_its_memory_while_starting_is_killed() {
    let fake = start("grow_starting", |spec| spec.config.memory = 16 << 20);
    let mut seen = Vec::new();
    fake.until("the memory kill", |f| {
        !events(&f.figures, &mut seen, EventKind::ServiceMemoryKilled).is_empty()
    })
    .await;
}

/// The main path: an attempt connected and accepted, a maintenance drain and resume told, and
/// the worker's stop waiting for the attempt connected.
#[tokio::test]
async fn an_attempt_connects_the_drain_is_told_and_the_stop_waits_for_it() {
    // Its extension's metrics configured: its version declared, so its built-ins are kept.
    let fake = start("serve", |spec| {
        spec.declarations = serde_json::from_value(serde_json::json!({
            "metrics": [{"name": "jobs", "kind": "counter", "help": "Jobs"}]
        }))
        .unwrap();
    });
    fake.until("ready", |f| matches!(f.state(), State::Ready(_)))
        .await;
    assert_eq!(fake.services.not_ready("fake", "1.0"), None);
    assert!(fake.services.not_ready("fake", "9.9").is_some());
    // A Python caller (decision 536): ready at any one of its versions; no service, refused.
    let versions = |v: &[&str]| v.iter().map(|v| (*v).to_owned()).collect::<Vec<_>>();
    assert_eq!(
        fake.services
            .callers_not_ready("fake", &versions(&["9.9", "1.0"])),
        None
    );
    assert!(
        fake.services
            .callers_not_ready("fake", &versions(&["9.9"]))
            .is_some()
    );
    let (why, _) = fake
        .services
        .callers_not_ready("spark", &versions(&["1.0"]))
        .unwrap();
    assert!(why.contains("no service"), "{why}");
    let task = ServiceTask {
        name: "fake".to_owned(),
        version: "1.0".to_owned(),
    };
    let link = fake
        .services
        .connect(&WorkId::new("a-1"), task.clone())
        .await
        .unwrap();
    assert_eq!(link.run(), 1);
    // Its built-in metrics (M5.2i12): its accept time, timed by the worker, and its memory,
    // measured each memory check, beside its extension's own.
    let (mut accepted, mut memory) = (false, false);
    fake.until("its built-in metrics", |f| {
        for extension in f.figures.take_figures() {
            for metric in extension.metrics {
                let observed = metric
                    .series
                    .iter()
                    .any(|s| s.value > 0.0 || s.counts.iter().sum::<u64>() > 0);
                accepted |= metric.name == "service_accept_seconds" && observed;
                memory |= metric.name == "service_memory_bytes" && observed;
            }
        }
        accepted && memory
    })
    .await;
    let unserved = ServiceTask {
        version: "9.9".to_owned(),
        ..task
    };
    assert!(
        fake.services
            .connect(&WorkId::new("a-2"), unserved)
            .await
            .is_err()
    );
    fake.services.maintenance_drained(true);
    let mut seen = Vec::new();
    fake.until("drained told", |f| {
        events(&f.figures, &mut seen, EventKind::ServiceStatus).len() == 1
    })
    .await;
    // Its statuses are kept a second apart.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    fake.services.maintenance_drained(false);
    fake.until("resumed told", |f| {
        events(&f.figures, &mut seen, EventKind::ServiceStatus).len() == 2
    })
    .await;
    // Stopping: it waits for the connected attempt to end.
    fake.stop.send_replace(true);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(fake.state(), State::Stopped);
    let (_fd, hold) = link.split();
    let stopping = fake.services.stopped(Duration::from_secs(10));
    drop(hold);
    stopping.await;
    let mut seen = Vec::new();
    fake.until("its stop", |f| {
        !events(&f.figures, &mut seen, EventKind::ServiceStopped).is_empty()
    })
    .await;
}

/// agy's review of M5.2i12: a service whose versions nothing declared yet (no config metrics,
/// no plugin run on this worker) declares no built-ins alone: they would be its versions'
/// newest declarations, hiding a plugin's from the page.
#[tokio::test]
async fn a_services_builtins_are_never_declared_alone() {
    let fake = start("serve", |_| {});
    fake.until("ready", |f| matches!(f.state(), State::Ready(_)))
        .await;
    // A few memory checks (each 200 ms).
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(fake.figures.take_figures(), Vec::new());
}

/// DN37: each service's count of readies, for the heartbeat and a refusal: none while it
/// starts, one once ready; a refusal meanwhile carries the count it saw.
#[tokio::test]
async fn a_services_readies_are_counted() {
    let starting = start("never_ready", |_| {});
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(starting.services.readies(), [("fake".to_owned(), 0)]);
    let (why, readies) = starting.services.not_ready("fake", "1.0").unwrap();
    assert_eq!((why.as_str(), readies), ("its service is starting", 0));
    starting.stop.send_replace(true);
    let ready = start("serve", |_| {});
    ready
        .until("ready", |fake| matches!(fake.state(), State::Ready(_)))
        .await;
    assert_eq!(ready.services.readies(), [("fake".to_owned(), 1)]);
    assert_eq!(ready.services.not_ready("fake", "1.0"), None);
    // Ready, but not for this version: refused with the count it saw.
    let (_, readies) = ready.services.not_ready("fake", "9.9").unwrap();
    assert_eq!(readies, 1);
    ready.stop.send_replace(true);
}

/// B281: a running service's memory, as its supervisor last measured it, is the worker's
/// split's services part; once it has stopped, none.
#[tokio::test]
async fn a_services_memory_is_measured_for_the_split_and_none_once_stopped() {
    let fake = start("serve", |_| {});
    fake.until("ready", |fake| matches!(fake.state(), State::Ready(_)))
        .await;
    fake.until("its memory measured", |fake| fake.services.memory() > 0)
        .await;
    fake.stop.send_replace(true);
    fake.until("stopped", |fake| fake.state() == State::Stopped)
        .await;
    assert_eq!(fake.services.memory(), 0);
}

/// Decision 536: the worker calls a service for a Python task, sensor or trigger, a plugin's
/// stand-in: at the last version the caller lists that the service serves, the caller's kind
/// told; a method it doesn't offer is refused before anything is sent.
#[tokio::test]
async fn a_caller_is_connected_at_its_newest_version_served_and_its_calls_answered() {
    let fake = start("offer", |_| {});
    fake.until("ready", |f| matches!(f.state(), State::Ready(_)))
        .await;
    let versions = ["1.0".to_owned(), "2.0".to_owned(), "3.0".to_owned()];
    let mut client = fake
        .services
        .connect_caller(
            (ServiceCaller::Task, &WorkId::new("a-1")),
            "fake",
            &versions,
        )
        .await
        .unwrap();
    let answer = client
        .call("echo", None, serde_json::json!({"x": 1}))
        .await
        .unwrap();
    assert_eq!(answer["args"], serde_json::json!({"x": 1}));
    assert_eq!(
        (&answer["caller"], &answer["version"]),
        (&serde_json::json!("task"), &serde_json::json!("2.0"))
    );
    let refused = client
        .call("nope", None, serde_json::json!({}))
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, CallError::Refused(why) if why.contains("offers no method `nope`")),
        "{refused:?}"
    );
    let none = fake
        .services
        .connect_caller(
            (ServiceCaller::Task, &WorkId::new("a-2")),
            "fake",
            &["9.9".to_owned()],
        )
        .await
        .unwrap_err();
    assert!(none.contains("serves 1.0, 2.0, the caller 9.9"), "{none}");
    let _ = fake.stop.send(true);
}

/// Decision 536: a service offering no methods serves its plugins alone.
#[tokio::test]
async fn a_service_offering_no_methods_is_refused_to_other_callers() {
    let fake = start("serve", |_| {});
    fake.until("ready", |f| matches!(f.state(), State::Ready(_)))
        .await;
    let refused = fake
        .services
        .connect_caller(
            (ServiceCaller::Sensor, &WorkId::new("s-1")),
            "fake",
            &["1.0".to_owned()],
        )
        .await
        .unwrap_err();
    assert!(refused.contains("offers no methods"), "{refused}");
    let _ = fake.stop.send(true);
}

/// Decision 536: a caller reaches only the services its DAG says it uses; the refusal names
/// them and says how to add one. One it uses is called through its own connection.
#[tokio::test]
async fn a_caller_reaches_only_the_services_it_uses() {
    let fake = start("offer", |_| {});
    fake.until("ready", |f| matches!(f.state(), State::Ready(_)))
        .await;
    let callers = Callers::new(
        fake.services.clone(),
        (ServiceCaller::Trigger, &WorkId::new("t-1")),
        BTreeMap::from([("fake".to_owned(), vec!["1.0".to_owned()])]),
    );
    let versions = ["1.0".to_owned()];
    for x in [1, 2] {
        let answer = callers
            .call(
                "fake",
                &versions,
                ("echo", None),
                serde_json::json!({"x": x}),
            )
            .await
            .unwrap();
        assert_eq!(answer["args"], serde_json::json!({"x": x}));
        assert_eq!(
            (&answer["caller"], &answer["connection"]),
            (&serde_json::json!("trigger"), &serde_json::json!(1))
        );
    }
    let refused = callers
        .call("spark", &versions, ("submit", None), serde_json::json!({}))
        .await
        .unwrap_err();
    assert!(
        refused.contains("doesn't use the `spark` service (it uses fake)")
            && refused.contains("`uses=`"),
        "{refused}"
    );
    let _ = fake.stop.send(true);
}

/// Decision 536: a runner's `service_call` is answered with the service's result, or failed
/// with why: a task the agent made no callers for (its DAG names no service) is told to name
/// one in `uses=`.
#[tokio::test]
async fn a_service_call_is_answered_or_failed_saying_why() {
    use schedr_model::runner::AgentMessage;

    let fake = start("offer", |_| {});
    fake.until("ready", |f| matches!(f.state(), State::Ready(_)))
        .await;
    let versions = vec!["1.0".to_owned()];
    let callers = Callers::new(
        fake.services.clone(),
        (ServiceCaller::Task, &WorkId::new("a-9")),
        BTreeMap::from([("fake".to_owned(), vec!["1.0".to_owned()])]),
    );
    let answer = crate::launch::service_answer(
        Some(&callers),
        ("fake", &versions),
        ("echo", None),
        serde_json::json!({}),
    )
    .await;
    assert!(
        matches!(&answer, AgentMessage::ServiceAnswer { result } if result["caller"] == "task"),
        "{answer:?}"
    );
    let failed = crate::launch::service_answer(
        None,
        ("fake", &versions),
        ("echo", None),
        serde_json::json!({}),
    )
    .await;
    assert!(
        matches!(&failed, AgentMessage::ServiceFailed { message } if message.contains("uses=")),
        "{failed:?}"
    );
    let _ = fake.stop.send(true);
}

/// Rule B of agy's review of M5.3j: a caller calls only at a version its DAG allows (a call
/// allowing others is held to them, one allowing none refused naming both), over one
/// connection at one version; a handler's own failure keeps the connection, a call cancelled
/// part-way drops it and the next connects again.
#[tokio::test]
async fn a_callers_connection_keeps_to_its_dags_versions_and_is_dropped_only_when_unsound() {
    let fake = start("offer", |_| {});
    fake.until("ready", |f| matches!(f.state(), State::Ready(_)))
        .await;
    let v = |versions: &[&str]| versions.iter().map(|v| (*v).to_owned()).collect::<Vec<_>>();
    let callers = Callers::new(
        fake.services.clone(),
        (ServiceCaller::Task, &WorkId::new("a-7")),
        BTreeMap::from([("fake".to_owned(), v(&["1.0"]))]),
    );
    let call = |method: &'static str, versions: Vec<String>| {
        let callers = &callers;
        async move {
            callers
                .call("fake", &versions, (method, None), serde_json::json!({}))
                .await
        }
    };
    // The proxy allows 1.0 and 2.0, the DAG only 1.0: at 1.0, though 2.0 is served too.
    let first = call("echo", v(&["1.0", "2.0"])).await.unwrap();
    assert_eq!(
        (&first["version"], &first["connection"]),
        (&serde_json::json!("1.0"), &serde_json::json!(1))
    );
    let none = call("echo", v(&["2.0"])).await.unwrap_err();
    assert!(none.contains("at 2.0, its DAG allows 1.0"), "{none}");
    // A handler's failure, its message saying "connection broke" too: the connection stays.
    let failed = call("fail", v(&["1.0"])).await.unwrap_err();
    assert!(failed.contains("upstream connection broke"), "{failed}");
    let again = call("echo", v(&["1.0"])).await.unwrap();
    assert_eq!(again["connection"], 1, "kept after the handler's failure");
    // Cancelled while it waits for the answer: dropped, the next call on a new connection.
    let cancelled =
        tokio::time::timeout(Duration::from_millis(300), call("slow", v(&["1.0"]))).await;
    assert!(cancelled.is_err(), "{cancelled:?}");
    let after = call("echo", v(&["1.0"])).await.unwrap();
    assert_eq!(
        after["connection"], 2,
        "a fresh connection after the cancel"
    );
    let _ = fake.stop.send(true);
}

/// agy's review of M5.3j: a task allowing no version of a service isn't taken for ready.
#[tokio::test]
async fn no_version_allowed_is_never_ready() {
    let fake = start("offer", |_| {});
    fake.until("ready", |f| matches!(f.state(), State::Ready(_)))
        .await;
    assert!(fake.services.callers_not_ready("fake", &[]).is_some());
    let _ = fake.stop.send(true);
}

/// Decision note 48: a call whose method's fingerprint differs from the one the service's hello
/// lists is refused before anything is sent, naming both; the same, or none said, goes through.
#[tokio::test]
async fn a_call_written_for_another_signature_is_refused() {
    let fake = start("offer", |_| {});
    fake.until("ready", |f| matches!(f.state(), State::Ready(_)))
        .await;
    let mut client = fake
        .services
        .connect_caller(
            (ServiceCaller::Task, &WorkId::new("a-3")),
            "fake",
            &["1.0".to_owned()],
        )
        .await
        .unwrap();
    let same = client
        .call("echo", Some("fp-echo"), serde_json::json!({}))
        .await;
    assert!(same.is_ok(), "{same:?}");
    let refused = client
        .call("echo", Some("fp-other"), serde_json::json!({}))
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, CallError::Refused(why) if why.contains("is fp-echo, the caller's interface has fp-other")),
        "{refused:?}"
    );
    // A method the hello lists no fingerprint for, or a caller saying none: not checked.
    assert!(
        client
            .call("slow", Some("fp-x"), serde_json::json!({}))
            .await
            .is_ok()
    );
    assert!(
        client
            .call("echo", None, serde_json::json!({}))
            .await
            .is_ok()
    );
    let _ = fake.stop.send(true);
}

/// agy's review: a method its hello lists twice keeps its fingerprint, still checked.
#[tokio::test]
async fn a_method_listed_twice_keeps_its_fingerprint() {
    let fake = start("offer-twice", |_| {});
    fake.until("ready", |f| matches!(f.state(), State::Ready(_)))
        .await;
    let mut client = fake
        .services
        .connect_caller(
            (ServiceCaller::Task, &WorkId::new("a-3")),
            "fake",
            &["1.0".to_owned()],
        )
        .await
        .unwrap();
    let refused = client
        .call("echo", Some("fp-other"), serde_json::json!({}))
        .await;
    assert!(matches!(refused, Err(CallError::Refused(_))), "{refused:?}");
    let _ = fake.stop.send(true);
}

/// B309: a cleanup's connection waits for a service turned off (past its restarts) to be
/// started again after its settle, as for one restarting, instead of failing each try at once;
/// an attempt's doesn't wait.
#[tokio::test]
async fn a_cleanups_connection_waits_for_a_service_turned_off_to_come_back() {
    let fake = start("crash_once", |spec| {
        spec.config.restarts = 0;
        spec.config.settle = Duration::from_secs(1);
    });
    fake.until("turned off", |f| matches!(f.state(), State::TurnedOff(_)))
        .await;
    let task = ServiceTask {
        name: "fake".to_owned(),
        version: "1.0".to_owned(),
    };
    let refused = fake
        .services
        .connect(&WorkId::new("a-1"), task.clone())
        .await;
    assert!(refused.is_err(), "a connection doesn't wait");
    // A cleanup's wait (`ready_try`), asked while it is turned off (agy's review: asked once it
    // was back, it proved nothing).
    let waiting = tokio::spawn({
        let services = fake.services.clone();
        async move { services.back("fake").await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        matches!(fake.state(), State::TurnedOff(_)),
        "{:?}",
        fake.state()
    );
    assert!(
        !waiting.is_finished(),
        "it waits while the service is turned off"
    );
    tokio::time::timeout(Duration::from_secs(15), waiting)
        .await
        .expect("back once its settle passed")
        .unwrap();
    let link = fake
        .services
        .connect(&WorkId::new("a-1"), task)
        .await
        .unwrap();
    assert_eq!(link.run(), 2);
    // None here is no wait.
    tokio::time::timeout(Duration::from_secs(1), fake.services.back("spark"))
        .await
        .expect("no service: no wait");
    fake.stop.send_replace(true);
}
