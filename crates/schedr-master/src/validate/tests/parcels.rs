//! Tests of Parcels' checks.

use super::*;

/// DN114: a trigger function reading a depot is refused; a task's `parcels=` and a Parcels
/// trigger are not.
#[test]
fn a_trigger_function_reading_a_depot_is_refused() {
    let mut trigger = task("watch", &json!({}));
    let fields = trigger.as_object_mut().unwrap();
    fields.insert("kind".to_owned(), json!("sensor"));
    fields.insert("mode".to_owned(), json!("poke"));
    fields.insert(
        "wait_for".to_owned(),
        json!({"parcels": {"depot": "orders"}, "param": "got"}),
    );
    let refused = problems(&json!({
        "trigger": {"kind": "event", "task": trigger},
        "depots": [{"name": "orders", "declared": {"file": "d.py", "line": 1},
                    "reader": {"senders": ["*/*"]}}]
    }));
    assert!(
        refused
            .iter()
            .any(|p| p.contains("`wait_for=` doesn't read a depot")),
        "{refused:?}"
    );
    // A task's `parcels=` and a Parcels trigger are carried out.
    let mut take = task("take", &json!({}));
    take["parcels"] = json!({"reader": {"depot": "orders"}, "param": "got"});
    let carried = problems(&json!({
        "trigger": {"kind": "parcels", "depot": "orders"},
        "tasks": [take], "edges": [],
        "depots": [{"name": "orders", "declared": {"file": "d.py", "line": 1},
                    "reader": {"senders": ["*/*"]}}]
    }));
    assert!(
        !carried.iter().any(|p| p.contains("doesn't read a depot")),
        "{carried:?}"
    );
}

/// `parcels/addressing/to`: a contact `[parcels.contacts]` doesn't name is an error on the DAG,
/// naming the key; unknown contacts aren't checked.
#[test]
fn a_contact_missing_from_the_configuration_is_refused() {
    let mut send = task("send", &json!({}));
    let fields = send.as_object_mut().unwrap();
    fields.remove("arguments");
    fields.insert("kind".to_owned(), json!("parcel"));
    fields.insert(
        "address".to_owned(),
        json!({"to": {"to": {"contact": "billing"}, "depot": "orders"}}),
    );
    fields.insert("data".to_owned(), json!({"literal": 1}));
    let dag = dag_with(&json!({"tasks": [send], "edges": []}));
    let contacts = BTreeSet::from(["shipping".to_owned()]);
    let checks = Checks {
        contacts: Some(&contacts),
        ..Checks::new(MASTER, LIMIT)
    };
    let files = validate_files("etl", vec![file("sync.py", vec![dag])], &checks);
    let message = &files[0].error.as_ref().unwrap().message;
    assert!(
        message.contains("`to=Contact(\"billing\")`, which `[parcels.contacts]` doesn't name"),
        "{message}"
    );
}

/// agy's review of M5.5d2: the master checks a parse's Parcels as Python does at definition.
#[test]
fn a_dags_parcels_are_checked_at_parse() {
    let depot = |name: &str, reader: &Json| json!({"name": name, "declared": {"file": "d.py", "line": 1}, "reader": reader});
    let reader = json!({"senders": ["*/*"]});
    let mut wait = task("wait", &json!({}));
    let fields = wait.as_object_mut().unwrap();
    fields.remove("arguments");
    fields.insert("kind".to_owned(), json!("wait_for_parcels"));
    fields.insert("reader".to_owned(), json!({"depot": "orders"}));
    fields.insert("max_wait_ms".to_owned(), json!(0));
    let mut take = task("take", &json!({}));
    take["parcels"] = json!({"reader": {"depot": "orders"}, "param": "got"});
    let found = problems(&json!({
        "trigger": {"kind": "parcels", "depot": "invoices"},
        "tasks": [wait, take], "edges": [],
        "depots": [
            depot("orders", &json!({"senders": ["*/*"], "settled_by": "take", "most": 0})),
            depot("orders", &reader),
            depot("invoices", &json!({"senders": ["*/*"], "key": {"ref": {"kind": "param", "name": "k"}},
                                      "in_reply_to": {"literal": "order-42"}}))
        ]
    }));
    for expected in [
        "depot `orders` has two readers",
        "depot `orders` is read by task `wait` and by task `take`",
        "its reader's `most` is 0",
        "`settled_by=take` names no step after its reader",
        "the trigger: its reader's `key` is a string",
        "`in_reply_to` `order-42` isn't a Parcel ID",
        "task `wait`: `max_wait` is more than zero",
    ] {
        assert!(
            found.iter().any(|p| p.contains(expected)),
            "{expected}: {found:#?}"
        );
    }
}

/// agy's second review of M5.5d2: what Python refuses at definition is refused at parse too: a
/// reply box twice or of no `Parcel` node, read before its Parcel, a sensor reading `all`, a
/// step's key the master can't read, a reader no one uses, a `Parcel` node's values.
#[test]
fn a_dags_parcels_readers_and_nodes_are_checked_whoever_wrote_them() {
    let depot = |name: &str, reader: &Json| json!({"name": name, "declared": {"file": "d.py", "line": 1}, "reader": reader});
    let mut send = task("send", &json!({}));
    let fields = send.as_object_mut().unwrap();
    fields.remove("arguments");
    fields.insert("kind".to_owned(), json!("parcel"));
    fields.insert(
        "address".to_owned(),
        json!({"to": {"to": {"address": "acme/eu"}, "depot": "inbox"}}),
    );
    fields.insert(
        "data".to_owned(),
        json!({"ref": {"kind": "secret", "path": "etl/api", "key": "token"}}),
    );
    fields.insert("key".to_owned(), json!({"literal": 42}));
    fields.insert("in_reply_to".to_owned(), json!({"literal": "order-42"}));
    let mut early = task("early", &json!({}));
    early["parcels"] = json!({"reader": {"replies": "send"}, "param": "got"});
    let mut look = task("look", &json!({}));
    let fields = look.as_object_mut().unwrap();
    fields.remove("arguments");
    fields.insert("kind".to_owned(), json!("sensor"));
    fields.insert("mode".to_owned(), json!("poke"));
    fields.insert("arguments".to_owned(), json!({}));
    fields.insert(
        "wait_for".to_owned(),
        json!({"parcels": {"depot": "orders"}, "param": "parcel"}),
    );
    let mut keyed = task("keyed", &json!({}));
    keyed["parcels"] = json!({"reader": {"depot": "invoices"}, "param": "got"});
    let replies = |parcel: &str| json!({"parcel": parcel, "reader": {"senders": ["*/*"]}});
    let found = problems(&json!({
        "tasks": [send, early, look, keyed], "edges": [],
        "depots": [
            depot("orders", &json!({"senders": ["*/*"], "all": true})),
            depot("invoices", &json!({"senders": ["*/*"], "key": {"literal": 7}})),
            depot("unused", &json!({"senders": ["*/*"], "most": 0})),
        ],
        "replies": [replies("send"), replies("send"), replies("ghost")],
    }));
    for expected in [
        "the replies to `send` have two readers",
        "no `Parcel` node of the DAG is named so",
        "task `early` reads the replies to `send`, which doesn't come before it",
        "task `look`: a sensor is handed one Parcel a call",
        "task `keyed`: its reader's `key` is a string",
        "depot `unused`'s reader: its reader's `most` is 0",
        "task `send`: its data can't be a secret",
        "task `send`: its key is a string, got 42",
        "task `send`: its `in_reply_to` \"order-42\" isn't a Parcel ID",
    ] {
        assert!(
            found.iter().any(|p| p.contains(expected)),
            "{expected}: {found:#?}"
        );
    }
}

/// agy's third review of M5.5d2: a depot reader accepting no sender, a step reader's empty key,
/// and an output its step doesn't come after are refused at parse.
#[test]
fn a_readers_senders_key_and_output_are_checked() {
    let depot = |name: &str, reader: &Json| json!({"name": name, "declared": {"file": "d.py", "line": 1}, "reader": reader});
    let mut first = task("first", &json!({}));
    first["parcels"] = json!({"reader": {"depot": "orders"}, "param": "got"});
    let mut second = task("second", &json!({}));
    second["parcels"] = json!({"reader": {"depot": "invoices"}, "param": "got"});
    let found = problems(&json!({
        "tasks": [first, second], "edges": [],
        "depots": [
            depot("orders", &json!({"senders": [], "key": {"literal": ""}})),
            depot("invoices", &json!({"senders": ["*/*"],
                "key": {"ref": {"kind": "output", "task": "first"}}})),
        ],
    }));
    for expected in [
        "depot `orders`'s reader accepts no sender",
        "task `first`: its reader's `key` can't be empty",
        "task `second`: its reader's `key` reads `first`'s output, which doesn't come before",
    ] {
        assert!(
            found.iter().any(|p| p.contains(expected)),
            "{expected}: {found:#?}"
        );
    }
}

/// Decision 549: a Parcels trigger's run brings its Parcel as its event, so its tasks read
/// `dag_ctx.event`; under a schedule they can't.
#[test]
fn a_parcels_triggers_tasks_read_its_parcel_as_their_event() {
    let reads = task(
        "handle",
        &json!({"order": {"ref": {"kind": "dag_ctx", "field": "event_data"}}}),
    );
    let depots = json!([{"name": "orders", "declared": {"file": "d.py", "line": 1},
                         "reader": {"senders": ["*/*"]}}]);
    let triggered = problems(&json!({
        "trigger": {"kind": "parcels", "depot": "orders"},
        "tasks": [reads.clone()], "edges": [], "depots": depots
    }));
    assert!(
        !triggered.iter().any(|p| p.contains("dag_ctx.event")),
        "{triggered:?}"
    );
    let scheduled = problems(&json!({"tasks": [reads], "edges": []}));
    assert!(
        scheduled.iter().any(|p| p.contains("dag_ctx.event")),
        "{scheduled:?}"
    );
}

/// agy's review of M5.5d1 and d3: a Parcels trigger's reader key is checked as any reader's: one
/// empty or breaking a Parcel key's rules would never match a Parcel.
#[test]
fn a_triggers_reader_key_is_checked_as_any_readers() {
    for (key, expected) in [
        ("", "its reader's `key` can't be empty"),
        ("a\u{1}b", "its reader's `key`:"),
    ] {
        let found = problems(&json!({
            "trigger": {"kind": "parcels", "depot": "orders"},
            "tasks": [task("take", &json!({}))], "edges": [],
            "depots": [{"name": "orders", "declared": {"file": "d.py", "line": 1},
                        "reader": {"senders": ["*/*"], "key": {"literal": key}}}]
        }));
        assert!(
            found.iter().any(|p| p.contains(expected)),
            "{key:?}: {found:#?}"
        );
    }
}

/// agy's review of M5.5d1 and d3: a reply's `in_reply_to` is its `reply_to`; one given beside
/// it was dropped, so it is refused.
#[test]
fn a_reply_with_its_own_in_reply_to_is_refused() {
    let mut send = task("send", &json!({}));
    let fields = send.as_object_mut().unwrap();
    fields.remove("arguments");
    fields.insert("kind".to_owned(), json!("parcel"));
    fields.insert(
        "address".to_owned(),
        json!({"reply_to": {"literal": "0193a000-0000-7000-8000-000000000001"}}),
    );
    fields.insert("data".to_owned(), json!({"literal": 1}));
    fields.insert(
        "in_reply_to".to_owned(),
        json!({"literal": "0193a000-0000-7000-8000-000000000002"}),
    );
    let found = problems(&json!({"tasks": [send], "edges": []}));
    assert!(
        found.iter().any(|p| p.contains("give only that")),
        "{found:#?}"
    );
}

/// Decision notes 121 and 124: a depot's declarations may be several and must agree on its
/// read rule within a parse: two alike pass, two disagreeing are both refused naming each rule
/// and where; a file failing to import declares nothing.
#[test]
fn a_depot_declared_with_another_read_rule_in_a_parse_is_refused() {
    let reads = |line: u32, read_by: &str| {
        dag_with(&json!({
            "depots": [{"name": "orders", "read_by": read_by,
                        "declared": {"file": "depots.py", "line": line},
                        "reader": {"senders": ["*/*"]}}]
        }))
    };
    let files = validate_files(
        "etl",
        vec![
            placed("a.py", reads(1, "all")),
            placed("b.py", reads(5, "all")),
        ],
        &Checks::new(MASTER, LIMIT),
    );
    assert!(
        files.iter().all(|f| f.error.is_none()),
        "two alike pass: {files:?}"
    );
    let files = validate_files(
        "etl",
        vec![
            placed("a.py", reads(1, "all")),
            placed("b.py", reads(5, "at_least_one")),
        ],
        &Checks::new(MASTER, LIMIT),
    );
    assert!(files.iter().all(|f| f.error.is_some()), "both refused");
    let message = &files[0].error.as_ref().unwrap().message;
    assert!(
        message.contains("read=all by DAG `") && message.contains("read=at_least_one by DAG `"),
        "{message}"
    );
    let mut failing = placed("a.py", reads(1, "at_least_one"));
    failing.error = Some(ErrorSummary {
        exception: "SyntaxError".to_owned(),
        message: String::new(),
        traceback: String::new(),
    });
    let files = validate_files(
        "etl",
        vec![failing, placed("b.py", reads(5, "all"))],
        &Checks::new(MASTER, LIMIT),
    );
    assert!(files[1].error.is_none(), "{:?}", files[1].error);
}

/// agy's review of M5.5d1 and d3: a reader's `key` references are checked as a step's
/// arguments: `dag_ctx.event` only where a trigger brings one, a param the DAG has.
#[test]
fn a_readers_references_are_checked_as_a_steps() {
    let mut take = task("take", &json!({}));
    take["parcels"] = json!({"reader": {"depot": "orders"}, "param": "got"});
    for (key, expected) in [
        (
            json!({"ref": {"kind": "dag_ctx", "field": "event_key"}}),
            "its reader's `key` uses dag_ctx.event, but no event trigger starts the DAG's runs",
        ),
        (
            json!({"ref": {"kind": "param", "path": ["region"]}}),
            "its reader's `key` uses `dag_ctx.params.region`, but the DAG declares no params",
        ),
    ] {
        let found = problems(&json!({
            "tasks": [take.clone()], "edges": [],
            "depots": [{"name": "orders", "declared": {"file": "d.py", "line": 1},
                        "reader": {"senders": ["*/*"], "key": key}}]
        }));
        assert!(
            found.iter().any(|p| p.contains(expected)),
            "{expected}: {found:#?}"
        );
    }
}

/// Decision 556: a node's annotations over a limit, not texts, or what the master doesn't read
/// are refused at parse.
#[test]
fn a_parcel_nodes_annotations_are_checked_at_parse() {
    let mut send = task("send", &json!({}));
    let fields = send.as_object_mut().unwrap();
    fields.remove("arguments");
    fields.insert("kind".to_owned(), json!("parcel"));
    fields.insert(
        "address".to_owned(),
        json!({"to": {"to": {"address": "acme/eu"}, "depot": "orders"}}),
    );
    fields.insert("data".to_owned(), json!({"literal": 1}));
    let mut annotations = serde_json::Map::new();
    for i in 0..30 {
        annotations.insert(format!("k{i}"), json!({"literal": ""}));
    }
    annotations.insert("a b".to_owned(), json!({"literal": ""}));
    annotations.insert("long".to_owned(), json!({"literal": "x".repeat(1025)}));
    annotations.insert("n".to_owned(), json!({"literal": 3}));
    fields.insert("annotations".to_owned(), Json::Object(annotations));
    let found = problems(&json!({"tasks": [send], "edges": []}));
    for expected in [
        "task `send`: 33 annotations, over the 32 allowed",
        "task `send`: annotation `a b`: event name `a b` contains",
        "task `send`: annotation `long`: its value is 1025 bytes",
        "task `send`: annotation `n`: a string or a reference to one",
    ] {
        assert!(
            found.iter().any(|p| p.contains(expected)),
            "{expected}: {found:#?}"
        );
    }
}
