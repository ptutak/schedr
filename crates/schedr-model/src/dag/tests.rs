use pretty_assertions::assert_eq;
use serde_json::json;

use super::*;
use crate::parcels::{DagDepot, ParcelAddress, ParcelAwaits, ParcelTo, READER_MOST, ReadBy};
use crate::task::{CommandLine, TaskKind, TaskSettings};
use crate::types::TypeDesc;
use crate::value::Template;

fn id(s: &str) -> TaskId {
    TaskId::new(s).unwrap()
}

fn empty_task(name: &str) -> Task {
    Task {
        id: id(name),
        kind: TaskKind::Empty,
        settings: TaskSettings::default(),
        output_type: TypeDesc::None,
        outcomes: crate::default_outcomes(),
        group: None,
        expand: None,
        secrets: Vec::new(),
        connections: Vec::new(),
        cleanup: None,
        parcels: None,
    }
}

fn edge(from: &str, to: &str, kind: EdgeKind) -> Edge {
    Edge {
        on: Vec::new(),
        from: id(from),
        to: id(to),
        kind,
    }
}

fn dag() -> Dag {
    Dag {
        params: None,
        resources: Vec::new(),
        notify: Vec::new(),
        produced_by: SchedrVersion::new(0, 1),
        id: DagId::new("sync").unwrap(),
        location: DagLocation {
            root: "etl-repo".into(),
            path: "team_a/sync.py".into(),
        },
        description: None,
        tags: vec![],
        trigger: Trigger::Cron {
            expression: "0 3 * * *".into(),
            timezone: "UTC".into(),
            catchup: false,
            start: Some("2026-01-01T00:00:00Z".parse().unwrap()),
            end: None,
        },
        initial_since: None,
        max_active_runs: Some(1),
        max_active_tasks: None,
        tasks: vec![empty_task("a"), empty_task("b"), empty_task("c")],
        edges: vec![
            edge("a", "c", EdgeKind::Data),
            edge("b", "c", EdgeKind::Order),
            edge("a", "c", EdgeKind::Order),
            edge("a", "b", EdgeKind::Order),
        ],
        groups: Vec::new(),
        depots: Vec::new(),
        replies: Vec::new(),
    }
}

#[test]
fn serializes_the_documented_shape() {
    let json = serde_json::to_value(dag()).unwrap();
    assert_eq!(json["produced_by"], "0.1");
    assert_eq!(json["id"], "sync");
    assert_eq!(
        json["location"],
        json!({"root": "etl-repo", "path": "team_a/sync.py"})
    );
    assert_eq!(json["trigger"]["kind"], "cron");
    assert_eq!(json["trigger"]["start"], "2026-01-01T00:00:00Z");
    assert_eq!(json["trigger"]["end"], json!(null));
    assert!(json.get("start").is_none());
    assert_eq!(json["max_active_runs"], 1);
    assert_eq!(
        json["edges"][0],
        json!({"from": "a", "to": "c", "kind": "data"})
    );
    assert!(json.get("description").is_none());
    assert!(json.get("tags").is_none());
}

#[test]
fn round_trips_through_json() {
    let mut original = dag();
    original.description = Some("Daily sync".into());
    original.tags = vec!["sync".into()];
    original.tasks.push(Task {
        id: id("notify"),
        kind: TaskKind::Command {
            command: CommandLine::Shell(Template::text("echo done")),
            env: std::collections::BTreeMap::new(),
            connection_env: std::collections::BTreeMap::new(),
            resource: None,
        },
        settings: TaskSettings::default(),
        output_type: TypeDesc::ProcessResult,
        outcomes: crate::default_outcomes(),
        group: None,
        expand: None,
        secrets: Vec::new(),
        connections: Vec::new(),
        cleanup: None,
        parcels: None,
    });
    let json = serde_json::to_string(&original).unwrap();
    assert_eq!(serde_json::from_str::<Dag>(&json).unwrap(), original);
}

#[test]
fn rejects_unknown_top_level_fields() {
    let mut json = serde_json::to_value(dag()).unwrap();
    json["owner"] = json!("me");
    let err = serde_json::from_value::<Dag>(json).unwrap_err();
    assert!(err.to_string().contains("unknown field `owner`"), "{err}");
}

#[test]
fn rejects_unknown_fields_in_location_and_edges() {
    assert!(
        serde_json::from_value::<DagLocation>(json!({"root": "r", "path": "p", "x": 1})).is_err()
    );
    assert!(
        serde_json::from_value::<Edge>(json!({"from": "a", "to": "b", "kind": "data", "x": 1}))
            .is_err()
    );
}

#[test]
fn finds_tasks_by_id() {
    let dag = dag();
    assert_eq!(dag.task(&id("b")).map(|t| &t.id), Some(&id("b")));
    assert_eq!(dag.task(&id("missing")), None);
}

#[test]
fn upstream_of_lists_direct_upstream_tasks_once() {
    let dag = dag();
    assert_eq!(dag.upstream_of(&id("c")), vec![&id("a"), &id("b")]);
    assert_eq!(dag.upstream_of(&id("b")), vec![&id("a")]);
    assert_eq!(dag.upstream_of(&id("a")), Vec::<&TaskId>::new());
}

#[test]
fn downstream_of_lists_direct_downstream_tasks_once() {
    let dag = dag();
    assert_eq!(dag.downstream_of(&id("a")), vec![&id("c"), &id("b")]);
    assert_eq!(dag.downstream_of(&id("b")), vec![&id("c")]);
    assert_eq!(dag.downstream_of(&id("c")), Vec::<&TaskId>::new());
}

#[test]
fn a_resources_state_follows_its_two_tasks() {
    use crate::ResourceState as R;
    use crate::TaskInstanceState as S;
    let cases = [
        (S::Running, S::Scheduled, R::SettingUp),
        (S::UpForRetry, S::Scheduled, R::SettingUp),
        (S::Success, S::Scheduled, R::WaitingForUsers),
        (S::Failed, S::Scheduled, R::NotNeeded),
        (S::Failed, S::UpstreamFailed, R::NotNeeded),
        (S::Skipped, S::Skipped, R::NotNeeded),
        (S::Cancelled, S::Cancelled, R::NotNeeded),
        (S::Success, S::Queued, R::CleaningUp),
        (S::Success, S::Running, R::CleaningUp),
        (S::Success, S::UpForRetry, R::CleaningUp),
        (S::Success, S::Success, R::Cleaned),
        (S::Success, S::Failed, R::CleanupFailed),
        // Cancelled by hand (decision 279): the resource may be left.
        (S::Success, S::Cancelled, R::CleanupCancelled),
        (S::Running, S::Cancelled, R::CleanupCancelled),
    ];
    for (setup, cleanup, state) in cases {
        assert_eq!(
            ResourceState::of(setup, cleanup),
            state,
            "{setup:?}, {cleanup:?}"
        );
    }
}

#[test]
fn a_resource_blocks_and_has_no_timeout_unless_said() {
    let read: Resource =
        serde_json::from_value(json!({"setup": "s", "cleanup": "c", "users": []})).unwrap();
    assert!(read.blocking);
    assert_eq!(read.unschedulable_timeout_ms, None);
    assert_eq!(
        serde_json::to_value(&read).unwrap(),
        json!({"setup": "s", "cleanup": "c", "users": []})
    );
    let other: Resource = serde_json::from_value(json!({
        "setup": "s", "cleanup": "c", "users": [], "blocking": false,
        "unschedulable_timeout_ms": 0
    }))
    .unwrap();
    assert!(!other.blocking);
    assert_eq!(other.unschedulable_timeout_ms, Some(0));
}

/// M5.2i8 (agy's review): a DAG listens for a name by its code, its trigger first, then any
/// wait step: `EventNamed`, `@trigger(wait_for=...)`, `wait_for(...)`, `@sensor(wait_for=...)`.
#[test]
fn a_dag_listens_for_an_event_by_its_trigger_or_any_wait_step() {
    let settings = json!({
        "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
        "queue": "default", "max_output_size": 1_048_576
    });
    let sensor = |id: &str, name: &str| {
        json!({
            "id": id, "kind": "sensor", "mode": "loop", "arguments": {},
            "wait_for": {"event": {"name": name}, "param": "event"},
            "settings": settings, "output_type": {"type": "none"}
        })
    };
    let with = |trigger: serde_json::Value, tasks: serde_json::Value| -> Dag {
        let mut value = serde_json::to_value(dag()).unwrap();
        value["trigger"] = trigger;
        value["tasks"] = tasks;
        value["edges"] = json!([]);
        serde_json::from_value(value).unwrap()
    };
    // Posted here: taken by every `EventNamed` of its name.
    let [local, ..] = crate::messages::cases::ORIGINS;
    let named = with(
        json!({"kind": "event_named", "event": {"name": "paid"}}),
        json!([]),
    );
    assert_eq!(named.listens_for("paid", &local), Some(Listens::Trigger));
    assert_eq!(named.listens_for("packed", &local), None);
    let trigger_waits = with(
        json!({"kind": "event", "task": sensor("on_paid", "paid")}),
        json!([]),
    );
    assert_eq!(
        trigger_waits.listens_for("paid", &local),
        Some(Listens::Trigger)
    );
    let waits = with(
        json!({"kind": "none"}),
        json!([{
            "id": "wait", "kind": "wait_for_event", "event": {"name": "packed"},
            "settings": settings, "output_type": {"type": "any"}
        }, sensor("sensed", "shipped")]),
    );
    assert_eq!(waits.listens_for("packed", &local), Some(Listens::WaitStep));
    assert_eq!(
        waits.listens_for("shipped", &local),
        Some(Listens::WaitStep)
    );
    assert_eq!(waits.listens_for("paid", &local), None);
}

/// Decision note 60 (agy's review of M5.4a): a DAG read by the master refuses a name breaking
/// the rule in each of the four places a name stands: `EventNamed`, `@trigger(wait_for=...)`,
/// `wait_for(...)` and `@sensor(wait_for=...)`.
#[test]
fn a_dag_naming_an_event_the_rule_refuses_isnt_read_wherever_the_name_stands() {
    let settings = json!({
        "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
        "queue": "default", "max_output_size": 1_048_576
    });
    let sensor = |name: &str| {
        json!({
            "id": "sensed", "kind": "sensor", "mode": "loop", "arguments": {},
            "wait_for": {"event": {"name": name}, "param": "event"},
            "settings": settings, "output_type": {"type": "none"}
        })
    };
    let wait = |name: &str| {
        json!({
            "id": "wait", "kind": "wait_for_event", "event": {"name": name},
            "settings": settings, "output_type": {"type": "any"}
        })
    };
    let read = |trigger: serde_json::Value, tasks: serde_json::Value| {
        let mut value = serde_json::to_value(dag()).unwrap();
        value["trigger"] = trigger;
        value["tasks"] = tasks;
        value["edges"] = json!([]);
        serde_json::from_value::<Dag>(value)
    };
    let places = |name: &str| {
        [
            read(
                json!({"kind": "event_named", "event": {"name": name}}),
                json!([]),
            ),
            read(json!({"kind": "event", "task": sensor(name)}), json!([])),
            read(json!({"kind": "none"}), json!([wait(name)])),
            read(json!({"kind": "none"}), json!([sensor(name)])),
        ]
    };
    for (place, read) in places("orders.paid").into_iter().enumerate() {
        assert!(read.is_ok(), "place {place}: {read:?}");
    }
    for name in ["orders:paid", "orders..paid", "orders."] {
        for (place, read) in places(name).into_iter().enumerate() {
            let error = read.unwrap_err().to_string();
            assert!(
                error.contains(&format!("event name `{name}`")),
                "place {place}: {error}"
            );
        }
    }
}

/// agy's review of M5.4c: a DAG takes a message only as its `messages=` does (decision note 54),
/// so one it refuses isn't announced to it either.
#[test]
fn a_dag_listens_for_a_message_only_as_its_messages_take_it() {
    let [local, own, other, unverified] = crate::messages::cases::ORIGINS;
    let mut value = serde_json::to_value(dag()).unwrap();
    value["trigger"] = json!({"kind": "event_named",
        "event": {"prefix": "orders.", "messages": ["own"]}});
    let dag: Dag = serde_json::from_value(value).unwrap();
    assert_eq!(
        dag.listens_for("orders.paid", &local),
        Some(Listens::Trigger)
    );
    assert_eq!(dag.listens_for("orders.paid", &own), Some(Listens::Trigger));
    assert_eq!(dag.listens_for("orders.paid", &other), None);
    assert_eq!(dag.listens_for("orders.paid", &unverified), None);
    assert_eq!(dag.listens_for("ordersx", &local), None);
}

/// Decision 549 (M5.5d): a DAG reading a depot and a reply box, each through its one reader,
/// a Parcels trigger, a wait and a send, read back as written, defaults left out.
#[test]
fn parcels_read_back_as_written() {
    let written = json!({
        "produced_by": "0.1",
        "id": "intake",
        "location": {"root": "etl-repo", "path": "intake.py"},
        "trigger": {"kind": "parcels", "depot": "orders"},
        "tasks": [
            {"id": "send", "kind": "parcel",
             "address": {"to": {"to": {"contact": "billing"}, "depot": "invoices"}},
             "data": {"literal": 1}, "wait_for": "read",
             "settings": empty_task("x").settings, "output_type": {"type": "str"}},
            {"id": "answer", "kind": "wait_for_parcels", "reader": {"replies": "send"},
             "settings": empty_task("x").settings, "output_type": {"type": "str"}},
            {"id": "reply", "kind": "parcel",
             "address": {"reply_to": {"literal": "x"}}, "data": {"literal": 2},
             "settings": empty_task("x").settings, "output_type": {"type": "str"},
             "parcels": {"reader": {"depot": "orders"}, "param": "got"}}
        ],
        "edges": [],
        "depots": [{
            "name": "orders", "read_by": "at_least_one",
            "declared": {"file": "depots.py", "line": 3},
            "reader": {"senders": ["acme-us/*"], "all": true, "most": 10, "settled_by": "reply"}
        }],
        "replies": [{"parcel": "send", "reader": {}}]
    });
    let dag: Dag = serde_json::from_value(written.clone()).unwrap();
    assert_eq!(dag.depots[0].read_by, ReadBy::AtLeastOne);
    assert_eq!(dag.replies[0].reader.most, READER_MOST);
    assert!(matches!(
        dag.tasks[0].kind,
        TaskKind::Parcel {
            wait_for: ParcelAwaits::Read,
            ..
        }
    ));
    let back = serde_json::to_value(&dag).unwrap();
    assert_eq!(back["depots"], written["depots"]);
    assert_eq!(back["trigger"], written["trigger"]);
    assert_eq!(
        back["tasks"][2]["parcels"],
        json!({"reader": {"depot": "orders"}, "param": "got"})
    );
    // Defaults left out: `read_by` all, `wait_for` delivered.
    let mut plain = written;
    plain["depots"][0]["read_by"] = json!("all");
    plain["tasks"][0]["wait_for"] = json!("delivered");
    let back = serde_json::to_value(serde_json::from_value::<Dag>(plain).unwrap()).unwrap();
    assert_eq!(back["depots"][0]["read_by"], json!("all"));
    assert_eq!(back["tasks"][0]["wait_for"], json!("delivered"));
}

/// Decision 549: a depot named as an event is, an address with no wildcard, and a `Parcel`
/// either addressed or a reply: anything else doesn't read.
#[test]
fn a_bad_depot_address_or_both_addresses_dont_read() {
    let depot =
        |name: &str| json!({"name": name, "declared": {"file": "d.py", "line": 1}, "reader": {}});
    assert!(serde_json::from_value::<DagDepot>(depot("orders.eu")).is_ok());
    for bad in ["", "orders.", "a*", "or ders"] {
        assert!(
            serde_json::from_value::<DagDepot>(depot(bad)).is_err(),
            "{bad}"
        );
    }
    assert!(serde_json::from_value::<ParcelTo>(json!({"address": "acme-eu/*"})).is_err());
    let both = json!({"to": {"to": {"address": "a/b"}, "depot": "d"}, "reply_to": {"literal": 1}});
    assert!(serde_json::from_value::<ParcelAddress>(both).is_err());
}
