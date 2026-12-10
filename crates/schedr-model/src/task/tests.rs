use pretty_assertions::assert_eq;
use serde_json::json;

use super::*;
use crate::value::{DagCtxField, TemplatePart, TemplateRef};

fn id(s: &str) -> TaskId {
    TaskId::new(s).unwrap()
}

fn output_ref(task: &str) -> Reference {
    Reference::Output {
        on: Vec::new(),
        task: id(task),
        path: vec![],
    }
}

fn ref_part(reference: Reference) -> TemplatePart {
    TemplatePart::Ref(TemplateRef {
        reference,
        format: None,
        encode: None,
    })
}

#[test]
fn default_settings_match_the_documented_defaults() {
    let settings = TaskSettings::default();
    assert_eq!(settings.retries, 0);
    assert_eq!(settings.retry_delay_ms, 300_000);
    assert_eq!(settings.timeout_ms, None);
    assert_eq!(settings.queue, "default");
    assert_eq!(settings.max_output_size, 1_048_576);
}

#[test]
fn settings_reject_unknown_fields() {
    let mut json = serde_json::to_value(TaskSettings::default()).unwrap();
    json["pool"] = json!("x");
    assert!(serde_json::from_value::<TaskSettings>(json).is_err());
}

#[test]
fn python_task_serializes_flat_with_a_kind_tag() {
    let task = Task {
        id: id("load"),
        kind: TaskKind::Python {
            arguments: BTreeMap::from([("rows".to_owned(), Value::Ref(output_ref("extract")))]),
            branch: false,
        },
        settings: TaskSettings::default(),
        output_type: TypeDesc::Int,
        outcomes: crate::default_outcomes(),
        group: None,
        expand: None,
        secrets: Vec::new(),
        connections: Vec::new(),
        cleanup: None,
        parcels: None,
    };
    let expected = json!({
        "id": "load",
        "kind": "python",
        "arguments": {"rows": {"ref": {"kind": "output", "task": "extract"}}},
        "settings": {
            "retries": 0, "retry_delay_ms": 300_000, "timeout_ms": null,
            "queue": "default", "max_output_size": 1_048_576,
            "preload": true, "fresh_process": false,
        },
        "output_type": {"type": "int"},
    });
    assert_eq!(serde_json::to_value(&task).unwrap(), expected);
    assert_eq!(serde_json::from_value::<Task>(expected).unwrap(), task);
}

#[test]
fn command_and_empty_tasks_round_trip() {
    let command = Task {
        id: id("notify"),
        kind: TaskKind::Command {
            command: CommandLine::Argv(vec![Template::text("./notify.sh")]),
            env: BTreeMap::from([("TOKEN".to_owned(), Template::text("x"))]),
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
    };
    let json = serde_json::to_value(&command).unwrap();
    assert_eq!(json["kind"], "command");
    assert_eq!(
        json["command"],
        json!({"argv": [[{"text": "./notify.sh"}]]})
    );
    assert_eq!(json["env"], json!({"TOKEN": [{"text": "x"}]}));
    assert_eq!(serde_json::from_value::<Task>(json).unwrap(), command);

    let empty = Task {
        id: id("start"),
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
    };
    let json = serde_json::to_value(&empty).unwrap();
    assert_eq!(json["kind"], "empty");
    assert_eq!(serde_json::from_value::<Task>(json).unwrap(), empty);
}

#[test]
fn command_without_env_omits_it_and_python_without_arguments_defaults_them() {
    let kind = TaskKind::Command {
        command: CommandLine::Shell(Template::text("ls")),
        env: BTreeMap::new(),
        connection_env: std::collections::BTreeMap::new(),
        resource: None,
    };
    assert_eq!(
        serde_json::to_value(&kind).unwrap(),
        json!({"kind": "command", "command": {"shell": [{"text": "ls"}]}})
    );
    let python: TaskKind = serde_json::from_value(json!({"kind": "python"})).unwrap();
    assert_eq!(
        python,
        TaskKind::Python {
            arguments: BTreeMap::new(),
            branch: false,
        }
    );
}

#[test]
fn command_line_templates_in_order() {
    let shell = CommandLine::Shell(Template::text("ls -l"));
    assert_eq!(shell.templates(), vec![&Template::text("ls -l")]);
    let argv = CommandLine::Argv(vec![Template::text("a"), Template::text("b")]);
    assert_eq!(
        argv.templates(),
        vec![&Template::text("a"), &Template::text("b")]
    );
}

#[test]
fn references_of_a_python_task_come_from_its_arguments() {
    let task = Task {
        id: id("load"),
        kind: TaskKind::Python {
            arguments: BTreeMap::from([
                ("a".to_owned(), Value::Ref(output_ref("x"))),
                ("b".to_owned(), Value::Literal(json!(1))),
                (
                    "c".to_owned(),
                    Value::List(vec![Value::Ref(output_ref("y"))]),
                ),
            ]),
            branch: false,
        },
        settings: TaskSettings::default(),
        output_type: TypeDesc::None,
        outcomes: crate::default_outcomes(),
        group: None,
        expand: None,
        secrets: Vec::new(),
        connections: Vec::new(),
        cleanup: None,
        parcels: None,
    };
    assert_eq!(task.references(), vec![&output_ref("x"), &output_ref("y")]);
}

#[test]
fn references_of_a_command_task_come_from_its_command_line_and_env() {
    let planned_for = Reference::DagCtx {
        field: DagCtxField::PlannedFor,
    };
    let task = Task {
        id: id("notify"),
        kind: TaskKind::Command {
            command: CommandLine::Argv(vec![
                Template::text("./notify.sh"),
                Template(vec![ref_part(planned_for.clone())]),
            ]),
            env: BTreeMap::from([(
                "COUNT".to_owned(),
                Template(vec![ref_part(output_ref("load"))]),
            )]),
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
    };
    assert_eq!(task.references(), vec![&planned_for, &output_ref("load")]);
}

#[test]
fn empty_tasks_have_no_references() {
    let task = Task {
        id: id("start"),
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
    };
    assert_eq!(task.references(), Vec::<&Reference>::new());
}

#[test]
fn settings_without_how_a_task_starts_read_as_forked_from_the_preloaded_server() {
    let settings: TaskSettings = serde_json::from_value(json!({
        "retries": 0, "retry_delay_ms": 300_000, "timeout_ms": null,
        "queue": "default", "max_output_size": 1_048_576,
    }))
    .unwrap();
    assert_eq!((settings.preload, settings.fresh_process), (true, false));
}

#[test]
fn a_mapped_tasks_expand_round_trips_and_its_references_count() {
    let json = serde_json::json!({
        "id": "load", "kind": "python",
        "arguments": {"bucket": {"literal": "raw"}},
        "settings": {"retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                     "queue": "default", "max_output_size": 1_048_576},
        "output_type": {"type": "int"},
        "expand": {"product": [
            {"name": "path", "value": {"ref": {"kind": "output", "task": "list_files"}}}
        ]}
    });
    let task: Task = serde_json::from_value(json.clone()).unwrap();
    let Some(Expand::Product(over)) = &task.expand else {
        panic!("expected a product: {:?}", task.expand)
    };
    assert_eq!(over.iter().map(|m| &m.name).collect::<Vec<_>>(), ["path"]);
    assert_eq!(task.references().len(), 1);
    let written = serde_json::to_value(&task).unwrap();
    assert_eq!(written["expand"], json["expand"]);
    assert_eq!(serde_json::from_value::<Task>(written).unwrap(), task);
    let kwargs: Expand =
        serde_json::from_value(serde_json::json!({"kwargs": {"literal": [{"a": 1}]}})).unwrap();
    assert!(matches!(kwargs, Expand::Kwargs(_)));
    // An unmapped task writes no `expand`.
    let mut plain = task.clone();
    plain.expand = None;
    assert!(
        serde_json::to_value(&plain)
            .unwrap()
            .get("expand")
            .is_none()
    );
}

#[test]
fn an_extension_kind_keeps_its_payload_as_it_is() {
    let kind: TaskKind = serde_json::from_value(json!({
        "kind": "extension", "name": "spark", "version": "1.0",
        "payload": {"job": "daily", "nested": [1, {"a": null}]}
    }))
    .unwrap();
    let TaskKind::Extension {
        name,
        version,
        payload,
        ..
    } = &kind
    else {
        panic!("{kind:?}");
    };
    assert_eq!((name.as_str(), version.as_str()), ("spark", "1.0"));
    assert_eq!(
        payload,
        &json!({"job": "daily", "nested": [1, {"a": null}]})
    );
    let back = serde_json::to_value(&kind).unwrap();
    assert_eq!(
        back["payload"],
        json!({"job": "daily", "nested": [1, {"a": null}]})
    );
    let without: TaskKind =
        serde_json::from_value(json!({"kind": "extension", "name": "spark", "version": "1"}))
            .unwrap();
    assert!(matches!(
        without,
        TaskKind::Extension {
            payload: serde_json::Value::Null,
            ..
        }
    ));
}

#[test]
fn an_extension_name_is_a_config_key_of_its_own() {
    for good in ["spark", "k8s-job", "a_b", "A1"] {
        assert_eq!(check_extension_name(good), Ok(()), "{good}");
    }
    for bad in [
        "",
        "1spark",
        "a b",
        "a__b",
        "a.b",
        "discover",
        "Discover",
        &"a".repeat(65),
    ] {
        assert!(check_extension_name(bad).is_err(), "{bad}");
    }
}

#[test]
fn an_extension_version_is_counted_in_characters() {
    // Grok's review of M5.2i: the master counted bytes, the SDK characters.
    assert_eq!(check_extension_version(&"é".repeat(64)), Ok(()));
    for bad in ["", "1 0", "1\u{7}", &"é".repeat(65), "1\t"] {
        assert!(check_extension_version(bad).is_err(), "{bad:?}");
    }
}
