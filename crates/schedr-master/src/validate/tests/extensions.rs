//! Tests of extensions' checks.

use pretty_assertions::assert_eq;

use super::*;

#[test]
fn reading_the_default_storage_is_refused_where_the_worker_has_none() {
    // Decision 511: refused when parsed, where every task failed at run time.
    let load = task(
        "load",
        &json!({"a": {"ref": secret(None, "etl/api", Some("token"))}}),
    );
    let dag = dag_with(&json!({"tasks": [load], "edges": []}));
    let refused = storage_problems(&dag, &named(&[], Some(false)));
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert!(
        refused[0].contains("the worker that parsed it has none"),
        "{refused:?}"
    );
    assert_eq!(
        storage_problems(&dag, &named(&["db"], Some(true))),
        Vec::<String>::new()
    );
    assert_eq!(
        storage_problems(&dag, &named(&[], None)),
        Vec::<String>::new(),
        "an older worker doesn't say: not checked"
    );
}

#[test]
fn a_storage_the_worker_lacks_is_refused_once_per_task() {
    let mut load = task(
        "load",
        &json!({"a": {"ref": secret(Some("vault"), "a", Some("k"))},
                "b": {"ref": secret(Some("vault"), "b", Some("k"))},
                "c": {"ref": secret(None, "c", Some("k"))}}),
    );
    load["secrets"] = json!([{"kind": "prefix", "storage": "old", "prefix": "x/"}]);
    let dag = dag_with(&json!({"tasks": [load], "edges": []}));
    assert_eq!(
        storage_problems(&dag, &named(&["db"], None)),
        [
            "task `load`: no secret storage `vault` on the worker that parsed it (configured: \
             `db`; `[secret_storage.vault]` in the workers' configuration)",
            "task `load`: no secret storage `old` on the worker that parsed it (configured: \
             `db`; `[secret_storage.old]` in the workers' configuration)",
        ]
    );
    let none = storage_problems(&dag, &named(&[], None));
    assert!(none[0].contains("(configured: none;"), "{none:?}");
}

#[test]
fn a_parse_is_checked_against_the_workers_storages() {
    let load = task(
        "load",
        &json!({"a": {"ref": secret(Some("vault"), "a", Some("k"))}}),
    );
    let dag = dag_with(&json!({"tasks": [load], "edges": []}));
    let storages = named(&[], None);
    let checks = Checks {
        secret_storages: Some(&storages),
        ..Checks::new(MASTER, LIMIT)
    };
    let files = validate_files("etl", vec![file("sync.py", vec![dag.clone()])], &checks);
    assert_eq!(files[0].dags, []);
    assert!(
        files[0]
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("no secret storage `vault`")
    );
    // Unknown storages (a worker restored from the database): not checked.
    let files = validate_files(
        "etl",
        vec![file("sync.py", vec![dag])],
        &Checks::new(MASTER, LIMIT),
    );
    assert_eq!(files[0].error, None);
}

#[test]
fn an_extension_task_is_checked_for_its_name_version_and_payload() {
    let good = extension_task("spark", "spark", "1.0", &json!({"job": "daily"}));
    let dag = dag_with(&json!({"tasks": [good], "edges": []}));
    assert_eq!(
        dag_problems(&dag, "etl", "sync.py", MASTER),
        Vec::<String>::new()
    );
    let big = "x".repeat(schedr_model::task::MAX_EXTENSION_PAYLOAD);
    let bad = [
        extension_task("a", "Bad name", "1.0", &json!({})),
        extension_task("b", "discover", "1.0", &json!({})),
        extension_task("c", "spark", "", &json!({})),
        extension_task("d", "spark", "1 0", &json!({})),
        extension_task("e", "spark", "1.0", &json!({"blob": big})),
    ];
    let dag = dag_with(&json!({"tasks": bad, "edges": []}));
    let problems = dag_problems(&dag, "etl", "sync.py", MASTER);
    for (task, what) in [
        ("a", "a name is 1 to 64"),
        ("b", "is a key of `[extensions]`"),
        ("c", "its version ``"),
        ("d", "its version `1 0`"),
        ("e", "over the 1 MiB"),
    ] {
        assert!(
            problems
                .iter()
                .any(|p| p.contains(&format!("task `{task}`")) && p.contains(what)),
            "{task}: {problems:#?}"
        );
    }
}

#[test]
fn an_extension_tasks_cleanup_is_its_plugins_and_only_its() {
    let mut ext = extension_task("spark", "spark", "1.0", &json!({}));
    ext["cleanup"] = json!({"run": "python", "retries": 0, "retry_delay_ms": 0});
    let mut python = task("load", &json!({}));
    python["cleanup"] = json!({"run": "extension", "retries": 0, "retry_delay_ms": 0});
    let dag = dag_with(&json!({"tasks": [ext, python], "edges": []}));
    let problems = dag_problems(&dag, "etl", "sync.py", MASTER);
    assert!(
        problems
            .iter()
            .any(|p| p.contains("task `spark`: an extension task's cleanup is its plugin's")),
        "{problems:#?}"
    );
    assert!(
        problems
            .iter()
            .any(|p| p.contains("task `load`: an `extension` cleanup belongs")),
        "{problems:#?}"
    );
    let mut ext = extension_task("spark", "spark", "1.0", &json!({}));
    ext["cleanup"] = json!({"run": "extension", "retries": 0, "retry_delay_ms": 0});
    let dag = dag_with(&json!({"tasks": [ext], "edges": []}));
    assert_eq!(
        dag_problems(&dag, "etl", "sync.py", MASTER),
        Vec::<String>::new()
    );
}

#[test]
fn an_extension_no_connected_worker_offers_is_warned_about_not_refused() {
    let ext = extension_task("spark", "spark", "1.1", &json!({}));
    let dag = dag_with(&json!({"tasks": [ext], "edges": []}));
    let offered = BTreeSet::from([crate::workers::ExtensionRef {
        name: "spark".to_owned(),
        version: "1.0".to_owned(),
    }]);
    let checks = Checks {
        extensions: Some(&offered),
        ..Checks::new(MASTER, LIMIT)
    };
    let files = validate_files("etl", vec![file("sync.py", vec![dag.clone()])], &checks);
    assert_eq!(files[0].dags.len(), 1, "kept: a worker may connect later");
    assert_eq!(files[0].warnings.len(), 1, "{:?}", files[0].warnings);
    assert!(files[0].warnings[0].contains("no connected worker offers extension `spark` 1.1"));
    let offered = BTreeSet::from([crate::workers::ExtensionRef {
        name: "spark".to_owned(),
        version: "1.1".to_owned(),
    }]);
    let checks = Checks {
        extensions: Some(&offered),
        ..Checks::new(MASTER, LIMIT)
    };
    let files = validate_files("etl", vec![file("sync.py", vec![dag])], &checks);
    assert_eq!(files[0].warnings, Vec::<String>::new());
}

/// Decision 538: an extension task's arguments may refer to upstream outputs, never to a
/// secret (resolved before its secrets are fetched); the problem says what to do instead.
#[test]
fn an_extension_tasks_arguments_refer_to_no_secret() {
    let mut task = extension_task("spark", "spark", "1.0", &json!(null));
    task["arguments"] = json!({"t": {"ref": {"kind": "secret", "path": "spark", "key": "token"}}});
    let dag = dag_with(&json!({"tasks": [task], "edges": []}));
    let problems = dag_problems(&dag, "etl", "sync.py", MASTER);
    assert!(
        problems
            .iter()
            .any(|p| p.contains("can't refer to a secret") && p.contains("secrets=")),
        "{problems:#?}"
    );
}

/// agy's review of M5.3j: the services a task calls are checked as extensions are: a name, once,
/// at one or more valid versions.
#[test]
fn a_tasks_services_are_checked() {
    let mut task = task("load", &json!({}));
    task["settings"]["services"] = json!([
        {"name": "spark", "versions": []},
        {"name": "Bad name", "versions": ["1.0"]},
        {"name": "store", "versions": ["1 0"]},
        {"name": "spark", "versions": ["1.0"]}
    ]);
    let dag = dag_with(&json!({"tasks": [task], "edges": []}));
    let problems = dag_problems(&dag, "etl", "sync.py", MASTER);
    for what in ["has no version", "`Bad name`", "`store`", "listed twice"] {
        assert!(
            problems.iter().any(|p| p.contains(what)),
            "{what}: {problems:#?}"
        );
    }
}
