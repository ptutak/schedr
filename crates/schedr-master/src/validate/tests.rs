use pretty_assertions::assert_eq;
use serde_json::{Value as Json, json};

use super::*;

const MASTER: SchedrVersion = SchedrVersion::new(1, 0);

/// The master's message limit in these tests: the default, 64 MiB.
const LIMIT: usize = 64 << 20;

fn task(id: &str, arguments: &Json) -> Json {
    json!({
        "id": id, "kind": "python", "arguments": arguments,
        "settings": {
            "retries": 0, "retry_delay_ms": 300_000, "timeout_ms": null,
            "queue": "default", "max_output_size": 1_048_576
        },
        "output_type": {"type": "int"}
    })
}

fn branch(id: &str) -> Json {
    let mut branch = task(id, &json!({}));
    branch["branch"] = json!(true);
    branch["output_type"] = json!({"type": "list", "item": {"type": "str"}});
    branch
}

fn output_of(task: &str) -> Json {
    json!({"ref": {"kind": "output", "task": task}})
}

fn edge(from: &str, to: &str, kind: &str) -> Json {
    json!({"from": from, "to": to, "kind": kind})
}

fn dag_with(changes: &Json) -> Dag {
    let mut dag = json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "sync.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1,
        "tasks": [task("extract", &json!({})), task("load", &json!({"rows": output_of("extract")}))],
        "edges": [edge("extract", "load", "data")]
    });
    for (key, value) in changes.as_object().unwrap() {
        dag[key] = value.clone();
    }
    serde_json::from_value(dag).unwrap()
}

fn problems(changes: &Json) -> Vec<String> {
    dag_problems(&dag_with(changes), "etl", "sync.py", MASTER)
}

#[test]
fn a_valid_dag_has_no_problems() {
    assert_eq!(problems(&json!({})), Vec::<String>::new());
}

#[test]
fn dag_json_from_a_newer_or_other_major_version_cant_be_read() {
    assert_eq!(
        problems(&json!({"produced_by": "1.1"})),
        ["produced by schedr 1.1, which this master (schedr 1.0) can't read"]
    );
    assert_eq!(problems(&json!({"produced_by": "2.0"})).len(), 1);
    assert_eq!(problems(&json!({"produced_by": "0.1"})).len(), 1);
    let older = dag_with(&json!({"produced_by": "1.0"}));
    assert_eq!(
        dag_problems(&older, "etl", "sync.py", SchedrVersion::new(1, 3)),
        Vec::<String>::new()
    );
}

#[test]
fn the_location_must_be_the_file_parsed() {
    assert_eq!(
        problems(&json!({"location": {"root": "etl", "path": "other.py"}})),
        ["located at etl:other.py in its DAG JSON, but parsed from etl:sync.py"]
    );
}

/// A daily trigger running from `start` to `end`.
fn daily(start: &str, end: &str) -> Json {
    json!({"kind": "cron", "expression": "@daily", "timezone": "UTC", "catchup": false,
           "start": start, "end": end})
}

#[test]
fn run_limits_and_the_window_are_checked() {
    assert_eq!(
        problems(&json!({"max_active_runs": 0})),
        ["max_active_runs must be at least 1"]
    );
    assert_eq!(
        problems(&json!({"max_active_tasks": 0})),
        ["max_active_tasks must be at least 1"]
    );
    let mut limited = task("extract", &json!({}));
    limited["settings"]["max_active"] = json!(0);
    limited["settings"]["max_active_per_run"] = json!(0);
    assert_eq!(
        problems(
            &json!({"tasks": [limited, task("load", &json!({"rows": output_of("extract")}))]})
        ),
        [
            "task `extract`: max_active must be at least 1",
            "task `extract`: max_active_per_run must be at least 1"
        ]
    );
    // Set, they read and pass.
    assert_eq!(
        problems(&json!({"max_active_tasks": 3})),
        Vec::<String>::new()
    );
    assert_eq!(
        problems(&json!({"trigger": daily("2026-02-01T00:00:00Z", "2026-01-01T00:00:00Z")})),
        ["start (2026-02-01T00:00:00Z) is after end (2026-01-01T00:00:00Z)"]
    );
    assert_eq!(
        problems(&json!({"trigger": daily("2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z")})),
        Vec::<String>::new()
    );
}

#[test]
fn the_trigger_must_be_usable() {
    assert_eq!(
        problems(
            &json!({"trigger": {"kind": "cron", "expression": "0 3 * * *", "timezone": "Mars/Base", "catchup": false}})
        ),
        ["trigger: unknown time zone `Mars/Base`"]
    );
    assert_eq!(
        problems(&json!({"trigger": {"kind": "every", "interval_ms": 0, "catchup": false}})),
        ["trigger: the interval of an Every trigger must be positive"]
    );
}

#[test]
fn task_ids_are_unique() {
    assert_eq!(
        problems(&json!({"tasks": [task("a", &json!({})), task("a", &json!({}))], "edges": []})),
        ["task `a` is defined more than once"]
    );
}

#[test]
fn edges_join_tasks_of_the_dag() {
    assert_eq!(
        problems(
            &json!({"edges": [edge("extract", "load", "data"), edge("extract", "ghost", "order")]})
        ),
        ["edge `extract` -> `ghost`: no task `ghost`"]
    );
    assert_eq!(
        problems(
            &json!({"edges": [edge("extract", "load", "data"), edge("load", "load", "order")]})
        ),
        [
            "task `load` depends on itself",
            "the tasks `load` depend on each other in a cycle"
        ]
    );
}

#[test]
fn selection_edges_come_only_from_branches_and_only_selection_edges_from_them() {
    assert_eq!(
        problems(
            &json!({"edges": [edge("extract", "load", "data"), edge("extract", "load", "selection")]})
        ),
        ["edge `extract` -> `load`: a selection edge, but `extract` isn't a `@branch` task"]
    );
    let tasks = json!([branch("pick"), task("a", &json!({})), task("b", &json!({}))]);
    assert_eq!(
        problems(
            &json!({"tasks": tasks, "edges": [edge("pick", "a", "selection"), edge("pick", "b", "order")]})
        ),
        [
            "edge `pick` -> `b`: of kind `order`, but every edge from the `@branch` task `pick` must be a selection edge (or an order edge out of its group, decision 94)"
        ]
    );
    // A dependency on a group that ends with the branch (decision 94): an order edge out of
    // the group, not one inside it, and never a data edge.
    let mut pick = branch("route.pick");
    pick["group"] = json!("route");
    let mut inside = task("route.audit", &json!({}));
    inside["group"] = json!("route");
    let tasks = json!([pick, inside, task("then", &json!({}))]);
    let groups = json!([{"id": "route", "parent": null}]);
    let edges = json!([
        edge("route.pick", "then", "order"),
        edge("route.pick", "route.audit", "order"),
    ]);
    assert_eq!(
        problems(&json!({"tasks": tasks, "edges": edges, "groups": groups})),
        [
            "edge `route.pick` -> `route.audit`: of kind `order`, but every edge from the `@branch` task `route.pick` must be a selection edge (or an order edge out of its group, decision 94)"
        ]
    );
}

#[test]
fn cycles_name_the_tasks_left_over() {
    let tasks = json!([
        task("a", &json!({})),
        task("b", &json!({})),
        task("c", &json!({})),
        task("d", &json!({}))
    ]);
    let edges = json!([
        edge("a", "b", "order"),
        edge("b", "c", "order"),
        edge("c", "b", "order"),
        edge("c", "d", "order")
    ]);
    assert_eq!(
        problems(&json!({"tasks": tasks, "edges": edges})),
        ["the tasks `b`, `c`, `d` depend on each other in a cycle"]
    );
}

#[test]
fn outputs_are_used_only_along_data_edges() {
    assert_eq!(
        problems(&json!({"edges": [edge("extract", "load", "order")]})),
        ["task `load` uses the output of `extract` without a data edge from it"]
    );
    // A branch's targets read what it chose along their selection edges.
    let tasks = json!([
        branch("extract"),
        task("load", &json!({"rows": output_of("extract")}))
    ]);
    assert_eq!(
        problems(&json!({"tasks": tasks, "edges": [edge("extract", "load", "selection")]})),
        Vec::<String>::new()
    );
    let tasks = json!([
        task("extract", &json!({})),
        task(
            "load",
            &json!({"a": output_of("ghost"), "b": output_of("ghost")})
        )
    ]);
    assert_eq!(
        problems(&json!({"tasks": tasks, "edges": []})),
        ["task `load` uses the output of `ghost`, which isn't a task of the DAG"]
    );
    let run_info = json!({"ref": {"kind": "dag_ctx", "field": "planned_for"}});
    let tasks = json!([task("extract", &json!({"when": run_info}))]);
    assert_eq!(
        problems(&json!({"tasks": tasks, "edges": []})),
        Vec::<String>::new()
    );
}

/// `extract` as a resource's setup, `load` its user, `drop` its cleanup, changed by `changes`.
fn resource_problems_of(resource: &Json, edges: &Json) -> Vec<String> {
    problems(&json!({
        "tasks": [task("extract", &json!({})), task("load", &json!({})), task("drop", &json!({}))],
        "edges": edges,
        "resources": [resource],
    }))
}

#[test]
fn a_resource_joins_its_parts_and_users() {
    let resource = json!({"setup": "extract", "cleanup": "drop", "users": ["load"]});
    let edges = json!([
        edge("extract", "load", "requirement"),
        edge("extract", "drop", "requirement")
    ]);
    assert_eq!(
        resource_problems_of(&resource, &edges),
        Vec::<String>::new()
    );
}

#[test]
fn a_resource_names_tasks_of_the_dag() {
    let resource = json!({"setup": "extract", "cleanup": "drop", "users": ["nowhere"]});
    let edges = json!([edge("extract", "drop", "data")]);
    assert_eq!(
        resource_problems_of(&resource, &edges),
        vec![
            "resource `extract`: `nowhere` isn't a task of the DAG",
            "resource `extract`: its users and the edges from it differ on `nowhere`",
        ]
    );
}

#[test]
fn a_task_is_a_part_of_one_resource() {
    let found = problems(&json!({
        "resources": [
            {"setup": "extract", "cleanup": "load", "users": []},
            {"setup": "extract", "cleanup": "load", "users": []},
        ],
        "edges": [edge("extract", "load", "data")],
    }));
    assert_eq!(
        found,
        vec![
            "task `extract` is a part of two resources",
            "task `load` is a part of two resources",
        ]
    );
}

#[test]
fn a_part_of_a_resource_isnt_its_user() {
    let resource = json!({"setup": "extract", "cleanup": "drop", "users": ["extract"]});
    let edges = json!([edge("extract", "drop", "data")]);
    assert_eq!(
        resource_problems_of(&resource, &edges),
        vec!["resource `extract`: a part of it can't be its user"]
    );
}

#[test]
fn a_cleanup_follows_its_setup_along_a_data_or_requirement_edge() {
    let resource = json!({"setup": "extract", "cleanup": "drop", "users": []});
    assert_eq!(
        resource_problems_of(&resource, &json!([edge("extract", "drop", "order")])),
        vec!["resource `extract`: no data or requirement edge to its cleanup `drop`"]
    );
}

#[test]
fn the_users_and_the_edges_from_the_setup_agree() {
    let edges = json!([edge("extract", "drop", "data")]);
    let listed = json!({"setup": "extract", "cleanup": "drop", "users": ["load"]});
    assert_eq!(
        resource_problems_of(&listed, &edges),
        vec!["resource `extract`: its users and the edges from it differ on `load`"]
    );
    let edges = json!([
        edge("extract", "drop", "data"),
        edge("extract", "load", "requirement")
    ]);
    let unlisted = json!({"setup": "extract", "cleanup": "drop", "users": []});
    assert_eq!(
        resource_problems_of(&unlisted, &edges),
        vec!["resource `extract`: its users and the edges from it differ on `load`"]
    );
}

#[test]
fn a_setup_isnt_mapped() {
    let mut mapped = task("extract", &json!({}));
    mapped["expand"] = json!({"product": [{"name": "n", "value": {"literal": [1, 2]}}]});
    let found = problems(&json!({
        "tasks": [mapped, task("drop", &json!({}))],
        "edges": [edge("extract", "drop", "requirement")],
        "resources": [{"setup": "extract", "cleanup": "drop", "users": []}],
    }));
    assert!(
        found.contains(&"resource `extract`: `extract` can't be mapped".to_owned()),
        "{found:?}"
    );
}

#[test]
fn cleanups_cant_wait_for_each_other() {
    let found = problems(&json!({
        "tasks": [
            task("sa", &json!({})), task("ca", &json!({})),
            task("sb", &json!({})), task("cb", &json!({})),
        ],
        "edges": [
            edge("sa", "ca", "requirement"), edge("sa", "cb", "requirement"),
            edge("sb", "cb", "requirement"), edge("sb", "ca", "requirement"),
        ],
        "resources": [
            {"setup": "sa", "cleanup": "ca", "users": ["cb"]},
            {"setup": "sb", "cleanup": "cb", "users": ["ca"]},
        ],
    }));
    assert_eq!(
        found,
        vec!["the tasks `ca`, `cb` depend on each other in a cycle"]
    );
}

#[test]
fn a_user_cant_wait_for_the_cleanup_waiting_for_it() {
    let resource = json!({"setup": "extract", "cleanup": "drop", "users": ["load"]});
    let edges = json!([
        edge("extract", "drop", "requirement"),
        edge("extract", "load", "requirement"),
        edge("drop", "load", "order"),
    ]);
    assert_eq!(
        resource_problems_of(&resource, &edges),
        vec!["the tasks `drop`, `load` depend on each other in a cycle"]
    );
}

#[test]
fn a_task_that_isnt_a_user_may_wait_for_a_cleanup() {
    let resource = json!({"setup": "extract", "cleanup": "drop", "users": []});
    let edges = json!([
        edge("extract", "drop", "requirement"),
        edge("drop", "load", "order"),
    ]);
    assert_eq!(
        resource_problems_of(&resource, &edges),
        Vec::<String>::new()
    );
}

fn file(path: &str, dags: Vec<Dag>) -> ParsedFile {
    ParsedFile {
        script_roots: Vec::new(),
        path: path.to_owned(),
        dags,
        connections: Vec::new(),
        error: None,
        warnings: Vec::new(),
    }
}

#[test]
fn files_with_invalid_dags_become_import_errors() {
    let bad = dag_with(&json!({"max_active_runs": 0, "produced_by": "0.9"}));
    let files = validate_files(
        "etl",
        vec![file("sync.py", vec![dag_with(&json!({})), bad])],
        &Checks::new(MASTER, LIMIT),
    );
    assert_eq!(files[0].dags, []);
    let error = files[0].error.as_ref().unwrap();
    assert_eq!(error.exception, INVALID_DAG_EXCEPTION);
    assert_eq!(
        error.message,
        "DAG `sync`: produced by schedr 0.9, which this master (schedr 1.0) can't read\n\
         DAG `sync`: max_active_runs must be at least 1"
    );
}

#[test]
fn valid_files_and_import_errors_are_kept() {
    let error = ErrorSummary {
        exception: "ImportError".to_owned(),
        message: "no module".to_owned(),
        traceback: String::new(),
    };
    let failed = ParsedFile {
        script_roots: Vec::new(),
        path: "bad.py".to_owned(),
        dags: vec![dag_with(&json!({}))],
        connections: Vec::new(),
        error: Some(error.clone()),
        warnings: Vec::new(),
    };
    let good = file("sync.py", vec![dag_with(&json!({}))]);
    let files = validate_files(
        "etl",
        vec![good.clone(), failed],
        &Checks::new(MASTER, LIMIT),
    );
    assert_eq!(files[0], good);
    assert_eq!(files[1].dags, []);
    assert_eq!(files[1].error, Some(error));
}

#[test]
fn paths_must_stay_inside_the_root() {
    for path in ["", "/etc/x.py", "../x.py", "a/../x.py", "./x.py", "a\\x.py"] {
        // Its connections go too: a connection test would import the file by its path.
        let mut outside = file(path, vec![]);
        outside.connections =
            vec![serde_json::from_value(json!({"name": "db", "params": {}})).unwrap()];
        let files = validate_files("etl", vec![outside], &Checks::new(MASTER, LIMIT));
        assert_eq!(files[0].connections, [], "{path}");
        let error = files[0].error.as_ref().unwrap();
        assert_eq!(error.exception, INVALID_PATH_EXCEPTION, "{path}");
        assert_eq!(
            error.message,
            format!("`{path}` isn't a relative path inside the root")
        );
    }
    let files = validate_files(
        "etl",
        vec![file("team/a.py", vec![])],
        &Checks::new(MASTER, LIMIT),
    );
    assert_eq!(files[0].error, None);
}

#[test]
fn a_trigger_whose_events_cant_reach_the_master_is_refused() {
    // Grok's review of M4.11f: a batch fills its window to the trigger's limit.
    let dag = dag_with(&json!({
        "trigger": {
            "kind": "event",
            "task": {
                "id": "files", "kind": "sensor", "mode": "poke", "arguments": {},
                "every_ms": 1000, "batch_ms": 60_000,
                "settings": {
                    "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                    "queue": "default", "max_output_size": 100_000_000u64
                },
                "output_type": {"type": "none"}
            }
        },
        "tasks": [], "edges": []
    }));
    let problems = output_problems(&dag, LIMIT);
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(
        problems[0].starts_with("task `files`: max_output_size"),
        "{problems:?}"
    );
}

#[test]
fn a_task_whose_output_cant_reach_the_master_is_refused() {
    let mut command = task("dump", &json!({}));
    command["kind"] = json!("command");
    command["command"] = json!({"shell": [{"text": "cat big"}]});
    command["settings"]["max_output_size"] = json!(40u64 << 20);
    let mut python = task("load", &json!({}));
    python["settings"]["max_output_size"] = json!(40u64 << 20);
    let dag = dag_with(&json!({"tasks": [command, python], "edges": []}));
    // 40 MiB fits 64 MiB for a Python task; a command's two streams don't.
    assert_eq!(
        output_problems(&dag, LIMIT),
        [
            "task `dump`: max_output_size 40 MiB (stdout and stderr each) can't reach the master, \
          which accepts results up to 32736 KiB ([grpc] max_message_size, less 64 KiB \
          for the rest of the result): lower max_output_size, or raise the setting"
        ]
    );
    assert_eq!(output_problems(&dag, 128 << 20), Vec::<String>::new());
    // Through the file check: the DAG is refused as an import error.
    let files = validate_files(
        "etl",
        vec![file("sync.py", vec![dag])],
        &Checks::new(MASTER, LIMIT),
    );
    let error = files[0].error.as_ref().unwrap();
    assert!(
        error
            .message
            .contains("task `dump`: max_output_size 40 MiB"),
        "{}",
        error.message
    );
}

#[test]
fn groups_must_be_unique_nest_properly_and_be_declared() {
    let mut grouped = task("load.x", &json!({}));
    grouped["group"] = json!("load");
    let mut stray = task("y", &json!({}));
    stray["group"] = json!("ghost");
    let groups = json!([
        {"id": "load"},
        {"id": "load.eu", "parent": "load"},
        {"id": "a", "parent": "b"},
        {"id": "b", "parent": "a"},
        {"id": "c", "parent": "missing"},
        {"id": "load"}
    ]);
    assert_eq!(
        problems(&json!({"tasks": [grouped, stray], "edges": [], "groups": groups})),
        [
            "group `load` is defined more than once",
            "group `a` is nested inside itself",
            "group `b` is nested inside itself",
            "group `c`: its parent `missing` isn't a group of the DAG",
            "task `y`: its group `ghost` isn't a group of the DAG"
        ]
    );
    let mut fine = task("load.eu.x", &json!({}));
    fine["group"] = json!("load.eu");
    let groups = json!([{"id": "load"}, {"id": "load.eu", "parent": "load"}]);
    assert_eq!(
        problems(&json!({"tasks": [fine], "edges": [], "groups": groups})),
        Vec::<String>::new()
    );
}

#[test]
fn a_mapped_branch_and_a_kwargs_argument_also_fixed_are_refused() {
    let mut chooser = branch("choose");
    chooser["expand"] = json!({"product": [{"name": "n", "value": {"literal": [1]}}]});
    // `.partial(bucket=...).expand_kwargs([...])` naming `bucket` again, as a literal list
    // and as a list holding references.
    let mut literal = task("load", &json!({"bucket": {"literal": "raw"}}));
    literal["expand"] = json!({"kwargs": {"literal": [{"path": "a"}, {"bucket": "b"}]}});
    let mut listed = task("copy", &json!({"bucket": {"literal": "raw"}}));
    listed["expand"] = json!({"kwargs": {"list": [{"map": {"bucket": output_of("extract")}}]}});
    let tasks = [chooser, literal, listed, task("extract", &json!({}))];
    let edges = [edge("extract", "copy", "data")];
    assert_eq!(
        problems(&json!({"tasks": tasks, "edges": edges})),
        [
            "task `choose`: a @branch task can't be mapped (`.expand()`)",
            "task `load`: argument `bucket` is both fixed (`.partial()`) and mapped \
             (`.expand_kwargs()`)",
            "task `copy`: argument `bucket` is both fixed (`.partial()`) and mapped \
             (`.expand_kwargs()`)",
        ]
    );
}

#[test]
fn a_mapped_tasks_names_are_checked() {
    let mut mapped = task("load", &json!({"bucket": {"literal": "raw"}}));
    mapped["expand"] = json!({"product": [
        {"name": "bucket", "value": {"literal": ["a"]}},
        {"name": "path", "value": {"literal": [1]}},
        {"name": "path", "value": {"literal": [2]}}
    ]});
    let mut empty = task("none", &json!({}));
    empty["expand"] = json!({"product": []});
    assert_eq!(
        problems(&json!({"tasks": [mapped, empty], "edges": []})),
        [
            "task `load`: argument `bucket` is both fixed (`.partial()`) and mapped (`.expand()`)",
            "task `load`: argument `path` is mapped twice (`.expand()`)",
            "task `none`: `.expand()` names no argument"
        ]
    );
    // A reference in what it maps over is a reference like any: it needs its data edge.
    let mut over_output = task("load", &json!({}));
    over_output["expand"] = json!({"kwargs": output_of("extract")});
    let found =
        problems(&json!({"tasks": [task("extract", &json!({})), over_output], "edges": []}));
    assert!(
        found.contains(
            &"task `load` uses the output of `extract` without a data edge from it".to_owned()
        ),
        "{found:?}"
    );
}

#[test]
fn a_shell_command_with_a_placeholder_is_refused() {
    let mut shell = task("notify", &json!({}));
    shell["kind"] = json!("command");
    shell["command"] = json!({"shell": [{"text": "./notify.sh "}, output_of("extract")]});
    let mut argv = task("echo", &json!({}));
    argv["kind"] = json!("command");
    argv["command"] = json!({"argv": [[{"text": "echo"}], [output_of("extract")]]});
    let found = problems(&json!({
        "tasks": [task("extract", &json!({})), shell, argv],
        "edges": [edge("extract", "notify", "data"), edge("extract", "echo", "data")]
    }));
    assert_eq!(
        found,
        [
            "task `notify`: a shell command takes no placeholders (the shell would read a value \
             as code): pass values as arguments or in `env`"
        ]
    );
}

fn params_decl() -> Json {
    json!({
        "type": {"type": "dataclass", "name": "P", "fields": [
            {"name": "region", "type": {"type": "str"}, "required": false},
            {"name": "days", "type": {"type": "list", "item": {"type": "int"}}, "required": false},
        ]},
        "schema": {"type": "object", "properties": {
            "region": {"type": "string"}, "days": {"type": "array", "items": {"type": "integer"}},
        }, "additionalProperties": false},
        "defaults": {"region": "eu", "days": [1]},
    })
}

fn param(path: &Json) -> Json {
    json!({"ref": {"kind": "param", "path": path}})
}

#[test]
fn a_dags_params_references_need_its_params_and_existing_paths() {
    let uses = |path: &Json| {
        json!({"tasks": [task("extract", &json!({"r": param(path)})),
                         task("load", &json!({"rows": output_of("extract")}))]})
    };
    assert_eq!(
        problems(&uses(&json!(["region"]))),
        [
            "task `extract` uses `dag_ctx.params.region`, but the DAG declares no params \
          (`Dag(params=...)`)"
        ]
    );
    let mut with_params = uses(&json!(["days", 0]));
    with_params["params"] = params_decl();
    assert_eq!(problems(&with_params), Vec::<String>::new());
    let mut missing = uses(&json!(["nope"]));
    missing["params"] = params_decl();
    assert_eq!(
        problems(&missing),
        ["task `extract` uses `dag_ctx.params.nope`, which the DAG's params don't have"]
    );
}

#[test]
fn a_task_cant_be_mapped_over_the_runs_params() {
    let mut mapped = task("extract", &json!({}));
    mapped["expand"] = json!({"product": [{"name": "day", "value": param(&json!(["days"]))}]});
    let found = problems(&json!({
        "params": params_decl(),
        "tasks": [mapped, task("load", &json!({"rows": output_of("extract")}))],
    }));
    assert_eq!(
        found,
        [
            "task `extract` is mapped over the run's params: the number of instances can't depend \
          on them"
        ]
    );
}

#[test]
fn a_dags_params_are_checked_with_it() {
    let mut decl = params_decl();
    decl["schema"]["properties"]["region"]["x-widget"] = json!("select");
    let found = problems(&json!({"params": decl}));
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].contains("keyword `x-widget`"), "{found:?}");
    let mut required = params_decl();
    required["defaults"] = json!({"days": [1]});
    required["schema"]["required"] = json!(["region"]);
    let scheduled = json!({"params": required, "trigger": {"kind": "every", "interval_ms": 60_000, "catchup": false}});
    assert_eq!(
        problems(&scheduled),
        ["params: `region` has no default, but the DAG has a schedule (its runs use the defaults)"]
    );
}

fn secret(storage: Option<&str>, path: &str, key: Option<&str>) -> Json {
    let mut reference = json!({"kind": "secret", "path": path});
    if let Some(storage) = storage {
        reference["storage"] = json!(storage);
    }
    if let Some(key) = key {
        reference["key"] = json!(key);
    }
    reference
}

fn command(id: &str, argv: &Json, env: &Json) -> Json {
    let mut command = task(id, &json!({}));
    command["kind"] = json!("command");
    command["command"] = json!({"argv": argv});
    command["env"] = env.clone();
    command["output_type"] = json!({"type": "process_result"});
    command
}

#[test]
fn secrets_where_they_belong_pass() {
    let password = secret(None, "etl/db", Some("password"));
    let mut python = task(
        "load",
        &json!({
            "conn": {"ref": secret(Some("other"), "connections/db", None)},
            "dsn": {"template": [{"text": "postgres://u:"}, {"ref": password}]},
        }),
    );
    python["secrets"] = json!([
        {"kind": "secret", "path": "etl/api", "key": "token"},
        {"kind": "prefix", "storage": "other", "prefix": "tenants/"},
    ]);
    let shell = command(
        "dump",
        &json!([[{"text": "pg_dump"}]]),
        &json!({"PGPASSWORD": [{"ref": password}]}),
    );
    let dag = dag_with(&json!({"tasks": [python, shell], "edges": []}));
    assert_eq!(
        dag_problems(&dag, "etl", "sync.py", MASTER),
        Vec::<String>::new()
    );
    let storages = named(&["other"], None);
    assert_eq!(storage_problems(&dag, &storages), Vec::<String>::new());
}

/// A worker's storages: `names`, and whether one is the default (`None`: not reported).
fn named(names: &[&str], has_default: Option<bool>) -> WorkerStorages {
    WorkerStorages {
        names: names.iter().map(|&n| n.to_owned()).collect(),
        has_default,
    }
}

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
fn secrets_where_they_dont_belong_are_refused() {
    let password = secret(None, "etl/db", Some("password"));
    let in_argv = command(
        "dump",
        &json!([[{"text": "pg_dump"}], [{"text": "--password="}, {"ref": password}]]),
        &json!({"WHOLE": [{"ref": secret(None, "etl/db", None)}]}),
    );
    let mut bad = task(
        "load",
        &json!({"x": {"ref": secret(None, "etl//db", Some("k"))}}),
    );
    bad["secrets"] = json!([{"kind": "prefix", "prefix": "tenants"}]);
    let mut mapped = task("each", &json!({}));
    mapped["expand"] = json!({"product": [{"name": "x", "value": {"ref": password}}]});
    // A whole secret written into what instances get, as a product or as kwargs.
    let whole = json!({"template": [{"text": "u:"}, {"ref": secret(None, "etl/db", None)}]});
    let mut in_product = task("each_product", &json!({}));
    in_product["expand"] = json!({"product": [{"name": "x", "value": {"list": [whole]}}]});
    let mut in_kwargs = task("each_kwargs", &json!({}));
    in_kwargs["expand"] = json!({"kwargs": {"list": [{"map": {"x": whole}}]}});
    let found = problems(&json!({
        "tasks": [in_argv, bad, mapped, in_product, in_kwargs],
        "edges": []
    }));
    let expected = [
        "task `dump`: `secrets['etl/db']['password']` in the command line",
        "task `dump`: `secrets['etl/db']` is a whole secret",
        "task `load`: `secrets['etl//db']['k']`: a path has no empty part",
        "task `load`: secrets=: `SecretPrefix('tenants')`: a prefix ends with `/`",
        "task `each` is mapped over a secret",
        "task `each_product`: `secrets['etl/db']` is a whole secret",
        "task `each_kwargs`: `secrets['etl/db']` is a whole secret",
    ];
    for start in expected {
        assert!(
            found.iter().any(|p| p.starts_with(start)),
            "{start} not in {found:#?}"
        );
    }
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

fn connection(name: &str, host: &str) -> schedr_model::connection::ConnectionDef {
    serde_json::from_value(json!({"name": name, "params": {"host": {"literal": host}}})).unwrap()
}

#[test]
fn a_file_refused_for_its_dag_keeps_its_connections_one_failing_to_import_doesnt() {
    // The registry (worker, DAG page, `dags check`) is built from what validation leaves.
    let mut invalid = file("shared.py", vec![dag_with(&json!({"max_active_runs": 0}))]);
    invalid.connections = vec![connection("warehouse", "db")];
    let mut failed = file("broken.py", Vec::new());
    failed.connections = vec![connection("stale", "db")];
    failed.error = Some(ErrorSummary {
        exception: "ImportError".to_owned(),
        message: "no module".to_owned(),
        traceback: String::new(),
    });
    let files = validate_files("etl", vec![invalid, failed], &Checks::new(MASTER, LIMIT));
    assert!(files[0].error.is_some());
    assert_eq!(files[0].connections, [connection("warehouse", "db")]);
    assert_eq!(files[1].connections, []);
}

#[test]
fn a_connection_over_1_mib_fails_its_files_import() {
    // It would travel with each assignment of a task opening it, within the worker's 4 MiB.
    let mut big = file("sync.py", vec![dag_with(&json!({}))]);
    big.connections = vec![
        connection(
            "huge",
            &"x".repeat(schedr_model::connection::MAX_CONNECTION_SIZE),
        ),
        connection("small", "db"),
    ];
    let files = validate_files("etl", vec![big], &Checks::new(MASTER, LIMIT));
    let error = files[0].error.as_ref().unwrap();
    assert_eq!(
        error.message,
        "connection `huge`: its values take 1048624 bytes, over the 1 MiB a connection may hold \
         (they travel with each task opening it); give bigger data to the task"
    );
    assert_eq!(files[0].dags, []);
    assert_eq!(files[0].connections, [connection("small", "db")]);
}

#[test]
fn a_connection_given_by_prefix_must_be_declared_under_a_variables_prefix() {
    let mut given = command("dump", &json!([[{"text": "psql"}]]), &json!({}));
    given["connections"] = json!(["warehouse"]);
    given["connection_env"] = json!({"DB": "warehouse", "1X": "warehouse", "SCHEDR": "warehouse",
                                     "OTHER": "other"});
    let found = problems(&json!({"tasks": [given], "edges": []}));
    let expected = [
        "task `dump`: connections=: `1X`: a prefix is letters, digits and `_`",
        "task `dump`: connections=: `SCHEDR`: prefixes starting with SCHEDR are schedr's own",
        "task `dump`: connections=: `OTHER` names `other`, which the task doesn't declare",
    ];
    for start in expected {
        assert!(
            found.iter().any(|p| p.starts_with(start)),
            "{start} not in {found:#?}"
        );
    }
    assert!(!found.iter().any(|p| p.contains("`DB`")), "{found:#?}");
}

#[test]
fn a_scripts_cleanup_is_a_script() {
    let settings = task("x", &json!({}))["settings"].clone();
    let script_cleanup = json!({
        "run": {"script": {"script": "undo.sh", "interpreter": "bash"}},
        "retries": 0, "retry_delay_ms": 0,
    });
    let script = |id: &str, cleanup: &Json| {
        json!({
            "id": id, "kind": "script", "job": "r:schedr.toml#j", "script": "run.sh",
            "interpreter": "bash", "working_dir": "", "settings": settings,
            "output_type": {"type": "process_result"}, "cleanup": cleanup,
        })
    };
    let found = problems(&json!({
        "tasks": [script("fine", &script_cleanup)], "edges": [],
    }));
    assert_eq!(found, Vec::<String>::new());
    let found = problems(&json!({
        "tasks": [script("wrong", &json!({"run": "python", "retries": 0, "retry_delay_ms": 0}))],
        "edges": [],
    }));
    assert_eq!(found, ["task `wrong`: a script's cleanup is a script"]);
    let mut python = task("python_task", &json!({}));
    python["cleanup"] = script_cleanup;
    let found = problems(&json!({"tasks": [python], "edges": []}));
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(
        found[0].contains("a Python task's cleanup is a function"),
        "{found:?}"
    );
}

#[test]
fn a_cleanup_of_another_kind_than_its_task_is_refused() {
    let settings = task("x", &json!({}))["settings"].clone();
    let python_cleanup =
        json!({"run": "python", "timeout_ms": 1000, "retries": 0, "retry_delay_ms": 0});
    let mut command_cleanup = python_cleanup.clone();
    command_cleanup["run"] = json!({"command": {"shell": [{"text": "true"}]}});
    let mut python = task("python_task", &json!({}));
    python["cleanup"] = command_cleanup.clone();
    let command = json!({
        "id": "command_task", "kind": "command", "command": {"shell": [{"text": "true"}]},
        "settings": settings, "output_type": {"type": "process_result"},
        "cleanup": python_cleanup,
    });
    let empty = json!({
        "id": "empty_task", "kind": "empty", "settings": settings,
        "output_type": {"type": "none"}, "cleanup": command_cleanup,
    });
    let matching = {
        let mut python = task("fine", &json!({}));
        python["cleanup"] = command["cleanup"].clone();
        python
    };
    let found = problems(&json!({"tasks": [python, command, empty, matching], "edges": []}));
    let expected = [
        "task `python_task`: a Python task's cleanup is a function",
        "task `command_task`: a command task's cleanup is a command",
        "task `empty_task`: an empty task has nothing to clean up",
    ];
    assert_eq!(found.len(), expected.len(), "{found:?}");
    for text in expected {
        assert!(found.iter().any(|p| p.contains(text)), "{found:?}");
    }
}

fn role_command(id: &str, role: Option<&Json>, output_type: &Json) -> Json {
    let mut task = task(id, &json!({}));
    task["kind"] = json!("command");
    task.as_object_mut().unwrap().remove("arguments");
    task["command"] = json!({"argv": [[{"text": "./x.sh"}]]});
    task["output_type"] = output_type.clone();
    if let Some(role) = role {
        task["resource"] = role.clone();
    }
    task
}

fn command_resource(setup: &Json, cleanup: &Json) -> Vec<String> {
    problems(&json!({
        "tasks": [setup, task("load", &json!({})), cleanup],
        "edges": [edge("make", "load", "requirement"), edge("make", "drop", "requirement")],
        "resources": [{"setup": "make", "cleanup": "drop", "users": ["load"]}],
    }))
}

#[test]
fn a_command_resources_parts_name_their_roles() {
    let info = json!({"type": "dict", "value": {"type": "str"}});
    let result = json!({"type": "process_result"});
    let setup = role_command("make", Some(&json!({"role": "setup"})), &info);
    let cleanup = role_command(
        "drop",
        Some(&json!({"role": "cleanup", "setup": "make"})),
        &result,
    );
    assert_eq!(command_resource(&setup, &cleanup), Vec::<String>::new());
    // A plain command can't be a setup: it would never report a value.
    assert_eq!(
        command_resource(&role_command("make", None, &result), &cleanup),
        vec!["resource `make`: a command setup must report its value (a `CommandResource`)"]
    );
    assert_eq!(
        command_resource(
            &role_command("make", Some(&json!({"role": "setup"})), &result),
            &cleanup
        ),
        vec!["task `make`: a resource's value can't be a command's result"]
    );
    let other = role_command(
        "drop",
        Some(&json!({"role": "cleanup", "setup": "load"})),
        &result,
    );
    assert_eq!(
        command_resource(&setup, &other),
        vec!["task `drop`: the cleanup of `load`, but it isn't that resource's cleanup"]
    );
    let stray = problems(&json!({
        "tasks": [role_command("lone", Some(&json!({"role": "setup"})), &info)],
        "edges": [],
    }));
    assert_eq!(
        stray,
        vec!["task `lone`: a resource setup, but no resource has it as its setup"]
    );
}

fn sensor(mode: &str, every_ms: Option<u64>, max_wait_ms: Option<u64>) -> Json {
    let mut sensor = task("wait", &json!({}));
    sensor["kind"] = json!("sensor");
    sensor["mode"] = json!(mode);
    if let Some(every_ms) = every_ms {
        sensor["every_ms"] = json!(every_ms);
    }
    if let Some(max_wait_ms) = max_wait_ms {
        sensor["max_wait_ms"] = json!(max_wait_ms);
    }
    sensor
}

#[test]
fn a_wait_step_needs_what_its_mode_waits_by() {
    let found = |task: Json| problems(&json!({"tasks": [task], "edges": []})).join("\n");
    assert_eq!(found(sensor("loop", None, None)), "");
    assert_eq!(found(sensor("poke", Some(1000), Some(5000))), "");
    assert!(found(sensor("poke", None, None)).contains("needs `every`"));
    assert!(found(sensor("poke", Some(0), None)).contains("needs `every`"));
    assert!(found(sensor("loop", Some(1000), None)).contains("only a @sensor.poke"));
    assert!(found(sensor("loop", None, Some(0))).contains("`max_wait` must be above zero"));
}

#[test]
fn a_wait_step_has_no_cleanup() {
    let mut task = sensor("loop", None, None);
    task["cleanup"] = json!({"run": "python", "retries": 0, "retry_delay_ms": 0});
    let found = problems(&json!({"tasks": [task], "edges": []})).join("\n");
    assert!(found.contains("a wait step has no cleanup"), "{found}");
}

fn first_of_dag(at_least: Option<u32>, options: &[&str]) -> Json {
    let mut node = task("first", &json!({}));
    node["kind"] = json!("first_of");
    node.as_object_mut().unwrap().remove("arguments");
    if let Some(n) = at_least {
        node["at_least"] = json!(n);
    }
    let edges: Vec<Json> = options.iter().map(|o| edge(o, "first", "data")).collect();
    json!({
        "tasks": [task("a", &json!({})), task("b", &json!({})), node],
        "edges": edges
    })
}

#[rstest::rstest]
#[case::two(None, &["a", "b"], "")]
#[case::both_needed(Some(2), &["a", "b"], "")]
#[case::just_one(None, &["a"], "at least two different")]
#[case::the_same_twice(None, &["a", "a"], "at least two different")]
#[case::zero(Some(0), &["a", "b"], "can't be reached")]
#[case::too_many(Some(3), &["a", "b"], "can't be reached")]
fn what_a_first_of_needs(
    #[case] at_least: Option<u32>,
    #[case] options: &[&str],
    #[case] wrong: &str,
) {
    let found = problems(&first_of_dag(at_least, options)).join("\n");
    if wrong.is_empty() {
        assert_eq!(found, "");
    } else {
        assert!(found.contains(wrong), "{found}");
    }
}

#[test]
fn a_first_of_has_no_cleanup() {
    let mut dag = first_of_dag(None, &["a", "b"]);
    dag["tasks"][2]["cleanup"] = json!({"run": "python", "retries": 0, "retry_delay_ms": 0});
    let found = problems(&dag).join("\n");
    assert!(
        found.contains("first_of has nothing to clean up"),
        "{found}"
    );
}

#[test]
fn nothing_is_ordered_before_a_first_of() {
    let mut dag = first_of_dag(None, &["a", "b"]);
    dag["tasks"]
        .as_array_mut()
        .unwrap()
        .push(task("gate", &json!({})));
    dag["edges"]
        .as_array_mut()
        .unwrap()
        .push(edge("gate", "first", "order"));
    let found = problems(&dag).join("\n");
    assert!(
        found.contains("nothing can be ordered before first_of"),
        "{found}"
    );
}

#[test]
fn a_run_of_lag_stays_within_ten_years_and_a_trigger_starts_no_dag_by_itself_or_before() {
    const OVER: i64 = 3_650 * 24 * 3_600_000 + 1;
    let trigger =
        |run_of: Json| problems(&json!({"trigger": {"kind": "run_of", "run_of": run_of}}));
    assert_eq!(
        trigger(json!({"dag": "orders", "lag_ms": 1000})),
        Vec::<String>::new()
    );
    assert_eq!(
        trigger(json!({"dag": "sync"})),
        ["DAG `sync`: its trigger is a run of itself, which would start it for ever"]
    );
    assert!(trigger(json!({"dag": "orders", "lag_ms": -1}))[0].contains("can't be negative"));
    assert!(trigger(json!({"dag": "orders", "lag_ms": OVER}))[0].contains("at most 10 years"));
    let mut wait = task("wait", &json!({}));
    wait["kind"] = json!("wait_for");
    wait.as_object_mut().unwrap().remove("arguments");
    wait["run_of"] = json!({"dag": "orders", "lag_ms": -OVER});
    let found = problems(&json!({"tasks": [wait], "edges": []}));
    assert_eq!(
        found,
        [format!(
            "task `wait`: RunOf's `lag` is at most 10 years either way, got {} ms",
            -OVER
        )]
    );
}

#[test]
fn a_trigger_waiting_for_runs_is_called_once_per_run_of_another_dag() {
    let trigger = |mode: &str, arguments: Json, run_of: Json, extra: Json| {
        let mut trigger = json!({
            "kind": "event",
            "task": {
                "id": "on_orders", "kind": "sensor", "mode": mode, "arguments": arguments,
                "wait_for": {"run_of": run_of, "param": "run"},
                "settings": {
                    "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                    "queue": "default", "max_output_size": 1_048_576
                },
                "output_type": {"type": "none"}
            }
        });
        for (key, value) in extra.as_object().unwrap() {
            trigger[key] = value.clone();
        }
        problems(&json!({ "trigger": trigger }))
    };
    let orders = json!({"dag": "orders"});
    assert_eq!(
        trigger("loop", json!({}), orders.clone(), json!({"run_retries": 2})),
        Vec::<String>::new()
    );
    let found = trigger(
        "poke",
        json!({"run": {"literal": 1}}),
        json!({"dag": "sync", "lag_ms": -1}),
        json!({"restart_if_idle_ms": 1000}),
    );
    let found = found.join("\n");
    for wanted in [
        "never on a timer",
        "nothing to restart when idle",
        "`run` is given the run it waits for",
        "runs of its own DAG",
        "can't be negative",
    ] {
        assert!(found.contains(wanted), "{wanted}: {found}");
    }
    let mut no_time = json!({
        "kind": "event",
        "task": {
            "id": "on_orders", "kind": "sensor", "mode": "loop", "arguments": {},
            "wait_for": {"run_of": {"dag": "orders"}, "param": "run", "timeout_ms": 0},
            "settings": {
                "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                "queue": "default", "max_output_size": 1_048_576
            },
            "output_type": {"type": "none"}
        }
    });
    assert_eq!(
        problems(&json!({ "trigger": no_time.take() })),
        ["trigger `on_orders`: a call's `timeout` must be above zero"]
    );
    let mut generator = json!({
        "kind": "event",
        "run_retries": 1,
        "task": {
            "id": "found", "kind": "sensor", "mode": "loop", "arguments": {},
            "settings": {
                "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                "queue": "default", "max_output_size": 1_048_576
            },
            "output_type": {"type": "none"}
        }
    });
    assert_eq!(
        problems(&json!({ "trigger": generator.take() })),
        ["trigger `found`: `run_retries` is for a trigger with `wait_for=`"]
    );
}

#[test]
fn a_sensor_waiting_for_a_run_limits_a_call_to_above_zero() {
    let mut wait = sensor("loop", None, None);
    wait["wait_for"] = json!({"run_of": {"dag": "orders"}, "param": "run", "timeout_ms": 0});
    assert_eq!(
        problems(&json!({"tasks": [wait.clone()], "edges": []})),
        ["task `wait`: a call's `timeout` must be above zero"]
    );
    wait["wait_for"]["timeout_ms"] = json!(1000);
    assert_eq!(
        problems(&json!({"tasks": [wait], "edges": []})),
        Vec::<String>::new()
    );
}

#[test]
fn a_batch_is_a_trigger_poke_s() {
    let trigger = |mode: &str, batch: Json, idle: Option<u64>| {
        let mut trigger = json!({
            "kind": "event",
            "task": {
                "id": "files", "kind": "sensor", "mode": mode, "arguments": {},
                "every_ms": 1000, "batch_ms": batch,
                "settings": {
                    "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                    "queue": "default", "max_output_size": 1_048_576
                },
                "output_type": {"type": "none"}
            }
        });
        if mode == "loop" {
            trigger["task"].as_object_mut().unwrap().remove("every_ms");
        }
        if let Some(idle) = idle {
            trigger["restart_if_idle_ms"] = json!(idle);
        }
        problems(&json!({ "trigger": trigger }))
    };
    assert_eq!(
        trigger("poke", json!(60_000), Some(120_000)),
        Vec::<String>::new()
    );
    assert!(trigger("loop", json!(60_000), None)[0].contains("is for an @trigger.poke"));
    assert!(trigger("poke", json!(0), None)[0].contains("more than zero"));
    // A poke is never restarted as idle (Codex's review): any `restart_if_idle` goes.
    assert_eq!(
        trigger("poke", json!(60_000), Some(1_000)),
        Vec::<String>::new()
    );
    let mut wait = sensor("poke", Some(1000), None);
    wait["batch_ms"] = json!(1000);
    assert!(
        problems(&json!({"tasks": [wait], "edges": []}))[0]
            .contains("a wait step ends with one value")
    );
}

#[test]
fn in_flight_is_1_to_100_for_a_trigger_without_wait_for() {
    let trigger = |in_flight: Json| {
        problems(&json!({ "trigger": {
            "kind": "event",
            "task": {
                "id": "found", "kind": "sensor", "mode": "loop", "arguments": {},
                "in_flight": in_flight,
                "settings": {
                    "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                    "queue": "default", "max_output_size": 1_048_576
                },
                "output_type": {"type": "none"}
            }
        }}))
    };
    assert_eq!(trigger(json!(1)), Vec::<String>::new());
    assert_eq!(trigger(json!(100)), Vec::<String>::new());
    assert!(trigger(json!(0))[0].contains("`in_flight` is 1 to 100, got 0"));
    assert!(trigger(json!(101))[0].contains("got 101"));
}

/// `start`, a `TriggerDagOperator` of `orders`, with `fields` over it.
fn starting(fields: &Json) -> Json {
    let mut start = task("start", &json!({}));
    start.as_object_mut().unwrap().remove("arguments");
    start["kind"] = json!("trigger_dag");
    start["dag"] = json!("orders");
    start["output_type"] = json!({"type": "str"});
    for (key, value) in fields.as_object().unwrap() {
        start[key] = value.clone();
    }
    start
}

#[rstest::rstest]
#[case::a_valid_one(json!({"params": {"day": output_of("extract")}}), &[])]
#[case::no_time_to_wait(
    json!({"max_wait_ms": 0}),
    &["task `start`: `max_wait` must be above zero"]
)]
#[case::max_wait_without_waiting(
    json!({"wait": false, "max_wait_ms": 1_000}),
    &["task `start`: `max_wait` is for `wait=True`; with `wait=False` it ends once the run is \
       created"]
)]
#[case::its_own_dag(
    json!({"dag": "sync"}),
    &["task `start`: a TriggerDagOperator can't start a run of its own DAG `sync` (a cycle)"]
)]
#[case::planned_for_not_a_time(
    json!({"planned_for": {"literal": "2026-10-21"}}),
    &["task `start`: `planned_for` is a datetime with an offset or a reference, not \
       \"2026-10-21\""]
)]
#[case::a_template(
    json!({"params": {"day": {"template": [{"text": "day-"}, output_of("extract")]}}}),
    &["task `start`: `params[\"day\"]` can't be a text template: the master starts the run and \
       reads no secret and renders no template; pass the value from an upstream task"]
)]
#[case::a_secret(
    json!({"planned_for": {"ref": {"kind": "secret", "storage": "vault", "path": "a/b"}}}),
    &["task `start`: `planned_for` can't be a secret: the master starts the run and reads no \
       secret and renders no template; pass the value from an upstream task"]
)]
fn a_trigger_dag_is_checked(#[case] fields: Json, #[case] expected: &[&str]) {
    let found = problems(&json!({
        "tasks": [task("extract", &json!({})), starting(&fields)],
        "edges": [edge("extract", "start", "data")]
    }));
    assert_eq!(found, expected);
}

#[rstest::rstest]
#[case::params_over_a_list(
    json!({}),
    json!({"product": [{"name": "params", "value": {"literal": [{"day": 1}, {"day": 2}]}}]}),
    &[]
)]
#[case::planned_for_over_an_output(
    json!({}),
    json!({"product": [{"name": "planned_for", "value": output_of("extract")}]}),
    &[]
)]
#[case::kwargs_of_both(
    json!({}),
    json!({"kwargs": {"literal": [{"params": {}, "planned_for": {"$datetime": "2026-10-01T00:00:00Z"}}]}}),
    &[]
)]
#[case::another_argument(
    json!({}),
    json!({"product": [{"name": "day", "value": {"literal": [1, 2]}}]}),
    &["task `start`: a TriggerDagOperator maps `params` or `planned_for`, not `day` (`.expand()`)"]
)]
#[case::fixed_and_mapped(
    json!({"params": {"day": {"literal": 1}}}),
    json!({"kwargs": {"literal": [{"params": {"day": 2}}]}}),
    &["task `start`: argument `params` is both fixed (`.partial()`) and mapped \
       (`.expand_kwargs()`)"]
)]
#[case::mapped_twice(
    json!({}),
    json!({"product": [{"name": "params", "value": {"literal": []}},
                       {"name": "params", "value": {"literal": []}}]}),
    &["task `start`: argument `params` is mapped twice (`.expand()`)"]
)]
#[case::a_secret(
    json!({}),
    json!({"product": [{"name": "params", "value": {"list": [
        {"ref": {"kind": "secret", "storage": "vault", "path": "a/b"}}]}}]}),
    &["task `start`: what it maps over can't hold a secret: the master starts the runs and reads \
       no secret and renders no template; pass the values from an upstream task"]
)]
fn a_mapped_trigger_dag_maps_params_or_planned_for(
    #[case] fields: Json,
    #[case] expand: Json,
    #[case] expected: &[&str],
) {
    let mut start = starting(&fields);
    start["expand"] = expand;
    let found = problems(&json!({
        "tasks": [task("extract", &json!({})), start],
        "edges": [edge("extract", "start", "data")]
    }));
    assert_eq!(found, expected);
}

#[test]
fn of_the_operators_only_a_trigger_dag_is_mapped() {
    let mut empty = task("nothing", &json!({}));
    empty["kind"] = json!("empty");
    empty.as_object_mut().unwrap().remove("arguments");
    empty["output_type"] = json!({"type": "none"});
    empty["expand"] = json!({"product": [{"name": "over", "value": {"literal": [1, 2]}}]});
    let found = problems(&json!({"tasks": [empty], "edges": []}));
    assert_eq!(
        found,
        [
            "task `nothing`: only a @task function or a TriggerDagOperator can be mapped (`.expand()`)"
        ]
    );
}

/// A root of `sync.py` (whose `start` starts `orders`) and, unless `None`, `orders.py` with
/// `trigger`.
fn chaining_root(trigger: Option<Json>) -> Vec<ParsedFile> {
    let sync = dag_with(&json!({"tasks": [starting(&json!({}))], "edges": []}));
    let mut files = vec![file("sync.py", vec![sync])];
    if let Some(trigger) = trigger {
        let mut orders = dag_with(&json!({"trigger": trigger}));
        orders.id = DagId::new("orders").unwrap();
        orders.location.path = "orders.py".to_owned();
        files.push(file("orders.py", vec![orders]));
    }
    target_problems(files)
}

#[test]
fn a_target_no_file_of_the_root_defines_is_a_warning() {
    let found = chaining_root(None);
    assert_eq!(
        found[0].warnings,
        [
            "DAG `sync`, task `start`: no DAG `orders` in this root; if it is in another, it runs \
          once that root is parsed, else the task fails"
        ]
    );
    assert_eq!(found[0].dags.len(), 1, "still valid");
}

#[rstest::rstest]
#[case::any_dag(json!({"kind": "chained"}), true)]
#[case::named(json!({"kind": "chained", "by": ["sync"]}), true)]
#[case::not_named(json!({"kind": "chained", "by": ["other"]}), false)]
#[case::no_trigger(json!({"kind": "none"}), false)]
#[case::a_schedule(json!({"kind": "once", "at": "2026-11-01T00:00:00Z"}), false)]
fn only_a_chained_target_naming_the_dag_if_any_may_be_started(
    #[case] trigger: Json,
    #[case] allowed: bool,
) {
    let found = chaining_root(Some(trigger));
    assert!(found.iter().all(|f| f.warnings.is_empty()));
    if allowed {
        assert_eq!(found[0].error, None);
    } else {
        let error = found[0].error.as_ref().unwrap();
        assert_eq!(
            error.message,
            "DAG `sync`, task `start`: DAG `orders` isn't started by this DAG: a \
             TriggerDagOperator starts only a DAG with `trigger=Chained()` (or \
             `Chained(by=[...])` naming `sync`)"
        );
        assert_eq!(found[0].dags, [], "the file fails, as the task would");
    }
}

#[rstest::rstest]
#[case::empty(json!([]), "DAG `sync`: `Chained(by=[])` names no DAG to start it; `Chained()` is any DAG")]
#[case::itself(
    json!(["sync"]),
    "DAG `sync`: `Chained(by=...)` names the DAG itself, which can't start its own runs"
)]
fn a_chained_trigger_names_other_dags(#[case] by: Json, #[case] expected: &str) {
    assert_eq!(
        problems(&json!({"trigger": {"kind": "chained", "by": by}})),
        [expected]
    );
}

#[test]
fn a_tasks_memory_budget_is_its_own_processs_at_least_16_mib_and_a_hard_cap_needs_it() {
    let with = |settings: &Json, kind: &Json| {
        let mut one = task("extract", &json!({}));
        for (key, value) in settings.as_object().unwrap() {
            one["settings"][key] = value.clone();
        }
        for (key, value) in kind.as_object().unwrap() {
            one[key] = value.clone();
        }
        problems(&json!({"tasks": [one], "edges": []}))
    };
    assert_eq!(
        with(
            &json!({"memory_bytes": 64 << 20, "hard_memory_limit": true}),
            &json!({})
        ),
        Vec::<String>::new()
    );
    assert_eq!(
        with(&json!({"hard_memory_limit": true}), &json!({})),
        ["task `extract`: hard_memory_limit needs memory_bytes, the cap"]
    );
    assert_eq!(
        with(&json!({"memory_bytes": 1 << 20}), &json!({})),
        ["task `extract`: memory_bytes must be at least 16 MiB, got 1048576"]
    );
    let sensor = with(
        &json!({"memory_bytes": 64 << 20}),
        &json!({"kind": "empty"}),
    );
    assert!(
        sensor[0].contains("only a task running its own process"),
        "{sensor:?}"
    );
}

/// An extension task (decision 510), as the SDK writes it.
fn extension_task(id: &str, name: &str, version: &str, payload: &Json) -> Json {
    let mut task = task(id, &json!({}));
    let object = task.as_object_mut().unwrap();
    object.remove("arguments");
    object.insert("kind".into(), json!("extension"));
    object.insert("name".into(), json!(name));
    object.insert("version".into(), json!(version));
    object.insert("payload".into(), payload.clone());
    task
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
    let offered = BTreeSet::from([("spark".to_owned(), "1.0".to_owned())]);
    let checks = Checks {
        extensions: Some(&offered),
        ..Checks::new(MASTER, LIMIT)
    };
    let files = validate_files("etl", vec![file("sync.py", vec![dag.clone()])], &checks);
    assert_eq!(files[0].dags.len(), 1, "kept: a worker may connect later");
    assert_eq!(files[0].warnings.len(), 1, "{:?}", files[0].warnings);
    assert!(files[0].warnings[0].contains("no connected worker offers extension `spark` 1.1"));
    let offered = BTreeSet::from([("spark".to_owned(), "1.1".to_owned())]);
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

/// agy's second review of M5.5d1 and d3: a Parcel node's literal key is checked at parse as a
/// Parcel's key.
#[test]
fn a_nodes_literal_key_is_checked_at_parse() {
    let mut send = task("send", &json!({}));
    let fields = send.as_object_mut().unwrap();
    fields.remove("arguments");
    fields.insert("kind".to_owned(), json!("parcel"));
    fields.insert(
        "address".to_owned(),
        json!({"to": {"to": {"address": "acme-eu/prod-eu"}, "depot": "orders"}}),
    );
    fields.insert("data".to_owned(), json!({"literal": 1}));
    fields.insert("key".to_owned(), json!({"literal": ""}));
    let found = problems(&json!({"tasks": [send], "edges": []}));
    assert!(
        found
            .iter()
            .any(|p| p.contains("task `send`: its key: an event's key has 1 to")),
        "{found:#?}"
    );
}

/// `path` defining `dag`, its ID and location the file's.
fn placed(path: &str, mut dag: Dag) -> ParsedFile {
    let stem = path.trim_end_matches(".py");
    dag.id = schedr_model::DagId::new(stem).unwrap();
    dag.location.path = path.to_owned();
    file(path, vec![dag])
}
