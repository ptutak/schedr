//! Tests of edges' and resources' checks.

use pretty_assertions::assert_eq;

use super::*;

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
