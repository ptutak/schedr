//! Tests of sensors' and triggers' checks.

use pretty_assertions::assert_eq;

use super::*;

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
