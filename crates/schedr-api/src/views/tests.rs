use pretty_assertions::assert_eq;
use schedr_db::dags::CurrentVersion;
use schedr_model::commands::CommandStatus;
use schedr_model::{
    AttemptId, AttemptStatus, DagId, RunId, RunKind, RunState, TaskId, TaskInstanceState, WorkerId,
};
use serde_json::json;

use super::*;

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

#[test]
fn a_dag_shows_its_current_version_or_its_conflict() {
    let dag: schedr_model::Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "a.py"},
        "description": "Daily sync", "tags": ["team-a"],
        "trigger": {"kind": "every", "interval_ms": 60_000, "catchup": false}, "initial_since": null, "max_active_runs": 1, "tasks": [], "edges": []
    }))
    .unwrap();
    let stored = StoredDag {
        dag_id: DagId::new("sync").unwrap(),
        paused: Some(true),
        removed: false,
        conflict: None,
        current: Some(CurrentVersion {
            version_id: "v".to_owned(),
            parse_id: "p".to_owned(),
            dag,
        }),
    };
    assert_eq!(
        serde_json::to_value(DagView::of(&stored, &HashMap::new())).unwrap(),
        json!({
            "dag_id": "sync", "trigger_state": "paused",
            "location": {"root": "etl", "path": "a.py"}, "conflict": null,
            "trigger": {
                "kind": "every", "interval_ms": 60_000, "catchup": false,
                "start": null, "end": null
            },
            "description": "Daily sync", "tags": ["team-a"], "held": null
        })
    );
    // Its file fails to import in the current code: held, with the error (decision 72).
    let held = Held {
        path: "a.py".to_owned(),
        exception: "ModuleNotFoundError".to_owned(),
        message: "No module named 'pandas'".to_owned(),
        schedr_version: "1.0.0".to_owned(),
    };
    let by_file = HashMap::from([(("etl".to_owned(), "a.py".to_owned()), held)]);
    assert_eq!(
        serde_json::to_value(DagView::of(&stored, &by_file).held).unwrap(),
        json!({
            "path": "a.py", "exception": "ModuleNotFoundError",
            "message": "No module named 'pandas'",
            "reason": "DAG `sync` is held, no runs are created and it can't be triggered: its \
                file `a.py` fails to import with schedr 1.0.0 (ModuleNotFoundError: No module \
                named 'pandas'), so its tasks couldn't run. Every DAG of the file is held until \
                it imports: fix the file, or, if it stopped importing when schedr was upgraded, \
                roll back"
        })
    );
    let conflict = StoredDag {
        current: None,
        conflict: Some(vec![DagLocation {
            root: "etl".to_owned(),
            path: "b.py".to_owned(),
        }]),
        ..stored
    };
    let view = DagView::of(&conflict, &by_file);
    assert_eq!(
        (view.location, view.trigger, view.tags),
        (None, None, vec![])
    );
    assert_eq!(view.conflict.unwrap()[0].path, "b.py");
}

/// agy's review of R1.5.2g: the UI and the CLI read these views from servers of other versions,
/// whose rules for a DAG's or a task's ID may differ; one such ID in a list must not make the
/// whole answer unreadable.
#[test]
fn a_view_with_an_id_this_version_would_refuse_still_reads() {
    let (dag, step) = ("etl@eu", "step:1");
    assert!(DagId::new(dag).is_err() && TaskId::new(step).is_err());
    let run = json!({
        "run_id": "r", "dag_id": dag, "kind": "manual", "state": "success",
        "planned_for": "2026-10-21T08:00:00Z", "since": "2026-10-20T08:00:00Z",
        "triggered_at": "2026-10-21T08:00:01Z", "triggered_by": "anna",
        "started_at": null, "ended_at": null
    });
    assert_eq!(serde_json::from_value::<RunView>(run).unwrap().dag_id, dag);
    let task = json!({
        "task_id": step, "map_index": -1, "state": "success", "outcome": null,
        "try_number": 1, "reason": null, "updated_at": "2026-10-21T08:00:00Z"
    });
    assert_eq!(
        serde_json::from_value::<TaskView>(task).unwrap().task_id,
        step
    );
    let listed = json!({
        "dag_id": dag, "trigger_state": null, "location": null, "conflict": null,
        "trigger": null, "description": null, "tags": [], "held": null
    });
    assert_eq!(
        serde_json::from_value::<DagView>(listed).unwrap().dag_id,
        dag
    );
    let limit = json!({"limit": "max_active", "task_id": step, "value": 1, "running": 0});
    let limit = serde_json::from_value::<LimitView>(limit).unwrap();
    assert_eq!(limit.task_id.as_deref(), Some(step));
}

#[test]
fn runs_tasks_attempts_and_commands_use_model_names() {
    let run = RunRecord {
        id: RunId::new("r".to_owned()),
        dag_id: DagId::new("sync").unwrap(),
        kind: RunKind::Event,
        state: RunState::Queued,
        planned_for: ts("2026-10-21T08:00:00Z"),
        since: ts("2026-10-20T08:00:00Z"),
        triggered_at: ts("2026-10-21T08:00:01Z"),
        triggered_by: "trigger".to_owned(),
        started_at: None,
        ended_at: None,
        late_failure: None,
        parent_run_id: None,
        backfill: None,
    };
    let view = RunView::from(&run);
    assert_eq!(
        (view.kind.as_str(), view.state.as_str()),
        ("event", "queued")
    );
    assert_eq!(
        serde_json::to_value(&view).unwrap()["planned_for"],
        json!("2026-10-21T08:00:00Z")
    );

    let task = TaskView::of(
        &InstanceRecord {
            task_id: TaskId::new("extract").unwrap(),
            map_index: -1,
            reason: None,
            state: TaskInstanceState::UpstreamFailed,
            outcome: None,
            try_number: 0,
            queued_reason: Some("waiting".to_owned()),
            cleanup_result: Some(schedr_model::CleanupResult::WorkerLost),
            updated_at: ts("2026-10-21T08:00:00Z"),
        },
        None,
    );
    assert_eq!(
        (
            task.state.as_str(),
            task.reason.as_deref(),
            task.cleanup.as_deref()
        ),
        ("upstream_failed", Some("waiting"), Some("worker_lost"))
    );

    let attempt = AttemptView::from(&AttemptRecord {
        id: AttemptId::new("a".to_owned()),
        try_number: 2,
        worker_id: Some(WorkerId::new("w1".to_owned())),
        status: Some(AttemptStatus::TimedOut),
        exit_code: None,
        error_kind: None,
        error_summary: Some(r#"{"exception": "Timeout"}"#.to_owned()),
        assigned_at: ts("2026-10-21T08:00:00Z"),
        started_at: None,
        ended_at: None,
        duration_ms: Some(1_500),
        peak_memory_bytes: Some(64 << 20),
        start_method: Some("fork".to_owned()),
        usage: Some(schedr_model::runner::ProcessUsage {
            user_cpu_micros: 1,
            system_cpu_micros: 2,
            peak_rss_bytes: Some(3),
            major_faults: 4,
            voluntary_context_switches: Some(5),
            involuntary_context_switches: Some(6),
        }),
        core_dumped: true,
        cleanup: schedr_db::reads::CleanupRecord::default(),
        chained_run_id: None,
        statuses: Vec::new(),
        links: Vec::new(),
    });
    assert_eq!(
        serde_json::to_value(attempt.usage).unwrap(),
        json!({
            "user_cpu_micros": 1, "system_cpu_micros": 2, "peak_rss_bytes": 3,
            "major_faults": 4, "voluntary_context_switches": 5,
            "involuntary_context_switches": 6
        })
    );
    assert!(attempt.core_dumped);
    assert_eq!(attempt.status.as_deref(), Some("timed_out"));
    assert_eq!(attempt.duration_ms, Some(1_500));
    assert_eq!(attempt.peak_memory_bytes, Some(64 << 20));
    assert_eq!(attempt.start_method.as_deref(), Some("fork"));
    assert_eq!(attempt.error_summary, Some(json!({"exception": "Timeout"})));
    assert_eq!(attempt.cleanup, None, "a task without a cleanup shows none");

    let command = CommandView::from(&CommandRecord {
        id: "c".to_owned(),
        kind: "pause_dag".to_owned(),
        status: CommandStatus::Rejected,
        reason: Some("no DAG `x`".to_owned()),
        result: None,
        requested_by: "anna".to_owned(),
        requested_at: ts("2026-10-21T08:00:00Z"),
        decided_at: None,
    });
    assert_eq!(command.status, "rejected");
}

#[test]
fn an_attempts_cleanup_shows_its_result_and_handles() {
    let cleaned = AttemptView::from(&AttemptRecord {
        cleanup: schedr_db::reads::CleanupRecord {
            result: Some(schedr_model::CleanupResult::Failed),
            tries: Some(3),
            duration_ms: Some(40),
            error_kind: Some("exit".to_owned()),
            error_summary: Some(r#"{"exception": "Boom"}"#.to_owned()),
            moves: 1,
            holder: 1,
            handles: vec![
                r#"{"handle_type": "Job", "value": {"id": 7, "password": "hunter2",
                    "dsn": "postgres://u:pw@db/x"}}"#
                    .to_owned(),
                "{broken".to_owned(),
            ],
        },
        ..sample_attempt()
    });
    assert_eq!(
        serde_json::to_value(cleaned.cleanup).unwrap(),
        json!({"result": "failed", "tries": 3, "duration_ms": 40, "error_kind": "exit",
        "error_summary": {"exception": "Boom"}, "moves": 1,
        "handles": [
            // Masked as task data (the agent masks only the secrets it read).
            {"handle_type": "Job", "value": {"id": 7, "password": "****",
             "dsn": "postgres://u:****@db/x"}},
            // A row that doesn't parse is shown, not left out.
            {"unreadable": "{broken"}
        ]})
    );
}

#[test]
fn an_attempts_statuses_and_links_are_masked_by_pattern() {
    // agy's review of M5.2i5: the agent masks only the secrets the attempt read.
    let view = AttemptView::from(&AttemptRecord {
        statuses: vec![schedr_db::reports::AttemptStatus {
            at: ts("2026-10-21T08:01:00Z"),
            phase: "connecting postgres://u:pw@db/x".to_owned(),
            message: Some("password=hunter2".to_owned()),
            progress: None,
        }],
        links: vec![schedr_db::reports::AttemptLink {
            label: "Job".to_owned(),
            url: "https://u:pw@dash/job".to_owned(),
        }],
        ..sample_attempt()
    });
    let shown = serde_json::to_string(&view).unwrap();
    assert!(!shown.contains("hunter2"), "{shown}");
    assert!(!shown.contains(":pw@"), "{shown}");
    assert!(shown.contains("postgres://u:****@db/x"), "{shown}");
}

#[test]
fn requests_default_and_refuse_unknown_fields() {
    assert_eq!(
        serde_json::from_value::<TriggerRequest>(json!({})).unwrap(),
        TriggerRequest::default()
    );
    assert!(
        !serde_json::from_value::<PauseRequest>(json!({}))
            .unwrap()
            .cancel_runs
    );
    assert!(serde_json::from_value::<PauseRequest>(json!({"cancel": true})).is_err());
}

#[test]
fn limits_are_counted_by_what_they_limit() {
    // Decision 96: the DAG's limit counts all its tasks; `max_active` a task across runs;
    // `max_active_per_run` the task's busiest run.
    let settings = |extra: serde_json::Value| {
        let mut s = json!({
            "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
            "queue": "default", "max_output_size": 1_048_576
        });
        for (k, v) in extra.as_object().unwrap() {
            s[k] = v.clone();
        }
        s
    };
    let dag: schedr_model::Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "a.py"},
        "trigger": {"kind": "none"}, "initial_since": null, "max_active_runs": 2,
        "max_active_tasks": 10,
        "tasks": [
            {"id": "a", "kind": "python", "output_type": {"type": "int"},
             "settings": settings(json!({"max_active": 4, "max_active_per_run": 3}))},
            {"id": "b", "kind": "python", "output_type": {"type": "int"}, "settings": settings(json!({}))}
        ],
        "edges": []
    }))
    .unwrap();
    let id = |t: &str| TaskId::new(t).unwrap();
    let counts = [
        (RunId::new("r1"), id("a"), 1),
        (RunId::new("r2"), id("a"), 3),
        (RunId::new("r2"), id("b"), 2),
    ];
    let shown: Vec<(String, Option<String>, u32, u32)> = LimitView::of(&dag, &counts)
        .into_iter()
        .map(|l| (l.limit, l.task_id, l.value, l.running))
        .collect();
    assert_eq!(
        shown,
        [
            ("max_active_tasks".to_owned(), None, 10, 6),
            ("max_active".to_owned(), Some("a".to_owned()), 4, 4),
            ("max_active_per_run".to_owned(), Some("a".to_owned()), 3, 3),
        ]
    );
}

fn sample_attempt() -> AttemptRecord {
    AttemptRecord {
        id: AttemptId::new("a".to_owned()),
        try_number: 1,
        worker_id: None,
        status: None,
        exit_code: None,
        error_kind: None,
        error_summary: None,
        assigned_at: ts("2026-10-21T08:00:00Z"),
        started_at: None,
        ended_at: None,
        duration_ms: None,
        peak_memory_bytes: None,
        start_method: None,
        usage: None,
        core_dumped: false,
        cleanup: schedr_db::reads::CleanupRecord::default(),
        chained_run_id: None,
        statuses: Vec::new(),
        links: Vec::new(),
    }
}

/// Decision 551: what a DAG takes from other deployments, as its view lists it: each event its
/// trigger or a wait step takes with the senders it takes (one taking no messages left out),
/// each depot it reads and each reply box, with the senders and the key.
#[test]
fn a_dags_view_lists_the_messages_and_parcels_it_takes() {
    let settings = json!({
        "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
        "queue": "default", "max_output_size": 1_048_576
    });
    let wait = |id: &str, event: serde_json::Value| {
        json!({"id": id, "kind": "wait_for_event", "event": event,
               "settings": settings, "output_type": {"type": "any"}})
    };
    let messages: schedr_model::Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "orders", "location": {"root": "etl", "path": "a.py"},
        "trigger": {"kind": "event_named",
                    "event": {"prefix": "orders.", "messages": ["own", {"sender": "acme-eu/*"}]}},
        "tasks": [
            wait("packed", json!({"name": "orders.packed"})),
            wait("local", json!({"name": "orders.local", "messages": []})),
            wait("named", json!({"name": "orders.named", "messages": [{"sender": "anyone"}]})),
            wait("open", json!({"name": "orders.open", "messages": ["anyone"]})),
        ],
        "edges": []
    }))
    .unwrap();
    let shown: Vec<_> = MessagesView::of(&messages)
        .into_iter()
        .map(|m| (m.event, m.prefix, m.task_id, m.from, m.senders))
        .collect();
    let list = |items: &[&str]| items.iter().map(ToString::to_string).collect::<Vec<_>>();
    let row = |event: &str, prefix, step: Option<&str>, from: &[&str], senders: &[&str]| {
        (
            event.to_owned(),
            prefix,
            step.map(ToOwned::to_owned),
            list(from),
            list(senders),
        )
    };
    assert_eq!(
        shown,
        [
            row("orders.", true, None, &["own"], &["acme-eu/*"]),
            row("orders.packed", false, Some("packed"), &["trusted"], &[]),
            // A sender named `anyone` isn't anyone (Codex's review).
            row("orders.named", false, Some("named"), &[], &["anyone"]),
            row("orders.open", false, Some("open"), &["anyone"], &[]),
        ]
    );
    assert_eq!(ParcelsView::of(&messages), []);
    let parcels: schedr_model::Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "intake", "location": {"root": "etl", "path": "b.py"},
        "trigger": {"kind": "parcels", "depot": "orders"},
        "tasks": [
            {"id": "send", "kind": "parcel",
             "address": {"to": {"to": {"contact": "billing"}, "depot": "invoices"}},
             "data": {"literal": 1}, "wait_for": "read",
             "settings": settings, "output_type": {"type": "str"}},
            {"id": "unread", "kind": "parcel",
             "address": {"to": {"to": {"contact": "billing"}, "depot": "invoices"}},
             "data": {"literal": 1},
             "settings": settings, "output_type": {"type": "str"}},
        ],
        "edges": [],
        "depots": [{
            "name": "orders", "declared": {"file": "depots.py", "line": 3},
            "reader": {"senders": ["acme-us/*", "acme-eu/shop"], "key": {"literal": "token=s3cr3t"}}
        }],
        "replies": [{"parcel": "send", "reader": {"key": {"literal": "password=hunter2"}}}]
    }))
    .unwrap();
    assert_eq!(
        ParcelsView::of(&parcels),
        [
            // A secret in a key is masked, as the Parcels' own views do (Codex's review).
            ParcelsView {
                depot: Some("orders".to_owned()),
                replies_to: None,
                read: true,
                senders: vec!["acme-us/*".to_owned(), "acme-eu/shop".to_owned()],
                key: Some("token=****".to_owned()),
            },
            ParcelsView {
                depot: None,
                replies_to: Some("send".to_owned()),
                read: true,
                senders: Vec::new(),
                key: Some("password=****".to_owned()),
            },
            // Its replies are stored all the same, with no reader of them (Codex's review).
            ParcelsView {
                depot: None,
                replies_to: Some("unread".to_owned()),
                read: false,
                senders: Vec::new(),
                key: None,
            },
        ]
    );
    assert_eq!(MessagesView::of(&parcels), []);
}
