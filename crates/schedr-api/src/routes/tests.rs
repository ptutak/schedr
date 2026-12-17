use schedr_model::{
    AttemptId, RunId, RunKind, RunState, TaskInstanceState, TriggerInstanceId, WorkId, WorkerId,
};
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request};
use http_body_util::BodyExt;
use jiff::Timestamp;
use pretty_assertions::assert_eq;
use schedr_db::Database;
use schedr_db::dags::{DagChange, NewParse};
use schedr_db::runs::NewRun;
use schedr_db::triggers::TriggerEnd;
use serde_json::{Value as Json, json};
use tower::ServiceExt;

use super::*;
use crate::router;

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

const NOW: &str = "2026-10-21T08:00:00Z";

fn fixed_now() -> Timestamp {
    ts(NOW)
}

/// A database with DAG `sync` and one running run of it, and the API over it.
async fn api() -> (axum::Router, Database, String) {
    let extract = json!({
        "id": "extract", "kind": "python",
        "settings": {
            "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
            "queue": "default", "max_output_size": 1_048_576
        },
        "output_type": {"type": "none"}
    });
    api_with(extract, &[("extract", -1, TaskInstanceState::Queued)]).await
}

/// [`api`] with a task mapped over `[1, 2]`, `fetch`, expanded: its whole row running, its
/// instances 0 and 1 queued.
async fn mapped_api() -> (axum::Router, Database, String) {
    let fetch = json!({
        "id": "fetch", "kind": "python",
        "settings": {
            "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
            "queue": "default", "max_output_size": 1_048_576
        },
        "output_type": {"type": "int"},
        "expand": {"product": [{"name": "n", "value": {"literal": [1, 2]}}]}
    });
    let instances = [
        ("fetch", -1, TaskInstanceState::Running),
        ("fetch", 0, TaskInstanceState::Queued),
        ("fetch", 1, TaskInstanceState::Queued),
    ];
    api_with(fetch, &instances).await
}

/// The API over DAG `sync` with the one `task` and a running run of it with `instances`.
async fn api_with(
    task: Json,
    instances: &[(&str, i32, TaskInstanceState)],
) -> (axum::Router, Database, String) {
    api_over(None, task, instances).await
}

/// [`api_with`], the DAG declaring `params`.
async fn api_over(
    params: Option<Json>,
    task: Json,
    instances: &[(&str, i32, TaskInstanceState)],
) -> (axum::Router, Database, String) {
    api_of(params, &[task], &json!([]), instances).await
}

/// The API over DAG `sync` with `tasks`, `resources` and `params`, and a running run of it
/// with `instances`.
async fn api_of(
    params: Option<Json>,
    tasks: &[Json],
    resources: &Json,
    instances: &[(&str, i32, TaskInstanceState)],
) -> (axum::Router, Database, String) {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "h1",
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w1"),
            parsed_at: ts(NOW),
            files: &[],
        })
        .await
        .unwrap();
    let dag: schedr_model::Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "a.py"},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": 1,
        "tasks": tasks,
        "edges": [],
        "resources": resources,
        "params": params,
    }))
    .unwrap();
    let change = DagChange::Define {
        dag: Box::new(dag),
        parse_id,
        pause: false,
    };
    db.apply_dag_changes(&[change], ts(NOW)).await.unwrap();
    let version = db.active_dags().await.unwrap()[0].version_id.clone();
    let dag_id = DagId::new("sync").unwrap();
    let run_id = db
        .insert_run(&NewRun {
            params: &schedr_db::runs::NO_PARAMS,
            event: None,
            dag_id: &dag_id,
            dag_version_id: &version,
            kind: RunKind::Manual,
            state: RunState::Running,
            planned_for: ts("2026-10-15T03:00:00Z"),
            since: ts("2026-10-14T03:00:00Z"),
            triggered_at: ts(NOW),
            triggered_by: "anna",
            parent_run_id: None,
            backfill_id: None,
        })
        .await
        .unwrap()
        .unwrap();
    let instances: Vec<_> = instances
        .iter()
        .map(|(task, index, state)| (TaskId::new(*task).unwrap(), *index, *state))
        .collect();
    db.create_instances(&run_id, &instances, ts(NOW))
        .await
        .unwrap();
    let mut state = ApiState::new(db.clone(), Some("x-forwarded-user".to_owned()));
    state.clock = fixed_now;
    (router(state), db, String::from(run_id))
}

async fn send(app: &axum::Router, method: Method, uri: &str, body: &str) -> (StatusCode, Json) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("x-forwarded-user", "anna")
        .header("content-type", "application/json")
        .body(Body::from(body.to_owned()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap_or(Json::Null))
}

async fn get(app: &axum::Router, uri: &str) -> (StatusCode, Json) {
    send(app, Method::GET, uri, "").await
}

#[tokio::test]
async fn dags_are_listed_and_read() {
    let (app, _db, _run) = api().await;
    let (status, body) = get(&app, "/api/v1/dags").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["dags"][0]["dag_id"], "sync");
    assert_eq!(
        body["dags"][0]["trigger_state"],
        Json::Null,
        "no trigger, no switch (decision 459)"
    );
    let (status, body) = get(&app, "/api/v1/dags/sync").await;
    assert_eq!(
        (status, &body["location"]["path"]),
        (StatusCode::OK, &json!("a.py"))
    );
    assert_eq!(
        get(&app, "/api/v1/dags/ghost").await,
        (StatusCode::NOT_FOUND, json!({"error": "no DAG `ghost`"}))
    );
    let (status, body) = get(&app, "/api/v1/dags/bad%20id").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["error"].as_str().unwrap().contains("bad id"), "{body}");

    // Every DAG unless a page is asked for (M5.2j): then what follows is said.
    assert_eq!(get(&app, "/api/v1/dags").await.1.get("more"), None);
    let (status, page) = get(&app, "/api/v1/dags?limit=1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page["dags"][0]["dag_id"], "sync");
    assert_eq!(
        (&page["more"], &page["pages_ahead"]),
        (&json!(false), &json!(0))
    );
    assert_eq!(get(&app, "/api/v1/dags?page=2").await.1["dags"], json!([]));
    for bad in ["page=0", "limit=x", "ghost=1"] {
        let (status, _) = get(&app, &format!("/api/v1/dags?{bad}")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
    }
}

/// What follows a page, from the rows looked at past it: two pages and one more at most.
#[test]
fn what_follows_a_page_is_counted_to_two_pages_and_a_row() {
    use crate::views::Ahead;
    let said = |following, limit| {
        let a = Ahead::of(following, limit);
        (a.more, a.pages_ahead, a.more_past)
    };
    assert_eq!(Ahead::looked_at(50), 101);
    assert_eq!(said(0, 50), (false, 0, false));
    assert_eq!(said(1, 50), (true, 1, false));
    assert_eq!(said(50, 50), (true, 1, false));
    assert_eq!(said(51, 50), (true, 2, false));
    assert_eq!(said(100, 50), (true, 2, false));
    assert_eq!(said(101, 50), (true, 2, true), "past two pages: `...`");
}

#[tokio::test]
async fn actions_become_pending_commands_by_the_user() {
    let (app, db, run_id) = api().await;
    let (status, body) = send(&app, Method::POST, "/api/v1/dags/sync/pause", "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(
        (&body["kind"], &body["status"]),
        (&json!("pause_dag"), &json!("pending"))
    );
    assert_eq!(body["requested_by"], "anna");
    assert_eq!(body["requested_at"], NOW);
    let id = body["command_id"].as_str().unwrap().to_owned();
    let (status, read) = get(&app, &format!("/api/v1/commands/{id}")).await;
    assert_eq!((status, read), (StatusCode::OK, body));

    let pause_cancel = r#"{"cancel_runs": true}"#;
    send(&app, Method::POST, "/api/v1/dags/sync/pause", pause_cancel).await;
    send(&app, Method::POST, "/api/v1/dags/sync/unpause", "").await;
    let at = r#"{"planned_for": "2026-10-15T03:00:00Z"}"#;
    send(&app, Method::POST, "/api/v1/dags/sync/runs", at).await;
    send(&app, Method::POST, "/api/v1/dags/sync/runs", "").await;
    send(
        &app,
        Method::POST,
        &format!("/api/v1/runs/{run_id}/cancel"),
        "",
    )
    .await;
    for action in ["drain", "resume"] {
        let (status, body) = send(
            &app,
            Method::POST,
            &format!("/api/v1/workers/w1/{action}"),
            "",
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(body["kind"], format!("{action}_worker"));
    }
    for action in ["cancel", "retry"] {
        let path = format!("/api/v1/runs/{run_id}/tasks/extract/{action}");
        let (status, body) = send(&app, Method::POST, &path, "").await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(body["kind"], format!("{action}_task"));
    }
    let commands: Vec<_> = db
        .pending_commands(100)
        .await
        .unwrap()
        .into_iter()
        .map(|c| c.command.unwrap())
        .collect();
    let sync = DagId::new("sync").unwrap();
    assert_eq!(
        commands,
        [
            Command::PauseDag {
                dag_id: sync.clone(),
                cancel_runs: false
            },
            Command::PauseDag {
                dag_id: sync.clone(),
                cancel_runs: true
            },
            Command::UnpauseDag {
                dag_id: sync.clone()
            },
            Command::TriggerRun {
                event: None,
                params: None,
                dag_id: sync.clone(),
                planned_for: Some(ts("2026-10-15T03:00:00Z"))
            },
            Command::TriggerRun {
                event: None,
                params: None,
                dag_id: sync,
                planned_for: None
            },
            Command::CancelRun {
                run_id: RunId::new(run_id.clone())
            },
            Command::DrainWorker {
                worker_id: WorkerId::new("w1".to_owned())
            },
            Command::ResumeWorker {
                worker_id: WorkerId::new("w1".to_owned())
            },
            Command::CancelTask {
                run_id: RunId::new(run_id.clone()),
                task_id: TaskId::new("extract").unwrap(),
                map_index: None,
            },
            Command::RetryTask {
                run_id: RunId::new(run_id),
                task_id: TaskId::new("extract").unwrap(),
                map_index: None,
            },
        ]
    );
}

#[tokio::test]
async fn bad_bodies_and_ids_are_rejected_before_any_command() {
    let (app, db, run) = api().await;
    let (status, body) = send(&app, Method::POST, "/api/v1/dags/sync/runs", "{not json").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .starts_with("invalid body: "),
        "{body}"
    );
    let (status, _) = send(&app, Method::POST, "/api/v1/dags/sync/pause", r#"{"x": 1}"#).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        send(&app, Method::POST, "/api/v1/runs/nope/cancel", "").await,
        (
            StatusCode::BAD_REQUEST,
            json!({"error": "`nope` isn't a run ID"})
        )
    );
    for action in ["cancel", "retry"] {
        let (status, _) = send(
            &app,
            Method::POST,
            &format!("/api/v1/runs/nope/tasks/load/{action}"),
            "",
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, _) = send(
            &app,
            Method::POST,
            &format!("/api/v1/runs/{run}/tasks/bad%20id/{action}"),
            "",
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    assert_eq!(
        get(&app, "/api/v1/commands/nope").await,
        (
            StatusCode::BAD_REQUEST,
            json!({"error": "`nope` isn't a command ID"})
        )
    );
    assert_eq!(db.pending_commands(100).await.unwrap(), []);
}

#[tokio::test]
async fn a_backfill_is_asked_for_read_listed_and_cancelled() {
    let (app, db, _) = api().await;
    let ask = r#"{"from": "2026-10-01T00:00:00Z", "to": "2026-10-05T00:00:00Z", "all": true,
                  "params": {"region": "us"}, "dry_run": true}"#;
    let (status, body) = send(&app, Method::POST, "/api/v1/dags/sync/backfills", ask).await;
    assert_eq!(
        (status, &body["kind"]),
        (StatusCode::ACCEPTED, &json!("backfill"))
    );
    let id = "01a1c0a0-0000-7000-8000-000000000001";
    let (status, body) = send(
        &app,
        Method::POST,
        &format!("/api/v1/backfills/{}/cancel", id.to_ascii_uppercase()),
        "",
    )
    .await;
    assert_eq!(
        (status, &body["kind"]),
        (StatusCode::ACCEPTED, &json!("cancel_backfill"))
    );
    let commands: Vec<_> = db
        .pending_commands(10)
        .await
        .unwrap()
        .into_iter()
        .map(|c| c.command.unwrap())
        .collect();
    assert_eq!(
        commands,
        [
            Command::Backfill(schedr_model::commands::BackfillRequest {
                dag_id: DagId::new("sync").unwrap(),
                from: ts("2026-10-01T00:00:00Z"),
                to: Some(ts("2026-10-05T00:00:00Z")),
                all: true,
                params: json!({"region": "us"}).as_object().cloned(),
                dry_run: true,
            }),
            Command::CancelBackfill {
                backfill_id: id.to_owned()
            },
        ]
    );

    let dag_id = DagId::new("sync").unwrap();
    db.insert_backfill(&schedr_db::backfills::NewBackfill {
        id,
        dag_id: &dag_id,
        range_from: ts("2026-10-01T00:00:00Z"),
        range_to: ts("2026-10-05T00:00:00Z"),
        all_fire_times: false,
        requested_by: "anna",
        created_at: ts(NOW),
        fire_times: 4,
        created_runs: 1,
    })
    .await
    .unwrap();
    let version = db.active_dags().await.unwrap()[0].version_id.clone();
    let run_id = db
        .insert_run(&NewRun {
            params: &schedr_db::runs::NO_PARAMS,
            event: None,
            dag_id: &dag_id,
            dag_version_id: &version,
            kind: RunKind::Backfill,
            state: RunState::Queued,
            planned_for: ts("2026-10-02T03:00:00Z"),
            since: ts("2026-10-01T03:00:00Z"),
            triggered_at: ts(NOW),
            triggered_by: "anna",
            parent_run_id: None,
            backfill_id: Some(id),
        })
        .await
        .unwrap()
        .unwrap();
    let view = json!({
        "backfill_id": id, "dag_id": "sync", "from": "2026-10-01T00:00:00Z",
        "to": "2026-10-05T00:00:00Z", "all": false, "requested_by": "anna", "created_at": NOW,
        "fire_times": 4, "created_runs": 1,
        "runs": {"queued": 1, "running": 0, "success": 0, "failed": 0, "cancelled": 0},
        "unfinished": true
    });
    assert_eq!(
        get(&app, &format!("/api/v1/backfills/{id}")).await,
        (StatusCode::OK, view.clone())
    );
    assert_eq!(
        get(&app, "/api/v1/dags/sync/backfills").await,
        (StatusCode::OK, json!({"backfills": [view]}))
    );
    let (_, run) = get(&app, &format!("/api/v1/runs/{run_id}")).await;
    assert_eq!(
        run["run"]["backfill"],
        json!({"backfill_id": id, "index": 1, "total": 1})
    );
}

#[tokio::test]
async fn backfill_requests_that_dont_read_are_rejected_before_any_command() {
    let (app, db, _) = api().await;
    let post = |body: &'static str| {
        let app = app.clone();
        async move { send(&app, Method::POST, "/api/v1/dags/sync/backfills", body).await }
    };
    for body in [
        "",
        r#"{"to": "2026-10-05T00:00:00Z"}"#,
        r#"{"from": "2026-10-01T00:00:00Z", "max": 3}"#,
        r#"{"from": "yesterday"}"#,
    ] {
        let (status, error) = post(body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(
            error["error"]
                .as_str()
                .unwrap()
                .starts_with("invalid body: "),
            "{error}"
        );
    }
    assert_eq!(
        post(r#"{"from": "2026-10-01T00:00:00Z", "params": {"a": "x\u0000"}}"#).await,
        (
            StatusCode::BAD_REQUEST,
            json!({"error": "params: text containing NUL (\\u0000) can't be stored"})
        )
    );
    assert_eq!(
        send(&app, Method::POST, "/api/v1/backfills/nope/cancel", "").await,
        (
            StatusCode::BAD_REQUEST,
            json!({"error": "`nope` isn't a backfill ID"})
        )
    );
    assert_eq!(db.pending_commands(10).await.unwrap(), []);
    let ghost = "01a1c0a0-0000-7000-8000-00000000ffff";
    assert_eq!(
        get(&app, &format!("/api/v1/backfills/{ghost}")).await,
        (
            StatusCode::NOT_FOUND,
            json!({"error": format!("no backfill `{ghost}`")})
        )
    );
    assert_eq!(
        get(&app, "/api/v1/dags/ghost/backfills").await,
        (StatusCode::NOT_FOUND, json!({"error": "no DAG `ghost`"}))
    );
}

#[tokio::test]
async fn runs_are_listed_and_read_with_their_tasks_and_attempts() {
    let (app, db, run_id) = api().await;
    let (status, body) = get(&app, "/api/v1/dags/sync/runs").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["runs"][0]["run_id"], json!(run_id));
    assert_eq!(body["runs"][0]["kind"], "manual");
    let (_, on_day) = get(
        &app,
        "/api/v1/dags/sync/runs?for=2026-10-15T03:00:00Z&limit=5",
    )
    .await;
    assert_eq!(on_day["runs"].as_array().unwrap().len(), 1);
    let (_, other_day) = get(&app, "/api/v1/dags/sync/runs?for=2026-10-16T03:00:00Z").await;
    assert_eq!(other_day["runs"], json!([]));
    let (status, _) = get(&app, "/api/v1/dags/sync/runs?for=tomorrow").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = get(&app, "/api/v1/dags/ghost/runs").await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, detail) = get(&app, &format!("/api/v1/runs/{run_id}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(detail["run"]["state"], "running");
    assert_eq!(detail["tasks"][0]["task_id"], "extract");
    assert_eq!(detail["tasks"][0]["state"], "queued");
    assert_eq!(detail["code_hashes"], json!([]));

    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    db.assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
    let (status, attempts) = get(
        &app,
        &format!("/api/v1/runs/{run_id}/tasks/extract/attempts"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(attempts["attempts"][0]["worker_id"], "w1");
    assert_eq!(attempts["attempts"][0]["status"], Json::Null);
    let (status, _) = get(
        &app,
        &format!("/api/v1/runs/{run_id}/tasks/bad%20id/attempts"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let missing = "0190a3e5-0000-7000-8000-000000000000";
    assert_eq!(
        get(&app, &format!("/api/v1/runs/{missing}")).await,
        (
            StatusCode::NOT_FOUND,
            json!({"error": format!("no run `{missing}`")})
        )
    );
    assert_eq!(
        get(&app, &format!("/api/v1/commands/{missing}")).await,
        (
            StatusCode::NOT_FOUND,
            json!({"error": format!("no command `{missing}`")})
        )
    );
}

#[tokio::test]
async fn a_runs_resources_are_shown_with_their_state() {
    let task = |id: &str| {
        json!({
            "id": id, "kind": "empty",
            "settings": serde_json::to_value(schedr_model::TaskSettings::default()).unwrap(),
            "output_type": {"type": "none"}
        })
    };
    let tasks = ["db", "db.cleanup", "load", "tmp", "tmp.cleanup"].map(task);
    let resources = json!([
        {"setup": "db", "cleanup": "db.cleanup", "users": ["load"]},
        {"setup": "tmp", "cleanup": "tmp.cleanup", "users": [], "blocking": false}
    ]);
    let instances = [
        ("db", -1, TaskInstanceState::Success),
        ("db.cleanup", -1, TaskInstanceState::Scheduled),
        ("load", -1, TaskInstanceState::Running),
        ("tmp", -1, TaskInstanceState::Success),
        ("tmp.cleanup", -1, TaskInstanceState::Failed),
    ];
    let (app, _db, run_id) = api_of(None, &tasks, &resources, &instances).await;
    let (status, detail) = get(&app, &format!("/api/v1/runs/{run_id}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        detail["resources"],
        json!([
            {"setup": "db", "cleanup": "db.cleanup", "users": ["load"], "blocking": true,
             "state": "waiting_for_users"},
            {"setup": "tmp", "cleanup": "tmp.cleanup", "users": [], "blocking": false,
             "state": "cleanup_failed"}
        ])
    );
}

#[tokio::test]
async fn all_runs_are_listed_filtered_and_paged() {
    let (app, _db, run_id) = api().await;
    let (status, body) = get(&app, "/api/v1/runs").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["runs"][0]["run_id"], json!(run_id));
    assert_eq!(body["runs"][0]["dag_id"], "sync");
    let runs =
        async |query: &str| get(&app, &format!("/api/v1/runs?{query}")).await.1["runs"].clone();
    let filtered = runs("dag=sync&state=running&limit=1").await;
    assert_eq!(filtered[0]["run_id"], json!(run_id));
    assert_eq!(runs("dag=ghost").await, json!([]));
    // A part of the DAG's ID, any case; empty is no filter (the user, 2026-11-16).
    assert_eq!(runs("dag_contains=YN").await[0]["run_id"], json!(run_id));
    assert_eq!(runs("dag_contains=ghost").await, json!([]));
    assert_eq!(runs("dag_contains=").await[0]["run_id"], json!(run_id));
    assert_eq!(runs("dag_contains=bad%20id%25").await, json!([]));
    assert_eq!(runs("state=failed").await, json!([]));
    // Triggered at NOW: not before it.
    assert_eq!(runs(&format!("before={NOW}")).await, json!([]));
    let later = runs("before=2026-10-21T08:00:01Z").await;
    assert_eq!(later[0]["run_id"], json!(run_id));
    let page = runs(&format!("before=2026-10-21T08:00:00Z&before_run={run_id}")).await;
    assert_eq!(page, json!([]));
    let upper = run_id.to_ascii_uppercase();
    let page = runs(&format!("before=2026-10-21T08:00:01Z&before_run={upper}")).await;
    assert_eq!(page[0]["run_id"], json!(run_id));
    for bad in [
        "before_run=0190a3e5-0000-7000-8000-000000000000",
        "before=2026-10-21T08:00:00Z&before_run=0190a3e50-000-7000-8000-000000000000",
        "before=2026-10-21T08:00:00Z&before_run=r1",
        "state=done",
        "before=soon",
        "dag=bad%20id",
        "limit=-1",
        "page=0",
        "page=x",
        "order=sideways",
        "after=2026-10-21T08:00:00Z",
        "order=asc&after_run=0190a3e5-0000-7000-8000-000000000000",
        "order=asc&before=2026-10-21T08:00:00Z",
        "order=asc&after=0000-06-01T00:00:00Z",
        "before=-0001-01-01T00:00:00Z",
    ] {
        let (status, _) = get(&app, &format!("/api/v1/runs?{bad}")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
    }
    // Numbered pages (M5.2j): what follows said, never counted whole.
    let (_, first) = get(&app, "/api/v1/runs?limit=1").await;
    assert_eq!(
        (&first["more"], &first["pages_ahead"], &first["more_past"]),
        (&json!(false), &json!(0), &json!(false))
    );
    assert_eq!(
        runs("page=2&limit=1").await,
        json!([]),
        "past the last: empty"
    );
    // Oldest first, after a cursor (DN39).
    assert_eq!(runs("order=asc").await[0]["run_id"], json!(run_id));
    assert_eq!(runs(&format!("order=asc&after={NOW}")).await, json!([]));
    assert_eq!(
        runs("order=asc&after=0001-01-01T00:00:00Z").await[0]["run_id"],
        json!(run_id)
    );
    let before_it = runs("order=asc&after=2026-10-21T07:59:59Z").await;
    assert_eq!(before_it[0]["run_id"], json!(run_id));
}

#[tokio::test]
async fn a_runs_graph_output_and_commands_are_read() {
    let (app, db, run_id) = api().await;
    let (status, graph) = get(&app, &format!("/api/v1/runs/{run_id}/dag")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(graph["id"], "sync");
    assert_eq!(graph["tasks"][0]["id"], "extract");

    let output = format!("/api/v1/runs/{run_id}/tasks/extract/output");
    assert_eq!(
        get(&app, &output).await,
        (
            StatusCode::NOT_FOUND,
            json!({"error": format!("no output of `extract` in run `{run_id}`")})
        )
    );
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    db.store_output(&ready[0].instance_id, "SUCCESS", &json!([1, 2]))
        .await
        .unwrap();
    assert_eq!(
        get(&app, &output).await,
        (
            StatusCode::OK,
            json!({"outcome": "SUCCESS", "value": [1, 2]})
        )
    );
    let (status, _) = get(
        &app,
        &format!("/api/v1/runs/{run_id}/tasks/bad%20id/output"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let commands = format!("/api/v1/runs/{run_id}/commands");
    assert_eq!(
        get(&app, &commands).await,
        (StatusCode::OK, json!({"commands": []}))
    );
    let (status, cancel) = send(
        &app,
        Method::POST,
        &format!("/api/v1/runs/{run_id}/cancel"),
        "",
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let (_, listed) = get(&app, &commands).await;
    assert_eq!(listed["commands"], json!([cancel]));

    // Upper case is the same run (Postgres compares UUIDs; SQLite the text, so the API
    // lowercases them), and its commands are found by the ID they were written with.
    let upper = run_id.to_ascii_uppercase();
    let (status, by_upper) = get(&app, &format!("/api/v1/runs/{upper}/commands")).await;
    assert_eq!((status, by_upper), (StatusCode::OK, listed));
    let (status, run) = get(&app, &format!("/api/v1/runs/{upper}")).await;
    assert_eq!(
        (status, &run["run"]["run_id"]),
        (StatusCode::OK, &json!(run_id))
    );
    // Hex digits and dashes in the wrong places: refused, never sent to the database.
    let misplaced = "0190a3e50-000-7000-8000-000000000000";
    for path in ["", "/dag", "/commands", "/tasks/extract/output", "/cancel"] {
        let method = if path == "/cancel" {
            Method::POST
        } else {
            Method::GET
        };
        let (status, _) = send(&app, method, &format!("/api/v1/runs/{misplaced}{path}"), "").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
    }
    let missing = "0190a3e5-0000-7000-8000-000000000000";
    for path in ["dag", "commands", "tasks/extract/output"] {
        let (status, body) = get(&app, &format!("/api/v1/runs/{missing}/{path}")).await;
        assert_eq!(
            (status, body),
            (
                StatusCode::NOT_FOUND,
                json!({"error": format!("no run `{missing}`")})
            ),
            "{path}"
        );
        let (status, _) = get(&app, &format!("/api/v1/runs/not-a-run/{path}")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
    }
}

#[tokio::test]
async fn a_database_failure_is_a_server_error() {
    let (app, db, _run) = api().await;
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("expected SQLite")
    };
    pool.close().await;
    assert_eq!(
        get(&app, "/api/v1/dags").await,
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({"error": "the database failed; see the webserver's log"})
        )
    );
}

#[tokio::test]
async fn workers_are_listed_with_their_state_and_running_attempts() {
    let (app, db, _) = api().await;
    let queues = vec!["large".to_owned()];
    db.register_worker(
        &schedr_db::workers::WorkerRegistration {
            id: &WorkerId::new("w1"),
            incarnation: "0190a0a0-0000-7000-8000-000000000001",
            protocol_version: "1.0",
            schedr_version: "1.0.0",
            queues: &queues,
            slots: 4,
            watcher_slots: 0,
            log_endpoint: "",
        },
        ts("2026-10-22T08:00:00Z"),
    )
    .await
    .unwrap();
    db.set_worker_state(
        &WorkerId::new("w1"),
        schedr_model::WorkerState::Lost,
        ts("2026-10-22T08:02:00Z"),
    )
    .await
    .unwrap();
    let (status, body) = get(&app, "/api/v1/workers").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["workers"][0],
        json!({
            "watcher_slots": 0, "watcher_hosts": [],
            "worker_id": "w1", "state": "lost",
            "incarnation_id": "0190a0a0-0000-7000-8000-000000000001",
            "queues": ["large"], "slots": 4, "running": 0, "running_wait_steps": 0,
            "schedr_version": "1.0.0",
            "protocol_version": "1.0", "log_endpoint": "",
            "registered_at": "2026-10-22T08:00:00Z",
            "last_heartbeat_at": "2026-10-22T08:00:00Z",
            "offline_at": "2026-10-22T08:02:00Z", "drained": false, "warnings": []
        })
    );
}

/// The deployment's workers: w1 active (with its node and a warning), w2 lost, w3 offline
/// (with an old warning). Returns w1's configuration.
async fn deployment_workers(db: &schedr_db::Database) -> serde_json::Value {
    let queues = ["default".to_owned(), "large".to_owned()];
    for id in ["w1", "w2", "w3"] {
        db.register_worker(
            &schedr_db::workers::WorkerRegistration {
                id: &WorkerId::new(id),
                incarnation: "0190a0a0-0000-7000-8000-000000000001",
                protocol_version: "1.0",
                schedr_version: "1.0.0",
                queues: &queues,
                slots: 2,
                watcher_slots: 0,
                log_endpoint: "",
            },
            ts(NOW),
        )
        .await
        .unwrap();
    }
    let worker = json!({"worker": {"slots": 2}});
    db.set_worker_node(
        &WorkerId::new("w1"),
        Some("m-b"),
        Some("p-2"),
        Some(&worker),
    )
    .await
    .unwrap();
    // What it uses, as its heartbeat said (decision 463).
    db.set_worker_usage(
        &WorkerId::new("w1"),
        &schedr_model::usage::WorkerUsage {
            process: schedr_model::usage::NodeUsage {
                resident_bytes: 50,
                cpu_seconds: 1.0,
                container_bytes: Some(900),
                container_limit_bytes: None,
            },
            fork_servers_bytes: 100,
            watcher_hosts_bytes: 200,
            tasks_bytes: 300,
            largest_tasks: vec![schedr_model::usage::TaskMemory {
                attempt_id: "a1".to_owned(),
                dag_id: "sync".to_owned(),
                run_id: "r1".to_owned(),
                task_id: "load".to_owned(),
                map_index: None,
                bytes: 300,
            }],
            services_bytes: 0,
        },
        ts(NOW),
    )
    .await
    .unwrap();
    db.set_worker_warnings(
        &WorkerId::new("w1"),
        &[schedr_db::workers::WorkerWarning {
            kind: "fork_server_disabled".to_owned(),
            interpreter: String::new(),
            message: "tasks start slower".to_owned(),
        }],
    )
    .await
    .unwrap();
    db.set_worker_state(
        &WorkerId::new("w2"),
        schedr_model::WorkerState::Lost,
        ts(NOW),
    )
    .await
    .unwrap();
    // Offline: deregistered on purpose, kept for good; its old warning colours it no more
    // (decision 130).
    db.set_worker_warnings(
        &WorkerId::new("w3"),
        &[schedr_db::workers::WorkerWarning {
            kind: "fork_server_disabled".to_owned(),
            interpreter: String::new(),
            message: "tasks start slower".to_owned(),
        }],
    )
    .await
    .unwrap();
    db.set_worker_state(
        &WorkerId::new("w3"),
        schedr_model::WorkerState::Offline,
        ts(NOW),
    )
    .await
    .unwrap();
    worker
}

#[tokio::test]
async fn the_deployment_shows_its_nodes_with_their_configurations() {
    let (_, db, _) = api().await;
    let config = json!({"database": {"url": "postgres://schedr:****@db/s"}});
    let late = [schedr_db::nodes::NodeProblem {
        error: false,
        message: "its lease isn't renewed in time (postgres://u:hunter2@db/s)".to_owned(),
    }];
    for (id, heard) in [
        ("m-a", "2026-10-21T07:59:55Z"),
        ("m-b", "2026-10-21T07:59:55Z"),
        ("m-gone", "2026-10-21T07:59:00Z"),
    ] {
        db.heartbeat_master(
            &schedr_db::nodes::MasterNode {
                master_id: id,
                process_id: "p-1",
                host: "node-a",
                schedr_version: "1.0.0",
                config: &config,
                started_at: ts("2026-10-21T07:00:00Z"),
                problems: if id == "m-a" { &late } else { &[] },
                usage: None,
            },
            ts(heard),
        )
        .await
        .unwrap();
    }
    db.take_lease("m-b", std::time::Duration::from_secs(30))
        .await
        .unwrap();
    let worker = deployment_workers(&db).await;
    let mut state = ApiState::new(db.clone(), None).with_node(crate::views::NodeView {
        process_id: "p-3".to_owned(),
        host: "web".to_owned(),
        schedr_version: "1.0.0".to_owned(),
        config: json!({"webserver": {"port": 8080}}),
        usage: None,
    });
    state.clock = fixed_now;
    // Decision 463: the webserver's own, read for the answer.
    state.usage = || {
        Some(schedr_model::usage::NodeUsage {
            resident_bytes: 64 << 20,
            cpu_seconds: 2.5,
            container_bytes: None,
            container_limit_bytes: Some(1 << 30),
        })
    };
    let app = router(state);

    let (status, body) = get(&app, "/api/v1/deployment").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["webserver"],
        json!({"process_id": "p-3", "host": "web", "schedr_version": "1.0.0",
               "config": {"webserver": {"port": 8080}},
               "usage": {"resident_bytes": 64 << 20, "cpu_seconds": 2.5,
                         "container_limit_bytes": 1 << 30}})
    );
    // Heard from in the last 30 s, the leader first.
    assert_eq!(
        body["masters"],
        json!([
            {"master_id": "m-b", "role": "leader", "process_id": "p-1", "host": "node-a",
             "schedr_version": "1.0.0", "config": config,
             "started_at": "2026-10-21T07:00:00Z", "heard_at": "2026-10-21T07:59:55Z",
             "problems": []},
            {"master_id": "m-a", "role": "standby", "process_id": "p-1", "host": "node-a",
             "schedr_version": "1.0.0", "config": config,
             "started_at": "2026-10-21T07:00:00Z", "heard_at": "2026-10-21T07:59:55Z",
             "problems": [{"error": false,
                           "message": "its lease isn't renewed in time (postgres://u:****@db/s)"}]},
        ])
    );
    assert_eq!(
        body["workers"],
        json!([
            {"worker_id": "w1", "state": "active", "schedr_version": "1.0.0",
             "master_id": "m-b", "process_id": "p-2", "config": worker, "watcher_slots": 0,
             "queues": ["default", "large"], "slots": 2, "running": 0, "running_wait_steps": 0,
             "usage": {"process": {"resident_bytes": 50, "cpu_seconds": 1.0,
                                   "container_bytes": 900},
                       "fork_servers_bytes": 100, "watcher_hosts_bytes": 200,
                       "tasks_bytes": 300, "services_bytes": 0,
                       "largest_tasks": [{"attempt_id": "a1", "dag_id": "sync",
                                          "run_id": "r1", "task_id": "load", "bytes": 300}]},
             "problems": [{"error": false, "message": "tasks start slower"}]},
            {"worker_id": "w2", "state": "lost", "schedr_version": "1.0.0",
             "master_id": null, "process_id": null, "config": null,
             "queues": ["default", "large"], "slots": 2, "running": 0,
             "watcher_slots": 0, "running_wait_steps": 0,
             "problems": [{"error": true,
                           "message": "lost: it stopped answering, its attempts were given up"}]},
            {"worker_id": "w3", "state": "offline", "schedr_version": "1.0.0",
             "master_id": null, "process_id": null, "config": null, "problems": [],
             "queues": ["default", "large"], "slots": 2, "running": 0,
             "watcher_slots": 0, "running_wait_steps": 0},
        ])
    );
    assert_eq!(body["user"], "anonymous");
    // The Workers page's Master column.
    let (_, body) = get(&app, "/api/v1/workers").await;
    assert_eq!(body["workers"][0]["master_id"], "m-b");
    assert_eq!(body["workers"][1].get("master_id"), None);
}

/// A worker that answers what it is told, and remembers what it was asked.
#[derive(Debug, Default)]
struct FakeLogs {
    answer: std::sync::Mutex<Option<Result<crate::logs::WorkerLog, LogFetchError>>>,
    asked: std::sync::Mutex<Vec<(String, String, u64, u64)>>,
    /// A whole log served as a worker does: the bytes asked for, the size, not running.
    whole: std::sync::Mutex<Option<Vec<u8>>>,
}

impl FakeLogs {
    fn answer(&self, answer: Result<crate::logs::WorkerLog, LogFetchError>) {
        *self.answer.lock().unwrap() = Some(answer);
    }

    fn serve(&self, whole: &[u8]) {
        *self.whole.lock().unwrap() = Some(whole.to_vec());
    }
}

impl crate::logs::LogSource for FakeLogs {
    fn fetch<'a>(
        &'a self,
        endpoint: &'a str,
        attempt_id: &'a WorkId,
        from: u64,
        limit: u64,
    ) -> crate::logs::LogFuture<'a> {
        self.asked
            .lock()
            .unwrap()
            .push((endpoint.to_owned(), attempt_id.to_string(), from, limit));
        if let Some(whole) = self.whole.lock().unwrap().as_ref() {
            let start = usize::try_from(from).unwrap().min(whole.len());
            let most = limit.min(schedr_model::logs::MAX_READ);
            let end = (start + usize::try_from(most).unwrap()).min(whole.len());
            let served = log("w1", whole.len() as u64, false, &whole[start..end]);
            return Box::pin(async move { Ok(served) });
        }
        let answer = self.answer.lock().unwrap().clone().expect("an answer");
        Box::pin(async move { answer })
    }
}

/// The API with a started attempt of `extract` on worker `w1` (at `endpoint`), reading logs
/// from a fake: the router, the database, the run, the attempt and the fake.
async fn with_log(endpoint: &str) -> (axum::Router, Database, String, String, Arc<FakeLogs>) {
    let (_, db, run_id) = api().await;
    let queues = vec![];
    db.register_worker(
        &schedr_db::workers::WorkerRegistration {
            id: &WorkerId::new("w1"),
            incarnation: "0190a0a0-0000-7000-8000-000000000001",
            protocol_version: "1.0",
            schedr_version: "1.0.0",
            queues: &queues,
            slots: 2,
            watcher_slots: 0,
            log_endpoint: endpoint,
        },
        ts(NOW),
    )
    .await
    .unwrap();
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let (attempt_id, _) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let fake = Arc::new(FakeLogs::default());
    let state = ApiState::new(db.clone(), None).with_logs(fake.clone());
    (router(state), db, run_id, String::from(attempt_id), fake)
}

fn log(worker: &str, size: u64, running: bool, bytes: &[u8]) -> crate::logs::WorkerLog {
    crate::logs::WorkerLog {
        worker_id: Some(WorkerId::new(worker.to_owned())),
        size,
        running,
        bytes: bytes.to_vec(),
    }
}

#[tokio::test]
async fn a_log_is_read_from_the_worker_that_ran_the_attempt() {
    let (app, db, run_id, attempt_id, fake) = with_log("http://w1:8081").await;
    let uri = format!("/api/v1/runs/{run_id}/tasks/extract/attempts/1/log");
    assert_eq!(
        get(&app, &uri).await,
        (
            StatusCode::NOT_FOUND,
            json!({"error": "try 1 of task `extract` hasn't started yet: no log so far"})
        )
    );
    db.mark_started(&AttemptId::new(&attempt_id), "spawn", ts(NOW))
        .await
        .unwrap();
    fake.answer(Ok(log("w1", 20, true, b"hello\n")));
    let (status, body) = get(&app, &uri).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        json!({
            "attempt_id": attempt_id, "try_number": 1, "worker_id": "w1",
            "from": 0, "next": 6, "size": 20, "running": true, "content": "hello\n"
        })
    );
    // From 6 the bytes before are read too (masked with the part, not shown).
    fake.answer(Ok(log("w1", 20, true, b"hello\nworld\n")));
    let (_, body) = get(&app, &format!("{uri}?from=6&limit=99999999")).await;
    assert_eq!((&body["from"], &body["next"]), (&json!(6), &json!(12)));
    assert_eq!(body["content"], "world\n");
    assert_eq!(
        fake.asked.lock().unwrap().clone(),
        [
            (
                "http://w1:8081".to_owned(),
                attempt_id.clone(),
                0,
                schedr_model::logs::MAX_CHUNK
            ),
            (
                "http://w1:8081".to_owned(),
                attempt_id,
                0,
                // The part asked for, and the 6 bytes before it.
                schedr_model::logs::MAX_CHUNK + 6
            ),
        ]
    );
}

#[tokio::test]
async fn a_logs_secrets_are_masked_and_never_split_between_parts() {
    // A task may print an address with its password: shown masked, whole lines only, so
    // neither part shows half of it.
    let (app, db, run_id, attempt_id, fake) = with_log("http://w1:8081").await;
    db.mark_started(&AttemptId::new(&attempt_id), "spawn", ts(NOW))
        .await
        .unwrap();
    let uri = format!("/api/v1/runs/{run_id}/tasks/extract/attempts/1/log");
    // Running, a line not ended yet: it waits for its end.
    fake.answer(Ok(log("w1", 40, true, b"connecting\npostgres://u:hun")));
    let (_, body) = get(&app, &uri).await;
    assert_eq!(
        (&body["content"], &body["next"]),
        (&json!("connecting\n"), &json!(11))
    );
    fake.answer(Ok(log(
        "w1",
        40,
        true,
        b"connecting\npostgres://u:hunter2@db/s\n",
    )));
    let (_, body) = get(&app, &format!("{uri}?from=11")).await;
    assert_eq!(body["content"], "postgres://u:****@db/s\n");
    assert_eq!((&body["from"], &body["next"]), (&json!(11), &json!(37)));
    // Read from the middle of a line (the UI's last 256 KiB): from the next line on.
    fake.answer(Ok(log(
        "w1",
        57,
        false,
        b"connecting\npostgres://u:hunter2@db/s\nok password=hunter2\n",
    )));
    let (_, body) = get(&app, &format!("{uri}?from=20")).await;
    assert_eq!(body["content"], "ok password=****\n");
    assert_eq!((&body["from"], &body["next"]), (&json!(37), &json!(57)));
}

#[tokio::test]
async fn a_tasks_output_is_shown_masked_by_its_texts_and_secret_words() {
    let (app, db, run_id) = api().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let value = json!({
        "url": "postgres://u:hunter2@db/s",
        "lines": ["ok", "password=hunter2"],
        "partition_key": "2026-11-01",
        "api_key": "abc",
        "rows": 3
    });
    db.store_output(&ready[0].instance_id, "SUCCESS", &value)
        .await
        .unwrap();
    let (status, body) = get(&app, &format!("/api/v1/runs/{run_id}/tasks/extract/output")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["value"],
        json!({
            "url": "postgres://u:****@db/s",
            "lines": ["ok", "password=****"],
            "partition_key": "2026-11-01",
            "api_key": "****",
            "rows": 3
        })
    );
}

#[tokio::test]
async fn a_secret_isnt_read_in_pieces_by_a_short_limit_or_a_start_inside_its_line() {
    let (app, db, run_id, attempt_id, fake) = with_log("http://w1:8081").await;
    db.mark_started(&AttemptId::new(&attempt_id), "spawn", ts(NOW))
        .await
        .unwrap();
    let uri = format!("/api/v1/runs/{run_id}/tasks/extract/attempts/1/log");
    // "postgres://u:hunter2@db/s\n", the attempt over: 4 bytes from inside the password
    // (and the byte before them) show nothing, and pass over the rest of its line.
    // (The bytes before `from` are read too.)
    fake.answer(Ok(log("w1", 26, false, b"postgres://u:hunt")));
    let (_, body) = get(&app, &format!("{uri}?from=13&limit=4")).await;
    assert_eq!(body["content"], "");
    assert_eq!((&body["from"], &body["next"]), (&json!(17), &json!(17)));
    // From its line's start: to the last whitespace in it (none), the line passed over.
    fake.answer(Ok(log("w1", 26, false, b"post")));
    let (_, body) = get(&app, &format!("{uri}?limit=4")).await;
    assert_eq!(
        (&body["content"], &body["next"]),
        (
            &json!("… (the rest of this line is not shown: it is over 4 bytes)\n"),
            &json!(4)
        )
    );
    // The rest of a line whose start was passed over: skipped too.
    fake.answer(Ok(log("w1", 26, false, b"postgres")));
    let (_, body) = get(&app, &format!("{uri}?from=4&limit=4")).await;
    assert_eq!((&body["content"], &body["from"]), (&json!(""), &json!(8)));
}

#[tokio::test]
async fn a_line_longer_than_a_part_is_shown_to_its_last_whitespace_and_says_it_is_cut() {
    let (app, db, run_id, attempt_id, fake) = with_log("http://w1:8081").await;
    db.mark_started(&AttemptId::new(&attempt_id), "spawn", ts(NOW))
        .await
        .unwrap();
    let uri = format!("/api/v1/runs/{run_id}/tasks/extract/attempts/1/log");
    let max = usize::try_from(schedr_model::logs::MAX_CHUNK).unwrap();
    let mut line = "ab ".repeat(max / 3).into_bytes();
    line.resize(max - 6, b'a');
    line.extend_from_slice(b" u:hun");
    fake.answer(Ok(log("w1", 3 * 1024 * 1024, true, &line)));
    let (_, body) = get(&app, &uri).await;
    let content = body["content"].as_str().unwrap();
    let note = format!("a … (the rest of this line is not shown: it is over {max} bytes)\n");
    assert!(
        content.ends_with(&note),
        "…{}",
        &content[content.len() - 80..]
    );
    assert!(!content.contains("hun"));
    assert_eq!(body["next"], json!(max));
}

#[tokio::test]
async fn a_log_the_worker_lost_or_cant_serve_says_why() {
    let (app, db, run_id, attempt_id, fake) = with_log("http://w1:8081").await;
    db.mark_started(&AttemptId::new(&attempt_id), "spawn", ts(NOW))
        .await
        .unwrap();
    let uri = format!("/api/v1/runs/{run_id}/tasks/extract/attempts/1/log");

    fake.answer(Err(LogFetchError::Missing {
        worker_id: Some(WorkerId::new("w1".to_owned())),
    }));
    assert_eq!(
        get(&app, &uri).await,
        (
            StatusCode::NOT_FOUND,
            json!({"error": "the log file is unavailable at worker `w1` (it may have been deleted)"})
        )
    );
    fake.answer(Err(LogFetchError::Missing {
        worker_id: Some(WorkerId::new("w2".to_owned())),
    }));
    let stale = json!({"error": "reached worker `w2` instead of `w1` at http://w1:8081: its \
        address is stale; try again shortly"});
    assert_eq!(
        get(&app, &uri).await,
        (StatusCode::SERVICE_UNAVAILABLE, stale.clone())
    );
    fake.answer(Ok(log("w2", 1, false, b"x")));
    assert_eq!(
        get(&app, &uri).await,
        (StatusCode::SERVICE_UNAVAILABLE, stale)
    );
    fake.answer(Err(LogFetchError::Unreachable(
        "connection refused".to_owned(),
    )));
    assert_eq!(
        get(&app, &uri).await,
        (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error": "worker `w1` can't be reached at http://w1:8081: connection refused"})
        )
    );

    db.set_worker_state(
        &WorkerId::new("w1"),
        schedr_model::WorkerState::Offline,
        ts(NOW),
    )
    .await
    .unwrap();
    let asked = fake.asked.lock().unwrap().len();
    assert_eq!(
        get(&app, &uri).await,
        (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error": "worker `w1` is offline: the log of try 1 is unavailable"})
        )
    );
    assert_eq!(
        fake.asked.lock().unwrap().len(),
        asked,
        "a gone worker isn't asked"
    );
}

#[tokio::test]
async fn an_attempt_without_a_log_or_endpoint_is_named() {
    let (app, db, run_id, attempt_id, _fake) = with_log("").await;
    let uri = format!("/api/v1/runs/{run_id}/tasks/extract/attempts");
    assert_eq!(
        get(&app, &format!("{uri}/2/log")).await,
        (
            StatusCode::NOT_FOUND,
            json!({"error": format!("task `extract` of run `{run_id}` has no try 2")})
        )
    );
    db.mark_started(&AttemptId::new(&attempt_id), "spawn", ts(NOW))
        .await
        .unwrap();
    assert_eq!(
        get(&app, &format!("{uri}/1/log")).await,
        (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error": "worker `w1` has no log endpoint: the log of try 1 is unavailable"})
        )
    );
    let (status, _) = get(&app, &format!("{uri}/1/log?from=start")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = get(
        &app,
        &format!("/api/v1/runs/{run_id}/tasks/bad%20id/attempts/1/log"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn an_attempt_that_never_started_has_no_log() {
    let (app, db, run_id, attempt_id, _fake) = with_log("http://w1:8081").await;
    db.end_attempt(
        &AttemptId::new(&attempt_id),
        &schedr_db::attempts::AttemptEnd::by_master(schedr_model::AttemptStatus::AssignmentExpired),
        ts(NOW),
    )
    .await
    .unwrap();
    assert_eq!(
        get(
            &app,
            &format!("/api/v1/runs/{run_id}/tasks/extract/attempts/1/log")
        )
        .await,
        (
            StatusCode::NOT_FOUND,
            json!({"error": "try 1 of task `extract` never started, so it has no log"})
        )
    );
}

#[tokio::test]
async fn the_current_codes_import_errors_are_listed() {
    let (app, db, _) = api().await;
    let (status, body) = get(&app, "/api/v1/import-errors").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"errors": []}));
    let files = [schedr_model::runner::ParsedFile {
        script_roots: Vec::new(),
        path: "broken.py".to_owned(),
        dags: vec![],
        connections: Vec::new(),
        error: Some(schedr_model::runner::ErrorSummary {
            exception: "ModuleNotFoundError".to_owned(),
            // Codex's review of the Deployments batch: an error quoting an address showed its
            // password.
            message: "No module named 'pandas' (from postgres://u:hunter2@db/s)".to_owned(),
            traceback: "  File \"broken.py\", line 1, password=hunter2".to_owned(),
        }),
        warnings: Vec::new(),
    }];
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "h2",
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w2"),
            parsed_at: ts(NOW),
            files: &files,
        })
        .await
        .unwrap();
    db.set_current_parse("etl", &parse_id, ts(NOW))
        .await
        .unwrap();
    let (_, body) = get(&app, "/api/v1/import-errors").await;
    assert_eq!(
        body,
        json!({"errors": [{
            "root": "etl", "path": "broken.py", "content_hash": "h2",
            "parsed_at": NOW, "worker_id": "w2", "schedr_version": "1.0.0",
            "exception": "ModuleNotFoundError",
            "message": "No module named 'pandas' (from postgres://u:****@db/s)",
            "traceback": "  File \"broken.py\", line 1, password=****"
        }]})
    );
}

#[tokio::test]
async fn a_mapped_tasks_instance_must_be_one_it_has() {
    let (app, db, run_id) = mapped_api().await;
    let task = format!("/api/v1/runs/{run_id}/tasks/fetch");
    for read in ["attempts", "attempts/1/log"] {
        let join = if read.contains('?') { '&' } else { '?' };
        for index in [2, 99, -2] {
            let (status, body) = get(&app, &format!("{task}/{read}{join}map_index={index}")).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{read} {index}: {body}");
            assert_eq!(
                body["error"],
                format!("task `fetch` has 2 instances, from 0 to 1: no instance {index}")
            );
        }
        // -1 is the whole task: an instance must be named, as when none is given.
        let (status, body) = get(&app, &format!("{task}/{read}{join}map_index=-1")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{read} -1: {body}");
        assert!(
            body["error"]
                .as_str()
                .unwrap()
                .contains("give ?map_index=N")
        );
    }
    for action in ["cancel", "retry"] {
        let (status, body) = send(
            &app,
            Method::POST,
            &format!("{task}/{action}?map_index=2"),
            "",
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{action}: {body}");
    }
    let (status, _) = send(
        &app,
        Method::POST,
        &format!("{task}/retry?map_index=-1"),
        "",
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    // A cancel of the whole task is a cancel without an instance, whichever way it is said.
    let (status, _) = send(
        &app,
        Method::POST,
        &format!("{task}/cancel?map_index=-1"),
        "",
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, _) = send(
        &app,
        Method::POST,
        &format!("{task}/cancel?map_index=1"),
        "",
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let commands: Vec<_> = db
        .pending_commands(100)
        .await
        .unwrap()
        .into_iter()
        .map(|c| c.command.unwrap())
        .collect();
    let fetch = TaskId::new("fetch").unwrap();
    assert_eq!(
        commands,
        [
            Command::CancelTask {
                run_id: RunId::new(run_id.clone()),
                task_id: fetch.clone(),
                map_index: None,
            },
            Command::CancelTask {
                run_id: RunId::new(run_id.clone()),
                task_id: fetch,
                map_index: Some(1),
            },
        ]
    );
}

#[tokio::test]
async fn an_unmapped_task_has_no_instance_to_cancel() {
    let (app, _, run_id) = api().await;
    let path = format!("/api/v1/runs/{run_id}/tasks/extract/cancel?map_index=0");
    let (status, body) = send(&app, Method::POST, &path, "").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body["error"],
        "task `extract` isn't mapped: it has no instance 0"
    );
}

#[tokio::test]
async fn a_task_the_run_doesnt_have_is_not_found_by_every_task_endpoint() {
    // Not an empty list nor "no output yet", which a real task not tried yet gets.
    let (app, _, run_id) = api().await;
    let task = format!("/api/v1/runs/{run_id}/tasks/ghost");
    for (method, path) in [
        (Method::GET, format!("{task}/attempts")),
        (Method::GET, format!("{task}/output")),
        (Method::GET, format!("{task}/attempts/1/log")),
        (Method::POST, format!("{task}/cancel")),
        (Method::POST, format!("{task}/retry")),
    ] {
        let (status, body) = send(&app, method, &path, "").await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}: {body}");
        assert_eq!(
            body["error"],
            format!("no task `ghost` in run `{run_id}`"),
            "{path}"
        );
    }
    let (status, body) = get(
        &app,
        &format!("/api/v1/runs/{run_id}/tasks/extract/attempts"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!({"attempts": []}));
}

#[tokio::test]
async fn map_index_minus_one_on_output_is_the_mapped_tasks_whole_output() {
    let (app, db, run_id) = mapped_api().await;
    let path = format!("/api/v1/runs/{run_id}/tasks/fetch/output");
    // Not finished: no whole output yet, the same answer with or without -1.
    let without = get(&app, &path).await;
    assert_eq!(without.0, StatusCode::NOT_FOUND);
    assert_eq!(get(&app, &format!("{path}?map_index=-1")).await, without);
    let done = schedr_db::instances::InstanceUpdate {
        task_id: TaskId::new("fetch").unwrap(),
        map_index: -1,
        state: TaskInstanceState::Success,
        ready_at: None,
        outcome: None,
        used_retry: false,
        reason: None,
        map_sizes: Some(vec![2]),
    };
    db.update_instances(&RunId::new(&run_id), &[done], ts(NOW))
        .await
        .unwrap();
    let whole = get(&app, &path).await;
    assert_eq!(whole.0, StatusCode::OK);
    assert_eq!(whole.1["value"], json!([null, null]));
    assert_eq!(get(&app, &format!("{path}?map_index=-1")).await, whole);
}

/// `send` with an `Idempotency-Key`.
async fn send_keyed(app: &axum::Router, uri: &str, body: &str, key: &str) -> (StatusCode, Json) {
    let request = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header("x-forwarded-user", "anna")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(body.to_owned()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap_or(Json::Null))
}

#[tokio::test]
async fn a_command_sent_again_with_its_key_is_the_same_command() {
    // B140: an answer lost after the command was stored; the client sends it again.
    let (app, db, _run) = api().await;
    let trigger = "/api/v1/dags/sync/runs";
    let (status, first) = send_keyed(&app, trigger, "", "0190a0a0-key").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, again) = send_keyed(&app, trigger, "", "0190a0a0-key").await;
    assert_eq!((status, &again), (StatusCode::ACCEPTED, &first));
    assert_eq!(db.pending_commands(100).await.unwrap().len(), 1);
    // The same key for another command is refused; a bad key too.
    let (status, body) = send_keyed(&app, "/api/v1/dags/sync/pause", "", "0190a0a0-key").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(
        body["error"].as_str().unwrap().contains("another command"),
        "{body}"
    );
    for bad in ["a b", &"k".repeat(MAX_REQUEST_KEY + 1)] {
        let (status, _) = send_keyed(&app, trigger, "", bad).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
    }
    assert_eq!(db.pending_commands(100).await.unwrap().len(), 1);
}

#[tokio::test]
async fn one_dags_view_shows_its_limits_with_how_many_run() {
    // M4.4, decision 96: each limit set, with its count of open attempts.
    let fetch = json!({
        "id": "fetch", "kind": "python",
        "settings": {
            "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
            "queue": "default", "max_output_size": 1_048_576,
            "max_active": 5, "max_active_per_run": 2
        },
        "output_type": {"type": "int"},
        "expand": {"product": [{"name": "n", "value": {"literal": [1, 2]}}]}
    });
    let instances = [
        ("fetch", -1, TaskInstanceState::Running),
        ("fetch", 0, TaskInstanceState::Queued),
        ("fetch", 1, TaskInstanceState::Queued),
    ];
    let (app, db, _run) = api_with(fetch, &instances).await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    db.assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let (_, body) = get(&app, "/api/v1/dags/sync").await;
    assert_eq!(
        body["limits"],
        json!([
            {"limit": "max_active", "task_id": "fetch", "value": 5, "running": 1},
            {"limit": "max_active_per_run", "task_id": "fetch", "value": 2, "running": 1}
        ])
    );
    // Not in the list: counting there would cost a query per DAG.
    let (_, list) = get(&app, "/api/v1/dags").await;
    assert_eq!(list["dags"][0].get("limits"), None);
}

#[tokio::test]
async fn a_runs_dag_is_parsed_once_for_its_task_reads() {
    // B137: each task read (attempts, output, log, cancel, retry) parsed the run's whole DAG
    // again. A version never changes: once read, it comes from the cache, so the stored
    // JSON isn't read again (shown by spoiling it after the first read).
    let (app, db, run_id) = api().await;
    let ghost = format!("/api/v1/runs/{run_id}/tasks/ghost/attempts");
    let (status, _) = get(&app, &ghost).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("SQLite in memory")
    };
    sqlx::query("UPDATE dag_versions SET dag_json = '{'")
        .execute(pool)
        .await
        .unwrap();
    let (status, body) = get(&app, &ghost).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"], format!("no task `ghost` in run `{run_id}`"));
}

#[tokio::test]
async fn one_dags_reads_dont_read_the_other_dags() {
    // B136: a DAG's page and its runs read every DAG's definition, so another DAG's, big or
    // unreadable, slowed or broke them.
    let (app, db, _) = api().await;
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("SQLite in memory")
    };
    sqlx::query(
        "INSERT INTO dags (dag_id, current_version_id, first_seen_at) \
         VALUES ('other', 'v-other', '2026-10-15T00:00:00.000000Z')",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO dag_versions (id, dag_id, parse_result_id, dag_json, created_at) \
         SELECT 'v-other', 'other', parse_result_id, '{', created_at FROM dag_versions LIMIT 1",
    )
    .execute(pool)
    .await
    .unwrap();
    for path in ["/api/v1/dags/sync", "/api/v1/dags/sync/runs"] {
        let (status, body) = get(&app, path).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
    }
    let (status, _) = get(&app, "/api/v1/dags/nowhere").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_quoted_secret_going_on_over_lines_is_masked_in_each_part() {
    // A quoted value with a newline in it (a PEM key, a shell assignment): a part starting
    // at its second line is masked too, as the whole log is.
    let (app, db, run_id, attempt_id, fake) = with_log("http://w1:8081").await;
    db.mark_started(&AttemptId::new(&attempt_id), "spawn", ts(NOW))
        .await
        .unwrap();
    let uri = format!("/api/v1/runs/{run_id}/tasks/extract/attempts/1/log");
    let log_text = b"password='hunter2\nstillsecret'\n";
    fake.answer(Ok(log("w1", 31, false, log_text)));
    let (_, body) = get(&app, &format!("{uri}?from=18")).await;
    let content = body["content"].as_str().unwrap();
    assert!(!content.contains("stillsecret"), "{content}");
}

#[tokio::test]
async fn a_quoted_secret_begun_far_before_a_part_is_masked_in_it() {
    // Codex: a quoted value open 5000 bytes before the part (more than a 4 KiB context).
    let (app, db, run_id, attempt_id, fake) = with_log("http://w1:8081").await;
    db.mark_started(&AttemptId::new(&attempt_id), "spawn", ts(NOW))
        .await
        .unwrap();
    let uri = format!("/api/v1/runs/{run_id}/tasks/extract/attempts/1/log");
    let text = format!("password='{}\nHUNTER2'\nok\n", "A".repeat(5000));
    fake.serve(text.as_bytes());
    let (_, body) = get(&app, &format!("{uri}?from=5011")).await;
    assert_eq!(
        (&body["from"], &body["content"]),
        (&json!(5011), &json!("****'\nok\n"))
    );
}

#[tokio::test]
async fn a_runs_dag_shows_its_params_defaults_masked() {
    let extract = json!({
        "id": "extract", "kind": "python",
        "settings": {
            "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
            "queue": "default", "max_output_size": 1_048_576
        },
        "output_type": {"type": "none"}
    });
    let params = json!({
        "type": {"type": "dataclass", "name": "P", "fields": [
            {"name": "db_password", "type": {"type": "literal", "values": ["hunter2"]}, "required": false},
            {"name": "region", "type": {"type": "str"}, "required": false},
        ]},
        "schema": {"type": "object", "properties": {
            "db_password": {"type": "string", "default": "hunter2"},
            "region": {"type": "string", "default": "postgres://u:hunter3@db/x"},
        }},
        "defaults": {"db_password": "hunter2", "region": "postgres://u:hunter3@db/x"},
    });
    let (app, _db, run_id) = api_over(
        Some(params),
        extract,
        &[("extract", -1, TaskInstanceState::Queued)],
    )
    .await;
    let (status, dag) = get(&app, &format!("/api/v1/runs/{run_id}/dag")).await;
    assert_eq!(status, StatusCode::OK);
    let text = dag.to_string();
    assert!(
        !text.contains("hunter2") && !text.contains("hunter3"),
        "{text}"
    );
    assert_eq!(dag["params"]["defaults"]["db_password"], "****");
    // The schema and the type hold copies of values (a `Literal`'s): not shown.
    assert_eq!(
        dag["params"]
            .as_object()
            .unwrap()
            .keys()
            .collect::<Vec<_>>(),
        ["defaults"]
    );
}

#[tokio::test]
async fn a_dags_view_describes_its_params_form_without_secrets() {
    let params = json!({
        "type": {"type": "dataclass", "name": "P", "fields": [
            {"name": "db_password", "type": {"type": "str"}, "required": false},
            {"name": "rows", "type": {"type": "int"}, "required": false},
        ]},
        "schema": {"type": "object", "properties": {
            "db_password": {"type": "string", "default": "hunter2"},
            "rows": {"type": "integer", "default": 10},
        }},
        "defaults": {"db_password": "hunter2", "rows": 10},
    });
    let (app, _db, _run) = api_over(
        Some(params),
        json!({
            "id": "extract", "kind": "python",
            "settings": {
                "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                "queue": "default", "max_output_size": 1_048_576
            },
            "output_type": {"type": "none"}
        }),
        &[],
    )
    .await;
    let (status, dag) = get(&app, "/api/v1/dags/sync").await;
    assert_eq!(status, StatusCode::OK);
    assert!(!dag.to_string().contains("hunter2"), "{dag}");
    assert_eq!(
        dag["params"],
        json!([
            {"name": "db_password", "kind": "text", "required": false, "nullable": false, "secret": true},
            {"name": "rows", "kind": "int", "required": false, "nullable": false, "secret": false, "default": 10},
        ])
    );
    let (_, list) = get(&app, "/api/v1/dags").await;
    assert_eq!(list["dags"][0].get("params"), None);
}

#[tokio::test]
async fn a_bad_body_doesnt_quote_its_text() {
    let (app, _db, _run) = api().await;
    let (status, body) = send(
        &app,
        Method::POST,
        "/api/v1/dags/sync/runs",
        r#"{"params": "postgres://u:hunter2@db/x"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let error = body["error"].as_str().unwrap();
    assert!(!error.contains("hunter2"), "{error}");
    assert!(
        error.starts_with("invalid body: `params`: invalid type: string"),
        "{error}"
    );
    let (status, body) = send(
        &app,
        Method::POST,
        "/api/v1/dags/sync/runs",
        r#"{"postgres://u:hunter2@db/x": 1}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let error = body["error"].as_str().unwrap();
    assert!(!error.contains("hunter2"), "{error}");
}

/// A value that isn't a string is shown by serde in backticks (``integer `5` ``): a bad body
/// doesn't show it either (B194).
#[tokio::test]
async fn a_bad_body_doesnt_show_a_value_that_isnt_a_string() {
    let (app, _db, _run) = api().await;
    for body in [
        r#"{"params": 987654321}"#,
        r#"{"event_key": 31415926}"#,
        r#"{"event_key": 2718.2818}"#,
        r#"{"event_key": false}"#,
    ] {
        let (status, answer) = send(&app, Method::POST, "/api/v1/dags/sync/runs", body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        let error = answer["error"].as_str().unwrap();
        for value in ["987654321", "31415926", "2718.2818", "false"] {
            assert!(!error.contains(value), "{body}: {error}");
        }
        // The field is named (B220's answer): `params` or `event_key`.
        assert!(error.starts_with("invalid body: `"), "{error}");
        assert!(error.contains("`: invalid type: "), "{error}");
    }
}

#[tokio::test]
async fn params_with_nul_are_refused_before_any_command() {
    let (app, db, _run) = api().await;
    let (status, body) = send(
        &app,
        Method::POST,
        "/api/v1/dags/sync/runs",
        r#"{"params": {"db_password": "a\u0000hunter2"}}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let error = body["error"].as_str().unwrap();
    assert!(
        error.contains("NUL") && !error.contains("hunter2"),
        "{error}"
    );
    assert_eq!(db.pending_commands(10).await.unwrap().len(), 0);
}

#[tokio::test]
async fn each_roots_connections_are_listed_with_the_tasks_declaring_them() {
    let task = json!({
        "id": "extract", "kind": "python",
        "settings": {
            "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
            "queue": "default", "max_output_size": 1_048_576
        },
        "output_type": {"type": "none"},
        "connections": ["db", "gone"]
    });
    let (app, db, _) = api_with(task, &[]).await;
    let (status, body) = get(&app, "/api/v1/connections").await;
    assert_eq!(status, StatusCode::OK);
    // No current parse yet: the task's declarations alone, refused.
    assert_eq!(body["roots"][0]["root"], "etl");
    assert_eq!(body["roots"][0]["connections"][0]["name"], "db");
    let def = |name: &str, kind| schedr_model::connection::ConnectionDef {
        name: name.to_owned(),
        kind,
        params: std::collections::BTreeMap::from([(
            "password".to_owned(),
            serde_json::from_value(
                json!({"ref": {"kind": "secret", "path": "etl/db", "key": "password"}}),
            )
            .unwrap(),
        )]),
    };
    let file = |path: &str, connections| schedr_model::runner::ParsedFile {
        script_roots: Vec::new(),
        path: path.to_owned(),
        dags: vec![],
        connections,
        error: None,
        warnings: Vec::new(),
    };
    let files = [
        file(
            "conns.py",
            vec![
                def("db", Some(schedr_model::connection::ConnectionType::Sql)),
                def("dup", None),
                def("unused", None),
            ],
        ),
        file("other.py", vec![def("dup", None)]),
    ];
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "h2",
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w1"),
            parsed_at: ts(NOW),
            files: &files,
        })
        .await
        .unwrap();
    db.set_current_parse("etl", &parse_id, ts(NOW))
        .await
        .unwrap();
    let (status, body) = get(&app, "/api/v1/connections").await;
    assert_eq!(status, StatusCode::OK);
    let text = body.to_string();
    // Secret names stay in the DAG JSON: the list carries none, and never a value.
    assert!(!text.contains("etl/db"), "{text}");
    let gone = "connection `gone` isn't defined in the DAG folder (a `@connection` function in \
                a file of the DAG root that imports)";
    let dup = "connection `dup` is defined in more than one file (conns.py, other.py): rename one";
    assert_eq!(
        body,
        json!({"roots": [{"root": "etl", "connections": [
            {"name": "db", "type": "sql", "file": "conns.py",
             "used_by": [{"dag_id": "sync", "tasks": ["extract"]}]},
            {"name": "dup", "refused": dup, "used_by": []},
            {"name": "gone", "refused": gone,
             "used_by": [{"dag_id": "sync", "tasks": ["extract"]}]},
            {"name": "unused", "file": "conns.py", "used_by": []},
        ]}]})
    );
}

#[tokio::test]
async fn a_connection_test_without_a_timeout_gets_the_configured_one() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let state = ApiState::new(db.clone(), Some("x-forwarded-user".to_owned()))
        .with_connection_test_timeout(std::time::Duration::from_mins(2));
    let app = router(state);
    for body in ["", r#"{"timeout_ms": 5000}"#] {
        let path = "/api/v1/connections/warehouse/test";
        let (status, _) = send(&app, Method::POST, path, body).await;
        assert_eq!(status, StatusCode::ACCEPTED);
    }
    let timeouts: Vec<_> = db
        .pending_commands(10)
        .await
        .unwrap()
        .into_iter()
        .map(|c| match c.command.unwrap() {
            Command::TestConnection { timeout_ms, .. } => timeout_ms,
            other => panic!("expected a connection test, got {other:?}"),
        })
        .collect();
    assert_eq!(timeouts, [120_000, 5_000]);
}

#[test]
fn a_mapped_tasks_cleanup_is_the_worst_of_its_instances() {
    use schedr_model::CleanupResult as R;
    let instance = |index: i32, cleanup: Option<R>| schedr_db::reads::InstanceRecord {
        task_id: TaskId::new("fetch").unwrap(),
        map_index: index,
        reason: None,
        state: TaskInstanceState::Success,
        outcome: None,
        try_number: 1,
        queued_reason: None,
        cleanup_result: cleanup,
        updated_at: ts(NOW),
    };
    let fetch = TaskId::new("fetch").unwrap();
    let tasks = [
        instance(-1, None),
        instance(0, Some(R::Ok)),
        instance(1, Some(R::Failed)),
        instance(2, Some(R::WorkerLost)),
    ];
    assert_eq!(worst_cleanup(&tasks, &fetch).as_deref(), Some("failed"));
    assert_eq!(worst_cleanup(&tasks[..2], &fetch).as_deref(), Some("ok"));
    assert_eq!(worst_cleanup(&tasks[..1], &fetch), None);
}

#[tokio::test]
async fn a_triggers_events_are_masked_as_outputs_are_and_paged() {
    let (app, db, _) = api().await;
    let active = db.active_dags().await.unwrap().remove(0);
    let at = ts("2026-10-14T03:00:00Z");
    let dag = active.dag.id.clone();
    for (i, key) in ["a", "b"].iter().enumerate() {
        let event = schedr_model::RunEvent {
            key: (*key).to_owned(),
            data: json!({"password": "hunter2", "n": i}),
            at: None,
            ..Default::default()
        };
        let params = json!({});
        let new = schedr_db::runs::NewRun {
            dag_id: &dag,
            dag_version_id: &active.version_id,
            kind: schedr_model::RunKind::Event,
            state: schedr_model::RunState::Queued,
            planned_for: at,
            since: at,
            triggered_at: at,
            triggered_by: "trigger",
            params: &params,
            event: Some(&event),
            parent_run_id: None,
            backfill_id: None,
        };
        let id = format!("01a00000-0000-7000-8000-00000000000{i}");
        db.store_event(&RunId::new(&id), &new, &event)
            .await
            .unwrap();
    }
    let path = format!("/api/v1/dags/{dag}/trigger/events");
    let (status, body) = get(&app, &format!("{path}?limit=1")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["events"][0]["key"], "a", "{body}");
    assert_eq!(body["events"][0]["data"]["password"], "****", "{body}");
    assert_eq!(body["events"][0]["data"]["n"], 0, "{body}");
    let (_, rest) = get(
        &app,
        &format!("{path}?before=2026-10-14T03:00:00Z&before_key=a"),
    )
    .await;
    assert_eq!(rest["events"][0]["key"], "b", "{rest}");
    let (status, _) = get(&app, &format!("{path}?before_key=a")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = get(
        &app,
        &format!("{path}?before=2026-10-14T03:00:00Z&before_name=orders.paid"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "a name needs its key");
    let (status, _) = get(&app, &format!("/api/v1/dags/{dag}/trigger")).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "it has no trigger");
    let (status, list) = get(&app, "/api/v1/triggers").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list["triggers"], json!([]));
}

#[tokio::test]
async fn an_event_that_cant_be_stored_is_refused_before_it_becomes_a_command() {
    let (app, _db, _) = api().await;
    let long = "k".repeat(1025);
    for (body, why) in [
        (
            json!({"event_at": "2026-10-14T03:00:00Z"}),
            "event_at needs",
        ),
        (json!({"event_data": 1}), "event_data needs"),
        (json!({"event": "a", "event_key": "b"}), "event is the key"),
        (json!({"event": "a", "event_data": 1}), "event is the key"),
        (json!({"event_key": "a", "event_data": "x\u{0}"}), "NUL"),
        (json!({"event_key": ""}), "key"),
        (json!({"event_key": long}), "key"),
        (json!({"event_key": "a\nb"}), "control"),
    ] {
        let (status, answer) = send(
            &app,
            Method::POST,
            "/api/v1/dags/sync/runs",
            &body.to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {answer}");
        let error = answer["error"].as_str().unwrap_or_default();
        assert!(error.contains(why), "{body}: {answer}");
    }
    for body in [
        json!({"event": "a"}),
        json!({"event_key": "a", "event_data": {"n": 1}, "event_at": "2026-10-14T03:00:00Z"}),
    ] {
        let (status, answer) = send(
            &app,
            Method::POST,
            "/api/v1/dags/sync/runs",
            &body.to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}: {answer}");
    }
}

#[tokio::test]
async fn a_dag_without_a_trigger_has_nothing_to_switch_on() {
    let (app, _db, _) = api().await;
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/v1/dags/sync/trigger/switch-on",
        "",
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    // Whether it has one is the master's to say, as for any command.
    let (status, _) = send(&app, Method::POST, "/api/v1/dags/sync/trigger/restart", "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, _) = send(&app, Method::POST, "/api/v1/dags/sync/trigger/skip", "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
}

#[tokio::test]
async fn an_output_retention_deleted_is_gone_one_never_stored_not_found() {
    let (app, db, run_id) = api().await;
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    db.store_output(&ready[0].instance_id, "SUCCESS", &json!(3))
        .await
        .unwrap();
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    for statement in [
        format!(
            "UPDATE task_instances SET state = 'success' WHERE id = '{}'",
            ready[0].instance_id
        ),
        "DELETE FROM outputs".to_owned(),
        format!("UPDATE runs SET outputs_deleted_at = '{NOW}' WHERE id = '{run_id}'"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(pool)
            .await
            .unwrap();
    }
    let (status, body) = get(&app, &format!("/api/v1/runs/{run_id}/tasks/extract/output")).await;
    assert_eq!(status, StatusCode::GONE, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .ends_with("was deleted by retention"),
        "{body}"
    );
    // A task that didn't succeed had none to delete.
    sqlx::query("UPDATE task_instances SET state = 'failed'")
        .execute(pool)
        .await
        .unwrap();
    let (status, body) = get(&app, &format!("/api/v1/runs/{run_id}/tasks/extract/output")).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(
        body["error"].as_str().unwrap().starts_with("no output of"),
        "{body}"
    );
}

/// A type's own message (jiff's quotes a bad timestamp) is replaced by one naming the field, and
/// an unknown enum value hidden: no part of the value comes back (B220, B196).
#[test]
fn a_bad_body_shows_no_part_of_a_bad_time_or_variant() {
    #[derive(Debug, serde::Deserialize)]
    struct Body {
        #[expect(dead_code, reason = "only parsed")]
        at: jiff::Timestamp,
    }
    #[derive(Debug, serde::Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum Mode {
        Fast,
    }
    for at in ["3141-02-29T00:00:00Z", "hunter2-not-a-time"] {
        let shown = read_body::<Body>(format!(r#"{{"at": "{at}"}}"#).as_bytes()).unwrap_err();
        for part in ["3141", "hunter2", "expected 0-9 but got h"] {
            assert!(!shown.contains(part), "{at}: {shown}");
        }
        assert!(
            shown.starts_with("`at`: a value isn't valid here at line 1 column"),
            "{shown}"
        );
    }
    // A backtick in the value, and serde's own words too (B196's review).
    for value in [
        r#""hunter2""#,
        r#""bad`hunter2""#,
        r#"{"bad`hunter2": null}"#,
        r#""a`, expected `x` hunter2""#,
        r#""hunter2\"""#,
        r#""hunter2\"suffix""#,
    ] {
        let shown = read_body::<Mode>(value.as_bytes()).unwrap_err();
        assert!(!shown.contains("hunter2"), "{value}: {shown}");
        assert!(
            shown.starts_with("unknown variant `…`, expected `fast`"),
            "{value}: {shown}"
        );
    }
}

/// A syntax error names no field: inside `params` its path would hold the client's keys.
#[test]
fn a_bad_bodys_syntax_error_names_no_field() {
    let shown = read_body::<TriggerRequest>(br#"{"params": {"hunter2": tru}}"#).unwrap_err();
    assert!(!shown.contains("hunter2"), "{shown}");
    assert!(shown.starts_with("expected ident at line 1"), "{shown}");
    let shown = read_body::<TriggerRequest>(br#"{"params": {}} x"#).unwrap_err();
    assert!(
        shown.starts_with("trailing characters at line 1"),
        "{shown}"
    );
}

/// B224: a type's own message is replaced even when it starts as one of serde's would.
#[test]
fn a_types_message_in_serdes_words_is_replaced() {
    #[derive(Debug)]
    struct Own;
    impl<'de> serde::Deserialize<'de> for Own {
        fn deserialize<D: serde::Deserializer<'de>>(reader: D) -> Result<Self, D::Error> {
            // Its message is the text sent: the forms of serde's to imitate.
            let text = String::deserialize(reader)?;
            Err(serde::de::Error::custom(text))
        }
    }
    #[derive(Debug, serde::Deserialize)]
    struct Body {
        #[expect(dead_code, reason = "only parsed")]
        key: Own,
    }
    #[derive(Debug, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Typed {
        #[expect(dead_code, reason = "only parsed")]
        n: u8,
        #[expect(dead_code, reason = "only parsed")]
        list: [u8; 2],
    }
    for value in [
        "invalid value: hunter2",
        r#"invalid value: string "x" hunter2"#,
        r#"invalid value: string "x", expected" hunter2"#,
        "missing field `x` hunter2",
        "unknown field `x`, hunter2",
        "invalid length 3 hunter2",
        // Grok's review: serde's words, then more of the type's own (B224).
        "missing field `x`, expected hunter2",
        "duplicate field `x`, expected hunter2",
        "unknown field `x`, there are no fields hunter2",
        "unknown field `x`, expected `a`, hunter2",
        "unknown variant `x`, there are no variants hunter2",
    ] {
        let body = json!({"key": value}).to_string();
        let shown = read_body::<Body>(body.as_bytes()).unwrap_err();
        assert!(!shown.contains("hunter2"), "{value}: {shown}");
        assert!(
            shown.starts_with("`key`: a value isn't valid here"),
            "{value}: {shown}"
        );
    }
    // serde's own forms are kept, their values hidden.
    for (body, start) in [
        (
            r#"{"n": "x", "list": [1, 2]}"#,
            "`n`: invalid type: string \"…\", expected u8",
        ),
        (
            r#"{"n": 300, "list": [1, 2]}"#,
            "`n`: invalid value: integer `…`, expected u8",
        ),
        (
            r#"{"n": 1, "list": {}}"#,
            "`list`: invalid type: map, expected an array",
        ),
        (
            r#"{"n": 1, "list": [1]}"#,
            "`list`: invalid length 1, expected an array",
        ),
        (r#"{"n": 1}"#, "missing field `list`"),
        // serde's two names (Grok's review): `a` or `b`.
        (
            r#"{"n": 1, "list": [1, 2], "x": 0}"#,
            "`x`: unknown field `x`, expected `n` or `list`",
        ),
    ] {
        let shown = read_body::<Typed>(body.as_bytes()).unwrap_err();
        assert!(shown.starts_with(start), "{body}: {shown}");
    }
}

#[tokio::test]
async fn a_run_whose_dag_doesnt_read_is_an_error_naming_it_not_an_unmapped_dag() {
    // B89: a stored DAG that no longer reads made every task look unmapped and known: a
    // missing task's attempts were an empty list.
    let (app, db, run_id) = api().await;
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("SQLite in memory")
    };
    // A version not read yet (the setup's is in the cache), with a field the model lost.
    for statement in [
        "INSERT INTO dags (dag_id, current_version_id, first_seen_at) \
         VALUES ('other', '01a1cc00-0000-7000-8000-000000000001', \
         '2026-10-15T00:00:00.000000Z')",
        "INSERT INTO dag_versions (id, dag_id, parse_result_id, dag_json, created_at) \
         SELECT '01a1cc00-0000-7000-8000-000000000001', 'other', parse_result_id, \
         json_set(dag_json, '$.lost_field', 1), created_at FROM dag_versions LIMIT 1",
        "UPDATE runs SET dag_version_id = '01a1cc00-0000-7000-8000-000000000001'",
    ] {
        sqlx::query(statement).execute(pool).await.unwrap();
    }
    let (status, body) = get(&app, &format!("/api/v1/runs/{run_id}/tasks/ghost/attempts")).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    let error = body["error"].as_str().unwrap();
    assert!(
        error.contains(&run_id) && error.contains("doesn't read"),
        "{error}"
    );
    // The run itself still shows, its tasks' instances unknown.
    let (status, body) = get(&app, &format!("/api/v1/runs/{run_id}")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[test]
fn a_poke_trigger_is_stuck_once_no_call_has_ended_for_three_everies_and_a_heartbeat() {
    let task: schedr_model::Task = serde_json::from_value(json!({
        "id": "found", "kind": "sensor", "mode": "poke", "every_ms": 10_000,
        "settings": {
            "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
            "queue": "default", "max_output_size": 1_048_576
        },
        "output_type": {"type": "any"}
    }))
    .unwrap();
    let at = |s: i64| {
        "2026-10-15T01:00:00Z"
            .parse::<Timestamp>()
            .unwrap()
            .checked_add(jiff::SignedDuration::from_secs(s))
            .unwrap()
    };
    let record = schedr_db::triggers::TriggerRecord {
        started_at: Some(at(0)),
        last_poked_at: Some(at(20)),
        ..schedr_db::triggers::TriggerRecord::unrecorded(DagId::new("sync").unwrap())
    };
    let heartbeat = std::time::Duration::from_secs(10);
    // From the last call's end, 30 s and a 10 s heartbeat.
    assert!(!poke_stuck(&task, &record, heartbeat, at(60)));
    assert!(poke_stuck(&task, &record, heartbeat, at(61)));
    // None ended yet: from its start.
    let fresh = schedr_db::triggers::TriggerRecord {
        started_at: Some(at(0)),
        ..schedr_db::triggers::TriggerRecord::unrecorded(DagId::new("sync").unwrap())
    };
    assert!(poke_stuck(&task, &fresh, heartbeat, at(41)));
    // A long-running one can't be told.
    let mut listening = task.clone();
    if let schedr_model::TaskKind::Sensor { mode, .. } = &mut listening.kind {
        *mode = schedr_model::SensorMode::Loop;
    }
    assert!(!poke_stuck(&listening, &record, heartbeat, at(3_600)));
}

#[tokio::test]
async fn a_tasks_attempt_peaks_and_the_dags_p95s_are_read_with_the_limit() {
    // M5.1k (decision 467).
    let extract = json!({
        "id": "extract", "kind": "python",
        "settings": {
            "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
            "queue": "default", "max_output_size": 1_048_576, "memory_bytes": 100_000_000
        },
        "output_type": {"type": "none"}
    });
    let (app, db, run_id) = api_with(extract, &[("extract", -1, TaskInstanceState::Queued)]).await;
    let (status, none) = get(&app, "/api/v1/dags/sync/tasks/extract/memory").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(none["attempts"], json!([]));
    assert_eq!(none["limit_bytes"], 100_000_000);
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let (attempt_id, _) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let end = schedr_db::attempts::AttemptEnd {
        peak_memory_bytes: Some(90_000_000),
        ..schedr_db::attempts::AttemptEnd::by_master(schedr_model::AttemptStatus::OomKilled)
    };
    assert!(db.end_attempt(&attempt_id, &end, ts(NOW)).await.unwrap());
    let (_, task) = get(&app, "/api/v1/dags/sync/tasks/extract/memory").await;
    assert_eq!(
        task["attempts"],
        json!([{
            "attempt_id": attempt_id, "run_id": run_id, "map_index": null, "try_number": 1,
            "status": "oom_killed", "peak_memory_bytes": 90_000_000, "ended_at": NOW
        }])
    );
    let (status, dag) = get(&app, "/api/v1/dags/sync/memory").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(dag["since"], "2026-09-21T08:00:00Z");
    assert_eq!(
        dag["tasks"],
        json!([{
            "task_id": "extract", "attempts": 1, "p95_bytes": 90_000_000,
            "max_bytes": 90_000_000, "oom_killed": 1, "limit_bytes": 100_000_000,
            "of_limit": 0.9
        }])
    );
    let (status, _) = get(&app, "/api/v1/dags/sync/tasks/ghost/memory").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = get(&app, "/api/v1/dags/ghost/memory").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn the_deployment_lists_masters_heard_within_three_of_their_heartbeats() {
    // Decision 493: with `SCHEDR_HIDDEN__MASTER__NODE_HEARTBEAT` at a minute, a master heard a
    // minute ago is still there (a fixed 30 s dropped it).
    let (_, db, _) = api().await;
    let config = json!({});
    db.heartbeat_master(
        &schedr_db::nodes::MasterNode {
            master_id: "m-slow",
            process_id: "p-1",
            host: "node-a",
            schedr_version: "1.1.0",
            config: &config,
            started_at: ts("2026-10-21T07:00:00Z"),
            problems: &[],
            usage: None,
        },
        ts("2026-10-21T07:59:00Z"),
    )
    .await
    .unwrap();
    let listed = async |limits: crate::state::ApiLimits| {
        let mut state = ApiState::new(db.clone(), None)
            .with_limits(limits, crate::series::cache::CacheLimits::default());
        state.clock = fixed_now;
        let (status, body) = get(&router(state), "/api/v1/deployment").await;
        assert_eq!(status, StatusCode::OK);
        body["masters"].as_array().unwrap().len()
    };
    assert_eq!(
        listed(crate::state::ApiLimits::default()).await,
        0,
        "past 30 s"
    );
    let a_minute = crate::state::ApiLimits {
        masters_heard_within: jiff::SignedDuration::from_mins(3),
        ..crate::state::ApiLimits::default()
    };
    assert_eq!(
        listed(a_minute).await,
        1,
        "within three heartbeats of a minute"
    );
}

#[tokio::test]
async fn a_triggers_runs_are_listed_and_their_logs_read_from_their_workers_masked() {
    // B272: a trigger belongs to no run; its runs and their logs are reached by its DAG.
    let (app, db, _, _, fake) = with_log("http://w1:8081").await;
    let instance = "0190a0a0-0000-7000-8000-0000000000a1";
    let runs = "/api/v1/dags/sync/trigger/runs";
    assert_eq!(get(&app, runs).await, (StatusCode::OK, json!({"runs": []})));
    db.trigger_assigned(
        &DagId::new("sync").unwrap(),
        &TriggerInstanceId::new(instance),
        &WorkerId::new("w1"),
        "v1",
        "h1",
        ts(NOW),
    )
    .await
    .unwrap();
    let (status, body) = get(&app, runs).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["runs"],
        json!([{"instance_id": instance, "worker_id": "w1", "started_at": NOW,
            "ended_at": null, "error": null}])
    );
    let uri = format!("{runs}/{instance}/log");
    fake.answer(Ok(log("w1", 40, true, b"watching\npassword=hunter22\n")));
    let (status, body) = get(&app, &uri).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        (
            &body["dag_id"],
            &body["instance_id"],
            &body["worker_id"],
            &body["running"]
        ),
        (&json!("sync"), &json!(instance), &json!("w1"), &json!(true))
    );
    let content = body["content"].as_str().unwrap();
    assert!(
        content.starts_with("watching\n") && !content.contains("hunter22"),
        "{content}"
    );
    assert_eq!(
        fake.asked.lock().unwrap()[0].1,
        instance,
        "its log is named by its run"
    );
    let ended = "connecting to postgres://etl:hunter22@db/x failed";
    db.trigger_ended(
        Some(&DagId::new("sync").unwrap()),
        &TriggerInstanceId::new(instance),
        TriggerEnd::Failed(ended),
        None,
        (ts(NOW), 20),
    )
    .await
    .unwrap();
    let (_, body) = get(&app, runs).await;
    let error = body["runs"][0]["error"].as_str().unwrap();
    assert!(!error.contains("hunter22"), "masked: {error}");
    let other = format!("{runs}/0190a0a0-0000-7000-8000-0000000000ff/log");
    let (status, body) = get(&app, &other).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, _) = get(
        &app,
        &format!("/api/v1/dags/other/trigger/runs/{instance}/log"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "another DAG's run");
    let (status, _) = get(&app, &format!("{uri}?map_index=1")).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "a trigger has no instances"
    );
}

/// DN40: an extension's versions listed the highest first, by number (`1.10` after `1.9`); its
/// page shown as the version asked for, else the highest; a version no worker ran is not found.
#[tokio::test]
async fn an_extensions_version_is_chosen_highest_first_or_as_asked() {
    use schedr_model::extension::EventKind as Kind;
    let (app, db, _run) = api().await;
    let declared = schedr_model::extension::Declarations::default();
    for (version, worker) in [("1.9", "w1"), ("1.10", "w2")] {
        db.extension_seen(
            "dummy",
            version,
            &WorkerId::new(worker),
            Some((&declared, 10)),
            ts(NOW),
        )
        .await
        .unwrap();
    }
    let (_, list) = get(&app, "/api/v1/extensions").await;
    assert_eq!(list["extensions"][0]["versions"], json!(["1.10", "1.9"]));
    let (status, highest) = get(&app, "/api/v1/extensions/dummy").await;
    assert_eq!(
        (status, &highest["version"]),
        (StatusCode::OK, &json!("1.10"))
    );
    let (_, asked) = get(&app, "/api/v1/extensions/dummy?version=1.9").await;
    assert_eq!(asked["version"], json!("1.9"));
    for path in [
        "/api/v1/extensions/dummy?version=3",
        "/api/v1/extensions/dummy/metrics?version=3",
    ] {
        assert_eq!(get(&app, path).await.0, StatusCode::NOT_FOUND, "{path}");
    }
    let (status, _) = get(&app, "/api/v1/extensions/dummy/metrics?version=1.9").await;
    assert_eq!(status, StatusCode::OK);
    // One version's events, and those of none (a discovery, a service's): every version's (agy's
    // review of DN40: they were left out).
    let events = [
        schedr_model::extension::ExtensionEvent::now("dummy", None, Kind::Discovered, "found it"),
        schedr_model::extension::ExtensionEvent::now("dummy", Some("1.9"), Kind::Refused, "of 1.9"),
        schedr_model::extension::ExtensionEvent::now(
            "dummy",
            Some("1.10"),
            Kind::Refused,
            "of 1.10",
        ),
    ];
    db.insert_extension_events(&WorkerId::new("w1"), &events, 200)
        .await
        .unwrap();
    let said = |view: &Json| -> Vec<String> {
        view["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["message"].as_str().unwrap().to_owned())
            .collect()
    };
    let (_, of_19) = get(&app, "/api/v1/extensions/dummy?version=1.9").await;
    let mut of_19 = said(&of_19);
    of_19.sort();
    assert_eq!(of_19, ["found it", "of 1.9"]);
    // Without a version: the highest's alone, its workers too.
    let (_, highest) = get(&app, "/api/v1/extensions/dummy").await;
    let mut of_highest = said(&highest);
    of_highest.sort();
    assert_eq!(of_highest, ["found it", "of 1.10"]);
    assert_eq!(highest["workers"].as_array().unwrap().len(), 1, "{highest}");
    // B292: a version's attempts only, by the version stored with their statuses.
    let ready = db.ready_instances(ts(NOW)).await.unwrap();
    let (attempt, _) = db
        .assign_attempt(&ready[0].instance_id, &WorkerId::new("w2"), ts(NOW))
        .await
        .unwrap()
        .unwrap();
    let status = schedr_db::reports::AttemptStatus {
        at: ts(NOW),
        phase: "running".to_owned(),
        message: None,
        progress: None,
    };
    db.add_attempt_status(&attempt, ("dummy", "1.10"), &status)
        .await
        .unwrap();
    let attempts = |view: &Json| view["attempts"].as_array().map_or(0, Vec::len);
    assert_eq!(attempts(&get(&app, "/api/v1/extensions/dummy").await.1), 1);
    assert_eq!(
        attempts(&get(&app, "/api/v1/extensions/dummy?version=1.9").await.1),
        0
    );
    assert_eq!(
        attempts(
            &get(&app, "/api/v1/extensions/dummy?version=1.10&worker=w1")
                .await
                .1
        ),
        0
    );
}

/// DN40: versions in the order people read them, total (a sort never sees two equal ones).
#[test]
fn versions_are_ordered_by_their_parts_as_numbers_then_text() {
    use crate::extensions::version_order;
    use std::cmp::Ordering::Greater;
    assert_eq!(version_order("1.10", "1.9"), Greater);
    assert_eq!(version_order("1.10.1", "1.10"), Greater);
    assert_eq!(version_order("2", "1.99.99"), Greater);
    assert_eq!(version_order("1.a", "1.10"), Greater, "text after numbers");
    assert_ne!(
        version_order("1.0", "1.00"),
        std::cmp::Ordering::Equal,
        "total: never equal unless the same"
    );
    assert_eq!(
        version_order("1.010", "1.9"),
        Greater,
        "a number's leading zeros dropped"
    );
    let mut versions = vec![
        "1.10", "1.9", "1.a", "1.00", "1.0", "10", "1.10-rc1", "1.010",
    ];
    versions.sort_by(|a, b| version_order(a, b));
    assert_eq!(
        versions,
        [
            "1.0", "1.00", "1.9", "1.010", "1.10", "1.10-rc1", "1.a", "10"
        ]
    );
}

/// agy's review of M5.3j: why a worker wouldn't run the trigger, masked, on its view while it
/// waits; not once a worker has it.
#[tokio::test]
async fn a_triggers_view_says_why_it_wasnt_placed_while_it_waits() {
    let (_app, db, _) = api().await;
    let mut active = db.active_dags().await.unwrap().remove(0);
    let mut dag = serde_json::to_value(&*active.dag).unwrap();
    let mut task = dag["tasks"][0].clone();
    task["id"] = json!("found");
    dag["trigger"] = json!({"kind": "event", "task": task});
    active.dag = std::sync::Arc::new(serde_json::from_value(dag).unwrap());
    active.paused = false;
    let record = schedr_db::triggers::TriggerRecord {
        not_placed: Some("not placed on w2: extension `spark`: password=hunter22".to_owned()),
        ..schedr_db::triggers::TriggerRecord::unrecorded(active.dag.id.clone())
    };
    let heartbeat = std::time::Duration::from_secs(5);
    let view = trigger_view(&active, Some(&record), false, heartbeat, ts(NOW)).unwrap();
    assert_eq!(view.state, "waiting");
    let said = view.not_placed.unwrap();
    assert!(
        said.starts_with("not placed on w2") && !said.contains("hunter22"),
        "{said}"
    );
    let running = schedr_db::triggers::TriggerRecord {
        instance_id: Some(TriggerInstanceId::new("i1".to_owned())),
        ..record
    };
    let view = trigger_view(&active, Some(&running), false, heartbeat, ts(NOW)).unwrap();
    assert_eq!((view.state.as_str(), view.not_placed), ("running", None));
}

/// M5.3k: a run's and a DAG's timelines, newest first, paged, masked; a bad limit refused.
#[tokio::test]
async fn a_runs_and_a_dags_timelines_are_listed_newest_first_and_masked() {
    use schedr_db::timeline::{About, Level, TimelineLine};
    let (app, db, run_id) = api().await;
    let dag = db.active_dags().await.unwrap().remove(0).dag.id.to_string();
    let line = |about: About, message: &str| TimelineLine {
        about,
        at: ts(NOW),
        level: Level::Warning,
        message: message.to_owned(),
    };
    let task = About::Run {
        run_id: RunId::new(run_id.clone()),
        task: Some(("extract".to_owned(), Some(2))),
    };
    db.add_timeline(&[
        line(task.clone(), "given to w1 (try 1)"),
        line(task, "w1 gave it back (try 1): password=hunter22"),
        line(About::Dag(dag.clone()), "the trigger given to w1"),
    ])
    .await
    .unwrap();
    let (status, body) = get(&app, &format!("/api/v1/runs/{run_id}/timeline?limit=1")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let newest = &body["lines"][0];
    assert_eq!(
        (&newest["task_id"], &newest["map_index"]),
        (&json!("extract"), &json!(2))
    );
    let message = newest["message"].as_str().unwrap();
    assert!(
        message.starts_with("w1 gave it back") && !message.contains("hunter22"),
        "{message}"
    );
    let before = newest["id"].as_i64().unwrap();
    let (_, older) = get(
        &app,
        &format!("/api/v1/runs/{run_id}/timeline?before={before}"),
    )
    .await;
    assert_eq!(older["lines"][0]["message"], "given to w1 (try 1)");
    let (_, own) = get(&app, &format!("/api/v1/dags/{dag}/timeline")).await;
    assert_eq!(
        own["lines"].as_array().unwrap().len(),
        1,
        "its own, no run's: {own}"
    );
    let (status, _) = get(&app, &format!("/api/v1/runs/{run_id}/timeline?limit=0")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// agy's review of M5.3k: a timeline's bad query is a JSON error, as every route's is.
#[tokio::test]
async fn a_timelines_bad_query_is_a_json_error() {
    let (app, _db, run_id) = api().await;
    for path in [
        format!("/api/v1/runs/{run_id}/timeline?limit=abc"),
        "/api/v1/dags/sync/timeline?before=x".to_owned(),
    ] {
        let (status, body) = get(&app, &path).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
        assert!(body["error"].is_string(), "{path}: {body}");
    }
}
