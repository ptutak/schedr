use schedr_model::{AttemptId, DagId, RunId, TriggerInstanceId, WorkerId};
use std::time::Duration;

use axum::body::Body;
use http_body_util::BodyExt;
use jiff::Timestamp;
use pretty_assertions::assert_eq;
use schedr_api::{ApiState, router};
use schedr_db::Database;
use schedr_db::dags::{DagChange, NewParse};
use schedr_master::commands::Commander;
use schedr_master::dispatch::Dispatcher;
use schedr_master::scheduler::Scheduler;
use serde_json::json;
use tokio::sync::Mutex;
use tower::ServiceExt;

use super::*;
use crate::client::{ApiRequest, ApiResponse, ClientError, Method};

const NOW: &str = "2026-10-21T08:00:00Z";

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

fn fixed_now() -> Timestamp {
    ts(NOW)
}

/// The API in process; reading a command back first lets the master apply pending commands
/// (unless `master_down`), so actions go the whole way: CLI → API → command row → master.
struct InProcess {
    app: axum::Router,
    db: Database,
    master: Mutex<(Commander, Scheduler, Dispatcher)>,
    master_down: bool,
}

impl Transport for InProcess {
    async fn send(&self, request: ApiRequest) -> Result<ApiResponse, ClientError> {
        if request.path.starts_with("/api/v1/commands/") && !self.master_down {
            let mut master = self.master.lock().await;
            let (commander, scheduler, dispatcher) = &mut *master;
            commander
                .apply_pending(
                    &schedr_master::core::round::InRound::for_tests(),
                    scheduler,
                    dispatcher,
                    ts(NOW),
                )
                .await
                .unwrap();
        }
        let method = match request.method {
            Method::Get => "GET",
            Method::Post => "POST",
        };
        let body = request
            .body
            .map_or_else(Body::empty, |b| Body::from(b.to_string()));
        let http = axum::http::Request::builder()
            .method(method)
            .uri(&request.path)
            .header("content-type", "application/json")
            .body(body)
            .unwrap();
        let response = self.app.clone().oneshot(http).await.unwrap();
        let status = response.status().as_u16();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        Ok(ApiResponse {
            status,
            body: serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
        })
    }
}

/// DAG `sync` (paused, daily at 03:00 UTC) behind the API, and a worker for its tasks.
async fn world(master_down: bool) -> Client<InProcess> {
    world_with_logs(master_down, None).await
}

/// As [`world`], the API reading task logs from `logs`.
async fn world_with_logs(
    master_down: bool,
    logs: Option<std::sync::Arc<dyn schedr_api::logs::LogSource>>,
) -> Client<InProcess> {
    let cron = json!({"kind": "cron", "expression": "0 3 * * *", "timezone": "Europe/Warsaw", "catchup": false});
    world_of(master_down, logs, cron, &[]).await
}

/// DAG `sync` started by `trigger`, with `events` stored as a trigger would have.
async fn world_of(
    master_down: bool,
    logs: Option<std::sync::Arc<dyn schedr_api::logs::LogSource>>,
    trigger: serde_json::Value,
    events: &[&str],
) -> Client<InProcess> {
    world_configured(master_down, logs, trigger, events, |state| state).await
}

/// As [`world_of`], the API's state then set up by `configure`.
async fn world_configured(
    master_down: bool,
    logs: Option<std::sync::Arc<dyn schedr_api::logs::LogSource>>,
    trigger: serde_json::Value,
    events: &[&str],
    configure: impl FnOnce(ApiState) -> ApiState,
) -> Client<InProcess> {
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
        "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "team/sync.py"},
        "trigger": trigger,
        "initial_since": null,
        "max_active_runs": 1,
        "tasks": [{
            "id": "extract", "kind": "python",
            "settings": {
                "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                "queue": "default", "max_output_size": 1_048_576
            },
            "output_type": {"type": "none"}
        }],
        "edges": []
    }))
    .unwrap();
    let change = DagChange::Define {
        dag: Box::new(dag),
        parse_id,
        pause: false,
    };
    db.apply_dag_changes(&[change], ts(NOW)).await.unwrap();
    store_events(&db, events).await;
    let mut state = ApiState::new(db.clone(), None);
    state.clock = fixed_now;
    if let Some(logs) = logs {
        state = state.with_logs(logs);
    }
    let state = configure(state);
    let mut dispatcher = Dispatcher::tested(db.clone());
    dispatcher
        .register(&WorkerId::new("w1"), "i1", &[], 2, ts(NOW))
        .await
        .unwrap();
    let transport = InProcess {
        app: router(state),
        master: Mutex::new((
            Commander::new(db.clone()),
            Scheduler::new(db.clone()),
            dispatcher,
        )),
        db,
        master_down,
    };
    Client::new(
        transport,
        Duration::from_millis(1),
        Duration::from_millis(20),
    )
}

async fn store_events(db: &Database, keys: &[&str]) {
    let Some(active) = db.active_dags().await.unwrap().into_iter().next() else {
        return;
    };
    let params = json!({});
    for (i, key) in keys.iter().enumerate() {
        let event = schedr_model::RunEvent {
            key: (*key).to_owned(),
            data: json!({"n": i}),
            at: None,
            ..Default::default()
        };
        let new = schedr_db::runs::NewRun {
            dag_id: &active.dag.id,
            dag_version_id: &active.version_id,
            kind: schedr_model::RunKind::Event,
            state: schedr_model::RunState::Queued,
            planned_for: ts(NOW),
            since: ts(NOW),
            triggered_at: ts(NOW),
            triggered_by: "trigger",
            params: &params,
            event: Some(&event),
            parent_run_id: None,
            backfill_id: None,
        };
        let run_id = format!("01a00000-0000-7000-8000-00000000000{i}");
        db.store_event(&RunId::new(&run_id), &new, &event)
            .await
            .unwrap();
    }
}

/// A DAG started by a trigger, its events already found.
async fn trigger_world(events: &[&str]) -> Client<InProcess> {
    let trigger = json!({
        "kind": "event",
        "task": {
            "id": "found", "kind": "sensor", "mode": "loop", "arguments": {},
            "settings": {
                "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                "queue": "default", "max_output_size": 1_048_576
            },
            "output_type": {"type": "none"}
        }
    });
    world_of(false, None, trigger, events).await
}

async fn triggers(
    client: &Client<InProcess>,
    command: TriggersCommand,
    output: &Output,
) -> Result<String, AppError> {
    let mut out = Vec::new();
    run_triggers(&command, client, output, &mut out).await?;
    Ok(String::from_utf8(out).unwrap())
}

fn text() -> Output {
    Output {
        json: false,
        local: TimeZone::get("Europe/Warsaw").unwrap(),
    }
}

fn json_output() -> Output {
    Output {
        json: true,
        ..text()
    }
}

async fn dags(client: &Client<InProcess>, command: DagsCommand, output: &Output) -> String {
    let mut out = Vec::new();
    run_dags(&command, client, output, &mut out).await.unwrap();
    String::from_utf8(out).unwrap()
}

async fn runs(
    client: &Client<InProcess>,
    command: RunsCommand,
    output: &Output,
) -> (String, String) {
    let (mut out, mut err) = (Vec::new(), Vec::new());
    run_runs(&command, client, output, &mut out, &mut err)
        .await
        .unwrap();
    (
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}

fn trigger(planned_for: Option<&str>) -> RunsCommand {
    RunsCommand::Trigger {
        event: None,
        event_name: None,
        event_key: None,
        event_data: None,
        event_at: None,
        dag: "sync".to_owned(),
        planned_for: planned_for.map(str::to_owned),
        params: vec![],
        params_json: None,
    }
}

#[tokio::test]
async fn dags_are_listed_as_a_table() {
    let client = world(false).await;
    assert_eq!(
        dags(
            &client,
            DagsCommand::List {
                page: None,
                limit: None
            },
            &text()
        )
        .await,
        "DAG   STATE   HELD  TRIGGER                    DEFINED IN\n\
         sync  paused  no    0 3 * * * (Europe/Warsaw)  etl:team/sync.py\n"
    );
    let listed: serde_json::Value = serde_json::from_str(
        &dags(
            &client,
            DagsCommand::List {
                page: None,
                limit: None,
            },
            &json_output(),
        )
        .await,
    )
    .unwrap();
    assert_eq!(listed["dags"][0]["dag_id"], "sync");
}

#[tokio::test]
async fn pausing_and_unpausing_wait_for_the_master() {
    let client = world(false).await;
    let unpause = DagsCommand::Unpause {
        dag: "sync".to_owned(),
    };
    assert_eq!(dags(&client, unpause, &text()).await, "unpaused sync\n");
    assert_eq!(
        client.transport().db.stored_dags().await.unwrap()[0].paused,
        Some(false)
    );
    let pause = DagsCommand::Pause {
        dag: "sync".to_owned(),
    };
    let printed: serde_json::Value =
        serde_json::from_str(&dags(&client, pause, &json_output()).await).unwrap();
    assert_eq!(printed["status"], "applied");
    assert_eq!(
        client.transport().db.stored_dags().await.unwrap()[0].paused,
        Some(true)
    );
}

#[tokio::test]
async fn a_rejected_command_is_an_error_with_the_masters_reason() {
    let client = world(false).await;
    let pause = DagsCommand::Pause {
        dag: "ghost".to_owned(),
    };
    let error = run_dags(&pause, &client, &text(), &mut Vec::new())
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "rejected: no DAG `ghost`");
}

#[tokio::test]
async fn without_the_master_a_command_times_out_pending() {
    let client = world(true).await;
    let pause = DagsCommand::Pause {
        dag: "sync".to_owned(),
    };
    let error = run_dags(&pause, &client, &text(), &mut Vec::new())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with("the master hasn't applied the command yet"),
        "{error}"
    );
}

#[tokio::test]
async fn a_trigger_reports_the_new_run_and_warns_about_utc() {
    let client = world(false).await;
    let (out, err) = runs(&client, trigger(Some("2026-10-15T01:00")), &text()).await;
    assert_eq!(
        err,
        "warning: no offset given: interpreted as 2026-10-15T01:00Z (UTC)\n"
    );
    assert!(out.starts_with("triggered run "), "{out}");
    assert!(
        out.ends_with(" of sync for 2026-10-15 01:00 UTC (03:00 CEST) (running)\n"),
        "{out}"
    );
    let (json, err) = runs(&client, trigger(None), &json_output()).await;
    assert_eq!(err, "");
    let printed: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(printed["kind"], "trigger_run");
    assert!(printed["result"]["run_id"].is_string());
}

#[tokio::test]
async fn runs_are_listed_and_cancelled() {
    let client = world(false).await;
    runs(&client, trigger(Some("2026-10-15T01:00:00Z")), &text()).await;
    let list = RunsCommand::List {
        dag: "sync".to_owned(),
        page: 1,
        limit: None,
        planned_for: None,
    };
    let (out, _) = runs(&client, list, &text()).await;
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.len(), 2);
    assert!(lines[0].starts_with("RUN "), "{out}");
    assert!(
        lines[0].ends_with("KIND    STATE    FOR                                BY"),
        "{out}"
    );
    assert!(
        lines[1].ends_with("manual  running  2026-10-15 01:00 UTC (03:00 CEST)  anonymous"),
        "{out}"
    );
    let run_id = lines[1].split_whitespace().next().unwrap().to_owned();

    let on_day = RunsCommand::List {
        dag: "sync".to_owned(),
        page: 1,
        limit: None,
        planned_for: Some("2026-10-16T01:00:00Z".to_owned()),
    };
    let (json, _) = runs(&client, on_day, &json_output()).await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&json).unwrap(),
        json!({"runs": [], "more": false, "pages_ahead": 0, "more_past": false})
    );

    // A page at a time (M5.2j): the next page named while one follows.
    runs(&client, trigger(Some("2026-10-15T02:00:00Z")), &text()).await;
    let page = |page| RunsCommand::List {
        dag: "sync".to_owned(),
        page,
        limit: Some(1),
        planned_for: None,
    };
    let (first, _) = runs(&client, page(1), &text()).await;
    assert!(first.contains("02:00 UTC"), "{first}");
    assert!(
        first.ends_with("\nMore follow: --page 2 --limit 1\n"),
        "{first}"
    );
    let (second, _) = runs(&client, page(2), &text()).await;
    assert!(second.contains(&run_id), "{second}");
    assert!(!second.contains("More follow"), "the last page: {second}");

    let cancel = RunsCommand::Cancel {
        run_id: Some(RunId::new(run_id.clone())),
        backfill: None,
    };
    let (out, _) = runs(&client, cancel, &text()).await;
    assert_eq!(
        out,
        format!("cancelling run {run_id} (0 running task(s) being stopped)\n")
    );
}

fn backfill(to: &str, dry_run: bool) -> RunsCommand {
    RunsCommand::Backfill {
        dag: "sync".to_owned(),
        from: "2026-10-15T00:00:00Z".to_owned(),
        to: Some(to.to_owned()),
        all: false,
        params: vec![],
        params_json: None,
        dry_run,
    }
}

#[tokio::test]
async fn a_backfill_counts_creates_and_is_cancelled() {
    let client = world(false).await;
    let (out, err) = runs(&client, backfill("2026-10-17T12:00:00Z", true), &text()).await;
    assert_eq!(err, "");
    assert_eq!(
        out,
        "3 fire time(s), 0 with a successful, queued or running run: would create 3 run(s) \
         (dry run)\n"
    );
    let stored = client
        .transport()
        .db
        .dag_runs(&DagId::new("sync").unwrap(), None, 10)
        .await
        .unwrap();
    assert_eq!(stored.len(), 0, "a dry run creates nothing");

    let (out, _) = runs(&client, backfill("2026-10-17T12:00:00Z", false), &text()).await;
    let id = out
        .strip_prefix("backfill ")
        .and_then(|rest| rest.split_whitespace().next())
        .unwrap()
        .to_owned();
    assert_eq!(
        out,
        format!("backfill {id} of sync: 3 fire time(s), 0 skipped, 3 run(s) created\n")
    );
    // A paused DAG's backfill starts (decision 401), oldest first, one at a time here.
    let (out, _) = runs(
        &client,
        RunsCommand::List {
            dag: "sync".to_owned(),
            page: 1,
            limit: None,
            planned_for: None,
        },
        &text(),
    )
    .await;
    assert!(
        out.contains("backfill 1/3  running  2026-10-15 01:00 UTC"),
        "{out}"
    );
    assert!(
        out.contains("backfill 3/3  queued   2026-10-17 01:00 UTC"),
        "{out}"
    );

    let (out, _) = runs(&client, backfill("2026-10-17T12:00:00Z", false), &text()).await;
    assert_eq!(
        out,
        "nothing to backfill: each of the 3 fire time(s) has a successful, queued or running \
         run (--all runs them again)\n"
    );

    let cancel = RunsCommand::Cancel {
        run_id: None,
        backfill: Some(id.clone()),
    };
    let (out, _) = runs(&client, cancel.clone(), &text()).await;
    assert_eq!(
        out,
        format!("cancelling backfill {id}: 3 run(s) (0 running task(s) being stopped)\n")
    );
    let error = run_runs(&cancel, &client, &text(), &mut Vec::new(), &mut Vec::new())
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        format!("rejected: backfill `{id}` has no queued or running run left")
    );
}

#[tokio::test]
async fn bad_arguments_are_errors() {
    let client = world(false).await;
    let cases = [
        (
            RunsCommand::Trigger {
                event: None,
                event_name: None,
                event_key: None,
                event_data: None,
                event_at: None,
                dag: "sync".to_owned(),
                planned_for: None,
                params: vec!["a".to_owned()],
                params_json: None,
            },
            "-p #1: give `name=text` or `name:=json`",
        ),
        (
            RunsCommand::Trigger {
                event: None,
                event_name: None,
                event_key: None,
                event_data: None,
                event_at: None,
                dag: "sync".to_owned(),
                planned_for: None,
                params: vec!["a=1".to_owned()],
                params_json: None,
            },
            "rejected: DAG `sync`: the DAG takes no parameters (it declares no `params=`)",
        ),
        (
            RunsCommand::Cancel {
                run_id: None,
                backfill: Some("b1".to_owned()),
            },
            "`b1` isn't a backfill ID",
        ),
        (
            RunsCommand::Backfill {
                dag: "sync".to_owned(),
                from: "2026-10-01".to_owned(),
                to: Some("soon".to_owned()),
                all: false,
                params: vec![],
                params_json: None,
                dry_run: false,
            },
            "`--to soon` isn't a date or a date-time \
             (e.g. 2026-10-15T03:00, 2026-10-15T03:00+02:00, 2026-10-15)",
        ),
        (
            RunsCommand::List {
                dag: "sync".to_owned(),
                page: 1,
                limit: None,
                planned_for: Some("soon".to_owned()),
            },
            "`--for soon` isn't a date or a date-time \
             (e.g. 2026-10-15T03:00, 2026-10-15T03:00+02:00, 2026-10-15)",
        ),
    ];
    for (command, message) in cases {
        let error = run_runs(&command, &client, &text(), &mut Vec::new(), &mut Vec::new())
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), message);
    }
    let check = DagsCommand::Check {
        path: "dags".into(),
        against: None,
    };
    let error = run_dags(&check, &client, &text(), &mut Vec::new())
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "`dags check` and `dags test` run locally, not against a server"
    );
}

#[test]
fn a_dag_in_conflict_says_so() {
    let dag = DagView {
        dag_id: String::from(DagId::new("dup".to_owned()).unwrap()),
        trigger_state: None,
        location: None,
        conflict: Some(vec![
            schedr_api::views::LocationView {
                root: "etl".to_owned(),
                path: "a.py".to_owned(),
            },
            schedr_api::views::LocationView {
                root: "etl".to_owned(),
                path: "b.py".to_owned(),
            },
        ]),
        trigger: None,
        description: None,
        tags: vec![],
        held: None,
        limits: vec![],
        params: vec![],
        warnings: Vec::new(),
        messages: Vec::new(),
        parcels: Vec::new(),
    };
    let held = DagView {
        dag_id: String::from(DagId::new("sync".to_owned()).unwrap()),
        conflict: None,
        location: Some(schedr_api::views::LocationView {
            root: "etl".to_owned(),
            path: "sync.py".to_owned(),
        }),
        held: Some(schedr_api::views::HeldView {
            reason: String::new(),
            path: "sync.py".to_owned(),
            exception: "ModuleNotFoundError".to_owned(),
            message: "No module named 'pandas'".to_owned(),
        }),
        ..dag.clone()
    };
    assert_eq!(
        dag_rows(&[dag, held], &TimeZone::UTC),
        [
            vec![
                "dup".to_owned(),
                "manual".to_owned(),
                "no".to_owned(),
                String::new(),
                "CONFLICT: 2 places".to_owned()
            ],
            vec![
                "sync".to_owned(),
                "manual".to_owned(),
                "yes: ModuleNotFoundError".to_owned(),
                String::new(),
                "etl:sync.py".to_owned()
            ]
        ]
    );
}

async fn workers(client: &Client<InProcess>, command: WorkersCommand, output: &Output) -> String {
    let mut out = Vec::new();
    run_workers(&command, client, output, &mut out)
        .await
        .unwrap();
    String::from_utf8(out).unwrap()
}

#[tokio::test]
async fn workers_are_listed_as_a_table() {
    let client = world(false).await;
    let queues = vec!["default".to_owned(), "large".to_owned()];
    client
        .transport()
        .db
        .register_worker(
            &schedr_db::workers::WorkerRegistration {
                id: &WorkerId::new("w1"),
                incarnation: "i1",
                protocol_version: "1.0",
                schedr_version: "1.0.0",
                queues: &queues,
                slots: 4,
                watcher_slots: 0,
                log_endpoint: "",
            },
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        workers(&client, WorkersCommand::List, &text()).await,
        "WORKER  STATE   RUNNING  QUEUES         LAST SEEN                          WARNINGS\n\
         w1      active  0/4      default,large  2026-10-21 08:00 UTC (10:00 CEST)  0\n"
    );
    let disabled = schedr_db::workers::WorkerWarning {
        kind: "fork_server_disabled".to_owned(),
        interpreter: "python".to_owned(),
        message: "the preloaded fork server is disabled: preloading `polars` failed".to_owned(),
    };
    client
        .transport()
        .db
        .set_worker_warnings(&WorkerId::new("w1"), &[disabled])
        .await
        .unwrap();
    assert_eq!(
        workers(&client, WorkersCommand::List, &text()).await,
        "WORKER  STATE   RUNNING  QUEUES         LAST SEEN                          WARNINGS\n\
         w1      active  0/4      default,large  2026-10-21 08:00 UTC (10:00 CEST)  1\n\
         w1: the preloaded fork server is disabled: preloading `polars` failed\n"
    );
    let listed: serde_json::Value =
        serde_json::from_str(&workers(&client, WorkersCommand::List, &json_output()).await)
            .unwrap();
    assert_eq!(listed["workers"][0]["state"], "active");
    assert_eq!(
        listed["workers"][0]["warnings"][0]["kind"],
        "fork_server_disabled"
    );
}

#[tokio::test]
async fn a_worker_is_drained_and_resumed() {
    let client = world(false).await;
    let drain = WorkersCommand::Drain {
        worker: WorkerId::new("w1"),
    };
    let error = run_workers(&drain, &client, &text(), &mut Vec::new())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("no worker `w1`"), "{error}");
    client
        .transport()
        .db
        .register_worker(
            &schedr_db::workers::WorkerRegistration {
                id: &WorkerId::new("w1"),
                incarnation: "i1",
                protocol_version: "1.0",
                schedr_version: "1.0.0",
                queues: &[],
                slots: 2,
                watcher_slots: 0,
                log_endpoint: "",
            },
            ts(NOW),
        )
        .await
        .unwrap();
    assert_eq!(
        workers(&client, drain, &text()).await,
        "draining w1: no new tasks; 0 running task(s) finishing \
         (`schedr workers resume w1` to undo)\n"
    );
    let listed = workers(&client, WorkersCommand::List, &text()).await;
    assert!(listed.contains("w1      active (drained)"), "{listed}");
    let resume = WorkersCommand::Resume {
        worker: WorkerId::new("w1"),
    };
    assert_eq!(workers(&client, resume, &text()).await, "resumed w1\n");
}

async fn tasks(client: &Client<InProcess>, command: TasksCommand) -> Result<String, AppError> {
    let mut out = Vec::new();
    run_tasks(&command, client, &text(), &mut out).await?;
    Ok(String::from_utf8(out).unwrap())
}

fn target(run_id: &str, map_index: Option<u32>) -> crate::cli::TaskTarget {
    crate::cli::TaskTarget {
        run_id: RunId::new(run_id),
        task_id: "extract".to_owned(),
        map_index,
    }
}

#[tokio::test]
async fn a_task_is_cancelled_and_only_an_unschedulable_one_retried() {
    let client = world(false).await;
    runs(&client, trigger(Some("2026-10-15T01:00:00Z")), &text()).await;
    let run_id = client
        .transport()
        .db
        .dag_runs(&schedr_model::DagId::new("sync").unwrap(), None, 1)
        .await
        .unwrap()[0]
        .id
        .clone();
    let error = tasks(&client, TasksCommand::Cancel(target(run_id.as_str(), None)))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("hasn't started its tasks yet"), "{error}");

    let mut master = client.transport().master.lock().await;
    master
        .2
        .step(&schedr_master::core::round::InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    drop(master);
    let error = tasks(&client, TasksCommand::Retry(target(run_id.as_str(), None)))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("is running, not unschedulable"), "{error}");
    assert_eq!(
        tasks(&client, TasksCommand::Cancel(target(run_id.as_str(), None)))
            .await
            .unwrap(),
        format!("cancelling task extract of run {run_id} (being stopped)\n")
    );
    let error = tasks(
        &client,
        TasksCommand::Retry(target(run_id.as_str(), Some(2))),
    )
    .await
    .unwrap_err()
    .to_string();
    // An unmapped task has no instances (decision 82): the API says so.
    assert_eq!(error, "task `extract` isn't mapped: it has no instance 2");
}

/// A worker whose log grows: each request gets the next answer.
#[derive(Debug, Default)]
struct GrowingLog {
    answers: std::sync::Mutex<std::collections::VecDeque<schedr_api::logs::WorkerLog>>,
    asked_from: std::sync::Mutex<Vec<u64>>,
}

impl schedr_api::logs::LogSource for GrowingLog {
    fn fetch<'a>(
        &'a self,
        _endpoint: &'a str,
        _attempt_id: &'a schedr_model::WorkId,
        from: u64,
        _limit: u64,
    ) -> schedr_api::logs::LogFuture<'a> {
        self.asked_from.lock().unwrap().push(from);
        let answer = self.answers.lock().unwrap().pop_front().expect("an answer");
        Box::pin(async move { Ok(answer) })
    }
}

fn part(size: u64, running: bool, text: &str) -> schedr_api::logs::WorkerLog {
    schedr_api::logs::WorkerLog {
        worker_id: Some(WorkerId::new("w1".to_owned())),
        size,
        running,
        bytes: text.as_bytes().to_vec(),
    }
}

/// A run of `sync` whose `extract` started on `w1`, with the log `answers`: the client, the
/// run and the fake worker.
async fn running_task(
    answers: Vec<schedr_api::logs::WorkerLog>,
) -> (Client<InProcess>, String, std::sync::Arc<GrowingLog>) {
    let (client, run_id, logs, attempt_id) = assigned_task(answers).await;
    client
        .transport()
        .db
        .mark_started(&AttemptId::new(&attempt_id), "spawn", ts(NOW))
        .await
        .unwrap();
    (client, run_id, logs)
}

/// As [`running_task`], `extract` assigned to `w1` but not started: also its attempt's ID.
async fn assigned_task(
    answers: Vec<schedr_api::logs::WorkerLog>,
) -> (
    Client<InProcess>,
    String,
    std::sync::Arc<GrowingLog>,
    String,
) {
    let logs = std::sync::Arc::new(GrowingLog {
        answers: std::sync::Mutex::new(answers.into()),
        ..GrowingLog::default()
    });
    let client = world_with_logs(false, Some(logs.clone())).await;
    runs(&client, trigger(Some("2026-10-15T01:00:00Z")), &text()).await;
    let db = &client.transport().db;
    let run_id = db
        .dag_runs(&schedr_model::DagId::new("sync").unwrap(), None, 1)
        .await
        .unwrap()[0]
        .id
        .clone();
    let error = tasks(&client, logs_of(run_id.as_str(), None, false))
        .await
        .unwrap_err()
        .to_string();
    assert_eq!(
        error,
        format!("task `extract` of run `{run_id}` hasn't been tried yet: no log so far")
    );
    client
        .transport()
        .master
        .lock()
        .await
        .2
        .step(&schedr_master::core::round::InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let queues = vec![];
    db.register_worker(
        &schedr_db::workers::WorkerRegistration {
            id: &WorkerId::new("w1"),
            incarnation: "i1",
            protocol_version: "1.0",
            schedr_version: "1.0.0",
            queues: &queues,
            slots: 2,
            watcher_slots: 0,
            log_endpoint: "http://w1:8081",
        },
        ts(NOW),
    )
    .await
    .unwrap();
    let attempt = db
        .task_attempts(&run_id, &schedr_model::TaskId::new("extract").unwrap())
        .await
        .unwrap()
        .remove(0);
    (client, String::from(run_id), logs, String::from(attempt.id))
}

#[tokio::test]
async fn following_waits_for_the_attempt_to_start() {
    let (client, run_id, logs, attempt_id) = assigned_task(vec![part(3, false, "ok\n")]).await;
    let db = client.transport().db.clone();
    let start = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        db.mark_started(&AttemptId::new(&attempt_id), "spawn", ts(NOW))
            .await
            .unwrap();
    };
    let (out, ()) = tokio::join!(tasks(&client, logs_of(&run_id, None, true)), start);
    assert_eq!(out.unwrap(), "ok\n");
    assert_eq!(logs.asked_from.lock().unwrap().clone(), [0]);
}

#[tokio::test]
async fn following_a_task_that_ended_untried_stops_saying_so() {
    // B213: an `upstream_failed` task gets no attempt; following its log waited for ever.
    let client = world_with_logs(false, None).await;
    runs(&client, trigger(Some("2026-10-15T01:00:00Z")), &text()).await;
    let db = &client.transport().db;
    let run_id = db
        .dag_runs(&schedr_model::DagId::new("sync").unwrap(), None, 1)
        .await
        .unwrap()[0]
        .id
        .clone();
    client
        .transport()
        .master
        .lock()
        .await
        .2
        .step(&schedr_master::core::round::InRound::for_tests(), ts(NOW))
        .await
        .unwrap();
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    // As an upstream task's failure leaves it: never tried.
    sqlx::query("DELETE FROM attempts")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE task_instances SET state = 'upstream_failed' WHERE task_id = 'extract'")
        .execute(pool)
        .await
        .unwrap();
    let followed = tokio::time::timeout(
        Duration::from_secs(5),
        tasks(&client, logs_of(run_id.as_str(), None, true)),
    )
    .await
    .expect("still following");
    assert_eq!(
        followed.unwrap_err().to_string(),
        format!(
            "task `extract` of run `{run_id}` ended `upstream_failed` without being tried: no log"
        )
    );
}

fn logs_of(run_id: &str, try_number: Option<u32>, follow: bool) -> TasksCommand {
    TasksCommand::Logs(crate::cli::LogsArgs {
        target: target(run_id, None),
        try_number,
        follow,
    })
}

#[tokio::test]
async fn a_log_is_printed_as_it_is_and_followed_until_the_task_ends() {
    let (client, run_id, logs) = running_task(vec![
        part(6, true, "part1\n"),
        // With the bytes before the next part (masked with it, not shown).
        part(12, true, "part1\npart2\n"),
        part(12, true, "part1\npart2\n"),
        part(18, false, "part1\npart2\npart3\n"),
    ])
    .await;
    assert_eq!(
        tasks(&client, logs_of(&run_id, None, true)).await.unwrap(),
        "part1\npart2\npart3\n"
    );
    assert_eq!(logs.asked_from.lock().unwrap().clone(), [0, 0, 0, 0]);
}

#[tokio::test]
async fn without_follow_a_running_tasks_log_is_printed_so_far() {
    let (client, run_id, logs) =
        running_task(vec![part(12, true, "part1\n"), part(12, true, "part2\n")]).await;
    // The first part is all there is in one request: it stops there.
    logs.answers.lock().unwrap()[0] = part(6, true, "part1\n");
    assert_eq!(
        tasks(&client, logs_of(&run_id, Some(1), false))
            .await
            .unwrap(),
        "part1\n"
    );
}

#[tokio::test]
async fn a_log_in_json_is_one_part_per_line() {
    let (client, run_id, _logs) = running_task(vec![part(3, false, "ok\n")]).await;
    let mut out = Vec::new();
    run_tasks(
        &logs_of(&run_id, None, false),
        &client,
        &json_output(),
        &mut out,
    )
    .await
    .unwrap();
    let line: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(
        (&line["content"], &line["next"], &line["worker_id"]),
        (&json!("ok\n"), &json!(3), &json!("w1"))
    );
    let error = tasks(
        &client,
        TasksCommand::Logs(crate::cli::LogsArgs {
            target: target(&run_id, Some(1)),
            try_number: None,
            follow: false,
        }),
    )
    .await
    .unwrap_err()
    .to_string();
    assert_eq!(error, "task `extract` isn't mapped: it has no instance 1");
    let error = tasks(&client, logs_of(&run_id, Some(7), false))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("has no try 7"), "{error}");
}

#[tokio::test]
async fn a_run_its_attempts_and_a_missing_output_are_shown() {
    let (client, run_id, _) = running_task(vec![]).await;
    let show = RunsCommand::Show {
        run_id: RunId::new(run_id.clone()),
    };
    let (out, _) = runs(&client, show.clone(), &text()).await;
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(
        lines[0],
        format!("run {run_id} of sync (manual) for 2026-10-15 01:00 UTC (03:00 CEST): running"),
        "{out}"
    );
    assert_eq!(
        lines[1..],
        [
            "TASK     STATE    OUTCOME  TRIES  INSTANCES  REASON",
            "extract  running           1",
        ],
        "{out}"
    );
    let (json, _) = runs(&client, show, &json_output()).await;
    let detail: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(detail["run"]["run_id"], run_id.as_str());
    assert_eq!(detail["tasks"][0]["state"], "running");

    let attempts = tasks(&client, TasksCommand::Attempts(target(&run_id, None)))
        .await
        .unwrap();
    let lines: Vec<&str> = attempts.lines().collect();
    assert_eq!(
        lines[0],
        "TRY  STATUS   WORKER  STARTED                        ENDED  DURATION  EXIT  ERROR",
        "{attempts}"
    );
    assert_eq!(
        lines[1], "1    running  w1      2026-10-21 08:00Z (local:+2h)",
        "{attempts}"
    );

    // No output before the task succeeds: the API's 404 is the error.
    let error = tasks(&client, TasksCommand::Output(target(&run_id, None)))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("no output"), "{error}");
}

#[tokio::test]
async fn a_failed_attempt_shows_its_exception_and_a_rounded_duration() {
    let (client, run_id, _, attempt_id) = assigned_task(vec![]).await;
    let db = &client.transport().db;
    db.mark_started(&AttemptId::new(&attempt_id), "spawn", ts(NOW))
        .await
        .unwrap();
    // The task's own exception: no error kind, only the summary.
    let summary =
        json!({"exception": "ValueError", "message": "no rows\nin table x", "traceback": ""});
    let end = schedr_db::attempts::AttemptEnd {
        exit_code: Some(1),
        error_summary: Some(summary.to_string()),
        duration_ms: Some(99),
        ..schedr_db::attempts::AttemptEnd::by_master(schedr_model::AttemptStatus::Failed)
    };
    db.end_attempt(&AttemptId::new(&attempt_id), &end, ts(NOW))
        .await
        .unwrap();
    let out = tasks(&client, TasksCommand::Attempts(target(&run_id, None)))
        .await
        .unwrap();
    let row: Vec<&str> = out
        .lines()
        .nth(1)
        .unwrap()
        .split("  ")
        .map(str::trim)
        .filter(|c| !c.is_empty())
        .collect();
    assert_eq!(
        row[row.len() - 3..],
        ["0.1s", "1", "ValueError: no rows"],
        "{out}"
    );
}

#[test]
fn durations_are_seconds_rounded_half_up_to_a_tenth() {
    let shown: Vec<String> = [0, 49, 50, 99, 150, 250, 950, 1_499, 61_234]
        .into_iter()
        .map(super::seconds)
        .collect();
    assert_eq!(
        shown,
        [
            "0.0s", "0.0s", "0.1s", "0.1s", "0.2s", "0.3s", "1.0s", "1.5s", "61.2s"
        ]
    );
}

#[rstest::rstest]
#[case::not_json(&["db_password:=hunter2"][..], "-p db_password: the value isn't JSON")]
#[case::no_equals(&["region=eu", "hunter2"][..], "-p #2: give `name=text` or `name:=json`")]
#[case::no_name(&["=hunter2"][..], "-p #1: no name before `=`")]
#[case::secret_name(&["postgres://u:hunter2@db/x:=bad"][..], "-p postgres://u:****@db/x: the value")]
#[case::twice(&["postgres://u:hunter2@db/x=a", "postgres://u:hunter2@db/x=b"][..], "-p: `postgres://u:****@db/x` is given twice")]
fn a_bad_param_isnt_echoed(#[case] fields: &[&str], #[case] message: &str) {
    let fields: Vec<String> = fields.iter().map(|f| (*f).to_owned()).collect();
    let error = super::given_params(&fields, None).unwrap_err().to_string();
    assert!(!error.contains("hunter2"), "{error}");
    assert!(error.starts_with(message), "{error}");
}

#[test]
fn what_a_trigger_said_stays_on_one_line_of_a_table() {
    assert_eq!(one_line("a\nb\u{1b}]0;x\u{7}"), "a b ]0;x ");
    // Grok's review of M4.11e: a line separator and a bidirectional override too.
    assert_eq!(one_line("a\u{2028}b\u{202E}c"), "a b c");
}

#[tokio::test]
async fn a_trigger_is_listed_and_shown_with_what_it_found() {
    let client = trigger_world(&["a\nb", "second"]).await;
    let dag = || "sync".to_owned();
    let list = triggers(&client, TriggersCommand::List, &text())
        .await
        .unwrap();
    assert!(list.contains("found"), "{list}");
    assert!(list.contains("second"), "the bookmark: {list}");
    let json_list: serde_json::Value = serde_json::from_str(
        &triggers(&client, TriggersCommand::List, &json_output())
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(json_list["triggers"][0]["trigger"], "found");

    let shown = triggers(&client, TriggersCommand::Show { dag: dag() }, &text())
        .await
        .unwrap();
    assert!(shown.contains("last event: "), "{shown}");
    let shown: serde_json::Value = serde_json::from_str(
        &triggers(
            &client,
            TriggersCommand::Show { dag: dag() },
            &json_output(),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(shown["bookmark"], "second");

    let events = TriggersCommand::Events {
        dag: dag(),
        limit: 10,
    };
    let table = triggers(&client, events, &text()).await.unwrap();
    assert!(table.contains("a b"), "a key stays on its line: {table}");
    assert!(table.contains(r#"{"n":1}"#), "{table}");
    let events = TriggersCommand::Events {
        dag: dag(),
        limit: 1,
    };
    let page: serde_json::Value =
        serde_json::from_str(&triggers(&client, events, &json_output()).await.unwrap()).unwrap();
    assert_eq!(page["events"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn a_trigger_is_restarted_and_switched_on_through_the_master() {
    let client = trigger_world(&[]).await;
    let dag = || "sync".to_owned();
    let said = triggers(&client, TriggersCommand::Restart { dag: dag() }, &text())
        .await
        .unwrap();
    assert_eq!(said, "restarting the trigger of sync\n");
    let said = triggers(&client, TriggersCommand::SwitchOn { dag: dag() }, &text())
        .await
        .unwrap();
    assert_eq!(said, "switched on the trigger of sync\n");
    for command in [
        TriggersCommand::Restart { dag: dag() },
        TriggersCommand::SwitchOn { dag: dag() },
    ] {
        let said: serde_json::Value =
            serde_json::from_str(&triggers(&client, command, &json_output()).await.unwrap())
                .unwrap();
        assert_eq!(said["status"], "applied", "{said}");
    }
}

#[tokio::test]
async fn a_dag_without_a_trigger_says_so_for_each_trigger_command() {
    let client = world(false).await;
    let dag = || "sync".to_owned();
    for command in [
        TriggersCommand::Show { dag: dag() },
        TriggersCommand::SwitchOn { dag: dag() },
    ] {
        let error = triggers(&client, command, &text()).await.unwrap_err();
        assert!(error.to_string().contains("event trigger"), "{error}");
    }
    let error = triggers(&client, TriggersCommand::Restart { dag: dag() }, &text())
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("has no event trigger"),
        "{error}"
    );
    let list = triggers(&client, TriggersCommand::List, &text())
        .await
        .unwrap();
    assert!(!list.contains("sync"), "{list}");
}

#[tokio::test]
async fn a_manual_run_brings_a_given_or_a_stored_event() {
    let client = trigger_world(&["seen"]).await;
    let run = |event: Option<&str>, key: Option<&str>, data: Option<&str>| RunsCommand::Trigger {
        event: event.map(str::to_owned),
        event_name: None,
        event_key: key.map(str::to_owned),
        event_data: data.map(str::to_owned),
        event_at: None,
        dag: "sync".to_owned(),
        planned_for: None,
        params: vec![],
        params_json: None,
    };
    let (out, _) = runs(&client, run(Some("seen"), None, None), &text()).await;
    assert!(out.starts_with("triggered run"), "{out}");
    let (out, _) = runs(&client, run(None, Some("by-hand"), Some("7")), &text()).await;
    assert!(out.starts_with("triggered run"), "{out}");

    let (mut out, mut err) = (Vec::new(), Vec::new());
    let error = run_runs(
        &run(Some("never-seen"), None, None),
        &client,
        &text(),
        &mut out,
        &mut err,
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("no event `never-seen`"),
        "{error}"
    );
    let error = run_runs(&trigger(None), &client, &text(), &mut out, &mut err)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("event"), "{error}");
}

#[test]
fn event_data_is_json_or_a_file_of_it() {
    assert_eq!(given_event_data(None), Ok(None));
    assert_eq!(given_event_data(Some("[1]")), Ok(Some(json!([1]))));
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("event.json");
    std::fs::write(&file, r#"{"a": 1}"#).unwrap();
    assert_eq!(
        given_event_data(Some(&format!("@{}", file.display()))),
        Ok(Some(json!({"a": 1})))
    );
    let error = given_event_data(Some("@/no/such/file.json")).unwrap_err();
    assert!(error.starts_with("--event-data: can't read"), "{error}");
    let error = given_event_data(Some("{not json")).unwrap_err();
    assert!(error.starts_with("--event-data must be JSON"), "{error}");
}

#[tokio::test]
async fn a_triggers_runs_are_listed_and_its_newest_log_followed() {
    // B272: its log was only on the worker's disk.
    let logs = std::sync::Arc::new(GrowingLog {
        answers: std::sync::Mutex::new(
            // The second from 0: the API reads the bytes before a part too, to mask it.
            vec![
                part(9, true, "watching\n"),
                part(15, false, "watching\nfound\n"),
            ]
            .into(),
        ),
        ..GrowingLog::default()
    });
    let trigger = json!({
        "kind": "event",
        "task": {
            "id": "found", "kind": "sensor", "mode": "loop", "arguments": {},
            "settings": {
                "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                "queue": "default", "max_output_size": 1_048_576
            },
            "output_type": {"type": "none"}
        }
    });
    let client = world_of(false, Some(logs.clone()), trigger, &[]).await;
    let dag = || "sync".to_owned();
    let logs_of = |follow| TriggersCommand::Logs {
        dag: dag(),
        run: None,
        follow,
    };
    let error = triggers(&client, logs_of(false), &text())
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "DAG `sync`'s trigger hasn't run yet: no log"
    );
    let db = &client.transport().db;
    let queues = vec![];
    db.register_worker(
        &schedr_db::workers::WorkerRegistration {
            id: &WorkerId::new("w1"),
            incarnation: "i1",
            protocol_version: "1.0",
            schedr_version: "1.0.0",
            queues: &queues,
            slots: 2,
            watcher_slots: 1,
            log_endpoint: "http://w1:8081",
        },
        ts(NOW),
    )
    .await
    .unwrap();
    let instance = "0190a0a0-0000-7000-8000-0000000000a1";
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
    let table = triggers(&client, TriggersCommand::Runs { dag: dag() }, &text())
        .await
        .unwrap();
    assert!(
        table.contains(instance) && table.contains("running"),
        "{table}"
    );
    let shown = triggers(&client, TriggersCommand::Show { dag: dag() }, &text())
        .await
        .unwrap();
    assert!(
        shown.contains(&format!(
            "run: {instance} (its log: schedr triggers logs sync)"
        )),
        "{shown}"
    );
    let printed = triggers(&client, logs_of(true), &text()).await.unwrap();
    assert_eq!(printed, "watching\nfound\n", "followed while it ran");
    assert_eq!(logs.asked_from.lock().unwrap().len(), 2);
}

#[test]
fn a_trigger_a_worker_wouldnt_run_is_marked_not_placed() {
    // DN49: the reason is in `--json` and on its DAG's page; the table says it waits on that.
    let view = |not_placed: Option<&str>| -> TriggerView {
        serde_json::from_value(serde_json::json!({
            "dag_id": "sync", "trigger": "found", "state": "waiting", "worker": null,
            "bookmark": null, "stopped_why": null, "failures": 0, "last_error": null,
            "not_before": null, "started_at": null, "last_event_at": null,
            "last_poked_at": null, "last_restart_at": null, "not_placed": not_placed
        }))
        .unwrap()
    };
    assert_eq!(trigger_row(&view(None))[2], "waiting");
    let refused = view(Some(
        "not placed on w1: extension `spark`: its service is starting",
    ));
    assert_eq!(trigger_row(&refused)[2], "waiting (not placed)");
}

/// DN115: `schedr parcels send` queues a Parcel and prints its ID; `show` prints its state; a
/// deployment without a sender name is refused, saying so.
#[tokio::test]
async fn parcels_are_sent_and_shown_from_the_cli() {
    let cron = json!({"kind": "none"});
    let client = world_configured(false, None, cron.clone(), &[], |mut state| {
        state.messages.sender = Some("prod-us".to_owned());
        state
    })
    .await;
    let send = ParcelsCommand::Send {
        annotations: vec!["trace.id=ab".to_owned()],
        to: Some("acme-eu/prod-eu".to_owned()),
        depot: Some("orders".to_owned()),
        reply_to: None,
        data: Some(r#"{"n": 1}"#.to_owned()),
        key: Some("o-1".to_owned()),
        in_reply_to: None,
        wait_for: None,
    };
    let mut out = Vec::new();
    run_parcels(&send, &client, &text(), &mut out)
        .await
        .unwrap();
    let said = String::from_utf8(out).unwrap();
    assert!(said.starts_with("sent Parcel "), "{said}");
    assert!(
        said.ends_with(" to acme-eu/prod-eu (depot orders)\n"),
        "{said}"
    );
    let id = said.split_whitespace().nth(2).unwrap().to_owned();
    let mut out = Vec::new();
    run_parcels(
        &ParcelsCommand::Show { id: id.clone() },
        &client,
        &text(),
        &mut out,
    )
    .await
    .unwrap();
    let shown = String::from_utf8(out).unwrap();
    assert!(
        shown.contains(&format!("Parcel {id} to acme-eu/prod-eu")),
        "{shown}"
    );
    assert!(shown.contains("state        sending"), "{shown}");
    assert!(shown.contains("key          o-1"), "{shown}");
    assert!(shown.contains("annotation   trace.id=ab"), "{shown}");
    let unnamed = world_configured(false, None, cron, &[], |state| state).await;
    let refused = run_parcels(&send, &unnamed, &text(), &mut Vec::new())
        .await
        .unwrap_err();
    assert!(
        refused.to_string().contains("set `[messages] sender`"),
        "{refused}"
    );
}
