//! Actions (M3.4): pause and unpause a DAG, trigger a run, cancel a run or a task, retry a
//! task, drain and resume a worker, create and cancel a backfill (M4.12b). Each is a POST
//! from a confirmation dialog of our own (35A), sent on as the API's command; the answer is a
//! fragment showing the command, which reads it
//! again every second until the master has decided (applied, or rejected with its reason).
//!
//! A POST is taken only from the UI's own pages (24A): `Sec-Fetch-Site: same-origin` (or
//! `none`, typed by the user), or, from a browser that doesn't send it, an `Origin` whose host
//! is the request's (`X-Forwarded-Host` behind a proxy). Anything else is refused (403), so
//! another site can't make a visitor's browser act.

use schedr_model::{RunId, WorkerId};
use std::sync::Arc;

use askama::Template;
use axum::Form;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use schedr_api::views::{BackfillRequest, CommandView, TriggerRequest};
use schedr_client::times::{parse_for, parse_time_flag};
use schedr_client::{Client, ClientError, TaskAction, Transport, WorkerAction, path_segment};
use serde::Deserialize;

use crate::page::Page;
use crate::{Deployment, Ui, params_form};

/// How often a pending command's fragment reads it again, in milliseconds.
pub const POLL_MS: u32 = 1_000;

/// A command, as its fragment shows it.
#[derive(Template)]
#[template(path = "command.html")]
struct CommandFragment {
    /// What was asked, as people say it ("Pause sync").
    what: String,
    /// `pending`, `applied` or `rejected`; `failed` when it wasn't stored (refused, or not
    /// sent); `unknown` when no answer said whether it was.
    status: String,
    /// The master's reason for a rejection, or why it couldn't be sent.
    reason: String,
    /// Where to read it again while it is pending; empty once decided.
    poll: String,
    /// A link the result points to (a triggered run's page), with its label.
    link: Option<(String, String)>,
    /// What the result says, after the link (a backfill's counts); empty for most.
    note: String,
    poll_ms: u32,
    /// The command's ID, whatever its state; empty when it couldn't be sent.
    command_id: String,
}

/// Whether a POST comes from the UI's own pages (see the module documentation): a browser
/// must say so.
#[must_use]
pub fn same_origin(headers: &HeaderMap) -> bool {
    schedr_api::auth::browser_same_origin(headers) == Some(true)
}

/// Refuses POSTs from elsewhere (a layer on the UI's router).
pub async fn guard(request: axum::extract::Request, next: axum::middleware::Next) -> Response {
    if request.method() == Method::POST && !same_origin(request.headers()) {
        return (
            StatusCode::FORBIDDEN,
            Html(
                "<div class=\"banner warning\"><strong>Refused</strong>: actions are taken \
                  only from schedr's own pages.</div>",
            ),
        )
            .into_response();
    }
    next.run(request).await
}

/// The trigger dialog's moment, as its preview (`/time`) reads it.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct TriggerForm {
    /// The moment the run is for (`--for`'s forms); empty: now.
    #[serde(default, rename = "for")]
    pub planned_for: String,
}

/// The pause dialog's form.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct PauseForm {
    /// `on` (a checked box): also cancel its queued and running runs.
    #[serde(default)]
    pub cancel_runs: Option<String>,
}

/// `POST /d/<deployment>/dags/<dag>/pause`.
pub async fn pause<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, dag_id)): Path<(String, String)>,
    headers: HeaderMap,
    Form(form): Form<PauseForm>,
) -> Response {
    let cancel_runs = form.cancel_runs.is_some();
    let what = if cancel_runs {
        format!("Pause {dag_id} and cancel its runs")
    } else {
        format!("Pause {dag_id}")
    };
    let pause = Action::Pause {
        dag_id: &dag_id,
        paused: true,
        cancel_runs,
    };
    act(&ui, &headers, &deployment, what, pause).await
}

/// `POST /d/<deployment>/dags/<dag>/unpause`.
pub async fn unpause<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, dag_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    act(
        &ui,
        &headers,
        &deployment,
        format!("Unpause {dag_id}"),
        Action::Pause {
            dag_id: &dag_id,
            paused: false,
            cancel_runs: false,
        },
    )
    .await
}

/// `POST /d/<deployment>/dags/<dag>/trigger`: the form's `for` (the moment the run is for,
/// `--for`'s forms; empty: now) and its run parameters (see [`crate::params_form`]), read
/// against the DAG's current fields.
pub async fn trigger<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, dag_id)): Path<(String, String)>,
    headers: HeaderMap,
    Form(form): Form<Vec<(String, String)>>,
) -> Response {
    let what = format!("Trigger {dag_id}");
    let text = form
        .iter()
        .find(|(k, _)| k == "for")
        .map_or("", |(_, v)| v.trim());
    let planned_for = if text.is_empty() {
        None
    } else {
        match parse_for(text) {
            Ok(at) => Some(at.at),
            Err(message) => return not_sent(what, &message),
        }
    };
    // Not sent, but not definite either: an earlier send under this action's key may have
    // been stored (its answer lost), and the browser must keep the key for the next try, or
    // that try would trigger a second run (B140).
    let field = |name: &str| {
        form.iter()
            .find(|(k, _)| k == name)
            .map_or("", |(_, v)| v.trim())
    };
    let event_key = Some(field("event_key"))
        .filter(|key| !key.is_empty())
        .map(str::to_owned);
    let event_data = match field("event_data") {
        "" => None,
        data => match serde_json::from_str(data) {
            Ok(data) => Some(data),
            Err(error) => {
                return not_sent(what, &format!("the event's data isn't JSON: {error}"));
            }
        },
    };
    let mut params = None;
    if form.iter().any(|(k, _)| k == "params")
        && let Some(at) = ui.deployments.iter().find(|d| d.name == deployment)
    {
        let fields = match at.client.dag(&dag_id).await {
            Ok(dag) => dag.params,
            Err(error) => return not_sent(what, &error.to_string()),
        };
        params = match params_form::values(&fields, &form) {
            Ok(values) => values,
            Err(message) => return not_sent(what, &message),
        };
    }
    let request = TriggerRequest {
        planned_for,
        params,
        event_key,
        event_data,
        event: None,
        event_name: None,
        event_at: None,
    };
    act(
        &ui,
        &headers,
        &deployment,
        what,
        Action::Trigger {
            dag_id: &dag_id,
            request: &request,
        },
    )
    .await
}

/// `POST /d/<deployment>/dags/<dag>/backfill` (decisions 363, 403): the form's `from` and `to`
/// (`--for`'s forms; `to` empty: now), `all` and `dry_run` (checked boxes) and its run
/// parameters, read as the trigger's are.
pub async fn backfill<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, dag_id)): Path<(String, String)>,
    headers: HeaderMap,
    Form(form): Form<Vec<(String, String)>>,
) -> Response {
    let what = format!("Backfill {dag_id}");
    let field = |name: &str| {
        form.iter()
            .find(|(k, _)| k == name)
            .map_or("", |(_, v)| v.trim())
    };
    let from = match parse_time_flag("--from", field("from")) {
        Ok(at) => at.at,
        Err(_) if field("from").is_empty() => {
            return not_sent(what, "give the range's first moment (From)");
        }
        Err(message) => return not_sent(what, &message),
    };
    let to = match field("to") {
        "" => None,
        text => match parse_time_flag("--to", text) {
            Ok(at) => Some(at.at),
            Err(message) => return not_sent(what, &message),
        },
    };
    let mut params = None;
    if form.iter().any(|(k, _)| k == "params")
        && let Some(at) = ui.deployments.iter().find(|d| d.name == deployment)
    {
        let fields = match at.client.dag(&dag_id).await {
            Ok(dag) => dag.params,
            Err(error) => return not_sent(what, &error.to_string()),
        };
        params = match params_form::values(&fields, &form) {
            Ok(values) => values,
            Err(message) => return not_sent(what, &message),
        };
    }
    let request = BackfillRequest {
        from,
        to,
        all: !field("all").is_empty(),
        params,
        dry_run: !field("dry_run").is_empty(),
    };
    let what = if request.dry_run {
        format!("Count a backfill of {dag_id}")
    } else {
        what
    };
    act(
        &ui,
        &headers,
        &deployment,
        what,
        Action::Backfill {
            dag_id: &dag_id,
            request: &request,
        },
    )
    .await
}

/// `POST /d/<deployment>/backfills/<backfill>/cancel` (decision 402).
pub async fn cancel_backfill<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, backfill_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    act(
        &ui,
        &headers,
        &deployment,
        format!("Cancel backfill {backfill_id}"),
        Action::CancelBackfill {
            backfill_id: &backfill_id,
        },
    )
    .await
}

/// `POST /d/<deployment>/runs/<run>/cancel`.
pub async fn cancel_run<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, run_id)): Path<(String, RunId)>,
    headers: HeaderMap,
) -> Response {
    act(
        &ui,
        &headers,
        &deployment,
        format!("Cancel run {run_id}"),
        Action::CancelRun { run_id: &run_id },
    )
    .await
}

/// Which instance of a mapped task an action is about (decision 82).
#[derive(Debug, Default, serde::Deserialize)]
pub struct Instance {
    /// The instance, from 0; none: the whole task.
    map_index: Option<u32>,
}

/// `POST /d/<deployment>/runs/<run>/tasks/<task>/cancel` or `.../retry`, with
/// `?map_index=N` for one instance of a mapped task.
pub async fn task<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, run_id, task_id, action)): Path<(String, RunId, String, String)>,
    Query(instance): Query<Instance>,
    headers: HeaderMap,
) -> Response {
    let (action, verb) = match action.as_str() {
        "cancel" => (TaskAction::Cancel, "Cancel"),
        "retry" => (TaskAction::Retry, "Retry"),
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    act(
        &ui,
        &headers,
        &deployment,
        match instance.map_index {
            Some(i) => format!("{verb} task {task_id}[{i}]"),
            None => format!("{verb} task {task_id}"),
        },
        Action::Task {
            run_id: &run_id,
            task: (&task_id, instance.map_index),
            action,
        },
    )
    .await
}

/// `POST /d/<deployment>/dags/<dag>/trigger/restart`.
pub async fn restart_trigger<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, dag_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    act(
        &ui,
        &headers,
        &deployment,
        format!("Restart the trigger of {dag_id}"),
        Action::RestartTrigger { dag_id: &dag_id },
    )
    .await
}

/// `POST /d/<deployment>/dags/<dag>/trigger/skip`.
pub async fn skip_trigger_run<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, dag_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    act(
        &ui,
        &headers,
        &deployment,
        format!("Skip the run the trigger of {dag_id} is called for"),
        Action::SkipTriggerRun { dag_id: &dag_id },
    )
    .await
}

/// `POST /d/<deployment>/dags/<dag>/trigger/run-event`: the form's `key`, of an event it found.
pub async fn run_event<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, dag_id)): Path<(String, String)>,
    headers: HeaderMap,
    Query(query): Query<RunEventQuery>,
) -> Response {
    let request = TriggerRequest {
        event: Some(query.key.clone()),
        ..TriggerRequest::default()
    };
    act(
        &ui,
        &headers,
        &deployment,
        format!("Run {dag_id} again for event {}", query.key),
        Action::Trigger {
            dag_id: &dag_id,
            request: &request,
        },
    )
    .await
}

/// Which event to run again.
#[derive(Debug, Deserialize)]
pub struct RunEventQuery {
    key: String,
}

/// `POST /d/<deployment>/dags/<dag>/sensors/<sensor>/switch-on`.
pub async fn switch_on<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, dag_id, sensor)): Path<(String, String, String)>,
    headers: HeaderMap,
) -> Response {
    act(
        &ui,
        &headers,
        &deployment,
        format!("Switch on {sensor} of {dag_id}"),
        Action::SwitchOn {
            dag_id: &dag_id,
            sensor: &sensor,
        },
    )
    .await
}

/// `POST /d/<deployment>/workers/<worker>/drain` or `.../resume`.
pub async fn worker<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, worker_id, action)): Path<(String, WorkerId, String)>,
    headers: HeaderMap,
) -> Response {
    let (action, verb) = match action.as_str() {
        "drain" => (WorkerAction::Drain, "Drain"),
        "resume" => (WorkerAction::Resume, "Resume"),
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    act(
        &ui,
        &headers,
        &deployment,
        format!("{verb} worker {worker_id}"),
        Action::Worker {
            worker_id: &worker_id,
            action,
        },
    )
    .await
}

/// The command polled: `GET /d/<deployment>/commands/<command>?what=`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct PollQuery {
    /// What was asked, as the fragment says it.
    #[serde(default)]
    pub what: String,
}

/// `GET /d/<deployment>/commands/<command>`: the command's fragment, as it stands now.
pub async fn command<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, command_id)): Path<(String, String)>,
    Query(query): Query<PollQuery>,
    headers: HeaderMap,
) -> Response {
    let page = ui.page(&headers);
    let Some(deployment) = ui.deployments.iter().find(|d| d.name == deployment) else {
        return failed(
            query.what,
            &format!("There is no deployment `{deployment}` here."),
        );
    };
    match deployment.client.command(&command_id).await {
        Ok(command) => shown(&page, deployment, query.what, &command),
        // Sent and accepted: it may well be applied. Said, and read again (never "not sent",
        // which would invite sending it twice).
        Err(error) => fragment(&CommandFragment {
            poll: poll_url(&page, deployment, &command_id, &query.what),
            what: query.what,
            status: "pending".to_owned(),
            reason: format!("can't read it now ({error}); trying again"),
            link: None,
            note: String::new(),
            poll_ms: POLL_MS,
            command_id,
        }),
    }
}

/// `GET /time?for=`: the moment a trigger's "for" names, in UTC and the browser's zone, or why
/// it can't be read (the dialog shows it as it is typed).
pub async fn time(Query(form): Query<TriggerForm>, headers: HeaderMap) -> Html<String> {
    let page = Page::new(&headers, false);
    let text = form.planned_for.trim();
    Html(if text.is_empty() {
        "Now.".to_owned()
    } else {
        match parse_for(text) {
            Ok(at) => {
                let note = at.warning.map_or("", |_| " (no offset given: read as UTC)");
                escape(&format!("{}{note}", page.time(&at.at)))
            }
            Err(message) => format!("<span class=\"error\">{}</span>", escape(&message)),
        }
    })
}

/// Sends a command to `deployment` with `send` and answers with its fragment.
async fn act<T: Transport>(
    ui: &Arc<Ui<T>>,
    headers: &HeaderMap,
    deployment: &str,
    what: String,
    action: Action<'_>,
) -> Response {
    let Some(deployment) = ui.deployments.iter().find(|d| d.name == deployment) else {
        return failed(
            what,
            &format!("There is no deployment `{deployment}` here."),
        );
    };
    // The browser's key for this action (kept until an answer says whether it arrived), or a
    // new one: sent again under it while no answer comes, it is stored once (B140).
    let key = headers
        .get("idempotency-key")
        .and_then(|k| k.to_str().ok())
        .filter(|k| !k.is_empty())
        .map_or_else(schedr_client::new_command_key, str::to_owned);
    match deployment
        .client
        .submit(key, || action.send(&deployment.client))
        .await
    {
        Ok(command) => shown(&Page::new(headers, false), deployment, what, &command),
        // The webserver answered: it refused the command, nothing stored.
        Err(error @ ClientError::Server { status, .. }) if status < 500 => {
            failed(what, &error.to_string())
        }
        // No try made a connection: nothing was sent (B215), so "not sent", and why.
        Err(error @ ClientError::Unreachable { .. }) => {
            failed(what, &format!("{error}; the command wasn't sent"))
        }
        // No answer, or the server failed: it may have been stored (never "not sent", which
        // would invite sending it twice). The browser keeps its key, so sending it again
        // from this page gives the one stored, if it was.
        Err(error) => fragment(&CommandFragment {
            what,
            status: "unknown".to_owned(),
            reason: error.to_string(),
            poll: String::new(),
            link: None,
            note: String::new(),
            poll_ms: POLL_MS,
            command_id: String::new(),
        }),
    }
}

/// A command an action sends.
#[derive(Debug, Clone, Copy)]
enum Action<'a> {
    Pause {
        dag_id: &'a str,
        paused: bool,
        cancel_runs: bool,
    },
    Trigger {
        dag_id: &'a str,
        request: &'a TriggerRequest,
    },
    RestartTrigger {
        dag_id: &'a str,
    },
    SkipTriggerRun {
        dag_id: &'a str,
    },
    CancelRun {
        run_id: &'a RunId,
    },
    Backfill {
        dag_id: &'a str,
        request: &'a BackfillRequest,
    },
    CancelBackfill {
        backfill_id: &'a str,
    },
    Task {
        run_id: &'a RunId,
        task: (&'a str, Option<u32>),
        action: TaskAction,
    },
    Worker {
        worker_id: &'a WorkerId,
        action: WorkerAction,
    },
    SwitchOn {
        dag_id: &'a str,
        sensor: &'a str,
    },
}

impl Action<'_> {
    /// Sends it with `client` (once: [`Client::submit`] sends it again under its key).
    async fn send<T: Transport>(self, client: &Client<T>) -> Result<CommandView, ClientError> {
        match self {
            Self::Pause {
                dag_id,
                paused,
                cancel_runs,
            } => client.set_paused(dag_id, paused, cancel_runs).await,
            Self::Trigger { dag_id, request } => client.trigger_with(dag_id, request).await,
            Self::RestartTrigger { dag_id } => client.restart_trigger(dag_id).await,
            Self::SkipTriggerRun { dag_id } => client.skip_trigger_run(dag_id).await,
            Self::CancelRun { run_id } => client.cancel(run_id).await,
            Self::Backfill { dag_id, request } => client.backfill(dag_id, request).await,
            Self::CancelBackfill { backfill_id } => client.cancel_backfill(backfill_id).await,
            Self::Task {
                run_id,
                task,
                action,
            } => client.task_action(run_id, task, action).await,
            Self::Worker { worker_id, action } => client.worker_action(worker_id, action).await,
            Self::SwitchOn { dag_id, sensor } => client.switch_on_sensor(dag_id, sensor).await,
        }
    }
}

/// `command`'s fragment: still pending, it reads itself again.
fn shown<T>(
    page: &Page,
    deployment: &Deployment<T>,
    what: String,
    command: &CommandView,
) -> Response {
    let poll = if command.status == "pending" {
        poll_url(page, deployment, &command.command_id, &what)
    } else {
        String::new()
    };
    let link = command
        .result
        .as_ref()
        .and_then(|r| r["run_id"].as_str())
        .filter(|_| command.status == "applied" && command.kind == "trigger_run")
        .map(|run_id| {
            (
                format!(
                    "{}/d/{}/runs/{}",
                    page.base,
                    path_segment(&deployment.name),
                    path_segment(run_id)
                ),
                format!("run {run_id}"),
            )
        });
    let note = command
        .result
        .as_ref()
        .filter(|_| command.status == "applied" && command.kind == "backfill")
        .map(backfill_note)
        .unwrap_or_default();
    definite(fragment(&CommandFragment {
        what,
        status: command.status.clone(),
        reason: command.reason.clone().unwrap_or_default(),
        poll,
        link,
        note,
        poll_ms: POLL_MS,
        command_id: command.command_id.clone(),
    }))
}

/// A backfill's result as people read it: `4 fire time(s), 1 skipped, 3 run(s) created`.
fn backfill_note(result: &serde_json::Value) -> String {
    let count = |key: &str| result[key].as_u64().unwrap_or(0);
    let (times, created, skipped) = (count("fire_times"), count("created"), count("skipped"));
    if result["dry_run"] == true {
        format!("{times} fire time(s), {skipped} skipped: would create {created} run(s)")
    } else if created == 0 {
        format!(
            "nothing to do: each of the {times} fire time(s) has a successful, queued or running run"
        )
    } else {
        format!("{times} fire time(s), {skipped} skipped, {created} run(s) created")
    }
}

/// Where a pending command's fragment reads it again.
fn poll_url<T>(page: &Page, deployment: &Deployment<T>, command_id: &str, what: &str) -> String {
    format!(
        "{}/d/{}/commands/{}?what={}",
        page.base,
        path_segment(&deployment.name),
        path_segment(command_id),
        path_segment(what)
    )
}

/// A command not sent this time, its key kept by the browser (see [`trigger`]).
fn not_sent(what: String, reason: &str) -> Response {
    fragment(&CommandFragment {
        what,
        status: "failed".to_owned(),
        reason: reason.to_owned(),
        poll: String::new(),
        link: None,
        note: String::new(),
        poll_ms: POLL_MS,
        command_id: String::new(),
    })
}

/// A command that couldn't be sent.
fn failed(what: String, reason: &str) -> Response {
    definite(fragment(&CommandFragment {
        what,
        status: "failed".to_owned(),
        reason: reason.to_owned(),
        poll: String::new(),
        link: None,
        note: String::new(),
        poll_ms: POLL_MS,
        command_id: String::new(),
    }))
}

/// The header marking an action's answer as definite: the command was stored (its status
/// shown), or surely not. Only this drops the browser's key for the action (`schedrAnswered`
/// in `base.html`): any other answer (the UI's "may have arrived", a proxy's error page, a
/// fragment the UI failed to render) keeps it, so sending the action again from the page gives
/// the command stored, if it was (B140).
pub const ANSWER_HEADER: &str = "schedr-command-answer";

/// `response` marked as a definite answer ([`ANSWER_HEADER`]), if it is one the UI rendered.
pub(crate) fn definite(mut response: Response) -> Response {
    if response.status().is_success() {
        response.headers_mut().insert(
            header::HeaderName::from_static(ANSWER_HEADER),
            header::HeaderValue::from_static("definite"),
        );
    }
    response
}

fn fragment(template: &CommandFragment) -> Response {
    match template.render() {
        Ok(html) => ([(header::CACHE_CONTROL, "no-store")], Html(html)).into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("the fragment couldn't be rendered: {error}"),
        )
            .into_response(),
    }
}

/// `text` HTML-escaped.
fn escape(text: &str) -> String {
    crate::ansi::to_html(text)
}
