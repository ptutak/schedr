//! A task's panel: its tries, cleanups, memory, output and log, and their downloads.

use super::*;
use schedr_model::RunId;

/// How much of an output the panel shows: its end.
pub const OUTPUT_TAIL: usize = 64 * 1024;

/// How much of a log the panel shows: its end, from a line's start (more when its last line
/// is longer).
pub const LOG_TAIL: usize = 256 * 1024;

/// The most of a log read at once (the API's longest part).
pub(super) const MAX_CHUNK: u64 = schedr_model::logs::MAX_CHUNK;

/// `text`, whole lines of a log's end, kept to its last [`LOG_TAIL`] bytes from a line's
/// start, or to its last line when that one is longer; and whether anything was left out.
pub(crate) fn log_end(text: &str) -> (&str, bool) {
    if text.len() <= LOG_TAIL {
        return (text, false);
    }
    let bytes = text.as_bytes();
    let tail_from = text.len() - LOG_TAIL;
    // The first line starting in the tail, or the last line's start (a newline is one byte:
    // the byte after it starts a character).
    let line_start = bytes[tail_from - 1..]
        .iter()
        .position(|b| *b == b'\n')
        .map(|at| tail_from + at)
        .filter(|at| *at < text.len())
        .or_else(|| {
            bytes[..text.len() - 1]
                .iter()
                .rposition(|b| *b == b'\n')
                .map(|at| at + 1)
        });
    match line_start {
        Some(at) if at > 0 => (&text[at..], true),
        _ => (text, false),
    }
}

/// The panel's tabs, in order.
pub(super) const TABS: [(&str, &str); 5] = [
    ("attempts", "Attempts"),
    ("output", "Output"),
    ("logs", "Logs"),
    ("cleanup", "Cleanup"),
    ("memory", "Memory"),
];

/// A mapped task's panel's tabs (decision 83): its instances, its whole output, and its
/// instances' memory (decision 467).
pub(super) const MAPPED_TABS: [(&str, &str); 3] = [
    ("instances", "Instances"),
    ("output", "Output"),
    ("memory", "Memory"),
];

/// An instance's row in a mapped task's panel.
#[derive(Debug, Clone)]
pub struct InstanceRow {
    /// Its `map_index`.
    pub map_index: i32,
    /// Its state (also its CSS class).
    pub state: String,
    /// `state · outcome`.
    pub status: String,
    /// Attempts made.
    pub tries: u32,
    /// Its panel (htmx).
    pub panel: String,
    /// The run page with its panel open.
    pub href: String,
}

/// A tab of the panel.
#[derive(Debug, Clone)]
pub struct Tab {
    /// Its name in URLs.
    pub key: &'static str,
    /// Its label.
    pub label: &'static str,
    /// The panel with it open (htmx).
    pub panel: String,
    /// The run page with it open.
    pub href: String,
    /// Whether it is the one shown.
    pub open: bool,
}

/// An attempt's row in the panel.
#[derive(Debug, Clone)]
pub struct AttemptRow {
    /// Its try number.
    pub try_number: u32,
    /// How it ended (also its CSS class); `running` while it runs.
    pub status: String,
    /// The worker it ran on.
    pub worker: String,
    /// The run a `TriggerDagOperator`'s attempt started, and its page.
    pub chained: Option<(String, String)>,
    /// `spawn` or `fork`.
    pub start_method: String,
    /// How long it ran.
    pub duration: String,
    /// Its peak memory.
    pub memory: String,
    /// When it started, as people read it.
    pub started_at: String,
    /// The error kind schedr recognised, and the exception's message.
    pub error: String,
    /// The traceback, when there is one.
    pub traceback: String,
    /// The statuses it reported, oldest first, each as its time and its text (decision 513).
    pub statuses: Vec<(String, String)>,
    /// The links it reported: label, URL (http or https).
    pub links: Vec<(String, String)>,
}

impl AttemptRow {
    /// Its latest status, as shown beside it.
    #[must_use]
    pub fn phase(&self) -> &str {
        self.statuses.last().map_or("", |(_, text)| text.as_str())
    }
}

/// A status as one line: its phase, its message, how far along.
pub(super) fn status_text(status: &AttemptStatusView) -> String {
    use std::fmt::Write as _;
    let mut text = status.phase.clone();
    if let Some(message) = &status.message {
        text.push_str(" · ");
        text.push_str(message);
    }
    if let Some(progress) = status.progress {
        let _ = write!(text, " · {:.0}%", progress * 100.0);
    }
    text
}

/// A try in the log tab's picker.
#[derive(Debug, Clone)]
pub struct TryLink {
    /// Its number.
    pub number: u32,
    /// The panel with its log (htmx).
    pub panel: String,
    /// The run page with its log.
    pub href: String,
    /// Whether its log is shown.
    pub open: bool,
}

/// The panel's content for its open tab.
#[derive(Debug, Clone)]
pub enum TabBody {
    /// The attempts, oldest first.
    Attempts(Vec<AttemptRow>),
    /// The output: its outcome, its (end of the) pretty JSON, whether it was cut, its size,
    /// and its download.
    Output {
        /// The outcome.
        outcome: String,
        /// The pretty JSON, or its last [`OUTPUT_TAIL`] bytes.
        text: String,
        /// Whether `text` is only the end.
        cut: bool,
        /// The pretty JSON's size.
        size: String,
        /// The whole value's download.
        download: String,
    },
    /// No output (yet).
    NoOutput,
    /// Its output was deleted by retention (`[retention] outputs`, decision 435).
    OutputDeleted,
    /// A try's log: its end as HTML, whether it was cut, the tries to pick from.
    Log {
        /// The log's (end) as HTML.
        html: String,
        /// Whether only its end is shown.
        cut: bool,
        /// Its size.
        size: String,
        /// Whether the attempt still runs.
        running: bool,
        /// The tries.
        tries: Vec<TryLink>,
        /// While it runs: its tail, where the log continues (23A).
        tail: Option<String>,
        /// Its download, without its `format`.
        download: String,
        /// Whether it holds structured lines: then it downloads as stored (JSON) too.
        structured: bool,
    },
    /// Why there is no log to show.
    NoLog(String),
    /// A mapped task's instances, in order (decision 83).
    Instances(Vec<InstanceRow>),
    /// The cleanup: what ran after each attempt, and the resource the task sets up or
    /// cleans up.
    Cleanup {
        /// The attempts' cleanups, oldest first: only attempts that have one.
        rows: Vec<CleanupRow>,
        /// The resource the task belongs to: what it is, and the other part's task.
        resource: Option<(String, ResourcePart)>,
    },
    /// The peak memory of its last attempts, all runs and instances (decision 467).
    Memory(crate::task_memory::MemoryChart),
}

/// An attempt's cleanup in the panel.
#[derive(Debug, Clone)]
pub struct CleanupRow {
    /// The attempt's try number.
    pub try_number: u32,
    /// How it ended (also its CSS class): `ok`, `failed`, `worker_lost`, `not_needed`, or
    /// `pending` until it has.
    pub result: String,
    /// The tries it made, and the moves to another worker: `2 tries · moved once`.
    pub tries: String,
    /// How long its tries ran.
    pub duration: String,
    /// The error of a failed cleanup.
    pub error: String,
    /// The traceback, when there is one.
    pub traceback: String,
    /// The handles the attempt registered: their type and value (masked).
    pub handles: Vec<(String, String)>,
}

#[derive(Template)]
#[template(path = "task_panel.html")]
pub(super) struct PanelFragment {
    /// Where the panel is read again from when its task changes; empty on the log tab (the log
    /// streams instead).
    pub(super) refresh: String,
    /// The task, or its instance (`fetch[1]`).
    pub(super) task_id: String,
    /// The graph's node for it: the task (its instances share their task's node).
    pub(super) node: String,
    pub(super) status: String,
    pub(super) state: String,
    pub(super) close: String,
    /// The pages' prefix (the dialogs' links).
    pub(super) base: String,
    /// Where the task's actions are posted (`.../cancel`, `.../retry`).
    pub(super) actions: String,
    /// The query after an action's URL: `?map_index=N` for an instance, empty otherwise.
    pub(super) action_query: String,
    /// For an instance: the mapped task's panel, its instances listed (htmx); empty otherwise.
    pub(super) back: String,
    /// See `back`: the run page with it open.
    pub(super) back_href: String,
    /// Whether it can be cancelled: it hasn't ended.
    pub(super) cancellable: bool,
    /// What its Cancel dialog says cancelling does (a resource's cleanup warns of a leftover).
    pub(super) cancel_note: String,
    /// Whether it can be retried: every eligible worker rejected it.
    pub(super) retryable: bool,
    pub(super) tabs: Vec<Tab>,
    pub(super) body: TabBody,
}

/// What cancelling the task does, for its Cancel dialog: a resource's cleanup stops freeing
/// what its setup made (decision 279).
pub(super) fn cancel_note(resources: &[ResourceView], task_id: &str) -> String {
    match resources.iter().find(|r| r.cleanup == task_id) {
        Some(resource) => format!(
            "It stops freeing resource {}: what its setup made may be left behind{}. The run \
             ends cancelled, or failed if a task of it failed.",
            resource.setup,
            if resource.blocking {
                ", and what follows its group is cancelled"
            } else {
                ""
            }
        ),
        None => "Stopped if it runs, cancelled at once if it hasn't started; the tasks \
                 downstream of it are cancelled."
            .to_owned(),
    }
}

/// `GET /d/<deployment>/runs/<run>/tasks/<task>`: a task's panel alone, for htmx; a browser
/// asking for it as a page gets the run page with the panel open.
pub async fn panel<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, run_id, task_id)): Path<(String, RunId, String)>,
    query: Result<Query<RunQuery>, QueryRejection>,
    headers: HeaderMap,
) -> Response {
    let page = ui.page(&headers);
    // Asked for by htmx, every answer is a fragment for the panel, errors too.
    let from_htmx = headers.contains_key("hx-request");
    let failed = |failure: Failure| {
        if from_htmx {
            failure.fragment()
        } else {
            failure.page(&page)
        }
    };
    let query = match query {
        Ok(Query(query)) => query,
        Err(rejection) => return failed(Failure::bad_request(rejection.body_text())),
    };
    let Some(deployment) = ui.deployments.iter().find(|d| d.name == deployment) else {
        return failed(Failure::missing(format!(
            "There is no deployment `{deployment}` here."
        )));
    };
    let run_href = format!(
        "{}/d/{}/runs/{}",
        page.base,
        path_segment(&deployment.name),
        path_segment(run_id.as_str())
    );
    if !from_htmx {
        let mut to = format!("{run_href}?task={}", path_segment(&task_id));
        if let Some(tab) = &query.tab {
            let _ = write!(to, "&tab={}", path_segment(tab));
        }
        if let Some(index) = query.map_index {
            let _ = write!(to, "&map_index={index}");
        }
        return axum::response::Redirect::to(&to).into_response();
    }
    match task_panel(
        &page,
        deployment,
        &run_id,
        &run_href,
        &task_id,
        &query,
        ui.timings.tail_interval,
    )
    .await
    {
        Ok(html) => (
            [(header::CACHE_CONTROL, "no-store")],
            axum::response::Html(html),
        )
            .into_response(),
        Err(failure) => failure.fragment(),
    }
}

/// Why a panel can't be shown: as a page (the run page asked for), or as a banner in the panel
/// (htmx asked for the panel alone; it swaps error answers in too, see `base.html`).
#[derive(Debug)]
pub(super) struct Failure {
    pub(super) status: StatusCode,
    pub(super) title: &'static str,
    pub(super) message: String,
}

impl Failure {
    pub(super) fn missing(message: String) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            title: "Not found",
            message,
        }
    }

    pub(super) fn bad_request(message: String) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            title: "Bad request",
            message,
        }
    }

    pub(super) fn unavailable(deployment: &str, error: &ClientError) -> Self {
        Self {
            status: StatusCode::BAD_GATEWAY,
            title: "Deployment unavailable",
            message: format!("{deployment}: {error}"),
        }
    }

    pub(super) fn page(&self, page: &Page) -> Response {
        crate::pages::error_page(page, self.title, &self.message, self.status)
    }

    pub(super) fn fragment(&self) -> Response {
        let html = format!(
            "<div class=\"banner warning\"><strong>{}</strong>: {}</div>",
            self.title,
            ansi::to_html(&self.message)
        );
        (self.status, axum::response::Html(html)).into_response()
    }
}

/// How a task's state looks; without its DAG (a webserver that can't say) as any task's does.
pub(super) async fn looks_in_panel<T: Transport>(
    client: &Client<T>,
    run_id: &RunId,
    task: &TaskView,
) -> String {
    client
        .run_dag(run_id)
        .await
        .map_or_else(|_| WaitSteps::default(), |dag| WaitSteps::of(&dag))
        .look(task)
}

/// The panel's HTML for `task_id`, or why it can't be shown.
pub(super) async fn task_panel<T: Transport>(
    page: &Page,
    deployment: &Deployment<T>,
    run_id: &RunId,
    run_href: &str,
    task_id: &str,
    query: &RunQuery,
    tail_interval: std::time::Duration,
) -> Result<String, Failure> {
    let client = &deployment.client;
    let missing = || Failure::missing(format!("There is no task `{task_id}` in run `{run_id}`."));
    let detail = client.run(run_id).await.map_err(|error| match error {
        ClientError::Server {
            status: 404 | 400, ..
        } => missing(),
        error => Failure::unavailable(&deployment.name, &error),
    })?;
    let (task, mapped, map_index) = panel_task(&detail.tasks, run_id, task_id, query)?;
    let tabs_shown: &[(&str, &str)] = if mapped && map_index.is_none() {
        &MAPPED_TABS
    } else {
        &TABS
    };
    let tab = query
        .tab
        .as_deref()
        .filter(|t| tabs_shown.iter().any(|(key, _)| key == t))
        .unwrap_or(tabs_shown[0].0);
    let segment = path_segment(task_id);
    let panel_href = format!("{run_href}/tasks/{segment}");
    let instance = map_index.map_or_else(String::new, |i| format!("&map_index={i}"));
    let at = Instance {
        task_id,
        map_index,
        panel_href: &panel_href,
        run_href,
    };
    let body = match tab {
        "instances" => TabBody::Instances(instance_rows(&detail.tasks, &at)),
        "output" => output_tab(deployment, run_id, &at).await?,
        "memory" => memory_tab(page, deployment, detail.run.dag_id.as_str(), task_id).await?,
        "logs" => log_tab(deployment, run_id, &at, query, tail_interval).await?,
        "cleanup" => cleanup_tab(deployment, &detail, &at).await?,
        _ => {
            let attempts = client
                .instance_attempts(run_id, task_id, map_index)
                .await
                .map_err(|error| Failure::unavailable(&deployment.name, &error))?;
            TabBody::Attempts(
                attempts
                    .attempts
                    .iter()
                    .map(|a| attempt_row(page, &deployment.name, a))
                    .collect(),
            )
        }
    };
    let tabs = tabs_shown
        .iter()
        .map(|(key, label)| Tab {
            key,
            label,
            panel: format!("{panel_href}?tab={key}{instance}"),
            href: format!("{run_href}?task={segment}&tab={key}{instance}"),
            open: *key == tab,
        })
        .collect();
    let refresh = match (tab, query.try_number) {
        ("logs", _) => String::new(),
        (tab, _) => format!("{panel_href}?tab={tab}{instance}"),
    };
    let fragment = PanelFragment {
        refresh,
        task_id: map_index.map_or_else(|| task_id.to_owned(), |i| format!("{task_id}[{i}]")),
        node: task_id.to_owned(),
        status: status(task),
        state: looks_in_panel(client, run_id, task).await,
        close: run_href.to_owned(),
        base: page.base.clone(),
        action_query: map_index.map_or_else(String::new, |i| format!("?map_index={i}")),
        back: map_index.map_or_else(String::new, |_| format!("{panel_href}?tab=instances")),
        back_href: map_index.map_or_else(String::new, |_| {
            format!("{run_href}?task={segment}&tab=instances")
        }),
        actions: panel_href.clone(),
        cancellable: !schedr_model::TaskInstanceState::named(&task.state)
            .is_some_and(schedr_model::TaskInstanceState::is_final),
        retryable: task.state == schedr_model::TaskInstanceState::Unschedulable.as_str(),
        cancel_note: cancel_note(&detail.resources, task_id),
        tabs,
        body,
    };
    fragment.render().map_err(|error| Failure {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        title: "Internal error",
        message: format!("the panel couldn't be rendered: {error}"),
    })
}

/// The task (or the instance of a mapped one asked for) whose panel is shown: it, whether
/// the task is mapped, and the instance's `map_index`.
pub(super) fn panel_task<'a>(
    tasks: &'a [TaskView],
    run_id: &RunId,
    task_id: &str,
    query: &RunQuery,
) -> Result<(&'a TaskView, bool, Option<u32>), Failure> {
    let whole = tasks
        .iter()
        .find(|t| t.task_id == task_id && t.map_index == -1)
        .ok_or_else(|| {
            Failure::missing(format!("There is no task `{task_id}` in run `{run_id}`."))
        })?;
    let mapped = whole.instances.is_some();
    let map_index = query.map_index.filter(|_| mapped);
    let task = match map_index {
        Some(index) => tasks
            .iter()
            .find(|t| t.task_id == task_id && i64::from(t.map_index) == i64::from(index))
            .ok_or_else(|| {
                Failure::missing(format!(
                    "Task `{task_id}` of run `{run_id}` has no instance {index}."
                ))
            })?,
        None => whole,
    };
    Ok((task, mapped, map_index))
}

/// A mapped task's instances, as its panel lists them (decision 83).
pub(super) fn instance_rows(tasks: &[TaskView], at: &Instance<'_>) -> Vec<InstanceRow> {
    let segment = path_segment(at.task_id);
    tasks
        .iter()
        .filter(|t| t.task_id == at.task_id && t.map_index >= 0)
        .map(|t| InstanceRow {
            map_index: t.map_index,
            state: t.state.clone(),
            status: status(t),
            tries: t.try_number,
            panel: format!("{}?map_index={}", at.panel_href, t.map_index),
            href: format!("{}?task={segment}&map_index={}", at.run_href, t.map_index),
        })
        .collect()
}

/// Which task (or instance of one) a panel tab is about, and where its links go.
pub(super) struct Instance<'a> {
    pub(super) task_id: &'a str,
    pub(super) map_index: Option<u32>,
    pub(super) panel_href: &'a str,
    pub(super) run_href: &'a str,
}

impl Instance<'_> {
    /// The query naming the instance, after others (`&map_index=N`); empty for none.
    pub(super) fn query(&self) -> String {
        self.map_index
            .map_or_else(String::new, |i| format!("&map_index={i}"))
    }
}

/// The Cleanup tab: its attempts' cleanups, and the resource it belongs to.
pub(super) async fn cleanup_tab<T: Transport>(
    deployment: &Deployment<T>,
    detail: &schedr_api::views::RunDetail,
    at: &Instance<'_>,
) -> Result<TabBody, Failure> {
    let attempts = deployment
        .client
        .instance_attempts(&detail.run.run_id, at.task_id, at.map_index)
        .await
        .map_err(|error| Failure::unavailable(&deployment.name, &error))?;
    Ok(TabBody::Cleanup {
        rows: attempts.attempts.iter().filter_map(cleanup_row).collect(),
        resource: resource_of(&detail.resources, &detail.tasks, at.task_id, at.run_href),
    })
}

/// The Memory tab: the task's last attempts' peaks (decision 467).
pub(super) async fn memory_tab<T: Transport>(
    page: &Page,
    deployment: &Deployment<T>,
    dag_id: &str,
    task_id: &str,
) -> Result<TabBody, Failure> {
    let list = deployment
        .client
        .task_memory(dag_id, task_id)
        .await
        .map_err(|error| Failure::unavailable(&deployment.name, &error))?;
    let runs = format!("{}/d/{}/runs", page.base, path_segment(&deployment.name));
    Ok(TabBody::Memory(crate::task_memory::memory_chart(
        &list,
        &page.zone.clone().unwrap_or(jiff::tz::TimeZone::UTC),
        |run| format!("{runs}/{}", path_segment(run)),
    )))
}

pub(super) async fn output_tab<T: Transport>(
    deployment: &Deployment<T>,
    run_id: &RunId,
    at: &Instance<'_>,
) -> Result<TabBody, Failure> {
    let (task_id, panel_href) = (at.task_id, at.panel_href);
    let output = deployment
        .client
        .instance_output(run_id, task_id, at.map_index)
        .await;
    match output {
        Ok(output) => {
            let pretty = serde_json::to_string_pretty(&output.value).unwrap_or_default();
            let (text, cut) = tail(&pretty, OUTPUT_TAIL);
            Ok(TabBody::Output {
                outcome: output.outcome,
                text: text.to_owned(),
                cut,
                size: bytes(pretty.len() as u64),
                download: format!(
                    "{panel_href}/output.json{}",
                    at.map_index
                        .map_or_else(String::new, |i| format!("?map_index={i}"))
                ),
            })
        }
        Err(ClientError::Server { status: 404, .. }) => Ok(TabBody::NoOutput),
        Err(ClientError::Server { status: 410, .. }) => Ok(TabBody::OutputDeleted),
        Err(error) => Err(Failure::unavailable(&deployment.name, &error)),
    }
}

pub(super) async fn log_tab<T: Transport>(
    deployment: &Deployment<T>,
    run_id: &RunId,
    at: &Instance<'_>,
    query: &RunQuery,
    tail_interval: std::time::Duration,
) -> Result<TabBody, Failure> {
    let (task_id, panel_href, run_href) = (at.task_id, at.panel_href, at.run_href);
    let instance = at.query();
    let client = &deployment.client;
    let attempts = client
        .instance_attempts(run_id, task_id, at.map_index)
        .await
        .map_err(|error| Failure::unavailable(&deployment.name, &error))?
        .attempts;
    let Some(last) = attempts.last().map(|a| a.try_number) else {
        return Ok(TabBody::NoLog("It hasn't been tried yet.".to_owned()));
    };
    let shown = query
        .try_number
        .filter(|n| attempts.iter().any(|a| a.try_number == *n))
        .unwrap_or(last);
    let segment = path_segment(task_id);
    let tries = attempts
        .iter()
        .map(|a| TryLink {
            number: a.try_number,
            panel: format!("{panel_href}?tab=logs&try={}{instance}", a.try_number),
            href: format!(
                "{run_href}?task={segment}&tab=logs&try={}{instance}",
                a.try_number
            ),
            open: a.try_number == shown,
        })
        .collect();
    // The size first (the API's smallest part, 4 bytes), then the end.
    let head = match client
        .instance_log_part(run_id, (task_id, at.map_index), shown, 0, 4)
        .await
    {
        Ok(head) => head,
        Err(ClientError::Server { message, .. }) => return Ok(TabBody::NoLog(message)),
        Err(error) => return Err(Failure::unavailable(&deployment.name, &error)),
    };
    // The last part the API gives (whole lines, so a line up to it is shown), kept to its
    // last LOG_TAIL from a line's start, or its last line when that one is longer.
    let from = head.size.saturating_sub(MAX_CHUNK);
    let part = match client
        .instance_log_part(run_id, (task_id, at.map_index), shown, from, MAX_CHUNK)
        .await
    {
        Ok(part) => part,
        Err(ClientError::Server { message, .. }) => return Ok(TabBody::NoLog(message)),
        Err(error) => return Err(Failure::unavailable(&deployment.name, &error)),
    };
    // Cut or not, it starts at a line: the API starts a part after a cut line's end.
    let (text, trimmed) = log_end(&part.content);
    // Nothing from inside the log: its last line began before the last 1 MiB (where, the
    // panel can't know; the API shows no line from inside it).
    // The style in force at its end carries into the followed part.
    let mut colours = ansi::Converter::default();
    let html = if text.is_empty() && part.from > 0 && part.next >= part.size {
        LONG_LAST_LINE.to_owned()
    } else {
        crate::log_lines::to_html(&mut colours, text)
    };
    let style = match colours.sgr() {
        sgr if sgr.is_empty() => String::new(),
        sgr => format!("&style={}", sgr.replace(';', "%3B")),
    };
    Ok(TabBody::Log {
        // Offered as stored (JSON) only when it holds structured lines (decision 514).
        structured: text
            .lines()
            .any(|l| schedr_model::log_line::LogLine::parse(l).is_some()),
        download: format!("{panel_href}/log.txt?try={shown}{instance}"),
        html,
        cut: part.from > 0 || trimmed,
        size: bytes(part.size),
        running: part.running,
        tries,
        // Followed while it runs, and to its end when it grew past this part and ended
        // between the two reads (B146).
        tail: (part.running || part.next < part.size).then(|| {
            crate::live::tail_reader(
                &format!(
                    "{panel_href}/tail?try={shown}&from={}{instance}{style}",
                    part.next
                ),
                false,
                tail_interval,
            )
        }),
    })
}

/// Which log to download, and how.
#[derive(Debug, Deserialize)]
pub struct LogDownloadQuery {
    /// The try.
    #[serde(rename = "try")]
    pub(super) try_number: u32,
    /// The instance of a mapped task.
    #[serde(default)]
    pub(super) map_index: Option<u32>,
    /// `plain` (structured lines readable, the default) or `json` (as stored).
    #[serde(default)]
    pub(super) format: Option<String>,
}

/// `GET /d/<deployment>/runs/<run>/tasks/<task>/log.txt?try=&format=`: a try's whole log
/// (decision 514), read part by part as it is sent; `plain` renders its structured lines
/// readable, `json` gives it as stored.
pub async fn log_download<T: Transport + Send + Sync + 'static>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, run_id, task_id)): Path<(String, RunId, String)>,
    query: Result<Query<LogDownloadQuery>, QueryRejection>,
    headers: HeaderMap,
) -> Response {
    let page = ui.page(&headers);
    let query = match query {
        Ok(Query(query)) => query,
        Err(rejection) => return bad_request_page(&page, &rejection.body_text()),
    };
    let plain = match query.format.as_deref() {
        None | Some("plain") => true,
        Some("json") => false,
        Some(other) => {
            return bad_request_page(&page, &format!("`format` is plain or json, not `{other}`"));
        }
    };
    let Some(index) = ui.deployments.iter().position(|d| d.name == deployment) else {
        return no_deployment(&page, &deployment);
    };
    // The whole log, masked line by line by the webserver (Codex's review of M5.2i5: read in
    // the view's parts, a line longer than one was cut). Not there: a page, not an empty file.
    let file = ui.deployments[index]
        .client
        .instance_log_file(&run_id, (&task_id, query.map_index), query.try_number)
        .await;
    let chunks = match file {
        Ok(chunks) => chunks,
        Err(ClientError::Server {
            status: 404 | 400,
            message,
        }) => return not_found_page(&page, &message),
        Err(error) => return unavailable_page(&page, &deployment, &error),
    };
    let name = task_id_file_name(&format!("{task_id}-try{}", query.try_number));
    // Whole characters, and with `plain` whole lines rendered (see `Download`).
    let body = futures_util::stream::unfold(
        (chunks, crate::log_lines::Download::new(plain), false),
        |(mut chunks, mut download, done)| async move {
            if done {
                return None;
            }
            match chunks.next().await {
                Some(Ok(bytes)) => {
                    let text = download.take(&bytes, false);
                    Some((Ok::<_, std::io::Error>(text), (chunks, download, false)))
                }
                Some(Err(error)) => Some((
                    Err(std::io::Error::other(error.to_string())),
                    (chunks, download, true),
                )),
                None => {
                    let text = download.take(&[], true);
                    Some((Ok(text), (chunks, download, true)))
                }
            }
        },
    );
    (
        [
            (header::CONTENT_TYPE, "text/plain; charset=utf-8".to_owned()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{name}.log\""),
            ),
        ],
        axum::body::Body::from_stream(body),
    )
        .into_response()
}

/// A name for a downloaded file: its letters, digits, `-`, `_` and `.`, the rest as `_`.
pub(super) fn task_id_file_name(text: &str) -> String {
    text.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || "-_.".contains(c) {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// `GET /d/<deployment>/runs/<run>/tasks/<task>/output.json`: the whole output, to download.
pub async fn output_download<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, run_id, task_id)): Path<(String, RunId, String)>,
    query: Result<Query<RunQuery>, QueryRejection>,
    headers: HeaderMap,
) -> Response {
    let page = ui.page(&headers);
    let map_index = match query {
        Ok(Query(query)) => query.map_index,
        Err(rejection) => return bad_request_page(&page, &rejection.body_text()),
    };
    let Some(deployment) = ui.deployments.iter().find(|d| d.name == deployment) else {
        return no_deployment(&page, &deployment);
    };
    let output = deployment
        .client
        .instance_output(&run_id, &task_id, map_index)
        .await;
    match output {
        Ok(output) => {
            let body = serde_json::to_string_pretty(&output.value).unwrap_or_default();
            let name = task_id_file_name(&task_id);
            (
                [
                    (header::CONTENT_TYPE, "application/json".to_owned()),
                    (
                        header::CONTENT_DISPOSITION,
                        format!("attachment; filename=\"{name}.json\""),
                    ),
                ],
                body,
            )
                .into_response()
        }
        Err(ClientError::Server {
            status: 404 | 400, ..
        }) => not_found_page(
            &page,
            &format!("`{task_id}` has no output in run `{run_id}`."),
        ),
        Err(ClientError::Server { status: 410, .. }) => not_found_page(
            &page,
            &format!("The output of `{task_id}` in run `{run_id}` was deleted by retention."),
        ),
        Err(error) => unavailable_page(&page, &deployment.name, &error),
    }
}

pub(super) fn attempt_row(page: &Page, deployment: &str, attempt: &AttemptView) -> AttemptRow {
    let summary = attempt.error_summary.as_ref();
    let exception = summary
        .and_then(|s| {
            let kind = s["exception"].as_str().or_else(|| s["type"].as_str())?;
            let message = s["message"].as_str().unwrap_or_default();
            Some(if message.is_empty() {
                kind.to_owned()
            } else {
                format!("{kind}: {message}")
            })
        })
        .unwrap_or_default();
    let error = match (attempt.error_kind.as_deref(), exception.is_empty()) {
        (Some(kind), true) => kind.to_owned(),
        (Some(kind), false) => format!("{kind} · {exception}"),
        (None, _) => exception,
    };
    AttemptRow {
        try_number: attempt.try_number,
        status: attempt
            .status
            .clone()
            .unwrap_or_else(|| "running".to_owned()),
        worker: attempt
            .worker_id
            .as_ref()
            .map_or_else(String::new, ToString::to_string),
        chained: attempt
            .chained_run_id
            .as_ref()
            .map(|run| (run.to_string(), run_href_of(page, deployment, run))),
        start_method: attempt.start_method.clone().unwrap_or_default(),
        duration: attempt.duration_ms.map(duration).unwrap_or_default(),
        memory: attempt.peak_memory_bytes.map(bytes).unwrap_or_default(),
        started_at: attempt
            .started_at
            .map(|t| page.narrow_time(&t))
            .unwrap_or_default(),
        // Masked again here (an older webserver didn't): a message may quote an address.
        error: schedr_config::masked::mask_text(&error),
        traceback: schedr_config::masked::mask_text(
            summary
                .and_then(|s| s["traceback"].as_str())
                .unwrap_or_default(),
        ),
        statuses: attempt
            .statuses
            .iter()
            .map(|s| (page.narrow_time(&s.at), status_text(s)))
            .collect(),
        links: attempt
            .links
            .iter()
            .filter(|l| schedr_model::extension::link_url_allowed(&l.url))
            .map(|l| (l.label.clone(), l.url.clone()))
            .collect(),
    }
}

/// What a task is to a resource: `sets up` or `cleans up`, with the resource's other part.
pub(super) fn resource_of(
    resources: &[ResourceView],
    tasks: &[TaskView],
    task_id: &str,
    run_href: &str,
) -> Option<(String, ResourcePart)> {
    resources.iter().find_map(|r| {
        let row = || resource_row(run_href, r, tasks);
        if r.setup == task_id {
            Some((
                format!("It sets up resource {}; its cleanup is", r.setup),
                row().cleanup,
            ))
        } else if r.cleanup == task_id {
            Some((
                format!("It cleans up resource {}, set up by", r.setup),
                row().setup,
            ))
        } else {
            None
        }
    })
}

/// An attempt's cleanup row; none for an attempt without one.
pub(super) fn cleanup_row(attempt: &AttemptView) -> Option<CleanupRow> {
    let cleanup: &CleanupView = attempt.cleanup.as_ref()?;
    let mut tries = match cleanup.tries {
        Some(1) => "1 try".to_owned(),
        Some(n) => format!("{n} tries"),
        None => String::new(),
    };
    if cleanup.moves > 0 {
        let moved = match cleanup.moves {
            1 => "moved once".to_owned(),
            n => format!("moved {n} times"),
        };
        tries = if tries.is_empty() {
            moved
        } else {
            format!("{tries} · {moved}")
        };
    }
    let summary = cleanup.error_summary.as_ref();
    let exception = summary
        .and_then(|s| {
            let kind = s["exception"].as_str()?;
            let message = s["message"].as_str().unwrap_or_default();
            Some(if message.is_empty() {
                kind.to_owned()
            } else {
                format!("{kind}: {message}")
            })
        })
        .unwrap_or_default();
    let error = match (cleanup.error_kind.as_deref(), exception.is_empty()) {
        (Some(kind), true) => kind.to_owned(),
        (Some(kind), false) => format!("{kind} · {exception}"),
        (None, _) => exception,
    };
    Some(CleanupRow {
        try_number: attempt.try_number,
        result: cleanup
            .result
            .clone()
            .unwrap_or_else(|| "pending".to_owned()),
        tries,
        duration: cleanup.duration_ms.map(duration).unwrap_or_default(),
        // Masked again here, as the attempts' errors.
        error: schedr_config::masked::mask_text(&error),
        traceback: schedr_config::masked::mask_text(
            summary
                .and_then(|s| s["traceback"].as_str())
                .unwrap_or_default(),
        ),
        handles: cleanup
            .handles
            .iter()
            .map(|h| {
                let kind = h["handle_type"].as_str().unwrap_or("?").to_owned();
                let mut value = h["value"].clone();
                schedr_config::masked::mask_data(&mut value);
                (kind, value.to_string())
            })
            .collect(),
    })
}
