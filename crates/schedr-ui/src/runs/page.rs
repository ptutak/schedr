//! A run's page: its tasks, resources, commands, Parcels and timeline.

use super::*;
use schedr_model::RunId;

/// A task's row in the run's table.
#[derive(Debug, Clone)]
pub struct TaskRow {
    /// Its ID as shown: with its instance count for a mapped task (`fetch ×3`).
    pub label: String,
    /// Its panel (the run page with it open).
    pub href: String,
    /// Its panel alone (htmx).
    pub panel: String,
    /// How its state looks (its CSS classes).
    pub look: String,
    /// `state · outcome`, the outcome only when it says something.
    pub status: String,
    /// Attempts made.
    pub tries: u32,
    /// Why it waits or can't be scheduled.
    pub reason: String,
    /// When it last changed, as people read it.
    pub updated_at: String,
}

/// A command about the run.
#[derive(Debug, Clone)]
pub struct CommandRow {
    /// When it was asked for, as people read it.
    pub requested_at: String,
    /// Who asked.
    pub requested_by: String,
    /// What (`trigger_run`, `cancel_task`, ...).
    pub kind: String,
    /// `pending`, `applied` or `rejected` (also its CSS class).
    pub status: String,
    /// The master's reason for a rejection.
    pub reason: String,
}

#[derive(Template)]
#[template(path = "run.html")]
pub(super) struct RunPage {
    pub(super) page: Page,
    /// The run's page (its actions are posted under it).
    pub(super) run_href: String,
    pub(super) deployment: String,
    pub(super) several: bool,
    pub(super) dag_href: String,
    pub(super) runs_href: String,
    pub(super) run: RunView,
    /// Its kind as people read it ([`RunView::kind_label`]).
    pub(super) kind: String,
    pub(super) planned_for: String,
    pub(super) triggered_at: String,
    /// The page of the run that started it (a `chained` run); empty for another.
    pub(super) parent_href: String,
    pub(super) started_at: String,
    pub(super) ended_at: String,
    /// Why a `success` is yellow (decision 309), as people read it; empty if it isn't.
    pub(super) late: String,
    pub(super) summary: String,
    pub(super) code_hashes: Vec<String>,
    /// The run's parameters, each name with its value as given (masked, decision 134).
    pub(super) params: Vec<(String, String)>,
    pub(super) graph: Graph,
    pub(super) tasks: Vec<TaskRow>,
    pub(super) resources: Vec<ResourceRow>,
    /// The Parcels it sent, with their receipts and hints (decision 549).
    pub(super) parcels: Vec<ParcelRow>,
    pub(super) commands: Vec<CommandRow>,
    /// What the master did about the run and why (M5.3k), newest first.
    pub(super) timeline: TimelineSection,
    /// The open panel's HTML (rendered by [`PanelFragment`]), empty when none is open.
    ///
    /// [`PanelFragment`]: super::panel::PanelFragment
    pub(super) panel: String,
}

/// A run's parameters as shown: masked again (the webserver did, decision 134), a text as
/// it is, any other value as JSON.
pub(super) fn shown_params(mut params: serde_json::Value) -> Vec<(String, String)> {
    schedr_config::masked::mask_data(&mut params);
    params
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, value)| {
            let shown = match value {
                serde_json::Value::String(text) => text.clone(),
                other => other.to_string(),
            };
            (name.clone(), shown)
        })
        .collect()
}

/// `GET /d/<deployment>/runs/<run>`: a run with its graph, tasks and commands; with `?task=`
/// its panel open.
pub async fn run<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, run_id)): Path<(String, RunId)>,
    query: Result<Query<RunQuery>, QueryRejection>,
    headers: HeaderMap,
) -> Response {
    let page = live_run(ui.page(&headers), &deployment, &run_id);
    let query = match query {
        Ok(Query(query)) => query,
        Err(rejection) => return bad_request_page(&page, &rejection.body_text()),
    };
    let Some(deployment) = ui.deployments.iter().find(|d| d.name == deployment) else {
        return no_deployment(&page, &deployment);
    };
    let client = &deployment.client;
    let (detail, dag, commands, timeline, parcels) = tokio::join!(
        client.run(&run_id),
        client.run_dag(&run_id),
        client.run_commands(&run_id),
        client.run_timeline(&run_id, TIMELINE_SHOWN),
        client.run_parcels(&run_id)
    );
    // A webserver before Parcels has no such route: none shown, the page still whole.
    let parcels = parcels.unwrap_or_default();
    let (detail, dag, commands) = match (detail, dag, commands) {
        (Ok(detail), Ok(dag), Ok(commands)) => (detail, dag, commands),
        (
            Err(ClientError::Server {
                status: 404 | 400, ..
            }),
            _,
            _,
        ) => {
            return not_found_page(
                &page,
                &format!("There is no run `{run_id}` in {}.", deployment.name),
            );
        }
        (Err(error), _, _) | (_, Err(error), _) | (_, _, Err(error)) => {
            return unavailable_page(&page, &deployment.name, &error);
        }
    };
    let run_href = run_href_of(&page, &deployment.name, &run_id);
    let tail = ui.timings.tail_interval;
    let panel = match &query.task {
        Some(task) => {
            match task_panel(&page, deployment, &run_id, &run_href, task, &query, tail).await {
                Ok(html) => html,
                Err(failure) => return failure.page(&page),
            }
        }
        None => String::new(),
    };
    let (whole, tasks) = task_rows(&page, &run_href, &detail.tasks, &WaitSteps::of(&dag));
    let graph = run_graph(deployment, &run_id, &dag, &detail.tasks, &run_href, &query).await;
    let at = format!("{}/d/{}", page.base, path_segment(&deployment.name));
    render(
        &RunPage {
            deployment: deployment.name.clone(),
            several: ui.deployments.len() > 1,
            dag_href: format!("{at}/dags/{}", path_segment(detail.run.dag_id.as_str())),
            runs_href: format!(
                "{}/runs?deployment={}&dag={}",
                page.base,
                path_segment(&deployment.name),
                path_segment(detail.run.dag_id.as_str())
            ),
            planned_for: page.time(&detail.run.planned_for),
            triggered_at: page.time(&detail.run.triggered_at),
            parent_href: parent_href(&page, &deployment.name, &detail.run),
            started_at: detail
                .run
                .started_at
                .map(|t| page.time(&t))
                .unwrap_or_default(),
            ended_at: detail
                .run
                .ended_at
                .map(|t| page.time(&t))
                .unwrap_or_default(),
            summary: summary(&detail.run.state, &whole),
            kind: detail.run.kind_label(),
            late: late_of(&detail.run),
            run_href: run_href.clone(),
            code_hashes: detail.code_hashes,
            params: shown_params(detail.params),
            commands: commands
                .commands
                .iter()
                .map(|c| command_row(&page, c))
                .collect(),
            timeline: timeline_section(&page, timeline),
            resources: (detail.resources.iter())
                .map(|r| resource_row(&run_href, r, &detail.tasks))
                .collect(),
            parcels: parcels.iter().map(|p| parcel_row(&page, p)).collect(),
            run: detail.run,
            graph,
            tasks,
            panel,
            page,
        },
        StatusCode::OK,
    )
}

/// A Parcel the run sent, as its page shows it (`parcels/receipts/kinds`, `/hints`).
pub(super) struct ParcelRow {
    pub(super) id: String,
    /// Where it went: `federation/sender`, and its depot (none: a reply).
    pub(super) to: String,
    pub(super) depot: String,
    /// Its state as stored (`sending`, `delivered`, ...): its colour.
    pub(super) state: String,
    pub(super) sent_at: String,
    /// Its receipts and hints, oldest first, each as a line.
    pub(super) receipts: Vec<String>,
}

pub(super) fn parcel_row(page: &Page, parcel: &schedr_api::parcels::SentParcelView) -> ParcelRow {
    ParcelRow {
        id: parcel.id.clone(),
        to: parcel.to.clone(),
        depot: parcel.depot.clone().unwrap_or_default(),
        state: parcel.state.clone(),
        sent_at: page.time(&parcel.sent_at),
        receipts: parcel
            .receipts
            .iter()
            .map(|r| {
                let mut line = r.said.replace('_', " ");
                if let Some(reason) = &r.reason {
                    let _ = write!(line, " ({reason})");
                }
                if let Some(dag) = &r.dag {
                    let _ = write!(line, ", DAG {dag}");
                }
                let _ = write!(
                    line,
                    " from {} by {}, {}",
                    r.from,
                    r.postman,
                    page.time(&r.at)
                );
                line
            })
            .collect(),
    }
}

/// A timeline's line as shown (M5.3k).
pub(crate) struct TimelineRow {
    /// When, UTC and local.
    pub at: String,
    /// `info`, `warning` or `error`: its colour.
    pub level: String,
    /// The task it is about (`extract`, `extract[2]`), empty for the run's or the DAG's own.
    pub task: String,
    /// What happened and why.
    pub message: String,
}

/// A page's timeline section (M5.3k): its rows, or why there are none to show.
pub(crate) struct TimelineSection {
    /// The lines, newest first.
    pub rows: Vec<TimelineRow>,
    /// Why they aren't shown (an older webserver, a failed read); empty when they are.
    pub note: String,
}

/// A timeline section from what the webserver answered.
pub(crate) fn timeline_section(
    page: &Page,
    read: Result<schedr_api::views::TimelineList, ClientError>,
) -> TimelineSection {
    let note = timeline_note(read.as_ref().err());
    TimelineSection {
        rows: timeline_rows(page, read.ok()),
        note,
    }
}

/// A timeline's rows, none when it couldn't be read.
pub(super) fn timeline_rows(
    page: &Page,
    list: Option<schedr_api::views::TimelineList>,
) -> Vec<TimelineRow> {
    list.map(|list| list.lines)
        .unwrap_or_default()
        .into_iter()
        .map(|line| TimelineRow {
            at: page.column_time(&line.at),
            level: line.level,
            task: match (line.task_id, line.map_index) {
                (Some(task), Some(index)) => format!("{task}[{index}]"),
                (Some(task), None) => task,
                (None, _) => String::new(),
            },
            message: line.message,
        })
        .collect()
}

/// Why a timeline isn't shown, for a failed read: empty when it was read.
pub(super) fn timeline_note(error: Option<&ClientError>) -> String {
    match error {
        None => String::new(),
        // A webserver older than 1.3.0 has none.
        Some(ClientError::Server { status: 404, .. }) => {
            "This deployment's webserver has no timeline (older than 1.3.0).".to_owned()
        }
        Some(error) => format!("The timeline couldn't be read: {error}"),
    }
}

/// A run's page live: it follows the run, and reads its live parts again without the open
/// panel (they don't depend on it).
pub(super) fn live_run(page: Page, deployment: &str, run_id: &RunId) -> Page {
    let (deployment, run_id) = (path_segment(deployment), path_segment((run_id).as_str()));
    page.live(
        &format!("deployment={deployment}&run={run_id}"),
        &format!("/d/{deployment}/runs/{run_id}"),
    )
}

/// The run's result in one line: its state, and for a failed or cancelled one the tasks that
/// made it so.
pub(super) fn summary(state: &str, tasks: &[TaskView]) -> String {
    use schedr_model::{RunState, TaskInstanceState as Task};
    let named = |states: &[Task]| -> Vec<String> {
        tasks
            .iter()
            .filter(|t| Task::named(&t.state).is_some_and(|state| states.contains(&state)))
            .map(|t| t.task_id.clone())
            .collect()
    };
    let listed = |verb: &str, ids: &[String]| -> String {
        match ids {
            [] => String::new(),
            [one] => format!(": task {one} {verb}"),
            many => format!(": tasks {} {verb}", many.join(", ")),
        }
    };
    match RunState::named(state) {
        Some(RunState::Failed) => format!("failed{}", listed("failed", &named(&[Task::Failed]))),
        Some(RunState::Cancelled) => format!(
            "cancelled{}",
            listed("cancelled", &named(&[Task::Cancelled]))
        ),
        Some(RunState::Running) => {
            let running = named(&[Task::Running, Task::CleaningUp]).len();
            let stuck = named(&[Task::Unschedulable]);
            let mut line = format!("running: {running} of {} tasks running", tasks.len());
            if !stuck.is_empty() {
                let _ = write!(line, "; can't be scheduled: {}", stuck.join(", "));
            }
            line
        }
        _ => state.to_owned(),
    }
}

/// The run's tasks as a whole, and their rows; a mapped task's instances are in its panel
/// (decision 83).
pub(super) fn task_rows(
    page: &Page,
    run_href: &str,
    tasks: &[TaskView],
    wait_steps: &WaitSteps,
) -> (Vec<TaskView>, Vec<TaskRow>) {
    let whole: Vec<TaskView> = tasks
        .iter()
        .filter(|t| t.map_index == -1)
        .cloned()
        .collect();
    let rows = whole
        .iter()
        .map(|t| task_row(page, run_href, t, wait_steps))
        .collect();
    (whole, rows)
}

pub(super) fn task_row(
    page: &Page,
    run_href: &str,
    task: &TaskView,
    wait_steps: &WaitSteps,
) -> TaskRow {
    let id = path_segment(task.task_id.as_str());
    TaskRow {
        label: task.instances.map_or_else(
            || task.task_id.clone(),
            |n| format!("{} ×{n}", task.task_id),
        ),
        href: format!("{run_href}?task={id}"),
        panel: format!("{run_href}/tasks/{id}"),
        look: wait_steps.look(task),
        status: status(task),
        tries: task.try_number,
        reason: task.reason.clone().unwrap_or_default(),
        updated_at: page.time(&task.updated_at),
    }
}

pub(super) fn command_row(page: &Page, command: &CommandView) -> CommandRow {
    CommandRow {
        requested_at: page.time(&command.requested_at),
        requested_by: command.requested_by.clone(),
        kind: command.kind.clone(),
        status: command.status.clone(),
        reason: command.reason.clone().unwrap_or_default(),
    }
}

/// The page of the run that started `run` (a `chained` run); empty for another.
pub(super) fn parent_href(page: &Page, deployment: &str, run: &RunView) -> String {
    run.parent_run_id
        .as_ref()
        .map(|parent| run_href_of(page, deployment, parent))
        .unwrap_or_default()
}

/// Why `run` is a yellow success (decision 309), as people read it; empty if it isn't.
pub(super) fn late_of(run: &RunView) -> String {
    run.late_failure
        .as_deref()
        .map(late_said)
        .unwrap_or_default()
}
