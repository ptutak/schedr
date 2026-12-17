//! The run pages: the runs of every deployment (one list, 32A), a run with its graph (30A),
//! its tasks and its command history, and a task's panel beside the graph (31A): attempts,
//! output (its last 64 KiB, 33), log, and cleanup (M4.8e); the run's resources, as a table and
//! on the graph (decisions 262, 272).

use futures_util::StreamExt as _;
use schedr_model::RunId;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::Arc;

use askama::Template;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use jiff::Timestamp;
use schedr_api::views::{
    AllRunsQuery, AttemptStatusView, AttemptView, CleanupView, CommandView, ResourceView, RunList,
    RunView, TaskView,
};
use schedr_client::{Client, ClientError, Transport, path_segment};
use serde::Deserialize;

use crate::graph::{self, NODE_HEIGHT, NODE_WIDTH};
use crate::page::Page;
use crate::pages::{not_found_page, render, unavailable_page};
use crate::{Deployment, Ui, ansi};

mod layout;
mod list;
mod page;
mod panel;
pub use layout::Graph;
#[cfg(test)]
pub(crate) use layout::chosen_by_branches;
use layout::run_graph;
pub use list::{RunRow, list, run_row};
pub use page::run;
pub(crate) use page::{TimelineSection, timeline_section};
pub(crate) use panel::log_end;
use panel::task_panel;
#[cfg(test)]
pub(crate) use panel::{LOG_TAIL, OUTPUT_TAIL};
pub use panel::{log_download, output_download, panel};

/// Runs on a page of the list.
pub const PAGE_SIZE: u32 = 50;

/// What the panel shows of a log whose last line is longer than the most it reads.
pub(crate) const LONG_LAST_LINE: &str =
    "<span class=\"dim\">… (its last line is longer than 1 MiB: not shown here)</span>";

/// A run page's address.
fn run_href_of(page: &Page, deployment: &str, run_id: &RunId) -> String {
    let (deployment, run_id) = (path_segment(deployment), path_segment((run_id).as_str()));
    format!("{}/d/{deployment}/runs/{run_id}", page.base)
}

/// The timeline lines a page shows, the newest.
pub(crate) const TIMELINE_SHOWN: u32 = 100;

/// The end of `text`, at most `limit` bytes, from a character boundary; and whether it was
/// cut.
fn tail(text: &str, limit: usize) -> (&str, bool) {
    if text.len() <= limit {
        return (text, false);
    }
    let mut start = text.len() - limit;
    while !text.is_char_boundary(start) {
        start += 1;
    }
    (&text[start..], true)
}

/// `ms` as people read it: `850 ms`, `12.3 s`, `4 min 05 s`, `2 h 03 min`.
fn duration(ms: u64) -> String {
    match ms {
        0..1_000 => format!("{ms} ms"),
        1_000..60_000 => format!("{}.{} s", ms / 1_000, ms % 1_000 / 100),
        60_000..3_600_000 => format!("{} min {:02} s", ms / 60_000, ms % 60_000 / 1_000),
        _ => format!("{} h {:02} min", ms / 3_600_000, ms % 3_600_000 / 60_000),
    }
}

/// `n` bytes as people read it: `512 B`, `1.5 KiB`, `20.0 MiB`.
pub(crate) fn bytes(n: u64) -> String {
    const UNITS: [&str; 4] = ["KiB", "MiB", "GiB", "TiB"];
    if n < 1024 {
        return format!("{n} B");
    }
    let mut value = n;
    let mut unit = 0;
    while value >= 1024 * 1024 && unit < UNITS.len() - 1 {
        value /= 1024;
        unit += 1;
    }
    // One decimal, from integers: `value` is in units of 1/1024 of UNITS[unit].
    let tenths = value * 10 / 1024;
    format!("{}.{} {}", tenths / 10, tenths % 10, UNITS[unit])
}

fn no_deployment(page: &Page, name: &str) -> Response {
    not_found_page(page, &format!("There is no deployment `{name}` here."))
}

fn bad_request_page(page: &Page, message: &str) -> Response {
    crate::pages::error_page(page, "Bad request", message, StatusCode::BAD_REQUEST)
}

/// The run page's and the panel's query.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct RunQuery {
    /// The task whose panel is open.
    #[serde(default)]
    pub task: Option<String>,
    /// The panel's tab (`attempts` by default).
    #[serde(default)]
    pub tab: Option<String>,
    /// The try whose log is shown (the last by default).
    #[serde(default, rename = "try")]
    pub try_number: Option<u32>,
    /// The instance of a mapped task whose panel is open (none: the task as a whole).
    #[serde(default)]
    pub map_index: Option<u32>,
}

/// A resource's row in the run's table: one row in two parts, its setup and its cleanup
/// (decision 262).
#[derive(Debug, Clone)]
pub struct ResourceRow {
    /// Its name: its setup's task ID.
    pub name: String,
    /// Its state (`waiting_for_users`, `cleaned`, ...; also its CSS class).
    pub state: String,
    /// The state as people read it (`waiting for users`).
    pub status: String,
    /// The setup: its state, panel and page.
    pub setup: ResourcePart,
    /// The cleanup: its state, panel and page.
    pub cleanup: ResourcePart,
    /// The tasks that use it.
    pub users: String,
    /// Whether what follows its group waits for its cleanup.
    pub blocking: bool,
}

/// A resource's setup or cleanup in its row.
#[derive(Debug, Clone)]
pub struct ResourcePart {
    /// Its task's ID.
    pub task_id: String,
    /// Its task's state (also its CSS class).
    pub state: String,
    /// Its panel (htmx).
    pub panel: String,
    /// The run page with its panel open.
    pub href: String,
}

/// A DAG's wait steps, for how they look.
#[derive(Debug, Default)]
struct WaitSteps {
    /// The wait steps.
    all: BTreeSet<String>,
    /// Those the master ends, which wait `queued` (`wait_for`).
    queued_waits: BTreeSet<String>,
    /// The `Parcel` nodes: at work as any task is, their unmet ends grey as a wait step's.
    parcels: BTreeSet<String>,
}

impl WaitSteps {
    fn of(dag: &serde_json::Value) -> Self {
        let of_kind = |kinds: &[&str]| -> BTreeSet<String> {
            dag["tasks"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|task| kinds.iter().any(|kind| task["kind"] == *kind))
                .filter_map(|task| task["id"].as_str().map(str::to_owned))
                .collect()
        };
        Self {
            all: of_kind(&["sensor", "wait_for", "wait_for_event", "wait_for_parcels"]),
            queued_waits: of_kind(&["wait_for", "wait_for_event", "wait_for_parcels"]),
            parcels: of_kind(&["parcel"]),
        }
    }

    /// How a task's state looks (its CSS classes). A wait step at work pulses (`wait_for` waits
    /// queued, as no worker takes it). One whose time
    /// ran out, or whose Parcel was refused, looks skipped, as nothing broke and what it waited for
    /// didn't come; it says `TimedOut` or `Refused` all the same, as it did run.
    fn look(&self, task: &TaskView) -> String {
        let wait_step = self.all.contains(task.task_id.as_str());
        // `Refused` is a `Parcel` node's own: a sensor's is its author's word.
        let parcel = self.parcels.contains(task.task_id.as_str());
        let waits_queued = self.queued_waits.contains(task.task_id.as_str())
            && task.state == schedr_model::TaskInstanceState::Queued.as_str();
        if (wait_step && task.state == schedr_model::TaskInstanceState::Running.as_str())
            || waits_queued
        {
            "running waiting".to_owned()
        } else if (wait_step || parcel)
            && task.state == schedr_model::TaskInstanceState::Success.as_str()
            && (task.outcome.as_deref() == Some(TIMED_OUT)
                || parcel && task.outcome.as_deref() == Some(REFUSED))
        {
            "skipped waited-out".to_owned()
        } else {
            task.state.clone()
        }
    }
}

/// `state · outcome · cleanup`, each part only when it says something: `SUCCESS` doesn't, nor
/// a cleanup that went well or wasn't needed.
fn status(task: &TaskView) -> String {
    let mut line = task.state.clone();
    if let Some(outcome) = task.outcome.as_deref().filter(|o| *o != "SUCCESS") {
        let _ = write!(line, " · {outcome}");
    }
    if let Some(cleanup) = cleanup_said(task.cleanup.as_deref()) {
        let _ = write!(line, " · {cleanup}");
    }
    line
}

fn resource_row(run_href: &str, resource: &ResourceView, tasks: &[TaskView]) -> ResourceRow {
    let part = |task_id: &str| {
        let segment = path_segment(task_id);
        ResourcePart {
            task_id: task_id.to_owned(),
            state: tasks
                .iter()
                .find(|t| t.task_id == task_id && t.map_index == -1)
                .map_or_else(
                    || schedr_model::TaskInstanceState::Scheduled.to_string(),
                    |t| t.state.clone(),
                ),
            panel: format!("{run_href}/tasks/{segment}"),
            href: format!("{run_href}?task={segment}"),
        }
    };
    ResourceRow {
        name: resource.setup.clone(),
        state: resource.state.clone(),
        status: resource.state.replace('_', " "),
        setup: part(&resource.setup),
        cleanup: part(&resource.cleanup),
        users: resource.users.join(", "),
        blocking: resource.blocking,
    }
}

/// The outcome of a wait step whose time ran out.
const TIMED_OUT: &str = "TimedOut";

/// The outcome of a `Parcel` node whose Parcel was refused: an answer, as a time run out is.
const REFUSED: &str = "Refused";

/// How a cleanup ended, when it says something: `cleanup failed`, `cleanup lost` (its worker
/// was lost with what it should have cleaned up).
fn cleanup_said(result: Option<&str>) -> Option<&'static str> {
    use schedr_model::CleanupResult;
    match CleanupResult::named(result?)? {
        CleanupResult::Failed => Some("cleanup failed"),
        CleanupResult::WorkerLost => Some("cleanup lost"),
        CleanupResult::Ok | CleanupResult::NotNeeded => None,
    }
}

/// Why a run that ended `success` is yellow (decision 309), as people read it.
#[must_use]
pub fn late_said(reason: &str) -> String {
    match reason {
        "late_cleanup_failed" => {
            "late cleanup failed: a cleanup after the run's end failed, handles may be left \
             behind"
                .to_owned()
        }
        other => other.replace('_', " "),
    }
}
