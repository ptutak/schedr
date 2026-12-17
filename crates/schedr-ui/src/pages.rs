//! The pages: the DAGs (every deployment's), one DAG with its recent runs, and the error pages.

use schedr_model::WorkerId;
use std::sync::Arc;

use askama::Template;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use schedr_api::views::{BackfillView, DagView, LocationView, SensorView, TriggerState};
use schedr_client::times::trigger_text;
use schedr_client::{ClientError, Transport, path_segment};

use crate::page::Page;
use crate::params_form::TriggerParams;
use crate::runs::{RunRow, run_row};
use crate::{Deployment, Ui};

/// What starts a DAG's runs, as its pages need it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Starts {
    /// No trigger (`trigger=None`): only manual runs, nothing to pause.
    ManualOnly,
    /// A trigger with fire times (`Cron`, `Every`, `Once`): it can be backfilled (decision 404).
    FireTimes,
    /// Another trigger: events, other DAGs.
    Other,
}

impl DagRow {
    /// Whether it has no trigger: only manual runs, nothing to pause.
    #[must_use]
    pub fn manual_only(&self) -> bool {
        self.starts == Starts::ManualOnly
    }

    /// Whether its trigger has fire times: it can be backfilled.
    #[must_use]
    pub fn fire_times(&self) -> bool {
        self.starts == Starts::FireTimes
    }
}

/// A DAG's row in the list.
#[derive(Debug, Clone)]
pub struct DagRow {
    /// The deployment it belongs to.
    pub deployment: String,
    /// Its page.
    pub href: String,
    /// Its ID.
    pub dag_id: String,
    /// Whether its trigger is paused (decision 459; never without one).
    pub paused: bool,
    /// What starts its runs.
    pub starts: Starts,
    /// Its trigger's kind, as the UI names it: `Schedule` (cron, every, once), `Run of`,
    /// `Chained`, `Event`, `Parcels`, or `Manual` (none).
    pub trigger_kind: &'static str,
    /// Its trigger as people write it (`0 3 * * * (Europe/Warsaw)`, `every 1h`, `-`).
    pub schedule: String,
    /// Its tags.
    pub tags: Vec<String>,
    /// What it does, as its author put it (`description`); empty when unset.
    pub description: String,
    /// Where it is defined (`root:path`).
    pub location: String,
    /// Whether other files define the same ID.
    pub conflict: bool,
    /// Why it is held, while its file fails to import (decision 72): no runs are created and
    /// it can't be triggered.
    pub held: Option<String>,
    /// The messages it takes from other deployments (decision 551): the DAG page lists them,
    /// the DAGs page shows a badge.
    pub messages: Vec<Accepted>,
    /// The Parcels it takes (decision 551), listed on the DAG page.
    pub parcels: Vec<Accepted>,
}

/// One thing a DAG takes from other deployments, as the DAG page lists it: `name` (an event, a
/// depot, a `Parcel` node), where it is taken, and from whom.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Accepted {
    /// The event's name or prefix, the depot's name, or the `Parcel` node's ID.
    pub name: String,
    /// Where: `by its trigger`, `by wait step x`, `depot`, `replies to its Parcel`; with its key.
    pub at: String,
    /// From whom.
    pub from: String,
}

impl Accepted {
    /// The messages of `dag`.
    fn messages(dag: &DagView) -> Vec<Self> {
        dag.messages
            .iter()
            .map(|m| Self {
                name: if m.prefix {
                    format!("{}…", m.event)
                } else {
                    m.event.clone()
                },
                at: m.task_id.as_ref().map_or_else(
                    || "by its trigger".to_owned(),
                    |task| format!("by wait step {task}"),
                ),
                from: m
                    .from
                    .iter()
                    .map(|from| match from.as_str() {
                        "trusted" => "any verified sender".to_owned(),
                        "anyone" => "anyone, unverified too".to_owned(),
                        "own" => "its own federation".to_owned(),
                        other => other.to_owned(),
                    })
                    .chain(m.senders.iter().map(|sender| format!("sender {sender}")))
                    .collect::<Vec<_>>()
                    .join(", "),
            })
            .collect()
    }

    /// The Parcels `dag` takes.
    fn parcels(dag: &DagView) -> Vec<Self> {
        dag.parcels
            .iter()
            .map(|p| {
                let key = p
                    .key
                    .as_ref()
                    .map(|key| format!(", key {key}"))
                    .unwrap_or_default();
                match (&p.depot, &p.replies_to) {
                    (Some(depot), _) => Self {
                        name: depot.clone(),
                        at: format!("depot{key}"),
                        from: p.senders.join(", "),
                    },
                    (None, replies_to) => Self {
                        name: replies_to.clone().unwrap_or_default(),
                        at: if p.read {
                            format!("replies to its Parcel{key}")
                        } else {
                            "replies to its Parcel, which nothing in it reads".to_owned()
                        },
                        from: "whoever it was sent to".to_owned(),
                    },
                }
            })
            .collect()
    }
}

/// `GET /`: the DAGs of every deployment, by ID.
#[derive(Template)]
#[template(path = "dags.html")]
struct DagsPage {
    page: Page,
    rows: Vec<DagRow>,
    /// The deployments that didn't answer, with why.
    unavailable: Vec<String>,
    /// Whether the list shows more than one deployment (then a column names it).
    several: bool,
    /// With more than one deployment, the tabs choosing all or one of them (M5.1l).
    views: Vec<ViewTab>,
    /// Its wait steps switched off, of all deployments.
    switched_off: Vec<SwitchedOffRow>,
    /// The filters in force (the user, 2026-11-16).
    filters: crate::dag_filters::Filters,
    /// The switch's choices: all, active, paused.
    switch: Vec<crate::dag_filters::Choice>,
    /// A box per trigger kind.
    kinds: Vec<crate::dag_filters::Choice>,
    /// A box per tag.
    tags: Vec<crate::dag_filters::Choice>,
    /// The numbers under the list (decision 517); none for a single page.
    pager: Option<crate::pager::Pager>,
}

/// A tab of the DAGs page: all deployments' DAGs, or one's.
struct ViewTab {
    /// What it shows: `All`, or the deployment's name.
    label: String,
    /// How many DAGs (of the deployments that answered).
    count: usize,
    /// Where it goes.
    href: String,
    /// Whether it is the one shown.
    open: bool,
}

/// What a manual run of an event-triggered DAG asks for, in its dialog.
const EVENT_FIELDS: &str = r#"<label class="field">Event key <input name="event_key" required size="28" autocomplete="off"></label>
<label class="field">Event data (JSON) <textarea name="event_data" rows="3" cols="40" placeholder="null"></textarea></label>
<p class="dim">Its tasks read this as <code>dag_ctx.event</code>. It isn't stored as an event, so the real one with this key still starts a run.</p>"#;

/// The same for a DAG started by Parcels (B351): its run's event is a Parcel, whose every field
/// `ReceivedParcel` needs, its time tagged as the master's `parcel_value` writes it.
const PARCEL_FIELDS: &str = r#"<label class="field">Event key <input name="event_key" required size="28" autocomplete="off"></label>
<label class="field">The Parcel (JSON) <textarea name="event_data" rows="9" cols="60" required>{
  "id": "by-hand",
  "sender": "federation/sender",
  "depot": null,
  "key": null,
  "in_reply_to": null,
  "data": null,
  "received_at": {"$datetime": "2026-01-01T00:00:00Z"}
}</textarea></label>
<p class="dim">Its tasks read this as <code>dag_ctx.event.data</code>, a <code>ReceivedParcel</code>. It isn't stored as a Parcel: no depot holds it, and a reply to it has no Parcel to answer.</p>"#;

/// How many events a DAG's page lists.
const EVENTS_SHOWN: u32 = 20;

/// A DAG's trigger, on its page.
#[derive(Debug, Clone, Default)]
struct TriggerPanel {
    /// Why it can't be told now.
    unavailable: String,
    state: String,
    function: String,
    worker: String,
    bookmark: String,
    failures: u32,
    /// A running poke trigger with no call ended for long: its worker may hang.
    stuck: bool,
    last_error: String,
    /// While it waits: why the last worker given it wouldn't run it.
    not_placed: String,
    /// How long it has gone on, as people read it: label and moment.
    moments: Vec<(&'static str, String)>,
    /// Where it is started again.
    restart: String,
    /// `@trigger(wait_for=...)`: the run it is called for, and where that run is passed.
    called_for: String,
    skip: String,
    events: Vec<EventRow>,
    /// Where its log is read from (B272): a fragment, read once, kept across live updates.
    log: String,
}

impl TriggerPanel {
    /// Whether Restart changes anything: it is stopped, failing and waiting to start again, or
    /// stuck. Paused, Unpause is what starts it; running or waiting well, nothing holds it back.
    fn restartable(&self) -> bool {
        self.state == "stopped" || (self.state == "waiting" && self.failures > 0) || self.stuck
    }
}

/// An event a trigger found, on its DAG's page.
#[derive(Debug, Clone)]
struct EventRow {
    key: String,
    received: String,
    data: String,
    /// Where a run of it is started.
    action: String,
}

/// The wait steps of a DAG that are switched off; why that can't be told.
async fn switched_off_in<T: Transport>(
    page: &Page,
    deployment: &Deployment<T>,
    dag_id: &str,
) -> (Vec<SwitchedOffRow>, String) {
    let (mut switched_off, why) = switched_off_of(
        page,
        deployment,
        deployment.client.switched_off_sensors().await,
    );
    switched_off.retain(|sensor| sensor.dag_id == dag_id);
    (switched_off, why)
}

/// The trigger dialog's fields for the event a manual run of the DAG brings, as
/// `Trigger::brings_event` says: an event trigger's, a `RunOf`'s (decision 353), an
/// `EventNamed`'s (decision 354) or a Parcel (decision 549); empty for a DAG whose runs bring none.
fn event_fields(dag: &DagView) -> &'static str {
    match dag.trigger.as_ref().and_then(|t| t["kind"].as_str()) {
        Some("event" | "run_of" | "event_named") => EVENT_FIELDS,
        Some("parcels") => PARCEL_FIELDS,
        _ => "",
    }
}

/// Its trigger, for a DAG a trigger starts.
async fn dag_trigger_panel<T: Transport>(
    page: &Page,
    deployment: &Deployment<T>,
    dag: &DagView,
) -> Option<TriggerPanel> {
    if dag.trigger.as_ref()?["kind"] != "event" {
        return None;
    }
    Some(trigger_panel(page, deployment, dag.dag_id.as_str()).await)
}

async fn trigger_panel<T: Transport>(
    page: &Page,
    deployment: &Deployment<T>,
    dag_id: &str,
) -> TriggerPanel {
    let trigger = match deployment.client.dag_trigger(dag_id).await {
        Ok(trigger) => trigger,
        Err(error) => {
            return TriggerPanel {
                unavailable: error.to_string(),
                ..TriggerPanel::default()
            };
        }
    };
    let actions = format!(
        "{}/d/{}/dags/{}/trigger",
        page.base,
        path_segment(&deployment.name),
        path_segment(dag_id)
    );
    let (events, unavailable) = match deployment.client.trigger_events(dag_id, EVENTS_SHOWN).await {
        Ok(list) => (list.events, String::new()),
        Err(error) => (Vec::new(), error.to_string()),
    };
    let events = events
        .iter()
        .map(|event| EventRow {
            key: event.key.clone(),
            received: page.time(&event.received_at),
            data: event.data.to_string(),
            action: format!("{actions}/run-event?key={}", path_segment(&event.key)),
        })
        .collect();
    let moments = [
        ("Started", trigger.started_at),
        ("Last event", trigger.last_event_at),
        ("Last poked", trigger.last_poked_at),
        ("Last idle restart", trigger.last_restart_at),
        ("Starts again from", trigger.not_before),
    ]
    .into_iter()
    .filter_map(|(what, at)| at.map(|at| (what, page.time(&at))))
    .collect();
    TriggerPanel {
        unavailable,
        state: trigger.state,
        function: trigger.trigger,
        worker: trigger
            .worker
            .map_or_else(String::new, WorkerId::into_string),
        bookmark: trigger.bookmark.unwrap_or_default(),
        failures: trigger.failures,
        stuck: trigger.stuck,
        last_error: trigger.last_error.unwrap_or_default(),
        not_placed: trigger.not_placed.unwrap_or_default(),
        moments,
        restart: format!("{actions}/restart"),
        called_for: trigger.called_for.unwrap_or_default(),
        skip: format!("{actions}/skip"),
        events,
        log: format!("{actions}/log"),
    }
}

/// A wait step switched off, as a banner or a DAG's page lists it.
#[derive(Debug, Clone)]
struct SwitchedOffRow {
    deployment: String,
    dag_id: String,
    /// Its DAG's page.
    dag_href: String,
    sensor: String,
    strikes: u32,
    /// When, as people read it.
    at: String,
    /// Where it is switched on.
    action: String,
}

impl SwitchedOffRow {
    fn of<T>(page: &Page, deployment: &Deployment<T>, sensor: &SensorView) -> Self {
        let dag_href = format!(
            "{}/d/{}/dags/{}",
            page.base,
            path_segment(&deployment.name),
            path_segment(sensor.dag_id.as_str())
        );
        Self {
            deployment: deployment.name.clone(),
            dag_id: sensor.dag_id.clone(),
            action: format!(
                "{dag_href}/sensors/{}/switch-on",
                path_segment(&sensor.sensor)
            ),
            dag_href,
            sensor: sensor.sensor.clone(),
            strikes: sensor.strikes,
            at: sensor
                .switched_off_at
                .parse()
                .map_or_else(|_| sensor.switched_off_at.clone(), |at| page.time(&at)),
        }
    }

    /// The switch-on dialog's title.
    fn title(&self) -> String {
        format!("Switch on {} of {}?", self.sensor, self.dag_id)
    }
}

/// One DAG and its recent runs.
#[derive(Template)]
#[template(path = "dag.html")]
struct DagPage {
    page: Page,
    deployment: String,
    several: bool,
    row: DagRow,
    description: String,
    conflicts: Vec<String>,
    runs: Vec<RunRow>,
    /// The runs list filtered to this DAG.
    runs_href: String,
    /// Where its actions are posted (`.../pause`, `.../trigger`).
    actions: String,
    /// Its concurrency limits, each with how many run now (decision 96).
    limits: Vec<LimitRow>,
    /// The trigger dialog's run parameters, rendered (empty: it takes none).
    params_html: String,
    /// What fails when a run reaches it (a connection its root doesn't define).
    warnings: Vec<String>,
    /// The connections its tasks declare (decision 207): its root's group, if any.
    connections: Option<crate::connections::Group>,
    /// Why they can't be shown now (empty: they can).
    connections_unavailable: String,
    /// Its wait steps switched off (decision 338).
    switched_off: Vec<SwitchedOffRow>,
    /// Why they can't be shown now (empty: they can).
    switched_off_unavailable: String,
    /// Its trigger, for a DAG a trigger starts.
    trigger: Option<TriggerPanel>,
    /// The backfill dialog's run parameters, rendered (empty: it takes none).
    backfill_params_html: String,
    /// Its newest backfills (decision 403).
    backfills: Vec<BackfillRow>,
    /// Why they can't be shown now (empty: they can).
    backfills_unavailable: String,
    /// Its tasks' p95 peak memory against their limits, closest first (decision 467).
    memory: Vec<crate::task_memory::MemoryRow>,
    /// Why they can't be shown now (empty: they can).
    memory_unavailable: String,
    /// What the master did about the DAG itself and why (M5.3k): its trigger, people's
    /// commands; its runs' are on theirs.
    timeline: crate::runs::TimelineSection,
}

/// The trigger dialog's run parameters (with an event's fields, for a DAG a trigger starts)
/// and the backfill dialog's, rendered.
fn dialog_params(dag: &DagView) -> Result<(String, String), askama::Error> {
    let params = TriggerParams::of(&dag.params).render()?;
    let trigger = format!("{params}{}", event_fields(dag));
    Ok((trigger, params))
}

/// The DAG's newest backfills, or why they can't be shown now: whatever its trigger is now (one
/// made before it changed can still be cancelled).
async fn backfill_rows<T: Transport>(
    page: &Page,
    deployment: &Deployment<T>,
    row: &DagRow,
) -> (Vec<BackfillRow>, String) {
    match deployment.client.dag_backfills(&row.dag_id).await {
        Ok(list) => (
            list.backfills
                .iter()
                .map(|b| BackfillRow::of(page, deployment, b))
                .collect(),
            String::new(),
        ),
        // A webserver without backfills (404) has none to show.
        Err(ClientError::Server { status: 404, .. }) => (Vec::new(), String::new()),
        Err(error) => (Vec::new(), error.to_string()),
    }
}

/// The connections the DAG's tasks declare, as its root's group, or why they can't be shown.
async fn connections_of<T: Transport>(
    page: &Page,
    deployment: &Deployment<T>,
    dag: &DagView,
) -> (Option<crate::connections::Group>, String) {
    // A webserver without the list (404) has none to show.
    match deployment.client.connections().await {
        Ok(list) => (
            crate::connections::groups(
                page,
                deployment,
                &list,
                Some(dag.dag_id.as_str()),
                crate::connections::TitledBy::Root,
            )
            .into_iter()
            .next(),
            String::new(),
        ),
        Err(ClientError::Server { status: 404, .. }) => (None, String::new()),
        Err(error) => (None, error.to_string()),
    }
}

/// The DAG page's Memory table (decision 467), or why it can't be shown.
async fn memory_rows<T: Transport>(
    deployment: &Deployment<T>,
    dag_id: &str,
) -> (Vec<crate::task_memory::MemoryRow>, String) {
    match deployment.client.dag_memory(dag_id).await {
        Ok(list) => (crate::task_memory::memory_rows(&list), String::new()),
        // A webserver before M5.1k (404) has none to show.
        Err(ClientError::Server { status: 404, .. }) => (Vec::new(), String::new()),
        Err(error) => (Vec::new(), error.to_string()),
    }
}

/// A backfill as the DAG page lists it (decision 403).
struct BackfillRow {
    backfill_id: String,
    /// Its range, as people read it.
    from: String,
    to: String,
    requested_by: String,
    created_at: String,
    /// Its runs by state, the empty ones left out: `2 success · 1 running · 3 queued`.
    runs: String,
    /// Its fire times and what was skipped: `of 7 fire times, 1 skipped`.
    of: String,
    /// Where its Cancel is posted; empty once none of its runs is queued or running.
    cancel: String,
}

impl BackfillRow {
    fn of<T>(page: &Page, deployment: &Deployment<T>, backfill: &BackfillView) -> Self {
        let counts = &backfill.runs;
        let runs = [
            (counts.success, schedr_model::RunState::Success),
            (counts.running, schedr_model::RunState::Running),
            (counts.queued, schedr_model::RunState::Queued),
            (counts.failed, schedr_model::RunState::Failed),
            (counts.cancelled, schedr_model::RunState::Cancelled),
        ]
        .iter()
        .filter(|(n, _)| *n > 0)
        .map(|(n, state)| format!("{n} {state}"))
        .collect::<Vec<_>>()
        .join(" · ");
        let skipped = backfill.fire_times.saturating_sub(backfill.created_runs);
        Self {
            backfill_id: backfill.backfill_id.clone(),
            from: page.time(&backfill.from),
            to: page.time(&backfill.to),
            requested_by: backfill.requested_by.clone(),
            created_at: page.time(&backfill.created_at),
            runs,
            of: format!(
                "of {} fire time(s), {skipped} skipped{}",
                backfill.fire_times,
                if backfill.all { " (all)" } else { "" }
            ),
            cancel: if backfill.unfinished {
                format!(
                    "{}/d/{}/backfills/{}/cancel",
                    page.base,
                    path_segment(&deployment.name),
                    path_segment(&backfill.backfill_id)
                )
            } else {
                String::new()
            },
        }
    }
}

/// A concurrency limit as the DAG page shows it.
struct LimitRow {
    /// The limit's name.
    name: String,
    /// What it is on: "the DAG", "task `x`" (per run: "task `x`, in each run").
    of: String,
    value: u32,
    /// How many run now, as said ("7 running", "7 running in its busiest run").
    running: String,
    /// Reached: what it limits waits.
    reached: bool,
}

impl LimitRow {
    fn of(limit: &schedr_api::views::LimitView) -> Self {
        let per_run = limit.limit == "max_active_per_run";
        let of = match (&limit.task_id, per_run) {
            (None, _) => "the DAG".to_owned(),
            (Some(task), false) => format!("task {task}, across its runs"),
            (Some(task), true) => format!("task {task}, in each run"),
        };
        let running = if per_run {
            format!("{} running in its busiest run", limit.running)
        } else {
            format!("{} running", limit.running)
        };
        Self {
            name: limit.limit.clone(),
            of,
            value: limit.value,
            running,
            reached: limit.running >= limit.value,
        }
    }
}

/// An error page.
#[derive(Template)]
#[template(path = "error.html")]
struct ErrorPage<'a> {
    page: &'a Page,
    title: &'a str,
    message: &'a str,
}

/// `GET /`: every deployment asked at once (a slow one doesn't hold the others back).
pub async fn dags<T: Transport + Send + Sync + 'static>(
    State(ui): State<Arc<Ui<T>>>,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
    headers: HeaderMap,
) -> Response {
    use crate::dag_filters::{Asked, Filters, choices};
    let asked = Asked::parse(query.as_deref());
    // One deployment's DAGs only (M5.1l, the user 2026-11-14), as asked, else as this viewer
    // last chose (a cookie), else all; a name no deployment has is all.
    let chosen = asked.view.clone();
    let view = chosen
        .clone()
        .or_else(|| crate::page::cookie(&headers, crate::page::DAGS_VIEW_COOKIE))
        .filter(|name| ui.deployments.len() > 1 && ui.deployments.iter().any(|d| &d.name == name));
    let chosen_trigger = asked.trigger.clone();
    let remembered = crate::page::cookie(&headers, crate::page::DAGS_TRIGGER_COOKIE);
    let filters = Filters::of(asked, view.clone(), remembered);
    let refresh = format!("/?{}", filters.current());
    let page = ui.page(&headers).live("kinds=dag", &refresh);
    let mut asked = tokio::task::JoinSet::new();
    for index in 0..ui.deployments.len() {
        let ui = Arc::clone(&ui);
        asked.spawn(schedr_client::for_same_user(async move {
            let client = &ui.deployments[index].client;
            let dags = client.dags().await;
            // One that doesn't answer is said once.
            let sensors = match &dags {
                Ok(_) => Some(client.switched_off_sensors().await),
                Err(_) => None,
            };
            (index, dags, sensors)
        }));
    }
    let mut answers: Vec<_> = asked.join_all().await;
    answers.sort_by_key(|(index, _, _)| *index);
    let mut rows = Vec::new();
    let mut unavailable = Vec::new();
    let mut switched_off = Vec::new();
    for (index, answer, sensors) in answers {
        let deployment = &ui.deployments[index];
        match answer {
            Ok(list) => rows.extend(list.dags.iter().map(|d| dag_row(&page, deployment, d))),
            Err(error) => unavailable.push(format!("{}: {error}", deployment.name)),
        }
        if let Some(sensors) = sensors {
            let (sensors, why) = switched_off_of(&page, deployment, sensors);
            switched_off.extend(sensors);
            if !why.is_empty() {
                unavailable.push(format!("{}: {why}", deployment.name));
            }
        }
    }
    rows.sort_by(|a, b| (&a.dag_id, &a.deployment).cmp(&(&b.dag_id, &b.deployment)));
    if filters.descending {
        rows.reverse();
    }
    // Each group's choices counted among the deployment's DAGs the other filters show.
    let (switch, kinds, tags) = choices(
        &rows
            .iter()
            .filter(|row| view.as_ref().is_none_or(|name| &row.deployment == name))
            .collect::<Vec<_>>(),
        &filters,
    );
    rows.retain(|row| filters.matches(row) && filters.trigger.shows(row));
    let views = view_tabs(&page, &ui.deployments, &rows, &filters);
    if let Some(name) = &view {
        rows.retain(|row| &row.deployment == name);
        switched_off.retain(|sensor| &sensor.deployment == name);
        unavailable.retain(|why| why.starts_with(&format!("{name}: ")));
    }
    let (rows, pager) = paged_rows(rows, &filters, &page.base);
    let mut response = render(
        &DagsPage {
            page,
            rows,
            unavailable,
            several: ui.deployments.len() > 1 && view.is_none(),
            views,
            switched_off,
            switch,
            kinds,
            tags,
            filters: filters.clone(),
            pager,
        },
        StatusCode::OK,
    );
    // Remembered for this viewer when chosen (a year, as the zone).
    if chosen.is_some() {
        remember(
            &mut response,
            crate::page::DAGS_VIEW_COOKIE,
            view.as_deref().unwrap_or_default(),
        );
    }
    if chosen_trigger.is_some() {
        remember(
            &mut response,
            crate::page::DAGS_TRIGGER_COOKIE,
            filters.trigger.name(),
        );
    }
    response
}

/// The DAGs the filters show at their page, 50 a page, and the numbers under them (decision
/// 517): the filters and their counts need every DAG, so the list is read whole and paged here.
fn paged_rows(
    rows: Vec<DagRow>,
    filters: &crate::dag_filters::Filters,
    base: &str,
) -> (Vec<DagRow>, Option<crate::pager::Pager>) {
    let size = usize::try_from(crate::runs::PAGE_SIZE).unwrap_or(usize::MAX);
    let from = usize::try_from(filters.page - 1)
        .unwrap_or(usize::MAX)
        .saturating_mul(size);
    let following = rows.len().saturating_sub(from.saturating_add(size));
    let ahead = schedr_api::views::Ahead::of(
        u64::try_from(following).unwrap_or(u64::MAX),
        crate::runs::PAGE_SIZE,
    );
    let pager = crate::pager::Pager::of(filters.page, ahead, |n| {
        format!("{base}/?{}", filters.at_page(n))
    });
    (rows.into_iter().skip(from).take(size).collect(), pager)
}

/// Sets cookie `name` to `value` on `response` for a year, as the zone's.
fn remember(response: &mut Response, name: &str, value: &str) {
    if let Ok(cookie) = axum::http::HeaderValue::from_str(&format!(
        "{name}={}; Path=/; Max-Age=31536000; SameSite=Lax",
        path_segment(value)
    )) {
        response
            .headers_mut()
            .append(axum::http::header::SET_COOKIE, cookie);
    }
}

/// The DAGs page's tabs: all, then each deployment, with their DAGs counted; none for one
/// deployment.
fn view_tabs<T>(
    page: &Page,
    deployments: &[Deployment<T>],
    rows: &[DagRow],
    filters: &crate::dag_filters::Filters,
) -> Vec<ViewTab> {
    if deployments.len() < 2 {
        return Vec::new();
    }
    let all = ViewTab {
        label: "All".to_owned(),
        count: rows.len(),
        href: format!("{}/?{}", page.base, filters.query(None, filters.trigger)),
        open: filters.view.is_none(),
    };
    std::iter::once(all)
        .chain(deployments.iter().map(|d| ViewTab {
            label: d.name.clone(),
            count: rows.iter().filter(|r| r.deployment == d.name).count(),
            href: format!(
                "{}/?{}",
                page.base,
                filters.query(Some(&d.name), filters.trigger)
            ),
            open: filters.view.as_deref() == Some(d.name.as_str()),
        }))
        .collect()
}

/// The wait steps a deployment has switched off, and why they can't be told, if so; a webserver
/// without the list (404) has none to show.
fn switched_off_of<T>(
    page: &Page,
    deployment: &Deployment<T>,
    answer: Result<schedr_api::views::SensorList, ClientError>,
) -> (Vec<SwitchedOffRow>, String) {
    match answer {
        Ok(list) => (
            list.sensors
                .iter()
                .map(|sensor| SwitchedOffRow::of(page, deployment, sensor))
                .collect(),
            String::new(),
        ),
        Err(ClientError::Server { status: 404, .. }) => (Vec::new(), String::new()),
        Err(error) => (Vec::new(), error.to_string()),
    }
}

/// `GET /d/<deployment>/dags/<dag>`.
pub async fn dag<T: Transport>(
    State(ui): State<Arc<Ui<T>>>,
    Path((deployment, dag_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let page = ui.page(&headers).live(
        &format!(
            "deployment={}&dag={}",
            path_segment(&deployment),
            path_segment(&dag_id)
        ),
        &format!(
            "/d/{}/dags/{}",
            path_segment(&deployment),
            path_segment(&dag_id)
        ),
    );
    let Some(deployment) = ui.deployments.iter().find(|d| d.name == deployment) else {
        return not_found_page(
            &page,
            &format!("There is no deployment `{deployment}` here."),
        );
    };
    let dag = match deployment.client.dag(&dag_id).await {
        Ok(dag) => dag,
        Err(ClientError::Server { status: 404, .. }) => {
            return not_found_page(
                &page,
                &format!("`{dag_id}` isn't a DAG of {}.", deployment.name),
            );
        }
        Err(error) => return unavailable_page(&page, &deployment.name, &error),
    };
    let runs = match deployment.client.runs(&dag_id, None).await {
        Ok(list) => list
            .runs
            .iter()
            .map(|r| run_row(&page, deployment, r))
            .collect(),
        Err(error) => return unavailable_page(&page, &deployment.name, &error),
    };
    let conflicts = dag.conflict.iter().flatten().map(location).collect();
    let (connections, connections_unavailable) = connections_of(&page, deployment, &dag).await;
    let (switched_off, switched_off_unavailable) =
        switched_off_in(&page, deployment, dag.dag_id.as_str()).await;
    let trigger = dag_trigger_panel(&page, deployment, &dag).await;
    let row = dag_row(&page, deployment, &dag);
    let (backfills, backfills_unavailable) = backfill_rows(&page, deployment, &row).await;
    let (memory, memory_unavailable) = memory_rows(deployment, &dag_id).await;
    let read = deployment
        .client
        .dag_timeline(&dag_id, crate::runs::TIMELINE_SHOWN);
    let timeline = crate::runs::timeline_section(&page, read.await);
    let (params_html, backfill_params_html) = match dialog_params(&dag) {
        Ok(html) => html,
        Err(error) => {
            return error_page(
                &page,
                "Error",
                &error.to_string(),
                StatusCode::INTERNAL_SERVER_ERROR,
            );
        }
    };
    render(
        &DagPage {
            backfill_params_html,
            backfills,
            backfills_unavailable,
            memory,
            memory_unavailable,
            timeline,
            params_html,
            limits: dag.limits.iter().map(LimitRow::of).collect(),
            warnings: dag.warnings.clone(),
            connections,
            connections_unavailable,
            switched_off,
            switched_off_unavailable,
            trigger,
            row,
            description: dag.description.clone().unwrap_or_default(),
            deployment: deployment.name.clone(),
            several: ui.deployments.len() > 1,
            conflicts,
            runs,
            runs_href: format!(
                "{}/runs?deployment={}&dag={}",
                page.base,
                path_segment(&deployment.name),
                path_segment(&dag_id)
            ),
            actions: format!(
                "{}/d/{}/dags/{}",
                page.base,
                path_segment(&deployment.name),
                path_segment(&dag_id)
            ),
            page,
        },
        StatusCode::OK,
    )
}

/// Any other path: the UI's 404 page; under `/api/`, a bare 404 as the API answers it (the UI
/// is merged with the API in `schedr standalone`, and its fallback is the merged router's).
pub async fn not_found<T>(
    State(ui): State<Arc<Ui<T>>>,
    uri: axum::http::Uri,
    headers: HeaderMap,
) -> Response {
    if uri.path() == "/api" || uri.path().starts_with("/api/") {
        return StatusCode::NOT_FOUND.into_response();
    }
    let page = ui.page(&headers);
    not_found_page(&page, "There is no such page.")
}

/// A 404 page saying `message`.
pub fn not_found_page(page: &Page, message: &str) -> Response {
    error_page(page, "Not found", message, StatusCode::NOT_FOUND)
}

/// A 502 page: a deployment's webserver didn't answer as it should.
pub fn unavailable_page(page: &Page, deployment: &str, error: &ClientError) -> Response {
    let message = format!("{deployment}: {error}");
    error_page(
        page,
        "Deployment unavailable",
        &message,
        StatusCode::BAD_GATEWAY,
    )
}

/// An error page titled `title` saying `message`, with `status`.
pub fn error_page(page: &Page, title: &str, message: &str, status: StatusCode) -> Response {
    render(
        &ErrorPage {
            page,
            title,
            message,
        },
        status,
    )
}

fn dag_row<T>(page: &Page, deployment: &Deployment<T>, dag: &DagView) -> DagRow {
    let utc = jiff::tz::TimeZone::UTC;
    DagRow {
        deployment: deployment.name.clone(),
        href: format!(
            "{}/d/{}/dags/{}",
            page.base,
            path_segment(&deployment.name),
            path_segment(dag.dag_id.as_str())
        ),
        dag_id: dag.dag_id.clone(),
        paused: dag.trigger_state == Some(TriggerState::Paused),
        starts: match dag.trigger.as_ref().and_then(|t| t["kind"].as_str()) {
            None | Some("none") => Starts::ManualOnly,
            Some("cron" | "every" | "once") => Starts::FireTimes,
            Some(_) => Starts::Other,
        },
        trigger_kind: match dag.trigger.as_ref().and_then(|t| t["kind"].as_str()) {
            None | Some("none") => "Manual",
            Some("cron" | "every" | "once") => "Schedule",
            Some("run_of") => "Run of",
            Some("chained") => "Chained",
            Some("event" | "event_named") => "Event",
            Some("parcels") => "Parcels",
            Some(_) => "Other",
        },
        schedule: dag.trigger.as_ref().map_or_else(
            || "-".to_owned(),
            |t| trigger_text(t, page.zone.as_ref().unwrap_or(&utc)),
        ),
        tags: dag.tags.clone(),
        description: dag.description.clone().unwrap_or_default(),
        location: dag.location.as_ref().map(location).unwrap_or_default(),
        conflict: dag.conflict.as_ref().is_some_and(|c| !c.is_empty()),
        held: dag.held.as_ref().map(|h| h.reason.clone()),
        messages: Accepted::messages(dag),
        parcels: Accepted::parcels(dag),
    }
}

/// Where a DAG is defined, as the CLI writes it: `root:path`.
fn location(at: &LocationView) -> String {
    format!("{}:{}", at.root, at.path)
}

/// `template` as HTML with `status`; a template that fails to render (a bug) is a 500.
pub fn render(template: &impl Template, status: StatusCode) -> Response {
    match template.render() {
        Ok(html) => (status, Html(html)).into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("the page couldn't be rendered: {error}"),
        )
            .into_response(),
    }
}
