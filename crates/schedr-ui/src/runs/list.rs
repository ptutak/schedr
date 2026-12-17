//! The runs page: its query, its cursor, the runs of every deployment merged.

use super::*;
use schedr_model::RunState;

/// The run states, as the filter offers them.
pub(super) const RUN_STATES: [&str; 5] = [
    RunState::Queued.as_str(),
    RunState::Running.as_str(),
    RunState::Success.as_str(),
    RunState::Failed.as_str(),
    RunState::Cancelled.as_str(),
];

/// The runs list's query: filters and the page.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ListQuery {
    /// Only this deployment's runs.
    #[serde(default)]
    pub deployment: Option<String>,
    /// Only the runs of DAGs whose ID holds this, in any case.
    #[serde(default)]
    pub dag: Option<String>,
    /// Only runs in this state.
    #[serde(default)]
    pub state: Option<String>,
    /// The page, from 1 (decision 517), with one deployment shown.
    #[serde(default)]
    pub page: Option<u32>,
    /// Every deployment's (the All view, DN39): the runs triggered before this moment...
    #[serde(default)]
    pub before: Option<Timestamp>,
    /// ...or at it, with a lower ID than this run (Next).
    #[serde(default)]
    pub before_run: Option<String>,
    /// The runs triggered after this moment...
    #[serde(default)]
    pub after: Option<Timestamp>,
    /// ...or at it, with a greater ID than this run (Previous).
    #[serde(default)]
    pub after_run: Option<String>,
    /// `oldest=1`: the oldest runs (Oldest).
    #[serde(default)]
    pub oldest: Option<String>,
}

/// Where the All view is (DN39): its runs read from a cursor, no page numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Place {
    /// The newest runs, or those before the cursor (Next): newest first.
    Older,
    /// Those after the cursor (Previous), or the oldest: read oldest first, shown newest first.
    Newer,
}

impl ListQuery {
    /// The filters with an empty value dropped (a form sends `dag=` for "any").
    pub(super) fn normalised(mut self) -> Self {
        for value in [
            &mut self.deployment,
            &mut self.dag,
            &mut self.state,
            &mut self.before_run,
            &mut self.after_run,
        ] {
            if value.as_deref().is_some_and(str::is_empty) {
                *value = None;
            }
        }
        self
    }

    /// The page shown, from 1.
    pub(super) fn page(&self) -> u32 {
        self.page.unwrap_or(1).max(1)
    }

    /// This query's URL with its filters (in the address, so the live update keeps them) and
    /// `place` (a page, a cursor; empty: the first).
    pub(super) fn href(&self, base: &str, place: &str) -> String {
        let mut url = format!("{base}/runs");
        let mut sep = '?';
        for (key, value) in [
            ("deployment", &self.deployment),
            ("dag", &self.dag),
            ("state", &self.state),
        ] {
            if let Some(value) = value {
                let _ = write!(url, "{sep}{key}={}", path_segment(value));
                sep = '&';
            }
        }
        if !place.is_empty() {
            let _ = write!(url, "{sep}{place}");
        }
        url
    }

    /// This query's URL at page `number`.
    pub(super) fn page_href(&self, base: &str, number: u32) -> String {
        self.href(base, &format!("page={number}"))
    }

    /// The All view's place and its cursor's moment and run (DN39).
    pub(super) fn place(&self) -> (Place, Option<(Timestamp, Option<String>)>) {
        match (self.after, self.before, self.oldest.is_some()) {
            // An `oldest` other than 1 is the newest page.
            (Some(after), _, _) => (Place::Newer, Some((after, self.after_run.clone()))),
            (None, _, true) if self.oldest.as_deref() == Some("1") => (Place::Newer, None),
            (None, before, _) => (
                Place::Older,
                before.map(|before| (before, self.before_run.clone())),
            ),
        }
    }
}

/// The All view's buttons (DN39): each one's address, none where there is nothing that way.
#[derive(Debug, Clone, Default)]
pub struct Cursor {
    /// The newest runs.
    pub newest: Option<String>,
    /// The runs just newer than these.
    pub previous: Option<String>,
    /// The runs just older than these.
    pub next: Option<String>,
    /// The oldest runs.
    pub oldest: Option<String>,
}

/// A run's place for a cursor: its trigger moment and ID, escaped for an address.
pub(super) fn at(run: &ListedRun) -> (String, String) {
    (
        path_segment(&run.triggered_at.to_string()),
        path_segment(&run.run_id),
    )
}

/// A run in a list.
#[derive(Debug, Clone)]
pub struct RunRow {
    /// Its deployment.
    pub deployment: String,
    /// Its page.
    pub href: String,
    /// Its DAG's page.
    pub dag_href: String,
    /// Its ID.
    pub run_id: String,
    /// Its DAG.
    pub dag_id: String,
    /// `scheduled`, `manual`, ...; a backfill's run with its place, `backfill 3/31`.
    pub kind: String,
    /// Its state (also its CSS class).
    pub state: String,
    /// The moment it is for, as people read it.
    pub planned_for: String,
    /// When it was triggered, as people read it.
    pub triggered_at: String,
    /// Who or what triggered it; for a run started by another (chained), `run …` and the
    /// last 8 characters of that run's ID.
    pub triggered_by: String,
    /// The run that started it (chained): its page and its whole ID.
    pub parent: Option<(String, String)>,
    /// When it ended, as people read it; empty while it runs.
    pub ended_at: String,
    /// Why a `success` is yellow (decision 309), as people read it; empty if it isn't.
    pub late: String,
}

/// A run as listed, before it is shown: what orders the merged list.
pub(super) struct ListedRun {
    pub(super) deployment: usize,
    pub(super) run_id: String,
    pub(super) triggered_at: Timestamp,
    pub(super) view: RunView,
}

#[derive(Template)]
#[template(path = "runs.html")]
pub(super) struct RunsPage {
    pub(super) page: Page,
    pub(super) rows: Vec<RunRow>,
    pub(super) unavailable: Vec<String>,
    pub(super) several: bool,
    pub(super) deployments: Vec<String>,
    pub(super) states: [&'static str; 5],
    pub(super) query: ListQuery,
    pub(super) pager: Option<crate::pager::Pager>,
    /// The All view's buttons (DN39), instead of numbers.
    pub(super) cursor: Option<Cursor>,
    /// Not the first page or the newest runs: an empty one is "on this page".
    pub(super) paged: bool,
    /// The page's read was slow: it reads again on a change at most this often (ms).
    pub(super) every: Option<u128>,
    /// The deployments whose webserver matches only a whole DAG ID (older than 1.1).
    pub(super) whole_ids: Vec<String>,
    /// The deployments whose webserver lists only its first page (older than 1.2).
    pub(super) first_only: Vec<String>,
}

/// What an older webserver's answer to a later page, or to oldest first, says (see
/// [`runs_of`]).
pub(super) const NOT_THIS_PAGE: &str = "older than 1.2: it can't list this page";

/// One deployment's page of runs, and whether it matched the DAG field as a whole ID: a
/// webserver older than `dag_contains` (1.1) refuses it as an unknown parameter, so it is asked
/// for the whole DAG ID instead, rather than shown as unavailable (Codex's review of D500).
pub(super) async fn runs_of<T: Transport + Send + Sync>(
    client: &Client<T>,
    query: &AllRunsQuery,
) -> (Result<RunList, ClientError>, bool) {
    let answer = client.all_runs(query).await;
    // Older than paging (1.2): it refuses `page` (sent only past the first) and `order=asc`;
    // nothing of it on this page, said apart from a deployment that is down (agy's review of
    // M5.2j).
    let beyond_1_1 = query.page.is_some_and(|page| page > 1)
        || query.order == Some(schedr_api::views::ListOrder::Asc);
    if beyond_1_1
        && matches!(&answer, Err(ClientError::Server { status: 400, message })
            if message.contains("unknown field"))
    {
        let message = NOT_THIS_PAGE.to_owned();
        return (
            Err(ClientError::Server {
                status: 400,
                message,
            }),
            false,
        );
    }
    let Some(part) = &query.dag_contains else {
        return (answer, false);
    };
    if !matches!(&answer, Err(ClientError::Server { status: 400, message })
        if message.contains("dag_contains"))
    {
        return (answer, false);
    }
    let Ok(dag) = schedr_model::DagId::new(part.as_str()) else {
        return (
            Ok(RunList {
                runs: Vec::new(),
                ahead: None,
            }),
            true,
        );
    };
    let whole = AllRunsQuery {
        dag: Some(dag),
        dag_contains: None,
        ..query.clone()
    };
    (client.all_runs(&whole).await, true)
}

/// What the deployments asked answered for a page.
pub(super) struct Answers {
    pub(super) listed: Vec<ListedRun>,
    pub(super) unavailable: Vec<String>,
    pub(super) first_only: Vec<String>,
    pub(super) whole_ids: Vec<String>,
    /// The most any deployment has past its page.
    pub(super) ahead: schedr_api::views::Ahead,
    /// The read was slow: the page reads again at most this often (ms).
    pub(super) every: Option<u128>,
}

/// Nothing said to follow.
pub(super) const NOTHING_AHEAD: schedr_api::views::Ahead = schedr_api::views::Ahead {
    more: false,
    pages_ahead: 0,
    more_past: false,
};

/// Asks each deployment the list shows (every one, or the one chosen) for `api_query`, at
/// once.
pub(super) async fn ask<T: Transport + Send + Sync + 'static>(
    ui: &Arc<Ui<T>>,
    deployment: Option<&str>,
    api_query: &AllRunsQuery,
) -> Answers {
    let started = std::time::Instant::now();
    let mut asked = tokio::task::JoinSet::new();
    for index in 0..ui.deployments.len() {
        if deployment.is_some_and(|d| d != ui.deployments[index].name) {
            continue;
        }
        let (ui, api_query) = (Arc::clone(ui), api_query.clone());
        asked.spawn(schedr_client::for_same_user(async move {
            let (answer, whole) = runs_of(&ui.deployments[index].client, &api_query).await;
            (index, answer, whole)
        }));
    }
    let mut answers = asked.join_all().await;
    answers.sort_by_key(|(index, _, _)| *index);
    let mut out = Answers {
        listed: Vec::new(),
        unavailable: Vec::new(),
        first_only: Vec::new(),
        whole_ids: Vec::new(),
        ahead: NOTHING_AHEAD,
        every: (started.elapsed() > ui.timings.slow_read)
            .then(|| ui.timings.slow_read_wait.as_millis()),
    };
    for (index, answer, whole) in answers {
        let name = &ui.deployments[index].name;
        if whole {
            out.whole_ids.push(name.clone());
        }
        match answer {
            Ok(list) => {
                // An older webserver says nothing of what follows, and answers no later page.
                let theirs = list.ahead.unwrap_or(NOTHING_AHEAD);
                out.ahead.more |= theirs.more;
                out.ahead.pages_ahead = out.ahead.pages_ahead.max(theirs.pages_ahead);
                out.ahead.more_past |= theirs.more_past;
                out.listed
                    .extend(list.runs.into_iter().map(|view| ListedRun {
                        deployment: index,
                        run_id: view.run_id.to_string(),
                        triggered_at: view.triggered_at,
                        view,
                    }));
            }
            Err(ClientError::Server { message, .. }) if message == NOT_THIS_PAGE => {
                out.first_only.push(name.clone());
            }
            Err(error) => out.unavailable.push(format!("{name}: {error}")),
        }
    }
    out
}

/// Newest triggered first, then the greater run ID.
pub(super) fn newest_first(a: &ListedRun, b: &ListedRun) -> std::cmp::Ordering {
    (b.triggered_at, &b.run_id).cmp(&(a.triggered_at, &a.run_id))
}

/// `GET /runs`: the newest runs of every deployment (or one), merged by when they were
/// triggered. One deployment's are paged by number; every deployment's (the All view) from a
/// cursor, Newest, Previous, Next and Oldest, exact at any depth (the user, 2026-11-24, DN39).
pub async fn list<T: Transport + Send + Sync + 'static>(
    State(ui): State<Arc<Ui<T>>>,
    query: Result<Query<ListQuery>, QueryRejection>,
    uri: axum::http::Uri,
    headers: HeaderMap,
) -> Response {
    let page = ui.page(&headers);
    let query = match query {
        Ok(Query(query)) => query.normalised(),
        Err(rejection) => return bad_request_page(&page, &rejection.body_text()),
    };
    let mut follow = "kinds=run".to_owned();
    // A part of a DAG's ID can't pick the changes of one DAG: every run's change reads the
    // page again.
    if let Some(deployment) = &query.deployment {
        let _ = write!(follow, "&deployment={}", path_segment(deployment));
    }
    let here = uri
        .query()
        .map_or_else(|| "/runs".to_owned(), |q| format!("/runs?{q}"));
    let page = page.live(&follow, &here);
    let api_query = match api_query(&query) {
        Ok(q) => q,
        Err(message) => return bad_request_page(&page, &message),
    };
    let all_view = query.deployment.is_none() && ui.deployments.len() > 1;
    let (answers, pager, cursor) = if all_view {
        match all_view_page(&ui, &query, &api_query, &page.base).await {
            Ok((answers, cursor)) => (answers, None, Some(cursor)),
            // The newest page's own address, so the live update reads it (agy's review).
            Err(newest) => return axum::response::Redirect::to(&newest).into_response(),
        }
    } else {
        let mut answers = ask(&ui, query.deployment.as_deref(), &api_query).await;
        answers.listed.sort_by(newest_first);
        let pager = crate::pager::Pager::of(query.page(), answers.ahead, |n| {
            query.page_href(&page.base, n)
        });
        (answers, pager, None)
    };
    let rows = answers
        .listed
        .iter()
        .map(|r| run_row(&page, &ui.deployments[r.deployment], &r.view))
        .collect();
    let mut deployments: Vec<String> = ui.deployments.iter().map(|d| d.name.clone()).collect();
    deployments.sort();
    render(
        &RunsPage {
            several: ui.deployments.len() > 1,
            page,
            rows,
            unavailable: answers.unavailable,
            deployments,
            states: RUN_STATES,
            paged: query.page() > 1 || cursor.as_ref().is_some_and(|c| c.newest.is_some()),
            query,
            pager,
            cursor,
            every: answers.every,
            whole_ids: answers.whole_ids,
            first_only: answers.first_only,
        },
        StatusCode::OK,
    )
}

/// The query asking each deployment for a page and one more next to `cursor` at `place`.
pub(super) fn asked_at(
    api_query: &AllRunsQuery,
    place: Place,
    cursor: Option<&(Timestamp, Option<String>)>,
) -> AllRunsQuery {
    let mut asked = AllRunsQuery {
        limit: Some(PAGE_SIZE + 1),
        page: None,
        ..api_query.clone()
    };
    let (at, run) = cursor.map_or((None, None), |(at, run)| (Some(*at), run.clone()));
    if place == Place::Older {
        (asked.before, asked.before_run) = (at, run);
    } else {
        asked.order = Some(schedr_api::views::ListOrder::Asc);
        (asked.after, asked.after_run) = (at, run);
    }
    asked
}

/// The All view's runs at the query's place, newest first, and its buttons (DN39): each
/// deployment asked for a page and one more next to the cursor, the 50 nearest of them kept;
/// the one more says whether runs lie past them. Previous with no more than a page newer, every
/// deployment answering, is the newest page: its address, `Err`, to go to.
pub(super) async fn all_view_page<T: Transport + Send + Sync + 'static>(
    ui: &Arc<Ui<T>>,
    query: &ListQuery,
    api_query: &AllRunsQuery,
    base: &str,
) -> Result<(Answers, Cursor), String> {
    let size = usize::try_from(PAGE_SIZE).unwrap_or(usize::MAX);
    let (place, cursor) = query.place();
    let mut answers = ask(ui, None, &asked_at(api_query, place, cursor.as_ref())).await;
    let all_answered = answers.unavailable.is_empty() && answers.first_only.is_empty();
    if place == Place::Newer && cursor.is_some() && all_answered && answers.listed.len() <= size {
        return Err(query.href(base, ""));
    }
    if place == Place::Older {
        answers.listed.sort_by(newest_first);
    } else {
        answers.listed.sort_by(|a, b| newest_first(b, a));
    }
    let more = answers.listed.len() > size;
    answers.listed.truncate(size);
    if place == Place::Newer {
        answers.listed.reverse();
    }
    let (newer, older) = match place {
        Place::Older => (cursor.is_some(), more),
        Place::Newer => (more, cursor.is_some()),
    };
    // Newest from anywhere but the newest page, whatever answered there.
    let away = place == Place::Newer || cursor.is_some();
    let buttons = Cursor {
        newest: (newer || away).then(|| query.href(base, "")),
        previous: answers.listed.first().filter(|_| newer).map(|first| {
            let (at, run) = at(first);
            query.href(base, &format!("after={at}&after_run={run}"))
        }),
        next: answers.listed.last().filter(|_| older).map(|last| {
            let (at, run) = at(last);
            query.href(base, &format!("before={at}&before_run={run}"))
        }),
        oldest: older.then(|| query.href(base, "oldest=1")),
    };
    Ok((answers, buttons))
}

/// The API's query for a page of the list: its filters checked here, so a wrong one is the
/// page's 400 rather than every deployment's.
pub(super) fn api_query(query: &ListQuery) -> Result<AllRunsQuery, String> {
    let state = query
        .state
        .as_deref()
        .map(|s| RunState::named(s).ok_or("That isn't a run state."))
        .transpose()?;
    if (query.before_run.is_some() && query.before.is_none())
        || (query.after_run.is_some() && query.after.is_none())
    {
        return Err("A page's cursor needs its moment (`before` or `after`).".to_owned());
    }
    Ok(AllRunsQuery {
        dag: None,
        dag_contains: query.dag.clone(),
        state,
        limit: Some(PAGE_SIZE),
        page: Some(query.page()),
        ..AllRunsQuery::default()
    })
}

/// A run's row in a list (also the DAG page's).
pub fn run_row<T>(page: &Page, deployment: &Deployment<T>, run: &RunView) -> RunRow {
    let at = format!("{}/d/{}", page.base, path_segment(&deployment.name));
    RunRow {
        deployment: deployment.name.clone(),
        href: format!("{at}/runs/{}", path_segment(run.run_id.as_str())),
        dag_href: format!("{at}/dags/{}", path_segment(run.dag_id.as_str())),
        run_id: run.run_id.to_string(),
        dag_id: run.dag_id.clone(),
        kind: run.kind_label(),
        state: run.state.clone(),
        planned_for: page.column_time(&run.planned_for),
        triggered_at: page.column_time(&run.triggered_at),
        triggered_by: run.parent_run_id.as_ref().map_or_else(
            || run.triggered_by.clone(),
            |parent| format!("run …{}", crate::deployments::short(parent.as_str())),
        ),
        parent: run.parent_run_id.as_ref().map(|parent| {
            (
                format!("{at}/runs/{}", path_segment(parent.as_str())),
                parent.to_string(),
            )
        }),
        ended_at: run
            .ended_at
            .map(|t| page.column_time(&t))
            .unwrap_or_default(),
        late: run
            .late_failure
            .as_deref()
            .map(late_said)
            .unwrap_or_default(),
    }
}
