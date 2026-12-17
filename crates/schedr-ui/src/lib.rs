//! The web UI: server-rendered HTML pages over webservers' REST APIs (see archive/PROJECT.md, Web
//! UI).
//!
//! It is `schedr ui`, a role of its own talking only to webservers' JSON APIs (decision 21B),
//! one per deployment in its list (one the common case); `schedr standalone` serves it too,
//! calling its own API in process. Pages are askama templates (checked at compile time) with
//! one stylesheet of our own, light and dark (decision 26A and the user's style); times show
//! in UTC and in the browser's zone (a cookie its inline script sets); links follow
//! `X-Forwarded-Prefix`; the documentation is served at `/docs` from the image (28A).

use std::path::PathBuf;
use std::sync::Arc;

use crate::page::Page;

use axum::Router;
use axum::routing::{get, post};
use schedr_client::{Client, Transport};

mod actions;
mod ansi;
mod assets;
pub mod chart;
mod connections;
mod dag_filters;
pub mod deployments;
mod docs;
mod extensions;
pub mod graph;
mod imports;
pub mod live;
mod log_lines;
mod metrics;
pub mod page;
mod pager;
mod pages;
mod params_form;
pub mod postman_map;
mod postmen;
mod runs;
mod task_memory;
mod trigger_log;
mod trust;
mod workers;

#[cfg(test)]
mod tests;

/// One deployment the UI shows: a webserver's API, by the name the UI gives it.
#[derive(Debug)]
pub struct Deployment<T> {
    /// Its name in the UI and in URLs (`/d/<name>/...`).
    pub name: String,
    /// Its webserver's API.
    pub client: Client<T>,
    /// How the UI proves itself to that webserver, as the UI's panel says it: `none`,
    /// `token`, `mTLS`, `token and mTLS`, or `in process` (standalone's own API).
    pub proof: &'static str,
}

impl<T> Ui<T> {
    /// The context of a page this UI serves for a request with `headers`: its documentation
    /// linked if it has it, its header the federated postman UI's where it lists postmen (agy's
    /// review of M5.4g: a 404 there linked to the deployments' pages).
    #[must_use]
    pub fn page(&self, headers: &axum::http::HeaderMap) -> Page {
        let mut page = Page::new(headers);
        page.docs = self.docs_dir.is_some();
        page.postmen = !self.postmen.is_empty();
        page
    }
}

/// A postman the federated postman UI shows (`[[ui.postmen]]`, decision note 97).
#[derive(Debug)]
pub struct Postman<T> {
    /// Its name in the UI's config.
    pub name: String,
    /// How its view port is reached.
    pub transport: T,
    /// How the UI proves itself to it.
    pub proof: &'static str,
}

/// What the UI serves.
#[derive(Debug)]
pub struct Ui<T> {
    /// The deployments it shows, in the order given (one the common case).
    pub deployments: Vec<Deployment<T>>,
    /// The postmen it shows instead (`[[ui.postmen]]`, decision note 97): the federated postman
    /// UI, its one page their map; never both.
    pub postmen: Vec<Postman<T>>,
    /// Where the documentation site is (`[ui] docs_dir`); none: no `/docs`.
    pub docs_dir: Option<PathBuf>,
    /// Who the person using it is (`[ui.auth]`; standalone's: `[webserver.auth]`, one port).
    pub auth: schedr_api::auth::Auth,
    /// How its live pages are paced.
    pub timings: live::UiTimings,
    /// Its own configuration, masked (its node's panel on the Deployments page; standalone's:
    /// the process's).
    pub config: serde_json::Value,
    /// Its process's ID (empty: not known): in standalone the webserver's, which draws the UI
    /// inside that process.
    pub process_id: String,
    /// Its host (empty: not known).
    pub host: String,
}

/// The actions' routes (POSTs, see `actions`).
fn action_routes<T: Transport + Send + Sync + 'static>() -> Router<Arc<Ui<T>>> {
    Router::new()
        .route(
            "/d/{deployment}/dags/{dag}/trigger/restart",
            post(actions::restart_trigger::<T>),
        )
        .route(
            "/d/{deployment}/dags/{dag}/trigger/skip",
            post(actions::skip_trigger_run::<T>),
        )
        .route(
            "/d/{deployment}/dags/{dag}/trigger/run-event",
            post(actions::run_event::<T>),
        )
        .route(
            "/d/{deployment}/dags/{dag}/sensors/{sensor}/switch-on",
            post(actions::switch_on::<T>),
        )
        .route(
            "/d/{deployment}/dags/{dag}/pause",
            post(actions::pause::<T>),
        )
        .route(
            "/d/{deployment}/dags/{dag}/unpause",
            post(actions::unpause::<T>),
        )
        .route(
            "/d/{deployment}/dags/{dag}/trigger",
            post(actions::trigger::<T>),
        )
        .route(
            "/d/{deployment}/runs/{run}/cancel",
            post(actions::cancel_run::<T>),
        )
        .route(
            "/d/{deployment}/dags/{dag}/backfill",
            post(actions::backfill::<T>),
        )
        .route(
            "/d/{deployment}/backfills/{backfill}/cancel",
            post(actions::cancel_backfill::<T>),
        )
        .route(
            "/d/{deployment}/runs/{run}/tasks/{task}/{action}",
            post(actions::task::<T>),
        )
        .route(
            "/d/{deployment}/workers/{worker}/{action}",
            post(actions::worker::<T>),
        )
}

/// The UI's routes: `/` (the DAGs), `/d/<deployment>/dags/<dag>`, `/runs`,
/// `/d/<deployment>/runs/<run>` (and its tasks' panels and log tails), `/deployments`,
/// `/metrics`, `/workers`, `/connections` (and its checks and tests), the
/// actions (POSTs, see `actions`), `/events`, `/time`, `/assets/...`, `/docs/...`.
/// Every answer varies with `X-Forwarded-Prefix` (its links do), so a cache keeps them apart.
pub fn router<T: Transport + Send + Sync + 'static>(ui: Ui<T>) -> Router {
    if !ui.postmen.is_empty() {
        return postmen_router(ui);
    }
    let relays = Arc::new(live::Relays::new(ui.deployments.len()));
    let state = Arc::new(ui);
    Router::new()
        .route("/", get(pages::dags::<T>))
        .route("/d/{deployment}/dags/{dag}", get(pages::dag::<T>))
        .route("/runs", get(runs::list::<T>))
        .route("/d/{deployment}/runs/{run}", get(runs::run::<T>))
        .route(
            "/d/{deployment}/runs/{run}/tasks/{task}",
            get(runs::panel::<T>),
        )
        .route(
            "/d/{deployment}/runs/{run}/tasks/{task}/output.json",
            get(runs::output_download::<T>),
        )
        .route(
            "/d/{deployment}/runs/{run}/tasks/{task}/log.txt",
            get(runs::log_download::<T>),
        )
        .route("/deployments", get(deployments::list::<T>))
        .route("/metrics", get(metrics::page::<T>))
        .route("/extensions", get(extensions::list::<T>))
        .route("/extensions/{name}", get(extensions::page::<T>))
        .route("/metrics/chart", get(metrics::node_chart::<T>))
        .route("/workers", get(workers::list::<T>))
        .route("/connections", get(connections::list::<T>))
        .route(
            "/d/{deployment}/connections/check",
            post(connections::check::<T>),
        )
        .route(
            "/d/{deployment}/connections/{name}/test",
            post(connections::test::<T>),
        )
        .route(
            "/d/{deployment}/connections/commands/{command}",
            get(connections::poll::<T>),
        )
        .route("/import-errors", get(imports::list::<T>))
        .route("/import-errors/count", get(imports::nav_count::<T>))
        .route("/import-errors/notice", get(imports::notice::<T>))
        .route("/time", get(actions::time))
        .merge(action_routes::<T>())
        .route(
            "/d/{deployment}/commands/{command}",
            get(actions::command::<T>),
        )
        .route("/events", get(live::events::<T>))
        .route(
            "/d/{deployment}/runs/{run}/tasks/{task}/tail",
            get(live::tail::<T>),
        )
        .route(
            "/d/{deployment}/dags/{dag}/trigger/log",
            get(trigger_log::log::<T>),
        )
        .route(
            "/d/{deployment}/dags/{dag}/trigger/tail",
            get(trigger_log::tail::<T>),
        )
        .route("/assets/style.css", get(assets::style))
        .route("/assets/live.js", get(assets::live))
        .route("/assets/pan-zoom.js", get(assets::pan_zoom))
        .route(assets::PANZOOM_PATH, get(assets::panzoom))
        .route(assets::HTMX_PATH, get(assets::htmx))
        .route("/docs", get(docs::to_index))
        .route("/docs/", get(docs::index::<T>))
        .route("/docs/{*path}", get(docs::file::<T>))
        .fallback(pages::not_found::<T>)
        .layer(axum::Extension(relays))
        .layer(axum::middleware::from_fn_with_state(
            Arc::clone(&state),
            signed_in::<T>,
        ))
        .layer(axum::middleware::from_fn(actions::guard))
        .layer(axum::middleware::map_response(vary_on_prefix))
        .with_state(state)
}

/// The federated postman UI's routes (decision note 97): its one page, the assets and the
/// documentation, signed in as the usual pages are.
fn postmen_router<T: Transport + Send + Sync + 'static>(ui: Ui<T>) -> Router {
    let state = Arc::new(ui);
    Router::new()
        .route("/", get(postmen::page::<T>))
        .route("/time", get(actions::time))
        .route("/assets/style.css", get(assets::style))
        .route("/assets/live.js", get(assets::live))
        .route("/assets/pan-zoom.js", get(assets::pan_zoom))
        .route(assets::PANZOOM_PATH, get(assets::panzoom))
        .route(assets::HTMX_PATH, get(assets::htmx))
        .route("/docs", get(docs::to_index))
        .route("/docs/", get(docs::index::<T>))
        .route("/docs/{*path}", get(docs::file::<T>))
        .fallback(pages::not_found::<T>)
        .layer(axum::middleware::from_fn_with_state(
            Arc::clone(&state),
            signed_in::<T>,
        ))
        .layer(axum::middleware::from_fn(actions::guard))
        .layer(axum::middleware::map_response(vary_on_prefix))
        .with_state(state)
}

/// Who the person is, by the UI's `auth` (refused: 401, a sign-in prompt in `basic` mode),
/// their name carried to the webservers with every call made for this request
/// ([`schedr_client::USER`]). The stylesheet and scripts are served to anyone (the sign-in
/// page needs them).
async fn signed_in<T: Transport>(
    axum::extract::State(ui): axum::extract::State<Arc<Ui<T>>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;
    if request.uri().path().starts_with("/assets/") {
        return next.run(request).await;
    }
    match ui
        .auth
        .user(request.headers(), schedr_api::auth::Via::Unproven)
        .await
    {
        Ok(user) => schedr_client::USER.scope(user, next.run(request)).await,
        Err(refused) => {
            let page = ui.page(request.headers());
            let htmx = request.headers().contains_key("hx-request");
            ui.auth.refusal(&refused, |message| {
                if htmx {
                    axum::response::Html(format!(
                        "<div class=\"banner warning\"><strong>Not signed in</strong>: {}</div>",
                        ansi::to_html(message)
                    ))
                    .into_response()
                } else {
                    pages::error_page(
                        &page,
                        "Not signed in",
                        message,
                        axum::http::StatusCode::UNAUTHORIZED,
                    )
                }
            })
        }
    }
}

/// Every answer varies with the prefix, and may not be shown in another site's frame (its
/// buttons can't be clicked through one: clickjacking).
async fn vary_on_prefix(mut response: axum::response::Response) -> axum::response::Response {
    use axum::http::{HeaderValue, header};
    let headers = response.headers_mut();
    headers.append(header::VARY, HeaderValue::from_static(page::PREFIX_HEADER));
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("frame-ancestors 'none'"),
    );
    response
}
