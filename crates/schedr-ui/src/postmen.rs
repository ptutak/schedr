//! The federated postman UI's one page (decision notes 61 and 97): every postman the UI lists
//! asked at once for its view, their map, the warnings it marks, the names, and each clicked
//! thing's panel under the map. A filter by name prefix narrows it.

use std::sync::Arc;
use std::time::Instant;

use askama::Template;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use schedr_client::{ApiRequest, Method, Transport};
use serde::Deserialize;

use crate::Ui;
use crate::deployments::NodePanel;
use crate::page::Page;
use crate::pages::render;
use crate::postman_map::{self, Asked, Map};

/// The page's filter.
#[derive(Debug, Default, Deserialize)]
pub struct Filter {
    /// Only what is under this name prefix (as `EventNamed(prefix=...)`); empty: all.
    #[serde(default)]
    pub prefix: String,
}

#[derive(Template)]
#[template(path = "postmen.html")]
struct PostmenPage {
    page: Page,
    map: Map,
    panels: Vec<NodePanel>,
    prefix: String,
    asked: usize,
}

/// Every postman's view, asked at once, each with how long it took.
async fn ask_all<T: Transport + Send + Sync + 'static>(ui: &Arc<Ui<T>>) -> Vec<Asked> {
    let mut asked = tokio::task::JoinSet::new();
    for index in 0..ui.postmen.len() {
        let ui = Arc::clone(ui);
        asked.spawn(async move {
            let started = Instant::now();
            let postman = &ui.postmen[index];
            let answer = postman
                .transport
                .send(ApiRequest {
                    method: Method::Get,
                    path: schedr_api::messages::VIEW_PATH.to_owned(),
                    body: None,
                    key: None,
                })
                .await
                .map_err(|e| e.to_string())
                .and_then(|response| {
                    if response.status == 200 {
                        serde_json::from_value(response.body)
                            .map_err(|e| format!("its view doesn't read: {e}"))
                    } else {
                        // Its error said in JSON, as the view port says them; else the status.
                        let said = response.body["error"].as_str().map_or_else(
                            || format!("answered {}", response.status),
                            |error| format!("answered {}: {error}", response.status),
                        );
                        Err(said)
                    }
                });
            (
                index,
                Asked {
                    name: postman.name.clone(),
                    answer,
                    took: started.elapsed(),
                },
            )
        });
    }
    let mut answers = asked.join_all().await;
    answers.sort_by_key(|(index, _)| *index);
    answers.into_iter().map(|(_, asked)| asked).collect()
}

/// `GET /`: the map of every postman.
pub async fn page<T: Transport + Send + Sync + 'static>(
    State(ui): State<Arc<Ui<T>>>,
    Query(filter): Query<Filter>,
    headers: HeaderMap,
) -> Response {
    let page = ui.page(&headers);
    let asked = ask_all(&ui).await;
    let prefix = filter.prefix.trim().to_owned();
    let map = postman_map::map(
        &asked,
        &prefix,
        (jiff::Timestamp::now(), ui.timings.postman_stale),
    );
    let panels = map.panels.clone();
    render(
        &PostmenPage {
            page,
            map,
            panels,
            prefix,
            asked: asked.len(),
        },
        StatusCode::OK,
    )
}
