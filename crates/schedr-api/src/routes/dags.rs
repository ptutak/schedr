//! DAGs and their import errors: listed, read, paused and unpaused.

use super::{
    Accepted, Ahead, ApiError, ApiResult, ApiState, Bytes, Command, CommandView, DagList, DagView,
    DagsQuery, ErrorBody, Extension, Held, ImportErrorList, ImportErrorView, Json, LimitView,
    ParamFieldView, Path, PauseRequest, Query, QueryRejection, RequestKey, State, User, known_dag,
    optional_body, page_of, parse_dag_id, submit,
};

/// Every DAG not removed, in ID order, or a page of them (`page`, `limit`; decision 517): the
/// answer then says what follows (`more`, `pages_ahead`, `more_past`).
#[utoipa::path(get, path = "/api/v1/dags", tag = "dags", params(DagsQuery),
    responses((status = 200, body = DagList), (status = 400, body = ErrorBody)))]
pub async fn list_dags(
    State(state): State<ApiState>,
    query: Result<Query<DagsQuery>, QueryRejection>,
) -> ApiResult<DagList> {
    let Query(query) = query.map_err(|e| ApiError::BadRequest(e.body_text()))?;
    let paged = (query.page.is_some() || query.limit.is_some())
        .then(|| page_of(query.page, query.limit))
        .transpose()?;
    let dags = state.db.stored_dags().await?;
    let held = Held::by_file(&state.db.current_import_errors().await?);
    let mut listed = dags.iter().filter(|d| !d.removed);
    let Some((limit, offset)) = paged else {
        return Ok(Json(DagList {
            dags: listed.map(|d| DagView::of(d, &held)).collect(),
            ahead: None,
        }));
    };
    let skip = usize::try_from(offset).unwrap_or(usize::MAX);
    let take = usize::try_from(limit).unwrap_or(usize::MAX);
    let page = listed
        .by_ref()
        .skip(skip)
        .take(take)
        .map(|d| DagView::of(d, &held))
        .collect();
    let looked_at = usize::try_from(Ahead::looked_at(limit)).unwrap_or(usize::MAX);
    let following = u64::try_from(listed.take(looked_at).count()).unwrap_or(u64::MAX);
    Ok(Json(DagList {
        dags: page,
        ahead: Some(Ahead::of(following, limit)),
    }))
}

/// The files of each DAG root's current code that failed to import (decision 66). A DAG
/// defined in such a file keeps its last good version (still listed) but is held: no run is
/// created and manual triggers are refused until the file is fixed (decision 72). A timeout or
/// a runner that died holds nothing: the file is parsed again (72.2). Fixing the file and
/// syncing the root makes the entry go.
#[utoipa::path(get, path = "/api/v1/import-errors", tag = "dags",
    responses((status = 200, body = ImportErrorList)))]
pub async fn list_import_errors(State(state): State<ApiState>) -> ApiResult<ImportErrorList> {
    let errors = state.db.current_import_errors().await?;
    Ok(Json(ImportErrorList {
        errors: errors.iter().map(ImportErrorView::from).collect(),
    }))
}

/// One DAG.
#[utoipa::path(get, path = "/api/v1/dags/{dag_id}", tag = "dags",
    params(("dag_id" = String, Path, description = "The DAG's ID")),
    responses((status = 200, body = DagView), (status = 404, body = ErrorBody)))]
pub async fn get_dag(
    State(state): State<ApiState>,
    Path(dag_id): Path<String>,
) -> ApiResult<DagView> {
    let dag_id = parse_dag_id(&dag_id)?;
    let dag = known_dag(&state, &dag_id).await?;
    let held = Held::by_file(&state.db.current_import_errors().await?);
    let mut view = DagView::of(&dag, &held);
    if let Some(current) = &dag.current {
        if let Some(params) = &current.dag.params {
            view.params = ParamFieldView::of(params);
        }
        if current.dag.tasks.iter().any(|t| !t.connections.is_empty()) {
            let root = &current.dag.location.root;
            view.warnings = state
                .db
                .current_connections(root)
                .await?
                .problems(&current.dag);
        }
        let limited = current.dag.max_active_tasks.is_some()
            || current.dag.tasks.iter().any(|t| {
                t.settings.max_active.is_some() || t.settings.max_active_per_run.is_some()
            });
        if limited {
            let counts = state.db.active_counts(&dag_id).await?;
            view.limits = LimitView::of(&current.dag, &counts);
        }
    }
    Ok(Json(view))
}

/// Pause a DAG: the scheduler creates no runs of it (optionally cancelling those in
/// progress). Applied by the master; poll the command for the decision.
#[utoipa::path(post, path = "/api/v1/dags/{dag_id}/pause", tag = "dags",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's for this request: sent again with it, it is the command stored the first time (B140)"),
        ("dag_id" = String, Path, description = "The DAG's ID")),
    request_body(content = PauseRequest, description = "Optional; `{}` by default"),
    responses((status = 202, body = CommandView), (status = 400, body = ErrorBody)))]
pub async fn pause_dag(
    State(state): State<ApiState>,
    Path(dag_id): Path<String>,
    Extension(user): Extension<User>,
    key: RequestKey,
    body: Bytes,
) -> Accepted {
    let dag_id = parse_dag_id(&dag_id)?;
    let request: PauseRequest = optional_body(&body)?;
    submit(
        &state,
        &user,
        key,
        Command::PauseDag {
            dag_id,
            cancel_runs: request.cancel_runs,
        },
    )
    .await
}

/// Unpause a DAG. Applied by the master; poll the command for the decision.
#[utoipa::path(post, path = "/api/v1/dags/{dag_id}/unpause", tag = "dags",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's for this request: sent again with it, it is the command stored the first time (B140)"),
        ("dag_id" = String, Path, description = "The DAG's ID")),
    responses((status = 202, body = CommandView), (status = 400, body = ErrorBody)))]
pub async fn unpause_dag(
    State(state): State<ApiState>,
    Path(dag_id): Path<String>,
    Extension(user): Extension<User>,
    key: RequestKey,
) -> Accepted {
    let dag_id = parse_dag_id(&dag_id)?;
    submit(&state, &user, key, Command::UnpauseDag { dag_id }).await
}
