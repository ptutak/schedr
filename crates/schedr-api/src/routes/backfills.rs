//! Backfills: created, listed, read and cancelled.

use super::{
    Accepted, ApiError, ApiResult, ApiState, BackfillList, BackfillRequest, BackfillView, Bytes,
    Command, CommandView, ErrorBody, Extension, Json, Path, RequestKey, State, User, known_dag,
    parse_dag_id, parse_uuid, read_body, refuse_nul, submit,
};

/// Create a backfill (`schedr runs backfill`, decisions 363, 364, 400-404): a run per fire time
/// of the range with no successful, queued or running run (every one with `all`), oldest first,
/// behind the other kinds of runs. Applied by the master; the command's result has the counts
/// and the backfill's ID (its own).
#[utoipa::path(post, path = "/api/v1/dags/{dag_id}/backfills", tag = "runs",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's for this request: sent again with it, it is the command stored the first time (B140)"),
        ("dag_id" = String, Path, description = "The DAG's ID")),
    request_body(content = BackfillRequest),
    responses((status = 202, body = CommandView), (status = 400, body = ErrorBody)))]
pub async fn create_backfill(
    State(state): State<ApiState>,
    Path(dag_id): Path<String>,
    Extension(user): Extension<User>,
    key: RequestKey,
    body: Bytes,
) -> Accepted {
    let dag_id = parse_dag_id(&dag_id)?;
    let request: BackfillRequest =
        read_body(&body).map_err(|why| ApiError::BadRequest(format!("invalid body: {why}")))?;
    refuse_nul(request.params.as_ref())?;
    submit(
        &state,
        &user,
        key,
        Command::Backfill(schedr_model::commands::BackfillRequest {
            dag_id,
            from: request.from,
            to: request.to,
            all: request.all,
            params: request.params,
            dry_run: request.dry_run,
        }),
    )
    .await
}

/// How many backfills a DAG's list shows: its newest.
pub(super) const DAG_BACKFILLS: u32 = 50;

/// A DAG's backfills, newest first (the 50 newest), with their runs by state (decision 403).
#[utoipa::path(get, path = "/api/v1/dags/{dag_id}/backfills", tag = "runs",
    params(("dag_id" = String, Path, description = "The DAG's ID")),
    responses((status = 200, body = BackfillList), (status = 404, body = ErrorBody)))]
pub async fn list_dag_backfills(
    State(state): State<ApiState>,
    Path(dag_id): Path<String>,
) -> ApiResult<BackfillList> {
    let dag_id = parse_dag_id(&dag_id)?;
    known_dag(&state, &dag_id).await?;
    let backfills = state.db.dag_backfills(&dag_id, DAG_BACKFILLS).await?;
    Ok(Json(BackfillList {
        backfills: backfills.iter().map(BackfillView::from).collect(),
    }))
}

/// A backfill, with its runs by state (`schedr runs backfill` prints its ID).
#[utoipa::path(get, path = "/api/v1/backfills/{backfill_id}", tag = "runs",
    params(("backfill_id" = String, Path, description = "The backfill's ID")),
    responses((status = 200, body = BackfillView), (status = 400, body = ErrorBody),
        (status = 404, body = ErrorBody)))]
pub async fn get_backfill(
    State(state): State<ApiState>,
    Path(backfill_id): Path<String>,
) -> ApiResult<BackfillView> {
    let backfill_id = parse_uuid(&backfill_id, "backfill")?;
    let backfill = state
        .db
        .backfill(&backfill_id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("no backfill `{backfill_id}`")))?;
    Ok(Json(BackfillView::from(&backfill)))
}

/// Cancel a backfill (`schedr runs cancel --backfill`, decision 402): its queued and running
/// runs; the finished ones stay as they are. Applied by the master; poll the command.
#[utoipa::path(post, path = "/api/v1/backfills/{backfill_id}/cancel", tag = "runs",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's for this request: sent again with it, it is the command stored the first time (B140)"),
        ("backfill_id" = String, Path, description = "The backfill's ID")),
    responses((status = 202, body = CommandView), (status = 400, body = ErrorBody)))]
pub async fn cancel_backfill(
    State(state): State<ApiState>,
    Path(backfill_id): Path<String>,
    Extension(user): Extension<User>,
    key: RequestKey,
) -> Accepted {
    let backfill_id = parse_uuid(&backfill_id, "backfill")?;
    submit(&state, &user, key, Command::CancelBackfill { backfill_id }).await
}
