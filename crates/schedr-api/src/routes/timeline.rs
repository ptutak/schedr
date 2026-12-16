//! The timelines of a run and of a DAG.

use super::{
    ApiError, ApiResult, ApiState, ErrorBody, Json, Path, Query, QueryRejection, State,
    TimelineLineView, TimelineList, known_run, parse_dag_id,
};

/// Which lines of a timeline.
#[derive(Debug, serde::Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct TimelineQuery {
    /// How many, 100 by default and 1,000 at most.
    pub limit: Option<u32>,
    /// Those older than this line (its `id`).
    pub before: Option<i64>,
}

/// How many lines a timeline lists by default, and at most.
pub(super) const TIMELINE_LINES: u32 = 100;

pub(super) const MAX_TIMELINE_LINES: u32 = 1_000;

/// A run's timeline, newest first (M5.3k): what the master did about it and its tasks, and why.
#[utoipa::path(get, path = "/api/v1/runs/{run_id}/timeline", tag = "runs",
    params(("run_id" = String, Path, description = "The run's ID"), TimelineQuery),
    responses((status = 200, body = TimelineList), (status = 400, body = ErrorBody),
        (status = 404, body = ErrorBody)))]
pub async fn run_timeline(
    State(state): State<ApiState>,
    Path(run_id): Path<String>,
    query: Result<Query<TimelineQuery>, QueryRejection>,
) -> ApiResult<TimelineList> {
    let Query(query) = query.map_err(|e| ApiError::BadRequest(e.body_text()))?;
    let run = known_run(&state, &run_id).await?;
    let limit = timeline_limit(&query)?;
    let lines = state.db.run_timeline(&run.id, limit, query.before).await?;
    Ok(Json(timeline_list(lines)))
}

/// A DAG's own timeline, newest first (M5.3k): its trigger's, no run's.
#[utoipa::path(get, path = "/api/v1/dags/{dag_id}/timeline", tag = "dags",
    params(("dag_id" = String, Path, description = "The DAG's ID"), TimelineQuery),
    responses((status = 200, body = TimelineList), (status = 400, body = ErrorBody)))]
pub async fn dag_timeline(
    State(state): State<ApiState>,
    Path(dag_id): Path<String>,
    query: Result<Query<TimelineQuery>, QueryRejection>,
) -> ApiResult<TimelineList> {
    let Query(query) = query.map_err(|e| ApiError::BadRequest(e.body_text()))?;
    let id = parse_dag_id(&dag_id)?;
    let limit = timeline_limit(&query)?;
    let lines = state.db.dag_timeline(&id, limit, query.before).await?;
    Ok(Json(timeline_list(lines)))
}

pub(super) fn timeline_limit(query: &TimelineQuery) -> Result<usize, ApiError> {
    let limit = query.limit.unwrap_or(TIMELINE_LINES);
    if limit == 0 || limit > MAX_TIMELINE_LINES {
        return Err(ApiError::BadRequest(format!(
            "limit: from 1 to {MAX_TIMELINE_LINES}, got {limit}"
        )));
    }
    Ok(usize::try_from(limit).unwrap_or(usize::MAX))
}

pub(super) fn timeline_list(lines: Vec<schedr_db::timeline::StoredLine>) -> TimelineList {
    use schedr_db::timeline::About;
    let lines = lines
        .into_iter()
        .map(|stored| {
            let (task_id, map_index) = match stored.line.about {
                About::Run {
                    task: Some((task, index)),
                    ..
                } => (Some(task), index),
                _ => (None, None),
            };
            TimelineLineView {
                id: stored.id,
                at: stored.line.at,
                level: stored.line.level.as_str().to_owned(),
                task_id,
                map_index,
                // Masked when read, as a trigger's error is: a worker's reason may say anything.
                message: schedr_config::masked::mask_text(&stored.line.message),
            }
        })
        .collect();
    TimelineList { lines }
}
