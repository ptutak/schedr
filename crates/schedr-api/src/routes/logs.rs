//! Task logs: where they are, read in parts.

use super::{
    ApiError, ApiResult, ApiState, ErrorBody, Json, LogChunk, LogFetchError, LogQuery,
    MASK_CONTEXT, MAX_CHUNK, MIN_CHUNK, NoInstance, Path, Query, QueryRejection, State, TaskId,
    instance_of, known_run, mapped_count, masked_lines,
};
use crate::logs::{PartEnd, PartStart};
use schedr_model::WorkId;
use schedr_model::WorkerId;

/// Where an attempt's log is: its ID, its worker, and the worker's log endpoint.
pub(crate) struct LogPlace {
    pub(crate) attempt_id: WorkId,
    pub(crate) worker_id: WorkerId,
    pub(crate) endpoint: String,
}

/// The log of try `try_number` of `run_id`'s `task_id` (`map_index` its instance): where it
/// is; not found, or unavailable, as [`get_log`] says.
pub(crate) async fn log_source(
    state: &ApiState,
    (run_id, task_id): (&str, String),
    try_number: u32,
    map_index: Option<i32>,
) -> Result<LogPlace, ApiError> {
    let task_id = TaskId::new(task_id).map_err(|e| ApiError::BadRequest(e.to_string()))?;
    let run_id = known_run(state, run_id).await?.id;
    let mapped = mapped_count(state, &run_id, &task_id).await?;
    let map_index = instance_of(mapped, &task_id, map_index, NoInstance::Refused)?;
    let attempt = state
        .db
        .instance_attempts(&run_id, &task_id, map_index)
        .await?
        .into_iter()
        .find(|a| a.try_number == try_number)
        .ok_or_else(|| {
            ApiError::NotFound(format!(
                "task `{task_id}` of run `{run_id}` has no try {try_number}"
            ))
        })?;
    // Its current worker keeps it under its current hold's ID (decision 535): a moved
    // cleanup's under its own.
    let hold = schedr_model::hold::HoldId::new(attempt.id.as_str(), attempt.cleanup.holder);
    let worker_id = match (attempt.worker_id, attempt.started_at, attempt.status) {
        (Some(worker_id), Some(_), _) => worker_id,
        (_, _, None) => {
            return Err(ApiError::NotFound(format!(
                "try {try_number} of task `{task_id}` hasn't started yet: no log so far"
            )));
        }
        (_, _, Some(_)) => {
            return Err(ApiError::NotFound(format!(
                "try {try_number} of task `{task_id}` never started, so it has no log"
            )));
        }
    };
    let endpoint = worker_logs(state, &worker_id, &format!("the log of try {try_number}")).await?;
    Ok(LogPlace {
        attempt_id: WorkId::from(&hold),
        worker_id,
        endpoint,
    })
}

/// Where `worker_id`'s logs are read: its log endpoint; 503 when it is gone or has none
/// (`what` names the log in the message).
pub(super) async fn worker_logs(
    state: &ApiState,
    worker_id: &WorkerId,
    what: &str,
) -> Result<String, ApiError> {
    match state.db.worker_log_endpoint(worker_id).await? {
        Some((worker_state, _)) if worker_state.is_gone() => {
            state.metrics.log_error("worker_gone");
            Err(ApiError::Unavailable(format!(
                "worker `{worker_id}` is {worker_state}: {what} is unavailable"
            )))
        }
        Some((_, endpoint)) if !endpoint.is_empty() => Ok(endpoint),
        _ => {
            state.metrics.log_error("no_endpoint");
            Err(ApiError::Unavailable(format!(
                "worker `{worker_id}` has no log endpoint: {what} is unavailable"
            )))
        }
    }
}

/// A part of an attempt's log, read from the worker that ran it; read on from `next` to follow
/// a running task. 404 when the attempt has no log (yet), or the worker no longer has it; 503
/// when the worker is gone or can't be reached.
#[utoipa::path(get, path = "/api/v1/runs/{run_id}/tasks/{task_id}/attempts/{try_number}/log",
    tag = "runs",
    params(
        ("run_id" = String, Path, description = "The run's ID"),
        ("task_id" = String, Path, description = "The task's ID"),
        ("try_number" = u32, Path, description = "The attempt's try number"),
        LogQuery
    ),
    responses(
        (status = 200, body = LogChunk),
        (status = 404, body = ErrorBody),
        (status = 503, body = ErrorBody)
    ))]
pub async fn get_log(
    State(state): State<ApiState>,
    Path((run_id, task_id, try_number)): Path<(String, String, u32)>,
    query: Result<Query<LogQuery>, QueryRejection>,
) -> ApiResult<LogChunk> {
    let Query(query) = query.map_err(|e| ApiError::BadRequest(e.body_text()))?;
    let place = log_source(&state, (&run_id, task_id), try_number, query.map_index).await?;
    let part = read_log_part(&state, &place, query.from, query.limit).await?;
    Ok(Json(LogChunk {
        // The attempt, as its other pages name it; the hold's ID only fetched it (decision 535;
        // agy's fifth review of B304).
        attempt_id: schedr_model::hold::HoldId::parse(place.attempt_id.as_str())
            .attempt()
            .to_owned(),
        try_number,
        worker_id: place.worker_id,
        from: part.from,
        content: part.content,
        next: part.next,
        size: part.size,
        running: part.running,
    }))
}

/// A part of a log read from its worker, masked ([`shown_part`]).
pub(super) struct LogPart {
    pub(super) from: u64,
    pub(super) content: String,
    pub(super) next: u64,
    pub(super) size: u64,
    pub(super) running: bool,
}

/// The part of the log at `place` from `from` (0 by default), at most `limit` bytes ([`MAX_CHUNK`]
/// by default): 404 when the worker no longer has it, 503 when it can't be reached or another
/// worker answers at its address.
pub(super) async fn read_log_part(
    state: &ApiState,
    place: &LogPlace,
    from: Option<u64>,
    limit: Option<u64>,
) -> Result<LogPart, ApiError> {
    let LogPlace {
        attempt_id,
        worker_id,
        endpoint,
    } = place;
    let from = from.unwrap_or(0);
    let limit = limit.unwrap_or(MAX_CHUNK).clamp(MIN_CHUNK, MAX_CHUNK);
    let answered = |answered: Option<&WorkerId>| match answered {
        Some(other) if other != worker_id => Err({
            state.metrics.log_error("stale_address");
            ApiError::Unavailable(format!(
                "reached worker `{other}` instead of `{worker_id}` at {endpoint}: its address \
                 is stale; try again shortly"
            ))
        }),
        _ => Ok(()),
    };
    // One byte before `from` too: whether the part starts at a line (see `masked_lines`).
    // Some bytes before `from` too, masked with the part (see `shown_part`).
    let asked = from.saturating_sub(MASK_CONTEXT);
    let fetched = limit + (from - asked);
    let log = match state.logs.fetch(endpoint, attempt_id, asked, fetched).await {
        Ok(log) => log,
        Err(LogFetchError::Missing { worker_id: other }) => {
            answered(other.as_ref())?;
            state.metrics.log_error("missing");
            return Err(ApiError::NotFound(format!(
                "the log file is unavailable at worker `{worker_id}` (it may have been deleted)"
            )));
        }
        Err(LogFetchError::Unreachable(reason)) => {
            state.metrics.log_error("unreachable");
            return Err(ApiError::Unavailable(format!(
                "worker `{worker_id}` can't be reached at {endpoint}: {reason}"
            )));
        }
    };
    answered(log.worker_id.as_ref())?;
    let (from, content, next) = shown_part(&log, asked, from, fetched);
    Ok(LogPart {
        from,
        content,
        next,
        size: log.size,
        running: log.running,
    })
}

/// The part of `log` (read from `asked`, `fetched` bytes asked for) shown from `from`: where
/// its content starts, its masked content, and where the next part starts.
pub(super) fn shown_part(
    log: &crate::logs::WorkerLog,
    asked: u64,
    from: u64,
    fetched: u64,
) -> (u64, String, u64) {
    let from = from.min(log.size);
    let before = usize::try_from(from.saturating_sub(asked))
        .unwrap_or(usize::MAX)
        .min(log.bytes.len());
    let (context, bytes) = log.bytes.split_at(before);
    // `from` starts a line: the log's start, or a newline before it.
    let starts = if from == 0 || context.last() == Some(&b'\n') {
        PartStart::Line
    } else {
        PartStart::InLine
    };
    let read = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    let more = log.running || from + read < log.size;
    let full = u64::try_from(log.bytes.len()).unwrap_or(u64::MAX) >= fetched;
    let ends = match (more, full) {
        (false, _) => PartEnd::Log,
        (true, false) => PartEnd::Short,
        (true, true) => PartEnd::Full,
    };
    let part = masked_lines(context, bytes, starts, ends);
    let from = from + u64::try_from(part.skipped).unwrap_or(u64::MAX);
    let next = from + u64::try_from(part.used).unwrap_or(u64::MAX);
    (from, part.content, next)
}
