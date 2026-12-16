//! Triggers and sensors: listed, their events and runs, restarted, skipped and switched on.

use super::{
    Accepted, ApiError, ApiResult, ApiState, Command, CommandView, ErrorBody, EventList, EventView,
    Extension, Json, LogPlace, Path, Query, QueryRejection, RequestKey, SensorList, SensorView,
    State, TaskId, Timestamp, TriggerList, TriggerLogChunk, TriggerLogQuery, TriggerRunList,
    TriggerRunView, TriggerView, User, parse_dag_id, read_log_part, submit, worker_logs,
};
use schedr_model::TriggerInstanceId;

/// A trigger's view from its stored row.
pub(super) fn trigger_view(
    active: &schedr_db::runs::ActiveDag,
    record: Option<&schedr_db::triggers::TriggerRecord>,
    switched_off: bool,
    heartbeat: std::time::Duration,
    now: Timestamp,
) -> Option<TriggerView> {
    let schedr_model::Trigger::Event {
        task, start, end, ..
    } = &active.dag.trigger
    else {
        return None;
    };
    let outside = start.is_some_and(|start| now < start) || end.is_some_and(|end| end < now);
    let state = if active.paused || active.held.is_some() || outside {
        "paused"
    } else if switched_off {
        "switched_off"
    } else if record.is_some_and(|r| r.instance_id.is_some()) {
        "running"
    } else if record.is_some_and(|r| r.stopped_why.is_some()) {
        "stopped"
    } else {
        "waiting"
    };
    let empty = schedr_db::triggers::TriggerRecord::unrecorded(active.dag.id.clone());
    let record = record.unwrap_or(&empty);
    let stuck = state == "running" && poke_stuck(task, record, heartbeat, now);
    Some(TriggerView {
        dag_id: active.dag.id.to_string(),
        trigger: task.id.to_string(),
        state: state.to_owned(),
        worker: record.worker_id.clone().map(String::from),
        // Masked when read, as an output is: what a run reads is the stored one.
        bookmark: record
            .bookmark
            .as_deref()
            .map(schedr_config::masked::mask_text),
        stopped_why: record.stopped_why.clone(),
        failures: record.failures,
        last_error: record
            .last_error
            .as_deref()
            .map(schedr_config::masked::mask_text),
        not_before: record.not_before,
        started_at: record.started_at,
        last_event_at: record.last_event_at,
        last_poked_at: record.last_poked_at,
        last_restart_at: record.last_restart_at,
        stuck,
        called_for: None,
        instance_id: record.instance_id.clone().map(String::from),
        // Masked, as `last_error` is; only while it waits to be placed again.
        not_placed: record
            .not_placed
            .as_deref()
            .filter(|_| state == "waiting")
            .map(schedr_config::masked::mask_text),
    })
}

/// Whether a poke trigger has had no call end for over three times its `every` plus a heartbeat,
/// counted from its start when none has yet (decision 461): a call past `every` is cancelled as
/// an error, and the end reported within a heartbeat, so its worker may hang. (One that never
/// yields is cut at the block limit, 30 s, which a short `every` may not cover: Restart is then
/// offered early, and harmless.) The time is the worker's own clock: one more than the window
/// off (it reports `clock_skew` past 2 s) may be shown stuck wrongly, or not. A long-running
/// trigger can't be told: quiet is normal for it, and `restart_if_idle` restarts it.
pub(super) fn poke_stuck(
    task: &schedr_model::Task,
    record: &schedr_db::triggers::TriggerRecord,
    heartbeat: std::time::Duration,
    now: Timestamp,
) -> bool {
    let schedr_model::TaskKind::Sensor {
        mode: schedr_model::SensorMode::Poke,
        every_ms: Some(every),
        ..
    } = &task.kind
    else {
        return false;
    };
    let Some(since) = record.last_poked_at.max(record.started_at) else {
        return false;
    };
    let limit = std::time::Duration::from_millis(every.saturating_mul(3)).saturating_add(heartbeat);
    jiff::SignedDuration::try_from(limit)
        .ok()
        .and_then(|limit| since.checked_add(limit).ok())
        .is_some_and(|at| at < now)
}

/// The run an `@trigger(wait_for=...)` is called for (decision 353), on its view.
pub(super) async fn add_called_for(
    db: &schedr_db::Database,
    active: &schedr_db::runs::ActiveDag,
    view: &mut TriggerView,
) -> Result<(), ApiError> {
    if let schedr_model::Trigger::Event { task, .. } = &active.dag.trigger
        && matches!(
            task.kind,
            schedr_model::TaskKind::Sensor {
                wait_for: Some(_),
                ..
            }
        )
    {
        view.called_for = db
            .trigger_item_handed(&active.dag.id)
            .await?
            .map(|handed| handed.item.item().into_owned());
    }
    Ok(())
}

/// Every DAG's trigger.
#[utoipa::path(get, path = "/api/v1/triggers", tag = "triggers",
    responses((status = 200, body = TriggerList)))]
pub async fn list_triggers(State(state): State<ApiState>) -> ApiResult<TriggerList> {
    let records = state.db.triggers().await?;
    let off = state.db.switched_off_wait_steps().await?;
    let now = Timestamp::now();
    let mut triggers = Vec::new();
    for active in &state.db.active_dags().await? {
        let dag = active.dag.id.as_str();
        let function = match &active.dag.trigger {
            schedr_model::Trigger::Event { task, .. } => &task.id,
            _ => continue,
        };
        let Some(mut view) = trigger_view(
            active,
            records.iter().find(|r| r.dag_id == dag),
            off.iter()
                .any(|s| s.dag_id == dag && s.task_id == *function),
            state.heartbeat_interval,
            now,
        ) else {
            continue;
        };
        add_called_for(&state.db, active, &mut view).await?;
        triggers.push(view);
    }
    Ok(Json(TriggerList { triggers }))
}

/// A DAG's trigger: `404` for a DAG without one.
#[utoipa::path(get, path = "/api/v1/dags/{dag_id}/trigger", tag = "triggers",
    params(("dag_id" = String, Path, description = "The DAG's ID")),
    responses((status = 200, body = TriggerView), (status = 404, body = ErrorBody)))]
pub async fn dag_trigger(
    State(state): State<ApiState>,
    Path(dag_id): Path<String>,
) -> ApiResult<TriggerView> {
    let id = parse_dag_id(&dag_id)?;
    let active = state.db.active_dags_of(&[&id]).await?;
    let none = || ApiError::NotFound(format!("no DAG `{dag_id}` with an event trigger"));
    let active = active.first().ok_or_else(none)?;
    let function = match &active.dag.trigger {
        schedr_model::Trigger::Event { task, .. } => &task.id,
        _ => return Err(none()),
    };
    let off = state
        .db
        .wait_step_strikes(&id, function)
        .await?
        .is_some_and(|strikes| strikes.off_at.is_some());
    let record = state.db.trigger(&id).await?;
    let mut view = trigger_view(
        active,
        record.as_ref(),
        off,
        state.heartbeat_interval,
        Timestamp::now(),
    )
    .ok_or_else(none)?;
    add_called_for(&state.db, active, &mut view).await?;
    Ok(Json(view))
}

/// How many events one call gives at most, by default and at most.
pub(super) const DEFAULT_EVENTS: u32 = 50;

pub(super) const MAX_EVENTS: u32 = 500;

/// Which of a trigger's events.
#[derive(Debug, serde::Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct EventsQuery {
    /// How many, 50 by default and 500 at most.
    pub limit: Option<u32>,
    /// Those after the one last listed: its `received_at`.
    pub before: Option<Timestamp>,
    /// And its `key`, for those received at the same moment.
    pub before_key: Option<String>,
    /// And its `name`, for those of one key received at the same moment (a prefix's names).
    pub before_name: Option<String>,
}

/// What a DAG's trigger found, newest received first.
#[utoipa::path(get, path = "/api/v1/dags/{dag_id}/trigger/events", tag = "triggers",
    params(("dag_id" = String, Path, description = "The DAG's ID"), EventsQuery),
    responses((status = 200, body = EventList), (status = 400, body = ErrorBody)))]
pub async fn trigger_events(
    State(state): State<ApiState>,
    Path(dag_id): Path<String>,
    query: Result<Query<EventsQuery>, QueryRejection>,
) -> ApiResult<EventList> {
    let Query(query) = query.map_err(|e| ApiError::BadRequest(e.body_text()))?;
    let id = parse_dag_id(&dag_id)?;
    let limit = query.limit.unwrap_or(DEFAULT_EVENTS).min(MAX_EVENTS);
    if (query.before_key.is_some() || query.before_name.is_some()) && query.before.is_none() {
        return Err(ApiError::BadRequest(
            "`before_key` and `before_name` need `before` (the event's `received_at`)".to_owned(),
        ));
    }
    if query.before_name.is_some() && query.before_key.is_none() {
        // A name breaks a tie between one key's names (agy's third review of M5.4c).
        return Err(ApiError::BadRequest(
            "`before_name` needs `before_key` (the event's key)".to_owned(),
        ));
    }
    let after = query.before.map(|at| {
        (
            at,
            query.before_key.as_deref().unwrap_or_default(),
            query.before_name.as_deref(),
        )
    });
    let events = state
        .db
        .events(&id, limit, after)
        .await?
        .into_iter()
        .map(|mut stored| {
            // Masked when read, as an output is: what a run reads is the stored one.
            schedr_config::masked::mask_data(&mut stored.event.data);
            EventView {
                name: stored.event.name,
                key: schedr_config::masked::mask_text(&stored.event.key),
                data: stored.event.data,
                at: stored.event.at,
                received_at: stored.received_at,
                message: stored.event.message,
            }
        })
        .collect();
    Ok(Json(EventList { events }))
}

/// Start a DAG's trigger again from its bookmark, whatever stopped it. Applied by the master;
/// poll the command for the decision.
#[utoipa::path(post, path = "/api/v1/dags/{dag_id}/trigger/restart", tag = "triggers",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's"),
        ("dag_id" = String, Path, description = "The DAG's ID")),
    responses((status = 202, body = CommandView), (status = 400, body = ErrorBody)))]
pub async fn restart_trigger(
    State(state): State<ApiState>,
    Path(dag_id): Path<String>,
    Extension(user): Extension<User>,
    key: RequestKey,
) -> Accepted {
    let dag_id = parse_dag_id(&dag_id)?;
    submit(&state, &user, key, Command::RestartTrigger { dag_id }).await
}

/// Pass the run an `@trigger(wait_for=...)` is called for and keeps failing on, so its next call
/// gets the next run (decision 353); refused while a call of it runs. Applied by the master; poll
/// the command for the decision.
#[utoipa::path(post, path = "/api/v1/dags/{dag_id}/trigger/skip", tag = "triggers",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's"),
        ("dag_id" = String, Path, description = "The DAG's ID")),
    responses((status = 202, body = CommandView), (status = 400, body = ErrorBody)))]
pub async fn skip_trigger_run(
    State(state): State<ApiState>,
    Path(dag_id): Path<String>,
    Extension(user): Extension<User>,
    key: RequestKey,
) -> Accepted {
    let dag_id = parse_dag_id(&dag_id)?;
    submit(&state, &user, key, Command::SkipTriggerRun { dag_id }).await
}

/// Switch a DAG's trigger back on, forgetting its strikes. Applied by the master; poll the
/// command for the decision.
#[utoipa::path(post, path = "/api/v1/dags/{dag_id}/trigger/switch-on", tag = "triggers",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's"),
        ("dag_id" = String, Path, description = "The DAG's ID")),
    responses((status = 202, body = CommandView), (status = 400, body = ErrorBody),
        (status = 404, body = ErrorBody)))]
pub async fn switch_on_trigger(
    State(state): State<ApiState>,
    Path(dag_id): Path<String>,
    Extension(user): Extension<User>,
    key: RequestKey,
) -> Accepted {
    let id = parse_dag_id(&dag_id)?;
    let active = state.db.active_dags_of(&[&id]).await?;
    let sensor = active.first().and_then(|active| match &active.dag.trigger {
        schedr_model::Trigger::Event { task, .. } => Some(task.id.clone()),
        _ => None,
    });
    let Some(sensor) = sensor else {
        return Err(ApiError::NotFound(format!(
            "no DAG `{dag_id}` with an event trigger"
        )));
    };
    submit(
        &state,
        &user,
        key,
        Command::SwitchOnSensor { dag_id: id, sensor },
    )
    .await
}

/// The wait steps switched off for getting their host killed too many times in a row
/// (decision 338).
#[utoipa::path(get, path = "/api/v1/sensors/switched-off", tag = "sensors",
    responses((status = 200, body = SensorList)))]
pub async fn list_switched_off_sensors(State(state): State<ApiState>) -> ApiResult<SensorList> {
    let sensors = state
        .db
        .switched_off_wait_steps()
        .await?
        .into_iter()
        .map(|strikes| SensorView {
            dag_id: String::from(strikes.dag_id),
            sensor: String::from(strikes.task_id),
            strikes: strikes.strikes,
            switched_off_at: strikes.off_at.map(|at| at.to_string()).unwrap_or_default(),
        })
        .collect();
    Ok(Json(SensorList { sensors }))
}

/// Switch a wait step back on, forgetting its strikes. Applied by the master; poll the command
/// for the decision.
#[utoipa::path(post, path = "/api/v1/dags/{dag_id}/sensors/{sensor}/switch-on", tag = "sensors",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's for this request"),
        ("dag_id" = String, Path, description = "The DAG's ID"),
        ("sensor" = String, Path, description = "The wait step's task ID")),
    responses((status = 202, body = CommandView), (status = 400, body = ErrorBody)))]
pub async fn switch_on_sensor(
    State(state): State<ApiState>,
    Path((dag_id, sensor)): Path<(String, String)>,
    Extension(user): Extension<User>,
    key: RequestKey,
) -> Accepted {
    let dag_id = parse_dag_id(&dag_id)?;
    let sensor = TaskId::new(sensor).map_err(|e| ApiError::BadRequest(e.to_string()))?;
    submit(
        &state,
        &user,
        key,
        Command::SwitchOnSensor { dag_id, sensor },
    )
    .await
}

/// A DAG's trigger runs, the newest first, with where each one's log is (B272): none for a DAG
/// whose trigger hasn't run (or that has none).
#[utoipa::path(get, path = "/api/v1/dags/{dag_id}/trigger/runs", tag = "triggers",
    params(("dag_id" = String, Path, description = "The DAG's ID")),
    responses((status = 200, body = TriggerRunList), (status = 400, body = ErrorBody)))]
pub async fn list_trigger_runs(
    State(state): State<ApiState>,
    Path(dag_id): Path<String>,
) -> ApiResult<TriggerRunList> {
    let id = parse_dag_id(&dag_id)?;
    let runs = state.db.trigger_runs(&id, TRIGGER_RUNS_LISTED).await?;
    Ok(Json(TriggerRunList {
        runs: runs.into_iter().map(trigger_run_view).collect(),
    }))
}

/// The most trigger runs listed: more than the master keeps by default.
pub(super) const TRIGGER_RUNS_LISTED: usize = 100;

pub(super) fn trigger_run_view(run: schedr_db::triggers::TriggerRun) -> TriggerRunView {
    TriggerRunView {
        instance_id: String::from(run.instance_id),
        worker_id: String::from(run.worker_id),
        started_at: run.started_at,
        ended_at: run.ended_at,
        // Masked when read, as the trigger's last error is.
        error: run.error.as_deref().map(schedr_config::masked::mask_text),
    }
}

/// A part of a trigger run's log, read from the worker that ran it, masked as a task's (B272);
/// read on from `next` while it runs. 404 for a run its DAG doesn't have (any more) or a log
/// the worker no longer has; 503 when the worker is gone or can't be reached.
#[utoipa::path(get, path = "/api/v1/dags/{dag_id}/trigger/runs/{instance_id}/log",
    tag = "triggers",
    params(
        ("dag_id" = String, Path, description = "The DAG's ID"),
        ("instance_id" = String, Path, description = "The trigger run"),
        TriggerLogQuery
    ),
    responses(
        (status = 200, body = TriggerLogChunk),
        (status = 404, body = ErrorBody),
        (status = 503, body = ErrorBody)
    ))]
pub async fn trigger_run_log(
    State(state): State<ApiState>,
    Path((dag_id, instance_id)): Path<(String, String)>,
    query: Result<Query<TriggerLogQuery>, QueryRejection>,
) -> ApiResult<TriggerLogChunk> {
    let Query(query) = query.map_err(|e| ApiError::BadRequest(e.body_text()))?;
    let id = parse_dag_id(&dag_id)?;
    let run = state
        .db
        .trigger_run(&id, &TriggerInstanceId::new(instance_id.as_str()))
        .await?
        .ok_or_else(|| {
            ApiError::NotFound(format!(
                "DAG `{dag_id}`'s trigger has no run `{instance_id}` (kept are its newest)"
            ))
        })?;
    let what = format!("the log of trigger run `{instance_id}`");
    let endpoint = worker_logs(&state, run.worker_id.as_str(), &what).await?;
    let place = LogPlace {
        attempt_id: String::from(run.instance_id),
        worker_id: String::from(run.worker_id),
        endpoint,
    };
    let part = read_log_part(&state, &place, query.from, query.limit).await?;
    Ok(Json(TriggerLogChunk {
        dag_id,
        instance_id: place.attempt_id,
        worker_id: place.worker_id,
        from: part.from,
        next: part.next,
        size: part.size,
        running: part.running,
        content: part.content,
    }))
}
