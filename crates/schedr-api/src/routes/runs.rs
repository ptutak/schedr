//! Runs, their tasks, resources, commands and attempts: listed, triggered, cancelled and retried.

use super::{
    Accepted, Ahead, AllRunsQuery, ApiError, ApiResult, ApiState, AskedEvent, AttemptList,
    BTreeSet, Bytes, Command, CommandList, CommandView, ErrorBody, Extension, InstanceQuery, Json,
    OutputView, Path, Query, QueryRejection, RequestKey, ResourceList, ResourceState, ResourceView,
    RunDetail, RunFilter, RunList, RunView, RunsQuery, State, TaskId, TaskInstanceState, TaskView,
    TriggerRequest, User, known_dag, known_run, optional_body, page_of, parse_dag_id, parse_run_id,
    refuse_nul, submit,
};
use schedr_model::RunId;

/// A DAG's runs, newest first.
#[utoipa::path(get, path = "/api/v1/dags/{dag_id}/runs", tag = "runs",
    params(("dag_id" = String, Path, description = "The DAG's ID"), RunsQuery),
    responses((status = 200, body = RunList), (status = 404, body = ErrorBody)))]
pub async fn list_runs(
    State(state): State<ApiState>,
    Path(dag_id): Path<String>,
    query: Result<Query<RunsQuery>, QueryRejection>,
) -> ApiResult<RunList> {
    let dag_id = parse_dag_id(&dag_id)?;
    let Query(query) = query.map_err(|e| ApiError::BadRequest(e.body_text()))?;
    known_dag(&state, &dag_id).await?;
    let (limit, offset) = page_of(query.page, query.limit)?;
    let runs = state
        .db
        .dag_runs_page(&dag_id, query.planned_for, limit, offset)
        .await?;
    let following = state
        .db
        .dag_runs_ahead(
            &dag_id,
            query.planned_for,
            (limit, offset),
            Ahead::looked_at(limit),
        )
        .await?;
    Ok(Json(RunList {
        runs: runs.iter().map(RunView::from).collect(),
        ahead: Some(Ahead::of(following, limit)),
    }))
}

/// Start a manual run (`schedr runs trigger`). Applied by the master; poll the command for the
/// decision and the run's ID.
#[utoipa::path(post, path = "/api/v1/dags/{dag_id}/runs", tag = "runs",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's for this request: sent again with it, it is the command stored the first time (B140)"),
        ("dag_id" = String, Path, description = "The DAG's ID")),
    request_body(content = TriggerRequest, description = "Optional; now by default"),
    responses((status = 202, body = CommandView), (status = 400, body = ErrorBody)))]
pub async fn trigger_run(
    State(state): State<ApiState>,
    Path(dag_id): Path<String>,
    Extension(user): Extension<User>,
    key: RequestKey,
    body: Bytes,
) -> Accepted {
    let dag_id = parse_dag_id(&dag_id)?;
    let request: TriggerRequest = optional_body(&body)?;
    refuse_nul(request.params.as_ref())?;
    let event = asked_event(&request)?;
    submit(
        &state,
        &user,
        key,
        Command::TriggerRun {
            dag_id,
            planned_for: request.planned_for,
            params: request.params,
            event,
        },
    )
    .await
}

/// The event a manual run asks for; what can't be stored is refused here, as params are.
pub(super) fn asked_event(request: &TriggerRequest) -> Result<Option<AskedEvent>, ApiError> {
    let bad = |why: &str| Err(ApiError::BadRequest(why.to_owned()));
    if request.event_at.is_some() && request.event_key.is_none() {
        return bad("event_at needs an event_key");
    }
    if request.event_name.is_some() && request.event.is_none() {
        return bad("event_name needs an event (the key of one found)");
    }
    match (&request.event, &request.event_key, &request.event_data) {
        (None, None, None) => Ok(None),
        (Some(key), None, None) => Ok(Some(AskedEvent::Stored {
            key: key.clone(),
            name: request.event_name.clone(),
        })),
        (None, Some(key), data) => {
            let data = data.clone().unwrap_or(serde_json::Value::Null);
            if schedr_model::params::nul_at(&data).is_some() {
                return bad("event_data: text containing NUL (\\u0000) can't be stored");
            }
            schedr_model::trigger::check_event_key(key).map_err(ApiError::BadRequest)?;
            Ok(Some(AskedEvent::Given {
                key: key.clone(),
                data,
                at: request.event_at,
            }))
        }
        (None, None, Some(_)) => bad("event_data needs an event_key"),
        (Some(_), _, _) => bad("event is the key of a stored event: give it or an event_key"),
    }
}

/// Runs of every DAG, newest triggered first (then by ID); filtered by DAG and state, paged
/// with `before` and `before_run` (the last listed run's `triggered_at` and ID).
#[utoipa::path(get, path = "/api/v1/runs", tag = "runs",
    params(AllRunsQuery),
    responses((status = 200, body = RunList), (status = 400, body = ErrorBody)))]
pub async fn list_all_runs(
    State(state): State<ApiState>,
    query: Result<Query<AllRunsQuery>, QueryRejection>,
) -> ApiResult<RunList> {
    let Query(query) = query.map_err(|e| ApiError::BadRequest(e.body_text()))?;
    if query.before_run.is_some() && query.before.is_none() {
        return Err(ApiError::BadRequest(
            "`before_run` needs `before` (the run's `triggered_at`)".to_owned(),
        ));
    }
    let before_run = query.before_run.as_deref().map(parse_run_id).transpose()?;
    let ascending = query.order == Some(crate::views::ListOrder::Asc);
    if query.after_run.is_some() && query.after.is_none() {
        return Err(ApiError::BadRequest(
            "`after_run` needs `after` (the run's `triggered_at`)".to_owned(),
        ));
    }
    if (query.after.is_some() && !ascending) || (query.before.is_some() && ascending) {
        return Err(ApiError::BadRequest(
            "`after` goes with `order=asc`, `before` with newest first".to_owned(),
        ));
    }
    let after_run = query.after_run.as_deref().map(parse_run_id).transpose()?;
    // Postgres reads no year before 1 (agy's review of M5.2j: a 500 there, SQLite's 200).
    for (name, at) in [("before", query.before), ("after", query.after)] {
        // 0001-01-01T00:00:00Z.
        let first = jiff::Timestamp::from_second(-62_135_596_800).unwrap_or(jiff::Timestamp::MIN);
        if at.is_some_and(|at| at < first) {
            return Err(ApiError::BadRequest(format!("`{name}` before the year 1")));
        }
    }
    let (limit, offset) = page_of(query.page, query.limit)?;
    let filter = RunFilter {
        dag_id: query.dag,
        dag_contains: query.dag_contains.filter(|part| !part.is_empty()),
        state: query.state,
        before: query.before,
        before_run,
        limit,
        offset,
        ascending,
        after: query.after,
        after_run,
    };
    let runs = state.db.runs(&filter).await?;
    let following = state
        .db
        .runs_ahead(&filter, Ahead::looked_at(limit))
        .await?;
    Ok(Json(RunList {
        runs: runs.iter().map(RunView::from).collect(),
        ahead: Some(Ahead::of(following, limit)),
    }))
}

/// The DAG a run ran with: its version's DAG JSON (tasks, dependencies, settings), for its
/// graph.
#[utoipa::path(get, path = "/api/v1/runs/{run_id}/dag", tag = "runs",
    params(("run_id" = String, Path, description = "The run's ID")),
    responses((status = 200, body = Object), (status = 404, body = ErrorBody)))]
pub async fn get_run_dag(
    State(state): State<ApiState>,
    Path(run_id): Path<String>,
) -> ApiResult<serde_json::Value> {
    let run_id = known_run(&state, &run_id).await?.id;
    let mut dag = state
        .db
        .run_dag_json(&run_id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("no run `{run_id}`")))?;
    // Its params hold values (the defaults, and the schema's and type's copies of them, such
    // as a `Literal`'s): only the defaults are shown, masked (decision 134).
    if let Some(params) = dag
        .get_mut("params")
        .and_then(serde_json::Value::as_object_mut)
    {
        params.retain(|key, _| key == "defaults");
        if let Some(defaults) = params.get_mut("defaults") {
            schedr_config::masked::mask_data(defaults);
        }
    }
    Ok(Json(dag))
}

/// A task's stored output in a run, with its outcome; 404 while it has none.
#[utoipa::path(get, path = "/api/v1/runs/{run_id}/tasks/{task_id}/output", tag = "runs",
    params(
        ("run_id" = String, Path, description = "The run's ID"),
        ("task_id" = String, Path, description = "The task's ID"),
        InstanceQuery
    ),
    responses(
        (status = 200, body = OutputView),
        (status = 400, body = ErrorBody),
        (status = 404, body = ErrorBody),
        (status = 410, body = ErrorBody, description = "Deleted by retention ([retention] outputs)")
    ))]
pub async fn get_output(
    State(state): State<ApiState>,
    Path((run_id, task_id)): Path<(String, String)>,
    query: Result<Query<InstanceQuery>, QueryRejection>,
) -> ApiResult<OutputView> {
    let task_id = TaskId::new(task_id).map_err(|e| ApiError::BadRequest(e.to_string()))?;
    let Query(query) = query.map_err(|e| ApiError::BadRequest(e.body_text()))?;
    let run_id = known_run(&state, &run_id).await?.id;
    let none = || ApiError::NotFound(format!("no output of `{task_id}` in run `{run_id}`"));
    // A successful task's output that retention deleted (decision 435), not one never stored:
    // asked after the outputs are read, so a deletion between the two isn't missed (Codex's
    // review of M4.14).
    let gone = || {
        ApiError::Gone(format!(
            "the output of `{task_id}` in run `{run_id}` was deleted by retention"
        ))
    };
    let mapped = mapped_count(&state, &run_id, &task_id).await?;
    if let (Some(_), None | Some(-1)) = (mapped, query.map_index) {
        // The mapped task's whole output: the list a downstream task gets (decision 81).
        let whole = state
            .db
            .run_instances(&run_id)
            .await?
            .into_iter()
            .find(|i| i.task_id == task_id && i.map_index == -1)
            .filter(|i| i.state == schedr_model::TaskInstanceState::Success)
            .ok_or_else(none)?;
        let results = state.db.instance_results(&run_id, &task_id).await?;
        if state.db.outputs_deleted(&run_id).await? {
            return Err(gone());
        }
        let list = results
            .into_iter()
            .map(|r| {
                if r.state == schedr_model::TaskInstanceState::Success {
                    r.output.unwrap_or(serde_json::Value::Null)
                } else {
                    serde_json::Value::Null
                }
            })
            .collect();
        return Ok(Json(OutputView {
            outcome: whole.outcome.unwrap_or_else(|| "SUCCESS".to_owned()),
            value: shown(serde_json::Value::Array(list)),
        }));
    }
    let map_index = instance_of(mapped, &task_id, query.map_index, NoInstance::WholeTask)?;
    let Some((outcome, value)) = state
        .db
        .instance_output(&run_id, &task_id, map_index)
        .await?
    else {
        let succeeded = state.db.outputs_deleted(&run_id).await?
            && state.db.run_instances(&run_id).await?.iter().any(|i| {
                i.task_id == task_id
                    && i.map_index == map_index
                    && i.state == schedr_model::TaskInstanceState::Success
            });
        return Err(if succeeded { gone() } else { none() });
    };
    Ok(Json(OutputView {
        outcome,
        value: shown(value),
    }))
}

/// A task's output as shown: masked as a task's own data is (decision 131: its texts, and a
/// field whose name has a word naming a secret, `partition_key` shown). Downstream tasks get
/// it as stored.
pub(super) fn shown(mut value: serde_json::Value) -> serde_json::Value {
    schedr_config::masked::mask_data(&mut value);
    value
}

/// How many instances `task_id` has in the run when it is mapped (decision 80); `None` for
/// an unmapped task; a 404 for a task the run doesn't have.
pub(super) async fn mapped_count(
    state: &ApiState,
    run_id: &RunId,
    task_id: &TaskId,
) -> Result<Option<usize>, ApiError> {
    let Some((tasks, mapped)) = run_tasks(state, run_id).await? else {
        return Ok(None);
    };
    if !tasks.contains(task_id) {
        return Err(ApiError::NotFound(format!(
            "no task `{task_id}` in run `{run_id}`"
        )));
    }
    if !mapped.contains(task_id) {
        return Ok(None);
    }
    // Counted, not every instance of the run read (B137).
    Ok(Some(state.db.mapped_instances(run_id, task_id).await?))
}

/// The run's tasks and, of those, its mapped ones, from the DAG version it runs (`None` for no
/// such run).
pub(super) async fn run_tasks(
    state: &ApiState,
    run_id: &RunId,
) -> Result<Option<(BTreeSet<TaskId>, BTreeSet<TaskId>)>, ApiError> {
    // Parsed once per version (B137). One that doesn't read is the request's error: as an
    // unmapped DAG, a missing task would look known and a mapped one plain (B89).
    let dag = match state.db.run_dag(run_id).await {
        Ok(dag) => dag,
        Err(schedr_db::DbError::InvalidData { reason, .. }) => {
            // Why, in the log only: serde's message can quote a stored value (Grok's review).
            tracing::error!(%run_id, reason, "a run's DAG version doesn't read");
            return Err(ApiError::Unreadable(format!(
                "run `{run_id}`: its DAG version doesn't read (the webserver's log says why); \
                 a schedr upgrade should have kept it readable"
            )));
        }
        Err(error) => return Err(error.into()),
    };
    Ok(dag.map(|dag| {
        let mapped = dag
            .tasks
            .iter()
            .filter(|t| t.expand.is_some())
            .map(|t| t.id.clone())
            .collect();
        (dag.tasks.iter().map(|t| t.id.clone()).collect(), mapped)
    }))
}

/// What a request about a mapped task naming no instance is (decision 82).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum NoInstance {
    /// Refused: it needs one.
    Refused,
    /// About the whole task.
    WholeTask,
}

/// The `map_index` a request about `task_id` means: the instance asked for of a mapped task, or
/// what naming none is (`unnamed`); -1 for an unmapped one.
pub(super) fn instance_of(
    mapped: Option<usize>,
    task_id: &TaskId,
    asked: Option<i32>,
    unnamed: NoInstance,
) -> Result<i32, ApiError> {
    // -1 is the whole task, as listed: the same as naming no instance.
    match (mapped, asked.filter(|index| *index != -1)) {
        (Some(count), None) if unnamed == NoInstance::Refused => {
            Err(ApiError::BadRequest(format!(
                "task `{task_id}` is mapped ({count} instances): give ?map_index=N, from 0 to {}",
                count.saturating_sub(1)
            )))
        }
        (Some(_) | None, None) => Ok(-1),
        (Some(count), Some(index)) if usize::try_from(index).is_ok_and(|i| i < count) => Ok(index),
        (Some(0), Some(index)) => Err(ApiError::BadRequest(format!(
            "task `{task_id}` has no instances (yet): no instance {index}"
        ))),
        (Some(count), Some(index)) => Err(ApiError::BadRequest(format!(
            "task `{task_id}` has {count} instances, from 0 to {}: no instance {index}",
            count - 1
        ))),
        (None, Some(index)) => Err(ApiError::BadRequest(format!(
            "task `{task_id}` isn't mapped: it has no instance {index}"
        ))),
    }
}

/// The commands about a run, oldest first: the trigger that made it, and cancelling it or
/// cancelling or retrying its tasks, with the master's decisions.
#[utoipa::path(get, path = "/api/v1/runs/{run_id}/commands", tag = "runs",
    params(("run_id" = String, Path, description = "The run's ID")),
    responses((status = 200, body = CommandList), (status = 404, body = ErrorBody)))]
pub async fn list_run_commands(
    State(state): State<ApiState>,
    Path(run_id): Path<String>,
) -> ApiResult<CommandList> {
    let run_id = known_run(&state, &run_id).await?.id;
    let commands = state.db.run_commands(&run_id).await?;
    Ok(Json(CommandList {
        commands: commands.iter().map(CommandView::from).collect(),
    }))
}

/// A run with its tasks.
#[utoipa::path(get, path = "/api/v1/runs/{run_id}", tag = "runs",
    params(("run_id" = String, Path, description = "The run's ID")),
    responses((status = 200, body = RunDetail), (status = 404, body = ErrorBody)))]
pub async fn get_run(
    State(state): State<ApiState>,
    Path(run_id): Path<String>,
) -> ApiResult<RunDetail> {
    let run = known_run(&state, &run_id).await?;
    let run_id = &run.id;
    let tasks = state.db.run_instances(run_id).await?;
    let dag = match state.db.run_dag(run_id).await {
        Ok(dag) => dag,
        Err(schedr_db::DbError::InvalidData { .. }) => None,
        Err(error) => return Err(error.into()),
    };
    let mapped: BTreeSet<&TaskId> = dag
        .iter()
        .flat_map(|dag| dag.tasks.iter().filter(|t| t.expand.is_some()))
        .map(|t| &t.id)
        .collect();
    let state_of = |task: &TaskId| {
        tasks
            .iter()
            .find(|i| &i.task_id == task && i.map_index == -1)
            .map_or(TaskInstanceState::Scheduled, |i| i.state)
    };
    let resources = dag
        .iter()
        .flat_map(|dag| &dag.resources)
        .map(|r| resource_view(r, &state_of))
        .collect();
    let count = |task: &TaskId| {
        tasks
            .iter()
            .filter(|i| &i.task_id == task && i.map_index >= 0)
            .count()
    };
    Ok(Json(RunDetail {
        run: RunView::from(&run),
        tasks: tasks
            .iter()
            .map(|i| {
                let whole = i.map_index == -1 && mapped.contains(&&i.task_id);
                let mut view = TaskView::of(i, whole.then(|| count(&i.task_id)));
                if whole && view.cleanup.is_none() {
                    view.cleanup = worst_cleanup(&tasks, &i.task_id);
                }
                view
            })
            .collect(),
        code_hashes: state.db.run_code_hashes(run_id).await?,
        params: shown(schedr_model::params::shown(
            &state
                .db
                .run_params(run_id)
                .await?
                .unwrap_or_else(|| serde_json::json!({})),
        )),
        resources,
    }))
}

/// A mapped task's cleanup as a whole: the worst of its instances' (`failed`, then
/// `worker_lost`, `ok`, `not_needed`), so a failed one shows on the task's row.
pub(super) fn worst_cleanup(
    tasks: &[schedr_db::reads::InstanceRecord],
    task: &TaskId,
) -> Option<String> {
    use schedr_model::CleanupResult as R;
    let rank = |r: R| match r {
        R::Failed => 3,
        R::WorkerLost => 2,
        R::Ok => 1,
        R::NotNeeded => 0,
    };
    tasks
        .iter()
        .filter(|i| &i.task_id == task && i.map_index >= 0)
        .filter_map(|i| i.cleanup_result)
        .max_by_key(|r| rank(*r))
        .map(|r| r.to_string())
}

pub(super) fn resource_view(
    resource: &schedr_model::Resource,
    state_of: &impl Fn(&TaskId) -> TaskInstanceState,
) -> ResourceView {
    ResourceView {
        setup: resource.setup.to_string(),
        cleanup: resource.cleanup.to_string(),
        users: resource.users.iter().map(ToString::to_string).collect(),
        blocking: resource.blocking,
        state: name_of(ResourceState::of(
            state_of(&resource.setup),
            state_of(&resource.cleanup),
        )),
    }
}

/// A run's resources, each with its setup, cleanup, users and state (decision 340).
#[utoipa::path(get, path = "/api/v1/runs/{run_id}/resources", tag = "resources",
    params(("run_id" = String, Path, description = "The run's ID")),
    responses((status = 200, body = ResourceList), (status = 404, body = ErrorBody)))]
pub async fn list_run_resources(
    State(state): State<ApiState>,
    Path(run_id): Path<String>,
) -> ApiResult<ResourceList> {
    let run = known_run(&state, &run_id).await?;
    let resources = get_run(State(state), Path(String::from(run.id)))
        .await?
        .0
        .resources;
    Ok(Json(ResourceList { resources }))
}

/// One resource of a run, by its name (decision 340).
#[utoipa::path(get, path = "/api/v1/runs/{run_id}/resources/{resource}", tag = "resources",
    params(("run_id" = String, Path, description = "The run's ID"),
        ("resource" = String, Path, description = "The resource: its setup's task ID")),
    responses((status = 200, body = ResourceView), (status = 404, body = ErrorBody)))]
pub async fn get_run_resource(
    State(state): State<ApiState>,
    Path((run_id, resource)): Path<(String, String)>,
) -> ApiResult<ResourceView> {
    let run = known_run(&state, &run_id).await?;
    let resources = get_run(State(state), Path(String::from(run.id)))
        .await?
        .0
        .resources;
    resources
        .into_iter()
        .find(|found| found.setup == resource)
        .map(Json)
        .ok_or_else(|| ApiError::NotFound(format!("no resource `{resource}` in run `{run_id}`")))
}

/// A resource's state as the API names it (`waiting_for_users`).
pub(super) fn name_of(state: ResourceState) -> String {
    serde_json::to_value(state)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_default()
}

/// Cancel a run (`schedr runs cancel`). Applied by the master; poll the command for the
/// decision.
#[utoipa::path(post, path = "/api/v1/runs/{run_id}/cancel", tag = "runs",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's for this request: sent again with it, it is the command stored the first time (B140)"),
        ("run_id" = String, Path, description = "The run's ID")),
    responses((status = 202, body = CommandView), (status = 400, body = ErrorBody)))]
pub async fn cancel_run(
    State(state): State<ApiState>,
    Path(run_id): Path<String>,
    Extension(user): Extension<User>,
    key: RequestKey,
) -> Accepted {
    let run_id = parse_run_id(&run_id)?;
    submit(&state, &user, key, Command::CancelRun { run_id }).await
}

/// Cancel one task of a run (`schedr tasks cancel`): stopped if it runs, cancelled at once if
/// it hasn't started; the tasks downstream of it are cancelled. Applied by the master; poll
/// the command for the decision.
#[utoipa::path(post, path = "/api/v1/runs/{run_id}/tasks/{task_id}/cancel", tag = "runs",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's for this request: sent again with it, it is the command stored the first time (B140)"),
        ("run_id" = String, Path, description = "The run's ID"),
        ("task_id" = String, Path, description = "The task's ID"),
        InstanceQuery
    ),
    responses(
        (status = 202, body = CommandView),
        (status = 400, body = ErrorBody),
        (status = 404, body = ErrorBody)
    ))]
pub async fn cancel_task(
    State(state): State<ApiState>,
    Path((run_id, task_id)): Path<(String, String)>,
    query: Result<Query<InstanceQuery>, QueryRejection>,
    Extension(user): Extension<User>,
    key: RequestKey,
) -> Accepted {
    let run_id = parse_run_id(&run_id)?;
    let task_id = TaskId::new(task_id).map_err(|e| ApiError::BadRequest(e.to_string()))?;
    let Query(query) = query.map_err(|e| ApiError::BadRequest(e.body_text()))?;
    // An instance must be one the task has; checked when the run is known.
    let mut map_index = query.map_index.filter(|index| *index != -1);
    if let Some(found) = state.db.run_record(&run_id).await? {
        let mapped = mapped_count(&state, &found.id, &task_id).await?;
        map_index = Some(instance_of(
            mapped,
            &task_id,
            query.map_index,
            NoInstance::WholeTask,
        )?)
        .filter(|index| *index >= 0);
    }
    let command = Command::CancelTask {
        run_id,
        task_id,
        map_index,
    };
    submit(&state, &user, key, command).await
}

/// Retry an `unschedulable` task of an unfinished run (`schedr tasks retry`). Applied by the
/// master; poll the command for the decision.
#[utoipa::path(post, path = "/api/v1/runs/{run_id}/tasks/{task_id}/retry", tag = "runs",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's for this request: sent again with it, it is the command stored the first time (B140)"),
        ("run_id" = String, Path, description = "The run's ID"),
        ("task_id" = String, Path, description = "The task's ID"),
        InstanceQuery
    ),
    responses(
        (status = 202, body = CommandView),
        (status = 400, body = ErrorBody),
        (status = 404, body = ErrorBody)
    ))]
pub async fn retry_task(
    State(state): State<ApiState>,
    Path((run_id, task_id)): Path<(String, String)>,
    query: Result<Query<InstanceQuery>, QueryRejection>,
    Extension(user): Extension<User>,
    key: RequestKey,
) -> Accepted {
    let run_id = parse_run_id(&run_id)?;
    let task_id = TaskId::new(task_id).map_err(|e| ApiError::BadRequest(e.to_string()))?;
    let Query(query) = query.map_err(|e| ApiError::BadRequest(e.body_text()))?;
    // A mapped task's instance must be named (decision 82); checked when the run is known.
    let mut map_index = query.map_index.filter(|index| *index != -1);
    if let Some(found) = state.db.run_record(&run_id).await? {
        let mapped = mapped_count(&state, &found.id, &task_id).await?;
        map_index = Some(instance_of(
            mapped,
            &task_id,
            query.map_index,
            NoInstance::Refused,
        )?)
        .filter(|index| *index >= 0);
    }
    let command = Command::RetryTask {
        run_id,
        task_id,
        map_index,
    };
    submit(&state, &user, key, command).await
}

/// The attempts of a run's task, oldest first.
#[utoipa::path(get, path = "/api/v1/runs/{run_id}/tasks/{task_id}/attempts", tag = "runs",
    params(
        ("run_id" = String, Path, description = "The run's ID"),
        ("task_id" = String, Path, description = "The task's ID"),
        InstanceQuery
    ),
    responses(
        (status = 200, body = AttemptList),
        (status = 400, body = ErrorBody),
        (status = 404, body = ErrorBody)
    ))]
pub async fn list_attempts(
    State(state): State<ApiState>,
    Path((run_id, task_id)): Path<(String, String)>,
    query: Result<Query<InstanceQuery>, QueryRejection>,
) -> ApiResult<AttemptList> {
    let task_id = TaskId::new(task_id).map_err(|e| ApiError::BadRequest(e.to_string()))?;
    let Query(query) = query.map_err(|e| ApiError::BadRequest(e.body_text()))?;
    let run_id = known_run(&state, &run_id).await?.id;
    let mapped = mapped_count(&state, &run_id, &task_id).await?;
    let map_index = instance_of(mapped, &task_id, query.map_index, NoInstance::Refused)?;
    let attempts = state
        .db
        .instance_attempts(&run_id, &task_id, map_index)
        .await?;
    Ok(Json(AttemptList {
        attempts: attempts.iter().map(Into::into).collect(),
    }))
}
