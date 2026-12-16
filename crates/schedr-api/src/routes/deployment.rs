//! The deployment, its masters and workers: listed, drained and resumed.

use super::{
    Accepted, ApiError, ApiResult, ApiState, Command, CommandView, DeploymentView, ErrorBody,
    Extension, HashMap, Json, MasterView, NodeView, Path, ProblemView, RequestKey, State,
    Timestamp, User, WorkerList, WorkerNodeView, WorkerState, WorkerUsageView, WorkerView, submit,
};
use schedr_model::WorkerId;

/// Every worker the master has seen, gone ones included.
#[utoipa::path(get, path = "/api/v1/workers", tag = "workers",
    responses((status = 200, body = WorkerList)))]
pub async fn list_workers(State(state): State<ApiState>) -> ApiResult<WorkerList> {
    let workers = state.db.workers().await?;
    let mut nodes: HashMap<WorkerId, schedr_db::nodes::WorkerNode> = state
        .db
        .worker_nodes()
        .await?
        .into_iter()
        .map(|node| (node.worker_id.clone(), node))
        .collect();
    Ok(Json(WorkerList {
        workers: workers
            .iter()
            .map(|worker| {
                let node = nodes.remove(&worker.id);
                WorkerView {
                    master_id: node.as_ref().and_then(|n| n.master_id.clone()),
                    memory: node
                        .as_ref()
                        .and_then(|n| n.usage.as_ref())
                        .map(crate::views::WorkerMemoryView::from),
                    ..WorkerView::from(worker)
                }
            })
            .collect(),
    }))
}

/// The deployment this webserver serves, as nodes (decisions 121-123): this webserver, the
/// masters heard from in the last 30 s (the leader first; standbys too), and every worker,
/// each with its effective configuration as the node masked it (secrets never in clear).
#[utoipa::path(get, path = "/api/v1/deployment", tag = "workers",
    responses((status = 200, body = DeploymentView)))]
pub async fn get_deployment(
    State(state): State<ApiState>,
    Extension(user): Extension<User>,
) -> ApiResult<DeploymentView> {
    let since = (state.clock)()
        .checked_sub(state.limits.masters_heard_within)
        .unwrap_or(Timestamp::UNIX_EPOCH);
    let masters = state.db.masters(since).await?;
    // The import errors of files each worker parsed: a warning on its node.
    let mut import_errors: HashMap<String, usize> = HashMap::new();
    for error in state.db.current_import_errors().await? {
        *import_errors
            .entry(String::from(error.worker_id))
            .or_default() += 1;
    }
    let mut nodes: HashMap<WorkerId, schedr_db::nodes::WorkerNode> = state
        .db
        .worker_nodes()
        .await?
        .into_iter()
        .map(|node| (node.worker_id.clone(), node))
        .collect();
    let workers = state
        .db
        .workers()
        .await?
        .into_iter()
        .map(|worker| {
            let node = nodes.remove(&worker.id);
            let problems = worker_problems(&worker, import_errors.get(worker.id.as_str()).copied());
            WorkerNodeView {
                problems,
                queues: worker.queues.clone(),
                slots: worker.slots,
                running: worker.running,
                watcher_slots: worker.watcher_slots,
                running_wait_steps: worker.running_wait_steps,
                state: worker.state.to_string(),
                schedr_version: worker.schedr_version,
                master_id: node.as_ref().and_then(|n| n.master_id.clone()),
                process_id: node.as_ref().and_then(|n| n.process_id.clone()),
                usage: node
                    .as_ref()
                    .and_then(|n| n.usage.clone())
                    .map(WorkerUsageView::from),
                config: node.and_then(|n| n.config),
                worker_id: String::from(worker.id),
            }
        })
        .collect();
    let (postmen, postman_reports) = postmen(&state).await?;
    let outbox_oldest = state.db.outbox_oldest().await?;
    Ok(Json(DeploymentView {
        // What it uses now (decision 463), read for each answer.
        webserver: NodeView {
            usage: (state.usage)().map(crate::views::NodeUsageView::from),
            ..NodeView::clone(&state.node)
        },
        masters: masters.into_iter().map(MasterView::from).collect(),
        workers,
        user: user.0,
        postmen,
        postman_reports,
        outbox_oldest,
    }))
}

/// The postmen fetching this deployment's outbox and their copies' reports (decision note 94);
/// a report that doesn't read as one (written by another version) is left out, logged.
pub(crate) async fn postmen(
    state: &ApiState,
) -> Result<
    (
        Vec<crate::views::PostmanSeenView>,
        Vec<crate::views::PostmanReportView>,
    ),
    ApiError,
> {
    let (seen, reports) = state.db.postmen().await?;
    let seen = seen
        .into_iter()
        .map(|p| crate::views::PostmanSeenView {
            postman: p.postman,
            holder: p.holder,
            federation: p.federation,
            version: p.version,
            seen_at: p.seen_at,
        })
        .collect();
    let reports = reports
        .into_iter()
        .filter_map(
            |r| match serde_json::from_str::<crate::messages::KeptReport>(&r.report) {
                Ok(kept) => Some(crate::views::PostmanReportView {
                    postman: r.postman,
                    copy: r.copy,
                    received_at: r.received_at,
                    federation: kept.federation,
                    version: kept.version,
                    report: kept.report,
                }),
                Err(error) => {
                    tracing::warn!(postman = %r.postman, copy = %r.copy, %error,
                        "a postman's report kept here doesn't read: left out of the page");
                    None
                }
            },
        )
        .collect();
    Ok((seen, reports))
}

/// A worker's problems now (decision 129): lost (an error), disconnected, what it reports wrong
/// and the import errors of the files it parsed (warnings). One offline deregistered on purpose
/// (a restart, a scale-down) and has none: kept for good, it would stay coloured (decision 130).
pub(super) fn worker_problems(
    worker: &schedr_db::workers::WorkerRecord,
    import_errors: Option<usize>,
) -> Vec<ProblemView> {
    let mut problems = Vec::new();
    if worker.state == WorkerState::Offline {
        return problems;
    }
    match worker.state {
        WorkerState::Lost => problems.push(ProblemView {
            error: true,
            message: "lost: it stopped answering, its attempts were given up".to_owned(),
        }),
        WorkerState::Disconnected => problems.push(ProblemView {
            error: false,
            message: "disconnected: lost unless it comes back within its lease".to_owned(),
        }),
        WorkerState::Active | WorkerState::Draining | WorkerState::Offline => {}
    }
    problems.extend(worker.warnings.iter().map(|warning| ProblemView {
        error: false,
        message: schedr_config::masked::mask_text(&warning.message),
    }));
    if let Some(count) = import_errors {
        problems.push(ProblemView {
            error: false,
            message: format!(
                "{count} file{} it parsed failed to import",
                if count == 1 { "" } else { "s" }
            ),
        });
    }
    problems
}

/// How lately a master must have written its row to be shown by default: three of its node
/// heartbeats of 10 s (the webserver passes its own, from `node_heartbeat`).
pub const MASTERS_HEARD_WITHIN: jiff::SignedDuration = jiff::SignedDuration::from_secs(30);

/// A process with no sample this long before the samples are asked for has ended: three of the
/// master's sample intervals of a minute (the webserver passes its own, from
/// `sample_interval`).
pub const SAMPLED_WITHIN: jiff::SignedDuration = jiff::SignedDuration::from_mins(3);

/// How many sample intervals a running process may go unsampled.
pub const SAMPLED_INTERVALS: u32 = 3;

/// Drain a worker for maintenance (`schedr workers drain`): no new tasks, its running ones
/// finish; kept across restarts until resumed. Applied by the master; poll the command for
/// the decision.
#[utoipa::path(post, path = "/api/v1/workers/{worker_id}/drain", tag = "workers",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's for this request: sent again with it, it is the command stored the first time (B140)"),
        ("worker_id" = String, Path, description = "The worker's ID")),
    responses((status = 202, body = CommandView), (status = 400, body = ErrorBody)))]
pub async fn drain_worker(
    State(state): State<ApiState>,
    Path(worker_id): Path<String>,
    Extension(user): Extension<User>,
    key: RequestKey,
) -> Accepted {
    submit(
        &state,
        &user,
        key,
        Command::DrainWorker {
            worker_id: WorkerId::new(worker_id),
        },
    )
    .await
}

/// Let a drained worker take tasks again (`schedr workers resume`). Applied by the master;
/// poll the command for the decision.
#[utoipa::path(post, path = "/api/v1/workers/{worker_id}/resume", tag = "workers",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's for this request: sent again with it, it is the command stored the first time (B140)"),
        ("worker_id" = String, Path, description = "The worker's ID")),
    responses((status = 202, body = CommandView), (status = 400, body = ErrorBody)))]
pub async fn resume_worker(
    State(state): State<ApiState>,
    Path(worker_id): Path<String>,
    Extension(user): Extension<User>,
    key: RequestKey,
) -> Accepted {
    submit(
        &state,
        &user,
        key,
        Command::ResumeWorker {
            worker_id: WorkerId::new(worker_id),
        },
    )
    .await
}
