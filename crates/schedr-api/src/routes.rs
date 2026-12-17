//! The `/api/v1` endpoints: reads straight from the database, actions as command rows.
//!
//! A handler's errors are its OpenAPI responses (`ErrorBody` with 400 / 404 / 503 / 500); the doc
//! comments are the endpoints' descriptions in the OpenAPI document, so they carry no
//! `# Errors` sections.
#![expect(
    clippy::missing_errors_doc,
    reason = "handler docs become OpenAPI descriptions; errors are listed as responses"
)]

use std::collections::{BTreeSet, HashMap};

use axum::body::Bytes;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use jiff::Timestamp;
use schedr_db::commands::Submitted;
use schedr_db::reads::RunFilter;
use schedr_db::runs::Held;
use schedr_model::commands::{AskedEvent, Command};
use schedr_model::logs::{MASK_CONTEXT, MAX_CHUNK, MIN_CHUNK};
use schedr_model::{DagId, ResourceState, TaskId, TaskInstanceState, WorkerState};

use crate::auth::User;
use crate::error::ApiError;
use crate::logs::{LogFetchError, masked_lines};
use crate::state::ApiState;
use crate::views::{
    Ahead, AllRunsQuery, AttemptList, BackfillList, BackfillRequest, BackfillView,
    CheckConnectionsRequest, CommandList, CommandView, ConnectionList, DagList, DagView, DagsQuery,
    DeploymentView, ErrorBody, EventList, EventView, ImportErrorList, ImportErrorView,
    InstanceQuery, LimitView, LogChunk, LogQuery, MasterView, NodeView, OutputView, ParamFieldView,
    PauseRequest, ProblemView, ResourceList, ResourceView, RunDetail, RunList, RunView, RunsQuery,
    SensorList, SensorView, TaskView, TestConnectionRequest, TimelineLineView, TimelineList,
    TriggerList, TriggerLogChunk, TriggerLogQuery, TriggerRequest, TriggerRunList, TriggerRunView,
    TriggerView, WorkerList, WorkerNodeView, WorkerUsageView, WorkerView,
};

mod backfills;
mod body;
mod commands;
mod connections;
mod dags;
mod deployment;
mod logs;
mod runs;
#[cfg(test)]
mod tests;
mod timeline;
mod triggers;
pub use backfills::{
    __path_cancel_backfill, __path_create_backfill, __path_get_backfill, __path_list_dag_backfills,
    cancel_backfill, create_backfill, get_backfill, list_dag_backfills,
};
pub(crate) use body::read_body;
use body::{optional_body, parse_run_id, parse_uuid, refuse_nul};
use commands::submit;
pub use commands::{__path_get_command, MAX_REQUEST_KEY, RequestKey, get_command};
pub use connections::{
    __path_check_connections, __path_list_connections, __path_test_connection,
    CONNECTION_TEST_TIMEOUT, check_connections, list_connections, test_connection,
};
pub use dags::{
    __path_get_dag, __path_list_dags, __path_list_import_errors, __path_pause_dag,
    __path_unpause_dag, get_dag, list_dags, list_import_errors, pause_dag, unpause_dag,
};
pub(crate) use deployment::postmen;
pub use deployment::{
    __path_drain_worker, __path_get_deployment, __path_list_workers, __path_resume_worker,
    MASTERS_HEARD_WITHIN, SAMPLED_INTERVALS, SAMPLED_WITHIN, drain_worker, get_deployment,
    list_workers, resume_worker,
};
pub use logs::{__path_get_log, get_log};
pub(crate) use logs::{LogPlace, log_source};
use logs::{read_log_part, worker_logs};
pub use runs::{
    __path_cancel_run, __path_cancel_task, __path_get_output, __path_get_run, __path_get_run_dag,
    __path_get_run_resource, __path_list_all_runs, __path_list_attempts, __path_list_run_commands,
    __path_list_run_resources, __path_list_runs, __path_retry_task, __path_trigger_run, cancel_run,
    cancel_task, get_output, get_run, get_run_dag, get_run_resource, list_all_runs, list_attempts,
    list_run_commands, list_run_resources, list_runs, retry_task, trigger_run,
};
use runs::{NoInstance, instance_of, mapped_count};
pub use timeline::{
    __path_dag_timeline, __path_run_timeline, TimelineQuery, dag_timeline, run_timeline,
};
pub use triggers::{
    __path_dag_trigger, __path_list_switched_off_sensors, __path_list_trigger_runs,
    __path_list_triggers, __path_restart_trigger, __path_skip_trigger_run, __path_switch_on_sensor,
    __path_switch_on_trigger, __path_trigger_events, __path_trigger_run_log, EventsQuery,
    dag_trigger, list_switched_off_sensors, list_trigger_runs, list_triggers, restart_trigger,
    skip_trigger_run, switch_on_sensor, switch_on_trigger, trigger_events, trigger_run_log,
};

#[cfg(test)]
use triggers::poke_stuck;

#[cfg(test)]
use triggers::trigger_view;

#[cfg(test)]
use runs::worst_cleanup;

/// How many runs a list returns when the client doesn't say.
pub const DEFAULT_RUNS: u32 = 50;

pub(crate) type ApiResult<T> = Result<Json<T>, ApiError>;
type Accepted = Result<(StatusCode, Json<CommandView>), ApiError>;

/// A numbered page's limit and how many rows come before it (decision 517): `page` from 1,
/// 1 by default; the limit 50 by default, 1 to 500.
fn page_of(page: Option<u32>, limit: Option<u32>) -> Result<(u32, u64), ApiError> {
    let page = page.unwrap_or(1);
    if page == 0 {
        return Err(ApiError::BadRequest("`page` counts from 1".to_owned()));
    }
    let limit = limit
        .unwrap_or(DEFAULT_RUNS)
        .clamp(1, schedr_db::reads::MAX_RUNS);
    Ok((limit, u64::from(page - 1) * u64::from(limit)))
}

pub(crate) async fn known_dag(
    state: &ApiState,
    dag_id: &DagId,
) -> Result<schedr_db::dags::StoredDag, ApiError> {
    state
        .db
        .stored_dag(dag_id)
        .await?
        .filter(|d| !d.removed)
        .ok_or_else(|| ApiError::NotFound(format!("no DAG `{dag_id}`")))
}

pub(crate) async fn known_run(
    state: &ApiState,
    run_id: &str,
) -> Result<schedr_db::reads::RunRecord, ApiError> {
    let run_id = parse_run_id(run_id)?;
    state
        .db
        .run_record(&run_id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("no run `{run_id}`")))
}

pub(crate) fn parse_dag_id(text: &str) -> Result<DagId, ApiError> {
    DagId::new(text).map_err(|e| ApiError::BadRequest(e.to_string()))
}
