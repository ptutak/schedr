//! Connections: listed, checked and tested.

use super::{
    Accepted, ApiError, ApiResult, ApiState, Bytes, CheckConnectionsRequest, Command, CommandView,
    ConnectionList, ErrorBody, Extension, Json, Path, RequestKey, State, TestConnectionRequest,
    User, optional_body, submit,
};
use schedr_model::WorkerId;

/// Each DAG root's connections in its current code (decision 211): name, type, the file
/// defining it, why one can't be used, and the DAGs and tasks declaring it; never a value.
/// A task declaring a connection no file defines lists it too, refused.
#[utoipa::path(get, path = "/api/v1/connections", tag = "connections",
    responses((status = 200, body = ConnectionList)))]
pub async fn list_connections(State(state): State<ApiState>) -> ApiResult<ConnectionList> {
    let mut registries = std::collections::BTreeMap::new();
    for root in state.db.current_parses().await?.into_keys() {
        let registry = state.db.current_connections(&root).await?;
        registries.insert(root, registry);
    }
    let dags = state.db.stored_dags().await?;
    Ok(Json(ConnectionList::of(&registries, &dags)))
}

/// The default time a connection test may take (decision 200), unless `[webserver]
/// connection_test_timeout` says.
pub const CONNECTION_TEST_TIMEOUT: std::time::Duration = std::time::Duration::from_mins(1);

/// Render connections on a worker (`schedr connections check`, decision 174): each secret
/// they name present or missing, never a value. The command's result fills in as the
/// workers answer: poll it until no job is `running`.
#[utoipa::path(post, path = "/api/v1/connections/check", tag = "connections",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's for this request: sent again with it, it is the command stored the first time (B140)")),
    request_body(content = CheckConnectionsRequest, description = "Optional; every root's connections by default"),
    responses((status = 202, body = CommandView), (status = 400, body = ErrorBody)))]
pub async fn check_connections(
    State(state): State<ApiState>,
    Extension(user): Extension<User>,
    key: RequestKey,
    body: Bytes,
) -> Accepted {
    let request: CheckConnectionsRequest = optional_body(&body)?;
    let command = Command::CheckConnections {
        root: request.root,
        name: request.name,
        worker: (request.worker).map(WorkerId::new),
    };
    submit(&state, &user, key, command).await
}

/// Open a connection on a worker and run its check (`schedr connections test`, decisions
/// 198-200), beside the tasks. The command's result fills in when the worker answers.
#[utoipa::path(post, path = "/api/v1/connections/{name}/test", tag = "connections",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's for this request: sent again with it, it is the command stored the first time (B140)"),
        ("name" = String, Path, description = "The connection's name")),
    request_body(content = TestConnectionRequest, description = "Optional"),
    responses((status = 202, body = CommandView), (status = 400, body = ErrorBody)))]
pub async fn test_connection(
    State(state): State<ApiState>,
    Path(name): Path<String>,
    Extension(user): Extension<User>,
    key: RequestKey,
    body: Bytes,
) -> Accepted {
    let request: TestConnectionRequest = optional_body(&body)?;
    let default_ms = u64::try_from(state.connection_test_timeout.as_millis()).unwrap_or(u64::MAX);
    let timeout_ms = request.timeout_ms.unwrap_or(default_ms);
    if timeout_ms == 0 || timeout_ms > schedr_model::commands::MAX_CONNECTION_TEST_MS {
        return Err(ApiError::BadRequest(format!(
            "timeout_ms: 1 to {}",
            schedr_model::commands::MAX_CONNECTION_TEST_MS
        )));
    }
    let command = Command::TestConnection {
        name,
        root: request.root,
        worker: (request.worker).map(WorkerId::new),
        timeout_ms,
    };
    submit(&state, &user, key, command).await
}
