//! Calls about the deployment: workers, extensions, samples, memory, connections.

use super::{
    AttemptMemoryList, CheckConnectionsRequest, Client, ClientError, CommandView, ConnectionList,
    ConnectionsResult, DagMemoryList, DeploymentView, Duration, MemoryTotals, Method,
    SampleSeriesList, TaskFlowList, TestConnectionRequest, Transport, WorkerList, path,
    path_segment, to_body,
};
use schedr_model::WorkerId;

/// What `schedr workers drain` / `resume` asks of a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerAction {
    /// Drain it for maintenance.
    Drain,
    /// Let it take tasks again.
    Resume,
}

/// A query string of `first` (empty for none) and the `optional` parameters given, escaped.
pub(super) fn extension_query(first: &str, optional: &[(&str, Option<&str>)]) -> String {
    let mut parts: Vec<String> = (!first.is_empty())
        .then(|| first.to_owned())
        .into_iter()
        .collect();
    parts.extend(
        optional
            .iter()
            .filter_map(|(key, value)| value.map(|v| format!("{key}={}", path_segment(v)))),
    );
    if parts.is_empty() {
        String::new()
    } else {
        format!("?{}", parts.join("&"))
    }
}

impl<T: Transport> Client<T> {
    /// `GET /api/v1/workers`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn workers(&self) -> Result<WorkerList, ClientError> {
        self.call(Method::Get, "/api/v1/workers".to_owned(), None)
            .await
    }

    /// `GET /api/v1/extensions`: the extensions workers ran (decision 513).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn extensions(&self) -> Result<schedr_api::extensions::ExtensionList, ClientError> {
        self.call(Method::Get, "/api/v1/extensions".to_owned(), None)
            .await
    }

    /// `GET /api/v1/extensions/{name}?worker=&version=`: its versions on its workers, and the
    /// declarations and events of `version` (the highest when not given, DN40), of `worker`
    /// only when given (DN21).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn extension(
        &self,
        name: &str,
        worker: Option<&WorkerId>,
        version: Option<&str>,
    ) -> Result<schedr_api::extensions::ExtensionView, ClientError> {
        let query = extension_query(
            "",
            &[
                ("worker", worker.map(WorkerId::as_str)),
                ("version", version),
            ],
        );
        self.call(
            Method::Get,
            format!("/api/v1/extensions/{}{query}", path_segment(name)),
            None,
        )
        .await
    }

    /// `GET /api/v1/extensions/{name}/metrics?range=&worker=&version=`: its metrics over
    /// `range`, of `worker` only when given (DN21), of `version` (the highest when not given,
    /// DN40).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn extension_metrics(
        &self,
        name: &str,
        range: &str,
        worker: Option<&WorkerId>,
        version: Option<&str>,
    ) -> Result<schedr_api::extensions::ExtensionMetrics, ClientError> {
        let first = format!("range={}", path_segment(range));
        let query = extension_query(
            &first,
            &[
                ("worker", worker.map(WorkerId::as_str)),
                ("version", version),
            ],
        );
        self.call(
            Method::Get,
            format!("/api/v1/extensions/{}/metrics{query}", path_segment(name)),
            None,
        )
        .await
    }

    /// `GET /api/v1/deployment`: the deployment's nodes and their configurations (masked).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn deployment(&self) -> Result<DeploymentView, ClientError> {
        self.call(Method::Get, "/api/v1/deployment".to_owned(), None)
            .await
    }

    /// `GET /api/v1/metrics/samples`: each process's samples over `range` (`1h`, `24h`, `7d`,
    /// `30d`), or one process's.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn samples(
        &self,
        range: &str,
        process: Option<&str>,
    ) -> Result<SampleSeriesList, ClientError> {
        let process = process.map_or_else(String::new, |p| format!("&process={}", path(p)));
        self.call(
            Method::Get,
            format!("/api/v1/metrics/samples?range={}{process}", path(range)),
            None,
        )
        .await
    }

    /// `GET /api/v1/metrics/tasks`: the attempts over `range` in buckets: how many ended, by
    /// how, and the start latency of those started (decision 494).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn task_flow(&self, range: &str) -> Result<TaskFlowList, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/metrics/tasks?range={}", path(range)),
            None,
        )
        .await
    }

    /// `GET /api/v1/metrics/memory`: every process's memory together over `range`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn memory_totals(&self, range: &str) -> Result<MemoryTotals, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/metrics/memory?range={}", path(range)),
            None,
        )
        .await
    }

    /// `GET /api/v1/dags/{dag}/tasks/{task}/memory`: the task's last attempts' peak memory.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn task_memory(
        &self,
        dag: &str,
        task: &str,
    ) -> Result<AttemptMemoryList, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/dags/{}/tasks/{}/memory", path(dag), path(task)),
            None,
        )
        .await
    }

    /// `GET /api/v1/dags/{dag}/memory`: each task's p95 peak memory against its limit.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn dag_memory(&self, dag: &str) -> Result<DagMemoryList, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/dags/{}/memory", path(dag)),
            None,
        )
        .await
    }

    /// `GET /api/v1/connections`: each root's connections and the tasks declaring them.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn connections(&self) -> Result<ConnectionList, ClientError> {
        self.call(Method::Get, "/api/v1/connections".to_owned(), None)
            .await
    }

    /// `POST /api/v1/connections/check`: the command (`schedr connections check`).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn check_connections(
        &self,
        request: &CheckConnectionsRequest,
    ) -> Result<CommandView, ClientError> {
        let body = to_body(request)?;
        self.call(
            Method::Post,
            "/api/v1/connections/check".to_owned(),
            Some(body),
        )
        .await
    }

    /// `POST /api/v1/connections/{name}/test`: the command (`schedr connections test`).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn test_connection(
        &self,
        name: &str,
        request: &TestConnectionRequest,
    ) -> Result<CommandView, ClientError> {
        let body = to_body(request)?;
        self.call(
            Method::Post,
            format!("/api/v1/connections/{}/test", path(name)),
            Some(body),
        )
        .await
    }

    /// Reads an applied connections command back until every job has its answer (or was
    /// lost), for at most `timeout`: its result.
    ///
    /// # Errors
    ///
    /// [`ClientError::Timeout`] if a worker hasn't answered by then, a result that doesn't
    /// read ([`ClientError::Unexpected`]), or a request failure.
    pub async fn wait_connections(
        &self,
        command: CommandView,
        timeout: Duration,
    ) -> Result<ConnectionsResult, ClientError> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut current = command;
        loop {
            let result: ConnectionsResult = current
                .result
                .clone()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| ClientError::Unexpected(format!("a connections result: {e}")))?
                .unwrap_or_default();
            if result.finished() {
                return Ok(result);
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(ClientError::Timeout {
                    command_id: current.command_id,
                });
            }
            tokio::time::sleep(self.poll).await;
            current = self.command(&current.command_id).await?;
        }
    }

    /// `POST /api/v1/workers/{worker}/{action}` (`drain` or `resume`): the command.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn worker_action(
        &self,
        worker_id: &WorkerId,
        action: WorkerAction,
    ) -> Result<CommandView, ClientError> {
        let action = match action {
            WorkerAction::Drain => "drain",
            WorkerAction::Resume => "resume",
        };
        self.call(
            Method::Post,
            format!("/api/v1/workers/{}/{action}", path(worker_id.as_str())),
            None,
        )
        .await
    }
}
