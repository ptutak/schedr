//! Calls about runs: listed, triggered, cancelled; their tasks, attempts, outputs, logs, resources, commands, Parcels and timeline.

use super::{
    AllRunsQuery, AttemptList, Chunks, Client, ClientError, CommandList, CommandView, LogChunk,
    Method, OutputView, ResourceList, RunDetail, RunList, Streamed, TimelineList, Timestamp,
    Transport, TriggerRequest, path, to_body,
};
use schedr_model::RunId;

/// What `schedr tasks` asks of a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskAction {
    /// Cancel it.
    Cancel,
    /// Retry it (an `unschedulable` one).
    Retry,
}

/// The query parameter naming a mapped task's instance (`?map_index=N`, or with `&` after
/// other parameters); empty for none.
pub(super) fn instance(map_index: Option<u32>, separator: char) -> String {
    map_index.map_or_else(String::new, |i| format!("{separator}map_index={i}"))
}

impl<T: Transport> Client<T> {
    /// `GET /api/v1/runs/{run}/timeline?limit=`: what the master did about the run and why,
    /// newest first (M5.3k).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn run_timeline(
        &self,
        run_id: &RunId,
        limit: u32,
    ) -> Result<TimelineList, ClientError> {
        self.call(
            Method::Get,
            format!(
                "/api/v1/runs/{}/timeline?limit={limit}",
                path(run_id.as_str())
            ),
            None,
        )
        .await
    }

    /// `GET /api/v1/runs/{run_id}/parcels`: the Parcels a run sent, with their receipts and
    /// hints.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn run_parcels(
        &self,
        run_id: &RunId,
    ) -> Result<Vec<schedr_api::parcels::SentParcelView>, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/runs/{}/parcels", path(run_id.as_str())),
            None,
        )
        .await
    }

    /// `GET /api/v1/runs/{run}/resources`: a run's resources.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn run_resources(&self, run: &RunId) -> Result<ResourceList, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/runs/{}/resources", path(run.as_str())),
            None,
        )
        .await
    }

    /// `GET /api/v1/dags/{dag}/runs`, optionally for one moment.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn runs(
        &self,
        dag: &str,
        planned_for: Option<Timestamp>,
    ) -> Result<RunList, ClientError> {
        self.runs_page(dag, planned_for, 1, None).await
    }

    /// `GET /api/v1/dags/{dag}/runs?page=...&limit=...`: a page of a DAG's runs (M5.2j). The
    /// first page and no limit send neither, as a webserver older than 1.2 refuses `page`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn runs_page(
        &self,
        dag: &str,
        planned_for: Option<Timestamp>,
        page: u32,
        limit: Option<u32>,
    ) -> Result<RunList, ClientError> {
        let mut params = Vec::new();
        if let Some(at) = planned_for {
            params.push(format!("for={at}"));
        }
        if let Some(limit) = limit {
            params.push(format!("limit={limit}"));
        }
        // Not the first (an older webserver refuses it); 0 is sent, for the server to refuse.
        if page != 1 {
            params.push(format!("page={page}"));
        }
        let query = if params.is_empty() {
            String::new()
        } else {
            format!("?{}", params.join("&"))
        };
        self.call(
            Method::Get,
            format!("/api/v1/dags/{}/runs{query}", path(dag)),
            None,
        )
        .await
    }

    /// `GET /api/v1/runs?dag=...&state=...&before=...&before_run=...&limit=...&page=...`: runs of every DAG (or one),
    /// newest triggered first.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn all_runs(&self, query: &AllRunsQuery) -> Result<RunList, ClientError> {
        let mut params = Vec::new();
        if let Some(dag) = &query.dag {
            params.push(format!("dag={}", path(dag.as_str())));
        }
        if let Some(part) = &query.dag_contains {
            params.push(format!("dag_contains={}", path(part)));
        }
        if let Some(state) = query.state {
            params.push(format!("state={state}"));
        }
        if let Some(before) = query.before {
            params.push(format!("before={}", path(&before.to_string())));
        }
        if let Some(run_id) = &query.before_run {
            params.push(format!("before_run={}", path(run_id.as_str())));
        }
        if let Some(limit) = query.limit {
            params.push(format!("limit={limit}"));
        }
        // Oldest first and its cursor, sent only when asked: a webserver older than 1.2
        // refuses them.
        if query.order == Some(schedr_api::views::ListOrder::Asc) {
            params.push("order=asc".to_owned());
        }
        if let Some(after) = query.after {
            params.push(format!("after={}", path(&after.to_string())));
        }
        if let Some(run_id) = &query.after_run {
            params.push(format!("after_run={}", path(run_id.as_str())));
        }
        // Past the first only: a webserver older than paging (1.2) refuses it, and its first
        // page is the same without (M5.2j).
        if let Some(page) = query.page.filter(|page| *page != 1) {
            params.push(format!("page={page}"));
        }
        let query = if params.is_empty() {
            String::new()
        } else {
            format!("?{}", params.join("&"))
        };
        self.call(Method::Get, format!("/api/v1/runs{query}"), None)
            .await
    }

    /// `GET /api/v1/runs/{run}/dag`: the DAG JSON of the version the run ran with.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn run_dag(&self, run_id: &RunId) -> Result<serde_json::Value, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/runs/{}/dag", path(run_id.as_str())),
            None,
        )
        .await
    }

    /// `GET /api/v1/runs/{run}/commands`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn run_commands(&self, run_id: &RunId) -> Result<CommandList, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/runs/{}/commands", path(run_id.as_str())),
            None,
        )
        .await
    }

    /// `GET /api/v1/runs/{run}/tasks/{task}/output` (an error with status 404 while it has
    /// none).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn output(&self, run_id: &RunId, task_id: &str) -> Result<OutputView, ClientError> {
        self.instance_output(run_id, task_id, None).await
    }

    /// As [`Self::output`], of one instance of a mapped task (`None`: a mapped task's whole
    /// list, decision 81).
    ///
    /// # Errors
    ///
    /// As [`Self::output`].
    pub async fn instance_output(
        &self,
        run_id: &RunId,
        task_id: &str,
        map_index: Option<u32>,
    ) -> Result<OutputView, ClientError> {
        self.call(
            Method::Get,
            format!(
                "/api/v1/runs/{}/tasks/{}/output{}",
                path(run_id.as_str()),
                path(task_id),
                instance(map_index, '?')
            ),
            None,
        )
        .await
    }

    /// `GET /api/v1/commands/{command}`: a command and the master's decision.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn command(&self, command_id: &str) -> Result<CommandView, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/commands/{}", path(command_id)),
            None,
        )
        .await
    }

    /// `GET /api/v1/runs/{run}`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn run(&self, run_id: &RunId) -> Result<RunDetail, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/runs/{}", path(run_id.as_str())),
            None,
        )
        .await
    }

    /// `GET /api/v1/runs/{run}/tasks/{task}/attempts`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn attempts(
        &self,
        run_id: &RunId,
        task_id: &str,
    ) -> Result<AttemptList, ClientError> {
        self.instance_attempts(run_id, task_id, None).await
    }

    /// As [`Self::attempts`], of one instance of a mapped task (decision 82).
    ///
    /// # Errors
    ///
    /// As [`Self::attempts`].
    pub async fn instance_attempts(
        &self,
        run_id: &RunId,
        task_id: &str,
        map_index: Option<u32>,
    ) -> Result<AttemptList, ClientError> {
        self.call(
            Method::Get,
            format!(
                "/api/v1/runs/{}/tasks/{}/attempts{}",
                path(run_id.as_str()),
                path(task_id),
                instance(map_index, '?')
            ),
            None,
        )
        .await
    }

    /// `GET /api/v1/runs/{run}/tasks/{task}/attempts/{try}/log?from=...`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails (the worker is gone, the log deleted) or the
    /// answer doesn't read.
    pub async fn log(
        &self,
        run_id: &RunId,
        task_id: &str,
        try_number: u32,
        from: u64,
    ) -> Result<LogChunk, ClientError> {
        self.call(
            Method::Get,
            format!(
                "/api/v1/runs/{}/tasks/{}/attempts/{try_number}/log?from={from}",
                path(run_id.as_str()),
                path(task_id)
            ),
            None,
        )
        .await
    }

    /// As [`Self::log`], at most `limit` bytes (the API's limits apply).
    ///
    /// # Errors
    ///
    /// As [`Self::log`].
    pub async fn log_part(
        &self,
        run_id: &RunId,
        task_id: &str,
        try_number: u32,
        from: u64,
        limit: u64,
    ) -> Result<LogChunk, ClientError> {
        self.instance_log_part(run_id, (task_id, None), try_number, from, limit)
            .await
    }

    /// As [`Self::log_part`], of one instance of a mapped task (decision 82).
    ///
    /// # Errors
    ///
    /// As [`Self::log`].
    pub async fn instance_log_part(
        &self,
        run_id: &RunId,
        (task_id, map_index): (&str, Option<u32>),
        try_number: u32,
        from: u64,
        limit: u64,
    ) -> Result<LogChunk, ClientError> {
        self.call(
            Method::Get,
            format!(
                "/api/v1/runs/{}/tasks/{}/attempts/{try_number}/log?from={from}&limit={limit}{}",
                path(run_id.as_str()),
                path(task_id),
                instance(map_index, '&')
            ),
            None,
        )
        .await
    }

    /// `GET .../attempts/{try}/log.txt`: the attempt's whole log, masked line by line, as it
    /// comes (Codex's review of M5.2i5: read in parts, a long line was cut).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the transport can't stream.
    pub async fn instance_log_file(
        &self,
        run_id: &RunId,
        (task_id, map_index): (&str, Option<u32>),
        try_number: u32,
    ) -> Result<Chunks, ClientError> {
        self.transport
            .open(
                format!(
                    "/api/v1/runs/{}/tasks/{}/attempts/{try_number}/log.txt{}",
                    path(run_id.as_str()),
                    path(task_id),
                    instance(map_index, '?')
                ),
                Streamed::File,
            )
            .await
    }

    /// `POST /api/v1/dags/{dag}/runs`: the command; `params`, values for the run's
    /// parameters over the DAG's defaults.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn trigger(
        &self,
        dag: &str,
        planned_for: Option<Timestamp>,
        params: Option<&serde_json::Map<String, serde_json::Value>>,
    ) -> Result<CommandView, ClientError> {
        self.trigger_with(
            dag,
            &TriggerRequest {
                planned_for,
                params: params.cloned(),
                ..TriggerRequest::default()
            },
        )
        .await
    }

    /// `POST /api/v1/dags/{dag}/runs`: the command, for a run asked for in full.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn trigger_with(
        &self,
        dag: &str,
        request: &TriggerRequest,
    ) -> Result<CommandView, ClientError> {
        let body = to_body(request)?;
        self.call(
            Method::Post,
            format!("/api/v1/dags/{}/runs", path(dag)),
            Some(body),
        )
        .await
    }

    /// `POST /api/v1/runs/{run}/cancel`: the command.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn cancel(&self, run_id: &RunId) -> Result<CommandView, ClientError> {
        self.call(
            Method::Post,
            format!("/api/v1/runs/{}/cancel", path(run_id.as_str())),
            None,
        )
        .await
    }

    /// `POST /api/v1/runs/{run}/tasks/{task}/{action}` (`cancel` or `retry`): the command.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn task_action(
        &self,
        run_id: &RunId,
        (task_id, map_index): (&str, Option<u32>),
        action: TaskAction,
    ) -> Result<CommandView, ClientError> {
        let action = match action {
            TaskAction::Cancel => "cancel",
            TaskAction::Retry => "retry",
        };
        self.call(
            Method::Post,
            format!(
                "/api/v1/runs/{}/tasks/{}/{action}{}",
                path(run_id.as_str()),
                path(task_id),
                instance(map_index, '?')
            ),
            None,
        )
        .await
    }
}
