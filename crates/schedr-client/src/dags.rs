//! Calls about DAGs: listed, read, paused; their import errors, backfills and timeline.

use std::fmt::Write as _;

use super::{
    BackfillList, BackfillRequest, BackfillView, Client, ClientError, CommandView, DagList,
    DagView, ImportErrorList, Method, PauseRequest, TimelineList, Transport, path, to_body,
};

/// What [`Client::set_paused`] does to a DAG.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Switch {
    /// Pauses it, its runs going on.
    Pause,
    /// Pauses it and cancels its runs.
    PauseAndCancelRuns,
    /// Unpauses it.
    Unpause,
}

impl<T: Transport> Client<T> {
    /// `GET /api/v1/dags/{dag}/timeline?limit=`: a DAG's own (its trigger's), newest first
    /// (M5.3k).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn dag_timeline(&self, dag: &str, limit: u32) -> Result<TimelineList, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/dags/{}/timeline?limit={limit}", path(dag)),
            None,
        )
        .await
    }

    /// `GET /api/v1/import-errors`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn import_errors(&self) -> Result<ImportErrorList, ClientError> {
        self.call(Method::Get, "/api/v1/import-errors".to_owned(), None)
            .await
    }

    /// `GET /api/v1/dags`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn dags(&self) -> Result<DagList, ClientError> {
        self.call(Method::Get, "/api/v1/dags".to_owned(), None)
            .await
    }

    /// `GET /api/v1/dags?page=...&limit=...`: a page of the DAGs (M5.2j), saying what follows.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails (a webserver older than 1.2 refuses the
    /// parameters) or the answer doesn't read.
    pub async fn dags_page(&self, page: u32, limit: Option<u32>) -> Result<DagList, ClientError> {
        let mut query = format!("?page={page}");
        if let Some(limit) = limit {
            let _ = write!(query, "&limit={limit}");
        }
        self.call(Method::Get, format!("/api/v1/dags{query}"), None)
            .await
    }

    /// `GET /api/v1/dags/{dag}`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails (a DAG that doesn't exist: the server's 404) or
    /// the answer doesn't read.
    pub async fn dag(&self, dag: &str) -> Result<DagView, ClientError> {
        self.call(Method::Get, format!("/api/v1/dags/{}", path(dag)), None)
            .await
    }

    /// `POST /api/v1/dags/{dag}/pause` or `.../unpause`, as `switch` says: the command.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn set_paused(&self, dag: &str, switch: Switch) -> Result<CommandView, ClientError> {
        let (action, body) = match switch {
            Switch::Pause | Switch::PauseAndCancelRuns => {
                let request = PauseRequest {
                    cancel_runs: switch == Switch::PauseAndCancelRuns,
                };
                ("pause", Some(to_body(&request)?))
            }
            Switch::Unpause => ("unpause", None),
        };
        self.call(
            Method::Post,
            format!("/api/v1/dags/{}/{action}", path(dag)),
            body,
        )
        .await
    }

    /// `POST /api/v1/dags/{dag}/backfills`: the command (`schedr runs backfill`).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn backfill(
        &self,
        dag: &str,
        request: &BackfillRequest,
    ) -> Result<CommandView, ClientError> {
        let body = to_body(request)?;
        self.call(
            Method::Post,
            format!("/api/v1/dags/{}/backfills", path(dag)),
            Some(body),
        )
        .await
    }

    /// `GET /api/v1/dags/{dag}/backfills`: its newest backfills.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn dag_backfills(&self, dag: &str) -> Result<BackfillList, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/dags/{}/backfills", path(dag)),
            None,
        )
        .await
    }

    /// `GET /api/v1/backfills/{backfill}`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn get_backfill(&self, backfill_id: &str) -> Result<BackfillView, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/backfills/{}", path(backfill_id)),
            None,
        )
        .await
    }

    /// `POST /api/v1/backfills/{backfill}/cancel`: the command (`schedr runs cancel --backfill`).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn cancel_backfill(&self, backfill_id: &str) -> Result<CommandView, ClientError> {
        self.call(
            Method::Post,
            format!("/api/v1/backfills/{}/cancel", path(backfill_id)),
            None,
        )
        .await
    }
}
