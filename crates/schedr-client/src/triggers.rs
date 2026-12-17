//! Calls about triggers and sensors: listed, their events and runs, restarted, skipped, switched on.

use super::{
    Client, ClientError, CommandView, EventList, Method, SensorList, Transport, TriggerList,
    TriggerLogChunk, TriggerRunList, TriggerView, path,
};
use schedr_model::TriggerInstanceId;

impl<T: Transport> Client<T> {
    /// `GET /api/v1/triggers`: every DAG's trigger.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn triggers(&self) -> Result<TriggerList, ClientError> {
        self.call(Method::Get, "/api/v1/triggers".to_owned(), None)
            .await
    }

    /// `GET /api/v1/dags/{dag}/trigger`: a DAG's trigger.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn dag_trigger(&self, dag: &str) -> Result<TriggerView, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/dags/{}/trigger", path(dag)),
            None,
        )
        .await
    }

    /// `GET /api/v1/dags/{dag}/trigger/events`: what it found, newest first.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn trigger_events(&self, dag: &str, limit: u32) -> Result<EventList, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/dags/{}/trigger/events?limit={limit}", path(dag)),
            None,
        )
        .await
    }

    /// `GET /api/v1/dags/{dag}/trigger/runs`: its trigger's runs, newest first, each with
    /// where its log is (B272).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn trigger_runs(&self, dag: &str) -> Result<TriggerRunList, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/dags/{}/trigger/runs", path(dag)),
            None,
        )
        .await
    }

    /// `GET /api/v1/dags/{dag}/trigger/runs/{instance}/log`: a part of a trigger run's log,
    /// from `from`, at most `limit` bytes.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn trigger_log_part(
        &self,
        dag: &str,
        instance_id: &TriggerInstanceId,
        from: u64,
        limit: u64,
    ) -> Result<TriggerLogChunk, ClientError> {
        self.call(
            Method::Get,
            format!(
                "/api/v1/dags/{}/trigger/runs/{}/log?from={from}&limit={limit}",
                path(dag),
                path(instance_id.as_str())
            ),
            None,
        )
        .await
    }

    /// `POST /api/v1/dags/{dag}/trigger/restart`: the command.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn restart_trigger(&self, dag: &str) -> Result<CommandView, ClientError> {
        self.call(
            Method::Post,
            format!("/api/v1/dags/{}/trigger/restart", path(dag)),
            None,
        )
        .await
    }

    /// `POST /api/v1/dags/{dag}/trigger/skip`: the command.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn skip_trigger_run(&self, dag: &str) -> Result<CommandView, ClientError> {
        self.call(
            Method::Post,
            format!("/api/v1/dags/{}/trigger/skip", path(dag)),
            None,
        )
        .await
    }

    /// `POST /api/v1/dags/{dag}/trigger/switch-on`: the command.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn switch_on_trigger(&self, dag: &str) -> Result<CommandView, ClientError> {
        self.call(
            Method::Post,
            format!("/api/v1/dags/{}/trigger/switch-on", path(dag)),
            None,
        )
        .await
    }

    /// `GET /api/v1/sensors/switched-off`: the wait steps switched off.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn switched_off_sensors(&self) -> Result<SensorList, ClientError> {
        self.call(Method::Get, "/api/v1/sensors/switched-off".to_owned(), None)
            .await
    }

    /// `POST /api/v1/dags/{dag}/sensors/{sensor}/switch-on`: the command.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn switch_on_sensor(
        &self,
        dag: &str,
        sensor: &str,
    ) -> Result<CommandView, ClientError> {
        self.call(
            Method::Post,
            format!(
                "/api/v1/dags/{}/sensors/{}/switch-on",
                path(dag),
                path(sensor)
            ),
            None,
        )
        .await
    }
}
