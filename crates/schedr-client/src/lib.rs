//! A client of the webserver's REST API (`/api/v1`), for the user CLI and the web UI.
//!
//! Requests go through a [`Transport`]: HTTP in the real CLI ([`HttpTransport`]), something in
//! process in tests. Every request carries `Schedr-Client-Version`. Actions return a command;
//! [`Client::wait`] reads it back until the master has decided it (see archive/PROJECT.md, Web UI
//! and CLI: the CLI waits for the decision).

use std::fmt::Write as _;
use std::time::Duration;

use jiff::Timestamp;
use schedr_api::views::{
    AllRunsQuery, AttemptList, AttemptMemoryList, BackfillList, BackfillRequest, BackfillView,
    CheckConnectionsRequest, CommandList, CommandView, ConnectionList, DagList, DagMemoryList,
    DagView, DeploymentView, EventList, ImportErrorList, LogChunk, MemoryTotals, NamedEventList,
    NamedEventView, OutputView, PauseRequest, PostEventRequest, ResourceList, RunDetail, RunList,
    SampleSeriesList, SensorList, TaskFlowList, TestConnectionRequest, TimelineList, TriggerList,
    TriggerLogChunk, TriggerRequest, TriggerRunList, TriggerView, WorkerList,
};
use schedr_model::commands::ConnectionsResult;
use serde::de::DeserializeOwned;

/// This client's version (the workspace's), sent in [`CLIENT_VERSION_HEADER`].
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub mod stream;
/// Times as people type them: in `schedr-model`, which the small `schedr-ctx` uses too (M5.3c).
pub use schedr_model::times;

pub use stream::{Chunks, EventReader, ServerEvent};

mod dags;
mod deployment;
mod messages;
mod runs;
#[cfg(test)]
mod tests;
mod transport;
mod triggers;
pub use dags::Switch;
pub use deployment::WorkerAction;
pub use runs::TaskAction;
pub use transport::{
    Auth, CONNECT_TIMEOUT, HttpTransport, REQUEST_TIMEOUT, RouterTransport, STREAM_IDLE,
    STREAM_TIMEOUT, Timeouts, Transport,
};

/// The header carrying this client's version.
pub const CLIENT_VERSION_HEADER: &str = "schedr-client-version";

/// How often [`Client::wait`] reads a command back.
pub const POLL_INTERVAL: Duration = Duration::from_millis(500);

/// The first wait for a command's decision, doubled up to the poll interval: the master
/// usually decides within a round, about 0.3 s, so a fixed 500 ms made most commands wait for
/// nothing (scenario 24, M5.2h2).
pub const FIRST_POLL: Duration = Duration::from_millis(50);

/// How long [`Client::wait`] waits for the master's decision.
pub const WAIT_TIMEOUT: Duration = Duration::from_secs(30);

/// An HTTP method the client uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    /// `GET`.
    Get,
    /// `POST`.
    Post,
}

/// A request to the API.
#[derive(Debug, Clone, PartialEq)]
pub struct ApiRequest {
    /// The method.
    pub method: Method,
    /// The path and query, e.g. `/api/v1/dags/sync/runs?for=...`.
    pub path: String,
    /// The JSON body, if any.
    pub body: Option<serde_json::Value>,
    /// A command's `Idempotency-Key` (see [`COMMAND_KEY`]).
    pub key: Option<String>,
}

/// The API's answer.
#[derive(Debug, Clone, PartialEq)]
pub struct ApiResponse {
    /// The HTTP status.
    pub status: u16,
    /// The JSON body (`null` when empty or not JSON).
    pub body: serde_json::Value,
}

/// Why a request failed.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// The server can't be reached.
    #[error("can't reach the schedr server at {server}: {reason}")]
    Connect {
        /// The server's URL.
        server: String,
        /// Why.
        reason: String,
    },
    /// No connection could be made: nothing was sent (B215).
    #[error("can't reach the schedr server at {server}: {reason}")]
    Unreachable {
        /// The server's URL.
        server: String,
        /// Why.
        reason: String,
    },
    /// The server answered with an error.
    #[error("{message}")]
    Server {
        /// The HTTP status.
        status: u16,
        /// The server's message.
        message: String,
    },
    /// The answer isn't what the API describes.
    #[error("unexpected answer from the server: {0}")]
    Unexpected(String),
    /// The master rejected the command.
    #[error("rejected: {0}")]
    Rejected(String),
    /// A command was sent [`COMMAND_TRIES`] times and no answer came (or the server failed):
    /// it may have been stored, so it is not "not sent" (B140).
    #[error(
        "no answer from the schedr server ({reason}): the command may have arrived. Look \
         before sending it again (`schedr runs list`, `schedr dags list`, `schedr workers \
         list`): sent again, it is a new command"
    )]
    Unanswered {
        /// The last try's error.
        reason: String,
    },
    /// The master didn't decide in time.
    #[error(
        "the master hasn't applied the command yet (command {command_id}); is the master \
         running? `schedr` will apply it when it is"
    )]
    Timeout {
        /// The command.
        command_id: String,
    },
}

tokio::task_local! {
    /// The person a request is made for (the web UI sets it for each page it serves): sent
    /// as `X-Schedr-User`, which a webserver takes only from a caller proven to be the UI
    /// (see `schedr_api::auth`).
    pub static USER: String;
}

/// `work` made for the same person as the current request: [`USER`] doesn't follow a spawned
/// task by itself, so a page asking several deployments at once carries it over.
pub fn for_same_user<F: Future>(work: F) -> impl Future<Output = F::Output> {
    let user = current_user();
    async move {
        match user {
            Some(user) => USER.scope(user, work).await,
            None => work.await,
        }
    }
}

tokio::task_local! {
    /// The key of the command sent in this scope (B140): sent as `Idempotency-Key` with each
    /// `POST`, so a command sent again with it after its answer was lost (the webserver may
    /// have stored it) is the one stored then, not a second.
    pub static COMMAND_KEY: String;
}

/// `send` made with `key` as its command's `Idempotency-Key` ([`COMMAND_KEY`]).
pub async fn with_command_key<F: Future>(key: String, send: F) -> F::Output {
    COMMAND_KEY.scope(key, send).await
}

/// How many times [`Client::submit`] sends a command whose answer doesn't come.
pub const COMMAND_TRIES: u32 = 3;

/// A new command key: unique, for one command (see [`Client::submit`]).
#[must_use]
pub fn new_command_key() -> String {
    uuid::Uuid::now_v7().to_string()
}

/// The person the current request is made for, if [`USER`] is set.
#[must_use]
pub fn current_user() -> Option<String> {
    USER.try_with(Clone::clone).ok()
}

/// What a stream ([`Transport::open`]) brings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Streamed {
    /// Server-sent events, with keep-alives.
    Events,
    /// A file, with none.
    File,
}

/// Typed calls to the API.
#[derive(Debug, Clone)]
pub struct Client<T> {
    transport: T,
    poll: Duration,
    timeout: Duration,
}

impl<T: Transport> Client<T> {
    /// A client over `transport`, waiting for decisions every `poll` for at most `timeout`.
    pub const fn new(transport: T, poll: Duration, timeout: Duration) -> Self {
        Self {
            transport,
            poll,
            timeout,
        }
    }

    /// The transport.
    pub const fn transport(&self) -> &T {
        &self.transport
    }

    /// How often it reads again while waiting (a decision, a growing log).
    pub const fn poll(&self) -> Duration {
        self.poll
    }

    /// `GET /api/v1/changes`: what changed, as it happens (`run`, `dag`, `workers` and
    /// `refresh` events).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the stream can't be opened.
    pub async fn events(&self) -> Result<EventReader, ClientError> {
        let chunks = self
            .transport
            .open("/api/v1/changes".to_owned(), Streamed::Events)
            .await?;
        Ok(EventReader::new(chunks))
    }

    /// [`Self::submit`] under a new key: one command, stored once however often it is sent
    /// (boxed: its future stays small in the caller's). For one-shot callers (the CLI), whose
    /// key is gone once they return.
    ///
    /// # Errors
    ///
    /// As [`Self::submit`], but [`ClientError::Unanswered`] when no answer came: the command
    /// may have arrived.
    pub async fn send_command<F>(&self, request: impl Fn() -> F) -> Result<CommandView, ClientError>
    where
        F: Future<Output = Result<CommandView, ClientError>>,
    {
        match Box::pin(self.submit(new_command_key(), request)).await {
            Err(
                error @ (ClientError::Connect { .. } | ClientError::Server { status: 500.., .. }),
            ) => Err(ClientError::Unanswered {
                reason: error.to_string(),
            }),
            // No try made a connection: said so, the command can be sent again (B215).
            Err(ClientError::Unreachable { server, reason }) => Err(ClientError::Unreachable {
                server,
                reason: format!("{reason}; the command wasn't sent"),
            }),
            other => other,
        }
    }

    /// Sends a command with `request`, stored once (B140): under `key` (the client's
    /// `Idempotency-Key`; [`new_command_key`] for a new one), and sent again with the same key,
    /// at most [`COMMAND_TRIES`] times in all, while no answer comes or the server fails (it may
    /// have stored it): the webserver gives the command stored the first time.
    ///
    /// # Errors
    ///
    /// The last try's [`ClientError`], or the first that isn't worth another try (the server
    /// refused the command).
    pub async fn submit<R, F>(&self, key: String, request: impl Fn() -> F) -> Result<R, ClientError>
    where
        F: Future<Output = Result<R, ClientError>>,
    {
        let mut delay = self.poll;
        let mut tries = 1;
        // Whether a try may have reached the server: then the last one's `Unreachable` doesn't
        // mean the command was never sent.
        let mut reached = false;
        loop {
            let sent = with_command_key(key.clone(), request()).await;
            let again = match &sent {
                Err(ClientError::Unreachable { .. }) => true,
                Err(ClientError::Connect { .. }) => {
                    reached = true;
                    true
                }
                Err(ClientError::Server { status, .. }) => {
                    reached = true;
                    *status >= 500
                }
                _ => false,
            };
            if !again || tries >= COMMAND_TRIES {
                return match sent {
                    Err(ClientError::Unreachable { server, reason }) if reached => {
                        Err(ClientError::Connect { server, reason })
                    }
                    other => other,
                };
            }
            tokio::time::sleep(delay).await;
            delay = delay.saturating_mul(2);
            tries += 1;
        }
    }

    /// Reads `command` back until the master decides it.
    ///
    /// # Errors
    ///
    /// [`ClientError::Rejected`] with the master's reason, [`ClientError::Timeout`] if it
    /// stays pending, or a request failure.
    pub async fn wait(&self, command: CommandView) -> Result<CommandView, ClientError> {
        let deadline = tokio::time::Instant::now() + self.timeout;
        let mut current = command;
        let mut delay = FIRST_POLL.min(self.poll);
        loop {
            match current.status.as_str() {
                "applied" => return Ok(current),
                "rejected" => {
                    return Err(ClientError::Rejected(current.reason.unwrap_or_default()));
                }
                _ => {}
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(ClientError::Timeout {
                    command_id: current.command_id,
                });
            }
            tokio::time::sleep(delay).await;
            delay = delay.saturating_mul(2).min(self.poll);
            current = self
                .call(
                    Method::Get,
                    format!("/api/v1/commands/{}", path(&current.command_id)),
                    None,
                )
                .await?;
        }
    }

    async fn call<R: DeserializeOwned>(
        &self,
        method: Method,
        path: String,
        body: Option<serde_json::Value>,
    ) -> Result<R, ClientError> {
        let key = match method {
            Method::Post => COMMAND_KEY.try_with(Clone::clone).ok(),
            Method::Get => None,
        };
        let response = self
            .transport
            .send(ApiRequest {
                method,
                path,
                body,
                key,
            })
            .await?;
        if !(200..300).contains(&response.status) {
            // Masked: an error may quote an address with its password (as `connect_error`).
            let message = response.body["error"].as_str().map_or_else(
                || format!("the server answered {}", response.status),
                schedr_config::masked::mask_text,
            );
            return Err(ClientError::Server {
                status: response.status,
                message,
            });
        }
        serde_json::from_value(response.body).map_err(|e| ClientError::Unexpected(e.to_string()))
    }
}

fn to_body(value: &impl serde::Serialize) -> Result<serde_json::Value, ClientError> {
    serde_json::to_value(value).map_err(|e| ClientError::Unexpected(e.to_string()))
}

/// `segment` as one URL path segment: everything but letters, digits and `-._~`
/// percent-encoded (a DAG ID may hold `/`, `:` and `#`).
#[must_use]
pub fn path_segment(segment: &str) -> String {
    path(segment)
}

fn path(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}
