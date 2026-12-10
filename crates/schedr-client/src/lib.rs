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

#[cfg(test)]
mod tests;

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

/// How long connecting to the server may take.
///
/// A handshake that never completes (a black-holed address) stops here.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long one request may take, from the start of the connection until the body ends.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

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

/// Sends requests to the API.
pub trait Transport: Sync {
    /// Sends one request.
    fn send(
        &self,
        request: ApiRequest,
    ) -> impl Future<Output = Result<ApiResponse, ClientError>> + Send;

    /// Opens `GET <path>` and reads its body as it comes (server-sent events); a transport
    /// that can't stream says so.
    fn open(
        &self,
        path: String,
        body: Streamed,
    ) -> impl Future<Output = Result<Chunks, ClientError>> + Send {
        let _ = (path, body);
        std::future::ready(Err(ClientError::Unexpected(
            "this transport can't stream".to_owned(),
        )))
    }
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

/// How long a stream may stay open before the client gives up on it (and opens another).
pub const STREAM_TIMEOUT: Duration = Duration::from_hours(24);

/// What a stream ([`Transport::open`]) brings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Streamed {
    /// Server-sent events, with keep-alives.
    Events,
    /// A file, with none.
    File,
}

/// How long a stream of events may bring nothing: several of the server's keep-alives (15 s each).
pub const STREAM_IDLE: Duration = Duration::from_mins(1);

/// Credentials the CLI sends (never validated here).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Auth {
    /// None (`auth.mode = "none"`, from inside the namespace).
    None,
    /// A bearer token (`--token` / `SCHEDR_TOKEN`).
    Bearer(String),
    /// HTTP Basic (`--user` / `SCHEDR_USER`, password from `SCHEDR_PASSWORD`).
    Basic {
        /// The user name.
        user: String,
        /// The password.
        password: Option<String>,
    },
}

impl Auth {
    /// Bearer when `token` is set (it wins over a user name), else HTTP Basic, else none.
    #[must_use]
    pub fn from_cli(token: Option<&str>, user: Option<&str>, password: Option<&str>) -> Self {
        match (token, user) {
            (Some(token), _) => Self::Bearer(token.to_owned()),
            (None, Some(user)) => Self::Basic {
                user: user.to_owned(),
                password: password.map(str::to_owned),
            },
            (None, None) => Self::None,
        }
    }
}

/// An mTLS client and the material generation it was built from.
type CachedClient = std::sync::Arc<std::sync::Mutex<(u64, reqwest::Client)>>;

/// The API over HTTP.
#[derive(Debug, Clone)]
pub struct HttpTransport {
    client: reqwest::Client,
    server: String,
    auth: Auth,
    /// The token presented to prove the calls are the web UI's (`X-Schedr-Ui-Token`).
    ui_token: Option<schedr_api::auth::UiToken>,
    /// mTLS with this role's certificate (a webserver's UI port), and the client built from
    /// it, by the material's generation (rebuilt when the files change).
    tls: Option<(schedr_tls::Tls, CachedClient)>,
    /// How long connecting and a request may take.
    timeouts: Timeouts,
}

/// How long the CLI and `schedr ui` wait for a webserver, each a `SCHEDR_HIDDEN__CLIENT__*`
/// timing (decision 493).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timeouts {
    /// Connecting (`CONNECT_TIMEOUT`).
    pub connect: Duration,
    /// One request (`REQUEST_TIMEOUT`).
    pub request: Duration,
    /// The master's decision on a command (`COMMAND_WAIT`).
    pub command_wait: Duration,
    /// The next bytes of a stream (`STREAM_IDLE`).
    pub stream_idle: Duration,
}

impl Default for Timeouts {
    /// [`CONNECT_TIMEOUT`], [`REQUEST_TIMEOUT`], [`WAIT_TIMEOUT`] and [`STREAM_IDLE`].
    fn default() -> Self {
        Self {
            connect: CONNECT_TIMEOUT,
            request: REQUEST_TIMEOUT,
            command_wait: WAIT_TIMEOUT,
            stream_idle: STREAM_IDLE,
        }
    }
}

/// A plain HTTP client with `timeouts`.
fn plain_client(timeouts: Timeouts) -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(timeouts.connect)
        .timeout(timeouts.request)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("the HTTP client builds with connect and request timeouts")
}

impl HttpTransport {
    /// A transport to `server` (e.g. `http://localhost:8080`) sending `auth`.
    ///
    /// Connecting gives up after [`CONNECT_TIMEOUT`]; a request gives up after
    /// [`REQUEST_TIMEOUT`], a stream ([`Transport::open`]) after [`STREAM_TIMEOUT`], or
    /// [`STREAM_IDLE`] with nothing on it.
    ///
    /// # Panics
    ///
    /// If the HTTP client cannot be built. The builder here sets only the two timeouts, so
    /// this does not happen in practice.
    #[must_use]
    pub fn new(server: &str, auth: Auth) -> Self {
        let timeouts = Timeouts::default();
        Self {
            client: plain_client(timeouts),
            timeouts,
            server: server.trim_end_matches('/').to_owned(),
            auth,
            ui_token: None,
            tls: None,
        }
    }

    /// This transport waiting as `timeouts` say to connect and for a request (call it before
    /// [`Self::with_tls`]).
    #[must_use]
    pub fn with_timeouts(self, timeouts: Timeouts) -> Self {
        Self {
            client: plain_client(timeouts),
            timeouts,
            ..self
        }
    }

    /// This transport reaching its server over mTLS with `tls`'s certificate (`schedr ui` to
    /// a webserver's UI port, decision 36); the server's certificate must name the URL's host.
    ///
    /// # Panics
    ///
    /// As [`Self::new`].
    #[must_use]
    pub fn with_tls(self, tls: schedr_tls::Tls) -> Self {
        let client = mtls_client(&tls, self.timeouts);
        let cached = std::sync::Arc::new(std::sync::Mutex::new((tls.generation(), client)));
        Self {
            tls: Some((tls, cached)),
            ..self
        }
    }

    /// The HTTP client to use now: the plain one, or the mTLS one of the material in use.
    fn http(&self) -> reqwest::Client {
        let Some((tls, cached)) = &self.tls else {
            return self.client.clone();
        };
        let generation = tls.generation();
        let mut cached = cached
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cached.0 != generation {
            *cached = (generation, mtls_client(tls, self.timeouts));
        }
        cached.1.clone()
    }

    /// This transport presenting `token` as the web UI's (where there is no mTLS: decision 36),
    /// as it is at each request (a token file followed).
    #[must_use]
    pub fn with_ui_token(self, token: schedr_api::auth::UiToken) -> Self {
        Self {
            ui_token: Some(token),
            ..self
        }
    }

    /// The headers every request carries: the version, the credentials, the UI's token and
    /// the person it is made for.
    fn headers(&self, mut builder: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        builder = builder.header(CLIENT_VERSION_HEADER, VERSION);
        builder = match &self.auth {
            Auth::None => builder,
            Auth::Bearer(token) => builder.bearer_auth(token),
            Auth::Basic { user, password } => builder.basic_auth(user, password.as_ref()),
        };
        if let Some(token) = &self.ui_token {
            builder = builder.header(
                schedr_api::auth::UI_TOKEN_HEADER,
                token.current().0.as_str(),
            );
        }
        if let Some(user) = current_user() {
            builder = builder.header(schedr_api::auth::USER_HEADER, user);
        }
        builder
    }
}

impl HttpTransport {
    /// The server's URL, without a trailing slash.
    #[must_use]
    pub fn server(&self) -> &str {
        &self.server
    }

    /// The credentials it sends.
    #[must_use]
    pub const fn auth(&self) -> &Auth {
        &self.auth
    }
}

impl Transport for HttpTransport {
    async fn send(&self, request: ApiRequest) -> Result<ApiResponse, ClientError> {
        let url = format!("{}{}", self.server, request.path);
        let client = self.http();
        let mut builder = self.headers(match request.method {
            Method::Get => client.get(&url),
            Method::Post => client.post(&url),
        });
        if let Some(body) = &request.body {
            builder = builder.json(body);
        }
        if let Some(key) = &request.key {
            builder = builder.header("idempotency-key", key);
        }
        let response = builder.send().await.map_err(|e| {
            // Refused before a connection was made: the request never left (B215).
            if e.is_connect() {
                let ClientError::Connect { server, reason } = connect_error(&self.server, e) else {
                    unreachable!("connect_error makes a Connect")
                };
                ClientError::Unreachable { server, reason }
            } else {
                connect_error(&self.server, e)
            }
        })?;
        refuse_redirect(&self.server, &response)?;
        let status = response.status().as_u16();
        let bytes = response
            .bytes()
            .await
            .map_err(|e| connect_error(&self.server, e))?;
        Ok(ApiResponse {
            status,
            body: serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
        })
    }

    async fn open(&self, path: String, body: Streamed) -> Result<Chunks, ClientError> {
        let url = format!("{}{path}", self.server);
        let builder = self.headers(
            self.http()
                .get(&url)
                .header("accept", "text/event-stream")
                .timeout(STREAM_TIMEOUT),
        );
        let connect = |e: reqwest::Error| connect_error(&self.server, e);
        // A silent server is left at the request's limit, not the stream's (B298).
        let mut response = tokio::time::timeout(self.timeouts.request, builder.send())
            .await
            .map_err(|_| {
                connect_error(
                    &self.server,
                    format!("no answer within {:?}", self.timeouts.request),
                )
            })?
            .map_err(connect)?;
        refuse_redirect(&self.server, &response)?;
        if !response.status().is_success() {
            return Err(ClientError::Server {
                status: response.status().as_u16(),
                message: format!("the server answered {}", response.status()),
            });
        }
        let (sender, chunks) = Chunks::channel();
        let server = self.server.clone();
        // A file has no keep-alives: the server may read long before it sends more.
        let idle = match body {
            Streamed::Events => self.timeouts.stream_idle,
            Streamed::File => STREAM_TIMEOUT,
        };
        tokio::spawn(async move {
            loop {
                // A reader gone is noticed at once, not at the next chunk: a stalled stream
                // would otherwise stay open (its socket too) until its timeout (B138).
                let next = tokio::select! {
                    () = sender.closed() => return,
                    next = tokio::time::timeout(idle, response.chunk()) => next,
                };
                let Ok(next) = next else {
                    let silent =
                        connect_error(&server, format!("the stream was silent for {idle:?}"));
                    let _ = sender.send(Err(silent)).await;
                    return;
                };
                let chunk = match next {
                    Ok(Some(chunk)) => Ok(chunk.to_vec()),
                    Ok(None) => return,
                    Err(e) => Err(connect_error(&server, e)),
                };
                let failed = chunk.is_err();
                // The reader went away, or the stream failed: done either way.
                if sender.send(chunk).await.is_err() || failed {
                    return;
                }
            }
        });
        Ok(chunks)
    }
}

/// The server couldn't be reached: with its URL and the reason shown masked, so a password
/// in the URL (`[ui] deployments`, `--server`) or in what the HTTP library says never shows
/// (Codex's review of M4.4b).
fn connect_error(server: &str, reason: impl std::fmt::Display) -> ClientError {
    ClientError::Connect {
        server: schedr_config::masked::mask_text(server),
        reason: schedr_config::masked::mask_text(&reason.to_string()),
    }
}

/// A redirect is an error: it is never followed (B133), since the request carries
/// credentials (the UI's token, a password, the person's name) that would go wherever it
/// points. The message names that address, to be configured instead.
fn refuse_redirect(server: &str, response: &reqwest::Response) -> Result<(), ClientError> {
    if !response.status().is_redirection() {
        return Ok(());
    }
    let to = response
        .headers()
        .get(reqwest::header::LOCATION)
        .and_then(|l| l.to_str().ok())
        .unwrap_or("an address it didn't give");
    Err(connect_error(
        server,
        format!(
            "it answered {} redirecting to {to}; schedr follows no redirect (the request's \
             credentials would go there too): configure the address it should reach",
            response.status()
        ),
    ))
}

/// An HTTP client presenting `tls`'s certificate (its `api_client` configuration).
fn mtls_client(tls: &schedr_tls::Tls, timeouts: Timeouts) -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(timeouts.connect)
        .timeout(timeouts.request)
        .redirect(reqwest::redirect::Policy::none())
        .tls_backend_preconfigured((*tls.api_client()).clone())
        .build()
        .expect("the HTTP client builds with its timeouts and TLS configuration")
}

/// The API in the same process: requests go straight to its router, with no network (the
/// web UI of `schedr standalone`, and tests).
#[derive(Debug, Clone)]
pub struct RouterTransport {
    app: axum::Router,
}

impl RouterTransport {
    /// A transport to the API served by `app` (the webserver's router).
    #[must_use]
    pub const fn new(app: axum::Router) -> Self {
        Self { app }
    }
}

impl Transport for RouterTransport {
    async fn send(&self, request: ApiRequest) -> Result<ApiResponse, ClientError> {
        use http_body_util::BodyExt as _;
        use tower::ServiceExt as _;
        let in_process = |reason: String| ClientError::Connect {
            server: "the API in this process".to_owned(),
            reason,
        };
        let method = match request.method {
            Method::Get => axum::http::Method::GET,
            Method::Post => axum::http::Method::POST,
        };
        let body = request.body.map_or_else(axum::body::Body::empty, |b| {
            axum::body::Body::from(b.to_string())
        });
        let mut builder = axum::http::Request::builder()
            .method(method)
            .uri(&request.path)
            .header("content-type", "application/json");
        if let Some(key) = &request.key {
            builder = builder.header("idempotency-key", key);
        }
        let http = in_process_request(builder)
            .body(body)
            .map_err(|e| in_process(e.to_string()))?;
        let response = self
            .app
            .clone()
            .oneshot(http)
            .await
            .map_err(|e| in_process(e.to_string()))?;
        let status = response.status().as_u16();
        let bytes = response
            .into_body()
            .collect()
            .await
            .map_err(|e| in_process(e.to_string()))?
            .to_bytes();
        Ok(ApiResponse {
            status,
            body: serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
        })
    }

    async fn open(&self, path: String, _body: Streamed) -> Result<Chunks, ClientError> {
        use http_body_util::BodyExt as _;
        use tower::ServiceExt as _;
        let in_process = |reason: String| ClientError::Connect {
            server: "the API in this process".to_owned(),
            reason,
        };
        let http = in_process_request(
            axum::http::Request::builder()
                .uri(&path)
                .header("accept", "text/event-stream"),
        )
        .body(axum::body::Body::empty())
        .map_err(|e| in_process(e.to_string()))?;
        let response = self
            .app
            .clone()
            .oneshot(http)
            .await
            .map_err(|e| in_process(e.to_string()))?;
        if !response.status().is_success() {
            return Err(ClientError::Server {
                status: response.status().as_u16(),
                message: format!("the server answered {}", response.status()),
            });
        }
        let mut body = response.into_body();
        let (sender, chunks) = Chunks::channel();
        tokio::spawn(async move {
            loop {
                // As over HTTP: a reader gone is noticed at once (B138).
                let frame = tokio::select! {
                    () = sender.closed() => return,
                    frame = body.frame() => frame,
                };
                let Some(frame) = frame else { return };
                let chunk = match frame {
                    Ok(frame) => match frame.into_data() {
                        Ok(data) => Ok(data.to_vec()),
                        Err(_) => continue,
                    },
                    Err(e) => Err(in_process(e.to_string())),
                };
                let failed = chunk.is_err();
                if sender.send(chunk).await.is_err() || failed {
                    return;
                }
            }
        });
        Ok(chunks)
    }
}

/// A request to the API in this process: the version, the person it is made for, and marked
/// as the UI's, proven by coming from inside the process (an extension: nothing from the
/// network can set it; see `schedr_api::auth`).
fn in_process_request(builder: axum::http::request::Builder) -> axum::http::request::Builder {
    let mut builder = builder
        .header(CLIENT_VERSION_HEADER, VERSION)
        .extension(schedr_api::auth::ProvenUi);
    if let Some(user) = current_user() {
        builder = builder.header(schedr_api::auth::USER_HEADER, user);
    }
    builder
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
        worker: Option<&str>,
        version: Option<&str>,
    ) -> Result<schedr_api::extensions::ExtensionView, ClientError> {
        let query = extension_query("", &[("worker", worker), ("version", version)]);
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
        worker: Option<&str>,
        version: Option<&str>,
    ) -> Result<schedr_api::extensions::ExtensionMetrics, ClientError> {
        let first = format!("range={}", path_segment(range));
        let query = extension_query(&first, &[("worker", worker), ("version", version)]);
        self.call(
            Method::Get,
            format!("/api/v1/extensions/{}/metrics{query}", path_segment(name)),
            None,
        )
        .await
    }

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

    /// `GET /api/v1/runs/{run}/timeline?limit=`: what the master did about the run and why,
    /// newest first (M5.3k).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn run_timeline(
        &self,
        run_id: &str,
        limit: u32,
    ) -> Result<TimelineList, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/runs/{}/timeline?limit={limit}", path(run_id)),
            None,
        )
        .await
    }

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
        instance_id: &str,
        from: u64,
        limit: u64,
    ) -> Result<TriggerLogChunk, ClientError> {
        self.call(
            Method::Get,
            format!(
                "/api/v1/dags/{}/trigger/runs/{}/log?from={from}&limit={limit}",
                path(dag),
                path(instance_id)
            ),
            None,
        )
        .await
    }

    /// `POST /api/v1/events`: posts an event (decision 354), sent under the current command key
    /// when [`with_command_key`] set one (so [`Client::submit`] can send it again safely).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn post_event(
        &self,
        event: &PostEventRequest,
    ) -> Result<NamedEventView, ClientError> {
        self.call(
            Method::Post,
            "/api/v1/events".to_owned(),
            Some(to_body(event)?),
        )
        .await
    }

    /// `POST /api/v1/messages`: sends a message to other deployments (decision 543), under the
    /// current command key as [`Self::post_event`] is.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn send_message(
        &self,
        message: &PostEventRequest,
    ) -> Result<schedr_api::views::SentMessageView, ClientError> {
        self.call(
            Method::Post,
            "/api/v1/messages".to_owned(),
            Some(to_body(message)?),
        )
        .await
    }

    /// `POST /api/v1/parcels`: queues a Parcel to send (decision 549); sent again with the same
    /// command key (see [`Self::submit`]), it is the Parcel queued the first time.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn send_parcel(
        &self,
        parcel: &schedr_api::parcels::SendParcelRequest,
    ) -> Result<schedr_api::parcels::SentParcelView, ClientError> {
        self.call(
            Method::Post,
            "/api/v1/parcels".to_owned(),
            Some(to_body(parcel)?),
        )
        .await
    }

    /// `GET /api/v1/parcels/{id}`: a Parcel this deployment sent, its state and receipts.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails (none sent with that ID: not found) or the answer
    /// doesn't read.
    pub async fn parcel(
        &self,
        id: &str,
    ) -> Result<schedr_api::parcels::SentParcelView, ClientError> {
        self.call(Method::Get, format!("/api/v1/parcels/{}", path(id)), None)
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
        run_id: &str,
    ) -> Result<Vec<schedr_api::parcels::SentParcelView>, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/runs/{}/parcels", path(run_id)),
            None,
        )
        .await
    }

    /// `GET /api/v1/depots`: this deployment's depots, their readers and copies.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn depots(&self) -> Result<Vec<schedr_api::parcels::DepotView>, ClientError> {
        self.call(Method::Get, "/api/v1/depots".to_owned(), None)
            .await
    }

    /// `GET /api/v1/events`: the newest events posted, of `name` if given, at most `limit`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn named_events(
        &self,
        name: Option<&str>,
        limit: u32,
    ) -> Result<NamedEventList, ClientError> {
        let name = name.map_or_else(String::new, |name| format!("&name={}", path(name)));
        self.call(
            Method::Get,
            format!("/api/v1/events?limit={limit}{name}"),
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

    /// `GET /api/v1/runs/{run}/resources`: a run's resources.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn run_resources(&self, run: &str) -> Result<ResourceList, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/runs/{}/resources", path(run)),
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

    /// `GET /api/v1/import-errors`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn import_errors(&self) -> Result<ImportErrorList, ClientError> {
        self.call(Method::Get, "/api/v1/import-errors".to_owned(), None)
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
            params.push(format!("before_run={}", path(run_id)));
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
            params.push(format!("after_run={}", path(run_id)));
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
    pub async fn run_dag(&self, run_id: &str) -> Result<serde_json::Value, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/runs/{}/dag", path(run_id)),
            None,
        )
        .await
    }

    /// `GET /api/v1/runs/{run}/commands`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn run_commands(&self, run_id: &str) -> Result<CommandList, ClientError> {
        self.call(
            Method::Get,
            format!("/api/v1/runs/{}/commands", path(run_id)),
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
    pub async fn output(&self, run_id: &str, task_id: &str) -> Result<OutputView, ClientError> {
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
        run_id: &str,
        task_id: &str,
        map_index: Option<u32>,
    ) -> Result<OutputView, ClientError> {
        self.call(
            Method::Get,
            format!(
                "/api/v1/runs/{}/tasks/{}/output{}",
                path(run_id),
                path(task_id),
                instance(map_index, '?')
            ),
            None,
        )
        .await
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
    pub async fn run(&self, run_id: &str) -> Result<RunDetail, ClientError> {
        self.call(Method::Get, format!("/api/v1/runs/{}", path(run_id)), None)
            .await
    }

    /// `GET /api/v1/runs/{run}/tasks/{task}/attempts`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn attempts(&self, run_id: &str, task_id: &str) -> Result<AttemptList, ClientError> {
        self.instance_attempts(run_id, task_id, None).await
    }

    /// As [`Self::attempts`], of one instance of a mapped task (decision 82).
    ///
    /// # Errors
    ///
    /// As [`Self::attempts`].
    pub async fn instance_attempts(
        &self,
        run_id: &str,
        task_id: &str,
        map_index: Option<u32>,
    ) -> Result<AttemptList, ClientError> {
        self.call(
            Method::Get,
            format!(
                "/api/v1/runs/{}/tasks/{}/attempts{}",
                path(run_id),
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
        run_id: &str,
        task_id: &str,
        try_number: u32,
        from: u64,
    ) -> Result<LogChunk, ClientError> {
        self.call(
            Method::Get,
            format!(
                "/api/v1/runs/{}/tasks/{}/attempts/{try_number}/log?from={from}",
                path(run_id),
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
        run_id: &str,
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
        run_id: &str,
        (task_id, map_index): (&str, Option<u32>),
        try_number: u32,
        from: u64,
        limit: u64,
    ) -> Result<LogChunk, ClientError> {
        self.call(
            Method::Get,
            format!(
                "/api/v1/runs/{}/tasks/{}/attempts/{try_number}/log?from={from}&limit={limit}{}",
                path(run_id),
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
        run_id: &str,
        (task_id, map_index): (&str, Option<u32>),
        try_number: u32,
    ) -> Result<Chunks, ClientError> {
        self.transport
            .open(
                format!(
                    "/api/v1/runs/{}/tasks/{}/attempts/{try_number}/log.txt{}",
                    path(run_id),
                    path(task_id),
                    instance(map_index, '?')
                ),
                Streamed::File,
            )
            .await
    }

    /// `POST /api/v1/dags/{dag}/pause` or `.../unpause`: the command.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn set_paused(
        &self,
        dag: &str,
        paused: bool,
        cancel_runs: bool,
    ) -> Result<CommandView, ClientError> {
        let (action, body) = if paused {
            let request = PauseRequest { cancel_runs };
            ("pause", Some(to_body(&request)?))
        } else {
            ("unpause", None)
        };
        self.call(
            Method::Post,
            format!("/api/v1/dags/{}/{action}", path(dag)),
            body,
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

    /// `POST /api/v1/runs/{run}/cancel`: the command.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn cancel(&self, run_id: &str) -> Result<CommandView, ClientError> {
        self.call(
            Method::Post,
            format!("/api/v1/runs/{}/cancel", path(run_id)),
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
        run_id: &str,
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
                path(run_id),
                path(task_id),
                instance(map_index, '?')
            ),
            None,
        )
        .await
    }

    /// `POST /api/v1/workers/{worker}/{action}` (`drain` or `resume`): the command.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn worker_action(
        &self,
        worker_id: &str,
        action: WorkerAction,
    ) -> Result<CommandView, ClientError> {
        let action = match action {
            WorkerAction::Drain => "drain",
            WorkerAction::Resume => "resume",
        };
        self.call(
            Method::Post,
            format!("/api/v1/workers/{}/{action}", path(worker_id)),
            None,
        )
        .await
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

/// What `schedr workers drain` / `resume` asks of a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerAction {
    /// Drain it for maintenance.
    Drain,
    /// Let it take tasks again.
    Resume,
}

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
fn instance(map_index: Option<u32>, separator: char) -> String {
    map_index.map_or_else(String::new, |i| format!("{separator}map_index={i}"))
}

/// A query string of `first` (empty for none) and the `optional` parameters given, escaped.
fn extension_query(first: &str, optional: &[(&str, Option<&str>)]) -> String {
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
