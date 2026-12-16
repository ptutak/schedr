//! How requests reach the API: over HTTP (TLS, mTLS, a UI token) or in process, and the auth they carry.

use super::{
    ApiRequest, ApiResponse, CLIENT_VERSION_HEADER, Chunks, ClientError, Duration, Method,
    Streamed, VERSION, WAIT_TIMEOUT, current_user,
};

/// How long connecting to the server may take.
///
/// A handshake that never completes (a black-holed address) stops here.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long one request may take, from the start of the connection until the body ends.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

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

/// How long a stream may stay open before the client gives up on it (and opens another).
pub const STREAM_TIMEOUT: Duration = Duration::from_hours(24);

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
pub(super) type CachedClient = std::sync::Arc<std::sync::Mutex<(u64, reqwest::Client)>>;

/// The API over HTTP.
#[derive(Debug, Clone)]
pub struct HttpTransport {
    pub(super) client: reqwest::Client,
    pub(super) server: String,
    pub(super) auth: Auth,
    /// The token presented to prove the calls are the web UI's (`X-Schedr-Ui-Token`).
    pub(super) ui_token: Option<schedr_api::auth::UiToken>,
    /// mTLS with this role's certificate (a webserver's UI port), and the client built from
    /// it, by the material's generation (rebuilt when the files change).
    pub(super) tls: Option<(schedr_tls::Tls, CachedClient)>,
    /// How long connecting and a request may take.
    pub(super) timeouts: Timeouts,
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
pub(super) fn plain_client(timeouts: Timeouts) -> reqwest::Client {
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
    pub(super) fn http(&self) -> reqwest::Client {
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
    pub(super) fn headers(&self, mut builder: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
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
pub(super) fn connect_error(server: &str, reason: impl std::fmt::Display) -> ClientError {
    ClientError::Connect {
        server: schedr_config::masked::mask_text(server),
        reason: schedr_config::masked::mask_text(&reason.to_string()),
    }
}

/// A redirect is an error: it is never followed (B133), since the request carries
/// credentials (the UI's token, a password, the person's name) that would go wherever it
/// points. The message names that address, to be configured instead.
pub(super) fn refuse_redirect(
    server: &str,
    response: &reqwest::Response,
) -> Result<(), ClientError> {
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
pub(super) fn mtls_client(tls: &schedr_tls::Tls, timeouts: Timeouts) -> reqwest::Client {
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
    pub(super) app: axum::Router,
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
pub(super) fn in_process_request(
    builder: axum::http::request::Builder,
) -> axum::http::request::Builder {
    let mut builder = builder
        .header(CLIENT_VERSION_HEADER, VERSION)
        .extension(schedr_api::auth::ProvenUi);
    if let Some(user) = current_user() {
        builder = builder.header(schedr_api::auth::USER_HEADER, user);
    }
    builder
}
