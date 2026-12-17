use schedr_model::RunId;
use schedr_model::WorkerId;
use std::sync::Mutex;

use pretty_assertions::assert_eq;
use serde_json::json;

use super::*;

/// Answers requests from a script and records them.
struct Scripted {
    answers: Mutex<Vec<ApiResponse>>,
    seen: Mutex<Vec<ApiRequest>>,
}

impl Scripted {
    fn new(answers: Vec<(u16, serde_json::Value)>) -> Self {
        Self {
            answers: Mutex::new(
                answers
                    .into_iter()
                    .rev()
                    .map(|(status, body)| ApiResponse { status, body })
                    .collect(),
            ),
            seen: Mutex::new(Vec::new()),
        }
    }

    fn seen(&self) -> Vec<(Method, String, Option<serde_json::Value>)> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .map(|r| (r.method, r.path.clone(), r.body.clone()))
            .collect()
    }
}

impl Transport for Scripted {
    async fn send(&self, request: ApiRequest) -> Result<ApiResponse, ClientError> {
        tokio::task::yield_now().await; // a real transport waits for the network
        self.seen.lock().unwrap().push(request);
        Ok(self.answers.lock().unwrap().pop().expect("an answer"))
    }
}

fn client(answers: Vec<(u16, serde_json::Value)>) -> Client<Scripted> {
    Client::new(
        Scripted::new(answers),
        Duration::from_millis(1),
        Duration::from_millis(50),
    )
}

fn command(status: &str) -> serde_json::Value {
    json!({
        "command_id": "0190a3e5-0000-7000-8000-000000000000", "kind": "pause_dag",
        "status": status, "reason": if status == "rejected" { json!("no DAG `x`") } else { json!(null) },
        "result": {}, "requested_by": "anna", "requested_at": "2026-10-21T08:00:00Z",
        "decided_at": null
    })
}

#[test]
fn a_token_wins_over_basic_credentials() {
    assert_eq!(
        Auth::from_cli(Some("t"), Some("anna"), Some("secret")),
        Auth::Bearer("t".to_owned())
    );
    assert_eq!(
        Auth::from_cli(None, Some("anna"), Some("secret")),
        Auth::Basic {
            user: "anna".to_owned(),
            password: Some("secret".to_owned())
        }
    );
    assert_eq!(Auth::from_cli(None, None, Some("secret")), Auth::None);
}

#[tokio::test]
async fn requests_go_to_the_api_paths_with_their_bodies() {
    let api = client(vec![
        (200, json!({"dags": []})),
        (200, json!({"runs": []})),
        (202, command("pending")),
        (202, command("pending")),
        (202, command("pending")),
        (202, command("pending")),
    ]);
    api.dags().await.unwrap();
    api.runs("my dag/x", Some("2026-10-15T03:00:00Z".parse().unwrap()))
        .await
        .unwrap();
    api.set_paused("sync", Switch::PauseAndCancelRuns)
        .await
        .unwrap();
    api.set_paused("sync", Switch::Unpause).await.unwrap();
    api.trigger("sync", None, None).await.unwrap();
    api.cancel(&RunId::new("r1")).await.unwrap();
    assert_eq!(
        api.transport().seen(),
        [
            (Method::Get, "/api/v1/dags".to_owned(), None),
            (
                Method::Get,
                "/api/v1/dags/my%20dag%2Fx/runs?for=2026-10-15T03:00:00Z".to_owned(),
                None
            ),
            (
                Method::Post,
                "/api/v1/dags/sync/pause".to_owned(),
                Some(json!({"cancel_runs": true}))
            ),
            (Method::Post, "/api/v1/dags/sync/unpause".to_owned(), None),
            (
                Method::Post,
                "/api/v1/dags/sync/runs".to_owned(),
                Some(json!({"planned_for": null}))
            ),
            (Method::Post, "/api/v1/runs/r1/cancel".to_owned(), None),
        ]
    );
}

#[tokio::test]
async fn the_run_pages_reads_go_to_their_paths() {
    let api = client(vec![
        (200, json!({"runs": []})),
        (200, json!({"runs": []})),
        (200, json!({"runs": []})),
        (200, json!({"id": "sync"})),
        (200, json!({"commands": []})),
        (200, json!({"outcome": "SUCCESS", "value": 3})),
        (
            200,
            json!({"attempt_id": "a1", "try_number": 2, "worker_id": "w1", "from": 5,
                   "next": 9, "size": 9, "running": false, "content": "done"}),
        ),
    ]);
    api.all_runs(&AllRunsQuery::default()).await.unwrap();
    api.all_runs(&AllRunsQuery {
        dag_contains: None,
        dag: Some(schedr_model::DagId::new("etl:a/b.py#c").unwrap()),
        state: Some(schedr_model::RunState::Failed),
        before: Some("2026-10-15T03:00:00.5+00:00".parse().unwrap()),
        before_run: Some("r 9".to_owned()),
        limit: Some(20),
        page: Some(3),
        ..AllRunsQuery::default()
    })
    .await
    .unwrap();
    api.all_runs(&AllRunsQuery {
        order: Some(schedr_api::views::ListOrder::Asc),
        after: Some("2026-10-15T03:00:00Z".parse().unwrap()),
        after_run: Some("r 9".to_owned()),
        ..AllRunsQuery::default()
    })
    .await
    .unwrap();
    assert_eq!(
        api.run_dag(&RunId::new("r1")).await.unwrap(),
        json!({"id": "sync"})
    );
    api.run_commands(&RunId::new("r1")).await.unwrap();
    let output = api.output(&RunId::new("r1"), "a b").await.unwrap();
    assert_eq!(
        output,
        OutputView {
            outcome: "SUCCESS".to_owned(),
            value: json!(3)
        }
    );
    let part = api
        .log_part(&RunId::new("r1"), "a b", 2, 5, 4)
        .await
        .unwrap();
    assert_eq!((part.from, part.content.as_str()), (5, "done"));
    assert_eq!(
        api.transport().seen(),
        [
            (Method::Get, "/api/v1/runs".to_owned(), None),
            (
                Method::Get,
                "/api/v1/runs?dag=etl%3Aa%2Fb.py%23c&state=failed\
                 &before=2026-10-15T03%3A00%3A00.5Z&before_run=r%209&limit=20&page=3"
                    .to_owned(),
                None
            ),
            (
                Method::Get,
                "/api/v1/runs?order=asc&after=2026-10-15T03%3A00%3A00Z&after_run=r%209".to_owned(),
                None
            ),
            (Method::Get, "/api/v1/runs/r1/dag".to_owned(), None),
            (Method::Get, "/api/v1/runs/r1/commands".to_owned(), None),
            (
                Method::Get,
                "/api/v1/runs/r1/tasks/a%20b/output".to_owned(),
                None
            ),
            (
                Method::Get,
                "/api/v1/runs/r1/tasks/a%20b/attempts/2/log?from=5&limit=4".to_owned(),
                None
            ),
        ]
    );
}

#[tokio::test]
async fn waiting_reads_the_command_back_until_it_is_decided() {
    let api = client(vec![(200, command("pending")), (200, command("applied"))]);
    let pending: CommandView = serde_json::from_value(command("pending")).unwrap();
    let decided = api.wait(pending).await.unwrap();
    assert_eq!(decided.status, "applied");
    assert_eq!(api.transport().seen().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn waiting_reads_back_first_soon_then_ever_less_often_up_to_the_poll() {
    // M5.2h5: the first read after `FIRST_POLL`, doubling to the poll interval, where every
    // read waited the whole interval (the master usually decides within 0.3 s).
    let answers = (0..6)
        .map(|_| (200, command("pending")))
        .chain([(200, command("applied"))]);
    let api = Client::new(
        Scripted::new(answers.collect()),
        POLL_INTERVAL,
        WAIT_TIMEOUT,
    );
    let pending: CommandView = serde_json::from_value(command("pending")).unwrap();
    let began = tokio::time::Instant::now();
    api.wait(pending).await.unwrap();
    // 50 + 100 + 200 + 400 + 500 + 500 + 500 ms: seven reads.
    assert_eq!(began.elapsed(), Duration::from_millis(2250));
    assert_eq!(api.transport().seen().len(), 7);
}

#[tokio::test]
async fn a_rejection_and_a_timeout_are_errors() {
    let rejected: CommandView = serde_json::from_value(command("rejected")).unwrap();
    let error = client(vec![]).wait(rejected).await.unwrap_err();
    assert_eq!(error.to_string(), "rejected: no DAG `x`");

    let pending: CommandView = serde_json::from_value(command("pending")).unwrap();
    let answers = (0..200).map(|_| (200, command("pending"))).collect();
    let error = client(answers).wait(pending).await.unwrap_err();
    assert!(matches!(error, ClientError::Timeout { .. }), "{error}");
    assert!(
        error
            .to_string()
            .starts_with("the master hasn't applied the command yet")
    );
}

#[tokio::test]
async fn server_errors_carry_the_servers_message() {
    let api = client(vec![
        (404, json!({"error": "no DAG `x`"})),
        (502, json!(null)),
    ]);
    let error = api.runs("x", None).await.unwrap_err();
    assert!(matches!(error, ClientError::Server { status: 404, .. }));
    assert_eq!(error.to_string(), "no DAG `x`");
    assert_eq!(
        api.dags().await.unwrap_err().to_string(),
        "the server answered 502"
    );
}

#[tokio::test]
async fn answers_that_dont_read_are_errors() {
    let api = client(vec![(200, json!({"dags": "many"}))]);
    assert!(matches!(
        api.dags().await.unwrap_err(),
        ClientError::Unexpected(_)
    ));
}

#[tokio::test]
async fn an_unreachable_servers_password_is_never_in_its_error() {
    // Codex's review of M4.4b: the UI's Config and Deployments pages showed a deployment's
    // URL with its password when it couldn't be reached.
    let transport = HttpTransport::new("http://review:hunter2@127.0.0.1:1/", Auth::None);
    let api = Client::new(transport, POLL_INTERVAL, WAIT_TIMEOUT);
    let error = api.dags().await.unwrap_err();
    let shown = format!("{error} {error:?}");
    assert!(!shown.contains("hunter2"), "{shown}");
    assert!(
        error
            .to_string()
            .starts_with("can't reach the schedr server at http://review:****@127.0.0.1:1: "),
        "{error}"
    );
}

#[tokio::test]
async fn an_unreachable_server_is_a_connect_error() {
    let transport = HttpTransport::new("http://127.0.0.1:1/", Auth::None);
    assert_eq!(transport.server(), "http://127.0.0.1:1");
    assert_eq!(transport.auth(), &Auth::None);
    let api = Client::new(transport, POLL_INTERVAL, WAIT_TIMEOUT);
    let error = api.dags().await.unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with("can't reach the schedr server at http://127.0.0.1:1: "),
        "{error}"
    );
}

#[tokio::test]
async fn the_router_transport_calls_the_api_in_process() {
    use axum::Json;
    use axum::routing::{get, post};
    let app = axum::Router::new()
        .route(
            "/api/v1/echo",
            post(
                |headers: axum::http::HeaderMap, Json(body): Json<serde_json::Value>| async move {
                    let version = headers[CLIENT_VERSION_HEADER].to_str().unwrap().to_owned();
                    (
                        axum::http::StatusCode::ACCEPTED,
                        Json(json!({"got": body, "version": version})),
                    )
                },
            ),
        )
        .route("/api/v1/plain", get(|| async { "not json" }));
    let transport = RouterTransport::new(app);
    let echoed = transport
        .send(ApiRequest {
            method: Method::Post,
            path: "/api/v1/echo".to_owned(),
            body: Some(json!({"a": 1})),
            key: None,
        })
        .await
        .unwrap();
    assert_eq!(
        echoed,
        ApiResponse {
            status: 202,
            body: json!({"got": {"a": 1}, "version": VERSION}),
        }
    );
    let plain = transport
        .send(ApiRequest {
            method: Method::Get,
            path: "/api/v1/plain".to_owned(),
            body: None,
            key: None,
        })
        .await
        .unwrap();
    assert_eq!((plain.status, plain.body), (200, serde_json::Value::Null));
}

#[tokio::test]
async fn events_stream_from_the_api_in_process() {
    use axum::response::sse::{Event, Sse};
    let app = axum::Router::new().route(
        "/api/v1/changes",
        axum::routing::get(|| async {
            let events = [("run", "{\"run_id\":\"r1\"}"), ("workers", "{}")].map(|(name, data)| {
                Ok::<_, std::convert::Infallible>(Event::default().event(name).data(data))
            });
            Sse::new(tokio_stream::iter(events))
        }),
    );
    let api = Client::new(RouterTransport::new(app), Duration::ZERO, Duration::ZERO);
    let mut events = api.events().await.unwrap();
    let mut seen = Vec::new();
    while let Some(event) = events.next().await {
        let event = event.unwrap();
        seen.push((event.name, event.data));
    }
    assert_eq!(
        seen,
        [
            ("run".to_owned(), "{\"run_id\":\"r1\"}".to_owned()),
            ("workers".to_owned(), "{}".to_owned())
        ]
    );
    // A transport that can't stream says so.
    let scripted = client(vec![]);
    assert!(matches!(
        scripted.events().await,
        Err(ClientError::Unexpected(_))
    ));
}

#[tokio::test]
async fn the_ui_passes_on_its_token_and_the_persons_name() {
    use axum::http::HeaderMap;
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = {
        let seen = std::sync::Arc::clone(&seen);
        move |headers: HeaderMap| {
            let seen = std::sync::Arc::clone(&seen);
            async move {
                let value = |name: &str| headers.get(name).map(|v| v.to_str().unwrap().to_owned());
                seen.lock().unwrap().push((
                    value(schedr_api::auth::UI_TOKEN_HEADER),
                    value(schedr_api::auth::USER_HEADER),
                ));
                axum::Json(json!({"dags": []}))
            }
        }
    };
    let app = axum::Router::new().route("/api/v1/dags", axum::routing::get(record));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let transport = HttpTransport::new(&format!("http://{address}"), Auth::None).with_ui_token(
        std::sync::Arc::new(schedr_api::auth::Followed::fixed(
            "0123456789abcdef".to_owned(),
        )),
    );
    let api = Client::new(transport, Duration::ZERO, Duration::ZERO);
    USER.scope("anna".to_owned(), api.dags()).await.unwrap();
    // Outside a page (the relays' streams): no one named.
    api.dags().await.unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        [
            (Some("0123456789abcdef".to_owned()), Some("anna".to_owned())),
            (Some("0123456789abcdef".to_owned()), None),
        ]
    );
}

#[tokio::test]
async fn the_api_in_process_takes_its_ui_as_proven() {
    use axum::Extension;
    use axum::http::HeaderMap;
    let app = axum::Router::new().route(
        "/api/v1/dags",
        axum::routing::get(
            |proven: Option<Extension<schedr_api::auth::ProvenUi>>, headers: HeaderMap| async move {
                let user = headers
                    .get(schedr_api::auth::USER_HEADER)
                    .map(|v| v.to_str().unwrap().to_owned());
                axum::Json(json!({"dags": [], "proven": proven.is_some(), "user": user}))
            },
        ),
    );
    let transport = RouterTransport::new(app);
    let request = || ApiRequest {
        method: Method::Get,
        path: "/api/v1/dags".to_owned(),
        body: None,
        key: None,
    };
    let answer = USER
        .scope("anna".to_owned(), transport.send(request()))
        .await
        .unwrap();
    assert_eq!(
        (answer.body["proven"].clone(), answer.body["user"].clone()),
        (json!(true), json!("anna"))
    );
}

#[tokio::test]
async fn a_redirect_is_never_followed_with_the_uis_token() {
    // B133: reqwest's default policy followed a redirect to another origin with the UI's
    // token and the person's name, which then opened the API without a password.
    use axum::http::HeaderMap;
    let reached = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = {
        let reached = std::sync::Arc::clone(&reached);
        move |headers: HeaderMap| {
            let reached = std::sync::Arc::clone(&reached);
            async move {
                let token = headers
                    .get(schedr_api::auth::UI_TOKEN_HEADER)
                    .map(|v| v.to_str().unwrap().to_owned());
                reached.lock().unwrap().push(token);
                axum::Json(json!({"dags": []}))
            }
        }
    };
    let elsewhere = axum::Router::new().route("/{*path}", axum::routing::get(record));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let other = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, elsewhere).await.unwrap() });
    let redirecting = axum::Router::new().route(
        "/{*path}",
        axum::routing::get(move || async move {
            axum::response::Redirect::temporary(&format!("http://{other}/login"))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, redirecting).await.unwrap() });
    let transport = HttpTransport::new(&format!("http://{address}"), Auth::None).with_ui_token(
        std::sync::Arc::new(schedr_api::auth::Followed::fixed(
            "0123456789abcdef".to_owned(),
        )),
    );
    let api = Client::new(transport, Duration::ZERO, Duration::ZERO);
    let error = USER.scope("anna".to_owned(), api.dags()).await.unwrap_err();
    assert!(
        reached.lock().unwrap().is_empty(),
        "{:?}",
        reached.lock().unwrap()
    );
    // Said plainly, with where it pointed.
    let message = error.to_string();
    assert!(message.contains("redirect"), "{message}");
    assert!(
        message.contains(&format!("http://{other}/login")),
        "{message}"
    );
}

#[tokio::test]
async fn a_command_carries_its_key_and_a_read_none() {
    // B140: the key is sent with the command (a POST), never with a read.
    let client = client(vec![
        (202, command("pending")),
        (200, command("pending")),
        (202, command("pending")),
    ]);
    with_command_key("k1".to_owned(), async {
        client.set_paused("sync", Switch::Pause).await.unwrap();
        client
            .command("0190a3e5-0000-7000-8000-000000000000")
            .await
            .unwrap();
    })
    .await;
    client.set_paused("sync", Switch::Unpause).await.unwrap();
    let keys: Vec<Option<String>> = client
        .transport()
        .seen
        .lock()
        .unwrap()
        .iter()
        .map(|r| r.key.clone())
        .collect();
    assert_eq!(keys, [Some("k1".to_owned()), None, None]);
}

#[tokio::test]
async fn a_command_no_connection_took_says_nothing_was_sent() {
    // B215: every try refused before a connection (nothing listening): not B140's "may have
    // arrived", which sends one looking for a command that was never stored.
    let api = Client::new(
        HttpTransport::new("http://127.0.0.1:1/", Auth::None),
        Duration::from_millis(1),
        Duration::from_millis(50),
    );
    let error = api
        .send_command(|| api.set_paused("sync", Switch::Pause))
        .await
        .unwrap_err();
    assert!(matches!(error, ClientError::Unreachable { .. }), "{error}");
    assert!(
        error.to_string().ends_with("; the command wasn't sent"),
        "{error}"
    );
}

/// Answers in turn from a list of results, errors too.
struct Failing {
    results: Mutex<Vec<Result<ApiResponse, ClientError>>>,
}

impl Transport for Failing {
    async fn send(&self, _request: ApiRequest) -> Result<ApiResponse, ClientError> {
        tokio::task::yield_now().await;
        self.results.lock().unwrap().remove(0)
    }
}

#[tokio::test]
async fn a_command_one_of_whose_tries_reached_the_server_may_have_arrived() {
    // B140: a try that reached the server (it failed, 503) may have stored the command, so a
    // later try's refused connection doesn't make it "not sent" (B215's review of the case).
    let unreachable = || ClientError::Unreachable {
        server: "http://s".to_owned(),
        reason: "refused".to_owned(),
    };
    let failing = ApiResponse {
        status: 503,
        body: json!({"error": "unavailable"}),
    };
    let api = Client::new(
        Failing {
            results: Mutex::new(vec![Ok(failing), Err(unreachable()), Err(unreachable())]),
        },
        Duration::from_millis(1),
        Duration::from_millis(50),
    );
    let error = api
        .send_command(|| api.set_paused("sync", Switch::Pause))
        .await
        .unwrap_err();
    assert!(matches!(error, ClientError::Unanswered { .. }), "{error}");
    assert!(error.to_string().contains("may have arrived"), "{error}");
}

#[tokio::test]
async fn a_stalled_stream_dropped_by_its_reader_is_closed_at_once() {
    // B138: the task reading the body noticed its reader gone only at its next chunk, so a
    // stalled stream stayed open (its task and socket) up to the stream's 24 h timeout.
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = vec![0; 4096];
        let _ = socket.read(&mut request).await.unwrap();
        socket
            .write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\n\
                  transfer-encoding: chunked\r\n\r\n5\r\nhello\r\n",
            )
            .await
            .unwrap();
        // Stalled: nothing more. The client closing shows as the end of what it sends.
        let mut rest = [0; 64];
        tokio::time::timeout(Duration::from_secs(2), socket.read(&mut rest)).await
    });
    let transport = HttpTransport::new(&format!("http://{address}"), Auth::None);
    let mut chunks = transport
        .open("/api/v1/changes".to_owned(), Streamed::Events)
        .await
        .unwrap();
    assert_eq!(chunks.next().await.unwrap().unwrap(), b"hello");
    drop(chunks);
    let closed = server.await.unwrap();
    assert!(matches!(closed, Ok(Ok(0))), "{closed:?}");
}

#[tokio::test]
async fn a_stalled_in_process_stream_dropped_by_its_reader_is_closed_at_once() {
    // B138, in process: the API's stream is dropped as soon as its reader is.
    use axum::response::sse::{Event, Sse};
    let (feed, held) = tokio::sync::mpsc::channel::<Result<Event, std::convert::Infallible>>(4);
    let receiver = std::sync::Arc::new(std::sync::Mutex::new(Some(held)));
    let app = axum::Router::new().route(
        "/api/v1/changes",
        axum::routing::get(move || {
            let receiver = receiver.lock().unwrap().take().unwrap();
            async move { Sse::new(tokio_stream::wrappers::ReceiverStream::new(receiver)) }
        }),
    );
    let transport = RouterTransport::new(app);
    let mut chunks = transport
        .open("/api/v1/changes".to_owned(), Streamed::Events)
        .await
        .unwrap();
    feed.send(Ok(Event::default().event("run").data("{}")))
        .await
        .unwrap();
    assert!(chunks.next().await.unwrap().is_ok());
    drop(chunks);
    // Stalled: nothing more is sent; the stream's end shows as its feed closed.
    tokio::time::timeout(Duration::from_secs(2), feed.closed())
        .await
        .expect("the stream dropped with its reader");
}

/// DN40: an extension's reads name its version and worker when given, escaped, and nothing
/// else when not.
#[tokio::test]
async fn an_extensions_reads_carry_their_version_and_worker() {
    let view = json!({"name": "d", "version": "1", "max_series": 1, "workers": [], "metrics": [], "panels": []});
    let metrics = json!({"range": "1h", "bucket_s": 60, "from": "2026-11-24T10:00:00Z", "to": "2026-11-24T11:00:00Z", "metrics": []});
    let api = client(vec![
        (200, view.clone()),
        (200, view),
        (200, metrics.clone()),
        (200, metrics),
    ]);
    api.extension("d x", None, None).await.unwrap();
    api.extension("d x", Some(&WorkerId::new("w 1")), Some("1.0&b"))
        .await
        .unwrap();
    api.extension_metrics("d x", "1h", None, None)
        .await
        .unwrap();
    api.extension_metrics("d x", "1h", Some(&WorkerId::new("w 1")), Some("1.0"))
        .await
        .unwrap();
    let paths: Vec<String> = api
        .transport()
        .seen()
        .into_iter()
        .map(|(_, path, _)| path)
        .collect();
    assert_eq!(
        paths,
        [
            "/api/v1/extensions/d%20x",
            "/api/v1/extensions/d%20x?worker=w%201&version=1.0%26b",
            "/api/v1/extensions/d%20x/metrics?range=1h",
            "/api/v1/extensions/d%20x/metrics?range=1h&worker=w%201&version=1.0",
        ]
    );
}

/// B298: a server that takes the connection and says nothing, before the headers or after some
/// of the stream, is left at the limit; the stream's own was 24 h.
#[rstest::rstest]
#[tokio::test]
async fn a_silent_servers_stream_is_left(#[values(false, true)] answers_first: bool) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = vec![0; 4096];
        let _ = socket.read(&mut request).await.unwrap();
        if answers_first {
            let answer = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhello\r\n";
            socket.write_all(answer).await.unwrap();
        }
        std::future::pending::<()>().await;
    });
    let mut transport = HttpTransport::new(&format!("http://{address}"), Auth::None);
    transport.timeouts.request = Duration::from_millis(300);
    transport.timeouts.stream_idle = Duration::from_millis(300);
    let error = tokio::time::timeout(Duration::from_secs(5), async {
        let mut chunks = match transport
            .open("/api/v1/changes".to_owned(), Streamed::Events)
            .await
        {
            Ok(chunks) => chunks,
            Err(error) => return error,
        };
        assert_eq!(chunks.next().await.unwrap().unwrap(), b"hello");
        chunks.next().await.unwrap().unwrap_err()
    })
    .await
    .expect("the stream was given up at its limit");
    server.abort();
    assert!(error.to_string().contains("300ms"), "{error}");
}

/// A file's stream isn't left for a pause: it has no keep-alives (agy's review of B298).
#[tokio::test]
async fn a_pause_in_a_files_stream_is_waited_out() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = vec![0; 4096];
        let _ = socket.read(&mut request).await.unwrap();
        let head = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhello\r\n";
        socket.write_all(head).await.unwrap();
        tokio::time::sleep(Duration::from_millis(600)).await;
        socket.write_all(b"5\r\nagain\r\n0\r\n\r\n").await.unwrap();
        std::future::pending::<()>().await;
    });
    let mut transport = HttpTransport::new(&format!("http://{address}"), Auth::None);
    transport.timeouts.stream_idle = Duration::from_millis(200);
    let mut chunks = transport
        .open("/log.txt".to_owned(), Streamed::File)
        .await
        .unwrap();
    assert_eq!(chunks.next().await.unwrap().unwrap(), b"hello");
    assert_eq!(chunks.next().await.unwrap().unwrap(), b"again");
}
