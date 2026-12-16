//! Tests of the webserver role: the API and the mailbox port.

use pretty_assertions::assert_eq;

use super::*;

#[tokio::test]
async fn an_open_event_stream_doesnt_keep_the_api_from_stopping() {
    let listener = listen(loopback()).await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = watch::channel(0);
    let served = tokio::spawn(async move {
        let health = Health::new(Duration::from_secs(120));
        serve_api(
            memory_db().await,
            (
                schedr_api::auth::Auth::default(),
                ApiTimings::of(&Config::default()),
                webserver_node(serde_json::json!({})),
            ),
            (listener, None, None),
            None,
            Some(LocalUi {
                docs_dir: None,
                timings: schedr_ui::live::UiTimings::default(),
            }),
            Observed {
                metrics: ApiMetrics::default(),
                health: &health,
                ready: health.starting("webserver"),
            },
            stopped,
        )
        .await
    });
    // A page's stream, open (as a browser tab keeps it).
    let stream = reqwest::get(format!("{base}/api/v1/changes"))
        .await
        .unwrap();
    assert_eq!(stream.status(), reqwest::StatusCode::OK);
    let _ = stop.send(1);
    tokio::time::timeout(REQUESTS_GRACE + Duration::from_secs(5), served)
        .await
        .expect("stopped although a stream was open")
        .unwrap()
        .unwrap();
    drop(stream);
}

/// Decision note 58: the mailbox port serves the outbox and inbox to `schedr-postman` alone,
/// proven by its token where there is no mTLS (standalone, a mesh without
/// `mailbox_port_in_mesh`), or by the mesh's policy; the API's port has no mailbox.
#[tokio::test]
async fn the_mailbox_port_takes_the_postmans_token_or_the_mesh_and_nothing_else() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("postman-token");
    std::fs::write(&path, "a-postman-token-long-enough\n").unwrap();
    let token = schedr_api::auth::read_postman_token(&path, Duration::from_secs(5)).unwrap();
    let serve = async |proof: MailboxProof| {
        let listener = listen(loopback()).await.unwrap();
        let mailbox = listen(loopback()).await.unwrap();
        let api = format!("http://{}", listener.local_addr().unwrap());
        let mailbox_url = format!("http://{}", mailbox.local_addr().unwrap());
        let (stop, stopped) = watch::channel(0);
        let served = tokio::spawn(async move {
            let health = Health::new(Duration::from_secs(120));
            serve_api(
                memory_db().await,
                (
                    schedr_api::auth::Auth::default(),
                    ApiTimings::of(&Config::default()),
                    webserver_node(serde_json::json!({})),
                ),
                (
                    listener,
                    None,
                    Some(Mailbox {
                        listener: mailbox,
                        proof,
                    }),
                ),
                None,
                None,
                Observed {
                    metrics: ApiMetrics::default(),
                    health: &health,
                    ready: health.starting("webserver"),
                },
                stopped,
            )
            .await
        });
        (api, mailbox_url, stop, served)
    };
    let http = reqwest::Client::new();
    let status = async |url: String, token: Option<&str>| {
        let mut request = http.get(url);
        if let Some(token) = token {
            request = request.header("x-schedr-postman-token", token);
        }
        request.send().await.unwrap().status().as_u16()
    };
    let (api, mailbox, stop, served) = serve(MailboxProof::Token(token)).await;
    assert_eq!(
        status(
            format!("{mailbox}/outbox?postman=p1&copy=00000000-0000-4000-8000-00000000000a&version=1.4.0"),
            Some("a-postman-token-long-enough")
        )
        .await,
        200
    );
    assert_eq!(status(format!("{mailbox}/outbox?postman=p1&copy=00000000-0000-4000-8000-00000000000a&version=1.4.0"), None).await, 403);
    assert_eq!(
        status(
            format!("{mailbox}/outbox?postman=p1&copy=00000000-0000-4000-8000-00000000000a&version=1.4.0"),
            Some("another-token-of-a-length")
        )
        .await,
        403
    );
    // The mailbox's routes aren't the API port's, even with the token.
    assert_eq!(
        status(format!("{api}/outbox"), Some("a-postman-token-long-enough")).await,
        404
    );
    let _ = stop.send(1);
    served.await.unwrap().unwrap();
    // In a mesh with `mailbox_port_in_mesh`: plain HTTP, every request the postman's.
    let (_, mailbox, stop, served) = serve(MailboxProof::Mesh).await;
    assert_eq!(status(format!("{mailbox}/outbox?postman=p1&copy=00000000-0000-4000-8000-00000000000a&version=1.4.0"), None).await, 200);
    let _ = stop.send(1);
    served.await.unwrap().unwrap();
}

#[test]
fn the_mailbox_port_in_the_mesh_is_refused_in_app_mode() {
    let mut config = Config::default();
    config.webserver.mailbox_port_in_mesh = true;
    let error = check_mailbox_port(&config).unwrap_err().to_string();
    assert!(
        error.contains("[webserver] mailbox_port_in_mesh is for [tls] mode = \"mesh\""),
        "{error}"
    );
    config.tls.mode = TlsMode::Mesh;
    assert!(check_mailbox_port(&config).is_ok());
    // agy's review of M5.4b: one proof for the port; with both, the token would be ignored.
    config.webserver.mailbox_token_file = Some("/run/secrets/postman-token".into());
    let error = check_mailbox_port(&config).unwrap_err().to_string();
    assert!(
        error.contains("set one (the mesh's policy, or the token)"),
        "{error}"
    );
    // agy's second review: in app mode the certificate proves the postman; a token is refused.
    config.webserver.mailbox_port_in_mesh = false;
    config.tls.mode = TlsMode::App;
    let error = check_mailbox_port(&config).unwrap_err().to_string();
    assert!(
        error.contains("[webserver] mailbox_token_file is for [tls] mode = \"mesh\""),
        "{error}"
    );
    config.tls.mode = TlsMode::Mesh;
    assert!(check_mailbox_port(&config).is_ok());
}
