use super::*;

fn call(args: &[&str], env: &[(&str, &str)], files: &[(&str, &str)]) -> (u8, String, String) {
    let env: BTreeMap<String, String> = env
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let files: BTreeMap<PathBuf, String> = files
        .iter()
        .map(|(p, c)| (PathBuf::from(p), (*c).to_owned()))
        .collect();
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = run(
        std::iter::once("schedr-postman")
            .chain(args.iter().copied())
            .map(OsString::from),
        &env,
        |path| {
            files
                .get(path)
                .cloned()
                .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))
        },
        false,
        &mut out,
        &mut err,
    );
    (
        code,
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}

/// Decision note 80: `keys new` writes the private key and prints the public one; a file there
/// already is never overwritten.
#[test]
fn keys_new_writes_the_key_and_prints_its_public_key() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("postman.key");
    let file = path.to_str().unwrap();
    let (code, out, err) = call(&["keys", "new", file], &[], &[]);
    assert_eq!(code, 0, "{err}");
    let public = out.lines().next().unwrap();
    assert_eq!(
        schedr_postman::keys::Keys::read(&path).unwrap().public(),
        public
    );
    assert!(out.contains("[[postman.peers]]"), "{out}");
    let (code, _, err) = call(&["keys", "new", file], &[], &[]);
    assert_eq!(code, 1);
    assert!(err.contains("postman.key"), "{err}");
}

/// Decision note 80: run without `[postman] id`, it says which key to set and exits.
#[test]
fn a_postman_without_its_id_says_what_to_set() {
    let config = "[postman]\nfederation = \"acme\"\n\
                  [[postman.deployments]]\nname = \"eu\"\nurl = \"http://127.0.0.1:1\"\n";
    let (code, _, err) = call(&["--config", "/p.toml"], &[], &[("/p.toml", config)]);
    assert_eq!(code, 1);
    assert!(err.contains("[postman] id is not set"), "{err}");
    let (code, _, err) = call(&["--config", "/none.toml"], &[], &[]);
    assert_eq!(code, 1, "a missing file named is refused: {err}");
}

#[test]
fn its_version_and_usage_answer() {
    let (code, out, _) = call(&["--version"], &[], &[]);
    assert_eq!(code, 0);
    assert!(out.contains(VERSION), "{out}");
    let (code, _, err) = call(&["keys"], &[], &[]);
    assert_eq!(code, 2, "{err}");
}

/// agy's review of M5.4d: an `https://` deployment with no certificate to present (mesh mode)
/// is refused at the start, saying what to set.
#[test]
fn an_https_deployment_without_a_certificate_is_refused_at_the_start() {
    let config = "[postman]\nid = \"p1\"\nfederation = \"acme\"\n[tls]\nmode = \"mesh\"\n\
                  [ops]\nport = 0\n\
                  [[postman.deployments]]\nname = \"eu\"\nurl = \"https://127.0.0.1:1\"\n";
    let (code, _, err) = call(&["--config", "/p.toml"], &[], &[("/p.toml", config)]);
    assert_eq!(code, 1);
    assert!(
        err.contains("`eu` is reached over mTLS (https://)"),
        "{err}"
    );
    assert!(err.contains("use http:// in a mesh"), "{err}");
}

/// `messages/postman-ui/view`: the view port proven as the mailbox port is: in app mode by
/// the UI's certificate, a token file refused (agy's review of M5.4g: ignored otherwise), and
/// without a certificate not served, the postman still running; in a mesh by the token.
#[test]
fn the_view_port_is_proven_as_the_mailbox_port_is() {
    let token = Path::new("/etc/schedr/view-token");
    for tls in [Some(()), None] {
        let Err(AppError::BadArgument(said)) = view_proof(true, tls, Some(token)) else {
            panic!("a token taken in app mode");
        };
        assert!(said.contains("remove view_token_file"), "{said}");
    }
    assert!(matches!(
        view_proof(true, Some(()), None),
        Ok(ViewProof::Certificate(()))
    ));
    assert!(matches!(
        view_proof(true, None::<()>, None),
        Ok(ViewProof::None)
    ));
    assert!(matches!(
        view_proof(false, None::<()>, Some(token)),
        Ok(ViewProof::Token(_))
    ));
    assert!(matches!(
        view_proof(false, None::<()>, None),
        Ok(ViewProof::None)
    ));
}

/// The body of `response`, as JSON.
async fn json_of(response: axum::response::Response) -> serde_json::Value {
    use http_body_util::BodyExt as _;
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

/// agy's review of M5.4g: the view port refuses a request without the UI's token in JSON,
/// saying why (plain text read as `null` in the UI), and answers one with it.
#[tokio::test]
async fn the_view_port_refuses_without_the_token_saying_why() {
    use tower::ServiceExt as _;
    let token = std::sync::Arc::new(schedr_api::auth::Followed::fixed("the-token".to_owned()));
    let routes = token_guarded(
        axum::Router::new().route("/view", axum::routing::get(|| async { "seen" })),
        token,
    );
    let ask = |token: Option<&str>| {
        let mut request = axum::http::Request::get("/view");
        if let Some(token) = token {
            request = request.header("x-schedr-ui-token", token);
        }
        request.body(axum::body::Body::empty()).unwrap()
    };
    for wrong in [None, Some("another")] {
        let refused = routes.clone().oneshot(ask(wrong)).await.unwrap();
        assert_eq!(refused.status(), axum::http::StatusCode::FORBIDDEN);
        let said = json_of(refused).await;
        assert!(
            said["error"]
                .as_str()
                .unwrap()
                .contains("proven by its token"),
            "{said}"
        );
    }
    let answered = routes.oneshot(ask(Some("the-token"))).await.unwrap();
    assert_eq!(answered.status(), axum::http::StatusCode::OK);
}

/// agy's review of M5.4g: before its first round ends, the view says the postman is starting
/// (a 503), not that it serves nothing on no bus trusting no one.
#[tokio::test]
async fn the_view_before_the_first_round_says_it_is_starting() {
    use axum::response::IntoResponse as _;
    let (_snapshots, snapshot) = tokio::sync::watch::channel(None);
    let (_reports, reports) = tokio::sync::watch::channel(None);
    let view = View {
        snapshot,
        reports,
        who: schedr_postman::view::Who::default(),
        fresh_for: std::time::Duration::from_mins(2),
    };
    let Err(error) = answer_view(axum::extract::State(view)).await else {
        panic!("a view before the first round");
    };
    let response = error.into_response();
    assert_eq!(
        response.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );
    let said = json_of(response).await;
    assert!(
        said["error"].as_str().unwrap().contains("starting"),
        "{said}"
    );
}

#[test]
fn the_view_port_listens_where_the_config_says() {
    // Grok's security review of M5.4h: on every interface whatever `[postman] bind` said.
    let mut config = Config::default();
    assert_eq!(
        view_address(&config).to_string(),
        "0.0.0.0:8085",
        "every interface by default, as in a pod behind its Service"
    );
    config.postman.bind = "127.0.0.1".parse().unwrap();
    config.postman.view_port = 9097;
    assert_eq!(view_address(&config).to_string(), "127.0.0.1:9097");
}
