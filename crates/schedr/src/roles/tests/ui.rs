//! Tests of the UI role and its deployments.

use pretty_assertions::assert_eq;

use super::*;

#[test]
fn the_uis_deployments_are_named_plainly_and_once() {
    let ok = ui_deployments(
        &ui_config(&[("etl", "http://etl:8080/"), ("ml_2", "http://ml:8080")]),
        None,
    )
    .unwrap();
    let names: Vec<&str> = ok.iter().map(|d| d.name.as_str()).collect();
    assert_eq!(names, ["etl", "ml_2"]);
    assert_eq!(ok[0].client.transport().server(), "http://etl:8080");
    for (deployments, says) in [
        (vec![], "list them in [ui] deployments"),
        (vec![("e/t", "http://x")], "`e/t` must be letters, digits"),
        (vec![("", "http://x")], "`` must be letters, digits"),
        (
            vec![("etl", "http://a"), ("etl", "http://b")],
            "`etl` is listed twice",
        ),
    ] {
        let error = ui_deployments(&ui_config(&deployments), None).unwrap_err();
        assert!(error.to_string().contains(says), "{error}");
    }
}

#[test]
fn the_docs_are_served_only_from_a_directory_that_exists() {
    let site = TempDir::new().unwrap();
    let mut config = config();
    config.ui.docs_dir = site.path().to_path_buf();
    assert_eq!(docs_dir(&config), Some(site.path().to_path_buf()));
    config.ui.docs_dir = site.path().join("missing");
    assert_eq!(docs_dir(&config), None);
    config.ui.docs_dir = PathBuf::new();
    assert_eq!(docs_dir(&config), None);
}

#[test]
fn a_deployment_over_mtls_needs_the_uis_certificate() {
    let error = ui_deployments(&ui_config(&[("etl", "https://etl:8083")]), None)
        .unwrap_err()
        .to_string();
    assert!(error.contains("reached over mTLS"), "{error}");
    assert!(error.contains("[tls] ui_name"), "{error}");
}

#[tokio::test]
async fn standalones_pages_want_a_sign_in_and_its_api_no_other_sites_writes() {
    use schedr_config::{AuthMode, AuthSection};
    let dir = TempDir::new().unwrap();
    let users = dir.path().join("users");
    std::fs::write(
        &users,
        format!("anna:{}\n", bcrypt::hash("secret", 4).unwrap()),
    )
    .unwrap();
    let section = AuthSection {
        mode: AuthMode::Basic,
        users_file: Some(users),
        ..AuthSection::default()
    };
    let token = "0123456789abcdef0123";
    let token_file = dir.path().join("token");
    std::fs::write(&token_file, format!("{token}\n")).unwrap();
    let auth = schedr_api::auth::Auth::from_config(
        &section,
        Some(schedr_api::auth::read_ui_token(&token_file, schedr_api::auth::RECHECK).unwrap()),
        schedr_api::auth::AuthTimings::default(),
    )
    .unwrap();
    let listener = listen(loopback()).await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = watch::channel(0);
    let health = Health::new(Duration::from_secs(120));
    let api = tokio::spawn(async move {
        let health = Health::new(Duration::from_secs(120));
        serve_api(
            memory_db().await,
            (
                auth,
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
    drop(health);
    let http = reqwest::Client::new();
    // The UI's token opens the API, not the pages: they want the person's password.
    let page = http
        .get(format!("{base}/"))
        .header("x-schedr-ui-token", token)
        .send()
        .await
        .unwrap();
    assert_eq!(page.status(), reqwest::StatusCode::UNAUTHORIZED);
    let dags = http
        .get(format!("{base}/api/v1/dags"))
        .header("x-schedr-ui-token", token)
        .send()
        .await
        .unwrap();
    assert_eq!(dags.status(), reqwest::StatusCode::OK);
    // A form on another site, the browser attaching Anna's remembered credentials: refused.
    let drain = |site: &'static str| {
        http.post(format!("{base}/api/v1/workers/w1/drain"))
            .basic_auth("anna", Some("secret"))
            .header("sec-fetch-site", site)
            .send()
    };
    assert_eq!(
        drain("cross-site").await.unwrap().status(),
        reqwest::StatusCode::FORBIDDEN
    );
    assert_eq!(
        drain("same-origin").await.unwrap().status(),
        reqwest::StatusCode::ACCEPTED
    );
    let _ = stop.send(1);
    api.await.unwrap().unwrap();
}

#[tokio::test]
async fn in_mesh_mode_the_ui_port_takes_the_uis_name_and_the_api_port_doesnt() {
    let listener = listen(loopback()).await.unwrap();
    let ui_listener = listen(loopback()).await.unwrap();
    let api = format!("http://{}", listener.local_addr().unwrap());
    let ui = format!("http://{}", ui_listener.local_addr().unwrap());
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
            (listener, Some(ui_listener), None),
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
    let http = reqwest::Client::new();
    let drain = async |base: &str| -> serde_json::Value {
        http.post(format!("{base}/api/v1/workers/w1/drain"))
            .header("x-schedr-user", "anna")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    };
    // Plain HTTP on the UI port (the mesh's policy admits only `schedr ui` there): proven.
    assert_eq!(drain(&ui).await["requested_by"], "anna");
    // The API's port: anyone's claim ignored.
    assert_eq!(drain(&api).await["requested_by"], "anonymous");
    let _ = stop.send(1);
    served.await.unwrap().unwrap();
}

#[test]
fn ui_port_in_mesh_is_refused_in_app_mode() {
    let mut config = config();
    config.tls.mode = TlsMode::App;
    config.webserver.ui_port_in_mesh = true;
    let error = check_ui_port(&config).unwrap_err().to_string();
    assert!(
        error.contains("ui_port_in_mesh is for [tls] mode = \"mesh\""),
        "{error}"
    );
    config.tls.mode = TlsMode::Mesh;
    assert!(check_ui_port(&config).is_ok());
}

#[test]
fn a_uis_urls_hold_no_credentials() {
    // Grok's security review of M5.4h: a token as a URL's user, password or query sat in the
    // configuration and went out with every request. A path stays (a gateway's prefix).
    let ok = ui_deployments(&ui_config(&[("etl", "http://gw:80/service/etl")]), None);
    assert!(ok.is_ok(), "a path prefix: {:?}", ok.err());
    for url in [
        "http://reader:secret@etl:8080",
        "http://etl:8080/?token=secret",
        "http://etl:8080/#secret",
        "ftp://etl:8080",
    ] {
        let error = ui_deployments(&ui_config(&[("etl", url)]), None).unwrap_err();
        assert!(
            error.to_string().contains("its token goes in token_file"),
            "{url}: {error}"
        );
        let mut config = config();
        config.ui.postmen = vec![schedr_config::config::UiPostman {
            name: "acme".to_owned(),
            url: url.to_owned(),
            token_file: None,
        }];
        let error = ui_postmen(&config, None).err().unwrap();
        assert!(
            error.to_string().contains("its token goes in token_file"),
            "{url}: {error}"
        );
    }
}
