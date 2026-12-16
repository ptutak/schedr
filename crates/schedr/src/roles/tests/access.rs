//! Tests of how roles prove themselves: TLS, a worker's identity, auth.

use pretty_assertions::assert_eq;

use super::*;

#[test]
fn the_master_url_has_the_scheme_of_the_tls_mode_and_a_host() {
    assert_eq!(
        master_host("https://schedr-master:8070", TlsMode::App).unwrap(),
        "schedr-master"
    );
    assert_eq!(
        master_host("http://user:pw@127.0.0.1:8070/", TlsMode::Mesh).unwrap(),
        "127.0.0.1"
    );
    assert_eq!(
        master_host("http://[::1]:8070", TlsMode::Mesh).unwrap(),
        "[::1]"
    );
    for (url, mode, why, example) in [
        (
            "schedr-master:8070",
            TlsMode::Mesh,
            "needs the http:// scheme",
            "http://schedr-master:8070",
        ),
        (
            "http://schedr-master:8070",
            TlsMode::App,
            "needs the https:// scheme with [tls] mode `app`",
            "https://schedr-master:8070",
        ),
        (
            "https://schedr-master:8070",
            TlsMode::Mesh,
            "needs the http:// scheme with [tls] mode `mesh`",
            "http://schedr-master:8070",
        ),
        ("http://", TlsMode::Mesh, "isn't a URL", "http://"),
        ("not a url", TlsMode::App, "isn't a URL", "https://"),
    ] {
        let error = master_host(url, mode).unwrap_err().to_string();
        assert!(
            error.starts_with(&format!("[worker] master_url `{url}` {why}: ")),
            "{error}"
        );
        assert!(error.contains(example), "{error}");
    }
}

/// Decision 520: a worker's ID checked by its certificate needs `app` mode (mesh mode sees
/// none), and is checked by the master only when asked for.
#[test]
fn worker_identity_by_certificate_needs_app_mode() {
    let mut config = config();
    config.tls.mode = TlsMode::Mesh;
    assert!(role_tls(&config).unwrap().is_none());
    assert!(worker_identity(&config).is_none());
    config.tls.worker_identity = schedr_config::config::WorkerIdentity::Certificate;
    let error = role_tls(&config).unwrap_err().to_string();
    assert!(error.contains("needs [tls] mode = \"app\""), "{error}");
    assert!(worker_identity(&config).is_none());
    config.tls.mode = TlsMode::App;
    assert!(worker_identity(&config).is_some());
    config.tls.worker_identity = schedr_config::config::WorkerIdentity::Role;
    assert!(worker_identity(&config).is_none());
}

#[test]
fn app_mode_needs_the_three_files_and_mesh_mode_none() {
    let mut config = config();
    let error = role_tls(&config).unwrap_err().to_string();
    assert!(
        error.starts_with(
            "[tls] mode is `app` (the default), which needs [tls] ca (SCHEDR_CONFIG__TLS__CA); \
             or set [tls] mode = \"mesh\""
        ),
        "{error}"
    );
    let dir = TempDir::new().unwrap();
    let files = schedr_tls::testing::TestCa::new("ca").write(dir.path(), "w", &["schedr-worker"]);
    config.tls.ca = Some(files.ca.clone());
    config.tls.cert = Some(files.cert.clone());
    let error = role_tls(&config).unwrap_err().to_string();
    assert!(
        error.contains("needs [tls] key (SCHEDR_CONFIG__TLS__KEY)"),
        "{error}"
    );
    config.tls.key = Some(dir.path().join("missing.key"));
    let error = role_tls(&config).unwrap_err().to_string();
    assert!(error.starts_with("can't read [tls] key"), "{error}");
    config.tls.key = Some(files.key);
    assert!(role_tls(&config).unwrap().is_some());
    config.tls.reload_interval = Duration::ZERO;
    assert_eq!(
        role_tls(&config).unwrap_err().to_string(),
        "[tls] reload_interval must be longer than 0s (e.g. \"30s\")"
    );
    config.tls.mode = TlsMode::Mesh;
    assert!(role_tls(&config).unwrap().is_none());
}

#[test]
fn an_open_api_is_warned_about_with_its_address() {
    assert_eq!(no_auth_warning(loopback(), "x"), None);
    let open = SocketAddr::from(([0, 0, 0, 0], 8080));
    let warning = no_auth_warning(open, "bind 127.0.0.1").unwrap();
    assert_eq!(
        warning,
        "the REST API signs no one in (auth mode `none`) and listens on 0.0.0.0:8080: keep it \
         behind an authenticating proxy or mesh, use the `proxy_header` or `basic` mode, or bind \
         127.0.0.1"
    );
}

#[test]
fn the_ui_warns_about_itself_when_it_listens_beyond_loopback() {
    let open = SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), 8082);
    let warning = no_auth_warning_for("the web UI", open, "bind 127.0.0.1").unwrap();
    assert!(
        warning.starts_with("the web UI signs no one in (auth mode `none`)"),
        "{warning}"
    );
    assert_eq!(no_auth_warning_for("the web UI", loopback(), "x"), None);
}

#[test]
fn sign_in_modes_are_refused_where_they_would_be_unsafe() {
    use schedr_config::{AuthMode, AuthSection};
    let open = SocketAddr::from(([0, 0, 0, 0], 8080));
    let proxy = AuthSection {
        mode: AuthMode::ProxyHeader,
        ..AuthSection::default()
    };
    // Beyond loopback, a proxy's header could be forged by anyone reaching it around the proxy.
    let error = role_auth(
        "webserver",
        &proxy,
        open,
        None,
        schedr_api::auth::AuthTimings::default(),
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("could name any user"), "{error}");
    assert!(
        role_auth(
            "webserver",
            &proxy,
            loopback(),
            None,
            schedr_api::auth::AuthTimings::default()
        )
        .is_ok()
    );
    let trusted = AuthSection {
        allow_remote: true,
        ..proxy
    };
    assert!(
        role_auth(
            "webserver",
            &trusted,
            open,
            None,
            schedr_api::auth::AuthTimings::default()
        )
        .is_ok()
    );
    // Basic over plain HTTP beyond loopback: refused unless TLS is ended in front.
    let dir = TempDir::new().unwrap();
    let users = dir.path().join("users");
    std::fs::write(
        &users,
        format!("anna:{}\n", bcrypt::hash("secret", 4).unwrap()),
    )
    .unwrap();
    let basic = AuthSection {
        mode: AuthMode::Basic,
        users_file: Some(users),
        ..AuthSection::default()
    };
    let error = role_auth(
        "ui",
        &basic,
        open,
        None,
        schedr_api::auth::AuthTimings::default(),
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("[ui.auth] mode = \"basic\""), "{error}");
    assert!(error.contains("in the clear"), "{error}");
    let behind = AuthSection {
        behind_tls_proxy: true,
        ..basic
    };
    assert!(
        role_auth(
            "ui",
            &behind,
            open,
            None,
            schedr_api::auth::AuthTimings::default()
        )
        .is_ok()
    );
}

#[test]
fn the_uis_token_is_read_and_must_be_long_enough() {
    let dir = TempDir::new().unwrap();
    let token = dir.path().join("token");
    std::fs::write(&token, "short\n").unwrap();
    let section = schedr_config::AuthSection::default();
    let error = role_auth(
        "webserver",
        &section,
        loopback(),
        Some(&token),
        schedr_api::auth::AuthTimings::default(),
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("shorter than 16 characters"), "{error}");
    std::fs::write(&token, "0123456789abcdef0123\n").unwrap();
    assert!(
        role_auth(
            "webserver",
            &section,
            loopback(),
            Some(&token),
            schedr_api::auth::AuthTimings::default()
        )
        .is_ok()
    );
    let missing = dir.path().join("missing");
    let error = role_auth(
        "webserver",
        &section,
        loopback(),
        Some(&missing),
        schedr_api::auth::AuthTimings::default(),
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("ui_token_file"), "{error}");
}
