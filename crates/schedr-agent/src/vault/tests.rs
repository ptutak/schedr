//! Against a fake Vault: the logic of tokens, renewal and answers. The real Vault is in
//! `tests/vault.rs`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex as StdMutex;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode as Status};
use axum::routing::{get, post};
use pretty_assertions::assert_eq;
use serde_json::json;

use super::*;

/// What the fake Vault knows and saw.
#[expect(
    clippy::struct_excessive_bools,
    reason = "what the fake does wrong, each a switch of its own"
)]
#[derive(Debug, Default)]
struct Fake {
    /// Tokens it accepts.
    valid: BTreeSet<String>,
    logins: u32,
    lookups: u32,
    /// Renewals asked for, and given.
    renewals_asked: u32,
    renewals: u32,
    /// Renewals answer 503.
    renewals_down: bool,
    lease: u64,
    namespaces: Vec<String>,
    secrets: BTreeMap<String, Value>,
    /// How long a login and a renewal take.
    login_delay: Duration,
    renew_delay: Duration,
    /// Logins answer 503 (Vault sealed).
    sealed: bool,
    /// Lookups do too.
    lookups_down: bool,
    /// The tokens' role may not look them up.
    no_lookups: bool,
    /// When the tokens looked up expire, as Vault says it; none: they don't say.
    expire_time: Option<&'static str>,
}

type Shared = Arc<StdMutex<Fake>>;

fn token(headers: &HeaderMap) -> String {
    headers
        .get("X-Vault-Token")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned()
}

fn denied() -> (Status, Json<Value>) {
    (
        Status::FORBIDDEN,
        Json(json!({"errors": ["permission denied"]})),
    )
}

async fn fake_vault(fake: Shared) -> String {
    let app = axum::Router::new()
        .route(
            "/v1/auth/token/lookup-self",
            get(|State(f): State<Shared>, h: HeaderMap| async move {
                let mut f = f.lock().unwrap();
                f.lookups += 1;
                if f.lookups_down {
                    return (
                        Status::SERVICE_UNAVAILABLE,
                        Json(json!({"errors": ["Vault is sealed"]})),
                    );
                }
                if f.no_lookups || !f.valid.contains(&token(&h)) {
                    // What a proxy or a plugin may do: what it was sent, in the error.
                    let why = format!("permission denied: bad token {}", token(&h));
                    return (Status::FORBIDDEN, Json(json!({"errors": [why]})));
                }
                (
                    Status::OK,
                    Json(json!({"data": {"ttl": f.lease, "renewable": true,
                        "expire_time": f.expire_time}})),
                )
            }),
        )
        .merge(login())
        .route(
            "/v1/auth/token/renew-self",
            post(|State(f): State<Shared>, h: HeaderMap| async move {
                let delay = {
                    let mut f = f.lock().unwrap();
                    f.renewals_asked += 1;
                    f.renew_delay
                };
                tokio::time::sleep(delay).await;
                let mut f = f.lock().unwrap();
                if f.renewals_down {
                    return (
                        Status::SERVICE_UNAVAILABLE,
                        Json(json!({"errors": ["Vault is sealed"]})),
                    );
                }
                if !f.valid.contains(&token(&h)) {
                    return denied();
                }
                f.renewals += 1;
                let lease = f.lease;
                (
                    Status::OK,
                    Json(
                        json!({"auth": {"client_token": token(&h), "lease_duration": lease,
                        "renewable": true}}),
                    ),
                )
            }),
        )
        .route(
            "/v1/secret/data/{*path}",
            get(
                |State(f): State<Shared>, h: HeaderMap, Path(path): Path<String>| async move {
                    let mut f = f.lock().unwrap();
                    if let Some(ns) = h.get("X-Vault-Namespace") {
                        f.namespaces.push(ns.to_str().unwrap().to_owned());
                    }
                    if !f.valid.contains(&token(&h)) {
                        return denied();
                    }
                    if path == "theirs" {
                        return denied();
                    }
                    match f.secrets.get(&path) {
                        Some(Value::Null) => (
                            Status::NOT_FOUND,
                            Json(json!({"data": {"data": null, "metadata": {}}})),
                        ),
                        Some(data) => (Status::OK, Json(json!({"data": {"data": data}}))),
                        None if path == "v1" => (Status::OK, Json(json!({"data": {"k": "v"}}))),
                        None if path == "down" => (
                            Status::SERVICE_UNAVAILABLE,
                            Json(json!({"errors": ["Vault is sealed"]})),
                        ),
                        None => (Status::NOT_FOUND, Json(json!({"errors": []}))),
                    }
                },
            ),
        )
        .with_state(fake)
        .merge(odd_answers());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    format!("http://{address}")
}

/// Vault's `AppRole` login, taking the role ID `r-1` with a secret ID the fake knows (valid, as
/// its tokens).
fn app_role_login() -> axum::Router<Shared> {
    axum::Router::new().route(
        "/v1/auth/approle/login",
        post(
            |State(f): State<Shared>, Json(body): Json<Value>| async move {
                let mut f = f.lock().unwrap();
                let secret_id = body["secret_id"].as_str().unwrap_or_default().to_owned();
                if body["role_id"] != "r-1" || !f.valid.contains(&secret_id) {
                    return (
                        Status::BAD_REQUEST,
                        Json(json!({"errors": [format!("invalid secret ID {secret_id}")]})),
                    );
                }
                f.logins += 1;
                let token = format!("role-{}", f.logins);
                f.valid.insert(token.clone());
                let lease = f.lease;
                (
                    Status::OK,
                    Json(
                        json!({"auth": {"client_token": token, "lease_duration": lease,
                        "renewable": true}}),
                    ),
                )
            },
        ),
    )
}

/// Vault's Kubernetes login, refusing every role and JWT but the test's.
fn login() -> axum::Router<Shared> {
    app_role_login().route(
        "/v1/auth/kubernetes/login",
        post(
            |State(f): State<Shared>, Json(body): Json<Value>| async move {
                let delay = f.lock().unwrap().login_delay;
                tokio::time::sleep(delay).await;
                let mut f = f.lock().unwrap();
                if f.sealed {
                    f.logins += 1;
                    return (
                        Status::SERVICE_UNAVAILABLE,
                        Json(json!({"errors": ["Vault is sealed"]})),
                    );
                }
                if body["role"] != "schedr-worker" || body["jwt"] != "the-jwt" {
                    return (
                        Status::BAD_REQUEST,
                        Json(json!({"errors": ["invalid role"]})),
                    );
                }
                f.logins += 1;
                let token = format!("k8s-{}", f.logins);
                f.valid.insert(token.clone());
                let lease = f.lease;
                (
                    Status::OK,
                    Json(
                        json!({"auth": {"client_token": token, "lease_duration": lease,
                        "renewable": true}}),
                    ),
                )
            },
        ),
    )
}

/// Answers that aren't a secret.
fn odd_answers() -> axum::Router {
    axum::Router::new()
        // A proxy's page, not JSON.
        .route(
            "/v1/secret/data/html",
            get(|| async { (Status::OK, "<html>login</html>") }),
        )
        // A proxy's 404 page: no word from Vault on the secret (Codex, M4.6e).
        .route(
            "/v1/secret/data/html404",
            get(|| async { (Status::NOT_FOUND, "<html>not here</html>") }),
        )
        // Elsewhere: followed, the read would succeed (and carry the token there).
        .route(
            "/v1/secret/data/moved",
            get(|| async {
                (
                    Status::TEMPORARY_REDIRECT,
                    [("location", "/v1/secret/data/etl/db")],
                )
            }),
        )
}

fn settings(address: String, auth: VaultAuth) -> VaultSettings {
    VaultSettings {
        address,
        mount: "secret".to_owned(),
        namespace: None,
        ca_cert: None,
        auth,
        request_timeout: std::time::Duration::from_secs(30),
        connect_timeout: std::time::Duration::from_secs(10),
        renewal: VaultRenewal::default(),
    }
}

fn fake(lease: u64) -> Shared {
    Arc::new(StdMutex::new(Fake {
        lease,
        secrets: BTreeMap::from([
            (
                "etl/db".to_owned(),
                json!({"password": "pw", "port": 5432, "tls": true, "hosts": ["a", "b"]}),
            ),
            ("gone".to_owned(), Value::Null),
            ("a b/c%d".to_owned(), json!({"k": "v"})),
        ]),
        ..Fake::default()
    }))
}

fn kubernetes(dir: &tempfile::TempDir) -> VaultAuth {
    let jwt_file = dir.path().join("token");
    std::fs::write(&jwt_file, "the-jwt\n").unwrap();
    VaultAuth::Kubernetes {
        role: "schedr-worker".to_owned(),
        mount: "kubernetes".to_owned(),
        jwt_file,
    }
}

#[tokio::test]
async fn a_token_reads_kv_v2_values_as_text() {
    let fake = fake(0);
    fake.lock().unwrap().valid.insert("root".to_owned());
    let address = fake_vault(fake.clone()).await;
    let mut settings = settings(address, VaultAuth::Token("root".to_owned()));
    settings.namespace = Some("team-x".to_owned());
    let vault = VaultStorage::new(settings).unwrap();
    let data = vault.read("etl/db").await.unwrap();
    assert_eq!(
        data,
        BTreeMap::from([
            ("hosts".to_owned(), r#"["a","b"]"#.to_owned()),
            ("password".to_owned(), "pw".to_owned()),
            ("port".to_owned(), "5432".to_owned()),
            ("tls".to_owned(), "true".to_owned()),
        ])
    );
    // A path's parts are encoded, not split or read as a query.
    assert_eq!(vault.read("a b/c%d").await.unwrap()["k"], "v");
    assert_eq!(fake.lock().unwrap().namespaces, ["team-x", "team-x"]);
}

#[tokio::test]
async fn each_answer_has_its_error_kind() {
    let fake = fake(0);
    fake.lock().unwrap().valid.insert("root".to_owned());
    let address = fake_vault(fake.clone()).await;
    let vault = VaultStorage::new(settings(address, VaultAuth::Token("root".to_owned()))).unwrap();
    let kind = |r: Result<SecretData, SecretError>| r.unwrap_err().kind();
    assert_eq!(kind(vault.read("nope").await), "secret_not_found");
    assert_eq!(kind(vault.read("gone").await), "secret_not_found");
    assert_eq!(kind(vault.read("down").await), "secret_unavailable");
    assert_eq!(kind(vault.read("etl/../sys").await), "secret_not_found");
    // An answer that isn't a secret is no answer, not "no such secret".
    assert_eq!(kind(vault.read("html").await), "secret_unavailable");
    assert_eq!(kind(vault.read("html404").await), "secret_unavailable");
    assert_eq!(kind(vault.read("v1").await), "secret_unavailable");
    // A redirect isn't followed: it would carry the token elsewhere.
    assert_eq!(kind(vault.read("moved").await), "secret_unavailable");

    let refused = VaultStorage::new(settings(
        fake_vault(fake.clone()).await,
        VaultAuth::Token("x".into()),
    ))
    .unwrap();
    let error = refused.read("etl/db").await.unwrap_err();
    assert_eq!(error.kind(), "secret_denied");
    assert!(error.to_string().contains("permission denied"), "{error}");
    assert!(!format!("{refused:?}").contains("\"x\""), "{refused:?}");

    // Nothing listening: unavailable, retried.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let down = VaultStorage::new(settings(address, VaultAuth::Token("root".into()))).unwrap();
    assert_eq!(kind(down.read("etl/db").await), "secret_unavailable");
}

#[tokio::test]
async fn kubernetes_auth_logs_in_once_and_again_when_its_token_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let fake = fake(3600);
    let vault =
        VaultStorage::new(settings(fake_vault(fake.clone()).await, kubernetes(&dir))).unwrap();
    vault.read("etl/db").await.unwrap();
    vault.read("etl/db").await.unwrap();
    assert_eq!(fake.lock().unwrap().logins, 1);
    // Revoked: the next read logs in again and succeeds.
    fake.lock().unwrap().valid.clear();
    assert_eq!(vault.read("etl/db").await.unwrap()["password"], "pw");
    assert_eq!(fake.lock().unwrap().logins, 2);
    assert!(!format!("{vault:?}").contains("k8s-2"));

    // A role Vault refuses: denied, not retried.
    let mut auth = kubernetes(&dir);
    if let VaultAuth::Kubernetes { role, .. } = &mut auth {
        "other".clone_into(role);
    }
    let refused = VaultStorage::new(settings(fake_vault(fake).await, auth)).unwrap();
    let error = refused.read("etl/db").await.unwrap_err();
    assert_eq!(error.kind(), "secret_denied");
    assert!(error.to_string().contains("invalid role"), "{error}");
}

#[tokio::test]
async fn the_token_is_renewed_before_it_expires() {
    let dir = tempfile::tempdir().unwrap();
    // A 3 s lease: renewed after 2 s, so a read at 4 s still uses the first login.
    let fake = fake(3);
    let vault =
        VaultStorage::new(settings(fake_vault(fake.clone()).await, kubernetes(&dir))).unwrap();
    vault.read("etl/db").await.unwrap();
    tokio::time::sleep(Duration::from_millis(4200)).await;
    vault.read("etl/db").await.unwrap();
    let fake = fake.lock().unwrap();
    assert!(fake.renewals >= 1, "{fake:?}");
    assert_eq!(fake.logins, 1);
}

#[tokio::test]
async fn a_slow_renewal_holds_up_no_read() {
    let dir = tempfile::tempdir().unwrap();
    // A 3 s lease, renewed after 2 s; the renewal takes 3 s.
    let fake = fake(3);
    fake.lock().unwrap().renew_delay = Duration::from_secs(3);
    let vault =
        VaultStorage::new(settings(fake_vault(fake.clone()).await, kubernetes(&dir))).unwrap();
    vault.read("etl/db").await.unwrap();
    tokio::time::sleep(Duration::from_millis(2300)).await;
    let started = Instant::now();
    vault.read("etl/db").await.unwrap();
    // While the renewal waits, the token still works (fake: some 2.3 s into its 3 s).
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(
        fake.lock().unwrap().renewals,
        0,
        "the renewal is still in flight"
    );
}

#[tokio::test]
async fn reads_waiting_on_a_failed_login_share_its_failure() {
    let dir = tempfile::tempdir().unwrap();
    let fake = fake(3600);
    {
        let mut f = fake.lock().unwrap();
        f.sealed = true;
        f.login_delay = Duration::from_millis(500);
    }
    let vault =
        VaultStorage::new(settings(fake_vault(fake.clone()).await, kubernetes(&dir))).unwrap();
    let started = Instant::now();
    let reads: Vec<_> = (0..5)
        .map(|_| {
            let vault = vault.clone();
            tokio::spawn(async move { vault.read("etl/db").await })
        })
        .collect();
    for read in reads {
        let read = read.await.unwrap();
        assert_eq!(read.unwrap_err().kind(), "secret_unavailable");
    }
    // One login for all five, not five in a row.
    assert_eq!(fake.lock().unwrap().logins, 1);
    assert!(
        started.elapsed() < Duration::from_millis(1500),
        "{:?}",
        started.elapsed()
    );
    // A later read tries again.
    fake.lock().unwrap().sealed = false;
    fake.lock().unwrap().login_delay = Duration::ZERO;
    assert_eq!(vault.read("etl/db").await.unwrap()["password"], "pw");
}

#[tokio::test]
async fn a_wrong_auth_mount_is_denied_with_vaults_words() {
    let dir = tempfile::tempdir().unwrap();
    let mut auth = kubernetes(&dir);
    if let VaultAuth::Kubernetes { mount, .. } = &mut auth {
        "nope".clone_into(mount);
    }
    let vault = VaultStorage::new(settings(fake_vault(fake(3600)).await, auth)).unwrap();
    let error = vault.read("etl/db").await.unwrap_err();
    assert_eq!(error.kind(), "secret_denied", "{error}");
    assert!(
        error.to_string().contains("the Kubernetes login (404"),
        "{error}"
    );
}

/// Decision 560: `AppRole` logs in again by itself, its secret ID read at each login.
#[tokio::test]
async fn app_role_logs_in_again_with_the_secret_id_its_file_holds_then() {
    let dir = tempfile::tempdir().unwrap();
    let secret_id_file = dir.path().join("secret-id");
    std::fs::write(&secret_id_file, "sid-1\n").unwrap();
    let fake = fake(3600);
    fake.lock().unwrap().valid.insert("sid-1".to_owned());
    let auth = VaultAuth::AppRole {
        role_id: "r-1".to_owned(),
        secret_id_file: secret_id_file.clone(),
        mount: "approle".to_owned(),
    };
    let vault = VaultStorage::new(settings(fake_vault(fake.clone()).await, auth)).unwrap();
    vault.read("etl/db").await.unwrap();
    vault.read("etl/db").await.unwrap();
    assert_eq!(fake.lock().unwrap().logins, 1);
    // A path the role may not read: denied, with no login more (a secret ID of so many uses).
    let error = vault.read("theirs").await.unwrap_err();
    assert_eq!(error.kind(), "secret_denied");
    assert_eq!(fake.lock().unwrap().logins, 1);
    // Its token revoked and its secret ID replaced: the next read logs in with the new one.
    fake.lock().unwrap().valid = BTreeSet::from(["sid-2".to_owned()]);
    std::fs::write(&secret_id_file, "sid-2").unwrap();
    assert_eq!(vault.read("etl/db").await.unwrap()["password"], "pw");
    assert_eq!(fake.lock().unwrap().logins, 2);
    // A secret ID Vault refuses: the error names its file, never what it holds.
    fake.lock().unwrap().valid.clear();
    let error = vault.read("etl/db").await.unwrap_err();
    assert_eq!(error.kind(), "secret_denied");
    let (error, file) = (error.to_string(), secret_id_file.display().to_string());
    assert!(
        error.contains("role_id `r-1`") && error.contains(&file),
        "{error}"
    );
    assert!(error.contains("invalid secret ID ****"), "{error}");
    assert!(!error.contains("sid-2"), "{error}");
    assert!(!format!("{vault:?}").contains("sid-2"), "{vault:?}");
}

#[tokio::test]
async fn a_token_file_is_read_again_when_its_token_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sink");
    let fake = fake(3600);
    let auth = VaultAuth::TokenFile(path.clone());
    let vault = VaultStorage::new(settings(fake_vault(fake.clone()).await, auth)).unwrap();
    // No file yet, then an empty one: denied, saying which file.
    for (content, message) in [(None, "can't read"), (Some(" \n"), "is empty")] {
        if let Some(content) = content {
            std::fs::write(&path, content).unwrap();
        }
        let error = vault.read("etl/db").await.unwrap_err();
        assert_eq!(error.kind(), "secret_denied");
        let error = error.to_string();
        assert!(error.contains(message), "{error}");
        assert!(error.contains(&path.display().to_string()), "{error}");
    }
    std::fs::write(&path, "tok-1\n").unwrap();
    fake.lock().unwrap().valid.insert("tok-1".to_owned());
    vault.read("etl/db").await.unwrap();
    fake.lock().unwrap().valid = BTreeSet::from(["tok-2".to_owned()]);
    std::fs::write(&path, "tok-2\n").unwrap();
    assert_eq!(vault.read("etl/db").await.unwrap()["password"], "pw");
    // Refused and not replaced: denied, naming the file, never the token.
    fake.lock().unwrap().valid.clear();
    let error = vault.read("etl/db").await.unwrap_err();
    assert_eq!(error.kind(), "secret_denied");
    let error = error.to_string();
    assert!(error.contains(&path.display().to_string()), "{error}");
    assert!(!error.contains("tok-2"), "{error}");
}

#[tokio::test]
async fn a_token_file_is_read_again_when_its_token_isnt_renewed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sink");
    std::fs::write(&path, "tok-1").unwrap();
    // A 3 s lease: renewed after 2 s, refused then, the file already holding the next token.
    let fake = fake(3);
    fake.lock().unwrap().valid.insert("tok-1".to_owned());
    let auth = VaultAuth::TokenFile(path.clone());
    let vault = VaultStorage::new(settings(fake_vault(fake.clone()).await, auth)).unwrap();
    vault.read("etl/db").await.unwrap();
    std::fs::write(&path, "tok-2").unwrap();
    fake.lock().unwrap().valid = BTreeSet::from(["tok-2".to_owned()]);
    for _ in 0..100 {
        if vault.current().as_deref() == Some("tok-2") {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the renewal never read the file again: {fake:?}");
}

/// A token with a line break can't be a header: an error, without what the file holds.
#[tokio::test]
async fn a_token_file_that_holds_no_token_is_refused_without_its_content() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sink");
    std::fs::write(&path, "tok\nmore").unwrap();
    let address = fake_vault(fake(0)).await;
    let vault = VaultStorage::new(settings(address, VaultAuth::TokenFile(path))).unwrap();
    let error = vault.read("etl/db").await.unwrap_err();
    assert_eq!(error.kind(), "secret_denied");
    assert!(error.to_string().contains("isn't one line"), "{error}");
    assert!(!error.to_string().contains("more"), "{error}");
}

#[test]
fn a_path_is_encoded_part_by_part() {
    assert_eq!(encode_path("etl/db"), "etl/db");
    assert_eq!(encode_path("a b/c%d?e#"), "a%20b/c%25d%3Fe%23");
    assert_eq!(encode_path("zażółć"), "za%C5%BC%C3%B3%C5%82%C4%87");
}

/// agy's review of R1.5.2p: a token reaches Vault by one way, which a request's `Debug` hides.
#[test]
fn a_tokens_header_is_hidden_from_debug() {
    let header = token_header("hvs.s3cr3t").unwrap();
    assert_eq!(format!("{header:?}"), "Sensitive");
}

/// A token file holding `token`, taken by the fake, and its storage.
async fn file_storage(fake: &Shared, token: &str) -> (tempfile::TempDir, Arc<VaultStorage>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sink");
    std::fs::write(&path, token).unwrap();
    fake.lock().unwrap().valid.insert(token.to_owned());
    let auth = VaultAuth::TokenFile(path);
    let vault = VaultStorage::new(settings(fake_vault(fake.clone()).await, auth)).unwrap();
    (dir, vault)
}

/// agy's review of R1.5.2p: a path refused while Vault couldn't say whether the token is good
/// cost the token, and a secret ID used up then couldn't give another.
#[tokio::test]
async fn a_token_vault_cant_look_up_is_kept() {
    let fake = fake(3600);
    let (_dir, vault) = file_storage(&fake, "tok-1").await;
    vault.read("etl/db").await.unwrap();
    fake.lock().unwrap().lookups_down = true;
    let error = vault.read("theirs").await.unwrap_err();
    assert_eq!(error.kind(), "secret_unavailable", "tried again: {error}");
    assert_eq!(vault.current().as_deref(), Some("tok-1"));
    vault.read("etl/db").await.unwrap();
}

/// agy's review of R1.5.2p: a token replaced while its renewal was on its way: the renewal's
/// failure is the old token's, and leaves the new session alone.
#[tokio::test]
async fn a_late_failed_renewal_leaves_the_new_session_alone() {
    let dir = tempfile::tempdir().unwrap();
    let fake = fake(3600);
    fake.lock().unwrap().renew_delay = Duration::from_millis(500);
    let vault =
        VaultStorage::new(settings(fake_vault(fake.clone()).await, kubernetes(&dir))).unwrap();
    vault.read("etl/db").await.unwrap();
    let renewing = tokio::spawn({
        let vault = vault.clone();
        async move { vault.renew().await }
    });
    seen(&fake, |f| f.renewals_asked == 1).await;
    fake.lock().unwrap().valid.clear();
    vault.read("etl/db").await.unwrap();
    renewing.await.unwrap();
    assert_eq!(fake.lock().unwrap().logins, 2, "the read's, none more");
    assert_eq!(vault.current().as_deref(), Some("k8s-2"));
}

/// agy's review of R1.5.2p: a token with no whole second left, or renewed for none, was taken
/// for one that never ends.
#[tokio::test]
async fn a_token_in_its_last_second_is_no_token_that_never_ends() {
    let fake = fake(0);
    fake.lock().unwrap().expire_time = Some("2026-12-17T12:00:01Z");
    let (_dir, vault) = file_storage(&fake, "tok-1").await;
    vault.read("etl/db").await.unwrap();
    assert_eq!(vault.current(), None, "looked at again for the next read");

    // At its longest life Vault renews a token for 0 s: a login again, before it ends.
    let dir = tempfile::tempdir().unwrap();
    let fake = self::fake(3600);
    let vault =
        VaultStorage::new(settings(fake_vault(fake.clone()).await, kubernetes(&dir))).unwrap();
    vault.read("etl/db").await.unwrap();
    fake.lock().unwrap().lease = 0;
    vault.renew().await;
    assert_eq!(fake.lock().unwrap().logins, 2);
}

/// agy's review of R1.5.2p: a file read while it was written (empty, or a part of it) failed the
/// task, and every read waiting on that login.
#[tokio::test]
async fn a_file_read_while_it_is_written_is_read_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sink");
    let fake = fake(3600);
    fake.lock().unwrap().valid.insert("tok-1".to_owned());
    let address = fake_vault(fake.clone()).await;
    let reading = |first: &str| {
        std::fs::write(&path, first).unwrap();
        let auth = VaultAuth::TokenFile(path.clone());
        let vault = VaultStorage::new(settings(address.clone(), auth)).unwrap();
        tokio::spawn(async move { vault.read("etl/db").await })
    };
    // A part of it: Vault refuses that, then the rest is there.
    let part = reading("tok");
    seen(&fake, |f| f.lookups == 1).await;
    std::fs::write(&path, "tok-1\n").unwrap();
    assert_eq!(part.await.unwrap().unwrap()["password"], "pw");
    // Empty: nothing to see from outside, so until a read took the time of a second look.
    for _ in 0..50 {
        let started = Instant::now();
        let empty = reading("");
        tokio::time::sleep(Duration::from_millis(10)).await;
        std::fs::write(&path, "tok-1\n").unwrap();
        assert_eq!(empty.await.unwrap().unwrap()["password"], "pw");
        if started.elapsed() >= FILE_SETTLES {
            return;
        }
    }
    panic!("the file was never read empty");
}

/// Waits until the fake saw `what`.
async fn seen(fake: &Shared, what: impl Fn(&Fake) -> bool) {
    for _ in 0..1000 {
        if what(&fake.lock().unwrap()) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("never seen: {fake:?}");
}

/// agy's second review of R1.5.2p: a Vault not answering a renewal cost a login (a secret ID's
/// use) though the token was good.
#[tokio::test]
async fn a_renewal_vault_doesnt_answer_costs_no_login() {
    let dir = tempfile::tempdir().unwrap();
    let fake = fake(3600);
    let vault =
        VaultStorage::new(settings(fake_vault(fake.clone()).await, kubernetes(&dir))).unwrap();
    vault.read("etl/db").await.unwrap();
    fake.lock().unwrap().renewals_down = true;
    vault.renew().await;
    assert_eq!(fake.lock().unwrap().logins, 1);
    assert_eq!(vault.current().as_deref(), Some("k8s-1"));
    let again = vault.session().as_ref().unwrap().renew_at.unwrap();
    assert!(
        again <= Instant::now() + Duration::from_secs(10),
        "asked again shortly"
    );
}

/// agy's second review of R1.5.2p: a token given with spaces at its ends goes to Vault without
/// them, as a header does, and so did an error repeating it.
#[tokio::test]
async fn a_token_with_spaces_around_it_is_never_in_an_error() {
    let address = fake_vault(fake(0)).await;
    let auth = VaultAuth::Token(" hvs.s3cr3t\t".to_owned());
    let vault = VaultStorage::new(settings(address, auth)).unwrap();
    let error = vault.read("etl/db").await.unwrap_err().to_string();
    assert!(error.contains("bad token ****"), "{error}");
    let empty = VaultAuth::Token(String::new());
    let address = fake_vault(fake(0)).await;
    let vault = VaultStorage::new(settings(address, empty)).unwrap();
    let error = vault.read("etl/db").await.unwrap_err().to_string();
    assert!(!error.contains("****"), "{error}");
}

/// agy's second review of R1.5.2p: a `200 {}` (a proxy's) was a token that never ends.
#[tokio::test]
async fn a_lookup_answered_with_no_lookup_isnt_one() {
    let app = axum::Router::new().route(
        "/v1/auth/token/lookup-self",
        get(|| async { Json(json!({})) }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    let vault = VaultStorage::new(settings(address, VaultAuth::Token("t".into()))).unwrap();
    let error = vault.read("etl/db").await.unwrap_err();
    assert_eq!(error.kind(), "secret_unavailable", "{error}");
}

/// agy's review of R1.5.2p: the renewal slept on through a login that gave a shorter token.
#[tokio::test]
async fn a_shorter_token_is_renewed_in_its_own_time() {
    let dir = tempfile::tempdir().unwrap();
    let fake = fake(3600);
    let vault =
        VaultStorage::new(settings(fake_vault(fake.clone()).await, kubernetes(&dir))).unwrap();
    vault.read("etl/db").await.unwrap();
    {
        let mut f = fake.lock().unwrap();
        f.valid.clear();
        f.lease = 3;
    }
    vault.read("etl/db").await.unwrap();
    for _ in 0..100 {
        if fake.lock().unwrap().renewals > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("never renewed: {fake:?}");
}

/// Grok's review of R1.5.2p: a token whose role may not look it up is refused there though it
/// reads other paths; with no other to be had (a secret ID used up), it is kept.
#[tokio::test]
async fn a_refused_token_is_kept_until_a_login_replaces_it() {
    let dir = tempfile::tempdir().unwrap();
    let secret_id_file = dir.path().join("secret-id");
    std::fs::write(&secret_id_file, "sid-1").unwrap();
    let fake = fake(3600);
    fake.lock().unwrap().valid.insert("sid-1".to_owned());
    let auth = VaultAuth::AppRole {
        role_id: "r-1".to_owned(),
        secret_id_file,
        mount: "approle".to_owned(),
    };
    let vault = VaultStorage::new(settings(fake_vault(fake.clone()).await, auth)).unwrap();
    vault.read("etl/db").await.unwrap();
    {
        let mut f = fake.lock().unwrap();
        f.valid.remove("sid-1");
        f.no_lookups = true;
    }
    let error = vault.read("theirs").await.unwrap_err();
    assert_eq!(error.kind(), "secret_denied", "{error}");
    assert_eq!(vault.read("etl/db").await.unwrap()["password"], "pw");
    assert_eq!(fake.lock().unwrap().logins, 1);
}
