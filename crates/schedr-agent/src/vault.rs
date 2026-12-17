//! The Vault secret storage (see archive/PROJECT.md, Secret storage): KV v2 reads of a mount, with
//! a token from the environment or from a file, Vault's Kubernetes auth (the pod's
//! service-account token) or its `AppRole` auth (decision 560). The agent's own token is renewed
//! before it expires; an expired or refused one is replaced by logging in again (a token file
//! read again), once per read, but a token from the environment, which nothing replaces. Values
//! that aren't strings are read as their JSON text (decision 171).
//!
//! A token never reaches a log, an error or a `Debug` print.

use std::fmt::{self, Write as _};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::{Duration, Instant};

use reqwest::{Client, StatusCode};
use serde_json::Value;
use tokio::sync::{Mutex, Notify};

use crate::secrets::{ReadFuture, SecretData, SecretError, SecretStorage};

#[cfg(test)]
mod tests;

/// A token is renewed when this part of its time to live has passed.
const RENEW_AT: f64 = 2.0 / 3.0;

/// The shortest wait between two renewals (a token with a very short time to live).
const MIN_RENEW_WAIT: Duration = Duration::from_secs(1);

/// How long a credential's file being written gets before it is read again.
const FILE_SETTLES: Duration = Duration::from_millis(50);

/// How many more times an empty one is looked at.
const EMPTY_LOOKS: u32 = 4;

/// How the agent logs in to Vault.
#[derive(Clone, PartialEq, Eq)]
pub enum VaultAuth {
    /// A token given to the agent (`SCHEDR_CONFIG__SECRET_STORAGE__<NAME>__TOKEN`).
    Token(String),
    /// A file holding a token, which something else keeps fresh (Vault Agent's sink): read again
    /// when its token ends or is refused.
    TokenFile(PathBuf),
    /// Vault's `AppRole` auth method.
    AppRole {
        /// The role's ID, no secret of its own.
        role_id: String,
        /// The file with the role's secret ID, read at each login.
        secret_id_file: PathBuf,
        /// The auth method's mount (`approle`).
        mount: String,
    },
    /// Vault's Kubernetes auth method: the pod's service-account token for a Vault token.
    Kubernetes {
        /// The Vault role.
        role: String,
        /// The auth method's mount (`kubernetes`).
        mount: String,
        /// The service-account token's file.
        jwt_file: PathBuf,
    },
}

impl fmt::Debug for VaultAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Token(_) => f.write_str("Token(****)"),
            Self::TokenFile(path) => f.debug_tuple("TokenFile").field(path).finish(),
            Self::AppRole {
                role_id,
                secret_id_file,
                mount,
            } => f
                .debug_struct("AppRole")
                .field("role_id", role_id)
                .field("secret_id_file", secret_id_file)
                .field("mount", mount)
                .finish(),
            Self::Kubernetes {
                role,
                mount,
                jwt_file,
            } => f
                .debug_struct("Kubernetes")
                .field("role", role)
                .field("mount", mount)
                .field("jwt_file", jwt_file)
                .finish(),
        }
    }
}

impl VaultAuth {
    /// Whether a new token can be had once one ends or is refused: a token from the environment
    /// is the only one there is.
    const fn logs_in_again(&self) -> bool {
        !matches!(self, Self::Token(_))
    }
}

/// How a Vault token is kept renewed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VaultRenewal {
    /// A renewal never comes sooner than this (`vault_min_renew_wait`).
    pub min_wait: Duration,
    /// How often a session with nothing to renew is looked at again (`vault_renew_check`).
    pub check: Duration,
    /// How soon a failed renewal is tried again (`vault_renew_retry`).
    pub retry: Duration,
}

impl Default for VaultRenewal {
    /// 1 s, a minute and 10 s.
    fn default() -> Self {
        Self {
            min_wait: MIN_RENEW_WAIT,
            check: Duration::from_mins(1),
            retry: Duration::from_secs(10),
        }
    }
}

/// One Vault storage's settings.
#[derive(Debug, Clone)]
pub struct VaultSettings {
    /// Vault's address, `https://vault.example.com:8200`.
    pub address: String,
    /// The KV v2 mount (`secret`).
    pub mount: String,
    /// The Vault Enterprise namespace, if any.
    pub namespace: Option<String>,
    /// The CA certificates (PEM) Vault's certificate is checked against, instead of the
    /// system's.
    pub ca_cert: Option<Vec<u8>>,
    /// How the agent logs in.
    pub auth: VaultAuth,
    /// How long one request may take.
    pub request_timeout: Duration,
    /// How long connecting may take.
    pub connect_timeout: Duration,
    /// How a token is kept renewed.
    pub renewal: VaultRenewal,
}

/// The agent's Vault token and when to renew it.
struct Session {
    token: String,
    /// When to renew it; `None`: it doesn't expire, or can't be renewed.
    renew_at: Option<Instant>,
    /// When it expires; `None`: never.
    expires: Option<Instant>,
}

impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Session")
            .field("token", &"****")
            .field("renew_at", &self.renew_at)
            .field("expires", &self.expires)
            .finish()
    }
}

/// The last login's failure, for the reads that waited on it.
#[derive(Debug, Default)]
struct Logins {
    failed: Option<SecretError>,
}

/// A Vault KV v2 mount, read with the agent's own token.
///
/// The session is held only to copy or replace it, never across a call to Vault: a read
/// doesn't wait for a renewal while the token is still good. Logins go one at a time
/// (`logins`); the reads waiting on one that fails get its error, not a login each.
#[derive(Debug)]
pub struct VaultStorage {
    client: Client,
    settings: VaultSettings,
    session: StdMutex<Option<Session>>,
    logins: Mutex<Logins>,
    /// How many logins were tried (succeeded or not).
    tried: AtomicU64,
    /// Itself, for the renewal task (which ends once the storage is dropped).
    me: Weak<Self>,
    /// Whether the renewal task runs.
    renewing: AtomicBool,
    /// Told of each new session: the renewal task sleeps until the one it knows of.
    replaced: Arc<Notify>,
}

impl VaultStorage {
    /// The storage; nothing is sent to Vault until the first read.
    ///
    /// # Errors
    ///
    /// When the CA certificate doesn't read or the HTTP client can't be made.
    pub fn new(settings: VaultSettings) -> Result<Arc<Self>, String> {
        let mut builder = Client::builder()
            .timeout(settings.request_timeout)
            .connect_timeout(settings.connect_timeout)
            // A redirect would carry the token or the login's JWT elsewhere; Vault's own
            // clients follow none either. A 3xx is an answer like any other (unavailable).
            .redirect(reqwest::redirect::Policy::none());
        if let Some(pem) = &settings.ca_cert {
            let certs = reqwest::Certificate::from_pem_bundle(pem)
                .map_err(|e| format!("the Vault CA certificate doesn't read: {e}"))?;
            builder = builder.tls_certs_only(certs);
        }
        let client = builder
            .build()
            .map_err(|e| format!("no HTTP client for Vault: {e}"))?;
        Ok(Arc::new_cyclic(|me| Self {
            client,
            settings,
            session: StdMutex::new(None),
            logins: Mutex::new(Logins::default()),
            tried: AtomicU64::new(0),
            me: me.clone(),
            renewing: AtomicBool::new(false),
            replaced: Arc::new(Notify::new()),
        }))
    }

    fn url(&self, path: &str) -> String {
        format!("{}/v1/{path}", self.settings.address.trim_end_matches('/'))
    }

    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let request = self.client.request(method, self.url(path));
        match &self.settings.namespace {
            Some(namespace) => request.header("X-Vault-Namespace", namespace),
            None => request,
        }
    }

    /// Sends `request` with `token` and reads the answer to `what`: the one way a token goes to
    /// Vault, marked sensitive (a `Debug` print of the request hides it) and never in the error.
    async fn ask(
        &self,
        request: reqwest::RequestBuilder,
        token: &str,
        what: &str,
    ) -> Result<Value, SecretError> {
        let response = request
            .header("X-Vault-Token", token_header(token)?)
            .send()
            .await
            .map_err(unreachable)?;
        answer(response, what, token).await
    }

    fn session(&self) -> std::sync::MutexGuard<'_, Option<Session>> {
        // A panic while holding it left a whole value: nothing to repair.
        self.session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The current token, while it lasts.
    fn current(&self) -> Option<String> {
        self.session()
            .as_ref()
            .filter(|s| s.expires.is_none_or(|at| Instant::now() < at))
            .map(|s| s.token.clone())
    }

    /// The token to read with: the current one, or a new one.
    async fn token(&self) -> Result<String, SecretError> {
        self.token_but(None).await
    }

    /// The token to read with, not `refused`, which Vault refused: another, or a new one. The
    /// session stays until a login replaces it: a token refused its own lookup may still read
    /// other paths (Grok's review of R1.5.2p).
    async fn token_but(&self, refused: Option<&str>) -> Result<String, SecretError> {
        let usable = || self.current().filter(|t| Some(t.as_str()) != refused);
        if let Some(token) = usable() {
            return Ok(token);
        }
        let tried = self.tried.load(Ordering::SeqCst);
        let mut logins = self.logins.lock().await;
        // Another read logged in meanwhile, or failed to: its outcome is this one's.
        if let Some(token) = usable() {
            return Ok(token);
        }
        if self.tried.load(Ordering::SeqCst) != tried
            && let Some(error) = &logins.failed
        {
            return Err(error.clone());
        }
        let token = self.log_in_now(&mut logins).await?;
        drop(logins);
        self.start_renewing();
        Ok(token)
    }

    /// Logs in (the caller holds `logins`) and keeps the new session.
    async fn log_in_now(&self, logins: &mut Logins) -> Result<String, SecretError> {
        let outcome = self.log_in().await;
        self.tried.fetch_add(1, Ordering::SeqCst);
        match outcome {
            Ok(fresh) => {
                logins.failed = None;
                let token = fresh.token.clone();
                *self.session() = Some(fresh);
                self.replaced.notify_one();
                Ok(token)
            }
            Err(error) => {
                logins.failed = Some(error.clone());
                Err(error)
            }
        }
    }

    /// A new session: the token from the environment looked up, or a login with what the auth
    /// method's file holds. A refused login is tried once more where the file holds something
    /// else a moment later: it was read half written.
    async fn log_in(&self) -> Result<Session, SecretError> {
        let (what, file) = match &self.settings.auth {
            // As one read from a file: what a header would lose at its ends isn't the token's.
            VaultAuth::Token(token) => return self.look_up(token.trim()).await,
            VaultAuth::TokenFile(path) => ("Vault's token file", path),
            VaultAuth::AppRole { secret_id_file, .. } => {
                ("Vault's AppRole login: the secret ID", secret_id_file)
            }
            VaultAuth::Kubernetes { jwt_file, .. } => (
                "Vault's Kubernetes login: the service-account token",
                jwt_file,
            ),
        };
        let held = credential(what, file).await?;
        let refused = match self.log_in_with(&held).await {
            Err(SecretError::Denied(why)) => why,
            outcome => return outcome,
        };
        tokio::time::sleep(FILE_SETTLES).await;
        match credential(what, file).await {
            Ok(now) if now != held => self.log_in_with(&now).await,
            _ => Err(SecretError::Denied(refused)),
        }
    }

    /// A new session, logged in with `held`, what the auth method's file held.
    async fn log_in_with(&self, held: &str) -> Result<Session, SecretError> {
        match &self.settings.auth {
            VaultAuth::Token(_) => self.look_up(held).await,
            VaultAuth::TokenFile(path) => self
                .look_up(held)
                .await
                .map_err(|e| e.within(&format!("the token of {}", path.display()))),
            VaultAuth::AppRole {
                role_id,
                secret_id_file,
                mount,
            } => {
                let body = serde_json::json!({"role_id": role_id, "secret_id": held});
                let outcome = self.log_in_at(mount, "AppRole", &body, held).await;
                outcome.map_err(|e| {
                    let file = secret_id_file.display();
                    e.within(&format!("role_id `{role_id}`, the secret ID of {file}"))
                })
            }
            VaultAuth::Kubernetes { role, mount, .. } => {
                let body = serde_json::json!({"role": role, "jwt": held});
                self.log_in_at(mount, "Kubernetes", &body, held).await
            }
        }
    }

    /// A session for `token`, as Vault's lookup of it says how long it lasts.
    async fn look_up(&self, token: &str) -> Result<Session, SecretError> {
        let asked = Instant::now();
        let request = self.request(reqwest::Method::GET, "auth/token/lookup-self");
        let body = self.ask(request, token, "the token's lookup").await?;
        let data = &body["data"];
        if !data.is_object() {
            return Err(SecretError::Unavailable(
                "Vault's answer to the token's lookup isn't one (a proxy's?)".to_owned(),
            ));
        }
        // Whole seconds: 0 is a token in its last second too, which has a time it expires at.
        let lasts = match data["ttl"].as_u64().unwrap_or(0) {
            0 if data["expire_time"].is_null() => None,
            ttl => Some(Duration::from_secs(ttl)),
        };
        let renewable = data["renewable"].as_bool().unwrap_or(false);
        Ok(self.session_of(token, asked, lasts, renewable))
    }

    /// A session from the auth method `method` mounted at `mount`, logged in to with `body`,
    /// which holds the credential `held`.
    async fn log_in_at(
        &self,
        mount: &str,
        method: &str,
        body: &Value,
        held: &str,
    ) -> Result<Session, SecretError> {
        let asked = Instant::now();
        let response = self
            .request(reqwest::Method::POST, &format!("auth/{mount}/login"))
            .json(body)
            .send()
            .await
            .map_err(unreachable)?;
        let body = answer(response, &format!("the {method} login"), held).await?;
        let auth = &body["auth"];
        let token = auth["client_token"].as_str().ok_or_else(|| {
            SecretError::Unavailable(format!("Vault's {method} login answered without a token"))
        })?;
        // No lease said: kept until a read is refused.
        let lasts = auth["lease_duration"]
            .as_u64()
            .filter(|ttl| *ttl > 0)
            .map(Duration::from_secs);
        let renewable = auth["renewable"].as_bool().unwrap_or(false);
        Ok(self.session_of(token, asked, lasts, renewable))
    }

    /// A session for `token`, which lasts `lasts` from when it was `asked` for (none: it doesn't
    /// end), renewed at [`RENEW_AT`] of it if `renewable`.
    fn session_of(
        &self,
        token: &str,
        asked: Instant,
        lasts: Option<Duration>,
        renewable: bool,
    ) -> Session {
        let min_wait = self.settings.renewal.min_wait;
        Session {
            token: token.to_owned(),
            renew_at: lasts
                .filter(|lasts| renewable && !lasts.is_zero())
                .map(|lasts| asked + lasts.mul_f64(RENEW_AT).max(min_wait)),
            expires: lasts.map(|lasts| asked + lasts),
        }
    }

    /// Starts the task renewing the token, once.
    fn start_renewing(&self) {
        if self.renewing.swap(true, Ordering::SeqCst) {
            return;
        }
        // The storage itself isn't held while asleep: the task ends once it is dropped.
        let (me, replaced) = (self.me.clone(), self.replaced.clone());
        let check = self.settings.renewal.check;
        tokio::spawn(async move {
            loop {
                let Some(storage) = me.upgrade() else { return };
                let renew_at = storage.session().as_ref().and_then(|s| s.renew_at);
                drop(storage);
                // Nothing to renew until a new session: checked again later.
                let wake = renew_at.unwrap_or_else(|| Instant::now() + check);
                tokio::select! {
                    // Another session, perhaps a shorter one: its time read again.
                    () = replaced.notified() => continue,
                    () = tokio::time::sleep_until(wake.into()) => {}
                }
                if renew_at.is_some() {
                    let Some(storage) = me.upgrade() else { return };
                    storage.renew().await;
                }
            }
        });
    }

    /// The current session's token is `token`.
    fn holds(&self, token: &str) -> bool {
        self.session().as_ref().is_some_and(|s| s.token == token)
    }

    /// Renews the token; refused, or with nothing left to renew (its longest life reached), logs
    /// in again, or keeps it until it expires (a token from the environment). Replaced
    /// meanwhile (a login after a refused read), the new one stays as it is.
    async fn renew(&self) {
        let Some(token) = self.session().as_ref().map(|s| s.token.clone()) else {
            return;
        };
        let asked = Instant::now();
        let request = self
            .request(reqwest::Method::POST, "auth/token/renew-self")
            .json(&serde_json::json!({}));
        let renewed = self.ask(request, &token, "the token's renewal").await;
        let error = match renewed {
            Ok(body) => {
                let auth = &body["auth"];
                let ttl = auth["lease_duration"].as_u64().unwrap_or(0);
                if ttl > 0 {
                    let renewable = auth["renewable"].as_bool().unwrap_or(false);
                    let lasts = Some(Duration::from_secs(ttl));
                    let renewed = self.session_of(&token, asked, lasts, renewable);
                    let mut session = self.session();
                    if session.as_ref().is_some_and(|s| s.token == token) {
                        *session = Some(renewed);
                    }
                    return;
                }
                SecretError::Denied("Vault renewed the token for no longer".to_owned())
            }
            Err(error) => error,
        };
        // Only a refusal costs a login: a Vault that doesn't answer is asked again shortly.
        let refused = matches!(error, SecretError::Denied(_));
        if refused && self.settings.auth.logs_in_again() {
            let mut logins = self.logins.lock().await;
            if !self.holds(&token) {
                return;
            }
            match self.log_in_now(&mut logins).await {
                Ok(_) => return,
                Err(again) => tracing::warn!(error = %again, "Vault: no new token"),
            }
        } else {
            tracing::warn!(%error, "Vault: the token wasn't renewed");
        }
        // Tried again shortly, while the token lasts.
        if let Some(current) = self.session().as_mut().filter(|s| s.token == token) {
            let retry = Instant::now() + self.settings.renewal.retry;
            let lasts = current.expires.is_none_or(|at| Instant::now() < at);
            current.renew_at = lasts.then_some(retry);
        }
    }

    async fn read_once(&self, path: &str, token: &str) -> Result<SecretData, SecretError> {
        let mount = &self.settings.mount;
        let request = self.request(
            reqwest::Method::GET,
            &format!("{mount}/data/{}", encode_path(path)),
        );
        let body = self.ask(request, token, READ).await?;
        let data = match &body["data"]["data"] {
            Value::Object(data) => data,
            // A deleted or destroyed latest version (Vault answers those with a 404 too).
            Value::Null if body["data"]["metadata"].is_object() => {
                return Err(SecretError::NotFound(
                    "no such secret in Vault (its latest version is deleted)".to_owned(),
                ));
            }
            // Not KV v2's shape (a KV v1 mount, a proxy's JSON): not "no such secret".
            _ => {
                return Err(SecretError::Unavailable(format!(
                    "Vault's answer to the read isn't a KV v2 secret (is `{mount}` a KV v2 mount?)"
                )));
            }
        };
        Ok(data
            .iter()
            .map(|(key, value)| (key.clone(), text(value)))
            .collect())
    }
}

impl SecretStorage for VaultStorage {
    fn read<'a>(&'a self, path: &'a str) -> ReadFuture<'a> {
        Box::pin(async move {
            if path.split('/').any(|part| part == "." || part == "..") {
                return Err(SecretError::NotFound(
                    "a Vault path has no `.` or `..` part".to_owned(),
                ));
            }
            let token = self.token().await?;
            match self.read_once(path, &token).await {
                // A token revoked or expired early: a login again, where there is one. Not for a
                // path the role may not read, its token good: a login each would use up a secret
                // ID of so many uses.
                Err(SecretError::Denied(why)) if self.settings.auth.logs_in_again() => {
                    match self.look_up(&token).await {
                        Ok(_) => return Err(SecretError::Denied(why)),
                        Err(SecretError::Denied(_)) => {}
                        // Vault couldn't say: the token is kept, and the read tried again later.
                        Err(unknown) => return Err(unknown),
                    }
                    let token = self.token_but(Some(&token)).await?;
                    self.read_once(path, &token).await
                }
                result => result,
            }
        })
    }
}

/// `token` as a request's header, which a `Debug` print hides.
fn token_header(token: &str) -> Result<reqwest::header::HeaderValue, SecretError> {
    let mut header = reqwest::header::HeaderValue::from_str(token).map_err(|_| {
        SecretError::Denied("Vault's token isn't one line of plain text".to_owned())
    })?;
    header.set_sensitive(true);
    Ok(header)
}

/// A value as text: a string as it is, anything else as its JSON (decision 171).
fn text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// Each part of a secret path percent-encoded (a part is never `.` or `..`).
fn encode_path(path: &str) -> String {
    path.split('/')
        .map(|part| {
            let mut out = String::with_capacity(part.len());
            for byte in part.bytes() {
                if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
                    out.push(char::from(byte));
                } else {
                    let _ = write!(out, "%{byte:02X}");
                }
            }
            out
        })
        .collect::<Vec<_>>()
        .join("/")
}

/// The one line `path` holds, `what` it is in the error. An empty file is looked at again for a
/// moment: it may be being written.
async fn credential(what: &str, path: &std::path::Path) -> Result<String, SecretError> {
    let at = path.display();
    let mut looks = 0;
    loop {
        let text = tokio::fs::read_to_string(path)
            .await
            .map_err(|e| SecretError::Denied(format!("{what}: can't read {at}: {e}")))?;
        if !text.trim().is_empty() {
            return Ok(text.trim().to_owned());
        }
        looks += 1;
        if looks > EMPTY_LOOKS {
            return Err(SecretError::Denied(format!("{what}: {at} is empty")));
        }
        tokio::time::sleep(FILE_SETTLES).await;
    }
}

fn unreachable(error: reqwest::Error) -> SecretError {
    // Without the URL: it holds the path, which is fine, but the error says enough.
    SecretError::Unavailable(format!("Vault is unreachable: {}", error.without_url()))
}

/// What a secret's read is called in messages (and how `answer` knows one).
const READ: &str = "the read";

/// The JSON body of a success; otherwise the error its status means, with Vault's messages, the
/// credential `sent` taken out of them where one repeats it.
async fn answer(response: reqwest::Response, what: &str, sent: &str) -> Result<Value, SecretError> {
    let status = response.status();
    let body = response.json::<Value>().await;
    if status.is_success() {
        // Not JSON (a proxy's page, a cut answer): Vault isn't answering, which isn't "no
        // such secret".
        return body.map_err(|e| {
            SecretError::Unavailable(format!(
                "Vault answered {what} ({status}) with no JSON: {}",
                e.without_url()
            ))
        });
    }
    // Vault's own refusals are JSON (`{"errors": [...]}`); anything else came from elsewhere.
    let from_vault = body.as_ref().is_ok_and(Value::is_object);
    let body = body.unwrap_or(Value::Null);
    let errors: Vec<&str> = body["errors"]
        .as_array()
        .map(|list| list.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let detail = if errors.is_empty() {
        String::new()
    } else {
        let said = format!(": {}", errors.join("; "));
        if sent.is_empty() {
            said
        } else {
            said.replace(sent, "****")
        }
    };
    let message = format!("Vault refused {what} ({status}){detail}");
    Err(match status {
        // Only Vault's own: a proxy's 404 page isn't "no such secret" (a fallback would
        // stand in for a secret that may well be there).
        StatusCode::NOT_FOUND if what == READ && from_vault => {
            SecretError::NotFound(format!("no such secret in Vault ({status})"))
        }
        // Not a secret's path: a login's or a lookup's (a wrong auth mount), which no retry
        // mends.
        StatusCode::NOT_FOUND if what == READ => SecretError::Unavailable(message),
        StatusCode::NOT_FOUND
        | StatusCode::FORBIDDEN
        | StatusCode::UNAUTHORIZED
        | StatusCode::BAD_REQUEST => SecretError::Denied(message),
        _ => SecretError::Unavailable(message),
    })
}
