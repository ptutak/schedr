//! How roles prove themselves to each other: TLS, a worker's identity, auth.

use super::{
    AppError, Auth, AuthMode, AuthSection, Config, PathBuf, SocketAddr, Tls, TlsFiles, TlsMode,
    until, watch,
};

/// The role's TLS material by `[tls]`: none in `mesh` mode; in `app` mode the files, which
/// must be configured and usable.
///
/// # Errors
///
/// [`AppError::BadArgument`] when a file isn't configured, or can't be read or used.
pub fn role_tls(config: &Config) -> Result<Option<Tls>, AppError> {
    if config.tls.mode == TlsMode::Mesh {
        // No certificate reaches schedr there: the mesh's policy says who may call (decision 520).
        if config.tls.worker_identity == schedr_config::config::WorkerIdentity::Certificate {
            return Err(AppError::BadArgument(
                "[tls] worker_identity = \"certificate\" needs [tls] mode = \"app\": in mesh mode \
                 schedr sees no certificate; let only the workers' service account reach the \
                 master's gRPC port (an AuthorizationPolicy) instead"
                    .to_owned(),
            ));
        }
        return Ok(None);
    }
    if config.tls.reload_interval.is_zero() {
        return Err(AppError::BadArgument(
            "[tls] reload_interval must be longer than 0s (e.g. \"30s\")".to_owned(),
        ));
    }
    let file = |path: &Option<PathBuf>, key: &str| {
        path.clone().ok_or_else(|| {
            AppError::BadArgument(format!(
                "[tls] mode is `app` (the default), which needs [tls] {key} \
                 (SCHEDR_CONFIG__TLS__{}); or set [tls] mode = \"mesh\" behind a service mesh \
                 that encrypts the traffic between pods",
                key.to_uppercase()
            ))
        })
    };
    let files = TlsFiles {
        ca: file(&config.tls.ca, "ca")?,
        cert: file(&config.tls.cert, "cert")?,
        key: file(&config.tls.key, "key")?,
    };
    let names = schedr_tls::RoleNames::new(
        &config.tls.worker_name,
        &config.tls.ui_name,
        &config.tls.postman_name,
    );
    Tls::load(files, &names)
        .map(|tls| {
            tls.with_handshake_timeout(config.timings.handshake_timeout)
                .with_handshakes_at_once(config.limits.tls_handshakes_at_once)
        })
        .map(Some)
        .map_err(|e| AppError::BadArgument(e.to_string()))
}

/// The master's check that a worker call's certificate names the worker it says it is
/// (decision 520, `[tls] worker_identity = "certificate"` in `app` mode); none otherwise.
#[must_use]
pub fn worker_identity(config: &Config) -> Option<schedr_master::service::WorkerIdentity> {
    if config.tls.mode != TlsMode::App
        || config.tls.worker_identity != schedr_config::config::WorkerIdentity::Certificate
    {
        return None;
    }
    let worker_name = config.tls.worker_name.clone();
    Some(schedr_master::service::WorkerIdentity(std::sync::Arc::new(
        move |extensions: &tonic::Extensions, worker_id: &str| {
            extensions
                .get::<schedr_tls::Peer>()
                .ok_or_else(|| "the connection carries no certificate".to_owned())
                .and_then(|peer| peer.names_worker(worker_id, &worker_name))
        },
    )))
}

/// Reads the role's certificates again every `[tls] reload_interval` until `stop`.
pub fn watch_tls(tls: Option<&Tls>, config: &Config, stop: &watch::Receiver<u32>) {
    if let Some(tls) = tls {
        tokio::spawn(
            tls.clone()
                .watch(config.tls.reload_interval, until(stop.clone())),
        );
    }
}

/// The warning for the REST API listening on `address` beyond loopback: it has no
/// authentication of its own until the auth modes (M3.5). `alternative` says how to keep it
/// local.
#[must_use]
pub fn no_auth_warning(address: SocketAddr, alternative: &str) -> Option<String> {
    no_auth_warning_for("the REST API", address, alternative)
}

/// As [`no_auth_warning`], for `what` (`the REST API`, `the web UI`).
#[must_use]
pub fn no_auth_warning_for(what: &str, address: SocketAddr, alternative: &str) -> Option<String> {
    (!address.ip().is_loopback()).then(|| {
        format!(
            "{what} signs no one in (auth mode `none`) and listens on {address}: keep it \
             behind an authenticating proxy or mesh, use the `proxy_header` or `basic` mode, \
             or {alternative}"
        )
    })
}

/// Who the user is for the role `what` (`webserver`, `ui`) listening on `address`, by `section`; a
/// UI trusted by the token in `ui_token_file`. The safety rules (see archive/PROJECT.md,
/// Authentication): `proxy_header` beyond a loopback address only with `allow_remote` (anything
/// reaching it around the proxy could name any user), `basic` only with `behind_tls_proxy`
/// (passwords would cross the network in the clear).
///
/// # Errors
///
/// [`AppError::BadArgument`] when a rule refuses it, or the token or users can't be read.
pub fn role_auth(
    what: &str,
    section: &AuthSection,
    address: SocketAddr,
    ui_token_file: Option<&std::path::Path>,
    timings: schedr_api::auth::AuthTimings,
) -> Result<Auth, AppError> {
    let remote = !address.ip().is_loopback();
    match section.mode {
        AuthMode::ProxyHeader if remote && !section.allow_remote => {
            return Err(AppError::BadArgument(format!(
                "[{what}.auth] mode = \"proxy_header\" on {address}, beyond a loopback address: \
                 anything reaching it around the sign-in proxy could name any user. Listen on \
                 127.0.0.1 behind the proxy, or set [{what}.auth] allow_remote = true when only \
                 the proxy can reach it"
            )));
        }
        AuthMode::Basic if remote && !section.behind_tls_proxy => {
            return Err(AppError::BadArgument(format!(
                "[{what}.auth] mode = \"basic\" on {address}, beyond a loopback address, over \
                 plain HTTP: passwords would cross the network in the clear. End TLS in a proxy \
                 in front and set [{what}.auth] behind_tls_proxy = true, or listen on 127.0.0.1"
            )));
        }
        _ => {}
    }
    let token = ui_token_file
        .map(|path| {
            schedr_api::auth::read_ui_token(path, timings.recheck)
                .map_err(|e| AppError::BadArgument(format!("[webserver] ui_token_file: {e}")))
        })
        .transpose()?;
    Auth::from_config(section, token, timings)
        .map_err(|e| AppError::BadArgument(format!("[{what}.auth] {e}")))
}

/// Checks `[worker] master_url` and returns its host: an `https://` URL with a host in `app`
/// mode (the master's certificate must name the host), an `http://` one in `mesh` mode.
///
/// # Errors
///
/// [`AppError::BadArgument`] for anything else, saying what is expected.
pub fn master_host(url: &str, mode: TlsMode) -> Result<String, AppError> {
    let (scheme, example, mode_name) = match mode {
        TlsMode::App => ("https", "https://schedr-master:8070", "app"),
        TlsMode::Mesh => ("http", "http://schedr-master:8070", "mesh"),
    };
    let bad = |why: &str| {
        AppError::BadArgument(format!(
            "[worker] master_url `{url}` {why}: give the master's gRPC URL, e.g. {example}"
        ))
    };
    let uri = url
        .parse::<tonic::transport::Uri>()
        .map_err(|_| bad("isn't a URL"))?;
    match uri.scheme_str() {
        Some(given) if given == scheme => {}
        Some("http" | "https") => {
            return Err(bad(&format!(
                "needs the {scheme}:// scheme with [tls] mode `{mode_name}`"
            )));
        }
        _ => return Err(bad(&format!("needs the {scheme}:// scheme"))),
    }
    uri.host()
        .map(str::to_owned)
        .ok_or_else(|| bad("has no host"))
}
