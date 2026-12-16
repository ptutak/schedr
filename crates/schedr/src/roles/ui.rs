//! The UI role and its deployments.

use super::{
    AppError, AuthMode, Config, Health, Ops, PathBuf, Registry, SocketAddr, Tls, TlsMode,
    auth_timings, client_timeouts, listen, masked, no_auth_warning_for, role_auth, role_tls,
    served, start_ops, stop_on_signal, ui_timings, until, watch_tls,
};

/// The deployments `[ui] deployments` names, each with a client of its webserver's API.
///
/// # Errors
///
/// [`AppError::BadArgument`] for none, a name that isn't letters, digits, `-` and `_`, a name
/// given twice, a URL holding a credential, an unreadable token file, or an `https://` URL (a
/// webserver's UI port, over mTLS) without `tls`.
pub fn ui_deployments(
    config: &Config,
    tls: Option<&Tls>,
) -> Result<Vec<schedr_ui::Deployment<schedr_client::HttpTransport>>, AppError> {
    let listed = &config.ui.deployments;
    if listed.is_empty() {
        return Err(AppError::BadArgument(
            "`schedr ui` shows deployments: list them in [ui] deployments \
             ([[ui.deployments]] name = \"etl\", url = \"http://schedr-webserver.etl.svc:8080\")"
                .to_owned(),
        ));
    }
    let mut seen = std::collections::BTreeSet::new();
    listed
        .iter()
        .map(|d| {
            let plain = !d.name.is_empty()
                && d.name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
            if !plain {
                return Err(AppError::BadArgument(format!(
                    "[ui] deployments: `{}` must be letters, digits, `-` and `_` (it is in the \
                     UI's URLs)",
                    d.name
                )));
            }
            if !seen.insert(d.name.as_str()) {
                return Err(AppError::BadArgument(format!(
                    "[ui] deployments: `{}` is listed twice",
                    d.name
                )));
            }
            ui_target("deployments", &d.name, &d.url)?;
            let mut transport =
                schedr_client::HttpTransport::new(&d.url, schedr_client::Auth::None)
                    .with_timeouts(client_timeouts(config));
            if let Some(path) = &d.token_file {
                let token = schedr_api::auth::read_ui_token(path, config.timings.auth_recheck)
                    .map_err(|e| {
                        AppError::BadArgument(format!(
                            "[ui] deployments: `{}`'s token_file: {e}",
                            d.name
                        ))
                    })?;
                transport = transport.with_ui_token(token);
            }
            if d.url.starts_with("https://") {
                let tls = tls.ok_or_else(|| {
                    AppError::BadArgument(format!(
                        "[ui] deployments: `{}` is reached over mTLS (https://): set [tls] \
                         mode = \"app\" with this UI's certificate ([tls] ca, cert, key), \
                         named [tls] ui_name for the webserver",
                        d.name
                    ))
                })?;
                transport = transport.with_tls(tls.clone());
            }
            let proof = match (d.token_file.is_some(), d.url.starts_with("https://")) {
                (false, false) => "none",
                (true, false) => "token",
                (false, true) => "mTLS",
                (true, true) => "token and mTLS",
            };
            Ok(schedr_ui::Deployment {
                name: d.name.clone(),
                client: schedr_client::Client::new(
                    transport,
                    schedr_client::POLL_INTERVAL,
                    config.timings.client_command_wait,
                ),
                proof,
            })
        })
        .collect()
}

/// A URL a UI calls (`[[ui.deployments]]`, `[[ui.postmen]]`): `http://` or `https://`, a path
/// allowed (a gateway's prefix), but no user, password, query or fragment, which would sit in
/// the configuration and go out with every request (Grok's security review of M5.4h).
pub(super) fn ui_target(list: &str, name: &str, url: &str) -> Result<(), AppError> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"));
    let authority = rest.map(|rest| rest.split('/').next().unwrap_or(rest));
    let plain = authority.is_some_and(|a| !a.is_empty() && !a.contains('@'))
        && !url.contains('?')
        && !url.contains('#');
    if plain {
        Ok(())
    } else {
        Err(AppError::BadArgument(format!(
            "[ui] {list}: `{name}`'s url {url:?} is `http://` or `https://`, a host, a port and \
             a path at most, with no user, password, query or fragment: its token goes in \
             token_file"
        )))
    }
}

/// The postmen of `[ui] postmen` (decision note 97), each with its view port's transport.
///
/// # Errors
///
/// [`AppError::BadArgument`] for a name that isn't letters, digits, `-` and `_`, a name given
/// twice, a URL holding a credential, an unreadable token file, or an `https://` URL without
/// `tls`.
pub fn ui_postmen(
    config: &Config,
    tls: Option<&Tls>,
) -> Result<Vec<schedr_ui::Postman<schedr_client::HttpTransport>>, AppError> {
    let mut seen = std::collections::BTreeSet::new();
    config
        .ui
        .postmen
        .iter()
        .map(|p| {
            let plain = !p.name.is_empty()
                && p.name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
            if !plain {
                return Err(AppError::BadArgument(format!(
                    "[ui] postmen: `{}` must be letters, digits, `-` and `_`",
                    p.name
                )));
            }
            if !seen.insert(p.name.as_str()) {
                return Err(AppError::BadArgument(format!(
                    "[ui] postmen: `{}` is listed twice",
                    p.name
                )));
            }
            ui_target("postmen", &p.name, &p.url)?;
            let mut transport =
                schedr_client::HttpTransport::new(&p.url, schedr_client::Auth::None)
                    .with_timeouts(client_timeouts(config));
            if let Some(path) = &p.token_file {
                let token = schedr_api::auth::read_ui_token(path, config.timings.auth_recheck)
                    .map_err(|e| {
                        AppError::BadArgument(format!(
                            "[ui] postmen: `{}`'s token_file: {e}",
                            p.name
                        ))
                    })?;
                transport = transport.with_ui_token(token);
            }
            if p.url.starts_with("https://") {
                let tls = tls.ok_or_else(|| {
                    AppError::BadArgument(format!(
                        "[ui] postmen: `{}` is reached over mTLS (https://): set [tls] mode = \
                         \"app\" with this UI's certificate ([tls] ca, cert, key), named [tls] \
                         ui_name for the postman",
                        p.name
                    ))
                })?;
                transport = transport.with_tls(tls.clone());
            }
            let proof = match (p.token_file.is_some(), p.url.starts_with("https://")) {
                (false, false) => "none",
                (true, false) => "token",
                (false, true) => "mTLS",
                (true, true) => "token and mTLS",
            };
            Ok(schedr_ui::Postman {
                name: p.name.clone(),
                transport,
                proof,
            })
        })
        .collect()
}

/// Runs `schedr ui`: the web UI over the webservers of `[ui] deployments`, until a signal.
///
/// # Errors
///
/// [`AppError::BadArgument`] for bad `[ui]` settings, a port that can't be bound, or the
/// HTTP server failing.
pub async fn ui(config: &Config) -> Result<(), AppError> {
    // Certificates only where a deployment or postman is reached over mTLS (`app` is the
    // default mode).
    let mtls = config
        .ui
        .deployments
        .iter()
        .map(|d| &d.url)
        .chain(config.ui.postmen.iter().map(|p| &p.url))
        .any(|url| url.starts_with("https://"));
    let tls = if mtls { role_tls(config)? } else { None };
    let (deployments, postmen) = if config.ui.postmen.is_empty() {
        (ui_deployments(config, tls.as_ref())?, Vec::new())
    } else {
        if !config.ui.deployments.is_empty() {
            return Err(AppError::BadArgument(
                "[ui] lists both deployments and postmen: a UI shows deployments, or postmen as \
                 the federated postman UI (decision note 97); run one `schedr ui` for each"
                    .to_owned(),
            ));
        }
        (Vec::new(), ui_postmen(config, tls.as_ref())?)
    };
    let stop = stop_on_signal();
    watch_tls(tls.as_ref(), config, &stop);
    let health = Health::new(config.timings.loop_stall_timeout);
    let ready = health.starting("ui");
    let ops = Ops::new(Registry::default(), health.clone());
    start_ops(config, "ui", ops, &stop).await?;
    let address = SocketAddr::new(config.ui.bind, config.ui.port);
    let listener = listen(address).await?;
    let bound = listener.local_addr().unwrap_or(address);
    let auth = role_auth(
        "ui",
        &config.ui.auth,
        bound,
        None,
        auth_timings(&config.timings, &config.limits),
    )?;
    if config.ui.auth.mode == AuthMode::None
        && let Some(warning) =
            no_auth_warning_for("the web UI", bound, "set [ui] bind = \"127.0.0.1\"")
    {
        tracing::warn!("{warning}");
    }
    let names: Vec<&str> = deployments
        .iter()
        .map(|d| d.name.as_str())
        .chain(postmen.iter().map(|p| p.name.as_str()))
        .collect();
    tracing::info!(
        "schedr ui: on http://{bound} ({}: {})",
        if postmen.is_empty() {
            "deployments"
        } else {
            "postmen, the federated postman UI"
        },
        names.join(", ")
    );
    let app = schedr_ui::router(schedr_ui::Ui {
        deployments,
        postmen,
        docs_dir: docs_dir(config),
        timings: ui_timings(&config.timings, &config.limits),
        auth,
        config: masked(config),
        process_id: crate::node::process_id().to_owned(),
        host: crate::node::host_name(),
    });
    ready.ready();
    let server = axum::serve(listener, app).with_graceful_shutdown(until(stop.clone()));
    served(server, stop, config.timings.requests_grace)
        .await
        .map_err(|e| AppError::BadArgument(format!("HTTP server: {e}")))
}

/// The web UI `schedr standalone` serves next to its API, over its own deployment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalUi {
    /// The documentation site, when there is one (see [`docs_dir`]).
    pub docs_dir: Option<PathBuf>,
    /// How its live pages are paced.
    pub timings: schedr_ui::live::UiTimings,
}

/// The name of the deployment `schedr standalone`'s UI shows (in its URLs).
pub const LOCAL_DEPLOYMENT: &str = "default";

/// `[ui] docs_dir` when it is a directory; `None` otherwise (`""`, or not there: no `/docs`).
#[must_use]
pub fn docs_dir(config: &Config) -> Option<PathBuf> {
    let dir = &config.ui.docs_dir;
    (!dir.as_os_str().is_empty() && dir.is_dir()).then(|| dir.clone())
}

/// Checks that `[webserver] ui_port_in_mesh` is set only in `[tls] mode = "mesh"`.
///
/// # Errors
///
/// [`AppError::BadArgument`] in `app` mode, where the UI port proves `schedr ui` by its
/// certificate.
pub fn check_ui_port(config: &Config) -> Result<(), AppError> {
    if config.webserver.ui_port_in_mesh && config.tls.mode == TlsMode::App {
        return Err(AppError::BadArgument(
            "[webserver] ui_port_in_mesh is for [tls] mode = \"mesh\": in \"app\" mode the UI \
             port proves `schedr ui` by its certificate"
                .to_owned(),
        ));
    }
    Ok(())
}
