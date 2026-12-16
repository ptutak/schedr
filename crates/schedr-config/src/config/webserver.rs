//! `[webserver]`, `[ui]` and `[auth]`.

use super::{
    Deserialize, Duration, DurationText, IpAddr, Ipv4Addr, JsonSchema, PathBuf, Serialize,
    deserialize_duration, serialize_duration,
};

/// `[webserver]`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct WebserverSection {
    /// The address `schedr webserver` listens on (all interfaces by default; `schedr
    /// standalone` always listens on 127.0.0.1).
    pub bind: IpAddr,
    /// The address of the REST API's port, `port`; `bind` when unset (decision 550). Behind a
    /// sign-in proxy in the same pod or host, 127.0.0.1: the proxy the only way in, the
    /// other ports still reachable. Standalone too, over `--listen`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_bind: Option<IpAddr>,
    /// The address of `ui_port`; `bind` when unset (decision 550).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ui_bind: Option<IpAddr>,
    /// The address of `mailbox_port`; `bind` when unset (decision 550). Standalone too, over
    /// `--listen`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mailbox_bind: Option<IpAddr>,
    /// The HTTP port of the REST API (and later the UI).
    pub port: u16,
    /// The port serving the whole API to `schedr ui` alone, its calls there passing the user's
    /// name on (decision 36): in `[tls] mode = "app"` over mTLS (its certificate must name
    /// `[tls] ui_name`); in `mesh` mode only with `ui_port_in_mesh`. Elsewhere the UI proves
    /// itself by `ui_token_file`.
    pub ui_port: u16,
    /// In `[tls] mode = "mesh"`: serve `ui_port` in plain HTTP, trusting the mesh to let only
    /// `schedr ui` reach it (Istio's `AuthorizationPolicy` admitting only its account: decision
    /// 40A), as the mesh is trusted with the master's and workers' links. Nothing in schedr
    /// guards that port then: without such a policy, whoever reaches it could name any user.
    pub ui_port_in_mesh: bool,
    /// A file holding the token `schedr ui` presents (`X-Schedr-Ui-Token`) to prove its calls,
    /// where there is no mTLS: `mesh` mode, and standalone (decision 36); mounted from a
    /// Secret. None: no caller is trusted that way.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ui_token_file: Option<PathBuf>,
    /// The port serving this deployment's outbox and inbox to `schedr-postman` alone (decision
    /// note 58), built as `ui_port` is: in `[tls] mode = "app"` over mTLS (its certificate must
    /// name `[tls] postman_name`); in `mesh` mode only with `mailbox_port_in_mesh`. Elsewhere
    /// the postman proves itself by `mailbox_token_file`, on this port.
    pub mailbox_port: u16,
    /// In `[tls] mode = "mesh"`: serve `mailbox_port` in plain HTTP, trusting the mesh to let
    /// only `schedr-postman` reach it (an `AuthorizationPolicy` admitting only its account).
    /// Nothing in schedr guards that port then: whoever reaches it could send and take this
    /// deployment's messages.
    pub mailbox_port_in_mesh: bool,
    /// A file holding the token `schedr-postman` presents (`X-Schedr-Postman-Token`) on
    /// `mailbox_port` where there is no mTLS: `mesh` mode without `mailbox_port_in_mesh`, and
    /// standalone; mounted from a Secret. None there: the port isn't served.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mailbox_token_file: Option<PathBuf>,
    /// How long a whole request to a worker may take, to fetch a task's log. Raise it when
    /// large logs come slowly; a user waits this long at most for a worker that hangs.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub worker_request_timeout: Duration,
    /// How long a connection test may take when the request doesn't say. Raise it for
    /// connections slow to open; `schedr connections test --timeout` sets it for one test.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub connection_test_timeout: Duration,
    /// `[webserver.auth]`: who the user is.
    pub auth: AuthSection,
}

impl WebserverSection {
    /// Where the REST API listens: `api_bind`, else `bind`, on `port`.
    #[must_use]
    pub fn api_address(&self) -> std::net::SocketAddr {
        std::net::SocketAddr::new(self.api_bind.unwrap_or(self.bind), self.port)
    }

    /// Where `ui_port` listens: `ui_bind`, else `bind`.
    #[must_use]
    pub fn ui_address(&self) -> std::net::SocketAddr {
        std::net::SocketAddr::new(self.ui_bind.unwrap_or(self.bind), self.ui_port)
    }

    /// Where `mailbox_port` listens: `mailbox_bind`, else `bind`.
    #[must_use]
    pub fn mailbox_address(&self) -> std::net::SocketAddr {
        std::net::SocketAddr::new(self.mailbox_bind.unwrap_or(self.bind), self.mailbox_port)
    }
}

impl Default for WebserverSection {
    /// All interfaces, port 8080, live pages refreshed every 15 s when changes can't be
    /// followed.
    fn default() -> Self {
        Self {
            bind: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            api_bind: None,
            ui_bind: None,
            mailbox_bind: None,
            port: 8080,
            worker_request_timeout: Duration::from_secs(30),
            connection_test_timeout: Duration::from_mins(1),
            ui_port: 8083,
            ui_port_in_mesh: false,
            ui_token_file: None,
            mailbox_port: 8084,
            mailbox_port_in_mesh: false,
            mailbox_token_file: None,
            auth: AuthSection::default(),
        }
    }
}

/// `[ui]`: the web UI. `schedr ui` is a role of its own that talks only to webservers' REST
/// APIs, one per deployment in `deployments` (one the common case); `schedr standalone` serves
/// the UI too, next to its API, over its own deployment (`deployments` is not used there).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct UiSection {
    /// The address `schedr ui` listens on (all interfaces by default).
    pub bind: IpAddr,
    /// The HTTP port of `schedr ui`.
    pub port: u16,
    /// The deployments `schedr ui` shows, in this order: each a name (shown, and in the UI's
    /// URLs) and its webserver's URL.
    pub deployments: Vec<UiDeployment>,
    /// The postmen `schedr ui` shows instead, as the federated postman UI (decision note 97):
    /// each a name and its view port's URL; its one page their map. A UI lists postmen or
    /// deployments, never both.
    pub postmen: Vec<UiPostman>,
    /// The documentation site served at `/docs` (the image's); served only when the directory
    /// exists, `""` for none.
    pub docs_dir: PathBuf,
    /// `[ui.auth]`: who the person using the UI is (as `[webserver.auth]`).
    pub auth: AuthSection,
}

impl Default for UiSection {
    /// All interfaces, port 8082, no deployments, the image's documentation.
    fn default() -> Self {
        Self {
            bind: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            port: 8082,
            deployments: Vec::new(),
            postmen: Vec::new(),
            docs_dir: PathBuf::from("/usr/share/schedr/docs"),
            auth: AuthSection::default(),
        }
    }
}

/// A postman the federated postman UI shows (`[[ui.postmen]]`, decision note 97).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UiPostman {
    /// Its name: letters, digits, `-` and `_`, shown while it doesn't answer.
    pub name: String,
    /// Its view port's URL, e.g. `http://acme-postman.messaging.svc:8085`; with `https://`,
    /// over mTLS (this role's `[tls]` certificate, named `[tls] ui_name` for the postman).
    pub url: String,
    /// A file holding the token this UI presents to it (its `[postman] view_token_file`'s),
    /// where there is no mTLS.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_file: Option<PathBuf>,
}

/// A deployment `schedr ui` shows (`[[ui.deployments]]`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UiDeployment {
    /// Its name: letters, digits, `-` and `_` (it is in the UI's URLs).
    pub name: String,
    /// Its webserver's URL, e.g. `http://schedr-webserver.etl.svc:8080`; with
    /// `https://`, its `[webserver] ui_port` over mTLS (this role's `[tls]` certificate).
    pub url: String,
    /// A file holding the token this UI presents to it (its `[webserver] ui_token_file`'s),
    /// where there is no mTLS: a webserver in `mesh` mode, a standalone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_file: Option<PathBuf>,
}

/// `[webserver.auth]` and `[ui.auth]`: who the user is (see archive/PROJECT.md, Authentication: as
/// little as possible in schedr). The name is recorded on commands, never used to allow or
/// deny anything; there are no roles.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct AuthSection {
    /// How the user is known.
    pub mode: AuthMode,
    /// `none`: a header naming the user, recorded if present (e.g. `x-forwarded-user`, set
    /// by a mesh from its token); `proxy_header`: the header the SSO proxy sets, required
    /// (`x-forwarded-user` when not set).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub identity_header: Option<String>,
    /// `basic`: a file of `name:bcrypt-hash` lines (mounted from a Secret; never in the
    /// configuration itself).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub users_file: Option<PathBuf>,
    /// `basic` beyond a loopback address: TLS is ended by a proxy in front (passwords would
    /// otherwise cross the network in the clear: refused without it).
    pub behind_tls_proxy: bool,
    /// `proxy_header` beyond a loopback address: everything reaching it comes through the
    /// proxy (anything reaching it around the proxy could name any user: refused without it).
    pub allow_remote: bool,
}

/// `[webserver.auth] mode`, `[ui.auth] mode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AuthMode {
    /// Whoever reaches it: access is decided in front (a mesh, the namespace).
    #[default]
    None,
    /// An SSO proxy in front logs users in and names them in a header.
    ProxyHeader,
    /// HTTP Basic against `users_file`.
    Basic,
}
