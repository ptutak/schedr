//! `[grpc]` and `[tls]`.

use super::{
    Deserialize, Duration, DurationText, JsonSchema, PathBuf, Serialize, SizeText,
    deserialize_duration, deserialize_size, serialize_duration, serialize_size,
};

/// `[tls] mode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum TlsMode {
    /// schedr's own mTLS on every internal link.
    #[default]
    App,
    /// Plain traffic: a service mesh (e.g. Istio) provides mTLS between the pods.
    Mesh,
}

/// `[grpc]`: the link between the master and its workers. Set the same on both: each end reads
/// its own.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct GrpcSection {
    /// The largest message either end takes from the other: a root's parse upload (every DAG it
    /// defines, in one message) or a `Finished` with its output, to the master; an assignment
    /// carrying another DAG's run result (`wait_for=`), to a worker. A larger upload is refused
    /// and the worker logs it; a larger message on the stream ends it; a run result too big for
    /// it fails the call that would carry it. From 4 MiB (gRPC's default) to 1 GiB.
    #[serde(
        deserialize_with = "deserialize_size",
        serialize_with = "serialize_size"
    )]
    #[schemars(with = "SizeText")]
    pub max_message_size: u64,
}

impl Default for GrpcSection {
    fn default() -> Self {
        Self {
            max_message_size: 64 * 1024 * 1024,
        }
    }
}

/// `[tls]`: certificates are PEM files (mounted from Kubernetes Secrets), read again when they
/// change.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct TlsSection {
    /// Whether schedr does mTLS itself (`app`) or leaves it to a mesh (`mesh`).
    pub mode: TlsMode,
    /// The CA certificates peers' certificates must be signed by.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ca: Option<PathBuf>,
    /// This role's certificate (chain).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cert: Option<PathBuf>,
    /// This role's private key.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<PathBuf>,
    /// The name the webserver expects in workers' certificates, whatever address it reaches
    /// them at.
    pub worker_name: String,
    /// What the master checks a worker's certificate names (decision 520): `role`, the worker
    /// name alone (so another role's certificate can't connect as a worker); `certificate`,
    /// also its worker ID, as `<id>.<worker_name>`, so one worker's certificate can't act as
    /// another (a certificate per worker, e.g. from cert-manager's CSI driver). `app` mode only.
    pub worker_identity: WorkerIdentity,
    /// The name a webserver expects in `schedr ui`'s certificate on its `[webserver] ui_port`
    /// (decision 36: only a caller so proven may pass a user's name on).
    pub ui_name: String,
    /// The name a webserver expects in `schedr-postman`'s certificate on its
    /// `[webserver] mailbox_port` (decision note 58): only a caller so proven sends and takes
    /// the deployment's messages there.
    pub postman_name: String,
    /// How often the files are read again for a change.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub reload_interval: Duration,
}

impl Default for TlsSection {
    /// `app` mode, no files yet, workers named `schedr-worker`, the UI `schedr-ui`, the postman
    /// `schedr-postman`, files read every 30 s, 10 s for a handshake.
    fn default() -> Self {
        Self {
            mode: TlsMode::App,
            ca: None,
            cert: None,
            key: None,
            worker_name: "schedr-worker".to_owned(),
            worker_identity: WorkerIdentity::Role,
            ui_name: "schedr-ui".to_owned(),
            postman_name: "schedr-postman".to_owned(),
            reload_interval: Duration::from_secs(30),
        }
    }
}

/// `[tls] worker_identity` (decision 520).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum WorkerIdentity {
    /// A worker's certificate names `[tls] worker_name`: any worker's is any worker.
    #[default]
    Role,
    /// It also names its worker ID, `<id>.<worker_name>`, checked at every call naming one.
    Certificate,
}
