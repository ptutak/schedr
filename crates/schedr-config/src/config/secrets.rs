//! `[secret_storage]`: the backends and Vault.

use super::{
    BTreeMap, Deserialize, Duration, DurationText, JsonSchema, PathBuf, Serialize,
    deserialize_duration, serialize_duration,
};

/// `[secret_storage]`: where a worker's tasks get their secrets (only workers fetch them; see
/// archive/PROJECT.md, Secret storage). Each storage is a table of its own, named by its key
/// (`[secret_storage.vault]`); standalone always has the `db` storage besides them.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default)]
pub struct SecretStorageSection {
    /// The storage `secrets['...']` means: one configured below, or `db` in standalone. Unset:
    /// the only storage configured, else `db` in standalone (none on a worker).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
    /// Values shorter than this many characters aren't masked in logs and outputs (masking
    /// `1` would mangle them); the task's log says which.
    pub min_mask_length: usize,
    /// The storages, by name.
    #[serde(flatten)]
    pub storages: BTreeMap<String, SecretStorageConfig>,
}

impl Default for SecretStorageSection {
    /// No storages, values from 5 characters masked.
    fn default() -> Self {
        Self {
            default: None,
            min_mask_length: 5,
            storages: BTreeMap::new(),
        }
    }
}

/// A secret storage's kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SecretStorageType {
    /// The `secrets` table of schedr's database, encrypted under `SCHEDR_SECRET_KEY`:
    /// standalone's, or on a worker given `[database] url` and the key (unsafe, for a lab:
    /// any task on it can read every secret; decision 511).
    Db,
    /// Vault's KV v2 (`HashiCorp` Vault).
    Vault,
}

/// `[secret_storage.<name>]`: one secret storage. Its `Debug` hides the token.
#[derive(Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SecretStorageConfig {
    /// Its kind: `db` or `vault`.
    #[serde(rename = "type")]
    pub kind: SecretStorageType,
    /// Vault's address, e.g. `https://vault.example.com:8200` (`vault`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
    /// The KV v2 mount (`vault`; default `secret`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mount: Option<String>,
    /// The Vault Enterprise namespace (`vault`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    /// A PEM file of the CA certificates Vault's certificate is checked against, instead of
    /// the system's (`vault`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert: Option<PathBuf>,
    /// How the agent logs in to Vault (`vault`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<VaultAuthConfig>,
    /// The Vault token for `auth = { method = "token" }` without a `token_file`: only from
    /// `SCHEDR_CONFIG__SECRET_STORAGE__<NAME>__TOKEN`, never the file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    /// How long one request to Vault may take (`vault`). Raise it for a slow or distant Vault;
    /// a task reading a secret waits this long at most for one that hangs.
    #[serde(
        default = "default_vault_request_timeout",
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub request_timeout: Duration,
    /// How long connecting to Vault may take (`vault`). Raise it on a slow network.
    #[serde(
        default = "default_vault_connect_timeout",
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub connect_timeout: Duration,
    /// How long a fetched value is kept in the agent's memory (never on disk); `0s` fetches
    /// every time.
    #[serde(
        default = "default_cache_ttl",
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub cache_ttl: Duration,
    /// Path prefixes whose values aren't masked (e.g. `["variables/"]`: settings, not
    /// credentials).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unmasked_prefixes: Vec<String>,
}

impl std::fmt::Debug for SecretStorageConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecretStorageConfig")
            .field("kind", &self.kind)
            .field("address", &self.address)
            .field("mount", &self.mount)
            .field("namespace", &self.namespace)
            .field("ca_cert", &self.ca_cert)
            .field("auth", &self.auth)
            .field("token", &self.token.as_ref().map(|_| crate::masked::MASK))
            .field("request_timeout", &self.request_timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("cache_ttl", &self.cache_ttl)
            .field("unmasked_prefixes", &self.unmasked_prefixes)
            .finish()
    }
}

/// How the agent logs in to Vault.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum VaultAuthMethod {
    /// A token from `token_file` (Vault Agent's sink), read again when it ends or is refused; or
    /// from the environment (`SCHEDR_CONFIG__SECRET_STORAGE__<NAME>__TOKEN`), which nothing
    /// replaces: local development.
    Token,
    /// Vault's `AppRole` auth method, for a machine outside Kubernetes.
    AppRole,
    /// Vault's Kubernetes auth method, with the pod's service-account token.
    Kubernetes,
}

/// `auth = { ... }` of a Vault storage.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct VaultAuthConfig {
    /// `token`, `app_role` or `kubernetes`.
    pub method: VaultAuthMethod,
    /// The Vault role (`kubernetes`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// The auth method's mount (`kubernetes`, by default `kubernetes`; `app_role`, by default
    /// `approle`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mount: Option<String>,
    /// The file holding the token: Vault's (`token`), or the service account's (`kubernetes`,
    /// by default `/var/run/secrets/kubernetes.io/serviceaccount/token`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_file: Option<PathBuf>,
    /// The `AppRole`'s role ID (`app_role`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_id: Option<String>,
    /// The file holding the `AppRole`'s secret ID, read at each login (`app_role`). The secret ID
    /// itself is never written here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_id_file: Option<PathBuf>,
}

pub(super) const fn default_vault_request_timeout() -> Duration {
    Duration::from_secs(30)
}

pub(super) const fn default_vault_connect_timeout() -> Duration {
    Duration::from_secs(10)
}

pub(super) const fn default_cache_ttl() -> Duration {
    Duration::from_secs(60)
}
