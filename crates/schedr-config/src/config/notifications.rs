//! `[notifications]`: channels and SMTP.

use super::{
    BTreeMap, Deserialize, Duration, DurationText, JsonSchema, PathBuf, Serialize,
    deserialize_duration, serialize_duration,
};

/// `[notifications]`: messages the master sends to channels when runs and tasks end, and
/// those tasks send themselves (decisions 408-429).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct NotificationsSection {
    /// The UI's address (`https://schedr.example.com`), the base of the links in messages;
    /// none: messages carry no links.
    pub ui_url: Option<String>,
    /// The events a channel named without events is told of (`RUN_FAILED`, ...).
    pub default_events: Vec<String>,
    /// How long the master keeps retrying a notification it can't deliver; then it is logged
    /// as an error, counted and dropped.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub give_up_after: Duration,
    /// The limit for one delivery (a POST); past it, the delivery failed and is retried.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub timeout: Duration,
    /// The most notifications one task attempt may send itself (`send`); past it, `send`
    /// fails. At least 1.
    pub max_per_attempt: u32,
    /// The URLs a DAG's own webhook (`WebhookChannel`) may post to: its URL must start with
    /// one of them (`https://relay.example.com/`); empty: DAGs define none (decision 425).
    pub dag_urls: Vec<String>,
    /// A PEM file of CAs trusted for notifications besides the system's (a private CA, such
    /// as `OpenShift`'s service CA).
    pub ca_file: Option<PathBuf>,
    /// The server's channels, by name (`[notifications.channels.ops-slack]`): open to every
    /// DAG by its name.
    pub channels: BTreeMap<String, ChannelConfig>,
    /// `[notifications.smtp]`: the mail server every email channel sends through.
    pub smtp: SmtpSection,
}

/// `[notifications.smtp]`: the mail server email channels send through (decisions 411, 426).
#[derive(Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct SmtpSection {
    /// The server's host; none: no email channel can be configured.
    pub host: Option<String>,
    /// Its port: 587 (submission, STARTTLS) by default; 465 for `tls = "tls"`.
    pub port: u16,
    /// How the connection is secured: `starttls` (upgrade, required), `tls` (TLS from the
    /// start) or `none` (plain text: a local relay only).
    pub tls: SmtpTls,
    /// The user to log in as; none: no login.
    pub username: Option<String>,
    /// Its password: only from `SCHEDR_CONFIG__NOTIFICATIONS__SMTP__PASSWORD`, never the
    /// file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    /// The sender (`schedr <schedr@example.com>`).
    pub from: Option<String>,
}

impl std::fmt::Debug for ChannelConfig {
    /// Without its URL, which may be a capability (Slack's), or its body (B206).
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChannelConfig")
            .field("kind", &self.kind)
            .field("url", &self.url.as_ref().map(|_| "****"))
            .field("headers_env", &self.headers_env)
            .field("body", &self.body.as_ref().map(|_| "****"))
            .field("to", &self.to)
            .finish()
    }
}

impl std::fmt::Debug for SmtpSection {
    /// Without the password (Codex's review of M4.13b).
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SmtpSection")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("tls", &self.tls)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "****"))
            .field("from", &self.from)
            .finish()
    }
}

impl Default for SmtpSection {
    /// No server; port 587 with STARTTLS.
    fn default() -> Self {
        Self {
            host: None,
            port: 587,
            tls: SmtpTls::Starttls,
            username: None,
            password: None,
            from: None,
        }
    }
}

/// How an SMTP connection is secured.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SmtpTls {
    /// A plain connection upgraded with STARTTLS, which the server must offer.
    Starttls,
    /// TLS from the start (port 465).
    Tls,
    /// No TLS: for a relay on the same host or network only.
    None,
}

impl Default for NotificationsSection {
    /// No links, `RUN_FAILED`, giving up after 24 h, 10 s a delivery, 100 sends an attempt,
    /// no DAG webhooks, no channels.
    fn default() -> Self {
        Self {
            ui_url: None,
            default_events: vec!["RUN_FAILED".to_owned()],
            give_up_after: Duration::from_hours(24),
            timeout: Duration::from_secs(10),
            max_per_attempt: 100,
            dag_urls: Vec::new(),
            ca_file: None,
            channels: BTreeMap::new(),
            smtp: SmtpSection::default(),
        }
    }
}

/// A server channel (`[notifications.channels.<name>]`, decision 424): its `type`, and the keys
/// that type takes (the master refuses another type's).
#[derive(Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ChannelConfig {
    /// `webhook` (an HTTP POST of JSON) or `email`.
    #[serde(rename = "type")]
    pub kind: ChannelKind,
    /// A webhook's URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// A webhook's headers whose values are read from environment variables, header to
    /// variable (`{ Authorization = "OPS_HOOK_TOKEN" }`); a secret is never written in the file.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers_env: BTreeMap<String, String>,
    /// A webhook's JSON, with `{name}` placeholders in its strings (`{{` for a brace); none:
    /// schedr's fixed JSON.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<serde_json::Map<String, serde_json::Value>>")]
    pub body: Option<serde_json::Value>,
    /// An email channel's recipients.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub to: Vec<String>,
}

/// A server channel's type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ChannelKind {
    /// An HTTP POST of JSON (decisions 412, 417, 427).
    Webhook,
    /// An email, through `[notifications.smtp]` (decision 426).
    Email,
}
