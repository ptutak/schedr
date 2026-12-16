//! `[events]`, `[messages]`, `[postman]` and `[parcels]`.

use super::{
    BTreeMap, Deserialize, Duration, DurationText, IpAddr, JsonSchema, PathBuf, Serialize,
    SizeText, deserialize_duration, deserialize_size, serialize_duration, serialize_size,
};

/// `[events]`: events posted through the API (`POST /api/v1/events`, decision 354).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct EventsSection {
    /// The largest event's data, as JSON; a bigger one is refused (`413`).
    #[serde(
        deserialize_with = "deserialize_size",
        serialize_with = "serialize_size"
    )]
    #[schemars(with = "SizeText")]
    pub max_size: u64,
}

impl Default for EventsSection {
    fn default() -> Self {
        Self {
            max_size: 1024 * 1024,
        }
    }
}

/// `[messages]`: this deployment's messages to others (decision 543), through
/// `schedr-postman`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct MessagesSection {
    /// The name this deployment sends under (decision note 57): the postman stamps it on what it
    /// takes from this outbox, and other deployments' DAGs accept senders by it
    /// (`messages="prod-eu"`). ASCII letters, digits, `-` and `_`. Unset, this deployment sends
    /// no messages (a send is refused naming this key) and still receives.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sender: Option<String>,
    /// The most messages the outbox holds waiting for a postman (decision note 67): past it a
    /// send is refused (`429`), nothing queued dropped.
    pub outbox_max: u64,
    /// How long a message waits in the outbox for a postman at most; older ones are deleted.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub outbox_max_age: Duration,
    /// The most messages the inbox keeps of one event name from one sender (decision note 58;
    /// every unverified sender counted as one): past it the oldest go, counted and warned about.
    pub inbox_per_sender: u64,
    /// How long the inbox keeps a message delivered at most; older ones are deleted, as events
    /// posted here are by `[retention] events`, whichever comes first.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub inbox_max_age: Duration,
}

/// `[postman]`: what `schedr-postman` carries between which deployments (decision note 80).
/// Other roles read the same file and ignore it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct PostmanSection {
    /// This postman's name, shared by its copies: each copy takes a deployment's outbox under
    /// it (decision note 80). ASCII letters, digits, `-` and `_`. Required by `schedr-postman`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// The federation this postman serves (decision note 57): stamped on every message it
    /// delivers, `own` where a deployment is of it. Required by `schedr-postman`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub federation: Option<String>,
    /// Its Ed25519 private key, a PKCS#8 PEM file only its owner reads (`schedr-postman keys
    /// new`, or `openssl genpkey -algorithm ed25519`): what it publishes on a bus is signed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_file: Option<PathBuf>,
    /// After this many deliveries in a row a deployment refuses, it is left out of destinations
    /// and tried again with a backoff (decision note 70); 0 at the first, -1 never.
    pub refusals_before_out: i64,
    /// The deployments it carries messages between: each one's outbox is fetched, and what its
    /// DAGs take delivered to its inbox.
    pub deployments: Vec<PostmanDeployment>,
    /// The other federations' postmen it trusts, by their public keys (decision note 57).
    pub peers: Vec<PostmanPeer>,
    /// The buses it publishes its federation's messages on and reads other federations' from
    /// (decision notes 58, 86): either, both or none.
    pub buses: Vec<PostmanBus>,
    /// The port serving its view, read-only, to the federated postman UI (`schedr ui` with
    /// `[[ui.postmen]]`, decision note 97), proven as the mailbox port is: in `[tls] mode =
    /// "app"` over mTLS, by the UI's certificate naming `[tls] ui_name` (without this postman's
    /// certificate, not served); in a mesh by `view_token_file`, else not served.
    pub view_port: u16,
    /// The address `view_port` listens on (all interfaces by default, as in a pod behind its
    /// Service; 127.0.0.1 keeps it to this machine).
    pub bind: IpAddr,
    /// A file holding the token `schedr ui` presents (`X-Schedr-Ui-Token`) on `view_port` in
    /// a mesh (`[tls] mode = "mesh"`; refused in `app` mode); mounted from a Secret.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub view_token_file: Option<PathBuf>,
}

impl Default for PostmanSection {
    /// No id, federation or key; a deployment left out after 3 refusals in a row; none to
    /// carry between, no peers; its view on 8085, served only with a proof.
    fn default() -> Self {
        Self {
            id: None,
            federation: None,
            key_file: None,
            refusals_before_out: 3,
            deployments: Vec::new(),
            peers: Vec::new(),
            buses: Vec::new(),
            view_port: 8085,
            bind: IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
            view_token_file: None,
        }
    }
}

/// `[[postman.deployments]]`: a deployment the postman carries messages for.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PostmanDeployment {
    /// Its name in the postman's logs and metrics, unique among them.
    pub name: String,
    /// Its mailbox port's URL (`[webserver] mailbox_port`): `https://` with the postman's
    /// certificate from `[tls]` in app mode, `http://` in a mesh or with a token.
    pub url: String,
    /// A file holding the token its mailbox port takes (`[webserver] mailbox_token_file`),
    /// sent as `X-Schedr-Postman-Token`; unset, the certificate or the mesh proves the postman.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_file: Option<PathBuf>,
}

/// `[[postman.buses]]`: a bus between federations (decision notes 58, 59, 86).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PostmanBus {
    /// Its name in the postman's logs and metrics, unique among them.
    pub name: String,
    /// Which bus: its settings are the table of the same name.
    pub kind: BusKind,
    /// What every topic (Kafka) or routing key (RabbitMQ) starts with, so schedr's share a
    /// broker with others (decision note 59).
    #[serde(default = "default_bus_prefix")]
    pub prefix: String,
    /// `kind = "kafka"`: librdkafka's own properties, passed through as they are
    /// (`bootstrap.servers`, `security.protocol`, `sasl.*`, `ssl.*`). A secret comes from a
    /// file: `<property>_file` (e.g. `sasl.password_file`) is read at start into `<property>`;
    /// a password or secret written here is refused.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub kafka: BTreeMap<String, String>,
    /// `kind = "rabbitmq"`: where its broker is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rabbitmq: Option<RabbitMqBus>,
}

/// `PostmanBus::prefix`'s default.
pub(super) fn default_bus_prefix() -> String {
    "schedr-".to_owned()
}

/// A bus's kind (decision note 58).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum BusKind {
    /// Kafka, through librdkafka: a topic per name's first segment.
    Kafka,
    /// RabbitMQ: one exchange, the prefixed name the routing key.
    Rabbitmq,
}

/// `[postman.buses.rabbitmq]`: the broker of a RabbitMQ bus.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RabbitMqBus {
    /// Its AMQP URL, `amqp://user@host:5672/vhost` or `amqps://...` (TLS), without a password.
    pub url: String,
    /// A file holding the user's password, read at start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_file: Option<PathBuf>,
}

/// `[[postman.peers]]`: another federation's postman, trusted by its keys.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PostmanPeer {
    /// Its federation's name, the only federation its keys sign as (decision note 108):
    /// anything they sign as another is unverified. Unique among the peers.
    pub name: String,
    /// Its Ed25519 public keys, base64 as `schedr-postman keys new` prints them: one or more,
    /// so a key can be rotated (decision note 57).
    pub keys: Vec<String>,
}

impl Default for MessagesSection {
    /// No sender name (nothing sent), 100,000 messages waiting at most, for 7 days at most;
    /// 10,000 messages of a name from one sender kept, for 7 days at most.
    fn default() -> Self {
        Self {
            sender: None,
            outbox_max: 100_000,
            outbox_max_age: Duration::from_hours(7 * 24),
            inbox_per_sender: 10_000,
            inbox_max_age: Duration::from_hours(7 * 24),
        }
    }
}

/// `[parcels]`: Parcels between deployments (decision 549), addressed to one depot of one
/// deployment, confirmed and resent until their sender knows.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct ParcelsSection {
    /// How many times a Parcel taken by a run that failed comes back unread before it is
    /// dropped, its sender told `expired` (decision 549): one that always fails its run can't
    /// start runs forever. At least 1.
    pub max_returns: u32,
    /// The most Parcels a depot holds of one sender, unread and held: past it a new one is
    /// refused with a `full` hint and comes again with its sender's next repeat, none pushed
    /// out (decision 549).
    pub depot_per_sender: u64,
    /// The most Parcels the outbox keeps repeating, none past its deadline counted (decision
    /// note 105): past it a Parcel send is refused (`429`), nothing dropped. Messages keep their
    /// own `[messages] outbox_max`, so Parcels piling up for an unreachable federation never
    /// block them.
    pub outbox_max: u64,
    /// The furthest a received Parcel's deadline may lie from its arrival (decision note 109):
    /// one later is answered `not here` (`too_far`) and never stored, so what a deployment keeps
    /// of a sender (until that deadline) is bounded. A clock-skew margin of 1 h is allowed
    /// beyond it.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub longest_wait: Duration,
    /// Addresses by a name of this deployment's own, so a DAG sends to `Contact("billing")` in
    /// each environment alike: `billing = "acme-eu/prod-eu"` (decision 549).
    pub contacts: std::collections::BTreeMap<String, String>,
}

impl Default for ParcelsSection {
    /// 3 returns, 10,000 Parcels of a sender per depot and DAG, 100,000 repeating, deadlines up
    /// to 7 days ahead, no contacts.
    fn default() -> Self {
        Self {
            max_returns: 3,
            depot_per_sender: 10_000,
            outbox_max: 100_000,
            longest_wait: Duration::from_hours(7 * 24),
            contacts: std::collections::BTreeMap::new(),
        }
    }
}

/// Why a sender name or a postman's ID isn't one (decision note 57): `federation/sender` is how
/// the pair is written, so each takes ASCII letters, digits, `-` and `_` only.
///
/// # Errors
///
/// A message naming `key`, the value and what it may hold.
pub fn check_message_name(key: &str, name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err(format!(
            "{key} is empty: ASCII letters, digits, `-` and `_`"
        ));
    }
    if let Some(ch) = name
        .chars()
        .find(|c| !(c.is_ascii_alphanumeric() || *c == '-' || *c == '_'))
    {
        return Err(format!(
            "{key} `{name}` contains `{ch}`: ASCII letters, digits, `-` and `_` only"
        ));
    }
    // One cap for every name of a message, here (agy's second review of M5.4d: the postman's
    // were capped, a sender's and a delivery's federation weren't).
    if name.len() > MESSAGE_NAME_MOST {
        return Err(format!(
            "{key} is {} characters: at most {MESSAGE_NAME_MOST}",
            name.len()
        ));
    }
    Ok(())
}

/// Why `address` isn't a deployment's address, `federation/sender` (decision 549): each part a
/// name as [`check_message_name`] has it, no wildcard.
///
/// # Errors
///
/// A message naming `key`, the value and what it may hold.
pub fn check_address(key: &str, address: &str) -> Result<(), String> {
    let Some((federation, sender)) = address.split_once('/') else {
        return Err(format!(
            "{key} is `{address}`: an address is `federation/sender`, e.g. `acme-eu/prod-eu`"
        ));
    };
    check_message_name(&format!("{key}'s federation"), federation)?;
    check_message_name(&format!("{key}'s sender"), sender)
}

/// The most characters of a sender's, a federation's or a postman's name.
pub const MESSAGE_NAME_MOST: usize = 200;
