//! `schedr-postman` (decision 543, decision notes 78 to 80): carries messages between the
//! deployments of its federation. It keeps no database: each round it fetches every outbox
//! (copies of one postman splitting them by a lease each), computes each message's
//! destinations from what every deployment listens to, delivers, and acks what every
//! destination took. The `schedr-postman` binary of the `schedr` crate runs it.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use schedr_config::config::{BusKind, Config, PostmanBus};

pub mod bus;
pub mod http;
#[cfg(feature = "kafka")]
pub mod kafka;
pub mod keys;
pub mod metrics;
#[cfg(feature = "rabbitmq")]
pub mod rabbitmq;
pub mod report;
pub mod round;
pub mod seen;
pub mod view;

pub use round::{Carry, Mailbox, Postman, Settings, Target, Turned};

/// What keeps `schedr-postman` from starting, naming the key to set or the file to fix.
#[derive(Debug, thiserror::Error)]
pub enum StartError {
    /// Something `[postman]` must say.
    #[error("{0}")]
    Config(String),
    /// A file it names can't be used.
    #[error("{0}")]
    File(String),
    /// Its key.
    #[error(transparent)]
    Key(#[from] keys::KeyError),
}

/// What a postman needs from the configuration, checked: its id, federation, deployments
/// (their tokens read), its key if it has one, and its peers' keys.
#[derive(Debug)]
pub struct Plan {
    /// `[postman] id`.
    pub id: String,
    /// How it works.
    pub settings: Settings,
    /// The deployments it serves.
    pub targets: Vec<Target>,
    /// The longest wait after a round that moved nothing.
    pub round: Duration,
    /// How often an idle postman looks at what its buses received.
    pub peek: Duration,
    /// Its key pair, when `[postman] key_file` is set.
    pub keys: Option<keys::Keys>,
    /// The other federations' postmen it trusts.
    pub peers: Vec<bus::Peer>,
    /// Its buses, their secrets read.
    pub buses: Vec<BusPlan>,
    /// The most messages read from one bus that wait, and read in a round.
    pub bus_most: (usize, usize),
    /// The longest a bus call may take (`POSTMAN__BUS_TIMEOUT`), and how long a Kafka bus may
    /// read nothing of what waits for it before it makes new clients (`POSTMAN__KAFKA_STALL`,
    /// B337).
    pub bus_timing: (Duration, Duration),
    /// Its report's longest period, its buses as the report says them, and the most names it
    /// counts apart (decision notes 94 and 95).
    pub reporting: (Duration, Vec<schedr_api::messages::BusReport>, usize),
}

/// A bus as the postman will open it (`[[postman.buses]]`, its secrets read).
#[derive(PartialEq, Eq)]
pub struct BusPlan {
    /// Its name.
    pub name: String,
    /// What every topic or routing key starts with.
    pub prefix: String,
    /// Its consumer group (Kafka) or queue (RabbitMQ): `<prefix><federation>.<postman id>`,
    /// shared by the postman's copies.
    pub reader: String,
    /// Its broker.
    pub broker: Broker,
}

/// A bus's broker and how to reach it.
#[derive(PartialEq, Eq)]
pub enum Broker {
    /// Kafka: librdkafka's properties, secrets read in.
    Kafka(BTreeMap<String, String>),
    /// RabbitMQ: its URL and password.
    Rabbitmq(String, Option<String>),
}

impl std::fmt::Debug for BusPlan {
    /// Secrets never shown: Kafka's properties by name only.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let broker = match &self.broker {
            Broker::Kafka(properties) => {
                format!("kafka {:?}", properties.keys().collect::<Vec<_>>())
            }
            Broker::Rabbitmq(url, _) => format!("rabbitmq {url}"),
        };
        f.debug_struct("BusPlan")
            .field("name", &self.name)
            .field("prefix", &self.prefix)
            .field("reader", &self.reader)
            .field("broker", &broker)
            .finish()
    }
}

/// A bus opened, of either kind.
#[derive(Debug)]
pub enum Driver {
    /// Kafka.
    #[cfg(feature = "kafka")]
    Kafka(Box<kafka::KafkaBus>),
    /// RabbitMQ.
    #[cfg(feature = "rabbitmq")]
    Rabbitmq(Box<rabbitmq::RabbitBus>),
    /// Never made: keeps the type whole in a build with neither driver.
    #[doc(hidden)]
    Never(std::convert::Infallible),
}

/// Calls `$call` on whichever driver `$self` is.
macro_rules! on_driver {
    ($self:expr, $bus:ident => $call:expr) => {
        match $self {
            #[cfg(feature = "kafka")]
            Driver::Kafka($bus) => $call,
            #[cfg(feature = "rabbitmq")]
            Driver::Rabbitmq($bus) => $call,
            Driver::Never(never) => match *never {},
        }
    };
}

#[cfg_attr(
    not(any(feature = "kafka", feature = "rabbitmq")),
    expect(
        unused_variables,
        clippy::unused_async_trait_impl,
        reason = "a build with neither driver never calls one"
    )
)]
impl bus::Bus for Driver {
    fn prefix(&self) -> &str {
        on_driver!(self, b => b.prefix())
    }
    fn topic(&self, name: &str) -> String {
        on_driver!(self, b => b.topic(name))
    }
    async fn listen(
        &self,
        listened: &std::collections::BTreeSet<String>,
        parcels: Option<&str>,
    ) -> Result<(), String> {
        on_driver!(self, b => b.listen(listened, parcels).await)
    }
    async fn publish(
        &self,
        topic: &str,
        key: &str,
        envelope: &bus::Envelope,
    ) -> Result<bus::Published, String> {
        on_driver!(self, b => b.publish(topic, key, envelope).await)
    }
    async fn publish_many(
        &self,
        items: &[bus::Publish<'_>],
    ) -> Vec<Result<bus::Published, String>> {
        on_driver!(self, b => b.publish_many(items).await)
    }
    async fn read(&self, most: usize) -> Result<Vec<bus::Received>, String> {
        on_driver!(self, b => b.read(most).await)
    }
    fn received(&self, most: usize) -> Vec<bus::Received> {
        on_driver!(self, b => b.received(most))
    }
    async fn done(&self, handles: &[u64]) -> Result<(), String> {
        on_driver!(self, b => b.done(handles).await)
    }
}

impl BusPlan {
    /// The bus opened (Kafka's clients made, RabbitMQ connected on first use).
    ///
    /// # Errors
    ///
    /// [`StartError::Config`] saying what librdkafka or the URL refused, or that this build has
    /// no such driver.
    pub fn open(
        &self,
        waiting_most: usize,
        (timeout, stall): (Duration, Duration),
    ) -> Result<Driver, StartError> {
        let refused =
            |e: String| StartError::Config(format!("[[postman.buses]] `{}`: {e}", self.name));
        #[cfg(not(feature = "rabbitmq"))]
        let _ = waiting_most;
        #[cfg(not(feature = "kafka"))]
        let _ = stall;
        match &self.broker {
            #[cfg(feature = "kafka")]
            Broker::Kafka(properties) => {
                kafka::KafkaBus::new(properties, &self.prefix, &self.reader, timeout)
                    .map(|bus| bus.stalled_after(stall))
                    .map(|bus| Driver::Kafka(Box::new(bus)))
                    .map_err(refused)
            }
            #[cfg(feature = "rabbitmq")]
            Broker::Rabbitmq(url, password) => rabbitmq::RabbitBus::new(
                url,
                password.clone(),
                &self.prefix,
                &self.reader,
                waiting_most,
                timeout,
            )
            .map(|bus| Driver::Rabbitmq(Box::new(bus)))
            .map_err(refused),
            #[allow(
                unreachable_patterns,
                reason = "a build with both drivers has none left"
            )]
            _ => {
                let _ = timeout;
                Err(refused(
                    "this schedr-postman was built without that bus's driver (cargo features \
                     `kafka`, `rabbitmq`)"
                        .to_owned(),
                ))
            }
        }
    }
}

impl Plan {
    /// The plan of `config`'s `[postman]`.
    ///
    /// # Errors
    ///
    /// [`StartError`] saying what to set or fix.
    pub fn of(config: &Config) -> Result<Self, StartError> {
        let section = &config.postman;
        let needed = |key: &str, what: &str| {
            StartError::Config(format!(
                "[postman] {key} is not set: {what} (SCHEDR_CONFIG__POSTMAN__{})",
                key.to_uppercase()
            ))
        };
        let id = section
            .id
            .clone()
            .ok_or_else(|| needed("id", "the name this postman's copies share"))?;
        let federation = section
            .federation
            .clone()
            .ok_or_else(|| needed("federation", "the federation whose deployments it serves"))?;
        if section.deployments.is_empty() {
            return Err(StartError::Config(
                "[[postman.deployments]] lists none: name each deployment it serves, with its \
                 mailbox port's url"
                    .to_owned(),
            ));
        }
        let recheck = config.timings.auth_recheck;
        let targets = section
            .deployments
            .iter()
            .map(|d| {
                let token = d
                    .token_file
                    .as_deref()
                    .map(|path| {
                        schedr_api::auth::read_postman_token(path, recheck).map_err(|e| {
                            StartError::File(format!(
                                "[[postman.deployments]] `{}`'s token_file: {e}",
                                d.name
                            ))
                        })
                    })
                    .transpose()?;
                Ok(Target {
                    name: d.name.clone(),
                    url: d.url.clone(),
                    token,
                })
            })
            .collect::<Result<Vec<_>, StartError>>()?;
        for peer in &section.peers {
            if let Some(bad) = peer.keys.iter().find(|k| !keys::is_public_key(k)) {
                return Err(StartError::Config(format!(
                    "[[postman.peers]] {:?}: {bad:?} isn't an Ed25519 public key (base64 of 32 \
                     bytes, as `schedr-postman keys new` prints it)",
                    peer.name
                )));
            }
        }
        let keys = section
            .key_file
            .as_deref()
            .map(keys::Keys::read)
            .transpose()?;
        let buses = bus_plans(&section.buses, &id, &federation)?;
        // Each postman signs what it publishes (decision note 87).
        if !buses.is_empty() && keys.is_none() {
            return Err(needed(
                "key_file",
                "a postman with buses signs what it publishes; make a key with `schedr-postman \
                 keys new <file>` and give its public key to the other federations' postmen",
            ));
        }
        let peers = section
            .peers
            .iter()
            .map(|p| bus::Peer::new(&p.name, &p.keys))
            .collect();
        let timings = &config.timings;
        Ok(Self {
            id,
            settings: Settings {
                federation,
                refusals_before_out: section.refusals_before_out,
                out_first: timings.postman_out_first,
                out_most: timings.postman_out_most,
                seen: (config.limits.postman_seen_ids, timings.postman_seen_for),
            },
            targets,
            round: timings.postman_round,
            peek: timings.postman_peek,
            keys,
            peers,
            buses,
            bus_most: (
                config.limits.postman_bus_pending,
                config.limits.postman_bus_read,
            ),
            bus_timing: (timings.postman_bus_timeout, timings.postman_kafka_stall),
            reporting: (
                timings.postman_report_every,
                section.buses.iter().map(report::bus_report).collect(),
                config.limits.postman_report_names,
            ),
        })
    }
}

/// What may follow a bus's prefix: Kafka's topic characters.
fn is_prefix(prefix: &str) -> bool {
    !prefix.is_empty()
        && prefix.len() <= 100
        && prefix
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// `[[postman.buses]]` checked, their secrets read (decision note 86).
fn bus_plans(buses: &[PostmanBus], id: &str, federation: &str) -> Result<Vec<BusPlan>, StartError> {
    let mut names = std::collections::BTreeSet::new();
    let mut plans = Vec::new();
    for bus in buses {
        let say =
            |what: String| StartError::Config(format!("[[postman.buses]] `{}`: {what}", bus.name));
        if bus.name.is_empty() || !names.insert(bus.name.as_str()) {
            return Err(StartError::Config(format!(
                "[[postman.buses]]: each needs a name of its own; `{}` is empty or listed twice",
                bus.name
            )));
        }
        if !is_prefix(&bus.prefix) {
            return Err(say(format!(
                "prefix {:?} is ASCII letters, digits, `.`, `-` and `_` (default \"schedr-\")",
                bus.prefix
            )));
        }
        // Its federation's Parcel topic must be a topic Kafka takes (decision 549).
        let parcels = bus::parcel_topic(&bus.prefix, federation);
        if parcels.len() > bus::TOPIC_MOST {
            return Err(say(format!(
                "its Parcel topic `{parcels}` is {} characters, over Kafka's {}: shorten the \
                 prefix or [postman] federation",
                parcels.len(),
                bus::TOPIC_MOST
            )));
        }
        let broker = match bus.kind {
            BusKind::Kafka => {
                if bus.rabbitmq.is_some() {
                    return Err(say("kind = \"kafka\" takes [postman.buses.kafka], not [postman.buses.rabbitmq]".to_owned()));
                }
                Broker::Kafka(kafka_properties(&bus.kafka).map_err(say)?)
            }
            BusKind::Rabbitmq => {
                if !bus.kafka.is_empty() {
                    return Err(say("kind = \"rabbitmq\" takes [postman.buses.rabbitmq], not [postman.buses.kafka]".to_owned()));
                }
                let Some(rabbit) = &bus.rabbitmq else {
                    return Err(say(
                        "kind = \"rabbitmq\" needs [postman.buses.rabbitmq] url".to_owned(),
                    ));
                };
                let password = rabbit
                    .password_file
                    .as_deref()
                    .map(secret)
                    .transpose()
                    .map_err(say)?;
                Broker::Rabbitmq(rabbit.url.clone(), password)
            }
        };
        plans.push(BusPlan {
            name: bus.name.clone(),
            prefix: bus.prefix.clone(),
            reader: format!("{}{federation}.{id}", bus.prefix),
            broker,
        });
    }
    Ok(plans)
}

/// librdkafka's properties as given, each `<property>_file` read into `<property>`; a
/// password or secret written in the config refused.
fn kafka_properties(given: &BTreeMap<String, String>) -> Result<BTreeMap<String, String>, String> {
    if !given.contains_key("bootstrap.servers") {
        return Err("[postman.buses.kafka] needs \"bootstrap.servers\": the brokers, host:port, comma-separated".to_owned());
    }
    let mut out = BTreeMap::new();
    for (key, value) in given {
        if let Some(property) = key.strip_suffix("_file") {
            if given.contains_key(property) {
                return Err(format!(
                    "\"{property}\" and \"{key}\" both given: keep the file"
                ));
            }
            out.insert(property.to_owned(), secret(std::path::Path::new(value))?);
        } else if is_secret(key) {
            return Err(format!(
                "\"{key}\" is a secret: put it in a file and give \"{key}_file\""
            ));
        } else {
            out.insert(key.clone(), value.clone());
        }
    }
    Ok(out)
}

/// Whether librdkafka's property `key` holds a secret, never written in the config: a
/// password, a secret, or an inline private key (`ssl.key.pem`, agy's review of M5.4e). The
/// chart refuses the same (charts/schedr/templates/postman.yaml).
fn is_secret(key: &str) -> bool {
    // librdkafka's sensitive properties (Grok's review of M5.4e): passwords, secrets and
    // passphrases, inline private keys, and the blobs that carry credentials.
    ["password", "secret", "passphrase"]
        .iter()
        .any(|word| key.contains(word))
        || key.ends_with("key.pem")
        || ["sasl.oauthbearer.config", "sasl.jaas.config"].contains(&key)
}

/// A secret's file, its trailing newline dropped.
fn secret(path: &std::path::Path) -> Result<String, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("{} can't be read: {e}", path.display()))?;
    let text = text.trim_end_matches(['\n', '\r']);
    if text.is_empty() {
        return Err(format!("{} is empty", path.display()));
    }
    Ok(text.to_owned())
}

/// Runs `postman`'s rounds until `stop` ends; a round runs whole (plan step M5.4m). One that
/// delivered, acked or was done with something (a bus's message committed included, Codex's
/// review) is followed at once: mail keeps moving at the speed of its
/// batches. After one that moved nothing it waits `every` at most, looking at what its buses
/// received each `peek` (in memory, never waiting on a broker: the stop and the round's time
/// stay heard) and starting as soon as anything is there. Progress, not a
/// fetch, decides: a message held for a deployment that is down is fetched again each round,
/// and would otherwise keep the postman calling every outbox without a pause.
pub async fn run<M: Mailbox, B: bus::Bus>(
    mut postman: Postman<M, B>,
    every: Duration,
    peek: Duration,
    stop: impl std::future::Future<Output = ()>,
) {
    tokio::pin!(stop);
    // The first round at once, as on a start.
    let mut moved = true;
    loop {
        if moved {
            // Back to back, the stop still heard between rounds.
            if futures_util::FutureExt::now_or_never(&mut stop).is_some() {
                return;
            }
        } else {
            let until = tokio::time::Instant::now() + every;
            loop {
                tokio::select! {
                    () = tokio::time::sleep_until(until) => break,
                    () = &mut stop => return,
                    () = tokio::time::sleep(peek) => {
                        if postman.peek() {
                            break;
                        }
                    }
                }
            }
        }
        let turned = postman.round(Instant::now()).await;
        moved =
            turned.delivered > 0 || turned.acked > 0 || turned.completed > 0 || turned.parcels > 0;
        if turned != Turned::default() {
            tracing::debug!(
                fetched = turned.fetched,
                delivered = turned.delivered,
                acked = turned.acked,
                completed = turned.completed,
                "a round"
            );
        }
    }
}

#[cfg(test)]
mod tests;
