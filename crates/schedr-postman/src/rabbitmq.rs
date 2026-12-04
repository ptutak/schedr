//! The RabbitMQ bus, through lapin over rustls (decision notes 58, 59, 86 to 89): one topic
//! exchange, `schedr`, the prefixed name the routing key; the postman's own durable queue,
//! bound to what its deployments listen to, each delivery acked once every listening
//! deployment took it. Connected on first use and again after a failure; what a lost
//! connection held unacked the broker delivers again.

use std::collections::{BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::Duration;

use futures_util::{FutureExt as _, StreamExt as _};
use lapin::Acker;
use lapin::options::{
    BasicAckOptions, BasicConsumeOptions, BasicPublishOptions, BasicQosOptions,
    ConfirmSelectOptions, ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions,
};
use lapin::types::{AMQPValue, FieldTable, LongString};
use lapin::uri::AMQPUri;
use lapin::{BasicProperties, Channel, Connection, ConnectionProperties, Consumer, ExchangeKind};

use crate::bus::{self, Bus, Envelope, Received};

/// The exchange every schedr postman publishes on; the prefix in each routing key keeps
/// schedr's apart from others' (decision note 59).
pub const EXCHANGE: &str = "schedr";

/// A RabbitMQ bus.
pub struct RabbitBus {
    prefix: String,
    uri: AMQPUri,
    queue: String,
    prefetch: u16,
    timeout: Duration,
    link: tokio::sync::Mutex<Option<Link>>,
    /// What to bind, kept for a new connection.
    wanted: Mutex<BTreeSet<String>>,
    /// What the queue is bound to, as far as this process knows: kept across connections, so
    /// one made again unbinds what is no longer wanted (agy's review of M5.4e). The queue is
    /// durable, and AMQP can't list its bindings: one left from before a restart stays.
    bound: Mutex<BTreeSet<String>>,
    ackers: Mutex<HashMap<u64, Acker>>,
    next: Mutex<u64>,
}

impl std::fmt::Debug for RabbitBus {
    /// The URI never shown: it may hold the password.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RabbitBus")
            .field("prefix", &self.prefix)
            .field("queue", &self.queue)
            .finish_non_exhaustive()
    }
}

/// A connection, its channels, the consumer and what its queue is bound to.
struct Link {
    connection: Connection,
    publishing: Channel,
    reading: Channel,
    consumer: Consumer,
}

impl RabbitBus {
    /// A bus at `url` (its password from `password`, if given), `prefix` before every routing
    /// key, read through queue `queue` with at most `prefetch` deliveries unacked; a call waits
    /// `timeout` at most.
    ///
    /// # Errors
    ///
    /// The URL isn't an AMQP one, or holds a password.
    pub fn new(
        url: &str,
        password: Option<String>,
        prefix: &str,
        queue: &str,
        prefetch: usize,
        timeout: Duration,
    ) -> Result<Self, String> {
        let mut uri: AMQPUri = url
            .parse()
            .map_err(|e| format!("url isn't an AMQP url (amqp:// or amqps://): {e}"))?;
        if url_has_password(url) {
            return Err("url holds a password: put it in password_file".to_owned());
        }
        if let Some(password) = password {
            uri.authority.userinfo.password = password;
        }
        Ok(Self {
            prefix: prefix.to_owned(),
            uri,
            queue: queue.to_owned(),
            prefetch: u16::try_from(prefetch).unwrap_or(u16::MAX).max(1),
            timeout,
            link: tokio::sync::Mutex::new(None),
            wanted: Mutex::new(BTreeSet::new()),
            bound: Mutex::new(BTreeSet::new()),
            ackers: Mutex::new(HashMap::new()),
            next: Mutex::new(0),
        })
    }

    /// Connects, declares the exchange and the queue, binds what is wanted and starts reading.
    async fn connect(&self) -> Result<Link, String> {
        let failed = |what: &str| {
            let what = what.to_owned();
            move |e: lapin::Error| format!("{what}: {e}")
        };
        let connection = Connection::connect_uri(self.uri.clone(), ConnectionProperties::default())
            .await
            .map_err(failed("connecting failed"))?;
        let publishing = connection
            .create_channel()
            .await
            .map_err(failed("a channel"))?;
        publishing
            .confirm_select(ConfirmSelectOptions::default())
            .await
            .map_err(failed("publisher confirms"))?;
        publishing
            .exchange_declare(
                EXCHANGE.into(),
                ExchangeKind::Topic,
                ExchangeDeclareOptions {
                    durable: true,
                    ..ExchangeDeclareOptions::default()
                },
                FieldTable::default(),
            )
            .await
            .map_err(failed("declaring the exchange `schedr`"))?;
        let reading = connection
            .create_channel()
            .await
            .map_err(failed("a channel"))?;
        reading
            .basic_qos(self.prefetch, BasicQosOptions::default())
            .await
            .map_err(failed("setting its prefetch"))?;
        reading
            .queue_declare(
                self.queue.as_str().into(),
                QueueDeclareOptions {
                    durable: true,
                    ..QueueDeclareOptions::default()
                },
                FieldTable::default(),
            )
            .await
            .map_err(failed("declaring its queue"))?;
        // The last connection's deliveries are the broker's again: their ackers go with it, so
        // acking one never fails this connection's (agy's second review of M5.4e).
        self.ackers
            .lock()
            .map_err(|_| "poisoned".to_owned())?
            .clear();
        let wanted = self
            .wanted
            .lock()
            .map_err(|_| "poisoned".to_owned())?
            .clone();
        let mut link = Link {
            consumer: reading
                .basic_consume(
                    self.queue.as_str().into(),
                    "".into(),
                    BasicConsumeOptions::default(),
                    FieldTable::default(),
                )
                .await
                .map_err(failed("reading its queue"))?,
            connection,
            publishing,
            reading,
        };
        self.bind(&mut link, &wanted).await?;
        Ok(link)
    }

    /// Binds the queue to `wanted` and unbinds the rest of what it was bound to.
    async fn bind(&self, link: &mut Link, wanted: &BTreeSet<String>) -> Result<(), String> {
        let bound = self
            .bound
            .lock()
            .map_err(|_| "poisoned".to_owned())?
            .clone();
        for key in wanted.difference(&bound) {
            link.reading
                .queue_bind(
                    self.queue.as_str().into(),
                    EXCHANGE.into(),
                    key.as_str().into(),
                    QueueBindOptions::default(),
                    FieldTable::default(),
                )
                .await
                .map_err(|e| format!("binding {key}: {e}"))?;
            self.bound
                .lock()
                .map_err(|_| "poisoned".to_owned())?
                .insert(key.clone());
        }
        for key in bound.difference(wanted) {
            link.reading
                .queue_unbind(
                    self.queue.as_str().into(),
                    EXCHANGE.into(),
                    key.as_str().into(),
                    FieldTable::default(),
                )
                .await
                .map_err(|e| format!("unbinding {key}: {e}"))?;
            self.bound
                .lock()
                .map_err(|_| "poisoned".to_owned())?
                .remove(key);
        }
        Ok(())
    }

    /// Runs `work` on the connection, made first if there is none; a failure drops it, so
    /// the next call connects again. Waits `timeout` at most.
    async fn on_link<T>(
        &self,
        work: impl AsyncFnOnce(&Self, &mut Link) -> Result<T, String>,
    ) -> Result<T, String> {
        let mut link = self.link.lock().await;
        if link
            .as_ref()
            .is_some_and(|l| !l.connection.status().connected())
        {
            *link = None;
        }
        let result = tokio::time::timeout(self.timeout, async {
            if link.is_none() {
                *link = Some(self.connect().await?);
            }
            match link.as_mut() {
                Some(l) => work(self, l).await,
                None => Err("not connected".to_owned()),
            }
        })
        .await
        .unwrap_or_else(|_| Err(format!("no answer within {:?}", self.timeout)));
        if result.is_err() {
            *link = None;
        }
        result
    }
}

/// Whether `url`'s user part holds a password (`user:password@`).
fn url_has_password(url: &str) -> bool {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let authority = rest.split(['/', '?']).next().unwrap_or(rest);
    authority
        .rsplit_once('@')
        .is_some_and(|(user, _)| user.contains(':'))
}

impl Bus for RabbitBus {
    fn prefix(&self) -> &str {
        &self.prefix
    }

    fn topic(&self, name: &str) -> String {
        bus::routing_key(&self.prefix, name)
    }

    async fn listen(&self, listened: &BTreeSet<String>) -> Result<(), String> {
        // A prefix (`orders.`) as every name under it (`orders.#`).
        let wanted: BTreeSet<String> = listened
            .iter()
            .map(|l| match l.strip_suffix('.') {
                Some(prefix) => format!("{}.#", bus::routing_key(&self.prefix, prefix)),
                None => bus::routing_key(&self.prefix, l),
            })
            .filter(|k| !bus::reserved(&self.prefix, k))
            .collect();
        wanted.clone_into(&mut *self.wanted.lock().map_err(|_| "poisoned".to_owned())?);
        self.on_link(async move |bus: &Self, link: &mut Link| bus.bind(link, &wanted).await)
            .await
    }

    async fn publish(
        &self,
        topic: &str,
        _key: &str,
        envelope: &Envelope,
    ) -> Result<bus::Published, String> {
        let mut headers = FieldTable::default();
        for (name, value) in envelope.headers() {
            headers.insert(name.into(), AMQPValue::LongString(LongString::from(value)));
        }
        let properties = BasicProperties::default()
            .with_headers(headers)
            .with_content_type("application/json".into())
            .with_delivery_mode(2);
        self.on_link(async move |_: &Self, link: &mut Link| {
            let confirm = link
                .publishing
                .basic_publish(
                    EXCHANGE.into(),
                    topic.into(),
                    // Returned with its confirm when no queue takes it (decision note 92).
                    BasicPublishOptions {
                        mandatory: true,
                        ..BasicPublishOptions::default()
                    },
                    &envelope.payload,
                    properties,
                )
                .await
                .map_err(|e| format!("publishing on {topic} failed: {e}"))?
                .await
                .map_err(|e| format!("publishing on {topic} failed: {e}"))?;
            if let lapin::Confirmation::Ack(returned) = confirm {
                Ok(if returned.is_some() {
                    bus::Published::Unrouted
                } else {
                    bus::Published::Kept
                })
            } else {
                Err(format!("the broker refused what was published on {topic}"))
            }
        })
        .await
    }

    async fn read(&self, most: usize) -> Result<Vec<Received>, String> {
        // Full: nothing taken; the prefetch holds the rest at the broker.
        if most == 0 {
            return Ok(Vec::new());
        }
        let deliveries = self
            .on_link(async move |_: &Self, link: &mut Link| {
                let mut out = Vec::new();
                while out.len() < most {
                    match link.consumer.next().now_or_never() {
                        Some(Some(Ok(delivery))) => out.push(delivery),
                        Some(Some(Err(e))) => return Err(format!("reading failed: {e}")),
                        Some(None) => return Err("its consumer was cancelled".to_owned()),
                        None => break,
                    }
                }
                Ok(out)
            })
            .await?;
        let mut ackers = self.ackers.lock().map_err(|_| "poisoned".to_owned())?;
        let mut next = self.next.lock().map_err(|_| "poisoned".to_owned())?;
        Ok(deliveries
            .into_iter()
            .map(|delivery| {
                let mut envelope = Envelope {
                    payload: delivery.data.clone(),
                    ..Envelope::default()
                };
                if let Some(headers) = delivery.properties.headers() {
                    for (name, value) in headers.inner() {
                        if let AMQPValue::LongString(value) = value
                            && let Ok(value) = std::str::from_utf8(value.as_bytes())
                        {
                            envelope.set_header(name.as_str(), value.to_owned());
                        }
                    }
                }
                let handle = *next;
                *next += 1;
                ackers.insert(handle, delivery.acker.clone());
                Received {
                    handle,
                    topic: delivery.routing_key.to_string(),
                    envelope,
                }
            })
            .collect())
    }

    async fn done(&self, handles: &[u64]) -> Result<(), String> {
        let ackers: Vec<Acker> = {
            let mut all = self.ackers.lock().map_err(|_| "poisoned".to_owned())?;
            handles.iter().filter_map(|h| all.remove(h)).collect()
        };
        // Within the bus's timeout, each ack taken (`Ok(false)`: its channel is gone); else the
        // connection is dropped, so the broker delivers what wasn't acked again (Grok's review
        // of M5.4e: an ack that never answered held the round).
        let acked = tokio::time::timeout(self.timeout, async {
            for acker in ackers {
                match acker.ack(BasicAckOptions::default()).await {
                    Ok(true) => {}
                    Ok(false) => return Err("acking failed: its channel is gone".to_owned()),
                    Err(e) => return Err(format!("acking failed: {e}")),
                }
            }
            Ok(())
        })
        .await
        .unwrap_or_else(|_| Err(format!("acking took over {:?}", self.timeout)));
        if acked.is_err() {
            *self.link.lock().await = None;
        }
        acked
    }
}

#[cfg(test)]
mod tests;
