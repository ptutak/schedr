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

/// Whether a binding is made on a connection just made, whose queue may be a new one.
#[derive(Clone, Copy)]
enum Anew {
    Yes,
    No,
}

/// How long work on the connection may wait: `timeout` in all, or for each call to the broker.
#[derive(Clone, Copy)]
enum Limit {
    Whole,
    EachCall,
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

    /// Connects, declares the exchange and the queue, binds what is wanted and starts reading;
    /// each call to the broker waits `timeout` at most, not the whole (B345: binding many keys
    /// one after another took longer than one timeout, and every attempt started over).
    async fn connect(&self) -> Result<Link, String> {
        let connection = self
            .within(
                "connecting failed",
                Connection::connect_uri(self.uri.clone(), ConnectionProperties::default()),
            )
            .await?;
        let publishing = self
            .within("a channel", connection.create_channel())
            .await?;
        self.within(
            "publisher confirms",
            publishing.confirm_select(ConfirmSelectOptions::default()),
        )
        .await?;
        self.within(
            "declaring the exchange `schedr`",
            publishing.exchange_declare(
                EXCHANGE.into(),
                ExchangeKind::Topic,
                ExchangeDeclareOptions {
                    durable: true,
                    ..ExchangeDeclareOptions::default()
                },
                FieldTable::default(),
            ),
        )
        .await?;
        let reading = self
            .within("a channel", connection.create_channel())
            .await?;
        self.within(
            "setting its prefetch",
            reading.basic_qos(self.prefetch, BasicQosOptions::default()),
        )
        .await?;
        self.within(
            "declaring its queue",
            reading.queue_declare(
                self.queue.as_str().into(),
                QueueDeclareOptions {
                    durable: true,
                    ..QueueDeclareOptions::default()
                },
                FieldTable::default(),
            ),
        )
        .await?;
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
        let consumer = self
            .within(
                "reading its queue",
                reading.basic_consume(
                    self.queue.as_str().into(),
                    "".into(),
                    BasicConsumeOptions::default(),
                    FieldTable::default(),
                ),
            )
            .await?;
        let mut link = Link {
            connection,
            publishing,
            reading,
            consumer,
        };
        self.bind(&mut link, &wanted, Anew::Yes).await?;
        Ok(link)
    }

    /// `call` to the broker, waiting `timeout` at most; its failure says `what` failed.
    async fn within<T>(
        &self,
        what: &str,
        call: impl std::future::Future<Output = Result<T, lapin::Error>>,
    ) -> Result<T, String> {
        tokio::time::timeout(self.timeout, call)
            .await
            .map_err(|_| format!("{what}: no answer within {:?}", self.timeout))?
            .map_err(|e| format!("{what}: {e}"))
    }

    /// Binds the queue to `wanted` and unbinds the rest of what it was bound to, each call
    /// waiting `timeout` at most. On a new connection every wanted key is bound again: the
    /// queue may be a new one (a broker restarted without its data declares it anew, unbound),
    /// and binding twice is harmless.
    async fn bind(
        &self,
        link: &mut Link,
        wanted: &BTreeSet<String>,
        anew: Anew,
    ) -> Result<(), String> {
        let bound = self
            .bound
            .lock()
            .map_err(|_| "poisoned".to_owned())?
            .clone();
        let to_bind: Vec<&String> = match anew {
            Anew::Yes => wanted.iter().collect(),
            Anew::No => wanted.difference(&bound).collect(),
        };
        for key in to_bind {
            // Taken as bound before it is sent: a bind the broker made whose answer was lost is
            // still unbound once no longer wanted (Codex's review of M5.5b); unbinding one never
            // made is harmless.
            self.bound
                .lock()
                .map_err(|_| "poisoned".to_owned())?
                .insert(key.clone());
            self.within(
                &format!("binding {key}"),
                link.reading.queue_bind(
                    self.queue.as_str().into(),
                    EXCHANGE.into(),
                    key.as_str().into(),
                    QueueBindOptions::default(),
                    FieldTable::default(),
                ),
            )
            .await?;
        }
        for key in bound.difference(wanted) {
            self.within(
                &format!("unbinding {key}"),
                link.reading.queue_unbind(
                    self.queue.as_str().into(),
                    EXCHANGE.into(),
                    key.as_str().into(),
                    FieldTable::default(),
                ),
            )
            .await?;
            self.bound
                .lock()
                .map_err(|_| "poisoned".to_owned())?
                .remove(key);
        }
        Ok(())
    }

    /// Runs `work` on the connection, made first if there is none; a failure drops it, so
    /// the next call connects again. Connecting waits `timeout` at most for each of its calls
    /// to the broker; `work` waits `timeout` at most in all, or for each call where it says
    /// so itself ([`Limit::EachCall`]: binding).
    async fn on_link<T>(
        &self,
        limit: Limit,
        work: impl AsyncFnOnce(&Self, &mut Link) -> Result<T, String>,
    ) -> Result<T, String> {
        let mut link = self.link.lock().await;
        if link
            .as_ref()
            .is_some_and(|l| !l.connection.status().connected())
        {
            *link = None;
        }
        let result = async {
            if link.is_none() {
                *link = Some(self.connect().await?);
            }
            let Some(l) = link.as_mut() else {
                return Err("not connected".to_owned());
            };
            match limit {
                Limit::Whole => tokio::time::timeout(self.timeout, work(self, l))
                    .await
                    .unwrap_or_else(|_| Err(format!("no answer within {:?}", self.timeout))),
                Limit::EachCall => work(self, l).await,
            }
        }
        .await;
        if result.is_err() {
            *link = None;
        }
        result
    }

    /// `deliveries` handed over, each under a handle of its own, its acker kept for `done`.
    fn handed(&self, deliveries: Vec<lapin::message::Delivery>) -> Result<Vec<Received>, String> {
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
}

/// A message's AMQP properties: its envelope's headers, JSON, kept on disk.
fn properties(envelope: &Envelope) -> BasicProperties {
    let mut headers = FieldTable::default();
    for (name, value) in envelope.headers() {
        headers.insert(name.into(), AMQPValue::LongString(LongString::from(value)));
    }
    BasicProperties::default()
        .with_headers(headers)
        .with_content_type("application/json".into())
        .with_delivery_mode(2)
}

/// Each confirm's answer, in their order, each waited for until `deadline` at most: one that
/// doesn't come by then fails alone, saying `timeout`.
async fn confirmations<'a, F>(
    deadline: tokio::time::Instant,
    timeout: Duration,
    confirms: impl IntoIterator<Item = (&'a str, F)>,
) -> Vec<Result<bus::Published, String>>
where
    F: std::future::Future<Output = Result<lapin::Confirmation, String>>,
{
    futures_util::future::join_all(confirms.into_iter().map(|(topic, confirm)| async move {
        match tokio::time::timeout_at(deadline, confirm).await {
            Ok(confirm) => confirmed(topic, confirm),
            Err(_) => Err(format!(
                "publishing on {topic}: no confirm within {timeout:?}"
            )),
        }
    }))
    .await
}

/// What the broker's confirm of a publish on `topic` says: kept, taken by no queue (decision
/// note 92), or refused.
fn confirmed(
    topic: &str,
    confirm: Result<lapin::Confirmation, String>,
) -> Result<bus::Published, String> {
    match confirm? {
        lapin::Confirmation::Ack(returned) => Ok(if returned.is_some() {
            bus::Published::Unrouted
        } else {
            bus::Published::Kept
        }),
        _ => Err(format!("the broker refused what was published on {topic}")),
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

    async fn listen(
        &self,
        listened: &BTreeSet<String>,
        parcels: Option<&str>,
    ) -> Result<(), String> {
        // A prefix (`orders.`) as every name under it (`orders.#`); the federation's Parcel
        // routing key beside them, its queue bound to its own only (decision 549).
        let wanted: BTreeSet<String> = listened
            .iter()
            .map(|l| match l.strip_suffix('.') {
                Some(prefix) => format!("{}.#", bus::routing_key(&self.prefix, prefix)),
                None => bus::routing_key(&self.prefix, l),
            })
            .filter(|k| !bus::reserved(&self.prefix, k))
            .chain(parcels.map(str::to_owned))
            .collect();
        wanted.clone_into(&mut *self.wanted.lock().map_err(|_| "poisoned".to_owned())?);
        self.on_link(Limit::EachCall, async move |bus: &Self, link: &mut Link| {
            bus.bind(link, &wanted, Anew::No).await
        })
        .await
    }

    async fn publish(
        &self,
        topic: &str,
        key: &str,
        envelope: &Envelope,
    ) -> Result<bus::Published, String> {
        self.publish_many(&[bus::Publish {
            topic,
            key,
            envelope,
        }])
        .await
        .pop()
        .unwrap_or_else(|| Err(format!("publishing on {topic}: no answer")))
    }

    /// Each published on the channel before any confirm is waited for, then the confirms
    /// together, outside the connection's lock: a round's messages one broker round trip in all,
    /// not one each. Each confirm waits to one deadline for the batch, so one that never comes
    /// fails alone, those confirmed before it kept (Codex's review of the batching). A publish the
    /// channel refuses ends there (the rest not tried); any failure drops the connection, as one
    /// alone does.
    async fn publish_many(
        &self,
        items: &[bus::Publish<'_>],
    ) -> Vec<Result<bus::Published, String>> {
        let Some(first) = items.first() else {
            return Vec::new();
        };
        // From when sending starts, not before connecting: connecting again waits for each of its
        // calls, and could leave the confirms no time (Codex's review of M5.5b).
        let mut deadline = tokio::time::Instant::now() + self.timeout;
        // Kept outside the call on the connection: if sending stalls past its time or the
        // connection fails, what was published before still has its confirm waited for (Codex's
        // second round on the batching), and the one it stopped at fails, the rest not tried.
        let mut confirms = Vec::with_capacity(items.len());
        let mut refused = None;
        let sent = self
            .on_link(Limit::Whole, async |_: &Self, link: &mut Link| {
                deadline = tokio::time::Instant::now() + self.timeout;
                for item in items {
                    match link
                        .publishing
                        .basic_publish(
                            EXCHANGE.into(),
                            item.topic.into(),
                            // Returned with its confirm when no queue takes it (decision note 92).
                            BasicPublishOptions {
                                mandatory: true,
                                ..BasicPublishOptions::default()
                            },
                            &item.envelope.payload,
                            properties(item.envelope),
                        )
                        .await
                    {
                        Ok(confirm) => confirms.push((item.topic, confirm)),
                        Err(e) => {
                            refused = Some(format!("publishing on {} failed: {e}", item.topic));
                            break;
                        }
                    }
                }
                Ok(())
            })
            .await;
        if let Err(e) = sent {
            let stopped = items.get(confirms.len()).unwrap_or(first);
            refused.get_or_insert(format!("publishing on {} failed: {e}", stopped.topic));
        }
        let mut answers = confirmations(
            deadline,
            self.timeout,
            confirms.into_iter().map(|(topic, confirm)| {
                (
                    topic,
                    confirm
                        .map(move |c| c.map_err(|e| format!("publishing on {topic} failed: {e}"))),
                )
            }),
        )
        .await;
        answers.extend(refused.map(Err));
        if answers.iter().any(Result::is_err) {
            // As `on_link` does with a failure: the next call connects again.
            *self.link.lock().await = None;
        }
        answers
    }

    async fn read(&self, most: usize) -> Result<Vec<Received>, String> {
        // Full: nothing taken; the prefetch holds the rest at the broker.
        if most == 0 {
            return Ok(Vec::new());
        }
        let deliveries = self
            .on_link(Limit::Whole, async move |_: &Self, link: &mut Link| {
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
        self.handed(deliveries)
    }

    fn received(&self, most: usize) -> Vec<Received> {
        // A call holding the connection (one connecting among them) is left alone.
        let Ok(mut link) = self.link.try_lock() else {
            return Vec::new();
        };
        let Some(l) = link.as_mut().filter(|l| l.connection.status().connected()) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        while out.len() < most {
            match l.consumer.next().now_or_never() {
                Some(Some(Ok(delivery))) => out.push(delivery),
                // As a read failing: the connection dropped (what was taken goes back to the
                // queue with it), the round's read connecting again.
                Some(Some(Err(_)) | None) => {
                    *link = None;
                    return Vec::new();
                }
                None => break,
            }
        }
        self.handed(out).unwrap_or_default()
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
