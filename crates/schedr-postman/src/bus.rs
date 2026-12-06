//! The buses between federations (decision notes 58, 59, 73, 86 to 89): what travels on one,
//! how it is signed and checked, and the calls a postman makes on a bus. The drivers are
//! [`crate::kafka`] and [`crate::rabbitmq`], each behind its cargo feature.
//!
//! A message on a bus is its JSON as an inbox takes it ([`BusMessage`]); its origin travels as
//! headers ([`Envelope`]), signed with the publishing postman's Ed25519 key over the federation,
//! the sender, the payload's exact bytes and the topic or routing key, each prefixed by its
//! length, so nothing can be moved between them nor the message replayed under another name.

use std::collections::BTreeSet;
use std::future::Future;

use base64::Engine as _;
use serde::{Deserialize, Serialize};

use schedr_api::messages::DeliveredMessage;

use crate::keys::{self, Keys};

/// The header naming the federation a message is of.
pub const FEDERATION: &str = "schedr-federation";
/// The header naming the deployment that sent it.
pub const SENDER: &str = "schedr-sender";
/// The header naming the postman that published it, its `[postman] id` (decision note 91).
pub const POSTMAN: &str = "schedr-postman";
/// The header naming the signing key, by its fingerprint ([`key_id`]).
pub const KEY_ID: &str = "schedr-key-id";
/// The header holding the signature, base64.
pub const SIGNATURE: &str = "schedr-signature";

/// A message's payload on a bus: the message as an inbox takes it, without its origin.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BusMessage {
    /// Its envelope ID.
    pub id: String,
    /// Its event's name.
    pub name: String,
    /// Its event's key.
    pub key: String,
    /// Its event's data.
    #[serde(default)]
    pub data: serde_json::Value,
    /// When its event happened.
    pub at: jiff::Timestamp,
}

/// What a bus carries: the payload's bytes and the headers.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Envelope {
    /// [`BusMessage`]'s JSON.
    pub payload: Vec<u8>,
    /// [`FEDERATION`].
    pub federation: Option<String>,
    /// [`SENDER`].
    pub sender: Option<String>,
    /// [`POSTMAN`].
    pub postman: Option<String>,
    /// [`KEY_ID`].
    pub key_id: Option<String>,
    /// [`SIGNATURE`].
    pub signature: Option<String>,
}

impl Envelope {
    /// The headers as name and value, those set.
    #[must_use]
    pub fn headers(&self) -> Vec<(&'static str, &str)> {
        [
            (FEDERATION, &self.federation),
            (SENDER, &self.sender),
            (POSTMAN, &self.postman),
            (KEY_ID, &self.key_id),
            (SIGNATURE, &self.signature),
        ]
        .into_iter()
        .filter_map(|(name, value)| value.as_deref().map(|v| (name, v)))
        .collect()
    }

    /// Sets the header `name` (one of ours; others are ignored) to `value`.
    pub fn set_header(&mut self, name: &str, value: String) {
        let slot = match name {
            FEDERATION => &mut self.federation,
            SENDER => &mut self.sender,
            POSTMAN => &mut self.postman,
            KEY_ID => &mut self.key_id,
            SIGNATURE => &mut self.signature,
            _ => return,
        };
        *slot = Some(value);
    }
}

/// What a signature is over: a message's origin, its payload and where it was published.
#[derive(Debug, Clone, Copy)]
pub struct Signed<'a> {
    /// Its federation.
    pub federation: &'a str,
    /// The deployment that sent it.
    pub sender: &'a str,
    /// The postman that published it.
    pub postman: &'a str,
    /// Its payload's exact bytes.
    pub payload: &'a [u8],
    /// Its topic or routing key.
    pub topic: &'a str,
}

/// The bytes a signature covers: the federation, the sender, the postman, the payload and the
/// topic, each prefixed by its length (8 bytes, big-endian; decision notes 87, 91).
#[must_use]
pub fn signed_bytes(signed: &Signed<'_>) -> Vec<u8> {
    let parts = [
        signed.federation.as_bytes(),
        signed.sender.as_bytes(),
        signed.postman.as_bytes(),
        signed.payload,
        signed.topic.as_bytes(),
    ];
    let mut out = Vec::with_capacity(40 + parts.iter().map(|p| p.len()).sum::<usize>());
    for part in parts {
        out.extend_from_slice(&(part.len() as u64).to_be_bytes());
        out.extend_from_slice(part);
    }
    out
}

/// A public key's fingerprint (`public` base64, as peers list it): SHA-256 of its 32 bytes, hex.
/// `None` for something that isn't one.
#[must_use]
pub fn key_id(public: &str) -> Option<String> {
    let key = base64::engine::general_purpose::STANDARD
        .decode(public)
        .ok()?;
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, &key);
    Some(
        digest
            .as_ref()
            .iter()
            .fold(String::with_capacity(64), |mut hex, b| {
                use std::fmt::Write as _;
                let _ = write!(hex, "{b:02x}");
                hex
            }),
    )
}

/// A fingerprint shortened for people: its first 12 hex digits.
#[must_use]
pub fn short(key_id: &str) -> &str {
    key_id.get(..12).unwrap_or(key_id)
}

/// `message`, from `origin` (its federation, sender and the publishing postman's id), sealed for
/// `topic` with `keys`.
///
/// # Errors
///
/// What failed writing its JSON.
pub fn seal(
    keys: &Keys,
    origin: (&str, &str, &str),
    message: &BusMessage,
    topic: &str,
) -> Result<Envelope, serde_json::Error> {
    let (federation, sender, postman) = origin;
    let payload = serde_json::to_vec(message)?;
    let signature = keys.sign(&signed_bytes(&Signed {
        federation,
        sender,
        postman,
        payload: &payload,
        topic,
    }));
    Ok(Envelope {
        federation: Some(federation.to_owned()),
        sender: Some(sender.to_owned()),
        postman: Some(postman.to_owned()),
        key_id: key_id(&keys.public()),
        signature: Some(base64::engine::general_purpose::STANDARD.encode(signature)),
        payload,
    })
}

/// Another federation's postman, trusted by its keys (`[[postman.peers]]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Peer {
    /// Its name in logs.
    pub name: String,
    /// Its public keys (base64) with their fingerprints.
    pub keys: Vec<(String, String)>,
}

impl Peer {
    /// `name` trusted by `keys` (base64 public keys).
    #[must_use]
    pub fn new(name: &str, keys: &[String]) -> Self {
        Self {
            name: name.to_owned(),
            keys: keys
                .iter()
                .filter_map(|k| key_id(k).map(|id| (id, k.clone())))
                .collect(),
        }
    }
}

/// What a postman makes of an envelope read on a bus.
#[derive(Debug, Clone, PartialEq)]
pub enum Opened {
    /// It published it itself: dropped.
    Own,
    /// Not a message: dropped, with why.
    Bad(String),
    /// A message, stamped: verified (federation and sender) or not (neither), and why not.
    Message(DeliveredMessage, Option<Unverified>),
}

/// Why a message was taken as unverified (decision note 75).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unverified {
    /// No signature, or no federation, sender or key named.
    Unsigned,
    /// Its key is no trusted peer's.
    UnknownKey,
    /// The signature doesn't match.
    BadSignature,
}

impl Unverified {
    /// Its label in metrics.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Unsigned => "unsigned",
            Self::UnknownKey => "unknown_key",
            Self::BadSignature => "bad_signature",
        }
    }
}

/// Who opens a message read on a bus: a postman of `federation`, `id` its `[postman] id`, its
/// key's fingerprint `key`, trusting `peers` (its own key among them).
#[derive(Debug, Clone, Copy)]
pub struct Reader<'a> {
    /// Its federation.
    pub federation: &'a str,
    /// Its `[postman] id`, shared by its copies.
    pub id: &'a str,
    /// Its key's fingerprint, if it has a key.
    pub key: Option<&'a str>,
    /// The postmen it trusts.
    pub peers: &'a [Peer],
}

/// `envelope`, read on `topic`, opened by `reader`: its own (verified under its key and naming
/// its id, decision note 91) dropped, a peer's verified and stamped, anything else delivered
/// unverified (decision notes 57, 75, 87).
#[must_use]
pub fn open(envelope: &Envelope, topic: &str, reader: &Reader<'_>) -> Opened {
    let unverified = verify(envelope, topic, reader.peers).err();
    // Its own only once its signature verifies: a header anyone can write proves nothing
    // (Grok's review of M5.4e); and only its own id, as another postman may share its key.
    if unverified.is_none()
        && reader.key.is_some()
        && envelope.key_id.as_deref() == reader.key
        && envelope.postman.as_deref() == Some(reader.id)
    {
        return Opened::Own;
    }
    let message: BusMessage = match serde_json::from_slice(&envelope.payload) {
        Ok(message) => message,
        Err(e) => return Opened::Bad(format!("its payload isn't a message: {e}")),
    };
    let (from, sender) = match unverified {
        None => (envelope.federation.clone(), envelope.sender.clone()),
        Some(_) => (None, None),
    };
    let own = from.as_deref() == Some(reader.federation);
    Opened::Message(
        DeliveredMessage {
            id: message.id,
            name: message.name,
            key: message.key,
            data: message.data,
            at: message.at,
            federation: from,
            sender,
            own,
        },
        unverified,
    )
}

/// Whether `envelope` is signed by a key of one of `peers`, for `topic`.
fn verify(envelope: &Envelope, topic: &str, peers: &[Peer]) -> Result<(), Unverified> {
    let (Some(federation), Some(sender), Some(postman), Some(id), Some(signature)) = (
        envelope.federation.as_deref(),
        envelope.sender.as_deref(),
        envelope.postman.as_deref(),
        envelope.key_id.as_deref(),
        envelope.signature.as_deref(),
    ) else {
        return Err(Unverified::Unsigned);
    };
    let mut known = peers
        .iter()
        .flat_map(|p| &p.keys)
        .filter(|(key_id, _)| key_id == id)
        .peekable();
    if known.peek().is_none() {
        return Err(Unverified::UnknownKey);
    }
    let Ok(signature) = base64::engine::general_purpose::STANDARD.decode(signature) else {
        return Err(Unverified::BadSignature);
    };
    let signed = signed_bytes(&Signed {
        federation,
        sender,
        postman,
        payload: &envelope.payload,
        topic,
    });
    if known.any(|(_, public)| keys::verify(public, &signed, &signature)) {
        Ok(())
    } else {
        Err(Unverified::BadSignature)
    }
}

/// A name's Kafka topic: the prefix and its first dot segment (`orders.paid` on
/// `schedr-orders`; decision note 59).
#[must_use]
pub fn kafka_topic(prefix: &str, name: &str) -> String {
    let first = name.split('.').next().unwrap_or(name);
    format!("{prefix}{first}")
}

/// A name's RabbitMQ routing key: the prefixed name.
#[must_use]
pub fn routing_key(prefix: &str, name: &str) -> String {
    format!("{prefix}{name}")
}

/// Whether `topic` (or routing key) is one of schedr's system channels: its part after
/// `prefix` starts with `.` (decision note 73), never an event's.
#[must_use]
pub fn reserved(prefix: &str, topic: &str) -> bool {
    topic
        .strip_prefix(prefix)
        .is_some_and(|rest| rest.starts_with('.'))
}

/// What a postman read on a bus: a handle to say it's done with it, where it was read, and
/// the envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Received {
    /// The driver's handle.
    pub handle: u64,
    /// Its topic (Kafka) or routing key (RabbitMQ).
    pub topic: String,
    /// What it carried.
    pub envelope: Envelope,
}

/// One message to publish: its topic (or routing key), its event's key and its envelope.
#[derive(Debug, Clone, Copy)]
pub struct Publish<'a> {
    /// Its topic (Kafka) or routing key (RabbitMQ).
    pub topic: &'a str,
    /// Its event's key.
    pub key: &'a str,
    /// What it carries.
    pub envelope: &'a Envelope,
}

/// The calls a postman makes on a bus; the drivers in [`crate::kafka`] and
/// [`crate::rabbitmq`], a fake in tests.
pub trait Bus: Sync {
    /// What every topic or routing key starts with.
    fn prefix(&self) -> &str;
    /// Where a message named `name` is published, and what its signature covers.
    fn topic(&self, name: &str) -> String;
    /// Reads what `listened` (names and prefixes, as deployments listen) is published on, in
    /// place of what it read before.
    fn listen(
        &self,
        listened: &BTreeSet<String>,
    ) -> impl Future<Output = Result<(), String>> + Send;
    /// Publishes `envelope` on `topic`, `key` its event's key; done once the bus accepted it,
    /// saying whether any reader took it (decision note 92).
    fn publish(
        &self,
        topic: &str,
        key: &str,
        envelope: &Envelope,
    ) -> impl Future<Output = Result<Published, String>> + Send;
    /// Publishes `items` together: each sent before any is waited for where the bus can (a
    /// round's messages, not one broker round trip each), the answers in their order. This
    /// default publishes them in turn and stops at the first failure: the answers then end
    /// there, the rest not tried.
    fn publish_many(
        &self,
        items: &[Publish<'_>],
    ) -> impl Future<Output = Vec<Result<Published, String>>> + Send {
        async move {
            let mut answers = Vec::with_capacity(items.len());
            for item in items {
                let answer = self.publish(item.topic, item.key, item.envelope).await;
                let failed = answer.is_err();
                answers.push(answer);
                if failed {
                    break;
                }
            }
            answers
        }
    }
    /// What was published since, `most` at most; with 0 (full), its reading paused meanwhile.
    fn read(&self, most: usize) -> impl Future<Output = Result<Vec<Received>, String>> + Send;
    /// What arrived meanwhile, `most` at most, taken from memory alone: never connecting,
    /// joining or committing, so it can't wait on the broker (an idle postman's look, plan
    /// step M5.4m; Codex's review). Nothing when the bus isn't ready to give it so; a failure
    /// is left for the round's [`Bus::read`] to meet.
    fn received(&self, most: usize) -> Vec<Received>;
    /// Done with `handles`: committed (Kafka, once everything before is) or acked (RabbitMQ).
    fn done(&self, handles: &[u64]) -> impl Future<Output = Result<(), String>> + Send;
}

/// What a bus did with what was published: kept for its readers, or (RabbitMQ) taken by no
/// queue, nobody reading it (decision note 92).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Published {
    /// Kept for its readers.
    Kept,
    /// Accepted, but no reader is there: it is gone.
    Unrouted,
}

/// No bus: a postman configured with none.
#[derive(Debug, Clone, Copy)]
pub enum NoBus {}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "never called: there is no such bus"
)]
impl Bus for NoBus {
    fn prefix(&self) -> &str {
        match *self {}
    }
    fn topic(&self, _: &str) -> String {
        match *self {}
    }
    async fn listen(&self, _: &BTreeSet<String>) -> Result<(), String> {
        match *self {}
    }
    async fn publish(&self, _: &str, _: &str, _: &Envelope) -> Result<Published, String> {
        match *self {}
    }
    async fn read(&self, _: usize) -> Result<Vec<Received>, String> {
        match *self {}
    }
    fn received(&self, _: usize) -> Vec<Received> {
        match *self {}
    }
    async fn done(&self, _: &[u64]) -> Result<(), String> {
        match *self {}
    }
}

#[cfg(test)]
mod tests;
