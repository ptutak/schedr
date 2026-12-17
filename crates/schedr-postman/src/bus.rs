//! The buses between federations (decision notes 58, 59, 73, 86 to 89): what travels on one,
//! how it is signed and checked, and the calls a postman makes on a bus. The drivers are
//! [`crate::kafka`] and [`crate::rabbitmq`], each behind its cargo feature.
//!
//! A message on a bus is its JSON as an inbox takes it ([`BusMessage`]); its origin travels as
//! headers ([`Envelope`]), signed with the publishing postman's Ed25519 key over the federation,
//! the sender, the payload's exact bytes and the topic or routing key, each prefixed by its
//! length, so nothing can be moved between them nor the message replayed under another name.

use schedr_model::annotations::Annotations;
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
/// What a Parcel topic carries (decision 549): `parcel`, `reply`, `probe` or `receipt`; signed
/// with the rest, set on Parcels only, so a message's signed bytes are as before.
pub const KIND: &str = "schedr-kind";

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
    /// Its annotations, for programs carrying it on a bus (decision 556). Written, never read: a
    /// receiving postman verifies the bytes with them and drops them, whatever they hold.
    #[serde(skip_deserializing, skip_serializing_if = "Annotations::is_empty")]
    pub annotations: Annotations,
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
    /// [`KIND`]: a Parcel topic's only.
    pub kind: Option<String>,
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
            (KIND, &self.kind),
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
            KIND => &mut self.kind,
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
    /// A Parcel topic's kind (decision 549); none for a message.
    pub kind: Option<&'a str>,
}

/// The bytes a signature covers: the federation, the sender, the postman, the payload and the
/// topic, each prefixed by its length (8 bytes, big-endian; decision notes 87, 91); a Parcel's
/// kind after them, a message having none (so its bytes are as a 1.4.0 postman signs them).
#[must_use]
pub fn signed_bytes(signed: &Signed<'_>) -> Vec<u8> {
    let parts = [
        signed.federation.as_bytes(),
        signed.sender.as_bytes(),
        signed.postman.as_bytes(),
        signed.payload,
        signed.topic.as_bytes(),
    ];
    let mut out = Vec::with_capacity(48 + parts.iter().map(|p| p.len()).sum::<usize>());
    for part in parts.into_iter().chain(signed.kind.map(str::as_bytes)) {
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
        kind: None,
    }));
    Ok(Envelope {
        federation: Some(federation.to_owned()),
        sender: Some(sender.to_owned()),
        postman: Some(postman.to_owned()),
        key_id: key_id(&keys.public()),
        signature: Some(base64::engine::general_purpose::STANDARD.encode(signature)),
        payload,
        kind: None,
    })
}

/// What a Parcel topic carries (decision 549), its kind its tag: the same kind is its envelope's
/// signed `schedr-kind`. Who sent it, or said a receipt, is its envelope's verified federation and
/// sender, never written here. A field this version doesn't know is ignored, signed as it is with
/// the rest (decision note 131): the wire grows by fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ParcelWire {
    /// A Parcel to a depot.
    Parcel {
        /// Its ID.
        id: String,
        /// The addressed federation.
        to_federation: String,
        /// The addressed sender name.
        to_sender: String,
        /// The depot there.
        depot: String,
        /// The author's key.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        key: Option<String>,
        /// A Parcel it refers to.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        in_reply_to: Option<String>,
        /// Its data.
        data: serde_json::Value,
        /// When its sender stops repeating it.
        deadline: jiff::Timestamp,
        /// Its annotations ([`BusMessage::annotations`]): written, never read.
        #[serde(skip_deserializing, skip_serializing_if = "Annotations::is_empty")]
        annotations: Annotations,
    },
    /// A reply, to the Parcel `in_reply_to`.
    Reply {
        /// Its ID.
        id: String,
        /// The addressed federation: the answered Parcel's sender's.
        to_federation: String,
        /// The addressed sender name.
        to_sender: String,
        /// The Parcel it answers.
        in_reply_to: String,
        /// The author's key.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        key: Option<String>,
        /// Its data.
        data: serde_json::Value,
        /// When its sender stops repeating it.
        deadline: jiff::Timestamp,
        /// Its annotations ([`BusMessage::annotations`]): written, never read.
        #[serde(skip_deserializing, skip_serializing_if = "Annotations::is_empty")]
        annotations: Annotations,
    },
    /// A probe: a Parcel's ID only, asking its state.
    Probe {
        /// The Parcel's ID.
        id: String,
        /// The addressed federation.
        to_federation: String,
        /// The addressed sender name.
        to_sender: String,
        /// When its sender stops repeating it.
        deadline: jiff::Timestamp,
    },
    /// What came back about a Parcel: a receipt or a hint, for its sender.
    Receipt {
        /// The Parcel's ID.
        parcel_id: String,
        /// The Parcel's sender's federation: where the receipt goes.
        to_federation: String,
        /// The Parcel's sender's name.
        to_sender: String,
        /// `delivered`, `partly_read`, `partly_read_final`, `read`, `expired`, `refused`,
        /// `not_here` or `full`; a word of a newer version's is passed on as it is.
        said: String,
        /// Why, for an `expired`, a `refused` or a hint.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        /// The DAG whose copy it concerns, for a copy's `read` or `expired` (decision note 104);
        /// none for the Parcel's own state or a hint.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dag: Option<String>,
        /// When it was said.
        at: jiff::Timestamp,
    },
}

impl ParcelWire {
    /// The kinds this version knows.
    pub const KINDS: [&'static str; 4] = ["parcel", "reply", "probe", "receipt"];

    /// Its kind, as its envelope's `schedr-kind` says it.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Parcel { .. } => "parcel",
            Self::Reply { .. } => "reply",
            Self::Probe { .. } => "probe",
            Self::Receipt { .. } => "receipt",
        }
    }

    /// The federation and sender name it is addressed to.
    #[must_use]
    pub fn to(&self) -> (&str, &str) {
        match self {
            Self::Parcel {
                to_federation,
                to_sender,
                ..
            }
            | Self::Reply {
                to_federation,
                to_sender,
                ..
            }
            | Self::Probe {
                to_federation,
                to_sender,
                ..
            }
            | Self::Receipt {
                to_federation,
                to_sender,
                ..
            } => (to_federation, to_sender),
        }
    }
}

/// `wire`'s envelope from `origin` (federation, sender, postman), for `topic`, signed with
/// `keys`, its kind in its signed header (decision 549).
///
/// # Errors
///
/// What failed writing its JSON.
pub fn seal_parcel(
    keys: &Keys,
    origin: (&str, &str, &str),
    wire: &ParcelWire,
    topic: &str,
) -> Result<Envelope, serde_json::Error> {
    let (federation, sender, postman) = origin;
    let payload = serde_json::to_vec(wire)?;
    let kind = wire.kind();
    let signature = keys.sign(&signed_bytes(&Signed {
        federation,
        sender,
        postman,
        payload: &payload,
        topic,
        kind: Some(kind),
    }));
    Ok(Envelope {
        federation: Some(federation.to_owned()),
        sender: Some(sender.to_owned()),
        postman: Some(postman.to_owned()),
        key_id: key_id(&keys.public()),
        signature: Some(base64::engine::general_purpose::STANDARD.encode(signature)),
        payload,
        kind: Some(kind.to_owned()),
    })
}

/// What a postman makes of an envelope read on its federation's Parcel topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpenedParcel {
    /// It published it itself: dropped.
    Own,
    /// Not verified: dropped (`parcels/addressing/verified-only`), with why.
    Unverified(Unverified),
    /// Not a Parcel topic's item: dropped, with why.
    Bad(String),
    /// Verified, of a kind this version doesn't know (decision note 131): dropped, the kind.
    UnknownKind(String),
    /// Verified: what it is, and the federation and sender its signature proves.
    Verified(Box<ParcelWire>, String, String),
}

/// `envelope`, read on the Parcel topic `topic`, opened by `reader`: only a verified one is
/// anything (decision 549), its kind its signed header's and its payload's alike.
#[must_use]
pub fn open_parcel(envelope: &Envelope, topic: &str, reader: &Reader<'_>) -> OpenedParcel {
    if let Err(why) = verify(envelope, topic, reader.peers) {
        return OpenedParcel::Unverified(why);
    }
    if reader.key.is_some()
        && envelope.key_id.as_deref() == reader.key
        && envelope.postman.as_deref() == Some(reader.id)
    {
        return OpenedParcel::Own;
    }
    if let Some(kind) = &envelope.kind
        && !ParcelWire::KINDS.contains(&kind.as_str())
    {
        return OpenedParcel::UnknownKind(kind.clone());
    }
    let wire: ParcelWire = match serde_json::from_slice(&envelope.payload) {
        Ok(wire) => wire,
        Err(e) => return OpenedParcel::Bad(format!("its payload isn't a Parcel's: {e}")),
    };
    if envelope.kind.as_deref() != Some(wire.kind()) {
        return OpenedParcel::Bad(format!(
            "its signed kind {:?} isn't its payload's `{}`",
            envelope.kind,
            wire.kind()
        ));
    }
    match (&envelope.federation, &envelope.sender) {
        (Some(federation), Some(sender)) => {
            OpenedParcel::Verified(Box::new(wire), federation.clone(), sender.clone())
        }
        _ => OpenedParcel::Unverified(Unverified::Unsigned),
    }
}

/// A federation's Parcel topic (Kafka) or routing key (RabbitMQ): `<prefix>.post.<federation>`
/// (decision 549), reserved as every topic starting `<prefix>.` is.
#[must_use]
pub fn parcel_topic(prefix: &str, federation: &str) -> String {
    format!("{prefix}.post.{federation}")
}

/// Kafka's longest topic name.
pub const TOPIC_MOST: usize = 249;

/// Another federation's postman, trusted by its keys (`[[postman.peers]]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Peer {
    /// Its federation, the only one its keys sign as (decision note 108).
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
    /// Signed by a trusted peer's key as a federation not that peer's (decision note 108): a
    /// peer's keys sign only as its own federation, the postman's own only as its own.
    OtherFederation,
}

impl Unverified {
    /// Its label in metrics.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Unsigned => "unsigned",
            Self::UnknownKey => "unknown_key",
            Self::BadSignature => "bad_signature",
            Self::OtherFederation => "other_federation",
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

/// Whether `envelope` is signed by a key of one of `peers`, for `topic`, as that peer's own
/// federation (decision note 108: a peer's `name` is its federation; the postman's own key is
/// listed under its own).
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
    let known: Vec<(&str, &String)> = peers
        .iter()
        .flat_map(|p| p.keys.iter().map(move |k| (p.name.as_str(), k)))
        .filter(|(_, (key_id, _))| key_id == id)
        .map(|(name, (_, public))| (name, public))
        .collect();
    if known.is_empty() {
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
        kind: envelope.kind.as_deref(),
    });
    let signers: Vec<&str> = known
        .iter()
        .filter(|(_, public)| keys::verify(public, &signed, &signature))
        .map(|(name, _)| *name)
        .collect();
    if signers.contains(&federation) {
        Ok(())
    } else if let Some(peer) = signers.first() {
        // Only a trusted key's holder gets here: worth a warning, never a flood from outside.
        tracing::warn!(%peer, signed_as = %federation, %topic,
            "a key of peer {peer} signed as federation {federation}: unverified (a peer's keys \
             sign only as its own federation, its [[postman.peers]] name)");
        Err(Unverified::OtherFederation)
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
    /// Reads what `listened` (names and prefixes, as deployments listen) is published on, and
    /// the Parcel topic `parcels` (its federation's, decision 549), in place of what it read
    /// before.
    fn listen(
        &self,
        listened: &BTreeSet<String>,
        parcels: Option<&str>,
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
    async fn listen(&self, _: &BTreeSet<String>, _: Option<&str>) -> Result<(), String> {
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
pub(crate) mod tests;
