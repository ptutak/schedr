//! Events and messages: posted, named, sent and listed.

use super::{Deserialize, Serialize, Timestamp, ToSchema};
use schedr_model::annotations::Annotations;
use std::collections::BTreeMap;

/// An event a trigger found.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct EventView {
    /// Its name, for an `EventNamed`'s (what a prefix matched); none for a trigger function's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Its key.
    pub key: String,
    /// Its data, JSON of any kind.
    pub data: serde_json::Value,
    /// When it happened, if it said.
    pub at: Option<Timestamp>,
    /// When the master got it.
    pub received_at: Timestamp,
    /// Where a message came from (decision note 75); none for an event posted here or one a
    /// trigger function found.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub message: Option<schedr_model::MessageOrigin>,
}

/// An event to post (`POST /api/v1/events`, decision 354).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct PostEventRequest {
    /// Its name: ASCII letters, digits, `_`, `-` and `.` (between non-empty segments), at most
    /// 200 bytes.
    pub name: String,
    /// Its key: a trigger starts one run per key, a waiting step matches its own key.
    pub key: String,
    /// Its data, JSON of any kind; `null` if not given.
    #[serde(default)]
    pub data: serde_json::Value,
    /// When it happened; now if not given. A run it starts is planned for it.
    #[serde(default)]
    pub at: Option<Timestamp>,
}

/// An event posted through the API.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct NamedEventView {
    /// Its ID.
    pub id: String,
    /// Its name.
    pub name: String,
    /// Its key.
    pub key: String,
    /// Its data, masked as an output is.
    pub data: serde_json::Value,
    /// When it happened.
    pub at: Timestamp,
    /// When it was posted.
    pub posted_at: Timestamp,
    /// Who posted it.
    pub posted_by: String,
    /// Posted in this deployment, not a message (decision note 65).
    pub local: bool,
    /// From this deployment's side: posted here, or a message of its postman's own federation
    /// (decision note 75).
    pub own: bool,
    /// A verified message's federation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub federation: Option<String>,
    /// A verified message's sender.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender: Option<String>,
}

/// A message to send (`POST /api/v1/messages`, decision 543): an event, and its annotations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SendMessageRequest {
    /// Its name: ASCII letters, digits, `_`, `-` and `.` (between non-empty segments), at most
    /// 200 bytes.
    pub name: String,
    /// Its key: a trigger starts one run per key, a waiting step matches its own key.
    pub key: String,
    /// Its data, JSON of any kind; `null` if not given.
    #[serde(default)]
    pub data: serde_json::Value,
    /// When it happened; now if not given. A run it starts is planned for it.
    #[serde(default)]
    pub at: Option<Timestamp>,
    /// Texts by name for the programs carrying it on a bus, which no deployment is given: at
    /// most 32, a key named as an event is, a value of at most 1,024 bytes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: BTreeMap<String, String>,
}

impl SendMessageRequest {
    /// Its event, as one posted, and its annotations, unchecked.
    #[must_use]
    pub fn into_parts(self) -> (PostEventRequest, BTreeMap<String, String>) {
        let event = PostEventRequest {
            name: self.name,
            key: self.key,
            data: self.data,
            at: self.at,
        };
        (event, self.annotations)
    }
}

/// A message sent to other deployments, as the outbox holds it (decision 543).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SentMessageView {
    /// Its envelope ID.
    pub id: String,
    /// Its event's name.
    pub name: String,
    /// Its event's key.
    pub key: String,
    /// Its event's data.
    pub data: serde_json::Value,
    /// Its annotations, for programs carrying it on a bus.
    #[serde(default, skip_serializing_if = "Annotations::is_empty")]
    #[schema(value_type = BTreeMap<String, String>)]
    pub annotations: Annotations,
    /// When its event happened.
    pub at: Timestamp,
    /// When it was sent.
    pub sent_at: Timestamp,
}

/// Posted events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct NamedEventList {
    /// Newest posted first.
    pub events: Vec<NamedEventView>,
}

/// A trigger's events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct EventList {
    /// Newest received first.
    pub events: Vec<EventView>,
}
