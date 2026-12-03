//! Messages between deployments (decision 543). `POST /api/v1/messages` sends one, to tasks and
//! API users alike (decision note 69); the mailbox's routes, served on the webserver's mailbox
//! port to `schedr-postman` alone (decision note 58), give it the outbox, take its acks
//! (decision note 66) and take what it delivers into the inbox.
#![expect(
    clippy::missing_errors_doc,
    reason = "handler docs become OpenAPI descriptions; errors are listed as responses"
)]

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router, body::Bytes};
use schedr_db::messages::{InboxMessage, OutboxMessage, Sender, Sent};
use schedr_db::named_events::NewNamedEvent;
use serde::{Deserialize, Serialize};

use crate::auth::{ProvenPostman, User};
use crate::error::ApiError;
use crate::named_events::{checked_event, event_refusal};
use crate::routes::RequestKey;
use crate::state::ApiState;
use crate::views::{PostEventRequest, SentMessageView};

#[cfg(test)]
mod tests;

/// The mailbox's routes, as the postman calls them.
pub const OUTBOX_PATH: &str = "/outbox";
/// Acks of the outbox's messages.
pub const ACK_PATH: &str = "/outbox/ack";
/// Deliveries to the inbox.
pub const INBOX_PATH: &str = "/inbox";

impl From<&OutboxMessage> for SentMessageView {
    fn from(message: &OutboxMessage) -> Self {
        Self {
            id: message.id.clone(),
            name: message.name.clone(),
            key: message.key.clone(),
            data: message.data.clone(),
            at: message.at,
            sent_at: message.sent_at,
        }
    }
}

/// Send a message to other deployments (decision 543): an event under its name, waiting in
/// this deployment's outbox until a postman delivers it to the deployments whose DAGs accept it.
/// Sent again with the same `Idempotency-Key`, it is the message queued the first time.
#[utoipa::path(post, path = "/api/v1/messages", tag = "events",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's for this request: sent again with it, it is the message queued the first time")),
    request_body = PostEventRequest,
    responses((status = 201, body = SentMessageView), (status = 200, body = SentMessageView,
        description = "Sent again with its key: the message queued then"),
        (status = 400, body = crate::views::ErrorBody), (status = 413, body = crate::views::ErrorBody),
        (status = 422, body = crate::views::ErrorBody, description = "This deployment sends no messages ([messages] sender unset), or the key was used for another message"),
        (status = 429, body = crate::views::ErrorBody, description = "The outbox holds its most ([messages] outbox_max)")))]
pub async fn send_message(
    State(state): State<ApiState>,
    Extension(user): Extension<User>,
    key: RequestKey,
    body: Bytes,
) -> Result<(StatusCode, Json<SentMessageView>), ApiError> {
    let request: PostEventRequest = crate::routes::read_body(&body)
        .map_err(|why| ApiError::BadRequest(format!("the message: {why}")))?;
    if state.messages.sender.is_none() {
        return Err(ApiError::Unprocessable(
            "this deployment sends no messages: set `[messages] sender` to the name it sends \
             under"
                .to_owned(),
        ));
    }
    let now = (state.clock)();
    let event = checked_event(&state, &request, now)?;
    let sent = state
        .db
        .send_message(
            &event,
            &user.0,
            key.0.as_deref(),
            now,
            state.messages.outbox_max,
        )
        .await?;
    let taken = || {
        ApiError::Unprocessable(
            "this `Idempotency-Key` was sent before with another message: use a new key for \
             each message"
                .to_owned(),
        )
    };
    let (status, queued) = match sent {
        Sent::New(queued) => (StatusCode::CREATED, queued),
        Sent::Again(queued) => (StatusCode::OK, queued),
        Sent::KeyTaken => return Err(taken()),
        Sent::Full(waiting) => {
            return Err(ApiError::TooMany(format!(
                "the outbox holds {waiting} messages waiting for a postman, its most \
                 ([messages] outbox_max): send again once a postman took some, and see whether \
                 one is running"
            )));
        }
    };
    // Sent again with another `at` of its own is another message, compared as stored (to the
    // microsecond).
    if status == StatusCode::OK && request.at.is_some() && event.at != queued.at {
        return Err(taken());
    }
    let view = SentMessageView::from(&queued);
    Ok((status, Json(view)))
}

/// What the outbox gives a postman.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutboxBatch {
    /// The name this deployment sends under (`[messages] sender`), stamped by the postman on
    /// each message; none: it sends nothing, and the batch is empty.
    pub sender: Option<String>,
    /// The most bytes one delivery to this deployment's inbox may carry: the postman splits its
    /// deliveries to fit.
    pub inbox_max_bytes: usize,
    /// The messages due, oldest sent first.
    pub messages: Vec<SentMessageView>,
}

/// How many messages a fetch asks for.
#[derive(Debug, Clone, Copy, Deserialize)]
pub struct OutboxQuery {
    /// At most this many (the batch's most by default and at most).
    pub limit: Option<usize>,
}

/// The postman's acks: the messages every destination of their round took (decision note 66).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AckRequest {
    /// Their envelope IDs.
    pub ids: Vec<String>,
}

/// What an ack did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Acked {
    /// How many left the outbox (an ID acked before counts none).
    pub acked: u64,
}

/// A message a postman delivers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveredMessage {
    /// Its envelope ID: each envelope is stored once.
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
    /// Its federation, when verified; none for an unverified message (decision note 75).
    #[serde(default)]
    pub federation: Option<String>,
    /// The deployment that sent it, when verified, with `federation`.
    #[serde(default)]
    pub sender: Option<String>,
    /// Of the delivering postman's own federation (only a verified message).
    #[serde(default)]
    pub own: bool,
}

/// A delivery to the inbox.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Delivery {
    /// The messages.
    pub messages: Vec<DeliveredMessage>,
}

/// What a delivery did: every message is taken, stored or dropped, so the postman acks them all.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delivered {
    /// Stored as events.
    pub stored: u64,
    /// Stored before (the postman's copies, decision 543).
    pub repeated: u64,
    /// Dropped: not an event this deployment takes (a name breaking the rule, data over
    /// `[events] max_size`, ...), logged.
    pub dropped: u64,
    /// Dropped: no DAG here takes it, its name not listened to or its sender not in their
    /// `messages=` (decision note 54).
    pub unaccepted: u64,
    /// Stored before, deleted to keep `[messages] inbox_per_sender` (decision note 58).
    pub pushed_out: u64,
}

/// The mailbox's routes over `state`, for `schedr-postman` alone: a request not proven
/// [`ProvenPostman`] by the port it came through is refused (`403`).
pub fn mailbox_router(state: ApiState) -> Router {
    let body = state.messages.body;
    Router::new()
        .route(OUTBOX_PATH, get(outbox))
        .route(ACK_PATH, post(ack))
        .route(INBOX_PATH, post(inbox))
        // Every mailbox request bounded alike (agy's second review: an ack of a large batch).
        .layer(axum::extract::DefaultBodyLimit::max(body))
        .layer(axum::middleware::from_fn(require_postman))
        .with_state(state)
}

async fn require_postman(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if request.extensions().get::<ProvenPostman>().is_none() {
        return ApiError::Forbidden(
            "the mailbox is for `schedr-postman` alone, proven by its certificate or token"
                .to_owned(),
        )
        .into_response();
    }
    next.run(request).await
}

/// `GET /outbox?limit=`: the messages due, each given its next try (decision note 67).
async fn outbox(
    State(state): State<ApiState>,
    Query(query): Query<OutboxQuery>,
) -> Result<Json<OutboxBatch>, ApiError> {
    let most = state.messages.batch;
    let limit = query.limit.unwrap_or(most).clamp(1, most);
    let messages = match &state.messages.sender {
        Some(_) => state
            .db
            .outbox_due(
                u32::try_from(limit).unwrap_or(u32::MAX),
                (state.clock)(),
                state.messages.retry,
            )
            .await?
            .iter()
            .map(SentMessageView::from)
            .collect(),
        None => Vec::new(),
    };
    Ok(Json(OutboxBatch {
        sender: state.messages.sender.clone(),
        inbox_max_bytes: state.messages.body,
        messages,
    }))
}

/// `POST /outbox/ack`: the messages every destination took leave the outbox.
async fn ack(State(state): State<ApiState>, body: Bytes) -> Result<Json<Acked>, ApiError> {
    let request: AckRequest = crate::routes::read_body(&body)
        .map_err(|why| ApiError::BadRequest(format!("the ack: {why}")))?;
    if request.ids.len() > state.messages.batch {
        return Err(ApiError::BadRequest(format!(
            "ids: {} given, {} at most at once",
            request.ids.len(),
            state.messages.batch
        )));
    }
    let ids = request
        .ids
        .iter()
        .map(|id| {
            envelope_id(id).ok_or_else(|| {
                ApiError::BadRequest(format!(
                    "ids: `{}` isn't an envelope ID (a UUID)",
                    schedr_config::masked::mask_text(id)
                ))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let acked = state.db.ack_outbox(&ids).await?;
    Ok(Json(Acked { acked }))
}

/// An envelope ID as stored: canonical (lowercase, hyphenated), whatever form of a UUID it was
/// given in (agy's review of M5.4b: SQLite compares text, Postgres casts), or none for one that
/// isn't a UUID. Every envelope ID entering through the mailbox goes through it.
fn envelope_id(text: &str) -> Option<String> {
    uuid::Uuid::parse_str(text)
        .ok()
        .map(|id| id.hyphenated().to_string())
}

/// `message` (its envelope `id` canonical) as an event of this deployment, or why it isn't one
/// it takes: the checks of an event posted here ([`event_refusal`]), and a sender's and a
/// federation's names.
fn delivered<'a>(
    state: &ApiState,
    (message, id): (&'a DeliveredMessage, &'a str),
    now: jiff::Timestamp,
) -> Result<InboxMessage<'a>, String> {
    let event = NewNamedEvent {
        name: &message.name,
        key: &message.key,
        data: &message.data,
        at: schedr_db::stored_time(message.at),
    };
    if let Some(refused) = event_refusal(state, &event, now) {
        return Err(refused.to_string());
    }
    for (what, name) in [
        ("federation", &message.federation),
        ("sender", &message.sender),
    ] {
        if let Some(name) = name
            && let Err(why) = schedr_config::config::check_message_name(what, name)
        {
            return Err(why);
        }
    }
    // Decision note 75: verified, both named; unverified, neither and not the postman's own.
    let from = match (&message.federation, &message.sender, message.own) {
        (Some(federation), Some(sender), own) => Sender::Verified {
            federation,
            sender,
            own,
        },
        (None, None, false) => Sender::Unverified,
        _ => {
            return Err(
                "a verified message names its federation and its sender, an unverified one \
                 neither (and isn't the postman's own)"
                    .to_owned(),
            );
        }
    };
    Ok(InboxMessage { id, event, from })
}

/// `POST /inbox`: what the postman delivers, each message stored as an event never local
/// (decision note 65), or dropped, still taken (decision 543).
async fn inbox(State(state): State<ApiState>, body: Bytes) -> Result<Json<Delivered>, ApiError> {
    let delivery: Delivery = crate::routes::read_body(&body)
        .map_err(|why| ApiError::BadRequest(format!("the delivery: {why}")))?;
    if delivery.messages.len() > state.messages.batch {
        return Err(ApiError::BadRequest(format!(
            "messages: {} given, {} at most at once",
            delivery.messages.len(),
            state.messages.batch
        )));
    }
    let now = (state.clock)();
    let ids: Vec<Option<String>> = delivery
        .messages
        .iter()
        .map(|message| envelope_id(&message.id))
        .collect();
    let mut taken = Vec::with_capacity(delivery.messages.len());
    let mut dropped = 0;
    for (message, id) in delivery.messages.iter().zip(&ids) {
        let refused = match id {
            Some(id) => match delivered(&state, (message, id), now) {
                Ok(event) => {
                    taken.push(event);
                    continue;
                }
                Err(why) => why,
            },
            None => "its envelope ID isn't a UUID".to_owned(),
        };
        dropped += 1;
        tracing::warn!(
            name = %schedr_config::masked::mask_text(&message.name),
            "a message delivered isn't an event this deployment takes, dropped: {}",
            schedr_config::masked::mask_text(&refused)
        );
    }
    let received = state
        .db
        .receive_messages(&taken, now, state.messages.inbox_per_sender)
        .await?;
    let metrics = &state.metrics;
    metrics.inbox_dropped("refused", dropped);
    metrics.inbox_dropped("unaccepted", received.unaccepted);
    metrics.inbox_dropped("pushed_out", received.pushed_out);
    if received.unaccepted > 0 {
        tracing::debug!(
            count = received.unaccepted,
            "messages delivered that no DAG here takes, dropped"
        );
    }
    if received.pushed_out > 0 && metrics.warn_pushed_out(now.as_second()) {
        tracing::warn!(
            count = received.pushed_out,
            per_sender = state.messages.inbox_per_sender,
            "the inbox holds [messages] inbox_per_sender messages of a name from one sender: \
             the oldest went (counted in schedr_inbox_dropped; said once a minute at most)"
        );
    }
    Ok(Json(Delivered {
        stored: received.stored,
        repeated: received.repeated,
        dropped,
        unaccepted: received.unaccepted,
        pushed_out: received.pushed_out,
    }))
}
