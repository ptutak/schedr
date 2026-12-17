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
use schedr_db::messages::{InboxMessage, NewMessage, OutboxMessage, Sender, Sent};
use schedr_db::named_events::NewNamedEvent;
use schedr_model::annotations::Annotations;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::auth::{ProvenPostman, User};
use crate::error::ApiError;
use crate::named_events::{checked_event, event_refusal};
use crate::routes::RequestKey;
use crate::state::ApiState;
use crate::views::{SendMessageRequest, SentMessageView};

#[cfg(test)]
mod tests;

/// The mailbox's routes, as the postman calls them.
pub const OUTBOX_PATH: &str = "/outbox";
/// Acks of the outbox's messages.
pub const ACK_PATH: &str = "/outbox/ack";
/// Deliveries to the inbox.
pub const INBOX_PATH: &str = "/inbox";
/// What this deployment listens to, for a postman's destinations (decision note 80).
pub const LISTENING_PATH: &str = "/listening";
/// A postman's report of itself, for the Deployments page (decision notes 90, 94 and 95).
pub const REPORT_PATH: &str = "/outbox/report";
/// The reports kept of a postman's copies, read back by it for its view (decision note 97).
pub const REPORTS_PATH: &str = "/outbox/reports";
/// A postman's view on its read-only view port, for the federated postman UI (decision note 97).
pub const VIEW_PATH: &str = "/view";

/// `given`, a message's or a Parcel's annotations, checked (decision 556): here and not as they
/// are read, so the answer says which is wrong and its limit.
pub(crate) fn checked_annotations(
    given: BTreeMap<String, String>,
) -> Result<Annotations, ApiError> {
    Annotations::new(given)
        .map_err(|why| ApiError::BadRequest(schedr_config::masked::mask_text(&why)))
}

impl From<&OutboxMessage> for SentMessageView {
    fn from(message: &OutboxMessage) -> Self {
        Self {
            id: message.id.clone(),
            name: message.name.clone(),
            key: message.key.clone(),
            data: message.data.clone(),
            annotations: message.annotations.clone(),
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
    request_body = SendMessageRequest,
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
    let request: SendMessageRequest = crate::routes::read_body(&body)
        .map_err(|why| ApiError::BadRequest(format!("the message: {why}")))?;
    let (request, annotations) = request.into_parts();
    let annotations = checked_annotations(annotations)?;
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
            NewMessage {
                event: &event,
                annotations: &annotations,
            },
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
    /// The most messages one delivery to this deployment's inbox may carry.
    pub inbox_max_messages: usize,
    /// The messages due, oldest sent first.
    pub messages: Vec<SentMessageView>,
    /// What this deployment listens to, as `GET /listening` gives it (decision note 80: a
    /// source's batch saves the postman that call).
    pub listening: Vec<ListenerView>,
}

/// A name or prefix a deployment listens to, with its `messages=` (decision note 80).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListenerView {
    /// A name, or a prefix ending with `.`.
    pub listened: String,
    /// What it takes.
    pub messages: schedr_model::messages::Accepts,
}

/// `GET /listening`: everything this deployment listens to, and what one delivery to its
/// inbox may carry, so a postman that fetches no batch here splits its deliveries to fit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListeningView {
    /// Each name or prefix with its `messages=`, once, in order.
    pub listening: Vec<ListenerView>,
    /// The most messages one delivery may carry.
    pub inbox_max_messages: usize,
    /// The most bytes one delivery may carry.
    pub inbox_max_bytes: usize,
    /// The name it sends under (`[messages] sender`); none when it sends nothing. Said here too
    /// so every copy of a postman knows it, not only the one holding its outbox's lease
    /// (agy's review of M5.4g: the others said it sent nothing).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender: Option<String>,
}

/// A postman's report of itself (decision notes 90, 94 and 95), `POST /outbox/report` with the
/// fetch's `postman`, `copy`, `version` and `federation`: what the Deployments page draws. Read
/// leniently, a field it doesn't know ignored and a missing list empty: postmen, webservers
/// and UIs of different versions pass it on (agy's review of M5.4f).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct PostmanReport {
    /// The deployment it was sent to, by its name in the postman's config: the page matches
    /// the postman's names to its own by it.
    #[serde(default)]
    pub to: String,
    /// The deployments it serves, by their names in its config.
    #[serde(default)]
    pub deployments: Vec<String>,
    /// Its buses.
    #[serde(default)]
    pub buses: Vec<BusReport>,
    /// The peers it trusts.
    #[serde(default)]
    pub peers: Vec<PeerReport>,
    /// What each deployment listens to, as it last said.
    #[serde(default)]
    pub listening: Vec<DeploymentListening>,
    /// The last hour's messages, by name and origin.
    #[serde(default)]
    pub counts: Vec<MessageCount>,
    /// The last hour's messages read on a bus and delivered unverified, by why.
    #[serde(default)]
    pub unverified: Vec<UnverifiedCount>,
}

/// A bus a postman publishes on and reads from: a bus is its kind, brokers and prefix (decision
/// note 94).
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    utoipa::ToSchema,
)]
#[serde(default)]
pub struct BusReport {
    /// Its name in the postman's config.
    pub name: String,
    /// `kafka` or `rabbitmq`.
    pub kind: String,
    /// Its brokers, as configured, without credentials.
    pub brokers: Vec<String>,
    /// Its prefix.
    pub prefix: String,
}

/// A peer a postman trusts, by name and its keys' short fingerprints, never the keys.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(default)]
pub struct PeerReport {
    /// Its name: the federation it speaks for.
    pub name: String,
    /// Its keys' fingerprints.
    pub fingerprints: Vec<String>,
}

/// What one deployment listens to, as it told the postman.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(default)]
pub struct DeploymentListening {
    /// The deployment, by its name in the postman's config.
    pub deployment: String,
    /// Each name or prefix with its `messages=`.
    pub listening: Vec<ReportedListener>,
}

/// A name or prefix a deployment listens to, as a report carries it: its `messages=` as JSON,
/// not read as rules, so a rule a newer version adds doesn't break an older reader (agy's
/// second review of M5.4f).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(default)]
pub struct ReportedListener {
    /// A name, or a prefix ending with `.`.
    pub listened: String,
    /// What it takes, as `GET /listening` says it: a list of rules (`"trusted"`, `"anyone"`,
    /// `"own"`, `{"sender": ...}`), any JSON to a reader, so a rule it doesn't know passes.
    #[schema(value_type = Vec<serde_json::Value>)]
    pub messages: serde_json::Value,
}

impl Default for ReportedListener {
    /// No name, no rule: a list, as `messages` always is.
    fn default() -> Self {
        Self {
            listened: String::new(),
            messages: serde_json::Value::Array(Vec::new()),
        }
    }
}

impl From<&ListenerView> for ReportedListener {
    fn from(listener: &ListenerView) -> Self {
        Self {
            listened: listener.listened.clone(),
            messages: serde_json::to_value(&listener.messages).unwrap_or_default(),
        }
    }
}

/// Messages of one name and origin in the last hour.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(default)]
pub struct MessageCount {
    /// Their name.
    pub name: String,
    /// The deployment whose outbox they were taken from, by its name in the postman's config,
    /// on a count of messages taken; none on a count of messages delivered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_deployment: Option<String>,
    /// Their federation, when verified.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub federation: Option<String>,
    /// Their sender, when verified.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender: Option<String>,
    /// Taken from an outbox: every destination took them.
    pub taken: u64,
    /// Delivered: messages a deployment's inbox took.
    pub delivered: u64,
}

/// Messages read on a bus and delivered unverified in the last hour, for one reason.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(default)]
pub struct UnverifiedCount {
    /// The bus, by its name in the postman's config.
    pub bus: String,
    /// Why: `unsigned`, `unknown_key`, `bad_signature`.
    pub why: String,
    /// How many.
    pub count: u64,
}

/// A postman's view of itself (decision notes 61 and 97), `GET /view` on its view port: what
/// the federated postman UI draws. Read leniently, as its report is. Never an address, a token
/// or a key.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PostmanView {
    /// Its id (`[postman] id`).
    pub id: String,
    /// Its federation.
    pub federation: String,
    /// Its version.
    pub version: String,
    /// The copy that answered.
    pub copy: String,
    /// Its own key's short fingerprint, which its peers should trust it by; none without a
    /// key (no bus).
    pub key: Option<String>,
    /// When the round it shows ended: its age is how far behind the postman is (a round stuck
    /// in a call keeps its last snapshot; agy's and Grok's reviews of M5.4g).
    pub at: Option<jiff::Timestamp>,
    /// Its buses.
    pub buses: Vec<BusReport>,
    /// The peers it trusts, by short fingerprint.
    pub peers: Vec<PeerReport>,
    /// The deployments it serves.
    pub deployments: Vec<ViewDeployment>,
    /// The last hour's messages, summed over its copies' fresh reports (`counted` says).
    pub counts: Vec<MessageCount>,
    /// The last hour's messages read on a bus and delivered unverified.
    pub unverified: Vec<UnverifiedCount>,
    /// Its copies whose reports were summed, each with when its report came.
    pub copies: Vec<ViewCopy>,
    /// `copies`: summed over its copies' reports; `own`: the answering copy's alone, no
    /// deployment having given the reports back (said so on the page).
    pub counted: String,
}

/// A deployment as a postman's view says it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ViewDeployment {
    /// Its name in the postman's config.
    pub name: String,
    /// The name it sends under (`[messages] sender`), as its last batch said; none when it
    /// sends nothing or wasn't fetched by this copy.
    pub sender: Option<String>,
    /// What it listens to, as it last said.
    pub listening: Vec<ReportedListener>,
    /// When this copy last fetched its outbox or heard what it listens to.
    pub last_heard: Option<jiff::Timestamp>,
    /// What fails with it now (it can't be reached, it refuses), if anything.
    pub down: Option<String>,
}

/// A copy of a postman whose report a view summed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ViewCopy {
    /// Its id.
    pub copy: String,
    /// When its report came.
    pub received_at: Option<jiff::Timestamp>,
}

/// The `409` of a fetch while another copy of the same postman holds the lease (decision note
/// 80): that copy serves this source until `until`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeaseHeld {
    /// The holding copy's UUID.
    pub holder: String,
    /// When its lease ends unless it fetches again.
    pub until: jiff::Timestamp,
}

/// A fetch: who asks (decision note 80: the postman's id and copy, taking the lease, and what it
/// says of itself) and how many messages.
#[derive(Debug, Clone, Deserialize)]
pub struct OutboxQuery {
    /// At most this many (the batch's most by default and at most).
    pub limit: Option<usize>,
    /// The postman's id (`[postman] id`), shared by its copies.
    pub postman: Option<String>,
    /// This copy's UUID, new each start.
    pub copy: Option<String>,
    /// The postman's federation (`[postman] federation`).
    pub federation: Option<String>,
    /// The postman's version.
    pub version: Option<String>,
}

/// The most characters of a postman's id, federation or version.
const NAME_MOST: usize = 200;

/// The postman's acks: the messages every destination of their round took (decision note 66).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AckRequest {
    /// Their envelope IDs.
    pub ids: Vec<String>,
    /// Those of them no deployment listened to (decision note 68): each a task sent gets a
    /// line in its run's timeline.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unheard: Vec<String>,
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
        .route(LISTENING_PATH, get(listening))
        .route(REPORT_PATH, post(report))
        .route(REPORTS_PATH, get(reports))
        .route(ACK_PATH, post(ack))
        .route(INBOX_PATH, post(inbox))
        .route(crate::parcels::OUT_PATH, get(crate::parcels::out))
        .route(crate::parcels::IN_PATH, post(crate::parcels::deliver))
        .route(
            crate::parcels::RECEIPTS_PATH,
            post(crate::parcels::receipts),
        )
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

/// `GET /outbox?postman=&copy=&version=[&federation=][&limit=]`: the messages due, each given
/// its next try (decision note 67), to the copy holding the postman's lease on this outbox, which
/// the fetch takes or renews (decision note 80); another copy is answered `409` with the holder.
async fn outbox(
    State(state): State<ApiState>,
    Query(query): Query<OutboxQuery>,
) -> Result<Response, ApiError> {
    let (postman, copy, version) = introduction(&query)?;
    let now = (state.clock)();
    let lease = state
        .db
        .take_postman_lease(
            postman,
            &copy,
            (query.federation.as_deref(), version),
            now,
            (
                state.messages.postman_lease,
                now.checked_sub(state.messages.outbox_max_age)
                    .unwrap_or(jiff::Timestamp::MIN),
            ),
        )
        .await?;
    if let schedr_db::messages::PostmanLease::HeldBy { holder, until } = lease {
        return Ok((StatusCode::CONFLICT, Json(LeaseHeld { holder, until })).into_response());
    }
    let most = state.messages.batch;
    let limit = query.limit.unwrap_or(most).clamp(1, most);
    let messages = match &state.messages.sender {
        Some(_) => state
            .db
            .outbox_due(
                u32::try_from(limit).unwrap_or(u32::MAX),
                now,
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
        inbox_max_messages: state.messages.batch,
        messages,
        listening: listeners(&state).await?,
    })
    .into_response())
}

/// `POST /outbox/report?postman=&copy=&version=[&federation=]`: a postman's report (decision
/// notes 90 and 95), kept as its copy's latest for the Deployments page; `204`.
async fn report(
    State(state): State<ApiState>,
    Query(query): Query<OutboxQuery>,
    body: Bytes,
) -> Result<StatusCode, ApiError> {
    let (postman, copy, version) = introduction(&query)?;
    let report: PostmanReport = crate::routes::read_body(&body)
        .map_err(|why| ApiError::BadRequest(format!("the report: {why}")))?;
    let kept = KeptReport {
        federation: query.federation.clone(),
        version: version.to_owned(),
        report,
    };
    let json = serde_json::to_string(&kept)
        .map_err(|e| ApiError::Unavailable(format!("the report doesn't serialize: {e}")))?;
    let now = (state.clock)();
    state
        .db
        .keep_postman_report(
            (postman, &copy),
            &json,
            now,
            now.checked_sub(REPORT_KEPT).unwrap_or(jiff::Timestamp::MIN),
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Whose copies' reports `GET /outbox/reports` gives.
#[derive(Debug, Clone, Deserialize)]
pub struct ReportsQuery {
    /// The postman's id.
    pub postman: String,
}

/// `GET /outbox/reports?postman=`: the reports this deployment keeps of that postman's copies,
/// for its view (decision note 97: one URL serves the whole postman, whichever copy answers).
async fn reports(
    State(state): State<ApiState>,
    Query(query): Query<ReportsQuery>,
) -> Result<Json<Vec<crate::views::PostmanReportView>>, ApiError> {
    schedr_config::config::check_message_name("the query's `postman`", &query.postman)
        .map_err(ApiError::BadRequest)?;
    let (_, reports) = crate::routes::postmen(&state).await?;
    Ok(Json(
        reports
            .into_iter()
            .filter(|r| r.postman == query.postman)
            .collect(),
    ))
}

/// How long a copy's report is kept: the hour its counts cover. A copy gone (a postman
/// restarted takes a new one) is forgotten after it, not kept for the outbox's age (agy's
/// review of M5.4f).
const REPORT_KEPT: jiff::SignedDuration = jiff::SignedDuration::from_hours(1);

/// A report as a deployment keeps it: with the federation and version its copy said.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct KeptReport {
    /// The postman's federation.
    pub federation: Option<String>,
    /// The postman's version.
    pub version: String,
    /// The report.
    pub report: PostmanReport,
}

/// A fetch's postman id, copy and version, checked: the id and the federation names as a
/// sender's (`[postman] id`, `federation`: letters, digits, `-` and `_`, at most [`NAME_MOST`]
/// characters), the version printable and at most as long, the copy a UUID, given back in its
/// one written form (agy's review of M5.4d: whatever a field held was stored as it came).
pub(crate) fn introduction(query: &OutboxQuery) -> Result<(&str, String, &str), ApiError> {
    let bad = |why: String| ApiError::BadRequest(why);
    let given = |what: &str, value: Option<&str>| -> Result<(), ApiError> {
        if value.is_none() {
            return Err(bad(format!(
                "a fetch names its `{what}` (`schedr-postman` sends `postman`, `copy` and \
                 `version`)"
            )));
        }
        Ok(())
    };
    given("postman", query.postman.as_deref())?;
    given("version", query.version.as_deref())?;
    let named = |what: &str, name: &str| -> Result<(), ApiError> {
        schedr_config::config::check_message_name(&format!("the fetch's `{what}`"), name)
            .map_err(bad)
    };
    let postman = query.postman.as_deref().unwrap_or_default();
    named("postman", postman)?;
    if let Some(federation) = query.federation.as_deref() {
        named("federation", federation)?;
    }
    let version = query.version.as_deref().unwrap_or_default();
    if version.trim().is_empty()
        || version.chars().count() > NAME_MOST
        || version.chars().any(char::is_control)
    {
        return Err(bad(format!(
            "the fetch's `version` is printable, not empty and at most {NAME_MOST} characters"
        )));
    }
    let copy = query.copy.as_deref().unwrap_or_default();
    let copy = envelope_id(copy)
        .ok_or_else(|| bad(format!("the fetch's `copy` is a UUID, got {copy:?}")))?;
    Ok((postman, copy, version))
}

async fn listeners(state: &ApiState) -> Result<Vec<ListenerView>, ApiError> {
    Ok(state
        .db
        .listening()
        .await?
        .into_iter()
        .map(|l| ListenerView {
            listened: l.listened,
            messages: l.messages,
        })
        .collect())
}

/// `GET /listening`: what this deployment listens to (decision note 80), with an `ETag` of its
/// body: asked again with it in `If-None-Match`, unchanged, a `304` and no body.
async fn listening(
    State(state): State<ApiState>,
    headers: axum::http::HeaderMap,
) -> Result<Response, ApiError> {
    use sha2::Digest as _;
    let view = ListeningView {
        listening: listeners(&state).await?,
        inbox_max_messages: state.messages.batch,
        inbox_max_bytes: state.messages.body,
        sender: state.messages.sender.clone(),
    };
    let body = serde_json::to_vec(&view)
        .map_err(|e| ApiError::Unavailable(format!("the listening doesn't serialize: {e}")))?;
    let digest = sha2::Sha256::digest(&body);
    // The first 16 bytes of its SHA-256, in hex, quoted as an `ETag` is.
    let mut tag = String::from("\"");
    for byte in digest.iter().take(16) {
        use std::fmt::Write as _;
        let _ = write!(tag, "{byte:02x}");
    }
    tag.push('"');
    let etag = axum::http::HeaderValue::from_str(&tag)
        .map_err(|e| ApiError::Unavailable(format!("the listening's tag: {e}")))?;
    let unchanged = headers
        .get(axum::http::header::IF_NONE_MATCH)
        .is_some_and(|asked| asked.as_bytes() == tag.as_bytes());
    if unchanged {
        return Ok((StatusCode::NOT_MODIFIED, [(axum::http::header::ETAG, etag)]).into_response());
    }
    Ok((
        [
            (axum::http::header::ETAG, etag),
            (
                axum::http::header::CONTENT_TYPE,
                axum::http::HeaderValue::from_static("application/json"),
            ),
        ],
        body,
    )
        .into_response())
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
    // Each once, and each one of the ids acked (agy's review of M5.4d: unbounded, repeated).
    let acking: std::collections::HashSet<&str> = ids.iter().map(String::as_str).collect();
    let mut unheard = std::collections::BTreeSet::new();
    for id in &request.unheard {
        match envelope_id(id) {
            Some(id) if acking.contains(id.as_str()) => {
                unheard.insert(id);
            }
            _ => {
                return Err(ApiError::BadRequest(format!(
                    "unheard: `{}` isn't one of the ids acked",
                    schedr_config::masked::mask_text(id)
                )));
            }
        }
    }
    let unheard: Vec<String> = unheard.into_iter().collect();
    let acked = state
        .db
        .ack_outbox_unheard(&ids, &unheard, (state.clock)())
        .await?;
    Ok(Json(Acked { acked }))
}

/// An envelope ID as stored: canonical (lowercase, hyphenated), whatever form of a UUID it was
/// given in (agy's review of M5.4b: SQLite compares text, Postgres casts), or none for one that
/// isn't a UUID. Every envelope ID entering through the mailbox goes through it.
pub(crate) fn envelope_id(text: &str) -> Option<String> {
    schedr_db::canonical_uuid(text)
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
