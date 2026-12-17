//! Parcels between deployments (decision 549): `POST /api/v1/parcels` sends one to a depot of
//! another deployment, or a reply to a Parcel received here; `GET /api/v1/parcels/{id}` shows a
//! sent one with its receipts. On the mailbox port, for `schedr-postman` alone: the outbox's
//! repeats (`GET /parcels/out`), what it delivers here answered with each Parcel's state or a
//! hint (`POST /parcels/in`), and the receipts and hints it carries back (`POST
//! /parcels/receipts`).
#![expect(
    clippy::missing_errors_doc,
    reason = "handler docs become OpenAPI descriptions; errors are listed as responses"
)]

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json, body::Bytes};
use schedr_db::parcels::{
    Answer, Awaits, CopyDone, Delivered, Due, Incoming, NewParcel, NotHere, OutParcel, OutState,
    Receipt, Said, SentParcel,
};
use serde::{Deserialize, Serialize};

use schedr_model::RunId;
use schedr_model::annotations::Annotations;
use std::collections::BTreeMap;

use crate::auth::User;
use crate::error::ApiError;
use crate::messages::{OutboxQuery, envelope_id, introduction};
use crate::routes::RequestKey;
use crate::state::ApiState;

#[cfg(test)]
mod tests;

/// The outbox's repeats, as the postman calls them.
pub const OUT_PATH: &str = "/parcels/out";
/// Deliveries of Parcels, replies and probes.
pub const IN_PATH: &str = "/parcels/in";
/// Receipts and hints about Parcels this deployment sent.
pub const RECEIPTS_PATH: &str = "/parcels/receipts";

/// A Parcel to send: to a depot (`to`, `depot`), or a reply to one received here (`reply_to`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SendParcelRequest {
    /// The deployment, `federation/sender`; not with `reply_to`.
    #[serde(default)]
    pub to: Option<String>,
    /// The depot there; not with `reply_to`.
    #[serde(default)]
    pub depot: Option<String>,
    /// A Parcel received here this one answers: sent back to its sender, `in_reply_to` filled.
    #[serde(default)]
    pub reply_to: Option<String>,
    /// A Parcel this one refers to, as a plain reference (a Parcel to a depot).
    #[serde(default)]
    pub in_reply_to: Option<String>,
    /// The author's own key.
    #[serde(default)]
    pub key: Option<String>,
    /// Its data.
    #[serde(default)]
    pub data: serde_json::Value,
    /// Texts by name for the programs carrying it on a bus, which the receiving deployment isn't
    /// given: at most 32, a key named as an event is, a value of at most 1,024 bytes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: BTreeMap<String, String>,
    /// The receipt that stops its repeats: `delivered` (the default) or `read`.
    #[serde(default)]
    pub wait_for: Option<String>,
}

/// A task's send as the master gives it (`parcels/addressing/id`, `parcels/replies/box`): the
/// Parcel's ID it computed and the sending run. A request extension only the master's
/// in-process router sets, never a person's request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskParcel {
    /// The Parcel's ID.
    pub id: String,
    /// The sending attempt's run: its end closes the Parcel's reply box.
    pub run_id: RunId,
}

/// A receipt or hint kept for a sent Parcel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct ReceiptView {
    /// `delivered`, `partly_read`, `partly_read_final`, `read`, `expired`, `refused`; or a hint:
    /// `not_here`, `full` or a word this version doesn't know.
    pub said: String,
    /// Why, for an `expired`, a `refused` or a hint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The deployment that said it, `federation/sender`.
    pub from: String,
    /// The DAG whose copy it concerns, for a copy's `read`, `expired` or `refused` (decision note 104).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dag: Option<String>,
    /// The postman that carried it.
    pub postman: String,
    /// When.
    pub at: jiff::Timestamp,
}

/// A sent Parcel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct SentParcelView {
    /// Its ID.
    pub id: String,
    /// The addressed deployment.
    pub to: String,
    /// The depot there; none for a reply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub depot: Option<String>,
    /// The author's key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// The Parcel it answers or refers to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<String>,
    /// Its data.
    pub data: serde_json::Value,
    /// Its annotations, for programs carrying it on a bus.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: BTreeMap<String, String>,
    /// When it was sent.
    pub sent_at: jiff::Timestamp,
    /// When its sender stops repeating it.
    pub deadline: jiff::Timestamp,
    /// `sending`, `delivered`, `partly_read`, `partly_read_final`, `read`, `expired` or `refused`.
    pub state: String,
    /// Its receipts and hints, oldest first.
    #[serde(default)]
    pub receipts: Vec<ReceiptView>,
}

const fn state_text(state: OutState) -> &'static str {
    match state {
        OutState::Sending => "sending",
        OutState::Delivered => "delivered",
        OutState::PartlyRead => "partly_read",
        OutState::PartlyReadFinal => "partly_read_final",
        OutState::Read => "read",
        OutState::Expired => "expired",
        OutState::Refused => "refused",
    }
}

/// `parcel` as the API shows it: its data, key and receipts' reasons masked, as every view of
/// stored JSON is (decision 131; agy's review of M5.5c1).
fn view(parcel: OutParcel, receipts: Vec<ReceiptView>) -> SentParcelView {
    let mut data = parcel.data;
    schedr_config::masked::mask_data(&mut data);
    // An annotation is hidden whole where its name says it is a secret, as a field of the data is.
    let annotation = |(key, value): (&str, &str)| {
        let shown = if !value.is_empty() && schedr_config::masked::names_secret_in_words(key) {
            schedr_config::masked::MASK.to_owned()
        } else {
            schedr_config::masked::mask_text(value)
        };
        (key.to_owned(), shown)
    };
    SentParcelView {
        id: parcel.id,
        to: format!("{}/{}", parcel.to_federation, parcel.to_sender),
        depot: parcel.depot,
        key: parcel.key.as_deref().map(schedr_config::masked::mask_text),
        in_reply_to: parcel.in_reply_to,
        data,
        annotations: parcel.annotations.iter().map(annotation).collect(),
        sent_at: parcel.sent_at,
        deadline: parcel.deadline,
        state: state_text(parcel.state).to_owned(),
        receipts,
    }
}

/// Why `data` isn't a Parcel's (decision note 102), as an API error.
fn data_refusal(state: &ApiState, data: &serde_json::Value) -> Option<ApiError> {
    use schedr_model::parcels::{DataProblem, data_problem};
    data_problem(data, state.max_event_size).map(|problem| match problem {
        DataProblem::TooLarge(..) => ApiError::TooLarge(problem.to_string()),
        DataProblem::Nul | DataProblem::TooDeep => ApiError::BadRequest(problem.to_string()),
    })
}

fn bad(why: impl Into<String>) -> ApiError {
    ApiError::BadRequest(why.into())
}

/// An ID given as a UUID, canonical, or a `400` naming `what`.
fn uuid_of(what: &str, text: &str) -> Result<String, ApiError> {
    envelope_id(text).ok_or_else(|| {
        bad(format!(
            "{what}: `{}` isn't a Parcel's ID (a UUID)",
            schedr_config::masked::mask_text(text)
        ))
    })
}

/// Where `request` goes: its address, its depot (none for a reply) and the Parcel it answers or
/// refers to; a reply's address is the received Parcel's sender.
async fn destination(
    state: &ApiState,
    request: &SendParcelRequest,
    run: Option<&RunId>,
) -> Result<((String, String), Option<String>, Option<String>), ApiError> {
    Ok(match (&request.reply_to, &request.to, &request.depot) {
        (Some(reply_to), None, None) => {
            let answered = uuid_of("reply_to", reply_to)?;
            let senders = state.db.received_parcel_senders(&answered, run).await?;
            let (federation, sender) = match <[(String, String); 1]>::try_from(senders) {
                Ok([one]) => one,
                Err(senders) if senders.is_empty() => {
                    return Err(ApiError::NotFound(format!(
                        "reply_to: no Parcel `{answered}` was received here, or it is no longer \
                         kept"
                    )));
                }
                // Decision note 110: each sender's ID is its own; a reply never guesses which.
                // Two named, a third read only to say there are more (agy's fifth review).
                Err(senders) => {
                    let named: Vec<String> = senders
                        .iter()
                        .take(2)
                        .map(|(f, s)| format!("{f}/{s}"))
                        .collect();
                    let more = if senders.len() > 2 { " and more" } else { "" };
                    return Err(ApiError::Unprocessable(format!(
                        "reply_to: Parcels `{answered}` were received from several senders \
                         ({}{more}): reply from the task or DAG holding the one you mean",
                        named.join(", ")
                    )));
                }
            };
            if request.in_reply_to.is_some() {
                return Err(bad(
                    "a reply's `in_reply_to` is its `reply_to`: give only that",
                ));
            }
            ((federation, sender), None, Some(answered))
        }
        (None, Some(to), Some(depot)) => {
            let address = schedr_model::parcels::Address::new(to.clone())
                .map_err(|why| bad(format!("to: {why}")))?;
            schedr_model::parcels::check_depot(depot).map_err(bad)?;
            let (federation, sender) = address.parts();
            let in_reply_to = request
                .in_reply_to
                .as_deref()
                .map(|id| uuid_of("in_reply_to", id))
                .transpose()?;
            (
                (federation.to_owned(), sender.to_owned()),
                Some(depot.clone()),
                in_reply_to,
            )
        }
        _ => {
            return Err(bad(
                "a Parcel goes to a depot (`to` and `depot`) or answers one received here \
                 (`reply_to` alone)",
            ));
        }
    })
}

/// Send a Parcel (decision 549): to a depot of another deployment (`to`, `depot`), or a reply to
/// a Parcel received here (`reply_to`). It waits in this deployment's outbox and is resent until
/// the receipt it waits for, or its deadline (`[messages] outbox_max_age` from now). Sent again
/// with the same `Idempotency-Key`, it is the Parcel queued the first time.
#[utoipa::path(post, path = "/api/v1/parcels", tag = "events",
    params(("Idempotency-Key" = Option<String>, Header, description = "A key of the client's for this request: sent again with it, it is the Parcel queued the first time")),
    request_body = SendParcelRequest,
    responses((status = 201, body = SentParcelView), (status = 200, body = SentParcelView,
        description = "Sent again with its key: the Parcel queued then"),
        (status = 400, body = crate::views::ErrorBody), (status = 413, body = crate::views::ErrorBody),
        (status = 404, body = crate::views::ErrorBody, description = "`reply_to` names no Parcel received here"),
        (status = 422, body = crate::views::ErrorBody, description = "This deployment sends nothing ([messages] sender unset), the key was used for another Parcel, or `reply_to` names Parcels several senders sent"),
        (status = 429, body = crate::views::ErrorBody, description = "The outbox holds its most Parcels waiting ([parcels] outbox_max)")))]
pub async fn send_parcel(
    State(state): State<ApiState>,
    Extension(user): Extension<User>,
    given: Option<Extension<TaskParcel>>,
    key: RequestKey,
    body: Bytes,
) -> Result<(StatusCode, Json<SentParcelView>), ApiError> {
    let request: SendParcelRequest =
        crate::routes::read_body(&body).map_err(|why| bad(format!("the Parcel: {why}")))?;
    if state.messages.sender.is_none() {
        return Err(ApiError::Unprocessable(
            "this deployment sends no Parcels: set `[messages] sender` to the name it sends under"
                .to_owned(),
        ));
    }
    let annotations = crate::messages::checked_annotations(request.annotations.clone())?;
    if let Some(refused) = data_refusal(&state, &request.data) {
        return Err(refused);
    }
    if let Some(k) = &request.key
        && let Err(why) = schedr_model::trigger::check_event_key(k)
    {
        return Err(bad(format!("key: {why}")));
    }
    let awaits = match request.wait_for.as_deref() {
        None | Some("delivered") => Awaits::Delivered,
        Some("read") => Awaits::Read,
        Some(other) => {
            return Err(bad(format!(
                "wait_for: `{other}` isn't a receipt to wait for: `delivered` or `read`"
            )));
        }
    };
    let given = given.map(|Extension(task)| task);
    let run = given.as_ref().map(|task| &task.run_id);
    let (to, depot, in_reply_to) = destination(&state, &request, run).await?;
    let now = (state.clock)();
    let id = given
        .as_ref()
        .map_or_else(|| uuid::Uuid::now_v7().to_string(), |task| task.id.clone());
    let parcel = NewParcel {
        id: &id,
        to_federation: &to.0,
        to_sender: &to.1,
        depot: depot.as_deref(),
        key: request.key.as_deref(),
        in_reply_to: in_reply_to.as_deref(),
        data: &request.data,
        annotations: &annotations,
        deadline: now
            .checked_add(state.messages.outbox_max_age)
            .unwrap_or(jiff::Timestamp::MAX),
        run_id: run,
        awaits,
    };
    let sent = state
        .db
        .send_parcel(
            &parcel,
            &user.0,
            key.0.as_deref(),
            now,
            state.parcels.outbox_max,
        )
        .await?;
    let (status, parcel) = match sent {
        SentParcel::New(parcel) => (StatusCode::CREATED, parcel),
        SentParcel::Again(parcel) => (StatusCode::OK, parcel),
        // A conflict, its number kept by the agent (agy's review of M5.5d1 and d3).
        SentParcel::KeyTaken if given.is_some() => {
            return Err(ApiError::Conflict(
                "this task sent a Parcel of this key before with other contents: a key names one \
                 Parcel, the same on every retry (parcels/addressing/id); give a Parcel with \
                 other contents a key of its own"
                    .to_owned(),
            ));
        }
        SentParcel::KeyTaken => {
            return Err(ApiError::Unprocessable(
                "this `Idempotency-Key` was sent before with another Parcel: use a new key for \
                 each Parcel"
                    .to_owned(),
            ));
        }
        SentParcel::Full(waiting) => {
            return Err(ApiError::TooMany(format!(
                "the outbox holds {waiting} Parcels still waiting for their receipts, its most \
                 ([parcels] outbox_max): send again once some are confirmed, and see whether a \
                 postman is running and their federations answer"
            )));
        }
    };
    Ok((status, Json(view(parcel, Vec::new()))))
}

/// A sent Parcel, with its receipts and hints (decision 549).
#[utoipa::path(get, path = "/api/v1/parcels/{id}", tag = "events",
    params(("id" = String, Path, description = "The Parcel's ID")),
    responses((status = 200, body = SentParcelView), (status = 400, body = crate::views::ErrorBody),
        (status = 404, body = crate::views::ErrorBody, description = "No such Parcel sent from here, or no longer kept")))]
pub async fn get_parcel(
    State(state): State<ApiState>,
    Path(id): Path<String>,
) -> Result<Json<SentParcelView>, ApiError> {
    let id = uuid_of("id", &id)?;
    let Some(parcel) = state.db.sent_parcel(&id).await? else {
        return Err(ApiError::NotFound(format!(
            "no Parcel `{id}` sent from here, or it is no longer kept"
        )));
    };
    let receipts = receipts_of(&state, &id).await?;
    Ok(Json(view(parcel, receipts)))
}

/// Parcel `id`'s receipts and hints as the API shows them, reasons masked.
async fn receipts_of(state: &ApiState, id: &str) -> Result<Vec<ReceiptView>, ApiError> {
    Ok(state
        .db
        .parcel_receipts(id)
        .await?
        .into_iter()
        .map(receipt_view)
        .collect())
}

/// A kept receipt as shown, its reason masked.
fn receipt_view(r: schedr_db::parcels::KeptReceipt) -> ReceiptView {
    ReceiptView {
        said: r.said,
        reason: r.reason.as_deref().map(schedr_config::masked::mask_text),
        from: format!("{}/{}", r.federation, r.sender),
        dag: r.dag,
        postman: r.postman,
        at: r.at,
    }
}

/// The most Parcels of a run its page shows.
const RUN_PARCELS: u32 = 200;

/// The Parcels a run sent, oldest first, each with its receipts and hints (decision 549,
/// `parcels/receipts/kinds`, `/hints`: shown on the sending run), 200 at most.
#[utoipa::path(get, path = "/api/v1/runs/{run_id}/parcels", tag = "runs",
    params(("run_id" = String, Path, description = "The run's ID")),
    responses((status = 200, body = Vec<SentParcelView>), (status = 400, body = crate::views::ErrorBody)))]
pub async fn run_parcels(
    State(state): State<ApiState>,
    Path(run_id): Path<String>,
) -> Result<Json<Vec<SentParcelView>>, ApiError> {
    // As every run's page: an unknown run is a 404 (agy's review of M5.5d1 and d3).
    let run_id = crate::routes::known_run(&state, &run_id).await?.id;
    let parcels = state.db.run_parcels(&run_id, RUN_PARCELS).await?;
    let ids: Vec<String> = parcels.iter().map(|p| p.id.clone()).collect();
    let mut receipts = state.db.parcels_receipts(&ids).await?;
    Ok(Json(
        parcels
            .into_iter()
            .map(|parcel| {
                let kept = receipts.remove(&parcel.id).unwrap_or_default();
                view(parcel, kept.into_iter().map(receipt_view).collect())
            })
            .collect(),
    ))
}

/// A depot as its deployment shows it (`parcels/depots/page`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct DepotView {
    /// Its name.
    pub depot: String,
    /// Its read rule: `all`, `at_least_one` or `first`.
    pub read_by: String,
    /// Each DAG reading it.
    pub readers: Vec<DepotReaderView>,
}

/// One DAG's copies of a depot's Parcels.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct DepotReaderView {
    /// The DAG.
    pub dag: String,
    /// The read rule it declares; one differing from another reader's is a problem, the depot
    /// read `all` (decision note 124).
    pub read_by: String,
    /// Copies waiting for room (`[parcels] depot_per_sender`).
    pub waiting: u64,
    /// Copies unread.
    pub unread: u64,
    /// Copies held, each with the run holding it.
    pub held: Vec<HeldCopyView>,
}

/// A held copy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct HeldCopyView {
    /// Its Parcel.
    pub parcel: String,
    /// Its sender, `federation/sender`.
    pub sender: String,
    /// The run holding it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub run: Option<RunId>,
}

/// The most held copies the depots' view lists for each DAG of each depot.
const DEPOTS_HELD: u32 = 50;

/// This deployment's depots (decision 549, `parcels/depots/page`): each DAG reading one, its
/// waiting and unread copies counted, its held ones (50 at most each) with their runs.
#[utoipa::path(get, path = "/api/v1/depots", tag = "events",
    responses((status = 200, body = Vec<DepotView>)))]
pub async fn list_depots(State(state): State<ApiState>) -> Result<Json<Vec<DepotView>>, ApiError> {
    let depots = state.db.depots(DEPOTS_HELD).await?;
    Ok(Json(
        depots
            .into_iter()
            .map(|d| DepotView {
                depot: d.depot,
                read_by: d.read_by.as_str().to_owned(),
                readers: d
                    .readers
                    .into_iter()
                    .map(|r| DepotReaderView {
                        dag: String::from(r.dag_id),
                        read_by: r.read_by.as_str().to_owned(),
                        waiting: r.waiting,
                        unread: r.unread,
                        held: r
                            .held
                            .into_iter()
                            .map(|h| HeldCopyView {
                                parcel: h.parcel_id,
                                sender: h.sender,
                                run: h.run_id,
                            })
                            .collect(),
                    })
                    .collect(),
            })
            .collect(),
    ))
}

/// One repeat the outbox gives a postman (`parcels/routing/resend`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutItem {
    /// `parcel` (to a depot), `reply` (to a Parcel's ID) or `probe` (its ID only).
    pub kind: String,
    /// The Parcel's ID.
    pub id: String,
    /// The addressed deployment's federation.
    pub to_federation: String,
    /// Its sender name.
    pub to_sender: String,
    /// The depot, for a `parcel`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub depot: Option<String>,
    /// The author's key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// The Parcel it answers (a `reply`) or refers to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<String>,
    /// Its data; none for a probe.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
    /// Its annotations, for programs carrying it on a bus (decision 556); none for a probe.
    #[serde(default, skip_serializing_if = "Annotations::is_empty")]
    pub annotations: Annotations,
    /// When its sender stops repeating it.
    pub deadline: jiff::Timestamp,
}

/// What `GET /parcels/out` gives a postman.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutBatch {
    /// The name this deployment sends under; none: it sends nothing, and the batch is empty.
    pub sender: Option<String>,
    /// The repeats due, oldest due first.
    pub items: Vec<OutItem>,
}

fn out_item(due: Due) -> OutItem {
    match due {
        Due::Whole(parcel) => OutItem {
            kind: if parcel.depot.is_some() {
                "parcel"
            } else {
                "reply"
            }
            .to_owned(),
            id: parcel.id,
            to_federation: parcel.to_federation,
            to_sender: parcel.to_sender,
            depot: parcel.depot,
            key: parcel.key,
            in_reply_to: parcel.in_reply_to,
            data: Some(parcel.data),
            annotations: parcel.annotations,
            deadline: parcel.deadline,
        },
        Due::Probe {
            id,
            to_federation,
            to_sender,
            deadline,
        } => OutItem {
            kind: "probe".to_owned(),
            id,
            to_federation,
            to_sender,
            depot: None,
            key: None,
            in_reply_to: None,
            data: None,
            annotations: Annotations::default(),
            deadline,
        },
    }
}

/// `GET /parcels/out?postman=&copy=&version=[&federation=][&limit=]`: the repeats due, each given
/// its next (`parcels/routing/resend`), to the copy holding the postman's lease on this outbox,
/// which the fetch takes or renews as `GET /outbox` does; another copy is answered `409`.
pub(crate) async fn out(
    State(state): State<ApiState>,
    Query(query): Query<OutboxQuery>,
) -> Result<axum::response::Response, ApiError> {
    use axum::response::IntoResponse as _;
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
        return Ok((
            StatusCode::CONFLICT,
            Json(crate::messages::LeaseHeld { holder, until }),
        )
            .into_response());
    }
    let most = state.messages.batch;
    let limit = query.limit.unwrap_or(most).clamp(1, most);
    let items = match &state.messages.sender {
        Some(_) => state
            .db
            .parcels_due(
                u32::try_from(limit).unwrap_or(u32::MAX),
                now,
                state.parcels.repeat,
            )
            .await?
            .into_iter()
            .map(out_item)
            .collect(),
        None => Vec::new(),
    };
    Ok(Json(OutBatch {
        sender: state.messages.sender.clone(),
        items,
    })
    .into_response())
}

/// One item a postman delivers here, stamped verified (`parcels/addressing/verified-only`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InItem {
    /// `parcel`, `reply` or `probe`.
    pub kind: String,
    /// The Parcel's ID.
    pub id: String,
    /// Its sender's federation.
    pub federation: String,
    /// Its sender's name.
    pub sender: String,
    /// Of the delivering postman's own federation.
    #[serde(default)]
    pub own: bool,
    /// The depot, for a `parcel`.
    #[serde(default)]
    pub depot: Option<String>,
    /// The author's key.
    #[serde(default)]
    pub key: Option<String>,
    /// The Parcel it answers (a `reply`) or refers to.
    #[serde(default)]
    pub in_reply_to: Option<String>,
    /// Its data; none for a probe.
    #[serde(default)]
    pub data: Option<serde_json::Value>,
    /// When its sender stops repeating it.
    pub deadline: jiff::Timestamp,
}

/// A delivery of Parcels, replies and probes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InDelivery {
    /// The items.
    pub items: Vec<InItem>,
}

/// What an item this deployment can't read is answered: no state of a Parcel, told to nobody.
pub const UNREADABLE: &str = "unreadable";

/// A DAG's copy that is done, as an answer says it (decision note 104).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CopyAnswer {
    /// The DAG reading it.
    pub dag: String,
    /// `read`, `expired` or `refused`.
    pub said: String,
    /// Why it expired (`aged` or `returned`) or was refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// The answer to one item: its Parcel's state or a hint (`parcels/receipts/current-state`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InAnswer {
    /// The Parcel's ID, as given.
    pub id: String,
    /// `delivered`, `partly_read`, `partly_read_final`, `read`, `expired`, `refused`, `not_here`,
    /// `full`; [`UNREADABLE`] for an item this deployment can't read (a bad ID, name or data),
    /// logged. A `refused` with no copy refused is 1.5's word for that: it says nothing.
    pub said: String,
    /// Why, for a hint, an `expired` or a `refused`, or an item not read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Each DAG's copy that is done, for a Parcel stored (decision note 104).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub copies: Vec<CopyAnswer>,
}

/// What a delivery got, an answer per item in order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InAnswers {
    /// The answers.
    pub answers: Vec<InAnswer>,
}

/// `item` as a delivery this deployment can store, or why not.
fn incoming<'a>(state: &ApiState, item: &'a InItem, id: &'a str) -> Result<Delivered<'a>, String> {
    schedr_config::config::check_message_name("federation", &item.federation)?;
    schedr_config::config::check_message_name("sender", &item.sender)?;
    if let Some(k) = &item.key {
        schedr_model::trigger::check_event_key(k).map_err(|why| format!("key: {why}"))?;
    }
    // A Parcel's data is any JSON, `null` too, which an absent `data` reads as.
    let data = || -> Result<&'a serde_json::Value, String> {
        let data = item.data.as_ref().unwrap_or(&serde_json::Value::Null);
        match data_refusal(state, data) {
            Some(refused) => Err(refused.to_string()),
            None => Ok(data),
        }
    };
    if item.deadline < crate::named_events::EARLIEST_AT {
        return Err(format!(
            "deadline {} is before year 1, which no database stores",
            item.deadline
        ));
    }
    let what = match item.kind.as_str() {
        "parcel" => {
            let depot = item.depot.as_deref().ok_or("a parcel names its depot")?;
            schedr_model::parcels::check_depot(depot)?;
            Incoming::Parcel {
                depot,
                data: data()?,
            }
        }
        "reply" => {
            if item.in_reply_to.is_none() {
                return Err("a reply names the Parcel it answers (`in_reply_to`)".to_owned());
            }
            Incoming::Reply { data: data()? }
        }
        "probe" => Incoming::Probe,
        other => return Err(format!("kind `{other}`: `parcel`, `reply` or `probe`")),
    };
    Ok(Delivered {
        id,
        what,
        federation: &item.federation,
        sender: &item.sender,
        own: item.own,
        key: item.key.as_deref(),
        in_reply_to: None,
        deadline: item.deadline,
    })
}

/// What a deployment answers about the item `id`: `answer` in words, each copy done with its
/// DAG; no answer (none was given) is `not here`.
fn in_answer(id: Option<&str>, answer: Option<Answer>) -> InAnswer {
    let (said, reason, copies) = match answer {
        Some(Answer::Stored(state, why, done)) => (
            state_text(state),
            why,
            done.into_iter()
                .map(|(dag, done)| match done {
                    CopyDone::Read => CopyAnswer {
                        dag,
                        said: "read".to_owned(),
                        reason: None,
                    },
                    CopyDone::Expired(why) => CopyAnswer {
                        dag,
                        said: "expired".to_owned(),
                        reason: Some(why.as_str().to_owned()),
                    },
                    CopyDone::Refused(why) => CopyAnswer {
                        dag,
                        said: "refused".to_owned(),
                        reason: Some(why),
                    },
                })
                .collect(),
        ),
        Some(Answer::Full) => ("full", None, Vec::new()),
        Some(Answer::NotHere(why)) => ("not_here", Some(why.as_str().to_owned()), Vec::new()),
        None => (
            "not_here",
            Some(NotHere::Unknown.as_str().to_owned()),
            Vec::new(),
        ),
    };
    InAnswer {
        id: id.map_or_else(String::new, str::to_owned),
        said: said.to_owned(),
        reason,
        copies,
    }
}

/// `POST /parcels/in`: Parcels, replies and probes the postman delivers, each answered with its
/// Parcel's state or a hint (`parcels/receipts/current-state`), in order; an item this
/// deployment can't read is answered [`UNREADABLE`], logged.
pub(crate) async fn deliver(
    State(state): State<ApiState>,
    body: Bytes,
) -> Result<Json<InAnswers>, ApiError> {
    let delivery: InDelivery =
        crate::routes::read_body(&body).map_err(|why| bad(format!("the delivery: {why}")))?;
    if delivery.items.len() > state.messages.batch {
        return Err(bad(format!(
            "items: {} given, {} at most at once",
            delivery.items.len(),
            state.messages.batch
        )));
    }
    let ids: Vec<(Option<String>, Option<String>)> = delivery
        .items
        .iter()
        .map(|item| {
            (
                envelope_id(&item.id),
                item.in_reply_to.as_deref().and_then(envelope_id),
            )
        })
        .collect();
    let mut taken = Vec::new();
    let mut answers: Vec<Option<InAnswer>> = Vec::with_capacity(delivery.items.len());
    for (item, (id, in_reply_to)) in delivery.items.iter().zip(&ids) {
        let read = match id {
            None => Err("its ID isn't a UUID".to_owned()),
            Some(_) if item.in_reply_to.is_some() && in_reply_to.is_none() => {
                Err("its `in_reply_to` isn't a UUID".to_owned())
            }
            Some(id) => incoming(&state, item, id).map(|mut d| {
                d.in_reply_to = in_reply_to.as_deref();
                d
            }),
        };
        match read {
            Ok(delivered) => {
                taken.push(delivered);
                answers.push(None);
            }
            Err(why) => {
                tracing::warn!(
                    kind = %schedr_config::masked::mask_text(&item.kind),
                    "a Parcel delivered isn't one this deployment takes, refused: {}",
                    schedr_config::masked::mask_text(&why)
                );
                answers.push(Some(InAnswer {
                    id: item.id.clone(),
                    said: UNREADABLE.to_owned(),
                    reason: Some(why),
                    copies: Vec::new(),
                }));
            }
        }
    }
    let now = (state.clock)();
    let stored = state
        .db
        .receive_parcels(
            &taken,
            now,
            state.parcels.depot_per_sender,
            schedr_db::parcels::Deadlines {
                skew: state.parcels.skew,
                longest_wait: state.parcels.longest_wait,
            },
        )
        .await?;
    let mut stored = taken.iter().zip(stored);
    let answers = answers
        .into_iter()
        .map(|refused| {
            refused.unwrap_or_else(|| {
                let (delivered, answer) = stored.next().unzip();
                in_answer(delivered.map(|d| d.id), answer)
            })
        })
        .collect();
    Ok(Json(InAnswers { answers }))
}

/// One receipt or hint the postman hands this deployment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptItem {
    /// The Parcel's ID.
    pub parcel_id: String,
    /// `delivered`, `partly_read`, `partly_read_final`, `read`, `expired`, `refused`; or a hint:
    /// `not_here`, `full` or a word this version doesn't know.
    pub said: String,
    /// Why, for an `expired`, a `refused` or a hint.
    #[serde(default)]
    pub reason: Option<String>,
    /// The DAG whose copy it concerns: a copy's `read`, `expired` or `refused` (decision note 104); none
    /// for the Parcel's own state or a hint.
    #[serde(default)]
    pub dag: Option<String>,
    /// The deployment that said it: its federation.
    pub federation: String,
    /// Its sender name.
    pub sender: String,
    /// The postman that carried it.
    pub postman: String,
    /// When it was said.
    pub at: jiff::Timestamp,
}

/// Receipts and hints carried back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipts {
    /// The receipts.
    pub receipts: Vec<ReceiptItem>,
    /// Parcels this deployment sent that every bus of its postman took (B340, decision note
    /// 119): handed out whole until then.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub carried: Vec<String>,
}

/// Whether each receipt was about a Parcel this deployment sent to its sayer, in order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptsKept {
    /// Kept or ignored, in order.
    pub kept: Vec<bool>,
}

/// The most characters of a receipt's reason.
const REASON_MOST: usize = schedr_model::parcels::REASON_MOST;

/// `POST /parcels/receipts`: receipts and hints about Parcels this deployment may have sent
/// (decision note 102: handed to every deployment of the sender's name); each one about a Parcel
/// not here, or not from the deployment it went to, is ignored.
pub(crate) async fn receipts(
    State(state): State<ApiState>,
    body: Bytes,
) -> Result<Json<ReceiptsKept>, ApiError> {
    let request: Receipts =
        crate::routes::read_body(&body).map_err(|why| bad(format!("the receipts: {why}")))?;
    if request.receipts.len() > state.messages.batch {
        return Err(bad(format!(
            "receipts: {} given, {} at most at once",
            request.receipts.len(),
            state.messages.batch
        )));
    }
    // One that isn't a receipt this deployment can keep is refused alone, logged; the rest go
    // on (agy's review of M5.5c1: one bad receipt refused the whole batch).
    let ids: Vec<Result<String, String>> = request.receipts.iter().map(receipt_refusal).collect();
    let mut taken = Vec::new();
    for (item, id) in request.receipts.iter().zip(&ids) {
        match id {
            Ok(id) => taken.push(Receipt {
                parcel_id: id,
                said: Said::of(&item.said).unwrap_or(Said::NotHere),
                reason: item.reason.as_deref(),
                dag: item.dag.as_deref(),
                federation: &item.federation,
                sender: &item.sender,
                postman: &item.postman,
                at: schedr_db::stored_time(item.at),
            }),
            Err(why) => tracing::warn!(
                "a receipt carried isn't one this deployment keeps, refused: {}",
                schedr_config::masked::mask_text(why)
            ),
        }
    }
    if request.carried.len() > state.messages.batch {
        return Err(bad(format!(
            "carried: {} given, {} at most at once",
            request.carried.len(),
            state.messages.batch
        )));
    }
    let carried: Vec<String> = request
        .carried
        .iter()
        .filter_map(|id| uuid_of("carried", id).ok())
        .collect();
    let mut kept = state.db.take_receipts(&taken).await?.into_iter();
    state.db.parcels_carried(&carried).await?;
    Ok(Json(ReceiptsKept {
        kept: ids
            .iter()
            .map(|id| id.is_ok() && kept.next().unwrap_or(false))
            .collect(),
    }))
}

/// `item`'s Parcel ID, canonical, or why it isn't a receipt this deployment keeps: names,
/// its word, a reason printable and short, a DAG only on a copy's `read` or `expired`, a time
/// from year 1.
fn receipt_refusal(item: &ReceiptItem) -> Result<String, String> {
    let id = envelope_id(&item.parcel_id).ok_or_else(|| {
        format!(
            "parcel_id `{}` isn't a Parcel's ID",
            schedr_config::masked::mask_text(&item.parcel_id)
        )
    })?;
    for (what, name) in [
        ("federation", &item.federation),
        ("sender", &item.sender),
        ("postman", &item.postman),
    ] {
        schedr_config::config::check_message_name(what, name)?;
    }
    let said = Said::of(&item.said).ok_or_else(|| {
        format!(
            "said `{}` isn't a receipt's or a hint's word",
            schedr_config::masked::mask_text(&item.said)
        )
    })?;
    for (what, text) in [("reason", &item.reason), ("dag", &item.dag)] {
        if let Some(text) = text
            && !schedr_model::parcels::is_reason(text)
        {
            return Err(format!(
                "{what}: printable and at most {REASON_MOST} characters"
            ));
        }
    }
    // `''` stands for no DAG where receipts are kept: an empty one would take the Parcel's own
    // receipt's place (agy's second review of M5.5c).
    if item.dag.as_deref() == Some("") {
        return Err("dag: a DAG's ID, not empty".to_owned());
    }
    // A word this version doesn't know may name one: kept without it (decision note 130).
    if item.dag.is_some() && !said.of_a_copy() && !matches!(said, Said::Other(_)) {
        return Err("a DAG is named only on a copy's `read`, `expired` or `refused`".to_owned());
    }
    if item.at < crate::named_events::EARLIEST_AT {
        return Err(format!(
            "at {} is before year 1, which no database stores",
            item.at
        ));
    }
    Ok(id)
}
