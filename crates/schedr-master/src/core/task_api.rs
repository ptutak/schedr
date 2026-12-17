//! A task's REST requests through its agent (M4.11h, the user's B2): the master runs them
//! through the API's own router as the task's identity, on an allow-list of routes, so a task
//! needs no URL or token and reaches nothing else.

use schedr_model::hold::HoldId;
use schedr_model::{RunId, WorkerId};
use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;

use schedr_proto::pb::{self, master_message};

use super::{CoreError, MasterCore, Outgoing};

/// The routes a task may call, by method and path (a query is allowed after it): the events
/// (the user's, 2026-11-08) and messages to other deployments (decision note 69), whose code is
/// the API's own, and its own notifications (decision 421), which the master answers itself.
pub const TASK_ROUTES: &[(&str, &str)] = &[
    ("POST", "/api/v1/events"),
    ("GET", "/api/v1/events"),
    ("POST", "/api/v1/messages"),
    ("POST", PARCELS),
    ("POST", REFUSALS),
    ("POST", NOTIFICATIONS),
];

/// A Parcel a task sends (decision 549, `parcels/sending/from-code`): its ID computed by the
/// master from the attempt's run, task and map index and the count the worker numbered it with
/// (`parcels/addressing/id`), so a retry sends the same ID.
pub const PARCELS: &str = "/api/v1/parcels";

/// A task's refusal of a Parcel its run holds (decision 557): `{"id": ..., "reason": ...,
/// "sender": ...}`, the sender needed only where two share the ID.
pub const REFUSALS: &str = "/api/v1/parcels/refusals";

/// A task's own notification: `{"channel": ..., "text": ..., "data": ...}`, answered 202 once
/// queued.
pub const NOTIFICATIONS: &str = "/api/v1/notifications";

/// A Parcel a task sends, as the master gives it to the API: its ID
/// (`parcels/addressing/id`) and its run, whose end closes its reply box
/// (`parcels/replies/box`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskParcel {
    /// Its ID.
    pub id: String,
    /// The sending attempt's run.
    pub run_id: RunId,
}

/// A request a task made, as the router gets it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskApiRequest {
    /// `GET`, `POST`, ...
    pub method: String,
    /// The path and its query.
    pub path: String,
    /// The body, JSON; empty for none.
    pub body: Vec<u8>,
    /// Its `Idempotency-Key`, if any.
    pub idempotency_key: Option<String>,
    /// Who makes it: `task:<dag>/<run>/<task>` or `trigger:<dag>`, recorded as the user.
    pub caller: String,
    /// A task's send to [`PARCELS`]: the ID the master computed and the sending run; none
    /// otherwise.
    pub parcel: Option<TaskParcel>,
}

/// What the router answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskApiResponse {
    /// The HTTP status.
    pub status: u16,
    /// The body, JSON.
    pub body: Vec<u8>,
}

/// The API, as the master calls it for tasks: the `schedr` binary gives it the REST router.
pub trait TaskApi: Debug + Send + Sync {
    /// Runs `request` through the API.
    fn call(
        &self,
        request: TaskApiRequest,
    ) -> Pin<Box<dyn Future<Output = TaskApiResponse> + Send + '_>>;
}

/// Whether a task may call `method` on `path` (its query aside).
#[must_use]
pub fn allowed(method: &str, path: &str) -> bool {
    let bare = path.split_once('?').map_or(path, |(bare, _)| bare);
    TASK_ROUTES
        .iter()
        .any(|(m, p)| m.eq_ignore_ascii_case(method) && *p == bare)
}

/// A call checked and ready to run, away from the core's lock (a request may take a while).
#[derive(Debug)]
pub struct ApiJob {
    api: std::sync::Arc<dyn TaskApi>,
    request: TaskApiRequest,
    worker_id: WorkerId,
    request_id: u64,
}

impl ApiJob {
    /// Runs the request: the answer for the worker.
    pub async fn run(self) -> Outgoing {
        let response = self.api.call(self.request).await;
        answer(
            &self.worker_id,
            self.request_id,
            response.status,
            response.body,
        )
    }
}

/// What to do with a task's call: answered already (refused), or to run.
#[derive(Debug)]
pub enum ApiCallPlan {
    /// Refused: the answer.
    Answered(Box<Outgoing>),
    /// To run (boxed: a task's Parcel makes it the larger by far).
    Run(Box<ApiJob>),
    /// A notification to queue, away from the core's lock as a call to run is (B349: a chatty
    /// plugin's writes on a slow database held the core up); in no particular order.
    Notify(Box<NotifyJob>),
    /// A refusal to write, away from the lock too.
    Refuse(Box<RefuseJob>),
}

/// A task's refusal of a Parcel's copy its run holds (decision 557, `parcels/depots/refused`),
/// marked on the copy; the run settles it.
#[derive(Debug)]
pub struct RefuseJob {
    db: schedr_db::Database,
    worker_id: WorkerId,
    call: pb::ApiCall,
}

/// A refusal's body.
#[derive(Debug)]
struct RefuseRequest {
    id: String,
    reason: String,
    sender: Option<String>,
}

impl RefuseRequest {
    /// `{"id": "...", "reason": "...", "sender": "..." | null}`, nothing else; none otherwise.
    fn read(body: &[u8]) -> Option<Self> {
        let Ok(serde_json::Value::Object(mut map)) = serde_json::from_slice(body) else {
            return None;
        };
        let mut text = |field: &str| match map.remove(field) {
            Some(serde_json::Value::String(text)) => Some(Some(text)),
            None | Some(serde_json::Value::Null) => Some(None),
            Some(_) => None,
        };
        let read = Self {
            id: text("id")??,
            reason: text("reason")??,
            sender: text("sender")?,
        };
        map.is_empty().then_some(read)
    }
}

impl RefuseJob {
    /// Marks the copy refused: the answer for the worker. A database failure is answered 503
    /// (refused again, it is refused once) and logged.
    pub async fn run(self) -> Outgoing {
        let (status, body) = match self.refuse().await {
            Ok(()) => (
                200,
                serde_json::to_vec(&serde_json::json!({"refused": true})).unwrap_or_default(),
            ),
            Err(Refused::Because(status, why)) => (status, refusal(&why)),
            Err(Refused::Failed(error)) => {
                tracing::error!(worker_id = %self.worker_id, %error, "a refusal not written");
                (
                    503,
                    refusal("the master's database failed: refuse it again"),
                )
            }
        };
        answer(&self.worker_id, self.call.request_id, status, body)
    }

    async fn refuse(&self) -> Result<(), Refused> {
        use schedr_db::parcels::holds::{Refusal, RefusedBy};
        let because = |status: u16, why: String| Err(Refused::Because(status, why));
        if !self.call.trigger_dag_id.is_empty() {
            return because(
                403,
                "a trigger holds no Parcel; a task can refuse one".to_owned(),
            );
        }
        // Only the current hold's counts, as a notification's (decision 535).
        let hold = HoldId::parse(&self.call.attempt_id);
        let attempt = self.db.attempt(hold.attempt()).await?;
        let Some(attempt) = attempt
            .filter(|a| a.worker_id == self.worker_id && a.hold() == hold && a.status.is_none())
        else {
            return because(403, "no open attempt of this worker makes it".to_owned());
        };
        let Some(request) = RefuseRequest::read(&self.call.body_json) else {
            return because(
                400,
                "the body is {\"id\": a Parcel's ID, \"reason\": why, \"sender\": \
                 \"federation/sender\" or null}"
                    .to_owned(),
            );
        };
        let Some(id) = schedr_db::canonical_uuid(&request.id) else {
            return because(400, "id: not a Parcel's ID (a UUID)".to_owned());
        };
        if request.reason.trim().is_empty() || !schedr_model::parcels::is_reason(&request.reason) {
            return because(
                400,
                format!(
                    "reason: say why, printable and in at most {} characters",
                    schedr_model::parcels::REASON_MOST
                ),
            );
        }
        let sender = request.sender.as_deref();
        let by = RefusedBy {
            hold: &hold,
            worker_id: &self.worker_id,
            run_id: &attempt.run_id,
        };
        match self
            .db
            .refuse_parcel(by, &id, sender, &request.reason)
            .await?
        {
            Refusal::Refused => Ok(()),
            Refusal::NotOpen => because(403, "no open attempt of this worker makes it".to_owned()),
            Refusal::NotHeld => because(
                404,
                format!("this run holds no Parcel `{id}`: only one its reader took is refused"),
            ),
            Refusal::Several(senders) => because(
                422,
                format!(
                    "this run holds Parcels `{id}` of several senders ({}{}): name one (`sender`)",
                    senders[..senders.len().min(2)].join(", "),
                    if senders.len() > 2 { " and more" } else { "" }
                ),
            ),
        }
    }
}

/// Why a Parcel wasn't refused.
#[derive(Debug)]
enum Refused {
    /// The call is wrong: its status and why.
    Because(u16, String),
    /// The database failed.
    Failed(schedr_db::DbError),
}

impl From<schedr_db::DbError> for Refused {
    fn from(error: schedr_db::DbError) -> Self {
        Self::Failed(error)
    }
}

/// A task's or plugin's notification (`POST /api/v1/notifications`), checked and queued with
/// what it needs, none of it the core's own state.
#[derive(Debug)]
pub struct NotifyJob {
    db: schedr_db::Database,
    notifications: std::sync::Arc<crate::notifications::Notifications>,
    metrics: crate::metrics::MasterMetrics,
    worker_id: WorkerId,
    call: pb::ApiCall,
    now: jiff::Timestamp,
}

impl NotifyJob {
    /// Checks and queues the notification: the answer for the worker. A database failure is
    /// answered 503 (its key makes sending it again safe) and logged.
    pub async fn run(self) -> Outgoing {
        let (status, body) = match self.queue().await {
            Ok(answered) => answered,
            Err(error) => {
                tracing::error!(worker_id = %self.worker_id, %error, "a notification not queued");
                (
                    503,
                    refusal("the master's database failed: send it again (its key keeps it once)"),
                )
            }
        };
        answer(&self.worker_id, self.call.request_id, status, body)
    }

    /// What `to` queues for `event`, or the call's refusal.
    fn rows(
        &self,
        event: &mut crate::notifications::Event<'_>,
        task_id: &schedr_model::TaskId,
        to: &NotifyTo,
    ) -> Result<Vec<schedr_db::notifications::NewNotification>, (u16, Vec<u8>)> {
        match to {
            NotifyTo::Channel(channel) => match self.notifications.message(event, channel) {
                Ok(queued) => Ok(vec![queued]),
                Err(why) => Err((400, refusal(&why))),
            },
            NotifyTo::ExtensionEvent(name) => {
                extension_event(&self.notifications, &self.metrics, event, task_id, name)
                    .ok_or_else(|| {
                        (
                            403,
                            refusal("only an extension's plugin tells of an extension's event"),
                        )
                    })
            }
        }
    }

    /// A task's own notification (decision 421): to a channel of its DAG, or a server one,
    /// queued with its count, at most `[notifications] max_per_attempt` an attempt.
    async fn queue(&self) -> Result<(u16, Vec<u8>), CoreError> {
        let (worker_id, call, now) = (&self.worker_id, &self.call, self.now);
        if !call.trigger_dag_id.is_empty() {
            return Ok((
                403,
                refusal("a trigger can't send notifications; a task can"),
            ));
        }
        // A moved cleanup's process calls under its hold's ID, and only the current hold's
        // counts (decision 535).
        let hold = HoldId::parse(&call.attempt_id);
        let attempt = self.db.attempt(hold.attempt()).await?;
        let Some(attempt) =
            attempt.filter(|a| a.worker_id == worker_id && a.hold() == hold && a.status.is_none())
        else {
            return Ok((403, refusal("no open attempt of this worker makes it")));
        };
        let request = match NotifyRequest::read(&call.body_json) {
            Ok(request) => request,
            Err(error) => {
                return Ok((
                    400,
                    refusal(&format!(
                        "the body is {{\"channel\": ..., \"text\": ..., \"data\": ...}}: {error}"
                    )),
                ));
            }
        };
        let Some(run) = self.db.run_tasks(&attempt.run_id).await? else {
            return Ok((404, refusal("the attempt's run is gone")));
        };
        let task = if attempt.map_index >= 0 {
            format!("{}[{}]", attempt.task_id, attempt.map_index)
        } else {
            attempt.task_id.to_string()
        };
        let mut event = crate::notifications::Event::new(&run.dag, now);
        event.run_id = Some(&attempt.run_id);
        event.task = Some(&task);
        event.attempt = Some(attempt.try_number);
        event.state = Some(schedr_model::TaskInstanceState::Running.as_str());
        event.text = request.text;
        event.data = request.data;
        event.planned_for = self
            .db
            .run_record(&attempt.run_id)
            .await?
            .map(|r| r.planned_for);
        let queued = match self.rows(&mut event, &attempt.task_id, &request.to) {
            Ok(queued) => queued,
            Err(refused) => return Ok(refused),
        };
        let max = self.notifications.max_per_attempt;
        let db = &self.db;
        let key = call.idempotency_key.as_str();
        // Over the quota rolls the whole write back, the call's key with it: sent again, it is
        // refused again (not taken for one that was queued).
        let sent = Box::pin(db.atomically(async {
            // Sent again (its agent reconnected before the answer): queued already.
            if !key.is_empty() && !db.first_notification_request(&attempt.id, key).await? {
                return Ok(());
            }
            match db.count_attempt_notification(&hold, worker_id, max).await? {
                schedr_db::notifications::NotificationCount::Counted => {}
                schedr_db::notifications::NotificationCount::OverQuota => {
                    return Err(Unsent::OverQuota);
                }
                schedr_db::notifications::NotificationCount::NotOpen => {
                    return Err(Unsent::NotOpen);
                }
            }
            db.queue_notifications(&queued, now).await?;
            Ok(())
        }))
        .await;
        let counted = match sent {
            Ok(()) => true,
            Err(Unsent::OverQuota) => false,
            Err(Unsent::NotOpen) => {
                return Ok((403, refusal("no open attempt of this worker makes it")));
            }
            Err(Unsent::Db(error)) => return Err(error.into()),
        };
        Ok(if counted {
            (
                202,
                serde_json::to_vec(&serde_json::json!({"queued": true})).unwrap_or_default(),
            )
        } else {
            (
                429,
                refusal(&format!(
                    "this attempt has sent {max} notifications, the most it may \
                     ([notifications] max_per_attempt)"
                )),
            )
        })
    }
}

fn answer(worker_id: &WorkerId, request_id: u64, status: u16, body: Vec<u8>) -> Outgoing {
    Outgoing {
        worker_id: worker_id.to_owned(),
        message: pb::MasterMessage {
            message: Some(master_message::Message::ApiAnswer(pb::ApiAnswer {
                request_id,
                status: u32::from(status),
                body_json: body,
            })),
            clock: None,
        },
        stream: None,
    }
}

/// Why a task's own notification wasn't queued.
#[derive(Debug)]
enum Unsent {
    /// Past `[notifications] max_per_attempt`.
    OverQuota,
    /// Its attempt ended, or its cleanup moved, since it was checked (as Codex's review of
    /// B349 found the job could meet).
    NotOpen,
    /// The database failed.
    Db(schedr_db::DbError),
}

impl From<schedr_db::DbError> for Unsent {
    fn from(error: schedr_db::DbError) -> Self {
        Self::Db(error)
    }
}

/// Where a notification goes: a channel a task names, or the DAG's channels subscribed to
/// `EXTENSION_EVENT` for a plugin's declared event (M5.2i8).
#[derive(Debug)]
enum NotifyTo {
    Channel(String),
    ExtensionEvent(String),
}

/// The body of a task's own notification, or of its plugin's event.
#[derive(Debug)]
struct NotifyRequest {
    to: NotifyTo,
    text: Option<String>,
    data: serde_json::Value,
}

impl NotifyRequest {
    /// `{"channel": "...", "text": "..." | null, "data": ...}`, or `extension_event` in place of
    /// `channel` (its worker's form of a plugin's `notify`), nothing else.
    fn read(body: &[u8]) -> Result<Self, String> {
        let value: serde_json::Value = serde_json::from_slice(body).map_err(|e| e.to_string())?;
        let serde_json::Value::Object(mut map) = value else {
            return Err("it isn't an object".to_owned());
        };
        if let Some(key) = map
            .keys()
            .find(|k| !matches!(k.as_str(), "channel" | "extension_event" | "text" | "data"))
        {
            return Err(format!("unknown field `{key}`"));
        }
        let to = match (map.remove("channel"), map.remove("extension_event")) {
            (Some(serde_json::Value::String(channel)), None) => NotifyTo::Channel(channel),
            (None, Some(serde_json::Value::String(event))) => NotifyTo::ExtensionEvent(event),
            _ => return Err("`channel` is a channel's name".to_owned()),
        };
        let text = match map.remove("text") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(text)) => Some(text),
            Some(_) => return Err("`text` is a string".to_owned()),
        };
        let data = map.remove("data").unwrap_or(serde_json::Value::Null);
        Ok(Self { to, text, data })
    }
}

/// A call's path without its query.
fn bare(path: &str) -> &str {
    path.split_once('?').map_or(path, |(bare, _)| bare)
}

fn refusal(why: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({ "error": why })).unwrap_or_default()
}

/// What a plugin's event (M5.2i8) queues: to each channel of `event`'s DAG subscribed to
/// `EXTENSION_EVENT` (DN20), its extension, version and `name` in its details. Only an
/// extension task's plugin, through its worker (which checked the event is declared), tells
/// of one: none for another task.
fn extension_event(
    notifications: &crate::notifications::Notifications,
    metrics: &crate::metrics::MasterMetrics,
    event: &mut crate::notifications::Event<'_>,
    task_id: &schedr_model::TaskId,
    name: &str,
) -> Option<Vec<schedr_db::notifications::NewNotification>> {
    let (extension, version) = event
        .dag
        .tasks
        .iter()
        .find(|t| &t.id == task_id)
        .and_then(|t| match &t.kind {
            schedr_model::TaskKind::Extension { name, version, .. } => {
                Some((name.clone(), version.clone()))
            }
            _ => None,
        })?;
    event.details = serde_json::json!({
        "extension": extension, "version": version, "event": name,
    });
    Some(notifications.queued(
        event,
        schedr_model::notify::NotifyEvent::ExtensionEvent,
        metrics,
    ))
}

impl MasterCore {
    /// A task's request through its worker, run here (the core's callers that hold no lock
    /// across it; the hub runs [`Self::plan_api_call`]'s job outside its lock).
    pub(crate) async fn api_call(
        &mut self,
        worker_id: &WorkerId,
        call: pb::ApiCall,
        now: jiff::Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        Ok(vec![
            match self.plan_api_call(worker_id, call, now).await? {
                ApiCallPlan::Answered(answer) => *answer,
                ApiCallPlan::Run(job) => (*job).run().await,
                ApiCallPlan::Notify(job) => (*job).run().await,
                ApiCallPlan::Refuse(job) => (*job).run().await,
            },
        ])
    }

    /// A task's request through its worker: to run as the task, if the worker holds that
    /// attempt (or trigger) open and the route is on the list; refused otherwise.
    ///
    /// # Errors
    ///
    /// A database failure.
    pub async fn plan_api_call(
        &mut self,
        worker_id: &WorkerId,
        call: pb::ApiCall,
        now: jiff::Timestamp,
    ) -> Result<ApiCallPlan, CoreError> {
        let refuse = |status: u16, why: &str| {
            Ok(ApiCallPlan::Answered(Box::new(answer(
                worker_id,
                call.request_id,
                status,
                refusal(why),
            ))))
        };
        if !allowed(&call.method, &call.path) {
            return refuse(
                403,
                &format!(
                    "`{} {}` isn't open to tasks: they may call {}",
                    call.method,
                    call.path,
                    TASK_ROUTES
                        .iter()
                        .map(|(m, p)| format!("`{m} {p}`"))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            );
        }
        if call
            .path
            .split_once('?')
            .map_or(call.path.as_str(), |(bare, _)| bare)
            == NOTIFICATIONS
        {
            return Ok(ApiCallPlan::Notify(Box::new(NotifyJob {
                db: self.db.clone(),
                notifications: std::sync::Arc::clone(&self.notifications),
                metrics: self.metrics.clone(),
                worker_id: worker_id.to_owned(),
                call,
                now,
            })));
        }
        if bare(&call.path) == REFUSALS {
            return Ok(ApiCallPlan::Refuse(Box::new(RefuseJob {
                db: self.db.clone(),
                worker_id: worker_id.to_owned(),
                call,
            })));
        }
        let Some(caller) = self.api_caller(worker_id, &call).await? else {
            return refuse(403, "no open attempt or trigger of this worker makes it");
        };
        let Some(api) = self.task_api.clone() else {
            return refuse(503, "this master serves no API to tasks");
        };
        let (body, parcel) = if bare(&call.path) == PARCELS {
            match self.parcel_send(&call).await? {
                Ok((body, parcel)) => (body, Some(parcel)),
                Err((status, why)) => return refuse(status, &why),
            }
        } else {
            (call.body_json.clone(), None)
        };
        let request = TaskApiRequest {
            method: call.method.to_ascii_uppercase(),
            path: call.path.clone(),
            body,
            idempotency_key: Some(call.idempotency_key.clone()).filter(|key| !key.is_empty()),
            caller,
            parcel,
        };
        Ok(ApiCallPlan::Run(Box::new(ApiJob {
            api,
            request,
            worker_id: worker_id.to_owned(),
            request_id: call.request_id,
        })))
    }

    /// A task's Parcel (`parcels/addressing/id`): the body without the count the worker added
    /// (`sent`), and the ID computed from the attempt's run, task and map index and that count;
    /// refused for a trigger (not an attempt: no ID would be the same on its next call).
    async fn parcel_send(
        &self,
        call: &pb::ApiCall,
    ) -> Result<Result<(Vec<u8>, TaskParcel), (u16, String)>, CoreError> {
        if !call.trigger_dag_id.is_empty() {
            return Ok(Err((
                403,
                "a trigger function sends no Parcels: a task does, its Parcel's ID the same when \
                 retried"
                    .to_owned(),
            )));
        }
        let hold = HoldId::parse(&call.attempt_id);
        let Some(attempt) = self.db.attempt(hold.attempt()).await? else {
            return Ok(Err((
                403,
                "no open attempt of this worker makes it".to_owned(),
            )));
        };
        let mut body: serde_json::Value = match serde_json::from_slice(&call.body_json) {
            Ok(body @ serde_json::Value::Object(_)) => body,
            _ => return Ok(Err((400, "the Parcel is a JSON object".to_owned()))),
        };
        // The agent's, never the task's: it sets both on every send (a cleanup's numbered apart,
        // agy's review of M5.5d1 and d3).
        let cleanup = body
            .as_object_mut()
            .and_then(|fields| fields.remove("cleanup"))
            .is_some_and(|cleanup| cleanup == serde_json::Value::Bool(true));
        let sent = body
            .as_object_mut()
            .and_then(|fields| fields.remove("sent"))
            .and_then(|sent| sent.as_u64())
            .and_then(|sent| u32::try_from(sent).ok());
        let Some(sent) = sent else {
            return Ok(Err((
                400,
                "the worker numbered no Parcel (`sent`): it is older than this master; upgrade \
                 the worker"
                    .to_owned(),
            )));
        };
        // Its key when given, else its content and its count among the same (decision note
        // 118): a retry's IDs the same whatever it refused, skipped or reordered.
        let content = serde_json::to_string(&body).unwrap_or_default();
        let key = body.get("key").and_then(serde_json::Value::as_str);
        let by = match key {
            Some(key) => schedr_db::parcels::Sent::Key(key),
            None => schedr_db::parcels::Sent::Content(&content, sent),
        };
        let id = schedr_db::parcels::parcel_id(
            &attempt.run_id,
            &attempt.task_id,
            attempt.map_index,
            if cleanup {
                schedr_db::parcels::SentFrom::Cleanup(by)
            } else {
                schedr_db::parcels::SentFrom::Code(by)
            },
        );
        Ok(Ok((
            serde_json::to_vec(&body).unwrap_or_default(),
            TaskParcel {
                id,
                run_id: attempt.run_id,
            },
        )))
    }

    /// Who makes `call`: the attempt it names, open on this worker, or its trigger instance.
    async fn api_caller(
        &self,
        worker_id: &WorkerId,
        call: &pb::ApiCall,
    ) -> Result<Option<String>, CoreError> {
        if !call.trigger_dag_id.is_empty() {
            let held = super::triggers::held_trigger(
                &self.db,
                worker_id,
                &call.trigger_dag_id,
                &call.attempt_id,
            );
            return Ok(held
                .await?
                .map(|_| format!("trigger:{}", call.trigger_dag_id)));
        }
        let hold = HoldId::parse(&call.attempt_id);
        let Some(attempt) = self.db.attempt(hold.attempt()).await? else {
            return Ok(None);
        };
        if attempt.worker_id != worker_id || attempt.hold() != hold || attempt.status.is_some() {
            return Ok(None);
        }
        let dag = self
            .db
            .run_record(&attempt.run_id)
            .await?
            .map(|run| run.dag_id.to_string())
            .unwrap_or_default();
        let instance = if attempt.map_index < 0 {
            String::new()
        } else {
            format!("[{}]", attempt.map_index)
        };
        Ok(Some(format!(
            "task:{dag}/{}/{}{instance}",
            attempt.run_id, attempt.task_id
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::allowed;

    #[test]
    fn only_the_listed_routes_are_open_to_tasks() {
        assert!(allowed("POST", "/api/v1/events"));
        // Decision note 69: a task sends messages; the mailbox is the postman's alone.
        assert!(allowed("POST", "/api/v1/messages"));
        assert!(!allowed("GET", "/api/v1/messages"));
        for path in ["/outbox", "/outbox/ack", "/inbox"] {
            assert!(!allowed("GET", path) && !allowed("POST", path), "{path}");
        }
        assert!(allowed("get", "/api/v1/events?name=paid&limit=5"));
        assert!(!allowed("DELETE", "/api/v1/events"));
        assert!(!allowed("POST", "/api/v1/dags/sync/pause"));
        assert!(!allowed("GET", "/api/v1/events/../dags"));
        assert!(!allowed("GET", "/api/v1/events/"));
        assert!(allowed("POST", "/api/v1/notifications"));
        assert!(!allowed("GET", "/api/v1/notifications"));
    }
}
