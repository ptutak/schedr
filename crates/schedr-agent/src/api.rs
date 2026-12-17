//! A task's requests to schedr's REST API (M4.11h, the user's B2): sent to the master over the
//! agent's stream, which runs them as the task; resent on a new stream until answered, for at
//! most [`API_CALL_LIMIT`].

use schedr_model::TriggerInstanceId;
use schedr_model::WorkId;
use std::sync::Arc;
use std::time::Duration;

use schedr_proto::pb;
use tokio::sync::oneshot;

/// How long a call waits for its answer, over reconnects, before it is given up: the in-task
/// CLI's, which waits a little longer (in `schedr-model`, which the small `schedr-ctx` uses).
pub use schedr_model::ctx::API_CALL_LIMIT;

/// Sends a call on to the master (through the agent's loop); the answer comes on the receiver.
pub type ApiSend = Arc<dyn Fn(pb::ApiCall) -> oneshot::Receiver<pb::ApiAnswer> + Send + Sync>;

/// Who calls the API: an attempt, or a trigger of a DAG.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Caller {
    Attempt(WorkId),
    Trigger {
        instance: TriggerInstanceId,
        dag_id: String,
    },
}

/// What an attempt or a trigger calls the API with.
#[derive(Clone)]
pub struct ApiCaller {
    caller: Caller,
    send: ApiSend,
    /// The attempt's Parcels sent so far, by its call's key: each one's content (its request's
    /// JSON) and which send of that same content it is, so a retried task's are the same
    /// (`parcels/addressing/id`, decision note 118: the master computes the ID from the key or
    /// the content and this count); a call sent again with its key keeps its count; one refused
    /// (nothing stored) gives it back. Shared by its clones.
    parcels_sent: Arc<std::sync::Mutex<Sent>>,
    /// A cleanup's sends: numbered apart from the task's, from 0 on each try (agy's review of
    /// M5.5d1 and d3: they shared or reset the task's).
    cleanup: bool,
}

/// An attempt's Parcels sent, counted by content (decision note 118): each call's key with its
/// content's hash and count, and the counts taken for each content. A hash, not the content:
/// two contents sharing one share counts only, their IDs still apart (the master hashes the
/// content itself; agy's second review of M5.5d1 and d3: the content kept whole, and looked
/// through on each send).
#[derive(Debug, Default)]
pub struct Sent {
    by_key: std::collections::HashMap<String, Keyed>,
    taken: std::collections::HashMap<u64, std::collections::BTreeSet<u32>>,
}

/// A key's send: its content's hash and count, its calls still unanswered, and whether one may
/// have stored it (agy's third review of M5.5d1 and d3: a refusal beside a call that stored
/// gave the count back).
#[derive(Debug)]
struct Keyed {
    content: u64,
    count: u32,
    in_flight: u32,
    kept: bool,
}

/// What became of the Parcel of an answered call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Parcel {
    /// Refused (a 4xx but 409): nothing stored.
    Refused,
    /// Stored, or it may have been: no answer says it wasn't.
    MaybeStored,
}

impl Sent {
    /// The count of a call with `key` sending `fields`: the key's when it was sent before, else
    /// the lowest free for its content. Each call is answered through [`Self::answered`].
    fn count(&mut self, key: &str, fields: &serde_json::Map<String, serde_json::Value>) -> u32 {
        if let Some(keyed) = self.by_key.get_mut(key) {
            keyed.in_flight += 1;
            return keyed.count;
        }
        let content = {
            use std::hash::{Hash as _, Hasher as _};
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            serde_json::to_string(fields)
                .unwrap_or_default()
                .hash(&mut hasher);
            hasher.finish()
        };
        let taken = self.taken.entry(content).or_default();
        let next = (0..=u32::MAX)
            .find(|n| !taken.contains(n))
            .unwrap_or(u32::MAX);
        taken.insert(next);
        self.by_key.insert(
            key.to_owned(),
            Keyed {
                content,
                count: next,
                in_flight: 1,
                kept: false,
            },
        );
        next
    }

    /// A call with `key` answered, `parcel` what became of its Parcel. The count
    /// is given back once no call of the key may have stored and none is still unanswered.
    fn answered(&mut self, key: &str, parcel: Parcel) {
        let Some(keyed) = self.by_key.get_mut(key) else {
            return;
        };
        keyed.in_flight = keyed.in_flight.saturating_sub(1);
        keyed.kept |= parcel == Parcel::MaybeStored;
        if keyed.kept || keyed.in_flight > 0 {
            return;
        }
        if let Some(keyed) = self.by_key.remove(key)
            && let Some(taken) = self.taken.get_mut(&keyed.content)
        {
            taken.remove(&keyed.count);
        }
    }
}

impl std::fmt::Debug for ApiCaller {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiCaller")
            .field("caller", &self.caller)
            .finish_non_exhaustive()
    }
}

impl PartialEq for ApiCaller {
    fn eq(&self, other: &Self) -> bool {
        self.caller == other.caller
    }
}

/// An API call's request, as a task makes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiRequest {
    /// `GET`, `POST`, ...
    pub method: String,
    /// The path and its query.
    pub path: String,
    /// The body, JSON.
    pub body: Option<serde_json::Value>,
    /// Its `Idempotency-Key`.
    pub idempotency_key: Option<String>,
    /// Whether [`ApiRequest::masked_by`] changed it: the task is told (B189's rule).
    pub masked: bool,
}

impl ApiRequest {
    /// The request with what the task read of its secrets masked in its body, as an output is:
    /// what the API stores is shown to people (Codex's review of M4.11h).
    #[must_use]
    pub fn masked_by(mut self, secrets: Option<&crate::secrets::AttemptSecrets>) -> Self {
        let Some(mask) = secrets
            .map(|secrets| &secrets.mask)
            .filter(|mask| !mask.is_empty())
        else {
            return self;
        };
        if let Some(body) = &self.body {
            let masked = mask.mask_json(body);
            self.masked |= &masked != body;
            self.body = Some(masked);
        }
        // Stored too, as `request_key` (Grok's review).
        if let Some(key) = &self.idempotency_key {
            let masked = mask.mask_text(key);
            self.masked |= &masked != key;
            self.idempotency_key = Some(masked);
        }
        self
    }

    /// What the task is told of its request, if anything: that a secret in it was masked.
    #[must_use]
    pub fn note(&self) -> Option<String> {
        self.masked.then(|| MASKED_REQUEST.to_owned())
    }
}

impl ApiCaller {
    /// The caller of attempt `attempt_id`.
    #[must_use]
    pub fn of_attempt(attempt_id: &WorkId, send: ApiSend) -> Self {
        Self {
            caller: Caller::Attempt(attempt_id.to_owned()),
            send,
            parcels_sent: Arc::default(),
            cleanup: false,
        }
    }

    /// The same caller for a try of the attempt's cleanup: its Parcels numbered from 0 apart
    /// from the task's, the same on every try and on any worker.
    #[must_use]
    pub fn for_cleanup(&self) -> Self {
        Self {
            parcels_sent: Arc::default(),
            cleanup: true,
            ..self.clone()
        }
    }

    /// The caller of trigger instance `instance_id` of DAG `dag_id`.
    #[must_use]
    pub fn of_trigger(instance_id: &TriggerInstanceId, dag_id: &str, send: ApiSend) -> Self {
        Self {
            caller: Caller::Trigger {
                instance: instance_id.to_owned(),
                dag_id: dag_id.to_owned(),
            },
            send,
            parcels_sent: Arc::default(),
            cleanup: false,
        }
    }

    /// Makes the call: the status and body the API answered, or 503 when no answer came in
    /// time (the agent away from its master that long).
    pub async fn call(&self, request: ApiRequest) -> (u16, serde_json::Value) {
        self.call_within(request, API_CALL_LIMIT).await
    }

    async fn call_within(&self, request: ApiRequest, limit: Duration) -> (u16, serde_json::Value) {
        // Sent again after a reconnect, or by the task after a 503 with the key it is told, a
        // call is still one (Codex's and Grok's reviews): the caller's own key, or this one.
        let key = request.idempotency_key.unwrap_or_else(new_call_key);
        let mut body = request.body;
        let mut numbered = false;
        // An attempt's Parcel counted among its sends of the same content (a trigger's isn't:
        // the master refuses those): the master computes its ID from it.
        if matches!(self.caller, Caller::Attempt(_))
            && request.method.eq_ignore_ascii_case("POST")
            && request
                .path
                .split_once('?')
                .map_or(request.path.as_str(), |(p, _)| p)
                == "/api/v1/parcels"
            && let Some(serde_json::Value::Object(fields)) = &mut body
        {
            let sent = self
                .parcels_sent
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .count(&key, fields);
            fields.insert("sent".to_owned(), serde_json::Value::from(sent));
            if self.cleanup {
                fields.insert("cleanup".to_owned(), serde_json::Value::Bool(true));
            }
            numbered = true;
        }
        // On the wire one ID, an attempt's when no trigger's DAG is named.
        let (attempt_id, trigger_dag_id) = match &self.caller {
            Caller::Attempt(id) => (id.to_string(), String::new()),
            Caller::Trigger { instance, dag_id } => (instance.to_string(), dag_id.clone()),
        };
        let call = pb::ApiCall {
            request_id: 0,
            attempt_id,
            trigger_dag_id,
            method: request.method,
            path: request.path,
            body_json: body
                .map(|body| serde_json::to_vec(&body).unwrap_or_default())
                .unwrap_or_default(),
            idempotency_key: key.clone(),
        };
        let answer = (self.send)(call);
        match tokio::time::timeout(limit, answer).await {
            Ok(Ok(answer)) => {
                let body = if answer.body_json.is_empty() {
                    serde_json::Value::Null
                } else {
                    serde_json::from_slice(&answer.body_json).unwrap_or_else(
                        |_| serde_json::json!({"error": "the API's answer doesn't read"}),
                    )
                };
                let status = u16::try_from(answer.status).unwrap_or(500);
                // Refused, nothing stored: its count may be free for the next send; but for an
                // ID another Parcel holds (409), which stays taken.
                if numbered {
                    let parcel = if (400..500).contains(&status) && status != 409 {
                        Parcel::Refused
                    } else {
                        Parcel::MaybeStored
                    };
                    self.answered(&key, parcel);
                }
                (status, body)
            }
            // No answer: it may have been stored, so its count stays taken.
            Ok(Err(_)) => {
                if numbered {
                    self.answered(&key, Parcel::MaybeStored);
                }
                unavailable_with_key("the agent stopped before the master answered", &key)
            }
            Err(_) => {
                if numbered {
                    self.answered(&key, Parcel::MaybeStored);
                }
                unavailable_with_key(
                    &format!(
                        "no answer from the master within {} s: the call may still be made; send it \
                     again with Idempotency-Key `{key}`",
                        limit.as_secs()
                    ),
                    &key,
                )
            }
        }
    }

    /// Notes a numbered Parcel call with `key` answered (see [`Sent::answered`]).
    fn answered(&self, key: &str, parcel: Parcel) {
        self.parcels_sent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .answered(key, parcel);
    }
}

/// A runner's [`schedr_model::runner::RunnerMessage::ApiCall`] answered: through `api`, or
/// refused where there is none.
pub async fn runner_answer(
    api: Option<&ApiCaller>,
    request: ApiRequest,
) -> schedr_model::runner::AgentMessage {
    let note = request.note();
    let (status, body) = match api {
        Some(api) => api.call(request).await,
        None => unavailable(NO_MASTER),
    };
    schedr_model::runner::AgentMessage::ApiAnswer { status, body, note }
}

/// What a task is told when its request held a secret it read (as a trigger's log is, B189).
pub const MASKED_REQUEST: &str = "schedr: a request to the API held a secret this task read: it \
                                  was sent masked (****), as an output is; event keys differing \
                                  only in secrets count as one key";

/// Why a process that isn't a task's or a trigger's (a connection's test) can't call the API.
pub const NO_MASTER: &str = "schedr's API is called from a task or a trigger a worker runs, as \
                             that task; this process runs for neither (a connection's test)";

/// A key of a call's own, for one made without: unique in this process (the clock and a count).
fn new_call_key() -> String {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    format!("schedr-call-{now:x}-{n}")
}

/// A 503 naming the key the call was made with, to send it again with.
fn unavailable_with_key(why: &str, key: &str) -> (u16, serde_json::Value) {
    (
        503,
        serde_json::json!({ "error": why, "idempotency_key": key }),
    )
}

fn unavailable(why: &str) -> (u16, serde_json::Value) {
    (503, serde_json::json!({ "error": why }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn caller(answer: Option<pb::ApiAnswer>) -> ApiCaller {
        let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
        let kept = Arc::new(std::sync::Mutex::new(Vec::new()));
        ApiCaller::of_attempt(
            &WorkId::new("a1"),
            Arc::new(move |call| {
                sent.lock().unwrap().push(call);
                let (tx, rx) = oneshot::channel();
                match &answer {
                    Some(answer) => {
                        let _ = tx.send(answer.clone());
                    }
                    // Kept unanswered, as a master away.
                    None => kept.lock().unwrap().push(tx),
                }
                rx
            }),
        )
    }

    fn post() -> ApiRequest {
        ApiRequest {
            method: "POST".to_owned(),
            path: "/api/v1/events".to_owned(),
            body: Some(serde_json::json!({"name": "paid", "key": "o-1"})),
            idempotency_key: Some("k".to_owned()),
            masked: false,
        }
    }

    #[tokio::test]
    async fn a_call_gives_what_the_master_answered() {
        let answer = pb::ApiAnswer {
            request_id: 1,
            status: 201,
            body_json: br#"{"id": "e1", "new": true}"#.to_vec(),
        };
        let (status, body) = caller(Some(answer)).call(post()).await;
        assert_eq!(status, 201);
        assert_eq!(body["id"], "e1");
    }

    #[tokio::test]
    async fn a_call_unanswered_in_time_is_unavailable() {
        let (status, body) = caller(None)
            .call_within(post(), Duration::from_millis(20))
            .await;
        assert_eq!(status, 503);
        assert!(
            body["error"]
                .as_str()
                .unwrap()
                .contains("Idempotency-Key `k`")
        );
        assert_eq!(body["idempotency_key"], "k");
        // One made without a key is given one, and told it (Grok's review).
        let keyless = ApiRequest {
            idempotency_key: None,
            ..post()
        };
        let (_, body) = caller(None)
            .call_within(keyless, Duration::from_millis(20))
            .await;
        assert!(
            body["idempotency_key"]
                .as_str()
                .unwrap()
                .starts_with("schedr-call-"),
            "{body}"
        );
    }

    /// `parcels/addressing/id`: an attempt's Parcels numbered in the order sent, a call sent
    /// again with its key keeping its number; other calls and a trigger's untouched.
    #[tokio::test]
    async fn an_attempts_parcels_are_numbered_in_order_a_resend_keeping_its_number() {
        let sent = Arc::new(std::sync::Mutex::new(Vec::<pb::ApiCall>::new()));
        let relay: ApiSend = Arc::new({
            let sent = Arc::clone(&sent);
            move |call| {
                sent.lock().unwrap().push(call);
                let (tx, rx) = oneshot::channel();
                let _ = tx.send(pb::ApiAnswer {
                    request_id: 0,
                    status: 201,
                    body_json: b"{}".to_vec(),
                });
                rx
            }
        });
        let parcel = |key: &str| ApiRequest {
            method: "POST".to_owned(),
            path: "/api/v1/parcels".to_owned(),
            body: Some(serde_json::json!({"to": "acme/eu", "depot": "inbox", "data": 1})),
            idempotency_key: Some(key.to_owned()),
            masked: false,
        };
        let attempt = ApiCaller::of_attempt(&WorkId::new("a1"), Arc::clone(&relay));
        for key in ["k1", "k2", "k1"] {
            attempt.call(parcel(key)).await;
        }
        attempt.call(post()).await;
        let trigger = ApiCaller::of_trigger(&TriggerInstanceId::new("i1"), "sync", relay);
        trigger.call(parcel("k3")).await;
        let numbers: Vec<Option<u64>> = sent
            .lock()
            .unwrap()
            .iter()
            .map(|call| {
                let body: serde_json::Value = serde_json::from_slice(&call.body_json).unwrap();
                body.get("sent").and_then(serde_json::Value::as_u64)
            })
            .collect();
        assert_eq!(numbers, [Some(0), Some(1), Some(0), None, None]);
    }

    /// Decision note 118: a send counted among the attempt's sends of the same content, a
    /// refused one (a 4xx but 409) giving its count back; a cleanup's counted apart, marked.
    #[tokio::test]
    async fn an_attempts_parcels_are_counted_by_content_a_refused_one_giving_its_count_back() {
        let sent = Arc::new(std::sync::Mutex::new(Vec::<pb::ApiCall>::new()));
        let refuse = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let relay: ApiSend = Arc::new({
            let (sent, refuse) = (Arc::clone(&sent), Arc::clone(&refuse));
            move |call| {
                sent.lock().unwrap().push(call);
                let (tx, rx) = oneshot::channel();
                let status = if refuse.load(std::sync::atomic::Ordering::SeqCst) {
                    429
                } else {
                    201
                };
                let _ = tx.send(pb::ApiAnswer {
                    request_id: 0,
                    status,
                    body_json: b"{}".to_vec(),
                });
                rx
            }
        });
        let parcel = |key: &str, data: i32| ApiRequest {
            method: "POST".to_owned(),
            path: "/api/v1/parcels".to_owned(),
            body: Some(serde_json::json!({"to": "acme/eu", "depot": "inbox", "data": data})),
            idempotency_key: Some(key.to_owned()),
            masked: false,
        };
        let attempt = ApiCaller::of_attempt(&WorkId::new("a1"), relay);
        attempt.call(parcel("k1", 1)).await;
        attempt.call(parcel("k2", 1)).await;
        attempt.call(parcel("k3", 2)).await;
        refuse.store(true, std::sync::atomic::Ordering::SeqCst);
        attempt.call(parcel("k4", 1)).await;
        refuse.store(false, std::sync::atomic::Ordering::SeqCst);
        attempt.call(parcel("k5", 1)).await;
        let cleanup = attempt.for_cleanup();
        cleanup.call(parcel("k6", 1)).await;
        let seen: Vec<(u64, bool)> = sent
            .lock()
            .unwrap()
            .iter()
            .map(|call| {
                let body: serde_json::Value = serde_json::from_slice(&call.body_json).unwrap();
                (
                    body["sent"].as_u64().unwrap(),
                    body.get("cleanup").is_some(),
                )
            })
            .collect();
        assert_eq!(
            seen,
            [
                (0, false),
                (1, false),
                (0, false),
                (2, false),
                (2, false),
                (0, true)
            ]
        );
    }

    /// agy's second review of M5.5d1 and d3: a key that was stored, sent again and refused,
    /// keeps its count: the next send of the same content takes the next one.
    #[tokio::test]
    async fn a_stored_keys_count_survives_its_refused_repeat() {
        let sent = Arc::new(std::sync::Mutex::new(Vec::<pb::ApiCall>::new()));
        let refuse = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let relay: ApiSend = Arc::new({
            let (sent, refuse) = (Arc::clone(&sent), Arc::clone(&refuse));
            move |call| {
                sent.lock().unwrap().push(call);
                let (tx, rx) = oneshot::channel();
                let status = if refuse.load(std::sync::atomic::Ordering::SeqCst) {
                    429
                } else {
                    201
                };
                let _ = tx.send(pb::ApiAnswer {
                    request_id: 0,
                    status,
                    body_json: b"{}".to_vec(),
                });
                rx
            }
        });
        let parcel = |key: &str| ApiRequest {
            method: "POST".to_owned(),
            path: "/api/v1/parcels".to_owned(),
            body: Some(serde_json::json!({"to": "acme/eu", "depot": "inbox", "data": 1})),
            idempotency_key: Some(key.to_owned()),
            masked: false,
        };
        let attempt = ApiCaller::of_attempt(&WorkId::new("a1"), relay);
        attempt.call(parcel("k1")).await;
        refuse.store(true, std::sync::atomic::Ordering::SeqCst);
        attempt.call(parcel("k1")).await;
        refuse.store(false, std::sync::atomic::Ordering::SeqCst);
        attempt.call(parcel("k2")).await;
        let counts: Vec<u64> = sent
            .lock()
            .unwrap()
            .iter()
            .map(|call| {
                let body: serde_json::Value = serde_json::from_slice(&call.body_json).unwrap();
                body["sent"].as_u64().unwrap()
            })
            .collect();
        assert_eq!(counts, [0, 0, 1]);
    }

    /// agy's third review of M5.5d1 and d3: two calls with one key overlapping, one stored and
    /// one refused, keep the count whichever answers first; both refused free it.
    #[test]
    fn a_keys_count_is_freed_only_when_none_of_its_calls_stored() {
        let fields = serde_json::json!({"data": 1}).as_object().unwrap().clone();
        let of = |stored| {
            if stored {
                Parcel::MaybeStored
            } else {
                Parcel::Refused
            }
        };
        for stored_first in [true, false] {
            let mut sent = Sent::default();
            assert_eq!(sent.count("k1", &fields), 0);
            assert_eq!(sent.count("k1", &fields), 0);
            sent.answered("k1", of(stored_first));
            sent.answered("k1", of(!stored_first));
            assert_eq!(sent.count("k2", &fields), 1, "stored first: {stored_first}");
        }
        let mut sent = Sent::default();
        sent.count("k1", &fields);
        sent.count("k1", &fields);
        sent.answered("k1", Parcel::Refused);
        sent.answered("k1", Parcel::Refused);
        assert_eq!(sent.count("k2", &fields), 0, "both refused: free");
    }
}
