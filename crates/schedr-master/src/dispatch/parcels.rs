//! The `Parcel` node (decision 549, `parcels/sending/node`): no worker takes it. The master starts
//! its attempt with its Parcel's ID recorded first (a retry takes the first attempt's), queues the
//! Parcel in the outbox by that ID (once: `send_parcel` keeps one per ID), and ends the attempt
//! when its sender is told what it waits for: `Delivered`, or `Read` with `wait_for=Read`; else
//! `TimedOut` at its `max_wait`, grey, the run successful. A `TriggerDagOperator`'s shape
//! (`chained.rs`): its run's context read the same way, ended the same way.

use schedr_model::{Handed, ParcelIdentity, RunId};
use std::collections::BTreeMap;

use jiff::Timestamp;
use schedr_db::attempts::{AttemptEnd, ChainedAttempt, ReadyInstance};
use schedr_db::parcels::holds::TakenParcel;
use schedr_db::parcels::nodes::ParcelAttempt;
use schedr_db::parcels::{Awaits, NewParcel, OutState, SentParcel};
use schedr_model::AttemptStatus;
use schedr_model::annotations::Annotations;
use schedr_model::parcels::{Address, ParcelAddress, ParcelAwaits, ParcelTo};
use schedr_model::task::TaskKind;
use schedr_model::value::Value;
use serde_json::{Value as Json, json};

use super::chained::{Context, Ended, failed, succeeded};
use super::{DispatchError, Dispatcher, Outgoing};
use crate::core::round::InRound;
use crate::execution::TIMED_OUT;

/// Error kinds of a `Parcel` node, none tried again (each would fail the same way): its address,
/// data or key can't be read for the run, a contact `[parcels.contacts]` doesn't name, or the
/// deployment sends nothing (`[messages] sender` unset).
pub const PARCEL_REFUSED: &str = "parcel_refused";

/// What the master needs to send Parcels (decision 549): `[messages] sender`, `[parcels]
/// contacts` and `outbox_max`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParcelSettings {
    /// This deployment's sender name; `None`: it sends no Parcels.
    pub sender: Option<String>,
    /// `[parcels.contacts]`: addresses by a name of this deployment's own.
    pub contacts: BTreeMap<String, Address>,
    /// `[parcels] outbox_max`: past it a Parcel waits to be queued.
    pub outbox_max: u64,
    /// `[parcels] max_returns`: a copy returned unread this many times is dropped.
    pub max_returns: u32,
    /// The most held copies a round settles (`[limits] retention_batch`).
    pub settle_batch: u32,
    /// `[events] max_size`: the most bytes a Parcel's data takes as JSON.
    pub max_data_size: usize,
}

impl Default for ParcelSettings {
    /// No sender, no contacts, 100,000 Parcels repeating at most, 3 returns, 1,000 settled a
    /// round.
    fn default() -> Self {
        Self {
            sender: None,
            contacts: BTreeMap::new(),
            outbox_max: 100_000,
            max_returns: 3,
            settle_batch: 1000,
            max_data_size: 1024 * 1024,
        }
    }
}

/// A `Parcel` node's settings, as the DAG gives them.
struct Node<'a> {
    address: &'a ParcelAddress,
    data: &'a Value,
    key: Option<&'a Value>,
    in_reply_to: Option<&'a Value>,
    annotations: &'a BTreeMap<String, Value>,
    wait_for: ParcelAwaits,
    max_wait_ms: Option<u64>,
}

/// Where it goes and what it says, resolved for the run.
struct Resolved {
    federation: String,
    sender: String,
    depot: Option<String>,
    data: Json,
    key: Option<String>,
    in_reply_to: Option<String>,
    annotations: Annotations,
}

impl Dispatcher {
    /// Starts the queued `Parcel` nodes, then moves each open one on: queues its Parcel if it
    /// isn't yet, and ends it as above.
    pub(super) async fn parcels_into(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        queued: &[ReadyInstance],
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        for ready in queued {
            let id = schedr_db::parcels::parcel_id(
                &ready.run_id,
                &ready.task_id,
                ready.map_index,
                schedr_db::parcels::SentFrom::Node,
            );
            self.db
                .start_parcel_attempt(&ready.instance_id, &id, now)
                .await?;
        }
        // The attempts as read once: one failed here may have cancelled its run's others, which
        // the list doesn't show; they wait for the next round, which reads it (as
        // `chained_into`; agy's review of M5.5d2: a cancelled sibling still sent its Parcel).
        let mut failed_runs = std::collections::BTreeSet::new();
        for attempt in self.db.parcel_attempts().await? {
            if failed_runs.contains(&attempt.run_id) {
                continue;
            }
            if self.parcel_step(in_round, &attempt, now, outgoing).await? {
                failed_runs.insert(attempt.run_id.clone());
            }
        }
        Ok(())
    }

    /// Moves one open attempt on; whether it failed it (its run may cancel its siblings).
    async fn parcel_step(
        &mut self,
        in_round: &InRound,
        attempt: &ParcelAttempt,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<bool, DispatchError> {
        let context_of = as_chained(attempt);
        let dag = attempt.dag.clone();
        let kind = dag.task(&attempt.task_id).map(|t| &t.kind);
        let Some(TaskKind::Parcel {
            address,
            data,
            key,
            in_reply_to,
            annotations,
            wait_for,
            max_wait_ms,
        }) = kind
        else {
            let end = failed(
                PARCEL_REFUSED,
                "NotAParcel",
                "its task is no longer a Parcel",
            );
            self.end_chained(in_round, &context_of, end, None, now)
                .await?;
            return Ok(true);
        };
        let node = Node {
            address,
            data,
            key: key.as_ref(),
            in_reply_to: in_reply_to.as_ref(),
            annotations,
            wait_for: *wait_for,
            max_wait_ms: *max_wait_ms,
        };
        if attempt.cancel_requested {
            // The Parcel goes on repeating to its deadline: a receipt then changes nothing here.
            let end = AttemptEnd::by_master(AttemptStatus::Cancelled);
            self.end_chained(in_round, &context_of, end, None, now)
                .await?;
            let _ = outgoing;
            return Ok(false);
        }
        let deadline = self.deadline(attempt.started_at, node.max_wait_ms);
        let state = match attempt.state {
            Some(state) => Some(state),
            None => match self
                .queue_parcel(attempt, &context_of, &node, deadline, now)
                .await?
            {
                Ok(state) => state,
                Err(why) => {
                    let end = failed(PARCEL_REFUSED, "ParcelRefused", &why);
                    self.end_chained(in_round, &context_of, end, None, now)
                        .await?;
                    return Ok(true);
                }
            },
        };
        let ended: Option<(AttemptEnd, Option<Ended>)> = match (node.wait_for, state) {
            (ParcelAwaits::Delivered, Some(s)) if s >= OutState::Delivered => {
                Some(succeeded("Delivered", json!({"id": attempt.parcel_id})))
            }
            (ParcelAwaits::Read, Some(OutState::Read)) => {
                Some(succeeded("Read", json!({"id": attempt.parcel_id})))
            }
            // Some read, the rest expired: it will never be `Read` (DN113).
            (ParcelAwaits::Read, Some(OutState::PartlyReadFinal)) => {
                Some(succeeded("PartlyRead", json!({"id": attempt.parcel_id})))
            }
            // A reading run refused it, and nobody read it (decision 557).
            (ParcelAwaits::Read, Some(OutState::Refused)) => {
                let reason = self.refused_for(&attempt.parcel_id).await?;
                let output = json!({"id": attempt.parcel_id, "reason": reason});
                Some(succeeded("Refused", output))
            }
            // A receipt past its time doesn't count, as a run waited for (seen a round late).
            _ if now >= deadline => Some(succeeded(TIMED_OUT, json!({}))),
            _ => None,
        };
        if let Some((end, output)) = ended {
            self.end_chained(in_round, &context_of, end, output, now)
                .await?;
        }
        Ok(false)
    }

    /// Why the sent Parcel `id` is `refused`: its own receipt's reason, the first.
    async fn refused_for(&self, id: &str) -> Result<String, DispatchError> {
        let receipts = self.db.parcel_receipts(id).await?;
        let refused = receipts
            .into_iter()
            .find(|r| r.said == "refused" && r.dag.is_none());
        Ok(refused.and_then(|r| r.reason).unwrap_or_default())
    }

    /// Queues the attempt's Parcel by its ID: its state once queued (`None` while the outbox is
    /// full: it waits); `Err` with why it can't be sent.
    async fn queue_parcel(
        &mut self,
        attempt: &ParcelAttempt,
        context_of: &ChainedAttempt,
        node: &Node<'_>,
        deadline: Timestamp,
        now: Timestamp,
    ) -> Result<Result<Option<OutState>, String>, DispatchError> {
        let Some(sent_by) = self.parcels.sender.clone() else {
            return Ok(Err(
                "this deployment sends nothing: `[messages] sender` isn't set".into(),
            ));
        };
        let resolved = match self.resolve_parcel(context_of, node).await? {
            Ok(resolved) => resolved,
            Err(why) => return Ok(Err(why)),
        };
        let parcel = NewParcel {
            id: &attempt.parcel_id,
            to_federation: &resolved.federation,
            to_sender: &resolved.sender,
            depot: resolved.depot.as_deref(),
            key: resolved.key.as_deref(),
            in_reply_to: resolved.in_reply_to.as_deref(),
            data: &resolved.data,
            annotations: &resolved.annotations,
            deadline,
            run_id: Some(&attempt.run_id),
            awaits: match node.wait_for {
                ParcelAwaits::Delivered => Awaits::Delivered,
                ParcelAwaits::Read => Awaits::Read,
            },
        };
        let sent = self
            .db
            .send_parcel(&parcel, &sent_by, None, now, self.parcels.outbox_max)
            .await?;
        Ok(match sent {
            SentParcel::New(stored) | SentParcel::Again(stored) => Ok(Some(stored.state)),
            // It waits, the outbox counted again next round (`[parcels] outbox_max`).
            SentParcel::Full(_) => Ok(None),
            SentParcel::KeyTaken => Err(format!(
                "its ID `{}` was taken by another Parcel",
                attempt.parcel_id
            )),
        })
    }

    /// Where the node's Parcel goes and what it says, read for the run; `Err` with why it
    /// can't be.
    async fn resolve_parcel(
        &self,
        attempt: &ChainedAttempt,
        node: &Node<'_>,
    ) -> Result<Result<Resolved, String>, DispatchError> {
        let context = Context::read(&self.db, attempt).await?;
        let read =
            async |value: &Value, what: &str| -> Result<Result<Json, String>, DispatchError> {
                Ok(self
                    .resolve_here(attempt, &context, value)
                    .await?
                    .map(|json| schedr_model::params::shown(&json))
                    .map_err(|why| format!("`{what}`: {why}")))
            };
        let text = async |value: Option<&Value>,
                          what: &str|
               -> Result<Result<Option<String>, String>, DispatchError> {
            let Some(value) = value else {
                return Ok(Ok(None));
            };
            Ok(match read(value, what).await? {
                Ok(Json::String(text)) => Ok(Some(text)),
                Ok(other) => Err(format!(
                    "`{what}` is {}, not a string",
                    crate::mapping::kind_of(&other)
                )),
                Err(why) => Err(why),
            })
        };
        let (address, depot, mut in_reply_to) = match node.address {
            ParcelAddress::To { to, depot } => {
                let address = match to {
                    ParcelTo::Address(address) => address.clone(),
                    ParcelTo::Contact(name) => match self.parcels.contacts.get(name) {
                        Some(address) => address.clone(),
                        None => {
                            return Ok(Err(format!(
                                "`to=Contact({name:?})`: `[parcels.contacts]` has no `{name}`"
                            )));
                        }
                    },
                    ParcelTo::Value(value) => match text(Some(value), "to").await? {
                        Ok(Some(text)) => match Address::new(text) {
                            Ok(address) => address,
                            Err(why) => return Ok(Err(format!("`to`: {why}"))),
                        },
                        Ok(None) => return Ok(Err("`to` is missing".into())),
                        Err(why) => return Ok(Err(why)),
                    },
                };
                (address, Some(depot.as_str().to_owned()), None)
            }
            ParcelAddress::ReplyTo(value) => {
                // The received Parcel answered: its sender, and its ID as `in_reply_to`.
                let answered = match read(value, "reply_to").await? {
                    Ok(answered) => answered,
                    Err(why) => return Ok(Err(why)),
                };
                match sender_of(&answered) {
                    Ok((address, id)) => (address, None, Some(id)),
                    Err(why) => return Ok(Err(why)),
                }
            }
        };
        let data = match read(node.data, "data").await? {
            Ok(data) => data,
            Err(why) => return Ok(Err(why)),
        };
        let key = match text(node.key, "key").await? {
            Ok(key) => key,
            Err(why) => return Ok(Err(why)),
        };
        if let Err(why) = checked(&data, key.as_deref(), self.parcels.max_data_size) {
            return Ok(Err(why));
        }
        if in_reply_to.is_none() {
            in_reply_to = match text(node.in_reply_to, "in_reply_to").await? {
                Ok(id) => id,
                Err(why) => return Ok(Err(why)),
            };
        }
        // A Parcel ID, whichever way it came: refused here, never by the database.
        let in_reply_to = match in_reply_to.as_deref().map(parcel_ref).transpose() {
            Ok(id) => id,
            Err(why) => return Ok(Err(format!("`in_reply_to`: {why}"))),
        };
        let annotations = match self
            .resolve_annotations(attempt, &context, node.annotations)
            .await?
        {
            Ok(annotations) => annotations,
            Err(why) => return Ok(Err(why)),
        };
        let (federation, sender) = address.parts();
        Ok(Ok(Resolved {
            federation: federation.to_owned(),
            sender: sender.to_owned(),
            depot,
            data,
            key,
            in_reply_to,
            annotations,
        }))
    }
}

/// The sender and the ID of `answered`, the received Parcel a reply goes back for.
fn sender_of(answered: &Json) -> Result<(Address, String), String> {
    let field = |name: &str| answered.get(name).and_then(Json::as_str);
    let (Some(id), Some(sender)) = (field("id"), field("sender")) else {
        return Err("`reply_to` isn't a received Parcel (it has no `id` and `sender`)".to_owned());
    };
    let address = Address::new(sender).map_err(|why| format!("`reply_to`'s sender: {why}"))?;
    Ok((address, id.to_owned()))
}

impl Dispatcher {
    /// A node's annotations, read for the run (decision 556); `Err` with why one can't be.
    async fn resolve_annotations(
        &self,
        attempt: &ChainedAttempt,
        context: &Context,
        given: &BTreeMap<String, Value>,
    ) -> Result<Result<Annotations, String>, DispatchError> {
        let mut read = BTreeMap::new();
        for (name, value) in given {
            let shown = self
                .resolve_here(attempt, context, value)
                .await?
                .map(|json| schedr_model::params::shown(&json));
            match shown {
                Ok(Json::String(text)) => read.insert(name.clone(), text),
                Ok(other) => {
                    return Ok(Err(format!(
                        "annotation `{name}` is {}, not a string",
                        crate::mapping::kind_of(&other)
                    )));
                }
                Err(why) => return Ok(Err(format!("annotation `{name}`: {why}"))),
            };
        }
        Ok(Annotations::new(read))
    }
}

/// A node's data and key checked as the API checks a sent Parcel's: refused here, never by the
/// receiver (agy's review of M5.5d1 and d3).
fn checked(data: &Json, key: Option<&str>, max_size: usize) -> Result<(), String> {
    if let Some(problem) = schedr_model::parcels::data_problem(data, max_size) {
        return Err(problem.to_string());
    }
    if let Some(Err(why)) = key.map(schedr_model::trigger::check_event_key) {
        return Err(format!("`key`: {why}"));
    }
    Ok(())
}

/// The attempt read as a `TriggerDagOperator`'s: its run's context (`dag_ctx`, parameters,
/// upstream outputs) and its end are found the same way.
fn as_chained(attempt: &ParcelAttempt) -> ChainedAttempt {
    ChainedAttempt {
        id: attempt.id.clone(),
        instance_id: attempt.instance_id.clone(),
        run_id: attempt.run_id.clone(),
        task_id: attempt.task_id.clone(),
        map_index: attempt.map_index,
        started_at: attempt.started_at,
        // It starts no run: the Parcel's ID in its place, read by nothing here.
        chained_run_id: RunId::new(attempt.parcel_id.clone()),
        chained_state: None,
        chained_ended_at: None,
        dag: attempt.dag.clone(),
        cancel_requested: attempt.cancel_requested,
        run_kind: attempt.run_kind,
        planned_for: attempt.planned_for,
        since: attempt.since,
    }
}

/// The key a Parcels wait parks on (decision 487's mechanism): a depot's, or a sent Parcel's
/// replies'. `@` is in no event name, so none is woken by an event.
#[must_use]
pub fn wake_key(source: &schedr_db::parcels::holds::Source<'_>) -> String {
    match source {
        schedr_db::parcels::holds::Source::Depot(depot) => format!("@depot:{depot}"),
        schedr_db::parcels::holds::Source::Replies(id) => format!("@replies:{id}"),
    }
}

/// A Parcel taken, as the step is handed it (`ReceivedParcel`): its data's tags escaped and its
/// time a tagged datetime, as an event's (`event_value`).
#[must_use]
pub fn parcel_value(parcel: &schedr_db::parcels::holds::TakenParcel) -> Json {
    json!({
        "id": parcel.id,
        "sender": format!("{}/{}", parcel.federation, parcel.sender),
        "depot": parcel.depot,
        "key": parcel.key,
        "in_reply_to": parcel.in_reply_to,
        "data": schedr_model::params::escape_tags(&parcel.data),
        "received_at": {"$datetime": parcel.received_at.to_string()},
    })
}

/// A Parcel a sensor was handed, `at`, as a place in the order copies are taken in; `None` for
/// anything else.
fn after_of((seen, at): &(Handed, Timestamp)) -> Option<schedr_db::parcels::holds::After<'_>> {
    match seen {
        Handed::Parcel(parcel) => Some(schedr_db::parcels::holds::After {
            at: *at,
            id: &parcel.id,
            federation: &parcel.federation,
            sender: &parcel.sender,
        }),
        Handed::Run(_) | Handed::Event(_) => None,
    }
}

/// What a step reading `reader` is given of the Parcels it took: the Parcel, or a list of them
/// when its reader takes `all=True`.
fn taken_value(
    dag: &schedr_model::Dag,
    reader: &schedr_model::parcels::ReaderRef,
    taken: &[TakenParcel],
) -> Json {
    use schedr_model::parcels::ReaderRef;
    let all = match reader {
        ReaderRef::Depot(depot) => dag.depots.iter().any(|d| &d.name == depot && d.reader.all),
        ReaderRef::Replies(task) => dag
            .replies
            .iter()
            .any(|r| &r.parcel == task && r.reader.all),
    };
    match taken.first() {
        Some(first) if !all => parcel_value(first),
        _ => Json::Array(taken.iter().map(parcel_value).collect()),
    }
}

/// A Parcel ID a DAG gives (`in_reply_to`, a reply's received Parcel), as stored: a UUID,
/// written canonically; anything else is refused before it reaches the database, where
/// Postgres would refuse the statement (agy's review of M5.5d2).
pub(crate) fn parcel_ref(text: &str) -> Result<String, String> {
    schedr_db::canonical_uuid(text).ok_or_else(|| format!("`{text}` isn't a Parcel ID (a UUID)"))
}

/// What a step reading `reader` says it waits for.
fn reader_wait_reason(reader: &schedr_model::parcels::ReaderRef) -> String {
    match reader {
        schedr_model::parcels::ReaderRef::Depot(depot) => {
            format!("waits for a Parcel in depot `{depot}`")
        }
        schedr_model::parcels::ReaderRef::Replies(task) => {
            format!("waits for a reply to `{task}`'s Parcel")
        }
    }
}

impl Dispatcher {
    /// A `wait_for(reader)` queued (decision 549, `parcels/depots/uses`): when its turn comes it
    /// takes what its reader matches (held for its run) and ends with it; past its `max_wait`
    /// it ends `TimedOut`; a key that doesn't read fails it; else it says what it waits for.
    pub(super) async fn wait_for_parcels(
        &mut self,
        in_round: &InRound,
        waiting: &ReadyInstance,
        reader: &schedr_model::parcels::ReaderRef,
        max_wait_ms: Option<u64>,
        now: Timestamp,
        reasons: &mut super::Waits,
    ) -> Result<(), DispatchError> {
        use crate::execution::WaitEnd;
        let Some(since) = self.db.ready_since(&waiting.instance_id).await? else {
            return Ok(());
        };
        let deadline = self.deadline(since, max_wait_ms);
        let ended = match self
            .reader_takes(waiting, reader, deadline, (None, false))
            .await?
        {
            Some(Ok(taken)) => WaitEnd::Event {
                value: taken_value(&waiting.dag, reader, &taken),
            },
            Some(Err(reason)) => WaitEnd::Refused { reason },
            None if now >= deadline => WaitEnd::TimedOut,
            None => {
                let reason = reader_wait_reason(reader);
                if waiting.queued_reason.as_deref() != Some(reason.as_str()) {
                    reasons.add(waiting, reason, now);
                }
                return Ok(());
            }
        };
        self.whole(async |me| {
            let (_, stops) = me
                .execution
                .wait_ended(in_round, &waiting.run_id, &waiting.task_id, ended, now)
                .await?;
            me.stop(&waiting.run_id, &stops).await
        })
        .await
    }

    /// A task with `parcels=` queued (decision 549, `parcels/depots/uses`): its first attempt
    /// starts once its reader takes something, held for the step (a retry gets the same),
    /// handed to its `param`; a key that doesn't read fails it, and so does nothing within its
    /// `max_wait` (`[sensors] default_max_wait` when not given, DN114); else it says what it
    /// waits for. Whether it is to be assigned.
    pub(super) async fn task_parcels(
        &mut self,
        in_round: &InRound,
        waiting: &ReadyInstance,
        parcels: &schedr_model::parcels::TaskParcels,
        now: Timestamp,
        reasons: &mut super::Waits,
    ) -> Result<bool, DispatchError> {
        use crate::execution::WaitEnd;
        let Some(since) = self.db.ready_since(&waiting.instance_id).await? else {
            return Ok(false);
        };
        let deadline = self.deadline(since, parcels.max_wait_ms);
        let reader = &parcels.reader;
        let taken = match self
            .reader_takes(waiting, reader, deadline, (None, false))
            .await?
        {
            None if now >= deadline => Some(Err(format!(
                "no Parcel came within its max_wait ({:#})",
                deadline.duration_since(since)
            ))),
            taken => taken,
        };
        match taken {
            Some(Ok(taken)) => {
                let value = taken_value(&waiting.dag, reader, &taken);
                self.handing.insert(waiting.instance_id.clone(), value);
                Ok(true)
            }
            Some(Err(reason)) => {
                self.whole(async |me| {
                    let ended = WaitEnd::Refused { reason };
                    let (_, stops) = me
                        .execution
                        .wait_ended(in_round, &waiting.run_id, &waiting.task_id, ended, now)
                        .await?;
                    me.stop(&waiting.run_id, &stops).await
                })
                .await?;
                Ok(false)
            }
            None => {
                let reason = reader_wait_reason(reader);
                if waiting.queued_reason.as_deref() != Some(reason.as_str()) {
                    reasons.add(waiting, reason, now);
                }
                Ok(false)
            }
        }
    }

    /// What `reader` takes for `waiting` now, held for it (what it holds already, if anything,
    /// else the oldest unread after `after`, a copy a sensor's function said `NOT_YET` to): the
    /// Parcels, one unless its reader takes `all=True` and `one` isn't asked; or why it can't
    /// (its key or `in_reply_to` doesn't read for the run, or isn't a Parcel ID); `None` while
    /// nothing matches, or its reply box's Parcel isn't sent. Parked on its depot (or reply box)
    /// until `look_again` before it looks, so a Parcel stored meanwhile wakes it (decision 487).
    /// The one place a reader's filters become a take (agy's review of M5.5d2).
    async fn reader_takes(
        &mut self,
        waiting: &ReadyInstance,
        reader: &schedr_model::parcels::ReaderRef,
        look_again: Timestamp,
        (after, one): (Option<schedr_db::parcels::holds::After<'_>>, bool),
    ) -> Result<Option<Result<Vec<TakenParcel>, String>>, DispatchError> {
        use schedr_db::parcels::holds::{Source, Take};
        use schedr_model::parcels::ReaderRef;
        let dag = waiting.dag.clone();
        let (spec, sent) = match reader {
            ReaderRef::Depot(depot) => (
                dag.depots
                    .iter()
                    .find(|d| &d.name == depot)
                    .map(|d| (&d.reader, d.name.as_str())),
                None,
            ),
            ReaderRef::Replies(task) => {
                let sent = self.db.parcel_id_of(&waiting.run_id, task).await?;
                (
                    dag.replies
                        .iter()
                        .find(|r| &r.parcel == task)
                        .map(|r| (&r.reader, "")),
                    Some(sent),
                )
            }
        };
        let (spec, source) = match (spec, &sent) {
            (None, _) => return Ok(Some(Err("its reader isn't in the DAG".to_owned()))),
            // Its Parcel isn't sent yet: nothing can have answered it.
            (Some(_), Some(None)) => return Ok(None),
            (Some((spec, _)), Some(Some(id))) => (spec, Source::Replies(id)),
            (Some((spec, depot)), None) => (spec, Source::Depot(depot)),
        };
        let key = match self.text_in_run(waiting, spec.key.as_ref()).await? {
            Ok(key) => key,
            Err(why) => return Ok(Some(Err(format!("its reader's key: {why}")))),
        };
        let in_reply_to = match self.text_in_run(waiting, spec.in_reply_to.as_ref()).await? {
            Ok(id) => id.map(|id| parcel_ref(&id)).transpose(),
            Err(why) => Err(why),
        };
        let in_reply_to = match in_reply_to {
            Ok(id) => id,
            Err(why) => return Ok(Some(Err(format!("its reader's in_reply_to: {why}")))),
        };
        let take = Take {
            dag_id: &dag.id,
            source,
            senders: &spec.senders,
            key: key.as_deref(),
            in_reply_to: in_reply_to.as_deref(),
            most: if spec.all && !one { spec.most } else { 1 },
            settled_by: spec.settled_by.as_ref().map(schedr_model::TaskId::as_str),
            after,
        };
        // Parked before the look, committed (decision 487): a Parcel stored after it wakes the
        // step; a take that fails leaves it parked, unparked next round (B330, `wait_for_runs`).
        self.db
            .park_wait(
                &waiting.instance_id,
                look_again,
                (None, Some(&wake_key(&source))),
            )
            .await?;
        let taken = self
            .db
            .take_parcels(waiting.instance_id.as_str(), &take)
            .await?;
        Ok((!taken.is_empty()).then_some(Ok(taken)))
    }

    /// An `@sensor(wait_for=reader)` queued (decision 549, `parcels/depots/uses`): handed a
    /// Parcel its reader takes, held for the step (a retry gets the same); one its function
    /// said `NOT_YET` to goes back unread, and a later one is taken. Past its `max_wait` it
    /// ends `TimedOut`; else it says what it waits for. Whether it is to be assigned.
    pub(super) async fn sensor_parcels(
        &mut self,
        in_round: &InRound,
        waiting: &ReadyInstance,
        reader: &schedr_model::parcels::ReaderRef,
        wait: &schedr_db::run_of::SensorWait,
        (deadline, now): (Timestamp, Timestamp),
        reasons: &mut super::Waits,
    ) -> Result<bool, DispatchError> {
        // Its function said `NOT_YET` to the one handed: given back then (`result_update`, agy's
        // thirteenth review of M5.5d2), a later one taken here, never released here again (its
        // fourteenth: a Parcel held after a failed hand-over was given back too). A Parcel is
        // recorded as handed by its whole identity (two senders may send one ID).
        let after = wait.waited.as_ref().and_then(after_of);
        match self
            .reader_takes(waiting, reader, deadline, (after, true))
            .await?
        {
            Some(Ok(taken)) => {
                let parcel = &taken[0];
                let handed = Handed::Parcel(ParcelIdentity {
                    federation: parcel.federation.clone(),
                    sender: parcel.sender.clone(),
                    id: parcel.id.clone(),
                });
                self.db
                    .hand_item(&waiting.instance_id, &handed, parcel.received_at)
                    .await?;
                self.handing
                    .insert(waiting.instance_id.clone(), parcel_value(parcel));
                Ok(true)
            }
            Some(Err(why)) => {
                let ended = crate::execution::WaitEnd::Refused { reason: why };
                self.whole(async |me| {
                    let (_, stops) = me
                        .execution
                        .wait_ended(in_round, &waiting.run_id, &waiting.task_id, ended, now)
                        .await?;
                    me.stop(&waiting.run_id, &stops).await
                })
                .await?;
                Ok(false)
            }
            None if now >= deadline => {
                self.whole(async |me| me.time_out(in_round, waiting, now).await)
                    .await?;
                Ok(false)
            }
            None => {
                let reason = reader_wait_reason(reader);
                if waiting.queued_reason.as_deref() != Some(reason.as_str()) {
                    reasons.add(waiting, reason, now);
                }
                Ok(false)
            }
        }
    }
}
