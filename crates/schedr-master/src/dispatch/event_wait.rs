//! The `wait_for(EventNamed(...))` node (decision 354): no worker takes it; each round the
//! master looks for the first event of its name, and key, posted since its run was created,
//! and ends it with that event, or `TimedOut` past its `max_wait`.

use jiff::Timestamp;
use schedr_db::attempts::ReadyInstance;
use schedr_db::named_events::NamedEvent;
use schedr_db::run_of::SensorWait;
use schedr_model::task::EventNamed;
use schedr_model::value::{DagCtxField, Reference, Value};
use schedr_model::{EventId, Handed};
use serde_json::{Value as Json, json};

use super::{DispatchError, Dispatcher, Waits};
use crate::core::round::InRound;
use crate::execution::WaitEnd;
use crate::mapping;

impl Dispatcher {
    /// A `wait_for(EventNamed(...))` queued: ended with the first matching event posted since
    /// its run was created (one posted before it began waiting counts), `TimedOut` past its
    /// `max_wait`, failed if its key isn't one; else it says what it waits for.
    pub(super) async fn wait_for_event(
        &mut self,
        in_round: &InRound,
        waiting: &ReadyInstance,
        event: &EventNamed,
        max_wait_ms: Option<u64>,
        now: Timestamp,
        reasons: &mut Waits,
    ) -> Result<(), DispatchError> {
        let Some(since) = self.db.ready_since(&waiting.instance_id).await? else {
            return Ok(());
        };
        let Some(run) = self.db.run_record(&waiting.run_id).await? else {
            return Ok(());
        };
        let deadline = self.deadline(since, max_wait_ms);
        // Parked before the look (decision 487): looked at again at its deadline, or when an
        // event of that name is posted.
        self.db
            .park_wait(
                &waiting.instance_id,
                deadline,
                (None, Some(event.of.as_str())),
            )
            .await?;
        let ended = match self.event_key(waiting, event).await? {
            Err(reason) => WaitEnd::Refused {
                reason: format!("its event's key: {reason}"),
            },
            Ok(key) => {
                let wanted = wanted(event);
                let found = self
                    .db
                    .first_named_event(&wanted, key.as_deref(), (run.triggered_at, deadline), None)
                    .await?;
                // One posted after its time ran out doesn't count, though seen late (a round
                // late, a master restarting; Codex's review), as for a run waited for.
                match found.filter(|found| found.posted_at <= deadline) {
                    Some(found) => WaitEnd::Event {
                        value: event_value(&found),
                    },
                    None if now >= deadline => WaitEnd::TimedOut,
                    None => {
                        let reason = waiting_reason(event, key.as_deref());
                        if waiting.queued_reason.as_deref() != Some(reason.as_str()) {
                            reasons.add(waiting, reason, now);
                        }
                        return Ok(());
                    }
                }
            }
        };
        self.whole(async |me| {
            let (_, stops) = me
                .execution
                .wait_ended(in_round, &waiting.run_id, &waiting.task_id, ended, now)
                .await?;
            me.stop(&waiting.run_id, &stops).await
        })
        .await?;
        Ok(())
    }

    /// An `@sensor(wait_for=EventNamed(...))` queued (decision 354): the first matching event
    /// posted since its run was created (after the one its function said `NOT_YET` to; a retry
    /// gets the one it was handed) is recorded and to be assigned with it; past its `max_wait`
    /// it ends `TimedOut`; a key resolving to none fails it; else it says what it waits for.
    /// Returns whether it is to be assigned.
    pub(super) async fn sensor_event(
        &mut self,
        in_round: &InRound,
        waiting: &ReadyInstance,
        event: &EventNamed,
        wait: &SensorWait,
        (deadline, now): (Timestamp, Timestamp),
        reasons: &mut Waits,
    ) -> Result<bool, DispatchError> {
        // Parked before the look (decision 487), as a `wait_for` node is.
        self.db
            .park_wait(
                &waiting.instance_id,
                deadline,
                (None, Some(event.of.as_str())),
            )
            .await?;
        let key = match self.event_key(waiting, event).await? {
            Ok(key) => key,
            Err(reason) => {
                let ended = WaitEnd::Refused {
                    reason: format!("its event's key: {reason}"),
                };
                self.whole(async |me| {
                    let (_, stops) = me
                        .execution
                        .wait_ended(in_round, &waiting.run_id, &waiting.task_id, ended, now)
                        .await?;
                    me.stop(&waiting.run_id, &stops).await
                })
                .await?;
                return Ok(false);
            }
        };
        let again = wait
            .handed
            .clone()
            .filter(|(handed, _)| wait.waited.as_ref().is_none_or(|(seen, _)| seen != handed));
        // A sensor's `wait_for` is its run's DAG version's: what it was handed is an event.
        let again = again.and_then(|(handed, _)| match handed {
            Handed::Event(id) => Some(id),
            Handed::Run(_) | Handed::Parcel(_) => None,
        });
        let found = if let Some(id) = &again {
            self.db.named_events_by_id(id).await?
        } else {
            let Some(run) = self.db.run_record(&waiting.run_id).await? else {
                return Ok(false);
            };
            let wanted = wanted(event);
            let named = (&wanted, key.as_deref());
            match &wait.waited {
                // After one it said `NOT_YET` to: read back a lookback, those passed left out
                // (B185).
                Some((_, at)) => {
                    let back = (self.event_lookback, &waiting.instance_id);
                    self.db
                        .next_named_event_for(named, (run.triggered_at, deadline), *at, back)
                        .await?
                }
                None => {
                    self.db
                        .first_named_event(named.0, named.1, (run.triggered_at, deadline), None)
                        .await?
                }
            }
        };
        // A new one posted after its time ran out doesn't count, though seen late (as for the
        // node, Codex's review of part 1); a retry gets the one it was handed.
        let found = found.filter(|found| again.is_some() || found.posted_at <= deadline);
        if let Some(found) = found {
            self.db
                .hand_item(
                    &waiting.instance_id,
                    &Handed::Event(EventId::new(found.id.as_str())),
                    found.posted_at,
                )
                .await?;
            self.handing
                .insert(waiting.instance_id.clone(), event_value(&found));
            return Ok(true);
        }
        if now >= deadline {
            self.whole(async |me| me.time_out(in_round, waiting, now).await)
                .await?;
            return Ok(false);
        }
        let reason = waiting_reason(event, key.as_deref());
        if waiting.queued_reason.as_deref() != Some(reason.as_str()) {
            reasons.add(waiting, reason, now);
        }
        Ok(false)
    }

    /// The key a wait matches in its run: `None` for any (no key given); `Err` with why for a
    /// key that resolves to no string (an output or parameter of another kind, or missing).
    async fn event_key(
        &self,
        waiting: &ReadyInstance,
        event: &EventNamed,
    ) -> Result<Result<Option<String>, String>, DispatchError> {
        Ok(match self.text_in_run(waiting, event.key.as_ref()).await? {
            Ok(Some(key)) => schedr_model::trigger::check_event_key(&key).map(|()| Some(key)),
            other => other,
        })
    }

    /// A string a waiting step's value stands for in its run (a literal, its `dag_ctx` run ID,
    /// DAG ID or event key, a parameter, an upstream output): `None` for no value; `Err` with
    /// why for one that resolves to no string, or an empty one.
    pub(super) async fn text_in_run(
        &self,
        waiting: &ReadyInstance,
        value: Option<&Value>,
    ) -> Result<Result<Option<String>, String>, DispatchError> {
        let Some(key) = value else {
            return Ok(Ok(None));
        };
        let resolved = match key {
            Value::Literal(json) => Ok(json.clone()),
            Value::Ref(Reference::DagCtx {
                field: DagCtxField::RunId,
            }) => Ok(json!(waiting.run_id)),
            Value::Ref(Reference::DagCtx {
                field: DagCtxField::DagId,
            }) => Ok(json!(waiting.dag.id.as_str())),
            Value::Ref(Reference::DagCtx {
                field: DagCtxField::EventKey,
            }) => match self.db.run_event(&waiting.run_id).await? {
                Some(event) => Ok(json!(event.key)),
                None => Err("`dag_ctx.event.key`: the run has no event".to_owned()),
            },
            Value::Ref(Reference::Param { path }) => {
                // As the runner reads them: a tuple stored as `$tuple`, a dict escaped.
                let params = self.db.run_params(&waiting.run_id).await?;
                mapping::follow(
                    params.as_ref().unwrap_or(&Json::Null),
                    path,
                    "dag_ctx.params",
                    "the run's parameters",
                )
            }
            Value::Ref(reference @ Reference::Output { task, .. }) => {
                // A mapped task's output is the list of its instances' (Codex's review).
                let tasks = std::collections::BTreeSet::from([task]);
                let sources =
                    mapping::sources(&self.db, &waiting.dag, &waiting.run_id, &tasks, |_, _| None)
                        .await?;
                mapping::resolve(&Value::Ref(reference.clone()), &sources)
            }
            // Refused when the DAG is validated.
            _ => Err("it can't be resolved here".to_owned()),
        };
        Ok(match resolved {
            Ok(Json::String(key)) if !key.is_empty() => Ok(Some(key)),
            Ok(Json::String(_)) => Err("it is empty".to_owned()),
            Ok(other) => Err(format!("it is {}, not a string", mapping::kind_of(&other))),
            Err(why) => Err(why),
        })
    }
}

/// What a step waiting for `event` says it waits for (its key masked, as shown): a key read
/// from a field named as a secret (`params.token`) is hidden, as the run's page hides that
/// field (Grok's review).
fn waiting_reason(event: &EventNamed, key: Option<&str>) -> String {
    let secret = matches!(
        &event.key,
        Some(Value::Ref(Reference::Param { path } | Reference::Output { path, .. }))
            if path.iter().any(|elem| matches!(
                elem,
                schedr_model::value::PathElem::Field(name)
                    if schedr_config::masked::names_secret_in_words(name)
            ))
    );
    match key {
        Some(_) if secret => format!("waiting for event `{}` with key `****`", event.of),
        Some(key) => format!(
            "waiting for event `{}` with key `{}`",
            event.of,
            schedr_config::masked::mask_text(key)
        ),
        None => format!("waiting for event `{}`", event.of),
    }
}

/// An event as the node's output, a `ReceivedEvent[Json]` (a dataclass, stored as its fields): its
/// data's dicts shaped like a tag escaped (B66), its `at` a tagged `datetime`.
pub(crate) fn event_value(event: &NamedEvent) -> Json {
    let value = json!({
        "key": event.key,
        "data": schedr_model::params::escape_tags(&event.data),
        "at": {"$datetime": event.at.to_string()},
        "name": event.name,
        "local": event.origin.local,
        "own": event.origin.own,
        // The whole stamp, always (decision note 77: none of it is ever made up when read).
        "federation": event.origin.federation,
        "sender": event.origin.sender,
    });
    value
}

/// What an `EventNamed` wants, as the database reads it.
fn wanted(event: &EventNamed) -> schedr_db::named_events::Wanted<'_> {
    schedr_db::named_events::Wanted {
        of: &event.of,
        messages: &event.messages,
    }
}
