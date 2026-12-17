//! Event-triggered DAGs' triggers (M4.11b): one running per DAG, on a worker's watcher slot, from
//! its bookmark; each new key it finds starts a run.

use schedr_model::{
    DagId, RunEvent, RunId, SensorMode, TaskId, TaskKind, Trigger, TriggerInstanceId,
};
use schedr_model::{EventId, Handed, HandedKind, WorkerId};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use schedr_db::dags::NO_FIRE;
use schedr_db::run_of::{HandedItem, RunOfFrom, RunOfSeen, TriggerSource};
use schedr_db::runs::ActiveDag;
use schedr_db::timeline::Level;
use schedr_db::triggers::{
    STOPPED_BACK_PRESSURE, STOPPED_RETURNED, TriggerEnd, TriggerHold, TriggerRecord,
};
use schedr_db::{Database, DbError};
use schedr_model::task::{EventNamed, SensorWaitFor, WaitSource};
use schedr_model::trigger::{TRIGGER_NOT_PLACED, check_event_key};
use schedr_model::value::Value;
use schedr_proto::pb::{self, master_message, worker_message};
use serde_json::json;

use super::stream_read::{StreamOf, TriggerWord};
use super::{CoreError, MasterCore};
use crate::dispatch::Outgoing;
use crate::metrics::TriggerCounts;

/// The error a generator's return ends it with.
const TRIGGER_RETURNED: &str = "trigger_returned";

/// The most of a trigger's error kept for people.
const MAX_ERROR_CHARS: usize = 4096;

/// What the pass decides for a DAG's running trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Keep {
    /// It goes on.
    Yes,
    /// Stopped, the worker told.
    Stop,
    /// Stopped: too many of its runs are queued. It starts again when they have started.
    BackPressure,
    /// Stopped: it found nothing for `restart_if_idle`. It starts again at once.
    Idle,
}

/// Whether a DAG should have its trigger running now.
fn wanted(active: &ActiveDag, now: Timestamp) -> bool {
    let Trigger::Event { start, end, .. } = &active.dag.trigger else {
        return false;
    };
    !active.paused
        && active.held.is_none()
        && start.is_none_or(|start| start <= now)
        && end.is_none_or(|end| now <= end)
}

/// Whether a generator found nothing for its `restart_if_idle`; a poke's calls have their limit.
fn idle_too_long(record: &TriggerRecord, dag: &ActiveDag, now: Timestamp) -> bool {
    idle_deadline(record, dag).is_some_and(|at| at < now)
}

/// When the trigger loop must look at `dag`'s trigger again on its own (decision 486), at `now`
/// after a pass: the earliest of its window opening or closing, its restart's backoff ending
/// and a generator's `restart_if_idle` coming; [`NO_FIRE`] when none is ahead (a `RunOf` or an
/// `EventNamed` has none: what it waits for is a write). A `restart_if_idle` passed already
/// (the pass couldn't restart it) comes back as `now`: looked at again at the next tick.
fn next_look(dag: &ActiveDag, record: Option<&TriggerRecord>, now: Timestamp) -> Timestamp {
    let Trigger::Event { start, end, .. } = &dag.dag.trigger else {
        return NO_FIRE;
    };
    let running = record.is_some_and(|r| r.instance_id.is_some());
    let backoff = record.filter(|_| !running).and_then(|r| r.not_before);
    let idle = record
        .filter(|_| running)
        .and_then(|r| idle_deadline(r, dag));
    [*start, *end, backoff, idle]
        .into_iter()
        .flatten()
        .filter(|at| *at > now || Some(*at) == idle)
        .map(|at| at.max(now))
        .min()
        .unwrap_or(NO_FIRE)
}

/// When a running generator has found nothing for its `restart_if_idle` (a poke's calls have
/// their limit, so a poke has none).
fn idle_deadline(record: &TriggerRecord, dag: &ActiveDag) -> Option<Timestamp> {
    let Trigger::Event {
        task,
        restart_if_idle_ms: Some(idle),
        ..
    } = &dag.dag.trigger
    else {
        return None;
    };
    if matches!(
        task.kind,
        TaskKind::Sensor {
            mode: SensorMode::Poke,
            ..
        }
    ) {
        return None;
    }
    let since = record.last_event_at.max(record.started_at)?;
    since
        .checked_add(SignedDuration::from_millis(
            i64::try_from(*idle).unwrap_or(i64::MAX),
        ))
        .ok()
}

/// What an `@trigger(wait_for=RunOf(...))` waits for, and its `run_retries` (decision 353).
pub(crate) fn waits_for(dag: &schedr_model::Dag) -> Option<(&SensorWaitFor, Option<u32>)> {
    let Trigger::Event {
        task, run_retries, ..
    } = &dag.trigger
    else {
        return None;
    };
    let TaskKind::Sensor {
        wait_for: Some(wait),
        ..
    } = &task.kind
    else {
        return None;
    };
    Some((wait, *run_retries))
}

/// What an `@trigger(wait_for=...)`'s cursor is of: its source, as stored with it, and the kind
/// of item it gives.
fn source_of(wait: &SensorWaitFor) -> TriggerSource {
    let (source, kind) = match wait.source() {
        Some(WaitSource::RunOf(run_of)) => (serde_json::to_string(run_of), HandedKind::Run),
        Some(WaitSource::Event(event)) => (serde_json::to_string(event), HandedKind::Event),
        None => (Ok(String::new()), HandedKind::Run),
    };
    TriggerSource {
        source: source.unwrap_or_default(),
        kind,
    }
}

/// The most runs one look for the next run to hand passes because they are gone.
const GONE_RUNS_OF_A_LOOK: usize = 10;

/// The wait before a trigger that failed `failures` times in a row starts again: doubling, up to
/// `most`.
fn backoff(failures: u32, first: Duration, most: Duration) -> Duration {
    let doubled = 2_u32
        .checked_pow(failures.saturating_sub(1))
        .unwrap_or(u32::MAX);
    first.saturating_mul(doubled).min(most)
}

/// How many runs one pass starts for a DAG started by `RunOf`; the rest wait for the next.
pub const RUNS_OF_A_PASS: u32 = 50;

/// How [`MasterCore::handle_triggers`] failed.
#[derive(Debug)]
pub(crate) enum TriggersFailed {
    /// Rolled back: the messages, to handle one by one.
    Again(Vec<worker_message::Message>),
    /// The commit's answer lost: it may have stored; the stream ends.
    Unknown(CoreError),
}

impl MasterCore {
    /// How long a trigger instance this master doesn't know holds the `@trigger(wait_for=...)`
    /// DAGs at most (B279): the cancel grace and a lease, by when an honest worker killed it.
    /// Its grace the larger of a task's and a trigger's: whoever gave it may have sent either.
    pub(crate) fn unknown_hold(&self) -> jiff::SignedDuration {
        let grace = self
            .settings
            .dispatch
            .cancel_grace
            .max(self.settings.dispatch.trigger_cancel_grace);
        jiff::SignedDuration::try_from(grace.saturating_add(self.settings.dispatch.lease_timeout))
            .unwrap_or(jiff::SignedDuration::MAX)
    }

    /// How long a held run of `dag_id` must go unvouched for before the release rule may let it
    /// go (decision note 52): a trigger's own cancel grace and a lease, by when its worker has
    /// killed it (decision 522); for an instance of no DAG known, [`Self::unknown_hold`].
    fn hold_of(&self, dag_id: Option<&DagId>) -> jiff::SignedDuration {
        if dag_id.is_none() {
            return self.unknown_hold();
        }
        let grace = self.settings.dispatch.trigger_cancel_grace;
        // The simulator's mutation only (decision 446): never in a master.
        let lease = if self.dispatcher.no_trigger_lease() {
            Duration::ZERO
        } else {
            self.settings.dispatch.lease_timeout
        };
        jiff::SignedDuration::try_from(grace.saturating_add(lease))
            .unwrap_or(jiff::SignedDuration::MAX)
    }

    /// How long a run of `dag_id` may go on once its worker handled its cancel (decision note
    /// 53): the trigger's cancel grace, by when the worker has killed it; for an instance of no
    /// DAG known, the larger of a task's and a trigger's (whoever gave it may have sent either).
    fn grace_of(&self, dag_id: Option<&DagId>) -> jiff::SignedDuration {
        let grace = if dag_id.is_none() {
            self.settings
                .dispatch
                .cancel_grace
                .max(self.settings.dispatch.trigger_cancel_grace)
        } else {
            self.settings.dispatch.trigger_cancel_grace
        };
        jiff::SignedDuration::try_from(grace).unwrap_or(jiff::SignedDuration::MAX)
    }

    /// Ends a run of a DAG's trigger in the database ([`schedr_db::Database::trigger_ended`]),
    /// its runs kept as `trigger_runs_kept` says. Gives whether it was the current one.
    async fn trigger_run_ended(
        &self,
        dag_id: Option<&DagId>,
        instance: &TriggerInstanceId,
        end: TriggerEnd<'_>,
        not_before: Option<Timestamp>,
        now: Timestamp,
    ) -> Result<bool, schedr_db::DbError> {
        let kept = self.settings.trigger_runs_kept;
        self.db
            .trigger_ended(dag_id, instance, end, not_before, (now, kept))
            .await
    }

    /// Stops the triggers that should not run where they are, and starts those that should run
    /// and don't.
    pub(crate) async fn trigger_pass(
        &mut self,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), CoreError> {
        // Nothing for the pass: no trigger it looks after is switched on or running (decision
        // 485).
        if self.db.skipped(schedr_db::probe::Check::Triggers).await? {
            // The facts of runs gone pruned (agy's review of decision note 53).
            if self.arrivals.has_trigger_facts() {
                self.release_due(now).await?;
            }
            self.dispatcher.set_trigger_release_at(None);
            return Ok(());
        }
        // The looks taken before anything is read: one cleared during the pass (a named event
        // posted after its scan) stays cleared (Grok's reviews of M5.1f2).
        let looks = self.db.claim_looks().await?;
        // The one place a run is let go on time (decision note 52), memory rebuilt with it,
        // before anything is stopped or started.
        let mut reads = PassReads::default();
        let holds = self.release_due_in(now, &mut reads).await?;
        let records = self.pass_triggers(&mut reads).await?;
        let active = self.db.active_dags().await?;
        let queued: BTreeMap<DagId, i64> = self.db.queued_event_runs().await?.into_iter().collect();
        let queued_of = |dag: &DagId| queued.get(dag).copied().unwrap_or(0);
        // Each held run's process: one not its worker's current process (an older one, or its
        // worker gone) is nobody's to tell; it is left to the release rule (agy's tenth review
        // of M5.3j: stopped for the new process's code, its cancel went to the new one).
        let processes: BTreeMap<TriggerInstanceId, Option<String>> = holds
            .into_iter()
            .map(|h| (h.instance_id, h.incarnation))
            .collect();
        for record in records.iter().filter(|r| r.instance_id.is_some()) {
            let dag = active.iter().find(|a| a.dag.id.as_str() == record.dag_id);
            let current = record.instance_id.as_ref().is_some_and(|instance| {
                // Live, so the stop reaches it (agy's thirteenth review: one sent to a worker
                // away was dropped, its hold counted from then); away, it waits.
                let now_there = record
                    .worker_id
                    .as_ref()
                    .and_then(|worker| self.connections.get(worker))
                    .filter(|known| known.live)
                    .map(|known| known.incarnation.as_str());
                let given = processes.get(instance).and_then(Option::as_deref);
                now_there.is_some() && given == now_there
            });
            let keep = if current {
                self.keep_trigger(record, dag, queued_of(&record.dag_id), now)
            } else {
                Keep::Yes
            };
            if keep != Keep::Yes {
                let mut sent = Vec::new();
                if let Err(error) = self.stop_trigger(record, keep, now, &mut sent).await {
                    self.sync_triggers().await;
                    return Err(error);
                }
                outgoing.extend(sent);
            }
        }
        // What it stopped is stopping before it decides what starts.
        self.pass_synced(&mut reads).await?;
        let records = self.pass_triggers(&mut reads).await?;
        for dag in active.iter().filter(|a| wanted(a, now)) {
            let record = records.iter().find(|r| r.dag_id == dag.dag.id.as_str());
            if self
                .may_start(dag, record, queued_of(&dag.dag.id), now)
                .await?
            {
                // A failure, or a commit whose answer was lost, sends nothing: memory is rebuilt
                // from what the database holds, and the heartbeat settles a run stored and never
                // sent (agy's sixth review of M5.3j, the user's A).
                let mut sent = Vec::new();
                if let Err(error) = self.start_trigger(dag, record, now, &mut sent).await {
                    self.sync_triggers().await;
                    return Err(error);
                }
                outgoing.extend(sent);
            }
        }
        // Again at its end: what it stopped timed from now, memory rebuilt, and the next moment
        // published.
        self.release_due_in(now, &mut reads).await?;
        let records = self.pass_triggers(&mut reads).await?;
        self.count_triggers(&active, &records, now);
        for dag in active
            .iter()
            .filter(|a| matches!(a.dag.trigger, Trigger::RunOf { .. }))
        {
            self.run_of_pass(dag, queued_of(&dag.dag.id), now).await?;
        }
        for dag in active
            .iter()
            .filter(|a| matches!(a.dag.trigger, Trigger::EventNamed { .. }))
        {
            self.event_named_pass(dag, queued_of(&dag.dag.id), now)
                .await?;
        }
        for dag in active
            .iter()
            .filter(|a| matches!(a.dag.trigger, Trigger::Parcels { .. }))
        {
            Box::pin(self.parcels_pass(dag, queued_of(&dag.dag.id), now)).await?;
        }
        let records = self.pass_triggers(&mut reads).await?;
        Box::pin(self.store_next_looks(&active, &records, &looks, now)).await
    }

    /// Every trigger, as a pass reads it: the read before, unless a write ended since
    /// ([`PassReads`]).
    async fn pass_triggers(
        &self,
        reads: &mut PassReads,
    ) -> Result<std::sync::Arc<Vec<TriggerRecord>>, CoreError> {
        let writes = self.db.writes_ended();
        if let Some((at, records)) = &reads.records
            && *at == writes
        {
            return Ok(std::sync::Arc::clone(records));
        }
        let records = std::sync::Arc::new(self.db.triggers().await?);
        reads.records = Some((writes, std::sync::Arc::clone(&records)));
        Ok(records)
    }

    /// [`Self::synced`], as a pass reads it: memory already rebuilt from the read before, unless
    /// a write ended since ([`PassReads`]).
    async fn pass_synced(&mut self, reads: &mut PassReads) -> Result<Vec<TriggerHold>, CoreError> {
        let writes = self.db.writes_ended();
        if let Some((at, holds)) = &reads.holds
            && *at == writes
        {
            return Ok(holds.clone());
        }
        let holds = self.synced().await?;
        reads.holds = Some((writes, holds.clone()));
        Ok(holds)
    }

    /// Stores, for each trigger the pass looks after, when it must look again (decision 486),
    /// where that changed: the tick's probe wakes the loop then. What happens in between (an
    /// event, a run ending, a worker gone) is a write, which wakes it anyway.
    /// `stored` is what was stored when the pass began: a look changed since isn't overwritten.
    async fn store_next_looks(
        &self,
        active: &[ActiveDag],
        records: &[TriggerRecord],
        stored: &std::collections::HashMap<DagId, Option<Timestamp>>,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        for dag in active.iter().filter(|a| !a.paused) {
            if !matches!(
                dag.dag.trigger,
                Trigger::Event { .. } | Trigger::RunOf { .. } | Trigger::EventNamed { .. }
            ) {
                continue;
            }
            let record = records.iter().find(|r| r.dag_id == dag.dag.id.as_str());
            let next = next_look(dag, record, now);
            match stored.get(&dag.dag.id) {
                Some(Some(was)) if *was != next => {
                    self.db.set_next_fire_if(&dag.dag.id, *was, next).await?;
                }
                // Not known when taken (cleared between the claim and the read) or its row
                // came with this pass (a new version): left for the next pass, which the
                // tick's probe wakes for it, to claim.
                _ => {}
            }
        }
        Ok(())
    }

    /// How many runs a pass may start for a DAG with `queued` event runs waiting: at most
    /// its `run_of_runs` ([`RUNS_OF_A_PASS`] by default), and what `[triggers] max_queued_events` leaves room for.
    fn pass_room(&self, queued: i64) -> u32 {
        let most = self.settings.max_queued_events;
        let per_pass = self.settings.rounds.run_of_runs;
        if most == 0 {
            per_pass
        } else {
            let left = i64::from(most).saturating_sub(queued);
            u32::try_from(left.clamp(0, i64::from(per_pass))).unwrap_or(0)
        }
    }

    /// A DAG started by `EventNamed` (decision 354): a run per event of that name posted while
    /// it is live, keyed by the event's key (a key seen before starts none: the DAG's events
    /// table keeps one per key), with the event's data, planned for when it happened. As for
    /// `RunOf`, what is posted while it is paused or gone is never caught up; held, it waits.
    async fn event_named_pass(
        &self,
        dag: &ActiveDag,
        queued: i64,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let Trigger::EventNamed { event: named } = &dag.dag.trigger else {
            return Ok(());
        };
        let id = &dag.dag.id;
        if dag.paused || dag.held.is_some() {
            return Ok(());
        }
        let Some(live) = self.db.live_since(id).await? else {
            return Ok(());
        };
        let room = self.pass_room(queued);
        if room == 0 {
            return Ok(());
        }
        // The cursor (the newest event acted on, by when posted) is of this name only. Read
        // again from a little before it, by the keys the DAG has (Codex's review): a post's
        // time is taken before its commit, so one can be stored behind it.
        let source = serde_json::to_string(named).unwrap_or_default();
        let seen = self.db.event_seen_at(id, &source).await?;
        let lookback = SignedDuration::try_from(self.settings.dispatch.event_lookback)
            .unwrap_or(SignedDuration::MAX);
        let since = seen
            .and_then(|at| at.checked_sub(lookback).ok())
            .map_or(live, |from| from.max(live));
        let wanted = schedr_db::named_events::Wanted {
            of: &named.of,
            messages: &named.messages,
        };
        // One copy per name and key, a verified one first, chosen by the read (decision note 65).
        let found = self
            .db
            .named_events_unseen(&wanted, id, since, room)
            .await?;
        if found.is_empty() {
            return Ok(());
        }
        let last_planned_for = self.db.trigger(id).await?.and_then(|r| r.last_planned_for);
        // Every one found is new (its name and key not in the DAG's events, one copy each): their
        // runs stored together, in one transaction (B319: one each held a DAG to about 35 runs a
        // second, a burst of messages waiting seconds to start), each run's window from the one
        // before as one by one.
        let mut keys = BTreeSet::new();
        let events: Vec<(RunEvent, bool)> = found
            .iter()
            .map(|posted| {
                let event = RunEvent {
                    key: posted.key.clone(),
                    // Outside JSON, never schedr's tags: a dict shaped like one is escaped
                    // (Codex's review), as the waiting node's value is.
                    data: schedr_model::params::escape_tags(&posted.data),
                    at: Some(posted.at),
                    name: Some(posted.name.clone()),
                    message: posted.origin.message(),
                };
                let new = keys.insert((posted.name.as_str(), posted.key.as_str()));
                (event, new)
            })
            .collect();
        self.scheduler
            .event_runs(dag, &events, last_planned_for, now)
            .await?;
        // To the newest acted on, the first of those posted together; never back.
        let seen = seen.filter(|at| *at >= live);
        let mut last: Option<&schedr_db::named_events::NamedEvent> = None;
        for posted in &found {
            let newest = last.map(|last| last.posted_at).or(seen);
            if newest.is_none_or(|at| posted.posted_at > at) {
                last = Some(posted);
            }
        }
        if let Some(last) = last {
            let event = EventId::new(last.id.as_str());
            self.db
                .set_event_seen(id, &source, (last.posted_at, &event))
                .await?;
        }
        Ok(())
    }

    /// A DAG started by its depot's Parcels (decision 549, `parcels/depots/uses`): a run per
    /// Parcel its reader takes, taken as the run is created: the copy held for the run's ID
    /// before the run is stored, both under the core's lock, so the round's settling never
    /// comes between; a copy held for a run never stored (the store failed) goes back unread
    /// with the next settling. Paused or held, it starts none: the copies wait.
    async fn parcels_pass(
        &self,
        dag: &ActiveDag,
        queued: i64,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        use schedr_db::parcels::holds::{Source, Take};
        let Trigger::Parcels { depot } = &dag.dag.trigger else {
            return Ok(());
        };
        let id = &dag.dag.id;
        if dag.paused || dag.held.is_some() {
            return Ok(());
        }
        let room = self.pass_room(queued);
        if room == 0 {
            return Ok(());
        }
        let Some(reader) = dag
            .dag
            .depots
            .iter()
            .find(|d| &d.name == depot)
            .map(|d| &d.reader)
        else {
            return Ok(());
        };
        // No run exists yet to read a reference for: a trigger's key is a literal.
        let literal = |value: Option<&schedr_model::value::Value>| match value {
            Some(schedr_model::value::Value::Literal(serde_json::Value::String(text))) => {
                Some(text.clone())
            }
            _ => None,
        };
        let key = literal(reader.key.as_ref());
        // A Parcel ID as stored, canonical (the parse refused one that isn't; agy's second
        // review of M5.5d2: upper case matched nothing on SQLite).
        let in_reply_to = match literal(reader.in_reply_to.as_ref())
            .map(|id| crate::dispatch::parcels::parcel_ref(&id))
            .transpose()
        {
            Ok(id) => id,
            Err(why) => {
                tracing::warn!(dag = %id, "its Parcels trigger's in_reply_to: {why}");
                return Ok(());
            }
        };
        let take = Take {
            dag_id: id,
            source: Source::Depot(depot.as_str()),
            senders: &reader.senders,
            key: key.as_deref(),
            in_reply_to: in_reply_to.as_deref(),
            most: room,
            settled_by: reader.settled_by.as_ref().map(TaskId::as_str),
            after: None,
        };
        // Read together, stored together (as `EventNamed`'s runs, B319): the runs and each
        // copy held for its run in one transaction, so a copy is never held for a run that
        // isn't stored.
        let found = self.db.unread_parcels(&take).await?;
        if found.is_empty() {
            return Ok(());
        }
        let ids: Vec<RunId> = found
            .iter()
            .map(|_| RunId::new(uuid::Uuid::now_v7().to_string()))
            .collect();
        let events: Vec<(RunEvent, bool)> = found
            .iter()
            .map(|parcel| {
                // A take of its own each time: a Parcel back unread after a run failed starts
                // its next run under the key `<Parcel>#<returns>` (agy's review of M5.5d2).
                let mut key = format!("{}/{}/{}", parcel.federation, parcel.sender, parcel.id);
                if parcel.returns > 0 {
                    key = format!("{key}#{}", parcel.returns);
                }
                let event = RunEvent {
                    key,
                    data: crate::dispatch::parcels::parcel_value(parcel),
                    at: Some(parcel.received_at),
                    name: Some(depot.as_str().to_owned()),
                    message: None,
                };
                (event, true)
            })
            .collect();
        let holds: Vec<(&schedr_db::parcels::holds::TakenParcel, &RunId)> =
            found.iter().zip(ids.iter()).collect();
        let last_planned_for = self.db.trigger(id).await?.and_then(|r| r.last_planned_for);
        let settled_by = reader.settled_by.as_ref().map(TaskId::as_str);
        Box::pin(self.db.atomically(async {
            self.scheduler
                .event_runs_as(dag, &events, Some(&ids), last_planned_for, now)
                .await?;
            self.db.hold_parcels(id, settled_by, &holds).await?;
            Ok::<_, CoreError>(())
        }))
        .await
    }

    /// A DAG started by `RunOf` (decision 353): a run per run of the other DAG (or its task)
    /// that succeeded while it is live, as an event keyed by that run's ID, so each starts
    /// one; planned for that run's `planned_for` plus `lag`, or for now. Only what ended since
    /// it is live (`dag_triggers.live_since`, kept with each pause, unpause and removal) counts: what
    /// ends while it is paused or gone is never caught up; held (its file failing to import),
    /// it waits and goes on after. At most what `[triggers] max_queued_events` leaves room for.
    async fn run_of_pass(
        &self,
        dag: &ActiveDag,
        queued: i64,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let Trigger::RunOf { run_of } = &dag.dag.trigger else {
            return Ok(());
        };
        let id = &dag.dag.id;
        if dag.paused || dag.held.is_some() {
            return Ok(());
        }
        let Some(live) = self.db.live_since(id).await? else {
            return Ok(());
        };
        let room = self.pass_room(queued);
        if room == 0 {
            return Ok(());
        }
        // The cursor is of this source only: a trigger changed starts from when it was live again.
        let source = serde_json::to_string(run_of).unwrap_or_default();
        let seen = self.db.run_of_seen(id, &source).await?;
        // From what it has seen, never from before it was live (decision 353, none caught up).
        let from = match &seen {
            Some(seen) if seen.at >= live => RunOfFrom::After(seen),
            _ => RunOfFrom::Since(live),
        };
        let task = run_of.task.as_ref();
        let found = self
            .db
            .succeeded_since((&run_of.dag, task), id.as_str(), from, room)
            .await?;
        let Some((last_run, _, last_ended)) = found.last() else {
            return Ok(());
        };
        let last = RunOfSeen {
            at: *last_ended,
            run: last_run.clone(),
        };
        let last_planned_for = self.db.trigger(id).await?.and_then(|r| r.last_planned_for);
        // Their runs stored together, as `EventNamed`'s (B319): a run already started for is a
        // repeat, which starts none and leaves the window as it was (Codex's review of M4.11e).
        let keys: Vec<&str> = found.iter().map(|(other, _, _)| other.as_str()).collect();
        let seen_keys = self.db.seen_event_keys(id, &keys).await?;
        let mut new_keys = BTreeSet::new();
        let events: Vec<(RunEvent, bool)> = found
            .iter()
            .map(|(other, planned_for, _)| {
                let at = run_of.lag_ms.and_then(|lag| {
                    planned_for
                        .checked_add(SignedDuration::from_millis(lag))
                        .ok()
                });
                let event = RunEvent {
                    key: other.to_string(),
                    data: json!({
                        "run_id": other,
                        "dag_id": run_of.dag.as_str(),
                        "planned_for": planned_for.to_string(),
                    }),
                    at,
                    ..Default::default()
                };
                let new = !seen_keys.contains(other.as_str()) && new_keys.insert(other.as_str());
                (event, new)
            })
            .collect();
        self.scheduler
            .event_runs(dag, &events, last_planned_for, now)
            .await?;
        self.db.set_run_of_seen(id, &source, &last).await?;
        Ok(())
    }

    /// Whether a trigger that isn't running starts now.
    async fn may_start(
        &self,
        dag: &ActiveDag,
        record: Option<&TriggerRecord>,
        queued: i64,
        now: Timestamp,
    ) -> Result<bool, CoreError> {
        if self.too_many_queued(queued) {
            return Ok(false);
        }
        // A call being stopped still runs, with the run it was given: the next waits until it
        // is let go, so a run is never called twice (Grok's review). One whose DAG isn't known (an
        // instance a worker reported that the database didn't know) may be any DAG's: every such
        // trigger waits for it (Codex's review), until the release rule lets it go, by when an
        // honest worker has killed it (B279, decision note 52).
        let id = &dag.dag.id;
        if waits_for(&dag.dag).is_some()
            && self
                .stopping_triggers
                .values()
                .any(|(_, d)| d.as_ref().is_none_or(|d| d == id))
        {
            return Ok(false);
        }
        if let Some(record) = record {
            if record.instance_id.is_some() || record.not_before.is_some_and(|at| now < at) {
                return Ok(false);
            }
            match record.stopped_why.as_deref() {
                Some(STOPPED_BACK_PRESSURE) if queued > 0 => return Ok(false),
                Some(STOPPED_RETURNED)
                    if !self.moved_on(dag, record.stopped_on.as_deref().unwrap_or_default()) =>
                {
                    return Ok(false);
                }
                _ => {}
            }
        }
        let Trigger::Event { task, .. } = &dag.dag.trigger else {
            return Ok(false);
        };
        Ok(!self.dispatcher.is_switched_off(&dag.dag, &task.id).await?)
    }

    /// Whether a DAG has more queued event runs than its trigger may run with.
    const fn too_many_queued(&self, queued: i64) -> bool {
        let most = self.settings.max_queued_events;
        most > 0 && queued >= most as i64
    }

    /// Whether a DAG has moved on from what a trigger stopped on (`<version> <code>`).
    fn moved_on(&self, dag: &ActiveDag, stopped_on: &str) -> bool {
        let (version, code) = stopped_on.split_once(' ').unwrap_or((stopped_on, ""));
        version != dag.version_id || self.dispatcher.code_is_gone(&dag.dag, code)
    }

    /// Whether a running trigger goes on: its worker there, on the DAG's current version and
    /// code, and its DAG wanting it.
    fn keep_trigger(
        &self,
        record: &TriggerRecord,
        dag: Option<&ActiveDag>,
        queued: i64,
        now: Timestamp,
    ) -> Keep {
        // A run no worker has: as one whose worker is gone.
        let Some(worker_id) = record.worker_id.as_ref() else {
            return Keep::Yes;
        };
        // Its worker gone: nobody to tell; the run is left to the release rule, which lets it go
        // once its process can't run it any more (decision note 52).
        if !self.connections.contains_key(worker_id) {
            return Keep::Yes;
        }
        let Some(dag) = dag.filter(|dag| wanted(dag, now)) else {
            return Keep::Stop;
        };
        if record.dag_version_id.as_deref() != Some(dag.version_id.as_str()) {
            return Keep::Stop;
        }
        if self.too_many_queued(queued) {
            return Keep::BackPressure;
        }
        if idle_too_long(record, dag, now) {
            return Keep::Idle;
        }
        let Some(worker) = self.dispatcher.worker(worker_id.as_str()) else {
            return Keep::Yes;
        };
        if worker.state != crate::workers::WorkerState::Active || worker.drained {
            return Keep::Stop;
        }
        // New code under the same definition, or a root the worker no longer offers.
        match worker.roots.get(&dag.dag.location.root) {
            Some(there) if record.code_hash.as_ref() == Some(there) => Keep::Yes,
            _ => Keep::Stop,
        }
    }

    /// Ends a running trigger of its worker's current process, and tells that worker: the run
    /// stopping (ended, not released) until the worker says it stopped or the release rule lets
    /// it go (decision note 52).
    pub(super) async fn stop_trigger(
        &mut self,
        record: &TriggerRecord,
        keep: Keep,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), CoreError> {
        let (Some(instance), Some(worker)) = (&record.instance_id, &record.worker_id) else {
            return Ok(());
        };
        // Its writes one transaction (agy's fifth review), opened only to write (its sixth: an
        // empty one each pass for every idle trigger); memory follows at the pass's rebuild.
        let db = self.db.clone();
        Box::pin(db.atomically(async {
            self.trigger_run_ended(Some(&record.dag_id), instance, TriggerEnd::Done, None, now)
                .await?;
            match keep {
                Keep::BackPressure => {
                    self.db
                        .set_trigger_stopped(&record.dag_id, Some((STOPPED_BACK_PRESSURE, "")))
                        .await?;
                }
                Keep::Idle => self.db.trigger_idle_restart(&record.dag_id, now).await?,
                Keep::Yes | Keep::Stop => {}
            }
            Ok::<_, CoreError>(())
        }))
        .await?;
        match keep {
            Keep::BackPressure => self.metrics.trigger_back_pressure_stop(),
            Keep::Idle => self.metrics.trigger_idle_restart(),
            Keep::Yes | Keep::Stop => {}
        }
        outgoing.push(cancel_trigger(worker, instance));
        tracing::info!(
            dag = %record.dag_id,
            %instance,
            %worker,
            ?keep,
            "a trigger stopped"
        );
        Ok(())
    }

    /// Sets the triggers' gauge: each DAG with a trigger that wants to run, by how it goes.
    fn count_triggers(&self, active: &[ActiveDag], records: &[TriggerRecord], now: Timestamp) {
        let mut counts = TriggerCounts::default();
        for dag in active.iter().filter(|a| wanted(a, now)) {
            let record = records.iter().find(|r| r.dag_id == dag.dag.id.as_str());
            let failures = record.map_or(0, |r| r.failures);
            let failing =
                self.settings.failing_after > 0 && failures >= self.settings.failing_after;
            if failing {
                counts.failing += 1;
            } else if record.is_some_and(|r| r.instance_id.is_some()) {
                counts.running += 1;
            } else if record.is_some_and(|r| r.stopped_why.is_some()) {
                counts.stopped += 1;
            } else {
                counts.waiting += 1;
            }
        }
        self.metrics.set_triggers(counts);
    }

    /// Gives a DAG's trigger to a worker with a free watcher slot; with none, the next pass asks
    /// again.
    async fn start_trigger(
        &mut self,
        dag: &ActiveDag,
        record: Option<&TriggerRecord>,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), CoreError> {
        let instance = TriggerInstanceId::new(uuid::Uuid::now_v7().to_string());
        let mut start = record.map_or((None, 0), |r| (r.bookmark.clone(), r.failures));
        let mut handed = None;
        let mut given = None;
        if let Some((wait, _)) = waits_for(&dag.dag) {
            // Called for one run at a time: with none ended to hand, it doesn't start.
            let Some((run, result, fresh)) = self.run_to_hand(dag, wait).await? else {
                return Ok(());
            };
            if fresh {
                // Its failures were another run's: handing this one starts them again.
                start.1 = 0;
            }
            let mut with_run = dag.clone();
            if let Trigger::Event { task, .. } =
                &mut std::sync::Arc::make_mut(&mut with_run.dag).trigger
                && let TaskKind::Sensor { arguments, .. } = &mut task.kind
            {
                arguments.insert(wait.param.clone(), Value::Literal(result));
            }
            handed = Some(run);
            given = Some(with_run);
        }
        let placed = given.as_ref().unwrap_or(dag);
        let Some((message, code)) = self.dispatcher.place_trigger(placed, &instance, start, now)
        else {
            return Ok(());
        };
        // The whole message, within what a worker takes (Grok's and Codex's reviews): the run
        // rides in it. Over, it is a failed call without one, which `run_retries` and a skip
        // pass.
        if let Some(run) = &handed
            && let Some(why) =
                crate::dispatch::too_big_to_send(&message.message, self.settings.max_message_size)
        {
            // Not given: the slot reserved for it goes at the rebuild (nothing holds it).
            let db = self.db.clone();
            Box::pin(db.atomically(async {
                self.db.hand_trigger_item(&dag.dag.id, run).await?;
                self.refuse_call(dag, &why, now).await
            }))
            .await?;
            return Ok(());
        }
        // Given from now (decision note 52); a fact kept for a run never stored is forgotten at
        // the next pass.
        self.trigger_facts.assigned(&instance, (self.steady)(now));
        // Failed, the slot reserved for it goes at the rebuild, which follows any outcome; the
        // loop isn't woken here (agy's sixth review: a failing database spun it every 50 ms).
        let db = self.db.clone();
        let stored = Box::pin(db.atomically(async {
            if let Some(run) = &handed {
                self.db.hand_trigger_item(&dag.dag.id, run).await?;
            }
            // The process it is given to: only its word settles the run (agy's tenth review).
            let process = self
                .connections
                .get(&message.worker_id)
                .map(|known| known.incarnation.as_str());
            self.db
                .trigger_assigned_to(
                    &dag.dag.id,
                    &instance,
                    (&message.worker_id, process),
                    (&dag.version_id, &code),
                    now,
                )
                .await?;
            // What it was handed, for a late word about it (agy's review of decision note 53).
            if let Some(run) = &handed {
                self.db.trigger_item_handed_to(&instance, &run.item).await?;
            }
            Ok::<_, CoreError>(())
        }))
        .await;
        // Not sent: whatever was stored, nobody got it (its commit's answer lost); the release
        // rule lets it go at once (agy's thirteenth review).
        if stored.is_err() {
            self.trigger_facts.never_sent(&instance);
        }
        stored?;
        self.dispatcher.note(crate::timeline::of_dag(
            &dag.dag.id,
            Level::Info,
            format!("the trigger given to {}", message.worker_id),
            now,
        ));
        outgoing.push(message);
        Ok(())
    }

    /// The run an `@trigger(wait_for=...)` is called for next, as its function gets it (another
    /// DAG's output masked, as the API shows it): the one it was given and hasn't passed, while
    /// it is still of the time it is live; else the next that ended since. A run gone (deleted)
    /// is passed. For an `EventNamed` (decision 354), the same with the events of its name
    /// posted while it is live.
    async fn run_to_hand(
        &self,
        dag: &ActiveDag,
        wait: &SensorWaitFor,
    ) -> Result<Option<(HandedItem, serde_json::Value, bool)>, CoreError> {
        let id = &dag.dag.id;
        let Some(live) = self.db.live_since(id).await? else {
            return Ok(None);
        };
        let source = source_of(wait);
        let run_of = match wait.source() {
            Some(WaitSource::RunOf(run_of)) => run_of,
            Some(WaitSource::Event(event)) => {
                return self.event_to_hand(id, event, &source, live).await;
            }
            None => return Ok(None),
        };
        let task = run_of.task.as_ref();
        if let Some(handed) = self.db.trigger_item_handed(id).await? {
            let why = match &handed.item {
                Handed::Run(run) if handed.at >= live => {
                    if let Some(result) = self.masked_result(run, task).await? {
                        return Ok(Some((handed, result, false)));
                    }
                    Some("it is gone")
                }
                // From before it was live: dropped with the rest of them.
                Handed::Run(_) => None,
                Handed::Event(_) | Handed::Parcel(_) => Some("its trigger waits for runs now"),
            };
            if let Some(why) = why {
                self.pass_unhandled(id, &source, &handed.item, why).await?;
            }
        }
        for _ in 0..GONE_RUNS_OF_A_LOOK {
            let seen = self.db.run_of_seen(id, &source.source).await?;
            let from = match &seen {
                Some(seen) if seen.at >= live => RunOfFrom::After(seen),
                _ => RunOfFrom::Since(live),
            };
            let found = self.db.ended_since((&run_of.dag, task), from, 1).await?;
            let Some((run, _, ended)) = found.into_iter().next() else {
                return Ok(None);
            };
            if let Some(result) = self.masked_result(&run, task).await? {
                let next = HandedItem {
                    at: ended,
                    item: Handed::Run(run),
                };
                return Ok(Some((next, result, true)));
            }
            tracing::warn!(dag = %id, %run, "a run to hand is gone; passed");
            let next = RunOfSeen { at: ended, run };
            self.db.set_run_of_seen(id, &source.source, &next).await?;
        }
        Ok(None)
    }

    /// The event an `@trigger(wait_for=EventNamed(...))` is called for next (decision 354): the
    /// one it was given and hasn't passed, while of the time it is live; else the next of its
    /// name posted since, by when posted. The cursor holds an event's posting time and ID.
    async fn event_to_hand(
        &self,
        id: &DagId,
        event: &EventNamed,
        source: &TriggerSource,
        live: Timestamp,
    ) -> Result<Option<(HandedItem, serde_json::Value, bool)>, CoreError> {
        if let Some(handed) = self.db.trigger_item_handed(id).await? {
            let why = match &handed.item {
                Handed::Event(event) if handed.at >= live => {
                    if let Some(found) = self.db.named_events_by_id(event).await? {
                        return Ok(Some((handed, crate::dispatch::event_value(&found), false)));
                    }
                    Some("it is gone")
                }
                // From before it was live: dropped with the rest of them.
                Handed::Event(_) => None,
                Handed::Run(_) | Handed::Parcel(_) => Some("its trigger waits for events now"),
            };
            if let Some(why) = why {
                self.pass_unhandled(id, source, &handed.item, why).await?;
            }
        }
        // From a little before the last one passed, by what was passed (Codex's review of part
        // 1): a post's time is taken before its commit, so one can be stored behind it.
        let seen = self.db.event_seen_at(id, &source.source).await?;
        let lookback = SignedDuration::try_from(self.settings.dispatch.event_lookback)
            .unwrap_or(SignedDuration::MAX);
        // Never below what was forgotten (a lookback raised meanwhile; Grok's review).
        let floor = self.db.passed_floor(id).await?;
        let since = seen
            .and_then(|at| at.checked_sub(lookback).ok())
            .map_or(live, |from| from.max(live))
            .max(floor.unwrap_or(live));
        let wanted = schedr_db::named_events::Wanted {
            of: &event.of,
            messages: &event.messages,
        };
        let found = self.db.named_event_unpassed(&wanted, id, since).await?;
        if found.is_some() {
            // Once an event, not each round: what is behind the window is never read again.
            self.db.forget_passed_before(id, &event.of, since).await?;
        }
        Ok(found.map(|found| {
            let value = crate::dispatch::event_value(&found);
            let next = HandedItem {
                at: found.posted_at,
                item: Handed::Event(EventId::new(found.id)),
            };
            (next, value, true)
        }))
    }

    /// A run's result as an `@trigger(wait_for=...)` or a sensor gets it: secret fields and
    /// passwords of its output masked (decision 131); `None` if the run is gone.
    async fn masked_result(
        &self,
        run: &RunId,
        task: Option<&TaskId>,
    ) -> Result<Option<serde_json::Value>, CoreError> {
        let mut result = self.db.run_result(run, task).await?;
        if let Some(output) = result.as_mut().and_then(|r| r.get_mut("output")) {
            schedr_config::masked::mask_data(output);
        }
        Ok(result)
    }

    /// Before a trigger operation's transaction (agy's fifth review of M5.3j): what it may
    /// change in memory (the dispatcher's, with its watcher slots, refusals and timeline lines;
    /// the triggers stopping), copied, and its counts held until it is stored. One rule for every
    /// trigger operation that writes: its writes are one transaction, and memory is put back with
    /// them ([`Self::settle_trigger`]).
    fn trigger_before(&self) -> TriggerMemory {
        self.metrics.stage();
        TriggerMemory {
            memory: self.dispatcher.memory(),
        }
    }

    /// After a trigger operation's transaction: stored, its counts counted; rolled back, memory
    /// put back as [`Self::trigger_before`] copied it and nothing counted; a commit whose answer
    /// was lost may have stored, so memory stays and the counts are counted, as for any message
    /// (the stream ends, and the worker's registration reconciles it).
    async fn settle_trigger<T>(
        &mut self,
        handled: Result<T, CoreError>,
        before: TriggerMemory,
    ) -> Result<T, CoreError> {
        match &handled {
            Ok(_) | Err(CoreError::Db(DbError::CommitUnknown)) => self.metrics.count_staged(),
            Err(_) => {
                self.metrics.drop_staged();
                self.dispatcher.restore(before.memory);
            }
        }
        // The triggers' slots and those stopping as the database holds them, whatever the
        // outcome (agy's sixth review of M5.3j, the user's A).
        self.sync_triggers().await;
        handled
    }

    /// One trigger message on its own (a turn's batch rolled back, or a message alone), as
    /// [`Self::handle_triggers`] handles several: one transaction, memory put back with it.
    pub(super) async fn trigger_message_alone(
        &mut self,
        worker_id: &WorkerId,
        message: worker_message::Message,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        let before = self.trigger_before();
        let db = self.db.clone();
        let handled = Box::pin(db.atomically(self.trigger_message(worker_id, message, now))).await;
        self.settle_trigger(handled, before).await
    }

    /// A worker's trigger messages that came one after another in its turn (M5.2h), in one
    /// transaction: each handled as [`Self::handle`] handles it alone, in their order, one lease
    /// check and one commit for all; what one reads sees what the ones before it wrote (a
    /// trigger's bookmark, its queued runs, a trigger stopped). What they change in memory (the
    /// watcher slots, the triggers stopping) is copied first and put back if it fails, trigger
    /// events counted only once it is stored (the user, 2026-11-20: the snapshot widened).
    ///
    /// # Errors
    ///
    /// [`TriggersFailed::Again`]: rolled back (any message's error, the lease, the commit
    /// refused), memory put back and nothing of them counted: the caller handles them one by one,
    /// which decides each one's fate as before. [`TriggersFailed::Unknown`]: the commit's answer
    /// was lost, so it may have stored: memory stays as they changed it and what they counted is
    /// counted, as one message alone failing so did, and the stream ends; the worker registers
    /// again (its triggers counted afresh) and sends what wasn't acknowledged, which finds what
    /// stored (an event is stored once, by its bookmark; a stop already handled is no more
    /// stopping). Put back and handled again, a stored stop would count its strike twice and
    /// keep its slot (Codex's review of M5.2h).
    pub(crate) async fn handle_triggers(
        &mut self,
        worker_id: &WorkerId,
        messages: Vec<worker_message::Message>,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, TriggersFailed> {
        self.heard_from(worker_id, now);
        let db = self.db.clone();
        let before = self.trigger_before();
        let again = messages.clone();
        let handled = Box::pin(db.atomically(async {
            let mut out = Vec::new();
            // A stretch of events: each trigger's stored together (M5.2h3), in the order its
            // first came; any other message stores what came before it first.
            // By DAG and instance both: `trigger_events` reads one DAG for them all (Codex's
            // review of M5.2h3: a worker naming two for one instance).
            let mut events: Vec<((String, TriggerInstanceId), Vec<pb::TriggerEvent>)> = Vec::new();
            for message in messages {
                if let worker_message::Message::TriggerEvent(event) = message {
                    let of_one = (
                        event.dag_id.clone(),
                        TriggerInstanceId::new(event.instance_id.as_str()),
                    );
                    match events.iter_mut().find(|(one, _)| *one == of_one) {
                        Some((_, of)) => of.push(event),
                        None => events.push((of_one, vec![event])),
                    }
                    continue;
                }
                for (_, of) in std::mem::take(&mut events) {
                    out.extend(Box::pin(self.trigger_events(worker_id, of, now)).await?);
                }
                out.extend(self.trigger_message(worker_id, message, now).await?);
            }
            for (_, of) in events {
                out.extend(Box::pin(self.trigger_events(worker_id, of, now)).await?);
            }
            Ok::<_, CoreError>(out)
        }))
        .await;
        match self.settle_trigger(handled, before).await {
            Ok(out) => Ok(out),
            Err(error @ CoreError::Db(DbError::CommitUnknown)) => {
                Err(TriggersFailed::Unknown(error))
            }
            Err(error) => {
                tracing::warn!(
                    %worker_id,
                    %error,
                    messages = again.len(),
                    "a turn's trigger messages failed together: handled one by one"
                );
                Err(TriggersFailed::Again(again))
            }
        }
    }

    /// What a worker says of a trigger.
    pub(super) async fn trigger_message(
        &mut self,
        worker_id: &WorkerId,
        message: worker_message::Message,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        // What it changes may be in memory only (a trigger stopping, a call done): the trigger
        // loop looks (Grok's review of M5.1f2).
        self.dispatcher.trigger_wake().notify_one();
        match message {
            worker_message::Message::TriggerEvent(event) => {
                Box::pin(self.trigger_event(worker_id, event, now)).await
            }
            worker_message::Message::TriggerPoked(poked) => {
                self.trigger_poked(worker_id, poked, now).await
            }
            worker_message::Message::TriggerStopped(stopped) => {
                self.trigger_stopped(worker_id, stopped, now).await
            }
            _ => Ok(Vec::new()),
        }
    }

    /// One trigger instance's events that came together (M5.2h3), handled as
    /// [`Self::trigger_event`] would one after another, in a few statements for them all: the
    /// trigger, its DAG and its queued runs read once, the keys seen read once, the events,
    /// their runs and the bookmark written together. The queue's limit is counted on as runs are
    /// queued: the event reaching it stops the trigger, unacknowledged, those before it stored
    /// and those after acknowledged unstored (the trigger is no longer theirs), as one by one; an
    /// event that can't be one fails the trigger the same way. A batched poke's and a
    /// `wait_for` trigger's go one by one.
    async fn trigger_events(
        &mut self,
        worker_id: &WorkerId,
        mut events: Vec<pb::TriggerEvent>,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        self.dispatcher.trigger_wake().notify_one();
        if events.len() == 1 {
            let event = events.remove(0);
            return Box::pin(self.trigger_event(worker_id, event, now)).await;
        }
        let acks = |events: &[pb::TriggerEvent]| -> Vec<Outgoing> {
            events.iter().map(|e| event_ack(worker_id, e)).collect()
        };
        let held = self.held_trigger(worker_id, &events[0].dag_id, &events[0].instance_id);
        let Some(record) = held.await? else {
            return Ok(acks(&events));
        };
        let instance = TriggerInstanceId::new(events[0].instance_id.as_str());
        // It runs there: its refusers are tried as any other again (agy's sixth review).
        self.dispatcher.trigger_ran(&record.dag_id);
        let dag = self
            .db
            .active_dags_of(&[&record.dag_id])
            .await?
            .into_iter()
            .next();
        let Some(dag) = dag.filter(|d| record.dag_version_id.as_ref() == Some(&d.version_id))
        else {
            return Ok(acks(&events));
        };
        let batched = matches!(
            &dag.dag.trigger,
            Trigger::Event { task, .. }
                if matches!(task.kind, TaskKind::Sensor { batch_ms: Some(_), .. })
        );
        if batched || waits_for(&dag.dag).is_some() {
            let mut out = Vec::new();
            for event in events {
                out.extend(Box::pin(self.trigger_event(worker_id, event, now)).await?);
            }
            return Ok(out);
        }
        let queued = self.db.queued_event_runs_of(&record.dag_id).await?;
        let keys: Vec<&str> = events.iter().map(|e| e.key.as_str()).collect();
        let seen = self.db.seen_event_keys(&record.dag_id, &keys).await?;
        // Up to where they are stored, and why it ends there, if it does.
        let mut found = Vec::new();
        let mut new_keys = BTreeSet::new();
        let mut cut = None;
        for (i, event) in events.iter().enumerate() {
            if self.too_many_queued(queued + i64::try_from(new_keys.len()).unwrap_or(i64::MAX)) {
                cut = Some((i, None));
                break;
            }
            match event_of(event, &dag) {
                Ok(one) => {
                    let new = !seen.contains(&one.key) && new_keys.insert(one.key.clone());
                    found.push((one, new));
                }
                Err(why) => {
                    cut = Some((i, Some(why)));
                    break;
                }
            }
        }
        let mut out = Vec::new();
        if !found.is_empty() {
            let started = self
                .scheduler
                .event_runs(&dag, &found, record.last_planned_for, now)
                .await?;
            for started in &started {
                self.metrics.trigger_event(started.is_some());
            }
            if let Trigger::Event { task, .. } = &dag.dag.trigger {
                self.db.clear_wait_step(&record.dag_id, &task.id).await?;
            }
            out.extend(acks(&events[..found.len()]));
        }
        let Some((at, why)) = cut else {
            return Ok(out);
        };
        match why {
            None => {
                // Not stored and not acknowledged: it comes again from the source.
                self.stop_trigger(&record, Keep::BackPressure, now, &mut out)
                    .await?;
            }
            Some(why) => {
                // A stored event cleared the failures, as one by one.
                let failures = if found.is_empty() { record.failures } else { 0 };
                self.trigger_failed(&record.dag_id, &instance, failures, &why, now)
                    .await?;
                out.push(cancel_trigger(worker_id, &instance));
            }
        }
        // Behind it: the trigger is no longer theirs, acknowledged unstored as an old one's.
        out.extend(acks(&events[at + 1..]));
        Ok(out)
    }

    /// A trigger found something: stored at most once, and acknowledged only then, so what the
    /// master never got is sent again. What isn't the running trigger's on this worker, or is of
    /// an older version than the DAG's, is acknowledged without being stored: the one that takes
    /// over resumes from the bookmark. What can't be an event fails the trigger.
    pub(crate) async fn trigger_event(
        &mut self,
        worker_id: &WorkerId,
        event: pb::TriggerEvent,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        let ack = event_ack(worker_id, &event);
        let held = self.held_trigger(worker_id, &event.dag_id, &event.instance_id);
        let Some(record) = held.await? else {
            return Ok(vec![ack]);
        };
        let instance = TriggerInstanceId::new(event.instance_id.as_str());
        self.dispatcher.trigger_ran(&record.dag_id);
        let dag_id = &record.dag_id;
        let dag = self.db.active_dags_of(&[dag_id]).await?.into_iter().next();
        let Some(dag) = dag.filter(|d| record.dag_version_id.as_ref() == Some(&d.version_id))
        else {
            return Ok(vec![ack]);
        };
        if self.too_many_queued(self.db.queued_event_runs_of(&record.dag_id).await?) {
            // Not stored and not acknowledged: it comes again from the source, from the bookmark.
            let mut told = Vec::new();
            self.stop_trigger(&record, Keep::BackPressure, now, &mut told)
                .await?;
            return Ok(told);
        }
        let found = match event_of(&event, &dag) {
            Ok(found) => found,
            Err(why) => {
                self.trigger_failed(&record.dag_id, &instance, record.failures, &why, now)
                    .await?;
                return Ok(vec![cancel_trigger(worker_id, &instance)]);
            }
        };
        let started = match batch_items(&found, &dag) {
            None => {
                self.scheduler
                    .event_run(&dag, &found, record.last_planned_for, now)
                    .await?
            }
            Some(Ok(items)) => {
                self.scheduler
                    .batch_run(&dag, &found, &items, record.last_planned_for, now)
                    .await?
            }
            Some(Err(why)) => {
                self.trigger_failed(&record.dag_id, &instance, record.failures, &why, now)
                    .await?;
                return Ok(vec![cancel_trigger(worker_id, &instance)]);
            }
        };
        // Stored: done with the item its call was given (one dropped above is handed again).
        if let Some((wait, _)) = waits_for(&dag.dag) {
            self.db
                .pass_trigger_item_stored(&record.dag_id, &source_of(wait), instance.as_str())
                .await?;
        }
        self.metrics.trigger_event(started.is_some());
        // It works: a strike is for one that keeps getting its host killed.
        if let Trigger::Event { task, .. } = &dag.dag.trigger {
            self.db.clear_wait_step(&record.dag_id, &task.id).await?;
        }
        Ok(vec![ack])
    }

    /// A trigger ended by itself or as asked: failed, it starts again after a wait. Only the
    /// worker that has it says so.
    pub(crate) async fn trigger_stopped(
        &mut self,
        worker_id: &WorkerId,
        stopped: pb::TriggerStopped,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        let instance = TriggerInstanceId::new(stopped.instance_id.as_str());
        // It was told to stop: only what it ended with is left to count.
        if let Some(dag) = self.told_to_stop(worker_id, &instance).await? {
            self.stopped_as_told((&stopped, &instance), dag.as_ref(), Told::Held, now)
                .await?;
            return Ok(Vec::new());
        }
        let held = self.held_trigger(worker_id, &stopped.dag_id, &stopped.instance_id);
        let Some(record) = held.await? else {
            self.late_stop(worker_id, (&stopped, &instance), now)
                .await?;
            return Ok(Vec::new());
        };
        if stopped.error_kind == TRIGGER_NOT_PLACED {
            return self
                .trigger_not_placed(worker_id, &stopped, (&record.dag_id, &instance), now)
                .await;
        }
        // It ran there: rolled back with the rest if what follows fails.
        self.dispatcher.trigger_ran(&record.dag_id);
        let code = record.code_hash.as_deref();
        self.count_strike(&record.dag_id, code, &stopped, now)
            .await?;
        let dag = self.active_dag(&record.dag_id).await?;
        let waiting = dag.as_ref().and_then(|dag| waits_for(&dag.dag));
        if stopped.error_kind.is_empty() {
            self.ended_cleanly(&stopped, (&record.dag_id, &instance), waiting, now)
                .await?;
            return Ok(Vec::new());
        }
        if stopped.error_kind == TRIGGER_RETURNED {
            let on = format!(
                "{} {}",
                record.dag_version_id.as_deref().unwrap_or_default(),
                record.code_hash.as_deref().unwrap_or_default()
            );
            // One write: the stop and its notification (Codex's review of M4.13a).
            let db = self.db.clone();
            Box::pin(db.atomically(async {
                self.db
                    .set_trigger_stopped(&record.dag_id, Some((STOPPED_RETURNED, &on)))
                    .await?;
                self.notify_trigger_failing(
                    &record.dag_id,
                    "its generator returned: it starts no more runs until the DAG changes",
                    now,
                )
                .await
            }))
            .await?;
        }
        let why = if stopped.message.is_empty() {
            stopped.error_kind
        } else {
            format!("{}: {}", stopped.error_kind, stopped.message)
        };
        // Its `run_retries` used up: the run is passed, recorded, and the next one called for.
        if let (Some(dag), Some((_, Some(retries)))) = (&dag, waiting)
            && record.failures >= retries
        {
            let tries = record.failures.saturating_add(1);
            let why = format!("failed {tries} times, the last: {why}");
            let call = Some(stopped.instance_id.as_str());
            let passed = pass_handed_run(&self.db, &dag.dag, &why, call).await?;
            if passed.is_ok() {
                self.dispatcher.note(crate::timeline::of_dag(
                    &record.dag_id,
                    Level::Warning,
                    format!("its call for a run passed: {why}"),
                    now,
                ));
            }
            // Its run ended with why, passed or not (agy's review, as above).
            let end = if passed.is_ok() {
                TriggerEnd::Failed(&why)
            } else {
                TriggerEnd::Done
            };
            self.trigger_run_ended(Some(&record.dag_id), &instance, end, None, now)
                .await?;
            self.release(&instance, now).await?;
            return Ok(Vec::new());
        }
        // Its worker stopped it: the run's slot goes with it, in the same transaction (agy's
        // eighth review: a failure from a refused event, the trigger still running, released it).
        let db = self.db.clone();
        Box::pin(db.atomically(async {
            self.trigger_failed(&record.dag_id, &instance, record.failures, &why, now)
                .await?;
            self.release(&instance, now).await
        }))
        .await?;
        Ok(Vec::new())
    }

    /// An `@trigger(wait_for=...)`'s call that can't be made for its run: a failure as a
    /// raise is, with its wait; past its `run_retries`, the run is passed.
    async fn refuse_call(
        &self,
        dag: &ActiveDag,
        why: &str,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let id = &dag.dag.id;
        let failures = self.db.trigger(id).await?.map_or(0, |r| r.failures);
        if let Some((_, Some(retries))) = waits_for(&dag.dag)
            && failures >= retries
        {
            let tries = failures.saturating_add(1);
            let why = format!("failed {tries} times, the last: {why}");
            pass_handed_run(&self.db, &dag.dag, &why, None).await?.ok();
            return Ok(());
        }
        let wait = backoff(
            failures.saturating_add(1),
            self.settings.timings.trigger_restart_backoff,
            self.settings.timings.trigger_restart_backoff_max,
        );
        let wait = SignedDuration::try_from(wait).unwrap_or(SignedDuration::MAX);
        self.db
            .trigger_call_refused(id, &fit_error(why), now.checked_add(wait).ok())
            .await?;
        tracing::warn!(dag = %id, why, "a trigger's call couldn't be made");
        Ok(())
    }

    /// The trigger a worker's message names, if this worker holds this run of it. A DAG ID that
    /// isn't one names no trigger, as an unknown one.
    pub(super) async fn held_trigger(
        &self,
        worker_id: &WorkerId,
        dag_id: &str,
        instance: &str,
    ) -> Result<Option<TriggerRecord>, CoreError> {
        let Ok(dag_id) = DagId::new(dag_id) else {
            return Ok(None);
        };
        let record = self.db.trigger(&dag_id).await?;
        Ok(record.filter(|r| holds(r, worker_id, instance)))
    }

    /// Passes what `id`'s trigger was handed and can't be called with any more, and `why`: gone,
    /// or of another kind than it waits for now (decision 559).
    async fn pass_unhandled(
        &self,
        id: &DagId,
        source: &TriggerSource,
        item: &Handed,
        why: &str,
    ) -> Result<(), CoreError> {
        self.db
            .pass_trigger_item(id, source, Some(&passed(item, why)), None)
            .await?;
        Ok(())
    }

    /// A DAG as it is now, if it is.
    async fn active_dag(&self, dag_id: &DagId) -> Result<Option<ActiveDag>, CoreError> {
        Ok(self.db.active_dags_of(&[dag_id]).await?.into_iter().next())
    }

    /// An `@trigger(wait_for=...)` of `dag_id` had its call return: its run is passed (with
    /// `call`, ending that call in the same statement), and, if it was, its strikes are cleared,
    /// as it works (Codex's review). Gives whether the run was passed.
    async fn call_done(
        &self,
        dag_id: &DagId,
        wait: &SensorWaitFor,
        call: Option<&str>,
    ) -> Result<bool, CoreError> {
        let passed = self
            .db
            .pass_trigger_item(dag_id, &source_of(wait), None, call)
            .await?;
        if passed
            && let Some(dag) = self.active_dag(dag_id).await?
            && let Trigger::Event { task, .. } = &dag.dag.trigger
        {
            self.db.clear_wait_step(dag_id, &task.id).await?;
        }
        Ok(passed)
    }

    /// Counts a strike of a trigger that got its host killed (decision 338), on the code it ran:
    /// what it says, else what it was given.
    async fn count_strike(
        &self,
        dag_id: &DagId,
        code: Option<&str>,
        stopped: &pb::TriggerStopped,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        if !stopped.struck {
            return Ok(());
        }
        let dag = self.db.active_dags_of(&[dag_id]).await?.into_iter().next();
        let Some(Trigger::Event { task, .. }) = dag.as_ref().map(|d| &d.dag.trigger) else {
            return Ok(());
        };
        let code = Some(stopped.code_hash.as_str())
            .filter(|code| !code.is_empty())
            .or(code)
            .unwrap_or_default();
        let limit = self.settings.dispatch.switch_off_after;
        if self
            .db
            .strike_wait_step((dag_id, &task.id), limit, code, now)
            .await?
        {
            tracing::warn!(dag = %dag_id, "a trigger was switched off");
        }
        Ok(())
    }

    /// How a poke's calls have gone, from the worker that has it. One that went well clears its
    /// strikes: it works.
    pub(crate) async fn trigger_poked(
        &mut self,
        worker_id: &WorkerId,
        poked: pb::TriggerPoked,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        let held = self.held_trigger(worker_id, &poked.dag_id, &poked.instance_id);
        let Some(record) = held.await? else {
            return Ok(Vec::new());
        };
        let instance = TriggerInstanceId::new(poked.instance_id.as_str());
        self.dispatcher.trigger_ran(&record.dag_id);
        let error = (!poked.error.is_empty()).then(|| fit_error(&poked.error));
        let at = poked
            .at
            .as_ref()
            .and_then(crate::dispatch::time_of)
            .unwrap_or(now);
        // A poke trigger that keeps failing stays alive: its channels hear of it as it crosses
        // `failing_after` (Codex's review of M4.13a), in the write that records it.
        let limit = self.settings.failing_after;
        let crossed = limit > 0 && record.failures < limit && poked.failures >= limit;
        let db = self.db.clone();
        Box::pin(db.atomically(async {
            self.db
                .trigger_poked(
                    &record.dag_id,
                    &instance,
                    at,
                    error.as_deref(),
                    poked.failures,
                )
                .await?;
            if crossed && let Some(why) = &error {
                self.notify_trigger_failing(&record.dag_id, why, now)
                    .await?;
            }
            Ok::<_, CoreError>(())
        }))
        .await?;
        if error.is_none()
            && let Some(dag) = self.db.active_dags_of(&[&record.dag_id]).await?.first()
            && let Trigger::Event { task, .. } = &dag.dag.trigger
        {
            self.db.clear_wait_step(&record.dag_id, &task.id).await?;
        }
        Ok(Vec::new())
    }

    /// A trigger's current run ended without an error, as [`Self::trigger_stopped`] handles it.
    async fn ended_cleanly(
        &mut self,
        stopped: &pb::TriggerStopped,
        (dag_id, instance): (&DagId, &TriggerInstanceId),
        waiting: Option<(&SensorWaitFor, Option<u32>)>,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        // Done with the run it was given (decision 353), the call ended in the same statement:
        // the next call gets the next. Asked to stop, it keeps its run. One that returned an
        // event was passed when it was stored; if it wasn't, it is handed again.
        if let (Some((wait, _)), true) = (waiting, stopped.done && !stopped.returned_event) {
            self.call_done(dag_id, wait, Some(instance.as_str()))
                .await?;
        }
        // Passed or not, this run of it ended (agy's review: a passed call's run stayed
        // "running", never pruned); a passed one's progress is left as the pass left it.
        let end = TriggerEnd::Done;
        self.trigger_run_ended(Some(dag_id), instance, end, None, now)
            .await?;
        self.release(instance, now).await
    }

    /// A `TriggerStopped` of a run the release rule let go while it was on its way: what it
    /// ended with counts all the same, once, as a stop it was told, when it comes from the
    /// process the run was given to (Codex's second review of decision note 53, the user's A: a
    /// strike was lost, a call done handed its run again).
    async fn late_stop(
        &mut self,
        worker_id: &WorkerId,
        (stopped, instance): (&pb::TriggerStopped, &TriggerInstanceId),
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let Some(process) = self
            .connections
            .get(worker_id)
            .map(|c| c.incarnation.clone())
        else {
            return Ok(());
        };
        let Some(let_go) = self.db.take_let_go(instance, (worker_id, &process)).await? else {
            return Ok(());
        };
        let told = Told::LetGo(let_go.handed.as_ref());
        let failed = !stopped.error_kind.is_empty() && stopped.error_kind != TRIGGER_NOT_PLACED;
        // A running run's failure or return counts as its own stop's would have (B308); a clean
        // end, a refusal, or a stopping run's word as a stop it was told.
        if let_go.running
            && failed
            && let Some(dag_id) = &let_go.dag_id
        {
            self.late_failure(stopped, dag_id, told, now).await?;
            return self.release(instance, now).await;
        }
        self.stopped_as_told((stopped, instance), let_go.dag_id.as_ref(), told, now)
            .await
    }

    /// A running run's failure or return arriving after the release rule let it go (B308):
    /// counted as its own stop's would have been ([`Self::trigger_stopped`]) while no call of its
    /// DAG has started since; one started, its own outcome decides. A return stops the trigger; a
    /// failure counts, with its backoff, or passes the run it was handed once `run_retries` are
    /// used up.
    async fn late_failure(
        &mut self,
        stopped: &pb::TriggerStopped,
        dag_id: &DagId,
        told: Told<'_>,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        self.dispatcher.trigger_ran(dag_id);
        self.count_strike(dag_id, None, stopped, now).await?;
        let Some(record) = self.db.trigger(dag_id).await? else {
            return Ok(());
        };
        if record.instance_id.is_some() {
            return Ok(());
        }
        let dag = self.active_dag(dag_id).await?;
        if stopped.error_kind == TRIGGER_RETURNED
            && let Some(active) = &dag
        {
            let on = format!("{} {}", active.version_id, stopped.code_hash);
            self.db
                .set_trigger_stopped(dag_id, Some((STOPPED_RETURNED, &on)))
                .await?;
            self.notify_trigger_failing(
                dag_id,
                "its generator returned: it starts no more runs until the DAG changes",
                now,
            )
            .await?;
        }
        let why = if stopped.message.is_empty() {
            stopped.error_kind.clone()
        } else {
            format!("{}: {}", stopped.error_kind, stopped.message)
        };
        if let Some(active) = &dag
            && let Some((_, Some(retries))) = waits_for(&active.dag)
            && record.failures >= retries
            && self.still_handed(dag_id, told).await?
        {
            let tries = record.failures.saturating_add(1);
            let why = format!("failed {tries} times, the last: {why}");
            let _ = pass_handed_run(&self.db, &active.dag, &why, None).await?;
            return Ok(());
        }
        let wait = backoff(
            record.failures.saturating_add(1),
            self.settings.timings.trigger_restart_backoff,
            self.settings.timings.trigger_restart_backoff_max,
        );
        let wait = SignedDuration::try_from(wait).unwrap_or(SignedDuration::MAX);
        let until = now.checked_add(wait).unwrap_or(Timestamp::MAX);
        self.db
            .trigger_failed_late(dag_id, &fit_error(&why), until)
            .await?;
        Ok(())
    }

    /// Ends a trigger with an error: it starts again after a wait longer with each in a row.
    /// A trigger told to stop has: its slot freed, its strike counted, and its call done with
    /// unless it returned an event (dropped while it stopped: handed again).
    async fn stopped_as_told(
        &mut self,
        (stopped, instance): (&pb::TriggerStopped, &TriggerInstanceId),
        dag: Option<&DagId>,
        told: Told<'_>,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        // The writes first: a failed one leaves the stop to be handled again, its call not
        // forgotten (agy's fourth review of M5.3j: retried alone, it was skipped, its run handed
        // twice). Of the DAG it was given, never of the one the message names; none for an
        // unknown instance.
        if let Some(dag) = dag {
            let dag = dag.clone();
            // It ran there unless it says it wasn't placed: of the DAG it was given (agy's sixth
            // review: a refusal, or the DAG the message names, cleared others' refusers).
            if stopped.error_kind != TRIGGER_NOT_PLACED {
                self.dispatcher.trigger_ran(&dag);
            }
            self.count_strike(&dag, None, stopped, now).await?;
            // Its call returned before the stop reached it: done with its run all the same,
            // unless it returned an event, dropped while it stopped: handed again (Codex's
            // review). Of the DAG it was given, never of the one the message names (Grok's
            // review).
            if stopped.done
                && !stopped.returned_event
                && let Some(active) = self.active_dag(&dag).await?
                && let Some((wait, _)) = waits_for(&active.dag)
                && self.still_handed(&dag, told).await?
            {
                self.call_done(&dag, wait, None).await?;
            }
        }
        self.release(instance, now).await
    }

    /// Whether `worker_id` was told to stop `instance`, and the DAG it was given (empty for an
    /// instance the database doesn't know). Read from the database, as the transaction leaves
    /// it: a stop an earlier message of the same batch made is seen (agy's seventh review of
    /// M5.3j: the map, rebuilt only after the transaction, missed it).
    async fn told_to_stop(
        &self,
        worker_id: &WorkerId,
        instance: &TriggerInstanceId,
    ) -> Result<Option<Option<DagId>>, CoreError> {
        Ok(match self.db.trigger_hold(instance).await? {
            Some(hold) if hold.stopping && hold.worker_id == *worker_id => Some(hold.dag_id),
            _ => None,
        })
    }

    /// The worker let `instance` go: its run released in the database, its slot with it once
    /// memory is rebuilt ([`Self::sync_triggers`]).
    async fn release(&self, instance: &TriggerInstanceId, now: Timestamp) -> Result<(), CoreError> {
        self.db
            .release_trigger_runs(std::slice::from_ref(instance), now)
            .await?;
        // Released unknown instances (rows of no DAG) kept twice the hold, then forgotten, on
        // whichever path releases (agy's thirteenth review: only the release rule's did).
        let kept = self.unknown_hold().saturating_mul(2);
        self.db
            .forget_unknown_triggers(now.checked_sub(kept).unwrap_or(now))
            .await?;
        Ok(())
    }

    /// A worker wouldn't run the trigger it was given (its slots, its code, a service not ready
    /// there): the worker's, not the trigger's failure (agy's review of M5.3j). No failure is
    /// counted, no `run_retries` used, no one told; the run it was handed stays handed. It waits
    /// the first restart wait, in the database as a failure's backoff is (the user's A, after
    /// agy's fourth review: a wait kept in memory needed wakes and clocks of its own), then is
    /// placed again, the workers that refused it tried last.
    async fn trigger_not_placed(
        &mut self,
        worker_id: &WorkerId,
        stopped: &pb::TriggerStopped,
        (dag_id, instance): (&DagId, &TriggerInstanceId),
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        let wait = SignedDuration::try_from(self.settings.timings.trigger_restart_backoff)
            .unwrap_or(SignedDuration::MAX);
        let again = now.checked_add(wait).ok();
        let why = fit_error(&format!("not placed on {worker_id}: {}", stopped.message));
        let end = TriggerEnd::NotPlaced(&why);
        // The write first: the memory changes after what makes them true.
        self.trigger_run_ended(Some(dag_id), instance, end, again, now)
            .await?;
        self.release(instance, now).await?;
        self.dispatcher.trigger_not_placed(dag_id, worker_id);
        let when = again.map_or_else(String::new, |at| format!(" at {at}"));
        self.dispatcher.note(crate::timeline::of_dag(
            dag_id,
            Level::Warning,
            format!("{why}: placed again{when}, other workers first"),
            now,
        ));
        tracing::info!(
            dag = stopped.dag_id,
            why,
            "a trigger wasn't placed: placed again"
        );
        Ok(Vec::new())
    }

    async fn trigger_failed(
        &mut self,
        dag_id: &DagId,
        instance: &TriggerInstanceId,
        failures: u32,
        why: &str,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let wait = backoff(
            failures.saturating_add(1),
            self.settings.timings.trigger_restart_backoff,
            self.settings.timings.trigger_restart_backoff_max,
        );
        let wait = SignedDuration::try_from(wait).unwrap_or(SignedDuration::MAX);
        let why = fit_error(why);
        // `failing_after` failures in a row: its channels hear of it once, as it crosses.
        let failing = self.settings.failing_after > 0
            && failures.saturating_add(1) == self.settings.failing_after
            && !why.starts_with(TRIGGER_RETURNED);
        let db = self.db.clone();
        Box::pin(db.atomically(async {
            self.trigger_run_ended(
                Some(dag_id),
                instance,
                TriggerEnd::Failed(&why),
                now.checked_add(wait).ok(),
                now,
            )
            .await?;
            if failing {
                self.notify_trigger_failing(dag_id, &why, now).await?;
            }
            Ok::<_, CoreError>(())
        }))
        .await?;
        let again = now
            .checked_add(wait)
            .map_or_else(|_| String::new(), |at| format!("; started again at {at}"));
        self.dispatcher.note(crate::timeline::of_dag(
            dag_id,
            Level::Error,
            format!("the trigger failed: {why}{again}"),
            now,
        ));
        tracing::warn!(dag = %dag_id, why, "a trigger failed");
        Ok(())
    }

    /// Queues `TRIGGER_FAILING` for DAG `dag_id`'s channels.
    async fn notify_trigger_failing(
        &self,
        dag_id: &DagId,
        why: &str,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let Some(active) = self.db.active_dags_of(&[dag_id]).await?.into_iter().next() else {
            return Ok(());
        };
        if active.dag.notify.is_empty() {
            return Ok(());
        }
        let mut event = crate::notifications::Event::new(&active.dag, now);
        event.error = Some(why.to_owned());
        let queued = self.notifications.queued(
            &event,
            schedr_model::notify::NotifyEvent::TriggerFailing,
            &self.metrics,
        );
        self.db.queue_notifications(&queued, now).await?;
        Ok(())
    }

    /// A heartbeat's triggers, one read of them for both (M5.2f): one the master doesn't count
    /// as running there is told to stop (its worker came back after it was given elsewhere);
    /// its pokes' calls are stored together, in one transaction, as [`Self::trigger_poked`]
    /// stores each. Those, like the heartbeat's time, are for people: a failed write is
    /// logged, and the next heartbeat's reports carry them on (a crossing of `failing_after`
    /// not stored is crossed again).
    pub(crate) async fn heartbeat_triggers(
        &mut self,
        worker_id: &WorkerId,
        reported: &[TriggerInstanceId],
        pokes: &[pb::TriggerPoked],
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        // Nothing is let go here (decision note 52): what it lists that the database doesn't
        // hold becomes a stopping row, told to stop below; the release rule does the rest.
        let process = self
            .connections
            .get(worker_id)
            .map(|c| c.incarnation.clone());
        if !reported.is_empty()
            && let Some(process) = process
        {
            self.hold_unknown((worker_id, &process), reported, now)
                .await?;
        }
        if reported.is_empty() && pokes.is_empty() {
            return Ok(Vec::new());
        }
        // Its own and those it poked, not every trigger: once a heartbeat, per worker (rc2's
        // scenario 24).
        let poked_dags: Vec<&str> = pokes.iter().map(|p| p.dag_id.as_str()).collect();
        let records = self.db.triggers_for(worker_id, &poked_dags).await?;
        let current: BTreeSet<&TriggerInstanceId> = records
            .iter()
            .filter(|r| r.worker_id.as_ref() == Some(worker_id))
            .filter_map(|r| r.instance_id.as_ref())
            .collect();
        let told = reported
            .iter()
            .filter(|instance| !current.contains(instance))
            .map(|instance| cancel_trigger(worker_id, instance))
            .collect();
        if !pokes.is_empty()
            && let Err(error) = self.pokes_stored(worker_id, &records, pokes, now).await
        {
            tracing::warn!(%worker_id, %error, "a heartbeat's poke reports not stored");
        }
        Ok(told)
    }

    /// A heartbeat's pokes stored (see [`Self::heartbeat_triggers`]).
    async fn pokes_stored(
        &mut self,
        worker_id: &WorkerId,
        records: &[TriggerRecord],
        pokes: &[pb::TriggerPoked],
        now: Timestamp,
    ) -> Result<(), CoreError> {
        // A call done may change what the trigger loop decides (Grok's review of M5.1f2).
        self.dispatcher.trigger_wake().notify_one();
        let by_dag: BTreeMap<&str, &TriggerRecord> =
            records.iter().map(|r| (r.dag_id.as_str(), r)).collect();
        let limit = self.settings.failing_after;
        let mut held = Vec::new();
        for poked in pokes {
            let found = by_dag
                .get(poked.dag_id.as_str())
                .filter(|r| holds(r, worker_id, &poked.instance_id))
                .and_then(|r| Some((r, r.instance_id.as_ref()?)));
            let Some((record, instance)) = found else {
                continue;
            };
            self.dispatcher.trigger_ran(&record.dag_id);
            let error = (!poked.error.is_empty()).then(|| fit_error(&poked.error));
            let at = poked
                .at
                .as_ref()
                .and_then(crate::dispatch::time_of)
                .unwrap_or(now);
            // As `trigger_poked`: channels hear of one that keeps failing as it crosses.
            let crossed = limit > 0 && record.failures < limit && poked.failures >= limit;
            held.push((poked, (&record.dag_id, instance), error, at, crossed));
        }
        if held.is_empty() {
            return Ok(());
        }
        let stored: Vec<schedr_db::triggers::Poked<'_>> = held
            .iter()
            .map(
                |(poked, (dag_id, instance_id), error, at, _)| schedr_db::triggers::Poked {
                    dag_id,
                    instance_id,
                    at: *at,
                    error: error.as_deref(),
                    failures: poked.failures,
                },
            )
            .collect();
        let db = self.db.clone();
        Box::pin(db.atomically(async {
            self.db.triggers_poked(&stored).await?;
            for (_, (dag_id, _), error, _, crossed) in &held {
                if *crossed && let Some(why) = error {
                    self.notify_trigger_failing(dag_id, why, now).await?;
                }
            }
            Ok::<_, CoreError>(())
        }))
        .await?;
        // A call that went well clears its trigger's strikes: it works. Read only for DAGs that
        // have some (rarely any).
        let went_well: Vec<&str> = held
            .iter()
            .filter(|(_, _, error, _, _)| error.is_none())
            .map(|(_, (dag_id, _), _, _, _)| dag_id.as_str())
            .collect();
        for dag in self.db.dags_with_strikes(&went_well).await? {
            if let Some(active) = self.db.active_dags_of(&[&dag]).await?.first()
                && let Trigger::Event { task, .. } = &active.dag.trigger
            {
                self.db.clear_wait_step(&dag, &task.id).await?;
            }
        }
        Ok(())
    }

    /// Instances `worker_id`'s process reports that the database doesn't hold (a master started
    /// since, a run already let go): held as stopping runs of no DAG, told to stop by the caller,
    /// until that process says they stopped or the release rule lets them go (decision note 52:
    /// rows, never a map of memory's own). Another worker's attempt reported as a trigger is
    /// ignored (decision 520: a worker acts only on its own; agy's review of M5.2i14).
    async fn hold_unknown(
        &mut self,
        (worker_id, process): (&WorkerId, &str),
        reported: &[TriggerInstanceId],
        now: Timestamp,
    ) -> Result<(), CoreError> {
        // Only those it reports, never every hold: once a heartbeat, per worker (rc2's scenario
        // 24).
        let held = self.db.held_among(reported).await?;
        let mut added = false;
        let mut stored = Ok(());
        for instance in reported.iter().filter(|i| !held.contains(*i)) {
            if self
                .dispatcher
                .workers()
                .held_by_another(worker_id, instance.as_str())
            {
                tracing::warn!(
                    %worker_id,
                    %instance,
                    "a worker reported another worker's attempt as its trigger; ignored"
                );
                continue;
            }
            if let Err(error) = self
                .db
                .trigger_unknown(instance, (worker_id, process), now)
                .await
            {
                stored = Err(error);
                added = true;
                break;
            }
            // Committed already when no transaction holds it: told to stop from now (in one, the
            // release rule's first sight of it counts).
            if !self.db.in_transaction() {
                self.trigger_facts.told(instance, (self.steady)(now));
            }
            added = true;
        }
        // Memory rebuilt whatever the outcome (agy's thirteenth review: a failure part-way left
        // rows stored that memory didn't hold).
        if added {
            self.sync_triggers().await;
            // The release rule's next moment includes it.
            self.dispatcher.trigger_wake().notify_one();
        }
        Ok(stored?)
    }

    /// A worker registered: what it still runs keeps its slot, what it doesn't has ended, and
    /// what isn't its any more is told to stop. Its slots are then what the database holds
    /// (agy's sixth review of M5.3j, the user's A), and its unknown instances'.
    pub(crate) async fn triggers_on_register(
        &mut self,
        (worker_id, incarnation): (&WorkerId, &str),
        reported: &[TriggerInstanceId],
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        // Its own process's runs it doesn't list: that process says it doesn't run them (decision
        // note 52); another process's are left to the release rule. Then what it lists, as a
        // heartbeat's. Memory rebuilt whatever the outcome (agy's eighth review).
        let told = async {
            self.register_writes((worker_id, incarnation), reported, now)
                .await?;
            self.heartbeat_triggers(worker_id, reported, &[], now).await
        }
        .await;
        self.sync_triggers().await;
        told
    }

    /// A registration's writes: this process's own runs it doesn't report ended (running) and
    /// released; another process's left alone.
    async fn register_writes(
        &mut self,
        (worker_id, incarnation): (&WorkerId, &str),
        reported: &[TriggerInstanceId],
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let holds = self.db.trigger_holds_of(worker_id).await?;
        // A stopping run it still lists is told to stop again on this stream (the heartbeat
        // path's cancel): its hold counts from now (agy's thirteenth review: a stop sent while it
        // was away never reached it). Only its own process's: a new one's report of an older
        // one's run starts nothing again (agy's review of M5.2k, B279).
        let master_now = (self.steady)(now);
        for hold in holds.iter().filter(|h| {
            h.stopping
                && h.incarnation.as_deref() == Some(incarnation)
                && reported.contains(&h.instance_id)
        }) {
            self.trigger_facts.told(&hold.instance_id, master_now);
        }
        for hold in holds
            .iter()
            .filter(|h| h.incarnation.as_deref() == Some(incarnation))
            .filter(|h| !reported.contains(&h.instance_id))
        {
            let db = self.db.clone();
            Box::pin(db.atomically(async {
                if !hold.stopping {
                    let end = TriggerEnd::Done;
                    self.trigger_run_ended(hold.dag_id.as_ref(), &hold.instance_id, end, None, now)
                        .await?;
                }
                self.release(&hold.instance_id, now).await
            }))
            .await?;
        }
        Ok(())
    }

    /// Rebuilds the master's memory of the triggers' watcher slots and of those stopping from
    /// the database (agy's sixth review of M5.3j, the user's A: kept apart, the two drifted
    /// on every path that wrote one and not the other); an unknown instance is a row too
    /// (decision note 52). Called after a trigger operation's transaction, whatever its
    /// outcome; never inside one (what it would read isn't committed). A failed read keeps
    /// memory as it was, logged: the next rebuild sets it right, and nothing is let go from it.
    pub(crate) async fn sync_triggers(&mut self) {
        if self.db.in_transaction() {
            return;
        }
        if let Err(error) = self.synced().await {
            tracing::warn!(%error, "the triggers' slots not read: kept as they were");
        }
    }

    /// As [`Self::sync_triggers`], its failure given: what decides from memory (the trigger
    /// pass) rebuilds it this way and decides nothing when it can't (agy's fourteenth review of
    /// M5.3j: a stop's rebuild failing, a `wait_for` DAG started a second call beside it).
    pub(crate) async fn synced(&mut self) -> Result<Vec<TriggerHold>, CoreError> {
        let holds = self.db.trigger_holds().await?;
        let mut held: BTreeMap<WorkerId, BTreeSet<TriggerInstanceId>> = BTreeMap::new();
        let mut stopping = BTreeMap::new();
        for hold in &holds {
            held.entry(hold.worker_id.clone())
                .or_default()
                .insert(hold.instance_id.clone());
            if hold.stopping {
                stopping.insert(
                    hold.instance_id.clone(),
                    (hold.worker_id.clone(), hold.dag_id.clone()),
                );
            }
        }
        self.dispatcher.set_triggers(&held);
        self.stopping_triggers = stopping;
        Ok(holds)
    }

    /// When `worker_id`'s process `process` was last heard from (master time): its connection's
    /// while it is the worker's current process, else what was kept when it was replaced or
    /// forgotten; `None` when not known (counted from the floor).
    fn process_heard(&self, worker_id: &WorkerId, process: Option<&str>) -> Option<Timestamp> {
        let process = process?;
        match self.connections.get(worker_id) {
            Some(known) if known.incarnation == process => Some(
                self.arrivals
                    .last(worker_id)
                    .map_or(known.heard, |at| at.max(known.heard)),
            ),
            _ => self.trigger_facts.retired_heard.get(process).copied(),
        }
    }

    /// Whose `hold`'s worker's current stream is: only the word of the process the run was given
    /// to settles it (Codex's review of decision note 53).
    fn stream_of(&self, hold: &TriggerHold) -> StreamOf {
        let current = self.connections.get(&hold.worker_id);
        match (&hold.incarnation, current) {
            (Some(process), Some(known)) if known.incarnation == *process => StreamOf::ItsProcess,
            _ => StreamOf::AnotherProcess,
        }
    }

    /// Whether the run a stopped call was handed is the one its DAG's trigger still waits on:
    /// an outcome applies only to the run its call was given (agy's review of decision note 53:
    /// a late call done passed a later run, never handled).
    async fn still_handed(&self, dag: &DagId, told: Told<'_>) -> Result<bool, CoreError> {
        Ok(match told {
            Told::Held => true,
            Told::LetGo(None) => false,
            Told::LetGo(Some(item)) => self
                .db
                .trigger_item_handed(dag)
                .await?
                .is_some_and(|handed| handed.item == *item),
        })
    }

    /// Lets one held run go (decision note 52): running, ended as not placed; then released;
    /// one transaction.
    async fn let_go(
        &mut self,
        hold: &TriggerHold,
        word: TriggerWord,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let not_there = word == TriggerWord::NotThere;
        // Let go on time, a `wait_for` call's run waits a heartbeat before it is handed again:
        // the call's stop on its way, a call done, passes it first (the user's A1 after Codex's
        // second review of decision note 53). Not when its worker's report left it out: its stop
        // was handled before that report.
        let wait = if not_there || hold.dag_id.is_none() {
            None
        } else {
            let waits = match &hold.dag_id {
                Some(dag_id) => self
                    .active_dag(dag_id)
                    .await?
                    .is_some_and(|dag| waits_for(&dag.dag).is_some()),
                None => false,
            };
            waits.then(|| {
                let beat = SignedDuration::try_from(self.settings.heartbeat_interval)
                    .unwrap_or(SignedDuration::MAX);
                now.checked_add(beat).unwrap_or(Timestamp::MAX)
            })
        };
        let why = fit_error(&if not_there {
            format!("not run on {}: its worker doesn't run it", hold.worker_id)
        } else {
            format!(
                "not run on {}: not heard of for {:#}",
                hold.worker_id,
                self.hold_of(hold.dag_id.as_ref())
            )
        });
        let db = self.db.clone();
        Box::pin(db.atomically(async {
            if !hold.stopping {
                let end = TriggerEnd::NotPlaced(&why);
                self.trigger_run_ended(hold.dag_id.as_ref(), &hold.instance_id, end, None, now)
                    .await?;
                // A run of no DAG known has no timeline to note it on.
                if let Some(dag_id) = &hold.dag_id {
                    self.dispatcher.note(crate::timeline::of_dag(
                        dag_id,
                        Level::Warning,
                        format!("{why}: placed again"),
                        now,
                    ));
                }
            }
            // A word of its process still on its way counts, once (decision note 53, the user's A).
            self.db
                .trigger_let_go(&hold.instance_id, (now, !hold.stopping))
                .await?;
            if let (Some(until), Some(dag_id)) = (wait, &hold.dag_id) {
                self.db.hold_trigger_back(dag_id, until).await?;
            }
            self.release(&hold.instance_id, now).await
        }))
        .await?;
        tracing::info!(
            dag = hold.dag_id.as_ref().map_or("", DagId::as_str),
            instance = %hold.instance_id,
            worker = %hold.worker_id,
            stopping = hold.stopping,
            "a trigger run let go: it can't run anywhere any more"
        );
        Ok(())
    }

    /// The release rule for one held run (decision note 52), `word` what its stream says (decision
    /// note 53, read once by the caller): `None` when it can't run anywhere any more, else the
    /// next moment it may.
    fn release_moment(
        &mut self,
        hold: &TriggerHold,
        word: TriggerWord,
        master_now: Timestamp,
    ) -> Option<Timestamp> {
        let floor = self.trigger_facts.floor;
        let hold_for = self.hold_of(hold.dag_id.as_ref());
        // What its worker's stream settles first (decision note 53): it doesn't run there (its
        // assignment never sent, or a report that had handled one of its messages leaves it out,
        // no stop of it waiting); or, stopping, its cancel handled: killed a grace after, listed
        // still or not (B279). A message not handled yet settles nothing: the timing below.
        match word {
            TriggerWord::NotThere => return None,
            TriggerWord::CancelHandled(handled) if hold.stopping => {
                let grace = self.grace_of(hold.dag_id.as_ref());
                return (master_now.duration_since(handled) < grace)
                    .then(|| handled.checked_add(grace).unwrap_or(Timestamp::MAX));
            }
            TriggerWord::CancelHandled(_) | TriggerWord::Unsettled | TriggerWord::StopWaits => {}
        }
        // Told to stop: an honest worker has killed it a hold after (its stop delivered within a
        // lease, or it cut itself off; then its grace), whatever it reports since (decision 522,
        // B279: one never stopping it would hold the `wait_for` DAGs for ever).
        if hold.stopping {
            let told = *self
                .trigger_facts
                .told
                .entry(hold.instance_id.clone())
                .or_insert(master_now);
            let told = told.max(floor);
            return (master_now.duration_since(told) < hold_for)
                .then(|| told.checked_add(hold_for).unwrap_or(Timestamp::MAX));
        }
        // Stored, its assignment never sent (its commit's answer lost): nobody got it.
        if self.trigger_facts.never_sent.contains(&hold.instance_id) {
            return None;
        }
        // Running: its process may run it until a hold after the later of its last word and the
        // assignment (itself a master message stretching that worker's lease, decision 445). A
        // live process's report not listing it proves nothing (agy's thirteenth review: an
        // assignment unread in its stream starts later); only its silence, or its own word, does.
        let assigned = self
            .trigger_facts
            .assigned
            .get(&hold.instance_id)
            .copied()
            .unwrap_or(floor);
        let heard = self
            .process_heard(&hold.worker_id, hold.incarnation.as_deref())
            .unwrap_or(floor);
        let since = assigned.max(heard).max(floor);
        (master_now.duration_since(since) < hold_for)
            .then(|| since.checked_add(hold_for).unwrap_or(Timestamp::MAX))
    }

    /// Before `hold`, running and due only by its worker's silence, is let go: nothing may answer
    /// that worker any more (B371, the rule of [`Self::lose_if_silent`]), or a heartbeat answered
    /// meanwhile would let the run go on beside the one placed next. Its session goes first (an
    /// earlier run of it may have seen to that), then its last word is read again: `Continue`
    /// with the word to let the run go on, or, heard, `Break` with the next moment it may be.
    pub(super) async fn heard_as_unanswered(
        &mut self,
        hold: &TriggerHold,
        word: TriggerWord,
        now: Timestamp,
    ) -> Result<ControlFlow<Timestamp, TriggerWord>, CoreError> {
        let by_silence = !hold.stopping
            && word == TriggerWord::Unsettled
            && !self.trigger_facts.never_sent.contains(&hold.instance_id);
        if !by_silence || self.stream_of(hold) == StreamOf::AnotherProcess {
            return Ok(ControlFlow::Continue(word));
        }
        self.disconnected(&hold.worker_id, now).await?;
        let word =
            self.arrivals
                .trigger_word(&hold.worker_id, &hold.instance_id, StreamOf::ItsProcess);
        let moment = self.release_moment(hold, word, (self.steady)(now));
        Ok(moment.map_or(ControlFlow::Continue(word), ControlFlow::Break))
    }

    /// The release rule (decision note 52), the one place a trigger run is let go on time: a
    /// stopping run a hold after it was told to stop; a running one a hold after the later of
    /// its process's last word and its assignment, or at once if its assignment was never sent.
    /// Running, it ends as not placed (placed again, no failure counted); stopping, it is
    /// released. Each in one transaction; memory rebuilt whatever the outcome. Publishes the next
    /// moment one may be let go, for the round's tick to wake the loop.
    pub(super) async fn release_due(
        &mut self,
        now: Timestamp,
    ) -> Result<Vec<TriggerHold>, CoreError> {
        self.release_due_in(now, &mut PassReads::default()).await
    }

    /// [`Self::release_due`] in a pass, its reads shared with the pass's ([`PassReads`]).
    async fn release_due_in(
        &mut self,
        now: Timestamp,
        reads: &mut PassReads,
    ) -> Result<Vec<TriggerHold>, CoreError> {
        // Memory as the database holds it before deciding (agy's sixth review, A), the read the
        // decisions use (agy's fourteenth review: one read, not one per step).
        let holds = self.pass_synced(reads).await?;
        let master_now = (self.steady)(now);
        let mut next: Option<Timestamp> = None;
        let mut due = Vec::new();
        for hold in &holds {
            // One read of what its stream says, a stop of it waiting to be handled first: its
            // handling wakes the loop (Codex's reviews of decision note 53).
            let word = self.arrivals.trigger_word(
                &hold.worker_id,
                &hold.instance_id,
                self.stream_of(hold),
            );
            if word == TriggerWord::StopWaits {
                continue;
            }
            match self.release_moment(hold, word, master_now) {
                None => due.push((hold, word)),
                Some(at) => next = Some(next.map_or(at, |n| n.min(at))),
            }
        }
        let let_go = async {
            for (hold, word) in &due {
                let word = match self.heard_as_unanswered(hold, *word, now).await? {
                    ControlFlow::Continue(word) => word,
                    ControlFlow::Break(at) => {
                        next = Some(next.map_or(at, |n| n.min(at)));
                        continue;
                    }
                };
                // A stop that arrived while an earlier one was let go is honoured (agy's review
                // of decision note 53); the word decided on is the one acted on.
                let stream = self.stream_of(hold);
                if self
                    .arrivals
                    .trigger_word(&hold.worker_id, &hold.instance_id, stream)
                    == TriggerWord::StopWaits
                {
                    continue;
                }
                self.let_go(hold, word, now).await?;
            }
            Ok::<_, CoreError>(())
        }
        .await;
        let still = if due.is_empty() {
            let_go?;
            holds
        } else {
            let still = self.pass_synced(reads).await;
            let_go?;
            still?
        };
        let still_refs: Vec<&TriggerHold> = still.iter().collect();
        self.trigger_facts.keep_only(&still_refs);
        self.arrivals
            .keep_triggers(&still_refs.iter().map(|h| h.instance_id.as_str()).collect());
        // On the monotonic clock, never the wall's (master time is never compared with it:
        // `crate::clock`; agy's thirteenth review).
        let due_at = next.map(|at| {
            let ahead = master_now.duration_until(at).unsigned_abs();
            tokio::time::Instant::now() + ahead
        });
        self.dispatcher.set_trigger_release_at(due_at);
        Ok(still)
    }
}

/// What a trigger pass read of every trigger and every hold, with [`Database::writes_ended`] as
/// it was before each read: read again only once a write has ended in this process since (rc2's
/// scenario 24: every trigger read four times a pass, every hold three). The pass holds the
/// core's lock, so what changes them is a write of its own or of this process, each counted, as
/// decision 485's probe counts them; a rollback counts too, and puts memory back.
#[derive(Default)]
struct PassReads {
    holds: Option<(u64, Vec<TriggerHold>)>,
    records: Option<(u64, std::sync::Arc<Vec<TriggerRecord>>)>,
}

/// What was said and done about trigger runs, and when, in master time (decision note 52): facts
/// only, recorded as they come and never deciding anything there; the trigger loop's release rule
/// ([`MasterCore::release_due`]) reads them. Missing, a time counts from `floor` (a master's start
/// or takeover point), so nothing is let go early for having been forgotten.
#[derive(Debug, Default)]
pub(crate) struct TriggerFacts {
    /// Per run: when it was given to its worker (a master message stretching that worker's lease).
    assigned: BTreeMap<TriggerInstanceId, Timestamp>,
    /// Per stopping run: when the release rule first saw it stopping (the pass's own stops at
    /// its end; never before a stop is committed: agy's fourteenth review, a batch rolled back
    /// after its stop left an early time), moved later when its own process is told again.
    told: BTreeMap<TriggerInstanceId, Timestamp>,
    /// Runs whose assignment may be stored but was never sent (its commit's answer lost).
    never_sent: BTreeSet<TriggerInstanceId>,
    /// Per process no longer its worker's current one: when it was last heard from.
    retired_heard: BTreeMap<String, Timestamp>,
    /// What a missing time counts from.
    floor: Timestamp,
}

impl TriggerFacts {
    /// `instance` was given to its worker at `at`.
    pub(crate) fn assigned(&mut self, instance: &TriggerInstanceId, at: Timestamp) {
        self.assigned.insert(instance.to_owned(), at);
    }

    /// `instance`'s assignment was not sent (its store failed, or its answer was lost).
    pub(crate) fn never_sent(&mut self, instance: &TriggerInstanceId) {
        self.never_sent.insert(instance.to_owned());
    }

    /// `instance`'s stop was sent again to its own process at `at` (a later sending counts).
    pub(crate) fn told(&mut self, instance: &TriggerInstanceId, at: Timestamp) {
        let entry = self.told.entry(instance.to_owned()).or_insert(at);
        *entry = (*entry).max(at);
    }

    /// `process` is no longer its worker's current one, last heard from at `heard`. Those last
    /// heard more than `longest` (the longest hold) before it are forgotten: a run of theirs is
    /// let go by then anyway, so counting from the floor changes nothing (agy's fourteenth review:
    /// on a cluster whose trigger pass never runs, they piled up).
    pub(crate) fn retire(&mut self, process: &str, heard: Timestamp, longest: SignedDuration) {
        self.retired_heard
            .retain(|_, at| heard.duration_since(*at) < longest);
        let entry = self
            .retired_heard
            .entry(process.to_owned())
            .or_insert(heard);
        *entry = (*entry).max(heard);
    }

    /// What a missing time counts from: a master's start or takeover point.
    pub(crate) fn set_floor(&mut self, at: Timestamp) {
        self.floor = at;
    }

    /// Forgets what no held run needs (bounded by them); a stop's time only for a run stopping,
    /// so one rolled back carries none to a later stop.
    fn keep_only(&mut self, held: &[&TriggerHold]) {
        let instances: BTreeSet<&str> = held.iter().map(|h| h.instance_id.as_str()).collect();
        let stopping: BTreeSet<&str> = held
            .iter()
            .filter(|h| h.stopping)
            .map(|h| h.instance_id.as_str())
            .collect();
        let processes: BTreeSet<&str> = held
            .iter()
            .filter_map(|h| h.incarnation.as_deref())
            .collect();
        self.assigned
            .retain(|instance, _| instances.contains(instance.as_str()));
        self.never_sent
            .retain(|instance| instances.contains(instance.as_str()));
        self.told
            .retain(|instance, _| stopping.contains(instance.as_str()));
        self.retired_heard
            .retain(|process, _| processes.contains(process.as_str()));
    }
}

/// Passes the run an `@trigger(wait_for=...)` of `dag` was given without its function having
/// ended well with it (`schedr triggers skip`, or its `run_retries` used up): its next call gets
/// the next run. Refused while a call of it runs. Gives the run passed, or why none was.
///
/// # Errors
///
/// [`DbError`] if the store fails.
pub(crate) async fn pass_handed_run(
    db: &Database,
    dag: &schedr_model::Dag,
    why: &str,
    call: Option<&str>,
) -> Result<Result<Handed, String>, DbError> {
    let id = &dag.id;
    let Some((wait, _)) = waits_for(dag) else {
        return Ok(Err(format!(
            "DAG `{id}`: its trigger isn't called for another DAG's runs (`wait_for=`)"
        )));
    };
    let Some(HandedItem { item, .. }) = db.trigger_item_handed(id).await? else {
        return Ok(Err(format!("DAG `{id}`: its trigger has no run to skip")));
    };
    let why = fit_error(&passed(&item, why));
    if !db
        .pass_trigger_item(id, &source_of(wait), Some(&why), call)
        .await?
    {
        return Ok(Err(format!(
            "DAG `{id}`: its trigger is being called with {item}; skip once that call has ended"
        )));
    }
    tracing::warn!(
        dag = %id,
        %item,
        why,
        "a trigger's item was passed"
    );
    Ok(Ok(item))
}

/// What a trigger's last error says of an item passed: `passed run <its ID>: <why>`.
pub(super) fn passed(item: &Handed, why: &str) -> String {
    format!("passed {item}: {why}")
}

/// The ID of the item `error` says was passed, and why ([`passed`] read back).
pub(crate) fn passed_item(error: &str) -> Option<(&str, &str)> {
    let (item, why) = error.strip_prefix("passed ")?.split_once(": ")?;
    let (_kind, id) = item.split_once(' ')?;
    Some((id, why))
}

/// Whether this worker has this run of a trigger.
fn holds(record: &TriggerRecord, worker_id: &WorkerId, instance: &str) -> bool {
    record.worker_id.as_ref() == Some(worker_id)
        && record.instance_id.as_ref().is_some_and(|i| i == instance)
}

/// An event as a run takes it; why not, for what a worker sent that can't be one.
fn event_of(event: &pb::TriggerEvent, dag: &ActiveDag) -> Result<RunEvent, String> {
    let key = &event.key;
    check_event_key(key).map_err(|why| format!("event_refused: {why}"))?;
    let Trigger::Event { task, .. } = &dag.dag.trigger else {
        return Err("event_refused: the DAG no longer has an event trigger".to_owned());
    };
    let limit = task.settings.max_output_size;
    if u64::try_from(event.data_json.len()).unwrap_or(u64::MAX) > limit {
        return Err(format!(
            "event_refused: the data of event `{key}` is {} bytes, over the limit of {limit}",
            event.data_json.len()
        ));
    }
    let data = serde_json::from_slice(&event.data_json)
        .map_err(|_| format!("event_refused: the data of event `{key}` doesn't read"))?;
    Ok(RunEvent {
        key: key.clone(),
        data,
        at: event.at.as_ref().and_then(crate::dispatch::time_of),
        ..Default::default()
    })
}

/// A batch's items (`@trigger.poke(batch=...)`, decision 352), each read as an event and kept
/// as stored, its `at` a tagged `datetime` or `null`; `None` for a trigger that doesn't batch.
fn batch_items(
    found: &RunEvent,
    dag: &ActiveDag,
) -> Option<Result<Vec<(RunEvent, serde_json::Value)>, String>> {
    let Trigger::Event { task, .. } = &dag.dag.trigger else {
        return None;
    };
    if !matches!(
        task.kind,
        TaskKind::Sensor {
            batch_ms: Some(_),
            ..
        }
    ) {
        return None;
    }
    let refused = |why: &str| format!("event_refused: batch `{}`: {why}", found.key);
    let Some(items) = found.data.as_array().filter(|items| !items.is_empty()) else {
        return Some(Err(refused("its data isn't a list of events")));
    };
    Some(
        items
            .iter()
            .map(|raw| {
                let key = raw["key"]
                    .as_str()
                    .ok_or_else(|| refused("an item has no key"))?;
                check_event_key(key).map_err(|why| refused(&why))?;
                let at = match &raw["at"] {
                    serde_json::Value::Null => None,
                    tagged => Some(
                        tagged["$datetime"]
                            .as_str()
                            .and_then(|at| at.parse::<Timestamp>().ok())
                            .ok_or_else(|| refused("an item's `at` doesn't read"))?,
                    ),
                };
                let event = RunEvent {
                    key: key.to_owned(),
                    data: raw.get("data").cloned().unwrap_or(serde_json::Value::Null),
                    at,
                    ..Default::default()
                };
                Ok((event, raw.clone()))
            })
            .collect(),
    )
}

/// A trigger's error as it is stored: short, and text a database takes.
fn fit_error(why: &str) -> String {
    why.chars()
        .take(MAX_ERROR_CHARS)
        .map(|c| if c == '\0' { '\u{fffd}' } else { c })
        .collect()
}

/// Tells a worker to stop a trigger.
/// What tells a worker an event of its trigger is done with: stored, or not to be.
fn event_ack(worker_id: &WorkerId, event: &pb::TriggerEvent) -> Outgoing {
    Outgoing {
        worker_id: worker_id.to_owned(),
        message: pb::MasterMessage {
            message: Some(master_message::Message::TriggerEventAck(
                pb::TriggerEventAck {
                    instance_id: event.instance_id.clone(),
                    seq: event.seq,
                },
            )),
            clock: None,
        },
        stream: None,
    }
}

fn cancel_trigger(worker_id: &WorkerId, instance: &TriggerInstanceId) -> Outgoing {
    Outgoing {
        worker_id: worker_id.to_owned(),
        message: pb::MasterMessage {
            message: Some(master_message::Message::CancelTrigger(pb::CancelTrigger {
                instance_id: instance.as_str().to_owned(),
            })),
            clock: None,
        },
        stream: None,
    }
}

/// Whose stop [`MasterCore::stopped_as_told`] handles.
#[derive(Debug, Clone, Copy)]
enum Told<'a> {
    /// A run still held, stopping: no call of its DAG has started since, its run handed still.
    Held,
    /// A run the release rule let go, with the run it was handed (none: nothing to pass): a call
    /// may have started since with another (agy's review of decision note 53).
    LetGo(Option<&'a Handed>),
}

/// What a trigger operation may change in memory, copied before its transaction
/// ([`MasterCore::trigger_before`]).
struct TriggerMemory {
    memory: crate::dispatch::Memory,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_wait_doubles_up_to_its_limit() {
        let first = Duration::from_secs(5);
        let most = Duration::from_mins(5);
        assert_eq!(backoff(1, first, most), first);
        assert_eq!(backoff(2, first, most), Duration::from_secs(10));
        assert_eq!(backoff(5, first, most), Duration::from_secs(80));
        assert_eq!(backoff(7, first, most), most);
        assert_eq!(backoff(4000, first, most), most);
    }
}
