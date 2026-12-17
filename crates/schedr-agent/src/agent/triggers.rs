//! Triggers: started, watched, poked and ended.

use super::{
    Agent, ApiCaller, Arc, AttemptSpec, BTreeMap, Done, Executor, NotRun, Slot, Spawned,
    StopSender, Stops, TRIGGER_NOT_PLACED, TRIGGER_TASK_UNREADABLE, Timestamp, ToMaster, pb,
    worker_message, wrap,
};
use schedr_model::TriggerInstanceId;

/// What a trigger did.
pub(super) enum TriggerDone {
    /// It found something: on to the master, `stored` told once it has it.
    Found {
        instance_id: TriggerInstanceId,
        event: crate::watchers::FoundEvent,
        stored: tokio::sync::oneshot::Sender<()>,
    },
    /// A poke's call ended; why it failed, if it did.
    Poked {
        instance_id: TriggerInstanceId,
        error: Option<String>,
    },
    /// It ended.
    Ended {
        instance_id: TriggerInstanceId,
        finished: Box<pb::Finished>,
    },
}

/// How a poke's calls have gone, for the master: at most once a heartbeat unless that changes.
#[derive(Debug, Default)]
pub(super) struct PokeReport {
    pub(super) at: Option<Timestamp>,
    pub(super) error: Option<String>,
    pub(super) failures: u32,
    pub(super) unsent: bool,
}

/// A trigger running on this worker.
#[derive(Debug)]
pub(super) struct RunningTrigger {
    pub(super) dag_id: String,
    pub(super) stop: StopSender,
    /// Stopped for no word from the master ([`Agent::stop_triggers_cut_off`]).
    pub(super) cut_off: bool,
    pub(super) next_seq: u64,
    /// What it found that the master hasn't said it has, by its place.
    pub(super) unstored: BTreeMap<u64, (pb::TriggerEvent, tokio::sync::oneshot::Sender<()>)>,
    pub(super) poke: PokeReport,
}

impl RunningTrigger {
    /// One just started, with its failures in a row so far.
    pub(super) fn new(dag_id: String, stop: StopSender, failures: u32) -> Self {
        Self {
            dag_id,
            stop,
            cut_off: false,
            next_seq: 0,
            unstored: BTreeMap::new(),
            poke: PokeReport {
                failures,
                ..PokeReport::default()
            },
        }
    }
}

/// Where in `ids` (sorted) a heartbeat's reports start: after `cursor`, the last one the
/// previous heartbeat took, so each gets its turn.
pub(super) fn start_after(ids: &[&str], cursor: Option<&str>) -> usize {
    cursor.map_or(0, |cursor| ids.partition_point(|id| *id <= cursor))
}

/// The next heartbeat's cursor ([`start_after`]) after taking `taken` of `order`: the last one
/// taken before the first left out, so that one comes first next time (Codex's third review: a
/// later smaller report taken moved the cursor past a skipped larger one, which never came
/// first); none taken, `None` (the cursor stays).
pub(super) fn cursor_after(order: &[&str], taken: &[bool]) -> Option<String> {
    let skipped = taken.iter().position(|t| !t).unwrap_or(taken.len());
    order[..skipped.min(order.len())]
        .last()
        .map(|id| (*id).to_owned())
}

/// Which of reports of `sizes` bytes go in one message of at most `budget` bytes, in order,
/// a report that doesn't fit left out while a later smaller one may; the first at least, else a
/// single large report would never go (one is no larger than the `TriggerPoked` sent alone for
/// a changed error).
pub(super) fn within_budget(sizes: &[usize], budget: usize) -> Vec<bool> {
    let mut used = 0usize;
    sizes
        .iter()
        .enumerate()
        .map(|(n, size)| {
            let take = n == 0 || used.saturating_add(*size) <= budget;
            if take {
                used = used.saturating_add(*size);
            }
            take
        })
        .collect()
}

pub(super) fn poke_report(
    instance_id: &TriggerInstanceId,
    trigger: &RunningTrigger,
) -> pb::TriggerPoked {
    pb::TriggerPoked {
        dag_id: trigger.dag_id.clone(),
        instance_id: instance_id.to_string(),
        at: trigger.poke.at.map(proto_time),
        error: trigger.poke.error.clone().unwrap_or_default(),
        failures: trigger.poke.failures,
    }
}

pub(super) fn proto_time(time: Timestamp) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: time.as_second(),
        nanos: time.subsec_nanosecond(),
    }
}

/// How a trigger ended, as the master hears it: asked to stop, or done with the run it was
/// called for (`@trigger(wait_for=...)`, decision 353), it is no error.
pub(super) fn trigger_stopped(
    dag_id: String,
    instance_id: TriggerInstanceId,
    finished: &pb::Finished,
) -> pb::TriggerStopped {
    let asked = finished.status == pb::AttemptStatus::Cancelled as i32
        || finished.status == pb::AttemptStatus::Interrupted as i32
        || finished.status == pb::AttemptStatus::Success as i32;
    let (error_kind, message) = if asked {
        (String::new(), String::new())
    } else {
        let summary: Option<schedr_model::runner::ErrorSummary> =
            serde_json::from_slice(&finished.error_summary_json).ok();
        let kind = if finished.error_kind.is_empty() {
            "trigger_failed".to_owned()
        } else {
            finished.error_kind.clone()
        };
        (
            kind,
            summary.map_or_else(String::new, |s| format!("{}: {}", s.exception, s.message)),
        )
    };
    pb::TriggerStopped {
        dag_id,
        instance_id: instance_id.into_string(),
        error_kind,
        message,
        struck: finished.struck,
        code_hash: finished.code_hash.clone(),
        done: finished.status == pb::AttemptStatus::Success as i32,
        returned_event: false,
    }
}

/// Whether a trigger's task batches what it finds (`@trigger.poke(batch=...)`, decision 352).
pub(super) fn batches(task: &schedr_model::Task) -> bool {
    matches!(
        task.kind,
        schedr_model::TaskKind::Sensor {
            batch_ms: Some(_),
            ..
        }
    )
}

impl<E: Executor> Agent<E> {
    /// A trigger given: started, unless the master may have counted this worker lost (Grok's
    /// review of M5.2k, as a task's assignment, decision 281), as it may have placed it
    /// elsewhere. That one is told as a clean end: a master that forgot the run ignores it, one
    /// that didn't places it again, no failure counted.
    pub(super) fn take_trigger(&mut self, assign: pb::AssignTrigger, to_master: &ToMaster) {
        if !(self.cut_off || self.may_be_counted_lost()) {
            self.start_trigger(&assign, to_master);
            return;
        }
        tracing::warn!(
            instance_id = assign.instance_id,
            "a trigger given past the master's deadline: not started"
        );
        let ended = pb::TriggerStopped {
            dag_id: assign.dag_id,
            instance_id: assign.instance_id,
            ..pb::TriggerStopped::default()
        };
        let _ = to_master.send(wrap(worker_message::Message::TriggerStopped(ended)));
    }

    /// Starts a DAG's trigger here: as a wait step's attempt would run, but no attempt, so nothing
    /// of it is journaled and the master keeps no result of it.
    pub(super) fn start_trigger(&mut self, assign: &pb::AssignTrigger, to_master: &ToMaster) {
        let stopped = |kind: &str, message: String| {
            wrap(worker_message::Message::TriggerStopped(
                pb::TriggerStopped {
                    dag_id: assign.dag_id.clone(),
                    instance_id: assign.instance_id.clone(),
                    error_kind: kind.to_owned(),
                    message,
                    ..pb::TriggerStopped::default()
                },
            ))
        };
        if let Some((_, detail)) = self.cannot_take(Slot::Watcher) {
            let _ = to_master.send(stopped(TRIGGER_NOT_PLACED, detail.to_owned()));
            return;
        }
        if self.triggers.contains_key(assign.instance_id.as_str()) {
            return;
        }
        let instance_id = TriggerInstanceId::new(assign.instance_id.as_str());
        let now = proto_time(Timestamp::now());
        let task_assign = pb::AssignTask {
            attempt_id: assign.instance_id.clone(),
            map_index: -1,
            try_number: 1,
            run: Some(pb::RunInfo {
                run_id: assign.instance_id.clone(),
                kind: "event".to_owned(),
                planned_for: Some(now),
                since: Some(now),
                dag_id: assign.dag_id.clone(),
                ..pb::RunInfo::default()
            }),
            task_json: assign.task_json.clone(),
            dag_file: assign.dag_file.clone(),
            expected_code_hash: assign.expected_code_hash.clone(),
            cancel_grace_ms: assign.cancel_grace_ms,
            connections_json: assign.connections_json.clone(),
            ..pb::AssignTask::default()
        };
        let mut spec = match AttemptSpec::from_assign(&task_assign, None) {
            Ok(spec) => spec,
            // A task this worker can't read won't read the next time either: the trigger's
            // failure, counted and shown as its error, not a placement to try again.
            Err(error) => {
                let _ = to_master.send(stopped(TRIGGER_TASK_UNREADABLE, error.to_string()));
                return;
            }
        };
        if let Some(detail) = self.code_mismatch(&task_assign) {
            let _ = to_master.send(stopped(TRIGGER_NOT_PLACED, detail));
            return;
        }
        // A service its function calls not ready here: not placed, as its code missing is
        // (agy's review of M5.3j: a task's refusal, kept in one place for every caller).
        if let Some(detail) = self.services_refusal(&spec.task) {
            let _ = to_master.send(stopped(TRIGGER_NOT_PLACED, detail));
            return;
        }
        let sink = self.trigger_sink(&instance_id, batches(&spec.task));
        let start = schedr_model::runner::TriggerStart {
            after: assign.after.clone(),
        };
        spec.trigger = Some((start, sink));
        let send = self.api_send();
        spec.api = Some(ApiCaller::of_trigger(&instance_id, &assign.dag_id, send));
        spec.stand_in_secrets();
        let plan = match self.plan(&mut spec, &task_assign) {
            Ok(plan) => plan,
            Err(NotRun::Rejected { detail, .. }) => {
                let _ = to_master.send(stopped(TRIGGER_NOT_PLACED, detail));
                return;
            }
            Err(NotRun::Failed { kind, message }) => {
                let _ = to_master.send(stopped(&kind, message));
                return;
            }
        };
        self.remember_code(&task_assign, &spec);
        let (stop, stops) = Stops::new();
        let trigger = RunningTrigger::new(assign.dag_id.clone(), stop, assign.failures);
        self.track_trigger(instance_id.clone(), trigger);
        let executor = self.executor.clone();
        let ended = self.done_tx.clone();
        tokio::spawn(async move {
            let spawned: Spawned = Arc::new(|_, _| {});
            let finished = executor
                .run(spec, plan, stops, spawned, Box::new(|_| {}))
                .await;
            let _ = ended.send(Done::Trigger(TriggerDone::Ended {
                instance_id,
                finished: Box::new(finished),
            }));
        });
    }

    /// Where a trigger's words go: to [`Self::trigger_done`].
    pub(super) fn trigger_sink(
        &self,
        instance_id: &TriggerInstanceId,
        batched: bool,
    ) -> crate::watchers::EventSink {
        let done = self.done_tx.clone();
        let found = instance_id.to_owned();
        let poke_done = self.done_tx.clone();
        let poked = instance_id.to_owned();
        crate::watchers::EventSink {
            batched,
            found: Arc::new(move |event| {
                let (stored, answer) = tokio::sync::oneshot::channel();
                let _ = done.send(Done::Trigger(TriggerDone::Found {
                    instance_id: found.clone(),
                    event,
                    stored,
                }));
                answer
            }),
            poked: Arc::new(move |error| {
                let _ = poke_done.send(Done::Trigger(TriggerDone::Poked {
                    instance_id: poked.clone(),
                    error,
                }));
            }),
        }
    }

    /// What a trigger did reaches the master.
    pub(super) fn trigger_done(&mut self, done: TriggerDone, to_master: Option<&ToMaster>) {
        match done {
            TriggerDone::Found {
                instance_id,
                event,
                stored,
            } => self.trigger_found(instance_id, event, stored, to_master),
            TriggerDone::Poked { instance_id, error } => {
                self.trigger_poked(&instance_id, error, to_master);
            }
            TriggerDone::Ended {
                instance_id,
                finished,
            } => self.trigger_ended(&instance_id, &finished, to_master),
        }
    }

    /// A trigger found something: on to the master; what it hasn't said it has is sent again
    /// on a new stream.
    pub(super) fn trigger_found(
        &mut self,
        instance_id: TriggerInstanceId,
        event: crate::watchers::FoundEvent,
        stored: tokio::sync::oneshot::Sender<()>,
        to_master: Option<&ToMaster>,
    ) {
        let Some(trigger) = self.triggers.get_mut(&instance_id) else {
            return;
        };
        trigger.next_seq += 1;
        let message = pb::TriggerEvent {
            dag_id: trigger.dag_id.clone(),
            instance_id: instance_id.into_string(),
            seq: trigger.next_seq,
            key: event.key,
            data_json: serde_json::to_vec(&event.data).unwrap_or_default(),
            at: event.at.map(proto_time),
        };
        trigger
            .unstored
            .insert(trigger.next_seq, (message.clone(), stored));
        if let Some(to_master) = to_master {
            let _ = to_master.send(wrap(worker_message::Message::TriggerEvent(message)));
        }
    }

    /// A poke's call ended: told at once when that changes things, with a heartbeat otherwise.
    pub(super) fn trigger_poked(
        &mut self,
        instance_id: &TriggerInstanceId,
        error: Option<String>,
        to_master: Option<&ToMaster>,
    ) {
        let Some(trigger) = self.triggers.get_mut(instance_id) else {
            return;
        };
        let changed = trigger.poke.error != error;
        trigger.poke.failures = if error.is_some() {
            trigger.poke.failures.saturating_add(1)
        } else {
            0
        };
        trigger.poke.error = error;
        trigger.poke.at = Some(Timestamp::now());
        trigger.poke.unsent = true;
        if changed && let Some(to_master) = to_master {
            let report = poke_report(instance_id, trigger);
            let _ = to_master.send(wrap(worker_message::Message::TriggerPoked(report)));
            trigger.poke.unsent = false;
        }
    }

    /// The pokes' reports not sent yet, for the next heartbeat (M5.2f), as many as fit in
    /// `budget` bytes (at least one); the rest stay for the next.
    pub(super) fn poke_reports(&mut self, budget: usize) -> Vec<pb::TriggerPoked> {
        // From the one after the last taken, round to it again.
        let cursor = self.poke_cursor.take();
        let mut unsent: Vec<(&TriggerInstanceId, &mut RunningTrigger)> = self
            .triggers
            .iter_mut()
            .filter(|(_, t)| t.poke.unsent)
            .collect();
        let ids: Vec<&str> = unsent.iter().map(|(id, _)| id.as_str()).collect();
        let after = start_after(&ids, cursor.as_ref().map(TriggerInstanceId::as_str));
        unsent.rotate_left(after);
        let reports: Vec<pb::TriggerPoked> = unsent
            .iter()
            .map(|(instance_id, trigger)| poke_report(instance_id, trigger))
            .collect();
        // Each one's size in the heartbeat: the field's tag and length too.
        let sizes: Vec<usize> = reports
            .iter()
            .map(|r| prost::Message::encoded_len(r).saturating_add(8))
            .collect();
        let taken = within_budget(&sizes, budget);
        let order: Vec<&str> = unsent.iter().map(|(id, _)| id.as_str()).collect();
        let next = cursor_after(&order, &taken)
            .map(TriggerInstanceId::new)
            .or(cursor);
        let mut sent = Vec::new();
        for (((_, trigger), report), take) in unsent.into_iter().zip(reports).zip(taken) {
            if take {
                trigger.poke.unsent = false;
                sent.push(report);
            }
        }
        self.poke_cursor = next;
        sent
    }

    /// A trigger started here: kept while it runs, its log written though no journal record
    /// names it (B272).
    pub(super) fn track_trigger(
        &mut self,
        instance_id: TriggerInstanceId,
        trigger: RunningTrigger,
    ) {
        self.settings.setup.live_logs.add(instance_id.as_str());
        self.triggers.insert(instance_id, trigger);
    }

    /// A trigger ended: its slot and its code are free. A master that doesn't hear it learns
    /// from the next registration, which no longer lists it.
    pub(super) fn trigger_ended(
        &mut self,
        instance_id: &TriggerInstanceId,
        finished: &pb::Finished,
        to_master: Option<&ToMaster>,
    ) {
        let code = self.release_code(instance_id.as_str());
        self.collect_code();
        let Some(trigger) = self.triggers.remove(instance_id) else {
            return;
        };
        self.settings.setup.live_logs.remove(instance_id.as_str());
        let mut stopped = trigger_stopped(trigger.dag_id, instance_id.to_owned(), finished);
        if trigger.cut_off && finished.error_kind.is_empty() {
            // Stopped for the master's silence, not failing (Grok's review of M5.2k): a master
            // that still holds it would count a strike and back off. Its host dying stays one.
            stopped.error_kind.clear();
            stopped.message.clear();
        }
        stopped.returned_event = trigger.next_seq > 0;
        if let Some(code) = code {
            stopped.code_hash = code;
        }
        match to_master {
            Some(to_master) => {
                let _ = to_master.send(wrap(worker_message::Message::TriggerStopped(stopped)));
            }
            None => {
                self.triggers_ended.insert(instance_id.to_owned(), stopped);
            }
        }
    }

    /// What it found that the master hasn't said it has: a new session sends it again.
    pub(super) fn unstored_events(&self) -> impl Iterator<Item = pb::WorkerMessage> {
        self.triggers
            .values()
            .flat_map(|trigger| trigger.unstored.values())
            .map(|(event, _)| wrap(worker_message::Message::TriggerEvent(event.clone())))
    }

    pub(super) fn free_watcher_slots(&self) -> u32 {
        if self.drain.is_some() {
            return 0;
        }
        self.settings
            .watcher_slots
            .saturating_sub(u32::try_from(self.wait_steps.len()).unwrap_or(u32::MAX))
            .saturating_sub(u32::try_from(self.triggers.len()).unwrap_or(u32::MAX))
            .saturating_sub(
                u32::try_from(self.starting.values().filter(|s| s.wait_step).count())
                    .unwrap_or(u32::MAX),
            )
    }
}
