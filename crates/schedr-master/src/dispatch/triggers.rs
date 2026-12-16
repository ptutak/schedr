//! Trigger placement: which worker holds each trigger, and when one is released.

use super::*;
use schedr_model::{DagId, TriggerInstanceId, WorkerId};

/// The next moment the trigger loop's release rule may let a run go (decision note 52), on the
/// monotonic clock (master time is never compared with the wall's: `crate::clock`), shared by
/// the core that sets it and the round's tick that wakes the loop then.
#[derive(Clone, Debug, Default)]
pub struct TriggerReleaseAt(
    pub(super) std::sync::Arc<std::sync::Mutex<Option<tokio::time::Instant>>>,
);

impl TriggerReleaseAt {
    /// Sets it (`None`: nothing held, nothing to wake for).
    pub fn set(&self, at: Option<tokio::time::Instant>) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = at;
    }

    /// The moment, if any.
    #[must_use]
    pub fn get(&self) -> Option<tokio::time::Instant> {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether it has come.
    #[must_use]
    pub fn has_come(&self) -> bool {
        self.get()
            .is_some_and(|at| at <= tokio::time::Instant::now())
    }
}

impl Dispatcher {
    /// Forgets `worker_id`'s refusals of triggers: it is gone, or another incarnation.
    pub(super) fn forget_trigger_refusals_of(&mut self, worker_id: &WorkerId) {
        self.trigger_refusals.retain(|_, by| {
            by.remove(worker_id);
            !by.is_empty()
        });
    }

    /// The worker to run a DAG's trigger: as a wait step's, on a watcher slot, which it takes.
    /// Gives the assignment and the code it was picked for; `None` when no worker has a free one,
    /// or the root's current code isn't known yet (a parse on its way after a restart).
    pub fn place_trigger(
        &mut self,
        active: &schedr_db::runs::ActiveDag,
        instance: &TriggerInstanceId,
        (after, failures): (Option<String>, u32),
        now: Timestamp,
    ) -> Option<(Outgoing, String)> {
        let dag = &active.dag;
        let schedr_model::Trigger::Event { task, .. } = &dag.trigger else {
            return None;
        };
        // Not where it was refused while that stands: with no one else, it waits unplaced, no
        // failure of its own (agy's review of M5.3j). Read first: `needs` borrows the rest.
        let refused = self
            .trigger_refusals
            .get(&dag.id)
            .cloned()
            .unwrap_or_default();
        let needs = Needs {
            wait_step: true,
            // A trigger's function calls services too (decision 536).
            services: &task.settings.services,
            ..self.needs(dag, &task.settings.queue, "")
        };
        let root = &dag.location.root;
        self.current_code.get(root)?;
        // Not forgotten when picked (agy's fifth review of M5.3j: two refusers forgetting each
        // other took turns, a third never tried): kept until it has run on a worker
        // ([`Self::trigger_ran`]), or every worker that could take it has refused it, when the
        // round of them starts again.
        let worker_id = if let Some(worker_id) = self.workers.pick(needs, &refused) {
            worker_id.to_owned()
        } else {
            let worker_id = self.workers.pick(needs, &BTreeSet::new())?.to_owned();
            self.trigger_refusals.remove(&dag.id);
            worker_id
        };
        let code = self
            .workers
            .get(worker_id.as_str())?
            .roots
            .get(root)?
            .clone();
        let message = pb::AssignTrigger {
            instance_id: instance.as_str().to_owned(),
            dag_id: dag.id.to_string(),
            task_json: serde_json::to_vec(&as_sent(task)).unwrap_or_default(),
            dag_file: Some(pb::DagFileRef {
                root: root.clone(),
                path: dag.location.path.clone(),
            }),
            expected_code_hash: code.clone(),
            after,
            failures,
            cancel_grace_ms: u64::try_from(self.trigger_cancel_grace.as_millis())
                .unwrap_or(u64::MAX),
            connections_json: match self.registry(root) {
                Some(registry) if !task.connections.is_empty() => {
                    serde_json::to_vec(&registry.only(&task.connections)).unwrap_or_default()
                }
                _ => Vec::new(),
            },
        };
        self.workers.reserve_trigger(&worker_id, instance, now);
        let outgoing = Outgoing {
            worker_id,
            message: pb::MasterMessage {
                message: Some(pb::master_message::Message::AssignTrigger(message)),
                clock: None,
            },
            stream: None,
        };
        Some((outgoing, code))
    }

    /// A worker: what the trigger pass asks of the one running a trigger.
    #[must_use]
    pub fn worker(&self, id: &str) -> Option<&crate::workers::Worker> {
        self.workers.get(id)
    }

    /// The workers tried last for DAG `dag_id`'s trigger (tests).
    #[cfg(test)]
    pub(crate) fn trigger_refusers(&self, dag_id: &DagId) -> Option<&BTreeSet<WorkerId>> {
        self.trigger_refusals.get(dag_id)
    }

    /// DAG `dag_id`'s trigger ran on a worker (it stopped there for another reason than a
    /// refusal): the workers that refused it before are tried as any other again.
    pub fn trigger_ran(&mut self, dag_id: &DagId) {
        self.trigger_refusals.remove(dag_id);
    }

    /// A worker wouldn't run DAG `dag_id`'s trigger: tried last when it is placed again
    /// (agy's reviews of M5.3j, the user's A); its wait is in the database.
    pub fn trigger_not_placed(&mut self, dag_id: &DagId, worker_id: &WorkerId) {
        self.trigger_refusals
            .entry(dag_id.to_owned())
            .or_default()
            .insert(worker_id.to_owned());
    }

    /// A trigger keeps its watcher slot on the worker that came back with it.
    pub fn trigger_kept(
        &mut self,
        worker: &WorkerId,
        instance: &TriggerInstanceId,
        now: Timestamp,
    ) {
        self.workers.reserve_trigger(worker, instance, now);
    }

    /// Sets the triggers' watcher slots to what the database holds ([`Workers::set_triggers`]);
    /// a slot freed wakes the trigger loop (another trigger may start there).
    pub fn set_triggers(&mut self, held: &BTreeMap<WorkerId, BTreeSet<TriggerInstanceId>>) {
        if self.workers.set_triggers(held) {
            self.trigger_wake.notify_one();
        }
    }

    /// A trigger gave up its watcher slot: the trigger loop looks (another may start there).
    pub fn trigger_released(&mut self, instance: &TriggerInstanceId) {
        self.workers.release(instance.as_str());
        self.trigger_wake.notify_one();
    }

    /// What the trigger loop waits on besides writes: told when a trigger's state changes in
    /// memory only.
    #[must_use]
    pub fn trigger_wake(&self) -> std::sync::Arc<tokio::sync::Notify> {
        self.trigger_wake.clone()
    }

    /// The trigger loop's next release moment, shared with the round's tick.
    #[must_use]
    pub fn trigger_release_at(&self) -> TriggerReleaseAt {
        self.trigger_release_at.clone()
    }

    /// Stores the next moment the release rule may let a trigger run go (`None`: none held).
    pub fn set_trigger_release_at(&self, at: Option<tokio::time::Instant>) {
        self.trigger_release_at.set(at);
    }
}
