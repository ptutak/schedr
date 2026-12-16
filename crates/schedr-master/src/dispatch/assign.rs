//! The round's prepare and assign parts: what is read for them, which worker each ready task
//! goes to, what waits and why, and the assignment sent.

use super::*;
use schedr_model::{AttemptId, DagId, Handed, RunId, TaskId, TaskInstanceId, WorkerId};

/// An assignment picked, before its claim is stored (decision 482).
#[derive(Debug)]
pub(super) struct Pick {
    pub(super) worker_id: WorkerId,
    pub(super) attempt_id: AttemptId,
}

/// The reason shown for a ready task a round didn't reach (decision 481).
pub(super) fn pending_reason(most: usize) -> String {
    format!("pending: waiting for a round with room (a round assigns at most {most})")
}

/// What a round's assignments read once, for all their ready tasks, instead of once a task at
/// each visit (decision 482): neither changes while the round assigns (an assignment adds an
/// attempt not started; only rounds switch wait steps off or on).
#[derive(Debug, Default)]
pub(super) struct RoundReads {
    /// The wait steps switched off now, by DAG and task.
    pub(super) switched_off: BTreeMap<(DagId, TaskId), schedr_db::strikes::WaitStepStrikes>,
    /// Each ready wait step's first start (`None`: never started).
    pub(super) first_starts: BTreeMap<TaskInstanceId, Option<Timestamp>>,
}

impl RoundReads {
    pub(super) async fn read(
        db: &Database,
        ready: &[ReadyInstance],
    ) -> Result<Self, DispatchError> {
        let waits: Vec<&TaskInstanceId> = ready
            .iter()
            .filter(|r| {
                r.dag
                    .task(&r.task_id)
                    .is_some_and(|t| matches!(t.kind, schedr_model::TaskKind::Sensor { .. }))
            })
            .map(|r| &r.instance_id)
            .collect();
        if waits.is_empty() {
            return Ok(Self::default());
        }
        let switched_off = db
            .switched_off_wait_steps()
            .await?
            .into_iter()
            .map(|s| ((s.dag_id.clone(), s.task_id.clone()), s))
            .collect();
        let started = db.first_starts(&waits).await?;
        let first_starts = waits
            .into_iter()
            .map(|id| (id.clone(), started.get(id).copied()))
            .collect();
        Ok(Self {
            switched_off,
            first_starts,
        })
    }
}

/// What a round's assign part reads from the database alone, before it takes the core lock
/// (M5.2cA, decision 501): the ready tasks, the wait steps' reads, and the upstream outcomes and
/// outputs of a round's worth of ready tasks. Under the lock only what the batch decides is
/// checked again: the DAGs held and their current versions (read there: a conflict or a lower
/// limit stored meanwhile holds), the slots and limits in memory, then the claim, `WHERE state = 'queued'`, refusing a task anything changed meanwhile (a
/// refused one gives its slot back).
#[derive(Debug)]
pub struct AssignReads {
    pub(super) ready: Vec<ReadyInstance>,
    pub(super) round_reads: RoundReads,
    pub(super) upstream: mapping::Upstream,
}

impl AssignReads {
    /// Reads them at `now`, the upstream of the first `most` ready tasks (a round assigns at
    /// most that many: one picked past them is read under the lock, as before).
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn read(db: &Database, now: Timestamp, most: usize) -> Result<Self, DispatchError> {
        let ready = db.ready_instances(now).await?;
        if ready.is_empty() {
            return Ok(Self {
                ready,
                round_reads: RoundReads::default(),
                upstream: mapping::Upstream::default(),
            });
        }
        let wanted: BTreeSet<(RunId, TaskId)> = ready
            .iter()
            .take(most)
            .filter_map(|one| Some((one, one.dag.task(&one.task_id)?)))
            .flat_map(|(one, task)| {
                mapping::upstream_wanted(task)
                    .into_iter()
                    .map(|upstream| (one.run_id.clone(), upstream))
            })
            .collect();
        // Read at once, each on its own connection: none needs another's answer (M5.2cB4).
        let (round_reads, upstream) = Box::pin(async {
            tokio::try_join!(Box::pin(RoundReads::read(db, &ready)), async {
                Ok(Box::pin(mapping::Upstream::read(db, wanted)).await?)
            },)
        })
        .await?;
        Ok(Self {
            ready,
            round_reads,
            upstream,
        })
    }
}

/// An extension task's extension and version, which its worker must offer (decision 527).
pub(super) fn extension_of(task: &schedr_model::Task) -> Option<(&str, &str)> {
    match &task.kind {
        schedr_model::TaskKind::Extension { name, version, .. } => {
            Some((name.as_str(), version.as_str()))
        }
        _ => None,
    }
}

/// What a step's assignments count as they go.
/// Waiting reasons found and not written yet, each `(instance ID, reason, its timeline line)`.
#[derive(Debug, Default)]
pub(crate) struct Waits(
    pub(super) Vec<(TaskInstanceId, String, schedr_db::timeline::TimelineLine)>,
);

impl Waits {
    /// `instance` waits for `reason` now, a change: kept with its timeline line, both stored by
    /// [`Dispatcher::store_waits`] (M5.3k; agy's reviews: every place that finds a reason, its line
    /// only once the reason is written).
    pub(crate) fn add(&mut self, instance: &ReadyInstance, reason: String, now: Timestamp) {
        let line = if reason.starts_with("waiting") {
            reason.clone()
        } else {
            format!("waiting: {reason}")
        };
        let task = (&instance.run_id, &instance.task_id, instance.map_index);
        let line = crate::timeline::of_task(task, Level::Warning, line, now);
        self.0.push((instance.instance_id.clone(), reason, line));
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    /// The `(instance ID, reason)` pairs to write.
    pub(super) fn pairs(&self) -> Vec<(TaskInstanceId, String)> {
        self.0
            .iter()
            .map(|(instance, reason, _)| (instance.clone(), reason.clone()))
            .collect()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[derive(Debug, Default)]
pub(super) struct Tally {
    /// Tasks left waiting, by why.
    pub(super) waiting: BTreeMap<&'static str, i64>,
    /// Assignments made (at most [`ASSIGNMENTS_PER_ROUND`]).
    pub(super) assigned: usize,
    /// Waiting reasons to write, `(instance ID, reason)`: at most [`REASONS_PER_ROUND`],
    /// written together at the step's end.
    pub(super) reasons: Waits,
    /// Extension tasks no worker offered for the unoffered wait, to make `unschedulable` with
    /// their reason (decisions 527 and 529), written with the reasons.
    pub(super) unoffered: Waits,
    /// Each DAG version's tasks by ID (their places in its list), made once a step: a ready
    /// task is looked up, not searched for (B148).
    pub(super) places: HashMap<String, HashMap<TaskId, usize>>,
}

impl Tally {
    /// `id` in `dag`, the version `version_id`, by its index (made on its first use).
    pub(super) fn task_in<'d>(
        &mut self,
        version_id: &str,
        dag: &'d Dag,
        id: &TaskId,
    ) -> Option<&'d Task> {
        if !self.places.contains_key(version_id) {
            let places = dag
                .tasks
                .iter()
                .enumerate()
                .map(|(i, t)| (t.id.clone(), i))
                .collect();
            self.places.insert(version_id.to_owned(), places);
        }
        self.places[version_id].get(id).map(|&i| &dag.tasks[i])
    }
}

/// A task's code missing on workers.
#[derive(Debug, Clone)]
pub(super) struct CodeMissing {
    pub(super) since: Timestamp,
    pub(super) by: BTreeMap<WorkerId, String>,
    /// Those of `by` whose refusal was a service not ready (DN29), not code: the service it
    /// named (an extension task's, or one a Python task calls: decision 536; none, unnamed) and
    /// how many times it had become ready on that worker when it refused (DN37). Each worker's
    /// own: another's refusal changes nothing of it (agy's review of M5.3j).
    pub(super) service: BTreeMap<WorkerId, (Option<String>, u64)>,
}

/// A task's root, queue and parse's schedr version: what [`Dispatcher::needs`] reads.
#[derive(Debug, Clone)]
pub(super) struct Wants {
    pub(super) root: String,
    pub(super) queue: String,
    pub(super) parse_version: String,
    /// An extension task's extension and version (decision 527).
    pub(super) extension: Option<crate::workers::ExtensionRef>,
    /// The services it calls (decision 536).
    pub(super) services: Vec<schedr_model::task::ServiceUse>,
}

/// `task` as an assignment carries it: without what it maps over (B119: a literal list sent with
/// each instance, its square in all); the instance's element comes in its inputs (`$expand`).
/// A protocol timestamp as a time, if it is one.
#[must_use]
pub(crate) fn time_of(time: &prost_types::Timestamp) -> Option<Timestamp> {
    Timestamp::new(time.seconds, time.nanos).ok()
}

/// Why `message` can't go to a worker that takes at most `limit` bytes, if it can't: a run
/// handed to a `wait_for=` function rides in it (decision 353; Grok's and Codex's reviews).
pub(crate) fn too_big_to_send(message: &pb::MasterMessage, limit: usize) -> Option<String> {
    // Unstamped yet: the clock `deliver` adds counts too, at its largest.
    let stamp = message.clock.is_none().then_some(pb::MasterClock {
        timeline: u64::MAX,
        master_ms: i64::MIN,
        heard_sequence: u64::MAX,
        wall_ms: i64::MIN,
        lease_epoch: i64::MIN,
        sequence: u64::MAX,
    });
    let size = prost::Message::encoded_len(message)
        + stamp.map_or(0, |clock| {
            prost::encoding::message::encoded_len(CLOCK_FIELD, &clock)
        });
    (size > limit).then(|| {
        format!(
            "its assignment, with the run it is given, is {size} bytes, over the {limit} a \
             worker takes ([grpc] max_message_size)"
        )
    })
}

pub(super) fn inputs_too_large() -> AttemptEnd {
    AttemptEnd {
        error_kind: Some(INPUTS_TOO_LARGE.to_owned()),
        ..AttemptEnd::by_master(AttemptStatus::Failed)
    }
}

/// The outcomes of the upstream tasks the task uses (`""` for a skipped one), for
/// `AssignTask`: `.on(...)` references and `.outcome` read them.
pub(super) async fn upstream_outcomes(
    db: &Database,
    dag: &schedr_model::Dag,
    run_id: &RunId,
    task_id: &TaskId,
    read: Option<&mapping::Upstream>,
) -> Result<BTreeMap<String, String>, DispatchError> {
    let Some(task) = dag.task(task_id) else {
        return Ok(BTreeMap::new());
    };
    let used: BTreeSet<&TaskId> = task
        .references()
        .into_iter()
        .filter_map(Reference::upstream_task)
        .collect();
    if used.is_empty() {
        return Ok(BTreeMap::new());
    }
    let wanted: Vec<&TaskId> = used.into_iter().collect();
    let outcomes = match read.filter(|read| read.covers(run_id, &wanted)) {
        Some(read) => read.outcomes(run_id, &wanted),
        None => db.upstream_outcomes(run_id, &wanted).await?,
    };
    Ok(outcomes
        .into_iter()
        .map(|(task, outcome)| (task.to_string(), outcome.unwrap_or_default()))
        .collect())
}

/// Whether a task waits for another DAG's run before anything runs it: a `wait_for` node, or an
/// `@sensor(wait_for=...)` (decision 353).
/// Whether a task is a `TriggerDagOperator`, which the master carries out (decision 361).
pub(super) const fn starts_a_run(task: &schedr_model::Task) -> bool {
    matches!(task.kind, TaskKind::TriggerDag { .. })
}

/// Whether a task is a `Parcel` node, which the master carries out (decision 549).
pub(super) const fn sends_a_parcel(task: &schedr_model::Task) -> bool {
    matches!(task.kind, TaskKind::Parcel { .. })
}

pub(super) fn waits_for_a_run(task: &schedr_model::Task) -> bool {
    // A task with `parcels=` too: its first attempt waits for them (decision 549).
    task.parcels.is_some()
        || matches!(
            task.kind,
            TaskKind::WaitFor { .. }
                | TaskKind::WaitForEvent { .. }
                | TaskKind::WaitForParcels { .. }
                | TaskKind::Sensor {
                    wait_for: Some(_),
                    ..
                }
        )
}

/// Whether a run found (or its task) has ended, whatever its state: an `@sensor(wait_for=...)`
/// is called for any (`missing`: the run ended without the task).
pub(super) fn run_ended(state: &str) -> bool {
    matches!(
        state,
        "success" | "failed" | "upstream_failed" | "skipped" | "cancelled" | "missing"
    )
}

/// What the run found says (the newest planned for the moment, or the first to end): its ID
/// when it succeeded, `Failed` when it ended otherwise, nothing while it hasn't ended or none
/// is there.
pub(super) fn decide(found: Option<&OtherRun>) -> Option<WaitEnd> {
    let run = found?;
    match run.state.as_str() {
        "success" => Some(WaitEnd::Ran {
            run_id: run.run_id.clone(),
        }),
        "failed" | "upstream_failed" | "skipped" | "cancelled" => Some(WaitEnd::Failed {
            state: run.state.clone(),
            run_id: run.run_id.clone(),
        }),
        _ => None,
    }
}

impl Dispatcher {
    /// Forgets every refusal of `worker_id`, and its new code: it is gone.
    pub(super) fn forget_refusals_of(&mut self, worker_id: &WorkerId) {
        self.code_missing.retain(|_, missing| {
            missing.by.remove(worker_id);
            missing.service.remove(worker_id);
            !missing.by.is_empty()
        });
        self.rejections.retain(|_, by| {
            by.remove(worker_id);
            !by.is_empty()
        });
        self.forget_trigger_refusals_of(worker_id);
        self.new_code.remove(worker_id);
        self.prune_wants();
    }

    /// The refusals a worker's state now answers (B284, B285): `(instance, worker)`. A
    /// "service not ready" refusal once the worker's service has become ready since (its count
    /// past the refusal's); a "code missing" one once the worker has new code. Never one of a worker that refused
    /// the task for itself: it won't run it whatever comes back.
    pub(super) fn answered_refusals(&self) -> Vec<(TaskInstanceId, WorkerId)> {
        let mut answered = Vec::new();
        for (instance, missing) in &self.code_missing {
            let excluded = self.rejections.get(instance);
            for worker in missing.by.keys() {
                if excluded.is_some_and(|r| r.contains_key(worker)) {
                    continue;
                }
                let able = match missing.service.get(worker) {
                    Some((Some(extension), refused)) => {
                        self.workers
                            .service_ready_since(worker.as_str(), extension, *refused)
                    }
                    Some((None, _)) => false,
                    None => self.new_code.contains(worker),
                };
                if able {
                    answered.push((instance.clone(), worker.clone()));
                }
            }
        }
        // A worker with new code that never refused a task (not eligible then, on older code:
        // agy's review, B287) and may run it now: the task is queued again for it, whether its
        // refusals were for code or workers' own. Only a worker eligible for it, as assignment
        // reads it: serving its queue, not drained, at its root's code.
        for worker in &self.new_code {
            for (instance, wants) in &self.wants {
                let refused = self
                    .code_missing
                    .get(instance)
                    .is_some_and(|m| m.by.contains_key(worker))
                    || self
                        .rejections
                        .get(instance)
                        .is_some_and(|r| r.contains_key(worker));
                if !refused && self.eligible_for(worker, wants) {
                    answered.push((instance.clone(), worker.clone()));
                }
            }
        }
        answered
    }

    /// Whether `worker` is eligible now for a task that `wants` (as assignment reads it).
    pub(super) fn eligible_for(&self, worker: &WorkerId, wants: &Wants) -> bool {
        let current = self.current_code.get(&wants.root);
        let needs = Needs {
            extension: wants
                .extension
                .as_ref()
                .map(|e| (e.name.as_str(), e.version.as_str())),
            services: &wants.services,
            queue: &wants.queue,
            code: current.map(|(hashes, _)| (wants.root.as_str(), hashes)),
            version: wants
                .parse_version
                .parse::<SchedrVersion>()
                .ok()
                .max(current.and_then(|(_, version)| *version)),
            wait_step: false,
            may_queue: false,
        };
        self.workers.eligible(needs).any(|w| w.id == worker)
    }

    /// The round's part for workers able again (B284, B285): the refusals their state answers
    /// are forgotten, and those tasks, if `unschedulable`, queued again, their code wait
    /// starting over. Memory changes only once the queue is written (agy's review: a failed
    /// write would have forgotten them for good, the task left `unschedulable`).
    pub(super) async fn able_again(&mut self, now: Timestamp) -> Result<(), DispatchError> {
        let master_now = (self.steady)(now);
        let prune_due = self
            .refusals_pruned
            .is_none_or(|at| master_now.duration_since(at) >= SignedDuration::from_mins(1));
        if self.refusals_dirty || prune_due {
            self.drop_refusals_not_waiting().await?;
            self.refusals_pruned = Some(master_now);
        }
        if !self.refusals_dirty {
            return Ok(());
        }
        let answered = self.answered_refusals();
        if answered.is_empty() {
            self.new_code.clear();
            self.refusals_dirty = false;
            self.prune_wants();
            return Ok(());
        }
        let again: Vec<TaskInstanceId> = answered
            .iter()
            .map(|(instance, _)| instance.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        self.db.requeue_unschedulable_of(&again, now).await?;
        for (instance, worker) in &answered {
            if let Some(missing) = self.code_missing.get_mut(instance) {
                missing.by.remove(worker);
                missing.service.remove(worker);
            }
        }
        for instance in &again {
            if let Some(missing) = self.code_missing.get_mut(instance) {
                missing.since = (self.steady)(now);
                if missing.by.is_empty() {
                    self.code_missing.remove(instance);
                }
            }
        }
        self.new_code.clear();
        self.refusals_dirty = false;
        self.prune_wants();
        Ok(())
    }

    /// Drops the refusals of tasks in a final state or gone (cancelled, failed, their DAG
    /// removed: B286), read from the database before memory changes. A moved cleanup's
    /// (`cleaning_up`) and one being assigned keep theirs.
    pub(super) async fn drop_refusals_not_waiting(&mut self) -> Result<(), DispatchError> {
        let tracked: Vec<TaskInstanceId> = self
            .code_missing
            .keys()
            .chain(self.rejections.keys())
            .chain(self.wants.keys())
            .chain(self.unoffered_since.keys())
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if tracked.is_empty() {
            return Ok(());
        }
        let waiting = self.db.not_final(&tracked).await?;
        self.code_missing
            .retain(|instance, _| waiting.contains(instance));
        self.rejections
            .retain(|instance, _| waiting.contains(instance));
        self.wants.retain(|instance, _| waiting.contains(instance));
        // A cancelled or removed task's wait goes too (agy's review of M5.3d, as B286).
        self.unoffered_since
            .retain(|instance, _| waiting.contains(instance));
        Ok(())
    }

    /// How many task instances have refusals or needs kept (B286's test).
    #[cfg(test)]
    pub(crate) fn refusals_kept(&self) -> usize {
        self.code_missing
            .keys()
            .chain(self.rejections.keys())
            .chain(self.wants.keys())
            .chain(self.unoffered_since.keys())
            .collect::<BTreeSet<_>>()
            .len()
    }

    /// Drops what a task needs once it has no refusals left.
    pub(super) fn prune_wants(&mut self) {
        let (missing, rejections) = (&self.code_missing, &self.rejections);
        self.wants.retain(|instance, _| {
            missing.contains_key(instance) || rejections.contains_key(instance)
        });
    }

    /// A round's first part of the dispatcher's: runs prepared, due retries queued.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn prepare(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        outgoing.append(&mut self.stops);
        // A wait step whose turn failed after its park (B330): unparked first, so this round's
        // read finds it (one read before the round's lock finds it a round later). Taking the
        // lead, every parked one: which turns failed isn't known.
        match &self.unpark {
            Unpark::All => self.db.unpark_all_waits().await?,
            Unpark::These(ids) if !ids.is_empty() => {
                let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
                self.db.unpark_waits(&ids).await?;
            }
            Unpark::These(_) => {}
        }
        self.unpark = Unpark::These(BTreeSet::new());
        // Only a group's own writes are read back by (M4B.3); a round's aren't kept.
        self.witnesses.clear();
        self.take_back_found(in_round, now).await?;
        self.able_again(now).await?;
        self.execution.prepare_runs(in_round, now).await?;
        self.execution.queue_due_retries(in_round, now).await?;
        Ok(())
    }

    /// A round's assignments ([`Self::assign_into`]), the mapped lists read afresh: a worker's
    /// turn may have run since the round's last part (decision 469).
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn assign_round(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        self.resolved.clear();
        self.assign_into(in_round, now, outgoing).await
    }

    /// Assigns ready tasks to workers with free slots.
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn assign(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, DispatchError> {
        let mut outgoing = Vec::new();
        self.assign_into(in_round, now, &mut outgoing).await?;
        Ok(outgoing)
    }

    /// As [`Self::assign`], into `outgoing`: all of the step's assignments, or, after a failure,
    /// none (nothing of them stored either).
    ///
    /// # Errors
    ///
    /// [`DispatchError`] if the database fails.
    pub async fn assign_into(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        let read = self.assign_reads.take();
        let assigned = self.assign_reading(in_round, now, read, outgoing).await;
        // Read for these assignments only: a later round, or a turn, reads afresh.
        self.round_reads = None;
        self.read_upstream = None;
        assigned
    }

    /// [`Self::assign_into`], [`RoundReads`] read once its ready tasks are known.
    pub(super) async fn assign_reading(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        read: Option<AssignReads>,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        self.set_aside.retain(|_, until| *until > now);
        self.fail_waiting_users(in_round, now).await?;
        // The stops of a step a timeout failed go now, not a round later.
        outgoing.append(&mut self.stops);
        self.assign_cleanups(now, outgoing).await?;
        self.wind_down_removed(in_round, now, outgoing).await?;
        // Read before the core lock, or now (M5.2cA).
        let read = match read {
            Some(read) => read,
            None => AssignReads::read(&self.db, now, self.rounds.assignments).await?,
        };
        let AssignReads {
            ready,
            round_reads,
            upstream,
        } = read;
        // The DAGs held read under the lock, not before it (Codex's review of M5.2c): an ID
        // conflict a parse upload stored meanwhile holds its tasks this round. Nothing ready
        // (an idle round), nothing read. With them, in the same statement, the DAGs' current
        // versions, under the lock too: one a parse upload stored meanwhile holds its limits
        // this round (Codex's review of M5.2c); nothing between here and their use below writes
        // a DAG's row.
        let (held, versions) = if ready.is_empty() {
            (BTreeMap::new(), Vec::new())
        } else {
            self.db.held_and_versions().await?
        };
        let ready = self.unless_held(ready, &held, now).await?;
        let (waits, ready): (Vec<ReadyInstance>, Vec<ReadyInstance>) = ready
            .into_iter()
            .filter(|r| !self.set_aside.contains_key(&r.instance_id))
            .partition(|r| r.dag.task(&r.task_id).is_some_and(waits_for_a_run));
        // Held Parcels whose run ended read or returned first, so a wait this round takes what
        // came back (decision 549): only runs that ended, nothing moving any more (decision note
        // 120; B332, decision note 117); the rest is the retention job's full pass.
        self.db
            .settle_parcels(
                self.parcels.max_returns,
                self.parcels.settle_batch,
                schedr_db::parcels::holds::Settling::Due,
            )
            .await?;
        let (chained, ready): (Vec<ReadyInstance>, Vec<ReadyInstance>) = ready
            .into_iter()
            .partition(|r| r.dag.task(&r.task_id).is_some_and(starts_a_run));
        self.chained_into(in_round, now, &chained, outgoing).await?;
        let (sending, mut ready): (Vec<ReadyInstance>, Vec<ReadyInstance>) = ready
            .into_iter()
            .partition(|r| r.dag.task(&r.task_id).is_some_and(sends_a_parcel));
        self.parcels_into(in_round, now, &sending, outgoing).await?;
        self.handing.clear();
        // The `@sensor(wait_for=...)`s whose run has come are assigned with the others.
        ready.extend(self.wait_for_runs(in_round, now, &waits).await?);
        // Nothing ready (an idle round): no transaction, nothing to keep.
        if ready.is_empty() {
            self.metrics.set_waiting(&[]);
            return Ok(());
        }
        self.round_reads = Some(round_reads);
        self.read_upstream = Some(upstream);
        self.read_limits(versions.into_iter().collect()).await?;
        // The step's assignments are one transaction: stored together, with one lease check
        // and one commit (T2, 2.10b). What they changed in memory (the slots reserved) and the
        // messages built for them go with a rollback.
        let (workers, active, built) = (self.workers.clone(), self.active.clone(), outgoing.len());
        let db = self.db.clone();
        let together =
            Box::pin(db.atomically(self.assign_each(in_round, now, &ready, outgoing))).await;
        let Err(error) = together else {
            // Counted once stored (a step redone one at a time would count them twice).
            self.count_assignments(outgoing.len() - built);
            return Ok(());
        };
        // A commit cut off may have stored them all (they are one transaction): one of its new
        // attempts there means it did, and its messages go; none, or no answer, means it
        // didn't (taken back; a stored one is taken back once the worker's echo shows it
        // unstarted, B240).
        if matches!(error, DispatchError::Db(DbError::CommitUnknown))
            && self.stored(&outgoing[built..]).await
        {
            self.count_assignments(outgoing.len() - built);
            return Ok(());
        }
        self.workers = workers;
        self.active = active;
        if error.commit_unknown() {
            // Read back as not stored, or not read back at all.
            self.recount();
        }
        outgoing.truncate(built);
        if !task_specific(&error) {
            return Err(error);
        }
        // One task may fail every time (its data won't read, the database refuses it): one at
        // a time, the others go on and it is set aside, instead of every round failing on it.
        if matches!(error, DispatchError::Redo) {
            tracing::debug!("an assignment of the round's batch ended: assigning one at a time");
        } else {
            tracing::warn!(%error, "a round's assignments failed together: assigning one at a time");
        }
        self.assign_one_by_one(in_round, now, &ready, outgoing)
            .await
    }

    /// Cancels what the runs of removed DAGs haven't started (B192): each run whole or not at
    /// all, so a run that fails is found again the next round, never left with its tasks
    /// ended and itself running (Codex's review).
    pub(super) async fn wind_down_removed(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        let runs = self.db.removed_dags_runs().await?;
        if runs.is_empty() {
            return Ok(());
        }
        let open = self.db.open_attempts(None).await?;
        for run_id in runs {
            // One run that can't be wound down holds no other assignment up.
            let wound = Box::pin(
                self.db
                    .atomically(self.execution.wind_down(in_round, &run_id, now)),
            )
            .await;
            let stopped = match wound {
                Ok(_) => self.cancel_unstarted(in_round, &run_id, &open, now).await,
                Err(error) => Err(error.into()),
            };
            match stopped {
                Ok(stops) => outgoing.extend(stops),
                Err(error) => {
                    tracing::warn!(%run_id, %error, "a removed DAG's run not wound down yet");
                }
            }
        }
        Ok(())
    }

    /// A removed DAG's assignments of `run_id` that haven't started (no `Started` stored or
    /// waiting) are cancelled as a task cancel is (Codex's review of B192): the worker is told
    /// not to start them. Resources' cleanups and moved cleanups go on.
    pub(super) async fn cancel_unstarted(
        &mut self,
        in_round: &InRound,
        run_id: &RunId,
        open: &[schedr_db::attempts::StoredAttempt],
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, DispatchError> {
        let Some(run) = self.db.run_tasks(run_id).await? else {
            return Ok(Vec::new());
        };
        let mut stops = Vec::new();
        for attempt in open.iter().filter(|a| a.run_id == run_id) {
            let unstarted = !attempt.started
                && !attempt.moving
                && !self.arrivals.start_waiting(&attempt.hold())
                && run.dag.resource_of_cleanup(&attempt.task_id).is_none();
            let instance = run
                .instances
                .iter()
                .find(|i| i.task_id == attempt.task_id && i.map_index == attempt.map_index);
            let running = instance.is_some_and(|i| {
                i.state == schedr_model::TaskInstanceState::Running && !run.cancels(i)
            });
            if unstarted && running {
                let key = (&attempt.task_id, Some(attempt.map_index));
                stops.extend(self.cancel_task(in_round, run_id, key, now).await?.1);
            }
        }
        Ok(stops)
    }

    /// The ready tasks but those of a held DAG (its resources' cleanups still run): a removed
    /// DAG's are left out, [`Self::wind_down_removed`] cancelling them (B192); a DAG in an ID
    /// conflict's wait until it is resolved (B193, decision 107).
    pub(super) async fn unless_held(
        &mut self,
        ready: Vec<ReadyInstance>,
        held: &BTreeMap<String, bool>,
        now: Timestamp,
    ) -> Result<Vec<ReadyInstance>, DispatchError> {
        if ready.is_empty() {
            return Ok(ready);
        }
        let mut free = Vec::with_capacity(ready.len());
        let mut reasons = Waits::default();
        for instance in ready {
            let cleanup = instance
                .dag
                .resource_of_cleanup(&instance.task_id)
                .is_some();
            match held.get(instance.dag.id.as_str()) {
                Some(true) if !cleanup => {}
                Some(false) if !cleanup => {
                    if instance.queued_reason.as_deref() != Some(DAG_IN_CONFLICT) {
                        reasons.add(&instance, DAG_IN_CONFLICT.to_owned(), now);
                    }
                }
                _ => free.push(instance),
            }
        }
        if !reasons.is_empty() {
            self.store_waits(&reasons, now).await?;
        }
        Ok(free)
    }

    /// Fails each resource's user `unschedulable` for longer than the resource's
    /// `unschedulable_timeout` (the shortest, when it uses several), so the cleanup can run
    /// (decision 273).
    pub(super) async fn fail_waiting_users(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        for waiting in self.db.unschedulable_instances().await? {
            let Some(limit) = waiting
                .dag
                .resources
                .iter()
                .filter(|r| r.users.contains(&waiting.task_id))
                .filter_map(|r| r.unschedulable_timeout_ms)
                .min()
            else {
                continue;
            };
            let limit = SignedDuration::from_millis(i64::try_from(limit).unwrap_or(i64::MAX));
            if waiting.since.checked_add(limit).unwrap_or(Timestamp::MAX) > now {
                continue;
            }
            let reason = format!(
                "no worker within {limit:#}: it uses a resource whose `unschedulable_timeout` \
                 ran out"
            );
            // One transaction: the task's end and the run's, and the stops sent with them.
            self.whole(async |me| {
                let (_, stops) = me
                    .execution
                    .fail_unschedulable(
                        in_round,
                        &waiting.run_id,
                        (&waiting.task_id, waiting.map_index),
                        reason,
                        now,
                    )
                    .await?;
                me.stop(&waiting.run_id, &stops).await
            })
            .await?;
        }
        Ok(())
    }

    /// The `wait_for` steps queued (decision 353): no worker takes them; each round each is
    /// ended once the run it waits for (or its task) has, or its `max_wait` ran out, and
    /// otherwise says what it waits for.
    pub(super) async fn wait_for_runs(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        waits: &[ReadyInstance],
    ) -> Result<Vec<ReadyInstance>, DispatchError> {
        let mut reasons = Waits::default();
        let mut handed = Vec::new();
        for waiting in waits {
            // Its park commits before its look (decision 487: a post meanwhile wakes it); a
            // write after it failing leaves it parked, so it is unparked next round (B330, agy's
            // second review of M5.5d2: one transaction for both hid the park from a wake).
            match self.wait_turn(in_round, now, waiting, &mut reasons).await {
                Ok(true) => handed.push(waiting.clone()),
                Ok(false) => {}
                Err(error) => {
                    if let Unpark::These(ids) = &mut self.unpark {
                        ids.insert(waiting.instance_id.as_str().to_owned());
                    }
                    return Err(error);
                }
            }
        }
        if !reasons.is_empty() {
            self.store_waits(&reasons, now).await?;
        }
        Ok(handed)
    }

    /// One `wait_for` step's turn of a round (see [`Self::wait_for_runs`]): whether it is to be
    /// assigned (a sensor or task handed what it waited for).
    pub(super) async fn wait_turn(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        waiting: &ReadyInstance,
        reasons: &mut Waits,
    ) -> Result<bool, DispatchError> {
        if let Some(parcels) = waiting
            .dag
            .task(&waiting.task_id)
            .and_then(|t| t.parcels.as_ref())
        {
            let parcels = parcels.clone();
            if self
                .task_parcels(in_round, waiting, &parcels, now, reasons)
                .await?
            {
                return Ok(true);
            }
            return Ok(false);
        }
        let (run_of, max_wait_ms) = match waiting.dag.task(&waiting.task_id).map(|t| &t.kind) {
            Some(TaskKind::WaitFor {
                run_of,
                max_wait_ms,
            }) => (run_of, max_wait_ms),
            Some(TaskKind::WaitForEvent { event, max_wait_ms }) => {
                self.wait_for_event(in_round, waiting, event, *max_wait_ms, now, reasons)
                    .await?;
                return Ok(false);
            }
            Some(TaskKind::WaitForParcels {
                reader,
                max_wait_ms,
            }) => {
                self.wait_for_parcels(in_round, waiting, reader, *max_wait_ms, now, reasons)
                    .await?;
                return Ok(false);
            }
            Some(TaskKind::Sensor {
                wait_for: Some(wait_for),
                max_wait_ms,
                ..
            }) => {
                if self
                    .sensor_run(in_round, waiting, wait_for, *max_wait_ms, now, reasons)
                    .await?
                {
                    return Ok(true);
                }
                return Ok(false);
            }
            _ => return Ok(false),
        };
        let Some(since) = self.db.ready_since(&waiting.instance_id).await? else {
            return Ok(false);
        };
        let deadline = self.deadline(since, *max_wait_ms);
        // Parked before the look (decision 487): looked at again at its deadline, or when a
        // run or task of that DAG ends.
        self.db
            .park_wait(
                &waiting.instance_id,
                deadline,
                (Some(run_of.dag.as_str()), None),
            )
            .await?;
        let found = self
            .matching_run(run_of, waiting.planned_for, since, None, deadline)
            .await?;
        let ended = match decide(found.as_ref()) {
            Some(ended) => ended,
            None if now >= deadline => WaitEnd::TimedOut,
            None => {
                let reason = self.wait_reason(run_of).await?;
                if waiting.queued_reason.as_deref() != Some(reason.as_str()) {
                    reasons.add(waiting, reason, now);
                }
                return Ok(false);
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
        Ok(false)
    }

    /// An `@sensor(wait_for=...)` queued (decision 353): once a matching run has ended (one its
    /// function hasn't said `NOT_YET` to), it is to be assigned with that run, which is recorded;
    /// past its `max_wait` it ends `TimedOut` here; else it says what it waits for. Returns
    /// whether it is to be assigned.
    pub(super) async fn sensor_run(
        &mut self,
        in_round: &InRound,
        waiting: &ReadyInstance,
        wait_for: &SensorWaitFor,
        max_wait_ms: Option<u64>,
        now: Timestamp,
        reasons: &mut Waits,
    ) -> Result<bool, DispatchError> {
        let Some(wait) = self
            .db
            .sensor_wait(&waiting.instance_id, now, schedr_db::run_of::WaitBy::Turn)
            .await?
        else {
            return Ok(false);
        };
        let deadline = self.deadline(wait.since, max_wait_ms);
        if let Some(reader) = &wait_for.parcels {
            return self
                .sensor_parcels(in_round, waiting, reader, &wait, (deadline, now), reasons)
                .await;
        }
        let run_of = match wait_for.source() {
            Some(WaitSource::RunOf(run_of)) => run_of,
            Some(WaitSource::Event(event)) => {
                return self
                    .sensor_event(in_round, waiting, event, &wait, (deadline, now), reasons)
                    .await;
            }
            None => return Ok(false),
        };
        // Parked before the look (decision 487), as a `wait_for` node is.
        self.db
            .park_wait(
                &waiting.instance_id,
                deadline,
                (Some(run_of.dag.as_str()), None),
            )
            .await?;
        // A retry gets the run it was handed, unless its function said `NOT_YET` to it: the
        // data a call failed on isn't swapped for a newer run's (decision 353).
        let again = wait
            .handed
            .clone()
            .filter(|(handed, _)| wait.waited.as_ref().is_none_or(|(seen, _)| seen != handed));
        let found = match again {
            Some((Handed::Run(run), at)) => Some((run, at)),
            // A sensor's `wait_for` is its run's DAG version's: nothing else is handed here.
            Some((Handed::Event(_) | Handed::Parcel(_), _)) | None => self
                .matching_run(
                    run_of,
                    waiting.planned_for,
                    wait.since,
                    seen_run(wait.waited.as_ref()),
                    deadline,
                )
                .await?
                .filter(|run| run_ended(&run.state))
                .map(|run| (run.run_id, run.ended_at.unwrap_or(now))),
        };
        if let Some((run_id, ended)) = found
            && let Some(mut result) = self.db.run_result(&run_id, run_of.task.as_ref()).await?
        {
            // Another DAG's output, as anyone reading it through the API sees it (decision
            // 131; Grok's review of M4.11d2): secret fields and passwords masked.
            if let Some(output) = result.get_mut("output") {
                schedr_config::masked::mask_data(output);
            }
            self.db
                .hand_item(&waiting.instance_id, &Handed::Run(run_id), ended)
                .await?;
            self.handing.insert(waiting.instance_id.clone(), result);
            return Ok(true);
        }
        if now >= deadline {
            // One transaction: the attempt's end and the step's, or neither.
            self.whole(async |me| me.time_out(in_round, waiting, now).await)
                .await?;
            return Ok(false);
        }
        let reason = self.wait_reason(run_of).await?;
        if waiting.queued_reason.as_deref() != Some(reason.as_str()) {
            reasons.add(waiting, reason, now);
        }
        Ok(false)
    }

    /// When a wait waiting `since` with `max_wait_ms` (else `[sensors] default_max_wait`) times
    /// out.
    pub(super) fn deadline(&self, since: Timestamp, max_wait_ms: Option<u64>) -> Timestamp {
        let max_wait = max_wait_ms.map_or(self.sensor_max_wait, Duration::from_millis);
        SignedDuration::try_from(max_wait)
            .ok()
            .and_then(|wait| since.checked_add(wait).ok())
            .unwrap_or(Timestamp::MAX)
    }

    /// The run of `run_of` a wait planned for `planned_for`, waiting `since`, matches (decision
    /// 353): with `lag` the newest planned for that moment, else the first to end since then;
    /// after `seen` (one its function said `NOT_YET` to), a later one. A run that ended after
    /// `deadline` still runs as far as the wait knows, though seen only now (a round late, a
    /// master restarting).
    pub(super) async fn matching_run(
        &self,
        run_of: &RunOf,
        planned_for: Timestamp,
        since: Timestamp,
        seen: Option<(&RunId, Timestamp)>,
        deadline: Timestamp,
    ) -> Result<Option<OtherRun>, DispatchError> {
        // A lag past the times there are matches no run: the step waits out its time.
        let matching = match (run_of.lag_ms, seen) {
            (Some(lag), _) => planned_for
                .checked_sub(SignedDuration::from_millis(lag))
                .ok()
                .map(Matching::PlannedFor),
            (None, Some((run, at))) => Some(Matching::EndedAfterRun(at, run.clone())),
            (None, None) => Some(Matching::EndedAfter(since)),
        };
        let task = run_of.task.as_ref();
        let Some(matching) = matching else {
            return Ok(None);
        };
        let found = self.db.runs_of(&run_of.dag, task, matching).await?;
        Ok(found
            .into_iter()
            .next()
            // With `lag`, the one said NOT_YET to stays the newest until a newer one comes.
            .filter(|run| seen.is_none_or(|(seen, _)| run.run_id != seen))
            .map(|mut run| {
                if run.ended_at.is_some_and(|at| at > deadline) {
                    "running".clone_into(&mut run.state);
                }
                run
            }))
    }

    /// What a `wait_for` step says it waits for; that its DAG isn't loaded, if it isn't (it may
    /// come from a folder that loads later, decision 353).
    pub(super) async fn wait_reason(&self, run_of: &RunOf) -> Result<String, DispatchError> {
        let what = match &run_of.task {
            Some(task) => format!("task `{task}` of a run of `{}`", run_of.dag),
            None => format!("a run of `{}`", run_of.dag),
        };
        let loaded = self
            .db
            .stored_dag(&run_of.dag)
            .await?
            .is_some_and(|d| d.current.is_some());
        Ok(if loaded {
            format!("waiting for {what}")
        } else {
            format!("waiting for {what}; no DAG `{}` is loaded", run_of.dag)
        })
    }

    /// Reads what the concurrency limits need: the open attempts, once (the master's first
    /// round with tasks ready; then kept in memory); each DAG's current version, `versions`, is
    /// read with the ready tasks.
    pub(super) async fn read_limits(
        &mut self,
        versions: BTreeMap<DagId, String>,
    ) -> Result<(), DispatchError> {
        if !self.active.is_loaded() {
            self.active.load(self.db.active_attempts().await?);
        }
        self.current_versions = versions;
        Ok(())
    }

    /// The DAG version whose limits across runs hold for `ready`: its DAG's current one, or
    /// its run's own if the DAG has none now (removed, in conflict) or it can't be read.
    /// With its version's ID.
    pub(super) async fn current_dag(
        &self,
        ready: &ReadyInstance,
    ) -> Result<(Arc<Dag>, String), DispatchError> {
        let own = || Ok((Arc::clone(&ready.dag), ready.version_id.clone()));
        let Some(current) = self.current_versions.get(&ready.dag.id) else {
            return own();
        };
        if *current == ready.version_id {
            return own();
        }
        match self.db.dag_version(current).await {
            Ok(dag) => Ok((dag, current.clone())),
            Err(error) if error.is_data_fault() => {
                tracing::warn!(
                    %error,
                    dag_id = %ready.dag.id,
                    "the DAG's current version doesn't read: its run's own limits hold"
                );
                own()
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Whether one of `ready`'s concurrency limits is reached: then it waits, counted and its
    /// reason written (at most so many a round, as for the other reasons).
    pub(super) async fn held_back(
        &self,
        ready: &ReadyInstance,
        task: &Task,
        tally: &mut Tally,
        now: Timestamp,
    ) -> Result<bool, DispatchError> {
        if ready.dag.resource_of_cleanup(&ready.task_id).is_some() {
            // A resource's cleanup isn't held by any limit (decision 225); it needs a slot.
            return Ok(false);
        }
        let (current, current_id) = self.current_dag(ready).await?;
        let in_current = if current_id == ready.version_id {
            Some(task)
        } else {
            tally.task_in(&current_id, &current, &ready.task_id)
        };
        let Some(reached) = self.active.reached_with(
            (&current, &ready.dag),
            (in_current, Some(task)),
            &ready.run_id,
            &ready.task_id,
        ) else {
            return Ok(false);
        };
        *tally.waiting.entry(reached.name).or_default() += 1;
        let reason = reached.reason();
        if ready.queued_reason.as_deref() != Some(reason.as_str())
            && tally.reasons.len() < self.rounds.waiting_reasons
        {
            tally.reasons.add(ready, reason, now);
        }
        Ok(true)
    }

    /// Makes `waits`' tasks unschedulable (no worker offers their extension), then notes their
    /// lines (agy's third review of M5.3k: the change had none).
    pub(super) async fn store_unoffered(
        &self,
        waits: &Waits,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        self.db.set_unoffered(&waits.pairs(), now).await?;
        for (_, _, line) in &waits.0 {
            self.db.note(line.clone());
        }
        Ok(())
    }

    /// Writes `waits`' reasons, then notes their lines: after the write that makes them true,
    /// in its transaction when there is one.
    pub(super) async fn store_waits(
        &self,
        waits: &Waits,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        self.db.set_queued_reasons(&waits.pairs(), now).await?;
        for (_, _, line) in &waits.0 {
            self.db.note(line.clone());
        }
        Ok(())
    }

    /// Counts `made` assignments, once stored.
    pub(super) fn count_assignments(&self, made: usize) {
        self.metrics
            .assignments
            .inc_by(u64::try_from(made).unwrap_or(u64::MAX));
    }

    /// Whether the attempt of the first assignment in `built` is stored, after a commit whose
    /// outcome is unknown (see [`read_back`]; `false` if it can't be told).
    pub(super) async fn stored(&self, built: &[Outgoing]) -> bool {
        let Some(attempt_id) = built.iter().find_map(|o| match &o.message.message {
            Some(pb::master_message::Message::AssignTask(assign)) => Some(&assign.attempt_id),
            _ => None,
        }) else {
            return false;
        };
        self.read_back
            .stored(|| async {
                let hold = HoldId::parse(attempt_id);
                matches!(self.db.attempt(hold.attempt()).await, Ok(Some(_)))
            })
            .await
    }

    /// The `ready` tasks assigned each in a transaction of its own; one whose assignment fails
    /// on its own is set aside for [`SET_ASIDE`], with a warning. An error that isn't one
    /// task's (the database gone, the lease lost), or every task failing, is the step's.
    pub(super) async fn assign_one_by_one(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        ready: &[ReadyInstance],
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        let mut tally = Tally::default();
        let (mut failed, mut made) = (Vec::new(), 0);
        for (n, one) in ready.iter().enumerate() {
            // The round's cap holds here too (Grok's review of M5.1c1): the rest as in a batch.
            if tally.assigned >= self.rounds.assignments {
                let db = self.db.clone();
                let rest = Box::pin(db.atomically(self.past_the_cap(
                    in_round,
                    now,
                    &ready[n..],
                    &mut tally,
                )));
                if let Err(error) = rest.await {
                    tracing::warn!(%error, "the tasks past the round's cap not gone through");
                }
                break;
            }
            let (workers, active, built) =
                (self.workers.clone(), self.active.clone(), outgoing.len());
            let counted = tally.assigned;
            let db = self.db.clone();
            let assigned =
                Box::pin(db.atomically(self.assign_one(in_round, now, one, outgoing, &mut tally)))
                    .await;
            let Err(error) = assigned else {
                made += outgoing.len() - built;
                self.count_assignments(outgoing.len() - built);
                continue;
            };
            self.workers = workers;
            self.active = active;
            tally.assigned = counted;
            if error.commit_unknown() {
                // The rest of the round counts what is stored.
                self.recount();
                let versions = self.db.active_dag_versions().await?.into_iter().collect();
                self.read_limits(versions).await?;
            }
            outgoing.truncate(built);
            if !task_specific(&error) {
                return Err(error);
            }
            failed.push((one, error));
        }
        // Every one that tried failed (more than one, none assigned): the database's trouble,
        // not theirs. Those that only waited for a slot don't count.
        if made == 0 && failed.len() > 1 {
            return Err(failed.swap_remove(0).1);
        }
        for (one, error) in failed {
            let until = now.checked_add(self.set_aside_for).unwrap_or(now);
            tracing::warn!(
                %error,
                run_id = %one.run_id,
                task_id = %one.task_id,
                %until,
                "a task's assignment failed on its own: set aside, the others go on"
            );
            self.set_aside.insert(one.instance_id.clone(), until);
        }
        // Its own transaction: shown only, and the assignments are stored already.
        let db = self.db.clone();
        let written = Box::pin(db.atomically(self.store_waits(&tally.reasons, now))).await;
        if let Err(error) = written {
            tracing::warn!(%error, "waiting reasons not written");
        }
        // Not shown only: the instances' state. Not written, each is due again at once (agy's
        // review of M5.3d: its wait started over).
        let unoffered = Box::pin(db.atomically(self.store_unoffered(&tally.unoffered, now))).await;
        if let Err(error) = unoffered {
            tracing::warn!(%error, "unoffered extension tasks not made unschedulable");
            for (instance_id, _, _) in &tally.unoffered.0 {
                self.unoffered_since
                    .insert(instance_id.clone(), Timestamp::UNIX_EPOCH);
            }
        }
        let waiting: Vec<(&'static str, i64)> = tally.waiting.into_iter().collect();
        self.metrics.set_waiting(&waiting);
        Ok(())
    }

    /// Assigns the `ready` tasks to workers with free slots, each assignment's message into
    /// `outgoing` once it is stored (in [`Self::assign_into`]'s transaction).
    pub(super) async fn assign_each(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        ready: &[ReadyInstance],
        outgoing: &mut Vec<Outgoing>,
    ) -> Result<(), DispatchError> {
        let mut tally = Tally::default();
        // Picked one by one (each sees the slots and limits the ones before it took), claimed
        // together, then each one's message built (decision 482).
        let mut picks = Vec::new();
        for (n, one) in ready.iter().enumerate() {
            if tally.assigned >= self.rounds.assignments {
                self.past_the_cap(in_round, now, &ready[n..], &mut tally)
                    .await?;
                break;
            }
            if let Some(pick) = self.pick_one(in_round, now, one, &mut tally).await? {
                picks.push((one, pick));
            }
        }
        let claims: Vec<(&TaskInstanceId, &WorkerId, &AttemptId)> = picks
            .iter()
            .map(|(one, pick)| (&one.instance_id, &pick.worker_id, &pick.attempt_id))
            .collect();
        let tries = if claims.is_empty() {
            BTreeMap::new()
        } else {
            self.db.claim_attempts(&claims, now).await?
        };
        let in_batch = picks.len() > 1;
        // The batch's upstream outcomes and outputs in one statement, not two or three a task
        // (M5.2a): each task's inputs and outcomes are built from it.
        let wanted: BTreeSet<(RunId, TaskId)> = picks
            .iter()
            .filter_map(|(one, _)| Some((one, one.dag.task(&one.task_id)?)))
            .flat_map(|(one, task)| {
                mapping::upstream_wanted(task)
                    .into_iter()
                    .map(|upstream| (one.run_id.clone(), upstream))
            })
            .collect();
        // Read before the lock when it covers the picks (M5.2cA); else now.
        let read = match self.read_upstream.take() {
            Some(read) if read.covers_all(&wanted) => read,
            _ => mapping::Upstream::read(&self.db, wanted).await?,
        };
        for (one, pick) in picks {
            let try_number = tries.get(&one.instance_id).copied();
            let built = (pick, try_number);
            self.build_one(
                (in_round, now),
                one,
                built,
                (in_batch, Some(&read)),
                outgoing,
                &mut tally,
            )
            .await?;
        }
        self.store_waits(&tally.reasons, now).await?;
        self.store_unoffered(&tally.unoffered, now).await?;
        let waiting: Vec<(&'static str, i64)> = tally.waiting.into_iter().collect();
        self.metrics.set_waiting(&waiting);
        Ok(())
    }

    /// The ready tasks a round reaches once it has made its assignments (decision 481): not
    /// gone through for their limits and workers, but counted as waiting for the next round and
    /// shown pending, the reason written with the others (in statements over many tasks). A
    /// wait step switched off or out of time still ends now: read once a round
    /// ([`RoundReads`]), that check costs a statement only for one that ends.
    pub(super) async fn past_the_cap(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        rest: &[ReadyInstance],
        tally: &mut Tally,
    ) -> Result<(), DispatchError> {
        let pending = pending_reason(self.rounds.assignments);
        // At most a statement's worth a round (Grok's review): a reason stays once written,
        // so a longer backlog shows pending over the next rounds.
        let mut shown = 0;
        for ready in rest {
            let dag = Arc::clone(&ready.dag);
            let Some(task) = tally.task_in(&ready.version_id, &dag, &ready.task_id) else {
                continue;
            };
            if self
                .ended_before_its_call(in_round, ready, task, now)
                .await?
            {
                continue;
            }
            *tally.waiting.entry("next_round").or_default() += 1;
            if ready.queued_reason.as_deref() != Some(pending.as_str())
                && shown < self.rounds.pending_reasons
            {
                shown += 1;
                tally.reasons.add(ready, pending.clone(), now);
            }
        }
        Ok(())
    }

    /// Assigns one ready task to a worker with a free slot, its message into `outgoing` once
    /// it is stored; or says why it waits.
    /// The run's parameters as JSON, for the task; empty for a DAG that takes none (the runner
    /// reads `{}`), so nothing is read.
    pub(super) async fn params_json(
        &self,
        ready: &ReadyInstance,
    ) -> Result<Vec<u8>, DispatchError> {
        if ready.dag.params.is_none() {
            return Ok(Vec::new());
        }
        Ok(self
            .db
            .run_params(&ready.run_id)
            .await?
            .map(|p| p.to_string().into_bytes())
            .unwrap_or_default())
    }

    pub(super) async fn assign_one(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        ready: &ReadyInstance,
        outgoing: &mut Vec<Outgoing>,
        tally: &mut Tally,
    ) -> Result<(), DispatchError> {
        let Some(pick) = self.pick_one(in_round, now, ready, tally).await? else {
            return Ok(());
        };
        let claim = [(&ready.instance_id, &pick.worker_id, &pick.attempt_id)];
        let tries = self.db.claim_attempts(&claim, now).await?;
        let try_number = tries.get(&ready.instance_id).copied();
        self.build_one(
            (in_round, now),
            ready,
            (pick, try_number),
            (false, None),
            outgoing,
            tally,
        )
        .await
    }

    /// The first part of an assignment (decision 482): whether `ready` goes this round, and to
    /// which worker, its slot and its place under the concurrency limits taken at once (so the
    /// next task picked sees them), under a new attempt ID; or why it waits.
    pub(super) async fn pick_one(
        &mut self,
        in_round: &InRound,
        now: Timestamp,
        ready: &ReadyInstance,
        tally: &mut Tally,
    ) -> Result<Option<Pick>, DispatchError> {
        let dag = Arc::clone(&ready.dag);
        let Some(task) = tally.task_in(&ready.version_id, &dag, &ready.task_id) else {
            return Ok(None);
        };
        if self
            .ended_before_its_call(in_round, ready, task, now)
            .await?
        {
            return Ok(None);
        }
        // Its concurrency limits first: a task over one waits for it, whatever the workers.
        if self.held_back(ready, task, tally, now).await? {
            return Ok(None);
        }
        let excluded: BTreeSet<WorkerId> = self
            .rejections
            .get(&ready.instance_id)
            .map(|r| r.keys().cloned().collect())
            .unwrap_or_default();
        let needs = self.needs_of(ready, task);
        // Workers that didn't have the code yet come last: the others are asked first.
        let mut without_code = excluded.clone();
        if let Some(missing) = self.code_missing.get(&ready.instance_id) {
            without_code.extend(missing.by.keys().cloned());
        }
        // A free slot anywhere before any queue (decision 509; Codex's review of M5.2e: the
        // workers with the code first, then the rest, each for a free slot, then for a queue).
        let free_only = Needs {
            may_queue: false,
            ..needs
        };
        let picked = self
            .workers
            .pick(free_only, &without_code)
            .or_else(|| self.workers.pick(free_only, &excluded))
            .or_else(|| {
                needs.may_queue.then(|| {
                    self.workers
                        .pick(needs, &without_code)
                        .or_else(|| self.workers.pick(needs, &excluded))
                })?
            });
        let Some(worker_id) = picked.cloned() else {
            let (why, reason) = self.why_waiting(needs, &excluded);
            *tally.waiting.entry(why).or_default() += 1;
            if why == UNOFFERED {
                let since = *self
                    .unoffered_since
                    .entry(ready.instance_id.clone())
                    .or_insert_with(|| (self.steady)(now));
                // At most so many a round, as the waiting reasons: the rest in the next ones
                // (agy's review of M5.3d).
                if (self.steady)(now).duration_since(since) >= self.unoffered_wait
                    && tally.unoffered.len() < self.rounds.waiting_reasons
                {
                    self.unoffered_since.remove(&ready.instance_id);
                    tally.unoffered.add(ready, reason, now);
                    return Ok(None);
                }
            } else {
                self.unoffered_since.remove(&ready.instance_id);
            }
            // At most so many a round: the rest in the next ones (B18).
            if ready.queued_reason.as_deref() != Some(reason.as_str())
                && tally.reasons.len() < self.rounds.waiting_reasons
            {
                tally.reasons.add(ready, reason, now);
            }
            return Ok(None);
        };
        self.unoffered_since.remove(&ready.instance_id);
        let attempt_id = AttemptId::new(uuid::Uuid::now_v7().to_string());
        self.take_slot(task, (&worker_id, &attempt_id), now);
        self.active.assigned(&attempt_id, ready);
        // Into a free slot, as a task given back must be: it may queue again later.
        self.withdrawn.remove(&ready.instance_id);
        tally.assigned += 1;
        Ok(Some(Pick {
            worker_id,
            attempt_id,
        }))
    }

    /// The last part of an assignment, once its claim is stored (`try_number`; `None`: the
    /// instance wasn't queued any more): its message built into `outgoing`, or the attempt
    /// ended for what the master finds (inputs that don't fit its arguments or are too large,
    /// a message too large to send). The slot and the limits' place [`Self::pick_one`] took are
    /// given back when it doesn't go.
    pub(super) async fn build_one(
        &mut self,
        (in_round, now): (&InRound, Timestamp),
        ready: &ReadyInstance,
        (pick, try_number): (Pick, Option<u32>),
        (in_batch, read): (bool, Option<&mapping::Upstream>),
        outgoing: &mut Vec<Outgoing>,
        tally: &mut Tally,
    ) -> Result<(), DispatchError> {
        let Pick {
            worker_id,
            attempt_id,
        } = pick;
        let dag = Arc::clone(&ready.dag);
        let (Some(try_number), Some(task)) = (
            try_number,
            tally.task_in(&ready.version_id, &dag, &ready.task_id),
        ) else {
            self.unpick(&attempt_id, tally);
            return Ok(());
        };
        let inputs = mapping::inputs_from(
            &self.db,
            &ready.dag,
            &ready.run_id,
            (task, ready.map_index),
            &mut self.resolved,
            read,
        )
        .await;
        let inputs = match inputs {
            Ok(inputs) => inputs,
            Err(InputsError::Db(error)) => return Err(error.into()),
            // Ending it may end its task or run, and so what the batch picked after it.
            Err(InputsError::NotArguments(_)) if in_batch => return Err(DispatchError::Redo),
            Err(InputsError::NotArguments(why)) => {
                self.unpick(&attempt_id, tally);
                let end = failed_by_master(INPUT_MISMATCH, "InputMismatch", &why);
                self.end_ready(in_round, ready, &attempt_id, end, now)
                    .await?;
                return Ok(());
            }
        };
        let inputs = serde_json::to_vec(&inputs).unwrap_or_else(|_| b"{}".to_vec());
        let outcomes =
            upstream_outcomes(&self.db, &ready.dag, &ready.run_id, &ready.task_id, read).await?;
        let params = self.params_json(ready).await?;
        if inputs.len() > MAX_INPUTS {
            if in_batch {
                return Err(DispatchError::Redo);
            }
            self.unpick(&attempt_id, tally);
            self.end(
                in_round,
                &attempt_id,
                &ready.run_id,
                (&ready.task_id, ready.map_index),
                inputs_too_large(),
                now,
            )
            .await?;
            return Ok(());
        }
        let mut message = self.assign_message(
            ready,
            &worker_id,
            &attempt_id,
            try_number,
            (inputs, outcomes, params),
        );
        self.add_event(ready, &mut message).await?;
        self.keep_deadline(ready, task, &mut message, now).await?;
        let fits = self
            .if_it_fits(in_round, ready, &attempt_id, (message, in_batch), now)
            .await?;
        let Some(message) = fits else {
            self.unpick(&attempt_id, tally);
            return Ok(());
        };
        self.note(crate::timeline::of_task(
            (&ready.run_id, &ready.task_id, ready.map_index),
            Level::Info,
            format!("given to {worker_id} (try {try_number})"),
            now,
        ));
        outgoing.push(Outgoing {
            worker_id,
            message,
            stream: None,
        });
        Ok(())
    }

    /// Gives back what [`Self::pick_one`] took for an assignment that doesn't go.
    pub(super) fn unpick(&mut self, attempt_id: &AttemptId, tally: &mut Tally) {
        self.workers.release(attempt_id.as_str());
        self.active.remove(attempt_id);
        tally.assigned = tally.assigned.saturating_sub(1);
    }

    pub(super) fn needs_of<'a>(
        &'a self,
        ready: &'a ReadyInstance,
        task: &'a schedr_model::Task,
    ) -> Needs<'a> {
        let wait_step = matches!(task.kind, schedr_model::TaskKind::Sensor { .. });
        Needs {
            wait_step,
            extension: extension_of(task),
            services: &task.settings.services,
            may_queue: !wait_step && !self.withdrawn.contains(&ready.instance_id),
            ..self.needs(&ready.dag, &task.settings.queue, &ready.parse_version)
        }
    }

    /// What is left of a wait step's `max_wait`, once it has started: it runs from its instance's
    /// first start, over retries and moves (decision 321). With it, that first start (for an
    /// `@sensor(wait_for=...)`, when it began to wait).
    pub(super) async fn time_left(
        &self,
        ready: &ReadyInstance,
        task: &schedr_model::Task,
        now: Timestamp,
    ) -> Result<Option<(u64, Timestamp)>, DispatchError> {
        let schedr_model::TaskKind::Sensor {
            max_wait_ms,
            wait_for,
            ..
        } = &task.kind
        else {
            return Ok(None);
        };
        // An `@sensor(wait_for=...)`'s runs from when it began to wait, over its calls (353).
        let first = if wait_for.is_some() {
            self.db
                .sensor_wait(&ready.instance_id, now, schedr_db::run_of::WaitBy::Claimed)
                .await?
                .map(|wait| wait.since)
        } else if let Some(first) = self
            .round_reads
            .as_ref()
            .and_then(|reads| reads.first_starts.get(&ready.instance_id))
        {
            *first
        } else {
            self.db.first_start(&ready.instance_id).await?
        };
        let Some(first) = first else {
            return Ok(None);
        };
        let max_wait_ms = *max_wait_ms;
        let max_wait = max_wait_ms
            .unwrap_or_else(|| u64::try_from(self.sensor_max_wait.as_millis()).unwrap_or(u64::MAX));
        let gone = now.duration_since(first).as_millis().max(0);
        Ok(Some((
            max_wait.saturating_sub(u64::try_from(gone).unwrap_or(u64::MAX)),
            first,
        )))
    }

    /// Ends a wait step whose time ran out while it waited to run again: it would only time out,
    /// and no worker has to be free for that, or its function called past its time. Returns
    /// whether it did.
    pub(super) async fn timed_out_waiting(
        &mut self,
        in_round: &InRound,
        ready: &ReadyInstance,
        task: &schedr_model::Task,
        now: Timestamp,
    ) -> Result<bool, DispatchError> {
        if self
            .time_left(ready, task, now)
            .await?
            .map(|(left, _)| left)
            != Some(0)
        {
            return Ok(false);
        }
        self.time_out(in_round, ready, now).await?;
        Ok(true)
    }

    /// Ends a wait step `TimedOut` by the master, no worker hearing of it.
    pub(super) async fn time_out(
        &mut self,
        in_round: &InRound,
        ready: &ReadyInstance,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        let Some((attempt_id, _)) = self
            .db
            .assign_attempt(&ready.instance_id, &WorkerId::new(String::new()), now)
            .await?
        else {
            return Ok(());
        };
        if let Some(attempt) = self.db.attempt(&attempt_id).await? {
            let end = AttemptEnd::by_master(AttemptStatus::Success);
            let result = AttemptResult {
                output: Some(serde_json::json!({})),
                outcome: Some(TIMED_OUT_OUTCOME.to_owned()),
                ..by_master(AttemptStatus::Success)
            };
            self.record(in_round, &attempt, &end, &result, now).await?;
        }
        Ok(())
    }

    /// The message of an attempt just assigned, if it is within what a worker takes; over, the
    /// attempt ends and it never leaves (Codex's review of M4.11d2: a wait step's handed run
    /// rides in it).
    pub(super) async fn if_it_fits(
        &mut self,
        in_round: &InRound,
        ready: &ReadyInstance,
        attempt_id: &AttemptId,
        (assign, in_batch): (pb::AssignTask, bool),
        now: Timestamp,
    ) -> Result<Option<pb::MasterMessage>, DispatchError> {
        let mut message = pb::MasterMessage {
            message: Some(pb::master_message::Message::AssignTask(assign)),
            clock: None,
        };
        // Inputs under the inline limit can still take the whole message over what a worker
        // takes, with the task, its params and connections (B157): then they go separately.
        if too_big_to_send(&message, self.max_message_size).is_some()
            && let Some(pb::master_message::Message::AssignTask(assign)) = &mut message.message
            && !assign.inputs_external
        {
            assign.inputs_json = Vec::new();
            assign.inputs_external = true;
        }
        let Some(why) = too_big_to_send(&message, self.max_message_size) else {
            return Ok(Some(message));
        };
        if in_batch {
            // Ending it may end its task or run, and so what the batch picked after it.
            return Err(DispatchError::Redo);
        }
        self.handing.remove(&ready.instance_id);
        let end = failed_by_master(INPUTS_TOO_LARGE, "InputsTooLarge", &why);
        self.end_ready(in_round, ready, attempt_id, end, now)
            .await?;
        Ok(None)
    }

    /// Takes the slot its kind of task runs on.
    pub(super) fn take_slot(
        &mut self,
        task: &schedr_model::Task,
        (worker, attempt): (&WorkerId, &AttemptId),
        now: Timestamp,
    ) {
        match task.kind {
            schedr_model::TaskKind::Sensor { mode, .. } => {
                let poke = mode == schedr_model::SensorMode::Poke;
                self.workers.reserve_wait_step(worker, attempt, poke, now);
            }
            _ => self.workers.reserve(worker, attempt, now),
        }
    }

    /// A wait step's `max_wait` runs from its instance's first start, over retries and moves
    /// (decision 321): what it gets is what is left.
    pub(super) async fn keep_deadline(
        &self,
        ready: &ReadyInstance,
        task: &schedr_model::Task,
        message: &mut pb::AssignTask,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        let handed = self.handing.get(&ready.instance_id);
        let (left, first) = self.time_left(ready, task, now).await?.unzip();
        if left.is_none() && handed.is_none() {
            return Ok(());
        }
        let mut task = task.clone();
        // A task's `parcels=` (decision 549): what its reader took, to its parameter; a
        // script's on its assignment, read by `schedr-ctx parcels list`.
        if let (Some(parcels), Some(value)) = (&task.parcels, handed) {
            match &mut task.kind {
                schedr_model::TaskKind::Python { arguments, .. } => {
                    arguments.insert(
                        parcels.param.clone(),
                        schedr_model::value::Value::Literal(value.clone()),
                    );
                }
                schedr_model::TaskKind::Script { .. } => {
                    message.parcels_json = serde_json::to_vec(value).unwrap_or_default();
                }
                _ => {}
            }
        }
        if let schedr_model::TaskKind::Sensor {
            max_wait_ms,
            wait_for,
            arguments,
            ..
        } = &mut task.kind
        {
            if left.is_some() {
                *max_wait_ms = left;
            }
            // Tried again: `delay` (a plain `@sensor`) counts from its first try's start.
            if wait_for.is_none() {
                message.first_started = first.map(proto_time);
            }
            if handed.is_some() {
                let least = u64::try_from(self.handed_call_min.as_millis()).unwrap_or(u64::MAX);
                *max_wait_ms = Some(max_wait_ms.unwrap_or(least).max(least));
            }
            // The run it waited for, as its function's first argument (decision 353).
            if let (Some(wait_for), Some(run)) = (wait_for, handed) {
                arguments.insert(
                    wait_for.param.clone(),
                    schedr_model::value::Value::Literal(run.clone()),
                );
            }
        }
        message.task_json = serde_json::to_vec(&as_sent(&task)).unwrap_or_default();
        Ok(())
    }

    /// Ends an attempt just assigned, without its worker having heard of it.
    pub(super) async fn end_ready(
        &mut self,
        in_round: &InRound,
        ready: &ReadyInstance,
        attempt_id: &AttemptId,
        end: AttemptEnd,
        now: Timestamp,
    ) -> Result<(), DispatchError> {
        let instance = (&ready.task_id, ready.map_index);
        self.end(in_round, attempt_id, &ready.run_id, instance, end, now)
            .await?;
        Ok(())
    }

    /// Why a wait step about to start can't, if it is switched off; on new code it is on again,
    /// with one chance (decision 338).
    pub(super) async fn switched_off(
        &self,
        ready: &ReadyInstance,
    ) -> Result<Option<String>, DispatchError> {
        let (dag, task) = (&ready.dag.id, &ready.task_id);
        if !self.is_switched_off(&ready.dag, task).await? {
            return Ok(None);
        }
        Ok(Some(format!(
            "this wait step is switched off: it got its host killed too many times in a row, \
             holding up the wait steps it shares a process with. New code switches it on, or \
             `schedr sensors switch-on {dag} {task}`"
        )))
    }

    /// Whether a wait step or trigger is switched off now; on new code it is on again, with one
    /// chance (decision 338).
    pub(crate) async fn is_switched_off(
        &self,
        dag: &schedr_model::Dag,
        task: &TaskId,
    ) -> Result<bool, DispatchError> {
        let strikes = match &self.round_reads {
            Some(reads) => reads
                .switched_off
                .get(&(dag.id.clone(), task.clone()))
                .cloned(),
            None => self.db.wait_step_strikes(&dag.id, task).await?,
        };
        let Some(strikes) = strikes else {
            return Ok(false);
        };
        if strikes.off_at.is_none() {
            return Ok(false);
        }
        if self.code_is_gone(dag, strikes.off_code.as_deref().unwrap_or_default()) {
            self.db.wait_step_on_new_code(&dag.id, task).await?;
            return Ok(false);
        }
        Ok(true)
    }

    /// Whether a DAG's code has moved on from `code`: workers run other code now, and none is
    /// let run it. What isn't known yet (after a restart) hasn't moved on.
    pub(crate) fn code_is_gone(&self, dag: &schedr_model::Dag, code: &str) -> bool {
        self.current_code
            .get(dag.location.root.as_str())
            .is_some_and(|(accepted, _)| !accepted.is_empty() && !accepted.contains(code))
    }

    /// What a task of `dag` in `queue`, of a parse by schedr `parse_version`, needs of a
    /// worker.
    pub(super) fn needs<'a>(
        &'a self,
        dag: &'a schedr_model::Dag,
        queue: &'a str,
        parse_version: &str,
    ) -> Needs<'a> {
        let root = dag.location.root.as_str();
        let current = self.current_code.get(root);
        // The run's parse, and the current code's: the code that runs needs both.
        let version = parse_version
            .parse::<SchedrVersion>()
            .ok()
            .max(current.and_then(|(_, version)| *version));
        Needs {
            queue,
            code: current.map(|(hashes, _)| (root, hashes)),
            version,
            extension: None,
            services: &[],
            wait_step: false,
            may_queue: false,
        }
    }

    /// Why no worker could be picked for a task with `needs`: the kind of reason (a metric's
    /// label) and the reason shown with the task.
    pub(super) fn why_waiting(
        &self,
        needs: Needs<'_>,
        excluded: &BTreeSet<WorkerId>,
    ) -> (&'static str, String) {
        let queue = needs.queue;
        let serving: Vec<_> = self.workers.serving(queue).collect();
        if serving.is_empty() {
            if self.workers.drained_serving(queue) {
                return (
                    "drained",
                    format!(
                        "the workers serving queue `{queue}` are drained (`schedr workers resume`)"
                    ),
                );
            }
            return (
                "no_worker",
                format!("no active worker serves queue `{queue}`"),
            );
        }
        // Those offering its extension first (agy's review of M5.3d): one behind on code or on
        // schedr waits as that, never as unoffered because another of the queue, offering
        // nothing, is current; and only they count as having rejected it.
        let serving: Vec<_> = serving
            .into_iter()
            .filter(|w| w.offers(needs.extension))
            .collect();
        if let Some((name, version)) = needs.extension
            && serving.is_empty()
        {
            if self.workers.drained_offering(queue, needs.extension) {
                return (
                    "drained",
                    format!(
                        "the workers of queue `{queue}` offering `{name}@{version}` are drained \
                         (`schedr workers resume`)"
                    ),
                );
            }
            return (
                UNOFFERED,
                format!("no worker of queue `{queue}` offers `{name}@{version}`"),
            );
        }
        // The same for the services its code calls (decision 536).
        let serving: Vec<_> = serving
            .into_iter()
            .filter(|w| w.offers_services(needs.services))
            .collect();
        if serving.is_empty() && !needs.services.is_empty() {
            let services = needs
                .services
                .iter()
                .map(|s| format!("`{}` at {}", s.name, s.versions.join(" or ")))
                .collect::<Vec<_>>()
                .join(", ");
            return (
                UNOFFERED,
                format!("no worker of queue `{queue}` offers the services it calls: {services}"),
            );
        }
        let recent: Vec<_> = serving
            .into_iter()
            .filter(|w| w.runs(needs.version))
            .collect();
        if recent.is_empty() {
            let version = needs.version.map(|v| v.to_string()).unwrap_or_default();
            return (
                "schedr_version",
                format!("no worker with schedr ≥ {version} serves queue `{queue}`"),
            );
        }
        let current: Vec<_> = recent
            .into_iter()
            .filter(|w| w.has_code(needs.code))
            .collect();
        if current.is_empty() {
            let root = needs.code.map(|(root, _)| root).unwrap_or_default();
            return (
                "newest_code",
                format!(
                    "waiting for workers serving queue `{queue}` to have the newest code of \
                     root `{root}`"
                ),
            );
        }
        if current.iter().all(|w| excluded.contains(&w.id)) {
            return (
                "rejected",
                format!("every active worker serving queue `{queue}` rejected it"),
            );
        }
        if needs.wait_step {
            return (
                "no_watcher_slot",
                format!("waiting for a free watcher slot on the workers serving queue `{queue}`"),
            );
        }
        (
            "no_slot",
            format!("waiting for a free slot on the workers serving queue `{queue}`"),
        )
    }

    /// What a run started by an event gets of it: nothing for any other run.
    pub(super) async fn add_event(
        &self,
        ready: &ReadyInstance,
        message: &mut pb::AssignTask,
    ) -> Result<(), DispatchError> {
        if !ready.dag.trigger.brings_event() {
            return Ok(());
        }
        if let (Some(run), Some(event)) =
            (&mut message.run, self.db.run_event(&ready.run_id).await?)
        {
            run.event_json = serde_json::to_vec(&event).unwrap_or_default();
        }
        Ok(())
    }

    pub(super) fn assign_message(
        &self,
        ready: &ReadyInstance,
        worker_id: &WorkerId,
        attempt_id: &AttemptId,
        try_number: u32,
        (inputs, outcomes, params): (Vec<u8>, BTreeMap<String, String>, Vec<u8>),
    ) -> pb::AssignTask {
        let task = ready.dag.task(&ready.task_id);
        let external = inputs.len() > INLINE_INPUTS_LIMIT;
        pb::AssignTask {
            attempt_id: attempt_id.as_str().to_owned(),
            task_id: ready.task_id.to_string(),
            map_index: ready.map_index,
            try_number,
            run: Some(pb::RunInfo {
                params_json: params,
                run_id: ready.run_id.as_str().to_owned(),
                kind: run_kind_to_proto(ready.run_kind),
                planned_for: Some(proto_time(ready.planned_for)),
                since: Some(proto_time(ready.since)),
                dag_id: ready.dag.id.to_string(),
                event_json: Vec::new(),
            }),
            task_json: task
                .and_then(|t| serde_json::to_vec(&as_sent(t)).ok())
                .unwrap_or_default(),
            dag_file: Some(pb::DagFileRef {
                root: ready.dag.location.root.clone(),
                path: ready.dag.location.path.clone(),
            }),
            // No current code known yet (a parse on its way after a restart): no check.
            // The hash the worker was picked for (it reported it); none while the root's
            // current code isn't known yet (a parse on its way after a restart): no check.
            expected_code_hash: self
                .current_code
                .get(&ready.dag.location.root)
                .and_then(|_| {
                    self.workers
                        .get(worker_id.as_str())?
                        .roots
                        .get(&ready.dag.location.root)
                })
                .cloned()
                .unwrap_or_default(),
            inputs_json: if external { Vec::new() } else { inputs },
            inputs_external: external,
            cancel_grace_ms: u64::try_from(self.cancel_grace.as_millis()).unwrap_or(u64::MAX),
            // The task's own budget and cap (decisions 436, 438); the agent reads them from the
            // task too.
            memory_budget_bytes: task.and_then(|t| t.settings.memory_bytes).unwrap_or(0),
            setrlimit: task.is_some_and(|t| t.settings.hard_memory_limit),
            upstream_outcomes: outcomes.into_iter().collect(),
            // Only what the task declares (decision 179): the agent serves no other, and a
            // root's whole registry could outgrow the worker's 4 MiB message.
            connections_json: match (task, self.registry(&ready.dag.location.root)) {
                (Some(task), Some(registry)) if !task.connections.is_empty() => {
                    serde_json::to_vec(&registry.only(&task.connections)).unwrap_or_default()
                }
                _ => Vec::new(),
            },
            cleanup_only: None,
            resource_cleanup: ready.dag.resource_of_cleanup(&ready.task_id).is_some(),
            first_started: None,
            // Filled with what a script's reader took (`keep_deadline`).
            parcels_json: Vec::new(),
        }
    }
}

impl Dispatcher {
    /// Whether a wait step ended here, without a call: switched off, or out of time. A sensor
    /// handed a run that ended within its `max_wait` is called, though little of it is left
    /// (Grok's review of M4.11d2): the wait was answered in time.
    pub(super) async fn ended_before_its_call(
        &mut self,
        in_round: &InRound,
        ready: &ReadyInstance,
        task: &schedr_model::Task,
        now: Timestamp,
    ) -> Result<bool, DispatchError> {
        if !matches!(task.kind, schedr_model::TaskKind::Sensor { .. }) {
            return Ok(false);
        }
        let handed = self.handing.contains_key(&ready.instance_id);
        Ok(self.failed_as_switched_off(in_round, ready, now).await?
            || (!handed && self.timed_out_waiting(in_round, ready, task, now).await?))
    }

    /// Fails a wait step switched off, whatever the workers: a run isn't kept open by what won't
    /// run. Returns whether it was.
    pub(super) async fn failed_as_switched_off(
        &mut self,
        in_round: &InRound,
        ready: &ReadyInstance,
        now: Timestamp,
    ) -> Result<bool, DispatchError> {
        let Some(why) = self.switched_off(ready).await? else {
            return Ok(false);
        };
        if let Some((attempt_id, _)) = self
            .db
            .assign_attempt(&ready.instance_id, &WorkerId::new(String::new()), now)
            .await?
        {
            let end = failed_by_master(schedr_model::runner::SWITCHED_OFF, "SwitchedOff", &why);
            self.end_ready(in_round, ready, &attempt_id, end, now)
                .await?;
        }
        Ok(true)
    }
}

/// The run a sensor last said `NOT_YET` to, and when it (or its task) ended.
fn seen_run(waited: Option<&(Handed, Timestamp)>) -> Option<(&RunId, Timestamp)> {
    match waited {
        Some((Handed::Run(run), at)) => Some((run, *at)),
        Some((Handed::Event(_) | Handed::Parcel(_), _)) | None => None,
    }
}
