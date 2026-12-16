//! The scheduler pass: new scheduled runs, queued runs started, and manual runs.
//!
//! Each pass looks at the DAGs that can run (not removed, not in conflict, with a version) that
//! it visits: an unpaused DAG gets runs for its due fire times ([`Plan::scheduled_runs`]), then queued
//! runs take the places left ([`runs_to_start`]). Pausing stops only the first part. Runs are
//! stored before anything else happens to them, and a scheduled run is unique per
//! `planned_for`, so a pass repeated after a crash creates nothing twice.
//!
//! Which DAGs a pass looks at is [`QuietDags`]'s choice (decision 485): every DAG, or those the
//! database finds due (a scheduled DAG's stored next fire time come or unknown, a queued run)
//! and those marked. After each visit a scheduled DAG's next fire time is stored when it
//! changed: the visit's own time while due runs wait (held, at `max_active_runs`, past the
//! round's share), else its next fire time, [`NO_FIRE`] when it has none.

use schedr_model::RunId;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use jiff::Timestamp;
use schedr_db::dags::NO_FIRE;
use schedr_db::runs::{ActiveDag, Held, NewRun, QueuedRun};
use schedr_db::{Database, DbError};
use schedr_model::{DagId, RunKind, RunState};

use crate::fire_times::{FireTimes, FireTimesError};
use crate::metrics::MasterMetrics;
use crate::planning::{ManualRunError, Plan, RunTimes, manual_planned_for, runs_to_start};
use crate::quiet::{QuietDags, QuietSettings, Visit, Visited, WakeReason, Wakes};

/// The most scheduled runs a round creates for one DAG: a DAG catching up after a long pause
/// goes over a few rounds, the earliest first (B18).
pub const SCHEDULED_PER_ROUND: usize = 10;

pub mod backfill;

#[cfg(test)]
mod tests;

/// Who created scheduled runs, as recorded in `triggered_by`.
pub const SCHEDULER: &str = "scheduler";

/// Why a scheduler operation failed.
#[derive(Debug, thiserror::Error)]
pub enum SchedulerError {
    /// The database failed.
    #[error(transparent)]
    Db(#[from] DbError),
    /// The DAG doesn't exist, was removed, is in conflict or has no version.
    #[error("DAG `{0}` can't run: it doesn't exist, was removed or is in conflict")]
    NotRunnable(DagId),
    /// The DAG's file fails to import in its root's current parse (decision 72): no run is
    /// created until it imports again.
    #[error("{}", held.reason(dag_id))]
    Held {
        /// The DAG.
        dag_id: DagId,
        /// Why.
        held: Held,
    },
    /// An event trigger starts its runs, and the run asked for brings no event.
    #[error(
        "DAG `{0}`: its runs start from events, so this one needs an event (`--event <key>` for one \
         it found, or `--event-key` and `--event-data`)"
    )]
    NeedsEvent(DagId),
    /// A run brings an event, and no event trigger starts the DAG's runs.
    #[error("DAG `{0}`: no event trigger starts its runs, so its tasks read no event")]
    NoEventTrigger(DagId),
    /// A `TriggerDagOperator`'s target isn't started by other DAGs, or not by this one
    /// (decision 398).
    #[error(
        "DAG `{dag_id}` can't be started by a TriggerDagOperator of `{by}`: {}",
        if *chained {
            "its `trigger=Chained(by=[...])` doesn't name that DAG"
        } else {
            "only a DAG with `trigger=Chained()` is started by other DAGs (its own trigger, or \
             none, says how it runs)"
        }
    )]
    NotChained {
        /// The target.
        dag_id: DagId,
        /// The DAG whose operator would start it.
        by: DagId,
        /// Whether it is `Chained`, naming other DAGs.
        chained: bool,
    },
    /// A `TriggerDagOperator`'s target is paused: its trigger, `Chained`, is switched off, as a
    /// schedule is (decision 398).
    #[error(
        "DAG `{0}` is paused, so no TriggerDagOperator starts its runs until it is resumed \
         (`schedr dags unpause {0}`)"
    )]
    ChainedPaused(DagId),
    /// A backfill that can't be created (decisions 363, 404).
    #[error("DAG `{dag_id}`: no backfill: {why}")]
    Backfill {
        /// The DAG.
        dag_id: DagId,
        /// Why not.
        why: String,
    },
    /// A manual run's time isn't allowed.
    #[error(transparent)]
    ManualRun(#[from] ManualRunError),
    /// The run's parameters are refused (decision 133): the reason is shown.
    #[error("DAG `{dag_id}`: {reason}")]
    Params {
        /// The DAG.
        dag_id: DagId,
        /// Why.
        reason: String,
    },
    /// The fire times of the DAG's stored trigger can't be evaluated (it passed validation
    /// with another version of the master).
    #[error("DAG `{dag_id}`: {error}")]
    FireTimes {
        /// The DAG.
        dag_id: DagId,
        /// Why.
        error: FireTimesError,
    },
}

/// A run created by the scheduler or a person.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatedRun {
    /// The DAG.
    pub dag_id: DagId,
    /// The run's ID.
    pub run_id: RunId,
    /// Its kind.
    pub kind: RunKind,
    /// Its time and window.
    pub times: RunTimes,
}

/// What a pass did.
#[derive(Debug, Default)]
pub struct Pass {
    /// Scheduled runs created.
    pub created: Vec<CreatedRun>,
    /// Queued runs started, by ID.
    pub started: Vec<RunId>,
    /// DAGs skipped because their schedule can't be evaluated or their defaults are refused.
    pub skipped: Vec<SchedulerError>,
    /// Those of them logged by this pass: skipped for the first time, or for another reason
    /// (B154: each once, not every round it stays skipped).
    pub newly_skipped: Vec<DagId>,
}

/// The scheduler over a database (cheap to clone; clones share which DAGs are quiet).
#[derive(Debug, Clone)]
pub struct Scheduler {
    db: Database,
    quiet: Arc<Mutex<QuietDags>>,
    wakes: Wakes,
    /// The DAGs skipped, with why, as last logged; one that passes again is forgotten.
    skipped: Arc<Mutex<HashMap<DagId, String>>>,
    /// The most scheduled runs a round creates for one DAG (decision 493).
    scheduled_per_round: usize,
    /// Each DAG's plan's bounds.
    plan_limits: crate::planning::PlanLimits,
}

impl Scheduler {
    /// A scheduler storing runs in `db`, with the default quiet DAG settings.
    #[must_use]
    pub fn new(db: Database) -> Self {
        Self::with_quiet(db, QuietSettings::default(), Wakes::default())
    }

    /// A scheduler storing runs in `db`, skipping quiet DAGs as `settings` say, woken by
    /// `wakes` (shared with what changes runs).
    #[must_use]
    pub fn with_quiet(db: Database, settings: QuietSettings, wakes: Wakes) -> Self {
        Self {
            db,
            quiet: Arc::new(Mutex::new(QuietDags::new(settings, wakes.clone()))),
            wakes,
            skipped: Arc::default(),
            scheduled_per_round: SCHEDULED_PER_ROUND,
            plan_limits: crate::planning::PlanLimits::default(),
        }
    }

    /// A scheduler storing runs in `db`, told by the master's `settings` (R1.5.2e): which DAGs
    /// are quiet and its bounds; woken by `wakes` (shared with what changes runs).
    #[must_use]
    pub fn of(db: Database, settings: &crate::core::Settings, wakes: Wakes) -> Self {
        Self {
            scheduled_per_round: settings.rounds.scheduled_runs,
            plan_limits: crate::planning::PlanLimits {
                runs_per_pass: settings.rounds.planning_pass_runs,
                for_tolerance: jiff::SignedDuration::try_from(settings.for_future_tolerance)
                    .unwrap_or(jiff::SignedDuration::MAX),
            },
            ..Self::with_quiet(db, settings.quiet, wakes)
        }
    }

    /// `error` skips `dag_id` in `pass`: logged when it is new for that DAG.
    fn skip(&self, pass: &mut Pass, dag_id: &DagId, error: SchedulerError) {
        let reason = error.to_string();
        let mut skipped = self.skipped.lock().unwrap_or_else(PoisonError::into_inner);
        if skipped.get(dag_id) != Some(&reason) {
            tracing::warn!(
                %dag_id,
                %error,
                "the scheduler skips the DAG: no scheduled run is created until this is fixed"
            );
            skipped.insert(dag_id.clone(), reason);
            pass.newly_skipped.push(dag_id.clone());
        }
        pass.skipped.push(error);
    }

    /// `dag_id` went through a pass unskipped: a later skip is logged again.
    fn passed(&self, dag_id: &DagId) {
        self.skipped
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(dag_id);
    }

    /// Counts busy and quiet DAGs, and wakes, in `metrics`.
    pub fn set_metrics(&self, metrics: MasterMetrics) {
        self.quiet().set_metrics(metrics);
    }

    /// The marks that wake quiet DAGs.
    #[must_use]
    pub const fn wakes(&self) -> &Wakes {
        &self.wakes
    }

    fn quiet(&self) -> MutexGuard<'_, QuietDags> {
        self.quiet.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// One pass at `now` over the DAGs that can run: every one, or the busy ones and the
    /// quiet ones woken.
    ///
    /// # Errors
    ///
    /// [`SchedulerError::Db`] if the database fails (the pass stops; what was stored stays).
    pub async fn pass(&self, now: Timestamp) -> Result<Pass, SchedulerError> {
        // What the database finds due (decision 485), whatever stored it: a queued run, a
        // scheduled DAG whose stored next fire time has come or isn't known. Both through the
        // round's probe: an idle round reads neither.
        let mut due = Vec::new();
        let mut stored = HashMap::new();
        if self.quiet().enabled() {
            for dag in self.db.dags_with_queued_runs().await? {
                due.push((dag, WakeReason::RunQueued));
            }
            for (dag, at) in self.db.scheduled_due(now).await? {
                let reason = if at.is_some() {
                    WakeReason::Timer
                } else {
                    WakeReason::Unknown
                };
                due.push((dag.clone(), reason));
                stored.insert(dag, at);
            }
        }
        let visit = self.quiet().round(due);
        let result = self.visit(visit, stored, now).await;
        if result.is_err() {
            // Nothing the round would have changed is kept: the next one retries it.
            self.quiet().round_failed();
        }
        result
    }

    /// The round's work: the DAGs `visit` names visited at `now`; `stored`, the next fire times
    /// stored of those the database found due (read for the others when it visits all).
    async fn visit(
        &self,
        visit: Visit,
        mut stored: HashMap<DagId, Option<Timestamp>>,
        now: Timestamp,
    ) -> Result<Pass, SchedulerError> {
        let mut pass = Pass::default();
        match &visit {
            // Nothing due: nothing read.
            Visit::Some(dags) if dags.is_empty() => {
                self.quiet().round_done(&visit, &HashSet::new());
                return Ok(pass);
            }
            Visit::All => stored = self.db.next_fires().await?,
            Visit::Some(_) => {}
        }
        // The DAGs' runs at once: a round costs a few queries, not three per DAG (B12), and
        // reads only the DAGs it visits.
        let (overview, active_dags) = match &visit {
            Visit::All => (self.db.run_overview().await?, self.db.active_dags().await?),
            Visit::Some(dags) => {
                let dags: Vec<&DagId> = dags.iter().collect();
                (
                    self.db.run_overview_of(&dags).await?,
                    self.db.active_dags_of(&dags).await?,
                )
            }
        };
        // A scheduled DAG visited for another reason (its queued runs) has no stored time read
        // yet: read it, so an unchanged one isn't written again (a write wakes another round,
        // decision 502; Codex's review of M5.2b: a run held by `max_active_runs` kept the rounds
        // going every round gap).
        let unread: Vec<&DagId> = active_dags
            .iter()
            .filter(|a| a.dag.trigger.kind() == Some("schedule") && !a.paused)
            .map(|a| &a.dag.id)
            .filter(|id| !stored.contains_key(*id))
            .collect();
        if !unread.is_empty() {
            stored.extend(self.db.next_fires_of(&unread).await?);
        }
        let mut seen = HashSet::with_capacity(active_dags.len());
        for active in active_dags {
            seen.insert(active.dag.id.clone());
            let fire_times = match FireTimes::new(&active.dag.trigger) {
                Ok(fire_times) => fire_times,
                Err(error) => {
                    let error = SchedulerError::FireTimes {
                        dag_id: active.dag.id.clone(),
                        error,
                    };
                    self.skip(&mut pass, &active.dag.id, error);
                    continue;
                }
            };
            let plan = Plan {
                dag: &active.dag,
                fire_times: &fire_times,
                first_seen: active.first_seen,
                limits: self.plan_limits,
            };
            let mut running = overview.running(&active.dag.id);
            let mut waiting = None;
            let queued = overview.queued(&active.dag.id);
            let mut skipped = false;
            // Held (decision 72): its fire times create nothing (missed, as when paused) and
            // its queued runs wait.
            let held = active.held.as_ref();
            if !active.paused && held.is_none() {
                let last = overview.last_scheduled(&active.dag.id);
                (waiting, skipped) = self
                    .create_due(&mut pass, &active, &plan, last, &mut running, now)
                    .await?;
            }
            if !skipped {
                self.passed(&active.dag.id);
            }
            if held.is_none() {
                pass.started
                    .extend(self.start_queued(queued, &plan, running, now).await?);
            }
            let why = held.map(|h| h.reason(&active.dag.id));
            // When to visit it next, stored when it changed (decision 485): while due runs wait,
            // the first of them, and while it is held (to see the hold lift), a time come
            // already, so each round visits it again with no write; else its next fire time.
            // A paused one isn't due until unpausing clears it.
            if active.dag.trigger.kind() == Some("schedule") && !active.paused {
                let stored_at = stored.get(&active.dag.id).copied().flatten();
                let next = if held.is_some() {
                    stored_at.filter(|at| *at <= now).unwrap_or(now)
                } else if let Some(first) = waiting {
                    first.min(now)
                } else {
                    plan.next_fire_after(now).unwrap_or(NO_FIRE)
                };
                if stored.get(&active.dag.id) != Some(&Some(next)) {
                    self.db.set_next_fire(&active.dag.id, next).await?;
                }
            }
            self.quiet().visited(
                &active.dag.id,
                Visited {
                    held: why.as_deref(),
                },
            );
        }
        self.quiet().round_done(&visit, &seen);
        Ok(pass)
    }

    /// Creates `active`'s due scheduled runs at `now` (at most [`SCHEDULED_PER_ROUND`]), `last`
    /// its last scheduled one; `running` counts those created. Returns the first fire time
    /// still waiting, if any, and whether the DAG was skipped (its defaults).
    async fn create_due(
        &self,
        pass: &mut Pass,
        active: &ActiveDag,
        plan: &Plan<'_>,
        last: Option<Timestamp>,
        running: &mut u32,
        now: Timestamp,
    ) -> Result<(Option<Timestamp>, bool), SchedulerError> {
        let due = self.due_runs(plan, last, *running, now).await?;
        let capped = due.len() > self.scheduled_per_round;
        let mut last_created = last;
        // At most so many a DAG a round: a long catch-up goes over a few (B18).
        for times in due.into_iter().take(self.scheduled_per_round) {
            // The defaults, checked when the DAG was validated.
            let params = match run_params(active, None) {
                Ok(params) => params,
                Err(error) => {
                    self.skip(pass, &active.dag.id, error);
                    return Ok((None, true));
                }
            };
            last_created = last_created.max(Some(times.planned_for));
            let new = new_run(active, RunKind::Scheduled, times, now, SCHEDULER, &params);
            if let Some(run_id) = self.db.insert_run(&new).await? {
                *running += 1;
                pass.created
                    .push(created(active, run_id, RunKind::Scheduled, times));
            }
        }
        // Due runs that wait (decision 485): past the round's share, or a fire time still due,
        // for a free place or behind a run of another kind that may yet fail (one that
        // succeeded takes it for good). A DAG skipped for its defaults waits for new code
        // instead.
        let waiting = match plan.first_waiting(last_created, now, &BTreeSet::new()) {
            Some(first) if capped => Some(first),
            None => None,
            Some(first) => {
                let done = self.db.succeeded_times(&active.dag.id, first, now).await?;
                plan.first_waiting(last_created, now, &done)
            }
        };
        Ok((waiting, false))
    }

    /// Creates a manual run for `requested` (`--for`) or now, by `user`; it starts at once
    /// if the DAG has a free place, and waits as `queued` otherwise. A paused DAG's manual
    /// runs run normally.
    ///
    /// # Errors
    ///
    /// [`SchedulerError::NotRunnable`], [`SchedulerError::Held`] while its file fails to
    /// import, [`SchedulerError::ManualRun`] for a time in the future,
    /// [`SchedulerError::FireTimes`] or [`SchedulerError::Db`].
    ///
    pub async fn trigger(
        &self,
        dag_id: &DagId,
        requested: Option<Timestamp>,
        user: &str,
        now: Timestamp,
    ) -> Result<CreatedRun, SchedulerError> {
        self.trigger_as(None, dag_id, requested, (None, None), user, now)
            .await
    }

    /// As [`Self::trigger`], the run's ID given (`trigger_run` passes its command's): a run
    /// with that ID already there (the command applied before its decision was stored) is
    /// the one returned, not created again (B7). `params`: the values given for the run's
    /// parameters, over the DAG's defaults.
    ///
    /// # Errors
    ///
    /// As [`Self::trigger`], and [`SchedulerError::Params`] for parameters refused.
    pub async fn trigger_as(
        &self,
        run_id: Option<&RunId>,
        dag_id: &DagId,
        requested: Option<Timestamp>,
        (params, event): (
            Option<&serde_json::Map<String, serde_json::Value>>,
            Option<&schedr_model::RunEvent>,
        ),
        user: &str,
        now: Timestamp,
    ) -> Result<CreatedRun, SchedulerError> {
        self.create_run(
            run_id,
            dag_id,
            requested,
            (params, event),
            (RunKind::Manual, user, None),
            now,
        )
        .await
    }

    /// Creates a `chained` run of `dag_id` (a `TriggerDagOperator`'s, decisions 357-362): as a
    /// manual run, with its ID given, `parent_run_id` as its parent and `triggered_by`, if the
    /// DAG is `trigger=Chained()` letting `parent_dag` start it, and not paused (decision 398).
    ///
    /// # Errors
    ///
    /// As [`Self::trigger_as`].
    pub async fn trigger_chained(
        &self,
        run_id: &RunId,
        dag_id: &DagId,
        planned_for: Timestamp,
        params: Option<&serde_json::Map<String, serde_json::Value>>,
        (parent_run_id, parent_dag): (&RunId, &DagId),
        now: Timestamp,
    ) -> Result<CreatedRun, SchedulerError> {
        self.create_run(
            Some(run_id),
            dag_id,
            Some(planned_for),
            (params, None),
            (
                RunKind::Chained,
                parent_run_id.as_str(),
                Some((parent_run_id, parent_dag)),
            ),
            now,
        )
        .await
    }

    async fn create_run(
        &self,
        run_id: Option<&RunId>,
        dag_id: &DagId,
        requested: Option<Timestamp>,
        (params, event): (
            Option<&serde_json::Map<String, serde_json::Value>>,
            Option<&schedr_model::RunEvent>,
        ),
        (kind, user, parent): (RunKind, &str, Option<(&RunId, &DagId)>),
        now: Timestamp,
    ) -> Result<CreatedRun, SchedulerError> {
        // Its own DAG only, not every active one (decision 483).
        let active = self
            .db
            .active_dags_of(&[dag_id])
            .await?
            .into_iter()
            .find(|d| &d.dag.id == dag_id)
            .ok_or_else(|| SchedulerError::NotRunnable(dag_id.clone()))?;
        if let Some(held) = active.held {
            return Err(SchedulerError::Held {
                dag_id: dag_id.clone(),
                held,
            });
        }
        if let Some((_, by)) = parent {
            if !active.dag.trigger.chained_from(by) {
                return Err(SchedulerError::NotChained {
                    dag_id: dag_id.clone(),
                    by: by.clone(),
                    chained: matches!(active.dag.trigger, schedr_model::Trigger::Chained { .. }),
                });
            }
            if active.paused {
                return Err(SchedulerError::ChainedPaused(dag_id.clone()));
            }
        }
        if active.dag.trigger.brings_event() != event.is_some() {
            return Err(if event.is_some() {
                SchedulerError::NoEventTrigger(dag_id.clone())
            } else {
                SchedulerError::NeedsEvent(dag_id.clone())
            });
        }
        let fire_times =
            FireTimes::new(&active.dag.trigger).map_err(|error| SchedulerError::FireTimes {
                dag_id: dag_id.clone(),
                error,
            })?;
        let plan = Plan {
            dag: &active.dag,
            fire_times: &fire_times,
            first_seen: active.first_seen,
            limits: self.plan_limits,
        };
        let planned_for = manual_planned_for(requested, now);
        // The nearest earlier run, the running count and the queue in one read before the run
        // is stored (M5.2g, Codex's rank 4): under the core lock, in the command's
        // transaction, nothing else writes the DAG's runs until the start below.
        let (nearest, running, mut queued) = self.db.trigger_context(dag_id, planned_for).await?;
        let times = plan.manual_times(requested, now, nearest)?;
        let params = run_params(&active, params)?;
        let mut new = new_run(&active, kind, times, now, user, &params);
        new.state = RunState::Queued;
        new.event = event;
        new.parent_run_id = parent.map(|(run, _)| run);
        self.wakes.wake(dag_id, WakeReason::RunQueued);
        // Only scheduled runs are unique per `planned_for`: a manual one is stored unless a
        // run with its given ID is there already, and then that one is it.
        let run_id = run_id.map_or_else(
            || RunId::new(uuid::Uuid::now_v7().to_string()),
            RunId::clone,
        );
        // Stored now, it joins the queue read above, in that read's order; one there already
        // (the command applied again) is in that read as it is.
        if self.db.insert_run_as(&run_id, &new).await?.is_some() {
            // At the precision stored, as the queue's other runs were read (Codex's review).
            queued.push(QueuedRun {
                id: run_id.clone(),
                kind: new.kind,
                triggered_at: schedr_db::stored_time(new.triggered_at),
                planned_for: schedr_db::stored_time(new.planned_for),
            });
            queued.sort_by(|x, y| {
                (x.triggered_at, x.planned_for, &x.id).cmp(&(y.triggered_at, y.planned_for, &y.id))
            });
        }
        self.start_queued(&queued, &plan, running, now).await?;
        Ok(created(&active, run_id, kind, times))
    }

    /// Stores what a DAG's trigger found: a key not seen before queues a run, as a manual one
    /// (`since` is the previous event's `planned_for`), a repeat moves the bookmark only. Gives
    /// the run's ID, `None` for a repeat.
    ///
    /// # Errors
    ///
    /// [`SchedulerError::Params`] for parameters refused, and what storing it fails with.
    pub async fn event_run(
        &self,
        active: &ActiveDag,
        event: &schedr_model::RunEvent,
        since: Option<Timestamp>,
        now: Timestamp,
    ) -> Result<Option<RunId>, SchedulerError> {
        let planned_for = event.at.unwrap_or(now);
        // An event may be for a moment before the last one's (a late webhook, a backfill): its
        // window is then empty, never inverted (Grok's review of M4.11e).
        let times = RunTimes {
            planned_for,
            since: since
                .filter(|since| *since <= planned_for)
                .unwrap_or(planned_for),
        };
        let params = run_params(active, None)?;
        let parent = run_of_parent(active, event);
        let mut new = new_run(active, RunKind::Event, times, now, EVENT_USER, &params);
        new.state = RunState::Queued;
        new.event = Some(event);
        new.parent_run_id = parent.as_ref();
        let run_id = RunId::new(uuid::Uuid::now_v7().to_string());
        let stored = self.db.store_event(&run_id, &new, event).await?;
        if stored.is_some() {
            self.wakes.wake(&active.dag.id, WakeReason::RunQueued);
        }
        Ok(stored)
    }

    /// [`Self::event_run`] for a trigger's events in order (M5.2h3), stored together: `events`
    /// with whether each is new (its key not seen, nor earlier here); each new one's run has the
    /// window from the previous new one's moment (the first's from `since`), as one by one,
    /// where each moves the bookmark's moment. Gives each event's run ID, `None` for a repeat.
    ///
    /// # Errors
    ///
    /// As [`Self::event_run`].
    pub async fn event_runs(
        &self,
        active: &ActiveDag,
        events: &[(schedr_model::RunEvent, bool)],
        mut since: Option<Timestamp>,
        now: Timestamp,
    ) -> Result<Vec<Option<RunId>>, SchedulerError> {
        self.event_runs_as(active, events, None, since.take(), now)
            .await
    }

    /// [`Self::event_runs`], the new runs given `given` IDs, in order (a Parcels trigger holds a
    /// copy for its run before the run is stored, decision 549); `None`: new ones.
    ///
    /// # Errors
    ///
    /// As [`Self::event_runs`].
    pub async fn event_runs_as(
        &self,
        active: &ActiveDag,
        events: &[(schedr_model::RunEvent, bool)],
        given: Option<&[RunId]>,
        mut since: Option<Timestamp>,
        now: Timestamp,
    ) -> Result<Vec<Option<RunId>>, SchedulerError> {
        let params = run_params(active, None)?;
        let mut ids = Vec::with_capacity(events.len());
        let mut runs = Vec::new();
        let mut given = given.unwrap_or_default().iter();
        let parents: Vec<Option<RunId>> = events
            .iter()
            .map(|(event, new)| new.then(|| run_of_parent(active, event)).flatten())
            .collect();
        for ((event, new), parent) in events.iter().zip(&parents) {
            if !new {
                ids.push(None);
                continue;
            }
            let planned_for = event.at.unwrap_or(now);
            let times = RunTimes {
                planned_for,
                since: since
                    .filter(|since| *since <= planned_for)
                    .unwrap_or(planned_for),
            };
            since = Some(planned_for);
            let mut run = new_run(active, RunKind::Event, times, now, EVENT_USER, &params);
            run.state = RunState::Queued;
            run.event = Some(event);
            run.parent_run_id = parent.as_ref();
            let run_id = given
                .next()
                .cloned()
                .unwrap_or_else(|| RunId::new(uuid::Uuid::now_v7().to_string()));
            ids.push(Some(run_id.clone()));
            runs.push((run_id, run));
        }
        let found: Vec<&schedr_model::RunEvent> = events.iter().map(|(event, _)| event).collect();
        let runs: Vec<(&RunId, &NewRun<'_>)> = runs.iter().map(|(id, run)| (id, run)).collect();
        self.db
            .store_events(&active.dag.id, &found, &runs, now)
            .await?;
        if !runs.is_empty() {
            self.wakes.wake(&active.dag.id, WakeReason::RunQueued);
        }
        Ok(ids)
    }

    /// Stores a batch a trigger found (decision 352): each item an event, a run for the new ones
    /// only (B188), as [`Self::event_run`] does for one. Gives the run's ID, `None` when every
    /// item was seen before.
    ///
    /// # Errors
    ///
    /// As [`Self::event_run`].
    pub async fn batch_run(
        &self,
        active: &ActiveDag,
        batch: &schedr_model::RunEvent,
        items: &[(schedr_model::RunEvent, serde_json::Value)],
        since: Option<Timestamp>,
        now: Timestamp,
    ) -> Result<Option<RunId>, SchedulerError> {
        let planned_for = batch.at.unwrap_or(now);
        let times = RunTimes {
            planned_for,
            since: since
                .filter(|since| *since <= planned_for)
                .unwrap_or(planned_for),
        };
        let params = run_params(active, None)?;
        let mut new = new_run(active, RunKind::Event, times, now, EVENT_USER, &params);
        new.state = RunState::Queued;
        let run_id = RunId::new(uuid::Uuid::now_v7().to_string());
        let stored = self
            .db
            .store_batch(&run_id, &new, &batch.key, items)
            .await?;
        if stored.is_some() {
            self.wakes.wake(&active.dag.id, WakeReason::RunQueued);
        }
        Ok(stored)
    }

    /// Starts the DAG's `queued` runs that fit next to its `running` ones.
    /// The scheduled runs `plan` has due at `now`, leaving out the fire times a run of another
    /// kind covers (succeeded, queued or running: a backfill's, a manual one), so a period
    /// isn't run twice; read only when something is due.
    async fn due_runs(
        &self,
        plan: &Plan<'_>,
        last: Option<Timestamp>,
        running: u32,
        now: Timestamp,
    ) -> Result<Vec<RunTimes>, SchedulerError> {
        let due = plan.scheduled_runs(last, running, now);
        let Some(first) = due.first() else {
            return Ok(due);
        };
        let covered = self
            .db
            .covered_times(&plan.dag.id, first.planned_for, now)
            .await?;
        if covered.is_empty() {
            return Ok(due);
        }
        Ok(plan.scheduled_runs_except(last, running, now, &covered))
    }

    async fn start_queued(
        &self,
        queued: &[QueuedRun],
        plan: &Plan<'_>,
        running: u32,
        now: Timestamp,
    ) -> Result<Vec<RunId>, SchedulerError> {
        let mut started = Vec::new();
        for run in runs_to_start(queued, plan.free_places(running)) {
            self.db.start_run(&run.id, now).await?;
            started.push(run.id.clone());
        }
        Ok(started)
    }
}

fn created(active: &ActiveDag, run_id: RunId, kind: RunKind, times: RunTimes) -> CreatedRun {
    CreatedRun {
        dag_id: active.dag.id.clone(),
        run_id,
        kind,
        times,
    }
}

/// A run's parameters: `given`'s over the DAG's defaults, checked (decision 133).
fn run_params(
    active: &ActiveDag,
    given: Option<&serde_json::Map<String, serde_json::Value>>,
) -> Result<serde_json::Value, SchedulerError> {
    crate::params::run_params(active.dag.params.as_ref(), given).map_err(|reason| {
        SchedulerError::Params {
            dag_id: active.dag.id.clone(),
            reason,
        }
    })
}

/// Who an event's run was started by.
const EVENT_USER: &str = "trigger";

/// A `RunOf` trigger's run was caused by the run it names (its event's key): its parent, linked
/// both ways as a chained run is. None for another trigger's.
fn run_of_parent(active: &ActiveDag, event: &schedr_model::RunEvent) -> Option<RunId> {
    active
        .dag
        .trigger
        .is_run_of()
        .then(|| RunId::new(event.key.as_str()))
}

fn new_run<'a>(
    active: &'a ActiveDag,
    kind: RunKind,
    times: RunTimes,
    now: Timestamp,
    by: &'a str,
    params: &'a serde_json::Value,
) -> NewRun<'a> {
    NewRun {
        dag_id: &active.dag.id,
        dag_version_id: &active.version_id,
        kind,
        state: RunState::Running,
        planned_for: times.planned_for,
        since: times.since,
        triggered_at: now,
        triggered_by: by,
        params,
        event: None,
        parent_run_id: None,
        backfill_id: None,
    }
}
