//! A worker's messages: each one's handling, the turn's groups and the round's results.

use super::{
    ConnectionJobResult, ConnectionReport, ConnectionsResult, CoreError, DbError, DispatchError,
    ErrorSummary, HoldId, InRound, JobState, MasterCore, Outgoing, ParseKey, ParseUpload,
    SignedDuration, Timestamp, USAGE_EVERY, WatcherHostRecord, WorkerState, WorkerWarning,
    assign_parse, parse_connection_job_id, parsed_file_from_proto, pb, round, take_up_to,
    worker_message,
};
use schedr_model::{TriggerInstanceId, WorkerId};

/// A turn's `Started`s and `Finished`s, each kind in its order (M4B.3): stored together by
/// [`MasterCore::handle_group`].
#[derive(Debug, Default)]
pub struct Group {
    /// Its `Started`s, stored first.
    pub started: Vec<pb::Started>,
    /// Its `Finished`s, after them.
    pub finished: Vec<pb::Finished>,
}

impl Group {
    /// Whether it holds nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.started.is_empty() && self.finished.is_empty()
    }

    /// Its messages, `Started`s first, to be handled one by one.
    #[must_use]
    pub fn into_messages(self) -> Vec<worker_message::Message> {
        self.started
            .into_iter()
            .map(worker_message::Message::Started)
            .chain(
                self.finished
                    .into_iter()
                    .map(worker_message::Message::Finished),
            )
            .collect()
    }

    pub(super) fn attempt_ids(&self) -> impl Iterator<Item = &str> {
        self.started
            .iter()
            .map(|s| s.attempt_id.as_str())
            .chain(self.finished.iter().map(|f| f.attempt_id.as_str()))
    }
}

/// Whether a `Started` of `hold` cut off at its commit stored what it was for (decision 535;
/// agy's sixth review of B304): nothing to store for a hold that isn't the attempt's current one;
/// the current one started, and a moved cleanup's no longer waiting to be started.
pub(super) fn start_landed(
    hold: &HoldId,
) -> impl Fn(Option<&schedr_db::attempts::StoredAttempt>) -> bool + '_ {
    move |attempt| attempt.is_some_and(|a| a.hold() != *hold || (a.started && !a.moving))
}

/// Whether a `Rejected` of `hold` from `worker_id` cut off at its commit stored what it was for
/// (agy's sixth review of B304): an assignment undone is deleted; a moved cleanup's waits again,
/// no longer this worker's; nothing to store for a hold that isn't the current one.
pub(super) fn refusal_landed<'a>(
    worker_id: &'a WorkerId,
    hold: &'a HoldId,
) -> impl Fn(Option<&schedr_db::attempts::StoredAttempt>) -> bool + 'a {
    move |attempt| attempt.is_none_or(|a| a.hold() != *hold || a.worker_id != worker_id)
}

/// Whether a `TaskEnded` cut off at its commit stored what it was for: the result kept, or the
/// attempt over (nothing to keep it for).
pub(super) fn result_landed(attempt: Option<&schedr_db::attempts::StoredAttempt>) -> bool {
    attempt.is_none_or(|a| a.result_kept || a.status.is_some())
}

/// A `Finished` whose result the database refused, as the attempt's failure: kind
/// `result_not_stored` (not retried: the same result would be refused again), what ran kept.
pub(super) fn not_stored(finished: &pb::Finished, error: &CoreError) -> pb::Finished {
    pb::Finished {
        attempt_id: finished.attempt_id.clone(),
        status: pb::AttemptStatus::Failed.into(),
        exit_code: finished.exit_code,
        signal: finished.signal,
        output_json: Vec::new(),
        outcome: String::new(),
        duration_ms: finished.duration_ms,
        peak_memory_bytes: finished.peak_memory_bytes,
        error_kind: "result_not_stored".to_owned(),
        error_summary_json: ErrorSummary::json(
            "ResultNotStored",
            &format!("the result couldn't be stored: {error}"),
        )
        .into_bytes(),
        // The worker's text, kept, must not be refused again (B127): Postgres stores no NUL.
        code_hash: finished.code_hash.replace('\0', "\u{fffd}"),
        usage: finished.usage,
        core_dumped: finished.core_dumped,
        cleanup: finished.cleanup.clone(),
        wait_step: finished.wait_step,
        struck: finished.struck,
    }
}

impl MasterCore {
    /// A worker is draining: its parsing moves to the others.
    pub(super) async fn worker_draining(
        &mut self,
        worker_id: &WorkerId,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        self.dispatcher.draining(worker_id);
        self.db
            .set_worker_state(worker_id, WorkerState::Draining, now)
            .await?;
        let moved = self.discovery.stop_parsing(worker_id, now);
        Ok(moved.into_iter().map(assign_parse).collect())
    }

    /// A task's process ended and its cleanup starts: the result is kept for a worker lost
    /// meanwhile (decision 229); `Finished` settles the attempt otherwise.
    pub(super) async fn task_ended(
        &mut self,
        in_round: &InRound,
        worker_id: &WorkerId,
        ended: pb::TaskEnded,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let Some(result) = ended.result else {
            return Ok(());
        };
        let (db, memory) = (self.db.clone(), self.dispatcher.memory());
        let id = result.attempt_id.as_str();
        let handled = Box::pin(
            db.atomically(
                self.dispatcher
                    .task_ended(in_round, worker_id, &result, now),
            ),
        )
        .await;
        self.settle(handled, memory, id, result_landed).await?;
        Ok(())
    }

    /// Any message is a sign of life.
    pub(super) fn heard_from(&mut self, worker_id: &WorkerId, now: Timestamp) {
        let heartbeat = SignedDuration::try_from(self.settings.heartbeat_interval)
            .unwrap_or(SignedDuration::MAX);
        let steady = (self.steady)(now);
        if let Some(connection) = self.connections.get_mut(worker_id) {
            connection.heard = steady;
            if now.duration_since(connection.persisted) >= heartbeat {
                connection.persisted = now;
                // A sign of life in the registry is for people: handed to its writer, never
                // waited on under the lock (decision note 64).
                self.registry_writes().seen(worker_id, now);
            }
        }
    }

    /// What a worker uses, by part (decision 463), written at most once every [`USAGE_EVERY`]:
    /// for people, a failed write logged (the next heartbeat writes it).
    pub(super) async fn heard_of_usage(
        &mut self,
        worker_id: &WorkerId,
        usage: pb::WorkerUsage,
        now: Timestamp,
    ) {
        let Some(connection) = self.connections.get_mut(worker_id) else {
            return;
        };
        if connection
            .usage_at
            .is_some_and(|at| now.duration_since(at) < USAGE_EVERY)
        {
            return;
        }
        let Some(process) = usage.process else {
            return;
        };
        // Within the limits before anything keeps it (B183).
        let limits = self.settings.worker_report;
        let largest_tasks = limits
            .take(worker_id, "largest tasks", usage.largest_tasks)
            .into_iter()
            .map(|task| schedr_model::usage::TaskMemory {
                // The attempt, as its pages name it: a moved cleanup runs under its hold's ID
                // (decision 535; agy's sixth review of B304).
                attempt_id: limits.cut(String::from(
                    HoldId::parse(&task.attempt_id).attempt().to_owned(),
                )),
                dag_id: limits.cut(task.dag_id),
                run_id: limits.cut(task.run_id),
                task_id: limits.cut(task.task_id),
                map_index: task.map_index,
                bytes: task.bytes,
            })
            .collect();
        let record = schedr_model::usage::WorkerUsage {
            process: schedr_model::usage::NodeUsage {
                resident_bytes: process.resident_bytes,
                // A worker's own figure: never a NaN or an infinity in the stored JSON.
                cpu_seconds: if process.cpu_seconds.is_finite() {
                    process.cpu_seconds.max(0.0)
                } else {
                    0.0
                },
                container_bytes: process.container_bytes,
                container_limit_bytes: process.container_limit_bytes,
            },
            fork_servers_bytes: usage.fork_servers_bytes,
            watcher_hosts_bytes: usage.watcher_hosts_bytes,
            services_bytes: usage.services_bytes,
            tasks_bytes: usage.tasks_bytes,
            largest_tasks,
        };
        // Housekeeping: nothing a trigger depends on (decision 486).
        match self
            .db
            .quietly(self.db.set_worker_usage(worker_id, &record, now))
            .await
        {
            Ok(()) => connection.usage_at = Some(now),
            Err(error) => tracing::warn!(%worker_id, %error, "what the worker uses not recorded"),
        }
    }

    /// For people, like the last heartbeat: a failed write is logged, not the message's failure
    /// (the next heartbeat that differs from what was written writes it).
    pub(super) fn heard_of_hosts(&mut self, worker_id: &WorkerId, hosts: Vec<pb::WatcherHost>) {
        let Some(connection) = self.connections.get_mut(worker_id) else {
            return;
        };
        // Within the limits before anything keeps it: the database and this cache (B183).
        let limits = self.settings.worker_report;
        let hosts: Vec<pb::WatcherHost> = limits
            .take(worker_id, "wait step hosts", hosts)
            .into_iter()
            .map(|host| pb::WatcherHost {
                code: limits.cut(host.code),
                ..host
            })
            .collect();
        if connection.watcher_hosts == hosts {
            return;
        }
        let records: Vec<WatcherHostRecord> = hosts
            .iter()
            .map(|host| WatcherHostRecord {
                code: host.code.clone(),
                wait_steps: host.wait_steps,
                threads: host.threads,
                tied_threads: host.tied_threads.min(host.threads),
                memory_bytes: host.memory_bytes,
                hosts_lost: host.hosts_lost,
            })
            .collect();
        // Handed to their writer (decision note 64), which tries a failed write again.
        connection.watcher_hosts = hosts;
        self.registry_writes().hosts(worker_id, records);
    }

    /// Handles an attempt registered.
    pub(super) async fn handles_added(
        &mut self,
        worker_id: &WorkerId,
        added: &pb::HandlesAdded,
    ) -> Result<Vec<Outgoing>, CoreError> {
        match Box::pin(self.dispatcher.handles_added(worker_id, added)).await {
            // Refused for its data, it would end the stream on every reconnect.
            Err(error) if error.is_data_fault() => {
                tracing::error!(%worker_id, %error, "handles the database refuses");
            }
            handled => handled?,
        }
        Ok(Vec::new())
    }

    /// A worker's heartbeat: its watcher hosts, its extensions' figures and events (handed to
    /// their writer, never waited on: decision 521), its usage, its triggers.
    pub(super) async fn heartbeat(
        &mut self,
        worker_id: &WorkerId,
        beat: pb::Heartbeat,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        self.heard_of_hosts(worker_id, beat.watcher_hosts);
        // Handed to their writer, never waited on (decision 521).
        if !beat.extension_figures_json.is_empty() {
            self.extension_reports()
                .offer(crate::extension_reports::Report::Figures {
                    worker_id: worker_id.to_owned(),
                    sent: beat.extension_figures_json,
                    now,
                });
        }
        if !beat.extension_events_json.is_empty() {
            self.extension_reports()
                .offer(crate::extension_reports::Report::Events {
                    worker_id: worker_id.to_owned(),
                    sent: beat.extension_events_json,
                    now,
                });
        }
        if let Some(usage) = beat.usage {
            self.heard_of_usage(worker_id, usage, now).await;
        }
        // Within the limits before anything keeps it (B183).
        let limits = self.settings.worker_report;
        let readies = limits
            .take(worker_id, "services", beat.services)
            .into_iter()
            .map(|service| (limits.cut(service.name), service.readies))
            .collect();
        self.dispatcher.report_services(worker_id, readies);
        let slots = self
            .dispatcher
            .workers()
            .get(worker_id.as_str())
            .map_or(0, |worker| worker.watcher_slots);
        let most = limits.triggers(slots);
        // Moved into their type: the same strings, no copy.
        let running: Vec<TriggerInstanceId> =
            take_up_to(worker_id, "running triggers", beat.running_triggers, most)
                .into_iter()
                .map(TriggerInstanceId::new)
                .collect();
        let pokes = take_up_to(worker_id, "pokes", beat.pokes, most);
        self.heartbeat_triggers(worker_id, &running, &pokes, now)
            .await
    }

    /// A worker's warnings recorded, as many and as long as kept (B183).
    pub(super) async fn worker_warnings(&self, worker_id: &WorkerId, reported: pb::Warnings) {
        let limits = self.settings.worker_report;
        let warnings: Vec<WorkerWarning> = limits
            .take(worker_id, "warnings", reported.warnings)
            .into_iter()
            .map(|w| WorkerWarning {
                kind: limits.cut(w.kind),
                interpreter: limits.cut(w.interpreter),
                message: limits.cut(w.message),
            })
            .collect();
        if let Err(error) = self.db.set_worker_warnings(worker_id, &warnings).await {
            tracing::warn!(%worker_id, %error, "worker's warnings not recorded");
        }
    }

    /// A message on a registered worker's stream.
    ///
    /// # Errors
    ///
    /// [`CoreError::BadMessage`] for a message that doesn't fit (a second `Register`, unknown
    /// enum values), or a database failure.
    pub async fn handle(
        &mut self,
        worker_id: &WorkerId,
        message: worker_message::Message,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        self.handle_in(None, worker_id, message, now).await
    }

    /// [`Self::handle`], and in a round (`in_round`) also what moves runs forward: a result, a
    /// rejection, a task's end, a worker deregistering (M5.2cB, decision 505). Out of a round
    /// those are refused: the service queues them for the round.
    pub(crate) async fn handle_in(
        &mut self,
        in_round: Option<&InRound>,
        worker_id: &WorkerId,
        message: worker_message::Message,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        self.heard_from(worker_id, now);
        Ok(match message {
            worker_message::Message::Register(_) => {
                return Err(CoreError::BadMessage {
                    worker_id: worker_id.to_owned(),
                    reason: "`Register` is only the first message".to_owned(),
                });
            }
            worker_message::Message::Heartbeat(beat) => {
                Box::pin(self.heartbeat(worker_id, beat, now)).await?
            }
            message @ (worker_message::Message::TriggerEvent(_)
            | worker_message::Message::TriggerPoked(_)
            | worker_message::Message::TriggerStopped(_)) => {
                self.trigger_message_alone(worker_id, message, now).await?
            }
            // For people, like the last heartbeat: a failed write is logged, not the message's
            // failure (the worker sends them again after its next registration).
            worker_message::Message::Warnings(reported) => {
                self.worker_warnings(worker_id, reported).await;
                Vec::new()
            }
            // A message's writes are one transaction: stored whole or not at all, with one
            // lease check and one commit (T1, 2.10b).
            worker_message::Message::CodeVersionChanged(changed) => match changed.root {
                Some(root) => self.code_version_changed(worker_id, &root, now).await?,
                None => Vec::new(),
            },
            // Rolled back, their changes to memory are put back too; a commit cut off is read
            // back first (D1): stored, memory stays as the message left it.
            worker_message::Message::Started(started) => {
                let (db, memory) = (self.db.clone(), self.dispatcher.memory());
                let handled =
                    Box::pin(db.atomically(self.dispatcher.started(worker_id, &started, now)))
                        .await;
                let id = started.attempt_id.as_str();
                let hold = HoldId::parse(id);
                let landed = start_landed(&hold);
                let settled = self.settle(handled, memory, id, landed).await;
                // Not stored, the start stays known in memory: the attempt runs, and isn't
                // taken back meanwhile; its `Finished` (or a reconnect's journal) settles it.
                if settled.is_ok() {
                    self.arrivals.start_handled(worker_id, &HoldId::parse(id));
                }
                match settled? {
                    Some(out) => out.into_iter().collect(),
                    None => Vec::new(),
                }
            }
            worker_message::Message::Rejected(rejected) => {
                let (db, memory) = (self.db.clone(), self.dispatcher.memory());
                let handled = Box::pin(db.atomically(self.dispatcher.rejected(
                    for_the_round(in_round, worker_id)?,
                    worker_id,
                    &rejected,
                    now,
                )))
                .await;
                let id = rejected.attempt_id.as_str();
                let hold = HoldId::parse(id);
                let landed = refusal_landed(worker_id, &hold);
                self.settle(handled, memory, id, landed).await?;
                Vec::new()
            }
            worker_message::Message::Finished(finished) => {
                let in_round = for_the_round(in_round, worker_id)?;
                self.finished_message(in_round, worker_id, &finished, now)
                    .await?
            }
            worker_message::Message::ApiCall(call) => self.api_call(worker_id, call, now).await?,
            worker_message::Message::CleanupStart(start) => {
                vec![self.cleanup_go(worker_id, start).await?]
            }
            worker_message::Message::HandlesAdded(added) => {
                self.handles_added(worker_id, &added).await?
            }
            // For people (decision 513), handed to their writer, never waited on (decision
            // 521): its owner checked as it is stored, an attempt ended meanwhile included.
            worker_message::Message::AttemptReported(reported) => {
                self.extension_reports()
                    .offer(crate::extension_reports::Report::Attempt {
                        worker_id: worker_id.to_owned(),
                        reported,
                    });
                Vec::new()
            }
            worker_message::Message::TaskEnded(ended) => {
                self.task_ended(for_the_round(in_round, worker_id)?, worker_id, ended, now)
                    .await?;
                Vec::new()
            }
            worker_message::Message::Draining(_) => self.worker_draining(worker_id, now).await?,
            worker_message::Message::Deregister(_) => {
                self.deregistered(for_the_round(in_round, worker_id)?, worker_id, now)
                    .await?
            }
            worker_message::Message::ConnectionJobDone(done) => {
                self.connection_job_done(worker_id, done).await?;
                Vec::new()
            }
        })
    }

    /// A worker answered a connections job: its reports into the command's result.
    pub(super) async fn connection_job_done(
        &mut self,
        worker_id: &WorkerId,
        done: pb::ConnectionJobDone,
    ) -> Result<(), CoreError> {
        let mut reports = Vec::with_capacity(done.report_json.len());
        for json in &done.report_json {
            let report: ConnectionReport =
                serde_json::from_slice(json).map_err(|e| CoreError::BadMessage {
                    worker_id: worker_id.to_owned(),
                    reason: format!("a connection report doesn't read: {e}"),
                })?;
            reports.push(report);
        }
        // Only its own worker's answer, and once stored: until then it can still be lost.
        if self
            .connection_jobs
            .get(&done.job_id)
            .is_some_and(|(worker, _)| worker != worker_id)
        {
            return Ok(());
        }
        self.update_connection_job(&done.job_id, worker_id, |job| {
            job.state = JobState::Done;
            job.connections = reports;
        })
        .await?;
        self.connection_jobs.remove(&done.job_id);
        Ok(())
    }

    /// Changes one job of a connections command's stored result, if it is `worker_id`'s and
    /// still running (an answer after the job was given up on is dropped).
    pub(super) async fn update_connection_job(
        &self,
        job_id: &str,
        worker_id: &WorkerId,
        update: impl FnOnce(&mut ConnectionJobResult),
    ) -> Result<(), CoreError> {
        let Some((command_id, root)) = parse_connection_job_id(job_id) else {
            return Ok(());
        };
        let Some(record) = self.db.command(command_id).await? else {
            return Ok(());
        };
        let Some(mut result) = record
            .result
            .and_then(|value| serde_json::from_value::<ConnectionsResult>(value).ok())
        else {
            return Ok(());
        };
        let Some(job) = result.jobs.iter_mut().find(|job| {
            job.root == root && job.worker == worker_id && job.state == JobState::Running
        }) else {
            return Ok(());
        };
        update(job);
        let value = serde_json::to_value(&result).unwrap_or_default();
        self.db.set_command_result(command_id, &value).await?;
        Ok(())
    }

    /// The connections jobs of a worker that went away (or restarted, `why`): lost, so their
    /// command finishes.
    pub(super) async fn connection_jobs_lost(
        &mut self,
        worker_id: &WorkerId,
        why: &str,
    ) -> Result<(), CoreError> {
        let lost: Vec<String> = self
            .connection_jobs
            .iter()
            .filter(|(_, (worker, _))| worker == worker_id)
            .map(|(job, _)| job.clone())
            .collect();
        for job_id in lost {
            self.connection_job_lost(&job_id, worker_id, why.to_owned())
                .await?;
        }
        Ok(())
    }

    pub(super) async fn connection_job_lost(
        &mut self,
        job_id: &str,
        worker_id: &WorkerId,
        why: String,
    ) -> Result<(), CoreError> {
        self.update_connection_job(job_id, worker_id, |job| {
            job.state = JobState::Lost;
            job.reason = Some(why);
        })
        .await?;
        self.connection_jobs.remove(job_id);
        Ok(())
    }

    /// A worker uploads a parse result (unary call).
    ///
    /// # Errors
    ///
    /// [`CoreError::BadMessage`] for a result missing its root or with DAG JSON that doesn't
    /// read; a database failure.
    pub async fn upload(
        &mut self,
        result: pb::ParseResult,
        now: Timestamp,
    ) -> Result<(), CoreError> {
        let bad = |reason: String| CoreError::BadMessage {
            worker_id: WorkerId::new(result.worker_id.clone()),
            reason,
        };
        let root = result
            .root
            .clone()
            .ok_or_else(|| bad("a parse result without its root".to_owned()))?;
        let files = result
            .files
            .iter()
            .cloned()
            .map(parsed_file_from_proto)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| bad(e.to_string()))?;
        let key = ParseKey {
            kind: root.kind(),
            root: root.root.clone(),
            content_hash: root.content_hash.clone(),
            schedr_version: result.schedr_version.clone(),
        };
        if !self
            .discovery
            .may_upload(&WorkerId::new(result.worker_id.as_str()), &key)
        {
            tracing::warn!(
                worker_id = result.worker_id,
                root = key.root,
                content_hash = key.content_hash,
                "a parse upload refused: of code this worker didn't report"
            );
            return Err(bad(format!(
                "a parse of root `{}` at `{}` it didn't report and wasn't given",
                key.root, key.content_hash
            )));
        }
        self.discovery
            .parse_uploaded(
                ParseUpload {
                    worker_id: WorkerId::new(result.worker_id.clone()),
                    key,
                    files,
                    secret_storages: self
                        .connections
                        .get(result.worker_id.as_str())
                        .and_then(|c| c.secret_storages.clone()),
                    // What the live workers offer: one connecting later is told of by its
                    // own parse (decision 510).
                    extensions: Some(
                        self.connections
                            .values()
                            .filter(|c| c.live)
                            .flat_map(|c| c.extensions.iter().cloned())
                            .collect(),
                    ),
                },
                now,
            )
            .await?;
        self.sync_code();
        Ok(())
    }

    /// An open attempt's inputs as JSON (`FetchInputs`); `None` for an unknown or ended one.
    ///
    /// # Errors
    ///
    /// [`CoreError::Dispatch`] if the database fails.
    pub async fn inputs(&self, hold: &HoldId) -> Result<Option<Vec<u8>>, CoreError> {
        Ok(self.dispatcher.attempt_inputs(hold).await?)
    }

    /// A worker's `Finished`, handled in the round; one refused for its data stored as the
    /// attempt's failure (B106).
    pub(super) async fn finished_message(
        &mut self,
        in_round: &InRound,
        worker_id: &WorkerId,
        finished: &pb::Finished,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        let settled = match self.finished(in_round, worker_id, finished, now).await {
            // Refused for its data, it would be refused again after every reconnect,
            // the worker's later results waiting behind it: stored as the attempt's
            // failure instead, and acknowledged (B106).
            Err(error) if error.is_data_fault() => {
                tracing::error!(
                    %worker_id,
                    attempt_id = %finished.attempt_id,
                    %error,
                    "a result the database refuses is stored as the attempt's failure"
                );
                self.finished(in_round, worker_id, &not_stored(finished, &error), now)
                    .await
            }
            settled => settled,
        };
        let id = finished.attempt_id.as_str();
        // As for `Started`: not stored, the worker sends it again (B41), and the
        // attempt isn't taken back meanwhile.
        if settled.is_ok() {
            self.arrivals.start_handled(worker_id, &HoldId::parse(id));
        }
        Ok(vec![settled?.unwrap_or_else(|| {
            crate::dispatch::finished_ack(worker_id, id)
        })])
    }

    /// What a worker message's handling comes to: its result when stored; when its commit was
    /// cut off and attempt `id` (or its absence) reads back as `landed` (see
    /// [`crate::dispatch::ReadBack`]), `Ok(None)`: stored after all, memory kept; otherwise
    /// the error, memory put back. A read that fails tells nothing.
    /// A worker's `Finished` stored in one transaction (see [`Self::settle`]).
    pub(super) async fn finished(
        &mut self,
        in_round: &InRound,
        worker_id: &WorkerId,
        finished: &pb::Finished,
        now: Timestamp,
    ) -> Result<Option<Outgoing>, CoreError> {
        let (db, memory) = (self.db.clone(), self.dispatcher.memory());
        let handled =
            Box::pin(db.atomically(self.dispatcher.finished(in_round, worker_id, finished, now)))
                .await;
        self.settle(handled, memory, &finished.attempt_id, |a| {
            a.is_some_and(|a| a.status.is_some())
        })
        .await
    }

    /// A turn's `Started`s, then its `Finished`s (M4B.3, decision 397): one transaction, one
    /// lease check and one commit, with one memory snapshot for the group (B48). Counts, wakes
    /// and `arrivals` only once it is stored. A commit cut off is read back once, by the last
    /// message: the group lands whole or not at all.
    ///
    /// # Errors
    ///
    /// The group handed back, its memory put back and nothing of it counted, when it failed
    /// (any message's error, the lease, the commit): the caller handles its messages one by
    /// one, which decides each one's fate as before.
    pub(crate) async fn handle_group_in(
        &mut self,
        in_round: &InRound,
        worker_id: &WorkerId,
        group: Group,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, Group> {
        self.heard_from(worker_id, now);
        let (db, memory) = (self.db.clone(), self.dispatcher.memory());
        self.metrics.stage();
        self.dispatcher.take_witnesses();
        let dispatcher = &mut self.dispatcher;
        // What the group sends, kept for a commit whose answer is lost: stored, it is all sent
        // (Grok's review: a `Started` that started nothing is answered with a cancel).
        let mut out = Vec::new();
        let handled = Box::pin(db.atomically(async {
            if !group.started.is_empty() {
                out.extend(
                    dispatcher
                        .started_group(worker_id, &group.started, now)
                        .await?,
                );
            }
            if !group.finished.is_empty() {
                out.extend(
                    dispatcher
                        .finished_group(in_round, worker_id, &group.finished, now)
                        .await?,
                );
            }
            Ok::<_, DispatchError>(())
        }))
        .await;
        match handled {
            Ok(()) => {}
            // Read back by the first attempt its writes started or ended (they land together).
            Err(DispatchError::Db(DbError::CommitUnknown)) if self.group_landed().await => {}
            Err(error) => {
                self.metrics.drop_staged();
                self.dispatcher.undo(memory, &error);
                tracing::warn!(
                    %worker_id,
                    %error,
                    messages = group.started.len() + group.finished.len(),
                    "a turn's group of messages failed: handled one by one"
                );
                return Err(group);
            }
        }
        self.metrics.count_staged();
        for id in group.attempt_ids() {
            self.arrivals.start_handled(worker_id, &HoldId::parse(id));
        }
        Ok(out)
    }

    /// The workers' `Started`s and `Finished`s a round takes from its queue (M5.2cB, decision
    /// 505), in one transaction: each worker's stretch as [`Self::handle_group`] handles a group, one
    /// lease check and one commit for all, the memory snapshot put back if it fails. The round
    /// is the only place a worker's result is handled, so the only one moving runs forward on
    /// one.
    ///
    /// # Errors
    ///
    /// The batch handed back, its memory put back and nothing of it counted: the caller
    /// handles each worker's run as a group, then message by message.
    pub(crate) async fn handle_results_in(
        &mut self,
        in_round: &InRound,
        batch: Vec<(WorkerId, Group)>,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, Vec<(WorkerId, Group)>> {
        let (db, memory) = (self.db.clone(), self.dispatcher.memory());
        self.metrics.stage();
        self.dispatcher.take_witnesses();
        let dispatcher = &mut self.dispatcher;
        let mut out = Vec::new();
        // Every worker's `Started`s, then every worker's `Finished`s (each worker's in their
        // order), each kind in one set of statements (M5.2cB3).
        let started: Vec<(&WorkerId, &[pb::Started])> = batch
            .iter()
            .filter(|(_, g)| !g.started.is_empty())
            .map(|(w, g)| (w, g.started.as_slice()))
            .collect();
        let finished: Vec<(&WorkerId, &[pb::Finished])> = batch
            .iter()
            .filter(|(_, g)| !g.finished.is_empty())
            .map(|(w, g)| (w, g.finished.as_slice()))
            .collect();
        let handled = Box::pin(db.atomically(async {
            if !started.is_empty() {
                out.extend(dispatcher.started_batch(&started, now).await?);
            }
            if !finished.is_empty() {
                out.extend(dispatcher.finished_batch(in_round, &finished, now).await?);
            }
            Ok::<_, DispatchError>(())
        }))
        .await;
        // What was read before the lock served this transaction only.
        self.dispatcher.drop_results_reads();
        match handled {
            Ok(()) => {}
            Err(DispatchError::Db(DbError::CommitUnknown)) if self.group_landed().await => {}
            Err(error) => {
                self.metrics.drop_staged();
                self.dispatcher.undo(memory, &error);
                tracing::warn!(
                    %error,
                    messages = batch
                        .iter()
                        .map(|(_, g)| g.started.len() + g.finished.len())
                        .sum::<usize>(),
                    "a round's results failed together: handled worker by worker"
                );
                return Err(batch);
            }
        }
        self.metrics.count_staged();
        for (worker_id, group) in &batch {
            for id in group.attempt_ids() {
                self.arrivals.start_handled(worker_id, &HoldId::parse(id));
            }
        }
        Ok(out)
    }

    /// Whether a group whose commit was cut off was stored: by the first attempt its writes
    /// started or ended (all of them land or none). With none, it changed no attempt and is
    /// redone one by one, which changes nothing twice.
    pub(super) async fn group_landed(&mut self) -> bool {
        let Some((id, witness)) = self.dispatcher.take_witnesses().into_iter().next() else {
            return false;
        };
        self.settings
            .dispatch
            .read_back
            .stored(|| async {
                self.db.attempt(&id).await.is_ok_and(|attempt| {
                    attempt.is_some_and(|a| match witness {
                        crate::dispatch::Witness::Started => a.started,
                        crate::dispatch::Witness::Ended => a.status.is_some(),
                    })
                })
            })
            .await
    }

    pub(super) async fn settle<T>(
        &mut self,
        handled: Result<T, DispatchError>,
        memory: crate::dispatch::Memory,
        id: &str,
        landed: impl Fn(Option<&schedr_db::attempts::StoredAttempt>) -> bool,
    ) -> Result<Option<T>, CoreError> {
        match handled {
            Ok(done) => Ok(Some(done)),
            Err(DispatchError::Db(DbError::CommitUnknown))
                if self
                    .settings
                    .dispatch
                    .read_back
                    .stored(|| async {
                        self.db
                            .attempt(HoldId::parse(id).attempt())
                            .await
                            .is_ok_and(|attempt| landed(attempt.as_ref()))
                    })
                    .await =>
            {
                Ok(None)
            }
            Err(error) => {
                self.dispatcher.undo(memory, &error);
                Err(error.into())
            }
        }
    }
}

/// The round's proof a message that moves runs forward needs (M5.2cB); out of a round, such a
/// message is refused (the service never hands one to a turn).
pub(super) fn for_the_round<'a>(
    in_round: Option<&'a round::InRound>,
    worker_id: &WorkerId,
) -> Result<&'a round::InRound, CoreError> {
    in_round.ok_or_else(|| CoreError::BadMessage {
        worker_id: worker_id.to_owned(),
        reason: "a message the master's round handles, not a turn".to_owned(),
    })
}
