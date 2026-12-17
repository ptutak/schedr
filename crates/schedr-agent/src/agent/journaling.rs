//! The agent's journal: recovery after a restart, what is recorded and acknowledged, and
//! cleanups kept for later.

use super::{
    Agent, ApiCaller, Arc, AttemptSpec, BTreeMap, CleanupHandle, Done, Duration, ErrorSummary,
    Executor, JournalRecord, Journaled, KeptAttempt, Orphan, Path, Prepared, Spawned, Stops,
    ToMaster, fit_result, forked_started, moved_handles, pb, remove_connection_files, stop_orphan,
    task_ended_message, worker_message, wrap,
};
use schedr_model::WorkId;

/// An attempt an earlier agent left, its cleanup still to run.
#[derive(Debug)]
pub(super) struct WaitingCleanup {
    pub(super) spec: AttemptSpec,
    pub(super) handles: Vec<CleanupHandle>,
    /// The task's result; `None`: it was running, and is `lost`.
    pub(super) ended: Option<pb::Finished>,
    /// Only the handles the master didn't have, from this one on (`CLEAN_REST`, B169): its
    /// result says so.
    pub(super) rest_from: Option<u32>,
}

/// Removes the connection files the previous agent's attempts left (decision 190): all
/// but those of the processes it couldn't stop.
pub(super) async fn sweep_connection_files(dir: &Path, alive: &std::collections::BTreeSet<WorkId>) {
    let mut entries = match tokio::fs::read_dir(dir).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
        Err(error) => {
            tracing::warn!(dir = %dir.display(), %error, "can't read the connection files' folder");
            return;
        }
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !alive.contains(name.as_str()) {
            remove_connection_files(&entry.path()).await;
        }
    }
}

/// The result of a task the agent's restart stopped: `lost`, as the master would end it, and
/// using a retry (the crash may have been its own).
pub(super) fn restarted(attempt_id: &WorkId) -> pb::Finished {
    let message = "the worker's agent restarted while the attempt ran (possibly out of memory)";
    pb::Finished {
        attempt_id: attempt_id.to_string(),
        status: pb::AttemptStatus::Lost.into(),
        error_summary_json: ErrorSummary::json("WorkerRestarted", message).into_bytes(),
        ..pb::Finished::default()
    }
}

impl<E: Executor> Agent<E> {
    /// Takes over from a previous incarnation: its unacknowledged results are reported again,
    /// and the processes it left running are stopped and their attempts forgotten (the master
    /// ends them `lost`). A journal that can't be read is logged; assignments are then
    /// rejected until it can be written.
    pub async fn recover(&mut self) {
        let journal = self.journal.clone();
        let records = match tokio::task::spawn_blocking(move || journal.recover()).await {
            Ok(Ok(records)) => records,
            Ok(Err(error)) => {
                tracing::error!(dir = %self.journal.dir().display(), %error, "can't read the journal");
                return;
            }
            Err(error) => {
                tracing::error!(%error, "reading the journal failed");
                return;
            }
        };
        let mut orphans = tokio::task::JoinSet::new();
        let mut ended = BTreeMap::new();
        for (attempt_id, record) in records {
            let process = match record {
                JournalRecord::Finished(finished) => {
                    self.unacked.insert(attempt_id, finished);
                    continue;
                }
                JournalRecord::Running(process) => process,
                JournalRecord::Cleaning(finished, process) => {
                    ended.insert(attempt_id.clone(), finished);
                    process
                }
            };
            let timeouts = self.settings.setup.timeouts;
            orphans.spawn(async move {
                let Some(identity) = process else {
                    return Ok(attempt_id);
                };
                match stop_orphan(identity, timeouts.orphan_grace, timeouts.orphan).await {
                    Ok(Orphan::Gone) => {}
                    Ok(how) => tracing::warn!(
                        %attempt_id,
                        pgid = identity.pgid,
                        ?how,
                        "stopped a task process left by the previous agent"
                    ),
                    Err(error) => {
                        // Kept in the journal: the next start tries again.
                        tracing::error!(
                            %attempt_id,
                            pgid = identity.pgid,
                            %error,
                            "can't stop a task process left by the previous agent"
                        );
                        return Err(attempt_id);
                    }
                }
                Ok(attempt_id)
            });
        }
        let mut alive = std::collections::BTreeSet::new();
        while let Some(stopped) = orphans.join_next().await {
            match stopped {
                Ok(Ok(attempt_id)) => {
                    let ended = ended.remove(&attempt_id);
                    if !self.wait_for_cleanup(&attempt_id, ended).await {
                        self.forget(&attempt_id).await;
                    }
                }
                Ok(Err(attempt_id)) => {
                    alive.insert(attempt_id);
                }
                Err(_) => {}
            }
        }
        sweep_connection_files(&self.settings.setup.connection_dir, &alive).await;
    }

    /// Sets aside the cleanup of an attempt the previous agent left, if the journal kept what
    /// it needs: it runs on the master's `Continue` (decision 248). Returns whether it did.
    pub(super) async fn wait_for_cleanup(
        &mut self,
        attempt_id: &WorkId,
        ended: Option<pb::Finished>,
    ) -> bool {
        let journal = self.journal.clone();
        let id = attempt_id.to_owned();
        let read = tokio::task::spawn_blocking(move || {
            Ok::<_, std::io::Error>((journal.kept(&id)?, journal.handles(&id)?))
        })
        .await;
        let (kept, journaled) = match read {
            Ok(Ok((Some(kept), handles))) => (kept, handles),
            Ok(Ok((None, _))) => return false,
            // Run without what it needs, it could report success and leave them behind: the
            // master ends its cleanup as not run, which fails the run.
            Ok(Err(error)) => {
                tracing::error!(%attempt_id, %error, "can't read a kept attempt; no cleanup here");
                return false;
            }
            Err(error) => {
                tracing::error!(%attempt_id, %error, "reading a kept attempt failed");
                return false;
            }
        };
        // A moved cleanup's handles came in its assignment, kept whole before it started.
        let handles = match kept.assign.cleanup_only.as_ref().map(moved_handles) {
            None => journaled,
            Some(Ok(handles)) => handles,
            Some(Err(error)) => {
                tracing::error!(%attempt_id, %error, "a moved cleanup's handles don't read");
                return false;
            }
        };
        let mut spec = match AttemptSpec::from_assign(&kept.assign, None) {
            Ok(spec) if spec.task.cleanup.is_some() => spec,
            Ok(_) => return false,
            Err(error) => {
                tracing::warn!(%attempt_id, %error, "can't read a kept attempt; its cleanup is lost");
                return false;
            }
        };
        spec.code_dir = kept.code_dir;
        spec.root_copies = kept.root_copies;
        // It calls schedr's API as its attempt did (B341: rebuilt without a caller, every call
        // answered 503).
        spec.api = Some(ApiCaller::of_attempt(&spec.attempt_id, self.api_send()));
        self.ask_for(&mut spec);
        // Its gate too: a later `CLEAN_REST` reaches its tries (Codex's review of B255).
        self.set_gate(&mut spec);
        spec.script_dir = kept.script_dir;
        if let Some(hash) = kept.code_hash {
            self.code_hashes.insert(attempt_id.to_owned(), hash);
        }
        self.remember_other_copies(&spec);
        let (stop, _) = Stops::new();
        self.running.insert(attempt_id.to_owned(), stop);
        let waiting = WaitingCleanup {
            spec,
            handles,
            ended,
            rest_from: None,
        };
        self.waiting.insert(attempt_id.to_owned(), waiting);
        true
    }

    /// The master said `Continue`: a cleanup the previous agent left starts; the task's end is
    /// reported first (`lost`, if it hadn't ended).
    pub(super) async fn start_waiting(
        &mut self,
        attempt_id: &WorkId,
        waiting: WaitingCleanup,
        to_master: &ToMaster,
    ) {
        let ended = waiting.ended.unwrap_or_else(|| restarted(attempt_id));
        let done = self.done_tx.clone();
        let on_spawn = self.done_tx.clone();
        let id = attempt_id.to_owned();
        let spawned: Spawned = Arc::new(move |identity, forked| {
            let _ = on_spawn.send(Done::Spawned {
                attempt_id: id.clone(),
                identity,
                forked,
            });
        });
        self.task_ended(ended.clone(), Some(to_master)).await;
        let executor = self.executor.clone();
        let (mut spec, handles) = (waiting.spec, waiting.handles);
        spec.cleanup_rest = waiting.rest_from;
        tokio::spawn(async move {
            let finished = executor.cleanup(spec, ended, handles, spawned).await;
            let _ = done.send(Done::Attempt(finished));
        });
    }

    /// A task with a cleanup ended: on disk, then reported.
    pub(super) async fn task_ended(
        &mut self,
        mut finished: pb::Finished,
        to_master: Option<&ToMaster>,
    ) {
        fit_result(&mut finished, self.master_limit);
        // A moved poke says itself which code it ended on (decision 335).
        if let (true, Some(hash)) = (
            finished.code_hash.is_empty(),
            self.code_hashes.get(finished.attempt_id.as_str()),
        ) {
            finished.code_hash.clone_from(hash);
        }
        let id = WorkId::new(finished.attempt_id.as_str());
        self.cleanup_room.remove(&id);
        let record = JournalRecord::Cleaning(finished.clone(), None);
        if let Err(error) = self.record(&id, record).await {
            tracing::warn!(attempt_id = %id, %error, "can't record the task's end");
        }
        self.cleaning.insert(id, finished.clone());
        if let Some(to_master) = to_master {
            let _ = to_master.send(task_ended_message(finished));
        }
    }

    /// Records `record` for an attempt in the journal.
    pub(super) async fn record(
        &self,
        attempt_id: &WorkId,
        record: JournalRecord,
    ) -> std::io::Result<()> {
        // What the writer holds first: a write of it queued there mustn't land after this.
        self.flush_journal().await;
        let journal = self.journal.clone();
        let attempt_id = attempt_id.to_owned();
        tokio::task::spawn_blocking(move || journal.write(&attempt_id, &record))
            .await
            .map_err(std::io::Error::other)?
    }

    /// A result the master has: no longer kept, the journal's gauge down by it.
    pub(super) fn acknowledged(&mut self, attempt_id: &WorkId) {
        if self.unacked.remove(attempt_id).is_some() {
            // Its files removed beside the loop (M5.2d): nothing waits on it.
            self.writer().submit(
                attempt_id,
                crate::journal_writer::Op::Remove,
                Journaled::Acknowledged,
            );
            self.set_slot_gauges();
        }
    }

    /// Removes an attempt from the journal; a failure is logged (the file is then reported
    /// again after a restart, and the master decides on it).
    /// The journal writer, started on first use (inside the runtime).
    pub(super) fn writer(&mut self) -> &crate::journal_writer::Writer<Journaled> {
        let (journal, done, stall) = (
            self.journal.clone(),
            self.done_tx.clone(),
            self.writer_stall,
        );
        self.writer.get_or_insert_with(|| {
            crate::journal_writer::Writer::start(
                journal,
                move |written| {
                    let _ = done.send(Done::Journaled(written));
                },
                stall,
            )
        })
    }

    /// The journal's write metric for `kind`, once per writer group.
    pub(super) fn journal_metric(&mut self, kind: &'static str, group: u64, took: Duration) {
        if self.metered.insert(kind, group) != Some(group) {
            self.metrics.journal_written(kind, took);
        }
    }

    /// Waits for every journal write handed to the writer to be on disk.
    pub(super) async fn flush_journal(&self) {
        if let Some(writer) = &self.writer {
            writer.flush().await;
        }
    }

    pub(super) async fn forget(&self, attempt_id: &WorkId) {
        // What the writer holds first: a write of it queued there mustn't land after this.
        self.flush_journal().await;
        let journal = self.journal.clone();
        let id = attempt_id.to_owned();
        let removed = tokio::task::spawn_blocking(move || journal.remove(&id))
            .await
            .map_err(std::io::Error::other)
            .and_then(|removed| removed);
        if let Err(error) = removed {
            tracing::warn!(%attempt_id, %error, "can't remove the attempt from the journal");
        }
    }

    /// A journal write the writer handled: what follows it now.
    pub(super) async fn journaled(
        &mut self,
        written: crate::journal_writer::Written<Journaled>,
        to_master: Option<&ToMaster>,
    ) {
        let crate::journal_writer::Written {
            attempt_id,
            then,
            result,
            took,
            group,
        } = written;
        match then {
            Journaled::Finished(finished) => {
                match result {
                    Ok(()) => self.journal_metric("results", group, took),
                    Err(error) => tracing::warn!(
                        %attempt_id,
                        %error,
                        "can't record the result; it is lost if the agent restarts before the \
                         master acknowledges it"
                    ),
                }
                self.result_recorded(*finished, to_master);
            }
            Journaled::Acknowledged => {
                if let Err(error) = result {
                    tracing::warn!(%attempt_id, %error, "can't remove the attempt from the journal");
                }
            }
            Journaled::Start(pending) => {
                if result.is_ok() {
                    self.journal_metric("start", group, took);
                }
                Box::pin(self.start_journaled(*pending, result, to_master)).await;
            }
            Journaled::Process { repeat } => {
                match result {
                    Ok(()) => self.journal_metric("process", group, took),
                    Err(error) => {
                        tracing::warn!(%attempt_id, %error, "can't record the task's process");
                    }
                }
                if repeat && let Some(to_master) = to_master {
                    let _ = to_master.send(forked_started(&attempt_id));
                }
            }
        }
    }

    /// Runs the cleanup of an attempt whose worker was lost (decision 243). Its task's result
    /// is the master's: what is reported here only stands for it.
    pub(super) async fn moved_cleanup(
        &mut self,
        spec: AttemptSpec,
        handles: Vec<CleanupHandle>,
        to_master: &ToMaster,
        received: std::time::Instant,
    ) {
        let id = spec.attempt_id.clone();
        let _ = to_master.send(wrap(worker_message::Message::Started(
            self.started(&id, pb::StartMethod::Spawn),
        )));
        self.metrics
            .assign_to_started
            .observe(received.elapsed().as_secs_f64());
        let (stop, _) = Stops::new();
        self.running.insert(id.clone(), stop);
        self.set_slot_gauges();
        let waiting = WaitingCleanup {
            spec,
            handles,
            ended: None,
            rest_from: None,
        };
        self.start_waiting(&id, waiting, to_master).await;
    }

    /// A cleanup's assignment kept beside its journal record (to run it again after a
    /// restart, decision 248); nothing for a task without a cleanup.
    pub(super) async fn keep_for_cleanup(&self, prepared: &Prepared) -> std::io::Result<()> {
        let Prepared {
            assign,
            spec,
            external,
            ..
        } = prepared;
        if spec.task.cleanup.is_none() {
            return Ok(());
        }
        let mut assign = assign.clone();
        if let Some(inputs) = external {
            assign.inputs_json.clone_from(inputs);
            assign.inputs_external = false;
        }
        let kept = KeptAttempt {
            assign,
            code_dir: spec.code_dir.clone(),
            code_hash: self.code_hash_of(spec),
            root_copies: spec.root_copies.clone(),
            script_dir: spec.script_dir.clone(),
        };
        let journal = self.journal.clone();
        let id = spec.attempt_id.clone();
        tokio::task::spawn_blocking(move || journal.keep(&id, &kept))
            .await
            .map_err(std::io::Error::other)
            .and_then(|kept| kept)
    }

    /// Whether this worker cleans the rest of attempt `id`'s handles (`CLEAN_REST`, B169).
    pub(super) fn cleaning_rest(&self, id: &str) -> bool {
        self.rest_cleaning.contains(id)
    }

    /// How many cleanup handles attempt `id` has journaled: the master compares it with what
    /// it has (B169). Read from the journal, which has a handle before the loop hears of it
    /// (Codex's review of B169: a `Register` built in between said one fewer).
    pub(super) fn handle_count(&self, id: &WorkId) -> u32 {
        let waiting = self.waiting.get(id).map_or(0, |w| w.handles.len());
        let journaled = self.journal.handles(id).map_or_else(
            |error| {
                tracing::warn!(attempt_id = %id, %error, "can't read the journaled handles");
                0
            },
            |handles| handles.len(),
        );
        u32::try_from(journaled.max(waiting)).unwrap_or(u32::MAX)
    }

    pub(super) fn journal_entries(&self) -> Vec<pb::JournalEntry> {
        let running = self.running.keys().map(|id| pb::JournalEntry {
            attempt_id: id.to_string(),
            state: pb::JournalState::Running.into(),
            handles: self.handle_count(id),
        });
        let finished = self.unacked.keys().map(|id| pb::JournalEntry {
            attempt_id: id.to_string(),
            state: pb::JournalState::Finished.into(),
            handles: self.handle_count(id),
        });
        running.chain(finished).collect()
    }
}
