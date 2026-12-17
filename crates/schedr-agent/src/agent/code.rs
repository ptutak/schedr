//! Code, parse jobs and connections: the roots' hashes reported, parses run and connection
//! jobs.

use super::{
    AGENT_VERSION, Acks, Agent, Arc, AttemptSpec, Channel, ConnectionJob, Done, Duration, Executor,
    Instant, MESSAGE_OVERHEAD, MasterClient, ParseCode, ParsedFile, Path, Poll, Registry,
    RootWatcher, Spawned, ToMaster, WorkerSetup, parse_upload_parts, parsed_file_to_proto, pb,
    worker_message, wrap,
};
use schedr_model::WorkId;

/// A root's hash as reported, of its kind: a script root or a DAG root.
/// A reported hash made from a root's content hash: `kind` (`script` or `dag`) and the
/// reported hashes of the script roots it uses, by name, folded in (decision 301; B167).
#[must_use]
pub fn fold_hash(kind: &str, content: &str, used: &[(String, String)]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(kind.as_bytes());
    hasher.update(b"\n");
    hasher.update(content.as_bytes());
    for (name, hash) in used {
        hasher.update(b"\n");
        hasher.update(name.as_bytes());
        hasher.update(b"=");
        hasher.update(hash.as_bytes());
    }
    let digest = hasher.finalize();
    let mut text = String::with_capacity(crate::scan::HASH_PREFIX.len() + 64);
    text.push_str(crate::scan::HASH_PREFIX);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(text, "{byte:02x}");
    }
    text
}

pub(super) fn root_hash(setup: &WorkerSetup, name: &str, hash: &str) -> pb::RootHash {
    let kind = if setup.script_roots.contains_key(name) {
        pb::RootKind::Script
    } else {
        pb::RootKind::Dag
    };
    pb::RootHash {
        kind: kind.into(),
        root: name.to_owned(),
        content_hash: hash.to_owned(),
    }
}

/// A parsed file as uploaded: itself, or, when it is too big for the master's message
/// `limit`, an import error saying so and naming the setting (B35).
pub(super) fn fitted_file(file: pb::ParsedFile, limit: usize) -> pb::ParsedFile {
    let size = prost::Message::encoded_len(&file);
    if size.saturating_add(MESSAGE_OVERHEAD) <= limit {
        return file;
    }
    let message = format!(
        "the file's parse result is {size} bytes, more than the master accepts ({limit} \
         bytes, [grpc] max_message_size): raise the setting, or split the file"
    );
    tracing::error!(path = file.path.as_str(), %message, "parsed file not uploaded");
    pb::ParsedFile {
        path: file.path,
        dag_json: Vec::new(),
        import_error: Some(pb::ImportError {
            exception: schedr_model::runner::PARSE_RESULT_TOO_LARGE_EXCEPTION.to_owned(),
            message,
            traceback: String::new(),
        }),
        connection_json: Vec::new(),
        // Kept: its DAG root still uses them (decision 304).
        script_roots: file.script_roots,
    }
}

impl<E: Executor> Agent<E> {
    /// The roots' hashes once each has settled; `None` once a drain finished meanwhile: the
    /// waits go through [`Self::offline`], so a root that never settles doesn't hold a stop
    /// (B151).
    pub(super) async fn hashes(&mut self) -> Option<Vec<pb::RootHash>> {
        let names: Vec<String> = self.watchers.keys().cloned().collect();
        for name in names {
            while let Some(watcher) = self.watchers.get_mut(&name) {
                if watcher.hash().is_some() {
                    break;
                }
                let wait = match watcher.poll(Instant::now()) {
                    Ok(Poll::Settling(wait)) => Some(wait),
                    Ok(_) => None,
                    Err(error) => {
                        tracing::warn!(root = name.as_str(), %error, "can't scan the root");
                        Some(self.settings.poll_interval)
                    }
                };
                if let Some(wait) = wait
                    && self
                        .waiting_for(tokio::time::sleep(wait), Acks::Awaited)
                        .await
                        .is_none()
                {
                    return None;
                }
            }
        }
        self.reported = self
            .watchers
            .keys()
            .filter_map(|name| Some((name.clone(), self.reported_hash(name)?)))
            .collect();
        Some(
            self.reported
                .iter()
                .map(|(name, hash)| root_hash(&self.settings.setup, name, hash))
                .collect(),
        )
    }

    /// The hash this worker reports for root `name`, `None` before its first scan or for a
    /// DAG root it can't offer (decision 303). A script root's is its content hash marked as
    /// a script root's, so a parse of the same files as a DAG root never counts for it
    /// (B167); a DAG root's folds in the reported hashes of the script roots it uses (decision
    /// 301) and the content hashes of the other DAG roots, all on its `sys.path` (decision 327,
    /// B173), so a change to any of them is new code for it.
    pub(super) fn reported_hash(&self, name: &str) -> Option<String> {
        let content = self.watchers.get(name)?.hash()?;
        let scripts = &self.settings.setup.script_roots;
        if scripts.contains_key(name) {
            return Some(fold_hash("script", content, &[]));
        }
        let mut folded = Vec::new();
        // Their content hashes, not their reported ones: DAG roots can import each other.
        for other in self
            .settings
            .setup
            .roots
            .keys()
            .filter(|other| *other != name)
        {
            let hash = self.watchers.get(other)?.hash()?;
            folded.push((format!("dag:{other}"), hash.to_owned()));
        }
        for script in self.uses.get(name).into_iter().flatten() {
            if !scripts.contains_key(script) {
                return None;
            }
            folded.push((script.clone(), self.reported_hash(script)?));
        }
        if folded.is_empty() {
            return Some(content.to_owned());
        }
        Some(fold_hash("dag", content, &folded))
    }

    /// Reports each root whose hash changed since it was last reported: a new hash, or an
    /// empty one for a root withdrawn (decision 303).
    pub(super) fn report_changes(&mut self, to_master: &ToMaster) {
        self.executor.code_changed(
            self.watchers
                .iter()
                .filter(|(name, _)| !self.settings.setup.script_roots.contains_key(*name))
                .filter_map(|(name, watcher)| {
                    Some((name.clone(), watcher.code_dir()?.to_path_buf()))
                })
                .collect(),
        );
        let names: Vec<String> = self.watchers.keys().cloned().collect();
        for name in names {
            let now = self.reported_hash(&name);
            if now.as_ref() == self.reported.get(&name) {
                continue;
            }
            if now.is_none() {
                let missing: Vec<&str> = self
                    .uses
                    .get(&name)
                    .into_iter()
                    .flatten()
                    .filter(|script| !self.settings.setup.script_roots.contains_key(*script))
                    .map(String::as_str)
                    .collect();
                tracing::warn!(
                    root = name.as_str(),
                    missing = missing.join(", "),
                    "DAG root withdrawn: its DAGs use script roots this worker doesn't have"
                );
            }
            let hash = now.clone().unwrap_or_default();
            match now {
                Some(hash) => self.reported.insert(name.clone(), hash),
                None => self.reported.remove(&name),
            };
            self.stop_parses_of_other_code(&name, &hash);
            let changed = worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged {
                root: Some(root_hash(&self.settings.setup, &name, &hash)),
            });
            let _ = to_master.send(wrap(changed));
        }
    }

    /// Stops the running parses of root `name` other than of `hash` (its code now, empty when
    /// withdrawn): their code isn't this worker's any more.
    pub(super) fn stop_parses_of_other_code(&mut self, name: &str, hash: &str) {
        let others: Vec<(String, String)> = self
            .parse_stops
            .keys()
            .filter(|(root, of)| root == name && of != hash)
            .cloned()
            .collect();
        for key in others {
            if let Some(stop) = self.parse_stops.remove(&key) {
                tracing::debug!(
                    root = name,
                    hash = key.1.as_str(),
                    "parse of old code stopped"
                );
                let _ = stop.send(());
            }
        }
    }

    /// The master said which script roots each DAG root uses (decision 304).
    pub(super) fn set_uses(&mut self, roots: Vec<pb::RootUses>, to_master: &ToMaster) {
        self.uses = roots
            .into_iter()
            .map(|uses| (uses.root, uses.script_roots.into_iter().collect()))
            .collect();
        self.report_changes(to_master);
    }

    /// The hash of the code `spec` was planned against.
    pub(super) fn code_hash_of(&self, spec: &AttemptSpec) -> Option<String> {
        self.watchers
            .get(&spec.dag_root)
            .and_then(RootWatcher::hash)
            .map(str::to_owned)
    }

    pub(super) fn release_code(&mut self, id: &str) -> Option<String> {
        self.other_copies.remove(id);
        self.rest_cleaning.remove(id);
        self.code_hashes.remove(id)
    }

    /// Notes the hash of the task's root now, for its `Finished`.
    pub(super) fn remember_code(&mut self, assign: &pb::AssignTask, spec: &AttemptSpec) {
        self.remember_other_copies(spec);
        if let Some(hash) = assign
            .dag_file
            .as_ref()
            .and_then(|f| self.watchers.get(&f.root))
            .and_then(RootWatcher::hash)
        {
            self.code_hashes
                .insert(spec.attempt_id.clone(), hash.to_owned());
        }
    }

    /// Keeps the other roots' copies a task was planned against while it runs: its script
    /// root's, the other DAG roots' on its `sys.path` (held by their folder, named after the
    /// hash).
    pub(super) fn remember_other_copies(&mut self, spec: &AttemptSpec) {
        let held: Vec<String> = spec
            .root_copies
            .values()
            .chain(&spec.script_dir)
            .filter_map(|dir| Some(dir.file_name()?.to_string_lossy().into_owned()))
            .collect();
        if !held.is_empty() {
            self.other_copies.insert(spec.attempt_id.clone(), held);
        }
    }

    pub(super) fn watch(&mut self, to_master: &ToMaster) {
        let mut changed_any = false;
        for (name, watcher) in &mut self.watchers {
            match watcher.poll(Instant::now()) {
                Ok(Poll::Changed { .. }) => changed_any = true,
                Ok(_) => {}
                Err(error) => tracing::warn!(root = name.as_str(), %error, "can't scan the root"),
            }
        }
        if changed_any {
            // A script root's change is new code for the DAG roots using it too (decision 301).
            self.report_changes(to_master);
            // The previous code's copy, unless something still runs from it.
            self.collect_code();
        }
    }

    /// Whether the task's root is here at the hash the master expects.
    pub(super) fn has_expected_code(&self, assign: &pb::AssignTask) -> bool {
        let expected = assign.expected_code_hash.as_str();
        !expected.is_empty()
            && assign
                .dag_file
                .as_ref()
                .and_then(|f| self.reported_hash(&f.root))
                .as_deref()
                == Some(expected)
    }

    /// Why the task's root here isn't the code the master expects (`None` when it is, or
    /// when the root isn't here at all: planning rejects that).
    pub(super) fn code_mismatch(&self, assign: &pb::AssignTask) -> Option<String> {
        let root = assign.dag_file.as_ref()?.root.as_str();
        let scanned = self
            .watchers
            .get(root)
            .and_then(RootWatcher::hash)
            .is_some();
        let Some(here) = self.reported_hash(root) else {
            // Withdrawn (303): it lacks a script root the root uses, so runs none of its tasks.
            return scanned.then(|| {
                format!(
                    "root `{root}` is withdrawn here: a script root it uses isn't on this worker"
                )
            });
        };
        let expected = assign.expected_code_hash.as_str();
        (!expected.is_empty() && here != expected)
            .then(|| format!("root `{root}` here is at {here}, the task expects {expected}"))
    }

    /// Removes the copies of code (decision 102) nothing needs any more: each root's but its
    /// current hash's and those a running attempt or parse job imports from.
    pub(super) fn collect_code(&self) {
        let mut in_use: std::collections::BTreeSet<String> = self
            .code_hashes
            .values()
            .chain(self.other_copies.values().flatten())
            .chain(self.parsing.keys())
            .map(|hash| hash.replace(':', "-"))
            .collect();
        in_use.extend(self.executor.code_in_use());
        for watcher in self.watchers.values() {
            let Ok(entries) = std::fs::read_dir(watcher.store()) else {
                continue;
            };
            let current = watcher.code_dir();
            for entry in entries.flatten() {
                let path = entry.path();
                let name = entry.file_name().to_string_lossy().into_owned();
                if Some(path.as_path()) == current || in_use.contains(&name) {
                    continue;
                }
                if let Err(error) = crate::scan::remove_capture(&path) {
                    tracing::warn!(path = %path.display(), %error, "can't remove old DAG code");
                }
            }
        }
    }

    pub(super) fn parse(&mut self, job: pb::AssignParse) {
        let Some(root) = job.root else {
            return;
        };
        if self.drain.is_some() {
            // Sent before the master knew: it gives the job to another worker.
            tracing::info!(
                root = root.root.as_str(),
                "parse job while draining; left to others"
            );
            return;
        }
        let Some(watcher) = self.watchers.get(&root.root) else {
            tracing::warn!(
                root = root.root.as_str(),
                "parse job for a root this worker doesn't have"
            );
            return;
        };
        if self.reported_hash(&root.root).as_deref() != Some(root.content_hash.as_str()) {
            // The root changed since: its new hash was (or will be) reported.
            return;
        }
        let Some(copy) = watcher.hash().map(str::to_owned) else {
            return;
        };
        let (Some(snapshot), Some(code)) = (watcher.snapshot(), watcher.code_dir()) else {
            return;
        };
        if !self
            .parses_running
            .insert((root.root.clone(), root.content_hash.clone()))
        {
            tracing::debug!(root = root.root.as_str(), "parse job already running");
            return;
        }
        // The copy of the code that hash is of (decision 102), not the configured path, which
        // git-sync may have moved on (B58).
        let mut files = snapshot.python_files();
        // Only the files chosen, for `schedr dags test` of one file (decision 117).
        if let Some(only) = self.settings.setup.parse_only.get(&root.root) {
            files.retain(|file| only.contains(file));
        }
        let dir = code.to_path_buf();
        let done = self.done_tx.clone();
        if self.settings.setup.script_roots.contains_key(&root.root) {
            // Read here, in Rust, never imported (decision 293).
            let files: Vec<String> = snapshot.files().keys().cloned().collect();
            let wanted: Vec<String> = files
                .iter()
                .filter(|file| crate::jobs::is_config(file))
                .cloned()
                .collect();
            *self.parsing.entry(copy.clone()).or_default() += 1;
            tokio::task::spawn_blocking(move || {
                let parsed = crate::jobs::read_root(&root.root, &dir, (&files, &wanted), None);
                let _ = done.send(Done::Parse {
                    job_id: job.parse_job_id,
                    root,
                    copies: vec![copy],
                    files: Ok(parsed),
                    stopped: false,
                });
            });
            return;
        }
        let (code, mut copies) = self.parse_code(&root.root);
        copies.push(copy);
        for copy in &copies {
            *self.parsing.entry(copy.clone()).or_default() += 1;
        }
        let executor = self.executor.clone();
        let (stop, mut stopped) = tokio::sync::oneshot::channel();
        self.parse_stops
            .insert((root.root.clone(), root.content_hash.clone()), stop);
        tokio::spawn(async move {
            // Stopped: the parse dropped, its runners with it (they are killed on drop).
            let (files, stopped) = tokio::select! {
                parsed = executor.parse(root.root.clone(), dir, files, code) => (parsed, false),
                Ok(()) = &mut stopped => (Err("stopped: the root's code moved on".to_owned()), true),
            };
            let _ = done.send(Done::Parse {
                job_id: job.parse_job_id,
                root,
                copies,
                files,
                stopped,
            });
        });
    }

    /// The copies of the other roots a parse of `root` sees (script roots for a
    /// `ScriptOperator`, DAG roots on `sys.path`), with their content hashes to hold meanwhile.
    pub(super) fn parse_code(&self, root: &str) -> (ParseCode, Vec<String>) {
        let mut code = ParseCode::default();
        let mut held = Vec::new();
        for (name, watcher) in &self.watchers {
            let (Some(hash), Some(dir)) = (watcher.hash(), watcher.code_dir()) else {
                continue;
            };
            if name == root {
                continue;
            }
            if let Some(configured) = self.settings.setup.script_roots.get(name) {
                code.scripts.insert(
                    name.clone(),
                    crate::jobs::ScriptRoot {
                        configured: configured.clone(),
                        copy: dir.to_path_buf(),
                    },
                );
            } else {
                code.roots.insert(name.clone(), dir.to_path_buf());
            }
            held.push(hash.to_owned());
        }
        (code, held)
    }

    /// A connections job (decisions 174, 193): run beside the tasks, no slot, one at a time;
    /// a job this worker can't run is answered with why.
    pub(super) fn connection_job(&mut self, job: pb::ConnectionJob) {
        let job_id = job.job_id.clone();
        let root = job.root.unwrap_or_default();
        let registry: Registry = match serde_json::from_slice(&job.connections_json) {
            Ok(registry) => registry,
            Err(e) => {
                tracing::warn!(job_id, error = %e, "a connections job that doesn't read");
                return;
            }
        };
        // The copy of the code it was sent for (a test imports from it), held meanwhile.
        let watcher = self.watchers.get(&root.root);
        let current = self.reported_hash(&root.root).as_deref() == Some(root.content_hash.as_str());
        let code_dir = watcher
            .filter(|_| current)
            .and_then(|w| w.code_dir().map(Path::to_path_buf));
        // The copy's content hash, by which it is kept meanwhile.
        let hash = code_dir
            .as_ref()
            .and_then(|_| watcher.and_then(RootWatcher::hash).map(str::to_owned));
        if let Some(hash) = &hash {
            *self.parsing.entry(hash.clone()).or_default() += 1;
        }
        let test = job
            .test
            .map(|t| (t.name, Duration::from_millis(t.timeout_ms)));
        if test.is_some() && code_dir.is_none() {
            let name = test.map(|(name, _)| name).unwrap_or_default();
            let why = format!(
                "this worker no longer has root `{}` at the code it was sent for: try again",
                root.root
            );
            let _ = self.done_tx.send(Done::Connections {
                job_id,
                hash,
                attempt_id: None,
                reports: vec![crate::connection_jobs::failed(&name, why)],
            });
            return;
        }
        // Its time counts from now, its wait for its turn included: the caller waits no
        // longer than that and a margin.
        let allowed = test.as_ref().map_or(
            Duration::from_millis(schedr_model::commands::CONNECTION_CHECK_TIMEOUT_MS),
            |(_, timeout)| *timeout,
        );
        let deadline = tokio::time::Instant::now() + allowed;
        // A name of its own for its folders and its journal record.
        let attempt_id = WorkId::new(format!(
            "connection-test-{}",
            jiff::Timestamp::now().as_nanosecond()
        ));
        let tested = test.is_some().then(|| attempt_id.clone());
        let job = ConnectionJob {
            root: root.root,
            code_dir,
            registry: Arc::new(registry),
            test,
            cancel_grace: self.settings.setup.timeouts.connection_cancel_grace,
            attempt_id: attempt_id.clone(),
            deadline,
        };
        let executor = self.executor.clone();
        let done = self.done_tx.clone();
        let on_spawn = self.done_tx.clone();
        // Recorded as an attempt's process: a worker killed meanwhile stops it on its start.
        let spawned: Spawned = Arc::new(move |identity, _| {
            let _ = on_spawn.send(Done::Spawned {
                attempt_id: attempt_id.clone(),
                identity,
                forked: false,
            });
        });
        let one_at_a_time = Arc::clone(&self.connection_jobs);
        tokio::spawn(async move {
            let reports = match tokio::time::timeout_at(deadline, one_at_a_time.lock()).await {
                Ok(_turn) => executor.connection_job(job, spawned).await,
                Err(_) => job
                    .registry
                    .names()
                    .map(|name| {
                        crate::connection_jobs::failed(
                            name,
                            crate::connection_jobs::out_of_time(
                                "wait for its turn (one connections job at a time per worker)",
                            ),
                        )
                    })
                    .collect(),
            };
            let _ = done.send(Done::Connections {
                job_id,
                hash,
                attempt_id: tested,
                reports,
            });
        });
    }

    /// A connections job ended: its code and journal record let go, its answer sent (kept
    /// while no master listens).
    pub(super) async fn connections_done(
        &mut self,
        job_id: String,
        hash: Option<String>,
        attempt_id: Option<WorkId>,
        reports: &[schedr_model::commands::ConnectionReport],
        to_master: Option<&ToMaster>,
    ) {
        if let Some(attempt_id) = attempt_id {
            self.forget(&attempt_id).await;
        }
        if let Some(hash) = hash
            && let Some(count) = self.parsing.get_mut(&hash)
        {
            *count -= 1;
            if *count == 0 {
                self.parsing.remove(&hash);
            }
            self.collect_code();
        }
        let report_json = reports
            .iter()
            .filter_map(|report| serde_json::to_vec(report).ok())
            .collect();
        let done = pb::ConnectionJobDone {
            job_id,
            report_json,
        };
        if let Some(to_master) = to_master {
            let _ = to_master.send(wrap(worker_message::Message::ConnectionJobDone(done)));
        } else {
            // Sent once registered again (the master drops an answer it gave up on).
            if self.unsent_answers.len() >= self.settings.setup.timeouts.unsent_connection_answers {
                self.unsent_answers.pop_front();
            }
            self.unsent_answers.push_back(done);
        }
    }

    /// Uploads a parse job's result over `link`, or says why it can't.
    pub(super) fn report_parse(
        &self,
        job_id: String,
        root: pb::RootHash,
        files: Result<Vec<ParsedFile>, String>,
        link: Option<(&ToMaster, &mut MasterClient<Channel>)>,
    ) {
        match (files, link) {
            (Ok(_), None) => tracing::warn!(
                root = root.root.as_str(),
                "parse result dropped: no master connection (the job is given out again)"
            ),
            (Ok(files), Some((_, client))) => {
                let limit = self.master_limit;
                let result = pb::ParseResult {
                    parse_job_id: job_id,
                    worker_id: self.settings.worker_id.to_string(),
                    root: Some(root),
                    schedr_version: AGENT_VERSION.to_owned(),
                    files: files
                        .iter()
                        .map(|file| fitted_file(parsed_file_to_proto(file), limit))
                        .collect(),
                };
                // In a task of its own: a large root's upload takes a while, and the
                // session's loop must keep sending heartbeats meanwhile (B34). A file a
                // message, so only one file's size counts against the limit (B35).
                let parts = tokio_stream::iter(parse_upload_parts(result));
                let mut client = client.clone();
                tokio::spawn(async move {
                    if let Err(status) = client.upload_parse_result(parts).await {
                        tracing::error!(%status, "parse result not uploaded");
                    }
                });
            }
            (Err(error), _) => {
                tracing::error!(root = root.root.as_str(), error, "parse job failed");
            }
        }
    }
}
