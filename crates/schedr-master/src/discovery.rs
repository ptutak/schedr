//! DAG discovery on the master: reported hashes, parse jobs, uploaded parses and the DAG list.
//!
//! A worker reports each root's content hash (at registration and on every change); a hash
//! with no stored parse for the worker's schedr version gets a parse job. Workers can report
//! different hashes for a root (git-sync not everywhere yet): its **current** parse is that of
//! the **newest code** an alive worker reports, newest meaning the hash workers **switched to
//! most recently** (recorded in the database, so a master restart decides the same). A switch
//! is a worker moving to **new code** (a hash not recorded yet) or **reverting** (to a hash
//! recorded before the one it left), judged by its own move, not by the current hash (decision
//! 113): a lagging worker catching up to a hash recorded later isn't one, and changes nothing.
//! A hash never seen before is newest when first reported. Workers on a hash newer than the current one (its parse on its way) may run the
//! root's tasks too: they have newer code still. Of that hash's parses, the one of the newest schedr version an alive worker
//! reporting it has is used (so after an upgrade the new parse takes over once stored). A
//! root no alive worker reports keeps its current parse.
//!
//! Each time a root's current parse changes, the DAG list is worked out again from every
//! root's current parse ([`catalog::plan`]) and the changes are stored. Only the newest code
//! runs (tasks go to workers on the current hash), so a worker on older code can't put a DAG
//! in conflict (see archive/PROJECT.md, DAG ID conflicts).

use schedr_model::WorkerId;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use jiff::Timestamp;
use schedr_db::dags::{DagChange, NewParse, StoredParse};
use schedr_db::{Database, DbError};
use schedr_model::SchedrVersion;
use schedr_model::connection::Registry;
use schedr_model::runner::{ErrorSummary, ParsedFile};

use crate::catalog::{self, Source};
use crate::metrics::MasterMetrics;
use crate::parse_jobs::{ParseAssignment, ParseJobs, ParseKey};
use crate::quiet::{WakeReason, Wakes};
use crate::validate::{Checks, validate_files};

#[cfg(test)]
mod tests;

/// A parse result uploaded by a worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseUpload {
    /// The worker that parsed it.
    pub worker_id: WorkerId,
    /// What was parsed.
    pub key: ParseKey,
    /// Its files.
    pub files: Vec<ParsedFile>,
    /// The secret storages the worker has configured; none when unknown (nothing checked).
    pub secret_storages: Option<crate::validate::WorkerStorages>,
    /// The extensions the connected workers offer, by name and version; none when unknown.
    pub extensions: Option<BTreeSet<crate::workers::ExtensionRef>>,
}

/// A root's code at a content hash, whose parses are kept by it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct CodeRef {
    root: String,
    content_hash: String,
}

impl CodeRef {
    fn new(root: &str, content_hash: &str) -> Self {
        Self {
            root: root.to_owned(),
            content_hash: content_hash.to_owned(),
        }
    }
}

/// The master's view of DAG discovery.
#[derive(Debug)]
pub struct Discovery {
    db: Database,
    /// Marks waking the DAGs it defines anew.
    wakes: Wakes,
    master: SchedrVersion,
    /// The master's message limit: a task whose output can't fit it is refused (B33).
    max_message_size: usize,
    /// `[notifications]`: DAGs' `notify=` is checked against it.
    notifications: std::sync::Arc<crate::notifications::Notifications>,
    /// The names of `[parcels.contacts]`, checked against `Parcel(to=Contact(...))`.
    contacts: BTreeSet<String>,
    /// The master's problems: depots whose readers disagree are one (decision note 124).
    problems: crate::problems::Problems,
    /// The depots' disagreement last warned of, so a refresh warns only of a change.
    depots_warned: Option<String>,
    jobs: ParseJobs,
    /// What each alive worker last reported for each root.
    reports: BTreeMap<WorkerId, BTreeMap<String, ParseKey>>,
    /// Each root's current parse.
    current: BTreeMap<String, Current>,
    /// The hashes reported for each root when it was last decided (for the mixed-code
    /// warning).
    hashes: BTreeMap<String, BTreeSet<String>>,
    /// When workers last switched to each hash of a root (read once per root, then kept).
    switches: BTreeMap<String, BTreeMap<String, Timestamp>>,
    /// The stored parses of each (root, hash) (read once, dropped when one is stored or no
    /// worker reports the hash any more).
    parses: BTreeMap<CodeRef, Vec<StoredParse>>,
    /// Each root's hashes whose workers may run its tasks: the current one, and newer ones
    /// whose parse is on its way.
    accepted: BTreeMap<String, BTreeSet<String>>,
    /// Workers that take no parse jobs (draining or drained).
    no_parse: BTreeSet<WorkerId>,
    /// Each root's connections from its current parse (decision 174); a task's assignment
    /// carries those it declares.
    registries: BTreeMap<String, Arc<Registry>>,
    /// The script roots each DAG root's current parse asked about (decision 304); a root
    /// asking none isn't in it.
    script_uses: ScriptUses,
}

/// The script roots each DAG root uses (decision 304), by DAG root.
pub type ScriptUses = BTreeMap<String, BTreeSet<String>>;

/// What discovery keeps in memory, copied by [`Discovery::memory`] to put back when the
/// transaction its changes were part of rolls back (B91).
#[derive(Debug, Clone)]
pub struct Memory {
    jobs: ParseJobs,
    reports: BTreeMap<WorkerId, BTreeMap<String, ParseKey>>,
    current: BTreeMap<String, Current>,
    hashes: BTreeMap<String, BTreeSet<String>>,
    switches: BTreeMap<String, BTreeMap<String, Timestamp>>,
    parses: BTreeMap<CodeRef, Vec<StoredParse>>,
    accepted: BTreeMap<String, BTreeSet<String>>,
    no_parse: BTreeSet<WorkerId>,
    registries: BTreeMap<String, Arc<Registry>>,
    script_uses: ScriptUses,
}

/// A root's current parse.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Current {
    parse_id: String,
    content_hash: String,
    schedr_version: Option<SchedrVersion>,
}

impl Discovery {
    /// Counts parse jobs in `metrics`.
    pub fn set_metrics(&mut self, metrics: MasterMetrics) {
        self.jobs.set_metrics(metrics);
    }

    /// Wakes the DAGs it defines anew (a new version, or back) through `wakes`.
    pub fn set_wakes(&mut self, wakes: Wakes) {
        self.wakes = wakes;
    }

    /// Reports its problems (depots whose readers disagree) to `problems`.
    pub fn set_problems(&mut self, problems: crate::problems::Problems) {
        self.problems = problems;
    }

    /// Checks DAGs' `notify=` against `notifications`.
    pub fn set_notifications(
        &mut self,
        notifications: std::sync::Arc<crate::notifications::Notifications>,
    ) {
        self.notifications = notifications;
    }

    /// Discovery over `db` for a master of version `master`, told by the master's `settings`
    /// (R1.5.2e): its parse jobs' timeout and retries, the message limit, the Parcels' contacts.
    #[must_use]
    pub fn of(db: Database, master: SchedrVersion, settings: &crate::core::Settings) -> Self {
        let jobs = ParseJobs::new(settings.parse_job_timeout).with_retry(
            settings.timings.parse_retry_first,
            settings.timings.parse_retry_max,
        );
        Self {
            max_message_size: settings.max_message_size,
            contacts: settings.dispatch.parcels.contacts.keys().cloned().collect(),
            ..Self::new(db, master, jobs)
        }
    }

    /// Discovery over a database, checking DAG JSON for a master of version `master`.
    #[must_use]
    pub fn new(db: Database, master: SchedrVersion, jobs: ParseJobs) -> Self {
        Self {
            db,
            master,
            max_message_size: crate::service::DEFAULT_MAX_MESSAGE_SIZE,
            notifications: std::sync::Arc::default(),
            contacts: BTreeSet::new(),
            problems: crate::problems::Problems::default(),
            depots_warned: None,
            jobs,
            reports: BTreeMap::new(),
            current: BTreeMap::new(),
            hashes: BTreeMap::new(),
            switches: BTreeMap::new(),
            parses: BTreeMap::new(),
            accepted: BTreeMap::new(),
            no_parse: BTreeSet::new(),
            registries: BTreeMap::new(),
            script_uses: ScriptUses::new(),
            wakes: Wakes::default(),
        }
    }

    /// A copy of what discovery keeps in memory, for [`Self::restore`].
    #[must_use]
    pub fn memory(&self) -> Memory {
        Memory {
            jobs: self.jobs.clone(),
            reports: self.reports.clone(),
            current: self.current.clone(),
            hashes: self.hashes.clone(),
            switches: self.switches.clone(),
            parses: self.parses.clone(),
            accepted: self.accepted.clone(),
            no_parse: self.no_parse.clone(),
            registries: self.registries.clone(),
            script_uses: self.script_uses.clone(),
        }
    }

    /// Puts back a copy taken by [`Self::memory`]: the work since was rolled back.
    pub fn restore(&mut self, memory: Memory) {
        let Memory {
            jobs,
            reports,
            current,
            hashes,
            switches,
            parses,
            accepted,
            no_parse,
            registries,
            script_uses,
        } = memory;
        self.jobs = jobs;
        self.reports = reports;
        self.current = current;
        self.hashes = hashes;
        self.switches = switches;
        self.parses = parses;
        self.accepted = accepted;
        self.no_parse = no_parse;
        self.registries = registries;
        self.script_uses = script_uses;
    }

    /// A worker drains (or is drained): it gets no parse jobs, and its unfinished ones go to
    /// other workers that reported the same hash. Returns those assignments.
    pub fn stop_parsing(&mut self, worker_id: &WorkerId, now: Timestamp) -> Vec<ParseAssignment> {
        self.no_parse.insert(worker_id.to_owned());
        self.jobs.worker_lost(worker_id, now)
    }

    /// A worker registers anew: its parse jobs are released ([`ParseJobs::release`]).
    pub fn release_jobs(&mut self, worker_id: &WorkerId) -> Vec<ParseKey> {
        self.jobs.release(worker_id)
    }

    /// The released jobs its registration didn't take back ([`ParseJobs::hand_out`]).
    pub fn hand_out(&mut self, keys: &[ParseKey], now: Timestamp) -> Vec<ParseAssignment> {
        self.jobs.hand_out(keys, now)
    }

    /// A worker takes parse jobs again (resumed, or registered anew): the hashes it reports
    /// that have no parse yet are requested again. Returns the jobs it gets.
    ///
    /// # Errors
    ///
    /// [`DbError`] if reading fails.
    pub async fn allow_parsing(
        &mut self,
        worker_id: &WorkerId,
        now: Timestamp,
    ) -> Result<Vec<ParseAssignment>, DbError> {
        if !self.no_parse.remove(worker_id) {
            return Ok(Vec::new());
        }
        let resumed = self.resume_parsing(worker_id, now).await;
        if resumed.is_err() {
            // Still drained, so a retry resumes it (B96); a job requested before the error
            // expires and goes out again.
            self.no_parse.insert(worker_id.to_owned());
        }
        resumed
    }

    /// The parse jobs of what `worker_id` reports, now that it takes them again.
    async fn resume_parsing(
        &mut self,
        worker_id: &WorkerId,
        now: Timestamp,
    ) -> Result<Vec<ParseAssignment>, DbError> {
        let keys: Vec<ParseKey> = self
            .reports
            .get(worker_id)
            .map(|roots| roots.values().cloned().collect())
            .unwrap_or_default();
        let mut jobs = Vec::new();
        for key in keys {
            let found = self
                .db
                .find_parse(&key.root, &key.content_hash, &key.schedr_version)
                .await?;
            match found {
                // No parse yet, or a retry planned (decision 72.2).
                None => jobs.extend(self.jobs.request(key, worker_id, now)),
                Some(_) if self.jobs.has(&key) => {
                    jobs.extend(self.jobs.request(key, worker_id, now));
                }
                // A parse that failed transiently, its retry unknown to a master restarted
                // while the worker was drained.
                Some(parse_id) => self.plan_stored_retry(key, &parse_id, now).await?,
            }
        }
        Ok(jobs)
    }

    /// Each root's current content hash, the hashes whose workers may run its tasks (the
    /// current one and newer ones whose parse is on its way), and the schedr version of the
    /// current parse (workers older than that don't get its tasks).
    pub fn current_code(
        &self,
    ) -> impl Iterator<Item = (&str, &str, &BTreeSet<String>, Option<SchedrVersion>)> {
        self.current.iter().filter_map(|(root, c)| {
            let accepted = self.accepted.get(root)?;
            Some((
                root.as_str(),
                c.content_hash.as_str(),
                accepted,
                c.schedr_version,
            ))
        })
    }

    /// The parse jobs not finished.
    #[must_use]
    pub const fn jobs(&self) -> &ParseJobs {
        &self.jobs
    }

    /// The parse jobs, to hand out again when a worker is lost or a job times out.
    pub const fn jobs_mut(&mut self) -> &mut ParseJobs {
        &mut self.jobs
    }

    /// A worker registered and reported its roots: they replace what it reported before (a
    /// root it no longer has stops counting), a change against its previous report can be a
    /// switch. Returns the parse jobs to send it.
    ///
    /// # Errors
    ///
    /// [`DbError`] if reading or storing fails.
    pub async fn registered(
        &mut self,
        worker_id: &WorkerId,
        keys: Vec<ParseKey>,
        now: Timestamp,
    ) -> Result<Vec<ParseAssignment>, DbError> {
        let previous = self.reports.remove(worker_id).unwrap_or_default();
        let mut roots: BTreeSet<String> = previous.keys().cloned().collect();
        // A root it no longer has: it can't parse its code any more (B97).
        for (root, key) in &previous {
            if !keys.iter().any(|k| &k.root == root) {
                self.jobs.moved_away(key, worker_id, now);
            }
        }
        let mut jobs = Vec::new();
        for key in keys {
            roots.insert(key.root.clone());
            jobs.extend(
                self.report(worker_id, previous.get(&key.root), key, now)
                    .await?,
            );
        }
        for root in &roots {
            self.decide(root, now).await?;
        }
        Ok(jobs)
    }

    /// A worker withdrew a root (decision 303: a DAG root using a script root it lacks): it
    /// neither parses it nor counts for its code any more, as if it had registered without it.
    ///
    /// # Errors
    ///
    /// [`DbError`] if reading or storing fails.
    pub async fn root_withdrawn(
        &mut self,
        worker_id: &WorkerId,
        root: &str,
        now: Timestamp,
    ) -> Result<(), DbError> {
        let Some(key) = self
            .reports
            .get_mut(worker_id)
            .and_then(|roots| roots.remove(root))
        else {
            return Ok(());
        };
        self.jobs.moved_away(&key, worker_id, now);
        self.decide(root, now).await
    }

    /// A worker reported a root's content hash. Returns the parse job to send it, if the hash
    /// needs one.
    ///
    /// # Errors
    ///
    /// [`DbError`] if reading or storing fails.
    pub async fn root_reported(
        &mut self,
        worker_id: &WorkerId,
        key: ParseKey,
        now: Timestamp,
    ) -> Result<Option<ParseAssignment>, DbError> {
        let previous = self
            .reports
            .get(worker_id)
            .and_then(|roots| roots.get(&key.root))
            .cloned();
        let root = key.root.clone();
        let job = self.report(worker_id, previous.as_ref(), key, now).await?;
        self.decide(&root, now).await?;
        Ok(job)
    }

    /// Records a worker's report of a root (`previous`: what it reported before); returns the
    /// parse job it needs, if any.
    async fn report(
        &mut self,
        worker_id: &WorkerId,
        previous: Option<&ParseKey>,
        key: ParseKey,
        now: Timestamp,
    ) -> Result<Option<ParseAssignment>, DbError> {
        // A switch: new code (a hash not recorded yet) or a revert (to a hash recorded before
        // the one left). Moving to a hash recorded later is catching up, not a switch: after a
        // restart a lagging worker reporting first would make its catch-up rank above the
        // newest code (B102). Decided by the move itself, not by the current or the newest
        // hash, which a worker leaving changes (decision 113).
        let switch_times = self.switches_of(&key.root).await?;
        let recorded = |hash: &String| switch_times.get(hash).map(|at| (*at, hash.clone()));
        let switched = previous.is_some_and(|p| {
            p.content_hash != key.content_hash
                && match (recorded(&key.content_hash), recorded(&p.content_hash)) {
                    (None, _) => true,
                    (Some(to), Some(from)) => to < from,
                    (Some(_), None) => false,
                }
        });
        self.record_switch(&key.root, &key.content_hash, switched, now)
            .await?;
        // Its earlier code's job (a retry) can't be parsed by it any more.
        if let Some(previous) = previous.filter(|p| **p != key) {
            self.jobs.moved_away(previous, worker_id, now);
        }
        self.reports
            .entry(worker_id.to_owned())
            .or_default()
            .insert(key.root.clone(), key.clone());
        let found = self
            .db
            .find_parse(&key.root, &key.content_hash, &key.schedr_version)
            .await?;
        Ok(match found {
            Some(_) if self.no_parse.contains(worker_id) => None,
            // A retry planned (decision 72.2): one more worker that can take it.
            Some(_) if self.jobs.has(&key) => self.jobs.request(key, worker_id, now),
            Some(parse_id) => {
                // After a master restart, a parse that failed transiently isn't planned again
                // yet.
                self.plan_stored_retry(key, &parse_id, now).await?;
                None
            }
            None if self.no_parse.contains(worker_id) => {
                self.jobs.wait(key);
                None
            }
            None => self.jobs.request(key, worker_id, now),
        })
    }

    /// A worker is gone (deregistered or lost): its reports no longer count.
    ///
    /// # Errors
    ///
    /// [`DbError`] if reading or storing fails.
    pub async fn worker_gone(
        &mut self,
        worker_id: &WorkerId,
        now: Timestamp,
    ) -> Result<(), DbError> {
        let Some(roots) = self.reports.remove(worker_id) else {
            return Ok(());
        };
        for root in roots.keys() {
            if let Err(error) = self.decide(root, now).await {
                // Its reports back, so a retry (the next lease check) decides again (B42).
                self.reports.insert(worker_id.to_owned(), roots);
                return Err(error);
            }
        }
        Ok(())
    }

    /// Plans the retry of a stored parse with files that failed transiently, unknown to this
    /// master (it restarted): it avoids the worker that parsed such a file, as stored with it
    /// (decision 93), while another can take it.
    async fn plan_stored_retry(
        &mut self,
        key: ParseKey,
        parse_id: &str,
        now: Timestamp,
    ) -> Result<(), DbError> {
        let files = self.db.parse_files(parse_id).await?;
        let Some(failed) = files
            .iter()
            .find(|f| f.error.as_ref().is_some_and(ErrorSummary::is_transient))
        else {
            return Ok(());
        };
        let workers = self.db.parse_file_workers(parse_id).await?;
        let candidates = self.candidates(&key);
        let failed_on = workers.get(&failed.path);
        self.jobs.retry(key, candidates, failed_on, now);
        Ok(())
    }

    /// The workers that report `key` and take parse jobs.
    fn candidates(&self, key: &ParseKey) -> BTreeSet<WorkerId> {
        self.reports
            .iter()
            .filter(|(worker, roots)| {
                !self.no_parse.contains(*worker) && roots.get(&key.root) == Some(key)
            })
            .map(|(worker, _)| worker.clone())
            .collect()
    }

    /// Whether `worker_id` may upload a parse of `key` (decision 520: a worker acts only on its
    /// own roots): the key it last reported for the root, or one whose job it holds or is a
    /// candidate of. Another's would define DAGs, their commands among them, for code it
    /// doesn't hold.
    #[must_use]
    pub fn may_upload(&self, worker_id: &WorkerId, key: &ParseKey) -> bool {
        self.reports
            .get(worker_id)
            .and_then(|roots| roots.get(&key.root))
            .is_some_and(|reported| reported == key)
            || self.jobs.concerns(key, worker_id)
    }

    /// Stores an uploaded parse (after validation) and finishes its job. If it is the parse of
    /// the root's reported hash, it becomes current and the DAG list is updated. Returns the
    /// stored parse's ID.
    ///
    /// When `key` has a stored parse, the upload is a **retry** (decision 72.2): it replaces
    /// only the stored files that failed transiently, so a file that loaded once keeps its
    /// result. Files that (still) failed transiently get another retry, after a delay.
    ///
    /// # Errors
    ///
    /// [`DbError`] if storing fails.
    pub async fn parse_uploaded(
        &mut self,
        upload: ParseUpload,
        now: Timestamp,
    ) -> Result<String, DbError> {
        let key = upload.key.clone();
        let stored = self
            .db
            .find_parse(&key.root, &key.content_hash, &key.schedr_version)
            .await?;
        let before = match &stored {
            Some(parse_id) => self.db.parse_files(parse_id).await?,
            None => Vec::new(),
        };
        let files = validate_files(
            &key.root,
            upload.files,
            &Checks {
                master: self.master,
                max_message_size: self.max_message_size,
                secret_storages: upload.secret_storages.as_ref(),
                notifications: Some(&self.notifications),
                extensions: upload.extensions.as_ref(),
                contacts: Some(&self.contacts),
            },
        );
        let key = &key;
        let (parse_id, files, retry) = if let Some(parse_id) = stored {
            let replaced = retried_files(&before, files);
            self.db
                .replace_parse_files(&parse_id, &replaced, &upload.worker_id, now)
                .await?;
            // A retry: the catalog is refreshed even when it replaced nothing, as a store
            // that committed but reported an error (its acknowledgement lost) left it behind,
            // and the same retry again finds nothing to replace (B100).
            (parse_id, None, true)
        } else {
            let parse_id = self
                .db
                .insert_parse(&NewParse {
                    root: &key.root,
                    content_hash: &key.content_hash,
                    schedr_version: &key.schedr_version,
                    worker_id: &upload.worker_id,
                    parsed_at: now,
                    files: &files,
                })
                .await?;
            (parse_id, Some(files), false)
        };
        let published = self
            .publish(&upload.key, &upload.worker_id, &parse_id, files, retry, now)
            .await;
        if published.is_err() {
            // Stored, but not taken into the catalog: the same upload again finds nothing
            // new to store, so the root is decided afresh then, as when a refresh fails
            // (B100).
            self.current.remove(&upload.key.root);
        }
        published.map(|()| parse_id)
    }

    /// Takes a stored upload into the catalog: plans retries of what failed transiently,
    /// decides the root and refreshes the DAG list, and finishes the job. `files` are the
    /// parse's files, `None` to read them back (a retry's, merged with the stored ones).
    async fn publish(
        &mut self,
        key: &ParseKey,
        worker_id: &WorkerId,
        parse_id: &str,
        files: Option<Vec<ParsedFile>>,
        retry: bool,
        now: Timestamp,
    ) -> Result<(), DbError> {
        let files = match files {
            Some(files) => files,
            None => self.db.parse_files(parse_id).await?,
        };
        let failed: Vec<&str> = files
            .iter()
            .filter(|f| f.error.as_ref().is_some_and(ErrorSummary::is_transient))
            .map(|f| f.path.as_str())
            .collect();
        if !failed.is_empty() {
            let candidates = self.candidates(key);
            self.jobs
                .retry(key.clone(), candidates, Some(worker_id), now);
            tracing::warn!(
                root = key.root.as_str(),
                content_hash = key.content_hash.as_str(),
                %worker_id,
                files = failed.join(", "),
                "files failed to import transiently (a timeout or a runner that died): parsed \
                 again later; their DAGs keep their last good version meanwhile, so a file \
                 that keeps failing doesn't take effect (see the import errors)"
            );
        }
        self.parses
            .remove(&CodeRef::new(&key.root, &key.content_hash));
        self.decide(&key.root, now).await?;
        // A retry changes the files of a parse that may already be current: `decide` sees no
        // new parse then.
        if retry
            && self
                .current
                .get(&key.root)
                .is_some_and(|c| c.parse_id == parse_id)
        {
            self.refresh_or_forget(&key.root, now).await?;
        }
        // Only now: a catalog that couldn't be updated leaves the job to expire and the code
        // to be parsed again (B94).
        if failed.is_empty() {
            self.jobs.finish(key);
        }
        Ok(())
    }

    /// Works out the DAG list from every root's current parse and stores the changes.
    /// Returns them.
    ///
    /// # Errors
    ///
    /// [`DbError`] if reading or storing fails.
    pub async fn refresh(&mut self, now: Timestamp) -> Result<Vec<DagChange>, DbError> {
        // Every root's current parse: a root no worker reported since this master started
        // keeps its stored one, so its DAGs still count (a conflict with them stays, B92).
        let mut current = self.db.current_parses().await?;
        for (root, c) in &self.current {
            current.insert(root.clone(), c.parse_id.clone());
        }
        let mut sources = Vec::with_capacity(current.len());
        for (root, parse_id) in current {
            sources.push(Source {
                root,
                files: self.db.parse_files(&parse_id).await?,
                parse_id,
            });
        }
        let changes = catalog::plan(&sources, &self.db.stored_dags().await?);
        self.registries = sources
            .iter()
            .map(|source| (source.root.clone(), Arc::new(Registry::of(&source.files))))
            .collect();
        self.script_uses = sources
            .iter()
            .filter_map(|source| {
                let used: BTreeSet<String> = source
                    .files
                    .iter()
                    .flat_map(|file| file.script_roots.iter().cloned())
                    .collect();
                (!used.is_empty()).then(|| (source.root.clone(), used))
            })
            .collect();
        if !changes.is_empty() {
            let listening = self.db.apply_dag_changes(&changes, now).await?;
            if !listening.added.is_empty() || !listening.dropped.is_empty() {
                // Decision 543: what the inbox listens to, logged as it changes.
                tracing::info!(
                    added = ?listening.added,
                    dropped = ?listening.dropped,
                    "the inbox listens to other names (a prefix ends with `.`)"
                );
            }
            for change in &changes {
                if let DagChange::Define { dag, .. } = change {
                    self.wakes.wake(&dag.id, WakeReason::NewVersion);
                }
            }
        }
        self.warn_disagreeing_depots().await?;
        Ok(changes)
    }

    /// The depots whose readers stored declare different read rules (decision note 124:
    /// parses aren't checked against each other; the depot is read `all`): a warning among the
    /// master's problems, shown in the Deployments page's Status block (the user, 2026-12-10),
    /// and in its log when it changes. Looked at each refresh, where every parse taking effect
    /// goes through (Codex's second review of DN121: only a Parcel's arrival warned, in the
    /// process receiving it).
    async fn warn_disagreeing_depots(&mut self) -> Result<(), DbError> {
        let mut disagreeing = Vec::new();
        for depot in self.db.depots(0).await? {
            let rules: BTreeSet<&str> = depot.readers.iter().map(|r| r.read_by.as_str()).collect();
            if rules.len() > 1 {
                let readers: Vec<String> = depot
                    .readers
                    .iter()
                    .map(|r| format!("{} reads it {}", r.dag_id, r.read_by.as_str()))
                    .collect();
                disagreeing.push(format!(
                    "depot `{}`'s readers declare different read rules ({})",
                    depot.depot,
                    readers.join(", ")
                ));
            }
        }
        let now = (!disagreeing.is_empty()).then(|| {
            format!(
                "{}: read `all`; declare each alike everywhere (one declaration imported where \
                 it is read)",
                disagreeing.join("; ")
            )
        });
        if now != self.depots_warned {
            match &now {
                Some(message) => {
                    tracing::warn!("{message}");
                    self.problems
                        .set(crate::problems::ProblemKind::Depots, false, message.clone());
                }
                None => self.problems.clear(crate::problems::ProblemKind::Depots),
            }
            self.depots_warned = now;
        }
        Ok(())
    }

    /// Records a report of `root` at `hash` (a switch, or a first report).
    async fn record_switch(
        &mut self,
        root: &str,
        hash: &str,
        switched: bool,
        now: Timestamp,
    ) -> Result<(), DbError> {
        let recorded = self.switches_of(root).await?;
        let known = recorded.contains_key(hash);
        if switched || !known {
            // Never before the root's latest switch, whatever the clock did (B93): the order
            // of switches is the order the master saw them in.
            let latest = recorded.values().max().copied();
            let at = latest
                .and_then(|t| t.checked_add(jiff::SignedDuration::from_micros(1)).ok())
                .map_or(now, |after| after.max(now));
            self.db.record_root_hash(root, hash, switched, at).await?;
            self.switches
                .entry(root.to_owned())
                .or_default()
                .insert(hash.to_owned(), at);
        }
        Ok(())
    }

    /// When workers last switched to each hash of `root`.
    async fn switches_of(&mut self, root: &str) -> Result<&BTreeMap<String, Timestamp>, DbError> {
        if !self.switches.contains_key(root) {
            let stored = self.db.root_hash_switches(root).await?;
            self.switches.insert(root.to_owned(), stored);
        }
        Ok(&self.switches[root])
    }

    /// The stored parses of (root, hash).
    async fn parses_of(&mut self, root: &str, hash: &str) -> Result<&Vec<StoredParse>, DbError> {
        let key = CodeRef::new(root, hash);
        if !self.parses.contains_key(&key) {
            let stored = self.db.parses_of(root, hash).await?;
            self.parses.insert(key.clone(), stored);
        }
        Ok(&self.parses[&key])
    }

    /// Decides a root's current parse from what alive workers report (see the module's
    /// documentation) and refreshes the DAG list if it changed.
    async fn decide(&mut self, root: &str, now: Timestamp) -> Result<(), DbError> {
        // Each reported hash, with the schedr versions of the workers reporting it.
        let mut reported: BTreeMap<&str, BTreeSet<Option<SchedrVersion>>> = BTreeMap::new();
        let mut by_hash: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for (worker, roots) in &self.reports {
            if let Some(key) = roots.get(root) {
                reported
                    .entry(&key.content_hash)
                    .or_default()
                    .insert(key.schedr_version.parse().ok());
                by_hash
                    .entry(&key.content_hash)
                    .or_default()
                    .push(worker.as_str());
            }
        }
        if reported.is_empty() {
            return Ok(());
        }
        let hashes: BTreeSet<String> = reported.keys().map(|h| (*h).to_owned()).collect();
        if hashes.len() > 1 && self.hashes.get(root) != Some(&hashes) {
            let detail: Vec<String> = by_hash
                .iter()
                .map(|(hash, workers)| format!("{hash} on {}", workers.join(", ")))
                .collect();
            tracing::warn!(
                root,
                "workers report {} code versions of the root ({}): its tasks go to the workers \
                 with the newest",
                hashes.len(),
                detail.join("; ")
            );
        }
        self.hashes.insert(root.to_owned(), hashes);
        let reported: Vec<(String, BTreeSet<Option<SchedrVersion>>)> = reported
            .into_iter()
            .map(|(h, v)| (h.to_owned(), v))
            .collect();
        let switches = self.switches_of(root).await?.clone();
        let mut newest: Option<(Option<Timestamp>, String, &StoredParse)> = None;
        let mut parses = Vec::with_capacity(reported.len());
        for (hash, _) in &reported {
            parses.push(self.parses_of(root, hash).await?.clone());
        }
        for ((hash, versions), parses) in reported.iter().zip(&parses) {
            let Some(parse) = usable(parses, versions) else {
                continue;
            };
            let at = switches.get(hash).copied();
            if newest.as_ref().is_none_or(|(t, h, _)| (at, hash) > (*t, h)) {
                newest = Some((at, hash.clone(), parse));
            }
        }
        // Parses of hashes nobody reports any more aren't needed.
        self.parses.retain(|code, _| {
            code.root != root || reported.iter().any(|(hash, _)| *hash == code.content_hash)
        });
        let Some((at, hash, parse)) = newest else {
            return Ok(());
        };
        let accepted: BTreeSet<String> = reported
            .iter()
            .map(|(h, _)| h)
            .filter(|h| **h == hash || switches.get(*h).copied() > at)
            .cloned()
            .collect();
        self.accepted.insert(root.to_owned(), accepted);
        let current = Current {
            parse_id: parse.id.clone(),
            content_hash: hash,
            schedr_version: parse.schedr_version.parse().ok(),
        };
        if self.current.get(root) != Some(&current) {
            // Written down for the API's import errors (decision 66).
            self.db
                .set_current_parse(root, &current.parse_id, now)
                .await?;
            self.current.insert(root.to_owned(), current);
            self.refresh_or_forget(root, now).await?;
        }
        Ok(())
    }

    /// Each root's connections from its current parse, as Registry JSON (decision 174).
    #[must_use]
    pub const fn registries(&self) -> &BTreeMap<String, Arc<Registry>> {
        &self.registries
    }

    /// The script roots each DAG root's current parse asked about (decision 304).
    #[must_use]
    pub const fn script_uses(&self) -> &ScriptUses {
        &self.script_uses
    }

    /// The script roots alive workers report now.
    #[must_use]
    pub fn reported_script_roots(&self) -> BTreeSet<String> {
        self.reports
            .values()
            .flat_map(BTreeMap::values)
            .filter(|key| key.kind == schedr_proto::pb::RootKind::Script)
            .map(|key| key.root.clone())
            .collect()
    }

    /// Refreshes the catalog; if that fails, forgets `root`'s current parse, so the next
    /// report of its code decides (and refreshes) again instead of finding nothing new.
    async fn refresh_or_forget(&mut self, root: &str, now: Timestamp) -> Result<(), DbError> {
        let refreshed = self.refresh(now).await;
        if refreshed.is_err() {
            self.current.remove(root);
        }
        refreshed.map(drop)
    }
}

/// Of a retry's `files`, those that replace the stored ones (`before`): where the stored file
/// failed transiently (or is missing), and the retry's result differs.
fn retried_files(before: &[ParsedFile], files: Vec<ParsedFile>) -> Vec<ParsedFile> {
    let before: BTreeMap<&str, &ParsedFile> = before.iter().map(|f| (f.path.as_str(), f)).collect();
    files
        .into_iter()
        .filter(|file| match before.get(file.path.as_str()) {
            None => true,
            Some(old) => {
                old.error.as_ref().is_some_and(ErrorSummary::is_transient)
                    && (old.dags != file.dags
                        || old.error != file.error
                        || old.connections != file.connections)
            }
        })
        .collect()
}

/// The parse to use of a hash's `parses`: the one of the newest schedr version among
/// `versions` (those of the workers reporting the hash), else the newest one no newer than
/// all of them; `None` when every parse is newer (the reporters' own parse is on its way).
fn usable<'a>(
    parses: &'a [StoredParse],
    versions: &BTreeSet<Option<SchedrVersion>>,
) -> Option<&'a StoredParse> {
    let highest = versions.iter().flatten().max().copied();
    let version = |p: &StoredParse| p.schedr_version.parse::<SchedrVersion>().ok();
    let reported = parses
        .iter()
        .filter(|p| versions.contains(&version(p)))
        .max_by_key(|p| version(p));
    let older = || {
        parses
            .iter()
            .filter(|p| version(p).is_some_and(|v| highest.is_none_or(|h| v <= h)))
            .max_by_key(|p| version(p))
    };
    reported.or_else(older)
}
