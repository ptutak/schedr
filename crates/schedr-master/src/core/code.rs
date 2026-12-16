//! What workers report of their code: roots, script uses, and the dispatcher told.

use super::{
    BTreeMap, BTreeSet, CoreError, MasterCore, Outgoing, ParseAssignment, ParseKey, Timestamp,
    master_message, pb,
};
use schedr_model::WorkerId;

impl MasterCore {
    /// The script roots each DAG root uses, as workers fold them: those no alive worker has
    /// reported for `script_root_grace` (since this master started, for one never reported)
    /// left out. No worker could fold one, so all would withdraw the DAG root and a fix to it
    /// would never be parsed; a reference to it stays an import error (295). The grace keeps a
    /// restart of the workers having it, or of the master, from dropping it meanwhile.
    pub(super) fn script_uses_at(&mut self, now: Timestamp) -> crate::discovery::ScriptUses {
        let (seen, started) = &mut self.script_roots_seen;
        let started = *started.get_or_insert(now);
        for root in self.discovery.reported_script_roots() {
            seen.insert(root, now);
        }
        let grace = jiff::SignedDuration::try_from(self.settings.script_root_grace)
            .unwrap_or(jiff::SignedDuration::MAX);
        let present = |script: &str| {
            let since = seen.get(script).copied().unwrap_or(started);
            now.duration_since(since) < grace
        };
        self.discovery
            .script_uses()
            .iter()
            .filter_map(|(root, used)| {
                let used: BTreeSet<String> = used.iter().filter(|s| present(s)).cloned().collect();
                (!used.is_empty()).then(|| (root.clone(), used))
            })
            .collect()
    }

    /// Sends every live worker the script roots each DAG root uses when they changed since
    /// they were last sent (decision 304).
    pub(super) fn send_uses(&mut self, outgoing: &mut Vec<Outgoing>, now: Timestamp) {
        let uses = self.script_uses_at(now);
        if uses == self.sent_uses {
            return;
        }
        self.sent_uses = uses;
        let roots = root_uses(&self.sent_uses);
        for (worker_id, connection) in &self.connections {
            if connection.live {
                outgoing.push(Outgoing {
                    worker_id: worker_id.clone(),
                    message: pb::MasterMessage {
                        message: Some(master_message::Message::ScriptUses(pb::ScriptUses {
                            roots: roots.clone(),
                        })),
                        clock: None,
                    },
                    stream: None,
                });
            }
        }
    }
}

/// The script roots each DAG root uses, as the protocol sends them (decision 304).
pub(super) fn root_uses(uses: &crate::discovery::ScriptUses) -> Vec<pb::RootUses> {
    uses.iter()
        .map(|(root, used)| pb::RootUses {
            root: root.clone(),
            script_roots: used.iter().cloned().collect(),
        })
        .collect()
}

pub(super) fn assign_parse(assignment: ParseAssignment) -> Outgoing {
    Outgoing {
        worker_id: assignment.worker_id,
        message: pb::MasterMessage {
            message: Some(master_message::Message::AssignParse(pb::AssignParse {
                parse_job_id: assignment.job_id,
                root: Some(pb::RootHash {
                    kind: assignment.key.kind.into(),
                    root: assignment.key.root,
                    content_hash: assignment.key.content_hash,
                }),
            })),
            clock: None,
        },
        stream: None,
    }
}

/// A root the master has parsed: DAG roots, and script roots for their `schedr.toml` files
/// (M4.9); not one of a kind it doesn't know.
pub(super) fn parsed_kind(root: &pb::RootHash) -> bool {
    matches!(root.kind(), pb::RootKind::Dag | pb::RootKind::Script)
}

impl MasterCore {
    /// A registered worker's version, maintenance drain and roots: its reports replace what it
    /// reported before. Returns the parse jobs to send.
    pub(super) async fn report_roots(
        &mut self,
        register: &pb::Register,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        let worker_id = &WorkerId::new(register.worker_id.as_str());
        let mut outgoing = Vec::new();
        // Before anything hands jobs out, so one going back to it goes once (B235).
        let released = self.discovery.release_jobs(worker_id);
        self.dispatcher
            .set_worker_version(worker_id, register.schedr_version.parse().ok());
        // Drained for maintenance stays drained, whatever restarted (until resumed).
        if self.db.worker_drained(worker_id).await? {
            self.dispatcher.set_drained(worker_id);
            let moved = self.discovery.stop_parsing(worker_id, now);
            outgoing.extend(moved.into_iter().map(assign_parse));
        } else {
            outgoing.extend(
                self.discovery
                    .allow_parsing(worker_id, now)
                    .await?
                    .into_iter()
                    .map(assign_parse),
            );
        }
        // Its reports replace what it reported before: a root it no longer has stops counting.
        let keys: Vec<ParseKey> = register
            .roots
            .iter()
            .filter(|root| parsed_kind(root))
            .map(|root| {
                self.dispatcher
                    .report_root(worker_id, &root.root, &root.content_hash);
                ParseKey {
                    kind: root.kind(),
                    root: root.root.clone(),
                    content_hash: root.content_hash.clone(),
                    schedr_version: register.schedr_version.clone(),
                }
            })
            .collect();
        let jobs = self.discovery.registered(worker_id, keys, now).await?;
        outgoing.extend(jobs.into_iter().map(assign_parse));
        let handed = self.discovery.hand_out(&released, now);
        outgoing.extend(handed.into_iter().map(assign_parse));
        self.sync_code();
        Ok(outgoing)
    }

    /// A worker's `CodeVersionChanged`, its writes one transaction.
    pub(super) async fn code_version_changed(
        &mut self,
        worker_id: &WorkerId,
        root: &pb::RootHash,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        let (db, memory) = (self.db.clone(), self.discovery.memory());
        let dispatched = self.dispatcher.memory();
        let handled = Box::pin(db.atomically(self.root_reported(worker_id, root, now))).await;
        if handled.is_err() {
            // Rolled back, discovery's memory too: a retry decides afresh, and records the
            // switch again (B91); the dispatcher's too, so its code is new again then (agy's
            // review of M5.2i13).
            self.discovery.restore(memory);
            self.dispatcher.restore(dispatched);
            self.sync_code();
        }
        handled
    }

    pub(super) async fn root_reported(
        &mut self,
        worker_id: &WorkerId,
        root: &pb::RootHash,
        now: Timestamp,
    ) -> Result<Vec<Outgoing>, CoreError> {
        if !parsed_kind(root) {
            return Ok(Vec::new());
        }
        if root.content_hash.is_empty() {
            // Withdrawn (decision 303).
            self.dispatcher.withdraw_root(worker_id, &root.root);
            self.discovery
                .root_withdrawn(worker_id, &root.root, now)
                .await?;
            self.sync_code();
            return Ok(Vec::new());
        }
        let version = self
            .connections
            .get(worker_id)
            .map(|c| c.schedr_version.clone())
            .unwrap_or_default();
        let key = ParseKey {
            kind: root.kind(),
            root: root.root.clone(),
            content_hash: root.content_hash.clone(),
            schedr_version: version,
        };
        self.dispatcher
            .report_root(worker_id, &root.root, &root.content_hash);
        let assignment = self.discovery.root_reported(worker_id, key, now).await?;
        self.sync_code();
        Ok(assignment.into_iter().map(assign_parse).collect())
    }

    /// Tells the dispatcher each root's current code, as discovery decided it.
    pub(super) fn sync_code(&mut self) {
        let mut parsed = BTreeMap::new();
        for (root, hash, accepted, version) in self.discovery.current_code() {
            self.dispatcher.set_current_code(root, accepted, version);
            parsed.insert(root.to_owned(), hash.to_owned());
        }
        self.dispatcher
            .set_connections(self.discovery.registries(), &parsed);
    }
}
