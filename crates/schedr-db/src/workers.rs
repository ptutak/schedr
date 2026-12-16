//! The worker registry: every worker the master has seen, with its state, kept after it is gone
//! (offline or lost) so its logs can still be found (see archive/PROJECT.md, Worker lifecycle).
//!
//! The master is its only writer: on `Register`, at most once per heartbeat interval while the
//! worker is connected, and on every change of state. At start it reads the registry back and
//! counts every worker's lease from then (master downtime doesn't count against workers).

use jiff::Timestamp;
use schedr_model::{WorkerId, WorkerState};

use crate::database::{Database, DbError};
use crate::query::{
    db_time, from_json, from_name, in_tx, on_pool, optional_time, parse_time, sql, to_json,
};

#[cfg(test)]
mod tests;

/// What a worker reports when it registers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerRegistration<'a> {
    /// Its ID.
    pub id: &'a WorkerId,
    /// The incarnation of its agent process.
    pub incarnation: &'a str,
    /// Its protocol version (`major.minor`).
    pub protocol_version: &'a str,
    /// Its schedr version.
    pub schedr_version: &'a str,
    /// The queues it serves (none: `default`).
    pub queues: &'a [String],
    /// Its task slots.
    pub slots: u32,
    /// Its slots for wait steps.
    pub watcher_slots: u32,
    /// Where its log endpoint listens (empty until it has one).
    pub log_endpoint: &'a str,
}

/// A worker in the registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerRecord {
    /// Its ID.
    pub id: WorkerId,
    /// The incarnation it last registered with.
    pub incarnation: String,
    /// Its state.
    pub state: WorkerState,
    /// Its protocol version.
    pub protocol_version: String,
    /// Its schedr version.
    pub schedr_version: String,
    /// The queues it serves.
    pub queues: Vec<String>,
    /// Its task slots.
    pub slots: u32,
    /// Where its log endpoint listens.
    pub log_endpoint: String,
    /// When it last registered.
    pub registered_at: Timestamp,
    /// When the master last recorded a sign of life.
    pub last_heartbeat_at: Timestamp,
    /// When it went offline or was lost.
    pub offline_at: Option<Timestamp>,
    /// Its tasks still running (no end recorded), against its task slots; its wait steps apart
    /// (B254).
    pub running: u32,
    /// Its wait steps still running, against its watcher slots (B254).
    pub running_wait_steps: u32,
    /// Whether it is drained for maintenance (no new tasks until resumed).
    pub drained: bool,
    /// What is wrong with it now, as it last reported.
    pub warnings: Vec<WorkerWarning>,
    /// Its slots for wait steps.
    pub watcher_slots: u32,
    /// The processes running its wait steps, as its last heartbeat said.
    pub watcher_hosts: Vec<WatcherHostRecord>,
}

/// A process running a worker's wait steps, or a code set whose hosts were lost.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WatcherHostRecord {
    /// The code it runs: its folders' names, the copies' hashes.
    pub code: String,
    /// The wait steps on it.
    pub wait_steps: u32,
    /// Its process's threads, the wait steps' among them.
    pub threads: u32,
    /// Those a wait step is tied to: running its `to_thread` calls, or started by it.
    pub tied_threads: u32,
    /// The memory it uses.
    pub memory_bytes: u64,
    /// Hosts of this code lost since the agent started: crashes and memory kills.
    pub hosts_lost: u64,
}

/// Something wrong with a worker, as it reports it (e.g. a disabled fork server).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WorkerWarning {
    /// What kind, e.g. `fork_server_disabled`.
    pub kind: String,
    /// The interpreter it concerns; empty if none.
    pub interpreter: String,
    /// What it means for tasks, for people.
    pub message: String,
}

type WorkerRow = (
    String,
    String,
    String,
    String,
    String,
    String,
    i32,
    String,
    String,
    String,
    Option<String>,
    i64,
    bool,
    String,
    i32,
    String,
);

impl Database {
    /// Records a registration: the worker is active, with this incarnation and settings.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn register_worker(
        &self,
        worker: &WorkerRegistration<'_>,
        now: Timestamp,
    ) -> Result<(), DbError> {
        const UPSERT: &str = "INSERT INTO workers (worker_id, incarnation_id, state, \
            protocol_version, schedr_version, queues, slots, log_endpoint, registered_at, \
            last_heartbeat_at, offline_at, watcher_slots, watcher_hosts) \
            VALUES ($1, $2{uuid}, 'active', $3, $4, $5{json}, $6, $7, $8{ts}, $8{ts}, NULL, $9, \
            $10{json}) \
            ON CONFLICT (worker_id) DO UPDATE SET incarnation_id = excluded.incarnation_id, \
            state = 'active', protocol_version = excluded.protocol_version, \
            schedr_version = excluded.schedr_version, queues = excluded.queues, \
            slots = excluded.slots, log_endpoint = excluded.log_endpoint, \
            registered_at = excluded.registered_at, \
            last_heartbeat_at = excluded.last_heartbeat_at, offline_at = NULL, \
            watcher_slots = excluded.watcher_slots, watcher_hosts = excluded.watcher_hosts";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, UPSERT))
                .bind(worker.id)
                .bind(worker.incarnation)
                .bind(worker.protocol_version)
                .bind(worker.schedr_version)
                .bind(to_json(&worker.queues))
                .bind(i32::try_from(worker.slots).unwrap_or(i32::MAX))
                .bind(worker.log_endpoint)
                .bind(db_time(now))
                .bind(i32::try_from(worker.watcher_slots).unwrap_or(i32::MAX))
                .bind("[]")
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Records a sign of life from a worker.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn worker_seen(&self, worker_id: &WorkerId, now: Timestamp) -> Result<(), DbError> {
        // Never back in time: a write handed over before a registration (decision note 64)
        // lands after it at worst (agy's review).
        const SEEN: &str = "UPDATE workers SET last_heartbeat_at = $1{ts} WHERE worker_id = $2 \
            AND last_heartbeat_at < $1{ts}";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, SEEN))
                .bind(db_time(now))
                .bind(worker_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Replaces a worker's warnings with what it reported now.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn set_worker_warnings(
        &self,
        worker_id: &WorkerId,
        warnings: &[WorkerWarning],
    ) -> Result<(), DbError> {
        const SET: &str = "UPDATE workers SET warnings = $1{json} WHERE worker_id = $2";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, SET))
                .bind(to_json(&warnings))
                .bind(worker_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Replaces what a worker's hosts look like with what its heartbeat said now.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn set_worker_hosts(
        &self,
        worker_id: &WorkerId,
        hosts: &[WatcherHostRecord],
    ) -> Result<(), DbError> {
        const SET: &str = "UPDATE workers SET watcher_hosts = $1{json} WHERE worker_id = $2";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, SET))
                .bind(to_json(&hosts))
                .bind(worker_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Records a worker's new state; going offline or lost also records when.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn set_worker_state(
        &self,
        worker_id: &WorkerId,
        state: WorkerState,
        now: Timestamp,
    ) -> Result<(), DbError> {
        const STATE: &str = "UPDATE workers SET state = $1, \
            offline_at = CASE WHEN $2 THEN $3{ts} ELSE offline_at END WHERE worker_id = $4";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, STATE))
                .bind(state.to_string())
                .bind(state.is_gone())
                .bind(db_time(now))
                .bind(worker_id)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// Drains a worker for maintenance, or resumes it; whether it is in the registry.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn set_worker_drained(
        &self,
        worker_id: &WorkerId,
        drained: bool,
    ) -> Result<bool, DbError> {
        const DRAINED: &str = "UPDATE workers SET drained = $1 WHERE worker_id = $2";
        let updated = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, DRAINED))
                .bind(drained)
                .bind(worker_id)
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(updated > 0)
    }

    /// Resumes a drained worker; whether it was drained (`None` for a worker not in the
    /// registry).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if a statement fails.
    pub async fn resume_worker(&self, worker_id: &WorkerId) -> Result<Option<bool>, DbError> {
        const RESUME: &str = "UPDATE workers SET drained = $1 WHERE worker_id = $2 AND drained";
        const KNOWN: &str = "SELECT 1 FROM workers WHERE worker_id = $1";
        let (resumed, known) = in_tx!(self, |tx, backend| {
            let resumed = crate::query::query(sql(backend, RESUME))
                .bind(false)
                .bind(worker_id)
                .execute(&mut *tx)
                .await?
                .rows_affected();
            let known: Option<i32> = crate::query::query_scalar(sql(backend, KNOWN))
                .bind(worker_id)
                .fetch_optional(&mut *tx)
                .await?;
            (resumed, known)
        });
        Ok(known.map(|_| resumed > 0))
    }

    /// Whether a worker is drained for maintenance (`false` for one not in the registry).
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the query fails.
    pub async fn worker_drained(&self, worker_id: &WorkerId) -> Result<bool, DbError> {
        const DRAINED: &str = "SELECT drained FROM workers WHERE worker_id = $1";
        let drained: Option<bool> = on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, DRAINED))
                .bind(worker_id)
                .fetch_optional(pool)
                .await?
        });
        Ok(drained.unwrap_or(false))
    }

    /// Where one worker's log endpoint is, and its state (what the webserver needs to read a
    /// log); `None` for a worker never registered.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the state doesn't read.
    pub async fn worker_log_endpoint(
        &self,
        worker_id: &WorkerId,
    ) -> Result<Option<(WorkerState, String)>, DbError> {
        const ENDPOINT: &str = "SELECT state, log_endpoint FROM workers WHERE worker_id = $1";
        let row: Option<(String, String)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, ENDPOINT))
                .bind(worker_id)
                .fetch_optional(pool)
                .await?
        });
        row.map(|(state, endpoint)| Ok((from_name("workers.state", state)?, endpoint)))
            .transpose()
    }

    /// Every worker in the registry, by ID, with its running attempts counted.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or stored data doesn't read.
    pub async fn workers(&self) -> Result<Vec<WorkerRecord>, DbError> {
        // Its wait steps running, apart (B254): a tuple of the row's size is the most read.
        const WAIT_STEPS: &str = "SELECT a.worker_id, COUNT(*) FROM attempts a \
            JOIN task_instances ti ON ti.id = a.task_instance_id \
            WHERE a.status IS NULL AND ti.wait_step AND a.worker_id IS NOT NULL \
            GROUP BY a.worker_id";
        const WORKERS: &str = "SELECT w.worker_id, w.incarnation_id{text}, w.state, \
            w.protocol_version, w.schedr_version, w.queues{text}, w.slots, w.log_endpoint, \
            {ts<}w.registered_at{>ts}, {ts<}w.last_heartbeat_at{>ts}, {ts<}w.offline_at{>ts}, \
            (SELECT COUNT(*) FROM attempts a JOIN task_instances ti \
             ON ti.id = a.task_instance_id WHERE a.worker_id = w.worker_id \
             AND a.status IS NULL AND NOT ti.wait_step), \
            w.drained, w.warnings{text}, w.watcher_slots, \
            w.watcher_hosts{text} \
            FROM workers w ORDER BY w.worker_id";
        let rows: Vec<WorkerRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, WORKERS))
                .fetch_all(pool)
                .await?
        });
        let waiting: Vec<(String, i64)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, WAIT_STEPS))
                .fetch_all(pool)
                .await?
        });
        let waiting: std::collections::BTreeMap<String, i64> = waiting.into_iter().collect();
        rows.into_iter()
            .map(|row| {
                let mut record = worker_record(row)?;
                record.running_wait_steps = waiting
                    .get(record.id.as_str())
                    .map_or(0, |n| u32::try_from(*n).unwrap_or(0));
                Ok(record)
            })
            .collect()
    }
}

fn worker_record(row: WorkerRow) -> Result<WorkerRecord, DbError> {
    let (
        id,
        incarnation,
        state,
        protocol_version,
        schedr_version,
        queues,
        slots,
        log_endpoint,
        registered,
        heartbeat,
        offline,
        running,
        drained,
        warnings,
        watcher_slots,
        watcher_hosts,
    ) = row;
    Ok(WorkerRecord {
        id: id.into(),
        incarnation,
        state: from_name("workers.state", state)?,
        protocol_version,
        schedr_version,
        queues: from_json("workers.queues", &queues)?,
        slots: u32::try_from(slots).unwrap_or(0),
        log_endpoint,
        registered_at: parse_time("workers.registered_at", &registered)?,
        last_heartbeat_at: parse_time("workers.last_heartbeat_at", &heartbeat)?,
        offline_at: optional_time("workers.offline_at", offline)?,
        running: u32::try_from(running).unwrap_or(0),
        running_wait_steps: 0,
        drained,
        warnings: from_json("workers.warnings", &warnings)?,
        watcher_slots: u32::try_from(watcher_slots).unwrap_or(0),
        watcher_hosts: from_json("workers.watcher_hosts", &watcher_hosts)?,
    })
}
