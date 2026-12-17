//! The master's retention job (decisions 430-435): every `SCHEDR_HIDDEN__MASTER__RETENTION_INTERVAL`
//! (1 h) while it leads, it deletes what `[retention]` no longer keeps, a batch of
//! `SCHEDR_HIDDEN__MASTER__RETENTION_BATCH` runs per transaction, until nothing is left, so it
//! never holds long locks nor holds the scheduler up (it runs beside the master's loop).

use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use schedr_config::config::{Age, RetentionSection};
use schedr_db::{Database, DbError};

use crate::metrics::MasterMetrics;

#[cfg(test)]
mod tests;

/// How long each kind is kept: `None` forever.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionSettings {
    /// Finished runs.
    pub runs: Option<Duration>,
    /// Finished runs' outputs (only when shorter than `runs`).
    pub outputs: Option<Duration>,
    /// Events triggers found and events posted through the API.
    pub events: Option<Duration>,
    /// Decided commands.
    pub commands: Option<Duration>,
    /// Messages no postman took from the outbox (`[messages] outbox_max_age`, decision note 67).
    pub outbox: Option<Duration>,
    /// Messages delivered to the inbox (`[messages] inbox_max_age`, decision note 58).
    pub inbox: Option<Duration>,
    /// A depot's cap per DAG and sender (`[parcels] depot_per_sender`): waiting copies are
    /// promoted under it each pass, besides as copies settle (decision note 106).
    pub parcel_cap: Option<std::num::NonZeroU64>,
    /// `[parcels] max_returns`: the full settling pass each pass makes counts returns against
    /// it (B332, decision note 117).
    pub parcel_returns: u32,
    /// How often a pass runs.
    pub interval: Duration,
    /// The most runs (events, commands) one transaction deletes.
    pub batch: u32,
}

impl Default for RetentionSettings {
    /// Everything kept: a master built for a test deletes nothing.
    fn default() -> Self {
        Self {
            runs: None,
            outputs: None,
            events: None,
            commands: None,
            outbox: None,
            inbox: None,
            parcel_cap: None,
            parcel_returns: 3,
            interval: Duration::from_hours(1),
            batch: 100,
        }
    }
}

const fn kept(age: Age) -> Option<Duration> {
    match age {
        Age::For(duration) => Some(duration),
        Age::Forever => None,
    }
}

impl RetentionSettings {
    /// From `[retention]` and the hidden interval and batch.
    #[must_use]
    pub fn from_config(section: &RetentionSection, interval: Duration, batch: usize) -> Self {
        let runs = kept(section.runs);
        // Outputs kept as long as their runs, or longer: they go with the runs.
        let outputs = kept(section.outputs()).filter(|o| runs.is_none_or(|r| *o < r));
        Self {
            runs,
            outputs,
            events: kept(section.events()),
            commands: kept(section.commands),
            outbox: None,
            inbox: None,
            parcel_cap: None,
            parcel_returns: 3,
            interval,
            batch: u32::try_from(batch).unwrap_or(u32::MAX).max(1),
        }
    }

    /// All of it from the configuration (R1.5.2e): `[retention]`, `[messages]`' ages,
    /// `[parcels]`' depot per sender and returns, and the hidden interval and batch.
    #[must_use]
    pub fn of(config: &schedr_config::Config) -> Self {
        Self {
            outbox: Some(config.messages.outbox_max_age),
            inbox: Some(config.messages.inbox_max_age),
            // 0 is refused when the configuration loads.
            parcel_cap: Some(
                std::num::NonZeroU64::new(config.parcels.depot_per_sender)
                    .unwrap_or(std::num::NonZeroU64::MIN),
            ),
            parcel_returns: config.parcels.max_returns,
            ..Self::from_config(
                &config.retention,
                config.timings.retention_interval,
                config.limits.retention_batch,
            )
        }
    }

    /// These settings, deleting messages sent longer than `age` ago that no postman took
    /// (`[messages] outbox_max_age`).
    #[must_use]
    pub const fn with_outbox(self, age: Duration) -> Self {
        Self {
            outbox: Some(age),
            ..self
        }
    }

    /// These settings, a held copy's returns counted against `max_returns` by each pass's full
    /// settling (B332, decision note 117).
    #[must_use]
    pub const fn with_parcel_returns(self, max_returns: u32) -> Self {
        Self {
            parcel_returns: max_returns,
            ..self
        }
    }

    /// These settings, promoting waiting Parcel copies under `cap` each pass (decision note 106).
    #[must_use]
    pub const fn with_parcel_cap(self, cap: std::num::NonZeroU64) -> Self {
        Self {
            parcel_cap: Some(cap),
            ..self
        }
    }

    /// These settings, deleting messages delivered longer than `age` ago
    /// (`[messages] inbox_max_age`).
    #[must_use]
    pub const fn with_inbox(self, age: Duration) -> Self {
        Self {
            inbox: Some(age),
            ..self
        }
    }
}

/// What one pass deleted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Pass {
    /// Runs.
    pub runs: u64,
    /// Runs whose outputs went.
    pub outputs: u64,
    /// Events.
    pub events: u64,
    /// Commands.
    pub commands: u64,
    /// Removed DAGs gone with their last run.
    pub dags: u64,
    /// DAG versions no run, trigger or DAG uses any more.
    pub versions: u64,
    /// Messages past the outbox's age cap.
    pub outbox: u64,
    /// Messages past the inbox's age cap.
    pub inbox: u64,
    /// Parcels received that aged out unread (`[messages] inbox_max_age`, decision 549).
    pub parcels_expired: u64,
    /// Parcels' rows forgotten: received ones past their sender's deadline and the skew, sent
    /// ones past their deadline with their run ended (decision note 101).
    pub parcels_forgotten: u64,
    /// Waiting copies promoted as their DAGs' room freed (decision note 106).
    pub parcels_promoted: u64,
    /// Held copies and reply boxes the full settling pass settled: what no round reads (a copy
    /// whose run is gone), or what a round hadn't reached yet (B332, decision note 117).
    pub parcels_settled: u64,
}

impl Pass {
    /// Whether it deleted anything.
    #[must_use]
    pub const fn any(&self) -> bool {
        self.runs
            + self.outputs
            + self.events
            + self.commands
            + self.dags
            + self.versions
            + self.outbox
            + self.inbox
            + self.parcels_expired
            + self.parcels_forgotten
            + self.parcels_promoted
            + self.parcels_settled
            > 0
    }
}

/// `now` less `age`: what ended before is old.
fn cut(now: Timestamp, age: Duration) -> Timestamp {
    SignedDuration::try_from(age)
        .ok()
        .and_then(|age| now.checked_sub(age).ok())
        .unwrap_or(Timestamp::MIN)
}

/// Deletes batch after batch through `delete`, while `leading`, until one deletes nothing (a
/// batch of runs is one DAG's, so one not full doesn't mean none is left).
async fn batches<F, Fut>(leading: &impl Fn() -> bool, mut delete: F) -> Result<u64, DbError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<u64, DbError>>,
{
    let mut total = 0;
    while leading() {
        let deleted = delete().await?;
        total += deleted;
        if deleted == 0 {
            break;
        }
    }
    Ok(total)
}

/// One pass at `now`: outputs, runs, removed DAGs, unused DAG versions, events, commands, each
/// counted in `metrics`. Stops when this master no longer leads.
///
/// # Errors
///
/// [`DbError`] if a batch fails: what the earlier ones deleted stays deleted.
pub async fn pass(
    db: &Database,
    settings: &RetentionSettings,
    now: Timestamp,
    leading: impl Fn() -> bool,
    metrics: &MasterMetrics,
) -> Result<Pass, DbError> {
    let batch = settings.batch;
    let mut pass = Pass::default();
    if let Some(age) = settings.outputs {
        let before = cut(now, age);
        pass.outputs = batches(&leading, || db.delete_old_outputs(before, batch, now)).await?;
        metrics.retention_deleted("outputs", pass.outputs);
    }
    if let Some(age) = settings.runs {
        let before = cut(now, age);
        pass.runs = batches(&leading, || db.delete_old_runs(before, batch)).await?;
        metrics.retention_deleted("runs", pass.runs);
        if leading() {
            pass.dags = db.delete_removed_dags(before).await?;
            metrics.retention_deleted("dags", pass.dags);
        }
        pass.versions = batches(&leading, || db.delete_unused_versions()).await?;
        metrics.retention_deleted("versions", pass.versions);
    }
    if let Some(age) = settings.events {
        let before = cut(now, age);
        pass.events = batches(&leading, || db.delete_old_events(before, batch)).await?;
        metrics.retention_deleted("events", pass.events);
    }
    if let Some(age) = settings.commands {
        let before = cut(now, age);
        pass.commands = batches(&leading, || db.delete_old_commands(before, batch)).await?;
        metrics.retention_deleted("commands", pass.commands);
    }
    if let Some(age) = settings.outbox {
        let before = cut(now, age);
        pass.outbox = batches(&leading, || db.delete_old_outbox(before, batch)).await?;
        metrics.retention_deleted("outbox", pass.outbox);
    }
    if let Some(age) = settings.inbox {
        let before = cut(now, age);
        pass.inbox = batches(&leading, || db.delete_old_messages(before, batch)).await?;
        metrics.retention_deleted("inbox", pass.inbox);
        // Parcels age as messages delivered do: copies unread past the inbox's age expire
        // (decision 549); read or expired Parcels and sent ones go once nothing may ask of
        // them, in batches as every kind (agy's review of M5.5c1).
        pass.parcels_expired = batches(&leading, || db.expire_parcels(before, batch)).await?;
        pass.parcels_forgotten = batches(&leading, || db.forget_received_parcels(now, batch))
            .await?
            + batches(&leading, || db.forget_sent_parcels(now, batch)).await?;
        metrics.retention_deleted("parcels", pass.parcels_forgotten);
    }
    if let Some(cap) = settings.parcel_cap {
        // Settled first, so the room it frees is promoted in the same pass; on while a pass
        // says more, a pass the master's round raced to nothing included (agy's ninth review
        // of M5.5d2).
        while leading() {
            let settled = db
                .settle_parcels(
                    settings.parcel_returns,
                    batch,
                    schedr_db::parcels::holds::Settling::Full,
                )
                .await?;
            pass.parcels_settled +=
                settled.read + settled.refused + settled.returned + settled.expired;
            if !settled.more {
                break;
            }
        }
        pass.parcels_promoted = batches(&leading, || db.promote_waiting(cap, batch)).await?;
    }
    Ok(pass)
}
