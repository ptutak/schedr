//! Run kinds and the states of runs, task instances and attempts.
//!
//! See archive/PROJECT.md: Task assignment (run states, task instance states, attempt statuses) and
//! Runs: manual runs, backfill and pausing (run kinds).

use std::fmt;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

/// Who or what created a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunKind {
    /// Created by the scheduler for a fire time.
    Scheduled,
    /// Started by a person (UI, CLI, API).
    Manual,
    /// One of the runs of a backfill.
    Backfill,
    /// Created by another DAG's run (`TriggerDagOperator`).
    Chained,
    /// Created by an event from the DAG's trigger (an event trigger).
    Event,
}

/// Where a run stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    /// Created and waiting for `max_active_runs` (only manual, backfill, chained and event runs).
    Queued,
    /// Tasks are being scheduled or running.
    Running,
    /// Finished without anything unexpected going wrong.
    Success,
    /// Something unexpected went wrong in it (a task or cleanup failed after its last retry).
    Failed,
    /// Cancelled by a user, with no unexpected failure.
    Cancelled,
}

impl RunState {
    /// Whether the run has finished: its result never changes again.
    #[must_use]
    pub const fn is_final(self) -> bool {
        matches!(self, Self::Success | Self::Failed | Self::Cancelled)
    }
}

/// How a task's cleanup ended: an attribute beside its state, not a state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CleanupResult {
    /// It ran and succeeded.
    Ok,
    /// It failed after its last retry: the run fails.
    Failed,
    /// It didn't run, its worker being lost: counts as failed.
    WorkerLost,
    /// The attempt's process never started (decision 216).
    NotNeeded,
}

impl CleanupResult {
    /// Whether the cleanup ran (succeeded or failed): only then does a worker's report stand
    /// for it (B304: one not needed, never run, closed a cleanup waiting to move).
    #[must_use]
    pub const fn ran(self) -> bool {
        matches!(self, Self::Ok | Self::Failed)
    }

    /// Whether it fails the run (see archive/PROJECT.md, Run result).
    #[must_use]
    pub const fn fails_the_run(self) -> bool {
        matches!(self, Self::Failed | Self::WorkerLost)
    }
}

/// Where a task stands in its run, decided by the master.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskInstanceState {
    /// Created; its upstream tasks haven't decided yet.
    Scheduled,
    /// Ready to run, waiting for a worker or a concurrency limit.
    Queued,
    /// Every eligible worker rejected it.
    Unschedulable,
    /// An attempt is running.
    Running,
    /// The attempt's process has ended and its per-task cleanup is running.
    CleaningUp,
    /// An attempt failed and the next one waits for `retry_delay`.
    UpForRetry,
    /// Succeeded (with an outcome).
    Success,
    /// Failed after its last retry.
    Failed,
    /// Cancelled by a user.
    Cancelled,
    /// Skipped (a branch, an outcome edge not taken, all upstream tasks skipped).
    Skipped,
    /// Will never run because an upstream task failed.
    UpstreamFailed,
}

impl TaskInstanceState {
    /// Whether the task will never change state again in this run.
    #[must_use]
    pub const fn is_final(self) -> bool {
        matches!(
            self,
            Self::Success | Self::Failed | Self::Cancelled | Self::Skipped | Self::UpstreamFailed
        )
    }
}

/// How one attempt (one try) of a task ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AttemptStatus {
    /// Exit code 0, or the Python function returned normally.
    Success,
    /// A non-zero exit code or an unhandled exception.
    Failed,
    /// Exceeded its timeout and was killed by the worker.
    TimedOut,
    /// Killed by the memory watchdog for exceeding its budget.
    OomKilled,
    /// Cancelled by a user.
    Cancelled,
    /// Killed when a draining worker's grace period ended.
    Interrupted,
    /// The worker disappeared.
    Lost,
    /// No `Started` arrived in time after the assignment.
    AssignmentExpired,
}

/// A worker's state as the master sees it (see archive/PROJECT.md, Worker lifecycle).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WorkerState {
    /// Connected; takes new tasks.
    Active,
    /// Finishing its tasks; takes no new ones.
    Draining,
    /// Its stream dropped; its tasks may still run. Active again if it reconnects with the
    /// same incarnation, lost when its lease runs out.
    Disconnected,
    /// It deregistered.
    Offline,
    /// No heartbeat within the lease: its attempts ended `lost`.
    Lost,
}

impl WorkerState {
    /// Whether it is connected to a master: it has a stream.
    #[must_use]
    pub const fn is_connected(self) -> bool {
        matches!(self, Self::Active | Self::Draining)
    }

    /// Whether the worker is gone (it is kept listed, so its logs can be found).
    #[must_use]
    pub const fn is_gone(self) -> bool {
        matches!(self, Self::Offline | Self::Lost)
    }
}

/// What the master does after an attempt ended with a given status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RetryRule {
    /// Nothing to retry: the attempt succeeded.
    NotNeeded,
    /// Retry if the task has retries left; the attempt uses one of them.
    UsesRetry,
    /// Run again without using a retry (the attempt wasn't the task's fault).
    RequeueWithoutRetry,
    /// Never retried.
    Never,
}

impl AttemptStatus {
    /// What happens after an attempt with this status (see archive/PROJECT.md, Task assignment:
    /// retries are decided by the master).
    #[must_use]
    pub const fn retry_rule(self) -> RetryRule {
        match self {
            Self::Success => RetryRule::NotNeeded,
            Self::Failed | Self::TimedOut | Self::OomKilled | Self::Lost => RetryRule::UsesRetry,
            Self::Interrupted | Self::AssignmentExpired => RetryRule::RequeueWithoutRetry,
            Self::Cancelled => RetryRule::Never,
        }
    }
}

/// Gives each type its variants' names, as they are serialized: the one spelling that the
/// database, the API and every comparison with a stored or received text use.
macro_rules! names {
    ($($ty:ident { $($variant:ident => $name:literal,)+ })+) => {$(
        impl $ty {
            /// Every one there is.
            pub const ALL: &[Self] = &[$(Self::$variant),+];

            /// Its name, as it is serialized.
            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $name,)+
                }
            }

            /// The one named `text`; none for a name this version doesn't know.
            #[must_use]
            pub fn named(text: &str) -> Option<Self> {
                match text {
                    $($name => Some(Self::$variant),)+
                    _ => None,
                }
            }
        }

        impl fmt::Display for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }
    )+};
}

names! {
    RunKind {
        Scheduled => "scheduled",
        Manual => "manual",
        Backfill => "backfill",
        Chained => "chained",
        Event => "event",
    }
    RunState {
        Queued => "queued",
        Running => "running",
        Success => "success",
        Failed => "failed",
        Cancelled => "cancelled",
    }
    TaskInstanceState {
        Scheduled => "scheduled",
        Queued => "queued",
        Unschedulable => "unschedulable",
        Running => "running",
        CleaningUp => "cleaning_up",
        UpForRetry => "up_for_retry",
        Success => "success",
        Failed => "failed",
        Cancelled => "cancelled",
        Skipped => "skipped",
        UpstreamFailed => "upstream_failed",
    }
    CleanupResult {
        Ok => "ok",
        Failed => "failed",
        WorkerLost => "worker_lost",
        NotNeeded => "not_needed",
    }
    AttemptStatus {
        Success => "success",
        Failed => "failed",
        TimedOut => "timed_out",
        OomKilled => "oom_killed",
        Cancelled => "cancelled",
        Interrupted => "interrupted",
        Lost => "lost",
        AssignmentExpired => "assignment_expired",
    }
    WorkerState {
        Active => "active",
        Draining => "draining",
        Disconnected => "disconnected",
        Offline => "offline",
        Lost => "lost",
    }
}
