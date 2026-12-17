use pretty_assertions::assert_eq;
use rstest::rstest;
use serde_json::json;

use super::*;

#[rstest]
#[case(RunKind::Scheduled, "scheduled")]
#[case(RunKind::Manual, "manual")]
#[case(RunKind::Backfill, "backfill")]
#[case(RunKind::Chained, "chained")]
#[case(RunKind::Event, "event")]
fn run_kinds_serialize_in_snake_case(#[case] kind: RunKind, #[case] name: &str) {
    assert_eq!(serde_json::to_value(kind).unwrap(), json!(name));
    assert_eq!(
        serde_json::from_value::<RunKind>(json!(name)).unwrap(),
        kind
    );
    assert_eq!(kind.to_string(), name);
}

#[rstest]
#[case(RunState::Queued, "queued", false)]
#[case(RunState::Running, "running", false)]
#[case(RunState::Success, "success", true)]
#[case(RunState::Failed, "failed", true)]
#[case(RunState::Cancelled, "cancelled", true)]
fn run_states(#[case] state: RunState, #[case] name: &str, #[case] is_final: bool) {
    assert_eq!(serde_json::to_value(state).unwrap(), json!(name));
    assert_eq!(
        serde_json::from_value::<RunState>(json!(name)).unwrap(),
        state
    );
    assert_eq!(state.to_string(), name);
    assert_eq!(state.is_final(), is_final);
}

#[rstest]
#[case(TaskInstanceState::Scheduled, "scheduled", false)]
#[case(TaskInstanceState::Queued, "queued", false)]
#[case(TaskInstanceState::Unschedulable, "unschedulable", false)]
#[case(TaskInstanceState::Running, "running", false)]
#[case(TaskInstanceState::CleaningUp, "cleaning_up", false)]
#[case(TaskInstanceState::UpForRetry, "up_for_retry", false)]
#[case(TaskInstanceState::Success, "success", true)]
#[case(TaskInstanceState::Failed, "failed", true)]
#[case(TaskInstanceState::Cancelled, "cancelled", true)]
#[case(TaskInstanceState::Skipped, "skipped", true)]
#[case(TaskInstanceState::UpstreamFailed, "upstream_failed", true)]
fn task_instance_states(
    #[case] state: TaskInstanceState,
    #[case] name: &str,
    #[case] is_final: bool,
) {
    assert_eq!(serde_json::to_value(state).unwrap(), json!(name));
    assert_eq!(
        serde_json::from_value::<TaskInstanceState>(json!(name)).unwrap(),
        state
    );
    assert_eq!(state.to_string(), name);
    assert_eq!(state.is_final(), is_final);
}

#[rstest]
#[case(AttemptStatus::Success, "success", RetryRule::NotNeeded)]
#[case(AttemptStatus::Failed, "failed", RetryRule::UsesRetry)]
#[case(AttemptStatus::TimedOut, "timed_out", RetryRule::UsesRetry)]
#[case(AttemptStatus::OomKilled, "oom_killed", RetryRule::UsesRetry)]
#[case(AttemptStatus::Lost, "lost", RetryRule::UsesRetry)]
#[case(
    AttemptStatus::Interrupted,
    "interrupted",
    RetryRule::RequeueWithoutRetry
)]
#[case(
    AttemptStatus::AssignmentExpired,
    "assignment_expired",
    RetryRule::RequeueWithoutRetry
)]
#[case(AttemptStatus::Cancelled, "cancelled", RetryRule::Never)]
fn attempt_statuses(#[case] status: AttemptStatus, #[case] name: &str, #[case] rule: RetryRule) {
    assert_eq!(serde_json::to_value(status).unwrap(), json!(name));
    assert_eq!(
        serde_json::from_value::<AttemptStatus>(json!(name)).unwrap(),
        status
    );
    assert_eq!(status.to_string(), name);
    assert_eq!(status.retry_rule(), rule);
}

#[test]
fn unknown_state_names_are_rejected() {
    assert!(serde_json::from_value::<RunState>(json!("paused")).is_err());
}

#[rstest]
#[case(WorkerState::Active, "active", false)]
#[case(WorkerState::Draining, "draining", false)]
#[case(WorkerState::Disconnected, "disconnected", false)]
#[case(WorkerState::Offline, "offline", true)]
#[case(WorkerState::Lost, "lost", true)]
fn worker_states_have_their_schema_names(
    #[case] state: WorkerState,
    #[case] name: &str,
    #[case] gone: bool,
) {
    assert_eq!(state.to_string(), name);
    assert_eq!(serde_json::to_value(state).unwrap(), json!(name));
    assert_eq!(state.is_gone(), gone);
}

/// B304: only a cleanup that ran (succeeded or failed) stands for one.
#[test]
fn a_cleanup_ran_only_when_it_succeeded_or_failed() {
    assert!(CleanupResult::Ok.ran());
    assert!(CleanupResult::Failed.ran());
    assert!(!CleanupResult::NotNeeded.ran());
    assert!(!CleanupResult::WorkerLost.ran());
}

/// A state's name is what serde writes and reads (the database and the API hold it), and only a
/// name it has is read back.
#[test]
fn every_name_is_the_serialized_one() {
    fn checked<T>(all: &[T], as_str: fn(T) -> &'static str, named: fn(&str) -> Option<T>)
    where
        T: Copy + PartialEq + std::fmt::Debug + std::fmt::Display + serde::Serialize,
    {
        for one in all {
            let name = as_str(*one);
            assert_eq!(serde_json::to_value(one).unwrap(), name);
            assert_eq!(one.to_string(), name);
            assert_eq!(named(name), Some(*one));
        }
        assert_eq!(named("not_a_name"), None);
        assert_eq!(named(""), None);
    }
    checked(RunKind::ALL, RunKind::as_str, RunKind::named);
    checked(RunState::ALL, RunState::as_str, RunState::named);
    checked(
        TaskInstanceState::ALL,
        TaskInstanceState::as_str,
        TaskInstanceState::named,
    );
    checked(
        CleanupResult::ALL,
        CleanupResult::as_str,
        CleanupResult::named,
    );
    checked(
        AttemptStatus::ALL,
        AttemptStatus::as_str,
        AttemptStatus::named,
    );
    checked(WorkerState::ALL, WorkerState::as_str, WorkerState::named);
}

#[test]
fn a_worker_is_connected_gone_or_neither() {
    let of = |rule: fn(WorkerState) -> bool| -> Vec<&str> {
        let held = WorkerState::ALL.iter().filter(|state| rule(**state));
        held.map(|state| state.as_str()).collect()
    };
    assert_eq!(of(WorkerState::is_connected), ["active", "draining"]);
    assert_eq!(of(WorkerState::is_gone), ["offline", "lost"]);
}
