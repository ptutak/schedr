//! What a worker says on its stream, sorted once by where it is handled: in the master's round,
//! with the worker's trigger messages, or in the worker's own turn. Each handler takes its own
//! type, so a turn can't be given what moves runs forward (M5.2cB, decision 505).

use schedr_proto::pb::{self, worker_message};

/// A worker's message, by where it is handled.
#[derive(Debug, Clone, PartialEq)]
pub enum WorkerSaid {
    /// In the next round.
    Round(RoundMessage),
    /// With the trigger messages it came with.
    Trigger(TriggerReport),
    /// In the worker's turn.
    Turn(TurnMessage),
}

/// What the round handles, not a turn: what moves an instance, and so its run, forward; a
/// `Started` with them, which keeps its order; and a `Deregister`, which ends the worker's open
/// attempts.
#[derive(Debug, Clone, PartialEq)]
pub enum RoundMessage {
    /// An attempt started.
    Started(pb::Started),
    /// An attempt ended.
    Finished(pb::Finished),
    /// A task ended, its cleanup still to come.
    TaskEnded(pb::TaskEnded),
    /// An assignment refused.
    Rejected(pb::Rejected),
    /// The worker leaves.
    Deregister(pb::Deregister),
}

/// What a worker says of a trigger it runs.
#[derive(Debug, Clone, PartialEq)]
pub enum TriggerReport {
    /// An event it found.
    Event(pb::TriggerEvent),
    /// A poke of it done.
    Poked(pb::TriggerPoked),
    /// It stopped.
    Stopped(pb::TriggerStopped),
}

/// What a worker's turn handles, each message alone.
#[derive(Debug, Clone, PartialEq)]
pub enum TurnMessage {
    /// A second registration: refused, it is only a stream's first message.
    Register(pb::Register),
    /// A heartbeat.
    Heartbeat(pb::Heartbeat),
    /// The worker's warnings.
    Warnings(pb::Warnings),
    /// A root's code changed there.
    CodeVersionChanged(pb::CodeVersionChanged),
    /// An API call of a task or a trigger.
    ApiCall(pb::ApiCall),
    /// A cleanup's process waits for the master's word.
    CleanupStart(pb::CleanupStart),
    /// Handles an attempt registered.
    HandlesAdded(pb::HandlesAdded),
    /// What an extension reported of an attempt.
    AttemptReported(pb::AttemptReported),
    /// The worker drains.
    Draining(pb::Draining),
    /// A connections job answered.
    ConnectionJobDone(pb::ConnectionJobDone),
}

impl From<worker_message::Message> for WorkerSaid {
    fn from(message: worker_message::Message) -> Self {
        use worker_message::Message as M;
        match message {
            M::Started(m) => Self::Round(RoundMessage::Started(m)),
            M::Finished(m) => Self::Round(RoundMessage::Finished(m)),
            M::TaskEnded(m) => Self::Round(RoundMessage::TaskEnded(m)),
            M::Rejected(m) => Self::Round(RoundMessage::Rejected(m)),
            M::Deregister(m) => Self::Round(RoundMessage::Deregister(m)),
            M::TriggerEvent(m) => Self::Trigger(TriggerReport::Event(m)),
            M::TriggerPoked(m) => Self::Trigger(TriggerReport::Poked(m)),
            M::TriggerStopped(m) => Self::Trigger(TriggerReport::Stopped(m)),
            M::Register(m) => Self::Turn(TurnMessage::Register(m)),
            M::Heartbeat(m) => Self::Turn(TurnMessage::Heartbeat(m)),
            M::Warnings(m) => Self::Turn(TurnMessage::Warnings(m)),
            M::CodeVersionChanged(m) => Self::Turn(TurnMessage::CodeVersionChanged(m)),
            M::ApiCall(m) => Self::Turn(TurnMessage::ApiCall(m)),
            M::CleanupStart(m) => Self::Turn(TurnMessage::CleanupStart(m)),
            M::HandlesAdded(m) => Self::Turn(TurnMessage::HandlesAdded(m)),
            M::AttemptReported(m) => Self::Turn(TurnMessage::AttemptReported(m)),
            M::Draining(m) => Self::Turn(TurnMessage::Draining(m)),
            M::ConnectionJobDone(m) => Self::Turn(TurnMessage::ConnectionJobDone(m)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Decision 505: only the round moves runs forward, so what does so is the round's; trigger
    /// messages are handled, and timed, as their own part of a turn (M5.2f); the rest is the
    /// turn's. A new message of the protocol doesn't compile until it is sorted.
    #[test]
    fn each_message_goes_where_it_is_handled() {
        use worker_message::Message as M;
        for message in [
            M::Started(pb::Started::default()),
            M::Finished(pb::Finished::default()),
            M::TaskEnded(pb::TaskEnded::default()),
            M::Rejected(pb::Rejected::default()),
            M::Deregister(pb::Deregister {}),
        ] {
            let said = WorkerSaid::from(message);
            assert!(matches!(said, WorkerSaid::Round(_)), "{said:?}");
        }
        for message in [
            M::TriggerEvent(pb::TriggerEvent::default()),
            M::TriggerPoked(pb::TriggerPoked::default()),
            M::TriggerStopped(pb::TriggerStopped::default()),
        ] {
            let said = WorkerSaid::from(message);
            assert!(matches!(said, WorkerSaid::Trigger(_)), "{said:?}");
        }
        for message in [
            M::Register(pb::Register::default()),
            M::Heartbeat(pb::Heartbeat::default()),
            M::Warnings(pb::Warnings::default()),
            M::CodeVersionChanged(pb::CodeVersionChanged::default()),
            M::ApiCall(pb::ApiCall::default()),
            M::CleanupStart(pb::CleanupStart::default()),
            M::HandlesAdded(pb::HandlesAdded::default()),
            M::AttemptReported(pb::AttemptReported::default()),
            M::Draining(pb::Draining::default()),
            M::ConnectionJobDone(pb::ConnectionJobDone::default()),
        ] {
            let said = WorkerSaid::from(message);
            assert!(matches!(said, WorkerSaid::Turn(_)), "{said:?}");
        }
    }
}
