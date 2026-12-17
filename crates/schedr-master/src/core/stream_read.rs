//! What a worker's stream says of the master's trigger messages on it (decision note 53): which
//! its worker has processed, when, and what its reports list. Facts only, recorded where messages
//! leave (delivery) and arrive (the stream's reader); the trigger loop's release rule reads them.
//! A trigger's message is never held unstarted, so the worker's processed number
//! (`WorkerClock.handled_sequence`) covers it as soon as it is handled, whatever task assignments
//! before it wait in its queue.

use schedr_model::TriggerInstanceId;
use schedr_model::WorkerId;
use std::collections::BTreeSet;

use jiff::Timestamp;
use schedr_proto::pb::{self, worker_message};

use super::{Arrivals, StreamRead};

/// Which trigger message went out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerMessage {
    /// An `AssignTrigger`.
    Assign,
    /// A `CancelTrigger`.
    Cancel,
}

/// A trigger run's messages on one stream.
#[derive(Debug, Default, Clone)]
pub(crate) struct TriggerSent {
    /// Its assignment's number.
    assign: Option<u64>,
    /// Its first cancel's number (one sent again later changes nothing: the first handled stops
    /// it).
    cancel: Option<u64>,
    /// When a message of the worker's first said that cancel was handled (master time).
    cancel_handled: Option<Timestamp>,
}

impl TriggerSent {
    /// Its lowest message's number on the stream: a report covering it knew the run.
    fn first(&self) -> Option<u64> {
        match (self.assign, self.cancel) {
            (Some(a), Some(c)) => Some(a.min(c)),
            (a, c) => a.or(c),
        }
    }
}

/// Whose stream a worker's current one is, for one of its trigger runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamOf {
    /// The process the run was given to.
    ItsProcess,
    /// Another, or none known: the worker started again since.
    AnotherProcess,
}

/// What a worker's stream settles about a trigger run (decision note 53).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerWord {
    /// It doesn't run there: its assignment was never sent, or a report of the stream that had
    /// handled one of its messages leaves it out, no stop of it waiting to be handled.
    NotThere,
    /// Its worker handled its cancel; the master heard so at this moment (master time).
    CancelHandled(Timestamp),
    /// Nothing the stream says settles it (a message not handled yet, none sent on the stream,
    /// the stream gone): the release rule's timing decides.
    Unsettled,
    /// A `TriggerStopped` of it arrived and waits to be handled: nothing lets it go before it is
    /// (Codex's review of decision note 53: its strike, or its call done, would be lost).
    StopWaits,
}

impl StreamRead {
    /// The worker has processed up to [`Self::processed`], heard `at`: a cancel it covers
    /// timed. Whether a trigger's word changed (a cancel newly handled).
    fn processed_up_to(&mut self, at: Timestamp) -> bool {
        let read = self.processed;
        let mut news = false;
        for sent in self.triggers.values_mut() {
            if sent.cancel_handled.is_none() && sent.cancel.is_some_and(|c| c <= read) {
                sent.cancel_handled = Some(at);
                news = true;
            }
        }
        news
    }

    /// Whether a `TriggerStopped` of `instance` read on it waits to be handled.
    fn stop_waits(&self, instance: &TriggerInstanceId) -> bool {
        self.stops.get(instance).is_some_and(|n| *n > 0)
    }

    /// What it says of `instance` (see [`TriggerWord`]), a stop waiting aside (the caller's).
    fn word(&self, instance: &TriggerInstanceId) -> TriggerWord {
        let Some(sent) = self.triggers.get(instance) else {
            return TriggerWord::Unsettled;
        };
        if let (Some(first), Some((heard, listed))) = (sent.first(), &self.report)
            && first <= *heard
            && !listed.contains(instance)
        {
            return TriggerWord::NotThere;
        }
        sent.cancel_handled
            .map_or(TriggerWord::Unsettled, TriggerWord::CancelHandled)
    }

    /// A heartbeat, having handled up to `handled`, listed `listed`: whether a trigger's word may
    /// have changed.
    fn report(&mut self, handled: u64, listed: &[String]) -> bool {
        let listed: BTreeSet<TriggerInstanceId> = listed
            .iter()
            .map(|instance| TriggerInstanceId::new(instance.as_str()))
            .collect();
        let news = self.triggers.iter().any(|(instance, sent)| {
            sent.first().is_some_and(|first| first <= handled) && !listed.contains(instance)
        });
        // Its numbers only grow on a stream: a report read out of order changes nothing.
        if self.report.as_ref().is_none_or(|(had, _)| *had <= handled) {
            self.report = Some((handled, listed));
        }
        news
    }
}

impl Arrivals {
    /// A trigger run's `kind` message for `instance` went out as number `number` of
    /// `worker_id`'s stream `stream`.
    ///
    /// The worker's answer may have been read already (it races delivery's record): a cancel
    /// already processed is timed from `at`, and a report already leaving the run out wakes the
    /// loop, whichever side records first (agy's review of decision note 53).
    pub fn trigger_sent(
        &self,
        (worker_id, stream): (&WorkerId, u64),
        instance: &TriggerInstanceId,
        kind: TriggerMessage,
        (number, at): (u64, Timestamp),
    ) {
        let mut inner = self.inner();
        inner.triggers_unsent.remove(instance);
        let Some(read) = inner
            .streams
            .get_mut(worker_id)
            .filter(|read| read.id == stream)
        else {
            return;
        };
        let sent = read.triggers.entry(instance.to_owned()).or_default();
        match kind {
            TriggerMessage::Assign => sent.assign = Some(number),
            TriggerMessage::Cancel => {
                sent.cancel.get_or_insert(number);
            }
        }
        let mut news = false;
        if sent.cancel_handled.is_none() && sent.cancel.is_some_and(|c| c <= read.processed) {
            sent.cancel_handled = Some(at);
            news = true;
        }
        let first = sent.first();
        news |= read.report.as_ref().is_some_and(|(handled, listed)| {
            first.is_some_and(|first| first <= *handled) && !listed.contains(instance)
        });
        inner.trigger_news |= news;
    }

    /// `instance`'s assignment to `worker_id` was never sent: it never started there.
    pub fn trigger_unsent(&self, worker_id: &WorkerId, instance: &TriggerInstanceId) {
        let mut inner = self.inner();
        inner
            .triggers_unsent
            .insert(instance.to_owned(), worker_id.to_owned());
        // Let go at once: the loop woken for it (agy's review of decision note 53).
        inner.trigger_news = true;
    }

    /// A heartbeat of `worker_id`'s stream `stream`, having handled up to `handled`, listed
    /// `listed` as its running triggers.
    pub fn trigger_report(
        &self,
        (worker_id, stream): (&WorkerId, u64),
        handled: u64,
        listed: &[String],
    ) {
        let mut inner = self.inner();
        let Some(read) = inner
            .streams
            .get_mut(worker_id)
            .filter(|read| read.id == stream)
        else {
            return;
        };
        let news = read.report(handled, listed);
        inner.trigger_news |= news;
    }

    /// A message of `worker_id`'s stream `stream` read at `at` (master time): what it says, all in
    /// one update, so the release rule never sees part of it (Codex's review of decision note 53:
    /// a `TriggerStopped`'s clock recorded before the stop let its run go). What it carries first
    /// (a heartbeat's report, a stop waiting to be handled), then its clock: settled (B240),
    /// processed (a cancel it covers timed from `at`) and received.
    pub fn message_read(
        &self,
        (worker_id, stream): (&WorkerId, u64),
        message: &pb::WorkerMessage,
        at: Timestamp,
    ) {
        let mut inner = self.inner();
        let Some(read) = inner
            .streams
            .get_mut(worker_id)
            .filter(|read| read.id == stream)
        else {
            return;
        };
        let handled = message.clock.as_ref().map_or(0, |c| c.handled_sequence);
        let mut news = match &message.message {
            Some(worker_message::Message::Heartbeat(beat)) => {
                read.report(handled, &beat.running_triggers)
            }
            Some(worker_message::Message::TriggerStopped(stopped)) => {
                *read
                    .stops
                    .entry(TriggerInstanceId::new(stopped.instance_id.clone()))
                    .or_insert(0) += 1;
                false
            }
            _ => false,
        };
        if let Some(clock) = &message.clock {
            read.read = read.read.max(schedr_proto::settled(clock));
            read.processed = read.processed.max(clock.handled_sequence);
            read.received = read.received.max(clock.heard_sequence);
            news |= read.processed_up_to(at);
        }
        inner.trigger_news |= news;
    }

    /// A `TriggerStopped` of `instance` was read on `worker_id`'s stream `stream`, to be
    /// handled.
    pub fn trigger_stop_arrived(
        &self,
        (worker_id, stream): (&WorkerId, u64),
        instance: &TriggerInstanceId,
    ) {
        let mut inner = self.inner();
        if let Some(read) = inner
            .streams
            .get_mut(worker_id)
            .filter(|read| read.id == stream)
        {
            *read.stops.entry(instance.to_owned()).or_insert(0) += 1;
        }
    }

    /// The `TriggerStopped`s of `instances` read on `worker_id`'s stream `stream` were handled
    /// (or failed to be).
    pub fn trigger_stops_handled(
        &self,
        (worker_id, stream): (&WorkerId, u64),
        instances: &[TriggerInstanceId],
    ) {
        let mut inner = self.inner();
        let Some(read) = inner
            .streams
            .get_mut(worker_id)
            .filter(|read| read.id == stream)
        else {
            return;
        };
        for instance in instances {
            if let Some(count) = read.stops.get_mut(instance) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    read.stops.remove(instance);
                }
            }
        }
        inner.trigger_news = true;
    }

    /// What `worker_id`'s current stream settles about `instance` (decision note 53): its
    /// assignment never sent, whatever the stream; the rest only when the stream is of
    /// [`StreamOf::ItsProcess`] (Codex's review: a cancel of an older process's run, delivered to
    /// the new one and handled there, says nothing of the older).
    #[must_use]
    pub fn trigger_word(
        &self,
        worker_id: &WorkerId,
        instance: &TriggerInstanceId,
        stream: StreamOf,
    ) -> TriggerWord {
        let inner = self.inner();
        let read = inner.streams.get(worker_id);
        // A stop waiting comes first, whoever's stream: it is that run's word.
        if read.is_some_and(|read| read.stop_waits(instance)) {
            return TriggerWord::StopWaits;
        }
        if inner
            .triggers_unsent
            .get(instance)
            .is_some_and(|w| w == worker_id)
        {
            return TriggerWord::NotThere;
        }
        if stream == StreamOf::AnotherProcess {
            return TriggerWord::Unsettled;
        }
        read.map_or(TriggerWord::Unsettled, |read| read.word(instance))
    }

    /// Forgets every trigger fact but those of `instances` (the runs still held).
    pub fn keep_triggers(&self, instances: &BTreeSet<&str>) {
        let mut inner = self.inner();
        inner
            .triggers_unsent
            .retain(|instance, _| instances.contains(instance.as_str()));
        for read in inner.streams.values_mut() {
            read.triggers
                .retain(|instance, _| instances.contains(instance.as_str()));
        }
    }

    /// A message of `worker_id`'s stream `stream`, arriving `at` (master time), said it had
    /// processed the master's messages up to `number` (unstarted assignments it holds included):
    /// a trigger's cancel it covers timed from `at` (decision note 53).
    pub fn processed(&self, worker_id: &WorkerId, stream: u64, number: u64, at: Timestamp) {
        let mut inner = self.inner();
        let Some(read) = inner
            .streams
            .get_mut(worker_id)
            .filter(|read| read.id == stream)
        else {
            return;
        };
        read.processed = read.processed.max(number);
        let news = read.processed_up_to(at);
        inner.trigger_news |= news;
    }

    /// A message of `worker_id`'s stream `stream` said it had received the master's messages up
    /// to `number`.
    pub fn received(&self, worker_id: &WorkerId, stream: u64, number: u64) {
        if let Some(read) = self
            .inner()
            .streams
            .get_mut(worker_id)
            .filter(|read| read.id == stream)
        {
            read.received = read.received.max(number);
        }
    }

    /// What `worker_id`'s stream `stream` last said it had processed and received of the
    /// master's messages, for a log.
    #[must_use]
    pub fn processed_and_received(&self, worker_id: &WorkerId, stream: u64) -> Option<(u64, u64)> {
        self.inner()
            .streams
            .get(worker_id)
            .filter(|read| read.id == stream)
            .map(|read| (read.processed, read.received))
    }

    /// Whether any trigger fact is kept: the trigger loop prunes them even with no trigger left
    /// (agy's review of decision note 53: a finished one's woke the loop at every heartbeat).
    #[must_use]
    pub fn has_trigger_facts(&self) -> bool {
        let inner = self.inner();
        !inner.triggers_unsent.is_empty() || inner.streams.values().any(|r| !r.triggers.is_empty())
    }

    /// Whether a stream's word may have let a trigger run go since this was last asked.
    #[must_use]
    pub fn take_trigger_news(&self) -> bool {
        std::mem::take(&mut self.inner().trigger_news)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(ms: i64) -> Timestamp {
        Timestamp::UNIX_EPOCH + jiff::SignedDuration::from_millis(ms)
    }

    #[test]
    fn another_streams_facts_are_not_this_ones() {
        let arrivals = Arrivals::default();
        let old = arrivals.new_stream(&WorkerId::new("w1"));
        arrivals.trigger_sent(
            (&WorkerId::new("w1"), old),
            &TriggerInstanceId::new("t1"),
            TriggerMessage::Cancel,
            (1, at(0)),
        );
        let new = arrivals.new_stream(&WorkerId::new("w1"));
        arrivals.processed(&WorkerId::new("w1"), new, 1, at(40_001));
        assert_eq!(
            arrivals.trigger_word(
                &WorkerId::new("w1"),
                &TriggerInstanceId::new("t1"),
                StreamOf::ItsProcess
            ),
            TriggerWord::Unsettled
        );
    }

    #[test]
    fn a_cancel_is_timed_from_when_it_was_heard_handled_and_only_once() {
        let arrivals = Arrivals::default();
        let stream = arrivals.new_stream(&WorkerId::new("w1"));
        arrivals.trigger_sent(
            (&WorkerId::new("w1"), stream),
            &TriggerInstanceId::new("t1"),
            TriggerMessage::Cancel,
            (3, at(0)),
        );
        arrivals.trigger_sent(
            (&WorkerId::new("w1"), stream),
            &TriggerInstanceId::new("t1"),
            TriggerMessage::Cancel,
            (5, at(0)),
        );
        arrivals.processed(&WorkerId::new("w1"), stream, 3, at(1_000));
        assert!(arrivals.take_trigger_news());
        arrivals.processed(&WorkerId::new("w1"), stream, 5, at(2_000));
        assert!(!arrivals.take_trigger_news(), "heard once");
        assert_eq!(
            arrivals.trigger_word(
                &WorkerId::new("w1"),
                &TriggerInstanceId::new("t1"),
                StreamOf::ItsProcess
            ),
            TriggerWord::CancelHandled(at(1_000))
        );
        arrivals.keep_triggers(&BTreeSet::new());
        assert_eq!(
            arrivals.trigger_word(
                &WorkerId::new("w1"),
                &TriggerInstanceId::new("t1"),
                StreamOf::ItsProcess
            ),
            TriggerWord::Unsettled
        );
    }

    #[test]
    fn a_report_read_late_doesnt_replace_a_later_one() {
        let arrivals = Arrivals::default();
        let stream = arrivals.new_stream(&WorkerId::new("w1"));
        arrivals.trigger_sent(
            (&WorkerId::new("w1"), stream),
            &TriggerInstanceId::new("t1"),
            TriggerMessage::Assign,
            (3, at(0)),
        );
        arrivals.trigger_report((&WorkerId::new("w1"), stream), 4, &["t1".to_owned()]);
        arrivals.trigger_report((&WorkerId::new("w1"), stream), 2, &[]);
        assert_eq!(
            arrivals.trigger_word(
                &WorkerId::new("w1"),
                &TriggerInstanceId::new("t1"),
                StreamOf::ItsProcess
            ),
            TriggerWord::Unsettled
        );
    }

    #[test]
    fn a_stops_clock_never_shows_without_its_stop() {
        // Codex's second review of decision note 53: one update for a `TriggerStopped`, its stop
        // waiting recorded with the clock that shows its cancel handled.
        let arrivals = Arrivals::default();
        let stream = arrivals.new_stream(&WorkerId::new("w1"));
        arrivals.trigger_sent(
            (&WorkerId::new("w1"), stream),
            &TriggerInstanceId::new("t1"),
            TriggerMessage::Cancel,
            (3, at(0)),
        );
        let stopped = pb::WorkerMessage {
            message: Some(worker_message::Message::TriggerStopped(
                pb::TriggerStopped {
                    instance_id: "t1".to_owned(),
                    ..pb::TriggerStopped::default()
                },
            )),
            clock: Some(pb::WorkerClock {
                sequence: 4,
                handled_sequence: 3,
                heard_sequence: 3,
                held_sequences: Vec::new(),
            }),
        };
        arrivals.message_read((&WorkerId::new("w1"), stream), &stopped, at(1_000));
        assert_eq!(
            arrivals.trigger_word(
                &WorkerId::new("w1"),
                &TriggerInstanceId::new("t1"),
                StreamOf::ItsProcess
            ),
            TriggerWord::StopWaits
        );
        arrivals.trigger_stops_handled(
            (&WorkerId::new("w1"), stream),
            &[TriggerInstanceId::new("t1".to_owned())],
        );
        assert_eq!(
            arrivals.trigger_word(
                &WorkerId::new("w1"),
                &TriggerInstanceId::new("t1"),
                StreamOf::ItsProcess
            ),
            TriggerWord::CancelHandled(at(1_000))
        );
    }

    #[test]
    fn a_cancel_answered_before_delivery_records_it_is_timed_from_the_record() {
        // agy's review of decision note 53: the worker's answer read first, then delivery's
        // record of the cancel's number: handled all the same, and the loop woken.
        let arrivals = Arrivals::default();
        let stream = arrivals.new_stream(&WorkerId::new("w1"));
        arrivals.processed(&WorkerId::new("w1"), stream, 3, at(1_000));
        assert!(!arrivals.take_trigger_news());
        arrivals.trigger_sent(
            (&WorkerId::new("w1"), stream),
            &TriggerInstanceId::new("t1"),
            TriggerMessage::Cancel,
            (3, at(1_005)),
        );
        assert_eq!(
            arrivals.trigger_word(
                &WorkerId::new("w1"),
                &TriggerInstanceId::new("t1"),
                StreamOf::ItsProcess
            ),
            TriggerWord::CancelHandled(at(1_005))
        );
        assert!(arrivals.take_trigger_news());
        // A report leaving an assignment out, read before its record: the loop woken too.
        arrivals.trigger_report((&WorkerId::new("w1"), stream), 4, &[]);
        let _ = arrivals.take_trigger_news();
        arrivals.trigger_sent(
            (&WorkerId::new("w1"), stream),
            &TriggerInstanceId::new("t2"),
            TriggerMessage::Assign,
            (4, at(1_010)),
        );
        assert!(arrivals.take_trigger_news());
        assert_eq!(
            arrivals.trigger_word(
                &WorkerId::new("w1"),
                &TriggerInstanceId::new("t2"),
                StreamOf::ItsProcess
            ),
            TriggerWord::NotThere
        );
    }

    #[test]
    fn an_assignment_never_sent_wakes_the_loop() {
        let arrivals = Arrivals::default();
        arrivals.trigger_unsent(&WorkerId::new("w1"), &TriggerInstanceId::new("t1"));
        assert!(arrivals.take_trigger_news());
        assert!(arrivals.has_trigger_facts());
        arrivals.keep_triggers(&BTreeSet::new());
        assert!(!arrivals.has_trigger_facts());
    }
}
