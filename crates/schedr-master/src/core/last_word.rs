//! When each worker process was last heard from, and so from when nothing can have answered it:
//! the one record the loss of a worker, the release of a trigger run and the hold of a replaced
//! incarnation's attempts ask (B371, B373 and B374 were each a step one of the three lacked).
//!
//! A process's word is its last message, handled or only arrived (B6). An answer follows the
//! message it answers, so once its session has ended a process was last answered no later than its
//! last word; but for a deposed master, which may answer those it had until
//! [`Arrivals::deposed_until`].

use super::arrivals::Arrived;
use super::{Arrivals, BTreeMap, BTreeSet};
use jiff::{SignedDuration, Timestamp};
use schedr_model::WorkerId;

/// A worker's current process, as this master knows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Process {
    incarnation: String,
    /// When its last message was handled (or it registered, or was read back), in master time.
    handled: Timestamp,
}

/// What [`Arrivals`] keeps of the processes' last words.
#[derive(Debug, Default)]
pub(super) struct LastWords {
    current: BTreeMap<WorkerId, Process>,
    /// Per process no longer its worker's current one: its last word.
    gone: BTreeMap<String, Timestamp>,
    /// Until when a deposed master may still answer (its last words, for this one).
    deposed_until: Timestamp,
}

impl Arrivals {
    /// A deposed master may answer the workers it had until `at` (decision 444), in master time:
    /// what this master doesn't know of a process counts from there.
    pub(crate) fn set_deposed_until(&self, at: Timestamp) {
        self.inner().words.deposed_until = at;
    }

    /// Until when a deposed master may still answer, in master time.
    pub(crate) fn deposed_until(&self) -> Timestamp {
        self.inner().words.deposed_until
    }

    /// `worker_id`'s current process is `incarnation`, heard `at`; another it had is gone, as
    /// [`Self::process_gone`].
    pub(super) fn process_is(
        &self,
        worker_id: &WorkerId,
        incarnation: &str,
        at: Timestamp,
        longest: SignedDuration,
    ) {
        let mut inner = self.inner();
        if inner
            .words
            .current
            .get(worker_id)
            .is_some_and(|known| known.incarnation != incarnation)
        {
            inner.process_gone(worker_id, longest);
        }
        inner.words.current.insert(
            worker_id.to_owned(),
            Process {
                incarnation: incarnation.to_owned(),
                handled: at,
            },
        );
    }

    /// `worker_id`'s current process, for an undone registration to put back.
    pub(super) fn process(&self, worker_id: &WorkerId) -> Option<Process> {
        self.inner().words.current.get(worker_id).cloned()
    }

    /// `worker_id`'s current process is `known` again: a registration undone.
    pub(super) fn process_back(&self, worker_id: &WorkerId, known: Process) {
        self.inner()
            .words
            .current
            .insert(worker_id.to_owned(), known);
    }

    /// `worker_id`'s current process stops being it (forgotten, or replaced), its session ended:
    /// its last word is kept. Those of processes last heard more than `longest` (the longest
    /// hold) before it are forgotten: a trigger run of theirs is let go by then anyway (agy's
    /// fourteenth review of M5.3j: on a cluster whose trigger pass never runs, they piled up).
    pub(super) fn process_gone(&self, worker_id: &WorkerId, longest: SignedDuration) {
        self.inner().process_gone(worker_id, longest);
    }

    /// A message of `worker_id`'s was handled `at`.
    pub(super) fn handled(&self, worker_id: &WorkerId, at: Timestamp) {
        if let Some(known) = self.inner().words.current.get_mut(worker_id) {
            known.handled = at;
        }
    }

    /// The last word of `worker_id`'s current process on its own stream: a registration waiting
    /// isn't its word (agy's thirteenth review of M5.3j). None: not known.
    pub(crate) fn own_word(&self, worker_id: &WorkerId) -> Option<Timestamp> {
        self.inner().own_word(worker_id)
    }

    /// The last word of `worker_id`, a `Register` of its that waits counted (B6). None: not known.
    pub(crate) fn last_word(&self, worker_id: &WorkerId) -> Option<Timestamp> {
        let inner = self.inner();
        let own = inner.own_word(worker_id)?;
        let waiting = inner.registering.get(worker_id).map(|(at, _)| *at);
        Some(waiting.map_or(own, |at| at.max(own)))
    }

    /// The last word of `worker_id`'s process `incarnation`: as [`Self::own_word`] while it is
    /// the worker's current one, else what was kept of it. None: not known. A registration
    /// waiting doesn't count: perhaps another process's, and not answered yet, so it moved no
    /// process's cutoff (agy's review of R1.5.2j).
    pub(crate) fn last_word_of(
        &self,
        worker_id: &WorkerId,
        incarnation: &str,
    ) -> Option<Timestamp> {
        let inner = self.inner();
        match inner.words.current.get(worker_id) {
            Some(known) if known.incarnation == incarnation => inner.own_word(worker_id),
            _ => inner.words.gone.get(incarnation).copied(),
        }
    }

    /// Forgets the last words of the gone processes but `processes`: no held trigger run needs
    /// them.
    pub(super) fn keep_gone(&self, processes: &BTreeSet<&str>) {
        self.inner()
            .words
            .gone
            .retain(|process, _| processes.contains(process.as_str()));
    }
}

impl Arrived {
    fn own_word(&self, worker_id: &WorkerId) -> Option<Timestamp> {
        let known = self.words.current.get(worker_id)?;
        let arrived = self.last.get(worker_id).copied();
        Some(arrived.map_or(known.handled, |at| at.max(known.handled)))
    }

    fn process_gone(&mut self, worker_id: &WorkerId, longest: SignedDuration) {
        let Some(word) = self.own_word(worker_id) else {
            return;
        };
        let Some(known) = self.words.current.remove(worker_id) else {
            return;
        };
        let gone = &mut self.words.gone;
        gone.retain(|_, at| word.duration_since(*at) < longest);
        let kept = gone.entry(known.incarnation).or_insert(word);
        *kept = (*kept).max(word);
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    const LONGEST: SignedDuration = SignedDuration::from_secs(100);

    fn at(seconds: i64) -> Timestamp {
        Timestamp::from_second(1_000_000 + seconds).unwrap()
    }

    fn w1() -> WorkerId {
        WorkerId::new("w1")
    }

    #[test]
    fn a_last_word_is_the_later_of_the_handled_and_the_arrived() {
        let arrivals = Arrivals::default();
        assert_eq!(arrivals.last_word(&w1()), None, "not known");
        arrivals.process_is(&w1(), "i1", at(0), LONGEST);
        assert_eq!(arrivals.last_word(&w1()), Some(at(0)));
        arrivals.arrived(&w1(), at(5));
        assert_eq!(arrivals.last_word_of(&w1(), "i1"), Some(at(5)), "arrived");
        arrivals.handled(&w1(), at(7));
        assert_eq!(arrivals.own_word(&w1()), Some(at(7)), "handled");
    }

    /// B6 and agy's thirteenth review of M5.3j: a registration waiting is a sign of life of its
    /// worker, not its current process's word, perhaps an older one's.
    #[test]
    fn a_registration_waiting_is_the_workers_word_not_its_process_s() {
        let arrivals = Arrivals::default();
        arrivals.process_is(&w1(), "i1", at(0), LONGEST);
        let waiting = arrivals.registering(&w1(), at(9), Vec::new());
        assert_eq!(arrivals.last_word(&w1()), Some(at(9)));
        assert_eq!(arrivals.own_word(&w1()), Some(at(0)));
        assert_eq!(arrivals.last_word_of(&w1(), "i1"), Some(at(0)), "waiting");
        arrivals.process_is(&w1(), "i2", at(10), LONGEST);
        drop(waiting);
        assert_eq!(arrivals.last_word_of(&w1(), "i1"), Some(at(0)), "its own");
        assert_eq!(arrivals.last_word_of(&w1(), "i2"), Some(at(10)));
    }

    #[test]
    fn a_gone_processs_word_is_kept_while_it_may_be_asked_for() {
        let arrivals = Arrivals::default();
        arrivals.process_is(&w1(), "i1", at(0), LONGEST);
        // The same process again: not gone.
        arrivals.process_is(&w1(), "i1", at(1), LONGEST);
        arrivals.process_gone(&w1(), LONGEST);
        assert_eq!(arrivals.last_word(&w1()), None, "no current process");
        assert_eq!(arrivals.last_word_of(&w1(), "i1"), Some(at(1)));
        // One gone much later drops it; what no run held needs goes too.
        arrivals.process_is(&w1(), "i2", at(101), LONGEST);
        arrivals.process_gone(&w1(), LONGEST);
        assert_eq!(arrivals.last_word_of(&w1(), "i1"), None);
        arrivals.keep_gone(&BTreeSet::from(["i3"]));
        assert_eq!(arrivals.last_word_of(&w1(), "i2"), None);
    }

    #[test]
    fn a_registration_undone_puts_the_process_back() {
        let arrivals = Arrivals::default();
        arrivals.process_is(&w1(), "i1", at(3), LONGEST);
        let before = arrivals.process(&w1()).unwrap();
        arrivals.process_is(&w1(), "i2", at(50), LONGEST);
        arrivals.process_back(&w1(), before);
        assert_eq!(arrivals.last_word(&w1()), Some(at(3)));
        assert_eq!(arrivals.last_word_of(&w1(), "i2"), None);
    }
}
