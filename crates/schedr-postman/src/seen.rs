//! What the postman handed each inbox lately (decision note 63): a repeat is dropped before the
//! inbox is called. It only saves work: the inbox drops repeats by envelope ID itself.

use std::collections::{HashSet, VecDeque};
use std::time::{Duration, Instant};

/// Envelope IDs handed to a deployment, at most `most` of them for `keep` each, oldest out
/// first.
#[derive(Debug)]
pub struct Seen {
    most: usize,
    keep: Duration,
    order: VecDeque<(Instant, String)>,
    ids: HashSet<String>,
}

impl Seen {
    /// Empty, keeping `most` IDs for `keep` each.
    #[must_use]
    pub fn new(most: usize, keep: Duration) -> Self {
        Self {
            most,
            keep,
            order: VecDeque::new(),
            ids: HashSet::new(),
        }
    }

    /// Whether `id` was handed over within `keep` of `now`.
    pub fn contains(&mut self, id: &str, now: Instant) -> bool {
        self.expire(now);
        self.ids.contains(id)
    }

    /// Notes `id` handed over at `now`.
    pub fn insert(&mut self, id: &str, now: Instant) {
        self.expire(now);
        if self.most == 0 || !self.ids.insert(id.to_owned()) {
            return;
        }
        self.order.push_back((now, id.to_owned()));
        while self.order.len() > self.most {
            if let Some((_, old)) = self.order.pop_front() {
                self.ids.remove(&old);
            }
        }
    }

    /// How many it holds.
    #[must_use]
    pub fn len(&self) -> usize {
        self.ids.len()
    }

    /// Whether it holds none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    fn expire(&mut self, now: Instant) {
        while let Some((at, _)) = self.order.front() {
            if now.saturating_duration_since(*at) < self.keep {
                break;
            }
            if let Some((_, old)) = self.order.pop_front() {
                self.ids.remove(&old);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_id_is_seen_for_its_time_and_the_oldest_go_past_the_most() {
        let start = Instant::now();
        let mut seen = Seen::new(2, Duration::from_secs(10));
        seen.insert("a", start);
        seen.insert("a", start);
        assert_eq!(seen.len(), 1, "once");
        seen.insert("b", start);
        assert!(seen.contains("a", start + Duration::from_secs(9)));
        seen.insert("c", start + Duration::from_secs(9));
        assert!(
            !seen.contains("a", start + Duration::from_secs(9)),
            "past the most"
        );
        assert!(seen.contains("b", start + Duration::from_secs(9)));
        assert!(
            !seen.contains("b", start + Duration::from_secs(10)),
            "past its time"
        );
        assert!(seen.contains("c", start + Duration::from_secs(10)));
        let mut none = Seen::new(0, Duration::from_secs(10));
        none.insert("a", start);
        assert!(none.is_empty());
    }
}
