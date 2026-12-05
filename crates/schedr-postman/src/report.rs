//! The postman's report of itself (decision notes 90, 94 and 95): what it serves, its buses and
//! trusted peers, each deployment's listening and the last hour's counts, sent to each
//! deployment it fetches from with a fetch, at most every `every` and at once when anything but
//! the counts changed. Each deployment keeps its copies' latest for the Deployments page.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::time::{Duration, Instant};

use schedr_api::messages::{
    BusReport, DeploymentListening, MessageCount, PeerReport, PostmanReport, UnverifiedCount,
};

#[cfg(test)]
mod tests;

/// How many minutes a count is kept: the last hour.
const MINUTES: u64 = 60;

/// Counts by key over the last hour, a bucket a minute, at most `most` keys apart: a new key
/// past them is folded into its `other` (agy's review of M5.4f: names under a prefix anyone
/// may send on grew the report without bound).
#[derive(Debug)]
pub struct Hourly<K> {
    start: Instant,
    buckets: VecDeque<(u64, BTreeMap<K, u64>)>,
    /// Each key counted apart, and in how many buckets.
    present: BTreeMap<K, usize>,
    /// Each key the others were folded into, and in how many buckets: apart from `present`,
    /// so they take no name's place (agy's third review of M5.4f).
    folded: BTreeMap<K, usize>,
    most: usize,
    other: fn(K) -> K,
}

impl<K: Ord + Clone> Hourly<K> {
    /// Empty, its minutes counted from `start`, at most `most` keys apart, a key past them
    /// counted as `other` makes it.
    #[must_use]
    pub const fn new(start: Instant, most: usize, other: fn(K) -> K) -> Self {
        Self {
            start,
            buckets: VecDeque::new(),
            present: BTreeMap::new(),
            folded: BTreeMap::new(),
            most,
            other,
        }
    }

    fn minute(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.start).as_secs() / 60
    }

    /// Adds `count` to `key` at `now`.
    pub fn add(&mut self, now: Instant, key: K, count: u64) {
        if count == 0 {
            return;
        }
        let minute = self.minute(now);
        self.forget(minute);
        let apart = self.present.contains_key(&key) || self.present.len() < self.most;
        let key = if apart { key } else { (self.other)(key) };
        if self.buckets.back().is_none_or(|(at, _)| *at < minute) {
            self.buckets.push_back((minute, BTreeMap::new()));
        }
        if let Some((_, counts)) = self.buckets.back_mut() {
            let entry = counts.entry(key.clone()).or_default();
            if *entry == 0 {
                let kept = if apart {
                    &mut self.present
                } else {
                    &mut self.folded
                };
                *kept.entry(key).or_default() += 1;
            }
            *entry += count;
        }
    }

    /// Each key's count over the hour up to `now`.
    pub fn totals(&mut self, now: Instant) -> BTreeMap<K, u64> {
        self.forget(self.minute(now));
        let mut totals = BTreeMap::new();
        for (_, counts) in &self.buckets {
            for (key, count) in counts {
                *totals.entry(key.clone()).or_default() += count;
            }
        }
        totals
    }

    /// Drops the buckets an hour old at `minute`, and the keys only they had.
    fn forget(&mut self, minute: u64) {
        while self
            .buckets
            .front()
            .is_some_and(|(at, _)| at + MINUTES <= minute)
        {
            if let Some((_, counts)) = self.buckets.pop_front() {
                for key in counts.keys() {
                    for kept in [&mut self.present, &mut self.folded] {
                        if let Some(left) = kept.get_mut(key) {
                            *left -= 1;
                            if *left == 0 {
                                kept.remove(key);
                            }
                        }
                    }
                }
            }
        }
    }
}

/// What the names past the most counted apart are counted as.
pub const OTHER_NAMES: &str = "(other names)";

/// A delivered message's name and origin: verified, its federation and sender.
pub type Delivered = (String, Option<String>, Option<String>);

/// What the postman counts for its report, and when it last sent it to each deployment.
#[derive(Debug)]
pub struct Reporting {
    /// The longest between two reports to one deployment.
    every: Duration,
    /// Its buses, as configured.
    buses: Vec<BusReport>,
    /// Messages acked, by name and the deployment whose outbox they left.
    taken: Hourly<(String, String)>,
    /// Messages a deployment's inbox took, by name and origin.
    delivered: Hourly<Delivered>,
    /// Messages read on a bus and delivered unverified, by bus and why.
    unverified: Hourly<(String, String)>,
    /// Each deployment's last report: when, and the hash of all but its counts.
    sent: HashMap<String, (Instant, u64)>,
    /// Each deployment whose last report failed, and when: not tried again before the period
    /// is over (agy's review of M5.4f: an older deployment refused one every round).
    failed: HashMap<String, Instant>,
}

impl Reporting {
    /// Reporting `buses` at most every `every`, counting from `start` at most `names` message
    /// names apart.
    #[must_use]
    pub fn new(every: Duration, buses: Vec<BusReport>, (start, names): (Instant, usize)) -> Self {
        Self {
            every,
            buses,
            taken: Hourly::new(start, names, |(_, from)| (OTHER_NAMES.to_owned(), from)),
            delivered: Hourly::new(start, names, |(_, federation, sender)| {
                (OTHER_NAMES.to_owned(), federation, sender)
            }),
            // A bus and a reason each: few, never folded in practice.
            unverified: Hourly::new(start, names, |key| key),
            sent: HashMap::new(),
            failed: HashMap::new(),
        }
    }

    /// The longest between two reports to one deployment.
    #[must_use]
    pub fn every(&self) -> Duration {
        self.every
    }

    /// Its buses, as configured.
    #[must_use]
    pub fn buses(&self) -> &[BusReport] {
        &self.buses
    }

    /// `count` messages named `name` left `deployment`'s outbox at `now`.
    pub fn taken(&mut self, now: Instant, deployment: &str, name: &str, count: u64) {
        self.taken
            .add(now, (name.to_owned(), deployment.to_owned()), count);
    }

    /// An inbox took a message of `key`'s name and origin at `now`.
    pub fn delivered(&mut self, now: Instant, key: Delivered) {
        self.delivered.add(now, key, 1);
    }

    /// A message read on `bus` is delivered unverified, for `why`.
    pub fn unverified(&mut self, now: Instant, bus: &str, why: &str) {
        self.unverified
            .add(now, (bus.to_owned(), why.to_owned()), 1);
    }

    /// The report at `now`, with what the round knows: its deployments, peers and listening.
    pub fn report(
        &mut self,
        now: Instant,
        deployments: Vec<String>,
        peers: Vec<PeerReport>,
        listening: Vec<DeploymentListening>,
    ) -> PostmanReport {
        let mut counts: Vec<MessageCount> = self
            .taken
            .totals(now)
            .into_iter()
            .map(|((name, from), taken)| MessageCount {
                name,
                from_deployment: Some(from),
                federation: None,
                sender: None,
                taken,
                delivered: 0,
            })
            .collect();
        counts.extend(self.delivered.totals(now).into_iter().map(
            |((name, federation, sender), delivered)| MessageCount {
                name,
                from_deployment: None,
                federation,
                sender,
                taken: 0,
                delivered,
            },
        ));
        let unverified = self
            .unverified
            .totals(now)
            .into_iter()
            .map(|((bus, why), count)| UnverifiedCount { bus, why, count })
            .collect();
        PostmanReport {
            to: String::new(),
            deployments,
            buses: self.buses.clone(),
            peers,
            listening,
            counts,
            unverified,
        }
    }

    /// The hash of a report's content but its counts, made of `deployments`, `peers`,
    /// `listening` and the buses: what makes one due at once when it changes. Made once a
    /// round, the counts only once one is due (agy's review of M5.4f).
    #[must_use]
    pub fn shape(
        &self,
        deployments: &[String],
        peers: &[PeerReport],
        listening: &[DeploymentListening],
    ) -> u64 {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        deployments.hash(&mut hasher);
        self.buses.hash(&mut hasher);
        for peer in peers {
            peer.name.hash(&mut hasher);
            peer.fingerprints.hash(&mut hasher);
        }
        // The listening as its JSON: what the deployments said, compared as it would be sent.
        serde_json::to_string(listening)
            .unwrap_or_default()
            .hash(&mut hasher);
        hasher.finish()
    }

    /// Whether `deployment` is due a report of `shape` at `now`: never sent, sent `every`
    /// ago, or its content but the counts changed since. A report that failed waits out the
    /// period first.
    #[must_use]
    pub fn due(&self, now: Instant, deployment: &str, shape: u64) -> bool {
        let over = |at: &Instant| now.saturating_duration_since(*at) >= self.every;
        self.failed.get(deployment).is_none_or(over)
            && self
                .sent
                .get(deployment)
                .is_none_or(|(at, sent)| over(at) || *sent != shape)
    }

    /// A report of `shape` went to `deployment`, its call ending at `now`.
    pub fn sent(&mut self, now: Instant, deployment: &str, shape: u64) {
        self.failed.remove(deployment);
        self.sent.insert(deployment.to_owned(), (now, shape));
    }

    /// The report to `deployment` failed, its call ending at `now`.
    pub fn failed(&mut self, now: Instant, deployment: &str) {
        self.failed.insert(deployment.to_owned(), now);
    }
}

/// A configured bus as the report says it: its brokers without credentials.
#[must_use]
pub fn bus_report(bus: &schedr_config::config::PostmanBus) -> BusReport {
    use schedr_config::config::BusKind;
    let (kind, brokers) = match bus.kind {
        BusKind::Kafka => (
            "kafka",
            bus.kafka
                .get("bootstrap.servers")
                .map(|servers| {
                    servers
                        .split(',')
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty())
                        .collect()
                })
                .unwrap_or_default(),
        ),
        BusKind::Rabbitmq => (
            "rabbitmq",
            bus.rabbitmq
                .as_ref()
                .map(|r| vec![without_user(&r.url)])
                .unwrap_or_default(),
        ),
    };
    BusReport {
        name: bus.name.clone(),
        kind: kind.to_owned(),
        brokers,
        prefix: bus.prefix.clone(),
    }
}

/// An AMQP URL without its scheme and user: `amqp://app@mq:5672/prod` is `mq:5672/prod`; an
/// `@` after the host (in the vhost) kept (agy's review of M5.4f).
fn without_user(url: &str) -> String {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let end = rest.find(['/', '?']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(end);
    let host = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    format!("{host}{tail}")
}
