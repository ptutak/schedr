//! A postman's round (decision 543, decision notes 63, 66, 68, 70, 75 and 80): fetch each
//! deployment's outbox under the lease, learn what each listens to, compute each message's
//! destinations, deliver, and ack what every destination took.
//!
//! The postman keeps nothing durable: a message not acked stays in its outbox and is fetched
//! again after its next try (decision note 67), and the inbox stores each envelope once, so a
//! crash anywhere delivers again and never runs anything twice.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::time::{Duration, Instant};

use futures_util::future::join_all;

use schedr_api::messages::{
    DeliveredMessage, Delivery, LeaseHeld, ListenerView, ListeningView, OutboxBatch,
};
use schedr_model::messages::Origin;

use crate::metrics::Metrics;
use crate::seen::Seen;

/// A deployment the postman serves, as its configuration names it.
#[derive(Clone)]
pub struct Target {
    /// Its name in logs and metrics.
    pub name: String,
    /// Its mailbox port's URL.
    pub url: String,
    /// The token its mailbox port takes, if it takes one: its file followed, so a token
    /// changed there is sent from then on, as the webserver takes it (agy's review of M5.4d).
    pub token: Option<schedr_api::auth::UiToken>,
}

impl std::fmt::Debug for Target {
    /// The token never shown.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Target")
            .field("name", &self.name)
            .field("url", &self.url)
            .field("token", &self.token.as_ref().map(|_| "****"))
            .finish()
    }
}

/// What a fetch of an outbox gave.
#[derive(Debug, Clone, PartialEq)]
pub enum Fetched {
    /// This copy holds the lease: the batch.
    Batch(OutboxBatch),
    /// Another copy of this postman holds it.
    Held(LeaseHeld),
}

/// What asking for a deployment's listening gave.
#[derive(Debug, Clone, PartialEq)]
pub enum Listened {
    /// Unchanged since the tag given.
    Unchanged,
    /// The listening, and its tag.
    Changed(ListeningView, Option<String>),
}

/// The calls a postman makes on mailboxes; the HTTP one in [`crate::http`], a fake in tests.
pub trait Mailbox {
    /// Fetches `target`'s outbox, taking the lease.
    fn fetch(&self, target: &Target) -> impl Future<Output = Result<Fetched, String>> + Send;
    /// What `target` listens to, unless unchanged since `tag`.
    fn listening(
        &self,
        target: &Target,
        tag: Option<&str>,
    ) -> impl Future<Output = Result<Listened, String>> + Send;
    /// Delivers `messages` to `target`'s inbox.
    fn deliver(
        &self,
        target: &Target,
        delivery: &Delivery,
    ) -> impl Future<Output = Result<(), String>> + Send;
    /// Acks `ids` in `target`'s outbox, `unheard` among them.
    fn ack(
        &self,
        target: &Target,
        ids: &[String],
        unheard: &[String],
    ) -> impl Future<Output = Result<(), String>> + Send;
}

/// How a postman works, from `[postman]` and its hidden settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    /// Its federation, stamped on every message it delivers.
    pub federation: String,
    /// After this many refused deliveries in a row a deployment is left out; 0 at the first,
    /// -1 never (decision note 70).
    pub refusals_before_out: i64,
    /// The first wait of a deployment left out, doubled up to `out_most`.
    pub out_first: Duration,
    /// The longest wait of a deployment left out.
    pub out_most: Duration,
    /// How many envelope IDs it remembers per deployment, and for how long (decision note 63).
    pub seen: (usize, Duration),
}

/// One deployment's state between rounds: what it listens to, its refusals, its seen IDs.
#[derive(Debug)]
struct Known {
    target: Target,
    /// What it listens to; none until learned, which holds back every message (agy's and Grok's
    /// reviews of M5.4d: "not learned yet" read as "listens to nothing" acked messages away).
    listening: Option<Vec<ListenerView>>,
    tag: Option<String>,
    most_messages: usize,
    most_bytes: usize,
    /// Rounds in a row it was asked and didn't say what it listens to; while at the threshold
    /// it is left out, until it answers (decision note 70).
    silent: u64,
    /// After a silence, it isn't called (fetched or asked) before then, the wait doubling: one
    /// schedule for one that can't be reached (agy's fourth review of M5.4d).
    calls_until: Option<Instant>,
    calls_wait: Duration,
    /// Deliveries it refused in a row; a piece taken ends the streak. At the threshold it is
    /// left out until `out_until`, its outbox still fetched (decision note 70).
    refused: u64,
    out_until: Option<Instant>,
    out_wait: Duration,
    seen: Seen,
    /// Since when it can't be reached, refuses, or its outbox can't be fetched (decision note
    /// 83), and when that was last said.
    down_since: Option<Instant>,
    said_down: Option<Instant>,
    /// After a failed fetch, not fetched again before then, the wait doubling (agy's second
    /// review of M5.4d: an unreachable outbox held every round for its timeout); set while its
    /// outbox fails.
    fetch_until: Option<Instant>,
    fetch_wait: Duration,
    /// Heard from this round: its listening is this round's (Grok's second review of M5.4d: a
    /// listening kept from before was acked from, a DAG listening since missing the message).
    fresh: bool,
    /// What happened to it this round, settled at the round's end.
    marks: Marks,
}

/// What a round's calls did to a deployment. The phases only note it; [`Postman::settle`]
/// applies it once, at the round's end, so a round counts one silence and one refusal at most
/// and every wait starts when the round ends (Grok's third review of M5.4d: two counts in one
/// outage, waits over before the round was).
#[derive(Debug, Default)]
struct Marks {
    /// A delivery piece it took.
    took: bool,
    /// Its outbox couldn't be fetched: the next fetch put off.
    fetch_failed: bool,
    /// Asked what it listens to, it didn't say: a silence.
    silent: bool,
    /// A delivery it refused, and how.
    refusal: Option<String>,
    /// What failed, for the down warning: what happened, and the error.
    failure: Option<(&'static str, String)>,
}

impl Known {
    /// Left out of destinations at `now`: for its refusals, or while silent `threshold` rounds
    /// in a row (`None`: never, -1) and not heard from this round: an answer brings it back
    /// at once, its messages delivered the same round.
    fn out(&self, now: Instant, threshold: Option<u64>) -> bool {
        self.refusing_out(now) || (!self.fresh && threshold.is_some_and(|most| self.silent >= most))
    }

    /// Left out for its refusals: its outbox is still fetched, it isn't asked.
    fn refusing_out(&self, now: Instant) -> bool {
        self.out_until.is_some_and(|until| now < until)
    }

    /// Its calls not put off after a silence.
    fn callable(&self, now: Instant) -> bool {
        self.calls_until.is_none_or(|until| now >= until)
    }

    /// Down: it can't be reached, its last delivery was refused, or its outbox can't be
    /// fetched (decision note 83); up once each works again.
    fn down(&self) -> bool {
        self.silent > 0 || self.refused > 0 || self.fetch_until.is_some()
    }
}

/// A postman, between rounds.
#[derive(Debug)]
pub struct Postman<M> {
    mailbox: M,
    settings: Settings,
    known: Vec<Known>,
    metrics: Metrics,
    unheard_said: HashMap<String, Instant>,
}

/// The most bytes and messages of a delivery to a deployment never asked.
const UNKNOWN_MOST_MESSAGES: usize = 100;
const UNKNOWN_MOST_BYTES: usize = 1024 * 1024;
/// How often a name with no listener is logged at most (decision note 68), and a deployment
/// down (decision note 83).
const UNHEARD_SAID: Duration = Duration::from_mins(1);

impl<M: Mailbox> Postman<M> {
    /// A postman carrying between `targets` through `mailbox`.
    #[must_use]
    pub fn new(mailbox: M, settings: Settings, targets: Vec<Target>, metrics: Metrics) -> Self {
        let known = targets
            .into_iter()
            .map(|target| Known {
                target,
                listening: None,
                tag: None,
                most_messages: UNKNOWN_MOST_MESSAGES,
                most_bytes: UNKNOWN_MOST_BYTES,
                silent: 0,
                calls_until: None,
                calls_wait: settings.out_first,
                refused: 0,
                out_until: None,
                out_wait: settings.out_first,
                seen: Seen::new(settings.seen.0, settings.seen.1),
                down_since: None,
                said_down: None,
                fetch_until: None,
                fetch_wait: settings.out_first,
                fresh: false,
                marks: Marks::default(),
            })
            .collect();
        Self {
            mailbox,
            settings,
            known,
            metrics,
            unheard_said: HashMap::new(),
        }
    }

    /// One round at `now`: what was fetched, delivered and acked. Each phase's calls go to
    /// every deployment at once, so one slow mailbox holds back only its own work (agy's and
    /// Grok's reviews of M5.4d).
    pub async fn round(&mut self, now: Instant) -> Turned {
        let started = Instant::now();
        let mut turned = Turned::default();
        for known in &mut self.known {
            known.fresh = false;
            known.marks = Marks::default();
        }
        let batches = self.fetch_all(now, &mut turned).await;
        let mut plan = Plan::default();
        for (source, batch) in &batches {
            let Some(sender) = batch.sender.as_deref() else {
                continue;
            };
            for message in &batch.messages {
                self.plan_message(*source, sender, message, now, &mut plan);
            }
        }
        self.deliver_all(&mut plan, now, &mut turned).await;
        self.ack_all(&batches, &plan, &mut turned).await;
        // Everything a round did counts from when it ended (agy's second and Grok's third
        // reviews of M5.4d).
        self.settle(now + started.elapsed());
        turned
    }

    /// Fetches every outbox under the lease; every deployment not heard from that way (another
    /// copy holds it, its fetch failed or is put off) is asked what it listens to, unless that
    /// is put off too. The batches this copy got, by deployment.
    async fn fetch_all(&mut self, now: Instant, turned: &mut Turned) -> Vec<(usize, OutboxBatch)> {
        let first = self.settings.out_first;
        let due: Vec<usize> = (0..self.known.len())
            .filter(|at| {
                let known = &self.known[*at];
                known.callable(now) && known.fetch_until.is_none_or(|until| now >= until)
            })
            .collect();
        let fetched = join_all(
            due.iter()
                .map(|at| self.mailbox.fetch(&self.known[*at].target)),
        )
        .await;
        let mut batches = Vec::new();
        for (at, fetched) in due.into_iter().zip(fetched) {
            let name = self.known[at].target.name.clone();
            match fetched {
                Ok(Fetched::Batch(batch)) => {
                    let known = &mut self.known[at];
                    known.fresh = true;
                    known.listening = Some(batch.listening.clone());
                    known.tag = None;
                    known.most_messages = batch.inbox_max_messages.max(1);
                    known.most_bytes = batch.inbox_max_bytes.max(1);
                    known.fetch_until = None;
                    known.fetch_wait = first;
                    turned.fetched += batch.messages.len();
                    batches.push((at, batch));
                }
                Ok(Fetched::Held(held)) => {
                    tracing::debug!(deployment = %name, holder = %held.holder,
                        "another copy of this postman serves its outbox");
                    let known = &mut self.known[at];
                    known.fetch_until = None;
                    known.fetch_wait = first;
                }
                Err(error) => {
                    self.metrics.fetch_failed(&name);
                    let marks = &mut self.known[at].marks;
                    marks.fetch_failed = true;
                    marks
                        .failure
                        .get_or_insert(("its outbox can't be fetched", error));
                }
            }
        }
        // Every one not heard from by a fetch is asked, unless its calls are put off after a
        // silence (one schedule, agy's third and fourth reviews of M5.4d) or it is left out for
        // its refusals (it would take nothing). One left out for its silence is asked when its
        // calls are due: its answer brings it back.
        let ask: Vec<usize> = (0..self.known.len())
            .filter(|at| {
                let known = &self.known[*at];
                !known.fresh && known.callable(now) && !known.refusing_out(now)
            })
            .collect();
        let asked = join_all(ask.iter().map(|at| {
            let known = &self.known[*at];
            self.mailbox.listening(&known.target, known.tag.as_deref())
        }))
        .await;
        for (at, answer) in ask.into_iter().zip(asked) {
            match answer {
                // Unchanged since what it never said: no answer (agy's second review of M5.4d).
                Ok(Listened::Unchanged) if self.known[at].listening.is_none() => {
                    let error = "304 Not Modified without a listening said before";
                    self.no_answer(at, error.to_owned());
                }
                Ok(Listened::Unchanged) => self.known[at].fresh = true,
                Ok(Listened::Changed(view, tag)) => {
                    let known = &mut self.known[at];
                    known.fresh = true;
                    known.listening = Some(view.listening);
                    known.most_messages = view.inbox_max_messages.max(1);
                    known.most_bytes = view.inbox_max_bytes.max(1);
                    known.tag = tag;
                }
                Err(error) => self.no_answer(at, error),
            }
        }
        batches
    }

    /// It didn't say what it listens to: its messages held back this round, and a silence that
    /// counts toward leaving it out, so one that never answers is left out in the end and the
    /// hold ends.
    fn no_answer(&mut self, at: usize, error: String) {
        let marks = &mut self.known[at].marks;
        marks.silent = true;
        marks
            .failure
            .get_or_insert(("what it listens to can't be read", error));
    }

    /// Delivers every deployment's messages at once, each in pieces that fit; notes what each
    /// took, and its refusal.
    async fn deliver_all(&mut self, plan: &mut Plan, now: Instant, turned: &mut Turned) {
        let sent = join_all(plan.deliveries.iter().map(|(dest, messages)| {
            let known = &self.known[*dest];
            send_pieces(
                &self.mailbox,
                &known.target,
                pieces(messages, known.most_messages, known.most_bytes),
            )
        }))
        .await;
        let dests: Vec<usize> = plan.deliveries.keys().copied().collect();
        for (dest, (took, refusal)) in dests.into_iter().zip(sent) {
            turned.delivered += took.len();
            let known = &mut self.known[dest];
            if !took.is_empty() {
                for id in &took {
                    known.seen.insert(id, now);
                }
                known.marks.took = true;
                self.metrics.delivered(&known.target.name, took.len());
            }
            if let Some(error) = refusal {
                known.marks.refusal.get_or_insert_with(|| error.clone());
                known
                    .marks
                    .failure
                    .get_or_insert(("it refused a delivery", error));
            }
            for id in took {
                plan.taken.entry(id).or_default().insert(dest);
            }
        }
    }

    /// The rounds of silence in a row that leave a deployment out; `None` never (-1), and 0
    /// counts as 1 (decision note 70).
    fn threshold(&self) -> Option<u64> {
        u64::try_from(self.settings.refusals_before_out)
            .ok()
            .map(|most| most.max(1))
    }

    /// What the round's calls did, applied at its end, `end`. Each failure has its own streak,
    /// ended only by what shows that part works again (agy's fourth review of M5.4d: an
    /// answer never ended a streak once heard from, so hiccups apart added up to a leave-out):
    /// a silence by saying what it listens to, which ends a leave-out for silence too; a
    /// refusal by a piece taken. One of each counts a round at most, and every wait starts now.
    /// Down while any streak runs or its outbox fails; the gauges follow.
    fn settle(&mut self, end: Instant) {
        let threshold = self.threshold();
        let settings = &self.settings;
        for known in &mut self.known {
            let marks = std::mem::take(&mut known.marks);
            let name = &known.target.name;
            if known.fresh {
                known.silent = 0;
                known.calls_until = None;
                known.calls_wait = settings.out_first;
            } else if marks.silent {
                known.silent += 1;
                known.calls_until = Some(end + known.calls_wait);
                if threshold == Some(known.silent) {
                    tracing::warn!(deployment = %name, silences = known.silent,
                        "it didn't say what it listens to, rounds in a row: left out of \
                         destinations until it answers (what is gathered meanwhile never \
                         reaches it), asked again with a backoff");
                }
                known.calls_wait = known.calls_wait.saturating_mul(2).min(settings.out_most);
            }
            if marks.fetch_failed {
                known.fetch_until = Some(end + known.fetch_wait);
                known.fetch_wait = known.fetch_wait.saturating_mul(2).min(settings.out_most);
            }
            if marks.took {
                known.refused = 0;
                known.out_until = None;
                known.out_wait = settings.out_first;
            }
            if let Some(error) = &marks.refusal {
                known.refused += 1;
                self.metrics.refused(name);
                if threshold.is_some_and(|most| known.refused >= most) {
                    known.out_until = Some(end + known.out_wait);
                    tracing::warn!(deployment = %name, %error,
                        refusals = known.refused, wait = ?known.out_wait,
                        "it refused deliveries in a row: left out of destinations meanwhile \
                         (what is gathered then never reaches it), tried again after the wait");
                    known.out_wait = known.out_wait.saturating_mul(2).min(settings.out_most);
                }
            }
            if known.down() {
                let since = *known.down_since.get_or_insert(end);
                if let Some((what, error)) = marks.failure {
                    let quiet = known
                        .said_down
                        .is_some_and(|said| end.saturating_duration_since(said) < UNHEARD_SAID);
                    if !quiet {
                        known.said_down = Some(end);
                        let down = end.saturating_duration_since(since);
                        if known.silent == 0 && known.refused == 0 {
                            // Only its outbox fails: what it takes still goes (agy's fifth
                            // review of M5.4d).
                            tracing::warn!(deployment = %name, %error, ?down,
                                "{what}: what it sends waits in its outbox until it can be \
                                 fetched; what it takes is still delivered");
                        } else if threshold.is_none() {
                            tracing::warn!(deployment = %name, %error, ?down,
                                "{what}: it is never left out ([postman] refusals_before_out = \
                                 -1), so every message it takes is held in its sender's outbox \
                                 until it answers; outboxes fill meanwhile, and past [messages] \
                                 outbox_max sends are refused");
                        } else {
                            tracing::warn!(deployment = %name, %error, ?down,
                                "{what}: its messages come again, and it is left out after \
                                 [postman] refusals_before_out in a row");
                        }
                    }
                }
            } else if let Some(since) = known.down_since.take() {
                tracing::info!(deployment = %name,
                    down = ?end.saturating_duration_since(since), "it works again");
                known.said_down = None;
            }
            self.metrics.left_out(name, known.out(end, threshold));
            let down = known
                .down_since
                .map_or(Duration::ZERO, |since| end.saturating_duration_since(since));
            self.metrics.down_for(name, down);
        }
    }

    /// Acks, every source's at once: what every destination took, the unheard among them, none
    /// held back.
    async fn ack_all(&self, batches: &[(usize, OutboxBatch)], plan: &Plan, turned: &mut Turned) {
        let mut acks = Vec::new();
        for (source, batch) in batches {
            let mut ids = Vec::new();
            let mut unheard = Vec::new();
            let mut unheard_names = Vec::new();
            for message in &batch.messages {
                if plan.held_back.contains(&message.id) {
                    continue;
                }
                let Some(dests) = plan.destinations.get(&message.id) else {
                    continue;
                };
                let taken = plan.taken.get(&message.id);
                if dests.iter().all(|d| taken.is_some_and(|t| t.contains(d))) {
                    ids.push(message.id.clone());
                    if plan.unheard.contains(&message.id) {
                        unheard.push(message.id.clone());
                        unheard_names.push(message.name.as_str());
                    }
                }
            }
            if !ids.is_empty() {
                acks.push((*source, ids, unheard, unheard_names));
            }
        }
        let answers = join_all(acks.iter().map(|(source, ids, unheard, _)| {
            self.mailbox.ack(&self.known[*source].target, ids, unheard)
        }))
        .await;
        for ((source, ids, _, unheard_names), answer) in acks.iter().zip(answers) {
            match answer {
                // Counted once acked: one not acked comes again (agy's fifth review of M5.4d).
                Ok(()) => {
                    turned.acked += ids.len();
                    for name in unheard_names {
                        self.metrics.unheard(name);
                    }
                }
                Err(error) => tracing::warn!(deployment = %self.known[*source].target.name,
                    %error,
                    "its acks didn't go: those messages come again and their copies are dropped"),
            }
        }
    }

    /// Where `message` from `source` goes: every deployment whose DAGs take it, the sender's
    /// own included (decision note 68), but those left out (decision note 70); none, it is
    /// acked at once, counted and logged (unheard). While a deployment not left out hasn't said
    /// what it listens to, the message is delivered where known and held back from the ack.
    fn plan_message(
        &mut self,
        source: usize,
        sender: &str,
        message: &schedr_api::views::SentMessageView,
        now: Instant,
        plan: &mut Plan,
    ) {
        // Every deployment it serves is of its own federation (decision note 75).
        let origin = Origin {
            local: false,
            federation: Some(&self.settings.federation),
            sender: Some(sender),
            own: true,
        };
        let takers: Vec<usize> = self
            .known
            .iter()
            .enumerate()
            .filter(|(_, k)| {
                k.listening
                    .as_deref()
                    .is_some_and(|l| takes(l, &message.name, &origin))
            })
            .map(|(at, _)| at)
            .collect();
        // Unheard only when every deployment not left out said this round what it listens to;
        // held back while one not left out didn't (Grok's second review of M5.4d).
        let threshold = self.threshold();
        // One left out is judged from what it said last; only one never heard from is unknown
        // (Grok's fourth review of M5.4d: a leave-out hid every unheard message).
        let unknown = self
            .known
            .iter()
            .any(|k| !k.fresh && (!k.out(now, threshold) || k.listening.is_none()));
        if self
            .known
            .iter()
            .any(|k| !k.fresh && !k.out(now, threshold))
        {
            plan.held_back.insert(message.id.clone());
        }
        let delivered = DeliveredMessage {
            id: message.id.clone(),
            name: message.name.clone(),
            key: message.key.clone(),
            data: message.data.clone(),
            at: message.at,
            federation: Some(self.settings.federation.clone()),
            sender: Some(sender.to_owned()),
            own: true,
        };
        let mut dests = BTreeSet::new();
        for at in &takers {
            let known = &mut self.known[*at];
            if known.out(now, threshold) {
                continue;
            }
            dests.insert(*at);
            // Not heard from this round: the message is held back for it anyway, and a call to
            // it would wait for its timeout every round (agy's third review of M5.4d).
            if !known.fresh {
                continue;
            }
            if known.seen.contains(&message.id, now) {
                plan.taken
                    .entry(message.id.clone())
                    .or_default()
                    .insert(*at);
            } else {
                plan.deliveries
                    .entry(*at)
                    .or_default()
                    .push(delivered.clone());
            }
        }
        if takers.is_empty() && !unknown {
            plan.unheard.insert(message.id.clone());
            let said = self.unheard_said.get(&message.name);
            if said.is_none_or(|at| now.saturating_duration_since(*at) >= UNHEARD_SAID) {
                self.unheard_said.insert(message.name.clone(), now);
                tracing::warn!(name = %message.name, from = %self.known[source].target.name,
                    "a message nobody listens to: acked and gone (no deployment's DAGs take \
                     its name; a typo?)");
            }
        }
        plan.destinations.insert(message.id.clone(), dests);
    }

    /// The deployments left out now, by name.
    #[must_use]
    pub fn left_out(&self, now: Instant) -> Vec<&str> {
        let threshold = self.threshold();
        self.known
            .iter()
            .filter(|k| k.out(now, threshold))
            .map(|k| k.target.name.as_str())
            .collect()
    }
}

/// Delivers `pieces` to `target` in turn; the IDs taken, and the refusal that stopped the rest.
async fn send_pieces<M: Mailbox>(
    mailbox: &M,
    target: &Target,
    pieces: Vec<&[DeliveredMessage]>,
) -> (Vec<String>, Option<String>) {
    let mut took = Vec::new();
    for piece in pieces {
        let delivery = Delivery {
            messages: piece.to_vec(),
        };
        if let Err(error) = mailbox.deliver(target, &delivery).await {
            return (took, Some(error));
        }
        took.extend(piece.iter().map(|m| m.id.clone()));
    }
    (took, None)
}

/// What a round did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Turned {
    /// Messages fetched.
    pub fetched: usize,
    /// Messages delivered (counted per destination).
    pub delivered: usize,
    /// Messages acked.
    pub acked: usize,
}

/// A round's work: each message's destinations, what each deployment gets, what was taken.
#[derive(Debug, Default)]
struct Plan {
    destinations: HashMap<String, BTreeSet<usize>>,
    deliveries: BTreeMap<usize, Vec<DeliveredMessage>>,
    taken: HashMap<String, BTreeSet<usize>>,
    unheard: BTreeSet<String>,
    /// Not acked this round: some deployment not left out hasn't said what it listens to.
    held_back: BTreeSet<String>,
}

/// Whether a deployment listening to `listening` takes a message named `name` from `origin`:
/// the inbox's own rule (decision note 54), a name or prefix listened to and its `messages=`.
#[must_use]
pub fn takes(listening: &[ListenerView], name: &str, origin: &Origin<'_>) -> bool {
    listening.iter().any(|listener| {
        let named = if listener.listened.ends_with('.') {
            name.starts_with(&listener.listened)
        } else {
            name == listener.listened
        };
        named && listener.messages.takes(origin)
    })
}

/// `messages` in pieces of at most `most_messages` and about `most_bytes` (each piece's JSON
/// measured; one larger alone goes alone, and the inbox says whether it takes it).
fn pieces(
    messages: &[DeliveredMessage],
    most_messages: usize,
    most_bytes: usize,
) -> Vec<&[DeliveredMessage]> {
    // The envelope around the messages, `{"messages":[...]}`, and a comma each.
    const AROUND: usize = 16;
    let mut out = Vec::new();
    let mut start = 0;
    let mut bytes = AROUND;
    for (at, message) in messages.iter().enumerate() {
        let size = serde_json::to_vec(message).map_or(0, |b| b.len()) + 1;
        let full = at - start >= most_messages || (at > start && bytes + size > most_bytes);
        if full {
            out.push(&messages[start..at]);
            start = at;
            bytes = AROUND;
        }
        bytes += size;
    }
    if start < messages.len() {
        out.push(&messages[start..]);
    }
    out
}

#[cfg(test)]
mod tests;
