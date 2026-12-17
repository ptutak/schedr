//! A round's work on the buses (decision notes 58, 86 to 88): what the deployments listen to
//! is read on each bus; every message fetched is published on each, once; what is read waits
//! until every deployment listening took it, then the bus is told it is done.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use futures_util::future::join_all;

use schedr_api::messages::DeliveredMessage;
use schedr_api::views::SentMessageView;

use super::{Item, Mailbox, Plan, Postman, UNHEARD_SAID};
use crate::bus::{self, Bus, BusMessage, Envelope, Opened, Received};
use crate::seen::Seen;

/// A bus and what the postman keeps of it between rounds.
#[derive(Debug)]
pub(super) struct OnBus<B> {
    pub(super) name: String,
    pub(super) bus: B,
    /// What it accepted lately, so a message held in its outbox isn't published again.
    published: Seen,
    /// What it last read for: the names and prefixes listened to.
    listened: Option<BTreeSet<String>>,
    /// Read and not yet taken by every deployment listening, oldest first.
    waiting: Vec<(u64, DeliveredMessage)>,
    /// When a failure was last said.
    said: Option<Instant>,
    /// After a failure, not called before then, the wait doubling (agy's review of M5.4e: a
    /// broker that doesn't answer held each round for its timeout once per message).
    until: Option<Instant>,
    pub(super) wait: Duration,
    /// When a publish nobody reads was last said.
    unrouted_said: Option<Instant>,
    /// Done with, the bus not told yet (it waits out a failure): told when it may be called.
    finished: Vec<u64>,
}

impl<B> OnBus<B> {
    /// `bus`, named `name`, remembering what it accepted as `seen` says.
    pub(super) fn new(name: String, bus: B, seen: (usize, Duration)) -> Self {
        Self {
            name,
            bus,
            published: Seen::new(seen.0, seen.1),
            listened: None,
            waiting: Vec::new(),
            said: None,
            until: None,
            wait: Duration::ZERO,
            unrouted_said: None,
            finished: Vec::new(),
        }
    }

    /// Its calls not put off after a failure.
    pub(super) fn callable(&self, now: Instant) -> bool {
        self.until.is_none_or(|until| now >= until)
    }
}

impl<M: Mailbox, B: Bus> Postman<M, B> {
    /// A call on bus `at` failed: counted, and said at most once a minute.
    pub(super) fn bus_failed(&mut self, at: usize, what: &str, error: &str) {
        // From when the call ended, not the round's start: one that timed out took longer than
        // a first wait (agy's second review of M5.4e).
        let now = self.clock.0 + self.clock.1.elapsed();
        let (first, most) = (self.settings.out_first, self.settings.out_most);
        let state = &mut self.buses[at];
        self.metrics.bus_failed(&state.name);
        state.wait = if state.wait.is_zero() {
            first
        } else {
            state.wait.saturating_mul(2).min(most)
        };
        state.until = Some(now + state.wait);
        if state
            .said
            .is_none_or(|said| now.saturating_duration_since(said) >= UNHEARD_SAID)
        {
            state.said = Some(now);
            tracing::warn!(bus = %state.name, %error,
                "{what} failed: what it should carry waits (an outbox's message isn't acked, \
                 what was read isn't committed); the bus is called again after a wait");
        }
    }

    /// What was published on bus `at`'s `topic` was taken by no reader: accepted, gone, counted
    /// and said at most once a minute (decision note 92).
    pub(super) fn unrouted(&mut self, at: usize, topic: &str, now: Instant) {
        let state = &mut self.buses[at];
        self.metrics.unrouted(&state.name);
        if state
            .unrouted_said
            .is_none_or(|said| now.saturating_duration_since(said) >= UNHEARD_SAID)
        {
            state.unrouted_said = Some(now);
            tracing::warn!(bus = %state.name, %topic,
                "a message published nobody reads (no queue bound to it): accepted and gone; \
                 a reader gets what is published from when it joins");
        }
    }

    /// A call on bus `at` worked: its wait starts over.
    pub(super) fn bus_works(&mut self, at: usize) {
        let state = &mut self.buses[at];
        state.until = None;
        state.wait = Duration::ZERO;
    }

    /// What the buses received meanwhile, taken from memory alone (no outbox fetched, no broker
    /// called: it never waits, Codex's review of M5.4m): whether anything came, to be delivered
    /// or done with, for an idle postman to start a round at once (plan step M5.4m).
    pub fn peek(&mut self) -> bool {
        let mut came = false;
        for at in 0..self.buses.len() {
            // Looked at in a failed bus's wait too, and full: the look calls no broker, and the
            // driver's own events must be served regularly (a Kafka consumer that isn't polled
            // never takes its partitions back once its broker returns, B337; full, its read
            // pauses the partitions and still serves them).
            let most = self.room(at);
            let received = self.buses[at].bus.received(most);
            came |= !received.is_empty();
            self.took(at, received);
        }
        came
    }

    /// How much bus `at` may read now: room left among what waits, a read's most at most.
    fn room(&self, at: usize) -> usize {
        self.carry
            .waiting_most
            .saturating_sub(self.buses[at].waiting.len())
            .min(self.carry.read_most)
    }

    /// What bus `at` gave: kept to be delivered, or to be done with at once.
    fn took(&mut self, at: usize, received: Vec<Received>) {
        // Only something read shows the broker answers (an empty read may come from
        // librdkafka alone).
        if !received.is_empty() {
            self.bus_works(at);
        }
        self.metrics.read(&self.buses[at].name, received.len());
        for one in received {
            if let Some(handle) = self.take_read(at, one) {
                self.buses[at].finished.push(handle);
            }
        }
    }

    /// Each bus reads what the deployments listen to now, then gives what was published since,
    /// as much as room is left among what waits.
    pub(super) async fn read_buses(&mut self, now: Instant) {
        if self.buses.is_empty() {
            return;
        }
        let listened: BTreeSet<String> = self
            .known
            .iter()
            .filter_map(|k| k.listening.as_ref())
            .flatten()
            .map(|l| l.listened.clone())
            .collect();
        let relisten: Vec<usize> = (0..self.buses.len())
            .filter(|at| {
                let bus = &self.buses[*at];
                bus.callable(now) && bus.listened.as_ref() != Some(&listened)
            })
            .collect();
        let answers = join_all(relisten.iter().map(|at| {
            let bus = &self.buses[*at].bus;
            let parcels = bus::parcel_topic(bus.prefix(), &self.settings.federation);
            let listened = &listened;
            async move { bus.listen(listened, Some(&parcels)).await }
        }))
        .await;
        for (at, answer) in relisten.into_iter().zip(answers) {
            match answer {
                // Kafka subscribes without the broker: nothing said of the bus working.
                Ok(()) => {
                    tracing::info!(bus = %self.buses[at].name, ?listened,
                        "the bus reads what the deployments listen to");
                    self.buses[at].listened = Some(listened.clone());
                }
                Err(e) => self.bus_failed(at, "listening", &e),
            }
        }
        let calling: Vec<usize> = (0..self.buses.len())
            .filter(|at| self.buses[*at].callable(now))
            .collect();
        let read = join_all(
            calling
                .iter()
                .map(|at| self.buses[*at].bus.read(self.room(*at))),
        )
        .await;
        for (at, read) in calling.into_iter().zip(read) {
            match read {
                Ok(received) => self.took(at, received),
                Err(e) => self.bus_failed(at, "reading", &e),
            }
        }
    }

    /// One message read on bus `at`: kept to be delivered, or the handle to be done with at
    /// once (its own, on a reserved topic, or not a message).
    fn take_read(&mut self, at: usize, received: Received) -> Option<u64> {
        let Received {
            handle,
            topic,
            envelope,
        } = received;
        if topic == bus::parcel_topic(self.buses[at].bus.prefix(), &self.settings.federation) {
            // Done with at once: its sender repeats until it hears back (decision 549).
            self.take_parcel(at, &topic, &envelope);
            return Some(handle);
        }
        let name = &self.buses[at].name;
        let prefix_reserved = bus::reserved(self.buses[at].bus.prefix(), &topic);
        if prefix_reserved {
            self.metrics
                .dropped(name, crate::metrics::Dropped::Misplaced);
            tracing::debug!(bus = %name, %topic, "read on a reserved topic: dropped");
            return Some(handle);
        }
        // Its own: verified under its key and naming its id (decision note 91).
        let own_key = self
            .carry
            .keys
            .as_ref()
            .and_then(|k| bus::key_id(&k.public()));
        let reader = bus::Reader {
            federation: &self.settings.federation,
            id: &self.carry.id,
            key: own_key.as_deref(),
            peers: &self.carry.peers,
        };
        match bus::open(&envelope, &topic, &reader) {
            Opened::Own => Some(handle),
            Opened::Bad(why) => {
                self.metrics
                    .dropped(name, crate::metrics::Dropped::Unreadable);
                tracing::debug!(bus = %name, %topic, %why, "read something that isn't a message: dropped");
                Some(handle)
            }
            Opened::Message(message, unverified) => {
                // Published where its name goes, as every postman publishes it: one put on
                // another topic would pass that topic's ACLs (agy's review of M5.4e).
                if self.buses[at].bus.topic(&message.name) != topic {
                    self.metrics
                        .dropped(name, crate::metrics::Dropped::Misplaced);
                    tracing::debug!(bus = %name, %topic, name = %message.name,
                        "read on a topic that isn't its name's: dropped");
                    return Some(handle);
                }
                if let Some(why) = unverified {
                    self.metrics.unverified(name, why.label());
                    self.reporting.unverified(self.clock.0, name, why.label());
                    tracing::debug!(bus = %name, %topic, id = %message.id,
                        claimed_federation = ?envelope.federation, claimed_sender = ?envelope.sender,
                        why = why.label(), "delivered unverified");
                }
                self.buses[at].waiting.push((handle, message));
                None
            }
        }
    }

    /// `message`, fetched from `sender`'s outbox, to be published on every bus that hasn't
    /// accepted it lately; held from the ack until each has.
    pub(super) fn plan_publish(
        &mut self,
        sender: &str,
        message: &SentMessageView,
        now: Instant,
        plan: &mut Plan,
    ) {
        let payload = BusMessage {
            id: message.id.clone(),
            name: message.name.clone(),
            key: message.key.clone(),
            data: message.data.clone(),
            at: message.at,
            annotations: message.annotations.clone(),
        };
        for at in 0..self.buses.len() {
            if self.buses[at].published.contains(&message.id, now) {
                continue;
            }
            plan.unpublished.insert(message.id.clone());
            // A bus that failed lately waits out its wait: its messages stay in their outbox.
            if !self.buses[at].callable(now) {
                continue;
            }
            let topic = self.buses[at].bus.topic(&message.name);
            let envelope = match &self.carry.keys {
                Some(keys) => bus::seal(
                    keys,
                    (&self.settings.federation, sender, &self.carry.id),
                    &payload,
                    &topic,
                ),
                // Unsigned: delivered unverified on the other side (decision note 87).
                None => serde_json::to_vec(&payload).map(|payload| Envelope {
                    payload,
                    federation: Some(self.settings.federation.clone()),
                    sender: Some(sender.to_owned()),
                    postman: Some(self.carry.id.clone()),
                    ..Envelope::default()
                }),
            };
            match envelope {
                Ok(envelope) => plan.publish.push((
                    at,
                    message.id.clone(),
                    topic,
                    message.key.clone(),
                    envelope,
                )),
                Err(e) => tracing::warn!(id = %message.id, error = %e,
                    "a message can't be written for a bus: left in its outbox"),
            }
        }
    }

    /// What waits on each bus, planned as an outbox's message is.
    pub(super) fn plan_read(&mut self, now: Instant, plan: &mut Plan) {
        let mut waiting: Vec<(Item, DeliveredMessage)> = self
            .buses
            .iter()
            .enumerate()
            .flat_map(|(at, b)| {
                b.waiting
                    .iter()
                    .map(move |(handle, m)| (Item::Bus(at, *handle), m.clone()))
            })
            .collect();
        // Verified first: one envelope ID goes to a deployment once a round, so a copy anyone
        // could have sent under it doesn't stand in for the one signed (agy's review of M5.4e).
        waiting.sort_by_key(|(_, m)| m.sender.is_none());
        for (item, message) in &waiting {
            self.plan_delivery(item.clone(), message, now, plan);
        }
    }

    /// Publishes what the plan says, every bus at once; what a bus accepted is remembered, and
    /// a fetched message every bus accepted is acked with the rest.
    pub(super) async fn publish_all(
        &mut self,
        plan: &mut Plan,
        batches: &[(usize, schedr_api::messages::OutboxBatch)],
        now: Instant,
    ) {
        if self.buses.is_empty() {
            return;
        }
        let publish = std::mem::take(&mut plan.publish);
        // Every bus at once; on one bus its messages together (each sent before any is waited
        // for, not a broker round trip each), so a bus that doesn't answer costs a round its
        // timeout once (agy's review of M5.4e). What it accepted counts, whatever it refused.
        let answers = join_all((0..self.buses.len()).map(|at| {
            let bus = &self.buses[at].bus;
            let mine: Vec<_> = publish.iter().filter(|p| p.0 == at).collect();
            async move {
                let items: Vec<bus::Publish<'_>> = mine
                    .iter()
                    .map(|(_, _, topic, key, envelope)| bus::Publish {
                        topic,
                        key,
                        envelope,
                    })
                    .collect();
                let mut accepted = Vec::new();
                let mut failed = None;
                if items.is_empty() {
                    return (accepted, failed);
                }
                for ((_, id, topic, _, _), answer) in
                    mine.iter().zip(bus.publish_many(&items).await)
                {
                    match answer {
                        Ok(published) => accepted.push((id.clone(), topic.clone(), published)),
                        Err(e) => {
                            failed.get_or_insert(e);
                        }
                    }
                }
                (accepted, failed)
            }
        }))
        .await;
        for (at, (accepted, failed)) in answers.into_iter().enumerate() {
            for (id, topic, published) in &accepted {
                self.buses[at].published.insert(id, now);
                self.metrics.published(&self.buses[at].name);
                if *published == bus::Published::Unrouted {
                    self.unrouted(at, topic, now);
                }
            }
            match failed {
                Some(e) => self.bus_failed(at, "publishing", &e),
                None if !accepted.is_empty() => self.bus_works(at),
                None => {}
            }
        }
        // Acked once every bus has it, this round or lately.
        let mut unpublished = BTreeSet::new();
        for (_, batch) in batches {
            for message in &batch.messages {
                if self
                    .buses
                    .iter_mut()
                    .any(|b| !b.published.contains(&message.id, now))
                {
                    unpublished.insert(message.id.clone());
                }
            }
        }
        plan.unpublished = unpublished;
    }

    /// Done with what was read and every deployment listening took (or none listens to), the
    /// bus told with what it was told nothing of yet, every round it may be called (a Kafka
    /// commit refused before is made again, agy's second review of M5.4e); the rest waits.
    /// How many messages the buses were done with: progress, for the next round to follow at
    /// once (Codex's review of M5.4m).
    pub(super) async fn finish_read(&mut self, plan: &Plan) -> usize {
        if self.buses.is_empty() {
            return 0;
        }
        for (at, state) in self.buses.iter_mut().enumerate() {
            let mut finished = Vec::new();
            state.waiting.retain(|(handle, message)| {
                let item = Item::Bus(at, *handle);
                let done = !plan.held_back.contains(&item)
                    && plan.destinations.get(&item).is_some_and(|dests| {
                        let taken = plan.taken.get(&message.id);
                        dests.iter().all(|d| taken.is_some_and(|t| t.contains(d)))
                    });
                if done {
                    finished.push(*handle);
                }
                !done
            });
            state.finished.extend(finished);
        }
        let now = self.clock.0 + self.clock.1.elapsed();
        let calling: Vec<usize> = (0..self.buses.len())
            .filter(|at| self.buses[*at].callable(now))
            .collect();
        let told: Vec<Vec<u64>> = calling
            .iter()
            .map(|at| std::mem::take(&mut self.buses[*at].finished))
            .collect();
        let answers = join_all(
            calling
                .iter()
                .zip(&told)
                .map(|(at, handles)| self.buses[*at].bus.done(handles)),
        )
        .await;
        let mut completed = 0;
        for ((at, handles), answer) in calling.into_iter().zip(&told).zip(answers) {
            match answer {
                Ok(()) if !handles.is_empty() => {
                    completed += handles.len();
                    self.bus_works(at);
                }
                Ok(()) => {}
                Err(e) => self.bus_failed(at, "committing", &e),
            }
        }
        for state in &self.buses {
            self.metrics.bus_waiting(&state.name, state.waiting.len());
        }
        completed
    }
}
