//! The Kafka bus, through librdkafka (decision notes 58, 59, 86 to 89): a topic per name's
//! first segment; read in the postman's own consumer group, offsets committed by hand, each
//! partition's only up to the first message some listening deployment hasn't taken yet.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::Duration;

use futures_util::future::join_all;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer as _, ConsumerContext, Rebalance};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, Headers as _, Message as _, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rdkafka::{ClientConfig, ClientContext};

use crate::bus::{self, Bus, Envelope, Received};

/// The properties schedr sets itself; one given in `[postman.buses.kafka]` is refused.
pub const OWN_PROPERTIES: [&str; 5] = [
    "group.id",
    "enable.auto.commit",
    "enable.auto.offset.store",
    "acks",
    "enable.partition.eof",
];

/// A Kafka bus.
pub struct KafkaBus {
    prefix: String,
    producer: FutureProducer,
    /// Taken only when the bus is dropped, to be closed on a thread of its own.
    consumer: Option<std::sync::Arc<BaseConsumer<Tracking>>>,
    timeout: Duration,
    offsets: Mutex<Offsets>,
    /// Partitions whose start this group has committed, or that it had (decision note 92).
    joined: Mutex<BTreeSet<(String, i32)>>,
    /// The last call to the broker made on a thread of its own (a commit, a join), still
    /// running after the bus's timeout gave up on it: librdkafka's synchronous commit waits
    /// for its answer whatever the caller does, so none is started beside it (Grok's second
    /// review of M5.4e).
    busy: Mutex<Option<tokio::task::AbortHandle>>,
    /// The operator set `auto.offset.reset = earliest`: a new group starts at the log's start.
    earliest: bool,
}

/// How long a publish waits for room in a full producer queue before trying again.
const QUEUE_FULL_WAIT: Duration = Duration::from_millis(10);

/// An envelope's headers as Kafka record headers.
fn headers(envelope: &Envelope) -> OwnedHeaders {
    let mut headers = OwnedHeaders::new();
    for (name, value) in envelope.headers() {
        headers = headers.insert(Header {
            key: name,
            value: Some(value),
        });
    }
    headers
}

/// What librdkafka tells the consumer while it is polled: partitions taken away. Kept apart
/// from the offsets the bus keeps, applied after each poll.
#[derive(Default)]
pub struct Tracking {
    events: Mutex<Vec<Event>>,
}

/// One thing librdkafka said.
enum Event {
    /// These partitions are no longer this consumer's.
    Revoked(Vec<(String, i32)>),
}

impl ClientContext for Tracking {}

impl ConsumerContext for Tracking {
    fn pre_rebalance(&self, _: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if let Rebalance::Revoke(list) = rebalance {
            let gone = list
                .elements()
                .iter()
                .map(|e| (e.topic().to_owned(), e.partition()))
                .collect();
            if let Ok(mut events) = self.events.lock() {
                events.push(Event::Revoked(gone));
            }
        }
    }
}

impl std::fmt::Debug for KafkaBus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaBus")
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

/// What was read and not yet committed, per partition.
#[derive(Debug, Default)]
struct Offsets {
    next: u64,
    handles: HashMap<u64, (String, i32, i64)>,
    partitions: BTreeMap<(String, i32), Partition>,
}

/// One partition's reading: the offsets handed out and not done (each with how many handles),
/// the next to read, and what the broker confirmed as committed: nothing yet at first, so where
/// it was read from is committed too (a group new to it has nothing there; agy's fourth review
/// of M5.4e).
#[derive(Debug, Default)]
struct Partition {
    open: BTreeMap<i64, usize>,
    next: i64,
    committed: Option<i64>,
}

impl Partition {
    /// What may be committed: the first offset still open, else the next to read.
    fn commit_at(&self) -> i64 {
        self.open.keys().next().copied().unwrap_or(self.next)
    }
}

impl KafkaBus {
    /// A bus over `properties` (librdkafka's, secrets read), `prefix` before every topic, read
    /// in consumer group `group`; a publish waits `timeout` at most.
    ///
    /// # Errors
    ///
    /// librdkafka's refusal of a property, or one of [`OWN_PROPERTIES`] given.
    pub fn new(
        properties: &BTreeMap<String, String>,
        prefix: &str,
        group: &str,
        timeout: Duration,
    ) -> Result<Self, String> {
        if let Some(own) = OWN_PROPERTIES.iter().find(|p| properties.contains_key(**p)) {
            return Err(format!(
                "`{own}` is schedr's to set (decision note 88: offsets committed once every \
                 deployment took a message, acks from every replica): leave it out"
            ));
        }
        let mut config = ClientConfig::new();
        // What schedr only defaults: a publish waits `timeout`, a new group reads from now on
        // (not the topic's whole history, which would start runs again), a topic made after
        // subscribing is found within seconds.
        config.set("message.timeout.ms", timeout.as_millis().to_string());
        config.set("auto.offset.reset", "latest");
        config.set("topic.metadata.refresh.interval.ms", "10000");
        for (key, value) in properties {
            config.set(key, value);
        }
        let mut producing = config.clone();
        producing.set("acks", "all");
        let producer: FutureProducer = producing
            .create()
            .map_err(|e| format!("its producer can't be made: {e}"))?;
        config.set("group.id", group);
        config.set("enable.auto.commit", "false");
        config.set("enable.auto.offset.store", "false");
        let consumer: BaseConsumer<Tracking> = config
            .create_with_context(Tracking::default())
            .map_err(|e| format!("its consumer can't be made: {e}"))?;
        Ok(Self {
            prefix: prefix.to_owned(),
            producer,
            consumer: Some(std::sync::Arc::new(consumer)),
            timeout,
            offsets: Mutex::new(Offsets::default()),
            joined: Mutex::new(BTreeSet::new()),
            busy: Mutex::new(None),
            earliest: properties.get("auto.offset.reset").is_some_and(|reset| {
                matches!(reset.as_str(), "earliest" | "smallest" | "beginning")
            }),
        })
    }

    /// The consumer: there until the bus is dropped.
    fn consumer(&self) -> &std::sync::Arc<BaseConsumer<Tracking>> {
        self.consumer
            .as_ref()
            .expect("the consumer is taken only when the bus is dropped")
    }

    /// The partitions assigned, if any.
    fn assigned(&self) -> Option<TopicPartitionList> {
        self.consumer().assignment().ok().filter(|a| a.count() > 0)
    }

    /// Applies what librdkafka said since: commits confirmed, partitions taken away (their
    /// messages read again by their next owner; a handle of one is done with as nothing).
    fn apply_events(&self, offsets: &mut Offsets) {
        let events = self
            .consumer()
            .context()
            .events
            .lock()
            .map(|mut e| std::mem::take(&mut *e))
            .unwrap_or_default();
        for event in events {
            match event {
                Event::Revoked(gone) => {
                    if let Ok(mut joined) = self.joined.lock() {
                        for key in &gone {
                            joined.remove(key);
                        }
                    }
                    for key in gone {
                        offsets.partitions.remove(&key);
                        offsets.handles.retain(|_, (topic, partition, _)| {
                            (topic.as_str(), *partition) != (key.0.as_str(), key.1)
                        });
                    }
                }
            }
        }
    }

    /// What every partition is done with past what the broker confirmed.
    fn to_commit(offsets: &Offsets) -> Result<Option<TopicPartitionList>, String> {
        let mut list = TopicPartitionList::new();
        for ((topic, partition), state) in &offsets.partitions {
            let at = state.commit_at();
            if state.committed.is_none_or(|c| at > c) {
                list.add_partition_offset(topic, *partition, Offset::Offset(at))
                    .map_err(|e| e.to_string())?;
            }
        }
        Ok((list.count() > 0).then_some(list))
    }

    /// Commits what every partition is done with past what the broker confirmed, waiting for
    /// its answer on a thread of its own (the bus's timeout at most): only a commit the broker
    /// confirmed counts, so one refused or lost is made again next time (agy's review of M5.4e:
    /// librdkafka reports an async commit's outcome to no one here).
    async fn commit(&self) -> Result<(), String> {
        let list = {
            let offsets = self
                .offsets
                .lock()
                .map_err(|_| "its offsets are poisoned".to_owned())?;
            match Self::to_commit(&offsets)? {
                Some(list) => list,
                None => return Ok(()),
            }
        };
        let consumer = std::sync::Arc::clone(self.consumer());
        let sent = list.clone();
        let answer = self
            .on_broker("committing its offsets", move || {
                consumer.commit(&sent, CommitMode::Sync)
            })
            .await?;
        match answer {
            Err(e) if rebalanced(&e) => Ok(()),
            Ok(()) => {
                let mut offsets = self
                    .offsets
                    .lock()
                    .map_err(|_| "its offsets are poisoned".to_owned())?;
                for e in list.elements() {
                    if let (Offset::Offset(at), Some(state)) = (
                        e.offset(),
                        offsets
                            .partitions
                            .get_mut(&(e.topic().to_owned(), e.partition())),
                    ) {
                        state.committed = Some(state.committed.map_or(at, |c| c.max(at)));
                    }
                }
                Ok(())
            }
            Err(e) => Err(format!("committing its offsets failed: {e}")),
        }
    }

    /// Nothing else is called on the broker while a call given up on still runs (Grok's and
    /// agy's reviews of M5.4e): no read beside a join that may still move the consumer, no
    /// commit beside another.
    fn free(
        busy: Option<&tokio::task::AbortHandle>,
        what: &str,
        timeout: Duration,
    ) -> Result<(), String> {
        if busy.is_some_and(|b| !b.is_finished()) {
            return Err(format!(
                "{what} waits: its last call to the broker, over {timeout:?} ago, still waits \
                 for an answer"
            ));
        }
        Ok(())
    }

    /// Runs `call` (librdkafka's, which blocks) on a thread of its own, the bus's timeout at
    /// most. One still running from before (its caller gave up on it) is waited out first: a
    /// failure until it ends, rather than a second call beside it.
    async fn on_broker<T: Send + 'static>(
        &self,
        what: &str,
        call: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, String> {
        let mut handle = {
            let mut busy = self.busy.lock().map_err(|_| "poisoned".to_owned())?;
            Self::free(busy.as_ref(), what, self.timeout)?;
            let handle = tokio::task::spawn_blocking(call);
            *busy = Some(handle.abort_handle());
            handle
        };
        match tokio::time::timeout(self.timeout, &mut handle).await {
            Ok(Ok(answer)) => Ok(answer),
            Ok(Err(e)) => Err(format!("{what} failed: {e}")),
            Err(_) => Err(format!("{what} took over {:?}", self.timeout)),
        }
    }

    /// What was published since, `most` at most, without waiting.
    fn read_now(&self, most: usize) -> Result<Vec<Received>, String> {
        // Full: the partitions paused, the consumer still polled so it stays in its group.
        if let Some(assigned) = self.assigned() {
            let paused = if most == 0 {
                self.consumer().pause(&assigned)
            } else {
                self.consumer().resume(&assigned)
            };
            paused.map_err(|e| format!("pausing or resuming its partitions failed: {e}"))?;
        }
        let mut read = Vec::new();
        let mut offsets = self
            .offsets
            .lock()
            .map_err(|_| "its offsets are poisoned".to_owned())?;
        loop {
            if most > 0 && read.len() >= most {
                break;
            }
            let polled = self.consumer().poll(Duration::ZERO);
            // A partition taken away during this poll is forgotten before what it returned is
            // recorded, never after (agy's second review of M5.4e).
            self.apply_events(&mut offsets);
            let Some(polled) = polled else {
                break;
            };
            let message = match polled {
                Ok(message) => message,
                // A topic listened to that nobody published on yet.
                Err(KafkaError::MessageConsumption(
                    RDKafkaErrorCode::UnknownTopicOrPartition | RDKafkaErrorCode::UnknownTopic,
                )) => continue,
                // What was read already is handed over, its handles kept (agy's review of
                // M5.4e): the error comes again on the next read.
                Err(e) if !read.is_empty() => {
                    tracing::debug!(error = %e, "reading stopped at an error");
                    break;
                }
                Err(e) => {
                    self.apply_events(&mut offsets);
                    return Err(format!("reading failed: {e}"));
                }
            };
            // While paused librdkafka hands out nothing of those partitions; one it still does
            // is taken past `most` rather than skipped (its position has moved on).
            let topic = message.topic().to_owned();
            let partition = message.partition();
            let offset = message.offset();
            let mut envelope = Envelope {
                payload: message.payload().unwrap_or_default().to_vec(),
                ..Envelope::default()
            };
            if let Some(headers) = message.headers() {
                for header in headers.iter() {
                    if let Some(value) = header.value.and_then(|v| std::str::from_utf8(v).ok()) {
                        envelope.set_header(header.key, value.to_owned());
                    }
                }
            }
            let handle = offsets.next;
            offsets.next += 1;
            offsets
                .handles
                .insert(handle, (topic.clone(), partition, offset));
            let state = offsets
                .partitions
                .entry((topic.clone(), partition))
                .or_default();
            *state.open.entry(offset).or_default() += 1;
            state.next = state.next.max(offset + 1);
            read.push(Received {
                handle,
                topic,
                envelope,
            });
        }
        self.apply_events(&mut offsets);
        Ok(read)
    }

    /// Partitions assigned for the first time with nothing committed by the group: where they
    /// start committed, so a restart before their first message is done resumes there rather
    /// than at the end again (decision note 92). That is the first offset read where it was
    /// read from already (Grok's second review of M5.4e), else the log's end
    /// (`auto.offset.reset`). Tried again on the next read until it is known.
    async fn join(&self) -> Result<(), String> {
        let Some(assigned) = self.assigned() else {
            return Ok(());
        };
        // Each with where it was read from, if it was: nothing done there is committed yet.
        let fresh: Vec<((String, i32), Option<i64>)> = {
            // The order `apply_events` takes them in: offsets, then joined (agy's third review).
            let offsets = self.offsets.lock().map_err(|_| "poisoned".to_owned())?;
            let joined = self.joined.lock().map_err(|_| "poisoned".to_owned())?;
            assigned
                .elements()
                .iter()
                .map(|e| (e.topic().to_owned(), e.partition()))
                .filter(|k| !joined.contains(k))
                .map(|k| {
                    let read_from = offsets.partitions.get(&k).map(Partition::commit_at);
                    (k, read_from)
                })
                .collect()
        };
        if fresh.is_empty() {
            return Ok(());
        }
        let mut asked = TopicPartitionList::new();
        for ((topic, partition), _) in &fresh {
            asked.add_partition(topic, *partition);
        }
        let read_from: HashMap<(String, i32), i64> = fresh
            .into_iter()
            .filter_map(|(k, at)| at.map(|at| (k, at)))
            .collect();
        let consumer = std::sync::Arc::clone(self.consumer());
        let timeout = self.timeout;
        let earliest = self.earliest;
        let answer = self
            .on_broker("committing where a new partition starts", move || {
                // One deadline for every call (agy's second review of M5.4e).
                let deadline = std::time::Instant::now() + timeout;
                // A call made with no time left would not wait for its answer (a seek with no
                // timeout reports no error): none starts past the deadline (agy's third review).
                let left = || {
                    Some(deadline.saturating_duration_since(std::time::Instant::now()))
                        .filter(|d| !d.is_zero())
                        .ok_or(KafkaError::Global(RDKafkaErrorCode::OperationTimedOut))
                };
                let committed = consumer.committed_offsets(asked, left()?)?;
                let mut start = TopicPartitionList::new();
                let mut known = Vec::new();
                for e in committed.elements() {
                    let key = (e.topic().to_owned(), e.partition());
                    // The broker couldn't say for this one: not taken as nothing committed,
                    // asked again next time (agy's third review).
                    if e.error().is_err() {
                        continue;
                    }
                    let at = match (e.offset(), read_from.get(&key)) {
                        (Offset::Offset(_), _) => None,
                        // Read from already: the consumer is there.
                        (_, Some(at)) => Some(*at),
                        _ => {
                            // Where it starts: the log's end, or its start where the operator
                            // set `auto.offset.reset = earliest` (a position is known only once a
                            // message is read). The consumer is moved there before it is
                            // committed, so nothing it reads is behind what is committed (agy's
                            // second review of M5.4e); one that can't be moved yet waits.
                            let (low, high) =
                                consumer.fetch_watermarks(e.topic(), e.partition(), left()?)?;
                            let at = if earliest { low } else { high };
                            if consumer
                                .seek(e.topic(), e.partition(), Offset::Offset(at), left()?)
                                .is_err()
                            {
                                continue;
                            }
                            Some(at)
                        }
                    };
                    if let Some(at) = at {
                        start.add_partition_offset(e.topic(), e.partition(), Offset::Offset(at))?;
                    }
                    known.push(key);
                }
                if start.count() > 0 {
                    left()?;
                    match consumer.commit(&start, CommitMode::Sync) {
                        // Not this consumer's any more: none of them joined, asked again on
                        // the next read (agy's third review: not a failure of the bus).
                        Err(e) if rebalanced(&e) => return Ok(Vec::new()),
                        answer => answer?,
                    }
                }
                Ok::<_, KafkaError>(known)
            })
            .await?
            .map_err(|e| format!("committing where a new partition starts failed: {e}"))?;
        self.joined
            .lock()
            .map_err(|_| "poisoned".to_owned())?
            .extend(answer);
        Ok(())
    }
}

/// A commit refused because the partitions are not this consumer's any more (a rebalance): the
/// next owner reads from what was committed before, so a message comes again at worst.
fn rebalanced(e: &KafkaError) -> bool {
    matches!(
        e,
        KafkaError::ConsumerCommit(
            RDKafkaErrorCode::IllegalGeneration
                | RDKafkaErrorCode::UnknownMemberId
                | RDKafkaErrorCode::RebalanceInProgress
                // The same under the consumer group protocol (KIP-848; agy's fourth review).
                | RDKafkaErrorCode::StaleMemberEpoch
        )
    )
}

impl Drop for KafkaBus {
    /// What is done is committed before leaving, so a restart doesn't read it again; then the
    /// consumer leaves its group. Both wait for the broker however long, so they run on a thread
    /// of their own, waited for the bus's timeout at most; neither starts beside a call still
    /// running (agy's third and fourth reviews of M5.4e).
    fn drop(&mut self) {
        let list = match self.offsets.lock() {
            Ok(mut offsets) => {
                self.apply_events(&mut offsets);
                let busy = self.busy.lock().ok().and_then(|mut b| b.take());
                match Self::free(busy.as_ref(), "committing at the end", self.timeout) {
                    Ok(()) => Self::to_commit(&offsets).ok().flatten(),
                    Err(e) => {
                        tracing::debug!(error = %e, "not committed at the end: read again after a restart");
                        None
                    }
                }
            }
            Err(_) => None,
        };
        let Some(consumer) = self.consumer.take() else {
            return;
        };
        let (sent, answer) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let committed = list.map(|list| consumer.commit(&list, CommitMode::Sync));
            drop(consumer);
            let _ = sent.send(committed);
        });
        match answer.recv_timeout(self.timeout) {
            Ok(Some(Err(e))) => {
                tracing::debug!(error = %e, "committing at the end failed: read again after a restart");
            }
            Ok(_) => {}
            Err(_) => tracing::debug!(
                "committing and leaving the group took over {:?}: what wasn't committed is read \
                 again after a restart",
                self.timeout
            ),
        }
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "librdkafka's consumer calls don't wait: it reads and commits in threads of its own"
)]
impl Bus for KafkaBus {
    fn prefix(&self) -> &str {
        &self.prefix
    }

    fn topic(&self, name: &str) -> String {
        bus::kafka_topic(&self.prefix, name)
    }

    async fn listen(
        &self,
        listened: &BTreeSet<String>,
        parcels: Option<&str>,
    ) -> Result<(), String> {
        // A name's first segment is its topic: one empty (`.x`) would be the bare prefix, a
        // reserved channel, never an event's (agy's review of M5.4e: filtered after the cut,
        // it never was). The federation's Parcel topic beside them (decision 549).
        let topics: BTreeSet<String> = listened
            .iter()
            .filter(|l| !l.starts_with('.'))
            .map(|l| bus::kafka_topic(&self.prefix, l))
            .chain(parcels.map(str::to_owned))
            .collect();
        if topics.is_empty() {
            self.consumer().unsubscribe();
            return Ok(());
        }
        let topics: Vec<&str> = topics.iter().map(String::as_str).collect();
        self.consumer()
            .subscribe(&topics)
            .map_err(|e| format!("subscribing to {topics:?} failed: {e}"))
    }

    async fn publish(
        &self,
        topic: &str,
        key: &str,
        envelope: &Envelope,
    ) -> Result<bus::Published, String> {
        self.publish_many(&[bus::Publish {
            topic,
            key,
            envelope,
        }])
        .await
        .pop()
        .unwrap_or_else(|| Err(format!("publishing on {topic}: no answer")))
    }

    /// Queued in their order, each before any is waited for: librdkafka sends them in batches
    /// of its own, every acknowledgement (`acks=all`) then waited for together. A full queue
    /// holds the next message until there is room, never letting a later one pass it (Codex's
    /// review of the batching: one key's messages came out of order); the whole batch answers
    /// within the bus's timeout, what was acknowledged by then kept.
    async fn publish_many(
        &self,
        items: &[bus::Publish<'_>],
    ) -> Vec<Result<bus::Published, String>> {
        let deadline = tokio::time::Instant::now() + self.timeout;
        let mut deliveries = Vec::with_capacity(items.len());
        let mut stopped = None;
        'items: for item in items {
            let mut record = FutureRecord::to(item.topic)
                .payload(&item.envelope.payload)
                .key(item.key)
                .headers(headers(item.envelope));
            loop {
                match self.producer.send_result(record) {
                    Ok(delivery) => {
                        deliveries.push((item.topic, delivery));
                        break;
                    }
                    Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), back))
                        if tokio::time::Instant::now() < deadline =>
                    {
                        record = back;
                        tokio::time::sleep(QUEUE_FULL_WAIT).await;
                    }
                    Err((e, _)) => {
                        stopped = Some(format!("publishing on {} failed: {e}", item.topic));
                        break 'items;
                    }
                }
            }
        }
        let timeout = self.timeout;
        let mut answers = join_all(deliveries.into_iter().map(|(topic, delivery)| async move {
            match tokio::time::timeout_at(deadline, delivery).await {
                Ok(Ok(Ok(_))) => Ok(bus::Published::Kept),
                Ok(Ok(Err((e, _)))) => Err(format!("publishing on {topic} failed: {e}")),
                Ok(Err(_)) => Err(format!("publishing on {topic}: the producer dropped it")),
                Err(_) => Err(format!(
                    "publishing on {topic}: no answer within {timeout:?}"
                )),
            }
        }))
        .await;
        answers.extend(stopped.map(Err));
        answers
    }

    async fn read(&self, most: usize) -> Result<Vec<Received>, String> {
        {
            let busy = self.busy.lock().map_err(|_| "poisoned".to_owned())?;
            Self::free(busy.as_ref(), "reading", self.timeout)?;
        }
        let read = self.read_now(most)?;
        match self.join().await {
            Ok(()) => Ok(read),
            // What was read is handed over; the join is tried again next time.
            Err(e) if !read.is_empty() => {
                tracing::debug!(error = %e, "committing where a new partition starts: tried again");
                Ok(read)
            }
            // A failure of the bus, waited out as any (agy's second review of M5.4e).
            Err(e) => Err(e),
        }
    }

    fn received(&self, most: usize) -> Vec<Received> {
        // Not beside a broker call still running; the join and commits wait for the round.
        let free = self
            .busy
            .lock()
            .is_ok_and(|busy| Self::free(busy.as_ref(), "reading", self.timeout).is_ok());
        if !free {
            return Vec::new();
        }
        // A failure comes again on the round's read (nothing is read when it fails).
        self.read_now(most).unwrap_or_default()
    }

    async fn done(&self, handles: &[u64]) -> Result<(), String> {
        {
            let mut offsets = self
                .offsets
                .lock()
                .map_err(|_| "its offsets are poisoned".to_owned())?;
            for handle in handles {
                let Some((topic, partition, offset)) = offsets.handles.remove(handle) else {
                    continue;
                };
                if let Some(state) = offsets.partitions.get_mut(&(topic, partition))
                    && let Some(count) = state.open.get_mut(&offset)
                {
                    *count -= 1;
                    if *count == 0 {
                        state.open.remove(&offset);
                    }
                }
            }
            self.apply_events(&mut offsets);
        }
        self.commit().await
    }
}

#[cfg(test)]
mod tests;
