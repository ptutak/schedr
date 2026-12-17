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

/// A Kafka bus. Driven by one caller at a time (the postman's round and its idle looks, one
/// task): its clients are swapped between two calls, never during one (agy's review of B337).
pub struct KafkaBus {
    prefix: String,
    /// Replaced with the consumer when they are made anew (B337).
    producer: Mutex<std::sync::Arc<FutureProducer>>,
    /// Taken only when the bus is dropped, to be closed on a thread of its own; replaced when
    /// the clients are made anew (B337).
    consumer: Mutex<Option<std::sync::Arc<BaseConsumer<Tracking>>>>,
    /// What the clients are made from: the producer's settings, the consumer's.
    made_from: (ClientConfig, ClientConfig),
    /// The topics last subscribed to, for a new consumer.
    topics: Mutex<Vec<String>>,
    /// The clients are to be made anew (B337: librdkafka ignores a topic recreated with a
    /// lower leader epoch for as long as a client lives): after every broker was down.
    stale: std::sync::atomic::AtomicBool,
    /// How long it may read nothing before its clients are made anew (decision note 122).
    stall: Duration,
    /// What the stall rule looks at.
    watch: Mutex<Watch>,
    timeout: Duration,
    offsets: Mutex<Offsets>,
    /// Partitions whose start was sent to be committed (decision note 92), or that the group
    /// had: a join is started once for each, its answer not waited for (B343).
    /// Shared with the joins' calls on the broker's thread, which only take out a partition
    /// whose start wasn't committed, to be joined again: never one put in there (a wrong
    /// removal costs a join more, which asks the broker first; B343).
    joined: std::sync::Arc<Mutex<BTreeSet<(String, i32)>>>,
    /// The calls sent to the broker's thread (commits, joins) not yet done, perhaps still
    /// running after the bus's timeout gave up on them: librdkafka's synchronous commit waits
    /// for its answer whatever the caller does, so none is started beside it (Grok's second
    /// review of M5.4e), and calls stay in order (DN112). Every one kept, not the last only: a
    /// commit sent behind a join still placing the consumer hid it (B363).
    busy: Mutex<Vec<std::sync::Arc<Flight>>>,
    /// The thread of the bus's own its broker calls run on, in order (DN112, B328): never one
    /// the runtime joins, so a broker that stops answering delays commits, never the bus's
    /// reads nor the postman's stop. `None` once the bus is dropped.
    broker: Option<std::sync::mpsc::Sender<Job>>,
    /// The thread old clients close on after a renewal: closing waits for the broker, and is
    /// never done in a read (Codex's review of DN122: a thread spawned for it could fail, the
    /// clients then closing on the reader's).
    closer: std::sync::mpsc::Sender<Job>,
    /// The broker's and the closing thread: never joined by the bus (DN112); a test waits for
    /// them to end before its process exits (B359).
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "read by tests only: the bus never joins them (DN112)"
        )
    )]
    threads: Vec<std::thread::JoinHandle<()>>,
    /// The operator set `auto.offset.reset = earliest`: a new group starts at the log's start.
    earliest: bool,
}

/// A call run on the broker's thread.
type Job = Box<dyn FnOnce() + Send>;

/// The most broker calls not yet answered beside which another is sent: a join and the commit
/// after it, the most a postman's round has in flight (B363: more only from calls given up on
/// early, which would pile up behind a silent broker).
const MOST_UNFINISHED: usize = 2;

/// A call about to be made, for whether the broker is free for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
    /// A read: made beside the broker's thread.
    Read,
    /// One sent to the broker's thread.
    Sent,
}

/// Whether a read makes the bus's clients anew first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Renewal {
    /// When they are due for it: the round's read.
    WhenDue,
    /// Not here: a look between rounds.
    Never,
}

/// What a call on the broker's thread may do to the bus's consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Consumer {
    /// Move it, until it says it is placed.
    MayMove,
    /// Nothing.
    Stays,
}

/// A call sent to the broker's thread: whether it ended, whether it may still move the
/// consumer (a join placing it), when no read may run beside it, and when it was sent.
#[derive(Debug)]
struct Flight {
    done: std::sync::atomic::AtomicBool,
    moving: std::sync::atomic::AtomicBool,
    sent: std::time::Instant,
}

impl Flight {
    fn new() -> Self {
        Self {
            done: std::sync::atomic::AtomicBool::new(false),
            moving: std::sync::atomic::AtomicBool::new(false),
            sent: std::time::Instant::now(),
        }
    }

    fn done(&self) -> bool {
        self.done.load(std::sync::atomic::Ordering::Acquire)
    }

    fn moving(&self) -> bool {
        !self.done() && self.moving.load(std::sync::atomic::Ordering::Acquire)
    }

    /// The consumer is placed: reads may run beside what is left of the call.
    fn placed(&self) {
        self.moving
            .store(false, std::sync::atomic::Ordering::Release);
    }
}

/// Marks its flight done however the call ends, a panic included.
struct Landed(std::sync::Arc<Flight>);

impl Drop for Landed {
    fn drop(&mut self) {
        self.0
            .done
            .store(true, std::sync::atomic::Ordering::Release);
    }
}

/// The broker's thread: runs each call sent, in order, until the bus is dropped and every call
/// sent before has run. Never joined (DN112).
fn broker_thread() -> Result<(std::sync::mpsc::Sender<Job>, std::thread::JoinHandle<()>), String> {
    job_thread("schedr-kafka-bus", "broker")
}

/// A thread of the bus's own named `name`, running the jobs sent to it in order, and its handle.
fn job_thread(
    name: &str,
    what: &str,
) -> Result<(std::sync::mpsc::Sender<Job>, std::thread::JoinHandle<()>), String> {
    let (jobs, calls) = std::sync::mpsc::channel::<Job>();
    let thread = std::thread::Builder::new()
        .name(name.to_owned())
        .spawn(move || {
            for call in calls {
                call();
            }
        })
        .map_err(|e| format!("its {what} thread can't be started: {e}"))?;
    Ok((jobs, thread))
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

thread_local! {
    /// How many of librdkafka's own events a poll on this thread served without handing them
    /// over (B344): a poll serving one answers `None`, as an empty queue does, and a read tells
    /// the two apart by this count. Per thread: a poll serves its events on the thread calling
    /// it, while librdkafka may call the same callbacks from threads of its own at any time,
    /// which would make an empty queue look busy.
    static SERVED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

impl Tracking {
    /// One of librdkafka's own events served (a log line, statistics, a rebalance, a commit's
    /// answer).
    fn served_one() {
        SERVED.with(|served| served.set(served.get().wrapping_add(1)));
    }

    /// How many were served on this thread so far.
    fn served() -> u64 {
        SERVED.with(std::cell::Cell::get)
    }
}

/// One thing librdkafka said.
enum Event {
    /// These partitions are no longer this consumer's.
    Revoked(Vec<(String, i32)>),
}

impl ClientContext for Tracking {
    /// As rust-rdkafka's own, through tracing; counted.
    fn log(&self, level: rdkafka::config::RDKafkaLogLevel, fac: &str, log_message: &str) {
        use rdkafka::config::RDKafkaLogLevel as Level;
        Self::served_one();
        match level {
            Level::Emerg | Level::Alert | Level::Critical | Level::Error => {
                tracing::error!(target: "librdkafka", "librdkafka: {fac} {log_message}");
            }
            Level::Warning => {
                tracing::warn!(target: "librdkafka", "librdkafka: {fac} {log_message}");
            }
            Level::Notice | Level::Info => {
                tracing::info!(target: "librdkafka", "librdkafka: {fac} {log_message}");
            }
            Level::Debug => {
                tracing::debug!(target: "librdkafka", "librdkafka: {fac} {log_message}");
            }
        }
    }

    /// Statistics, where `statistics.interval.ms` asks for them: logged as they come; counted.
    fn stats_raw(&self, statistics: &[u8]) {
        Self::served_one();
        tracing::info!(
            target: "librdkafka",
            "librdkafka statistics: {}",
            String::from_utf8_lossy(statistics)
        );
    }
}

impl ConsumerContext for Tracking {
    fn commit_callback(&self, _: rdkafka::error::KafkaResult<()>, _: &TopicPartitionList) {
        Self::served_one();
    }

    fn pre_rebalance(&self, _: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        Self::served_one();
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

/// The most events one read serves (messages, errors, rebalances), so one coming as fast as it
/// polls doesn't hold it; what is left waits for the next.
const READ_EVENTS_MOST: usize = 10_000;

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
        config.set("group.id", group);
        config.set("enable.auto.commit", "false");
        config.set("enable.auto.offset.store", "false");
        let (producer, consumer) = make_clients(&producing, &config)?;
        let (broker, broker_thread) = broker_thread()?;
        let (closer, closer_thread) = job_thread("schedr-kafka-close", "closing")?;
        let now = std::time::Instant::now();
        Ok(Self {
            prefix: prefix.to_owned(),
            producer: Mutex::new(producer),
            consumer: Mutex::new(Some(consumer)),
            made_from: (producing, config),
            topics: Mutex::new(Vec::new()),
            stale: std::sync::atomic::AtomicBool::new(false),
            stall: Duration::from_mins(10),
            watch: Mutex::new(Watch::new(now, Duration::from_mins(10))),
            timeout,
            offsets: Mutex::new(Offsets::default()),
            joined: std::sync::Arc::new(Mutex::new(BTreeSet::new())),
            busy: Mutex::new(Vec::new()),
            broker: Some(broker),
            closer,
            threads: vec![broker_thread, closer_thread],
            earliest: properties.get("auto.offset.reset").is_some_and(|reset| {
                matches!(reset.as_str(), "earliest" | "smallest" | "beginning")
            }),
        })
    }

    /// The same bus, making its clients anew after `stall` of reading nothing
    /// (`POSTMAN__KAFKA_STALL`).
    #[must_use]
    pub fn stalled_after(mut self, stall: Duration) -> Self {
        self.stall = stall;
        self.watch = Mutex::new(Watch::new(std::time::Instant::now(), stall));
        self
    }

    /// Tests: `stall` from now on, its quiet time starting now as after a message read, the
    /// last renewal kept. Set once the test's first message is read: a short stall before it
    /// renews the clients faster than the mock broker assigns them (B358).
    #[cfg(test)]
    fn stall_from_now(&mut self, stall: Duration) {
        self.stall = stall;
        let mut watch = self.watch.lock().unwrap();
        watch.wait = stall;
        watch.read = true;
    }

    /// The consumer: there until the bus is dropped.
    fn consumer(&self) -> std::sync::Arc<BaseConsumer<Tracking>> {
        std::sync::Arc::clone(
            self.consumer
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_ref()
                .expect("the consumer is taken only when the bus is dropped"),
        )
    }

    /// The producer.
    fn producer(&self) -> std::sync::Arc<FutureProducer> {
        std::sync::Arc::clone(
            &self
                .producer
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// Makes the clients anew when due (B337, decision note 122): after every broker was down,
    /// or when it read nothing for its stall interval (doubled after each renewal that read
    /// nothing since, to an hour; back to it once a message comes), never while full (its
    /// partitions paused on purpose), nor beside a broker call still running. Nothing here
    /// waits for the broker: making and subscribing clients doesn't, the old ones close on a
    /// thread of their own (decision note 112).
    fn renew(&self, now: std::time::Instant) -> Result<(), String> {
        use std::sync::atomic::Ordering;
        let due = {
            let mut watch = self.watch.lock().map_err(|_| "poisoned".to_owned())?;
            watch.due(now, self.stale.load(Ordering::Acquire), self.stall)
        };
        if !due || self.behind_a_call()? {
            return Ok(());
        }
        // Listening to nothing, nothing to read: no reason to make it anew. One that lost its
        // group (no partitions) is renewed as any.
        let topics = self
            .topics
            .lock()
            .map_err(|_| "poisoned".to_owned())?
            .clone();
        if topics.is_empty() {
            return Ok(());
        }
        let (producing, consuming) = &self.made_from;
        let (producer, consumer) = make_clients(producing, consuming)?;
        let listened: Vec<&str> = topics.iter().map(String::as_str).collect();
        consumer
            .subscribe(&listened)
            .map_err(|e| format!("subscribing to {listened:?} failed: {e}"))?;
        let old_producer = std::mem::replace(
            &mut *self.producer.lock().map_err(|_| "poisoned".to_owned())?,
            producer,
        );
        let old_consumer = self
            .consumer
            .lock()
            .map_err(|_| "poisoned".to_owned())?
            .replace(consumer);
        // What the old read and didn't commit is read again by the new, as on a rebalance.
        {
            let mut offsets = self.offsets.lock().map_err(|_| "poisoned".to_owned())?;
            offsets.partitions.clear();
            offsets.handles.clear();
        }
        self.joined
            .lock()
            .map_err(|_| "poisoned".to_owned())?
            .clear();
        self.watch
            .lock()
            .map_err(|_| "poisoned".to_owned())?
            .renewed(now, self.stall);
        self.stale.store(false, Ordering::Release);
        tracing::info!(
            "the bus's Kafka clients were made anew (its broker was away, or it read nothing \
             for a while): what wasn't committed is read again"
        );
        // Closing a consumer leaves its group, waiting for the broker: on the closing thread.
        // That thread gone, they are left open rather than closed here (a read never waits).
        let close: Job = Box::new(move || {
            drop(old_consumer);
            drop(old_producer);
        });
        if let Err(std::sync::mpsc::SendError(close)) = self.closer.send(close) {
            tracing::warn!("the Kafka bus's closing thread is gone: its old clients are left open");
            std::mem::forget(close);
        }
        Ok(())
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
        let consumer = self.consumer();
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
    /// agy's reviews of M5.4e): no commit beside another, nor a join; a read only while it
    /// may still move the consumer (a join placing it), a bounded part (DN112).
    fn free(
        busy: &[std::sync::Arc<Flight>],
        what: &str,
        timeout: Duration,
        call: Call,
    ) -> Result<(), String> {
        let unfinished: Vec<&std::sync::Arc<Flight>> = busy.iter().filter(|f| !f.done()).collect();
        // Another call queues behind one still within its time (a join a read started, B343),
        // never behind one past it, nor behind two (a join and the commit after it, the most a
        // round sends): the broker may be silent, and calls would pile up (DN112, B363).
        let why = if call == Call::Read {
            unfinished
                .iter()
                .any(|f| f.moving())
                .then(|| "a join still places the consumer".to_owned())
        } else if unfinished.iter().any(|f| f.sent.elapsed() >= timeout) {
            Some(format!(
                "a call to the broker sent over {timeout:?} ago still waits for an answer"
            ))
        } else if unfinished.len() >= MOST_UNFINISHED {
            Some(format!(
                "{} calls to the broker still wait for an answer",
                unfinished.len()
            ))
        } else {
            None
        };
        match why {
            Some(why) => Err(format!("{what} waits: {why}")),
            None => Ok(()),
        }
    }

    /// What the bus commits as it ends: nothing while a call it sent still runs, or when what
    /// runs isn't known (`busy` unreadable); else what is done and not yet committed.
    fn closing_commit(
        busy: Option<&[std::sync::Arc<Flight>]>,
        offsets: &Offsets,
    ) -> Option<TopicPartitionList> {
        if busy.is_none_or(|busy| busy.iter().any(|f| !f.done())) {
            tracing::debug!(
                "not committed at the end, a call to the broker still running: read again after \
                 a restart"
            );
            return None;
        }
        Self::to_commit(offsets).ok().flatten()
    }

    /// Whether a call sent to the broker still runs.
    fn behind_a_call(&self) -> Result<bool, String> {
        let busy = self.busy.lock().map_err(|_| "poisoned".to_owned())?;
        Ok(busy.iter().any(|flight| !flight.done()))
    }

    /// Runs `call` (librdkafka's, which blocks), one that doesn't move the consumer, on the
    /// broker's thread, after every call sent before, waiting for its answer the bus's timeout at
    /// most. One still running from before (its caller gave up on it) is waited out first: a
    /// failure until it ends, rather than a second call queued behind it.
    async fn on_broker<T: Send + 'static>(
        &self,
        what: &str,
        call: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, String> {
        let answer = self.start_on_broker(what, Consumer::Stays, move |_| call())?;
        match tokio::time::timeout(self.timeout, answer).await {
            Ok(Ok(answer)) => Ok(answer),
            Ok(Err(_)) => Err(format!("{what} failed: the call ended without an answer")),
            Err(_) => Err(format!("{what} took over {:?}", self.timeout)),
        }
    }

    /// Sends `call` to the broker's thread as [`Self::on_broker`] does, without waiting: its
    /// answer comes on the receiver, for a later read to collect. `consumer`: what the call may do
    /// to the bus's.
    fn start_on_broker<T: Send + 'static>(
        &self,
        what: &str,
        consumer: Consumer,
        call: impl FnOnce(&Flight) -> T + Send + 'static,
    ) -> Result<tokio::sync::oneshot::Receiver<T>, String> {
        Ok({
            let mut busy = self.busy.lock().map_err(|_| "poisoned".to_owned())?;
            Self::free(&busy, what, self.timeout, Call::Sent)?;
            let flight = std::sync::Arc::new(Flight::new());
            flight.moving.store(
                consumer == Consumer::MayMove,
                std::sync::atomic::Ordering::Release,
            );
            let (told, answer) = tokio::sync::oneshot::channel();
            let landed = Landed(std::sync::Arc::clone(&flight));
            let job: Job = Box::new(move || {
                let landed = landed;
                let answer = call(&landed.0);
                // Done before the answer: a caller answered may call again at once, and must
                // find the broker free.
                drop(landed);
                let _ = told.send(answer);
            });
            self.broker
                .as_ref()
                .ok_or_else(|| "the bus is closed".to_owned())?
                .send(job)
                .map_err(|_| format!("{what} failed: the bus's broker thread is gone"))?;
            busy.retain(|sent| !sent.done());
            busy.push(flight);
            answer
        })
    }

    /// What was published since, `most` at most, without waiting, the clients made anew
    /// first as `renewal` says.
    fn read_now(&self, most: usize, renewal: Renewal) -> Result<Vec<Received>, String> {
        // Full: the partitions paused, the consumer still polled so it stays in its group.
        // Time paused isn't time stalled: the clock starts again as they resume. Told with no
        // partitions too, so a pause doesn't outlive them (Codex's review of DN122). Told
        // before a renewal is weighed, which a full read never makes (Codex's fourth Kafka
        // round: it was weighed on the previous read's state).
        let now = std::time::Instant::now();
        self.watch
            .lock()
            .map_err(|_| "poisoned".to_owned())?
            .pause(most == 0, now);
        if renewal == Renewal::WhenDue {
            self.renew(now)?;
        }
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
        // Everything queued is served, its errors with it (B337: ended at each error, reads the
        // postman waited out fell ever further behind, and the rebalance queued after them never
        // ran); bounded, so errors coming as fast as it polls don't hold the read.
        let mut failed = None;
        // Held for the read: a message borrows its consumer.
        let consumer = self.consumer();
        // The last poll answered `None` with nothing counted.
        let mut empty = false;
        for _ in 0..READ_EVENTS_MOST {
            if most > 0 && read.len() >= most {
                break;
            }
            let served = Tracking::served();
            let polled = consumer.poll(Duration::ZERO);
            // A partition taken away during this poll is forgotten before what it returned is
            // recorded, never after (agy's second review of M5.4e).
            self.apply_events(&mut offsets);
            let Some(polled) = polled else {
                // One of librdkafka's own events served: more may be queued behind it, a
                // message or an outage's error (B344: the read stopped there, leaving them).
                // One served without a callback (an OAUTHBEARER token refresh, rust-rdkafka's
                // own) isn't counted: a second empty answer in a row is the queue's end
                // (Codex's review of M5.5b); on an empty queue it costs nothing.
                let counted = Tracking::served() != served;
                if counted || !empty {
                    empty = !counted;
                    continue;
                }
                break;
            };
            empty = false;
            let message = match polled {
                Ok(message) => message,
                // A topic listened to that nobody published on yet.
                Err(KafkaError::MessageConsumption(
                    RDKafkaErrorCode::UnknownTopicOrPartition | RDKafkaErrorCode::UnknownTopic,
                )) => continue,
                // Said once read, if nothing else came; what was read is handed over, its
                // handles kept (agy's review of M5.4e).
                Err(e) => {
                    // Every broker away: once back, it may hold its topics anew (B337).
                    if matches!(
                        e,
                        KafkaError::MessageConsumption(RDKafkaErrorCode::AllBrokersDown)
                            | KafkaError::Global(RDKafkaErrorCode::AllBrokersDown)
                    ) {
                        self.stale.store(true, std::sync::atomic::Ordering::Release);
                    }
                    failed = Some(e);
                    continue;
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
            if let Ok(mut watch) = self.watch.lock() {
                watch.read = true;
            }
            read.push(Received {
                handle,
                topic,
                envelope,
            });
        }
        self.apply_events(&mut offsets);
        match failed {
            Some(e) if read.is_empty() => Err(format!("reading failed: {e}")),
            Some(e) => {
                tracing::debug!(error = %e, "reading met an error, what came handed over");
                Ok(read)
            }
            None => Ok(read),
        }
    }

    /// Partitions assigned for the first time with nothing committed by the group: where they
    /// start committed, so a restart before their first message is done resumes there rather
    /// than at the end again (decision note 92). That is the first offset read where it was
    /// read from already (Grok's second review of M5.4e), else the log's end
    /// (`auto.offset.reset`). Started once for each partition, on the broker's thread, its
    /// answer not waited for (B343: a read never waits for the broker, decision note 112): a
    /// start not committed (the broker away, or the partition moved meanwhile) is logged, and
    /// the partition is joined again on a later read. A renewal doesn't wait for it: one before
    /// it is committed starts at the log's end again, a loss accepted over a renewal waiting
    /// for a commit through the very client it replaces (the user's choice, 2026-12-10).
    fn join(&self) -> Result<(), String> {
        let Some(assigned) = self.assigned() else {
            return Ok(());
        };
        // Behind a call still waiting for the broker: started on a later read, the read itself
        // no failure (DN112: a silent broker delays joins, never reads).
        if self.behind_a_call()? {
            return Ok(());
        }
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
        let keys: Vec<(String, i32)> = fresh.iter().map(|(k, _)| k.clone()).collect();
        let read_from: HashMap<(String, i32), i64> = fresh
            .into_iter()
            .filter_map(|(k, at)| at.map(|at| (k, at)))
            .collect();
        let consumer = self.consumer();
        let timeout = self.timeout;
        let earliest = self.earliest;
        // Joined before its call is sent, its answer not waited for: the call takes out what
        // it couldn't commit, always after (Codex's fifth Kafka round: marked after sending, a
        // call failing at once took them out first, and the mark kept them joined unretried).
        self.joined
            .lock()
            .map_err(|_| "poisoned".to_owned())?
            .extend(keys.iter().cloned());
        let joined = std::sync::Arc::clone(&self.joined);
        let keys_sent = keys.clone();
        let sent = self.start_on_broker(
            "committing where a new partition starts",
            Consumer::MayMove,
            move |flight| {
                let unsaved = commit_starts(&consumer, asked, &read_from, timeout, earliest, flight)
                    .unwrap_or_else(|e| {
                        tracing::warn!(error = %e, "where new partitions start not committed: tried again on a later read");
                        keys_sent
                    });
                if !unsaved.is_empty()
                    && let Ok(mut joined) = joined.lock()
                {
                    for key in &unsaved {
                        joined.remove(key);
                    }
                }
            },
        );
        if let Err(e) = sent {
            // Not sent: joined again on a later read.
            if let Ok(mut joined) = self.joined.lock() {
                for key in &keys {
                    joined.remove(key);
                }
            }
            return Err(e);
        }
        Ok(())
    }
}

/// Commits where the partitions `asked` start, as the bus's join does (decision note 92), on
/// the broker's thread: the partitions whose start wasn't committed, to be joined again.
fn commit_starts(
    consumer: &BaseConsumer<Tracking>,
    asked: TopicPartitionList,
    read_from: &HashMap<(String, i32), i64>,
    timeout: Duration,
    earliest: bool,
    flight: &Flight,
) -> Result<Vec<(String, i32)>, KafkaError> {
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
    let mut unsaved = Vec::new();
    for e in committed.elements() {
        let key = (e.topic().to_owned(), e.partition());
        // The broker couldn't say for this one: not taken as nothing committed
        // (agy's third review), its start left to its first message done.
        if e.error().is_err() {
            unsaved.push(key);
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
                // second review of M5.4e); one that can't be moved isn't committed.
                let (low, high) = consumer.fetch_watermarks(e.topic(), e.partition(), left()?)?;
                let at = if earliest { low } else { high };
                if consumer
                    .seek(e.topic(), e.partition(), Offset::Offset(at), left()?)
                    .is_err()
                {
                    unsaved.push(key.clone());
                    continue;
                }
                Some(at)
            }
        };
        if let Some(at) = at {
            start.add_partition_offset(e.topic(), e.partition(), Offset::Offset(at))?;
        }
    }
    // Placed: reads may go on beside the commit, which waits for the broker however
    // long (DN112).
    flight.placed();
    if start.count() > 0 {
        left()?;
        match consumer.commit(&start, CommitMode::Sync) {
            // Not this consumer's any more (agy's third review: not a failure of
            // the bus): joined again should it come back.
            Err(e) if rebalanced(&e) => {
                return Ok(committed
                    .elements()
                    .iter()
                    .map(|e| (e.topic().to_owned(), e.partition()))
                    .collect());
            }
            answer => answer?,
        }
    }
    Ok(unsaved)
}

/// When the clients are made anew for reading nothing (decision note 122).
#[derive(Debug)]
struct Watch {
    /// Since when it reads nothing: the last look that saw a message, renewal or resumption.
    since: std::time::Instant,
    /// How long it may read nothing now: the stall interval, doubled after each renewal that
    /// read nothing since, to an hour.
    wait: Duration,
    /// Whether a message was read since the last look.
    read: bool,
    /// Whether its partitions are paused (the bus full).
    paused: bool,
    /// When its clients were last made anew: after every broker was down, not again within the
    /// stall interval.
    renewed: std::time::Instant,
}

/// The longest a quiet bus waits between two renewals.
const MOST_WAIT: Duration = Duration::from_hours(1);

impl Watch {
    fn new(now: std::time::Instant, stall: Duration) -> Self {
        Self {
            since: now,
            wait: stall,
            read: false,
            paused: false,
            renewed: now,
        }
    }

    /// Whether the clients are due to be made anew at `now`: `stale` (every broker was down)
    /// once the stall interval passed since the last renewal, or nothing read for its wait.
    fn due(&mut self, now: std::time::Instant, brokers_lost: bool, interval: Duration) -> bool {
        let since_renewal = now.saturating_duration_since(self.renewed);
        // Every broker away: renewed whatever is read (a topic flowing doesn't mean every one
        // does; Codex's review of DN122), not while paused.
        if brokers_lost && !self.paused && since_renewal >= interval {
            return true;
        }
        if self.read {
            // Reading: the wait is back to the interval.
            self.read = false;
            self.since = now;
            self.wait = interval;
            return false;
        }
        if self.paused {
            return false;
        }
        now.saturating_duration_since(self.since) >= self.wait
    }

    /// The clients were made anew at `now`: if nothing comes, the next renewal waits twice as
    /// long, an hour at most.
    fn renewed(&mut self, now: std::time::Instant, stall: Duration) {
        self.renewed = now;
        self.since = now;
        self.wait = self.wait.saturating_mul(2).min(MOST_WAIT).max(stall);
    }

    /// Paused (`true`) or reading again: resuming starts the clock again.
    fn pause(&mut self, paused: bool, now: std::time::Instant) {
        if self.paused && !paused {
            self.since = now;
        }
        self.paused = paused;
    }
}

/// A producer and a consumer made from their settings (the consumer's naming its group).
fn make_clients(
    producing: &ClientConfig,
    consuming: &ClientConfig,
) -> Result<
    (
        std::sync::Arc<FutureProducer>,
        std::sync::Arc<BaseConsumer<Tracking>>,
    ),
    String,
> {
    let producer: FutureProducer = producing
        .create()
        .map_err(|e| format!("its producer can't be made: {e}"))?;
    let consumer: BaseConsumer<Tracking> = consuming
        .create_with_context(Tracking::default())
        .map_err(|e| format!("its consumer can't be made: {e}"))?;
    Ok((std::sync::Arc::new(producer), std::sync::Arc::new(consumer)))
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
    /// consumer leaves its group. Both wait for the broker however long, so they run on the
    /// broker's thread, after any call still there, waited for the bus's timeout at most; the
    /// commit only if no call is still running (agy's third and fourth reviews of M5.4e). The
    /// consumer's last reference goes there too, and the thread is never joined (DN112).
    fn drop(&mut self) {
        let list = match self.offsets.lock() {
            Ok(mut offsets) => {
                self.apply_events(&mut offsets);
                let busy = self.busy.lock().map(|mut b| std::mem::take(&mut *b));
                Self::closing_commit(busy.as_deref().ok(), &offsets)
            }
            Err(_) => None,
        };
        let consumer = self
            .consumer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        let (Some(consumer), Some(broker)) = (consumer, self.broker.take()) else {
            return;
        };
        let (sent, answer) = std::sync::mpsc::channel();
        let job: Job = Box::new(move || {
            let committed = list.map(|list| consumer.commit(&list, CommitMode::Sync));
            drop(consumer);
            let _ = sent.send(committed);
        });
        if broker.send(job).is_err() {
            tracing::debug!("the bus's broker thread is gone: nothing committed at the end");
            return;
        }
        drop(broker);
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
        *self.topics.lock().map_err(|_| "poisoned".to_owned())? = topics.iter().cloned().collect();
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
        let producer = self.producer();
        let mut deliveries = Vec::with_capacity(items.len());
        let mut stopped = None;
        'items: for item in items {
            let mut record = FutureRecord::to(item.topic)
                .payload(&item.envelope.payload)
                .key(item.key)
                .headers(headers(item.envelope));
            loop {
                match producer.send_result(record) {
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
            Self::free(&busy, "reading", self.timeout, Call::Read)?;
        }
        let read = self.read_now(most, Renewal::WhenDue)?;
        match self.join() {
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
        // Not beside a join still placing the consumer; the join and commits wait for the round.
        let free = self
            .busy
            .lock()
            .is_ok_and(|busy| Self::free(&busy, "reading", self.timeout, Call::Read).is_ok());
        if !free {
            return Vec::new();
        }
        // A failure comes again on the round's read (nothing is read when it fails).
        self.read_now(most, Renewal::Never).unwrap_or_default()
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
