use std::time::Instant;

use pretty_assertions::assert_eq;
use rdkafka::mocking::MockCluster;

use super::*;

/// A bus on `cluster`, reading what was published before it was assigned too.
fn bus_on(
    cluster: &MockCluster<'_, rdkafka::producer::DefaultProducerContext>,
    group: &str,
) -> TestBus {
    bus_with(cluster, group, &[], Duration::from_secs(10))
}

/// [`bus_on`] with `more` properties and its calls' `timeout`.
fn bus_with(
    cluster: &MockCluster<'_, rdkafka::producer::DefaultProducerContext>,
    group: &str,
    more: &[(&str, &str)],
    timeout: Duration,
) -> TestBus {
    let mut properties = BTreeMap::from([
        ("bootstrap.servers".to_owned(), cluster.bootstrap_servers()),
        ("auto.offset.reset".to_owned(), "earliest".to_owned()),
        // The mock cluster rebalances after a member left only once the session timeout,
        // less a second, has passed (a real broker at once).
        ("session.timeout.ms".to_owned(), "6000".to_owned()),
    ]);
    for (key, value) in more {
        properties.insert((*key).to_owned(), (*value).to_owned());
    }
    TestBus::new(KafkaBus::new(&properties, "schedr-", group, timeout).unwrap())
}

fn envelope(n: u8) -> Envelope {
    Envelope {
        payload: vec![b'0' + n],
        federation: Some("acme".to_owned()),
        sender: Some("eu".to_owned()),
        ..Envelope::default()
    }
}

/// A test's bus: dropped, it waits until the bus's own threads have ended, each having closed
/// its clients (B359: a test process exiting while librdkafka still tears a client down can
/// crash in glibc's exit; the postman binary ends without it, decision 553, a test waits). The
/// bus itself never waits for them (DN112).
struct TestBus(Option<KafkaBus>);

impl TestBus {
    fn new(bus: KafkaBus) -> Self {
        Self(Some(bus))
    }

    /// The bus, and its threads to wait for apart: for a test timing the bus's own drop.
    fn into_parts(mut self) -> (KafkaBus, BusThreads) {
        let mut bus = self.0.take().unwrap();
        let threads = BusThreads(std::mem::take(&mut bus.threads));
        (bus, threads)
    }
}

impl std::ops::Deref for TestBus {
    type Target = KafkaBus;

    fn deref(&self) -> &KafkaBus {
        self.0.as_ref().unwrap()
    }
}

impl std::ops::DerefMut for TestBus {
    fn deref_mut(&mut self) -> &mut KafkaBus {
        self.0.as_mut().unwrap()
    }
}

impl Drop for TestBus {
    fn drop(&mut self) {
        if let Some(bus) = self.0.take() {
            let (bus, threads) = TestBus::new(bus).into_parts();
            drop(bus);
            // A failing test's own panic says what went wrong; a second one would abort.
            if !std::thread::panicking() {
                threads.ended();
            }
        }
    }
}

/// A bus's own threads, after the bus.
struct BusThreads(Vec<std::thread::JoinHandle<()>>);

impl BusThreads {
    /// Waits, up to 60 s, until each has ended.
    fn ended(self) {
        let start = Instant::now();
        while !self.0.iter().all(std::thread::JoinHandle::is_finished) {
            assert!(
                start.elapsed() < Duration::from_secs(60),
                "the bus's threads still run after 60 s"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

/// `flight` recorded as a call still running on the bus's broker thread.
fn hold(bus: &KafkaBus, flight: &std::sync::Arc<Flight>) {
    bus.busy.lock().unwrap().push(std::sync::Arc::clone(flight));
}

/// Reads until `count` came, up to 30 s.
async fn read_all(bus: &KafkaBus, count: usize) -> Vec<Received> {
    let start = Instant::now();
    let mut read = Vec::new();
    let mut failed = None;
    while read.len() < count {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "read {} of {count}; the last read failed: {failed:?}",
            read.len()
        );
        read.extend(read_on(bus, 100, &mut failed).await);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    read
}

/// One read as the postman's round makes it: a failed one (refused while a join still places
/// the consumer, B361) waited out and read again later, its error kept in `failed` for the
/// caller's limit to name.
async fn read_on(bus: &KafkaBus, most: usize, failed: &mut Option<String>) -> Vec<Received> {
    bus.read(most).await.unwrap_or_else(|e| {
        *failed = Some(e);
        Vec::new()
    })
}

/// Waits up to 30 s for the broker to confirm `at` as committed: its answer comes with a read.
async fn confirmed(bus: &KafkaBus, at: i64) {
    let start = Instant::now();
    loop {
        let held =
            bus.offsets.lock().unwrap().partitions[&("schedr-orders".to_owned(), 0)].committed;
        if held == Some(at) {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "confirmed {held:?}, not {at}"
        );
        bus.done(&[]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Decision notes 59 and 88: what is published on a name's topic is read back with its
/// headers; a partition's offset is committed only up to the first message not done, so a
/// message some deployment hasn't taken is read again after a restart.
#[tokio::test]
async fn read_back_and_committed_only_up_to_the_first_not_done() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let bus = bus_on(&cluster, "schedr-acme.p");
    assert_eq!(bus.topic("orders.paid"), "schedr-orders");
    bus.listen(
        &BTreeSet::from(["orders.paid".to_owned(), ".x".to_owned()]),
        None,
    )
    .await
    .unwrap();
    for n in 0..3 {
        bus.publish("schedr-orders", "k", &envelope(n))
            .await
            .unwrap();
    }
    let read = read_all(&bus, 3).await;
    assert_eq!(
        read.iter().map(|r| r.envelope.clone()).collect::<Vec<_>>(),
        [envelope(0), envelope(1), envelope(2)]
    );
    assert!(read.iter().all(|r| r.topic == "schedr-orders"));
    let commit_at = |bus: &KafkaBus| {
        bus.offsets.lock().unwrap().partitions[&("schedr-orders".to_owned(), 0)].commit_at()
    };
    bus.done(&[read[1].handle, read[2].handle]).await.unwrap();
    assert_eq!(commit_at(&bus), 0, "the first isn't done");
    bus.done(&[read[0].handle]).await.unwrap();
    assert_eq!(commit_at(&bus), 3, "all three");
    confirmed(&bus, 3).await;
    // The commit reached the cluster: a later reader of the group starts after them.
    let start = Instant::now();
    loop {
        let _ = bus.read(1).await;
        let at = bus
            .consumer()
            .committed(Duration::from_secs(5))
            .ok()
            .and_then(|list| list.find_partition("schedr-orders", 0).map(|p| p.offset()));
        if at == Some(Offset::Offset(3)) {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "committed {at:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Codex's review of M5.4m: an idle look gives what came from memory, without a read's join
/// (a broker call); the round's read joins later, and commits as before.
#[tokio::test]
async fn an_idle_look_gives_what_came_without_the_broker() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let bus = bus_on(&cluster, "schedr-acme.p");
    bus.listen(&BTreeSet::from(["orders.paid".to_owned()]), None)
        .await
        .unwrap();
    bus.publish("schedr-orders", "k", &envelope(0))
        .await
        .unwrap();
    let start = Instant::now();
    let mut came = Vec::new();
    while came.is_empty() {
        assert!(start.elapsed() < Duration::from_secs(30), "nothing came");
        came = bus.received(100);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(came.len(), 1);
    assert_eq!(came[0].envelope, envelope(0));
    assert!(bus.joined.lock().unwrap().is_empty(), "no join from a look");
    let _ = bus.read(100).await.unwrap();
    bus.done(&[came[0].handle]).await.unwrap();
    confirmed(&bus, 1).await;
}

/// A message not done is read again by the group's next reader: at least once.
#[tokio::test]
async fn what_isnt_done_is_read_again_by_the_next_reader() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let listened = BTreeSet::from(["orders.".to_owned()]);
    {
        let bus = bus_on(&cluster, "g");
        bus.listen(&listened, None).await.unwrap();
        for n in 0..2 {
            bus.publish("schedr-orders", "k", &envelope(n))
                .await
                .unwrap();
        }
        let read = read_all(&bus, 2).await;
        bus.done(&[read[0].handle]).await.unwrap();
        // Async commits go out with the next poll.
        let _ = bus.read(0).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        let _ = bus.read(0).await;
    }
    let again = bus_on(&cluster, "g");
    again.listen(&listened, None).await.unwrap();
    let read = read_all(&again, 1).await;
    assert_eq!(read[0].envelope, envelope(1), "only the one not done");
}

/// Decision note 88: what schedr sets itself can't be given.
#[test]
fn its_own_properties_are_refused() {
    for own in OWN_PROPERTIES {
        let properties = BTreeMap::from([
            ("bootstrap.servers".to_owned(), "localhost:1".to_owned()),
            (own.to_owned(), "x".to_owned()),
        ]);
        let refused =
            KafkaBus::new(&properties, "schedr-", "g", Duration::from_secs(1)).unwrap_err();
        assert!(
            refused.contains(&format!("`{own}` is schedr's to set")),
            "{refused}"
        );
    }
    let bad = BTreeMap::from([("no.such.property".to_owned(), "x".to_owned())]);
    let refused = KafkaBus::new(&bad, "schedr-", "g", Duration::from_secs(1)).unwrap_err();
    assert!(refused.contains("no.such.property"), "{refused}");
}

/// A partition commits at its first open offset, else the next to read; an offset handed out
/// twice (read again after a rebalance) stays open until both are done.
#[test]
fn a_partition_commits_at_its_first_open_offset() {
    let mut partition = Partition {
        open: BTreeMap::from([(4, 2), (6, 1)]),
        next: 7,
        committed: Some(4),
    };
    assert_eq!(partition.commit_at(), 4);
    partition.open.remove(&4);
    assert_eq!(partition.commit_at(), 6);
    partition.open.clear();
    assert_eq!(partition.commit_at(), 7);
}

/// agy's review of M5.4e: a commit the broker refuses counts for nothing and is asked again,
/// until confirmed.
#[tokio::test]
async fn a_refused_commit_is_asked_again_until_confirmed() {
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let bus = bus_on(&cluster, "g");
    bus.listen(&BTreeSet::from(["orders.".to_owned()]), None)
        .await
        .unwrap();
    bus.publish("schedr-orders", "k", &envelope(0))
        .await
        .unwrap();
    let read = read_all(&bus, 1).await;
    cluster.request_errors(
        RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 3],
    );
    let refused = bus.done(&[read[0].handle]).await.unwrap_err();
    assert!(
        refused.contains("committing its offsets failed"),
        "{refused}"
    );
    let held = bus.offsets.lock().unwrap().partitions[&("schedr-orders".to_owned(), 0)].committed;
    assert_eq!(held, None, "refused: not counted");
    cluster.clear_request_errors(RDKafkaApiKey::OffsetCommit);
    confirmed(&bus, 1).await;
}

/// agy's review of M5.4e: a name with an empty first segment is never subscribed to (it would
/// be the bare prefix, a reserved channel).
#[tokio::test]
async fn a_name_starting_with_a_dot_is_never_subscribed() {
    let cluster = MockCluster::new(1).unwrap();
    let bus = bus_on(&cluster, "g");
    bus.listen(
        &BTreeSet::from([".x".to_owned(), "orders.paid".to_owned()]),
        None,
    )
    .await
    .unwrap();
    let subscribed = bus.consumer().subscription().unwrap();
    let topics: Vec<String> = subscribed
        .elements()
        .iter()
        .map(|e| e.topic().to_owned())
        .collect();
    assert_eq!(topics, ["schedr-orders"]);
}

/// A bus reading from when its group joins, as in production (`auto.offset.reset` not set).
fn joining_bus(
    cluster: &MockCluster<'_, rdkafka::producer::DefaultProducerContext>,
    group: &str,
) -> TestBus {
    let properties = BTreeMap::from([
        ("bootstrap.servers".to_owned(), cluster.bootstrap_servers()),
        ("session.timeout.ms".to_owned(), "6000".to_owned()),
    ]);
    TestBus::new(KafkaBus::new(&properties, "schedr-", group, Duration::from_secs(10)).unwrap())
}

/// Decision note 92: a new group starts at the log's end and commits it at its first
/// assignment, so one restarted before its first message reads what came meanwhile, never
/// jumping to the end again (Grok's review of M5.4e).
#[tokio::test]
async fn a_group_restarted_before_its_first_message_reads_what_came_meanwhile() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let listened = BTreeSet::from(["orders.".to_owned()]);
    {
        let first = joining_bus(&cluster, "g");
        first.listen(&listened, None).await.unwrap();
        let start = Instant::now();
        let mut failed = None;
        while !first
            .joined
            .lock()
            .unwrap()
            .contains(&("schedr-orders".to_owned(), 0))
        {
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "never joined; the last read failed: {failed:?}"
            );
            let _ = read_on(&first, 10, &mut failed).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    let publisher = joining_bus(&cluster, "publisher");
    for n in 0..2 {
        publisher
            .publish("schedr-orders", "k", &envelope(n))
            .await
            .unwrap();
    }
    let again = joining_bus(&cluster, "g");
    again.listen(&listened, None).await.unwrap();
    let read = read_all(&again, 2).await;
    assert_eq!(
        read.iter().map(|r| r.envelope.clone()).collect::<Vec<_>>(),
        [envelope(0), envelope(1)]
    );
}

/// Grok's second review of M5.4e: a new partition read from before its start was committed
/// (its first join failed, say) commits where it was read from, neither the log's start nor its
/// end, without moving the consumer, so a restart of a group starting at the log's end reads a
/// message not done again (agy's third review: offsets 0, 1 and 2 told apart).
#[tokio::test]
async fn a_partition_read_from_before_its_join_commits_where_it_was_read_from() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let listened = BTreeSet::from(["orders.".to_owned()]);
    let publisher = joining_bus(&cluster, "publisher");
    publisher
        .publish("schedr-orders", "k", &envelope(0))
        .await
        .unwrap();
    {
        let first = joining_bus(&cluster, "g");
        first.listen(&listened, None).await.unwrap();
        let start = Instant::now();
        while first.assigned().is_none() {
            assert!(start.elapsed() < Duration::from_secs(30), "never assigned");
            assert_eq!(first.read_now(10, Renewal::Never).unwrap().len(), 0);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // librdkafka finds the log's end (offset 1) for itself first.
        tokio::time::sleep(Duration::from_secs(1)).await;
        publisher
            .publish("schedr-orders", "k", &envelope(5))
            .await
            .unwrap();
        let mut read = Vec::new();
        while read.is_empty() {
            assert!(start.elapsed() < Duration::from_secs(30), "never read");
            read = first.read_now(10, Renewal::Never).unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(read[0].envelope, envelope(5));
        publisher
            .publish("schedr-orders", "k", &envelope(7))
            .await
            .unwrap();
        joined(&first).await.unwrap();
        // Not moved: the next one read is the one after.
        let next = read_all(&first, 1).await;
        assert_eq!(next[0].envelope, envelope(7));
        // Neither done: held for a deployment that is down when the postman stops.
    }
    let again = joining_bus(&cluster, "g");
    again.listen(&listened, None).await.unwrap();
    let read = read_all(&again, 2).await;
    assert_eq!(read[0].envelope, envelope(5));
}

/// Grok's second review of M5.4e: a commit the bus's timeout gave up on still runs in
/// librdkafka; no other call to the broker starts beside it, and once it ended they go on.
#[tokio::test]
async fn a_commit_given_up_on_is_waited_out_before_another_call() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let properties = BTreeMap::from([
        ("bootstrap.servers".to_owned(), cluster.bootstrap_servers()),
        ("auto.offset.reset".to_owned(), "earliest".to_owned()),
        ("session.timeout.ms".to_owned(), "6000".to_owned()),
    ]);
    let bus = TestBus::new(
        KafkaBus::new(&properties, "schedr-", "g", Duration::from_millis(300)).unwrap(),
    );
    bus.listen(&BTreeSet::from(["orders.".to_owned()]), None)
        .await
        .unwrap();
    joining_bus(&cluster, "publisher")
        .publish("schedr-orders", "k", &envelope(0))
        .await
        .unwrap();
    let read = read_all(&bus, 1).await;
    cluster
        .broker_round_trip_time(1, Duration::from_millis(1500))
        .unwrap();
    let slow = bus.done(&[read[0].handle]).await.unwrap_err();
    assert!(slow.contains("took over"), "{slow}");
    let waits = bus.done(&[]).await.unwrap_err();
    assert!(waits.contains("still waits"), "{waits}");
    cluster.broker_round_trip_time(1, Duration::ZERO).unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    confirmed(&bus, 1).await;
}

/// A bus of group `group` reading from the log's start, its calls to the broker given `timeout`.
fn bus_waiting(
    cluster: &MockCluster<'_, rdkafka::producer::DefaultProducerContext>,
    group: &str,
    timeout: Duration,
) -> TestBus {
    let properties = BTreeMap::from([
        ("bootstrap.servers".to_owned(), cluster.bootstrap_servers()),
        ("auto.offset.reset".to_owned(), "earliest".to_owned()),
        ("session.timeout.ms".to_owned(), "6000".to_owned()),
    ]);
    TestBus::new(KafkaBus::new(&properties, "schedr-", group, timeout).unwrap())
}

/// Reads until the partition is assigned, up to 30 s.
async fn assigned(bus: &KafkaBus) {
    let start = Instant::now();
    while bus.assigned().is_none() {
        assert!(start.elapsed() < Duration::from_secs(30), "never assigned");
        let _ = bus.read_now(10, Renewal::Never);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// What the group has committed on `schedr-orders` 0, as the broker says.
fn broker_committed(
    cluster: &MockCluster<'_, rdkafka::producer::DefaultProducerContext>,
) -> Offset {
    let reader = bus_on(cluster, "g");
    let mut asked = TopicPartitionList::new();
    asked.add_partition("schedr-orders", 0);
    reader
        .consumer()
        .committed_offsets(asked, Duration::from_secs(10))
        .unwrap()
        .elements()[0]
        .offset()
}

/// B328 (DN112): a commit still waiting for the broker delays the next commit, never reading
/// (only a join placing the consumer would); the end of the bus neither commits beside it nor
/// waits longer than the bus's timeout.
#[tokio::test]
async fn reading_goes_on_beside_a_commit_still_running_and_the_end_doesnt_wait() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let bus = bus_waiting(&cluster, "g", Duration::from_millis(300));
    bus.listen(&BTreeSet::from(["orders.".to_owned()]), None)
        .await
        .unwrap();
    joining_bus(&cluster, "publisher")
        .publish("schedr-orders", "k", &envelope(0))
        .await
        .unwrap();
    let read = read_all(&bus, 1).await;
    cluster
        .broker_round_trip_time(1, Duration::from_millis(2500))
        .unwrap();
    let slow = bus.done(&[read[0].handle]).await.unwrap_err();
    assert!(slow.contains("took over"), "{slow}");
    // Reading goes on (nothing new), a commit waits.
    assert_eq!(bus.read(10).await.unwrap().len(), 0);
    let waits = bus.done(&[]).await.unwrap_err();
    assert!(waits.contains("still waits"), "{waits}");
    // Timed: the bus's own drop, its threads waited for apart.
    let (bus, threads) = bus.into_parts();
    let start = Instant::now();
    drop(bus);
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );
    cluster.broker_round_trip_time(1, Duration::ZERO).unwrap();
    threads.ended();
}

/// agy's third review of M5.4e: a join's commit refused for a rebalance is no failure of the
/// bus; nothing joined, it is asked again (B343: the call takes the partition out again).
#[tokio::test]
async fn a_join_refused_for_a_rebalance_is_asked_again() {
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let bus = bus_waiting(&cluster, "g", Duration::from_secs(10));
    bus.listen(&BTreeSet::from(["orders.".to_owned()]), None)
        .await
        .unwrap();
    assigned(&bus).await;
    cluster.request_errors(
        RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_REBALANCE_IN_PROGRESS; 1],
    );
    joined(&bus).await.unwrap();
    assert!(bus.joined.lock().unwrap().is_empty());
    joined(&bus).await.unwrap();
    assert!(
        bus.joined
            .lock()
            .unwrap()
            .contains(&("schedr-orders".to_owned(), 0))
    );
}

/// agy's third review of M5.4e: a partition the broker couldn't say the committed offset of
/// (an error of its own in the answer) is not taken as having none: its offset is kept.
#[tokio::test]
async fn a_partition_whose_offset_the_broker_couldnt_say_keeps_its_offset() {
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let publisher = joining_bus(&cluster, "publisher");
    for n in 0..3 {
        publisher
            .publish("schedr-orders", "k", &envelope(n))
            .await
            .unwrap();
    }
    let mut at_one = TopicPartitionList::new();
    at_one
        .add_partition_offset("schedr-orders", 0, Offset::Offset(1))
        .unwrap();
    let committer = bus_on(&cluster, "g");
    committer
        .consumer()
        .commit(&at_one, CommitMode::Sync)
        .unwrap();
    drop(committer);
    // Version 1's answer carries the error on the partition, none on the whole.
    cluster
        .apiversion(RDKafkaApiKey::OffsetFetch, Some(1), Some(1))
        .unwrap();
    let bus = joining_bus(&cluster, "g");
    bus.listen(&BTreeSet::from(["orders.".to_owned()]), None)
        .await
        .unwrap();
    let start = Instant::now();
    while bus.assigned().is_none() {
        assert!(start.elapsed() < Duration::from_secs(30), "never assigned");
        let _ = bus.read_now(0, Renewal::Never);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    cluster.request_errors(
        RDKafkaApiKey::OffsetFetch,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART; 1],
    );
    joined(&bus).await.unwrap();
    assert!(bus.joined.lock().unwrap().is_empty(), "asked again");
    drop(bus);
    assert_eq!(broker_committed(&cluster), Offset::Offset(1));
}

/// agy's fourth review of M5.4e: a partition read from whose join hasn't committed yet (refused
/// for a rebalance) commits where it was read from when the bus is dropped, so a restart of a
/// group starting at the log's end reads the message held again.
#[tokio::test]
async fn a_partition_read_from_and_not_joined_commits_at_the_end() {
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let publisher = joining_bus(&cluster, "publisher");
    publisher
        .publish("schedr-orders", "k", &envelope(0))
        .await
        .unwrap();
    let bus = joining_bus(&cluster, "g");
    bus.listen(&BTreeSet::from(["orders.".to_owned()]), None)
        .await
        .unwrap();
    let start = Instant::now();
    while bus.assigned().is_none() {
        assert!(start.elapsed() < Duration::from_secs(30), "never assigned");
        assert_eq!(bus.read_now(10, Renewal::Never).unwrap().len(), 0);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // librdkafka finds the log's end (offset 1) for itself first.
    tokio::time::sleep(Duration::from_secs(1)).await;
    publisher
        .publish("schedr-orders", "k", &envelope(5))
        .await
        .unwrap();
    let mut read = Vec::new();
    while read.is_empty() {
        assert!(start.elapsed() < Duration::from_secs(30), "never read");
        read = bus.read_now(10, Renewal::Never).unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    cluster.request_errors(
        RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_REBALANCE_IN_PROGRESS; 1],
    );
    joined(&bus).await.unwrap();
    drop(bus);
    assert_eq!(broker_committed(&cluster), Offset::Offset(1));
}

/// agy's fourth review of M5.4e: dropping the bus waits for a slow broker the bus's timeout at
/// most, leaving its group included.
#[tokio::test]
async fn dropping_the_bus_waits_the_timeout_at_most() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let bus = bus_waiting(&cluster, "g", Duration::from_millis(300));
    bus.listen(&BTreeSet::from(["orders.".to_owned()]), None)
        .await
        .unwrap();
    assigned(&bus).await;
    cluster
        .broker_round_trip_time(1, Duration::from_millis(2500))
        .unwrap();
    // Timed: the bus's own drop, its threads waited for apart.
    let (bus, threads) = bus.into_parts();
    let start = Instant::now();
    drop(bus);
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );
    cluster.broker_round_trip_time(1, Duration::ZERO).unwrap();
    threads.ended();
}

/// agy's fourth review of M5.4e: under the consumer group protocol a rebalance refuses a commit
/// as a stale member epoch: no failure of the bus, asked again.
#[tokio::test]
async fn a_commit_refused_for_a_stale_member_epoch_is_asked_again() {
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let bus = bus_on(&cluster, "g");
    bus.listen(&BTreeSet::from(["orders.".to_owned()]), None)
        .await
        .unwrap();
    joining_bus(&cluster, "publisher")
        .publish("schedr-orders", "k", &envelope(0))
        .await
        .unwrap();
    let read = read_all(&bus, 1).await;
    cluster.request_errors(
        RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_STALE_MEMBER_EPOCH; 1],
    );
    bus.done(&[read[0].handle]).await.unwrap();
    confirmed(&bus, 1).await;
}

#[tokio::test]
async fn a_batch_is_published_together_and_read_back_whole() {
    // A round's messages sent before any is waited for: each accepted, all read back.
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let bus = bus_on(&cluster, "batch");
    bus.listen(&BTreeSet::from(["orders.paid".to_owned()]), None)
        .await
        .unwrap();
    let envelopes: Vec<Envelope> = (0..50).map(envelope).collect();
    let items: Vec<bus::Publish<'_>> = envelopes
        .iter()
        .map(|envelope| bus::Publish {
            topic: "schedr-orders",
            key: "k",
            envelope,
        })
        .collect();
    let answers = bus.publish_many(&items).await;
    assert_eq!(answers.len(), 50);
    assert!(answers.iter().all(Result::is_ok), "{answers:?}");
    assert_eq!(read_all(&bus, 50).await.len(), 50);
}

#[tokio::test]
async fn a_test_reads_on_past_a_read_refused_while_a_join_places_the_consumer() {
    // B361: a read is refused while a call still places the consumer (a join on a loaded
    // runner); the postman's round reads again later, and the tests' reading does the same.
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let bus = bus_on(&cluster, "placing");
    bus.listen(&BTreeSet::from(["orders.paid".to_owned()]), None)
        .await
        .unwrap();
    bus.publish("schedr-orders", "k", &envelope(0))
        .await
        .unwrap();
    let flight = std::sync::Arc::new(Flight::new());
    flight
        .moving
        .store(true, std::sync::atomic::Ordering::Release);
    hold(&bus, &flight);
    assert!(bus.read(10).await.unwrap_err().contains("reading waits"));
    let placing = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(500));
        flight.placed();
    });
    assert_eq!(read_all(&bus, 1).await[0].envelope, envelope(0));
    placing.join().unwrap();
}

#[tokio::test]
async fn a_call_sent_behind_a_join_still_placing_the_consumer_doesnt_let_a_read_beside_it() {
    // B363 (agy's second review of R1.5.2b): the bus kept only the last call sent, so a commit
    // sent while a join still placed the consumer hid it, and a read ran beside its seeks.
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let bus = bus_on(&cluster, "behind");
    let join = std::sync::Arc::new(Flight::new());
    join.moving
        .store(true, std::sync::atomic::Ordering::Release);
    hold(&bus, &join);
    let commit = bus
        .start_on_broker("committing", Consumer::Stays, |_| ())
        .unwrap();
    commit.await.unwrap();
    let refused = bus.read(10).await.unwrap_err();
    // B362: said as what it is, not as a call past its time.
    assert_eq!(refused, "reading waits: a join still places the consumer");
    join.placed();
    assert!(bus.read(10).await.is_ok());
}

#[tokio::test]
async fn a_call_is_refused_behind_an_older_one_past_its_time_though_a_newer_one_isnt() {
    // B363's second half: only the last call was looked at, so a fresh one hid an older one
    // past its time and calls queued behind a silent broker.
    let cluster = MockCluster::new(1).unwrap();
    let bus = bus_waiting(&cluster, "g", Duration::from_millis(300));
    let older = std::sync::Arc::new(Flight::new());
    hold(&bus, &older);
    std::thread::sleep(Duration::from_millis(350));
    hold(&bus, &std::sync::Arc::new(Flight::new()));
    let refused = bus
        .start_on_broker("committing", Consumer::Stays, |_| ())
        .unwrap_err();
    assert_eq!(
        refused,
        "committing waits: a call to the broker sent over 300ms ago still waits for an answer"
    );
    older.done.store(true, std::sync::atomic::Ordering::Release);
    // B363 (agy's third look): two calls unanswered within their time are the most a round has.
    hold(&bus, &std::sync::Arc::new(Flight::new()));
    let refused = bus
        .start_on_broker("committing", Consumer::Stays, |_| ())
        .unwrap_err();
    assert_eq!(
        refused,
        "committing waits: 2 calls to the broker still wait for an answer"
    );
}

#[tokio::test]
async fn finished_calls_are_let_go_as_others_are_sent() {
    let cluster = MockCluster::new(1).unwrap();
    let bus = bus_on(&cluster, "pruned");
    for _ in 0..5 {
        bus.start_on_broker("committing", Consumer::Stays, |_| ())
            .unwrap()
            .await
            .unwrap();
    }
    assert_eq!(bus.busy.lock().unwrap().len(), 1, "only the last kept");
}

#[tokio::test]
async fn an_idle_look_gives_nothing_while_a_join_behind_a_newer_call_places_the_consumer() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let bus = bus_on(&cluster, "look");
    bus.listen(&BTreeSet::from(["orders.paid".to_owned()]), None)
        .await
        .unwrap();
    assigned(&bus).await;
    bus.publish("schedr-orders", "k", &envelope(0))
        .await
        .unwrap();
    let join = std::sync::Arc::new(Flight::new());
    join.moving
        .store(true, std::sync::atomic::Ordering::Release);
    hold(&bus, &join);
    bus.start_on_broker("committing", Consumer::Stays, |_| ())
        .unwrap()
        .await
        .unwrap();
    // The message fetched meanwhile, by librdkafka's own thread.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        bus.received(10).is_empty(),
        "a look beside a join placing the consumer"
    );
    join.placed();
    let start = Instant::now();
    let mut came = Vec::new();
    while came.is_empty() {
        assert!(start.elapsed() < Duration::from_secs(30), "nothing came");
        came = bus.received(10);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(came[0].envelope, envelope(0));
}

#[test]
fn the_closing_commit_is_made_only_with_no_call_running() {
    // agy's look at B363: the end committed beside a call still within its time, though its
    // doc said only with none running.
    let offsets = Offsets {
        partitions: BTreeMap::from([(
            ("schedr-orders".to_owned(), 0),
            Partition {
                open: BTreeMap::new(),
                next: 7,
                committed: Some(4),
            },
        )]),
        ..Offsets::default()
    };
    let done = std::sync::Arc::new(Flight::new());
    done.done.store(true, std::sync::atomic::Ordering::Release);
    let running = std::sync::Arc::new(Flight::new());
    assert!(KafkaBus::closing_commit(Some(&[std::sync::Arc::clone(&done)]), &offsets).is_some());
    assert!(KafkaBus::closing_commit(Some(&[]), &offsets).is_some());
    assert!(KafkaBus::closing_commit(Some(&[done, running]), &offsets).is_none());
    // Not known what runs: nothing committed.
    assert!(KafkaBus::closing_commit(None, &offsets).is_none());
}

#[tokio::test]
async fn a_batch_keeps_its_order_when_the_producers_queue_is_full() {
    // Codex's review of the batching: each send retrying a full queue on its own put later
    // messages of one key before earlier ones; they are queued in order, one waiting for room.
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let bus = bus_with(
        &cluster,
        "order",
        &[("queue.buffering.max.messages", "1")],
        Duration::from_secs(10),
    );
    bus.listen(&BTreeSet::from(["orders.paid".to_owned()]), None)
        .await
        .unwrap();
    let envelopes: Vec<Envelope> = (0..50).map(envelope).collect();
    let items: Vec<bus::Publish<'_>> = envelopes
        .iter()
        .map(|envelope| bus::Publish {
            topic: "schedr-orders",
            key: "k",
            envelope,
        })
        .collect();
    let answers = bus.publish_many(&items).await;
    assert!(answers.iter().all(Result::is_ok), "{answers:?}");
    let read: Vec<u8> = read_all(&bus, 50)
        .await
        .iter()
        .map(|r| r.envelope.payload[0] - b'0')
        .collect();
    assert_eq!(read, (0..50).collect::<Vec<u8>>(), "in the order given");
}

#[tokio::test]
async fn a_batch_answers_within_one_timeout_when_the_broker_goes() {
    // Codex's review of the batching: a message waiting for room in the producer's queue
    // started its own delivery wait, so a batch took longer than one timeout; one deadline.
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    cluster
        .broker_round_trip_time(1, Duration::from_secs(2))
        .unwrap();
    let bus = bus_with(
        &cluster,
        "deadline",
        &[("queue.buffering.max.messages", "1")],
        Duration::from_secs(3),
    );
    let envelopes: Vec<Envelope> = (0..2).map(envelope).collect();
    let items: Vec<bus::Publish<'_>> = envelopes
        .iter()
        .map(|envelope| bus::Publish {
            topic: "schedr-orders",
            key: "k",
            envelope,
        })
        .collect();
    let start = Instant::now();
    let (answers, ()) = tokio::join!(bus.publish_many(&items), async {
        tokio::time::sleep(Duration::from_millis(2400)).await;
        cluster.broker_down(1).unwrap();
    });
    let took = start.elapsed();
    assert_eq!(answers.len(), 2, "{answers:?}");
    assert!(
        took < Duration::from_millis(3500),
        "{took:?} for a 3 s timeout: {answers:?}"
    );
}

/// B328: a commit the broker never answers wedged the postman's stop: its runtime, dropped,
/// joined the blocking thread the commit ran on. Broker calls run on the bus's own thread,
/// which nothing joins: the runtime and the bus end within the bus's timeout.
#[test]
fn a_commit_never_answered_doesnt_hold_the_runtime_or_the_bus_at_the_end() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let bus = runtime.block_on(async {
        let bus = bus_waiting(&cluster, "g", Duration::from_millis(300));
        bus.listen(&BTreeSet::from(["orders.".to_owned()]), None)
            .await
            .unwrap();
        joining_bus(&cluster, "publisher")
            .publish("schedr-orders", "k", &envelope(0))
            .await
            .unwrap();
        let read = read_all(&bus, 1).await;
        // An answer that never comes within the test: the commit waits on.
        cluster
            .broker_round_trip_time(1, Duration::from_secs(3600))
            .unwrap();
        let slow = bus.done(&[read[0].handle]).await.unwrap_err();
        assert!(slow.contains("took over"), "{slow}");
        bus
    });
    // Timed: the bus's own drop, its threads waited for apart.
    let (bus, threads) = bus.into_parts();
    let start = Instant::now();
    drop(bus);
    drop(runtime);
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "{:?}",
        start.elapsed()
    );
    cluster.broker_round_trip_time(1, Duration::ZERO).unwrap();
    threads.ended();
}

/// B337: a read drains what the driver queued, its errors with it, not stopping at the first:
/// after an outage that queued errors, one read gives what came once the broker was back. Ended
/// at each error, reads waited out by the postman fell ever further behind, and the rebalance
/// queued after them never ran. The read waits until the broker serves the message again (a
/// reader of another group reads it) and the bus holds its partition, not a fixed 3 s: how
/// soon fetching resumes after the outage is the runner's (CI had read nothing yet). Its group
/// session outlives the outage: one lapsed (CI's slower runner, past 6 s) rejoins only through
/// polls, which only a read makes, and nothing would be fetched behind the errors meanwhile.
#[tokio::test]
async fn a_read_drains_the_errors_an_outage_queued() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let bus = bus_with(
        &cluster,
        "schedr-acme.p",
        &[("session.timeout.ms", "45000")],
        Duration::from_secs(10),
    );
    bus.listen(&BTreeSet::from(["orders.paid".to_owned()]), None)
        .await
        .unwrap();
    bus.publish("schedr-orders", "k", &envelope(0))
        .await
        .unwrap();
    let first = read_all(&bus, 1).await;
    bus.done(&[first[0].handle]).await.unwrap();
    cluster.broker_down(1).unwrap();
    tokio::time::sleep(Duration::from_secs(4)).await;
    cluster.broker_up(1).unwrap();
    bus.publish("schedr-orders", "k", &envelope(1))
        .await
        .unwrap();
    // Served again: another group's reader gets it (from the log's start).
    let witness = bus_waiting(&cluster, "witness", Duration::from_secs(10));
    witness
        .listen(&BTreeSet::from(["orders.".to_owned()]), None)
        .await
        .unwrap();
    let seen = read_all(&witness, 2).await;
    assert!(seen.iter().any(|r| r.envelope == envelope(1)));
    let start = Instant::now();
    while bus.assigned().is_none() {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "never assigned again"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // The bus's own fetch: librdkafka fetches ahead on its thread, without a read.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let read = bus.read(100).await;
    if matches!(&read, Ok(read) if read.iter().any(|r| r.envelope == envelope(1))) {
        return;
    }
    // B344: missed on CI's runner only. Read on and say what happened, so the failure tells a
    // late fetch from a consumer that never recovers.
    let mut timeline = vec![format!(
        "first read: {:?}, assigned {:?}, position {:?}",
        read.map(|r| r.len()),
        bus.assigned().map(|a| a.count()),
        bus.consumer().position().ok().map(|p| format!(
            "{:?}",
            p.elements()
                .iter()
                .map(|e| (e.partition(), e.offset()))
                .collect::<Vec<_>>()
        )),
    )];
    let start = Instant::now();
    let mut came = None;
    while start.elapsed() < Duration::from_secs(30) {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let read = bus.read(100).await;
        let got = matches!(&read, Ok(read) if read.iter().any(|r| r.envelope == envelope(1)));
        timeline.push(format!(
            "{:.1} s: {:?}, assigned {:?}, position {:?}",
            start.elapsed().as_secs_f64(),
            read.map(|r| r.len()),
            bus.assigned().map(|a| a.count()),
            bus.consumer().position().ok().map(|p| format!(
                "{:?}",
                p.elements()
                    .iter()
                    .map(|e| (e.partition(), e.offset()))
                    .collect::<Vec<_>>()
            )),
        ));
        if got {
            came = Some(start.elapsed());
            break;
        }
    }
    panic!(
        "one read after the outage missed the message; it came {}:\n{}",
        came.map_or_else(
            || "never within 30 s".to_owned(),
            |t| format!("{:.1} s later", t.as_secs_f64())
        ),
        timeline.join("\n")
    );
}

/// B337 (A): after every broker was away, the bus makes its clients anew, once its interval
/// since the last renewal passed (librdkafka ignores a topic recreated with a lower leader
/// epoch for as long as a client lives), and the new ones read what came.
#[tokio::test]
async fn after_an_outage_its_clients_are_made_anew_and_read_on() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let mut bus = bus_on(&cluster, "schedr-acme.p");
    bus.listen(&BTreeSet::from(["orders.paid".to_owned()]), None)
        .await
        .unwrap();
    bus.publish("schedr-orders", "k", &envelope(0))
        .await
        .unwrap();
    let first = read_all(&bus, 1).await;
    bus.done(&[first[0].handle]).await.unwrap();
    bus.stall_from_now(Duration::from_secs(1));
    let before = held(&bus);
    cluster.broker_down(1).unwrap();
    tokio::time::sleep(Duration::from_secs(4)).await;
    let _ = bus.read(100).await;
    assert!(
        bus.stale.load(std::sync::atomic::Ordering::Acquire),
        "marked stale"
    );
    assert!(
        !renewed_since(&before, &bus),
        "the outage seen by the old consumer"
    );
    cluster.broker_up(1).unwrap();
    bus.publish("schedr-orders", "k", &envelope(1))
        .await
        .unwrap();
    let _ = bus.read(100).await;
    assert!(renewed_since(&before, &bus), "a new consumer");
    // Renewed: reading on with a long stall, so the new consumer isn't replaced again before
    // the mock broker assigns it (B358).
    bus.stall_from_now(Duration::from_mins(10));
    let read = read_all(&bus, 1).await;
    assert!(read.iter().any(|r| r.envelope == envelope(1)));
    assert!(!bus.stale.load(std::sync::atomic::Ordering::Acquire));
}

/// Decision note 122: a bus that read nothing for its stall interval makes its clients anew,
/// and they read on; reading again doesn't renew them.
#[tokio::test]
async fn a_bus_reading_nothing_for_a_while_makes_its_clients_anew_and_reads_on() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let mut bus = bus_on(&cluster, "schedr-acme.p");
    bus.listen(&BTreeSet::from(["orders.paid".to_owned()]), None)
        .await
        .unwrap();
    bus.publish("schedr-orders", "k", &envelope(0))
        .await
        .unwrap();
    let first = read_all(&bus, 1).await;
    bus.done(&[first[0].handle]).await.unwrap();
    bus.stall_from_now(Duration::from_millis(300));
    let before = held(&bus);
    // Reading: not renewed, however long it reads.
    let _ = bus.read(100).await;
    assert!(!renewed_since(&before, &bus), "it just read");
    tokio::time::sleep(Duration::from_millis(400)).await;
    let _ = bus.read(100).await;
    assert!(
        renewed_since(&before, &bus),
        "nothing read for its interval: new clients"
    );
    closed(&bus, &before).await;
    // Renewed: reading on with a long stall, so the new consumer isn't replaced again before
    // the mock broker assigns it (B358).
    bus.stall_from_now(Duration::from_mins(10));
    bus.publish("schedr-orders", "k", &envelope(1))
        .await
        .unwrap();
    let read = read_all(&bus, 1).await;
    assert!(
        read.iter().any(|r| r.envelope == envelope(1)),
        "the new ones read on"
    );
}

/// Decision note 122: each renewal that read nothing since doubles the wait, to an hour; a
/// message read brings it back; time paused (the bus full) isn't counted.
#[test]
fn the_wait_doubles_while_quiet_and_comes_back_when_reading() {
    let stall = Duration::from_mins(10);
    let start = std::time::Instant::now();
    let mut watch = Watch::new(start, stall);
    assert!(!watch.due(start + Duration::from_mins(2), false, stall));
    assert!(watch.due(start + stall, false, stall));
    watch.renewed(start + stall, stall);
    assert!(
        !watch.due(start + stall * 2, false, stall),
        "twice as long now"
    );
    assert!(watch.due(start + stall * 3, false, stall));
    for _ in 0..10 {
        watch.renewed(start, stall);
    }
    assert_eq!(watch.wait, Duration::from_hours(1));
    watch.read = true;
    assert!(!watch.due(start, false, stall));
    assert_eq!(watch.wait, stall, "back once a message came");
    watch.pause(true, start);
    assert!(
        !watch.due(start + Duration::from_hours(2), false, stall),
        "paused"
    );
    watch.pause(false, start + Duration::from_hours(2));
    assert!(!watch.due(
        start + Duration::from_hours(2) + Duration::from_mins(1),
        false,
        stall
    ));
}

/// B337 (A): every broker away makes the clients stale: renewed once the interval since the
/// last renewal passed, without waiting for anything to read nothing.
#[test]
fn a_stale_bus_is_renewed_once_its_interval_since_the_last_passed() {
    let stall = Duration::from_mins(10);
    let start = std::time::Instant::now();
    let mut watch = Watch::new(start, stall);
    watch.wait = Duration::from_hours(1);
    assert!(!watch.due(start + Duration::from_mins(1), true, stall));
    assert!(watch.due(start + stall, true, stall));
}

/// Decision notes 112 and 122: renewing never waits for the broker: with every broker away,
/// a read making new clients of a consumer in its group returns at once, the old consumer
/// closed after it, on its own thread (Codex's fourth Kafka round: no reference kept by the
/// test, which kept it open through the read).
#[tokio::test]
async fn a_renewal_with_the_broker_away_doesnt_wait() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let mut bus = bus_on(&cluster, "schedr-acme.p");
    bus.listen(&BTreeSet::from(["orders.paid".to_owned()]), None)
        .await
        .unwrap();
    bus.publish("schedr-orders", "k", &envelope(0))
        .await
        .unwrap();
    let first = read_all(&bus, 1).await;
    bus.done(&[first[0].handle]).await.unwrap();
    bus.stall_from_now(Duration::from_millis(500));
    assert!(bus.assigned().is_some(), "in its group");
    // The message read starts its quiet time again.
    let _ = bus.read(100).await;
    let before = held(&bus);
    cluster.broker_down(1).unwrap();
    tokio::time::sleep(Duration::from_millis(600)).await;
    let start = Instant::now();
    let _ = bus.read(100).await;
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "{:?}",
        start.elapsed()
    );
    assert!(renewed_since(&before, &bus), "renewed");
    closed(&bus, &before).await;
}

/// A weak hold on `bus`'s consumer: telling it apart from the next one without keeping it open.
fn held(bus: &KafkaBus) -> std::sync::Weak<BaseConsumer<Tracking>> {
    std::sync::Arc::downgrade(&bus.consumer())
}

/// Whether `bus`'s consumer is no longer the one `before` holds.
fn renewed_since(before: &std::sync::Weak<BaseConsumer<Tracking>>, bus: &KafkaBus) -> bool {
    !std::sync::Weak::ptr_eq(before, &std::sync::Arc::downgrade(&bus.consumer()))
}

/// Waits until the consumer `before` holds is closed: gone, and its closing ended, as a job
/// queued behind it on `bus`'s closing thread runs only then (Codex's fifth Kafka round: its
/// last reference goes before its destructor ends).
async fn closed(bus: &KafkaBus, before: &std::sync::Weak<BaseConsumer<Tracking>>) {
    let (done, ended) = std::sync::mpsc::channel();
    bus.closer
        .send(Box::new(move || {
            let _ = done.send(());
        }))
        .unwrap();
    let start = Instant::now();
    while ended.try_recv().is_err() {
        assert!(start.elapsed() < Duration::from_secs(60), "never closed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(before.strong_count(), 0, "gone");
}

/// Codex's review of DN122: every broker away renews whatever else is read (a topic flowing
/// doesn't mean every one does), not while paused.
#[test]
fn an_outage_renews_though_messages_are_read() {
    let stall = Duration::from_mins(10);
    let start = std::time::Instant::now();
    let mut watch = Watch::new(start, stall);
    watch.read = true;
    assert!(watch.due(start + stall, true, stall));
    watch.paused = true;
    assert!(!watch.due(start + stall, true, stall), "paused");
}

/// Codex's review of DN122: a pause doesn't outlive the partitions: room again with none
/// assigned clears it, so a bus that lost its group is still renewed.
#[tokio::test]
async fn a_pause_ends_with_room_though_no_partition_is_assigned() {
    let cluster = MockCluster::new(1).unwrap();
    let bus = bus_on(&cluster, "schedr-acme.p");
    let _ = bus.read_now(0, Renewal::Never);
    assert!(bus.watch.lock().unwrap().paused);
    let _ = bus.read_now(100, Renewal::Never);
    assert!(!bus.watch.lock().unwrap().paused);
}

/// B343 (option C, the user, 2026-12-10): a renewal doesn't wait for a partition's start to
/// be committed: that commit goes through the client it replaces, perhaps stuck (B337).
#[tokio::test]
async fn a_renewal_doesnt_wait_for_a_partitions_start_to_be_committed() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let mut bus = bus_on(&cluster, "schedr-acme.p");
    bus.listen(&BTreeSet::from(["orders.paid".to_owned()]), None)
        .await
        .unwrap();
    bus.publish("schedr-orders", "k", &envelope(0))
        .await
        .unwrap();
    let first = read_all(&bus, 1).await;
    bus.done(&[first[0].handle]).await.unwrap();
    bus.stall_from_now(Duration::from_millis(100));
    // The message read starts its quiet time again.
    let _ = bus.read(100).await;
    bus.joined.lock().unwrap().clear();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let before = held(&bus);
    bus.renew(std::time::Instant::now()).unwrap();
    assert!(renewed_since(&before, &bus), "renewed");
}

/// Codex's fourth Kafka round: a full read never renews, though a renewal is due after an
/// outage: its pause is told before the renewal is weighed, not after (the last read's
/// room was used).
#[tokio::test]
async fn a_full_read_never_renews() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let mut bus = bus_on(&cluster, "schedr-acme.p");
    bus.listen(&BTreeSet::from(["orders.paid".to_owned()]), None)
        .await
        .unwrap();
    bus.publish("schedr-orders", "k", &envelope(0))
        .await
        .unwrap();
    let first = read_all(&bus, 1).await;
    bus.done(&[first[0].handle]).await.unwrap();
    bus.stall_from_now(Duration::from_millis(100));
    assert!(!bus.watch.lock().unwrap().paused, "room at the last read");
    bus.stale.store(true, std::sync::atomic::Ordering::Release);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let before = held(&bus);
    let _ = bus.read(0).await;
    assert!(!renewed_since(&before, &bus), "full: not renewed");
    let _ = bus.read(100).await;
    assert!(renewed_since(&before, &bus), "room again: renewed");
}

/// Starts `bus`'s join and waits until the broker's thread ran it (B343: a read starts it and
/// waits for nothing).
async fn joined(bus: &KafkaBus) -> Result<(), String> {
    let start = Instant::now();
    bus.join()?;
    while bus.behind_a_call()? {
        assert!(start.elapsed() < Duration::from_secs(30), "no answer");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

/// Codex's fifth Kafka round: a join whose call fails at once is joined again later: marked
/// joined before its call is sent, never after the call took it out.
#[tokio::test]
async fn a_join_failing_at_once_is_tried_again() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let mut bus = bus_waiting(&cluster, "g", Duration::from_secs(10));
    bus.listen(&BTreeSet::from(["orders.".to_owned()]), None)
        .await
        .unwrap();
    assigned(&bus).await;
    joined(&bus).await.unwrap();
    // No time for any call: each join fails at once.
    bus.timeout = Duration::ZERO;
    let key = ("schedr-orders".to_owned(), 0);
    for attempt in 0..300 {
        bus.joined.lock().unwrap().clear();
        joined(&bus).await.unwrap();
        assert!(
            !bus.joined.lock().unwrap().contains(&key),
            "attempt {attempt}: a failed join left joined"
        );
    }
}

/// B343: a read never waits for its join's broker answer: with the broker answering slowly, a
/// read starting one returns at once, a later one collecting it.
#[tokio::test]
async fn a_read_never_waits_for_a_join() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let bus = bus_on(&cluster, "schedr-acme.p");
    bus.listen(&BTreeSet::from(["orders.paid".to_owned()]), None)
        .await
        .unwrap();
    bus.publish("schedr-orders", "k", &envelope(0))
        .await
        .unwrap();
    let _ = read_all(&bus, 1).await;
    bus.joined.lock().unwrap().clear();
    cluster
        .broker_round_trip_time(1, Duration::from_secs(3))
        .unwrap();
    let start = Instant::now();
    let _ = bus.read(100).await;
    assert!(
        start.elapsed() < Duration::from_millis(1500),
        "{:?}",
        start.elapsed()
    );
    assert!(
        bus.joined
            .lock()
            .unwrap()
            .contains(&("schedr-orders".to_owned(), 0)),
        "started beside the read, joined once started"
    );
}

/// B344: librdkafka queues events of its own (statistics, logs, rebalances) beside messages and
/// errors, and rust-rdkafka answers a zero-timeout poll that consumed one with `None`, as it
/// answers an empty queue. A read stopping at the first `None` left what came behind such an
/// event queued: a message unread, an outage's `AllBrokersDown` unseen (so never `stale`).
/// Statistics every 50 ms put one in front of nearly every fetch.
#[tokio::test]
async fn a_read_gets_past_librdkafkas_own_events() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("schedr-orders", 1, 1).unwrap();
    let bus = bus_with(
        &cluster,
        "schedr-acme.p",
        &[("statistics.interval.ms", "50")],
        Duration::from_secs(10),
    );
    bus.listen(&BTreeSet::from(["orders.paid".to_owned()]), None)
        .await
        .unwrap();
    assigned(&bus).await;
    for n in 0..5 {
        bus.publish("schedr-orders", "k", &envelope(n))
            .await
            .unwrap();
        // Fetched by librdkafka's own thread when it gets to it, statistics queued in front of
        // nearly every fetch: a read stopping at the first event (B344) never reaches it, read
        // as often as it is (B367: a loaded machine's fetch took over the 500 ms once given).
        let start = Instant::now();
        loop {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let read = bus.read(100).await.unwrap();
            bus.done(&read.iter().map(|r| r.handle).collect::<Vec<_>>())
                .await
                .unwrap();
            if read.iter().any(|r| r.envelope == envelope(n)) {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "message {n}, published, never read: {} read last",
                read.len()
            );
        }
    }
    // An outage: the one read after it sees the error, behind the statistics, and marks stale.
    cluster.broker_down(1).unwrap();
    tokio::time::sleep(Duration::from_secs(4)).await;
    let _ = bus.read(100).await;
    assert!(
        bus.stale.load(std::sync::atomic::Ordering::Acquire),
        "every broker away, not marked stale"
    );
    cluster.broker_up(1).unwrap();
}

/// B357: every level of librdkafka's log goes through tracing and counts as an event served,
/// whichever levels a run's broker happens to log.
#[test]
fn every_librdkafka_log_level_is_logged_and_counted() {
    use rdkafka::ClientContext;
    use rdkafka::config::RDKafkaLogLevel as Level;
    let tracking = Tracking::default();
    for level in [
        Level::Emerg,
        Level::Alert,
        Level::Critical,
        Level::Error,
        Level::Warning,
        Level::Notice,
        Level::Info,
        Level::Debug,
    ] {
        let before = SERVED.with(std::cell::Cell::get);
        tracking.log(level, "TEST", "a line");
        assert_eq!(SERVED.with(std::cell::Cell::get), before + 1, "{level:?}");
    }
}
