use std::time::Instant;

use pretty_assertions::assert_eq;
use rdkafka::mocking::MockCluster;

use super::*;

/// A bus on `cluster`, reading what was published before it was assigned too.
fn bus_on(
    cluster: &MockCluster<'_, rdkafka::producer::DefaultProducerContext>,
    group: &str,
) -> KafkaBus {
    bus_with(cluster, group, &[], Duration::from_secs(10))
}

/// [`bus_on`] with `more` properties and its calls' `timeout`.
fn bus_with(
    cluster: &MockCluster<'_, rdkafka::producer::DefaultProducerContext>,
    group: &str,
    more: &[(&str, &str)],
    timeout: Duration,
) -> KafkaBus {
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
    KafkaBus::new(&properties, "schedr-", group, timeout).unwrap()
}

fn envelope(n: u8) -> Envelope {
    Envelope {
        payload: vec![b'0' + n],
        federation: Some("acme".to_owned()),
        sender: Some("eu".to_owned()),
        ..Envelope::default()
    }
}

/// Reads until `count` came, up to 30 s.
async fn read_all(bus: &KafkaBus, count: usize) -> Vec<Received> {
    let start = Instant::now();
    let mut read = Vec::new();
    while read.len() < count {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "read {} of {count}",
            read.len()
        );
        read.extend(bus.read(100).await.unwrap());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    read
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
) -> KafkaBus {
    let properties = BTreeMap::from([
        ("bootstrap.servers".to_owned(), cluster.bootstrap_servers()),
        ("session.timeout.ms".to_owned(), "6000".to_owned()),
    ]);
    KafkaBus::new(&properties, "schedr-", group, Duration::from_secs(10)).unwrap()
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
        while !first
            .joined
            .lock()
            .unwrap()
            .contains(&("schedr-orders".to_owned(), 0))
        {
            assert!(start.elapsed() < Duration::from_secs(30), "never joined");
            let _ = first.read(10).await.unwrap();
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
            assert_eq!(first.read_now(10).unwrap().len(), 0);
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
            read = first.read_now(10).unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(read[0].envelope, envelope(5));
        publisher
            .publish("schedr-orders", "k", &envelope(7))
            .await
            .unwrap();
        first.join().await.unwrap();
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
    let bus = KafkaBus::new(&properties, "schedr-", "g", Duration::from_millis(300)).unwrap();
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
) -> KafkaBus {
    let properties = BTreeMap::from([
        ("bootstrap.servers".to_owned(), cluster.bootstrap_servers()),
        ("auto.offset.reset".to_owned(), "earliest".to_owned()),
        ("session.timeout.ms".to_owned(), "6000".to_owned()),
    ]);
    KafkaBus::new(&properties, "schedr-", group, timeout).unwrap()
}

/// Reads until the partition is assigned, up to 30 s.
async fn assigned(bus: &KafkaBus) {
    let start = Instant::now();
    while bus.assigned().is_none() {
        assert!(start.elapsed() < Duration::from_secs(30), "never assigned");
        let _ = bus.read_now(10);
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

/// agy's third review of M5.4e: reading waits out a call to the broker still running (a join
/// may yet move the consumer), and the end of the bus neither commits beside it nor waits longer
/// than the bus's timeout.
#[tokio::test]
async fn reading_and_the_end_wait_out_a_call_still_running() {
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
    let waits = bus.read(10).await.unwrap_err();
    assert!(waits.contains("still waits"), "{waits}");
    let start = Instant::now();
    drop(bus);
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );
    cluster.broker_round_trip_time(1, Duration::ZERO).unwrap();
}

/// agy's third review of M5.4e: a join's commit refused for a rebalance is no failure of the
/// bus; nothing joined, it is asked again.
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
    bus.join().await.unwrap();
    assert!(bus.joined.lock().unwrap().is_empty());
    bus.join().await.unwrap();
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
async fn a_partition_whose_offset_the_broker_couldnt_say_is_not_joined() {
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
        let _ = bus.read_now(0);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    cluster.request_errors(
        RDKafkaApiKey::OffsetFetch,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART; 1],
    );
    bus.join().await.unwrap();
    assert!(bus.joined.lock().unwrap().is_empty());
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
        assert_eq!(bus.read_now(10).unwrap().len(), 0);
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
        read = bus.read_now(10).unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    cluster.request_errors(
        RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_REBALANCE_IN_PROGRESS; 1],
    );
    bus.join().await.unwrap();
    assert!(bus.joined.lock().unwrap().is_empty());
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
    let start = Instant::now();
    drop(bus);
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );
    cluster.broker_round_trip_time(1, Duration::ZERO).unwrap();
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
