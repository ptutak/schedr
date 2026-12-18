//! The RabbitMQ bus against a real broker (`SCHEDR_TEST_RABBITMQ`, an `amqp://user@host:port/vhost`
//! URL, and `SCHEDR_TEST_RABBITMQ_PASSWORD_FILE`; `make test-integration` starts one).
#![allow(clippy::unwrap_used)] // a test unwraps freely (clippy.toml allows it in unit tests)
#![cfg(feature = "rabbitmq")]

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use lapin::options::QueueDeleteOptions;
use lapin::uri::AMQPUri;
use lapin::{Connection, ConnectionProperties};
use schedr_postman::bus::{Bus as _, Envelope};
use schedr_postman::rabbitmq::RabbitBus;

/// The test broker's URL and its user's password.
fn broker() -> (String, String) {
    let url = std::env::var("SCHEDR_TEST_RABBITMQ").expect(
        "SCHEDR_TEST_RABBITMQ: a RabbitMQ broker's amqp:// URL (`make test-integration` starts one)",
    );
    let file = std::env::var("SCHEDR_TEST_RABBITMQ_PASSWORD_FILE")
        .expect("SCHEDR_TEST_RABBITMQ_PASSWORD_FILE: its user's password in a file");
    let password = std::fs::read_to_string(file).unwrap().trim().to_owned();
    (url, password)
}

/// The limit on each call to the broker in the tests binding many keys (B345): one bind is far
/// within it (some 2 ms on CI, 0.4 ms on a fast machine), all of them beyond (some 12 s and 2 s).
const CALL_LIMIT: Duration = Duration::from_millis(1500);

/// How many keys those tests listen to.
const KEYS: usize = 6000;

/// The keys those tests listen to.
fn many_names() -> BTreeSet<String> {
    (0..KEYS).map(|i| format!("orders.k{i}")).collect()
}

/// `listen` to `names` on a bus not connected yet, in one attempt: it connects and binds every
/// key once, without failing and connecting again. How long it took, at least one call's limit:
/// a limit on the whole binding would have failed it.
async fn listen_in_one_attempt(bus: &RabbitBus, names: &BTreeSet<String>) -> Duration {
    let start = Instant::now();
    let listened = bus.listen(names, None).await;
    let took = start.elapsed();
    if let Err(e) = listened {
        panic!("listening to {KEYS} keys failed after {took:?}, so it would connect again: {e}");
    }
    assert!(
        took >= CALL_LIMIT,
        "binding {KEYS} keys took {took:?}, within one call's limit ({CALL_LIMIT:?})"
    );
    took
}

/// A name of this run's own, so runs sharing a broker don't meet.
fn unique(what: &str) -> String {
    format!("{what}-{}", uuid::Uuid::now_v7().simple())
}

/// The M5.5e chaos run over RabbitMQ (19 of 100 Parcels never taken): a broker restarted without
/// its data (the demo's, the queue not durable on disk) comes back with a fresh queue and no
/// bindings. The postman connecting again declares its queue but bound nothing: it took its
/// bindings for made, from the connection before, and read nothing more until restarted. Every
/// new connection binds what it listens to again. Here the queue is deleted from another
/// connection, as such a restart leaves it.
#[tokio::test]
async fn a_queue_the_broker_lost_is_bound_again_on_the_next_connection() {
    let (url, password) = broker();
    let prefix = format!("{}-", unique("t"));
    let queue = unique("q");
    let bus = RabbitBus::new(
        &url,
        Some(password.clone()),
        &prefix,
        &queue,
        10,
        Duration::from_secs(5),
    )
    .unwrap();
    bus.listen(&BTreeSet::from(["orders.paid".to_owned()]), None)
        .await
        .unwrap();
    // The broker loses the queue.
    let mut uri: AMQPUri = url.parse().unwrap();
    uri.authority.userinfo.password = password;
    let other = Connection::connect_uri(uri, ConnectionProperties::default())
        .await
        .unwrap();
    other
        .create_channel()
        .await
        .unwrap()
        .queue_delete(queue.as_str().into(), QueueDeleteOptions::default())
        .await
        .unwrap();
    // Read until it noticed (its consumer cancelled) and connected again.
    let start = Instant::now();
    let mut noticed = false;
    while !noticed {
        assert!(start.elapsed() < Duration::from_secs(30), "never noticed");
        noticed = bus.read(10).await.is_err();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let envelope = Envelope {
        payload: b"after".to_vec(),
        ..Envelope::default()
    };
    // The first publish connects again, declaring the queue anew.
    let topic = bus.topic("orders.paid");
    let start = Instant::now();
    loop {
        assert!(start.elapsed() < Duration::from_secs(30), "never published");
        if bus.read(10).await.is_ok() && bus.publish(&topic, "k", &envelope).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let start = Instant::now();
    loop {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "published after the queue was lost, never read: its queue isn't bound again"
        );
        let read = bus.read(10).await.unwrap_or_default();
        if read.iter().any(|r| r.envelope.payload == b"after") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let cleanup = other.create_channel().await.unwrap();
    let _ = cleanup
        .queue_delete(queue.as_str().into(), QueueDeleteOptions::default())
        .await;
}

/// B345: connecting bound every key one after another under one timeout, so a postman listening
/// to more names than it could bind in that time never connected, each attempt starting over.
/// Each call to the broker waits the timeout now, not the whole: 6000 keys, each bind answered
/// well within the limit, all of them not.
#[tokio::test]
async fn binding_more_keys_than_fit_in_one_timeout_still_connects() {
    let (url, password) = broker();
    let prefix = format!("{}-", unique("t"));
    let queue = unique("q");
    let bus = RabbitBus::new(
        &url,
        Some(password.clone()),
        &prefix,
        &queue,
        10,
        CALL_LIMIT,
    )
    .unwrap();
    let names = many_names();
    let took = listen_in_one_attempt(&bus, &names).await;
    // The queue lost, as a broker restarted without its data leaves it: the next connection
    // binds all of them again.
    let mut uri: AMQPUri = url.parse().unwrap();
    uri.authority.userinfo.password = password;
    let other = Connection::connect_uri(uri, ConnectionProperties::default())
        .await
        .unwrap();
    other
        .create_channel()
        .await
        .unwrap()
        .queue_delete(queue.as_str().into(), QueueDeleteOptions::default())
        .await
        .unwrap();
    let start = Instant::now();
    while bus.read(10).await.is_ok() {
        assert!(start.elapsed() < Duration::from_secs(30), "never noticed");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let envelope = Envelope {
        payload: b"last".to_vec(),
        ..Envelope::default()
    };
    let topic = bus.topic("orders.k999");
    let start = Instant::now();
    loop {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "never connected again (binding {KEYS} keys took {took:?} the first time)"
        );
        if bus.read(10).await.is_ok() && bus.publish(&topic, "k", &envelope).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let start = Instant::now();
    loop {
        assert!(start.elapsed() < Duration::from_secs(10), "never read");
        let read = bus.read(10).await.unwrap_or_default();
        if read.iter().any(|r| r.envelope.payload == b"last") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let cleanup = other.create_channel().await.unwrap();
    let _ = cleanup
        .queue_delete(queue.as_str().into(), QueueDeleteOptions::default())
        .await;
}

/// Codex's review of M5.5b: a publish connecting again started its confirms' time before
/// connecting, and binding many keys used it up: the confirm "never came", the new connection
/// was dropped, and the next publish connected again, the same way, for ever. The confirms'
/// time starts once connected.
#[tokio::test]
async fn a_publish_connecting_again_has_its_confirms_time_after_connecting() {
    let (url, password) = broker();
    let prefix = format!("{}-", unique("t"));
    let queue = unique("q");
    let bus = RabbitBus::new(
        &url,
        Some(password.clone()),
        &prefix,
        &queue,
        10,
        CALL_LIMIT,
    )
    .unwrap();
    let names = many_names();
    listen_in_one_attempt(&bus, &names).await;
    let mut uri: AMQPUri = url.parse().unwrap();
    uri.authority.userinfo.password = password;
    let other = Connection::connect_uri(uri, ConnectionProperties::default())
        .await
        .unwrap();
    other
        .create_channel()
        .await
        .unwrap()
        .queue_delete(queue.as_str().into(), QueueDeleteOptions::default())
        .await
        .unwrap();
    let start = Instant::now();
    while bus.read(10).await.is_ok() {
        assert!(start.elapsed() < Duration::from_secs(30), "never noticed");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // No read connecting first: the publish does, binding all of them again.
    let envelope = Envelope {
        payload: b"first".to_vec(),
        ..Envelope::default()
    };
    let topic = bus.topic("orders.k1");
    let start = Instant::now();
    let mut tries = Vec::new();
    loop {
        assert!(
            start.elapsed() < Duration::from_secs(90),
            "never published: {tries:?}"
        );
        match bus.publish(&topic, "k", &envelope).await {
            Ok(_) => break,
            Err(e) => tries.push(e),
        }
    }
    let cleanup = other.create_channel().await.unwrap();
    let _ = cleanup
        .queue_delete(queue.as_str().into(), QueueDeleteOptions::default())
        .await;
}
