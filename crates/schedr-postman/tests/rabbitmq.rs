//! The RabbitMQ bus against a real broker (`SCHEDR_TEST_RABBITMQ`, an `amqp://user@host:port/vhost`
//! URL, and `SCHEDR_TEST_RABBITMQ_PASSWORD_FILE`; `make test-integration` starts one).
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
