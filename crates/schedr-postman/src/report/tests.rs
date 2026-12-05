use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use pretty_assertions::assert_eq;
use schedr_api::messages::{BusReport, PeerReport};
use schedr_config::config::{BusKind, PostmanBus, RabbitMqBus};

use super::*;

const MINUTE: Duration = Duration::from_secs(60);

#[test]
fn hourly_counts_keep_the_last_hour_only() {
    let start = Instant::now();
    let mut hourly = Hourly::new(start, 10, |key| key);
    hourly.add(start, "a", 2);
    hourly.add(start + 30 * MINUTE, "a", 1);
    hourly.add(start + 30 * MINUTE, "b", 5);
    hourly.add(start + 30 * MINUTE, "c", 0);
    assert_eq!(
        hourly.totals(start + 59 * MINUTE),
        BTreeMap::from([("a", 3), ("b", 5)])
    );
    // The first minute's bucket is an hour old.
    assert_eq!(
        hourly.totals(start + 60 * MINUTE),
        BTreeMap::from([("a", 1), ("b", 5)])
    );
    assert_eq!(hourly.totals(start + 90 * MINUTE), BTreeMap::new());
}

fn bus() -> BusReport {
    BusReport {
        name: "main".to_owned(),
        kind: "kafka".to_owned(),
        brokers: vec!["k:9092".to_owned()],
        prefix: "schedr-".to_owned(),
    }
}

#[test]
fn a_report_counts_taken_delivered_and_unverified() {
    let start = Instant::now();
    let mut reporting = Reporting::new(Duration::from_secs(30), vec![bus()], (start, 100));
    reporting.taken(start, "eu", "orders.paid", 3);
    reporting.delivered(
        start,
        (
            "orders.paid".to_owned(),
            Some("acme".to_owned()),
            Some("eu".to_owned()),
        ),
    );
    reporting.delivered(start, ("orders.paid".to_owned(), None, None));
    reporting.unverified(start, "main", "unsigned");
    let report = reporting.report(start, vec!["eu".to_owned()], Vec::new(), Vec::new());
    assert_eq!(report.buses, [bus()]);
    let counts: Vec<_> = report
        .counts
        .iter()
        .map(|c| {
            (
                c.name.as_str(),
                c.from_deployment.as_deref(),
                c.federation.as_deref(),
                c.sender.as_deref(),
                c.taken,
                c.delivered,
            )
        })
        .collect();
    assert_eq!(
        counts,
        [
            ("orders.paid", Some("eu"), None, None, 3, 0),
            ("orders.paid", None, None, None, 0, 1),
            ("orders.paid", None, Some("acme"), Some("eu"), 0, 1),
        ]
    );
    assert_eq!(report.unverified.len(), 1);
    assert_eq!(report.unverified[0].count, 1);
}

#[test]
fn a_report_is_due_every_period_and_at_once_on_a_change_but_the_counts() {
    let start = Instant::now();
    let every = Duration::from_secs(30);
    let mut reporting = Reporting::new(every, vec![bus()], (start, 100));
    let eu = vec!["eu".to_owned()];
    let shape = reporting.shape(&eu, &[], &[]);
    assert!(reporting.due(start, "eu", shape), "never sent");
    reporting.sent(start, "eu", shape);
    let soon = start + Duration::from_secs(5);
    reporting.taken(soon, "eu", "paid", 1);
    assert_eq!(
        reporting.shape(&eu, &[], &[]),
        shape,
        "the counts aren't its shape"
    );
    assert!(!reporting.due(soon, "eu", shape));
    assert!(reporting.due(soon, "us", shape), "another deployment's own");
    let peers = vec![PeerReport {
        name: "globex".to_owned(),
        fingerprints: vec!["ab12".to_owned()],
    }];
    let changed = reporting.shape(&eu, &peers, &[]);
    assert!(reporting.due(soon, "eu", changed), "a peer added");
    assert!(reporting.due(start + every, "eu", shape), "its period over");
    // A failed report waits its period out from when the call ended (agy's second review of
    // M5.4f), changed or not.
    let ended = start + Duration::from_secs(40);
    reporting.failed(ended, "eu");
    assert!(!reporting.due(ended + Duration::from_secs(29), "eu", changed));
    assert!(reporting.due(ended + every, "eu", changed));
}

/// agy's second review of M5.4f: past the most names counted apart, a new name is counted as
/// the other names; one that left the hour frees its place.
#[test]
fn names_past_the_most_are_counted_together() {
    let start = Instant::now();
    let mut reporting = Reporting::new(Duration::from_secs(30), Vec::new(), (start, 2));
    for name in ["a", "b", "c", "d", "a"] {
        reporting.taken(start, "eu", name, 1);
    }
    let names = |r: &mut Reporting, at| -> Vec<(String, u64)> {
        r.report(at, Vec::new(), Vec::new(), Vec::new())
            .counts
            .into_iter()
            .map(|c| (c.name, c.taken))
            .collect()
    };
    assert_eq!(
        names(&mut reporting, start),
        [
            ("(other names)".to_owned(), 2),
            ("a".to_owned(), 2),
            ("b".to_owned(), 1)
        ]
    );
    let later = start + Duration::from_mins(61);
    reporting.taken(later, "eu", "e", 1);
    assert_eq!(names(&mut reporting, later), [("e".to_owned(), 1)]);
}

#[test]
fn a_bus_is_reported_by_its_brokers_without_credentials() {
    let kafka = PostmanBus {
        name: "k".to_owned(),
        kind: BusKind::Kafka,
        prefix: "acme-".to_owned(),
        kafka: BTreeMap::from([(
            "bootstrap.servers".to_owned(),
            "k1:9092, k2:9092".to_owned(),
        )]),
        rabbitmq: None,
    };
    assert_eq!(
        bus_report(&kafka),
        BusReport {
            name: "k".to_owned(),
            kind: "kafka".to_owned(),
            brokers: vec!["k1:9092".to_owned(), "k2:9092".to_owned()],
            prefix: "acme-".to_owned(),
        }
    );
    let rabbit = PostmanBus {
        name: "r".to_owned(),
        kind: BusKind::Rabbitmq,
        prefix: "schedr-".to_owned(),
        kafka: BTreeMap::new(),
        rabbitmq: Some(RabbitMqBus {
            url: "amqps://app@mq:5671/prod".to_owned(),
            password_file: None,
        }),
    };
    assert_eq!(bus_report(&rabbit).brokers, ["mq:5671/prod"]);
    // An `@` in the vhost is the vhost's (agy's review of M5.4f).
    assert_eq!(
        without_user("amqp://app:pw@mq:5672/team@prod"),
        "mq:5672/team@prod"
    );
    assert_eq!(
        without_user("amqp://mq:5672/team@prod"),
        "mq:5672/team@prod"
    );
}

/// agy's third review of M5.4f: what was folded into the other names takes no name's place;
/// once the names left the hour, a new one is counted apart again.
#[test]
fn the_other_names_take_no_names_place() {
    let start = Instant::now();
    let mut reporting = Reporting::new(Duration::from_secs(30), Vec::new(), (start, 2));
    for (deployment, name) in [("eu", "a"), ("eu", "b"), ("eu", "c"), ("us", "d")] {
        reporting.taken(start, deployment, name, 1);
    }
    let half = start + Duration::from_mins(30);
    reporting.taken(half, "eu", "x", 1);
    reporting.taken(half, "us", "y", 1);
    let later = start + Duration::from_mins(61);
    reporting.taken(later, "eu", "orders.paid", 1);
    let names: Vec<String> = reporting
        .report(later, Vec::new(), Vec::new(), Vec::new())
        .counts
        .into_iter()
        .map(|c| c.name)
        .collect();
    assert!(names.contains(&"orders.paid".to_owned()), "{names:?}");
}
