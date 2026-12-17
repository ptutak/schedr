//! A round with buses (decision notes 58, 86 to 88).

use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};

use pretty_assertions::assert_eq;

use super::*;
use crate::bus::{self, Bus, BusMessage, Envelope, Peer, Received};
use crate::keys::Keys;

/// A bus in memory: what was published on it, what waits to be read, what it was told.
#[derive(Debug, Clone, Default)]
pub(super) struct FakeBus(Arc<Mutex<Wire>>);

#[derive(Debug, Default)]
pub(super) struct Wire {
    pub(super) published: Vec<(String, String, Envelope)>,
    /// Every call while it doesn't answer.
    asked: usize,
    /// No reader takes what is published.
    pub(super) unrouted: bool,
    /// Its publishes fail after this long, though it reads (empty).
    publish_failing: Option<Duration>,
    incoming: VecDeque<Received>,
    listened: Vec<BTreeSet<String>>,
    /// The Parcel topic it was last told to read (decision 549).
    pub(super) parcel_topic: Option<String>,
    read_asked: Vec<usize>,
    /// Its read waits this long first (a broker reconnecting).
    read_waiting: Option<Duration>,
    /// How often it was asked what came in memory.
    received_asked: usize,
    pub(super) done: Vec<u64>,
    /// It doesn't answer: every call fails.
    pub(super) refusing: bool,
    /// The size of each `publish_many` call.
    batches: Vec<usize>,
    /// It refuses what is published under these event keys, accepting the rest.
    refused_keys: BTreeSet<String>,
}

impl FakeBus {
    pub(super) fn with<T>(&self, f: impl FnOnce(&mut Wire) -> T) -> T {
        f(&mut self.0.lock().unwrap())
    }

    /// `envelope` waits to be read on `topic`, as handle `handle`.
    pub(super) fn incoming(&self, handle: u64, topic: &str, envelope: Envelope) {
        self.with(|w| {
            w.incoming.push_back(Received {
                handle,
                topic: topic.to_owned(),
                envelope,
            });
        });
    }

    fn published_ids(&self) -> Vec<String> {
        self.with(|w| {
            w.published
                .iter()
                .map(|(_, _, e)| serde_json::from_slice::<BusMessage>(&e.payload).unwrap().id)
                .collect()
        })
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the trait's calls are async; these answer at once"
)]
impl Bus for FakeBus {
    fn prefix(&self) -> &'static str {
        "schedr-"
    }

    fn topic(&self, name: &str) -> String {
        bus::kafka_topic("schedr-", name)
    }

    async fn listen(
        &self,
        listened: &BTreeSet<String>,
        parcels: Option<&str>,
    ) -> Result<(), String> {
        self.with(|w| {
            if w.refusing {
                w.asked += 1;
                return Err("broker down".to_owned());
            }
            w.listened.push(listened.clone());
            w.parcel_topic = parcels.map(str::to_owned);
            Ok(())
        })
    }

    async fn publish(
        &self,
        topic: &str,
        key: &str,
        envelope: &Envelope,
    ) -> Result<bus::Published, String> {
        if let Some(after) = self.with(|w| w.publish_failing) {
            tokio::time::sleep(after).await;
            self.with(|w| w.asked += 1);
            return Err("publishing timed out".to_owned());
        }
        self.with(|w| {
            if w.refusing {
                w.asked += 1;
                return Err("broker down".to_owned());
            }
            if w.refused_keys.contains(key) {
                return Err(format!("{key} refused"));
            }
            w.published
                .push((topic.to_owned(), key.to_owned(), envelope.clone()));
            Ok(if w.unrouted {
                bus::Published::Unrouted
            } else {
                bus::Published::Kept
            })
        })
    }

    /// As a driver batching: every one tried, whatever another's answer.
    async fn publish_many(
        &self,
        items: &[bus::Publish<'_>],
    ) -> Vec<Result<bus::Published, String>> {
        self.with(|w| w.batches.push(items.len()));
        let mut answers = Vec::new();
        for item in items {
            answers.push(self.publish(item.topic, item.key, item.envelope).await);
        }
        answers
    }

    async fn read(&self, most: usize) -> Result<Vec<Received>, String> {
        if let Some(after) = self.with(|w| w.read_waiting) {
            tokio::time::sleep(after).await;
        }
        self.with(|w| {
            if w.refusing {
                w.asked += 1;
                return Err("broker down".to_owned());
            }
            w.read_asked.push(most);
            let take = most.min(w.incoming.len());
            Ok(w.incoming.drain(..take).collect())
        })
    }

    fn received(&self, most: usize) -> Vec<Received> {
        self.with(|w| {
            w.received_asked += 1;
            if w.refusing {
                return Vec::new();
            }
            let take = most.min(w.incoming.len());
            w.incoming.drain(..take).collect()
        })
    }

    async fn done(&self, handles: &[u64]) -> Result<(), String> {
        self.with(|w| w.done.extend_from_slice(handles));
        Ok(())
    }
}

/// A key pair in `dir`.
pub(super) fn keys(dir: &tempfile::TempDir, name: &str) -> Keys {
    Keys::create(&dir.path().join(name)).unwrap()
}

/// A postman of `acme` over `eu` and `us`, with `buses`, signing with `own`, trusting `peers`.
pub(super) fn bus_postman(
    fake: &Fake,
    buses: &[(&str, &FakeBus)],
    own: Keys,
    peers: Vec<Peer>,
    waiting_most: usize,
) -> Postman<Fake, FakeBus> {
    fake.with(|b| b.foreign = true);
    postman(fake, 3).with_buses(
        buses
            .iter()
            .map(|(name, bus)| ((*name).to_owned(), (*bus).clone()))
            .collect(),
        Carry {
            id: "acme-postman".to_owned(),
            keys: Some(own),
            peers,
            waiting_most,
            read_most: 100,
        },
    )
}

/// `name`:`key` signed by `keys` as `sender` of `federation`, published by another postman,
/// for its Kafka topic.
fn sealed(keys: &Keys, federation: &str, sender: &str, id: &str, name: &str) -> (String, Envelope) {
    sealed_by(keys, (federation, sender, "other-postman"), id, name)
}

/// `name`:`key` signed by `keys` from `origin` (federation, sender, postman), for its topic.
fn sealed_by(keys: &Keys, origin: (&str, &str, &str), id: &str, name: &str) -> (String, Envelope) {
    let topic = bus::kafka_topic("schedr-", name);
    let message = BusMessage {
        annotations: schedr_model::annotations::Annotations::default(),
        id: id.to_owned(),
        name: name.to_owned(),
        key: "k".to_owned(),
        data: serde_json::json!({}),
        at: jiff::Timestamp::UNIX_EPOCH,
    };
    let envelope = bus::seal(keys, origin, &message, &topic).unwrap();
    (topic, envelope)
}

/// Decision notes 66 and 88: every bus is a destination of every message fetched; a message
/// is acked once each bus accepted it, and one that accepted it isn't given it again.
#[tokio::test]
async fn a_message_fetched_goes_on_each_bus_and_is_acked_once_each_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
    });
    let (main, backup) = (FakeBus::default(), FakeBus::default());
    backup.with(|w| w.refusing = true);
    let mut postman = bus_postman(
        &fake,
        &[("main", &main), ("backup", &backup)],
        keys(&dir, "own"),
        vec![],
        100,
    );
    let start = Instant::now();
    postman.round(start).await;
    assert_eq!(fake.inbox("us"), ["orders.paid:a"]);
    assert_eq!(main.published_ids(), ["1"]);
    assert!(fake.acked().is_empty(), "the backup bus hasn't accepted it");
    backup.with(|w| w.refusing = false);
    postman.round(start + Duration::from_secs(5)).await;
    assert_eq!(
        backup.published_ids(),
        Vec::<String>::new(),
        "within its wait: not called"
    );
    postman.round(start + Duration::from_secs(11)).await;
    assert_eq!(
        main.published_ids(),
        ["1"],
        "not published again where accepted"
    );
    assert_eq!(backup.published_ids(), ["1"]);
    assert_eq!(
        fake.acked(),
        [("eu".to_owned(), vec!["1".to_owned()], vec![])],
        "acked once every bus took it, and never counted unheard"
    );
    assert_eq!(fake.inbox("us").len(), 1, "us took it once");
}

#[tokio::test]
async fn a_rounds_messages_go_on_a_bus_together_and_one_refused_waits_alone() {
    // A round's messages published in one call per bus, not one broker round trip each; one the
    // bus refused stays in its outbox, the others it accepted acked, the bus waited out.
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox.insert(
            "eu".to_owned(),
            vec![
                message("1", "orders.paid", "a"),
                message("2", "orders.paid", "b"),
                message("3", "orders.paid", "c"),
            ],
        );
    });
    let main = FakeBus::default();
    main.with(|w| {
        w.refused_keys.insert("b".to_owned());
    });
    let mut postman = bus_postman(&fake, &[("main", &main)], keys(&dir, "own"), vec![], 100);
    let start = Instant::now();
    postman.round(start).await;
    assert_eq!(
        main.with(|w| w.batches.clone()),
        [3],
        "one call for the round's three"
    );
    assert_eq!(main.published_ids(), ["1", "3"]);
    assert_eq!(
        fake.acked(),
        [(
            "eu".to_owned(),
            vec!["1".to_owned(), "3".to_owned()],
            vec![]
        )],
        "what it accepted acked, the refused one kept"
    );
    main.with(|w| w.refused_keys.clear());
    postman.round(start + Duration::from_secs(5)).await;
    assert_eq!(
        main.with(|w| w.batches.len()),
        1,
        "within its wait: not called"
    );
}

/// Decision note 68 with a bus: a message no deployment here listens to still goes on the
/// bus, so it is never unheard.
#[tokio::test]
async fn with_a_bus_a_message_nobody_here_listens_to_is_published_not_unheard() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "invoices.sent", "a")]);
    });
    let main = FakeBus::default();
    let mut postman = bus_postman(&fake, &[("main", &main)], keys(&dir, "own"), vec![], 100);
    postman.round(Instant::now()).await;
    assert_eq!(main.published_ids(), ["1"]);
    assert_eq!(
        fake.acked(),
        [("eu".to_owned(), vec!["1".to_owned()], vec![])]
    );
    assert_eq!(postman.metrics.unheard_count("invoices.sent"), 0);
}

/// Decision note 87: what a postman publishes is signed with its key over its federation, the
/// sender, the payload and the topic; a peer trusting that key verifies it, and the same
/// envelope moved to another topic, or with its payload changed, doesn't verify.
#[tokio::test]
async fn what_is_published_is_signed_for_its_topic() {
    let dir = tempfile::tempdir().unwrap();
    let own = keys(&dir, "own");
    let public = own.public();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
    });
    let main = FakeBus::default();
    let mut postman = bus_postman(&fake, &[("main", &main)], own, vec![], 100);
    postman.round(Instant::now()).await;
    let (topic, key, envelope) = main.with(|w| w.published[0].clone());
    assert_eq!((topic.as_str(), key.as_str()), ("schedr-orders", "a"));
    assert_eq!(envelope.federation.as_deref(), Some("acme"));
    assert_eq!(envelope.sender.as_deref(), Some("prod-eu"));
    let peers = [Peer::new("acme", std::slice::from_ref(&public))];
    let bus::Opened::Message(opened, None) = bus::open(
        &envelope,
        &topic,
        &bus::Reader {
            federation: "beta",
            id: "beta-postman",
            key: None,
            peers: &peers,
        },
    ) else {
        panic!("verified by the peer trusting its key");
    };
    assert_eq!(
        (
            opened.federation.as_deref(),
            opened.sender.as_deref(),
            opened.own
        ),
        (Some("acme"), Some("prod-eu"), false)
    );
    let moved = bus::open(
        &envelope,
        "schedr-refunds",
        &bus::Reader {
            federation: "beta",
            id: "beta-postman",
            key: None,
            peers: &peers,
        },
    );
    assert!(matches!(
        moved,
        bus::Opened::Message(_, Some(bus::Unverified::BadSignature))
    ));
}

/// Decision notes 57, 75 and 88: a message read on a bus, signed by a trusted peer, goes to
/// every deployment whose DAGs take it from that federation and sender, stamped so; the bus is
/// told it's done once each took it.
#[tokio::test]
async fn a_peers_message_read_on_a_bus_reaches_each_deployment_taking_it() {
    let dir = tempfile::tempdir().unwrap();
    let peer = keys(&dir, "peer");
    let fake = Fake::default();
    fake.with(|b| {
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.", &["trusted"])]);
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
    });
    let main = FakeBus::default();
    let (topic, envelope) = sealed(&peer, "beta", "beta-eu", "m1", "orders.paid");
    main.incoming(7, &topic, envelope);
    let mut postman = bus_postman(
        &fake,
        &[("main", &main)],
        keys(&dir, "own"),
        vec![Peer::new("beta", &[peer.public()])],
        100,
    );
    postman.round(Instant::now()).await;
    assert_eq!(
        fake.0.lock().unwrap().stamps,
        [(
            "eu".to_owned(),
            "orders.paid".to_owned(),
            Some("beta".to_owned()),
            Some("beta-eu".to_owned()),
            false
        )],
        "trusted takes a peer's; own doesn't"
    );
    assert_eq!(main.with(|w| w.done.clone()), [7]);
    assert_eq!(
        main.published_ids(),
        Vec::<String>::new(),
        "never relayed back"
    );
}

/// Decision note 75: a message whose key no peer lists, or with no signature, is delivered
/// unverified (no federation or sender), so only DAGs taking anyone get it; counted by why.
#[tokio::test]
async fn an_unverified_message_reaches_only_dags_taking_anyone() {
    let dir = tempfile::tempdir().unwrap();
    let stranger = keys(&dir, "stranger");
    let fake = Fake::default();
    fake.with(|b| {
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.paid", &["anyone"])]);
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["trusted"])]);
    });
    let main = FakeBus::default();
    let (topic, envelope) = sealed(&stranger, "beta", "beta-eu", "m1", "orders.paid");
    main.incoming(1, &topic, envelope.clone());
    let unsigned = Envelope {
        signature: None,
        key_id: None,
        ..envelope
    };
    let mut unsigned_too = unsigned.clone();
    unsigned_too.payload = serde_json::to_vec(&BusMessage {
        annotations: schedr_model::annotations::Annotations::default(),
        id: "m2".to_owned(),
        name: "orders.paid".to_owned(),
        key: "k2".to_owned(),
        data: serde_json::json!(null),
        at: jiff::Timestamp::UNIX_EPOCH,
    })
    .unwrap();
    main.incoming(2, &topic, unsigned_too);
    let mut postman = bus_postman(&fake, &[("main", &main)], keys(&dir, "own"), vec![], 100);
    postman.round(Instant::now()).await;
    let stamps = fake.0.lock().unwrap().stamps.clone();
    assert_eq!(
        stamps,
        [
            ("eu".to_owned(), "orders.paid".to_owned(), None, None, false),
            ("eu".to_owned(), "orders.paid".to_owned(), None, None, false),
        ]
    );
    assert_eq!(postman.metrics.unverified_count("main", "unknown_key"), 1);
    assert_eq!(postman.metrics.unverified_count("main", "unsigned"), 1);
    assert_eq!(main.with(|w| w.done.clone()), [1, 2]);
}

/// Decision note 88: the bus is told it is done with a message only once every deployment
/// listening took it; one refusing holds it, and once left out it no longer does.
#[tokio::test]
async fn a_bus_message_is_done_only_once_every_listening_deployment_took_it() {
    let dir = tempfile::tempdir().unwrap();
    let peer = keys(&dir, "peer");
    let fake = Fake::default();
    fake.with(|b| {
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.paid", &["trusted"])]);
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["trusted"])]);
        b.refusing.insert("us".to_owned());
    });
    let main = FakeBus::default();
    let (topic, envelope) = sealed(&peer, "beta", "beta-eu", "m1", "orders.paid");
    main.incoming(3, &topic, envelope);
    let mut postman = bus_postman(
        &fake,
        &[("main", &main)],
        keys(&dir, "own"),
        vec![Peer::new("beta", &[peer.public()])],
        100,
    );
    let start = Instant::now();
    postman.round(start).await;
    assert_eq!(fake.inbox("eu").len(), 1);
    assert!(main.with(|w| w.done.is_empty()), "us refused: held");
    assert_eq!(postman.metrics.bus_waiting_now("main"), 1);
    postman.round(start).await;
    assert_eq!(fake.inbox("eu").len(), 1, "eu isn't given it again");
    assert!(main.with(|w| w.done.is_empty()));
    postman.round(start).await;
    assert_eq!(postman.left_out(start), ["us"], "three refusals in a row");
    postman.round(start).await;
    assert_eq!(main.with(|w| w.done.clone()), [3], "us left out: done");
    assert_eq!(postman.metrics.bus_waiting_now("main"), 0);
}

/// Decision note 58: what this postman published, read back, is dropped (never delivered
/// twice); one on a reserved topic or not a message too, the bus told at once.
#[tokio::test]
async fn its_own_and_what_isnt_a_message_are_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let own = keys(&dir, "own");
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.paid", &["anyone"])]);
    });
    let main = FakeBus::default();
    let (topic, envelope) = sealed_by(
        &own,
        ("acme", "prod-eu", "acme-postman"),
        "m1",
        "orders.paid",
    );
    main.incoming(1, &topic, envelope.clone());
    main.incoming(2, "schedr-.reports", envelope);
    main.incoming(
        3,
        &topic,
        Envelope {
            payload: b"not json".to_vec(),
            ..Envelope::default()
        },
    );
    let mut postman = bus_postman(&fake, &[("main", &main)], own, vec![], 100);
    postman.round(Instant::now()).await;
    assert_eq!(fake.inbox("eu"), Vec::<String>::new());
    assert_eq!(main.with(|w| w.done.clone()), [1, 2, 3]);
}

/// Decision note 88 and the bus's own subscription: each bus reads what the deployments
/// listen to, told again when that changes; with as many waiting as it holds, nothing more
/// is read.
#[tokio::test]
async fn each_bus_reads_what_the_deployments_listen_to_until_full() {
    let dir = tempfile::tempdir().unwrap();
    let peer = keys(&dir, "peer");
    let fake = Fake::default();
    fake.with(|b| {
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.", &["trusted"])]);
        b.listening.insert(
            "us".to_owned(),
            vec![listener("invoices.sent", &["trusted"])],
        );
        b.refusing.insert("eu".to_owned());
    });
    let main = FakeBus::default();
    let (topic, envelope) = sealed(&peer, "beta", "beta-eu", "m1", "orders.paid");
    main.incoming(1, &topic, envelope);
    let mut postman = bus_postman(
        &fake,
        &[("main", &main)],
        keys(&dir, "own"),
        vec![Peer::new("beta", &[peer.public()])],
        1,
    );
    let start = Instant::now();
    postman.round(start).await;
    postman.round(start).await;
    let listened: BTreeSet<String> = ["invoices.sent", "orders."].map(String::from).into();
    assert_eq!(
        main.with(|w| w.listened.clone()),
        [listened],
        "told once while unchanged"
    );
    assert_eq!(
        main.with(|w| w.read_asked.clone()),
        [1, 0],
        "full while one waits"
    );
    fake.with(|b| {
        b.listening.remove("us");
    });
    postman.round(start).await;
    let listened: BTreeSet<String> = ["orders.".to_owned()].into();
    assert_eq!(main.with(|w| w.listened.last().cloned()), Some(listened));
}

/// A message read on a bus larger than a deployment's inbox takes is dropped at once: anyone
/// on the bus could send one, and the inbox would refuse each delivery of it, leaving that
/// deployment out of destinations.
#[tokio::test]
async fn a_message_larger_than_an_inbox_takes_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.paid", &["anyone"])]);
    });
    let main = FakeBus::default();
    let big = BusMessage {
        annotations: schedr_model::annotations::Annotations::default(),
        id: "m1".to_owned(),
        name: "orders.paid".to_owned(),
        key: "k".to_owned(),
        data: serde_json::json!("x".repeat(2 * 1024 * 1024)),
        at: jiff::Timestamp::UNIX_EPOCH,
    };
    main.incoming(
        1,
        "schedr-orders",
        Envelope {
            payload: serde_json::to_vec(&big).unwrap(),
            ..Envelope::default()
        },
    );
    let mut postman = bus_postman(&fake, &[("main", &main)], keys(&dir, "own"), vec![], 100);
    for _ in 0..4 {
        postman.round(Instant::now()).await;
    }
    assert_eq!(main.with(|w| w.done.clone()), [1], "done with at once");
    assert_eq!(
        fake.0.lock().unwrap().delivered_to,
        Vec::<String>::new(),
        "never tried"
    );
    assert_eq!(postman.left_out(Instant::now()), Vec::<&str>::new());
    assert_eq!(postman.metrics.undeliverable_count("eu"), 1);
}

/// The user, 2026-12-04: one federation served by two postmen, each its own deployments, both
/// signing with one key: what the other half published isn't taken as its own, it's verified
/// and delivered as of its own federation; what its own deployments sent is dropped.
#[tokio::test]
async fn another_postman_of_its_federation_sharing_its_key_isnt_itself() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared");
    Keys::create(&path).unwrap();
    let shared = || Keys::read(&path).unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.paid", &["own"])]);
    });
    let main = FakeBus::default();
    let mut postman = bus_postman(&fake, &[("main", &main)], shared(), vec![], 100);
    postman.round(Instant::now()).await;
    let (topic, other_half) = sealed(&shared(), "acme", "prod-asia", "m1", "orders.paid");
    let (_, its_own) = sealed_by(
        &shared(),
        ("acme", "prod-eu", "acme-postman"),
        "m2",
        "orders.paid",
    );
    main.incoming(1, &topic, other_half);
    main.incoming(2, &topic, its_own);
    postman.round(Instant::now()).await;
    assert_eq!(
        fake.0.lock().unwrap().stamps,
        [(
            "eu".to_owned(),
            "orders.paid".to_owned(),
            Some("acme".to_owned()),
            Some("prod-asia".to_owned()),
            true
        )],
        "the other half's, verified and of its own federation; never its own deployment's"
    );
    assert_eq!(main.with(|w| w.done.clone()), [2, 1]);
}

/// agy's review of M5.4e: a message read on a bus under the envelope ID of an outbox's message
/// (anyone on the bus sees IDs) doesn't stand for it: the outbox's, refused by the deployment
/// it goes to, stays in its outbox.
#[tokio::test]
async fn a_bus_message_under_an_outbox_messages_id_doesnt_ack_it() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("us".to_owned(), "prod-us".to_owned());
        b.outbox
            .insert("us".to_owned(), vec![message("env-1", "orders.paid", "a")]);
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.paid", &["trusted"])]);
        b.refusing.insert("eu".to_owned());
    });
    let main = FakeBus::default();
    let unsigned = BusMessage {
        annotations: schedr_model::annotations::Annotations::default(),
        id: "env-1".to_owned(),
        name: "orders.paid".to_owned(),
        key: "evil".to_owned(),
        data: serde_json::json!({}),
        at: jiff::Timestamp::UNIX_EPOCH,
    };
    main.incoming(
        1,
        "schedr-orders",
        Envelope {
            payload: serde_json::to_vec(&unsigned).unwrap(),
            ..Envelope::default()
        },
    );
    let mut postman = bus_postman(&fake, &[("main", &main)], keys(&dir, "own"), vec![], 100);
    postman.round(Instant::now()).await;
    assert_eq!(fake.acked(), [], "eu refused it: it stays");
    assert_eq!(
        main.with(|w| w.done.clone()),
        [1],
        "nobody takes the unsigned copy"
    );
}

/// An unsigned message of `name` with `data`, as anyone could publish it on `topic`.
fn unsigned(id: &str, name: &str, data: serde_json::Value) -> Envelope {
    let message = BusMessage {
        annotations: schedr_model::annotations::Annotations::default(),
        id: id.to_owned(),
        name: name.to_owned(),
        key: "k".to_owned(),
        data,
        at: jiff::Timestamp::UNIX_EPOCH,
    };
    Envelope {
        payload: serde_json::to_vec(&message).unwrap(),
        ..Envelope::default()
    }
}

/// agy's review of M5.4e: data nesting deeper than an inbox reads a delivery (anyone on a bus
/// may send it) isn't delivered, so the inbox never refuses the whole delivery for it.
#[tokio::test]
async fn a_message_nesting_deeper_than_an_inbox_reads_isnt_delivered() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.paid", &["anyone"])]);
    });
    let main = FakeBus::default();
    let mut deep = serde_json::json!(1);
    for _ in 0..101 {
        deep = serde_json::json!([deep]);
    }
    main.incoming(1, "schedr-orders", unsigned("m1", "orders.paid", deep));
    let mut shallow = serde_json::json!(1);
    for _ in 0..100 {
        shallow = serde_json::json!([shallow]);
    }
    main.incoming(2, "schedr-orders", unsigned("m2", "orders.paid", shallow));
    let mut postman = bus_postman(&fake, &[("main", &main)], keys(&dir, "own"), vec![], 100);
    postman.round(Instant::now()).await;
    assert_eq!(fake.inbox("eu").len(), 1, "only the one 100 deep");
    assert_eq!(postman.metrics.undeliverable_count("eu"), 1);
    assert_eq!(main.with(|w| w.done.clone()), [1, 2]);
}

/// agy's review of M5.4e: a message goes to each deployment by that deployment's own limit; one
/// not heard from yet (its limit unknown) doesn't keep a larger one from another.
#[tokio::test]
async fn a_message_fits_each_deployment_by_its_own_limit() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.paid", &["anyone"])]);
        b.max_bytes.insert("eu".to_owned(), 4 * 1024 * 1024);
        b.down.insert("us".to_owned());
    });
    let main = FakeBus::default();
    let data = serde_json::json!("x".repeat(2 * 1024 * 1024));
    main.incoming(1, "schedr-orders", unsigned("m1", "orders.paid", data));
    let mut postman = bus_postman(&fake, &[("main", &main)], keys(&dir, "own"), vec![], 100);
    let start = Instant::now();
    for _ in 0..4 {
        postman.round(start).await;
    }
    assert_eq!(fake.inbox("eu").len(), 1, "eu takes 4 MiB");
    assert_eq!(postman.metrics.undeliverable_count("eu"), 0);
}

/// agy's review of M5.4e: a message read on a topic that isn't its name's is dropped: every
/// postman publishes a name on its own topic, and one put elsewhere would pass that topic's
/// ACLs on the broker.
#[tokio::test]
async fn a_message_on_another_names_topic_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.listening.insert(
            "eu".to_owned(),
            vec![listener("payments.approved", &["anyone"])],
        );
    });
    let main = FakeBus::default();
    main.incoming(
        1,
        "schedr-public",
        unsigned("m1", "payments.approved", serde_json::json!({})),
    );
    let mut postman = bus_postman(&fake, &[("main", &main)], keys(&dir, "own"), vec![], 100);
    postman.round(Instant::now()).await;
    assert_eq!(fake.inbox("eu"), Vec::<String>::new());
    assert_eq!(main.with(|w| w.done.clone()), [1]);
}

/// agy's review of M5.4e: a bus that fails is asked once a round (its first refusal stops that
/// round's publishing on it), then not before its wait (10 s, doubling); the other buses go on.
#[tokio::test]
async fn a_failing_bus_is_asked_once_then_after_its_wait() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox.insert(
            "eu".to_owned(),
            (1..=5)
                .map(|n| message(&n.to_string(), "orders.paid", "k"))
                .collect(),
        );
    });
    let (main, down) = (FakeBus::default(), FakeBus::default());
    down.with(|w| w.refusing = true);
    let mut postman = bus_postman(
        &fake,
        &[("main", &main), ("down", &down)],
        keys(&dir, "own"),
        vec![],
        100,
    );
    let start = Instant::now();
    postman.round(start).await;
    assert_eq!(
        down.with(|w| w.asked),
        1,
        "its first failure ends its round"
    );
    assert_eq!(main.published_ids().len(), 5, "the other bus goes on");
    postman.round(start + Duration::from_secs(9)).await;
    assert_eq!(down.with(|w| w.asked), 1, "within its wait");
    postman.round(start + Duration::from_secs(11)).await;
    assert_eq!(down.with(|w| w.asked), 2);
    postman.round(start + Duration::from_secs(25)).await;
    assert_eq!(down.with(|w| w.asked), 2, "the wait doubled");
    assert!(fake.acked().is_empty(), "held in the outbox all along");
}

/// agy's review of M5.4e, decision note 91: a copy that never fetches a deployment's outbox
/// (another copy holds its lease) knows its sister copy's message read back on the bus as its
/// postman's own by the id they share, dropped.
#[tokio::test]
async fn a_copy_knows_its_postmans_own_messages_from_deployments_it_doesnt_fetch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared");
    Keys::create(&path).unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.held.insert("eu".to_owned());
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
    });
    let main = FakeBus::default();
    let (topic, sister) = sealed_by(
        &Keys::read(&path).unwrap(),
        ("acme", "prod-eu", "acme-postman"),
        "m1",
        "orders.paid",
    );
    main.incoming(1, &topic, sister);
    let mut postman = bus_postman(
        &fake,
        &[("main", &main)],
        Keys::read(&path).unwrap(),
        vec![],
        100,
    );
    postman.round(Instant::now()).await;
    postman.round(Instant::now()).await;
    assert_eq!(
        fake.inbox("us"),
        Vec::<String>::new(),
        "its own, not delivered again"
    );
    assert_eq!(main.with(|w| w.done.clone()), [1]);
}

/// Decision note 92: what a bus accepts with no reader to take it (no RabbitMQ queue bound)
/// counts as accepted, the outbox acked, counted as unrouted.
#[tokio::test]
async fn a_publish_nobody_reads_is_accepted_and_counted() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
    });
    let main = FakeBus::default();
    main.with(|w| w.unrouted = true);
    let mut postman = bus_postman(&fake, &[("main", &main)], keys(&dir, "own"), vec![], 100);
    postman.round(Instant::now()).await;
    assert_eq!(
        fake.acked(),
        [("eu".to_owned(), vec!["1".to_owned()], vec![])]
    );
    assert_eq!(postman.metrics.unrouted_count("main"), 1);
}

/// agy's second review of M5.4e: a message an inbox can't take, read on a bus under another
/// message's envelope ID, marks nothing taken: the real one, refused, stays in its outbox.
#[tokio::test]
async fn an_undeliverable_copy_doesnt_take_the_real_ones_place() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("us".to_owned(), "prod-us".to_owned());
        b.outbox
            .insert("us".to_owned(), vec![message("env-1", "orders.paid", "a")]);
        b.listening.insert(
            "eu".to_owned(),
            vec![
                listener("orders.paid", &["own"]),
                listener("public.ping", &["anyone"]),
            ],
        );
        b.refusing.insert("eu".to_owned());
    });
    let main = FakeBus::default();
    let mut deep = serde_json::json!(1);
    for _ in 0..101 {
        deep = serde_json::json!([deep]);
    }
    main.incoming(1, "schedr-public", unsigned("env-1", "public.ping", deep));
    let mut postman = bus_postman(&fake, &[("main", &main)], keys(&dir, "own"), vec![], 100);
    postman.round(Instant::now()).await;
    assert_eq!(fake.acked(), [], "eu refused the real one: it stays");
}

/// agy's second review of M5.4e: a bus's wait counts from when its failing call ended, not the
/// round's start; and an empty read (librdkafka may answer it alone) doesn't end the wait.
#[tokio::test(start_paused = true)]
async fn a_failing_bus_waits_from_when_its_call_ended_and_an_empty_read_resets_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "k")]);
    });
    let main = FakeBus::default();
    main.with(|w| w.publish_failing = Some(Duration::from_millis(300)));
    let mut postman = bus_postman(&fake, &[("main", &main)], keys(&dir, "own"), vec![], 100);
    let start = Instant::now();
    postman.round(start).await;
    assert_eq!(main.with(|w| w.asked), 1);
    postman.round(start + Duration::from_secs(10)).await;
    assert_eq!(
        main.with(|w| w.asked),
        1,
        "10 s after the round's start, not after the call"
    );
    postman.round(start + Duration::from_secs(11)).await;
    assert_eq!(main.with(|w| w.asked), 2);
    postman.round(start + Duration::from_secs(25)).await;
    assert_eq!(
        main.with(|w| w.asked),
        2,
        "the wait doubled though its reads answered"
    );
}

/// agy's review of M5.4f: a copy holding no outbox's lease still reads its share of the bus;
/// its report goes with its fetches, answered `409`, counting what it delivered, verified and
/// not.
#[tokio::test]
async fn a_copy_holding_no_lease_reports_what_it_delivered_from_the_bus() {
    let dir = tempfile::tempdir().unwrap();
    let globex = keys(&dir, "globex");
    let stranger = keys(&dir, "stranger");
    let fake = Fake::default();
    fake.with(|b| {
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.paid", &["anyone"])]);
        b.held.insert("eu".to_owned());
        b.held.insert("us".to_owned());
    });
    let main = FakeBus::default();
    let (topic, envelope) = sealed(&globex, "globex", "globex-eu", "m1", "orders.paid");
    main.incoming(1, &topic, envelope);
    let (topic, envelope) = sealed(&stranger, "beta", "beta-eu", "m2", "orders.paid");
    main.incoming(2, &topic, envelope);
    let peers = vec![Peer::new("globex", &[globex.public()])];
    let mut postman = bus_postman(&fake, &[("main", &main)], keys(&dir, "own"), peers, 100);
    postman.round(Instant::now()).await;
    let reports = std::mem::take(&mut fake.0.lock().unwrap().reports);
    let to: Vec<&str> = reports.iter().map(|(t, _)| t.as_str()).collect();
    assert_eq!(to, ["eu", "us"], "both fetches answered 409");
    let report = &reports[0].1;
    let delivered: Vec<_> = report
        .counts
        .iter()
        .map(|c| (c.federation.as_deref(), c.sender.as_deref(), c.delivered))
        .collect();
    assert_eq!(
        delivered,
        [(None, None, 1), (Some("globex"), Some("globex-eu"), 1)]
    );
    let unverified: Vec<_> = report
        .unverified
        .iter()
        .map(|u| (u.bus.as_str(), u.why.as_str(), u.count))
        .collect();
    assert_eq!(unverified, [("main", "unknown_key", 1)]);
}

/// Plan step M5.4m (B1): an idle postman looks at what its buses received each `peek` and starts
/// a round as soon as anything is there, long before the round's time.
#[tokio::test(start_paused = true)]
async fn a_bus_message_wakes_an_idle_postman_before_its_round_time() {
    let dir = tempfile::tempdir().unwrap();
    let peer = keys(&dir, "peer");
    let fake = Fake::default();
    fake.with(|b| {
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.", &["trusted"])]);
    });
    let main = FakeBus::default();
    let postman = bus_postman(
        &fake,
        &[("main", &main)],
        keys(&dir, "own"),
        vec![Peer::new("beta", &[peer.public()])],
        100,
    );
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(crate::run(
        postman,
        Duration::from_secs(10),
        Duration::from_millis(50),
        async {
            let _ = stopped.await;
        },
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (topic, envelope) = sealed(&peer, "beta", "beta-eu", "m1", "orders.paid");
    main.incoming(7, &topic, envelope);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        fake.inbox("eu"),
        ["orders.paid:k"],
        "delivered within a peek or two, not at the round's 10 s"
    );
    stop.send(()).unwrap();
    running.await.unwrap();
}

/// Codex's review of M5.4m: an idle postman's look takes what came from memory alone, never
/// calling the broker: a read that waits (a bus reconnecting) neither holds back the stop nor
/// is made between rounds.
#[tokio::test(start_paused = true)]
async fn an_idle_look_never_waits_on_the_broker() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let main = FakeBus::default();
    let postman = bus_postman(&fake, &[("main", &main)], keys(&dir, "own"), vec![], 100);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(crate::run(
        postman,
        Duration::from_secs(10),
        Duration::from_millis(50),
        async {
            let _ = stopped.await;
        },
    ));
    tokio::time::sleep(Duration::from_millis(10)).await;
    main.with(|w| w.read_waiting = Some(Duration::from_secs(5)));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (reads, looks) = main.with(|w| (w.read_asked.len(), w.received_asked));
    assert_eq!(reads, 1, "the first round's read alone");
    assert!(looks >= 5, "looked at every peek: {looks}");
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_millis(100), running)
        .await
        .expect("the stop heard at once while idle")
        .unwrap();
}

/// Codex's review of M5.4m: a round done with what its buses read (committed, though delivered
/// nowhere) moved mail: the next follows at once.
#[tokio::test(start_paused = true)]
async fn a_round_done_with_bus_messages_is_followed_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let peer = keys(&dir, "peer");
    let fake = Fake::default();
    fake.with(|b| {
        b.listening.insert(
            "eu".to_owned(),
            vec![listener("orders.shipped", &["trusted"])],
        );
    });
    let main = FakeBus::default();
    for (handle, id) in [(1, "m1"), (2, "m2")] {
        let (topic, envelope) = sealed(&peer, "beta", "beta-eu", id, "orders.paid");
        main.incoming(handle, &topic, envelope);
    }
    let postman = bus_postman(
        &fake,
        &[("main", &main)],
        keys(&dir, "own"),
        vec![Peer::new("beta", &[peer.public()])],
        100,
    );
    let rounds = || main.with(|w| w.read_asked.len());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(crate::run(
        postman,
        Duration::from_secs(10),
        Duration::from_millis(50),
        async {
            let _ = stopped.await;
        },
    ));
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(
        main.with(|w| w.done.clone()),
        [1, 2],
        "read, listened to by no one, done"
    );
    assert_eq!(
        rounds(),
        2,
        "the round done with them, then the next at once"
    );
    assert_eq!(fake.inbox("eu").len(), 0, "delivered nowhere");
    stop.send(()).unwrap();
    running.await.unwrap();
}

/// B337: a bus waiting after a failure is still looked at while the postman is idle (a look
/// takes from memory alone, never calling the broker): the driver's events served, so its
/// consumer rejoins once the broker is back, and what comes ends the wait at once.
#[tokio::test]
async fn a_bus_in_its_wait_is_still_looked_at_and_what_comes_ends_the_wait() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let down = FakeBus::default();
    down.with(|w| w.refusing = true);
    let mut postman = bus_postman(&fake, &[("down", &down)], keys(&dir, "own"), vec![], 100);
    let start = Instant::now();
    postman.round(start).await;
    assert_eq!(down.with(|w| w.asked), 1);
    down.with(|w| w.refusing = false);
    let looked = down.with(|w| w.received_asked);
    assert!(!postman.peek());
    assert_eq!(
        down.with(|w| w.received_asked),
        looked + 1,
        "looked at in its wait"
    );
    down.incoming(1, "schedr-orders", Envelope::default());
    assert!(postman.peek(), "what came is seen");
    postman.round(start + Duration::from_secs(3)).await;
    assert_eq!(
        down.with(|w| w.read_asked.len()),
        1,
        "its wait ended: read again"
    );
}
