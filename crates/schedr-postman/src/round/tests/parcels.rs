//! A round's Parcels (decision 549, decision notes 101 and 102).

use pretty_assertions::assert_eq;
use schedr_api::parcels::{InAnswer, OutItem};

use super::buses::{FakeBus, bus_postman, keys};
use super::*;
use crate::bus::{self, OpenedParcel, ParcelWire, Peer};

fn out(kind: &str, id: &str, to: (&str, &str), depot: Option<&str>) -> OutItem {
    OutItem {
        annotations: schedr_model::annotations::Annotations::default(),
        kind: kind.to_owned(),
        id: id.to_owned(),
        to_federation: to.0.to_owned(),
        to_sender: to.1.to_owned(),
        depot: depot.map(str::to_owned),
        key: None,
        in_reply_to: None,
        data: (kind != "probe").then(|| serde_json::json!({"n": 1})),
        deadline: jiff::Timestamp::UNIX_EPOCH,
    }
}

fn answer(said: &str, reason: Option<&str>) -> InAnswer {
    InAnswer {
        id: "p".to_owned(),
        said: said.to_owned(),
        reason: reason.map(str::to_owned),
        copies: Vec::new(),
    }
}

#[test]
fn answers_of_deployments_sharing_a_name_merge_presence_first() {
    // Decision note 102: any real state wins, each once; else full; else the first not-here.
    let merged = super::super::parcels::merged;
    assert_eq!(
        merged(&[
            answer("not_here", Some("no_depot")),
            answer("delivered", None),
            answer("delivered", None)
        ]),
        [("delivered".to_owned(), None, None)]
    );
    assert_eq!(
        merged(&[answer("not_here", Some("no_depot")), answer("full", None)]),
        [("full".to_owned(), None, None)]
    );
    assert_eq!(
        merged(&[
            answer("not_here", Some("no_depot")),
            answer("not_here", Some("sender_not_accepted"))
        ]),
        [("not_here".to_owned(), Some("no_depot".to_owned()), None)]
    );
    assert_eq!(merged(&[answer("unreadable", Some("bad"))]), []);
    // A 1.5 deployment's word for that: no copy refused, so no Parcel's state (decision 557).
    assert_eq!(merged(&[answer("refused", Some("bad"))]), []);
    let mut refused = answer("refused", Some("no such customer"));
    refused.copies = vec![schedr_api::parcels::CopyAnswer {
        dag: "intake".to_owned(),
        said: "refused".to_owned(),
        reason: Some("no such customer".to_owned()),
    }];
    let why = Some("no such customer".to_owned());
    assert_eq!(
        merged(&[refused]),
        [
            ("refused".to_owned(), why.clone(), None),
            ("refused".to_owned(), why, Some("intake".to_owned())),
        ]
    );
    // Decision note 104: each copy done, once per DAG and word, after the state, its DAG named.
    let mut a = answer("delivered", None);
    a.copies = vec![schedr_api::parcels::CopyAnswer {
        dag: "intake".to_owned(),
        said: "read".to_owned(),
        reason: None,
    }];
    let mut b = a.clone();
    b.copies.push(schedr_api::parcels::CopyAnswer {
        dag: "audit".to_owned(),
        said: "expired".to_owned(),
        reason: Some("aged".to_owned()),
    });
    assert_eq!(
        merged(&[a, b]),
        [
            ("delivered".to_owned(), None, None),
            ("read".to_owned(), None, Some("intake".to_owned())),
            (
                "expired".to_owned(),
                Some("aged".to_owned()),
                Some("audit".to_owned())
            ),
        ]
    );
    assert_eq!(merged(&[]), []);
}

/// `parcels/routing/own-federation`: a Parcel to its own federation goes straight to its
/// deployments of the addressed name, and their answer straight back to the sender's.
#[tokio::test]
async fn a_parcel_to_its_own_federation_is_delivered_here_and_answered_back() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.sender.insert("us".to_owned(), "prod-us".to_owned());
        b.parcels_out.insert(
            "eu".to_owned(),
            vec![out("parcel", "p1", ("acme", "prod-us"), Some("orders"))],
        );
    });
    let mut postman = postman(&fake, 3);
    let turned = postman.round(Instant::now()).await;
    assert!(turned.parcels > 0, "{turned:?}");
    let delivered = fake.0.lock().unwrap().parcels_in.clone();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    let (to, item) = &delivered[0];
    assert_eq!(to, "us");
    assert_eq!(
        (item.federation.as_str(), item.sender.as_str(), item.own),
        ("acme", "prod-eu", true)
    );
    let receipts = fake.0.lock().unwrap().receipts.clone();
    assert_eq!(receipts.len(), 1, "{receipts:?}");
    let (to, receipt) = &receipts[0];
    assert_eq!(to, "eu");
    assert_eq!(
        (
            receipt.parcel_id.as_str(),
            receipt.said.as_str(),
            receipt.federation.as_str(),
            receipt.sender.as_str()
        ),
        ("p1", "delivered", "acme", "prod-us")
    );
}

/// `parcels/routing/not-addressed`: no deployment of the name here, no delivery and no receipt.
#[tokio::test]
async fn a_parcel_to_a_name_no_deployment_here_has_goes_nowhere_here() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.parcels_out.insert(
            "eu".to_owned(),
            vec![out("parcel", "p1", ("acme", "nobody"), Some("orders"))],
        );
    });
    postman(&fake, 3).round(Instant::now()).await;
    assert_eq!(fake.0.lock().unwrap().parcels_in, vec![]);
    assert_eq!(fake.0.lock().unwrap().receipts, vec![]);
}

/// `parcels/routing/topic`: every Parcel is published signed, kind and all, on the addressed
/// federation's Parcel topic; each bus reads its own federation's.
#[tokio::test]
async fn a_parcel_is_published_signed_on_the_addressed_federations_topic() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.parcels_out.insert(
            "eu".to_owned(),
            vec![
                out("parcel", "p1", ("other", "prod-x"), Some("orders")),
                out("probe", "p2", ("other", "prod-x"), None),
            ],
        );
    });
    // Annotated (decision 556): its annotations go on the bus with it.
    let annotated = schedr_model::annotations::Annotations::from_pairs(&["hop=1".to_owned()]);
    fake.with(|b| b.parcels_out.get_mut("eu").unwrap()[0].annotations = annotated.unwrap());
    let own = keys(&dir, "own");
    let public = own.public();
    let kafka = FakeBus::default();
    let mut postman = bus_postman(&fake, &[("kafka", &kafka)], own, Vec::new(), 100);
    postman.round(Instant::now()).await;
    let payload = kafka.with(|w| String::from_utf8(w.published[0].2.payload.clone()).unwrap());
    assert!(
        payload.contains(r#""annotations":{"hop":"1"}"#),
        "{payload}"
    );
    assert_eq!(
        kafka.with(|w| w.parcel_topic.clone()),
        Some("schedr-.post.acme".to_owned())
    );
    let published = kafka.with(|w| w.published.clone());
    assert_eq!(published.len(), 2, "{published:?}");
    let peers = [Peer::new("acme", &[public])];
    let reader = bus::Reader {
        federation: "other",
        id: "other-postman",
        key: None,
        peers: &peers,
    };
    for ((topic, _, envelope), kind) in published.iter().zip(["parcel", "probe"]) {
        assert_eq!(topic, "schedr-.post.other");
        assert_eq!(envelope.kind.as_deref(), Some(kind));
        let OpenedParcel::Verified(wire, federation, sender) =
            bus::open_parcel(envelope, topic, &reader)
        else {
            panic!("not verified: {envelope:?}")
        };
        assert_eq!(
            (wire.kind(), federation.as_str(), sender.as_str()),
            (kind, "acme", "prod-eu")
        );
    }
}

/// A peer's Parcel read on its federation's topic is delivered, answered with a signed receipt
/// on the sender's federation's topic, and the bus is done with it at once.
#[tokio::test]
async fn a_peers_parcel_is_delivered_answered_and_done_with() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("us".to_owned(), "prod-us".to_owned());
    });
    let peer = keys(&dir, "peer");
    let own = keys(&dir, "own");
    let own_public = own.public();
    let kafka = FakeBus::default();
    let mut postman = bus_postman(
        &fake,
        &[("kafka", &kafka)],
        own,
        vec![Peer::new("other", &[peer.public()])],
        100,
    );
    let topic = bus::parcel_topic("schedr-", "acme");
    let wire = ParcelWire::Parcel {
        annotations: schedr_model::annotations::Annotations::default(),
        id: "p1".to_owned(),
        to_federation: "acme".to_owned(),
        to_sender: "prod-us".to_owned(),
        depot: "orders".to_owned(),
        key: None,
        in_reply_to: None,
        data: serde_json::json!(1),
        deadline: jiff::Timestamp::UNIX_EPOCH,
    };
    let envelope =
        bus::seal_parcel(&peer, ("other", "prod-x", "other-postman"), &wire, &topic).unwrap();
    kafka.incoming(7, &topic, envelope);
    postman.round(Instant::now()).await;
    let delivered = fake.0.lock().unwrap().parcels_in.clone();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(
        (
            delivered[0].1.federation.as_str(),
            delivered[0].1.sender.as_str(),
            delivered[0].1.own
        ),
        ("other", "prod-x", false)
    );
    assert_eq!(kafka.with(|w| w.done.clone()), [7]);
    let published = kafka.with(|w| w.published.clone());
    assert_eq!(published.len(), 1, "{published:?}");
    let (topic, _, receipt) = &published[0];
    assert_eq!(topic, "schedr-.post.other");
    let peers = [Peer::new("acme", &[own_public])];
    let reader = bus::Reader {
        federation: "other",
        id: "other-postman",
        key: None,
        peers: &peers,
    };
    let OpenedParcel::Verified(wire, federation, sender) =
        bus::open_parcel(receipt, topic, &reader)
    else {
        panic!("not verified: {receipt:?}")
    };
    let ParcelWire::Receipt {
        parcel_id,
        to_sender,
        said,
        ..
    } = *wire
    else {
        panic!("not a receipt: {wire:?}")
    };
    assert_eq!(
        (
            parcel_id.as_str(),
            to_sender.as_str(),
            said.as_str(),
            federation.as_str(),
            sender.as_str()
        ),
        ("p1", "prod-x", "delivered", "acme", "prod-us")
    );
}

/// A receipt read is handed to the deployments of the Parcel's sender's name, who said it as
/// its signature proves.
#[tokio::test]
async fn a_receipt_read_is_handed_to_the_senders_deployments() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.sender.insert("us".to_owned(), "prod-us".to_owned());
    });
    let peer = keys(&dir, "peer");
    let kafka = FakeBus::default();
    let mut postman = bus_postman(
        &fake,
        &[("kafka", &kafka)],
        keys(&dir, "own"),
        vec![Peer::new("other", &[peer.public()])],
        100,
    );
    let topic = bus::parcel_topic("schedr-", "acme");
    let wire = ParcelWire::Receipt {
        parcel_id: "p1".to_owned(),
        to_federation: "acme".to_owned(),
        to_sender: "prod-eu".to_owned(),
        said: "read".to_owned(),
        reason: None,
        dag: None,
        at: jiff::Timestamp::UNIX_EPOCH,
    };
    let envelope =
        bus::seal_parcel(&peer, ("other", "prod-x", "other-postman"), &wire, &topic).unwrap();
    kafka.incoming(3, &topic, envelope);
    postman.round(Instant::now()).await;
    let receipts = fake.0.lock().unwrap().receipts.clone();
    assert_eq!(receipts.len(), 1, "{receipts:?}");
    let (to, receipt) = &receipts[0];
    assert_eq!(to, "eu");
    assert_eq!(
        (
            receipt.said.as_str(),
            receipt.federation.as_str(),
            receipt.sender.as_str(),
            receipt.postman.as_str()
        ),
        ("read", "other", "prod-x", "other-postman")
    );
}

/// `parcels/addressing/verified-only`: an unsigned or unknown-key item is dropped, never
/// delivered.
#[tokio::test]
async fn an_unverified_parcel_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("us".to_owned(), "prod-us".to_owned());
    });
    let stranger = keys(&dir, "stranger");
    let kafka = FakeBus::default();
    let mut postman = bus_postman(
        &fake,
        &[("kafka", &kafka)],
        keys(&dir, "own"),
        Vec::new(),
        100,
    );
    let topic = bus::parcel_topic("schedr-", "acme");
    let wire = ParcelWire::Probe {
        id: "p1".to_owned(),
        to_federation: "acme".to_owned(),
        to_sender: "prod-us".to_owned(),
        deadline: jiff::Timestamp::UNIX_EPOCH,
    };
    let envelope = bus::seal_parcel(
        &stranger,
        ("other", "prod-x", "other-postman"),
        &wire,
        &topic,
    )
    .unwrap();
    kafka.incoming(5, &topic, envelope);
    postman.round(Instant::now()).await;
    assert_eq!(fake.0.lock().unwrap().parcels_in, vec![]);
    assert_eq!(kafka.with(|w| w.done.clone()), [5]);
    let dropped = |why| postman.metrics.dropped_count("kafka", why);
    assert_eq!(dropped(crate::metrics::Dropped::Unverified), 1);
    assert_eq!(dropped(crate::metrics::Dropped::UnknownKind), 0);
}

/// Decision note 130: an item of a kind this version doesn't know is dropped, counted as such,
/// the bus done with it; one it can't read at all as unreadable.
#[tokio::test]
async fn an_item_of_an_unknown_kind_is_dropped_and_counted() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("us".to_owned(), "prod-us".to_owned());
    });
    let kafka = FakeBus::default();
    let peer = keys(&dir, "peer");
    let peers = vec![Peer::new("other", &[peer.public()])];
    let own = keys(&dir, "own");
    let mut postman = bus_postman(&fake, &[("kafka", &kafka)], own, peers, 100);
    let topic = bus::parcel_topic("schedr-", "acme");
    // Both verified: the second's payload is another kind's.
    for (handle, kind, payload) in [(5, "recall", "recall"), (6, "parcel", "probe")] {
        let payload = serde_json::json!({"kind": payload, "id": "p1", "to_federation": "acme",
            "to_sender": "prod-us", "deadline": "2026-12-17T10:00:00Z"});
        let odd = crate::bus::tests::signed_as(&peer, kind, &payload, &topic);
        kafka.incoming(handle, &topic, odd);
    }
    postman.round(Instant::now()).await;
    assert_eq!(fake.0.lock().unwrap().parcels_in, vec![]);
    assert_eq!(kafka.with(|w| w.done.clone()), [5, 6]);
    let dropped = |why| postman.metrics.dropped_count("kafka", why);
    assert_eq!(dropped(crate::metrics::Dropped::UnknownKind), 1);
    assert_eq!(dropped(crate::metrics::Dropped::Unreadable), 1);
}

/// A Parcel's data is any JSON, `null` too: its outbox writes it `"data": null`, which reads
/// back as no data, and it travels all the same (found by the two-federation test).
#[tokio::test]
async fn a_parcel_whose_data_is_null_travels() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let mut parcel = out("parcel", "p1", ("other", "prod-x"), Some("orders"));
    parcel.data = None;
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.parcels_out.insert("eu".to_owned(), vec![parcel]);
    });
    let kafka = FakeBus::default();
    let mut postman = bus_postman(
        &fake,
        &[("kafka", &kafka)],
        keys(&dir, "own"),
        Vec::new(),
        100,
    );
    postman.round(Instant::now()).await;
    let published = kafka.with(|w| w.published.clone());
    assert_eq!(published.len(), 1, "{published:?}");
    let wire: ParcelWire = serde_json::from_slice(&published[0].2.payload).unwrap();
    assert!(
        matches!(
            wire,
            ParcelWire::Parcel {
                data: serde_json::Value::Null,
                ..
            }
        ),
        "{wire:?}"
    );
}

/// A peer's Parcel item as `peer` (of federation `from`) publishes it on acme's topic.
fn peer_item(peer: &Keys, from: &str, wire: &ParcelWire) -> bus::Envelope {
    let topic = bus::parcel_topic("schedr-", "acme");
    bus::seal_parcel(peer, (from, "prod-x", "their-postman"), wire, &topic).unwrap()
}

fn probe(id: &str) -> ParcelWire {
    ParcelWire::Probe {
        id: id.to_owned(),
        to_federation: "acme".to_owned(),
        to_sender: "prod-us".to_owned(),
        deadline: jiff::Timestamp::UNIX_EPOCH,
    }
}

/// agy's second review of M5.5c: two items of one ID in a round (two peers asking of one
/// Parcel) are answered each for itself, each on its own sender's topic: one peer's answer is
/// never another's.
#[tokio::test]
async fn two_items_of_one_id_are_answered_each_to_its_own_sender() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("us".to_owned(), "prod-us".to_owned());
        // prod-us keeps p1 for good's sender, read; evil's probe of it is answered not here.
        b.said_to.insert("prod-x".to_owned(), "read".to_owned());
    });
    let good = keys(&dir, "good");
    let evil = keys(&dir, "evil");
    let kafka = FakeBus::default();
    let mut postman = bus_postman(
        &fake,
        &[("kafka", &kafka)],
        keys(&dir, "own"),
        vec![
            Peer::new("good", &[good.public()]),
            Peer::new("evil", &[evil.public()]),
        ],
        100,
    );
    let topic = bus::parcel_topic("schedr-", "acme");
    kafka.incoming(1, &topic, peer_item(&good, "good", &probe("p1")));
    // evil's item comes from another sender name, so the fake answers it not_here.
    let wire = probe("p1");
    let evil_item =
        bus::seal_parcel(&evil, ("evil", "prod-y", "evil-postman"), &wire, &topic).unwrap();
    kafka.incoming(2, &topic, evil_item);
    fake.with(|b| {
        b.said_to.insert("prod-y".to_owned(), "not_here".to_owned());
    });
    postman.round(Instant::now()).await;
    let reader_of = |federation: &'static str, key| (federation, [Peer::new("acme", &[key])]);
    let own_public = postman.carry.keys.as_ref().unwrap().public();
    let mut said: Vec<(String, String)> = Vec::new();
    for (topic, _, envelope) in kafka.with(|w| w.published.clone()) {
        let federation = topic.trim_start_matches("schedr-.post.").to_owned();
        let (_, peers) = reader_of("x", own_public.clone());
        let reader = bus::Reader {
            federation: &federation,
            id: "their-postman",
            key: None,
            peers: &peers,
        };
        let OpenedParcel::Verified(wire, _, _) = bus::open_parcel(&envelope, &topic, &reader)
        else {
            panic!("not verified: {envelope:?}")
        };
        let ParcelWire::Receipt { said: word, .. } = *wire else {
            panic!("not a receipt: {wire:?}")
        };
        said.push((topic, word));
    }
    said.sort();
    assert_eq!(
        said,
        [
            ("schedr-.post.evil".to_owned(), "not_here".to_owned()),
            ("schedr-.post.good".to_owned(), "read".to_owned()),
        ]
    );
}

/// agy's second review of M5.5c: Parcels go to an inbox in pieces of the bytes it takes, as
/// messages do.
#[tokio::test]
async fn parcels_are_delivered_in_pieces_an_inbox_takes() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("us".to_owned(), "prod-us".to_owned());
        b.max_bytes.insert("us".to_owned(), 300);
        b.parcels_out.insert(
            "us".to_owned(),
            vec![
                out("parcel", "p1", ("acme", "prod-us"), Some("orders")),
                out("parcel", "p2", ("acme", "prod-us"), Some("orders")),
            ],
        );
    });
    let mut postman = bus_postman(&fake, &[], keys(&dir, "own"), Vec::new(), 100);
    postman.round(Instant::now()).await;
    let calls = fake.0.lock().unwrap().parcel_calls.clone();
    assert_eq!(calls, [("us".to_owned(), 1), ("us".to_owned(), 1)]);
}

/// agy's second review of M5.5c: a deployment whose calls are put off after a silence isn't
/// delivered Parcels meanwhile (a dead one would hold every round for its timeout).
#[tokio::test]
async fn a_deployment_put_off_gets_no_parcels_meanwhile() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("us".to_owned(), "prod-us".to_owned());
    });
    let peer = keys(&dir, "peer");
    let kafka = FakeBus::default();
    let mut postman = bus_postman(
        &fake,
        &[("kafka", &kafka)],
        keys(&dir, "own"),
        vec![Peer::new("other", &[peer.public()])],
        100,
    );
    let now = Instant::now();
    postman.round(now).await;
    let at = postman
        .known
        .iter()
        .position(|k| k.target.name == "us")
        .unwrap();
    postman.known[at].calls_until = Some(now + Duration::from_secs(60));
    let wire = ParcelWire::Parcel {
        annotations: schedr_model::annotations::Annotations::default(),
        id: "p1".to_owned(),
        to_federation: "acme".to_owned(),
        to_sender: "prod-us".to_owned(),
        depot: "orders".to_owned(),
        key: None,
        in_reply_to: None,
        data: serde_json::json!(1),
        deadline: jiff::Timestamp::UNIX_EPOCH,
    };
    kafka.incoming(
        1,
        &bus::parcel_topic("schedr-", "acme"),
        peer_item(&peer, "other", &wire),
    );
    postman.round(now).await;
    assert_eq!(fake.0.lock().unwrap().parcel_calls, []);
}

/// agy's second review of M5.5c: a Parcel to a federation whose topic Kafka can't name isn't
/// published (never a bus failure), the others are; a publish accepted starts the bus's wait
/// over; one nobody reads is counted as unrouted, as a message's.
#[tokio::test]
async fn parcel_publishes_keep_the_buses_schedule() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let long = "f".repeat(240);
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.parcels_out.insert(
            "eu".to_owned(),
            vec![
                out("parcel", "p1", (&long, "prod-x"), Some("orders")),
                out("parcel", "p2", ("other", "prod-x"), Some("orders")),
            ],
        );
    });
    let kafka = FakeBus::default();
    kafka.with(|w| w.unrouted = true);
    let mut postman = bus_postman(
        &fake,
        &[("kafka", &kafka)],
        keys(&dir, "own"),
        Vec::new(),
        100,
    );
    postman.buses[0].wait = Duration::from_secs(40);
    postman.round(Instant::now()).await;
    let topics: Vec<String> = kafka.with(|w| w.published.iter().map(|p| p.0.clone()).collect());
    assert_eq!(topics, ["schedr-.post.other"]);
    assert_eq!(postman.buses[0].wait, Duration::ZERO);
    assert_eq!(postman.metrics.unrouted_count("kafka"), 1);
}

/// agy's second review of M5.5c: a Parcel nesting deeper than an inbox reads is dropped alone,
/// the others of its round delivered.
#[tokio::test]
async fn a_parcel_nesting_too_deep_is_dropped_alone() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let mut deep = out("parcel", "p1", ("acme", "prod-us"), Some("orders"));
    let mut data = serde_json::json!(1);
    for _ in 0..120 {
        data = serde_json::json!([data]);
    }
    deep.data = Some(data);
    fake.with(|b| {
        b.sender.insert("us".to_owned(), "prod-us".to_owned());
        b.parcels_out.insert(
            "us".to_owned(),
            vec![
                deep,
                out("parcel", "p2", ("acme", "prod-us"), Some("orders")),
            ],
        );
    });
    let mut postman = bus_postman(&fake, &[], keys(&dir, "own"), Vec::new(), 100);
    postman.round(Instant::now()).await;
    let ids: Vec<String> = fake
        .0
        .lock()
        .unwrap()
        .parcels_in
        .iter()
        .map(|(_, i)| i.id.clone())
        .collect();
    assert_eq!(ids, ["p2"]);
}

/// agy's third review of M5.5c: a deployment that went silent this round (its backoff set only
/// at the round's end) isn't delivered Parcels in it: only those heard from this round are.
#[tokio::test]
async fn a_deployment_silent_this_round_gets_no_parcels() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("us".to_owned(), "prod-us".to_owned());
    });
    let peer = keys(&dir, "peer");
    let kafka = FakeBus::default();
    let mut postman = bus_postman(
        &fake,
        &[("kafka", &kafka)],
        keys(&dir, "own"),
        vec![Peer::new("other", &[peer.public()])],
        100,
    );
    postman.round(Instant::now()).await;
    fake.with(|b| {
        b.down.insert("us".to_owned());
    });
    let wire = ParcelWire::Parcel {
        annotations: schedr_model::annotations::Annotations::default(),
        id: "p1".to_owned(),
        to_federation: "acme".to_owned(),
        to_sender: "prod-us".to_owned(),
        depot: "orders".to_owned(),
        key: None,
        in_reply_to: None,
        data: serde_json::json!(1),
        deadline: jiff::Timestamp::UNIX_EPOCH,
    };
    kafka.incoming(
        1,
        &bus::parcel_topic("schedr-", "acme"),
        peer_item(&peer, "other", &wire),
    );
    postman.round(Instant::now()).await;
    assert_eq!(fake.0.lock().unwrap().parcel_calls, []);
}

/// agy's fourth review of M5.5c: a deployment left out of message deliveries for its refusals,
/// its lease held by another copy (so it isn't asked its listening), still answered this round's
/// fetch: it gets Parcels.
#[tokio::test]
async fn a_deployment_refusing_messages_still_gets_parcels() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("us".to_owned(), "prod-us".to_owned());
    });
    let peer = keys(&dir, "peer");
    let kafka = FakeBus::default();
    let mut postman = bus_postman(
        &fake,
        &[("kafka", &kafka)],
        keys(&dir, "own"),
        vec![Peer::new("other", &[peer.public()])],
        100,
    );
    let now = Instant::now();
    postman.round(now).await;
    fake.with(|b| {
        b.held.insert("us".to_owned());
    });
    let at = postman
        .known
        .iter()
        .position(|k| k.target.name == "us")
        .unwrap();
    postman.known[at].out_until = Some(now + Duration::from_secs(600));
    let wire = ParcelWire::Parcel {
        annotations: schedr_model::annotations::Annotations::default(),
        id: "p1".to_owned(),
        to_federation: "acme".to_owned(),
        to_sender: "prod-us".to_owned(),
        depot: "orders".to_owned(),
        key: None,
        in_reply_to: None,
        data: serde_json::json!(1),
        deadline: jiff::Timestamp::UNIX_EPOCH,
    };
    kafka.incoming(
        1,
        &bus::parcel_topic("schedr-", "acme"),
        peer_item(&peer, "other", &wire),
    );
    postman.round(now).await;
    assert_eq!(fake.0.lock().unwrap().parcel_calls, [("us".to_owned(), 1)]);
}

/// B340 (decision note 119): a Parcel to its own federation is delivered here at once; it is
/// told carried to the deployment that sent it only once every bus took it, so it comes again
/// whole (and is published again) after a bus refused it.
#[tokio::test]
async fn a_parcel_is_told_carried_only_once_every_bus_took_it() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let parcel = || vec![out("parcel", "p1", ("acme", "prod-us"), Some("orders"))];
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.sender.insert("us".to_owned(), "prod-us".to_owned());
        b.parcels_out.insert("eu".to_owned(), parcel());
    });
    let (kafka, rabbit) = (FakeBus::default(), FakeBus::default());
    rabbit.with(|w| w.refusing = true);
    let mut postman = bus_postman(
        &fake,
        &[("kafka", &kafka), ("rabbit", &rabbit)],
        keys(&dir, "own"),
        Vec::new(),
        100,
    );
    let start = Instant::now();
    postman.round(start).await;
    assert_eq!(
        fake.0.lock().unwrap().parcels_in.len(),
        1,
        "delivered here at once"
    );
    assert_eq!(fake.0.lock().unwrap().carried, vec![], "one bus refused it");
    rabbit.with(|w| w.refusing = false);
    fake.with(|b| {
        b.parcels_out.insert("eu".to_owned(), parcel());
    });
    postman.round(start + Duration::from_secs(11)).await;
    assert_eq!(
        fake.0.lock().unwrap().carried,
        [("eu".to_owned(), "p1".to_owned())]
    );
}
