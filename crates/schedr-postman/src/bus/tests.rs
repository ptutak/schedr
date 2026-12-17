use pretty_assertions::assert_eq;
use rstest::rstest;

use super::*;

fn message(id: &str) -> BusMessage {
    BusMessage {
        annotations: schedr_model::annotations::Annotations::default(),
        id: id.to_owned(),
        name: "orders.paid".to_owned(),
        key: "o-1".to_owned(),
        data: serde_json::json!({"total": 3}),
        at: jiff::Timestamp::UNIX_EPOCH,
    }
}

fn keys(dir: &tempfile::TempDir, name: &str) -> Keys {
    Keys::create(&dir.path().join(name)).unwrap()
}

/// What a signature covers, in its five parts.
fn sb(federation: &str, sender: &str, postman: &str, payload: &[u8], topic: &str) -> Vec<u8> {
    signed_bytes(&Signed {
        federation,
        sender,
        postman,
        payload,
        topic,
        kind: None,
    })
}

/// A reader of federation `federation` with id `p1`, its key `key`, trusting `peers`.
fn reader<'a>(federation: &'a str, key: Option<&'a str>, peers: &'a [Peer]) -> Reader<'a> {
    Reader {
        federation,
        id: "p1",
        key,
        peers,
    }
}

/// Decision notes 87 and 91: each part is prefixed by its length, so bytes moved from one to
/// the next sign something else.
#[test]
fn the_signed_bytes_tell_their_parts_apart() {
    assert_ne!(
        sb("acme", "eu", "p1", b"{}", "schedr-orders"),
        sb("acm", "eeu", "p1", b"{}", "schedr-orders")
    );
    assert_ne!(
        sb("acme", "eu", "p1", b"{}", "schedr-orders"),
        sb("acme", "eu", "p", b"1{}", "schedr-orders")
    );
    let bytes = sb("a", "", "p", b"xy", "t");
    assert_eq!(
        bytes,
        [
            &[0, 0, 0, 0, 0, 0, 0, 1][..],
            b"a",
            &[0; 8],
            &[0, 0, 0, 0, 0, 0, 0, 1],
            b"p",
            &[0, 0, 0, 0, 0, 0, 0, 2],
            b"xy",
            &[0, 0, 0, 0, 0, 0, 0, 1],
            b"t",
        ]
        .concat()
    );
}

/// Decision notes 57, 75 and 87: a message sealed by a peer opens verified, its federation
/// and sender kept, `own` where that federation is the reader's; the reader's own is dropped.
#[test]
fn a_sealed_message_opens_verified_for_a_peer_and_as_its_own_for_its_publisher() {
    let dir = tempfile::tempdir().unwrap();
    let alpha = keys(&dir, "alpha");
    let envelope = seal(
        &alpha,
        ("acme", "prod-eu", "p1"),
        &message("m1"),
        "schedr-orders",
    )
    .unwrap();
    assert_eq!(
        envelope
            .headers()
            .iter()
            .map(|(n, _)| *n)
            .collect::<Vec<_>>(),
        [FEDERATION, SENDER, POSTMAN, KEY_ID, SIGNATURE]
    );
    let peers = [Peer::new("acme", &[alpha.public()])];
    let Opened::Message(opened, None) =
        open(&envelope, "schedr-orders", &reader("beta", None, &peers))
    else {
        panic!("verified");
    };
    assert_eq!(
        opened,
        DeliveredMessage {
            id: "m1".to_owned(),
            name: "orders.paid".to_owned(),
            key: "o-1".to_owned(),
            data: serde_json::json!({"total": 3}),
            at: jiff::Timestamp::UNIX_EPOCH,
            federation: Some("acme".to_owned()),
            sender: Some("prod-eu".to_owned()),
            own: false,
        }
    );
    let Opened::Message(same, None) =
        open(&envelope, "schedr-orders", &reader("acme", None, &peers))
    else {
        panic!("verified");
    };
    assert!(same.own, "of the reader's own federation");
    let own = key_id(&alpha.public());
    assert_eq!(
        open(
            &envelope,
            "schedr-orders",
            &reader("acme", own.as_deref(), &peers)
        ),
        Opened::Own
    );
}

/// Decision notes 75 and 87: no signature, a key no peer lists, a signature over something
/// else (another topic, a changed payload or header): unverified, with no federation or
/// sender, saying why.
#[rstest]
#[case::unsigned(|e: &mut Envelope| e.signature = None, Unverified::Unsigned)]
#[case::no_sender(|e: &mut Envelope| e.sender = None, Unverified::Unsigned)]
#[case::unknown_key(|e: &mut Envelope| e.key_id = Some("0".repeat(64)), Unverified::UnknownKey)]
#[case::payload_changed(|e: &mut Envelope| e.payload = serde_json::to_vec(&message("m2")).unwrap(), Unverified::BadSignature)]
#[case::sender_changed(|e: &mut Envelope| e.sender = Some("prod-us".to_owned()), Unverified::BadSignature)]
#[case::federation_changed(|e: &mut Envelope| e.federation = Some("other".to_owned()), Unverified::BadSignature)]
#[case::not_base64(|e: &mut Envelope| e.signature = Some("***".to_owned()), Unverified::BadSignature)]
fn what_doesnt_verify_is_unverified(#[case] change: fn(&mut Envelope), #[case] why: Unverified) {
    let dir = tempfile::tempdir().unwrap();
    let alpha = keys(&dir, "alpha");
    let mut envelope = seal(
        &alpha,
        ("acme", "prod-eu", "p1"),
        &message("m1"),
        "schedr-orders",
    )
    .unwrap();
    change(&mut envelope);
    let peers = [Peer::new("acme", &[alpha.public()])];
    let Opened::Message(opened, Some(found)) =
        open(&envelope, "schedr-orders", &reader("acme", None, &peers))
    else {
        panic!("unverified");
    };
    assert_eq!(found, why);
    assert_eq!(
        (opened.federation, opened.sender, opened.own),
        (None, None, false)
    );
}

/// Decision note 87: the topic is signed, so an envelope replayed on another topic doesn't
/// verify; a peer listing two keys (rotation) verifies with either.
#[test]
fn a_message_replayed_on_another_topic_doesnt_verify_and_a_rotated_key_does() {
    let dir = tempfile::tempdir().unwrap();
    let (old, new) = (keys(&dir, "old"), keys(&dir, "new"));
    let peers = [Peer::new("acme", &[old.public(), new.public()])];
    for key in [&old, &new] {
        let envelope = seal(key, ("acme", "eu", "p1"), &message("m1"), "schedr-orders").unwrap();
        assert!(matches!(
            open(&envelope, "schedr-orders", &reader("x", None, &peers)),
            Opened::Message(_, None)
        ));
        assert!(matches!(
            open(&envelope, "schedr-refunds", &reader("x", None, &peers)),
            Opened::Message(_, Some(Unverified::BadSignature))
        ));
    }
}

/// What isn't a message is dropped, saying why.
#[test]
fn a_payload_that_isnt_a_message_is_bad() {
    let envelope = Envelope {
        payload: b"[1]".to_vec(),
        ..Envelope::default()
    };
    let Opened::Bad(why) = open(&envelope, "t", &reader("acme", None, &[])) else {
        panic!("bad");
    };
    assert!(why.starts_with("its payload isn't a message"), "{why}");
}

/// A key's fingerprint: SHA-256 of its bytes, hex; shortened to 12 digits for people; none for
/// what isn't base64.
#[test]
fn a_keys_fingerprint_is_its_sha256() {
    let id = key_id("AAAA").unwrap();
    assert_eq!(
        id,
        "709e80c88487a2411e1ee4dfb9f22a861492d20c4765150c0c794abd70f8147c"
    );
    assert_eq!(short(&id), "709e80c88487");
    assert_eq!(short("abc"), "abc");
    assert_eq!(key_id("***"), None);
    assert_eq!(Peer::new("p", &["***".to_owned()]).keys, []);
}

/// Decision notes 59 and 73: Kafka's topic is the prefix and the name's first segment,
/// RabbitMQ's routing key the prefixed name; a part after the prefix starting with `.` is
/// reserved.
#[test]
fn topics_routing_keys_and_reserved_ones() {
    assert_eq!(kafka_topic("schedr-", "orders.paid"), "schedr-orders");
    assert_eq!(kafka_topic("schedr-", "orders"), "schedr-orders");
    assert_eq!(kafka_topic("x.", "orders.eu.paid"), "x.orders");
    assert_eq!(routing_key("schedr-", "orders.paid"), "schedr-orders.paid");
    assert!(reserved("schedr-", "schedr-.reports"));
    assert!(!reserved("schedr-", "schedr-orders"));
    assert!(!reserved("schedr-", "other-.reports"));
}

/// Headers set by name; one not ours ignored.
#[test]
fn headers_are_set_by_name() {
    let mut envelope = Envelope::default();
    envelope.set_header(SENDER, "eu".to_owned());
    envelope.set_header("x-other", "no".to_owned());
    assert_eq!(envelope.headers(), [(SENDER, "eu")]);
}

/// Grok's review of M5.4e: a header naming this postman's key proves nothing; without a
/// signature that verifies it is unverified, delivered, never dropped as its own.
#[test]
fn a_forged_own_key_id_is_unverified_not_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let alpha = keys(&dir, "alpha");
    let mut envelope = seal(
        &alpha,
        ("acme", "prod-eu", "p1"),
        &message("m1"),
        "schedr-orders",
    )
    .unwrap();
    envelope.signature = None;
    let own = key_id(&alpha.public());
    let peers = [Peer::new("acme", &[alpha.public()])];
    assert!(matches!(
        open(
            &envelope,
            "schedr-orders",
            &reader("acme", own.as_deref(), &peers)
        ),
        Opened::Message(_, Some(Unverified::Unsigned))
    ));
}

/// Decision note 91: its own is its key and its id; another postman sharing its key is a peer,
/// and the postman's id is signed, so changing it doesn't verify.
#[test]
fn its_own_is_its_key_and_its_id() {
    let dir = tempfile::tempdir().unwrap();
    let alpha = keys(&dir, "alpha");
    let own = key_id(&alpha.public());
    let peers = [Peer::new("acme", &[alpha.public()])];
    let mine = seal(
        &alpha,
        ("acme", "eu", "p1"),
        &message("m1"),
        "schedr-orders",
    )
    .unwrap();
    let theirs = seal(
        &alpha,
        ("acme", "eu", "p2"),
        &message("m2"),
        "schedr-orders",
    )
    .unwrap();
    assert_eq!(
        open(
            &mine,
            "schedr-orders",
            &reader("acme", own.as_deref(), &peers)
        ),
        Opened::Own
    );
    assert!(matches!(
        open(
            &theirs,
            "schedr-orders",
            &reader("acme", own.as_deref(), &peers)
        ),
        Opened::Message(_, None)
    ));
    let mut renamed = theirs;
    renamed.postman = Some("p1".to_owned());
    assert!(matches!(
        open(
            &renamed,
            "schedr-orders",
            &reader("acme", own.as_deref(), &peers)
        ),
        Opened::Message(_, Some(Unverified::BadSignature))
    ));
}

/// Decision 549: a Parcel's kind is signed after the five parts; a message has none, so its
/// bytes, and every signature a 1.4.0 postman made, are as before.
#[test]
fn a_kind_is_signed_after_the_five_parts_and_a_message_has_none() {
    let five = sb("f", "s", "p", b"x", "t");
    let with_kind = signed_bytes(&Signed {
        federation: "f",
        sender: "s",
        postman: "p",
        payload: b"x",
        topic: "t",
        kind: Some("probe"),
    });
    assert_eq!(with_kind[..five.len()], five[..]);
    let mut tail = 5_u64.to_be_bytes().to_vec();
    tail.extend_from_slice(b"probe");
    assert_eq!(with_kind[five.len()..], tail[..]);
}

fn probe() -> ParcelWire {
    ParcelWire::Probe {
        id: "p1".to_owned(),
        to_federation: "acme".to_owned(),
        to_sender: "us".to_owned(),
        deadline: jiff::Timestamp::UNIX_EPOCH,
    }
}

#[test]
fn a_parcel_opens_verified_only_and_its_kind_must_be_its_payloads() {
    let dir = tempfile::tempdir().unwrap();
    let peer = keys(&dir, "peer");
    let peers = [Peer::new("other", &[peer.public()])];
    let topic = parcel_topic("schedr-", "acme");
    let envelope = seal_parcel(&peer, ("other", "x", "pp"), &probe(), &topic).unwrap();
    let opened = open_parcel(&envelope, &topic, &reader("acme", None, &peers));
    assert_eq!(
        opened,
        OpenedParcel::Verified(Box::new(probe()), "other".to_owned(), "x".to_owned())
    );
    // On another topic the signature doesn't hold.
    let elsewhere = open_parcel(
        &envelope,
        "schedr-.post.evil",
        &reader("acme", None, &peers),
    );
    assert_eq!(
        elsewhere,
        OpenedParcel::Unverified(Unverified::BadSignature)
    );
    // A kind header changed breaks the signature too.
    let mut relabelled = envelope.clone();
    relabelled.kind = Some("parcel".to_owned());
    assert_eq!(
        open_parcel(&relabelled, &topic, &reader("acme", None, &peers)),
        OpenedParcel::Unverified(Unverified::BadSignature)
    );
    // An unknown key: dropped, never delivered unverified as a message would be.
    assert_eq!(
        open_parcel(&envelope, &topic, &reader("acme", None, &[])),
        OpenedParcel::Unverified(Unverified::UnknownKey)
    );
}

#[test]
fn a_signed_kind_that_isnt_its_payloads_is_not_a_parcel() {
    let dir = tempfile::tempdir().unwrap();
    let peer = keys(&dir, "peer");
    let peers = [Peer::new("other", &[peer.public()])];
    let topic = parcel_topic("schedr-", "acme");
    // Signed as a `parcel` but carrying a probe: the payload's tag decides nothing alone.
    let payload = serde_json::to_vec(&probe()).unwrap();
    let signature = peer.sign(&signed_bytes(&Signed {
        federation: "other",
        sender: "x",
        postman: "pp",
        payload: &payload,
        topic: &topic,
        kind: Some("parcel"),
    }));
    let envelope = Envelope {
        payload,
        federation: Some("other".to_owned()),
        sender: Some("x".to_owned()),
        postman: Some("pp".to_owned()),
        key_id: key_id(&peer.public()),
        signature: Some(base64::engine::general_purpose::STANDARD.encode(signature)),
        kind: Some("parcel".to_owned()),
    };
    let opened = open_parcel(&envelope, &topic, &reader("acme", None, &peers));
    assert!(
        matches!(opened, OpenedParcel::Bad(ref why) if why.contains("isn't its payload's")),
        "{opened:?}"
    );
}

#[test]
fn a_parcel_topic_is_reserved_under_its_prefix() {
    assert_eq!(parcel_topic("schedr-", "acme-eu"), "schedr-.post.acme-eu");
    assert!(reserved("schedr-", &parcel_topic("schedr-", "acme-eu")));
}

/// Decision note 108 (Grok's security review of M5.5c): a trusted peer's key signs only as its
/// own federation, its peer entry's name. Signed as another (or as the reader's own), a
/// message is unverified and a Parcel dropped; a key two entries list verifies as either.
#[test]
fn a_peers_key_signs_only_as_its_own_federation() {
    let dir = tempfile::tempdir().unwrap();
    let globex = keys(&dir, "globex");
    let peers = [
        Peer::new("globex", &[globex.public()]),
        Peer::new("acme", &[keys(&dir, "acme").public()]),
    ];
    for federation in ["globex", "acme", "reader"] {
        let envelope = seal(
            &globex,
            (federation, "prod", "p1"),
            &message("m1"),
            "schedr-orders",
        )
        .unwrap();
        let Opened::Message(opened, found) =
            open(&envelope, "schedr-orders", &reader("reader", None, &peers))
        else {
            panic!("not a message")
        };
        if federation == "globex" {
            assert_eq!(
                (found, opened.federation.as_deref()),
                (None, Some("globex"))
            );
        } else {
            assert_eq!(
                (found, opened.federation, opened.own),
                (Some(Unverified::OtherFederation), None, false),
                "globex's key signing as {federation}"
            );
        }
    }
    let topic = parcel_topic("schedr-", "reader");
    let as_acme = seal_parcel(&globex, ("acme", "prod", "p1"), &probe(), &topic).unwrap();
    assert_eq!(
        open_parcel(&as_acme, &topic, &reader("reader", None, &peers)),
        OpenedParcel::Unverified(Unverified::OtherFederation)
    );
    // A key listed under two entries (moved between federations) verifies as either.
    let shared = [
        Peer::new("globex", &[globex.public()]),
        Peer::new("acme", &[globex.public()]),
    ];
    assert!(matches!(
        open_parcel(&as_acme, &topic, &reader("reader", None, &shared)),
        OpenedParcel::Verified(..)
    ));
}

/// What a Parcel topic carried, signed by `peer` as `kind` with `payload` as it is.
pub(crate) fn signed_as(
    peer: &Keys,
    kind: &str,
    payload: &serde_json::Value,
    topic: &str,
) -> Envelope {
    let payload = serde_json::to_vec(payload).unwrap();
    let signature = peer.sign(&signed_bytes(&Signed {
        federation: "other",
        sender: "x",
        postman: "pp",
        payload: &payload,
        topic,
        kind: Some(kind),
    }));
    Envelope {
        payload,
        federation: Some("other".to_owned()),
        sender: Some("x".to_owned()),
        postman: Some("pp".to_owned()),
        key_id: key_id(&peer.public()),
        signature: Some(base64::engine::general_purpose::STANDARD.encode(signature)),
        kind: Some(kind.to_owned()),
    }
}

/// Decision note 131: every kind accepts a field it doesn't know, annotations of any shape among
/// them; a kind it doesn't know is told apart from what isn't a Parcel's.
#[test]
fn a_parcel_item_accepts_fields_it_doesnt_know_and_names_an_unknown_kind() {
    let dir = tempfile::tempdir().unwrap();
    let peer = keys(&dir, "peer");
    let peers = [Peer::new("other", &[peer.public()])];
    let topic = parcel_topic("schedr-", "acme");
    let open = |kind: &str, payload: &serde_json::Value| {
        let envelope = signed_as(&peer, kind, payload, &topic);
        open_parcel(&envelope, &topic, &reader("acme", None, &peers))
    };
    let to = serde_json::json!({"id": "p1", "to_federation": "acme", "to_sender": "us",
        "deadline": "2026-12-17T10:00:00Z", "depot": "orders", "in_reply_to": "p0", "data": 1,
        "parcel_id": "p1", "said": "read", "at": "2026-12-17T10:00:00Z"});
    for kind in ParcelWire::KINDS {
        let mut payload = to.clone();
        payload["kind"] = kind.into();
        payload["newer"] = serde_json::json!({"any": ["thing"]});
        payload["annotations"] = serde_json::json!({"of any": 3});
        let opened = open(kind, &payload);
        assert!(
            matches!(&opened, OpenedParcel::Verified(wire, ..) if wire.kind() == kind),
            "{kind}: {opened:?}"
        );
    }
    let mut payload = to;
    payload["kind"] = "recall".into();
    assert_eq!(
        open("recall", &payload),
        OpenedParcel::UnknownKind("recall".to_owned())
    );
}

/// Decision 556: annotations travel in the signed JSON, one without them as before; a reader
/// verifies the bytes with them and reads none, whatever their shape.
#[test]
fn a_messages_annotations_are_signed_and_never_read() {
    let dir = tempfile::tempdir().unwrap();
    let peer = keys(&dir, "peer");
    let peers = [Peer::new("other", &[peer.public()])];
    let annotated = BusMessage {
        annotations: Annotations::from_pairs(&["trace.id=ab".to_owned()]).unwrap(),
        ..message("m1")
    };
    let topic = kafka_topic("schedr-", "orders.paid");
    let mut envelope = seal(&peer, ("other", "x", "pp"), &annotated, &topic).unwrap();
    let json = String::from_utf8(envelope.payload.clone()).unwrap();
    assert!(
        json.ends_with(r#""annotations":{"trace.id":"ab"}}"#),
        "{json}"
    );
    let bare = serde_json::to_string(&message("m1")).unwrap();
    assert!(!bare.contains("annotations"), "{bare}");
    let of = |envelope: &Envelope| open(envelope, &topic, &reader("acme", None, &peers));
    // What an inbox is given has no field for them.
    assert!(
        matches!(of(&envelope), Opened::Message(m, None) if m.id == "m1"),
        "{envelope:?}"
    );
    // Changed on the way: no longer what was signed.
    envelope.payload = json.replace("ab", "cd").into_bytes();
    assert!(
        matches!(
            of(&envelope),
            Opened::Message(_, Some(Unverified::BadSignature))
        ),
        "{envelope:?}"
    );
}
