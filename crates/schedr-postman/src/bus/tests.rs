use pretty_assertions::assert_eq;
use rstest::rstest;

use super::*;

fn message(id: &str) -> BusMessage {
    BusMessage {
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
