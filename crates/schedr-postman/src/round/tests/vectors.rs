//! The wire's test vectors (`messages/bus/wire`, decisions 554 and 556): what schedr signs, opens,
//! folds and computes, written to `go/testdata/wire.json` for every other implementation to check
//! itself against (the Go library first). This test fails when schedr's own answers change; a
//! change meant (additive only: never the bytes signed today) is written with
//! `SCHEDR_WRITE_VECTORS=1 cargo nextest run -p schedr-postman vectors`.

use base64::Engine as _;
use serde_json::{Value, json};

use crate::bus::{self, BusMessage, Opened, OpenedParcel, ParcelWire, Peer, Reader, Signed};
use crate::keys::Keys;
use schedr_api::parcels::{CopyAnswer, InAnswer};
use schedr_model::annotations::Annotations;

const FILE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../go/testdata/wire.json");

/// The key pair of 32 bytes `seed`, its PEM file's text too: fixed, so its signatures are.
fn fixed(dir: &tempfile::TempDir, seed: u8) -> (Keys, String) {
    use std::os::unix::fs::PermissionsExt as _;
    let mut der = vec![
        0x30, 0x2e, 2, 1, 0, 0x30, 5, 6, 3, 0x2b, 0x65, 0x70, 4, 0x22, 4, 0x20,
    ];
    der.extend([seed; 32]);
    let pem = format!(
        "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
        base64::engine::general_purpose::STANDARD.encode(der)
    );
    let path = dir.path().join(format!("{seed}.pem"));
    std::fs::write(&path, &pem).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    (Keys::read(&path).unwrap(), pem)
}

const PARCEL: &str = "0193a000-0000-7000-8000-000000000001";
const ANSWERED: &str = "0193a000-0000-7000-8000-000000000002";
const DEADLINE: &str = "2026-12-18T10:00:00Z";

fn at(text: &str) -> jiff::Timestamp {
    text.parse().unwrap()
}

fn annotated() -> Annotations {
    Annotations::from_pairs(&["trace.id=ab\u{e9}<&>".to_owned(), "hop=1".to_owned()]).unwrap()
}

/// Every item a Parcel topic carries, by name; each is one the Go library writes byte for byte.
fn items() -> Vec<(&'static str, ParcelWire)> {
    let (id, to_federation, to_sender) =
        (PARCEL.to_owned(), "acme".to_owned(), "prod-us".to_owned());
    let receipt = |said: &str, reason: Option<&str>, dag: Option<&str>| ParcelWire::Receipt {
        parcel_id: PARCEL.to_owned(),
        to_federation: "acme".to_owned(),
        to_sender: "prod-us".to_owned(),
        said: said.to_owned(),
        reason: reason.map(str::to_owned),
        dag: dag.map(str::to_owned),
        at: at("2026-12-17T10:00:00.123456Z"),
    };
    let parcel =
        |key: Option<&str>, refers: Option<&str>, data: Value, annotations| ParcelWire::Parcel {
            id: id.clone(),
            to_federation: to_federation.clone(),
            to_sender: to_sender.clone(),
            depot: "orders.eu".to_owned(),
            key: key.map(str::to_owned),
            in_reply_to: refers.map(str::to_owned),
            data,
            deadline: at(DEADLINE),
            annotations,
        };
    let odd = json!({"text": "\u{1}\u{8}\u{c}\n\"\\/<>&\u{7f}\u{e9}\u{1f600}",
        "numbers": [0, -1, 1.5, 12_345_678_901_234_567_890_u64], "none": null});
    vec![
        (
            "a Parcel",
            parcel(Some("o-1"), Some(ANSWERED), odd, annotated()),
        ),
        (
            "a Parcel of the least",
            parcel(None, None, Value::Null, Annotations::default()),
        ),
        (
            "a reply",
            ParcelWire::Reply {
                id: id.clone(),
                to_federation: to_federation.clone(),
                to_sender: to_sender.clone(),
                in_reply_to: ANSWERED.to_owned(),
                key: Some("o-1".to_owned()),
                data: json!({"ok": true}),
                deadline: at(DEADLINE),
                annotations: annotated(),
            },
        ),
        (
            "a probe",
            ParcelWire::Probe {
                id,
                to_federation,
                to_sender,
                deadline: at(DEADLINE),
            },
        ),
        ("a delivered receipt", receipt("delivered", None, None)),
        ("a copy's read", receipt("read", None, Some("intake"))),
        (
            "a refused receipt with no delivered before it",
            receipt("refused", Some("no such customer"), None),
        ),
        (
            "a copy's refused",
            receipt("refused", Some("no such customer"), Some("intake")),
        ),
        ("a hint", receipt("not_here", Some("no_depot"), None)),
        (
            "a word not known",
            receipt("postponed", Some("later"), None),
        ),
    ]
}

/// What this deployment's reader makes of an envelope, as the vectors say it: what is opened, or
/// why not. By its topic first, as `take_read` goes.
fn opened(envelope: &bus::Envelope, topic: &str, reader: &Reader<'_>) -> Value {
    if topic != bus::parcel_topic("schedr-", reader.federation) {
        if bus::reserved("schedr-", topic) {
            return json!({"dropped": "misplaced"});
        }
        return match bus::open(envelope, topic, reader) {
            Opened::Own => json!({"dropped": "own"}),
            Opened::Bad(_) => json!({"dropped": "malformed"}),
            Opened::Message(message, _) if bus::kafka_topic("schedr-", &message.name) != topic => {
                json!({"dropped": "misplaced"})
            }
            Opened::Message(message, why) => json!({
                "message": {"id": message.id, "name": message.name, "key": message.key,
                    "data": message.data, "at": message.at},
                "from": message.federation.zip(message.sender).map(|(f, s)| format!("{f}/{s}")),
                "own": message.own, "unverified": why.map(bus::Unverified::label),
            }),
        };
    }
    match bus::open_parcel(envelope, topic, reader) {
        OpenedParcel::Own => json!({"dropped": "own"}),
        OpenedParcel::Bad(_) => json!({"dropped": "malformed"}),
        OpenedParcel::UnknownKind(kind) => json!({"dropped": "unknown_kind", "kind": kind}),
        OpenedParcel::Unverified(why) => json!({"dropped": "unverified", "why": why.label()}),
        OpenedParcel::Verified(wire, federation, sender) => {
            json!({"item": wire, "from": format!("{federation}/{sender}")})
        }
    }
}

struct Vectors<'a> {
    own: &'a Keys,
    peer: &'a Keys,
    stranger: &'a Keys,
    peers: Vec<Peer>,
    own_id: String,
    said: Vec<Value>,
}

impl Vectors<'_> {
    /// `envelope` read on `topic`, as a vector `name`.
    fn add(&mut self, name: &str, envelope: &bus::Envelope, topic: &str) {
        self.vector(name, envelope, topic, false);
    }

    /// [`Self::add`] of one a postman made as it is: what another implementation makes too, byte
    /// for byte.
    fn made(&mut self, name: &str, envelope: &bus::Envelope, topic: &str) {
        self.vector(name, envelope, topic, true);
    }

    fn vector(&mut self, name: &str, envelope: &bus::Envelope, topic: &str, sealed: bool) {
        let reader = Reader {
            federation: "acme",
            id: "acme-postman",
            key: Some(&self.own_id),
            peers: &self.peers,
        };
        let text = |value: &Option<String>| value.clone().unwrap_or_default();
        let (federation, sender, postman) = (
            text(&envelope.federation),
            text(&envelope.sender),
            text(&envelope.postman),
        );
        let signed = bus::signed_bytes(&Signed {
            federation: &federation,
            sender: &sender,
            postman: &postman,
            payload: &envelope.payload,
            topic,
            kind: envelope.kind.as_deref(),
        });
        let engine = &base64::engine::general_purpose::STANDARD;
        let headers: serde_json::Map<String, Value> = envelope
            .headers()
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value.into()))
            .collect();
        self.said.push(json!({
            "name": name, "sealed": sealed, "topic": topic, "headers": headers,
            "payload": engine.encode(&envelope.payload), "signed": engine.encode(signed),
            "opened": opened(envelope, topic, &reader),
        }));
    }

    /// `payload`, signed by `keys` as `federation`, on `topic`, its kind `kind`.
    fn signed(
        keys: &Keys,
        federation: &str,
        (kind, payload): (Option<&str>, &[u8]),
        topic: &str,
    ) -> bus::Envelope {
        let signature = keys.sign(&bus::signed_bytes(&Signed {
            federation,
            sender: "prod-eu",
            postman: "other-postman",
            payload,
            topic,
            kind,
        }));
        bus::Envelope {
            payload: payload.to_vec(),
            federation: Some(federation.to_owned()),
            sender: Some("prod-eu".to_owned()),
            postman: Some("other-postman".to_owned()),
            key_id: bus::key_id(&keys.public()),
            signature: Some(base64::engine::general_purpose::STANDARD.encode(signature)),
            kind: kind.map(str::to_owned),
        }
    }

    /// The messages: what a postman publishes, and what it makes of what isn't as it should be.
    fn messages(&mut self) {
        let topic = bus::kafka_topic("schedr-", "orders.paid");
        let message = |annotations| BusMessage {
            id: PARCEL.to_owned(),
            name: "orders.paid".to_owned(),
            key: "o-1".to_owned(),
            data: json!({"n": 1}),
            at: at("2026-12-17T10:00:00.5Z"),
            annotations,
        };
        let origin = ("other", "prod-eu", "other-postman");
        let plain = bus::seal(self.peer, origin, &message(Annotations::default()), &topic).unwrap();
        self.made("a message", &plain, &topic);
        let noted = bus::seal(self.peer, origin, &message(annotated()), &topic).unwrap();
        self.made("an annotated message", &noted, &topic);
        self.add("a message moved to another topic", &plain, "schedr-refunds");
        let refunds = "schedr-refunds";
        let posed = bus::seal(self.peer, origin, &message(Annotations::default()), refunds);
        self.add(
            "a message signed for another topic",
            &posed.unwrap(),
            refunds,
        );
        let reserved = bus::parcel_topic("schedr-", "other");
        let posed = bus::seal(
            self.peer,
            origin,
            &message(Annotations::default()),
            &reserved,
        );
        self.add("a message on a reserved topic", &posed.unwrap(), &reserved);
        let mut changed = plain.clone();
        changed.sender = Some("prod-us".to_owned());
        self.add("a message changed on its way", &changed, &topic);
        let mut unsigned = plain.clone();
        unsigned.signature = None;
        self.add("a message with no signature", &unsigned, &topic);
        let strange = bus::seal(
            self.stranger,
            origin,
            &message(Annotations::default()),
            &topic,
        );
        self.add("a message of a key nobody lists", &strange.unwrap(), &topic);
        let posing = ("third", "prod-eu", "other-postman");
        let posing = bus::seal(self.peer, posing, &message(Annotations::default()), &topic);
        self.add("a message as another federation", &posing.unwrap(), &topic);
        let mine = ("acme", "prod-us", "acme-postman");
        let own = bus::seal(self.own, mine, &message(Annotations::default()), &topic).unwrap();
        self.made("its own message", &own, &topic);
        let twin = ("acme", "prod-us", "acme-second");
        let twin = bus::seal(self.own, twin, &message(Annotations::default()), &topic).unwrap();
        self.add("a message of its federation's other postman", &twin, &topic);
        let grown =
            br#"{"newer":{"any":1},"id":"0193a000-0000-7000-8000-000000000001","name":"orders","key":"k","at":"2026-12-17T10:00:00Z"}"#;
        let grown = Self::signed(self.peer, "other", (None, grown), &topic);
        self.add("a message with a field not known", &grown, &topic);
        // What data either reads: a number past a 64-bit one, and levels past the JSON reader's.
        for (what, data) in [
            ("a number too large", "1e400".to_owned()),
            (
                "data of the most levels",
                "[".repeat(126) + &"]".repeat(126),
            ),
            ("data of one level more", "[".repeat(127) + &"]".repeat(127)),
        ] {
            let of = format!(
                r#"{{"id":"{PARCEL}","name":"orders.paid","key":"k","at":"2026-12-17T10:00:00Z","data":{data}}}"#
            );
            let of = Self::signed(self.peer, "other", (None, of.as_bytes()), &topic);
            self.add(&format!("a message with {what}"), &of, &topic);
        }
        let broken = Self::signed(self.peer, "other", (None, b"[1]"), &topic);
        self.add("what isn't a message", &broken, &topic);
    }

    /// The Parcel topic's items, alike.
    fn items(&mut self) {
        let topic = bus::parcel_topic("schedr-", "acme");
        let origin = ("other", "prod-eu", "other-postman");
        for (name, wire) in items() {
            let envelope = bus::seal_parcel(self.peer, origin, &wire, &topic).unwrap();
            self.made(name, &envelope, &topic);
            if !name.ends_with("the least") && (name.len() < 10 || name == "a delivered receipt") {
                // Each kind with fields it doesn't know, one annotations of no known shape.
                let mut grown: Value = serde_json::from_slice(&envelope.payload).unwrap();
                grown["newer"] = json!({"any": ["thing"]});
                grown["annotations"] = json!({"of any": 3});
                let grown = serde_json::to_vec(&grown).unwrap();
                let grown = Self::signed(self.peer, "other", (Some(wire.kind()), &grown), &topic);
                self.add(&format!("{name} with fields not known"), &grown, &topic);
            }
        }
        let recall = json!({"kind": "recall", "id": PARCEL, "to_federation": "acme",
            "to_sender": "prod-us"});
        let recall = serde_json::to_vec(&recall).unwrap();
        let recall = Self::signed(self.peer, "other", (Some("recall"), &recall), &topic);
        self.add("an item of a kind not known", &recall, &topic);
        let (_, probe) = items().swap_remove(3);
        let sealed = bus::seal_parcel(self.peer, origin, &probe, &topic).unwrap();
        let other = Self::signed(
            self.peer,
            "other",
            (Some("parcel"), &sealed.payload),
            &topic,
        );
        self.add("a kind signed other than its payload's", &other, &topic);
        let mut swapped = sealed.clone();
        swapped.kind = Some("parcel".to_owned());
        self.add("a kind changed on its way", &swapped, &topic);
        let mut none = sealed.clone();
        none.kind = None;
        self.add("a kind lost on its way", &none, &topic);
        self.add("an item on another topic", &sealed, "schedr-.post.other");
        let messages = "schedr-orders";
        let posed = bus::seal_parcel(self.peer, origin, &probe, messages).unwrap();
        self.add("an item signed for a message's topic", &posed, messages);
        let strange = bus::seal_parcel(self.stranger, origin, &probe, &topic).unwrap();
        self.add("an item of a key nobody lists", &strange, &topic);
        let mine = ("acme", "prod-us", "acme-postman");
        let own = bus::seal_parcel(self.own, mine, &probe, &topic).unwrap();
        self.made("its own item", &own, &topic);
        let twice = br#"{"kind":"probe","id":"a","id":"b","to_federation":"acme","to_sender":"s","deadline":"2026-12-18T10:00:00Z"}"#;
        let twice = Self::signed(self.peer, "other", (Some("probe"), twice), &topic);
        self.add("an item naming one field twice", &twice, &topic);
        let cased = br#"{"kind":"probe","ID":"a","to_federation":"acme","to_sender":"s","deadline":"2026-12-18T10:00:00Z"}"#;
        let cased = Self::signed(self.peer, "other", (Some("probe"), cased), &topic);
        self.add("an item with a field in other letters", &cased, &topic);
    }
}

/// What data of each text takes, as its limits count it ([`data_problem`]).
///
/// [`data_problem`]: schedr_model::parcels::data_problem
fn sizes() -> Vec<Value> {
    [
        "null",
        "[true, false, null]",
        r#"{ "a": [1, 2, {"b": "c"}], "d": {}, "e": [] }"#,
        r#""\u00e9 \ud83d\ude00 \u0001 \u007f \n \/ \" \\ \b\f\r\t <>&""#,
        "[-0, 0, -0.0, 0.0, 1.0, 1.50, 100, 1e2, 1E+2]",
        "[18446744073709551615, 18446744073709551616, -9223372036854775808, -9223372036854775809]",
        r#"{"a": 0, "b": [1], "a": "kept", "b": {}}"#,
        "[1e15, 1e16, 123456789012345678e0, 1e17, 1.5e16, 1.7976931348623157e308, 5e-324, 1e-400]",
        "[0.1, 0.001, 0.0001, 0.00001, 0.000001234, 1.5e-5, 1.5e-6, -1.5e-7, 1e-10, 12345.678]",
    ]
    .iter()
    .map(|text| {
        let read: Value = serde_json::from_str(text).unwrap();
        json!({"data": text, "size": serde_json::to_vec(&read).unwrap().len()})
    })
    .collect()
}

/// Times as RFC 3339 lets them be written, each with what is read.
fn times() -> Value {
    [
        "2026-12-17T10:00:00Z",
        "2026-12-17t10:00:00.5z",
        "2026-12-17 10:00:00Z",
        "2026-12-17T12:00:00.123456789+02:00",
        "2016-12-31T23:59:60Z",
        "2016-12-31T23:59:60.5Z",
        "2026-12-17T10:00:00-00:00",
    ]
    .iter()
    .map(|text| {
        (
            (*text).to_owned(),
            json!(text.parse::<jiff::Timestamp>().unwrap()),
        )
    })
    .collect::<serde_json::Map<_, _>>()
    .into()
}

/// What answers of deployments sharing a name come to ([`merged`]).
fn folds() -> Vec<Value> {
    let copy = |dag: &str, said: &str, reason: Option<&str>| CopyAnswer {
        dag: dag.to_owned(),
        said: said.to_owned(),
        reason: reason.map(str::to_owned),
    };
    let answer = |said: &str, reason: Option<&str>, copies: Vec<CopyAnswer>| InAnswer {
        id: PARCEL.to_owned(),
        said: said.to_owned(),
        reason: reason.map(str::to_owned),
        copies,
    };
    let no = Some("no such customer");
    [
        ("nothing", vec![]),
        ("one delivered", vec![answer("delivered", None, vec![])]),
        (
            "presence over hints",
            vec![
                answer("not_here", Some("no_depot"), vec![]),
                answer("delivered", None, vec![]),
                answer("full", None, vec![]),
            ],
        ),
        (
            "each state and copy once",
            vec![
                answer("partly_read", None, vec![copy("a", "read", None)]),
                answer(
                    "partly_read",
                    None,
                    vec![copy("a", "read", None), copy("b", "read", None)],
                ),
                answer("read", None, vec![copy("b", "read", None)]),
            ],
        ),
        (
            "refused",
            vec![answer("refused", no, vec![copy("a", "refused", no)])],
        ),
        (
            "an item not read, as 1.5 said it",
            vec![answer("refused", Some("its ID isn't a UUID"), vec![])],
        ),
        (
            "an item not read",
            vec![answer("unreadable", Some("its ID isn't a UUID"), vec![])],
        ),
        (
            "expired beside a refused copy",
            vec![answer(
                "partly_read_final",
                None,
                vec![
                    copy("a", "read", None),
                    copy("b", "refused", no),
                    copy("c", "expired", Some("aged")),
                ],
            )],
        ),
        (
            "full over not here",
            vec![
                answer("not_here", Some("no_depot"), vec![]),
                answer("full", None, vec![]),
            ],
        ),
        (
            "the first not here",
            vec![
                answer("not_here", Some("too_far"), vec![]),
                answer("not_here", Some("no_depot"), vec![]),
            ],
        ),
    ]
    .into_iter()
    .map(|(name, answers)| {
        let merged: Vec<Value> = super::super::parcels::merged(&answers)
            .into_iter()
            .map(|(said, reason, dag)| json!({"said": said, "reason": reason, "dag": dag}))
            .collect();
        json!({"name": name, "answers": answers, "merged": merged})
    })
    .collect()
}

/// Parcels' IDs as schedr computes them (`parcels/addressing/id`).
fn ids() -> Vec<Value> {
    use schedr_db::parcels::{Sent, SentFrom, parcel_id};
    let run = schedr_model::RunId::new(ANSWERED);
    let task = schedr_model::TaskId::new("ship").unwrap();
    let content = r#"{"to":"a/b","depot":"d","data":1}"#;
    [
        ("node", false, None, None, SentFrom::Node),
        (
            "key",
            false,
            Some("o-1"),
            None,
            SentFrom::Code(Sent::Key("o-1")),
        ),
        (
            "key",
            true,
            Some("o-1"),
            None,
            SentFrom::Cleanup(Sent::Key("o-1")),
        ),
        (
            "content",
            false,
            Some(content),
            Some(2),
            SentFrom::Code(Sent::Content(content, 2)),
        ),
        (
            "content",
            true,
            Some(content),
            Some(0),
            SentFrom::Cleanup(Sent::Content(content, 0)),
        ),
    ]
    .into_iter()
    .flat_map(|(by, cleanup, text, before, from)| {
        let (run, task) = (&run, &task);
        [-1, 7].map(move |map_index| {
            json!({"run": run.as_str(), "task": task.as_str(), "map_index": map_index, "by": by,
                "cleanup": cleanup, "text": text, "before": before,
                "id": parcel_id(run, task, map_index, from)})
        })
    })
    .collect()
}

#[test]
fn the_wires_vectors_are_what_schedr_says() {
    let dir = tempfile::tempdir().unwrap();
    let ((own, own_pem), (peer, peer_pem), (stranger, _)) =
        (fixed(&dir, 1), fixed(&dir, 2), fixed(&dir, 3));
    let key = |keys: &Keys, pem: &str| json!({"pem": pem, "public": keys.public(), "id": bus::key_id(&keys.public())});
    let (own_key, peer_key) = (key(&own, &own_pem), key(&peer, &peer_pem));
    let mut vectors = Vectors {
        own: &own,
        peer: &peer,
        stranger: &stranger,
        peers: vec![
            Peer::new("other", &[peer.public()]),
            Peer::new("acme", &[own.public()]),
        ],
        own_id: bus::key_id(&own.public()).unwrap(),
        said: Vec::new(),
    };
    vectors.messages();
    vectors.items();
    let all = json!({
        "about": "Written by schedr itself (crates/schedr-postman/src/round/tests/vectors.rs): don't \
                  edit. The reader is federation acme's postman acme-postman, its key own, trusting \
                  peer as federation other.",
        "keys": {"own": own_key, "peer": peer_key},
        "envelopes": vectors.said, "folds": folds(), "ids": ids(),
        "sizes": sizes(), "times": times(),
    });
    let mut text = serde_json::to_string_pretty(&all).unwrap();
    text.push('\n');
    if std::env::var_os("SCHEDR_WRITE_VECTORS").is_some() {
        std::fs::write(FILE, &text).unwrap();
    }
    let written = std::fs::read_to_string(FILE).unwrap();
    assert!(
        written == text,
        "go/testdata/wire.json isn't what schedr says now: what other programs rely on changed \
         (`messages/bus/wire`: additively only); if meant, write it with SCHEDR_WRITE_VECTORS=1"
    );
}
