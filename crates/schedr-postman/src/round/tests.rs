use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use pretty_assertions::assert_eq;
use schedr_api::views::SentMessageView;
use schedr_model::messages::Accepts;

use super::*;

/// Mailboxes in memory: each deployment's outbox (what isn't acked is fetched again), what it
/// listens to, whether it refuses deliveries or its lease is held, and what it got.
#[derive(Debug, Clone, Default)]
struct Fake(Arc<Mutex<Boxes>>);

/// A message taken: deployment, name, federation, sender, own.
type Stamped = (String, String, Option<String>, Option<String>, bool);

#[derive(Debug, Default)]
struct Boxes {
    outbox: BTreeMap<String, Vec<SentMessageView>>,
    sender: BTreeMap<String, String>,
    listening: BTreeMap<String, Vec<ListenerView>>,
    refusing: BTreeSet<String>,
    held: BTreeSet<String>,
    down: BTreeSet<String>,
    slow: BTreeSet<String>,
    /// Every deployment a delivery was tried to.
    delivered_to: Vec<String>,
    /// Its deliveries take this long, in real time, before they are refused.
    slow_refusal: Option<Duration>,
    /// Its outbox can't be fetched, though it answers otherwise.
    outbox_failing: BTreeSet<String>,
    reports: Vec<(String, PostmanReport)>,
    report_refused: BTreeSet<String>,
    report_slow: BTreeSet<String>,
    /// Every deployment a report was tried at, in order, whatever came of it.
    report_calls: Vec<String>,
    /// Refuse deliveries once this many messages were taken.
    refuse_after: Option<usize>,
    inbox: BTreeMap<String, Vec<String>>,
    acked: Vec<(String, Vec<String>, Vec<String>)>,
    listening_asked: Vec<String>,
    /// Its acks fail.
    ack_failing: BTreeSet<String>,
    /// Every deployment whose outbox was fetched.
    fetched_from: Vec<String>,
    /// Messages of other federations, or unverified, may come (from a bus): not asserted own.
    foreign: bool,
    /// Each message taken: deployment, name, federation, sender, own.
    stamps: Vec<Stamped>,
    /// The most bytes a deployment's inbox takes at once, 1 MiB unless given.
    max_bytes: BTreeMap<String, usize>,
    /// Each deployment's Parcels' repeats due (decision 549), given once.
    parcels_out: BTreeMap<String, Vec<schedr_api::parcels::OutItem>>,
    /// Every Parcel item delivered: the deployment and the item.
    parcels_in: Vec<(String, schedr_api::parcels::InItem)>,
    /// Deployments with no depot: their answers say `not_here`.
    no_depot: BTreeSet<String>,
    /// What a deployment answers a Parcel item from a sender (by sender name), `delivered`
    /// unless given: a deployment answering each sender for its own Parcels only.
    said_to: BTreeMap<String, String>,
    /// Each Parcel delivery call: the deployment and how many items it carried.
    parcel_calls: Vec<(String, usize)>,
    /// Every receipt handed: the deployment and the receipt.
    receipts: Vec<(String, schedr_api::parcels::ReceiptItem)>,
    /// The Parcels each deployment was told every bus took (B340).
    carried: Vec<(String, String)>,
}

impl Fake {
    fn with(&self, f: impl FnOnce(&mut Boxes)) {
        f(&mut self.0.lock().unwrap());
    }

    fn inbox(&self, deployment: &str) -> Vec<String> {
        self.0
            .lock()
            .unwrap()
            .inbox
            .get(deployment)
            .cloned()
            .unwrap_or_default()
    }

    fn acked(&self) -> Vec<(String, Vec<String>, Vec<String>)> {
        self.0.lock().unwrap().acked.clone()
    }

    /// A slow deployment's calls take 10 s each.
    async fn maybe_slow(&self, target: &Target) {
        let slow = self.0.lock().unwrap().slow.contains(&target.name);
        if slow {
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the trait's calls are async; these answer at once"
)]
impl Mailbox for Fake {
    async fn parcels_out(&self, target: &Target) -> Result<schedr_api::parcels::OutBatch, String> {
        let mut boxes = self.0.lock().unwrap();
        Ok(schedr_api::parcels::OutBatch {
            sender: boxes.sender.get(&target.name).cloned(),
            items: boxes.parcels_out.remove(&target.name).unwrap_or_default(),
        })
    }

    async fn parcels_in(
        &self,
        target: &Target,
        delivery: &schedr_api::parcels::InDelivery,
    ) -> Result<schedr_api::parcels::InAnswers, String> {
        let mut boxes = self.0.lock().unwrap();
        boxes
            .parcel_calls
            .push((target.name.clone(), delivery.items.len()));
        if boxes.down.contains(&target.name) {
            return Err("connection refused".to_owned());
        }
        let not_here = boxes.no_depot.contains(&target.name);
        let mut answers = Vec::new();
        for item in &delivery.items {
            boxes.parcels_in.push((target.name.clone(), item.clone()));
            let said = if not_here {
                "not_here".to_owned()
            } else {
                boxes
                    .said_to
                    .get(&item.sender)
                    .cloned()
                    .unwrap_or_else(|| "delivered".to_owned())
            };
            answers.push(schedr_api::parcels::InAnswer {
                id: item.id.clone(),
                reason: (said == "not_here").then(|| "no_depot".to_owned()),
                said,
                copies: Vec::new(),
            });
        }
        Ok(schedr_api::parcels::InAnswers { answers })
    }

    async fn parcels_receipts(
        &self,
        target: &Target,
        receipts: &schedr_api::parcels::Receipts,
    ) -> Result<(), String> {
        let mut boxes = self.0.lock().unwrap();
        for receipt in &receipts.receipts {
            boxes.receipts.push((target.name.clone(), receipt.clone()));
        }
        for id in &receipts.carried {
            boxes.carried.push((target.name.clone(), id.clone()));
        }
        Ok(())
    }

    async fn fetch(&self, target: &Target) -> Result<Fetched, String> {
        self.maybe_slow(target).await;
        let mut boxes = self.0.lock().unwrap();
        boxes.fetched_from.push(target.name.clone());
        if boxes.down.contains(&target.name) || boxes.outbox_failing.contains(&target.name) {
            return Err("connection refused".to_owned());
        }
        if boxes.held.contains(&target.name) {
            return Ok(Fetched::Held(LeaseHeld {
                holder: "other-copy".to_owned(),
                until: jiff::Timestamp::UNIX_EPOCH,
            }));
        }
        Ok(Fetched::Batch(OutboxBatch {
            sender: boxes.sender.get(&target.name).cloned(),
            inbox_max_bytes: boxes
                .max_bytes
                .get(&target.name)
                .copied()
                .unwrap_or(1024 * 1024),
            inbox_max_messages: 2,
            messages: boxes.outbox.get(&target.name).cloned().unwrap_or_default(),
            listening: boxes
                .listening
                .get(&target.name)
                .cloned()
                .unwrap_or_default(),
        }))
    }

    async fn listening(&self, target: &Target, _tag: Option<&str>) -> Result<Listened, String> {
        let mut boxes = self.0.lock().unwrap();
        boxes.listening_asked.push(target.name.clone());
        if boxes.down.contains(&target.name) {
            return Err("connection refused".to_owned());
        }
        Ok(Listened::Changed(
            ListeningView {
                listening: boxes
                    .listening
                    .get(&target.name)
                    .cloned()
                    .unwrap_or_default(),
                inbox_max_messages: 2,
                inbox_max_bytes: boxes
                    .max_bytes
                    .get(&target.name)
                    .copied()
                    .unwrap_or(1024 * 1024),
                sender: boxes.sender.get(&target.name).cloned(),
            },
            Some("tag".to_owned()),
        ))
    }

    async fn report(&self, target: &Target, report: &PostmanReport) -> Result<(), String> {
        let slow = {
            let mut boxes = self.0.lock().unwrap();
            boxes.report_calls.push(target.name.clone());
            boxes.report_slow.contains(&target.name)
        };
        if slow {
            tokio::time::sleep(Duration::from_millis(80)).await;
            return Err("timed out".to_owned());
        }
        let mut boxes = self.0.lock().unwrap();
        if boxes.down.contains(&target.name) {
            return Err("connection refused".to_owned());
        }
        if boxes.report_refused.contains(&target.name) {
            return Err("404 Not Found".to_owned());
        }

        boxes.reports.push((target.name.clone(), report.clone()));
        Ok(())
    }

    async fn deliver(&self, target: &Target, delivery: &Delivery) -> Result<(), String> {
        self.maybe_slow(target).await;
        self.0
            .lock()
            .unwrap()
            .delivered_to
            .push(target.name.clone());
        let slow = self.0.lock().unwrap().slow_refusal;
        if let Some(wait) = slow {
            tokio::time::sleep(wait).await;
            return Err("timed out".to_owned());
        }
        let mut boxes = self.0.lock().unwrap();
        if boxes.refusing.contains(&target.name) {
            return Err("503: down".to_owned());
        }
        let taken = boxes.inbox.get(&target.name).map_or(0, Vec::len);
        if boxes.refuse_after.is_some_and(|most| taken >= most) {
            return Err("503: full".to_owned());
        }
        assert!(
            delivery.messages.len() <= 2,
            "a delivery fits the inbox's most"
        );
        for message in &delivery.messages {
            if !boxes.foreign {
                assert_eq!(message.federation.as_deref(), Some("acme"), "stamped");
                assert!(message.own, "of its own federation");
            }
            boxes.stamps.push((
                target.name.clone(),
                message.name.clone(),
                message.federation.clone(),
                message.sender.clone(),
                message.own,
            ));
            boxes
                .inbox
                .entry(target.name.clone())
                .or_default()
                .push(format!("{}:{}", message.name, message.key));
        }
        Ok(())
    }

    async fn ack(&self, target: &Target, ids: &[String], unheard: &[String]) -> Result<(), String> {
        let mut boxes = self.0.lock().unwrap();
        if boxes.ack_failing.contains(&target.name) {
            return Err("503: down".to_owned());
        }
        if let Some(outbox) = boxes.outbox.get_mut(&target.name) {
            outbox.retain(|m| !ids.contains(&m.id));
        }
        boxes
            .acked
            .push((target.name.clone(), ids.to_vec(), unheard.to_vec()));
        Ok(())
    }
}

fn target(name: &str) -> Target {
    Target {
        name: name.to_owned(),
        url: format!("http://{name}"),
        token: None,
    }
}

fn settings(refusals_before_out: i64) -> Settings {
    Settings {
        federation: "acme".to_owned(),
        refusals_before_out,
        out_first: Duration::from_secs(10),
        out_most: Duration::from_secs(40),
        seen: (100, Duration::from_mins(10)),
    }
}

/// A listener taking `forms`: `trusted`, `anyone`, `own`, or a sender's name.
fn listener(listened: &str, forms: &[&str]) -> ListenerView {
    let forms: Vec<serde_json::Value> = forms
        .iter()
        .map(|form| match *form {
            "trusted" | "anyone" | "own" => serde_json::json!(form),
            sender => serde_json::json!({ "sender": sender }),
        })
        .collect();
    ListenerView {
        listened: listened.to_owned(),
        messages: serde_json::from_value(serde_json::Value::Array(forms)).unwrap(),
    }
}

fn message(id: &str, name: &str, key: &str) -> SentMessageView {
    let at = jiff::Timestamp::UNIX_EPOCH;
    SentMessageView {
        annotations: schedr_model::annotations::Annotations::default(),
        id: id.to_owned(),
        name: name.to_owned(),
        key: key.to_owned(),
        data: serde_json::json!({}),
        at,
        sent_at: at,
    }
}

fn postman(fake: &Fake, refusals_before_out: i64) -> Postman<Fake> {
    Postman::new(
        fake.clone(),
        settings(refusals_before_out),
        vec![target("eu"), target("us")],
        Metrics::default(),
    )
}

/// Decision notes 66 and 68: each message goes to every deployment whose DAGs take it, the
/// sender's own included, in deliveries that fit; it is acked once all took it.
#[tokio::test]
async fn a_message_goes_to_each_deployment_taking_it_and_is_acked_once_all_took_it() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox.insert(
            "eu".to_owned(),
            vec![
                message("1", "orders.paid", "a"),
                message("2", "orders.paid", "b"),
                message("3", "orders.refunded", "c"),
            ],
        );
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.paid", &["own"])]);
        b.listening
            .insert("us".to_owned(), vec![listener("orders.", &["prod-eu"])]);
    });
    let mut postman = postman(&fake, 3);
    let turned = postman.round(Instant::now()).await;
    assert_eq!(
        fake.inbox("eu"),
        ["orders.paid:a", "orders.paid:b"],
        "the sender's own"
    );
    assert_eq!(
        fake.inbox("us"),
        ["orders.paid:a", "orders.paid:b", "orders.refunded:c"],
        "a prefix, `messages=` naming the sender"
    );
    assert_eq!(
        turned,
        Turned {
            fetched: 3,
            delivered: 5,
            acked: 3,
            completed: 0,
            parcels: 0
        }
    );
    assert_eq!(
        fake.acked(),
        [(
            "eu".to_owned(),
            vec!["1".to_owned(), "2".to_owned(), "3".to_owned()],
            vec![]
        )]
    );
}

/// Decision note 68: a message nobody listens to is acked at once, named unheard and counted.
#[tokio::test]
async fn a_message_nobody_listens_to_is_acked_unheard_and_counted() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "ordres.paid", "a")]);
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["anyone"])]);
    });
    let metrics = Metrics::default();
    let mut postman = Postman::new(
        fake.clone(),
        settings(3),
        vec![target("eu"), target("us")],
        metrics.clone(),
    );
    postman.round(Instant::now()).await;
    assert_eq!(
        fake.acked(),
        [("eu".to_owned(), vec!["1".to_owned()], vec!["1".to_owned()])]
    );
    assert_eq!(metrics.unheard_count("ordres.paid"), 1);
    assert_eq!(fake.inbox("us"), [] as [std::string::String; 0]);
}

/// Decision notes 63 and 66: a destination refusing keeps the message in its outbox; the next
/// round delivers it to that one alone (the other's copy dropped as seen), then acks it.
#[tokio::test]
async fn a_refused_delivery_keeps_the_message_and_the_next_round_finishes_it() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.paid", &["own"])]);
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
        b.refusing.insert("us".to_owned());
    });
    let mut postman = postman(&fake, 3);
    let now = Instant::now();
    postman.round(now).await;
    assert!(
        fake.acked().is_empty(),
        "not acked while a destination didn't take it"
    );
    assert_eq!(fake.inbox("eu"), ["orders.paid:a"]);
    fake.with(|b| {
        b.refusing.clear();
    });
    postman.round(now + Duration::from_secs(1)).await;
    assert_eq!(
        fake.inbox("eu"),
        ["orders.paid:a"],
        "seen: not handed again"
    );
    assert_eq!(fake.inbox("us"), ["orders.paid:a"]);
    assert_eq!(fake.acked().len(), 1);
}

/// Decision note 70: refusing `refusals_before_out` deliveries in a row leaves a deployment out
/// of destinations with a backoff; what is gathered meanwhile is acked without it; once the
/// wait is over it is tried again, and taking a delivery brings it back.
#[tokio::test]
async fn a_deployment_refusing_in_a_row_is_left_out_with_a_backoff_and_tried_again() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
        b.refusing.insert("us".to_owned());
    });
    let mut postman = postman(&fake, 2);
    let start = Instant::now();
    postman.round(start).await;
    assert!(postman.left_out(start).is_empty(), "one refusal of two");
    postman.round(start + Duration::from_secs(1)).await;
    let out = start + Duration::from_secs(1);
    assert_eq!(postman.left_out(out), ["us"]);
    postman.round(start + Duration::from_secs(2)).await;
    assert_eq!(fake.acked().len(), 1, "acked without the one left out");
    assert_eq!(fake.inbox("us"), [] as [std::string::String; 0]);
    fake.with(|b| {
        b.outbox
            .insert("eu".to_owned(), vec![message("2", "orders.paid", "b")]);
    });
    postman.round(start + Duration::from_secs(12)).await;
    assert_eq!(
        postman.left_out(start + Duration::from_secs(12)),
        ["us"],
        "tried, refused"
    );
    assert_eq!(
        postman.left_out(start + Duration::from_secs(31)),
        ["us"],
        "the wait doubled to 20 s, from 12 s"
    );
    assert_eq!(
        postman.left_out(start + Duration::from_secs(33)),
        [] as [&str; 0]
    );
    fake.with(|b| {
        b.refusing.clear();
    });
    postman.round(start + Duration::from_secs(33)).await;
    assert_eq!(fake.inbox("us"), ["orders.paid:b"]);
    assert_eq!(
        postman.left_out(start + Duration::from_secs(33)),
        [] as [&str; 0]
    );
}

/// Decision note 70: -1 never leaves a deployment out; 0 at the first refusal.
#[tokio::test]
async fn never_and_at_once_are_the_ends_of_refusals_before_out() {
    for (limit, out) in [(-1, false), (0, true)] {
        let fake = Fake::default();
        fake.with(|b| {
            b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
            b.outbox
                .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
            b.listening
                .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
            b.refusing.insert("us".to_owned());
        });
        let mut postman = postman(&fake, limit);
        let now = Instant::now();
        postman.round(now).await;
        assert_eq!(!postman.left_out(now).is_empty(), out, "{limit}");
    }
}

/// Decision note 80: an outbox another copy holds isn't fetched; what that deployment listens
/// to is asked on its own, so it is still a destination.
#[tokio::test]
async fn a_deployment_another_copy_holds_is_still_a_destination() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
        b.held.insert("us".to_owned());
    });
    let mut postman = postman(&fake, 3);
    postman.round(Instant::now()).await;
    assert_eq!(fake.0.lock().unwrap().listening_asked, ["us"]);
    assert_eq!(fake.inbox("us"), ["orders.paid:a"]);
}

/// Decision note 54: the inbox's rule, a name or prefix and `messages=` taking the stamp.
#[test]
fn takes_is_the_inboxs_rule() {
    let origin = Origin {
        local: false,
        federation: Some("acme"),
        sender: Some("prod-eu"),
        own: true,
    };
    let listening = [listener("orders.", &["own"]), listener("paid", &[])];
    assert!(takes(&listening, "orders.paid", &origin));
    assert!(
        !takes(&listening, "orders", &origin),
        "a prefix takes what starts with it"
    );
    assert!(
        !takes(&listening, "paid", &origin),
        "`messages=False` takes none"
    );
    let other = Origin {
        own: false,
        federation: Some("other"),
        ..origin
    };
    assert!(!takes(&listening, "orders.paid", &other));
    let default = ListenerView {
        listened: "paid".to_owned(),
        messages: Accepts::default(),
    };
    assert!(takes(&[default], "paid", &other), "trusted by default");
}

#[test]
fn pieces_fit_the_most_messages_and_bytes() {
    let at = jiff::Timestamp::UNIX_EPOCH;
    let one = |id: &str, size: usize| DeliveredMessage {
        id: id.to_owned(),
        name: "n".to_owned(),
        key: "k".to_owned(),
        data: serde_json::json!("x".repeat(size)),
        at,
        federation: None,
        sender: None,
        own: false,
    };
    let messages = [
        one("1", 10),
        one("2", 10),
        one("3", 10),
        one("4", 1000),
        one("5", 10),
    ];
    let ids = |p: &[DeliveredMessage]| p.iter().map(|m| m.id.clone()).collect::<Vec<_>>();
    let by_count: Vec<Vec<String>> = pieces(&messages, 2, 1 << 20).into_iter().map(ids).collect();
    assert_eq!(by_count, [vec!["1", "2"], vec!["3", "4"], vec!["5"]]);
    let by_bytes: Vec<Vec<String>> = pieces(&messages, 10, 400).into_iter().map(ids).collect();
    assert_eq!(
        by_bytes,
        [vec!["1", "2", "3"], vec!["4"], vec!["5"]],
        "a large one alone"
    );
}

/// agy's and Grok's reviews of M5.4d: a deployment never heard from isn't one that listens to
/// nothing; the message waits, delivered where known, and goes once it is heard from.
#[tokio::test]
async fn a_deployment_never_heard_from_holds_messages_back_until_it_answers() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.paid", &["own"])]);
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
        b.down.insert("us".to_owned());
    });
    let mut postman = postman(&fake, 3);
    let now = Instant::now();
    postman.round(now).await;
    assert_eq!(fake.acked(), [], "held back, neither acked nor unheard");
    assert_eq!(fake.inbox("eu"), ["orders.paid:a"], "delivered where known");
    fake.with(|b| {
        b.down.clear();
    });
    postman.round(now + Duration::from_secs(11)).await;
    assert_eq!(fake.inbox("us"), ["orders.paid:a"]);
    assert_eq!(fake.inbox("eu"), ["orders.paid:a"], "not again");
    assert_eq!(
        fake.acked(),
        [("eu".to_owned(), vec!["1".to_owned()], vec![])]
    );
}

/// agy's review of M5.4d: one that never answers is left out in the end, and the messages go
/// without it, never as unheard while it was never heard from.
#[tokio::test]
async fn a_deployment_that_never_answers_is_left_out_and_holds_nothing_back_then() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "ordres.paid", "a")]);
        b.down.insert("us".to_owned());
    });
    let metrics = Metrics::default();
    let mut postman = Postman::new(
        fake.clone(),
        settings(2),
        vec![target("eu"), target("us")],
        metrics.clone(),
    );
    let start = Instant::now();
    let at = |secs| start + Duration::from_secs(secs);
    postman.round(at(0)).await;
    assert_eq!(fake.acked(), []);
    // Its next fetch put off 10 s: the second failure leaves it out.
    postman.round(at(11)).await;
    assert_eq!(postman.left_out(at(11)), ["us"]);
    assert_eq!(metrics.left_out_now("us"), 1);
    postman.round(at(12)).await;
    assert_eq!(
        fake.acked(),
        [("eu".to_owned(), vec!["1".to_owned()], vec![])],
        "acked without it, not unheard: it may listen"
    );
    fake.with(|b| {
        b.down.clear();
        b.outbox
            .insert("eu".to_owned(), vec![message("2", "orders.paid", "b")]);
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
    });
    // Fetched again 20 s after its second failure: heard from at last, it takes messages.
    postman.round(at(32)).await;
    assert_eq!(fake.inbox("us"), ["orders.paid:b"]);
    assert_eq!(metrics.left_out_now("us"), 0, "the gauge back to 0");
}

/// agy's and Grok's reviews of M5.4d: the calls of a phase go out together, so three slow
/// deployments cost a round one wait per phase, not one per call.
#[tokio::test(start_paused = true)]
async fn slow_deployments_cost_a_round_one_wait_per_phase() {
    let fake = Fake::default();
    let names = ["eu", "us", "asia", "au"];
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
        for name in names {
            b.listening
                .insert(name.to_owned(), vec![listener("orders.paid", &["own"])]);
        }
        for name in ["us", "asia", "au"] {
            b.slow.insert(name.to_owned());
        }
    });
    let mut postman = Postman::new(
        fake.clone(),
        settings(3),
        names.iter().map(|n| target(n)).collect(),
        Metrics::default(),
    );
    let started = tokio::time::Instant::now();
    let turned = postman.round(Instant::now()).await;
    assert_eq!(turned.delivered, 4);
    assert_eq!(
        started.elapsed(),
        Duration::from_secs(20),
        "a fetch and a delivery, at once each"
    );
}

/// Decision note 83: a deployment down says so through its gauge, how long, 0 again once it
/// answers; with -1 it is never left out.
#[tokio::test]
async fn a_deployment_down_shows_for_how_long_and_answering_clears_it() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
        b.down.insert("us".to_owned());
    });
    let metrics = Metrics::default();
    let mut postman = Postman::new(
        fake.clone(),
        settings(-1),
        vec![target("eu"), target("us")],
        metrics.clone(),
    );
    let start = Instant::now();
    postman.round(start).await;
    postman.round(start + Duration::from_secs(90)).await;
    // From the first failure, seen once its call ended.
    assert!((89..=90).contains(&metrics.down_seconds_now("us")));
    assert_eq!(metrics.down_seconds_now("eu"), 0);
    assert!(
        postman.left_out(start + Duration::from_secs(90)).is_empty(),
        "-1: never"
    );
    fake.with(|b| {
        b.down.clear();
    });
    // Never left out with -1, but its calls are put off all the same (agy's fourth review of
    // M5.4d: asked every round, it held every round for its timeout): 20 s after its second
    // silence it is asked, and back, it shows 0 at once.
    postman.round(start + Duration::from_secs(91)).await;
    assert!(metrics.down_seconds_now("us") > 0, "not asked yet");
    assert_eq!(fake.0.lock().unwrap().listening_asked, ["us", "us"]);
    postman.round(start + Duration::from_secs(111)).await;
    assert_eq!(metrics.down_seconds_now("us"), 0);
}

/// agy's second review of M5.4d: one left out while never heard from takes messages from its first
/// answer, not after its whole wait; a failed fetch puts the next off; a 304 before any listening
/// is no answer.
#[tokio::test]
async fn a_deployment_heard_from_at_last_takes_messages_at_once() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
        b.down.insert("us".to_owned());
    });
    let mut postman = postman(&fake, 1);
    let start = Instant::now();
    postman.round(start).await;
    assert_eq!(postman.left_out(start), ["us"]);
    fake.with(|b| {
        b.down.clear();
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
    });
    postman.round(start + Duration::from_secs(11)).await;
    assert_eq!(
        fake.inbox("us"),
        ["orders.paid:a"],
        "delivered, its leave-out ended"
    );
    assert_eq!(fake.acked().len(), 1);
}

/// agy's second review of M5.4d: a piece taken breaks a streak of refusals before a later
/// refusal counts.
#[tokio::test]
async fn a_piece_taken_breaks_a_streak_of_refusals() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
        b.refusing.insert("us".to_owned());
    });
    let mut postman = postman(&fake, 2);
    let start = Instant::now();
    postman.round(start).await;
    assert!(postman.left_out(start).is_empty(), "one refusal of two");
    // Three messages in two pieces (two at most): the first taken, the second refused.
    fake.with(|b| {
        b.refusing.clear();
        b.refuse_after = Some(2);
        b.outbox.insert(
            "eu".to_owned(),
            vec![
                message("1", "orders.paid", "a"),
                message("2", "orders.paid", "b"),
                message("3", "orders.paid", "c"),
            ],
        );
    });
    postman.round(start + Duration::from_secs(1)).await;
    assert_eq!(fake.inbox("us").len(), 2);
    assert!(
        postman.left_out(start + Duration::from_secs(1)).is_empty(),
        "the taken piece ended the streak: one refusal, not two"
    );
}

/// Grok's second review of M5.4d: a deployment heard from before whose outbox can't be fetched
/// is asked what it listens to now; a DAG listening since gets the message.
#[tokio::test]
async fn a_failed_fetch_asks_what_it_listens_to_now() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
    });
    let mut postman = postman(&fake, 3);
    let start = Instant::now();
    postman.round(start).await;
    fake.with(|b| {
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
        b.outbox_failing.insert("us".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
    });
    postman.round(start + Duration::from_secs(1)).await;
    assert_eq!(fake.inbox("us"), ["orders.paid:a"]);
    assert_eq!(
        fake.acked(),
        [("eu".to_owned(), vec!["1".to_owned()], vec![])],
        "acked once it took it, not unheard"
    );
}

/// Grok's second review of M5.4d: one heard from before that now answers nothing holds the
/// messages back, never acked from what it said before, until it is left out.
#[tokio::test]
async fn a_deployment_gone_silent_holds_messages_back_until_left_out() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
    });
    let mut postman = postman(&fake, 2);
    let start = Instant::now();
    let at = |secs| start + Duration::from_secs(secs);
    postman.round(at(0)).await;
    fake.with(|b| {
        b.down.insert("us".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
    });
    postman.round(at(1)).await;
    assert_eq!(fake.acked(), [], "not acked from what it said a round ago");
    assert_eq!(postman.left_out(at(1)), [] as [&str; 0]);
    // Its next ask put off 10 s: the second silence leaves it out, and the message goes.
    postman.round(at(12)).await;
    assert_eq!(postman.left_out(at(12)), ["us"]);
    postman.round(at(13)).await;
    assert_eq!(
        fake.acked(),
        [("eu".to_owned(), vec!["1".to_owned()], vec![])],
        "acked without it once it is left out, not unheard"
    );
}

/// Grok's third review of M5.4d: a deployment whose inbox refuses while it answers fetches is
/// down, its clock running, and left out at the threshold.
#[tokio::test]
async fn an_inbox_refusing_while_fetches_answer_is_down() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
        b.refusing.insert("us".to_owned());
    });
    let metrics = Metrics::default();
    let mut postman = Postman::new(
        fake.clone(),
        settings(3),
        vec![target("eu"), target("us")],
        metrics.clone(),
    );
    let start = Instant::now();
    for secs in 0..3 {
        postman.round(start + Duration::from_secs(secs)).await;
    }
    assert_eq!(postman.left_out(start + Duration::from_secs(2)), ["us"]);
    assert!(
        (1..=2).contains(&metrics.down_seconds_now("us")),
        "down since the first refusal: {}",
        metrics.down_seconds_now("us")
    );
}

/// Grok's third review of M5.4d: one round of an outage is one refusal, however many of its
/// calls failed; the message isn't acked after two rounds of a threshold of three.
#[tokio::test]
async fn one_outage_round_counts_one_refusal() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
    });
    let mut postman = postman(&fake, 3);
    let start = Instant::now();
    let at = |secs| start + Duration::from_secs(secs);
    postman.round(at(0)).await;
    fake.with(|b| {
        b.down.insert("us".to_owned());
        b.refusing.insert("us".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
    });
    postman.round(at(1)).await;
    postman.round(at(12)).await;
    assert_eq!(postman.left_out(at(12)), [] as [&str; 0], "two of three");
    assert_eq!(fake.acked(), [], "held back, not acked without it");
}

/// Grok's third review of M5.4d: a leave-out starts when the round ends, so a refusal slower
/// than the wait still leaves the deployment out for its wait.
#[tokio::test(start_paused = true)]
async fn a_slow_refusal_still_leaves_it_out_for_its_wait() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
        b.slow_refusal = Some(Duration::from_millis(300));
    });
    let mut postman = Postman::new(
        fake.clone(),
        Settings {
            out_first: Duration::from_millis(100),
            ..settings(0)
        },
        vec![target("eu"), target("us")],
        Metrics::default(),
    );
    // Time paused: the refusal's 300 ms are tokio's, the leave-out counted from the round's
    // end, so 350 ms in it still holds whatever the machine's load (B366).
    let start = Instant::now();
    postman.round(start).await;
    assert_eq!(postman.left_out(start + Duration::from_millis(350)), ["us"]);
}

/// agy's third review of M5.4d: an unreachable deployment is retried on its leave-out's
/// schedule alone: once the leave-out ends it is asked, so no gap holds every message back;
/// and nothing is delivered to one not heard from this round.
#[tokio::test]
async fn a_left_out_deployment_is_asked_when_its_leave_out_ends() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
    });
    let mut postman = postman(&fake, 1);
    let start = Instant::now();
    let at = |secs| start + Duration::from_secs(secs);
    postman.round(at(0)).await;
    fake.with(|b| {
        b.down.insert("us".to_owned());
    });
    postman.round(at(1)).await;
    assert_eq!(postman.left_out(at(1)), ["us"]);
    let asked = fake.0.lock().unwrap().listening_asked.len();
    fake.with(|b| {
        b.down.clear();
    });
    postman.round(at(5)).await;
    assert_eq!(
        fake.0.lock().unwrap().listening_asked.len(),
        asked,
        "not asked while left out"
    );
    // What is gathered while it is out never reaches it (decision note 70); this one comes
    // after. The leave-out over (10 s from the round's end), it is asked and takes it.
    fake.with(|b| {
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
    });
    postman.round(at(12)).await;
    assert_eq!(fake.inbox("us"), ["orders.paid:a"]);
    assert_eq!(fake.acked().len(), 1);
}

/// agy's third review of M5.4d: a deployment not heard from this round gets no delivery.
#[tokio::test]
async fn nothing_is_delivered_to_a_deployment_not_heard_from_this_round() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
    });
    let mut postman = postman(&fake, 3);
    let start = Instant::now();
    postman.round(start).await;
    fake.with(|b| {
        b.down.insert("us".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
    });
    postman.round(start + Duration::from_secs(1)).await;
    assert_eq!(fake.0.lock().unwrap().delivered_to, [] as [String; 0]);
}

/// agy's fourth review of M5.4d: silences apart don't add up; an answer between them ends the
/// streak, so the message waits for the deployment instead of going without it.
#[tokio::test]
async fn silences_apart_dont_add_up_to_a_leave_out() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
    });
    let mut postman = postman(&fake, 2);
    let start = Instant::now();
    let at = |secs| start + Duration::from_secs(secs);
    postman.round(at(0)).await;
    fake.with(|b| {
        b.down.insert("us".to_owned());
    });
    postman.round(at(1)).await;
    fake.with(|b| {
        b.down.clear();
    });
    postman.round(at(12)).await;
    fake.with(|b| {
        b.down.insert("us".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
    });
    postman.round(at(13)).await;
    assert_eq!(
        postman.left_out(at(13)),
        [] as [&str; 0],
        "one silence in a row"
    );
    assert_eq!(fake.acked(), [], "held back for it, not acked without it");
}

/// agy's fourth review of M5.4d: a deployment left out for its refusals stays down while its
/// outbox answers; only a piece taken shows its inbox works again.
#[tokio::test]
async fn left_out_for_refusals_it_stays_down_while_its_outbox_answers() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
        b.refusing.insert("us".to_owned());
    });
    let metrics = Metrics::default();
    let mut postman = Postman::new(
        fake.clone(),
        settings(1),
        vec![target("eu"), target("us")],
        metrics.clone(),
    );
    let start = Instant::now();
    let at = |secs| start + Duration::from_secs(secs);
    postman.round(at(0)).await;
    assert_eq!(postman.left_out(at(0)), ["us"]);
    postman.round(at(2)).await;
    assert!(
        (1..=2).contains(&metrics.down_seconds_now("us")),
        "still down: {}",
        metrics.down_seconds_now("us")
    );
    fake.with(|b| {
        b.refusing.clear();
        b.outbox
            .insert("eu".to_owned(), vec![message("2", "orders.paid", "b")]);
    });
    postman.round(at(11)).await;
    assert_eq!(fake.inbox("us"), ["orders.paid:b"]);
    assert_eq!(metrics.down_seconds_now("us"), 0, "a piece taken: up");
}

/// agy's fourth review of M5.4d: one that can't be reached isn't called at all, fetched or
/// asked, until its calls are due: one schedule, so no round waits for its timeout meanwhile.
#[tokio::test]
async fn an_unreachable_deployment_is_called_on_one_schedule() {
    for limit in [-1, 3] {
        let fake = Fake::default();
        fake.with(|b| {
            b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
            b.down.insert("us".to_owned());
        });
        let mut postman = postman(&fake, limit);
        let start = Instant::now();
        for secs in 0..10 {
            postman.round(start + Duration::from_secs(secs)).await;
        }
        let calls = |fake: &Fake| {
            let boxes = fake.0.lock().unwrap();
            let count = |names: &[String]| names.iter().filter(|n| *n == "us").count();
            (count(&boxes.fetched_from), count(&boxes.listening_asked))
        };
        assert_eq!(calls(&fake), (1, 1), "{limit}: once, then put off");
        postman.round(start + Duration::from_secs(11)).await;
        assert_eq!(calls(&fake), (2, 2), "{limit}: due again");
    }
}

/// Grok's fourth review of M5.4d: a deployment left out is judged from what it said last, so a
/// message no deployment listens to is still counted unheard while one is left out.
#[tokio::test]
async fn a_leave_out_doesnt_hide_an_unheard_message() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.refusing.insert("us".to_owned());
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
    });
    let metrics = Metrics::default();
    let mut postman = Postman::new(
        fake.clone(),
        settings(1),
        vec![target("eu"), target("us")],
        metrics.clone(),
    );
    let start = Instant::now();
    postman.round(start).await;
    assert_eq!(postman.left_out(start), ["us"]);
    // Left out, its outbox down too: not heard from this round.
    fake.with(|b| {
        b.outbox_failing.insert("us".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("2", "ordres.paid", "b")]);
    });
    postman.round(start + Duration::from_secs(1)).await;
    assert_eq!(metrics.unheard_count("ordres.paid"), 1);
    assert_eq!(
        fake.acked().last().unwrap(),
        &("eu".to_owned(), vec!["2".to_owned()], vec!["2".to_owned()])
    );
}

/// agy's fifth review of M5.4d: an unheard message is counted once acked; an ack that failed
/// brings it again, and it counts once in all.
#[tokio::test]
async fn an_unheard_message_counts_once_its_ack_went() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "ordres.paid", "a")]);
        b.ack_failing.insert("eu".to_owned());
    });
    let metrics = Metrics::default();
    let mut postman = Postman::new(
        fake.clone(),
        settings(3),
        vec![target("eu"), target("us")],
        metrics.clone(),
    );
    let start = Instant::now();
    postman.round(start).await;
    assert_eq!(metrics.unheard_count("ordres.paid"), 0, "its ack failed");
    fake.with(|b| {
        b.ack_failing.clear();
    });
    postman.round(start + Duration::from_secs(1)).await;
    assert_eq!(metrics.unheard_count("ordres.paid"), 1);
}

mod buses;
mod parcels;
mod vectors;

/// Decision notes 90, 94 and 95: the report goes with a fetch to each deployment whose outbox
/// answered, one another copy holds too (agy's review of M5.4f), counting what was taken and
/// delivered; not again before its period unless it changed.
#[tokio::test]
async fn the_report_goes_with_a_fetch_at_most_every_period_and_at_once_on_a_change() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
        b.listening
            .insert("us".to_owned(), vec![listener("orders.paid", &["own"])]);
        b.held.insert("us".to_owned());
    });
    let mut postman = postman(&fake, 3);
    let start = Instant::now();
    postman.round(start).await;
    let reports = std::mem::take(&mut fake.0.lock().unwrap().reports);
    let to: Vec<_> = reports.iter().map(|(t, _)| t.as_str()).collect();
    assert_eq!(
        to,
        ["eu", "us"],
        "us's outbox is another copy's, its fetch answered"
    );
    assert_eq!(reports[1].1.to, "us");
    let report = &reports[0].1;
    assert_eq!(report.deployments, ["eu", "us"]);
    assert_eq!(report.to, "eu");
    let counts: Vec<_> = report
        .counts
        .iter()
        .map(|c| {
            (
                c.name.as_str(),
                c.from_deployment.as_deref(),
                c.sender.as_deref(),
                c.taken,
                c.delivered,
            )
        })
        .collect();
    assert_eq!(
        counts,
        [
            ("orders.paid", Some("eu"), None, 1, 0),
            ("orders.paid", None, Some("prod-eu"), 0, 1),
        ]
    );
    assert_eq!(report.listening.len(), 2, "eu's from its fetch, us's asked");
    // Within its period, only the counts changed: not sent.
    fake.with(|b| {
        b.outbox
            .insert("eu".to_owned(), vec![message("2", "orders.paid", "b")]);
    });
    postman.round(start + Duration::from_secs(5)).await;
    assert_eq!(fake.0.lock().unwrap().reports.len(), 0);
    let to = |n: usize| -> Vec<String> {
        let mut boxes = fake.0.lock().unwrap();
        assert_eq!(boxes.reports.len(), n, "{:?}", boxes.reports);
        std::mem::take(&mut boxes.reports)
            .into_iter()
            .map(|(t, _)| t)
            .collect()
    };
    // A listening changed: at once.
    fake.with(|b| {
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.", &["anyone"])]);
    });
    postman.round(start + Duration::from_secs(6)).await;
    assert_eq!(
        to(2),
        ["eu", "us"],
        "every deployment's report names eu's listening"
    );
    // A report refused waits out the period, the others go on.
    fake.with(|b| {
        b.report_refused.insert("us".to_owned());
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.", &["own"])]);
    });
    postman.round(start + Duration::from_secs(7)).await;
    assert_eq!(to(1), ["eu"]);
    fake.with(|b| {
        b.report_refused.clear();
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.paid", &["own"])]);
    });
    postman.round(start + Duration::from_secs(8)).await;
    assert_eq!(
        to(1),
        ["eu"],
        "us waits its period out though the report changed"
    );
    postman
        .round(start + REPORT_EVERY + Duration::from_secs(9))
        .await;
    assert_eq!(to(2), ["eu", "us"]);
}

/// Decision note 54, agy's review of M5.4f: the report names the peers configured, each key by
/// its short fingerprint; the postman's own key, trusted beside them, isn't a peer.
#[tokio::test]
async fn the_report_names_the_peers_by_short_fingerprint_without_its_own_key() {
    let dir = tempfile::tempdir().unwrap();
    let own = crate::keys::Keys::create(&dir.path().join("own.pem")).unwrap();
    let peer = crate::keys::Keys::create(&dir.path().join("peer.pem")).unwrap();
    let fake = Fake::default();
    fake.with(|b| {
        b.outbox.insert("eu".to_owned(), Vec::new());
    });
    let mut postman = postman(&fake, 3).with_buses(
        Vec::<(String, NoBus)>::new(),
        Carry {
            id: "p1".to_owned(),
            keys: Some(own),
            peers: vec![Peer::new("globex", &[peer.public()])],
            ..Carry::default()
        },
    );
    postman.round(Instant::now()).await;
    let reports = std::mem::take(&mut fake.0.lock().unwrap().reports);
    let peers = &reports[0].1.peers;
    let full = crate::bus::key_id(&peer.public()).unwrap();
    assert_eq!(peers.len(), 1, "{peers:?}");
    assert_eq!(peers[0].name, "globex");
    assert_eq!(peers[0].fingerprints, [full[..12].to_owned()]);
}

/// agy's third review of M5.4f: each deployment's report period counts from its own call's
/// end: one slow to refuse holds back no other's.
#[tokio::test(start_paused = true)]
async fn a_slow_report_holds_back_no_other_deployments() {
    let fake = Fake::default();
    fake.with(|b| {
        b.outbox.insert("eu".to_owned(), Vec::new());
        b.outbox.insert("us".to_owned(), Vec::new());
        b.report_slow.insert("us".to_owned());
    });
    // Time paused: a round stamps a call's end with tokio's clock, so eu's ends at once and
    // us's 80 ms in, whatever the machine's load (B366).
    let every = Duration::from_millis(50);
    let start = Instant::now();
    let mut postman = postman(&fake, 3).with_reporting(crate::report::Reporting::new(
        every,
        Vec::new(),
        (start, 100),
    ));
    postman.round(start).await;
    let first: Vec<String> = std::mem::take(&mut fake.0.lock().unwrap().reports)
        .into_iter()
        .map(|(t, _)| t)
        .collect();
    assert_eq!(first, ["eu"], "us refused, slowly");
    // Its period over since eu's call ended, though not since us's.
    fake.0.lock().unwrap().report_calls.clear();
    postman.round(start + Duration::from_millis(60)).await;
    let again: Vec<String> = std::mem::take(&mut fake.0.lock().unwrap().reports)
        .into_iter()
        .map(|(t, _)| t)
        .collect();
    assert_eq!(again, ["eu"]);
    // us not even tried (agy's review of R1.5.2d0: a failed call isn't among the reports).
    assert_eq!(fake.0.lock().unwrap().report_calls, ["eu"]);
}

/// agy's review of M5.4g: nothing is in the view before the first round ends; while it is
/// served, the postman's own counts are made once a report period even when no deployment
/// answers, as they are its view's counts exactly then.
#[tokio::test]
async fn the_views_own_counts_are_made_while_no_deployment_answers() {
    let fake = Fake::default();
    fake.with(|b| {
        b.down.insert("eu".to_owned());
        b.down.insert("us".to_owned());
    });
    let start = Instant::now();
    let (view, seen) = tokio::sync::watch::channel(None);
    let mut postman = postman(&fake, 3)
        .with_reporting(crate::report::Reporting::new(
            Duration::from_millis(50),
            Vec::new(),
            (start, 100),
        ))
        .with_view(view);
    assert!(seen.borrow().is_none(), "nothing before the first round");
    postman.round(start).await;
    let snapshot = seen.borrow().clone().unwrap();
    assert!(
        snapshot.own.is_some(),
        "its own counts, no deployment answering"
    );
    assert!(snapshot.deployments.iter().all(|d| d.down.is_some()));
    assert!(fake.0.lock().unwrap().reports.is_empty(), "none sent");
}

/// agy's review of M5.4g: a copy that doesn't hold a deployment's outbox lease still knows the
/// name it sends under, from what it listens to: its view said it sent nothing.
#[tokio::test]
async fn a_copy_not_holding_the_lease_knows_the_deployments_sender() {
    let fake = Fake::default();
    fake.with(|b| {
        b.outbox.insert("eu".to_owned(), Vec::new());
        b.outbox.insert("us".to_owned(), Vec::new());
        b.held.insert("us".to_owned());
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.sender.insert("us".to_owned(), "prod-us".to_owned());
    });
    let (view, seen) = tokio::sync::watch::channel(None);
    let mut postman = postman(&fake, 3).with_view(view);
    postman.round(Instant::now()).await;
    let snapshot = seen.borrow().clone().unwrap();
    let senders: Vec<(&str, Option<&str>)> = snapshot
        .deployments
        .iter()
        .map(|d| (d.name.as_str(), d.sender.as_deref()))
        .collect();
    assert_eq!(senders, [("eu", Some("prod-eu")), ("us", Some("prod-us"))]);
}

/// Plan step M5.4m (A1): a round that moved mail is followed at once, one that moved nothing
/// waits the round's time; a message held for a deployment refusing it moves nothing, so it
/// doesn't keep the postman calling every outbox.
#[tokio::test(start_paused = true)]
async fn a_round_that_moved_mail_is_followed_at_once_one_that_didnt_waits() {
    let fake = Fake::default();
    fake.with(|b| {
        b.sender.insert("eu".to_owned(), "prod-eu".to_owned());
        b.outbox
            .insert("eu".to_owned(), vec![message("1", "orders.paid", "a")]);
        b.listening
            .insert("eu".to_owned(), vec![listener("orders.paid", &["own"])]);
    });
    let rounds = || {
        fake.0
            .lock()
            .unwrap()
            .fetched_from
            .iter()
            .filter(|d| *d == "eu")
            .count()
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(crate::run(
        postman(&fake, 3),
        Duration::from_secs(1),
        Duration::from_millis(50),
        async {
            let _ = stopped.await;
        },
    ));
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(
        rounds(),
        2,
        "the round that delivered, then the next at once"
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(rounds(), 2, "nothing moved: it waits");
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(rounds(), 3, "the round's time passed");
    fake.with(|b| {
        b.refusing.insert("eu".to_owned());
        b.outbox
            .get_mut("eu")
            .unwrap()
            .push(message("2", "orders.paid", "b"));
    });
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let refused = rounds();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        rounds(),
        refused,
        "a refused delivery is no progress: no round at once"
    );
    stop.send(()).unwrap();
    running.await.unwrap();
}
