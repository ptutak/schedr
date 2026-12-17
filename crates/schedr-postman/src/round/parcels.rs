//! A round's Parcels (decision 549, decision notes 101 and 102): what each outbox gives to
//! send, delivered to this postman's own deployments of the addressed name and published on the
//! addressed federation's Parcel topic; what its federation's topic gives, delivered and
//! answered with a signed receipt, or a receipt handed to the deployments of its sender's name.
//!
//! The postman keeps nothing of a Parcel between rounds: its sender's outbox repeats it until
//! the receipt it waits for comes back, and a deployment answers every repeat with the Parcel's
//! state, so a Parcel this round couldn't carry (a deployment down, a bus failing) comes again.

use std::collections::{BTreeMap, BTreeSet};

use futures_util::future::join_all;

use schedr_api::parcels::{InAnswer, InDelivery, InItem, OutItem, ReceiptItem, Receipts};

use super::{Mailbox, Postman};
use crate::bus::{self, Bus, Envelope, OpenedParcel, ParcelWire};
use crate::metrics::Dropped;

/// One verified item read on the federation's Parcel topic: the bus it came on, what it is, and
/// who sent it (federation, sender, postman), as its signature proves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ReadParcel {
    at: usize,
    wire: ParcelWire,
    federation: String,
    sender: String,
    postman: String,
}

/// The receipts or hint `answers` (one per deployment of the addressed name) come to
/// (`parcels/receipts/routed`, decision notes 102 and 104): every state any gave, once each, and
/// every copy any said is done, once per DAG and word, its DAG named; else `full` if any was
/// full; else the first `not here`. An item a deployment can't read says nothing.
/// Each as its word, its reason and the DAG it concerns; none: nothing to say.
#[must_use]
pub(super) fn merged(answers: &[InAnswer]) -> Vec<(String, Option<String>, Option<String>)> {
    let mut said: Vec<(String, Option<String>, Option<String>)> = Vec::new();
    // A Parcel's `refused` names the copy refused; without one it is a 1.5 deployment's word for
    // an item it can't read, which says nothing (decision 557).
    let refused = |answer: &InAnswer| {
        answer.said == "refused" && answer.copies.iter().any(|copy| copy.said == "refused")
    };
    for answer in answers {
        if (matches!(
            answer.said.as_str(),
            "delivered" | "partly_read" | "partly_read_final" | "read" | "expired"
        ) || refused(answer))
            && !said
                .iter()
                .any(|(word, _, dag)| *word == answer.said && dag.is_none())
        {
            said.push((answer.said.clone(), answer.reason.clone(), None));
        }
    }
    for answer in answers {
        for copy in &answer.copies {
            let known = said.iter().any(|(word, _, dag)| {
                *word == copy.said && dag.as_deref() == Some(copy.dag.as_str())
            });
            if !known {
                said.push((
                    copy.said.clone(),
                    copy.reason.clone(),
                    Some(copy.dag.clone()),
                ));
            }
        }
    }
    if !said.is_empty() {
        return said;
    }
    if answers.iter().any(|a| a.said == "full") {
        return vec![("full".to_owned(), None, None)];
    }
    answers
        .iter()
        .find(|a| a.said == "not_here")
        .map(|a| vec![(a.said.clone(), a.reason.clone(), None)])
        .unwrap_or_default()
}

/// What a Parcel's publishes are known by: its ID, a receipt's the ID it is about.
fn wire_id(wire: &ParcelWire) -> String {
    match wire {
        ParcelWire::Receipt { parcel_id, .. } => parcel_id.clone(),
        ParcelWire::Parcel { id, .. }
        | ParcelWire::Reply { id, .. }
        | ParcelWire::Probe { id, .. } => id.clone(),
    }
}

/// What the outboxes gave: those its own deployments take (with their source's and addressee's
/// sender names), every one as it travels on a bus (with its source's sender name), and each
/// whole one's source deployment and ID, to be told when every bus took it.
struct Given {
    local: Vec<(String, String, InItem)>,
    publish: Vec<(String, ParcelWire)>,
    from: Vec<(usize, String)>,
}

/// `item`, given by an outbox, as it travels on a bus; none for one that can't (a Parcel with
/// no depot, a reply answering nothing, a kind unknown).
fn wire_of(item: &OutItem) -> Option<ParcelWire> {
    match item.kind.as_str() {
        "parcel" => Some(ParcelWire::Parcel {
            id: item.id.clone(),
            to_federation: item.to_federation.clone(),
            to_sender: item.to_sender.clone(),
            depot: item.depot.clone()?,
            key: item.key.clone(),
            in_reply_to: item.in_reply_to.clone(),
            // Any JSON, `null` too, which an absent `data` reads as.
            data: item.data.clone().unwrap_or_default(),
            deadline: item.deadline,
            annotations: item.annotations.clone(),
        }),
        "reply" => Some(ParcelWire::Reply {
            id: item.id.clone(),
            to_federation: item.to_federation.clone(),
            to_sender: item.to_sender.clone(),
            in_reply_to: item.in_reply_to.clone()?,
            key: item.key.clone(),
            data: item.data.clone().unwrap_or_default(),
            deadline: item.deadline,
            annotations: item.annotations.clone(),
        }),
        "probe" => Some(ParcelWire::Probe {
            id: item.id.clone(),
            to_federation: item.to_federation.clone(),
            to_sender: item.to_sender.clone(),
            deadline: item.deadline,
        }),
        _ => None,
    }
}

/// Whose the sender of a Parcel is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SentBy {
    /// The postman's own federation's.
    OwnFederation,
    /// Another's.
    AnotherFederation,
}

/// `wire` as a deployment takes it, from `federation`'s `sender`; none for a receipt.
fn in_item(wire: &ParcelWire, federation: &str, sender: &str, by: SentBy) -> Option<InItem> {
    let (kind, id, depot, key, in_reply_to, data, deadline) = match wire {
        ParcelWire::Parcel {
            id,
            depot,
            key,
            in_reply_to,
            data,
            deadline,
            ..
        } => (
            "parcel",
            id,
            Some(depot.clone()),
            key.clone(),
            in_reply_to.clone(),
            Some(data.clone()),
            *deadline,
        ),
        ParcelWire::Reply {
            id,
            in_reply_to,
            key,
            data,
            deadline,
            ..
        } => (
            "reply",
            id,
            None,
            key.clone(),
            Some(in_reply_to.clone()),
            Some(data.clone()),
            *deadline,
        ),
        ParcelWire::Probe { id, deadline, .. } => ("probe", id, None, None, None, None, *deadline),
        ParcelWire::Receipt { .. } => return None,
    };
    Some(InItem {
        kind: kind.to_owned(),
        id: id.clone(),
        federation: federation.to_owned(),
        sender: sender.to_owned(),
        own: by == SentBy::OwnFederation,
        depot,
        key,
        in_reply_to,
        data,
        deadline,
    })
}

impl<M: Mailbox, B: Bus> Postman<M, B> {
    /// `envelope`, read on bus `at`'s Parcel topic `topic`: kept for this round if verified,
    /// else dropped and counted (`parcels/addressing/verified-only`).
    pub(super) fn take_parcel(&mut self, at: usize, topic: &str, envelope: &Envelope) {
        let own_key = self
            .carry
            .keys
            .as_ref()
            .and_then(|k| bus::key_id(&k.public()));
        let reader = bus::Reader {
            federation: &self.settings.federation,
            id: &self.carry.id,
            key: own_key.as_deref(),
            peers: &self.carry.peers,
        };
        let name = self.buses[at].name.clone();
        match bus::open_parcel(envelope, topic, &reader) {
            OpenedParcel::Own => {}
            OpenedParcel::Unverified(why) => {
                self.metrics.dropped(&name, Dropped::Unverified);
                self.metrics.unverified(&name, why.label());
                tracing::debug!(bus = %name, why = why.label(),
                    "read an unverified Parcel topic item: dropped (Parcels are verified only)");
            }
            OpenedParcel::Bad(why) => {
                self.metrics.dropped(&name, Dropped::Unreadable);
                tracing::debug!(bus = %name, %why, "read something that isn't a Parcel: dropped");
            }
            OpenedParcel::UnknownKind(kind) => {
                self.metrics.dropped(&name, Dropped::UnknownKind);
                tracing::debug!(bus = %name, ?kind,
                    "read a Parcel topic item of a kind this version doesn't know: dropped");
            }
            OpenedParcel::Verified(wire, federation, sender) => {
                // On its own federation's topic only, as every postman publishes it.
                if wire.to().0 == self.settings.federation {
                    self.parcels_read.push(ReadParcel {
                        at,
                        wire: *wire,
                        federation,
                        sender,
                        postman: envelope.postman.clone().unwrap_or_default(),
                    });
                } else {
                    self.metrics.dropped(&name, Dropped::Misplaced);
                }
            }
        }
    }

    /// The deployments of sender name `name` this round may call: those that answered this
    /// round, a fetch (this copy's, or its lease held by another) or their listening (agy's third
    /// review of M5.5c: one gone silent this round, its backoff set only at the round's end, held
    /// the round for its timeout). One refusing messages still gets Parcels, its refusals being
    /// of messages (agy's fourth review: not asked its listening then, it is fetched).
    fn callable_named<'n>(&'n self, name: &'n str) -> impl Iterator<Item = usize> + 'n {
        self.known
            .iter()
            .enumerate()
            .filter_map(move |(at, known)| {
                ((known.fresh || known.fetched) && known.sender.as_deref() == Some(name))
                    .then_some(at)
            })
    }

    /// Delivers `items` (each with the sender name it is addressed to) to every deployment of
    /// that name this round may call, in pieces its inbox takes (count and bytes); each item's
    /// answers at its own place, in order, so two items of one ID (two senders, two buses) never
    /// share them (agy's second review of M5.5c). An item no deployment here has the name of
    /// gets none (`parcels/routing/not-addressed`); one no inbox could take (too large, too
    /// deep) is dropped, logged: its sender's deadline ends it.
    async fn deliver_parcels(&self, items: &[(String, InItem)]) -> Vec<Vec<InAnswer>> {
        let mut calls: Vec<(usize, Vec<usize>)> = Vec::new();
        let mut by_name: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
        for (place, (to_sender, item)) in items.iter().enumerate() {
            if item
                .data
                .as_ref()
                .is_some_and(|d| super::depth(d) > super::MOST_DATA_DEPTH)
            {
                tracing::debug!(id = %item.id, "a Parcel nests deeper than an inbox reads: dropped");
                continue;
            }
            by_name.entry(to_sender.as_str()).or_default().push(place);
        }
        for (name, places) in &by_name {
            for at in self.callable_named(name) {
                let known = &self.known[at];
                let fitting: Vec<&InItem> = places.iter().map(|p| &items[*p].1).collect();
                let room = known.most_bytes.saturating_sub(super::DELIVERY_AROUND);
                let mut start = 0;
                for piece in super::pieces(&fitting, known.most_messages.max(1), known.most_bytes) {
                    let taken: Vec<usize> = places[start..start + piece.len()]
                        .iter()
                        .copied()
                        .filter(|p| {
                            let size = serde_json::to_vec(&items[*p].1).map_or(usize::MAX, |b| b.len());
                            if size > room {
                                tracing::debug!(id = %items[*p].1.id, deployment = %known.target.name,
                                    "a Parcel larger than its inbox takes: not delivered there");
                            }
                            size <= room
                        })
                        .collect();
                    start += piece.len();
                    if !taken.is_empty() {
                        calls.push((at, taken));
                    }
                }
            }
        }
        let deliveries: Vec<InDelivery> = calls
            .iter()
            .map(|(_, places)| InDelivery {
                items: places.iter().map(|p| items[*p].1.clone()).collect(),
            })
            .collect();
        let answers =
            join_all(calls.iter().zip(&deliveries).map(|((at, _), delivery)| {
                self.mailbox.parcels_in(&self.known[*at].target, delivery)
            }))
            .await;
        let mut got: Vec<Vec<InAnswer>> = vec![Vec::new(); items.len()];
        for ((at, places), answer) in calls.iter().zip(answers) {
            match answer {
                Ok(answered) => {
                    for (place, answer) in places.iter().zip(answered.answers) {
                        got[*place].push(answer);
                    }
                }
                // Its sender repeats it: nothing kept here (decision 549).
                Err(error) => tracing::debug!(deployment = %self.known[*at].target.name,
                    %error, "a delivery of Parcels failed: they come again with their repeats"),
            }
        }
        got
    }

    /// Hands `receipts` to every deployment of the name each concerns this round may call
    /// (decision note 102: only the one keeping the Parcel keeps it), in pieces its mailbox
    /// takes (count and bytes). How many were handed.
    async fn hand_receipts(&self, receipts: Vec<(String, ReceiptItem)>) -> usize {
        let mut by_name: BTreeMap<String, Vec<ReceiptItem>> = BTreeMap::new();
        for (name, receipt) in receipts {
            by_name.entry(name).or_default().push(receipt);
        }
        let mut calls = Vec::new();
        for (name, receipts) in &by_name {
            for at in self.callable_named(name) {
                let known = &self.known[at];
                for piece in super::pieces(receipts, known.most_messages.max(1), known.most_bytes) {
                    calls.push((at, piece.to_vec()));
                }
            }
        }
        let handing: Vec<Receipts> = calls
            .iter()
            .map(|(_, piece)| Receipts {
                receipts: piece.clone(),
                carried: Vec::new(),
            })
            .collect();
        let handed = join_all(calls.iter().zip(&handing).map(|((at, _), receipts)| {
            self.mailbox
                .parcels_receipts(&self.known[*at].target, receipts)
        }))
        .await;
        let mut count = 0;
        for ((at, piece), handed) in calls.iter().zip(handed) {
            match handed {
                Ok(()) => count += piece.len(),
                Err(error) => tracing::debug!(deployment = %self.known[*at].target.name,
                    %error, "receipts couldn't be handed: their Parcels' repeats ask again"),
            }
        }
        count
    }

    /// What each outbox this copy holds gives to send (decision 549): those addressed to its own
    /// federation as its deployments take them, each with its source's and its addressee's sender
    /// names; and every one as it travels on a bus, with its source's sender name.
    async fn parcels_given(&self, batches: &[(usize, schedr_api::messages::OutboxBatch)]) -> Given {
        let own = &self.settings.federation;
        let sources: Vec<(usize, String)> = batches
            .iter()
            .filter_map(|(at, batch)| batch.sender.clone().map(|s| (*at, s)))
            .collect();
        let outs = join_all(
            sources
                .iter()
                .map(|(at, _)| self.mailbox.parcels_out(&self.known[*at].target)),
        )
        .await;
        let mut local = Vec::new();
        let mut publish: Vec<(String, ParcelWire)> = Vec::new();
        let mut from: Vec<(usize, String)> = Vec::new();
        for ((at, sender), out) in sources.iter().zip(outs) {
            let items = match out {
                Ok(batch) => batch.items,
                Err(error) => {
                    tracing::debug!(deployment = %self.known[*at].target.name, %error,
                        "its Parcels can't be fetched: they wait in its outbox");
                    continue;
                }
            };
            for item in items {
                let Some(wire) = wire_of(&item) else {
                    tracing::debug!(id = %item.id, kind = %item.kind,
                        "an outbox gave a Parcel that can't travel: left there");
                    continue;
                };
                if item.to_federation == *own
                    && let Some(delivered) = in_item(&wire, own, sender, SentBy::OwnFederation)
                {
                    local.push((sender.clone(), item.to_sender.clone(), delivered));
                }
                // A whole one is reported carried once every bus took it (B340).
                if matches!(wire, ParcelWire::Parcel { .. } | ParcelWire::Reply { .. }) {
                    from.push((*at, item.id.clone()));
                }
                publish.push((sender.clone(), wire));
            }
        }
        Given {
            local,
            publish,
            from,
        }
    }

    /// Tells each deployment that gave Parcels `from` which of them every bus took (all but
    /// `missed`), in pieces its mailbox takes: they go out whole until then (B340, decision
    /// note 119). A deployment that can't be told gives them again, published again.
    async fn report_carried(&self, from: Vec<(usize, String)>, missed: &BTreeSet<String>) {
        let mut by_source: BTreeMap<usize, Vec<String>> = BTreeMap::new();
        for (at, id) in from {
            if !missed.contains(&id) {
                by_source.entry(at).or_default().push(id);
            }
        }
        let mut calls = Vec::new();
        for (at, ids) in by_source {
            for piece in ids.chunks(self.known[at].most_messages.max(1)) {
                calls.push((
                    at,
                    Receipts {
                        receipts: Vec::new(),
                        carried: piece.to_vec(),
                    },
                ));
            }
        }
        let told = join_all(calls.iter().map(|(at, receipts)| {
            self.mailbox
                .parcels_receipts(&self.known[*at].target, receipts)
        }))
        .await;
        for ((at, _), told) in calls.iter().zip(told) {
            if let Err(error) = told {
                tracing::debug!(deployment = %self.known[*at].target.name, %error,
                    "Parcels carried couldn't be told: they come again whole");
            }
        }
    }

    /// The receipts `answers` (each at its item's place in `local`) come to: each for the
    /// deployments of its source's sender name, said `at`.
    fn local_receipts(
        &self,
        local: &[(String, String, InItem)],
        answers: &[Vec<InAnswer>],
        at: jiff::Timestamp,
    ) -> Vec<(String, ReceiptItem)> {
        let mut receipts = Vec::new();
        for ((from, to, item), answers) in local.iter().zip(answers) {
            for (said, reason, dag) in merged(answers) {
                receipts.push((
                    from.clone(),
                    ReceiptItem {
                        parcel_id: item.id.clone(),
                        said,
                        reason,
                        dag,
                        federation: self.settings.federation.clone(),
                        sender: to.clone(),
                        postman: self.carry.id.clone(),
                        at,
                    },
                ));
            }
        }
        receipts
    }

    /// This round's Parcels (decision 549): what each outbox this copy holds gives, delivered
    /// here when addressed to its own federation and published on every bus for the addressed
    /// federation; what its federation's topic gave, delivered and answered, or handed on. How
    /// many items it carried: progress, for the next round to follow at once.
    pub(super) async fn carry_parcels(
        &mut self,
        batches: &[(usize, schedr_api::messages::OutboxBatch)],
        now: std::time::Instant,
    ) -> usize {
        let own = self.settings.federation.clone();
        let Given {
            local,
            publish,
            from,
        } = self.parcels_given(batches).await;
        // Its own federation's: delivered here, the answers handed straight back.
        let to_local: Vec<(String, InItem)> = local
            .iter()
            .map(|(_, to, item)| (to.clone(), item.clone()))
            .collect();
        let local_answers = self.deliver_parcels(&to_local).await;
        let at = jiff::Timestamp::now();
        let mut receipts = self.local_receipts(&local, &local_answers, at);
        // What its federation's topic gave: items delivered and answered on the bus they came
        // on, each at its own place (two of one ID never share an answer or a return address).
        let read = std::mem::take(&mut self.parcels_read);
        let mut incoming = Vec::new();
        let mut origins: Vec<(usize, String, String)> = Vec::new();
        for one in read {
            match &one.wire {
                ParcelWire::Receipt {
                    parcel_id,
                    to_sender,
                    said,
                    reason,
                    dag,
                    at,
                    ..
                } => receipts.push((
                    to_sender.clone(),
                    ReceiptItem {
                        parcel_id: parcel_id.clone(),
                        said: said.clone(),
                        reason: reason.clone(),
                        dag: dag.clone(),
                        federation: one.federation.clone(),
                        sender: one.sender.clone(),
                        postman: one.postman.clone(),
                        at: *at,
                    },
                )),
                wire => {
                    let to = wire.to().1.to_owned();
                    let by = if one.federation == own {
                        SentBy::OwnFederation
                    } else {
                        SentBy::AnotherFederation
                    };
                    if let Some(item) = in_item(wire, &one.federation, &one.sender, by) {
                        origins.push((one.at, one.federation.clone(), one.sender.clone()));
                        incoming.push((to, item));
                    }
                }
            }
        }
        let answered = self.deliver_parcels(&incoming).await;
        let mut carried = self.hand_receipts(receipts).await;
        carried += local_answers.iter().filter(|a| !a.is_empty()).count();
        // Receipts back on the bus each came on, to its sender's federation's topic.
        let mut answers: Vec<(usize, String, ParcelWire)> = Vec::new();
        for (((to, item), (at_bus, federation, sender)), got) in
            incoming.iter().zip(&origins).zip(&answered)
        {
            if got.is_empty() {
                continue;
            }
            carried += 1;
            for (said, reason, dag) in merged(got) {
                answers.push((
                    *at_bus,
                    to.clone(),
                    ParcelWire::Receipt {
                        parcel_id: item.id.clone(),
                        to_federation: federation.clone(),
                        to_sender: sender.clone(),
                        said,
                        reason,
                        dag,
                        at,
                    },
                ));
            }
        }
        let (published, missed) = self.publish_parcels(publish, answers, now).await;
        self.report_carried(from, &missed).await;
        carried + published
    }

    /// Publishes `parcels` (each with its source's sender name) on every bus, and `answers` on
    /// the bus each is for, signed (`parcels/addressing/verified-only`: unsigned, nothing goes);
    /// a bus failing waits as for messages. How many it published, and the IDs of `parcels` some
    /// bus didn't take (in its wait, or refusing): they are published again (B340).
    async fn publish_parcels(
        &mut self,
        parcels: Vec<(String, ParcelWire)>,
        answers: Vec<(usize, String, ParcelWire)>,
        now: std::time::Instant,
    ) -> (usize, BTreeSet<String>) {
        let mut missed = BTreeSet::new();
        if self.buses.is_empty() || (parcels.is_empty() && answers.is_empty()) {
            return (0, missed);
        }
        let all = || parcels.iter().map(|(_, wire)| wire_id(wire)).collect();
        let Some(keys) = &self.carry.keys else {
            tracing::warn!(
                "Parcels travel signed only: this postman has no key \
                ([postman] key_file), so it publishes none"
            );
            return (0, all());
        };
        let mut planned: Vec<(usize, String, String, Envelope)> = Vec::new();
        for at in 0..self.buses.len() {
            if !self.buses[at].callable(now) {
                missed.extend(all());
                continue;
            }
            let prefix = self.buses[at].bus.prefix().to_owned();
            let mine = parcels.iter().map(|(sender, wire)| (sender, wire)).chain(
                answers
                    .iter()
                    .filter(|(on, _, _)| *on == at)
                    .map(|(_, sender, wire)| (sender, wire)),
            );
            for (sender, wire) in mine {
                let topic = bus::parcel_topic(&prefix, wire.to().0);
                // A federation whose topic Kafka can't name: refused here, never a bus failure
                // (agy's second review of M5.5c); its sender's deadline ends it.
                if topic.len() > bus::TOPIC_MOST {
                    tracing::warn!(federation = %wire.to().0, %topic,
                        "a Parcel to a federation whose Parcel topic is longer than Kafka takes: \
                         not published");
                    continue;
                }
                let key = wire_id(wire);
                match bus::seal_parcel(
                    keys,
                    (&self.settings.federation, sender, &self.carry.id),
                    wire,
                    &topic,
                ) {
                    Ok(envelope) => planned.push((at, topic, key, envelope)),
                    Err(e) => tracing::warn!(error = %e, "a Parcel can't be written for a bus"),
                }
            }
        }
        let results = join_all((0..self.buses.len()).map(|at| {
            let mine: Vec<&(usize, String, String, Envelope)> =
                planned.iter().filter(|p| p.0 == at).collect();
            let bus = &self.buses[at].bus;
            async move {
                if mine.is_empty() {
                    return Vec::new();
                }
                let items: Vec<bus::Publish<'_>> = mine
                    .iter()
                    .map(|(_, topic, key, envelope)| bus::Publish {
                        topic,
                        key,
                        envelope,
                    })
                    .collect();
                bus.publish_many(&items).await
            }
        }))
        .await;
        let mut published = 0;
        for (at, results) in results.into_iter().enumerate() {
            let mine: Vec<&(usize, String, String, Envelope)> =
                planned.iter().filter(|p| p.0 == at).collect();
            let mut failed: Option<String> = None;
            let mut accepted = false;
            for ((_, topic, key, _), result) in mine.iter().zip(results) {
                if result.is_err() {
                    missed.insert(key.clone());
                }
                match result {
                    Ok(kept) => {
                        published += 1;
                        accepted = true;
                        self.metrics.published(&self.buses[at].name);
                        // As a message's (decision note 92): nobody reads that topic yet.
                        if kept == bus::Published::Unrouted {
                            self.unrouted(at, topic, now);
                        }
                    }
                    Err(e) => {
                        failed.get_or_insert(e);
                    }
                }
            }
            match failed {
                Some(e) => self.bus_failed(at, "publishing Parcels", &e),
                None if accepted => self.bus_works(at),
                None => {}
            }
        }
        (published, missed)
    }
}
