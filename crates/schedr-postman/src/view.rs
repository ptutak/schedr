//! The postman's view of itself (decision notes 61 and 97), served read-only on its view port
//! for the federated postman UI: what each round knows (its deployments, buses, peers), and
//! the last hour's counts summed over its copies' latest reports, read back from one of its
//! deployments, so whichever copy answers speaks for the whole postman.

use std::collections::BTreeMap;
use std::time::Duration;

use schedr_api::messages::{
    BusReport, MessageCount, PeerReport, PostmanReport, PostmanView, UnverifiedCount, ViewCopy,
    ViewDeployment,
};
use schedr_api::views::PostmanReportView;

#[cfg(test)]
mod tests;

/// What a round knows, sent to the view port after each round.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Snapshot {
    /// Each deployment it serves.
    pub deployments: Vec<ViewDeployment>,
    /// Its buses.
    pub buses: Vec<BusReport>,
    /// The peers it trusts.
    pub peers: Vec<PeerReport>,
    /// Its own last report: its counts when no deployment gives its copies' back.
    pub own: Option<PostmanReport>,
    /// Its own key's short fingerprint.
    pub key: Option<String>,
    /// When the round it comes from ended.
    pub at: Option<jiff::Timestamp>,
}

/// Who answers: the postman's id, federation and version, and this copy.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Who {
    /// Its id.
    pub id: String,
    /// Its federation.
    pub federation: String,
    /// Its version.
    pub version: String,
    /// This copy.
    pub copy: String,
}

/// When a report received before it is a copy gone, at `now`: `fresh_for` ago.
fn fresh_after(now: jiff::Timestamp, fresh_for: Duration) -> jiff::Timestamp {
    let fresh_for = jiff::SignedDuration::try_from(fresh_for).unwrap_or(jiff::SignedDuration::MAX);
    now.checked_sub(fresh_for).unwrap_or(jiff::Timestamp::MIN)
}

/// Whether a deployment's `reports` are current for `who` at `now`: they hold this copy's own
/// report, fresh. A deployment just added, restarted empty or lagging holds none, and its
/// answer would say the postman counted nothing (agy's review of M5.4g): the next is asked.
#[must_use]
pub fn holds(
    reports: &[PostmanReportView],
    who: &Who,
    (now, fresh_for): (jiff::Timestamp, Duration),
) -> bool {
    let after = fresh_after(now, fresh_for);
    reports
        .iter()
        .any(|r| r.postman == who.id && r.copy == who.copy && r.received_at >= after)
}

/// The view at `now` from `snapshot` and its copies' `reports` as a deployment keeps them.
/// This copy's counts are always its own, its freshest (agy's second review of M5.4g: its kept
/// report could age out before a sibling's); its siblings' are their reports fresher than
/// `fresh_for` (an older one is a copy gone), taken only from reports holding this copy's
/// own, so the deployment is current. Otherwise its own only, said so.
#[must_use]
pub fn view(
    who: &Who,
    snapshot: &Snapshot,
    reports: Option<&[PostmanReportView]>,
    (now, fresh_for): (jiff::Timestamp, Duration),
) -> PostmanView {
    let fresh_after = fresh_after(now, fresh_for);
    let mine = |r: &&PostmanReportView| r.postman == who.id && r.copy == who.copy;
    // Current as the reader takes them: holding this copy's own report, fresh; reports read
    // long ago (the reader stuck on deployments not answering) are no copies' counts (Codex's
    // review of M5.4g).
    let current = reports.filter(|given| holds(given, who, (now, fresh_for)));
    let (counted, summed, copies): (&str, Vec<&PostmanReport>, Vec<ViewCopy>) = match current {
        None => ("own", snapshot.own.iter().collect(), Vec::new()),
        Some(given) => {
            let siblings: Vec<&PostmanReportView> = given
                .iter()
                .filter(|r| r.postman == who.id && !mine(r) && r.received_at >= fresh_after)
                .collect();
            let reported = given.iter().filter(mine).map(|r| r.received_at).max();
            let copies = std::iter::once(ViewCopy {
                copy: who.copy.clone(),
                received_at: reported,
            })
            .chain(siblings.iter().map(|r| ViewCopy {
                copy: r.copy.clone(),
                received_at: Some(r.received_at),
            }))
            .collect();
            let summed = snapshot
                .own
                .iter()
                .chain(siblings.iter().map(|r| &r.report))
                .collect();
            ("copies", summed, copies)
        }
    };
    let (counts, unverified) = summed_counts(&summed);
    PostmanView {
        id: who.id.clone(),
        federation: who.federation.clone(),
        version: who.version.clone(),
        copy: who.copy.clone(),
        key: snapshot.key.clone(),
        at: snapshot.at,
        buses: snapshot.buses.clone(),
        peers: snapshot.peers.clone(),
        deployments: snapshot.deployments.clone(),
        counts,
        unverified,
        copies,
        counted: counted.to_owned(),
    }
}

/// The counts of `reports` summed, by name and origin, and by bus and why.
fn summed_counts(reports: &[&PostmanReport]) -> (Vec<MessageCount>, Vec<UnverifiedCount>) {
    type Key = (String, Option<String>, Option<String>, Option<String>);
    let mut counts: BTreeMap<Key, (u64, u64)> = BTreeMap::new();
    let mut unverified: BTreeMap<(String, String), u64> = BTreeMap::new();
    for report in reports {
        for count in &report.counts {
            let key = (
                count.name.clone(),
                count.from_deployment.clone(),
                count.federation.clone(),
                count.sender.clone(),
            );
            let entry = counts.entry(key).or_default();
            entry.0 += count.taken;
            entry.1 += count.delivered;
        }
        for count in &report.unverified {
            *unverified
                .entry((count.bus.clone(), count.why.clone()))
                .or_default() += count.count;
        }
    }
    (
        counts
            .into_iter()
            .map(
                |((name, from_deployment, federation, sender), (taken, delivered))| MessageCount {
                    name,
                    from_deployment,
                    federation,
                    sender,
                    taken,
                    delivered,
                },
            )
            .collect(),
        unverified
            .into_iter()
            .map(|((bus, why), count)| UnverifiedCount { bus, why, count })
            .collect(),
    )
}
