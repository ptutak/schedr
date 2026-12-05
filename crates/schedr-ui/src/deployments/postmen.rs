//! The postmen on the Deployments page (decision notes 54, 90, 94 and 96): who links which
//! deployments, worked out from postman IDs only (each deployment's `postman_leases`); the
//! reports fill in the details (buses, peers, counts), never the lines.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use jiff::Timestamp;
use schedr_api::messages::{BusReport, PostmanReport};
use schedr_api::views::{PostmanReportView, ProblemView};

use super::{Asked, NodePanel, anchor_part, short};

/// A bus as the page tells buses apart: its kind, brokers and prefix (decision note 94).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BusKey {
    /// `kafka` or `rabbitmq`.
    pub kind: String,
    /// Its brokers, sorted.
    pub brokers: Vec<String>,
    /// Its prefix.
    pub prefix: String,
}

impl BusKey {
    fn of(bus: &BusReport) -> Self {
        let mut brokers = bus.brokers.clone();
        brokers.sort();
        Self {
            kind: bus.kind.clone(),
            brokers,
            prefix: bus.prefix.clone(),
        }
    }

    /// Its title on the page: `kafka k1:9092 · schedr-`.
    #[must_use]
    pub fn title(&self) -> String {
        format!("{} {} · {}", self.kind, self.brokers.join(","), self.prefix)
    }
}

/// A postman as the page draws it.
#[derive(Debug, Clone)]
pub struct Drawn {
    /// Its id.
    pub id: String,
    /// The deployments it fetches, as indexes into the asked ones.
    pub deployments: Vec<usize>,
    /// Its buses: the majority's among its deployments' reports.
    pub buses: Vec<BusKey>,
    /// Its federation, as its newest fetch said.
    pub federation: Option<String>,
    /// The federations it trusts, by its fresh reports (its own left out).
    pub trusts: BTreeSet<String>,
    /// How bad its problems are.
    pub level: super::Level,
    /// Its panel.
    pub panel: NodePanel,
}

/// What the page knows of the postmen.
#[derive(Debug, Clone, Default)]
pub struct Postmen {
    /// Each postman, by id.
    pub drawn: Vec<Drawn>,
    /// Each asked deployment's federation: its postmen's, the first named.
    pub federation: Vec<Option<String>>,
    /// Each asked deployment's fan-in (it listens to some name) and fan-out (its messages were
    /// taken in the last hour), as its postmen's reports say.
    pub fan: Vec<(bool, bool)>,
    /// The federations joined by trust both ways, as the page's reports show (decision note 98).
    pub trust_groups: Vec<BTreeSet<String>>,
}

/// A postman's anchor on the Deployments page.
#[must_use]
pub fn postman_anchor(id: &str) -> String {
    format!("postman.{}", anchor_part(id))
}

/// A postman as its fetches said: its deployments, and its federation and version as of the
/// newest.
type Seen = (BTreeSet<usize>, Option<String>, String, Timestamp);

/// A report and the deployment (asked index) keeping it.
type Kept<'a> = (usize, &'a PostmanReportView);

/// The postmen of `asked`, their reports older than `stale` at `now` stale.
#[must_use]
pub fn postmen(asked: &[Asked], now: Timestamp, stale: Duration) -> Postmen {
    // Each postman's deployments, and its federation and version as its newest fetch said
    // (agy's second review of M5.4f: a deployment it no longer serves said an older one).
    let mut by_id: BTreeMap<&str, Seen> = BTreeMap::new();
    let mut kept: BTreeMap<&str, Vec<Kept<'_>>> = BTreeMap::new();
    let mut federation = vec![None; asked.len()];
    let mut newest: Vec<Option<Timestamp>> = vec![None; asked.len()];
    for (at, one) in asked.iter().enumerate() {
        let Ok(view) = &one.answer else { continue };
        for seen in &view.postmen {
            let entry = by_id
                .entry(seen.postman.as_str())
                .or_insert_with(|| (BTreeSet::new(), None, String::new(), Timestamp::MIN));
            entry.0.insert(at);
            if seen.seen_at >= entry.3 {
                entry.1.clone_from(&seen.federation);
                entry.2.clone_from(&seen.version);
                entry.3 = seen.seen_at;
            }
            // Its federation the newest fetch's, not the first row's (agy's third review of
            // M5.4f: a postman it left, its row kept, named another).
            if newest[at].is_none_or(|n| seen.seen_at > n) {
                newest[at] = Some(seen.seen_at);
                federation[at].clone_from(&seen.federation);
            }
        }
        for report in &view.postman_reports {
            kept.entry(report.postman.as_str())
                .or_default()
                .push((at, report));
        }
    }
    let stale = jiff::SignedDuration::try_from(stale).unwrap_or(jiff::SignedDuration::MAX);
    let fresh_after = now.checked_sub(stale).unwrap_or(Timestamp::MIN);
    let mut fan = vec![(false, false); asked.len()];
    let mut drawn: Vec<Drawn> = by_id
        .into_iter()
        .map(|(id, (deployments, fed, version, _))| {
            let reports = kept.remove(id).unwrap_or_default();
            drawn(
                (id, fed, version),
                deployments.into_iter().collect(),
                &reports,
                (asked, fresh_after, now),
                &mut fan,
            )
        })
        .collect();
    let trusts = trusts_of(&drawn);
    one_sided(&mut drawn, &trusts);
    Postmen {
        drawn,
        federation,
        fan,
        trust_groups: crate::trust::groups(&trusts),
    }
}

/// What each federation on the page trusts, by its postmen's fresh reports.
fn trusts_of(drawn: &[Drawn]) -> BTreeMap<String, BTreeSet<String>> {
    let mut trusts: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for one in drawn {
        if let Some(federation) = &one.federation {
            trusts
                .entry(federation.clone())
                .or_default()
                .extend(one.trusts.iter().cloned());
        }
    }
    trusts
}

/// Trust on one side only, warned about on the trusting postman (decision note 98): a peer the
/// page sees whose postmen don't trust this one's federation back.
fn one_sided(drawn: &mut [Drawn], trusts: &BTreeMap<String, BTreeSet<String>>) {
    for one in drawn.iter_mut() {
        let Some(federation) = one.federation.clone() else {
            continue;
        };
        for peer in &one.trusts {
            let Some(theirs) = trusts.get(peer) else {
                continue;
            };
            if !theirs.contains(&federation) {
                one.panel.problems.push(ProblemView {
                    error: false,
                    message: format!(
                        "`{federation}` trusts `{peer}`, but `{peer}`'s postmen don't trust \
                         `{federation}`: its messages arrive there unverified"
                    ),
                });
            }
        }
        one.level = super::Level::of(&one.panel.problems);
    }
}

/// One postman: its buses by majority, its counts over its copies' fresh reports, its warnings
/// and panel; the fan of each of its deployments marked.
fn drawn(
    (id, federation, version): (&str, Option<String>, String),
    deployments: Vec<usize>,
    reports: &[Kept<'_>],
    (asked, fresh_after, now): (&[Asked], Timestamp, Timestamp),
    fan: &mut [(bool, bool)],
) -> Drawn {
    let mut problems = Vec::new();
    // Each copy's latest, wherever kept.
    let mut copies: BTreeMap<&str, &PostmanReportView> = BTreeMap::new();
    for (_, report) in reports {
        let newer = copies
            .get(report.copy.as_str())
            .is_none_or(|had| report.received_at > had.received_at);
        if newer {
            copies.insert(report.copy.as_str(), report);
        }
    }
    let fresh: Vec<&PostmanReport> = copies
        .values()
        .filter(|r| r.received_at >= fresh_after)
        .map(|r| &r.report)
        .collect();
    // Each deployment's latest report of this postman: its buses, and its name in the
    // postman's config.
    let mut latest: BTreeMap<usize, &PostmanReportView> = BTreeMap::new();
    for (at, report) in reports {
        let newer = latest
            .get(at)
            .is_none_or(|had| report.received_at > had.received_at);
        if newer {
            latest.insert(*at, report);
        }
    }
    // The vote over fresh reports, so a deployment no longer served doesn't outvote the
    // others (agy's review of M5.4f); over every one when none is fresh.
    let voting: BTreeMap<usize, &PostmanReportView> =
        if latest.values().any(|r| r.received_at >= fresh_after) {
            latest
                .iter()
                .filter(|(_, r)| r.received_at >= fresh_after)
                .map(|(at, r)| (*at, *r))
                .collect()
        } else {
            latest.clone()
        };
    let buses = majority_buses(id, &voting, asked, &mut problems);
    copies_apart(id, &copies, fresh_after, &buses, &mut problems);
    mark_fan(&latest, &fresh, fan);
    let mut facts = vec![
        (
            "Federation".to_owned(),
            federation
                .clone()
                .unwrap_or_else(|| "(none said)".to_owned()),
        ),
        ("Version".to_owned(), version),
        (
            "Deployments".to_owned(),
            deployments
                .iter()
                .map(|at| asked[*at].name.as_str())
                .collect::<Vec<_>>()
                .join(", "),
        ),
    ];
    copy_facts(&copies, (fresh_after, now), &mut facts, &mut problems);
    let shown = if buses.is_empty() {
        "none".to_owned()
    } else {
        buses
            .iter()
            .map(BusKey::title)
            .collect::<Vec<_>>()
            .join("; ")
    };
    facts.push(("Buses".to_owned(), shown));
    peers_and_counts(federation.as_deref(), &fresh, &mut facts, &mut problems);
    let trusts: BTreeSet<String> = fresh
        .iter()
        .flat_map(|r| &r.peers)
        .map(|p| p.name.clone())
        .filter(|name| Some(name) != federation.as_ref())
        .collect();
    let level = super::Level::of(&problems);
    let panel = NodePanel {
        anchor: postman_anchor(id),
        title: federation.as_deref().map_or_else(
            || format!("Postman {id}"),
            |f| format!("Postman {id} · {f}"),
        ),
        facts,
        problems,
        config: String::new(),
        no_config: "",
        connections: Vec::new(),
        metrics: String::new(),
    };
    Drawn {
        id: id.to_owned(),
        deployments,
        buses,
        federation,
        trusts,
        level,
        panel,
    }
}

/// Marks each of `latest`'s deployments' fan from `fresh` reports: in when it listens to some
/// name, out when messages left its outbox in the last hour (decision notes 54 and 94).
fn mark_fan(
    latest: &BTreeMap<usize, &PostmanReportView>,
    fresh: &[&PostmanReport],
    fan: &mut [(bool, bool)],
) {
    for (at, report) in latest {
        let name = report.report.to.as_str();
        if name.is_empty() {
            continue;
        }
        let listens = fresh.iter().any(|r| {
            r.listening
                .iter()
                .any(|l| l.deployment == name && !l.listening.is_empty())
        });
        let sends = fresh.iter().any(|r| {
            r.counts
                .iter()
                .any(|c| c.from_deployment.as_deref() == Some(name) && c.taken > 0)
        });
        fan[*at].0 |= listens;
        fan[*at].1 |= sends;
    }
}

/// Each copy's report's age as a fact; a stale one, or none at all, warned about.
fn copy_facts(
    copies: &BTreeMap<&str, &PostmanReportView>,
    (fresh_after, now): (Timestamp, Timestamp),
    facts: &mut Vec<(String, String)>,
    problems: &mut Vec<ProblemView>,
) {
    // A stale copy beside a fresh one is a copy gone (a restart takes a new one): said, not
    // warned (agy's review of M5.4f); only no fresh copy at all is a warning.
    for (copy, report) in copies {
        let secs = now.duration_since(report.received_at).as_secs().max(0);
        let state = if report.received_at >= fresh_after {
            format!("its report {secs} s old")
        } else {
            format!("its report {secs} s old, stale: its counts left out")
        };
        facts.push((format!("Copy {}", short(copy)), state));
    }
    let fresh = copies.values().any(|r| r.received_at >= fresh_after);
    if !copies.is_empty() && !fresh {
        problems.push(ProblemView {
            error: false,
            message: "no copy has reported lately: every report is stale, its counts left out"
                .to_owned(),
        });
    }
    if copies.is_empty() {
        problems.push(ProblemView {
            error: false,
            message: "no report of it yet: its buses, peers and counts unknown".to_owned(),
        });
    }
}

/// A fresh copy on other buses than `buses` warned about, whichever copy each deployment heard
/// from last (agy's second review of M5.4f: two copies apart drew one bus or the other).
fn copies_apart(
    id: &str,
    copies: &BTreeMap<&str, &PostmanReportView>,
    fresh_after: Timestamp,
    buses: &[BusKey],
    problems: &mut Vec<ProblemView>,
) {
    for (copy, report) in copies {
        let mut set: Vec<BusKey> = report.report.buses.iter().map(BusKey::of).collect();
        set.sort();
        set.dedup();
        if report.received_at >= fresh_after && set != buses {
            problems.push(ProblemView {
                error: false,
                message: format!(
                    "copy {} of postman {id} is on buses [{}], most of its deployments on [{}]",
                    short(copy),
                    set.iter().map(BusKey::title).collect::<Vec<_>>().join("; "),
                    buses
                        .iter()
                        .map(BusKey::title)
                        .collect::<Vec<_>>()
                        .join("; ")
                ),
            });
        }
    }
}

/// The buses most of `latest`'s deployments report for postman `id`; each deployment
/// reporting others warned about (decision note 94).
fn majority_buses(
    id: &str,
    latest: &BTreeMap<usize, &PostmanReportView>,
    asked: &[Asked],
    problems: &mut Vec<ProblemView>,
) -> Vec<BusKey> {
    let sets: BTreeMap<usize, Vec<BusKey>> = latest
        .iter()
        .map(|(at, r)| {
            let mut set: Vec<BusKey> = r.report.buses.iter().map(BusKey::of).collect();
            set.sort();
            set.dedup();
            (*at, set)
        })
        .collect();
    let mut votes: BTreeMap<&Vec<BusKey>, usize> = BTreeMap::new();
    for set in sets.values() {
        *votes.entry(set).or_default() += 1;
    }
    let Some(most) = votes.values().copied().max() else {
        return Vec::new();
    };
    // Ties go to the first in order: one rule, the same page each time.
    let Some(chosen) = votes
        .iter()
        .find(|(_, count)| **count == most)
        .map(|(set, _)| (*set).clone())
    else {
        return Vec::new();
    };
    for (at, set) in &sets {
        if *set != chosen {
            let titles: Vec<String> = set.iter().map(BusKey::title).collect();
            problems.push(ProblemView {
                error: false,
                message: format!(
                    "`{}` has postman {id} on buses [{}], most of its deployments on [{}]",
                    asked[*at].name,
                    titles.join("; "),
                    chosen
                        .iter()
                        .map(BusKey::title)
                        .collect::<Vec<_>>()
                        .join("; ")
                ),
            });
        }
    }
    chosen
}

/// The trusted peers and the last hour's counts, summed over `fresh` reports, as facts; dead
/// edges warned about (decision notes 54 and 94): a peer not heard from in the last hour, and
/// what was delivered unverified.
fn peers_and_counts(
    own: Option<&str>,
    fresh: &[&PostmanReport],
    facts: &mut Vec<(String, String)>,
    problems: &mut Vec<ProblemView>,
) {
    let mut peers: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    let mut taken: BTreeMap<&str, u64> = BTreeMap::new();
    let mut delivered: BTreeMap<&str, u64> = BTreeMap::new();
    let mut heard: BTreeSet<&str> = BTreeSet::new();
    let mut unverified: BTreeMap<&str, u64> = BTreeMap::new();
    for report in fresh {
        for peer in &report.peers {
            peers
                .entry(peer.name.as_str())
                .or_default()
                .extend(peer.fingerprints.iter().map(String::as_str));
        }
        for count in &report.counts {
            *taken.entry(count.name.as_str()).or_default() += count.taken;
            *delivered.entry(count.name.as_str()).or_default() += count.delivered;
            if count.delivered > 0
                && let Some(federation) = count.federation.as_deref()
            {
                heard.insert(federation);
            }
        }
        for count in &report.unverified {
            *unverified.entry(count.why.as_str()).or_default() += count.count;
        }
    }
    let trusted: Vec<String> = peers
        .iter()
        .map(|(name, prints)| {
            format!(
                "{name} ({})",
                prints.iter().copied().collect::<Vec<_>>().join(", ")
            )
        })
        .collect();
    facts.push((
        "Trusted peers".to_owned(),
        if trusted.is_empty() {
            "none".to_owned()
        } else {
            trusted.join("; ")
        },
    ));
    for name in taken
        .keys()
        .chain(delivered.keys())
        .collect::<BTreeSet<_>>()
    {
        facts.push((
            format!("Last hour · {name}"),
            format!(
                "taken {} · delivered {}",
                taken.get(name).copied().unwrap_or(0),
                delivered.get(name).copied().unwrap_or(0)
            ),
        ));
    }
    for peer in peers.keys() {
        if Some(*peer) != own && !heard.contains(peer) {
            problems.push(ProblemView {
                error: false,
                message: format!("trusted peer `{peer}`: nothing from it in the last hour"),
            });
        }
    }
    let total: u64 = unverified.values().sum();
    if total > 0 {
        let why: Vec<String> = unverified
            .iter()
            .map(|(why, count)| format!("{why} {count}"))
            .collect();
        problems.push(ProblemView {
            error: false,
            message: format!(
                "{total} messages read on a bus delivered unverified in the last hour ({})",
                why.join(", ")
            ),
        });
    }
}
