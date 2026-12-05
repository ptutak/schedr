use std::time::Duration;

use pretty_assertions::assert_eq;
use schedr_api::messages::{
    BusReport, MessageCount, PeerReport, PostmanView, ReportedListener, ViewDeployment,
};

use super::*;

fn now() -> jiff::Timestamp {
    "2026-12-05T12:00:00Z".parse().unwrap()
}

fn kafka() -> BusReport {
    BusReport {
        name: "main".to_owned(),
        kind: "kafka".to_owned(),
        brokers: vec!["k:9092".to_owned()],
        prefix: "schedr-".to_owned(),
    }
}

fn deployment(name: &str, listens: &[&str]) -> ViewDeployment {
    ViewDeployment {
        name: name.to_owned(),
        sender: Some(name.to_owned()),
        listening: listens
            .iter()
            .map(|l| ReportedListener {
                listened: (*l).to_owned(),
                messages: serde_json::json!(["trusted"]),
            })
            .collect(),
        last_heard: Some(now()),
        down: None,
    }
}

/// A postman `id` of `federation` with `key`, trusting `peers` (name, fingerprint), serving
/// `deployments`, on Kafka.
fn view(
    id: &str,
    federation: &str,
    key: &str,
    peers: &[(&str, &str)],
    deployments: Vec<ViewDeployment>,
) -> PostmanView {
    PostmanView {
        id: id.to_owned(),
        federation: federation.to_owned(),
        version: "1.4.0".to_owned(),
        copy: "c".to_owned(),
        key: Some(key.to_owned()),
        at: Some(now()),
        buses: vec![kafka()],
        peers: peers
            .iter()
            .map(|(name, print)| PeerReport {
                name: (*name).to_owned(),
                fingerprints: vec![(*print).to_owned()],
            })
            .collect(),
        deployments,
        counts: vec![MessageCount {
            name: "orders.paid".to_owned(),
            from_deployment: Some("eu".to_owned()),
            federation: None,
            sender: None,
            taken: 3,
            delivered: 0,
        }],
        counted: "copies".to_owned(),
        ..PostmanView::default()
    }
}

fn asked(name: &str, view: PostmanView) -> Asked {
    Asked {
        name: name.to_owned(),
        answer: Ok(view),
        took: Duration::from_millis(4),
    }
}

/// Decision notes 61 and 97: two federations trusting each other on one Kafka: one broker in
/// the middle, a block above and one below, each postman linked to it, trust both ways; a
/// federation of two postmen drawn as two, each with its own deployments.
#[test]
fn two_federations_and_their_trust_on_one_bus() {
    let asked = [
        asked(
            "acme-1",
            view(
                "acme-1",
                "acme",
                "aaaa",
                &[("globex", "bbbb")],
                vec![deployment("eu", &["orders."])],
            ),
        ),
        asked(
            "acme-2",
            view(
                "acme-2",
                "acme",
                "aaaa",
                &[("globex", "bbbb")],
                vec![deployment("us", &["orders.paid"])],
            ),
        ),
        asked(
            "globex",
            view(
                "globex-p",
                "globex",
                "bbbb",
                &[("acme", "aaaa")],
                vec![deployment("lab", &["orders.paid"])],
            ),
        ),
    ];
    let map = map(&asked, "", (now(), Duration::from_mins(2)));
    let blocks: Vec<&str> = map.blocks.iter().map(|b| b.title.as_str()).collect();
    assert_eq!(blocks, ["acme", "globex"]);
    let broker = map.nodes.iter().find(|n| n.kind == "broker").unwrap();
    assert!(
        map.blocks[0].y + map.blocks[0].height < broker.y,
        "acme above"
    );
    assert!(map.blocks[1].y > broker.y + broker.height, "globex below");
    let postmen: Vec<&str> = map
        .nodes
        .iter()
        .filter(|n| n.kind == "postman")
        .map(|n| n.label.as_str())
        .collect();
    assert_eq!(postmen, ["acme-1", "acme-2", "globex-p"]);
    let buses = map.lines.iter().filter(|l| l.kind == "bus").count();
    assert_eq!(buses, 3);
    let trust = map.lines.iter().filter(|l| l.kind == "trust").count();
    assert_eq!(trust, 4, "each acme postman to globex's, and back");
    assert_eq!(map.warnings, []);
    let deployments: Vec<&str> = map
        .nodes
        .iter()
        .filter(|n| n.kind == "deployment")
        .map(|n| n.label.as_str())
        .collect();
    assert_eq!(deployments, ["eu", "us", "lab"]);
    assert!(map.panels.iter().any(|p| p.anchor == "map.broker.0"));
    let paid = map.names.iter().find(|n| n.name == "orders.paid").unwrap();
    assert_eq!(
        (paid.listeners, paid.taken),
        (2, 9),
        "each postman's 3, summed"
    );
}

/// Decision note 61: a peer trusted by a key that isn't its own, trust one side only, and a
/// postman not answering are warned about, the edge marked.
#[test]
fn a_wrong_key_one_sided_trust_and_silence_are_warned() {
    let asked = [
        asked(
            "acme",
            view(
                "acme-p",
                "acme",
                "aaaa",
                &[("globex", "zzzz")],
                vec![deployment("eu", &[])],
            ),
        ),
        asked(
            "globex",
            view(
                "globex-p",
                "globex",
                "bbbb",
                &[],
                vec![deployment("lab", &[])],
            ),
        ),
        Asked {
            name: "initech".to_owned(),
            answer: Err("connection refused".to_owned()),
            took: Duration::from_millis(9),
        },
    ];
    let map = map(&asked, "", (now(), Duration::from_mins(2)));
    let messages: Vec<&str> = map.warnings.iter().map(|w| w.message.as_str()).collect();
    assert!(
        messages
            .iter()
            .any(|m| m.contains("`initech` doesn't answer")),
        "{messages:?}"
    );
    assert!(
        map.warnings[0].error && map.warnings[1].error,
        "errors first"
    );
    assert!(
        messages.iter().any(|m| m.contains("signs with bbbb")),
        "{messages:?}"
    );
    assert!(
        messages.iter().any(|m| m.contains("doesn't trust `acme`")),
        "{messages:?}"
    );
    assert!(map.lines.iter().any(|l| l.kind == "trust" && l.warned));
    let initech = map.nodes.iter().find(|n| n.label == "initech").unwrap();
    assert_eq!(initech.level, Level::Error);
    assert!(map.blocks.iter().any(|b| b.title == "not answering"));
}

/// Decision note 61: the name filter shows only what is under the prefix.
#[test]
fn the_prefix_filter_keeps_what_is_under_it() {
    let asked = [
        asked(
            "acme",
            view(
                "acme-p",
                "acme",
                "aaaa",
                &[],
                vec![
                    deployment("eu", &["orders."]),
                    deployment("hr", &["people.hired"]),
                ],
            ),
        ),
        asked(
            "globex",
            view(
                "globex-p",
                "globex",
                "bbbb",
                &[],
                vec![deployment("lab", &["people.hired"])],
            ),
        ),
    ];
    let map = map(&asked, "orders.", (now(), Duration::from_mins(2)));
    let deployments: Vec<&str> = map
        .nodes
        .iter()
        .filter(|n| n.kind == "deployment")
        .map(|n| n.label.as_str())
        .collect();
    assert_eq!(deployments, ["eu"]);
    let blocks: Vec<&str> = map.blocks.iter().map(|b| b.title.as_str()).collect();
    assert_eq!(blocks, ["acme"], "globex has nothing under the prefix");
    let names: Vec<&str> = map.names.iter().map(|n| n.name.as_str()).collect();
    assert_eq!(names, ["orders.", "orders.paid"]);
}

/// The point a path `M sx sy Q qx qy ex ey` ends at, and its control point.
fn ends(path: &str) -> ((i64, i64), (i64, i64), (i64, i64)) {
    let numbers: Vec<i64> = path
        .split(|c: char| !(c.is_ascii_digit() || c == '-'))
        .filter(|n| !n.is_empty())
        .map(|n| n.parse().unwrap())
        .collect();
    (
        (numbers[0], numbers[1]),
        (numbers[2], numbers[3]),
        (numbers[4], numbers[5]),
    )
}

/// agy's review of M5.4g: the two directions between a pair of postmen are drawn apart, each
/// ending outside the box it points at (its arrowhead seen), the warned one on top.
#[test]
fn trust_both_ways_is_two_lines_apart_ending_outside_the_boxes() {
    let asked = [
        asked(
            "acme",
            view("acme-p", "acme", "aaaa", &[("globex", "zzzz")], vec![]),
        ),
        asked(
            "globex",
            view("globex-p", "globex", "bbbb", &[("acme", "aaaa")], vec![]),
        ),
    ];
    let map = map(&asked, "", (now(), Duration::from_mins(2)));
    let trust: Vec<&Line> = map.lines.iter().filter(|l| l.kind == "trust").collect();
    assert_eq!(trust.len(), 2);
    let (a, b) = (ends(&trust[0].path), ends(&trust[1].path));
    assert_ne!(a.1, b.1, "the two directions bow apart");
    for (line, (_, _, end)) in trust.iter().zip([a, b]) {
        let pointed = map
            .nodes
            .iter()
            .find(|n| {
                n.kind == "postman"
                    && line
                        .title
                        .contains(&format!("trusts {}", n.sub.split(' ').next().unwrap()))
            })
            .unwrap();
        let inside = |(x, y): (i64, i64)| {
            x > i64::from(pointed.x)
                && x < i64::from(pointed.x + pointed.width)
                && y > i64::from(pointed.y)
                && y < i64::from(pointed.y + pointed.height)
        };
        assert!(!inside(end), "{} ends inside {}", line.path, pointed.label);
    }
    // acme trusts globex by a key not its own: that line is warned, drawn last.
    assert!(trust[1].warned && !trust[0].warned);
}

/// Grok's and agy's reviews of M5.4g: under a filter, the warnings and names are those of what
/// is drawn: a hidden deployment's failure and a hidden postman's counts left out, a prefix
/// listener covering the filter kept, the prefix taken by whole segments.
#[test]
fn the_filter_keeps_warnings_and_names_to_what_is_drawn() {
    let mut hr = deployment("hr", &["people.hired"]);
    hr.down = Some("its outbox can't be fetched".to_owned());
    let mut acme = view(
        "acme-p",
        "acme",
        "aaaa",
        &[],
        vec![
            deployment("eu", &["orders."]),
            hr,
            deployment("odd", &["ordersome"]),
        ],
    );
    acme.counts[0].from_deployment = Some("eu".to_owned());
    let mut globex = view(
        "globex-p",
        "globex",
        "bbbb",
        &[],
        vec![deployment("lab", &["people.hired"])],
    );
    globex.counts[0].from_deployment = None;
    globex.counts[0].taken = 0;
    globex.counts[0].delivered = 100;
    let asked = [asked("acme", acme), asked("globex", globex)];
    let map = map(&asked, "orders.paid", (now(), Duration::from_mins(2)));
    let deployments: Vec<&str> = map
        .nodes
        .iter()
        .filter(|n| n.kind == "deployment")
        .map(|n| n.label.as_str())
        .collect();
    assert_eq!(deployments, ["eu"], "`ordersome` isn't under `orders.paid`");
    assert_eq!(map.warnings, [], "hr's failure is hidden with it");
    let names: Vec<(&str, u64, u64)> = map
        .names
        .iter()
        .map(|n| (n.name.as_str(), n.taken, n.delivered))
        .collect();
    assert_eq!(
        names,
        [("orders.", 0, 0), ("orders.paid", 3, 0)],
        "globex's 100 hidden"
    );
    let unfiltered = super::map(&asked, "orders", (now(), Duration::from_mins(2)));
    let shown: Vec<&str> = unfiltered
        .nodes
        .iter()
        .filter(|n| n.kind == "deployment")
        .map(|n| n.label.as_str())
        .collect();
    assert_eq!(
        shown,
        ["eu"],
        "`orders` covers `orders.` by segment, not `ordersome`"
    );
}

/// agy's and Grok's reviews of M5.4g: a box takes its colour from its own warnings (unverified
/// traffic marks a postman), and a view whose round is old is an error.
#[test]
fn a_postmans_own_warnings_colour_it_and_an_old_view_is_an_error() {
    let mut acme = view("acme-p", "acme", "aaaa", &[], vec![deployment("eu", &[])]);
    acme.unverified = vec![schedr_api::messages::UnverifiedCount {
        bus: "main".to_owned(),
        why: "unsigned".to_owned(),
        count: 2,
    }];
    let mut globex = view("globex-p", "globex", "bbbb", &[], vec![]);
    globex.at = Some(now() - jiff::SignedDuration::from_mins(5));
    let map = map(
        &[asked("acme", acme), asked("globex", globex)],
        "",
        (now(), Duration::from_mins(2)),
    );
    let level = |label: &str| map.nodes.iter().find(|n| n.label == label).unwrap().level;
    assert_eq!(level("acme-p"), Level::Warning);
    assert_eq!(level("globex-p"), Level::Error);
    assert!(
        map.warnings
            .iter()
            .any(|w| w.error && w.message.contains("from 300 s ago")),
        "{:?}",
        map.warnings
    );
    let panel = map
        .panels
        .iter()
        .find(|p| p.title.starts_with("Postman globex-p"))
        .unwrap();
    assert!(
        panel
            .facts
            .iter()
            .any(|(t, v)| t == "Its round" && v == "300 s ago")
    );
}

/// agy's second review of M5.4g: trust lines running across, between blocks of different
/// widths, still end outside the boxes they point at.
#[test]
fn trust_across_blocks_ends_outside_every_box() {
    let asked = [
        asked(
            "acme-1",
            view("acme-1", "acme", "aaaa", &[("globex", "bbbb")], vec![]),
        ),
        asked(
            "globex-1",
            view("globex-1", "globex", "bbbb", &[("acme", "aaaa")], vec![]),
        ),
        asked(
            "globex-2",
            view("globex-2", "globex", "bbbb", &[("acme", "aaaa")], vec![]),
        ),
    ];
    let map = map(&asked, "", (now(), Duration::from_mins(2)));
    let trust: Vec<&Line> = map.lines.iter().filter(|l| l.kind == "trust").collect();
    assert_eq!(trust.len(), 4);
    for line in trust {
        let (_, _, end) = ends(&line.path);
        for node in map.nodes.iter().filter(|n| n.kind == "postman") {
            let inside = end.0 > i64::from(node.x)
                && end.0 < i64::from(node.x + node.width)
                && end.1 > i64::from(node.y)
                && end.1 < i64::from(node.y + node.height);
            assert!(!inside, "{} ends inside {}", line.path, node.label);
        }
    }
}

/// agy's second review of M5.4g: a postman whose clock is ahead of the UI's isn't taken for
/// one whose rounds stopped.
#[test]
fn a_view_from_a_clock_ahead_is_not_stale() {
    let mut acme = view("acme-p", "acme", "aaaa", &[], vec![]);
    acme.at = Some(now() + jiff::SignedDuration::from_mins(5));
    let map = map(&[asked("acme", acme)], "", (now(), Duration::from_mins(2)));
    assert_eq!(map.warnings, []);
}

/// Codex's review of M5.4g: under a filter, a drawn postman's and deployment's panels list
/// only the names under it, as the names table does.
#[test]
fn panels_under_a_filter_list_only_its_names() {
    let mut acme = view(
        "acme-p",
        "acme",
        "aaaa",
        &[],
        vec![deployment("eu", &["orders.paid", "people.hired"])],
    );
    acme.counts.push(schedr_api::messages::MessageCount {
        name: "people.hired".to_owned(),
        from_deployment: Some("eu".to_owned()),
        federation: None,
        sender: None,
        taken: 99,
        delivered: 0,
    });
    let map = map(
        &[asked("acme", acme)],
        "orders",
        (now(), Duration::from_mins(2)),
    );
    let leaked: Vec<&(String, String)> = map
        .panels
        .iter()
        .flat_map(|p| &p.facts)
        .filter(|(term, value)| term.contains("people.") || value.contains("people."))
        .collect();
    assert_eq!(leaked, Vec::<&(String, String)>::new());
    assert!(
        map.panels
            .iter()
            .any(|p| p.facts.iter().any(|(t, _)| t == "Listens to orders.paid"))
    );
}
