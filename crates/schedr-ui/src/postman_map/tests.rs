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
    // Trusting each other both ways: one row, one outline around both (decision note 98).
    let label = map.nodes.iter().find(|n| n.kind == "bus").unwrap();
    let bus_y = label.y + label.height / 2;
    assert!(
        map.blocks.iter().all(|b| b.y + b.height < bus_y),
        "both above the bus line"
    );
    assert_eq!(map.outlines.len(), 1);
    let outline = &map.outlines[0];
    assert_eq!(outline.title, "trust both ways: acme, globex");
    for block in &map.blocks {
        assert!(
            outline.x < block.x
                && block.x + block.width < outline.x + outline.width
                && outline.y < block.y
                && block.y + block.height < outline.y + outline.height,
            "{block:?} inside {outline:?}"
        );
    }
    let postmen: Vec<&str> = map
        .nodes
        .iter()
        .filter(|n| n.kind == "postman")
        .map(|n| n.label.as_str())
        .collect();
    assert_eq!(postmen, ["acme-1", "acme-2", "globex-p"]);
    let buses = map.lines.iter().filter(|l| l.kind == "bus").count();
    assert_eq!(buses, 3, "a wire from each postman to the bus");
    assert!(
        map.lines.iter().all(|l| l.kind != "trust"),
        "no trust lines"
    );
    let acme = map
        .panels
        .iter()
        .find(|p| p.title == "Postman acme-1 · acme")
        .unwrap();
    assert!(
        acme.facts
            .iter()
            .any(|(term, value)| term == "Trusted by" && value == "globex"),
        "{:?}",
        acme.facts
    );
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
    // No trust lines: a trust warning points at the trusting postman (decision note 98).
    let acme = map.nodes.iter().find(|n| n.label == "acme-p").unwrap();
    assert_eq!(acme.level, Level::Error);
    assert!(
        map.warnings
            .iter()
            .filter(|w| w.message.contains("trusts"))
            .all(|w| w.anchor == acme.anchor && w.line.is_empty())
    );
    assert!(map.outlines.is_empty(), "no trust both ways");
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

#[test]
fn each_bus_is_a_line_across_the_map_with_its_postmens_wires() {
    // Decision note 98: a bus a thick horizontal line across the map, labelled at its left, a
    // wire from each postman on it straight to the line; two buses two lines.
    let mut on_both = view("acme-p", "acme", "aaaa", &[], vec![deployment("eu", &[])]);
    on_both.buses.push(BusReport {
        name: "backup".to_owned(),
        kind: "rabbitmq".to_owned(),
        brokers: vec!["amqp://rabbit:5672".to_owned()],
        prefix: "schedr-".to_owned(),
    });
    let asked = [
        asked("acme", on_both),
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
    ];
    let map = map(&asked, "", (now(), Duration::from_mins(2)));
    let lines: Vec<&Line> = map.lines.iter().filter(|l| l.kind == "busline").collect();
    assert_eq!(lines.len(), 2, "one line a bus");
    for line in &lines {
        assert!(
            line.path.ends_with(&format!(" H{}", map.width - GAP)),
            "across the map: {}",
            line.path
        );
    }
    let labels: Vec<&Node> = map.nodes.iter().filter(|n| n.kind == "bus").collect();
    assert_eq!(labels.len(), 2);
    assert!(labels.iter().all(|l| l.x == GAP), "labelled at the left");
    let acme = map.nodes.iter().find(|n| n.label == "acme-p").unwrap();
    let wires: Vec<&Line> = map
        .lines
        .iter()
        .filter(|l| l.kind == "bus" && l.id.contains("acme"))
        .collect();
    assert_eq!(wires.len(), 2, "acme's postman on both buses");
    assert_ne!(wires[0].path, wires[1].path, "its wires side by side");
    for wire in &wires {
        assert!(wire.path.contains(" V"), "straight: {}", wire.path);
        let x: u32 = wire.path[1..].split(' ').next().unwrap().parse().unwrap();
        assert!(x > acme.x && x < acme.x + acme.width, "from its box");
    }
    // No trust either way: no outline, each federation alone.
    assert_eq!(map.outlines, []);
}

#[test]
fn a_trust_group_sits_together_in_one_outline_and_one_way_trust_stays_out() {
    // Decision note 98: acme and globex trust each other, globex and initech too: one group of
    // three, side by side in one row and one outline; umbrella trusts acme, unreturned: alone.
    let asked = [
        asked(
            "acme",
            view(
                "acme-p",
                "acme",
                "aaaa",
                &[("globex", "bbbb")],
                vec![deployment("a", &[])],
            ),
        ),
        asked(
            "globex",
            view(
                "globex-p",
                "globex",
                "bbbb",
                &[("acme", "aaaa"), ("initech", "cccc")],
                vec![deployment("g", &[])],
            ),
        ),
        asked(
            "initech",
            view(
                "initech-p",
                "initech",
                "cccc",
                &[("globex", "bbbb")],
                vec![deployment("i", &[])],
            ),
        ),
        asked(
            "umbrella",
            view(
                "umbrella-p",
                "umbrella",
                "dddd",
                &[("acme", "aaaa")],
                vec![deployment("u", &[])],
            ),
        ),
    ];
    let map = map(&asked, "", (now(), Duration::from_mins(2)));
    assert_eq!(map.outlines.len(), 1);
    assert_eq!(
        map.outlines[0].title,
        "trust both ways: acme, globex, initech"
    );
    let block = |name: &str| map.blocks.iter().find(|b| b.title == name).unwrap();
    let (a, g, i, u) = (
        block("acme"),
        block("globex"),
        block("initech"),
        block("umbrella"),
    );
    assert!(a.y == g.y && g.y == i.y, "one row");
    assert!(a.x < g.x && g.x < i.x, "side by side, in name order");
    let outline = &map.outlines[0];
    assert!(
        !(u.x >= outline.x
            && u.x + u.width <= outline.x + outline.width
            && u.y >= outline.y
            && u.y + u.height <= outline.y + outline.height),
        "umbrella outside"
    );
    assert!(
        map.warnings
            .iter()
            .any(|w| w.message.contains("`umbrella` trusts `acme`, but")),
        "one-way trust warned"
    );
}

#[test]
fn a_postman_on_many_buses_keeps_its_wires_on_its_box() {
    // Codex's review of decision note 98: wires 10 apart each spread past the box with many
    // buses, and with about 94 the arithmetic overflowed.
    let mut many = view("acme-p", "acme", "aaaa", &[], vec![deployment("eu", &[])]);
    many.buses = (0..100)
        .map(|n| BusReport {
            name: format!("bus-{n}"),
            kind: "kafka".to_owned(),
            brokers: vec![format!("k{n}:9092")],
            prefix: "schedr-".to_owned(),
        })
        .collect();
    let map = map(&[asked("acme", many)], "", (now(), Duration::from_mins(2)));
    let acme = map.nodes.iter().find(|n| n.label == "acme-p").unwrap();
    let wires: Vec<&Line> = map.lines.iter().filter(|l| l.kind == "bus").collect();
    assert_eq!(wires.len(), 100);
    for wire in wires {
        let x: u32 = wire.path[1..].split(' ').next().unwrap().parse().unwrap();
        assert!(
            x > acme.x && x < acme.x + acme.width,
            "{} off its box",
            wire.path
        );
    }
}

#[test]
fn one_brokers_buses_sit_in_its_band_each_line_its_prefix() {
    // Decision note 98 (the user): two postmen on one Kafka with different prefixes are on two
    // buses, gathered in one band named by the broker; another broker a band of its own.
    let on = |prefix: &str, kind: &str, broker: &str| BusReport {
        name: "main".to_owned(),
        kind: kind.to_owned(),
        brokers: vec![broker.to_owned()],
        prefix: prefix.to_owned(),
    };
    let mut acme = view("acme-p", "acme", "aaaa", &[], vec![deployment("a", &[])]);
    acme.buses = vec![on("acme-", "kafka", "k:9092")];
    let mut globex = view(
        "globex-p",
        "globex",
        "bbbb",
        &[],
        vec![deployment("g", &[])],
    );
    globex.buses = vec![
        on("globex-", "kafka", "k:9092"),
        on("schedr-", "rabbitmq", "r:5672"),
    ];
    let map = map(
        &[asked("acme", acme), asked("globex", globex)],
        "",
        (now(), Duration::from_mins(2)),
    );
    let bands: Vec<&str> = map.bands.iter().map(|b| b.title.as_str()).collect();
    assert_eq!(bands, ["kafka k:9092", "rabbitmq r:5672"]);
    let labels: Vec<(&str, u32)> = map
        .nodes
        .iter()
        .filter(|n| n.kind == "bus")
        .map(|n| (n.label.as_str(), n.y + n.height / 2))
        .collect();
    assert_eq!(
        labels.iter().map(|(l, _)| *l).collect::<Vec<_>>(),
        ["acme-", "globex-", "schedr-"],
        "each line its prefix, a broker's together"
    );
    let inside = |band: &Band, y: u32| band.y < y && y < band.y + band.height;
    assert!(inside(&map.bands[0], labels[0].1) && inside(&map.bands[0], labels[1].1));
    assert!(inside(&map.bands[1], labels[2].1) && !inside(&map.bands[0], labels[2].1));
    assert_eq!(map.lines.iter().filter(|l| l.kind == "busline").count(), 3);
}

#[test]
fn a_long_brokers_band_label_is_cut_and_fits_the_map() {
    // Codex's fourth round on decision note 98: three long bootstrap addresses ran past the map.
    let brokers: Vec<String> = (0..3)
        .map(|n| format!("kafka-{n}.kafka-headless.production.svc.cluster.local:9092"))
        .collect();
    let mut acme = view("acme-p", "acme", "aaaa", &[], vec![deployment("a", &[])]);
    acme.buses = vec![BusReport {
        name: "main".to_owned(),
        kind: "kafka".to_owned(),
        brokers: brokers.clone(),
        prefix: "schedr-".to_owned(),
    }];
    let map = map(&[asked("acme", acme)], "", (now(), Duration::from_mins(2)));
    let band = &map.bands[0];
    assert_eq!(band.title, format!("kafka {}", brokers.join(",")));
    assert_eq!(band.label.chars().count(), 60);
    assert!(band.label.ends_with('…'));
    assert!(band.width >= band_label_width(&band.label));
    assert!(
        band.x + band.width <= map.width,
        "{} past {}",
        band.x + band.width,
        map.width
    );
}
