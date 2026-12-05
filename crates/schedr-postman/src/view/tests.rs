use std::time::Duration;

use pretty_assertions::assert_eq;
use schedr_api::messages::{MessageCount, PostmanReport, UnverifiedCount};
use schedr_api::views::PostmanReportView;

use super::*;

fn ts(text: &str) -> jiff::Timestamp {
    text.parse().unwrap()
}

fn who() -> Who {
    Who {
        id: "p1".to_owned(),
        federation: "acme".to_owned(),
        version: "1.4.0".to_owned(),
        copy: "c1".to_owned(),
    }
}

fn counted(taken: u64, delivered: u64) -> PostmanReport {
    PostmanReport {
        counts: vec![MessageCount {
            name: "paid".to_owned(),
            from_deployment: Some("eu".to_owned()),
            federation: None,
            sender: None,
            taken,
            delivered,
        }],
        unverified: vec![UnverifiedCount {
            bus: "main".to_owned(),
            why: "unsigned".to_owned(),
            count: 1,
        }],
        ..PostmanReport::default()
    }
}

fn kept(postman: &str, copy: &str, at: &str, report: PostmanReport) -> PostmanReportView {
    PostmanReportView {
        postman: postman.to_owned(),
        copy: copy.to_owned(),
        received_at: ts(at),
        federation: Some("acme".to_owned()),
        version: "1.4.0".to_owned(),
        report,
    }
}

/// Decision note 97: the counts summed over this copy's own and its siblings' fresh reports,
/// another postman's and a gone copy's left out; this copy's kept report never counted, its
/// own counts are fresher (agy's second review of M5.4g).
#[test]
fn a_view_sums_its_copies_fresh_reports() {
    let now = ts("2026-12-05T12:00:00Z");
    let reports = [
        kept("p1", "c1", "2026-12-05T11:59:50Z", counted(2, 0)),
        kept("p1", "c2", "2026-12-05T11:59:40Z", counted(3, 0)),
        kept("p1", "gone", "2026-12-05T11:50:00Z", counted(100, 0)),
        kept("p2", "x", "2026-12-05T11:59:50Z", counted(100, 0)),
    ];
    let rounded = ts("2026-12-05T11:59:58Z");
    let snapshot = Snapshot {
        at: Some(rounded),
        own: Some(counted(4, 0)),
        ..Snapshot::default()
    };
    let view = view(
        &who(),
        &snapshot,
        Some(&reports),
        (now, Duration::from_mins(2)),
    );
    assert_eq!(view.counted, "copies");
    assert_eq!(view.counts.len(), 1);
    assert_eq!(view.counts[0].taken, 7, "its own 4 and c2's 3");
    assert_eq!(view.unverified[0].count, 2);
    let copies: Vec<&str> = view.copies.iter().map(|c| c.copy.as_str()).collect();
    assert_eq!(copies, ["c1", "c2"]);
    assert_eq!(view.at, Some(rounded), "its round's time, not the answer's");
    assert_eq!(view.id, "p1");
}

/// Decision note 97: no deployment gave the reports back: this copy's own counts, said so.
#[test]
fn without_the_reports_a_view_says_its_counts_are_its_own() {
    let snapshot = Snapshot {
        own: Some(counted(7, 1)),
        ..Snapshot::default()
    };
    let view = view(
        &who(),
        &snapshot,
        None,
        (ts("2026-12-05T12:00:00Z"), Duration::from_mins(2)),
    );
    assert_eq!(view.counted, "own");
    assert_eq!((view.counts[0].taken, view.counts[0].delivered), (7, 1));
    assert_eq!(view.copies, []);
}

/// agy's reviews of M5.4g: reports not holding this copy's (a deployment restarted empty) are
/// no copies' counts: its own, said so, never zero; reports holding it, however old, are
/// current, and its counts are its own even when its kept report aged out before a sibling's.
#[test]
fn reports_not_holding_this_copys_give_its_own_counts() {
    let snapshot = Snapshot {
        own: Some(counted(7, 1)),
        ..Snapshot::default()
    };
    let now = ts("2026-12-05T12:00:00Z");
    let others = [kept("p1", "c2", "2026-12-05T11:59:50Z", counted(100, 0))];
    for reports in [&[][..], &others[..]] {
        let view = view(
            &who(),
            &snapshot,
            Some(reports),
            (now, Duration::from_mins(2)),
        );
        assert_eq!(view.counted, "own");
        assert_eq!(view.counts[0].taken, 7);
    }
    // Read long ago (the reader stuck): its own report there aged out, so no copies' counts
    // (Codex's review of M5.4g).
    let aged = [
        kept("p1", "c1", "2026-12-05T11:57:00Z", counted(100, 0)),
        kept("p1", "c2", "2026-12-05T11:59:50Z", counted(3, 0)),
    ];
    let old = view(
        &who(),
        &snapshot,
        Some(&aged),
        (now, Duration::from_mins(2)),
    );
    assert_eq!((old.counted.as_str(), old.counts[0].taken), ("own", 7));
    // Current: its own counts its freshest, never its kept report's.
    let current = [
        kept("p1", "c1", "2026-12-05T11:59:30Z", counted(100, 0)),
        kept("p1", "c2", "2026-12-05T11:59:50Z", counted(3, 0)),
    ];
    let view = view(
        &who(),
        &snapshot,
        Some(&current),
        (now, Duration::from_mins(2)),
    );
    assert_eq!(view.counted, "copies");
    assert_eq!(view.counts[0].taken, 10, "its own 7 and c2's 3");
}

/// agy's review of M5.4g: a deployment's reports are taken only when they hold this copy's
/// own, fresh: one just added, restarted empty or lagging is passed over.
#[test]
fn reports_are_current_only_holding_this_copys_fresh_one() {
    let now = ts("2026-12-05T12:00:00Z");
    let at = (now, Duration::from_mins(2));
    let mine = kept("p1", "c1", "2026-12-05T11:59:50Z", counted(1, 0));
    let sibling = kept("p1", "c2", "2026-12-05T11:59:50Z", counted(1, 0));
    let old = kept("p1", "c1", "2026-12-05T11:50:00Z", counted(1, 0));
    let other = kept("p2", "c1", "2026-12-05T11:59:50Z", counted(1, 0));
    assert!(holds(&[sibling.clone(), mine], &who(), at));
    assert!(!holds(&[], &who(), at));
    assert!(
        !holds(&[sibling, old], &who(), at),
        "only a sibling's fresh"
    );
    assert!(!holds(&[other], &who(), at), "another postman's");
}
