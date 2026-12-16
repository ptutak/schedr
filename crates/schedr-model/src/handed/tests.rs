use pretty_assertions::assert_eq;

use super::{Handed, HandedKind, ParcelIdentity};
use crate::{EventId, RunId};

#[test]
fn what_a_wait_was_handed_reads_back_as_it_was_stored() {
    let parcel = ParcelIdentity {
        federation: "acme-eu".to_owned(),
        sender: "prod-eu".to_owned(),
        id: "p-1".to_owned(),
    };
    for (handed, kind, item, shown) in [
        (Handed::Run(RunId::new("r1")), "run", "r1", "run r1"),
        (Handed::Event(EventId::new("e1")), "event", "e1", "event e1"),
        (
            Handed::Parcel(parcel),
            "parcel",
            "acme-eu/prod-eu/p-1",
            "Parcel acme-eu/prod-eu/p-1",
        ),
    ] {
        assert_eq!((handed.kind().as_str(), &*handed.item()), (kind, item));
        assert_eq!(handed.to_string(), shown);
        assert_eq!(Handed::stored(kind, item), Ok(handed));
    }
}

#[test]
fn one_id_is_another_item_as_a_run_and_as_an_event() {
    let (run, event) = (
        Handed::Run(RunId::new("x")),
        Handed::Event(EventId::new("x")),
    );
    assert_ne!(run, event);
    assert_eq!(
        (run.kind(), event.kind()),
        (HandedKind::Run, HandedKind::Event)
    );
}

#[test]
fn an_unknown_kind_or_half_a_parcel_is_refused() {
    let kind = Handed::stored("thing", "x").unwrap_err();
    assert!(kind.contains("`thing`"), "{kind}");
    let parcel = Handed::stored("parcel", "acme-eu/p-1").unwrap_err();
    assert!(parcel.contains("`acme-eu/p-1`"), "{parcel}");
}
