//! Tests of trigger placement and release.

use pretty_assertions::assert_eq;
use schedr_model::{DagId, WorkerId};

use super::*;

/// agy's reviews of M5.3j, the user's A: the workers that refused a DAG's trigger are tried last
/// when it is placed again, a preference forgotten with the worker and with its incarnation
/// (placing it: the core's tests).
#[tokio::test]
async fn a_triggers_refusers_are_tried_last_and_forgotten_once_it_goes_elsewhere() {
    let (mut dispatcher, _db, _) = with_run(extension_dag()).await;
    dispatcher.trigger_not_placed(&DagId::new("sync").unwrap(), &WorkerId::new("w1"));
    dispatcher.trigger_not_placed(&DagId::new("other").unwrap(), &WorkerId::new("w1"));
    assert_eq!(
        dispatcher
            .trigger_refusals
            .get(&DagId::new("sync").unwrap()),
        Some(&BTreeSet::from([WorkerId::new("w1")]))
    );
    // Gone with the same incarnation: kept; with another: forgotten.
    dispatcher
        .register(&WorkerId::new("w1"), "i1", &[], 2, later(1))
        .await
        .unwrap();
    assert!(
        dispatcher
            .trigger_refusals
            .contains_key(&DagId::new("sync").unwrap())
    );
    dispatcher
        .register(&WorkerId::new("w1"), "i9", &[], 2, later(2))
        .await
        .unwrap();
    assert!(
        dispatcher.trigger_refusals.is_empty(),
        "a new incarnation's are its own"
    );
    dispatcher.trigger_not_placed(&DagId::new("sync").unwrap(), &WorkerId::new("w1"));
    dispatcher.forget_refusals_of(&WorkerId::new("w1"));
    assert!(
        dispatcher.trigger_refusals.is_empty(),
        "gone with the worker"
    );
}
