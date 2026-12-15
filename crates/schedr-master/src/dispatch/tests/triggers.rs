//! Tests of trigger placement and release.

use pretty_assertions::assert_eq;

use super::*;

/// agy's reviews of M5.3j, the user's A: the workers that refused a DAG's trigger are tried last
/// when it is placed again, a preference forgotten with the worker and with its incarnation
/// (placing it: the core's tests).
#[tokio::test]
async fn a_triggers_refusers_are_tried_last_and_forgotten_once_it_goes_elsewhere() {
    let (mut dispatcher, _db, _) = with_run(extension_dag()).await;
    dispatcher.trigger_not_placed("sync", "w1");
    dispatcher.trigger_not_placed("other", "w1");
    assert_eq!(
        dispatcher.trigger_refusals.get("sync"),
        Some(&BTreeSet::from(["w1".to_owned()]))
    );
    // Gone with the same incarnation: kept; with another: forgotten.
    dispatcher
        .register("w1", "i1", &[], 2, later(1))
        .await
        .unwrap();
    assert!(dispatcher.trigger_refusals.contains_key("sync"));
    dispatcher
        .register("w1", "i9", &[], 2, later(2))
        .await
        .unwrap();
    assert!(
        dispatcher.trigger_refusals.is_empty(),
        "a new incarnation's are its own"
    );
    dispatcher.trigger_not_placed("sync", "w1");
    dispatcher.forget_refusals_of("w1");
    assert!(
        dispatcher.trigger_refusals.is_empty(),
        "gone with the worker"
    );
}
