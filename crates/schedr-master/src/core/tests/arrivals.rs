//! Tests of what a worker's streams brought and a registration's place in it.

use pretty_assertions::assert_eq;
use schedr_model::{AttemptId, WorkerId};

use super::*;

/// Decision 525: within an incarnation a higher number replaces, an equal or lower one is refused,
/// live or not; another incarnation is judged as before.
#[tokio::test]
async fn a_connections_number_decides_who_registers() {
    let mut core = core().await;
    let numbered = |incarnation: &str, connection| pb::Register {
        connection,
        ..register("w1", incarnation, vec![])
    };
    core.register(&numbered("i1", 5), ts(NOW)).await.unwrap();
    // Live: a higher one replaces it; an equal or lower one is refused.
    for refused in [5, 4, 0] {
        let error = core
            .register(&numbered("i1", refused), ts(NOW))
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("no newer than"),
            "{refused}: {error}"
        );
    }
    assert!(core.replaces(&numbered("i1", 6)));
    core.register(&numbered("i1", 6), ts(NOW)).await.unwrap();
    // Not live: still refused below what was registered.
    core.disconnected(&WorkerId::new("w1"), later(1))
        .await
        .unwrap();
    assert!(core.register(&numbered("i1", 6), later(2)).await.is_err());
    // A new incarnation counts from 1, refused only while the old one's stream lives.
    core.register(&numbered("i2", 1), later(3)).await.unwrap();
    assert!(!core.replaces(&numbered("i3", 9)));
    // A restarted master learns the number from the first it sees.
    let mut restarted = MasterCore::new(core.db.clone(), Settings::default());
    restarted.restore(later(4)).await.unwrap();
    restarted
        .register(&numbered("i2", 2), later(5))
        .await
        .unwrap();
    assert!(
        restarted
            .register(&numbered("i2", 2), later(6))
            .await
            .is_err()
    );
}

#[test]
fn arrivals_keep_the_latest_per_worker_until_forgotten() {
    let arrivals = Arrivals::default();
    let at = |s: &str| -> Timestamp { s.parse().unwrap() };
    assert_eq!(arrivals.last(&WorkerId::new("w1")), None);
    arrivals.arrived(&WorkerId::new("w1"), at("2026-10-23T08:00:10Z"));
    // A message read later can't carry an earlier time back.
    arrivals.arrived(&WorkerId::new("w1"), at("2026-10-23T08:00:05Z"));
    arrivals
        .clone()
        .arrived(&WorkerId::new("w2"), at("2026-10-23T08:00:20Z"));
    assert_eq!(
        arrivals.last(&WorkerId::new("w1")),
        Some(at("2026-10-23T08:00:10Z"))
    );
    assert_eq!(
        arrivals.last(&WorkerId::new("w2")),
        Some(at("2026-10-23T08:00:20Z"))
    );
    arrivals.forget(&WorkerId::new("w1"));
    assert_eq!(arrivals.last(&WorkerId::new("w1")), None);
    assert_eq!(
        arrivals.last(&WorkerId::new("w2")),
        Some(at("2026-10-23T08:00:20Z"))
    );
}

#[test]
fn arrivals_hold_an_arrived_start_until_it_is_handled() {
    let arrivals = Arrivals::default();
    assert!(!arrivals.start_waiting(&hold("a1")));
    arrivals
        .clone()
        .start_arrived(&WorkerId::new("w1"), &hold("a1"));
    assert!(arrivals.start_waiting(&hold("a1")));
    assert!(!arrivals.start_waiting(&hold("a2")));
    arrivals.start_handled(&WorkerId::new("w1"), &hold("a1"));
    assert!(!arrivals.start_waiting(&hold("a1")));
    // A worker forgotten (lost, gone) takes its waiting starts with it.
    arrivals.start_arrived(&WorkerId::new("w1"), &hold("a3"));
    arrivals.start_arrived(&WorkerId::new("w2"), &hold("a4"));
    arrivals.forget(&WorkerId::new("w1"));
    assert!(!arrivals.start_waiting(&hold("a3")));
    assert!(arrivals.start_waiting(&hold("a4")));
    // Handled twice (a `Started`, then its `Finished`): nothing left, nothing wrong.
    arrivals.start_handled(&WorkerId::new("w1"), &hold("a1"));
    assert!(!arrivals.start_waiting(&hold("a1")));
    // Another worker's message stands for nothing of w1's, and clears nothing of it (decision
    // 520, agy's review of M5.2i14).
    arrivals.start_arrived(&WorkerId::new("w1"), &hold("a5"));
    arrivals.start_arrived(&WorkerId::new("w2"), &hold("a5"));
    arrivals.start_handled(&WorkerId::new("w2"), &hold("a5"));
    assert!(
        arrivals.start_waiting(&hold("a5")),
        "w2's handling cleared w1's start"
    );
    arrivals.forget_starts(&WorkerId::new("w2"));
    assert!(arrivals.start_waiting(&hold("a5")));
}

/// Agy's review of M5.3g: a first registration failing half-way kept its number, and a worker
/// sending none (0, older than 2.3) was refused as stale on its retry.
#[tokio::test]
async fn a_registration_that_failed_half_way_keeps_no_number() {
    let mut core = core().await;
    let db = core.db.clone();
    let schedr_db::Pool::Sqlite(pool) = db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::query(
        "CREATE TRIGGER refuse_workers BEFORE INSERT ON workers \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .execute(pool)
    .await
    .unwrap();
    let old = pb::Register {
        connection: 0,
        ..register("w1", "i1", vec![])
    };
    assert!(core.register(&old, ts(NOW)).await.is_err());
    sqlx::query("DROP TRIGGER refuse_workers")
        .execute(pool)
        .await
        .unwrap();
    core.register(&old, later(1))
        .await
        .expect("its retry is no older than nothing registered");
}

/// Agy's third review of M5.3g: an older stream's answer erased the newer stream's assignment of
/// the same attempt (a moved cleanup's), so its never starting went unseen.
#[test]
fn an_older_streams_answer_leaves_the_newer_streams_assignment() {
    let arrivals = Arrivals::default();
    let older = arrivals.new_stream(&WorkerId::new("w1"));
    let newer = arrivals.registered(&WorkerId::new("w1"));
    arrivals.assigned(&WorkerId::new("w1"), newer, &hold("a1"), 5);
    arrivals.answered_on(&WorkerId::new("w1"), older, &hold("a1"));
    arrivals.read(&WorkerId::new("w1"), newer, 5);
    assert!(
        arrivals.never_started(&WorkerId::new("w1"), &hold("a1")),
        "the newer stream's assignment kept"
    );
    // Its own stream's answer still counts.
    arrivals.answered_on(&WorkerId::new("w1"), newer, &hold("a1"));
    assert!(!arrivals.never_started(&WorkerId::new("w1"), &hold("a1")));
}

/// M5.3i: a new incarnation failing half-way, after it replaced the old one in the core, is
/// undone with no number of its own: its retry, with the same number, is accepted.
#[tokio::test]
async fn a_new_incarnation_failing_half_way_keeps_no_number_and_its_retry_is_accepted() {
    let mut core = with_dag_of(&dag_file()).await;
    core.disconnected(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
    refuse_roots(&core).await;
    let newer = pb::Register {
        connection: 1,
        roots: vec![root("h9")],
        ..register("w1", "i2", vec![])
    };
    assert!(core.register(&newer, later(1)).await.is_err());
    assert!(!core.is_live(&WorkerId::new("w1")));
    assert!(!core.dispatcher().worker("w1").unwrap().connected);
    assert!(
        core.sessions().current(&WorkerId::new("w1")).is_none(),
        "no session"
    );
    assert!(
        core.check(&newer).is_ok(),
        "its retry isn't refused as no newer"
    );
}

/// M5.3i: the same incarnation failing half-way gets its number back: an older `Register` of it
/// still refused, its own retry not.
#[tokio::test]
async fn the_same_incarnation_failing_half_way_gets_its_number_back() {
    let mut core = with_dag_of(&dag_file()).await;
    let first = pb::Register {
        connection: 5,
        ..register("w1", "i1", vec![])
    };
    core.register(&first, later(1)).await.unwrap();
    core.disconnected(&WorkerId::new("w1"), later(2))
        .await
        .unwrap();
    refuse_roots(&core).await;
    let next = pb::Register {
        connection: 6,
        roots: vec![root("h9")],
        ..register("w1", "i1", vec![])
    };
    assert!(core.register(&next, later(3)).await.is_err());
    assert!(!core.is_live(&WorkerId::new("w1")));
    let older = pb::Register {
        connection: 4,
        ..register("w1", "i1", vec![])
    };
    assert!(core.check(&older).is_err(), "an older one still refused");
    assert!(core.check(&next).is_ok(), "its own retry isn't refused");
}

/// agy's review of M5.3i: a new incarnation failing half-way, after it took the worker's
/// connection in the core, must leave the old incarnation's number: an older, held `Register`
/// of the old incarnation stays refused (rule C: an undone registration leaves the connection as
/// it was).
#[tokio::test]
async fn a_new_incarnation_failing_half_way_leaves_the_old_ones_number() {
    let mut core = with_dag_of(&dag_file()).await;
    let first = pb::Register {
        connection: 5,
        ..register("w1", "i1", vec![])
    };
    core.register(&first, later(1)).await.unwrap();
    core.disconnected(&WorkerId::new("w1"), later(2))
        .await
        .unwrap();
    refuse_roots(&core).await;
    let newer = pb::Register {
        connection: 1,
        roots: vec![root("h9")],
        ..register("w1", "i2", vec![])
    };
    assert!(core.register(&newer, later(3)).await.is_err());
    let held = pb::Register {
        connection: 3,
        ..register("w1", "i1", vec![])
    };
    assert!(
        core.check(&held).is_err(),
        "the old incarnation's held one still refused"
    );
    assert!(
        core.check(&newer).is_ok(),
        "the new one's retry isn't refused"
    );
}

/// agy's sixth review of B304: a commit cut off is read back about the hold it was for.
#[tokio::test]
async fn a_cut_off_commit_is_read_back_about_its_hold() {
    let (core, attempt_id) = Box::pin(moved_to_w2_and_refused()).await;
    let waiting = core
        .db
        .attempt(&AttemptId::new(&attempt_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (waiting.cleanup_holder, waiting.worker_id.as_str()),
        (1, "")
    );
    let hold = |n| schedr_model::hold::HoldId::new(&attempt_id, n);
    // w2's refusal of hold 1 landed: the cleanup waits, no longer w2's.
    assert!(super::refusal_landed(&WorkerId::new("w2"), &hold(1))(Some(
        &waiting
    )));
    assert!(
        super::refusal_landed(&WorkerId::new("w2"), &hold(1))(None),
        "an assignment undone"
    );
    let mut given = waiting.clone();
    given.worker_id = WorkerId::new("w2".to_owned());
    assert!(
        !super::refusal_landed(&WorkerId::new("w2"), &hold(1))(Some(&given)),
        "still w2's: not landed"
    );
    // A start of hold 1: landed only once it no longer waits to be started.
    let mut started = given.clone();
    started.moving = true;
    assert!(
        !super::start_landed(&hold(1))(Some(&started)),
        "still waiting to start"
    );
    started.moving = false;
    assert!(super::start_landed(&hold(1))(Some(&started)));
    // An earlier hold's message stored nothing: nothing to wait for.
    assert!(super::start_landed(&hold(0))(Some(&given)));
    assert!(super::refusal_landed(&WorkerId::new("w1"), &hold(0))(Some(
        &given
    )));
}
