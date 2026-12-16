use schedr_model::WorkerId;
use std::time::Duration;

use tokio::time::Instant;

use super::*;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn settings() -> SlowEqualsSettings {
    SlowEqualsSettings {
        factor: 3,
        floor: ms(1000),
        stale_after: Duration::from_secs(30),
    }
}

/// Every worker connected, on its session 1.
fn on_session_1(_: &WorkerId, session: u64) -> bool {
    session == 1
}

/// A worker with no free slot whose queue's head waited `age` ms.
fn busy(age: u64) -> Beat {
    Beat {
        session: 1,
        head_age: Some(ms(age)),
        free_slots: 0,
    }
}

/// A worker with a free slot, its queue empty.
fn idle() -> Beat {
    Beat {
        session: 1,
        head_age: Some(Duration::ZERO),
        free_slots: 1,
    }
}

/// A worker without a queue.
fn plain(free_slots: u32) -> Beat {
    Beat {
        session: 1,
        head_age: None,
        free_slots,
    }
}

#[test]
fn it_is_the_median_of_every_workers_head_age_times_the_factor() {
    let slow = SlowEquals::new(settings());
    let now = Instant::now();
    slow.heard(&WorkerId::new("free"), plain(1), now, on_session_1);
    slow.heard(&WorkerId::new("w1"), busy(400), now, on_session_1);
    slow.heard(&WorkerId::new("w2"), busy(600), now, on_session_1);
    // 400, 600, 2000: the median 600, times 3.
    assert_eq!(
        slow.heard(&WorkerId::new("w3"), busy(2000), now, on_session_1),
        ms(1800)
    );
    // Again from w1: still one age each.
    assert_eq!(
        slow.heard(&WorkerId::new("w1"), busy(800), now, on_session_1),
        ms(2400)
    );
}

#[test]
fn empty_queues_count_and_pull_it_to_the_floor() {
    // At a burst's end idle workers report 0: one queue still waiting is slower than that.
    let slow = SlowEquals::new(settings());
    let now = Instant::now();
    slow.heard(&WorkerId::new("idle-1"), idle(), now, on_session_1);
    slow.heard(&WorkerId::new("idle-2"), idle(), now, on_session_1);
    assert_eq!(
        slow.heard(&WorkerId::new("busy"), busy(5000), now, on_session_1),
        ms(1000)
    );
}

#[test]
fn an_even_count_takes_the_middle_two() {
    let slow = SlowEquals::new(settings());
    let now = Instant::now();
    slow.heard(&WorkerId::new("free"), plain(1), now, on_session_1);
    slow.heard(&WorkerId::new("w1"), busy(1000), now, on_session_1);
    assert_eq!(
        slow.heard(&WorkerId::new("w2"), busy(2000), now, on_session_1),
        ms(4500)
    );
}

/// Decision note 127 (the user's standalone gave a task back every few seconds): its own median
/// says nothing, and a task given back would wait at the master for its own worker's slot.
#[test]
fn one_worker_alone_gives_nothing_back() {
    let slow = SlowEquals::new(settings());
    let now = Instant::now();
    assert_eq!(
        slow.heard(&WorkerId::new("only"), busy(5000), now, on_session_1),
        Duration::ZERO
    );
    // Its own free slot is no other's.
    let freed = Beat {
        session: 1,
        head_age: Some(ms(5000)),
        free_slots: 1,
    };
    assert_eq!(
        slow.heard(&WorkerId::new("only"), freed, now, on_session_1),
        Duration::ZERO
    );
}

#[test]
fn with_every_other_worker_busy_nothing_goes_back_until_one_has_a_free_slot() {
    let slow = SlowEquals::new(settings());
    let now = Instant::now();
    slow.heard(&WorkerId::new("w1"), busy(0), now, on_session_1);
    slow.heard(&WorkerId::new("w2"), busy(0), now, on_session_1);
    assert_eq!(
        slow.heard(&WorkerId::new("w3"), busy(60_000), now, on_session_1),
        Duration::ZERO
    );
    slow.heard(&WorkerId::new("w1"), idle(), now, on_session_1);
    assert_eq!(
        slow.heard(&WorkerId::new("w3"), busy(60_000), now, on_session_1),
        ms(1000)
    );
    slow.heard(&WorkerId::new("w1"), busy(0), now, on_session_1);
    assert_eq!(
        slow.heard(&WorkerId::new("w3"), busy(60_000), now, on_session_1),
        Duration::ZERO
    );
}

#[test]
fn a_worker_not_heard_for_a_while_no_longer_counts() {
    let slow = SlowEquals::new(settings());
    let start = Instant::now();
    slow.heard(&WorkerId::new("gone"), busy(9000), start, on_session_1);
    slow.heard(&WorkerId::new("gone-free"), idle(), start, on_session_1);
    let later = start + Duration::from_secs(31);
    // Neither its age nor its free slot.
    assert_eq!(
        slow.heard(&WorkerId::new("w1"), busy(500), later, on_session_1),
        Duration::ZERO
    );
    slow.heard(&WorkerId::new("free"), plain(1), later, on_session_1);
    assert_eq!(
        slow.heard(&WorkerId::new("w1"), busy(500), later, on_session_1),
        ms(1500)
    );
}

#[test]
fn the_median_of_nothing_is_zero() {
    assert_eq!(median(&[]), Duration::ZERO);
    assert_eq!(median(&[ms(7)]), ms(7));
}

#[test]
fn a_worker_without_a_queue_counts_no_age_but_its_free_slot() {
    // Its 0 says nothing of how busy it is: counted, half the cluster without a queue would hold
    // the slow-equals at the floor (a side note on M5.2e).
    let slow = SlowEquals::new(settings());
    let now = Instant::now();
    slow.heard(&WorkerId::new("plain-1"), plain(0), now, on_session_1);
    slow.heard(&WorkerId::new("plain-2"), plain(2), now, on_session_1);
    slow.heard(&WorkerId::new("w1"), busy(2000), now, on_session_1);
    assert_eq!(
        slow.heard(&WorkerId::new("w2"), busy(2000), now, on_session_1),
        ms(6000)
    );
    assert_eq!(
        slow.heard(&WorkerId::new("plain-1"), plain(0), now, on_session_1),
        ms(6000)
    );
}

#[test]
fn a_worker_restarted_without_a_queue_forgets_its_age() {
    let slow = SlowEquals::new(settings());
    let now = Instant::now();
    slow.heard(&WorkerId::new("free"), plain(1), now, on_session_1);
    slow.heard(&WorkerId::new("w1"), busy(100_000), now, on_session_1);
    assert_eq!(
        slow.heard(&WorkerId::new("w1"), plain(0), now, on_session_1),
        ms(1000)
    );
}

/// Codex's review of DN127: what a worker said counts on its current session only.
#[test]
fn a_worker_disconnected_or_on_a_new_session_no_longer_counts() {
    let slow = SlowEquals::new(settings());
    let now = Instant::now();
    slow.heard(&WorkerId::new("w1"), idle(), now, on_session_1);
    assert_eq!(
        slow.heard(&WorkerId::new("w2"), busy(5000), now, on_session_1),
        ms(7500)
    );
    let w1_gone = |id: &WorkerId, _: u64| id == "w2";
    assert_eq!(
        slow.heard(&WorkerId::new("w2"), busy(5000), now, w1_gone),
        Duration::ZERO
    );
    slow.heard(&WorkerId::new("w1"), idle(), now, on_session_1);
    let w1_again = |id: &WorkerId, session: u64| session == if id == "w1" { 2 } else { 1 };
    assert_eq!(
        slow.heard(&WorkerId::new("w2"), busy(5000), now, w1_again),
        Duration::ZERO
    );
}
