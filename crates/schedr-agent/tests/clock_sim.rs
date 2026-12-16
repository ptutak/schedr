//! A deterministic simulator of master time (decisions 446 and 447): a worker's real
//! [`MasterTime`] against a master on a virtual clock, over random rate drift (within the
//! 0.1 % allowed), delays each way, answers lost, and stalls that even the boot clock doesn't
//! count (a frozen VM). It checks the rule a worker keeps on master time (an assignment has no
//! start deadline since B240: the master takes one back only once the worker's messages show
//! it never started it, which the master's side, `clock_sim/master.rs`, checks):
//!
//! 1. **No retry within a replaced incarnation's hold:** a worker cut off from the master stops
//!    by master time last stamp + lease; the master ends its attempts no earlier than a lease
//!    after it marks them, which is after its last stamp to that worker (decision 443). And it
//!    stops by a lease after the master last heard it (B233): a cut one way only, heartbeats
//!    lost on their way while the master's messages still arrive, stamped later each time, as
//!    the master counts the worker lost.
//! 2. **A moved cleanup never beside its old worker:** a cleanup moves only past that hold and
//!    the move wait, so rule 1 covers it.
//!
//! Times are in nanoseconds of a real, ideal clock; master time runs on it exactly (the
//! reference), the worker's boot clock at its drift and not at all through a stall.
//!
//! A known limit, kept: a stall the boot clock misses shows only once the wall clock has run
//! 1 s (plus 0.2 % of the time since the sample) ahead of it, so that a wall-clock step isn't
//! taken for one; a shorter stall goes unseen and leaves the worker that much late. With a
//! stall in a scenario the rules are checked with that allowance.

#![allow(clippy::unwrap_used)] // a test unwraps freely (clippy.toml allows it in unit tests)

use std::time::{Duration, SystemTime};

use proptest::prelude::*;
use proptest::strategy::ValueTree;
use schedr_agent::master_time::{Local, MasterTime};
use schedr_master::dispatch::Weakened;
use schedr_proto::pb;

const MS: u64 = 1_000_000;

/// The worker's clocks: drift in parts per million, stalls as (start, length).
#[derive(Debug, Clone)]
struct Worker {
    ppm: i64,
    stalls: Vec<(u64, u64)>,
}

impl Worker {
    /// Real time `t` that isn't in a stall: in one, its end (the worker acts only then).
    fn awake(&self, t: u64) -> u64 {
        self.stalls
            .iter()
            .find(|&&(start, len)| t >= start && t < start + len)
            .map_or(t, |&(start, len)| start + len)
    }

    /// The boot clock at real time `t`.
    fn boot(&self, t: u64) -> Duration {
        let stalled: u64 = self
            .stalls
            .iter()
            .map(|&(start, len)| t.saturating_sub(start).min(len))
            .sum();
        let active = i128::from(t - stalled);
        let boot = active + active * i128::from(self.ppm) / 1_000_000;
        Duration::from_nanos(u64::try_from(boot).unwrap())
    }

    /// Both clocks at `t`: the wall clock counts stalls.
    fn local(&self, t: u64) -> Local {
        Local {
            boot: self.boot(t),
            wall: SystemTime::UNIX_EPOCH + Duration::from_hours(500_000) + Duration::from_nanos(t),
        }
    }

    /// The earliest real time at or after `from` the boot clock reads `boot`.
    fn when_boot(&self, from: u64, boot: Duration) -> u64 {
        let (mut low, mut high) = (from, from + 10_000_000 * MS);
        while low < high {
            let mid = low + (high - low) / 2;
            if self.boot(mid) >= boot {
                high = mid;
            } else {
                low = mid + 1;
            }
        }
        low
    }

    /// Whether a stall starts in `from..to`.
    fn stall_between(&self, from: u64, to: u64) -> bool {
        self.stalls
            .iter()
            .any(|&(start, _)| start >= from && start < to)
    }
}

/// One heartbeat's fate: its delay to the master or lost on its way (`up_lost`: the master
/// still sends a message then, naming the last heartbeat it heard), and its answer's back
/// (`None`: lost).
#[derive(Debug, Clone)]
struct Beat {
    up_lost: bool,
    up_ms: u64,
    down_ms: Option<u64>,
}

fn beat() -> impl Strategy<Value = Beat> {
    // Mostly quick, now and then very slow either way.
    let delay = prop_oneof![8 => 0..50u64, 2 => 0..5_000u64];
    (
        prop::bool::weighted(0.15),
        delay.clone(),
        prop::option::weighted(0.8, delay),
    )
        .prop_map(|(up_lost, up_ms, down_ms)| Beat {
            up_lost,
            up_ms,
            down_ms,
        })
}

#[derive(Debug, Clone)]
struct Scenario {
    worker: Worker,
    heartbeat_ms: u64,
    window_ms: u64,
    lease_ms: u64,
    master_origin_ms: u64,
    beats: Vec<Beat>,
}

fn scenario() -> impl Strategy<Value = Scenario> {
    (
        -990..=990i64,
        // Gaps before each stall and their lengths: never overlapping, never empty.
        prop::collection::vec((0..200_000u64, 1..20_000u64), 0..3),
        20..2_000u64,
        1_000..600_000u64,
        1_000..60_000u64,
        0..1_000_000_000u64,
        prop::collection::vec(beat(), 2..150),
    )
        .prop_map(
            |(ppm, stalls, heartbeat_ms, window_ms, lease_ms, master_origin_ms, beats)| {
                let mut end = 0;
                let stalls = stalls
                    .into_iter()
                    .map(|(gap, len)| {
                        let start = end + gap * MS;
                        end = start + len * MS;
                        (start, len * MS)
                    })
                    .collect();
                Scenario {
                    worker: Worker { ppm, stalls },
                    heartbeat_ms,
                    window_ms,
                    lease_ms,
                    master_origin_ms,
                    beats,
                }
            },
        )
}

/// What happens, in real time order: a send, or an answer's arrival.
#[derive(Debug)]
enum Event {
    Send(u64),
    Answer {
        clock: pb::MasterClock,
        /// The real time master time was at the stamp.
        stamped: u64,
        /// The real time the master heard the heartbeat it names.
        heard_at: u64,
    },
}

/// A scenario's sends and arrivals, in real time order.
fn events(s: &Scenario) -> Vec<(u64, Event)> {
    let master_ns = |t: u64| s.master_origin_ms * MS + t;
    let stamp_ms = |t: u64| i64::try_from(master_ns(t) / MS).unwrap();
    let heartbeat = s.heartbeat_ms * MS;
    let mut events: Vec<(u64, Event)> = Vec::new();
    let (mut at_master, mut back) = (0, 0);
    // The last heartbeat the master heard: its number, when it arrived.
    let mut heard: Option<(u64, u64)> = None;
    for (number, beat) in s.beats.iter().enumerate() {
        let number = u64::try_from(number).unwrap();
        let sent = s.worker.awake(number * heartbeat);
        events.push((sent, Event::Send(number)));
        // One stream: in order both ways.
        at_master = (sent + beat.up_ms * MS).max(at_master);
        if !beat.up_lost {
            heard = Some((number, at_master));
        }
        let (Some(down_ms), Some((heard_sequence, heard_at))) = (beat.down_ms, heard) else {
            continue;
        };
        back = s.worker.awake((at_master + down_ms * MS).max(back));
        let clock = pb::MasterClock {
            timeline: 7,
            master_ms: stamp_ms(at_master),
            heard_sequence,
            wall_ms: 0,
            lease_epoch: 1,
            sequence: 0,
        };
        events.push((
            back,
            Event::Answer {
                clock,
                stamped: at_master,
                heard_at,
            },
        ));
    }
    // Sends before answers at the same instant: an answer never names a beat not sent yet.
    events.sort_by_key(|(t, e)| (*t, matches!(e, Event::Answer { .. })));
    events
}

/// Runs a scenario, checking the rules at every event; `Err` names the one broken.
fn run(s: &Scenario) -> Result<(), String> {
    let master_ns = |t: u64| s.master_origin_ms * MS + t;
    let lease = Duration::from_millis(s.lease_ms);
    // The unseen-stall allowance at real time `t`: none before the first stall began.
    let unseen = |t: u64| {
        if s.worker.stalls.first().is_some_and(|&(start, _)| start < t) {
            1_000 * MS + t / 500
        } else {
            0
        }
    };
    let events = events(s);
    let mut time = MasterTime::with_window(Duration::from_millis(s.window_ms));
    let mut last_heard_at = None;
    for (t, event) in events {
        let now = s.worker.local(t);
        match event {
            Event::Send(number) => {
                let sequence = time.sent(now);
                if sequence != number {
                    return Err(format!("beat {number} numbered {sequence}"));
                }
            }
            Event::Answer {
                clock,
                stamped,
                heard_at,
            } => {
                time.heard(&clock, now);
                debug_assert!(heard_at <= stamped, "stamped after it heard");
                last_heard_at = Some(heard_at);
            }
        }
        // Rule 1: while not cut off, master time is within a lease of the last heartbeat the
        // master heard (so of the latest stamp too, which comes after it); and the cutoff it
        // counts down to (no stall before it) is too.
        let Some(heard_at) = last_heard_at else {
            continue;
        };
        let limit = master_ns(heard_at) + s.lease_ms * MS + unseen(t);
        // Zero left: cut off already (a message arriving past its lease doesn't count, B162).
        if let Some(left) = time.cutoff_in(lease, now)
            && !left.is_zero()
        {
            if master_ns(t) > limit {
                return Err(format!(
                    "not cut off at master {} ns, past {limit}",
                    master_ns(t)
                ));
            }
            let cutoff = s.worker.when_boot(t, now.boot + left);
            if !s.worker.stall_between(t, cutoff)
                && master_ns(cutoff) > limit + unseen(cutoff) - unseen(t)
            {
                return Err(format!(
                    "cut off at master {} ns, past {limit}",
                    master_ns(cutoff)
                ));
            }
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 512, ..ProptestConfig::default() })]

    #[test]
    fn a_worker_keeps_master_time_rules_whatever_the_delays_drift_and_stalls(s in scenario()) {
        prop_assert_eq!(run(&s), Ok(()), "{:?}", s);
    }
}

#[test]
fn a_stall_the_boot_clock_missed_counts_every_deadline_as_passed() {
    // A fixed case: a 30 s freeze between a beat and its answer: the worker is cut off at once
    // (its lease of 10 s passed in the freeze).
    let s = Scenario {
        worker: Worker {
            ppm: 0,
            stalls: vec![(150 * MS, 30_000 * MS)],
        },
        heartbeat_ms: 100,
        window_ms: 600_000,
        lease_ms: 10_000,
        master_origin_ms: 5_000,
        beats: vec![
            Beat {
                up_lost: false,
                up_ms: 1,
                down_ms: Some(1),
            },
            Beat {
                up_lost: false,
                up_ms: 10,
                down_ms: Some(100),
            },
        ],
    };
    assert_eq!(run(&s), Ok(()));
}

#[path = "clock_sim/master.rs"]
mod master;

/// Decision 509: workers with one slot and a queue of one, under the faults a queue is most
/// exposed to: none; a worker lost with its queue (cut both ways); one cut one way, still
/// hearing the master and so able to start what it queued; a master taken over.
#[rstest::rstest]
#[case::without_faults(vec![])]
#[case::lost_with_a_queue(vec![(8_000, master::Fault::Cut { worker: 0, len: 25_000, way: master::Way::Both })])]
#[case::cut_one_way(vec![(8_000, master::Fault::Cut { worker: 1, len: 20_000, way: master::Way::Up })])]
#[case::a_takeover(vec![(12_000, master::Fault::Master { deposed: 2_000, gap: 3_000 })])]
fn a_waiting_queue_keeps_the_rules(#[case] faults: Vec<(u64, master::Fault)>) {
    for seed in 1..=4 {
        let s = master::Scenario {
            timings: master::Timings::SCALED,
            ppm: [0, 0],
            seed,
            faults: faults.clone(),
            queue: true,
            slow_stops: false,
        };
        assert_eq!(master::simulate(&s, None), Ok(()), "seed {seed}");
    }
}

#[test]
fn without_faults_every_run_ends_and_no_rule_breaks() {
    let s = master::Scenario {
        timings: master::Timings::SCALED,
        ppm: [0, 0],
        seed: 1,
        faults: vec![],
        queue: false,
        slow_stops: false,
    };
    assert_eq!(master::simulate(&s, None), Ok(()));
}

/// The master's simulation: a dozen scenarios from a fixed seed by default (each runs the
/// master's core for minutes of virtual time, the same ones on every push); with
/// `SCHEDR_SIM_SEED` (the Stress workflow's nightly run, a new seed each night, named in its
/// log; decision note 128), `SCHEDR_SIM_CASES` scenarios (600 unless set) from that seed, so a
/// failing night replays. Only these two: the `PROPTEST_*` variables every cargo run sets
/// (decision 552) would turn the dozen into hundreds, so the test runs without `proptest!`,
/// which applies them over any config.
fn master_config() -> ProptestConfig {
    use proptest::test_runner::{FileFailurePersistence, RngAlgorithm, RngSeed};
    let number = |name: &str| {
        std::env::var(name).ok().map(|value| {
            value.trim().parse::<u64>().unwrap_or_else(|_| {
                panic!(
                    "{name}={value:?} isn't a whole number: give a seed as the Stress log prints it"
                )
            })
        })
    };
    let (seed, cases) = match (number("SCHEDR_SIM_SEED"), number("SCHEDR_SIM_CASES")) {
        (Some(seed), cases) => (
            seed,
            cases.map_or(600, |n| {
                u32::try_from(n).expect("SCHEDR_SIM_CASES fits in 32 bits")
            }),
        ),
        (None, None) => (446, 12),
        (None, Some(_)) => {
            panic!("SCHEDR_SIM_CASES needs SCHEDR_SIM_SEED: the dozen default scenarios are fixed")
        }
    };
    // What decides which scenarios run and that the stored failures run first, set here: the
    // default reads the `PROPTEST_*` variables (decision 552 sets two for every cargo run).
    ProptestConfig {
        cases,
        max_shrink_iters: 20,
        rng_algorithm: RngAlgorithm::ChaCha,
        rng_seed: RngSeed::Fixed(seed),
        failure_persistence: Some(Box::new(FileFailurePersistence::SourceParallel(
            "proptest-regressions",
        ))),
        source_file: Some(file!()),
        test_name: Some("clock_sim::the_master_and_its_workers_keep_the_rules_whatever_the_faults"),
        ..ProptestConfig::default()
    }
}

#[test]
fn an_assignment_started_as_its_worker_was_cut_off_isnt_run_again_beside_it() {
    // B234: the proptest's smallest scenario (60 cases): w1 cut off both ways just after an
    // assignment reached it; taken back at the loss, it ran on w2 while w1 stopped it.
    let cut = |at, len| {
        let way = master::Way::Both;
        (
            at,
            master::Fault::Cut {
                worker: 0,
                len,
                way,
            },
        )
    };
    let s = master::Scenario {
        timings: master::Timings::SCALED,
        ppm: [0, 0],
        seed: 14_284_326_171_064_715_806,
        faults: vec![cut(11_818, 20_494), cut(36_525, 22_733)],
        queue: false,
        slow_stops: false,
    };
    assert_eq!(master::simulate(&s, None), Ok(()));
}

#[test]
fn an_assignment_whose_worker_cant_report_isnt_started_again_beside_it() {
    // B240: the nightly simulator's smallest scenario (2026-11-12): w2's messages to the
    // master held up for 15.5 s, then both ways; an attempt of `load` started while the one
    // on w2 still ran (ended AssignmentExpired).
    let cut = |at, worker, len, way| (at, master::Fault::Cut { worker, len, way });
    let s = master::Scenario {
        timings: master::Timings::SCALED,
        ppm: [0, 0],
        seed: 14_463_602_231_334_680_054,
        faults: vec![
            cut(12_824, 1, 15_500, master::Way::Up),
            cut(33_901, 1, 13_703, master::Way::Both),
            cut(58_883, 0, 20_609, master::Way::Up),
        ],
        queue: false,
        slow_stops: false,
    };
    assert_eq!(master::simulate(&s, None), Ok(()));
}

#[test]
fn attempts_end_after_lags_drops_and_a_takeover() {
    // The Stress workflow's simulator (2026-11-12, d8b6be3): attempts and runs still open once
    // the faults were over.
    use master::Fault::{Drop, Lag, Master};
    let s = master::Scenario {
        timings: master::Timings {
            lease: 6_000,
            cancel_grace: 3_000,
            move_wait: 1_000,
            takeover_wait: 2_000,
        },
        ppm: [0, 0],
        seed: 6_472_495_785_907_584_957,
        faults: vec![
            (
                5_336,
                Lag {
                    worker: 0,
                    len: 12_239,
                    up: 2_510,
                    down: 7_776,
                },
            ),
            (
                9_653,
                Lag {
                    worker: 1,
                    len: 27_448,
                    up: 3_789,
                    down: 7_282,
                },
            ),
            (16_260, Drop { worker: 1 }),
            (
                47_651,
                Master {
                    deposed: 1_656,
                    gap: 4_921,
                },
            ),
            (51_282, Drop { worker: 0 }),
        ],
        queue: false,
        slow_stops: false,
    };
    assert_eq!(master::simulate(&s, None), Ok(()));
}

/// B370 (CI's Stress run 49808447276): a worker counted lost, its heartbeats then arriving late
/// on the stream it had, was still answered, its cutoff moved on, and the attempt waiting in its
/// queue started though it had ended `lost`.
#[test]
fn a_worker_counted_lost_is_answered_no_more_and_starts_nothing_it_kept_waiting() {
    let s = master::Scenario {
        timings: master::Timings {
            lease: 6000,
            cancel_grace: 3000,
            move_wait: 1000,
            takeover_wait: 2000,
        },
        ppm: [0, 0],
        seed: 18_126_217_268_393_553_331,
        faults: vec![
            (
                7_262,
                master::Fault::Replace {
                    worker: 1,
                    old_lives: false,
                    gap: 5_897,
                },
            ),
            (8_627, master::Fault::Drop { worker: 1 }),
        ],
        queue: true,
        slow_stops: false,
    };
    assert_eq!(master::simulate(&s, None), Ok(()));
}

#[test]
fn the_master_and_its_workers_keep_the_rules_whatever_the_faults() {
    let mut runner = proptest::test_runner::TestRunner::new(master_config());
    let result = runner.run(&master::any_scenario(), |s| {
        prop_assert_eq!(master::simulate(&s, None), Ok(()), "{:?}", s);
        Ok(())
    });
    if let Err(e) = result {
        panic!("{e}\n{runner}");
    }
}

#[test]
fn the_master_simulation_ignores_proptests_own_variables() {
    // `PROPTEST_CASES` and `PROPTEST_RNG_SEED` are set for every cargo run (decision 552); the
    // simulation's config is its own (`SCHEDR_SIM_*` only).
    if std::env::var_os("SCHEDR_SIM_SEED").is_some() {
        return;
    }
    let runner = proptest::test_runner::TestRunner::new(master_config());
    assert_eq!(runner.config().cases, 12);
    assert_eq!(
        runner.config().rng_algorithm,
        proptest::test_runner::RngAlgorithm::ChaCha
    );
    assert!(runner.config().failure_persistence.is_some());
    assert_eq!(
        runner.config().rng_seed,
        proptest::test_runner::RngSeed::Fixed(446)
    );
}

/// The first of up to `cases` scenarios from a fixed seed that breaks a rule with `safeguard`
/// switched off: its number and the rule broken.
fn broken_without(safeguard: Weakened, cases: u32) -> Option<(u32, String)> {
    use proptest::test_runner::{RngAlgorithm, TestRng, TestRunner};
    let mut runner = TestRunner::new_with_rng(
        ProptestConfig::default(),
        TestRng::deterministic_rng(RngAlgorithm::ChaCha),
    );
    (0..cases).find_map(|case| {
        let s = master::aimed_at(safeguard)
            .new_tree(&mut runner)
            .unwrap()
            .current();
        master::simulate(&s, Some(safeguard))
            .err()
            .map(|why| (case, why))
    })
}

#[test]
fn without_the_echo_a_rule_breaks() {
    // B240: an attempt not known unstarted taken for never started runs twice somewhere.
    let found = broken_without(Weakened::Echo, 32);
    eprintln!("echo: {found:?}");
    assert!(found.is_some());
}

#[test]
fn without_the_hold_a_rule_breaks() {
    let found = broken_without(Weakened::Hold, 32);
    eprintln!("hold: {found:?}");
    assert!(found.is_some());
}

#[test]
fn without_the_move_wait_a_rule_breaks() {
    let found = broken_without(Weakened::MoveWait, 32);
    eprintln!("move wait: {found:?}");
    assert!(found.is_some());
}

/// Decision note 52: a trigger's run held without the lease is placed again while its worker,
/// cut off, still runs it (rule 5).
#[test]
fn without_the_lease_in_a_triggers_hold_a_rule_breaks() {
    let found = broken_without(Weakened::TriggerLease, 32);
    eprintln!("trigger lease: {found:?}");
    assert!(found.is_some_and(|(_, why)| why.contains("trigger")));
}

#[test]
fn a_moved_cleanup_given_back_to_the_worker_whose_result_is_on_its_way_runs_once() {
    // Both cut off, w1's result held up: its cleanup waits to move; back, w1 reports the result
    // in its journal and is given the cleanup before the result arrives, which it ignores.
    let cut = |at, worker, len| {
        let way = master::Way::Both;
        (at, master::Fault::Cut { worker, len, way })
    };
    let s = master::Scenario {
        timings: master::Timings::SCALED,
        ppm: [0, 0],
        seed: 611_699_805_573_473_486,
        faults: vec![cut(2_563, 1, 27_436), cut(15_662, 0, 15_934)],
        queue: false,
        slow_stops: false,
    };
    assert_eq!(master::simulate(&s, None), Ok(()));
}
