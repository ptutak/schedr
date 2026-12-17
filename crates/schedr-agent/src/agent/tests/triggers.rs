//! Tests of triggers: started, told, poked and ended.

use pretty_assertions::assert_eq;
use schedr_model::TriggerInstanceId;

use super::*;

#[tokio::test]
async fn a_master_gone_silent_stops_a_trigger_with_no_gated_task_beside_it() {
    // B290: past the lease the master may have counted this worker lost and started its
    // trigger elsewhere; it stopped here only beside a task whose cleanup may move.
    let stops = Arc::new(Mutex::new(Vec::new()));
    let (seen_stops, stopped) = (Arc::clone(&stops), Arc::clone(&stops));
    let done = move |_: &[pb::WorkerMessage]| !stopped.lock().unwrap().is_empty();
    let mut script = silent_master_leased(false, STARTS_BEFORE_CUTOFF_MS);
    script.truncate(1);
    script.push(assign_trigger("t1", "found"));
    against_script_with(2, Start::With(vec![]), script, done, |agent| {
        agent.executor.stops = seen_stops;
    })
    .await;
    assert_eq!(*stops.lock().unwrap(), [StopReason::CutOff]);
}

#[tokio::test]
async fn a_trigger_tells_what_it_found_and_a_stop_ends_it_without_an_error() {
    let script = vec![
        registered_fast(),
        assign_trigger("t1", "found"),
        assign_trigger("t1", "found"),
        to_worker(master_message::Message::TriggerEventAck(
            pb::TriggerEventAck {
                instance_id: "t1".to_owned(),
                seq: 99,
            },
        )),
        to_worker(master_message::Message::CancelTrigger(pb::CancelTrigger {
            instance_id: "t1".to_owned(),
        })),
    ];
    let done = |m: &[pb::WorkerMessage]| !trigger_stops(m).is_empty();
    let (seen, _) = against_script(2, Start::With(vec![]), script, done).await;
    let events = trigger_events(&seen);
    assert_eq!(events.len(), 1, "once, however many times it was given");
    assert_eq!(events[0].dag_id, "sync");
    assert_eq!(events[0].instance_id, "t1");
    assert_eq!(events[0].seq, 1);
    assert_eq!(events[0].key, "after-b");
    assert_eq!(events[0].data_json, b"1");
    assert_eq!(events[0].at.as_ref().map(|at| at.seconds), Some(0));
    let stopped = trigger_stops(&seen);
    assert_eq!(stopped[0].instance_id, "t1");
    assert_eq!(stopped[0].error_kind, "");
}

#[tokio::test]
async fn a_failed_trigger_says_why_and_is_gone_from_the_heartbeat() {
    let script = vec![registered_fast(), assign_trigger("t1", "breaks")];
    let done = |m: &[pb::WorkerMessage]| !trigger_stops(m).is_empty() && heartbeats(m) >= 3;
    let (seen, _) = against_script(2, Start::With(vec![]), script, done).await;
    let stopped = trigger_stops(&seen);
    assert_eq!(stopped[0].error_kind, "trigger_failed");
    assert_eq!(stopped[0].message, "ValueError: no");
    let last_beat = seen
        .iter()
        .rev()
        .find_map(|m| match &m.message {
            Some(worker_message::Message::Heartbeat(beat)) => Some(beat),
            _ => None,
        })
        .unwrap();
    assert_eq!(last_beat.running_triggers, Vec::<String>::new());
}

#[tokio::test]
async fn a_trigger_that_cant_start_here_is_told_as_stopped() {
    let mut bad_json = assign_trigger("t1", "found");
    let Some(master_message::Message::AssignTrigger(assign)) = &mut bad_json.message else {
        unreachable!()
    };
    assign.task_json = b"{".to_vec();
    let mut gone_file = assign_trigger("t2", "found");
    let Some(master_message::Message::AssignTrigger(assign)) = &mut gone_file.message else {
        unreachable!()
    };
    assign.dag_file = Some(pb::DagFileRef {
        root: "etl".to_owned(),
        path: "gone.py".to_owned(),
    });
    let mut other_code = assign_trigger("t3", "found");
    let Some(master_message::Message::AssignTrigger(assign)) = &mut other_code.message else {
        unreachable!()
    };
    assign.expected_code_hash = "sha256:other".to_owned();
    let script = vec![registered_fast(), bad_json, gone_file, other_code];
    let done = |m: &[pb::WorkerMessage]| trigger_stops(m).len() >= 3;
    let (seen, _) = against_script(2, Start::With(vec![]), script, done).await;
    let stopped = trigger_stops(&seen);
    // A task that doesn't read is the trigger's failure; the rest are this worker's (M5.3j).
    let kinds = ["task_unreadable", "not_placed", "not_placed"];
    for (one, (instance, kind)) in stopped
        .iter()
        .zip(["t1", "t2", "t3"].into_iter().zip(kinds))
    {
        assert_eq!(one.instance_id, instance);
        assert_eq!(one.error_kind, kind, "{}", one.message);
        assert_ne!(one.message, "");
    }
}

#[test]
fn only_a_trigger_call_that_returned_is_done_with_its_run() {
    for (status, done) in [
        (pb::AttemptStatus::Success, true),
        (pb::AttemptStatus::Interrupted, false),
        (pb::AttemptStatus::Cancelled, false),
    ] {
        let finished = pb::Finished {
            status: status as i32,
            ..pb::Finished::default()
        };
        let stopped =
            super::trigger_stopped("sync".to_owned(), TriggerInstanceId::new("i1"), &finished);
        assert_eq!(stopped.error_kind, "", "{status:?}: no error");
        assert_eq!(stopped.done, done, "{status:?}");
    }
}

/// Grok's review of M5.2k: a trigger given past the master's deadline started all the same,
/// though the master may have placed it elsewhere; told as a clean end instead, no failure.
#[test]
fn a_trigger_given_past_the_deadline_is_not_started_and_told_ended() {
    let dir = TempDir::new().unwrap();
    let mut agent = stamped_long_ago(dir.path(), Duration::from_secs(61));
    let (sender, mut from_agent) = mpsc::unbounded_channel();
    let to_master = ToMaster::new(sender, agent.master_time.outbox());
    let Some(master_message::Message::AssignTrigger(assign)) =
        assign_trigger("t1", "found").message
    else {
        panic!("expected a trigger assignment")
    };
    agent.take_trigger(assign, &to_master);
    assert!(agent.triggers.is_empty(), "not started");
    let told: Vec<pb::TriggerStopped> = std::iter::from_fn(|| from_agent.try_recv().ok())
        .filter_map(|m| match m.message {
            Some(worker_message::Message::TriggerStopped(stopped)) => Some(stopped),
            _ => None,
        })
        .collect();
    assert_eq!(told.len(), 1, "{told:?}");
    assert_eq!(
        (told[0].instance_id.as_str(), told[0].error_kind.as_str()),
        ("t1", "")
    );
}

/// Grok's review of M5.2k: a trigger stopped for the master's silence ends `Lost`, which was
/// told as `trigger_failed`: a strike and a backoff from a master still holding it.
#[test]
fn a_trigger_stopped_for_the_cutoff_is_told_stopped_not_failed() {
    let dir = TempDir::new().unwrap();
    let mut agent = stamped_long_ago(dir.path(), Duration::from_secs(61));
    let (sender, mut from_agent) = mpsc::unbounded_channel();
    let to_master = ToMaster::new(sender, agent.master_time.outbox());
    for (instance, cut_off, host_lost) in [
        ("t1", true, false),
        ("t2", false, false),
        ("t3", true, true),
    ] {
        let (stop, _stops) = Stops::new();
        let mut trigger = RunningTrigger::new("sync".to_owned(), stop, 0);
        trigger.cut_off = cut_off;
        agent
            .triggers
            .insert(TriggerInstanceId::new(instance), trigger);
        let finished = pb::Finished {
            attempt_id: instance.to_owned(),
            status: pb::AttemptStatus::Lost as i32,
            error_kind: if host_lost {
                "watcher_host_lost".to_owned()
            } else {
                String::new()
            },
            ..pb::Finished::default()
        };
        agent.trigger_ended(
            &TriggerInstanceId::new(instance),
            &finished,
            Some(&to_master),
        );
    }
    let kinds: Vec<(String, String)> = std::iter::from_fn(|| from_agent.try_recv().ok())
        .filter_map(|m| match m.message {
            Some(worker_message::Message::TriggerStopped(s)) => Some((s.instance_id, s.error_kind)),
            _ => None,
        })
        .collect();
    assert_eq!(
        kinds,
        [
            ("t1".to_owned(), String::new()),
            ("t2".to_owned(), "trigger_failed".to_owned()),
            ("t3".to_owned(), "watcher_host_lost".to_owned()),
        ],
        "cut off: stopped; lost otherwise: failed; its host gone: as it said"
    );
}

/// Grok's and agy's reviews of M5.2k: with no gated task, nothing woke at the master's
/// deadline; the triggers stopped only on the alive tick (up to its interval late) and never
/// during a fetch. The loops now wake at it while a trigger runs, and not again once each is
/// stopped (no spinning on a deadline passed).
#[test]
fn a_running_trigger_wakes_the_agent_at_the_masters_deadline_once() {
    let dir = TempDir::new().unwrap();
    let mut agent = stamped_long_ago(dir.path(), Duration::from_secs(61));
    assert_eq!(
        agent.triggers_cut_off_at(),
        None,
        "no trigger: nothing to wake for"
    );
    let (stop, _stops) = Stops::new();
    agent.triggers.insert(
        TriggerInstanceId::new("t1"),
        RunningTrigger::new("sync".to_owned(), stop, 0),
    );
    let due = agent.triggers_cut_off_at().expect("due while it runs");
    assert!(due <= tokio::time::Instant::now(), "past already");
    agent.stop_triggers_cut_off();
    assert!(agent.triggers["t1"].cut_off);
    assert_eq!(agent.triggers_cut_off_at(), None, "stopped: not again");
}

#[test]
fn a_heartbeats_poke_reports_stay_within_its_budget_the_rest_for_the_next() {
    // Codex's review of M5.2f: 500 failing pokes' errors in one heartbeat could pass the
    // master's message limit, which ends the stream.
    assert_eq!(
        super::within_budget(&[40, 40, 40], 100),
        [true, true, false]
    );
    assert_eq!(
        super::within_budget(&[40, 80, 50], 100),
        [true, false, true]
    );
    assert_eq!(
        super::within_budget(&[500, 10], 100),
        [true, false],
        "the first at least"
    );
    assert_eq!(super::within_budget(&[], 100), Vec::<bool>::new());
}

#[test]
fn every_triggers_poke_report_gets_its_turn_in_the_heartbeats() {
    // Codex's second review: the budget always went to the same first triggers, whose reports
    // came again before each heartbeat; the last ones never went.
    let ids = ["a", "b", "c", "d"];
    let mut cursor: Option<String> = None;
    let mut sent = std::collections::BTreeMap::<&str, u32>::new();
    for _ in 0..4 {
        let at = super::start_after(&ids, cursor.as_deref());
        let order: Vec<&str> = ids[at..].iter().chain(&ids[..at]).copied().collect();
        // Room for two of them, each report there again by the next heartbeat.
        let taken = super::within_budget(&[60, 60, 60, 60], 120);
        for (id, take) in order.iter().zip(taken) {
            if take {
                *sent.entry(id).or_default() += 1;
                cursor = Some((*id).to_owned());
            }
        }
    }
    assert_eq!(sent.into_values().collect::<Vec<_>>(), [2, 2, 2, 2]);
    assert_eq!(super::start_after(&ids, Some("b")), 2);
    assert_eq!(super::start_after(&ids, Some("z")), 4);
    assert_eq!(super::start_after(&ids, None), 0);
}
