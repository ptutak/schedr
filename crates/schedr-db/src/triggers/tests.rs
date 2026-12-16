use pretty_assertions::assert_eq;
use schedr_model::{Dag, DagId, RunId, RunKind, RunState, TriggerInstanceId, WorkerId};
use serde_json::json;

use super::*;
use crate::dags::{DagChange, NewParse};

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

async fn with_dag() -> (Database, DagId, String) {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    let parse_id = db
        .insert_parse(&NewParse {
            root: "etl",
            content_hash: "h1",
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w1"),
            parsed_at: ts("2026-10-01T00:00:00Z"),
            files: &[],
        })
        .await
        .unwrap();
    let dag: Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": "ingest", "location": {"root": "etl", "path": "a.py"},
        "trigger": {"kind": "none"}, "initial_since": null, "max_active_runs": 1,
        "tasks": [], "edges": []
    }))
    .unwrap();
    let change = DagChange::Define {
        dag: Box::new(dag),
        parse_id,
        pause: false,
    };
    db.apply_dag_changes(&[change], ts("2026-10-01T00:00:00Z"))
        .await
        .unwrap();
    let version = db.active_dags().await.unwrap()[0].version_id.clone();
    (db, DagId::new("ingest").unwrap(), version)
}

fn run<'a>(dag: &'a DagId, version: &'a str, event: &'a RunEvent, at: &str) -> NewRun<'a> {
    NewRun {
        dag_id: dag,
        dag_version_id: version,
        kind: RunKind::Event,
        state: RunState::Queued,
        planned_for: ts(at),
        since: ts(at),
        triggered_at: ts(at),
        triggered_by: "trigger",
        params: &crate::runs::NO_PARAMS,
        event: Some(event),
        parent_run_id: None,
        backfill_id: None,
    }
}

fn event(key: &str) -> RunEvent {
    RunEvent {
        key: key.to_owned(),
        data: json!({"path": key}),
        at: None,
        ..Default::default()
    }
}

#[tokio::test]
async fn a_new_key_starts_a_run_a_repeat_doesnt_and_either_is_the_bookmark() {
    let (db, dag, version) = with_dag().await;
    let first = event("a");
    let id = "0190a0a0-0000-7000-8000-0000000000a1";
    let stored = db
        .store_event(
            &RunId::new(id),
            &run(&dag, &version, &first, "2026-10-14T03:00:00Z"),
            &first,
        )
        .await
        .unwrap();
    assert_eq!(stored.as_ref().map(RunId::as_str), Some(id));
    assert_eq!(
        db.run_event(&RunId::new(id)).await.unwrap(),
        Some(first.clone())
    );
    let triggers = db.triggers().await.unwrap();
    assert_eq!(triggers[0].bookmark.as_deref(), Some("a"));
    assert_eq!(
        triggers[0].last_planned_for,
        Some(ts("2026-10-14T03:00:00Z"))
    );

    let again = "0190a0a0-0000-7000-8000-0000000000a2";
    let stored = db
        .store_event(
            &RunId::new(again),
            &run(&dag, &version, &first, "2026-10-14T04:00:00Z"),
            &first,
        )
        .await
        .unwrap();
    assert_eq!(stored, None, "a repeat starts no run");
    assert_eq!(db.run_event(&RunId::new(again)).await.unwrap(), None);
    let triggers = db.triggers().await.unwrap();
    assert_eq!(
        triggers[0].last_planned_for,
        Some(ts("2026-10-14T03:00:00Z")),
        "a repeat's moment isn't the next one's start"
    );
}

#[tokio::test]
async fn a_batch_starts_a_run_of_its_new_items_only_and_its_last_key_is_the_bookmark() {
    // B188: a window ending with a repeat lost the new items before it.
    let (db, dag, version) = with_dag().await;
    let items = |keys: &[&str]| -> Vec<(RunEvent, serde_json::Value)> {
        keys.iter()
            .map(|key| {
                (
                    event(key),
                    json!({"key": key, "data": {"path": key}, "at": null}),
                )
            })
            .collect()
    };
    let unused = event("unused");
    let new_run = run(&dag, &version, &unused, "2026-10-14T03:00:00Z");
    let store = async |id: &str, keys: &[&str]| {
        db.store_batch(
            &RunId::new(id),
            &new_run,
            keys.last().unwrap(),
            &items(keys),
        )
        .await
        .unwrap()
    };
    let first = "0190a0a0-0000-7000-8000-0000000000b1";
    assert_eq!(
        store(first, &["a", "b", "c"])
            .await
            .as_ref()
            .map(RunId::as_str),
        Some(first)
    );
    let second = "0190a0a0-0000-7000-8000-0000000000b2";
    assert_eq!(
        store(second, &["d", "c"]).await.as_ref().map(RunId::as_str),
        Some(second)
    );
    let read = db.run_event(&RunId::new(second)).await.unwrap().unwrap();
    assert_eq!(read.key, "d", "keyed by its last new item");
    assert_eq!(
        read.data,
        json!([{"key": "d", "data": {"path": "d"}, "at": null}])
    );
    assert_eq!(
        db.triggers().await.unwrap()[0].bookmark.as_deref(),
        Some("c"),
        "the window's last key, so `after` goes on from it"
    );
    let third = "0190a0a0-0000-7000-8000-0000000000b3";
    assert_eq!(store(third, &["b", "d"]).await, None, "nothing new: no run");
    assert_eq!(db.run_event(&RunId::new(third)).await.unwrap(), None);
}

#[tokio::test]
async fn only_the_run_of_a_trigger_it_names_is_ended() {
    let (db, dag, version) = with_dag().await;
    db.trigger_assigned(
        &dag,
        &TriggerInstanceId::new("new"),
        &WorkerId::new("w1"),
        &version,
        "h1",
        ts("2026-10-14T02:00:00Z"),
    )
    .await
    .unwrap();
    let later = ts("2026-10-14T03:00:00Z");
    assert!(
        !db.trigger_ended(
            Some(&dag),
            &TriggerInstanceId::new("old"),
            TriggerEnd::Failed("boom"),
            Some(later),
            (later, 20)
        )
        .await
        .unwrap(),
        "a stale instance changes nothing"
    );
    assert_eq!(
        db.triggers().await.unwrap()[0]
            .instance_id
            .as_ref()
            .map(TriggerInstanceId::as_str),
        Some("new")
    );
    assert!(
        db.trigger_ended(
            Some(&dag),
            &TriggerInstanceId::new("new"),
            TriggerEnd::Failed("boom"),
            Some(later),
            (later, 20)
        )
        .await
        .unwrap()
    );
    let now = &db.triggers().await.unwrap()[0];
    assert_eq!(now.instance_id, None);
    assert_eq!(now.failures, 1);
    assert_eq!(now.last_error.as_deref(), Some("boom"));
    assert_eq!(now.not_before, Some(later));
}

#[tokio::test]
async fn events_are_listed_newest_first_a_page_at_a_time_ties_included() {
    let (db, dag, version) = with_dag().await;
    let at = ts("2026-10-14T03:00:00Z");
    // A prefix trigger's two names of key `b` (agy's review of M5.4c: a page ending between
    // them lost the second).
    let found = [
        ("a", None),
        ("b", Some("orders.paid")),
        ("b", Some("orders.shipped")),
        ("c", None),
    ];
    for (i, (key, name)) in found.iter().enumerate() {
        let event = RunEvent {
            key: (*key).to_owned(),
            data: json!(1),
            at: None,
            name: name.map(str::to_owned),
            ..Default::default()
        };
        let params = serde_json::Value::Object(serde_json::Map::new());
        let run = NewRun {
            dag_id: &dag,
            dag_version_id: &version,
            kind: RunKind::Event,
            state: RunState::Queued,
            planned_for: at,
            since: at,
            triggered_at: at,
            triggered_by: "trigger",
            params: &params,
            event: Some(&event),
            parent_run_id: None,
            backfill_id: None,
        };
        let id = format!("01a00000-0000-7000-8000-00000000000{i}");
        db.store_event(&RunId::new(&id), &run, &event)
            .await
            .unwrap();
    }
    let listed = |page: &[crate::triggers::StoredEvent]| {
        page.iter()
            .map(|e| (e.event.key.clone(), e.event.name.clone()))
            .collect::<Vec<_>>()
    };
    let first = db.events(&dag, 2, None).await.unwrap();
    assert_eq!(
        listed(&first),
        [
            ("a".to_owned(), None),
            ("b".to_owned(), Some("orders.paid".to_owned()))
        ]
    );
    let rest = db
        .events(
            &dag,
            2,
            Some((first[1].received_at, "b", Some("orders.paid"))),
        )
        .await
        .unwrap();
    assert_eq!(
        listed(&rest),
        [
            ("b".to_owned(), Some("orders.shipped".to_owned())),
            ("c".to_owned(), None)
        ]
    );
    // Without the name, after every name of that key (Grok's second review of M5.4c: an empty
    // name repeated the row the page ended on).
    let by_key = db
        .events(&dag, 2, Some((first[1].received_at, "b", None)))
        .await
        .unwrap();
    assert_eq!(by_key[0].event.key, "c", "past both names of `b`");
    // Key `b` has two names; by name, one.
    let both = db.stored_events_of(&dag, "b", None).await.unwrap();
    assert_eq!(both.len(), 2);
    let one = db
        .stored_events_of(&dag, "b", Some("orders.shipped"))
        .await
        .unwrap();
    assert_eq!(
        (one.len(), one[0].name.as_deref()),
        (1, Some("orders.shipped"))
    );
    assert_eq!(db.stored_events_of(&dag, "z", None).await.unwrap(), []);
    assert_eq!(db.queued_event_runs_of(&dag).await.unwrap(), 4);
}

#[tokio::test]
async fn a_heartbeats_pokes_are_stored_together_each_on_its_own_run_of_the_trigger() {
    // M5.2f: a heartbeat's pokes in one statement, as `trigger_poked` stores each.
    let (db, dag, version) = with_dag().await;
    db.trigger_assigned(
        &dag,
        &TriggerInstanceId::new("i1"),
        &WorkerId::new("w1"),
        &version,
        "sha256:h1",
        ts("2026-10-01T00:00:00Z"),
    )
    .await
    .unwrap();
    db.triggers_poked(&[
        Poked {
            dag_id: &dag,
            instance_id: &TriggerInstanceId::new("i1"),
            at: ts("2026-10-01T00:01:00Z"),
            error: Some("boom"),
            failures: 2,
        },
        // An older run of the trigger: changes nothing.
        Poked {
            dag_id: &dag,
            instance_id: &TriggerInstanceId::new("i0"),
            at: ts("2026-10-01T00:02:00Z"),
            error: None,
            failures: 0,
        },
    ])
    .await
    .unwrap();
    let record = db.trigger(&dag).await.unwrap().unwrap();
    assert_eq!(record.last_poked_at, Some(ts("2026-10-01T00:01:00Z")));
    assert_eq!(record.last_error.as_deref(), Some("boom"));
    assert_eq!(record.failures, 2);
    db.triggers_poked(&[Poked {
        dag_id: &dag,
        instance_id: &TriggerInstanceId::new("i1"),
        at: ts("2026-10-01T00:03:00Z"),
        error: None,
        failures: 0,
    }])
    .await
    .unwrap();
    let record = db.trigger(&dag).await.unwrap().unwrap();
    assert_eq!(record.last_poked_at, Some(ts("2026-10-01T00:03:00Z")));
    assert_eq!((record.last_error, record.failures), (None, 0));
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "its steps, their typed IDs spelled out"
)]
async fn a_triggers_runs_are_kept_the_newest_with_their_ends() {
    // B272: where each run's log is, the newest few, a running one never pruned.
    let (db, dag, version) = with_dag().await;
    let at = |hour: u32| ts(&format!("2026-10-14T{hour:02}:00:00Z"));
    let assign = |instance: &'static str, hour| {
        let (db, dag, version) = (&db, dag.as_str().to_owned(), version.clone());
        async move {
            db.trigger_assigned(
                &DagId::new(&dag).unwrap(),
                &TriggerInstanceId::new(instance),
                &WorkerId::new("w1"),
                &version,
                "h1",
                at(hour),
            )
            .await
            .unwrap();
        }
    };
    let names = |runs: &[TriggerRun]| -> Vec<TriggerInstanceId> {
        runs.iter().map(|r| r.instance_id.clone()).collect()
    };
    assign("a", 1).await;
    db.trigger_ended(
        Some(&dag),
        &TriggerInstanceId::new("a"),
        TriggerEnd::Failed("boom"),
        None,
        (at(2), 2),
    )
    .await
    .unwrap();
    // Let go by its worker, as the master does once it has stopped (agy's sixth review of
    // M5.3j: one still holding its slot is never pruned).
    db.release_trigger_runs(&[TriggerInstanceId::new("a".to_owned())], at(2))
        .await
        .unwrap();
    assign("b", 3).await;
    db.trigger_ended(
        Some(&dag),
        &TriggerInstanceId::new("b"),
        TriggerEnd::Done,
        None,
        (at(4), 2),
    )
    .await
    .unwrap();
    db.release_trigger_runs(&[TriggerInstanceId::new("b".to_owned())], at(4))
        .await
        .unwrap();
    assign("c", 5).await;
    let runs = db.trigger_runs(&dag, 10).await.unwrap();
    assert_eq!(names(&runs), ["c", "b", "a"], "pruned only as one ends");
    assert_eq!(runs[0].ended_at, None, "c runs");
    assert_eq!(
        (runs[2].error.as_deref(), runs[2].ended_at),
        (Some("boom"), Some(at(2)))
    );
    db.trigger_ended(
        Some(&dag),
        &TriggerInstanceId::new("c"),
        TriggerEnd::Done,
        None,
        (at(6), 2),
    )
    .await
    .unwrap();
    db.release_trigger_runs(&[TriggerInstanceId::new("c".to_owned())], at(6))
        .await
        .unwrap();
    let runs = db.trigger_runs(&dag, 10).await.unwrap();
    assert_eq!(names(&runs), ["c", "b"], "the oldest pruned past two");
    // A run nothing said the end of (a master stopped between two writes) ends with the next
    // (agy's review of M5.2k): none stays "running" for good.
    assign("d", 7).await;
    assign("e", 8).await;
    let d = db
        .trigger_run(&dag, &TriggerInstanceId::new("d"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d.ended_at, Some(at(8)));
    db.trigger_ended(
        Some(&dag),
        &TriggerInstanceId::new("d"),
        TriggerEnd::Failed("late"),
        None,
        (at(9), 1),
    )
    .await
    .unwrap();
    // Ended, and let go by the worker: pruned at the next end.
    db.release_trigger_runs(&[TriggerInstanceId::new("d".to_owned())], at(9))
        .await
        .unwrap();
    db.trigger_ended(
        Some(&dag),
        &TriggerInstanceId::new("d"),
        TriggerEnd::Done,
        None,
        (at(9), 1),
    )
    .await
    .unwrap();
    let runs = db.trigger_runs(&dag, 10).await.unwrap();
    assert_eq!(names(&runs), ["e"], "the running one kept, the newest");
    assert_eq!(
        db.trigger_run(&DagId::new("other").unwrap(), &TriggerInstanceId::new("e"))
            .await
            .unwrap(),
        None,
        "another DAG's"
    );
}

#[tokio::test]
async fn a_run_not_placed_says_why_and_counts_no_failure_of_the_triggers() {
    // agy's review of M5.3j: a worker that wouldn't run it isn't the trigger failing.
    let (db, dag, version) = with_dag().await;
    let at = |hour: u32| ts(&format!("2026-10-14T{hour:02}:00:00Z"));
    db.trigger_assigned(
        &dag,
        &TriggerInstanceId::new("a"),
        &WorkerId::new("w1"),
        &version,
        "h1",
        at(1),
    )
    .await
    .unwrap();
    db.trigger_ended(
        Some(&dag),
        &TriggerInstanceId::new("a"),
        TriggerEnd::Failed("boom"),
        None,
        (at(2), 20),
    )
    .await
    .unwrap();
    db.trigger_assigned(
        &dag,
        &TriggerInstanceId::new("b"),
        &WorkerId::new("w1"),
        &version,
        "h1",
        at(3),
    )
    .await
    .unwrap();
    let why = "not placed on w1: extension `spark`: its service is starting";
    assert!(
        db.trigger_ended(
            Some(&dag),
            &TriggerInstanceId::new("b"),
            TriggerEnd::NotPlaced(why),
            None,
            (at(4), 20)
        )
        .await
        .unwrap()
    );
    let record = db.trigger(&dag).await.unwrap().unwrap();
    assert_eq!(record.failures, 1, "the failure before, not this");
    assert_eq!(record.last_error.as_deref(), Some("boom"));
    assert_eq!(record.instance_id, None, "not running: placed again");
    let run = db
        .trigger_run(&dag, &TriggerInstanceId::new("b"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (run.error.as_deref(), run.ended_at),
        (Some(why), Some(at(4)))
    );
    // Why, kept for the page while it waits; a run that ends otherwise clears it.
    assert_eq!(record.not_placed.as_deref(), Some(why));
    // Cleared as it is given to a worker again, however that run ends.
    db.trigger_assigned(
        &dag,
        &TriggerInstanceId::new("c"),
        &WorkerId::new("w2"),
        &version,
        "h1",
        at(5),
    )
    .await
    .unwrap();
    let record = db.trigger(&dag).await.unwrap().unwrap();
    assert_eq!(record.not_placed, None);
}

/// agy's sixth review of M5.3j, the user's A: a run holds its worker's slot until released,
/// ended or not; one still holding it is never pruned.
#[tokio::test]
async fn a_trigger_run_holds_its_slot_until_released_and_isnt_pruned_meanwhile() {
    let (db, dag, version) = with_dag().await;
    let at = |hour: u32| ts(&format!("2026-10-14T{hour:02}:00:00Z"));
    for (instance, hour) in [("a", 1), ("b", 3)] {
        db.trigger_assigned(
            &dag,
            &TriggerInstanceId::new(instance),
            &WorkerId::new("w1"),
            &version,
            "h1",
            at(hour),
        )
        .await
        .unwrap();
        db.trigger_ended(
            Some(&dag),
            &TriggerInstanceId::new(instance),
            TriggerEnd::Done,
            None,
            (at(hour + 1), 1),
        )
        .await
        .unwrap();
    }
    let holds = db.trigger_holds().await.unwrap();
    let held: Vec<(&str, bool)> = holds
        .iter()
        .map(|h| (h.instance_id.as_str(), h.stopping))
        .collect();
    assert_eq!(
        held.len(),
        2,
        "ended, not released: stopping, kept: {held:?}"
    );
    assert!(held.iter().all(|(_, stopping)| *stopping));
    db.release_trigger_runs(&[TriggerInstanceId::new("a".to_owned())], at(5))
        .await
        .unwrap();
    db.release_trigger_runs(&[TriggerInstanceId::new("b".to_owned())], at(6))
        .await
        .unwrap();
    assert_eq!(db.trigger_holds().await.unwrap(), Vec::new());
}

/// Decision note 52: an instance the database doesn't know is held as a stopping run of no DAG,
/// read as the empty DAG, until released, kept released a while, then forgotten; a known
/// instance is left as it is.
#[tokio::test]
async fn an_unknown_instance_is_held_as_a_stopping_run_of_no_dag_until_released() {
    let (db, dag, version) = with_dag().await;
    let at = |hour: u32| ts(&format!("2026-10-14T{hour:02}:00:00Z"));
    db.trigger_unknown(
        &TriggerInstanceId::new("x"),
        (&WorkerId::new("w1"), "i1"),
        at(1),
    )
    .await
    .unwrap();
    db.trigger_unknown(
        &TriggerInstanceId::new("x"),
        (&WorkerId::new("w1"), "i1"),
        at(2),
    )
    .await
    .unwrap();
    db.trigger_assigned(
        &dag,
        &TriggerInstanceId::new("a"),
        &WorkerId::new("w1"),
        &version,
        "h1",
        at(1),
    )
    .await
    .unwrap();
    db.trigger_unknown(
        &TriggerInstanceId::new("a"),
        (&WorkerId::new("w2"), "i2"),
        at(3),
    )
    .await
    .unwrap();
    let hold = db
        .trigger_hold(&TriggerInstanceId::new("x"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            hold.dag_id.as_ref().map(DagId::as_str),
            hold.stopping,
            hold.incarnation.as_deref()
        ),
        (None, true, Some("i1"))
    );
    let known = db
        .trigger_hold(&TriggerInstanceId::new("a"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((known.worker_id.as_str(), known.stopping), ("w1", false));
    db.release_trigger_runs(&[TriggerInstanceId::new("x".to_owned())], at(4))
        .await
        .unwrap();
    assert_eq!(
        db.trigger_hold(&TriggerInstanceId::new("x")).await.unwrap(),
        None
    );
    // Kept released: reported again, it isn't held afresh.
    db.trigger_unknown(
        &TriggerInstanceId::new("x"),
        (&WorkerId::new("w1"), "i1"),
        at(5),
    )
    .await
    .unwrap();
    assert_eq!(
        db.trigger_hold(&TriggerInstanceId::new("x")).await.unwrap(),
        None
    );
    // Forgotten once released long enough: then it is unknown again.
    db.forget_unknown_triggers(at(4)).await.unwrap();
    db.trigger_unknown(
        &TriggerInstanceId::new("x"),
        (&WorkerId::new("w1"), "i1"),
        at(5),
    )
    .await
    .unwrap();
    assert_eq!(
        db.trigger_hold(&TriggerInstanceId::new("x")).await.unwrap(),
        None,
        "released at 4: kept"
    );
    db.forget_unknown_triggers(at(6)).await.unwrap();
    db.trigger_unknown(
        &TriggerInstanceId::new("x"),
        (&WorkerId::new("w1"), "i1"),
        at(7),
    )
    .await
    .unwrap();
    assert!(
        db.trigger_hold(&TriggerInstanceId::new("x"))
            .await
            .unwrap()
            .is_some()
    );
}

/// A heartbeat's report is checked against the runs holding those instances only (rc2's
/// scenario 24: every hold read per heartbeat): released ones and others aren't among them.
#[tokio::test]
async fn held_among_says_which_of_the_instances_asked_about_a_run_holds() {
    let (db, dag, version) = with_dag().await;
    let at = |hour: u32| ts(&format!("2026-10-14T{hour:02}:00:00Z"));
    for instance in ["a", "b", "c"] {
        db.trigger_assigned(
            &dag,
            &TriggerInstanceId::new(instance),
            &WorkerId::new("w1"),
            &version,
            "h1",
            at(1),
        )
        .await
        .unwrap();
    }
    db.release_trigger_runs(&[TriggerInstanceId::new("b".to_owned())], at(2))
        .await
        .unwrap();
    db.trigger_unknown(
        &TriggerInstanceId::new("x"),
        (&WorkerId::new("w2"), "i2"),
        at(3),
    )
    .await
    .unwrap();
    let asked: Vec<TriggerInstanceId> = ["a", "b", "x", "y"].map(TriggerInstanceId::from).to_vec();
    let held = db.held_among(&asked).await.unwrap();
    assert_eq!(
        held.iter()
            .map(TriggerInstanceId::as_str)
            .collect::<Vec<_>>(),
        ["a", "x"]
    );
    assert_eq!(db.held_among(&[]).await.unwrap(), BTreeSet::new());
}

/// A heartbeat reads the triggers running on its worker and those of the DAGs it poked, not
/// every trigger (rc2's scenario 24).
#[tokio::test]
async fn triggers_for_reads_a_workers_triggers_and_the_dags_named() {
    let (db, dag, version) = with_dag().await;
    let at = ts("2026-10-14T01:00:00Z");
    db.trigger_assigned(
        &dag,
        &TriggerInstanceId::new("a"),
        &WorkerId::new("w1"),
        &version,
        "h1",
        at,
    )
    .await
    .unwrap();
    let dag_ids = |records: Vec<TriggerRecord>| -> Vec<DagId> {
        records.into_iter().map(|r| r.dag_id).collect()
    };
    assert_eq!(
        dag_ids(db.triggers_for(&WorkerId::new("w1"), &[]).await.unwrap()),
        ["ingest"]
    );
    assert_eq!(
        db.triggers_for(&WorkerId::new("w2"), &[]).await.unwrap(),
        Vec::new()
    );
    assert_eq!(
        dag_ids(
            db.triggers_for(&WorkerId::new("w2"), &["ingest", "other"])
                .await
                .unwrap()
        ),
        ["ingest"]
    );
    assert_eq!(
        db.triggers_for(&WorkerId::new("w2"), &["ingest"])
            .await
            .unwrap(),
        db.triggers().await.unwrap()
    );
}
