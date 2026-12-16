//! Tests of what workers report of their code.

use pretty_assertions::assert_eq;
use schedr_model::WorkerId;

use super::*;

#[tokio::test]
async fn an_uploaded_parse_stores_its_dags_and_a_known_hash_needs_no_job() {
    let mut core = with_dag().await;
    let dags = core.db.stored_dags().await.unwrap();
    assert_eq!(dags[0].dag_id.as_str(), "sync");
    let changed = worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged {
        root: Some(root("h1")),
    });
    assert_eq!(
        core.handle_in_round(&WorkerId::new("w1"), changed, ts(NOW))
            .await
            .unwrap(),
        []
    );
    let new_code = worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged {
        root: Some(root("h2")),
    });
    let out = core
        .handle_in_round(&WorkerId::new("w1"), new_code, ts(NOW))
        .await
        .unwrap();
    assert!(matches!(
        message(&out[0]),
        master_message::Message::AssignParse(_)
    ));
    let scripts = worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged {
        root: Some(pb::RootHash {
            kind: pb::RootKind::Script.into(),
            ..root("h3")
        }),
    });
    // A script root is read for its `schedr.toml` files (M4.9): a parse job of its kind.
    let out = core
        .handle_in_round(&WorkerId::new("w1"), scripts, ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&out[0]) else {
        panic!("expected AssignParse")
    };
    assert_eq!(job.root.as_ref().unwrap().kind(), pb::RootKind::Script);
    let unknown = worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged {
        root: Some(pb::RootHash {
            kind: pb::RootKind::Unspecified.into(),
            ..root("h4")
        }),
    });
    assert_eq!(
        core.handle_in_round(&WorkerId::new("w1"), unknown, ts(NOW))
            .await
            .unwrap(),
        []
    );
    let empty = worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged { root: None });
    assert_eq!(
        core.handle_in_round(&WorkerId::new("w1"), empty, ts(NOW))
            .await
            .unwrap(),
        []
    );
}

#[tokio::test]
async fn uploads_that_dont_read_are_bad_messages() {
    let mut core = core().await;
    let no_root = pb::ParseResult {
        root: None,
        ..upload("j")
    };
    assert_eq!(
        core.upload(no_root, ts(NOW)).await.unwrap_err().to_string(),
        "message from worker `w1`: a parse result without its root"
    );
    let mut bad = upload("j");
    bad.files[0].dag_json.push(b"{}".to_vec());
    assert!(matches!(
        core.upload(bad, ts(NOW)).await.unwrap_err(),
        CoreError::BadMessage { .. }
    ));
}

/// Decision 520: a worker uploads a parse only of the code it reported (or a job it was given):
/// another worker's, or a hash it never reported, would define DAGs for code it doesn't hold.
#[tokio::test]
async fn a_parse_upload_of_code_the_worker_didnt_report_is_refused() {
    let mut core = with_dag().await;
    let stranger = pb::ParseResult {
        worker_id: "w9".to_owned(),
        ..upload("j")
    };
    let refused = core
        .upload(stranger, ts(NOW))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        refused.contains("it didn't report and wasn't given"),
        "{refused}"
    );
    let forged = pb::ParseResult {
        root: Some(root("h-forged")),
        ..upload("j")
    };
    assert!(matches!(
        core.upload(forged, ts(NOW)).await.unwrap_err(),
        CoreError::BadMessage { .. }
    ));
    // Its own reported code, again (a retry whose acknowledgement was lost): taken.
    core.upload(upload("j"), ts(NOW)).await.unwrap();
}

#[tokio::test]
async fn tasks_go_to_the_worker_with_the_newest_code_until_it_leaves() {
    let mut core = with_dag().await;
    let w1 = core.dispatcher().workers().get("w1").unwrap();
    assert_eq!(w1.version, Some(SchedrVersion::new(1, 0)));
    assert_eq!(w1.roots.get("etl").map(String::as_str), Some("h1"));
    let mut newer = register("w2", "i1", vec![]);
    newer.roots = vec![root("h2")];
    let (_, outgoing) = core.register(&newer, later(60)).await.unwrap();
    let master_message::Message::AssignParse(job) = message(&outgoing[0]) else {
        panic!("expected AssignParse")
    };
    let parsed = pb::ParseResult {
        worker_id: "w2".to_owned(),
        root: Some(root("h2")),
        ..upload(&job.parse_job_id)
    };
    core.upload(parsed, later(60)).await.unwrap();
    trigger(&mut core).await;
    let out = core.tick(later(60)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    assert_eq!(
        (
            out[0].worker_id.as_str(),
            assign.expected_code_hash.as_str()
        ),
        ("w2", "h2")
    );
    // w2 leaves (its attempt is lost, no retries left): the next run's task goes to w1, on h1.
    let bye = worker_message::Message::Deregister(pb::Deregister {});
    core.handle_in_round(&WorkerId::new("w2"), bye, later(61))
        .await
        .unwrap();
    trigger(&mut core).await;
    let out = core.tick(later(62)).await.unwrap();
    let master_message::Message::AssignTask(assign) = message(&out[0]) else {
        panic!("expected AssignTask, got {out:?}")
    };
    assert_eq!(
        (
            out[0].worker_id.as_str(),
            assign.expected_code_hash.as_str()
        ),
        ("w1", "h1")
    );
}

#[tokio::test]
async fn a_worker_saying_it_drains_hands_its_parse_jobs_over() {
    let mut core = core().await;
    core.register(&register("w1", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    core.register(&register("w2", "i1", vec![]), ts(NOW))
        .await
        .unwrap();
    let draining = worker_message::Message::Draining(pb::Draining {});
    let out = core
        .handle_in_round(&WorkerId::new("w1"), draining, ts(NOW))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&out[0]) else {
        panic!("expected AssignParse, got {out:?}")
    };
    assert_eq!(out[0].worker_id, "w2");
    assert_eq!(job.root.as_ref().unwrap().content_hash, "h1");
}

#[tokio::test]
async fn a_code_switch_rolled_back_is_recorded_when_the_worker_reports_it_again() {
    // B91: discovery kept a rolled-back switch in memory, so the retry (the worker registering
    // again) recorded nothing, and a restarted master undid the switch.
    let mut core = with_dag().await;
    let switch = |hash: &str| {
        worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged {
            root: Some(root(hash)),
        })
    };
    let out = core
        .handle_in_round(&WorkerId::new("w1"), switch("h2"), later(1))
        .await
        .unwrap();
    let master_message::Message::AssignParse(job) = message(&out[0]) else {
        panic!("expected AssignParse, got {out:?}")
    };
    let mut parsed = upload(&job.parse_job_id);
    parsed.root = Some(root("h2"));
    core.upload(parsed, later(2)).await.unwrap();
    // A revert to h1, whose second write (h1 current again) fails: rolled back whole.
    core.db.fail_write(2);
    core.handle_in_round(&WorkerId::new("w1"), switch("h1"), later(3))
        .await
        .unwrap_err();
    // Its link drops; it registers again, at h1.
    core.disconnected(&WorkerId::new("w1"), later(4))
        .await
        .unwrap();
    core.register(&register("w1", "i1", vec![]), later(5))
        .await
        .unwrap();
    let switches = core.db.root_hash_switches("etl").await.unwrap();
    assert!(switches["h1"] > switches["h2"], "{switches:?}");
}

/// Decisions 303 and 304: the script roots a DAG root's current parse asked about go to the
/// live workers once, and to a worker registering in `Registered`; a worker withdrawing the
/// root no longer has it.
#[tokio::test]
async fn the_script_roots_a_dag_root_uses_go_to_the_workers_and_a_root_can_be_withdrawn() {
    let mut file = dag_file();
    file.script_roots = vec!["jobs".to_owned()];
    let mut core = with_dag_of(&file).await;
    let uses_sent = |out: &[Outgoing]| -> Vec<(WorkerId, Vec<pb::RootUses>)> {
        out.iter()
            .filter_map(|o| match message(o) {
                master_message::Message::ScriptUses(uses) => {
                    Some((o.worker_id.clone(), uses.roots.clone()))
                }
                _ => None,
            })
            .collect()
    };
    let expected = vec![pb::RootUses {
        root: "etl".to_owned(),
        script_roots: vec!["jobs".to_owned()],
    }];
    let out = core.tick(later(1)).await.unwrap();
    assert_eq!(uses_sent(&out), [(WorkerId::new("w1"), expected.clone())]);
    assert_eq!(uses_sent(&core.tick(later(2)).await.unwrap()), []);
    let (registered, _) = core
        .register(&register("w2", "i1", vec![]), later(3))
        .await
        .unwrap();
    assert_eq!(registered.script_uses, expected);
    let withdrawn = worker_message::Message::CodeVersionChanged(pb::CodeVersionChanged {
        root: Some(root("")),
    });
    core.handle_in_round(&WorkerId::new("w1"), withdrawn, later(4))
        .await
        .unwrap();
    let w1 = core.dispatcher().workers().get("w1").unwrap();
    assert_eq!(w1.roots.get("etl"), None);
    assert_eq!(
        core.dispatcher()
            .workers()
            .get("w2")
            .unwrap()
            .roots
            .get("etl")
            .map(String::as_str),
        Some("h1")
    );
}

#[tokio::test]
async fn a_script_root_no_worker_has_stops_withdrawing_its_dag_roots_after_the_grace() {
    // A typo (`typo`) that no worker has: after the grace, workers no longer fold it, so the
    // DAG root stays reported and a fix to it is parsed (303, the user's refinement).
    let mut file = dag_file();
    file.script_roots = vec!["jobs".to_owned(), "typo".to_owned()];
    let mut core = with_dag_of(&file).await;
    core.settings.script_root_grace = Duration::from_mins(1);
    let mut w2 = register("w2", "i1", vec![]);
    w2.roots.push(pb::RootHash {
        kind: pb::RootKind::Script.into(),
        root: "jobs".to_owned(),
        content_hash: "s1".to_owned(),
    });
    let (registered, _) = core.register(&w2, later(30)).await.unwrap();
    let uses = |roots: &[&str]| {
        vec![pb::RootUses {
            root: "etl".to_owned(),
            script_roots: roots.iter().map(|r| (*r).to_owned()).collect(),
        }]
    };
    // Within the grace from the master's start, a root not reported yet still counts.
    assert_eq!(registered.script_uses, uses(&["jobs", "typo"]));
    let sent = |out: &[Outgoing]| -> Vec<Vec<pb::RootUses>> {
        out.iter()
            .filter_map(|o| match message(o) {
                master_message::Message::ScriptUses(uses) => Some(uses.roots.clone()),
                _ => None,
            })
            .collect()
    };
    core.tick(later(31)).await.unwrap();
    // After it, `typo` is left out; `jobs`, reported by `w2`, stays.
    let out = core.tick(later(61)).await.unwrap();
    assert_eq!(sent(&out), [uses(&["jobs"]), uses(&["jobs"])]);
    // `w2` is lost (its lease ends at the tick of 123 s): `jobs` too counts as absent once
    // the grace has passed since it was last reported, not before.
    core.disconnected(&WorkerId::new("w2"), later(62))
        .await
        .unwrap();
    core.tick(later(123)).await.unwrap();
    assert!(!core.connections.contains_key("w2"));
    let effective = |core: &mut MasterCore, t| root_uses(&core.script_uses_at(later(t)));
    assert_eq!(effective(&mut core, 180), uses(&["jobs"]));
    assert_eq!(effective(&mut core, 184), []);
}
