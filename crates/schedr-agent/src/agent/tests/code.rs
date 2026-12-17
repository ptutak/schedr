//! Tests of code: hashes, roots and parses.

use pretty_assertions::assert_eq;
use schedr_model::WorkId;

use super::*;

#[tokio::test]
async fn a_new_file_gives_a_new_hash_and_a_new_parse() {
    let world = world().await;
    let db = world.db.clone();
    eventually(&world, "the DAGs to be parsed", || {
        let db = db.clone();
        async move { dag_ids(&db).await.len() == 2 }
    })
    .await;
    std::fs::write(world.root.join("load.py"), "").unwrap();
    eventually(&world, "the new DAG", || {
        let db = db.clone();
        async move { dag_ids(&db).await == ["load", "sync", "wait"] }
    })
    .await;
    assert_eq!(world.fake.parsed.lock().unwrap().len(), 2);
    shut_down(world).await;
}

#[tokio::test]
async fn a_dag_file_missing_from_the_expected_code_fails_the_attempt_at_once() {
    // The content hash depends only on the root's files: a copy of the root has the same.
    let copy = TempDir::new().unwrap();
    std::fs::write(copy.path().join("sync.py"), "").unwrap();
    let code = TempDir::new().unwrap();
    let mut watcher = RootWatcher::new(copy.path(), code.path(), Duration::ZERO);
    let hash = loop {
        watcher.poll(Instant::now()).unwrap();
        if let Some(hash) = watcher.hash() {
            break hash.to_owned();
        }
    };
    let python = task_json(&json!({"kind": "python"}));
    let mut gone = assign("a1", &python, "gone.py", false);
    if let Some(master_message::Message::AssignTask(a)) = gone.message.as_mut() {
        a.expected_code_hash = hash;
    }
    let done = |m: &[pb::WorkerMessage]| kinds(m).len() >= 3;
    let (seen, _) = against_script(2, Start::With(vec![]), vec![gone], done).await;
    assert_eq!(kinds(&seen), ["register", "started", "finished: failed"]);
    let finished = seen
        .iter()
        .find_map(|m| match m.message.as_ref()? {
            worker_message::Message::Finished(f) => Some(f),
            _ => None,
        })
        .unwrap();
    assert_eq!(finished.error_kind, DAG_FILE_MISSING);
}

/// Code churn (stress scenario 8): a root's code moves on while its parse runs; that parse is
/// of code the worker no longer has, so it is stopped, not left to run to its end (with code
/// changing every few seconds, the parses of every version piled up, starving the newest one's,
/// and tasks waited for the newest code without end).
#[tokio::test]
async fn a_parse_of_code_the_root_moved_on_from_is_stopped() {
    use std::sync::atomic::Ordering::SeqCst;
    let master = Scripted {
        parse_registered: true,
        ..Scripted::default()
    };
    let fake = Fake {
        hold_parses: true,
        ..Fake::default()
    };
    let (held, stopped) = (
        Arc::clone(&fake.parses_held),
        Arc::clone(&fake.parses_stopped),
    );
    let root = Arc::new(Mutex::new(None::<PathBuf>));
    let root_in = Arc::clone(&root);
    let changed = std::sync::atomic::AtomicBool::new(false);
    let (seen_held, seen_stopped) = (Arc::clone(&held), Arc::clone(&stopped));
    let (seen, _) = against_master(
        1,
        Start::With(vec![]),
        master,
        move |sent| {
            // Its parse running: the code changes.
            if seen_held.load(SeqCst) == 1 && !changed.swap(true, SeqCst) {
                let root = root.lock().unwrap().clone().unwrap();
                std::fs::write(root.join("new.py"), "").unwrap();
            }
            let reported = sent.iter().any(|m| {
                matches!(
                    m.message,
                    Some(worker_message::Message::CodeVersionChanged(_))
                )
            });
            // Given time to stop it once the change is reported.
            reported && seen_stopped.load(SeqCst) == 1
        },
        move |agent| {
            *root_in.lock().unwrap() = Some(agent.settings.setup.roots["etl"].clone());
            agent.executor = fake;
        },
    )
    .await;
    assert_eq!(stopped.load(SeqCst), 1, "the old code's parse stopped");
    let warnings: Vec<_> = seen
        .iter()
        .filter_map(|m| match &m.message {
            Some(worker_message::Message::Warnings(w)) if !w.warnings.is_empty() => Some(w.clone()),
            _ => None,
        })
        .collect();
    assert!(warnings.is_empty(), "stopped quietly: {warnings:?}");
}

/// B235: the master gives a worker connecting again the parse jobs it held; one still running
/// answers, rather than a second parse of the same code.
#[tokio::test]
async fn a_parse_job_sent_again_while_it_runs_is_parsed_once() {
    let master = Scripted {
        parse_registered: true,
        parse_twice: true,
        ..Scripted::default()
    };
    let uploads = Arc::clone(&master.uploads);
    let seen = Arc::clone(&master.uploads);
    let since = Arc::new(Mutex::new(None::<Instant>));
    against_master(
        1,
        Start::With(vec![]),
        master,
        // A second parse would upload well within a second of the first.
        move |_| {
            if seen.lock().unwrap().is_empty() {
                return false;
            }
            let mut since = since.lock().unwrap();
            since.get_or_insert_with(Instant::now).elapsed() > Duration::from_secs(1)
        },
        |_| {},
    )
    .await;
    assert_eq!(uploads.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_parsed_file_past_the_masters_limit_is_uploaded_as_its_import_error() {
    let registered = to_worker(master_message::Message::Registered(pb::Registered {
        drained: false,
        script_uses: Vec::new(),
        max_message_size: 1,
        timing: None,
        decisions: vec![],
    }));
    let master = Scripted {
        script: vec![registered],
        parse_registered: true,
        ..Scripted::default()
    };
    let uploads = Arc::clone(&master.uploads);
    let seen = Arc::clone(&master.uploads);
    against_master(
        1,
        Start::With(vec![]),
        master,
        move |_| !seen.lock().unwrap().is_empty(),
        |_| {},
    )
    .await;
    let uploaded = uploads.lock().unwrap().clone();
    let file = &uploaded[0].files[0];
    assert_eq!(file.path, "sync.py");
    assert_eq!(file.dag_json, Vec::<Vec<u8>>::new());
    let error = file.import_error.as_ref().expect("an import error");
    assert_eq!(error.exception, "ParseResultTooLarge");
    assert!(
        error.message.ends_with(
            "more than the master accepts (1 bytes, [grpc] max_message_size): raise the \
             setting, or split the file"
        ),
        "{}",
        error.message
    );
}

#[tokio::test]
async fn parses_and_tasks_import_the_copy_of_the_code_hashed() {
    // B58 (decision 102): the agent's own copy of the hashed code, not the root's link (nor
    // the checkout behind it, which git-sync may delete or move on from).
    let world = world_in(git_sync_root).await;
    let checkout = world.root.canonicalize().unwrap();
    eventually(&world, "the DAGs", || async {
        dag_ids(&world.db).await == ["sync", "wait"]
    })
    .await;
    // git-sync deletes the checkout the hash is of: the code is in the copy.
    std::fs::remove_dir_all(&checkout).unwrap();
    trigger(&world.db, "sync").await;
    eventually(&world, "the run", || async {
        run_state(&world.db, "sync").await == Some(RunState::Success)
    })
    .await;
    let dirs = world.fake.dirs.lock().unwrap().clone();
    assert!(dirs.len() >= 2, "a parse and a task: {dirs:?}");
    let code = world.root.parent().unwrap().join("code");
    assert!(
        dirs.iter().all(|d| d == &dirs[0] && d.starts_with(&code)),
        "{dirs:?}"
    );
    assert!(dirs[0].join("sync.py").is_file());
    shut_down(world).await;
}

#[tokio::test]
async fn an_old_copy_of_the_code_goes_once_nothing_runs_from_it() {
    let world = world().await;
    eventually(&world, "the DAGs", || async {
        dag_ids(&world.db).await == ["sync", "wait"]
    })
    .await;
    let store = world
        .root
        .parent()
        .unwrap()
        .join("code")
        .join(code_folder("etl"));
    let copies = || {
        let mut names: Vec<String> = std::fs::read_dir(&store)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    };
    let first = copies();
    assert_eq!(first.len(), 1, "{first:?}");
    // A task running from the first copy keeps it while the root changes.
    trigger(&world.db, "wait").await;
    eventually(&world, "the task running", || async {
        world.fake.dirs.lock().unwrap().len() >= 2
    })
    .await;
    std::fs::write(world.root.join("new.py"), "").unwrap();
    eventually(&world, "the new code", || async { copies().len() == 2 }).await;
    assert!(copies().contains(&first[0]));
    // Once the task ends, only the new copy is left.
    let run = world
        .db
        .dag_runs(&DagId::new("wait").unwrap(), None, 1)
        .await
        .unwrap();
    let cancel = Command::CancelRun {
        run_id: run[0].id.clone(),
    };
    world
        .db
        .insert_command(&cancel, "anna", jiff::Timestamp::now())
        .await
        .unwrap();
    eventually(&world, "the old copy removed", || async {
        let left = copies();
        left.len() == 1 && left[0] != first[0]
    })
    .await;
    shut_down(world).await;
}

#[tokio::test]
async fn a_cleanup_whose_code_copy_is_gone_fails() {
    let attempt = attempt_with_cleanup("exit 0", "echo cleanup >> $OUT", 0);
    let (executor, mut spec, _plan, dir) = attempt;
    spec.code_dir = Some(dir.path().join("gone"));
    let ended = pb::Finished {
        attempt_id: String::from(spec.attempt_id.clone()),
        status: pb::AttemptStatus::Success.into(),
        ..pb::Finished::default()
    };
    let finished = executor
        .cleanup(spec, ended, Vec::new(), Arc::new(|_, _| {}))
        .await;
    let cleanup = finished.cleanup.unwrap();
    assert_eq!(cleanup.status, i32::from(pb::CleanupStatus::Failed));
    assert_eq!(cleanup.tries, 0);
    assert!(!dir.path().join("out").exists());
}

#[test]
fn a_folded_hash_marks_its_kind_and_moves_with_what_it_folds_in() {
    let content = "sha256:abc";
    let script = fold_hash("script", content, &[]);
    assert!(
        script.starts_with("sha256:") && script.len() == 7 + 64,
        "{script}"
    );
    assert_ne!(script, content);
    assert_ne!(script, fold_hash("dag", content, &[]));
    let used = |hash: &str| vec![("jobs".to_owned(), hash.to_owned())];
    assert_eq!(
        fold_hash("dag", content, &used("h1")),
        fold_hash("dag", content, &used("h1"))
    );
    assert_ne!(
        fold_hash("dag", content, &used("h1")),
        fold_hash("dag", content, &used("h2"))
    );
}

/// B167 and decisions 301, 303, 304: a script root holding the same files as a DAG root
/// reports another hash; a DAG root using it reports its hash folded in once the master says
/// so, and is withdrawn when it uses a script root this worker lacks.
#[tokio::test]
async fn a_dag_roots_hash_folds_in_the_script_roots_it_uses_and_one_lacking_withdraws_it() {
    let uses = |roots: &[(&str, &[&str])]| -> Vec<pb::RootUses> {
        roots
            .iter()
            .map(|(root, used)| pb::RootUses {
                root: (*root).to_owned(),
                script_roots: used.iter().map(|s| (*s).to_owned()).collect(),
            })
            .collect()
    };
    let registered = to_worker(master_message::Message::Registered(pb::Registered {
        drained: false,
        script_uses: uses(&[("etl", &["jobs"])]),
        ..pb::Registered::default()
    }));
    let lacking = to_worker(master_message::Message::ScriptUses(pb::ScriptUses {
        roots: uses(&[("etl", &["jobs", "elsewhere"])]),
    }));
    let scripts = TempDir::new().unwrap();
    let (seen, _) = against_script_with(
        1,
        Start::With(vec![]),
        vec![registered, lacking],
        |m| root_reports(m).len() >= 3,
        |agent| {
            // The same files as the DAG root `etl` (one empty `sync.py`).
            std::fs::write(scripts.path().join("sync.py"), "").unwrap();
            let store = agent.settings.code_dir.join("jobs");
            agent
                .settings
                .setup
                .script_roots
                .insert("jobs".to_owned(), scripts.path().into());
            agent.watchers.insert(
                "jobs".to_owned(),
                RootWatcher::new(scripts.path(), store, Duration::ZERO),
            );
        },
    )
    .await;
    let reports = root_reports(&seen);
    let first: BTreeMap<String, String> = reports[0].iter().cloned().collect();
    let (dag, script) = (&first["etl"], &first["jobs"]);
    assert_ne!(
        dag, script,
        "the same files as a DAG root and as a script root (B167)"
    );
    assert_eq!(*script, fold_hash("script", dag, &[]));
    let folded = fold_hash("dag", dag, &[("jobs".to_owned(), script.clone())]);
    assert_eq!(reports[1], [("etl".to_owned(), folded)]);
    assert_eq!(
        reports[2],
        [("etl".to_owned(), String::new())],
        "withdrawn (303)"
    );
}

#[tokio::test]
async fn a_task_imports_another_dag_roots_library_from_its_copy() {
    let python = task_json(&json!({"kind": "python"}));
    let libs = TempDir::new().unwrap();
    std::fs::write(libs.path().join("helpers.py"), "").unwrap();
    let configured = libs.path().to_string_lossy().into_owned();
    let sys_paths = Arc::new(Mutex::new(Vec::new()));
    let seen_paths = Arc::clone(&sys_paths);
    let (_, _) = against_script_with(
        1,
        Start::With(vec![]),
        vec![assign("a1", &python, "sync.py", false)],
        |m| kinds(m).iter().any(|k| k.starts_with("finished")),
        |agent| {
            agent.executor.sys_paths = seen_paths;
            let store = agent.settings.code_dir.join(code_folder("libs"));
            agent
                .settings
                .setup
                .roots
                .insert("libs".to_owned(), libs.path().into());
            agent.watchers.insert(
                "libs".to_owned(),
                RootWatcher::new(libs.path(), store, Duration::ZERO),
            );
        },
    )
    .await;
    let paths = sys_paths.lock().unwrap().clone();
    let libs_entry = paths[0]
        .iter()
        .find(|p| Path::new(p).join("helpers.py").is_file() && **p != configured);
    assert!(
        libs_entry.is_some_and(|p| p.contains("code")),
        "the copy of `libs`, not its configured path: {paths:?}"
    );
}

#[tokio::test]
async fn a_recovered_cleanup_imports_the_other_roots_from_the_copies_its_task_used() {
    let start = Start::Kept(vec![("old-1", JournalRecord::Running(None))]);
    let script = vec![decided("old-1", pb::AttemptDecision::Continue)];
    let done = |m: &[pb::WorkerMessage]| kinds(m).contains(&"finished: failed");
    let libs = TempDir::new().unwrap();
    std::fs::write(libs.path().join("helpers.py"), "VERSION = 2\n").unwrap();
    let copies = Arc::new(Mutex::new(Vec::new()));
    let seen_copies = Arc::clone(&copies);
    let old = Arc::new(Mutex::new(PathBuf::new()));
    let old_dir = Arc::clone(&old);
    against_script_with(2, start, script, done, |agent| {
        agent.executor.cleanup_copies = seen_copies;
        // `libs` moved on since the task ran: its copy then is an old one, the task's own.
        let store = agent.settings.code_dir.join(code_folder("libs"));
        let then = store.join("sha256-then");
        std::fs::create_dir_all(&then).unwrap();
        std::fs::write(then.join("helpers.py"), "VERSION = 1\n").unwrap();
        agent
            .settings
            .setup
            .roots
            .insert("libs".to_owned(), libs.path().into());
        agent.watchers.insert(
            "libs".to_owned(),
            RootWatcher::new(libs.path(), store, Duration::ZERO),
        );
        let mut kept = agent.journal.kept(&WorkId::new("old-1")).unwrap().unwrap();
        kept.root_copies = [("libs".to_owned(), then.clone())].into();
        // Its script root's copy comes back too, or its cleanup would run newer code.
        kept.script_dir = Some(then.join("scripts"));
        std::fs::create_dir_all(then.join("scripts")).unwrap();
        agent.journal.keep(&WorkId::new("old-1"), &kept).unwrap();
        *old_dir.lock().unwrap() = then;
    })
    .await;
    let then = old.lock().unwrap().clone();
    assert_eq!(
        *copies.lock().unwrap(),
        [vec![(then.clone(), true), (then.join("scripts"), true)]]
    );
}
