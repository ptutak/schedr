//! Tests of how an attempt runs: its process, cleanup, secrets, connections and result.

use pretty_assertions::assert_eq;
use schedr_model::WorkId;
use schedr_model::WorkerId;

use super::*;

#[tokio::test]
async fn a_cancel_reaches_the_running_attempt() {
    let world = world().await;
    let db = world.db.clone();
    eventually(&world, "the DAGs to be parsed", || {
        let db = db.clone();
        async move { dag_ids(&db).await.len() == 2 }
    })
    .await;
    trigger(&db, "wait").await;
    eventually(&world, "the attempt to start", || {
        let db = db.clone();
        async move {
            !db.open_attempts(Some(&WorkerId::new("w1")))
                .await
                .unwrap()
                .is_empty()
        }
    })
    .await;
    let runs = db
        .dag_runs(&DagId::new("wait").unwrap(), None, 1)
        .await
        .unwrap();
    let cancel = Command::CancelRun {
        run_id: runs[0].id.clone(),
    };
    db.insert_command(&cancel, "anna", jiff::Timestamp::now())
        .await
        .unwrap();
    eventually(&world, "the run to be cancelled", || {
        let db = db.clone();
        async move { run_state(&db, "wait").await == Some(RunState::Cancelled) }
    })
    .await;
    shut_down(world).await;
}

#[tokio::test]
async fn a_forked_attempt_sends_started_again_with_its_method() {
    let timing = to_worker(master_message::Message::Registered(pb::Registered {
        drained: false,
        script_uses: Vec::new(),
        max_message_size: 0,
        timing: Some(pb::Timing {
            heartbeat_interval_ms: 20,
            lease_timeout_ms: 60_000,
            cancel_grace_ms: 1000,
        }),
        decisions: vec![],
    }));
    let mut forked =
        task_json(&json!({"kind": "command", "command": {"argv": [[{"text": "true"}]]}}));
    forked["id"] = json!("forked");
    let script = vec![timing, assign("a1", &forked, "sync.py", false)];
    let done = |m: &[pb::WorkerMessage]| kinds(m).len() >= 4;
    let (seen, _) = against_script(2, Start::With(vec![]), script, done).await;
    assert_eq!(
        kinds(&seen),
        ["register", "started", "started", "finished: success"]
    );
    let methods: Vec<_> = seen
        .iter()
        .filter_map(|m| match m.message.as_ref()? {
            worker_message::Message::Started(s) => Some(s.start_method),
            _ => None,
        })
        .collect();
    assert_eq!(
        methods,
        [
            i32::from(pb::StartMethod::Spawn),
            i32::from(pb::StartMethod::Fork)
        ]
    );
}

#[tokio::test]
async fn a_moved_cleanup_given_while_cleaning_its_rest_is_refused() {
    // Codex's review of B169: ignored, the whole cleanup waited on a worker cleaning only the
    // handles the master didn't have, whose result then counted as the whole.
    let python = task_json(&json!({"kind": "python", "cleanup": {"run": "python"}}));
    let master_message::Message::AssignTask(mut whole) =
        assign("a1", &python, "sync.py", false).message.unwrap()
    else {
        unreachable!()
    };
    whole.cleanup_only = Some(pb::CleanupOnly::default());
    // Under its hold's own ID, as the master sends it (decision 535; agy's sixth review of B304:
    // compared by ID, the check never matched).
    whole.attempt_id = "a1_1".to_owned();
    let script = vec![to_worker(master_message::Message::AssignTask(whole))];
    let (seen, _) = against_script_with(
        2,
        Start::With(vec![]),
        script,
        |m| kinds(m).len() >= 2,
        |agent| {
            agent.rest_cleaning.insert(WorkId::new("a1"));
        },
    )
    .await;
    assert_eq!(kinds(&seen), ["register", "rejected: no slot"]);
}

#[test]
fn with_memory_adds_the_peak_and_says_why_a_task_was_killed() {
    let mut killed = pb::Finished {
        attempt_id: "a1".to_owned(),
        status: pb::AttemptStatus::OomKilled.into(),
        ..pb::Finished::default()
    };
    let seen = crate::memory::MemorySeen {
        peak: 130 << 20,
        last: 130 << 20,
        over: Some(130 << 20),
    };
    with_memory(&mut killed, seen, Some(100 << 20));
    assert_eq!(killed.peak_memory_bytes, 130 << 20);
    let summary: serde_json::Value = serde_json::from_slice(&killed.error_summary_json).unwrap();
    assert_eq!(summary["exception"], MEMORY_EXCEPTION);
    assert_eq!(
        summary["message"],
        "exceeded memory budget 100 MiB (130 MiB used)"
    );

    let mut fine = pb::Finished {
        status: pb::AttemptStatus::Success.into(),
        ..pb::Finished::default()
    };
    with_memory(
        &mut fine,
        crate::memory::MemorySeen {
            peak: 5 << 20,
            last: 5 << 20,
            over: None,
        },
        Some(100 << 20),
    );
    assert_eq!(fine.peak_memory_bytes, 5 << 20);
    assert_eq!(fine.error_summary_json, Vec::<u8>::new());
}

/// What a heartbeat reads from a real executor: its services, watcher hosts and memory, and
/// the code its watchers move to (B364: only an attempt's run that happened to heartbeat or
/// see its code change read them).
#[test]
fn a_process_executor_tells_its_services_watchers_and_memory() {
    let (mut executor, _spec, _plan, dir) = attempt_with_cleanup("true", "true", 0);
    // Each answer differs from the `Executor` trait's default (agy's review of R1.5.2d0).
    let (services, drained) = crate::service::Services::counted("dummy", 2, 4096);
    executor.services = services;
    executor.forks = Some(crate::fork::ForkServers::counted(16384));
    let code = vec![dir.path().join("etl/abc").display().to_string()];
    let mut moved = executor.watchers.hosting(&code);
    let _counted = executor.running_memory.watch(
        schedr_model::usage::TaskMemory {
            attempt_id: "a1".to_owned(),
            dag_id: "etl".to_owned(),
            run_id: "r1".to_owned(),
            task_id: "load".to_owned(),
            map_index: None,
            bytes: 0,
        },
        Arc::new(std::sync::Mutex::new(MemorySeen {
            last: 8192,
            ..Default::default()
        })),
    );
    executor.code_changed(BTreeMap::from([(
        "etl".to_owned(),
        dir.path().join("etl/def"),
    )]));
    assert!(moved.has_changed().unwrap(), "the hosts' code moves");
    assert_eq!(
        *moved.borrow_and_update(),
        BTreeMap::from([("etl".to_owned(), dir.path().join("etl/def"))])
    );
    assert_eq!(executor.code_in_use(), ["abc"]);
    assert_eq!(executor.service_readies(), [("dummy".to_owned(), 2)]);
    assert_eq!(executor.services_memory(), 4096);
    executor.maintenance_drained(true);
    assert!(*drained.borrow(), "each service told");
    let hosts: Vec<(String, u64)> = executor
        .watcher_hosts()
        .iter()
        .map(|h| (h.code.clone(), h.hosts_lost))
        .collect();
    assert_eq!(hosts, [("abc".to_owned(), 1)]);
    let (forks, tasks) = executor.memory_parts();
    assert_eq!(forks, 16384);
    assert_eq!(
        tasks
            .iter()
            .map(|t| (t.attempt_id.as_str(), t.bytes))
            .collect::<Vec<_>>(),
        [("a1", 8192)]
    );
}

#[test]
fn a_missing_proc_is_warned_once_and_other_identity_errors_every_time() {
    let said = AtomicBool::new(false);
    assert_eq!(
        identity_warning(false, &said),
        Some(IdentityWarning::NoProc)
    );
    assert_eq!(
        identity_warning(false, &said),
        None,
        "said once per process"
    );
    assert!(said.load(Ordering::Relaxed));

    // A present `/proc` is some other failure (the process has gone, or the stat line
    // doesn't parse). It warns every time and doesn't consume the once-warning.
    let said = AtomicBool::new(false);
    assert_eq!(
        identity_warning(true, &said),
        Some(IdentityWarning::ThisTask)
    );
    assert_eq!(
        identity_warning(true, &said),
        Some(IdentityWarning::ThisTask)
    );
    assert!(!said.load(Ordering::Relaxed));
    assert_eq!(
        identity_warning(false, &said),
        Some(IdentityWarning::NoProc)
    );
    assert_eq!(
        NO_PROC_WARNING,
        "no /proc: orphaned tasks aren't stopped after a crash"
    );
}

#[tokio::test]
async fn an_ended_attempt_is_masked_and_takes_a_failed_reads_kind() {
    use crate::secrets::{AttemptSecrets, MemoryStorage, SecretStores};
    use schedr_model::{SecretDecl, SecretName};
    let password = SecretName {
        storage: None,
        path: "etl/db".into(),
        key: Some("password".into()),
        default: None,
    };
    let stores = Arc::new(SecretStores::for_test(MemoryStorage::new([(
        password.clone(),
        "hunter22".to_owned(),
    )])));
    let declared = vec![SecretDecl::Secret(password.clone())];
    let secrets = AttemptSecrets::fetch(stores, std::slice::from_ref(&password), declared)
        .await
        .unwrap();
    let mut finished = pb::Finished {
        status: pb::AttemptStatus::Success.into(),
        output_json: br#"{"dsn": "u:hunter22@h"}"#.to_vec(),
        ..pb::Finished::default()
    };
    // A read refused, then the task succeeded anyway: no kind (decision 168).
    let undeclared = SecretName {
        key: Some("user".into()),
        ..password.clone()
    };
    assert!(secrets.read(&undeclared).await.is_err());
    super::ended_with_secrets(&mut finished, &secrets, true);
    assert_eq!(finished.output_json, br#"{"dsn":"u:****@h"}"#);
    assert_eq!(finished.error_kind, "");
    finished.status = pb::AttemptStatus::Failed.into();
    super::ended_with_secrets(&mut finished, &secrets, false);
    assert_eq!(finished.error_kind, "secret_denied");
    // A kind of its own is kept.
    "timeout".clone_into(&mut finished.error_kind);
    super::ended_with_secrets(&mut finished, &secrets, false);
    assert_eq!(finished.error_kind, "timeout");
    assert!(
        super::masked_lines(&secrets).contains("`secrets['etl/db']['password']` was masked once")
    );
}

#[tokio::test]
async fn the_masking_note_masks_a_value_it_would_repeat() {
    // From Grok's security review of M4.6b: a value that is a word of the note, or its own
    // path or key, was written in the clear by the note itself.
    use crate::secrets::{AttemptSecrets, MemoryStorage, SecretStores};
    use schedr_model::{SecretDecl, SecretName};
    let word = SecretName {
        storage: None,
        path: "etl/db".into(),
        key: Some("k".into()),
        default: None,
    };
    let stores = Arc::new(SecretStores::for_test(MemoryStorage::new([(
        word.clone(),
        "masked".to_owned(),
    )])));
    let declared = vec![SecretDecl::Secret(word.clone())];
    let secrets = AttemptSecrets::fetch(stores, std::slice::from_ref(&word), declared)
        .await
        .unwrap();
    assert_eq!(secrets.mask.mask_text("x masked"), "x ****");
    let note = super::masked_lines(&secrets);
    assert!(
        note.contains("`secrets['etl/db']['k']` was **** once"),
        "{note}"
    );
    assert!(!note.contains("masked"), "{note}");
}

#[tokio::test]
async fn a_cancel_or_the_timeout_ends_an_attempt_waiting_for_its_secrets() {
    for (timeout_ms, cancel, status) in [
        (json!(null), true, pb::AttemptStatus::Cancelled),
        (json!(200), false, pb::AttemptStatus::TimedOut),
    ] {
        let (executor, spec, plan, _dir) =
            command_needing_secret(Arc::new(Hanging), &timeout_ms, &["true"]);
        let (sender, stops) = Stops::new();
        if cancel {
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                let _ = sender.send(StopReason::Cancelled);
            });
        }
        let started = std::time::Instant::now();
        let finished = executor
            .run(spec, plan, stops, Arc::new(|_, _| {}), Box::new(|_| {}))
            .await;
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(finished.status, i32::from(status), "{finished:?}");
    }
}

#[tokio::test]
async fn the_timeout_covers_the_secret_read_and_the_command_together() {
    for (timeout_ms, status) in [
        (10_000, pb::AttemptStatus::Success),
        (1_000, pb::AttemptStatus::TimedOut),
    ] {
        let (executor, spec, plan, dir) =
            command_needing_secret(Arc::new(Delayed), &json!(timeout_ms), &["sleep", "0.8"]);
        let connection_dir = dir.path().join("connections/a1");
        let files = connection_dir.clone();
        let (_sender, stops) = Stops::new();
        let finished = executor
            .run(
                spec,
                plan,
                stops,
                Arc::new(move |_, _| assert!(files.join("db/DB/pgpass").is_file())),
                Box::new(|_| {}),
            )
            .await;
        assert_eq!(finished.status, i32::from(status), "{finished:?}");
        assert!(!connection_dir.exists());
    }
}

#[tokio::test]
async fn a_fetch_finishing_with_no_time_left_does_not_start_and_removes_connection_files() {
    let (executor, spec, plan, dir) =
        command_needing_secret(Arc::new(CompletesLate), &json!(1), &["true"]);
    let spawned = Arc::new(AtomicBool::new(false));
    let saw_spawn = Arc::clone(&spawned);
    let (_sender, stops) = Stops::new();
    let finished = executor
        .run(
            spec,
            plan,
            stops,
            Arc::new(move |_, _| saw_spawn.store(true, Ordering::SeqCst)),
            Box::new(|_| {}),
        )
        .await;
    assert_eq!(
        finished.status,
        i32::from(pb::AttemptStatus::TimedOut),
        "{finished:?}"
    );
    assert!(!spawned.load(Ordering::SeqCst));
    // The fetch created connection files in its final poll, and run cleaned them up.
    assert!(dir.path().join("connections").is_dir());
    assert!(!dir.path().join("connections/a1").exists());
}

#[test]
fn the_timeout_covers_a_commands_slow_start() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let (executor, spec, plan, _dir) = command_needing_secret(
            Arc::new(BusiesBlockingThread),
            &json!(500),
            &["sleep", "0.2"],
        );
        let spawned = Arc::new(AtomicBool::new(false));
        let saw_spawn = Arc::clone(&spawned);
        let (_sender, stops) = Stops::new();
        let finished = executor
            .run(
                spec,
                plan,
                stops,
                Arc::new(move |_, _| saw_spawn.store(true, Ordering::SeqCst)),
                Box::new(|_| {}),
            )
            .await;
        assert!(spawned.load(Ordering::SeqCst), "{finished:?}");
        assert_eq!(
            finished.status,
            i32::from(pb::AttemptStatus::TimedOut),
            "{finished:?}"
        );
    });
}

#[tokio::test]
async fn a_command_gets_a_connection_as_variables_and_files_removed_after_it() {
    let (finished, out, dir) = command_with_connection(
        r#"{ printf '%s\n' "$DB_URL" "$DB_PASSWORD" "$KEPT"; cat "$DB_PGPASSFILE";
            stat -c %a "$(dirname "$DB_PGPASSFILE")" "$DB_PGPASSFILE"; } > out"#,
        json!({"KEPT": [{"text": "yes"}]}),
    )
    .await;
    assert_eq!(
        finished.status,
        i32::from(pb::AttemptStatus::Success),
        "{finished:?}"
    );
    assert_eq!(
        out,
        format!(
            "postgresql://etl@db.example.com/etl?sslmode=verify-full&sslrootcert=system&passfile=\
         {}\np:w\nyes\n\
         *:*:*:*:p\\:w\n700\n600\n",
            schedr_model::Encoding::Url.apply(
                &dir.path()
                    .join("connections/a1/db/DB/pgpass")
                    .to_string_lossy()
            )
        )
    );
    assert!(
        !dir.path().join("connections/a1").exists(),
        "the attempt's connection files are left"
    );
}

#[tokio::test]
async fn a_connections_variable_also_in_env_fails_the_attempt() {
    let (finished, out, dir) =
        command_with_connection("echo ran > out", json!({"DB_URL": [{"text": "mine"}]})).await;
    assert_eq!(
        finished.status,
        i32::from(pb::AttemptStatus::Failed),
        "{finished:?}"
    );
    assert_eq!(finished.error_kind, crate::attempt::RENDER_FAILED);
    assert!(
        String::from_utf8_lossy(&finished.error_summary_json)
            .contains("`DB_URL` is in the task's `env=`"),
        "{finished:?}"
    );
    assert_eq!(out, "", "the command ran");
    assert!(!dir.path().join("connections/a1").exists());
}

#[tokio::test]
async fn a_start_sweeps_connection_files_but_those_of_attempts_still_running() {
    let dir = TempDir::new().unwrap();
    for attempt in ["gone", "alive"] {
        std::fs::create_dir_all(dir.path().join(attempt).join("DB")).unwrap();
        std::fs::write(dir.path().join(attempt).join("DB/pgpass"), "pw").unwrap();
    }
    super::sweep_connection_files(
        dir.path(),
        &BTreeSet::from([schedr_model::WorkId::new("alive")]),
    )
    .await;
    assert!(!dir.path().join("gone").exists());
    assert!(dir.path().join("alive/DB/pgpass").exists());
    // No folder yet: nothing to sweep, nothing failing.
    super::sweep_connection_files(&dir.path().join("none"), &BTreeSet::new()).await;
}

#[tokio::test(start_paused = true)]
async fn a_connections_job_waiting_past_its_time_for_its_turn_says_so() {
    let dir = TempDir::new().unwrap();
    let mut agent = offline_agent(dir.path());
    let turn = Arc::clone(&agent.connection_jobs);
    let _other = turn.lock().await;
    let registry = json!({"connections": {"db": {"name": "db", "params": {}}}});
    agent.connection_job(pb::ConnectionJob {
        job_id: "c1/etl".to_owned(),
        root: Some(pb::RootHash {
            kind: pb::RootKind::Dag.into(),
            root: "etl".to_owned(),
            content_hash: "sha256:h".to_owned(),
        }),
        connections_json: serde_json::to_vec(&registry).unwrap(),
        test: None,
    });
    // A check has 30 s, its wait included (the clock paused, so this takes no time).
    for _ in 0..40 {
        if !agent.unsent_answers.is_empty() {
            break;
        }
        agent
            .offline(tokio::time::sleep(Duration::from_secs(1)))
            .await;
    }
    let report: serde_json::Value =
        serde_json::from_slice(&agent.unsent_answers[0].report_json[0]).unwrap();
    assert_eq!(
        report["error"],
        "its time was up during its wait for its turn (one connections job at a time per worker)"
    );
}

#[tokio::test]
async fn a_cleanup_runs_after_a_failed_task_and_leaves_its_result() {
    let attempt = attempt_with_cleanup("echo task >> $OUT; exit 3", "echo cleanup >> $OUT", 0);
    let (_sender, stops) = Stops::new();
    let (finished, ended, out) = run_with_cleanup(attempt, stops).await;
    assert_eq!(out, "task\ncleanup\n");
    assert_eq!(finished.status, i32::from(pb::AttemptStatus::Failed));
    let cleanup = finished.cleanup.unwrap();
    assert_eq!(cleanup.status, i32::from(pb::CleanupStatus::Ok));
    assert_eq!(cleanup.tries, 1);
    let ended = ended.expect("the task's end is reported before its cleanup");
    assert_eq!(ended.status, i32::from(pb::AttemptStatus::Failed));
    assert_eq!(ended.cleanup, None);
}

#[tokio::test]
async fn a_cleanup_behind_its_barrier_runs_once_the_master_says_go() {
    let (attempt, _gate, asked) =
        behind_a_barrier(&[(true, AT_ONCE)], std::time::Duration::from_secs(5));
    let (_sender, stops) = Stops::new();
    let (finished, _, out) = run_with_cleanup(attempt, stops).await;
    assert_eq!(out, "ran\n");
    let cleanup = finished.cleanup.unwrap();
    assert_eq!(cleanup.status, i32::from(pb::CleanupStatus::Ok));
    assert_eq!(cleanup.tries, 1);
    assert_eq!(*asked.lock().unwrap(), [false]);
}

#[tokio::test]
async fn a_cleanup_the_master_says_isnt_this_workers_never_runs_here() {
    let (attempt, _gate, _) =
        behind_a_barrier(&[(false, AT_ONCE)], std::time::Duration::from_secs(5));
    let (_sender, stops) = Stops::new();
    let (finished, _, out) = run_with_cleanup(attempt, stops).await;
    assert_eq!(out, "");
    // Not run here: reported as not needed, as a gate's drop is (the master ignores it).
    let cleanup = finished.cleanup.unwrap();
    assert_eq!(cleanup.status, i32::from(pb::CleanupStatus::NotNeeded));
    assert_eq!(cleanup.tries, 0);
}

#[tokio::test]
async fn a_try_asked_again_runs_on_the_rest_the_master_said_meanwhile() {
    const ANSWERS: [(bool, std::time::Duration); 2] =
        [(true, std::time::Duration::from_secs(5)), (true, AT_ONCE)];
    // Codex's review of B255: a try with no word in time, then `CLEAN_REST` while it waited,
    // then the next try let through: it runs as a rest, asks as one and says so.
    // Each ask waits 1.5 s: the second one's answer, at once, still goes through the stand-in's
    // process, which a loaded make check slowed past 300 ms; the first's comes well after.
    let wait = std::time::Duration::from_millis(1_500);
    let (attempt, gate, asked) = behind_a_barrier(&ANSWERS, wait);
    let resting = rest_once_asked(gate, &asked);
    let (_sender, stops) = Stops::new();
    let (finished, _, out) = run_with_cleanup(attempt, stops).await;
    drop(resting.await.unwrap());
    assert_eq!(out, "ran\n");
    assert_eq!(*asked.lock().unwrap(), [false, true]);
    let cleanup = finished.cleanup.unwrap();
    assert_eq!(
        (cleanup.status, cleanup.rest),
        (i32::from(pb::CleanupStatus::Ok), true)
    );
}

#[tokio::test]
async fn a_retry_after_a_failed_try_runs_on_the_rest_the_master_said_meanwhile() {
    const ANSWERS: [(bool, std::time::Duration); 2] = [
        (true, std::time::Duration::from_millis(200)),
        (true, AT_ONCE),
    ];
    // Codex's review of B255: a try let through and failed, then `CLEAN_REST`: the retry asked
    // as the whole cleanup, was refused, and the rest owed never ran.
    let fails_once = "echo ran >> \"$OUT\"; [ $(wc -l < \"$OUT\") -ge 2 ]";
    let (attempt, gate, asked) =
        behind_a_barrier_running(fails_once, 1, &ANSWERS, std::time::Duration::from_secs(5));
    let resting = rest_once_asked(gate, &asked);
    let (_sender, stops) = Stops::new();
    let (finished, _, out) = run_with_cleanup(attempt, stops).await;
    drop(resting.await.unwrap());
    assert_eq!(out, "ran\nran\n");
    assert_eq!(*asked.lock().unwrap(), [false, true]);
    let cleanup = finished.cleanup.unwrap();
    assert_eq!(
        (cleanup.status, cleanup.tries, cleanup.rest),
        (i32::from(pb::CleanupStatus::Ok), 2, true)
    );
}

#[tokio::test]
async fn a_cleanup_that_cant_wait_at_its_barrier_doesnt_start() {
    // Codex's review of B255: without `schedr task-exec`, it would start unasked.
    let ((mut executor, spec, plan, dir), _gate, asked) =
        behind_a_barrier(&[(true, AT_ONCE)], std::time::Duration::from_secs(5));
    executor.setup.memory.task_exec = None;
    let (_sender, stops) = Stops::new();
    let (finished, _, out) = run_with_cleanup((executor, spec, plan, dir), stops).await;
    assert_eq!(out, "");
    assert!(asked.lock().unwrap().is_empty());
    let cleanup = finished.cleanup.unwrap();
    assert_eq!(
        (cleanup.status, cleanup.error_kind.as_str()),
        (i32::from(pb::CleanupStatus::Failed), START_FAILED)
    );
}

#[tokio::test]
async fn a_late_go_finds_the_cleanup_gone_and_a_moved_one_never_runs_here() {
    // B255: the worker passed the gate, then froze past its lease; the master moved the
    // cleanup meanwhile. The process, waiting at its barrier, gives up on its own clock, so
    // the worker's go, late, starts nothing; asked again, the gate (dropped: moved) ends it.
    // B360: the worker waits as long for the stand-in to reach the barrier, and a Python one
    // took longer than 300 ms to start with every CPU busy: a try that never waited, failed.
    let wait = std::time::Duration::from_millis(1_500);
    let (attempt, gate, asked) = behind_a_barrier(&[(true, LATE)], wait);
    // Moved while the first try waits for its word (once asked, not after a fixed time: on a
    // loaded runner that came before the try or after it).
    let questions = Arc::clone(&asked);
    let closing = tokio::spawn(async move {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while questions.lock().unwrap().is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the first try asks");
        gate.send_replace(super::Gate::Dropped);
    });
    let (_sender, stops) = Stops::new();
    let (finished, _, out) = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        run_with_cleanup(attempt, stops),
    )
    .await
    .expect("the attempt hung");
    closing.await.unwrap();
    // Let the late answer come, to show it starts nothing either.
    tokio::time::sleep(LATE).await;
    assert_eq!(out, "", "the cleanup ran after the master moved it");
    let cleanup = finished.cleanup.unwrap();
    assert_eq!(cleanup.status, i32::from(pb::CleanupStatus::NotNeeded));
    assert_eq!(cleanup.tries, 0);
    // Asked once: the gate, dropped meanwhile, ends it before a second try.
    assert_eq!(*asked.lock().unwrap(), [false]);
}

#[tokio::test]
async fn a_cleanup_without_a_timeout_gets_the_workers() {
    let mut attempt = attempt_with_timed_cleanup("exit 0", "sleep 30", 0, &serde_json::Value::Null);
    attempt.0.setup.timeouts.cleanup = std::time::Duration::from_millis(200);
    let (_sender, stops) = Stops::new();
    let started = std::time::Instant::now();
    let (finished, _, _) = run_with_cleanup(attempt, stops).await;
    assert!(started.elapsed() < std::time::Duration::from_secs(20));
    let cleanup = finished.cleanup.unwrap();
    assert_eq!(cleanup.status, i32::from(pb::CleanupStatus::Failed));
    assert_eq!(cleanup.tries, 1);
}

#[tokio::test]
async fn a_failed_cleanup_is_retried_until_it_succeeds() {
    let attempt = attempt_with_cleanup("true", "echo try >> $OUT; [ $(wc -l < $OUT) -ge 3 ]", 5);
    let (_sender, stops) = Stops::new();
    let (finished, _, out) = run_with_cleanup(attempt, stops).await;
    assert_eq!(out, "try\ntry\ntry\n");
    assert_eq!(finished.status, i32::from(pb::AttemptStatus::Success));
    let cleanup = finished.cleanup.unwrap();
    assert_eq!(cleanup.status, i32::from(pb::CleanupStatus::Ok));
    assert_eq!(cleanup.tries, 3);
    assert_eq!(cleanup.error_kind, "");
}

#[tokio::test]
async fn a_cleanup_out_of_retries_fails_but_the_task_keeps_its_success() {
    let attempt = attempt_with_cleanup("true", "echo try >> $OUT; exit 1", 1);
    let (_sender, stops) = Stops::new();
    let (finished, _, out) = run_with_cleanup(attempt, stops).await;
    assert_eq!(out, "try\ntry\n");
    assert_eq!(finished.status, i32::from(pb::AttemptStatus::Success));
    let cleanup = finished.cleanup.unwrap();
    assert_eq!(cleanup.status, i32::from(pb::CleanupStatus::Failed));
    assert_eq!(cleanup.tries, 2);
}

#[tokio::test]
async fn a_cancel_stops_the_task_but_not_its_cleanup() {
    let attempt = attempt_with_cleanup("sleep 20", "sleep 0.3; echo cleaned >> $OUT", 0);
    let (sender, stops) = Stops::new();
    let cancelling = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let _ = sender.send(StopReason::Cancelled);
        // Kept open past the cleanup: a stop still in force mustn't reach it.
        tokio::time::sleep(Duration::from_secs(2)).await;
        drop(sender);
    });
    let (finished, _, out) = run_with_cleanup(attempt, stops).await;
    cancelling.abort();
    assert_eq!(finished.status, i32::from(pb::AttemptStatus::Cancelled));
    assert_eq!(out, "cleaned\n");
    assert_eq!(
        finished.cleanup.unwrap().status,
        i32::from(pb::CleanupStatus::Ok)
    );
}

#[tokio::test]
async fn an_attempt_that_never_started_needs_no_cleanup() {
    let attempt = attempt_with_cleanup("true", "echo cleaned >> $OUT", 0);
    // Its working directory gone: the process can't be spawned.
    std::fs::remove_dir_all(attempt.3.path().join("etl")).unwrap();
    let (_sender, stops) = Stops::new();
    let (finished, ended, out) = run_with_cleanup(attempt, stops).await;
    assert_eq!(out, "");
    assert_eq!(ended.map(|e| e.status), None);
    assert_eq!(
        finished.cleanup.unwrap().status,
        i32::from(pb::CleanupStatus::NotNeeded)
    );
}

#[tokio::test]
async fn a_cleanup_of_another_kind_never_runs_the_task_again() {
    let (executor, mut spec, plan, dir) = attempt_with_cleanup("echo task >> $OUT", "true", 2);
    spec.task.cleanup.as_mut().unwrap().run = schedr_model::task::CleanupRun::Python;
    let (_sender, stops) = Stops::new();
    let (finished, _, out) = run_with_cleanup((executor, spec, plan, dir), stops).await;
    assert_eq!(out, "task\n");
    let cleanup = finished.cleanup.unwrap();
    assert_eq!(cleanup.status, i32::from(pb::CleanupStatus::Failed));
    assert_eq!(cleanup.error_kind, "invalid_cleanup");
}

#[test]
fn a_large_cleanup_error_gives_way_to_the_tasks_result() {
    let limit = 4 << 20;
    let mut finished = finished_with(2 << 20, 3 << 20);
    fit_result(&mut finished, limit);
    assert_eq!(finished.status, i32::from(pb::AttemptStatus::Success));
    assert_eq!(finished.output_json.len(), 2 << 20);
    let cleanup = finished.cleanup.as_ref().unwrap();
    assert_eq!(cleanup.status, i32::from(pb::CleanupStatus::Failed));
    assert!(prost::Message::encoded_len(&finished) <= limit);
}

#[test]
fn a_result_too_large_by_itself_fails_and_fits_with_its_cleanup_error() {
    let limit = 4 << 20;
    let mut finished = finished_with(5 << 20, 5 << 20);
    fit_result(&mut finished, limit);
    assert_eq!(finished.status, i32::from(pb::AttemptStatus::Failed));
    assert_eq!(finished.error_kind, "output_too_large");
    assert!(prost::Message::encoded_len(&finished) <= limit);
}

#[tokio::test]
async fn a_cleanup_over_the_memory_budget_is_killed_and_fails_alone() {
    let cleanup = r#"python3 -c "
import time
held = b'x' * (400 << 20)
time.sleep(30)
"; echo survived >> $OUT"#;
    let (mut executor, spec, plan, dir) = attempt_with_cleanup("true", cleanup, 0);
    executor.setup.memory = crate::memory::MemoryWatch {
        budget: Some(100 << 20),
        ceiling: None,
        task_exec: None,
        interval: Duration::from_millis(50),
        proc_root: PathBuf::from("/proc"),
    };
    let (_sender, stops) = Stops::new();
    let started = std::time::Instant::now();
    let (finished, _, _) = run_with_cleanup((executor, spec, plan, dir), stops).await;
    assert!(started.elapsed() < Duration::from_secs(4), "not killed");
    assert_eq!(finished.status, i32::from(pb::AttemptStatus::Success));
    let cleanup = finished.cleanup.unwrap();
    assert_eq!(cleanup.status, i32::from(pb::CleanupStatus::Failed));
    let summary = String::from_utf8(cleanup.error_summary_json).unwrap();
    assert!(summary.contains(MEMORY_EXCEPTION), "{summary}");
}

#[tokio::test]
async fn a_kept_movable_cleanup_has_its_gate_and_runs_the_rest_its_told() {
    // Codex's review of B255: restored from the journal it had no gate, so a later
    // `CLEAN_REST` couldn't reach its tries; and the rest's boundary is left to the cleanup,
    // where the handles are skipped once.
    let ended = pb::Finished {
        attempt_id: "old-1".to_owned(),
        status: pb::AttemptStatus::Success.into(),
        ..pb::Finished::default()
    };
    let start = Start::KeptAnywhere(vec![(
        "old-1",
        JournalRecord::Cleaning(ended, Some(NO_PROCESS)),
    )]);
    let mut rest = decided("old-1", pb::AttemptDecision::CleanRest);
    if let Some(master_message::Message::Registered(registered)) = rest.message.as_mut() {
        registered.decisions[0].cleanup_from = 1;
    }
    let done = |m: &[pb::WorkerMessage]| kinds(m).contains(&"finished: success");
    let specs = Arc::new(Mutex::new(Vec::new()));
    let seen_specs = Arc::clone(&specs);
    let cleanups = Arc::new(Mutex::new(Vec::new()));
    let seen_cleanups = Arc::clone(&cleanups);
    against_script_with(2, start, vec![rest], done, |agent| {
        agent.executor.cleanup_specs = seen_specs;
        agent.executor.cleanups = seen_cleanups;
    })
    .await;
    assert_eq!(*specs.lock().unwrap(), [(true, Some(1))]);
    // The handles go whole; the cleanup leaves out the first, once.
    assert_eq!(*cleanups.lock().unwrap(), [vec![one_handle()]]);
}

#[tokio::test]
async fn a_moved_cleanup_runs_alone_with_the_handles_it_came_with() {
    // Decision 243: the task isn't run; the master keeps its result.
    let mut message = assign("a1", &task_with_cleanup(1000), "sync.py", false);
    let Some(master_message::Message::AssignTask(assigned)) = &mut message.message else {
        panic!("expected an assignment")
    };
    assigned.cleanup_only = Some(pb::CleanupOnly {
        handle_json: vec![serde_json::to_vec(&one_handle()).unwrap()],
    });
    let done = |m: &[pb::WorkerMessage]| kinds(m).contains(&"finished: failed");
    let cleanups = Arc::new(Mutex::new(Vec::new()));
    let seen_cleanups = Arc::clone(&cleanups);
    let (seen, _) = against_script_with(2, Start::With(vec![]), vec![message], done, |agent| {
        agent.executor.cleanups = seen_cleanups;
    })
    .await;
    assert_eq!(
        kinds(&seen),
        ["register", "started", "task ended", "finished: failed"]
    );
    assert_eq!(*cleanups.lock().unwrap(), [vec![one_handle()]]);
    assert!(result_in(&seen).cleanup.is_some());
}

#[tokio::test]
async fn a_moved_cleanup_whose_handle_doesnt_read_is_refused_not_run_without_it() {
    let mut message = assign("a1", &task_with_cleanup(1000), "sync.py", false);
    let Some(master_message::Message::AssignTask(assigned)) = &mut message.message else {
        panic!("expected an assignment")
    };
    assigned.cleanup_only = Some(pb::CleanupOnly {
        handle_json: vec![b"not json".to_vec()],
    });
    let done = |m: &[pb::WorkerMessage]| kinds(m).iter().any(|k| k.starts_with("rejected"));
    let cleanups = Arc::new(Mutex::new(Vec::new()));
    let seen_cleanups = Arc::clone(&cleanups);
    let (seen, left) = against_script_with(2, Start::With(vec![]), vec![message], done, |agent| {
        agent.executor.cleanups = seen_cleanups;
    })
    .await;
    assert_eq!(kinds(&seen).len(), 2, "{:?}", kinds(&seen));
    assert_eq!(*cleanups.lock().unwrap(), Vec::<Vec<CleanupHandle>>::new());
    assert_eq!(left, Vec::<String>::new());
}

#[tokio::test]
async fn a_moved_cleanup_this_worker_cant_plan_is_refused_to_wait_for_another() {
    let mut message = assign("a1", &task_with_cleanup(1000), "missing.py", false);
    let Some(master_message::Message::AssignTask(assigned)) = &mut message.message else {
        panic!("expected an assignment")
    };
    assigned.cleanup_only = Some(pb::CleanupOnly::default());
    let done = |m: &[pb::WorkerMessage]| kinds(m).contains(&"rejected: missing");
    let (seen, _) = against_script(2, Start::With(vec![]), vec![message], done).await;
    assert_eq!(kinds(&seen), ["register", "rejected: missing"]);
}

#[tokio::test]
async fn a_moved_script_cleanup_is_taken_by_a_worker_lacking_only_the_tasks_interpreter() {
    let scripts = TempDir::new().unwrap();
    std::fs::write(scripts.path().join("undo.sh"), "").unwrap();
    let mut task = task_json(&json!({
        "kind": "script",
        "job": "jobs:schedr.toml#work",
        "script": "work.sh",
        "interpreter": "special",
        "working_dir": "",
    }));
    task["cleanup"] = json!({
        "run": {"script": {"script": "undo.sh", "interpreter": "bash"}},
        "retries": 0,
        "retry_delay_ms": 0,
    });
    let mut message = assign("moved-1", &task, "sync.py", false);
    let Some(master_message::Message::AssignTask(given)) = &mut message.message else {
        panic!("expected an assignment")
    };
    given.cleanup_only = Some(pb::CleanupOnly::default());
    let done = |m: &[pb::WorkerMessage]| {
        kinds(m)
            .iter()
            .any(|kind| kind.starts_with("finished") || kind.starts_with("rejected"))
    };
    let dir = scripts.path().to_path_buf();
    let (seen, _) = against_script_with(2, Start::With(Vec::new()), vec![message], done, |agent| {
        let setup = &mut agent.settings.setup;
        setup.script_roots.insert("jobs".to_owned(), dir);
        setup
            .interpreters
            .insert("bash".to_owned(), PathBuf::from("/bin/bash"));
    })
    .await;
    let kinds = kinds(&seen);
    assert!(kinds.contains(&"started"), "{kinds:?}");
    assert!(
        !kinds.iter().any(|k| k.starts_with("rejected")),
        "{kinds:?}"
    );
}

/// M5.2i9 (DN29): an extension task whose service isn't ready here is given back as not ready,
/// waited for as code on its way, no try used, with its service's count of readies (DN37).
#[tokio::test]
async fn an_extension_task_whose_service_isnt_ready_is_given_back() {
    let task =
        task_json(&json!({"kind": "extension", "name": "x", "version": "1.0", "payload": {}}));
    let script = vec![assign("a1", &task, "sync.py", false)];
    let (seen, _) = against_script_with(
        1,
        Start::With(vec![]),
        script,
        |m| kinds(m).len() >= 2,
        |agent| agent.executor.service_not_ready = Some("its service is starting".to_owned()),
    )
    .await;
    let rejected = rejection(&seen);
    assert_eq!(
        rejected.reason,
        i32::from(pb::RejectReason::ExtensionNotReady)
    );
    assert_eq!(rejected.detail, "extension `x`: its service is starting");
    // With the count of readies it saw (DN37: the fake's 2).
    assert_eq!(rejected.service_readies, 2);
}

/// B309 and agy's review of its fix: a cleanup try waits for its services, all of them ready at
/// once, before anything of it starts (its barrier's wait included), within its timeout; past
/// it, the try fails saying which service and why, never as a fork server's shim.
#[tokio::test]
async fn a_cleanup_try_waits_for_its_services_before_it_starts_within_its_timeout() {
    let fake = crate::service::tests::start("crash_once", |spec| {
        spec.config.restarts = 0;
        spec.config.settle = Duration::from_secs(1);
    });
    fake.until("turned off", |f| {
        matches!(f.state(), crate::service::State::TurnedOff(_))
    })
    .await;
    let (mut executor, mut spec, _plan, _dir) =
        command_needing_secret(Arc::new(Delayed), &json!(null), &["true"]);
    executor.services = fake.services.clone();
    spec.task
        .settings
        .services
        .push(schedr_model::task::ServiceUse {
            name: "fake".to_owned(),
            versions: vec!["1.0".to_owned()],
        });
    let (planned, word, left) = executor
        .ready_try(&spec, (false, Duration::from_millis(200)), None)
        .await;
    assert!(word.is_none(), "no barrier put");
    assert!(left.is_zero());
    let Err(NotRun::Failed { kind, message }) = planned else {
        panic!("failed past its timeout")
    };
    assert_eq!(kind, "timed_out");
    assert!(
        message.contains("`fake`") && message.contains("turned off") && message.contains("200ms"),
        "{message}"
    );
    let (planned, _, left) = executor
        .ready_try(&spec, (false, Duration::from_secs(15)), None)
        .await;
    assert!(planned.is_ok(), "planned once the service was back");
    assert!(
        matches!(fake.state(), crate::service::State::Ready(_)),
        "{:?}",
        fake.state()
    );
    assert!(left < Duration::from_secs(15), "the wait counts");
    // Without services nothing is waited for, its timeout whole (agy's second review: one at
    // its edge blamed none).
    spec.task.settings.services.clear();
    let (planned, _, left) = executor
        .ready_try(&spec, (false, Duration::ZERO), None)
        .await;
    assert!(planned.is_ok());
    assert_eq!(left, Duration::ZERO);
    fake.stop.send_replace(true);
}
