use pretty_assertions::assert_eq;
use schedr_model::WorkerId;

use super::*;

fn ts(text: &str) -> Timestamp {
    text.parse().unwrap()
}

async fn migrated() -> Database {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    db
}

fn registration<'a>(
    id: &'a WorkerId,
    incarnation: &'a str,
    queues: &'a [String],
) -> WorkerRegistration<'a> {
    WorkerRegistration {
        id,
        incarnation,
        protocol_version: "1.0",
        schedr_version: "1.0.0",
        queues,
        slots: 4,
        watcher_slots: 2,
        log_endpoint: "",
    }
}

#[tokio::test]
async fn a_registration_is_recorded_and_listed() {
    let db = migrated().await;
    let queues = vec!["large".to_owned()];
    db.register_worker(
        &registration(
            &WorkerId::new("w1"),
            "0190a0a0-0000-7000-8000-000000000001",
            &queues,
        ),
        ts("2026-10-22T08:00:00Z"),
    )
    .await
    .unwrap();
    let workers = db.workers().await.unwrap();
    assert_eq!(
        workers,
        [WorkerRecord {
            id: WorkerId::new("w1".to_owned()),
            incarnation: "0190a0a0-0000-7000-8000-000000000001".to_owned(),
            state: WorkerState::Active,
            protocol_version: "1.0".to_owned(),
            schedr_version: "1.0.0".to_owned(),
            queues,
            slots: 4,
            log_endpoint: String::new(),
            registered_at: ts("2026-10-22T08:00:00Z"),
            last_heartbeat_at: ts("2026-10-22T08:00:00Z"),
            offline_at: None,
            running: 0,
            running_wait_steps: 0,
            drained: false,
            warnings: vec![],
            watcher_slots: 2,
            watcher_hosts: vec![],
        }]
    );
}

#[tokio::test]
async fn a_workers_hosts_are_replaced_by_each_heartbeat_and_forgotten_at_registration() {
    let db = migrated().await;
    let queues = vec!["default".to_owned()];
    let id = WorkerId::new("w1");
    let worker = registration(&id, "0190a0a0-0000-7000-8000-000000000001", &queues);
    db.register_worker(&worker, ts("2026-10-22T08:00:00Z"))
        .await
        .unwrap();
    let host = WatcherHostRecord {
        code: "abc".to_owned(),
        wait_steps: 2,
        threads: 31,
        tied_threads: 1,
        memory_bytes: 1 << 40,
        hosts_lost: 3,
    };
    db.set_worker_hosts(&WorkerId::new("w1"), std::slice::from_ref(&host))
        .await
        .unwrap();
    assert_eq!(db.workers().await.unwrap()[0].watcher_hosts, [host]);
    db.set_worker_hosts(&WorkerId::new("w1"), &[])
        .await
        .unwrap();
    assert_eq!(db.workers().await.unwrap()[0].watcher_hosts, []);
    db.set_worker_hosts(
        &WorkerId::new("w1"),
        &[WatcherHostRecord {
            code: "abc".to_owned(),
            wait_steps: 0,
            threads: 0,
            tied_threads: 0,
            memory_bytes: 0,
            hosts_lost: 1,
        }],
    )
    .await
    .unwrap();
    // A new agent says what it has; what the old one said is gone with it.
    db.register_worker(&worker, ts("2026-10-22T09:00:00Z"))
        .await
        .unwrap();
    assert_eq!(db.workers().await.unwrap()[0].watcher_hosts, []);
}

#[tokio::test]
async fn a_workers_warnings_are_replaced_by_each_report() {
    let db = migrated().await;
    db.register_worker(
        &registration(
            &WorkerId::new("w1"),
            "0190a0a0-0000-7000-8000-000000000001",
            &[],
        ),
        ts("2026-10-22T08:00:00Z"),
    )
    .await
    .unwrap();
    let disabled = WorkerWarning {
        kind: "fork_server_disabled".to_owned(),
        interpreter: "python".to_owned(),
        message: "the preloaded fork server is disabled".to_owned(),
    };
    db.set_worker_warnings(&WorkerId::new("w1"), std::slice::from_ref(&disabled))
        .await
        .unwrap();
    assert_eq!(db.workers().await.unwrap()[0].warnings, [disabled]);
    db.set_worker_warnings(&WorkerId::new("w1"), &[])
        .await
        .unwrap();
    assert_eq!(db.workers().await.unwrap()[0].warnings, []);
}

#[tokio::test]
async fn heartbeats_states_and_a_new_incarnation_are_recorded() {
    let db = migrated().await;
    db.register_worker(
        &registration(
            &WorkerId::new("w1"),
            "0190a0a0-0000-7000-8000-000000000001",
            &[],
        ),
        ts("2026-10-22T08:00:00Z"),
    )
    .await
    .unwrap();
    db.worker_seen(&WorkerId::new("w1"), ts("2026-10-22T08:00:10Z"))
        .await
        .unwrap();
    db.set_worker_state(
        &WorkerId::new("w1"),
        WorkerState::Disconnected,
        ts("2026-10-22T08:00:20Z"),
    )
    .await
    .unwrap();
    let worker = &db.workers().await.unwrap()[0];
    assert_eq!(worker.last_heartbeat_at, ts("2026-10-22T08:00:10Z"));
    assert_eq!(
        (worker.state, worker.offline_at),
        (WorkerState::Disconnected, None)
    );

    db.set_worker_state(
        &WorkerId::new("w1"),
        WorkerState::Lost,
        ts("2026-10-22T08:01:30Z"),
    )
    .await
    .unwrap();
    let worker = &db.workers().await.unwrap()[0];
    assert_eq!(
        (worker.state, worker.offline_at),
        (WorkerState::Lost, Some(ts("2026-10-22T08:01:30Z")))
    );

    db.register_worker(
        &registration(
            &WorkerId::new("w1"),
            "0190a0a0-0000-7000-8000-000000000002",
            &[],
        ),
        ts("2026-10-22T08:05:00Z"),
    )
    .await
    .unwrap();
    let worker = &db.workers().await.unwrap()[0];
    assert_eq!(worker.incarnation, "0190a0a0-0000-7000-8000-000000000002");
    assert_eq!(
        (worker.state, worker.offline_at),
        (WorkerState::Active, None)
    );
    assert_eq!(worker.registered_at, ts("2026-10-22T08:05:00Z"));
}

#[tokio::test]
async fn queues_that_dont_read_are_reported() {
    let db = migrated().await;
    db.register_worker(
        &registration(
            &WorkerId::new("w1"),
            "0190a0a0-0000-7000-8000-000000000001",
            &[],
        ),
        ts("2026-10-22T08:00:00Z"),
    )
    .await
    .unwrap();
    let crate::database::Pool::Sqlite(pool) = db.pool() else {
        unreachable!()
    };
    sqlx::query("UPDATE workers SET queues = 'not json'")
        .execute(pool)
        .await
        .unwrap();
    let error = db.workers().await.unwrap_err();
    assert!(error.to_string().contains("workers.queues"), "{error}");
}

#[tokio::test]
async fn a_drain_is_kept_until_resumed_even_across_registrations() {
    let db = migrated().await;
    assert!(
        !db.set_worker_drained(&WorkerId::new("w1"), true)
            .await
            .unwrap(),
        "unknown worker"
    );
    assert!(!db.worker_drained(&WorkerId::new("w1")).await.unwrap());
    db.register_worker(
        &registration(
            &WorkerId::new("w1"),
            "0190a0a0-0000-7000-8000-000000000001",
            &[],
        ),
        ts("2026-10-22T08:00:00Z"),
    )
    .await
    .unwrap();
    assert!(
        db.set_worker_drained(&WorkerId::new("w1"), true)
            .await
            .unwrap()
    );
    db.register_worker(
        &registration(
            &WorkerId::new("w1"),
            "0190a0a0-0000-7000-8000-000000000002",
            &[],
        ),
        ts("2026-10-22T08:05:00Z"),
    )
    .await
    .unwrap();
    assert!(db.worker_drained(&WorkerId::new("w1")).await.unwrap());
    assert!(db.workers().await.unwrap()[0].drained);
    assert_eq!(
        db.resume_worker(&WorkerId::new("w1")).await.unwrap(),
        Some(true)
    );
    assert!(!db.worker_drained(&WorkerId::new("w1")).await.unwrap());
    assert_eq!(
        db.resume_worker(&WorkerId::new("w1")).await.unwrap(),
        Some(false)
    );
    assert_eq!(db.resume_worker(&WorkerId::new("w9")).await.unwrap(), None);
    db.set_worker_drained(&WorkerId::new("w1"), false)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_workers_log_endpoint_is_read_with_its_state() {
    let db = migrated().await;
    assert_eq!(
        db.worker_log_endpoint(&WorkerId::new("w1")).await.unwrap(),
        None
    );
    let id = WorkerId::new("w1");
    let mut registered = registration(&id, "0190a0a0-0000-7000-8000-000000000001", &[]);
    registered.log_endpoint = "https://w-0.schedr-worker:8081";
    db.register_worker(&registered, ts("2026-10-22T08:00:00Z"))
        .await
        .unwrap();
    assert_eq!(
        db.worker_log_endpoint(&WorkerId::new("w1")).await.unwrap(),
        Some((
            WorkerState::Active,
            "https://w-0.schedr-worker:8081".to_owned()
        ))
    );
    db.set_worker_state(
        &WorkerId::new("w1"),
        WorkerState::Lost,
        ts("2026-10-22T08:02:00Z"),
    )
    .await
    .unwrap();
    assert_eq!(
        db.worker_log_endpoint(&WorkerId::new("w1"))
            .await
            .unwrap()
            .unwrap()
            .0,
        WorkerState::Lost
    );
}
