use schedr_model::{AttemptId, DagId, WorkerId};
use std::time::Duration;

use pretty_assertions::assert_eq;
use schedr_db::Database;
use schedr_model::runner::ParsedFile;
use schedr_proto::PROTOCOL_VERSION;
use schedr_proto::convert::{parse_upload_parts, parsed_file_to_proto};
use schedr_proto::pb::master_client::MasterClient;
use serde_json::json;
use tonic::transport::{Channel, Endpoint, Server};

use super::*;

mod loops;
mod round;
mod stream;
mod turn;
use crate::core::Settings;
use crate::core::said::{RoundMessage, TurnMessage, WorkerSaid};

fn fixed_now() -> Timestamp {
    "2026-10-21T08:00:00Z".parse().unwrap()
}

/// A hub over a fresh database, served over an in-memory connection, and a client to it.
async fn connected() -> (Hub, Database, MasterClient<Channel>) {
    connected_with(fixed_now).await
}

/// As [`connected`], with `clock`.
async fn connected_with(clock: fn() -> Timestamp) -> (Hub, Database, MasterClient<Channel>) {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    connected_on(db, clock).await
}

/// One statement's limit for the lease tests below. Same budget as the lease unit tests: long
/// enough that a loaded machine still finishes one statement. A period is three of these (the
/// production ratio); a round is a quarter of one.
const QUERY_LIMIT: Duration = Duration::from_secs(2);

/// As [`connected`], with queries limited to [`QUERY_LIMIT`]: a lease renewal then leads for
/// its period less that.
async fn connected_limited() -> (Hub, Database, MasterClient<Channel>) {
    let db = Database::connect_with_timeout("sqlite::memory:", QUERY_LIMIT)
        .await
        .unwrap();
    connected_on(db, fixed_now).await
}

/// As [`connected`], on `db`, with `clock`.
async fn connected_on(
    db: Database,
    clock: fn() -> Timestamp,
) -> (Hub, Database, MasterClient<Channel>) {
    connected_on_with(db, clock, &Settings::default()).await
}

/// As [`connected_on`], the master with `settings`.
async fn connected_on_with(
    db: Database,
    clock: fn() -> Timestamp,
    settings: &Settings,
) -> (Hub, Database, MasterClient<Channel>) {
    db.migrate().await.unwrap();
    let hub = Hub::with_clock(MasterCore::new(db.clone(), settings.clone()), clock).with_epoch(7);
    let client = served(&hub).await;
    (hub, db, client)
}

/// A client to `hub`, served over an in-memory connection.
async fn served(hub: &Hub) -> MasterClient<Channel> {
    let (client_io, server_io) = tokio::io::duplex(1 << 20);
    let service = hub.service();
    tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming(tokio_stream::once(Ok::<_, std::io::Error>(server_io)))
            .await
    });
    let mut client_io = Some(client_io);
    let channel = Endpoint::try_from("http://[::]:50051")
        .unwrap()
        .connect_with_connector(tower::service_fn(move |_| {
            let io = client_io.take();
            async move {
                io.map(hyper_util::rt::TokioIo::new)
                    .ok_or_else(|| std::io::Error::other("connected once"))
            }
        }))
        .await
        .unwrap();
    MasterClient::new(channel)
}

fn root() -> pb::RootHash {
    pb::RootHash {
        kind: pb::RootKind::Dag.into(),
        root: "etl".to_owned(),
        content_hash: "h1".to_owned(),
    }
}

/// A `Register`, each a connection numbered higher than the last (decision 525).
fn register(protocol: pb::ProtocolVersion) -> pb::WorkerMessage {
    static CONNECTION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    register_as(
        protocol,
        CONNECTION.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
    )
}

/// A `Register` of connection `connection`.
fn register_as(protocol: pb::ProtocolVersion, connection: u64) -> pb::WorkerMessage {
    pb::WorkerMessage {
        message: Some(worker_message::Message::Register(pb::Register {
            connection,
            worker_id: "w1".to_owned(),
            incarnation_id: "i1".to_owned(),
            protocol: Some(protocol),
            schedr_version: "1.0.0".to_owned(),
            slots: 2,
            roots: vec![root()],
            ..pb::Register::default()
        })),
        clock: Some(pb::WorkerClock::default()),
    }
}

/// `message` unstamped (an older worker's, or one whose numbers don't matter here).
fn wrap(message: worker_message::Message) -> pb::WorkerMessage {
    pb::WorkerMessage {
        message: Some(message),
        clock: None,
    }
}

/// `message` numbered `sequence` on its stream, naming the master's messages up to `handled`
/// as handled, and received (B240).
fn numbered(message: worker_message::Message, sequence: u64, handled: u64) -> pb::WorkerMessage {
    pb::WorkerMessage {
        message: Some(message),
        clock: Some(pb::WorkerClock {
            sequence,
            handled_sequence: handled,
            heard_sequence: handled,
            held_sequences: Vec::new(),
        }),
    }
}

/// The round's results part once a turn has queued something for it (M5.2cB): what the loop
/// does, these tests running no loop.
async fn results_handled(hub: &Hub) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while hub.queued_results().is_empty() {
        assert!(std::time::Instant::now() < deadline, "a result queued");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Box::pin(hub.round_results((hub.clock)())).await.unwrap();
}

async fn next(stream: &mut Streaming<pb::MasterMessage>) -> master_message::Message {
    tokio::time::timeout(Duration::from_secs(5), stream.message())
        .await
        .expect("a message in time")
        .unwrap()
        .unwrap()
        .message
        .unwrap()
}

/// Uploads `result` as the agent does: its header, then a file a message.
async fn upload(
    client: &mut MasterClient<Channel>,
    result: pb::ParseResult,
) -> Result<tonic::Response<pb::ParseResultAck>, tonic::Status> {
    client
        .upload_parse_result(tokio_stream::iter(parse_upload_parts(result)))
        .await
}

fn parse_result() -> pb::ParseResult {
    let file: ParsedFile = serde_json::from_value(json!({
        "path": "sync.py",
        "dags": [{
            "produced_by": "1.0", "id": "sync", "location": {"root": "etl", "path": "sync.py"},
            "trigger": {"kind": "none"}, "initial_since": null,
            "max_active_runs": 1,
            "tasks": [{
                "id": "extract", "kind": "python",
                "settings": {
                    "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                    "queue": "default", "max_output_size": 1_048_576
                },
                "output_type": {"type": "none"}
            }],
            "edges": []
        }],
        "error": null
    }))
    .unwrap();
    pb::ParseResult {
        parse_job_id: "j".to_owned(),
        worker_id: "w1".to_owned(),
        root: Some(root()),
        schedr_version: "1.0.0".to_owned(),
        files: vec![parsed_file_to_proto(&file)],
    }
}

/// A parse upload past gRPC's default 4 MiB receive limit: a file's import error padded to
/// 5 MiB beside the `sync` DAG.
fn large_parse_result() -> pb::ParseResult {
    let mut result = parse_result();
    let big: ParsedFile = serde_json::from_value(json!({
        "path": "big.py", "dags": [],
        "error": {"exception": "ImportError", "message": "x".repeat(5 << 20), "traceback": ""}
    }))
    .unwrap();
    result.files.push(parsed_file_to_proto(&big));
    result
}

#[tokio::test]
async fn a_parse_upload_past_grpcs_default_limit_is_stored() {
    let (hub, db, mut client) = connected().await;
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::AssignParse(_)
    ));

    upload(&mut client, large_parse_result()).await.unwrap();
    hub.tick().await.unwrap();
    let dags = db.stored_dags().await.unwrap();
    assert_eq!(
        dags.iter().map(|d| d.dag_id.as_str()).collect::<Vec<_>>(),
        ["sync"]
    );
}

#[tokio::test]
async fn a_parse_upload_past_the_configured_limit_is_refused() {
    let (_hub, _db, mut client) = connected_on_with(
        Database::connect("sqlite::memory:").await.unwrap(),
        fixed_now,
        &Settings {
            max_message_size: 4 << 20,
            ..Settings::default()
        },
    )
    .await;
    let status = upload(&mut client, large_parse_result()).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::OutOfRange, "{status}");
}

#[tokio::test]
async fn a_bad_upload_is_an_invalid_argument() {
    let (_hub, _db, mut client) = connected().await;
    let status = upload(
        &mut client,
        pb::ParseResult {
            root: None,
            ..parse_result()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
}

/// Defines `id`, started by `trigger`, unpaused (a new trigger starts paused, decision 459).
async fn define_unpaused(db: &Database, id: &str, trigger: serde_json::Value) {
    let dag: schedr_model::Dag = serde_json::from_value(json!({
        "produced_by": "1.0", "id": id, "location": {"root": "etl", "path": format!("{id}.py")},
        "trigger": trigger, "initial_since": null, "max_active_runs": 5,
        "tasks": [{
            "id": "extract", "kind": "python",
            "settings": {
                "retries": 0, "retry_delay_ms": 0, "timeout_ms": null,
                "queue": "default", "max_output_size": 1_048_576
            },
            "output_type": {"type": "none"}
        }],
        "edges": []
    }))
    .unwrap();
    let parse_id = db
        .insert_parse(&schedr_db::dags::NewParse {
            root: "etl",
            content_hash: id,
            schedr_version: "1.0.0",
            worker_id: &WorkerId::new("w1"),
            parsed_at: fixed_now(),
            files: &[],
        })
        .await
        .unwrap();
    let change = schedr_db::dags::DagChange::Define {
        dag: Box::new(dag),
        parse_id,
        pause: false,
    };
    db.apply_dag_changes(&[change], fixed_now()).await.unwrap();
    db.set_paused(&DagId::new(id).unwrap(), false)
        .await
        .unwrap();
}

/// Seconds after [`fixed_now`] that [`moving_now`] reads: one clock for the whole test binary,
/// so a test that moves it holds it for its whole run ([`own_clock`]): nextest runs each test
/// in a process of its own, but `cargo test` threads share it (one test's `move_to(0)` landed
/// between another's `move_to(11)` and its tick).
static MOVED: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// Held by the test moving [`MOVED`].
static CLOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The moving clock, at 0, for this test alone until the guard is dropped.
async fn own_clock() -> tokio::sync::MutexGuard<'static, ()> {
    let guard = CLOCK.lock().await;
    move_to(0);
    guard
}

fn moving_now() -> Timestamp {
    let moved = MOVED.load(std::sync::atomic::Ordering::SeqCst);
    fixed_now() + jiff::SignedDuration::from_secs(moved)
}

fn move_to(seconds: i64) {
    MOVED.store(seconds, std::sync::atomic::Ordering::SeqCst);
}

#[tokio::test]
async fn a_parse_upload_the_worker_gave_up_on_is_still_stored() {
    // As B171: the upload arrived whole, so the worker's reset doesn't stop it half-way.
    let (_hub, db, mut client) = connected().await;
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let _stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("sqlite")
    };
    let held = pool.acquire().await.unwrap();
    let mut giving_up = client.clone();
    let uploading = tokio::spawn(async move { upload(&mut giving_up, parse_result()).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!uploading.is_finished());
    uploading.abort();
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(held);
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    while db
        .stored_dag(&DagId::new("sync").unwrap())
        .await
        .unwrap()
        .is_none()
    {
        assert!(tokio::time::Instant::now() < until, "not stored");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A worker registered over a stream, its root parsed: its messages' sender and the
/// master's stream to it.
async fn parsed_worker(
    client: &mut MasterClient<Channel>,
) -> (
    mpsc::Sender<pb::WorkerMessage>,
    Streaming<pb::MasterMessage>,
) {
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::AssignParse(_)
    ));
    upload(client, parse_result()).await.unwrap();
    (to_master, stream)
}

fn trigger_sync() -> schedr_model::commands::Command {
    schedr_model::commands::Command::TriggerRun {
        event: None,
        params: None,
        dag_id: DagId::new("sync").unwrap(),
        planned_for: None,
    }
}

/// Makes the SQLite database refuse `event` on `table` (e.g. `UPDATE OF status ON commands`)
/// until [`heal`].
async fn break_db(db: &Database, event_on_table: &str) {
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("expected SQLite")
    };
    // Fixed text from the tests themselves.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TRIGGER injected_failure BEFORE {event_on_table} \
         BEGIN SELECT RAISE(ABORT, 'injected failure'); END"
    )))
    .execute(pool)
    .await
    .unwrap();
}

async fn heal(db: &Database) {
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("expected SQLite")
    };
    sqlx::query("DROP TRIGGER injected_failure")
        .execute(pool)
        .await
        .unwrap();
}

async fn count_runs(db: &Database) -> i64 {
    let schedr_db::database::Pool::Sqlite(pool) = db.pool() else {
        panic!("expected SQLite")
    };
    sqlx::query_scalar("SELECT count(*) FROM runs")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn a_tasks_inputs_are_served_while_the_master_is_busy() {
    // B11: a task fetches its inputs before it starts; behind the master's lock (a round, or
    // messages queued), its `Started` came too late and the assignment expired.
    let (hub, db, mut client) = connected().await;
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::AssignParse(_)
    ));
    upload(&mut client, parse_result()).await.unwrap();
    let trigger = schedr_model::commands::Command::TriggerRun {
        event: None,
        params: None,
        dag_id: DagId::new("sync").unwrap(),
        planned_for: None,
    };
    db.insert_command(&trigger, "anna", fixed_now())
        .await
        .unwrap();
    hub.tick().await.unwrap();
    let master_message::Message::AssignTask(assign) = next(&mut stream).await else {
        panic!("expected AssignTask")
    };
    // A long round holds the master.
    let core = hub.core();
    let busy = core.lock().await;
    let fetched = tokio::time::timeout(
        Duration::from_secs(2),
        client.fetch_inputs(pb::FetchInputsRequest {
            attempt_id: assign.attempt_id.clone(),
        }),
    )
    .await
    .expect("inputs served without waiting for the master's lock")
    .unwrap();
    let chunk = fetched.into_inner().message().await.unwrap().unwrap();
    assert_eq!(chunk.data, b"{}");
    drop(busy);
}

/// A worker with one task assigned, its stream and the assignment.
async fn assigned_one(
    hub: &Hub,
    db: &Database,
    client: &mut MasterClient<Channel>,
) -> (
    mpsc::Sender<pb::WorkerMessage>,
    Streaming<pb::MasterMessage>,
    pb::AssignTask,
) {
    let (to_master, mut stream) = parsed_worker(client).await;
    db.insert_command(&trigger_sync(), "anna", fixed_now())
        .await
        .unwrap();
    hub.tick().await.unwrap();
    let master_message::Message::AssignTask(assign) = next(&mut stream).await else {
        panic!("expected AssignTask")
    };
    (to_master, stream, assign)
}

fn started_msg(attempt_id: &str) -> worker_message::Message {
    worker_message::Message::Started(pb::Started {
        attempt_id: attempt_id.to_owned(),
        start_method: pb::StartMethod::Spawn.into(),
        ..pb::Started::default()
    })
}

/// `message`, one the round handles, as its queue holds it.
fn of_round(message: worker_message::Message) -> RoundMessage {
    let WorkerSaid::Round(message) = message.into() else {
        panic!("not the round's");
    };
    message
}

fn finished_msg(attempt_id: &str) -> worker_message::Message {
    worker_message::Message::Finished(pb::Finished {
        attempt_id: attempt_id.to_owned(),
        status: pb::AttemptStatus::Success.into(),
        ..pb::Finished::default()
    })
}

/// Sends `messages` while the master's lock is held, so they wait and are handled in one turn;
/// the commits that turn made.
async fn in_one_turn(
    hub: &Hub,
    db: &Database,
    to_master: &mpsc::Sender<pb::WorkerMessage>,
    messages: Vec<worker_message::Message>,
    before_turn: impl FnOnce(),
) -> u64 {
    let core = hub.core();
    let busy = core.lock().await;
    for message in messages {
        to_master.send(wrap(message)).await.unwrap();
    }
    // The worker's handler is waiting for the lock by then (an in-memory connection).
    tokio::time::sleep(Duration::from_millis(200)).await;
    before_turn();
    let before = db.commits();
    drop(busy);
    // The turn takes the lock for each of its transactions (decision 480): done once the lock
    // is free and no commit has come for a while (nothing else writes in these tests).
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut last = (db.commits(), std::time::Instant::now());
    loop {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let commits = db.commits();
        if commits != last.0 {
            last = (commits, std::time::Instant::now());
        } else if core.try_lock().is_ok() && last.1.elapsed() > Duration::from_millis(300) {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "the turn ends");
    }
    // Its results, queued for the round (M5.2cB): that round's results part.
    Box::pin(hub.round_results((hub.clock)())).await.unwrap();
    db.commits() - before
}

/// Whether the attempt `id` is stored started (`ended`: and ended).
async fn stored(db: &Database, id: &str, ended: bool) -> bool {
    let attempt = db.attempt(&AttemptId::new(id)).await.unwrap().unwrap();
    attempt.started && (!ended || attempt.status.is_some())
}

fn successes(hub: &Hub) -> u64 {
    hub.metrics
        .attempts_ended
        .get_or_create(&crate::metrics::StatusLabels {
            status: "success".to_owned(),
        })
        .get()
}

/// As [`assigned_one`], its attempt started and ended in a turn of its own, and the next run's
/// assigned and started: the stream, the ended attempt and the started one.
async fn one_ended_one_started(
    hub: &Hub,
    db: &Database,
    client: &mut MasterClient<Channel>,
) -> (
    mpsc::Sender<pb::WorkerMessage>,
    Streaming<pb::MasterMessage>,
    String,
    String,
) {
    let (to_master, mut stream, assign) = assigned_one(hub, db, client).await;
    let ended = assign.attempt_id;
    in_one_turn(
        hub,
        db,
        &to_master,
        vec![started_msg(&ended), finished_msg(&ended)],
        || {},
    )
    .await;
    // `sync` has one task: the next attempt is its next run's.
    db.insert_command(&trigger_sync(), "anna", fixed_now())
        .await
        .unwrap();
    hub.tick().await.unwrap();
    let load = loop {
        if let master_message::Message::AssignTask(assign) = next(&mut stream).await {
            break assign.attempt_id;
        }
    };
    in_one_turn(hub, db, &to_master, vec![started_msg(&load)], || {}).await;
    (to_master, stream, ended, load)
}

#[tokio::test]
async fn a_cleanup_at_its_barrier_may_start_only_while_its_attempt_is_open_and_this_workers() {
    // B255, decision 504: the master's answer to `CleanupStart`.
    let (hub, db, mut client) = connected().await;
    let (to_master, mut stream) = parsed_worker(&mut client).await;
    db.insert_command(&trigger_sync(), "anna", fixed_now())
        .await
        .unwrap();
    hub.tick().await.unwrap();
    let master_message::Message::AssignTask(assign) = next(&mut stream).await else {
        panic!("expected AssignTask")
    };
    let mut ask = async |attempt_id: &str| {
        to_master
            .send(wrap(worker_message::Message::CleanupStart(
                pb::CleanupStart {
                    attempt_id: attempt_id.to_owned(),
                    rest: false,
                },
            )))
            .await
            .unwrap();
        loop {
            if let master_message::Message::CleanupGo(go) = next(&mut stream).await {
                assert_eq!(go.attempt_id, attempt_id);
                return go.go;
            }
        }
    };
    assert!(ask(&assign.attempt_id).await, "its own open attempt");
    assert!(
        !ask("018f0000-0000-7000-8000-000000000000").await,
        "an attempt it doesn't know"
    );
    to_master
        .send(wrap(worker_message::Message::Finished(pb::Finished {
            attempt_id: assign.attempt_id.clone(),
            status: pb::AttemptStatus::Success.into(),
            ..pb::Finished::default()
        })))
        .await
        .unwrap();
    // Handled by a round (M5.2cB), once the turn has queued it.
    for _ in 0..100 {
        hub.tick().await.unwrap();
        let attempt = db
            .attempt(&AttemptId::new(&assign.attempt_id))
            .await
            .unwrap()
            .unwrap();
        if attempt.status.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!ask(&assign.attempt_id).await, "an attempt ended");
}

/// How many times the round's `part` ran, from the master's metrics.
fn part_runs(hub: &Hub, part: &str) -> u64 {
    let mut registry = prometheus_client::registry::Registry::default();
    hub.metrics.register(&mut registry);
    let mut text = String::new();
    prometheus_client::encoding::text::encode(&mut text, &registry).unwrap();
    let prefix = format!("master_round_part_seconds_count{{part=\"{part}\"}} ");
    text.lines()
        .find_map(|line| line.strip_prefix(prefix.as_str()))
        .map_or(0, |n| n.parse().unwrap())
}

/// B35: a root bigger than the limit, its files each under it, is uploaded a file a message
/// and stored, instead of being refused and handed out again every ten minutes.
#[tokio::test]
async fn a_root_past_the_limit_is_stored_when_each_file_fits() {
    let (hub, db, mut client) = connected_on_with(
        Database::connect("sqlite::memory:").await.unwrap(),
        fixed_now,
        &Settings {
            max_message_size: 4 << 20,
            ..Settings::default()
        },
    )
    .await;
    let (to_master, outbound) = mpsc::channel(16);
    to_master.send(register(PROTOCOL_VERSION)).await.unwrap();
    let mut stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    let master_message::Message::Registered(registered) = next(&mut stream).await else {
        panic!("expected Registered")
    };
    assert_eq!(registered.max_message_size, 4 << 20);
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::AssignParse(_)
    ));
    let mut result = parse_result();
    for name in ["a.py", "b.py"] {
        let big: ParsedFile = serde_json::from_value(json!({
            "path": name, "dags": [],
            "error": {"exception": "ImportError", "message": "x".repeat(3 << 20), "traceback": ""}
        }))
        .unwrap();
        result.files.push(parsed_file_to_proto(&big));
    }
    upload(&mut client, result).await.unwrap();
    hub.tick().await.unwrap();
    let dags = db.stored_dags().await.unwrap();
    assert_eq!(
        dags.iter().map(|d| d.dag_id.as_str()).collect::<Vec<_>>(),
        ["sync"]
    );
}

fn code_version(hash: &str) -> pb::WorkerMessage {
    wrap(worker_message::Message::CodeVersionChanged(
        pb::CodeVersionChanged {
            root: Some(pb::RootHash {
                content_hash: hash.to_owned(),
                ..root()
            }),
        },
    ))
}

/// The first `HeartbeatAck` on `stream`, other messages skipped.
async fn next_ack(stream: &mut tonic::Streaming<pb::MasterMessage>) -> pb::HeartbeatAck {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(5), stream.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Some(master_message::Message::HeartbeatAck(ack)) = message.message {
            return ack;
        }
    }
}

/// `worker_id` registered with a queue of `queue_depth`: its stream both ways.
async fn with_queue(
    client: &mut MasterClient<Channel>,
    worker_id: &str,
    queue_depth: u32,
) -> (
    mpsc::Sender<pb::WorkerMessage>,
    tonic::Streaming<pb::MasterMessage>,
) {
    let (to_master, outbound) = mpsc::channel(16);
    let mut first = register(PROTOCOL_VERSION);
    if let Some(worker_message::Message::Register(r)) = &mut first.message {
        r.worker_id = worker_id.to_owned();
        r.queue_depth = queue_depth;
    }
    to_master.send(first).await.unwrap();
    let stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    (to_master, stream)
}

/// A heartbeat's answer: `free_slots` free, the queue's head waiting for `head_age_ms`.
async fn slow_equals_after(
    (to_master, stream): &mut (
        mpsc::Sender<pb::WorkerMessage>,
        tonic::Streaming<pb::MasterMessage>,
    ),
    sequence: u64,
    (free_slots, head_age_ms): (u32, u64),
) -> u64 {
    let beat = pb::Heartbeat {
        free_slots,
        queue_head_age_ms: head_age_ms,
        ..pb::Heartbeat::default()
    };
    to_master
        .send(numbered(
            worker_message::Message::Heartbeat(beat),
            sequence,
            0,
        ))
        .await
        .unwrap();
    next_ack(stream).await.slow_equals_ms
}

/// Waits until `check` holds, at most 5 s (a fixed sleep would let a test pass on silence).
async fn until(what: &str, check: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !check() {
        assert!(std::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A `Register` of `w1` numbered `connection`, its journal running `attempts`.
fn register_running(connection: u64, attempts: &[&str]) -> pb::WorkerMessage {
    let mut message = register_as(PROTOCOL_VERSION, connection);
    if let Some(worker_message::Message::Register(register)) = &mut message.message {
        register.journal = attempts
            .iter()
            .map(|id| pb::JournalEntry {
                attempt_id: (*id).to_owned(),
                state: pb::JournalState::Running.into(),
                handles: 0,
            })
            .collect();
    }
    message
}

/// As [`register_running`], of incarnation `incarnation`.
fn register_running_as(incarnation: &str, connection: u64, attempts: &[&str]) -> pb::WorkerMessage {
    let mut message = register_running(connection, attempts);
    if let Some(worker_message::Message::Register(register)) = &mut message.message {
        register.incarnation_id = incarnation.to_owned();
    }
    message
}

/// `message` (a `Register` of `w1` whose journal runs `attempt`) waiting for the core's lock,
/// its worker leaving meanwhile: the master sees the call dropped before the lock is let go,
/// so the left path runs, not inferred after a sleep (agy's sixth review of M5.3g); returns once
/// it was handled.
async fn left_while_waiting(
    hub: &Hub,
    client: &MasterClient<Channel>,
    message: pb::WorkerMessage,
    attempt: &str,
) {
    use std::sync::atomic::Ordering::SeqCst;
    let core = hub.core();
    let busy = core.lock().await;
    let dropped = hub.calls_dropped.load(SeqCst);
    let mut left_client = client.clone();
    let left =
        tokio::spawn(async move { left_client.control(tokio_stream::iter(vec![message])).await });
    until("it waits", || hub.arrivals.start_waiting(&hold(attempt))).await;
    left.abort();
    let _ = left.await;
    until("the master saw it leave", || {
        hub.calls_dropped.load(SeqCst) > dropped
    })
    .await;
    drop(busy);
    until("handled", || {
        hub.arrivals.registrations_waiting(&WorkerId::new("w1")) == 0
    })
    .await;
}

/// `w1` registered and live on a stream numbered high: its stream, and the way to it.
async fn live_w1(
    client: &mut MasterClient<Channel>,
) -> (
    mpsc::Sender<pb::WorkerMessage>,
    Streaming<pb::MasterMessage>,
) {
    let (to_master, outbound) = mpsc::channel(16);
    to_master
        .send(register_as(PROTOCOL_VERSION, 1_000))
        .await
        .unwrap();
    let mut stream = client
        .control(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next(&mut stream).await,
        master_message::Message::Registered(_)
    ));
    (to_master, stream)
}

/// `id`'s hold, as a worker names it (decision 535).
fn hold(id: &str) -> schedr_model::hold::HoldId {
    schedr_model::hold::HoldId::parse(id)
}
