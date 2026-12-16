use pretty_assertions::assert_eq;
use schedr_db::dags::StoredDag;
use schedr_db::parcels::ReadBy;
use schedr_model::{Dag, WorkerId};
use serde_json::json;

use super::*;
use crate::parse_jobs::PARSE_JOB_TIMEOUT;
use crate::validate::INVALID_DAG_EXCEPTION;

async fn discovery() -> Discovery {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    Discovery::new(
        db,
        SchedrVersion::new(1, 0),
        ParseJobs::new(PARSE_JOB_TIMEOUT),
    )
}

fn now() -> Timestamp {
    "2026-10-21T08:00:00Z".parse().unwrap()
}

fn key(hash: &str) -> ParseKey {
    ParseKey {
        kind: schedr_proto::pb::RootKind::Dag,
        root: "etl".to_owned(),
        content_hash: hash.to_owned(),
        schedr_version: "1.0.0".to_owned(),
    }
}

fn dag(id: &str, path: &str, max_active_runs: u32) -> Dag {
    serde_json::from_value(json!({
        "produced_by": "1.0", "id": id, "location": {"root": "etl", "path": path},
        "trigger": {"kind": "none"}, "initial_since": null,
        "max_active_runs": max_active_runs, "tasks": [], "edges": []
    }))
    .unwrap()
}

fn upload(hash: &str, files: Vec<(&str, Vec<Dag>)>) -> ParseUpload {
    ParseUpload {
        worker_id: WorkerId::new("w1".to_owned()),
        key: key(hash),
        secret_storages: None,
        extensions: None,
        files: files
            .into_iter()
            .map(|(path, dags)| ParsedFile {
                script_roots: Vec::new(),
                path: path.to_owned(),
                dags,
                connections: Vec::new(),
                error: None,
                warnings: Vec::new(),
            })
            .collect(),
    }
}

async fn dags(discovery: &Discovery) -> Vec<StoredDag> {
    discovery.db.stored_dags().await.unwrap()
}

#[tokio::test]
async fn a_new_hash_gets_a_parse_job_and_its_upload_defines_the_dags() {
    let mut discovery = discovery().await;
    let wakes = crate::quiet::Wakes::default();
    discovery.set_wakes(wakes.clone());
    let job = discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), now())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((job.worker_id.as_str(), job.key.clone()), ("w1", key("h1")));
    assert_eq!(discovery.jobs().len(), 1);
    assert_eq!(dags(&discovery).await, []);

    let parse_id = discovery
        .parse_uploaded(
            upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]),
            now(),
        )
        .await
        .unwrap();
    assert!(discovery.jobs().is_empty());
    let stored = dags(&discovery).await;
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].paused, None, "no trigger, no switch");
    assert_eq!(stored[0].current.as_ref().unwrap().parse_id, parse_id);
    // The new DAG woken: the scheduler visits it without waiting for the ID check.
    let woken: Vec<String> = wakes.take().into_keys().map(|d| d.to_string()).collect();
    assert_eq!(woken, ["a"]);
}

#[tokio::test]
async fn a_hash_parsed_before_needs_no_job() {
    let mut discovery = discovery().await;
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), now())
        .await
        .unwrap();
    discovery
        .parse_uploaded(
            upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]),
            now(),
        )
        .await
        .unwrap();
    discovery
        .root_reported(&WorkerId::new("w1"), key("h2"), now())
        .await
        .unwrap();
    discovery
        .parse_uploaded(upload("h2", vec![]), now())
        .await
        .unwrap();
    assert!(dags(&discovery).await[0].removed);

    // Back to the first hash (e.g. a revert): its parse is reused and the DAG comes back.
    assert_eq!(
        discovery
            .root_reported(&WorkerId::new("w1"), key("h1"), now())
            .await
            .unwrap(),
        None
    );
    let stored = &dags(&discovery).await[0];
    assert!(!stored.removed);
    assert_eq!(stored.paused, None, "no trigger, no switch");
}

#[tokio::test]
async fn until_a_new_parse_is_stored_the_old_one_stays_in_use() {
    let mut discovery = discovery().await;
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), now())
        .await
        .unwrap();
    let first = discovery
        .parse_uploaded(
            upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]),
            now(),
        )
        .await
        .unwrap();
    assert!(
        discovery
            .root_reported(&WorkerId::new("w1"), key("h2"), now())
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        dags(&discovery).await[0].current.as_ref().unwrap().parse_id,
        first
    );
}

#[tokio::test]
async fn a_parse_of_a_hash_no_longer_reported_is_stored_but_not_used() {
    let mut discovery = discovery().await;
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), now())
        .await
        .unwrap();
    discovery
        .root_reported(&WorkerId::new("w1"), key("h2"), now())
        .await
        .unwrap();
    let late = discovery
        .parse_uploaded(
            upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]),
            now(),
        )
        .await
        .unwrap();
    assert_eq!(dags(&discovery).await, []);
    assert_eq!(
        discovery.db.find_parse("etl", "h1", "1.0.0").await.unwrap(),
        Some(late)
    );
    assert_eq!(discovery.jobs().len(), 1);
}

#[tokio::test]
async fn an_invalid_dag_is_stored_as_an_import_error_and_keeps_the_last_good_version() {
    let mut discovery = discovery().await;
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), now())
        .await
        .unwrap();
    let good = discovery
        .parse_uploaded(
            upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]),
            now(),
        )
        .await
        .unwrap();
    discovery
        .root_reported(&WorkerId::new("w1"), key("h2"), now())
        .await
        .unwrap();
    let bad = discovery
        .parse_uploaded(
            upload("h2", vec![("a.py", vec![dag("a", "a.py", 0)])]),
            now(),
        )
        .await
        .unwrap();
    let files = discovery.db.parse_files(&bad).await.unwrap();
    assert_eq!(
        files[0].error.as_ref().unwrap().exception,
        INVALID_DAG_EXCEPTION
    );
    let stored = &dags(&discovery).await[0];
    assert!(!stored.removed);
    assert_eq!(stored.current.as_ref().unwrap().parse_id, good);
    // The newest parse is the root's current one, so its error is listed for the API.
    let errors = discovery.db.current_import_errors().await.unwrap();
    assert_eq!(
        errors
            .iter()
            .map(|e| (
                e.content_hash.as_str(),
                e.path.as_str(),
                e.error.exception.as_str()
            ))
            .collect::<Vec<_>>(),
        [("h2", "a.py", INVALID_DAG_EXCEPTION)]
    );
}

#[tokio::test]
async fn refreshing_without_changes_stores_nothing() {
    let mut discovery = discovery().await;
    assert_eq!(discovery.refresh(now()).await.unwrap(), []);
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), now())
        .await
        .unwrap();
    discovery
        .parse_uploaded(
            upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]),
            now(),
        )
        .await
        .unwrap();
    assert_eq!(discovery.refresh(now()).await.unwrap(), []);
    discovery
        .jobs_mut()
        .worker_lost(&WorkerId::new("w1"), now());
}

fn key_of(hash: &str, version: &str) -> ParseKey {
    ParseKey {
        kind: schedr_proto::pb::RootKind::Dag,
        schedr_version: version.to_owned(),
        ..key(hash)
    }
}

fn at(text: &str) -> Timestamp {
    text.parse().unwrap()
}

fn code(discovery: &Discovery) -> Vec<(String, String)> {
    discovery
        .current_code()
        .map(|(r, h, _, _)| (r.to_owned(), h.to_owned()))
        .collect()
}

fn etl(hash: &str) -> Vec<(String, String)> {
    vec![("etl".to_owned(), hash.to_owned())]
}

/// `w1` reports `h1` (parsed at 08:00, DAG `a` in `a.py`), `w2` reports `h2` (parsed at 08:10,
/// `a` moved to `b.py`).
async fn two_workers() -> Discovery {
    let mut discovery = discovery().await;
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), at("2026-10-21T08:00:00Z"))
        .await
        .unwrap();
    discovery
        .parse_uploaded(
            upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]),
            at("2026-10-21T08:00:00Z"),
        )
        .await
        .unwrap();
    discovery
        .root_reported(&WorkerId::new("w2"), key("h2"), at("2026-10-21T08:10:00Z"))
        .await
        .unwrap();
    discovery
        .parse_uploaded(
            upload("h2", vec![("b.py", vec![dag("a", "b.py", 1)])]),
            at("2026-10-21T08:10:00Z"),
        )
        .await
        .unwrap();
    discovery
}

#[tokio::test]
async fn the_newest_code_is_used_and_a_lagging_worker_changes_nothing() {
    let mut discovery = two_workers().await;
    assert_eq!(code(&discovery), etl("h2"));
    let stored = &dags(&discovery).await[0];
    assert_eq!(
        stored.conflict, None,
        "older code on another worker is no conflict"
    );
    assert_eq!(stored.current.as_ref().unwrap().dag.location.path, "b.py");

    // w1 reports its older code again (a reconnect): still h2.
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), at("2026-10-21T08:20:00Z"))
        .await
        .unwrap();
    assert_eq!(code(&discovery), etl("h2"));

    // w2 goes: only h1 is reported now.
    discovery
        .worker_gone(&WorkerId::new("w2"), at("2026-10-21T08:30:00Z"))
        .await
        .unwrap();
    assert_eq!(code(&discovery), etl("h1"));
    // Nobody reports the root any more: it keeps its parse and its DAGs.
    discovery
        .worker_gone(&WorkerId::new("w1"), at("2026-10-21T08:40:00Z"))
        .await
        .unwrap();
    discovery
        .worker_gone(&WorkerId::new("w1"), at("2026-10-21T08:40:00Z"))
        .await
        .unwrap();
    assert_eq!(code(&discovery), etl("h1"));
    assert!(!dags(&discovery).await[0].removed);
}

#[tokio::test]
async fn a_restarted_master_decides_the_same_whatever_the_order_of_reports() {
    let first = two_workers().await;
    let mut restarted = Discovery::new(
        first.db.clone(),
        SchedrVersion::new(1, 0),
        ParseJobs::new(PARSE_JOB_TIMEOUT),
    );
    restarted
        .root_reported(&WorkerId::new("w2"), key("h2"), at("2026-10-21T09:00:00Z"))
        .await
        .unwrap();
    restarted
        .root_reported(&WorkerId::new("w1"), key("h1"), at("2026-10-21T09:00:01Z"))
        .await
        .unwrap();
    assert_eq!(code(&restarted), etl("h2"));
}

#[tokio::test]
async fn after_an_upgrade_the_new_parse_takes_over_once_stored() {
    let mut discovery = discovery().await;
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), now())
        .await
        .unwrap();
    let old = discovery
        .parse_uploaded(
            upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]),
            now(),
        )
        .await
        .unwrap();
    let job = discovery
        .root_reported(&WorkerId::new("w2"), key_of("h1", "1.1.0"), now())
        .await
        .unwrap();
    assert!(job.is_some(), "a newer version parses the hash again");

    assert_eq!(
        current_parse(&discovery).await,
        old,
        "until the new parse is stored"
    );
    let new = discovery
        .parse_uploaded(
            ParseUpload {
                worker_id: WorkerId::new("w2".to_owned()),
                key: key_of("h1", "1.1.0"),
                ..upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])])
            },
            now(),
        )
        .await
        .unwrap();
    assert_eq!(current_parse(&discovery).await, new);
    // Only the old worker left: the parse of its version is used again.
    discovery
        .worker_gone(&WorkerId::new("w2"), now())
        .await
        .unwrap();
    assert_eq!(current_parse(&discovery).await, old);
}

async fn current_parse(discovery: &Discovery) -> String {
    dags(discovery).await[0]
        .current
        .as_ref()
        .unwrap()
        .parse_id
        .clone()
}

#[tokio::test]
async fn a_revert_is_a_switch_and_makes_the_earlier_code_newest() {
    let mut discovery = discovery().await;
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), at("2026-10-21T08:00:00Z"))
        .await
        .unwrap();
    discovery
        .parse_uploaded(
            upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]),
            at("2026-10-21T08:00:00Z"),
        )
        .await
        .unwrap();
    discovery
        .root_reported(&WorkerId::new("w1"), key("h2"), at("2026-10-21T08:10:00Z"))
        .await
        .unwrap();
    discovery
        .parse_uploaded(
            upload("h2", vec![("b.py", vec![dag("a", "b.py", 1)])]),
            at("2026-10-21T08:10:00Z"),
        )
        .await
        .unwrap();
    discovery
        .root_reported(&WorkerId::new("w2"), key("h2"), at("2026-10-21T08:11:00Z"))
        .await
        .unwrap();
    assert_eq!(code(&discovery), etl("h2"));
    // w1 reverts; w2's git-sync is stuck on h2.
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), at("2026-10-21T08:20:00Z"))
        .await
        .unwrap();
    assert_eq!(code(&discovery), etl("h1"));
}

#[tokio::test]
async fn a_worker_registering_again_reports_afresh() {
    let mut discovery = two_workers().await;
    assert_eq!(code(&discovery), etl("h2"));
    // w2 restarts without root `etl`: its h2 stops counting.
    let jobs = discovery
        .registered(&WorkerId::new("w2"), vec![], at("2026-10-21T09:00:00Z"))
        .await
        .unwrap();
    assert_eq!(jobs, []);
    assert_eq!(code(&discovery), etl("h1"));
}

#[tokio::test]
async fn a_worker_catching_up_through_older_code_doesnt_roll_it_back() {
    let mut discovery = discovery().await;
    let step = |worker: &'static str, hash: &'static str, minute: u32| {
        let at = at(&format!("2026-10-21T08:{minute:02}:00Z"));
        (worker, hash, at)
    };
    let mut parsed = BTreeSet::new();
    for (worker, hash, when) in [
        step("w1", "h0", 0),
        step("w2", "h0", 1),
        step("w1", "h1", 10),
        step("w1", "h2", 20),
        // w2 polls less often: it reaches h1 after w1 reached h2.
        step("w2", "h1", 30),
    ] {
        discovery
            .root_reported(&WorkerId::new(worker), key(hash), when)
            .await
            .unwrap();
        if parsed.insert(hash) {
            discovery
                .parse_uploaded(
                    upload(hash, vec![("a.py", vec![dag("a", "a.py", 1)])]),
                    when,
                )
                .await
                .unwrap();
        }
    }
    assert_eq!(code(&discovery), etl("h2"));
}

#[tokio::test]
async fn a_revert_made_while_disconnected_counts_when_the_worker_registers_again() {
    let mut discovery = discovery().await;
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), at("2026-10-21T08:00:00Z"))
        .await
        .unwrap();
    discovery
        .parse_uploaded(
            upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]),
            at("2026-10-21T08:00:00Z"),
        )
        .await
        .unwrap();
    discovery
        .root_reported(&WorkerId::new("w1"), key("h2"), at("2026-10-21T08:10:00Z"))
        .await
        .unwrap();
    discovery
        .parse_uploaded(
            upload("h2", vec![("a.py", vec![dag("a", "a.py", 1)])]),
            at("2026-10-21T08:10:00Z"),
        )
        .await
        .unwrap();
    discovery
        .root_reported(&WorkerId::new("w2"), key("h2"), at("2026-10-21T08:11:00Z"))
        .await
        .unwrap();
    discovery
        .registered(
            &WorkerId::new("w1"),
            vec![key("h1")],
            at("2026-10-21T08:30:00Z"),
        )
        .await
        .unwrap();
    assert_eq!(code(&discovery), etl("h1"));
}

#[tokio::test]
async fn workers_on_newer_code_whose_parse_is_on_its_way_are_accepted_too() {
    let mut discovery = two_workers().await;
    discovery
        .root_reported(&WorkerId::new("w1"), key("h3"), at("2026-10-21T08:20:00Z"))
        .await
        .unwrap();
    let (_, current, accepted, _) = discovery.current_code().next().unwrap();
    assert_eq!(current, "h2");
    assert_eq!(
        accepted.iter().map(String::as_str).collect::<Vec<_>>(),
        ["h2", "h3"]
    );
}

#[tokio::test]
async fn a_draining_worker_takes_no_parse_jobs_and_hands_its_own_over() {
    let mut discovery = discovery().await;
    let job = discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), now())
        .await
        .unwrap();
    assert_eq!(job.unwrap().worker_id, "w1");
    discovery
        .root_reported(&WorkerId::new("w2"), key("h1"), now())
        .await
        .unwrap();
    let moved = discovery.stop_parsing(&WorkerId::new("w1"), now());
    assert_eq!(moved.len(), 1);
    assert_eq!(moved[0].worker_id, "w2");
    // A new hash from the draining worker waits for another worker to report it.
    assert_eq!(
        discovery
            .root_reported(&WorkerId::new("w1"), key("h2"), now())
            .await
            .unwrap(),
        None
    );
    let job = discovery
        .root_reported(&WorkerId::new("w2"), key("h2"), now())
        .await
        .unwrap();
    assert_eq!(job.unwrap().worker_id, "w2");
    // Only w1 reports h3 while drained: nobody parses it until w1 is resumed.
    let job = discovery
        .root_reported(&WorkerId::new("w1"), key("h3"), now())
        .await
        .unwrap();
    assert_eq!(job, None);
    let jobs = discovery
        .allow_parsing(&WorkerId::new("w1"), now())
        .await
        .unwrap();
    let assigned: Vec<(&str, &str)> = jobs
        .iter()
        .map(|j| (j.worker_id.as_str(), j.key.content_hash.as_str()))
        .collect();
    assert_eq!(assigned, [("w1", "h3")]);
    assert_eq!(
        discovery
            .allow_parsing(&WorkerId::new("w1"), now())
            .await
            .unwrap(),
        []
    );
}

/// `upload`, with `path` failing with `exception` instead.
fn failing(mut upload: ParseUpload, path: &str, exception: &str) -> ParseUpload {
    upload.files.push(ParsedFile {
        script_roots: Vec::new(),
        path: path.to_owned(),
        dags: Vec::new(),
        connections: Vec::new(),
        error: Some(schedr_model::runner::ErrorSummary {
            exception: exception.to_owned(),
            message: "importing the file took longer than the parse timeout of 30 s".to_owned(),
            traceback: String::new(),
        }),
        warnings: Vec::new(),
    });
    upload
}

fn later(seconds: i64) -> Timestamp {
    now() + jiff::SignedDuration::from_secs(seconds)
}

#[tokio::test]
async fn a_file_that_timed_out_is_parsed_again_and_only_its_result_replaced() {
    let mut discovery = discovery().await;
    for worker in ["w1", "w2"] {
        discovery
            .root_reported(&WorkerId::new(worker), key("h1"), now())
            .await
            .unwrap();
    }
    // `b.py` timed out on w1 (a first parse: it defines nothing yet).
    let first = upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]);
    let parse_id = discovery
        .parse_uploaded(failing(first, "b.py", "ParseTimeout"), now())
        .await
        .unwrap();
    let ids = |stored: Vec<StoredDag>| -> Vec<String> {
        stored.iter().map(|d| d.dag_id.to_string()).collect()
    };
    assert_eq!(ids(dags(&discovery).await), ["a"]);
    assert!(discovery.jobs().has(&key("h1")), "a retry planned");
    assert_eq!(discovery.jobs_mut().expire(later(29)), []);
    let [retry] = discovery.jobs_mut().expire(later(30)).try_into().unwrap();
    assert_eq!(
        retry.worker_id, "w2",
        "another worker than the one that timed out"
    );

    // The retry: `b.py` loads, `a.py` timed out this time and keeps its earlier result.
    let mut again = upload("h1", vec![("b.py", vec![dag("b", "b.py", 1)])]);
    again.worker_id = WorkerId::new("w2".to_owned());
    let again = failing(again, "a.py", "ParseTimeout");
    assert_eq!(
        discovery.parse_uploaded(again, later(31)).await.unwrap(),
        parse_id,
        "the same parse, its files replaced"
    );
    assert!(!discovery.jobs().has(&key("h1")), "nothing failed any more");
    let files = discovery.db.parse_files(&parse_id).await.unwrap();
    assert!(files.iter().all(|f| f.error.is_none()), "{files:?}");
    assert_eq!(ids(dags(&discovery).await), ["a", "b"]);
}

#[tokio::test]
async fn a_known_dag_keeps_its_version_through_a_timeout_and_a_restart_plans_the_retry() {
    let mut discovery = discovery().await;
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), now())
        .await
        .unwrap();
    let good = discovery
        .parse_uploaded(
            upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]),
            now(),
        )
        .await
        .unwrap();
    discovery
        .root_reported(&WorkerId::new("w1"), key("h2"), now())
        .await
        .unwrap();
    discovery
        .parse_uploaded(failing(upload("h2", vec![]), "a.py", "RunnerDied"), now())
        .await
        .unwrap();
    let stored = &dags(&discovery).await[0];
    assert!(!stored.removed);
    assert_eq!(stored.current.as_ref().unwrap().parse_id, good);
    // Not held: a transient error (decision 72.2).
    let errors = discovery.db.current_import_errors().await.unwrap();
    assert_eq!(errors.len(), 1);
    assert!(schedr_db::runs::Held::by_file(&errors).is_empty());

    // A restarted master knows of no retry until the worker reports the code again.
    let mut restarted = Discovery::new(
        discovery.db.clone(),
        SchedrVersion::new(1, 0),
        ParseJobs::new(PARSE_JOB_TIMEOUT),
    );
    assert_eq!(
        restarted
            .registered(&WorkerId::new("w1"), vec![key("h2")], later(60))
            .await
            .unwrap(),
        []
    );
    assert!(restarted.jobs().has(&key("h2")));
    let [retry] = restarted.jobs_mut().expire(later(90)).try_into().unwrap();
    assert_eq!(retry.worker_id, "w1", "the only worker gets it again");
    let fixed = restarted
        .parse_uploaded(
            upload("h2", vec![("a.py", vec![dag("a", "a.py", 2)])]),
            later(91),
        )
        .await
        .unwrap();
    let stored = &restarted.db.stored_dags().await.unwrap()[0];
    assert_eq!(stored.current.as_ref().unwrap().parse_id, fixed);
    assert_eq!(
        stored.current.as_ref().unwrap().dag.max_active_runs,
        Some(2)
    );
}

/// Runs `sql` on the tests' SQLite database (a trigger that makes a write fail).
async fn sqlite(discovery: &Discovery, sql: &str) {
    let schedr_db::Pool::Sqlite(pool) = discovery.db.pool() else {
        unreachable!("the tests' database is SQLite")
    };
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(pool)
        .await
        .unwrap();
}

async fn max_active_runs(discovery: &Discovery) -> Option<u32> {
    dags(discovery).await[0]
        .current
        .as_ref()
        .and_then(|c| c.dag.max_active_runs)
}

#[tokio::test]
async fn a_catalog_that_failed_to_refresh_is_refreshed_at_the_next_report() {
    let mut discovery = discovery().await;
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), now())
        .await
        .unwrap();
    let first = upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]);
    discovery.parse_uploaded(first, now()).await.unwrap();
    // The new code's DAG can't be stored this time.
    sqlite(
        &discovery,
        "CREATE TRIGGER refuse_dags BEFORE UPDATE ON dags \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .await;
    discovery
        .root_reported(&WorkerId::new("w1"), key("h2"), now())
        .await
        .unwrap();
    let second = upload("h2", vec![("a.py", vec![dag("a", "a.py", 2)])]);
    discovery.parse_uploaded(second, now()).await.unwrap_err();
    assert_eq!(max_active_runs(&discovery).await, Some(1));
    // Once it can, the next report of the same code stores it.
    sqlite(&discovery, "DROP TRIGGER refuse_dags").await;
    discovery
        .root_reported(&WorkerId::new("w1"), key("h2"), now())
        .await
        .unwrap();
    assert_eq!(max_active_runs(&discovery).await, Some(2));
}

#[tokio::test]
async fn a_catalog_that_failed_to_refresh_after_a_retry_is_refreshed_at_the_next_report() {
    let mut discovery = discovery().await;
    for worker in ["w1", "w2"] {
        discovery
            .root_reported(&WorkerId::new(worker), key("h1"), now())
            .await
            .unwrap();
    }
    let first = upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]);
    discovery
        .parse_uploaded(failing(first, "b.py", "ParseTimeout"), now())
        .await
        .unwrap();
    // The retry's `b.py` defines `b`, which can't be stored this time.
    sqlite(
        &discovery,
        "CREATE TRIGGER refuse_b BEFORE INSERT ON dags WHEN NEW.dag_id = 'b' \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .await;
    let mut again = upload("h1", vec![("b.py", vec![dag("b", "b.py", 1)])]);
    again.worker_id = WorkerId::new("w2".to_owned());
    discovery
        .parse_uploaded(again, later(31))
        .await
        .unwrap_err();
    sqlite(&discovery, "DROP TRIGGER refuse_b").await;
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), later(32))
        .await
        .unwrap();
    let ids: Vec<String> = dags(&discovery)
        .await
        .iter()
        .map(|d| d.dag_id.to_string())
        .collect();
    assert_eq!(ids, ["a", "b"]);
}

#[tokio::test]
async fn a_read_failing_after_a_retry_was_stored_doesnt_lose_its_catalog_update() {
    // B100: the retry's files are stored, the read after it fails; the same retry uploaded
    // again replaces nothing, and must still update the catalog.
    let mut discovery = discovery().await;
    for worker in ["w1", "w2"] {
        discovery
            .root_reported(&WorkerId::new(worker), key("h1"), now())
            .await
            .unwrap();
    }
    let first = upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]);
    discovery
        .parse_uploaded(failing(first, "b.py", "ParseTimeout"), now())
        .await
        .unwrap();
    // Storing the retry's `b.py` also writes a row that can't be read back.
    for event in ["INSERT", "UPDATE"] {
        sqlite(
            &discovery,
            &format!(
                "CREATE TRIGGER unreadable_{event} AFTER {event} ON parse_files \
                 WHEN NEW.path = 'b.py' BEGIN INSERT OR IGNORE INTO parse_files \
                 SELECT parse_result_id, 'zz.py', 'not json', NULL, worker_id, parsed_at \
                 FROM parse_files WHERE path = 'b.py'; END"
            ),
        )
        .await;
    }
    let retry = || {
        let mut again = upload("h1", vec![("b.py", vec![dag("b", "b.py", 1)])]);
        again.worker_id = WorkerId::new("w2".to_owned());
        again
    };
    discovery
        .parse_uploaded(retry(), later(31))
        .await
        .unwrap_err();
    sqlite(
        &discovery,
        "DROP TRIGGER unreadable_INSERT; DROP TRIGGER unreadable_UPDATE; \
         DELETE FROM parse_files WHERE path = 'zz.py'",
    )
    .await;
    // The job wasn't finished: it goes out again, and the same retry comes back.
    discovery.parse_uploaded(retry(), later(62)).await.unwrap();
    let ids: Vec<String> = dags(&discovery)
        .await
        .iter()
        .map(|d| d.dag_id.to_string())
        .collect();
    assert_eq!(ids, ["a", "b"]);
}

#[tokio::test]
async fn a_retry_stored_whose_acknowledgement_was_lost_still_updates_the_catalog() {
    // B100, Codex's review: the store committed but reported an error (its acknowledgement
    // lost), so nothing after it ran; the same retry uploaded again replaces nothing.
    let mut discovery = discovery().await;
    for worker in ["w1", "w2"] {
        discovery
            .root_reported(&WorkerId::new(worker), key("h1"), now())
            .await
            .unwrap();
    }
    let first = upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]);
    let parse_id = discovery
        .parse_uploaded(failing(first, "b.py", "ParseTimeout"), now())
        .await
        .unwrap();
    let mut retry = upload("h1", vec![("b.py", vec![dag("b", "b.py", 1)])]);
    retry.worker_id = WorkerId::new("w2".to_owned());
    // What the lost acknowledgement left: the retry's file stored, nothing else done.
    let stored = validate_files(
        "etl",
        retry.files.clone(),
        &Checks::new(discovery.master, 1 << 20),
    );
    discovery
        .db
        .replace_parse_files(&parse_id, &stored, &WorkerId::new("w2"), later(31))
        .await
        .unwrap();
    discovery.parse_uploaded(retry, later(62)).await.unwrap();
    let ids: Vec<String> = dags(&discovery)
        .await
        .iter()
        .map(|d| d.dag_id.to_string())
        .collect();
    assert_eq!(ids, ["a", "b"]);
}

/// `w1` on `h1` (parsed), then `h2`, whose `a.py` timed out: a retry of `h2` is planned.
async fn timed_out_on_h2() -> Discovery {
    let mut discovery = discovery().await;
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), now())
        .await
        .unwrap();
    let first = upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]);
    discovery.parse_uploaded(first, now()).await.unwrap();
    discovery
        .root_reported(&WorkerId::new("w1"), key("h2"), now())
        .await
        .unwrap();
    let timed_out = failing(upload("h2", vec![]), "a.py", "ParseTimeout");
    discovery.parse_uploaded(timed_out, now()).await.unwrap();
    assert!(discovery.jobs().has(&key("h2")));
    discovery
}

#[tokio::test]
async fn a_retry_survives_its_only_worker_draining_and_goes_to_it_once_resumed() {
    let mut discovery = timed_out_on_h2().await;
    assert_eq!(discovery.stop_parsing(&WorkerId::new("w1"), later(1)), []);
    discovery
        .allow_parsing(&WorkerId::new("w1"), later(2))
        .await
        .unwrap();
    let [retry] = discovery.jobs_mut().expire(later(30)).try_into().unwrap();
    assert_eq!((retry.worker_id.as_str(), retry.key), ("w1", key("h2")));
}

#[tokio::test]
async fn a_master_restarted_while_the_worker_drains_plans_the_retry_when_it_resumes() {
    let discovery = timed_out_on_h2().await;
    let mut restarted = Discovery::new(
        discovery.db.clone(),
        SchedrVersion::new(1, 0),
        ParseJobs::new(PARSE_JOB_TIMEOUT),
    );
    // It registers drained (as `core` does it: parsing stopped first).
    restarted.stop_parsing(&WorkerId::new("w1"), later(60));
    restarted
        .registered(&WorkerId::new("w1"), vec![key("h2")], later(60))
        .await
        .unwrap();
    assert!(!restarted.jobs().has(&key("h2")));
    restarted
        .allow_parsing(&WorkerId::new("w1"), later(61))
        .await
        .unwrap();
    assert!(restarted.jobs().has(&key("h2")), "planned once it resumes");
    let [retry] = restarted.jobs_mut().expire(later(91)).try_into().unwrap();
    assert_eq!(retry.worker_id, "w1");
}

#[tokio::test]
async fn a_worker_moving_to_new_code_is_no_candidate_for_the_old_retry() {
    let mut discovery = discovery().await;
    for worker in ["w1", "w2"] {
        discovery
            .root_reported(&WorkerId::new(worker), key("h1"), now())
            .await
            .unwrap();
    }
    let first = upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]);
    discovery
        .parse_uploaded(failing(first, "b.py", "ParseTimeout"), now())
        .await
        .unwrap();
    // w2 (the one a retry would prefer: w1's parse failed) moves on to `h2`.
    discovery
        .root_reported(&WorkerId::new("w2"), key("h2"), later(5))
        .await
        .unwrap();
    let due: Vec<(WorkerId, ParseKey)> = discovery
        .jobs_mut()
        .expire(later(30))
        .into_iter()
        .map(|a| (a.worker_id, a.key))
        .collect();
    assert!(due.contains(&(WorkerId::new("w1"), key("h1"))), "{due:?}");
    assert!(
        !due.contains(&(WorkerId::new("w2".to_owned()), key("h1"))),
        "{due:?}"
    );
}

#[tokio::test]
async fn a_restarted_master_still_avoids_the_worker_whose_parse_failed() {
    let mut discovery = discovery().await;
    for worker in ["w1", "w2"] {
        discovery
            .root_reported(&WorkerId::new(worker), key("h1"), now())
            .await
            .unwrap();
    }
    let first = upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]);
    discovery
        .parse_uploaded(failing(first, "b.py", "ParseTimeout"), now())
        .await
        .unwrap();
    let mut restarted = Discovery::new(
        discovery.db.clone(),
        SchedrVersion::new(1, 0),
        ParseJobs::new(PARSE_JOB_TIMEOUT),
    );
    // `w1` (whose parse timed out, as stored with the file) comes first in order.
    for worker in ["w2", "w1"] {
        restarted
            .registered(&WorkerId::new(worker), vec![key("h1")], later(60))
            .await
            .unwrap();
    }
    let [retry] = restarted.jobs_mut().expire(later(90)).try_into().unwrap();
    assert_eq!(retry.worker_id, "w2");
}

#[tokio::test]
async fn a_gone_worker_whose_decision_failed_is_decided_again_on_the_retry() {
    // w1 on h1, w2 on the newer h2 (current); w2 goes while the catalog can't be written.
    let mut discovery = discovery().await;
    for (worker, hash, runs) in [("w1", "h1", 1), ("w2", "h2", 2)] {
        discovery
            .root_reported(&WorkerId::new(worker), key(hash), now())
            .await
            .unwrap();
        let mut parsed = upload(hash, vec![("a.py", vec![dag("a", "a.py", runs)])]);
        parsed.worker_id = WorkerId::new(worker.to_owned());
        discovery.parse_uploaded(parsed, now()).await.unwrap();
    }
    assert_eq!(max_active_runs(&discovery).await, Some(2));
    sqlite(
        &discovery,
        "CREATE TRIGGER refuse_dags BEFORE UPDATE ON dags \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .await;
    discovery
        .worker_gone(&WorkerId::new("w2"), later(1))
        .await
        .unwrap_err();
    sqlite(&discovery, "DROP TRIGGER refuse_dags").await;
    // The retry (the core's next lease check calls it again) decides again: h1's DAG.
    discovery
        .worker_gone(&WorkerId::new("w2"), later(2))
        .await
        .unwrap();
    assert_eq!(max_active_runs(&discovery).await, Some(1));
}

#[tokio::test]
async fn a_resume_whose_read_failed_hands_out_its_jobs_when_tried_again() {
    // B96: the drained mark went before the reads; a retry found nothing to resume.
    let mut discovery = discovery().await;
    discovery.stop_parsing(&WorkerId::new("w1"), now());
    let job = discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), now())
        .await
        .unwrap();
    assert_eq!(job, None);
    sqlite(&discovery, "ALTER TABLE parse_results RENAME TO hidden").await;
    discovery
        .allow_parsing(&WorkerId::new("w1"), now())
        .await
        .unwrap_err();
    sqlite(&discovery, "ALTER TABLE hidden RENAME TO parse_results").await;
    let jobs = discovery
        .allow_parsing(&WorkerId::new("w1"), now())
        .await
        .unwrap();
    let assigned: Vec<(&str, &str)> = jobs
        .iter()
        .map(|j| (j.worker_id.as_str(), j.key.content_hash.as_str()))
        .collect();
    assert_eq!(assigned, [("w1", "h1")]);
}

#[tokio::test]
async fn a_worker_registering_again_without_a_root_is_no_candidate_for_its_parse() {
    // B97: its job went to it, which no longer has the root, instead of a worker that does.
    let mut discovery = discovery().await;
    for worker in ["w1", "w2", "w3"] {
        discovery
            .root_reported(&WorkerId::new(worker), key("h1"), now())
            .await
            .unwrap();
    }
    discovery
        .registered(&WorkerId::new("w2"), Vec::new(), now())
        .await
        .unwrap();
    let moved = discovery.stop_parsing(&WorkerId::new("w1"), now());
    let workers: Vec<&str> = moved.iter().map(|j| j.worker_id.as_str()).collect();
    assert_eq!(workers, ["w3"]);
}

#[tokio::test]
async fn a_parse_whose_catalog_update_failed_is_parsed_again() {
    // B94: its job was finished before the catalog was updated; with nothing left to expire,
    // the new version never took effect.
    let mut discovery = discovery().await;
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), now())
        .await
        .unwrap();
    let first = upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]);
    discovery.parse_uploaded(first, now()).await.unwrap();
    discovery
        .root_reported(&WorkerId::new("w1"), key("h2"), now())
        .await
        .unwrap();
    sqlite(
        &discovery,
        "CREATE TRIGGER refuse_dags BEFORE UPDATE ON dags \
         BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
    )
    .await;
    let second = upload("h2", vec![("a.py", vec![dag("a", "a.py", 2)])]);
    discovery.parse_uploaded(second, now()).await.unwrap_err();
    sqlite(&discovery, "DROP TRIGGER refuse_dags").await;
    let timeout = i64::try_from(PARSE_JOB_TIMEOUT.as_secs()).unwrap();
    let [again] = discovery
        .jobs_mut()
        .expire(later(timeout + 1))
        .try_into()
        .unwrap();
    assert_eq!((again.worker_id.as_str(), again.key), ("w1", key("h2")));
    let second = upload("h2", vec![("a.py", vec![dag("a", "a.py", 2)])]);
    discovery
        .parse_uploaded(second, later(timeout + 2))
        .await
        .unwrap();
    assert_eq!(max_active_runs(&discovery).await, Some(2));
}

#[tokio::test]
async fn new_code_reported_after_the_clock_stepped_back_is_still_the_newest() {
    // B93: switches were ordered by the clock alone; new code reported after it stepped back
    // ranked below the old, for as long as a worker reported the old.
    let mut discovery = discovery().await;
    for worker in ["w1", "w2"] {
        discovery
            .root_reported(
                &WorkerId::new(worker),
                key("h1"),
                at("2026-10-21T08:01:40Z"),
            )
            .await
            .unwrap();
    }
    let first = upload("h1", vec![("a.py", vec![dag("a", "a.py", 1)])]);
    discovery
        .parse_uploaded(first, at("2026-10-21T08:01:40Z"))
        .await
        .unwrap();
    // The clock steps back 10 s.
    discovery
        .root_reported(&WorkerId::new("w1"), key("h2"), at("2026-10-21T08:01:30Z"))
        .await
        .unwrap();
    let second = upload("h2", vec![("a.py", vec![dag("a", "a.py", 2)])]);
    discovery
        .parse_uploaded(second, at("2026-10-21T08:01:31Z"))
        .await
        .unwrap();
    assert_eq!(code(&discovery), etl("h2"));
    // And so it stays, after a restart.
    let mut restarted = Discovery::new(
        discovery.db.clone(),
        SchedrVersion::new(1, 0),
        ParseJobs::new(PARSE_JOB_TIMEOUT),
    );
    for (worker, hash) in [("w2", "h1"), ("w1", "h2")] {
        restarted
            .root_reported(
                &WorkerId::new(worker),
                key(hash),
                at("2026-10-21T08:01:35Z"),
            )
            .await
            .unwrap();
    }
    assert_eq!(code(&restarted), etl("h2"));
}

/// DAG `id` at `root`/`path`, in an upload of `root` at `hash` by `worker`.
fn upload_in(worker: &str, root: &str, hash: &str, id: &str, path: &str) -> ParseUpload {
    let mut dag = dag(id, path, 1);
    root.clone_into(&mut dag.location.root);
    let mut upload = upload(hash, vec![(path, vec![dag])]);
    upload.worker_id = WorkerId::new(worker);
    root.clone_into(&mut upload.key.root);
    upload
}

#[tokio::test]
async fn a_restarted_master_keeps_a_conflict_with_a_root_not_reported_yet() {
    // B92: the catalog was built only from the roots reported since the start, so the first
    // root to report cleared its conflict with the other.
    let mut discovery = discovery().await;
    for (worker, root, hash, path) in [("w1", "etl", "h1", "a.py"), ("w2", "ops", "h2", "b.py")] {
        let mut key = key(hash);
        root.clone_into(&mut key.root);
        discovery
            .root_reported(&WorkerId::new(worker), key, now())
            .await
            .unwrap();
        discovery
            .parse_uploaded(upload_in(worker, root, hash, "d", path), now())
            .await
            .unwrap();
    }
    assert!(dags(&discovery).await[0].conflict.is_some());
    let mut restarted = Discovery::new(
        discovery.db.clone(),
        SchedrVersion::new(1, 0),
        ParseJobs::new(PARSE_JOB_TIMEOUT),
    );
    restarted
        .root_reported(&WorkerId::new("w1"), key("h1"), later(1))
        .await
        .unwrap();
    assert!(dags(&restarted).await[0].conflict.is_some());
}

#[tokio::test]
async fn a_worker_catching_up_after_a_restart_doesnt_rank_older_code_newest() {
    // B102: after a restart, a lagging worker reporting first made its old hash current, and
    // its catch-up then counted as a switch, recorded above the newest code.
    let mut discovery = discovery().await;
    for (seconds, hash) in [(0, "h1"), (1, "h2"), (2, "h3")] {
        discovery
            .root_reported(&WorkerId::new("w1"), key(hash), later(seconds))
            .await
            .unwrap();
        let parsed = upload(hash, vec![("a.py", vec![dag("a", "a.py", 1)])]);
        discovery
            .parse_uploaded(parsed, later(seconds))
            .await
            .unwrap();
    }
    assert_eq!(code(&discovery), etl("h3"));
    let mut restarted = Discovery::new(
        discovery.db.clone(),
        SchedrVersion::new(1, 0),
        ParseJobs::new(PARSE_JOB_TIMEOUT),
    );
    // w2, behind at h1, reconnects first and catches up to h2; then w1 is back, at h3.
    for (worker, seconds, hash) in [("w2", 3, "h1"), ("w2", 4, "h2"), ("w1", 5, "h3")] {
        restarted
            .root_reported(&WorkerId::new(worker), key(hash), later(seconds))
            .await
            .unwrap();
    }
    assert_eq!(code(&restarted), etl("h3"));
}

#[tokio::test]
async fn a_revert_after_the_newest_worker_left_is_a_switch() {
    // Codex's review of B102: `h3`'s only worker left; `h2` is current; a worker moving back
    // to `h1` reverts, though `h2` isn't the newest hash recorded.
    let mut discovery = discovery().await;
    for (seconds, hash) in [(0, "h1"), (1, "h2"), (2, "h3")] {
        discovery
            .root_reported(&WorkerId::new("w3"), key(hash), later(seconds))
            .await
            .unwrap();
        let parsed = upload(hash, vec![("a.py", vec![dag("a", "a.py", 1)])]);
        discovery
            .parse_uploaded(parsed, later(seconds))
            .await
            .unwrap();
    }
    for worker in ["w1", "w2"] {
        discovery
            .root_reported(&WorkerId::new(worker), key("h2"), later(3))
            .await
            .unwrap();
    }
    discovery
        .worker_gone(&WorkerId::new("w3"), later(4))
        .await
        .unwrap();
    assert_eq!(code(&discovery), etl("h2"));
    discovery
        .root_reported(&WorkerId::new("w1"), key("h1"), later(5))
        .await
        .unwrap();
    assert_eq!(code(&discovery), etl("h1"));
}

#[tokio::test]
async fn a_rolled_back_change_puts_the_roots_connections_back() {
    // A code switch whose catalog write fails is rolled back (`memory`, `restore`): the
    // assignments must go on carrying the connections of the code restored.
    let mut discovery = discovery().await;
    let registry = |path: &str| {
        Arc::new(Registry::of(&[schedr_model::runner::ParsedFile {
            script_roots: Vec::new(),
            path: path.to_owned(),
            dags: Vec::new(),
            connections: vec![serde_json::from_value(json!({"name": "db", "params": {}})).unwrap()],
            error: None,
            warnings: Vec::new(),
        }]))
    };
    let before = registry("h1.py");
    discovery
        .registries
        .insert("etl".to_owned(), Arc::clone(&before));
    let memory = discovery.memory();
    discovery
        .registries
        .insert("etl".to_owned(), registry("h2.py"));
    discovery.restore(memory);
    assert_eq!(
        discovery.registries(),
        &BTreeMap::from([("etl".to_owned(), before)])
    );
}

/// Decision note 124: another root's parse declaring a depot with another read rule isn't
/// refused (nothing about another root is predicted): its readers stored disagreeing, the depot
/// is read `all`.
#[tokio::test]
async fn a_depot_another_root_reads_another_way_is_taken() {
    let reading = |id: &str, root: &str, read_by: &str| -> Dag {
        serde_json::from_value(json!({
            "produced_by": "1.0", "id": id, "location": {"root": root, "path": format!("{id}.py")},
            "trigger": {"kind": "none"}, "initial_since": null, "max_active_runs": 1,
            "tasks": [], "edges": [],
            "depots": [{"name": "orders", "read_by": read_by,
                        "declared": {"file": "depots.py", "line": 1},
                        "reader": {"senders": ["*/*"]}}]
        }))
        .unwrap()
    };
    for (read_by, disagree) in [("all", false), ("at_least_one", true)] {
        let (warned, _logging) = warnings();
        let mut discovery = discovery().await;
        let problems = crate::problems::Problems::default();
        discovery.set_problems(problems.clone());
        discovery
            .root_reported(&WorkerId::new("w1"), key("h1"), now())
            .await
            .unwrap();
        discovery
            .parse_uploaded(
                upload("h1", vec![("a.py", vec![reading("a", "etl", "all")])]),
                now(),
            )
            .await
            .unwrap();
        let mut billing = upload("h2", vec![("b.py", vec![reading("b", "billing", read_by)])]);
        billing.key.root = "billing".to_owned();
        discovery
            .root_reported(&WorkerId::new("w1"), billing.key.clone(), now())
            .await
            .unwrap();
        let parse_id = discovery.parse_uploaded(billing, now()).await.unwrap();
        let files = discovery.db.parse_files(&parse_id).await.unwrap();
        assert!(files[0].error.is_none(), "{read_by}: {:?}", files[0].error);
        // Another refresh changes nothing: warned of no more.
        discovery.refresh(now()).await.unwrap();
        let depots = discovery.db.depots(10).await.unwrap();
        assert_eq!(depots[0].read_by, ReadBy::All, "{read_by}");
        let declared: Vec<ReadBy> = depots[0].readers.iter().map(|r| r.read_by).collect();
        assert_eq!(declared.len(), 2, "{read_by}: both read it");
        assert_eq!(declared.iter().any(|r| *r != ReadBy::All), disagree);
        // The master warns of it (Codex's second review of DN121).
        let logged = String::from_utf8(warned.lock().unwrap().clone()).unwrap();
        assert_eq!(
            logged.contains("depot `orders`'s readers declare different read rules"),
            disagree,
            "{read_by}: {logged}"
        );
        // A warning among the master's problems, which the Status block shows (the user).
        let shown = problems.now();
        assert_eq!(shown.len(), usize::from(disagree), "{read_by}: {shown:?}");
        assert!(shown.iter().all(|p| {
            !p.error
                && p.message
                    .contains("a reads it all, b reads it at_least_one")
        }));
        assert_eq!(
            logged.matches("different read rules").count(),
            usize::from(disagree),
            "warned once, not at each refresh"
        );
    }
}

/// The warnings logged on this thread while the guard lives (a second dispatcher so the
/// process-wide callsite cache never hides them: B316).
fn warnings() -> (
    std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    (tracing::subscriber::DefaultGuard, tracing::Dispatch),
) {
    #[derive(Clone, Default)]
    struct Buffer(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let buffer = Buffer::default();
    let (writer, extra_writer) = (buffer.clone(), buffer.clone());
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(move || writer.clone())
        .finish();
    let extra = tracing::Dispatch::new(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || extra_writer.clone())
            .finish(),
    );
    let guard = tracing::subscriber::set_default(subscriber);
    (buffer.0, (guard, extra))
}

/// R1.5.2e: discovery told by the master's settings, the message limit and the Parcels'
/// contacts.
#[tokio::test]
async fn discovery_takes_its_share_of_the_settings() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    let mut settings = crate::core::Settings {
        max_message_size: 4321,
        parse_job_timeout: std::time::Duration::from_secs(91),
        ..crate::core::Settings::default()
    };
    settings.timings.parse_retry_first = std::time::Duration::from_secs(92);
    settings.timings.parse_retry_max = std::time::Duration::from_secs(93);
    settings.dispatch.parcels.contacts.insert(
        "eu".to_owned(),
        schedr_model::parcels::Address::new("acme-eu/billing").unwrap(),
    );
    let mut discovery = Discovery::of(db, SchedrVersion::current(), &settings);
    assert_eq!(discovery.max_message_size, 4321);
    let secs = std::time::Duration::from_secs;
    assert_eq!(
        discovery.jobs_mut().timings(),
        (secs(91), secs(92), secs(93))
    );
    assert_eq!(discovery.contacts, BTreeSet::from(["eu".to_owned()]));
}
