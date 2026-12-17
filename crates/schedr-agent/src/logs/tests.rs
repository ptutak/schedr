use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use pretty_assertions::assert_eq;
use schedr_model::{WorkId, WorkerId};
use tempfile::TempDir;
use tower::ServiceExt;

use schedr_model::logs::{LOG_SIZE_HEADER, RUNNING_HEADER, WORKER_ID_HEADER};

use super::*;

const ATTEMPT: &str = "0199f0c2-7b3e-7d10-8000-00000000a001";

fn endpoint() -> (TempDir, LogEndpoint) {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir_all(dir.path().join("logs")).unwrap();
    let endpoint = LogEndpoint {
        worker_id: WorkerId::new("w1"),
        log_dir: dir.path().join("logs"),
        journal: Journal::new(dir.path().join("journal")),
        live: LiveLogs::default(),
    };
    (dir, endpoint)
}

/// `GET uri`: status, the three headers and the body.
async fn get(endpoint: &LogEndpoint, uri: &str) -> (u16, [String; 3], Vec<u8>) {
    let response = router(endpoint.clone())
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let header = |name: &str| {
        response
            .headers()
            .get(name)
            .map(|v| v.to_str().unwrap().to_owned())
            .unwrap_or_default()
    };
    let headers = [
        header(WORKER_ID_HEADER),
        header(LOG_SIZE_HEADER),
        header(RUNNING_HEADER),
    ];
    let status = response.status().as_u16();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, headers, body.to_vec())
}

fn error(body: &[u8]) -> String {
    serde_json::from_slice::<LogError>(body).unwrap().error
}

#[tokio::test]
async fn a_log_is_read_in_parts_from_an_offset() {
    let (_dir, endpoint) = endpoint();
    std::fs::write(
        endpoint.log_dir.join(format!("{ATTEMPT}.log")),
        "line 1\nline 2\n",
    )
    .unwrap();
    let (status, headers, body) = get(&endpoint, &format!("/logs/{ATTEMPT}")).await;
    assert_eq!(status, 200);
    assert_eq!(headers, ["w1", "14", "false"].map(str::to_owned));
    assert_eq!(body, b"line 1\nline 2\n");

    let (_, headers, body) = get(&endpoint, &format!("/logs/{ATTEMPT}?from=7&limit=4")).await;
    assert_eq!(headers[1], "14");
    assert_eq!(body, b"line");
    // Less than one character is never asked for: a part always moves the reader on.
    let (_, _, body) = get(&endpoint, &format!("/logs/{ATTEMPT}?from=7&limit=1")).await;
    assert_eq!(body, b"line");
    // Past the end: nothing, and the size to wait on.
    let (status, _, body) = get(&endpoint, &format!("/logs/{ATTEMPT}?from=99")).await;
    assert_eq!((status, body.len()), (200, 0));
}

#[tokio::test]
async fn a_whole_part_and_the_bytes_before_it_come_in_one_read() {
    // The webserver masks a part with the 64 KiB before it (decision 131): up to 1 MiB and
    // those come at once, no more.
    use schedr_model::logs::{MAX_CHUNK, MAX_READ};
    let (_dir, endpoint) = endpoint();
    let size = usize::try_from(MAX_READ).unwrap() + 10;
    std::fs::write(
        endpoint.log_dir.join(format!("{ATTEMPT}.log")),
        "x".repeat(size),
    )
    .unwrap();
    let asked = MAX_READ + 5;
    let (_, _, body) = get(&endpoint, &format!("/logs/{ATTEMPT}?limit={asked}")).await;
    assert_eq!(u64::try_from(body.len()).unwrap(), MAX_READ);
    let (_, _, body) = get(&endpoint, &format!("/logs/{ATTEMPT}")).await;
    assert_eq!(u64::try_from(body.len()).unwrap(), MAX_CHUNK);
}

#[tokio::test]
async fn a_running_attempt_says_so() {
    let (_dir, endpoint) = endpoint();
    std::fs::write(endpoint.log_dir.join(format!("{ATTEMPT}.log")), "working").unwrap();
    endpoint
        .journal
        .write(&WorkId::new(ATTEMPT), &JournalRecord::Running(None))
        .unwrap();
    let (_, headers, _) = get(&endpoint, &format!("/logs/{ATTEMPT}")).await;
    assert_eq!(headers[2], "true");
}

#[tokio::test]
async fn a_running_triggers_log_says_so_until_it_ends() {
    // B272: a trigger is never journaled; its log runs while the agent runs it.
    let (_dir, endpoint) = endpoint();
    std::fs::write(endpoint.log_dir.join(format!("{ATTEMPT}.log")), "watching").unwrap();
    endpoint.live.add(ATTEMPT);
    let (status, headers, body) = get(&endpoint, &format!("/logs/{ATTEMPT}")).await;
    assert_eq!(
        (status, headers[2].as_str(), body.as_slice()),
        (200, "true", &b"watching"[..])
    );
    endpoint.live.remove(ATTEMPT);
    let (_, headers, _) = get(&endpoint, &format!("/logs/{ATTEMPT}")).await;
    assert_eq!(headers[2], "false");
}

#[tokio::test]
async fn a_missing_log_or_a_bad_request_is_a_json_error_naming_the_worker() {
    let (_dir, endpoint) = endpoint();
    let (status, headers, body) = get(&endpoint, &format!("/logs/{ATTEMPT}")).await;
    assert_eq!((status, headers[0].as_str()), (404, "w1"));
    assert_eq!(
        error(&body),
        format!("worker `w1` has no log of attempt `{ATTEMPT}` (it may have been deleted)")
    );
    let (status, _, body) = get(&endpoint, "/logs/..%2Fjournal").await;
    assert_eq!(status, 400);
    assert_eq!(error(&body), "`../journal` isn't an attempt ID");
    let (status, _, body) = get(&endpoint, &format!("/logs/{ATTEMPT}?from=start")).await;
    assert_eq!(status, 400);
    assert_eq!(
        error(&body),
        "the query takes `from` and `limit`, as numbers of bytes"
    );
}

#[tokio::test]
async fn a_log_that_cant_be_read_is_a_server_error() {
    let (_dir, endpoint) = endpoint();
    std::fs::create_dir(endpoint.log_dir.join(format!("{ATTEMPT}.log"))).unwrap();
    let (status, _, body) = get(&endpoint, &format!("/logs/{ATTEMPT}")).await;
    assert_eq!(status, 500);
    assert!(error(&body).starts_with("worker `w1` can't read the log: "));
}

#[tokio::test]
async fn a_link_or_a_fifo_named_like_a_log_is_never_served() {
    // B62: a task or a local user plants `<uuid>.log`; the endpoint serves logs, not what the
    // worker can read, and doesn't hang on a FIFO no one writes.
    let (dir, endpoint) = endpoint();
    let secret = dir.path().join("secret");
    std::fs::write(&secret, "a private key").unwrap();
    std::os::unix::fs::symlink(&secret, endpoint.log_dir.join(format!("{ATTEMPT}.log"))).unwrap();
    let (status, _, body) = get(&endpoint, &format!("/logs/{ATTEMPT}")).await;
    assert_eq!(status, 500);
    assert!(!String::from_utf8_lossy(&body).contains("a private key"));
    assert!(error(&body).starts_with("worker `w1` can't read the log: "));

    let fifo = "0199f0c2-7b3e-7d10-8000-00000000a002";
    rustix::fs::mkfifoat(
        rustix::fs::CWD,
        endpoint.log_dir.join(format!("{fifo}.log")),
        rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
    )
    .unwrap();
    let answer = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        get(&endpoint, &format!("/logs/{fifo}")),
    )
    .await
    .expect("a FIFO hangs the endpoint");
    assert_eq!(answer.0, 500);
}

#[test]
fn attempt_ids_are_uuids() {
    assert!(is_attempt_id(ATTEMPT));
    assert!(is_attempt_id("0199F0C2-7B3E-7D10-8000-00000000A001"));
    assert!(!is_attempt_id("0199f0c2-7b3e-7d10-8000-00000000a00"));
    assert!(!is_attempt_id("0199f0c2a7b3e-7d10-8000-00000000a001"));
    assert!(!is_attempt_id("parse-etl.log"));
    assert!(!is_attempt_id("../../../../../etc/passwd/xxxxxxxxxxxx"));
    // A moved cleanup's hold (decision 535; agy's fifth review of B304: its log was refused).
    assert!(is_attempt_id(&format!("{ATTEMPT}_1")));
    assert!(!is_attempt_id(&format!("{ATTEMPT}_+1")));
    assert!(!is_attempt_id(&format!("{ATTEMPT}_0")));
}
