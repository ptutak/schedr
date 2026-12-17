use super::*;
use schedr_model::WorkId;
use schedr_model::task::{CleanupRun, TaskCleanup};
use serde_json::json;

fn cleanup(handles: &[&str]) -> TaskCleanup {
    TaskCleanup {
        run: CleanupRun::Python,
        timeout_ms: Some(1000),
        retries: 0,
        retry_delay_ms: 0,
        handles: (!handles.is_empty()).then(|| handles.iter().map(ToString::to_string).collect()),
        anywhere: false,
    }
}

fn handle(handle_type: &str, value: serde_json::Value) -> CleanupHandle {
    CleanupHandle {
        handle_type: handle_type.to_owned(),
        value,
    }
}

fn handles(taken: &[&str]) -> AttemptHandles {
    AttemptHandles::new(Some(&cleanup(taken)), Arc::new(MaskSet::new(4)))
}

#[tokio::test]
async fn handles_are_kept_in_registration_order() {
    let handles = handles(&[]);
    handles.add(handle("B", json!({"n": 1}))).await.unwrap();
    handles.add(handle("A", json!({"n": 2}))).await.unwrap();
    let types: Vec<String> = handles.list().into_iter().map(|h| h.handle_type).collect();
    assert_eq!(types, ["B", "A"]);
}

#[tokio::test]
async fn a_task_without_a_cleanup_takes_no_handle() {
    let handles = AttemptHandles::new(None, Arc::new(MaskSet::new(4)));
    assert_eq!(
        handles.add(handle("A", json!({}))).await,
        Err(HandleError::NoCleanup)
    );
}

#[tokio::test]
async fn a_type_the_cleanup_does_not_take_is_refused() {
    let handles = handles(&["ExportJob", "TempDir"]);
    handles.add(handle("TempDir", json!({}))).await.unwrap();
    let error = handles.add(handle("Other", json!({}))).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "handle type `Other` isn't one its cleanup takes (ExportJob, TempDir)"
    );
}

#[tokio::test]
async fn a_secret_in_a_handle_is_masked_before_it_is_kept() {
    let mask = Arc::new(MaskSet::new(4));
    mask.add("etl/db#password", "hunter22");
    let handles = AttemptHandles::new(Some(&cleanup(&[])), mask);
    handles
        .add(handle("Job", json!({"token": "hunter22", "id": "j-1"})))
        .await
        .unwrap();
    assert_eq!(
        handles.list()[0].value,
        json!({"token": "****", "id": "j-1"})
    );
}

#[tokio::test]
async fn handles_over_the_limit_in_all_are_refused_and_the_rest_kept() {
    let handles = handles(&[]);
    let big = "x".repeat(MAX_HANDLES_SIZE / 2);
    handles.add(handle("A", json!(big))).await.unwrap();
    let error = handles.add(handle("A", json!(big))).await.unwrap_err();
    assert!(matches!(error, HandleError::TooLarge { .. }), "{error}");
    assert_eq!(handles.list().len(), 1);
    handles.add(handle("A", json!("small"))).await.unwrap();
}

#[tokio::test]
async fn a_cleanup_registers_no_handle() {
    let handles = handles(&[]);
    handles.close();
    assert_eq!(
        handles.add(handle("A", json!({}))).await,
        Err(HandleError::InCleanup)
    );
}

#[tokio::test]
async fn a_cleanup_taking_no_handles_refuses_them() {
    let cleanup = TaskCleanup {
        handles: Some(Vec::new()),
        ..cleanup(&[])
    };
    let handles = AttemptHandles::new(Some(&cleanup), Arc::new(MaskSet::new(4)));
    assert_eq!(
        handles.add(handle("A", json!({}))).await,
        Err(HandleError::NoneTaken)
    );
}

#[tokio::test]
async fn all_that_was_accepted_can_be_read_back_in_one_message() {
    let handles = handles(&[]);
    let field = "x".repeat(1000);
    let mut accepted = 0;
    while handles
        .add(handle(
            "A",
            json!({"long_field_name": field, "n": accepted}),
        ))
        .await
        .is_ok()
    {
        accepted += 1;
    }
    assert!(accepted > 900, "{accepted}");
    let answer = schedr_model::ctx::CtxAnswer::Handles {
        handles: handles.list(),
    };
    let size = serde_json::to_vec(&answer).unwrap().len();
    assert!(
        size <= schedr_model::ctx::MAX_CTX_MESSAGE_SIZE as usize,
        "{size}"
    );
}

#[tokio::test]
async fn handles_keep_one_order_in_memory_and_in_the_journal() {
    // Registered at once from several connections: a restart must not change the order.
    let dir = tempfile::TempDir::new().unwrap();
    let journal = Journal::new(dir.path().to_path_buf());
    let handles = Arc::new(handles(&[]).journaled(journal.clone(), WorkId::new("a1")));
    let mut adding = tokio::task::JoinSet::new();
    for n in 0..32 {
        let handles = Arc::clone(&handles);
        adding.spawn(async move { handles.add(handle("A", json!({"n": n}))).await });
    }
    while let Some(added) = adding.join_next().await {
        added.unwrap().unwrap();
    }
    assert_eq!(journal.handles(&WorkId::new("a1")).unwrap(), handles.list());
}

#[tokio::test]
async fn each_handle_is_told_on_with_its_place() {
    let told = Arc::new(Mutex::new(Vec::new()));
    let telling = Arc::clone(&told);
    let sink = HandleSink(Arc::new(move |position, handle: &CleanupHandle| {
        telling
            .lock()
            .unwrap()
            .push((position, handle.handle_type.clone()));
    }));
    let handles = handles(&[]).forwarded(sink);
    handles.add(handle("A", json!({}))).await.unwrap();
    handles.add(handle("B", json!({}))).await.unwrap();
    assert_eq!(
        *told.lock().unwrap(),
        [(0, "A".to_owned()), (1, "B".to_owned())]
    );
}

#[test]
fn skipping_counts_from_the_first_handle_however_often_it_is_told() {
    // Codex's review of B255: each try asked again told the same `CLEAN_REST` boundary, and
    // each one dropped more handles, never cleaned.
    let handles = AttemptHandles::restored(
        (0..3).map(|n| handle("Job", json!(n))).collect(),
        Arc::new(MaskSet::new(4)),
    );
    handles.skip(1);
    handles.skip(1);
    handles.skip(0);
    let left: Vec<_> = handles.list().into_iter().map(|h| h.value).collect();
    assert_eq!(left, [json!(1), json!(2)]);
    handles.skip(2);
    assert_eq!(handles.list().len(), 1, "a later boundary leaves out more");
}
