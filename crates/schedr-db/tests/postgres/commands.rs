//! Commands written, decided and read back.

use pretty_assertions::assert_eq;

use super::*;

#[tokio::test]
async fn commands_are_written_decided_and_read_back() {
    let db = fresh().await;
    let id = db
        .insert_command(
            &Command::TriggerRun {
                event: None,
                params: None,
                dag_id: sync(),
                planned_for: Some(ts("2026-10-15T01:00:00Z")),
            },
            "anna",
            ts(NOW),
        )
        .await
        .unwrap();
    let pending = db.pending_commands(100).await.unwrap();
    assert_eq!(pending[0].id, id);
    assert!(pending[0].command.is_ok());
    let result = json!({"run_id": "r1"});
    assert!(
        db.decide_command(&id, CommandStatus::Applied, None, Some(&result), ts(NOW))
            .await
            .unwrap()
    );
    let record = db.command(&id).await.unwrap().unwrap();
    assert_eq!(
        (record.status, record.result),
        (CommandStatus::Applied, Some(result))
    );
    assert_eq!(record.requested_at, ts(NOW));
}
