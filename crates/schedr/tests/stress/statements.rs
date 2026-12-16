//! Statements outside a transaction through `PgBouncer`.

use super::*;

/// Scenario 6c: the statements outside a transaction (the lease's, the schema's, the change
/// notifications' check) from two processes' pools at once through `PgBouncer` in transaction
/// mode (B264): unnamed, each was sent in two syncs, and the pooler could bind one on another
/// server connection, the other client's statement there: a panic decoding a row, or
/// "unnamed prepared statement does not exist". Each now runs in a transaction of its own.
#[test]
fn stress_06c_pgbouncer_statements_outside_a_transaction() {
    let direct = postgres_database();
    let bounced = through_pgbouncer(&direct);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let failures = runtime.block_on(async {
        schedr_db::Database::connect(&direct)
            .await
            .unwrap()
            .migrate()
            .await
            .unwrap();
        let mut tasks = Vec::new();
        for _ in 0..2 {
            let db = schedr_db::Database::connect(&bounced).await.unwrap();
            db.create_lease_table().await.unwrap();
            for kind in 0..4 {
                let db = db.clone();
                tasks.push(tokio::spawn(async move {
                    let mut failed = Vec::new();
                    for _ in 0..300 {
                        let done = match kind {
                            0 => db.schema_status().await.map(drop),
                            1 => db
                                .renew_lease("nobody", 1, Duration::from_secs(30))
                                .await
                                .map(drop),
                            2 => db.lease_holder().await.map(drop),
                            _ => db.change_notifications().await.map(drop),
                        };
                        if let Err(error) = done {
                            failed.push(error.to_string());
                        }
                    }
                    failed
                }));
            }
        }
        let mut failures = Vec::new();
        for task in tasks {
            match task.await {
                Ok(failed) => failures.extend(failed),
                Err(panic) => failures.push(format!("a task panicked: {panic}")),
            }
        }
        failures
    });
    assert!(
        failures.is_empty(),
        "{} failures, first: {:?}",
        failures.len(),
        failures.first()
    );
}
