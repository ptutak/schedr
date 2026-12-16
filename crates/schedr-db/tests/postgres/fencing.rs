//! Fenced writes, transactions, a takeover and listening.

use pretty_assertions::assert_eq;
use schedr_model::WorkerId;

use super::*;

#[tokio::test]
async fn a_fenced_write_is_refused_once_taken_over_and_its_connection_stays_usable() {
    let db = fresh().await;
    let period = std::time::Duration::from_millis(300);
    assert_eq!(db.take_lease("a", period).await.unwrap(), Some(1));
    let fenced = db.fenced("a", 1);
    fenced
        .worker_seen(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    assert_eq!(db.take_lease("b", period).await.unwrap(), Some(2));
    // More refusals than the pool has connections: each one's connection goes back to it.
    for _ in 0..20 {
        let refused = fenced.worker_seen(&WorkerId::new("w1"), ts(NOW)).await;
        assert!(
            matches!(refused, Err(schedr_db::DbError::NotLeading)),
            "{refused:?}"
        );
    }
    let leading = db.fenced("b", 2);
    for _ in 0..20 {
        leading
            .worker_seen(&WorkerId::new("w1"), ts(NOW))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_holder_named_with_quotes_and_dollars_is_fenced_as_written() {
    // The fence's values are written into the transaction's start as literals.
    let db = fresh().await;
    let holder = r"it's \ $fence$ '; DROP TABLE workers; --";
    let period = std::time::Duration::from_secs(30);
    assert_eq!(db.take_lease(holder, period).await.unwrap(), Some(1));
    db.fenced(holder, 1)
        .worker_seen(&WorkerId::new("w1"), ts(NOW))
        .await
        .unwrap();
    let other = db
        .fenced("it's", 1)
        .worker_seen(&WorkerId::new("w1"), ts(NOW))
        .await;
    assert!(
        matches!(other, Err(schedr_db::DbError::NotLeading)),
        "{other:?}"
    );
}

#[tokio::test]
async fn several_writes_in_one_transaction_commit_together_or_roll_back_on_postgres() {
    let db = fresh().await;
    let trigger = Command::TriggerRun {
        event: None,
        params: None,
        dag_id: sync(),
        planned_for: None,
    };
    Box::pin(db.atomically(async {
        db.insert_command(&trigger, "anna", ts(NOW)).await?;
        db.insert_command(&trigger, "anna", ts(NOW)).await?;
        // The work reads its own writes.
        assert_eq!(db.pending_commands(100).await?.len(), 2);
        Ok::<_, schedr_db::DbError>(())
    }))
    .await
    .unwrap();
    let failed = Box::pin(db.atomically(async {
        db.insert_command(&trigger, "anna", ts(NOW)).await?;
        Err::<(), _>(schedr_db::DbError::NotLeading)
    }))
    .await;
    assert!(failed.is_err());
    assert_eq!(db.pending_commands(100).await.unwrap().len(), 2);
    // A master whose lease was taken over: refused at the start, nothing stored.
    let period = std::time::Duration::from_millis(300);
    assert_eq!(db.take_lease("a", period).await.unwrap(), Some(1));
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    assert_eq!(db.take_lease("b", period).await.unwrap(), Some(2));
    let master = db.fenced("a", 1);
    let refused = Box::pin(master.atomically(async {
        master.insert_command(&trigger, "anna", ts(NOW)).await?;
        Ok::<_, schedr_db::DbError>(())
    }))
    .await;
    assert!(
        matches!(refused, Err(schedr_db::DbError::NotLeading)),
        "{refused:?}"
    );
    // Its connections are all still usable.
    for _ in 0..20 {
        db.insert_command(&trigger, "anna", ts(NOW)).await.unwrap();
    }
}

#[tokio::test]
async fn a_master_stalled_in_a_write_doesnt_block_the_takeover() {
    // B10: a master whose connection stalls between a write's start (the fence, holding the
    // lease's row) and its commit left that transaction open: the standby's takeover waited on
    // the row for as long as the stall lasted (no master at all meanwhile).
    let url = fresh_url().await;
    let limit = std::time::Duration::from_secs(1);
    let master = Database::connect_with_timeout(&url, limit).await.unwrap();
    master.migrate().await.unwrap();
    let standby = Database::connect_with_timeout(&url, limit).await.unwrap();
    let period = std::time::Duration::from_secs(3);
    assert_eq!(master.take_lease("a", period).await.unwrap(), Some(1));
    let fenced = master.fenced("a", 1);
    // A write begun, then the master stalls with its transaction open.
    let stalled = tokio::spawn(async move {
        Box::pin(fenced.atomically(async {
            fenced.worker_seen(&WorkerId::new("w1"), ts(NOW)).await?;
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            Ok::<_, schedr_db::DbError>(())
        }))
        .await
    });
    tokio::time::sleep(period + std::time::Duration::from_millis(500)).await;
    // The lease expired: the standby takes it within a few tries.
    let started = std::time::Instant::now();
    let taken = loop {
        match standby.take_lease("b", period).await {
            Ok(Some(epoch)) => break Some(epoch),
            Ok(None) | Err(schedr_db::DbError::QueryTimeout(_)) => {}
            Err(error) => panic!("{error}"),
        }
        if started.elapsed() > std::time::Duration::from_secs(8) {
            break None;
        }
    };
    assert_eq!(
        taken,
        Some(2),
        "the stalled master's transaction blocked the takeover"
    );
    stalled.abort();
}

#[tokio::test]
async fn straight_to_postgres_the_master_listens_unless_told_not_to() {
    let url = fresh_url().await;
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    // A direct connection keeps its server process: listening is safe.
    let mut y = sqlx::PgConnection::connect(&url).await.unwrap();
    let mut x = sqlx::PgConnection::connect(&url).await.unwrap();
    assert!(
        schedr_db::commands::listening_is_safe(&mut y, &mut x)
            .await
            .unwrap()
    );
    assert!(db.command_notifications().await.unwrap().is_some());
    // Through a separate URL (here the same server).
    let through = db.clone().with_notifications(true, Some(url.clone()));
    assert!(through.command_notifications().await.unwrap().is_some());
    let off = db.with_notifications(false, None);
    assert!(off.command_notifications().await.unwrap().is_none());
}

/// B299: an address for listening that goes silent after the check's two connections ends at the
/// query limit; it held the master's loop for as long as the network did.
#[tokio::test]
async fn a_listening_connection_nobody_answers_ends_at_the_query_limit() {
    let url = fresh_url().await;
    let db = Database::connect(&url).await.unwrap();
    db.migrate().await.unwrap();
    drop(db);
    let (front, rest) = url.rsplit_once('@').unwrap();
    let (server, name) = rest.split_once('/').unwrap();
    let server = server.to_owned();
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let through = format!("{front}@{}/{name}", proxy.local_addr().unwrap());
    tokio::spawn(async move {
        let mut silent = Vec::new();
        for n in 1..=100 {
            let (mut client, _) = proxy.accept().await.unwrap();
            if n > 2 {
                silent.push(client);
                continue;
            }
            let server = server.clone();
            tokio::spawn(async move {
                let mut upstream = tokio::net::TcpStream::connect(server).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
            });
        }
    });
    let limit = std::time::Duration::from_secs(2);
    let db = Database::connect_with_timeout(&url, limit)
        .await
        .unwrap()
        .with_notifications(true, Some(through));
    let listened = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        db.command_notifications(),
    )
    .await
    .expect("given up at the query limit");
    let Err(error) = listened else {
        panic!("listened through a silent address");
    };
    assert!(
        matches!(error, schedr_db::DbError::QueryTimeout(of) if of == limit),
        "{error}"
    );
}
