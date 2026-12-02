//! Messages between deployments (decision 543): what this deployment sends waits in its outbox
//! until a postman acks it, and what a postman delivers is stored as an event of this deployment.
//!
//! The outbox keeps no destinations (decision note 66): the postman computes a batch's at each
//! gather and acks each message once every one of them took it; a message not acked is fetched
//! again later. Each row has a next try (decision note 67), so one a destination didn't take
//! waits its turn while newer ones are fetched past it, and the outbox holds at most a count
//! of rows: past it a send is refused, nothing queued dropped.

use jiff::{SignedDuration, Timestamp};
use uuid::Uuid;

use crate::database::{Database, DbError};
use crate::named_events::{NewNamedEvent, wake};
use crate::query::{db_time, from_json, in_tx, on_pool, parse_time, sql, sql_text, to_json};

#[cfg(test)]
mod tests;

/// What a send did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Sent {
    /// Queued: the message as it is stored.
    New(OutboxMessage),
    /// Sent again with its `Idempotency-Key`: the message queued then.
    Again(OutboxMessage),
    /// The key was used for another message.
    KeyTaken,
    /// The outbox holds its most already: this many wait (decision note 67).
    Full(u64),
}

/// A message as the outbox gives it to a postman.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxMessage {
    /// Its envelope ID.
    pub id: String,
    /// Its event's name.
    pub name: String,
    /// Its event's key.
    pub key: String,
    /// Its event's data.
    pub data: serde_json::Value,
    /// When its event happened.
    pub at: Timestamp,
    /// When it was sent.
    pub sent_at: Timestamp,
}

/// How long a message given out waits before it is given out again (decision note 67): `first`
/// after its first try, doubling each try, never more than `most`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retry {
    /// The wait after the first try.
    pub first: SignedDuration,
    /// The longest wait.
    pub most: SignedDuration,
}

impl Retry {
    /// The wait after a message's `tries`-th try (1 for the first).
    #[must_use]
    pub fn after(&self, tries: u32) -> SignedDuration {
        let mut wait = self.first;
        for _ in 1..tries {
            if wait >= self.most {
                break;
            }
            wait = wait.checked_mul(2).unwrap_or(self.most);
        }
        wait.min(self.most)
    }
}

/// An outbox row as read: ID, name, key, data, at, sent at.
type OutboxRow = (String, String, String, String, String, String);

fn outbox_message((id, name, key, data, at, sent_at): OutboxRow) -> Result<OutboxMessage, DbError> {
    Ok(OutboxMessage {
        id,
        name,
        key,
        data: from_json("outbox.data", &data)?,
        at: parse_time("outbox.at", &at)?,
        sent_at: parse_time("outbox.sent_at", &sent_at)?,
    })
}

/// A message a postman delivers here (decision 543): an event in its envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboxMessage<'a> {
    /// Its envelope ID: each envelope is stored once.
    pub id: &'a str,
    /// Its event.
    pub event: NewNamedEvent<'a>,
    /// Its federation: set only when its signature verified, or by its own federation's
    /// postman (decision note 57); none for an unverified message.
    pub federation: Option<&'a str>,
    /// The deployment that sent it, as it names itself (`[messages] sender`).
    pub sender: Option<&'a str>,
}

/// Who an event delivered as a message was posted by, as the events list shows it.
#[must_use]
pub fn delivered_by(federation: Option<&str>, sender: Option<&str>) -> String {
    match (federation, sender) {
        (Some(federation), Some(sender)) => format!("message:{federation}/{sender}"),
        (Some(federation), None) => format!("message:{federation}"),
        (None, _) => "message:unverified".to_owned(),
    }
}

impl Database {
    /// Queues `message` in the outbox for `sent_by` at `now`, once per `request_key` (the
    /// client's `Idempotency-Key`, as a posted event's), unless it already holds `most` rows
    /// (decision note 67): then nothing is queued and [`Sent::Full`] says how many wait. A
    /// message sent again with its key is found even when the outbox is full.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails or the stored message doesn't read;
    /// [`DbError::TransactionFailed`] when its key was taken by other sends and freed by acks
    /// twice while it sent (nothing queued: send it again).
    pub async fn send_message(
        &self,
        message: &NewNamedEvent<'_>,
        sent_by: &str,
        request_key: Option<&str>,
        now: Timestamp,
        most: u64,
    ) -> Result<Sent, DbError> {
        const BY_KEY: &str = "SELECT id{text}, name, key, data{text}, {ts<}at{>ts}, \
            {ts<}sent_at{>ts} FROM outbox WHERE sent_by = $1 AND request_key = $2";
        const COUNT: &str = "SELECT COUNT(*) FROM outbox";
        const INSERT: &str = "INSERT INTO outbox \
            (id, name, key, data, at, sent_at, sent_by, request_key, tries, next_try_at) \
            VALUES ($1{uuid}, $2, $3, $4{json}, $5{ts}, $6{ts}, $7, $8, 0, $6{ts}) \
            ON CONFLICT (sent_by, request_key) WHERE request_key IS NOT NULL DO NOTHING";
        let id = Uuid::now_v7().to_string();
        let data = to_json(message.data);
        // As stored: to the microsecond.
        let queued = OutboxMessage {
            id: id.clone(),
            name: message.name.to_owned(),
            key: message.key.to_owned(),
            data: message.data.clone(),
            at: crate::stored_time(message.at),
            sent_at: crate::stored_time(now),
        };
        let earlier = |row: OutboxRow| -> Result<Sent, DbError> {
            let stored = outbox_message(row)?;
            Ok(
                if stored.name == message.name
                    && stored.key == message.key
                    && &stored.data == message.data
                {
                    Sent::Again(stored)
                } else {
                    Sent::KeyTaken
                },
            )
        };
        let found: Result<Sent, DbError> = in_tx!(self, |tx, backend| {
            let before: Option<OutboxRow> = match request_key {
                Some(request_key) => {
                    crate::query::query_as(sql(backend, BY_KEY))
                        .bind(sent_by)
                        .bind(request_key)
                        .fetch_optional(&mut *tx)
                        .await?
                }
                None => None,
            };
            if let Some(row) = before {
                earlier(row)
            } else {
                let waiting: i64 = crate::query::query_scalar(sql(backend, COUNT))
                    .fetch_one(&mut *tx)
                    .await?;
                let waiting = u64::try_from(waiting).unwrap_or(0);
                if waiting >= most {
                    Ok(Sent::Full(waiting))
                } else {
                    // Twice at most: a row of its key queued by another call since the read
                    // (Postgres) is that one; one acked and gone meanwhile (agy's review of
                    // M5.4b) is queued again, as a send after its delivery would be.
                    let mut sent = None;
                    for _ in 0..2 {
                        let inserted = crate::query::query(sql(backend, INSERT))
                            .bind(&id)
                            .bind(message.name)
                            .bind(message.key)
                            .bind(&data)
                            .bind(db_time(message.at))
                            .bind(db_time(now))
                            .bind(sent_by)
                            .bind(request_key)
                            .execute(&mut *tx)
                            .await?
                            .rows_affected();
                        if inserted == 1 {
                            sent = Some(Ok(Sent::New(queued.clone())));
                            break;
                        }
                        let row: Option<OutboxRow> = crate::query::query_as(sql(backend, BY_KEY))
                            .bind(sent_by)
                            .bind(request_key)
                            .fetch_optional(&mut *tx)
                            .await?;
                        if let Some(row) = row {
                            sent = Some(earlier(row));
                            break;
                        }
                    }
                    // Taken and freed twice meanwhile: nothing queued, never a `New` (agy's second
                    // review of M5.4b); sent again with its key, it is queued then.
                    sent.unwrap_or(Err(DbError::TransactionFailed))
                }
            }
        });
        found
    }

    /// At most `limit` messages not acked whose next try has come by `now`, oldest sent first,
    /// each given its next try by `retry` (decision note 67) in the same transaction: a
    /// postman's batch. On Postgres rows another call is giving out at once are skipped, so two
    /// copies of a postman don't take the same rows.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails or a row doesn't read.
    pub async fn outbox_due(
        &self,
        limit: u32,
        now: Timestamp,
        retry: Retry,
    ) -> Result<Vec<OutboxMessage>, DbError> {
        const DUE: &str = "SELECT id{text}, name, key, data{text}, {ts<}at{>ts}, \
            {ts<}sent_at{>ts}, tries FROM outbox WHERE next_try_at <= $1{ts} \
            ORDER BY sent_at, id LIMIT $2";
        const TRIED: &str = "UPDATE outbox SET tries = $1, next_try_at = $2{ts} \
            WHERE id IN (SELECT value{uuid} FROM {json_each}($3{json}))";
        type Row = (String, String, String, String, String, String, i32);
        let rows: Vec<Row> = in_tx!(self, |tx, backend| {
            let due = match backend {
                crate::backend::Backend::Postgres => format!("{DUE} FOR UPDATE SKIP LOCKED"),
                crate::backend::Backend::Sqlite => DUE.to_owned(),
            };
            let rows: Vec<Row> = crate::query::query_as(sql_text(backend, &due))
                .bind(db_time(now))
                .bind(i64::from(limit))
                .fetch_all(&mut *tx)
                .await?;
            // One statement per number of tries in the batch: their next tries are alike.
            let mut by_tries: std::collections::BTreeMap<i32, Vec<&str>> =
                std::collections::BTreeMap::new();
            for row in &rows {
                by_tries.entry(row.6).or_default().push(row.0.as_str());
            }
            for (tries, ids) in by_tries {
                let tries = tries.saturating_add(1);
                let wait = retry.after(u32::try_from(tries).unwrap_or(u32::MAX));
                let next = now.checked_add(wait).unwrap_or(Timestamp::MAX);
                crate::query::query(sql(backend, TRIED))
                    .bind(tries)
                    .bind(db_time(next))
                    .bind(to_json(&ids))
                    .execute(&mut *tx)
                    .await?;
            }
            rows
        });
        rows.into_iter()
            .map(|(id, name, key, data, at, sent_at, _)| {
                Ok(OutboxMessage {
                    id,
                    name,
                    key,
                    data: from_json("outbox.data", &data)?,
                    at: parse_time("outbox.at", &at)?,
                    sent_at: parse_time("outbox.sent_at", &sent_at)?,
                })
            })
            .collect()
    }

    /// Acks the messages `ids` (decision note 66): every destination of their round took them,
    /// so they leave the outbox. An ID not there (acked before, or never sent) changes nothing.
    /// Gives how many left.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the statement fails.
    pub async fn ack_outbox(&self, ids: &[String]) -> Result<u64, DbError> {
        const ACK: &str =
            "DELETE FROM outbox WHERE id IN (SELECT value{uuid} FROM {json_each}($1{json}))";
        if ids.is_empty() {
            return Ok(0);
        }
        let ids = to_json(&ids);
        let acked = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, ACK))
                .bind(&ids)
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(acked)
    }

    /// How many messages wait in the outbox.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails.
    pub async fn outbox_size(&self) -> Result<u64, DbError> {
        const COUNT: &str = "SELECT COUNT(*) FROM outbox";
        let waiting: i64 = on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, COUNT))
                .fetch_one(pool)
                .await?
        });
        Ok(u64::try_from(waiting).unwrap_or(0))
    }

    /// Deletes at most `batch` messages sent before `before` (the outbox's age cap) that no
    /// postman acked. Gives how many.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the statement fails.
    pub async fn delete_old_outbox(&self, before: Timestamp, batch: u32) -> Result<u64, DbError> {
        const DELETE: &str = "DELETE FROM outbox WHERE id IN (SELECT id FROM outbox \
            WHERE sent_at < $1{ts} ORDER BY sent_at, id LIMIT $2)";
        let before = db_time(before);
        let deleted = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, DELETE))
                .bind(&before)
                .bind(i64::from(batch))
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(deleted)
    }

    /// Stores what a postman delivers (decision 543), in one transaction, at `now`: each
    /// message an event of this deployment, never `local` (decision note 65), with its
    /// federation and sender, and each envelope once (the postman's copies dropped, decision
    /// 543). What waits for their names is woken as for a posted event. Gives how many were new.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails.
    pub async fn receive_messages(
        &self,
        messages: &[InboxMessage<'_>],
        now: Timestamp,
    ) -> Result<u64, DbError> {
        const INSERT: &str = "INSERT INTO named_events (id, name, key, data, at, posted_at, \
            posted_by, request_key, announced, local, federation, sender, envelope_id) \
            VALUES ($1{uuid}, $2, $3, $4{json}, $5{ts}, $6{ts}, $7, NULL, $8, $9, $10, $11, \
            $12{uuid}) ON CONFLICT (envelope_id) WHERE envelope_id IS NOT NULL DO NOTHING";
        if messages.is_empty() {
            return Ok(0);
        }
        let mut woke = (false, false);
        let stored = in_tx!(self, crate::query::BATCH_LIMITS, |tx, backend| {
            let mut stored = 0;
            // Each name woken once, after its events are in (agy's review of M5.4b).
            let mut names = std::collections::BTreeSet::new();
            for message in messages {
                let inserted = crate::query::query(sql(backend, INSERT))
                    .bind(Uuid::now_v7().to_string())
                    .bind(message.event.name)
                    .bind(message.event.key)
                    .bind(to_json(message.event.data))
                    .bind(db_time(message.event.at))
                    .bind(db_time(now))
                    .bind(delivered_by(message.federation, message.sender))
                    // Announced by the master's round (EVENT_POSTED, M5.2i8), as a posted one.
                    .bind(false)
                    .bind(false)
                    .bind(message.federation)
                    .bind(message.sender)
                    .bind(message.id)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();
                if inserted == 1 {
                    stored += 1;
                    names.insert(message.event.name);
                }
            }
            for name in names {
                let (listeners, waiters) = wake!(tx, backend, name);
                woke = (woke.0 || listeners, woke.1 || waiters);
            }
            stored
        });
        self.tell_woken(woke).await;
        Ok(stored)
    }
}
