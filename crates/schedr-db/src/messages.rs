//! Messages between deployments (decision 543): what this deployment sends waits in its outbox
//! until a postman acks it, and what a postman delivers is stored as an event of this deployment.
//!
//! The outbox keeps no destinations (decision note 66): the postman computes a batch's at each
//! gather and acks each message once every one of them took it; a message not acked is fetched
//! again later. Each row has a next try (decision note 67), so one a destination didn't take
//! waits its turn while newer ones are fetched past it, and the outbox holds at most a count
//! of rows: past it a send is refused, nothing queued dropped.

use jiff::{SignedDuration, Timestamp};
use schedr_model::RunId;
use schedr_model::annotations::Annotations;
use uuid::Uuid;

use crate::database::{Database, DbError};
use crate::named_events::NewNamedEvent;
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
    /// What it is annotated with, for programs carrying it on a bus (decision 556).
    pub annotations: Annotations,
    /// When its event happened.
    pub at: Timestamp,
    /// When it was sent.
    pub sent_at: Timestamp,
}

/// A message to send: an event with its annotations (decision 556).
#[derive(Debug, Clone, Copy)]
pub struct NewMessage<'a> {
    /// The event.
    pub event: &'a NewNamedEvent<'a>,
    /// Its annotations.
    pub annotations: &'a Annotations,
}

impl<'a> From<&'a NewNamedEvent<'a>> for NewMessage<'a> {
    /// The event with no annotations.
    fn from(event: &'a NewNamedEvent<'a>) -> Self {
        Self {
            event,
            annotations: &schedr_model::annotations::NONE,
        }
    }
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

/// An outbox row as read: ID, name, key, data, annotations, at, sent at.
type OutboxRow = (String, String, String, String, String, String, String);

fn outbox_message(
    (id, name, key, data, annotations, at, sent_at): OutboxRow,
) -> Result<OutboxMessage, DbError> {
    Ok(OutboxMessage {
        id,
        name,
        key,
        data: from_json("outbox.data", &data)?,
        annotations: from_json("outbox.annotations", &annotations)?,
        at: parse_time("outbox.at", &at)?,
        sent_at: parse_time("outbox.sent_at", &sent_at)?,
    })
}

/// The run, task and map index of a task's sender identity
/// (`task:<dag>/<run>/<task>[<index>]`, as the task API names it); none for anyone else. Read
/// from the right: a DAG ID may hold `/`, a run ID and a task ID never (Grok's review of M5.4d).
fn sending_task(sent_by: &str) -> Option<(&str, &str, Option<i32>)> {
    let rest = sent_by.strip_prefix("task:")?;
    let (rest, task) = rest.rsplit_once('/')?;
    let (dag, run) = rest.rsplit_once('/')?;
    let (task, index) = match task.strip_suffix(']').and_then(|t| t.rsplit_once('[')) {
        Some((task, index)) => (task, Some(index.parse::<i32>().ok().filter(|i| *i >= 0)?)),
        None => (task, None),
    };
    (!dag.is_empty() && crate::canonical_uuid(run).is_some() && !task.is_empty())
        .then_some((run, task, index))
}

/// Whose a postman's lease on this outbox is (decision note 80).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PostmanLease {
    /// This copy holds it, until then.
    Taken {
        /// When it ends unless renewed.
        until: Timestamp,
    },
    /// Another copy holds it.
    HeldBy {
        /// That copy's UUID.
        holder: String,
        /// When its lease ends.
        until: Timestamp,
    },
}

/// A name or prefix this deployment listens to, with what it takes (decision note 80).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listener {
    /// A name, or a prefix ending with `.`.
    pub listened: String,
    /// Its `messages=`.
    pub messages: schedr_model::messages::Accepts,
}

/// A postman fetching this outbox, as its lease row has it (decision note 80): the Deployments
/// page draws a link from this deployment to it (decision note 94).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostmanSeen {
    /// Its id (`[postman] id`).
    pub postman: String,
    /// The copy holding its lease.
    pub holder: String,
    /// Its federation, as it said.
    pub federation: Option<String>,
    /// Its version, as it said.
    pub version: String,
    /// When it last fetched.
    pub seen_at: Timestamp,
}

/// A copy's latest report of its postman (decision notes 90, 94 and 95), as it came.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredReport {
    /// The postman's id.
    pub postman: String,
    /// The copy that sent it.
    pub copy: String,
    /// The report, JSON as the mailbox checked it.
    pub report: String,
    /// When it came.
    pub received_at: Timestamp,
}

/// What a delivery did (decision note 54: what no DAG takes is dropped, counted).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Received {
    /// Stored as events.
    pub stored: u64,
    /// Stored before: the postman's copies (decision 543), or a sender's repeat of a key.
    pub repeated: u64,
    /// No current DAG takes it: its name not listened to, or its stamp not in their
    /// `messages=` (decision note 54).
    pub unaccepted: u64,
    /// Stored before, pushed out by these past `[messages] inbox_per_sender` of their name and
    /// sender, the oldest first (decision note 58).
    pub pushed_out: u64,
}

/// A listener stored at parse (`event_listeners`): the name or prefix and the `messages=`.
fn listener(
    listened: String,
    messages: &str,
) -> Result<(schedr_model::task::EventOf, schedr_model::messages::Accepts), DbError> {
    let bad = |reason: String| DbError::InvalidData {
        what: "event_listeners.listened",
        reason,
    };
    let of = if listened.ends_with('.') {
        schedr_model::task::EventOf::Prefix(
            schedr_model::EventPrefix::new(listened).map_err(|e| bad(e.to_string()))?,
        )
    } else {
        schedr_model::task::EventOf::Name(
            schedr_model::EventName::new(listened).map_err(|e| bad(e.to_string()))?,
        )
    };
    Ok((
        of,
        crate::query::from_json("event_listeners.messages", messages)?,
    ))
}

/// A message a postman delivers here (decision 543): an event in its envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboxMessage<'a> {
    /// Its envelope ID: each envelope is stored once.
    pub id: &'a str,
    /// Its event.
    pub event: NewNamedEvent<'a>,
    /// Who sent it, as the postman stamped it (decision note 75).
    pub from: Sender<'a>,
}

/// What some DAG takes of `messages`, in their order (decision note 54: a name or prefix
/// listened to, its stamp taken by that `EventNamed`'s `messages=`): each with its new event's
/// ID and the names and prefixes listened to that take it.
fn taken_of<'m, 'l>(
    messages: &'m [InboxMessage<'m>],
    listeners: &'l [(schedr_model::task::EventOf, schedr_model::messages::Accepts)],
) -> Vec<(
    String,
    &'m InboxMessage<'m>,
    Vec<&'l schedr_model::task::EventOf>,
)> {
    let mut taken = Vec::new();
    for message in messages {
        let (federation, sender, own) = message.from.columns();
        let origin = schedr_model::messages::Origin {
            local: false,
            federation,
            sender,
            own,
        };
        let name = message.event.name;
        let taking: Vec<&schedr_model::task::EventOf> = listeners
            .iter()
            .filter(|(of, accepts)| of.matches(name) && accepts.takes(&origin))
            .map(|(of, _)| of)
            .collect();
        if !taking.is_empty() {
            taken.push((Uuid::now_v7().to_string(), message, taking));
        }
    }
    taken
}

/// The statement storing `rows` delivered messages as events, 13 values each, the first copy of
/// an envelope or of a sender's key kept; it returns the IDs of the rows it stored.
fn delivered_insert(rows: usize) -> String {
    let values: Vec<String> = (0..rows)
        .map(|i| {
            let n = i * 13;
            format!(
                "(${}{{uuid}}, ${}, ${}, ${}{{json}}, ${}{{ts}}, ${}{{ts}}, ${}, NULL, ${}, ${}, \
                 ${}, ${}, ${}, ${}{{uuid}})",
                n + 1,
                n + 2,
                n + 3,
                n + 4,
                n + 5,
                n + 6,
                n + 7,
                n + 8,
                n + 9,
                n + 10,
                n + 11,
                n + 12,
                n + 13
            )
        })
        .collect();
    format!(
        "INSERT INTO named_events (id, name, key, data, at, posted_at, posted_by, request_key, \
         announced, local, federation, sender, own, envelope_id) VALUES {} ON CONFLICT DO NOTHING \
         RETURNING id{{text}}",
        values.join(", ")
    )
}

/// Who sent a message, as the delivering postman stamps it (decision note 75).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sender<'a> {
    /// Its signature unverified: no federation, no sender.
    Unverified,
    /// A verified sender.
    Verified {
        /// Its federation.
        federation: &'a str,
        /// The deployment, by its `[messages] sender`.
        sender: &'a str,
        /// Of the delivering postman's own federation.
        own: bool,
    },
}

impl Sender<'_> {
    /// Who an event delivered as a message was posted by, as the events list shows it.
    #[must_use]
    pub fn posted_by(&self) -> String {
        match self {
            Self::Verified {
                federation, sender, ..
            } => format!("message:{federation}/{sender}"),
            Self::Unverified => "message:unverified".to_owned(),
        }
    }

    /// Its federation, sender and whether of the postman's own, as stored.
    #[must_use]
    pub const fn columns(&self) -> (Option<&str>, Option<&str>, bool) {
        match *self {
            Self::Verified {
                federation,
                sender,
                own,
            } => (Some(federation), Some(sender), own),
            Self::Unverified => (None, None, false),
        }
    }
}

/// The most messages of one name (or prefix) and sender a delivery pushes out: a cap lowered
/// on a full inbox drains over deliveries, never one transaction of thousands (agy's review of
/// M5.4c).
const PUSHED_OUT_A_DELIVERY: i64 = 1000;

/// Which messages a sender's cap counts together, by their name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Names {
    /// Those of one name.
    One,
    /// Those of every name under a prefix (decision note 76).
    UnderPrefix,
}

/// Whose messages a cap counts together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Senders {
    /// One verified sender's, its federation and sender bound as `$4` and `$5`.
    OneVerified,
    /// Every unverified one's.
    AllUnverified,
}

/// The query for the messages past the cap, oldest first, of `names` and `senders`. Plain equalities on the index
/// `named_events_by_sender`, its predicate written as the backend's index has it.
fn past_cap(backend: crate::Backend, names: Names, senders: Senders) -> String {
    // The group's condition on the table named `t`.
    let group = |t: &str| {
        let not_local = if backend == crate::Backend::Postgres {
            format!("NOT {t}.local")
        } else {
            format!("{t}.local = 0")
        };
        let of = match names {
            Names::UnderPrefix => format!(
                "{t}.name >= $1 AND {t}.name < {} AND substr({t}.name, 1, length($1)) = $1",
                crate::named_events::prefix_end("$1")
            ),
            Names::One => format!("{t}.name = $1"),
        };
        let from = match senders {
            Senders::OneVerified => format!("{t}.federation = $4 AND {t}.sender = $5"),
            Senders::AllUnverified => format!("{t}.federation IS NULL AND {t}.sender IS NULL"),
        };
        format!("{not_local} AND {of} AND {from}")
    };
    // The oldest past the cap, at most `$3`: below the cap's newest `$2` (the cutoff, its
    // `posted_at` and `id`), oldest first (agy's second review of M5.4c: an offset from the
    // newest took the newest of those past it).
    format!(
        "SELECT n.id{{text}} FROM named_events n JOIN (SELECT c.posted_at, c.id \
         FROM named_events c WHERE {} ORDER BY c.posted_at DESC, c.id DESC LIMIT 1 \
         OFFSET $2 - 1) cut ON n.posted_at < cut.posted_at \
         OR (n.posted_at = cut.posted_at AND n.id < cut.id) \
         WHERE {} AND {} ORDER BY n.posted_at, n.id LIMIT $3",
        group("c"),
        group("n"),
        crate::named_events::NOT_HANDED
    )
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
        message: impl Into<NewMessage<'_>>,
        sent_by: &str,
        request_key: Option<&str>,
        now: Timestamp,
        most: u64,
    ) -> Result<Sent, DbError> {
        const BY_KEY: &str = "SELECT id{text}, name, key, data{text}, annotations{text}, {ts<}at{>ts}, \
            {ts<}sent_at{>ts} FROM outbox WHERE sent_by = $1 AND request_key = $2";
        const COUNT: &str = "SELECT COUNT(*) FROM outbox";
        const INSERT: &str = "INSERT INTO outbox \
            (id, name, key, data, at, sent_at, sent_by, request_key, tries, next_try_at, \
            annotations) \
            VALUES ($1{uuid}, $2, $3, $4{json}, $5{ts}, $6{ts}, $7, $8, 0, $6{ts}, $9{json}) \
            ON CONFLICT (sent_by, request_key) WHERE request_key IS NOT NULL DO NOTHING";
        let NewMessage {
            event: message,
            annotations,
        } = message.into();
        let id = Uuid::now_v7().to_string();
        let data = to_json(message.data);
        let annotated = to_json(annotations);
        // As stored: to the microsecond.
        let queued = OutboxMessage {
            id: id.clone(),
            name: message.name.to_owned(),
            key: message.key.to_owned(),
            data: message.data.clone(),
            annotations: annotations.clone(),
            at: crate::stored_time(message.at),
            sent_at: crate::stored_time(now),
        };
        let earlier = |row: OutboxRow| -> Result<Sent, DbError> {
            let stored = outbox_message(row)?;
            Ok(
                if stored.name == message.name
                    && stored.key == message.key
                    && &stored.data == message.data
                    && &stored.annotations == annotations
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
                            .bind(&annotated)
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
        const DUE: &str = "SELECT id{text}, name, key, data{text}, annotations{text}, \
            {ts<}at{>ts}, {ts<}sent_at{>ts}, tries FROM outbox WHERE next_try_at <= $1{ts} \
            ORDER BY sent_at, id LIMIT $2";
        const TRIED: &str = "UPDATE outbox SET tries = $1, next_try_at = $2{ts} \
            WHERE id IN (SELECT value{uuid} FROM {json_each}($3{json}))";
        type Row = (String, String, String, String, String, String, String, i32);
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
                by_tries.entry(row.7).or_default().push(row.0.as_str());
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
            .map(|(id, name, key, data, annotations, at, sent_at, _)| {
                outbox_message((id, name, key, data, annotations, at, sent_at))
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
        self.ack_outbox_unheard(ids, &[], Timestamp::now()).await
    }

    /// Acks the messages `ids` as [`Self::ack_outbox`] does; those of them in `unheard` had no
    /// listener anywhere (decision note 68): each one a task sent gets a line in its run's
    /// timeline at `now` ("message `orders.paid` had no listener"), so a name nobody listens to
    /// shows. The lines are best effort, as every timeline line is.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the ack's statements fail.
    pub async fn ack_outbox_unheard(
        &self,
        ids: &[String],
        unheard: &[String],
        now: Timestamp,
    ) -> Result<u64, DbError> {
        // One statement: a line only for a row this ack removed, so two acks of one message
        // at once (two webservers) write one (agy's review of M5.4d).
        const ACK: &str = "DELETE FROM outbox \
            WHERE id IN (SELECT value{uuid} FROM {json_each}($1{json})) \
            RETURNING id{text}, name, sent_by";
        if ids.is_empty() {
            return Ok(0);
        }
        let unheard: std::collections::HashSet<&str> = unheard.iter().map(String::as_str).collect();
        let ids = to_json(&ids);
        let removed: Vec<(String, String, String)> = in_tx!(self, |tx, backend| {
            crate::query::query_as(sql(backend, ACK))
                .bind(&ids)
                .fetch_all(&mut *tx)
                .await?
        });
        let acked = u64::try_from(removed.len()).unwrap_or(u64::MAX);
        let lines: Vec<crate::timeline::TimelineLine> = removed
            .iter()
            .filter(|(id, _, _)| unheard.contains(id.as_str()))
            .filter_map(|(_, name, sent_by)| {
                let (run_id, task, map_index) = sending_task(sent_by)?;
                Some(crate::timeline::TimelineLine {
                    about: crate::timeline::About::Run {
                        run_id: RunId::from(run_id),
                        task: Some((task.to_owned(), map_index)),
                    },
                    at: now,
                    level: crate::timeline::Level::Warning,
                    message: format!(
                        "message `{name}` had no listener: no deployment's DAGs take it"
                    ),
                })
            })
            .collect();
        if !lines.is_empty()
            && let Err(error) = self.add_timeline(&lines).await
        {
            tracing::warn!(%error, "a message with no listener: its timeline line not written");
        }
        Ok(acked)
    }

    /// Takes or renews the lease of postman `postman` on this outbox for its copy `copy`, until
    /// `now + hold`, unless another copy holds it past `now` (decision note 80: copies of one
    /// postman split their sources, for the work only); either way keeps what the postman says
    /// of itself, `federation` and `version`, as of `now`. One statement, so two copies asking
    /// at once see one holder. A postman not seen since `forget_before` is forgotten (agy's
    /// review of M5.4d: a row per postman id ever used stayed).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the statement fails or its row doesn't read.
    pub async fn take_postman_lease(
        &self,
        postman: &str,
        copy: &str,
        introduction: (Option<&str>, &str),
        now: Timestamp,
        (hold, forget_before): (SignedDuration, Timestamp),
    ) -> Result<PostmanLease, DbError> {
        const FORGET: &str = "DELETE FROM postman_leases WHERE seen_at < $1{ts}";
        // The holder changes only when it is this copy or its lease is over.
        const TAKE: &str = "INSERT INTO postman_leases (postman, holder, held_until, \
            federation, version, seen_at) VALUES ($1, $2, $3{ts}, $4, $5, $6{ts}) \
            ON CONFLICT (postman) DO UPDATE SET \
            holder = CASE WHEN postman_leases.holder = excluded.holder \
                OR postman_leases.held_until <= excluded.seen_at \
                THEN excluded.holder ELSE postman_leases.holder END, \
            held_until = CASE WHEN postman_leases.holder = excluded.holder \
                OR postman_leases.held_until <= excluded.seen_at \
                THEN excluded.held_until ELSE postman_leases.held_until END, \
            federation = excluded.federation, version = excluded.version, \
            seen_at = excluded.seen_at \
            RETURNING holder, {ts<}held_until{>ts}";
        let (federation, version) = introduction;
        let until = now.checked_add(hold).unwrap_or(Timestamp::MAX);
        let (holder, held_until): (String, String) = in_tx!(self, |tx, backend| {
            // Never before 1970: Postgres takes no year -9999 (`Timestamp::MIN`, "forget none").
            crate::query::query(sql(backend, FORGET))
                .bind(db_time(forget_before.max(Timestamp::UNIX_EPOCH)))
                .execute(&mut *tx)
                .await?;
            crate::query::query_as(sql(backend, TAKE))
                .bind(postman)
                .bind(copy)
                .bind(db_time(until))
                .bind(federation)
                .bind(version)
                .bind(db_time(now))
                .fetch_one(&mut *tx)
                .await?
        });
        let held_until = parse_time("postman_leases.held_until", &held_until)?;
        Ok(if holder == copy {
            PostmanLease::Taken { until: held_until }
        } else {
            PostmanLease::HeldBy {
                holder,
                until: held_until,
            }
        })
    }

    /// What this deployment listens to (decision note 80: a postman's destinations): each name
    /// or prefix of its current DAGs with the `messages=` it was given, once each, in order.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or a row doesn't read.
    pub async fn listening(&self) -> Result<Vec<Listener>, DbError> {
        const LISTENERS: &str = "SELECT DISTINCT listened, messages{text} FROM event_listeners";
        let mut rows: Vec<(String, String)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, LISTENERS))
                .fetch_all(pool)
                .await?
        });
        rows.sort();
        rows.dedup();
        rows.into_iter()
            .map(|(listened, messages)| {
                let (_, accepts) = listener(listened.clone(), &messages)?;
                Ok(Listener {
                    listened,
                    messages: accepts,
                })
            })
            .collect()
    }

    /// Keeps `report`, JSON, as copy `copy` of postman `postman`'s latest, received at `now`
    /// (decision notes 90 and 95); reports received before `forget_before` are forgotten.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails.
    pub async fn keep_postman_report(
        &self,
        (postman, copy): (&str, &str),
        report: &str,
        now: Timestamp,
        forget_before: Timestamp,
    ) -> Result<(), DbError> {
        const FORGET: &str = "DELETE FROM postman_reports WHERE received_at < $1{ts}";
        const KEEP: &str = "INSERT INTO postman_reports (postman, copy, report, received_at) \
            VALUES ($1, $2, $3, $4{ts}) ON CONFLICT (postman, copy) DO UPDATE SET \
            report = excluded.report, received_at = excluded.received_at";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, FORGET))
                .bind(db_time(forget_before.max(Timestamp::UNIX_EPOCH)))
                .execute(&mut *tx)
                .await?;
            crate::query::query(sql(backend, KEEP))
                .bind(postman)
                .bind(copy)
                .bind(report)
                .bind(db_time(now))
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }

    /// The postmen fetching this outbox and every report kept (decision note 94), each by
    /// postman and copy.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a query fails or a time doesn't read.
    pub async fn postmen(&self) -> Result<(Vec<PostmanSeen>, Vec<StoredReport>), DbError> {
        const SEEN: &str = "SELECT postman, holder, federation, version, {ts<}seen_at{>ts} \
            FROM postman_leases ORDER BY postman";
        const REPORTS: &str = "SELECT postman, copy, report, {ts<}received_at{>ts} \
            FROM postman_reports ORDER BY postman, copy";
        type Seen = (String, String, Option<String>, String, String);
        type Report = (String, String, String, String);
        let seen: Vec<Seen> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, SEEN))
                .fetch_all(pool)
                .await?
        });
        let reports: Vec<Report> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, REPORTS))
                .fetch_all(pool)
                .await?
        });
        let seen = seen
            .into_iter()
            .map(|(postman, holder, federation, version, at)| {
                Ok(PostmanSeen {
                    postman,
                    holder,
                    federation,
                    version,
                    seen_at: parse_time("postman_leases.seen_at", &at)?,
                })
            })
            .collect::<Result<_, DbError>>()?;
        let reports = reports
            .into_iter()
            .map(|(postman, copy, report, at)| {
                Ok(StoredReport {
                    postman,
                    copy,
                    report,
                    received_at: parse_time("postman_reports.received_at", &at)?,
                })
            })
            .collect::<Result<_, DbError>>()?;
        Ok((seen, reports))
    }

    /// When the outbox's oldest message was sent; none while it is empty (decision note 83: its
    /// age says a postman isn't taking them, where its size says nothing).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the time doesn't read.
    pub async fn outbox_oldest(&self) -> Result<Option<Timestamp>, DbError> {
        const OLDEST: &str = "SELECT {ts<}MIN(sent_at){>ts} FROM outbox";
        let oldest: Option<String> = on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, OLDEST))
                .fetch_one(pool)
                .await?
        });
        oldest
            .map(|at| parse_time("outbox.sent_at", &at))
            .transpose()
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
    /// message some current DAG takes (decision note 54: its name or a prefix listened to, and
    /// its stamp taken by that `EventNamed`'s `messages=`) an event of this deployment, never
    /// `local` (decision note 65), with its federation, sender and `own` (decision note 75),
    /// each envelope once (the postman's copies dropped, decision 543); the others dropped,
    /// counted. Past `per_sender` of one name from one sender (every unverified one counted as
    /// one), the oldest go (decision note 58), but one a waiting step works on. What waits for
    /// their names is woken as for a posted event.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails, or a listener stored doesn't read.
    pub async fn receive_messages(
        &self,
        messages: &[InboxMessage<'_>],
        now: Timestamp,
        per_sender: std::num::NonZeroU64,
    ) -> Result<Received, DbError> {
        const LISTENERS: &str = "SELECT listened, messages{text} FROM event_listeners";
        // Many rows a statement, not one each (the user, 2026-12-05); 13 values a row keeps a
        // statement within SQLite's and Postgres's limits on them.
        const ROWS_PER_STATEMENT: usize = 500;
        // Never 0, so the cutoff is a row (agy's third review of M5.4c: `OFFSET -1`).
        let cap = i64::try_from(per_sender.get()).unwrap_or(i64::MAX);
        if messages.is_empty() {
            return Ok(Received::default());
        }
        let mut woke = crate::named_events::Woken::default();
        // Inside a scope: what it woke is told once it committed, also when the commit's
        // answer was lost (agy's fourth review of M5.5d2).
        let received = self
            .waking(async {
                let done = in_tx!(self, crate::query::BATCH_LIMITS, |tx, backend| {
                    let rows: Vec<(String, String)> =
                        crate::query::query_as(sql(backend, LISTENERS))
                            .fetch_all(&mut *tx)
                            .await?;
                    let listeners = rows
                        .into_iter()
                        .map(|(listened, messages)| listener(listened, &messages))
                        .collect::<Result<Vec<_>, _>>()?;
                    let mut received = Received::default();
                    // Each name woken once, after its events are in (agy's review of M5.4b).
                    let mut names = std::collections::BTreeSet::new();
                    // Each name and sender's cap, and each listened prefix and sender's (decision note 76).
                    let mut groups = std::collections::BTreeSet::new();
                    let taken = taken_of(messages, &listeners);
                    received.unaccepted =
                        u64::try_from(messages.len() - taken.len()).unwrap_or(u64::MAX);
                    // In the delivery's order, a statement at a time, so the first copy of an envelope
                    // or of a sender's key is the one kept, as row by row; the IDs it returns are the
                    // rows it stored, the rest repeats.
                    let mut inserted = std::collections::HashSet::new();
                    for chunk in taken.chunks(ROWS_PER_STATEMENT) {
                        let text = delivered_insert(chunk.len());
                        let mut insert = crate::query::query_scalar(sql_text(backend, &text));
                        for (id, message, _) in chunk {
                            let (federation, sender, own) = message.from.columns();
                            insert = insert
                                .bind(id.as_str())
                                .bind(message.event.name)
                                .bind(message.event.key)
                                .bind(to_json(message.event.data))
                                .bind(db_time(message.event.at))
                                .bind(db_time(now))
                                .bind(message.from.posted_by())
                                // Announced by the master's round (EVENT_POSTED, M5.2i8), as a posted one.
                                .bind(false)
                                .bind(false)
                                .bind(federation)
                                .bind(sender)
                                .bind(own)
                                .bind(message.id);
                        }
                        let ids: Vec<String> = insert.fetch_all(&mut *tx).await?;
                        inserted.extend(ids);
                    }
                    for (id, message, taking) in &taken {
                        if !inserted.contains(id) {
                            received.repeated += 1;
                            // Its first delivery's commit answer may have been lost before its wake
                            // was woken again (agy's third review of M5.5d2).
                            woke.again(message.event.name);
                            continue;
                        }
                        let (federation, sender, _) = message.from.columns();
                        let name = message.event.name;
                        received.stored += 1;
                        names.insert(name);
                        groups.insert(((name, Names::One), federation, sender));
                        for of in taking {
                            if let schedr_model::task::EventOf::Prefix(prefix) = of {
                                groups.insert((
                                    (prefix.as_str(), Names::UnderPrefix),
                                    federation,
                                    sender,
                                ));
                            }
                        }
                    }
                    for ((of, names), federation, sender) in groups {
                        let senders = if federation.is_some() {
                            Senders::OneVerified
                        } else {
                            Senders::AllUnverified
                        };
                        let past = past_cap(backend, names, senders);
                        let query = crate::query::query_scalar(sql_text(backend, &past))
                            .bind(of)
                            .bind(cap)
                            .bind(PUSHED_OUT_A_DELIVERY);
                        let query = match (federation, sender) {
                            (Some(federation), Some(sender)) => query.bind(federation).bind(sender),
                            _ => query,
                        };
                        let ids: Vec<String> = query.fetch_all(&mut *tx).await?;
                        received.pushed_out +=
                            crate::named_events::forget_named!(tx, backend, &ids);
                    }
                    // Every name at once (agy's fourth review of M5.5d2).
                    let names: std::collections::BTreeSet<String> =
                        names.into_iter().map(str::to_owned).collect();
                    crate::named_events::wake_many!(tx, backend, &names, &mut woke);
                    received
                });
                self.tell_woken(std::mem::take(&mut woke)).await;
                Ok(done)
            })
            .await?;
        Ok(received)
    }
}
