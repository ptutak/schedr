//! Parcels between deployments (decision 549, decision notes 101 and 102): addressed data,
//! confirmed and resent, as TCP beside the events' UDP.
//!
//! The sending side keeps each Parcel in `parcels_out` until the receipt its sender waits for
//! arrives or its deadline passes, and gives a postman its repeats: the whole Parcel until
//! `delivered`, a probe after. The receiving side stores a Parcel once by ID in a depot, or a
//! reply in the reply box of the Parcel it answers, and answers every Parcel, repeat or probe
//! with the Parcel's state, or a hint (`not here`, `full`): only presence is proven. A read or
//! expired Parcel keeps its row, its data cleared, until its sender's deadline and a margin
//! (decision note 101), so a late repeat is never stored again.

use jiff::{SignedDuration, Timestamp};

use crate::database::{Database, DbError};
use crate::messages::Retry;
use crate::query::{db_time, from_json, in_tx, parse_time, sql, sql_text, to_json};

mod received;
#[cfg(test)]
mod tests;

pub use received::{DepotReader, KeptReceipt};

/// Which receipt stops a sent Parcel's repeats (decision 549).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Awaits {
    /// A depot stored it.
    Delivered,
    /// A run there settled it.
    Read,
}

impl Awaits {
    pub(crate) fn parse(text: &str) -> Result<Self, DbError> {
        match text {
            "delivered" => Ok(Self::Delivered),
            "read" => Ok(Self::Read),
            other => Err(DbError::InvalidData {
                what: "parcels_out.awaits",
                reason: format!("`{other}`"),
            }),
        }
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Delivered => "delivered",
            Self::Read => "read",
        }
    }

    /// Whether `state` ends the repeats of a Parcel waiting for this (agy's third review of
    /// M5.5c): any state at or past `delivered` for `Delivered` (a lost `delivered` followed by
    /// `partly_read` too); `read` or `expired` for `Read` (`partly_read` probes on).
    pub(crate) fn met_by(self, state: OutState) -> bool {
        match self {
            Self::Delivered => state >= OutState::Delivered,
            Self::Read => matches!(state, OutState::Read | OutState::Expired),
        }
    }
}

/// The bounds on a received Parcel's deadline: kept until it and `skew` (a clock-skew margin,
/// decision note 101); a new one whose deadline lies further than `longest_wait` and `skew` from
/// its arrival refused (`[parcels] longest_wait`, decision note 109).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Deadlines {
    /// The clock-skew margin.
    pub skew: SignedDuration,
    /// The furthest a new Parcel's deadline may lie from its arrival, past the margin.
    pub longest_wait: SignedDuration,
}

/// Where a sent Parcel stands, as its receipts say: it only moves forward.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum OutState {
    /// No `delivered` receipt yet.
    Sending,
    /// A depot stored it.
    Delivered,
    /// Some DAGs' copies read, not all (`ReadBy::All`, decision note 107); never `expired`
    /// after it.
    PartlyRead,
    /// Its depot's rule met (`parcels/depots/read-by`).
    Read,
    /// It aged out unread, or came back too many times.
    Expired,
}

impl OutState {
    pub(crate) fn parse(text: &str) -> Result<Self, DbError> {
        Ok(match text {
            "sending" => Self::Sending,
            "delivered" => Self::Delivered,
            "partly_read" => Self::PartlyRead,
            "read" => Self::Read,
            "expired" => Self::Expired,
            other => {
                return Err(DbError::InvalidData {
                    what: "parcels_out.state",
                    reason: format!("`{other}`"),
                });
            }
        })
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Sending => "sending",
            Self::Delivered => "delivered",
            Self::PartlyRead => "partly_read",
            Self::Read => "read",
            Self::Expired => "expired",
        }
    }
}

/// A Parcel to send (decision 549).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewParcel<'a> {
    /// Its ID, canonical: computed by its node (a retry sends the same), new for an API send.
    pub id: &'a str,
    /// The addressed deployment's federation.
    pub to_federation: &'a str,
    /// The addressed deployment's sender name.
    pub to_sender: &'a str,
    /// The depot there; none for a reply.
    pub depot: Option<&'a str>,
    /// The author's own key.
    pub key: Option<&'a str>,
    /// The Parcel it answers: a reply goes to that ID, not to a depot.
    pub in_reply_to: Option<&'a str>,
    /// Its data.
    pub data: &'a serde_json::Value,
    /// When its sender stops repeating it (decision note 101).
    pub deadline: Timestamp,
    /// The run whose reply box it opens, if a run sent it.
    pub run_id: Option<&'a str>,
    /// The receipt that stops its repeats.
    pub awaits: Awaits,
}

/// A sent Parcel as kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutParcel {
    /// Its ID.
    pub id: String,
    /// The addressed federation.
    pub to_federation: String,
    /// The addressed sender name.
    pub to_sender: String,
    /// The depot there; none for a reply.
    pub depot: Option<String>,
    /// The author's key.
    pub key: Option<String>,
    /// The Parcel it answers.
    pub in_reply_to: Option<String>,
    /// Its data.
    pub data: serde_json::Value,
    /// When it was sent.
    pub sent_at: Timestamp,
    /// When its sender stops repeating it.
    pub deadline: Timestamp,
    /// Where it stands.
    pub state: OutState,
    /// The receipt that stops its repeats.
    pub awaits: Awaits,
}

/// What a send did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SentParcel {
    /// Queued now.
    New(OutParcel),
    /// Sent before with this ID or request key: that Parcel.
    Again(OutParcel),
    /// The request key was used for another Parcel.
    KeyTaken,
    /// The outbox holds its most, messages and Parcels together: nothing queued.
    Full(u64),
}

/// A repeat a postman takes from the outbox (decision 549, `parcels/routing/resend`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Due {
    /// The whole Parcel: no `delivered` receipt yet.
    Whole(OutParcel),
    /// A probe, its ID only: delivered, its sender waits for `read`.
    Probe {
        /// The Parcel's ID.
        id: String,
        /// The addressed federation.
        to_federation: String,
        /// The addressed sender name.
        to_sender: String,
        /// Its sender's deadline.
        deadline: Timestamp,
    },
}

/// What a postman delivers here: a Parcel to a depot, a reply, or a probe (decision 549).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Incoming<'a> {
    /// A Parcel for `depot`.
    Parcel {
        /// The depot.
        depot: &'a str,
        /// Its data.
        data: &'a serde_json::Value,
    },
    /// A reply to the Parcel `in_reply_to` this deployment sent.
    Reply {
        /// Its data.
        data: &'a serde_json::Value,
    },
    /// A probe: its ID only.
    Probe,
}

/// One item a postman delivers, with its stamp: verified only (`parcels/addressing/verified-only`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivered<'a> {
    /// The Parcel's ID, canonical.
    pub id: &'a str,
    /// What it is.
    pub what: Incoming<'a>,
    /// Its sender's federation.
    pub federation: &'a str,
    /// Its sender's name.
    pub sender: &'a str,
    /// Of the delivering postman's own federation.
    pub own: bool,
    /// The author's key.
    pub key: Option<&'a str>,
    /// The Parcel it answers (a reply's; a Parcel's own reference).
    pub in_reply_to: Option<&'a str>,
    /// Its sender's deadline.
    pub deadline: Timestamp,
}

/// Why a Parcel isn't here (`parcels/receipts/hints`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotHere {
    /// No DAG here reads that depot.
    NoDepot,
    /// The depot's readers accept no Parcel from that sender.
    SenderNotAccepted,
    /// A reply to a Parcel this deployment doesn't keep, or whose run ended.
    NothingToAnswer,
    /// A reply not from the deployment the answered Parcel went to.
    NotItsAddressee,
    /// A probe of a Parcel not here.
    Unknown,
    /// Its deadline lies further than `[parcels] longest_wait` from its arrival (decision note
    /// 109): never stored.
    TooFar,
}

impl NotHere {
    /// The reason as a hint carries it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NoDepot => "no_depot",
            Self::SenderNotAccepted => "sender_not_accepted",
            Self::NothingToAnswer => "nothing_to_answer",
            Self::NotItsAddressee => "not_its_addressee",
            Self::Unknown => "unknown",
            Self::TooFar => "too_far",
        }
    }
}

/// When a depot's Parcel is `read` (decision note 104, `parcels/depots/read-by`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReadBy {
    /// Once every counted DAG's copy is read, `partly_read` once some are (decision note 107).
    #[default]
    All,
    /// Once one counted DAG's copy is read, never `partly_read` (decision note 107: `FIRST`
    /// renamed).
    AtLeastOne,
}

impl ReadBy {
    /// As stored.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::AtLeastOne => "at_least_one",
        }
    }

    fn parse(text: &str) -> Result<Self, DbError> {
        match text {
            "all" => Ok(Self::All),
            "at_least_one" => Ok(Self::AtLeastOne),
            other => Err(DbError::InvalidData {
                what: "read_by",
                reason: format!("`{other}`"),
            }),
        }
    }
}

/// Why a copy expired (`parcels/receipts/kinds`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expiry {
    /// Unread past the inbox's age.
    Aged,
    /// Returned unread `[parcels] max_returns` times.
    Returned,
}

impl Expiry {
    /// As stored and said.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Aged => "aged",
            Self::Returned => "returned",
        }
    }

    fn parse(text: &str) -> Result<Self, DbError> {
        match text {
            "aged" => Ok(Self::Aged),
            "returned" => Ok(Self::Returned),
            other => Err(DbError::InvalidData {
                what: "parcel_copies.expired_why",
                reason: format!("`{other}`"),
            }),
        }
    }
}

/// A DAG's copy that is done: read by it, or expired and why (decision note 104).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyDone {
    /// Its run settled it.
    Read,
    /// It expired.
    Expired(Expiry),
}

/// The answer to one item: its Parcel's state with its copies done, or a hint
/// (`parcels/receipts/current-state`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    /// Stored: its state as its read rule says it now (`delivered`, `read`, or `expired` and
    /// why), and each DAG's copy that is done, with how.
    Stored(OutState, Option<Expiry>, Vec<(String, CopyDone)>),
    /// Not here, and why.
    NotHere(NotHere),
    /// A depot holds its most of this sender for a DAG reading it: refused, nothing pushed out.
    Full,
}

impl Answer {
    /// Stored, nothing done yet: `delivered`.
    #[must_use]
    pub const fn delivered() -> Self {
        Self::Stored(OutState::Delivered, None, Vec::new())
    }
}

/// What came back about a sent Parcel: a receipt or a hint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Said {
    /// `delivered`.
    Delivered,
    /// `partly_read` (decision note 107).
    PartlyRead,
    /// `read`.
    Read,
    /// `expired`.
    Expired,
    /// The hint `not here`.
    NotHere,
    /// The hint `full`.
    Full,
}

impl Said {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Delivered => "delivered",
            Self::PartlyRead => "partly_read",
            Self::Read => "read",
            Self::Expired => "expired",
            Self::NotHere => "not_here",
            Self::Full => "full",
        }
    }

    /// The state a receipt moves its Parcel to; none for a hint.
    pub(crate) const fn state(self) -> Option<OutState> {
        match self {
            Self::Delivered => Some(OutState::Delivered),
            Self::PartlyRead => Some(OutState::PartlyRead),
            Self::Read => Some(OutState::Read),
            Self::Expired => Some(OutState::Expired),
            Self::NotHere | Self::Full => None,
        }
    }
}

/// A receipt or hint a postman hands this deployment about a Parcel it may have sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Receipt<'a> {
    /// The Parcel's ID, canonical.
    pub parcel_id: &'a str,
    /// What it says.
    pub said: Said,
    /// Why, for an `expired` or a hint.
    pub reason: Option<&'a str>,
    /// The DAG whose copy it concerns: a `read` or `expired` of one copy, recorded only; none
    /// for the Parcel's own state, which moves it (decision note 104).
    pub dag: Option<&'a str>,
    /// Who said it: the receiving deployment's federation.
    pub federation: &'a str,
    /// Its sender name.
    pub sender: &'a str,
    /// The postman that carried it.
    pub postman: &'a str,
    /// When.
    pub at: Timestamp,
}

/// A sent Parcel's row as read.
pub(crate) type OutRow = (
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    String,
    String,
    String,
    String,
    String,
);

pub(crate) fn out_parcel(
    (id, to_federation, to_sender, depot, key, in_reply_to, data, sent_at, deadline, state, awaits): OutRow,
) -> Result<OutParcel, DbError> {
    Ok(OutParcel {
        id,
        to_federation,
        to_sender,
        depot,
        key,
        in_reply_to,
        data: from_json("parcels_out.data", &data)?,
        sent_at: parse_time("parcels_out.sent_at", &sent_at)?,
        deadline: parse_time("parcels_out.deadline", &deadline)?,
        state: OutState::parse(&state)?,
        awaits: Awaits::parse(&awaits)?,
    })
}

// `send_parcel`'s statements.
pub(crate) const SEND_BY_ID: &str = "SELECT id{text}, to_federation, to_sender, depot, key, \
    in_reply_to{text}, data{text}, {ts<}sent_at{>ts}, {ts<}deadline{>ts}, state, awaits \
    FROM parcels_out WHERE id = $1{uuid}";
const SEND_BY_KEY: &str = "SELECT id{text}, to_federation, to_sender, depot, key, \
    in_reply_to{text}, data{text}, {ts<}sent_at{>ts}, {ts<}deadline{>ts}, state, awaits \
    FROM parcels_out WHERE sent_by = $1 AND request_key = $2";
/// The Parcels still repeating at `$1`, none past its deadline: what `[parcels] outbox_max`
/// counts (decision note 105; messages keep their own limit).
const PARCELS_WAITING: &str =
    "SELECT COUNT(*) FROM parcels_out WHERE next_try_at IS NOT NULL AND deadline > $1{ts}";
const SEND_INSERT: &str = "INSERT INTO parcels_out (id, to_federation, to_sender, depot, key, \
    in_reply_to, data, sent_at, deadline, sent_by, run_id, awaits, state, tries, \
    next_try_at, request_key) VALUES ($1{uuid}, $2, $3, $4, $5, $6{uuid}, $7{json}, \
    $8{ts}, $9{ts}, $10, $11{uuid}, $12, 'sending', 0, $8{ts}, $13) ON CONFLICT DO NOTHING";

impl Database {
    /// Queues `parcel` for `sent_by` at `now` (decision 549), once per ID and per `request_key`
    /// (the client's `Idempotency-Key`), unless `most` Parcels still repeat, none past its
    /// deadline counted (`[parcels] outbox_max`, decision note 105): then nothing is queued and
    /// [`SentParcel::Full`] says how many wait. Its first send is due at once.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails or a row doesn't read; [`DbError::TransactionFailed`]
    /// when its ID or key was taken by another send that left meanwhile (send it again).
    pub async fn send_parcel(
        &self,
        parcel: &NewParcel<'_>,
        sent_by: &str,
        request_key: Option<&str>,
        now: Timestamp,
        most: u64,
    ) -> Result<SentParcel, DbError> {
        let same = |stored: &OutParcel| {
            stored.to_federation == parcel.to_federation
                && stored.to_sender == parcel.to_sender
                && stored.depot.as_deref() == parcel.depot
                && stored.key.as_deref() == parcel.key
                && stored.in_reply_to.as_deref() == parcel.in_reply_to
                && &stored.data == parcel.data
                && stored.awaits == parcel.awaits
        };
        let data = to_json(parcel.data);
        let found: Result<SentParcel, DbError> = in_tx!(self, |tx, backend| {
            let earlier = |row: Option<OutRow>| -> Result<Option<SentParcel>, DbError> {
                row.map(|row| {
                    let stored = out_parcel(row)?;
                    Ok(if same(&stored) {
                        SentParcel::Again(stored)
                    } else {
                        SentParcel::KeyTaken
                    })
                })
                .transpose()
            };
            let mut before: Option<OutRow> = crate::query::query_as(sql(backend, SEND_BY_ID))
                .bind(parcel.id)
                .fetch_optional(&mut *tx)
                .await?;
            if before.is_none()
                && let Some(request_key) = request_key
            {
                before = crate::query::query_as(sql(backend, SEND_BY_KEY))
                    .bind(sent_by)
                    .bind(request_key)
                    .fetch_optional(&mut *tx)
                    .await?;
            }
            if let Some(sent) = earlier(before)? {
                Ok(sent)
            } else {
                let waiting: i64 = crate::query::query_scalar(sql(backend, PARCELS_WAITING))
                    .bind(db_time(now))
                    .fetch_one(&mut *tx)
                    .await?;
                let waiting = u64::try_from(waiting).unwrap_or(0);
                if waiting >= most {
                    Ok(SentParcel::Full(waiting))
                } else {
                    let inserted = crate::query::query(sql(backend, SEND_INSERT))
                        .bind(parcel.id)
                        .bind(parcel.to_federation)
                        .bind(parcel.to_sender)
                        .bind(parcel.depot)
                        .bind(parcel.key)
                        .bind(parcel.in_reply_to)
                        .bind(&data)
                        .bind(db_time(now))
                        .bind(db_time(parcel.deadline))
                        .bind(sent_by)
                        .bind(parcel.run_id)
                        .bind(parcel.awaits.as_str())
                        .bind(request_key)
                        .execute(&mut *tx)
                        .await?
                        .rows_affected();
                    if inserted == 1 {
                        let row: Option<OutRow> = crate::query::query_as(sql(backend, SEND_BY_ID))
                            .bind(parcel.id)
                            .fetch_optional(&mut *tx)
                            .await?;
                        match row {
                            Some(row) => Ok(SentParcel::New(out_parcel(row)?)),
                            None => Err(DbError::TransactionFailed),
                        }
                    } else {
                        // Another send took the ID or the key meanwhile (Postgres): that one.
                        let mut row: Option<OutRow> =
                            crate::query::query_as(sql(backend, SEND_BY_ID))
                                .bind(parcel.id)
                                .fetch_optional(&mut *tx)
                                .await?;
                        if row.is_none()
                            && let Some(request_key) = request_key
                        {
                            row = crate::query::query_as(sql(backend, SEND_BY_KEY))
                                .bind(sent_by)
                                .bind(request_key)
                                .fetch_optional(&mut *tx)
                                .await?;
                        }
                        earlier(row)?.ok_or(DbError::TransactionFailed)
                    }
                }
            }
        });
        found
    }

    /// At most `limit` repeats due by `now`, oldest due first, each given its next by `repeat`
    /// in the same transaction (`parcels/routing/resend`): the whole Parcel before `delivered`,
    /// a probe after. A Parcel past its deadline repeats no more. On Postgres rows another call
    /// is giving out are skipped, so two copies of a postman don't take the same.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails or a row doesn't read.
    pub async fn parcels_due(
        &self,
        limit: u32,
        now: Timestamp,
        repeat: Retry,
    ) -> Result<Vec<Due>, DbError> {
        const STOP: &str = "UPDATE parcels_out SET next_try_at = NULL \
            WHERE next_try_at IS NOT NULL AND deadline <= $1{ts}";
        const DUE: &str = "SELECT id{text}, to_federation, to_sender, depot, key, \
            in_reply_to{text}, data{text}, {ts<}sent_at{>ts}, {ts<}deadline{>ts}, state, awaits, \
            tries FROM parcels_out WHERE next_try_at <= $1{ts} ORDER BY next_try_at, id LIMIT $2";
        const TRIED: &str = "UPDATE parcels_out SET tries = $1, \
            next_try_at = CASE WHEN deadline <= $2{ts} THEN NULL ELSE $2{ts} END \
            WHERE id IN (SELECT value{uuid} FROM {json_each}($3{json}))";
        type Row = (
            String,
            String,
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            String,
            String,
            String,
            String,
            String,
            i32,
        );
        let rows: Vec<Row> = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, STOP))
                .bind(db_time(now))
                .execute(&mut *tx)
                .await?;
            let due = match backend {
                crate::backend::Backend::Postgres => format!("{DUE} FOR UPDATE SKIP LOCKED"),
                crate::backend::Backend::Sqlite => DUE.to_owned(),
            };
            let rows: Vec<Row> = crate::query::query_as(sql_text(backend, &due))
                .bind(db_time(now))
                .bind(i64::from(limit))
                .fetch_all(&mut *tx)
                .await?;
            let mut by_tries: std::collections::BTreeMap<i32, Vec<&str>> =
                std::collections::BTreeMap::new();
            for row in &rows {
                by_tries.entry(row.11).or_default().push(row.0.as_str());
            }
            for (tries, ids) in by_tries {
                let tries = tries.saturating_add(1);
                let wait = repeat.after(u32::try_from(tries).unwrap_or(u32::MAX));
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
            .map(|row| {
                let parcel = out_parcel((
                    row.0, row.1, row.2, row.3, row.4, row.5, row.6, row.7, row.8, row.9, row.10,
                ))?;
                Ok(if parcel.state == OutState::Sending {
                    Due::Whole(parcel)
                } else {
                    Due::Probe {
                        id: parcel.id,
                        to_federation: parcel.to_federation,
                        to_sender: parcel.to_sender,
                        deadline: parcel.deadline,
                    }
                })
            })
            .collect()
    }
}
