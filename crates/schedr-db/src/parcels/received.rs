//! The receiving side of Parcels (decision 549, decision notes 101, 102 and 104), the receipts a
//! sender keeps, and their ageing.
//!
//! A Parcel received is stored once by ID, with a copy for each DAG reading its depot then; its
//! state is its copies' by its read rule (`ReadBy`). Every lookup by ID checks who sent the
//! Parcel, so a trusted peer learns nothing of another's (agy's review of M5.5c1). A sender's
//! receipts are taken one Parcel at a time (its row locked on Postgres) and kept once by the
//! database's unique indexes, so two webservers taking the same receipt at once move it once.

use std::collections::HashMap;

use jiff::Timestamp;

use super::{
    Answer, Awaits, CopyDone, Deadlines, Delivered, Expiry, Incoming, NotHere, OutParcel, OutRow,
    OutState, ReadBy, Receipt, out_parcel,
};
use crate::database::{Database, DbError};
use crate::query::{db_time, from_json, in_tx, on_pool, parse_time, sql, sql_text, to_json};

/// A depot's reader as a parse writes it: the depot, the senders it accepts, its depot's rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DepotReader {
    /// The depot.
    pub depot: String,
    /// The senders it accepts.
    pub senders: Vec<schedr_model::parcels::SenderPattern>,
    /// When its depot's Parcels are `read`.
    pub read_by: ReadBy,
}

/// A receipt or hint as kept for a sent Parcel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeptReceipt {
    /// `delivered`, `read`, `expired`, `not_here` or `full`.
    pub said: String,
    /// Why, for an `expired` or a hint.
    pub reason: Option<String>,
    /// Who said it.
    pub federation: String,
    /// Its sender name.
    pub sender: String,
    /// The DAG whose copy it concerns; none for the Parcel's own state or a hint.
    pub dag: Option<String>,
    /// The postman that carried it.
    pub postman: String,
    /// When.
    pub at: Timestamp,
}

/// A copy as read: its DAG, state and why it expired.
/// A copy: its DAG, state, why it expired, and whether its DAG is paused (1) now.
type CopyRow = (String, String, Option<String>, i32);

/// A Parcel's state by `read_by` from its `copies` (decision notes 104 and 107), each with
/// whether its DAG is paused. Counted: every copy read (processed, paused since or not), and the
/// others of DAGs not paused. `all`: read once every counted copy is, partly read once some are;
/// `at_least_one`: read once one is; either: expired only when none was read and every counted
/// one expired; else delivered (so too while every DAG is paused). With each copy done, and how.
fn overall(read_by: ReadBy, copies: &[CopyRow]) -> Result<Answer, DbError> {
    let mut done = Vec::new();
    let (mut counted, mut read, mut expired, mut why) = (0_usize, 0_usize, 0_usize, None);
    for (dag, state, expired_why, paused) in copies {
        let paused = *paused != 0;
        match state.as_str() {
            "read" => {
                counted += 1;
                read += 1;
                done.push((dag.clone(), CopyDone::Read));
            }
            "expired" => {
                let one = Expiry::parse(expired_why.as_deref().unwrap_or("aged"))?;
                done.push((dag.clone(), CopyDone::Expired(one)));
                if !paused {
                    counted += 1;
                    expired += 1;
                    why.get_or_insert(one);
                }
            }
            "waiting" | "unread" | "held" => counted += usize::from(!paused),
            other => {
                return Err(DbError::InvalidData {
                    what: "parcel_copies.state",
                    reason: format!("`{other}`"),
                });
            }
        }
    }
    let state = match read_by {
        _ if counted == 0 => OutState::Delivered,
        ReadBy::All if read == counted => OutState::Read,
        ReadBy::All if read > 0 => OutState::PartlyRead,
        ReadBy::AtLeastOne if read > 0 => OutState::Read,
        _ if expired == counted => OutState::Expired,
        _ => OutState::Delivered,
    };
    let why = (state == OutState::Expired).then_some(why).flatten();
    Ok(Answer::Stored(state, why, done))
}

/// The depot's read rule: its one declaration's, which every reader carries (decision note
/// 105: a depot is declared once, so its readers can't disagree).
fn rule_of(readers: &[(String, Vec<schedr_model::parcels::SenderPattern>, ReadBy)]) -> ReadBy {
    readers.first().map_or(ReadBy::All, |(_, _, by)| *by)
}

// Every lookup by sender and ID (decision note 110): another sender's ID is simply absent.
const STORED: &str = "SELECT read_by FROM depot_parcels \
    WHERE id = $1{uuid} AND from_federation = $2 AND from_sender = $3";
// A DAG's pause is its trigger's switch; one run by hand only (no trigger) isn't paused.
const COPIES: &str = "SELECT c.dag_id, c.state, c.expired_why, \
    CASE WHEN t.paused THEN 1 ELSE 0 END FROM parcel_copies c \
    LEFT JOIN dag_triggers t ON t.dag_id = c.dag_id \
    WHERE c.parcel_id = $1{uuid} AND c.from_federation = $2 AND c.from_sender = $3 \
    ORDER BY c.dag_id";
const READERS: &str = "SELECT dag_id, senders{text}, read_by FROM depot_readers WHERE depot = $1";
const OPEN: &str = "SELECT COUNT(*) FROM parcel_copies WHERE depot = $1 AND dag_id = $2 \
    AND from_federation = $3 AND from_sender = $4 AND state IN ('unread', 'held')";
const ANSWERED: &str = "SELECT p.to_federation, p.to_sender, r.dag_id FROM parcels_out p \
    JOIN runs r ON r.id = p.run_id WHERE p.id = $1{uuid} AND r.state IN ('queued', 'running')";
const IN_BOX: &str = "SELECT COUNT(*) FROM parcel_copies c JOIN depot_parcels p \
    ON p.id = c.parcel_id AND p.from_federation = c.from_federation \
    AND p.from_sender = c.from_sender WHERE p.reply_to = $1{uuid} AND c.state IN ('unread', 'held')";
const INSERT_PARCEL: &str = "INSERT INTO depot_parcels (id, depot, reply_to, from_federation, \
    from_sender, own, key, in_reply_to, data, received_at, deadline, keep_until, read_by) \
    VALUES ($1{uuid}, $2, $3{uuid}, $4, $5, $6, $7, $8{uuid}, $9{json}, $10{ts}, $11{ts}, \
    $12{ts}, $13) ON CONFLICT (from_federation, from_sender, id) DO NOTHING";
const INSERT_COPY: &str = "INSERT INTO parcel_copies (parcel_id, dag_id, depot, \
    from_federation, from_sender, received_at, state, returns) \
    VALUES ($1{uuid}, $2, $3, $4, $5, $6{ts}, $7, 0)";

/// The answer to `$federation`'s `$sender`'s Parcel `$id` if stored: its state by its copies.
/// Another sender's of the same ID is another Parcel (decision note 110).
macro_rules! stored_answer {
    ($tx:ident, $backend:ident, $id:expr, $federation:expr, $sender:expr) => {{
        let read_by: Option<String> = crate::query::query_scalar(sql($backend, STORED))
            .bind($id)
            .bind($federation)
            .bind($sender)
            .fetch_optional(&mut *$tx)
            .await?;
        match read_by {
            Some(read_by) => {
                let copies: Vec<CopyRow> = crate::query::query_as(sql($backend, COPIES))
                    .bind($id)
                    .bind($federation)
                    .bind($sender)
                    .fetch_all(&mut *$tx)
                    .await?;
                Some(overall(ReadBy::parse(&read_by)?, &copies)?)
            }
            None => None,
        }
    }};
}

impl Database {
    /// Takes what a postman delivers (decision 549, decision note 104), each answered with its
    /// Parcel's state or a hint, in order (`parcels/receipts/current-state`): one already here is
    /// never stored again; a Parcel is stored when a reader of its depot accepts its sender, a
    /// copy for each DAG whose reader does, unless one of them holds `cap` copies of that sender
    /// (`full`, nothing pushed out); a reply when the Parcel it answers is this deployment's, its
    /// run still going, and it comes from that Parcel's addressee, one copy for the run's DAG.
    /// A new one whose deadline lies too far is refused (`too_far`); one already here is
    /// answered whatever its deadline. Each is remembered until its deadline and the skew margin
    /// (`deadlines`).
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails or a row doesn't read.
    #[expect(
        clippy::too_many_lines,
        reason = "one transaction answering every item, each kind's checks in turn on its connection"
    )]
    pub async fn receive_parcels(
        &self,
        items: &[Delivered<'_>],
        now: Timestamp,
        cap: std::num::NonZeroU64,
        deadlines: Deadlines,
    ) -> Result<Vec<Answer>, DbError> {
        type Readers = Vec<(String, Vec<schedr_model::parcels::SenderPattern>, ReadBy)>;
        let furthest = now
            .checked_add(deadlines.longest_wait)
            .and_then(|t| t.checked_add(deadlines.skew))
            .unwrap_or(Timestamp::MAX);
        let cap = i64::try_from(cap.get()).unwrap_or(i64::MAX);
        let answers: Vec<Answer> = in_tx!(self, |tx, backend| {
            let mut answers = Vec::with_capacity(items.len());
            // Each depot's readers read once per delivery (agy's review of M5.5c1).
            let mut readers_of: HashMap<&str, Readers> = HashMap::new();
            for item in items {
                if let Some(answer) =
                    stored_answer!(tx, backend, item.id, item.federation, item.sender)
                {
                    answers.push(answer);
                    continue;
                }
                // Only a new one: one stored is answered whatever its deadline (agy's third
                // review of M5.5c: a repeat after the limit was lowered got `too_far`).
                if !matches!(item.what, Incoming::Probe) && item.deadline > furthest {
                    answers.push(Answer::NotHere(NotHere::TooFar));
                    continue;
                }
                let (depot, reply_to, data, read_by, dags) = match &item.what {
                    Incoming::Probe => {
                        answers.push(Answer::NotHere(NotHere::Unknown));
                        continue;
                    }
                    Incoming::Parcel { depot, data } => {
                        if !readers_of.contains_key(depot) {
                            let rows: Vec<(String, String, String)> =
                                crate::query::query_as(sql(backend, READERS))
                                    .bind(*depot)
                                    .fetch_all(&mut *tx)
                                    .await?;
                            let mut readers = Readers::new();
                            for (dag, senders, by) in rows {
                                readers.push((
                                    dag,
                                    from_json("depot_readers.senders", &senders)?,
                                    ReadBy::parse(&by)?,
                                ));
                            }
                            readers_of.insert(depot, readers);
                        }
                        let readers = &readers_of[depot];
                        if readers.is_empty() {
                            answers.push(Answer::NotHere(NotHere::NoDepot));
                            continue;
                        }
                        let taking: Readers = readers
                            .iter()
                            .filter(|(_, senders, _)| {
                                schedr_model::parcels::accepted(
                                    senders,
                                    item.federation,
                                    item.sender,
                                )
                            })
                            .cloned()
                            .collect();
                        if taking.is_empty() {
                            answers.push(Answer::NotHere(NotHere::SenderNotAccepted));
                            continue;
                        }
                        // A DAG at its cap gets its copy waiting; full only when every one is
                        // (decision note 106).
                        let mut dags = Vec::with_capacity(taking.len());
                        for (dag, _, _) in &taking {
                            let open: i64 = crate::query::query_scalar(sql(backend, OPEN))
                                .bind(*depot)
                                .bind(dag)
                                .bind(item.federation)
                                .bind(item.sender)
                                .fetch_one(&mut *tx)
                                .await?;
                            dags.push((dag.clone(), open >= cap));
                        }
                        if dags.iter().all(|(_, full)| *full) {
                            answers.push(Answer::Full);
                            continue;
                        }
                        let read_by = rule_of(&taking);
                        (Some(*depot), None, *data, read_by, dags)
                    }
                    Incoming::Reply { data } => {
                        let Some(answered) = item.in_reply_to else {
                            answers.push(Answer::NotHere(NotHere::NothingToAnswer));
                            continue;
                        };
                        let to: Option<(String, String, String)> =
                            crate::query::query_as(sql(backend, ANSWERED))
                                .bind(answered)
                                .fetch_optional(&mut *tx)
                                .await?;
                        let dag = match to {
                            None => {
                                answers.push(Answer::NotHere(NotHere::NothingToAnswer));
                                continue;
                            }
                            Some((federation, sender, _))
                                if federation != item.federation || sender != item.sender =>
                            {
                                answers.push(Answer::NotHere(NotHere::NotItsAddressee));
                                continue;
                            }
                            Some((_, _, dag)) => dag,
                        };
                        let held: i64 = crate::query::query_scalar(sql(backend, IN_BOX))
                            .bind(answered)
                            .fetch_one(&mut *tx)
                            .await?;
                        if held >= cap {
                            answers.push(Answer::Full);
                            continue;
                        }
                        (None, Some(answered), *data, ReadBy::All, vec![(dag, false)])
                    }
                };
                let keep_until = item
                    .deadline
                    .checked_add(deadlines.skew)
                    .unwrap_or(Timestamp::MAX);
                let inserted = crate::query::query(sql(backend, INSERT_PARCEL))
                    .bind(item.id)
                    .bind(depot)
                    .bind(reply_to)
                    .bind(item.federation)
                    .bind(item.sender)
                    .bind(item.own)
                    .bind(item.key)
                    .bind(item.in_reply_to)
                    .bind(to_json(data))
                    .bind(db_time(now))
                    .bind(db_time(item.deadline))
                    .bind(db_time(keep_until))
                    .bind(read_by.as_str())
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();
                if inserted == 1 {
                    for (dag, full) in &dags {
                        crate::query::query(sql(backend, INSERT_COPY))
                            .bind(item.id)
                            .bind(dag)
                            .bind(depot)
                            .bind(item.federation)
                            .bind(item.sender)
                            .bind(db_time(now))
                            .bind(if *full { "waiting" } else { "unread" })
                            .execute(&mut *tx)
                            .await?;
                    }
                    answers.push(Answer::delivered());
                } else {
                    // Stored by another delivery of its sender meanwhile (Postgres): its state.
                    answers.push(
                        stored_answer!(tx, backend, item.id, item.federation, item.sender)
                            .unwrap_or(Answer::NotHere(NotHere::Unknown)),
                    );
                }
            }
            answers
        });
        Ok(answers)
    }

    /// Takes receipts and hints about Parcels this deployment sent (decision 549, decision notes
    /// 102 and 104), one Parcel at a time (its row locked on Postgres, so two webservers taking
    /// receipts at once never move it back; agy's review of M5.5c1): one about a Parcel not
    /// here, or not from the deployment it went to, is ignored (`false`). A receipt is kept once
    /// per deployment and DAG; the Parcel's own state (no DAG) moves it forward only (`sending`,
    /// `delivered`, then `read` or `expired`), the one its sender waits for stopping its repeats;
    /// a copy's (a DAG named) is recorded only; a hint is kept, the latest per postman.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails or a row doesn't read.
    pub async fn take_receipts(&self, receipts: &[Receipt<'_>]) -> Result<Vec<bool>, DbError> {
        const OURS: &str = "SELECT to_federation, to_sender, state, awaits FROM parcels_out \
            WHERE id = $1{uuid}";
        const KEEP: &str = "INSERT INTO parcel_receipts (parcel_id, said, reason, federation, \
            sender, dag, postman, at) VALUES ($1{uuid}, $2, $3, $4, $5, $6, $7, $8{ts}) \
            ON CONFLICT (parcel_id, said, federation, sender, dag) \
            WHERE said IN ('delivered', 'partly_read', 'read', 'expired') DO NOTHING";
        const HINT: &str = "INSERT INTO parcel_receipts (parcel_id, said, reason, federation, \
            sender, dag, postman, at) VALUES ($1{uuid}, $2, $3, $4, $5, '', $6, $7{ts}) \
            ON CONFLICT (parcel_id, said, postman) WHERE said IN ('not_here', 'full') \
            DO UPDATE SET reason = excluded.reason, federation = excluded.federation, \
            sender = excluded.sender, at = excluded.at";
        const MOVE: &str = "UPDATE parcels_out SET state = $2, \
            next_try_at = CASE WHEN $3 THEN NULL ELSE next_try_at END \
            WHERE id = $1{uuid} AND state = $4";
        let kept: Vec<bool> = in_tx!(self, |tx, backend| {
            let ours_sql = match backend {
                crate::backend::Backend::Postgres => format!("{OURS} FOR UPDATE"),
                crate::backend::Backend::Sqlite => OURS.to_owned(),
            };
            // Rows locked in Parcel ID order, so two webservers taking overlapping batches never
            // wait on each other in a cycle (agy's second review of M5.5c); a Parcel's own
            // receipts kept in their order.
            let mut order: Vec<usize> = (0..receipts.len()).collect();
            order.sort_by_key(|&i| receipts[i].parcel_id);
            let mut kept = vec![false; receipts.len()];
            for i in order {
                let receipt = &receipts[i];
                let ours: Option<(String, String, String, String)> =
                    crate::query::query_as(sql_text(backend, &ours_sql))
                        .bind(receipt.parcel_id)
                        .fetch_optional(&mut *tx)
                        .await?;
                let Some((federation, sender, state, awaits)) = ours else {
                    continue;
                };
                if federation != receipt.federation || sender != receipt.sender {
                    continue;
                }
                let said = receipt.said.as_str();
                let Some(to) = receipt.said.state() else {
                    crate::query::query(sql(backend, HINT))
                        .bind(receipt.parcel_id)
                        .bind(said)
                        .bind(receipt.reason)
                        .bind(receipt.federation)
                        .bind(receipt.sender)
                        .bind(receipt.postman)
                        .bind(db_time(receipt.at))
                        .execute(&mut *tx)
                        .await?;
                    kept[i] = true;
                    continue;
                };
                let first = crate::query::query(sql(backend, KEEP))
                    .bind(receipt.parcel_id)
                    .bind(said)
                    .bind(receipt.reason)
                    .bind(receipt.federation)
                    .bind(receipt.sender)
                    .bind(receipt.dag.unwrap_or(""))
                    .bind(receipt.postman)
                    .bind(db_time(receipt.at))
                    .execute(&mut *tx)
                    .await?
                    .rows_affected()
                    == 1;
                // A copy's receipt is recorded only; the Parcel's own state moves it.
                if first && receipt.dag.is_none() {
                    let from = OutState::parse(&state)?;
                    // Forward only: a `read` isn't undone by another deployment's `expired`,
                    // nor a `partly_read` (some DAG processed it, decision note 107).
                    let next = match from {
                        OutState::Read | OutState::Expired => None,
                        OutState::PartlyRead if to == OutState::Expired => None,
                        from if to > from => Some(to),
                        _ => None,
                    };
                    if let Some(next) = next {
                        let stops = Awaits::parse(&awaits)?.met_by(next);
                        crate::query::query(sql(backend, MOVE))
                            .bind(receipt.parcel_id)
                            .bind(next.as_str())
                            .bind(stops)
                            .bind(from.as_str())
                            .execute(&mut *tx)
                            .await?;
                    }
                }
                kept[i] = true;
            }
            kept
        });
        Ok(kept)
    }

    /// The receipts and hints kept for the Parcel `id`, oldest first: what its run shows.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the statement fails or a row doesn't read.
    pub async fn parcel_receipts(&self, id: &str) -> Result<Vec<KeptReceipt>, DbError> {
        const READ: &str = "SELECT said, reason, federation, sender, dag, postman, \
            {ts<}at{>ts} FROM parcel_receipts WHERE parcel_id = $1{uuid} \
            ORDER BY at, said, dag";
        type Row = (
            String,
            Option<String>,
            String,
            String,
            String,
            String,
            String,
        );
        let rows: Vec<Row> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, READ))
                .bind(id)
                .fetch_all(pool)
                .await?
        });
        rows.into_iter()
            .map(|(said, reason, federation, sender, dag, postman, at)| {
                Ok(KeptReceipt {
                    said,
                    reason,
                    federation,
                    sender,
                    dag: (!dag.is_empty()).then_some(dag),
                    postman,
                    at: parse_time("parcel_receipts.at", &at)?,
                })
            })
            .collect()
    }

    /// The sent Parcel `id`, if kept.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the statement fails or its row doesn't read.
    pub async fn sent_parcel(&self, id: &str) -> Result<Option<OutParcel>, DbError> {
        let row: Option<OutRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, super::SEND_BY_ID))
                .bind(id)
                .fetch_optional(pool)
                .await?
        });
        row.map(out_parcel).transpose()
    }

    /// Who sent a Parcel `id` received here, while it is kept: each sender's federation and name,
    /// for a reply's address (`parcels/replies/reply`); more than one when several senders used
    /// the ID (decision note 110), at most three read: two to name, a third to say there are more.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the statement fails.
    pub async fn received_parcel_senders(
        &self,
        id: &str,
    ) -> Result<Vec<(String, String)>, DbError> {
        const READ: &str = "SELECT from_federation, from_sender FROM depot_parcels \
            WHERE id = $1{uuid} ORDER BY from_federation, from_sender LIMIT 3";
        let rows: Vec<(String, String)> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, READ))
                .bind(id)
                .fetch_all(pool)
                .await?
        });
        Ok(rows)
    }

    /// Promotes waiting copies to unread as their DAGs' room frees (decision note 106): for at most
    /// `batch` DAGs and senders with copies waiting, the oldest waiting, as many as the DAG holds
    /// fewer than `cap` open copies of that sender. How many were promoted.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails or a row doesn't read.
    pub async fn promote_waiting(
        &self,
        cap: std::num::NonZeroU64,
        batch: u32,
    ) -> Result<u64, DbError> {
        // The keys with room, oldest waiting first, so none starves behind full ones (agy's
        // second review of M5.5c).
        const KEYS: &str = "SELECT w.depot, w.dag_id, w.from_federation, w.from_sender \
            FROM parcel_copies w WHERE w.state = 'waiting' \
            GROUP BY w.depot, w.dag_id, w.from_federation, w.from_sender \
            HAVING (SELECT COUNT(*) FROM parcel_copies o WHERE o.depot = w.depot \
            AND o.dag_id = w.dag_id AND o.from_federation = w.from_federation \
            AND o.from_sender = w.from_sender AND o.state IN ('unread', 'held')) < $2 \
            ORDER BY MIN(w.received_at) LIMIT $1";
        // The copies by their whole key, so another sender's of the same ID stays (decision
        // note 110, agy's fifth review of M5.5c), each found through the primary key.
        const PROMOTE: &str = "UPDATE parcel_copies SET state = 'unread' \
            WHERE from_federation = $3 AND from_sender = $4 AND dag_id = $2 \
            AND state = 'waiting' AND parcel_id IN (SELECT parcel_id \
            FROM parcel_copies WHERE depot = $1 AND dag_id = $2 AND from_federation = $3 \
            AND from_sender = $4 AND state = 'waiting' ORDER BY received_at, parcel_id LIMIT $5)";
        let cap = i64::try_from(cap.get()).unwrap_or(i64::MAX);
        let promoted: u64 = in_tx!(self, |tx, backend| {
            let keys: Vec<(Option<String>, String, String, String)> =
                crate::query::query_as(sql(backend, KEYS))
                    .bind(i64::from(batch))
                    .bind(cap)
                    .fetch_all(&mut *tx)
                    .await?;
            // At most `batch` copies a transaction, as every retention batch.
            let mut promoted = 0_u64;
            for (depot, dag, federation, sender) in keys {
                let left =
                    i64::from(batch).saturating_sub(i64::try_from(promoted).unwrap_or(i64::MAX));
                if left <= 0 {
                    break;
                }
                let open: i64 = crate::query::query_scalar(sql(backend, OPEN))
                    .bind(depot.as_deref())
                    .bind(&dag)
                    .bind(&federation)
                    .bind(&sender)
                    .fetch_one(&mut *tx)
                    .await?;
                let room = cap.saturating_sub(open).min(left);
                if room > 0 {
                    promoted += crate::query::query(sql(backend, PROMOTE))
                        .bind(depot.as_deref())
                        .bind(&dag)
                        .bind(&federation)
                        .bind(&sender)
                        .bind(room)
                        .execute(&mut *tx)
                        .await?
                        .rows_affected();
                }
            }
            promoted
        });
        Ok(promoted)
    }

    /// Expires, at most `batch` copies at a time, every copy unread since `before` (`aged`,
    /// decision note 104), clearing a Parcel's data once none of its copies is open. How many
    /// copies expired.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails.
    pub async fn expire_parcels(&self, before: Timestamp, batch: u32) -> Result<u64, DbError> {
        // Copies by their whole key and Parcels by sender and ID (decision note 110, agy's fifth
        // review of M5.5c): another sender's of the same ID is neither expired nor cleared, and
        // each is found through its primary key. Every update or delete choosing its rows in a
        // subquery repeats the rows' own conditions outside it (agy's sixth review): Postgres,
        // a row it waited for changed meanwhile, checks only the outer ones again, and a copy
        // held or read since is never expired.
        const EXPIRE: &str = "UPDATE parcel_copies SET state = 'expired', expired_why = 'aged' \
            WHERE state IN ('waiting', 'unread') AND received_at <= $1{ts} \
            AND (from_federation, from_sender, parcel_id, dag_id) IN (SELECT from_federation, \
            from_sender, parcel_id, dag_id FROM parcel_copies \
            WHERE state IN ('waiting', 'unread') AND received_at <= $1{ts} LIMIT $2) \
            RETURNING from_federation, from_sender, parcel_id{text}";
        // The IDs narrow it through the index; the keys, `federation/sender/id` (no name holds
        // a `/`, decision note 57), pick each sender's.
        const CLEAR: &str = "UPDATE depot_parcels SET data = NULL \
            WHERE id IN (SELECT value{uuid} FROM {json_each}($1{json})) \
            AND from_federation || '/' || from_sender || '/' || id{text} \
            IN (SELECT value FROM {json_each}($2{json})) AND data IS NOT NULL \
            AND NOT EXISTS (SELECT 1 FROM parcel_copies c WHERE c.parcel_id = depot_parcels.id \
            AND c.from_federation = depot_parcels.from_federation \
            AND c.from_sender = depot_parcels.from_sender \
            AND c.state IN ('waiting', 'unread', 'held'))";
        let expired: u64 = in_tx!(self, |tx, backend| {
            let rows: Vec<(String, String, String)> = crate::query::query_as(sql(backend, EXPIRE))
                .bind(db_time(before))
                .bind(i64::from(batch))
                .fetch_all(&mut *tx)
                .await?;
            if !rows.is_empty() {
                let ids: std::collections::BTreeSet<&str> =
                    rows.iter().map(|(_, _, id)| id.as_str()).collect();
                let keys: std::collections::BTreeSet<String> = rows
                    .iter()
                    .map(|(federation, sender, id)| format!("{federation}/{sender}/{id}"))
                    .collect();
                crate::query::query(sql(backend, CLEAR))
                    .bind(to_json(&ids))
                    .bind(to_json(&keys))
                    .execute(&mut *tx)
                    .await?;
            }
            u64::try_from(rows.len()).unwrap_or(u64::MAX)
        });
        Ok(expired)
    }

    /// Forgets at most `batch` Parcels received whose copies are all done and whose sender may
    /// repeat them no more (`keep_until` by `now`, decision note 101). How many went.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the statement fails.
    pub async fn forget_received_parcels(
        &self,
        now: Timestamp,
        batch: u32,
    ) -> Result<u64, DbError> {
        const FORGET: &str = "DELETE FROM depot_parcels WHERE keep_until <= $1{ts} \
            AND (from_federation, from_sender, id) IN (SELECT p.from_federation, \
            p.from_sender, p.id FROM depot_parcels p WHERE p.keep_until <= $1{ts} AND NOT EXISTS \
            (SELECT 1 FROM parcel_copies c WHERE c.parcel_id = p.id \
            AND c.from_federation = p.from_federation AND c.from_sender = p.from_sender \
            AND c.state IN ('waiting', 'unread', 'held')) LIMIT $2)";
        let gone: u64 = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, FORGET))
                .bind(db_time(now))
                .bind(i64::from(batch))
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(gone)
    }

    /// Forgets at most `batch` Parcels sent past their deadline whose run, if any, ended: nothing
    /// may ask of them any more, nor reply to them (decision 549). How many went.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the statement fails.
    pub async fn forget_sent_parcels(&self, now: Timestamp, batch: u32) -> Result<u64, DbError> {
        const FORGET: &str = "DELETE FROM parcels_out WHERE deadline <= $1{ts} \
            AND id IN (SELECT p.id FROM parcels_out p \
            WHERE p.deadline <= $1{ts} AND (p.run_id IS NULL OR NOT EXISTS \
            (SELECT 1 FROM runs r WHERE r.id = p.run_id AND r.state IN ('queued', 'running'))) \
            LIMIT $2)";
        let gone: u64 = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, FORGET))
                .bind(db_time(now))
                .bind(i64::from(batch))
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(gone)
    }

    /// Replaces what DAG `dag_id` reads (decision note 104): a row per reader, one per depot, the
    /// senders it accepts and its depot's rule, as its parse says; none removes them.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails, or a depot is given twice (one reader per depot).
    pub async fn set_depot_readers(
        &self,
        dag_id: &str,
        readers: &[DepotReader],
    ) -> Result<(), DbError> {
        const CLEAR: &str = "DELETE FROM depot_readers WHERE dag_id = $1";
        const ADD: &str = "INSERT INTO depot_readers (dag_id, depot, senders, read_by) \
            VALUES ($1, $2, $3{json}, $4)";
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, CLEAR))
                .bind(dag_id)
                .execute(&mut *tx)
                .await?;
            for reader in readers {
                crate::query::query(sql(backend, ADD))
                    .bind(dag_id)
                    .bind(&reader.depot)
                    .bind(to_json(&reader.senders))
                    .bind(reader.read_by.as_str())
                    .execute(&mut *tx)
                    .await?;
            }
        });
        Ok(())
    }
}
