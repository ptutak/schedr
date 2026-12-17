//! The receiving side of Parcels (decision 549, decision notes 101, 102 and 104), the receipts a
//! sender keeps, and their ageing.
//!
//! A Parcel received is stored once by ID, with a copy for each DAG reading its depot then; its
//! state is its copies' by its read rule (`ReadBy`). Every lookup by ID checks who sent the
//! Parcel, so a trusted peer learns nothing of another's (agy's review of M5.5c1). A sender's
//! receipts are taken one Parcel at a time (its row locked on Postgres) and kept once by the
//! database's unique indexes, so two webservers taking the same receipt at once move it once.

use schedr_model::DagId;
use schedr_model::RunId;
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
    /// `delivered`, `partly_read`, `partly_read_final`, `read`, `expired`, `refused`; or a hint:
    /// `not_here`, `full` or a word this version doesn't know.
    pub said: String,
    /// Why, for an `expired`, a `refused` or a hint.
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

/// A copy: its DAG, state, why it expired or was refused, and whether its DAG is paused (1) now.
type CopyRow = (String, String, Option<String>, i32);

/// A Parcel's state by `read_by` from its `copies` (decision notes 104 and 107), each with
/// whether its DAG is paused. Counted: every copy read or refused (processed, paused since or not),
/// and the others of DAGs not paused. `all`: read once every counted copy is, partly read once some are;
/// `at_least_one`: read once one is; either: refused once none was read, none is open and one was
/// refused (decision 557), expired only when every counted one expired; else delivered (so too while every DAG is paused). With each copy done, and how.
fn overall(read_by: ReadBy, copies: &[CopyRow]) -> Result<Answer, DbError> {
    let mut done = Vec::new();
    let (mut counted, mut read, mut closed) = (0_usize, 0_usize, 0_usize);
    let (mut expired_for, mut refused_for) = (None, None);
    for (dag, state, reason, paused) in copies {
        let paused = *paused != 0;
        match state.as_str() {
            "read" => {
                counted += 1;
                read += 1;
                done.push((dag.clone(), CopyDone::Read));
            }
            "expired" => {
                let one = Expiry::parse(reason.as_deref().unwrap_or("aged"))?;
                done.push((dag.clone(), CopyDone::Expired(one)));
                if !paused {
                    counted += 1;
                    closed += 1;
                    expired_for.get_or_insert(one);
                }
            }
            "refused" => {
                let why = reason.clone().unwrap_or_default();
                counted += 1;
                closed += 1;
                refused_for.get_or_insert_with(|| why.clone());
                done.push((dag.clone(), CopyDone::Refused(why)));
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
        // Nothing counted left open, the rest expired or refused: final (DN113).
        ReadBy::All if read > 0 && read + closed == counted => OutState::PartlyReadFinal,
        ReadBy::All if read > 0 => OutState::PartlyRead,
        ReadBy::AtLeastOne if read > 0 => OutState::Read,
        _ if closed == counted && refused_for.is_some() => OutState::Refused,
        _ if closed == counted => OutState::Expired,
        _ => OutState::Delivered,
    };
    let why = match state {
        OutState::Expired => expired_for.map(|why| why.as_str().to_owned()),
        OutState::Refused => refused_for,
        _ => None,
    };
    Ok(Answer::Stored(state, why, done))
}

/// The depot's read rule: its one declaration's, which every reader carries (decision note
/// 105). Readers that disagree (declared in different parses, which aren't checked against
/// each other: decision note 124) get `all`, the one that never says `read` too soon, warned
/// about and shown on the Depots page.
fn rule_of(readers: &[(String, Vec<schedr_model::parcels::SenderPattern>, ReadBy)]) -> ReadBy {
    let first = readers.first().map_or(ReadBy::All, |(_, _, by)| *by);
    if readers.iter().any(|(_, _, by)| *by != first) {
        tracing::warn!(
            dags = ?readers.iter().map(|(dag, _, by)| (dag, by)).collect::<Vec<_>>(),
            "a depot's readers disagree on its read rule (its declarations read it differently): \
             `all` applies; declare it alike everywhere"
        );
        return ReadBy::All;
    }
    first
}

// A received Parcel's sender as the run `$2` holds its copy (`parcel_copies_held_run`).
pub(crate) const SENDERS_HELD: &str = "SELECT from_federation, from_sender FROM parcel_copies \
    WHERE held_run = $2{uuid} AND state = 'held' AND parcel_id = $1{uuid} \
    ORDER BY from_federation, from_sender LIMIT 3";
// A received Parcel's senders whose copy run `$2`'s DAG has: the Parcel by its ID
// (`depot_parcels_id`), its copy by its key (agy's second review of M5.5d1 and d3).
pub(crate) const SENDERS_OF_DAG: &str = "SELECT p.from_federation, p.from_sender \
    FROM depot_parcels p JOIN parcel_copies c ON c.from_federation = p.from_federation \
    AND c.from_sender = p.from_sender AND c.parcel_id = p.id \
    AND c.dag_id = (SELECT r.dag_id FROM runs r WHERE r.id = $2{uuid}) \
    WHERE p.id = $1{uuid} ORDER BY p.from_federation, p.from_sender LIMIT 3";

// Every lookup by sender and ID (decision note 110): another sender's ID is simply absent.
const STORED: &str = "SELECT read_by, depot, reply_to{text} FROM depot_parcels \
    WHERE id = $1{uuid} AND from_federation = $2 AND from_sender = $3";
// A DAG's pause is its trigger's switch; one run by hand only (no trigger) isn't paused.
const COPIES: &str = "SELECT c.dag_id, c.state, COALESCE(c.expired_why, c.refusal), \
    CASE WHEN t.paused THEN 1 ELSE 0 END FROM parcel_copies c \
    LEFT JOIN dag_triggers t ON t.dag_id = c.dag_id \
    WHERE c.parcel_id = $1{uuid} AND c.from_federation = $2 AND c.from_sender = $3 \
    ORDER BY c.dag_id";
const READERS: &str =
    "SELECT dag_id, senders{text}, read_by FROM depot_readers WHERE depot = $1 ORDER BY dag_id";
const OPEN: &str = "SELECT COUNT(*) FROM parcel_copies WHERE depot = $1 AND dag_id = $2 \
    AND from_federation = $3 AND from_sender = $4 AND state IN ('unread', 'held')";
const ANSWERED: &str = "SELECT p.to_federation, p.to_sender, r.dag_id, r.id{text} FROM parcels_out p \
    JOIN runs r ON r.id = p.run_id WHERE p.id = $1{uuid} AND r.state IN ('queued', 'running')";
const IN_BOX: &str = "SELECT COUNT(*) FROM parcel_copies c JOIN depot_parcels p \
    ON p.id = c.parcel_id AND p.from_federation = c.from_federation \
    AND p.from_sender = c.from_sender WHERE p.reply_to = $1{uuid} AND c.state IN ('unread', 'held')";
const INSERT_PARCEL: &str = "INSERT INTO depot_parcels (id, depot, reply_to, from_federation, \
    from_sender, own, key, in_reply_to, data, received_at, deadline, keep_until, read_by) \
    VALUES ($1{uuid}, $2, $3{uuid}, $4, $5, $6, $7, $8{uuid}, $9{json}, $10{ts}, $11{ts}, \
    $12{ts}, $13) ON CONFLICT (from_federation, from_sender, id) DO NOTHING";
// The runs the replies `$1` answer, still going, locked in their IDs' order (Postgres).
const INSERT_COPY: &str = "INSERT INTO parcel_copies (parcel_id, dag_id, depot, \
    from_federation, from_sender, received_at, state, returns, box_run) \
    VALUES ($1{uuid}, $2, $3, $4, $5, $6{ts}, $7, 0, $8{uuid})";

/// The answer to `$federation`'s `$sender`'s Parcel `$id` if stored: its state by its copies.
/// Another sender's of the same ID is another Parcel (decision note 110). Its readers' key is
/// noted in `$woke` to wake again once committed while a copy of it is unread, as stored (not as
/// the repeat says): its first delivery's commit answer may have been lost before its wakes were
/// woken again (agy's third and fourth reviews of M5.5d2).
macro_rules! stored_answer {
    ($tx:ident, $backend:ident, $id:expr, $federation:expr, $sender:expr, $woke:expr) => {{
        let stored: Option<(String, Option<String>, Option<String>)> =
            crate::query::query_as(sql($backend, STORED))
                .bind($id)
                .bind($federation)
                .bind($sender)
                .fetch_optional(&mut *$tx)
                .await?;
        match stored {
            Some((read_by, depot, reply_to)) => {
                let copies: Vec<CopyRow> = crate::query::query_as(sql($backend, COPIES))
                    .bind($id)
                    .bind($federation)
                    .bind($sender)
                    .fetch_all(&mut *$tx)
                    .await?;
                if copies.iter().any(|(_, state, _, _)| state == "unread") {
                    let woke: &mut crate::named_events::Woken = $woke;
                    match (depot, reply_to) {
                        (Some(depot), _) => woke.again(&format!("@depot:{depot}")),
                        (None, Some(answered)) => woke.again(&format!("@replies:{answered}")),
                        (None, None) => {}
                    }
                }
                Some(overall(ReadBy::parse(&read_by)?, &copies)?)
            }
            None => None,
        }
    }};
}

/// `dag`'s copies of `depot` in `depots`.
fn reader_of<'a>(
    depots: &'a mut [DepotRead],
    depot: &str,
    dag: &str,
) -> Option<&'a mut DepotReaderCopies> {
    depots
        .iter_mut()
        .find(|d| d.depot == depot)
        .and_then(|d| d.readers.iter_mut().find(|r| r.dag_id.as_str() == dag))
}

/// A depot as its deployment's page shows it (`parcels/depots/page`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DepotRead {
    /// Its name.
    pub depot: String,
    /// Its read rule.
    pub read_by: ReadBy,
    /// Each DAG reading it, with its copies.
    pub readers: Vec<DepotReaderCopies>,
}

/// One DAG's copies of a depot's Parcels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DepotReaderCopies {
    /// The DAG.
    pub dag_id: DagId,
    /// The read rule it declares: one differing from another reader's is a problem the page
    /// shows, the depot read `all` (decision note 124).
    pub read_by: ReadBy,
    /// Copies waiting for room (`[parcels] depot_per_sender`).
    pub waiting: u64,
    /// Copies unread.
    pub unread: u64,
    /// Copies held, each with its run.
    pub held: Vec<HeldCopy>,
}

/// A held copy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldCopy {
    /// Its Parcel.
    pub parcel_id: String,
    /// Its sender, `federation/sender`.
    pub sender: String,
    /// The run holding it.
    pub run_id: Option<RunId>,
}

impl Database {
    /// Takes what a postman delivers (decision 549, decision note 104), each answered with its
    /// Parcel's state or a hint, in order (`parcels/receipts/current-state`): one already here is
    /// never stored again; a Parcel is stored when a reader of its depot accepts its sender, a
    /// copy for each DAG whose reader does, unless one of them holds `cap` copies of that sender
    /// (`full`, nothing pushed out); a reply when the Parcel it answers is this deployment's, its
    /// run still going, and it comes from that Parcel's addressee, one copy for the run's DAG.
    /// A new one whose deadline lies too far is refused (`too_far`), or too long ago (`too_late`); one already here is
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
        // What its readers' waits and triggers were woken, as an event's post wakes (decision
        // 487): told once it is stored.
        let mut woke = crate::named_events::Woken::default();
        // Inside a scope: what it woke is told once it committed, also when the commit's
        // answer was lost (agy's fourth review of M5.5d2).
        let answers: Vec<Answer> = self
            .waking(async {
                let done: Vec<Answer> = in_tx!(self, |tx, backend| {
                    let mut answers = Vec::with_capacity(items.len());
                    // The readers' keys the stored copies wake, each once at the end.
                    let mut keys: std::collections::BTreeSet<String> =
                        std::collections::BTreeSet::new();
                    // Each depot's readers read once per delivery (agy's review of M5.5c1).
                    let mut readers_of: HashMap<&str, Readers> = HashMap::new();
                    for item in items {
                        if let Some(answer) = stored_answer!(
                            tx,
                            backend,
                            item.id,
                            item.federation,
                            item.sender,
                            &mut woke
                        ) {
                            answers.push(answer);
                            continue;
                        }
                        // Only a new one: one stored is answered whatever its deadline (agy's third
                        // review of M5.5c: a repeat after the limit was lowered got `too_far`).
                        if !matches!(item.what, Incoming::Probe) && item.deadline > furthest {
                            answers.push(Answer::NotHere(NotHere::TooFar));
                            continue;
                        }
                        // As `forget_received_parcels` forgets: one it may have forgotten is
                        // never new again, whoever published it again (B375).
                        let keep_until = item
                            .deadline
                            .checked_add(deadlines.skew)
                            .unwrap_or(Timestamp::MAX);
                        if !matches!(item.what, Incoming::Probe) && keep_until <= now {
                            answers.push(Answer::NotHere(NotHere::TooLate));
                            continue;
                        }
                        let (depot, reply_to, box_run, data, read_by, dags) = match &item.what {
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
                                // Over every reader of the depot, not only those taking from this
                                // sender: the rule the depots page shows (Codex's review of DN121).
                                let read_by = rule_of(readers);
                                (Some(*depot), None, None, *data, read_by, dags)
                            }
                            Incoming::Reply { data } => {
                                let Some(answered) = item.in_reply_to else {
                                    answers.push(Answer::NotHere(NotHere::NothingToAnswer));
                                    continue;
                                };
                                let to: Option<(String, String, String, String)> =
                                    crate::query::query_as(sql(backend, ANSWERED))
                                        .bind(answered)
                                        .fetch_optional(&mut *tx)
                                        .await?;
                                let dag = match to {
                                    None => {
                                        answers.push(Answer::NotHere(NotHere::NothingToAnswer));
                                        continue;
                                    }
                                    Some((federation, sender, _, _))
                                        if federation != item.federation
                                            || sender != item.sender =>
                                    {
                                        answers.push(Answer::NotHere(NotHere::NotItsAddressee));
                                        continue;
                                    }
                                    Some((_, _, dag, run)) => (dag, run),
                                };
                                let (dag, run) = dag;
                                let held: i64 = crate::query::query_scalar(sql(backend, IN_BOX))
                                    .bind(answered)
                                    .fetch_one(&mut *tx)
                                    .await?;
                                if held >= cap {
                                    answers.push(Answer::Full);
                                    continue;
                                }
                                (
                                    None,
                                    Some(answered),
                                    Some(run),
                                    *data,
                                    ReadBy::All,
                                    vec![(dag, false)],
                                )
                            }
                        };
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
                                    .bind(box_run.as_deref())
                                    .execute(&mut *tx)
                                    .await?;
                            }
                            // Its readers look at once: a wait parked on its depot (or its reply box),
                            // a trigger reading it.
                            if dags.iter().any(|(_, full)| !full) {
                                match (depot, reply_to) {
                                    (Some(depot), _) => keys.insert(format!("@depot:{depot}")),
                                    (None, Some(answered)) => {
                                        keys.insert(format!("@replies:{answered}"))
                                    }
                                    (None, None) => false,
                                };
                            }
                            answers.push(Answer::delivered());
                        } else {
                            // Stored by another delivery of its sender meanwhile (Postgres): its state.
                            answers.push(
                                stored_answer!(
                                    tx,
                                    backend,
                                    item.id,
                                    item.federation,
                                    item.sender,
                                    &mut woke
                                )
                                .unwrap_or(Answer::NotHere(NotHere::Unknown)),
                            );
                        }
                    }
                    crate::named_events::wake_many!(tx, backend, &keys, &mut woke);
                    answers
                });
                self.tell_woken(std::mem::take(&mut woke)).await;
                Ok(done)
            })
            .await?;
        Ok(answers)
    }

    /// Marks Parcels `ids` this deployment sent as carried: every bus of the postman that took
    /// them from its outbox took them too (B340, decision note 119). Handed out whole until
    /// then; their repeats stop once the receipt they wait for is in as well. How many were
    /// marked.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the statement fails.
    pub async fn parcels_carried(&self, ids: &[String]) -> Result<u64, DbError> {
        const CARRIED: &str = "UPDATE parcels_out SET carried = TRUE, \
            next_try_at = CASE WHEN (awaits = 'delivered' AND state <> 'sending') \
            OR state IN ('partly_read_final', 'read', 'expired', 'refused') THEN NULL \
            ELSE next_try_at END \
            WHERE id IN (SELECT value{uuid} FROM {json_each}($1{json})) AND NOT carried";
        // Rows locked in ID order first, as `take_receipts` locks them, so two webservers never
        // wait on each other in a cycle (agy's second review of M5.5d1 and d3).
        const LOCK: &str = "SELECT id FROM parcels_out \
            WHERE id IN (SELECT value{uuid} FROM {json_each}($1{json})) ORDER BY id FOR UPDATE";
        if ids.is_empty() {
            return Ok(0);
        }
        let ids = serde_json::to_string(ids).unwrap_or_default();
        Ok(in_tx!(self, |tx, backend| {
            if backend == crate::backend::Backend::Postgres {
                crate::query::query(sql(backend, LOCK))
                    .bind(&ids)
                    .execute(&mut *tx)
                    .await?;
            }
            crate::query::query(sql(backend, CARRIED))
                .bind(&ids)
                .execute(&mut *tx)
                .await?
                .rows_affected()
        }))
    }

    /// Takes receipts and hints about Parcels this deployment sent (decision 549, decision notes
    /// 102 and 104), one Parcel at a time (its row locked on Postgres, so two webservers taking
    /// receipts at once never move it back; agy's review of M5.5c1): one about a Parcel not
    /// here, or not from the deployment it went to, is ignored (`false`). A receipt is kept once
    /// per deployment and DAG; the Parcel's own state (no DAG) moves it forward only (`sending`,
    /// `delivered`, then `read`, `expired` or `refused`), the one its sender waits for stopping its repeats;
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
            WHERE said IN ('delivered', 'partly_read', 'partly_read_final', 'read', 'expired', \
            'refused') DO NOTHING";
        const HINT: &str = "INSERT INTO parcel_receipts (parcel_id, said, reason, federation, \
            sender, dag, postman, at) VALUES ($1{uuid}, $2, $3, $4, $5, '', $6, $7{ts}) \
            ON CONFLICT (parcel_id, said, postman) WHERE said NOT IN ('delivered', \
            'partly_read', 'partly_read_final', 'read', 'expired', 'refused') DO UPDATE SET reason = excluded.reason, federation = excluded.federation, \
            sender = excluded.sender, at = excluded.at";
        // Its repeats stop at the receipt it waits for once every bus took it too (B340).
        const MOVE: &str = "UPDATE parcels_out SET state = $2, \
            next_try_at = CASE WHEN $3 AND carried THEN NULL ELSE next_try_at END \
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
                    // nor a `partly_read` (some DAG processed it, decision note 107); a final
                    // state moves no more (DN113).
                    let next = match from {
                        from if from.is_final() => None,
                        OutState::PartlyRead
                            if matches!(to, OutState::Expired | OutState::Refused) =>
                        {
                            None
                        }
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

    /// The receipts kept for each of Parcels `ids` (sent here), by Parcel: one statement for a
    /// run's page, not one a Parcel (agy's review of M5.5d1 and d3).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the statement fails or a row doesn't read.
    pub async fn parcels_receipts(
        &self,
        ids: &[String],
    ) -> Result<std::collections::HashMap<String, Vec<KeptReceipt>>, DbError> {
        const READ: &str = "SELECT parcel_id{text}, said, reason, federation, sender, dag, \
            postman, {ts<}at{>ts} FROM parcel_receipts \
            WHERE parcel_id IN (SELECT value{uuid} FROM {json_each}($1{json})) \
            ORDER BY parcel_id, at, said, dag";
        type Row = (
            String,
            String,
            Option<String>,
            String,
            String,
            String,
            String,
            String,
        );
        let mut found = std::collections::HashMap::<String, Vec<KeptReceipt>>::new();
        if ids.is_empty() {
            return Ok(found);
        }
        let ids = serde_json::to_string(ids).unwrap_or_default();
        let rows: Vec<Row> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, READ))
                .bind(&ids)
                .fetch_all(pool)
                .await?
        });
        for (id, said, reason, federation, sender, dag, postman, at) in rows {
            found.entry(id).or_default().push(KeptReceipt {
                said,
                reason,
                federation,
                sender,
                dag: (!dag.is_empty()).then_some(dag),
                postman,
                at: parse_time("parcel_receipts.at", &at)?,
            });
        }
        Ok(found)
    }

    /// The Parcels run `run_id` sent, oldest first, `most` at most: what its page shows with
    /// their receipts (`parcels/receipts/kinds`, `/hints`).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the statement fails or a row doesn't read.
    pub async fn run_parcels(&self, run_id: &RunId, most: u32) -> Result<Vec<OutParcel>, DbError> {
        const OF_RUN: &str = "SELECT id{text}, to_federation, to_sender, depot, key, \
            in_reply_to{text}, data{text}, annotations{text}, {ts<}sent_at{>ts}, {ts<}deadline{>ts}, state, awaits \
            FROM parcels_out WHERE run_id = $1{uuid} ORDER BY sent_at, id LIMIT $2";
        let rows: Vec<OutRow> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, OF_RUN))
                .bind(run_id)
                .bind(i64::from(most))
                .fetch_all(pool)
                .await?
        });
        rows.into_iter().map(out_parcel).collect()
    }

    /// This deployment's depots as its page shows them (`parcels/depots/page`): each DAG reading
    /// one, its read rule, its waiting and unread copies counted, and its held ones (`most` at
    /// most for each DAG of each depot, so one busy DAG hides no other's: agy's review of
    /// M5.5d1 and d3) with the run holding each.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails or a row doesn't read.
    pub async fn depots(&self, most: u32) -> Result<Vec<DepotRead>, DbError> {
        const READERS: &str = "SELECT depot, dag_id, read_by FROM depot_readers \
            ORDER BY depot, dag_id";
        const COUNTS: &str = "SELECT depot, dag_id, state, COUNT(*) FROM parcel_copies \
            WHERE depot IS NOT NULL AND state IN ('waiting', 'unread') \
            GROUP BY depot, dag_id, state";
        const HELD: &str = "SELECT depot, dag_id, parcel_id, from_federation, from_sender, \
            held_run FROM (SELECT depot, dag_id, parcel_id{text} AS parcel_id, from_federation, \
            from_sender, held_run{text} AS held_run, received_at, ROW_NUMBER() OVER \
            (PARTITION BY depot, dag_id ORDER BY received_at, parcel_id) AS place \
            FROM parcel_copies WHERE depot IS NOT NULL AND state = 'held') held \
            WHERE place <= $1 ORDER BY depot, dag_id, received_at, parcel_id";
        type Read = (
            Vec<(String, String, String)>,
            Vec<(String, String, String, i64)>,
            Vec<(String, String, String, String, String, Option<String>)>,
        );
        let (readers, counts, held): Read = on_pool!(self, |pool, backend| {
            (
                crate::query::query_as(sql(backend, READERS))
                    .fetch_all(&mut *pool)
                    .await?,
                crate::query::query_as(sql(backend, COUNTS))
                    .fetch_all(&mut *pool)
                    .await?,
                crate::query::query_as(sql(backend, HELD))
                    .bind(i64::from(most))
                    .fetch_all(&mut *pool)
                    .await?,
            )
        });
        let mut depots: Vec<DepotRead> = Vec::new();
        for (depot, dag_id, read_by) in readers {
            let read_by = ReadBy::parse(&read_by)?;
            let reader = DepotReaderCopies {
                dag_id: crate::runs::dag_id_of(dag_id.clone())?,
                read_by,
                waiting: 0,
                unread: 0,
                held: Vec::new(),
            };
            match depots.last_mut() {
                Some(last) if last.depot == depot => {
                    // Readers disagreeing: `all` applies, as a Parcel is stored (`rule_of`;
                    // agy's third review of M5.5d1 and d3).
                    if last.read_by != read_by {
                        last.read_by = ReadBy::All;
                    }
                    last.readers.push(reader);
                }
                _ => depots.push(DepotRead {
                    depot,
                    read_by,
                    readers: vec![reader],
                }),
            }
        }
        for (depot, dag, state, count) in counts {
            if let Some(reader) = reader_of(&mut depots, &depot, &dag) {
                let count = u64::try_from(count).unwrap_or(0);
                if state == "waiting" {
                    reader.waiting = count;
                } else {
                    reader.unread = count;
                }
            }
        }
        for (depot, dag, parcel_id, federation, sender, run_id) in held {
            if let Some(reader) = reader_of(&mut depots, &depot, &dag) {
                reader.held.push(HeldCopy {
                    parcel_id,
                    sender: format!("{federation}/{sender}"),
                    run_id: run_id.map(Into::into),
                });
            }
        }
        Ok(depots)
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
        run: Option<&RunId>,
    ) -> Result<Vec<(String, String)>, DbError> {
        // The copy `run` holds, then its DAG's, then any: the first found decides (the user,
        // 2026-12-09, agy's review of M5.5d1 and d3: a task's reply found its own Parcel's
        // sender only when no other sender used the ID).
        const READ: &str = "SELECT from_federation, from_sender FROM depot_parcels \
            WHERE id = $1{uuid} ORDER BY from_federation, from_sender LIMIT 3";
        let rows: Vec<(String, String)> = on_pool!(self, |pool, backend| {
            let mut rows = Vec::new();
            if let Some(run) = run {
                for statement in [SENDERS_HELD, SENDERS_OF_DAG] {
                    rows = crate::query::query_as(sql(backend, statement))
                        .bind(id)
                        .bind(run)
                        .fetch_all(&mut *pool)
                        .await?;
                    if !rows.is_empty() {
                        break;
                    }
                }
            }
            if rows.is_empty() {
                rows = crate::query::query_as(sql(backend, READ))
                    .bind(id)
                    .fetch_all(&mut *pool)
                    .await?;
            }
            rows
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
            AND from_sender = $4 AND state = 'waiting' ORDER BY received_at, parcel_id LIMIT $5) \
            RETURNING from_federation, from_sender, parcel_id{text}, depot";
        let cap = i64::try_from(cap.get()).unwrap_or(i64::MAX);
        // Their readers woken: a wait parked on the depot meanwhile looks again (agy's third
        // review of M5.5d2).
        let mut woke = crate::named_events::Woken::default();
        // Inside a scope: what it woke is told once it committed, also when the commit's
        // answer was lost (agy's fourth review of M5.5d2).
        let promoted: u64 = self
            .waking(async {
                let done: u64 = in_tx!(self, |tx, backend| {
                    let keys: Vec<(Option<String>, String, String, String)> =
                        crate::query::query_as(sql(backend, KEYS))
                            .bind(i64::from(batch))
                            .bind(cap)
                            .fetch_all(&mut *tx)
                            .await?;
                    // At most `batch` copies a transaction, as every retention batch.
                    let mut promoted = 0_u64;
                    let mut unread: Vec<super::holds::Unread> = Vec::new();
                    for (depot, dag, federation, sender) in keys {
                        let left = i64::from(batch)
                            .saturating_sub(i64::try_from(promoted).unwrap_or(i64::MAX));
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
                            let now_unread: Vec<super::holds::Unread> =
                                crate::query::query_as(sql(backend, PROMOTE))
                                    .bind(depot.as_deref())
                                    .bind(&dag)
                                    .bind(&federation)
                                    .bind(&sender)
                                    .bind(room)
                                    .fetch_all(&mut *tx)
                                    .await?;
                            promoted += u64::try_from(now_unread.len()).unwrap_or(u64::MAX);
                            unread.extend(now_unread);
                        }
                    }
                    // Their readers woken once, however many keys promoted them.
                    super::holds::wake_readers!(tx, backend, unread, &mut woke);
                    promoted
                });
                self.tell_woken(std::mem::take(&mut woke)).await;
                Ok(done)
            })
            .await?;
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
                crate::query::query(sql(backend, super::CLEAR_DONE))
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
            (SELECT 1 FROM runs r WHERE r.id = p.run_id \
                AND (r.state IN ('queued', 'running') OR r.parcels_open))) \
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
        dag_id: &DagId,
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
