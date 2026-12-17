//! Holding a DAG's copies for a step or a run (decision 549, `parcels/depots/held`): a reader
//! takes the oldest unread copies it matches, held by what took them until their run settles
//! them. Taking is idempotent: what a holder already holds is what it takes again, so a round
//! repeated, a master restarting or a retry gets the same Parcels (decision note 104).

use jiff::Timestamp;
use schedr_model::parcels::SenderPattern;
use schedr_model::{DagId, RunId};
use std::collections::BTreeSet;

use crate::database::{Database, DbError};
use crate::query::{from_json, in_tx, on_pool, parse_time, sql};

/// Where a reader takes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source<'a> {
    /// A depot of this deployment.
    Depot(&'a str),
    /// The replies to a Parcel this deployment sent, by its ID.
    Replies(&'a str),
}

/// Which Parcels a reader takes.
#[derive(Debug, Clone, Copy)]
pub struct Take<'a> {
    /// The DAG reading.
    pub dag_id: &'a DagId,
    /// Where from.
    pub source: Source<'a>,
    /// The senders it accepts; none: any (a reply box's).
    pub senders: &'a [SenderPattern],
    /// Only Parcels of this key.
    pub key: Option<&'a str>,
    /// Only those referring to this Parcel ID.
    pub in_reply_to: Option<&'a str>,
    /// The most it takes (1 for a reader without `all=True`).
    pub most: u32,
    /// The step settling them (`settled_by=`); `None`: the run's end.
    pub settled_by: Option<&'a str>,
    /// Only copies after this one in the order copies are taken in (a sensor's function said
    /// `NOT_YET` to it): a copy stored in the same instant is still taken, another sender's of
    /// the same ID too.
    pub after: Option<After<'a>>,
}

/// A copy's place in the order copies are taken in: when it was stored, then its ID, its
/// sender's federation and name (two senders may send the same ID: agy's second review of
/// M5.5d2), a total order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct After<'a> {
    /// When it was stored.
    pub at: Timestamp,
    /// Its Parcel's ID.
    pub id: &'a str,
    /// Its sender's federation.
    pub federation: &'a str,
    /// Its sender's name.
    pub sender: &'a str,
}

/// A Parcel taken, as a step is handed it (`ReceivedParcel`).
#[derive(Debug, Clone, PartialEq)]
pub struct TakenParcel {
    /// Its ID.
    pub id: String,
    /// Its sender's federation.
    pub federation: String,
    /// Its sender's name.
    pub sender: String,
    /// Its depot; `None` for a reply.
    pub depot: Option<String>,
    /// Its key.
    pub key: Option<String>,
    /// The Parcel it refers to.
    pub in_reply_to: Option<String>,
    /// Its data.
    pub data: serde_json::Value,
    /// When this deployment stored it.
    pub received_at: Timestamp,
    /// How many times it came back unread to this DAG (a run that held it failed): a
    /// trigger's runs of it tell their takes apart by it.
    pub returns: u32,
}

type Row = (
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    String,
    i32,
);

/// What a taken Parcel reads: its row's columns, then `FROM ...`.
macro_rules! taken_columns {
    () => {
        "SELECT p.id{text}, p.from_federation, p.from_sender, p.depot, p.key, \
        p.in_reply_to{text}, p.data{text}, {ts<}p.received_at{>ts}, c.returns \
        FROM parcel_copies c JOIN depot_parcels p ON p.id = c.parcel_id \
        AND p.from_federation = c.from_federation AND p.from_sender = c.from_sender "
    };
}
// What a holder holds of a DAG, oldest first.
const HELD: &str = concat!(
    taken_columns!(),
    "WHERE c.held_by = $1{uuid} AND c.dag_id = $2 AND c.state = 'held' \
    ORDER BY c.received_at, c.parcel_id, c.from_federation, c.from_sender"
);
// The unread copies a reader takes, in the order taken: `$1` the DAG, `$2` the depot or the
// replied Parcel, `$3` the key, `$4` `in_reply_to`, `$5` the most, `$6`..`$9` the copy after
// which (`After`), then each accepted sender pattern's federation and name, `*` for any (the
// reader's senders in the statement: a reader narrowed after copies of others arrived never
// reads them; agy's second review of M5.5d2).
fn unread_sql(source: &Source<'_>, senders: &[SenderPattern]) -> String {
    let from = match source {
        Source::Depot(_) => "c.depot = $2",
        Source::Replies(_) => "c.depot IS NULL AND p.reply_to = $2{uuid}",
    };
    let accepted = if senders.is_empty() {
        // A reply box reads its addressee's replies, checked as they came; a depot reader
        // accepting no sender reads none, as none is stored for it (agy's third review of
        // M5.5d2: it read every sender's).
        match source {
            Source::Depot(_) => " AND 1 = 0".to_owned(),
            Source::Replies(_) => String::new(),
        }
    } else {
        let each: Vec<String> = (0..senders.len())
            .map(|i| {
                let (f, s) = (10 + 2 * i, 11 + 2 * i);
                format!(
                    "((${f} = '*' OR c.from_federation = ${f}) AND (${s} = '*' OR c.from_sender = ${s}))"
                )
            })
            .collect();
        format!(" AND ({})", each.join(" OR "))
    };
    format!(
        "{} WHERE c.state = 'unread' AND c.dag_id = $1 AND {from}{accepted} \
        AND ($3{{text}} IS NULL OR p.key = $3{{text}}) \
        AND ($4{{uuid}} IS NULL OR p.in_reply_to = $4{{uuid}}) \
        AND ($6{{ts}} IS NULL OR (c.received_at, c.parcel_id, c.from_federation, c.from_sender) \
            > ($6{{ts}}, $7{{uuid}}, $8, $9)) \
        ORDER BY c.received_at, c.parcel_id, c.from_federation, c.from_sender LIMIT $5",
        taken_columns!()
    )
}

// The copy taken: still unread, so two takers never hold one; with the run whose end settles
// it (the holding step's, or the holder itself, a run).
const HOLD: &str = "UPDATE parcel_copies SET state = 'held', held_by = $1{uuid}, settled_by = $2, \
    held_run = COALESCE((SELECT t.run_id FROM task_instances t WHERE t.id = $1{uuid}), $1{uuid}) \
    WHERE from_federation = $3 AND from_sender = $4 AND parcel_id = $5{uuid} AND dag_id = $6 \
    AND state = 'unread'";
// The run a holder (a task instance, or a trigger's run itself) holds for, marked open: a round
// settles its copies once it ends (B332, decision note 117).
// The mark is written only when it isn't set, so a run holding many copies is written once.
// A take and a hold run in the dispatcher, as a round's clearing does: in order, no lock. A
// reply comes beside it (the webserver): its delivery locks the run's row first on Postgres
// (`LOCK_ANSWERED_RUNS`), which orders it with the clearing (`PICK`). `$1`: a task instance or
// a run.
macro_rules! holder_run {
    () => {
        "COALESCE((SELECT t.run_id FROM task_instances t WHERE t.id = $1{uuid}), $1{uuid})"
    };
}
pub(crate) const MARK_OPEN: &str = concat!(
    "UPDATE runs SET parcels_open = TRUE WHERE id = ",
    holder_run!(),
    " AND NOT parcels_open"
);
/// Marks the run `$holder` holds for (a task instance or the run) open, as [`MARK_OPEN`] says.
macro_rules! mark_open {
    ($tx:expr, $backend:expr, $holder:expr) => {{
        crate::query::query(sql($backend, crate::parcels::holds::MARK_OPEN))
            .bind($holder)
            .execute(&mut *$tx)
            .await?;
    }};
}
// A step that took looks again at once: it was parked on its depot before the take (decision
// 487), and is to be assigned or ended now (agy's review of M5.5d2).
const UNPARK: &str = "UPDATE task_instances SET look_at = NULL WHERE id = $1{uuid} \
    AND state = 'queued' AND look_at IS NOT NULL";

/// The oldest unread copies `$take` matches, `$take.most` at most, read on `$on`.
macro_rules! unread_matching {
    ($on:expr, $backend:expr, $take:expr) => {{
        let take: &Take<'_> = $take;
        let text = unread_sql(&take.source, take.senders);
        let from = match take.source {
            Source::Depot(depot) => depot,
            Source::Replies(id) => id,
        };
        let mut read = crate::query::query_as::<_, Row>(crate::query::sql_text($backend, &text))
            .bind(take.dag_id)
            .bind(from)
            .bind(take.key)
            .bind(take.in_reply_to)
            .bind(i64::from(take.most))
            .bind(take.after.map(|a| crate::query::db_time(a.at)))
            .bind(take.after.map(|a| a.id))
            .bind(take.after.map(|a| a.federation))
            .bind(take.after.map(|a| a.sender));
        for pattern in take.senders {
            let (federation, sender) = pattern.parts();
            read = read.bind(federation).bind(sender);
        }
        let rows: Vec<Row> = read.fetch_all($on).await?;
        rows
    }};
}

fn taken(row: Row) -> Result<TakenParcel, DbError> {
    Ok(TakenParcel {
        id: row.0,
        federation: row.1,
        sender: row.2,
        depot: row.3,
        key: row.4,
        in_reply_to: row.5,
        data: row
            .6
            .map(|data| from_json("depot_parcels.data", &data))
            .transpose()?
            .unwrap_or(serde_json::Value::Null),
        received_at: parse_time("depot_parcels.received_at", &row.7)?,
        returns: u32::try_from(row.8).unwrap_or(0),
    })
}

impl Database {
    /// The Parcels `holder` (a step's task instance, or a run) takes through a reader: what it
    /// holds already of the DAG, else the oldest unread copies it matches, `take.most` at most,
    /// now held by it. A step that took anything looks again at once. Empty when none waits.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails or a row doesn't read.
    pub async fn take_parcels(
        &self,
        holder: &str,
        take: &Take<'_>,
    ) -> Result<Vec<TakenParcel>, DbError> {
        let rows: Vec<Row> = in_tx!(self, |tx, backend| {
            // A task instance takes only while it is queued: one cancelled since the round's
            // reads (or its run) takes nothing, or its run's end would count a return on a copy
            // it never had (agy's thirteenth review of M5.5d2). The master cancels in the same
            // dispatcher, so what this reads stands.
            let state: Option<String> = crate::query::query_scalar(sql(backend, HOLDER_STATE))
                .bind(holder)
                .fetch_optional(&mut *tx)
                .await?;
            let taking = state
                .as_deref()
                .is_none_or(|s| s == schedr_model::TaskInstanceState::Queued.as_str());
            let held: Vec<Row> = if taking {
                crate::query::query_as(sql(backend, HELD))
                    .bind(holder)
                    .bind(take.dag_id)
                    .fetch_all(&mut *tx)
                    .await?
            } else {
                Vec::new()
            };
            let held = if !taking {
                held
            } else if held.is_empty() {
                let unread: Vec<Row> = unread_matching!(&mut *tx, backend, take);
                let mut held = Vec::new();
                for row in unread {
                    let holds = crate::query::query(sql(backend, HOLD))
                        .bind(holder)
                        .bind(take.settled_by)
                        .bind(&row.1)
                        .bind(&row.2)
                        .bind(&row.0)
                        .bind(take.dag_id)
                        .execute(&mut *tx)
                        .await?
                        .rows_affected();
                    if holds == 1 {
                        held.push(row);
                    }
                }
                held
            } else {
                held
            };
            if !held.is_empty() {
                crate::query::query(sql(backend, UNPARK))
                    .bind(holder)
                    .execute(&mut *tx)
                    .await?;
                mark_open!(tx, backend, holder);
            }
            held
        });
        rows.into_iter().map(taken).collect()
    }

    /// The oldest unread copies `take` matches, `take.most` at most, held by no one yet: what a
    /// Parcels trigger starts runs for, holding each for its run with [`Self::hold_parcels`] in
    /// the transaction that stores them.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails or a row doesn't read.
    pub async fn unread_parcels(&self, take: &Take<'_>) -> Result<Vec<TakenParcel>, DbError> {
        let rows: Vec<Row> = on_pool!(self, |pool, backend| {
            unread_matching!(&mut *pool, backend, take)
        });
        rows.into_iter().map(taken).collect()
    }

    /// Holds each of a DAG's copies for its run (`(parcel, run ID)`), settled by `settled_by` or
    /// the run's end: inside the transaction storing the runs, so a copy is never held for a run
    /// that isn't stored.
    ///
    /// # Errors
    ///
    /// [`DbError::InvalidData`] when a copy isn't unread any more (taken meanwhile): the caller
    /// rolls back; [`DbError`] if a statement fails.
    pub async fn hold_parcels(
        &self,
        dag_id: &DagId,
        settled_by: Option<&str>,
        holds: &[(&TakenParcel, &RunId)],
    ) -> Result<(), DbError> {
        in_tx!(self, |tx, backend| {
            let runs: BTreeSet<&str> = holds.iter().map(|(_, run)| run.as_str()).collect();
            for run in runs {
                mark_open!(tx, backend, run);
            }
            for (parcel, run) in holds {
                let held = crate::query::query(sql(backend, HOLD))
                    .bind(*run)
                    .bind(settled_by)
                    .bind(&parcel.federation)
                    .bind(&parcel.sender)
                    .bind(&parcel.id)
                    .bind(dag_id)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();
                if held != 1 {
                    return Err(DbError::InvalidData {
                        what: "parcel_copies.state",
                        reason: format!(
                            "{}/{}'s Parcel {} isn't unread for `{dag_id}` any more",
                            parcel.federation, parcel.sender, parcel.id
                        ),
                    });
                }
            }
        });
        Ok(())
    }
}

/// Which held copies and reply boxes a settling pass reads (B332, decision note 117).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settling {
    /// A round's: the open runs that ended (`runs.parcels_open`), a batch of them a pass,
    /// their marks cleared once nothing of theirs is left; skipped by the round's probe when
    /// none is. Only a round clears marks: a take and a hold run in the same dispatcher, so
    /// they need no lock against it (decision note 117).
    Due,
    /// The retention job's: every held copy and open reply box of a run that ended or is gone.
    /// It clears no mark.
    Full,
}

/// The held copies a settling pass in `$mode` reads: of its picked runs (`$runs`, JSON) or all,
/// `$batch` at most.
macro_rules! settling_rows {
    ($tx:expr, $backend:expr, $mode:expr, $runs:expr, $batch:expr) => {{
        let rows: Vec<SettledRow> = match $mode {
            Settling::Due => {
                crate::query::query_as(sql($backend, SETTLED_DUE))
                    .bind($runs)
                    .bind(i64::from($batch))
                    .fetch_all(&mut *$tx)
                    .await?
            }
            Settling::Full => {
                crate::query::query_as(sql($backend, SETTLED))
                    .bind(i64::from($batch))
                    .fetch_all(&mut *$tx)
                    .await?
            }
        };
        rows
    }};
}

/// The reply boxes a settling pass in `$mode` closes: its picked runs' (`$runs`, JSON), every
/// box of a run no longer going for a full pass, `$batch` replies at most.
macro_rules! closing_boxes {
    ($tx:expr, $backend:expr, $mode:expr, $runs:expr, $batch:expr) => {{
        let open: Vec<(String, String, String, String)> = match $mode {
            Settling::Due => {
                crate::query::query_as(sql($backend, BOXES_DUE))
                    .bind($runs)
                    .bind(i64::from($batch))
                    .fetch_all(&mut *$tx)
                    .await?
            }
            Settling::Full => {
                crate::query::query_as(sql($backend, BOXES_FULL))
                    .bind(i64::from($batch))
                    .fetch_all(&mut *$tx)
                    .await?
            }
        };
        let read = open.len();
        let closed: Vec<(String, String, String)> = if open.is_empty() {
            Vec::new()
        } else {
            let ids: BTreeSet<&str> = open.iter().map(|(_, _, id, _)| id.as_str()).collect();
            let keys: Vec<String> = open
                .iter()
                .map(|(f, s, id, dag)| format!("{f}/{s}/{id}/{dag}"))
                .collect();
            crate::query::query_as(sql($backend, CLOSE_REPLIES))
                .bind(crate::query::to_json(&ids))
                .bind(crate::query::to_json(&keys))
                .fetch_all(&mut *$tx)
                .await?
        };
        (read, closed)
    }};
}

/// A round's (`$mode` `Due`) open runs that ended, `$batch` at most, locked on Postgres
/// (`PICK`); none for another pass: only a round's clears marks.
macro_rules! picked_runs {
    ($tx:expr, $backend:expr, $mode:expr, $batch:expr) => {{
        if $mode == Settling::Due {
            let pick = match $backend {
                crate::backend::Backend::Sqlite => PICK.to_owned(),
                crate::backend::Backend::Postgres => format!("{PICK} FOR UPDATE"),
            };
            crate::query::query_scalar(crate::query::sql_text($backend, &pick))
                .bind(i64::from($batch))
                .fetch_all(&mut *$tx)
                .await?
        } else {
            Vec::new()
        }
    }};
}

/// Who refuses a held copy: the attempt, as its worker holds it, and its run.
#[derive(Debug, Clone, Copy)]
pub struct RefusedBy<'a> {
    /// The attempt's hold.
    pub hold: &'a schedr_model::hold::HoldId,
    /// The worker it runs on.
    pub worker_id: &'a schedr_model::WorkerId,
    /// Its run, the copy's holder.
    pub run_id: &'a RunId,
}

/// What refusing a held copy did ([`Database::refuse_parcel`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    /// It is refused, now or before.
    Refused,
    /// The run holds no copy of that Parcel.
    NotHeld,
    /// The attempt ended, or its cleanup moved, since it was checked.
    NotOpen,
    /// It holds one of several senders' Parcels of that ID: these, three at most.
    Several(Vec<String>),
}

/// What one settling pass did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Settled {
    /// Copies read: their run (or their `settled_by` step) settled them.
    pub read: u64,
    /// Copies refused by their run (decision 557).
    pub refused: u64,
    /// Copies back unread: their run failed, was cancelled first or is gone.
    pub returned: u64,
    /// Copies expired: returned `max_returns` times, or replies unread when their box closed.
    pub expired: u64,
    /// The pass read as many held copies as its batch: more may be due (agy's sixth review of
    /// M5.5d2: a pass that stopped there isn't one that settled everything up to its time).
    pub more: bool,
}

/// The copies settling may have work on: held ones, and replies in a box not yet closed. The
/// read's `FROM ... WHERE` and its probe check's (decision 485), so an idle round skips it.
macro_rules! settle_from {
    () => {
        // An open run that ended, on its partial index (`runs_parcels_open`); copies a
        // `settled_by` step settles are the slow parts' (agy's ninth review of M5.5d2).
        "FROM runs r WHERE r.parcels_open AND r.state IN ('success', 'failed', 'cancelled')"
    };
}
pub(crate) use settle_from;

// The held copies settled now: their run ended or is gone (a hold for what doesn't exist
// settles as a failed run's: agy's third review of M5.5d2, a second statement for it skipped
// `max_returns`), or their `settled_by` step succeeded in it as a whole (`map_index = -1`, a
// mapped step's every instance; agy's review of M5.5d2). With the run's state (none: gone) and
// whether that step did.
// Whether a held copy `c`'s `settled_by` step succeeded in its run; NULL when its reader named
// none. Looked at only once the run ended, nothing moving any more (decision note 120: a named
// step alone decides, the run's success or failure not counting).
macro_rules! step_settled {
    () => {
        "CASE WHEN c.settled_by IS NULL THEN NULL ELSE EXISTS (SELECT 1 FROM task_instances s \
        WHERE s.run_id = c.held_run AND s.task_id = c.settled_by AND s.map_index = -1 \
        AND s.state = 'success') END"
    };
}
macro_rules! settled_rows {
    () => {
        concat!(
            "FROM parcel_copies c LEFT JOIN runs r ON r.id = c.held_run \
            WHERE c.state = 'held' AND (r.id IS NULL \
            OR r.state IN ('success', 'failed', 'cancelled'))"
        )
    };
}
const SETTLED: &str = concat!(
    "SELECT c.from_federation, c.from_sender, c.parcel_id{text}, c.dag_id, c.held_run{text}, c.depot, c.returns, \
    c.refusal IS NOT NULL, r.state, ",
    step_settled!(),
    " ",
    settled_rows!(),
    " LIMIT $1"
);
// A reply box closed with its sending run (`parcels/replies/box`), unread replies in it: no
// run still open holds the Parcel they answer, whether that run ended or its Parcel or run is
// gone already (agy's second review of M5.5d2: an inner join left those open for good).
macro_rules! closable_rows {
    () => {
        // By the box's run, written on the reply as it was stored: gone, or no longer going
        // (agy's tenth review of M5.5d2: through the sent Parcel's row, a reply whose Parcel
        // was forgotten first went unseen).
        "FROM parcel_copies c WHERE c.state IN ('waiting', 'unread') AND c.depot IS NULL \
            AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.id = c.box_run \
                AND r.state IN ('queued', 'running'))"
    };
}
// A round's settling (B332, decision note 117): the runs marked open (`runs.parcels_open`,
// set as they come to hold a copy or have a reply in a box) that ended, through their partial
// index `runs_parcels_open`, then their held copies (`parcel_copies_held_run`); only ended runs,
// nothing moving any more (decision note 120). A copy whose run is gone is the full pass's, the
// retention job's. `$step`: whether its `settled_by` step settled it.
macro_rules! settled_due_columns {
    ($($step:tt)+) => {
        concat!(
            "SELECT c.from_federation, c.from_sender, c.parcel_id{text}, c.dag_id, \
            c.held_run{text}, c.depot, c.returns, \
            c.refusal IS NOT NULL, r.state, ",
            $($step)+,
            " "
        )
    };
}
macro_rules! open_ended_runs {
    () => {
        "runs r WHERE r.parcels_open AND r.state IN ('success', 'failed', 'cancelled')"
    };
}
// The pass's runs: `$1` of the open runs that ended, the same each pass until they are cleared
// (so a backlog costs a batch a round; agy's ninth review of M5.5d2: a limit after the filters
// read every one). Locked on Postgres, so a mark (which writes the row) and the clearing below
// can't cross: a mark committed before the lock is seen by the clearing's later statement, one
// after it marks the run again (decision note 117).
pub(crate) const PICK: &str = concat!(
    "SELECT r.id{text} FROM ",
    open_ended_runs!(),
    " ORDER BY r.id LIMIT $1"
);
// Their held copies, `$2` at most (`$1` the runs).
const SETTLED_DUE: &str = concat!(
    settled_due_columns!(step_settled!()),
    "FROM parcel_copies c JOIN runs r ON r.id = c.held_run \
    WHERE c.state = 'held' AND c.held_run IN (SELECT value{uuid} FROM {json_each}($1{json})) \
    LIMIT $2"
);
const DUE_MARKED: &str = concat!("SELECT EXISTS (SELECT 1 FROM ", open_ended_runs!(), ")");
// The open replies in the boxes of the pass's runs (`$1`), at most `$2` (`parcel_copies_box`).
pub(crate) const BOXES_DUE: &str = "SELECT c.from_federation, c.from_sender, c.parcel_id{text}, c.dag_id \
    FROM parcel_copies c WHERE c.box_run IN (SELECT value{uuid} FROM {json_each}($1{json})) \
    AND c.depot IS NULL AND c.state IN ('waiting', 'unread') LIMIT $2";
// The replies read (`$1` their Parcels' IDs, `$2` their keys), expired: their boxes closed.
const CLOSE_REPLIES: &str = "UPDATE parcel_copies SET state = 'expired', expired_why = 'aged' \
    WHERE depot IS NULL AND state IN ('waiting', 'unread') \
    AND parcel_id IN (SELECT value{uuid} FROM {json_each}($1{json})) \
    AND from_federation || '/' || from_sender || '/' || parcel_id{text} || '/' || dag_id \
    IN (SELECT value FROM {json_each}($2{json})) \
    RETURNING from_federation, from_sender, parcel_id{text}";
// Of the pass's runs (`$1`), those with nothing of theirs left (no copy held for them, no reply
// open in their boxes), their mark cleared: read after the lock, by a statement of its own.
const CLEAR_MARKS: &str = "UPDATE runs SET parcels_open = FALSE \
    WHERE id IN (SELECT value{uuid} FROM {json_each}($1{json})) \
    AND NOT EXISTS (SELECT 1 FROM parcel_copies c WHERE c.held_run = runs.id AND c.state = 'held') \
    AND NOT EXISTS (SELECT 1 FROM parcel_copies c WHERE c.box_run = runs.id \
        AND c.depot IS NULL AND c.state IN ('waiting', 'unread'))";
// Whether anything is to settle: one statement, so a round with nothing to do writes nothing.
const DUE: &str = concat!(
    "SELECT EXISTS (SELECT 1 ",
    settled_rows!(),
    ") OR EXISTS (SELECT 1 ",
    closable_rows!(),
    ")"
);
// A hold ended: the copy read, back unread (a return counted) or dropped; it holds no more.
// The held copies settled alike, one statement for them all (agy's second review of M5.5d2): `$1`
// their runs (`parcel_copies_held_run`), `$2` each copy's `federation/sender/id/dag`; what changed
// returned, its depot woken once.
// None but a refused copy's own takes one refused since the pass read it: it stays held, its run's
// mark kept, for the next pass to refuse (agy's review of R1.5.2o).
macro_rules! settled_copies {
    ($of:literal) => {
        concat!(
            " WHERE ",
            $of,
            " AND state = 'held' AND held_run IN (SELECT value{uuid} FROM {json_each}($1{json})) \
        AND from_federation || '/' || from_sender || '/' || parcel_id{text} || '/' || dag_id \
        IN (SELECT value FROM {json_each}($2{json})) \
        RETURNING from_federation, from_sender, parcel_id{text}, depot"
        )
    };
}
const READ: &str = concat!(
    "UPDATE parcel_copies SET state = 'read', held_by = NULL, held_run = NULL, \
    settled_by = NULL",
    settled_copies!("refusal IS NULL")
);
// Its `refusal`, said while it was held, stays: why.
const REFUSE: &str = concat!(
    "UPDATE parcel_copies SET state = 'refused', held_by = NULL, held_run = NULL, \
    settled_by = NULL",
    settled_copies!("refusal IS NOT NULL")
);
const RETURN: &str = concat!(
    "UPDATE parcel_copies SET state = 'unread', held_by = NULL, held_run = NULL, \
    settled_by = NULL, returns = returns + 1",
    settled_copies!("refusal IS NULL")
);
// A reply its run held, that run ended without reading it: its box closed with the run
// (`parcels/replies/box`), it expires (agy's fourth review of M5.5d2: given back first, it was
// counted twice and woke a closed box).
const EXPIRE_REPLY: &str = concat!(
    "UPDATE parcel_copies SET state = 'expired', expired_why = 'aged', held_by = NULL, \
    held_run = NULL, settled_by = NULL",
    settled_copies!("refusal IS NULL")
);
const DROP_RETURNED: &str = concat!(
    "UPDATE parcel_copies SET state = 'expired', expired_why = 'returned', held_by = NULL, \
    held_run = NULL, settled_by = NULL, returns = returns + 1",
    settled_copies!("refusal IS NULL")
);
// What closes with its box expires, at most `$1`.
// The replies a full pass closes, `$1` at most: read first, so whether more are left is told
// by what it read, not by what it changed beside a round (agy's tenth review of M5.5d2).
pub(crate) const BOXES_FULL: &str = concat!(
    "SELECT c.from_federation, c.from_sender, c.parcel_id{text}, c.dag_id ",
    closable_rows!(),
    " LIMIT $1"
);

type SettledRow = (
    String,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    i32,
    bool,
    Option<String>,
    Option<bool>,
);

/// Held copies by how they settle, as [`SettledRow`]s say: `[refused, read, returned, dropped,
/// replies]`. Refused when a task did, whatever became of its run (decision note 129); read once
/// their run (or `settled_by` step) succeeded; a reply of a run that ended otherwise expires with
/// its box; else back unread, dropped at the `max_returns`th return.
fn classify(rows: Vec<SettledRow>, max_returns: u32) -> [SettledAlike; 5] {
    let [
        mut refused,
        mut read,
        mut returned,
        mut dropped,
        mut replies,
    ] = <[SettledAlike; 5]>::default();
    for (federation, sender, parcel, dag, run, depot, returns, is_refused, run_state, step) in rows
    {
        // Its named step decides; without one, its run's success (decision note 120; Codex's
        // review of DN120: a run succeeding past a skipped step read the copy).
        let is_read =
            step.unwrap_or(run_state.as_deref() == Some(schedr_model::RunState::Success.as_str()));
        let alike = if is_refused {
            &mut refused
        } else if is_read {
            &mut read
        } else if depot.is_none() {
            &mut replies
        } else if u32::try_from(returns).unwrap_or(0).saturating_add(1) >= max_returns {
            &mut dropped
        } else {
            &mut returned
        };
        alike.runs.extend(run);
        alike
            .keys
            .push(format!("{federation}/{sender}/{parcel}/{dag}"));
    }
    [refused, read, returned, dropped, replies]
}

/// Copies of one kind of settling: their runs (each once) and keys, bound to [`READ`],
/// [`RETURN`] or [`DROP_RETURNED`].
#[derive(Default)]
struct SettledAlike {
    runs: BTreeSet<String>,
    keys: Vec<String>,
}

// A holder's state, if it is a task instance (a trigger's run holds as itself): `queued` only
// while it may still run, not cancelling and its run going and not cancelling (agy's fourteenth
// review of M5.5d2: a queued instance of a cancelling run took a copy its run's end returned).
const HOLDER_STATE: &str = concat!(
    "SELECT CASE WHEN ",
    crate::query::may_run!(),
    " THEN 'queued' ELSE 'stopping' END \
    FROM task_instances t JOIN runs r ON r.id = t.run_id WHERE t.id = $1{uuid}"
);
// One its holder refused is refused, never given back (decision note 129).
const RELEASE: &str = "UPDATE parcel_copies SET \
    state = CASE WHEN refusal IS NULL THEN 'unread' ELSE 'refused' END, held_by = NULL, \
    held_run = NULL, settled_by = NULL WHERE held_by = $1{uuid} AND state = 'held' \
    RETURNING from_federation, from_sender, parcel_id{text}, depot, refusal IS NULL";
// The run's hold on a Parcel's copy marked refused, the first reason kept: `$3` and `$4` its
// sender. Only while the attempt that says so is open, its worker and hold the same (`$6` to
// `$8`): one ended since it was checked says nothing (agy's second review of R1.5.2o).
const REFUSED_BY: &str = "UPDATE parcel_copies SET refusal = COALESCE(refusal, $5) \
    WHERE held_run = $1{uuid} AND state = 'held' AND parcel_id = $2{uuid} \
    AND from_federation = $3 AND from_sender = $4 \
    AND EXISTS (SELECT 1 FROM attempts a WHERE a.id = $6{uuid} AND a.status IS NULL \
        AND a.worker_id = $7 AND a.cleanup_holder = $8)";
const STILL_OPEN: &str = "SELECT EXISTS (SELECT 1 FROM attempts a WHERE a.id = $1{uuid} \
    AND a.status IS NULL AND a.worker_id = $2 AND a.cleanup_holder = $3)";

/// A copy that became unread, by its Parcel (`federation`, `sender`, ID) and its depot (none:
/// a reply).
pub(crate) type Unread = (String, String, String, Option<String>);

/// Wakes, in transaction `$tx`, the readers of the copies `$copies` (an iterator of [`Unread`])
/// that became unread, each key once into `$woken`: a depot's (`@depot:<depot>`), a reply
/// box's (`@replies:<the answered Parcel>`, read from the reply). The one rule of every copy
/// becoming unread (stored, given back, released, promoted: agy's third review of M5.5d2 found
/// a promotion waking none and a reply given back waking only depots).
macro_rules! wake_readers {
    ($tx:ident, $backend:ident, $copies:expr, $woken:expr) => {{
        const ANSWERED: &str = "SELECT reply_to{text} FROM depot_parcels \
            WHERE from_federation = $1 AND from_sender = $2 AND id = $3{uuid}";
        let mut keys: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for (federation, sender, id, depot) in $copies {
            match depot {
                Some(depot) => {
                    keys.insert(format!("@depot:{depot}"));
                }
                None => {
                    let answered: Option<String> =
                        crate::query::query_scalar(crate::query::sql($backend, ANSWERED))
                            .bind(federation.as_str())
                            .bind(sender.as_str())
                            .bind(id.as_str())
                            .fetch_optional(&mut *$tx)
                            .await?
                            .flatten();
                    if let Some(answered) = answered {
                        keys.insert(format!("@replies:{answered}"));
                    }
                }
            }
        }
        crate::named_events::wake_many!($tx, $backend, &keys, $woken);
    }};
}
pub(crate) use wake_readers;

impl Database {
    /// Settles at most `batch` held copies (decision 549, `parcels/depots/held` and
    /// `max-returns`): read once their run succeeded or their `settled_by` step did; back unread
    /// when the run failed, was cancelled first or is gone, or expired (`returned`) at the
    /// `max_returns`th return; a depot a copy came back to is woken. Then closes the reply boxes
    /// of runs that ended, `batch` each at most. A Parcel none
    /// of whose copies is open loses its data (`parcels/receipts/tombstones`). Idempotent:
    /// what it reads is stored state, so a missed pass only waits. Inside a round, skipped by
    /// its probe check when no copy is held and no reply box open (decision 485).
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails.
    pub async fn settle_parcels(
        &self,
        max_returns: u32,
        batch: u32,
        mode: Settling,
    ) -> Result<Settled, DbError> {
        if mode == Settling::Due && self.skipped(crate::probe::Check::ParcelsToSettle).await? {
            return Ok(Settled::default());
        }
        // Read first: a round with nothing to settle writes nothing.
        let due = self.settling_due(mode).await?;
        if !due {
            return Ok(Settled::default());
        }
        let mut woke = crate::named_events::Woken::default();
        // Inside a scope: what it woke is told once it committed, also when the commit's
        // answer was lost (agy's fourth review of M5.5d2).
        let settled: Settled = self
            .waking(async {
                let done: Settled = in_tx!(self, |tx, backend| {
                    let batch_rows = usize::try_from(batch).unwrap_or(usize::MAX);
                    let runs: Vec<String> = picked_runs!(tx, backend, mode, batch);
                    let runs_json = crate::query::to_json(&runs);
                    let rows: Vec<SettledRow> =
                        settling_rows!(tx, backend, mode, &runs_json, batch);
                    let mut settled = Settled {
                        more: rows.len() >= batch_rows || runs.len() >= batch_rows,
                        ..Settled::default()
                    };
                    // The Parcels a copy of ended for: their data cleared once none is open.
                    let mut done: Vec<(String, String, String)> = Vec::new();
                    let [refused, read, returned, dropped, replies] = classify(rows, max_returns);
                    // Copies back unread: their readers woken, each once.
                    let mut unread: Vec<Unread> = Vec::new();
                    for (alike, statement) in [
                        (refused, REFUSE),
                        (read, READ),
                        (dropped, DROP_RETURNED),
                        (replies, EXPIRE_REPLY),
                        (returned, RETURN),
                    ] {
                        if alike.keys.is_empty() {
                            continue;
                        }
                        let changed: Vec<Unread> = crate::query::query_as(sql(backend, statement))
                            .bind(crate::query::to_json(&alike.runs))
                            .bind(crate::query::to_json(&alike.keys))
                            .fetch_all(&mut *tx)
                            .await?;
                        let count = u64::try_from(changed.len()).unwrap_or(u64::MAX);
                        if statement == RETURN {
                            settled.returned += count;
                            unread.extend(changed);
                        } else {
                            if statement == READ {
                                settled.read += count;
                            } else if statement == REFUSE {
                                settled.refused += count;
                            } else {
                                settled.expired += count;
                            }
                            done.extend(changed.into_iter().map(|(f, s, id, _)| (f, s, id)));
                        }
                    }
                    wake_readers!(tx, backend, unread, &mut woke);
                    let (open, closed) = closing_boxes!(tx, backend, mode, &runs_json, batch);
                    settled.expired += u64::try_from(closed.len()).unwrap_or(u64::MAX);
                    // Boxes left to close are more too (agy's seventh review of M5.5d2), told by
                    // what it read (its tenth).
                    settled.more |= open >= batch_rows;
                    done.extend(closed);
                    // Each Parcel once, however many DAGs' copies of it ended.
                    let done: BTreeSet<(String, String, String)> = done.into_iter().collect();
                    if !done.is_empty() {
                        let ids: BTreeSet<&str> =
                            done.iter().map(|(_, _, id)| id.as_str()).collect();
                        let keys: Vec<String> = done
                            .iter()
                            .map(|(federation, sender, id)| format!("{federation}/{sender}/{id}"))
                            .collect();
                        crate::query::query(sql(backend, super::CLEAR_DONE))
                            .bind(crate::query::to_json(&ids))
                            .bind(crate::query::to_json(&keys))
                            .execute(&mut *tx)
                            .await?;
                    }
                    // The pass's runs with nothing of theirs left drop out of the next pass.
                    if !runs.is_empty() {
                        crate::query::query(sql(backend, CLEAR_MARKS))
                            .bind(&runs_json)
                            .execute(&mut *tx)
                            .await?;
                    }
                    settled
                });
                self.tell_woken(std::mem::take(&mut woke)).await;
                Ok(done)
            })
            .await?;
        Ok(settled)
    }

    /// Whether a settling pass in `mode` has anything to do.
    async fn settling_due(&self, mode: Settling) -> Result<bool, DbError> {
        let due: bool = on_pool!(self, |pool, backend| {
            match mode {
                Settling::Due => {
                    crate::query::query_scalar(sql(backend, DUE_MARKED))
                        .fetch_one(pool)
                        .await?
                }
                Settling::Full => {
                    crate::query::query_scalar(sql(backend, DUE))
                        .fetch_one(pool)
                        .await?
                }
            }
        });
        Ok(due)
    }

    /// Marks the copy of the Parcel `id` held for `by`'s run refused, saying why (decision 557): applied as
    /// the run settles its copies, whatever becomes of it; refused again, the first reason
    /// stays. `sender` (`federation/sender`) tells two senders' Parcels of one ID apart.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails.
    pub async fn refuse_parcel(
        &self,
        by: RefusedBy<'_>,
        id: &str,
        sender: Option<&str>,
        reason: &str,
    ) -> Result<Refusal, DbError> {
        let named = sender.and_then(|sender| sender.split_once('/'));
        let (federation, from) = match (named, sender) {
            (Some((federation, from)), _) => (federation.to_owned(), from.to_owned()),
            (None, Some(_)) => return Ok(Refusal::NotHeld),
            (None, None) => {
                let mut senders = self.held_senders(by.run_id, id).await?;
                match (senders.pop(), senders.is_empty()) {
                    (None, _) => return Ok(Refusal::NotHeld),
                    (Some(one), true) => one,
                    (Some(last), false) => {
                        senders.push(last);
                        let several = senders.into_iter().map(|(f, s)| format!("{f}/{s}"));
                        return Ok(Refusal::Several(several.collect()));
                    }
                }
            }
        };
        let holder = i64::from(by.hold.holder());
        let (marked, open) = in_tx!(self, |tx, backend| {
            let marked = crate::query::query(sql(backend, REFUSED_BY))
                .bind(by.run_id)
                .bind(id)
                .bind(&federation)
                .bind(&from)
                .bind(reason)
                .bind(by.hold.attempt())
                .bind(by.worker_id)
                .bind(holder)
                .execute(&mut *tx)
                .await?
                .rows_affected();
            let open: bool = marked > 0
                || crate::query::query_scalar(sql(backend, STILL_OPEN))
                    .bind(by.hold.attempt())
                    .bind(by.worker_id)
                    .bind(holder)
                    .fetch_one(&mut *tx)
                    .await?;
            (marked, open)
        });
        Ok(match (marked, open) {
            (0, false) => Refusal::NotOpen,
            (0, true) => Refusal::NotHeld,
            _ => Refusal::Refused,
        })
    }

    /// The senders whose Parcel `id` `run_id` holds a copy of, three at most.
    async fn held_senders(
        &self,
        run_id: &RunId,
        id: &str,
    ) -> Result<Vec<(String, String)>, DbError> {
        Ok(on_pool!(self, |pool, backend| {
            crate::query::query_as(sql(backend, super::received::SENDERS_HELD))
                .bind(id)
                .bind(run_id)
                .fetch_all(pool)
                .await?
        }))
    }

    /// Gives back unread what `holder` holds, no return counted (a sensor's function said
    /// `NOT_YET` to it, decision 549): its depot is woken for other readers. How many.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails.
    pub async fn release_held(&self, holder: &str) -> Result<u64, DbError> {
        let mut woke = crate::named_events::Woken::default();
        // Inside a scope: what it woke is told once it committed, also when the commit's
        // answer was lost (agy's fourth review of M5.5d2).
        let released: u64 = self
            .waking(async {
                let done: u64 = in_tx!(self, |tx, backend| {
                    let released: Vec<(String, String, String, Option<String>, bool)> =
                        crate::query::query_as(sql(backend, RELEASE))
                            .bind(holder)
                            .fetch_all(&mut *tx)
                            .await?;
                    let mut unread: Vec<Unread> = Vec::new();
                    let (mut ids, mut keys) = (BTreeSet::new(), Vec::new());
                    for (federation, sender, id, depot, given_back) in released {
                        if given_back {
                            unread.push((federation, sender, id, depot));
                        } else {
                            keys.push(format!("{federation}/{sender}/{id}"));
                            ids.insert(id);
                        }
                    }
                    if !keys.is_empty() {
                        crate::query::query(sql(backend, super::CLEAR_DONE))
                            .bind(crate::query::to_json(&ids))
                            .bind(crate::query::to_json(&keys))
                            .execute(&mut *tx)
                            .await?;
                    }
                    let count = u64::try_from(unread.len()).unwrap_or(u64::MAX);
                    wake_readers!(tx, backend, unread, &mut woke);
                    count
                });
                self.tell_woken(std::mem::take(&mut woke)).await;
                Ok(done)
            })
            .await?;
        Ok(released)
    }
}
