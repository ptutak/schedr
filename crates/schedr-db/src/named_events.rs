//! Events posted through the API (decision 354): `POST /api/v1/events`. Each post is an event of
//! its own, a repeat of a name and key too; a trigger starts a run per key it hasn't seen, and a
//! step waiting in a run matches one posted since its run started.

use jiff::{SignedDuration, Timestamp};
use schedr_model::{DagId, EventId, TaskInstanceId};
use uuid::Uuid;

use crate::database::{Database, DbError};
use crate::query::{db_time, from_json, in_tx, on_pool, parse_time, sql, sql_text, to_json};

/// Clears what waits for an event named `$name` once it is stored, in transaction `$tx`: its
/// triggers' listeners, looked at by the master's trigger loop (decision 486: their stored next
/// time cleared, once until the loop has looked, so a burst writes each row once), and the
/// `wait_for` steps waiting for it (decision 487), looked at by the next round. Notes in
/// `$woken` (a [`Woken`]) what it woke and the name, which [`Database::tell_woken`] wakes again
/// once the transaction committed (B331). A macro: a transaction's connection is each
/// backend's own type.
macro_rules! wake {
    ($tx:ident, $backend:ident, $name:expr, $woken:expr) => {{
        // A name, or a prefix (ending with `.`, decision note 72) the name starts with.
        const LISTENERS: &str = "UPDATE dag_triggers SET next_fire_at = NULL \
            WHERE (event_name = $1 OR (event_name LIKE '%.' \
                AND substr($1, 1, length(event_name)) = event_name)) \
            AND next_fire_at IS NOT NULL";
        const WAITERS: &str = "UPDATE task_instances SET look_at = NULL \
            WHERE (waits_event = $1 OR (waits_event LIKE '%.' \
                AND substr($1, 1, length(waits_event)) = waits_event)) \
            AND look_at IS NOT NULL";
        let listeners = crate::query::query(crate::query::sql($backend, LISTENERS))
            .bind($name)
            .execute(&mut *$tx)
            .await?
            .rows_affected();
        let waiters = crate::query::query(crate::query::sql($backend, WAITERS))
            .bind($name)
            .execute(&mut *$tx)
            .await?
            .rows_affected();
        let woken: &mut crate::named_events::Woken = $woken;
        woken.note($name, listeners > 0, waiters > 0);
    }};
}

/// [`wake!`] for every name of `$names` (a `BTreeSet<String>`) at once: two statements, however
/// many (agy's third and fourth reviews of M5.5d2: a statement pair per name or per item made a
/// batch's transaction hundreds of statements). Noted in `$woken` as `wake!` does.
macro_rules! wake_many {
    ($tx:ident, $backend:ident, $names:expr, $woken:expr) => {{
        // As `wake!`'s, a name or a prefix ending with `.`, for each name given.
        const LISTENERS: &str = "UPDATE dag_triggers SET next_fire_at = NULL \
            WHERE next_fire_at IS NOT NULL \
            AND (event_name IN (SELECT value FROM {json_each}($1{json})) \
                OR (event_name LIKE '%.' AND EXISTS (SELECT 1 FROM {json_each}($1{json}) n \
                    WHERE substr(n.value, 1, length(event_name)) = event_name)))";
        const WAITERS: &str = "UPDATE task_instances SET look_at = NULL \
            WHERE look_at IS NOT NULL \
            AND (waits_event IN (SELECT value FROM {json_each}($1{json})) \
                OR (waits_event LIKE '%.' AND EXISTS (SELECT 1 FROM {json_each}($1{json}) n \
                    WHERE substr(n.value, 1, length(waits_event)) = waits_event)))";
        let names: &std::collections::BTreeSet<String> = $names;
        if !names.is_empty() {
            let json = crate::query::to_json(names);
            let listeners = crate::query::query(crate::query::sql($backend, LISTENERS))
                .bind(&json)
                .execute(&mut *$tx)
                .await?
                .rows_affected();
            let waiters = crate::query::query(crate::query::sql($backend, WAITERS))
                .bind(&json)
                .execute(&mut *$tx)
                .await?
                .rows_affected();
            let woken: &mut crate::named_events::Woken = $woken;
            for name in names {
                woken.again(name);
            }
            woken.cleared(listeners > 0, waiters > 0);
        }
    }};
}
pub(crate) use wake_many;

/// What a transaction's wakes ([`wake!`]) cleared, and the names they woke.
#[derive(Debug, Default)]
pub(crate) struct Woken {
    names: std::collections::BTreeSet<String>,
    listeners: bool,
    waiters: bool,
}

impl Woken {
    /// Notes a wake of `name` and what it cleared.
    pub(crate) fn note(&mut self, name: &str, listeners: bool, waiters: bool) {
        self.names.insert(name.to_owned());
        self.listeners |= listeners;
        self.waiters |= waiters;
    }

    /// Notes `name` to wake again once committed, nothing cleared now: a delivery answered as
    /// stored already, whose first commit's answer may have been lost before its wakes were
    /// woken again (agy's third review of M5.5d2).
    pub(crate) fn again(&mut self, name: &str) {
        self.names.insert(name.to_owned());
    }

    /// Notes what a wake cleared: listeners, waiting steps.
    pub(crate) fn cleared(&mut self, listeners: bool, waiters: bool) {
        self.listeners |= listeners;
        self.waiters |= waiters;
    }

    /// Adds `other`'s.
    pub(crate) fn merge(&mut self, other: Self) {
        self.names.extend(other.names);
        self.listeners |= other.listeners;
        self.waiters |= other.waiters;
    }
}

/// A named event (`n`) nothing still works on: no waiting step it was handed to (deleting it
/// would give that step's retry another, Codex's review of M4.14), no `@trigger(wait_for=...)`
/// call it is out with (Grok's review of M5.4c, as runs retention keeps one). The one rule of
/// what retention and the inbox's caps may delete.
pub(crate) const NOT_HANDED: &str = "n.id{text} NOT IN (SELECT t.handed_run FROM task_instances t \
    WHERE t.handed_run IS NOT NULL AND t.handed_kind = 'event' AND t.state NOT IN \
    ('success', 'failed', 'cancelled', 'skipped', 'upstream_failed')) \
    AND n.id{text} NOT IN (SELECT g.run_of_handed_run FROM trigger_progress g \
    WHERE g.run_of_handed_kind = 'event')";

/// Deletes the named events of `ids` in transaction `$tx`, with what triggers passed of them,
/// a statement each for a chunk of IDs (agy's review of M5.4c: one each made a lowered cap a
/// transaction of thousands): the one way an event goes (retention, the inbox's caps). Gives
/// how many.
macro_rules! forget_named {
    ($tx:expr, $backend:expr, $ids:expr) => {{
        const PASSED: &str = "DELETE FROM trigger_progress_passed \
            WHERE item IN (SELECT value FROM {json_each}($1{json}))";
        const DELETE: &str = "DELETE FROM named_events \
            WHERE id IN (SELECT value{uuid} FROM {json_each}($1{json}))";
        let ids: &[String] = $ids;
        let mut deleted: u64 = 0;
        for chunk in ids.chunks(500) {
            let list = crate::query::to_json(&chunk);
            crate::query::query(crate::query::sql($backend, PASSED))
                .bind(&list)
                .execute(&mut *$tx)
                .await?;
            deleted += crate::query::query(crate::query::sql($backend, DELETE))
                .bind(&list)
                .execute(&mut *$tx)
                .await?
                .rows_affected();
        }
        deleted
    }};
}
pub(crate) use forget_named;

/// An event to post.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewNamedEvent<'a> {
    /// Its name.
    pub name: &'a str,
    /// Its key.
    pub key: &'a str,
    /// Its data, as JSON.
    pub data: &'a serde_json::Value,
    /// When it happened; a run it starts is planned for it.
    pub at: Timestamp,
}

/// An event as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedEvent {
    /// Its ID.
    pub id: String,
    /// Its name.
    pub name: String,
    /// Its key.
    pub key: String,
    /// Its data.
    pub data: serde_json::Value,
    /// When it happened.
    pub at: Timestamp,
    /// When it was posted.
    pub posted_at: Timestamp,
    /// Who posted it.
    pub posted_by: String,
    /// Where it came from: posted here, or a message's federation and sender (decision note 65).
    pub origin: Origin,
}

/// Where a stored event came from (decision notes 57 and 65).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Origin {
    /// Posted in this deployment.
    pub local: bool,
    /// A verified message's federation (decision note 75).
    pub federation: Option<String>,
    /// A verified message's sender.
    pub sender: Option<String>,
    /// From this deployment's side: posted here, or a message of the delivering postman's own
    /// federation (decision note 75).
    pub own: bool,
}

impl Origin {
    /// As `schedr-model` checks it.
    #[must_use]
    pub fn as_model(&self) -> schedr_model::messages::Origin<'_> {
        schedr_model::messages::Origin {
            local: self.local,
            federation: self.federation.as_deref(),
            sender: self.sender.as_deref(),
            own: self.own,
        }
    }

    /// As a run gets it with its event: none for an event posted here.
    #[must_use]
    pub fn message(&self) -> Option<schedr_model::MessageOrigin> {
        (!self.local).then(|| schedr_model::MessageOrigin {
            federation: self.federation.clone(),
            sender: self.sender.clone(),
            own: self.own,
        })
    }
}

/// Which events a reader wants (decisions 354 and 543): a name or a prefix, and only those
/// `messages=` takes; an event posted here always.
#[derive(Debug, Clone, Copy)]
pub struct Wanted<'a> {
    /// The name or the prefix.
    pub of: &'a schedr_model::task::EventOf,
    /// Which messages.
    pub messages: &'a schedr_model::messages::Accepts,
}

/// [`Wanted`]'s binds, in [`wanted_sql`]'s order.
pub(crate) struct WantedBinds {
    pub(crate) of: String,
    pub(crate) prefix: bool,
    /// The named forms taken (`anyone`, `trusted`, `own`), as a JSON list.
    pub(crate) named: String,
    pub(crate) exact: String,
    pub(crate) federations: String,
    pub(crate) senders: String,
    pub(crate) own_senders: String,
}

impl Wanted<'_> {
    pub(crate) fn binds(&self) -> WantedBinds {
        use schedr_model::messages::{Accept, SenderMatch};
        let mut named: Vec<&str> = Vec::new();
        let (mut exact, mut federations, mut senders, mut own_senders) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for accept in &self.messages.0 {
            match accept {
                Accept::Anyone => named.push("anyone"),
                Accept::Trusted => named.push("trusted"),
                Accept::Own => named.push("own"),
                Accept::Sender(form) => match form.matches() {
                    SenderMatch::Exact(federation, sender) => {
                        exact.push(format!("{federation}/{sender}"));
                    }
                    SenderMatch::Federation(federation) => federations.push(federation.to_owned()),
                    SenderMatch::AnyFederation(sender) => senders.push(sender.to_owned()),
                    SenderMatch::OwnFederation(sender) => own_senders.push(sender.to_owned()),
                },
            }
        }
        WantedBinds {
            of: self.of.as_str().to_owned(),
            prefix: self.of.is_prefix(),
            named: to_json(&named),
            exact: to_json(&exact),
            federations: to_json(&federations),
            senders: to_json(&senders),
            own_senders: to_json(&own_senders),
        }
    }
}

/// The first name past every name under the prefix bound as `param`: the prefix with its last
/// `.` replaced by `/`, the next character (agy's second review of M5.4c: a range without it
/// read every later name). A prefix always ends with `.`.
pub(crate) fn prefix_end(param: &str) -> String {
    format!("(substr({param}, 1, length({param}) - 1) || '/')")
}

/// The condition an event row `n` meets when a [`Wanted`] wants it, its seven binds from `$first`
/// on ([`bind_wanted!`]): the name, or a prefix it starts with (decision note 72); and a local
/// event, or a message `messages=` takes (decision notes 57 and 75: a verified one has a
/// federation and a sender, `own` when the delivering postman's; an unverified one neither).
pub(crate) fn wanted_sql(first: usize, prefix: bool) -> String {
    let n = |i: usize| format!("${}", first + i);
    let form = |name: &str, named: &str| {
        format!("'{name}' IN (SELECT value FROM {{json_each}}({named}{{json}}))")
    };
    // An exact name a plain equality the name's index serves; a prefix a range (agy's review of
    // M5.4c). `$prefix` is read either way, so each backend knows its type.
    let named = if prefix {
        format!(
            "({p} AND n.name >= {of} AND n.name < {below} \
             AND substr(n.name, 1, length({of})) = {of})",
            below = prefix_end(&n(0)),
            p = n(1),
            of = n(0)
        )
    } else {
        format!("(n.name = {of} AND NOT {p})", p = n(1), of = n(0))
    };
    format!(
        "{named} \
         AND (n.local OR {anyone} OR ({trusted} AND n.sender IS NOT NULL) \
         OR ({own_all} AND n.own) \
         OR (n.federation || '/' || n.sender) IN \
            (SELECT value FROM {{json_each}}({exact}{{json}})) \
         OR n.federation IN (SELECT value FROM {{json_each}}({federations}{{json}})) \
         OR n.sender IN (SELECT value FROM {{json_each}}({senders}{{json}})) \
         OR (n.own AND n.sender IN \
            (SELECT value FROM {{json_each}}({own_senders}{{json}}))))",
        anyone = form("anyone", &n(2)),
        trusted = form("trusted", &n(2)),
        own_all = form("own", &n(2)),
        exact = n(3),
        federations = n(4),
        senders = n(5),
        own_senders = n(6),
    )
}

/// Binds a [`WantedBinds`] to `$query` in [`wanted_sql`]'s order.
macro_rules! bind_wanted {
    ($query:expr, $binds:expr) => {{
        let binds: &crate::named_events::WantedBinds = $binds;
        $query
            .bind(binds.of.clone())
            .bind(binds.prefix)
            .bind(binds.named.clone())
            .bind(binds.exact.clone())
            .bind(binds.federations.clone())
            .bind(binds.senders.clone())
            .bind(binds.own_senders.clone())
    }};
}

/// What a post did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Posted {
    /// Stored, under this ID.
    New(String),
    /// Sent again with its `Idempotency-Key`: the event it stored then.
    Again(String),
    /// The key was used for another event.
    KeyTaken,
}

/// The columns read, in [`row`]'s order.
const COLUMNS: &str = "n.id{text}, n.name, n.key, n.data{text}, {ts<}n.at{>ts}, \
    {ts<}n.posted_at{>ts}, n.posted_by, n.local, n.federation, n.sender, n.own";

type Row = (
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    bool,
    Option<String>,
    Option<String>,
    bool,
);

/// The events `filtered` selects (a `WHERE` over `named_events n`), one copy per name and key
/// (decision note 65): a verified one first (posted here, or a message with a sender), then the
/// first posted; the copies chosen in the order they were posted (each its own time: a reader's
/// cursor moves to the last it read, never past another key's copy before it, agy's second
/// review of M5.4c), then `rest` (a `LIMIT`).
/// Chosen before any limit, so a flood of one key's copies hides no verified one (agy's review
/// of M5.4c). The one rule of which copy a trigger or a waiting step gets.
fn one_per_key(filtered: &str, rest: &str) -> String {
    format!(
        "SELECT {COLUMNS} FROM named_events n JOIN (SELECT c.id FROM \
         (SELECT n.id, ROW_NUMBER() OVER (PARTITION BY n.name, n.key ORDER BY \
         CASE WHEN n.local OR n.sender IS NOT NULL THEN 0 ELSE 1 END, n.posted_at, n.id) \
         AS copy FROM named_events n WHERE {filtered}) c WHERE c.copy = 1) chosen \
         ON chosen.id = n.id ORDER BY n.posted_at, n.id {rest}"
    )
}

fn row(
    (id, name, key, data, at, posted_at, posted_by, local, federation, sender, own): Row,
) -> Result<NamedEvent, DbError> {
    Ok(NamedEvent {
        id,
        name,
        key,
        data: from_json("named_events.data", &data)?,
        at: parse_time("named_events.at", &at)?,
        posted_at: parse_time("named_events.posted_at", &posted_at)?,
        posted_by,
        origin: Origin {
            local,
            federation,
            sender,
            own,
        },
    })
}

impl Database {
    /// Posts `event` for `posted_by` at `now`, once per `request_key` (the client's
    /// `Idempotency-Key`): sent again after its answer was lost, it finds the event it stored, as
    /// long as the same person sends the same event.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails or the stored event doesn't read.
    pub async fn post_named_event(
        &self,
        event: &NewNamedEvent<'_>,
        posted_by: &str,
        request_key: Option<&str>,
        now: Timestamp,
    ) -> Result<Posted, DbError> {
        const INSERT: &str = "INSERT INTO named_events \
            (id, name, key, data, at, posted_at, posted_by, request_key, announced) \
            VALUES ($1{uuid}, $2, $3, $4{json}, $5{ts}, $6{ts}, $7, $8, $9) \
            ON CONFLICT (posted_by, request_key) WHERE request_key IS NOT NULL DO NOTHING";
        const BY_KEY: &str = "SELECT id{text}, name, key, data{text} FROM named_events \
            WHERE posted_by = $1 AND request_key = $2";
        let id = Uuid::now_v7().to_string();
        let data = to_json(event.data);
        // What it woke (decision 486): its triggers' listeners, its waiting steps.
        let mut woke = crate::named_events::Woken::default();
        // Inside a scope: what it woke is told once it committed, also when the commit's
        // answer was lost (agy's fourth review of M5.5d2).
        let earlier = self
            .waking(async {
                let earlier: Option<(String, String, String, String)> =
                    in_tx!(self, |tx, backend| {
                        let inserted = crate::query::query(sql(backend, INSERT))
                            .bind(&id)
                            .bind(event.name)
                            .bind(event.key)
                            .bind(&data)
                            .bind(db_time(event.at))
                            .bind(db_time(now))
                            .bind(posted_by)
                            .bind(request_key)
                            // Announced by the master's round (EVENT_POSTED, M5.2i8).
                            .bind(false)
                            .execute(&mut *tx)
                            .await?
                            .rows_affected();
                        if inserted == 1 {
                            wake!(tx, backend, event.name, &mut woke);
                            None
                        } else {
                            Some(
                                crate::query::query_as(sql(backend, BY_KEY))
                                    .bind(posted_by)
                                    .bind(request_key)
                                    .fetch_one(&mut *tx)
                                    .await?,
                            )
                        }
                    });
                if earlier.is_none() {
                    self.tell_woken(std::mem::take(&mut woke)).await;
                }
                Ok(earlier)
            })
            .await?;
        let Some((earlier, name, key, stored)) = earlier else {
            return Ok(Posted::New(id));
        };
        let stored: serde_json::Value = from_json("named_events.data", &stored)?;
        Ok(
            if name == event.name && key == event.key && &stored == event.data {
                // Its first post's commit answer may have been lost before its wake was woken
                // again: woken again now.
                let mut again = Woken::default();
                again.again(event.name);
                self.tell_woken(again).await;
                Posted::Again(earlier)
            } else {
                Posted::KeyTaken
            },
        )
    }

    /// The events `wanted` posted from `since` on whose name and key `dag_id`'s events don't
    /// have, oldest first, at most `limit`: what an `EventNamed` trigger starts runs for (decision
    /// 354, decision note 57: one run per name and key).
    /// Read by the keys a DAG has, not strictly after the last one seen, so one stored late
    /// (its time taken before its commit) is still found; `since` bounds the look back.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or a row doesn't read.
    pub async fn named_events_unseen(
        &self,
        wanted: &Wanted<'_>,
        dag_id: &DagId,
        since: Timestamp,
        limit: u32,
    ) -> Result<Vec<NamedEvent>, DbError> {
        let query = one_per_key(
            &format!(
                "n.posted_at >= $1{{ts}} AND NOT EXISTS (SELECT 1 FROM events e \
                 WHERE e.dag_id = $2 AND e.name = n.name AND e.key = n.key) AND {}",
                wanted_sql(4, wanted.of.is_prefix())
            ),
            "LIMIT $3",
        );
        let binds = wanted.binds();
        let rows: Vec<Row> = on_pool!(self, |pool, backend| {
            let query = crate::query::query_as(sql_text(backend, &query))
                .bind(db_time(since))
                .bind(dag_id)
                .bind(i64::from(limit));
            bind_wanted!(query, &binds).fetch_all(pool).await?
        });
        rows.into_iter().map(row).collect()
    }

    /// The first event `wanted` posted from `since` on that `dag_id`'s `@trigger(wait_for=
    /// EventNamed(...))` hasn't passed (decision 354): read by what it passed, not strictly after
    /// the last one, so one stored late is still called for, once.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the row doesn't read.
    pub async fn named_event_unpassed(
        &self,
        wanted: &Wanted<'_>,
        dag_id: &DagId,
        since: Timestamp,
    ) -> Result<Option<NamedEvent>, DbError> {
        let query = one_per_key(
            &format!(
                "n.posted_at >= $1{{ts}} AND NOT EXISTS (SELECT 1 FROM trigger_progress_passed p \
                 WHERE p.dag_id = $2 AND p.item = n.id{{text}}) AND {}",
                wanted_sql(3, wanted.of.is_prefix())
            ),
            "LIMIT 1",
        );
        let binds = wanted.binds();
        let found: Option<Row> = on_pool!(self, |pool, backend| {
            let query = crate::query::query_as(sql_text(backend, &query))
                .bind(db_time(since))
                .bind(dag_id);
            bind_wanted!(query, &binds).fetch_optional(pool).await?
        });
        found.map(row).transpose()
    }

    /// Forgets what `dag_id`'s trigger passed of the events of `of` (a name, or a prefix ending
    /// with `.`) posted before `before`:
    /// read back only from a lookback behind its last (B186). Gives how many.
    ///
    /// # Errors
    ///
    /// [`DbError::Sqlx`] if the statement fails.
    pub async fn forget_passed_before(
        &self,
        dag_id: &DagId,
        of: &schedr_model::task::EventOf,
        before: Timestamp,
    ) -> Result<u64, DbError> {
        // Its own few rows, each looked up by ID, not the name's whole history (Codex's review).
        const FORGET: &str = "DELETE FROM trigger_progress_passed WHERE dag_id = $1 AND EXISTS \
            (SELECT 1 FROM named_events e WHERE e.id = trigger_progress_passed.item{uuid} \
            AND (e.name = $2 OR ($4 AND substr(e.name, 1, length($2)) = $2)) \
            AND e.posted_at < $3{ts})";
        // Never read below again, however the lookback changes (Grok's review).
        const FLOOR: &str = "UPDATE trigger_progress SET passed_floor = $2{ts} WHERE dag_id = $1 \
            AND (passed_floor IS NULL OR passed_floor < $2{ts})";
        let forgotten = in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, FLOOR))
                .bind(dag_id)
                .bind(db_time(before))
                .execute(&mut *tx)
                .await?;
            crate::query::query(sql(backend, FORGET))
                .bind(dag_id)
                .bind(of.as_str())
                .bind(db_time(before))
                .bind(of.is_prefix())
                .execute(&mut *tx)
                .await?
                .rows_affected()
        });
        Ok(forgotten)
    }

    /// Below what `dag_id`'s trigger no longer reads events: what it passed there is forgotten.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the time doesn't read.
    pub async fn passed_floor(&self, dag_id: &DagId) -> Result<Option<Timestamp>, DbError> {
        const FLOOR: &str = "SELECT {ts<}passed_floor{>ts} FROM trigger_progress WHERE dag_id = $1";
        let floor: Option<Option<String>> = on_pool!(self, |pool, backend| {
            crate::query::query_scalar(sql(backend, FLOOR))
                .bind(dag_id)
                .fetch_optional(pool)
                .await?
        });
        floor
            .flatten()
            .map(|at| parse_time("trigger_progress.passed_floor", &at))
            .transpose()
    }

    /// The first event `wanted` with `key` (any, if `None`) posted from `since` to `until` (its
    /// deadline: a copy posted after it is never chosen over one in time), and strictly after
    /// `after` (a `(posted_at, id)` cursor: one a sensor's function said `NOT_YET` to) when
    /// given, one copy per name and key (`one_per_key`): what a step waiting in a run started
    /// at `since` gets (decision 354: one posted before the step began waiting, but after its run
    /// started, counts).
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the row doesn't read.
    pub async fn first_named_event(
        &self,
        wanted: &Wanted<'_>,
        key: Option<&str>,
        (since, until): (Timestamp, Timestamp),
        after: Option<(Timestamp, &str)>,
    ) -> Result<Option<NamedEvent>, DbError> {
        let query = one_per_key(
            &format!(
                "($1{{text}} IS NULL OR n.key = $1) AND n.posted_at >= $2{{ts}} \
                 AND n.posted_at <= $5{{ts}} AND ($3{{ts}} IS NULL OR n.posted_at > $3{{ts}} \
                 OR (n.posted_at = $3{{ts}} AND n.id > $4{{uuid}})) AND {}",
                wanted_sql(6, wanted.of.is_prefix())
            ),
            "LIMIT 1",
        );
        let (after_at, after_id) = after.map_or((None, None), |(at, id)| (Some(at), Some(id)));
        let binds = wanted.binds();
        let found: Option<Row> = on_pool!(self, |pool, backend| {
            let query = crate::query::query_as(sql_text(backend, &query))
                .bind(key)
                .bind(db_time(since))
                .bind(after_at.map(db_time))
                .bind(after_id)
                .bind(db_time(until));
            bind_wanted!(query, &binds).fetch_optional(pool).await?
        });
        found.map(row).transpose()
    }

    /// The first event `wanted` (and of `key`) posted from `since` to `until` (its deadline),
    /// one copy per name and key (`one_per_key`), that the sensor of
    /// `instance_id` wasn't handed and said `NOT_YET` to, posted no earlier than `back` before
    /// its cursor `after` (B185): one committed late, its time taken before its commit, sits
    /// behind the cursor, and is found still within that lookback.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the row doesn't read.
    pub async fn next_named_event_for(
        &self,
        (wanted, key): (&Wanted<'_>, Option<&str>),
        (since, until): (Timestamp, Timestamp),
        after: Timestamp,
        (back, instance_id): (SignedDuration, &TaskInstanceId),
    ) -> Result<Option<NamedEvent>, DbError> {
        let query = one_per_key(
            &format!(
                "($1{{text}} IS NULL OR n.key = $1) AND n.posted_at >= $2{{ts}} \
                 AND n.posted_at >= $3{{ts}} AND n.posted_at <= $5{{ts}} AND NOT EXISTS \
                 (SELECT 1 FROM sensor_passed p WHERE p.instance_id = $4{{uuid}} \
                 AND p.item = n.id) AND {}",
                wanted_sql(6, wanted.of.is_prefix())
            ),
            "LIMIT 1",
        );
        let from = after.checked_sub(back).unwrap_or(Timestamp::MIN);
        let binds = wanted.binds();
        let found: Option<Row> = on_pool!(self, |pool, backend| {
            let query = crate::query::query_as(sql_text(backend, &query))
                .bind(key)
                .bind(db_time(since))
                .bind(db_time(from))
                .bind(instance_id)
                .bind(db_time(until));
            bind_wanted!(query, &binds).fetch_optional(pool).await?
        });
        found.map(row).transpose()
    }

    /// One event, by its ID.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or the row doesn't read.
    pub async fn named_events_by_id(&self, id: &EventId) -> Result<Option<NamedEvent>, DbError> {
        let query = format!("SELECT {COLUMNS} FROM named_events n WHERE n.id = $1{{uuid}}");
        let found: Option<Row> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql_text(backend, &query))
                .bind(id)
                .fetch_optional(pool)
                .await?
        });
        found.map(row).transpose()
    }

    /// The newest events, of `name` if given, at most `limit`.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or a row doesn't read.
    pub async fn named_events(
        &self,
        name: Option<&str>,
        limit: u32,
    ) -> Result<Vec<NamedEvent>, DbError> {
        let query = format!(
            "SELECT {COLUMNS} FROM named_events n WHERE ($1 IS NULL OR n.name = $1) \
             ORDER BY n.posted_at DESC, n.id DESC LIMIT $2"
        );
        let rows: Vec<Row> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql_text(backend, &query))
                .bind(name)
                .bind(i64::from(limit))
                .fetch_all(pool)
                .await?
        });
        rows.into_iter().map(row).collect()
    }
}

#[cfg(test)]
mod tests;

impl Database {
    /// At most `limit` posted events not yet announced, the earliest posted first.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the query fails or a row doesn't read.
    pub async fn unannounced_named_events(&self, limit: u32) -> Result<Vec<NamedEvent>, DbError> {
        // Each backend's literal, so its partial index (`named_events_unannounced`) applies.
        let sqlite = format!(
            "SELECT {COLUMNS} FROM named_events n WHERE n.announced = 0 \
             ORDER BY n.posted_at, n.id LIMIT $1"
        );
        let postgres = format!(
            "SELECT {COLUMNS} FROM named_events n WHERE NOT n.announced \
             ORDER BY n.posted_at, n.id LIMIT $1"
        );
        let rows: Vec<Row> = on_pool!(self, |pool, backend| {
            let text = if backend == crate::Backend::Postgres {
                &postgres
            } else {
                &sqlite
            };
            crate::query::query_as(sql_text(backend, text))
                .bind(i64::from(limit))
                .fetch_all(pool)
                .await?
        });
        rows.into_iter().map(row).collect()
    }

    /// Posted events `ids` marked announced: their `EVENT_POSTED` queued, or none to queue.
    ///
    /// # Errors
    ///
    /// [`DbError`] if a statement fails.
    pub async fn mark_events_announced(&self, ids: &[String]) -> Result<(), DbError> {
        const MARK: &str = "UPDATE named_events SET announced = $1 \
            WHERE id IN (SELECT value{uuid} FROM {json_each}($2{json}))";
        if ids.is_empty() {
            return Ok(());
        }
        let list = to_json(&ids);
        in_tx!(self, |tx, backend| {
            crate::query::query(sql(backend, MARK))
                .bind(true)
                .bind(&list)
                .execute(&mut *tx)
                .await?;
        });
        Ok(())
    }
}

impl Database {
    /// Tells the master what storing events woke, once committed: inside
    /// [`Database::atomically`], when its transaction has; else now, the caller's own having
    /// committed. See [`Database::woken_committed`].
    pub(crate) async fn tell_woken(&self, woken: Woken) {
        if let Some(scope) = crate::scope::current(self) {
            scope.hold_woken(woken);
        } else {
            self.woken_committed(woken).await;
        }
    }

    /// Runs `work`, a transaction waking what waits and its [`Self::tell_woken`], in
    /// [`Database::atomically`]: what it woke is told once committed, also when the commit's
    /// answer was lost (the scope counts it stored), which a bare `in_tx!` skipped (agy's fourth
    /// review of M5.5d2).
    ///
    /// # Errors
    ///
    /// `work`'s, or the scope's [`DbError`].
    pub(crate) async fn waking<T>(
        &self,
        work: impl std::future::Future<Output = Result<T, DbError>>,
    ) -> Result<T, DbError> {
        Box::pin(self.atomically(work)).await
    }

    /// What a committed transaction's wakes woke: on Postgres its names woken again first
    /// (B331: a wake doesn't see a step's park committed after it but before the delivery did,
    /// while that step's look missed the delivery, so it slept to its `max_wait`; woken after
    /// the commit, a park committed before is cleared, one committed after is followed by a
    /// look that sees the delivery). SQLite's writes are one at a time: a park waits for the
    /// delivery's commit. Then the waiting steps are the round's, told at once in this process
    /// (a standalone); the master elsewhere by the notification, which says what to look at.
    /// Nothing woken, nothing sent. A wake again that fails is logged: what it would clear wakes
    /// at its `max_wait`, as before.
    pub(crate) async fn woken_committed(&self, mut woken: Woken) {
        use crate::commands::Announcer;
        if matches!(self.pool(), crate::database::Pool::Postgres(_)) && !woken.names.is_empty() {
            let names = std::mem::take(&mut woken.names);
            match self.wake_again(&names).await {
                Ok(again) => woken.merge(again),
                Err(error) => tracing::warn!(
                    "waking {} event names again after their commit failed: {error}",
                    names.len()
                ),
            }
        }
        if woken.waiters {
            self.waits_woken();
        }
        self.announce(
            if woken.listeners {
                Announcer::TRIGGERS
            } else {
                0
            } | if woken.waiters { Announcer::WAITERS } else { 0 },
        );
    }

    /// [`wake!`] for every name of `names` at once: two statements, under a batch's limits (a
    /// received batch may wake hundreds; agy's third review of M5.5d2).
    async fn wake_again(
        &self,
        names: &std::collections::BTreeSet<String>,
    ) -> Result<Woken, DbError> {
        let mut again = Woken::default();
        in_tx!(self, crate::query::BATCH_LIMITS, |tx, backend| {
            wake_many!(tx, backend, names, &mut again);
        });
        again.names.clear();
        Ok(again)
    }
}
