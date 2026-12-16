//! A run's timeline, and a DAG's (its trigger's): what the master did about it and why (M5.3k).
//!
//! For people, not durability: the master writes lines in batches off its round and may drop
//! some; on Postgres the table is unlogged (emptied after a crash, not on a standby). The newest
//! lines are kept per run and per DAG, the older pruned; a run's go with it.

use jiff::Timestamp;
use schedr_model::{DagId, RunId};

use crate::Database;
use crate::database::DbError;
use crate::query::{db_time, on_pool, parse_time, sql_text};

#[cfg(test)]
mod tests;

/// How a line reads: an error is red, a warning amber on the pages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Level {
    /// What happened as it should (given to a worker, retried).
    Info,
    /// Held back by something outside it (refused by a worker, waiting for a slot).
    Warning,
    /// It failed.
    Error,
}

impl Level {
    /// As stored and shown.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Warning => "warning",
            Self::Error => "error",
        }
    }

    fn parse(text: &str) -> Self {
        match text {
            "error" => Self::Error,
            "warning" => Self::Warning,
            _ => Self::Info,
        }
    }
}

/// Whose timeline a line is in.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum About {
    /// A run's, maybe about one of its tasks (its ID, and its map index if a mapped one's).
    Run {
        /// The run.
        run_id: RunId,
        /// The task, if the line is about one.
        task: Option<(String, Option<i32>)>,
    },
    /// A DAG's own: its trigger's.
    Dag(String),
}

/// One line of a run's or a DAG's timeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimelineLine {
    /// Whose it is.
    pub about: About,
    /// When it happened, master time.
    pub at: Timestamp,
    /// How it reads.
    pub level: Level,
    /// What happened and why, in a sentence.
    pub message: String,
}

/// A stored line, with the number that orders it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredLine {
    /// Larger is newer; `before=` pages by it.
    pub id: i64,
    /// The line.
    pub line: TimelineLine,
}

type Row = (
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<i32>,
    String,
    String,
    String,
);

const COLUMNS: &str = "id, dag_id, run_id{text}, task_id, map_index, {ts<}at{>ts}, level, \
    message FROM timeline";

fn stored(row: Row) -> Result<StoredLine, DbError> {
    let (id, dag_id, run_id, task_id, map_index, at, level, message) = row;
    let about = match (run_id, dag_id) {
        (Some(run_id), _) => About::Run {
            run_id: run_id.into(),
            task: task_id.map(|task| (task, map_index)),
        },
        (None, dag) => About::Dag(dag.unwrap_or_default()),
    };
    Ok(StoredLine {
        id,
        line: TimelineLine {
            about,
            at: parse_time("timeline.at", &at)?,
            level: Level::parse(&level),
            message,
        },
    })
}

/// A chunk's lines as one JSON array: the one parameter of [`ADD_SQLITE`] and [`ADD_POSTGRES`].
fn as_json(lines: &[TimelineLine]) -> String {
    let rows: Vec<serde_json::Value> = lines
        .iter()
        .map(|line| {
            let (dag, run, task, map_index) = match &line.about {
                About::Run { run_id, task } => (
                    None,
                    Some(run_id.as_str()),
                    task.as_ref().map(|(task, _)| task.as_str()),
                    task.as_ref().and_then(|(_, index)| *index),
                ),
                About::Dag(dag) => (Some(dag.as_str()), None, None, None),
            };
            // A NUL fails Postgres's `jsonb`, and with it the chunk (agy's review of M5.3k): a
            // worker's reason may hold one.
            let message = line.message.replace('\0', "\u{fffd}");
            serde_json::json!({
                "dag_id": dag, "run_id": run, "task_id": task, "map_index": map_index,
                "at": db_time(line.at), "level": line.level.as_str(), "message": message,
            })
        })
        .collect();
    serde_json::Value::Array(rows).to_string()
}

/// A chunk's insert on SQLite: one statement, one parameter, whatever its size (parsing and
/// binding 700 parameters a chunk cost more than the rows: measured, M5.3k).
const ADD_SQLITE: &str = "INSERT INTO timeline (dag_id, run_id, task_id, map_index, at, level, \
    message) SELECT json_extract(value, '$.dag_id'), json_extract(value, '$.run_id'), \
    json_extract(value, '$.task_id'), json_extract(value, '$.map_index'), \
    json_extract(value, '$.at'), json_extract(value, '$.level'), \
    json_extract(value, '$.message') FROM json_each(?) ORDER BY key";

/// A chunk's insert on Postgres, as [`ADD_SQLITE`] (its order is the array's).
const ADD_POSTGRES: &str = "INSERT INTO timeline (dag_id, run_id, task_id, map_index, at, level, \
    message) SELECT dag_id, run_id, task_id, map_index, at, level, message FROM \
    ROWS FROM (jsonb_to_recordset($1::jsonb) AS (dag_id text, run_id uuid, task_id text, \
    map_index integer, at timestamptz, level text, message text)) WITH ORDINALITY \
    AS x(dag_id, run_id, task_id, map_index, at, level, message, n) ORDER BY n";

/// The lines a statement stores on SQLite: a short hold of its one writer (about 5 ms on the
/// writer's own connection, measured; 50 held it as long, a statement's own cost the most of it).
pub const TIMELINE_CHUNK_SQLITE: usize = 100;

/// The lines a statement stores on Postgres: it holds nothing the round needs, so fewer, larger
/// statements.
pub const TIMELINE_CHUNK_POSTGRES: usize = 1_000;

/// The timeline's writer's own way to the database (M5.3k): on SQLite, a connection of
/// its own whose commits don't wait for the disk (`synchronous = NORMAL` in WAL mode: consistent,
/// the last ones lost only with the machine's power), so the round's writes, on connections of
/// their own that do, wait only as long as a chunk is written; else the pool.
pub struct TimelineWriter {
    db: Database,
    own: Option<sqlx::SqliteConnection>,
}

/// How far a [`TimelineWriter`] call got before it stopped: what it did (lines stored, or runs
/// and DAGs pruned, in the order given), and why it stopped early, if it did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Done {
    /// Lines stored, or runs and DAGs pruned, from the start.
    pub count: usize,
    /// Why it stopped before the end: a database error, or the deadline reached.
    pub stopped: Option<String>,
}

/// One statement of the writer's.
enum Statement<'a> {
    /// A chunk of lines, as JSON.
    Add(&'a str),
    /// A run's (`PRUNE_RUN`) or a DAG's (`PRUNE_DAG`) pruning, keeping `kept`.
    Prune(&'static str, &'a str, usize),
}

impl TimelineWriter {
    /// Stores `lines`, in their order, a chunk a statement, until `deadline` (agy's reviews of
    /// M5.3k): no statement starts past it, and none is given up once started (one given up
    /// could still commit on SQLite's thread), so what is stored is what [`Done`] says. A chunk
    /// that fails stops it; what came before stays.
    pub async fn add(&mut self, lines: &[TimelineLine], deadline: tokio::time::Instant) -> Done {
        let mut done = Done::default();
        for chunk in lines.chunks(self.chunk()) {
            let json = as_json(chunk);
            if let Err(why) = self.one(Statement::Add(&json), deadline).await {
                done.stopped = Some(why);
                break;
            }
            done.count += chunk.len();
        }
        done
    }

    /// Keeps the newest `kept` lines of each of `dags`, then of each of `runs` (a DAG's own are
    /// bounded by nothing else), a statement each, until `deadline` as [`Self::add`] is. How
    /// many of them, in that order, were pruned.
    pub async fn prune(
        &mut self,
        dags: &[String],
        runs: &[RunId],
        kept: usize,
        deadline: tokio::time::Instant,
    ) -> Done {
        let mut done = Done::default();
        let keys = dags.iter().map(|dag| (PRUNE_DAG, dag.as_str()));
        for (query, key) in keys.chain(runs.iter().map(|run| (PRUNE_RUN, run.as_str()))) {
            if let Err(why) = self.one(Statement::Prune(query, key, kept), deadline).await {
                done.stopped = Some(why);
                break;
            }
            done.count += 1;
        }
        done
    }

    /// The lines a statement stores on this writer's backend.
    fn chunk(&self) -> usize {
        match self.db.pool() {
            crate::database::Pool::Sqlite(_) => TIMELINE_CHUNK_SQLITE,
            crate::database::Pool::Postgres(_) => TIMELINE_CHUNK_POSTGRES,
        }
    }

    /// Runs one statement, started only before `deadline` and then awaited to its end. On
    /// SQLite it waits for this process's turn to write first (B266), at most until `deadline`.
    async fn one(
        &mut self,
        statement: Statement<'_>,
        deadline: tokio::time::Instant,
    ) -> Result<(), String> {
        if tokio::time::Instant::now() >= deadline {
            return Err("its time was up".to_owned());
        }
        let sqlite = matches!(self.db.pool(), crate::database::Pool::Sqlite(_));
        let _turn = if sqlite {
            let turn = tokio::time::timeout_at(deadline, self.db.sqlite_writer()).await;
            match turn {
                Ok(Ok(turn)) => Some(turn),
                Ok(Err(error)) => return Err(error.to_string()),
                Err(_) => return Err("its time was up, waiting for its turn".to_owned()),
            }
        } else {
            None
        };
        let ran = match (&mut self.own, statement) {
            (Some(own), Statement::Add(json)) => sqlx::query(ADD_SQLITE)
                .bind(json)
                .execute(&mut *own)
                .await
                .map(drop)
                .map_err(DbError::from),
            (Some(own), Statement::Prune(query, key, kept)) => {
                sqlx::query(sql_text(crate::Backend::Sqlite, query))
                    .bind(key)
                    .bind(kept_offset(kept))
                    .execute(&mut *own)
                    .await
                    .map(drop)
                    .map_err(DbError::from)
            }
            (None, Statement::Add(json)) => self.db.add_timeline_json(json).await,
            (None, Statement::Prune(query, key, kept)) => {
                self.db.prune_timeline_of(query, key, kept).await.map(drop)
            }
        };
        ran.map_err(|error| error.to_string())
    }
}

/// A run's lines but the newest kept: those before the one `$2` places back from the newest
/// (none when it has fewer).
const PRUNE_RUN: &str = "DELETE FROM timeline WHERE run_id = $1{uuid} AND id < (SELECT id FROM \
    timeline WHERE run_id = $1{uuid} ORDER BY id DESC LIMIT 1 OFFSET $2)";

/// A DAG's own lines but the newest kept, as [`PRUNE_RUN`].
const PRUNE_DAG: &str = "DELETE FROM timeline WHERE dag_id = $1 AND run_id IS NULL AND id < \
    (SELECT id FROM timeline WHERE dag_id = $1 AND run_id IS NULL ORDER BY id DESC LIMIT 1 \
    OFFSET $2)";

/// The offset of the last line kept, for keeping `kept`.
fn kept_offset(kept: usize) -> i64 {
    i64::try_from(kept.saturating_sub(1)).unwrap_or(i64::MAX)
}

impl Database {
    /// The timeline's writer (M5.3k): a connection of its own on SQLite (see
    /// [`TimelineWriter`]), the pool on Postgres or when it can't be opened (logged).
    ///
    /// Its busy wait is `write_timeout`, the writer's own limit on a write: a statement cut off
    /// by it ends then rather than waiting on, and committing, after the writer gave it up
    /// (agy's review of M5.3k).
    pub async fn timeline_writer(&self, write_timeout: std::time::Duration) -> TimelineWriter {
        use sqlx::ConnectOptions as _;
        let own = match self.pool() {
            crate::database::Pool::Sqlite(pool) => {
                // The pool's own options (an in-memory one is shared: the same database).
                let options = (*pool.connect_options())
                    .clone()
                    .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
                    .busy_timeout(write_timeout);
                match options.connect().await {
                    Ok(connection) => Some(connection),
                    Err(error) => {
                        tracing::warn!(%error, "the timeline writes through the pool");
                        None
                    }
                }
            }
            crate::database::Pool::Postgres(_) => None,
        };
        TimelineWriter {
            db: self.clone(),
            own,
        }
    }

    /// Stores `lines`, in their order, through the pool: a chunk a statement (see
    /// [`TIMELINE_CHUNK_SQLITE`], [`TIMELINE_CHUNK_POSTGRES`]), one JSON parameter each. A chunk
    /// that fails ends it: what came before stays. How many were stored.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the database fails.
    pub async fn add_timeline(&self, lines: &[TimelineLine]) -> Result<usize, DbError> {
        let chunk_size = match self.pool() {
            crate::database::Pool::Sqlite(_) => TIMELINE_CHUNK_SQLITE,
            crate::database::Pool::Postgres(_) => TIMELINE_CHUNK_POSTGRES,
        };
        let mut stored = 0;
        for chunk in lines.chunks(chunk_size) {
            self.add_timeline_json(&as_json(chunk)).await?;
            stored += chunk.len();
        }
        Ok(stored)
    }

    /// One chunk's insert through the pool, its lines as [`as_json`] gives them.
    async fn add_timeline_json(&self, json: &str) -> Result<(), DbError> {
        on_pool!(self, |pool, backend| {
            let add = match backend {
                crate::Backend::Sqlite => ADD_SQLITE,
                crate::Backend::Postgres => ADD_POSTGRES,
            };
            crate::query::query(sql_text(backend, add))
                .bind(json)
                .execute(pool)
                .await?
                .rows_affected()
        });
        Ok(())
    }

    /// A run's lines, newest first: at most `limit`, older than line `before` if given.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the database fails, or a stored time doesn't read.
    pub async fn run_timeline(
        &self,
        run_id: &RunId,
        limit: usize,
        before: Option<i64>,
    ) -> Result<Vec<StoredLine>, DbError> {
        let query = format!(
            "SELECT {COLUMNS} WHERE run_id = $1{{uuid}} AND id < $2 ORDER BY id DESC LIMIT $3"
        );
        self.timeline_page(&query, run_id.as_str(), limit, before)
            .await
    }

    /// A DAG's own lines (its trigger's, no run's), newest first: as [`Self::run_timeline`].
    ///
    /// # Errors
    ///
    /// [`DbError`] if the database fails, or a stored time doesn't read.
    pub async fn dag_timeline(
        &self,
        dag_id: &DagId,
        limit: usize,
        before: Option<i64>,
    ) -> Result<Vec<StoredLine>, DbError> {
        let query = format!(
            "SELECT {COLUMNS} WHERE dag_id = $1 AND run_id IS NULL AND id < $2 ORDER BY id DESC \
             LIMIT $3"
        );
        self.timeline_page(&query, dag_id.as_str(), limit, before)
            .await
    }

    async fn timeline_page(
        &self,
        query: &str,
        of: &str,
        limit: usize,
        before: Option<i64>,
    ) -> Result<Vec<StoredLine>, DbError> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let before = before.unwrap_or(i64::MAX);
        let rows: Vec<Row> = on_pool!(self, |pool, backend| {
            crate::query::query_as(sql_text(backend, query))
                .bind(of)
                .bind(before)
                .bind(limit)
                .fetch_all(pool)
                .await?
        });
        rows.into_iter().map(stored).collect()
    }

    /// Keeps the newest `kept` lines of each of `runs` and of each of `dags`' own, the older
    /// deleted. How many went.
    ///
    /// # Errors
    ///
    /// [`DbError`] if the database fails.
    pub async fn prune_timeline(
        &self,
        runs: &[RunId],
        dags: &[String],
        kept: usize,
    ) -> Result<u64, DbError> {
        let mut gone = 0;
        let runs = runs.iter().map(|run| (PRUNE_RUN, run.as_str()));
        for (query, key) in runs.chain(dags.iter().map(|dag| (PRUNE_DAG, dag.as_str()))) {
            gone += self.prune_timeline_of(query, key, kept).await?;
        }
        Ok(gone)
    }

    /// One run's or DAG's pruning through the pool: how many lines went.
    async fn prune_timeline_of(
        &self,
        query: &'static str,
        key: &str,
        kept: usize,
    ) -> Result<u64, DbError> {
        Ok(on_pool!(self, |pool, backend| {
            crate::query::query(sql_text(backend, query))
                .bind(key)
                .bind(kept_offset(kept))
                .execute(pool)
                .await?
                .rows_affected()
        }))
    }
}
