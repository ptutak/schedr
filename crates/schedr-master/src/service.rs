//! The master's gRPC service and its loop: workers' `Control` streams, parse uploads and
//! `FetchInputs`, over [`MasterCore`] (see archive/PROJECT.md, Master–worker protocol).
//!
//! A [`Hub`] holds the core and each live worker's outgoing stream; whatever the core decides
//! to send (assignments, cancels, acknowledgements) is delivered through it, from a stream's
//! messages and from the loop's ticks alike.

use schedr_model::hold::HoldId;
use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use jiff::Timestamp;
use schedr_db::commands::CommandNotifications;
use schedr_db::{Database, DbError};
use schedr_model::beat::Beat;
use schedr_proto::convert::ParseUpload;
use schedr_proto::pb::master_server::{Master, MasterServer};
use schedr_proto::pb::{self, master_message, worker_message};
use tokio::sync::{Mutex, mpsc, oneshot, watch};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use crate::core::stream_read::TriggerMessage;
use crate::core::task_api::ApiCallPlan;
use crate::core::{Arrivals, CoreError, Group, MasterCore, RoundPart};
use crate::dispatch::{AssignReads, Outgoing};
use crate::lease::{Leadership, Renewal};
use crate::metrics::MasterMetrics;
use crate::problems::{ProblemKind, Problems};
use crate::session::{Session, Sessions};

/// The core's lock held by `by` ([`Hub::core_for`]): how long, recorded when let go.
struct Held<'a> {
    guard: tokio::sync::MutexGuard<'a, MasterCore>,
    by: &'static str,
    since: std::time::Instant,
    metrics: &'a MasterMetrics,
}

impl std::ops::Deref for Held<'_> {
    type Target = MasterCore;

    fn deref(&self) -> &MasterCore {
        &self.guard
    }
}

impl std::ops::DerefMut for Held<'_> {
    fn deref_mut(&mut self) -> &mut MasterCore {
        &mut self.guard
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        // Every write under the lock has committed or been undone with its lines by now: what
        // the round noted is true (M5.3k).
        self.guard.publish_timeline();
        self.metrics.core_lock_held(self.by, self.since.elapsed());
    }
}

mod loops;
mod round;
mod stream;
#[cfg(test)]
mod tests;
mod turn;
#[cfg(test)]
use loops::next_command;
use stream::STOPPING;
#[cfg(test)]
use stream::stream_ended;
#[cfg(test)]
use turn::is_trigger_message;
use turn::{Next, QueuedResult, TurnEnd, fill_turn};

/// The size of one `FetchInputs` chunk.
pub const INPUT_CHUNK: usize = 1024 * 1024;

/// How many messages wait for a worker before it is taken for one that stopped reading.
pub const STREAM_BUFFER: usize = 1024;

/// The most rounds [`Hub::tick`] runs after its first, each asked for by a read the one before
/// skipped on a stale probe (M5.2b): a round creating a run, then one preparing it, then one
/// assigning it, with room for writes from worker turns in between.
#[cfg(any(test, feature = "testing"))]
const FOLLOW_UP_ROUNDS: usize = 4;

/// Whether the certificate a call came with names worker `worker_id` (decision 520,
/// `[tls] worker_identity = "certificate"`): given the call's extensions (where the role puts
/// its connection's peer) and the ID; an `Err` says why not.
#[derive(Clone)]
pub struct WorkerIdentity(pub Arc<IdentityCheck>);

/// [`WorkerIdentity`]'s function: a call's extensions and the worker ID it names.
pub type IdentityCheck = dyn Fn(&tonic::Extensions, &str) -> Result<(), String> + Send + Sync;

impl std::fmt::Debug for WorkerIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WorkerIdentity")
    }
}

/// The core and the workers' outgoing streams.
#[derive(Debug, Clone)]
pub struct Hub {
    core: Arc<Mutex<MasterCore>>,
    /// Control calls dropped before they finished, for tests: a test of the path a worker
    /// leaving takes waits for it instead of sleeping (agy's sixth review of M5.3g).
    #[cfg(test)]
    calls_dropped: Arc<std::sync::atomic::AtomicUsize>,
    /// Each worker's session (its current stream), read without a lock; the core writes it
    /// (M5.3i, decision 531).
    sessions: Sessions,
    /// Set when the master stops: each stream's server lets its sender go, for the stream to
    /// end even when full (B200's review).
    closing: Arc<watch::Sender<bool>>,
    clock: fn() -> Timestamp,
    /// When the loop last turned (the master's liveness).
    beat: Beat,
    metrics: MasterMetrics,
    db: Database,
    /// The longest a gauge refresh may take before it is abandoned.
    refresh_limit: Duration,
    /// The largest message a worker may send (a parse upload's file, a `Finished` with its
    /// output): the core's `Settings::max_message_size`, which `Registered` also announces.
    max_message_size: usize,
    /// The most messages of one worker in a turn of the core's lock
    /// (`SCHEDR_HIDDEN__MASTER__MESSAGES_PER_TURN`, M4B.3).
    messages_per_turn: usize,
    /// The most messages of a failed group handled one by one in a turn (decision 493).
    alone_per_turn: usize,
    /// The workers' queue head ages, for the slow-equals each `HeartbeatAck` carries
    /// (decision 509).
    slow_equals: Arc<crate::slow_equals::SlowEquals>,
    /// Whether the gauges' refresh is counting (B270: it runs in a task of its own).
    refreshing: Arc<AtomicBool>,
    /// The most a round assigns: its upstream is read before the core lock (M5.2cA).
    assignments_per_round: usize,
    /// The workers' results (`Finished`, `TaskEnded`, `Rejected`) a turn received, for the next
    /// round to handle (M5.2cB, decision 505): turns don't move runs forward, rounds do.
    results: Arc<std::sync::Mutex<Vec<QueuedResult>>>,
    /// When the round's slow parts (Commands, Expire, Rest) last ran (M5.2cB4, the user's due
    /// flags): they run again once a tick interval has passed, every other round running only
    /// Results, the Scheduler (it starts queued runs: an event's, the next one a finished run
    /// let start), Prepare and Assign. None: due (at the start, leading again, after a failed
    /// round).
    slow_last: Arc<std::sync::Mutex<Option<std::time::Instant>>>,
    /// The lead taken again: the next round tells the dispatcher first (its parked waits).
    lead_taken: Arc<AtomicBool>,
    /// The Commands part is due at once: a command was announced.
    commands_due: Arc<AtomicBool>,
    /// The messages that wait for a worker before it is taken for one that stopped reading.
    stream_buffer: usize,
    /// When each worker's latest message arrived (the core's).
    arrivals: Arrivals,
    /// How often to try listening for commands again while the loop has no notifications
    /// because starting them failed (see [`Hub::with_listen_retry`]).
    listen_retry: Option<Duration>,
    /// Whether this master leads (holds the lease, see [`crate::lease`]): worker messages,
    /// registrations and uploads wait while it doesn't.
    leading: Arc<watch::Sender<bool>>,
    /// Told when a worker's `Finished` was recorded: a round runs at once instead of at the
    /// next tick, its downstream tasks ready (decision 42B; [`TASK_ROUND_GAP`] after the last).
    finished: Arc<tokio::sync::Notify>,
    /// Told when the trigger loop must look (decision 486): a trigger's stored moment came
    /// (the tick's probe), a named event was announced.
    triggers_due: Arc<tokio::sync::Notify>,
    /// The next moment the trigger loop's release rule may let a run go (the dispatcher's,
    /// decision note 52): the tick wakes the loop then.
    trigger_release_at: crate::dispatch::TriggerReleaseAt,
    /// Set when a trigger pass failed: the next tick wakes the loop again, as a failed round
    /// is tried again at the next (Grok's review of M5.1f2).
    triggers_failed: Arc<std::sync::atomic::AtomicBool>,
    /// Its problems now, written with its row (decision 129).
    problems: Problems,
    /// The worker identity check (decision 520); none: any worker certificate is any worker.
    worker_identity: Option<WorkerIdentity>,
    /// How its loop is paced.
    timings: crate::core::MasterTimings,
    /// Master time (see [`crate::clock`]), stamped on every message.
    steady: crate::clock::Steady,
    /// The lease epoch this master leads with (decision 444), on every message's stamp.
    epoch: i64,
}

/// Another master took the lease over: this one's view is stale, and it must end.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("another master took the lease over: this one stops (restarted, it waits as a standby)")]
pub struct LeaseLost;

/// What woke the master's loop.
enum Wake {
    Stop,
    Tick,
    Command,
    Finished,
    RoundDue,
    NotificationsFailed(DbError),
    Alive,
    Refresh,
    LeaseLost,
    ListenAgain,
}

/// Clears its flag when dropped: a background job's "running", however the job ends.
struct ClearOnDrop(Arc<std::sync::atomic::AtomicBool>);

impl Drop for ClearOnDrop {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

impl Hub {
    /// A hub over `core`, with the system clock.
    #[must_use]
    pub fn new(core: MasterCore) -> Self {
        Self::with_clock(
            core.with_steady(crate::clock::monotonic)
                .with_wall(Timestamp::now),
            Timestamp::now,
        )
    }

    /// A hub over `core` with another clock (tests).
    #[must_use]
    pub fn with_clock(core: MasterCore, clock: fn() -> Timestamp) -> Self {
        let core_steady = core.steady_clock();
        let sessions = core.sessions();
        Self {
            beat: Beat::default(),
            refresh_limit: DEFAULT_REFRESH_LIMIT,
            max_message_size: core.settings().max_message_size,
            messages_per_turn: core.settings().messages_per_turn.max(1),
            alone_per_turn: core.settings().failed_group_messages_per_turn.max(1),
            refreshing: Arc::new(AtomicBool::new(false)),
            slow_equals: Arc::new(crate::slow_equals::SlowEquals::new(
                core.settings().slow_equals,
            )),
            assignments_per_round: core.assignments_per_round(),
            results: Arc::default(),
            slow_last: Arc::default(),
            lead_taken: Arc::default(),
            commands_due: Arc::new(AtomicBool::new(true)),
            stream_buffer: core.settings().worker_stream_buffer.max(1),
            timings: core.settings().timings,
            metrics: core.metrics().clone(),
            db: core.db().clone(),
            arrivals: core.arrivals(),
            leading: Arc::new(watch::Sender::new(true)),
            finished: Arc::new(tokio::sync::Notify::new()),
            // The dispatcher's: a trigger's state changing in memory wakes the loop too.
            triggers_due: core.dispatcher().trigger_wake(),
            trigger_release_at: core.dispatcher().trigger_release_at(),
            triggers_failed: Arc::default(),
            problems: Problems::default(),
            worker_identity: None,
            listen_retry: None,
            core: Arc::new(Mutex::new(core)),
            sessions,
            closing: Arc::new(watch::channel(false).0),
            #[cfg(test)]
            calls_dropped: Arc::default(),
            steady: core_steady,
            epoch: 0,
            clock,
        }
    }

    /// The hub trying to listen for commands again every `period` while its loop runs without
    /// notifications (starting them failed: the database too slow to check for a pooler, or
    /// unreachable), polling meanwhile; it stops trying once they start, or once they are found
    /// off or behind a pooler.
    #[must_use]
    pub const fn with_listen_retry(mut self, period: Duration) -> Self {
        self.listen_retry = Some(period);
        self
    }

    /// The hub stamping `epoch`, its lease's, on every message (decision 444).
    #[must_use]
    pub const fn with_epoch(mut self, epoch: i64) -> Self {
        self.epoch = epoch;
        self
    }

    /// The hub checking each worker call's certificate names the worker it says it is (decision
    /// 520): a `Register`, a parse upload, an attempt's inputs; none, no check.
    #[must_use]
    pub fn with_worker_identity(mut self, check: Option<WorkerIdentity>) -> Self {
        self.worker_identity = check;
        self
    }

    /// Whether a call with `extensions` may act as worker `worker_id`: always without the
    /// check; with it, only when its certificate names it, refused otherwise (and warned of).
    fn identified(&self, extensions: &tonic::Extensions, worker_id: &str) -> Result<(), Status> {
        let Some(check) = &self.worker_identity else {
            return Ok(());
        };
        (check.0)(extensions, worker_id).map_err(|why| {
            tracing::warn!(%worker_id, %why, "a call refused: its certificate isn't this worker's");
            Status::permission_denied(format!("worker `{worker_id}`: {why}"))
        })
    }

    /// The hub reporting its problems to `problems` (its heartbeat writes them).
    #[must_use]
    pub fn with_problems(mut self, problems: Problems) -> Self {
        self.problems = problems;
        self
    }

    /// The hub abandoning a gauge refresh that takes longer than `limit` (it only reads, so
    /// abandoning it is safe; a tick is never abandoned: see archive/PROJECT.md, Observability).
    #[must_use]
    pub const fn with_refresh_limit(mut self, limit: Duration) -> Self {
        self.refresh_limit = limit;
        self
    }

    /// Whether this master leads: false while paused (its lease not renewed) or after another
    /// took it over; readiness follows it (B165).
    #[must_use]
    pub fn leading(&self) -> watch::Receiver<bool> {
        self.leading.subscribe()
    }

    /// When the loop last turned: every tick, and at least every [`ALIVE_INTERVAL`] while it
    /// waits, never while a tick is stuck.
    #[must_use]
    pub fn beat(&self) -> Beat {
        self.beat.clone()
    }

    /// The core, for status and tests.
    #[must_use]
    pub fn core(&self) -> Arc<Mutex<MasterCore>> {
        Arc::clone(&self.core)
    }

    /// The gRPC service for a tonic server.
    #[must_use]
    pub fn service(&self) -> MasterServer<Self> {
        MasterServer::new(self.clone()).max_decoding_message_size(self.max_message_size)
    }

    /// The core's lock, the wait for it recorded by who asked (`by`: M5.1a's profile), and how
    /// long it was held, when let go (M5.3e: who a slow round waited behind).
    async fn core_for(&self, by: &'static str) -> Held<'_> {
        let asked = std::time::Instant::now();
        let guard = self.core.lock().await;
        self.metrics.core_lock_waited(by, asked.elapsed());
        Held {
            guard,
            by,
            since: std::time::Instant::now(),
            metrics: &self.metrics,
        }
    }
}

#[tonic::async_trait]
impl Master for Hub {
    type ControlStream = ReceiverStream<Result<pb::MasterMessage, Status>>;
    type FetchInputsStream = ReceiverStream<Result<pb::InputChunk, Status>>;

    async fn control(
        &self,
        request: Request<Streaming<pb::WorkerMessage>>,
    ) -> Result<Response<Self::ControlStream>, Status> {
        let extensions = request.extensions().clone();
        let mut inbound = request.into_inner();
        // Not waited for once the master stops: a stream that never sends `Register` would
        // keep tonic's graceful shutdown waiting (B219).
        let mut closing = self.closing.subscribe();
        // Closing first, as every wait racing it (agy's sixth review of M5.3g).
        let first = tokio::select! {
            biased;
            _ = closing.wait_for(|closing| *closing) => {
                return Err(Status::unavailable(STOPPING));
            }
            first = inbound.message() => first?,
        }
        .ok_or_else(|| Status::invalid_argument("the stream ended before `Register`"))?;
        let Some(worker_message::Message::Register(register)) = first.message else {
            return Err(Status::invalid_argument(
                "the first message must be `Register`",
            ));
        };
        // Its certificate's worker, before anything is noted of it (decision 520): the stream
        // is then that worker's, every message on it too.
        self.identified(&extensions, &register.worker_id)?;
        // Not while paused: another master may be leading. Refused at once rather than held
        // (B165), before anything is noted of it: the worker connects again, through the
        // Service, to the master that leads.
        if !*self.leading.borrow() {
            return Err(self.not_leading().await);
        }
        // Apart from this call, which ends when the worker resets its stream (giving up on a
        // slow master): stopped half-way, the worker would stay live with no stream behind it,
        // refused from then on (B171). Finished, its stream's end disconnects it as usual.
        let (caller, _waiting) = oneshot::channel();
        #[cfg(test)]
        let _counted = CountOnDrop(Arc::clone(&self.calls_dropped));
        tokio::spawn(self.clone().open_stream(register, inbound, caller))
            .await
            .map_err(|e| Status::internal(format!("the registration failed: {e}")))?
    }

    async fn upload_parse_result(
        &self,
        request: Request<Streaming<pb::ParseResultPart>>,
    ) -> Result<Response<pb::ParseResultAck>, Status> {
        // The header, then a file a message (B35): read whole before the lock is taken.
        let extensions = request.extensions().clone();
        let mut parts = request.into_inner();
        let mut upload = ParseUpload::default();
        // Not waited for once the master stops, as `control`'s `Register` isn't (B219's review).
        let mut closing = self.closing.subscribe();
        loop {
            let part = tokio::select! {
                biased;
                _ = closing.wait_for(|closing| *closing) => {
                    return Err(Status::unavailable(STOPPING));
                }
                part = parts.message() => part?,
            };
            let Some(part) = part else { break };
            upload
                .add(part)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
        }
        let result = upload
            .finish()
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        self.identified(&extensions, &result.worker_id)?;
        // Apart from this call, as a registration is: a reset stream doesn't stop it half-way.
        let hub = self.clone();
        let uploaded = tokio::spawn(async move {
            if !hub.leading_unless_closing().await {
                return None;
            }
            Some(
                hub.core_for("upload")
                    .await
                    .upload(result, (hub.clock)())
                    .await,
            )
        })
        .await
        .map_err(|e| Status::internal(format!("the upload failed: {e}")))?
        .ok_or_else(|| Status::unavailable(STOPPING))?;
        match uploaded {
            Ok(()) => Ok(Response::new(pb::ParseResultAck {})),
            Err(error @ CoreError::BadMessage { .. }) => {
                Err(Status::invalid_argument(error.to_string()))
            }
            Err(error) => Err(Status::internal(error.to_string())),
        }
    }

    async fn fetch_inputs(
        &self,
        request: Request<pb::FetchInputsRequest>,
    ) -> Result<Response<Self::FetchInputsStream>, Status> {
        let extensions = request.extensions().clone();
        let attempt_id = request.into_inner().attempt_id;
        let hold = HoldId::parse(&attempt_id);
        // Only the attempt's own worker gets its inputs (decision 520): read without the lock.
        if self.worker_identity.is_some() {
            let attempt = self
                .db
                .attempt(hold.attempt())
                .await
                .map_err(|e| Status::internal(e.to_string()))?
                .ok_or_else(|| Status::not_found(format!("no open attempt `{attempt_id}`")))?;
            self.identified(&extensions, attempt.worker_id.as_str())?;
        }
        // Read without the master's lock: a busy master doesn't hold a task's start up (B11).
        let inputs = crate::dispatch::attempt_inputs(&self.db, &hold)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found(format!("no open attempt `{attempt_id}`")))?;
        let chunks: Vec<Vec<u8>> = inputs.chunks(INPUT_CHUNK).map(<[u8]>::to_vec).collect();
        let (sender, receiver) = mpsc::channel(chunks.len().max(1));
        for data in chunks {
            // The channel holds every chunk, so sending never waits.
            let _ = sender.try_send(Ok(pb::InputChunk { data }));
        }
        Ok(Response::new(ReceiverStream::new(receiver)))
    }
}

/// The most messages of one worker handled in one turn of the master's lock: what is queued
/// gets through together, and a long queue doesn't hold rounds and other workers up for long
/// (at most this many `Finished`, each a few writes; the rest waits for the next turn). 80 from
/// M5.1e's stress runs (decision 484): bursts recorded fastest, steady throughput unchanged.
pub const MESSAGES_PER_TURN: usize = 80;

/// The most messages of a failed group handled one by one in a turn (M4B.3): the rest wait for
/// the next, so a failing group doesn't hold the lock for 40 transactions.
pub const ALONE_PER_TURN: usize = 10;

/// The least time between the trigger loop's passes (decision 486); the rounds results wake
/// have their own, [`TASK_ROUND_GAP`] (M5.2cB4).
pub const ROUND_GAP: Duration = Duration::from_millis(50);

/// The least time between the end of a round and one finished tasks wake (M5.2cB4): such a
/// round runs its slow parts once a tick interval at most, so it is short; under a stream of
/// finishes each takes what arrived meanwhile.
pub const TASK_ROUND_GAP: Duration = Duration::from_millis(10);

/// How long the master waits before listening again after notifications failed.
pub const NOTIFICATION_RETRY: Duration = Duration::from_secs(30);

/// The longest a gauge refresh may take unless set otherwise.
pub const DEFAULT_REFRESH_LIMIT: Duration = Duration::from_secs(30);

/// The largest message from a worker unless set otherwise (`[grpc] max_message_size`'s
/// default; gRPC's own, 4 MiB, is too small for a large root's parse upload).
pub const DEFAULT_MAX_MESSAGE_SIZE: usize = 64 << 20;

/// How often the loop beats while it waits between ticks (liveness, see [`Hub::beat`]).
pub const ALIVE_INTERVAL: Duration = Duration::from_secs(5);

fn lock_slow(
    last: &std::sync::Mutex<Option<std::time::Instant>>,
) -> std::sync::MutexGuard<'_, Option<std::time::Instant>> {
    last.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Counts its drop, for [`Hub::calls_dropped`].
#[cfg(test)]
struct CountOnDrop(Arc<std::sync::atomic::AtomicUsize>);

#[cfg(test)]
impl Drop for CountOnDrop {
    fn drop(&mut self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}
