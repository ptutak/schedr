//! Supervising a task process: waiting for it, its timeout, cancellation, and stopping it
//! with SIGTERM, then SIGKILL after the grace time (see archive/PROJECT.md, Master–worker protocol:
//! cancellation).
//!
//! The logic works on the [`Process`] trait, so it is tested with a fake process and a
//! paused clock; [`crate::process::OsProcess`] is the real one.

use std::future::Future;
use std::io;
use std::time::Duration;

use tokio::sync::mpsc;

use crate::status::{StopReason, Termination};

#[cfg(test)]
mod tests;

/// A signal the agent sends to a task's whole process group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    /// Ask it to stop (SIGTERM).
    Term,
    /// Stop it (SIGKILL).
    Kill,
}

/// A running task process.
pub trait Process {
    /// Waits until the process ends.
    fn wait(&mut self) -> impl Future<Output = io::Result<Termination>> + Send;

    /// Sends a signal to the process's whole group; a group that is already gone is fine.
    ///
    /// # Errors
    ///
    /// Returns the operating system's error for anything but a group that is gone.
    fn signal(&mut self, signal: Signal) -> io::Result<()>;
    /// Whether anything of its group still runs, after its leader ended (no default: a
    /// wrapper that forgot to forward it would leave a stopped task's children behind).
    fn group_alive(&self) -> bool;
    /// Whether its leader has ended, asked of the system without waiting (no default, as
    /// [`Process::group_alive`]): its end may not be seen by [`Process::wait`] yet (a worker
    /// thawed, its `waitid` thread stopped with it; a shim's message not read yet).
    fn leader_ended(&self) -> bool;
    /// What it used and whether it dumped core, once [`Process::wait`] returned; nothing
    /// known by default.
    fn ended(&self) -> crate::usage::Ended {
        crate::usage::Ended::default()
    }
}

/// The limits of one attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// The attempt's timeout; `None` for none.
    pub timeout: Option<Duration>,
    /// The time between SIGTERM and SIGKILL (the master's cancel grace time).
    pub grace: Duration,
    /// The same for a draining worker's interrupt, which must end before the pod is killed
    /// (`[worker] drain_terminate_period`).
    pub interrupt_grace: Duration,
    /// How often a stopped process's group is looked at, until it is gone.
    pub poll: Duration,
}

/// How often a stopped process's group is looked at, unless `stop_poll` says.
pub const STOP_POLL: Duration = Duration::from_millis(100);

/// The reasons to stop an attempt, in the order they come: the first decides its status;
/// a drain's interrupt after it only hurries its SIGKILL (B9). The agent keeps a
/// [`StopSender`] for as long as the attempt runs.
#[derive(Debug)]
pub struct Stops {
    reasons: mpsc::UnboundedReceiver<StopReason>,
    sender: StopSender,
    /// A reason taken already and given back: the next one.
    first: Option<StopReason>,
    /// Where the reason being acted on is written, for the task to ask (decision 513).
    note: Option<StopNote>,
}

/// Why an attempt is being stopped and when its SIGKILL comes, written when its SIGTERM is
/// sent: a plugin asks it with `stop_reason_get` (decision 513). Cheap to clone; clones share it.
#[derive(Debug, Clone, Default)]
pub struct StopNote(std::sync::Arc<std::sync::Mutex<Option<(StopReason, tokio::time::Instant)>>>);

impl StopNote {
    pub(crate) fn set(&self, reason: StopReason, kill_at: tokio::time::Instant) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((reason, kill_at));
    }

    /// The reason, and the grace left before SIGKILL; none while it isn't being stopped.
    #[must_use]
    pub fn read(&self) -> Option<(StopReason, Duration)> {
        let noted = *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        noted.map(|(reason, kill_at)| {
            (
                reason,
                kill_at.saturating_duration_since(tokio::time::Instant::now()),
            )
        })
    }
}

/// Sends an attempt its reasons to stop (cheap to clone).
pub type StopSender = mpsc::UnboundedSender<StopReason>;

impl Stops {
    /// A new channel of reasons, and its sender.
    #[must_use]
    pub fn new() -> (StopSender, Self) {
        let (sender, reasons) = mpsc::unbounded_channel();
        (
            sender.clone(),
            Self {
                reasons,
                sender,
                first: None,
                note: None,
            },
        )
    }

    /// The same, the reason acted on written to `note`.
    #[must_use]
    pub fn noted(mut self, note: StopNote) -> Self {
        self.note = Some(note);
        self
    }

    fn note(&self, reason: StopReason, kill_at: tokio::time::Instant) {
        if let Some(note) = &self.note {
            note.set(reason, kill_at);
        }
    }

    /// Another sender to this channel (the memory watchdog's).
    #[must_use]
    pub fn sender(&self) -> StopSender {
        self.sender.clone()
    }

    /// Gives back `reason`, taken already: it is the next one, before those queued since.
    pub const fn give_back(&mut self, reason: StopReason) {
        self.first = Some(reason);
    }

    /// The next reason; never ready while none comes (the channel keeps a sender of its own,
    /// so it never ends).
    pub async fn next_reason(&mut self) -> StopReason {
        if let Some(reason) = self.first.take() {
            return reason;
        }
        match self.reasons.recv().await {
            Some(reason) => reason,
            None => std::future::pending().await,
        }
    }
}

/// How a supervised process ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Supervised {
    /// How it ended.
    pub termination: Termination,
    /// Why the agent stopped it, if it did.
    pub stopped: Option<StopReason>,
    /// Whether it needed SIGKILL (it didn't end within the grace time after SIGTERM).
    pub killed: bool,
}

/// Waits for `process`; on timeout, or at the first reason from `stop` (cancel, drain), sends
/// SIGTERM to its group, and SIGKILL if it hasn't ended after the grace time (the interrupt
/// grace for a drain's interrupt, also when the interrupt comes during another reason's
/// grace); over its memory budget ([`StopReason::OomKilled`]), SIGKILL at once.
///
/// # Errors
///
/// Returns an I/O error from waiting or signalling.
pub async fn supervise<P: Process>(
    process: &mut P,
    limits: Limits,
    mut stops: Stops,
) -> io::Result<Supervised> {
    let deadline = async {
        match limits.timeout {
            Some(timeout) => tokio::time::sleep(timeout).await,
            None => std::future::pending::<()>().await,
        }
    };
    // Reasons first: the memory watchdog sends its reason before its SIGKILL, so an attempt
    // it killed is `oom_killed`, not just a process that ended. Its end before the deadline: a
    // worker paused (frozen, a VM stopped) past the deadline finds both ready, and a process
    // that had ended (exit 0 included) isn't a timeout, nor run again for one (B261).
    let reason = tokio::select! {
        biased;
        reason = stops.next_reason() => reason,
        termination = process.wait() => return Ok(ended(termination?, None, Kill::NotSent)),
        () = deadline => StopReason::TimedOut,
    };
    // Its end may not be seen by its wait yet (Grok, on scenario 21: a spawned cleanup's
    // `waitid` thread stopped with the frozen worker, ready only after the timer; a forked
    // one's shim message unread): asked of the system, a leader already ended isn't a timeout.
    if reason == StopReason::TimedOut && process.leader_ended() {
        return Ok(ended(process.wait().await?, None, Kill::NotSent));
    }
    if reason == StopReason::OomKilled {
        // Over its memory budget: a spike can't wait for a grace period.
        process.signal(Signal::Kill)?;
        return Ok(ended(process.wait().await?, Some(reason), Kill::Sent));
    }
    let grace = if reason == StopReason::Interrupted {
        limits.interrupt_grace
    } else {
        limits.grace
    };
    let mut kill_at = tokio::time::Instant::now() + grace;
    // Noted before the signal: a plugin asking why at once is told (agy's review of M5.2i6).
    stops.note(reason, kill_at);
    process.signal(Signal::Term)?;
    // Until it ends or the grace is over, a later reason can only hurry the SIGKILL: a
    // drain's interrupt to at most `interrupt_grace` from now (B9), the memory watchdog to
    // now. The status stays the first reason's.
    loop {
        tokio::select! {
            biased;
            later = stops.next_reason() => match later {
                StopReason::Interrupted => {
                    let hurried = tokio::time::Instant::now() + limits.interrupt_grace;
                    kill_at = kill_at.min(hurried);
                    stops.note(reason, kill_at);
                }
                StopReason::OomKilled => break,
                StopReason::TimedOut | StopReason::Cancelled | StopReason::CutOff => {}
            },
            termination = process.wait() => {
                let termination = termination?;
                left_after_leader(process, &mut stops, limits, kill_at).await?;
                return Ok(ended(termination, Some(reason), Kill::NotSent));
            }
            () = tokio::time::sleep_until(kill_at) => break,
        }
    }
    process.signal(Signal::Kill)?;
    Ok(ended(process.wait().await?, Some(reason), Kill::Sent))
}

/// The leader ended while its task is being stopped: what is left of its group (a child still
/// shutting down, or one ignoring SIGTERM and holding the output open, B55) keeps the rest of
/// the grace, then is killed (decision 100); with nothing left, this returns at once. A later
/// reason still hurries it, as for the leader.
async fn left_after_leader<P: Process>(
    process: &mut P,
    stops: &mut Stops,
    limits: Limits,
    mut kill_at: tokio::time::Instant,
) -> io::Result<()> {
    while process.group_alive() {
        let now = tokio::time::Instant::now();
        if now >= kill_at {
            return process.signal(Signal::Kill);
        }
        tokio::select! {
            biased;
            later = stops.next_reason() => match later {
                StopReason::Interrupted => {
                    // From its arrival, not from the poll before it.
                    let arrived = tokio::time::Instant::now();
                    kill_at = kill_at.min(arrived + limits.interrupt_grace);
                }
                StopReason::OomKilled => return process.signal(Signal::Kill),
                StopReason::TimedOut | StopReason::Cancelled | StopReason::CutOff => {}
            },
            () = tokio::time::sleep_until((now + limits.poll).min(kill_at)) => {}
        }
    }
    Ok(())
}

/// Whether a process was sent SIGKILL before it ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kill {
    Sent,
    NotSent,
}

fn ended(termination: Termination, stopped: Option<StopReason>, kill: Kill) -> Supervised {
    Supervised {
        termination,
        stopped,
        killed: kill == Kill::Sent,
    }
}
