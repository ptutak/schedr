//! What starts the master and keeps it running: leading, the commands it listens for, the
//! trigger loop, retention, samples and gauges.

use super::{
    Arc, ClearOnDrop, CommandNotifications, DbError, Duration, Hub, Leadership, LeaseLost,
    Ordering, ProblemKind, Problems, Renewal, RoundPart, Wake, lock_slow, watch,
};

/// What waiting for command notifications gave.
#[derive(Debug)]
pub(super) enum Listened {
    /// A command was announced.
    Command,
    /// Listening failed.
    Failed(DbError),
}

/// The next command notification, never without notifications. Paused after a failure
/// until `paused_until`; once that passes, listening resumes and the failure's problem is
/// cleared (set again if it fails again): a listener that reconnected by itself would
/// otherwise report it for good.
pub(super) async fn next_command(
    notifications: Option<&mut CommandNotifications>,
    paused_until: &mut Option<tokio::time::Instant>,
    problems: &Problems,
    triggers_due: &tokio::sync::Notify,
) -> Listened {
    if let Some(until) = *paused_until {
        tokio::time::sleep_until(until).await;
        *paused_until = None;
        problems.clear(ProblemKind::Notifications);
    }
    let Some(notifications) = notifications else {
        return std::future::pending().await;
    };
    loop {
        return match notifications.next().await {
            Ok(schedr_db::commands::Notified::Command) => Listened::Command,
            // For the trigger loop (decision 486), and the round only when steps wait for it
            // (decision 487).
            Ok(schedr_db::commands::Notified::Event { triggers, waiters }) => {
                if triggers {
                    triggers_due.notify_one();
                }
                if !waiters {
                    continue;
                }
                Listened::Command
            }
            Err(error) => Listened::Failed(error),
        };
    }
}

/// Stops the trigger loop when dropped: `stop` turned true. A pass under way ends first (cut
/// off halfway, its transaction and the core's memory would be left in between); the loop
/// then returns at its next wait.
pub(super) fn scopeguard_stop(
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
) -> impl Drop {
    struct Guard(
        watch::Sender<bool>,
        #[expect(dead_code, reason = "detached on drop")] tokio::task::JoinHandle<()>,
    );
    impl Drop for Guard {
        fn drop(&mut self) {
            let _ = self.0.send(true);
        }
    }
    Guard(stop, task)
}

impl Hub {
    /// Records whether this master leads, telling the waiting worker messages and the log
    /// when that changes.
    pub(super) fn set_leading(&self, leads: bool) {
        let changed = self.leading.send_if_modified(|leading| {
            let changed = *leading != leads;
            *leading = leads;
            changed
        });
        self.metrics.leading.set(i64::from(leads));
        if changed && leads {
            // Leading again: the first round runs every part, and looks at every parked wait.
            *lock_slow(&self.slow_last) = None;
            self.lead_taken.store(true, Ordering::SeqCst);
            tracing::info!("the master's lease is renewed: leading again");
            self.problems.clear(ProblemKind::Lease);
        } else if changed {
            tracing::warn!("the master's lease isn't renewed in time: pausing until it is");
            self.problems.set(
                ProblemKind::Lease,
                false,
                "its lease isn't renewed in time: paused until it is",
            );
        }
    }

    /// Waits until this master leads (at once when it does).
    pub(super) async fn while_leading(&self) {
        let mut leading = self.leading.subscribe();
        let _ = leading.wait_for(|leads| *leads).await;
    }

    /// Waits while this master doesn't lead, as [`Self::while_leading`]; false when it closes
    /// its streams first (it stops): a call waiting would hold tonic's graceful shutdown
    /// (B219's review).
    pub(super) async fn leading_unless_closing(&self) -> bool {
        let mut closing = self.closing.subscribe();
        // Closing first: a master stopping while it still leads lets nothing new in (agy's fifth
        // review of M5.3g).
        tokio::select! {
            biased;
            _ = closing.wait_for(|closing| *closing) => false,
            () = self.while_leading() => true,
        }
    }

    /// Delivers the outbox through `sender` while this master leads (decision 410): a pass
    /// every `poll`, at once again after a full one, until `stop` completes. A failing pass is
    /// logged; the next one goes on.
    pub async fn run_sender(
        &self,
        sender: crate::notifications::sender::Sender,
        poll: Duration,
        stop: impl Future<Output = ()>,
    ) {
        tokio::pin!(stop);
        loop {
            tokio::select! {
                () = &mut stop => return,
                () = self.while_leading() => {}
            }
            // Housekeeping: nothing a trigger depends on (decision 486).
            let full = match self
                .db
                .quietly(sender.pass((self.clock)(), || *self.leading.borrow()))
                .await
            {
                Ok(pass) => {
                    pass.sent + pass.retried + pass.dropped
                        >= crate::notifications::sender::BATCH as usize
                }
                Err(error) => {
                    tracing::warn!(%error, "can't deliver notifications; trying again");
                    false
                }
            };
            if full {
                continue;
            }
            tokio::select! {
                () = &mut stop => return,
                () = tokio::time::sleep(poll) => {}
            }
        }
    }

    /// Deletes what `[retention]` no longer keeps while this master leads (decisions
    /// 430-435): a pass at once, then one every `settings.interval`, until `stop` completes. A
    /// failing pass is logged; the next one goes on.
    pub async fn run_retention(
        &self,
        settings: crate::retention::RetentionSettings,
        stop: impl Future<Output = ()>,
    ) {
        let nothing = crate::retention::RetentionSettings {
            interval: settings.interval,
            batch: settings.batch,
            ..Default::default()
        };
        if settings == nothing {
            return;
        }
        tokio::pin!(stop);
        loop {
            tokio::select! {
                () = &mut stop => return,
                () = self.while_leading() => {}
            }
            let leading = || *self.leading.borrow();
            // Housekeeping: what it deletes is past anything a trigger waits for (decision 486).
            match self
                .db
                .quietly(crate::retention::pass(
                    &self.db,
                    &settings,
                    (self.clock)(),
                    leading,
                    &self.metrics,
                ))
                .await
            {
                Ok(pass) if pass.any() => tracing::info!(
                    runs = pass.runs,
                    outputs = pass.outputs,
                    events = pass.events,
                    commands = pass.commands,
                    dags = pass.dags,
                    versions = pass.versions,
                    outbox = pass.outbox,
                    inbox = pass.inbox,
                    parcels_expired = pass.parcels_expired,
                    parcels_forgotten = pass.parcels_forgotten,
                    parcels_promoted = pass.parcels_promoted,
                    parcels_settled = pass.parcels_settled,
                    "retention deleted what [retention] and [messages] no longer keep"
                ),
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(%error, "retention failed; trying again at its next pass");
                }
            }
            tokio::select! {
                () = &mut stop => return,
                () = tokio::time::sleep(settings.interval) => {}
            }
        }
    }

    /// Samples each process a minute while this master leads (decision 464): its masters and
    /// workers, one row per process (`process_id`, this master's own, gets its webserver role
    /// with `with_webserver`), the rollups and deletes once a window closes, until `stop`
    /// completes. A failing pass is logged; the next one goes on.
    pub async fn run_samples(
        &self,
        settings: crate::samples::SampleSettings,
        (process_id, with_webserver): (String, bool),
        stop: impl Future<Output = ()>,
    ) {
        tokio::pin!(stop);
        let mut sampler = crate::samples::Sampler::default();
        let also_runs: std::collections::BTreeMap<String, String> = if with_webserver {
            std::collections::BTreeMap::from([("webserver".to_owned(), process_id.clone())])
        } else {
            std::collections::BTreeMap::new()
        };
        loop {
            tokio::select! {
                () = &mut stop => return,
                () = self.while_leading() => {}
            }
            let own = (!also_runs.is_empty()).then_some((process_id.as_str(), &also_runs));
            // Housekeeping: nothing a trigger depends on (decision 486).
            if let Err(error) = self
                .db
                .quietly(sampler.pass(&self.db, &settings, (self.clock)(), own))
                .await
            {
                tracing::warn!(%error, "sampling the processes failed; trying again in a minute");
            }
            tokio::select! {
                () = &mut stop => return,
                () = tokio::time::sleep(settings.interval) => {}
            }
        }
    }

    /// Starts the gauges' refresh in a task of its own, its count of every run kept never
    /// holding a round up (B270); one still counting is left to finish.
    pub(super) fn refresh_in_background(&self) {
        if self.refreshing.swap(true, Ordering::SeqCst) {
            return;
        }
        let hub = self.clone();
        tokio::spawn(async move {
            // Cleared however the refresh ends, a panic too (agy's review of M5.2k): set for
            // good, the gauges would never refresh again.
            let _clear = ClearOnDrop(Arc::clone(&hub.refreshing));
            hub.refresh_gauges().await;
        });
    }

    /// Refreshes the gauges taken from the database; a failure is logged (the gauges keep
    /// their last values).
    pub async fn refresh_gauges(&self) {
        match tokio::time::timeout(self.refresh_limit, self.db.state_counts()).await {
            Ok(Ok(counts)) => self.metrics.set_counts(&counts),
            Ok(Err(error)) => tracing::warn!(%error, "can't count runs, tasks and workers"),
            Err(_) => tracing::warn!("counting runs, tasks and workers took too long; abandoned"),
        }
        // The outbox's oldest message's age (decision note 83): what says no postman takes
        // this deployment's messages, where its size says nothing (a busy outbox is big).
        match tokio::time::timeout(self.refresh_limit, self.db.outbox_oldest()).await {
            Ok(Ok(oldest)) => {
                let waited = oldest.map_or(0, |sent| {
                    (self.clock)().duration_since(sent).as_secs().max(0)
                });
                self.metrics.outbox_oldest.set(waited);
            }
            Ok(Err(error)) => tracing::warn!(%error, "can't read the outbox's oldest message"),
            Err(_) => {
                tracing::warn!("reading the outbox's oldest message took too long; abandoned");
            }
        }
    }

    /// Runs the master's loop: a tick every `interval` until `stop` completes, and at once when
    /// a new command is announced (`notifications`, Postgres; notifications that arrived
    /// meanwhile are taken by the same tick, and the tick interval starts again after it). A
    /// failing tick is logged; the next one goes on. When notifications fail (the database is
    /// unreachable), they are tried again after [`NOTIFICATION_RETRY`](super::NOTIFICATION_RETRY); polling goes on.
    pub async fn run(
        &self,
        interval: Duration,
        notifications: Option<CommandNotifications>,
        stop: impl Future<Output = ()>,
    ) {
        let _ = self.run_with(interval, notifications, None, stop).await;
    }

    /// As [`Self::run`], leading by `leadership`'s lease (see [`crate::lease`]): renewed every
    /// third of its period by a task of its own (a long round doesn't hold renewals up); while
    /// it isn't fresh enough the master pauses (no rounds, worker messages wait) and resumes
    /// once renewed; it is given up when `stop` completes. The hub's core must write through
    /// [`Leadership::fenced_db`].
    ///
    /// # Errors
    ///
    /// [`LeaseLost`] when another master took it over.
    pub async fn run_leading(
        &self,
        interval: Duration,
        notifications: Option<CommandNotifications>,
        leadership: Leadership,
        stop: impl Future<Output = ()>,
    ) -> Result<(), LeaseLost> {
        self.run_with(interval, notifications, Some(leadership), stop)
            .await
    }

    /// Tries to listen for commands again: `Some` once decided (listening, or found off or
    /// behind a pooler), `None` to try later.
    pub(super) async fn listen_again(&self) -> Option<Option<CommandNotifications>> {
        match self.db.command_notifications().await {
            Ok(started) => {
                if started.is_some() {
                    tracing::info!("listening for commands now");
                }
                self.problems.clear(ProblemKind::Notifications);
                Some(started)
            }
            Err(error) => {
                tracing::warn!(
                    %error,
                    "still can't listen for commands; polling, trying again in {} min",
                    self.listen_retry.unwrap_or_default().as_secs() / 60
                );
                None
            }
        }
    }

    /// Command notifications failed with `error`: logged and reported as a problem; until
    /// the moment returned, the master polls.
    pub(super) fn notifications_failed(&self, error: &DbError) -> tokio::time::Instant {
        tracing::warn!(
            %error,
            "command notifications failed; polling, trying again in {}s",
            self.timings.notification_retry.as_secs()
        );
        self.problems.set(
            ProblemKind::Notifications,
            false,
            format!("its command notifications failed ({error}): polling"),
        );
        tokio::time::Instant::now() + self.timings.notification_retry
    }

    pub(super) async fn run_with(
        &self,
        interval: Duration,
        mut notifications: Option<CommandNotifications>,
        leadership: Option<Leadership>,
        stop: impl Future<Output = ()>,
    ) -> Result<(), LeaseLost> {
        let (release, released) = tokio::sync::oneshot::channel();
        let mut keeper = leadership.map(|leadership| {
            self.set_leading(leadership.leads(std::time::Instant::now()));
            let hub = self.clone();
            // The lease's writes are housekeeping (decision 486).
            tokio::spawn(async move {
                let db = hub.db.clone();
                db.quietly(hub.keep_leading(leadership, released)).await;
            })
        });
        // Ends with this loop, however it returns.
        let _triggers = self.start_triggers();
        let mut ticks = tokio::time::interval(interval);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut alive = tokio::time::interval(self.timings.alive);
        let mut refresh = tokio::time::interval(self.timings.gauge_refresh);
        refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut paused_until: Option<tokio::time::Instant> = None;
        let mut last_round: Option<tokio::time::Instant> = None;
        // A round finished tasks asked for, held back by the gap after the last one: waited for
        // here, so a stop or a lost lease doesn't wait for it.
        let mut round_due: Option<tokio::time::Instant> = None;
        let mut listen_again = self
            .listen_retry
            .filter(|_| notifications.is_none())
            .map(|period| tokio::time::interval_at(tokio::time::Instant::now() + period, period));
        tokio::pin!(stop);
        loop {
            let wake = tokio::select! {
                () = &mut stop => Wake::Stop,
                _ = ticks.tick() => Wake::Tick,
                () = self.finished.notified() => Wake::Finished,
                () = async { tokio::time::sleep_until(round_due.expect("guarded")).await },
                    if round_due.is_some() => Wake::RoundDue,
                listened = next_command(
                    notifications.as_mut(), &mut paused_until, &self.problems, &self.triggers_due,
                ) => {
                    match listened {
                        Listened::Command => Wake::Command,
                        Listened::Failed(error) => Wake::NotificationsFailed(error),
                    }
                }
                _ = alive.tick() => Wake::Alive,
                _ = refresh.tick() => Wake::Refresh,
                _ = async { keeper.as_mut().expect("guarded").await }, if keeper.is_some() => {
                    Wake::LeaseLost
                }
                _ = async { listen_again.as_mut().expect("guarded").tick().await },
                    if listen_again.is_some() => Wake::ListenAgain,
            };
            self.beat.beat();
            let leads = *self.leading.borrow();
            match wake {
                Wake::Stop => {
                    let _ = release.send(());
                    if let Some(keeper) = keeper {
                        // It gives the lease up.
                        let _ = keeper.await;
                    }
                    return Ok(());
                }
                Wake::LeaseLost => return Err(LeaseLost),
                Wake::Alive => continue,
                Wake::ListenAgain => {
                    if let Some(started) = self.listen_again().await {
                        notifications = started;
                        listen_again = None;
                    }
                    continue;
                }
                // Paused: no rounds until the lease is renewed.
                Wake::Tick | Wake::Command | Wake::Finished | Wake::RoundDue if !leads => {
                    round_due = None;
                    continue;
                }
                Wake::Refresh => {
                    self.refresh_in_background();
                    continue;
                }
                Wake::Command => {
                    paused_until = None;
                    self.commands_due.store(true, Ordering::SeqCst);
                    self.command_announced(notifications.as_mut()).await;
                    ticks.reset();
                }
                Wake::NotificationsFailed(error) => {
                    paused_until = Some(self.notifications_failed(&error));
                    continue;
                }
                Wake::Finished => {
                    // At most one round every TASK_ROUND_GAP: under a stream of finishes each
                    // round takes what arrived meanwhile, and the lease's renewals and the
                    // workers' messages get their turns.
                    let due = last_round.map(|ended| ended + self.timings.task_round_gap);
                    if let Some(due) = due.filter(|due| *due > tokio::time::Instant::now()) {
                        round_due = Some(due);
                        continue;
                    }
                    ticks.reset();
                }
                Wake::RoundDue => ticks.reset(),
                Wake::Tick => {}
            }
            self.timed_tick(interval).await;
            round_due = None;
            last_round = Some(tokio::time::Instant::now());
        }
    }

    /// A command was announced: notifications work again, and those already arrived are taken
    /// with it (one round for a burst); an event among them wakes the trigger loop.
    pub(super) async fn command_announced(&self, notifications: Option<&mut CommandNotifications>) {
        self.problems.clear(ProblemKind::Notifications);
        if let Some(notifications) = notifications
            && notifications.skip_arrived().await
        {
            self.triggers_due.notify_one();
        }
    }

    /// Starts the trigger loop beside the master's loop: it stops when what this returns is
    /// dropped.
    pub(super) fn start_triggers(&self) -> impl Drop {
        let (stop, stopped) = watch::channel(false);
        let hub = self.clone();
        let task = tokio::spawn(async move { Box::pin(hub.run_triggers(stopped)).await });
        scopeguard_stop(stop, task)
    }

    /// The trigger loop (decisions 485 and 486): the trigger pass at once, then again whenever
    /// a write ended elsewhere in this process, a trigger's stored moment came (the tick's
    /// probe) or a named event was announced, at most once every [`ROUND_GAP`](super::ROUND_GAP) and only while
    /// this master leads, until `stop` turns true. A pass is skipped by one `EXISTS` when no
    /// trigger it looks after is switched on or running; its own writes wake nothing of it, and
    /// a pass that wrote (a run queued) wakes the round, as a recorded `Finished` does.
    pub(super) async fn run_triggers(&self, mut stop: watch::Receiver<bool>) {
        let mut last: Option<tokio::time::Instant> = None;
        loop {
            if let Some(last) = last {
                tokio::select! {
                    _ = stop.changed() => return,
                    () = tokio::time::sleep_until(last + self.timings.round_gap) => {}
                }
            }
            if *stop.borrow() {
                return;
            }
            if *self.leading.borrow() {
                Box::pin(self.trigger_pass()).await;
                last = Some(tokio::time::Instant::now());
            }
            loop {
                tokio::select! {
                    _ = stop.changed() => return,
                    () = self.db.changed() => break,
                    () = self.triggers_due.notified() => break,
                    // Steps a post in this process woke are the round's (decision 487): no
                    // pass for them.
                    () = self.db.waits_due() => self.finished.notify_one(),
                    // Leading again after a pause: what changed meanwhile is looked at.
                    () = async {
                        let mut leading = self.leading.subscribe();
                        let _ = leading.wait_for(|leads| *leads).await;
                    }, if !*self.leading.borrow() => break,
                }
            }
        }
    }

    /// One pass of the trigger loop, its messages delivered.
    pub(super) async fn trigger_pass(&self) {
        let now = (self.clock)();
        match self.db.exists(schedr_db::probe::Check::Triggers, now).await {
            // Nothing held nor switched on: no release moment left to wake for (agy's thirteenth
            // review: a stale one woke the loop every tick).
            // Facts of runs gone kept still: one pass prunes them (agy's review of decision note
            // 53).
            Ok(false) if !self.arrivals.has_trigger_facts() => {
                self.trigger_release_at.set(None);
                return;
            }
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(%error, "the trigger pass failed; trying again at the next tick");
                self.triggers_failed
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                return;
            }
        }
        let before = self.db.writes_ended();
        let mut outgoing = Vec::new();
        let result = self
            .db
            .quietly(async {
                Box::pin(self.core_for("triggers").await.round_part(
                    RoundPart::Triggers,
                    (self.clock)(),
                    &mut outgoing,
                ))
                .await
            })
            .await;
        self.deliver(outgoing);
        if self.db.writes_ended() != before {
            // A run queued, a trigger started or stopped: the round starts what it can.
            self.finished.notify_one();
        }
        if let Err(error) = result {
            tracing::warn!(%error, "the trigger pass failed; trying again at the next tick");
            self.triggers_failed
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// A round, its duration observed.
    pub(super) async fn timed_tick(&self, ahead: Duration) {
        let started = std::time::Instant::now();
        let slow = self.timings.slow_tick_log;
        if !slow.is_zero() {
            self.metrics.begin_tick();
        }
        match self.tick_ahead(ahead).await {
            Ok(()) => self.problems.clear(ProblemKind::Round),
            Err(error) => {
                tracing::error!(%error, "master tick failed");
                self.problems
                    .set(ProblemKind::Round, true, format!("a round failed: {error}"));
            }
        }
        let took = started.elapsed();
        self.metrics.tick_duration.observe(took.as_secs_f64());
        // Where a slow tick's time went (M5.3e): its parts, its waits for the lock, the rest.
        if let Some(parts) = self.metrics.end_tick()
            && took >= slow
        {
            tracing::warn!(
                took_s = took.as_secs_f64(),
                lock_wait_s = parts.lock_wait.as_secs_f64(),
                unaccounted_s = parts.unaccounted(took).as_secs_f64(),
                parts = parts.describe(),
                held_by_others = parts.describe_held(),
                "a slow tick"
            );
        }
    }

    /// Renews `leadership` every third of its period, pausing the master when its last
    /// renewal is no longer recent enough and resuming it when renewed, until another master
    /// took the lease over (returned then) or `give_up` (the lease given up, a standby takes
    /// over at once).
    pub(super) async fn keep_leading(
        &self,
        mut leadership: Leadership,
        mut give_up: tokio::sync::oneshot::Receiver<()>,
    ) {
        let mut renew = tokio::time::interval(leadership.period() / 3);
        renew.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        renew.reset();
        loop {
            let until = tokio::time::Instant::from_std(leadership.until());
            let leading = *self.leading.borrow();
            tokio::select! {
                biased;
                _ = &mut give_up => {
                    leadership.release().await;
                    // Not leading from now on: a stream offered while stopping is refused, and
                    // no heartbeat is answered (B200).
                    self.set_leading(false);
                    return;
                }
                _ = renew.tick() => {
                    if leadership.renew(std::time::Instant::now()).await == Renewal::TakenOver {
                        self.set_leading(false);
                        tracing::error!("{LeaseLost}");
                        return;
                    }
                }
                () = tokio::time::sleep_until(until), if leading => {}
            }
            self.set_leading(leadership.leads(std::time::Instant::now()));
        }
    }
}
