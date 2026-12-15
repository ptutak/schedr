//! A shutdown asked of the agent: holding cleanups and draining what runs.

use super::{
    Agent, Drain, DrainStep, Duration, Executor, Gate, Instant, StopReason, ToMaster, pb,
    worker_message, wrap,
};

impl<E: Executor> Agent<E> {
    /// The attempts a drain waits for: not a cleanup waiting for the master, with none to
    /// ask. The journal keeps it.
    pub(super) fn drain_running(&self) -> usize {
        let held = self
            .gates
            .iter()
            .filter(|(id, gate)| *gate.borrow() == Gate::Held && self.cleaning.contains_key(*id))
            .count();
        self.running
            .len()
            .saturating_add(self.triggers.len())
            .saturating_add(self.starting.len())
            .saturating_sub(self.waiting.len().saturating_add(held))
    }

    /// With no master to ask, a cleanup with `cleanup_anywhere` doesn't start here: it may be
    /// moved (decision 254). One under way goes on (decision 255).
    pub(super) fn hold_cleanups(&self) {
        for gate in self.gates.values() {
            gate.send_if_modified(|gate| {
                let open = *gate == Gate::Open;
                if open {
                    *gate = Gate::Held;
                }
                open
            });
        }
    }

    /// A shutdown request arrived (`count` so far): the first starts the drain, a later one
    /// interrupts at once. Returns whether the drain just started.
    pub(super) fn on_shutdown(&mut self, count: u32) -> bool {
        let now = Instant::now();
        if let Some(drain) = &mut self.drain {
            drain.force(now);
            tracing::warn!("asked to stop again: interrupting the running tasks");
            return false;
        }
        if count == 0 {
            return false;
        }
        let mut drain = Drain::new(now, self.settings.drain);
        if count > 1 {
            drain.force(now);
        }
        self.drain = Some(drain);
        tracing::info!(
            running = self.running.len(),
            grace = ?self.settings.drain.grace,
            "draining: no new tasks; the running ones get until the grace period ends"
        );
        true
    }

    /// A stop asked during a session: a drain begun is told to the master (`Draining`), and the
    /// queue given back (decision 509).
    pub(super) fn shutdown_asked(&mut self, count: u32, to_master: &ToMaster) {
        if self.on_shutdown(count) {
            let draining = worker_message::Message::Draining(pb::Draining {});
            let _ = to_master.send(wrap(draining));
            self.give_back_queue("draining", "the worker is draining", to_master);
        }
    }

    /// The drain's next step; stops the attempts still running when their time is up.
    pub(super) fn drain_step(&mut self, connected: bool) -> DrainStep {
        let running = self.drain_running();
        let Some(drain) = &mut self.drain else {
            return DrainStep::Wait;
        };
        let now = Instant::now();
        let step = drain.step(now, running, self.unacked.len(), connected);
        // As a poke, they run on elsewhere, losing nothing.
        for trigger in self.triggers.values() {
            let _ = trigger.stop.send(StopReason::Interrupted);
        }
        // Each early enough for one try of its cleanup; one in its cleanup isn't stopped. Also
        // those already being stopped (cancelled, timed out): their SIGKILL comes no later than
        // the drain's (B9).
        for (id, stop) in &self.running {
            let room = self.cleanup_room.get(id).copied().unwrap_or_default();
            // A poke goes at once: it runs on elsewhere, losing nothing (decision 335).
            let poke = self.wait_steps.get(id).copied().unwrap_or(false);
            if !self.cleaning.contains_key(id)
                && (poke || drain.stop_due(now, room))
                && self.stopped.insert(id.clone())
            {
                let _ = stop.send(StopReason::Interrupted);
            }
        }
        // Starts still being journaled: interrupted on the same terms, never launched
        // (Codex's review of M5.2d).
        for starting in self.starting.values_mut() {
            if starting.stop.is_none() && drain.stop_due(now, Duration::ZERO) {
                starting.stop = Some(StopReason::Interrupted);
            }
        }
        if step == DrainStep::Interrupt {
            tracing::warn!(
                running = self.running.len(),
                "the grace period is ending: interrupting the running tasks"
            );
        }
        step
    }
}
