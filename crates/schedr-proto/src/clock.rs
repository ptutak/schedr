//! What a worker's clock says it had handled (B240, decision note 53).

use crate::pb::WorkerClock;

/// The highest of the master's messages `clock` says was handled and settled: below every
/// assignment it holds unstarted (`held_sequences`), which may still start. What decides that an
/// assignment never started (B240); what a trigger's message needs is `handled_sequence` itself,
/// a trigger's message never held.
#[must_use]
pub fn settled(clock: &WorkerClock) -> u64 {
    clock
        .held_sequences
        .iter()
        .min()
        .map_or(clock.handled_sequence, |lowest| {
            clock.handled_sequence.min(lowest.saturating_sub(1))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_settled_number_stays_below_the_lowest_held_assignment() {
        let clock = |handled, held: &[u64]| WorkerClock {
            handled_sequence: handled,
            held_sequences: held.to_vec(),
            ..WorkerClock::default()
        };
        assert_eq!(settled(&clock(9, &[])), 9);
        assert_eq!(settled(&clock(9, &[7, 4])), 3);
        assert_eq!(
            settled(&clock(2, &[5])),
            2,
            "a hold past it changes nothing"
        );
        assert_eq!(settled(&clock(0, &[0])), 0);
    }
}
