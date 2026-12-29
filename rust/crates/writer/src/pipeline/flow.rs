//! Passive estimates for the writer's existing submission and flush loop.
//! The catalog admission remains the only authority for allocating unpublished bytes.

use std::time::Duration;
use bijection_effects::Tick;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod flow_step;
use flow_step::{arriving, averaged, cut_due, cut_threshold, free_room, group_window, how_many, rated};

#[derive(Default)]
pub(super) struct Flow {
    retained_per_write: u64,
    decision_ns_per_mutation: u64,
    incoming_per_second: u64,
    publication: Duration,
    phase: Option<Phase>,
}

struct Phase {
    started: Tick,
    cut_started: Tick,
    bytes: u64,
}

impl Flow {
    // A soft actor scheduling target. Leave room for encoding, older landings and keeper observation.
    const DECISION_TARGET: Duration = Duration::from_millis(100);

    pub(super) fn observe_decision(&mut self, elapsed: Duration, mutations: u64) {
        self.decision_ns_per_mutation = averaged(self.decision_ns_per_mutation, elapsed.as_nanos(), mutations);
    }

    pub(super) fn mutation_limit(&self) -> u64 {
        how_many(Self::DECISION_TARGET.as_nanos() as u64, self.decision_ns_per_mutation)
    }

    #[cfg(test)]
    pub(super) fn clear_decision_cost(&mut self) {
        self.decision_ns_per_mutation = 0;
    }

    pub(super) fn observe_group(&mut self, growth: u64, count: usize) {
        self.retained_per_write = averaged(self.retained_per_write, u128::from(growth), count as u64);
    }

    pub(super) fn observe_turn(&mut self, growth: u64, elapsed: Duration) {
        self.incoming_per_second = rated(self.incoming_per_second, growth, elapsed.as_nanos());
    }

    pub(super) fn begin(&mut self, now: Tick, bytes: u64) {
        self.phase = Some(Phase { started: now, cut_started: now, bytes });
    }

    pub(super) fn advance(&mut self, now: Tick, bytes: u64, phase: &'static str, finished: bool, success: bool) {
        let Some(old) = self.phase.take() else { return };
        let duration = now.saturating_duration_since(old.started);
        let reclaimed = old.bytes.saturating_sub(bytes);
        let total = now.saturating_duration_since(old.cut_started);
        let (continues, record) = flow_step::phase_effects(finished, success);
        if continues {
            self.phase = Some(Phase { started: now, cut_started: old.cut_started, bytes });
        } else if record {
            self.publication = total.max(self.publication.mul_f64(0.75));
        }
        tracing::debug!(target: "rtdb::writer::flow", phase, success, finished,
            phase_us = duration.as_micros() as u64, cut_us = total.as_micros() as u64,
            unpublished_bytes = bytes, reclaimed_bytes = reclaimed, incoming_bytes_s = self.incoming_per_second,
            retained_bytes_per_write = self.retained_per_write);
    }

    // Leave space for the predicted arrivals over a publication cycle.
    pub(super) fn threshold(&self, normal: u64) -> u64 {
        cut_threshold(normal, arriving(self.incoming_per_second, self.publication.as_nanos()))
    }

    // Scale back the early cut as touched tables run out of L0 slots.
    // Avoid catalog lookups unless the byte trigger can actually change.
    pub(super) fn bytes_due(&self, normal: u64, live: u64, limit: u32, debt: impl FnOnce() -> u32) -> bool {
        cut_due(normal, self.threshold(normal), live, limit, debt)
    }

    pub(super) fn room(&self, budget: u64, used: u64) -> u64 { free_room(budget, used, self.retained_per_write) }

    pub(super) fn window(&self, budget: u64, used: u64, slots: usize) -> usize {
        group_window(self.room(budget, used), self.retained_per_write, slots as u64) as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decision_cost_reacts_to_slow_groups_and_recovers_without_starving_the_front() {
        let mut flow = Flow::default();
        assert_eq!(flow.mutation_limit(), u64::MAX);
        flow.observe_decision(Duration::from_millis(50), 100);
        assert_eq!(flow.mutation_limit(), 200);
        flow.observe_decision(Duration::ZERO, 10);
        flow.observe_decision(Duration::MAX, 0);
        assert_eq!(flow.mutation_limit(), 200);
        flow.observe_decision(Duration::MAX, 1);
        assert_eq!(flow.mutation_limit(), 1);
        for _ in 0..160 { flow.observe_decision(Duration::from_millis(10), 100); }
        assert_eq!(flow.mutation_limit(), 1000);
    }

    #[test]
    fn bootstrap_counts_whole_blocks_and_a_small_excess_advances_only_that_far() {
        assert_eq!(group_window(0, 0, 40), 0);
        assert_eq!(group_window(131071, 0, 40), 1);
        assert_eq!(group_window(131072, 0, 40), 2);
        assert_eq!(group_window(131072, 0, 1), 1);
        assert_eq!(group_window(u64::MAX, 0, 40), 32);
        assert_eq!(group_window(131071, 65536, 40), 1);
        assert_eq!(cut_threshold(101, 102), 100);
        assert_eq!(cut_threshold(101, 150), 52);
        assert_eq!(cut_threshold(101, 151), 51);
        assert_eq!(cut_threshold(101, u64::MAX), 51);
    }

    #[test]
    fn early_flush_tracks_l0_headroom_without_moving_the_hard_trigger() {
        let flow = Flow { publication: Duration::from_secs(1), incoming_per_second: 2_000, ..Flow::default() };
        assert!(!flow.bytes_due(500, 249, 4, || unreachable!()));
        assert!(flow.bytes_due(500, 250, 4, || 0));
        assert!(!flow.bytes_due(500, 374, 4, || 2));
        assert!(flow.bytes_due(500, 375, 4, || 2));
        assert!(!flow.bytes_due(500, 499, 4, || 5));
        assert!(!flow.bytes_due(500, 499, 0, || unreachable!()));
        assert!(flow.bytes_due(500, 500, 4, || unreachable!()));
    }

    #[test]
    fn flow_control_bounds_forecast_and_reopens_after_reclamation() {
        let mut flow = Flow::default();
        assert_eq!(flow.threshold(500), 500);
        assert_eq!(flow.window(1000, 0, 1024), 1);
        assert_eq!(flow.window(64 << 20, 0, 1024), 32);
        flow.observe_group(200, 4);
        assert_eq!(flow.window(1000, 575, 64), 6);
        assert_eq!(flow.window(1000, 875, 64), 0);
        flow.publication = Duration::from_secs(2);
        flow.observe_turn(300, Duration::from_secs(1));
        assert_eq!(flow.threshold(500), 400);
        flow.observe_turn(u64::MAX, Duration::from_nanos(1));
        assert_eq!(flow.threshold(500), 250);
        assert_eq!(flow.window(1000, 75, 64), 16);
        assert_eq!(flow.window(1000, u64::MAX, 64), 0);
    }
}
