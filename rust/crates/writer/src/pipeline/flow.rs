//! Passive estimates for the writer's existing submission and flush loop.
//! The catalog admission remains the only authority for allocating unpublished bytes.

use std::time::Duration;
use logkeeper_contract::effects::Tick;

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

fn sample(previous: u64, observed: u64) -> u64 {
    // React immediately to a larger working set, decay gradually after the workload changes.
    observed.max(previous - previous.saturating_sub(observed).div_ceil(4))
}

fn rate(bytes: u64, elapsed: Duration) -> u64 {
    let value = u128::from(bytes) * 1_000_000_000 / elapsed.as_nanos().max(1);
    u64::try_from(value).unwrap_or(u64::MAX)
}

impl Flow {
    // A soft actor scheduling target. Leave room for encoding, older
    // landings and keeper observation before a proposed append bound expires.
    const DECISION_TARGET: Duration = Duration::from_millis(100);

    pub(super) fn observe_decision(&mut self, elapsed: Duration, mutations: u64) {
        if elapsed.is_zero() || mutations == 0 { return; }
        let per_mutation = elapsed.as_nanos().div_ceil(u128::from(mutations));
        self.decision_ns_per_mutation = sample(self.decision_ns_per_mutation,
            u64::try_from(per_mutation).unwrap_or(u64::MAX));
    }

    pub(super) fn mutation_limit(&self) -> u64 {
        let target = Self::DECISION_TARGET.as_nanos() as u64;
        target.checked_div(self.decision_ns_per_mutation).unwrap_or(u64::MAX).max(1)
    }

    pub(super) fn observe_group(&mut self, growth: u64, count: usize) {
        if count > 0 && growth > 0 {
            self.retained_per_write = sample(self.retained_per_write, growth.div_ceil(count as u64));
        }
    }

    pub(super) fn observe_turn(&mut self, growth: u64, elapsed: Duration) {
        if !elapsed.is_zero() {
            self.incoming_per_second = sample(self.incoming_per_second, rate(growth, elapsed));
        }
    }

    pub(super) fn begin(&mut self, now: Tick, bytes: u64) {
        self.phase = Some(Phase { started: now, cut_started: now, bytes });
    }

    pub(super) fn advance(&mut self, now: Tick, bytes: u64, phase: &'static str, finished: bool, success: bool) {
        let Some(old) = self.phase.take() else { return };
        let duration = now.saturating_duration_since(old.started);
        let reclaimed = old.bytes.saturating_sub(bytes);
        let total = now.saturating_duration_since(old.cut_started);
        if !finished {
            self.phase = Some(Phase { started: now, cut_started: old.cut_started, bytes });
        } else if success {
            self.publication = total.max(self.publication.mul_f64(0.75));
        }
        tracing::debug!(target: "rtdb::writer::flow", phase, success, finished,
            phase_us = duration.as_micros() as u64, cut_us = total.as_micros() as u64,
            unpublished_bytes = bytes, reclaimed_bytes = reclaimed, incoming_bytes_s = self.incoming_per_second,
            retained_bytes_per_write = self.retained_per_write);
    }

    // Leave space for the predicted arrivals over a publication cycle. Bound the adjustment
    // so one stalled store cannot force arbitrarily small runs and amplify compaction debt.
    pub(super) fn threshold(&self, normal: u64) -> u64 {
        let arrivals = u128::from(self.incoming_per_second).saturating_mul(self.publication.as_nanos()) / 1_000_000_000;
        let predicted = u64::try_from(arrivals).unwrap_or(u64::MAX);
        normal.saturating_mul(2).saturating_sub(predicted).clamp(normal.div_ceil(2), normal)
    }

    // Scale back the early cut as touched tables run out of L0 slots.
    // Avoid catalog lookups unless the byte trigger can actually change.
    pub(super) fn bytes_due(&self, normal: u64, live: u64, limit: u32, debt: impl FnOnce() -> u32) -> bool {
        if live >= normal { return true; }
        let early = self.threshold(normal);
        if live < early || limit == 0 { return false; }
        let occupied = debt().min(limit);
        let adjustment = (u128::from(normal - early) * u128::from(occupied)).div_ceil(u128::from(limit));
        live >= early + adjustment as u64
    }

    // Keep working room for reads, staged growth and already accepted refreshes.
    pub(super) fn room(&self, budget: u64, used: u64) -> u64 {
        let margin = (budget / 8).max(self.retained_per_write.min(budget / 4));
        budget.saturating_sub(margin).saturating_sub(used)
    }

    pub(super) fn window(&self, budget: u64, used: u64, slots: usize) -> usize {
        let room = self.room(budget, used);
        if room == 0 { return 0; }
        if self.retained_per_write == 0 {
            return slots.min(usize::try_from((room >> 16).clamp(1, 32)).unwrap_or(1));
        }
        let count = room / self.retained_per_write;
        slots.min(usize::try_from(count).unwrap_or(usize::MAX))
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
