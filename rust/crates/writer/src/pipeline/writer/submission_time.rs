//! Passive accounting for one actor turn. Intervals use the writer's monotonic clock.
use super::Tick;
use std::time::Duration;

#[derive(Default)]
pub(super) struct BurstTime {
    pub(super) admitted: usize,
    pub(super) capacity: Duration,
    pub(super) quorum: Duration,
    staging: Duration,
    longest: Duration,
    peak: usize,
    groups: usize,
    writes: usize,
    flight: Duration,
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

impl BurstTime {
    pub(super) fn stage(&mut self, elapsed: Duration, admitted: usize) {
        self.staging += elapsed;
        self.longest = self.longest.max(elapsed);
        self.admitted += admitted;
    }

    pub(super) fn sent(&mut self, writes: usize, depth: usize) {
        self.peak = self.peak.max(depth);
        self.groups += 1;
        self.writes += writes;
    }

    pub(super) fn settled(&mut self, sent: Tick, observed: Tick) {
        self.flight = self.flight.saturating_add(observed.saturating_duration_since(sent));
    }

    pub(super) fn report(&self, database: impl std::fmt::Display, elapsed: Duration, pipeline_depth: usize) {
        tracing::debug!(target: "rtdb::writer::burst", database = %database,
            burst_us = micros(elapsed), staging_us = micros(self.staging), blocked_us = micros(self.longest),
            quorum_wait_us = micros(self.quorum), capacity_wait_us = micros(self.capacity),
            groups_sent = self.groups as u64, writes_sent = self.writes as u64,
            flight_us = micros(self.flight), peak_in_flight = self.peak as u64,
            pipeline_depth = pipeline_depth as u64, admitted = self.admitted as u64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlapping_claims_integrate_occupancy_and_count_retransmissions() {
        let start = Tick::from_std(std::time::Instant::now());
        let mut time = BurstTime::default();
        time.stage(Duration::from_micros(1), 2);
        time.stage(Duration::from_micros(3), 1);
        time.sent(2, 1);
        time.sent(1, 2);
        time.settled(start, start + Duration::from_micros(10));
        time.settled(start + Duration::from_micros(2), start + Duration::from_micros(11));
        time.sent(1, 1);
        time.settled(start + Duration::from_micros(12), start + Duration::from_micros(15));
        assert_eq!((time.groups, time.writes, time.admitted, time.peak), (3, 4, 3, 2));
        assert_eq!((micros(time.staging), micros(time.longest), micros(time.flight)), (4, 3, 22));
    }
}
