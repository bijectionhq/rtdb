//! A node's in-memory estimate of the append capacity of one writer in its pool.

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use parking_lot::Mutex;
use rtdb_effects::{Monotonic, Tick};

const WINDOW_SECONDS: usize = 60;

#[derive(Clone, Copy, Default)]
struct Bucket {
    second: u64,
    count: u64,
    elapsed: Duration,
}

/// A passive rolling mean of acknowledged append round times across the node's seats for one pool.
pub struct AppendCapacity {
    depth: NonZeroUsize,
    clock: Arc<dyn Monotonic>,
    origin: Tick,
    buckets: Mutex<[Bucket; WINDOW_SECONDS]>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Estimate {
    pub appends_per_second: u64,
    /// Time until the newest contributing bucket leaves the window if no more samples arrive.
    pub valid_for: Duration,
}

impl AppendCapacity {
    pub fn new(depth: NonZeroUsize, clock: Arc<dyn Monotonic>) -> Self {
        Self { depth, origin: clock.now(), clock, buckets: Mutex::new([Bucket::default(); WINDOW_SECONDS]) }
    }

    pub(crate) fn start(&self) -> Tick { self.clock.now() }

    pub(crate) fn acknowledge(&self, sent: Tick) {
        let mut buckets = self.buckets.lock();
        let now = self.clock.now();
        let elapsed = now - sent;
        if elapsed.is_zero() {
            return;
        }
        let second = (now - self.origin).as_secs();
        let bucket = &mut buckets[(second % WINDOW_SECONDS as u64) as usize];
        if bucket.second != second {
            *bucket = Bucket { second, ..Bucket::default() };
        }
        bucket.count = bucket.count.saturating_add(1);
        bucket.elapsed = bucket.elapsed.saturating_add(elapsed);
    }

    /// Pipeline depth divided by the mean round time of acknowledgements in the current and previous 59 seconds.
    pub fn estimate(&self) -> Option<Estimate> {
        let buckets = self.buckets.lock();
        let age = self.clock.now() - self.origin;
        let mut newest = None;
        let (mut count, mut elapsed_nanos) = (0u128, 0u128);
        for bucket in buckets.iter().filter(|bucket| {
            bucket.count > 0 && age.as_secs().saturating_sub(bucket.second) < WINDOW_SECONDS as u64
        }) {
            newest = newest.max(Some(bucket.second));
            count += u128::from(bucket.count);
            elapsed_nanos += bucket.elapsed.as_nanos();
        }
        let expiry = Duration::from_secs(newest?.saturating_add(WINDOW_SECONDS as u64));
        let rate = count * self.depth.get() as u128 * 1_000_000_000 / elapsed_nanos;
        Some(Estimate { appends_per_second: rate.min(u128::from(u64::MAX)) as u64, valid_for: expiry.saturating_sub(age) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    #[test]
    fn append_capacity_smooths_round_times_and_expires_samples_by_completion_second() {
        let effects = DeterministicEffects::new(Seed(0), FaultPlan::empty()).unwrap();
        let clock = effects.effects().monotonic().clone();
        let capacity = AppendCapacity::new(NonZeroUsize::new(16).unwrap(), clock.clone());
        effects.block_on(async move {
            capacity.acknowledge(capacity.start());
            assert_eq!(capacity.estimate(), None);
            let sent = capacity.start();
            clock.sleep(Duration::from_millis(100)).await;
            capacity.acknowledge(sent);
            assert_eq!(capacity.estimate().unwrap().appends_per_second, 160);

            clock.sleep(Duration::from_millis(900)).await;
            let sent = capacity.start();
            clock.sleep(Duration::from_millis(300)).await;
            capacity.acknowledge(sent);
            assert_eq!(capacity.estimate().unwrap().appends_per_second, 80);

            clock.sleep(Duration::from_millis(58_700)).await;
            assert_eq!(capacity.estimate(), Some(Estimate { appends_per_second: 53, valid_for: Duration::from_secs(1) }));
            clock.sleep(Duration::from_secs(1)).await;
            assert_eq!(capacity.estimate(), None);
        });
    }
}
