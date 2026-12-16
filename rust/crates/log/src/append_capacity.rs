//! A node's in-memory estimate of the append capacity of one writer in its pool.

use std::{
    num::NonZeroUsize,
    sync::{Arc, atomic::{AtomicUsize, Ordering}},
    time::Duration,
};

use parking_lot::Mutex;
use rtdb_effects::{Monotonic, Tick};
use rtdb_effects::recent_counts::{ObservedCounts, RecentCounts};
use tokio::sync::Notify;

const WINDOW_SECONDS: usize = 60;
pub const DEFAULT_BURST_CAPACITY: NonZeroUsize = NonZeroUsize::new(64).unwrap();
pub const SUBMITS_PER_BATCH_SCALE: u64 = 1_000;

/// A batch from RTDB's writer queue has exactly one record per staged submit, even after a log-limit split.
#[derive(Clone, Copy)]
pub enum AppendKind {
    Submits,
    Other,
}

#[derive(Clone, Copy, Default)]
struct Bucket {
    second: u64,
    count: u64,
    elapsed: Duration,
    submit_batches: u64,
    submits: u64,
}

/// Shared by the node's seats for one pool. Feedback changes the per-seat admission limit for future sends.
pub struct AppendCapacity {
    cap: NonZeroUsize,
    burst_capacity: NonZeroUsize,
    clock: Arc<dyn Monotonic>,
    origin: Tick,
    state: Mutex<CapacityState>,
}

/// Cumulative nonempty groups acknowledged by this node's seats, including zero-time rounds.
/// Overlap is measured at claim on the same seat. No counter identifies a keeper WAL sync.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AppendTotals {
    pub groups: u64,
    pub overlapping_groups: u64,
    pub submit_groups: u64,
    pub submits: u64,
    pub elapsed: Duration,
}

struct CapacityState {
    totals: AppendTotals,
    depth: usize,
    generation: u64,
    round_time: Option<Duration>,
    buckets: [Bucket; WINDOW_SECONDS],
    demand: RecentCounts<u128>,
}

impl CapacityState {
    fn set_depth(&mut self, depth: usize) {
        if depth != self.depth {
            self.depth = depth;
            self.generation += 1;
        }
    }
}

/// A seat's occupancy. The permit held by each pending send releases one slot on completion or drop.
#[derive(Default)]
pub(crate) struct PipelineOccupancy {
    claimed: AtomicUsize,
    released: Notify,
}

pub(crate) struct Round {
    occupancy: Arc<PipelineOccupancy>,
    generation: u64,
    saturated: bool,
    overlapping: bool,
    sent: Tick,
}

impl Drop for Round {
    fn drop(&mut self) {
        self.occupancy.claimed.fetch_sub(1, Ordering::AcqRel);
        self.occupancy.released.notify_waiters();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Estimate {
    pub appends_per_second: u64,
    /// Time until the newest contributing bucket leaves the window if no more samples arrive.
    pub valid_for: Duration,
    pub grouping: Option<Grouping>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Grouping {
    /// Mean submits per physical Logkeeper batch, rounded down in thousandths.
    pub submits_per_batch_milli: u64,
    /// Time until the newest sampled submit batch's bucket leaves the window.
    pub valid_for: Duration,
}

impl AppendCapacity {
    pub fn new(cap: NonZeroUsize, clock: Arc<dyn Monotonic>) -> Self {
        let state = CapacityState {
            totals: AppendTotals::default(),
            depth: 1, generation: 0, round_time: None, buckets: [Bucket::default(); WINDOW_SECONDS],
            demand: RecentCounts::default(),
        };
        Self { cap, burst_capacity: DEFAULT_BURST_CAPACITY, origin: clock.now(), clock, state: Mutex::new(state) }
    }

    pub fn with_burst_capacity(mut self, capacity: NonZeroUsize) -> Self {
        self.burst_capacity = capacity;
        self
    }

    pub fn burst_capacity(&self) -> NonZeroUsize { self.burst_capacity }

    pub fn pipeline_depth(&self) -> NonZeroUsize { self.cap }

    /// Current per-seat target for grouping. Only a claim reserves a slot.
    pub fn effective_depth(&self) -> usize { self.state.lock().depth }

    pub(crate) fn has_room(&self, occupancy: &PipelineOccupancy) -> bool {
        occupancy.claimed.load(Ordering::Acquire) < self.state.lock().depth
    }

    pub(crate) async fn ready(&self, occupancy: &PipelineOccupancy) {
        loop {
            let released = occupancy.released.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            if self.has_room(occupancy) {
                return;
            }
            released.await;
        }
    }

    pub(crate) fn claim(&self, occupancy: &Arc<PipelineOccupancy>) -> Option<Round> {
        let state = self.state.lock();
        let claimed = occupancy.claimed.fetch_update(Ordering::AcqRel, Ordering::Acquire, |claimed| {
            (claimed < state.depth).then_some(claimed + 1)
        }).ok()?;
        Some(Round {
            occupancy: Arc::clone(occupancy),
            generation: state.generation,
            overlapping: claimed != 0,
            saturated: claimed + 1 == state.depth,
            sent: self.clock.now(),
        })
    }

    pub(crate) fn unknown(&self, round: &Round) {
        let mut state = self.state.lock();
        if round.generation == state.generation {
            let depth = (state.depth / 2).max(1);
            state.depth = depth;
            // A suffix of one failed round must not keep reducing the limit, even at depth one.
            state.generation += 1;
        }
    }

    pub(crate) fn acknowledge(&self, round: &Round, database: u128, submits: Option<NonZeroUsize>) {
        let mut state = self.state.lock();
        let now = self.clock.now();
        let elapsed = now - round.sent;
        let second = (now - self.origin).as_secs();
        state.demand.record(second, database, 1);
        let totals = &mut state.totals;
        totals.groups = totals.groups.saturating_add(1);
        totals.overlapping_groups = totals.overlapping_groups.saturating_add(u64::from(round.overlapping));
        totals.elapsed = totals.elapsed.saturating_add(elapsed);
        if let Some(submits) = submits {
            totals.submit_groups = totals.submit_groups.saturating_add(1);
            totals.submits = totals.submits.saturating_add(submits.get() as u64);
        }
        if elapsed.is_zero() {
            return;
        }
        let bucket = &mut state.buckets[(second % WINDOW_SECONDS as u64) as usize];
        if bucket.second != second {
            *bucket = Bucket { second, ..Bucket::default() };
        }
        bucket.count = bucket.count.saturating_add(1);
        bucket.elapsed = bucket.elapsed.saturating_add(elapsed);
        if let Some(submits) = submits {
            bucket.submit_batches = bucket.submit_batches.saturating_add(1);
            bucket.submits = bucket.submits.saturating_add(submits.get() as u64);
        }

        if round.generation != state.generation {
            return;
        }
        let baseline = state.round_time.unwrap_or(elapsed);
        if elapsed >= baseline.saturating_mul(2) {
            let depth = (state.depth / 2).max(1);
            state.set_depth(depth);
            state.round_time = Some(elapsed);
        } else {
            state.round_time = Some(baseline.saturating_sub(baseline / 8).saturating_add(elapsed / 8));
            if round.saturated {
                let depth = (state.depth + 1).min(self.cap.get());
                state.set_depth(depth);
            }
        }
    }

    /// Skip a busy sample instead of contending with admission or feedback on the metrics path.
    pub fn try_totals(&self) -> Option<AppendTotals> {
        self.state.try_lock().map(|state| state.totals)
    }

    pub fn demand(&self) -> ObservedCounts<u128> {
        self.state.lock().demand.observe((self.clock.now() - self.origin).as_secs())
    }

    /// Effective-depth capacity and mean grouping from the current and previous 59 completion-second buckets.
    pub fn estimate(&self) -> Option<Estimate> {
        let state = self.state.lock();
        let age = self.clock.now() - self.origin;
        let mut newest = None;
        let mut newest_submit_batch = None;
        let (mut count, mut elapsed_nanos) = (0u128, 0u128);
        let (mut submit_batches, mut submits) = (0u128, 0u128);
        for bucket in state.buckets.iter().filter(|bucket| {
            bucket.count > 0 && age.as_secs().saturating_sub(bucket.second) < WINDOW_SECONDS as u64
        }) {
            newest = newest.max(Some(bucket.second));
            count += u128::from(bucket.count);
            elapsed_nanos += bucket.elapsed.as_nanos();
            if bucket.submit_batches > 0 {
                newest_submit_batch = newest_submit_batch.max(Some(bucket.second));
                submit_batches += u128::from(bucket.submit_batches);
                submits += u128::from(bucket.submits);
            }
        }
        let valid_for = |second: u64| {
            Duration::from_secs(second.saturating_add(WINDOW_SECONDS as u64)).saturating_sub(age)
        };
        let valid_for_rate = valid_for(newest?);
        let rate = count * state.depth as u128 * 1_000_000_000 / elapsed_nanos;
        let grouping = newest_submit_batch.map(|second| {
            let mean = submits * u128::from(SUBMITS_PER_BATCH_SCALE) / submit_batches;
            Grouping { submits_per_batch_milli: mean.min(u128::from(u64::MAX)) as u64, valid_for: valid_for(second) }
        });
        Some(Estimate { appends_per_second: rate.min(u128::from(u64::MAX)) as u64, valid_for: valid_for_rate, grouping })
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
        let occupancy = Arc::new(PipelineOccupancy::default());
        effects.block_on(async move {
            let capacity = AppendCapacity::new(NonZeroUsize::MIN, clock);
            capacity.acknowledge(&capacity.claim(&occupancy).unwrap(), 1, NonZeroUsize::new(9));
            assert_eq!(capacity.estimate(), None);
            let round = capacity.claim(&occupancy).unwrap();
            tokio::time::advance(Duration::from_millis(100)).await;
            capacity.acknowledge(&round, 1, NonZeroUsize::new(2));
            drop(round);
            assert_eq!(capacity.estimate().unwrap(), Estimate {
                appends_per_second: 10,
                valid_for: Duration::from_millis(59_900),
                grouping: Some(Grouping { submits_per_batch_milli: 2_000, valid_for: Duration::from_millis(59_900) }),
            });

            tokio::time::advance(Duration::from_millis(900)).await;
            let round = capacity.claim(&occupancy).unwrap();
            tokio::time::advance(Duration::from_millis(300)).await;
            capacity.acknowledge(&round, 2, NonZeroUsize::new(5));
            drop(round);
            let estimate = capacity.estimate().unwrap();
            assert_eq!(estimate.appends_per_second, 5);
            assert_eq!(capacity.demand().heaviest, [(1, 2), (2, 1)]);
            assert_eq!(estimate.grouping.unwrap().submits_per_batch_milli, 3_500);

            tokio::time::advance(Duration::from_millis(58_700)).await;
            assert_eq!(capacity.estimate(), Some(Estimate {
                appends_per_second: 3,
                valid_for: Duration::from_secs(1),
                grouping: Some(Grouping { submits_per_batch_milli: 5_000, valid_for: Duration::from_secs(1) }),
            }));
            let round = capacity.claim(&occupancy).unwrap();
            tokio::time::advance(Duration::from_secs(1)).await;
            capacity.acknowledge(&round, 2, None);
            assert_eq!(capacity.estimate(), Some(Estimate {
                appends_per_second: 1,
                valid_for: Duration::from_secs(60),
                grouping: None,
            }));
            tokio::time::advance(Duration::from_secs(60)).await;
            assert_eq!(capacity.estimate(), None);
            assert_eq!(capacity.demand().total, 0);
            assert_eq!(capacity.try_totals(), Some(AppendTotals {
                groups: 4, overlapping_groups: 0, submit_groups: 3, submits: 16, elapsed: Duration::from_millis(1400),
            }));
        });
    }

    #[test]
    fn adaptive_append_depth_uses_saturation_latency_and_unknown_at_the_current_depth() {
        let effects = DeterministicEffects::new(Seed(0), FaultPlan::empty()).unwrap();
        let clock = effects.effects().monotonic().clone();
        let capacity = AppendCapacity::new(NonZeroUsize::new(4).unwrap(), clock.clone());
        let seat = Arc::new(PipelineOccupancy::default());
        effects.block_on(async move {
            for depth in 1..=4 {
                let rounds: Vec<_> = (0..depth).map(|_| capacity.claim(&seat).unwrap()).collect();
                assert!(capacity.claim(&seat).is_none());
                clock.sleep(Duration::from_millis(20)).await;
                for round in &rounds {
                    capacity.acknowledge(round, 1, None);
                }
                assert_eq!(capacity.effective_depth(), (depth + 1).min(4));
                assert_eq!(capacity.estimate().unwrap().appends_per_second, (depth + 1).min(4) as u64 * 50);
            }

            let stalled: Vec<_> = (0..4).map(|_| capacity.claim(&seat).unwrap()).collect();
            clock.sleep(Duration::from_millis(40)).await;
            capacity.acknowledge(&stalled[0], 1, None);
            assert_eq!(capacity.state.lock().depth, 2);
            assert!(capacity.claim(&seat).is_none());
            capacity.unknown(&stalled[1]);
            assert_eq!(capacity.state.lock().depth, 2);
            drop(stalled);

            let unknown = capacity.claim(&seat).unwrap();
            let behind = capacity.claim(&seat).unwrap();
            capacity.unknown(&unknown);
            capacity.unknown(&behind);
            assert_eq!(capacity.state.lock().depth, 1);
            assert_eq!(capacity.estimate().unwrap().appends_per_second, 45);
            assert!(capacity.claim(&seat).is_none());
            drop((unknown, behind));
            assert!(capacity.claim(&seat).is_some());
        });
    }

    #[tokio::test]
    async fn ready_registers_waiter_before_checking_occupancy_so_drop_wakeup_is_never_lost() {
        use std::future::Future;
        use std::task::Poll;

        let clock = rtdb_effects::system::monotonic();
        let capacity = Arc::new(AppendCapacity::new(NonZeroUsize::MIN, clock));
        let occupancy = Arc::new(PipelineOccupancy::default());

        let round = capacity.claim(&occupancy).expect("depth 1 slot");
        assert!(!capacity.has_room(&occupancy));

        let ready = capacity.ready(&occupancy);
        tokio::pin!(ready);
        let waker = futures::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        assert!(matches!(ready.as_mut().poll(&mut cx), Poll::Pending));

        drop(round);
        assert!(matches!(ready.as_mut().poll(&mut cx), Poll::Ready(())));

        // Stress concurrent claim/drop vs ready() across multi-task interleavings.
        for _ in 0..64 {
            let round = capacity.claim(&occupancy).expect("slot free");
            let cap = Arc::clone(&capacity);
            let occ = Arc::clone(&occupancy);
            let waiter = tokio::spawn(async move { cap.ready(&occ).await });
            tokio::task::yield_now().await;
            drop(round);
            tokio::time::timeout(Duration::from_secs(2), waiter).await
                .expect("ready() must not lose Round::drop wakeup")
                .unwrap();
        }
    }
}
