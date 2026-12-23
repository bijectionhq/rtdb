//! A node's in-memory estimate of the append capacity of one writer in its pool.

use std::{
    num::NonZeroUsize,
    sync::Arc,
    time::Duration,
};

use parking_lot::Mutex;
use rtdb_value::budget::{count_admits_one, slot_admits};
use logkeeper_contract::effects::{Monotonic, Tick};
use rtdb_effects::recent_counts::{ObservedCounts, RecentCounts};
use tokio::sync::Notify;

const WINDOW_SECONDS: usize = 60;
const BASE_RTT_WINDOW: Duration = Duration::from_secs(10);
/// Floor on the per-seat in-flight byte budget so small groups still double-buffer while
/// heavy multi-hundred-KiB batches wait once they exceed the pipe's measured BDP.
pub const MIN_INFLIGHT_BYTES: u64 = 256 << 10;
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
    bytes: u64,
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

struct BaseRtt {
    rtt: Duration,
    observed_at: Tick,
}

struct MaxBandwidth {
    bytes_per_sec: u64,
    observed_at: Tick,
}

struct CapacityState {
    totals: AppendTotals,
    byte_budget: u64,
    probing_rtt: bool,
    delivered_bytes: u64,
    max_bw: Option<MaxBandwidth>,
    generation: u64,
    base_rtt: Option<BaseRtt>,
    buckets: [Bucket; WINDOW_SECONDS],
    demand: RecentCounts<u128>,
}

impl CapacityState {
    fn set_limits(&mut self, probing_rtt: bool, byte_budget: u64) {
        if probing_rtt != self.probing_rtt || byte_budget != self.byte_budget {
            self.probing_rtt = probing_rtt;
            self.byte_budget = byte_budget;
            self.generation += 1;
        }
    }

    /// Whether another group may be claimed beside `groups` in flight holding `bytes`: always the first, so an append
    /// never waits on an empty pipe; otherwise not in ProbeRTT, one more slot under the hard `cap`, and room left under
    /// the byte budget (Logkeeper `Budget.slots`, [`slot_admits`] each). The byte budget is admitted before the group's
    /// size is known, so in-flight bytes may pass it by the last admitted group: a pacing bound, not a hard cap.
    fn allows(&self, cap: NonZeroUsize, groups: usize, bytes: u64) -> bool {
        groups == 0 || (!self.probing_rtt && count_admits_one(groups, cap.get()) && slot_admits(bytes, self.byte_budget))
    }
}

fn rate_bytes_per_sec(bytes: u64, elapsed: Duration) -> u64 {
    let nanos = elapsed.as_nanos().max(1);
    let rate = u128::from(bytes).saturating_mul(1_000_000_000) / nanos;
    u64::try_from(rate).unwrap_or(u64::MAX).max(1)
}

fn bdp_bytes(bytes_per_sec: u64, rtt: Duration) -> u64 {
    let bytes = u128::from(bytes_per_sec).saturating_mul(rtt.as_nanos()) / 1_000_000_000;
    u64::try_from(bytes).unwrap_or(u64::MAX).max(1)
}

#[derive(Default)]
struct OccupancyCounts {
    groups: usize,
    bytes: u64,
}

/// A seat's occupancy. The permit held by each pending send releases its slot and bytes on completion or drop.
#[derive(Default)]
pub(crate) struct PipelineOccupancy {
    counts: Mutex<OccupancyCounts>,
    released: Notify,
}

pub(crate) struct Round {
    occupancy: Arc<PipelineOccupancy>,
    generation: u64,
    bytes: u64,
    delivered_at_claim: u64,
    byte_saturated: bool,
    overlapping: bool,
    sent: Tick,
}

impl Drop for Round {
    fn drop(&mut self) {
        {
            let mut counts = self.occupancy.counts.lock();
            counts.groups = counts.groups.saturating_sub(1);
            counts.bytes = counts.bytes.saturating_sub(self.bytes);
        }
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
            byte_budget: MIN_INFLIGHT_BYTES,
            probing_rtt: false,
            delivered_bytes: 0,
            max_bw: None,
            generation: 0,
            base_rtt: None,
            buckets: [Bucket::default(); WINDOW_SECONDS],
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

    fn max_byte_budget(&self) -> u64 {
        (self.cap.get() as u64)
            .saturating_mul(crate::segment_log::APPEND_BYTES as u64)
            .max(MIN_INFLIGHT_BYTES)
    }

    /// Current per-seat in-flight byte budget, initialized to [`MIN_INFLIGHT_BYTES`] and adapted by BDP.
    pub fn in_flight_byte_budget(&self) -> u64 { self.state.lock().byte_budget }

    /// Whether another group may dispatch behind `in_flight_groups` carrying `in_flight_bytes`.
    /// An empty seat always admits one group regardless of size.
    pub fn can_dispatch(&self, in_flight_groups: usize, in_flight_bytes: u64) -> bool {
        if in_flight_groups == 0 {
            return true;
        }
        self.state.lock().allows(self.cap, in_flight_groups, in_flight_bytes)
    }

    pub(crate) fn has_room(&self, occupancy: &PipelineOccupancy) -> bool {
        let state = self.state.lock();
        let counts = occupancy.counts.lock();
        state.allows(self.cap, counts.groups, counts.bytes)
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

    pub(crate) fn claim(&self, occupancy: &Arc<PipelineOccupancy>, bytes: u64) -> Option<Round> {
        let state = self.state.lock();
        let mut counts = occupancy.counts.lock();
        if !state.allows(self.cap, counts.groups, counts.bytes) {
            return None;
        }
        let claimed = counts.groups;
        let next_bytes = counts.bytes.saturating_add(bytes);
        counts.groups = claimed + 1;
        counts.bytes = next_bytes;
        Some(Round {
            occupancy: Arc::clone(occupancy),
            generation: state.generation,
            bytes,
            delivered_at_claim: state.delivered_bytes,
            byte_saturated: next_bytes >= state.byte_budget,
            overlapping: claimed != 0,
            sent: self.clock.now(),
        })
    }

    pub(crate) fn unknown(&self, round: &Round) {
        let mut state = self.state.lock();
        if round.generation == state.generation {
            let byte_budget = (state.byte_budget / 2).max(MIN_INFLIGHT_BYTES);
            state.probing_rtt = false;
            state.byte_budget = byte_budget;
            // A suffix of one failed round must not keep reducing the limit, even at the floor.
            state.generation += 1;
        }
    }

    pub(crate) fn acknowledge(&self, round: &Round, database: u128, submits: Option<NonZeroUsize>) {
        let mut state = self.state.lock();
        let now = self.clock.now();
        let elapsed = now - round.sent;
        let second = (now - self.origin).as_secs();
        state.demand.record(second, database, 1);
        state.delivered_bytes = state.delivered_bytes.saturating_add(round.bytes);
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
        #[allow(clippy::indexing_slicing, reason = "The index is a remainder by the length of the array.")]
        let bucket = &mut state.buckets[(second % WINDOW_SECONDS as u64) as usize];
        if bucket.second != second {
            *bucket = Bucket { second, ..Bucket::default() };
        }
        bucket.count = bucket.count.saturating_add(1);
        bucket.bytes = bucket.bytes.saturating_add(round.bytes);
        bucket.elapsed = bucket.elapsed.saturating_add(elapsed);
        if let Some(submits) = submits {
            bucket.submit_batches = bucket.submit_batches.saturating_add(1);
            bucket.submits = bucket.submits.saturating_add(submits.get() as u64);
        }

        let delivered = state.delivered_bytes.saturating_sub(round.delivered_at_claim).max(round.bytes);
        let observed_bw = rate_bytes_per_sec(delivered, elapsed);
        let max_bw = match &mut state.max_bw {
            Some(current) if observed_bw < current.bytes_per_sec && now - current.observed_at < BASE_RTT_WINDOW => {
                current.bytes_per_sec
            }
            slot => {
                *slot = Some(MaxBandwidth { bytes_per_sec: observed_bw, observed_at: now });
                observed_bw
            }
        };

        if round.generation != state.generation {
            return;
        }
        let max_budget = self.max_byte_budget();
        let current_budget = state.byte_budget;
        let probing_rtt = state.probing_rtt;
        let Some(base) = &mut state.base_rtt else {
            state.base_rtt = Some(BaseRtt { rtt: elapsed, observed_at: now });
            let bdp = bdp_bytes(max_bw, elapsed);
            let next_budget = bdp.saturating_mul(5).div_euclid(4).clamp(MIN_INFLIGHT_BYTES, max_budget);
            state.set_limits(false, next_budget);
            return;
        };
        if probing_rtt {
            base.rtt = elapsed;
            base.observed_at = now;
            let bdp = bdp_bytes(max_bw, elapsed);
            let next_budget = bdp.saturating_mul(5).div_euclid(4).clamp(MIN_INFLIGHT_BYTES, max_budget);
            state.set_limits(false, next_budget);
            return;
        }
        if elapsed <= base.rtt {
            base.rtt = elapsed;
            base.observed_at = now;
        } else if now - base.observed_at >= BASE_RTT_WINDOW {
            if self.cap.get() == 1 {
                base.rtt = elapsed;
                base.observed_at = now;
            } else {
                let next_budget = if elapsed >= base.rtt.saturating_mul(2) {
                    (current_budget / 2).max(MIN_INFLIGHT_BYTES)
                } else {
                    current_budget
                };
                state.set_limits(true, next_budget);
                return;
            }
        }
        let baseline = base.rtt;
        let bdp = bdp_bytes(max_bw, baseline);
        if elapsed >= baseline.saturating_mul(2) {
            let budget = (current_budget / 2).max(MIN_INFLIGHT_BYTES);
            state.set_limits(false, budget);
        } else if round.byte_saturated && elapsed.saturating_mul(2) <= baseline.saturating_mul(3) {
            let bdp_target = bdp.saturating_mul(5).div_euclid(4);
            let grown = current_budget.saturating_mul(5).div_euclid(4);
            let budget = bdp_target.max(grown).clamp(MIN_INFLIGHT_BYTES, max_budget);
            state.set_limits(false, budget);
        }
    }

    /// Skip a busy sample instead of contending with admission or feedback on the metrics path.
    pub fn try_totals(&self) -> Option<AppendTotals> {
        self.state.try_lock().map(|state| state.totals)
    }

    pub fn demand(&self) -> ObservedCounts<u128> {
        self.state.lock().demand.observe((self.clock.now() - self.origin).as_secs())
    }

    /// Per-seat batch capacity and mean grouping from the current and previous 59 completion-second buckets.
    pub fn estimate(&self) -> Option<Estimate> {
        let state = self.state.lock();
        let age = self.clock.now() - self.origin;
        let mut newest = None;
        let mut newest_submit_batch = None;
        let (mut count, mut bytes, mut elapsed_nanos) = (0u128, 0u128, 0u128);
        let (mut submit_batches, mut submits) = (0u128, 0u128);
        for bucket in state.buckets.iter().filter(|bucket| {
            bucket.count > 0 && age.as_secs().saturating_sub(bucket.second) < WINDOW_SECONDS as u64
        }) {
            newest = newest.max(Some(bucket.second));
            count += u128::from(bucket.count);
            bytes += u128::from(bucket.bytes);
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
        let concurrency = u128::from(state.byte_budget)
            .saturating_mul(count)
            .div_ceil(bytes.max(1))
            .clamp(1, self.cap.get() as u128);
        let rate = count
            .saturating_mul(concurrency)
            .saturating_mul(1_000_000_000)
            / elapsed_nanos;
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
    fn small_batches_pipeline_immediately_within_byte_budget_up_to_hard_cap() {
        let effects = DeterministicEffects::new(Seed(0), FaultPlan::empty()).unwrap();
        let clock = effects.effects().monotonic().clone();
        effects.block_on(async move {
            let capacity = AppendCapacity::new(NonZeroUsize::new(8).unwrap(), clock);
            let seat = Arc::new(PipelineOccupancy::default());
            assert_eq!(capacity.in_flight_byte_budget(), MIN_INFLIGHT_BYTES);

            // Cold start immediately pipelines small batches up to pipeline_depth without +1/RTT ramp-up.
            let mut rounds = Vec::new();
            for i in 0..8 {
                assert!(capacity.can_dispatch(i, i as u64 * 1024));
                let round = capacity.claim(&seat, 1024).expect("within byte budget and hard cap");
                assert_eq!(round.overlapping, i > 0);
                rounds.push(round);
            }
            // Hard pipeline_depth cap bounds simultaneous groups even for tiny 1-byte groups.
            assert!(!capacity.can_dispatch(8, 8));
            assert!(capacity.claim(&seat, 1).is_none());

            tokio::time::advance(Duration::from_millis(10)).await;
            for round in &rounds {
                capacity.acknowledge(round, 1, Some(NonZeroUsize::MIN));
            }
            drop(rounds);
            let totals = capacity.try_totals().unwrap();
            assert_eq!((totals.groups, totals.overlapping_groups, totals.submits), (8, 7, 8));
            assert_eq!(capacity.estimate().unwrap().appends_per_second, 800);
        });
    }

    #[test]
    fn oversized_group_never_deadlocks_empty_seat_and_coalesces_arrivals_at_byte_budget() {
        let effects = DeterministicEffects::new(Seed(0), FaultPlan::empty()).unwrap();
        let clock = effects.effects().monotonic().clone();
        effects.block_on(async move {
            let capacity = AppendCapacity::new(NonZeroUsize::new(8).unwrap(), clock);
            let seat = Arc::new(PipelineOccupancy::default());
            assert_eq!(capacity.in_flight_byte_budget(), MIN_INFLIGHT_BYTES);

            // Exact byte limit stops overlap.
            let at_limit = capacity.claim(&seat, MIN_INFLIGHT_BYTES).unwrap();
            assert!(!capacity.can_dispatch(1, MIN_INFLIGHT_BYTES));
            assert!(capacity.claim(&seat, 1).is_none());
            drop(at_limit);

            // Single oversized group (> byte_budget) dispatches immediately on empty seat.
            assert!(capacity.can_dispatch(0, 0));
            let oversized = capacity.claim(&seat, 512 << 10).expect("empty seat never starves");
            assert!(!capacity.can_dispatch(1, 512 << 10));
            assert!(capacity.claim(&seat, 1).is_none());
            drop(oversized);

            // Below byte budget admits an overlapping group, then stops once occupied bytes reach the budget.
            let first = capacity.claim(&seat, MIN_INFLIGHT_BYTES - 1).unwrap();
            assert!(capacity.can_dispatch(1, MIN_INFLIGHT_BYTES - 1));
            let second = capacity.claim(&seat, 1024).unwrap();
            assert!(second.overlapping);
            assert!(!capacity.can_dispatch(2, MIN_INFLIGHT_BYTES - 1 + 1024));
            assert!(capacity.claim(&seat, 1).is_none());
            drop((first, second));
        });
    }

    #[test]
    fn append_capacity_smooths_round_times_and_expires_samples_by_completion_second() {
        let effects = DeterministicEffects::new(Seed(0), FaultPlan::empty()).unwrap();
        let clock = effects.effects().monotonic().clone();
        let occupancy = Arc::new(PipelineOccupancy::default());
        effects.block_on(async move {
            let capacity = AppendCapacity::new(NonZeroUsize::MIN, clock);
            capacity.acknowledge(&capacity.claim(&occupancy, 1024).unwrap(), 1, NonZeroUsize::new(9));
            assert_eq!(capacity.estimate(), None);
            let round = capacity.claim(&occupancy, 1024).unwrap();
            tokio::time::advance(Duration::from_millis(100)).await;
            capacity.acknowledge(&round, 1, NonZeroUsize::new(2));
            drop(round);
            assert_eq!(capacity.estimate().unwrap(), Estimate {
                appends_per_second: 10,
                valid_for: Duration::from_millis(59_900),
                grouping: Some(Grouping { submits_per_batch_milli: 2_000, valid_for: Duration::from_millis(59_900) }),
            });

            tokio::time::advance(Duration::from_millis(900)).await;
            let round = capacity.claim(&occupancy, 1024).unwrap();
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
            let round = capacity.claim(&occupancy, 1024).unwrap();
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

    #[tokio::test]
    async fn ready_registers_waiter_before_checking_occupancy_so_drop_wakeup_is_never_lost() {
        use std::future::Future;
        use std::task::Poll;

        let clock = rtdb_effects::system::monotonic();
        let capacity = Arc::new(AppendCapacity::new(NonZeroUsize::MIN, clock));
        let occupancy = Arc::new(PipelineOccupancy::default());

        let round = capacity.claim(&occupancy, 1024).expect("depth 1 slot");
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
            let round = capacity.claim(&occupancy, 1024).expect("slot free");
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

    #[test]
    fn byte_budget_grows_to_bdp_halves_once_per_generation_on_congestion_or_unknown_and_respects_floor() {
        let effects = DeterministicEffects::new(Seed(0), FaultPlan::empty()).unwrap();
        let clock = effects.effects().monotonic().clone();
        let capacity = AppendCapacity::new(NonZeroUsize::new(8).unwrap(), clock.clone());
        let seat = Arc::new(PipelineOccupancy::default());
        effects.block_on(async move {
            // 512 KiB in 10ms => ~51.2 MiB/s => BDP = 512 KiB => budget = 640 KiB.
            let large = capacity.claim(&seat, 512 << 10).expect("empty seat admits oversized group");
            assert!(!capacity.can_dispatch(1, 512 << 10));
            clock.sleep(Duration::from_millis(10)).await;
            capacity.acknowledge(&large, 1, NonZeroUsize::new(32));
            drop(large);
            let grown = capacity.in_flight_byte_budget();
            assert_eq!(grown, 640 << 10);
            // Mean group size 512 KiB, budget 640 KiB => concurrency ceil(640/512) = 2 => 200 appends/s at 10ms.
            assert_eq!(capacity.estimate().unwrap().appends_per_second, 200);

            // Two 512 KiB groups now overlap cleanly; third blocks at 1024 KiB >= 640 KiB.
            let a = capacity.claim(&seat, 512 << 10).unwrap();
            assert!(capacity.can_dispatch(1, 512 << 10));
            let b = capacity.claim(&seat, 512 << 10).unwrap();
            assert!(!capacity.can_dispatch(2, 1024 << 10));
            assert!(capacity.claim(&seat, 4 << 10).is_none());

            // Both complete in 10ms => 1024 KiB delivered in 10ms => 102.4 MiB/s => BDP = 1024 KiB => budget = 1280 KiB.
            clock.sleep(Duration::from_millis(10)).await;
            capacity.acknowledge(&a, 1, NonZeroUsize::new(32));
            capacity.acknowledge(&b, 1, NonZeroUsize::new(32));
            drop((a, b));
            assert_eq!(capacity.in_flight_byte_budget(), 1280 << 10);

            // Congestion (>= 2 * base_rtt = 20ms) halves budget ONCE across the whole congested generation.
            let c1 = capacity.claim(&seat, 512 << 10).unwrap();
            let c2 = capacity.claim(&seat, 512 << 10).unwrap();
            clock.sleep(Duration::from_millis(25)).await;
            capacity.acknowledge(&c1, 1, NonZeroUsize::new(32));
            assert_eq!(capacity.in_flight_byte_budget(), 640 << 10);
            // Second round from the same superseded generation must not halve again, even on unknown().
            capacity.unknown(&c2);
            assert_eq!(capacity.in_flight_byte_budget(), 640 << 10);
            drop((c1, c2));

            // Unknown on a fresh generation halves once, floored at MIN_INFLIGHT_BYTES.
            let u1 = capacity.claim(&seat, 512 << 10).unwrap();
            let u2 = capacity.claim(&seat, 512 << 10).unwrap();
            capacity.unknown(&u1);
            assert_eq!(capacity.in_flight_byte_budget(), 320 << 10);
            capacity.unknown(&u2);
            assert_eq!(capacity.in_flight_byte_budget(), 320 << 10);
            drop((u1, u2));

            let u3 = capacity.claim(&seat, 512 << 10).unwrap();
            capacity.unknown(&u3);
            assert_eq!(capacity.in_flight_byte_budget(), MIN_INFLIGHT_BYTES);
            drop(u3);
        });
    }

    #[test]
    fn finite_bdp_knee_holds_steady_in_deadband_and_probe_rtt_refreshes_baseline() {
        let effects = DeterministicEffects::new(Seed(0), FaultPlan::empty()).unwrap();
        let clock = effects.effects().monotonic().clone();
        let capacity = AppendCapacity::new(NonZeroUsize::new(16).unwrap(), clock.clone());
        let seat = Arc::new(PipelineOccupancy::default());
        effects.block_on(async move {
            // Bandwidth ceiling = 100 MiB/s, unloaded RTT = 10ms => real BDP = 1 MiB.
            // With 256 KiB groups, RTT(bytes) = max(10ms, bytes / 100 MiB/s).
            let group_bytes: u64 = 256 << 10;
            let mut steady_budget = 0;
            for _ in 0..16 {
                let mut rounds = Vec::new();
                while let Some(round) = capacity.claim(&seat, group_bytes) {
                    rounds.push(round);
                }
                let in_flight = rounds.len() as u64 * group_bytes;
                let service_us = (in_flight * 1_000_000) / (100 << 20);
                let rtt = Duration::from_micros(service_us.max(10_000));
                clock.sleep(rtt).await;
                for round in rounds {
                    capacity.acknowledge(&round, 1, NonZeroUsize::new(8));
                    drop(round);
                }
                steady_budget = capacity.in_flight_byte_budget();
            }
            // Must grow past 1 MiB BDP and settle in the deadband without ratcheting to the ceiling.
            assert!(steady_budget >= (1024 << 10), "expected budget >= 1 MiB, got {steady_budget}");
            assert!(steady_budget <= (2048 << 10), "expected budget bounded near 1.5x BDP, got {steady_budget}");

            // After BASE_RTT_WINDOW without a new minimum, ProbeRTT drains to 1 group, measures fresh RTT, and restores BDP.
            clock.sleep(BASE_RTT_WINDOW).await;
            let mut stale = Vec::new();
            while let Some(round) = capacity.claim(&seat, group_bytes) {
                stale.push(round);
            }
            assert!(stale.len() >= 2);
            let stale_in_flight = stale.len() as u64 * group_bytes;
            let stale_rtt = Duration::from_micros(((stale_in_flight * 1_000_000) / (100 << 20)).max(16_000));
            clock.sleep(stale_rtt).await;
            capacity.acknowledge(&stale[0], 1, NonZeroUsize::new(8));
            assert!(capacity.state.lock().probing_rtt, "stale baseline must enter ProbeRTT");
            assert!(!capacity.can_dispatch(1, 1), "ProbeRTT must allow only a single unloaded group");
            // Superseded rounds from prior generation still update delivered_bytes/max_bw but must not end ProbeRTT.
            for round in &stale[1..] {
                capacity.acknowledge(round, 1, NonZeroUsize::new(8));
                assert!(capacity.state.lock().probing_rtt);
            }
            drop(stale);

            // Single unloaded probe group at new permanent 20ms RTT updates base_rtt and recomputes BDP budget.
            let probe = capacity.claim(&seat, 4 << 10).unwrap();
            assert!(!capacity.can_dispatch(1, 4 << 10));
            assert!(capacity.claim(&seat, 4 << 10).is_none());
            clock.sleep(Duration::from_millis(20)).await;
            capacity.acknowledge(&probe, 1, NonZeroUsize::new(1));
            drop(probe);
            assert!(!capacity.state.lock().probing_rtt, "ProbeRTT must exit after unloaded sample");
            assert_eq!(capacity.state.lock().base_rtt.as_ref().unwrap().rtt, Duration::from_millis(20));
            // Restored BDP budget uses retained max_bw (~100 MiB/s) * fresh 20ms base_rtt * 5/4 (~2.5 MiB).
            assert!(capacity.in_flight_byte_budget() >= (2048 << 10));
            assert!(capacity.can_dispatch(1, 4 << 10));

            // Unknown during ProbeRTT exits probing cleanly and halves byte_budget.
            clock.sleep(BASE_RTT_WINDOW).await;
            let trigger = capacity.claim(&seat, group_bytes).unwrap();
            clock.sleep(Duration::from_millis(25)).await;
            capacity.acknowledge(&trigger, 1, NonZeroUsize::new(8));
            drop(trigger);
            assert!(capacity.state.lock().probing_rtt);
            let before_unknown = capacity.in_flight_byte_budget();
            let failed_probe = capacity.claim(&seat, 4 << 10).unwrap();
            capacity.unknown(&failed_probe);
            drop(failed_probe);
            assert!(!capacity.state.lock().probing_rtt);
            assert_eq!(capacity.in_flight_byte_budget(), (before_unknown / 2).max(MIN_INFLIGHT_BYTES));
        });
    }
}
