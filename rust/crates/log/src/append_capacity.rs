//! A node's in-memory estimate of the append capacity of one writer in its pool.
//!
//! [`pacing`] decides what a seat may have in flight, and [`samples`] what the acknowledged groups show. This file holds
//! the locks, the clock and the wakeups.

use std::{
    num::NonZeroUsize,
    sync::Arc,
    time::Duration,
};

use parking_lot::Mutex;
use bijection_effects::{Monotonic, Tick};
use rtdb_effects::recent_counts::{ObservedCounts, RecentCounts};
use tokio::sync::Notify;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pacing;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod samples;

pub use pacing::MIN_INFLIGHT_BYTES;
use crate::append_capacity_step::{duration_parts, duration_seconds, pacing_time};
use pacing::{Claim, Occupied, Pace};
use samples::{Shown, ShownGrouping, Totals, Window};

pub const DEFAULT_BURST_CAPACITY: NonZeroUsize = NonZeroUsize::new(64).unwrap();
pub const SUBMITS_PER_BATCH_SCALE: u64 = 1_000;

fn reported_duration(nanos: u64) -> Duration {
    let (seconds, fraction) = duration_parts(nanos);
    Duration::new(seconds, fraction)
}

/// A batch from RTDB's writer queue has exactly one record per staged submit, even after a log-limit split.
#[derive(Clone, Copy)]
pub enum AppendKind {
    Submits,
    Other,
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

impl AppendTotals {
    fn of(totals: Totals) -> Self {
        Self {
            groups: totals.groups,
            overlapping_groups: totals.overlapping_groups,
            submit_groups: totals.submit_groups,
            submits: totals.submits,
            elapsed: reported_duration(totals.elapsed),
        }
    }
}

struct CapacityState {
    totals: Totals,
    pace: Pace,
    window: Window,
    demand: RecentCounts<u128>,
}

/// A seat's occupancy. The permit held by each pending send releases its slot and bytes on completion or drop.
#[derive(Default)]
pub(crate) struct PipelineOccupancy {
    counts: Mutex<Occupied>,
    released: Notify,
}

pub(crate) struct Round {
    occupancy: Arc<PipelineOccupancy>,
    claim: Claim,
}

impl Drop for Round {
    fn drop(&mut self) {
        self.occupancy.counts.lock().release(&self.claim);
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

impl Estimate {
    fn of(shown: Shown) -> Self {
        Self {
            appends_per_second: shown.appends_per_second,
            valid_for: reported_duration(shown.valid_for),
            grouping: shown.grouping.map(Grouping::of),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Grouping {
    /// Mean submits per physical Logkeeper batch, rounded down in thousandths.
    pub submits_per_batch_milli: u64,
    /// Time until the newest sampled submit batch's bucket leaves the window.
    pub valid_for: Duration,
}

impl Grouping {
    fn of(shown: ShownGrouping) -> Self {
        Self { submits_per_batch_milli: shown.submits_per_batch_milli, valid_for: reported_duration(shown.valid_for) }
    }
}

impl AppendCapacity {
    pub fn new(cap: NonZeroUsize, clock: Arc<dyn Monotonic>) -> Self {
        let state = CapacityState {
            totals: Totals::default(),
            pace: Pace::new(cap.get(), crate::segment_log::APPEND_BYTES),
            window: Window::empty(),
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

    /// The nanoseconds since this capacity was made.
    fn now(&self) -> u64 {
        let elapsed = self.clock.now() - self.origin;
        pacing_time(elapsed.as_secs(), elapsed.subsec_nanos())
    }

    /// Current per-seat in-flight byte budget, initialized to [`MIN_INFLIGHT_BYTES`] and adapted by BDP.
    pub fn in_flight_byte_budget(&self) -> u64 { self.state.lock().pace.budget }

    /// Whether another group may dispatch behind `in_flight_groups` carrying `in_flight_bytes`.
    /// An empty seat always admits one group regardless of size.
    pub fn can_dispatch(&self, in_flight_groups: usize, in_flight_bytes: u64) -> bool {
        self.state.lock().pace.admits(in_flight_groups, in_flight_bytes)
    }

    pub(crate) fn has_room(&self, occupancy: &PipelineOccupancy) -> bool {
        let state = self.state.lock();
        let counts = occupancy.counts.lock();
        state.pace.admits(counts.groups, counts.bytes)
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
        let claim = occupancy.counts.lock().claim(&state.pace, bytes, self.now())?;
        Some(Round { occupancy: Arc::clone(occupancy), claim })
    }

    pub(crate) fn unknown(&self, round: &Round) { self.state.lock().pace.unknown(&round.claim); }

    pub(crate) fn acknowledge(&self, round: &Round, database: u128, submits: Option<usize>) {
        let mut state = self.state.lock();
        let now = self.now();
        let elapsed = round.claim.elapsed(now);
        state.demand.record(duration_seconds(now), database, 1);
        state.totals.add(round.claim.overlapping, elapsed, submits);
        state.window.record(now, round.claim.bytes, elapsed, submits);
        state.pace.acknowledge(&round.claim, elapsed, now);
    }

    /// Skip a busy sample instead of contending with admission or feedback on the metrics path.
    pub fn try_totals(&self) -> Option<AppendTotals> {
        self.state.try_lock().map(|state| AppendTotals::of(state.totals))
    }

    pub fn demand(&self) -> ObservedCounts<u128> { self.state.lock().demand.observe(duration_seconds(self.now())) }

    /// Per-seat batch capacity and mean grouping from the current and previous 59 completion-second buckets.
    pub fn estimate(&self) -> Option<Estimate> {
        let state = self.state.lock();
        state.window.estimate(self.now(), state.pace.budget, state.pace.cap).map(Estimate::of)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    #[test]
    fn one_failed_generation_backs_off_once_even_across_wrap() {
        let mut pace = Pace::new(8, 1 << 20);
        pace.generation = u64::MAX;
        pace.budget = 5 * MIN_INFLIGHT_BYTES + 1;
        let mut occupied = Occupied::default();
        let claim = occupied.claim(&pace, 32, 1).unwrap();
        pace.unknown(&claim);
        assert_eq!((pace.generation, pace.budget), (0, 5 * MIN_INFLIGHT_BYTES / 2));
        pace.unknown(&claim);
        assert_eq!((pace.generation, pace.budget), (0, 5 * MIN_INFLIGHT_BYTES / 2));
    }

    #[test]
    fn reported_time_round_trips_even_at_the_last_tick() {
        for nanos in [0, 1, 999_999_999, 1_000_000_000, u64::MAX - 1, u64::MAX] {
            let shown = reported_duration(nanos);
            assert_eq!(shown, Duration::from_nanos(nanos));
            assert_eq!(pacing_time(shown.as_secs(), shown.subsec_nanos()), nanos);
        }
        let beyond = Duration::from_nanos(u64::MAX) + Duration::from_nanos(1);
        assert_eq!(pacing_time(beyond.as_secs(), beyond.subsec_nanos()), u64::MAX);
        assert_eq!(pacing_time(u64::MAX, 999_999_999), u64::MAX);
    }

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
                assert_eq!(round.claim.overlapping, i > 0);
                rounds.push(round);
            }
            // Hard pipeline_depth cap bounds simultaneous groups even for tiny 1-byte groups.
            assert!(!capacity.can_dispatch(8, 8));
            assert!(capacity.claim(&seat, 1).is_none());

            tokio::time::advance(Duration::from_millis(10)).await;
            for round in &rounds {
                capacity.acknowledge(round, 1, Some(1));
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
            assert!(second.claim.overlapping);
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
            capacity.acknowledge(&capacity.claim(&occupancy, 1024).unwrap(), 1, Some(9));
            assert_eq!(capacity.estimate(), None);
            let round = capacity.claim(&occupancy, 1024).unwrap();
            tokio::time::advance(Duration::from_millis(100)).await;
            capacity.acknowledge(&round, 1, Some(2));
            drop(round);
            assert_eq!(capacity.estimate().unwrap(), Estimate {
                appends_per_second: 10,
                valid_for: Duration::from_millis(59_900),
                grouping: Some(Grouping { submits_per_batch_milli: 2_000, valid_for: Duration::from_millis(59_900) }),
            });

            tokio::time::advance(Duration::from_millis(900)).await;
            let round = capacity.claim(&occupancy, 1024).unwrap();
            tokio::time::advance(Duration::from_millis(300)).await;
            capacity.acknowledge(&round, 2, Some(5));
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
        let seat = Arc::new(PipelineOccupancy::default());
        effects.block_on(async move {
            // Built inside: outside of the runtime the clock reads the host's time, not the paused one.
            let capacity = AppendCapacity::new(NonZeroUsize::new(8).unwrap(), clock.clone());
            // 512 KiB in 10ms => ~51.2 MiB/s => BDP = 512 KiB => budget = 640 KiB.
            let large = capacity.claim(&seat, 512 << 10).expect("empty seat admits oversized group");
            assert!(!capacity.can_dispatch(1, 512 << 10));
            clock.sleep(Duration::from_millis(10)).await;
            capacity.acknowledge(&large, 1, Some(32));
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
            capacity.acknowledge(&a, 1, Some(32));
            capacity.acknowledge(&b, 1, Some(32));
            drop((a, b));
            assert_eq!(capacity.in_flight_byte_budget(), 1280 << 10);

            // Congestion (>= 2 * base_rtt = 20ms) halves budget ONCE across the whole congested generation.
            let c1 = capacity.claim(&seat, 512 << 10).unwrap();
            let c2 = capacity.claim(&seat, 512 << 10).unwrap();
            clock.sleep(Duration::from_millis(25)).await;
            capacity.acknowledge(&c1, 1, Some(32));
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
        let seat = Arc::new(PipelineOccupancy::default());
        effects.block_on(async move {
            let capacity = AppendCapacity::new(NonZeroUsize::new(16).unwrap(), clock.clone());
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
                    capacity.acknowledge(&round, 1, Some(8));
                    drop(round);
                }
                steady_budget = capacity.in_flight_byte_budget();
            }
            // Must grow past 1 MiB BDP and settle in the deadband without ratcheting to the ceiling.
            assert!(steady_budget >= (1024 << 10), "expected budget >= 1 MiB, got {steady_budget}");
            assert!(steady_budget <= (2048 << 10), "expected budget bounded near 1.5x BDP, got {steady_budget}");

            // After ten seconds without a new minimum, ProbeRTT drains to 1 group, measures fresh RTT, and restores BDP.
            clock.sleep(Duration::from_secs(10)).await;
            let mut stale = Vec::new();
            while let Some(round) = capacity.claim(&seat, group_bytes) {
                stale.push(round);
            }
            assert!(stale.len() >= 2);
            let stale_in_flight = stale.len() as u64 * group_bytes;
            let stale_rtt = Duration::from_micros(((stale_in_flight * 1_000_000) / (100 << 20)).max(16_000));
            clock.sleep(stale_rtt).await;
            capacity.acknowledge(&stale[0], 1, Some(8));
            assert!(capacity.state.lock().pace.probing, "stale baseline must enter ProbeRTT");
            assert!(!capacity.can_dispatch(1, 1), "ProbeRTT must allow only a single unloaded group");
            // Superseded rounds from prior generation still update delivered_bytes/max_bw but must not end ProbeRTT.
            for round in &stale[1..] {
                capacity.acknowledge(round, 1, Some(8));
                assert!(capacity.state.lock().pace.probing);
            }
            drop(stale);

            // Single unloaded probe group at new permanent 20ms RTT updates base_rtt and recomputes BDP budget.
            let probe = capacity.claim(&seat, 4 << 10).unwrap();
            assert!(!capacity.can_dispatch(1, 4 << 10));
            assert!(capacity.claim(&seat, 4 << 10).is_none());
            clock.sleep(Duration::from_millis(20)).await;
            capacity.acknowledge(&probe, 1, Some(1));
            drop(probe);
            assert!(!capacity.state.lock().pace.probing, "ProbeRTT must exit after unloaded sample");
            assert_eq!(capacity.state.lock().pace.base.unwrap().rtt, 20_000_000);
            // Restored BDP budget uses retained max_bw (~100 MiB/s) * fresh 20ms base_rtt * 5/4 (~2.5 MiB).
            assert!(capacity.in_flight_byte_budget() >= (2048 << 10));
            assert!(capacity.can_dispatch(1, 4 << 10));

            // Unknown during ProbeRTT exits probing cleanly and halves byte_budget.
            clock.sleep(Duration::from_secs(10)).await;
            let trigger = capacity.claim(&seat, group_bytes).unwrap();
            clock.sleep(Duration::from_millis(25)).await;
            capacity.acknowledge(&trigger, 1, Some(8));
            drop(trigger);
            assert!(capacity.state.lock().pace.probing);
            let before_unknown = capacity.in_flight_byte_budget();
            let failed_probe = capacity.claim(&seat, 4 << 10).unwrap();
            capacity.unknown(&failed_probe);
            drop(failed_probe);
            assert!(!capacity.state.lock().pace.probing);
            assert_eq!(capacity.in_flight_byte_budget(), (before_unknown / 2).max(MIN_INFLIGHT_BYTES));
        });
    }
}
