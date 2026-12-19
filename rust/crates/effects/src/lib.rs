//! Passive host-effect ports (`Monotonic`, `WallClock`, `Entropy`, `CpuMeter`), constant keeper-clock skew
//! (`Skew`, `Skewed`), the production effects (`system::SystemEffects`), and the sole paused-runtime builder
//! (`deterministic::DeterministicEffects`).

pub mod buggify;
pub mod cpu;
pub mod deterministic;
pub mod entropy;
pub mod manual;
pub mod monotonic;
pub mod recent_counts;
pub mod system;
pub mod wall;
pub mod errors;

use std::sync::Arc;

pub use cpu::CpuMeter;
pub use entropy::Entropy;
pub use monotonic::{Monotonic, Pause, Tick, within_true_span};
pub use wall::{Skew, Skewed, WallClock, WallTime};

/// Root-assembled bundle of passive host effects.
/// Seen only by roots (`rtdb-host`), `DeterministicEffects`, and assemblers; library constructors take only the
/// individual ports they use.
#[derive(Clone)]
pub struct Effects {
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    entropy: Arc<dyn Entropy>,
    cpu: Option<Arc<dyn CpuMeter>>,
}

impl Effects {
    pub fn new(
        monotonic: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
        entropy: Arc<dyn Entropy>,
        cpu: Option<Arc<dyn CpuMeter>>,
    ) -> Self {
        Self {
            monotonic,
            wall,
            entropy,
            cpu,
        }
    }

    pub fn monotonic(&self) -> &Arc<dyn Monotonic> {
        &self.monotonic
    }

    pub fn wall(&self) -> &Arc<dyn WallClock> {
        &self.wall
    }

    pub fn entropy(&self) -> &Arc<dyn Entropy> {
        &self.entropy
    }

    pub fn cpu(&self) -> Option<&Arc<dyn CpuMeter>> {
        self.cpu.as_ref()
    }

    /// Converts a civil wall deadline into a monotonic [`Tick`] by reading both ports of this effects value.
    pub fn deadline_tick(&self, deadline: WallTime) -> Tick {
        deadline_tick(self.wall.as_ref(), self.monotonic.as_ref(), deadline)
    }
}

/// Converts a civil wall deadline into a monotonic [`Tick`] by reading both ports together.
/// A deadline at or before the current wall reading maps to the current tick.
pub fn deadline_tick(wall: &dyn WallClock, monotonic: &dyn Monotonic, deadline: WallTime) -> Tick {
    let now_wall = wall.now();
    let now_tick = monotonic.now();
    let remaining = deadline.saturating_duration_since(now_wall);
    now_tick.saturating_add(remaining)
}

/// Yields the current async task to the executor once.
pub async fn yield_now() {
    tokio::task::yield_now().await;
}

/// Cooperates with the Tokio runtime task budget in CPU-bound async loops.
pub async fn consume_budget() {
    tokio::task::consume_budget().await;
}

#[cfg(test)]
mod tests {
    use std::{
        num::NonZeroU32,
        sync::atomic::{AtomicI64, Ordering},
        time::{Duration, SystemTime, UNIX_EPOCH},
    };

    use crate::{
        deterministic::{DeterministicEffects, FaultPlan, Seed},
        *,
    };

    struct AtomicWall(AtomicI64);

    impl AtomicWall {
        fn new(micros: i64) -> Self {
            Self(AtomicI64::new(micros))
        }

        fn set(&self, micros: i64) {
            self.0.store(micros, Ordering::Relaxed);
        }
    }

    impl WallClock for AtomicWall {
        fn now(&self) -> WallTime {
            WallTime::from_micros(self.0.load(Ordering::Relaxed))
        }
    }

    #[test]
    fn a_span_counted_at_two_thirds_of_true_time_fits_the_true_span() {
        for true_span in [Duration::ZERO, Duration::from_nanos(2), Duration::from_millis(5), Duration::from_secs(30), Duration::MAX] {
            let counted = within_true_span(true_span);
            assert!(counted.as_nanos() * 3 <= true_span.as_nanos() * 2);
            assert!(true_span.as_nanos() * 2 - counted.as_nanos() * 3 < 6);
        }
    }

    #[test]
    fn skew_none_is_the_exact_identity_for_any_wall_reading() {
        let inner = AtomicWall::new(10_000_000);
        let skewed = Skewed::new(&inner, Skew::NONE);
        for micros in [i64::MIN, -1_234_567, 0, 10_000_000, 99_999_999, i64::MAX] {
            inner.set(micros);
            assert_eq!(skewed.now(), WallTime::from_micros(micros));
        }
    }

    #[test]
    fn skewed_wall_applies_anchored_offset_rate_floor_and_clamping() {
        let inner = AtomicWall::new(1_000_000);
        let skew = Skew {
            offset_micros: 500,
            rate_ppm: NonZeroU32::new(1_500_000).unwrap(),
        };
        let skewed = Skewed::new(&inner, skew);
        assert_eq!(skewed.anchor(), WallTime::from_micros(1_000_000));
        assert_eq!(skewed.now(), WallTime::from_micros(1_000_500));

        // +3 us elapsed * 1.5 = +4.5 us, floored to +4 us
        inner.set(1_000_003);
        assert_eq!(skewed.now(), WallTime::from_micros(1_000_504));

        // -3 us elapsed * 1.5 = -4.5 us, Euclidean floor is -5 us
        inner.set(999_997);
        assert_eq!(skewed.now(), WallTime::from_micros(1_000_495));

        // Clamping at extremes
        inner.set(i64::MAX);
        assert_eq!(skewed.now(), WallTime::MAX);
        inner.set(i64::MIN);
        assert_eq!(skewed.now(), WallTime::MIN);
    }

    #[test]
    fn wall_time_system_time_round_trip_and_negative_values() {
        let positive = WallTime::from_micros(1_700_000_000_123_456);
        let sys = positive.to_system_time().unwrap();
        assert_eq!(WallTime::from_system_time(sys), positive);

        let before_epoch = UNIX_EPOCH - Duration::from_micros(42);
        assert_eq!(WallTime::from_system_time(before_epoch), WallTime::from_micros(-42));
        let sub_micro_before_epoch = UNIX_EPOCH - Duration::from_nanos(1);
        assert_eq!(
            WallTime::from_system_time(sub_micro_before_epoch),
            WallTime::from_micros(-1)
        );
    }

    #[test]
    fn deterministic_effects_advances_wall_and_tick_coherently_without_cpu_meter() {
        let epoch = WallTime::from_secs(1_700_000_000).unwrap();
        let det = DeterministicEffects::with_epoch(Seed(42), epoch, FaultPlan::empty()).unwrap();
        let effects = det.effects();
        assert!(effects.cpu().is_none());

        det.block_on(async {
            let start_tick = effects.monotonic().now();
            let start_wall = effects.wall().now();
            assert_eq!(start_wall, epoch);

            let target_wall = start_wall.checked_add(Duration::from_secs(5)).unwrap();
            let deadline = effects.deadline_tick(target_wall);
            assert_eq!(deadline - start_tick, Duration::from_secs(5));

            effects.monotonic().sleep_until(deadline).await;

            assert_eq!(effects.monotonic().now() - start_tick, Duration::from_secs(5));
            assert_eq!(effects.wall().now(), target_wall);

            effects.monotonic().yield_now().await;
            effects.monotonic().cooperate().await;
            crate::yield_now().await;
            crate::consume_budget().await;
        });
    }

    #[test]
    fn deterministic_entropy_is_reproducible_for_the_same_seed() {
        let left = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let right = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        for _ in 0..8 {
            assert_eq!(
                left.effects().entropy().draw_u64().unwrap(),
                right.effects().entropy().draw_u64().unwrap()
            );
        }
        let mut a = [0u8; 19];
        let mut b = [0u8; 19];
        left.effects().entropy().fill_bytes(&mut a).unwrap();
        right.effects().entropy().fill_bytes(&mut b).unwrap();
        assert_eq!(a, b);
    }
}
