//! RTDB's assembly of the shared runtime port (`bijection_effects`: `Monotonic`, `WallClock`,
//! `Entropy`, `Tick`, `WallTime`, offload, owned tasks and ordered joins): the root-assembled [`Effects`] bundle, the
//! thread CPU meter (`CpuMeter`, `system::ThreadCpu`), the production bundle (`system::effects`, over
//! `bijection_effects::Host`), and the sole paused-runtime builder (`deterministic::DeterministicEffects`).
//! `cancel` drops a future at each of its awaits, for the tests of what a caller that leaves leaves behind.
//! `act` carries what the runner of a long act asks of it.
//! `actor` owns the loop of an Active Object over a pure core.
//! [`plan`] is `rtdb-run-plan`, the loop of a decision that needs answers from I/O.
//! `task` starts every task of a library.
//! Enable `host` for the runtime, ambient entropy, thread meter and task drivers.
//! This crate defines no clock, timer or randomness port of its own.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg(any(test, feature = "host"))]
pub mod act;
#[cfg(any(test, feature = "host"))]
pub mod actor;
#[cfg(any(test, feature = "deterministic"))]
pub mod cancel;
pub mod certificate;
#[cfg(any(test, feature = "host"))]
pub mod core_dumps;
pub mod cpu;
pub mod deterministic;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod deterministic_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod effects_step;
pub mod entropy;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_step;
pub mod manual;
pub mod panics;
pub mod recent_counts;
#[cfg(any(test, feature = "host"))]
pub mod system;
#[cfg(any(test, feature = "host"))]
pub mod task;
pub mod errors;

use std::{sync::Arc, time::Duration};

use bijection_effects::{Entropy, Monotonic, Tick, WallClock, WallTime};

pub use cpu::CpuMeter;
pub use rtdb_run_plan as plan;

/// Root-assembled bundle of the runtime port's parts.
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
        bijection_effects::deadline_tick(self.wall.as_ref(), self.monotonic.as_ref(), deadline)
    }
}

/// Both clocks of one port, read when something bounded in time was asked for or taken. The tick stops while the host is
/// suspended, so a lease, a freshness window or a cutoff that ends an authority is measured from here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeldSince {
    tick: Tick,
    counted: Option<Duration>,
}

impl HeldSince {
    pub fn now(clock: &(impl Monotonic + ?Sized)) -> Self {
        // The count is read second here and first below, so without a suspend it never passes the ticks.
        let tick = clock.now();
        Self { tick, counted: clock.through_suspend() }
    }

    pub fn tick(&self) -> Tick { self.tick }

    /// The port's suspend count beside that tick, `None` on a port that keeps none.
    pub fn counted(&self) -> Option<Duration> { self.counted }

    /// How long ago this was on `clock`, the port it was read from: the longest there is once a suspend count that was
    /// there is lost or runs back ([`held_for`]).
    pub fn elapsed(&self, clock: &(impl Monotonic + ?Sized)) -> Duration {
        let counted = clock.through_suspend();
        held_for(clock.now().saturating_duration_since(self.tick), self.counted, counted)
    }

    /// The tick `window` from here ends at, less what the host was suspended for since. `None` once it has passed. A
    /// suspend after this call is not in the tick, so every use asks again.
    pub fn until(&self, window: Duration, clock: &(impl Monotonic + ?Sized)) -> Option<Tick> {
        let counted = clock.through_suspend();
        let now = clock.now();
        let ticks = now.saturating_duration_since(self.tick);
        let suspended = held_for(ticks, self.counted, counted).saturating_sub(ticks);
        let until = self.tick.saturating_add(window.saturating_sub(suspended));
        (now < until).then_some(until)
    }
}

/// How long a holder has held something since it read its two clocks: the larger of the scheduling `ticks` since then,
/// which stop during a host suspend, and the time between the suspend counts `counted_from` and `counted`.
/// A missing or reversed count bounds nothing, so
/// the holder has held it for the longest time there is.
pub fn held_for(ticks: Duration, counted_from: Option<Duration>, counted: Option<Duration>) -> Duration {
    let parts = |span: Duration| (span.as_secs(), span.subsec_nanos());
    let count = |counted: Option<Duration>| held_step::count_nanoseconds(counted.map(parts));
    held_step::held_span(held_step::nanoseconds(parts(ticks)), count(counted_from), count(counted))
        .map_or(Duration::MAX, Duration::from_nanos)
}

/// Why a joined task gave no answer. Tokio's own text for a [`tokio::task::JoinError`] quotes the panic, which can quote a
/// row, a key or a statement, so a refusal or a log line takes this text and never that one. The panic hook prints where
/// the panic happened.
#[cfg(any(test, feature = "host"))]
pub fn task_stopped(error: &tokio::task::JoinError) -> &'static str {
    effects_step::stop_message(error.is_panic())
}

/// Yields the current async task to the executor once.
#[cfg(any(test, feature = "host"))]
pub async fn yield_now() {
    tokio::task::yield_now().await;
}

/// Cooperates with the Tokio runtime task budget in CPU-bound async loops.
#[cfg(any(test, feature = "host"))]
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

    use bijection_effects::{Skew, Skewed};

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
    fn a_stopped_task_is_told_without_the_text_of_its_panic() {
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let row = String::from("alice@example.com");
        let panicked = runtime.block_on(runtime.spawn(async move { std::panic::panic_any(row) })).unwrap_err();
        assert!(panicked.to_string().contains("alice@example.com"), "tokio's text quotes the panic: {panicked}");
        assert_eq!(task_stopped(&panicked), "The task panicked");
        let waiting = runtime.spawn(std::future::pending::<()>());
        waiting.abort();
        assert_eq!(task_stopped(&runtime.block_on(waiting).unwrap_err()), "The task was cancelled");
    }

    #[test]
    fn a_suspend_counts_against_a_holder_whose_ticks_stopped() {
        let second = Duration::from_secs(1);
        assert_eq!(held_for(second, Some(second), Some(60 * second)), 59 * second);
        assert_eq!(held_for(3 * second, Some(second), Some(2 * second)), 3 * second);
        assert_eq!(held_for(second, None, Some(60 * second)), Duration::MAX);
        assert_eq!(held_for(second, Some(2 * second), Some(second)), Duration::MAX, "a reversed count bounds nothing");
        assert_eq!(held_for(second, Some(second), None), Duration::MAX, "a lost count bounds nothing");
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
