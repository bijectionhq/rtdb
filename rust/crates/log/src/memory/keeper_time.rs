//! The elapsed time that a simulated keeper counts beside a wall clock that a test sets.

use std::sync::Arc;

use logkeeper_contract::effects::{Monotonic, Tick, WallClock};

/// How much timer time one reading counts beyond the wall clock, in µs. It is more than twice the quiet period of a test cell.
const STEP: u64 = 400_000;

/// How far the count may lead the wall clock since the keeper last signed, in µs. A keeper refuses to sign from about one second
/// (twice its bound on a slow clock), so a keeper that signs in time never refuses a clock that a test holds still.
const LEAD: u64 = 2 * STEP;

/// Where a keeper reads the time that has passed.
pub(super) enum KeeperTime {
    /// The timers and the wall clock run on one virtual clock.
    Virtual,
    /// The test sets the wall clock. The elapsed time follows it, and timers add no more than [`LEAD`] to it.
    Set,
}

/// One keeper's count of elapsed time. It moves with the wall clock that the test sets. Timer time counts too, so that a writer
/// falls silent while a test waits, but only within what Logkeeper takes for a slow wall clock. How long a test really runs, or how
/// far the timers of a paused runtime jump, decides nothing.
#[derive(Clone)]
pub(super) struct Elapsed {
    timer: Tick,
    wall: i64,
    counted: u64,
    lead: u64,
}

impl Elapsed {
    pub(super) fn starting(monotonic: &Arc<dyn Monotonic>, wall: &Arc<dyn WallClock>) -> Self {
        Self { timer: monotonic.now(), wall: wall.now().as_micros(), counted: 0, lead: 0 }
    }

    /// The same count on other clocks that stand at the same instant.
    pub(super) fn on(&self, monotonic: &Arc<dyn Monotonic>, wall: &Arc<dyn WallClock>) -> Self {
        Self { timer: monotonic.now(), wall: wall.now().as_micros(), ..self.clone() }
    }

    /// Milliseconds since the keeper's media were made.
    pub(super) fn read(&mut self, monotonic: &Arc<dyn Monotonic>, wall: &Arc<dyn WallClock>) -> u64 {
        let (timer, wall) = (monotonic.now(), wall.now().as_micros());
        let waited = u64::try_from(timer.saturating_duration_since(self.timer).as_micros()).unwrap_or(u64::MAX);
        let moved = u64::try_from(wall.saturating_sub(self.wall)).unwrap_or(0);
        let beyond = waited.saturating_sub(moved).min(STEP).min(LEAD - self.lead);
        self.counted = self.counted.saturating_add(moved).saturating_add(beyond);
        self.lead += beyond;
        (self.timer, self.wall) = (timer, wall);
        self.counted / 1_000
    }

    /// Whether the keeper has to sign before its count may lead further.
    pub(super) fn needs_signature(&self) -> bool { self.lead >= STEP }

    pub(super) fn signed(&mut self) { self.lead = 0; }
}

#[cfg(test)]
mod tests {
    use std::{sync::atomic::{AtomicI64, Ordering}, time::Duration};

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn the_count_follows_the_wall_and_leads_it_by_no_more_than_a_slow_clock() {
        let micros = Arc::new(AtomicI64::new(10));
        let wall = rtdb_effects::manual::SharedWall::over(Arc::clone(&micros));
        let monotonic = rtdb_effects::system::monotonic();
        let mut elapsed = Elapsed::starting(&monotonic, &wall);
        assert_eq!(elapsed.read(&monotonic, &wall), 0);

        micros.fetch_add(60_000_000, Ordering::SeqCst);
        assert_eq!(elapsed.read(&monotonic, &wall), 60_000, "a set clock takes the elapsed time with it");
        assert!(!elapsed.needs_signature());

        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(elapsed.read(&monotonic, &wall), 60_200, "a writer falls silent while a test waits");

        for _ in 0..5 {
            tokio::time::sleep(Duration::from_secs(3_600)).await;
            elapsed.read(&monotonic, &wall);
        }
        assert_eq!(elapsed.read(&monotonic, &wall), 60_800, "a long wait never outruns the wall");
        assert!(elapsed.needs_signature());

        elapsed.signed();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(elapsed.read(&monotonic, &wall), 61_200);
    }
}
