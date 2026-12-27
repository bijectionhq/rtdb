use std::time::Duration;

use bijection_effects::{Monotonic, Tick};
use rtdb_effects::HeldSince;
use rtdb_reclaim::plaintext_hold::{PlaintextPlace, owner_fits, within_micros};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod plaintext_hold_step;

/// When the owner of rows last read what an erase would have changed, and how long it may keep them without such a read.
///
/// The instant is the start of the read: an erase that ends later can be missing from its answer. The age counts the time
/// that the host was suspended. Lean `PlaintextPlaces.dated_copy_is_gone` bounds the rows of an owner that drops them once
/// this holds no more.
#[derive(Clone, Copy, Debug)]
pub(super) struct LastSeen {
    at: HeldSince,
    hold: Duration,
}

impl LastSeen {
    /// The longest that [`Self::over`] sleeps. A timer does not see a suspend, so it looks again this often, and an owner
    /// keeps its rows for at most this long after a wake that finds their hold over.
    pub const LOOK_EVERY: Duration = Duration::from_secs(5);

    pub fn new(at: HeldSince, hold: Duration, place: PlaintextPlace) -> Self {
        assert!(owner_fits(hold.as_nanos(), Self::LOOK_EVERY.as_nanos(), place),
            "a place keeps its rows no longer than its row of the table");
        Self { at, hold }
    }

    /// A read that began at `started` showed the owner every erase before it. An earlier read moves nothing.
    pub fn saw(&mut self, started: HeldSince) {
        let ticks = started.tick().cmp(&self.at.tick());
        let count = |at: HeldSince| at.counted().map(|counted| counted.as_nanos());
        if plaintext_hold_step::redates(ticks, count(started), count(self.at)) { self.at = started; }
    }

    /// Whether the last such read began less than `period` ago on `clock`, the port it was dated by.
    pub fn within(&self, period: Duration, clock: &(impl Monotonic + ?Sized)) -> bool {
        within_micros(self.at.elapsed(clock).as_micros(), period.as_micros())
    }

    pub fn holds(&self, clock: &(impl Monotonic + ?Sized)) -> bool {
        self.within(self.hold, clock)
    }

    /// The next instant at which an owner looks: the end of the hold if the host is not suspended before it.
    fn next_look(&self, now: Tick) -> Tick {
        let (end, look) = (self.at.tick().saturating_add(self.hold), now.saturating_add(Self::LOOK_EVERY));
        if plaintext_hold_step::looks_at_end(end.cmp(&look)) { end } else { look }
    }

    /// Waits until [`Self::holds`] says no.
    pub async fn over(self, clock: &(impl Monotonic + ?Sized)) {
        while self.holds(clock) {
            clock.sleep_until(self.next_look(clock.now())).await;
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use bijection_effects::Pause;
    use rtdb_reclaim::plaintext_hold::{LONGEST_PLAINTEXT_HOLD, fits, longest_hold_seconds};

    use super::*;

    /// A clock whose sleeps pass at once, and whose host is suspended for `suspended` seconds in the first of them.
    struct Clock { start: Tick, ran: AtomicU64, slept: AtomicU64, suspended: AtomicU64 }

    impl Clock {
        fn new() -> Self {
            let zero = || AtomicU64::new(0);
            Self { start: rtdb_effects::system::monotonic().now(), ran: zero(), slept: zero(), suspended: zero() }
        }

        /// The clock once the host ran for `ran` seconds and was suspended for `slept`.
        fn at(&self, ran: u64, slept: u64) -> &Self {
            self.ran.store(ran, Ordering::Relaxed);
            self.slept.store(slept, Ordering::Relaxed);
            self
        }
    }

    impl Monotonic for Clock {
        fn now(&self) -> Tick { self.start.saturating_add(Duration::from_secs(self.ran.load(Ordering::Relaxed))) }
        fn sleep_until(&self, deadline: Tick) -> Pause<'_> {
            let ran = deadline.saturating_duration_since(self.start).as_secs();
            self.ran.fetch_max(ran, Ordering::Relaxed);
            self.slept.fetch_add(self.suspended.swap(0, Ordering::Relaxed), Ordering::Relaxed);
            self.yield_now()
        }
        fn yield_now(&self) -> Pause<'_> { Box::pin(std::future::ready(())) }
        fn cooperate(&self) -> Pause<'_> { self.yield_now() }
        fn through_suspend(&self) -> Option<Duration> {
            Some(Duration::from_secs(self.ran.load(Ordering::Relaxed) + self.slept.load(Ordering::Relaxed)))
        }
    }

    #[test]
    fn saturation_never_renews_a_hold() {
        let cap = u128::from(u64::MAX);
        assert!(within_micros(cap - 1, cap + 1));
        assert!(!within_micros(cap, cap + 1));
        assert!(!within_micros(cap + 1, 900_000_000));
        assert!(!within_micros(u128::MAX, u128::MAX));
    }

    fn followed(clock: &Clock) -> LastSeen {
        LastSeen::new(HeldSince::now(clock), Duration::from_secs(600), PlaintextPlace::Follower)
    }

    #[test]
    fn rows_are_held_from_the_start_of_the_last_read_that_could_show_an_erase() {
        let clock = Clock::new();
        let mut seen = followed(&clock);
        assert!(seen.holds(clock.at(599, 0)) && !seen.holds(clock.at(600, 0)));
        seen.saw(HeldSince::now(clock.at(300, 0)));
        seen.saw(HeldSince::now(clock.at(200, 0)));
        assert!(seen.holds(clock.at(899, 0)) && !seen.holds(clock.at(900, 0)));
    }

    #[test]
    fn a_suspend_spends_the_hold_though_no_tick_passed() {
        let clock = Clock::new();
        let seen = followed(&clock);
        assert!(seen.holds(clock.at(1, 598)) && !seen.holds(clock.at(1, 599)));
        assert!(!seen.within(Duration::from_secs(60), clock.at(0, 60)));
    }

    #[tokio::test]
    async fn an_owner_that_wakes_from_a_suspend_looks_again_at_once() {
        let clock = Clock::new();
        followed(&clock).over(&clock).await;
        assert_eq!(clock.ran.load(Ordering::Relaxed), 600);
        let clock = Clock::new();
        clock.suspended.store(3600, Ordering::Relaxed);
        followed(&clock).over(&clock).await;
        assert_eq!(clock.ran.load(Ordering::Relaxed), LastSeen::LOOK_EVERY.as_secs());
    }

    #[test]
    fn the_wait_until_the_next_look_spends_the_remaining_hold() {
        let place = PlaintextPlace::Follower;
        let look = LastSeen::LOOK_EVERY.as_nanos();
        let hold = Duration::from_secs(longest_hold_seconds(place)).as_nanos() - look;
        assert!(owner_fits(hold, look, place));
        assert!(!owner_fits(hold + 1, look, place));
        assert!(!owner_fits(u128::MAX, look, place));
    }

    #[test]
    fn a_period_fits_up_to_its_place_and_no_further() {
        let held = Duration::from_secs(longest_hold_seconds(PlaintextPlace::HeldRead));
        assert!(fits(held, PlaintextPlace::HeldRead));
        assert!(!fits(held + Duration::from_nanos(1), PlaintextPlace::HeldRead));
        assert!(fits(LONGEST_PLAINTEXT_HOLD, PlaintextPlace::WriterRows));
    }
}
