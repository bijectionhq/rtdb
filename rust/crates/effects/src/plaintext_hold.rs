#![allow(unexpected_cfgs)]

//! How long each place in a running process may still have a value after an erase could stop reaching it.
//!
//! An erase receipt covers what is stored. A process also has copies, each with an owner that drops it by a time of its
//! own. This is the one table of those times. An owner takes its period from its own constant and asserts at compile time
//! that the period, with every wait beside it, fits here, so no owner can keep a copy longer than the published number:
//! the in-flight deadline of the erase and [`LONGEST_PLAINTEXT_HOLD`]. Memory that was freed and not used again is in no
//! row. The host bounds it (Lean `RTDB.Erase.PlaintextPlaces`).
//!
//! Verus area `plaintext_hold` checks [`longest_hold_seconds`] against `hold_seconds`. Link area `plaintext_hold` proves
//! that equal to Lean `PlaintextPlaces.seconds`, for every place that Lean gives a bound.

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[path = "plaintext_hold_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod plaintext_hold_step;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use std::time::Duration;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use bijection_effects::{Monotonic, Tick};

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use crate::HeldSince;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A place that has values, or a key that opens them, for a bounded time.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: plaintext_hold
pub enum PlaintextPlace {
    /// A page keyring, and the opened units and sections that live under its lease.
    LeasedUnit,
    /// The key of a log segment.
    SegmentKey,
    /// The snapshot, the buffers and the answer of one read.
    HeldRead,
    /// A decoded catalog page, which has row bounds and sketches.
    CatalogPage,
    /// The rows of a replica that follows a log.
    Follower,
    /// The live rows of a writer.
    WriterRows,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Each owner's period, the waits beside it, and the rate of the slowest clock admitted.
// lean-link: plaintext_hold = RTDB.Erase.PlaintextPlaces.seconds
pub open spec fn hold_seconds(place: PlaintextPlace) -> nat {
    match place {
        PlaintextPlace::LeasedUnit => 36,
        PlaintextPlace::SegmentKey => 36,
        PlaintextPlace::HeldRead => 90,
        PlaintextPlace::CatalogPage => 660,
        PlaintextPlace::Follower => 660,
        PlaintextPlace::WriterRows => 900,
    }
}

/// Whether an owner may keep its rows at this age of the last read that could have shown it an erase.
// lean-link: plaintext_hold = RTDB.Erase.PlaintextPlaces.stillHeld
pub open spec fn still_held_spec(age_us: nat, hold_us: nat) -> bool {
    age_us < hold_us
}

/// Saturating both durations cannot make an expired copy live again.
// lean-link: plaintext_hold = RTDB.Erase.PlaintextPlaces.stillHeld
pub open spec fn wide_held_spec(age_us: nat, hold_us: nat) -> bool {
    age_us < hold_us && age_us < 18446744073709551615
}

/// Owners may use the entire period, including the final nanosecond.
// lean-link: plaintext_hold = RTDB.Erase.PlaintextPlaces.periodFits
pub open spec fn period_fits_spec(period_ns: nat, place: PlaintextPlace) -> bool {
    period_ns <= hold_seconds(place) * 1000000000
}

/// Include the entire wait between checks, even for an owner that last looked just before expiry.
// lean-link: plaintext_hold = RTDB.Erase.PlaintextPlaces.periodFits
pub open spec fn owner_fits_spec(hold_ns: nat, look_ns: nat, place: PlaintextPlace) -> bool {
    period_fits_spec(hold_ns + look_ns, place)
}

} // verus!

/// The longest that `place` keeps a copy, in seconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == hold_seconds(place),
        out <= 900,
))]
pub const fn longest_hold_seconds(place: PlaintextPlace) -> u64 {
    match place {
        PlaintextPlace::LeasedUnit | PlaintextPlace::SegmentKey => 36,
        PlaintextPlace::HeldRead => 90,
        PlaintextPlace::CatalogPage | PlaintextPlace::Follower => 660,
        PlaintextPlace::WriterRows => 900,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == still_held_spec(age_us as nat, hold_us as nat),
))]
const fn still_held(age_us: u64, hold_us: u64) -> bool {
    age_us < hold_us
}

/// When the owner of rows last read what an erase would have changed, and how long it may keep them without such a read.
///
/// The instant is the start of the read: an erase that ends later can be missing from its answer. The age counts the time
/// that the host was suspended. Lean `PlaintextPlaces.dated_copy_is_gone` bounds the rows of an owner that drops them once
/// this holds no more.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[derive(Clone, Copy, Debug)]
pub struct LastSeen {
    at: HeldSince,
    hold: Duration,
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == wide_held_spec(age_us as nat, hold_us as nat),
    hold_us <= u64::MAX ==> (out == (age_us < hold_us)),
))]
fn within_micros(age_us: u128, hold_us: u128) -> bool {
    let age = if age_us > u64::MAX as u128 { u64::MAX } else { age_us as u64 };
    let hold = if hold_us > u64::MAX as u128 { u64::MAX } else { hold_us as u64 };
    still_held(age, hold)
}

/// After the in-flight deadline of an erase and this long, no process has the value or a key that opens it.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub const LONGEST_PLAINTEXT_HOLD: Duration = Duration::from_secs(longest_hold_seconds(PlaintextPlace::WriterRows));

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == period_fits_spec(period_ns as nat, place),
))]
const fn fits_nanos(period_ns: u128, place: PlaintextPlace) -> bool {
    period_ns <= (longest_hold_seconds(place) as u128) * 1_000_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == owner_fits_spec(hold_ns as nat, look_ns as nat, place),
))]
fn owner_fits(hold_ns: u128, look_ns: u128, place: PlaintextPlace) -> bool {
    match hold_ns.checked_add(look_ns) {
        Some(period) => fits_nanos(period, place),
        None => false,
    }
}

/// Whether `period` fits what `place` may keep. An owner asserts this in a constant.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub const fn fits(period: Duration, place: PlaintextPlace) -> bool {
    fits_nanos(period.as_nanos(), place)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use bijection_effects::Pause;

    use super::*;

    /// A clock whose sleeps pass at once, and whose host is suspended for `suspended` seconds in the first of them.
    struct Clock { start: Tick, ran: AtomicU64, slept: AtomicU64, suspended: AtomicU64 }

    impl Clock {
        fn new() -> Self {
            let zero = || AtomicU64::new(0);
            Self { start: crate::system::monotonic().now(), ran: zero(), slept: zero(), suspended: zero() }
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
