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

#[cfg(not(verus_keep_ghost))]
use std::time::Duration;

#[cfg(not(verus_keep_ghost))]
use logkeeper_contract::effects::Tick;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A place that has values, or a key that opens them, for a bounded time.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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
/// The instant is the start of the read: an erase that ends later can be missing from its answer. Lean
/// `PlaintextPlaces.dated_copy_is_gone` bounds the rows of an owner that drops them once this holds no more.
#[cfg(not(verus_keep_ghost))]
#[derive(Clone, Copy, Debug)]
pub struct LastSeen {
    at: Tick,
    hold: Duration,
}

#[cfg(not(verus_keep_ghost))]
impl LastSeen {
    pub fn new(at: Tick, hold: Duration, place: PlaintextPlace) -> Self {
        assert!(fits(hold, place), "a place keeps its rows no longer than its row of the table");
        Self { at, hold }
    }

    /// A read that began at `started` showed the owner every erase before it. An earlier read moves nothing.
    pub fn saw(&mut self, started: Tick) {
        self.at = self.at.max(started);
    }

    /// Whether the last such read began less than `period` before `now`.
    pub fn within(&self, period: Duration, now: Tick) -> bool {
        still_held(micros(now.saturating_duration_since(self.at)), micros(period))
    }

    pub fn holds(&self, now: Tick) -> bool {
        self.within(self.hold, now)
    }

    /// The first instant at which [`Self::holds`] says no.
    pub fn ends(&self) -> Tick {
        self.at.saturating_add(self.hold)
    }
}

#[cfg(not(verus_keep_ghost))]
fn micros(span: Duration) -> u64 {
    u64::try_from(span.as_micros()).unwrap_or(u64::MAX)
}

/// After the in-flight deadline of an erase and this long, no process has the value or a key that opens it.
#[cfg(not(verus_keep_ghost))]
pub const LONGEST_PLAINTEXT_HOLD: Duration = Duration::from_secs(longest_hold_seconds(PlaintextPlace::WriterRows));

/// Whether `period` fits what `place` may keep. An owner asserts this in a constant.
#[cfg(not(verus_keep_ghost))]
pub const fn fits(period: Duration, place: PlaintextPlace) -> bool {
    period.as_nanos() <= Duration::from_secs(longest_hold_seconds(place)).as_nanos()
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn rows_are_held_from_the_start_of_the_last_read_that_could_show_an_erase() {
        let start = crate::system::monotonic().now();
        let after = |seconds| start.saturating_add(Duration::from_secs(seconds));
        let mut seen = LastSeen::new(start, Duration::from_secs(600), PlaintextPlace::Follower);
        assert!(seen.holds(after(599)) && !seen.holds(after(600)));
        seen.saw(after(300));
        seen.saw(after(200));
        assert_eq!(seen.ends(), after(900));
        assert!(seen.holds(after(899)) && !seen.holds(after(900)));
    }

    #[test]
    fn a_period_fits_up_to_its_place_and_no_further() {
        let held = Duration::from_secs(longest_hold_seconds(PlaintextPlace::HeldRead));
        assert!(fits(held, PlaintextPlace::HeldRead));
        assert!(!fits(held + Duration::from_nanos(1), PlaintextPlace::HeldRead));
        assert!(fits(LONGEST_PLAINTEXT_HOLD, PlaintextPlace::WriterRows));
    }
}
