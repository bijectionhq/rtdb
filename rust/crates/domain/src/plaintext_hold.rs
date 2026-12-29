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
use std::time::Duration;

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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == wide_held_spec(age_us as nat, hold_us as nat),
    hold_us <= u64::MAX ==> (out == (age_us < hold_us)),
))]
pub fn within_micros(age_us: u128, hold_us: u128) -> bool {
    let age = if age_us > u64::MAX as u128 { u64::MAX } else { age_us as u64 };
    let hold = if hold_us > u64::MAX as u128 { u64::MAX } else { hold_us as u64 };
    still_held(age, hold)
}

/// The published bound in seconds, shared with the proof of expiry after the erase window.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures LONGEST_HOLD_SECONDS == 900))]
pub(super) const LONGEST_HOLD_SECONDS: u64 = longest_hold_seconds(PlaintextPlace::WriterRows);

/// After the in-flight deadline of an erase and this long, no process has the value or a key that opens it.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub const LONGEST_PLAINTEXT_HOLD: Duration = Duration::from_secs(LONGEST_HOLD_SECONDS);

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == period_fits_spec(period_ns as nat, place),
))]
const fn fits_nanos(period_ns: u128, place: PlaintextPlace) -> bool {
    period_ns <= (longest_hold_seconds(place) as u128) * 1_000_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == owner_fits_spec(hold_ns as nat, look_ns as nat, place),
))]
pub fn owner_fits(hold_ns: u128, look_ns: u128, place: PlaintextPlace) -> bool {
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

#[cfg(test)]
mod tests {
    use super::{Duration, LONGEST_PLAINTEXT_HOLD, PlaintextPlace, fits, longest_hold_seconds};

    #[test]
    fn the_published_hold_is_the_exact_maximum() {
        use PlaintextPlace::*;
        let places = [LeasedUnit, SegmentKey, HeldRead, CatalogPage, Follower, WriterRows];
        let longest = places.into_iter().map(longest_hold_seconds).max();
        assert_eq!(longest.map(Duration::from_secs), Some(LONGEST_PLAINTEXT_HOLD));
        assert_eq!(LONGEST_PLAINTEXT_HOLD, Duration::from_secs(900));
        assert!(fits(LONGEST_PLAINTEXT_HOLD, WriterRows));
        assert!(!fits(LONGEST_PLAINTEXT_HOLD + Duration::from_nanos(1), WriterRows));
    }
}
