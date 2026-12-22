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

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A place that has values, or a key that opens them, for a bounded time.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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
    fn a_period_fits_up_to_its_place_and_no_further() {
        let held = Duration::from_secs(longest_hold_seconds(PlaintextPlace::HeldRead));
        assert!(fits(held, PlaintextPlace::HeldRead));
        assert!(!fits(held + Duration::from_nanos(1), PlaintextPlace::HeldRead));
        assert!(fits(LONGEST_PLAINTEXT_HOLD, PlaintextPlace::WriterRows));
    }
}
