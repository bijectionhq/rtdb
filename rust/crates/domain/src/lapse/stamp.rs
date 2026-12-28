//! The instant that an erase takes from its keeper witness.
//!
//! `verification/verus/clock_policy` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An erase stamp is exactly the observed ceiling.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Stamp(Timestamp);

#[cfg(verus_keep_ghost)]
verus! {

impl Stamp {
    pub closed spec fn at(self) -> i64 { self.0.0 }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Stamp {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub fn time(self) -> i64 { self.0.0 }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub fn ceiling(self) -> i64 { self.0.0 }

    /// The deadline `length_us` after the stamp, or none where the range does not hold it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Some) == (self.at() + length_us <= i64::MAX),
            out matches Some(deadline) ==> deadline == self.at() + length_us,
    ))]
    pub fn arm(self, length_us: u64) -> Option<i64> { self.0.0.checked_add_unsigned(length_us) }
}

/// Logkeeper's witnessed origin (Lean `Logkeeper.WitnessedTime.Stamp.assign`): the instant a
/// stamp takes under a keeper witness whose upper bound is `ceiling`, above `floor`. It is `ceiling` itself, carrying it
/// (`stamp_le_ceiling`), or `None` when `floor` passes the ceiling or there is none. `floor` (a predecessor, a census
/// moment, an ordering sample, a hint) decides only whether a stamp is given, never which (`Stamp.assign_host_inert`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (ceiling matches Some(at) && floor.0 <= at.0),
        out matches Some(stamp) ==> (ceiling matches Some(at) && stamp.at() == at.0),
))]
pub fn stamp(ceiling: Option<Timestamp>, floor: Timestamp) -> Option<Stamp> {
    match ceiling {
        Some(at) if at.0 >= floor.0 => Some(Stamp(at)),
        _ => None,
    }
}
