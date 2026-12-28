//! The instant that an erase takes from its keeper witness.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

/// An erase stamp is exactly the observed ceiling.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Stamp(Timestamp);

impl Stamp {
    pub fn time(self) -> i64 { self.0.0 }
    pub fn ceiling(self) -> i64 { self.0.0 }
    pub fn arm(self, length_us: u64) -> Option<i64> { self.time().checked_add_unsigned(length_us) }
}

/// Logkeeper's witnessed origin (Lean `Logkeeper.WitnessedTime.Stamp.assign`): the instant a
/// stamp takes under a keeper witness whose upper bound is `ceiling`, above `floor`. It is `ceiling` itself, carrying it
/// (`stamp_le_ceiling`), or `None` when `floor` passes the ceiling or there is none. `floor` (a predecessor, a census
/// moment, an ordering sample, a hint) decides only whether a stamp is given, never which (`Stamp.assign_host_inert`).
pub fn stamp(ceiling: Option<Timestamp>, floor: Timestamp) -> Option<Stamp> {
    ceiling.filter(|at| *at >= floor).map(Stamp)
}
