//! A widened lower bound can end a claim. Only a fresh upper bound can authorize a holder.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::deadline;

/// Tier 2/3 (RTDB adapter): a true-time-safe keeper-witnessed lower bound
/// (`earliest_end_us <= t_end`) that has ALREADY been widened ONCE.
///
/// No method exists to subtract `max_ahead_us` a second time, making double
/// error margins unrepresentable by construction (Phase 8 Lane 05, C15-07).
#[derive(Clone, Copy, Debug, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct WitnessedLower(pub(super) Timestamp);

#[cfg(verus_keep_ghost)]
verus! {

impl WitnessedLower {
    pub closed spec fn at(self) -> Timestamp { self.0 }

    /// The witness has reached this instant. Silence has reached none.
    pub open spec fn passed(deadline: Timestamp, witnessed: Option<WitnessedLower>) -> bool {
        witnessed matches Some(lo) && deadline.0 <= lo.at().0
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WitnessedLower {
    /// Restores a lower bound that was ALREADY widened once before persistence
    /// (for example `HeadWitness` or an `RTE\x05` or `RTZ\x05` folded witness).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.at() == widened))]
    pub const fn from_persisted_widened(widened: Timestamp) -> Self {
        Self(widened)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at().0))]
    pub const fn as_micros(self) -> i64 {
        self.0.0
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub const fn as_timestamp(self) -> Timestamp {
        self.0
    }
}

/// A keeper-witnessed upper bound on the start of the round that gave it, already widened once: what is judged at it
/// began no later. Only a fresh one lets a holder act, because the bound says nothing about a later instant.
#[derive(Clone, Copy, Debug, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct WitnessedUpper(Timestamp);

#[cfg(verus_keep_ghost)]
verus! {
impl WitnessedUpper {
    pub closed spec fn ceiling(self) -> Timestamp { self.0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WitnessedUpper {
    /// The upper end of a round whose clock margin is already added.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.ceiling() == widened))]
    pub const fn from_widened(widened: Timestamp) -> Self {
        Self(widened)
    }

    /// A decision time that its writer assigned at or after the upper bound of its round (`rtdb_writer`
    /// `grant_witnessed`), so it bounds the start of that round as well.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.ceiling() == decided))]
    pub const fn from_decided(decided: Timestamp) -> Self {
        Self(decided)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.ceiling()))]
    pub const fn as_timestamp(self) -> Timestamp {
        self.0
    }
}

/// The one lapse law: true iff a [`WitnessedLower`] is present and at or past `deadline`. Silence (`None`) never lapses.
///
/// ```
/// use {rtdb_domain::lapse::{WitnessedLower, lapsed}, rtdb_value::timestamp::Timestamp};
/// assert!(lapsed(Timestamp(100), Some(WitnessedLower::from_persisted_widened(Timestamp(100)))));
/// ```
///
/// An upper bound can be past a deadline that true time has not reached, so it ends nothing:
///
/// ```compile_fail,E0308
/// use {rtdb_domain::lapse::{WitnessedUpper, lapsed}, rtdb_value::timestamp::Timestamp};
/// lapsed(Timestamp(100), Some(WitnessedUpper::from_widened(Timestamp(100))));
/// ```
///
/// Neither does a bound without its clock margin, nor a time that says no side:
///
/// ```compile_fail,E0308
/// use {rtdb_domain::lapse::{RawSignedLower, lapsed}, rtdb_value::timestamp::Timestamp};
/// lapsed(Timestamp(100), Some(RawSignedLower::from_raw(Timestamp(100))));
/// ```
///
/// ```compile_fail,E0308
/// use {rtdb_domain::lapse::lapsed, rtdb_value::timestamp::Timestamp};
/// lapsed(Timestamp(100), Some(Timestamp(100)));
/// ```
///
/// The judgement is Logkeeper's "past" at the floor (`Logkeeper.WitnessedTime.passed`, Lean
/// `Logkeeper.WitnessedTime.Witness.passed`, laws `PassedSound` and `PassedComplete`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == WitnessedLower::passed(deadline, witnessed_lo)))]
pub fn lapsed(deadline: Timestamp, witnessed_lo: Option<WitnessedLower>) -> bool {
    let floor = match witnessed_lo {
        Some(witnessed) => Some(witnessed.as_timestamp()),
        None => None,
    };
    deadline::lapsed(deadline, floor)
}

/// Whether a holder may still act under `deadline`: the [`WitnessedUpper`] of a fresh round lies strictly before it.
///
/// ```
/// use {rtdb_domain::lapse::{WitnessedUpper, before}, rtdb_value::timestamp::Timestamp};
/// assert!(before(Timestamp(100), WitnessedUpper::from_widened(Timestamp(99))));
/// ```
///
/// A lower bound can lie far behind true time, so it lets nobody act:
///
/// ```compile_fail,E0308
/// use {rtdb_domain::lapse::{WitnessedLower, before}, rtdb_value::timestamp::Timestamp};
/// before(Timestamp(100), WitnessedLower::from_persisted_widened(Timestamp(99)));
/// ```
///
/// The judgement is Logkeeper's "not yet" at the ceiling (`Logkeeper.WitnessedTime.before`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> witnessed_upper.ceiling().0 < deadline.0))]
pub fn before(deadline: Timestamp, witnessed_upper: WitnessedUpper) -> bool {
    deadline::before(deadline, witnessed_upper.0)
}

/// Whether a witnessed upper bound leaves more than `reserve` before the deadline that is `recorded` after `ceiling`, in
/// whole microseconds. A deadline that the range does not hold leaves nothing.
///
/// ```compile_fail,E0308
/// use {rtdb_domain::lapse::{WitnessedLower, before_reserve}, rtdb_value::timestamp::Timestamp};
/// before_reserve(Timestamp(0), 100, 10, WitnessedLower::from_persisted_widened(Timestamp(50)));
/// ```
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == deadline::before_reserve_spec(ceiling.0 as int, recorded as nat, reserve as nat, witnessed_upper.ceiling().0 as int),
))]
pub fn before_reserve(ceiling: Timestamp, recorded: u64, reserve: u64, witnessed_upper: WitnessedUpper) -> bool {
    deadline::before_reserve(ceiling, recorded, reserve, witnessed_upper.0)
}
