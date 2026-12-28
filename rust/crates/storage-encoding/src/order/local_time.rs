//! Where dates and local timestamps stand among each other and among instants.
//!
//! `verification/verus/time_order` mounts this file.

#![allow(unexpected_cfgs)]

use {
    crate::instant_text::Instant,
    rtdb_value::scalar_order,
    rtdb_scalar::truth::Order,
};
#[cfg(verus_keep_ghost)]
use rtdb_value::scalar_order::{int_order, then_order};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A date or local timestamp: the reading as stored, and where the session zone places it.
///
/// A zone can skip a reading. Two skipped readings, or a skipped one and a later one, may then resolve to one instant or
/// to instants in the other order, so the instant never decides between two readings. Beside an instant a reading
/// takes its place among instants ([`LocalTime::cmp_instant`]) for sorting, `=` and every other comparison alike:
/// a skipped reading equals no instant and sits just before its transition. No order that keeps two readings apart can
/// let both equal the instant they resolve to (Lean `Relational.shared_instant_is_no_order`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct LocalTime {
    pub(super) reading: Instant,
    /// The instant a predicate compares with a zoned timestamp.
    pub(super) instant: Instant,
    /// The transition that skipped the reading.
    pub(super) skipped_at: Option<Instant>,
}

/// The normal form of a date or a time in one session zone: two of them are equal exactly when their places are
/// (Lean `RTDB.Query.KeyHash.Time.same_iff_place`).
///
/// The zone showed every reading that it did not skip, so the instant of such a reading decides it. A skipped reading
/// equals no instant and no other reading, so it stands for itself.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TimePlace {
    At { seconds: i128, nanos: u32 },
    Skipped { seconds: i128, nanos: u32 },
}

#[cfg(verus_keep_ghost)]
verus! {

/// The seconds decide, then the nanoseconds.
pub open spec fn instant_order(left: Instant, right: Instant) -> Order {
    then_order(int_order(left.second() as int, right.second() as int), int_order(left.nano() as int, right.nano() as int))
}

/// A day is the instant of its midnight in UTC.
pub open spec fn day_order(day: i64, instant: Instant) -> Order {
    then_order(int_order(day * 86_400, instant.second() as int), int_order(0, instant.nano() as int))
}

pub open spec fn place_at(instant: Instant) -> TimePlace {
    TimePlace::At { seconds: instant.second() as i128, nanos: instant.nano() }
}

impl LocalTime {
    pub closed spec fn shown(self) -> Instant { self.reading }

    pub closed spec fn resolved(self) -> Instant { self.instant }

    pub closed spec fn skipped(self) -> Option<Instant> { self.skipped_at }

    pub(super) proof fn shows_its_parts(self)
        ensures self.shown() == self.reading, self.resolved() == self.instant, self.skipped() == self.skipped_at,
    {
    }

    /// The order of this time beside an instant. A skipped reading comes before its transition and after all that is
    /// before the transition, and ties with nothing.
    pub open spec fn beside(self, instant: Instant) -> Order {
        match self.skipped() {
            None => instant_order(self.resolved(), instant),
            Some(transition) => if instant_order(transition, instant) is Greater { Order::Greater } else { Order::Less },
        }
    }

    pub open spec fn placed_at(self) -> TimePlace {
        match self.skipped() {
            None => place_at(self.resolved()),
            Some(_) => TimePlace::Skipped { seconds: self.shown().second() as i128, nanos: self.shown().nano() },
        }
    }
}

}

/// Instants order by their seconds, then their nanoseconds (`scalar_order::then`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == instant_order(left, right)))]
pub(super) fn instants(left: Instant, right: Instant) -> Order {
    scalar_order::then(
        scalar_order::integers(left.seconds() as i128, right.seconds() as i128),
        scalar_order::integers(left.nanos() as i128, right.nanos() as i128),
    )
}

/// A day is the instant of its UTC midnight: seconds, then nanoseconds (`scalar_order::then`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == day_order(day, instant)))]
pub(super) fn day_instant(day: i64, instant: Instant) -> Order {
    scalar_order::then(
        scalar_order::integers((day as i128) * 86_400, instant.seconds() as i128),
        scalar_order::integers(0, instant.nanos() as i128),
    )
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TimePlace {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == place_at(instant)))]
    pub(super) fn at(instant: Instant) -> Self { Self::At { seconds: instant.seconds() as i128, nanos: instant.nanos() } }

    /// The place of a day's midnight in UTC.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (TimePlace::At { seconds: (day * 86_400) as i128, nanos: 0 })))]
    pub(super) fn of_day(day: i64) -> Self { Self::At { seconds: (day as i128) * 86_400, nanos: 0 } }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LocalTime {
    /// The instant the session zone resolves the reading to. It decides no comparison: a skipped reading resolves past
    /// its transition, out of order with the readings that follow it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.resolved()))]
    pub const fn instant(self) -> Instant { self.instant }

    /// What the clock showed. Two readings order by it, whatever instants they resolve to.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.shown()))]
    pub(super) fn reading(self) -> Instant { self.reading }

    /// The place among instants that keeps readings in order: a skipped reading comes just before its transition.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.beside(instant)))]
    pub(super) fn cmp_instant(self, instant: Instant) -> Order {
        match self.skipped_at {
            Some(transition) => scalar_order::then(instants(transition, instant), Order::Less),
            None => instants(self.instant, instant),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.placed_at()))]
    pub(super) fn place(self) -> TimePlace {
        match self.skipped_at {
            Some(_) => TimePlace::Skipped { seconds: self.reading.seconds() as i128, nanos: self.reading.nanos() },
            None => TimePlace::at(self.instant),
        }
    }
}
