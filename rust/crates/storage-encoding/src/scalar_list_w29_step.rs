//! Which array holds the times of day of a width and a unit.
//!
//! `verification/verus/w29_c02_steps` mounts this file and `rust/crates/storage-encoding` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The unit that a column of times counts in.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Precision {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

/// The arrays of times of day that Arrow has.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TimeArray {
    Seconds32,
    Millis32,
    Micros64,
    Nanos64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn is_coarse(unit: Precision) -> bool {
    unit is Second || unit is Millisecond
}

/// The width and the unit of an array.
pub(super) open spec fn layout(array: TimeArray) -> (bool, Precision) {
    match array {
        TimeArray::Seconds32 => (false, Precision::Second),
        TimeArray::Millis32 => (false, Precision::Millisecond),
        TimeArray::Micros64 => (true, Precision::Microsecond),
        TimeArray::Nanos64 => (true, Precision::Nanosecond),
    }
}

} // verus!

/// The array of a time of day, `wide` if it has 64 bits. The coarse units have 32 bits and the fine ones 64. No array holds
/// another pair, so such a type has no reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> wide != is_coarse(unit),
    out matches Some(array) ==> layout(array) == (wide, unit),
))]
pub(super) fn time_array(wide: bool, unit: Precision) -> Option<TimeArray> {
    match (wide, unit) {
        (false, Precision::Second) => Some(TimeArray::Seconds32),
        (false, Precision::Millisecond) => Some(TimeArray::Millis32),
        (true, Precision::Microsecond) => Some(TimeArray::Micros64),
        (true, Precision::Nanosecond) => Some(TimeArray::Nanos64),
        (false, Precision::Microsecond | Precision::Nanosecond) | (true, Precision::Second | Precision::Millisecond) => None,
    }
}
