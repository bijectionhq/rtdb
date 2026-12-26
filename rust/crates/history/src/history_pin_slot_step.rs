//! Rules by which a pin register counts a class, orders its tombstones and spells the name of a hold.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// What the register holds of the class with this number. One is the read class, two the durable, and any other the system's.
pub open spec fn held_of(number: i32, read: usize, durable: usize, system: usize) -> usize {
    if number == 1 { read } else if number == 2 { durable } else { system }
}

/// The lowercase hexadecimal digit of a number below sixteen, in ASCII.
pub open spec fn digit(half: u8) -> int {
    if half < 10 { half + 48 } else { half + 87 }
}
}

/// The slots of the class with this number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == held_of(number, read, durable, system),
))]
pub(super) const fn class_slots(number: i32, read: usize, durable: usize, system: usize) -> usize {
    match number {
        1 => read,
        2 => durable,
        _ => system,
    }
}

/// The instant by which a tombstone is ordered. One without an end stands behind every one that has an end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures until matches Some(end) ==> out == end, until is None ==> out == i64::MAX,
))]
pub(super) fn tombstone_end(until: Option<i64>) -> i64 {
    match until {
        Some(end) => end,
        None => i64::MAX,
    }
}

/// The order in which a full register gives up two tombstones. `first` says that the left one goes before the right one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Ordering::Equal <==> same,
        out == Ordering::Less <==> !same && first,
        out == Ordering::Greater <==> !same && !first,
))]
pub(super) fn victim_order(same: bool, first: bool) -> Ordering {
    if same {
        Ordering::Equal
    } else if first {
        Ordering::Less
    } else {
        Ordering::Greater
    }
}

/// The upper half of a byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out < 16, out * 16 <= byte, byte < out * 16 + 16,
))]
pub(super) fn upper_half(byte: u8) -> u8 {
    byte / 16
}

/// The lower half of a byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out < 16, out == byte - (byte / 16) * 16,
))]
pub(super) fn lower_half(byte: u8) -> u8 {
    byte % 16
}

/// The digit of one half of a byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires half < 16,
    ensures out == digit(half),
))]
pub(super) fn hex_digit(half: u8) -> u8 {
    if half < 10 { half + b'0' } else { half - 10 + b'a' }
}
