#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Cursor {
    Expired,
    Ahead,
    Retained,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures log_floor <= out, physical_floor <= out, out == log_floor || out == physical_floor,
))]
pub(super) fn retained_floor(log_floor: u64, physical_floor: u64) -> u64 {
    log_floor.max(physical_floor)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        matches!(out, Cursor::Expired) == (!same_incarnation || after < floor),
        matches!(out, Cursor::Ahead) == (same_incarnation && floor <= after && through < after),
        matches!(out, Cursor::Retained) == (same_incarnation && floor <= after <= through),
))]
pub(super) fn cursor(same_incarnation: bool, after: u64, floor: u64, through: u64) -> Cursor {
    if !same_incarnation || after < floor {
        Cursor::Expired
    } else if after > through {
        Cursor::Ahead
    } else {
        Cursor::Retained
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (after < touched <= through)))]
pub(super) fn admits_touch(after: u64, through: u64, touched: u64) -> bool {
    after < touched && touched <= through
}
