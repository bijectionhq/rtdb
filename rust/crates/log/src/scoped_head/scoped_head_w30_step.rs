//! Which pool a register serves, and where the walk to the cut of a fenced segment reads.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A register that is bound to a pool serves only the heads of that pool. An unbound one serves any.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bound != Some(false)),
))]
pub(super) fn serves_pool(bound: Option<bool>) -> bool {
    match bound {
        Some(same) => same,
        None => true,
    }
}

/// A segment records nothing below its base, so no cut of it lies there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (base <= at),
))]
pub(super) fn lies_in_segment(base: u64, at: u64) -> bool {
    at >= base
}

/// How many records a page holds from its first position through its last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= through, through - from < u64::MAX,
    ensures out == through - from + 1, out >= 1,
))]
pub(super) fn page_rows(from: u64, through: u64) -> u64 {
    through - from + 1
}

/// The pending time that the walk found stands before the one that the earlier cut carried.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    found is Some ==> out == found,
    found is None ==> out == carried,
))]
pub(super) fn standing_pending<T>(found: Option<T>, carried: Option<T>) -> Option<T> {
    match found {
        Some(time) => Some(time),
        None => carried,
    }
}
