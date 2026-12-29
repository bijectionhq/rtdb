//! The inclusive lower bound of an applied-position wait.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (target <= applied),
))]
pub(super) fn reached(applied: u64, target: u64) -> bool { applied >= target }
