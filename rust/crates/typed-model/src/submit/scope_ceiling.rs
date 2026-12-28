//! The labels that a write to state without a label needs. Verus area `scope_ceiling`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Globals and counter settlement require read and write authority over every label.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (writes ==> may_write && may_read),
))]
pub(super) fn admits(writes: bool, may_read: bool, may_write: bool) -> bool {
    !writes || (may_write && may_read)
}
