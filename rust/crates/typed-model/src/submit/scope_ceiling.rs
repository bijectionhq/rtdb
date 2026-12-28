//! The labels that a write to state without a label needs. Verus area `scope_ceiling`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Globals and counter settlement require read and write authority over every label.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (writes ==> writes_every_label && reads_every_label),
))]
pub(super) fn admits(writes: bool, reads_every_label: bool, writes_every_label: bool) -> bool {
    !writes || (writes_every_label && reads_every_label)
}
