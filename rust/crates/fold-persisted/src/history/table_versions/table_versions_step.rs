//! Bounds and wire shapes for the retained line of the table versions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first != 0),
))]
pub(crate) fn truncated(first: u64) -> bool {
    first > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (empty_line && empty_base),
))]
pub(crate) fn genesis(empty_line: bool, empty_base: bool) -> bool {
    empty_line && empty_base
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (changes <= capacity),
))]
pub(crate) fn fits_history(changes: usize, capacity: usize) -> bool {
    changes <= capacity
}

/// Whether a stored version of a table is one that a commit gave. A table without a commit is not stored.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (version != 0),
))]
pub(crate) fn was_written(version: u64) -> bool {
    version > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !empty,
))]
pub(crate) fn mask_present(empty: bool) -> bool {
    !empty
}
