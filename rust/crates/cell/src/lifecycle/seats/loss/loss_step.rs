//! A loss is bound to the standing revision and the recorded birth terms.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the head still stands at the version over which the loss is judged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> found == expected))]
pub(super) fn holds_version(found: u64, expected: u64) -> bool {
    found == expected
}

/// Whether a birth root carries the terms of the birth record. `same` compares the two, and is `None` for a root without terms.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same == Some(true)))]
pub(super) fn terms_stand(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => false,
    }
}

/// Whether a cursor of the log is about the lost database and ends at the cut that the successor continues.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_database && end == through)))]
pub(super) fn ends_at_cut(same_database: bool, end: u64, through: u64) -> bool {
    same_database && end == through
}

/// Whether the standing holds the reservation of this order: the same successor and bytes, at the same cut, over the
/// revision that admitted it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_successor && same_order && reserved == through && found == expected),
))]
pub(super) fn is_reserved(
    same_successor: bool, same_order: bool, reserved: u64, through: u64, found: u64, expected: u64,
) -> bool {
    same_successor && same_order && reserved == through && holds_version(found, expected)
}
