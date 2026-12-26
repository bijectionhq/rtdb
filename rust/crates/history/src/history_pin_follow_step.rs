//! Rules by which a record of a cursor pin follows the live one of its name.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a pin reads on from the held one: its cursor does, and its cut is no earlier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> cursor && held <= new))]
pub(super) fn starts_no_earlier(cursor: bool, held: i64, new: i64) -> bool {
    cursor && held <= new
}

/// Whether the record at `position` is the one that the pin was enrolled at, so that it asks for a new enrollment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> enrolled == position))]
pub(super) fn is_first_record(enrolled: u64, position: u64) -> bool {
    enrolled == position
}
