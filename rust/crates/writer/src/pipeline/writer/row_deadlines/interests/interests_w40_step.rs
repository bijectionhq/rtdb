//! What a control record takes from the interests of a database, and which interest an ended slot was of.
//!
//! `verification/verus/w40_c05_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an erase took nothing that an interest follows, neither a row nor a place of a series.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (rows > 0 || series > 0)))]
pub(super) fn takes_nothing(rows: usize, series: usize) -> bool {
    rows == 0 && series == 0
}

/// Whether an ended slot is that of an interest: it has the row and the role that the interest arms.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!same_row || !same_role)))]
pub(super) fn is_slot_of(same_row: bool, same_role: bool) -> bool {
    same_role && same_row
}
