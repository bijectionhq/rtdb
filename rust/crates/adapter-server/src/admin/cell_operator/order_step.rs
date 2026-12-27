//! What an operator's order about a Cell must state, and how an account's state is told.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The number of `CellAccountState` on the wire.
pub open spec fn numbered(open: bool) -> i32 { if open { 1 } else { 2 } }

}

/// Whether a read names the Cell that it is about.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> name_len > 0))]
pub(crate) fn names_cell(name_len: usize) -> bool {
    name_len > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == numbered(open)))]
pub(super) fn state_number(open: bool) -> i32 {
    if open { 1 } else { 2 }
}
