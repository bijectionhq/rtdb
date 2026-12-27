//! What an operator's order about a Cell must state.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a read names the Cell that it is about.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> name_len > 0))]
pub(crate) fn names_cell(name_len: usize) -> bool {
    name_len > 0
}
