//! What a column that widens keeps of the rows it already holds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the rows before `row`, the one that widens, are carried over as a typed prefix. An empty prefix is no vector.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> row != 0,
))]
pub(crate) fn carries_prefix(row: usize) -> bool {
    row > 0
}
