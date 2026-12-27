//! What the metadata of a transaction costs its memory budget.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bytes to reserve for a document that retains `retained`: its own, and 128 for what holds it. `None` where they are
/// no `usize`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(bytes) => bytes == retained + 128,
        None => retained + 128 > usize::MAX,
    },
))]
pub(crate) fn metadata_charge(retained: usize) -> Option<usize> {
    if retained <= usize::MAX - 128 { Some(retained + 128) } else { None }
}
