//! When the content of a sealed family snapshot is a key.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The subkey of a lineage has this many bytes, and so has what a snapshot of it opens to.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> opened == 32,
))]
pub(crate) fn is_whole_key(opened: usize) -> bool {
    opened == 32
}
