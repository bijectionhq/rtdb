//! When this Cell makes the key of a fork family, and which cached founders a destroyed key takes along.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cached != destroyed),
))]
pub(crate) fn retain_cached_founder(cached: u128, destroyed: u128) -> bool {
    cached != destroyed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_replacements),
))]
pub(crate) fn create_local_key(has_replacements: bool) -> bool {
    !has_replacements
}
