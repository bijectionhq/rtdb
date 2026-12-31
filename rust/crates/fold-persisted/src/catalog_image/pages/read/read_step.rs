//! What a decoded catalog page weighs, and when the cache takes it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A weight, as far as a count of bytes reaches.
pub(crate) open spec fn capped(bytes: int) -> int {
    if bytes <= usize::MAX { bytes } else { usize::MAX as int }
}

/// The cache keeps `used` bytes, and `more` go over its limit.
pub(crate) open spec fn overfull(used: int, more: int, limit: int) -> bool { used + more > limit }

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const LEAF_ESTIMATE: usize = 64 * 1024;

/// The largest speculative prefix after the demand read that fits both limits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= available / LEAF_ESTIMATE,
    out > 0 ==> out < leaves && out < lookahead,
    out + 1 >= leaves || out + 1 >= lookahead || out == available / LEAF_ESTIMATE,
))]
pub(super) fn extra_leaves(leaves: usize, lookahead: usize, available: usize) -> usize {
    let width = if leaves < lookahead { leaves } else { lookahead };
    let extra = if width == 0 { 0 } else { width - 1 };
    let affordable = available / LEAF_ESTIMATE;
    if extra < affordable { extra } else { affordable }
}

/// The weight of what was read so far and of `more` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(weight + more)))]
pub(super) fn add_weight(weight: usize, more: usize) -> usize {
    if more <= usize::MAX - weight { weight + more } else { usize::MAX }
}

/// The weight of a table's pages and of the index that it keeps over them, whose `objects` take `entry` bytes each.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(weight + objects * entry)))]
pub(super) fn indexed_weight(weight: usize, objects: usize, entry: usize) -> usize {
    match objects.checked_mul(entry) {
        Some(index) => add_weight(weight, index),
        None => usize::MAX,
    }
}

/// What a page is charged. Even an empty one takes a place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out > 0,
    bytes > 0 ==> out == bytes,
    bytes == 0 ==> out == 1,
))]
pub(super) fn page_charge(bytes: usize) -> usize {
    if bytes == 0 { 1 } else { bytes }
}

/// Whether the cache takes a page of `bytes`: it fits into the whole cache, and the cache does not hold it yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!overfull(0, bytes as int, limit as int) && !held)))]
pub(super) fn is_taken(bytes: usize, limit: usize, held: bool) -> bool {
    bytes <= limit && !held
}

/// Whether an older page has to go before one of `bytes` fits beside the `used` ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> overfull(used as int, bytes as int, limit as int)))]
pub(super) fn must_evict(used: usize, bytes: usize, limit: usize) -> bool {
    bytes > limit || used > limit - bytes
}
