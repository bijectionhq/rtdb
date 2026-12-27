//! When what was read of a head no longer holds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a listing says nothing of the head that was read after it: the head went to another pool, or it ended meanwhile.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !same_pool || listed_ended != ended,
))]
pub(super) fn listing_void(same_pool: bool, listed_ended: bool, ended: bool) -> bool {
    !same_pool || listed_ended != ended
}
