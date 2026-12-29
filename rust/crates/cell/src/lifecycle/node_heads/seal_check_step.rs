//! Checks before committing a terminal seal or a drop.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> !refuses || owed == 0,
))]
pub(super) fn counters_block(refuses: bool, owed: u64) -> bool {
    refuses && owed != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> position == at,
))]
pub(super) fn suspension_at(at: u64, position: u64) -> bool {
    at == position
}
