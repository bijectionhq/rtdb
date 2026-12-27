//! Pure decisions for the copies of row deadlines that a head names.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a head keeps no copy in its pool. A database without a deadline has no names to read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(armed > 0 || pending > 0),
))]
pub(super) fn names_nothing(armed: usize, pending: usize) -> bool {
    armed == 0 && pending == 0
}

/// Whether every copy was cleared, this one too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (before && cleared),
))]
pub(super) fn all_gone(before: bool, cleared: bool) -> bool {
    before && cleared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> more_pages || !cleared))]
pub(super) fn review_complete(cleared: bool, more_pages: bool) -> bool {
    cleared && !more_pages
}
