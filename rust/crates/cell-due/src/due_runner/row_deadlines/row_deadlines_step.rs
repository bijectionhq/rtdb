//! Pure decisions for the copies of row deadlines that a head names and for the wakes of earlier layouts.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn behind(layout: Option<u64>, asked: u64) -> bool {
    match layout {
        None => true,
        Some(generation) => generation < asked,
    }
}
}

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

/// Whether the enrollment has not reached the layout whose conversion is asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == behind(layout, asked),
))]
pub(super) fn layout_behind(layout: Option<u64>, asked: u64) -> bool {
    match layout {
        None => true,
        Some(generation) => generation < asked,
    }
}
