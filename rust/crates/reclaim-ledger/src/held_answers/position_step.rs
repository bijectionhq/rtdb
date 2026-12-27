//! Which positions a read can record an answer at.
//!
//! `verification/verus/w35_c10_steps` mounts this file and `rust/crates/reclaim-ledger` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An answer can be recorded at a cut that the fence has not passed.
pub open spec fn recordable(position: u64, floor: u64) -> bool {
    (position as int) < (i64::MAX as int) && floor <= position
}

}

/// Whether `position` is one of a cut. The greatest signed number and all above it name none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> recordable(position, 0)))]
pub(super) fn names_cut(position: u64) -> bool {
    position < i64::MAX as u64
}

/// Whether the answers at `position` have ended: the fence stands above it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> position < floor,
    recordable(position, 0) ==> out == !recordable(position, floor),
))]
pub(super) fn has_ended(position: u64, floor: u64) -> bool {
    position < floor
}
