//! Which keepers a bootstrap document may name, and whose connection the document states.
//!
//! `verification/verus/w26_c13_steps` mounts this file and `rust/crates/deploy` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a bootstrap may name this keeper: once, in a zone of the deployment, with an identity and a store that are not nil.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!repeated && configured_zone && keeper != 0 && store != 0),
))]
pub(super) fn admits_member(repeated: bool, configured_zone: bool, keeper: u128, store: u128) -> bool {
    !repeated && configured_zone && keeper != 0 && store != 0
}

/// Whether the name that a bootstrap states is the one that its reader works for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stated@ == expected@))]
pub(super) fn names_same(stated: &str, expected: &str) -> bool {
    stated == expected
}

/// A hosted connection supplies identities only for its own cell and pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (held_cell@ == cell@ && held_pool@ == pool@),
))]
pub(super) fn matches_address(held_cell: &str, held_pool: &str, cell: &str, pool: &str) -> bool {
    names_same(held_cell, cell) && names_same(held_pool, pool)
}
