//! Which erases of a family still owe a published receipt, and what a snapshot of the family has to agree with.
//!
//! `verification/verus/w29_c02_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Each position is above the one before it.
pub(super) open spec fn climbs(positions: Seq<u64>) -> bool {
    forall|i: int| 0 < i < positions.len() ==> positions[i - 1] < #[trigger] positions[i]
}

} // verus!

/// Whether a detached member agrees with the copies beside it: a member with a live history has its copy there, and one
/// without has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (live <==> copied)))]
pub(super) fn member_agrees(live: bool, copied: bool) -> bool {
    live == copied
}

/// Whether this database still has to publish the receipt of an erase. It publishes its own, and each one once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> own && !published))]
pub(super) fn owes_receipt(own: bool, published: bool) -> bool {
    own && !published
}

/// Whether a publication names at least one position, and each in order and once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> positions@.len() > 0 && climbs(positions@)))]
pub(super) fn names_each_once(positions: &[u64]) -> bool {
    if positions.len() == 0 {
        return false;
    }
    let mut at = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at <= positions@.len(),
            forall|i: int| 0 < i < at ==> positions@[i - 1] < #[trigger] positions@[i],
        decreases positions@.len() - at,
    ))]
    while at < positions.len() {
        if positions[at - 1] >= positions[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!(positions@[at as int - 1] < positions@[at as int])); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether a decoded erase is a new entry of the ledger: no other has its place in the family order, nor its position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> new_sequence && !replaced))]
pub(super) fn is_new_entry(new_sequence: bool, replaced: bool) -> bool {
    new_sequence && !replaced
}
