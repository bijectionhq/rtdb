//! A custody record names each protected unit exactly once, in digest order.

#![allow(unexpected_cfgs)]

use rtdb_scalar::lex;
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn ordered(units: Seq<[u8; 32]>) -> bool {
    &&& units.len() > 0
    &&& forall|a: int, b: int| 0 <= a < b < units.len() ==>
        lex::before(#[trigger] units[a]@, #[trigger] units[b]@)
}
}

/// Check the stored order before a set could sort or coalesce the evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ordered(units@)))]
pub(super) fn canonical(units: &[[u8; 32]]) -> bool {
    if units.is_empty() { return false; }
    let mut i = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= i <= units@.len(),
            forall|a: int, b: int| 0 <= a < b < i ==>
                lex::before(#[trigger] units@[a]@, #[trigger] units@[b]@),
        decreases units@.len() - i,
    ))]
    while i < units.len() {
        if !matches!(lex::compare(&units[i - 1], &units[i]), Ordering::Less) {
            #[cfg(verus_keep_ghost)]
            proof! {
                if ordered(units@) { assert(lex::before(units@[i - 1]@, units@[i as int]@)); }
            }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|a: int, b: int| 0 <= a < b < i + 1
                implies lex::before(#[trigger] units@[a]@, #[trigger] units@[b]@) by {
                if b == i && a < i - 1 {
                    lex::transitive(units@[a]@, units@[i - 1]@, units@[b]@);
                }
            }
        }
        i += 1;
    }
    true
}
