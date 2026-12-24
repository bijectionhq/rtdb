// What a redemption records of the turns that ended (`rtdb_writer` `redeem_local_conflict`).
use crate::lapses::{ends, LAPSE_GROUPS};
use vstd::{arithmetic::mul::lemma_mul_inequality, prelude::*};

verus! {

/// Where a grant is made, the group that carries it has room for every end that did not go ahead. So none is left
/// unrecorded, and no later clock can make a live turn of it.
pub fn a_grant_leaves_no_end_unrecorded(lapsed: usize, burst: usize) {
    let out = ends(lapsed, burst);
    if out.grant {
        assert((lapsed - out.ahead) + 1 <= out.group);
    }
}

/// A redemption that waits has recorded an end, so the wait is over after finitely many of them.
pub fn a_wait_ends(lapsed: usize, burst: usize) {
    let out = ends(lapsed, burst);
    if !out.grant {
        proof { lemma_mul_inequality(1, LAPSE_GROUPS as int, out.group as int); }
        assert(lapsed - out.ahead < lapsed);
    }
}

}
