//! Where a page of changes ends, so that its cursor loses none.
//!
//! The Verus area is `typed_steps`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn ascending(positions: Seq<u64>) -> bool {
    forall|i: int, j: int| 0 <= i < j < positions.len() ==> positions[i] <= positions[j]
}

/// How many positions the first `count` changes have.
pub open spec fn distinct(positions: Seq<u64>, count: int) -> int
    decreases count,
{
    if count <= 0 {
        0
    } else {
        distinct(positions, count - 1) + if count == 1 || positions[count - 1] != positions[count - 2] { 1int } else { 0int }
    }
}

}

/// How many of the changes in ascending order a page of at most `limit` positions holds. A page that ends early has `limit`
/// positions, and each later change has a position after its last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ascending(positions@), limit > 0,
    ensures
        out <= positions@.len(),
        distinct(positions@, out as int) <= limit,
        out < positions@.len() ==> {
            &&& out > 0
            &&& distinct(positions@, out as int) == limit
            &&& forall|i: int| out <= i < positions@.len() ==> positions@[out - 1] < #[trigger] positions@[i]
        },
))]
pub(super) fn page_cut(positions: &[u64], limit: usize) -> usize {
    let (mut at, mut taken): (usize, usize) = (0, 0);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ascending(positions@),
            limit > 0,
            at <= positions@.len(),
            taken <= limit,
            taken == distinct(positions@, at as int),
        decreases positions@.len() - at,
    ))]
    while at < positions.len() {
        if at == 0 || positions[at] != positions[at - 1] {
            if taken == limit {
                #[cfg(verus_keep_ghost)]
                proof! { assert(at > 0 && positions@[at - 1] < positions@[at as int]); }
                return at;
            }
            taken += 1;
        }
        at += 1;
    }
    at
}
