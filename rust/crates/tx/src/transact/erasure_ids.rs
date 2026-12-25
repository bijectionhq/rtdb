//! One original operation index per erasure receipt, from ordered replay to the ledger notice.
#![allow(unexpected_cfgs)]

use rtdb_typed::submit::erasure_at;
use rtdb_value::coord::Version;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::erasure::{fields, operation, valid, wire};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{prelude::*, std_specs::btree::*};
use std::collections::BTreeSet;

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out.is_some() == (position.0 > 0 && ordinal <= u32::MAX && ids@.len() > 0
            && ids@[0]@ == wire(position.0, ordinal as u32)),
        out matches Some(rest) ==> rest@ == ids@.skip(1),
))]
pub(super) fn take(ids: &[[u8; 16]], position: Version, ordinal: usize) -> Option<&[[u8; 16]]> {
    let (id, rest) = ids.split_first()?;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { fields(position.0, ordinal as u32); }
    let issued = erasure_at(*id, position)?;
    if issued as usize != ordinal { return None; }
    Some(rest)
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    pub(super) open spec fn bound(position: Version, id: [u8; 16]) -> bool {
        valid(id@) && crate::big_endian::value(id@) == position.0
    }

    pub(super) open spec fn member(ids: Seq<[u8; 16]>, n: int, q: u32) -> bool {
        exists|i: int| 0 <= i < n && operation(#[trigger] ids[i]@) == q
    }

    pub(super) open spec fn legal(position: Version, ids: Seq<[u8; 16]>, n: int) -> bool {
        &&& forall|i: int| 0 <= i < n ==> bound(position, #[trigger] ids[i])
        &&& forall|i: int, j: int| 0 <= i < j < n ==>
            operation(#[trigger] ids[i]@) != operation(#[trigger] ids[j]@)
    }

    pub(super) proof fn step(position: Version, ids: Seq<[u8; 16]>, n: int, q: u32)
        requires 0 <= n < ids.len(), q == operation(ids[n]@),
        ensures
            legal(position, ids, n + 1) == (legal(position, ids, n) && bound(position, ids[n]) && !member(ids, n, q)),
            forall|x: u32| #[trigger] member(ids, n + 1, x) == (member(ids, n, x) || x == q),
    {
        if member(ids, n, q) {
            let i = choose|i: int| 0 <= i < n && operation(#[trigger] ids[i]@) == q;
            assert(!legal(position, ids, n + 1));
        }
        assert forall|x: u32| #[trigger] member(ids, n + 1, x) == (member(ids, n, x) || x == q) by {
            if member(ids, n + 1, x) {
                let i = choose|i: int| 0 <= i <= n && operation(#[trigger] ids[i]@) == x;
                if i < n { assert(member(ids, n, x)); }
            }
        }
    }
}

/// A notice records each ordinal once, at the issuing version.
/// Invalid or duplicated receipts fail the entire projection.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out.is_some() == legal(position, ids@, ids.len() as int),
        out matches Some(set) ==> btree_set_inv(&set) && set@.len() == ids.len()
            && forall|q: u32| #[trigger] set@.contains(q) == member(ids@, ids.len() as int, q),
))]
pub(super) fn ordinals(position: Version, ids: &[[u8; 16]]) -> Option<BTreeSet<u32>> {
    let mut set = BTreeSet::new();
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= ids.len(), legal(position, ids@, i as int),
            btree_set_inv(&set), set@.len() == i,
            forall|q: u32| #[trigger] set@.contains(q) == member(ids@, i as int, q),
        decreases ids.len() - i,
    ))]
    while i < ids.len() {
        let n = erasure_at(ids[i], position)?;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost old = set; }
        let fresh = set.insert(n);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq(&old, &set, n, fresh);
            step(position, ids@, i as int, n);
            if !fresh { assert(!legal(position, ids@, ids.len() as int)); }
        }
        if !fresh { return None; }
        i += 1;
    }
    Some(set)
}
