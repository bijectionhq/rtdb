//! Exact identity of the typed operations discharged at one ledger position.
#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
use std::collections::BTreeSet;
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::{btree::*, cmp::OrdSpec, iter::IteratorSpec}};

#[cfg(verus_keep_ghost)]
verus! {
    proof fn order()
        ensures obeys_cmp::<&u32>(), key_obeys_cmp_spec::<u32>(),
    {
        reveal(obeys_cmp);
        reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
        reveal(vstd::laws_cmp::obeys_cmp_ord);
    }

    // At the first disagreement the lesser item cannot appear later in
    // the other sorted walk. Both walks already passed the same prefix.
    proof fn missing(a: Seq<&u32>, b: Seq<&u32>, i: int)
        requires increasing_seq(a), increasing_seq(b), 0 <= i < a.len(), i < b.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] a[j] == #[trigger] b[j],
            *a[i] < *b[i],
        ensures !b.unref().to_set().contains(*a[i]), a.unref().to_set().contains(*a[i]),
    {
        order();
        axiom_increasing_seq_meaning(a);
        axiom_increasing_seq_meaning(b);
        assert(a.unref()[i] == *a[i]);
        if b.unref().to_set().contains(*a[i]) {
            let j = choose|j: int| 0 <= j < b.unref().len() && b.unref()[j] == *a[i];
            assert(*b[j] == *a[i]);
            if j < i {
                assert(<&u32 as OrdSpec>::cmp_spec(&a[j], &a[i]) is Less);
            } else if i < j {
                assert(<&u32 as OrdSpec>::cmp_spec(&b[i], &b[j]) is Less);
            }
        }
    }
}

/// Compare the two ordered walks in linear time without copying their keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires btree_set_inv(issued), btree_set_inv(standing),
    ensures out == (issued_time == recorded_time && issued@ == standing@),
))]
pub(crate) fn same(
    issued_time: Timestamp, issued: &BTreeSet<u32>, recorded_time: Timestamp, standing: &BTreeSet<u32>,
) -> bool {
    if issued_time.0 != recorded_time.0 || issued.len() != standing.len() { return false; }
    #[cfg(verus_keep_ghost)]
    proof! { order(); }
    let mut left = issued.iter();
    let mut right = standing.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost a = IteratorSpec::remaining(&left);
        let ghost b = IteratorSpec::remaining(&right);
        let ghost mut i: int = 0;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            issued_time == recorded_time, a.len() == b.len(), 0 <= i <= a.len(),
            increasing_seq(a), increasing_seq(b),
            a.unref().to_set() == issued@, b.unref().to_set() == standing@,
            IteratorSpec::remaining(&left) == a.skip(i), IteratorSpec::decrease(&left) is Some,
            IteratorSpec::remaining(&right) == b.skip(i),
            forall|j: int| 0 <= j < i ==> #[trigger] a[j] == #[trigger] b[j],
        decreases IteratorSpec::decrease(&left)->Some_0,
    ))]
    loop {
        let Some(x) = left.next() else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(a =~= b); }
            return true;
        };
        let Some(y) = right.next() else { return false };
        if x != y {
            #[cfg(verus_keep_ghost)]
            proof! {
                if *x < *y { missing(a, b, i); } else { missing(b, a, i); }
            }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! { i = i + 1; }
    }
}
