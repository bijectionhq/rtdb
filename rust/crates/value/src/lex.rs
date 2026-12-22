#![allow(unexpected_cfgs)]

//! Lexicographic byte order used for primary keys and retry slots.

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn shared(a: Seq<u8>, b: Seq<u8>, stop: int) -> bool {
    0 <= stop <= a.len() && stop <= b.len()
        && forall|i: int| 0 <= i < stop ==> a[i] == b[i]
}

pub open spec fn smaller(a: Seq<u8>, b: Seq<u8>, i: int) -> bool {
    if i == a.len() {
        i < b.len()
    } else {
        i < b.len() && a[i] < b[i]
    }
}

pub open spec fn before(a: Seq<u8>, b: Seq<u8>) -> bool {
    exists|i: int| #[trigger] shared(a, b, i) && smaller(a, b, i)
}

pub proof fn first_difference(a: Seq<u8>, b: Seq<u8>, i: int)
    requires
        shared(a, b, i),
        i == a.len() || i == b.len() || a[i] != b[i],
    ensures before(a, b) == smaller(a, b, i),
{
    if before(a, b) {
        let j = choose|j: int| #[trigger] shared(a, b, j) && smaller(a, b, j);
        if j < i { assert(a[j] == b[j]); }
        if i < j { assert(a[i] == b[i]); }
        assert(i == j);
    }
}

pub proof fn transitive(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    requires before(a, b), before(b, c),
    ensures before(a, c),
{
    let i = choose|i: int| #[trigger] shared(a, b, i) && smaller(a, b, i);
    let j = choose|j: int| #[trigger] shared(b, c, j) && smaller(b, c, j);
    let k = if i < j { i } else { j };
    assert forall|n: int| 0 <= n < k implies a[n] == c[n] by {
        assert(a[n] == b[n] && b[n] == c[n]);
    }
    assert(shared(a, c, k));
    if i < j { assert(b[i] == c[i]); }
    if j < i { assert(a[j] == b[j]); }
    assert(smaller(a, c, k));
}

proof fn compare_at(a: Seq<u8>, b: Seq<u8>, i: int)
    requires shared(a, b, i),
    ensures
        before(a, b) == (a != b && !before(b, a)),
        before(b, a) == (a != b && !before(a, b)),
    decreases a.len() - i,
{
    if i < a.len() && i < b.len() && a[i] == b[i] {
        assert(shared(a, b, i + 1));
        compare_at(a, b, i + 1);
    } else {
        first_difference(a, b, i);
        first_difference(b, a, i);
        if i == a.len() && i == b.len() { assert(a =~= b); }
    }
}

pub proof fn order(a: Seq<u8>, b: Seq<u8>)
    ensures
        before(a, b) == (a != b && !before(b, a)),
        before(b, a) == (a != b && !before(a, b)),
{
    compare_at(a, b, 0);
}

}

/// A proper prefix sorts before its extensions, even when the next byte is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Ordering::Less) == before(left@, right@),
        (out == Ordering::Greater) == before(right@, left@),
        (out == Ordering::Equal) == (left@ == right@),
))]
pub fn compare(left: &[u8], right: &[u8]) -> Ordering {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant shared(left@, right@, i as int),
        decreases left@.len() - i,
    ))]
    while i < left.len() && i < right.len() {
        if left[i] != right[i] {
            #[cfg(verus_keep_ghost)]
            proof! {
                first_difference(left@, right@, i as int);
                first_difference(right@, left@, i as int);
            }
            return left[i].cmp(&right[i]);
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        first_difference(left@, right@, i as int);
        first_difference(right@, left@, i as int);
        if left@.len() == right@.len() { assert(left@ =~= right@); }
    }
    left.len().cmp(&right.len())
}
