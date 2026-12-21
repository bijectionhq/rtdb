#![allow(unexpected_cfgs)]

//! Primary order shared by row queries, cursor admission and Count pages.

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub type Coordinate = (Seq<u8>, i64);

pub open spec fn shared(a: Seq<u8>, b: Seq<u8>, stop: int) -> bool {
    0 <= stop <= a.len() && stop <= b.len()
        && forall|i: int| 0 <= i < stop ==> a[i] == b[i]
}

pub open spec fn smaller(a: Coordinate, b: Coordinate, i: int) -> bool {
    if i == a.0.len() {
        i < b.0.len() || (i == b.0.len() && a.1 < b.1)
    } else {
        i < b.0.len() && a.0[i] < b.0[i]
    }
}

pub open spec fn before(a: Coordinate, b: Coordinate) -> bool {
    exists|i: int| #[trigger] shared(a.0, b.0, i) && smaller(a, b, i)
}

pub open spec fn precedes_in(reverse: bool, a: Coordinate, b: Coordinate) -> bool {
    before((if reverse { b.0 } else { a.0 }, a.1), (if reverse { a.0 } else { b.0 }, b.1))
}

pub(super) proof fn first_difference(a: Coordinate, b: Coordinate, i: int)
    requires
        shared(a.0, b.0, i),
        i == a.0.len() || i == b.0.len() || a.0[i] != b.0[i],
    ensures before(a, b) == smaller(a, b, i),
{
    if before(a, b) {
        let j = choose|j: int| #[trigger] shared(a.0, b.0, j) && smaller(a, b, j);
        if j < i { assert(a.0[j] == b.0[j]); }
        if i < j { assert(a.0[i] == b.0[i]); }
        assert(i == j);
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Ordering::Less) == before((left@, from), (right@, at)),
        (out == Ordering::Greater) == before((right@, at), (left@, from)),
        (out == Ordering::Equal) == (left@ == right@ && from == at),
))]
fn compare(left: &[u8], from: i64, right: &[u8], at: i64) -> Ordering {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant shared(left@, right@, i as int),
        decreases left@.len() - i,
    ))]
    while i < left.len() && i < right.len() {
        if left[i] != right[i] {
            #[cfg(verus_keep_ghost)]
            proof! {
                first_difference((left@, from), (right@, at), i as int);
                first_difference((right@, at), (left@, from), i as int);
            }
            return left[i].cmp(&right[i]);
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        first_difference((left@, from), (right@, at), i as int);
        first_difference((right@, at), (left@, from), i as int);
        if left@.len() == right@.len() { assert(left@ =~= right@); }
    }
    if left.len() == right.len() { from.cmp(&at) } else { left.len().cmp(&right.len()) }
}

/// Compare a candidate with a row or exclusive cursor. A key-only bound
/// covers the whole key. Reversing keys never reverses slices within a key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Ordering::Less) == precedes_in(
            reverse, (key@, from), (cursor.0@, cursor.1.unwrap_or(from)),
        ),
        (out == Ordering::Greater) == precedes_in(
            reverse, (cursor.0@, cursor.1.unwrap_or(from)), (key@, from),
        ),
        (out == Ordering::Equal) == (key@ == cursor.0@ && from == cursor.1.unwrap_or(from)),
        key@ == cursor.0@ ==> ((out == Ordering::Greater) == (cursor.1 matches Some(at) && from > at)),
))]
pub fn primary_cmp(
    reverse: bool, key: &[u8], from: i64, cursor: (&[u8], Option<i64>),
) -> Ordering {
    let (bound, start) = cursor;
    let at = match start { Some(time) => time, None => from };
    #[cfg(verus_keep_ghost)]
    proof! {
        if key@ == bound@ {
            first_difference((key@, at), (key@, from), key@.len() as int);
        }
    }
    if reverse { compare(bound, from, key, at) } else { compare(key, from, bound, at) }
}
