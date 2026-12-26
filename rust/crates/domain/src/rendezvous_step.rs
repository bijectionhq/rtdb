//! Rendezvous order on cached scores and UTF-8 worker identifiers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) enum Relation {
    Before,
    Equal,
    After,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn shared(x: int, y: int) -> int {
    if x < y { x } else { y }
}

pub(super) open spec fn order(x: int, y: int) -> Relation {
    if x < y { Relation::Before } else if x > y { Relation::After } else { Relation::Equal }
}

pub(super) open spec fn reversed(r: Relation) -> Relation {
    match r {
        Relation::Before => Relation::After,
        Relation::After => Relation::Before,
        Relation::Equal => Relation::Equal,
    }
}

pub(super) open spec fn boundary(a: Seq<u8>, b: Seq<u8>, i: int) -> bool {
    0 <= i <= shared(a.len() as int, b.len() as int)
    && (forall|j: int| 0 <= j < i ==> #[trigger] a[j] == b[j])
    && (i < a.len() && i < b.len() ==> a[i] != b[i])
}

pub(super) open spec fn at_boundary(a: Seq<u8>, b: Seq<u8>, i: int) -> Relation {
    if i < a.len() && i < b.len() {
        order(a[i] as int, b[i] as int)
    } else {
        order(a.len() as int, b.len() as int)
    }
}

pub(super) open spec fn lexical(a: Seq<u8>, b: Seq<u8>, r: Relation) -> bool {
    exists|i: int| #[trigger] boundary(a, b, i) && r == at_boundary(a, b, i)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == shared(left as int, right as int),
))]
pub(super) fn common(left: usize, right: usize) -> usize {
    if left < right { left } else { right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == order(one as int, other as int),
))]
pub(super) fn byte_order(one: u8, other: u8) -> Relation {
    if one < other { Relation::Before } else if one > other { Relation::After } else { Relation::Equal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == order(left as int, right as int),
))]
pub(super) fn length_order(left: usize, right: usize) -> Relation {
    if left == right { Relation::Equal } else if left < right { Relation::Before } else { Relation::After }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures boundary(a@, b@, out as int),
))]
pub(super) fn first_difference(a: &[u8], b: &[u8]) -> usize {
    let limit = common(a.len(), b.len());
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            limit == shared(a@.len() as int, b@.len() as int),
            i <= limit,
            forall|j: int| 0 <= j < i ==> #[trigger] a@[j] == b@[j],
        decreases limit - i,
    ))]
    while i < limit {
        if a[i] != b[i] { return i; }
        i += 1;
    }
    limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures lexical(a@, b@, out),
))]
pub(super) fn compare(a: &[u8], b: &[u8]) -> Relation {
    let i = first_difference(a, b);
    if i < a.len() && i < b.len() {
        byte_order(a[i], b[i])
    } else {
        length_order(a.len(), b.len())
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reversed(r),
))]
pub(super) fn descending(r: Relation) -> Relation {
    match r {
        Relation::Before => Relation::After,
        Relation::Equal => Relation::Equal,
        Relation::After => Relation::Before,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures lexical(a@, b@, reversed(out)),
))]
pub(super) fn score_order(a: &[u8], b: &[u8]) -> Relation {
    descending(compare(a, b))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (lexical(a@, b@, reversed(out)) && !(out is Equal))
            || (lexical(a@, b@, Relation::Equal) && lexical(one@, other@, out)),
))]
pub(super) fn preference(a: &[u8], b: &[u8], one: &[u8], other: &[u8]) -> Relation {
    match score_order(a, b) {
        Relation::Equal => compare(one, other),
        Relation::Before => Relation::Before,
        Relation::After => Relation::After,
    }
}
