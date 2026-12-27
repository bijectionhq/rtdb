//! Namespace presence, ledger width and tie breaking for retry slots.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn compatible(left: bool, right: bool, a: usize, b: usize) -> bool {
    left == right && a == b
}

pub open spec fn by_presence(left: bool, right: bool) -> Option<Ordering> {
    if left && right { None }
    else if left { Some(Ordering::Greater) }
    else if right { Some(Ordering::Less) }
    else { Some(Ordering::Equal) }
}

pub open spec fn tied(order: Ordering) -> bool { order == Ordering::Equal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == name@,
))]
pub(crate) fn named_bytes(name: &[u8; 32]) -> &[u8] {
    name
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (a == b),
))]
pub(crate) fn same_width(a: usize, b: usize) -> bool {
    a == b
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left == right),
))]
pub(crate) fn same_scope_kind(left: bool, right: bool) -> bool {
    left == right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> compatible(left, right, a, b),
))]
pub(crate) fn may_match(left: bool, right: bool, a: usize, b: usize) -> bool {
    same_scope_kind(left, right) && same_width(a, b)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures Some(out) == by_presence(false, right),
))]
pub(crate) fn unnamed_left(right: bool) -> Ordering {
    if right { Ordering::Less } else { Ordering::Equal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == by_presence(true, right),
))]
pub(crate) fn named_left(right: bool) -> Option<Ordering> {
    if right { None } else { Some(Ordering::Greater) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == by_presence(left, right),
))]
pub(crate) fn scope_order(left: bool, right: bool) -> Option<Ordering> {
    if left { named_left(right) } else { Some(unnamed_left(right)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> tied(order),
))]
pub(crate) fn needs_word(order: Ordering) -> bool {
    matches!(order, Ordering::Equal)
}
