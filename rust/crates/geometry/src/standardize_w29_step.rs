//! How two runs of coordinates are ordered, how a line reads against its own reverse, and where a closed ring starts.
//!
//! `verification/verus/w29_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The shorter of two runs that agree as far as both go comes first.
pub open spec fn lengths(left: int, right: int) -> Ordering {
    if left < right { Ordering::Less } else if left > right { Ordering::Greater } else { Ordering::Equal }
}

/// What `order` says of the items that two runs hold at `at`.
pub open spec fn paired<T, F: Fn(&T, &T) -> Ordering>(order: F, left: Seq<T>, right: Seq<T>, at: int, said: Ordering) -> bool {
    call_ensures(order, (&left[at], &right[at]), said)
}

/// What `order` says of the item at `at` and the one as far from the end.
pub open spec fn mirrored<T, F: Fn(&T, &T) -> Ordering>(order: F, items: Seq<T>, at: int, said: Ordering) -> bool {
    call_ensures(order, (&items[at], &items[items.len() - 1 - at]), said)
}

/// `order` puts items in the order of their ranks.
pub open spec fn ranks<T, F: Fn(&T, &T) -> Ordering>(order: F, rank: spec_fn(T) -> int) -> bool {
    forall|a: &T, b: &T, said: Ordering| #[trigger] call_ensures(order, (a, b), said)
        ==> (said == Ordering::Greater <==> rank(*b) < rank(*a))
}

/// Of the first `count` items none ranks below the one at `held`, and those before it rank above it.
pub open spec fn first_of_least<T>(rank: spec_fn(T) -> int, items: Seq<T>, count: int, held: int) -> bool {
    forall|at: int| 0 <= at < count ==> {
        &&& rank(items[held]) <= rank(#[trigger] items[at])
        &&& at < held ==> rank(items[held]) < rank(items[at])
    }
}

}

/// The order of two runs that agree as far as both go.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lengths(left as int, right as int)))]
pub(crate) fn by_length(left: usize, right: usize) -> Ordering {
    if left < right {
        Ordering::Less
    } else if left > right {
        Ordering::Greater
    } else {
        Ordering::Equal
    }
}

/// The first two items that differ decide between two runs. Where none differ, their lengths do.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|a: &T, b: &T| #[trigger] call_requires(order, (a, b)),
    ensures
        (exists|at: int| 0 <= at < left@.len() && at < right@.len() && out != Ordering::Equal
            && #[trigger] paired(order, left@, right@, at, out)
            && forall|before: int| 0 <= before < at ==> #[trigger] paired(order, left@, right@, before, Ordering::Equal))
        || (out == lengths(left@.len() as int, right@.len() as int)
            && forall|at: int| 0 <= at < left@.len() && at < right@.len()
                ==> #[trigger] paired(order, left@, right@, at, Ordering::Equal)),
))]
#[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, reason = "Verus proves the sum in range and every index in bounds.")]
pub(crate) fn lexicographic<T, F: Fn(&T, &T) -> Ordering>(left: &[T], right: &[T], order: F) -> Ordering {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= left@.len(),
            at <= right@.len(),
            forall|a: &T, b: &T| #[trigger] call_requires(order, (a, b)),
            forall|before: int| 0 <= before < at ==> #[trigger] paired(order, left@, right@, before, Ordering::Equal),
        decreases left@.len() - at,
    ))]
    while at < left.len() && at < right.len() {
        let said = order(&left[at], &right[at]);
        #[cfg(verus_keep_ghost)]
        proof! { assert(paired(order, left@, right@, at as int, said)); }
        if !matches!(said, Ordering::Equal) {
            return said;
        }
        at += 1;
    }
    by_length(left.len(), right.len())
}

/// How a run compares with itself read from its end. `Equal` says that both ways read the same.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|a: &T, b: &T| #[trigger] call_requires(order, (a, b)),
    ensures
        out != Ordering::Equal ==> exists|at: int| 0 <= at < items@.len()
            && #[trigger] mirrored(order, items@, at, out)
            && forall|before: int| 0 <= before < at ==> #[trigger] mirrored(order, items@, before, Ordering::Equal),
        out == Ordering::Equal ==> forall|at: int| 0 <= at < items@.len()
            ==> #[trigger] mirrored(order, items@, at, Ordering::Equal),
))]
#[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, reason = "Verus proves the sums in range and every index in bounds.")]
pub(crate) fn against_reverse<T, F: Fn(&T, &T) -> Ordering>(items: &[T], order: F) -> Ordering {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= items@.len(),
            forall|a: &T, b: &T| #[trigger] call_requires(order, (a, b)),
            forall|before: int| 0 <= before < at ==> #[trigger] mirrored(order, items@, before, Ordering::Equal),
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        let told = order(&items[at], &items[items.len() - 1 - at]);
        #[cfg(verus_keep_ghost)]
        proof! { assert(mirrored(order, items@, at as int, told)); }
        if !matches!(told, Ordering::Equal) {
            return told;
        }
        at += 1;
    }
    Ordering::Equal
}

/// An empty member comes before every one that has coordinates, and `order` decides between two that have.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|a: &T, b: &T| #[trigger] call_requires(order, (a, b)),
    ensures match (left, right) {
        (Some(a), Some(b)) => call_ensures(order, (a, b), out),
        (None, None) => out == Ordering::Equal,
        (None, Some(_)) => out == Ordering::Less,
        (Some(_), None) => out == Ordering::Greater,
    },
))]
pub(crate) fn empty_first<T, F: Fn(&T, &T) -> Ordering>(left: Option<&T>, right: Option<&T>, order: F) -> Ordering {
    match (left, right) {
        (Some(a), Some(b)) => order(a, b),
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
    }
}

/// How many positions of a closed ring are its own, since the last one repeats the first. An empty ring has none to turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    positions == 0 ==> out is None,
    positions > 0 ==> out == Some((positions - 1) as usize),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the difference in range.")]
pub(crate) fn own_positions(positions: usize) -> Option<usize> {
    if positions == 0 { None } else { Some(positions - 1) }
}

/// The first place of a least item, where `order` follows some rank. `None` says that there is no item.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|a: &T, b: &T| #[trigger] call_requires(order, (a, b)),
    ensures
        out is None <==> items@.len() == 0,
        out matches Some(least) ==> least < items@.len()
            && forall|rank: spec_fn(T) -> int| #[trigger] ranks(order, rank)
                ==> first_of_least(rank, items@, items@.len() as int, least as int),
))]
#[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, clippy::len_zero, reason = "Verus proves the sum in range and every index in bounds.")]
pub(crate) fn first_least<T, F: Fn(&T, &T) -> Ordering>(items: &[T], order: F) -> Option<usize> {
    if items.len() == 0 {
        return None;
    }
    let mut held: usize = 0;
    let mut at: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            held < at <= items@.len(),
            forall|a: &T, b: &T| #[trigger] call_requires(order, (a, b)),
            forall|rank: spec_fn(T) -> int| #[trigger] ranks(order, rank)
                ==> first_of_least(rank, items@, at as int, held as int),
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        let said = order(&items[held], &items[at]);
        if matches!(said, Ordering::Greater) {
            held = at;
        }
        at += 1;
    }
    Some(held)
}
