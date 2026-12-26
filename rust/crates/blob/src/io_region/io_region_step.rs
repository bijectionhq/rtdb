//! Read context joins, guard identity, cancellation and region admission.
//! Mounted by `verification/verus/w13_c03_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn successor(id: u64) -> Option<u64> {
    if id == u64::MAX { None } else { Some((id + 1) as u64) }
}

pub open spec fn owns(entry: u64, guard: u64) -> bool {
    entry == guard
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if raises { incoming } else { current },
))]
pub(crate) fn merged_class<T>(current: T, incoming: T, raises: bool) -> T {
    if raises { incoming } else { current }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == match (first, second) {
            (Some(a), Some(b)) => Err((a, b)),
            (Some(a), None) => Ok(Some(a)),
            (None, other) => Ok(other),
        },
))]
pub(crate) fn lease_pair<T>(first: Option<T>, second: Option<T>) -> Result<Option<T>, (T, T)> {
    match (first, second) {
        (Some(a), Some(b)) => Err((a, b)),
        (Some(a), None) => Ok(Some(a)),
        (None, other) => Ok(other),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (if same { None } else { Some(parent) }),
))]
pub(crate) fn distinct_parent<T>(parent: T, same: bool) -> Option<T> {
    if same { None } else { Some(parent) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == successor(id),
))]
pub(crate) fn next_guard(id: u64) -> Option<u64> {
    id.checked_add(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == owns(entry, guard),
))]
pub(crate) fn guard_matches(entry: u64, guard: u64) -> bool {
    guard == entry
}

#[allow(clippy::indexing_slicing, reason = "The length guard proves the index is in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Some(i) => i < entries@.len() && entries@[i as int].0 == guard
                && forall|j: int| 0 <= j < i ==> (#[trigger] entries@[j]).0 != guard,
            None => forall|j: int| 0 <= j < entries@.len() ==> (#[trigger] entries@[j]).0 != guard,
        },
))]
pub(crate) fn guard_index<T>(entries: &[(u64, T)], guard: u64) -> Option<usize> {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= entries@.len(),
            forall|j: int| 0 <= j < i ==> (#[trigger] entries@[j]).0 != guard,
        decreases entries@.len() - i,
    ))]
    while i < entries.len() {
        if guard_matches(entries[i].0, guard) { return Some(i); }
        i += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (signals == 0),
))]
pub(crate) fn unrestricted(signals: usize) -> bool {
    signals == 0
}

#[allow(clippy::indexing_slicing, reason = "The length guard proves the index is in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Some(signal) => signals@.len() == 1 && *signal == signals@[0],
            None => signals@.len() != 1,
        },
))]
pub(crate) fn sole_signal<'a, T>(signals: &'a [T]) -> Option<&'a T> {
    if signals.len() == 1 { Some(&signals[0]) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if closed { Err(()) } else { Ok(parent) },
))]
pub(crate) fn admission_parent<T>(closed: bool, parent: Option<T>) -> Result<Option<T>, ()> {
    if closed { Err(()) } else { Ok(parent) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (if child { None } else { lease }),
))]
pub(crate) fn root_lease<T>(child: bool, lease: Option<T>) -> Option<T> {
    if child { None } else { lease }
}
