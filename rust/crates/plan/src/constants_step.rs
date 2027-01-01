//! Parameter allocation, expression eligibility and restoration for statement constants.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn first(parameters: usize, bound_end: usize) -> usize {
    if parameters > bound_end { parameters } else { bound_end }
}

pub open spec fn successor(index: usize) -> Option<usize> {
    if index < usize::MAX { Some((index + 1) as usize) } else { None }
}

pub open spec fn leaked(start: usize, last: Option<usize>) -> bool {
    last is Some && last->Some_0 >= start
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == first(parameters, bound_end),
))]
pub(crate) fn first_slot(parameters: usize, bound_end: usize) -> usize {
    if parameters >= bound_end { parameters } else { bound_end }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == successor(index),
))]
pub(crate) fn advance(index: usize) -> Option<usize> {
    if index == usize::MAX { None } else { Some(index + 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (leaked(first, last)),
))]
pub(crate) fn escaped(first: usize, last: Option<usize>) -> bool {
    match last { Some(index) => index >= first, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (independent && !reads_row && !bound),
))]
pub(crate) fn row_independent(independent: bool, reads_row: bool, bound: bool) -> bool {
    independent && !reads_row && !bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!failed && !parameter),
))]
pub(crate) fn inspect(failed: bool, parameter: bool) -> bool {
    !failed && !parameter
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first <= index && index < next),
))]
pub(crate) fn allocated(index: usize, first: usize, next: usize) -> bool {
    index >= first && index < next
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (predicate || (values && candidates)),
))]
pub(crate) fn rewrite_input(predicate: bool, values: bool, candidates: bool) -> bool {
    predicate || (values && candidates)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (found || held),
))]
pub(crate) fn needs_restore(found: bool, held: bool) -> bool {
    found || held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !infallible ==> call_requires(stable, ()),
    ensures
        infallible ==> !out,
        !infallible ==> call_ensures(stable, (), out),
))]
pub(super) fn holdable<F: FnOnce() -> bool>(infallible: bool, stable: F) -> bool {
    if infallible { false } else { stable() }
}
