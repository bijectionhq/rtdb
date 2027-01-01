//! Projection order and set union for manifests shared by current and birth roots.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Source {
    Roots,
    Births,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Union {
    Keep,
    Adopt,
    IntoHeld,
    IntoAdded,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn initial(roots: usize, births: usize) -> Option<Source> {
    if roots > 0 { Some(Source::Roots) }
    else if births > 0 { Some(Source::Births) }
    else { None }
}

pub(crate) open spec fn following(source: Source, births: usize) -> Option<Source> {
    if source is Roots && births > 0 { Some(Source::Births) } else { None }
}

pub(crate) open spec fn union_of(held: usize, added: usize) -> Union {
    if added == 0 { Union::Keep }
    else if held == 0 { Union::Adopt }
    else if held < added { Union::IntoAdded }
    else { Union::IntoHeld }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> entries > 0,
))]
pub(crate) fn populated(entries: usize) -> bool {
    entries != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == initial(roots, births),
))]
pub(crate) fn first_source(roots: usize, births: usize) -> Option<Source> {
    if populated(roots) { Some(Source::Roots) }
    else if populated(births) { Some(Source::Births) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == following(source, births),
))]
pub(crate) fn next_source(source: Source, births: usize) -> Option<Source> {
    match source {
        Source::Roots if populated(births) => Some(Source::Births),
        Source::Roots | Source::Births => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (roots > 0 || births > 0),
))]
pub(crate) fn needs_copy(roots: usize, births: usize) -> bool {
    matches!(first_source(roots, births), Some(_))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> added == 0,
))]
pub(crate) fn keep_held(added: usize) -> bool {
    added == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held == 0,
))]
pub(crate) fn can_adopt(held: usize) -> bool {
    held == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held < added,
))]
pub(crate) fn larger_incoming(held: usize, added: usize) -> bool {
    added > held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == union_of(held, added),
))]
pub(crate) fn union_plan(held: usize, added: usize) -> Union {
    if keep_held(added) { Union::Keep }
    else if can_adopt(held) { Union::Adopt }
    else if larger_incoming(held, added) { Union::IntoAdded }
    else { Union::IntoHeld }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if source is Roots { roots } else { births },
))]
pub(crate) fn inventory_for<T>(source: Source, roots: T, births: T) -> T {
    match source { Source::Roots => roots, Source::Births => births }
}

/// A loaded manifest supplies a missing inventory even when the candidate is absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (current.is_none() || (hit && current == Some(false))),
))]
pub(crate) fn needs_projection(current: Option<bool>, hit: bool) -> bool {
    match current {
        None => true,
        Some(present) => hit && !present,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (hit && empty),
))]
pub(crate) fn insert_candidate(hit: bool, empty: bool) -> bool {
    hit && empty
}
