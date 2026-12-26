//! Coordinates and evidence available from a terminal segment or its checked successor.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Evidence<T> {
    Observed { segment: T, id: u128, base: u64 },
    Named { id: u128, base: u64 },
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn coordinates<T>(source: Evidence<T>) -> (u128, u64) {
    match source {
        Evidence::Observed { id, base, .. } => (id, base),
        Evidence::Named { id, base } => (id, base),
    }
}

pub(crate) open spec fn description<T>(source: Evidence<T>) -> Option<T> {
    match source {
        Evidence::Observed { segment, .. } => Some(segment),
        Evidence::Named { .. } => None,
    }
}

pub(crate) open spec fn gap(absent: bool, silent: bool) -> bool {
    silent || absent
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> gap(absent, silent),
))]
pub(crate) fn no_description(absent: bool, silent: bool) -> bool {
    absent || silent
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures coordinates(out) == (id, base), description(out) == Some(segment),
))]
pub(crate) fn observed<T>(segment: T, id: u128, base: u64) -> Evidence<T> {
    Evidence::Observed { segment, id, base }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures coordinates(out) == (id, base), description(out) is None,
))]
pub(crate) fn named<T>(id: u128, base: u64) -> Evidence<T> {
    Evidence::Named { id, base }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == coordinates(source).0,
))]
pub(crate) fn identity<T>(source: Evidence<T>) -> u128 {
    match source {
        Evidence::Observed { id, .. } => id,
        Evidence::Named { id, .. } => id,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == coordinates(source).1,
))]
pub(crate) fn start<T>(source: Evidence<T>) -> u64 {
    match source {
        Evidence::Observed { base, .. } => base,
        Evidence::Named { base, .. } => base,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == description(source),
))]
pub(crate) fn genesis<T>(source: Evidence<T>) -> Option<T> {
    match source {
        Evidence::Named { .. } => None,
        Evidence::Observed { segment, id: _, base: _ } => Some(segment),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_header { Some(segment) } else { None },
))]
pub(crate) fn checked<T>(segment: T, same_header: bool) -> Option<T> {
    if same_header { Some(segment) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if missing { Ok(()) } else { Err(error) },
))]
pub(crate) fn fallback<E>(error: E, missing: bool) -> Result<(), E> {
    if missing { Ok(()) } else { Err(error) }
}
