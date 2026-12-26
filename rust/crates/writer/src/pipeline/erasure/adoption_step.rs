//! A projected lineage needs indexed child links only up to the required ancestor.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn pending(required: Option<u128>, node: u128) -> Option<u128> {
    if required == Some(node) { None } else { required }
}

pub open spec fn admitted(required: Option<u128>, child: Option<bool>) -> bool {
    required is None || child == Some(true)
}

pub open spec fn project(bound: u64, inherited: u64) -> u64 {
    if inherited < bound { inherited } else { bound }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (probes == 0),
))]
pub(crate) fn empty_evidence(probes: usize) -> bool {
    probes == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == pending(required, database),
))]
pub(crate) fn start_path(required: Option<u128>, database: u128) -> Option<u128> {
    remaining(required, database)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (required is Some),
))]
pub(crate) fn needs_child(required: Option<u128>) -> bool {
    required.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admitted(required, child),
))]
pub(crate) fn accepts_edge(required: Option<u128>, child: Option<bool>) -> bool {
    required.is_none() || child == Some(true)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == pending(required, parent),
))]
pub(crate) fn remaining(required: Option<u128>, parent: u128) -> Option<u128> {
    if required == Some(parent) { None } else { required }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == project(bound, inherited),
))]
pub(crate) fn project_cut(bound: u64, inherited: u64) -> u64 {
    if bound <= inherited { bound } else { inherited }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if admitted(required, child) {
        Some((pending(required, parent), project(bound, inherited)))
    } else { None },
))]
pub(crate) fn parent_step(required: Option<u128>, child: Option<bool>, parent: u128, bound: u64, inherited: u64) -> Option<(Option<u128>, u64)> {
    if accepts_edge(required, child) {
        Some((remaining(required, parent), project_cut(bound, inherited)))
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if required is None { Some(path) } else { None },
))]
pub(crate) fn finish_path<T>(required: Option<u128>, path: T) -> Option<T> {
    if required.is_none() { Some(path) } else { None }
}
