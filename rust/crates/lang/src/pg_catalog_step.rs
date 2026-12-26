//! Relation lookup precedence, name visibility and allocation limits.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn preferred(first: Option<i32>, next: Option<i32>) -> Option<i32> {
    match first { Some(id) => Some(id), None => next }
}

pub open spec fn visible(system: bool, public_schema: bool) -> bool {
    system || public_schema
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> candidate == requested,
))]
pub(crate) fn same_oid(candidate: i32, requested: i32) -> bool {
    candidate == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> schema_matches == Some(true),
))]
pub(crate) fn explicit_hit(schema_matches: Option<bool>) -> bool {
    matches!(schema_matches, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!qualified && in_schema),
))]
pub(crate) fn implicit_hit(qualified: bool, in_schema: bool) -> bool {
    in_schema && !qualified
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == preferred(first, next),
))]
pub(crate) fn prefer(first: Option<i32>, next: Option<i32>) -> Option<i32> {
    match first {
        Some(id) => Some(id),
        None => next,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if schema + table + 256 <= usize::MAX {
        Some((schema + table + 256) as usize)
    } else { None },
))]
pub(crate) fn relation_bytes(schema: usize, table: usize) -> Option<usize> {
    match schema.checked_add(table) {
        Some(bytes) => bytes.checked_add(256),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !visible(system, public_schema),
))]
pub(crate) fn needs_schema(system: bool, public_schema: bool) -> bool {
    !system && !public_schema
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (system && listed),
))]
pub(crate) fn procedure_known(system: bool, listed: bool) -> bool {
    system && listed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> found is Some,
))]
pub(crate) fn path_hit(found: Option<i32>) -> bool {
    found.is_some()
}
