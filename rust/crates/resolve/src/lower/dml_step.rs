//! Patch boundaries, gap ordering and write column selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bound(start: bool) -> i64 {
    if start { i64::MIN } else { i64::MAX }
}

pub open spec fn clock_call(current: bool, arity: usize) -> bool {
    current && arity == 0
}

pub open spec fn transparent(zoned: bool, precision: bool, clock: bool) -> bool {
    zoned && !precision && clock
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (system_id != Some(false)),
))]
pub(crate) fn content_column(system_id: Option<bool>) -> bool {
    match system_id { None => true, Some(id) => id }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> field == document,
))]
pub(crate) fn gap_document(field: u32, document: u32) -> bool {
    field == document
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == iid, out@[1] == start,
))]
pub(crate) fn gap_order<T>(iid: T, start: T) -> [T; 2] {
    [iid, start]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == prior, out@[1] == changes,
))]
pub(crate) fn patch_arguments<T>(prior: T, changes: T) -> [T; 2] {
    [prior, changes]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(start),
))]
pub(crate) fn unbounded(start: bool) -> i64 {
    if !start { i64::MAX } else { i64::MIN }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> clock_call(current, arity),
))]
pub(crate) fn current_call(current: bool, arity: usize) -> bool {
    arity == 0 && current
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> transparent(zoned, precision, clock),
))]
pub(crate) fn current_cast(zoned: bool, precision: bool, clock: bool) -> bool {
    clock && zoned && !precision
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named && writable),
))]
pub(crate) fn selected(named: bool, writable: bool) -> bool {
    writable && named
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (writable && !metadata),
))]
pub(crate) fn document_field(writable: bool, metadata: bool) -> bool {
    writable && !metadata
}
