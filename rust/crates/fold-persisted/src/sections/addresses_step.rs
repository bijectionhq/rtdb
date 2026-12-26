//! Receipt boundaries, point route validation and address section decoding.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn ledger(tag: u8) -> bool { tag == 0 }

pub open spec fn local_section(slots: usize, rows: usize, receipts: usize) -> Option<bool> {
    if slots == 0 { Some(false) } else if rows + receipts == 0 { Some(true) } else { None }
}

pub open spec fn allowed(declared: bool, out_of_order: bool) -> bool { declared && !out_of_order }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ledger(tag),
))]
pub(crate) fn is_ledger(tag: u8) -> bool {
    tag == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if lower is Some { lower.unwrap() } else { 0 },
))]
pub(crate) fn seek_start(lower: Option<usize>) -> usize {
    match lower { None => 0, Some(index) => index }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (signed && !invalid_column),
))]
pub(crate) fn accept_route(signed: bool, invalid_column: bool) -> bool {
    signed && !invalid_column
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (previous is None),
))]
pub(crate) fn fresh_route<T>(previous: Option<T>) -> bool {
    match previous { Some(_) => false, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == local_section(slots, rows, receipts),
))]
pub(crate) fn local_layout(slots: usize, rows: usize, receipts: usize) -> Option<bool> {
    if slots == 0 { Some(false) }
    else if rows == 0 && receipts == 0 { Some(true) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allowed(declared, out_of_order),
))]
pub(crate) fn accept_column(declared: bool, out_of_order: bool) -> bool {
    declared && !out_of_order
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if schema is Some && name is Some { Some((schema.unwrap(), name.unwrap())) } else { None },
))]
pub(crate) fn table_parts<T>(schema: Option<T>, name: Option<T>) -> Option<(T, T)> {
    match (schema, name) {
        (Some(x), Some(y)) => Some((x, y)),
        (None, _) | (Some(_), None) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if owner is Some && governed is Some { Some((owner.unwrap(), governed.unwrap())) } else { None },
))]
pub(crate) fn row_flags(owner: Option<u32>, governed: Option<bool>) -> Option<(u32, bool)> {
    match (owner, governed) {
        (Some(x), Some(y)) => Some((x, y)),
        (None, _) | (Some(_), None) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if wire is Some { wire.unwrap() } else { home },
))]
pub(crate) fn read_cell<T>(wire: Option<T>, home: T) -> T {
    match wire { None => home, Some(cell) => cell }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if iid is Some && digest is Some { Some((iid.unwrap(), digest.unwrap())) } else { None },
))]
pub(crate) fn point_keys<T>(iid: Option<T>, digest: Option<T>) -> Option<(T, T)> {
    match (iid, digest) {
        (Some(x), Some(y)) => Some((x, y)),
        (None, _) | (Some(_), None) => None,
    }
}
