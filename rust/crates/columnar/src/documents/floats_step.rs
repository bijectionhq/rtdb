//! Float layout admission, copy reservations and list padding.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn agrees(declared: Option<bool>) -> bool {
    declared != Some(false)
}

pub open spec fn offsets(width: Option<usize>) -> bool {
    width is None
}

pub open spec fn advance(width: Option<usize>) -> usize {
    match width { Some(n) => n, None => 0 }
}

pub open spec fn allocation(rows: int, size: int) -> int {
    rows * size + 4096
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (metadata == 0),
))]
pub(crate) fn bare_field(metadata: usize) -> bool {
    metadata == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (number || (null && nullable)),
))]
pub(crate) fn float_leaf(number: bool, null: bool, nullable: bool) -> bool {
    number || (null && nullable)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (agrees(declared)),
))]
pub(crate) fn direct_layout(declared: Option<bool>) -> bool {
    match declared { None => true, Some(equal) => equal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (exact || nullable_match),
))]
pub(crate) fn type_compatible(exact: bool, nullable_match: bool) -> bool {
    exact || nullable_match
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (source == target),
))]
pub(crate) fn fixed_leg(source: i32, target: i32) -> bool {
    source == target
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if width < 0 { None } else { Some(width as usize) },
))]
pub(crate) fn list_width(width: i32) -> Option<usize> {
    if width >= 0 { Some(width as usize) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (source == target),
))]
pub(crate) fn same_layout(source: Option<usize>, target: Option<usize>) -> bool {
    match (source, target) {
        (None, None) => true,
        (Some(a), Some(b)) => a == b,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == advance(width),
))]
pub(crate) fn masked_children(width: Option<usize>) -> usize {
    match width { None => 0, Some(size) => size }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == offsets(width),
))]
pub(crate) fn needs_offsets(width: Option<usize>) -> bool {
    width.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> allocation(rows as int, size as int) <= usize::MAX,
        out matches Some(total) ==> total as int == allocation(rows as int, size as int),
))]
pub(crate) fn copy_reservation(rows: usize, size: usize) -> Option<usize> {
    match rows.checked_mul(size) {
        Some(bytes) => bytes.checked_add(4096),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (undeclared && unambiguous),
))]
pub(crate) fn infer_layout(undeclared: bool, unambiguous: bool) -> bool {
    undeclared && unambiguous
}
