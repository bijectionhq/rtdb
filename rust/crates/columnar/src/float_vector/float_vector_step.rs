//! Float vector routing, component sizing and null propagation.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn allows_missing(padding: bool, null_row: bool, nullable: bool) -> bool {
    padding || (null_row && nullable)
}

pub open spec fn null_target(null_type: bool, nullable: bool) -> bool {
    null_type && nullable
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable || empty),
))]
pub(crate) fn empty_storage(nullable: bool, empty: bool) -> bool {
    nullable || empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (masked || logical_null),
))]
pub(crate) fn component_null(masked: bool, logical_null: bool) -> bool {
    masked || logical_null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable && !extended),
))]
pub(crate) fn float_null_leg(nullable: bool, extended: bool) -> bool {
    nullable && !extended
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (scalar || nested),
))]
pub(crate) fn supports_relayout(scalar: bool, nested: bool) -> bool {
    scalar || nested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> null_target(null_type, nullable),
))]
pub(crate) fn null_target_leg(null_type: bool, nullable: bool) -> bool {
    null_type && nullable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> allows_missing(padding, null_row, nullable),
))]
pub(crate) fn missing_row(padding: bool, null_row: bool, nullable: bool) -> bool {
    padding || (null_row && nullable)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if native { 32usize } else { 512usize },
))]
pub(crate) fn component_bytes(native: bool) -> usize {
    if native { 32 } else { 512 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_kind && (width is None || width == Some(length))),
))]
pub(crate) fn sequence_matches(same_kind: bool, width: Option<usize>, length: usize) -> bool {
    same_kind && match width { Some(n) => n == length, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nulls == 0 && null_keys == 0),
))]
pub(crate) fn valid_entries(nulls: usize, null_keys: usize) -> bool {
    nulls == 0 && null_keys == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires width is None || (width matches Some(n) && n >= 0),
    ensures out == match width { Some(n) => n as usize, None => 0usize },
))]
pub(crate) fn padding_width(width: Option<i32>) -> usize {
    match width { Some(n) => n as usize, None => 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (vector_layout && !nested),
))]
pub(crate) fn native_vectors(vector_layout: bool, nested: bool) -> bool {
    vector_layout && !nested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (null_type || !nullable),
))]
pub(crate) fn mask_leg(null_type: bool, nullable: bool) -> bool {
    null_type || !nullable
}
