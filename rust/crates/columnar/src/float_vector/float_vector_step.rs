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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (vector && same_element),
))]
pub(crate) fn packed_layout(vector: bool, same_element: bool) -> bool {
    vector && same_element
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (numeric || unambiguous),
))]
pub(crate) fn packed_union(numeric: bool, unambiguous: bool) -> bool {
    numeric || unambiguous
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!extended && (float || null_type)),
))]
pub(crate) fn float_leaf(extended: bool, float: bool, null_type: bool) -> bool {
    !extended && (float || null_type)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!named || equal),
))]
pub(crate) fn leg_matches(named: bool, equal: bool) -> bool {
    !named || equal
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (logical_struct && fields_fit),
))]
pub(crate) fn struct_source(logical_struct: bool, fields_fit: bool) -> bool {
    logical_struct && fields_fit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (empty || !nothing),
))]
pub(crate) fn sequence_element(empty: bool, nothing: bool) -> bool {
    empty || !nothing
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!masked || compatible),
))]
pub(crate) fn retain_masks(masked: bool, compatible: bool) -> bool {
    !masked || compatible
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (padding || (null_value && nullable)),
))]
pub(crate) fn primitive_absent(padding: bool, null_value: bool, nullable: bool) -> bool {
    padding || (null_value && nullable)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (null_component || padding),
))]
pub(crate) fn component_missing(null_component: bool, padding: bool) -> bool {
    null_component || padding
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (both_struct || (both_list && same_kind)),
))]
pub(crate) fn nested_leg(both_struct: bool, both_list: bool, same_kind: bool) -> bool {
    both_struct || (both_list && same_kind)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!same_type && !fixed),
))]
pub(crate) fn scalar_conversion(same_type: bool, fixed: bool) -> bool {
    !same_type && !fixed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match width { Some(n) => n, None => 0usize },
))]
pub(crate) fn sequence_padding(width: Option<usize>) -> usize {
    match width { Some(n) => n, None => 0 }
}

#[test]
fn empty_sequences_and_missing_primitive_values() {
    assert!(sequence_element(true, true));
    assert!(!sequence_element(false, true));
    assert_eq!(sequence_padding(None), 0);
    assert_eq!(sequence_padding(Some(3)), 3);
    assert!(primitive_absent(true, false, false));
    assert!(!primitive_absent(false, true, false));
    assert!(!retain_masks(true, false));
    assert!(retain_masks(false, false));
}
