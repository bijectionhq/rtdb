//! Document field merging, missing cells and struct backfill.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn optional(present: usize, length: usize) -> bool {
    present == 0 || present < length
}

pub open spec fn widen(nullable: bool, missing: bool) -> bool {
    missing || nullable
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> optional(present, length),
))]
pub(crate) fn needs_nulls(present: usize, length: usize) -> bool {
    present < length || present == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_type && same_metadata),
))]
pub(crate) fn same_layout(same_type: bool, same_metadata: bool) -> bool {
    same_type && same_metadata
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> widen(nullable, missing),
))]
pub(crate) fn nullable_field(nullable: bool, missing: bool) -> bool {
    nullable || missing
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (null_type && nullable),
))]
pub(crate) fn null_placeholder(null_type: bool, nullable: bool) -> bool {
    null_type && nullable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable && union),
))]
pub(crate) fn rewrite_union(nullable: bool, union: bool) -> bool {
    nullable && union
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!null_type || union),
))]
pub(crate) fn relayout_source(null_type: bool, union: bool) -> bool {
    !null_type || union
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (selected && (!null_type || same_type)),
))]
pub(crate) fn selection_funded(selected: bool, null_type: bool, same_type: bool) -> bool {
    selected && (!null_type || same_type)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!nullable || null_type),
))]
pub(crate) fn leg_supported(nullable: bool, null_type: bool) -> bool {
    !nullable || null_type
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows <= 128),
))]
pub(crate) fn pack_null_bytes(rows: usize) -> bool {
    rows <= 128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (row < first && !parent_nullable),
))]
pub(crate) fn backfill_null(row: usize, first: usize, parent_nullable: bool) -> bool {
    row < first && !parent_nullable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_null && !already_optional),
))]
pub(crate) fn widen_child(has_null: bool, already_optional: bool) -> bool {
    has_null && !already_optional
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unencoded && arrow && (selectable || exact)),
))]
pub(crate) fn gather_layout(unencoded: bool, arrow: bool, selectable: bool, exact: bool) -> bool {
    unencoded && arrow && (selectable || exact)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same && !null),
))]
pub(crate) fn exact_present(same: bool, null: bool) -> bool {
    same && !null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!bottom && observable),
))]
pub(crate) fn observe_candidate(bottom: bool, observable: bool) -> bool {
    !bottom && observable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (exact || selectable),
))]
pub(crate) fn source_visible(exact: bool, selectable: bool) -> bool {
    exact || selectable
}

#[test]
fn exact_structs_still_require_arrow_and_presence() {
    assert!(gather_layout(true, true, false, true));
    assert!(!gather_layout(true, false, false, true));
    assert!(!gather_layout(false, true, true, true));
    assert!(!exact_present(true, true));
    assert!(!observe_candidate(true, true));
}
