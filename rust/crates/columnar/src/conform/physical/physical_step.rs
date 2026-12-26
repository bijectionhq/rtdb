//! Physical relayout decisions for bottom, run and dense union storage.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn undefined(event: bool, bottom: bool, dense: bool) -> bool {
    event && bottom && dense
}

pub open spec fn empty_only(bottom: bool, target_bottom: bool, event: bool) -> bool {
    bottom && !target_bottom && !event
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (empty && bottom),
))]
pub(crate) fn empty_bottom(empty: bool, bottom: bool) -> bool {
    empty && bottom
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (value_leg && !inline && nulls > 0),
))]
pub(crate) fn split_validity(value_leg: bool, inline: bool, nulls: usize) -> bool {
    value_leg && !inline && nulls > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (null_type && !nullable),
))]
pub(crate) fn bottom_storage(null_type: bool, nullable: bool) -> bool {
    null_type && !nullable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> undefined(event, bottom, dense),
))]
pub(crate) fn undefined_union(event: bool, bottom: bool, dense: bool) -> bool {
    event && bottom && dense
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> empty_only(bottom, target_bottom, event),
))]
pub(crate) fn empty_only_conversion(bottom: bool, target_bottom: bool, event: bool) -> bool {
    bottom && !target_bottom && !event
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (dense_source && !encoded_target),
))]
pub(crate) fn gather_plain(dense_source: bool, encoded_target: bool) -> bool {
    dense_source && !encoded_target
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (null_source && !null_target),
))]
pub(crate) fn expand_null(null_source: bool, null_target: bool) -> bool {
    null_source && !null_target
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (target || source),
))]
pub(crate) fn result_nullable(target: bool, source: bool) -> bool {
    target || source
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_kind && same_name && (!absent || nullable)),
))]
pub(crate) fn exact_leg(same_kind: bool, same_name: bool, absent: bool, nullable: bool) -> bool {
    same_kind && same_name && (!absent || nullable)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (absent && union && !null_target && !same_layout),
))]
pub(crate) fn typed_null(absent: bool, union: bool, null_target: bool, same_layout: bool) -> bool {
    absent && union && !null_target && !same_layout
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (result && takes_nulls && !nullable && nulls != 0),
))]
pub(crate) fn redistribute_nulls(result: bool, takes_nulls: bool, nullable: bool, nulls: usize) -> bool {
    result && takes_nulls && !nullable && nulls != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (null_type || (!inline && masked)),
))]
pub(crate) fn uses_null_leg(null_type: bool, inline: bool, masked: bool) -> bool {
    null_type || (!inline && masked)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_nulls && !dedicated),
))]
pub(crate) fn inline_nulls(has_nulls: bool, dedicated: bool) -> bool {
    has_nulls && !dedicated
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!used && (!by_name || same_name)),
))]
pub(crate) fn eligible_leg(used: bool, by_name: bool, same_name: bool) -> bool {
    !used && (!by_name || same_name)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!inline || nullable),
))]
pub(crate) fn accepts_inline(inline: bool, nullable: bool) -> bool {
    !inline || nullable
}
