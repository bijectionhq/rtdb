//! Arrow slice bounds, child nullability and schema adaptation.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn can_descend(depth: usize, limit: usize) -> bool {
    depth <= limit && depth < usize::MAX
}

pub open spec fn window(empty: bool, first: usize, last: usize) -> (usize, usize) {
    if !empty { (first, last) } else { (0, 0) }
}

pub open spec fn reuse_runs(start: usize, count: usize, total: usize, last: usize, end: usize) -> bool {
    count == total && last == end && start == 0
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some <==> can_descend(depth, limit)),
        out is Some ==> out->0 == depth + 1,
))]
pub(crate) fn next_depth(depth: usize, limit: usize) -> Option<usize> {
    if depth > limit || depth == usize::MAX { None } else { Some(depth + 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (parent || dense),
))]
pub(crate) fn union_may_be_empty(parent: bool, dense: bool) -> bool {
    parent || dense
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (parent || width == 0),
))]
pub(crate) fn list_may_be_empty(parent: bool, width: i32) -> bool {
    parent || width == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if is_struct { 0 } else { offset },
))]
pub(crate) fn child_offset(is_struct: bool, offset: usize) -> usize {
    if is_struct { 0 } else { offset }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == window(empty, first, last),
))]
pub(crate) fn list_window(empty: bool, first: usize, last: usize) -> (usize, usize) {
    if empty { (0, 0) } else { (first, last) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> reuse_runs(start, count, total, last, end),
))]
pub(crate) fn whole_runs(start: usize, count: usize, total: usize, last: usize, end: usize) -> bool {
    start == 0 && count == total && last == end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (enabled && bytes == 0),
))]
pub(crate) fn strip_zone(enabled: bool, bytes: usize) -> bool {
    enabled && bytes == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (actual == target),
))]
pub(crate) fn same_arity(actual: usize, target: usize) -> bool {
    actual == target
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (declared || (child && dense_null)),
))]
pub(crate) fn nullable(declared: bool, child: bool, dense_null: bool) -> bool {
    declared || (child && dense_null)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (before == after && same_type),
))]
pub(crate) fn reuse_field(before: bool, after: bool, same_type: bool) -> bool {
    before == after && same_type
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable || null_type),
))]
pub(crate) fn nullable_leg(nullable: bool, null_type: bool) -> bool {
    nullable || null_type
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (entries && index == 0),
))]
pub(crate) fn map_key(entries: bool, index: usize) -> bool {
    entries && index == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (base == 0),
))]
pub(crate) fn reuse_offsets(base: usize) -> bool {
    base == 0
}
