//! Ordered key decoding, router scope and temporal entry selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Policy {
    Present,
    Slices,
    Whole,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn scope_matches(table: bool, projection: bool, actual: u64, expected: u64) -> bool {
    table && projection && actual == expected
}

pub open spec fn sliced(specialized: bool, ordered: bool) -> bool {
    specialized || ordered
}

pub open spec fn policy(folded: bool, temporal: bool) -> Policy {
    if folded { Policy::Present } else if temporal { Policy::Slices } else { Policy::Whole }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (trailing == 0 && id > 0),
))]
pub(crate) fn complete_row(trailing: usize, id: usize) -> bool {
    trailing == 0 && id > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> len >= suffix,
        out matches Some(end) ==> end + suffix == len,
))]
pub(crate) fn key_end(len: usize, suffix: usize) -> Option<usize> {
    if len < suffix { None } else { Some(len - suffix) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> previous_matches != Some(true),
))]
pub(crate) fn distinct(previous_matches: Option<bool>) -> bool {
    !matches!(previous_matches, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> scope_matches(table, projection, actual, expected),
))]
pub(crate) fn router_scope(table: bool, projection: bool, actual: u64, expected: u64) -> bool {
    table && projection && actual == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> declared == Some(learned),
))]
pub(crate) fn vector_width(declared: Option<usize>, learned: usize) -> bool {
    match declared { Some(width) => width == learned, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> local != Some(false),
))]
pub(crate) fn applies_to_place(local: Option<bool>) -> bool {
    match local { Some(same) => same, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (present || whole),
))]
pub(crate) fn emit_unsliced(present: bool, whole: bool) -> bool {
    present || whole
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == policy(folded, temporal),
))]
pub(crate) fn slice_policy(folded: bool, temporal: bool) -> Policy {
    if folded { Policy::Present } else if temporal { Policy::Slices } else { Policy::Whole }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> sliced(specialized, ordered),
))]
pub(crate) fn uses_slices(specialized: bool, ordered: bool) -> bool {
    specialized || ordered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (total || rows),
))]
pub(crate) fn ordered_slices(total: bool, rows: bool) -> bool {
    total || rows
}
