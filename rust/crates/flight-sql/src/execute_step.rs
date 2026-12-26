//! Flight SQL cut binding, slice routing and ticket admission.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn slices(confined: bool, parallelism: u32) -> u32 {
    if confined { parallelism } else { 1 }
}

pub open spec fn partitioned(requested: bool, count: u32, resume: bool) -> bool {
    !resume && (requested || count > 1)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == slices(confinable, parallelism),
))]
pub(crate) fn slice_count(confinable: bool, parallelism: u32) -> u32 {
    if confinable { parallelism } else { 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if confined && has_range { Some(true) }
        else if count == 1 { Some(false) } else { None },
))]
pub(crate) fn slice_scan(confined: bool, has_range: bool, count: u32) -> Option<bool> {
    if confined && has_range {
        Some(true)
    } else if count == 1 {
        Some(false)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (framed <= limit),
))]
pub(crate) fn ticket_fits(framed: usize, limit: usize) -> bool {
    framed <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (matches_cut is None || (matches_cut == Some(true) && !resume)),
))]
pub(crate) fn cut_compatible(matches_cut: Option<bool>, resume: bool) -> bool {
    match matches_cut {
        None => true,
        Some(same) => same && !resume,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (partitioned(requested, count, resume)),
))]
pub(crate) fn partition_answer(requested: bool, count: u32, resume: bool) -> bool {
    (requested || count > 1) && !resume
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (locations == 0 ==> out == 0),
        (locations > 0 ==> out < locations && out == index % locations),
))]
pub(crate) fn location_slot(index: usize, locations: usize) -> usize {
    if locations == 0 { 0 } else { index % locations }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!partition || exact),
))]
pub(crate) fn stateless_cut(partition: bool, exact: bool) -> bool {
    !partition || exact
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!params && show && !reads && !reserved),
))]
pub(crate) fn inline_inspection(params: bool, show: bool, reads: bool, reserved: bool) -> bool {
    !params && show && !reads && !reserved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (analytical && absent && available),
))]
pub(crate) fn stateless_fallback(analytical: bool, absent: bool, available: bool) -> bool {
    analytical && absent && available
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (columns > 0),
))]
pub(crate) fn has_arguments(columns: usize) -> bool {
    columns > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (expected is None || expected == Some(actual)),
))]
pub(crate) fn database_matches(expected: Option<u128>, actual: u128) -> bool {
    match expected {
        None => true,
        Some(id) => id == actual,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (matches_scope != Some(false)),
))]
pub(crate) fn scope_allowed(matches_scope: Option<bool>) -> bool {
    match matches_scope {
        None => true,
        Some(equal) => equal,
    }
}
