//! Admission of Arrow declarations, addresses, validity bounds and scores.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn key_size(len: usize, max: usize) -> bool {
    0 < len <= max
}

pub open spec fn score_ok(finite: bool, nonnegative: bool) -> bool {
    finite && nonnegative
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (address || temporal || origin),
))]
pub(crate) fn reserved(address: bool, temporal: bool, origin: bool) -> bool {
    address || temporal || origin
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> actual == native as int + (if ranked { 1int } else { 0int }),
))]
pub(crate) fn layout_width(actual: usize, native: usize, ranked: bool) -> bool {
    if ranked { actual > native && actual - native == 1 } else { actual == native }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same && !score),
))]
pub(crate) fn declared_name(same: bool, score: bool) -> bool {
    same && !score
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> key_size(len, max),
))]
pub(crate) fn address_width(len: usize, max: usize) -> bool {
    len != 0 && len <= max
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length matches Some(n) && key_size(n, max)),
))]
pub(crate) fn address(length: Option<usize>, max: usize) -> bool {
    match length { Some(n) => address_width(n, max), None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match start { Some(t) => t, None => i64::MIN }),
))]
pub(crate) fn valid_from(start: Option<i64>) -> i64 {
    match start { Some(t) => t, None => i64::MIN }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires nulls <= rows,
    ensures out <==> nulls == 0,
))]
pub(crate) fn complete_scores(nulls: usize, rows: usize) -> bool {
    nulls == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> score_ok(finite, nonnegative),
))]
pub(crate) fn valid_score(finite: bool, nonnegative: bool) -> bool {
    nonnegative && finite
}
