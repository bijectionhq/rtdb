//! Component admission, ranking eligibility and fused report accounting.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn report_bytes_rule(served: usize, flags: usize) -> Option<usize> {
    if served + flags <= usize::MAX { Some((served + flags) as usize) } else { None }
}

pub open spec fn weight_state_rule(positive: bool, finite: bool, negative: bool, above_zero: bool) -> Option<bool> {
    if finite && !negative { Some(positive || above_zero) } else { None }
}

pub open spec fn contributes_rule(zero: bool, ranked: bool) -> bool {
    ranked && !zero
}

pub open spec fn has_score_rule(terms: usize) -> bool {
    terms > 0
}

pub open spec fn component_count_rule(count: usize, maximum: usize) -> bool {
    2 <= count <= maximum
}

pub open spec fn page_fits_rule(limit: u32, depth: u32) -> bool {
    (limit <= depth)
}

pub open spec fn outer_selection_rule(staged: bool, section: bool, representative: bool) -> bool {
    !staged && !section && representative
}

pub open spec fn cursor_allowed_rule(member: Option<bool>) -> bool {
    member != Some(false)
}

pub open spec fn same_selection_rule(predicate: bool, staged: bool) -> bool {
    predicate && staged
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == report_bytes_rule(served, flags),
))]
pub(crate) fn report_bytes(served: usize, flags: usize) -> Option<usize> {
    if flags <= usize::MAX - served { Some(served + flags) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == weight_state_rule(positive, finite, negative, above_zero),
))]
pub(crate) fn weight_state(positive: bool, finite: bool, negative: bool, above_zero: bool) -> Option<bool> {
    if !finite || negative { None } else { Some(positive || above_zero) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == contributes_rule(zero, ranked),
))]
pub(crate) fn contributes(zero: bool, ranked: bool) -> bool {
    !zero && ranked
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == has_score_rule(terms),
))]
pub(crate) fn has_score(terms: usize) -> bool {
    terms != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == component_count_rule(count, maximum),
))]
pub(crate) fn component_count(count: usize, maximum: usize) -> bool {
    count >= 2 && count <= maximum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == page_fits_rule(limit, depth),
))]
pub(crate) fn page_fits(limit: u32, depth: u32) -> bool {
    limit <= depth
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == outer_selection_rule(staged, section, representative),
))]
pub(crate) fn outer_selection(staged: bool, section: bool, representative: bool) -> bool {
    representative && !(staged || section)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == cursor_allowed_rule(member),
))]
pub(crate) fn cursor_allowed(member: Option<bool>) -> bool {
    match member { Some(found) => found, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_selection_rule(predicate, staged),
))]
pub(crate) fn same_selection(predicate: bool, staged: bool) -> bool {
    staged && predicate
}
