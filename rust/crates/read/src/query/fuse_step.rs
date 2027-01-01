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

// lean-link: fusion_admission = RTDB.Query.FusionAdmission.permitted
pub open spec fn permitted_weight(bits: u64) -> bool {
    bits < 9218868437227405312 || bits == 9223372036854775808
}

// lean-link: fusion_admission = RTDB.Query.FusionAdmission.positive
pub open spec fn positive_weight(bits: u64) -> bool {
    0 < bits && bits < 9218868437227405312
}

// lean-link: fusion_admission = RTDB.Query.FusionAdmission.includeWeight
pub open spec fn include_weight_spec(seen: bool, bits: u64) -> Option<bool> {
    if permitted_weight(bits) {
        if positive_weight(bits) { Some(true) } else { Some(seen) }
    } else { None }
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

/// Fold a binary64 weight into the evidence that some component contributes.
/// Both signed zeros leave it unchanged, and the least positive subnormal enables it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == include_weight_spec(seen, bits),
))]
pub(crate) fn include_weight(seen: bool, bits: u64) -> Option<bool> {
    let sign = bits >= 0x8000_0000_0000_0000;
    let magnitude = if sign { bits - 0x8000_0000_0000_0000 } else { bits };
    let finite = magnitude < 0x7ff0_0000_0000_0000;
    weight_state(seen, finite, sign && magnitude != 0, !sign && magnitude != 0)
}

/// A zero-based window position becomes a one-based component rank.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(rank) => rank == position + 1,
        None => position >= u32::MAX,
    },
))]
pub fn rank_of(position: usize) -> Option<u32> {
    if (position as u64) < u32::MAX as u64 { Some(position as u32 + 1) } else { None }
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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum FusionBound { Components, Window }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Ok) == (component_count_rule(count, maximum) && page_fits_rule(limit, depth)),
    (out == Err(FusionBound::Components)) == !component_count_rule(count, maximum),
    (out == Err(FusionBound::Window)) == (component_count_rule(count, maximum) && limit > depth),
))]
pub(super) fn fusion_bounds(count: usize, maximum: usize, limit: u32, depth: u32) -> Result<(), FusionBound> {
    if !component_count(count, maximum) { return Err(FusionBound::Components); }
    if !page_fits(limit, depth) { return Err(FusionBound::Window); }
    Ok(())
}
