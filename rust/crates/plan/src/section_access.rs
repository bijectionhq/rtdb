//! Access to ordered and vector index sections at the selected cut.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Decision verdict for the ordered-index branch of `plan_scan`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ScanOrderedVerdict {
    Skip,
    UnitFilter,
    Staged,
    ReadsExpiry,
    DisallowedScope,
    UseOrdered,
    MissingIndex,
}

/// Decision verdict for `plan_rank` on `RankKind::Vector`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum VectorRankVerdict {
    ExactRequested,
    DisallowedByScope,
    EmptyPlaces,
    NoActiveRouter,
    Approximate,
}

/// Decides the ordered-index branch of `plan_scan` before falling back to unit/columnar/place scans.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Skip <==> !is_rows_or_agg,
        out is UnitFilter <==> (is_rows_or_agg && has_unit_filter),
        out is Staged <==> (is_rows_or_agg && !has_unit_filter && staged),
        out is ReadsExpiry <==> (is_rows_or_agg && !has_unit_filter && !staged && reads_expiry),
        out is DisallowedScope <==> (is_rows_or_agg && !has_unit_filter && !staged && !reads_expiry && !clear_fields_only),
        out is UseOrdered <==> (is_rows_or_agg && !has_unit_filter && !staged && !reads_expiry && clear_fields_only && has_plan),
        out is MissingIndex <==> (is_rows_or_agg && !has_unit_filter && !staged && !reads_expiry && clear_fields_only && !has_plan),
))]
pub fn scan_ordered_verdict(
    is_rows_or_agg: bool,
    has_unit_filter: bool,
    staged: bool,
    reads_expiry: bool,
    clear_fields_only: bool,
    has_plan: bool,
) -> ScanOrderedVerdict {
    if !is_rows_or_agg {
        ScanOrderedVerdict::Skip
    } else if has_unit_filter {
        ScanOrderedVerdict::UnitFilter
    } else if staged {
        ScanOrderedVerdict::Staged
    } else if reads_expiry {
        ScanOrderedVerdict::ReadsExpiry
    } else if !clear_fields_only {
        ScanOrderedVerdict::DisallowedScope
    } else if has_plan {
        ScanOrderedVerdict::UseOrdered
    } else {
        ScanOrderedVerdict::MissingIndex
    }
}

/// Decides the physical vector ranking strategy for `plan_rank`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ExactRequested <==> exact_requested,
        out is DisallowedByScope <==> (!exact_requested && (per_row || !clear_fields_only)),
        out is EmptyPlaces <==> (!exact_requested && !per_row && clear_fields_only && empty_places),
        out is NoActiveRouter <==> (!exact_requested && !per_row && clear_fields_only && !empty_places && (router_forced_exact || !has_active_router)),
        out is Approximate <==> (!exact_requested && !per_row && clear_fields_only && !empty_places && !router_forced_exact && has_active_router),
))]
pub fn vector_rank_verdict(
    exact_requested: bool,
    per_row: bool,
    clear_fields_only: bool,
    empty_places: bool,
    router_forced_exact: bool,
    has_active_router: bool,
) -> VectorRankVerdict {
    if exact_requested {
        VectorRankVerdict::ExactRequested
    } else if per_row || !clear_fields_only {
        VectorRankVerdict::DisallowedByScope
    } else if empty_places {
        VectorRankVerdict::EmptyPlaces
    } else if router_forced_exact || !has_active_router {
        VectorRankVerdict::NoActiveRouter
    } else {
        VectorRankVerdict::Approximate
    }
}
