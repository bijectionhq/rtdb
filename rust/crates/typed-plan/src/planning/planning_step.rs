//! Strategy names and admission of rejected alternatives on a physical access receipt.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Closed vocabulary of native physical execution strategies across scans,
/// grouping and ranking.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq, Ord, PartialOrd))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PhysicalStrategy {
    // Scans
    NoAccess,
    PrimaryKeySeek,
    OrderedIndexSeek,
    UnitsSeek,
    PrimaryColumnarScan,
    PartitionScan,
    WholeTableScan,
    // Grouping
    GroupIndexOnly,
    // Ranking
    RankVectorApproximate,
    RankVectorExact,
    RankSpatialRegion,
    RankSpatialDistance,
    RankTextBm25,
    RankFused,
}

/// The public name of the strategy chosen or rejected on the receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match strategy {
        PhysicalStrategy::NoAccess => out@ == "no_access"@,
        PhysicalStrategy::PrimaryKeySeek => out@ == "primary_key_seek"@,
        PhysicalStrategy::OrderedIndexSeek => out@ == "ordered_index_seek"@,
        PhysicalStrategy::UnitsSeek => out@ == "units_seek"@,
        PhysicalStrategy::PrimaryColumnarScan => out@ == "primary_columnar_scan"@,
        PhysicalStrategy::PartitionScan => out@ == "partition_scan"@,
        PhysicalStrategy::WholeTableScan => out@ == "whole_table_scan"@,
        PhysicalStrategy::GroupIndexOnly => out@ == "group_index_only"@,
        PhysicalStrategy::RankVectorApproximate => out@ == "rank_vector_approximate"@,
        PhysicalStrategy::RankVectorExact => out@ == "rank_vector_exact"@,
        PhysicalStrategy::RankSpatialRegion => out@ == "rank_spatial_region"@,
        PhysicalStrategy::RankSpatialDistance => out@ == "rank_spatial_distance"@,
        PhysicalStrategy::RankTextBm25 => out@ == "rank_text_bm25"@,
        PhysicalStrategy::RankFused => out@ == "rank_fused"@,
    },
))]
pub(super) const fn strategy_name_step(strategy: PhysicalStrategy) -> &'static str {
    match strategy {
        PhysicalStrategy::NoAccess => "no_access",
        PhysicalStrategy::PrimaryKeySeek => "primary_key_seek",
        PhysicalStrategy::OrderedIndexSeek => "ordered_index_seek",
        PhysicalStrategy::UnitsSeek => "units_seek",
        PhysicalStrategy::PrimaryColumnarScan => "primary_columnar_scan",
        PhysicalStrategy::PartitionScan => "partition_scan",
        PhysicalStrategy::WholeTableScan => "whole_table_scan",
        PhysicalStrategy::GroupIndexOnly => "group_index_only",
        PhysicalStrategy::RankVectorApproximate => "rank_vector_approximate",
        PhysicalStrategy::RankVectorExact => "rank_vector_exact",
        PhysicalStrategy::RankSpatialRegion => "rank_spatial_region",
        PhysicalStrategy::RankSpatialDistance => "rank_spatial_distance",
        PhysicalStrategy::RankTextBm25 => "rank_text_bm25",
        PhysicalStrategy::RankFused => "rank_fused",
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn strategy_names_distinguish_rank_modes_and_index_scans() {
    assert_eq!(strategy_name_step(PhysicalStrategy::RankVectorExact), "rank_vector_exact");
    assert_eq!(strategy_name_step(PhysicalStrategy::RankVectorApproximate), "rank_vector_approximate");
    assert_eq!(strategy_name_step(PhysicalStrategy::UnitsSeek), "units_seek");
}

/// Maximum rejected alternatives in a `PlanReceipt` (matches `planning::MAX_REJECTED_ALTERNATIVES`).
pub const MAX_REJECTED_ALTERNATIVES: usize = 8;
/// Checks whether `PlanReceipt::push_rejected` should append a candidate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (current_len < MAX_REJECTED_ALTERNATIVES && !already_contains),
))]
pub fn receipt_push_admitted(current_len: usize, already_contains: bool) -> bool {
    current_len < MAX_REJECTED_ALTERNATIVES && !already_contains
}

/// Checks whether a rejected candidate fits its receipt domain and does not contradict `chosen`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            domain_compat
            && (!same_strategy || (chosen_is_ordered_seek && reason_is_cost_or_budget))
        ),
))]
pub fn may_reject_candidate(
    domain_compat: bool,
    same_strategy: bool,
    chosen_is_ordered_seek: bool,
    reason_is_cost_or_budget: bool,
) -> bool {
    domain_compat && (!same_strategy || (chosen_is_ordered_seek && reason_is_cost_or_budget))
}
