#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::*;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod checked;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod scope_admitted;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod planning_step;

pub use scope_admitted::{RejectionReason, SelectionBasis};
use checked::may_list;

/// Maximum rejected alternative entries kept in one [`PlanReceipt`].
pub const MAX_REJECTED_ALTERNATIVES: usize = 8;

/// Which operator domain produced a [`PlanReceipt`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum PlanDomain {
    Scan,
    Group,
    Rank,
}

impl PlanDomain {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Scan => "scan",
            Self::Group => "group",
            Self::Rank => "rank",
        }
    }
}

/// Closed vocabulary of native physical execution strategies across scans,
/// grouping and ranking.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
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

impl PhysicalStrategy {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NoAccess => "no_access",
            Self::PrimaryKeySeek => "primary_key_seek",
            Self::OrderedIndexSeek => "ordered_index_seek",
            Self::UnitsSeek => "units_seek",
            Self::PrimaryColumnarScan => "primary_columnar_scan",
            Self::PartitionScan => "partition_scan",
            Self::WholeTableScan => "whole_table_scan",
            Self::GroupIndexOnly => "group_index_only",
            Self::RankVectorApproximate => "rank_vector_approximate",
            Self::RankVectorExact => "rank_vector_exact",
            Self::RankSpatialRegion => "rank_spatial_region",
            Self::RankSpatialDistance => "rank_spatial_distance",
            Self::RankTextBm25 => "rank_text_bm25",
            Self::RankFused => "rank_fused",
        }
    }

    /// Canonical operator domain owning this physical strategy.
    pub const fn domain(self) -> PlanDomain {
        match self {
            Self::NoAccess | Self::PrimaryKeySeek | Self::OrderedIndexSeek | Self::UnitsSeek
            | Self::PrimaryColumnarScan | Self::PartitionScan | Self::WholeTableScan => PlanDomain::Scan,
            Self::GroupIndexOnly => PlanDomain::Group,
            Self::RankVectorApproximate | Self::RankVectorExact | Self::RankSpatialRegion
            | Self::RankSpatialDistance | Self::RankTextBm25 | Self::RankFused => PlanDomain::Rank,
        }
    }

    /// Whether `self` may legally appear as a rejected alternative under `domain`.
    ///
    /// Single-table aggregate planning (`plan_scan`) legitimately spans `Scan` and
    /// `Group`: an aggregate scan that falls back to `PartitionScan`/`WholeTableScan`
    /// rejects `GroupIndexOnly`, and a covered `GroupIndexOnly` rejects
    /// `PartitionScan`/`WholeTableScan`.
    pub const fn is_rejected_compatible_with(self, domain: PlanDomain) -> bool {
        if matches!(
            (domain, self),
            (PlanDomain::Scan, Self::GroupIndexOnly)
                | (PlanDomain::Group, Self::PartitionScan | Self::WholeTableScan)
        ) {
            return true;
        }
        matches!(
            (domain, self.domain()),
            (PlanDomain::Scan, PlanDomain::Scan)
                | (PlanDomain::Group, PlanDomain::Group)
                | (PlanDomain::Rank, PlanDomain::Rank)
        )
    }
}

impl SelectionBasis {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OnlyLegalCandidate => "only_legal_candidate",
            Self::CompleteZero => "complete_zero",
            Self::CostEstimated => "cost_estimated",
            Self::DeclarativePreference => "declarative_preference",
            Self::AdaptiveRuntime => "adaptive_runtime",
            Self::DeterministicFallback => "deterministic_fallback",
        }
    }
}

impl RejectionReason {
    pub const fn as_str(self) -> &'static str {
        if let Some(name) = self.as_str_scope_temporal() { return name; }
        if let Some(name) = self.as_str_index_filter() { return name; }
        if let Some(name) = self.as_str_state_bound() { return name; }
        self.as_str_cost_stats()
    }

    const fn as_str_scope_temporal(self) -> Option<&'static str> {
        match self {
            Self::DisallowedByScope => Some("disallowed_by_scope"),
            Self::RequiresExactAnswer => Some("requires_exact_answer"),
            Self::ContinuationForbidsApproximate => Some("continuation_forbids_approximate"),
            Self::StagedOverlayPresent => Some("staged_overlay_present"),
            Self::ExpiryProjectionRequired => Some("expiry_projection_required"),
            Self::ValidTimeIncompatible => Some("valid_time_incompatible"),
            _ => None,
        }
    }

    const fn as_str_index_filter(self) -> Option<&'static str> {
        match self {
            Self::RowExclusionSensitive => Some("row_exclusion_sensitive"),
            Self::MissingIndex => Some("missing_index"),
            Self::OrderNotSatisfied => Some("order_not_satisfied"),
            Self::NonUniqueKey => Some("non_unique_key"),
            Self::ResidualPredicatePresent => Some("residual_predicate_present"),
            Self::OverflowRequiresCompleteFold => Some("overflow_requires_complete_fold"),
            _ => None,
        }
    }

    const fn as_str_state_bound(self) -> Option<&'static str> {
        match self {
            Self::EagerBoundCheckRequired => Some("eager_bound_check_required"),
            Self::OverMemoryBound => Some("over_memory_bound"),
            Self::NoActiveRouter => Some("no_active_router"),
            Self::NoRetainedState => Some("no_retained_state"),
            Self::NotDeltaEligible => Some("not_delta_eligible"),
            _ => None,
        }
    }

    const fn as_str_cost_stats(self) -> &'static str {
        match self {
            Self::HigherEstimatedCost => "higher_estimated_cost",
            Self::SpeculationBudgetExhausted => "speculation_budget_exhausted",
            Self::StatisticsUnavailable => "statistics_unavailable",
            Self::UnsupportedShape => "unsupported_shape",
            Self::StatisticsStale => "statistics_stale",
            _ => "",
        }
    }
}

/// One bounded rejected physical alternative recorded for execution evidence.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct RejectedCandidate {
    pub strategy: PhysicalStrategy,
    pub reason: RejectionReason,
}

impl RejectedCandidate {
    pub const fn new(strategy: PhysicalStrategy, reason: RejectionReason) -> Self {
        Self { strategy, reason }
    }
}

/// Scope-safe physical planning receipt naming the chosen strategy,
/// selection basis, and bounded rejected alternatives.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlanReceipt {
    pub domain: PlanDomain,
    pub chosen: PhysicalStrategy,
    pub basis: SelectionBasis,
    pub rejected: Vec<RejectedCandidate>,
}

impl PlanReceipt {
    pub fn new(domain: PlanDomain, chosen: PhysicalStrategy, basis: SelectionBasis) -> Self {
        Self { domain, chosen, basis, rejected: Vec::new() }
    }

    pub fn with_rejected(
        domain: PlanDomain,
        chosen: PhysicalStrategy,
        basis: SelectionBasis,
        rejected: impl IntoIterator<Item = RejectedCandidate>,
    ) -> Self {
        let mut receipt = Self::new(domain, chosen, basis);
        for candidate in rejected {
            receipt.push_rejected(candidate.strategy, candidate.reason);
        }
        receipt
    }

    pub fn push_rejected(&mut self, strategy: PhysicalStrategy, reason: RejectionReason) {
        let candidate = RejectedCandidate::new(strategy, reason);
        if planning_step::receipt_push_admitted(self.rejected.len(), self.rejected.contains(&candidate)) {
            self.rejected.push(candidate);
        }
    }

    /// Validate structural, bound, domain-compatibility, uniqueness, and non-contradiction
    /// invariants of a [`PlanReceipt`] (used by wire codecs and strict admission checks).
    pub fn is_well_formed(&self) -> bool {
        self.chosen.domain() == self.domain
            && may_list(&self.rejected, MAX_REJECTED_ALTERNATIVES, |candidate| self.may_reject(candidate), |a, b| a == b)
    }

    /// Whether an alternative fits the domain and does not contradict the choice. An ordered seek alone can be chosen over
    /// another ordered seek, by its cost or its budget.
    fn may_reject(&self, candidate: &RejectedCandidate) -> bool {
        planning_step::may_reject_candidate(
            candidate.strategy.is_rejected_compatible_with(self.domain),
            candidate.strategy == self.chosen,
            self.chosen == PhysicalStrategy::OrderedIndexSeek,
            matches!(
                candidate.reason,
                RejectionReason::HigherEstimatedCost | RejectionReason::SpeculationBudgetExhausted
            ),
        )
    }
}
