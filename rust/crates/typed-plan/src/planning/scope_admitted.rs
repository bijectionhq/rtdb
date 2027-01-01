//! What a plan receipt may say about the data of a read, and which statistics may steer a plan.
//!
//! A planner fills a receipt freely, and [`is_public_clear`] alone decides whether the parts that depend on data stay in it.
//! Which strategy was chosen always shows, so a planner may choose by statistics only where the same check allows it.
//! The Verus area is `plan_properties`.

#![allow(unexpected_cfgs)]

use crate::algebra::AccessPredicate;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the winning strategy was selected among legal candidates.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum SelectionBasis {
    /// Only one physical strategy satisfied algebra, scope admission, order, and memory legality.
    OnlyLegalCandidate,
    /// A complete-zero witness or empty domain settled the query without scanning.
    CompleteZero,
    /// Valid unrestricted statistics or exact search-cost modeling chose the lowest-cost legal strategy.
    CostEstimated,
    /// A deterministic declarative rule (index, order, or access preference) chose among legal candidates.
    DeclarativePreference,
    /// Request-local runtime feedback adapted the strategy across windows or probes.
    AdaptiveRuntime,
    /// Missing, stale, staged, or scope-withheld statistics triggered deterministic static fallback.
    DeterministicFallback,
}

/// Closed, non-leaking reason why an alternative [`PhysicalStrategy`](super::PhysicalStrategy) was rejected.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum RejectionReason {
    DisallowedByScope,
    RequiresExactAnswer,
    ContinuationForbidsApproximate,
    StagedOverlayPresent,
    ExpiryProjectionRequired,
    ValidTimeIncompatible,
    RowExclusionSensitive,
    MissingIndex,
    OrderNotSatisfied,
    NonUniqueKey,
    ResidualPredicatePresent,
    OverflowRequiresCompleteFold,
    EagerBoundCheckRequired,
    OverMemoryBound,
    NoActiveRouter,
    NoRetainedState,
    NotDeltaEligible,
    HigherEstimatedCost,
    SpeculationBudgetExhausted,
    StatisticsUnavailable,
    UnsupportedShape,
    StatisticsStale,
}

#[cfg(verus_keep_ghost)]
verus! {
/// Every reader of the table sees all of it, and no row leaves it by an erase or an expiry.
pub open spec fn public_clear(access_predicate: AccessPredicate) -> bool {
    !access_predicate.row_filtered && access_predicate.clear_fields_only
        && !access_predicate.row_exclusion_sensitive && !access_predicate.expiry_enforced
}

/// The reason follows from row counts, memory, retained state or statistics, not from the schema, the query or a policy.
pub open spec fn tells_of_data(reason: RejectionReason) -> bool {
    reason is OverMemoryBound || reason is NoActiveRouter || reason is NoRetainedState || reason is HigherEstimatedCost
        || reason is SpeculationBudgetExhausted || reason is StatisticsUnavailable || reason is StatisticsStale
}

/// The basis says that data or statistics decided.
pub open spec fn rests_on_data(basis: SelectionBasis) -> bool {
    basis is CostEstimated || basis is CompleteZero
}
}

/// Whether every reader may see the whole input and the caller's policy lets cost choose a plan (`F16-05`, `F16-12`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (allow_cost_alternatives && public_clear(*access_predicate)),
))]
pub const fn is_public_clear(access_predicate: &AccessPredicate, allow_cost_alternatives: bool) -> bool {
    allow_cost_alternatives
        && !access_predicate.row_filtered
        && access_predicate.clear_fields_only
        && !access_predicate.row_exclusion_sensitive
        && !access_predicate.expiry_enforced
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SelectionBasis {
    /// The basis that a receipt shows. A read that is not clear never shows that data decided.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            !clear ==> !rests_on_data(out),
            clear || !rests_on_data(self) ==> out == self,
    ))]
    pub const fn shown(self, clear: bool) -> Self {
        if clear { return self; }
        match self {
            Self::CostEstimated | Self::CompleteZero => Self::DeterministicFallback,
            Self::OnlyLegalCandidate | Self::DeclarativePreference | Self::AdaptiveRuntime
            | Self::DeterministicFallback => self,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RejectionReason {
    /// Whether the reason depends on data or statistics.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tells_of_data(self)))]
    pub const fn is_data_dependent(self) -> bool {
        match self {
            Self::DisallowedByScope
            | Self::RequiresExactAnswer
            | Self::ContinuationForbidsApproximate
            | Self::StagedOverlayPresent
            | Self::ExpiryProjectionRequired
            | Self::ValidTimeIncompatible
            | Self::RowExclusionSensitive
            | Self::MissingIndex
            | Self::OrderNotSatisfied
            | Self::NonUniqueKey
            | Self::ResidualPredicatePresent
            | Self::OverflowRequiresCompleteFold
            | Self::EagerBoundCheckRequired
            | Self::NotDeltaEligible
            | Self::UnsupportedShape => false,
            Self::OverMemoryBound
            | Self::NoActiveRouter
            | Self::NoRetainedState
            | Self::HigherEstimatedCost
            | Self::SpeculationBudgetExhausted
            | Self::StatisticsUnavailable
            | Self::StatisticsStale => true,
        }
    }

    /// Whether a receipt keeps the reason. Only a clear read keeps one that depends on data.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (clear || !tells_of_data(self))))]
    pub const fn is_shown(self, clear: bool) -> bool { clear || !self.is_data_dependent() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match value {
        SelectionBasis::OnlyLegalCandidate => out@ == "only_legal_candidate"@,
        SelectionBasis::CompleteZero => out@ == "complete_zero"@,
        SelectionBasis::CostEstimated => out@ == "cost_estimated"@,
        SelectionBasis::DeclarativePreference => out@ == "declarative_preference"@,
        SelectionBasis::AdaptiveRuntime => out@ == "adaptive_runtime"@,
        SelectionBasis::DeterministicFallback => out@ == "deterministic_fallback"@,
    },
))]
pub(super) const fn basis_name(value: SelectionBasis) -> &'static str {
    match value {
        SelectionBasis::OnlyLegalCandidate => "only_legal_candidate",
        SelectionBasis::CompleteZero => "complete_zero",
        SelectionBasis::CostEstimated => "cost_estimated",
        SelectionBasis::DeclarativePreference => "declarative_preference",
        SelectionBasis::AdaptiveRuntime => "adaptive_runtime",
        SelectionBasis::DeterministicFallback => "deterministic_fallback",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match value {
        RejectionReason::DisallowedByScope => out@ == "disallowed_by_scope"@,
        RejectionReason::RequiresExactAnswer => out@ == "requires_exact_answer"@,
        RejectionReason::ContinuationForbidsApproximate => out@ == "continuation_forbids_approximate"@,
        RejectionReason::StagedOverlayPresent => out@ == "staged_overlay_present"@,
        RejectionReason::ExpiryProjectionRequired => out@ == "expiry_projection_required"@,
        RejectionReason::ValidTimeIncompatible => out@ == "valid_time_incompatible"@,
        RejectionReason::RowExclusionSensitive => out@ == "row_exclusion_sensitive"@,
        RejectionReason::MissingIndex => out@ == "missing_index"@,
        RejectionReason::OrderNotSatisfied => out@ == "order_not_satisfied"@,
        RejectionReason::NonUniqueKey => out@ == "non_unique_key"@,
        RejectionReason::ResidualPredicatePresent => out@ == "residual_predicate_present"@,
        RejectionReason::OverflowRequiresCompleteFold => out@ == "overflow_requires_complete_fold"@,
        RejectionReason::EagerBoundCheckRequired => out@ == "eager_bound_check_required"@,
        RejectionReason::OverMemoryBound => out@ == "over_memory_bound"@,
        RejectionReason::NoActiveRouter => out@ == "no_active_router"@,
        RejectionReason::NoRetainedState => out@ == "no_retained_state"@,
        RejectionReason::NotDeltaEligible => out@ == "not_delta_eligible"@,
        RejectionReason::HigherEstimatedCost => out@ == "higher_estimated_cost"@,
        RejectionReason::SpeculationBudgetExhausted => out@ == "speculation_budget_exhausted"@,
        RejectionReason::StatisticsUnavailable => out@ == "statistics_unavailable"@,
        RejectionReason::UnsupportedShape => out@ == "unsupported_shape"@,
        RejectionReason::StatisticsStale => out@ == "statistics_stale"@,
    },
))]
pub(super) const fn rejection_name(value: RejectionReason) -> &'static str {
    match value {
        RejectionReason::DisallowedByScope => "disallowed_by_scope",
        RejectionReason::RequiresExactAnswer => "requires_exact_answer",
        RejectionReason::ContinuationForbidsApproximate => "continuation_forbids_approximate",
        RejectionReason::StagedOverlayPresent => "staged_overlay_present",
        RejectionReason::ExpiryProjectionRequired => "expiry_projection_required",
        RejectionReason::ValidTimeIncompatible => "valid_time_incompatible",
        RejectionReason::RowExclusionSensitive => "row_exclusion_sensitive",
        RejectionReason::MissingIndex => "missing_index",
        RejectionReason::OrderNotSatisfied => "order_not_satisfied",
        RejectionReason::NonUniqueKey => "non_unique_key",
        RejectionReason::ResidualPredicatePresent => "residual_predicate_present",
        RejectionReason::OverflowRequiresCompleteFold => "overflow_requires_complete_fold",
        RejectionReason::EagerBoundCheckRequired => "eager_bound_check_required",
        RejectionReason::OverMemoryBound => "over_memory_bound",
        RejectionReason::NoActiveRouter => "no_active_router",
        RejectionReason::NoRetainedState => "no_retained_state",
        RejectionReason::NotDeltaEligible => "not_delta_eligible",
        RejectionReason::HigherEstimatedCost => "higher_estimated_cost",
        RejectionReason::SpeculationBudgetExhausted => "speculation_budget_exhausted",
        RejectionReason::StatisticsUnavailable => "statistics_unavailable",
        RejectionReason::UnsupportedShape => "unsupported_shape",
        RejectionReason::StatisticsStale => "statistics_stale",
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn receipt_names_distinguish_cost_selection_from_cost_rejection() {
    assert_eq!(basis_name(SelectionBasis::CostEstimated), "cost_estimated");
    assert_eq!(rejection_name(RejectionReason::HigherEstimatedCost), "higher_estimated_cost");
    assert_eq!(rejection_name(RejectionReason::StatisticsStale), "statistics_stale");
}
