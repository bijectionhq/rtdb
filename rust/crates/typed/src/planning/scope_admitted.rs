//! What a plan receipt may say about the data of a read, and which statistics may steer a plan.
//!
//! A planner fills a receipt freely, and [`is_public_clear`] alone decides whether the parts that depend on data stay in it.
//! Which strategy was chosen always shows, so a planner may choose by statistics only where the same check allows it.
//! The Verus area is `plan_properties`.

#![allow(unexpected_cfgs)]

use crate::algebra::{AccessPredicate, Properties, ValidTime};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the winning strategy was selected among legal candidates.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq, Ord, PartialOrd))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq, Ord, PartialOrd))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
    NonCommutingJoin,
}

/// Where committed relation statistics originated at the read snapshot.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, Eq, PartialEq, Ord, PartialOrd))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StatsSource {
    /// No statistics were collected or available for this relation/index.
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), default)]
    Unavailable,
    /// Exact committed counts and indexed key distinctness/fanout maintained
    /// incrementally at the exact snapshot cut (e.g. `rtdb-typed-memory` cut snapshot).
    ExactSnapshotSummary,
    /// Committed flushed catalog metadata (`TableMeta::row_count`, `TableMeta::hlls`)
    /// combined with live segment counts at the applied head cut (`rtdb-database`).
    CatalogSketchAtHead,
    /// Exact admitted counts of an already-materialized in-request intermediate relation.
    MaterializedInput,
}

/// Snapshot-bound provenance attached to [`RelationStats`](super::RelationStats).
/// Verified fail-closed by the planner before any cost comparison runs.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct StatsProvenance {
    pub source: StatsSource,
    /// Commit cut position at which these statistics were captured.
    pub stats_cut: Option<u64>,
    /// True iff the statistics correspond to the exact requested read cut.
    pub cut_exact: bool,
    /// True iff the statistics describe committed rows only (no staged overlay).
    pub committed_only: bool,
    /// True iff column distinctness / HLL sketches were dropped (e.g., after erasure).
    pub sketches_dropped: bool,
    /// True iff table-wide stats could include invisible valid-time or expired versions.
    pub includes_invisible_versions: bool,
    /// True iff row-level visibility, placement, or protection could hide rows from this reader.
    pub covers_hidden_rows: bool,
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

/// The statistics were taken at another cut than the read's, where both cuts are known.
pub open spec fn at_another_cut(provenance: StatsProvenance, cut: Option<u64>) -> bool {
    cut is Some && provenance.stats_cut is Some && cut != provenance.stats_cut
}

/// The statistics describe exactly the committed rows that a read at the cut may see.
pub open spec fn admissible(provenance: StatsProvenance, cut: Option<u64>) -> bool {
    !(provenance.source is Unavailable) && provenance.cut_exact && provenance.committed_only
        && !provenance.includes_invisible_versions && !provenance.covers_hidden_rows
        && (cut is Some ==> provenance.stats_cut == cut)
}

pub open spec fn stale_for(provenance: StatsProvenance, cut: Option<u64>) -> bool {
    provenance.sketches_dropped || (!(provenance.source is Unavailable) && !provenance.cut_exact)
        || at_another_cut(provenance, cut)
}

/// Statistics that may steer a plan are not stale, unless their sketches were dropped.
pub proof fn admissible_statistics_are_not_stale(provenance: StatsProvenance, cut: Option<u64>)
    requires admissible(provenance, cut),
    ensures stale_for(provenance, cut) == provenance.sketches_dropped,
{
}

}

/// Whether every reader may see the whole input and the caller's policy lets cost choose a plan (`F16-05`, `F16-12`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (allow_cost_alternatives && public_clear(*access_predicate)),
))]
pub(super) const fn is_public_clear(access_predicate: &AccessPredicate, allow_cost_alternatives: bool) -> bool {
    allow_cost_alternatives
        && !access_predicate.row_filtered
        && access_predicate.clear_fields_only
        && !access_predicate.row_exclusion_sensitive
        && !access_predicate.expiry_enforced
}

/// [`is_public_clear`] for an input without valid time, whose committed counts hold no version outside the instant that is
/// read (`CH-03`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (allow_cost_alternatives && public_clear(props.access_predicate) && props.valid_time is Atemporal),
))]
pub(super) const fn is_public_clear_atemporal(props: &Properties, allow_cost_alternatives: bool) -> bool {
    is_public_clear(&props.access_predicate, allow_cost_alternatives) && matches!(props.valid_time, ValidTime::Atemporal)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SelectionBasis {
    /// The basis that a receipt shows. A read that is not clear never shows that data decided.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            !clear ==> !rests_on_data(out),
            clear || !rests_on_data(self) ==> out == self,
    ))]
    pub(super) const fn shown(self, clear: bool) -> Self {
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
            | Self::UnsupportedShape
            | Self::NonCommutingJoin => false,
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
    pub(super) const fn is_shown(self, clear: bool) -> bool { clear || !self.is_data_dependent() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl StatsProvenance {
    /// Whether the statistics describe exactly the committed rows that a read at `expected_cut` may see.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admissible(*self, expected_cut)))]
    pub const fn is_admissible(&self, expected_cut: Option<u64>) -> bool {
        if matches!(self.source, StatsSource::Unavailable) {
            return false;
        }
        if !self.cut_exact || !self.committed_only || self.includes_invisible_versions || self.covers_hidden_rows {
            return false;
        }
        match expected_cut {
            Some(expected) => match self.stats_cut {
                Some(actual) => expected == actual,
                None => false,
            },
            None => true,
        }
    }

    /// Whether the statistics are known to be stale or of another cut, which differs from having none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stale_for(*self, expected_cut)))]
    pub const fn is_stale_for(&self, expected_cut: Option<u64>) -> bool {
        if self.sketches_dropped {
            return true;
        }
        if !matches!(self.source, StatsSource::Unavailable) && !self.cut_exact {
            return true;
        }
        match expected_cut {
            Some(expected) => match self.stats_cut {
                Some(actual) => expected != actual,
                None => false,
            },
            None => false,
        }
    }
}
