#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::*;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod checked;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod scope_admitted;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod join_runs;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod planning_step;

pub use scope_admitted::{RejectionReason, SelectionBasis, StatsProvenance, StatsSource};
pub use join_runs::{JoinStrategy, Run};
use join_runs::JoinRuns;
use checked::may_list;

/// Maximum rejected alternative entries kept in one [`PlanReceipt`].
pub const MAX_REJECTED_ALTERNATIVES: usize = 8;

/// Which operator domain produced a [`PlanReceipt`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum PlanDomain {
    Scan,
    JoinAccess,
    JoinProbe,
    JoinOrder,
    Group,
    Rank,
    Window,
}

impl PlanDomain {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Scan => "scan",
            Self::JoinAccess => "join_access",
            Self::JoinProbe => "join_probe",
            Self::JoinOrder => "join_order",
            Self::Group => "group",
            Self::Rank => "rank",
            Self::Window => "window",
        }
    }
}

/// Closed vocabulary of native physical execution strategies across scans,
/// joins, grouping, and ranking.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum PhysicalStrategy {
    // Scans
    NoAccess,
    PrimaryKeySeek,
    OrderedIndexSeek,
    UnitsSeek,
    PrimaryColumnarScan,
    PlaceScan,
    WholeTableScan,
    // Join access, in-memory probing, and multiway join order
    JoinExistence,
    JoinPoints,
    JoinRuns,
    JoinBatch,
    ProbeBatch,
    ProbeRun,
    JoinNested,
    JoinSeek,
    JoinMerge,
    JoinSorted,
    JoinOrderCosted,
    JoinOrderStatic,
    // Grouping
    GroupIndexOnly,
    GroupMaintainedDelta,
    GroupRetainedPages,
    GroupOrderedSeek,
    GroupMaterializedFold,
    // Ranking
    RankVectorApproximate,
    RankVectorExact,
    RankSpatialRegion,
    RankSpatialDistance,
    RankTextBm25,
    RankFused,
    // Partitioned windows
    WindowStreamingIndex,
    WindowTopKPerPartition,
    WindowMaterializedSort,
}

impl PhysicalStrategy {
    pub const fn as_str(self) -> &'static str {
        match self.domain() {
            PlanDomain::Scan => self.as_str_scan(),
            PlanDomain::JoinAccess => self.as_str_join_access(),
            PlanDomain::JoinProbe | PlanDomain::JoinOrder => self.as_str_join_probe_order(),
            PlanDomain::Group => self.as_str_group(),
            PlanDomain::Rank => self.as_str_rank(),
            PlanDomain::Window => self.as_str_window(),
        }
    }

    const fn as_str_scan(self) -> &'static str {
        match self {
            Self::NoAccess => "no_access", Self::PrimaryKeySeek => "primary_key_seek",
            Self::OrderedIndexSeek => "ordered_index_seek", Self::UnitsSeek => "units_seek",
            Self::PrimaryColumnarScan => "primary_columnar_scan", Self::PlaceScan => "place_scan",
            Self::WholeTableScan => "whole_table_scan", _ => "",
        }
    }

    const fn as_str_join_access(self) -> &'static str {
        match self {
            Self::JoinExistence => "join_existence", Self::JoinPoints => "join_points",
            Self::JoinRuns => "join_runs", Self::JoinBatch => "join_batch",
            Self::ProbeBatch => "probe_batch", Self::ProbeRun => "probe_run", _ => "",
        }
    }

    const fn as_str_join_probe_order(self) -> &'static str {
        match self {
            Self::JoinNested => "join_nested", Self::JoinSeek => "join_seek",
            Self::JoinMerge => "join_merge", Self::JoinSorted => "join_sorted",
            Self::JoinOrderCosted => "join_order_costed", Self::JoinOrderStatic => "join_order_static", _ => "",
        }
    }

    const fn as_str_group(self) -> &'static str {
        match self {
            Self::GroupIndexOnly => "group_index_only", Self::GroupMaintainedDelta => "group_maintained_delta",
            Self::GroupRetainedPages => "group_retained_pages", Self::GroupOrderedSeek => "group_ordered_seek",
            Self::GroupMaterializedFold => "group_materialized_fold", _ => "",
        }
    }

    const fn as_str_rank(self) -> &'static str {
        match self {
            Self::RankVectorApproximate => "rank_vector_approximate", Self::RankVectorExact => "rank_vector_exact",
            Self::RankSpatialRegion => "rank_spatial_region", Self::RankSpatialDistance => "rank_spatial_distance",
            Self::RankTextBm25 => "rank_text_bm25", Self::RankFused => "rank_fused", _ => "",
        }
    }

    const fn as_str_window(self) -> &'static str {
        match self {
            Self::WindowStreamingIndex => "window_streaming_index",
            Self::WindowTopKPerPartition => "window_top_k_per_partition",
            Self::WindowMaterializedSort => "window_materialized_sort", _ => "",
        }
    }

    /// Canonical operator domain owning this physical strategy.
    pub const fn domain(self) -> PlanDomain {
        match self {
            Self::NoAccess | Self::PrimaryKeySeek | Self::OrderedIndexSeek | Self::UnitsSeek
            | Self::PrimaryColumnarScan | Self::PlaceScan | Self::WholeTableScan => PlanDomain::Scan,
            Self::JoinExistence | Self::JoinPoints | Self::JoinRuns | Self::JoinBatch
            | Self::ProbeBatch | Self::ProbeRun => PlanDomain::JoinAccess,
            Self::JoinNested | Self::JoinSeek | Self::JoinMerge | Self::JoinSorted => PlanDomain::JoinProbe,
            Self::JoinOrderCosted | Self::JoinOrderStatic => PlanDomain::JoinOrder,
            Self::GroupIndexOnly | Self::GroupMaintainedDelta | Self::GroupRetainedPages
            | Self::GroupOrderedSeek | Self::GroupMaterializedFold => PlanDomain::Group,
            Self::RankVectorApproximate | Self::RankVectorExact | Self::RankSpatialRegion
            | Self::RankSpatialDistance | Self::RankTextBm25 | Self::RankFused => PlanDomain::Rank,
            Self::WindowStreamingIndex | Self::WindowTopKPerPartition | Self::WindowMaterializedSort => PlanDomain::Window,
        }
    }

    /// Whether `self` may legally appear as a rejected alternative under `domain`.
    ///
    /// Single-table aggregate planning (`plan_scan`) legitimately spans `Scan` and
    /// `Group`: an aggregate scan that falls back to `PlaceScan`/`WholeTableScan`
    /// rejects `GroupIndexOnly`, and a covered `GroupIndexOnly` rejects
    /// `PlaceScan`/`WholeTableScan`.
    pub const fn is_rejected_compatible_with(self, domain: PlanDomain) -> bool {
        if matches!(
            (domain, self),
            (PlanDomain::Scan, Self::GroupIndexOnly)
                | (PlanDomain::Group, Self::PlaceScan | Self::WholeTableScan)
        ) {
            return true;
        }
        matches!(
            (domain, self.domain()),
            (PlanDomain::Scan, PlanDomain::Scan)
                | (PlanDomain::JoinAccess, PlanDomain::JoinAccess)
                | (PlanDomain::JoinProbe, PlanDomain::JoinProbe)
                | (PlanDomain::JoinOrder, PlanDomain::JoinOrder)
                | (PlanDomain::Group, PlanDomain::Group)
                | (PlanDomain::Rank, PlanDomain::Rank)
                | (PlanDomain::Window, PlanDomain::Window)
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
            Self::NonCommutingJoin => "non_commuting_join",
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

impl StatsProvenance {
    pub const UNAVAILABLE: Self = Self {
        source: StatsSource::Unavailable,
        stats_cut: None,
        cut_exact: false,
        committed_only: false,
        sketches_dropped: false,
        includes_invisible_versions: false,
        covers_hidden_rows: false,
    };
}

/// How an equality join reads its right relation for one batch of distinct
/// probes. Every access yields the same pairs in the same left-major,
/// right-ascending order, observes every probe (absent ones included) and
/// leaves the same predicate in the read set, so the choice never enters a
/// cursor, a seal or an answer. Admission and scope admission are the caller's:
/// it decides the facts in [`JoinAccessInputs`], this chooses the read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JoinAccess {
    /// One grouped read counting matches per probe at the held cut. It
    /// settles every probe in one window and needs no right row, so only a
    /// join that emits no right row (semi, anti) may use it.
    Existence,
    /// One unique point lookup per probe. A relation that discloses rows one
    /// at a time admits each point by itself; a unique index holds at most
    /// one row per probe, so the probes are complete.
    Points,
    /// Exact-prefix index reads, one probe at a time. A per-row protected
    /// relation refuses unordered membership ranges (`anyOf`), so a non-unique
    /// index or a residual predicate reads each probe's own exact-prefix run
    /// with ordinary per-row admission, staged overlays and residual filtering.
    Runs,
    /// One ordered membership range over the probes, truncated at the
    /// window. A truncated window settles every probe below its last key.
    Batch,
}

/// How a [`JoinAccess::Batch`] right side reads the next probe of a left
/// window that no batched right window has settled. Either access returns the probe's run in right
/// index order, so the choice changes reads, never pairs, their order, a
/// resume position or the probes the read set covers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProbeAccess {
    /// One batched window over the unsettled probes of the left window,
    /// in ascending key order from the least of them. It settles each
    /// strictly below its last key, so it settles its least probe or proves
    /// that probe's run alone fills the window. Successive windows advance
    /// in key order whatever the left order, so no probe is batched twice.
    Batch,
    /// This probe's run alone, as resumable pages.
    Run,
}

impl From<JoinStrategy> for PhysicalStrategy {
    fn from(strategy: JoinStrategy) -> Self {
        match strategy {
            JoinStrategy::Nested => Self::JoinNested,
            JoinStrategy::Seek => Self::JoinSeek,
            JoinStrategy::Merge => Self::JoinMerge,
            JoinStrategy::Sorted => Self::JoinSorted,
        }
    }
}

impl From<JoinAccess> for PhysicalStrategy {
    fn from(access: JoinAccess) -> Self {
        match access {
            JoinAccess::Existence => Self::JoinExistence,
            JoinAccess::Points => Self::JoinPoints,
            JoinAccess::Runs => Self::JoinRuns,
            JoinAccess::Batch => Self::JoinBatch,
        }
    }
}

impl From<ProbeAccess> for PhysicalStrategy {
    fn from(access: ProbeAccess) -> Self {
        match access {
            ProbeAccess::Batch => Self::ProbeBatch,
            ProbeAccess::Run => Self::ProbeRun,
        }
    }
}
