//! Unified bounded physical planning over already admitted inputs.
//!
//! No physical choice ever enters a logical cursor, seal, or answer, and no
//! choice may alter delivered [`crate::algebra::Properties`]. Legality from
//! query algebra and scope admission constraints strictly gates cost selection:
//! disallowed candidates never enter cost comparison and are recorded in
//! bounded, closed-vocabulary [`PlanReceipt`]s that carry zero protected
//! literals, schema identifiers, or hidden cardinalities.

#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::*;

use std::cell::Cell;

use {rtdb_value::error::{Anomaly, Result}, rtdb_domain::scope::{ScopeFilter, RowAccess}};

use crate::{
    algebra::{AccessPredicate, FastPathRefusal, MaintainedAdmissionEvidence, Properties, ValidTime},
    errors::INVALID_PREDICATE,
    model::{TableDef, TableName},
    optimizer::{Choice, Reason},
    query::{
        equijoin::{KeyWithoutOrder, Mode},
        join_chain::{self, DagRelationship, MAX_RELATIONSHIPS},
        resumable::{SeekInputs, SeekPlan, plan_group_seek_with_receipt},
    },
    read::ExactFallback,
};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod checked;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scope_admitted;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod join_runs;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod planning_step;

pub use scope_admitted::{RejectionReason, SelectionBasis, StatsProvenance, StatsSource};
pub use join_runs::{JoinStrategy, Run};
use join_runs::{JoinRuns, Right};
use checked::{OrderFault, may_list, order_fault};
use scope_admitted::{is_public_clear, is_public_clear_atemporal};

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

/// Map an authoritative algebra [`FastPathRefusal`] directly into a closed
/// planner [`RejectionReason`] without duplicating admissibility checks (`X16-G3`).
const fn fast_path_rejection(refusal: FastPathRefusal) -> RejectionReason {
    match refusal {
        FastPathRefusal::NotExact => RejectionReason::RequiresExactAnswer,
        FastPathRefusal::ScopeRestricted
        | FastPathRefusal::RowFiltered
        | FastPathRefusal::ScopeUnbound
        | FastPathRefusal::ScopeMismatch
        | FastPathRefusal::EpochDrifted
        | FastPathRefusal::CutUncovered
        | FastPathRefusal::StandingLapsed
        | FastPathRefusal::IncompleteCoverage => RejectionReason::DisallowedByScope,
        FastPathRefusal::RowExclusionSensitive | FastPathRefusal::ContinuationForbidden => {
            RejectionReason::RowExclusionSensitive
        },
        FastPathRefusal::ExpiryEnforced
        | FastPathRefusal::ClockBound
        | FastPathRefusal::TemporalAxisNotAtemporal
        | FastPathRefusal::ValidModeMismatch => RejectionReason::ValidTimeIncompatible,
        FastPathRefusal::OrderNotTieBroken => RejectionReason::OrderNotSatisfied,
        FastPathRefusal::UnsupportedRankOrder => RejectionReason::UnsupportedShape,
    }
}

/// A receipt as the reader of its answer may see it.
pub trait ShownReceipt {
    /// Drops every reason that depends on data or statistics, and any basis that does, unless the read is public and clear
    /// (`F16-05`, `F16-12`).
    fn sanitize_for_scope(self, access_predicate: &AccessPredicate, allow_cost_alternatives: bool) -> Self;
}

impl ShownReceipt for PlanReceipt {
    fn sanitize_for_scope(
        mut self,
        access_predicate: &AccessPredicate,
        allow_cost_alternatives: bool,
    ) -> Self {
        let clear = is_public_clear(access_predicate, allow_cost_alternatives);
        self.rejected.retain(|candidate| candidate.reason.is_shown(clear));
        self.basis = self.basis.shown(clear);
        self
    }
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

/// One typed physical plan paired with its scope-safe [`PlanReceipt`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlanChoice<T> {
    pub plan: T,
    pub receipt: PlanReceipt,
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

/// Physical index shape observed for one probed right join key.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd)]
pub enum IndexShape {
    /// No supporting ordered index shape known.
    #[default]
    None,
    /// Unique index covering the exact full join key (`indexed_len == key_arity == index_arity`).
    UniqueExactKey,
    /// Non-unique ordered index covering the full join key (`indexed_len == key_arity`).
    OrderedFullKey,
    /// Ordered index covering only a leading prefix of a composite join key (`1 <= indexed_len < key_arity`).
    OrderedPrefixKey,
    /// Already-materialized in-request right partner with an exact sorted/keyed index.
    MaterializedKeyed,
    /// Already-materialized in-request right partner without an equijoin key (nested scan / non-equi).
    MaterializedUnkeyed,
}

/// Optional committed statistics for one relation or index candidate with explicit provenance.
/// Consulted only when the reader is unrestricted on public clear atemporal inputs at the exact
/// snapshot cut and no uncommitted staged overlay invalidates the estimate; missing, partial,
/// stale, or unauthorized inputs trigger deterministic fallback without fabricated defaults.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RelationStats {
    /// Snapshot provenance and admissibility metadata.
    pub provenance: StatsProvenance,
    /// Committed row count at the held cut, if known.
    pub committed_rows: Option<u64>,
    /// Distinct non-null join-key count (NDV) for the probed key, if known.
    pub distinct_keys: Option<u64>,
    /// Maximum multiplicity of any single join key (heavy-hitter skew evidence), if known.
    pub max_key_fanout: Option<u64>,
    /// Measured mean fanout in milli-rows (`1_000 == 1.0x`), derived from `(committed_rows, distinct_keys)`.
    pub mean_fanout_milli: Option<u64>,
    /// Observed physical index shape for the join key.
    pub index_shape: IndexShape,
    /// Measured predicate selectivity in basis points (`0..=10_000`), populated ONLY from
    /// snapshot/index evidence (never fabricated).
    pub selectivity_bps: Option<u16>,
    /// Observed mean row size in bytes, if known.
    pub mean_row_bytes: Option<u64>,
    /// Whether committed statistics are stale or invalidated.
    pub stale: bool,
}

impl RelationStats {
    pub const UNAVAILABLE: Self = Self {
        provenance: StatsProvenance::UNAVAILABLE,
        committed_rows: None,
        distinct_keys: None,
        max_key_fanout: None,
        mean_fanout_milli: None,
        index_shape: IndexShape::None,
        selectivity_bps: None,
        mean_row_bytes: None,
        stale: false,
    };

    /// Fail-closed statistics returned whenever row-level visibility or reader scope
    /// withholds table statistics. Carries zero counts or sketches.
    pub const fn withheld_by_scope() -> Self {
        Self {
            provenance: StatsProvenance {
                covers_hidden_rows: true,
                ..StatsProvenance::UNAVAILABLE
            },
            ..Self::UNAVAILABLE
        }
    }

    /// Fail-closed statistics returned when a table carries valid-time or expiry versions
    /// that could make table-wide counts disagree with visible rows at the read instant.
    pub const fn withheld_for_temporal_versions() -> Self {
        Self {
            provenance: StatsProvenance {
                includes_invisible_versions: true,
                ..StatsProvenance::UNAVAILABLE
            },
            ..Self::UNAVAILABLE
        }
    }

    /// Fail-closed stale marker when snapshot statistics do not match the requested cut
    /// (for example, a historical read `cut < head` against head-only catalog metadata).
    pub const fn stale_for_cut(stats_cut: Option<u64>) -> Self {
        Self {
            provenance: StatsProvenance {
                source: StatsSource::CatalogSketchAtHead,
                stats_cut,
                cut_exact: false,
                committed_only: true,
                sketches_dropped: false,
                includes_invisible_versions: false,
                covers_hidden_rows: false,
            },
            stale: true,
            ..Self::UNAVAILABLE
        }
    }

    const fn unique_distinct(index_shape: IndexShape, committed_rows: u64, distinct_keys: Option<u64>) -> Option<u64> {
        match (index_shape, distinct_keys) {
            (IndexShape::UniqueExactKey, None) => Some(committed_rows),
            (_, d) => d,
        }
    }

    const fn unique_max_fanout(index_shape: IndexShape, committed_rows: u64, max_key_fanout: Option<u64>) -> Option<u64> {
        match (index_shape, max_key_fanout) {
            (IndexShape::UniqueExactKey, None) if committed_rows > 0 => Some(1),
            (_, m) => m,
        }
    }

    /// Construct exact cut-consistent snapshot statistics (e.g. from `rtdb-typed-memory`).
    #[allow(clippy::too_many_arguments)]
    pub const fn from_exact_snapshot(
        cut: u64,
        committed_rows: u64,
        distinct_keys: Option<u64>,
        max_key_fanout: Option<u64>,
        index_shape: IndexShape,
        selectivity_bps: Option<u16>,
        mean_row_bytes: Option<u64>,
        sketches_dropped: bool,
    ) -> Self {
        let effective_distinct = Self::unique_distinct(index_shape, committed_rows, distinct_keys);
        Self {
            provenance: StatsProvenance {
                source: StatsSource::ExactSnapshotSummary, stats_cut: Some(cut), cut_exact: true,
                committed_only: true, sketches_dropped, includes_invisible_versions: false, covers_hidden_rows: false,
            },
            committed_rows: Some(committed_rows),
            distinct_keys: effective_distinct,
            max_key_fanout: Self::unique_max_fanout(index_shape, committed_rows, max_key_fanout),
            mean_fanout_milli: planning_step::mean_fanout_milli_calc(committed_rows, effective_distinct),
            index_shape, selectivity_bps, mean_row_bytes, stale: sketches_dropped,
        }
    }

    /// Construct head-consistent catalog + HLL sketch statistics (from durable `rtdb-database`).
    pub const fn from_catalog_sketch(
        cut: u64,
        committed_rows: u64,
        distinct_keys: Option<u64>,
        index_shape: IndexShape,
        selectivity_bps: Option<u16>,
        sketches_dropped: bool,
    ) -> Self {
        let effective_distinct = Self::unique_distinct(index_shape, committed_rows, distinct_keys);
        Self {
            provenance: StatsProvenance {
                source: StatsSource::CatalogSketchAtHead, stats_cut: Some(cut), cut_exact: true,
                committed_only: true, sketches_dropped, includes_invisible_versions: false, covers_hidden_rows: false,
            },
            committed_rows: Some(committed_rows),
            distinct_keys: effective_distinct,
            max_key_fanout: Self::unique_max_fanout(index_shape, committed_rows, None),
            mean_fanout_milli: planning_step::mean_fanout_milli_calc(committed_rows, effective_distinct),
            index_shape, selectivity_bps, mean_row_bytes: None, stale: sketches_dropped,
        }
    }

    /// Construct exact admitted statistics for an already-materialized in-request intermediate.
    pub const fn from_materialized(
        cut: Option<u64>,
        rows: u64,
        distinct_keys: Option<u64>,
        max_key_fanout: Option<u64>,
        index_shape: IndexShape,
    ) -> Self {
        Self {
            provenance: StatsProvenance {
                source: StatsSource::MaterializedInput, stats_cut: cut, cut_exact: true,
                committed_only: true, sketches_dropped: false, includes_invisible_versions: false, covers_hidden_rows: false,
            },
            committed_rows: Some(rows), distinct_keys, max_key_fanout,
            mean_fanout_milli: planning_step::mean_fanout_milli_calc(rows, distinct_keys),
            index_shape,
            selectivity_bps: if rows == 0 { Some(0) } else { None },
            mean_row_bytes: None, stale: false,
        }
    }

    /// Strict step-level usability check ensuring zero fabricated defaults and zero
    /// partial-stats cost inversion (`CH-03`).
    pub const fn is_usable_for_step(
        &self,
        props: &Properties,
        mode: Mode,
        unique: bool,
        staged: bool,
        allow_cost_alternatives: bool,
        expected_cut: Option<u64>,
    ) -> bool {
        planning_step::step_stats_usable(
            self.stale,
            staged,
            is_public_clear_atemporal(props, allow_cost_alternatives),
            self.provenance.is_admissible(expected_cut),
            self.committed_rows,
            unique,
            matches!(self.index_shape, IndexShape::MaterializedUnkeyed),
            self.provenance.sketches_dropped,
            matches!(mode, Mode::Inner | Mode::Left),
            matches!(self.distinct_keys, Some(d) if d > 0),
            self.mean_fanout_milli.is_some(),
            self.selectivity_bps.is_some(),
        )
    }

    const fn resolve_mean_fanout(&self, rows: u64) -> Option<u64> {
        match self.mean_fanout_milli {
            Some(m) => Some(m),
            None => planning_step::mean_fanout_milli_calc(rows, self.distinct_keys),
        }
    }

    /// Skew-adjusted effective fanout in milli-rows (`1_000 == 1.0x`) for one matched key.
    pub const fn effective_fanout_milli(&self, unique: bool) -> Option<u64> {
        let Some(rows) = self.committed_rows else { return None; };
        if rows == 0 { return Some(0); }
        if unique { return Some(1_000); }
        if matches!(self.index_shape, IndexShape::MaterializedUnkeyed) { return Some(planning_step::unkeyed_fanout(rows)); }
        let Some(mean) = self.resolve_mean_fanout(rows) else { return None; };
        let skew = planning_step::skew_fanout_bound_milli(rows, self.max_key_fanout);
        Some(planning_step::adjusted_fanout(mean, skew))
    }

    const fn expected_multiplier_nonempty(&self, rows: u64, mode: Mode, unique: bool, left_domain: Option<u64>) -> Option<u64> {
        let sel_bps = planning_step::multiplier_clamp_bps(self.selectivity_bps);
        let right_ndv = planning_step::right_domain(self.distinct_keys, rows, unique);
        let match_prob = planning_step::match_prob_milli(left_domain, right_ndv);
        if matches!(mode, Mode::Semi | Mode::Anti) {
            let has_evidence = planning_step::match_evidence(
                right_ndv.is_some(), self.selectivity_bps.is_some(), matches!(self.index_shape, IndexShape::MaterializedUnkeyed),
            );
            return planning_step::semi_or_anti_multiplier(matches!(mode, Mode::Anti), has_evidence, match_prob, sel_bps);
        }
        let Some(fanout) = self.effective_fanout_milli(unique) else { return None; };
        Some(planning_step::inner_or_left_multiplier(matches!(mode, Mode::Left), fanout, match_prob, sel_bps))
    }

    /// Expected output multiplier in milli-rows (`1_000 == 1.0x`) given optional left-side
    /// key domain cardinality (`left_domain`: base key NDV or base row count).
    pub const fn expected_multiplier_milli(
        &self,
        mode: Mode,
        unique: bool,
        left_domain: Option<u64>,
    ) -> Option<u64> {
        let Some(rows) = self.committed_rows else { return None; };
        if rows == 0 {
            return Some(match mode { Mode::Inner | Mode::Semi => 0, Mode::Left | Mode::Anti => 1_000 });
        }
        self.expected_multiplier_nonempty(rows, mode, unique, left_domain)
    }
}

/// The most right ordinals `Sorted` keeps. The enclosing operator caps each
/// input at its own window, which bounds this workspace.
pub const JOIN_SCRATCH_BYTES: usize = crate::query::equijoin::SIDE_LIMIT * size_of::<usize>();

/// Exact properties of two admitted vectors, including duplicates and nulls.
/// An ordered right vector is non-decreasing with nulls first. An ordered left
/// vector is non-decreasing over its present keys. Nulls never probe.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JoinInputs {
    pub left: usize,
    pub right: usize,
    pub left_ordered: bool,
    pub right_ordered: bool,
}

impl JoinInputs {
    pub fn of<K: Ord>(left: &[Option<K>], right: &[Option<K>]) -> Self {
        Self::beside(left, right.len(), &Right::of(right))
    }

    fn beside<K: Ord>(left: &[Option<K>], right: usize, rows: &Right<'_, K>) -> Self {
        let mut present = left.iter().flatten();
        let left_ordered = present.next().is_none_or(|first| {
            present.try_fold(first, |last, key| (last <= key).then_some(key)).is_some()
        });
        Self {
            left: left.len(),
            right,
            left_ordered,
            right_ordered: rows.rises(),
        }
    }
}

/// Bytes of ordinal workspace `Sorted` allocates for this right length.
pub const fn sorted_workspace(right: usize) -> usize {
    right.saturating_mul(size_of::<usize>())
}

/// The most bytes matching against this right length holds at once, whichever
/// strategy runs: the sorted ordinals, or one direct scan's list, which at
/// most triples its final size while it grows.
pub const fn run_workspace(right: usize) -> usize {
    sorted_workspace(right).saturating_mul(3).saturating_add(4 * size_of::<usize>())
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

/// Exact facts about one join's right side, decided by the caller's
/// admission over the frame that reads it. No estimate enters: a fact the
/// caller cannot establish exactly is stated as its conservative value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JoinAccessInputs {
    /// The join emits right rows (inner, left), not only whether a probe
    /// matched (semi, anti).
    pub rows: bool,
    /// The right relation discloses rows only one at a time.
    pub per_row: bool,
    /// The probed index is unique and its only unbound field is the join key, over all places that the reader sees. A unique
    /// condition holds at one place, so it says this only where the key fixes the place of its row too.
    pub unique_point: bool,
    /// The reading transaction staged writes to the right relation. A
    /// grouped read measures committed facts only, so it would miss them.
    pub staged: bool,
    /// The store may measure the join key per group for this reader: the
    /// relation is an ordinary committed table and the key is readable in
    /// the clear by the frame.
    pub measurable: bool,
    /// The right side carries a residual predicate. A point lookup tests
    /// none, and a grouped read tests one only over its covering index, so
    /// a clear side reads the batched range and a per-row side reads exact-prefix runs.
    pub residual: bool,
}

impl JoinAccessInputs {
    /// Derive physical access inputs directly from delivered right-side algebra properties.
    /// Per-row scope admission and non-clear keys conservatively disable [`JoinAccess::Existence`].
    pub const fn from_properties(
        mode: crate::query::equijoin::Mode,
        right: &crate::algebra::Properties,
        unique_point: bool,
        staged: bool,
        residual: bool,
    ) -> Self {
        Self {
            rows: crate::query::equijoin::shows_right(mode),
            per_row: right.access_predicate.row_filtered,
            unique_point,
            staged,
            measurable: right.can_use_existence_access(),
            residual,
        }
    }
}

/// Choose the right side's access. Per-row scope admission never uses membership
/// batches (`anyOf`) or grouped existence: a unique key without a residual
/// predicate reads points, and a non-unique key or residual predicate reads
/// exact-prefix runs. On a clear relation, a residual predicate reads the
/// batched range; a semi or anti join over a measurable, unstaged relation
/// reads grouped existence, which keeps one entry per matched probe however
/// hot the key, so fanout never changes its work; everything else reads the
/// batched range, whose staged overlay and truncation rules are the
/// operator's. Changing fanout, staging or authority between two calls may
/// change the choice; it never changes pairs, order or refusals.
pub fn join_access(inputs: JoinAccessInputs) -> JoinAccess {
    let JoinAccessInputs { rows, per_row, unique_point, staged, measurable, residual } = inputs;
    match planning_step::choose_join_access(rows, per_row, unique_point, staged, measurable, residual) {
        planning_step::JoinAccessTag::Existence => JoinAccess::Existence,
        planning_step::JoinAccessTag::Points => JoinAccess::Points,
        planning_step::JoinAccessTag::Runs => JoinAccess::Runs,
        planning_step::JoinAccessTag::Batch => JoinAccess::Batch,
    }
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

/// What the caller observed about an unsettled probe, all from admitted
/// reads of this request. No statistic is consulted, so an absent or stale
/// estimate cannot steer the choice and a scoped reader learns nothing that
/// its own reads did not return. Nothing here enters a position or seal: a
/// resumed request starts again from `ProbeInputs::fresh`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ProbeInputs {
    /// Distinct present probes from this one to the end of the left window.
    pub unsettled: usize,
    /// Pairs this request may still emit.
    pub room: usize,
    /// Consecutive batched windows of this request that settled no probe,
    /// because the run at their first probe alone filled the window.
    pub misses: u32,
    /// Runs read since the last batched window.
    pub runs: usize,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
impl ProbeInputs {
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        out.unsettled == unsettled, out.room == room, out.misses == 0, out.runs == 0,
    ))]
    pub fn fresh(unsettled: usize, room: usize) -> Self { Self { unsettled, room, misses: 0, runs: 0 } }

    /// Records a batched window. It settled at least one probe, or it
    /// proved its first probe hot.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(ensures
        final(self).unsettled == old(self).unsettled, final(self).room == old(self).room,
        final(self).runs == 0,
        final(self).misses as int == if settled_any { 0int } else if old(self).misses == u32::MAX {
            u32::MAX as int
        } else { old(self).misses + 1 },
    ))]
    pub fn batched(&mut self, settled_any: bool) {
        self.misses = if settled_any { 0 } else { self.misses.saturating_add(1) };
        self.runs = 0;
    }

    /// Records a settled run.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(ensures
        final(self).unsettled == old(self).unsettled, final(self).room == old(self).room,
        final(self).misses == old(self).misses,
        final(self).runs as int == if old(self).runs == usize::MAX { usize::MAX as int } else { old(self).runs + 1 },
    ))]
    pub fn ran(&mut self) { self.runs = self.runs.saturating_add(1); }
}

/// Replans after every settled run, so one hot key does not turn every
/// later probe of the window into its own read. A batch either settles its
/// first probe or proves it hot, and a hot first probe is then read as a
/// run. After `m` consecutive batches that proved hot keys, the next batch
/// waits for `2^m - 1` runs, so a window of only hot keys wastes at most
/// `log2(probes) + 1` batches beyond its runs, while a single hot key costs
/// one batch, its run and one batch for everything after it. A single probe
/// or a single pair of room reads the run, whose page is no wider than the
/// room.
pub fn probe_access(inputs: ProbeInputs) -> ProbeAccess {
    let ProbeInputs { unsettled, room, misses, runs } = inputs;
    let backoff = 1usize.checked_shl(misses).map_or(usize::MAX, |runs| runs - 1);
    match planning_step::choose_probe_access(unsettled, room, runs, backoff) {
        planning_step::ProbeAccessTag::Run => ProbeAccess::Run,
        planning_step::ProbeAccessTag::Batch => ProbeAccess::Batch,
    }
}

/// Exact disclosed inputs for sizing one right-side equality join window.
/// Consults no hidden rows or global statistics, and never enters a cursor or seal.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RightWindowInputs {
    /// Remaining disclosed memory headroom in the request's account.
    pub remaining_bytes: u64,
    /// Caller's maximum row count for this read (clamped to `1..=SIDE_LIMIT`).
    pub max_rows: usize,
    /// Mean disclosed bytes per right row observed earlier in this request, if any.
    pub observed_row_bytes: Option<u64>,
    /// Maximum scan/read byte cap for one side read (e.g., `PageWork::DEFAULT_BYTES`).
    pub max_read_bytes: u64,
}

/// Adaptive row limit and disclosed-row byte target for one right-side read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RightWindow {
    /// Row limit for the right side read (`1..=SIDE_LIMIT`).
    pub rows: usize,
    /// Disclosed-row byte target at which a multi-row window stops early with `done = false`.
    /// Row 0 is always admitted if it fits remaining memory, even when wider than `target_bytes`.
    pub target_bytes: u64,
}

/// Size one right-side batch or run page from disclosed request headroom and observed row width.
/// Reserves half the remaining account (and at most half the side-read byte budget) so keys,
/// lowering and output rows retain room beside the window. Always admits at least one row so a
/// caller either makes progress or refuses `ResourceExhausted` on that row.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
    1 <= out.rows <= planning_step::SIDE_LIMIT,
    1 <= inputs.max_rows <= planning_step::SIDE_LIMIT ==> out.rows <= inputs.max_rows,
    out.target_bytes <= inputs.remaining_bytes,
    out.target_bytes == 0 <==> inputs.remaining_bytes == 0,
    inputs.max_read_bytes >= 2 ==> out.target_bytes <= inputs.max_read_bytes / 2,
))]
pub fn adaptive_right_window(inputs: RightWindowInputs) -> RightWindow {
    let target_bytes = planning_step::adaptive_target_bytes(inputs.remaining_bytes, inputs.max_read_bytes);
    let rows = planning_step::adaptive_window_rows(target_bytes, inputs.observed_row_bytes, inputs.max_rows);
    RightWindow { rows, target_bytes }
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

fn collect_join_probe_candidates(
    inputs: JoinInputs,
    scratch_bytes: usize,
) -> (Vec<(JoinStrategy, usize)>, Vec<RejectedCandidate>) {
    let JoinInputs { left, right, left_ordered, right_ordered } = inputs;
    let depth = (usize::BITS - right.leading_zeros()) as usize;
    let seek_cost = left.saturating_mul(2 * depth);
    let mut legal = Vec::with_capacity(4);
    let mut rejected = Vec::with_capacity(4);
    legal.push((JoinStrategy::Nested, left.saturating_mul(right)));
    if right_ordered {
        legal.push((JoinStrategy::Seek, seek_cost));
        if left_ordered {
            legal.push((JoinStrategy::Merge, right.saturating_add(left.saturating_mul(depth))));
        } else {
            rejected.push(RejectedCandidate::new(PhysicalStrategy::JoinMerge, RejectionReason::OrderNotSatisfied));
        }
        rejected.push(RejectedCandidate::new(PhysicalStrategy::JoinSorted, RejectionReason::HigherEstimatedCost));
    } else {
        rejected.push(RejectedCandidate::new(PhysicalStrategy::JoinSeek, RejectionReason::OrderNotSatisfied));
        rejected.push(RejectedCandidate::new(PhysicalStrategy::JoinMerge, RejectionReason::OrderNotSatisfied));
        if scratch_bytes >= sorted_workspace(right) {
            legal.push((JoinStrategy::Sorted, right.saturating_mul(depth).saturating_add(seek_cost)));
        } else {
            rejected.push(RejectedCandidate::new(PhysicalStrategy::JoinSorted, RejectionReason::OverMemoryBound));
        }
    }
    (legal, rejected)
}

fn select_best_join_strategy(
    legal: &[(JoinStrategy, usize)],
    rejected: &mut Vec<RejectedCandidate>,
) -> JoinStrategy {
    let mut best = (JoinStrategy::Nested, usize::MAX);
    for &(strategy, cost) in legal {
        if cost < best.1 { best = (strategy, cost); }
    }
    for &(strategy, _) in legal {
        if strategy != best.0 {
            rejected.push(RejectedCandidate::new(PhysicalStrategy::from(strategy), RejectionReason::HigherEstimatedCost));
        }
    }
    best.0
}

/// Choose the in-memory equality probe strategy with legality, order, and memory
/// rejection tracking, sanitized for scope admission (`C03-1`, `C03-4`, `F16-05`).
pub fn plan_join_strategy(
    inputs: JoinInputs,
    scratch_bytes: usize,
    access_predicate: &AccessPredicate,
    allow_cost_alternatives: bool,
) -> PlanChoice<JoinStrategy> {
    if planning_step::join_probe_empty(inputs.left, inputs.right) {
        let receipt = PlanReceipt::with_rejected(
            PlanDomain::JoinProbe,
            PhysicalStrategy::JoinNested,
            SelectionBasis::CompleteZero,
            [
                RejectedCandidate::new(PhysicalStrategy::JoinSeek, RejectionReason::HigherEstimatedCost),
                RejectedCandidate::new(PhysicalStrategy::JoinMerge, RejectionReason::HigherEstimatedCost),
                RejectedCandidate::new(PhysicalStrategy::JoinSorted, RejectionReason::HigherEstimatedCost),
            ],
        )
        .sanitize_for_scope(access_predicate, allow_cost_alternatives);
        return PlanChoice { plan: JoinStrategy::Nested, receipt };
    }
    let (legal, mut rejected) = collect_join_probe_candidates(inputs, scratch_bytes);
    let chosen = select_best_join_strategy(&legal, &mut rejected);
    let basis = if legal.len() == 1 { SelectionBasis::OnlyLegalCandidate } else { SelectionBasis::CostEstimated };
    let receipt = PlanReceipt::with_rejected(PlanDomain::JoinProbe, PhysicalStrategy::from(chosen), basis, rejected)
        .sanitize_for_scope(access_predicate, allow_cost_alternatives);
    PlanChoice { plan: chosen, receipt }
}

fn join_access_rejection_per_row(inputs: JoinAccessInputs, chosen: JoinAccess) -> (SelectionBasis, Vec<RejectedCandidate>) {
    let mut rejected = vec![
        RejectedCandidate::new(PhysicalStrategy::JoinExistence, RejectionReason::DisallowedByScope),
        RejectedCandidate::new(PhysicalStrategy::JoinBatch, RejectionReason::DisallowedByScope),
    ];
    if chosen == JoinAccess::Points {
        rejected.push(RejectedCandidate::new(PhysicalStrategy::JoinRuns, RejectionReason::HigherEstimatedCost));
        (SelectionBasis::DeclarativePreference, rejected)
    } else {
        let reason = if !inputs.unique_point { RejectionReason::NonUniqueKey } else { RejectionReason::ResidualPredicatePresent };
        rejected.push(RejectedCandidate::new(PhysicalStrategy::JoinPoints, reason));
        (SelectionBasis::OnlyLegalCandidate, rejected)
    }
}

fn join_access_rejection_clear(inputs: JoinAccessInputs, chosen: JoinAccess) -> (SelectionBasis, Vec<RejectedCandidate>) {
    if chosen == JoinAccess::Existence {
        return (
            SelectionBasis::DeclarativePreference,
            vec![RejectedCandidate::new(PhysicalStrategy::JoinBatch, RejectionReason::HigherEstimatedCost)],
        );
    }
    let reason = if inputs.rows {
        RejectionReason::UnsupportedShape
    } else if inputs.residual {
        RejectionReason::ResidualPredicatePresent
    } else if inputs.staged {
        RejectionReason::StagedOverlayPresent
    } else {
        RejectionReason::DisallowedByScope
    };
    (SelectionBasis::OnlyLegalCandidate, vec![RejectedCandidate::new(PhysicalStrategy::JoinExistence, reason)])
}

/// Choose the right-side equality join access path directly from authoritative
/// algebra [`Properties`], recording why disallowed or higher-cost alternatives
/// were rejected (`C03-1`, `C03-4`, `F16-05`, `F16-12`).
pub fn plan_join_access(
    mode: Mode,
    right: &Properties,
    unique_point: bool,
    staged: bool,
    residual: bool,
    allow_cost_alternatives: bool,
) -> PlanChoice<JoinAccess> {
    let inputs = JoinAccessInputs::from_properties(mode, right, unique_point, staged, residual);
    let chosen = join_access(inputs);
    let (basis, rejected) = if inputs.per_row {
        join_access_rejection_per_row(inputs, chosen)
    } else {
        join_access_rejection_clear(inputs, chosen)
    };
    let receipt = PlanReceipt::with_rejected(PlanDomain::JoinAccess, PhysicalStrategy::from(chosen), basis, rejected)
        .sanitize_for_scope(&right.access_predicate, allow_cost_alternatives);
    PlanChoice { plan: chosen, receipt }
}

/// Choose batch vs single-run right probing for an unsettled equality join probe,
/// returning a scope-sanitized adaptive receipt.
pub fn plan_probe_access(
    inputs: ProbeInputs,
    access_predicate: &AccessPredicate,
    allow_cost_alternatives: bool,
) -> PlanChoice<ProbeAccess> {
    let chosen = probe_access(inputs);
    let other = match chosen {
        ProbeAccess::Batch => PhysicalStrategy::ProbeRun,
        ProbeAccess::Run => PhysicalStrategy::ProbeBatch,
    };
    let basis = if inputs.unsettled < 2 || inputs.room < 2 {
        SelectionBasis::DeclarativePreference
    } else {
        SelectionBasis::AdaptiveRuntime
    };
    let receipt = PlanReceipt::with_rejected(
        PlanDomain::JoinAccess,
        PhysicalStrategy::from(chosen),
        basis,
        [RejectedCandidate::new(other, RejectionReason::HigherEstimatedCost)],
    )
    .sanitize_for_scope(access_predicate, allow_cost_alternatives);
    PlanChoice { plan: chosen, receipt }
}

/// Summarize observed in-memory equality-probe strategy windows into a
/// well-formed, scope-sanitized [`PlanReceipt`]. A caller that
/// joins outside the engine states its probes with it.
pub fn plan_join_probe_summary(
    dominant: Option<JoinStrategy>,
    run_reads: usize,
    access_predicate: &AccessPredicate,
    allow_cost_alternatives: bool,
) -> PlanReceipt {
    let (strategy, basis) = match dominant {
        Some(strategy) => (PhysicalStrategy::from(strategy), SelectionBasis::AdaptiveRuntime),
        None if run_reads > 0 => (PhysicalStrategy::ProbeRun, SelectionBasis::AdaptiveRuntime),
        None => (PhysicalStrategy::NoAccess, SelectionBasis::CompleteZero),
    };
    PlanReceipt::new(strategy.domain(), strategy, basis)
        .sanitize_for_scope(access_predicate, allow_cost_alternatives)
}

/// One relationship candidate for bounded multiway join ordering.
#[derive(Clone, Debug)]
pub struct JoinOrderCandidate<'a> {
    /// Earlier relations read by this relationship's left key expressions (`0` is base,
    /// `1..=N` are earlier relationship results `step + 1`).
    pub parents: Vec<usize>,
    /// Additional explicit precedence constraints (`0..N` step indices) that MUST execute
    /// strictly before this step (e.g., noncommuting or fallible evaluation barriers).
    pub must_precede_by: Vec<usize>,
    pub mode: Mode,
    /// True iff the probed right key is unique (at most one partner per left tuple).
    pub unique: bool,
    /// False when this step has observable side effects or fallible expression evaluation
    /// that forbids commuting it across earlier or later filtering steps.
    pub commutes: bool,
    /// Authoritative delivered properties of this relationship's right side.
    pub right_properties: &'a Properties,
    /// True iff uncommitted staged writes overlay this relationship's right side.
    pub staged: bool,
    /// Optional measured distinct-key count on the left key column when `parents == [0]`
    /// and the base relation is a committed unstaged public table.
    pub left_key_distinct: Option<u64>,
    /// Committed or materialized statistics for this right side, carrying snapshot provenance.
    pub stats: RelationStats,
}

/// Inputs to bounded multiway join-order planning (`1..=MAX_RELATIONSHIPS`).
#[derive(Clone, Debug)]
pub struct JoinOrderInputs<'a> {
    pub candidates: &'a [JoinOrderCandidate<'a>],
    pub base_admission: &'a AccessPredicate,
    pub base_valid_time: ValidTime,
    pub base_staged: bool,
    pub protected_order_fixed: bool,
    pub allow_cost_alternatives: bool,
    /// Optional committed base-table row count for cost scaling (defaults to neutral unit
    /// scale `1_000` when absent).
    pub base_rows: Option<u64>,
    /// Expected snapshot cut that every candidate's [`StatsProvenance`] must match exactly.
    pub expected_cut: Option<u64>,
}

/// Target of one join step in a snapshot-backed [`JoinOrderPlanRequest`].
/// Committed table targets NEVER carry client-supplied costs or cardinalities.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JoinOrderTarget {
    Table {
        table: TableName,
        index: String,
        /// Right join-key column names in index order (`1..=MAX_JOIN_KEYS`).
        key_columns: Vec<String>,
        index_shape: IndexShape,
        /// Optional equality-pinned side-filter column on this table (for measured selectivity only).
        filter_column: Option<String>,
        /// True when any additional unmeasured side/residual predicate applies to this right side.
        has_residual_filter: bool,
    },
    /// Already-materialized in-request intermediate right partner admitted by the caller.
    /// Remote servers MUST reject or fall back when untrusted; never overrides committed tables.
    Materialized {
        rows: u64,
        distinct_keys: Option<u64>,
        max_key_fanout: Option<u64>,
        index_shape: IndexShape,
    },
}

/// One logical/physical step specification in a [`JoinOrderPlanRequest`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JoinOrderStepSpec {
    pub parents: Vec<usize>,
    /// Additional 0-based step ordinals that MUST execute before this step.
    pub must_precede_by: Vec<usize>,
    /// False iff this join step cannot commute across earlier or later steps.
    pub commutes: bool,
    pub mode: Mode,
    pub unique: bool,
    pub right_admission: AccessPredicate,
    pub right_valid_time: ValidTime,
    pub staged: bool,
    /// Optional base-table column name probed by this step when `parents == [0]` and base is a table.
    pub base_key_column: Option<String>,
    pub target: JoinOrderTarget,
}

/// Bounded request for snapshot-backed multiway join-order planning executed next to
/// database statistics (shared by embedded `rtdb-typed-memory` and remote `rtdb-database`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JoinOrderPlanRequest {
    pub base_table: Option<TableName>,
    pub base_admission: AccessPredicate,
    pub base_valid_time: ValidTime,
    pub base_staged: bool,
    pub protected_order_fixed: bool,
    pub allow_cost_alternatives: bool,
    /// `1..=MAX_RELATIONSHIPS` (`7`) steps in declared order.
    pub steps: Vec<JoinOrderStepSpec>,
}

impl JoinOrderPlanRequest {
    /// Refuses a join on a column whose type has no order, by the name of the column. A table that `definition` does not know
    /// passes here, and its values are judged row by row.
    pub fn check_key_types<'a>(&self, definition: &impl Fn(&TableName) -> Option<&'a TableDef>) -> Result<()> {
        let check = |table: &TableName, name: &str| {
            let refused = definition(table).and_then(|def| def.column(name))
                .and_then(|column| KeyWithoutOrder::of_column(&format!("{table}.{name}"), &column.ty));
            refused.map_or(Ok(()), |key| Err(key.into_anomaly()))
        };
        for step in &self.steps {
            if let (Some(table), Some(name)) = (&self.base_table, &step.base_key_column) { check(table, name)?; }
            if let JoinOrderTarget::Table { table, key_columns, .. } = &step.target {
                for name in key_columns { check(table, name)?; }
            }
        }
        Ok(())
    }
}

/// A structural decision grants no read authority and certifies no cut.
/// Even fully materialized alternatives can require authoritative reader scope.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JoinOrderDecision {
    Static(PlanChoice<Vec<usize>>),
    NeedsSnapshot,
}

/// Validated structural skeleton of a [`JoinOrderPlanRequest`].
struct ValidatedJoinOrder {
    n: usize,
    static_order: Vec<usize>,
    parent_only_mask: [u8; MAX_RELATIONSHIPS],
    prereq_mask: [u8; MAX_RELATIONSHIPS],
    all_admission: AccessPredicate,
    covers_hidden: bool,
    all_atemporal: bool,
    any_staged: bool,
}

fn table_target_error(verdict: planning_step::TableTargetVerdict) -> Option<&'static str> {
    match verdict {
        planning_step::TableTargetVerdict::Ok => None,
        planning_step::TableTargetVerdict::EmptyIndex => Some("Join table target requires a non-empty index name"),
        planning_step::TableTargetVerdict::BadKeyCount => Some("Join table target names 1 to 8 key columns"),
        planning_step::TableTargetVerdict::EmptyKeyCol => Some("Join table target key column name cannot be empty"),
        planning_step::TableTargetVerdict::EmptyFilterCol => Some("Join table target filter column name cannot be empty"),
        planning_step::TableTargetVerdict::MaterializedShape => Some("Join table target cannot declare a materialized index shape"),
    }
}

fn validate_table_target(
    index: &str,
    key_columns: &[String],
    index_shape: IndexShape,
    filter_column: Option<&str>,
) -> Result<()> {
    let verdict = planning_step::table_target_shape_valid(
        !index.is_empty(),
        key_columns.len(),
        !key_columns.iter().any(String::is_empty),
        !filter_column.is_some_and(str::is_empty),
        matches!(index_shape, IndexShape::MaterializedKeyed | IndexShape::MaterializedUnkeyed),
    );
    match table_target_error(verdict) {
        None => Ok(()),
        Some(detail) => Err(Anomaly::from_code(INVALID_PREDICATE, detail)),
    }
}

fn validate_materialized_target(
    rows: u64,
    distinct_keys: Option<u64>,
    max_key_fanout: Option<u64>,
    index_shape: IndexShape,
) -> Result<()> {
    let invalid = |detail| Anomaly::from_code(INVALID_PREDICATE, detail);
    let is_unkeyed = match index_shape {
        IndexShape::MaterializedUnkeyed => true,
        IndexShape::MaterializedKeyed => false,
        _ => return Err(invalid("Materialized join target requires a materialized index shape")),
    };
    match planning_step::materialized_cardinality_valid(is_unkeyed, rows, distinct_keys, max_key_fanout) {
        planning_step::MaterializedCardVerdict::Ok => Ok(()),
        planning_step::MaterializedCardVerdict::UnkeyedWithStats => Err(invalid("Unkeyed materialized join target cannot carry key distinctness or fanout")),
        planning_step::MaterializedCardVerdict::DistinctExceedsRows => Err(invalid("Materialized join target distinct_keys cannot exceed rows")),
        planning_step::MaterializedCardVerdict::FanoutOutOfRange => Err(invalid("Materialized join target max_key_fanout must be within 1..=rows")),
        planning_step::MaterializedCardVerdict::ZeroDistinctWithFanout => Err(invalid("Materialized join target with zero distinct keys cannot carry max_key_fanout")),
        planning_step::MaterializedCardVerdict::DistinctPlusFanoutExceedsRows => Err(invalid("Materialized join target distinct_keys and max_key_fanout exceed rows")),
    }
}

fn validate_step_descriptor(step: &JoinOrderStepSpec) -> Result<()> {
    if step.base_key_column.as_deref().is_some_and(str::is_empty) {
        return Err(Anomaly::from_code(INVALID_PREDICATE, "Join base key column name cannot be empty"));
    }
    match &step.target {
        JoinOrderTarget::Table { index, key_columns, index_shape, filter_column, .. } => {
            validate_table_target(index, key_columns, *index_shape, filter_column.as_deref())
        }
        JoinOrderTarget::Materialized { rows, distinct_keys, max_key_fanout, index_shape } => {
            validate_materialized_target(*rows, *distinct_keys, *max_key_fanout, *index_shape)
        }
    }
}

fn build_order_masks<'a>(
    parents: impl Iterator<Item = &'a [usize]>,
    barriers: &[Vec<usize>],
) -> ([u8; MAX_RELATIONSHIPS], [u8; MAX_RELATIONSHIPS]) {
    let mut parent_only_mask = [0u8; MAX_RELATIONSHIPS];
    let mut prereq_mask = [0u8; MAX_RELATIONSHIPS];
    for ((froms, parent_only), prereq) in parents.zip(&mut parent_only_mask).zip(&mut prereq_mask) {
        for &from in froms {
            if let Some(parent) = from.checked_sub(1) {
                *parent_only |= 1u8 << parent;
                *prereq |= 1u8 << parent;
            }
        }
    }
    for (reqs, prereq) in barriers.iter().zip(&mut prereq_mask) {
        for &earlier in reqs { *prereq |= 1u8 << earlier; }
    }
    (parent_only_mask, prereq_mask)
}

fn validate_join_order_skeleton(request: &JoinOrderPlanRequest) -> Result<ValidatedJoinOrder> {
    let n = request.steps.len();
    if !planning_step::relationship_count_valid(n) {
        return Err(Anomaly::from_code(INVALID_PREDICATE, "A join names 1 to 7 relationships"));
    }
    for step in &request.steps { validate_step_descriptor(step)?; }
    let barriers = collect_join_barriers(
        n,
        request.steps.iter().enumerate().map(|(at, step)| (at, step.must_precede_by.as_slice(), step.commutes)),
    )?;
    let dag: Vec<DagRelationship> = request.steps.iter().map(|step| DagRelationship {
        parents: step.parents.clone(), mode: step.mode, unique: step.unique,
    }).collect();
    let static_order = join_chain::order_dag_with_barriers(&dag, &barriers)?;
    let (parent_only_mask, prereq_mask) = build_order_masks(request.steps.iter().map(|s| s.parents.as_slice()), &barriers);
    let all_admission = request.steps.iter().fold(request.base_admission, |acc, step| acc.join(step.right_admission));
    let all_atemporal = request.base_valid_time == ValidTime::Atemporal
        && request.steps.iter().all(|step| step.right_valid_time == ValidTime::Atemporal);
    let any_staged = request.base_staged || request.steps.iter().any(|step| step.staged);
    Ok(ValidatedJoinOrder { n, static_order, parent_only_mask, prereq_mask, all_admission, covers_hidden: false, all_atemporal, any_staged })
}

/// Validate a [`JoinOrderPlanRequest`]'s bounded relationship count, DAG parent
/// dependencies, barriers, target descriptors, and materialized cardinality invariants.
pub fn validate_join_order_request(request: &JoinOrderPlanRequest) -> Result<()> {
    validate_join_order_skeleton(request).map(|_| ())
}

impl JoinOrderPlanRequest {
    /// Validate this request's bounded structural and cardinality invariants.
    pub fn validate(&self) -> Result<()> {
        validate_join_order_request(self)
    }

    /// Decide before opening a statistics source or sending a planning request.
    pub fn determine(&self) -> Result<JoinOrderDecision> {
        let valid = validate_join_order_skeleton(self)?;
        Ok(valid.determine(self.protected_order_fixed, self.allow_cost_alternatives))
    }

    /// Only unrestricted callers may steer a snapshot plan with supplied counts.
    /// Each source still enforces table visibility separately.
    pub fn stats_access(&self, scope: &ScopeFilter) -> RowAccess<'static> {
        if *scope != ScopeFilter::Unrestricted
            && self.steps.iter().any(|step| matches!(step.target, JoinOrderTarget::Materialized { .. }))
        {
            RowAccess::Hidden
        } else {
            RowAccess::All
        }
    }

    /// Whether an admitted source may probe statistics for this request.
    pub fn may_probe_stats(&self, access: RowAccess<'_>) -> Result<bool> {
        Ok(matches!(self.determine()?, JoinOrderDecision::NeedsSnapshot)
            && matches!(access, RowAccess::All)
            && (self.base_table.is_some()
                || self.steps.iter().any(|step| matches!(step.target, JoinOrderTarget::Table { .. }))))
    }

    /// For an explicitly snapshot-less read only. Table statistics are unavailable.
    /// Never substitute this for a failed snapshot request.
    pub fn plan_without_snapshot(&self) -> Result<PlanChoice<Vec<usize>>> {
        plan_with_evidence(None, self, RowAccess::All)
    }
}

impl ValidatedJoinOrder {
    fn determine(&self, fixed: bool, allow_cost: bool) -> JoinOrderDecision {
        use planning_step::OrderDetermineVerdict;
        use RejectionReason::{DisallowedByScope, NonCommutingJoin, StagedOverlayPresent, ValidTimeIncompatible};
        use SelectionBasis::{DeterministicFallback, OnlyLegalCandidate};

        let verdict = planning_step::join_order_determine_verdict(
            fixed,
            self.covers_hidden,
            is_public_clear(&self.all_admission, true),
            self.all_atemporal,
            allow_cost,
            has_multiple_topological_orders(&self.prereq_mask, self.n),
            has_multiple_topological_orders(&self.parent_only_mask, self.n),
            self.any_staged,
        );
        let (basis, rejection) = match verdict {
            OrderDetermineVerdict::NeedsSnapshot => return JoinOrderDecision::NeedsSnapshot,
            OrderDetermineVerdict::Fixed => (OnlyLegalCandidate, Some(DisallowedByScope)),
            OrderDetermineVerdict::Scope | OrderDetermineVerdict::CostDisallowed => (DeterministicFallback, Some(DisallowedByScope)),
            OrderDetermineVerdict::Temporal => (DeterministicFallback, Some(ValidTimeIncompatible)),
            OrderDetermineVerdict::SingleOrder => (OnlyLegalCandidate, None),
            OrderDetermineVerdict::SingleOrderByBarriers => (OnlyLegalCandidate, Some(NonCommutingJoin)),
            OrderDetermineVerdict::Staged => (DeterministicFallback, Some(StagedOverlayPresent)),
        };
        self.build_static_decision(fixed, allow_cost, basis, rejection)
    }

    fn build_static_decision(
        &self,
        fixed: bool,
        allow_cost: bool,
        basis: SelectionBasis,
        rejection: Option<RejectionReason>,
    ) -> JoinOrderDecision {
        let mut receipt = PlanReceipt::new(PlanDomain::JoinOrder, PhysicalStrategy::JoinOrderStatic, basis);
        if let Some(reason) = rejection {
            receipt.push_rejected(PhysicalStrategy::JoinOrderCosted, reason);
        }
        JoinOrderDecision::Static(PlanChoice {
            plan: if fixed { (0..self.n).collect() } else { self.static_order.clone() },
            receipt: receipt.sanitize_for_scope(&self.all_admission, allow_cost && self.all_atemporal),
        })
    }
}

fn validate_order_fault(plan: &[usize], prerequisites: &[u8]) -> Result<()> {
    let invalid = |detail| Anomaly::from_code(INVALID_PREDICATE, detail);
    let Some(fault) = order_fault(plan, prerequisites) else { return Ok(()); };
    Err(invalid(match fault {
        OrderFault::Length => "Join order plan length does not match requested relationships",
        OrderFault::OutOfRange => "Join order plan references an out-of-range relationship",
        OrderFault::Repeated => "Join order plan repeats a relationship",
        OrderFault::Precedence => "Join order plan violates parent or barrier precedence",
    }))
}

fn validate_costed_join_receipt(choice: &PlanChoice<Vec<usize>>, static_order: &[usize]) -> Result<()> {
    let invalid = |detail| Anomaly::from_code(INVALID_PREDICATE, detail);
    if choice.receipt.basis != SelectionBasis::CostEstimated {
        return Err(invalid("Costed join order must carry CostEstimated basis"));
    }
    let expected = if choice.plan.as_slice() != static_order {
        vec![RejectedCandidate::new(PhysicalStrategy::JoinOrderStatic, RejectionReason::HigherEstimatedCost)]
    } else {
        Vec::new()
    };
    if choice.receipt.rejected != expected {
        return Err(invalid("Costed join order rejected alternatives are contradictory"));
    }
    Ok(())
}

fn validate_static_fallback_receipt(choice: &PlanChoice<Vec<usize>>, static_order: &[usize]) -> Result<()> {
    let invalid = |detail| Anomaly::from_code(INVALID_PREDICATE, detail);
    if choice.plan.as_slice() != static_order {
        return Err(invalid("Static join order must match deterministic DAG order"));
    }
    if choice.receipt.basis != SelectionBasis::DeterministicFallback {
        return Err(invalid("Static fallback join order must carry DeterministicFallback basis"));
    }
    let [rejected] = choice.receipt.rejected.as_slice() else {
        return Err(invalid("Static fallback join order must name one rejection reason"));
    };
    let legal = rejected.strategy == PhysicalStrategy::JoinOrderCosted
        && matches!(
            rejected.reason,
            RejectionReason::DisallowedByScope | RejectionReason::ValidTimeIncompatible
                | RejectionReason::StatisticsStale | RejectionReason::StatisticsUnavailable
        );
    if !legal {
        return Err(invalid("Static fallback join order carries an invalid rejection reason"));
    }
    Ok(())
}

/// Strictly validate that a returned join-order [`PlanChoice`] is a legal topological
/// permutation of `request` and carries a well-formed, non-contradictory,
/// scope-consistent [`PlanReceipt`].
pub fn validate_join_order_choice(
    request: &JoinOrderPlanRequest,
    choice: &PlanChoice<Vec<usize>>,
) -> Result<()> {
    let invalid = |detail| Anomaly::from_code(INVALID_PREDICATE, detail);
    let valid = validate_join_order_skeleton(request)?;
    let prerequisites = valid.prereq_mask.get(..valid.n)
        .ok_or_else(|| invalid("A join names 1 to 7 relationships"))?;
    validate_order_fault(&choice.plan, prerequisites)?;
    if !choice.receipt.is_well_formed() || choice.receipt.domain != PlanDomain::JoinOrder {
        return Err(invalid("Join order receipt is malformed"));
    }
    if let JoinOrderDecision::Static(expected) = valid.determine(request.protected_order_fixed, request.allow_cost_alternatives) {
        return (choice == &expected).then_some(())
            .ok_or_else(|| invalid("Join order contradicts the required static order or receipt"));
    }
    debug_assert!(is_public_clear(&valid.all_admission, request.allow_cost_alternatives));
    match choice.receipt.chosen {
        PhysicalStrategy::JoinOrderCosted => validate_costed_join_receipt(choice, &valid.static_order),
        PhysicalStrategy::JoinOrderStatic => validate_static_fallback_receipt(choice, &valid.static_order),
        _ => Err(invalid("Join order receipt must choose JoinOrderCosted or JoinOrderStatic")),
    }
}

/// Snapshot probe descriptor passed to [`SnapshotStatsSource::relation_stats`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RelationStatsProbe<'a> {
    pub table: &'a TableName,
    pub index: &'a str,
    pub key_columns: &'a [String],
    pub index_shape: IndexShape,
    pub filter_column: Option<&'a str>,
    pub has_residual_filter: bool,
}

/// Shared cut-consistent statistics source implemented by `rtdb-typed-memory` and `rtdb-database`.
/// Implementations MUST fail closed when `access != RowAccess::All`, when a table carries
/// row-level visibility, valid-time, or expiry, or when metadata does not match `snapshot_cut`.
pub trait SnapshotStatsSource {
    fn snapshot_cut(&self) -> u64;
    fn relation_stats(&self, probe: &RelationStatsProbe<'_>, access: RowAccess<'_>) -> RelationStats;
    fn table_column_distinct(&self, table: &TableName, column: &str, access: RowAccess<'_>) -> Option<u64>;
}

const fn probe_overhead_milli(shape: IndexShape, committed_rows: u64) -> u64 {
    let tag = match shape {
        IndexShape::UniqueExactKey => 0,
        IndexShape::OrderedFullKey => 1,
        IndexShape::MaterializedKeyed => 2,
        IndexShape::OrderedPrefixKey => 3,
        IndexShape::None => 4,
        IndexShape::MaterializedUnkeyed => 5,
    };
    planning_step::probe_overhead_by_shape(tag, committed_rows)
}

fn collect_join_barriers<'a>(
    n: usize,
    must_precede_and_commutes: impl Iterator<Item = (usize, &'a [usize], bool)>,
) -> Result<Vec<Vec<usize>>> {
    let invalid = |detail| Anomaly::from_code(INVALID_PREDICATE, detail);
    let mut barriers = vec![Vec::new(); n];
    for (at, must_precede_by, commutes) in must_precede_and_commutes {
        let own = barriers.get_mut(at).ok_or_else(|| invalid("A join barrier must name an earlier relationship"))?;
        for &earlier in must_precede_by {
            if earlier >= at {
                return Err(invalid("A join barrier must name an earlier relationship"));
            }
            own.push(earlier);
        }
        if !commutes {
            own.extend(0..at);
            for later in barriers.iter_mut().skip(at + 1) {
                later.push(at);
            }
        }
    }
    for reqs in &mut barriers {
        reqs.sort_unstable();
        reqs.dedup();
    }
    Ok(barriers)
}

#[allow(clippy::indexing_slicing, reason = "`n` is at most `MAX_RELATIONSHIPS`, so every step and every subset of the steps has an entry.")]
fn has_multiple_topological_orders(prereq_mask: &[u8; MAX_RELATIONSHIPS], n: usize) -> bool {
    let states = 1usize << n;
    let mut ways = [0u8; 1 << MAX_RELATIONSHIPS];
    ways[0] = 1;
    for mask in 0..states {
        let count = ways[mask];
        if count == 0 {
            continue;
        }
        for step in 0..n {
            let bit = 1usize << step;
            let prereq = prereq_mask[step] as usize;
            if (mask & bit) == 0 && (mask & prereq) == prereq {
                ways[mask | bit] = ways[mask | bit].saturating_add(count).min(2);
            }
        }
    }
    ways[states - 1] > 1
}

/// Choose a legal topological execution order for `1..=MAX_RELATIONSHIPS` join
/// steps using bounded `<= 128`-state subset DP (`C03-1`, `C03-2`, `C03-4`, `CH-03`).
pub fn plan_join_order(inputs: JoinOrderInputs<'_>) -> Result<PlanChoice<Vec<usize>>> {
    let n = inputs.candidates.len();
    if !planning_step::relationship_count_valid(n) {
        return Err(Anomaly::from_code(INVALID_PREDICATE, "A join names 1 to 7 relationships"));
    }
    let barriers = collect_join_barriers(
        n,
        inputs.candidates.iter().enumerate().map(|(at, c)| (at, c.must_precede_by.as_slice(), c.commutes)),
    )?;
    let dag: Vec<DagRelationship> = inputs.candidates.iter().map(|c| DagRelationship {
        parents: c.parents.clone(), mode: c.mode, unique: c.unique,
    }).collect();
    let static_order = join_chain::order_dag_with_barriers(&dag, &barriers)?;
    let (parent_only_mask, prereq_mask) = build_order_masks(inputs.candidates.iter().map(|c| c.parents.as_slice()), &barriers);
    let all_admission = inputs.candidates.iter().fold(*inputs.base_admission, |acc, c| acc.join(c.right_properties.access_predicate));
    let all_atemporal = inputs.base_valid_time == ValidTime::Atemporal
        && inputs.candidates.iter().all(|c| c.right_properties.valid_time == ValidTime::Atemporal);
    let valid = ValidatedJoinOrder {
        n, static_order, parent_only_mask, prereq_mask, all_admission,
        covers_hidden: false, all_atemporal,
        any_staged: inputs.base_staged || inputs.candidates.iter().any(|c| c.staged),
    };
    plan_validated_order(valid, inputs, false)
}

fn static_fallback_choice(
    static_order: Vec<usize>,
    reason: RejectionReason,
    access_predicate: &AccessPredicate,
    allow_cost: bool,
) -> PlanChoice<Vec<usize>> {
    let receipt = PlanReceipt::with_rejected(
        PlanDomain::JoinOrder,
        PhysicalStrategy::JoinOrderStatic,
        SelectionBasis::DeterministicFallback,
        [RejectedCandidate::new(PhysicalStrategy::JoinOrderCosted, reason)],
    )
    .sanitize_for_scope(access_predicate, allow_cost);
    PlanChoice { plan: static_order, receipt }
}

fn fold_candidate_provenance(valid: &mut ValidatedJoinOrder, candidates: &[JoinOrderCandidate<'_>]) {
    for candidate in candidates {
        let provenance = &candidate.stats.provenance;
        valid.covers_hidden |= provenance.covers_hidden_rows;
        valid.all_atemporal &= !provenance.includes_invisible_versions;
        valid.any_staged |= !matches!(provenance.source, StatsSource::Unavailable) && !provenance.committed_only;
    }
}

struct StepCostArrays {
    multipliers: [u64; MAX_RELATIONSHIPS],
    probe_factors: [u128; MAX_RELATIONSHIPS],
    widenings: [u8; MAX_RELATIONSHIPS],
}

#[allow(clippy::indexing_slicing, reason = "Candidate count is validated to at most MAX_RELATIONSHIPS.")]
fn collect_step_costs(inputs: &JoinOrderInputs<'_>, allow_cost: bool) -> Option<StepCostArrays> {
    let mut out = StepCostArrays {
        multipliers: [0u64; MAX_RELATIONSHIPS],
        probe_factors: [1_000u128; MAX_RELATIONSHIPS],
        widenings: [0u8; MAX_RELATIONSHIPS],
    };
    for (at, candidate) in inputs.candidates.iter().enumerate() {
        if !candidate.stats.is_usable_for_step(
            candidate.right_properties, candidate.mode, candidate.unique,
            candidate.staged, allow_cost, inputs.expected_cut,
        ) {
            return None;
        }
        out.multipliers[at] = candidate.stats.expected_multiplier_milli(
            candidate.mode, candidate.unique, candidate.left_key_distinct,
        )?;
        let committed = match candidate.stats.committed_rows { Some(r) => r, None => 0 };
        out.probe_factors[at] = probe_overhead_milli(candidate.stats.index_shape, committed) as u128;
        out.widenings[at] = join_chain::widening(candidate.mode, candidate.unique);
    }
    Some(out)
}

#[allow(clippy::indexing_slicing, reason = "n <= MAX_RELATIONSHIPS, so all masks fit in 1 << MAX_RELATIONSHIPS.")]
fn compute_mask_rows(n: usize, base_rows: Option<u64>, multipliers: &[u64; MAX_RELATIONSHIPS]) -> [u128; 1 << MAX_RELATIONSHIPS] {
    let base = match base_rows { Some(rows) if rows > 0 => rows, _ => 1_000 };
    let mut mask_rows = [0u128; 1 << MAX_RELATIONSHIPS];
    mask_rows[0] = (base as u128).saturating_mul(1_000);
    for mask in 1..(1usize << n) {
        let step = mask.trailing_zeros() as usize;
        let prev = mask_rows[mask ^ (1usize << step)];
        let mult = multipliers[step] as u128;
        mask_rows[mask] = if mult == 0 {
            0
        } else {
            let scaled = prev.saturating_mul(mult) / 1_000;
            if prev > 0 && scaled == 0 { 1 } else { scaled }
        };
    }
    mask_rows
}

#[derive(Clone, Copy)]
struct DpEntry {
    reachable: bool,
    work: u128,
    len: usize,
    order: [u8; MAX_RELATIONSHIPS],
    tie: [(u8, u8); MAX_RELATIONSHIPS],
}

#[allow(clippy::indexing_slicing, reason = "step < n <= MAX_RELATIONSHIPS and next_mask < (1 << MAX_RELATIONSHIPS).")]
fn dp_relax_step(
    dp: &mut [DpEntry; 1 << MAX_RELATIONSHIPS],
    mask_rows: &[u128; 1 << MAX_RELATIONSHIPS],
    costs: &StepCostArrays,
    cur: DpEntry,
    mask: usize,
    step: usize,
) {
    let next_mask = mask | (1usize << step);
    let probe_work = mask_rows[mask].saturating_mul(costs.probe_factors[step]) / 1_000;
    let cand_work = cur.work.saturating_add(probe_work).saturating_add(mask_rows[next_mask]);
    let next_len = cur.len + 1;
    let mut cand_order = cur.order;
    cand_order[cur.len] = step as u8;
    let mut cand_tie = cur.tie;
    cand_tie[cur.len] = (costs.widenings[step], step as u8);
    let existing = dp[next_mask];
    if planning_step::dp_candidate_better(existing.reachable, cand_work, existing.work, cand_tie[..next_len] < existing.tie[..next_len]) {
        dp[next_mask] = DpEntry { reachable: true, work: cand_work, len: next_len, order: cand_order, tie: cand_tie };
    }
}

#[allow(clippy::indexing_slicing, reason = "n <= MAX_RELATIONSHIPS, so every step and subset mask is in bounds.")]
fn run_join_order_dp(
    n: usize,
    prereq_mask: &[u8; MAX_RELATIONSHIPS],
    mask_rows: &[u128; 1 << MAX_RELATIONSHIPS],
    costs: &StepCostArrays,
) -> DpEntry {
    let states = 1usize << n;
    let mut dp = [DpEntry { reachable: false, work: u128::MAX, len: 0, order: [0; MAX_RELATIONSHIPS], tie: [(0, 0); MAX_RELATIONSHIPS] }; 1 << MAX_RELATIONSHIPS];
    dp[0].reachable = true;
    dp[0].work = 0;
    for mask in 0..states {
        let cur = dp[mask];
        if !cur.reachable { continue; }
        for step in 0..n {
            let bit = 1usize << step;
            let prereq = prereq_mask[step] as usize;
            if (mask & bit) == 0 && (mask & prereq) == prereq {
                dp_relax_step(&mut dp, mask_rows, costs, cur, mask, step);
            }
        }
    }
    dp[states - 1]
}

fn any_candidate_stale(base_stale: bool, candidates: &[JoinOrderCandidate<'_>], cut: Option<u64>) -> bool {
    base_stale || candidates.iter().any(|c| c.stats.stale || c.stats.provenance.is_stale_for(cut))
}

#[allow(clippy::indexing_slicing, reason = "A validated order has one candidate for each of its `n` steps, at most `MAX_RELATIONSHIPS`.")]
fn plan_validated_order(
    mut valid: ValidatedJoinOrder,
    inputs: JoinOrderInputs<'_>,
    base_stale: bool,
) -> Result<PlanChoice<Vec<usize>>> {
    fold_candidate_provenance(&mut valid, inputs.candidates);
    if let JoinOrderDecision::Static(choice) = valid.determine(inputs.protected_order_fixed, inputs.allow_cost_alternatives) {
        return Ok(choice);
    }
    let ValidatedJoinOrder { n, static_order, prereq_mask, all_admission, .. } = valid;
    let allow_cost = inputs.allow_cost_alternatives;
    if any_candidate_stale(base_stale, inputs.candidates, inputs.expected_cut) {
        return Ok(static_fallback_choice(static_order, RejectionReason::StatisticsStale, &all_admission, allow_cost));
    }
    let Some(costs) = collect_step_costs(&inputs, allow_cost) else {
        return Ok(static_fallback_choice(static_order, RejectionReason::StatisticsUnavailable, &all_admission, allow_cost));
    };
    let mask_rows = compute_mask_rows(n, inputs.base_rows, &costs.multipliers);
    let best = run_join_order_dp(n, &prereq_mask, &mask_rows, &costs);
    debug_assert!(best.reachable && best.len == n);
    let costed_order: Vec<usize> = best.order[..n].iter().map(|&step| step as usize).collect();
    let mut receipt = PlanReceipt::new(PlanDomain::JoinOrder, PhysicalStrategy::JoinOrderCosted, SelectionBasis::CostEstimated);
    if costed_order != static_order {
        receipt.push_rejected(PhysicalStrategy::JoinOrderStatic, RejectionReason::HigherEstimatedCost);
    }
    Ok(PlanChoice { plan: costed_order, receipt: receipt.sanitize_for_scope(&all_admission, allow_cost) })
}

/// Single authoritative snapshot-backed multiway join-order planner shared by embedded
/// (`rtdb-typed-memory`) and durable/remote (`rtdb-database`) engines.
pub fn plan_join_order_from_source(
    source: &impl SnapshotStatsSource,
    request: &JoinOrderPlanRequest,
    access: RowAccess<'_>,
) -> Result<PlanChoice<Vec<usize>>> {
    plan_with_evidence(Some(source), request, access)
}

fn probe_base_table_stats(
    source: Option<&dyn SnapshotStatsSource>,
    base_table: Option<&TableName>,
    access: RowAccess<'_>,
    cut: Option<u64>,
) -> (bool, bool, bool, Option<u64>) {
    let (Some(source), Some(table)) = (source, base_table) else { return (false, false, false, None); };
    let probe = RelationStatsProbe {
        table, index: "", key_columns: &[], index_shape: IndexShape::None,
        filter_column: None, has_residual_filter: false,
    };
    let stats = source.relation_stats(&probe, access);
    let stale = stats.stale || stats.provenance.is_stale_for(cut);
    (stats.provenance.covers_hidden_rows, stats.provenance.includes_invisible_versions, stale, stats.committed_rows)
}

fn step_target_stats(
    source: Option<&dyn SnapshotStatsSource>,
    target: &JoinOrderTarget,
    access: RowAccess<'_>,
    cut: Option<u64>,
) -> RelationStats {
    match target {
        JoinOrderTarget::Table { table, index, key_columns, index_shape, filter_column, has_residual_filter } => {
            source.map_or(RelationStats::UNAVAILABLE, |source| source.relation_stats(
                &RelationStatsProbe {
                    table, index: index.as_str(), key_columns: key_columns.as_slice(),
                    index_shape: *index_shape, filter_column: filter_column.as_deref(),
                    has_residual_filter: *has_residual_filter,
                },
                access,
            ))
        }
        JoinOrderTarget::Materialized { rows, distinct_keys, max_key_fanout, index_shape } => {
            RelationStats::from_materialized(cut, *rows, *distinct_keys, *max_key_fanout, *index_shape)
        }
    }
}

fn build_step_candidate<'a>(
    source: Option<&dyn SnapshotStatsSource>,
    request: &JoinOrderPlanRequest,
    step: &JoinOrderStepSpec,
    props: &'a Properties,
    access: RowAccess<'_>,
    cut: Option<u64>,
    base_clean: bool,
) -> JoinOrderCandidate<'a> {
    let left_key_distinct = if base_clean && step.parents.as_slice() == [0] {
        request.base_table.as_ref().zip(step.base_key_column.as_deref())
            .and_then(|(table, col)| source?.table_column_distinct(table, col, access))
    } else {
        None
    };
    JoinOrderCandidate {
        parents: step.parents.clone(), must_precede_by: step.must_precede_by.clone(),
        mode: step.mode, unique: step.unique, commutes: step.commutes,
        right_properties: props, staged: step.staged, left_key_distinct,
        stats: step_target_stats(source, &step.target, access, cut),
    }
}

fn plan_with_evidence(
    source: Option<&dyn SnapshotStatsSource>,
    request: &JoinOrderPlanRequest,
    access: RowAccess<'_>,
) -> Result<PlanChoice<Vec<usize>>> {
    let mut valid = validate_join_order_skeleton(request)?;
    if let JoinOrderDecision::Static(choice) = valid.determine(request.protected_order_fixed, request.allow_cost_alternatives) {
        return Ok(choice);
    }
    if !matches!(access, RowAccess::All) {
        let JoinOrderDecision::Static(choice) = valid.determine(false, false) else {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "Restricted readers cannot cost join orders"));
        };
        return Ok(choice);
    }
    let cut = source.map(|source| source.snapshot_cut());
    let (base_hidden, base_invisible, base_stale, base_rows) = probe_base_table_stats(source, request.base_table.as_ref(), access, cut);
    if base_hidden {
        return Ok(static_fallback_choice(valid.static_order, RejectionReason::DisallowedByScope, &valid.all_admission, false));
    }
    let right_props: Vec<Properties> = request.steps.iter()
        .map(|s| Properties::index_scan(Vec::new(), false, s.right_valid_time, s.right_admission, false, None)).collect();
    let candidates: Vec<JoinOrderCandidate<'_>> = request.steps.iter().zip(&right_props)
        .map(|(step, props)| build_step_candidate(source, request, step, props, access, cut, !base_invisible && !base_stale)).collect();
    valid.all_atemporal &= !base_invisible;
    plan_validated_order(valid, JoinOrderInputs {
        candidates: &candidates, base_admission: &request.base_admission, base_valid_time: request.base_valid_time,
        base_staged: request.base_staged, protected_order_fixed: request.protected_order_fixed,
        allow_cost_alternatives: request.allow_cost_alternatives, base_rows, expected_cut: cut,
    }, base_stale)
}

/// Physical scan strategy selected for one admitted single-table read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScanPlan {
    NoAccess,
    UnitsSeek,
    OrderedIndexRows,
    OrderedIndexAggregate,
    PrimaryColumnar,
    OrderedIndexSeek,
    PlaceScan,
    WholeTableScan,
}

/// Legal and declarative inputs to unified single-table scan planning.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScanPlanInputs<'a> {
    pub properties: &'a Properties,
    pub allow_cost_alternatives: bool,
    pub staged: bool,
    pub reads_expiry: bool,
    pub has_unit_filter: bool,
    pub is_rows_shape: bool,
    pub is_aggregate_shape: bool,
    pub has_ordered_rows_plan: bool,
    pub has_ordered_aggregate_plan: bool,
    pub has_primary_columnar_plan: bool,
    pub has_secondary_ordered_seek: bool,
    pub every_place: bool,
    pub empty_places: bool,
}

fn scan_ordered_rejection(verdict: planning_step::ScanOrderedVerdict) -> Option<RejectionReason> {
    use planning_step::ScanOrderedVerdict;
    match verdict {
        ScanOrderedVerdict::UnitFilter => Some(RejectionReason::HigherEstimatedCost),
        ScanOrderedVerdict::Staged => Some(RejectionReason::StagedOverlayPresent),
        ScanOrderedVerdict::ReadsExpiry => Some(RejectionReason::ExpiryProjectionRequired),
        ScanOrderedVerdict::DisallowedScope => Some(RejectionReason::DisallowedByScope),
        ScanOrderedVerdict::MissingIndex => Some(RejectionReason::MissingIndex),
        ScanOrderedVerdict::Skip | ScanOrderedVerdict::UseOrdered => None,
    }
}

fn plan_scan_ordered(
    inputs: ScanPlanInputs<'_>,
    rejected: &mut Vec<RejectedCandidate>,
) -> Option<PlanChoice<ScanPlan>> {
    let ordered_strategy = if inputs.is_aggregate_shape { PhysicalStrategy::GroupIndexOnly } else { PhysicalStrategy::OrderedIndexSeek };
    let has_plan = if inputs.is_aggregate_shape { inputs.has_ordered_aggregate_plan } else { inputs.has_ordered_rows_plan };
    let verdict = planning_step::scan_ordered_verdict(
        inputs.is_rows_shape || inputs.is_aggregate_shape, inputs.has_unit_filter,
        inputs.staged, inputs.reads_expiry, inputs.properties.access_predicate.clear_fields_only, has_plan,
    );
    if matches!(verdict, planning_step::ScanOrderedVerdict::UseOrdered) {
        return Some(finish_ordered_scan(inputs, ordered_strategy, std::mem::take(rejected)));
    }
    if let Some(reason) = scan_ordered_rejection(verdict) {
        rejected.push(RejectedCandidate::new(ordered_strategy, reason));
    }
    None
}

fn finish_ordered_scan(
    inputs: ScanPlanInputs<'_>,
    ordered_strategy: PhysicalStrategy,
    mut rejected: Vec<RejectedCandidate>,
) -> PlanChoice<ScanPlan> {
    let (plan, domain) = if inputs.is_aggregate_shape {
        (ScanPlan::OrderedIndexAggregate, PlanDomain::Group)
    } else {
        (ScanPlan::OrderedIndexRows, PlanDomain::Scan)
    };
    let fallback = if inputs.every_place { PhysicalStrategy::WholeTableScan } else { PhysicalStrategy::PlaceScan };
    rejected.push(RejectedCandidate::new(fallback, RejectionReason::HigherEstimatedCost));
    let receipt = PlanReceipt::with_rejected(domain, ordered_strategy, SelectionBasis::DeclarativePreference, rejected)
        .sanitize_for_scope(&inputs.properties.access_predicate, inputs.allow_cost_alternatives);
    PlanChoice { plan, receipt }
}

fn plan_scan_fallback(inputs: ScanPlanInputs<'_>, mut rejected: Vec<RejectedCandidate>) -> PlanChoice<ScanPlan> {
    let access_predicate = &inputs.properties.access_predicate;
    if inputs.has_secondary_ordered_seek && !inputs.every_place {
        rejected.push(RejectedCandidate::new(PhysicalStrategy::PlaceScan, RejectionReason::HigherEstimatedCost));
        let receipt = PlanReceipt::with_rejected(PlanDomain::Scan, PhysicalStrategy::OrderedIndexSeek, SelectionBasis::DeclarativePreference, rejected)
            .sanitize_for_scope(access_predicate, inputs.allow_cost_alternatives);
        return PlanChoice { plan: ScanPlan::OrderedIndexSeek, receipt };
    }
    let (plan, strategy) = if inputs.every_place {
        if inputs.has_secondary_ordered_seek {
            rejected.push(RejectedCandidate::new(PhysicalStrategy::OrderedIndexSeek, RejectionReason::HigherEstimatedCost));
        }
        (ScanPlan::WholeTableScan, PhysicalStrategy::WholeTableScan)
    } else {
        (ScanPlan::PlaceScan, PhysicalStrategy::PlaceScan)
    };
    let basis = if rejected.is_empty() { SelectionBasis::OnlyLegalCandidate } else { SelectionBasis::DeterministicFallback };
    let receipt = PlanReceipt::with_rejected(PlanDomain::Scan, strategy, basis, rejected)
        .sanitize_for_scope(access_predicate, inputs.allow_cost_alternatives);
    PlanChoice { plan, receipt }
}

/// Derive the legal scan strategy from authoritative [`Properties`], staging,
/// expiry projection, and index availability (`C03-1`, `C03-4`, `F16-05`, `F16-12`).
pub fn plan_scan(inputs: ScanPlanInputs<'_>) -> PlanChoice<ScanPlan> {
    let access_predicate = &inputs.properties.access_predicate;
    if inputs.empty_places {
        let receipt = PlanReceipt::new(PlanDomain::Scan, PhysicalStrategy::NoAccess, SelectionBasis::CompleteZero)
            .sanitize_for_scope(access_predicate, inputs.allow_cost_alternatives);
        return PlanChoice { plan: ScanPlan::NoAccess, receipt };
    }
    let mut rejected = Vec::with_capacity(4);
    if let Some(choice) = plan_scan_ordered(inputs, &mut rejected) { return choice; }
    if inputs.has_unit_filter {
        let fallback = if inputs.every_place { PhysicalStrategy::WholeTableScan } else { PhysicalStrategy::PlaceScan };
        rejected.push(RejectedCandidate::new(fallback, RejectionReason::HigherEstimatedCost));
        let receipt = PlanReceipt::with_rejected(PlanDomain::Scan, PhysicalStrategy::UnitsSeek, SelectionBasis::DeclarativePreference, rejected)
            .sanitize_for_scope(access_predicate, inputs.allow_cost_alternatives);
        return PlanChoice { plan: ScanPlan::UnitsSeek, receipt };
    }
    if inputs.is_rows_shape && inputs.has_primary_columnar_plan {
        let receipt = PlanReceipt::with_rejected(PlanDomain::Scan, PhysicalStrategy::PrimaryColumnarScan, SelectionBasis::DeclarativePreference, rejected)
            .sanitize_for_scope(access_predicate, inputs.allow_cost_alternatives);
        return PlanChoice { plan: ScanPlan::PrimaryColumnar, receipt };
    }
    plan_scan_fallback(inputs, rejected)
}

fn uncosted_rejection_reason(choice: &Choice) -> RejectionReason {
    if choice.reason == Reason::CompleteZero {
        RejectionReason::HigherEstimatedCost
    } else {
        RejectionReason::SpeculationBudgetExhausted
    }
}

/// Translate an RTDB [`crate::optimizer::Choice`] from speculative ordered-index
/// costing into a closed, scope-safe [`PlanReceipt`].
pub fn scan_receipt_from_choice(
    choice: &Choice,
    access_predicate: &AccessPredicate,
    allow_cost_alternatives: bool,
    subsumed_by_whole_table: bool,
) -> PlanReceipt {
    if subsumed_by_whole_table {
        return PlanReceipt::with_rejected(
            PlanDomain::Scan, PhysicalStrategy::WholeTableScan, SelectionBasis::DeclarativePreference,
            [RejectedCandidate::new(PhysicalStrategy::OrderedIndexSeek, RejectionReason::HigherEstimatedCost)],
        )
        .sanitize_for_scope(access_predicate, allow_cost_alternatives);
    }
    let basis = match choice.reason {
        Reason::CompleteZero => SelectionBasis::CompleteZero,
        Reason::LeastCost => SelectionBasis::CostEstimated,
        Reason::StaticOrder => SelectionBasis::DeterministicFallback,
    };
    let mut receipt = PlanReceipt::new(PlanDomain::Scan, PhysicalStrategy::OrderedIndexSeek, basis);
    if choice.costed > 1 {
        receipt.push_rejected(PhysicalStrategy::OrderedIndexSeek, RejectionReason::HigherEstimatedCost);
    }
    if choice.uncosted > 0 {
        receipt.push_rejected(PhysicalStrategy::OrderedIndexSeek, uncosted_rejection_reason(choice));
    }
    receipt.sanitize_for_scope(access_predicate, allow_cost_alternatives)
}

/// Physical execution strategy for a single-table or joined grouping operator.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GroupStrategy {
    /// Covered ordered-index aggregate / count directly in RTDB sections.
    IndexOnlyAggregate,
    /// Serve directly from a live maintained delta view at the exact cut.
    MaintainedDelta,
    /// Serve a resumed page from immutable retained ordered groups.
    RetainedPages,
    /// Stream base partitions in total order via stateless two-phase `OrderedSeek`.
    OrderedSeek { field: String, dimension: usize, null_phase_after: bool },
    /// Fold complete input into bounded `OrderedGroups` (and optionally retain).
    MaterializedFold { retain_result: bool },
}

/// Legal, declarative, and memory-bound inputs for unified grouping planning.
#[derive(Clone, Copy, Debug)]
pub struct GroupPlanInputs<'a> {
    pub properties: &'a Properties,
    pub seek: Option<SeekInputs<'a>>,
    pub guard_context: bool,
    pub allow_cost_alternatives: bool,
    pub staged: bool,
    pub has_index_only_aggregate: bool,
    pub maintained_eligible_shape: bool,
    pub maintained_available: bool,
    /// Validated, scope-bound maintained admission evidence produced by
    /// [`crate::algebra::AdmittedPlan::validate_maintained_admission`].
    /// `None` forbids selecting [`GroupStrategy::MaintainedDelta`].
    pub maintained_evidence: Option<MaintainedAdmissionEvidence>,
    pub retainable_shape: bool,
    pub retained_hit: bool,
    pub paged_resume: bool,
    pub estimated_group_bytes: Option<u64>,
    pub retained_budget_remaining: Option<u64>,
}

fn group_choice(
    plan: GroupStrategy,
    strategy: PhysicalStrategy,
    mut rejected: Vec<RejectedCandidate>,
    access_predicate: &AccessPredicate,
    allow_cost: bool,
) -> PlanChoice<GroupStrategy> {
    rejected.push(RejectedCandidate::new(PhysicalStrategy::GroupMaterializedFold, RejectionReason::HigherEstimatedCost));
    let receipt = PlanReceipt::with_rejected(PlanDomain::Group, strategy, SelectionBasis::DeclarativePreference, rejected)
        .sanitize_for_scope(access_predicate, allow_cost);
    PlanChoice { plan, receipt }
}

fn plan_group_index_only(
    inputs: GroupPlanInputs<'_>,
    rejected: &mut Vec<RejectedCandidate>,
    allow_cost: bool,
) -> Option<PlanChoice<GroupStrategy>> {
    if !inputs.has_index_only_aggregate { return None; }
    if inputs.staged {
        rejected.push(RejectedCandidate::new(PhysicalStrategy::GroupIndexOnly, RejectionReason::StagedOverlayPresent));
        return None;
    }
    if !inputs.properties.can_use_existence_access() {
        rejected.push(RejectedCandidate::new(PhysicalStrategy::GroupIndexOnly, RejectionReason::DisallowedByScope));
        return None;
    }
    Some(group_choice(GroupStrategy::IndexOnlyAggregate, PhysicalStrategy::GroupIndexOnly, std::mem::take(rejected), &inputs.properties.access_predicate, allow_cost))
}

fn plan_group_maintained_with_evidence(
    inputs: GroupPlanInputs<'_>,
    evidence: MaintainedAdmissionEvidence,
    rejected: &mut Vec<RejectedCandidate>,
    allow_cost: bool,
) -> Option<PlanChoice<GroupStrategy>> {
    let props = inputs.properties;
    if !evidence.satisfies_group_properties(props) {
        let reason = match props.check_scoped_maintained_structure() {
            Err(refusal) => fast_path_rejection(refusal),
            Ok(_) => RejectionReason::DisallowedByScope,
        };
        rejected.push(RejectedCandidate::new(PhysicalStrategy::GroupMaintainedDelta, reason));
        return None;
    }
    if !inputs.maintained_eligible_shape {
        rejected.push(RejectedCandidate::new(PhysicalStrategy::GroupMaintainedDelta, RejectionReason::NotDeltaEligible));
        return None;
    }
    if inputs.maintained_available {
        return Some(group_choice(GroupStrategy::MaintainedDelta, PhysicalStrategy::GroupMaintainedDelta, std::mem::take(rejected), &props.access_predicate, allow_cost));
    }
    rejected.push(RejectedCandidate::new(PhysicalStrategy::GroupMaintainedDelta, RejectionReason::NoRetainedState));
    None
}

fn plan_group_maintained(
    inputs: GroupPlanInputs<'_>,
    rejected: &mut Vec<RejectedCandidate>,
    allow_cost: bool,
) -> Option<PlanChoice<GroupStrategy>> {
    if inputs.staged {
        rejected.push(RejectedCandidate::new(PhysicalStrategy::GroupMaintainedDelta, RejectionReason::StagedOverlayPresent));
        return None;
    }
    if inputs.guard_context {
        rejected.push(RejectedCandidate::new(PhysicalStrategy::GroupMaintainedDelta, RejectionReason::DisallowedByScope));
        return None;
    }
    if let Some(evidence) = inputs.maintained_evidence {
        return plan_group_maintained_with_evidence(inputs, evidence, rejected, allow_cost);
    }
    let reason = if let Err(refusal) = inputs.properties.can_use_maintained_answers() {
        fast_path_rejection(refusal)
    } else if !inputs.maintained_eligible_shape {
        RejectionReason::NotDeltaEligible
    } else {
        RejectionReason::NoRetainedState
    };
    rejected.push(RejectedCandidate::new(PhysicalStrategy::GroupMaintainedDelta, reason));
    None
}

fn plan_group_retained(
    inputs: GroupPlanInputs<'_>,
    rejected: &mut Vec<RejectedCandidate>,
    allow_cost: bool,
) -> Option<PlanChoice<GroupStrategy>> {
    if !inputs.paged_resume { return None; }
    if inputs.guard_context {
        rejected.push(RejectedCandidate::new(PhysicalStrategy::GroupRetainedPages, RejectionReason::DisallowedByScope));
        return None;
    }
    if let Err(refusal) = inputs.properties.can_use_retained_pages() {
        rejected.push(RejectedCandidate::new(PhysicalStrategy::GroupRetainedPages, fast_path_rejection(refusal)));
        return None;
    }
    if !inputs.retainable_shape {
        rejected.push(RejectedCandidate::new(PhysicalStrategy::GroupRetainedPages, RejectionReason::UnsupportedShape));
        return None;
    }
    if inputs.retained_hit {
        return Some(group_choice(GroupStrategy::RetainedPages, PhysicalStrategy::GroupRetainedPages, std::mem::take(rejected), &inputs.properties.access_predicate, allow_cost));
    }
    rejected.push(RejectedCandidate::new(PhysicalStrategy::GroupRetainedPages, RejectionReason::NoRetainedState));
    None
}

fn plan_group_ordered_seek(
    inputs: GroupPlanInputs<'_>,
    rejected: &mut Vec<RejectedCandidate>,
    allow_cost: bool,
) -> Option<PlanChoice<GroupStrategy>> {
    if let Err(refusal) = inputs.properties.can_use_ordered_seek() {
        rejected.push(RejectedCandidate::new(PhysicalStrategy::GroupOrderedSeek, fast_path_rejection(refusal)));
        return None;
    }
    let Some(seek_inputs) = inputs.seek else {
        rejected.push(RejectedCandidate::new(PhysicalStrategy::GroupOrderedSeek, RejectionReason::UnsupportedShape));
        return None;
    };
    let seek_choice = plan_group_seek_with_receipt(seek_inputs);
    match seek_choice.plan {
        SeekPlan::OrderedSeek { field, dimension, null_phase_after } => Some(group_choice(
            GroupStrategy::OrderedSeek { field, dimension, null_phase_after },
            PhysicalStrategy::GroupOrderedSeek, std::mem::take(rejected), &inputs.properties.access_predicate, allow_cost,
        )),
        SeekPlan::Materialized => { rejected.extend(seek_choice.receipt.rejected); None }
    }
}

fn try_fast_group_plan(
    inputs: GroupPlanInputs<'_>,
    rejected: &mut Vec<RejectedCandidate>,
    allow_cost: bool,
) -> Option<PlanChoice<GroupStrategy>> {
    if let Some(choice) = plan_group_index_only(inputs, rejected, allow_cost) { return Some(choice); }
    if let Some(choice) = plan_group_maintained(inputs, rejected, allow_cost) { return Some(choice); }
    if let Some(choice) = plan_group_retained(inputs, rejected, allow_cost) { return Some(choice); }
    plan_group_ordered_seek(inputs, rejected, allow_cost)
}

/// Choose the bounded physical grouping strategy strictly from authoritative
/// algebra [`Properties`], scope admission, staging, seek declarations, and retained
/// memory headroom (`C03-1`, `C03-2`, `C03-4`, `F16-05`, `F16-12`).
pub fn plan_group(inputs: GroupPlanInputs<'_>) -> PlanChoice<GroupStrategy> {
    let props = inputs.properties;
    let allow_cost = inputs.allow_cost_alternatives && !inputs.guard_context;
    let mut rejected = Vec::with_capacity(6);
    if let Some(choice) = try_fast_group_plan(inputs, &mut rejected, allow_cost) { return choice; }
    let retain_legal = !inputs.guard_context && inputs.retainable_shape && props.can_use_retained_pages().is_ok();
    let fits = planning_step::retain_budget_fits(inputs.estimated_group_bytes, inputs.retained_budget_remaining);
    if retain_legal && !fits {
        rejected.push(RejectedCandidate::new(PhysicalStrategy::GroupRetainedPages, RejectionReason::OverMemoryBound));
    }
    let receipt = PlanReceipt::with_rejected(
        PlanDomain::Group, PhysicalStrategy::GroupMaterializedFold, SelectionBasis::OnlyLegalCandidate, rejected,
    )
    .sanitize_for_scope(&props.access_predicate, allow_cost);
    PlanChoice { plan: GroupStrategy::MaterializedFold { retain_result: retain_legal && fits }, receipt }
}

/// Which ranking operator family is being planned.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RankKind {
    Vector,
    SpatialRegion,
    SpatialDistance,
    TextBm25,
    Fused,
}

/// Physical execution strategy for one ranked read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RankStrategy {
    VectorApproximate,
    VectorExact { exact_fallback: Option<ExactFallback> },
    SpatialRegionLeafOrder,
    SpatialDistanceRings,
    TextBm25,
    FusedComponents,
}

/// Legal, scope admission, router, and continuation inputs to unified ranking planning.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RankPlanInputs<'a> {
    pub kind: RankKind,
    pub properties: &'a Properties,
    pub allow_cost_alternatives: bool,
    pub exact_requested: bool,
    pub empty_places: bool,
    pub has_active_router: bool,
    pub router_forced_exact: bool,
}

fn plan_vector_rank(inputs: RankPlanInputs<'_>) -> PlanChoice<RankStrategy> {
    use planning_step::VectorRankVerdict;
    let access_predicate = &inputs.properties.access_predicate;
    let verdict = planning_step::vector_rank_verdict(
        inputs.exact_requested, access_predicate.row_filtered, access_predicate.clear_fields_only,
        inputs.empty_places, inputs.router_forced_exact, inputs.has_active_router,
    );
    let (plan, chosen, basis, rejected) = match verdict {
        VectorRankVerdict::ExactRequested => (
            RankStrategy::VectorExact { exact_fallback: None }, PhysicalStrategy::RankVectorExact,
            SelectionBasis::OnlyLegalCandidate, Some((PhysicalStrategy::RankVectorApproximate, RejectionReason::RequiresExactAnswer)),
        ),
        VectorRankVerdict::DisallowedByScope => (
            RankStrategy::VectorExact { exact_fallback: (!inputs.empty_places).then_some(ExactFallback::ReaderScope) },
            PhysicalStrategy::RankVectorExact, SelectionBasis::OnlyLegalCandidate,
            Some((PhysicalStrategy::RankVectorApproximate, RejectionReason::DisallowedByScope)),
        ),
        VectorRankVerdict::EmptyPlaces => (
            RankStrategy::VectorExact { exact_fallback: None }, PhysicalStrategy::RankVectorExact,
            SelectionBasis::CompleteZero, None,
        ),
        VectorRankVerdict::NoActiveRouter => (
            RankStrategy::VectorExact { exact_fallback: Some(ExactFallback::NoActiveRouter) },
            PhysicalStrategy::RankVectorExact, SelectionBasis::DeterministicFallback,
            Some((PhysicalStrategy::RankVectorApproximate, RejectionReason::NoActiveRouter)),
        ),
        VectorRankVerdict::Approximate => (
            RankStrategy::VectorApproximate, PhysicalStrategy::RankVectorApproximate,
            SelectionBasis::DeclarativePreference, Some((PhysicalStrategy::RankVectorExact, RejectionReason::HigherEstimatedCost)),
        ),
    };
    let receipt = PlanReceipt::with_rejected(PlanDomain::Rank, chosen, basis, rejected.into_iter().map(|(s, r)| RejectedCandidate::new(s, r)))
        .sanitize_for_scope(access_predicate, inputs.allow_cost_alternatives);
    PlanChoice { plan, receipt }
}

/// Choose the bounded physical ranking strategy strictly from authoritative
/// algebra [`Properties`], scope admission, and active router state
/// (`C03-1`, `C03-4`, `F16-05`, `F16-12`).
///
/// A continuation ranks as its first page did. The generation its cursor binds names the routers of that page.
pub fn plan_rank(inputs: RankPlanInputs<'_>) -> PlanChoice<RankStrategy> {
    if inputs.kind == RankKind::Vector {
        return plan_vector_rank(inputs);
    }
    let (plan, strategy, basis) = match inputs.kind {
        RankKind::SpatialRegion => (RankStrategy::SpatialRegionLeafOrder, PhysicalStrategy::RankSpatialRegion, SelectionBasis::OnlyLegalCandidate),
        RankKind::SpatialDistance => (RankStrategy::SpatialDistanceRings, PhysicalStrategy::RankSpatialDistance, SelectionBasis::OnlyLegalCandidate),
        RankKind::TextBm25 => (RankStrategy::TextBm25, PhysicalStrategy::RankTextBm25, SelectionBasis::OnlyLegalCandidate),
        RankKind::Fused => (RankStrategy::FusedComponents, PhysicalStrategy::RankFused, SelectionBasis::DeclarativePreference),
        RankKind::Vector => (RankStrategy::VectorApproximate, PhysicalStrategy::RankVectorApproximate, SelectionBasis::DeclarativePreference),
    };
    let receipt = PlanReceipt::new(PlanDomain::Rank, strategy, basis)
        .sanitize_for_scope(&inputs.properties.access_predicate, inputs.allow_cost_alternatives);
    PlanChoice { plan, receipt }
}

/// A request-local probe over admitted slots. Null never equals null.
/// Only `Sorted` allocates workspace. The others borrow their inputs.
pub struct JoinMatches<'a, K> {
    left: &'a [Option<K>],
    runs: JoinRuns<'a, K>,
    receipt: PlanReceipt,
    // Where the last run began. Only `Merge` looks from here, and no answer depends on it.
    cursor: Cell<usize>,
}

impl<'a, K: Ord> JoinMatches<'a, K> {
    pub fn new(left: &'a [Option<K>], right: &'a [Option<K>], scratch_bytes: usize) -> Self {
        Self::new_with_access_predicate(left, right, scratch_bytes, &AccessPredicate::PUBLIC, true)
    }

    pub fn new_with_access_predicate(
        left: &'a [Option<K>],
        right: &'a [Option<K>],
        scratch_bytes: usize,
        access_predicate: &AccessPredicate,
        allow_cost_alternatives: bool,
    ) -> Self {
        let rows = Right::of(right);
        let choice = plan_join_strategy(
            JoinInputs::beside(left, right.len(), &rows),
            scratch_bytes,
            access_predicate,
            allow_cost_alternatives,
        );
        Self { left, runs: rows.matched_by(choice.plan), receipt: choice.receipt, cursor: Cell::new(0) }
    }

    pub fn strategy(&self) -> JoinStrategy {
        self.runs.strategy
    }

    pub fn receipt(&self) -> &PlanReceipt {
        &self.receipt
    }

    /// Workspace this request allocated, independent of allocator overhead.
    pub fn workspace_bytes(&self) -> usize {
        sorted_workspace(self.runs.order.capacity())
    }

    /// Matches of one left slot. `Merge` expects ascending left ordinals
    /// across calls and stays correct, only slower, when they restart.
    pub fn run(&self, left_ordinal: usize) -> Run<'_> {
        let key = self.left.get(left_ordinal).and_then(Option::as_ref);
        let run = self.runs.run(key, self.cursor.get());
        if let (Some(_), Run::Slots(slots)) = (key, &run) { self.cursor.set(slots.start); }
        run
    }

    pub fn matches(&self, left_ordinal: usize) -> impl Iterator<Item = usize> + '_ {
        let run = self.run(left_ordinal);
        (0..run.len()).map_while(move |nth| run.get(nth))
    }
}

#[cfg(test)]
mod tests {
    use super::{
        JOIN_SCRATCH_BYTES, JoinAccess, JoinAccessInputs, JoinInputs, JoinMatches, JoinStrategy, ProbeAccess,
        ProbeInputs, join_access, plan_join_strategy, probe_access, sorted_workspace,
    };

    #[test]
    fn a_hot_probe_reads_its_run_and_later_probes_batch_again() {
        let mut inputs = ProbeInputs::fresh(1024, 1024);
        assert_eq!(probe_access(inputs), ProbeAccess::Batch);
        // The straddling probe of a truncated window rebatches from itself.
        inputs.batched(true);
        inputs.unsettled = 1023;
        assert_eq!(probe_access(inputs), ProbeAccess::Batch);
        // That batch settled nothing: a hot key reads its run.
        inputs.batched(false);
        assert_eq!(probe_access(inputs), ProbeAccess::Run);
        // After the hot run settles, the next probe batches again.
        inputs.ran();
        inputs.unsettled = 1022;
        assert_eq!(probe_access(inputs), ProbeAccess::Batch);
        // A second hot key in a row waits for three runs.
        inputs.batched(false);
        for _ in 0..3 {
            assert_eq!(probe_access(inputs), ProbeAccess::Run);
            inputs.ran();
        }
        assert_eq!(probe_access(inputs), ProbeAccess::Batch);
        assert_eq!(probe_access(ProbeInputs::fresh(1, 1024)), ProbeAccess::Run);
        assert_eq!(probe_access(ProbeInputs::fresh(5, 1)), ProbeAccess::Run);
        assert_eq!(probe_access(ProbeInputs { misses: u32::MAX, ..ProbeInputs::fresh(5, 5) }), ProbeAccess::Run);
    }

    /// Paired histories: a hot key first or last in the window, and a window
    /// of hot keys, cost bounded reads and never one read per later probe.
    #[test]
    fn reads_stay_near_the_runs_for_any_skew() {
        const WINDOW: usize = 1024;
        let pages = |run: usize| run.div_ceil(WINDOW).max(1);
        // Reads for one request over committed fanouts in probe order.
        let reads = |fanout: &[usize]| {
            let (mut at, mut reads) = (0, 0);
            let mut inputs = ProbeInputs::fresh(fanout.len(), WINDOW);
            while at < fanout.len() {
                inputs.unsettled = fanout.len() - at;
                match probe_access(inputs) {
                    ProbeAccess::Batch => {
                        reads += 1;
                        // A window settles each probe whose run ends before its last row.
                        let (mut rows, start) = (0, at);
                        while at < fanout.len() && rows + fanout[at] < WINDOW { rows += fanout[at]; at += 1; }
                        inputs.batched(at > start);
                    },
                    ProbeAccess::Run => { reads += pages(fanout[at]); at += 1; inputs.ran() },
                }
            }
            reads
        };
        let mut first = vec![1; 1000];
        first[0] = 1025;
        assert_eq!(reads(&first), 4);
        let mut last = vec![1; 1000];
        last[999] = 1025;
        assert_eq!(reads(&last), 3);
        let mut hot = vec![3000; 100];
        hot.extend([1; 10]);
        let runs: usize = hot.iter().map(|&run| pages(run)).sum();
        assert!(reads(&hot) <= runs + (usize::BITS - hot.len().leading_zeros()) as usize);
        assert_eq!(reads(&[1; 1000]), 1);
    }

    fn pairs(left: &[Option<&str>], right: &[Option<&str>], bytes: usize) -> (JoinStrategy, Vec<(usize, usize)>) {
        let plan = JoinMatches::new(left, right, bytes);
        let found = (0..left.len()).flat_map(|l| plan.matches(l).map(move |r| (l, r))).collect();
        (plan.strategy(), found)
    }

    #[test]
    fn every_strategy_preserves_duplicate_and_null_slots_in_right_order() {
        let mut keys = vec![Some("hot"); 1024];
        keys[1] = None;
        keys[4] = Some("cold");
        let mut ordered = keys.clone();
        ordered.sort();
        for (left, right) in [(16, 1024), (1024, 16), (1024, 1024), (5, 65)] {
            let (strategy, direct) = pairs(&keys[..left], &keys[..right], 0);
            assert_eq!(direct.len(), (left - 2) * (right - 2) + 1, "{strategy:?}");
            let (sorted, indexed) = pairs(&keys[..left], &keys[..right], JOIN_SCRATCH_BYTES);
            assert_eq!(direct, indexed, "{sorted:?}");
            // Reordering the right input reorders ordinals, not the left-major shape.
            let (seek, merged) = pairs(&ordered[..left], &ordered[..right], 0);
            assert!(matches!(seek, JoinStrategy::Seek | JoinStrategy::Merge | JoinStrategy::Nested));
            let (nested, scanned) = {
                let mut plan = JoinMatches::new(&ordered[..left], &ordered[..right], 0);
                plan.runs = super::Right::of(&ordered[..right]).matched_by(JoinStrategy::Nested);
                (plan.strategy(), (0..left).flat_map(|l| plan.matches(l).map(move |r| (l, r))).collect::<Vec<_>>())
            };
            assert_eq!(nested, JoinStrategy::Nested);
            assert_eq!(merged, scanned);
        }
    }

    #[test]
    fn merge_restarts_when_the_caller_resumes_behind_its_cursor() {
        let left = [Some("a"), Some("b"), Some("b"), Some("c")];
        let right = [None, Some("a"), Some("b"), Some("b"), Some("c")];
        let plan = JoinMatches::new(&left, &right, 0);
        assert_eq!(plan.strategy(), JoinStrategy::Merge);
        assert_eq!(plan.matches(3).collect::<Vec<_>>(), [4]);
        assert_eq!(plan.matches(1).collect::<Vec<_>>(), [2, 3]);
        assert_eq!(plan.matches(2).collect::<Vec<_>>(), [2, 3]);
        assert_eq!(plan.matches(0).collect::<Vec<_>>(), [1]);
    }

    #[test]
    fn search_cost_order_and_workspace_choose_only_admissible_strategies() {
        let inputs = |left, right, left_ordered, right_ordered| JoinInputs { left, right, left_ordered, right_ordered };
        let bytes = JOIN_SCRATCH_BYTES;
        let join_strategy = |inputs, scratch_bytes| plan_join_strategy(inputs, scratch_bytes, &crate::algebra::AccessPredicate::PUBLIC, true).plan;
        assert_eq!(join_strategy(inputs(0, 64, true, true), bytes), JoinStrategy::Nested);
        assert_eq!(join_strategy(inputs(2, 4, false, false), bytes), JoinStrategy::Nested);
        assert_eq!(join_strategy(inputs(64, 1024, false, true), 0), JoinStrategy::Seek);
        assert_eq!(join_strategy(inputs(1024, 1024, true, true), 0), JoinStrategy::Merge);
        assert_eq!(join_strategy(inputs(1024, 1024, false, false), bytes), JoinStrategy::Sorted);
        assert_eq!(join_strategy(inputs(1024, 1024, false, false), sorted_workspace(1024) - 1), JoinStrategy::Nested);
        assert_eq!(join_strategy(inputs(64, 1024, false, false), bytes), JoinStrategy::Sorted);
        assert_eq!(join_strategy(inputs(usize::MAX, 64, false, false), bytes), JoinStrategy::Nested);
        let mut left = [Some("b"), None, Some("a")];
        assert!(!JoinInputs::of(&left, &[]).left_ordered);
        left.swap(0, 2);
        assert!(JoinInputs::of(&left, &[Some("a"), None]).left_ordered);
        assert!(!JoinInputs::of(&left, &[Some("a"), None]).right_ordered);
    }

    #[test]
    fn access_reads_existence_only_for_unstaged_measurable_semi_and_anti() {
        let semi = JoinAccessInputs {
            rows: false, per_row: false, unique_point: false, staged: false, measurable: true, residual: false,
        };
        assert_eq!(join_access(semi), JoinAccess::Existence);
        // A staged right write must be read with its overlay.
        assert_eq!(join_access(JoinAccessInputs { staged: true, ..semi }), JoinAccess::Batch);
        // A key the reader cannot measure in the clear is never counted.
        assert_eq!(join_access(JoinAccessInputs { measurable: false, ..semi }), JoinAccess::Batch);
        // Rows are needed: inner and left never use existence.
        assert_eq!(join_access(JoinAccessInputs { rows: true, ..semi }), JoinAccess::Batch);
        // Per-row scope admission reads points on a unique key without a residual,
        // and exact-prefix runs on a non-unique key or with a residual predicate;
        // it never selects membership batches or grouped existence.
        let point = JoinAccessInputs { per_row: true, unique_point: true, ..semi };
        for staged in [false, true] {
            for rows in [false, true] {
                assert_eq!(join_access(JoinAccessInputs { staged, rows, ..point }), JoinAccess::Points);
                assert_eq!(join_access(JoinAccessInputs { staged, rows, unique_point: false, ..point }), JoinAccess::Runs);
                assert_eq!(join_access(JoinAccessInputs { staged, rows, residual: true, ..point }), JoinAccess::Runs);
                assert_eq!(join_access(JoinAccessInputs { staged, rows, unique_point: false, residual: true, ..point }), JoinAccess::Runs);
            }
        }
        // On a clear relation, a residual predicate is tested by the batched range's own read.
        assert_eq!(join_access(JoinAccessInputs { residual: true, ..semi }), JoinAccess::Batch);
    }

    #[test]
    fn access_from_properties_never_uses_existence_under_per_row_admission() {
        use crate::{algebra::{AccessPredicate, Properties, ValidTime}, query::equijoin::Mode};
        let public = Properties::index_scan(vec!["k".into()], false, ValidTime::Atemporal, AccessPredicate::PUBLIC, false, None);
        assert_eq!(
            join_access(JoinAccessInputs::from_properties(Mode::Anti, &public, false, false, false)),
            JoinAccess::Existence
        );
        let scoped = Properties::index_scan(
            vec!["k".into()],
            false,
            ValidTime::Atemporal,
            AccessPredicate { row_filtered: true, ..AccessPredicate::PUBLIC },
            false,
            None,
        );
        assert_eq!(
            join_access(JoinAccessInputs::from_properties(Mode::Anti, &scoped, false, false, false)),
            JoinAccess::Runs
        );
        assert_eq!(
            join_access(JoinAccessInputs::from_properties(Mode::Anti, &scoped, true, false, false)),
            JoinAccess::Points
        );
    }

    #[test]
    fn adaptive_right_window_shrinks_for_wide_rows_and_keeps_one_row_minimum() {
        use super::{RightWindow, RightWindowInputs, adaptive_right_window};
        let mb = 1u64 << 20;
        // Narrow/unknown rows use the caller cap while capping per-window bytes at half the read budget.
        assert_eq!(
            adaptive_right_window(RightWindowInputs {
                remaining_bytes: 64 * mb, max_rows: 1024, observed_row_bytes: None, max_read_bytes: 16 * mb,
            }),
            RightWindow { rows: 1024, target_bytes: 8 * mb },
        );
        // Wide observed rows shrink row count deterministically without consulting hidden data.
        assert_eq!(
            adaptive_right_window(RightWindowInputs {
                remaining_bytes: 64 * mb, max_rows: 1024, observed_row_bytes: Some(1 * mb), max_read_bytes: 16 * mb,
            }),
            RightWindow { rows: 8, target_bytes: 8 * mb },
        );
        // Tighter workspace headroom dominates when smaller than half the read budget.
        assert_eq!(
            adaptive_right_window(RightWindowInputs {
                remaining_bytes: 4 * mb, max_rows: 1024, observed_row_bytes: Some(512 << 10), max_read_bytes: 16 * mb,
            }),
            RightWindow { rows: 4, target_bytes: 2 * mb },
        );
        // A single row wider than target_bytes still requests 1 row so it either fits remaining_bytes or refuses.
        assert_eq!(
            adaptive_right_window(RightWindowInputs {
                remaining_bytes: 10 * mb, max_rows: 1024, observed_row_bytes: Some(8 * mb), max_read_bytes: 16 * mb,
            }),
            RightWindow { rows: 1, target_bytes: 5 * mb },
        );
        // Zero headroom or zero max_rows never panics or yields rows == 0.
        assert_eq!(
            adaptive_right_window(RightWindowInputs {
                remaining_bytes: 0, max_rows: 0, observed_row_bytes: Some(1024), max_read_bytes: 0,
            }),
            RightWindow { rows: 1, target_bytes: 0 },
        );
        // Tight remaining budget with unobserved row width never inflates to a full 1024-row page.
        assert_eq!(
            adaptive_right_window(RightWindowInputs {
                remaining_bytes: 2048, max_rows: 1024, observed_row_bytes: None, max_read_bytes: 16 * mb,
            }),
            RightWindow { rows: 16, target_bytes: 1024 },
        );
    }

    #[test]
    fn c03_1_scope_admission_and_exactness_strictly_gate_physical_candidates() {
        use super::{
            GroupPlanInputs, GroupStrategy, PhysicalStrategy, PlanDomain, RankKind, RankPlanInputs,
            RankStrategy, RejectedCandidate, RejectionReason, SelectionBasis, plan_group,
            plan_join_access, plan_rank,
        };
        use crate::{
            algebra::{Approximation, AccessPredicate, Properties, RankOrder, ValidTime},
            query::equijoin::Mode,
            read::ExactFallback,
        };

        // Per-row scope admission forbids Existence and Batch even for Semi/Anti joins.
        let scoped_right = Properties::index_scan(
            vec!["k".into()],
            false,
            ValidTime::Atemporal,
            AccessPredicate { row_filtered: true, ..AccessPredicate::PUBLIC },
            false,
            None,
        );
        let access = plan_join_access(Mode::Semi, &scoped_right, true, false, false, false);
        assert_eq!(access.plan, JoinAccess::Points);
        assert_eq!(access.receipt.domain, PlanDomain::JoinAccess);
        assert_eq!(access.receipt.chosen, PhysicalStrategy::JoinPoints);
        assert!(access.receipt.rejected.contains(&RejectedCandidate::new(
            PhysicalStrategy::JoinExistence,
            RejectionReason::DisallowedByScope,
        )));
        assert!(access.receipt.rejected.contains(&RejectedCandidate::new(
            PhysicalStrategy::JoinBatch,
            RejectionReason::DisallowedByScope,
        )));
        // F16-05: data-dependent HigherEstimatedCost for JoinRuns is stripped under per-row scope admission.
        assert!(access.receipt.rejected.iter().all(|c| !c.reason.is_data_dependent()));

        // Vector approximate ranking is disallowed when exact requested or per-row scoped.
        let ranked_props = Properties::ranked(
            RankOrder::VectorDistance,
            Approximation::Exact,
            AccessPredicate { row_filtered: true, ..AccessPredicate::PUBLIC },
            false,
            Some(10),
        )
        .unwrap();
        let scoped_rank = plan_rank(RankPlanInputs {
            kind: RankKind::Vector,
            properties: &ranked_props,
            allow_cost_alternatives: false,
            exact_requested: false,
            empty_places: false,
            has_active_router: true,
            router_forced_exact: false,
        });
        assert_eq!(
            scoped_rank.plan,
            RankStrategy::VectorExact { exact_fallback: Some(ExactFallback::ReaderScope) }
        );
        assert_eq!(scoped_rank.receipt.chosen, PhysicalStrategy::RankVectorExact);
        assert_eq!(
            scoped_rank.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::RankVectorApproximate,
                RejectionReason::DisallowedByScope,
            )]
        );

        let public_ranked = Properties::ranked(
            RankOrder::VectorDistance,
            Approximation::Exact,
            AccessPredicate::PUBLIC,
            true,
            Some(10),
        )
        .unwrap();
        let paged_rank = plan_rank(RankPlanInputs {
            kind: RankKind::Vector,
            properties: &public_ranked,
            allow_cost_alternatives: true,
            exact_requested: false,
            empty_places: false,
            has_active_router: true,
            router_forced_exact: false,
        });
        assert_eq!(paged_rank.plan, RankStrategy::VectorApproximate, "a continuation keeps the routers of its first page");

        // Erasure-unit-sensitive grouping rejects MaintainedDelta and RetainedPages before cost.
        let erasable = Properties::index_scan(
            vec!["k".into()],
            false,
            ValidTime::Atemporal,
            AccessPredicate { row_exclusion_sensitive: true, ..AccessPredicate::PUBLIC },
            true,
            Some(100),
        );
        let group = plan_group(GroupPlanInputs {
            properties: &erasable,
            seek: None,
            guard_context: false,
            allow_cost_alternatives: false,
            staged: false,
            has_index_only_aggregate: false,
            maintained_eligible_shape: true,
            maintained_available: true,
            maintained_evidence: None,
            retainable_shape: true,
            retained_hit: true,
            paged_resume: true,
            estimated_group_bytes: Some(1024),
            retained_budget_remaining: Some(1024 * 1024),
        });
        assert_eq!(group.plan, GroupStrategy::MaterializedFold { retain_result: false });
        assert_eq!(group.receipt.basis, SelectionBasis::OnlyLegalCandidate);
        assert!(group.receipt.rejected.contains(&RejectedCandidate::new(
            PhysicalStrategy::GroupMaintainedDelta,
            RejectionReason::RowExclusionSensitive,
        )));
        assert!(group.receipt.rejected.contains(&RejectedCandidate::new(
            PhysicalStrategy::GroupRetainedPages,
            RejectionReason::RowExclusionSensitive,
        )));
        assert!(group.receipt.rejected.iter().all(|c| !c.reason.is_data_dependent()));
    }

    #[test]
    fn c03_2_join_order_uses_unrestricted_stats_and_falls_back_deterministically() {
        use super::{
            IndexShape, JoinOrderCandidate, JoinOrderInputs, PhysicalStrategy, RejectedCandidate,
            RejectionReason, RelationStats, SelectionBasis, plan_join_order,
        };
        use crate::{
            algebra::{AccessPredicate, Properties, ValidTime},
            query::equijoin::Mode,
        };

        let public = Properties::index_scan(
            vec!["id".into()],
            false,
            ValidTime::Atemporal,
            AccessPredicate::PUBLIC,
            false,
            None,
        );
        fn mk_inputs<'a>(
            candidates: &'a [JoinOrderCandidate<'a>],
            base_staged: bool,
            protected_order_fixed: bool,
            allow_cost_alternatives: bool,
        ) -> JoinOrderInputs<'a> {
            JoinOrderInputs {
                candidates,
                base_admission: &AccessPredicate::PUBLIC,
                base_valid_time: ValidTime::Atemporal,
                base_staged,
                protected_order_fixed,
                allow_cost_alternatives,
                base_rows: Some(10_000),
                expected_cut: Some(42),
            }
        }
        // Two independent inner unique joins from base (0):
        // rel 0 has 90% selectivity, rel 1 has 5% selectivity.
        let with_stats = [
            JoinOrderCandidate {
                parents: vec![0],
                must_precede_by: Vec::new(),
                mode: Mode::Inner,
                unique: true,
                commutes: true,
                right_properties: &public,
                staged: false,
                left_key_distinct: Some(10_000),
                stats: RelationStats::from_exact_snapshot(
                    42,
                    10_000,
                    Some(10_000),
                    Some(1),
                    IndexShape::UniqueExactKey,
                    Some(9_000),
                    None,
                    false,
                ),
            },
            JoinOrderCandidate {
                parents: vec![0],
                must_precede_by: Vec::new(),
                mode: Mode::Inner,
                unique: true,
                commutes: true,
                right_properties: &public,
                staged: false,
                left_key_distinct: Some(10_000),
                stats: RelationStats::from_exact_snapshot(
                    42,
                    500,
                    Some(500),
                    Some(1),
                    IndexShape::UniqueExactKey,
                    Some(500),
                    None,
                    false,
                ),
            },
        ];
        let costed = plan_join_order(mk_inputs(&with_stats, false, false, true)).unwrap();
        assert_eq!(costed.plan, vec![1, 0]);
        assert_eq!(costed.receipt.chosen, PhysicalStrategy::JoinOrderCosted);
        assert_eq!(costed.receipt.basis, SelectionBasis::CostEstimated);
        assert_eq!(
            costed.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderStatic,
                RejectionReason::HigherEstimatedCost,
            )]
        );

        // Flipped distributions on identical logical intent choose [0, 1].
        let flipped = [
            JoinOrderCandidate { stats: with_stats[1].stats, ..with_stats[0].clone() },
            JoinOrderCandidate { stats: with_stats[0].stats, ..with_stats[1].clone() },
        ];
        let flipped_plan = plan_join_order(mk_inputs(&flipped, false, false, true)).unwrap();
        assert_eq!(flipped_plan.plan, vec![0, 1]);
        assert_eq!(flipped_plan.receipt.chosen, PhysicalStrategy::JoinOrderCosted);
        assert_eq!(flipped_plan.receipt.basis, SelectionBasis::CostEstimated);
        assert!(flipped_plan.receipt.rejected.is_empty());

        // Missing statistics deterministically fall back to static widening + declaration order.
        let missing: Vec<_> = with_stats
            .iter()
            .map(|c| JoinOrderCandidate { stats: RelationStats::UNAVAILABLE, ..c.clone() })
            .collect();
        let fallback = plan_join_order(mk_inputs(&missing, false, false, true)).unwrap();
        assert_eq!(fallback.plan, vec![0, 1]);
        assert_eq!(fallback.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(fallback.receipt.basis, SelectionBasis::DeterministicFallback);
        assert_eq!(
            fallback.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::StatisticsUnavailable,
            )]
        );

        // Partial statistics (one partner available, one missing) fall back instead of inverting cost.
        let mut partial = with_stats.clone();
        partial[0].stats = RelationStats::UNAVAILABLE;
        let partial_plan = plan_join_order(mk_inputs(&partial, false, false, true)).unwrap();
        assert_eq!(partial_plan.plan, vec![0, 1]);
        assert_eq!(partial_plan.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(
            partial_plan.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::StatisticsUnavailable,
            )]
        );

        // Staged overlay on right or base invalidates committed stats and falls back cleanly.
        let mut staged = with_stats.clone();
        staged[1].staged = true;
        let staged_plan = plan_join_order(mk_inputs(&staged, false, false, true)).unwrap();
        assert_eq!(staged_plan.plan, vec![0, 1]);
        assert_eq!(staged_plan.receipt.basis, SelectionBasis::DeterministicFallback);
        assert_eq!(
            staged_plan.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::StagedOverlayPresent,
            )]
        );
        let base_staged_plan = plan_join_order(mk_inputs(&with_stats, true, false, true)).unwrap();
        assert_eq!(base_staged_plan.plan, vec![0, 1]);
        assert_eq!(
            base_staged_plan.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::StagedOverlayPresent,
            )]
        );

        // Stale / cut-mismatched / sketch-dropped stats emit StatisticsStale and fall back.
        let mut stale = with_stats.clone();
        stale[1].stats = RelationStats::stale_for_cut(Some(41));
        let stale_plan = plan_join_order(mk_inputs(&stale, false, false, true)).unwrap();
        assert_eq!(stale_plan.plan, vec![0, 1]);
        assert_eq!(
            stale_plan.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::StatisticsStale,
            )]
        );
        let mut dropped = with_stats.clone();
        dropped[0].stats = RelationStats::from_exact_snapshot(
            42,
            10_000,
            Some(10_000),
            Some(1),
            IndexShape::UniqueExactKey,
            None,
            None,
            true,
        );
        let dropped_plan = plan_join_order(mk_inputs(&dropped, false, false, true)).unwrap();
        assert_eq!(dropped_plan.plan, vec![0, 1]);
        assert_eq!(
            dropped_plan.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::StatisticsStale,
            )]
        );

        // Protected join order pins declared order and refuses cost-based reordering.
        let pinned = plan_join_order(mk_inputs(&with_stats, false, true, true)).unwrap();
        assert_eq!(pinned.plan, vec![0, 1]);
        assert_eq!(pinned.receipt.basis, SelectionBasis::OnlyLegalCandidate);
        assert_eq!(
            pinned.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::DisallowedByScope,
            )]
        );

        // Protected right relation withholds statistics even when protected_order_fixed is false.
        let protected = Properties::index_scan(
            vec!["id".into()],
            false,
            ValidTime::Atemporal,
            AccessPredicate { row_filtered: true, ..AccessPredicate::PUBLIC },
            false,
            None,
        );
        let mut scoped = with_stats.clone();
        scoped[1].right_properties = &protected;
        let scoped_plan = plan_join_order(mk_inputs(&scoped, false, false, true)).unwrap();
        assert_eq!(scoped_plan.plan, vec![0, 1]);
        assert_eq!(scoped_plan.receipt.basis, SelectionBasis::DeterministicFallback);
        assert_eq!(
            scoped_plan.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::DisallowedByScope,
            )]
        );

        // Valid-time right or base relation disables costing with ValidTimeIncompatible.
        let temporal = Properties::index_scan(
            vec!["id".into()],
            false,
            ValidTime::MovingPresent,
            AccessPredicate::PUBLIC,
            false,
            None,
        );
        let mut temporal_join = with_stats.clone();
        temporal_join[1].right_properties = &temporal;
        let temporal_plan = plan_join_order(mk_inputs(&temporal_join, false, false, true)).unwrap();
        assert_eq!(temporal_plan.plan, vec![0, 1]);
        assert_eq!(temporal_plan.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(
            temporal_plan.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::ValidTimeIncompatible,
            )]
        );
        assert!(temporal_plan.receipt.rejected.iter().all(|c| !c.reason.is_data_dependent()));

        // F16-12: even on fixed-label/member-placed tables with AccessPredicate::PUBLIC,
        // allow_cost_alternatives = false forbids cost-based reordering.
        let fixed_label = plan_join_order(mk_inputs(&with_stats, false, false, false)).unwrap();
        assert_eq!(fixed_label.plan, vec![0, 1]);
        assert_eq!(fixed_label.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(fixed_label.receipt.basis, SelectionBasis::DeterministicFallback);
        assert_eq!(
            fixed_label.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::DisallowedByScope,
            )]
        );
    }

    #[test]
    fn join_order_dp_beats_greedy_penalizes_skew_and_respects_noncommuting_and_zero_probe_gates() {
        use std::{cell::Cell, collections::BTreeSet};
        use super::{
            IndexShape, JoinOrderCandidate, JoinOrderInputs, JoinOrderPlanRequest,
            JoinOrderStepSpec, JoinOrderTarget, PhysicalStrategy, RejectedCandidate,
            RejectionReason, RelationStats, RelationStatsProbe, SelectionBasis,
            JoinOrderDecision, SnapshotStatsSource, plan_join_order, plan_join_order_from_source,
            validate_join_order_choice,
        };
        use crate::{
            algebra::{AccessPredicate, Properties, ValidTime},
            model::TableName,
            query::equijoin::Mode,
        };
        use rtdb_domain::scope::{ScopeFilter, RowAccess};

        let public = Properties::index_scan(
            vec!["k".into()],
            false,
            ValidTime::Atemporal,
            AccessPredicate::PUBLIC,
            false,
            None,
        );

        // 1. 4-table DAG where bounded DP beats greedy:
        //    step 0 widens 2x (rows=2000, ndv=1000) but unlocks step 2 (1% filter);
        //    step 1 widens 1.5x (rows=1500, ndv=1000) independently.
        //    Greedy picks [1, 0, 2]; DP unlocks step 2 early via [0, 2, 1].
        let dag_candidates = [
            JoinOrderCandidate {
                parents: vec![0],
                must_precede_by: Vec::new(),
                mode: Mode::Inner,
                unique: false,
                commutes: true,
                right_properties: &public,
                staged: false,
                left_key_distinct: Some(1_000),
                stats: RelationStats::from_exact_snapshot(
                    10,
                    2_000,
                    Some(1_000),
                    Some(2),
                    IndexShape::OrderedFullKey,
                    None,
                    None,
                    false,
                ),
            },
            JoinOrderCandidate {
                parents: vec![0],
                must_precede_by: Vec::new(),
                mode: Mode::Inner,
                unique: false,
                commutes: true,
                right_properties: &public,
                staged: false,
                left_key_distinct: Some(1_000),
                stats: RelationStats::from_exact_snapshot(
                    10,
                    1_500,
                    Some(1_000),
                    Some(2),
                    IndexShape::OrderedFullKey,
                    None,
                    None,
                    false,
                ),
            },
            JoinOrderCandidate {
                parents: vec![1],
                must_precede_by: Vec::new(),
                mode: Mode::Semi,
                unique: true,
                commutes: true,
                right_properties: &public,
                staged: false,
                left_key_distinct: None,
                stats: RelationStats::from_exact_snapshot(
                    10,
                    10,
                    Some(10),
                    Some(1),
                    IndexShape::UniqueExactKey,
                    Some(100),
                    None,
                    false,
                ),
            },
        ];
        let dp_plan = plan_join_order(JoinOrderInputs {
            candidates: &dag_candidates,
            base_admission: &AccessPredicate::PUBLIC,
            base_valid_time: ValidTime::Atemporal,
            base_staged: false,
            protected_order_fixed: false,
            allow_cost_alternatives: true,
            base_rows: Some(1_000),
            expected_cut: Some(10),
        })
        .unwrap();
        assert_eq!(dp_plan.plan, vec![0, 2, 1]);
        assert_eq!(dp_plan.receipt.chosen, PhysicalStrategy::JoinOrderCosted);

        // 2. Heavy-hitter skew: identical rows (1_000) and distinct keys (100),
        //    but step 0 has a 901-row hot key whereas step 1 is uniform (max=10).
        let skewed = [
            JoinOrderCandidate {
                parents: vec![0],
                must_precede_by: Vec::new(),
                mode: Mode::Inner,
                unique: false,
                commutes: true,
                right_properties: &public,
                staged: false,
                left_key_distinct: Some(100),
                stats: RelationStats::from_exact_snapshot(
                    10,
                    1_000,
                    Some(100),
                    Some(901),
                    IndexShape::OrderedFullKey,
                    None,
                    None,
                    false,
                ),
            },
            JoinOrderCandidate {
                parents: vec![0],
                must_precede_by: Vec::new(),
                mode: Mode::Inner,
                unique: false,
                commutes: true,
                right_properties: &public,
                staged: false,
                left_key_distinct: Some(100),
                stats: RelationStats::from_exact_snapshot(
                    10,
                    1_000,
                    Some(100),
                    Some(10),
                    IndexShape::OrderedFullKey,
                    None,
                    None,
                    false,
                ),
            },
        ];
        let skew_plan = plan_join_order(JoinOrderInputs {
            candidates: &skewed,
            base_admission: &AccessPredicate::PUBLIC,
            base_valid_time: ValidTime::Atemporal,
            base_staged: false,
            protected_order_fixed: false,
            allow_cost_alternatives: true,
            base_rows: Some(1_000),
            expected_cut: Some(10),
        })
        .unwrap();
        assert_eq!(skew_plan.plan, vec![1, 0]);
        assert_eq!(skew_plan.receipt.chosen, PhysicalStrategy::JoinOrderCosted);

        // 3. Noncommuting / fallible barrier prevents reordering past step 0.
        let mut barriered = skewed.clone();
        barriered[0].commutes = false;
        let pinned = plan_join_order(JoinOrderInputs {
            candidates: &barriered,
            base_admission: &AccessPredicate::PUBLIC,
            base_valid_time: ValidTime::Atemporal,
            base_staged: false,
            protected_order_fixed: false,
            allow_cost_alternatives: true,
            base_rows: Some(1_000),
            expected_cut: Some(10),
        })
        .unwrap();
        assert_eq!(pinned.plan, vec![0, 1]);
        assert_eq!(pinned.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(pinned.receipt.basis, SelectionBasis::OnlyLegalCandidate);
        assert_eq!(
            pinned.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::NonCommutingJoin,
            )]
        );

        // 4. Non-interference: `plan_join_order_from_source` NEVER probes `SnapshotStatsSource`
        //    when access is scoped, scope admission denies costing, valid-time is active, or staged.
        struct CountingSource {
            probes: Cell<usize>,
        }
        impl SnapshotStatsSource for CountingSource {
            fn snapshot_cut(&self) -> u64 {
                self.probes.set(self.probes.get() + 1);
                10
            }
            fn relation_stats(
                &self,
                _probe: &RelationStatsProbe<'_>,
                _access: RowAccess<'_>,
            ) -> RelationStats {
                self.probes.set(self.probes.get() + 1);
                RelationStats::UNAVAILABLE
            }
            fn table_column_distinct(
                &self,
                _table: &TableName,
                _column: &str,
                _access: RowAccess<'_>,
            ) -> Option<u64> {
                self.probes.set(self.probes.get() + 1);
                None
            }
        }
        let step_spec = |name: &str| JoinOrderStepSpec {
            parents: vec![0],
            must_precede_by: Vec::new(),
            commutes: true,
            mode: Mode::Inner,
            unique: true,
            right_admission: AccessPredicate::PUBLIC,
            right_valid_time: ValidTime::Atemporal,
            staged: false,
            base_key_column: Some("k".into()),
            target: JoinOrderTarget::Table {
                table: TableName::new("app", name).unwrap(),
                index: "pk".into(),
                key_columns: vec!["id".into()],
                index_shape: IndexShape::UniqueExactKey,
                filter_column: None,
                has_residual_filter: false,
            },
        };
        let req = JoinOrderPlanRequest {
            base_table: Some(TableName::new("app", "base").unwrap()),
            base_admission: AccessPredicate::PUBLIC,
            base_valid_time: ValidTime::Atemporal,
            base_staged: false,
            protected_order_fixed: false,
            allow_cost_alternatives: true,
            steps: vec![step_spec("right_a"), step_spec("right_b")],
        };

        let source = CountingSource { probes: Cell::new(0) };
        assert_eq!(req.determine().unwrap(), JoinOrderDecision::NeedsSnapshot);
        let mut dependent = req.clone();
        dependent.steps[1].parents = vec![1];
        let JoinOrderDecision::Static(single) = dependent.determine().unwrap() else {
            panic!("one legal order must finish locally");
        };
        assert_eq!(single.plan, vec![0, 1]);
        assert_eq!(single.receipt.basis, SelectionBasis::OnlyLegalCandidate);
        assert_eq!(plan_join_order_from_source(&source, &dependent, RowAccess::All).unwrap(), single);
        assert!(!dependent.may_probe_stats(RowAccess::All).unwrap());
        dependent.steps[1].parents = vec![2];
        assert!(dependent.determine().is_err());

        let mut materialized = req.clone();
        materialized.base_table = None;
        for step in &mut materialized.steps {
            step.base_key_column = None;
            step.target = JoinOrderTarget::Materialized {
                rows: 4, distinct_keys: Some(4), max_key_fanout: Some(1),
                index_shape: IndexShape::MaterializedKeyed,
            };
        }
        assert_eq!(materialized.determine().unwrap(), JoinOrderDecision::NeedsSnapshot);
        assert!(!materialized.may_probe_stats(RowAccess::All).unwrap());
        let access = materialized.stats_access(&ScopeFilter::PublicOnly);
        let hidden = plan_join_order_from_source(&source, &materialized, access).unwrap();
        assert_eq!(hidden.receipt.rejected[0].reason, RejectionReason::DisallowedByScope);
        validate_join_order_choice(&materialized, &hidden).unwrap();
        assert_eq!(materialized.plan_without_snapshot().unwrap().receipt.chosen, PhysicalStrategy::JoinOrderCosted);
        assert_eq!(source.probes.get(), 0);

        let scoped_labels: BTreeSet<Vec<u8>> = BTreeSet::from([b"secret".to_vec()]);
        let scoped_res =
            plan_join_order_from_source(&source, &req, RowAccess::Labels(&scoped_labels)).unwrap();
        assert_eq!(source.probes.get(), 0, "scoped reader must never probe table statistics");
        assert_eq!(scoped_res.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(
            scoped_res.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::DisallowedByScope,
            )]
        );

        let mut temporal_req = req.clone();
        temporal_req.base_valid_time = ValidTime::MovingPresent;
        let temporal_res =
            plan_join_order_from_source(&source, &temporal_req, RowAccess::All).unwrap();
        assert_eq!(source.probes.get(), 0, "temporal query must never probe table statistics");
        assert_eq!(
            temporal_res.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::ValidTimeIncompatible,
            )]
        );

        let mut staged_req = req.clone();
        staged_req.base_staged = true;
        let staged_res = plan_join_order_from_source(&source, &staged_req, RowAccess::All).unwrap();
        assert_eq!(source.probes.get(), 0, "staged query must never probe table statistics");
        assert_eq!(
            staged_res.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::StagedOverlayPresent,
            )]
        );

        assert_eq!(staged_req.determine().unwrap(), JoinOrderDecision::Static(staged_res));
        let unavailable = plan_join_order_from_source(&source, &req, RowAccess::All).unwrap();
        assert!(source.probes.get() > 0);
        assert_eq!(unavailable.receipt.rejected[0].reason, RejectionReason::StatisticsUnavailable);
        assert_eq!(req.plan_without_snapshot().unwrap(), unavailable);
    }

    #[test]
    fn c03_4_and_f16_05_memory_and_scan_receipts_never_leak_data_dependent_reasons() {
        use super::{
            PhysicalStrategy, RejectedCandidate, RejectionReason, ScanPlan, ScanPlanInputs,
            SelectionBasis, plan_join_strategy, plan_scan, scan_receipt_from_choice,
        };
        use crate::{
            algebra::{AccessPredicate, Properties, ValidTime},
            optimizer::{Choice, Estimate, Reason},
        };

        // Memory-bounded join probe reports OverMemoryBound on public clear tables.
        let public_mem = plan_join_strategy(
            JoinInputs { left: 1024, right: 1024, left_ordered: false, right_ordered: false },
            sorted_workspace(1024) - 1,
            &AccessPredicate::PUBLIC,
            true,
        );
        assert_eq!(public_mem.plan, JoinStrategy::Nested);
        assert!(public_mem.receipt.rejected.contains(&RejectedCandidate::new(
            PhysicalStrategy::JoinSorted,
            RejectionReason::OverMemoryBound,
        )));

        // F16-05 & F16-12: when allow_cost_alternatives is false (fixed-label protected,
        // member-placed, or guard span even with AccessPredicate::PUBLIC), data-dependent reasons
        // (OverMemoryBound, HigherEstimatedCost) are stripped while static OrderNotSatisfied remains.
        let protected_mem = plan_join_strategy(
            JoinInputs { left: 1024, right: 1024, left_ordered: false, right_ordered: false },
            sorted_workspace(1024) - 1,
            &AccessPredicate::PUBLIC,
            false,
        );
        assert_eq!(protected_mem.plan, JoinStrategy::Nested);
        assert!(!protected_mem.receipt.rejected.iter().any(|c| c.reason.is_data_dependent()));
        assert!(protected_mem.receipt.rejected.contains(&RejectedCandidate::new(
            PhysicalStrategy::JoinSeek,
            RejectionReason::OrderNotSatisfied,
        )));

        // Scan choice with staged overlay records StagedOverlayPresent for skipped ordered index.
        let public_scan_props = Properties::index_scan(
            vec!["k".into()],
            false,
            ValidTime::Atemporal,
            AccessPredicate::PUBLIC,
            true,
            Some(64),
        );
        let staged_scan = plan_scan(ScanPlanInputs {
            properties: &public_scan_props,
            allow_cost_alternatives: true,
            staged: true,
            reads_expiry: false,
            has_unit_filter: false,
            is_rows_shape: true,
            is_aggregate_shape: false,
            has_ordered_rows_plan: true,
            has_ordered_aggregate_plan: false,
            has_primary_columnar_plan: true,
            has_secondary_ordered_seek: false,
            every_place: false,
            empty_places: false,
        });
        assert_eq!(staged_scan.plan, ScanPlan::PrimaryColumnar);
        assert!(staged_scan.receipt.rejected.contains(&RejectedCandidate::new(
            PhysicalStrategy::OrderedIndexSeek,
            RejectionReason::StagedOverlayPresent,
        )));

        // Speculative seek receipt downgrades CostEstimated on erasable or F16-12 spans.
        let choice = Choice {
            estimate: Estimate::Exact(12),
            reason: Reason::LeastCost,
            costed: 2,
            uncosted: 1,
            discarded_bytes: 512,
        };
        let public_receipt = scan_receipt_from_choice(&choice, &AccessPredicate::PUBLIC, true, false);
        assert_eq!(public_receipt.basis, SelectionBasis::CostEstimated);
        assert!(public_receipt.rejected.contains(&RejectedCandidate::new(
            PhysicalStrategy::OrderedIndexSeek,
            RejectionReason::HigherEstimatedCost,
        )));
        let member_placed_receipt =
            scan_receipt_from_choice(&choice, &AccessPredicate::PUBLIC, false, false);
        assert_eq!(member_placed_receipt.basis, SelectionBasis::DeterministicFallback);
        assert!(member_placed_receipt.rejected.is_empty());
        let erasable_receipt = scan_receipt_from_choice(
            &choice,
            &AccessPredicate { row_exclusion_sensitive: true, ..AccessPredicate::PUBLIC },
            true,
            false,
        );
        assert_eq!(erasable_receipt.basis, SelectionBasis::DeterministicFallback);
        assert!(erasable_receipt.rejected.is_empty());
    }

    #[test]
    fn plan_group_requires_validated_maintained_evidence_matching_properties() {
        use super::{GroupPlanInputs, GroupStrategy, PhysicalStrategy, RejectedCandidate, RejectionReason, plan_group};
        use crate::algebra::{
            AdmittedPlan, Approximation, Continuation, CursorBinding, AccessPredicate, GroupSpec,
            MaintainedKind, MaintainedLiveCheck, MaintainedScopeBinding, Multiplicity, Properties,
            RankOrder, RequestedApproximation, RequestedProperties, ValidTime, compose_group,
        };

        let scope = MaintainedScopeBinding::new([0x5A; 32], 4, [0xA5; 32]).unwrap();
        let epochs = [0xC3; 32];
        let base_check = |kind: MaintainedKind| MaintainedLiveCheck {
            kind,
            expected_scope: scope,
            view_read_digest: scope.read_digest(),
            view_authority_epoch_digest: scope.authority_epoch_digest(),
            cut_epochs_digest: epochs,
            live_head_epochs_digest: epochs,
            view_epochs_digest: epochs,
            cut_pos: 4,
            view_basis_pos: 1,
            view_valid_through_pos: 4,
            view_last_change_pos: Some(1),
            present_micros: 2_000_000,
            view_created_clock_micros: 1_000_000,
            view_valid_from_floor_micros: Some(1_000_000),
            view_time_boundary_micros: Some(5_000_000),
            standing_until_micros: Some(6_000_000),
            requires_standing_window: true,
            frame_age_micros: 1_000_000,
            view_age_micros: 1_000_000,
            standing_window_micros: 10_000_000,
            pending_erasure: false,
            frame_has_erasure_units: false,
            view_unit_free: true,
            custody_matched: true,
            valid_mode_matched: true,
            covering_predicates_complete: true,
        };

        let public_scan = Properties::index_scan(
            vec!["k".into()],
            false,
            ValidTime::Atemporal,
            AccessPredicate::PUBLIC,
            false,
            Some(64),
        );
        let public_group = compose_group(
            &public_scan,
            GroupSpec {
                by: vec!["k".into()],
                clear_fields: true,
                weight_aware: false,
                pending_erasure: false,
                logical_limit: Some(64),
                continuation: Continuation::RecomputesPerPage { binding: CursorBinding::FULL },
            },
        )
        .unwrap();
        let plain_plan = AdmittedPlan::admit(
            RequestedProperties {
                multiplicity: Multiplicity::Unique,
                valid_time: ValidTime::Atemporal,
                approximation: RequestedApproximation::ExactOnly,
                paged: false,
                ordered: true,
                logical_limit: Some(64),
            },
            public_group.clone(),
        )
        .unwrap()
        .bind_maintained_scope(scope);
        let plain_evidence = plain_plan
            .validate_maintained_admission(&base_check(MaintainedKind::PlainDelta))
            .unwrap();

        let governed_scan = Properties::index_scan(
            vec!["k".into()],
            false,
            ValidTime::MovingPresent,
            AccessPredicate {
                row_filtered: true,
                clear_fields_only: true,
                row_exclusion_sensitive: true,
                expiry_enforced: true,
            },
            false,
            Some(64),
        );
        let governed_group = compose_group(
            &governed_scan,
            GroupSpec {
                by: vec!["k".into()],
                clear_fields: true,
                weight_aware: false,
                pending_erasure: false,
                logical_limit: Some(64),
                continuation: Continuation::RecomputesPerPage { binding: CursorBinding::FULL },
            },
        )
        .unwrap();
        let governed_plan = AdmittedPlan::admit(
            RequestedProperties {
                multiplicity: Multiplicity::Unique,
                valid_time: ValidTime::MovingPresent,
                approximation: RequestedApproximation::ExactOnly,
                paged: false,
                ordered: true,
                logical_limit: Some(64),
            },
            governed_group.clone(),
        )
        .unwrap()
        .bind_maintained_scope(scope);
        let scoped_evidence = governed_plan
            .validate_maintained_admission(&base_check(MaintainedKind::ScopedDelta))
            .unwrap();

        let ranked_props = Properties::ranked(
            RankOrder::SpatialDistance,
            Approximation::Exact,
            AccessPredicate::PUBLIC,
            false,
            Some(16),
        )
        .unwrap();
        let ranked_plan = AdmittedPlan::admit(
            RequestedProperties {
                multiplicity: Multiplicity::Unique,
                valid_time: ValidTime::Atemporal,
                approximation: RequestedApproximation::ExactOnly,
                paged: false,
                ordered: true,
                logical_limit: Some(16),
            },
            ranked_props,
        )
        .unwrap()
        .bind_maintained_scope(scope);
        let ranked_evidence = ranked_plan
            .validate_maintained_admission(&MaintainedLiveCheck {
                view_valid_from_floor_micros: None,
                view_time_boundary_micros: None,
                ..base_check(MaintainedKind::RankedTopK)
            })
            .unwrap();

        fn make_inputs(
            properties: &Properties,
            maintained_evidence: Option<crate::algebra::MaintainedAdmissionEvidence>,
        ) -> GroupPlanInputs<'_> {
            GroupPlanInputs {
                properties,
                seek: None,
                guard_context: false,
                allow_cost_alternatives: false,
                staged: false,
                has_index_only_aggregate: false,
                maintained_eligible_shape: true,
                maintained_available: true,
                maintained_evidence,
                retainable_shape: false,
                retained_hit: false,
                paged_resume: false,
                estimated_group_bytes: Some(1024),
                retained_budget_remaining: None,
            }
        }

        // Positive: governed evidence admits MaintainedDelta for governed MovingPresent plan.
        let ok = plan_group(make_inputs(&governed_group, Some(scoped_evidence)));
        assert_eq!(ok.plan, GroupStrategy::MaintainedDelta);

        // Adverse: plain evidence cannot license a governed MovingPresent/erasable plan.
        let mismatch = plan_group(make_inputs(&governed_group, Some(plain_evidence)));
        assert_eq!(mismatch.plan, GroupStrategy::MaterializedFold { retain_result: false });
        assert!(mismatch.receipt.rejected.contains(&RejectedCandidate::new(
            PhysicalStrategy::GroupMaintainedDelta,
            RejectionReason::DisallowedByScope,
        )));

        // Adverse: ranked evidence cannot license GroupStrategy::MaintainedDelta.
        let wrong_kind = plan_group(make_inputs(&public_group, Some(ranked_evidence)));
        assert_eq!(wrong_kind.plan, GroupStrategy::MaterializedFold { retain_result: false });

        // Adverse: absent evidence never picks MaintainedDelta even when maintained_available == true.
        let no_ev = plan_group(make_inputs(&public_group, None));
        assert_eq!(no_ev.plan, GroupStrategy::MaterializedFold { retain_result: false });
    }

    #[test]
    fn validate_join_order_request_and_choice_reject_corrupt_materialized_permutations_and_receipts() {
        use super::{
            IndexShape, JoinOrderPlanRequest, JoinOrderStepSpec, JoinOrderTarget,
            PhysicalStrategy, PlanChoice, PlanDomain, PlanReceipt, RejectedCandidate,
            RejectionReason, RelationStats, RelationStatsProbe, SelectionBasis,
            SnapshotStatsSource, plan_join_order_from_source, validate_join_order_choice,
            validate_join_order_request,
        };
        use crate::{
            algebra::{AccessPredicate, ValidTime},
            model::TableName,
            query::equijoin::Mode,
        };
        use rtdb_domain::scope::RowAccess;

        let table_step = |parents: Vec<usize>, name: &str| JoinOrderStepSpec {
            parents,
            must_precede_by: Vec::new(),
            commutes: true,
            mode: Mode::Inner,
            unique: false,
            right_admission: AccessPredicate::PUBLIC,
            right_valid_time: ValidTime::Atemporal,
            staged: false,
            base_key_column: Some("k".into()),
            target: JoinOrderTarget::Table {
                table: TableName::new("app", name).unwrap(),
                index: "by_k".into(),
                key_columns: vec!["k".into()],
                index_shape: IndexShape::OrderedFullKey,
                filter_column: None,
                has_residual_filter: false,
            },
        };

        let base_req = JoinOrderPlanRequest {
            base_table: Some(TableName::new("app", "orders").unwrap()),
            base_admission: AccessPredicate::PUBLIC,
            base_valid_time: ValidTime::Atemporal,
            base_staged: false,
            protected_order_fixed: false,
            allow_cost_alternatives: true,
            steps: vec![table_step(vec![0], "customers"), table_step(vec![0], "items")],
        };
        validate_join_order_request(&base_req).unwrap();

        // 1. Relationship count bounds (0 and 8 rejected).
        let mut empty_req = base_req.clone();
        empty_req.steps.clear();
        assert!(validate_join_order_request(&empty_req).is_err());

        let mut too_many = base_req.clone();
        too_many.steps = (0..8).map(|i| table_step(vec![0], &format!("t{i}"))).collect();
        assert!(validate_join_order_request(&too_many).is_err());

        // 2. Materialized cardinality & shape invariants.
        let mat_req = |rows, distinct_keys, max_key_fanout, index_shape| {
            let mut req = base_req.clone();
            req.steps[0].target = JoinOrderTarget::Materialized {
                rows,
                distinct_keys,
                max_key_fanout,
                index_shape,
            };
            req
        };
        // Valid keyed, unkeyed, and all-null-key materialized targets.
        validate_join_order_request(&mat_req(10, Some(4), Some(7), IndexShape::MaterializedKeyed))
            .unwrap();
        validate_join_order_request(&mat_req(5, Some(0), None, IndexShape::MaterializedKeyed))
            .unwrap();
        validate_join_order_request(&mat_req(10, None, None, IndexShape::MaterializedUnkeyed))
            .unwrap();
        // Invalid materialized cardinality/shape claims fail closed.
        for bad in [
            mat_req(5, Some(6), Some(1), IndexShape::MaterializedKeyed),
            mat_req(5, Some(2), Some(0), IndexShape::MaterializedKeyed),
            mat_req(5, Some(2), Some(6), IndexShape::MaterializedKeyed),
            mat_req(5, Some(0), Some(1), IndexShape::MaterializedKeyed),
            mat_req(5, Some(5), Some(2), IndexShape::MaterializedKeyed),
            mat_req(0, Some(1), None, IndexShape::MaterializedKeyed),
            mat_req(5, Some(2), None, IndexShape::MaterializedUnkeyed),
            mat_req(5, Some(2), Some(1), IndexShape::OrderedFullKey),
        ] {
            assert!(validate_join_order_request(&bad).is_err());
        }

        // 3. Permutation, parent-order, barrier, and receipt validation.
        let costed_reordered = PlanChoice {
            plan: vec![1, 0],
            receipt: PlanReceipt::with_rejected(
                PlanDomain::JoinOrder,
                PhysicalStrategy::JoinOrderCosted,
                SelectionBasis::CostEstimated,
                [RejectedCandidate::new(
                    PhysicalStrategy::JoinOrderStatic,
                    RejectionReason::HigherEstimatedCost,
                )],
            ),
        };
        validate_join_order_choice(&base_req, &costed_reordered).unwrap();

        let static_stale = PlanChoice {
            plan: vec![0, 1],
            receipt: PlanReceipt::with_rejected(
                PlanDomain::JoinOrder,
                PhysicalStrategy::JoinOrderStatic,
                SelectionBasis::DeterministicFallback,
                [RejectedCandidate::new(
                    PhysicalStrategy::JoinOrderCosted,
                    RejectionReason::StatisticsStale,
                )],
            ),
        };
        validate_join_order_choice(&base_req, &static_stale).unwrap();

        // Duplicate step, omitted step, out-of-range step.
        assert!(validate_join_order_choice(
            &base_req,
            &PlanChoice { plan: vec![0, 0], ..costed_reordered.clone() }
        ).is_err());
        assert!(validate_join_order_choice(
            &base_req,
            &PlanChoice { plan: vec![0], ..costed_reordered.clone() }
        ).is_err());
        assert!(validate_join_order_choice(
            &base_req,
            &PlanChoice { plan: vec![0, 2], ..costed_reordered.clone() }
        ).is_err());

        // Broken parent order on dependent join (step 1 depends on relation 1 = step 0).
        let dependent_req = JoinOrderPlanRequest {
            steps: vec![table_step(vec![0], "customers"), table_step(vec![1], "regions")],
            ..base_req.clone()
        };
        assert!(validate_join_order_choice(&dependent_req, &costed_reordered).is_err());

        // Broken non-commuting barrier.
        let mut barrier_req = base_req.clone();
        barrier_req.steps[0].commutes = false;
        assert!(validate_join_order_choice(&barrier_req, &costed_reordered).is_err());

        // Contradictory receipts: wrong domain, Costed when disallowed/staged, Static with CostEstimated,
        // Costed missing HigherEstimatedCost when reordered, Static with data-dependent reason on protected req.
        let wrong_domain = PlanChoice {
            plan: vec![0, 1],
            receipt: PlanReceipt::new(
                PlanDomain::Scan,
                PhysicalStrategy::PlaceScan,
                SelectionBasis::OnlyLegalCandidate,
            ),
        };
        assert!(validate_join_order_choice(&base_req, &wrong_domain).is_err());

        let mut disallowed_req = base_req.clone();
        disallowed_req.allow_cost_alternatives = false;
        assert!(validate_join_order_choice(&disallowed_req, &costed_reordered).is_err());
        assert!(validate_join_order_choice(&disallowed_req, &static_stale).is_err());

        let mut staged_req = base_req.clone();
        staged_req.base_staged = true;
        assert!(validate_join_order_choice(&staged_req, &costed_reordered).is_err());

        let missing_higher_cost = PlanChoice {
            plan: vec![1, 0],
            receipt: PlanReceipt::new(
                PlanDomain::JoinOrder,
                PhysicalStrategy::JoinOrderCosted,
                SelectionBasis::CostEstimated,
            ),
        };
        assert!(validate_join_order_choice(&base_req, &missing_higher_cost).is_err());

        let static_with_costed_basis = PlanChoice {
            plan: vec![0, 1],
            receipt: PlanReceipt::with_rejected(
                PlanDomain::JoinOrder,
                PhysicalStrategy::JoinOrderStatic,
                SelectionBasis::CostEstimated,
                [RejectedCandidate::new(
                    PhysicalStrategy::JoinOrderCosted,
                    RejectionReason::StatisticsStale,
                )],
            ),
        };
        assert!(validate_join_order_choice(&base_req, &static_with_costed_basis).is_err());

        // 4. F07-02: scope admission takes precedence over base-table cut staleness.
        struct StaleBaseGovernedRight;
        impl SnapshotStatsSource for StaleBaseGovernedRight {
            fn snapshot_cut(&self) -> u64 { 4 }
            fn relation_stats(&self, probe: &RelationStatsProbe<'_>, _access: RowAccess<'_>) -> RelationStats {
                if probe.table.name == "customers" {
                    RelationStats::withheld_by_scope()
                } else {
                    RelationStats::stale_for_cut(Some(5))
                }
            }
            fn table_column_distinct(&self, _table: &TableName, _column: &str, _access: RowAccess<'_>) -> Option<u64> {
                None
            }
        }
        let res = plan_join_order_from_source(&StaleBaseGovernedRight, &base_req, RowAccess::All).unwrap();
        assert_eq!(res.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(
            res.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::DisallowedByScope,
            )]
        );
        validate_join_order_choice(&base_req, &res).unwrap();
    }
}
