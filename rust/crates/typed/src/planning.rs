//! Unified bounded physical planning over already admitted inputs.
//!
//! No physical choice ever enters a logical cursor, seal, or answer, and no
//! choice may alter delivered [`crate::algebra::Properties`]. Legality from
//! query algebra and disclosure constraints strictly gates cost selection:
//! disallowed candidates never enter cost comparison and are recorded in
//! bounded, closed-vocabulary [`PlanReceipt`]s that carry zero protected
//! literals, schema identifiers, or hidden cardinalities.

use std::{cell::Cell, ops::Range};

use rtdb_value::error::{Anomaly, Result};

use crate::{
    algebra::{Disclosure, FastPathRefusal, MaintainedAdmissionEvidence, Properties},
    errors::INVALID_PREDICATE,
    optimizer::{Choice, Reason},
    query::{
        equijoin::Mode,
        join_chain::{self, DagRelationship, MAX_RELATIONSHIPS},
        resumable::{SeekInputs, SeekPlan, plan_group_seek_with_receipt},
    },
    read::{AccessPath, ExactFallback},
};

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
        match self {
            Self::NoAccess => "no_access",
            Self::PrimaryKeySeek => "primary_key_seek",
            Self::OrderedIndexSeek => "ordered_index_seek",
            Self::UnitsSeek => "units_seek",
            Self::PrimaryColumnarScan => "primary_columnar_scan",
            Self::PlaceScan => "place_scan",
            Self::WholeTableScan => "whole_table_scan",
            Self::JoinExistence => "join_existence",
            Self::JoinPoints => "join_points",
            Self::JoinRuns => "join_runs",
            Self::JoinBatch => "join_batch",
            Self::ProbeBatch => "probe_batch",
            Self::ProbeRun => "probe_run",
            Self::JoinNested => "join_nested",
            Self::JoinSeek => "join_seek",
            Self::JoinMerge => "join_merge",
            Self::JoinSorted => "join_sorted",
            Self::JoinOrderCosted => "join_order_costed",
            Self::JoinOrderStatic => "join_order_static",
            Self::GroupIndexOnly => "group_index_only",
            Self::GroupMaintainedDelta => "group_maintained_delta",
            Self::GroupRetainedPages => "group_retained_pages",
            Self::GroupOrderedSeek => "group_ordered_seek",
            Self::GroupMaterializedFold => "group_materialized_fold",
            Self::RankVectorApproximate => "rank_vector_approximate",
            Self::RankVectorExact => "rank_vector_exact",
            Self::RankSpatialRegion => "rank_spatial_region",
            Self::RankSpatialDistance => "rank_spatial_distance",
            Self::RankTextBm25 => "rank_text_bm25",
            Self::RankFused => "rank_fused",
            Self::WindowStreamingIndex => "window_streaming_index",
            Self::WindowTopKPerPartition => "window_top_k_per_partition",
            Self::WindowMaterializedSort => "window_materialized_sort",
        }
    }

    pub const fn from_access_path(access: AccessPath) -> Self {
        match access {
            AccessPath::NoAccess => Self::NoAccess,
            AccessPath::PlaceSeek => Self::PlaceScan,
            AccessPath::PrimaryKeySeek => Self::PrimaryKeySeek,
            AccessPath::OrderedIndexSeek => Self::OrderedIndexSeek,
            AccessPath::UnitsSeek => Self::UnitsSeek,
            AccessPath::WholeTable => Self::WholeTableScan,
            AccessPath::Text => Self::RankTextBm25,
            AccessPath::VectorExact => Self::RankVectorExact,
            AccessPath::VectorApproximate => Self::RankVectorApproximate,
            AccessPath::Spatial => Self::RankSpatialDistance,
            AccessPath::Fuse => Self::RankFused,
            AccessPath::Total => Self::GroupIndexOnly,
        }
    }

    /// Canonical operator domain owning this physical strategy.
    pub const fn domain(self) -> PlanDomain {
        match self {
            Self::NoAccess
            | Self::PrimaryKeySeek
            | Self::OrderedIndexSeek
            | Self::UnitsSeek
            | Self::PrimaryColumnarScan
            | Self::PlaceScan
            | Self::WholeTableScan => PlanDomain::Scan,
            Self::JoinExistence
            | Self::JoinPoints
            | Self::JoinRuns
            | Self::JoinBatch
            | Self::ProbeBatch
            | Self::ProbeRun => PlanDomain::JoinAccess,
            Self::JoinNested
            | Self::JoinSeek
            | Self::JoinMerge
            | Self::JoinSorted => PlanDomain::JoinProbe,
            Self::JoinOrderCosted | Self::JoinOrderStatic => PlanDomain::JoinOrder,
            Self::GroupIndexOnly
            | Self::GroupMaintainedDelta
            | Self::GroupRetainedPages
            | Self::GroupOrderedSeek
            | Self::GroupMaterializedFold => PlanDomain::Group,
            Self::RankVectorApproximate
            | Self::RankVectorExact
            | Self::RankSpatialRegion
            | Self::RankSpatialDistance
            | Self::RankTextBm25
            | Self::RankFused => PlanDomain::Rank,
            Self::WindowStreamingIndex
            | Self::WindowTopKPerPartition
            | Self::WindowMaterializedSort => PlanDomain::Window,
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

/// How the winning strategy was selected among legal candidates.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum SelectionBasis {
    /// Only one physical strategy satisfied algebra, disclosure, order, and memory legality.
    OnlyLegalCandidate,
    /// A complete-zero witness or empty domain settled the query without scanning.
    CompleteZero,
    /// Valid unrestricted statistics or exact search-cost modeling chose the lowest-cost legal strategy.
    CostEstimated,
    /// A deterministic declarative rule (index, order, or access preference) chose among legal candidates.
    DeclarativePreference,
    /// Request-local runtime feedback adapted the strategy across windows or probes.
    AdaptiveRuntime,
    /// Missing, stale, staged, or disclosure-withheld statistics triggered deterministic static fallback.
    DeterministicFallback,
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

/// Whether a [`RejectionReason`] depends only on static policy/schema or on runtime data/statistics.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum RejectionClass {
    /// Derived purely from schema, query declaration, authority/disclosure policy, or static algebra.
    StaticPolicy,
    /// Derived from runtime row counts, cardinalities, memory headroom, router state, or cache occupancy.
    DataDependent,
}

/// Closed, non-leaking reason why an alternative [`PhysicalStrategy`] was rejected.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum RejectionReason {
    DisallowedByDisclosure,
    RequiresExactAnswer,
    ContinuationForbidsApproximate,
    StagedOverlayPresent,
    ExpiryProjectionRequired,
    ValidTimeIncompatible,
    ErasureUnitSensitive,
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
}

impl RejectionReason {
    pub const fn disclosure_class(self) -> RejectionClass {
        match self {
            Self::DisallowedByDisclosure
            | Self::RequiresExactAnswer
            | Self::ContinuationForbidsApproximate
            | Self::StagedOverlayPresent
            | Self::ExpiryProjectionRequired
            | Self::ValidTimeIncompatible
            | Self::ErasureUnitSensitive
            | Self::MissingIndex
            | Self::OrderNotSatisfied
            | Self::NonUniqueKey
            | Self::ResidualPredicatePresent
            | Self::OverflowRequiresCompleteFold
            | Self::EagerBoundCheckRequired
            | Self::NotDeltaEligible
            | Self::StatisticsUnavailable
            | Self::UnsupportedShape => RejectionClass::StaticPolicy,
            Self::OverMemoryBound
            | Self::NoActiveRouter
            | Self::NoRetainedState
            | Self::HigherEstimatedCost
            | Self::SpeculationBudgetExhausted => RejectionClass::DataDependent,
        }
    }

    pub const fn is_data_dependent(self) -> bool {
        matches!(self.disclosure_class(), RejectionClass::DataDependent)
    }

    /// Map an authoritative algebra [`FastPathRefusal`] directly into a closed
    /// planner [`RejectionReason`] without duplicating admissibility checks (`X16-G3`).
    pub const fn from_fast_path_refusal(refusal: FastPathRefusal) -> Self {
        match refusal {
            FastPathRefusal::NotExact => Self::RequiresExactAnswer,
            FastPathRefusal::DisclosureRestricted
            | FastPathRefusal::PerRowAdmitted
            | FastPathRefusal::ScopeUnbound
            | FastPathRefusal::ScopeMismatch
            | FastPathRefusal::EpochDrifted
            | FastPathRefusal::CutUncovered
            | FastPathRefusal::StandingLapsed
            | FastPathRefusal::IncompleteCoverage => Self::DisallowedByDisclosure,
            FastPathRefusal::ErasureUnitSensitive | FastPathRefusal::ContinuationForbidden => {
                Self::ErasureUnitSensitive
            },
            FastPathRefusal::ExpiryEnforced
            | FastPathRefusal::ClockBound
            | FastPathRefusal::TemporalAxisNotAtemporal
            | FastPathRefusal::ValidModeMismatch => Self::ValidTimeIncompatible,
            FastPathRefusal::OrderNotTieBroken => Self::OrderNotSatisfied,
            FastPathRefusal::UnsupportedRankOrder => Self::UnsupportedShape,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DisallowedByDisclosure => "disallowed_by_disclosure",
            Self::RequiresExactAnswer => "requires_exact_answer",
            Self::ContinuationForbidsApproximate => "continuation_forbids_approximate",
            Self::StagedOverlayPresent => "staged_overlay_present",
            Self::ExpiryProjectionRequired => "expiry_projection_required",
            Self::ValidTimeIncompatible => "valid_time_incompatible",
            Self::ErasureUnitSensitive => "erasure_unit_sensitive",
            Self::MissingIndex => "missing_index",
            Self::OrderNotSatisfied => "order_not_satisfied",
            Self::NonUniqueKey => "non_unique_key",
            Self::ResidualPredicatePresent => "residual_predicate_present",
            Self::OverflowRequiresCompleteFold => "overflow_requires_complete_fold",
            Self::EagerBoundCheckRequired => "eager_bound_check_required",
            Self::OverMemoryBound => "over_memory_bound",
            Self::NoActiveRouter => "no_active_router",
            Self::NoRetainedState => "no_retained_state",
            Self::NotDeltaEligible => "not_delta_eligible",
            Self::HigherEstimatedCost => "higher_estimated_cost",
            Self::SpeculationBudgetExhausted => "speculation_budget_exhausted",
            Self::StatisticsUnavailable => "statistics_unavailable",
            Self::UnsupportedShape => "unsupported_shape",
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

/// Disclosure-safe physical planning receipt naming the chosen strategy,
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
        if self.rejected.len() >= MAX_REJECTED_ALTERNATIVES {
            return;
        }
        let candidate = RejectedCandidate::new(strategy, reason);
        if !self.rejected.contains(&candidate) {
            self.rejected.push(candidate);
        }
    }

    /// True iff all participating tables are public, clear, non-erasable, non-expiring,
    /// and caller policy permits cost-based alternatives (`allow_cost_alternatives == true`,
    /// excluding protected, member-placed, dynamic-labelled, and guard-scoped reads per
    /// `04-contract.md` §4.4 / `F16-05` / `F16-12`).
    pub const fn is_public_clear(disclosure: &Disclosure, allow_cost_alternatives: bool) -> bool {
        allow_cost_alternatives
            && !disclosure.per_row_admitted
            && disclosure.clear_fields_only
            && !disclosure.erasure_unit_sensitive
            && !disclosure.expiry_enforced
    }

    /// Strip all data- and statistics-dependent planning details whenever the read touches
    /// protected, non-clear, erasable, expiring, member-placed, or guard-scoped inputs
    /// (`F16-05`, `F16-12`).
    pub fn sanitize_for_disclosure(
        mut self,
        disclosure: &Disclosure,
        allow_cost_alternatives: bool,
    ) -> Self {
        if !Self::is_public_clear(disclosure, allow_cost_alternatives) {
            self.rejected.retain(|candidate| !candidate.reason.is_data_dependent());
            if matches!(self.basis, SelectionBasis::CostEstimated | SelectionBasis::CompleteZero) {
                self.basis = SelectionBasis::DeterministicFallback;
            }
        }
        self
    }

    /// Validate structural, bound, domain-compatibility, uniqueness, and non-contradiction
    /// invariants of a [`PlanReceipt`] (used by wire codecs and strict admission checks).
    pub fn is_well_formed(&self) -> bool {
        if self.rejected.len() > MAX_REJECTED_ALTERNATIVES {
            return false;
        }
        if self.chosen.domain() != self.domain {
            return false;
        }
        for (index, candidate) in self.rejected.iter().enumerate() {
            if !candidate.strategy.is_rejected_compatible_with(self.domain) {
                return false;
            }
            if candidate.strategy == self.chosen
                && !(self.chosen == PhysicalStrategy::OrderedIndexSeek
                    && matches!(
                        candidate.reason,
                        RejectionReason::HigherEstimatedCost
                            | RejectionReason::SpeculationBudgetExhausted
                    ))
            {
                return false;
            }
            if self.rejected[..index].contains(candidate) {
                return false;
            }
        }
        true
    }
}

/// One typed physical plan paired with its disclosure-safe [`PlanReceipt`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlanChoice<T> {
    pub plan: T,
    pub receipt: PlanReceipt,
}

/// Optional committed statistics for one relation or index candidate.
/// Consulted only when the reader is unrestricted on public clear inputs and no
/// uncommitted staged overlay invalidates the estimate; missing or stale inputs
/// trigger deterministic fallback.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RelationStats {
    /// Committed row count at the held cut, if known.
    pub committed_rows: Option<u64>,
    /// Distinct join-key count (NDV) for the probed key, if known.
    pub distinct_keys: Option<u64>,
    /// Predicate selectivity in basis points (`0..=10_000`), if known.
    pub selectivity_bps: Option<u16>,
    /// Observed or estimated mean row size in bytes, if known.
    pub mean_row_bytes: Option<u64>,
    /// Whether committed statistics are stale or invalidated.
    pub stale: bool,
}

impl RelationStats {
    pub const UNAVAILABLE: Self = Self {
        committed_rows: None,
        distinct_keys: None,
        selectivity_bps: None,
        mean_row_bytes: None,
        stale: false,
    };

    /// Whether these statistics may legally steer physical cost selection.
    pub const fn is_usable(
        &self,
        disclosure: &Disclosure,
        staged: bool,
        allow_cost_alternatives: bool,
    ) -> bool {
        !self.stale
            && !staged
            && PlanReceipt::is_public_clear(disclosure, allow_cost_alternatives)
            && (self.committed_rows.is_some() || self.selectivity_bps.is_some())
    }

    /// Bounded expected output multiplier in milli-rows (`1_000 == 1.0x`) for one join step.
    pub const fn expected_multiplier_milli(&self, mode: Mode, unique: bool) -> u64 {
        let sel_bps = match self.selectivity_bps {
            Some(bps) => {
                if bps > 10_000 { 10_000 } else { bps as u64 }
            },
            None => 10_000,
        };
        match (mode, unique) {
            (Mode::Semi | Mode::Anti, _) => match self.selectivity_bps {
                Some(_) => sel_bps / 10,
                None => match self.committed_rows {
                    Some(0) => if matches!(mode, Mode::Semi) { 0 } else { 1_000 },
                    _ => 500,
                },
            },
            (Mode::Inner, true) => match self.committed_rows {
                Some(0) => 0,
                _ => match self.selectivity_bps {
                    Some(_) => sel_bps / 10,
                    None => 800,
                },
            },
            (Mode::Left, true) => 1_000,
            (Mode::Inner | Mode::Left, false) => {
                let raw = match (self.committed_rows, self.distinct_keys) {
                    (Some(0), _) => 0,
                    (Some(rows), Some(ndv)) if ndv > 0 => {
                        let ratio = rows.saturating_mul(1_000) / ndv;
                        if ratio == 0 { 1 } else { ratio }
                    },
                    (Some(rows), _) => rows.saturating_mul(1_000),
                    (None, _) => 2_000,
                };
                let scaled = raw.saturating_mul(sel_bps) / 10_000;
                if matches!(mode, Mode::Left) && scaled < 1_000 {
                    1_000
                } else {
                    scaled
                }
            },
        }
    }
}

/// How a binary equality probe finds the right slots equal to one left key.
/// Every strategy yields a left slot's matches in ascending right ordinal,
/// so the operator's left-major order never depends on the choice.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JoinStrategy {
    /// Compare every right slot. No workspace.
    Nested,
    /// Binary search an already ordered right vector. No workspace.
    Seek,
    /// Advance one cursor over an ordered right vector while the left keys
    /// ascend, then search the run end. No workspace.
    Merge,
    /// Sort the right ordinals by key and ordinal, then binary search them.
    Sorted,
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
        let mut present = left.iter().flatten();
        let left_ordered = present.next().is_none_or(|first| {
            present.try_fold(first, |last, key| (last <= key).then_some(key)).is_some()
        });
        Self {
            left: left.len(),
            right: right.len(),
            left_ordered,
            right_ordered: right.is_sorted(),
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

/// Compare search costs over the exact admitted lengths. Emitting matches
/// costs up to left * right for every strategy, independently of the search
/// cost. Never reserve output from a uniform-key assumption. The checks for
/// order are linear and are part of every choice.
pub fn join_strategy(inputs: JoinInputs, scratch_bytes: usize) -> JoinStrategy {
    let JoinInputs { left, right, left_ordered, right_ordered } = inputs;
    if left == 0 || right == 0 {
        return JoinStrategy::Nested;
    }
    // Two partition points per probe. This models comparisons, not a CPU
    // ceiling.
    let depth = (usize::BITS - right.leading_zeros()) as usize;
    let direct = left.saturating_mul(right);
    let seek = left.saturating_mul(2 * depth);
    let mut best = (direct, JoinStrategy::Nested);
    let mut consider = |cost: usize, strategy| if cost < best.0 { best = (cost, strategy) };
    if right_ordered {
        consider(seek, JoinStrategy::Seek);
        if left_ordered {
            consider(right.saturating_add(left.saturating_mul(depth)), JoinStrategy::Merge);
        }
    } else if scratch_bytes >= sorted_workspace(right) {
        consider(right.saturating_mul(depth).saturating_add(seek), JoinStrategy::Sorted);
    }
    best.1
}

/// How an equality join reads its right relation for one batch of distinct
/// probes. Every access yields the same pairs in the same left-major,
/// right-ascending order, observes every probe (absent ones included) and
/// leaves the same predicate in the read set, so the choice never enters a
/// cursor, a seal or an answer. Admission and disclosure are the caller's:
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
    /// The probed index is unique and its only unbound field is the join key.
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
    /// Per-row disclosure and non-clear keys conservatively disable [`JoinAccess::Existence`].
    pub const fn from_properties(
        mode: crate::query::equijoin::Mode,
        right: &crate::algebra::Properties,
        unique_point: bool,
        staged: bool,
        residual: bool,
    ) -> Self {
        use crate::query::equijoin::Mode;
        Self {
            rows: matches!(mode, Mode::Inner | Mode::Left),
            per_row: right.disclosure.per_row_admitted,
            unique_point,
            staged,
            measurable: right.can_use_existence_access(),
            residual,
        }
    }
}

/// Choose the right side's access. Per-row disclosure never uses membership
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
    if per_row {
        if unique_point && !residual {
            JoinAccess::Points
        } else {
            JoinAccess::Runs
        }
    } else if residual {
        JoinAccess::Batch
    } else if !rows && !staged && measurable {
        JoinAccess::Existence
    } else {
        JoinAccess::Batch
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
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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

impl ProbeInputs {
    pub fn fresh(unsettled: usize, room: usize) -> Self { Self { unsettled, room, misses: 0, runs: 0 } }

    /// Records a batched window. It settled at least one probe, or it
    /// proved its first probe hot.
    pub fn batched(&mut self, settled_any: bool) {
        self.misses = if settled_any { 0 } else { self.misses.saturating_add(1) };
        self.runs = 0;
    }

    /// Records a settled run.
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
    if unsettled < 2 || room < 2 || runs < backoff { ProbeAccess::Run } else { ProbeAccess::Batch }
}

/// Exact disclosed inputs for sizing one right-side equality join window.
/// Consults no hidden rows or global statistics, and never enters a cursor or seal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RightWindow {
    /// Row limit for the right side read (`1..=SIDE_LIMIT`).
    pub rows: usize,
    /// Disclosed-row byte target at which a multi-row window stops early with `done = false`.
    /// Row 0 is always admitted if it fits remaining memory, even when wider than `target_bytes`.
    pub target_bytes: u64,
}

/// Minimum conservative encoded width of an unobserved row used to avoid
/// requesting a full 1024-row physical page when remaining headroom is tiny.
const MIN_UNOBSERVED_ROW_BYTES: u64 = 64;

/// Size one right-side batch or run page from disclosed request headroom and observed row width.
/// Reserves half the remaining account (and at most half the side-read byte budget) so keys,
/// lowering and output rows retain room beside the window. Always admits at least one row so a
/// caller either makes progress or refuses `ResourceExhausted` on that row.
pub fn adaptive_right_window(inputs: RightWindowInputs) -> RightWindow {
    let cap = inputs.max_rows.clamp(1, crate::query::equijoin::SIDE_LIMIT);
    let read_half = inputs.max_read_bytes / 2;
    let mem_half = inputs.remaining_bytes / 2;
    let target_bytes = match (read_half > 0, mem_half > 0) {
        (true, true) => mem_half.min(read_half),
        (false, true) => mem_half,
        (true, false) => inputs.remaining_bytes.min(read_half).max(inputs.remaining_bytes.min(1)),
        (false, false) => inputs.remaining_bytes.min(1),
    };
    let width = inputs
        .observed_row_bytes
        .filter(|&bytes| bytes > 0)
        .unwrap_or(MIN_UNOBSERVED_ROW_BYTES);
    let rows = usize::try_from((target_bytes / width).clamp(1, cap as u64)).unwrap_or(cap);
    RightWindow { rows, target_bytes }
}

/// The right ordinals equal to one left key, ascending.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Run<'a> {
    /// Contiguous ordinals of an ordered right vector.
    Slots(Range<usize>),
    /// A slice of the sorted ordinal workspace.
    Ordinals(&'a [usize]),
    /// Ordinals found by direct comparison.
    Listed(Vec<usize>),
}

impl Run<'_> {
    pub fn len(&self) -> usize {
        match self {
            Run::Slots(slots) => slots.len(),
            Run::Ordinals(ordinals) => ordinals.len(),
            Run::Listed(ordinals) => ordinals.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The `nth` match in ascending right order.
    pub fn get(&self, nth: usize) -> Option<usize> {
        match self {
            Run::Slots(slots) => slots.clone().nth(nth),
            Run::Ordinals(ordinals) => ordinals.get(nth).copied(),
            Run::Listed(ordinals) => ordinals.get(nth).copied(),
        }
    }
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

/// Choose the in-memory equality probe strategy with legality, order, and memory
/// rejection tracking, sanitized for disclosure (`C03-1`, `C03-4`, `F16-05`).
pub fn plan_join_strategy(
    inputs: JoinInputs,
    scratch_bytes: usize,
    disclosure: &Disclosure,
    allow_cost_alternatives: bool,
) -> PlanChoice<JoinStrategy> {
    let JoinInputs { left, right, left_ordered, right_ordered } = inputs;
    if left == 0 || right == 0 {
        let mut receipt = PlanReceipt::new(
            PlanDomain::JoinProbe,
            PhysicalStrategy::JoinNested,
            SelectionBasis::CompleteZero,
        );
        receipt.push_rejected(PhysicalStrategy::JoinSeek, RejectionReason::HigherEstimatedCost);
        receipt.push_rejected(PhysicalStrategy::JoinMerge, RejectionReason::HigherEstimatedCost);
        receipt.push_rejected(PhysicalStrategy::JoinSorted, RejectionReason::HigherEstimatedCost);
        return PlanChoice {
            plan: JoinStrategy::Nested,
            receipt: receipt.sanitize_for_disclosure(disclosure, allow_cost_alternatives),
        };
    }

    let depth = (usize::BITS - right.leading_zeros()) as usize;
    let direct_cost = left.saturating_mul(right);
    let seek_cost = left.saturating_mul(2 * depth);
    let merge_cost = right.saturating_add(left.saturating_mul(depth));
    let sorted_cost = right.saturating_mul(depth).saturating_add(seek_cost);

    let mut legal: Vec<(JoinStrategy, usize)> = Vec::with_capacity(4);
    let mut rejected: Vec<RejectedCandidate> = Vec::with_capacity(4);
    legal.push((JoinStrategy::Nested, direct_cost));

    if right_ordered {
        legal.push((JoinStrategy::Seek, seek_cost));
        if left_ordered {
            legal.push((JoinStrategy::Merge, merge_cost));
        } else {
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::JoinMerge,
                RejectionReason::OrderNotSatisfied,
            ));
        }
        rejected.push(RejectedCandidate::new(
            PhysicalStrategy::JoinSorted,
            RejectionReason::HigherEstimatedCost,
        ));
    } else {
        rejected.push(RejectedCandidate::new(
            PhysicalStrategy::JoinSeek,
            RejectionReason::OrderNotSatisfied,
        ));
        rejected.push(RejectedCandidate::new(
            PhysicalStrategy::JoinMerge,
            RejectionReason::OrderNotSatisfied,
        ));
        if scratch_bytes >= sorted_workspace(right) {
            legal.push((JoinStrategy::Sorted, sorted_cost));
        } else {
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::JoinSorted,
                RejectionReason::OverMemoryBound,
            ));
        }
    }

    let mut best = legal[0];
    for &(strategy, cost) in &legal[1..] {
        if cost < best.1 {
            best = (strategy, cost);
        }
    }
    for &(strategy, _) in &legal {
        if strategy != best.0 {
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::from(strategy),
                RejectionReason::HigherEstimatedCost,
            ));
        }
    }
    let basis = if legal.len() == 1 {
        SelectionBasis::OnlyLegalCandidate
    } else {
        SelectionBasis::CostEstimated
    };
    let receipt = PlanReceipt::with_rejected(
        PlanDomain::JoinProbe,
        PhysicalStrategy::from(best.0),
        basis,
        rejected,
    )
    .sanitize_for_disclosure(disclosure, allow_cost_alternatives);
    PlanChoice { plan: best.0, receipt }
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
    let mut rejected = Vec::with_capacity(3);
    let basis = if inputs.per_row {
        rejected.push(RejectedCandidate::new(
            PhysicalStrategy::JoinExistence,
            RejectionReason::DisallowedByDisclosure,
        ));
        rejected.push(RejectedCandidate::new(
            PhysicalStrategy::JoinBatch,
            RejectionReason::DisallowedByDisclosure,
        ));
        if chosen == JoinAccess::Points {
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::JoinRuns,
                RejectionReason::HigherEstimatedCost,
            ));
            SelectionBasis::DeclarativePreference
        } else {
            let point_reason = if !inputs.unique_point {
                RejectionReason::NonUniqueKey
            } else {
                RejectionReason::ResidualPredicatePresent
            };
            rejected.push(RejectedCandidate::new(PhysicalStrategy::JoinPoints, point_reason));
            SelectionBasis::OnlyLegalCandidate
        }
    } else if chosen == JoinAccess::Existence {
        rejected.push(RejectedCandidate::new(
            PhysicalStrategy::JoinBatch,
            RejectionReason::HigherEstimatedCost,
        ));
        SelectionBasis::DeclarativePreference
    } else {
        let existence_reason = if inputs.rows {
            RejectionReason::UnsupportedShape
        } else if inputs.residual {
            RejectionReason::ResidualPredicatePresent
        } else if inputs.staged {
            RejectionReason::StagedOverlayPresent
        } else {
            RejectionReason::DisallowedByDisclosure
        };
        rejected.push(RejectedCandidate::new(PhysicalStrategy::JoinExistence, existence_reason));
        SelectionBasis::OnlyLegalCandidate
    };

    let receipt = PlanReceipt::with_rejected(
        PlanDomain::JoinAccess,
        PhysicalStrategy::from(chosen),
        basis,
        rejected,
    )
    .sanitize_for_disclosure(&right.disclosure, allow_cost_alternatives);
    PlanChoice { plan: chosen, receipt }
}

/// Choose batch vs single-run right probing for an unsettled equality join probe,
/// returning a disclosure-sanitized adaptive receipt.
pub fn plan_probe_access(
    inputs: ProbeInputs,
    disclosure: &Disclosure,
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
    .sanitize_for_disclosure(disclosure, allow_cost_alternatives);
    PlanChoice { plan: chosen, receipt }
}

/// One relationship candidate for bounded multiway join ordering.
#[derive(Clone, Debug)]
pub struct JoinOrderCandidate<'a> {
    /// Earlier relations read by this relationship's left key expressions (`0` is base).
    pub parents: Vec<usize>,
    pub mode: Mode,
    /// True iff the probed right key is unique (at most one partner per left tuple).
    pub unique: bool,
    /// Authoritative delivered properties of this relationship's right side.
    pub right_properties: &'a Properties,
    /// True iff uncommitted staged writes overlay this relationship's right side.
    pub staged: bool,
    /// Optional committed statistics for this right side.
    pub stats: RelationStats,
}

/// Choose a legal topological execution order for `1..=MAX_RELATIONSHIPS` join
/// steps (`C03-1`, `C03-2`, `C03-4`).
///
/// - When `protected_order_fixed` holds (e.g. a protected join order pinned by
///   disclosure admission), declared order `0..N` is the sole legal candidate.
/// - When all participating tables are public clear (outside guard contexts)
///   and usable committed statistics are present, selects a deterministic
///   bounded topological order minimizing expected output expansion with total
///   tie-breaking `(multiplier_milli, widening, committed_rows, ordinal)`.
/// - Whenever statistics are missing, stale, staged, or withheld by disclosure,
///   deterministically falls back to `join_chain::order_dag` (`widening`,
///   declared ordinal).
pub fn plan_join_order(
    candidates: &[JoinOrderCandidate<'_>],
    base_disclosure: &Disclosure,
    protected_order_fixed: bool,
    allow_cost_alternatives: bool,
) -> Result<PlanChoice<Vec<usize>>> {
    let invalid = |detail| Anomaly::from_code(INVALID_PREDICATE, detail);
    if !(1..=MAX_RELATIONSHIPS).contains(&candidates.len()) {
        return Err(invalid("A join names 1 to 7 relationships"));
    }
    let dag: Vec<DagRelationship> = candidates
        .iter()
        .map(|candidate| DagRelationship {
            parents: candidate.parents.clone(),
            mode: candidate.mode,
            unique: candidate.unique,
        })
        .collect();
    // Validate DAG parent emission legality up front using the single owner.
    let static_order = join_chain::order_dag(&dag)?;

    let all_disclosure = candidates
        .iter()
        .fold(*base_disclosure, |acc, c| acc.join(c.right_properties.disclosure));
    let public_clear = PlanReceipt::is_public_clear(&all_disclosure, allow_cost_alternatives);

    if protected_order_fixed {
        let declared: Vec<usize> = (0..candidates.len()).collect();
        let receipt = PlanReceipt::with_rejected(
            PlanDomain::JoinOrder,
            PhysicalStrategy::JoinOrderStatic,
            SelectionBasis::OnlyLegalCandidate,
            [RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::DisallowedByDisclosure,
            )],
        )
        .sanitize_for_disclosure(&all_disclosure, allow_cost_alternatives);
        return Ok(PlanChoice { plan: declared, receipt });
    }

    let any_staged_or_stale = candidates.iter().any(|c| c.staged || c.stats.stale);
    let has_usable_stats = public_clear
        && !any_staged_or_stale
        && candidates
            .iter()
            .any(|c| c.stats.is_usable(&all_disclosure, c.staged, allow_cost_alternatives));

    if !has_usable_stats {
        let reason = if !public_clear {
            RejectionReason::DisallowedByDisclosure
        } else if any_staged_or_stale {
            RejectionReason::StagedOverlayPresent
        } else {
            RejectionReason::StatisticsUnavailable
        };
        let receipt = PlanReceipt::with_rejected(
            PlanDomain::JoinOrder,
            PhysicalStrategy::JoinOrderStatic,
            SelectionBasis::DeterministicFallback,
            [RejectedCandidate::new(PhysicalStrategy::JoinOrderCosted, reason)],
        )
        .sanitize_for_disclosure(&all_disclosure, allow_cost_alternatives);
        return Ok(PlanChoice { plan: static_order, receipt });
    }

    let mut costed_order: Vec<usize> = Vec::with_capacity(candidates.len());
    while costed_order.len() < candidates.len() {
        let next = (0..candidates.len())
            .filter(|at| !costed_order.contains(at))
            .filter(|&at| {
                candidates[at]
                    .parents
                    .iter()
                    .all(|&from| from.checked_sub(1).is_none_or(|parent| costed_order.contains(&parent)))
            })
            .min_by_key(|&at| {
                let candidate = &candidates[at];
                (
                    candidate.stats.expected_multiplier_milli(candidate.mode, candidate.unique),
                    join_chain::widening(candidate.mode, candidate.unique),
                    candidate.stats.committed_rows.unwrap_or(u64::MAX),
                    at,
                )
            })
            .expect("validated DAG always has a ready relationship");
        costed_order.push(next);
    }

    let mut receipt = PlanReceipt::new(
        PlanDomain::JoinOrder,
        PhysicalStrategy::JoinOrderCosted,
        SelectionBasis::CostEstimated,
    );
    if costed_order != static_order {
        receipt.push_rejected(
            PhysicalStrategy::JoinOrderStatic,
            RejectionReason::HigherEstimatedCost,
        );
    }
    Ok(PlanChoice {
        plan: costed_order,
        receipt: receipt.sanitize_for_disclosure(&all_disclosure, allow_cost_alternatives),
    })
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

/// Derive the legal scan strategy from authoritative [`Properties`], staging,
/// expiry projection, and index availability (`C03-1`, `C03-4`, `F16-05`, `F16-12`).
pub fn plan_scan(inputs: ScanPlanInputs<'_>) -> PlanChoice<ScanPlan> {
    let mut rejected = Vec::with_capacity(4);
    let disclosure = &inputs.properties.disclosure;

    if inputs.empty_places {
        let receipt = PlanReceipt::new(
            PlanDomain::Scan,
            PhysicalStrategy::NoAccess,
            SelectionBasis::CompleteZero,
        )
        .sanitize_for_disclosure(disclosure, inputs.allow_cost_alternatives);
        return PlanChoice { plan: ScanPlan::NoAccess, receipt };
    }

    if inputs.is_rows_shape || inputs.is_aggregate_shape {
        let ordered_strategy = if inputs.is_aggregate_shape {
            PhysicalStrategy::GroupIndexOnly
        } else {
            PhysicalStrategy::OrderedIndexSeek
        };
        let has_plan = if inputs.is_aggregate_shape {
            inputs.has_ordered_aggregate_plan
        } else {
            inputs.has_ordered_rows_plan
        };
        if inputs.has_unit_filter {
            rejected.push(RejectedCandidate::new(ordered_strategy, RejectionReason::HigherEstimatedCost));
        } else if inputs.staged {
            rejected.push(RejectedCandidate::new(ordered_strategy, RejectionReason::StagedOverlayPresent));
        } else if inputs.reads_expiry {
            rejected.push(RejectedCandidate::new(ordered_strategy, RejectionReason::ExpiryProjectionRequired));
        } else if !disclosure.clear_fields_only {
            rejected.push(RejectedCandidate::new(ordered_strategy, RejectionReason::DisallowedByDisclosure));
        } else if has_plan {
            let (plan, domain) = if inputs.is_aggregate_shape {
                (ScanPlan::OrderedIndexAggregate, PlanDomain::Group)
            } else {
                (ScanPlan::OrderedIndexRows, PlanDomain::Scan)
            };
            rejected.push(RejectedCandidate::new(
                if inputs.every_place {
                    PhysicalStrategy::WholeTableScan
                } else {
                    PhysicalStrategy::PlaceScan
                },
                RejectionReason::HigherEstimatedCost,
            ));
            let receipt = PlanReceipt::with_rejected(
                domain,
                ordered_strategy,
                SelectionBasis::DeclarativePreference,
                rejected,
            )
            .sanitize_for_disclosure(disclosure, inputs.allow_cost_alternatives);
            return PlanChoice { plan, receipt };
        } else {
            rejected.push(RejectedCandidate::new(ordered_strategy, RejectionReason::MissingIndex));
        }
    }

    if inputs.has_unit_filter {
        rejected.push(RejectedCandidate::new(
            if inputs.every_place {
                PhysicalStrategy::WholeTableScan
            } else {
                PhysicalStrategy::PlaceScan
            },
            RejectionReason::HigherEstimatedCost,
        ));
        let receipt = PlanReceipt::with_rejected(
            PlanDomain::Scan,
            PhysicalStrategy::UnitsSeek,
            SelectionBasis::DeclarativePreference,
            rejected,
        )
        .sanitize_for_disclosure(disclosure, inputs.allow_cost_alternatives);
        return PlanChoice { plan: ScanPlan::UnitsSeek, receipt };
    }

    if inputs.is_rows_shape && inputs.has_primary_columnar_plan {
        let receipt = PlanReceipt::with_rejected(
            PlanDomain::Scan,
            PhysicalStrategy::PrimaryColumnarScan,
            SelectionBasis::DeclarativePreference,
            rejected,
        )
        .sanitize_for_disclosure(disclosure, inputs.allow_cost_alternatives);
        return PlanChoice { plan: ScanPlan::PrimaryColumnar, receipt };
    }

    if inputs.has_secondary_ordered_seek && !inputs.every_place {
        rejected.push(RejectedCandidate::new(
            PhysicalStrategy::PlaceScan,
            RejectionReason::HigherEstimatedCost,
        ));
        let receipt = PlanReceipt::with_rejected(
            PlanDomain::Scan,
            PhysicalStrategy::OrderedIndexSeek,
            SelectionBasis::DeclarativePreference,
            rejected,
        )
        .sanitize_for_disclosure(disclosure, inputs.allow_cost_alternatives);
        return PlanChoice { plan: ScanPlan::OrderedIndexSeek, receipt };
    }

    let (plan, strategy) = if inputs.every_place {
        if inputs.has_secondary_ordered_seek {
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::OrderedIndexSeek,
                RejectionReason::HigherEstimatedCost,
            ));
        }
        (ScanPlan::WholeTableScan, PhysicalStrategy::WholeTableScan)
    } else {
        (ScanPlan::PlaceScan, PhysicalStrategy::PlaceScan)
    };
    let basis = if rejected.is_empty() {
        SelectionBasis::OnlyLegalCandidate
    } else {
        SelectionBasis::DeterministicFallback
    };
    let receipt = PlanReceipt::with_rejected(PlanDomain::Scan, strategy, basis, rejected)
        .sanitize_for_disclosure(disclosure, inputs.allow_cost_alternatives);
    PlanChoice { plan, receipt }
}

/// Translate an RTDB [`crate::optimizer::Choice`] from speculative ordered-index
/// costing into a closed, disclosure-safe [`PlanReceipt`].
pub fn scan_receipt_from_choice(
    choice: &Choice,
    disclosure: &Disclosure,
    allow_cost_alternatives: bool,
    subsumed_by_whole_table: bool,
) -> PlanReceipt {
    if subsumed_by_whole_table {
        return PlanReceipt::with_rejected(
            PlanDomain::Scan,
            PhysicalStrategy::WholeTableScan,
            SelectionBasis::DeclarativePreference,
            [RejectedCandidate::new(
                PhysicalStrategy::OrderedIndexSeek,
                RejectionReason::HigherEstimatedCost,
            )],
        )
        .sanitize_for_disclosure(disclosure, allow_cost_alternatives);
    }

    let basis = match choice.reason {
        Reason::CompleteZero => SelectionBasis::CompleteZero,
        Reason::LeastCost => SelectionBasis::CostEstimated,
        Reason::StaticOrder => SelectionBasis::DeterministicFallback,
    };
    let mut receipt = PlanReceipt::new(PlanDomain::Scan, PhysicalStrategy::OrderedIndexSeek, basis);
    if choice.costed > 1 {
        receipt.push_rejected(
            PhysicalStrategy::OrderedIndexSeek,
            RejectionReason::HigherEstimatedCost,
        );
    }
    if choice.uncosted > 0 {
        let reason = if choice.costed == 0 && choice.reason == Reason::StaticOrder {
            RejectionReason::SpeculationBudgetExhausted
        } else if choice.reason == Reason::CompleteZero {
            RejectionReason::HigherEstimatedCost
        } else {
            RejectionReason::SpeculationBudgetExhausted
        };
        receipt.push_rejected(PhysicalStrategy::OrderedIndexSeek, reason);
    }
    receipt.sanitize_for_disclosure(disclosure, allow_cost_alternatives)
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

/// Choose the bounded physical grouping strategy strictly from authoritative
/// algebra [`Properties`], disclosure, staging, seek declarations, and retained
/// memory headroom (`C03-1`, `C03-2`, `C03-4`, `F16-05`, `F16-12`).
pub fn plan_group(inputs: GroupPlanInputs<'_>) -> PlanChoice<GroupStrategy> {
    let props = inputs.properties;
    let disclosure = &props.disclosure;
    let allow_cost = inputs.allow_cost_alternatives && !inputs.guard_context;
    let mut rejected = Vec::with_capacity(6);

    // 1. Covered index-only aggregate in RTDB sections.
    if inputs.has_index_only_aggregate {
        if inputs.staged {
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::GroupIndexOnly,
                RejectionReason::StagedOverlayPresent,
            ));
        } else if !props.can_use_existence_access() {
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::GroupIndexOnly,
                RejectionReason::DisallowedByDisclosure,
            ));
        } else {
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::GroupMaterializedFold,
                RejectionReason::HigherEstimatedCost,
            ));
            let receipt = PlanReceipt::with_rejected(
                PlanDomain::Group,
                PhysicalStrategy::GroupIndexOnly,
                SelectionBasis::DeclarativePreference,
                rejected,
            )
            .sanitize_for_disclosure(disclosure, allow_cost);
            return PlanChoice { plan: GroupStrategy::IndexOnlyAggregate, receipt };
        }
    }

    // 2. Live maintained delta view at the exact cut (delegates to authoritative algebra).
    if inputs.staged {
        rejected.push(RejectedCandidate::new(
            PhysicalStrategy::GroupMaintainedDelta,
            RejectionReason::StagedOverlayPresent,
        ));
    } else if inputs.guard_context {
        rejected.push(RejectedCandidate::new(
            PhysicalStrategy::GroupMaintainedDelta,
            RejectionReason::DisallowedByDisclosure,
        ));
    } else if let Some(evidence) = inputs.maintained_evidence {
        if !evidence.satisfies_group_properties(props) {
            let reason = match props.check_governed_maintained_structure() {
                Err(refusal) => RejectionReason::from_fast_path_refusal(refusal),
                Ok(_) => RejectionReason::DisallowedByDisclosure,
            };
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::GroupMaintainedDelta,
                reason,
            ));
        } else if !inputs.maintained_eligible_shape {
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::GroupMaintainedDelta,
                RejectionReason::NotDeltaEligible,
            ));
        } else if inputs.maintained_available {
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::GroupMaterializedFold,
                RejectionReason::HigherEstimatedCost,
            ));
            let receipt = PlanReceipt::with_rejected(
                PlanDomain::Group,
                PhysicalStrategy::GroupMaintainedDelta,
                SelectionBasis::DeclarativePreference,
                rejected,
            )
            .sanitize_for_disclosure(disclosure, allow_cost);
            return PlanChoice { plan: GroupStrategy::MaintainedDelta, receipt };
        } else {
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::GroupMaintainedDelta,
                RejectionReason::NoRetainedState,
            ));
        }
    } else if let Err(refusal) = props.can_use_maintained_answers() {
        rejected.push(RejectedCandidate::new(
            PhysicalStrategy::GroupMaintainedDelta,
            RejectionReason::from_fast_path_refusal(refusal),
        ));
    } else if !inputs.maintained_eligible_shape {
        rejected.push(RejectedCandidate::new(
            PhysicalStrategy::GroupMaintainedDelta,
            RejectionReason::NotDeltaEligible,
        ));
    } else {
        rejected.push(RejectedCandidate::new(
            PhysicalStrategy::GroupMaintainedDelta,
            RejectionReason::NoRetainedState,
        ));
    }

    // 3. Resumed page from retained immutable ordered groups (delegates to authoritative algebra).
    let retain_legal = !inputs.guard_context
        && inputs.retainable_shape
        && props.can_use_retained_pages().is_ok();
    if inputs.paged_resume {
        if inputs.guard_context {
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::GroupRetainedPages,
                RejectionReason::DisallowedByDisclosure,
            ));
        } else if let Err(refusal) = props.can_use_retained_pages() {
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::GroupRetainedPages,
                RejectionReason::from_fast_path_refusal(refusal),
            ));
        } else if !inputs.retainable_shape {
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::GroupRetainedPages,
                RejectionReason::UnsupportedShape,
            ));
        } else if inputs.retained_hit {
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::GroupMaterializedFold,
                RejectionReason::HigherEstimatedCost,
            ));
            let receipt = PlanReceipt::with_rejected(
                PlanDomain::Group,
                PhysicalStrategy::GroupRetainedPages,
                SelectionBasis::DeclarativePreference,
                rejected,
            )
            .sanitize_for_disclosure(disclosure, allow_cost);
            return PlanChoice { plan: GroupStrategy::RetainedPages, receipt };
        } else {
            rejected.push(RejectedCandidate::new(
                PhysicalStrategy::GroupRetainedPages,
                RejectionReason::NoRetainedState,
            ));
        }
    }

    // 4. Stateless two-phase ordered partition seek (delegates to authoritative algebra).
    if let Err(refusal) = props.can_use_ordered_seek() {
        rejected.push(RejectedCandidate::new(
            PhysicalStrategy::GroupOrderedSeek,
            RejectionReason::from_fast_path_refusal(refusal),
        ));
    } else if let Some(seek_inputs) = inputs.seek {
        let seek_choice = plan_group_seek_with_receipt(seek_inputs);
        match seek_choice.plan {
            SeekPlan::OrderedSeek { field, dimension, null_phase_after } => {
                rejected.push(RejectedCandidate::new(
                    PhysicalStrategy::GroupMaterializedFold,
                    RejectionReason::HigherEstimatedCost,
                ));
                let receipt = PlanReceipt::with_rejected(
                    PlanDomain::Group,
                    PhysicalStrategy::GroupOrderedSeek,
                    SelectionBasis::DeclarativePreference,
                    rejected,
                )
                .sanitize_for_disclosure(disclosure, allow_cost);
                return PlanChoice {
                    plan: GroupStrategy::OrderedSeek { field, dimension, null_phase_after },
                    receipt,
                };
            },
            SeekPlan::Materialized => {
                for candidate in seek_choice.receipt.rejected {
                    rejected.push(candidate);
                }
            },
        }
    } else {
        rejected.push(RejectedCandidate::new(
            PhysicalStrategy::GroupOrderedSeek,
            RejectionReason::UnsupportedShape,
        ));
    }

    // 5. Bounded materialized fold (retaining only when legal and within memory budget).
    let fits_retained_budget = match (inputs.estimated_group_bytes, inputs.retained_budget_remaining) {
        (Some(bytes), Some(remaining)) => bytes <= remaining,
        _ => true,
    };
    let retain_result = retain_legal && fits_retained_budget;
    if retain_legal && !fits_retained_budget {
        rejected.push(RejectedCandidate::new(
            PhysicalStrategy::GroupRetainedPages,
            RejectionReason::OverMemoryBound,
        ));
    }
    let receipt = PlanReceipt::with_rejected(
        PlanDomain::Group,
        PhysicalStrategy::GroupMaterializedFold,
        SelectionBasis::OnlyLegalCandidate,
        rejected,
    )
    .sanitize_for_disclosure(disclosure, allow_cost);
    PlanChoice { plan: GroupStrategy::MaterializedFold { retain_result }, receipt }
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

/// Legal, disclosure, router, and continuation inputs to unified ranking planning.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RankPlanInputs<'a> {
    pub kind: RankKind,
    pub properties: &'a Properties,
    pub allow_cost_alternatives: bool,
    pub exact_requested: bool,
    pub paged: bool,
    pub empty_places: bool,
    pub has_active_router: bool,
    pub router_forced_exact: bool,
}

/// Choose the bounded physical ranking strategy strictly from authoritative
/// algebra [`Properties`], disclosure, pagination, and active router state
/// (`C03-1`, `C03-4`, `F16-05`, `F16-12`).
pub fn plan_rank(inputs: RankPlanInputs<'_>) -> PlanChoice<RankStrategy> {
    let disclosure = &inputs.properties.disclosure;
    match inputs.kind {
        RankKind::Vector => {
            if inputs.exact_requested {
                let receipt = PlanReceipt::with_rejected(
                    PlanDomain::Rank,
                    PhysicalStrategy::RankVectorExact,
                    SelectionBasis::OnlyLegalCandidate,
                    [RejectedCandidate::new(
                        PhysicalStrategy::RankVectorApproximate,
                        RejectionReason::RequiresExactAnswer,
                    )],
                )
                .sanitize_for_disclosure(disclosure, inputs.allow_cost_alternatives);
                return PlanChoice { plan: RankStrategy::VectorExact { exact_fallback: None }, receipt };
            }
            if inputs.paged {
                let receipt = PlanReceipt::with_rejected(
                    PlanDomain::Rank,
                    PhysicalStrategy::RankVectorExact,
                    SelectionBasis::OnlyLegalCandidate,
                    [RejectedCandidate::new(
                        PhysicalStrategy::RankVectorApproximate,
                        RejectionReason::ContinuationForbidsApproximate,
                    )],
                )
                .sanitize_for_disclosure(disclosure, inputs.allow_cost_alternatives);
                return PlanChoice { plan: RankStrategy::VectorExact { exact_fallback: None }, receipt };
            }
            if disclosure.per_row_admitted || !disclosure.clear_fields_only {
                let exact_fallback = (!inputs.empty_places).then_some(ExactFallback::ReaderLabels);
                let receipt = PlanReceipt::with_rejected(
                    PlanDomain::Rank,
                    PhysicalStrategy::RankVectorExact,
                    SelectionBasis::OnlyLegalCandidate,
                    [RejectedCandidate::new(
                        PhysicalStrategy::RankVectorApproximate,
                        RejectionReason::DisallowedByDisclosure,
                    )],
                )
                .sanitize_for_disclosure(disclosure, inputs.allow_cost_alternatives);
                return PlanChoice { plan: RankStrategy::VectorExact { exact_fallback }, receipt };
            }
            if inputs.empty_places {
                let receipt = PlanReceipt::new(
                    PlanDomain::Rank,
                    PhysicalStrategy::RankVectorExact,
                    SelectionBasis::CompleteZero,
                )
                .sanitize_for_disclosure(disclosure, inputs.allow_cost_alternatives);
                return PlanChoice { plan: RankStrategy::VectorExact { exact_fallback: None }, receipt };
            }
            if inputs.router_forced_exact || !inputs.has_active_router {
                let receipt = PlanReceipt::with_rejected(
                    PlanDomain::Rank,
                    PhysicalStrategy::RankVectorExact,
                    SelectionBasis::DeterministicFallback,
                    [RejectedCandidate::new(
                        PhysicalStrategy::RankVectorApproximate,
                        RejectionReason::NoActiveRouter,
                    )],
                )
                .sanitize_for_disclosure(disclosure, inputs.allow_cost_alternatives);
                return PlanChoice {
                    plan: RankStrategy::VectorExact { exact_fallback: Some(ExactFallback::NoActiveRouter) },
                    receipt,
                };
            }
            let receipt = PlanReceipt::with_rejected(
                PlanDomain::Rank,
                PhysicalStrategy::RankVectorApproximate,
                SelectionBasis::DeclarativePreference,
                [RejectedCandidate::new(
                    PhysicalStrategy::RankVectorExact,
                    RejectionReason::HigherEstimatedCost,
                )],
            )
            .sanitize_for_disclosure(disclosure, inputs.allow_cost_alternatives);
            PlanChoice { plan: RankStrategy::VectorApproximate, receipt }
        },
        RankKind::SpatialRegion => PlanChoice {
            plan: RankStrategy::SpatialRegionLeafOrder,
            receipt: PlanReceipt::new(
                PlanDomain::Rank,
                PhysicalStrategy::RankSpatialRegion,
                SelectionBasis::OnlyLegalCandidate,
            )
            .sanitize_for_disclosure(disclosure, inputs.allow_cost_alternatives),
        },
        RankKind::SpatialDistance => PlanChoice {
            plan: RankStrategy::SpatialDistanceRings,
            receipt: PlanReceipt::new(
                PlanDomain::Rank,
                PhysicalStrategy::RankSpatialDistance,
                SelectionBasis::OnlyLegalCandidate,
            )
            .sanitize_for_disclosure(disclosure, inputs.allow_cost_alternatives),
        },
        RankKind::TextBm25 => PlanChoice {
            plan: RankStrategy::TextBm25,
            receipt: PlanReceipt::new(
                PlanDomain::Rank,
                PhysicalStrategy::RankTextBm25,
                SelectionBasis::OnlyLegalCandidate,
            )
            .sanitize_for_disclosure(disclosure, inputs.allow_cost_alternatives),
        },
        RankKind::Fused => PlanChoice {
            plan: RankStrategy::FusedComponents,
            receipt: PlanReceipt::new(
                PlanDomain::Rank,
                PhysicalStrategy::RankFused,
                SelectionBasis::DeclarativePreference,
            )
            .sanitize_for_disclosure(disclosure, inputs.allow_cost_alternatives),
        },
    }
}

/// A request-local probe over admitted slots. Null never equals null.
/// Only `Sorted` allocates workspace. The others borrow their inputs.
pub struct JoinMatches<'a, K> {
    left: &'a [Option<K>],
    right: &'a [Option<K>],
    strategy: JoinStrategy,
    receipt: PlanReceipt,
    order: Vec<usize>,
    // Merge only: no right slot below this one equals a later left key.
    cursor: Cell<usize>,
}

impl<'a, K: Ord> JoinMatches<'a, K> {
    pub fn new(left: &'a [Option<K>], right: &'a [Option<K>], scratch_bytes: usize) -> Self {
        Self::new_with_disclosure(left, right, scratch_bytes, &Disclosure::PUBLIC, true)
    }

    pub fn new_with_disclosure(
        left: &'a [Option<K>],
        right: &'a [Option<K>],
        scratch_bytes: usize,
        disclosure: &Disclosure,
        allow_cost_alternatives: bool,
    ) -> Self {
        let choice = plan_join_strategy(
            JoinInputs::of(left, right),
            scratch_bytes,
            disclosure,
            allow_cost_alternatives,
        );
        let strategy = choice.plan;
        let mut order = Vec::new();
        if strategy == JoinStrategy::Sorted {
            order.extend((0..right.len()).filter(|&slot| right[slot].is_some()));
            order.sort_unstable_by(|&a, &b| right[a].cmp(&right[b]).then(a.cmp(&b)));
        }
        Self { left, right, strategy, receipt: choice.receipt, order, cursor: Cell::new(0) }
    }

    pub fn strategy(&self) -> JoinStrategy {
        self.strategy
    }

    pub fn receipt(&self) -> &PlanReceipt {
        &self.receipt
    }

    /// Workspace this request allocated, independent of allocator overhead.
    pub fn workspace_bytes(&self) -> usize {
        sorted_workspace(self.order.capacity())
    }

    /// Matches of one left slot. `Merge` expects ascending left ordinals
    /// across calls and stays correct, only slower, when they restart.
    pub fn run(&self, left_ordinal: usize) -> Run<'_> {
        let Some(key) = self.left.get(left_ordinal).and_then(Option::as_ref) else {
            return Run::Slots(0..0);
        };
        let probe = Some(key);
        match self.strategy {
            JoinStrategy::Nested => Run::Listed((0..self.right.len())
                .filter(|&slot| self.right[slot].as_ref() == probe).collect()),
            JoinStrategy::Seek => {
                let start = self.right.partition_point(|slot| slot.as_ref() < probe);
                let end = start + self.right[start..].partition_point(|slot| slot.as_ref() <= probe);
                Run::Slots(start..end)
            },
            JoinStrategy::Merge => {
                let mut start = self.cursor.get();
                if start > 0 && self.right[start - 1].as_ref() >= probe {
                    start = self.right.partition_point(|slot| slot.as_ref() < probe);
                }
                while start < self.right.len() && self.right[start].as_ref() < probe {
                    start += 1;
                }
                self.cursor.set(start);
                let end = start + self.right[start..].partition_point(|slot| slot.as_ref() <= probe);
                Run::Slots(start..end)
            },
            JoinStrategy::Sorted => {
                let start = self.order.partition_point(|&slot| self.right[slot].as_ref() < probe);
                let end = start + self.order[start..].partition_point(|&slot| self.right[slot].as_ref() <= probe);
                Run::Ordinals(&self.order[start..end])
            },
        }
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
        ProbeInputs, join_access, join_strategy, probe_access, sorted_workspace,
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
                let plan = JoinMatches { strategy: JoinStrategy::Nested, ..JoinMatches::new(&ordered[..left], &ordered[..right], 0) };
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
        // Per-row disclosure reads points on a unique key without a residual,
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
    fn access_from_properties_never_uses_existence_under_per_row_disclosure() {
        use crate::{algebra::{Disclosure, Properties, ValidTime}, query::equijoin::Mode};
        let public = Properties::index_scan(vec!["k".into()], false, ValidTime::Atemporal, Disclosure::PUBLIC, false, None);
        assert_eq!(
            join_access(JoinAccessInputs::from_properties(Mode::Anti, &public, false, false, false)),
            JoinAccess::Existence
        );
        let scoped = Properties::index_scan(
            vec!["k".into()],
            false,
            ValidTime::Atemporal,
            Disclosure { per_row_admitted: true, ..Disclosure::PUBLIC },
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
    fn c03_1_disclosure_and_exactness_strictly_gate_physical_candidates() {
        use super::{
            GroupPlanInputs, GroupStrategy, PhysicalStrategy, PlanDomain, RankKind, RankPlanInputs,
            RankStrategy, RejectedCandidate, RejectionReason, SelectionBasis, plan_group,
            plan_join_access, plan_rank,
        };
        use crate::{
            algebra::{Approximation, Disclosure, Properties, RankOrder, ValidTime},
            query::equijoin::Mode,
            read::ExactFallback,
        };

        // Per-row disclosure forbids Existence and Batch even for Semi/Anti joins.
        let scoped_right = Properties::index_scan(
            vec!["k".into()],
            false,
            ValidTime::Atemporal,
            Disclosure { per_row_admitted: true, ..Disclosure::PUBLIC },
            false,
            None,
        );
        let access = plan_join_access(Mode::Semi, &scoped_right, true, false, false, false);
        assert_eq!(access.plan, JoinAccess::Points);
        assert_eq!(access.receipt.domain, PlanDomain::JoinAccess);
        assert_eq!(access.receipt.chosen, PhysicalStrategy::JoinPoints);
        assert!(access.receipt.rejected.contains(&RejectedCandidate::new(
            PhysicalStrategy::JoinExistence,
            RejectionReason::DisallowedByDisclosure,
        )));
        assert!(access.receipt.rejected.contains(&RejectedCandidate::new(
            PhysicalStrategy::JoinBatch,
            RejectionReason::DisallowedByDisclosure,
        )));
        // F16-05: data-dependent HigherEstimatedCost for JoinRuns is stripped under per-row disclosure.
        assert!(access.receipt.rejected.iter().all(|c| !c.reason.is_data_dependent()));

        // Vector approximate ranking is disallowed when exact requested, paged, or per-row scoped.
        let ranked_props = Properties::ranked(
            RankOrder::VectorDistance,
            Approximation::Exact,
            Disclosure { per_row_admitted: true, ..Disclosure::PUBLIC },
            false,
            Some(10),
        )
        .unwrap();
        let scoped_rank = plan_rank(RankPlanInputs {
            kind: RankKind::Vector,
            properties: &ranked_props,
            allow_cost_alternatives: false,
            exact_requested: false,
            paged: false,
            empty_places: false,
            has_active_router: true,
            router_forced_exact: false,
        });
        assert_eq!(
            scoped_rank.plan,
            RankStrategy::VectorExact { exact_fallback: Some(ExactFallback::ReaderLabels) }
        );
        assert_eq!(scoped_rank.receipt.chosen, PhysicalStrategy::RankVectorExact);
        assert_eq!(
            scoped_rank.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::RankVectorApproximate,
                RejectionReason::DisallowedByDisclosure,
            )]
        );

        let public_ranked = Properties::ranked(
            RankOrder::VectorDistance,
            Approximation::Exact,
            Disclosure::PUBLIC,
            true,
            Some(10),
        )
        .unwrap();
        let paged_rank = plan_rank(RankPlanInputs {
            kind: RankKind::Vector,
            properties: &public_ranked,
            allow_cost_alternatives: true,
            exact_requested: false,
            paged: true,
            empty_places: false,
            has_active_router: true,
            router_forced_exact: false,
        });
        assert_eq!(paged_rank.plan, RankStrategy::VectorExact { exact_fallback: None });
        assert_eq!(
            paged_rank.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::RankVectorApproximate,
                RejectionReason::ContinuationForbidsApproximate,
            )]
        );

        // Erasure-unit-sensitive grouping rejects MaintainedDelta and RetainedPages before cost.
        let erasable = Properties::index_scan(
            vec!["k".into()],
            false,
            ValidTime::Atemporal,
            Disclosure { erasure_unit_sensitive: true, ..Disclosure::PUBLIC },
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
            RejectionReason::ErasureUnitSensitive,
        )));
        assert!(group.receipt.rejected.contains(&RejectedCandidate::new(
            PhysicalStrategy::GroupRetainedPages,
            RejectionReason::ErasureUnitSensitive,
        )));
        assert!(group.receipt.rejected.iter().all(|c| !c.reason.is_data_dependent()));
    }

    #[test]
    fn c03_2_join_order_uses_unrestricted_stats_and_falls_back_deterministically() {
        use super::{
            JoinOrderCandidate, PhysicalStrategy, RejectedCandidate, RejectionReason,
            RelationStats, SelectionBasis, plan_join_order,
        };
        use crate::{
            algebra::{Disclosure, Properties, ValidTime},
            query::equijoin::Mode,
        };

        let public = Properties::index_scan(
            vec!["id".into()],
            false,
            ValidTime::Atemporal,
            Disclosure::PUBLIC,
            false,
            None,
        );
        // Two independent inner unique joins from base (0):
        // rel 0 has 90% selectivity, rel 1 has 5% selectivity.
        let with_stats = [
            JoinOrderCandidate {
                parents: vec![0],
                mode: Mode::Inner,
                unique: true,
                right_properties: &public,
                staged: false,
                stats: RelationStats {
                    committed_rows: Some(10_000),
                    distinct_keys: Some(10_000),
                    selectivity_bps: Some(9_000),
                    mean_row_bytes: None,
                    stale: false,
                },
            },
            JoinOrderCandidate {
                parents: vec![0],
                mode: Mode::Inner,
                unique: true,
                right_properties: &public,
                staged: false,
                stats: RelationStats {
                    committed_rows: Some(500),
                    distinct_keys: Some(500),
                    selectivity_bps: Some(500),
                    mean_row_bytes: None,
                    stale: false,
                },
            },
        ];
        let costed = plan_join_order(&with_stats, &Disclosure::PUBLIC, false, true).unwrap();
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

        // Missing statistics deterministically fall back to static widening + declaration order.
        let missing: Vec<_> = with_stats
            .iter()
            .map(|c| JoinOrderCandidate { stats: RelationStats::UNAVAILABLE, ..c.clone() })
            .collect();
        let fallback = plan_join_order(&missing, &Disclosure::PUBLIC, false, true).unwrap();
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

        // Staged overlay invalidates committed statistics and triggers deterministic fallback.
        let mut staged = with_stats.clone();
        staged[1].staged = true;
        let staged_plan = plan_join_order(&staged, &Disclosure::PUBLIC, false, true).unwrap();
        assert_eq!(staged_plan.plan, vec![0, 1]);
        assert_eq!(staged_plan.receipt.basis, SelectionBasis::DeterministicFallback);
        assert_eq!(
            staged_plan.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::StagedOverlayPresent,
            )]
        );

        // Protected join order pins declared order and refuses cost-based reordering.
        let pinned = plan_join_order(&with_stats, &Disclosure::PUBLIC, true, true).unwrap();
        assert_eq!(pinned.plan, vec![0, 1]);
        assert_eq!(pinned.receipt.basis, SelectionBasis::OnlyLegalCandidate);
        assert_eq!(
            pinned.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::DisallowedByDisclosure,
            )]
        );

        // Protected right relation withholds statistics even when protected_order_fixed is false.
        let protected = Properties::index_scan(
            vec!["id".into()],
            false,
            ValidTime::Atemporal,
            Disclosure { per_row_admitted: true, ..Disclosure::PUBLIC },
            false,
            None,
        );
        let mut scoped = with_stats.clone();
        scoped[1].right_properties = &protected;
        let scoped_plan = plan_join_order(&scoped, &Disclosure::PUBLIC, false, true).unwrap();
        assert_eq!(scoped_plan.plan, vec![0, 1]);
        assert_eq!(scoped_plan.receipt.basis, SelectionBasis::DeterministicFallback);
        assert_eq!(
            scoped_plan.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::DisallowedByDisclosure,
            )]
        );

        // F16-12: even on fixed-label/member-placed tables with Disclosure::PUBLIC,
        // allow_cost_alternatives = false forbids cost-based reordering.
        let fixed_label = plan_join_order(&with_stats, &Disclosure::PUBLIC, false, false).unwrap();
        assert_eq!(fixed_label.plan, vec![0, 1]);
        assert_eq!(fixed_label.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(fixed_label.receipt.basis, SelectionBasis::DeterministicFallback);
        assert_eq!(
            fixed_label.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::DisallowedByDisclosure,
            )]
        );
    }

    #[test]
    fn c03_4_and_f16_05_memory_and_scan_receipts_never_leak_data_dependent_reasons() {
        use super::{
            PhysicalStrategy, RejectedCandidate, RejectionReason, ScanPlan, ScanPlanInputs,
            SelectionBasis, plan_join_strategy, plan_scan, scan_receipt_from_choice,
        };
        use crate::{
            algebra::{Disclosure, Properties, ValidTime},
            optimizer::{Choice, Estimate, Reason},
        };

        // Memory-bounded join probe reports OverMemoryBound on public clear tables.
        let public_mem = plan_join_strategy(
            JoinInputs { left: 1024, right: 1024, left_ordered: false, right_ordered: false },
            sorted_workspace(1024) - 1,
            &Disclosure::PUBLIC,
            true,
        );
        assert_eq!(public_mem.plan, JoinStrategy::Nested);
        assert!(public_mem.receipt.rejected.contains(&RejectedCandidate::new(
            PhysicalStrategy::JoinSorted,
            RejectionReason::OverMemoryBound,
        )));

        // F16-05 & F16-12: when allow_cost_alternatives is false (fixed-label protected,
        // member-placed, or guard span even with Disclosure::PUBLIC), data-dependent reasons
        // (OverMemoryBound, HigherEstimatedCost) are stripped while static OrderNotSatisfied remains.
        let protected_mem = plan_join_strategy(
            JoinInputs { left: 1024, right: 1024, left_ordered: false, right_ordered: false },
            sorted_workspace(1024) - 1,
            &Disclosure::PUBLIC,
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
            Disclosure::PUBLIC,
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
        let public_receipt = scan_receipt_from_choice(&choice, &Disclosure::PUBLIC, true, false);
        assert_eq!(public_receipt.basis, SelectionBasis::CostEstimated);
        assert!(public_receipt.rejected.contains(&RejectedCandidate::new(
            PhysicalStrategy::OrderedIndexSeek,
            RejectionReason::HigherEstimatedCost,
        )));
        let member_placed_receipt =
            scan_receipt_from_choice(&choice, &Disclosure::PUBLIC, false, false);
        assert_eq!(member_placed_receipt.basis, SelectionBasis::DeterministicFallback);
        assert!(member_placed_receipt.rejected.is_empty());
        let erasable_receipt = scan_receipt_from_choice(
            &choice,
            &Disclosure { erasure_unit_sensitive: true, ..Disclosure::PUBLIC },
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
            AdmittedPlan, Approximation, Continuation, CursorBinding, Disclosure, GroupSpec,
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
            Disclosure::PUBLIC,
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
            Disclosure {
                per_row_admitted: true,
                clear_fields_only: true,
                erasure_unit_sensitive: true,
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
        let governed_evidence = governed_plan
            .validate_maintained_admission(&base_check(MaintainedKind::GovernedDelta))
            .unwrap();

        let ranked_props = Properties::ranked(
            RankOrder::SpatialDistance,
            Approximation::Exact,
            Disclosure::PUBLIC,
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

        let make_inputs = |properties: &Properties, maintained_evidence| GroupPlanInputs {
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
        };

        // Positive: governed evidence admits MaintainedDelta for governed MovingPresent plan.
        let ok = plan_group(make_inputs(&governed_group, Some(governed_evidence)));
        assert_eq!(ok.plan, GroupStrategy::MaintainedDelta);

        // Adverse: plain evidence cannot license a governed MovingPresent/erasable plan.
        let mismatch = plan_group(make_inputs(&governed_group, Some(plain_evidence)));
        assert_eq!(mismatch.plan, GroupStrategy::MaterializedFold { retain_result: false });
        assert!(mismatch.receipt.rejected.contains(&RejectedCandidate::new(
            PhysicalStrategy::GroupMaintainedDelta,
            RejectionReason::DisallowedByDisclosure,
        )));

        // Adverse: ranked evidence cannot license GroupStrategy::MaintainedDelta.
        let wrong_kind = plan_group(make_inputs(&public_group, Some(ranked_evidence)));
        assert_eq!(wrong_kind.plan, GroupStrategy::MaterializedFold { retain_result: false });

        // Adverse: absent evidence never picks MaintainedDelta even when maintained_available == true.
        let no_ev = plan_group(make_inputs(&public_group, None));
        assert_eq!(no_ev.plan, GroupStrategy::MaterializedFold { retain_result: false });
    }
}
