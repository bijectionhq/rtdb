//! Compositional query algebra over delivered operator properties and requirements.
//!
//! Every query operator consumes inputs with delivered [`Properties`] and imposes
//! [`Requirements`]. Composition succeeds only when every input satisfies the
//! operator's requirements; otherwise it refuses with a typed [`CompositionRefusal`]
//! before reading any data.
//!
//! Physical choices in [`crate::planning`], [`crate::optimizer`], and
//! [`crate::query::join_chain`] never alter delivered [`Properties`] and never
//! enter a continuation seal or answer.

use crate::{query::equijoin::Mode, read::ExactFallback};

/// One ordering key in a grouped or sorted output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderTerm {
    pub column: String,
    pub descending: bool,
    pub nulls_last: bool,
}

/// Which ranking criterion orders a ranked read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RankOrder {
    TextBm25,
    VectorDistance,
    SpatialDistance,
    SpatialLeaf,
    FusedScore,
}

/// Exact row or group order delivered by an operator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Order {
    Unordered,
    Index { leading: Vec<String>, descending: bool, tie_broken_by_id: bool },
    GroupKey { terms: Vec<OrderTerm>, key_tie_broken: bool },
    Rank { kind: RankOrder, tie_broken: bool },
    ValidTime { ascending: bool },
    /// Binary or ranked equijoin streaming order: left window order, then right index order.
    LeftMajorRightIndex,
}

impl Order {
    /// Whether the order is total and deterministic across duplicate keys, so a stateless seek
    /// cursor cannot drop or repeat tied rows across a page boundary.
    pub const fn is_tie_broken(&self) -> bool {
        match self {
            Self::Unordered => false,
            Self::Index { tie_broken_by_id, .. } => *tie_broken_by_id,
            Self::GroupKey { key_tie_broken, .. } => *key_tie_broken,
            Self::Rank { tie_broken, .. } => *tie_broken,
            Self::ValidTime { .. } | Self::LeftMajorRightIndex => true,
        }
    }
}

/// What uniquely identifies an emitted item.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Identity {
    /// One application fact `_id`.
    FactId,
    /// One resolved `(entity_key, valid_from)` timeline or series slice.
    EntitySlice,
    /// One distinct grouping key.
    GroupKey,
    /// A left item paired with an optional right item.
    Pair,
    /// Projected, computed, or folded tuple without a preserved unique fact identity.
    Anonymous,
}

impl Identity {
    pub const fn is_stable(self) -> bool {
        !matches!(self, Self::Anonymous)
    }
}

/// Exact cardinality and encoding discipline of an operator's stream.
///
/// [`Self::CountedBag`] explicitly distinguishes an ungrouped join encoded as distinct output
/// tuples plus a `copies` count from [`Self::Unique`] and [`Self::Bag`], preventing silent
/// multiplicity collapse or double-counting across downstream operators.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Multiplicity {
    /// Zero or one item (point lookup or global unkeyed total).
    AtMostOne,
    /// Every emitted identity occurs at most once (`copies == 1`).
    Unique,
    /// Raw multiset of materialized rows where equal rows appear individually.
    Bag,
    /// Distinct output tuples paired with an explicit `copies >= 1` counter.
    CountedBag,
}

/// What multiplicity encoding an operator accepts from an input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MultiplicityNeed {
    Any,
    UniqueOnly,
    /// Rejects [`Multiplicity::CountedBag`] unless expanded first.
    UnweightedOnly,
    /// Explicitly handles [`Multiplicity::CountedBag`] weights (e.g. `SUM(copies)`).
    WeightAware,
}

/// Temporal semantics and clock coupling of an operator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValidTime {
    Atemporal,
    /// Evaluated at one explicit instant at the cut; carries no valid-time clock edge.
    FixedInstant,
    /// Evaluated at the live frame present; narrows the commit window to the next slice edge
    /// and requires clock invalidation even with zero writes.
    MovingPresent,
    /// Valid-time interval, alignment, or series window over `[from, to)`.
    Interval { closed: bool },
}

impl ValidTime {
    pub const fn requires_clock_invalidation(self) -> bool {
        matches!(self, Self::MovingPresent)
    }
}

/// Visibility, column clearance, custody, and live-present expiry properties.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Disclosure {
    /// Row-level label or placement admission can hide individual rows.
    /// Forbids existence shortcuts that bypass per-row admission and forbids disclosing
    /// covered-vs-late materialization splits.
    pub per_row_admitted: bool,
    /// Every tested, grouped, ordered, joined, and measured column is readable in the clear.
    pub clear_fields_only: bool,
    /// Input rows may carry erasure units: caches and retained state must obey unit-exclusion
    /// or closure recheck at every cut.
    pub erasure_unit_sensitive: bool,
    /// Input table declares a lifetime: live-present expiry is enforced before matching and
    /// grouping, including at pinned historical cuts.
    pub expiry_enforced: bool,
}

impl Disclosure {
    pub const PUBLIC: Self = Self {
        per_row_admitted: false,
        clear_fields_only: true,
        erasure_unit_sensitive: false,
        expiry_enforced: false,
    };

    /// Combine two inputs conservatively without escalating clearance or dropping custody/expiry.
    pub const fn join(self, other: Self) -> Self {
        Self {
            per_row_admitted: self.per_row_admitted || other.per_row_admitted,
            clear_fields_only: self.clear_fields_only && other.clear_fields_only,
            erasure_unit_sensitive: self.erasure_unit_sensitive || other.erasure_unit_sensitive,
            expiry_enforced: self.expiry_enforced || other.expiry_enforced,
        }
    }
}

/// How a watch or live view follows an operator's result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Maintenance {
    /// Snapshot read set only; no incremental view.
    SnapshotOnly,
    /// Certifies silence on unchanged outputs without rendering answers directly.
    /// `widened` is true when filter-term caps or anti/semi `2 -> 1` allow sound over-wakeups.
    WakeOnly { widened: bool },
    /// Native incremental delta maintenance emitting consumer output deltas.
    DeltaMaintained,
    /// Narrowed top-k or spatial lookahead dependency.
    /// `calibrated` is true iff router calibration commits must wake watchers.
    RankedLookahead { calibrated: bool },
}

impl Maintenance {
    /// Combine two input maintenance modes to the strongest sound shared mode.
    pub const fn join(self, other: Self) -> Self {
        match (self, other) {
            (Self::SnapshotOnly, _) | (_, Self::SnapshotOnly) => Self::SnapshotOnly,
            (Self::RankedLookahead { calibrated: a }, Self::RankedLookahead { calibrated: b }) => {
                Self::RankedLookahead { calibrated: a || b }
            },
            (Self::RankedLookahead { calibrated }, _) | (_, Self::RankedLookahead { calibrated }) => {
                Self::RankedLookahead { calibrated }
            },
            (Self::WakeOnly { widened: a }, Self::WakeOnly { widened: b }) => {
                Self::WakeOnly { widened: a || b }
            },
            (Self::WakeOnly { widened }, Self::DeltaMaintained)
            | (Self::DeltaMaintained, Self::WakeOnly { widened }) => Self::WakeOnly { widened },
            (Self::DeltaMaintained, Self::DeltaMaintained) => Self::DeltaMaintained,
        }
    }
}

/// Read-set, watch maintenance, and non-write invalidation triggers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Dependency {
    pub maintenance: Maintenance,
    /// True iff wall-clock passage without any write can invalidate the answer.
    pub clock_bound: bool,
    /// True iff erasure closure can invalidate cached or retained state even at a fixed cut.
    pub erasure_bound: bool,
}

impl Dependency {
    pub const fn snapshot(clock_bound: bool, erasure_bound: bool) -> Self {
        Self { maintenance: Maintenance::SnapshotOnly, clock_bound, erasure_bound }
    }

    pub const fn join(self, other: Self) -> Self {
        Self {
            maintenance: self.maintenance.join(other.maintenance),
            clock_bound: self.clock_bound || other.clock_bound,
            erasure_bound: self.erasure_bound || other.erasure_bound,
        }
    }
}

/// Exactness and approximation contract.
///
/// Structurally enforces mutual exclusion between [`Self::ExactFallback`] (exact answer served
/// despite caller allowing approximation) and [`Self::RecallBounded`] (approximate answer).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Approximation {
    /// Exact over all admitted inputs.
    Exact,
    /// Caller permitted approximate ranking, but RTDB answered exact.
    ExactFallback(ExactFallback),
    /// Recall-bounded approximate ranking (before any downstream join).
    RecallBounded { truncated: bool },
    /// Exact within a bounded depth (e.g. fused component depth or bounded unpaged top-k).
    DepthTruncated,
}

impl Approximation {
    pub const fn is_exact(self) -> bool {
        matches!(self, Self::Exact | Self::ExactFallback(_))
    }

    pub const fn is_recall_bounded(self) -> bool {
        matches!(self, Self::RecallBounded { .. })
    }

    pub const fn exact_fallback(self) -> Option<ExactFallback> {
        match self {
            Self::ExactFallback(reason) => Some(reason),
            Self::Exact | Self::RecallBounded { .. } | Self::DepthTruncated => None,
        }
    }

    /// Combine two inputs: weaker approximation dominates without fabricating recall.
    pub const fn join(self, other: Self) -> Self {
        match (self, other) {
            (Self::RecallBounded { truncated: a }, Self::RecallBounded { truncated: b }) => {
                Self::RecallBounded { truncated: a || b }
            },
            (Self::RecallBounded { truncated }, _) | (_, Self::RecallBounded { truncated }) => {
                Self::RecallBounded { truncated }
            },
            (Self::DepthTruncated, _) | (_, Self::DepthTruncated) => Self::DepthTruncated,
            (Self::ExactFallback(reason), _) | (_, Self::ExactFallback(reason)) => {
                Self::ExactFallback(reason)
            },
            (Self::Exact, Self::Exact) => Self::Exact,
        }
    }
}

/// What a sealed continuation binds to fail closed on staleness, authority change, or erasure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CursorBinding {
    pub cut: bool,
    pub query: bool,
    pub authority: bool,
    pub schema: bool,
    pub erasure_rechecked: bool,
}

impl CursorBinding {
    pub const FULL: Self = Self {
        cut: true,
        query: true,
        authority: true,
        schema: true,
        erasure_rechecked: true,
    };
}

/// Honest pagination and continuation contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Continuation {
    /// Single unpaged answer.
    None,
    /// Stateless resumable seek in total deterministic order.
    OrderedSeek { binding: CursorBinding, tie_broken: bool },
    /// Bounded server-side retained state with explicit lifecycle and memory ownership.
    RetainedState { binding: CursorBinding, repeatable: bool },
    /// Whole-operator recomputation per page at the sealed cut.
    RecomputesPerPage { binding: CursorBinding },
    /// Continuation explicitly refused (e.g. approximate vector or pending erasure).
    Forbidden,
}

impl Continuation {
    pub const fn is_resumable_without_recompute(self) -> bool {
        matches!(self, Self::OrderedSeek { .. } | Self::RetainedState { .. })
    }

    pub const fn recomputes_per_page(self) -> bool {
        matches!(self, Self::RecomputesPerPage { .. })
    }
}

/// Independent logical, work, memory, and reply bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bounds {
    /// Declared logical cap (`atMost`, `first`, `size`). Never changes answer semantics.
    pub logical_limit: Option<u64>,
    /// Scanned or folded work charged to `QueryWork`.
    pub work_charged: bool,
    /// State charged to `Workspace` (`OperatorStateBound`) before allocation.
    pub workspace_charged: bool,
    /// Oversized pages split cleanly at reply byte bound when continuation is allowed.
    pub reply_byte_split: bool,
}

impl Bounds {
    pub const fn join(self, other: Self, logical_limit: Option<u64>) -> Self {
        Self {
            logical_limit,
            work_charged: self.work_charged && other.work_charged,
            workspace_charged: self.workspace_charged && other.workspace_charged,
            reply_byte_split: self.reply_byte_split && other.reply_byte_split,
        }
    }
}

/// Delivered properties of a query plan or operator output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Properties {
    pub order: Order,
    pub identity: Identity,
    pub multiplicity: Multiplicity,
    pub valid_time: ValidTime,
    pub disclosure: Disclosure,
    pub dependency: Dependency,
    pub approximation: Approximation,
    pub continuation: Continuation,
    pub bounds: Bounds,
}

/// Requirements an operator imposes on an input before composition is admitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Requirements {
    pub multiplicity: MultiplicityNeed,
    pub requires_exact: bool,
    pub requires_clear_fields: bool,
    pub requires_atemporal_or_fixed: bool,
    pub requires_identity: bool,
    pub requires_tie_broken_order: bool,
    pub allows_per_row_disclosure: bool,
    pub allows_erasure_sensitive: bool,
    pub requires_workspace_charge: bool,
}

impl Default for Requirements {
    fn default() -> Self {
        Self {
            multiplicity: MultiplicityNeed::Any,
            requires_exact: false,
            requires_clear_fields: true,
            requires_atemporal_or_fixed: false,
            requires_identity: false,
            requires_tie_broken_order: false,
            allows_per_row_disclosure: true,
            allows_erasure_sensitive: true,
            requires_workspace_charge: false,
        }
    }
}

/// Typed refusal when composing operators would violate an algebraic or safety invariant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompositionRefusal {
    /// Operator would silently squash or miscount a [`Multiplicity::CountedBag`].
    MultiplicityCollapse,
    /// Operator requires at most one row per identity.
    RequiresUniqueInput,
    /// Approximate input cannot enter an exact-only operator or paged continuation.
    ApproximateNotAllowed,
    /// Moving-present input cannot enter a fixed-instant-only operator.
    MovingPresentNotAllowed,
    /// Required column is not clear or per-row disclosure forbids this operator.
    DisclosureUnsatisfied,
    /// Erasure-unit-sensitive input cannot enter a cache or retained state without recheck.
    ErasureUnitUnsafe,
    /// Operator requires stable row identity, but input is [`Identity::Anonymous`].
    IdentityMissing,
    /// Operator requires a deterministic tie-broken order.
    OrderNotTieBroken,
    /// Operator requires pre-allocation workspace charging.
    WorkspaceUncharged,
    /// Predicate references a nullable outer-joined or anti-joined right side and cannot push down.
    UnsafePredicatePushdown,
    /// Semi or anti join emits no right columns; downstream reference is invalid.
    RightColumnsUnavailable,
    /// Three-valued bare nullable boolean logic (`not(null) == null`) cannot lower to a two-valued predicate (F13-Q6).
    BooleanLogicMismatch,
    /// Runtime delivery outcome contradicts itself (for example claiming achieved maintenance on a fresh read,
    /// approximate scores on a maintained ranked hit, or completeness alongside truncation or a continuation).
    InconsistentDelivery,
}

impl std::fmt::Display for CompositionRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Query composition refused: {self:?}")
    }
}

impl std::error::Error for CompositionRefusal {}

impl Properties {
    /// Check whether these delivered properties satisfy `req`.
    pub const fn satisfies(&self, req: Requirements) -> Result<(), CompositionRefusal> {
        match (req.multiplicity, self.multiplicity) {
            (MultiplicityNeed::Any | MultiplicityNeed::WeightAware, _) => {},
            (MultiplicityNeed::UniqueOnly, Multiplicity::AtMostOne | Multiplicity::Unique) => {},
            (MultiplicityNeed::UniqueOnly, Multiplicity::Bag) => {
                return Err(CompositionRefusal::RequiresUniqueInput);
            },
            (MultiplicityNeed::UniqueOnly | MultiplicityNeed::UnweightedOnly, Multiplicity::CountedBag) => {
                return Err(CompositionRefusal::MultiplicityCollapse);
            },
            (MultiplicityNeed::UnweightedOnly, Multiplicity::AtMostOne | Multiplicity::Unique | Multiplicity::Bag) => {},
        }
        if req.requires_exact && !self.approximation.is_exact() {
            return Err(CompositionRefusal::ApproximateNotAllowed);
        }
        if req.requires_clear_fields && !self.disclosure.clear_fields_only {
            return Err(CompositionRefusal::DisclosureUnsatisfied);
        }
        if !req.allows_per_row_disclosure && self.disclosure.per_row_admitted {
            return Err(CompositionRefusal::DisclosureUnsatisfied);
        }
        if !req.allows_erasure_sensitive && self.disclosure.erasure_unit_sensitive {
            return Err(CompositionRefusal::ErasureUnitUnsafe);
        }
        if req.requires_atemporal_or_fixed
            && matches!(self.valid_time, ValidTime::MovingPresent | ValidTime::Interval { .. })
        {
            return Err(CompositionRefusal::MovingPresentNotAllowed);
        }
        if req.requires_identity && !self.identity.is_stable() {
            return Err(CompositionRefusal::IdentityMissing);
        }
        if req.requires_tie_broken_order && !self.order.is_tie_broken() {
            return Err(CompositionRefusal::OrderNotTieBroken);
        }
        if req.requires_workspace_charge && !self.bounds.workspace_charged {
            return Err(CompositionRefusal::WorkspaceUncharged);
        }
        Ok(())
    }

    /// Physical choices (`JoinStrategy`, `JoinAccess`, `ProbeAccess`, `chain::order`,
    /// `chain::stages`, `optimizer::Choice`) must preserve every delivered property.
    pub fn is_invariant_under_physical_choice(&self, other: &Self) -> bool {
        self == other
    }

    /// Whether an admitted read may consult or populate bounded retained ordered pages.
    ///
    /// Rejects non-exact results, unclear fields, erasure-unit sensitivity, live-present expiry,
    /// non-atemporal valid time (including nested timelines), clock/erasure dependency, and
    /// forbidden continuation.
    pub const fn can_use_retained_pages(&self) -> Result<(), FastPathRefusal> {
        if !self.approximation.is_exact() {
            return Err(FastPathRefusal::NotExact);
        }
        if !self.disclosure.clear_fields_only {
            return Err(FastPathRefusal::DisclosureRestricted);
        }
        if self.disclosure.erasure_unit_sensitive || self.dependency.erasure_bound {
            return Err(FastPathRefusal::ErasureUnitSensitive);
        }
        if self.disclosure.expiry_enforced {
            return Err(FastPathRefusal::ExpiryEnforced);
        }
        if !matches!(self.valid_time, ValidTime::Atemporal) {
            return Err(FastPathRefusal::TemporalAxisNotAtemporal);
        }
        if self.dependency.clock_bound {
            return Err(FastPathRefusal::ClockBound);
        }
        if matches!(self.continuation, Continuation::Forbidden) {
            return Err(FastPathRefusal::ContinuationForbidden);
        }
        Ok(())
    }

    /// Whether an admitted read may consult plain host-maintained incremental relational answers.
    pub const fn can_use_maintained_answers(&self) -> Result<(), FastPathRefusal> {
        if let Err(refusal) = self.can_use_retained_pages() {
            return Err(refusal);
        }
        if self.disclosure.per_row_admitted {
            return Err(FastPathRefusal::PerRowAdmitted);
        }
        Ok(())
    }

    /// Pure structural eligibility check for a governed host-maintained incremental
    /// relational view over protected, erasable (under F12-2 unit exclusion),
    /// row-level expiring (under RG-129), or point valid-time (`FixedInstant` /
    /// `MovingPresent`) inputs.
    ///
    /// Returns the database invariants ([`GovernedMaintenanceObligations`]) that
    /// live bound admission evidence must satisfy at actual lookup; never licenses
    /// delivery on its own.
    pub const fn check_governed_maintained_structure(
        &self,
    ) -> Result<GovernedMaintenanceObligations, FastPathRefusal> {
        if !self.approximation.is_exact() {
            return Err(FastPathRefusal::NotExact);
        }
        if !self.disclosure.clear_fields_only {
            return Err(FastPathRefusal::DisclosureRestricted);
        }
        if matches!(self.continuation, Continuation::Forbidden) {
            return Err(FastPathRefusal::ContinuationForbidden);
        }
        if matches!(self.valid_time, ValidTime::Interval { .. }) {
            return Err(FastPathRefusal::TemporalAxisNotAtemporal);
        }
        let requires_unit_exclusion =
            self.disclosure.erasure_unit_sensitive || self.dependency.erasure_bound;
        let requires_time_boundary = self.disclosure.expiry_enforced
            || self.dependency.clock_bound
            || matches!(self.valid_time, ValidTime::MovingPresent);
        let requires_valid_time_mode =
            matches!(self.valid_time, ValidTime::FixedInstant | ValidTime::MovingPresent);
        let requires_governed_evidence = self.disclosure.per_row_admitted
            || requires_unit_exclusion
            || requires_time_boundary
            || requires_valid_time_mode;
        Ok(GovernedMaintenanceObligations {
            requires_governed_evidence,
            requires_unit_exclusion,
            requires_time_boundary,
            requires_valid_time_mode,
        })
    }

    /// Whether an admitted read may stream pages via stateless deterministic ordered seek.
    pub const fn can_use_ordered_seek(&self) -> Result<(), FastPathRefusal> {
        if !self.approximation.is_exact() {
            return Err(FastPathRefusal::NotExact);
        }
        if !self.disclosure.clear_fields_only {
            return Err(FastPathRefusal::DisclosureRestricted);
        }
        if matches!(self.continuation, Continuation::Forbidden) {
            return Err(FastPathRefusal::ContinuationForbidden);
        }
        if !self.order.is_tie_broken() {
            return Err(FastPathRefusal::OrderNotTieBroken);
        }
        Ok(())
    }

    /// Whether a right join relation may use grouped existence probes (`JoinAccess::Existence`).
    pub const fn can_use_existence_access(&self) -> bool {
        self.disclosure.clear_fields_only && !self.disclosure.per_row_admitted
    }

    /// Whether a ranked read is algebraically eligible for bounded top-k maintenance across
    /// exact spatial, vector, text, depth-bounded exact fused orders, or streaming ranked
    /// joins whose exact left ranking carries uncalibrated `RankedLookahead` (`F06-1`,
    /// `F16-07`, `F06-06`).
    ///
    /// Recall-bounded approximate vector/fused plans (including calibrated ranked joins)
    /// are always refused with [`FastPathRefusal::NotExact`], and plain non-ranked index
    /// joins (`Maintenance::DeltaMaintained`) are refused with
    /// [`FastPathRefusal::UnsupportedRankOrder`].
    pub const fn can_use_ranked_top_k_maintenance(&self) -> Result<(), FastPathRefusal> {
        if self.approximation.is_recall_bounded()
            || matches!(self.dependency.maintenance, Maintenance::RankedLookahead { calibrated: true })
        {
            return Err(FastPathRefusal::NotExact);
        }
        if !self.disclosure.clear_fields_only {
            return Err(FastPathRefusal::DisclosureRestricted);
        }
        if self.disclosure.per_row_admitted {
            return Err(FastPathRefusal::PerRowAdmitted);
        }
        if self.disclosure.erasure_unit_sensitive || self.dependency.erasure_bound {
            return Err(FastPathRefusal::ErasureUnitSensitive);
        }
        if self.disclosure.expiry_enforced {
            return Err(FastPathRefusal::ExpiryEnforced);
        }
        if !matches!(self.valid_time, ValidTime::Atemporal) {
            return Err(FastPathRefusal::TemporalAxisNotAtemporal);
        }
        if self.dependency.clock_bound {
            return Err(FastPathRefusal::ClockBound);
        }
        if matches!(self.continuation, Continuation::Forbidden) {
            return Err(FastPathRefusal::ContinuationForbidden);
        }
        match (&self.order, self.dependency.maintenance) {
            (
                Order::Rank {
                    kind:
                        RankOrder::SpatialDistance
                        | RankOrder::SpatialLeaf
                        | RankOrder::VectorDistance
                        | RankOrder::TextBm25
                        | RankOrder::FusedScore,
                    tie_broken: true,
                },
                _,
            )
            | (Order::LeftMajorRightIndex, Maintenance::RankedLookahead { calibrated: false }) => {
                Ok(())
            },
            _ => Err(FastPathRefusal::UnsupportedRankOrder),
        }
    }

    /// Properties of a base ordered index scan.
    pub fn index_scan(
        leading: Vec<String>,
        descending: bool,
        valid_time: ValidTime,
        disclosure: Disclosure,
        paged: bool,
        logical_limit: Option<u64>,
    ) -> Self {
        let clock_bound = valid_time.requires_clock_invalidation() || disclosure.expiry_enforced;
        let erasure_bound = disclosure.erasure_unit_sensitive;
        let identity = match valid_time {
            ValidTime::Atemporal => Identity::FactId,
            ValidTime::FixedInstant | ValidTime::MovingPresent | ValidTime::Interval { .. } => {
                Identity::EntitySlice
            },
        };
        let continuation = if paged {
            Continuation::OrderedSeek { binding: CursorBinding::FULL, tie_broken: true }
        } else {
            Continuation::None
        };
        Self {
            order: Order::Index { leading, descending, tie_broken_by_id: true },
            identity,
            multiplicity: Multiplicity::Unique,
            valid_time,
            disclosure,
            dependency: Dependency::snapshot(clock_bound, erasure_bound),
            approximation: Approximation::Exact,
            continuation,
            bounds: Bounds {
                logical_limit,
                work_charged: true,
                workspace_charged: true,
                reply_byte_split: paged,
            },
        }
    }

    /// Properties of a single point lookup (`by_id` or complete unique `by_key`).
    pub const fn point_lookup(valid_time: ValidTime, disclosure: Disclosure) -> Self {
        let clock_bound = valid_time.requires_clock_invalidation() || disclosure.expiry_enforced;
        let identity = match valid_time {
            ValidTime::Atemporal => Identity::FactId,
            ValidTime::FixedInstant | ValidTime::MovingPresent | ValidTime::Interval { .. } => {
                Identity::EntitySlice
            },
        };
        Self {
            order: Order::Unordered,
            identity,
            multiplicity: Multiplicity::AtMostOne,
            valid_time,
            disclosure,
            dependency: Dependency::snapshot(clock_bound, disclosure.erasure_unit_sensitive),
            approximation: Approximation::Exact,
            continuation: Continuation::None,
            bounds: Bounds {
                logical_limit: Some(1),
                work_charged: true,
                workspace_charged: true,
                reply_byte_split: false,
            },
        }
    }

    /// Properties of a ranked read (text, vector, spatial, or fused).
    pub fn ranked(
        kind: RankOrder,
        approximation: Approximation,
        disclosure: Disclosure,
        paged: bool,
        logical_limit: Option<u64>,
    ) -> Result<Self, CompositionRefusal> {
        if !disclosure.clear_fields_only {
            return Err(CompositionRefusal::DisclosureUnsatisfied);
        }
        // Recall-bounded approximate vector reads forbid exact continuation paging.
        if paged && approximation.is_recall_bounded() {
            return Err(CompositionRefusal::ApproximateNotAllowed);
        }
        let continuation = if approximation.is_recall_bounded() {
            Continuation::Forbidden
        } else if paged {
            Continuation::OrderedSeek { binding: CursorBinding::FULL, tie_broken: true }
        } else {
            Continuation::None
        };
        let calibrated = approximation.is_recall_bounded();
        Ok(Self {
            order: Order::Rank { kind, tie_broken: true },
            identity: Identity::FactId,
            multiplicity: Multiplicity::Unique,
            valid_time: ValidTime::Atemporal,
            disclosure,
            dependency: Dependency {
                maintenance: Maintenance::RankedLookahead { calibrated },
                clock_bound: disclosure.expiry_enforced,
                erasure_bound: disclosure.erasure_unit_sensitive,
            },
            approximation,
            continuation,
            bounds: Bounds {
                logical_limit,
                work_charged: true,
                workspace_charged: true,
                reply_byte_split: false,
            },
        })
    }

    /// Properties of a resolved temporal timeline alignment or overlap walk.
    pub const fn temporal_timeline(
        valid_time: ValidTime,
        disclosure: Disclosure,
        logical_limit: Option<u64>,
    ) -> Self {
        let clock_bound = valid_time.requires_clock_invalidation() || disclosure.expiry_enforced;
        Self {
            order: Order::ValidTime { ascending: true },
            identity: Identity::EntitySlice,
            multiplicity: Multiplicity::Unique,
            valid_time,
            disclosure,
            dependency: Dependency::snapshot(clock_bound, disclosure.erasure_unit_sensitive),
            approximation: Approximation::Exact,
            continuation: Continuation::None,
            bounds: Bounds {
                logical_limit,
                work_charged: true,
                workspace_charged: true,
                reply_byte_split: false,
            },
        }
    }

    /// Properties of a native series bucket or resampling reduction.
    pub const fn series_window(disclosure: Disclosure, logical_limit: Option<u64>) -> Self {
        Self {
            order: Order::ValidTime { ascending: true },
            identity: Identity::EntitySlice,
            multiplicity: Multiplicity::Unique,
            valid_time: ValidTime::Interval { closed: true },
            disclosure,
            dependency: Dependency::snapshot(disclosure.expiry_enforced, disclosure.erasure_unit_sensitive),
            approximation: Approximation::Exact,
            continuation: Continuation::None,
            bounds: Bounds {
                logical_limit,
                work_charged: true,
                workspace_charged: true,
                reply_byte_split: false,
            },
        }
    }
}

/// Logic evaluated by a filter predicate (`F13-Q6`).
///
/// Comparisons in relation IR and `TuplePredicate` use 2-valued total order (`null < v`,
/// `null == null`, so `not(null > 1) == true`). Bare nullable boolean columns under
/// `and`/`or`/`not` use 3-valued logic (`not(null) == null`, rejected by filters).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PredicateLogic {
    TwoValuedComparison,
    ThreeValuedBoolean,
}

/// Where a filter is placed relative to a join boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilterPlacement {
    /// Post-join tuple predicate (`matching`) or standalone row filter.
    PostTuple,
    /// Pushed into the right side of a join before matching (`side_filter`).
    PushedIntoRight { join_mode: Mode },
}

/// Compose a filter over an input.
///
/// Refuses [`CompositionRefusal::UnsafePredicatePushdown`] when attempting to push a post-join
/// predicate into the right side of a `Left` or `Anti` join (Law 1), and refuses
/// [`CompositionRefusal::BooleanLogicMismatch`] when 3-valued bare boolean logic targets a
/// 2-valued-only predicate evaluator (`F13-Q6`).
pub fn compose_filter(
    input: &Properties,
    placement: FilterPlacement,
    logic: PredicateLogic,
    evaluator_supports_three_valued: bool,
    clear_tested_fields: bool,
) -> Result<Properties, CompositionRefusal> {
    if !clear_tested_fields {
        return Err(CompositionRefusal::DisclosureUnsatisfied);
    }
    if logic == PredicateLogic::ThreeValuedBoolean && !evaluator_supports_three_valued {
        return Err(CompositionRefusal::BooleanLogicMismatch);
    }
    if let FilterPlacement::PushedIntoRight { join_mode: Mode::Left | Mode::Anti } = placement {
        return Err(CompositionRefusal::UnsafePredicatePushdown);
    }
    input.satisfies(Requirements {
        multiplicity: MultiplicityNeed::Any,
        requires_clear_fields: true,
        ..Requirements::default()
    })?;
    Ok(input.clone())
}

/// Specification of a projection / column rename.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectSpec {
    pub keeps_order_columns: bool,
    pub keeps_identity: bool,
    pub drops_key_columns: bool,
    pub clear_fields: bool,
}

/// Compose a projection or rename over an input.
///
/// Dropping a key column of a [`Multiplicity::CountedBag`] refuses
/// [`CompositionRefusal::MultiplicityCollapse`] unless re-grouped with `SUM(copies)`.
pub fn compose_project(
    input: &Properties,
    spec: &ProjectSpec,
) -> Result<Properties, CompositionRefusal> {
    if !spec.clear_fields {
        return Err(CompositionRefusal::DisclosureUnsatisfied);
    }
    input.satisfies(Requirements::default())?;
    if input.multiplicity == Multiplicity::CountedBag && spec.drops_key_columns {
        return Err(CompositionRefusal::MultiplicityCollapse);
    }
    let order = if spec.keeps_order_columns { input.order.clone() } else { Order::Unordered };
    let identity = if spec.keeps_identity { input.identity } else { Identity::Anonymous };
    let multiplicity = match (input.multiplicity, spec.keeps_identity) {
        (Multiplicity::Unique, false) => Multiplicity::Bag,
        (other, _) => other,
    };
    let continuation = match input.continuation {
        Continuation::OrderedSeek { binding, .. } if !order.is_tie_broken() => {
            Continuation::OrderedSeek { binding, tie_broken: false }
        },
        other => other,
    };
    Ok(Properties {
        order,
        identity,
        multiplicity,
        valid_time: input.valid_time,
        disclosure: input.disclosure,
        dependency: input.dependency,
        approximation: input.approximation,
        continuation,
        bounds: input.bounds,
    })
}

/// Compose a computed scalar column (`extend`) over an input.
pub fn compose_computed(
    input: &Properties,
    clear_referenced_fields: bool,
) -> Result<Properties, CompositionRefusal> {
    if !clear_referenced_fields {
        return Err(CompositionRefusal::DisclosureUnsatisfied);
    }
    input.satisfies(Requirements::default())?;
    Ok(input.clone())
}

/// Specification of a relational equality join step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JoinSpec {
    pub mode: Mode,
    /// True iff the right join key is unique (at most one partner per left tuple).
    pub right_unique: bool,
    /// True iff the join streams pairs directly (binary equijoin page) rather than folding a chain.
    pub streaming: bool,
    /// True iff join key columns are clear on both sides.
    pub clear_keys: bool,
    /// True iff the operator explicitly multiplies weights for [`Multiplicity::CountedBag`].
    pub weight_aware: bool,
    /// Whether pending erasures forbid continuation on this join.
    pub pending_erasure: bool,
    pub logical_limit: Option<u64>,
}

/// Compose a join of `left` and `right`.
pub fn compose_join(
    left: &Properties,
    right: &Properties,
    spec: JoinSpec,
) -> Result<Properties, CompositionRefusal> {
    if !spec.clear_keys {
        return Err(CompositionRefusal::DisclosureUnsatisfied);
    }
    let mult_need = if spec.weight_aware {
        MultiplicityNeed::WeightAware
    } else {
        MultiplicityNeed::UnweightedOnly
    };
    let req = Requirements { multiplicity: mult_need, requires_clear_fields: true, ..Requirements::default() };
    left.satisfies(req)?;
    right.satisfies(req)?;

    let valid_time = match (left.valid_time, right.valid_time) {
        (ValidTime::MovingPresent, _) | (_, ValidTime::MovingPresent) => ValidTime::MovingPresent,
        (ValidTime::Interval { closed: a }, ValidTime::Interval { closed: b }) => {
            ValidTime::Interval { closed: a && b }
        },
        (ValidTime::Interval { closed }, _) | (_, ValidTime::Interval { closed }) => {
            ValidTime::Interval { closed }
        },
        (ValidTime::FixedInstant, _) | (_, ValidTime::FixedInstant) => ValidTime::FixedInstant,
        (ValidTime::Atemporal, ValidTime::Atemporal) => ValidTime::Atemporal,
    };

    let disclosure = left.disclosure.join(right.disclosure);
    let mut dependency = left.dependency.join(right.dependency);
    dependency.clock_bound |= valid_time.requires_clock_invalidation() || disclosure.expiry_enforced;
    dependency.erasure_bound |= disclosure.erasure_unit_sensitive;

    let approximation = left.approximation.join(right.approximation);

    let order = if spec.streaming {
        Order::LeftMajorRightIndex
    } else {
        Order::Unordered
    };

    let identity = match spec.mode {
        Mode::Semi | Mode::Anti => left.identity,
        Mode::Inner | Mode::Left => {
            if spec.streaming && left.identity.is_stable() && right.identity.is_stable() {
                Identity::Pair
            } else {
                Identity::Anonymous
            }
        },
    };

    let multiplicity = match (spec.mode, left.multiplicity, right.multiplicity, spec.right_unique) {
        (Mode::Semi | Mode::Anti, m, _, _) => m,
        (Mode::Inner | Mode::Left, Multiplicity::CountedBag, _, _)
        | (Mode::Inner | Mode::Left, _, Multiplicity::CountedBag, _) => Multiplicity::CountedBag,
        (Mode::Inner | Mode::Left, m, Multiplicity::AtMostOne | Multiplicity::Unique, true) => m,
        (Mode::Inner | Mode::Left, _, _, _) => Multiplicity::Bag,
    };

    let continuation = if approximation.is_recall_bounded() || spec.pending_erasure {
        Continuation::Forbidden
    } else if spec.streaming {
        Continuation::OrderedSeek { binding: CursorBinding::FULL, tie_broken: true }
    } else {
        Continuation::RecomputesPerPage { binding: CursorBinding::FULL }
    };

    let bounds = left.bounds.join(right.bounds, spec.logical_limit);

    Ok(Properties {
        order,
        identity,
        multiplicity,
        valid_time,
        disclosure,
        dependency,
        approximation,
        continuation,
        bounds,
    })
}

/// Guard checking whether a downstream reference to right-side columns is allowed after `mode`.
pub const fn check_right_columns_available(mode: Mode) -> Result<(), CompositionRefusal> {
    match mode {
        Mode::Inner | Mode::Left => Ok(()),
        Mode::Semi | Mode::Anti => Err(CompositionRefusal::RightColumnsUnavailable),
    }
}

/// Specification of a group / aggregate operator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupSpec {
    pub by: Vec<String>,
    pub clear_fields: bool,
    /// True iff the operator weights `COUNT(*)` / `SUM` by `copies` when given [`Multiplicity::CountedBag`].
    pub weight_aware: bool,
    pub pending_erasure: bool,
    pub logical_limit: Option<u64>,
    pub continuation: Continuation,
}

/// Compose a group / aggregate over an input.
pub fn compose_group(
    input: &Properties,
    spec: GroupSpec,
) -> Result<Properties, CompositionRefusal> {
    if !spec.clear_fields {
        return Err(CompositionRefusal::DisclosureUnsatisfied);
    }
    input.satisfies(Requirements {
        multiplicity: if spec.weight_aware {
            MultiplicityNeed::WeightAware
        } else {
            MultiplicityNeed::UnweightedOnly
        },
        requires_exact: true,
        requires_clear_fields: true,
        ..Requirements::default()
    })?;
    let terms = spec
        .by
        .iter()
        .map(|column| OrderTerm { column: column.clone(), descending: false, nulls_last: true })
        .collect();
    let multiplicity = if spec.by.is_empty() {
        Multiplicity::AtMostOne
    } else {
        Multiplicity::Unique
    };
    let continuation = if spec.pending_erasure {
        Continuation::Forbidden
    } else {
        spec.continuation
    };
    let mut dependency = input.dependency;
    dependency.clock_bound |= input.valid_time.requires_clock_invalidation() || input.disclosure.expiry_enforced;
    dependency.erasure_bound |= input.disclosure.erasure_unit_sensitive;
    Ok(Properties {
        order: Order::GroupKey { terms, key_tie_broken: true },
        identity: Identity::GroupKey,
        multiplicity,
        valid_time: input.valid_time,
        disclosure: input.disclosure,
        dependency,
        approximation: input.approximation,
        continuation,
        bounds: Bounds {
            logical_limit: spec.logical_limit,
            work_charged: true,
            workspace_charged: true,
            reply_byte_split: !spec.pending_erasure && !matches!(continuation, Continuation::Forbidden),
        },
    })
}

/// Encode an ungrouped relation as distinct output tuples paired with a `copies` count.
///
/// Always delivers [`Multiplicity::CountedBag`] so downstream operators cannot confuse it with
/// [`Multiplicity::Unique`].
pub fn compose_counted_bag(
    input: &Properties,
    output_columns: Vec<String>,
    clear_fields: bool,
    pending_erasure: bool,
    logical_limit: Option<u64>,
    continuation: Continuation,
) -> Result<Properties, CompositionRefusal> {
    let mut grouped = compose_group(
        input,
        GroupSpec {
            by: output_columns,
            clear_fields,
            weight_aware: true,
            pending_erasure,
            logical_limit,
            continuation,
        },
    )?;
    grouped.identity = Identity::Anonymous;
    grouped.multiplicity = Multiplicity::CountedBag;
    Ok(grouped)
}

/// Materialize each `(row, copies)` of a [`Multiplicity::CountedBag`] into `copies` rows.
pub fn compose_expand_copies(
    input: &Properties,
    logical_limit: Option<u64>,
) -> Result<Properties, CompositionRefusal> {
    if input.multiplicity != Multiplicity::CountedBag {
        return Err(CompositionRefusal::MultiplicityCollapse);
    }
    Ok(Properties {
        multiplicity: Multiplicity::Bag,
        identity: Identity::Anonymous,
        bounds: Bounds {
            logical_limit: logical_limit.or(input.bounds.logical_limit),
            ..input.bounds
        },
        ..input.clone()
    })
}

/// Specification of a partitioned window (`deduplicate` or competition `rank`)
/// over a weight-aware relational input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WindowAlgebraSpec {
    /// True for keyed `deduplicate` (emits exactly 1 canonical representative per
    /// non-empty partition); false for competition `rank` (`ties: complete_row`).
    pub is_deduplicate: bool,
    /// True when the window has one or more partition expressions; false for a
    /// single global partition.
    pub partitioned: bool,
    /// True when `Rank` emits distinct complete rows paired with an explicit `copies`
    /// multiplicity column (`Multiplicity::CountedBag`).
    pub counted_output: bool,
    /// True when base index order matches the leading partition expression so
    /// partitions stream via stateless ordered seeks.
    pub streaming_index: bool,
    pub paged: bool,
    pub clear_fields: bool,
    pub pending_erasure: bool,
    pub logical_limit: Option<u64>,
}

/// Compose a partitioned window (`deduplicate` or competition `rank`) over an input.
///
/// Enforces exactness and clear-field disclosure, preserves or collapses multiplicity
/// truthfully (`Unique` for `deduplicate`, `CountedBag` or `Bag` for `rank`), forbids
/// incremental delta maintenance (`Maintenance::SnapshotOnly`), and reports honest
/// pagination (`OrderedSeek` only for streaming index walks; `RecomputesPerPage` for
/// bounded materialized/top-k folds; `Forbidden` under pending erasure).
pub fn compose_window(
    input: &Properties,
    spec: WindowAlgebraSpec,
) -> Result<Properties, CompositionRefusal> {
    if !spec.clear_fields {
        return Err(CompositionRefusal::DisclosureUnsatisfied);
    }
    input.satisfies(Requirements {
        multiplicity: MultiplicityNeed::WeightAware,
        requires_exact: true,
        requires_clear_fields: true,
        ..Requirements::default()
    })?;
    let multiplicity = if spec.is_deduplicate {
        if spec.partitioned {
            Multiplicity::Unique
        } else {
            Multiplicity::AtMostOne
        }
    } else if spec.counted_output {
        Multiplicity::CountedBag
    } else {
        match input.multiplicity {
            Multiplicity::AtMostOne => Multiplicity::AtMostOne,
            Multiplicity::Unique => Multiplicity::Unique,
            Multiplicity::Bag | Multiplicity::CountedBag => Multiplicity::Bag,
        }
    };
    let continuation = if !spec.paged {
        Continuation::None
    } else if spec.pending_erasure {
        Continuation::Forbidden
    } else if spec.streaming_index {
        Continuation::OrderedSeek { binding: CursorBinding::FULL, tie_broken: true }
    } else {
        Continuation::RecomputesPerPage { binding: CursorBinding::FULL }
    };
    let mut dependency = Dependency::snapshot(
        input.dependency.clock_bound
            || input.valid_time.requires_clock_invalidation()
            || input.disclosure.expiry_enforced,
        input.dependency.erasure_bound || input.disclosure.erasure_unit_sensitive,
    );
    dependency.maintenance = Maintenance::SnapshotOnly;
    Ok(Properties {
        order: Order::GroupKey { terms: Vec::new(), key_tie_broken: true },
        identity: Identity::Anonymous,
        multiplicity,
        valid_time: input.valid_time,
        disclosure: input.disclosure,
        dependency,
        approximation: input.approximation,
        continuation,
        bounds: Bounds {
            logical_limit: spec.logical_limit,
            work_charged: true,
            workspace_charged: true,
            reply_byte_split: !spec.pending_erasure && !matches!(continuation, Continuation::Forbidden),
        },
    })
}

/// Specification of an ordering and optional top-`n` limit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderLimitSpec {
    pub terms: Vec<OrderTerm>,
    pub tie_broken: bool,
    pub clear_order_fields: bool,
    pub limit: Option<u64>,
    pub paged: bool,
}

/// Approximation tolerance explicitly requested by the caller or logical plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestedApproximation {
    /// Caller requires exact evaluation (`exact: true`, `recall >= 1.0`, or non-approximate family).
    ExactOnly,
    /// Caller permits recall-bounded approximate ranking (`exact: false` without `recall >= 1.0`).
    RecallBoundedAllowed,
    /// Caller requested an unpaged depth-bounded ranking window (exact within top-`k` depth).
    DepthBounded,
}

impl RequestedApproximation {
    /// Canonical exact-vs-approximate classification for vector ranking inputs.
    /// Unifies `exact || recall >= 1.0` across kernel algebra, host ranked watch classification,
    /// and RTDB planning.
    pub fn for_vector(exact: bool, recall: Option<f64>) -> Self {
        if exact || recall.is_some_and(|target| target >= 1.0) {
            Self::ExactOnly
        } else {
            Self::RecallBoundedAllowed
        }
    }

    pub const fn allows_approximate(self) -> bool {
        matches!(self, Self::RecallBoundedAllowed)
    }
}

/// Logical intent requested by the caller before physical or disclosure eligibility is applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestedProperties {
    pub multiplicity: Multiplicity,
    pub valid_time: ValidTime,
    pub approximation: RequestedApproximation,
    pub paged: bool,
    pub ordered: bool,
    pub logical_limit: Option<u64>,
}

/// Typed reason why a fast path (`RetainedPages`, `MaintainedAnswers`, `OrderedSeek`,
/// `MaintainedSpatialTopK`) is algebraically ineligible or failed live admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FastPathRefusal {
    NotExact,
    DisclosureRestricted,
    PerRowAdmitted,
    ErasureUnitSensitive,
    ExpiryEnforced,
    ClockBound,
    TemporalAxisNotAtemporal,
    ContinuationForbidden,
    OrderNotTieBroken,
    UnsupportedRankOrder,
    /// Admitted plan carries no bound maintained scope (`bind_maintained_scope` not run).
    ScopeUnbound,
    /// Evidence scope (read digest, cut, or authority/epoch digest) disagrees with admitted plan or view witness.
    ScopeMismatch,
    /// Cut, live head, or view structural epochs disagree or are uninitialized.
    EpochDrifted,
    /// View cut coverage window (`basis..=valid_through`, `last_change`) does not cover `cut_pos`.
    CutUncovered,
    /// RG-964 standing window or standing deadline has lapsed.
    StandingLapsed,
    /// View valid-time mode disagrees with the admitted read's valid-time mode.
    ValidModeMismatch,
    /// Covering predicates returned by the view are incomplete.
    IncompleteCoverage,
}

impl FastPathRefusal {
    pub const fn into_composition_refusal(self) -> CompositionRefusal {
        match self {
            Self::NotExact => CompositionRefusal::ApproximateNotAllowed,
            Self::DisclosureRestricted
            | Self::PerRowAdmitted
            | Self::UnsupportedRankOrder
            | Self::ScopeUnbound
            | Self::ScopeMismatch
            | Self::EpochDrifted
            | Self::CutUncovered
            | Self::StandingLapsed
            | Self::IncompleteCoverage => CompositionRefusal::DisclosureUnsatisfied,
            Self::ErasureUnitSensitive | Self::ContinuationForbidden => {
                CompositionRefusal::ErasureUnitUnsafe
            },
            Self::ExpiryEnforced
            | Self::ClockBound
            | Self::TemporalAxisNotAtemporal
            | Self::ValidModeMismatch => CompositionRefusal::MovingPresentNotAllowed,
            Self::OrderNotTieBroken => CompositionRefusal::OrderNotTieBroken,
        }
    }
}

/// Which maintained answer class live admission evidence licenses.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MaintainedKind {
    /// Plain public atemporal relational delta view (`can_use_maintained_answers`).
    PlainDelta,
    /// Governed relational delta view over protected, erasable, expiring,
    /// or point valid-time tables (`check_governed_maintained_structure`).
    GovernedDelta,
    /// Bounded ranked top-k maintained view (`can_use_ranked_top_k_maintenance`).
    RankedTopK,
}

/// Pure structural database obligations derived from [`Properties`] for
/// maintained view eligibility. Carries zero live authorization approval and
/// never licenses delivery on its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GovernedMaintenanceObligations {
    /// True iff any participating table requires governed maintenance beyond
    /// plain public atemporal tables (per-row admitted, erasable, expiring, or
    /// point valid-time).
    pub requires_governed_evidence: bool,
    /// True iff F12-2 unit exclusion (`unit_free`) must be proven live.
    pub requires_unit_exclusion: bool,
    /// True iff RG-129 expiry or `MovingPresent` clock boundaries must be proven live.
    pub requires_time_boundary: bool,
    /// True iff point valid-time mode (`FixedInstant` / `MovingPresent`) must match live.
    pub requires_valid_time_mode: bool,
}

/// Opaque cryptographic binding of one admitted read execution scope:
/// canonical read identity, cut position, and host-computed authorization/epoch
/// digest covering reader, commit, world, purpose, grants, clearances, active
/// program, structural epochs, admitted places, erasure dependency, and
/// valid-time mode.
///
/// RTDB treats these digests opaquely (no shadow authority model in RTDB) and
/// enforces exact equality across admitted plan, live lookup check, host view
/// witness, and delivery realization so validated evidence cannot be reused
/// for another read, cut, authority, or epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct MaintainedScopeBinding {
    read_digest: [u8; 32],
    cut_pos: u64,
    authority_epoch_digest: [u8; 32],
}

impl MaintainedScopeBinding {
    /// Construct a scope binding, refusing uninitialized all-zero digests.
    pub fn new(
        read_digest: [u8; 32],
        cut_pos: u64,
        authority_epoch_digest: [u8; 32],
    ) -> Result<Self, FastPathRefusal> {
        if read_digest == [0u8; 32] || authority_epoch_digest == [0u8; 32] {
            return Err(FastPathRefusal::ScopeUnbound);
        }
        Ok(Self { read_digest, cut_pos, authority_epoch_digest })
    }

    pub const fn read_digest(&self) -> [u8; 32] {
        self.read_digest
    }

    pub const fn cut_pos(&self) -> u64 {
        self.cut_pos
    }

    pub const fn authority_epoch_digest(&self) -> [u8; 32] {
        self.authority_epoch_digest
    }
}

/// Live database-invariant check inputs supplied at actual maintained lookup.
///
/// Carries no `Default` and no all-true constant; every invariant (scope
/// equality, 3-way structural epoch equality, cut coverage, monotonic clock &
/// temporal floor/ceiling bounds, RG-964 standing window & deadline, F12-2
/// unit exclusion, valid-time mode, and covering predicate completeness) is
/// verified by [`AdmittedPlan::validate_maintained_admission`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MaintainedLiveCheck {
    pub kind: MaintainedKind,
    /// Scope binding computed from the live admitted read attempt (includes `cut_pos`).
    pub expected_scope: MaintainedScopeBinding,
    /// Read identity observed directly on the candidate view (no request cut echoed).
    pub view_read_digest: [u8; 32],
    /// Authority/labels/world/program/places/custody/temporal/epochs digest recomputed
    /// strictly from the candidate view's own stored metadata (no request cut echoed).
    pub view_authority_epoch_digest: [u8; 32],
    /// Digest of structural epochs observed at the frame's cut.
    pub cut_epochs_digest: [u8; 32],
    /// Digest of live Store head structural epochs re-verified at lookup/delivery.
    pub live_head_epochs_digest: [u8; 32],
    /// Digest of structural epochs captured when the candidate view was seeded.
    pub view_epochs_digest: [u8; 32],
    pub cut_pos: u64,
    pub view_basis_pos: u64,
    pub view_valid_through_pos: u64,
    pub view_last_change_pos: Option<u64>,
    pub present_micros: i64,
    pub view_created_clock_micros: i64,
    pub view_valid_from_floor_micros: Option<i64>,
    pub view_time_boundary_micros: Option<i64>,
    pub standing_until_micros: Option<i64>,
    pub requires_standing_window: bool,
    pub frame_age_micros: u64,
    pub view_age_micros: u64,
    pub standing_window_micros: u64,
    pub pending_erasure: bool,
    pub frame_has_erasure_units: bool,
    pub view_unit_free: bool,
    pub custody_matched: bool,
    pub valid_mode_matched: bool,
    pub covering_predicates_complete: bool,
}

/// Validated, scope-bound admission evidence licensing delivery of one
/// maintained answer hit.
///
/// Private fields with no `Default` and no static all-true constructor;
/// constructible only through [`AdmittedPlan::validate_maintained_admission`]
/// and re-checked against [`AdmittedPlan::maintained_scope`] at
/// [`DeliveredProperties::realize`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct MaintainedAdmissionEvidence {
    kind: MaintainedKind,
    scope: MaintainedScopeBinding,
    epochs_digest: [u8; 32],
    present_micros: i64,
    valid_until_micros: Option<i64>,
}

impl MaintainedAdmissionEvidence {
    pub const fn kind(&self) -> MaintainedKind {
        self.kind
    }

    pub const fn scope(&self) -> MaintainedScopeBinding {
        self.scope
    }

    pub const fn epochs_digest(&self) -> [u8; 32] {
        self.epochs_digest
    }

    pub const fn present_micros(&self) -> i64 {
        self.present_micros
    }

    pub const fn valid_until_micros(&self) -> Option<i64> {
        self.valid_until_micros
    }

    /// Project this validated evidence into the matching [`ExecutionSource`] variant.
    pub const fn execution_source(self) -> ExecutionSource {
        match self.kind {
            MaintainedKind::PlainDelta => ExecutionSource::MaintainedDeltaHit(self),
            MaintainedKind::GovernedDelta => ExecutionSource::MaintainedGovernedDeltaHit(self),
            MaintainedKind::RankedTopK => ExecutionSource::MaintainedRankedHit(self),
        }
    }

    /// Whether this evidence legally licenses `GroupStrategy::MaintainedDelta`
    /// over `props` in [`crate::planning::plan_group`].
    pub fn satisfies_group_properties(&self, props: &Properties) -> bool {
        match self.kind {
            MaintainedKind::PlainDelta => props.can_use_maintained_answers().is_ok(),
            MaintainedKind::GovernedDelta => props.check_governed_maintained_structure().is_ok(),
            MaintainedKind::RankedTopK => false,
        }
    }
}

/// Proof-carrying token constructed only after full algebraic admission succeeds.
///
/// Fast paths (`MaintainedAnswers`, `RetainedPages`, `OrderedSeek`) take `&AdmittedPlan` so
/// serving without prior authoritative RTDB algebra admission is unrepresentable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdmittedPlan {
    requested: RequestedProperties,
    eligible: Properties,
    maintained_scope: Option<MaintainedScopeBinding>,
}

impl AdmittedPlan {
    /// Admit `eligible` properties against caller `requested` intent, refusing any
    /// contradiction (such as recall-bounded eligibility when exact-only was requested,
    /// unclear fields, or paging an approximate ranking).
    pub fn admit(
        requested: RequestedProperties,
        eligible: Properties,
    ) -> Result<Self, CompositionRefusal> {
        if !eligible.disclosure.clear_fields_only {
            return Err(CompositionRefusal::DisclosureUnsatisfied);
        }
        if !requested.approximation.allows_approximate() && eligible.approximation.is_recall_bounded() {
            return Err(CompositionRefusal::ApproximateNotAllowed);
        }
        if requested.paged && eligible.approximation.is_recall_bounded() {
            return Err(CompositionRefusal::ApproximateNotAllowed);
        }
        Ok(Self { requested, eligible, maintained_scope: None })
    }

    /// Bind this admitted plan to one concrete maintained read execution scope
    /// (`read_digest`, `cut_pos`, and host `authority_epoch_digest`).
    pub const fn bind_maintained_scope(mut self, scope: MaintainedScopeBinding) -> Self {
        self.maintained_scope = Some(scope);
        self
    }

    pub const fn maintained_scope(&self) -> Option<MaintainedScopeBinding> {
        self.maintained_scope
    }

    pub const fn requested(&self) -> &RequestedProperties {
        &self.requested
    }

    pub const fn eligible(&self) -> &Properties {
        &self.eligible
    }

    /// Refine eligible properties after an additional admitted composition stage (such as
    /// `group_page_properties`) while preserving the original requested intent and bound scope.
    pub fn refine_eligible(self, eligible: Properties) -> Result<Self, CompositionRefusal> {
        let mut refined = Self::admit(self.requested, eligible)?;
        refined.maintained_scope = self.maintained_scope;
        Ok(refined)
    }

    pub const fn can_use_retained_pages(&self) -> Result<(), FastPathRefusal> {
        self.eligible.can_use_retained_pages()
    }

    pub const fn can_use_maintained_answers(&self) -> Result<(), FastPathRefusal> {
        self.eligible.can_use_maintained_answers()
    }

    pub const fn check_governed_maintained_structure(
        &self,
    ) -> Result<GovernedMaintenanceObligations, FastPathRefusal> {
        self.eligible.check_governed_maintained_structure()
    }

    pub const fn can_use_ordered_seek(&self) -> Result<(), FastPathRefusal> {
        self.eligible.can_use_ordered_seek()
    }

    pub const fn can_use_ranked_top_k_maintenance(&self) -> Result<(), FastPathRefusal> {
        self.eligible.can_use_ranked_top_k_maintenance()
    }

    /// Validate live maintained lookup invariants against this admitted plan
    /// and its bound scope, producing scope-bound [`MaintainedAdmissionEvidence`]
    /// only when every algebraic, scope, 3-way epoch, cut-coverage, erasure,
    /// standing, valid-time, and monotonic-clock invariant holds.
    pub fn validate_maintained_admission(
        &self,
        check: &MaintainedLiveCheck,
    ) -> Result<MaintainedAdmissionEvidence, FastPathRefusal> {
        let obligations = match check.kind {
            MaintainedKind::PlainDelta => {
                self.can_use_maintained_answers()?;
                GovernedMaintenanceObligations {
                    requires_governed_evidence: false,
                    requires_unit_exclusion: false,
                    requires_time_boundary: false,
                    requires_valid_time_mode: false,
                }
            },
            MaintainedKind::GovernedDelta => self.check_governed_maintained_structure()?,
            MaintainedKind::RankedTopK => {
                self.can_use_ranked_top_k_maintenance()?;
                GovernedMaintenanceObligations {
                    requires_governed_evidence: false,
                    requires_unit_exclusion: false,
                    requires_time_boundary: false,
                    requires_valid_time_mode: false,
                }
            },
        };

        let Some(plan_scope) = self.maintained_scope else {
            return Err(FastPathRefusal::ScopeUnbound);
        };
        if plan_scope != check.expected_scope
            || check.view_read_digest != plan_scope.read_digest
            || check.view_authority_epoch_digest != plan_scope.authority_epoch_digest
            || check.cut_pos != plan_scope.cut_pos
        {
            return Err(FastPathRefusal::ScopeMismatch);
        }

        if check.cut_epochs_digest == [0u8; 32]
            || check.live_head_epochs_digest == [0u8; 32]
            || check.view_epochs_digest == [0u8; 32]
            || check.cut_epochs_digest != check.live_head_epochs_digest
            || check.cut_epochs_digest != check.view_epochs_digest
        {
            return Err(FastPathRefusal::EpochDrifted);
        }

        if check.view_basis_pos > check.cut_pos
            || check.view_valid_through_pos < check.cut_pos
            || check.view_last_change_pos.is_some_and(|at| at > check.cut_pos)
        {
            return Err(FastPathRefusal::CutUncovered);
        }

        if check.pending_erasure {
            return Err(FastPathRefusal::ContinuationForbidden);
        }
        if check.frame_has_erasure_units || !check.view_unit_free || !check.custody_matched {
            return Err(FastPathRefusal::ErasureUnitSensitive);
        }

        if !check.valid_mode_matched {
            return Err(FastPathRefusal::ValidModeMismatch);
        }
        if !check.covering_predicates_complete {
            return Err(FastPathRefusal::IncompleteCoverage);
        }

        if check.standing_until_micros.is_some_and(|until| check.present_micros >= until) {
            return Err(FastPathRefusal::StandingLapsed);
        }
        if check.requires_standing_window
            && (check.standing_window_micros == 0
                || check.frame_age_micros >= check.standing_window_micros
                || check.view_age_micros >= check.standing_window_micros)
        {
            return Err(FastPathRefusal::StandingLapsed);
        }

        if check.present_micros < check.view_created_clock_micros {
            return Err(FastPathRefusal::ClockBound);
        }
        if check.view_valid_from_floor_micros.is_some_and(|floor| check.present_micros < floor) {
            return Err(FastPathRefusal::ClockBound);
        }
        if check
            .view_time_boundary_micros
            .is_some_and(|boundary| check.present_micros >= boundary)
        {
            return Err(FastPathRefusal::ClockBound);
        }
        if obligations.requires_time_boundary && check.view_valid_from_floor_micros.is_none() {
            return Err(FastPathRefusal::ClockBound);
        }

        let valid_until_micros = match (check.view_time_boundary_micros, check.standing_until_micros)
        {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) | (None, Some(a)) => Some(a),
            (None, None) => None,
        };

        Ok(MaintainedAdmissionEvidence {
            kind: check.kind,
            scope: plan_scope,
            epochs_digest: check.live_head_epochs_digest,
            present_micros: check.present_micros,
            valid_until_micros,
        })
    }
}

/// Closed, disclosure-safe reason why execution fell back from an eligible fast path or router.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FallbackReason {
    CacheMiss,
    NotSeeded,
    Evicted,
    Expired,
    EpochChanged,
    ClockInvalidated,
    ErasureInvalidated,
    NoActiveRouter,
    ReaderLabels,
    LookaheadExhausted,
    Rebaselined,
    CorpusStatsDrifted,
    IndexVersionChanged,
    RouterCalibrated,
    FusedRankShift,
    PartnerMutation,
    GovernanceExcluded,
    ShapeIneligible,
    StagedWrites,
    BudgetExceeded,
    CrossProcess,
    WitnessUnavailable,
}

impl FallbackReason {
    pub const fn from_exact_fallback(reason: ExactFallback) -> Self {
        match reason {
            ExactFallback::ReaderLabels => Self::ReaderLabels,
            ExactFallback::NoActiveRouter => Self::NoActiveRouter,
        }
    }

    /// True iff this reason depends solely on declared schema, query shape, or
    /// frame policy — never on underlying row statistics, cache residency, or
    /// cross-reader runtime state.
    pub const fn is_policy_only(self) -> bool {
        matches!(
            self,
            Self::StagedWrites
                | Self::GovernanceExcluded
                | Self::ShapeIneligible
                | Self::ReaderLabels
        )
    }

    /// Canonical closed snake_case wire code aligned with `bijection-query-explanation/v1`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CacheMiss => "cache_miss",
            Self::NotSeeded => "not_seeded",
            Self::Evicted => "evicted",
            Self::Expired => "expired",
            Self::EpochChanged => "epoch_changed",
            Self::ClockInvalidated => "clock_invalidated",
            Self::ErasureInvalidated => "erasure_invalidated",
            Self::NoActiveRouter => "no_active_router",
            Self::ReaderLabels => "reader_labels",
            Self::LookaheadExhausted => "lookahead_exhausted",
            Self::Rebaselined => "rebaselined",
            Self::CorpusStatsDrifted => "corpus_stats_drifted",
            Self::IndexVersionChanged => "index_version_changed",
            Self::RouterCalibrated => "router_calibrated",
            Self::FusedRankShift => "fused_rank_shift",
            Self::PartnerMutation => "partner_mutation",
            Self::GovernanceExcluded => "governance_excluded",
            Self::ShapeIneligible => "shape_ineligible",
            Self::StagedWrites => "staged_writes",
            Self::BudgetExceeded => "budget_exceeded",
            Self::CrossProcess => "cross_process",
            Self::WitnessUnavailable => "witness_unavailable",
        }
    }
}

/// Which fast path or router execution attempted before serving or falling back.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AttemptedFastPath {
    #[default]
    None,
    MaintainedDelta,
    MaintainedRanked,
    RetainedPages,
    OrderedSeek,
    ApproximateRouter,
}

impl AttemptedFastPath {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::MaintainedDelta => "maintained_delta",
            Self::MaintainedRanked => "maintained_ranked",
            Self::RetainedPages => "retained_pages",
            Self::OrderedSeek => "ordered_seek",
            Self::ApproximateRouter => "approximate_router",
        }
    }
}

/// Actual runtime source that produced an answer page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionSource {
    Fresh,
    MaintainedDeltaHit(MaintainedAdmissionEvidence),
    MaintainedGovernedDeltaHit(MaintainedAdmissionEvidence),
    MaintainedRankedHit(MaintainedAdmissionEvidence),
    RetainedPageHit,
    OrderedSeekPage,
    RecomputedAfterMiss { reason: FallbackReason },
    Rebaselined { reason: FallbackReason },
    Restarted { reason: FallbackReason },
    SilenceCertified,
}

impl ExecutionSource {
    /// Canonical closed wire token aligned with `bijection-query-explanation/v1`.
    pub const fn wire_str(&self) -> &'static str {
        match self {
            Self::Fresh => "fresh",
            Self::MaintainedDeltaHit(_) | Self::MaintainedGovernedDeltaHit(_) => "maintained_delta",
            Self::MaintainedRankedHit(_) => "maintained_ranked",
            Self::RetainedPageHit => "retained_hit",
            Self::OrderedSeekPage => "resumable_seek",
            Self::RecomputedAfterMiss { .. } => "recomputed",
            Self::Rebaselined { .. } => "rebaselined",
            Self::Restarted { .. } => "restarted",
            Self::SilenceCertified => "silence_certified",
        }
    }

    pub const fn fallback_reason(&self) -> Option<FallbackReason> {
        match self {
            Self::RecomputedAfterMiss { reason }
            | Self::Rebaselined { reason }
            | Self::Restarted { reason } => Some(*reason),
            Self::Fresh
            | Self::MaintainedDeltaHit(_)
            | Self::MaintainedGovernedDeltaHit(_)
            | Self::MaintainedRankedHit(_)
            | Self::RetainedPageHit
            | Self::OrderedSeekPage
            | Self::SilenceCertified => None,
        }
    }
}

/// Actual watch/view maintenance achieved during execution (distinct from static eligibility).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AchievedMaintenance {
    NotMaintained,
    MaintainedDeltaHit,
    MaintainedRankedHit,
    SilenceCertified,
    WakeOnlyCertified,
    Rebaselined { reason: FallbackReason },
    RecomputedFallback { reason: FallbackReason },
}

impl AchievedMaintenance {
    /// Canonical closed wire token aligned with `bijection-query-explanation/v1`.
    pub const fn wire_str(&self) -> &'static str {
        match self {
            Self::NotMaintained => "not_maintained",
            Self::MaintainedDeltaHit => "maintained_delta",
            Self::MaintainedRankedHit => "maintained_ranked",
            Self::SilenceCertified => "silence_certified",
            Self::WakeOnlyCertified => "wake_only",
            Self::Rebaselined { .. } => "rebaselined",
            Self::RecomputedFallback { .. } => "recomputed",
        }
    }

    pub const fn is_direct_hit(&self) -> bool {
        matches!(self, Self::MaintainedDeltaHit | Self::MaintainedRankedHit)
    }

    pub const fn fallback_reason(&self) -> Option<FallbackReason> {
        match self {
            Self::Rebaselined { reason } | Self::RecomputedFallback { reason } => Some(*reason),
            Self::NotMaintained
            | Self::MaintainedDeltaHit
            | Self::MaintainedRankedHit
            | Self::SilenceCertified
            | Self::WakeOnlyCertified => None,
        }
    }
}

/// Runtime execution facts observed when serving an admitted plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExecutionOutcome {
    pub source: ExecutionSource,
    pub approximation: Approximation,
    pub continuation: Continuation,
    pub maintenance: AchievedMaintenance,
    pub complete: bool,
    pub truncated: bool,
}

/// Final delivered properties separating requested intent, eligible properties, attempted fast path,
/// and actual runtime execution outcomes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeliveredProperties {
    pub requested: RequestedProperties,
    pub eligible: Properties,
    pub attempted: AttemptedFastPath,
    pub actual_approximation: Approximation,
    pub actual_continuation: Continuation,
    pub execution_source: ExecutionSource,
    pub achieved_maintenance: AchievedMaintenance,
    pub complete: bool,
    pub truncated: bool,
}

impl DeliveredProperties {
    /// Realize runtime `outcome` against an [`AdmittedPlan`], refusing any execution that
    /// violates admitted exactness, continuation, fast-path, or delivery-consistency invariants.
    pub fn realize(
        admitted: &AdmittedPlan,
        outcome: ExecutionOutcome,
    ) -> Result<Self, CompositionRefusal> {
        Self::realize_with_attempt(admitted, outcome, AttemptedFastPath::None)
    }

    /// Realize runtime `outcome` together with which fast path execution attempted before
    /// serving or falling back, enforcing all algebraic admission and delivery-consistency checks.
    pub fn realize_with_attempt(
        admitted: &AdmittedPlan,
        outcome: ExecutionOutcome,
        attempted: AttemptedFastPath,
    ) -> Result<Self, CompositionRefusal> {
        if !admitted.requested.approximation.allows_approximate()
            && outcome.approximation.is_recall_bounded()
        {
            return Err(CompositionRefusal::ApproximateNotAllowed);
        }
        if outcome.approximation.is_recall_bounded()
            && !matches!(outcome.continuation, Continuation::None | Continuation::Forbidden)
        {
            return Err(CompositionRefusal::ApproximateNotAllowed);
        }
        if matches!(admitted.eligible.continuation, Continuation::Forbidden)
            && !matches!(outcome.continuation, Continuation::None | Continuation::Forbidden)
        {
            return Err(CompositionRefusal::ErasureUnitUnsafe);
        }
        match outcome.source {
            ExecutionSource::RetainedPageHit => {
                admitted
                    .can_use_retained_pages()
                    .map_err(FastPathRefusal::into_composition_refusal)?;
            },
            ExecutionSource::MaintainedDeltaHit(evidence) => {
                admitted
                    .can_use_maintained_answers()
                    .map_err(FastPathRefusal::into_composition_refusal)?;
                if evidence.kind() != MaintainedKind::PlainDelta {
                    return Err(FastPathRefusal::ScopeMismatch.into_composition_refusal());
                }
                match admitted.maintained_scope() {
                    Some(scope) if scope == evidence.scope() => {},
                    Some(_) => return Err(FastPathRefusal::ScopeMismatch.into_composition_refusal()),
                    None => return Err(FastPathRefusal::ScopeUnbound.into_composition_refusal()),
                }
            },
            ExecutionSource::MaintainedGovernedDeltaHit(evidence) => {
                admitted
                    .check_governed_maintained_structure()
                    .map_err(FastPathRefusal::into_composition_refusal)?;
                if evidence.kind() != MaintainedKind::GovernedDelta {
                    return Err(FastPathRefusal::ScopeMismatch.into_composition_refusal());
                }
                match admitted.maintained_scope() {
                    Some(scope) if scope == evidence.scope() => {},
                    Some(_) => return Err(FastPathRefusal::ScopeMismatch.into_composition_refusal()),
                    None => return Err(FastPathRefusal::ScopeUnbound.into_composition_refusal()),
                }
            },
            ExecutionSource::MaintainedRankedHit(evidence) => {
                if outcome.approximation.is_recall_bounded() {
                    return Err(CompositionRefusal::ApproximateNotAllowed);
                }
                admitted
                    .can_use_ranked_top_k_maintenance()
                    .map_err(FastPathRefusal::into_composition_refusal)?;
                if evidence.kind() != MaintainedKind::RankedTopK {
                    return Err(FastPathRefusal::ScopeMismatch.into_composition_refusal());
                }
                match admitted.maintained_scope() {
                    Some(scope) if scope == evidence.scope() => {},
                    Some(_) => return Err(FastPathRefusal::ScopeMismatch.into_composition_refusal()),
                    None => return Err(FastPathRefusal::ScopeUnbound.into_composition_refusal()),
                }
            },
            ExecutionSource::OrderedSeekPage => {
                admitted
                    .can_use_ordered_seek()
                    .map_err(FastPathRefusal::into_composition_refusal)?;
            },
            ExecutionSource::SilenceCertified => {
                if outcome.approximation.is_recall_bounded() {
                    return Err(CompositionRefusal::ApproximateNotAllowed);
                }
                if admitted.eligible.dependency.erasure_bound {
                    return Err(CompositionRefusal::ErasureUnitUnsafe);
                }
                if matches!(admitted.eligible.dependency.maintenance, Maintenance::SnapshotOnly) {
                    return Err(CompositionRefusal::InconsistentDelivery);
                }
            },
            ExecutionSource::Fresh
            | ExecutionSource::RecomputedAfterMiss { .. }
            | ExecutionSource::Rebaselined { .. }
            | ExecutionSource::Restarted { .. } => {},
        }
        // Delivery consistency checks: reject forged or contradictory maintenance/completeness claims.
        let maintenance_consistent = match outcome.source {
            ExecutionSource::MaintainedDeltaHit(_)
            | ExecutionSource::MaintainedGovernedDeltaHit(_) => {
                matches!(outcome.maintenance, AchievedMaintenance::MaintainedDeltaHit)
            },
            ExecutionSource::MaintainedRankedHit(_) => {
                matches!(outcome.maintenance, AchievedMaintenance::MaintainedRankedHit)
            },
            ExecutionSource::SilenceCertified => {
                matches!(outcome.maintenance, AchievedMaintenance::SilenceCertified)
            },
            ExecutionSource::Fresh
            | ExecutionSource::RetainedPageHit
            | ExecutionSource::OrderedSeekPage
            | ExecutionSource::RecomputedAfterMiss { .. }
            | ExecutionSource::Rebaselined { .. }
            | ExecutionSource::Restarted { .. } => !matches!(
                outcome.maintenance,
                AchievedMaintenance::MaintainedDeltaHit
                    | AchievedMaintenance::MaintainedRankedHit
                    | AchievedMaintenance::SilenceCertified
            ),
        };
        if !maintenance_consistent {
            return Err(CompositionRefusal::InconsistentDelivery);
        }
        if outcome.complete && outcome.truncated {
            return Err(CompositionRefusal::InconsistentDelivery);
        }
        if outcome.complete
            && !matches!(outcome.continuation, Continuation::None | Continuation::Forbidden)
        {
            return Err(CompositionRefusal::InconsistentDelivery);
        }
        Ok(Self {
            requested: admitted.requested,
            eligible: admitted.eligible.clone(),
            attempted,
            actual_approximation: outcome.approximation,
            actual_continuation: outcome.continuation,
            execution_source: outcome.source,
            achieved_maintenance: outcome.maintenance,
            complete: outcome.complete,
            truncated: outcome.truncated,
        })
    }
}

/// Compose a bag union (`UNION ALL`) of two or more inputs evaluated at the same cut.
///
/// Refuses empty/singleton branch lists or unweighted [`Multiplicity::CountedBag`] inputs,
/// preserves componentwise-OR disclosure, clock, erasure, and weakest approximation across
/// every branch, and delivers [`Order::Unordered`], [`Identity::Anonymous`], and
/// [`Multiplicity::Bag`].
pub fn compose_union_all(
    branches: &[Properties],
    pending_erasure: bool,
    logical_limit: Option<u64>,
) -> Result<Properties, CompositionRefusal> {
    if branches.len() < 2 {
        return Err(CompositionRefusal::DisclosureUnsatisfied);
    }
    let req = Requirements {
        multiplicity: MultiplicityNeed::UnweightedOnly,
        requires_clear_fields: true,
        ..Requirements::default()
    };
    branches[0].satisfies(req)?;
    let mut valid_time = branches[0].valid_time;
    let mut disclosure = branches[0].disclosure;
    let mut dependency = branches[0].dependency;
    let mut approximation = branches[0].approximation;
    let mut bounds = branches[0].bounds;
    for branch in &branches[1..] {
        branch.satisfies(req)?;
        valid_time = match (valid_time, branch.valid_time) {
            (ValidTime::MovingPresent, _) | (_, ValidTime::MovingPresent) => ValidTime::MovingPresent,
            (ValidTime::Interval { closed: a }, ValidTime::Interval { closed: b }) => {
                ValidTime::Interval { closed: a && b }
            },
            (ValidTime::Interval { closed }, _) | (_, ValidTime::Interval { closed }) => {
                ValidTime::Interval { closed }
            },
            (ValidTime::FixedInstant, _) | (_, ValidTime::FixedInstant) => ValidTime::FixedInstant,
            (ValidTime::Atemporal, ValidTime::Atemporal) => ValidTime::Atemporal,
        };
        disclosure = disclosure.join(branch.disclosure);
        dependency = dependency.join(branch.dependency);
        approximation = approximation.join(branch.approximation);
        bounds = bounds.join(branch.bounds, logical_limit);
    }
    dependency.clock_bound |= valid_time.requires_clock_invalidation() || disclosure.expiry_enforced;
    dependency.erasure_bound |= disclosure.erasure_unit_sensitive;
    let continuation = if approximation.is_recall_bounded() || pending_erasure {
        Continuation::Forbidden
    } else {
        Continuation::RecomputesPerPage { binding: CursorBinding::FULL }
    };
    bounds.logical_limit = logical_limit;
    Ok(Properties {
        order: Order::Unordered,
        identity: Identity::Anonymous,
        multiplicity: Multiplicity::Bag,
        valid_time,
        disclosure,
        dependency,
        approximation,
        continuation,
        bounds,
    })
}

/// Compose an explicit sort and limit (`by ... first(n)`) over an input.
pub fn compose_order_limit(
    input: &Properties,
    spec: OrderLimitSpec,
) -> Result<Properties, CompositionRefusal> {
    if !spec.clear_order_fields {
        return Err(CompositionRefusal::DisclosureUnsatisfied);
    }
    input.satisfies(Requirements {
        multiplicity: MultiplicityNeed::Any,
        requires_clear_fields: true,
        ..Requirements::default()
    })?;
    if spec.paged && input.approximation.is_recall_bounded() {
        return Err(CompositionRefusal::ApproximateNotAllowed);
    }
    let logical_limit = match (input.bounds.logical_limit, spec.limit) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    let approximation = match (input.approximation, spec.limit, spec.paged) {
        (Approximation::Exact, Some(_), false) if matches!(input.order, Order::Rank { .. }) => {
            Approximation::DepthTruncated
        },
        (other, _, _) => other,
    };
    let continuation = match input.continuation {
        Continuation::OrderedSeek { binding, .. } if !spec.tie_broken => {
            Continuation::OrderedSeek { binding, tie_broken: false }
        },
        other => other,
    };
    Ok(Properties {
        order: Order::GroupKey { terms: spec.terms, key_tie_broken: spec.tie_broken },
        approximation,
        continuation,
        bounds: Bounds { logical_limit, ..input.bounds },
        ..input.clone()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn public_scan(col: &str) -> Properties {
        Properties::index_scan(vec![col.into()], false, ValidTime::Atemporal, Disclosure::PUBLIC, true, Some(1024))
    }

    #[test]
    fn c01_1_filter_join_computed_group_order_limit_preserves_and_updates_all_properties() {
        let orders = public_scan("customer");
        let customers = Properties::index_scan(
            vec!["id".into()],
            false,
            ValidTime::MovingPresent,
            Disclosure {
                per_row_admitted: true,
                clear_fields_only: true,
                erasure_unit_sensitive: true,
                expiry_enforced: true,
            },
            true,
            Some(1024),
        );
        let filtered = compose_filter(&orders, FilterPlacement::PostTuple, PredicateLogic::TwoValuedComparison, false, true).unwrap();
        let joined = compose_join(
            &filtered,
            &customers,
            JoinSpec {
                mode: Mode::Left,
                right_unique: true,
                streaming: false,
                clear_keys: true,
                weight_aware: false,
                pending_erasure: false,
                logical_limit: Some(5000),
            },
        )
        .unwrap();
        assert_eq!(joined.order, Order::Unordered);
        assert_eq!(joined.valid_time, ValidTime::MovingPresent);
        assert!(joined.disclosure.per_row_admitted);
        assert!(joined.disclosure.erasure_unit_sensitive);
        assert!(joined.disclosure.expiry_enforced);
        assert!(joined.dependency.clock_bound);
        assert!(joined.dependency.erasure_bound);
        assert!(joined.continuation.recomputes_per_page());

        let computed = compose_computed(&joined, true).unwrap();
        assert!(computed.dependency.clock_bound);

        let grouped = compose_group(
            &computed,
            GroupSpec {
                by: vec!["region".into()],
                clear_fields: true,
                weight_aware: false,
                pending_erasure: false,
                logical_limit: Some(100),
                continuation: Continuation::RecomputesPerPage { binding: CursorBinding::FULL },
            },
        )
        .unwrap();
        assert_eq!(grouped.identity, Identity::GroupKey);
        assert_eq!(grouped.multiplicity, Multiplicity::Unique);
        assert!(grouped.order.is_tie_broken());
        assert!(grouped.dependency.clock_bound);
        assert!(grouped.dependency.erasure_bound);

        let top = compose_order_limit(
            &grouped,
            OrderLimitSpec {
                terms: vec![OrderTerm { column: "spend".into(), descending: true, nulls_last: true }],
                tie_broken: true,
                clear_order_fields: true,
                limit: Some(10),
                paged: false,
            },
        )
        .unwrap();
        assert_eq!(top.bounds.logical_limit, Some(10));
        assert!(top.dependency.clock_bound);
    }

    #[test]
    fn c01_2_counted_bag_cannot_silently_collapse_downstream() {
        let left = public_scan("k");
        let right = public_scan("k");
        let joined = compose_join(
            &left,
            &right,
            JoinSpec {
                mode: Mode::Inner,
                right_unique: false,
                streaming: false,
                clear_keys: true,
                weight_aware: false,
                pending_erasure: false,
                logical_limit: Some(1000),
            },
        )
        .unwrap();
        assert_eq!(joined.multiplicity, Multiplicity::Bag);

        let counted = compose_counted_bag(
            &joined,
            vec!["k".into(), "x".into()],
            true,
            false,
            Some(1000),
            Continuation::RecomputesPerPage { binding: CursorBinding::FULL },
        )
        .unwrap();
        assert_eq!(counted.multiplicity, Multiplicity::CountedBag);

        // Unweighted group refuses rather than computing wrong COUNT(*)/SUM.
        assert_eq!(
            compose_group(
                &counted,
                GroupSpec {
                    by: vec!["k".into()],
                    clear_fields: true,
                    weight_aware: false,
                    pending_erasure: false,
                    logical_limit: Some(100),
                    continuation: Continuation::RecomputesPerPage { binding: CursorBinding::FULL },
                }
            ),
            Err(CompositionRefusal::MultiplicityCollapse)
        );

        // Dropping a key column on CountedBag refuses.
        assert_eq!(
            compose_project(
                &counted,
                &ProjectSpec {
                    keeps_order_columns: false,
                    keeps_identity: false,
                    drops_key_columns: true,
                    clear_fields: true,
                }
            ),
            Err(CompositionRefusal::MultiplicityCollapse)
        );

        // Unweighted join refuses CountedBag.
        assert_eq!(
            compose_join(
                &counted,
                &right,
                JoinSpec {
                    mode: Mode::Inner,
                    right_unique: true,
                    streaming: false,
                    clear_keys: true,
                    weight_aware: false,
                    pending_erasure: false,
                    logical_limit: Some(100),
                }
            ),
            Err(CompositionRefusal::MultiplicityCollapse)
        );

        // Explicit expansion restores Bag so downstream operators run safely.
        let expanded = compose_expand_copies(&counted, Some(1000)).unwrap();
        assert_eq!(expanded.multiplicity, Multiplicity::Bag);
        assert!(compose_group(
            &expanded,
            GroupSpec {
                by: vec!["k".into()],
                clear_fields: true,
                weight_aware: false,
                pending_erasure: false,
                logical_limit: Some(100),
                continuation: Continuation::RecomputesPerPage { binding: CursorBinding::FULL },
            }
        )
        .is_ok());
    }

    #[test]
    fn c01_4_counterexample_left_and_anti_predicate_pushdown_refused() {
        let right = public_scan("k");
        assert_eq!(
            compose_filter(&right, FilterPlacement::PushedIntoRight { join_mode: Mode::Left }, PredicateLogic::TwoValuedComparison, false, true),
            Err(CompositionRefusal::UnsafePredicatePushdown)
        );
        assert_eq!(
            compose_filter(&right, FilterPlacement::PushedIntoRight { join_mode: Mode::Anti }, PredicateLogic::TwoValuedComparison, false, true),
            Err(CompositionRefusal::UnsafePredicatePushdown)
        );
        assert!(compose_filter(&right, FilterPlacement::PushedIntoRight { join_mode: Mode::Inner }, PredicateLogic::TwoValuedComparison, false, true).is_ok());
        // F13-Q6: 3-valued bare nullable boolean refuses 2-valued TuplePredicate evaluator.
        assert_eq!(
            compose_filter(&right, FilterPlacement::PostTuple, PredicateLogic::ThreeValuedBoolean, false, true),
            Err(CompositionRefusal::BooleanLogicMismatch)
        );
        assert!(compose_filter(&right, FilterPlacement::PostTuple, PredicateLogic::ThreeValuedBoolean, true, true).is_ok());
        assert_eq!(check_right_columns_available(Mode::Semi), Err(CompositionRefusal::RightColumnsUnavailable));
        assert_eq!(check_right_columns_available(Mode::Anti), Err(CompositionRefusal::RightColumnsUnavailable));
    }

    #[test]
    fn c01_4_counterexample_approximate_paging_and_exact_fallback_mutual_exclusion() {
        // ExactFallback is exact, never approximate.
        let exact_fb = Properties::ranked(
            RankOrder::VectorDistance,
            Approximation::ExactFallback(ExactFallback::ReaderLabels),
            Disclosure::PUBLIC,
            true,
            Some(32),
        )
        .unwrap();
        assert!(exact_fb.approximation.is_exact());
        assert!(!exact_fb.approximation.is_recall_bounded());
        assert_eq!(exact_fb.approximation.exact_fallback(), Some(ExactFallback::ReaderLabels));
        assert_eq!(exact_fb.dependency.maintenance, Maintenance::RankedLookahead { calibrated: false });

        // Approximate vector refuses paged continuation.
        assert_eq!(
            Properties::ranked(
                RankOrder::VectorDistance,
                Approximation::RecallBounded { truncated: true },
                Disclosure::PUBLIC,
                true,
                Some(32),
            ),
            Err(CompositionRefusal::ApproximateNotAllowed)
        );

        // Unpaged approximate vector -> join -> filter preserves RecallBounded and forbids continuation.
        let approx = Properties::ranked(
            RankOrder::VectorDistance,
            Approximation::RecallBounded { truncated: true },
            Disclosure::PUBLIC,
            false,
            Some(32),
        )
        .unwrap();
        assert_eq!(approx.continuation, Continuation::Forbidden);
        assert_eq!(approx.dependency.maintenance, Maintenance::RankedLookahead { calibrated: true });

        let joined = compose_join(
            &approx,
            &public_scan("id"),
            JoinSpec {
                mode: Mode::Inner,
                right_unique: true,
                streaming: true,
                clear_keys: true,
                weight_aware: false,
                pending_erasure: false,
                logical_limit: Some(32),
            },
        )
        .unwrap();
        let filtered = compose_filter(&joined, FilterPlacement::PostTuple, PredicateLogic::TwoValuedComparison, false, true).unwrap();
        assert!(filtered.approximation.is_recall_bounded());
        assert_eq!(filtered.continuation, Continuation::Forbidden);
    }

    #[test]
    fn c01_4_counterexample_clock_and_erasure_dependencies_survive_composition() {
        let timeline = Properties::temporal_timeline(
            ValidTime::MovingPresent,
            Disclosure {
                per_row_admitted: false,
                clear_fields_only: true,
                erasure_unit_sensitive: true,
                expiry_enforced: false,
            },
            Some(256),
        );
        assert!(timeline.dependency.clock_bound);
        assert!(timeline.dependency.erasure_bound);

        // Fixed-instant-only operator rejects MovingPresent.
        assert_eq!(
            timeline.satisfies(Requirements {
                requires_atemporal_or_fixed: true,
                ..Requirements::default()
            }),
            Err(CompositionRefusal::MovingPresentNotAllowed)
        );
        // Cache without erasure recheck rejects erasure-unit-sensitive input (F12-2).
        assert_eq!(
            timeline.satisfies(Requirements {
                allows_erasure_sensitive: false,
                ..Requirements::default()
            }),
            Err(CompositionRefusal::ErasureUnitUnsafe)
        );
    }

    #[test]
    fn requested_eligible_delivered_separation_and_fast_path_guards() {
        let plain_group = compose_group(
            &public_scan("region"),
            GroupSpec {
                by: vec!["region".into()],
                clear_fields: true,
                weight_aware: false,
                pending_erasure: false,
                logical_limit: Some(128),
                continuation: Continuation::RecomputesPerPage { binding: CursorBinding::FULL },
            },
        )
        .unwrap();
        let req = RequestedProperties {
            multiplicity: Multiplicity::Unique,
            valid_time: ValidTime::Atemporal,
            approximation: RequestedApproximation::ExactOnly,
            paged: true,
            ordered: true,
            logical_limit: Some(128),
        };
        let admitted = AdmittedPlan::admit(req, plain_group).unwrap();
        assert_eq!(admitted.can_use_retained_pages(), Ok(()));
        assert_eq!(admitted.can_use_maintained_answers(), Ok(()));
        assert_eq!(admitted.can_use_ordered_seek(), Ok(()));

        // Delivered runtime outcome separates eligible from achieved execution.
        let delivered = DeliveredProperties::realize(
            &admitted,
            ExecutionOutcome {
                source: ExecutionSource::RecomputedAfterMiss { reason: FallbackReason::Evicted },
                approximation: Approximation::Exact,
                continuation: Continuation::RecomputesPerPage { binding: CursorBinding::FULL },
                maintenance: AchievedMaintenance::RecomputedFallback { reason: FallbackReason::Evicted },
                complete: false,
                truncated: false,
            },
        )
        .unwrap();
        assert_eq!(
            delivered.execution_source,
            ExecutionSource::RecomputedAfterMiss { reason: FallbackReason::Evicted }
        );
        assert_eq!(
            delivered.achieved_maintenance,
            AchievedMaintenance::RecomputedFallback { reason: FallbackReason::Evicted }
        );

        // Moving-present or fixed-instant timeline forbids retained pages and maintained answers (N13-2).
        let timeline_scan = Properties::index_scan(
            vec!["entity".into()],
            false,
            ValidTime::FixedInstant,
            Disclosure::PUBLIC,
            false,
            Some(64),
        );
        let timeline_group = compose_group(
            &timeline_scan,
            GroupSpec {
                by: vec!["entity".into()],
                clear_fields: true,
                weight_aware: false,
                pending_erasure: false,
                logical_limit: Some(64),
                continuation: Continuation::RecomputesPerPage { binding: CursorBinding::FULL },
            },
        )
        .unwrap();
        let timeline_admitted = AdmittedPlan::admit(
            RequestedProperties { valid_time: ValidTime::FixedInstant, ..req },
            timeline_group,
        )
        .unwrap();
        assert_eq!(
            timeline_admitted.can_use_retained_pages(),
            Err(FastPathRefusal::TemporalAxisNotAtemporal)
        );
        assert_eq!(
            timeline_admitted.can_use_maintained_answers(),
            Err(FastPathRefusal::TemporalAxisNotAtemporal)
        );
        assert_eq!(
            DeliveredProperties::realize(
                &timeline_admitted,
                ExecutionOutcome {
                    source: ExecutionSource::RetainedPageHit,
                    approximation: Approximation::Exact,
                    continuation: Continuation::RetainedState {
                        binding: CursorBinding::FULL,
                        repeatable: true,
                    },
                    maintenance: AchievedMaintenance::NotMaintained,
                    complete: true,
                    truncated: false,
                },
            ),
            Err(CompositionRefusal::MovingPresentNotAllowed)
        );
    }

    #[test]
    fn exact_fallback_versus_recall_bounded_and_vector_request_unification() {
        assert_eq!(RequestedApproximation::for_vector(true, None), RequestedApproximation::ExactOnly);
        assert_eq!(RequestedApproximation::for_vector(false, Some(1.0)), RequestedApproximation::ExactOnly);
        assert_eq!(
            RequestedApproximation::for_vector(false, Some(0.95)),
            RequestedApproximation::RecallBoundedAllowed
        );
        assert_eq!(
            RequestedApproximation::for_vector(false, None),
            RequestedApproximation::RecallBoundedAllowed
        );

        let approx_props = Properties::ranked(
            RankOrder::VectorDistance,
            Approximation::RecallBounded { truncated: true },
            Disclosure::PUBLIC,
            false,
            Some(16),
        )
        .unwrap();

        // Requesting ExactOnly refuses recall-bounded eligibility.
        assert_eq!(
            AdmittedPlan::admit(
                RequestedProperties {
                    multiplicity: Multiplicity::Unique,
                    valid_time: ValidTime::Atemporal,
                    approximation: RequestedApproximation::ExactOnly,
                    paged: false,
                    ordered: true,
                    logical_limit: Some(16),
                },
                approx_props.clone(),
            ),
            Err(CompositionRefusal::ApproximateNotAllowed)
        );

        // RecallBoundedAllowed admitted -> runtime fallback to ExactFallback(ReaderLabels) succeeds
        // and records exact_by_fallback rather than recall-bounded approximation.
        let admitted = AdmittedPlan::admit(
            RequestedProperties {
                multiplicity: Multiplicity::Unique,
                valid_time: ValidTime::Atemporal,
                approximation: RequestedApproximation::RecallBoundedAllowed,
                paged: false,
                ordered: true,
                logical_limit: Some(16),
            },
            approx_props,
        )
        .unwrap();
        let delivered = DeliveredProperties::realize(
            &admitted,
            ExecutionOutcome {
                source: ExecutionSource::Fresh,
                approximation: Approximation::ExactFallback(ExactFallback::ReaderLabels),
                continuation: Continuation::None,
                maintenance: AchievedMaintenance::NotMaintained,
                complete: true,
                truncated: false,
            },
        )
        .unwrap();
        assert!(delivered.actual_approximation.is_exact());
        assert_eq!(
            delivered.actual_approximation.exact_fallback(),
            Some(ExactFallback::ReaderLabels)
        );

        // Serving a continuation over a recall-bounded result is refused.
        assert_eq!(
            DeliveredProperties::realize(
                &admitted,
                ExecutionOutcome {
                    source: ExecutionSource::Fresh,
                    approximation: Approximation::RecallBounded { truncated: true },
                    continuation: Continuation::OrderedSeek {
                        binding: CursorBinding::FULL,
                        tie_broken: true,
                    },
                    maintenance: AchievedMaintenance::NotMaintained,
                    complete: false,
                    truncated: true,
                },
            ),
            Err(CompositionRefusal::ApproximateNotAllowed)
        );
    }

    #[test]
    fn compose_union_all_propagates_disclosure_and_refuses_counted_bag() {
        let public = public_scan("k");
        let governed = Properties::index_scan(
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
        let unioned = compose_union_all(&[public.clone(), governed], false, Some(128)).unwrap();
        assert_eq!(unioned.order, Order::Unordered);
        assert_eq!(unioned.identity, Identity::Anonymous);
        assert_eq!(unioned.multiplicity, Multiplicity::Bag);
        assert_eq!(unioned.valid_time, ValidTime::MovingPresent);
        assert!(unioned.disclosure.per_row_admitted);
        assert!(unioned.disclosure.erasure_unit_sensitive);
        assert!(unioned.disclosure.expiry_enforced);
        assert!(unioned.dependency.clock_bound);
        assert!(unioned.dependency.erasure_bound);

        let counted = compose_counted_bag(
            &public,
            vec!["k".into()],
            true,
            false,
            Some(64),
            Continuation::RecomputesPerPage { binding: CursorBinding::FULL },
        )
        .unwrap();
        assert_eq!(
            compose_union_all(&[counted, public], false, Some(128)),
            Err(CompositionRefusal::MultiplicityCollapse)
        );
    }

    fn test_live_check(
        kind: MaintainedKind,
        scope: MaintainedScopeBinding,
        epochs: [u8; 32],
    ) -> MaintainedLiveCheck {
        MaintainedLiveCheck {
            kind,
            expected_scope: scope,
            view_read_digest: scope.read_digest(),
            view_authority_epoch_digest: scope.authority_epoch_digest(),
            cut_epochs_digest: epochs,
            live_head_epochs_digest: epochs,
            view_epochs_digest: epochs,
            cut_pos: scope.cut_pos(),
            view_basis_pos: 1,
            view_valid_through_pos: scope.cut_pos().saturating_add(2),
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
        }
    }

    #[test]
    fn governed_maintained_admission_separates_structure_binds_scope_and_rejects_adverse_cases() {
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
        let grouped = compose_group(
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
        let unbound = AdmittedPlan::admit(
            RequestedProperties {
                multiplicity: Multiplicity::Unique,
                valid_time: ValidTime::MovingPresent,
                approximation: RequestedApproximation::ExactOnly,
                paged: false,
                ordered: true,
                logical_limit: Some(64),
            },
            grouped.clone(),
        )
        .unwrap();

        // Plain maintained path stays refused; pure structural check yields exact obligations.
        assert!(unbound.can_use_maintained_answers().is_err());
        let obligations = unbound.check_governed_maintained_structure().unwrap();
        assert!(obligations.requires_governed_evidence);
        assert!(obligations.requires_unit_exclusion);
        assert!(obligations.requires_time_boundary);
        assert!(obligations.requires_valid_time_mode);

        // Zero digests cannot construct a scope binding.
        assert_eq!(MaintainedScopeBinding::new([0u8; 32], 5, [1u8; 32]), Err(FastPathRefusal::ScopeUnbound));
        assert_eq!(MaintainedScopeBinding::new([1u8; 32], 5, [0u8; 32]), Err(FastPathRefusal::ScopeUnbound));

        let scope_a = MaintainedScopeBinding::new([0xAA; 32], 5, [0x11; 32]).unwrap();
        let epochs = [0xEE; 32];
        let base_check = test_live_check(MaintainedKind::GovernedDelta, scope_a, epochs);

        // Unbound plan refuses live admission.
        assert_eq!(unbound.validate_maintained_admission(&base_check), Err(FastPathRefusal::ScopeUnbound));

        // Positive governed path: scope-bound plan validates live evidence for a cut
        // strictly past view_basis_pos (`view_basis_pos = 1 < cut_pos = 5 <= view_valid_through_pos = 7`)
        // without echoing request cut into the view's identity (`F12-19` #1).
        let admitted_a = unbound.clone().bind_maintained_scope(scope_a);
        let evidence_a = admitted_a.validate_maintained_admission(&base_check).unwrap();
        assert_eq!(evidence_a.kind(), MaintainedKind::GovernedDelta);
        assert_eq!(evidence_a.scope(), scope_a);
        assert_eq!(evidence_a.valid_until_micros(), Some(5_000_000));
        assert!(evidence_a.satisfies_group_properties(admitted_a.eligible()));

        // View carrying a different authority/epoch scope digest fails closed even at the same cut.
        assert_eq!(
            admitted_a.validate_maintained_admission(&MaintainedLiveCheck {
                view_authority_epoch_digest: [0x22; 32],
                ..base_check
            }),
            Err(FastPathRefusal::ScopeMismatch)
        );

        let delivered = DeliveredProperties::realize(
            &admitted_a,
            ExecutionOutcome {
                source: evidence_a.execution_source(),
                approximation: Approximation::Exact,
                continuation: Continuation::None,
                maintenance: AchievedMaintenance::MaintainedDeltaHit,
                complete: true,
                truncated: false,
            },
        )
        .unwrap();
        assert_eq!(delivered.execution_source, ExecutionSource::MaintainedGovernedDeltaHit(evidence_a));

        // Adverse 1: Same read digest, changed authorization -> cannot reuse evidence_a.
        let scope_other_auth = MaintainedScopeBinding::new([0xAA; 32], 5, [0x22; 32]).unwrap();
        let admitted_other_auth = unbound.clone().bind_maintained_scope(scope_other_auth);
        assert_eq!(
            DeliveredProperties::realize(
                &admitted_other_auth,
                ExecutionOutcome {
                    source: evidence_a.execution_source(),
                    approximation: Approximation::Exact,
                    continuation: Continuation::None,
                    maintenance: AchievedMaintenance::MaintainedDeltaHit,
                    complete: true,
                    truncated: false,
                },
            ),
            Err(CompositionRefusal::DisclosureUnsatisfied)
        );

        // Adverse 2: Same read digest & authorization, changed cut -> cannot reuse evidence_a.
        let scope_other_cut = MaintainedScopeBinding::new([0xAA; 32], 6, [0x11; 32]).unwrap();
        let admitted_other_cut = unbound.clone().bind_maintained_scope(scope_other_cut);
        assert_eq!(
            DeliveredProperties::realize(
                &admitted_other_cut,
                ExecutionOutcome {
                    source: evidence_a.execution_source(),
                    approximation: Approximation::Exact,
                    continuation: Continuation::None,
                    maintenance: AchievedMaintenance::MaintainedDeltaHit,
                    complete: true,
                    truncated: false,
                },
            ),
            Err(CompositionRefusal::DisclosureUnsatisfied)
        );

        // Adverse 3: Stale live-head epoch between preparation and delivery -> EpochDrifted.
        assert_eq!(
            admitted_a.validate_maintained_admission(&MaintainedLiveCheck {
                live_head_epochs_digest: [0xFF; 32],
                ..base_check
            }),
            Err(FastPathRefusal::EpochDrifted)
        );

        // Adverse 4: Skipped temporal event tightened floor above reader present_micros -> ClockBound.
        assert_eq!(
            admitted_a.validate_maintained_admission(&MaintainedLiveCheck {
                view_valid_from_floor_micros: Some(2_500_000),
                ..base_check
            }),
            Err(FastPathRefusal::ClockBound)
        );
        // Clock-bound plan with missing floor fails closed.
        assert_eq!(
            admitted_a.validate_maintained_admission(&MaintainedLiveCheck {
                view_valid_from_floor_micros: None,
                ..base_check
            }),
            Err(FastPathRefusal::ClockBound)
        );

        // Adverse 5: Pending erasure or non-unit-free view fails closed.
        assert_eq!(
            admitted_a.validate_maintained_admission(&MaintainedLiveCheck {
                pending_erasure: true,
                ..base_check
            }),
            Err(FastPathRefusal::ContinuationForbidden)
        );
        assert_eq!(
            admitted_a.validate_maintained_admission(&MaintainedLiveCheck {
                view_unit_free: false,
                ..base_check
            }),
            Err(FastPathRefusal::ErasureUnitSensitive)
        );

        // Adverse 6: Expired subscription / RG-964 standing window fails closed.
        assert_eq!(
            admitted_a.validate_maintained_admission(&MaintainedLiveCheck {
                standing_until_micros: Some(2_000_000),
                ..base_check
            }),
            Err(FastPathRefusal::StandingLapsed)
        );
        assert_eq!(
            admitted_a.validate_maintained_admission(&MaintainedLiveCheck {
                view_age_micros: 10_000_000,
                ..base_check
            }),
            Err(FastPathRefusal::StandingLapsed)
        );

        // Adverse 7: Interval valid-time plans are never structurally eligible.
        let interval_scan = Properties::index_scan(
            vec!["k".into()],
            false,
            ValidTime::Interval { closed: true },
            Disclosure::PUBLIC,
            false,
            Some(64),
        );
        assert_eq!(
            interval_scan.check_governed_maintained_structure(),
            Err(FastPathRefusal::TemporalAxisNotAtemporal)
        );
    }

    #[test]
    fn f16_07_exact_text_vector_spatial_and_fused_ranked_maintenance_admitted_while_approximate_refused() {
        let scope = MaintainedScopeBinding::new([0xBB; 32], 3, [0x33; 32]).unwrap();
        let epochs = [0xDD; 32];
        for (kind, approx) in [
            (RankOrder::SpatialDistance, Approximation::Exact),
            (RankOrder::SpatialLeaf, Approximation::Exact),
            (RankOrder::VectorDistance, Approximation::Exact),
            (RankOrder::TextBm25, Approximation::Exact),
            (RankOrder::FusedScore, Approximation::DepthTruncated),
        ] {
            let props = Properties::ranked(kind, approx, Disclosure::PUBLIC, false, Some(16)).unwrap();
            let admitted = AdmittedPlan::admit(
                RequestedProperties {
                    multiplicity: Multiplicity::Unique,
                    valid_time: ValidTime::Atemporal,
                    approximation: if matches!(approx, Approximation::DepthTruncated) {
                        RequestedApproximation::DepthBounded
                    } else {
                        RequestedApproximation::ExactOnly
                    },
                    paged: false,
                    ordered: true,
                    logical_limit: Some(16),
                },
                props,
            )
            .unwrap()
            .bind_maintained_scope(scope);
            assert_eq!(admitted.can_use_ranked_top_k_maintenance(), Ok(()));
            let check = MaintainedLiveCheck {
                view_valid_from_floor_micros: None,
                view_time_boundary_micros: None,
                standing_until_micros: None,
                requires_standing_window: false,
                ..test_live_check(MaintainedKind::RankedTopK, scope, epochs)
            };
            let evidence = admitted.validate_maintained_admission(&check).unwrap();
            assert!(!evidence.satisfies_group_properties(admitted.eligible()));
            assert!(DeliveredProperties::realize(
                &admitted,
                ExecutionOutcome {
                    source: evidence.execution_source(),
                    approximation: approx,
                    continuation: Continuation::None,
                    maintenance: AchievedMaintenance::MaintainedRankedHit,
                    complete: true,
                    truncated: false,
                },
            )
            .is_ok());

            // N16-1: Ranked admission also refuses lapsed RG-964 standing window and drifted epochs.
            assert_eq!(
                admitted.validate_maintained_admission(&MaintainedLiveCheck {
                    requires_standing_window: true,
                    view_age_micros: 10_000_000,
                    ..check
                }),
                Err(FastPathRefusal::StandingLapsed)
            );
            assert_eq!(
                admitted.validate_maintained_admission(&MaintainedLiveCheck {
                    live_head_epochs_digest: [0x99; 32],
                    ..check
                }),
                Err(FastPathRefusal::EpochDrifted)
            );
        }

        let approx_vec = Properties::ranked(
            RankOrder::VectorDistance,
            Approximation::RecallBounded { truncated: true },
            Disclosure::PUBLIC,
            false,
            Some(16),
        )
        .unwrap();
        assert_eq!(approx_vec.can_use_ranked_top_k_maintenance(), Err(FastPathRefusal::NotExact));
    }

    #[test]
    fn delivery_realization_refuses_false_maintained_and_contradictory_completeness_claims() {
        let scan = public_scan("customer");
        let group = compose_group(
            &scan,
            GroupSpec {
                by: vec!["customer".into()],
                clear_fields: true,
                weight_aware: false,
                pending_erasure: false,
                logical_limit: Some(64),
                continuation: Continuation::OrderedSeek {
                    binding: CursorBinding::FULL,
                    tie_broken: true,
                },
            },
        )
        .unwrap();
        let admitted = AdmittedPlan::admit(
            RequestedProperties {
                multiplicity: Multiplicity::Unique,
                valid_time: ValidTime::Atemporal,
                approximation: RequestedApproximation::ExactOnly,
                paged: true,
                ordered: true,
                logical_limit: Some(64),
            },
            group,
        )
        .unwrap();

        // Positive: attempted maintained delta that rebaselined or restarted records truthful wire tokens.
        let restarted = DeliveredProperties::realize_with_attempt(
            &admitted,
            ExecutionOutcome {
                source: ExecutionSource::Restarted { reason: FallbackReason::CrossProcess },
                approximation: Approximation::Exact,
                continuation: Continuation::RecomputesPerPage { binding: CursorBinding::FULL },
                maintenance: AchievedMaintenance::RecomputedFallback {
                    reason: FallbackReason::CrossProcess,
                },
                complete: false,
                truncated: true,
            },
            AttemptedFastPath::RetainedPages,
        )
        .unwrap();
        assert_eq!(restarted.attempted, AttemptedFastPath::RetainedPages);
        assert_eq!(restarted.execution_source.wire_str(), "restarted");
        assert_eq!(restarted.execution_source.fallback_reason(), Some(FallbackReason::CrossProcess));
        assert_eq!(restarted.achieved_maintenance.wire_str(), "recomputed");
        assert!(!restarted.achieved_maintenance.is_direct_hit());

        // Positive: silence certification requires matching AchievedMaintenance::SilenceCertified.
        let silent = DeliveredProperties::realize_with_attempt(
            &admitted,
            ExecutionOutcome {
                source: ExecutionSource::SilenceCertified,
                approximation: Approximation::Exact,
                continuation: Continuation::None,
                maintenance: AchievedMaintenance::SilenceCertified,
                complete: true,
                truncated: false,
            },
            AttemptedFastPath::MaintainedDelta,
        )
        .unwrap();
        assert_eq!(silent.execution_source.wire_str(), "silence_certified");
        assert_eq!(silent.achieved_maintenance.wire_str(), "silence_certified");

        // Adverse 1: claiming AchievedMaintenance::MaintainedDeltaHit on a Fresh execution is refused.
        assert_eq!(
            DeliveredProperties::realize(
                &admitted,
                ExecutionOutcome {
                    source: ExecutionSource::Fresh,
                    approximation: Approximation::Exact,
                    continuation: Continuation::None,
                    maintenance: AchievedMaintenance::MaintainedDeltaHit,
                    complete: true,
                    truncated: false,
                },
            ),
            Err(CompositionRefusal::InconsistentDelivery)
        );

        // Adverse 2: claiming ExecutionSource::MaintainedDeltaHit with NotMaintained is refused
        // even when carrying authentic scope-bound MaintainedAdmissionEvidence.
        let scope = MaintainedScopeBinding::new([0xCC; 32], 5, [0x44; 32]).unwrap();
        let epochs = [0xEE; 32];
        let admitted_bound = admitted.clone().bind_maintained_scope(scope);
        let plain_check = MaintainedLiveCheck {
            view_valid_from_floor_micros: None,
            view_time_boundary_micros: None,
            standing_until_micros: None,
            requires_standing_window: false,
            ..test_live_check(MaintainedKind::PlainDelta, scope, epochs)
        };
        let plain_evidence = admitted_bound.validate_maintained_admission(&plain_check).unwrap();
        assert_eq!(
            DeliveredProperties::realize(
                &admitted_bound,
                ExecutionOutcome {
                    source: ExecutionSource::MaintainedDeltaHit(plain_evidence),
                    approximation: Approximation::Exact,
                    continuation: Continuation::None,
                    maintenance: AchievedMaintenance::NotMaintained,
                    complete: true,
                    truncated: false,
                },
            ),
            Err(CompositionRefusal::InconsistentDelivery)
        );

        // Adverse 2b: SilenceCertified on a SnapshotOnly (unmaintainable) plan is refused (`F12-19` #2).
        let snapshot_only_props = compose_window(
            &scan,
            WindowAlgebraSpec {
                is_deduplicate: true,
                partitioned: true,
                counted_output: false,
                streaming_index: true,
                paged: false,
                clear_fields: true,
                pending_erasure: false,
                logical_limit: Some(64),
            },
        )
        .unwrap();
        let snapshot_admitted = AdmittedPlan::admit(
            RequestedProperties {
                multiplicity: Multiplicity::Unique,
                valid_time: ValidTime::Atemporal,
                approximation: RequestedApproximation::ExactOnly,
                paged: false,
                ordered: true,
                logical_limit: Some(64),
            },
            snapshot_only_props,
        )
        .unwrap();
        assert_eq!(
            DeliveredProperties::realize(
                &snapshot_admitted,
                ExecutionOutcome {
                    source: ExecutionSource::SilenceCertified,
                    approximation: Approximation::Exact,
                    continuation: Continuation::None,
                    maintenance: AchievedMaintenance::SilenceCertified,
                    complete: true,
                    truncated: false,
                },
            ),
            Err(CompositionRefusal::InconsistentDelivery)
        );

        // Adverse 3: claiming complete == true alongside an active continuation or truncated == true is refused.
        assert_eq!(
            DeliveredProperties::realize(
                &admitted,
                ExecutionOutcome {
                    source: ExecutionSource::Fresh,
                    approximation: Approximation::Exact,
                    continuation: Continuation::OrderedSeek {
                        binding: CursorBinding::FULL,
                        tie_broken: true,
                    },
                    maintenance: AchievedMaintenance::NotMaintained,
                    complete: true,
                    truncated: false,
                },
            ),
            Err(CompositionRefusal::InconsistentDelivery)
        );
        assert_eq!(
            DeliveredProperties::realize(
                &admitted,
                ExecutionOutcome {
                    source: ExecutionSource::Fresh,
                    approximation: Approximation::Exact,
                    continuation: Continuation::None,
                    maintenance: AchievedMaintenance::NotMaintained,
                    complete: true,
                    truncated: true,
                },
            ),
            Err(CompositionRefusal::InconsistentDelivery)
        );

        // Adverse 4: FallbackReason disclosure partitioning keeps data/cache reasons non-policy-only.
        assert!(FallbackReason::StagedWrites.is_policy_only());
        assert!(FallbackReason::GovernanceExcluded.is_policy_only());
        assert!(FallbackReason::ShapeIneligible.is_policy_only());
        assert!(FallbackReason::ReaderLabels.is_policy_only());
        assert!(!FallbackReason::Evicted.is_policy_only());
        assert!(!FallbackReason::CorpusStatsDrifted.is_policy_only());
        assert!(!FallbackReason::BudgetExceeded.is_policy_only());
        assert!(!FallbackReason::CrossProcess.is_policy_only());
    }

    #[test]
    fn ranked_join_top_k_maintenance_admits_exact_and_refuses_approximate_or_plain_join() {
        let right_public = Properties::index_scan(
            vec!["docId".to_owned()],
            false,
            ValidTime::Atemporal,
            Disclosure::PUBLIC,
            true,
            Some(20),
        );
        let join_spec = JoinSpec {
            mode: Mode::Inner,
            right_unique: true,
            streaming: true,
            clear_keys: true,
            weight_aware: false,
            pending_erasure: false,
            logical_limit: Some(20),
        };

        // Positive: exact text, exact vector, and exact fused left rankings composed with a
        // plain public right index produce LeftMajorRightIndex + uncalibrated RankedLookahead
        // and pass `can_use_ranked_top_k_maintenance()`.
        for (kind, approx) in [
            (RankOrder::TextBm25, Approximation::Exact),
            (RankOrder::VectorDistance, Approximation::Exact),
            (RankOrder::FusedScore, Approximation::DepthTruncated),
        ] {
            let left = Properties::ranked(kind, approx, Disclosure::PUBLIC, false, Some(20)).unwrap();
            let joined = compose_join(&left, &right_public, join_spec).unwrap();
            assert_eq!(joined.order, Order::LeftMajorRightIndex);
            assert_eq!(joined.dependency.maintenance, Maintenance::RankedLookahead { calibrated: false });
            assert_eq!(joined.can_use_ranked_top_k_maintenance(), Ok(()));
        }

        // A cursor across a frozen fusion does not make its legs exact.
        let mut frozen = Properties::ranked(
            RankOrder::FusedScore, Approximation::DepthTruncated, Disclosure::PUBLIC, true, Some(20),
        ).unwrap();
        frozen.dependency.maintenance = Maintenance::RankedLookahead { calibrated: true };
        let joined = compose_join(&frozen, &right_public, join_spec).unwrap();
        for props in [frozen, joined] {
            assert!(matches!(props.continuation, Continuation::OrderedSeek { .. }));
            assert_eq!(props.can_use_ranked_top_k_maintenance(), Err(FastPathRefusal::NotExact));
        }

        // Adverse 1: approximate left vector ranking joined with a public right index is refused
        // with `NotExact` (never equated with exact maintenance).
        let approx_left = Properties::ranked(
            RankOrder::VectorDistance,
            Approximation::RecallBounded { truncated: true },
            Disclosure::PUBLIC,
            false,
            Some(20),
        )
        .unwrap();
        let approx_joined = compose_join(&approx_left, &right_public, join_spec).unwrap();
        assert_eq!(approx_joined.can_use_ranked_top_k_maintenance(), Err(FastPathRefusal::NotExact));

        // Adverse 2: plain index-to-index streaming equijoin (`DeltaMaintained`, not ranked)
        // stays refused with `UnsupportedRankOrder`.
        let plain_left = Properties::index_scan(
            vec!["id".to_owned()],
            false,
            ValidTime::Atemporal,
            Disclosure::PUBLIC,
            true,
            Some(20),
        );
        let plain_joined = compose_join(&plain_left, &right_public, join_spec).unwrap();
        assert_eq!(
            plain_joined.can_use_ranked_top_k_maintenance(),
            Err(FastPathRefusal::UnsupportedRankOrder)
        );

        // Adverse 3: exact left ranking joined with a protected or expiring right partner
        // is refused by disclosure / expiry checks.
        let right_protected = Properties::index_scan(
            vec!["docId".to_owned()],
            false,
            ValidTime::Atemporal,
            Disclosure { per_row_admitted: true, ..Disclosure::PUBLIC },
            true,
            Some(20),
        );
        let exact_left = Properties::ranked(
            RankOrder::TextBm25,
            Approximation::Exact,
            Disclosure::PUBLIC,
            false,
            Some(20),
        )
        .unwrap();
        let protected_joined = compose_join(&exact_left, &right_protected, join_spec).unwrap();
        assert_eq!(
            protected_joined.can_use_ranked_top_k_maintenance(),
            Err(FastPathRefusal::PerRowAdmitted)
        );
    }

    #[test]
    fn compose_window_enforces_disclosure_exactness_multiplicity_and_honest_continuation() {
        let base = Properties::index_scan(
            vec!["team".into()],
            false,
            ValidTime::Atemporal,
            Disclosure::PUBLIC,
            false,
            None,
        );
        // Keyed deduplicate collapses to Unique and supports OrderedSeek when index-aligned.
        let dedup = compose_window(
            &base,
            WindowAlgebraSpec {
                is_deduplicate: true,
                partitioned: true,
                counted_output: false,
                streaming_index: true,
                paged: true,
                clear_fields: true,
                pending_erasure: false,
                logical_limit: Some(64),
            },
        )
        .unwrap();
        assert_eq!(dedup.multiplicity, Multiplicity::Unique);
        assert_eq!(dedup.dependency.maintenance, Maintenance::SnapshotOnly);
        assert!(matches!(
            dedup.continuation,
            Continuation::OrderedSeek { tie_broken: true, .. }
        ));
        assert!(dedup.can_use_ordered_seek().is_ok());

        // Global deduplicate yields AtMostOne.
        let global_dedup = compose_window(
            &base,
            WindowAlgebraSpec {
                is_deduplicate: true,
                partitioned: false,
                counted_output: false,
                streaming_index: false,
                paged: false,
                clear_fields: true,
                pending_erasure: false,
                logical_limit: Some(1),
            },
        )
        .unwrap();
        assert_eq!(global_dedup.multiplicity, Multiplicity::AtMostOne);
        assert_eq!(global_dedup.continuation, Continuation::None);

        // Counted rank over a CountedBag preserves CountedBag and reports RecomputesPerPage.
        let counted_input = compose_counted_bag(
            &base,
            vec!["team".into(), "score".into()],
            true,
            false,
            Some(128),
            Continuation::None,
        )
        .unwrap();
        let ranked = compose_window(
            &counted_input,
            WindowAlgebraSpec {
                is_deduplicate: false,
                partitioned: true,
                counted_output: true,
                streaming_index: false,
                paged: true,
                clear_fields: true,
                pending_erasure: false,
                logical_limit: Some(128),
            },
        )
        .unwrap();
        assert_eq!(ranked.multiplicity, Multiplicity::CountedBag);
        assert!(matches!(ranked.continuation, Continuation::RecomputesPerPage { .. }));

        // Pending erasure forbids continuation.
        let erased = compose_window(
            &base,
            WindowAlgebraSpec {
                is_deduplicate: false,
                partitioned: true,
                counted_output: true,
                streaming_index: true,
                paged: true,
                clear_fields: true,
                pending_erasure: true,
                logical_limit: Some(64),
            },
        )
        .unwrap();
        assert_eq!(erased.continuation, Continuation::Forbidden);

        // Unclear fields refuse DisclosureUnsatisfied.
        assert_eq!(
            compose_window(
                &base,
                WindowAlgebraSpec {
                    is_deduplicate: true,
                    partitioned: true,
                    counted_output: false,
                    streaming_index: false,
                    paged: false,
                    clear_fields: false,
                    pending_erasure: false,
                    logical_limit: Some(64),
                },
            ),
            Err(CompositionRefusal::DisclosureUnsatisfied),
        );

        // Approximate input refuses ApproximateNotAllowed.
        let approx = Properties::ranked(
            RankOrder::VectorDistance,
            Approximation::RecallBounded { truncated: true },
            Disclosure::PUBLIC,
            false,
            Some(16),
        )
        .unwrap();
        assert_eq!(
            compose_window(
                &approx,
                WindowAlgebraSpec {
                    is_deduplicate: true,
                    partitioned: true,
                    counted_output: false,
                    streaming_index: false,
                    paged: false,
                    clear_fields: true,
                    pending_erasure: false,
                    logical_limit: Some(16),
                },
            ),
            Err(CompositionRefusal::ApproximateNotAllowed),
        );
    }
}
