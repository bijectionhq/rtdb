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

/// Specification of an ordering and optional top-`n` limit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderLimitSpec {
    pub terms: Vec<OrderTerm>,
    pub tie_broken: bool,
    pub clear_order_fields: bool,
    pub limit: Option<u64>,
    pub paged: bool,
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
}
