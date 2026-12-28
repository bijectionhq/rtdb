//! What an operator delivers, what it asks of its inputs, and the checks between the two.
//!
//! A planner proposes, and these checks decide. A plan enters an operator, a retained page or a maintained view only where
//! its delivered properties allow it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a ranking that allowed approximation was answered exactly. The reader that declined the approximate path names it,
/// so a new reason must be added here.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ExactFallback {
    /// The reader's labels filter versions inside a place, where a router could count versions it may not see.
    ReaderScope,
    /// No router is active at any admitted place.
    NoActiveRouter,
}

/// One ordering key in a grouped or sorted output.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct OrderTerm {
    pub column: String,
    pub descending: bool,
    pub nulls_last: bool,
}

/// Which ranking criterion orders a ranked read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RankOrder {
    TextBm25,
    VectorDistance,
    SpatialDistance,
    SpatialLeaf,
    FusedScore,
}

/// Exact row or group order delivered by an operator.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Order {
    Unordered,
    Index { leading: Vec<String>, descending: bool, tie_broken_by_id: bool },
    GroupKey { terms: Vec<OrderTerm>, key_tie_broken: bool },
    Rank { kind: RankOrder, tie_broken: bool },
    ValidTime { ascending: bool },
    /// Binary or ranked equijoin streaming order: left window order, then right index order.
    LeftMajorRightIndex,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn tie_broken(order: Order) -> bool {
    match order {
        Order::Unordered => false,
        Order::Index { tie_broken_by_id, .. } => tie_broken_by_id,
        Order::GroupKey { key_tie_broken, .. } => key_tie_broken,
        Order::Rank { tie_broken, .. } => tie_broken,
        Order::ValidTime { .. } => true,
        Order::LeftMajorRightIndex => true,
    }
}

pub open spec fn exact(answer: Approximation) -> bool { answer is Exact || answer is ExactFallback }

/// A recall-bounded ranking that left candidates out.
pub open spec fn cut_short(approximation: Approximation) -> bool {
    approximation matches Approximation::RecallBounded { truncated } && truncated
}

/// A router calibration must wake the watchers.
pub open spec fn calibrated(mode: Maintenance) -> bool { mode == (Maintenance::RankedLookahead { calibrated: true }) }

pub open spec fn suits(need: MultiplicityNeed, delivered: Multiplicity) -> bool {
    match need {
        MultiplicityNeed::Any => true,
        MultiplicityNeed::WeightAware => true,
        MultiplicityNeed::UniqueOnly => delivered is AtMostOne || delivered is Unique,
        MultiplicityNeed::UnweightedOnly => !(delivered is CountedBag),
    }
}

/// The delivered properties meet every requirement.
pub open spec fn meets(held: Properties, req: Requirements) -> bool {
    &&& suits(req.multiplicity, held.multiplicity)
    &&& req.requires_exact ==> exact(held.approximation)
    &&& req.requires_clear_fields ==> held.access_predicate.clear_fields_only
    &&& held.access_predicate.row_filtered ==> req.allows_row_filter
    &&& held.access_predicate.row_exclusion_sensitive ==> req.allows_row_exclusion
    &&& req.requires_atemporal_or_fixed ==> !(held.valid_time is MovingPresent) && !(held.valid_time is Interval)
    &&& req.requires_identity ==> !(held.identity is Anonymous)
    &&& req.requires_tie_broken_order ==> tie_broken(held.order)
    &&& req.requires_workspace_charge ==> held.bounds.workspace_charged
}

/// An erasure can take rows out of the answer.
pub open spec fn erasable(held: Properties) -> bool {
    held.access_predicate.row_exclusion_sensitive || held.dependency.erasure_bound
}

/// The answer changes with time alone.
pub open spec fn timed(held: Properties) -> bool {
    held.access_predicate.expiry_enforced || held.dependency.clock_bound || held.valid_time is MovingPresent
}

/// Nothing but a write changes the answer: neither an erasure nor time.
pub open spec fn retainable(held: Properties) -> bool {
    &&& exact(held.approximation)
    &&& held.access_predicate.clear_fields_only
    &&& !erasable(held)
    &&& !timed(held)
    &&& held.valid_time is Atemporal
    &&& !(held.continuation is Forbidden)
}

/// The answer is also the same for every reader.
pub open spec fn maintainable(held: Properties) -> bool { retainable(held) && !held.access_predicate.row_filtered }

pub open spec fn scopable(held: Properties) -> bool {
    &&& exact(held.approximation)
    &&& held.access_predicate.clear_fields_only
    &&& !(held.continuation is Forbidden)
    &&& !(held.valid_time is Interval)
}

pub open spec fn obligations(held: Properties) -> ScopedMaintenanceObligations {
    let pointed = held.valid_time is FixedInstant || held.valid_time is MovingPresent;
    ScopedMaintenanceObligations {
        requires_scoped_evidence: held.access_predicate.row_filtered || erasable(held) || timed(held) || pointed,
        requires_unit_exclusion: erasable(held),
        requires_time_boundary: timed(held),
        requires_valid_time_mode: pointed,
    }
}

pub open spec fn seekable(held: Properties) -> bool {
    &&& exact(held.approximation)
    &&& held.access_predicate.clear_fields_only
    &&& !(held.continuation is Forbidden)
    &&& tie_broken(held.order)
}

pub open spec fn rankable(held: Properties) -> bool {
    &&& !(held.approximation is RecallBounded)
    &&& !calibrated(held.dependency.maintenance)
    &&& held.access_predicate.clear_fields_only
    &&& !held.access_predicate.row_filtered
    &&& !erasable(held)
    &&& !timed(held)
    &&& held.valid_time is Atemporal
    &&& !(held.continuation is Forbidden)
    &&& match held.order {
        Order::Rank { tie_broken, .. } => tie_broken,
        Order::LeftMajorRightIndex => held.dependency.maintenance is RankedLookahead,
        _ => false,
    }
}

/// A scoped view that asks for no evidence is one that every reader may share. So the structural check never leaves out
/// a reader, an erasure or a clock that the answer depends on.
pub proof fn a_view_without_evidence_is_plain(held: Properties)
    requires scopable(held), !obligations(held).requires_scoped_evidence,
    ensures maintainable(held),
{
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Order {
    /// Whether the order is total and deterministic across duplicate keys, so a stateless seek
    /// cursor cannot drop or repeat tied rows across a page boundary.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tie_broken(*self)))]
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
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Identity {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(self is Anonymous)))]
    pub const fn is_stable(self) -> bool {
        !matches!(self, Self::Anonymous)
    }
}

/// Exact cardinality and encoding discipline of an operator's stream.
///
/// [`Self::CountedBag`] explicitly distinguishes an ungrouped join encoded as distinct output
/// tuples plus a `copies` count from [`Self::Unique`] and [`Self::Bag`], preventing silent
/// multiplicity collapse or double-counting across downstream operators.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MultiplicityNeed {
    Any,
    UniqueOnly,
    /// Rejects [`Multiplicity::CountedBag`] unless expanded first.
    UnweightedOnly,
    /// Explicitly handles [`Multiplicity::CountedBag`] weights (e.g. `SUM(copies)`).
    WeightAware,
}

/// Temporal semantics and clock coupling of an operator.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ValidTime {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is MovingPresent)))]
    pub const fn requires_clock_invalidation(self) -> bool {
        matches!(self, Self::MovingPresent)
    }

    /// The time of an answer over two inputs. An interval in either covers more than one instant, so it covers the answer.
    /// That the other input moves with the present is then kept by the dependency ([`Properties::basis`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Interval == (self is Interval || other is Interval),
            !(out is Interval) ==> out is MovingPresent == (self is MovingPresent || other is MovingPresent),
            out is Atemporal == (self is Atemporal && other is Atemporal),
            out matches ValidTime::Interval { closed } ==> {
                closed == (!(self matches ValidTime::Interval { closed: false }) && !(other matches ValidTime::Interval { closed: false }))
            },
    ))]
    pub const fn join(self, other: Self) -> Self {
        match self {
            Self::Interval { closed } => match other {
                Self::Interval { closed: too } => Self::Interval { closed: closed && too },
                Self::MovingPresent | Self::FixedInstant | Self::Atemporal => self,
            },
            Self::MovingPresent => match other {
                Self::Interval { .. } => other,
                Self::MovingPresent | Self::FixedInstant | Self::Atemporal => self,
            },
            Self::FixedInstant => match other {
                Self::MovingPresent | Self::Interval { .. } => other,
                Self::FixedInstant | Self::Atemporal => self,
            },
            Self::Atemporal => other,
        }
    }
}

/// What a reader's row filter and column access leave of an input, and what can take a row away later.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct AccessPredicate {
    /// A row filter can hide individual rows from the reader.
    /// Forbids existence shortcuts that bypass the filter and forbids disclosing
    /// covered-vs-late materialization splits.
    pub row_filtered: bool,
    /// Every tested, grouped, ordered, joined, and measured column is readable in the clear.
    pub clear_fields_only: bool,
    /// A row can be excluded after the cut that it was read at: caches and retained state must
    /// check the exclusions again at every cut.
    pub row_exclusion_sensitive: bool,
    /// Input table declares a lifetime: live-present expiry is enforced before matching and
    /// grouping, including at pinned historical cuts.
    pub expiry_enforced: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AccessPredicate {
    /// Combine two inputs conservatively without widening the access or dropping an exclusion or an expiry.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.row_filtered == (self.row_filtered || other.row_filtered),
            out.clear_fields_only == (self.clear_fields_only && other.clear_fields_only),
            out.row_exclusion_sensitive == (self.row_exclusion_sensitive || other.row_exclusion_sensitive),
            out.expiry_enforced == (self.expiry_enforced || other.expiry_enforced),
    ))]
    pub const fn join(self, other: Self) -> Self {
        Self {
            row_filtered: self.row_filtered || other.row_filtered,
            clear_fields_only: self.clear_fields_only && other.clear_fields_only,
            row_exclusion_sensitive: self.row_exclusion_sensitive || other.row_exclusion_sensitive,
            expiry_enforced: self.expiry_enforced || other.expiry_enforced,
        }
    }
}

/// How a watch or live view follows an operator's result.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Maintenance {
    /// Combine two input maintenance modes to the strongest sound shared mode.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is SnapshotOnly == (self is SnapshotOnly || other is SnapshotOnly),
            out is DeltaMaintained == (self is DeltaMaintained && other is DeltaMaintained),
            !(out is SnapshotOnly) ==> calibrated(out) == (calibrated(self) || calibrated(other)),
    ))]
    pub const fn join(self, other: Self) -> Self {
        match self {
            Self::SnapshotOnly => Self::SnapshotOnly,
            Self::RankedLookahead { calibrated } => match other {
                Self::SnapshotOnly => Self::SnapshotOnly,
                Self::RankedLookahead { calibrated: too } => Self::RankedLookahead { calibrated: calibrated || too },
                Self::WakeOnly { .. } | Self::DeltaMaintained => self,
            },
            Self::WakeOnly { widened } => match other {
                Self::WakeOnly { widened: too } => Self::WakeOnly { widened: widened || too },
                Self::DeltaMaintained => self,
                Self::SnapshotOnly | Self::RankedLookahead { .. } => other,
            },
            Self::DeltaMaintained => other,
        }
    }
}

/// Read-set, watch maintenance, and non-write invalidation triggers.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Dependency {
    pub maintenance: Maintenance,
    /// True iff wall-clock passage without any write can invalidate the answer.
    pub clock_bound: bool,
    /// True iff erasure closure can invalidate cached or retained state even at a fixed cut.
    pub erasure_bound: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Dependency {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (Dependency { maintenance: Maintenance::SnapshotOnly, clock_bound, erasure_bound }),
    ))]
    pub const fn snapshot(clock_bound: bool, erasure_bound: bool) -> Self {
        Self { maintenance: Maintenance::SnapshotOnly, clock_bound, erasure_bound }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.clock_bound == (self.clock_bound || other.clock_bound),
            out.erasure_bound == (self.erasure_bound || other.erasure_bound),
            out.maintenance is SnapshotOnly == (self.maintenance is SnapshotOnly || other.maintenance is SnapshotOnly),
    ))]
    pub const fn join(self, other: Self) -> Self {
        Self {
            maintenance: self.maintenance.join(other.maintenance),
            clock_bound: self.clock_bound || other.clock_bound,
            erasure_bound: self.erasure_bound || other.erasure_bound,
        }
    }

    /// The dependency of an answer that also rests on the time and the custody of its rows.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.maintenance == self.maintenance,
            out.clock_bound == (self.clock_bound || valid_time is MovingPresent || access_predicate.expiry_enforced),
            out.erasure_bound == (self.erasure_bound || access_predicate.row_exclusion_sensitive),
    ))]
    pub const fn resting_on(self, valid_time: ValidTime, access_predicate: AccessPredicate) -> Self {
        Self {
            maintenance: self.maintenance,
            clock_bound: self.clock_bound || valid_time.requires_clock_invalidation() || access_predicate.expiry_enforced,
            erasure_bound: self.erasure_bound || access_predicate.row_exclusion_sensitive,
        }
    }
}

/// Exactness and approximation contract.
///
/// Structurally enforces mutual exclusion between [`Self::ExactFallback`] (exact answer served
/// despite caller allowing approximation) and [`Self::RecallBounded`] (approximate answer).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Approximation {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == exact(self)))]
    pub const fn is_exact(self) -> bool {
        matches!(self, Self::Exact | Self::ExactFallback(_))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is RecallBounded)))]
    pub const fn is_recall_bounded(self) -> bool {
        matches!(self, Self::RecallBounded { .. })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == match self { Approximation::ExactFallback(reason) => Some(reason), _ => None },
    ))]
    pub const fn exact_fallback(self) -> Option<ExactFallback> {
        match self {
            Self::ExactFallback(reason) => Some(reason),
            Self::Exact | Self::RecallBounded { .. } | Self::DepthTruncated => None,
        }
    }

    /// Combine two inputs: weaker approximation dominates without fabricating recall.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            exact(out) == (exact(self) && exact(other)),
            out is RecallBounded == (self is RecallBounded || other is RecallBounded),
            cut_short(out) == (cut_short(self) || cut_short(other)),
    ))]
    pub const fn join(self, other: Self) -> Self {
        match self {
            Self::RecallBounded { truncated } => match other {
                Self::RecallBounded { truncated: too } => Self::RecallBounded { truncated: truncated || too },
                Self::Exact | Self::ExactFallback(_) | Self::DepthTruncated => self,
            },
            Self::DepthTruncated => match other {
                Self::RecallBounded { .. } => other,
                Self::Exact | Self::ExactFallback(_) | Self::DepthTruncated => self,
            },
            Self::ExactFallback(_) => match other {
                Self::RecallBounded { .. } | Self::DepthTruncated => other,
                Self::Exact | Self::ExactFallback(_) => self,
            },
            Self::Exact => other,
        }
    }
}

/// What a sealed continuation binds to fail closed on staleness, authority change, or erasure.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct CursorBinding {
    pub cut: bool,
    pub query: bool,
    pub authority: bool,
    pub schema: bool,
    pub erasure_rechecked: bool,
}

/// Honest pagination and continuation contract.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Continuation {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is RecomputesPerPage)))]
    pub const fn recomputes_per_page(self) -> bool {
        matches!(self, Self::RecomputesPerPage { .. })
    }
}

/// Independent logical, work, memory, and reply bounds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Bounds {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.logical_limit == logical_limit,
            out.work_charged == (self.work_charged && other.work_charged),
            out.workspace_charged == (self.workspace_charged && other.workspace_charged),
            out.reply_byte_split == (self.reply_byte_split && other.reply_byte_split),
    ))]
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
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Properties {
    pub order: Order,
    pub identity: Identity,
    pub multiplicity: Multiplicity,
    pub valid_time: ValidTime,
    pub access_predicate: AccessPredicate,
    pub dependency: Dependency,
    pub approximation: Approximation,
    pub continuation: Continuation,
    pub bounds: Bounds,
}

/// What decides when an answer ends and who may read it: the part of the properties that a join of two inputs must not lose.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Basis {
    pub valid_time: ValidTime,
    pub access_predicate: AccessPredicate,
    pub dependency: Dependency,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Basis {
    /// The basis of an answer over two inputs. It keeps every bound of either.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.valid_time is Interval == (self.valid_time is Interval || other.valid_time is Interval),
            out.valid_time is Atemporal == (self.valid_time is Atemporal && other.valid_time is Atemporal),
            out.dependency.clock_bound == (self.dependency.clock_bound || other.dependency.clock_bound),
            out.dependency.erasure_bound == (self.dependency.erasure_bound || other.dependency.erasure_bound),
            out.access_predicate.row_filtered == (self.access_predicate.row_filtered || other.access_predicate.row_filtered),
            out.access_predicate.clear_fields_only == (self.access_predicate.clear_fields_only && other.access_predicate.clear_fields_only),
    ))]
    pub const fn join(self, other: Self) -> Self {
        Self {
            valid_time: self.valid_time.join(other.valid_time),
            access_predicate: self.access_predicate.join(other.access_predicate),
            dependency: self.dependency.join(other.dependency),
        }
    }
}

/// Requirements an operator imposes on an input before composition is admitted.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Requirements {
    pub multiplicity: MultiplicityNeed,
    pub requires_exact: bool,
    pub requires_clear_fields: bool,
    pub requires_atemporal_or_fixed: bool,
    pub requires_identity: bool,
    pub requires_tie_broken_order: bool,
    pub allows_row_filter: bool,
    pub allows_row_exclusion: bool,
    pub requires_workspace_charge: bool,
}

/// Typed refusal when composing operators would violate an algebraic or safety invariant.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CompositionRefusal {
    /// Operator would silently squash or miscount a [`Multiplicity::CountedBag`].
    MultiplicityCollapse,
    /// Operator requires at most one row per identity.
    RequiresUniqueInput,
    /// Approximate input cannot enter an exact-only operator or paged continuation.
    ApproximateNotAllowed,
    /// Moving-present input cannot enter a fixed-instant-only operator.
    MovingPresentNotAllowed,
    /// Required column is not clear or per-row scope admission forbids this operator.
    ScopeUnsatisfied,
    /// Erasure-unit-sensitive input cannot enter a cache or retained state without recheck.
    RowExclusionUnsafe,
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
    /// Runtime delivery outcome contradicts itself (for example claiming achieved maintenance on a fresh read,
    /// approximate scores on a maintained ranked hit, or completeness alongside truncation or a continuation).
    InconsistentDelivery,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Properties {
    /// What an answer over this input rests on. Its dependency names the clock and the erasures also where only the time or the
    /// custody of the rows does.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.valid_time == self.valid_time,
            out.access_predicate == self.access_predicate,
            out.dependency.maintenance == self.dependency.maintenance,
            out.dependency.clock_bound == timed(*self),
            out.dependency.erasure_bound == erasable(*self),
    ))]
    pub const fn basis(&self) -> Basis {
        Basis {
            valid_time: self.valid_time,
            access_predicate: self.access_predicate,
            dependency: self.dependency.resting_on(self.valid_time, self.access_predicate),
        }
    }

    /// Check whether these delivered properties satisfy `req`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Ok == meets(*self, req)))]
    pub const fn satisfies(&self, req: Requirements) -> Result<(), CompositionRefusal> {
        match req.multiplicity {
            MultiplicityNeed::Any | MultiplicityNeed::WeightAware => {},
            MultiplicityNeed::UniqueOnly => match self.multiplicity {
                Multiplicity::AtMostOne | Multiplicity::Unique => {},
                Multiplicity::Bag => return Err(CompositionRefusal::RequiresUniqueInput),
                Multiplicity::CountedBag => return Err(CompositionRefusal::MultiplicityCollapse),
            },
            MultiplicityNeed::UnweightedOnly => match self.multiplicity {
                Multiplicity::AtMostOne | Multiplicity::Unique | Multiplicity::Bag => {},
                Multiplicity::CountedBag => return Err(CompositionRefusal::MultiplicityCollapse),
            },
        }
        if req.requires_exact && !self.approximation.is_exact() {
            return Err(CompositionRefusal::ApproximateNotAllowed);
        }
        if req.requires_clear_fields && !self.access_predicate.clear_fields_only {
            return Err(CompositionRefusal::ScopeUnsatisfied);
        }
        if !req.allows_row_filter && self.access_predicate.row_filtered {
            return Err(CompositionRefusal::ScopeUnsatisfied);
        }
        if !req.allows_row_exclusion && self.access_predicate.row_exclusion_sensitive {
            return Err(CompositionRefusal::RowExclusionUnsafe);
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

    /// Whether an admitted read may consult or populate bounded retained ordered pages.
    ///
    /// Rejects non-exact results, unclear fields, sensitivity to row exclusion, live-present expiry,
    /// non-atemporal valid time (including nested timelines), clock/erasure dependency, and
    /// forbidden continuation.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Ok == retainable(*self)))]
    pub const fn can_use_retained_pages(&self) -> Result<(), FastPathRefusal> {
        if !self.approximation.is_exact() {
            return Err(FastPathRefusal::NotExact);
        }
        if !self.access_predicate.clear_fields_only {
            return Err(FastPathRefusal::ScopeRestricted);
        }
        if self.access_predicate.row_exclusion_sensitive || self.dependency.erasure_bound {
            return Err(FastPathRefusal::RowExclusionSensitive);
        }
        if self.access_predicate.expiry_enforced {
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
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Ok == maintainable(*self)))]
    pub const fn can_use_maintained_answers(&self) -> Result<(), FastPathRefusal> {
        if let Err(refusal) = self.can_use_retained_pages() {
            return Err(refusal);
        }
        if self.access_predicate.row_filtered {
            return Err(FastPathRefusal::RowFiltered);
        }
        Ok(())
    }

    /// Pure structural eligibility check for a scoped caller-maintained incremental
    /// relational view over protected, erasable (under F12-2 unit exclusion),
    /// row-level expiring (under RG-129), or point valid-time (`FixedInstant` /
    /// `MovingPresent`) inputs.
    ///
    /// Returns the database invariants ([`ScopedMaintenanceObligations`]) that
    /// live bound admission evidence must satisfy at actual lookup; never licenses
    /// delivery on its own.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Ok == scopable(*self),
            out matches Ok(owed) ==> owed == obligations(*self),
    ))]
    pub const fn check_scoped_maintained_structure(
        &self,
    ) -> Result<ScopedMaintenanceObligations, FastPathRefusal> {
        if !self.approximation.is_exact() {
            return Err(FastPathRefusal::NotExact);
        }
        if !self.access_predicate.clear_fields_only {
            return Err(FastPathRefusal::ScopeRestricted);
        }
        if matches!(self.continuation, Continuation::Forbidden) {
            return Err(FastPathRefusal::ContinuationForbidden);
        }
        if matches!(self.valid_time, ValidTime::Interval { .. }) {
            return Err(FastPathRefusal::TemporalAxisNotAtemporal);
        }
        let requires_unit_exclusion =
            self.access_predicate.row_exclusion_sensitive || self.dependency.erasure_bound;
        let requires_time_boundary = self.access_predicate.expiry_enforced
            || self.dependency.clock_bound
            || matches!(self.valid_time, ValidTime::MovingPresent);
        let requires_valid_time_mode =
            matches!(self.valid_time, ValidTime::FixedInstant | ValidTime::MovingPresent);
        let requires_scoped_evidence = self.access_predicate.row_filtered
            || requires_unit_exclusion
            || requires_time_boundary
            || requires_valid_time_mode;
        Ok(ScopedMaintenanceObligations {
            requires_scoped_evidence,
            requires_unit_exclusion,
            requires_time_boundary,
            requires_valid_time_mode,
        })
    }

    /// Whether an admitted read may stream pages via stateless deterministic ordered seek.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Ok == seekable(*self)))]
    pub const fn can_use_ordered_seek(&self) -> Result<(), FastPathRefusal> {
        if !self.approximation.is_exact() {
            return Err(FastPathRefusal::NotExact);
        }
        if !self.access_predicate.clear_fields_only {
            return Err(FastPathRefusal::ScopeRestricted);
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
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (self.access_predicate.clear_fields_only && !self.access_predicate.row_filtered),
    ))]
    pub const fn can_use_existence_access(&self) -> bool {
        self.access_predicate.clear_fields_only && !self.access_predicate.row_filtered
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
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Ok == rankable(*self)))]
    pub const fn can_use_ranked_top_k_maintenance(&self) -> Result<(), FastPathRefusal> {
        if self.approximation.is_recall_bounded()
            || matches!(self.dependency.maintenance, Maintenance::RankedLookahead { calibrated: true })
        {
            return Err(FastPathRefusal::NotExact);
        }
        if !self.access_predicate.clear_fields_only {
            return Err(FastPathRefusal::ScopeRestricted);
        }
        if self.access_predicate.row_filtered {
            return Err(FastPathRefusal::RowFiltered);
        }
        if self.access_predicate.row_exclusion_sensitive || self.dependency.erasure_bound {
            return Err(FastPathRefusal::RowExclusionSensitive);
        }
        if self.access_predicate.expiry_enforced {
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
        let ranked = match &self.order {
            Order::Rank { tie_broken, .. } => *tie_broken,
            Order::LeftMajorRightIndex => {
                matches!(self.dependency.maintenance, Maintenance::RankedLookahead { calibrated: false })
            },
            Order::Unordered | Order::Index { .. } | Order::GroupKey { .. } | Order::ValidTime { .. } => false,
        };
        if ranked { Ok(()) } else { Err(FastPathRefusal::UnsupportedRankOrder) }
    }
}

/// Typed reason why a fast path (`RetainedPages`, `MaintainedAnswers`, `OrderedSeek`,
/// `MaintainedSpatialTopK`) is algebraically ineligible or failed live admission.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FastPathRefusal {
    NotExact,
    ScopeRestricted,
    RowFiltered,
    RowExclusionSensitive,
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
    /// Cut, live head, or view versions disagree or are uninitialized.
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FastPathRefusal {
    /// An erasure and a refused continuation stay apart from every other refusal.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is RowExclusionUnsafe == (self is RowExclusionSensitive || self is ContinuationForbidden),
            out is ApproximateNotAllowed == (self is NotExact),
            out is OrderNotTieBroken == (self is OrderNotTieBroken),
            !(out is InconsistentDelivery),
    ))]
    pub const fn into_composition_refusal(self) -> CompositionRefusal {
        match self {
            Self::NotExact => CompositionRefusal::ApproximateNotAllowed,
            Self::ScopeRestricted
            | Self::RowFiltered
            | Self::UnsupportedRankOrder
            | Self::ScopeUnbound
            | Self::ScopeMismatch
            | Self::EpochDrifted
            | Self::CutUncovered
            | Self::StandingLapsed
            | Self::IncompleteCoverage => CompositionRefusal::ScopeUnsatisfied,
            Self::RowExclusionSensitive | Self::ContinuationForbidden => {
                CompositionRefusal::RowExclusionUnsafe
            },
            Self::ExpiryEnforced
            | Self::ClockBound
            | Self::TemporalAxisNotAtemporal
            | Self::ValidModeMismatch => CompositionRefusal::MovingPresentNotAllowed,
            Self::OrderNotTieBroken => CompositionRefusal::OrderNotTieBroken,
        }
    }
}

/// Pure structural database obligations derived from [`Properties`] for
/// maintained view eligibility. Carries zero live authorization approval and
/// never licenses delivery on its own.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ScopedMaintenanceObligations {
    /// True iff any participating table requires scoped maintenance beyond
    /// plain public atemporal tables (per-row admitted, erasable, expiring, or
    /// point valid-time).
    pub requires_scoped_evidence: bool,
    /// True iff F12-2 unit exclusion (`unit_free`) must be proven live.
    pub requires_unit_exclusion: bool,
    /// True iff RG-129 expiry or `MovingPresent` clock boundaries must be proven live.
    pub requires_time_boundary: bool,
    /// True iff point valid-time mode (`FixedInstant` / `MovingPresent`) must match live.
    pub requires_valid_time_mode: bool,
}
