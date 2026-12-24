//! What admits a plan to a fast path at lookup, and what its delivery may claim.
//!
//! A plan holds the properties that `properties` checked. [`MaintainedLiveCheck`] says what a lookup saw of one maintained
//! view, and [`AdmittedPlan::validate_maintained_admission`] alone turns it into [`MaintainedAdmissionEvidence`]. A delivery
//! passes [`AdmittedPlan::check_delivery`] with that evidence, for the same kind of view and the same read scope.
//!
//! The Verus area is `plan_properties`.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use super::properties::{
    Approximation, CompositionRefusal, Continuation, FastPathRefusal, GovernedMaintenanceObligations, Maintenance,
    Multiplicity, Properties, ValidTime,
};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::properties::{governable, maintainable, obligations, rankable, retainable, seekable};

/// Approximation tolerance explicitly requested by the caller or logical plan.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub enum RequestedApproximation {
    /// Caller requires exact evaluation (`exact: true`, `recall >= 1.0`, or non-approximate family).
    ExactOnly,
    /// Caller permits recall-bounded approximate ranking (`exact: false` without `recall >= 1.0`).
    RecallBoundedAllowed,
    /// Caller requested an unpaged depth-bounded ranking window (exact within top-`k` depth).
    DepthBounded,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl RequestedApproximation {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == (self is RecallBoundedAllowed)))]
    pub const fn allows_approximate(self) -> bool {
        matches!(self, Self::RecallBoundedAllowed)
    }
}

/// Logical intent requested by the caller before physical or disclosure eligibility is applied.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub struct RequestedProperties {
    pub multiplicity: Multiplicity,
    pub valid_time: ValidTime,
    pub approximation: RequestedApproximation,
    pub paged: bool,
    pub ordered: bool,
    pub logical_limit: Option<u64>,
}

/// Which maintained answer class live admission evidence licenses.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
pub enum MaintainedKind {
    /// Plain public atemporal relational delta view (`can_use_maintained_answers`).
    PlainDelta,
    /// Governed relational delta view over protected, erasable, expiring,
    /// or point valid-time tables (`check_governed_maintained_structure`).
    GovernedDelta,
    /// Bounded ranked top-k maintained view (`can_use_ranked_top_k_maintenance`).
    RankedTopK,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl MaintainedKind {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == (self == other)))]
    const fn same_as(self, other: Self) -> bool {
        match self {
            Self::PlainDelta => matches!(other, Self::PlainDelta),
            Self::GovernedDelta => matches!(other, Self::GovernedDelta),
            Self::RankedTopK => matches!(other, Self::RankedTopK),
        }
    }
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
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
pub struct MaintainedScopeBinding {
    read_digest: [u8; 32],
    cut_pos: u64,
    authority_epoch_digest: [u8; 32],
}

/// Live database-invariant check inputs supplied at actual maintained lookup.
///
/// Carries no `Default` and no all-true constant; every invariant (scope
/// equality, 3-way structural epoch equality, cut coverage, monotonic clock &
/// temporal floor/ceiling bounds, RG-964 standing window & deadline, F12-2
/// unit exclusion, valid-time mode, and covering predicate completeness) is
/// verified by [`AdmittedPlan::validate_maintained_admission`].
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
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
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
pub struct MaintainedAdmissionEvidence {
    kind: MaintainedKind,
    scope: MaintainedScopeBinding,
    epochs_digest: [u8; 32],
    present_micros: i64,
    valid_until_micros: Option<i64>,
}

/// Proof-carrying token constructed only after full algebraic admission succeeds.
///
/// Fast paths (`MaintainedAnswers`, `RetainedPages`, `OrderedSeek`) take `&AdmittedPlan` so
/// serving without prior authoritative RTDB algebra admission is unrepresentable.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
pub struct AdmittedPlan {
    requested: RequestedProperties,
    eligible: Properties,
    maintained_scope: Option<MaintainedScopeBinding>,
}

/// Closed, disclosure-safe reason why execution fell back from an eligible fast path or router.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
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

/// Actual runtime source that produced an answer page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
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

/// Actual watch/view maintenance achieved during execution (distinct from static eligibility).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub enum AchievedMaintenance {
    NotMaintained,
    MaintainedDeltaHit,
    MaintainedRankedHit,
    SilenceCertified,
    WakeOnlyCertified,
    Rebaselined { reason: FallbackReason },
    RecomputedFallback { reason: FallbackReason },
}

/// Runtime execution facts observed when serving an admitted plan.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub struct ExecutionOutcome {
    pub source: ExecutionSource,
    pub approximation: Approximation,
    pub continuation: Continuation,
    pub maintenance: AchievedMaintenance,
    pub complete: bool,
    pub truncated: bool,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

impl MaintainedScopeBinding {
    pub closed spec fn read(self) -> [u8; 32] { self.read_digest }

    pub closed spec fn cut(self) -> u64 { self.cut_pos }

    pub closed spec fn authority(self) -> [u8; 32] { self.authority_epoch_digest }
}

impl MaintainedAdmissionEvidence {
    pub closed spec fn licenses(self) -> MaintainedKind { self.kind }

    pub closed spec fn bound_to(self) -> MaintainedScopeBinding { self.scope }

    pub closed spec fn epochs(self) -> [u8; 32] { self.epochs_digest }

    pub closed spec fn made_at(self) -> i64 { self.present_micros }

    pub closed spec fn ends(self) -> Option<i64> { self.valid_until_micros }
}

impl AdmittedPlan {
    pub closed spec fn wants(self) -> RequestedProperties { self.requested }

    pub closed spec fn holds(self) -> Properties { self.eligible }

    pub closed spec fn scoped(self) -> Option<MaintainedScopeBinding> { self.maintained_scope }
}

/// The digest was set.
pub open spec fn set(digest: [u8; 32]) -> bool { digest != ZERO_DIGEST }

/// The answer's properties allow a view of this kind.
pub open spec fn allows(held: Properties, kind: MaintainedKind) -> bool {
    match kind {
        MaintainedKind::PlainDelta => maintainable(held),
        MaintainedKind::GovernedDelta => governable(held),
        MaintainedKind::RankedTopK => rankable(held),
    }
}

/// The lookup, the view and the plan speak of one read at one cut under one authority.
pub open spec fn same_read(scope: MaintainedScopeBinding, check: MaintainedLiveCheck) -> bool {
    &&& scope == check.expected_scope
    &&& check.view_read_digest == scope.read()
    &&& check.view_authority_epoch_digest == scope.authority()
    &&& check.cut_pos == scope.cut()
}

/// The schema and program epochs are the same at the cut, at the live head and in the view.
pub open spec fn same_epochs(check: MaintainedLiveCheck) -> bool {
    &&& set(check.cut_epochs_digest)
    &&& check.cut_epochs_digest == check.live_head_epochs_digest
    &&& check.cut_epochs_digest == check.view_epochs_digest
}

/// The view holds the state of the cut, and nothing later.
pub open spec fn covers_the_cut(check: MaintainedLiveCheck) -> bool {
    &&& check.view_basis_pos <= check.cut_pos <= check.view_valid_through_pos
    &&& check.view_last_change_pos matches Some(at) ==> at <= check.cut_pos
}

/// No erasure can take a row out of the view, and the custody of its rows is that of the read.
pub open spec fn free_of_erasures(check: MaintainedLiveCheck) -> bool {
    !check.pending_erasure && !check.frame_has_erasure_units && check.view_unit_free && check.custody_matched
}

/// The reader still stands: before its deadline, and inside the window when one is asked for.
pub open spec fn stands(check: MaintainedLiveCheck) -> bool {
    &&& check.standing_until_micros matches Some(until) ==> check.present_micros < until
    &&& check.requires_standing_window ==> check.frame_age_micros < check.standing_window_micros
        && check.view_age_micros < check.standing_window_micros
}

/// The view is from the past, and time alone has not changed its answer.
pub open spec fn in_time(check: MaintainedLiveCheck) -> bool {
    &&& check.view_created_clock_micros <= check.present_micros
    &&& check.view_valid_from_floor_micros matches Some(floor) ==> floor <= check.present_micros
    &&& check.view_time_boundary_micros matches Some(boundary) ==> check.present_micros < boundary
}

/// A plan with these properties may answer from the view that the lookup saw.
pub open spec fn licensed(held: Properties, scope: MaintainedScopeBinding, check: MaintainedLiveCheck) -> bool {
    &&& allows(held, check.kind)
    &&& same_read(scope, check)
    &&& same_epochs(check)
    &&& covers_the_cut(check)
    &&& free_of_erasures(check)
    &&& check.valid_mode_matched
    &&& check.covering_predicates_complete
    &&& stands(check)
    &&& in_time(check)
    &&& obligations(held).requires_time_boundary ==> check.view_valid_from_floor_micros is Some
}

/// The lookup shows everything that the properties of the answer ask of a view.
pub open spec fn discharges(owed: GovernedMaintenanceObligations, scope: MaintainedScopeBinding, check: MaintainedLiveCheck) -> bool {
    &&& owed.requires_governed_evidence ==> check.custody_matched && check.view_authority_epoch_digest == scope.authority()
    &&& owed.requires_unit_exclusion ==> free_of_erasures(check)
    &&& owed.requires_time_boundary ==> check.view_valid_from_floor_micros is Some && in_time(check)
    &&& owed.requires_valid_time_mode ==> check.valid_mode_matched
}

/// An answer that a plain or a ranked view may serve asks nothing of the lookup.
pub proof fn a_shared_view_owes_nothing(held: Properties)
    requires maintainable(held) || rankable(held),
    ensures !obligations(held).requires_governed_evidence, !obligations(held).requires_time_boundary,
{
}

pub proof fn a_licensed_view_meets_what_it_owes(held: Properties, scope: MaintainedScopeBinding, check: MaintainedLiveCheck)
    requires licensed(held, scope, check),
    ensures discharges(obligations(held), scope, check),
{
}

pub open spec fn earlier(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if x <= y { x } else { y }),
        (Some(x), None) => Some(x),
        (None, _) => b,
    }
}

/// A bounded recall is delivered only where the caller allowed it.
pub open spec fn admissible(wanted: RequestedProperties, held: Properties) -> bool {
    &&& held.disclosure.clear_fields_only
    &&& held.approximation is RecallBounded ==> wanted.approximation is RecallBoundedAllowed && !wanted.paged
}

/// The answer has no further page.
pub open spec fn last_page(next: Continuation) -> bool { next is None || next is Forbidden }

/// The evidence is for a view of `kind`, for the read of the plan.
pub open spec fn accepted(plan: AdmittedPlan, evidence: MaintainedAdmissionEvidence, kind: MaintainedKind) -> bool {
    allows(plan.holds(), kind) && evidence.licenses() == kind && plan.scoped() == Some(evidence.bound_to())
}

/// The plan allows the source of the answer.
pub open spec fn may_serve(plan: AdmittedPlan, outcome: ExecutionOutcome) -> bool {
    match outcome.source {
        ExecutionSource::RetainedPageHit => retainable(plan.holds()),
        ExecutionSource::MaintainedDeltaHit(evidence) => accepted(plan, evidence, MaintainedKind::PlainDelta),
        ExecutionSource::MaintainedGovernedDeltaHit(evidence) => accepted(plan, evidence, MaintainedKind::GovernedDelta),
        ExecutionSource::MaintainedRankedHit(evidence) =>
            !(outcome.approximation is RecallBounded) && accepted(plan, evidence, MaintainedKind::RankedTopK),
        ExecutionSource::OrderedSeekPage => seekable(plan.holds()),
        ExecutionSource::SilenceCertified => !(outcome.approximation is RecallBounded)
            && !plan.holds().dependency.erasure_bound && !(plan.holds().dependency.maintenance is SnapshotOnly),
        _ => true,
    }
}

/// The maintenance that a delivery claims is that of its source.
pub open spec fn claims_its_source(source: ExecutionSource, claim: AchievedMaintenance) -> bool {
    &&& (claim is MaintainedDeltaHit) == (source is MaintainedDeltaHit || source is MaintainedGovernedDeltaHit)
    &&& (claim is MaintainedRankedHit) == (source is MaintainedRankedHit)
    &&& (claim is SilenceCertified) == (source is SilenceCertified)
}

pub open spec fn deliverable(plan: AdmittedPlan, outcome: ExecutionOutcome) -> bool {
    &&& outcome.approximation is RecallBounded ==>
        plan.wants().approximation is RecallBoundedAllowed && last_page(outcome.continuation)
    &&& plan.holds().continuation is Forbidden ==> last_page(outcome.continuation)
    &&& may_serve(plan, outcome)
    &&& claims_its_source(outcome.source, outcome.maintenance)
    &&& outcome.complete ==> !outcome.truncated && last_page(outcome.continuation)
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == (*left == *right)))]
fn same(left: &[u8; 32], right: &[u8; 32]) -> bool {
    let same = *left == *right;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { if same { assert(*left =~= *right); } }
    same
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == (bound matches Some(bound) && bound <= at)))]
const fn reached(bound: Option<i64>, at: i64) -> bool {
    match bound {
        Some(bound) => bound <= at,
        None => false,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == earlier(a, b)))]
const fn first(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match a {
        Some(x) => match b {
            Some(y) => if x <= y { a } else { b },
            None => a,
        },
        None => b,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == last_page(next)))]
const fn is_last(next: Continuation) -> bool { matches!(next, Continuation::None | Continuation::Forbidden) }

pub const ZERO_DIGEST: [u8; 32] = [
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
];

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl MaintainedScopeBinding {
    /// Construct a scope binding, refusing uninitialized all-zero digests.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out is Ok == (set(read_digest) && set(authority_epoch_digest)),
            out matches Ok(scope) ==> scope.read() == read_digest && scope.cut() == cut_pos && scope.authority() == authority_epoch_digest,
    ))]
    pub fn new(
        read_digest: [u8; 32],
        cut_pos: u64,
        authority_epoch_digest: [u8; 32],
    ) -> Result<Self, FastPathRefusal> {
        if same(&read_digest, &ZERO_DIGEST) || same(&authority_epoch_digest, &ZERO_DIGEST) {
            return Err(FastPathRefusal::ScopeUnbound);
        }
        Ok(Self { read_digest, cut_pos, authority_epoch_digest })
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.read()))]
    pub const fn read_digest(&self) -> [u8; 32] {
        self.read_digest
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.cut()))]
    pub const fn cut_pos(&self) -> u64 {
        self.cut_pos
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.authority()))]
    pub const fn authority_epoch_digest(&self) -> [u8; 32] {
        self.authority_epoch_digest
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == (*self == *other)))]
    fn equals(&self, other: &Self) -> bool {
        self.cut_pos == other.cut_pos && same(&self.read_digest, &other.read_digest)
            && same(&self.authority_epoch_digest, &other.authority_epoch_digest)
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl MaintainedAdmissionEvidence {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.licenses()))]
    pub const fn kind(&self) -> MaintainedKind {
        self.kind
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.bound_to()))]
    pub const fn scope(&self) -> MaintainedScopeBinding {
        self.scope
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.epochs()))]
    pub const fn epochs_digest(&self) -> [u8; 32] {
        self.epochs_digest
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.made_at()))]
    pub const fn present_micros(&self) -> i64 {
        self.present_micros
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.ends()))]
    pub const fn valid_until_micros(&self) -> Option<i64> {
        self.valid_until_micros
    }

    /// Project this validated evidence into the matching [`ExecutionSource`] variant.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == match self.licenses() {
            MaintainedKind::PlainDelta => ExecutionSource::MaintainedDeltaHit(self),
            MaintainedKind::GovernedDelta => ExecutionSource::MaintainedGovernedDeltaHit(self),
            MaintainedKind::RankedTopK => ExecutionSource::MaintainedRankedHit(self),
        }))]
    pub const fn execution_source(self) -> ExecutionSource {
        match self.kind {
            MaintainedKind::PlainDelta => ExecutionSource::MaintainedDeltaHit(self),
            MaintainedKind::GovernedDelta => ExecutionSource::MaintainedGovernedDeltaHit(self),
            MaintainedKind::RankedTopK => ExecutionSource::MaintainedRankedHit(self),
        }
    }

    /// Whether this evidence legally licenses `GroupStrategy::MaintainedDelta`
    /// over `props` in [`crate::planning::plan_group`].
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == (!(self.licenses() is RankedTopK) && allows(*props, self.licenses()))))]
    pub fn satisfies_group_properties(&self, props: &Properties) -> bool {
        match self.kind {
            MaintainedKind::PlainDelta => props.can_use_maintained_answers().is_ok(),
            MaintainedKind::GovernedDelta => props.check_governed_maintained_structure().is_ok(),
            MaintainedKind::RankedTopK => false,
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl ExecutionSource {
    /// Whether a delivery from this source may claim `maintenance`.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == claims_its_source(*self, maintenance)))]
    const fn is_claimed_as(&self, maintenance: AchievedMaintenance) -> bool {
        match self {
            Self::MaintainedDeltaHit(_) | Self::MaintainedGovernedDeltaHit(_) => {
                matches!(maintenance, AchievedMaintenance::MaintainedDeltaHit)
            },
            Self::MaintainedRankedHit(_) => matches!(maintenance, AchievedMaintenance::MaintainedRankedHit),
            Self::SilenceCertified => matches!(maintenance, AchievedMaintenance::SilenceCertified),
            Self::Fresh
            | Self::RetainedPageHit
            | Self::OrderedSeekPage
            | Self::RecomputedAfterMiss { .. }
            | Self::Rebaselined { .. }
            | Self::Restarted { .. } => !maintenance.is_direct_hit() && !matches!(maintenance, AchievedMaintenance::SilenceCertified),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl AchievedMaintenance {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == (self is MaintainedDeltaHit || self is MaintainedRankedHit)))]
    pub const fn is_direct_hit(&self) -> bool {
        matches!(self, Self::MaintainedDeltaHit | Self::MaintainedRankedHit)
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl AdmittedPlan {
    /// Admit `eligible` properties against caller `requested` intent, refusing any
    /// contradiction (such as recall-bounded eligibility when exact-only was requested,
    /// unclear fields, or paging an approximate ranking).
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out is Ok == admissible(requested, eligible),
            out matches Ok(plan) ==> plan.wants() == requested && plan.holds() == eligible && plan.scoped() is None,
    ))]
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
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out.wants() == self.wants() && out.holds() == self.holds(),
            out.scoped() == Some(scope),
    ))]
    pub fn bind_maintained_scope(self, scope: MaintainedScopeBinding) -> Self {
        Self { requested: self.requested, eligible: self.eligible, maintained_scope: Some(scope) }
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.scoped()))]
    pub const fn maintained_scope(&self) -> Option<MaintainedScopeBinding> {
        self.maintained_scope
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures *out == self.wants()))]
    pub const fn requested(&self) -> &RequestedProperties {
        &self.requested
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures *out == self.holds()))]
    pub const fn eligible(&self) -> &Properties {
        &self.eligible
    }

    /// Refine eligible properties after an additional admitted composition stage (such as
    /// `group_page_properties`) while preserving the original requested intent and bound scope.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out is Ok == admissible(self.wants(), eligible),
            out matches Ok(plan) ==> plan.wants() == self.wants() && plan.holds() == eligible && plan.scoped() == self.scoped(),
    ))]
    pub fn refine_eligible(self, eligible: Properties) -> Result<Self, CompositionRefusal> {
        let refined = Self::admit(self.requested, eligible)?;
        Ok(Self { requested: refined.requested, eligible: refined.eligible, maintained_scope: self.maintained_scope })
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out is Ok == retainable(self.holds())))]
    pub const fn can_use_retained_pages(&self) -> Result<(), FastPathRefusal> {
        self.eligible.can_use_retained_pages()
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out is Ok == maintainable(self.holds())))]
    pub const fn can_use_maintained_answers(&self) -> Result<(), FastPathRefusal> {
        self.eligible.can_use_maintained_answers()
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out is Ok == governable(self.holds()),
            out matches Ok(owed) ==> owed == obligations(self.holds()),
    ))]
    pub const fn check_governed_maintained_structure(
        &self,
    ) -> Result<GovernedMaintenanceObligations, FastPathRefusal> {
        self.eligible.check_governed_maintained_structure()
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out is Ok == seekable(self.holds())))]
    pub const fn can_use_ordered_seek(&self) -> Result<(), FastPathRefusal> {
        self.eligible.can_use_ordered_seek()
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out is Ok == rankable(self.holds())))]
    pub const fn can_use_ranked_top_k_maintenance(&self) -> Result<(), FastPathRefusal> {
        self.eligible.can_use_ranked_top_k_maintenance()
    }

    /// Whether the properties allow a view of this kind, and if so whether the view must bound the time it holds for.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out is Ok == allows(self.holds(), kind),
            out matches Ok(owed) ==> owed == obligations(self.holds()).requires_time_boundary,
    ))]
    fn owes_time_bound(&self, kind: MaintainedKind) -> Result<bool, FastPathRefusal> {
        match kind {
            MaintainedKind::PlainDelta => self.can_use_maintained_answers()?,
            MaintainedKind::GovernedDelta => {
                return Ok(self.check_governed_maintained_structure()?.requires_time_boundary);
            },
            MaintainedKind::RankedTopK => self.can_use_ranked_top_k_maintenance()?,
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { a_shared_view_owes_nothing(self.holds()); }
        Ok(false)
    }

    /// Validate live maintained lookup invariants against this admitted plan
    /// and its bound scope, producing scope-bound [`MaintainedAdmissionEvidence`]
    /// only when every algebraic, scope, 3-way epoch, cut-coverage, erasure,
    /// standing, valid-time, and monotonic-clock invariant holds.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out is Ok == (self.scoped() matches Some(scope) && licensed(self.holds(), scope, *check)),
            out matches Ok(evidence) ==> evidence.licenses() == check.kind && self.scoped() == Some(evidence.bound_to()),
            out matches Ok(evidence) ==> evidence.epochs() == check.live_head_epochs_digest && evidence.made_at() == check.present_micros,
            out matches Ok(evidence) ==> evidence.ends() == earlier(check.view_time_boundary_micros, check.standing_until_micros),
            out matches Ok(evidence) ==> (evidence.ends() matches Some(end) ==> evidence.made_at() < end),
    ))]
    pub fn validate_maintained_admission(
        &self,
        check: &MaintainedLiveCheck,
    ) -> Result<MaintainedAdmissionEvidence, FastPathRefusal> {
        let owes_time_bound = self.owes_time_bound(check.kind)?;

        let Some(plan_scope) = self.maintained_scope else {
            return Err(FastPathRefusal::ScopeUnbound);
        };
        if !plan_scope.equals(&check.expected_scope)
            || !same(&check.view_read_digest, &plan_scope.read_digest)
            || !same(&check.view_authority_epoch_digest, &plan_scope.authority_epoch_digest)
            || check.cut_pos != plan_scope.cut_pos
        {
            return Err(FastPathRefusal::ScopeMismatch);
        }

        if same(&check.cut_epochs_digest, &ZERO_DIGEST)
            || !same(&check.cut_epochs_digest, &check.live_head_epochs_digest)
            || !same(&check.cut_epochs_digest, &check.view_epochs_digest)
        {
            return Err(FastPathRefusal::EpochDrifted);
        }

        let changed_later = match check.view_last_change_pos {
            Some(at) => at > check.cut_pos,
            None => false,
        };
        if check.view_basis_pos > check.cut_pos || check.view_valid_through_pos < check.cut_pos || changed_later {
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

        if reached(check.standing_until_micros, check.present_micros) {
            return Err(FastPathRefusal::StandingLapsed);
        }
        if check.requires_standing_window
            && (check.frame_age_micros >= check.standing_window_micros
                || check.view_age_micros >= check.standing_window_micros)
        {
            return Err(FastPathRefusal::StandingLapsed);
        }

        let floor_reached = match check.view_valid_from_floor_micros {
            Some(floor) => floor <= check.present_micros,
            None => !owes_time_bound,
        };
        if check.present_micros < check.view_created_clock_micros
            || !floor_reached
            || reached(check.view_time_boundary_micros, check.present_micros)
        {
            return Err(FastPathRefusal::ClockBound);
        }

        Ok(MaintainedAdmissionEvidence {
            kind: check.kind,
            scope: plan_scope,
            epochs_digest: check.live_head_epochs_digest,
            present_micros: check.present_micros,
            valid_until_micros: first(check.view_time_boundary_micros, check.standing_until_micros),
        })
    }

    /// Whether the evidence is for a view of `kind` that this plan allows, and for the read that this plan is bound to.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out is Ok == accepted(*self, evidence, kind)))]
    fn accept(&self, evidence: MaintainedAdmissionEvidence, kind: MaintainedKind) -> Result<(), FastPathRefusal> {
        self.owes_time_bound(kind)?;
        if !evidence.kind.same_as(kind) {
            return Err(FastPathRefusal::ScopeMismatch);
        }
        match self.maintained_scope {
            Some(scope) => if scope.equals(&evidence.scope) { Ok(()) } else { Err(FastPathRefusal::ScopeMismatch) },
            None => Err(FastPathRefusal::ScopeUnbound),
        }
    }

    /// Whether the plan allows the source that the answer comes from.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out is Ok == may_serve(*self, *outcome)))]
    fn check_source(&self, outcome: &ExecutionOutcome) -> Result<(), CompositionRefusal> {
        let allowed = match outcome.source {
            ExecutionSource::RetainedPageHit => self.can_use_retained_pages(),
            ExecutionSource::MaintainedDeltaHit(evidence) => self.accept(evidence, MaintainedKind::PlainDelta),
            ExecutionSource::MaintainedGovernedDeltaHit(evidence) => self.accept(evidence, MaintainedKind::GovernedDelta),
            ExecutionSource::MaintainedRankedHit(evidence) => {
                if outcome.approximation.is_recall_bounded() {
                    return Err(CompositionRefusal::ApproximateNotAllowed);
                }
                self.accept(evidence, MaintainedKind::RankedTopK)
            },
            ExecutionSource::OrderedSeekPage => self.can_use_ordered_seek(),
            ExecutionSource::SilenceCertified => {
                if outcome.approximation.is_recall_bounded() {
                    return Err(CompositionRefusal::ApproximateNotAllowed);
                }
                if self.eligible.dependency.erasure_bound {
                    return Err(CompositionRefusal::ErasureUnitUnsafe);
                }
                if matches!(self.eligible.dependency.maintenance, Maintenance::SnapshotOnly) {
                    return Err(CompositionRefusal::InconsistentDelivery);
                }
                Ok(())
            },
            ExecutionSource::Fresh
            | ExecutionSource::RecomputedAfterMiss { .. }
            | ExecutionSource::Rebaselined { .. }
            | ExecutionSource::Restarted { .. } => Ok(()),
        };
        match allowed {
            Ok(()) => Ok(()),
            Err(refusal) => Err(refusal.into_composition_refusal()),
        }
    }

    /// Refuses an outcome that the plan does not allow or that contradicts itself: a bounded recall nobody asked for, a next
    /// page where none may follow, a source without its evidence, or a claim of maintenance that the source did not make.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out is Ok == deliverable(*self, *outcome)))]
    pub fn check_delivery(&self, outcome: &ExecutionOutcome) -> Result<(), CompositionRefusal> {
        let last = is_last(outcome.continuation);
        if outcome.approximation.is_recall_bounded() && !(self.requested.approximation.allows_approximate() && last) {
            return Err(CompositionRefusal::ApproximateNotAllowed);
        }
        if matches!(self.eligible.continuation, Continuation::Forbidden) && !last {
            return Err(CompositionRefusal::ErasureUnitUnsafe);
        }
        self.check_source(outcome)?;
        if !outcome.source.is_claimed_as(outcome.maintenance) || (outcome.complete && (outcome.truncated || !last)) {
            return Err(CompositionRefusal::InconsistentDelivery);
        }
        Ok(())
    }
}
