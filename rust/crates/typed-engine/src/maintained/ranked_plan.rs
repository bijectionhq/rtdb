//! Which ranked reads a bounded window may maintain, how large that window may be, and why one asks for a refill.
//!
//! The Verus area is `ranked_plan`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_typed_model::{read::ExactFallback, request_limit::ranked_window};

/// Maximum retained entries (`limit + lookahead`) one bounded top-k operator holds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_MAINTAINED_TOP_K: usize = 5_120;

/// Why a bounded top-k maintainer cannot step incrementally and requires native recomputation/refill.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RefillReason {
    /// Deletions emptied the lookahead buffer below `limit` while unseen entries exist beyond `cutoff`.
    LookaheadExhausted,
    /// A resident entry's score moved at or past `cutoff`, leaving fewer than `limit` certified entries.
    ScoreDropBelowCutoff,
    /// Retained state exceeded the operator's memory ceiling.
    MemoryBound,
    /// An erasure closure or unit-bearing write invalidated retained state (unit-exclusion rule).
    ErasureInvalidated,
    /// A database restore ended the stream's baseline.
    RestoreInvalidated,
    /// BM25 corpus-wide statistics (`N`, `length`, `df`) shifted while unseen candidates or published epochs prevent sound incremental rescoring.
    CorpusStatsDrifted,
    /// Table generation, index projection identity, or schema changed.
    IndexVersionChanged,
    /// A learned vector router lifecycle or calibration epoch changed.
    RouterCalibrated,
    /// A fused leg shift or cross-leg vector distance ceiling requires native recomputation.
    FusedRankShift,
    /// A joined partner table mutation may admit or disqualify ranked hits.
    PartnerMutation,
    /// A left ranked mutation introduced a non-null join key whose partner rows are not cached locally.
    PartnerKeyUncached,
    /// An unseen row change lacked the prior row image needed to maintain exact counters or corpus statistics.
    MissingPriorImage,
    /// A ranked equality key has no valid representation in the partner index.
    InvalidJoinKey,
    /// A row of the search holds a vector without a direction. The native search refuses it, so no maintained answer omits it.
    UndirectedVector,
    /// The initial seed had duplicate keys or an invalid cutoff ordering.
    InvalidSeed,
    /// The operator was already poisoned by an earlier refill/refusal and must be discarded.
    Poisoned,
}

/// Classification of a ranked or spatial query's incremental watch semantics,
/// explicitly separating bounded maintained answers from wake-only witnesses
/// and recomputed approximate plans.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RankedMaintenance {
    /// Exact row-local ranking maintained with a bounded lookahead buffer (`limit + lookahead`).
    MaintainedTopK { limit: usize, lookahead: usize },
    /// Narrowed dependency witness only; wakes the watcher to recompute natively at the new cut.
    /// `calibrated` is true iff router lifecycle and calibration commits must wake watchers.
    WakeOnlyWitness { calibrated: bool },
    /// Full native recomputation on wake; never claims silent maintenance or unsupported recall.
    /// Structurally disjoint from `ExactFallback`: `approximate == true` always.
    RecomputeOnly { approximate: bool, calibrated: bool },
}

/// Logical ranked query family passed to [`classify_ranked_maintenance`].
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RankedPlanKind {
    /// BM25 text ranking: scores depend on corpus statistics (`N`, `avgdl`, `df`).
    Text,
    /// Explicitly exact vector ranking (`Nearness::Exact` or `recall == 1.0`).
    VectorExact,
    /// Approximate request answered exactly by fallback (`ReaderScope` or `NoActiveRouter`).
    VectorExactFallback(ExactFallback),
    /// Approximate vector ranking served via learned router cells (`exact == false`).
    VectorApproximate,
    /// Exact spatial distance ranking (`Near` / `Knn`).
    SpatialDistance,
    /// Exact spatial region ordering (`Within` / `Intersects`).
    SpatialRegion,
    /// Multi-component fusion (`Shape::Fuse`).
    Fused {
        has_approximate_vector: bool,
        has_router_dependent_vector: bool,
    },
}

/// Eligibility inputs for classifying a ranked/spatial watch plan.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RankedPlanEligibility {
    pub kind: RankedPlanKind,
    pub limit: usize,
    pub lookahead: usize,
    /// True iff the plan is a single-read, atemporal, non-custody, non-expiring,
    /// non-paged selection whose row scores are computable from admitted row images.
    pub row_local_eligible: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The plan ranks by a learned router, so its answer is approximate.
pub open spec fn approximate(kind: RankedPlanKind) -> bool {
    match kind {
        RankedPlanKind::VectorApproximate => true,
        RankedPlanKind::Fused { has_approximate_vector, .. } => has_approximate_vector,
        _ => false,
    }
}

/// The plan is exact only until a router becomes active.
pub open spec fn awaits_a_router(kind: RankedPlanKind) -> bool {
    match kind {
        RankedPlanKind::VectorExactFallback(reason) => reason is NoActiveRouter,
        RankedPlanKind::Fused { has_approximate_vector, has_router_dependent_vector } =>
            !has_approximate_vector && has_router_dependent_vector,
        _ => false,
    }
}

/// The window holds the list and some rows past it, and is no larger than an operator may keep.
pub open spec fn bounded(limit: usize, lookahead: usize) -> bool {
    0 < limit && 0 < lookahead && limit + lookahead <= MAX_MAINTAINED_TOP_K
}

/// The plan's scores come from the rows that the reader is shown, whole.
pub open spec fn maintainable(plan: RankedPlanEligibility) -> bool {
    &&& !approximate(plan.kind) && !awaits_a_router(plan.kind)
    &&& !(plan.kind is VectorExactFallback)
    &&& plan.row_local_eligible && bounded(plan.limit, plan.lookahead)
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RefillReason {
    /// Whether a caller may attempt bounded in-place native refill after this reason
    /// (as opposed to mandatory full rebaseline or invalidation).
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (self is LookaheadExhausted || self is ScoreDropBelowCutoff || self is CorpusStatsDrifted
                || self is FusedRankShift || self is PartnerKeyUncached),
            out ==> !(self is ErasureInvalidated || self is RestoreInvalidated || self is Poisoned),
    ))]
    pub const fn is_refillable(self) -> bool {
        matches!(
            self,
            Self::LookaheadExhausted
                | Self::ScoreDropBelowCutoff
                | Self::CorpusStatsDrifted
                | Self::FusedRankShift
                | Self::PartnerKeyUncached
        )
    }
}

/// The entries that a window keeps, or `None` past the most that an operator may keep.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (if limit + lookahead <= MAX_MAINTAINED_TOP_K { Some((limit + lookahead) as usize) } else { None }),
))]
pub(super) fn kept_window(limit: usize, lookahead: usize) -> Option<usize> {
    match ranked_window(limit, lookahead) {
        Some((kept, _)) => if kept <= MAX_MAINTAINED_TOP_K { Some(kept) } else { None },
        None => None,
    }
}

/// Refuses a window without a list or without rows past it, and one that is too large.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok == bounded(limit, lookahead),
))]
pub(super) fn check_window(limit: usize, lookahead: usize) -> Result<(), RefillReason> {
    if limit == 0 || lookahead == 0 {
        return Err(RefillReason::InvalidSeed);
    }
    match kept_window(limit, lookahead) {
        Some(_) => Ok(()),
        None => Err(RefillReason::MemoryBound),
    }
}

/// Classify a ranked/spatial plan into maintained top-k, wake-only witness, or recompute-only.
///
/// Laws enforced:
/// - Approximate vector plans (`VectorApproximate`) and fused plans with any approximate
///   vector component ALWAYS return `RecomputeOnly { approximate: true, calibrated: true }`,
///   never `MaintainedTopK`.
/// - `VectorExactFallback(ExactFallback::ReaderScope)` stays `WakeOnlyWitness { calibrated: false }`
///   because per-row label visibility prevents raw-feed silent maintenance and no router can serve it.
/// - `VectorExactFallback(ExactFallback::NoActiveRouter)` and fused plans with any router-dependent
///   vector leg stay `WakeOnlyWitness { calibrated: true }` because a future router activation changes
///   the read into approximate calibrated ANN.
/// - Explicitly exact `VectorExact`, pattern-free `Text`, all-exact non-router-dependent `Fused`,
///   and exact `SpatialDistance`/`SpatialRegion` plans are eligible for `MaintainedTopK` when
///   `row_local_eligible && limit > 0 && lookahead > 0 && limit + lookahead <= MAX_MAINTAINED_TOP_K`,
///   otherwise `WakeOnlyWitness { calibrated: false }`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (if approximate(plan.kind) {
            RankedMaintenance::RecomputeOnly { approximate: true, calibrated: true }
        } else if maintainable(plan) {
            RankedMaintenance::MaintainedTopK { limit: plan.limit, lookahead: plan.lookahead }
        } else {
            RankedMaintenance::WakeOnlyWitness { calibrated: awaits_a_router(plan.kind) }
        }),
))]
pub fn classify_ranked_maintenance(plan: RankedPlanEligibility) -> RankedMaintenance {
    let recomputed = RankedMaintenance::RecomputeOnly { approximate: true, calibrated: true };
    match plan.kind {
        RankedPlanKind::VectorApproximate => return recomputed,
        RankedPlanKind::Fused { has_approximate_vector, has_router_dependent_vector } => {
            if has_approximate_vector { return recomputed; }
            if has_router_dependent_vector { return RankedMaintenance::WakeOnlyWitness { calibrated: true }; }
        }
        RankedPlanKind::VectorExactFallback(ExactFallback::ReaderScope) => {
            return RankedMaintenance::WakeOnlyWitness { calibrated: false };
        }
        RankedPlanKind::VectorExactFallback(ExactFallback::NoActiveRouter) => {
            return RankedMaintenance::WakeOnlyWitness { calibrated: true };
        }
        RankedPlanKind::VectorExact
        | RankedPlanKind::Text
        | RankedPlanKind::SpatialDistance
        | RankedPlanKind::SpatialRegion => {}
    }
    if plan.row_local_eligible && check_window(plan.limit, plan.lookahead).is_ok() {
        RankedMaintenance::MaintainedTopK { limit: plan.limit, lookahead: plan.lookahead }
    } else {
        RankedMaintenance::WakeOnlyWitness { calibrated: false }
    }
}
