//! Which access answers a section scan, a ranked read or a section page, and what its receipt tells of the others.
//!
//! These steps read admitted properties and the indexes that stand at the cut. They choose, and `sections` runs the
//! choice and hides from a restricted reader what it may not see.
//! The Verus area is `plan_properties`.

#![allow(unexpected_cfgs)]

use rtdb_typed_plan::{
    algebra::Properties,
    planning::{PhysicalStrategy, RejectionReason, SelectionBasis},
    ExactFallback,
};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Physical scan strategy selected for one admitted single-table read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ScanPlan {
    NoAccess,
    UnitsSeek,
    OrderedIndexRows,
    OrderedIndexAggregate,
    PrimaryColumnar,
    OrderedIndexSeek,
    PartitionScan,
    WholeTableScan,
}

/// Legal and declarative inputs to unified single-table scan planning.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// Which ranking operator family is being planned.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RankKind {
    Vector,
    SpatialRegion,
    SpatialDistance,
    TextBm25,
    Fused,
}

/// Physical execution strategy for one ranked read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RankStrategy {
    VectorApproximate,
    VectorExact { exact_fallback: Option<ExactFallback> },
    SpatialRegionLeafOrder,
    SpatialDistanceRings,
    TextBm25,
    FusedComponents,
}

/// Legal, scope admission, router, and continuation inputs to unified ranking planning.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RankPlanInputs<'a> {
    pub kind: RankKind,
    pub properties: &'a Properties,
    pub allow_cost_alternatives: bool,
    pub exact_requested: bool,
    pub empty_places: bool,
    pub has_active_router: bool,
    pub router_forced_exact: bool,
}

/// An access that was not taken, and why.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Rejected {
    pub strategy: PhysicalStrategy,
    pub reason: RejectionReason,
}

/// A plan with all that its receipt can tell, before the scope of the reader hides any of it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Choice<T> {
    pub plan: T,
    pub chosen: PhysicalStrategy,
    pub basis: SelectionBasis,
    /// The index that could not serve this read.
    pub passed: Option<Rejected>,
    /// The legal access that costs more than the chosen one.
    pub dearer: Option<Rejected>,
}

/// What a page reads, as far as the choice of its operator goes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PageShape {
    Describe,
    Rows,
    /// A ranking, a series or a total, which its own index section answers.
    Section,
    /// A count, a fold or a page of units, which the postings of a unit answer where there is one.
    Folded,
    /// Several sources, which are no page.
    Joined,
}

/// The operator that answers one section page.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PageAccess<Unit, Ordered> {
    Describe,
    PrimaryRows,
    SpatialFilter,
    Units(Unit),
    Ordered(Ordered),
    Section,
    Scalar,
}

/// Why a page cannot run on its operator.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OrderRefusal {
    UncoveredGroups,
    UnorderedCursor,
}

/// Decision verdict for the ordered-index branch of `plan_scan`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ScanOrderedVerdict {
    Skip,
    UnitFilter,
    Staged,
    ReadsExpiry,
    DisallowedScope,
    UseOrdered,
    MissingIndex,
}

/// Decision verdict for `plan_rank` on `RankKind::Vector`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum VectorRankVerdict {
    ExactRequested,
    DisallowedByScope,
    EmptyPlaces,
    NoActiveRouter,
    Approximate,
}

/// Decides the ordered-index branch of `plan_scan` before falling back to unit/columnar/place scans.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Skip <==> !is_rows_or_agg,
        out is UnitFilter <==> (is_rows_or_agg && has_unit_filter),
        out is Staged <==> (is_rows_or_agg && !has_unit_filter && staged),
        out is ReadsExpiry <==> (is_rows_or_agg && !has_unit_filter && !staged && reads_expiry),
        out is DisallowedScope <==> (is_rows_or_agg && !has_unit_filter && !staged && !reads_expiry && !clear_fields_only),
        out is UseOrdered <==> (is_rows_or_agg && !has_unit_filter && !staged && !reads_expiry && clear_fields_only && has_plan),
        out is MissingIndex <==> (is_rows_or_agg && !has_unit_filter && !staged && !reads_expiry && clear_fields_only && !has_plan),
))]
pub fn scan_ordered_verdict(
    is_rows_or_agg: bool,
    has_unit_filter: bool,
    staged: bool,
    reads_expiry: bool,
    clear_fields_only: bool,
    has_plan: bool,
) -> ScanOrderedVerdict {
    if !is_rows_or_agg {
        ScanOrderedVerdict::Skip
    } else if has_unit_filter {
        ScanOrderedVerdict::UnitFilter
    } else if staged {
        ScanOrderedVerdict::Staged
    } else if reads_expiry {
        ScanOrderedVerdict::ReadsExpiry
    } else if !clear_fields_only {
        ScanOrderedVerdict::DisallowedScope
    } else if has_plan {
        ScanOrderedVerdict::UseOrdered
    } else {
        ScanOrderedVerdict::MissingIndex
    }
}

/// Decides the physical vector ranking strategy for `plan_rank`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ExactRequested <==> exact_requested,
        out is DisallowedByScope <==> (!exact_requested && (per_row || !clear_fields_only)),
        out is EmptyPlaces <==> (!exact_requested && !per_row && clear_fields_only && empty_places),
        out is NoActiveRouter <==> (!exact_requested && !per_row && clear_fields_only && !empty_places && (router_forced_exact || !has_active_router)),
        out is Approximate <==> (!exact_requested && !per_row && clear_fields_only && !empty_places && !router_forced_exact && has_active_router),
))]
pub fn vector_rank_verdict(
    exact_requested: bool,
    per_row: bool,
    clear_fields_only: bool,
    empty_places: bool,
    router_forced_exact: bool,
    has_active_router: bool,
) -> VectorRankVerdict {
    if exact_requested {
        VectorRankVerdict::ExactRequested
    } else if per_row || !clear_fields_only {
        VectorRankVerdict::DisallowedByScope
    } else if empty_places {
        VectorRankVerdict::EmptyPlaces
    } else if router_forced_exact || !has_active_router {
        VectorRankVerdict::NoActiveRouter
    } else {
        VectorRankVerdict::Approximate
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// An ordered index holds the whole answer: nothing staged, nothing that expires and no field withheld.
pub open spec fn index_answers(inputs: ScanPlanInputs<'_>) -> bool {
    &&& (inputs.is_rows_shape || inputs.is_aggregate_shape)
    &&& !inputs.has_unit_filter
    &&& !inputs.staged
    &&& !inputs.reads_expiry
    &&& inputs.properties.access_predicate.clear_fields_only
    &&& (if inputs.is_aggregate_shape { inputs.has_ordered_aggregate_plan } else { inputs.has_ordered_rows_plan })
}

/// The strategy that runs a scan plan.
pub open spec fn runs(plan: ScanPlan) -> PhysicalStrategy {
    match plan {
        ScanPlan::NoAccess => PhysicalStrategy::NoAccess,
        ScanPlan::UnitsSeek => PhysicalStrategy::UnitsSeek,
        ScanPlan::OrderedIndexRows | ScanPlan::OrderedIndexSeek => PhysicalStrategy::OrderedIndexSeek,
        ScanPlan::OrderedIndexAggregate => PhysicalStrategy::GroupIndexOnly,
        ScanPlan::PrimaryColumnar => PhysicalStrategy::PrimaryColumnarScan,
        ScanPlan::PartitionScan => PhysicalStrategy::PartitionScan,
        ScanPlan::WholeTableScan => PhysicalStrategy::WholeTableScan,
    }
}

/// The scan that needs no index.
pub open spec fn unindexed(every_place: bool) -> PhysicalStrategy {
    if every_place { PhysicalStrategy::WholeTableScan } else { PhysicalStrategy::PartitionScan }
}

/// Why a ranking that allowed an approximation is exact. A read of no places blames nobody.
pub open spec fn exact_because(inputs: RankPlanInputs<'_>) -> Option<ExactFallback> {
    let access = inputs.properties.access_predicate;
    if inputs.exact_requested || inputs.empty_places { None }
    else if access.row_filtered || !access.clear_fields_only { Some(ExactFallback::ReaderScope) }
    else { Some(ExactFallback::NoActiveRouter) }
}

/// A router may answer: the caller takes an approximation, sees every row and field, and a router stands at its places.
pub open spec fn router_answers(inputs: RankPlanInputs<'_>) -> bool {
    &&& !inputs.exact_requested
    &&& !inputs.properties.access_predicate.row_filtered
    &&& inputs.properties.access_predicate.clear_fields_only
    &&& !inputs.empty_places
    &&& !inputs.router_forced_exact
    &&& inputs.has_active_router
}

/// What a ranking of vectors tells: a router answers wherever one may, and an exact ranking says why there was none.
pub open spec fn told_of_vectors(inputs: RankPlanInputs<'_>, out: Choice<RankStrategy>) -> bool {
    let access = inputs.properties.access_predicate;
    let refused = inputs.exact_requested || access.row_filtered || !access.clear_fields_only;
    &&& out.plan == (if router_answers(inputs) { RankStrategy::VectorApproximate }
        else { RankStrategy::VectorExact { exact_fallback: exact_because(inputs) } })
    &&& out.chosen == (if router_answers(inputs) { PhysicalStrategy::RankVectorApproximate }
        else { PhysicalStrategy::RankVectorExact })
    &&& out.basis == (if router_answers(inputs) { SelectionBasis::DeclarativePreference }
        else if refused { SelectionBasis::OnlyLegalCandidate }
        else if inputs.empty_places { SelectionBasis::CompleteZero }
        else { SelectionBasis::DeterministicFallback })
    &&& out.passed == (if router_answers(inputs) || (!refused && inputs.empty_places) { None } else {
        Some(Rejected {
            strategy: PhysicalStrategy::RankVectorApproximate,
            reason: if inputs.exact_requested { RejectionReason::RequiresExactAnswer }
                else if refused { RejectionReason::DisallowedByScope }
                else { RejectionReason::NoActiveRouter },
        })
    })
    &&& out.dearer == (if router_answers(inputs) {
        Some(Rejected { strategy: PhysicalStrategy::RankVectorExact, reason: RejectionReason::HigherEstimatedCost })
    } else { None })
}

/// The operator of a page by its shape alone. Shapes that read more than one source have none.
pub open spec fn by_shape<Unit, Ordered>(shape: PageShape, unit: Option<Unit>) -> Option<PageAccess<Unit, Ordered>> {
    match shape {
        PageShape::Describe => Some(PageAccess::Describe),
        PageShape::Rows => Some(PageAccess::PrimaryRows),
        PageShape::Section => Some(PageAccess::Section),
        PageShape::Folded => match unit {
            Some(unit) => Some(PageAccess::Units(unit)),
            None => Some(PageAccess::Scalar),
        },
        PageShape::Joined => None,
    }
}

}

/// The ordered index that did not serve a scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (verdict is Skip || verdict is UseOrdered),
        out matches Some(index) ==> index.strategy
            == (if aggregate { PhysicalStrategy::GroupIndexOnly } else { PhysicalStrategy::OrderedIndexSeek }),
        out matches Some(index) ==> (index.reason is HigherEstimatedCost <==> verdict is UnitFilter),
        out matches Some(index) ==> (index.reason is StagedOverlayPresent <==> verdict is Staged),
        out matches Some(index) ==> (index.reason is ExpiryProjectionRequired <==> verdict is ReadsExpiry),
        out matches Some(index) ==> (index.reason is DisallowedByScope <==> verdict is DisallowedScope),
        out matches Some(index) ==> (index.reason is MissingIndex <==> verdict is MissingIndex),
))]
pub fn passed_index(verdict: ScanOrderedVerdict, aggregate: bool) -> Option<Rejected> {
    let reason = match verdict {
        ScanOrderedVerdict::Skip | ScanOrderedVerdict::UseOrdered => return None,
        ScanOrderedVerdict::UnitFilter => RejectionReason::HigherEstimatedCost,
        ScanOrderedVerdict::Staged => RejectionReason::StagedOverlayPresent,
        ScanOrderedVerdict::ReadsExpiry => RejectionReason::ExpiryProjectionRequired,
        ScanOrderedVerdict::DisallowedScope => RejectionReason::DisallowedByScope,
        ScanOrderedVerdict::MissingIndex => RejectionReason::MissingIndex,
    };
    let strategy = if aggregate { PhysicalStrategy::GroupIndexOnly } else { PhysicalStrategy::OrderedIndexSeek };
    Some(Rejected { strategy, reason })
}

/// Chooses the access of a section scan. Nothing is read where no place is admitted. An ordered index that holds the whole
/// answer comes first, then the units of a filter, the primary columns of a page of rows, a secondary seek and a scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.plan == (
            if inputs.empty_places { ScanPlan::NoAccess }
            else if index_answers(inputs) {
                if inputs.is_aggregate_shape { ScanPlan::OrderedIndexAggregate } else { ScanPlan::OrderedIndexRows }
            }
            else if inputs.has_unit_filter { ScanPlan::UnitsSeek }
            else if inputs.is_rows_shape && inputs.has_primary_columnar_plan { ScanPlan::PrimaryColumnar }
            else if inputs.every_place { ScanPlan::WholeTableScan }
            else if inputs.has_secondary_ordered_seek { ScanPlan::OrderedIndexSeek }
            else { ScanPlan::PartitionScan }),
        out.chosen == runs(out.plan),
        out.basis is CompleteZero <==> inputs.empty_places,
        out.basis is OnlyLegalCandidate <==> (!inputs.empty_places && out.passed is None && out.dearer is None),
        out.basis is DeterministicFallback <==> (
            (out.plan is PartitionScan || out.plan is WholeTableScan) && (out.passed is Some || out.dearer is Some)),
        !(out.basis is CostEstimated) && !(out.basis is AdaptiveRuntime),
        out.passed is Some <==> (
            !inputs.empty_places && (inputs.is_rows_shape || inputs.is_aggregate_shape) && !index_answers(inputs)),
        out.passed matches Some(index) ==> index.strategy
            == (if inputs.is_aggregate_shape { PhysicalStrategy::GroupIndexOnly } else { PhysicalStrategy::OrderedIndexSeek }),
        out.passed matches Some(index) ==> index.reason == (
            if inputs.has_unit_filter { RejectionReason::HigherEstimatedCost }
            else if inputs.staged { RejectionReason::StagedOverlayPresent }
            else if inputs.reads_expiry { RejectionReason::ExpiryProjectionRequired }
            else if !inputs.properties.access_predicate.clear_fields_only { RejectionReason::DisallowedByScope }
            else { RejectionReason::MissingIndex }),
        out.dearer is Some <==> (
            out.plan is OrderedIndexRows || out.plan is OrderedIndexAggregate || out.plan is UnitsSeek
            || out.plan is OrderedIndexSeek || (out.plan is WholeTableScan && inputs.has_secondary_ordered_seek)),
        out.dearer matches Some(other) ==> other.reason is HigherEstimatedCost,
        out.dearer matches Some(other) ==> other.strategy == (
            if out.plan is WholeTableScan { PhysicalStrategy::OrderedIndexSeek } else { unindexed(inputs.every_place) }),
))]
#[allow(clippy::manual_map)] // The contract needs the explicit match.
pub fn scan_choice(inputs: ScanPlanInputs<'_>) -> Choice<ScanPlan> {
    if inputs.empty_places {
        return Choice {
            plan: ScanPlan::NoAccess, chosen: PhysicalStrategy::NoAccess, basis: SelectionBasis::CompleteZero,
            passed: None, dearer: None,
        };
    }
    let has_plan = if inputs.is_aggregate_shape { inputs.has_ordered_aggregate_plan } else { inputs.has_ordered_rows_plan };
    let verdict = scan_ordered_verdict(
        inputs.is_rows_shape || inputs.is_aggregate_shape, inputs.has_unit_filter, inputs.staged, inputs.reads_expiry,
        inputs.properties.access_predicate.clear_fields_only, has_plan,
    );
    let passed = passed_index(verdict, inputs.is_aggregate_shape);
    let scan = if inputs.every_place { PhysicalStrategy::WholeTableScan } else { PhysicalStrategy::PartitionScan };
    let (plan, chosen, dearer) = if matches!(verdict, ScanOrderedVerdict::UseOrdered) {
        if inputs.is_aggregate_shape {
            (ScanPlan::OrderedIndexAggregate, PhysicalStrategy::GroupIndexOnly, Some(scan))
        } else {
            (ScanPlan::OrderedIndexRows, PhysicalStrategy::OrderedIndexSeek, Some(scan))
        }
    } else if inputs.has_unit_filter {
        (ScanPlan::UnitsSeek, PhysicalStrategy::UnitsSeek, Some(scan))
    } else if inputs.is_rows_shape && inputs.has_primary_columnar_plan {
        (ScanPlan::PrimaryColumnar, PhysicalStrategy::PrimaryColumnarScan, None)
    } else if inputs.every_place {
        let seek = if inputs.has_secondary_ordered_seek { Some(PhysicalStrategy::OrderedIndexSeek) } else { None };
        (ScanPlan::WholeTableScan, scan, seek)
    } else if inputs.has_secondary_ordered_seek {
        (ScanPlan::OrderedIndexSeek, PhysicalStrategy::OrderedIndexSeek, Some(scan))
    } else {
        (ScanPlan::PartitionScan, scan, None)
    };
    let basis = match plan {
        ScanPlan::PartitionScan | ScanPlan::WholeTableScan => {
            if passed.is_none() && dearer.is_none() {
                SelectionBasis::OnlyLegalCandidate
            } else {
                SelectionBasis::DeterministicFallback
            }
        }
        _ => SelectionBasis::DeclarativePreference,
    };
    let dearer = match dearer {
        Some(strategy) => Some(Rejected { strategy, reason: RejectionReason::HigherEstimatedCost }),
        None => None,
    };
    Choice { plan, chosen, basis, passed, dearer }
}

/// Chooses between the routers and an exact ranking of vectors.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        told_of_vectors(inputs, out),
))]
#[allow(clippy::manual_map)] // The contract needs the explicit match.
pub fn vector_choice(inputs: RankPlanInputs<'_>) -> Choice<RankStrategy> {
    let access = &inputs.properties.access_predicate;
    let verdict = vector_rank_verdict(
        inputs.exact_requested, access.row_filtered, access.clear_fields_only, inputs.empty_places,
        inputs.router_forced_exact, inputs.has_active_router,
    );
    let (exact_fallback, basis, reason) = match verdict {
        VectorRankVerdict::Approximate => {
            return Choice {
                plan: RankStrategy::VectorApproximate, chosen: PhysicalStrategy::RankVectorApproximate,
                basis: SelectionBasis::DeclarativePreference, passed: None,
                dearer: Some(Rejected {
                    strategy: PhysicalStrategy::RankVectorExact, reason: RejectionReason::HigherEstimatedCost,
                }),
            };
        }
        VectorRankVerdict::ExactRequested => {
            (None, SelectionBasis::OnlyLegalCandidate, Some(RejectionReason::RequiresExactAnswer))
        }
        VectorRankVerdict::DisallowedByScope => {
            let fallback = if inputs.empty_places { None } else { Some(ExactFallback::ReaderScope) };
            (fallback, SelectionBasis::OnlyLegalCandidate, Some(RejectionReason::DisallowedByScope))
        }
        VectorRankVerdict::EmptyPlaces => (None, SelectionBasis::CompleteZero, None),
        VectorRankVerdict::NoActiveRouter => (
            Some(ExactFallback::NoActiveRouter), SelectionBasis::DeterministicFallback, Some(RejectionReason::NoActiveRouter),
        ),
    };
    let passed = match reason {
        Some(reason) => Some(Rejected { strategy: PhysicalStrategy::RankVectorApproximate, reason }),
        None => None,
    };
    Choice {
        plan: RankStrategy::VectorExact { exact_fallback }, chosen: PhysicalStrategy::RankVectorExact, basis, passed,
        dearer: None,
    }
}

/// Chooses the ranking of one read. Only vectors have more than one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        inputs.kind is Vector ==> told_of_vectors(inputs, out),
        inputs.kind is SpatialRegion <==> out.plan is SpatialRegionLeafOrder,
        inputs.kind is SpatialDistance <==> out.plan is SpatialDistanceRings,
        inputs.kind is TextBm25 <==> out.plan is TextBm25,
        inputs.kind is Fused <==> out.plan is FusedComponents,
        inputs.kind is SpatialRegion <==> out.chosen is RankSpatialRegion,
        inputs.kind is SpatialDistance <==> out.chosen is RankSpatialDistance,
        inputs.kind is TextBm25 <==> out.chosen is RankTextBm25,
        inputs.kind is Fused <==> out.chosen is RankFused,
        !(inputs.kind is Vector) ==> out.passed is None && out.dearer is None && out.basis
            == (if inputs.kind is Fused { SelectionBasis::DeclarativePreference } else { SelectionBasis::OnlyLegalCandidate }),
))]
pub fn rank_choice(inputs: RankPlanInputs<'_>) -> Choice<RankStrategy> {
    let (plan, chosen, basis) = match inputs.kind {
        RankKind::Vector => return vector_choice(inputs),
        RankKind::SpatialRegion => (
            RankStrategy::SpatialRegionLeafOrder, PhysicalStrategy::RankSpatialRegion, SelectionBasis::OnlyLegalCandidate,
        ),
        RankKind::SpatialDistance => (
            RankStrategy::SpatialDistanceRings, PhysicalStrategy::RankSpatialDistance, SelectionBasis::OnlyLegalCandidate,
        ),
        RankKind::TextBm25 => (RankStrategy::TextBm25, PhysicalStrategy::RankTextBm25, SelectionBasis::OnlyLegalCandidate),
        RankKind::Fused => (
            RankStrategy::FusedComponents, PhysicalStrategy::RankFused, SelectionBasis::DeclarativePreference,
        ),
    };
    Choice { plan, chosen, basis, passed: None, dearer: None }
}

/// Chooses the operator of a page. A spatial residual takes precedence over an ordered range, and the range over the shape.
/// The range is resolved only where it can be used, so an unused access never allocates a seek window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        !spatial ==> call_requires(ordered, ()),
    ensures
        spatial ==> out == Some(PageAccess::<Unit, Ordered>::SpatialFilter),
        !spatial ==> match out {
            Some(PageAccess::Ordered(range)) => call_ensures(ordered, (), Some(range)),
            _ => call_ensures(ordered, (), None::<Ordered>) && out == by_shape::<Unit, Ordered>(shape, unit),
        },
))]
pub fn page_access<Unit, Ordered, F: FnOnce() -> Option<Ordered>>(
    spatial: bool, ordered: F, shape: PageShape, unit: Option<Unit>,
) -> Option<PageAccess<Unit, Ordered>> {
    if spatial { return Some(PageAccess::SpatialFilter); }
    if let Some(range) = ordered() { return Some(PageAccess::Ordered(range)); }
    match shape {
        PageShape::Describe => Some(PageAccess::Describe),
        PageShape::Rows => Some(PageAccess::PrimaryRows),
        PageShape::Section => Some(PageAccess::Section),
        PageShape::Folded => match unit {
            Some(unit) => Some(PageAccess::Units(unit)),
            None => Some(PageAccess::Scalar),
        },
        PageShape::Joined => None,
    }
}

/// Complete groups need an ordered index that covers them, and a section cursor the ordered plan that `cursor_admitted` asks
/// for. The groups are told first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> ((ordered || !complete_groups) && cursor_admitted),
        out == Some(OrderRefusal::UncoveredGroups) <==> (!ordered && complete_groups),
        out == Some(OrderRefusal::UnorderedCursor) <==> ((ordered || !complete_groups) && !cursor_admitted),
))]
pub fn order_refusal(ordered: bool, complete_groups: bool, cursor_admitted: bool) -> Option<OrderRefusal> {
    if complete_groups && !ordered {
        Some(OrderRefusal::UncoveredGroups)
    } else if !cursor_admitted {
        Some(OrderRefusal::UnorderedCursor)
    } else {
        None
    }
}
