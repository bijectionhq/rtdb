//! Project section access decisions onto the work receipt disclosed to this reader.

use rtdb_plan::section_access;
use rtdb_typed_model::{
    algebra::{AccessPredicate, Properties},
    planning::{
        scope_admitted::is_public_clear, PhysicalStrategy, PlanDomain, PlanReceipt, RejectedCandidate,
        RejectionReason, SelectionBasis,
    },
    read::ExactFallback,
};
use super::cost::{Choice, Reason};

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

/// One typed physical plan paired with its scope-safe [`PlanReceipt`].
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PlanChoice<T> {
    pub plan: T,
    pub receipt: PlanReceipt,
}

/// Physical scan strategy selected for one admitted single-table read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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

fn scan_ordered_rejection(verdict: section_access::ScanOrderedVerdict) -> Option<RejectionReason> {
    use section_access::ScanOrderedVerdict;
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
    let verdict = section_access::scan_ordered_verdict(
        inputs.is_rows_shape || inputs.is_aggregate_shape, inputs.has_unit_filter,
        inputs.staged, inputs.reads_expiry, inputs.properties.access_predicate.clear_fields_only, has_plan,
    );
    if matches!(verdict, section_access::ScanOrderedVerdict::UseOrdered) {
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
    let fallback = if inputs.every_place { PhysicalStrategy::WholeTableScan } else { PhysicalStrategy::PartitionScan };
    rejected.push(RejectedCandidate::new(fallback, RejectionReason::HigherEstimatedCost));
    let receipt = PlanReceipt::with_rejected(domain, ordered_strategy, SelectionBasis::DeclarativePreference, rejected)
        .sanitize_for_scope(&inputs.properties.access_predicate, inputs.allow_cost_alternatives);
    PlanChoice { plan, receipt }
}

fn plan_scan_fallback(inputs: ScanPlanInputs<'_>, mut rejected: Vec<RejectedCandidate>) -> PlanChoice<ScanPlan> {
    let access_predicate = &inputs.properties.access_predicate;
    if inputs.has_secondary_ordered_seek && !inputs.every_place {
        rejected.push(RejectedCandidate::new(PhysicalStrategy::PartitionScan, RejectionReason::HigherEstimatedCost));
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
        (ScanPlan::PartitionScan, PhysicalStrategy::PartitionScan)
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
        let fallback = if inputs.every_place { PhysicalStrategy::WholeTableScan } else { PhysicalStrategy::PartitionScan };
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

/// Translate an RTDB [`Choice`] from speculative ordered-index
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
/// Which ranking operator family is being planned.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RankKind {
    Vector,
    SpatialRegion,
    SpatialDistance,
    TextBm25,
    Fused,
}

/// Physical execution strategy for one ranked read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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

fn plan_vector_rank(inputs: RankPlanInputs<'_>) -> PlanChoice<RankStrategy> {
    use section_access::VectorRankVerdict;
    let access_predicate = &inputs.properties.access_predicate;
    let verdict = section_access::vector_rank_verdict(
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
