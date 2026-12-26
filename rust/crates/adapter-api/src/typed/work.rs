//! Shared wire codec and strict validation for `rtdb.data.v1.QueryWork` and `PlanReceipt`.
//!
//! Both `rtdb-adapter-server` and remote clients (`crates/rtdb`) share these
//! functions so wire plan evidence carries identical bounds, enum closure, and
//! strategy-consistency guarantees across embedded and remote paths.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod work_step;

use rtdb_typed::{
    planning::{
        MAX_REJECTED_ALTERNATIVES, PhysicalStrategy, PlanDomain, PlanReceipt, RejectedCandidate,
        RejectionReason, SelectionBasis,
    },
    read::{AccessPath, ExactFallback, Executor},
};
use tonic::Status;

use super::{invalid, proto};

pub fn plan_receipt_to_wire(receipt: &PlanReceipt) -> proto::PlanReceipt {
    proto::PlanReceipt {
        domain: plan_domain_to_wire(receipt.domain) as i32,
        chosen: physical_strategy_to_wire(receipt.chosen) as i32,
        basis: selection_basis_to_wire(receipt.basis) as i32,
        rejected: receipt
            .rejected
            .iter()
            .take(MAX_REJECTED_ALTERNATIVES)
            .map(|candidate| proto::plan_receipt::RejectedCandidate {
                strategy: physical_strategy_to_wire(candidate.strategy) as i32,
                reason: rejection_reason_to_wire(candidate.reason) as i32,
            })
            .collect(),
    }
}

pub fn plan_receipt_from_wire(wire: &proto::PlanReceipt) -> Result<PlanReceipt, Status> {
    if !work_step::alternatives_fit(wire.rejected.len(), MAX_REJECTED_ALTERNATIVES) {
        return Err(invalid("plan receipt exceeds bounded rejected alternatives"));
    }
    let domain = plan_domain_from_wire(wire.domain)?;
    let chosen = physical_strategy_from_wire(wire.chosen)?;
    let basis = selection_basis_from_wire(wire.basis)?;
    let mut rejected = Vec::with_capacity(wire.rejected.len());
    for candidate in &wire.rejected {
        rejected.push(RejectedCandidate::new(
            physical_strategy_from_wire(candidate.strategy)?,
            rejection_reason_from_wire(candidate.reason)?,
        ));
    }
    let receipt = PlanReceipt { domain, chosen, basis, rejected };
    if !receipt.is_well_formed() {
        return Err(invalid("plan receipt is inconsistent or contains duplicate alternatives"));
    }
    Ok(receipt)
}

fn requirement(executor: Executor) -> work_step::Requirement {
    use work_step::Requirement;

    match executor {
        Executor::TypedPages => Requirement::Any,
        Executor::IndexOnlyCount => Requirement::IndexCount,
        Executor::IndexOnlyRows | Executor::LateMaterialize => Requirement::IndexRows,
        Executor::PrimaryColumnar | Executor::PrimaryArrowFilter => Requirement::Primary,
        Executor::StrictScan => Requirement::Scan,
    }
}

/// Validate that a decoded [`PlanReceipt`] is consistent with its enclosing
/// [`QueryWork`]'s `access`, optional `executor`, `exact`, `exact_fallback`,
/// and whether the query carries a joined breakdown (`has_join`, covering
/// `Shape::NearestJoin` whose vector left leg may be approximate or exact-fallback).
pub fn validate_plan_for_query_work(
    plan: &PlanReceipt,
    access: AccessPath,
    executor: Option<Executor>,
    exact: bool,
    exact_fallback: Option<ExactFallback>,
    has_join: bool,
) -> bool {
    if !plan.is_well_formed() {
        return false;
    }
    let access_matches = matches!(
        (access, plan.chosen),
        (AccessPath::NoAccess, PhysicalStrategy::NoAccess)
            | (AccessPath::PlaceSeek, PhysicalStrategy::PlaceScan)
            | (
                AccessPath::PrimaryKeySeek,
                PhysicalStrategy::PrimaryKeySeek | PhysicalStrategy::PrimaryColumnarScan
            )
            | (
                AccessPath::OrderedIndexSeek,
                PhysicalStrategy::OrderedIndexSeek | PhysicalStrategy::GroupIndexOnly
            )
            | (AccessPath::UnitsSeek, PhysicalStrategy::UnitsSeek)
            | (AccessPath::WholeTable, PhysicalStrategy::WholeTableScan)
            | (AccessPath::Text, PhysicalStrategy::RankTextBm25)
            | (AccessPath::VectorExact, PhysicalStrategy::RankVectorExact)
            | (AccessPath::VectorApproximate, PhysicalStrategy::RankVectorApproximate)
            | (
                AccessPath::Spatial,
                PhysicalStrategy::RankSpatialRegion | PhysicalStrategy::RankSpatialDistance
            )
            | (AccessPath::Fuse, PhysicalStrategy::RankFused)
            | (AccessPath::Total, PhysicalStrategy::GroupIndexOnly)
    );
    if !access_matches {
        return false;
    }
    if let Some(executor) = executor {
        if !work_step::permits_strategy(
            requirement(executor),
            plan.chosen == PhysicalStrategy::GroupIndexOnly,
            plan.chosen == PhysicalStrategy::OrderedIndexSeek,
            plan.chosen == PhysicalStrategy::PrimaryColumnarScan,
            plan.chosen == PhysicalStrategy::PrimaryKeySeek,
            plan.chosen == PhysicalStrategy::WholeTableScan,
        ) {
            return false;
        }
    }
    work_step::precision(
        exact, exact_fallback.is_some(), has_join,
        plan.chosen == PhysicalStrategy::RankSpatialDistance,
        plan.chosen == PhysicalStrategy::RankFused,
        plan.chosen == PhysicalStrategy::RankVectorApproximate,
        plan.chosen == PhysicalStrategy::RankVectorExact,
    )
}

/// Validate a completed `ReadPage.work[i]` entry against its expected plan-presence rule:
/// `expect_plan == false` for `Answer::Described` (metadata query), `true` for all other shapes.
pub fn validate_wire_read_query_work(
    work: &proto::QueryWork,
    expect_plan: bool,
) -> Result<Option<PlanReceipt>, Status> {
    if work.submit.is_some() {
        return Err(invalid("completed read query work cannot carry submit work"));
    }
    let access = access_path_from_wire(work.access)?;
    let executor = executor_from_wire(work.executor)?;
    if let Some(exec) = executor {
        if !work_step::permits_access(
            requirement(exec),
            access == AccessPath::OrderedIndexSeek,
            access == AccessPath::PrimaryKeySeek,
            access == AccessPath::WholeTable,
        ) {
            return Err(invalid("query work executor contradicts access path"));
        }
    }
    let exact_fallback = exact_fallback_from_wire(work.exact_fallback)?;
    if !work_step::reason_fits(work.exact, exact_fallback.is_some()) {
        return Err(invalid("exact fallback contradicts approximate query work"));
    }
    if let Some(join) = &work.join {
        if !work_step::joined(
            access == AccessPath::Spatial, executor == Some(Executor::TypedPages),
            join.left_rows_examined, join.right_rows_examined, work.rows_examined, join.right_probes,
        ) {
            return Err(invalid("query work join breakdown is inconsistent"));
        }
    }
    use work_step::Receipt;
    match work_step::receipt(expect_plan, work.plan.as_ref()) {
        Receipt::Described => Ok(None),
        Receipt::Unexpected => Err(invalid("Describe query work must not carry a plan receipt")),
        Receipt::Missing => Err(invalid("completed read query work is missing its plan receipt")),
        Receipt::Check(wire_plan) => {
            let plan = plan_receipt_from_wire(wire_plan)?;
            if !validate_plan_for_query_work(
                &plan,
                access,
                executor,
                work.exact,
                exact_fallback,
                work.join.is_some(),
            ) {
                return Err(invalid("plan receipt contradicts query work fields"));
            }
            Ok(Some(plan))
        }
    }
}

/// Validate a `Refusal.work[i]` entry on a refused read.
/// Refused reads must never carry a plan receipt, join breakdown, submit work,
/// returned rows, exact fallback reason, or index names.
pub fn validate_wire_refusal_query_work(work: &proto::QueryWork) -> Result<AccessPath, Status> {
    if !work_step::refused(
        work.submit.is_some(), work.plan.is_some(), work.join.is_some(), work.rows_returned,
        work.exact_fallback, work.index.is_some(), work.secondary_index.is_some(),
    ) {
        return Err(invalid("refusal query work carries forbidden completion fields"));
    }
    access_path_from_wire(work.access)
}

fn access_path_from_wire(wire: i32) -> Result<AccessPath, Status> {
    use proto::query_work::AccessPath as Wire;
    match Wire::try_from(wire).map_err(|_| invalid("unknown query work access path"))? {
        Wire::Unspecified => Err(invalid("unspecified query work access path")),
        Wire::NoAccess => Ok(AccessPath::NoAccess),
        Wire::PlaceSeek => Ok(AccessPath::PlaceSeek),
        Wire::PrimaryKeySeek => Ok(AccessPath::PrimaryKeySeek),
        Wire::OrderedIndexSeek => Ok(AccessPath::OrderedIndexSeek),
        Wire::UnitsSeek => Ok(AccessPath::UnitsSeek),
        Wire::WholeTable => Ok(AccessPath::WholeTable),
        Wire::Text => Ok(AccessPath::Text),
        Wire::VectorExact => Ok(AccessPath::VectorExact),
        Wire::VectorApproximate => Ok(AccessPath::VectorApproximate),
        Wire::Spatial => Ok(AccessPath::Spatial),
        Wire::Fuse => Ok(AccessPath::Fuse),
        Wire::Total => Ok(AccessPath::Total),
    }
}

fn executor_from_wire(wire: i32) -> Result<Option<Executor>, Status> {
    use proto::query_work::Executor as Wire;
    match Wire::try_from(wire).map_err(|_| invalid("unknown query work executor"))? {
        Wire::Unspecified => Ok(None),
        Wire::TypedPages => Ok(Some(Executor::TypedPages)),
        Wire::IndexOnlyCount => Ok(Some(Executor::IndexOnlyCount)),
        Wire::IndexOnlyRows => Ok(Some(Executor::IndexOnlyRows)),
        Wire::LateMaterialize => Ok(Some(Executor::LateMaterialize)),
        Wire::PrimaryColumnar => Ok(Some(Executor::PrimaryColumnar)),
        Wire::PrimaryArrowFilter => Ok(Some(Executor::PrimaryArrowFilter)),
        Wire::StrictScan => Ok(Some(Executor::StrictScan)),
    }
}

fn exact_fallback_from_wire(wire: i32) -> Result<Option<ExactFallback>, Status> {
    use proto::query_work::ExactFallback as Wire;
    match Wire::try_from(wire).map_err(|_| invalid("unknown query work exact fallback"))? {
        Wire::Unspecified => Ok(None),
        Wire::ReaderLabels => Ok(Some(ExactFallback::ReaderLabels)),
        Wire::NoActiveRouter => Ok(Some(ExactFallback::NoActiveRouter)),
    }
}

fn plan_domain_to_wire(domain: PlanDomain) -> proto::plan_receipt::PlanDomain {
    use proto::plan_receipt::PlanDomain as Wire;
    match domain {
        PlanDomain::Scan => Wire::Scan,
        PlanDomain::JoinAccess => Wire::JoinAccess,
        PlanDomain::JoinProbe => Wire::JoinProbe,
        PlanDomain::JoinOrder => Wire::JoinOrder,
        PlanDomain::Group => Wire::Group,
        PlanDomain::Rank => Wire::Rank,
        PlanDomain::Window => Wire::Window,
    }
}

fn plan_domain_from_wire(wire: i32) -> Result<PlanDomain, Status> {
    use proto::plan_receipt::PlanDomain as Wire;
    match Wire::try_from(wire).map_err(|_| invalid("unknown plan receipt domain"))? {
        Wire::Unspecified => Err(invalid("unspecified plan receipt domain")),
        Wire::Scan => Ok(PlanDomain::Scan),
        Wire::JoinAccess => Ok(PlanDomain::JoinAccess),
        Wire::JoinProbe => Ok(PlanDomain::JoinProbe),
        Wire::JoinOrder => Ok(PlanDomain::JoinOrder),
        Wire::Group => Ok(PlanDomain::Group),
        Wire::Rank => Ok(PlanDomain::Rank),
        Wire::Window => Ok(PlanDomain::Window),
    }
}

fn physical_strategy_to_wire(strategy: PhysicalStrategy) -> proto::plan_receipt::PhysicalStrategy {
    use proto::plan_receipt::PhysicalStrategy as Wire;
    match strategy {
        PhysicalStrategy::NoAccess => Wire::NoAccess,
        PhysicalStrategy::PrimaryKeySeek => Wire::PrimaryKeySeek,
        PhysicalStrategy::OrderedIndexSeek => Wire::OrderedIndexSeek,
        PhysicalStrategy::UnitsSeek => Wire::UnitsSeek,
        PhysicalStrategy::PrimaryColumnarScan => Wire::PrimaryColumnarScan,
        PhysicalStrategy::PlaceScan => Wire::PlaceScan,
        PhysicalStrategy::WholeTableScan => Wire::WholeTableScan,
        PhysicalStrategy::JoinExistence => Wire::JoinExistence,
        PhysicalStrategy::JoinPoints => Wire::JoinPoints,
        PhysicalStrategy::JoinRuns => Wire::JoinRuns,
        PhysicalStrategy::JoinBatch => Wire::JoinBatch,
        PhysicalStrategy::ProbeBatch => Wire::ProbeBatch,
        PhysicalStrategy::ProbeRun => Wire::ProbeRun,
        PhysicalStrategy::JoinNested => Wire::JoinNested,
        PhysicalStrategy::JoinSeek => Wire::JoinSeek,
        PhysicalStrategy::JoinMerge => Wire::JoinMerge,
        PhysicalStrategy::JoinSorted => Wire::JoinSorted,
        PhysicalStrategy::JoinOrderCosted => Wire::JoinOrderCosted,
        PhysicalStrategy::JoinOrderStatic => Wire::JoinOrderStatic,
        PhysicalStrategy::GroupIndexOnly => Wire::GroupIndexOnly,
        PhysicalStrategy::GroupMaintainedDelta => Wire::GroupMaintainedDelta,
        PhysicalStrategy::GroupRetainedPages => Wire::GroupRetainedPages,
        PhysicalStrategy::GroupOrderedSeek => Wire::GroupOrderedSeek,
        PhysicalStrategy::GroupMaterializedFold => Wire::GroupMaterializedFold,
        PhysicalStrategy::RankVectorApproximate => Wire::RankVectorApproximate,
        PhysicalStrategy::RankVectorExact => Wire::RankVectorExact,
        PhysicalStrategy::RankSpatialRegion => Wire::RankSpatialRegion,
        PhysicalStrategy::RankSpatialDistance => Wire::RankSpatialDistance,
        PhysicalStrategy::RankTextBm25 => Wire::RankTextBm25,
        PhysicalStrategy::RankFused => Wire::RankFused,
        PhysicalStrategy::WindowStreamingIndex => Wire::WindowStreamingIndex,
        PhysicalStrategy::WindowTopKPerPartition => Wire::WindowTopKPerPartition,
        PhysicalStrategy::WindowMaterializedSort => Wire::WindowMaterializedSort,
    }
}

fn physical_strategy_from_wire(wire: i32) -> Result<PhysicalStrategy, Status> {
    use proto::plan_receipt::PhysicalStrategy as Wire;
    match Wire::try_from(wire).map_err(|_| invalid("unknown plan receipt physical strategy"))? {
        Wire::Unspecified => Err(invalid("unspecified plan receipt physical strategy")),
        Wire::NoAccess => Ok(PhysicalStrategy::NoAccess),
        Wire::PrimaryKeySeek => Ok(PhysicalStrategy::PrimaryKeySeek),
        Wire::OrderedIndexSeek => Ok(PhysicalStrategy::OrderedIndexSeek),
        Wire::UnitsSeek => Ok(PhysicalStrategy::UnitsSeek),
        Wire::PrimaryColumnarScan => Ok(PhysicalStrategy::PrimaryColumnarScan),
        Wire::PlaceScan => Ok(PhysicalStrategy::PlaceScan),
        Wire::WholeTableScan => Ok(PhysicalStrategy::WholeTableScan),
        Wire::JoinExistence => Ok(PhysicalStrategy::JoinExistence),
        Wire::JoinPoints => Ok(PhysicalStrategy::JoinPoints),
        Wire::JoinRuns => Ok(PhysicalStrategy::JoinRuns),
        Wire::JoinBatch => Ok(PhysicalStrategy::JoinBatch),
        Wire::ProbeBatch => Ok(PhysicalStrategy::ProbeBatch),
        Wire::ProbeRun => Ok(PhysicalStrategy::ProbeRun),
        Wire::JoinNested => Ok(PhysicalStrategy::JoinNested),
        Wire::JoinSeek => Ok(PhysicalStrategy::JoinSeek),
        Wire::JoinMerge => Ok(PhysicalStrategy::JoinMerge),
        Wire::JoinSorted => Ok(PhysicalStrategy::JoinSorted),
        Wire::JoinOrderCosted => Ok(PhysicalStrategy::JoinOrderCosted),
        Wire::JoinOrderStatic => Ok(PhysicalStrategy::JoinOrderStatic),
        Wire::GroupIndexOnly => Ok(PhysicalStrategy::GroupIndexOnly),
        Wire::GroupMaintainedDelta => Ok(PhysicalStrategy::GroupMaintainedDelta),
        Wire::GroupRetainedPages => Ok(PhysicalStrategy::GroupRetainedPages),
        Wire::GroupOrderedSeek => Ok(PhysicalStrategy::GroupOrderedSeek),
        Wire::GroupMaterializedFold => Ok(PhysicalStrategy::GroupMaterializedFold),
        Wire::RankVectorApproximate => Ok(PhysicalStrategy::RankVectorApproximate),
        Wire::RankVectorExact => Ok(PhysicalStrategy::RankVectorExact),
        Wire::RankSpatialRegion => Ok(PhysicalStrategy::RankSpatialRegion),
        Wire::RankSpatialDistance => Ok(PhysicalStrategy::RankSpatialDistance),
        Wire::RankTextBm25 => Ok(PhysicalStrategy::RankTextBm25),
        Wire::RankFused => Ok(PhysicalStrategy::RankFused),
        Wire::WindowStreamingIndex => Ok(PhysicalStrategy::WindowStreamingIndex),
        Wire::WindowTopKPerPartition => Ok(PhysicalStrategy::WindowTopKPerPartition),
        Wire::WindowMaterializedSort => Ok(PhysicalStrategy::WindowMaterializedSort),
    }
}

fn selection_basis_to_wire(basis: SelectionBasis) -> proto::plan_receipt::SelectionBasis {
    use proto::plan_receipt::SelectionBasis as Wire;
    match basis {
        SelectionBasis::OnlyLegalCandidate => Wire::OnlyLegalCandidate,
        SelectionBasis::CompleteZero => Wire::CompleteZero,
        SelectionBasis::CostEstimated => Wire::CostEstimated,
        SelectionBasis::DeclarativePreference => Wire::DeclarativePreference,
        SelectionBasis::AdaptiveRuntime => Wire::AdaptiveRuntime,
        SelectionBasis::DeterministicFallback => Wire::DeterministicFallback,
    }
}

fn selection_basis_from_wire(wire: i32) -> Result<SelectionBasis, Status> {
    use proto::plan_receipt::SelectionBasis as Wire;
    match Wire::try_from(wire).map_err(|_| invalid("unknown plan receipt selection basis"))? {
        Wire::Unspecified => Err(invalid("unspecified plan receipt selection basis")),
        Wire::OnlyLegalCandidate => Ok(SelectionBasis::OnlyLegalCandidate),
        Wire::CompleteZero => Ok(SelectionBasis::CompleteZero),
        Wire::CostEstimated => Ok(SelectionBasis::CostEstimated),
        Wire::DeclarativePreference => Ok(SelectionBasis::DeclarativePreference),
        Wire::AdaptiveRuntime => Ok(SelectionBasis::AdaptiveRuntime),
        Wire::DeterministicFallback => Ok(SelectionBasis::DeterministicFallback),
    }
}

fn rejection_reason_to_wire(reason: RejectionReason) -> proto::plan_receipt::RejectionReason {
    use proto::plan_receipt::RejectionReason as Wire;
    match reason {
        RejectionReason::DisallowedByDisclosure => Wire::DisallowedByDisclosure,
        RejectionReason::RequiresExactAnswer => Wire::RequiresExactAnswer,
        RejectionReason::ContinuationForbidsApproximate => Wire::ContinuationForbidsApproximate,
        RejectionReason::StagedOverlayPresent => Wire::StagedOverlayPresent,
        RejectionReason::ExpiryProjectionRequired => Wire::ExpiryProjectionRequired,
        RejectionReason::ValidTimeIncompatible => Wire::ValidTimeIncompatible,
        RejectionReason::ErasureUnitSensitive => Wire::ErasureUnitSensitive,
        RejectionReason::MissingIndex => Wire::MissingIndex,
        RejectionReason::OrderNotSatisfied => Wire::OrderNotSatisfied,
        RejectionReason::NonUniqueKey => Wire::NonUniqueKey,
        RejectionReason::ResidualPredicatePresent => Wire::ResidualPredicatePresent,
        RejectionReason::OverflowRequiresCompleteFold => Wire::OverflowRequiresCompleteFold,
        RejectionReason::EagerBoundCheckRequired => Wire::EagerBoundCheckRequired,
        RejectionReason::OverMemoryBound => Wire::OverMemoryBound,
        RejectionReason::NoActiveRouter => Wire::NoActiveRouter,
        RejectionReason::NoRetainedState => Wire::NoRetainedState,
        RejectionReason::NotDeltaEligible => Wire::NotDeltaEligible,
        RejectionReason::HigherEstimatedCost => Wire::HigherEstimatedCost,
        RejectionReason::SpeculationBudgetExhausted => Wire::SpeculationBudgetExhausted,
        RejectionReason::StatisticsUnavailable => Wire::StatisticsUnavailable,
        RejectionReason::UnsupportedShape => Wire::UnsupportedShape,
        RejectionReason::StatisticsStale => Wire::StatisticsStale,
        RejectionReason::NonCommutingJoin => Wire::NonCommutingJoin,
    }
}

fn rejection_reason_from_wire(wire: i32) -> Result<RejectionReason, Status> {
    use proto::plan_receipt::RejectionReason as Wire;
    match Wire::try_from(wire).map_err(|_| invalid("unknown plan receipt rejection reason"))? {
        Wire::Unspecified => Err(invalid("unspecified plan receipt rejection reason")),
        Wire::DisallowedByDisclosure => Ok(RejectionReason::DisallowedByDisclosure),
        Wire::RequiresExactAnswer => Ok(RejectionReason::RequiresExactAnswer),
        Wire::ContinuationForbidsApproximate => Ok(RejectionReason::ContinuationForbidsApproximate),
        Wire::StagedOverlayPresent => Ok(RejectionReason::StagedOverlayPresent),
        Wire::ExpiryProjectionRequired => Ok(RejectionReason::ExpiryProjectionRequired),
        Wire::ValidTimeIncompatible => Ok(RejectionReason::ValidTimeIncompatible),
        Wire::ErasureUnitSensitive => Ok(RejectionReason::ErasureUnitSensitive),
        Wire::MissingIndex => Ok(RejectionReason::MissingIndex),
        Wire::OrderNotSatisfied => Ok(RejectionReason::OrderNotSatisfied),
        Wire::NonUniqueKey => Ok(RejectionReason::NonUniqueKey),
        Wire::ResidualPredicatePresent => Ok(RejectionReason::ResidualPredicatePresent),
        Wire::OverflowRequiresCompleteFold => Ok(RejectionReason::OverflowRequiresCompleteFold),
        Wire::EagerBoundCheckRequired => Ok(RejectionReason::EagerBoundCheckRequired),
        Wire::OverMemoryBound => Ok(RejectionReason::OverMemoryBound),
        Wire::NoActiveRouter => Ok(RejectionReason::NoActiveRouter),
        Wire::NoRetainedState => Ok(RejectionReason::NoRetainedState),
        Wire::NotDeltaEligible => Ok(RejectionReason::NotDeltaEligible),
        Wire::HigherEstimatedCost => Ok(RejectionReason::HigherEstimatedCost),
        Wire::SpeculationBudgetExhausted => Ok(RejectionReason::SpeculationBudgetExhausted),
        Wire::StatisticsUnavailable => Ok(RejectionReason::StatisticsUnavailable),
        Wire::UnsupportedShape => Ok(RejectionReason::UnsupportedShape),
        Wire::StatisticsStale => Ok(RejectionReason::StatisticsStale),
        Wire::NonCommutingJoin => Ok(RejectionReason::NonCommutingJoin),
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    #[test]
    fn plan_bounds_and_precision_apply_even_at_the_limit() {
        use work_step::{Receipt, alternatives_fit, reason_fits, receipt};
        assert!(alternatives_fit(MAX_REJECTED_ALTERNATIVES, MAX_REJECTED_ALTERNATIVES));
        assert!(!alternatives_fit(MAX_REJECTED_ALTERNATIVES + 1, MAX_REJECTED_ALTERNATIVES));
        assert!(!reason_fits(false, true));
        assert!(reason_fits(true, true));
        assert!(matches!(receipt(true, Some(41)), Receipt::Check(41)));
        assert!(matches!(receipt(false, Some(41)), Receipt::Unexpected));
        assert!(matches!(receipt::<u8>(true, None), Receipt::Missing));
        assert!(matches!(receipt::<u8>(false, None), Receipt::Described));
    }

    #[test]
    fn index_executors_share_access_but_require_distinct_strategies() {
        for executor in [Executor::IndexOnlyCount, Executor::IndexOnlyRows, Executor::LateMaterialize] {
            assert!(work_step::permits_access(requirement(executor), true, false, false));
            assert!(!work_step::permits_access(requirement(executor), false, true, false));
            for chosen in [PhysicalStrategy::GroupIndexOnly, PhysicalStrategy::OrderedIndexSeek] {
                let plan = PlanReceipt::new(chosen.domain(), chosen, SelectionBasis::OnlyLegalCandidate);
                assert_eq!(
                    validate_plan_for_query_work(&plan, AccessPath::OrderedIndexSeek, Some(executor), true, None, false),
                    (executor == Executor::IndexOnlyCount) == (chosen == PhysicalStrategy::GroupIndexOnly),
                );
            }
        }
    }

    #[test]
    fn join_totals_never_wrap_and_rows_need_a_probe() {
        assert!(super::work_step::joined(true, true, u64::MAX, 0, u64::MAX, 0));
        assert!(!super::work_step::joined(true, true, u64::MAX, 1, 0, 1));
        assert!(!super::work_step::joined(true, true, 4, 1, 5, 0));
        assert!(super::work_step::joined(true, true, 4, 1, 5, 1));
    }

    #[test]
    fn plan_receipt_round_trips_all_domains_strategies_bases_and_reasons() {
        let strategies = [
            PhysicalStrategy::NoAccess,
            PhysicalStrategy::PrimaryKeySeek,
            PhysicalStrategy::OrderedIndexSeek,
            PhysicalStrategy::UnitsSeek,
            PhysicalStrategy::PrimaryColumnarScan,
            PhysicalStrategy::PlaceScan,
            PhysicalStrategy::WholeTableScan,
            PhysicalStrategy::JoinExistence,
            PhysicalStrategy::JoinPoints,
            PhysicalStrategy::JoinRuns,
            PhysicalStrategy::JoinBatch,
            PhysicalStrategy::ProbeBatch,
            PhysicalStrategy::ProbeRun,
            PhysicalStrategy::JoinNested,
            PhysicalStrategy::JoinSeek,
            PhysicalStrategy::JoinMerge,
            PhysicalStrategy::JoinSorted,
            PhysicalStrategy::JoinOrderCosted,
            PhysicalStrategy::JoinOrderStatic,
            PhysicalStrategy::GroupIndexOnly,
            PhysicalStrategy::GroupMaintainedDelta,
            PhysicalStrategy::GroupRetainedPages,
            PhysicalStrategy::GroupOrderedSeek,
            PhysicalStrategy::GroupMaterializedFold,
            PhysicalStrategy::RankVectorApproximate,
            PhysicalStrategy::RankVectorExact,
            PhysicalStrategy::RankSpatialRegion,
            PhysicalStrategy::RankSpatialDistance,
            PhysicalStrategy::RankTextBm25,
            PhysicalStrategy::RankFused,
            PhysicalStrategy::WindowStreamingIndex,
            PhysicalStrategy::WindowTopKPerPartition,
            PhysicalStrategy::WindowMaterializedSort,
        ];
        let bases = [
            SelectionBasis::OnlyLegalCandidate,
            SelectionBasis::CompleteZero,
            SelectionBasis::CostEstimated,
            SelectionBasis::DeclarativePreference,
            SelectionBasis::AdaptiveRuntime,
            SelectionBasis::DeterministicFallback,
        ];
        for (idx, &strategy) in strategies.iter().enumerate() {
            let receipt = PlanReceipt::new(strategy.domain(), strategy, bases[idx % bases.len()]);
            let wire = plan_receipt_to_wire(&receipt);
            let encoded = wire.encode_to_vec();
            let decoded_wire = proto::PlanReceipt::decode(encoded.as_slice()).unwrap();
            assert_eq!(plan_receipt_from_wire(&decoded_wire).unwrap(), receipt);
        }

        let reasons = [
            RejectionReason::DisallowedByDisclosure,
            RejectionReason::RequiresExactAnswer,
            RejectionReason::ContinuationForbidsApproximate,
            RejectionReason::StagedOverlayPresent,
            RejectionReason::ExpiryProjectionRequired,
            RejectionReason::ValidTimeIncompatible,
            RejectionReason::ErasureUnitSensitive,
            RejectionReason::MissingIndex,
            RejectionReason::OrderNotSatisfied,
            RejectionReason::NonUniqueKey,
            RejectionReason::ResidualPredicatePresent,
            RejectionReason::OverflowRequiresCompleteFold,
            RejectionReason::EagerBoundCheckRequired,
            RejectionReason::OverMemoryBound,
            RejectionReason::NoActiveRouter,
            RejectionReason::NoRetainedState,
            RejectionReason::NotDeltaEligible,
            RejectionReason::HigherEstimatedCost,
            RejectionReason::SpeculationBudgetExhausted,
            RejectionReason::StatisticsUnavailable,
            RejectionReason::UnsupportedShape,
            RejectionReason::StatisticsStale,
            RejectionReason::NonCommutingJoin,
        ];
        for chunk in reasons.chunks(MAX_REJECTED_ALTERNATIVES) {
            let receipt = PlanReceipt::with_rejected(
                PlanDomain::Scan,
                PhysicalStrategy::PlaceScan,
                SelectionBasis::DeterministicFallback,
                chunk.iter().map(|&reason| RejectedCandidate::new(PhysicalStrategy::OrderedIndexSeek, reason)),
            );
            let wire = plan_receipt_to_wire(&receipt);
            assert_eq!(plan_receipt_from_wire(&wire).unwrap(), receipt);
        }
    }

    #[test]
    fn plan_receipt_wire_rejects_malformed_unbounded_duplicate_and_contradictory_payloads() {
        let valid = plan_receipt_to_wire(&PlanReceipt::with_rejected(
            PlanDomain::Scan,
            PhysicalStrategy::PlaceScan,
            SelectionBasis::DeterministicFallback,
            [RejectedCandidate::new(PhysicalStrategy::GroupIndexOnly, RejectionReason::MissingIndex)],
        ));
        assert!(plan_receipt_from_wire(&valid).is_ok());

        // Unspecified or unknown discriminants fail closed.
        for bad in [
            proto::PlanReceipt { domain: 0, ..valid.clone() },
            proto::PlanReceipt { domain: 99, ..valid.clone() },
            proto::PlanReceipt { chosen: 0, ..valid.clone() },
            proto::PlanReceipt { chosen: 99, ..valid.clone() },
            proto::PlanReceipt { basis: 0, ..valid.clone() },
            proto::PlanReceipt { basis: 99, ..valid.clone() },
        ] {
            assert!(plan_receipt_from_wire(&bad).is_err());
        }

        // More than MAX_REJECTED_ALTERNATIVES entries fails closed.
        let mut oversized = valid.clone();
        oversized.rejected = (1..=9)
            .map(|reason| proto::plan_receipt::RejectedCandidate {
                strategy: proto::plan_receipt::PhysicalStrategy::OrderedIndexSeek as i32,
                reason,
            })
            .collect();
        assert!(plan_receipt_from_wire(&oversized).is_err());

        // Duplicate rejected candidates fail closed.
        let mut duplicate = valid.clone();
        duplicate.rejected.push(valid.rejected[0].clone());
        assert!(plan_receipt_from_wire(&duplicate).is_err());

        // Domain/strategy mismatch fails closed.
        let mismatched_domain = proto::PlanReceipt {
            domain: proto::plan_receipt::PlanDomain::Group as i32,
            chosen: proto::plan_receipt::PhysicalStrategy::OrderedIndexSeek as i32,
            basis: proto::plan_receipt::SelectionBasis::DeclarativePreference as i32,
            rejected: Vec::new(),
        };
        assert!(plan_receipt_from_wire(&mismatched_domain).is_err());

        // Illegal cross-domain rejected strategy fails closed.
        let bad_rejected_domain = proto::PlanReceipt {
            domain: proto::plan_receipt::PlanDomain::Rank as i32,
            chosen: proto::plan_receipt::PhysicalStrategy::RankVectorExact as i32,
            basis: proto::plan_receipt::SelectionBasis::OnlyLegalCandidate as i32,
            rejected: vec![proto::plan_receipt::RejectedCandidate {
                strategy: proto::plan_receipt::PhysicalStrategy::PlaceScan as i32,
                reason: proto::plan_receipt::RejectionReason::HigherEstimatedCost as i32,
            }],
        };
        assert!(plan_receipt_from_wire(&bad_rejected_domain).is_err());

        // Contradictory self-rejection fails closed (except competing OrderedIndexSeek cost/speculation).
        let self_rejected = proto::PlanReceipt {
            domain: proto::plan_receipt::PlanDomain::Scan as i32,
            chosen: proto::plan_receipt::PhysicalStrategy::PlaceScan as i32,
            basis: proto::plan_receipt::SelectionBasis::OnlyLegalCandidate as i32,
            rejected: vec![proto::plan_receipt::RejectedCandidate {
                strategy: proto::plan_receipt::PhysicalStrategy::PlaceScan as i32,
                reason: proto::plan_receipt::RejectionReason::HigherEstimatedCost as i32,
            }],
        };
        assert!(plan_receipt_from_wire(&self_rejected).is_err());

        let competing_seek = plan_receipt_to_wire(&PlanReceipt::with_rejected(
            PlanDomain::Scan,
            PhysicalStrategy::OrderedIndexSeek,
            SelectionBasis::CostEstimated,
            [
                RejectedCandidate::new(PhysicalStrategy::OrderedIndexSeek, RejectionReason::HigherEstimatedCost),
                RejectedCandidate::new(PhysicalStrategy::OrderedIndexSeek, RejectionReason::SpeculationBudgetExhausted),
            ],
        ));
        assert!(plan_receipt_from_wire(&competing_seek).is_ok());
    }

    #[test]
    fn query_work_validation_enforces_plan_access_executor_exact_and_refusal_invariants() {
        let place_plan = plan_receipt_to_wire(&PlanReceipt::new(
            PlanDomain::Scan,
            PhysicalStrategy::PlaceScan,
            SelectionBasis::OnlyLegalCandidate,
        ));
        let valid = proto::QueryWork {
            access: proto::query_work::AccessPath::PlaceSeek as i32,
            executor: proto::query_work::Executor::TypedPages as i32,
            exact: true,
            plan: Some(place_plan.clone()),
            ..Default::default()
        };
        assert!(validate_wire_read_query_work(&valid, true).is_ok());
        // Describe forbids plan; non-Describe requires plan.
        assert!(validate_wire_read_query_work(&valid, false).is_err());
        let describe_work = proto::QueryWork {
            access: proto::query_work::AccessPath::NoAccess as i32,
            executor: proto::query_work::Executor::TypedPages as i32,
            exact: true,
            plan: None,
            ..Default::default()
        };
        assert!(validate_wire_read_query_work(&describe_work, false).is_ok());
        assert!(validate_wire_read_query_work(&describe_work, true).is_err());

        // Exact=false on non-approximate plan fails closed.
        let approx_scan = proto::QueryWork { exact: false, ..valid.clone() };
        assert!(validate_wire_read_query_work(&approx_scan, true).is_err());

        // Calibrated ANN visiting all cells (`exact: true`) is valid without exact_fallback,
        // but ANN with exact_fallback contradicts itself.
        let ann_plan = plan_receipt_to_wire(&PlanReceipt::new(
            PlanDomain::Rank,
            PhysicalStrategy::RankVectorApproximate,
            SelectionBasis::DeclarativePreference,
        ));
        let ann_exact = proto::QueryWork {
            access: proto::query_work::AccessPath::VectorApproximate as i32,
            executor: proto::query_work::Executor::TypedPages as i32,
            exact: true,
            plan: Some(ann_plan.clone()),
            ..Default::default()
        };
        assert!(validate_wire_read_query_work(&ann_exact, true).is_ok());
        let ann_with_fallback = proto::QueryWork {
            exact_fallback: proto::query_work::ExactFallback::NoActiveRouter as i32,
            ..ann_exact
        };
        assert!(validate_wire_read_query_work(&ann_with_fallback, true).is_err());

        // Refusal forbids plan, join, submit, rows_returned, exact_fallback, index.
        let refusal_ok = proto::QueryWork {
            access: proto::query_work::AccessPath::NoAccess as i32,
            ..Default::default()
        };
        assert!(validate_wire_refusal_query_work(&refusal_ok).is_ok());
        assert!(validate_wire_refusal_query_work(&proto::QueryWork {
            plan: Some(place_plan),
            ..refusal_ok.clone()
        }).is_err());
        assert!(validate_wire_refusal_query_work(&proto::QueryWork {
            rows_returned: 1,
            ..refusal_ok.clone()
        }).is_err());
        assert!(validate_wire_refusal_query_work(&proto::QueryWork {
            index: Some("by_id".into()),
            ..refusal_ok
        }).is_err());

        // F12-24: Shape::NearestJoin (has_join == true, RankSpatialDistance) may propagate
        // approximate or exact_fallback from its vector left leg, while standalone Spatial
        // (join == None) still rejects !exact and exact_fallback.
        let distance_plan = plan_receipt_to_wire(&PlanReceipt::new(
            PlanDomain::Rank,
            PhysicalStrategy::RankSpatialDistance,
            SelectionBasis::DeclarativePreference,
        ));
        let join_breakdown = proto::JoinWork {
            left_rows_examined: 4,
            right_probes: 2,
            right_rows_examined: 6,
            ..Default::default()
        };
        let approx_nearest_join = proto::QueryWork {
            access: proto::query_work::AccessPath::Spatial as i32,
            executor: proto::query_work::Executor::TypedPages as i32,
            rows_examined: 10,
            exact: false,
            join: Some(join_breakdown.clone()),
            plan: Some(distance_plan.clone()),
            ..Default::default()
        };
        assert!(validate_wire_read_query_work(&approx_nearest_join, true).is_ok());

        let exact_fallback_nearest_join = proto::QueryWork {
            exact: true,
            exact_fallback: proto::query_work::ExactFallback::NoActiveRouter as i32,
            ..approx_nearest_join.clone()
        };
        assert!(validate_wire_read_query_work(&exact_fallback_nearest_join, true).is_ok());

        // Standalone Spatial without join breakdown must still fail closed on !exact or exact_fallback.
        let standalone_spatial_approx = proto::QueryWork {
            join: None,
            ..approx_nearest_join
        };
        assert!(validate_wire_read_query_work(&standalone_spatial_approx, true).is_err());
        let standalone_spatial_fallback = proto::QueryWork {
            join: None,
            ..exact_fallback_nearest_join
        };
        assert!(validate_wire_read_query_work(&standalone_spatial_fallback, true).is_err());
    }
}
