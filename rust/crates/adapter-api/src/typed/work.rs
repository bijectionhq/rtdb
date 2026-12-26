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
use work_step::TagFault;

pub fn plan_receipt_to_wire(receipt: &PlanReceipt) -> proto::PlanReceipt {
    proto::PlanReceipt {
        domain: plan_domain_to_wire(receipt.domain) as i32,
        chosen: physical_strategy_to_wire(receipt.chosen) as i32,
        basis: selection_basis_to_wire(receipt.basis) as i32,
        rejected: work_step::reported(&receipt.rejected, MAX_REJECTED_ALTERNATIVES)
            .iter()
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
    use work_step::{Access, Choice, Requirement};
    use PhysicalStrategy as Strategy;

    let path = match access {
        AccessPath::NoAccess => Access::Empty,
        AccessPath::PlaceSeek => Access::Place,
        AccessPath::PrimaryKeySeek => Access::Primary,
        AccessPath::OrderedIndexSeek => Access::Ordered,
        AccessPath::UnitsSeek => Access::Units,
        AccessPath::WholeTable => Access::Whole,
        AccessPath::Text => Access::Text,
        AccessPath::VectorExact => Access::ExactVector,
        AccessPath::VectorApproximate => Access::ApproximateVector,
        AccessPath::Spatial => Access::Spatial,
        AccessPath::Fuse => Access::Fusion,
        AccessPath::Total => Access::Total,
    };
    let choice = match plan.chosen {
        Strategy::NoAccess => Choice::Empty,
        Strategy::PlaceScan => Choice::Place,
        Strategy::PrimaryKeySeek => Choice::Key,
        Strategy::PrimaryColumnarScan => Choice::Columnar,
        Strategy::OrderedIndexSeek => Choice::Seek,
        Strategy::GroupIndexOnly => Choice::Grouped,
        Strategy::UnitsSeek => Choice::Units,
        Strategy::WholeTableScan => Choice::Scan,
        Strategy::RankTextBm25 => Choice::Text,
        Strategy::RankVectorExact => Choice::ExactVector,
        Strategy::RankVectorApproximate => Choice::ApproximateVector,
        Strategy::RankSpatialRegion => Choice::Region,
        Strategy::RankSpatialDistance => Choice::Distance,
        Strategy::RankFused => Choice::Fusion,
        Strategy::JoinExistence | Strategy::JoinPoints | Strategy::JoinRuns | Strategy::JoinBatch
        | Strategy::ProbeBatch | Strategy::ProbeRun | Strategy::JoinNested | Strategy::JoinSeek
        | Strategy::JoinMerge | Strategy::JoinSorted | Strategy::JoinOrderCosted | Strategy::JoinOrderStatic
        | Strategy::GroupMaintainedDelta | Strategy::GroupRetainedPages | Strategy::GroupOrderedSeek
        | Strategy::GroupMaterializedFold | Strategy::WindowStreamingIndex | Strategy::WindowTopKPerPartition
        | Strategy::WindowMaterializedSort => Choice::OtherOperator,
    };
    work_step::plan_matches(
        plan.is_well_formed(), path, choice, executor.map_or(Requirement::Any, requirement),
        exact, exact_fallback.is_some(), has_join,
    )
}

/// Validate a completed `ReadPage.work[i]` entry against its expected plan-presence rule:
/// `expect_plan == false` for `Answer::Described` (metadata query), `true` for all other shapes.
pub fn validate_wire_read_query_work(
    work: &proto::QueryWork,
    expect_plan: bool,
) -> Result<Option<PlanReceipt>, Status> {
    let (access, executor) = work_step::read_tags(work.submit.is_some(), work.access, work.executor)
        .ok_or_else(|| invalid("completed read query work cannot carry submit work"))?;
    let access = access_path_from_wire(access)?;
    let executor = executor_from_wire(executor)?;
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
    let join = work.join.as_ref().map(|join| work_step::Join {
        spatial: access == AccessPath::Spatial, typed: executor == Some(Executor::TypedPages),
        left: join.left_rows_examined, right: join.right_rows_examined,
        total: work.rows_examined, probes: join.right_probes,
    });
    work_step::completion(work.exact, exact_fallback.is_some(), join).map_err(|fault| match fault {
        work_step::CompletionFault::Fallback => invalid("exact fallback contradicts approximate query work"),
        work_step::CompletionFault::Join => invalid("query work join breakdown is inconsistent"),
    })?;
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
    let decoded = Wire::try_from(wire).map(|tag| match tag {
        Wire::Unspecified => None,
        Wire::NoAccess => Some(AccessPath::NoAccess),
        Wire::PlaceSeek => Some(AccessPath::PlaceSeek),
        Wire::PrimaryKeySeek => Some(AccessPath::PrimaryKeySeek),
        Wire::OrderedIndexSeek => Some(AccessPath::OrderedIndexSeek),
        Wire::UnitsSeek => Some(AccessPath::UnitsSeek),
        Wire::WholeTable => Some(AccessPath::WholeTable),
        Wire::Text => Some(AccessPath::Text),
        Wire::VectorExact => Some(AccessPath::VectorExact),
        Wire::VectorApproximate => Some(AccessPath::VectorApproximate),
        Wire::Spatial => Some(AccessPath::Spatial),
        Wire::Fuse => Some(AccessPath::Fuse),
        Wire::Total => Some(AccessPath::Total),
    });
    work_step::required(decoded).map_err(|fault| match fault {
        TagFault::Unknown => invalid("unknown query work access path"),
        TagFault::Unspecified => invalid("unspecified query work access path"),
    })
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
    let decoded = Wire::try_from(wire).map(|tag| match tag {
        Wire::Unspecified => None,
        Wire::Scan => Some(PlanDomain::Scan),
        Wire::JoinAccess => Some(PlanDomain::JoinAccess),
        Wire::JoinProbe => Some(PlanDomain::JoinProbe),
        Wire::JoinOrder => Some(PlanDomain::JoinOrder),
        Wire::Group => Some(PlanDomain::Group),
        Wire::Rank => Some(PlanDomain::Rank),
        Wire::Window => Some(PlanDomain::Window),
    });
    work_step::required(decoded).map_err(|fault| match fault {
        TagFault::Unknown => invalid("unknown plan receipt domain"),
        TagFault::Unspecified => invalid("unspecified plan receipt domain"),
    })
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
    let decoded = Wire::try_from(wire).map(|tag| match tag {
        Wire::Unspecified => None,
        Wire::NoAccess => Some(PhysicalStrategy::NoAccess),
        Wire::PrimaryKeySeek => Some(PhysicalStrategy::PrimaryKeySeek),
        Wire::OrderedIndexSeek => Some(PhysicalStrategy::OrderedIndexSeek),
        Wire::UnitsSeek => Some(PhysicalStrategy::UnitsSeek),
        Wire::PrimaryColumnarScan => Some(PhysicalStrategy::PrimaryColumnarScan),
        Wire::PlaceScan => Some(PhysicalStrategy::PlaceScan),
        Wire::WholeTableScan => Some(PhysicalStrategy::WholeTableScan),
        Wire::JoinExistence => Some(PhysicalStrategy::JoinExistence),
        Wire::JoinPoints => Some(PhysicalStrategy::JoinPoints),
        Wire::JoinRuns => Some(PhysicalStrategy::JoinRuns),
        Wire::JoinBatch => Some(PhysicalStrategy::JoinBatch),
        Wire::ProbeBatch => Some(PhysicalStrategy::ProbeBatch),
        Wire::ProbeRun => Some(PhysicalStrategy::ProbeRun),
        Wire::JoinNested => Some(PhysicalStrategy::JoinNested),
        Wire::JoinSeek => Some(PhysicalStrategy::JoinSeek),
        Wire::JoinMerge => Some(PhysicalStrategy::JoinMerge),
        Wire::JoinSorted => Some(PhysicalStrategy::JoinSorted),
        Wire::JoinOrderCosted => Some(PhysicalStrategy::JoinOrderCosted),
        Wire::JoinOrderStatic => Some(PhysicalStrategy::JoinOrderStatic),
        Wire::GroupIndexOnly => Some(PhysicalStrategy::GroupIndexOnly),
        Wire::GroupMaintainedDelta => Some(PhysicalStrategy::GroupMaintainedDelta),
        Wire::GroupRetainedPages => Some(PhysicalStrategy::GroupRetainedPages),
        Wire::GroupOrderedSeek => Some(PhysicalStrategy::GroupOrderedSeek),
        Wire::GroupMaterializedFold => Some(PhysicalStrategy::GroupMaterializedFold),
        Wire::RankVectorApproximate => Some(PhysicalStrategy::RankVectorApproximate),
        Wire::RankVectorExact => Some(PhysicalStrategy::RankVectorExact),
        Wire::RankSpatialRegion => Some(PhysicalStrategy::RankSpatialRegion),
        Wire::RankSpatialDistance => Some(PhysicalStrategy::RankSpatialDistance),
        Wire::RankTextBm25 => Some(PhysicalStrategy::RankTextBm25),
        Wire::RankFused => Some(PhysicalStrategy::RankFused),
        Wire::WindowStreamingIndex => Some(PhysicalStrategy::WindowStreamingIndex),
        Wire::WindowTopKPerPartition => Some(PhysicalStrategy::WindowTopKPerPartition),
        Wire::WindowMaterializedSort => Some(PhysicalStrategy::WindowMaterializedSort),
    });
    work_step::required(decoded).map_err(|fault| match fault {
        TagFault::Unknown => invalid("unknown plan receipt physical strategy"),
        TagFault::Unspecified => invalid("unspecified plan receipt physical strategy"),
    })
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
    let decoded = Wire::try_from(wire).map(|tag| match tag {
        Wire::Unspecified => None,
        Wire::OnlyLegalCandidate => Some(SelectionBasis::OnlyLegalCandidate),
        Wire::CompleteZero => Some(SelectionBasis::CompleteZero),
        Wire::CostEstimated => Some(SelectionBasis::CostEstimated),
        Wire::DeclarativePreference => Some(SelectionBasis::DeclarativePreference),
        Wire::AdaptiveRuntime => Some(SelectionBasis::AdaptiveRuntime),
        Wire::DeterministicFallback => Some(SelectionBasis::DeterministicFallback),
    });
    work_step::required(decoded).map_err(|fault| match fault {
        TagFault::Unknown => invalid("unknown plan receipt selection basis"),
        TagFault::Unspecified => invalid("unspecified plan receipt selection basis"),
    })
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
    let decoded = Wire::try_from(wire).map(|tag| match tag {
        Wire::Unspecified => None,
        Wire::DisallowedByDisclosure => Some(RejectionReason::DisallowedByDisclosure),
        Wire::RequiresExactAnswer => Some(RejectionReason::RequiresExactAnswer),
        Wire::ContinuationForbidsApproximate => Some(RejectionReason::ContinuationForbidsApproximate),
        Wire::StagedOverlayPresent => Some(RejectionReason::StagedOverlayPresent),
        Wire::ExpiryProjectionRequired => Some(RejectionReason::ExpiryProjectionRequired),
        Wire::ValidTimeIncompatible => Some(RejectionReason::ValidTimeIncompatible),
        Wire::ErasureUnitSensitive => Some(RejectionReason::ErasureUnitSensitive),
        Wire::MissingIndex => Some(RejectionReason::MissingIndex),
        Wire::OrderNotSatisfied => Some(RejectionReason::OrderNotSatisfied),
        Wire::NonUniqueKey => Some(RejectionReason::NonUniqueKey),
        Wire::ResidualPredicatePresent => Some(RejectionReason::ResidualPredicatePresent),
        Wire::OverflowRequiresCompleteFold => Some(RejectionReason::OverflowRequiresCompleteFold),
        Wire::EagerBoundCheckRequired => Some(RejectionReason::EagerBoundCheckRequired),
        Wire::OverMemoryBound => Some(RejectionReason::OverMemoryBound),
        Wire::NoActiveRouter => Some(RejectionReason::NoActiveRouter),
        Wire::NoRetainedState => Some(RejectionReason::NoRetainedState),
        Wire::NotDeltaEligible => Some(RejectionReason::NotDeltaEligible),
        Wire::HigherEstimatedCost => Some(RejectionReason::HigherEstimatedCost),
        Wire::SpeculationBudgetExhausted => Some(RejectionReason::SpeculationBudgetExhausted),
        Wire::StatisticsUnavailable => Some(RejectionReason::StatisticsUnavailable),
        Wire::UnsupportedShape => Some(RejectionReason::UnsupportedShape),
        Wire::StatisticsStale => Some(RejectionReason::StatisticsStale),
        Wire::NonCommutingJoin => Some(RejectionReason::NonCommutingJoin),
    });
    work_step::required(decoded).map_err(|fault| match fault {
        TagFault::Unknown => invalid("unknown plan receipt rejection reason"),
        TagFault::Unspecified => invalid("unspecified plan receipt rejection reason"),
    })
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    #[test]
    fn query_work_distinguishes_optional_tags_from_unknown_and_missing_required_values() {
        assert_eq!(access_path_from_wire(0).unwrap_err().message(), "unspecified query work access path");
        assert_eq!(access_path_from_wire(-1).unwrap_err().message(), "unknown query work access path");
        assert_eq!(executor_from_wire(0).unwrap(), None);
        assert_eq!(exact_fallback_from_wire(0).unwrap(), None);
        assert!(executor_from_wire(-1).is_err());
        assert!(exact_fallback_from_wire(-1).is_err());
        for bad in [0, -1] {
            assert!(plan_domain_from_wire(bad).is_err());
            assert!(physical_strategy_from_wire(bad).is_err());
            assert!(selection_basis_from_wire(bad).is_err());
            assert!(rejection_reason_from_wire(bad).is_err());
        }
    }

    #[test]
    fn the_rejection_window_preserves_the_original_prefix() {
        let alternatives = [17, 7, 23];
        for (limit, expected) in [(0, 0), (1, 1), (3, 3), (usize::MAX, 3)] {
            let reported = work_step::reported(&alternatives, limit);
            assert_eq!(reported, &alternatives[..expected]);
            assert!(work_step::alternatives_fit(reported.len(), limit));
        }
    }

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
    fn total_and_spatial_evidence_cannot_borrow_a_nearby_strategy() {
        use PhysicalStrategy as Strategy;

        for (access, chosen, exact, joined, accepted) in [
            (AccessPath::Total, Strategy::GroupIndexOnly, true, false, true),
            (AccessPath::Total, Strategy::OrderedIndexSeek, true, false, false),
            (AccessPath::Total, Strategy::GroupOrderedSeek, true, false, false),
            (AccessPath::Spatial, Strategy::RankSpatialDistance, false, true, true),
            (AccessPath::Spatial, Strategy::RankSpatialDistance, false, false, false),
            (AccessPath::Spatial, Strategy::RankSpatialRegion, false, true, false),
            (AccessPath::VectorExact, Strategy::RankVectorApproximate, true, false, false),
        ] {
            let plan = PlanReceipt::new(chosen.domain(), chosen, SelectionBasis::OnlyLegalCandidate);
            assert_eq!(validate_plan_for_query_work(&plan, access, None, exact, None, joined), accepted);
        }
    }

    #[test]
    fn completed_work_refuses_submit_before_tags_and_impossible_totals_before_a_missing_plan() {
        let mut work = proto::QueryWork {
            access: -1,
            executor: proto::query_work::Executor::TypedPages as i32,
            submit: Some(Default::default()),
            join: Some(proto::JoinWork {
                left_rows_examined: u64::MAX, right_rows_examined: 1, right_probes: 1, ..Default::default()
            }),
            exact: false,
            exact_fallback: proto::query_work::ExactFallback::NoActiveRouter as i32,
            ..Default::default()
        };
        let refusal = |work: &proto::QueryWork| validate_wire_read_query_work(work, true).unwrap_err();
        assert_eq!(refusal(&work).message(), "completed read query work cannot carry submit work");
        work.submit = None;
        assert_eq!(refusal(&work).message(), "unknown query work access path");
        work.access = proto::query_work::AccessPath::Spatial as i32;
        assert_eq!(refusal(&work).message(), "exact fallback contradicts approximate query work");
        work.exact = true;
        assert_eq!(refusal(&work).message(), "query work join breakdown is inconsistent");
        work.join = None;
        assert_eq!(refusal(&work).message(), "completed read query work is missing its plan receipt");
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
