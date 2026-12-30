//! Shared wire codec and strict validation for `rtdb.v1.tables.QueryWork` and `PlanReceipt`.
//!
//! Both `rtdb-adapter-server` and remote clients (`crates/rtdb`) share these
//! functions so wire plan evidence carries identical bounds, enum closure, and
//! strategy-consistency guarantees across embedded and remote paths.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod work_step;

use rtdb_typed_plan::{
    planning::{
        MAX_REJECTED_ALTERNATIVES, PhysicalStrategy, PlanDomain, PlanReceipt, RejectedCandidate, RejectionReason,
        SelectionBasis,
    },
};
use rtdb_read::read::{AccessPath, ExactFallback, Executor};
use rtdb_wire::status::Status;

use super::{invalid, proto};
use work_step::{PlanFault, PlanWork, TagFault};

const _: () = {
    assert!(proto::query_work::AccessPath::Spatial as i32 == work_step::SPATIAL);
    assert!(proto::query_work::Executor::TypedPages as i32 == work_step::TYPED_PAGES);
};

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
    decode_plan(wire, None)
}

fn decode_plan(wire: &proto::PlanReceipt, work: Option<PlanWork>) -> Result<PlanReceipt, Status> {
    let alternatives = work_step::alternatives_step(&wire.rejected, MAX_REJECTED_ALTERNATIVES)
        .ok_or_else(|| invalid("plan receipt exceeds bounded rejected alternatives"))?;
    let domain = plan_domain_from_wire(wire.domain)?;
    let chosen = physical_strategy_from_wire(wire.chosen)?;
    let basis = selection_basis_from_wire(wire.basis)?;
    let mut rejected = Vec::with_capacity(alternatives.len());
    for candidate in alternatives {
        rejected.push(RejectedCandidate::new(
            physical_strategy_from_wire(candidate.strategy)?,
            rejection_reason_from_wire(candidate.reason)?,
        ));
    }
    let receipt = PlanReceipt { domain, chosen, basis, rejected };
    let formed = receipt.is_well_formed();
    let strategy = work_step::strategy_class(physical_strategy_to_wire(receipt.chosen) as i32);
    work_step::checked_plan_step(receipt, formed, strategy, work).map_err(|fault| invalid(match fault {
        PlanFault::Malformed => "plan receipt is inconsistent or contains duplicate alternatives",
        PlanFault::Contradiction => "plan receipt contradicts query work fields",
    }))
}

fn requirement(executor: Executor) -> work_step::Requirement {
    use work_step::Method;

    work_step::requirement_step(match executor {
        Executor::TypedPages => Method::TypedPages,
        Executor::IndexOnlyCount => Method::IndexOnlyCount,
        Executor::IndexOnlyRows => Method::IndexOnlyRows,
        Executor::LateMaterialize => Method::LateMaterialize,
        Executor::PrimaryColumnar => Method::PrimaryColumnar,
        Executor::PrimaryArrowFilter => Method::PrimaryArrowFilter,
        Executor::StrictScan => Method::StrictScan,
    })
}

/// Validate that a decoded [`PlanReceipt`] is consistent with its enclosing
/// [`QueryWork`]'s `access`, optional `executor`, `exact`, `exact_fallback`,
/// and whether the query carries a joined breakdown (`has_join`).
/// A vector left leg of `Shape::NearestJoin` must explicitly request exact ranking.
pub fn validate_plan_for_query_work(
    plan: &PlanReceipt,
    access: AccessPath,
    executor: Option<Executor>,
    exact: bool,
    exact_fallback: Option<ExactFallback>,
    has_join: bool,
) -> bool {
    let work = plan_work(access, executor, exact, exact_fallback, has_join);
    let strategy = work_step::strategy_class(physical_strategy_to_wire(plan.chosen) as i32);
    work_step::checked_plan_step(plan, plan.is_well_formed(), strategy, Some(work)).is_ok()
}

fn plan_work(
    access: AccessPath, executor: Option<Executor>, exact: bool, exact_fallback: Option<ExactFallback>, has_join: bool,
) -> PlanWork {
    let path = work_step::access_class(access_to_wire(access) as i32);
    PlanWork { path, executor: executor.map(requirement), exact, fallback: exact_fallback.is_some(), join: has_join }
}

fn read_execution(work: &proto::QueryWork) -> Result<(AccessPath, Option<Executor>, Option<ExactFallback>), Status> {
    let (tag, executor) = work_step::read_tags(work.submit.is_some(), work.access, work.executor)
        .ok_or_else(|| invalid("completed read query work cannot carry submit work"))?;
    let access = access_path_from_wire(tag)?;
    let executor = executor_from_wire(executor)?;
    let fallback = work_step::fallback_tag_step(tag, executor.map(requirement), work.exact_fallback)
        .ok_or_else(|| invalid("query work executor contradicts access path"))?;
    let exact_fallback = exact_fallback_from_wire(fallback)?;
    Ok((access, executor, exact_fallback))
}

/// Validate a completed `ReadPage.work[i]` entry against its expected plan-presence rule:
/// `expect_plan == false` for `Answer::Described` (metadata query), `true` for all other shapes.
pub fn validate_wire_read_query_work(
    work: &proto::QueryWork,
    expect_plan: bool,
) -> Result<Option<PlanReceipt>, Status> {
    let (access, executor, exact_fallback) = read_execution(work)?;
    let join = work.join.as_ref().map(|join| work_step::Join {
        access: work.access, executor: work.executor,
        left: join.left_rows_examined, right: join.right_rows_examined,
        total: work.rows_examined, probes: join.right_probes,
    });
    use work_step::{CompletionFault, ReceiptFault};
    let receipt = work_step::completed_receipt_step(work.exact, exact_fallback.is_some(), join, expect_plan, work.plan.as_ref())
        .map_err(|fault| invalid(match fault {
            ReceiptFault::Completion(CompletionFault::Fallback) => "exact fallback contradicts approximate query work",
            ReceiptFault::Completion(CompletionFault::Join) => "query work join breakdown is inconsistent",
            ReceiptFault::Unexpected => "Describe query work must not carry a plan receipt",
            ReceiptFault::Missing => "completed read query work is missing its plan receipt",
        }))?;
    receipt.map(|wire_plan| {
        let stated = plan_work(access, executor, work.exact, exact_fallback, work.join.is_some());
        decode_plan(wire_plan, Some(stated))
    }).transpose()
}

/// Validate a `Refusal.work[i]` entry on a refused read.
/// Refused reads must never carry a plan receipt, join breakdown, submit work,
/// returned rows, exact fallback reason, or index names.
pub fn validate_wire_refusal_query_work(work: &proto::QueryWork) -> Result<AccessPath, Status> {
    let tag = work_step::refused_access_step(
        work.access, work.submit.is_some(), work.plan.is_some(), work.join.is_some(), work.rows_returned,
        work.exact_fallback, (work.index.is_some(), work.secondary_index.is_some()),
    ).ok_or_else(|| invalid("refusal query work carries forbidden completion fields"))?;
    access_path_from_wire(tag)
}

// Both directions of each required tag use one exhaustive table. The numbers checked
// against prost are also the inputs to the access and strategy contracts.
macro_rules! encode_tag {
    ($value:expr, $native:ident, $wire:path, { $($from:ident => $to:ident = $number:literal,)* }) => {{
        use $wire as Wire;
        match $value { $($native::$from => Wire::$to,)* }
    }};
}

macro_rules! decode_tag {
    ($value:expr, $native:ident, $wire:path, { $($from:ident => $to:ident = $number:literal,)* }) => {{
        use $wire as Wire;
        const _: () = {
            assert!(Wire::Unspecified as i32 == 0);
            $(assert!(Wire::$to as i32 == $number);)*
        };
        match $value {
            Wire::Unspecified => None,
            $(Wire::$to => Some($native::$from),)*
        }
    }};
}

macro_rules! access_path_tags {
    ($direction:ident, $value:expr) => {
        $direction!($value, AccessPath, proto::query_work::AccessPath, {
            NoAccess => NoAccess = 1,
            PartitionSeek => PartitionSeek = 2,
            PrimaryKeySeek => PrimaryKeySeek = 12,
            OrderedIndexSeek => OrderedIndexSeek = 3,
            UnitsSeek => UnitsSeek = 4,
            WholeTable => WholeTable = 5,
            Text => Text = 6,
            VectorExact => VectorExact = 7,
            VectorApproximate => VectorApproximate = 8,
            Spatial => Spatial = 9,
            Fuse => Fuse = 10,
            Total => Total = 11,
        })
    };
}

pub fn access_to_wire(value: AccessPath) -> proto::query_work::AccessPath {
    access_path_tags!(encode_tag, value)
}

fn access_path_from_wire(wire: i32) -> Result<AccessPath, Status> {
    let decoded = proto::query_work::AccessPath::try_from(wire).map(|tag| access_path_tags!(decode_tag, tag));
    work_step::required(decoded).map_err(|fault| match fault {
        TagFault::Unknown => invalid("unknown query work access path"),
        TagFault::Unspecified => invalid("unspecified query work access path"),
    })
}

fn executor_from_wire(wire: i32) -> Result<Option<Executor>, Status> {
    let decoded = proto::query_work::Executor::try_from(wire).map(|tag| decode_tag!(tag, Executor, proto::query_work::Executor, {
        TypedPages => TypedPages = 1,
        IndexOnlyCount => IndexOnlyCount = 2,
        IndexOnlyRows => IndexOnlyRows = 3,
        LateMaterialize => LateMaterialize = 4,
        PrimaryColumnar => PrimaryColumnar = 5,
        PrimaryArrowFilter => PrimaryArrowFilter = 6,
        StrictScan => StrictScan = 7,
    }));
    work_step::optional_tag_step(decoded).map_err(|_| invalid("unknown query work executor"))
}

fn exact_fallback_from_wire(wire: i32) -> Result<Option<ExactFallback>, Status> {
    let decoded = proto::query_work::ExactFallback::try_from(wire).map(|tag| decode_tag!(tag, ExactFallback, proto::query_work::ExactFallback, {
        ReaderScope => ReaderScope = 1,
        NoActiveRouter => NoActiveRouter = 2,
    }));
    work_step::optional_tag_step(decoded).map_err(|_| invalid("unknown query work exact fallback"))
}

macro_rules! plan_domain_tags {
    ($direction:ident, $value:expr) => {
        $direction!($value, PlanDomain, proto::plan_receipt::PlanDomain, {
            Scan => Scan = 1,
            Group => Group = 5,
            Rank => Rank = 6,
        })
    };
}

fn plan_domain_to_wire(value: PlanDomain) -> proto::plan_receipt::PlanDomain {
    plan_domain_tags!(encode_tag, value)
}

fn plan_domain_from_wire(wire: i32) -> Result<PlanDomain, Status> {
    let decoded = proto::plan_receipt::PlanDomain::try_from(wire).map(|tag| plan_domain_tags!(decode_tag, tag));
    work_step::required(decoded).map_err(|fault| match fault {
        TagFault::Unknown => invalid("unknown plan receipt domain"),
        TagFault::Unspecified => invalid("unspecified plan receipt domain"),
    })
}

macro_rules! physical_strategy_tags {
    ($direction:ident, $value:expr) => {
        $direction!($value, PhysicalStrategy, proto::plan_receipt::PhysicalStrategy, {
            NoAccess => NoAccess = 1,
            PrimaryKeySeek => PrimaryKeySeek = 2,
            OrderedIndexSeek => OrderedIndexSeek = 3,
            UnitsSeek => UnitsSeek = 4,
            PrimaryColumnarScan => PrimaryColumnarScan = 5,
            PartitionScan => PartitionScan = 6,
            WholeTableScan => WholeTableScan = 7,
            GroupIndexOnly => GroupIndexOnly = 20,
            RankVectorApproximate => RankVectorApproximate = 25,
            RankVectorExact => RankVectorExact = 26,
            RankSpatialRegion => RankSpatialRegion = 27,
            RankSpatialDistance => RankSpatialDistance = 28,
            RankTextBm25 => RankTextBm25 = 29,
            RankFused => RankFused = 30,
        })
    };
}

fn physical_strategy_to_wire(value: PhysicalStrategy) -> proto::plan_receipt::PhysicalStrategy {
    physical_strategy_tags!(encode_tag, value)
}

fn physical_strategy_from_wire(wire: i32) -> Result<PhysicalStrategy, Status> {
    let decoded = proto::plan_receipt::PhysicalStrategy::try_from(wire).map(|tag| physical_strategy_tags!(decode_tag, tag));
    work_step::required(decoded).map_err(|fault| match fault {
        TagFault::Unknown => invalid("unknown plan receipt physical strategy"),
        TagFault::Unspecified => invalid("unspecified plan receipt physical strategy"),
    })
}

macro_rules! selection_basis_tags {
    ($direction:ident, $value:expr) => {
        $direction!($value, SelectionBasis, proto::plan_receipt::SelectionBasis, {
            OnlyLegalCandidate => OnlyLegalCandidate = 1,
            CompleteZero => CompleteZero = 2,
            CostEstimated => CostEstimated = 3,
            DeclarativePreference => DeclarativePreference = 4,
            AdaptiveRuntime => AdaptiveRuntime = 5,
            DeterministicFallback => DeterministicFallback = 6,
        })
    };
}

fn selection_basis_to_wire(basis: SelectionBasis) -> proto::plan_receipt::SelectionBasis {
    selection_basis_tags!(encode_tag, basis)
}

fn selection_basis_from_wire(wire: i32) -> Result<SelectionBasis, Status> {
    let decoded = proto::plan_receipt::SelectionBasis::try_from(wire).map(|tag| selection_basis_tags!(decode_tag, tag));
    work_step::required(decoded).map_err(|fault| match fault {
        TagFault::Unknown => invalid("unknown plan receipt selection basis"),
        TagFault::Unspecified => invalid("unspecified plan receipt selection basis"),
    })
}

macro_rules! rejection_reason_tags {
    ($direction:ident, $value:expr) => {
        $direction!($value, RejectionReason, proto::plan_receipt::RejectionReason, {
            DisallowedByScope => DisallowedByDisclosure = 1,
            RequiresExactAnswer => RequiresExactAnswer = 2,
            ContinuationForbidsApproximate => ContinuationForbidsApproximate = 3,
            StagedOverlayPresent => StagedOverlayPresent = 4,
            ExpiryProjectionRequired => ExpiryProjectionRequired = 5,
            ValidTimeIncompatible => ValidTimeIncompatible = 6,
            RowExclusionSensitive => RowExclusionSensitive = 7,
            MissingIndex => MissingIndex = 8,
            OrderNotSatisfied => OrderNotSatisfied = 9,
            NonUniqueKey => NonUniqueKey = 10,
            ResidualPredicatePresent => ResidualPredicatePresent = 11,
            OverflowRequiresCompleteFold => OverflowRequiresCompleteFold = 12,
            EagerBoundCheckRequired => EagerBoundCheckRequired = 13,
            OverMemoryBound => OverMemoryBound = 14,
            NoActiveRouter => NoActiveRouter = 15,
            NoRetainedState => NoRetainedState = 16,
            NotDeltaEligible => NotDeltaEligible = 17,
            HigherEstimatedCost => HigherEstimatedCost = 18,
            SpeculationBudgetExhausted => SpeculationBudgetExhausted = 19,
            StatisticsUnavailable => StatisticsUnavailable = 20,
            UnsupportedShape => UnsupportedShape = 21,
            StatisticsStale => StatisticsStale = 22,
        })
    };
}

fn rejection_reason_to_wire(value: RejectionReason) -> proto::plan_receipt::RejectionReason {
    rejection_reason_tags!(encode_tag, value)
}

fn rejection_reason_from_wire(wire: i32) -> Result<RejectionReason, Status> {
    let decoded = proto::plan_receipt::RejectionReason::try_from(wire).map(|tag| rejection_reason_tags!(decode_tag, tag));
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
    fn only_defined_access_and_strategy_tags_have_a_plan_class() {
        for tag in -1..=34 {
            assert_eq!(work_step::access_class(tag).is_some(), access_path_from_wire(tag).is_ok());
            assert_eq!(work_step::strategy_class(tag).is_some(), physical_strategy_from_wire(tag).is_ok());
        }
    }

    #[test]
    fn only_the_executor_can_be_omitted_from_a_plan_match() {
        use work_step::{Access, Choice, Requirement, plan_matches};

        let ordered = Some(Access::Ordered);
        let seek = Some(Choice::Seek);
        assert!(plan_matches(true, ordered, seek, None, true, false, false));
        assert!(plan_matches(true, ordered, seek, Some(Requirement::IndexRows), true, false, false));
        assert!(!plan_matches(true, ordered, seek, Some(Requirement::IndexCount), true, false, false));
        assert!(!plan_matches(true, None, seek, None, true, false, false));
        assert!(!plan_matches(true, ordered, None, None, true, false, false));
        assert!(!plan_matches(true, None, None, None, true, false, false));
    }

    #[test]
    fn query_work_distinguishes_optional_tags_from_unknown_and_missing_required_values() {
        assert_eq!(access_path_from_wire(0).unwrap_err().message(), "unspecified query work access path");
        assert_eq!(access_path_from_wire(-1).unwrap_err().message(), "unknown query work access path");
        assert_eq!(executor_from_wire(0).unwrap(), None);
        assert_eq!(exact_fallback_from_wire(0).unwrap(), None);
        for unknown in [i32::MIN, -1, 8, i32::MAX] {
            assert_eq!(executor_from_wire(unknown).unwrap_err().message(), "unknown query work executor");
        }
        for unknown in [i32::MIN, -1, 3, i32::MAX] {
            assert_eq!(exact_fallback_from_wire(unknown).unwrap_err().message(), "unknown query work exact fallback");
        }
        assert_eq!(exact_fallback_from_wire(1).unwrap(), Some(ExactFallback::ReaderScope));
        assert_eq!(exact_fallback_from_wire(2).unwrap(), Some(ExactFallback::NoActiveRouter));
        for retired in (8..=19).chain(21..=24).chain(31..=33) {
            assert!(physical_strategy_from_wire(retired).is_err());
            assert!(work_step::strategy_class(retired).is_none());
        }
        for retired in [2, 3, 4, 7] {
            assert!(plan_domain_from_wire(retired).is_err());
        }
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
            assert_eq!(work_step::alternatives_step(reported, limit), Some(reported));
            let original = work_step::alternatives_step(&alternatives, limit);
            assert_eq!(original, (expected == alternatives.len()).then_some(alternatives.as_slice()));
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
    fn only_a_completed_read_with_the_expected_receipt_can_open_its_plan() {
        use work_step::{CompletionFault, ReceiptFault, completed_receipt_step};
        let admit = |expected, plan: Option<u64>| completed_receipt_step(true, false, None, expected, plan);
        assert!(matches!(admit(false, None), Ok(None)));
        assert!(matches!(admit(true, Some(41)), Ok(Some(41))));
        assert!(matches!(admit(true, None), Err(ReceiptFault::Missing)));
        assert!(matches!(admit(false, Some(41)), Err(ReceiptFault::Unexpected)));
        assert!(matches!(
            completed_receipt_step(false, true, None, false, Some(41)),
            Err(ReceiptFault::Completion(CompletionFault::Fallback)),
        ));
    }

    #[test]
    fn executor_access_uses_the_reported_tag_before_decoding_fallback() {
        use proto::query_work::{AccessPath as Path, Executor as Method};
        use work_step::fallback_tag_step;
        assert_eq!(fallback_tag_step(0, None, 1), None);
        assert_eq!(fallback_tag_step(13, None, 2), None);
        for access in 1..=12 {
            assert_eq!(fallback_tag_step(access, None, i32::MIN), Some(i32::MIN));
            assert_eq!(fallback_tag_step(access, Some(requirement(Executor::TypedPages)), 2), Some(2));
        }
        for (method, path) in [
            (Method::IndexOnlyCount, Path::OrderedIndexSeek),
            (Method::IndexOnlyRows, Path::OrderedIndexSeek),
            (Method::LateMaterialize, Path::OrderedIndexSeek),
            (Method::PrimaryColumnar, Path::PrimaryKeySeek),
            (Method::PrimaryArrowFilter, Path::PrimaryKeySeek),
            (Method::StrictScan, Path::WholeTable),
        ] {
            for access in 1..=12 {
                let work = proto::QueryWork { access, executor: method as i32, exact_fallback: -1, ..Default::default() };
                let expected = if access == path as i32 {
                    "unknown query work exact fallback"
                } else {
                    "query work executor contradicts access path"
                };
                assert_eq!(read_execution(&work).unwrap_err().message(), expected);
            }
        }
    }

    #[test]
    fn executor_requirements_survive_the_wire_projection() {
        use proto::query_work::Executor as Wire;
        use work_step::Requirement;
        let rule = |method: Wire| executor_from_wire(method as i32).unwrap().map(requirement);
        assert!(rule(Wire::Unspecified).is_none());
        assert!(matches!(rule(Wire::TypedPages), Some(Requirement::Any)));
        assert!(matches!(rule(Wire::IndexOnlyCount), Some(Requirement::IndexCount)));
        assert!(matches!(rule(Wire::IndexOnlyRows), Some(Requirement::IndexRows)));
        assert!(matches!(rule(Wire::LateMaterialize), Some(Requirement::IndexRows)));
        assert!(matches!(rule(Wire::PrimaryColumnar), Some(Requirement::Primary)));
        assert!(matches!(rule(Wire::PrimaryArrowFilter), Some(Requirement::Primary)));
        assert!(matches!(rule(Wire::StrictScan), Some(Requirement::Scan)));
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
    fn malformed_plan_precedes_disagreement_with_the_completed_read() {
        let mut plan = PlanReceipt::new(PlanDomain::Group, PhysicalStrategy::PartitionScan, SelectionBasis::OnlyLegalCandidate);
        let mut work = proto::QueryWork {
            access: proto::query_work::AccessPath::WholeTable as i32,
            exact: true, plan: Some(plan_receipt_to_wire(&plan)), ..Default::default()
        };
        let refusal = |work: &proto::QueryWork| validate_wire_read_query_work(work, true).unwrap_err();
        assert_eq!(refusal(&work).message(), "plan receipt is inconsistent or contains duplicate alternatives");
        plan.domain = PlanDomain::Scan;
        work.plan = Some(plan_receipt_to_wire(&plan));
        assert_eq!(refusal(&work).message(), "plan receipt contradicts query work fields");
        work.access = proto::query_work::AccessPath::PartitionSeek as i32;
        assert_eq!(validate_wire_read_query_work(&work, true).unwrap(), Some(plan));
    }

    #[test]
    fn a_describe_receipt_cannot_mask_bad_completion_evidence() {
        let mut work = proto::QueryWork {
            access: proto::query_work::AccessPath::NoAccess as i32,
            exact: false,
            exact_fallback: proto::query_work::ExactFallback::ReaderScope as i32,
            plan: Some(Default::default()),
            ..Default::default()
        };
        let refusal = |work: &proto::QueryWork| validate_wire_read_query_work(work, false).unwrap_err();
        assert_eq!(refusal(&work).message(), "exact fallback contradicts approximate query work");
        work.exact_fallback = 0;
        assert_eq!(refusal(&work).message(), "Describe query work must not carry a plan receipt");
        work.plan = None;
        assert_eq!(validate_wire_read_query_work(&work, false).unwrap(), None);
    }

    #[test]
    fn only_a_spatial_typed_read_can_report_a_join() {
        use proto::query_work::{AccessPath as Path, Executor as Method};
        for (access, executor, expected) in [
            (Path::Spatial, Method::TypedPages, "completed read query work is missing its plan receipt"),
            (Path::Spatial, Method::Unspecified, "query work join breakdown is inconsistent"),
            (Path::VectorExact, Method::TypedPages, "query work join breakdown is inconsistent"),
        ] {
            let work = proto::QueryWork {
                access: access as i32, executor: executor as i32, exact: true,
                join: Some(Default::default()), ..Default::default()
            };
            assert_eq!(validate_wire_read_query_work(&work, true).unwrap_err().message(), expected);
        }
    }

    #[test]
    fn join_totals_never_wrap_and_rows_need_a_probe() {
        use work_step::{SPATIAL, TYPED_PAGES, joined_step};
        assert!(joined_step(SPATIAL, TYPED_PAGES, u64::MAX, 0, u64::MAX, 0));
        assert!(!joined_step(SPATIAL, TYPED_PAGES, u64::MAX, 1, 0, 1));
        assert!(!joined_step(SPATIAL, TYPED_PAGES, 4, 1, 5, 0));
        assert!(joined_step(SPATIAL, TYPED_PAGES, 4, 1, 5, 1));
    }

    #[test]
    fn plan_receipt_round_trips_all_domains_strategies_bases_and_reasons() {
        let strategies = [
            PhysicalStrategy::NoAccess,
            PhysicalStrategy::PrimaryKeySeek,
            PhysicalStrategy::OrderedIndexSeek,
            PhysicalStrategy::UnitsSeek,
            PhysicalStrategy::PrimaryColumnarScan,
            PhysicalStrategy::PartitionScan,
            PhysicalStrategy::WholeTableScan,
            PhysicalStrategy::GroupIndexOnly,
            PhysicalStrategy::RankVectorApproximate,
            PhysicalStrategy::RankVectorExact,
            PhysicalStrategy::RankSpatialRegion,
            PhysicalStrategy::RankSpatialDistance,
            PhysicalStrategy::RankTextBm25,
            PhysicalStrategy::RankFused,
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
            RejectionReason::DisallowedByScope,
            RejectionReason::RequiresExactAnswer,
            RejectionReason::ContinuationForbidsApproximate,
            RejectionReason::StagedOverlayPresent,
            RejectionReason::ExpiryProjectionRequired,
            RejectionReason::ValidTimeIncompatible,
            RejectionReason::RowExclusionSensitive,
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
        ];
        for chunk in reasons.chunks(MAX_REJECTED_ALTERNATIVES) {
            let receipt = PlanReceipt::with_rejected(
                PlanDomain::Scan,
                PhysicalStrategy::PartitionScan,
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
            PhysicalStrategy::PartitionScan,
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
                strategy: proto::plan_receipt::PhysicalStrategy::PartitionScan as i32,
                reason: proto::plan_receipt::RejectionReason::HigherEstimatedCost as i32,
            }],
        };
        assert!(plan_receipt_from_wire(&bad_rejected_domain).is_err());

        // Contradictory self-rejection fails closed (except competing OrderedIndexSeek cost/speculation).
        let self_rejected = proto::PlanReceipt {
            domain: proto::plan_receipt::PlanDomain::Scan as i32,
            chosen: proto::plan_receipt::PhysicalStrategy::PartitionScan as i32,
            basis: proto::plan_receipt::SelectionBasis::OnlyLegalCandidate as i32,
            rejected: vec![proto::plan_receipt::RejectedCandidate {
                strategy: proto::plan_receipt::PhysicalStrategy::PartitionScan as i32,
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
            PhysicalStrategy::PartitionScan,
            SelectionBasis::OnlyLegalCandidate,
        ));
        let valid = proto::QueryWork {
            access: proto::query_work::AccessPath::PartitionSeek as i32,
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
        assert_eq!(validate_wire_refusal_query_work(&refusal_ok).unwrap(), AccessPath::NoAccess);
        let mut unknown = proto::QueryWork { access: -1, ..refusal_ok.clone() };
        assert_eq!(validate_wire_refusal_query_work(&unknown).unwrap_err().message(), "unknown query work access path");
        unknown.secondary_index = Some(String::new());
        assert_eq!(validate_wire_refusal_query_work(&unknown).unwrap_err().message(),
            "refusal query work carries forbidden completion fields");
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
