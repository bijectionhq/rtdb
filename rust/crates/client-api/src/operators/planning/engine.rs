//! Translate internal plan receipts into a public explanation.

use super::{AccessClass, ReadExplain};
use rtdb_typed_model::planning::{PhysicalStrategy, PlanReceipt};
use std::fmt::Write as _;

/// Explain an RTDB plan. The choice alone has examined no rows.
pub(super) fn explain(receipt: &PlanReceipt) -> ReadExplain {
    let access = access_class(receipt.chosen);
    ReadExplain {
        access,
        exact: access != AccessClass::Approximate,
        rows_examined: None,
        bytes_read: None,
        detail: Some(detail(receipt)),
    }
}

const fn access_class(strategy: PhysicalStrategy) -> AccessClass {
    match strategy {
        PhysicalStrategy::NoAccess
        | PhysicalStrategy::JoinNested | PhysicalStrategy::JoinSeek
        | PhysicalStrategy::JoinMerge | PhysicalStrategy::JoinSorted
        | PhysicalStrategy::JoinOrderCosted | PhysicalStrategy::JoinOrderStatic
        | PhysicalStrategy::GroupMaintainedDelta | PhysicalStrategy::GroupRetainedPages
        | PhysicalStrategy::GroupMaterializedFold
        | PhysicalStrategy::RankFused
        | PhysicalStrategy::WindowTopKPerPartition | PhysicalStrategy::WindowMaterializedSort => AccessClass::None,
        PhysicalStrategy::PrimaryKeySeek | PhysicalStrategy::OrderedIndexSeek | PhysicalStrategy::UnitsSeek
        | PhysicalStrategy::JoinExistence | PhysicalStrategy::JoinPoints
        | PhysicalStrategy::JoinRuns | PhysicalStrategy::JoinBatch
        | PhysicalStrategy::ProbeBatch | PhysicalStrategy::ProbeRun
        | PhysicalStrategy::GroupIndexOnly | PhysicalStrategy::GroupOrderedSeek
        | PhysicalStrategy::RankSpatialRegion | PhysicalStrategy::RankSpatialDistance
        | PhysicalStrategy::RankTextBm25
        | PhysicalStrategy::WindowStreamingIndex => AccessClass::Indexed,
        PhysicalStrategy::PrimaryColumnarScan | PhysicalStrategy::PlaceScan
        | PhysicalStrategy::WholeTableScan | PhysicalStrategy::RankVectorExact => AccessClass::Scan,
        PhysicalStrategy::RankVectorApproximate => AccessClass::Approximate,
    }
}

/// The receipt bounds the number of alternatives shown.
fn detail(receipt: &PlanReceipt) -> String {
    let mut text = format!("{}: {} ({})", receipt.domain.as_str(), receipt.chosen.as_str(), receipt.basis.as_str());
    for (at, other) in receipt.rejected.iter().enumerate() {
        let lead = if at == 0 { "; not" } else { "," };
        // Writing to a `String` cannot fail.
        let _ = write!(text, "{lead} {} ({})", other.strategy.as_str(), other.reason.as_str());
    }
    text
}

#[cfg(test)]
mod tests {
    use super::{AccessClass, PhysicalStrategy, PlanReceipt, explain};
    use rtdb_typed_model::planning::{PlanDomain, RejectedCandidate, RejectionReason, SelectionBasis};

    #[test]
    fn a_receipt_becomes_a_class_and_one_line_of_text() {
        let explained = explain(&PlanReceipt::with_rejected(
            PlanDomain::Rank,
            PhysicalStrategy::RankVectorExact,
            SelectionBasis::DeterministicFallback,
            [
                RejectedCandidate::new(PhysicalStrategy::RankVectorApproximate, RejectionReason::NoActiveRouter),
                RejectedCandidate::new(PhysicalStrategy::RankVectorApproximate, RejectionReason::DisallowedByScope),
            ],
        ));
        assert_eq!((explained.access, explained.exact), (AccessClass::Scan, true));
        assert_eq!((explained.rows_examined, explained.bytes_read), (None, None));
        assert_eq!(
            explained.detail.as_deref(),
            Some("rank: rank_vector_exact (deterministic_fallback); not rank_vector_approximate (no_active_router), \
                  rank_vector_approximate (disallowed_by_scope)"),
        );
        assert_eq!(explained.redacted().detail, None);
    }

    #[test]
    fn an_approximate_ranking_is_never_explained_as_exact() {
        let explained = explain(&PlanReceipt::new(
            PlanDomain::Rank, PhysicalStrategy::RankVectorApproximate, SelectionBasis::DeclarativePreference,
        ));
        assert_eq!((explained.access, explained.exact), (AccessClass::Approximate, false));
    }
}
