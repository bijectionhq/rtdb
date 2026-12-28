//! Project section access decisions onto the work receipt disclosed to this reader.

use crate::section_access::{self, Choice};
use rtdb_typed_plan::{
    algebra::{AccessPredicate, Properties},
    planning::{scope_admitted::is_public_clear, PlanReceipt, RejectedCandidate},
};

pub use crate::section_access::{RankKind, RankPlanInputs, RankStrategy, ScanPlan, ScanPlanInputs};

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
pub struct PlanChoice<T> {
    pub plan: T,
    pub receipt: PlanReceipt,
}

/// The plan of a choice, with a receipt that tells only what this reader may see.
fn told<T>(choice: Choice<T>, properties: &Properties, allow_cost_alternatives: bool) -> PlanChoice<T> {
    let rejected = choice.passed.into_iter().chain(choice.dearer)
        .map(|other| RejectedCandidate::new(other.strategy, other.reason));
    let receipt = PlanReceipt::with_rejected(choice.chosen.domain(), choice.chosen, choice.basis, rejected)
        .sanitize_for_scope(&properties.access_predicate, allow_cost_alternatives);
    PlanChoice { plan: choice.plan, receipt }
}

/// Derive the legal scan strategy from authoritative [`Properties`], staging,
/// expiry projection, and index availability (`C03-1`, `C03-4`, `F16-05`, `F16-12`).
pub fn plan_scan(inputs: ScanPlanInputs<'_>) -> PlanChoice<ScanPlan> {
    told(section_access::scan_choice(inputs), inputs.properties, inputs.allow_cost_alternatives)
}

/// Choose the bounded physical ranking strategy strictly from authoritative
/// algebra [`Properties`], scope admission, and active router state
/// (`C03-1`, `C03-4`, `F16-05`, `F16-12`).
///
/// A continuation ranks as its first page did. The generation its cursor binds names the routers of that page.
pub fn plan_rank(inputs: RankPlanInputs<'_>) -> PlanChoice<RankStrategy> {
    told(section_access::rank_choice(inputs), inputs.properties, inputs.allow_cost_alternatives)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed_plan::{
        algebra::ValidTime,
        planning::{PhysicalStrategy, PlanDomain, RejectionReason, SelectionBasis},
        ExactFallback,
    };

    fn scan(properties: &Properties) -> ScanPlanInputs<'_> {
        ScanPlanInputs {
            properties, allow_cost_alternatives: true, staged: false, reads_expiry: false, has_unit_filter: false,
            is_rows_shape: false, is_aggregate_shape: false, has_ordered_rows_plan: false, has_ordered_aggregate_plan: false,
            has_primary_columnar_plan: false, has_secondary_ordered_seek: false, every_place: false, empty_places: false,
        }
    }

    #[test]
    fn a_scan_names_the_index_that_it_passed_and_the_access_that_costs_more() {
        let properties = Properties::index_scan(vec![], false, ValidTime::Atemporal, AccessPredicate::PUBLIC, false, None);
        let rejected = |inputs| plan_scan(inputs).receipt.rejected;
        let higher = |strategy| RejectedCandidate::new(strategy, RejectionReason::HigherEstimatedCost);

        let grouped = ScanPlanInputs { is_aggregate_shape: true, has_ordered_aggregate_plan: true, ..scan(&properties) };
        let choice = plan_scan(grouped);
        assert_eq!((choice.plan, choice.receipt.domain), (ScanPlan::OrderedIndexAggregate, PlanDomain::Group));
        assert_eq!(choice.receipt.rejected, [higher(PhysicalStrategy::PartitionScan)]);

        let staged = ScanPlanInputs { staged: true, every_place: true, has_secondary_ordered_seek: true, ..grouped };
        assert_eq!(plan_scan(staged).plan, ScanPlan::WholeTableScan);
        assert_eq!(rejected(staged), [
            RejectedCandidate::new(PhysicalStrategy::GroupIndexOnly, RejectionReason::StagedOverlayPresent),
            higher(PhysicalStrategy::OrderedIndexSeek),
        ]);

        let plain = plan_scan(scan(&properties)).receipt;
        assert_eq!((plain.chosen, plain.basis), (PhysicalStrategy::PartitionScan, SelectionBasis::OnlyLegalCandidate));
        assert!(plain.rejected.is_empty());
    }

    #[test]
    fn row_filter_forces_exact_ranking_even_with_an_active_router() {
        let properties = Properties::index_scan(vec![], false, ValidTime::Atemporal, AccessPredicate {
            row_filtered: true, clear_fields_only: true, row_exclusion_sensitive: false, expiry_enforced: false,
        }, false, None);
        let choice = plan_rank(RankPlanInputs {
            kind: RankKind::Vector, properties: &properties, allow_cost_alternatives: true,
            exact_requested: false, empty_places: false, has_active_router: true, router_forced_exact: false,
        });
        assert_eq!(choice.plan, RankStrategy::VectorExact { exact_fallback: Some(ExactFallback::ReaderScope) });
        assert_eq!(choice.receipt.chosen, PhysicalStrategy::RankVectorExact);
    }
}
