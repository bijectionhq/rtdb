//! Receipts and erasure identities address the selected arm in submission order.
use super::{BoundCrossing, Capacity, Evidence, Refusal, SubmitSite, order::bounded_slot};
use ordinal_step as step;
use std::collections::BTreeSet;

#[path = "ordinal_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ordinal_step;

pub struct SubmissionOrdinals {
    primary: usize,
    alternative: usize,
}

impl SubmissionOrdinals {
    pub(super) fn identity(primary: usize, alternative: usize) -> Self {
        Self { primary, alternative }
    }

    fn mutation(&self, site: SubmitSite, ordinal: u32) -> Option<u32> {
        match site {
            SubmitSite::Condition => None,
            SubmitSite::Primary => bounded_slot(ordinal, self.primary),
            SubmitSite::Alternative => bounded_slot(ordinal, self.alternative),
        }
    }

    fn contributors(
        &self, site: SubmitSite, mutations: &mut BTreeSet<u32>, crossing: &mut Option<BoundCrossing>,
    ) -> Option<()> {
        if !step::discloses(site == SubmitSite::Condition, crossing.map(|at| at.site == site)) { return None; }
        if let Some(at) = crossing { self.mutation(site, at.mutation_index)?; }
        for &slot in mutations.iter() { self.mutation(site, slot)?; }
        Some(())
    }

    pub fn refusal(&self, cause: &mut Refusal) -> Option<()> {
        let (site, cause) = match cause {
            Refusal::At { site, cause } => (*site, cause.as_mut()),
            cause => (SubmitSite::Primary, cause),
        };
        match cause {
            Refusal::At { .. } => None,
            Refusal::CapacityExceeded(capacity) => self.capacity(site, capacity),
            cause => self.named(site, cause),
        }
    }

    fn capacity(&self, site: SubmitSite, capacity: &mut Capacity) -> Option<()> {
        let Some(detail) = &mut capacity.disclosure else { return Some(()) };
        self.contributors(site, &mut detail.contributors.mutations, &mut detail.first_crossing)
    }

    /// Gives the mutation that a refusal names its submitted slot. Conditions name their own add/guard sequence, never a
    /// mutation arm.
    fn named(&self, site: SubmitSite, cause: &mut Refusal) -> Option<()> {
        let Some(mutation) = named_mutation(cause) else { return Some(()) };
        if step::names_mutation(site == SubmitSite::Condition) {
            *mutation = step::index_of(self.mutation(site, step::ordinal_of(*mutation)?)?);
        }
        Some(())
    }

    /// Gives each ordinal its submitted slot.
    fn validate<'e>(&self, site: SubmitSite, ordinals: impl Iterator<Item = &'e mut u32>) -> Option<()> {
        for ordinal in ordinals { *ordinal = self.mutation(site, *ordinal)?; }
        Some(())
    }

    pub fn evidence(&self, evidence: &mut Evidence) -> Option<()> {
        match evidence {
            Evidence::Applied { branch, adds, row_deadlines, cancelled, .. } => {
                let site = (*branch).into();
                self.validate(site, adds.iter_mut().map(|add| &mut add.mutation_ordinal))?;
                self.validate(site, row_deadlines.iter_mut().map(|edit| &mut edit.mutation_ordinal))?;
                self.validate(site, cancelled.iter_mut().map(|edit| &mut edit.mutation_ordinal))?;
                Some(())
            }
            Evidence::Unrecorded(reason) | Evidence::Refused(reason) => self.refusal(reason),
            Evidence::Validated { .. } => Some(()),
        }
    }
}

/// The index in a refusal that addresses a mutation of the selected arm.
fn named_mutation(cause: &mut Refusal) -> Option<&mut usize> {
    use Refusal::*;
    match cause {
        CounterBound { mutation } | CounterType { mutation } | ZeroVector { mutation }
        | RowDeadline { mutation } | Expired { mutation } | RowAbsent { mutation }
        | InvalidMutation { mutation } | IncompatibleDefinition { mutation, .. }
        | IndexBuilding { mutation, .. } | StageHeld { mutation, .. }
        | Erased { mutation, .. } | BindingClosed { mutation, .. }
        | BindingConflict { mutation, .. } | BindingProposalExpired { mutation, .. }
        | GenerationBelowFloor { mutation, .. } | Duplicate { mutation: Some(mutation), .. }
        | HoldUnfound { mutation, .. } => Some(mutation),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_ends_of_a_receipt_mapping_belong_to_the_selected_arm() {
        let layout = SubmissionOrdinals::identity(2, 0);
        let local = layout;
        assert_eq!(local.mutation(SubmitSite::Primary, 1), Some(1));
        assert_eq!(local.mutation(SubmitSite::Primary, 2), None);
        assert_eq!(local.mutation(SubmitSite::Alternative, 0), None);
        assert_eq!(local.mutation(SubmitSite::Condition, 0), None);
    }

    #[test]
    fn contributors_and_crossings_must_belong_to_the_selected_arm() {
        let map = SubmissionOrdinals::identity(2, 3);
        let mut edits = BTreeSet::from([0, 2]);
        let mut crossing = Some(BoundCrossing { site: SubmitSite::Alternative, mutation_index: 2, headroom: 3 });
        assert!(map.contributors(SubmitSite::Primary, &mut edits, &mut crossing).is_none());
        map.contributors(SubmitSite::Alternative, &mut edits, &mut crossing).unwrap();
        assert_eq!(edits, BTreeSet::from([0, 2]));
        assert_eq!(crossing.unwrap().mutation_index, 2);
        edits.insert(3);
        assert!(map.contributors(SubmitSite::Alternative, &mut edits, &mut crossing).is_none());
    }
}
