//! Receipts and erasure identities address the batch in submission order.
use super::{BoundCrossing, Capacity, Evidence, Refusal, order::bounded_slot};
use ordinal_step as step;
use std::collections::BTreeSet;

#[path = "ordinal_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ordinal_step;

pub struct SubmissionOrdinals {
    mutations: usize,
}

impl SubmissionOrdinals {
    pub(super) fn identity(mutations: usize) -> Self {
        Self { mutations }
    }

    fn mutation(&self, ordinal: u32) -> Option<u32> {
        bounded_slot(ordinal, self.mutations)
    }

    fn contributors(
        &self, mutations: &mut BTreeSet<u32>, crossing: &mut Option<BoundCrossing>,
    ) -> Option<()> {
        if let Some(at) = crossing { self.mutation(at.mutation_index)?; }
        for &slot in mutations.iter() { self.mutation(slot)?; }
        Some(())
    }

    pub fn refusal(&self, cause: &mut Refusal) -> Option<()> {
        match cause {
            Refusal::CapacityExceeded(capacity) => self.capacity(capacity),
            cause => self.named(cause),
        }
    }

    fn capacity(&self, capacity: &mut Capacity) -> Option<()> {
        let Some(detail) = &mut capacity.disclosure else { return Some(()) };
        self.contributors(&mut detail.contributors.mutations, &mut detail.first_crossing)
    }

    fn named(&self, cause: &mut Refusal) -> Option<()> {
        let Some(mutation) = named_mutation(cause) else { return Some(()) };
        *mutation = step::index_of(self.mutation(step::ordinal_of(*mutation)?)?);
        Some(())
    }

    /// Gives each ordinal its submitted slot.
    fn validate<'e>(&self, ordinals: impl Iterator<Item = &'e mut u32>) -> Option<()> {
        for ordinal in ordinals { *ordinal = self.mutation(*ordinal)?; }
        Some(())
    }

    pub fn evidence(&self, evidence: &mut Evidence) -> Option<()> {
        match evidence {
            Evidence::Applied { adds, row_deadlines, cancelled, .. } => {
                self.validate(adds.iter_mut().map(|add| &mut add.mutation_ordinal))?;
                self.validate(row_deadlines.iter_mut().map(|edit| &mut edit.mutation_ordinal))?;
                self.validate(cancelled.iter_mut().map(|edit| &mut edit.mutation_ordinal))?;
                Some(())
            }
            Evidence::Unrecorded(reason) | Evidence::Refused(reason) => self.refusal(reason),
            Evidence::Validated { .. } => Some(()),
        }
    }
}

/// The index in a refusal that addresses a mutation of the batch.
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

#[test]
fn ordinals_address_the_submitted_mutations() {
    let order = SubmissionOrdinals::identity(2);
    assert_eq!(order.mutation(1), Some(1));
    assert_eq!(order.mutation(2), None);
}
