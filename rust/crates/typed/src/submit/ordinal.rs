//! Positions in receipts refer to submitted slots. Erasure IDs are an exception:
//! they address the physical decision log, including a terminal erase suffix.
use super::{BoundCrossing, Capacity, Evidence, Refusal, SubmitSite, order::{ArmSlots, submitted_slot}};
use ordinal_step as step;
use std::collections::BTreeSet;

#[path = "ordinal_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ordinal_step;

pub struct SubmissionOrdinals(Layout);

enum Layout {
    Identity { primary: usize, alternative: usize },
    Permuted { primary: Vec<u32>, alternative: Vec<u32> },
}

/// Borrow the order from the admitted staged manifest or a local preparation.
/// A missing slot never silently falls back to its physical ordinal.
#[derive(Clone, Copy)]
pub struct SubmittedSlots<'a> {
    primary: ArmSlots<'a>,
    alternative: ArmSlots<'a>,
}

impl<'a> SubmittedSlots<'a> {
    pub fn staged(primary: &'a [u32], alternative: &'a [u32]) -> Self {
        Self { primary: ArmSlots::Staged(primary), alternative: ArmSlots::Staged(alternative) }
    }

    pub fn mutation(self, site: SubmitSite, ordinal: u32) -> Option<u32> {
        match site {
            SubmitSite::Condition => None,
            SubmitSite::Primary => submitted_slot(self.primary, ordinal),
            SubmitSite::Alternative => submitted_slot(self.alternative, ordinal),
        }
    }

    pub fn contributors(
        self, site: SubmitSite, mutations: &mut BTreeSet<u32>, crossing: &mut Option<BoundCrossing>,
    ) -> Option<()> {
        if !step::discloses(site == SubmitSite::Condition, crossing.map(|at| at.site == site)) { return None; }
        let first = match *crossing {
            Some(at) => Some(BoundCrossing { mutation_index: self.mutation(site, at.mutation_index)?, ..at }),
            None => None,
        };
        let projected = mutations.iter().map(|&i| self.mutation(site, i)).collect::<Option<BTreeSet<_>>>()?;
        if !step::keeps_each(mutations.len(), projected.len()) { return None; }
        *mutations = projected;
        *crossing = first;
        Some(())
    }
}

impl SubmissionOrdinals {
    pub(super) fn identity(primary: usize, alternative: usize) -> Self {
        Self(Layout::Identity { primary, alternative })
    }

    pub(super) fn permuted(primary: Vec<u32>, alternative: Vec<u32>) -> Self {
        Self(Layout::Permuted { primary, alternative })
    }

    fn slots(&self) -> SubmittedSlots<'_> {
        match &self.0 {
            Layout::Identity { primary, alternative } => SubmittedSlots {
                primary: ArmSlots::Identity(*primary), alternative: ArmSlots::Identity(*alternative),
            },
            Layout::Permuted { primary, alternative } => SubmittedSlots::staged(primary, alternative),
        }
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
        self.slots().contributors(site, &mut detail.contributors.mutations, &mut detail.first_crossing)
    }

    /// Gives the mutation that a refusal names its submitted slot. Conditions name their own add/guard sequence, never a
    /// mutation arm.
    fn named(&self, site: SubmitSite, cause: &mut Refusal) -> Option<()> {
        let Some(mutation) = named_mutation(cause) else { return Some(()) };
        if step::names_mutation(site == SubmitSite::Condition) {
            *mutation = step::index_of(self.slots().mutation(site, step::ordinal_of(*mutation)?)?);
        }
        Some(())
    }

    /// Gives each ordinal its submitted slot.
    fn renumber<'e>(&self, site: SubmitSite, ordinals: impl Iterator<Item = &'e mut u32>) -> Option<()> {
        for ordinal in ordinals { *ordinal = self.slots().mutation(site, *ordinal)?; }
        Some(())
    }

    pub fn evidence(&self, evidence: &mut Evidence) -> Option<()> {
        match evidence {
            Evidence::Applied { branch, adds, row_deadlines, cancelled, .. } => {
                let site = (*branch).into();
                self.renumber(site, adds.iter_mut().map(|add| &mut add.mutation_ordinal))?;
                self.renumber(site, row_deadlines.iter_mut().map(|edit| &mut edit.mutation_ordinal))?;
                self.renumber(site, cancelled.iter_mut().map(|edit| &mut edit.mutation_ordinal))?;
                // A cancellation from an erase can precede a cancellation
                // from an ordinary edit in the submitted arm.
                if matches!(self.0, Layout::Permuted { .. }) {
                    adds.sort_by_key(|add| add.mutation_ordinal);
                    row_deadlines.sort_by_key(|edit| edit.mutation_ordinal);
                    cancelled.sort_by_key(|edit| edit.mutation_ordinal);
                }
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
        let local = layout.slots();
        assert_eq!(local.mutation(SubmitSite::Primary, 1), Some(1));
        assert_eq!(local.mutation(SubmitSite::Primary, 2), None);
        assert_eq!(local.mutation(SubmitSite::Alternative, 0), None);
        let staged = SubmittedSlots::staged(&[1, 0], &[1]);
        assert_eq!(staged.mutation(SubmitSite::Condition, 0), None);
        assert_eq!(staged.mutation(SubmitSite::Primary, 0), Some(1));
        assert_eq!(staged.mutation(SubmitSite::Primary, 2), None);
        assert_eq!(staged.mutation(SubmitSite::Alternative, 0), None);
        assert_eq!(staged.mutation(SubmitSite::Alternative, u32::MAX), None);
    }

    #[test]
    fn disclosure_projects_together_and_fails_closed_on_an_unbound_crossing() {
        let map = SubmittedSlots::staged(&[1, 0], &[2, 0, 1]);
        let mut edits = BTreeSet::from([0, 2]);
        let mut crossing = Some(BoundCrossing { site: SubmitSite::Alternative, mutation_index: 2, headroom: 3 });
        assert!(map.contributors(SubmitSite::Primary, &mut edits, &mut crossing).is_none());
        assert_eq!(edits, BTreeSet::from([0, 2]));
        assert_eq!(crossing.unwrap().mutation_index, 2);
        map.contributors(SubmitSite::Alternative, &mut edits, &mut crossing).unwrap();
        assert_eq!(edits, BTreeSet::from([1, 2]));
        assert_eq!(crossing.unwrap().mutation_index, 1);
        assert!(map.contributors(SubmitSite::Condition, &mut edits, &mut crossing).is_none());
        assert!(SubmittedSlots::staged(&[], &[1, 0, 0])
            .contributors(SubmitSite::Alternative, &mut edits, &mut crossing).is_none());
        assert_eq!(crossing.unwrap().mutation_index, 1);
        assert_eq!(edits, BTreeSet::from([1, 2]));
    }
}
