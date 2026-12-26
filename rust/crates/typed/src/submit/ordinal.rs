//! Positions in receipts refer to submitted slots. Erasure IDs are an exception:
//! they address the physical decision log, including a terminal erase suffix.
use super::{BoundCrossing, Evidence, Refusal, SubmitSite};
use std::collections::BTreeSet;

pub struct SubmissionOrdinals(Layout);

enum Layout {
    Identity { primary: usize, alternative: usize },
    Permuted { primary: Vec<u32>, alternative: Vec<u32> },
}

/// Borrow the order from the admitted staged manifest or a local preparation.
/// A missing slot never silently falls back to its physical ordinal.
#[derive(Clone, Copy)]
pub struct SubmittedSlots<'a> {
    primary: &'a [u32],
    alternative: &'a [u32],
    identity: Option<(usize, usize)>,
}

impl<'a> SubmittedSlots<'a> {
    pub fn staged(primary: &'a [u32], alternative: &'a [u32]) -> Self {
        Self { primary, alternative, identity: None }
    }

    pub fn mutation(self, site: SubmitSite, ordinal: u32) -> Option<u32> {
        let alternative = match site {
            SubmitSite::Condition => return None,
            SubmitSite::Primary => false,
            SubmitSite::Alternative => true,
        };
        if let Some((left, right)) = self.identity {
            let count = if alternative { right } else { left };
            return ((ordinal as usize) < count).then_some(ordinal);
        }
        let arm = if alternative { self.alternative } else { self.primary };
        arm.get(ordinal as usize).copied().filter(|&original| (original as usize) < arm.len())
    }

    pub fn contributors(
        self, site: SubmitSite, mutations: &mut BTreeSet<u32>, crossing: &mut Option<BoundCrossing>,
    ) -> Option<()> {
        if site == SubmitSite::Condition { return None; }
        let mut first = *crossing;
        if let Some(at) = &mut first {
            if at.site != site { return None; }
            at.mutation_index = self.mutation(site, at.mutation_index)?;
        }
        let projected = mutations.iter().map(|&i| self.mutation(site, i)).collect::<Option<BTreeSet<_>>>()?;
        if projected.len() != mutations.len() { return None; }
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
                primary: &[], alternative: &[], identity: Some((*primary, *alternative)),
            },
            Layout::Permuted { primary, alternative } => SubmittedSlots::staged(primary, alternative),
        }
    }

    pub fn refusal(&self, cause: &mut Refusal) -> Option<()> {
        use Refusal::*;
        let (site, cause) = match cause {
            At { site, cause } => (*site, cause.as_mut()),
            cause => (SubmitSite::Primary, cause),
        };
        match cause {
            At { .. } => return None,
            CapacityExceeded(capacity) => {
                if let Some(detail) = &mut capacity.disclosure {
                    self.slots().contributors(site, &mut detail.contributors.mutations, &mut detail.first_crossing)?;
                }
            }
            CounterBound { mutation } | CounterType { mutation } | ZeroVector { mutation }
            | RowDeadline { mutation } | Expired { mutation } | RowAbsent { mutation }
            | InvalidMutation { mutation } | IncompatibleDefinition { mutation, .. }
            | IndexBuilding { mutation, .. } | StageHeld { mutation, .. }
            | Erased { mutation, .. } | BindingClosed { mutation, .. }
            | BindingConflict { mutation, .. } | BindingProposalExpired { mutation, .. }
            | GenerationBelowFloor { mutation, .. } | Duplicate { mutation: Some(mutation), .. }
            | HoldUnfound { mutation, .. } => {
                // Conditions name their own add/guard sequence, never a mutation arm.
                if site != SubmitSite::Condition {
                    *mutation = self.slots().mutation(site, u32::try_from(*mutation).ok()?)? as usize;
                }
            }
            _ => {}
        }
        Some(())
    }

    pub fn evidence(&self, evidence: &mut Evidence) -> Option<()> {
        match evidence {
            Evidence::Applied { branch, adds, row_deadlines, cancelled, .. } => {
                let site = (*branch).into();
                let original = |ordinal| self.slots().mutation(site, ordinal);
                for add in adds.iter_mut() { add.mutation_ordinal = original(add.mutation_ordinal)?; }
                for edit in row_deadlines.iter_mut() { edit.mutation_ordinal = original(edit.mutation_ordinal)?; }
                for edit in cancelled.iter_mut() { edit.mutation_ordinal = original(edit.mutation_ordinal)?; }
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

#[cfg(test)]
mod tests {
    use super::*;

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
