#[path = "candidates_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod candidates_step;

use crate::invalid;
use std::{collections::BTreeSet, sync::Arc};

use arrow_array::{Array, FixedSizeBinaryArray, builder::FixedSizeBinaryBuilder};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{algebra::cut, id::Iid, error::Result};

#[derive(Clone)]
pub struct CandidateIids {
    values: FixedSizeBinaryArray,
    _reservation: Arc<MemoryReservation>,
}

impl CandidateIids {
    pub fn from_set(iids: BTreeSet<Iid>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::build(iids.len(), iids, memory)
    }

    #[cfg(test)]
    pub fn from_sorted(iids: &[Iid], memory: &Arc<MemoryBudget>) -> Result<Self> {
        if !iids.is_sorted_by(|left, right| left < right) {
            return Err(invalid(crate::errors::CANDIDATE_IID, "Candidate IIDs must be strictly increasing"));
        }
        Self::build(iids.len(), iids.iter().copied(), memory)
    }

    fn build(capacity: usize, iids: impl IntoIterator<Item = Iid>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(candidates_step::reservation_bytes(capacity))?;
        let mut values = FixedSizeBinaryBuilder::with_capacity(capacity, 16);
        for iid in iids { values.append_value(iid.0).map_err(|error| invalid(crate::errors::CANDIDATE_IID, error.to_string()))?; }
        Ok(Self { values: values.finish(), _reservation: reservation })
    }

    pub fn len(&self) -> usize { self.values.len() }
    pub fn is_empty(&self) -> bool { candidates_step::empty(self.len()) }
    #[allow(clippy::expect_used, reason = "`build` makes the array 16 bytes wide.")]
    fn iid_at(&self, row: usize) -> Iid {
        Iid(self.values.value(row).try_into().expect("fixed width iid"))
    }

    pub fn iter(&self) -> impl Iterator<Item = Iid> + '_ {
        (0..self.len()).map(|row| self.iid_at(row))
    }

    fn candidate(&self, row: usize) -> Option<u128> {
        candidates_step::row_at(row, self.len()).map(|at| u128::from_be_bytes(self.iid_at(at).0))
    }

    /// How many of the ids, which strictly increase, lie below `iid`.
    fn lower_bound(&self, iid: Iid) -> usize {
        let lower = u128::from_be_bytes(iid.0);
        cut::partition_point(self.values.value_data().as_chunks::<16>().0, |held| {
            candidates_step::precedes(u128::from_be_bytes(*held), lower)
        })
    }

    pub fn contains(&self, iid: Iid) -> bool { self.intersects(iid, iid) }

    pub fn intersects(&self, lower: Iid, upper: Iid) -> bool {
        let row = self.lower_bound(lower);
        candidates_step::within_upper(self.candidate(row), u128::from_be_bytes(upper.0))
    }

    pub fn position(&self, iid: Iid) -> Option<usize> {
        let row = self.lower_bound(iid);
        candidates_step::position_of(row, self.candidate(row), u128::from_be_bytes(iid.0))
    }

    pub fn retain(self, keep: impl Fn(Iid) -> bool, memory: &Arc<MemoryBudget>) -> Result<Self> {
        if self.iter().all(&keep) { return Ok(self); }
        Self::build(self.len(), self.iter().filter(|&iid| keep(iid)), memory)
    }

    #[cfg(test)]
    pub fn select_visible(&self, visible: &[bool], memory: &Arc<MemoryBudget>) -> Result<Self> {
        if visible.len() != self.len() { return Err(invalid(crate::errors::VERIFIER_IID, "Visibility mask differs from its candidate selection")); }
        let count = visible.iter().filter(|&&selected| selected).count();
        if count == self.len() { return Ok(self.clone()); }
        Self::build(count, self.iter().zip(visible).filter_map(|(iid, &selected)| selected.then_some(iid)), memory)
    }
}

#[derive(Clone, Copy)]
pub enum IidScope<'a> {
    Arrow(&'a CandidateIids),
    Set(&'a BTreeSet<Iid>),
}

impl<'a> IidScope<'a> {
    pub fn len(self) -> usize {
        match self { Self::Arrow(iids) => iids.len(), Self::Set(iids) => iids.len() }
    }

    pub fn is_empty(self) -> bool { candidates_step::empty(self.len()) }

    pub fn contains(self, iid: &Iid) -> bool {
        match self { Self::Arrow(iids) => iids.contains(*iid), Self::Set(iids) => iids.contains(iid) }
    }

    pub fn intersects(self, lower: Iid, upper: Iid) -> bool {
        if candidates_step::reversed(u128::from_be_bytes(lower.0), u128::from_be_bytes(upper.0)) { return true; }
        match self {
            Self::Arrow(iids) => iids.intersects(lower, upper),
            Self::Set(iids) => iids.range(lower..=upper).next().is_some(),
        }
    }

    pub fn iter(self) -> impl Iterator<Item = Iid> + 'a {
        let (arrow, set) = match self {
            Self::Arrow(iids) => (Some(iids), None),
            Self::Set(iids) => (None, Some(iids)),
        };
        arrow.into_iter().flat_map(CandidateIids::iter).chain(set.into_iter().flat_map(|iids| iids.iter().copied()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candidate_bounds_follow_the_most_significant_byte_first() {
        let low = Iid(255u128.to_be_bytes());
        let high = Iid(256u128.to_be_bytes());
        let scope = CandidateIids::from_sorted(&[low, high], &MemoryBudget::new(4096)).unwrap();
        assert_eq!(scope.position(low), Some(0));
        assert_eq!(scope.position(high), Some(1));
        assert!(!scope.intersects(Iid(257u128.to_be_bytes()), Iid([255; 16])));
        assert_eq!(candidates_step::reservation_bytes(usize::MAX), usize::MAX);
        assert_eq!(candidates_step::reservation_bytes(usize::MAX / 16), usize::MAX);
    }

    #[test]
    fn path_and_scan_need_the_same_candidate_at_a_closed_endpoint() {
        use crate::PageRange;
        let memory = MemoryBudget::new(4096);
        let id = |n| Iid([n; 16]);
        let ids = [id(1), id(9)];
        let set = BTreeSet::from(ids);
        let arrow = CandidateIids::from_sorted(&ids, &memory).unwrap();
        let path = PageRange { lower: id(1), upper: id(8) };
        for scope in [IidScope::Set(&set), IidScope::Arrow(&arrow)] {
            let clipped = path.confined(Some((id(2), id(9))));
            assert!(scope.intersects(path.lower, path.upper));
            assert!(!scope.intersects(clipped.lower, clipped.upper));
            let edge = path.confined(Some((id(0), id(1))));
            assert!(scope.intersects(edge.lower, edge.upper));
            assert!(scope.intersects(id(8), id(1)));
            let gap = path.confined(Some((id(9), id(9))));
            assert!(gap.lower > gap.upper);
        }
    }

    #[test]
    fn ordered_index_candidate_scope_stays_in_sorted_arrow_storage() {
        let memory = MemoryBudget::new(4096);
        let first = Iid([1; 16]);
        let last = Iid([9; 16]);
        let scope = CandidateIids::from_sorted(&[first, last], &memory).unwrap();
        assert_eq!(scope.values.value(0), first.as_bytes());
        assert_eq!(scope.values.value(1), last.as_bytes());
        assert!(scope.intersects(Iid([0; 16]), first));
        assert!(!scope.intersects(Iid([2; 16]), Iid([8; 16])));
        assert_eq!(scope.iter().collect::<Vec<_>>(), [first, last]);
        assert_eq!(memory.used_bytes(), 256 + 2 * 16);
    }

    #[test]
    fn unfunded_nomination_cannot_become_an_empty_selection() {
        let memory = MemoryBudget::new(256);
        assert!(CandidateIids::from_set([Iid([1; 16])].into(), &memory).is_err());
        assert_eq!(memory.used_bytes(), 0);
        assert!(CandidateIids::from_set(BTreeSet::new(), &memory).unwrap().is_empty());
    }

    #[test]
    fn borrowed_offer_blocks_the_next_nomination_until_last_drop() {
        let bytes = 256 + 16;
        let parent = MemoryBudget::new(bytes);
        let child = parent.scope();
        let ids = [Iid([1; 16])];
        let offer = CandidateIids::from_sorted(&ids, &child).unwrap();
        let borrowed = offer.clone();
        drop(offer);
        assert!(CandidateIids::from_sorted(&ids, &child).is_err());
        assert_eq!((parent.used_bytes(), child.used_bytes()), (bytes, bytes));
        assert_eq!(borrowed.position(ids[0]), Some(0));
        drop(borrowed);
        assert_eq!((parent.used_bytes(), child.used_bytes()), (0, 0));

        let tight = parent.scope_with_limit(bytes - 1);
        assert!(CandidateIids::from_sorted(&ids, &tight).is_err());
        assert_eq!((parent.used_bytes(), tight.used_bytes()), (0, 0));
        let retry = CandidateIids::from_sorted(&ids, &child).unwrap();
        assert_eq!(retry.position(ids[0]), Some(0));
    }

    #[test]
    fn visibility_keeps_the_grant_for_an_unchanged_arrow_scope() {
        let memory = MemoryBudget::new(4096);
        let first = Iid([1; 16]);
        let last = Iid([9; 16]);
        let scope = CandidateIids::from_sorted(&[first, last], &memory).unwrap();
        let kept = scope.select_visible(&[true, true], &memory).unwrap();
        assert!(Arc::ptr_eq(&scope._reservation, &kept._reservation));
        let narrowed = scope.select_visible(&[false, true], &memory).unwrap();
        assert_eq!(narrowed.position(last), Some(0));
        assert_eq!(narrowed.position(first), None);
        drop((scope, kept));
        assert_eq!(memory.used_bytes(), 256 + 16);
    }
}
