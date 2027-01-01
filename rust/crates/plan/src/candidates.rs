#[path = "candidates_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod candidates_step;

#[cfg(test)]
use rtdb_value::error::Anomaly;
use std::{collections::BTreeSet, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_storage_encoding::{algebra::cut, id::Iid};
use rtdb_value::error::Result;

#[derive(Clone)]
pub struct CandidateIids {
    values: Arc<Vec<Iid>>,
    _reservation: Arc<MemoryReservation>,
}

impl CandidateIids {
    pub fn from_set(iids: BTreeSet<Iid>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::build(iids.len(), iids, memory)
    }

    #[cfg(test)]
    pub fn from_sorted(iids: &[Iid], memory: &Arc<MemoryBudget>) -> Result<Self> {
        if !iids.is_sorted_by(|left, right| left < right) {
            return Err(Anomaly::from_code(crate::errors::CANDIDATE_IID, "Candidate IIDs must be strictly increasing"));
        }
        Self::build(iids.len(), iids.iter().copied(), memory)
    }

    fn build(capacity: usize, iids: impl IntoIterator<Item = Iid>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(candidates_step::reservation_bytes(capacity))?;
        let mut values = Vec::with_capacity(capacity);
        values.extend(iids);
        Ok(Self { values: Arc::new(values), _reservation: reservation })
    }

    pub fn len(&self) -> usize { self.values.len() }
    pub fn is_empty(&self) -> bool { candidates_step::empty(self.len()) }

    pub fn iter(&self) -> impl Iterator<Item = Iid> + '_ {
        self.values.iter().copied()
    }

    fn candidate(&self, row: usize) -> Option<u128> {
        self.values.get(candidates_step::row_at(row, self.len())?).map(|iid| u128::from_be_bytes(iid.0))
    }

    /// How many of the ids, which strictly increase, lie below `iid`.
    fn lower_bound(&self, iid: Iid) -> usize {
        let lower = u128::from_be_bytes(iid.0);
        cut::partition_point(self.values.as_slice(), |held| {
            candidates_step::precedes(u128::from_be_bytes(held.0), lower)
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
        let all_kept = self.iter().all(&keep);
        candidates_step::retain_step(self, all_kept, |original| {
            Self::build(original.len(), original.iter().filter(|&iid| keep(iid)), memory)
        })
    }

    #[cfg(test)]
    pub fn select_visible(&self, visible: &[bool], memory: &Arc<MemoryBudget>) -> Result<Self> {
        if visible.len() != self.len() { return Err(Anomaly::from_code(crate::errors::VERIFIER_IID, "Visibility mask differs from its candidate selection")); }
        let count = visible.iter().filter(|&&selected| selected).count();
        if count == self.len() { return Ok(self.clone()); }
        Self::build(count, self.iter().zip(visible).filter_map(|(iid, &selected)| selected.then_some(iid)), memory)
    }
}

#[derive(Clone, Copy)]
pub enum IidScope<'a> {
    Sorted(&'a CandidateIids),
    Set(&'a BTreeSet<Iid>),
}

impl<'a> IidScope<'a> {
    pub fn len(self) -> usize {
        match self { Self::Sorted(iids) => iids.len(), Self::Set(iids) => iids.len() }
    }

    pub fn is_empty(self) -> bool { candidates_step::empty(self.len()) }

    pub fn contains(self, iid: &Iid) -> bool {
        match self { Self::Sorted(iids) => iids.contains(*iid), Self::Set(iids) => iids.contains(iid) }
    }

    pub fn intersects(self, lower: Iid, upper: Iid) -> bool {
        candidates_step::scope_intersects(u128::from_be_bytes(lower.0), u128::from_be_bytes(upper.0), || match self {
            Self::Sorted(iids) => iids.intersects(lower, upper),
            Self::Set(iids) => iids.range(lower..=upper).next().is_some(),
        })
    }

    /// The candidates of one routed path, including both endpoints. Inverted bounds cannot prune.
    pub fn within(self, lower: Iid, upper: Iid) -> impl Iterator<Item = Iid> + 'a {
        let (lower, upper) = if lower <= upper { (lower, upper) } else { (Iid::MIN, Iid::MAX) };
        let (sorted, set) = match self {
            Self::Sorted(iids) => {
                let at = iids.lower_bound(lower);
                (iids.values.get(at..), None)
            }
            Self::Set(iids) => (None, Some(iids.range(lower..=upper))),
        };
        sorted.into_iter().flatten().take_while(move |&&iid| iid <= upper).chain(set.into_iter().flatten()).copied()
    }

    pub fn iter(self) -> impl Iterator<Item = Iid> + 'a {
        let (sorted, set) = match self {
            Self::Sorted(iids) => (Some(iids), None),
            Self::Set(iids) => (None, Some(iids)),
        };
        sorted.into_iter().flat_map(CandidateIids::iter).chain(set.into_iter().flat_map(|iids| iids.iter().copied()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_path_visits_only_its_candidates_in_both_stores() {
        let keys = [Iid([1; 16]), Iid([3; 16]), Iid([4; 16]), Iid([6; 16])];
        let set = BTreeSet::from(keys);
        let sorted = CandidateIids::from_set(set.clone(), &MemoryBudget::new(4096)).unwrap();
        for scope in [IidScope::Sorted(&sorted), IidScope::Set(&set)] {
            assert_eq!(scope.within(keys[1], keys[2]).collect::<Vec<_>>(), &keys[1..3]);
            assert_eq!(scope.within(keys[1], keys[1]).collect::<Vec<_>>(), [keys[1]]);
            assert_eq!(scope.within(keys[3], keys[0]).collect::<Vec<_>>(), keys);
            assert!(scope.within(Iid([2; 16]), Iid([2; 16])).next().is_none());
            assert!(scope.within(Iid::MAX, Iid::MAX).next().is_none());
        }
    }

    #[test]
    fn reversed_scope_bounds_never_prune_even_an_empty_store() {
        let low = Iid(255_u128.to_be_bytes());
        let high = Iid(256_u128.to_be_bytes());
        let set = BTreeSet::new();
        let sorted = CandidateIids::from_set(set.clone(), &MemoryBudget::new(256)).unwrap();
        for scope in [IidScope::Sorted(&sorted), IidScope::Set(&set)] {
            assert!(scope.intersects(high, low));
            assert!(!scope.intersects(low, high));
            assert!(!scope.intersects(low, low));
        }
    }

    #[test]
    fn retaining_every_iid_reuses_the_grant_but_narrowing_requires_a_new_one() {
        let memory = MemoryBudget::new(256 + 2 * 16);
        let first = Iid([1; 16]);
        let ids = CandidateIids::from_set([first, Iid([2; 16])].into(), &memory).unwrap();
        let kept = ids.clone().retain(|_| true, &memory).unwrap();
        assert!(Arc::ptr_eq(&ids._reservation, &kept._reservation));
        assert!(kept.retain(|iid| iid == first, &memory).is_err());
        let narrowed = ids.retain(|iid| iid == first, &MemoryBudget::new(4096)).unwrap();
        assert_eq!(narrowed.iter().collect::<Vec<_>>(), [first]);
    }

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
    fn ordered_index_candidate_scope_stays_in_sorted_storage() {
        let memory = MemoryBudget::new(4096);
        let first = Iid([1; 16]);
        let last = Iid([9; 16]);
        let scope = CandidateIids::from_sorted(&[first, last], &memory).unwrap();
        assert_eq!(scope.values[0], first);
        assert_eq!(scope.values[1], last);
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
    fn visibility_keeps_the_grant_for_an_unchanged_sorted_scope() {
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
