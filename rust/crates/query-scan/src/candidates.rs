use std::{collections::BTreeSet, sync::Arc};

use arrow_array::{Array, FixedSizeBinaryArray, builder::FixedSizeBinaryBuilder};
use arrow_buffer::Buffer;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{id::Iid, error::Result};

pub struct OrderedIidBuffer {
    values: Vec<[u8; 16]>,
    reservation: Arc<MemoryReservation>,
}

impl OrderedIidBuffer {
    pub fn with_capacity(capacity: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(Self::reserved_bytes(capacity)?)?;
        let mut values = Vec::new();
        values.try_reserve_exact(capacity).map_err(|error| invalid(crate::errors::ORDERED_IID_CAPACITY, error))?;
        Ok(Self { values, reservation })
    }

    fn reserved_bytes(capacity: usize) -> Result<usize> {
        capacity.checked_mul(16).and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(|| invalid(crate::errors::ORDERED_IID_CAPACITY, "Ordered IID buffer exceeds addressable memory"))
    }

    pub fn len(&self) -> usize { self.values.len() }
    pub fn is_empty(&self) -> bool { self.values.is_empty() }
    pub fn iter(&self) -> impl Iterator<Item = Iid> + '_ { self.values.iter().copied().map(Iid) }

    pub fn push(&mut self, iid: Iid) {
        assert!(self.len() < self.values.capacity(), "Ordered IID buffer requires admitted capacity");
        self.values.push(iid.0);
    }

    fn reserve(&mut self, capacity: usize) -> Result<()> {
        let current = self.values.capacity();
        if capacity <= current { return Ok(()); }

        let retained = Self::reserved_bytes(capacity)?;
        let peak = retained.checked_add(current * 16)
            .ok_or_else(|| invalid(crate::errors::ORDERED_IID_CAPACITY, "Ordered IID growth exceeds addressable memory"))?;
        let charge = Arc::get_mut(&mut self.reservation).expect("Ordered IID buffer owns its reservation");
        let previous = charge.bytes();
        charge.grow_to(peak)?;
        let growth = self.values.try_reserve_exact(capacity - self.values.len());
        charge.shrink_to(if growth.is_ok() { retained } else { previous })?;
        growth.map_err(|error| invalid(crate::errors::ORDERED_IID_CAPACITY, error))
    }

    /// Grows the buffer to hold `capacity`, as `reserve` does, or answers `false` and changes nothing where the budget has
    /// no room for it.
    fn try_reserve(&mut self, capacity: usize) -> Result<bool> {
        let current = self.values.capacity();
        if capacity <= current { return Ok(true); }
        let retained = Self::reserved_bytes(capacity)?;
        let peak = retained.checked_add(current * 16)
            .ok_or_else(|| invalid(crate::errors::ORDERED_IID_CAPACITY, "Ordered IID growth exceeds addressable memory"))?;
        let charge = Arc::get_mut(&mut self.reservation).expect("Ordered IID buffer owns its reservation");
        let previous = charge.bytes();
        let Some(mut growth) = charge.budget().try_reserve(peak.saturating_sub(previous)) else { return Ok(false); };
        charge.absorb(Arc::get_mut(&mut growth).expect("a fresh reservation is unshared"))?;
        let grown = self.values.try_reserve_exact(capacity - self.values.len());
        charge.shrink_to(if grown.is_ok() { retained } else { previous })?;
        grown.map_err(|error| invalid(crate::errors::ORDERED_IID_CAPACITY, error))?;
        Ok(true)
    }

    fn sort_distinct(&mut self) {
        self.values.sort_unstable();
        self.values.dedup();
    }

    /// Merges a posting chunk into a sorted, distinct aggregate. An empty buffer starts the aggregate.
    pub fn merge_distinct(&mut self, mut chunk: Self, limit: usize) -> Result<bool> {
        debug_assert!(self.values.windows(2).all(|pair| pair[0] < pair[1]));
        chunk.sort_distinct();
        chunk.values.retain(|iid| self.values.binary_search(iid).is_err());
        let mut previous = self.len();
        let mut added = chunk.len();
        let Some(len) = previous.checked_add(added).filter(|&len| len <= limit) else {
            return Ok(false);
        };
        if added == 0 { return Ok(true); }
        if previous == 0 {
            *self = chunk;
            return Ok(true);
        }

        let capacity = self.values.capacity();
        if len > capacity {
            let preferred = len.max(capacity.saturating_mul(2)).min(limit);
            if !self.try_reserve(preferred)? { self.reserve(len)?; }
        }
        self.values.resize(len, [0; 16]);
        let mut write = len;
        while added != 0 {
            write -= 1;
            if previous != 0 && self.values[previous - 1] > chunk.values[added - 1] {
                previous -= 1;
                self.values[write] = self.values[previous];
            } else {
                added -= 1;
                self.values[write] = chunk.values[added];
            }
        }
        Ok(true)
    }

    pub fn into_sorted_membership(mut self) -> Result<CandidateIids> {
        if !self.values.windows(2).all(|pair| pair[0] < pair[1]) { self.sort_distinct(); }
        let Self { values, reservation } = self;
        let values = FixedSizeBinaryArray::try_new(16, Buffer::from_vec(values.into_flattened()), None)
            .map_err(|error| invalid(crate::errors::CANDIDATE_IID, error))?;
        Ok(CandidateIids { values, _reservation: reservation })
    }

    pub fn sorted_membership(&self, memory: &Arc<MemoryBudget>) -> Result<CandidateIids> {
        let mut sorted = Self::with_capacity(self.len(), memory)?;
        sorted.values.extend_from_slice(&self.values);
        sorted.into_sorted_membership()
    }
}

#[derive(Clone)]
pub struct CandidateIids {
    values: FixedSizeBinaryArray,
    _reservation: Arc<MemoryReservation>,
}

impl CandidateIids {
    pub fn from_set(iids: BTreeSet<Iid>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::build(iids.len(), iids, memory)
    }

    pub fn from_sorted(iids: &[Iid], memory: &Arc<MemoryBudget>) -> Result<Self> {
        if !iids.windows(2).all(|pair| pair[0] < pair[1]) {
            return Err(invalid(crate::errors::CANDIDATE_IID, "Candidate IIDs must be strictly increasing"));
        }
        Self::build(iids.len(), iids.iter().copied(), memory)
    }

    fn build(capacity: usize, iids: impl IntoIterator<Item = Iid>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(256usize.saturating_add(capacity.saturating_mul(16)))?;
        let mut values = FixedSizeBinaryBuilder::with_capacity(capacity, 16);
        for iid in iids { values.append_value(iid.0).map_err(|error| invalid(crate::errors::CANDIDATE_IID, error))?; }
        Ok(Self { values: values.finish(), _reservation: reservation })
    }

    pub fn len(&self) -> usize { self.values.len() }
    pub fn is_empty(&self) -> bool { self.values.is_empty() }
    pub fn iter(&self) -> impl Iterator<Item = Iid> + '_ {
        (0..self.len()).map(|row| Iid(self.values.value(row).try_into().expect("fixed width iid")))
    }

    fn lower_bound(&self, iid: Iid) -> usize {
        let (mut first, mut end) = (0, self.len());
        while first < end {
            let middle = first + (end - first) / 2;
            if self.values.value(middle) < iid.0.as_slice() { first = middle + 1; } else { end = middle; }
        }
        first
    }

    pub fn contains(&self, iid: Iid) -> bool { self.intersects(iid, iid) }

    pub fn intersects(&self, lower: Iid, upper: Iid) -> bool {
        let row = self.lower_bound(lower);
        row < self.len() && self.values.value(row) <= upper.0.as_slice()
    }

    pub fn position(&self, iid: Iid) -> Option<usize> {
        let row = self.lower_bound(iid);
        (row < self.len() && self.values.value(row) == iid.0.as_slice()).then_some(row)
    }

    pub fn retain(self, keep: impl Fn(Iid) -> bool, memory: &Arc<MemoryBudget>) -> Result<Self> {
        if self.iter().all(&keep) { return Ok(self); }
        Self::build(self.len(), self.iter().filter(|&iid| keep(iid)), memory)
    }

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

    pub fn is_empty(self) -> bool { self.len() == 0 }

    pub fn contains(self, iid: &Iid) -> bool {
        match self { Self::Arrow(iids) => iids.contains(*iid), Self::Set(iids) => iids.contains(iid) }
    }

    pub fn intersects(self, lower: Iid, upper: Iid) -> bool {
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

fn invalid(code: rtdb_value::error::Code, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(code, message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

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
