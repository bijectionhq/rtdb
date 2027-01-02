use std::{ops::Range, sync::Arc};

use arrow_array::{Array, BooleanArray};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::Result;

use crate::invalid;

pub struct PredicateSelection {
    mask: BooleanArray,
    count: usize,
    _reservation: Arc<MemoryReservation>,
}

impl PredicateSelection {
    pub fn bitmap_bound(len: usize) -> usize { crate::selection_step::bitmap_bound(len) }

    pub fn settled(values: BooleanBuffer, mut reservation: Arc<MemoryReservation>) -> Result<Self> {
        let mask = BooleanArray::new(values, None);
        let lease = crate::memory::sole_charge(&mut reservation)?;
        let bytes = mask.get_array_memory_size();
        lease.settle_to(bytes)?;
        Ok(Self { count: mask.true_count(), mask, _reservation: reservation })
    }

    pub fn from_bits(bits: impl ExactSizeIterator<Item = bool>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(Self::bitmap_bound(bits.len()))?;
        let values = bits.collect::<BooleanBuffer>();
        Self::settled(values, reservation)
    }

    pub fn build(
        len: usize, memory: &Arc<MemoryBudget>, fill: impl FnOnce(&mut BooleanBufferBuilder) -> Result<()>,
    ) -> Result<Self> {
        let reservation = memory.reserve(Self::bitmap_bound(len))?;
        let mut bits = BooleanBufferBuilder::new(len);
        fill(&mut bits)?;
        let selection = Self::settled(bits.finish(), reservation)?;
        selection.validate_len(len)?;
        Ok(selection)
    }

    pub fn is_empty(&self) -> bool { crate::selection_step::selects_none(self.count) }

    pub fn is_all(&self) -> bool { crate::selection_step::selects_all(self.count, self.mask.len()) }

    pub fn validate_len(&self, len: usize) -> Result<()> {
        if !crate::selection_step::mask_fits(self.mask.len(), len) {
            return Err(invalid(crate::errors::COLUMN_FILTER, "Filter predicate length differs from its batch"));
        }
        Ok(())
    }

    pub fn from_arrow(mask: BooleanArray, reservation: Arc<MemoryReservation>) -> Result<Self> {
        if mask.null_count() == 0 || crate::selection_step::null_slots_clear(mask.true_count(), mask.values().count_set_bits()) {
            // Search's builder leaves the value bits clear in null slots.
            return Self::settled(mask.into_parts().0, reservation);
        }
        let budget = Arc::clone(reservation.budget());
        let prepared = crate::kernel::prep_null_mask_filter_from_array(&mask, &budget)?;
        let values = prepared
            .array()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| invalid(crate::errors::COLUMN_FILTER, "A prepared filter is not a boolean array"))?
            .clone();
        drop(mask);
        // The custom Buffer inside `values` keeps its FundedAllocation alive until `PredicateSelection` drops.
        Ok(Self { count: values.true_count(), mask: values, _reservation: budget.reserve(0)? })
    }

    pub fn mask(&self) -> &BooleanArray { &self.mask }

    pub fn count(&self) -> usize { self.count }

    pub fn contains(&self, row: usize) -> bool { self.mask.value(row) }

    pub fn intersect(&self, other: &Self, memory: &Arc<MemoryBudget>) -> Result<Self> {
        self.validate_len(other.mask.len())?;
        let reservation = memory.reserve(Self::bitmap_bound(self.mask.len()))?;
        let values = self.mask.values() & other.mask.values();
        Self::settled(values, reservation)
    }

    pub fn contiguous_span(&self) -> Option<Range<usize>> {
        self.contiguous_prefix(self.count)
    }

    /// The first `limit` surviving positions, when a single source range covers them.
    pub fn contiguous_prefix(&self, limit: usize) -> Option<Range<usize>> {
        let requested = self.count.min(limit);
        if self.is_all() { return crate::selection_step::single_span(0, requested, requested); }
        let (start, end) = self.mask.values().set_slices().next()?;
        let stop = start.checked_add(requested)?;
        crate::selection_step::single_span(start, end.min(stop), requested)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sliced_null_positions_never_contribute_to_selection_or_count() {
        use arrow_buffer::NullBuffer;

        let memory = MemoryBudget::new(1 << 20);
        for hidden in [false, true] {
            let mask = BooleanArray::new(
                BooleanBuffer::from(vec![true, true, hidden, true, false, true]),
                Some(NullBuffer::from(vec![true, true, false, true, true, true])),
            ).slice(1, 4);
            let selection = PredicateSelection::from_arrow(mask, memory.reserve(512).unwrap()).unwrap();
            selection.validate_len(4).unwrap();
            assert_eq!(selection.count(), 2);
            assert_eq!(selection.contiguous_span(), None);
            assert_eq!(selection.contiguous_prefix(0), None);
            assert_eq!(selection.contiguous_prefix(1), Some(0..1));
            assert_eq!(selection.contiguous_prefix(2), None);
            assert_eq!([0, 1, 2, 3].map(|i| selection.contains(i)), [true, false, true, false]);
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn only_logical_bits_count_and_incomplete_masks_refuse() {
        let memory = MemoryBudget::new(4096);
        let empty = PredicateSelection::from_bits(std::iter::empty(), &memory).unwrap();
        assert!(empty.is_empty() && empty.is_all());
        assert_eq!(empty.contiguous_prefix(1), None);
        assert!(empty.validate_len(1).is_err());
        drop(empty);
        let bits = BooleanBuffer::from(vec![true, false, true, true, false, true]);
        let selection = PredicateSelection::settled(bits.slice(1, 4), memory.reserve(512).unwrap()).unwrap();
        assert_eq!(selection.count(), 2);
        assert_eq!(selection.contiguous_span(), Some(1..3));
        assert_eq!(selection.contiguous_prefix(usize::MAX), Some(1..3));
        assert_eq!(selection.contiguous_prefix(1), Some(1..2));
        assert!(!selection.is_all());
        drop(selection);
        for emitted in [0, 1, 3] {
            let result = PredicateSelection::build(2, &memory, |bits| {
                bits.append_n(emitted, true);
                Ok(())
            });
            assert_eq!(result.err().unwrap().code, crate::errors::COLUMN_FILTER);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn intersect_combines_selection_bitmaps_and_rejects_mismatched_lengths() {
        let memory = MemoryBudget::new(4096);
        let a = PredicateSelection::from_bits([true, true, false, true, false].into_iter(), &memory).unwrap();
        let b = PredicateSelection::from_bits([false, true, true, true, false].into_iter(), &memory).unwrap();
        let both = a.intersect(&b, &memory).unwrap();
        assert_eq!(both.count(), 2);
        assert_eq!((0..5).map(|i| both.contains(i)).collect::<Vec<_>>(), vec![false, true, false, true, false]);
        let shorter = PredicateSelection::from_bits([true, true].into_iter(), &memory).unwrap();
        assert_eq!(a.intersect(&shorter, &memory).err().unwrap().code, crate::errors::COLUMN_FILTER);
        drop((a, b, both, shorter));
        assert_eq!(memory.used_bytes(), 0);
    }
}
