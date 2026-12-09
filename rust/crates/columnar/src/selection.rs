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
    pub fn bitmap_bound(len: usize) -> usize { len.div_ceil(8) + 256 }

    pub fn settled(mask: BooleanArray, count: usize, mut reservation: Arc<MemoryReservation>) -> Result<Self> {
        let lease = Arc::get_mut(&mut reservation).expect("The filter bitmap owns its reservation");
        let bytes = mask.get_array_memory_size();
        if bytes <= lease.bytes() { lease.shrink_to(bytes)?; } else { lease.grow_to(bytes)?; }
        Ok(Self { mask, count, _reservation: reservation })
    }

    pub fn from_bits(bits: impl ExactSizeIterator<Item = bool>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(Self::bitmap_bound(bits.len()))?;
        let values = bits.collect::<BooleanBuffer>();
        let count = values.count_set_bits();
        Self::settled(BooleanArray::new(values, None), count, reservation)
    }

    pub fn build(
        len: usize, memory: &Arc<MemoryBudget>, fill: impl FnOnce(&mut BooleanBufferBuilder) -> Result<()>,
    ) -> Result<Self> {
        let reservation = memory.reserve(Self::bitmap_bound(len))?;
        let mut bits = BooleanBufferBuilder::new(len);
        fill(&mut bits)?;
        let values = bits.finish();
        debug_assert_eq!(values.len(), len);
        let count = values.count_set_bits();
        Self::settled(BooleanArray::new(values, None), count, reservation)
    }

    pub fn is_empty(&self) -> bool { self.count == 0 }

    pub fn is_all(&self) -> bool { self.count == self.mask.len() }

    pub fn validate_len(&self, len: usize) -> Result<()> {
        if self.mask.len() != len {
            return Err(invalid(crate::errors::COLUMN_FILTER, "Filter predicate length differs from its batch"));
        }
        Ok(())
    }

    pub fn from_arrow(mask: BooleanArray, reservation: Arc<MemoryReservation>) -> Result<Self> {
        let count = mask.true_count();
        if mask.null_count() == 0 || count == mask.values().count_set_bits() {
            // Search's builder leaves the value bits clear in null slots.
            return Self::settled(BooleanArray::new(mask.into_parts().0, None), count, reservation);
        }
        let budget = Arc::clone(reservation.budget());
        let prepared = crate::kernel::prep_null_mask_filter_from_array(&mask, &budget)?;
        let values = prepared
            .array()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("prep_null_mask_filter produces a BooleanArray")
            .clone();
        drop(mask);
        // The custom Buffer inside `values` keeps its FundedAllocation alive until `PredicateSelection` drops.
        Ok(Self { mask: values, count, _reservation: budget.reserve(0)? })
    }

    pub fn mask(&self) -> &BooleanArray { &self.mask }

    pub fn count(&self) -> usize { self.count }

    pub fn contains(&self, row: usize) -> bool { self.mask.value(row) }

    pub fn contiguous_span(&self) -> Option<Range<usize>> {
        let (start, end) = self.mask.values().set_slices().next()?;
        (end - start == self.count).then_some(start..end)
    }
}
