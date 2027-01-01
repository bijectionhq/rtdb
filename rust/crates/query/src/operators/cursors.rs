use std::sync::Arc;

use super::batch_shape::{Coalesce, ProjectionOrder, bound_source, coalesce, gather_extent, gather_inventory, primary_only, projection_order};

use rtdb_budget::memory::MemoryBudget;
use rtdb_value::error::Result;

use rtdb_columnar::{BatchCursor, BatchWork, BoxBatchCursor, ColumnBatch, poll_nested_batch, size_error};

pub fn single_batch<W: BatchWork + Send + ?Sized + 'static>(batch: Option<ColumnBatch>, context: Arc<W>) -> BoxBatchCursor {
    Box::new(SingleBatch { batch, context })
}

struct SingleBatch<W: ?Sized> { batch: Option<ColumnBatch>, context: Arc<W> }

#[async_trait::async_trait]
impl<W: BatchWork + Send + ?Sized> BatchCursor for SingleBatch<W> {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.context.check_cancelled()?;
        Ok(self.batch.take())
    }
}

pub fn coalesce_pages<W: BatchWork + Send + ?Sized + 'static>(input: BoxBatchCursor, context: Arc<W>) -> BoxBatchCursor {
    Box::new(CoalescingBatches { input, context, seen: 0 })
}

struct CoalescingBatches<W: ?Sized> { input: BoxBatchCursor, context: Arc<W>, seen: usize }

#[async_trait::async_trait]
impl<W: BatchWork + Send + ?Sized> BatchCursor for CoalescingBatches<W> {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let mut sources = Vec::new();
        let mut spans = Vec::new();
        let mut rows = 0usize;
        let memory = self.context.memory();
        let mut inventory = None;
        loop {
            self.context.check_cancelled()?;
            let Some(batch) = poll_nested_batch(self.input.as_mut()).await? else { break; };
            match coalesce(self.seen, rows, batch.len) {
                Coalesce::Forward(seen) => {
                    self.seen = seen;
                    return Ok(Some(batch));
                }
                Coalesce::SkipEmpty => continue,
                Coalesce::Gather => {}
            }
            let entry_bytes = std::mem::size_of::<Arc<ColumnBatch>>()
                + std::mem::size_of::<std::ops::Range<usize>>()
                + std::mem::size_of::<ColumnBatch>();
            let bytes = gather_inventory(sources.len(), entry_bytes).ok_or_else(size_error)?;
            let lease = match &mut inventory {
                Some(reservation) => reservation,
                slot => slot.insert(memory.reserve(0)?),
            };
            super::sole(lease)?.cover(bytes)?;
            spans.push(0..batch.len);
            let (total, stop) = gather_extent(rows, batch.len).ok_or_else(size_error)?;
            rows = total;
            sources.push(Arc::new(batch));
            if stop { break; }
        }
        rtdb_columnar::gather::gather_batch_spans(sources, &spans, rows, memory)
    }
}

/// An output named _iid can alias an unrelated expression.
pub(crate) fn projected_bound(input: &dyn BatchCursor, order: ProjectionOrder) -> Option<rtdb_storage_encoding::order::OrderBound> {
    use rtdb_storage_encoding::order::OrderBound;
    let bound = bound_source(order, input)?.remaining()?;
    let (key, iid, direction) = primary_only(bound.key, bound.iid, bound.direction);
    Some(OrderBound { key, iid, direction })
}

pub struct BatchProject {
    input: BoxBatchCursor,
    positions: Arc<[usize]>,
    memory: Arc<MemoryBudget>,
    order: ProjectionOrder,
}
impl BatchProject {
    pub fn new(input: BoxBatchCursor, positions: Vec<usize>, memory: Arc<MemoryBudget>) -> Self {
        Self::shared(input, positions.into(), memory)
    }
    pub fn shared(input: BoxBatchCursor, positions: Arc<[usize]>, memory: Arc<MemoryBudget>) -> Self {
        Self { input, positions, memory, order: ProjectionOrder::Unproven }
    }
    /// Forwards the primary bound without IID provenance when the order key survives.
    pub fn preserving_remaining(mut self, preserve: bool) -> Self {
        self.order = projection_order(preserve);
        self
    }
}
#[async_trait::async_trait]
impl BatchCursor for BatchProject {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        rtdb_effects::consume_budget().await;
        let Some(batch) = poll_nested_batch(self.input.as_mut()).await? else { return Ok(None) };
        batch.project(&self.positions, &self.memory).map(Some)
    }
    fn request_prefix(&mut self, rows: std::num::NonZeroUsize) { self.input.request_prefix(rows); }
    fn skip_complete_pages(&mut self, rows: u64) -> Result<u64> { self.input.skip_complete_pages(rows) }
    fn remaining(&self) -> Option<rtdb_storage_encoding::order::OrderBound> {
        projected_bound(self.input.as_ref(), self.order)
    }
}

#[cfg(test)]
mod remaining_tests {
    use super::*;
    use rtdb_storage_encoding::order::OrderBound;
    use rtdb_storage_encoding::order::{Direction, OrderKey};

    struct BoundedInput(Option<OrderBound>);

    #[async_trait::async_trait]
    impl BatchCursor for BoundedInput {
        async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { Ok(None) }
        fn remaining(&self) -> Option<OrderBound> { self.0.clone() }
    }

    #[test]
    fn revoking_projection_order_withholds_the_bound_before_polling() {
        struct NoPoll;
        #[async_trait::async_trait]
        impl BatchCursor for NoPoll {
            async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { Ok(None) }
            fn remaining(&self) -> Option<OrderBound> { panic!("unexpected bound read") }
        }
        let project = BatchProject::new(Box::new(NoPoll), vec![0], MemoryBudget::new(1 << 16))
            .preserving_remaining(true)
            .preserving_remaining(false);
        assert_eq!(project.remaining(), None);
    }

    #[test]
    fn batch_project_forwards_remaining_only_when_order_key_survives() {
        let bound = OrderBound::new(OrderKey::Int(42), Some(rtdb_storage_encoding::id::Iid([5; 16])), Direction::ASC_NULLS_LAST);
        let memory = MemoryBudget::new(1 << 16);
        let dropped = BatchProject::new(Box::new(BoundedInput(Some(bound.clone()))), vec![0], Arc::clone(&memory));
        assert_eq!(dropped.remaining(), None);
        let preserved = BatchProject::new(Box::new(BoundedInput(Some(bound.clone()))), vec![0], memory)
            .preserving_remaining(true);
        assert_eq!(preserved.remaining(), Some(OrderBound { iid: None, ..bound }));
    }
}
