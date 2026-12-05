use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_value::error::Result;

use crate::{BatchCursor, BatchWork, BoxBatchCursor, ColumnBatch, poll_nested_batch, size_error};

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
            if self.seen < 100 {
                self.seen = self.seen.saturating_add(batch.len);
                return Ok(Some(batch));
            }
            if batch.len >= 100 && sources.is_empty() { return Ok(Some(batch)); }
            if batch.len == 0 { continue; }
            let bytes = (sources.len() + 1).checked_mul(128).ok_or_else(size_error)?;
            let lease = match &mut inventory {
                Some(reservation) => reservation,
                slot => slot.insert(memory.reserve(0)?),
            };
            Arc::get_mut(lease).expect("Coalescer owns its batch inventory").grow_to(bytes)?;
            spans.push(0..batch.len);
            rows = rows.checked_add(batch.len).ok_or_else(size_error)?;
            sources.push(Arc::new(batch));
            if rows >= 100 { break; }
        }
        crate::gather::gather_batch_spans(sources, &spans, rows, memory)
    }

    fn trace_attributes(&self, span: &mut dyn rtdb_observe::TraceSpan) { self.input.trace_attributes(span); }
    fn scan_counts(&self) -> Option<rtdb_plan::ScanCounts> { self.input.scan_counts() }
}

pub struct BatchProject { input: BoxBatchCursor, positions: Arc<[usize]>, memory: Arc<MemoryBudget> }
impl BatchProject {
    pub fn new(input: BoxBatchCursor, positions: Vec<usize>, memory: Arc<MemoryBudget>) -> Self { Self::shared(input, positions.into(), memory) }
    pub fn shared(input: BoxBatchCursor, positions: Arc<[usize]>, memory: Arc<MemoryBudget>) -> Self { Self { input, positions, memory } }
}
#[async_trait::async_trait]
impl BatchCursor for BatchProject {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        rtdb_budget::runtime::consume_budget().await;
        let Some(batch) = poll_nested_batch(self.input.as_mut()).await? else { return Ok(None) };
        batch.project(&self.positions, &self.memory).map(Some)
    }
    fn skip_complete_pages(&mut self, rows: u64) -> Result<u64> { self.input.skip_complete_pages(rows) }
    fn trace_attributes(&self, span: &mut dyn rtdb_observe::TraceSpan) { self.input.trace_attributes(span) }
    fn scan_counts(&self) -> Option<rtdb_plan::ScanCounts> { self.input.scan_counts() }
}
