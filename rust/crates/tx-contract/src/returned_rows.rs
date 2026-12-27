//! The rows that a mutation's statement returned.

use std::sync::Arc;

use rtdb_budget::{memory::MemoryBudget, paid::PaidVec};
use rtdb_columnar::FundedBatch;
use rtdb_value::error::Result;

/// Funded batches from the same statement execution that staged a mutation.
pub struct ReturnedRows {
    batches: PaidVec<FundedBatch>,
}

impl ReturnedRows {
    pub fn new(memory: &Arc<MemoryBudget>) -> Self { Self { batches: PaidVec::new(memory) } }

    pub fn push(&mut self, batch: FundedBatch) -> Result<()> { self.batches.push(batch) }

    pub fn batches(&self) -> &[FundedBatch] { &self.batches }
}
