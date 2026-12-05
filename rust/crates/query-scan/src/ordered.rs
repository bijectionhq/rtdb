use async_trait::async_trait;
use rtdb_columnar::OwnedBatch;
use rtdb_value::error::Result;

use crate::OrderedIidBuffer;

/// Exact ordered output for a point scan in its requested order.
pub enum OrderedScan {
    Payload { candidates: Box<dyn OrderedCandidates>, verify: bool },
    Covered(Box<dyn OrderedBatches>),
}

#[async_trait]
pub trait OrderedCandidates: Send {
    /// An admitted prefix of the remaining IIDs in index order. `None` ends the seek.
    async fn next_iids(&mut self, maximum: usize) -> Result<Option<OrderedIidBuffer>>;
}

#[async_trait]
pub trait OrderedBatches: Send {
    async fn next_batch(&mut self) -> Result<Option<OwnedBatch>>;
    fn trace_attributes(&self, _span: &mut dyn rtdb_observe::TraceSpan) {}
}
