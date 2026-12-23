use rtdb_columnar::BoxBatchCursor;

use crate::BatchShape;

/// A batch cursor and the value semantics to preserve through buffering and replay.
pub struct BatchInput {
    pub batches: BoxBatchCursor,
    pub shape: BatchShape,
}

impl BatchInput {
    pub fn native(batches: BoxBatchCursor) -> Self {
        Self { batches, shape: BatchShape::Native }
    }

    pub fn projected(batches: BoxBatchCursor) -> Self {
        Self { batches, shape: BatchShape::Projected }
    }
}
