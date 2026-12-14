use rtdb_columnar::BoxBatchCursor;

/// How SQL operators read dates from a stream of batches.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum BatchShape {
    Native,
    Projected,
}

impl BatchShape {
    pub fn admits_dates(self) -> bool { self == Self::Projected }

    pub fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::Native, Self::Native) => Self::Native,
            _ => Self::Projected,
        }
    }
}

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
