use super::{FoldedWitness, ForkedBirth, FrameCoordinates, Sections, WriterEpoch};

/// One framed log entry carrying its decoded record.
pub struct Entry<R> {
    pub epoch: WriterEpoch,
    pub record: R,
    pub fork: Option<ForkedBirth>,
    pub sections: Sections,
    /// What the log's time said after an earlier append, folded into this entry: read on decode, and set on encode to
    /// what the caller folds.
    pub witnessed: Vec<FoldedWitness>,
    /// Where the frame sits on the version line, which its header carries: read on decode, and set on encode.
    pub coordinates: FrameCoordinates,
}
