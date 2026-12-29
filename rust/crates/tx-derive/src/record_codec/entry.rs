#![allow(unexpected_cfgs)]

use super::{FoldedWitness, ForkedBirth, FrameCoordinates, Sections, WriterEpoch};

/// One framed log entry carrying its decoded record.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Entry<R, F = ForkedBirth, S = Sections, W = FoldedWitness, C = FrameCoordinates> {
    pub epoch: WriterEpoch,
    pub record: R,
    pub fork: Option<F>,
    pub sections: S,
    /// What the log's time said after an earlier append, folded into this entry: read on decode, and set on encode to
    /// what the caller folds.
    pub witnessed: Vec<W>,
    /// Where the frame sits on the version line, which its header carries: read on decode, and set on encode.
    pub coordinates: C,
}
