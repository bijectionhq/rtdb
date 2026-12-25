use super::{FrameCoordinates, Sections, WriterEpoch};

/// One framed log entry carrying its decoded record.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Entry<R> {
    pub epoch: WriterEpoch,
    pub record: R,
    pub fork: Option<rtdb_history::lineage::ForkGenesis>,
    pub sections: Sections,
    /// The interval the keepers witnessed at an earlier append, folded into this entry's signed header: read on
    /// decode, and set on encode to what the seat folded.
    pub witnessed: Vec<crate::FoldedWitness>,
    /// Where the frame sits on the version line, which its signed header carries: read on decode, and set on encode
    /// from the writer's stream map (SHARD-v1 §11 F2).
    pub coordinates: FrameCoordinates,
}
