use super::{Arc, DbHead, Entry, Lsn, Record, StagedBatch, StagedWrite};

/// A writer's staged application and the acknowledged frame it proposes to promote.
pub struct StagedFrame<'a> {
    pub at: Lsn,
    pub entry: &'a mut Entry<Record>,
    pub charge: u64,
    pub batch: &'a StagedBatch,
    pub write: &'a StagedWrite,
    pub meta: &'a Arc<DbHead>,
}
