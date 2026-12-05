use std::sync::Arc;

use crate::artefact_contracts::{ArtefactView, SnapshotSource};

use crate::{PartitionState, PartitionValue};

impl ArtefactView for PartitionValue {
    type Read = crate::read::Read;
    type Database = ArtefactDatabase;
    type Write = crate::live::StagedWrite;
}

impl SnapshotSource<PartitionValue> for PartitionState {
    fn snapshot(&self) -> Arc<PartitionValue> { self.value() }
}

/// What a kind of artefact is handed to build one database's artefacts.
pub struct ArtefactDatabase {
    pub name: String,
    pub store: Arc<dyn rtdb_unit_store::ObjectStore>,
    pub storage: Arc<rtdb_unit_store::cache::BufferPool>,
    pub memory: Arc<rtdb_budget::memory::MemoryBudget>,
    pub history: Option<Arc<dyn crate::table_history::TableHistorySource>>,
    pub clock: Arc<dyn Fn() -> rtdb_value::timestamp::Timestamp + Send + Sync>,
}
