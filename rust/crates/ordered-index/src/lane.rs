//! The ordered index as an artefact kind: the domain's job protocol runs its maintenance as a pass against a root, and
//! the writer decides each pack it publishes.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_format::log::proto::ArtefactRecord;
use rtdb_unit_store::artefact_io::ArtefactStager;
use rtdb_fold_persisted::{PartitionValue, artefact::ArtefactDatabase};
use rtdb_fold_persisted::derived::{ArtefactBuilder, ArtefactKind, ArtefactPublisher, SnapshotSource};
use rtdb_fold_persisted::derived::ArtefactDefinition;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_budget::position::{StorageEpoch, StorageVersion}};
use tokio_util::sync::CancellationToken;

use rtdb_columnar::object_keys::ORDERED_INDEX_ARTEFACT_KIND;

use super::{OrderedIndexMaintenance, OrderedIndexRuntime};

/// The ordered-index artefact kind: install it in a domain's kinds to maintain its databases' ordered indexes.
pub struct OrderedIndexArtefacts {
    stager: &'static dyn ArtefactStager,
    runtime: OrderedIndexRuntime,
}

impl OrderedIndexArtefacts {
    pub fn new(stager: &'static dyn ArtefactStager, runtime: OrderedIndexRuntime) -> Self {
        Self { stager, runtime }
    }
}

impl ArtefactKind<PartitionValue> for OrderedIndexArtefacts {
    fn kind(&self) -> rtdb_format::derived::KindId { rtdb_format::derived::KindId::literal(ORDERED_INDEX_ARTEFACT_KIND) }

    fn builder(&self, database: ArtefactDatabase) -> Result<Arc<dyn ArtefactBuilder<PartitionValue>>> {
        Ok(Arc::new(OrderedIndexBuilder {
            maintenance: OrderedIndexMaintenance::new(database.name, database.store, database.storage, database.memory, self.stager, self.runtime),
            clock: database.clock,
        }))
    }
}

/// One database's ordered-index builder: it plans no per-trie job, since a pack covers the whole table, and does all
/// its work, retirements included, in the pass.
struct OrderedIndexBuilder {
    maintenance: OrderedIndexMaintenance,
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
}

#[async_trait]
impl ArtefactBuilder<PartitionValue> for OrderedIndexBuilder {
    fn retire_with_owner(&self, record: &ArtefactRecord) -> bool { record.kind() == ORDERED_INDEX_ARTEFACT_KIND }

    async fn definitions(&self, _: &Arc<PartitionValue>, _: &CancellationToken) -> Result<Vec<ArtefactDefinition>> {
        Ok(Vec::new())
    }

    async fn maintain_independent(&self, snapshots: &dyn SnapshotSource<PartitionValue>, publisher: &dyn ArtefactPublisher,
        _storage: (StorageVersion, StorageEpoch), cancellation: &CancellationToken) -> Result<()> {
        let value = snapshots.snapshot();
        self.maintenance.refresh(&value, publisher, || (self.clock)(), cancellation).await
    }
}
