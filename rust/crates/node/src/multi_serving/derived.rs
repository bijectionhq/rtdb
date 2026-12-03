use std::sync::Arc;

use rtdb_index::PartitionValue;
use rtdb_maintenance::{ArtefactBuilder, ArtefactSource, available_artefact_jobs};
use rtdb_types::{Result, TableRef};
use tokio_util::sync::CancellationToken;

use super::MultiServing;

impl MultiServing {
    /// Builds every derived file `builders` lack over the writer's confirmed head and publishes each through its write
    /// pipeline, ordered between writes like a flush cut.
    /// A publication the catalog does not apply, as when compaction superseded the trie meanwhile, leaves an orphan for
    /// collection rather than failing the pass. Without a writer tenure, as over a scratch residence, the pass is idle.
    pub async fn build_derived(&self, builders: &[Arc<dyn ArtefactBuilder>], cancellation: &CancellationToken) -> Result<()> {
        if !self.is_writer().await { return Ok(()); }
        let head = self.writes.confirmed_head().await?;
        let tables = head.catalog.tables().cloned().collect::<Vec<TableRef>>();
        let head = head.make_resident(&tables).await?;
        let base = head.catalog.at();
        let value = Arc::new(PartitionValue::loaded(head.snapshot.trie_catalog().clone(),
            head.catalog.table_catalog().as_ref().clone(), None, Default::default(), head.snapshot.lineage_keys().clone()));
        for builder in builders {
            let definitions = builder.retained_definitions(&builder.definitions(&value, cancellation).await?);
            for job in available_artefact_jobs(value.trie_catalog(), &definitions) {
                builder.build_derived(&job, ArtefactSource::Stored, &value, base, self.writes.as_ref(), cancellation).await?;
            }
        }
        Ok(())
    }
}
