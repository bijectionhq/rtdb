use std::sync::Arc;

use rtdb_index::PartitionValue;
use rtdb_index_artefact::ArtefactBuilder;
use rtdb_index::artefact::available_artefact_jobs;
use rtdb_index_artefact::ArtefactSource;
use rtdb_types::{Result, TableRef};
use tokio_util::sync::CancellationToken;

use super::MultiServing;

impl MultiServing {
    /// Builds every derived file `builders` lack over the writer's confirmed head and publishes each through its write
    /// pipeline, ordered between writes like a flush cut, planned against the erase ledgers the head reads under.
    /// A publication the catalog does not apply, as when compaction superseded the trie meanwhile, leaves an orphan for
    /// collection rather than failing the pass. Without a writer epoch, as over a scratch database, the pass is idle.
    pub async fn build_derived(&self, builders: &[Arc<dyn ArtefactBuilder<PartitionValue>>], cancellation: &CancellationToken) -> Result<()> {
        if !self.is_writer().await { return Ok(()); }
        let (head, publisher) = self.writes.planned_head().await?;
        let tables = head.catalog.tables().cloned().collect::<Vec<TableRef>>();
        let head = head.make_resident(&tables).await?;
        let base = head.catalog.at();
        let value = Arc::new(PartitionValue::at_head(&head, None, Default::default()));
        for builder in builders {
            let definitions = builder.retained_definitions(&builder.definitions(&value, cancellation).await?);
            for job in available_artefact_jobs(value.trie_catalog(), &definitions) {
                builder.build_derived(&job, ArtefactSource::Stored, &value, base, &publisher, cancellation).await?;
            }
        }
        Ok(())
    }
}
