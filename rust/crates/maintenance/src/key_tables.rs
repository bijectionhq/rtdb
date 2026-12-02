use std::{path::Path, sync::Arc};

use rtdb_format::{
    catalog::TableEntry,
    keys::TrieKey,
    log::proto::{TrieDetails, TriesAdded},
};
use rtdb_index::PartitionValue;
use rtdb_types::Result;
use tokio_util::sync::CancellationToken;

use crate::CompactionJob;

use super::{MergeOutput, SegmentCompactor, check_disk};

impl SegmentCompactor {
    pub(super) async fn publish_outputs(
        &self,
        job: &CompactionJob,
        snapshot: &Arc<PartitionValue>,
        entry: &TableEntry,
        directory: &Path,
        mut outputs: Vec<MergeOutput>,
        cancellation: &CancellationToken,
    ) -> Result<TriesAdded> {
        for output in &mut outputs {
            output.finish(&self.config, &self.memory, cancellation)?;
        }
        let mut outputs = outputs.into_iter().enumerate();
        let initial = outputs.next();
        let mut tries = Vec::new();
        for (index, mut output) in outputs.chain(initial) {
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let key = TrieKey::new(
                job.output.level(),
                output.recency,
                job.output.part().to_vec(),
                job.output.block_index(),
            )?
            .with_epoch(job.output.epoch());
            let data_path = directory.join(format!("output-{index}.arrow"));
            let meta_path = directory.join(format!("output-{index}.meta.arrow"));
            let (size, metadata, run_index) = output.normalize(
                &self.config,
                &self.memory,
                &data_path,
                &meta_path,
                cancellation,
            )?;
            let metadata_file_size = std::fs::metadata(&meta_path).map_err(crate::invalid)?.len();
            drop(output);
            check_disk(directory, self.config.temporary_byte_limit, 0)?;
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let published_files = self
                .publish_trie_files(&entry.slug, &key, &data_path, &meta_path, cancellation)
                .await?;
            let artefacts = self
                .artefacts_of(snapshot, &job.table, &key, &data_path, size, cancellation)
                .await;
            tries.push(TrieDetails {
                table_name: Some(entry.table.schema_and_table()),
                trie_key: Some(key.to_string()),
                data_file_size: Some(i64::try_from(size).map_err(crate::invalid)?),
                trie_metadata: Some(metadata),
                artefacts,
                published_files,
                metadata_file_size: Some(metadata_file_size),
                run_index: Some(run_index.into()),
                ..Default::default()
            });
        }
        Ok(TriesAdded {
            storage_version: Some(self.version.0),
            storage_epoch: Some(self.epoch.0),
            tries,
            ..Default::default()
        })
    }
}
