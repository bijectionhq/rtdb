use std::path::Path;

use rtdb_format::{
    catalog::TableEntry,
    keys::TrieKey,
    log::proto::{self, publication},
};
use rtdb_types::Result;
use tokio_util::sync::CancellationToken;

use crate::CompactionJob;

use super::{MergeOutput, SegmentCompactor, allocation::FreshNames, check_disk};

impl SegmentCompactor {
    pub(super) async fn publish_outputs(
        &self,
        job: &CompactionJob,
        entry: &TableEntry,
        directory: &Path,
        mut outputs: Vec<MergeOutput>,
        cancellation: &CancellationToken,
    ) -> Result<proto::Publication> {
        for output in &mut outputs {
            output.finish(&self.config, &self.memory, cancellation)?;
        }
        let mut outputs = outputs.into_iter().enumerate();
        let initial = outputs.next();
        let mut files = Vec::new();
        let mut names = FreshNames::new();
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
            let (_, metadata, run_index) = output.normalize(
                &self.config,
                &self.memory,
                &data_path,
                &meta_path,
                cancellation,
            )?;
            drop(output);
            check_disk(directory, self.config.temporary_byte_limit, 0)?;
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let data = self.put_fresh(&mut names, &data_path).await?;
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let meta = self.put_fresh(&mut names, &meta_path).await?;
            files.push(publication::File {
                data: Some(data),
                metadata: Some(meta),
                trie_key: Some(key.to_string()),
                summary: Some(publication::Summary { metadata: Some(metadata), ..Default::default() }),
                run_index: Some(run_index.into()),
                ..Default::default()
            });
        }
        Ok(proto::Publication {
            table: Some(publication::Table { schema: Some(entry.table.schema.clone()), name: Some(entry.table.table.clone()) }),
            base: Some(job.base.0),
            inputs: job.names.iter().copied().map(Into::into).collect(),
            tail: None,
            outputs: files,
            drop_markers_below: None,
            absorbs_erase: None,
        })
    }
}
