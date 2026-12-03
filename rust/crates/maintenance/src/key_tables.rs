use std::path::Path;

use rtdb_format::{
    PublishRecord,
    catalog::TableEntry,
    keys::TrieKey,
    log::proto::publication,
};
use rtdb_types::{Result, kernel::{ObjectRef, Publication}};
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
    ) -> Result<PublishRecord> {
        for output in &mut outputs {
            output.finish(&self.config, &self.memory, cancellation)?;
        }
        // A file the horizon emptied is dropped rather than published, or a horizon rewrite would offer it again.
        if job.horizon.is_some() {
            outputs.retain(|output| !output.leaves.is_empty());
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
                job.output.through(),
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
        let publication = Publication {
            table: entry.table.clone(),
            base: job.base,
            inputs: job.names().collect(),
            tail: None,
            outputs: files.iter().cloned().map(ObjectRef::try_from).collect::<Result<_>>()?,
            drop_markers_below: None,
            absorbs_erase: job.erasure.as_ref().map(|mask| mask.witness()),
            horizon: job.horizon,
        };
        PublishRecord::new(&publication, files)
    }
}
