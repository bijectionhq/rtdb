use std::path::Path;

use rtdb_format::{PublishRecord, log::proto::publication};
use rtdb_types::catalog::TableEntry;
use rtdb_types::object_keys::TrieKey;
use rtdb_columnar::page_layout::ObjectForm;
use rtdb_types::{Result, StatsSeed, kernel::{ObjectRef, Publication}};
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
        seed: StatsSeed,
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
            let (_, summary, run_index) = output.normalize(
                &self.config,
                &self.memory,
                seed,
                &data_path,
                &meta_path,
                cancellation,
            )?;
            drop(output);
            check_disk(directory, self.config.temporary_byte_limit, 0)?;
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let data = self.put_fresh(&mut names, ObjectForm::ArrowIpc, &data_path).await?;
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let meta = self.put_fresh(&mut names, ObjectForm::Opaque, &meta_path).await?;
            let custody = summary.custody()?.filtered(&job.filtered_custody);
            files.push(publication::File {
                data: Some(data),
                metadata: Some(meta),
                trie_key: Some(key.to_string()),
                summary: Some(summary.with_custody(&custody)),
                run_index: Some(run_index.into()),
                ..Default::default()
            });
        }
        let publication = Publication {
            table_oid: entry.oid,
            base: job.base,
            inputs: job.names().collect(),
            tail: None,
            outputs: files.iter().cloned().map(ObjectRef::try_from).collect::<Result<_>>()?,
            drop_markers_below: None,
            absorbs_erase: job.erasure.as_ref().map(|mask| mask.witness()),
            horizon: job.horizon,
        };
        PublishRecord::new(&publication, files)?.filtering(&job.filtered_custody)
    }
}
