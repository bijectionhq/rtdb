use rtdb_format::{PublishRecord, log::proto::publication};
use rtdb_format::catalog::entry::TableEntry;
use rtdb_columnar::object_keys::TrieKey;
use rtdb_columnar::page_layout::ObjectForm;
use {rtdb_value::{error::Result, id::StatsSeed}, rtdb_budget::kernel::{ObjectRef, Publication}};
use tokio_util::sync::CancellationToken;

use crate::CompactionJob;

use super::{MergeOutput, SegmentCompactor, allocation::FreshNames, layout::Normalized};

impl SegmentCompactor {
    pub(super) async fn publish_outputs(
        &self,
        job: &CompactionJob,
        entry: &TableEntry,
        outputs: Vec<MergeOutput>,
        seed: StatsSeed,
        cancellation: &CancellationToken,
    ) -> Result<PublishRecord> {
        let mut outputs = outputs.into_iter().map(|output| output.finish(&self.memory, cancellation)).collect::<Result<Vec<_>>>()?;
        // A file the horizon emptied is dropped rather than published, or a horizon rewrite would offer it again.
        if job.horizon.is_some() {
            outputs.retain(|output| !output.leaves.is_empty());
        }
        let mut outputs = outputs.into_iter();
        let initial = outputs.next();
        let mut files = Vec::new();
        let mut names = FreshNames::new();
        for output in outputs.chain(initial) {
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
            let Normalized { data: data_file, metadata: meta_file, summary, run_index } = output.normalize(
                &self.config,
                &self.memory,
                seed,
                cancellation,
            )?;
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let data = self.put_fresh(&mut names, ObjectForm::ArrowIpc, data_file).await?;
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let meta = self.put_fresh(&mut names, ObjectForm::Opaque, meta_file).await?;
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
            base: rtdb_value::position::Lsn(job.base.0),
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
