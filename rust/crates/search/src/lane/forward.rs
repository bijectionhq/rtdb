use std::{io::BufWriter, sync::Arc};

use rtdb_format::entity_history::{HistoryRoot, HistoryWriter, forward_owner};
use rtdb_fold_persisted::artefact_contracts::{ArtefactDefinition, ArtefactJob, ArtefactSource};
use rtdb_keys::storage::artefact_io::StagingFile;

use super::*;

pub(crate) fn forward_id(definition: &SearchDefinition) -> rtdb_types::object_keys::ArtefactId {
    definition.artefact_id_for(crate::file::LOGICAL_FORMAT_VERSION).suffixed("w")
}

pub(super) struct ForwardOutput {
    writer: HistoryWriter<BufWriter<Box<dyn StagingFile>>>,
    directory: Box<dyn StagingDirectory>,
}

pub(super) struct ForwardFile {
    directory: Box<dyn StagingDirectory>,
    root: HistoryRoot,
    size: i64,
}

impl ForwardOutput {
    pub(super) fn new(stager: &dyn ArtefactStager, owner: [u8; 32], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let directory = stager.directory("rtdb-search-").map_err(fault)?;
        let sink = BufWriter::new(stager.create(&directory.path().join("forward.arrow")).map_err(fault)?);
        Ok(Self { writer: HistoryWriter::new(sink, owner, memory)?, directory })
    }

    pub(super) fn append_revisions(&mut self, page: usize, events: &EventBatch, columns: usize,
        revisions: &[Vec<Option<crate::file::TextRevision>>]) -> Result<()> {
        self.writer.append_forward_revisions(u32::try_from(page).map_err(fault)?, events, columns,
            |row, _, column| Ok(revisions[row][column]))
    }

    pub(super) fn finish(self) -> Result<ForwardFile> {
        let (sink, root) = self.writer.finish()?;
        let size = i64::try_from(sink.get_ref().length().map_err(fault)?).map_err(fault)?;
        Ok(ForwardFile { directory: self.directory, root, size })
    }
}

impl ForwardFile {
    pub(super) fn path(&self) -> std::path::PathBuf { self.directory.path().join("forward.arrow") }

    #[cfg(test)]
    pub(super) fn root_bytes(&self) -> Vec<u8> { self.root.encode() }

    pub(super) fn staged(self, stager: &dyn ArtefactStager, definition: &ArtefactDefinition) -> Result<super::Staged> {
        let record = self.record(definition);
        let file = self.path();
        super::Staged::new(stager, self.directory, file, record)
    }

    fn record(&self, definition: &ArtefactDefinition) -> ArtefactRecord {
        ArtefactRecord { kind: Some(KIND.into()), definition_ordinal: Some(definition.id.ordinal), encoding: Some(definition.id.encoding.clone()),
            definition_version: Some(definition.version), stats: Some(self.root.encode()), file_size: Some(self.size), ..Default::default() }
    }
}

impl super::SearchBuilder {
    pub(super) async fn stage_forward(&self, job: &ArtefactJob, source: ArtefactSource<'_>,
        snapshot: &Arc<PartitionValue>, cancellation: &CancellationToken) -> Result<super::Staged> {
        let definition = &job.definition;
        let ArtefactOwner::Trie(trie) = &job.owner else { return Err(fault("Forward witnesses cover one primary trie")); };
        let entry = snapshot.table_catalog().entry(&definition.table).ok_or_else(|| fault("Forward witness table has no slug"))?;
        let (columns, analyzer) = self.columns.lock().get(&(definition.table.clone(), definition.id.clone(), definition.version)).cloned()
            .ok_or_else(|| fault("Forward witness definition has no fields"))?;
        let stager = self.runtime.stager;
        let directory = stager.directory("rtdb-search-").map_err(fault)?;
        let input = match source.local_input() {
            Some((_, path)) => rtdb_keys::storage::artefact_io::open_file(path).map_err(fault)?,
            None => {
                let catalogued = snapshot.trie_catalog().trie(&definition.table, trie)
                    .ok_or_else(|| fault("Forward witness trie is not catalogued"))?;
                let key = catalogued.data_key(&entry.slug)?;
                if let Some(expected) = catalogued.data_object() { self.store.prefetch_sealed(&key, &expected).await.map_err(fault)?; }
                download(self.store.as_ref(), &self.memory, &key, &directory.path().join("source.arrow"), cancellation).await?
            }
        };
        let owner = forward_owner(&entry.slug, trie, &definition.id, definition.version);
        let token = cancellation.clone();
        let memory = Arc::clone(&self.memory);
        let forward = stage_blocking(stager, move || {
            let (mut reader, _opening) = open_search_input(input, &columns, &memory)?;
            let mut output = ForwardOutput::new(stager, owner, &memory)?;
            for page in 0..reader.page_count() {
                if token.is_cancelled() { return Err(crate::accelerate::search_cancelled()); }
                let batch = read_page(&mut reader, page, &memory)?;
                output.writer.append_forward(u32::try_from(page).map_err(fault)?, &EventBatch::new(batch.batch().clone())?, &columns,
                    |text| Ok(match text {
                        PutText::Utf8(text) => {
                            let _scratch = memory.reserve(256usize.saturating_add(text.len().saturating_mul(32)))?;
                            Some(super::logical::text_revision(analyzer, text))
                        }
                        _ => None,
                    }))?;
            }
            output.finish()
        }).await.map_err(fault)??;
        if cancellation.is_cancelled() { return Err(crate::accelerate::search_cancelled()); }
        forward.staged(stager, definition)
    }
}
