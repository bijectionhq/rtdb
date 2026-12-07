use std::{fs::File, io::BufWriter, sync::Arc};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::{derived::{BuildId, OwnerView, ReadPattern}, entity_history, log::proto::ArtefactRecord};
use rtdb_columnar::object_keys::{ArtefactId, ArtefactOwner, BUILT_IN_ARTEFACT_ORDINAL};
use rtdb_fold_persisted::inventory::CatalogTrie;
use rtdb_fold_persisted::PartitionValue;
use rtdb_fold_persisted::table_catalog::Decision;
use rtdb_fold_persisted::derived::DerivedPublisher;
use rtdb_fold_persisted::derived::StagedDerived;
use rtdb_fold_persisted::derived::entity_history::{DESCRIPTOR, EntityHistoryBuilder};
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::ObjectStore;
use rtdb_scratch::ScratchRegion;
use rtdb_value::{error::Result, id::TableRef, coord::Version};
use tokio_util::sync::CancellationToken;

use rtdb_fold_persisted::io::read_page;
use crate::merge::{PrimaryData, primary_data_budget};
use rtdb_fold_persisted::derived::ArtefactBuilder;
use rtdb_fold_persisted::derived::{ArtefactDefinition, ArtefactJob, ArtefactSource};

pub struct EntityHistoryPublication {
    builder: EntityHistoryBuilder,
    store: Arc<dyn ObjectStore>,
    memory: Arc<MemoryBudget>,
}

impl EntityHistoryPublication {
    pub fn new(builder: EntityHistoryBuilder, store: Arc<dyn ObjectStore>, memory: Arc<MemoryBudget>) -> Self {
        Self { builder, store, memory }
    }
}

const ENTITY_HISTORY_ENCODING: &str = "headers-2";

fn definition(table: TableRef) -> ArtefactDefinition {
    ArtefactDefinition { table, kind: DESCRIPTOR.id.to_string(), id: ArtefactId::built_in(ENTITY_HISTORY_ENCODING), version: i64::from(DESCRIPTOR.format.get()),
        historical: true, group_bytes: None, packed: true }
}

#[async_trait]
impl ArtefactBuilder<PartitionValue> for EntityHistoryPublication {
    fn retire_with_owner(&self, _: &ArtefactRecord) -> bool { true }

    async fn definitions(&self, value: &Arc<PartitionValue>, _: &CancellationToken) -> Result<Vec<ArtefactDefinition>> {
        Ok(value.table_catalog().entries().map(|entry| definition(entry.table.clone())).collect())
    }

    async fn build_derived(&self, job: &ArtefactJob, source: ArtefactSource<'_>, value: &Arc<PartitionValue>, base: Version,
        publisher: &dyn DerivedPublisher, cancellation: &CancellationToken) -> Result<Decision> {
        let staged = self.stage(job, source, value, cancellation).await?;
        let sha256 = rtdb_unit_store::artefact_io::staged_file_sha256(&staged.output)?;
        let length = staged.record.file_size.and_then(|size| u64::try_from(size).ok()).ok_or_else(|| crate::invalid("Entity history has no size"))?;
        let entry = value.table_catalog().require_entry(&job.definition.table)?;
        rtdb_fold_persisted::io::publish_derived_file(rtdb_fold_persisted::io::DerivedOutput::Unit(self.store.as_ref()), publisher, &rtdb_fold_persisted::io::TriePublication(value.trie_catalog().as_ref()), entry, base, &job.tries(),
            StagedDerived { file: &staged.output, sha256, length, record: staged.record }).await
    }
}

/// An entity history written to local disk, before it is stored.
struct Staged { _directory: Arc<tempfile::TempDir>, output: std::path::PathBuf, record: ArtefactRecord }

impl EntityHistoryPublication {
    async fn stage(&self, job: &ArtefactJob, source: ArtefactSource<'_>, value: &Arc<PartitionValue>,
        cancellation: &CancellationToken) -> Result<Staged> {
        let ArtefactOwner::Trie(trie) = &job.owner else { return Err(crate::invalid("Entity history covers one primary trie")); };
        let table = value.table_catalog().entry(&job.definition.table).ok_or_else(|| crate::invalid("History table has no storage slug"))?;
        let temporary = Arc::new(tempfile::tempdir().map_err(crate::invalid)?);
        let input = match source.local_input() {
            Some((_, path)) => PrimaryData::File(rtdb_unit_store::artefact_io::open_file(path).map_err(crate::invalid)?),
            None => {
                // A published trie's data file is named by its descriptor, which also records its stored digest and
                // length, so this node's cache can take it from a zone peer.
                let catalogued = value.trie_catalog().trie(&job.definition.table, trie);
                let key = match catalogued {
                    Some(catalogued) => catalogued.data_key(&table.slug)?,
                    None => ObjectKey::new(table.slug.data_key(trie))?,
                };
                let expected = catalogued.and_then(CatalogTrie::data_object);
                if let Some(expected) = &expected { self.store.prefetch_sealed(&key, expected).await?; }
                let size = match expected.and_then(|expected| expected.length) {
                    Some(length) => length,
                    None => self.store.head(&key).await?.size,
                };
                let spill = ScratchRegion::in_directory(temporary.path(), u64::MAX).map_err(crate::invalid)?;
                PrimaryData::stored(self.store.as_ref(), &key, expected.as_ref(), &spill, size,
                    &self.memory, &primary_data_budget(&self.memory), cancellation).await?
            }
        };
        let output = temporary.path().join("history.arrow");
        let owner = entity_history::owner(&table.slug, trie);
        let memory = Arc::clone(&self.memory);
        let token = cancellation.clone();
        let writer_path = output.clone();
        let worker_directory = temporary.clone();
        let builder = self.builder;
        let (root, size) = tokio::task::spawn_blocking(move || {
            let _directory = worker_directory;
            input.read(&memory, &token, |mut input| {
                let file = File::create(&writer_path).map_err(crate::invalid)?;
                input.reader.project_event_payload(&[]);
                let pages = (0..input.reader.page_count()).map(|page| {
                    if token.is_cancelled() { return Err(crate::closed()); }
                    let batch = read_page(&mut input.reader, page, &memory)?;
                    Ok((u32::try_from(page).map_err(crate::invalid)?, batch))
                });
                let (sink, root) = builder.build(BufWriter::new(file), owner, pages, &memory)?;
                let size = i64::try_from(sink.get_ref().metadata().map_err(crate::invalid)?.len()).map_err(crate::invalid)?;
                Ok((root, size))
            })
        }).await.map_err(crate::invalid)??;
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        let record = ArtefactRecord {
            kind: Some(DESCRIPTOR.id.to_string()),
            definition_ordinal: Some(BUILT_IN_ARTEFACT_ORDINAL),
            encoding: Some(ENTITY_HISTORY_ENCODING.into()),
            definition_version: Some(i64::from(DESCRIPTOR.format.get())),
            format_generation: Some(DESCRIPTOR.format.get()),
            read_pattern: Some(ReadPattern::Ranged as u32),
            owner_view: OwnerView::Stored.as_wire().map(str::to_owned),
            build_id: Some(BuildId::fresh().as_bytes().to_vec()),
            stats: Some(root.encode()),
            file_size: Some(size),
            ..Default::default()
        };
        Ok(Staged { _directory: temporary, output, record })
    }
}
