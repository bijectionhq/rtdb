use std::{fs::File, io::BufWriter, sync::Arc};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::{data::EventBatch, entity_history::{self, HistoryWriter}, log::proto::ArtefactRecord};
use rtdb_columnar::object_keys::ArtefactOwner;
use rtdb_fold_persisted::inventory::CatalogTrie;
use rtdb_fold_persisted::PartitionValue;
use rtdb_fold_persisted::table_catalog::Decision;
use rtdb_fold_persisted::artefact_contracts::DerivedPublisher;
use rtdb_fold_persisted::artefact_contracts::StagedDerived;
use rtdb_store::key::ObjectKey;
use rtdb_unit_store::ObjectStore;
use rtdb_unit_store::spill::LocalSpillStorage;
use rtdb_value::{error::Result, id::TableRef, coord::Version};
use tokio_util::sync::CancellationToken;

use rtdb_fold_persisted::io::read_page;
use crate::merge::{PrimaryData, primary_data_budget};
use rtdb_fold_persisted::artefact_contracts::{ArtefactBuilder, ArtefactKind};
use rtdb_fold_persisted::artefact::ArtefactDatabase;
use rtdb_fold_persisted::artefact_contracts::{ArtefactDefinition, ArtefactJob, ArtefactSource};

pub struct EntityHistoryArtefacts;

impl ArtefactKind<PartitionValue> for EntityHistoryArtefacts {
    fn name(&self) -> &str { rtdb_columnar::object_keys::ENTITY_HISTORY_KIND }
    fn builder(&self, database: ArtefactDatabase) -> Result<Arc<dyn ArtefactBuilder<PartitionValue>>> {
        Ok(Arc::new(EntityHistoryBuilder { store: database.store, memory: database.memory }))
    }
}

struct EntityHistoryBuilder {
    store: Arc<dyn ObjectStore>,
    memory: Arc<MemoryBudget>,
}

fn definition(table: TableRef) -> ArtefactDefinition {
    ArtefactDefinition { table, kind: rtdb_columnar::object_keys::ENTITY_HISTORY_KIND.into(), id: rtdb_columnar::object_keys::entity_history_id(), version: rtdb_columnar::object_keys::ENTITY_HISTORY_VERSION,
        historical: true, group_bytes: None, packed: true }
}

#[async_trait]
impl ArtefactBuilder<PartitionValue> for EntityHistoryBuilder {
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

impl EntityHistoryBuilder {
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
                let spill = LocalSpillStorage::region_in(temporary.path(), u64::MAX).map_err(crate::invalid)?;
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
        let (root, size) = tokio::task::spawn_blocking(move || {
            let _directory = worker_directory;
            input.read(&memory, &token, |mut input| {
                let file = File::create(&writer_path).map_err(crate::invalid)?;
                let mut writer = HistoryWriter::new(BufWriter::new(file), owner, &memory)?;
                input.reader.project_event_payload(&[]);
                for page in 0..input.reader.page_count() {
                    if token.is_cancelled() { return Err(crate::closed()); }
                    let batch = read_page(&mut input.reader, page, &memory)?;
                    writer.append(u32::try_from(page).map_err(crate::invalid)?, &EventBatch::new(batch.batch().clone())?)?;
                }
                let (sink, root) = writer.finish()?;
                let size = i64::try_from(sink.get_ref().metadata().map_err(crate::invalid)?.len()).map_err(crate::invalid)?;
                Ok((root, size))
            })
        }).await.map_err(crate::invalid)??;
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        let record = ArtefactRecord { kind: Some(rtdb_columnar::object_keys::ENTITY_HISTORY_KIND.into()), definition_ordinal: Some(rtdb_columnar::object_keys::entity_history_id().ordinal), encoding: Some(rtdb_columnar::object_keys::ENTITY_HISTORY_ENCODING.into()),
            definition_version: Some(rtdb_columnar::object_keys::ENTITY_HISTORY_VERSION), stats: Some(root.encode()), file_size: Some(size), ..Default::default() };
        Ok(Staged { _directory: temporary, output, record })
    }
}
