use std::io::{Read, Seek, Write};
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::{data::EventBatch, log::proto::ArtefactRecord};
use rtdb_columnar::object_keys::ArtefactOwner;
use rtdb_fold_persisted::PartitionValue;
use rtdb_fold_persisted::table_catalog::Decision;
use rtdb_fold_persisted::derived::DerivedPublisher;
use rtdb_fold_persisted::derived::StagedDerived;
use rtdb_unit_store::artefact_io::{ArtefactStager, StagingDirectory, stage_blocking};
use rtdb_fold_persisted::derived::{ArtefactBuilder, ArtefactKind};
use rtdb_fold_persisted::artefact::ArtefactDatabase;
use rtdb_fold_persisted::derived::{ArtefactDefinition, ArtefactJob, ArtefactSource};
use rtdb_query::DatabaseSnapshot;
use {rtdb_value::{error::{Anomaly, Result}, id::TableRef, coord::Version}, rtdb_budget::kernel::Digest};
use tokio_util::sync::CancellationToken;

use crate::{definition::{self, Definitions, VectorDefinition}, file, kmeans, rows::IndexedRows};

/// Builds one immutable generation per current trie for each approximate vector index (vector.allium: BuildGeneration).
/// The artefact lane publishes it with the trie, and the collector deletes it with the trie or its retired definition.
pub struct VectorArtefacts(&'static dyn ArtefactStager);

impl VectorArtefacts {
    pub fn new(stager: &'static dyn ArtefactStager) -> Self { Self(stager) }
}

impl ArtefactKind<PartitionValue> for VectorArtefacts {
    fn kind(&self) -> rtdb_format::derived::KindId { rtdb_format::derived::KindId::literal(definition::KIND) }

    fn builder(&self, database: ArtefactDatabase) -> Result<Arc<dyn ArtefactBuilder<PartitionValue>>> { Ok(Arc::new(Builder { database, stager: self.0 })) }
}

struct Builder {
    database: ArtefactDatabase,
    stager: &'static dyn ArtefactStager,
}

impl Builder {
    /// The definitions in force in the partition's head, read through the read law, so that a definition naming an
    /// erased entity is not read.
    async fn read_definitions(&self, partition: &PartitionValue, cancellation: &CancellationToken) -> Result<[Definitions; 2]> {
        let database = &self.database;
        let read = DatabaseSnapshot::new(vec![partition.read(partition.snapshot())?], Arc::clone(&database.storage), rtdb_query::open_source);
        let sql = definition::definitions_in(&database.name, read.clone(),
            Arc::clone(&database.memory), (database.clock)(), cancellation).await?;
        let native = definition::native_definitions_in(&database.name, read,
            Arc::clone(&database.memory), (database.clock)(), cancellation).await?;
        Ok([sql, native])
    }
}

#[async_trait]
impl ArtefactBuilder<PartitionValue> for Builder {
    async fn definitions(&self, snapshot: &Arc<PartitionValue>, cancellation: &CancellationToken) -> Result<Vec<ArtefactDefinition>> {
        let definitions = self.read_definitions(snapshot, cancellation).await?;
        Ok(definitions.iter().flat_map(Definitions::rows).map(|definition| definition.artefact()).collect())
    }

    async fn build_derived(&self, job: &ArtefactJob, source: ArtefactSource<'_>, snapshot: &Arc<PartitionValue>, base: Version,
        publisher: &dyn DerivedPublisher, cancellation: &CancellationToken) -> Result<Decision> {
        let staged = self.stage(job, source, snapshot, cancellation).await?;
        let entry = snapshot.table_catalog().require_entry(&staged.table)?;
        rtdb_fold_persisted::io::publish_derived_file(rtdb_fold_persisted::io::DerivedOutput::Unit(self.database.store.as_ref()), publisher, &rtdb_fold_persisted::io::TriePublication(snapshot.trie_catalog().as_ref()), entry, base, &job.tries(),
            StagedDerived { file: &staged.output, sha256: staged.sha256, length: staged.length, record: staged.record }).await
    }
}

/// A generation written to local disk, before it is stored.
struct Staged {
    _dir: Box<dyn StagingDirectory>,
    output: std::path::PathBuf,
    sha256: Digest,
    length: u64,
    record: ArtefactRecord,
    table: TableRef,
}

impl Builder {
    async fn stage(&self, job: &ArtefactJob, source: ArtefactSource<'_>, snapshot: &Arc<PartitionValue>, cancellation: &CancellationToken) -> Result<Staged> {
        let mut definitions = self.read_definitions(snapshot, cancellation).await?;
        let matches = |definition: &VectorDefinition| definition.artefact() == job.definition;
        let definition = definitions.iter_mut().find_map(|catalog| catalog.take(matches))
            .ok_or_else(|| fault("Vector definition left force before its build"))?;
        drop(definitions);
        let ArtefactOwner::Trie(trie) = &job.owner else { return Err(fault("A vector generation covers one trie")) };
        let table = snapshot.table_catalog().entry(&definition.table).ok_or_else(|| fault("Unknown vector index relation"))?;
        let dir = self.stager.directory("rtdb-vector-").map_err(fault)?;
        let source = match source.local_input() {
            Some((_, path)) => rtdb_unit_store::artefact_io::open_file(path).map_err(fault)?,
            None => {
                let catalogued = snapshot.trie_catalog().trie(&definition.table, trie)
                    .ok_or_else(|| fault("A vector generation's source trie is not in the catalog"))?;
                let key = catalogued.data_key(&table.slug)?;
                if let Some(expected) = catalogued.data_object() {
                    self.database.store.prefetch_sealed(&key, &expected).await.map_err(fault)?;
                }
                rtdb_unit_store::artefact_io::download(self.database.store.as_ref(), &self.database.memory, &key, &dir.path().join("source.arrow"), cancellation).await?
            }
        };
        let output = dir.path().join("generation.arrow");
        let target = output.clone();
        let table_ref = definition.table.clone();
        let memory = Arc::clone(&self.database.memory);
        let cancel = cancellation.clone();
        let stager = self.stager;
        let (written, sha256) = stage_blocking(stager, move || {
            let writer = stager.create(&target).map_err(fault)?;
            let written = write_generation(source, &definition, &memory, &cancel, writer)?;
            Ok::<_, Anomaly>((written, rtdb_unit_store::artefact_io::staged_reader_sha256(&mut stager.open(&target).map_err(fault)?)?))
        }).await.map_err(fault)??;
        if cancellation.is_cancelled() { return Err(kmeans::cancelled()); }
        Ok(Staged {
            _dir: dir,
            output,
            sha256,
            length: u64::try_from(written.size).map_err(fault)?,
            record: ArtefactRecord {
                kind: Some(definition::KIND.into()),
                definition_ordinal: Some(job.definition.id.ordinal),
                encoding: Some(job.definition.id.encoding.clone()),
                definition_version: Some(job.definition.version),
                stats: Some(written.locator.encode()),
                scope: None,
                file_size: Some(i64::try_from(written.size).map_err(fault)?),
                published_version: None,
                pack_members: Vec::new(),
            },
            table: table_ref,
        })
    }
}

fn write_generation(source: impl Read + Seek + Send + 'static, definition: &VectorDefinition,
    memory: &Arc<MemoryBudget>, cancellation: &CancellationToken, writer: impl Write) -> Result<file::Written> {
    let mut staging = memory.reserve(0)?;
    let mut rows = IndexedRows::new(definition.dimensions);
    read_indexed_rows(source, definition, memory, cancellation, &mut rows,
        Arc::get_mut(&mut staging).expect("generation owns its staging reservation"))?;
    const WRITE_BUFFER_BYTES: usize = 8192;
    let _write_buffer = memory.reserve(WRITE_BUFFER_BYTES)?;
    let mut writer = std::io::BufWriter::with_capacity(WRITE_BUFFER_BYTES, writer);
    let written = file::write_generation(rows, staging, &mut writer, memory, cancellation)?;
    writer.flush().map_err(fault)?;
    Ok(written)
}

pub fn stage_native_generation<W: Write>(
    mut source: impl Read + Seek + Send + 'static, definition: &VectorDefinition,
    memory: &Arc<MemoryBudget>, cancellation: &CancellationToken, open_target: impl FnOnce() -> std::io::Result<W>,
) -> Result<(W, ArtefactRecord)> {
    source.rewind().map_err(fault)?;
    let mut target = open_target().map_err(fault)?;
    let written = write_generation(source, definition, memory, cancellation, &mut target)?;
    let artefact = definition.artefact();
    let record = ArtefactRecord {
        kind: Some(artefact.kind),
        definition_ordinal: Some(artefact.id.ordinal),
        encoding: Some(artefact.id.encoding),
        definition_version: Some(artefact.version),
        stats: Some(written.locator.encode()),
        file_size: Some(i64::try_from(written.size).map_err(fault)?),
        ..Default::default()
    };
    Ok((target, record))
}

/// Appends the indexable puts of a stored trie file in page order.
fn read_indexed_rows(source: impl Read + Seek + Send + 'static, definition: &VectorDefinition, memory: &Arc<MemoryBudget>,
    cancellation: &CancellationToken, output: &mut IndexedRows, staging: &mut MemoryReservation) -> Result<()> {
    let (mut reader, _metadata) = rtdb_fold_persisted::io::open_input(source, memory)?;
    let columns = definition.put_columns();
    for page in 0..reader.page_count() {
        if cancellation.is_cancelled() { return Err(kmeans::cancelled()); }
        let (batch, _page) = reader.read_event_page_reserved(page, &columns, memory)?;
        let events = EventBatch::new(batch)?;
        for row in 0..events.len() {
            output.push_event(&events.borrow_event(row)?, definition, staging)?;
        }
    }
    Ok(())
}

fn fault(error: impl std::fmt::Display) -> Anomaly { Anomaly::fault("rtdb.vector/build", error.to_string()) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_native_generation_writes_into_the_supplied_sink() -> Result<()> {
        let definition = VectorDefinition {
            name: "items_vector".into(), ordinal: 7, table: TableRef::new("public", "items"),
            column: "vector".into(), partition: Vec::new(), dimensions: 2,
            approximate: definition::Approximate::new(definition::Method::Ivf, 0.9)?, generation: 1,
        };
        let bytes = rtdb_format::ipc::write_file(&arrow_schema::Schema::empty(), &[])?;
        let mut source = std::io::Cursor::new(bytes);
        source.seek(std::io::SeekFrom::End(0)).map_err(fault)?;
        let (output, record) = stage_native_generation(source, &definition, &MemoryBudget::new(4 << 20),
            &CancellationToken::new(), || Ok(Vec::<u8>::new()))?;
        assert_eq!(record.file_size, Some(output.len() as i64));
        assert_eq!(record.definition_ordinal, Some(7));
        assert!(!output.is_empty());
        Ok(())
    }
}
