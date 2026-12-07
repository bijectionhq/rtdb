use std::sync::Arc;

use async_trait::async_trait;
use rtdb_geometry::GeometryWork;
use rtdb_format::{data::EventBatch, ipc::ArrowFileWriter, log::proto::ArtefactRecord};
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

use crate::{definition, kernel, postings};

pub struct SpatialArtefacts(&'static dyn ArtefactStager);

impl SpatialArtefacts {
    pub fn new(stager: &'static dyn ArtefactStager) -> Self { Self(stager) }
}

impl ArtefactKind<PartitionValue> for SpatialArtefacts {
    fn kind(&self) -> rtdb_format::derived::KindId {
        rtdb_format::derived::KindId::literal(definition::KIND)
    }

    fn builder(&self, database: ArtefactDatabase) -> Result<Arc<dyn ArtefactBuilder<PartitionValue>>> {
        Ok(Arc::new(Builder { database, stager: self.0 }))
    }
}

struct Builder {
    database: ArtefactDatabase,
    stager: &'static dyn ArtefactStager,
}

impl Builder {
    /// The definitions in force in the partition's head, read through the read law, so that a definition naming an
    /// erased entity is not read.
    async fn read_definitions(
        &self,
        partition: &PartitionValue,
        cancellation: &CancellationToken,
    ) -> Result<Vec<definition::Definition>> {
        let database = &self.database;
        definition::definitions(
            &database.name,
            DatabaseSnapshot::new(vec![partition.read(partition.snapshot())?], Arc::clone(&database.storage), rtdb_query::open_source),
            Arc::clone(&database.memory),
            rtdb_value::instant_text::Instant::from((database.clock)()),
            cancellation,
        )
        .await
    }
}

#[async_trait]
impl ArtefactBuilder<PartitionValue> for Builder {
    async fn definitions(
        &self,
        snapshot: &Arc<PartitionValue>,
        cancellation: &CancellationToken,
    ) -> Result<Vec<ArtefactDefinition>> {
        Ok(self
            .read_definitions(snapshot, cancellation)
            .await?
            .iter()
            .map(definition::Definition::artefact)
            .collect())
    }

    async fn build_derived(
        &self,
        job: &ArtefactJob,
        source: ArtefactSource<'_>,
        snapshot: &Arc<PartitionValue>,
        base: Version,
        publisher: &dyn DerivedPublisher,
        cancellation: &CancellationToken,
    ) -> Result<Decision> {
        let staged = self.stage(job, source, snapshot, cancellation).await?;
        let entry = snapshot.table_catalog().require_entry(&staged.table)?;
        rtdb_fold_persisted::io::publish_derived_file(
            rtdb_fold_persisted::io::DerivedOutput::Unit(self.database.store.as_ref()),
            publisher,
            &rtdb_fold_persisted::io::TriePublication(snapshot.trie_catalog().as_ref()),
            entry,
            base,
            &job.tries(),
            StagedDerived {
                file: &staged.output,
                sha256: staged.sha256,
                length: staged.length,
                record: staged.record,
            },
        )
        .await
    }
}

/// A posting file written to local disk, before it is stored.
struct Staged {
    _dir: Box<dyn StagingDirectory>,
    output: std::path::PathBuf,
    sha256: Digest,
    length: u64,
    record: ArtefactRecord,
    table: TableRef,
}

impl Builder {
    async fn stage(
        &self,
        job: &ArtefactJob,
        source: ArtefactSource<'_>,
        snapshot: &Arc<PartitionValue>,
        cancellation: &CancellationToken,
    ) -> Result<Staged> {
        let definition = self
            .read_definitions(snapshot, cancellation)
            .await?
            .into_iter()
            .find(|definition| definition.artefact() == job.definition)
            .ok_or_else(|| fault("Spatial definition left force before its build"))?;
        let ArtefactOwner::Trie(trie) = &job.owner else {
            return Err(fault("A spatial posting file covers one trie"));
        };
        let table = snapshot
            .table_catalog()
            .entry(&definition.table)
            .ok_or_else(|| fault("Unknown spatial relation"))?;
        let dir = self.stager.directory("rtdb-spatial-").map_err(fault)?;
        let source = match source.local_input() {
            Some((_, path)) => rtdb_unit_store::artefact_io::open_file(path).map_err(fault)?,
            None => {
                let catalogued = snapshot
                    .trie_catalog()
                    .trie(&definition.table, trie)
                    .ok_or_else(|| fault("A spatial posting file's source trie is not in the catalog"))?;
                let key = catalogued.data_key(&table.slug)?;
                if let Some(expected) = catalogued.data_object() {
                    self.database.store.prefetch_sealed(&key, &expected).await.map_err(fault)?;
                }
                rtdb_unit_store::artefact_io::download(
                    self.database.store.as_ref(),
                    &self.database.memory,
                    &key,
                    &dir.path().join("source.arrow"),
                    cancellation,
                )
                .await?
            }
        };
        let output = dir.path().join("postings.arrow");
        let bundle = output.clone();
        let memory = Arc::clone(&self.database.memory);
        let cancel = cancellation.clone();
        let table_ref = definition.table.clone();
        let stager = self.stager;
        let (size, root, sha256) = stage_blocking(stager, move || {
            let _geometry = memory.reserve(kernel::WORK_BYTES)?;
            let (mut reader, _metadata) = rtdb_fold_persisted::io::open_input(source, &memory)?;
            let mut postings = postings::Postings::new(&memory)?;
            let mut put_columns = definition.partition.clone();
            put_columns.push(definition.geometry.clone());
            for page in 0..reader.page_count() {
                if cancel.is_cancelled() {
                    return Err(postings::cancelled());
                }
                let (batch, _page) = reader.read_event_page_reserved(page, &put_columns, &memory)?;
                let events = EventBatch::new(batch)?;
                for row in 0..events.len() {
                    let mut work =
                        GeometryWork::with_limits(kernel::WORK_STEPS, kernel::WORK_BYTES);
                    if let Some((partition, iid, keys)) =
                        postings::event_keys(&events.borrow_event(row)?, &definition, &mut work)?
                    {
                        postings.append(partition, iid, keys.as_slice())?;
                    }
                }
            }
            let writer = stager.create(&bundle).map_err(fault)?;
            let (size, root) = postings.write(
                |schema, limit, memory| ArrowFileWriter::new_bounded_reserved(writer, schema, limit, memory),
                &cancel,
            )?;
            Ok((size, root, rtdb_unit_store::artefact_io::staged_reader_sha256(&mut stager.open(&bundle).map_err(fault)?)?))
        })
        .await
        .map_err(fault)??;
        if cancellation.is_cancelled() {
            return Err(postings::cancelled());
        }
        Ok(Staged {
            _dir: dir,
            output,
            sha256,
            length: u64::try_from(size).map_err(fault)?,
            record: ArtefactRecord {
                kind: Some(definition::KIND.into()),
                definition_ordinal: Some(job.definition.id.ordinal),
                encoding: Some(job.definition.id.encoding.clone()),
                definition_version: Some(job.definition.version),
                stats: Some(root),
                scope: None,
                file_size: Some(i64::try_from(size).map_err(fault)?),
                published_version: None,
                pack_members: Vec::new(),
            },
            table: table_ref,
        })
    }
}

fn fault(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.spatial/build", error.to_string())
}
