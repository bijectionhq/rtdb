use std::sync::Arc;

use async_trait::async_trait;
use geometry::GeometryWork;
use rtdb_format::{data::EventBatch, keys::ArtefactOwner, log::proto::ArtefactRecord};
use rtdb_index::{DerivedPublisher, PartitionValue, StagedDerived, catalog::Decision};
use rtdb_maintenance::{
    ArtefactBuilder, ArtefactDatabase, ArtefactDefinition, ArtefactJob, ArtefactKind,
    ArtefactSource, input,
};
use rtdb_storage::ObjectKey;
use rtdb_types::{Anomaly, Result, TableRef, kernel::{Digest, Pos}};
use tokio_util::sync::CancellationToken;

use crate::{definition, kernel, postings};

pub struct SpatialArtefacts;

impl ArtefactKind for SpatialArtefacts {
    fn name(&self) -> &str {
        definition::KIND
    }

    fn builder(&self, database: ArtefactDatabase) -> Result<Arc<dyn ArtefactBuilder>> {
        Ok(Arc::new(Builder(database)))
    }
}

struct Builder(ArtefactDatabase);

impl Builder {
    async fn read_definitions(
        &self,
        snapshot: &PartitionValue,
        cancellation: &CancellationToken,
    ) -> Result<Vec<definition::Definition>> {
        let database = &self.0;
        definition::definitions(
            &database.name,
            snapshot.snapshot(),
            Arc::clone(&database.storage),
            Arc::clone(&database.memory),
            (database.clock)(),
            cancellation,
        )
        .await
    }
}

#[async_trait]
impl ArtefactBuilder for Builder {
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

    async fn build(
        &self,
        job: &ArtefactJob,
        source: ArtefactSource<'_>,
        snapshot: &Arc<PartitionValue>,
        cancellation: &CancellationToken,
    ) -> Result<ArtefactRecord> {
        if rtdb_index::derived::any_published(snapshot.trie_catalog(), &job.definition.table, &job.tries()) {
            return Err(fault("A file derived from a published trie enters the catalog through build_derived"));
        }
        let staged = self.stage(job, source, snapshot, cancellation).await?;
        let published_version = self
            .0
            .store
            .put_file_with_publication(&staged.owner_key, &staged.output)
            .await?
            .map(Into::into);
        Ok(ArtefactRecord { published_version, ..staged.record })
    }

    async fn build_derived(
        &self,
        job: &ArtefactJob,
        source: ArtefactSource<'_>,
        snapshot: &Arc<PartitionValue>,
        base: Pos,
        publisher: &dyn DerivedPublisher,
        cancellation: &CancellationToken,
    ) -> Result<Decision> {
        let staged = self.stage(job, source, snapshot, cancellation).await?;
        rtdb_index::publish_derived_file(
            self.0.store.as_ref(),
            publisher,
            snapshot.trie_catalog(),
            &staged.table,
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
    _dir: tempfile::TempDir,
    output: std::path::PathBuf,
    sha256: Digest,
    length: u64,
    record: ArtefactRecord,
    table: TableRef,
    owner_key: ObjectKey,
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
        let owner_key = ObjectKey::new(table.slug.owner_artefact_key(
            &job.owner,
            definition::KIND,
            &job.definition.id,
            definition.generation,
        )?)?;
        let dir = tempfile::Builder::new()
            .prefix("rtdb-spatial-")
            .tempdir()
            .map_err(fault)?;
        let source = match source {
            ArtefactSource::Local { data, .. } => std::fs::File::open(data).map_err(fault)?,
            ArtefactSource::Stored => {
                input::download(
                    self.0.store.as_ref(),
                    &self.0.memory,
                    &snapshot
                        .trie_catalog()
                        .trie(&definition.table, trie)
                        .ok_or_else(|| fault("A spatial posting file's source trie is not in the catalog"))?
                        .data_key(&table.slug)?,
                    &dir.path().join("source.arrow"),
                    cancellation,
                )
                .await?
            }
        };
        let output = dir.path().join("postings.arrow");
        let bundle = output.clone();
        let memory = Arc::clone(&self.0.memory);
        let cancel = cancellation.clone();
        let table_ref = definition.table.clone();
        let (size, root, sha256) = tokio::task::spawn_blocking(move || {
            let _geometry = memory.reserve(kernel::WORK_BYTES)?;
            let (mut reader, _metadata) = input::open_input(source, &memory)?;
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
            let writer = std::fs::File::options()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&bundle)
                .map_err(fault)?;
            let (size, root) = postings.write(writer, &cancel)?;
            Ok((size, root, rtdb_format::file_sha256(&bundle)?))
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
                definition_id: Some(job.definition.id.clone()),
                definition_version: Some(job.definition.version),
                stats: Some(root),
                scope: None,
                file_size: Some(i64::try_from(size).map_err(fault)?),
                published_version: None,
                pack_members: Vec::new(),
            },
            table: table_ref,
            owner_key,
        })
    }
}

fn fault(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.spatial/build", error.to_string())
}
