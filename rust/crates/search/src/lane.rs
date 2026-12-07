use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{EntityIdRef, OwnedBatch, object_keys::ArtefactOwner};
use rtdb_fold_persisted::{
    PartitionValue,
    derived::{
        ArtefactBuilder, ArtefactDefinition, ArtefactJob, DerivedPublisher, StagedDerived,
    },
    io::read_page,
    table_catalog::Decision,
};
use rtdb_format::{
    derived::{BuildId, ReadPattern},
    event::EventRef,
    log::proto::ArtefactRecord,
};
use rtdb_query::DatabaseSnapshot;
use rtdb_unit_store::{
    ObjectStore,
    artefact_io::{ArtefactStager, download, staged_reader_sha256},
    cache::BufferPool,
};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
};
use tokio_util::sync::CancellationToken;

use crate::{
    definitions::SearchDefinition,
    plugin::{SEARCH_FORMAT, SearchSpec},
};

pub const KIND: &str = "search";

/// The search artefact kind: builds per-owner Format 17 packed `CowTree` search files.
pub struct SearchArtefacts {
    runtime: Arc<crate::SearchRuntime>,
}

impl SearchArtefacts {
    pub(crate) fn new(runtime: Arc<crate::SearchRuntime>) -> Self {
        Self { runtime }
    }
}

impl rtdb_fold_persisted::derived::ArtefactKind<PartitionValue> for SearchArtefacts {
    fn kind(&self) -> rtdb_format::derived::KindId {
        rtdb_format::derived::KindId::literal(KIND)
    }

    fn builder(
        &self,
        database: rtdb_fold_persisted::artefact::ArtefactDatabase,
    ) -> Result<Arc<dyn ArtefactBuilder<PartitionValue>>> {
        let clock = Arc::clone(&database.clock);
        Ok(Arc::new(SearchBuilder {
            database: database.name,
            store: database.store,
            storage: database.storage,
            memory: database.memory,
            clock: Arc::new(move || clock().into()),
            runtime: Arc::clone(&self.runtime),
        }))
    }
}

struct SearchBuilder {
    database: String,
    store: Arc<dyn ObjectStore>,
    storage: Arc<BufferPool>,
    memory: Arc<MemoryBudget>,
    clock: Arc<dyn Fn() -> rtdb_value::instant_text::Instant + Send + Sync>,
    runtime: Arc<crate::SearchRuntime>,
}

impl SearchBuilder {
    async fn search_definitions(
        &self,
        partition: &Arc<PartitionValue>,
        cancellation: &CancellationToken,
    ) -> Result<Vec<SearchDefinition>> {
        let now = (self.clock)();
        let read = DatabaseSnapshot::from_read(
            partition.read(partition.snapshot())?,
            Arc::clone(&self.storage),
            rtdb_query::open_source,
        );
        let declarations = self
            .runtime
            .definitions(&self.database, &read, &self.memory, now, cancellation)
            .await?;
        Ok(declarations.as_ref().clone())
    }
}

#[async_trait]
impl ArtefactBuilder<PartitionValue> for SearchBuilder {
    async fn definitions(
        &self,
        snapshot: &Arc<PartitionValue>,
        cancellation: &CancellationToken,
    ) -> Result<Vec<ArtefactDefinition>> {
        let definitions = self.search_definitions(snapshot, cancellation).await?;
        Ok(definitions
            .iter()
            .map(|definition| ArtefactDefinition {
                table: definition.table.clone(),
                kind: KIND.into(),
                id: definition.artefact_id(),
                version: definition.version,
                historical: definition.history,
                group_bytes: None,
                packed: false,
            })
            .collect())
    }

    fn retained_definitions(&self, definitions: &[ArtefactDefinition]) -> Vec<ArtefactDefinition> {
        definitions.to_vec()
    }

    async fn build_derived(
        &self,
        job: &ArtefactJob,
        source: rtdb_fold_persisted::derived::ArtefactSource<'_>,
        snapshot: &Arc<PartitionValue>,
        base: Version,
        publisher: &dyn DerivedPublisher,
        cancellation: &CancellationToken,
    ) -> Result<Decision> {
        let ArtefactOwner::Trie(trie_key) = &job.owner else {
            return Err(fault("Format 17 search artefacts are strictly per-trie owner"));
        };
        let definition = &job.definition;
        let definitions = self.search_definitions(snapshot, cancellation).await?;
        let Some(search_def) = definitions.iter().find(|def| {
            def.table == definition.table
                && def.artefact_id() == definition.id
                && def.version == definition.version
        }) else {
            return Err(Anomaly::incorrect(
                "rtdb.search/definition-dropped",
                "The search index definition is no longer in force",
            ));
        };
        let entry = snapshot.table_catalog().require_entry(&definition.table)?;
        let catalogued = snapshot
            .trie_catalog()
            .trie(&definition.table, trie_key)
            .ok_or_else(|| fault("A search input trie is not catalogued"))?;
        let owner_view = catalogued.owner_view();

        let stager = self.runtime.stager;
        let workdir = stager.directory("rtdb-search-").map_err(fault)?;
        let input_file = match source.local_input() {
            Some((_, path)) => rtdb_unit_store::artefact_io::open_file(path).map_err(fault)?,
            None => {
                if let Some(expected) = catalogued.data_object() {
                    self.store
                        .prefetch_sealed(&catalogued.data_key(&entry.slug)?, &expected)
                        .await
                        .map_err(fault)?;
                }
                download(
                    self.store.as_ref(),
                    &self.memory,
                    &catalogued.data_key(&entry.slug)?,
                    &workdir.path().join("input.arrow"),
                    cancellation,
                )
                .await?
            }
        };

        let (mut reader, _opening) =
            rtdb_fold_persisted::io::open_input(input_file, &self.memory)?;
        reader.project_event_payload(&search_def.columns);
        let mut pages: Vec<(u32, OwnedBatch)> = Vec::with_capacity(reader.page_count());
        for page in 0..reader.page_count() {
            if cancellation.is_cancelled() {
                return Err(Anomaly::interrupted(
                    "rtdb.search/cancelled",
                    "Search build cancelled",
                ));
            }
            let owned = read_page(&mut reader, page, &self.memory)?;
            pages.push((page as u32, owned));
        }

        let spec_bytes = SearchSpec {
            analyzer: search_def.analyzer,
            history: search_def.history,
        }
        .encode();
        let (object_bytes, receipt) = crate::file::build_packed_search_tree(
            &search_def.columns,
            &spec_bytes,
            search_def.analyzer,
            &pages,
            &self.memory,
            cancellation,
        )
        .await?;

        let out_path = workdir.path().join("search.cow");
        {
            use std::io::Write as _;
            let mut file = stager.create(&out_path).map_err(fault)?;
            file.write_all(&object_bytes).map_err(fault)?;
            file.flush().map_err(fault)?;
        }
        let mut staged_reader = stager.open(&out_path).map_err(fault)?;
        let length = staged_reader.length().map_err(fault)?;
        let sha256 = staged_reader_sha256(&mut staged_reader)?;

        let build_id = BuildId::fresh();
        let record = ArtefactRecord {
            kind: Some(KIND.into()),
            definition_ordinal: Some(definition.id.ordinal),
            encoding: Some(definition.id.encoding.clone()),
            definition_version: Some(definition.version),
            stats: Some(receipt.encode()),
            scope: None,
            file_size: Some(i64::try_from(length).map_err(fault)?),
            owner_view: owner_view.metadata_overlay().map(str::to_owned),
            read_pattern: Some(match ReadPattern::Ranged {
                ReadPattern::Whole => 0,
                ReadPattern::Ranged => 1,
            }),
            format_generation: Some(SEARCH_FORMAT.get()),
            build_id: Some(build_id.as_bytes().to_vec()),
            ..Default::default()
        };

        rtdb_fold_persisted::io::publish_derived_file(
            rtdb_fold_persisted::io::DerivedOutput::Unit(self.store.as_ref()),
            publisher,
            &rtdb_fold_persisted::io::TriePublication(snapshot.trie_catalog().as_ref()),
            entry,
            base,
            &job.tries(),
            StagedDerived {
                file: &out_path,
                sha256,
                length,
                record,
            },
        )
        .await
    }
}

pub(crate) fn integer_sql_id(event: &EventRef<'_>) -> Option<i64> {
    match event.put_identity().ok().flatten() {
        Some(EntityIdRef::Integer(id)) => Some(id),
        _ => None,
    }
}

fn fault(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.search/build", error.to_string())
}
