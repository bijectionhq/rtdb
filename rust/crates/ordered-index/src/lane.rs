use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{OwnedBatch, object_keys::ArtefactOwner};
use rtdb_fold_persisted::{
    PartitionValue,
    artefact::ArtefactDatabase,
    derived::{
        ArtefactBuilder, ArtefactDefinition, ArtefactJob, ArtefactKind, DerivedPublisher,
        StagedDerived,
    },
    io::read_page,
    table_catalog::Decision,
};
use rtdb_format::{
    derived::{BuildId, ReadPattern},
    log::proto::ArtefactRecord,
};
use rtdb_unit_store::{
    ObjectStore,
    artefact_io::{ArtefactStager, download, staged_reader_sha256},
};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
};
use tokio_util::sync::CancellationToken;

use crate::{
    Definition,
    plugin::{ORDERED_FORMAT, ORDERED_KIND},
    section::build_packed_ordered_section,
};

/// The ordered-index artefact kind: builds per-owner Format 16 packed `CowTree` sections.
pub struct OrderedIndexArtefacts {
    stager: &'static dyn ArtefactStager,
}

impl OrderedIndexArtefacts {
    pub fn new(stager: &'static dyn ArtefactStager) -> Self {
        Self { stager }
    }
}

impl ArtefactKind<PartitionValue> for OrderedIndexArtefacts {
    fn kind(&self) -> rtdb_format::derived::KindId {
        ORDERED_KIND
    }

    fn builder(
        &self,
        database: ArtefactDatabase,
    ) -> Result<Arc<dyn ArtefactBuilder<PartitionValue>>> {
        Ok(Arc::new(OrderedSectionBuilder {
            store: database.store,
            memory: database.memory,
            stager: self.stager,
        }))
    }
}

struct OrderedSectionBuilder {
    store: Arc<dyn ObjectStore>,
    memory: Arc<MemoryBudget>,
    stager: &'static dyn ArtefactStager,
}

#[async_trait]
impl ArtefactBuilder<PartitionValue> for OrderedSectionBuilder {
    async fn definitions(
        &self,
        snapshot: &Arc<PartitionValue>,
        _cancellation: &CancellationToken,
    ) -> Result<Vec<ArtefactDefinition>> {
        let mut out = Vec::new();
        for declaration in snapshot.snapshot().index_declarations() {
            if declaration.kind != ORDERED_KIND {
                continue;
            }
            let def = Definition::from_declaration(declaration)?;
            out.push(ArtefactDefinition {
                table: def.table.clone(),
                kind: ORDERED_KIND.as_str().to_owned(),
                id: def.artefact_id()?,
                version: def.version,
                historical: true,
                group_bytes: None,
                packed: false,
            });
        }
        Ok(out)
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
            return Err(fault("Format 16 ordered-index artefacts are strictly per-trie owner"));
        };
        let definition = &job.definition;
        let Some(declaration) = snapshot
            .snapshot()
            .index_declarations()
            .iter()
            .find(|decl| {
                decl.kind == ORDERED_KIND
                    && decl.table == definition.table
                    && decl.generation as i64 == definition.version
                    && Definition::from_declaration(decl)
                        .and_then(|d| d.artefact_id())
                        .is_ok_and(|id| id == definition.id)
            })
        else {
            return Err(Anomaly::incorrect(
                "rtdb.ordered-index/definition-dropped",
                "The ordered index definition is no longer in force",
            ));
        };

        let entry = snapshot.table_catalog().require_entry(&definition.table)?;
        let catalogued = snapshot
            .trie_catalog()
            .trie(&definition.table, trie_key)
            .ok_or_else(|| fault("An ordered-index input trie is not catalogued"))?;
        let owner_view = catalogued.owner_view();

        let workdir = self.stager.directory("rtdb-ordered-").map_err(fault)?;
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
        let payload_columns: Vec<String> = declaration
            .columns
            .iter()
            .filter(|col| col.as_str() != "_id")
            .cloned()
            .collect();
        reader.project_event_payload(&payload_columns);
        let mut pages: Vec<(u32, OwnedBatch)> = Vec::with_capacity(reader.page_count());
        for page in 0..reader.page_count() {
            if cancellation.is_cancelled() {
                return Err(Anomaly::interrupted(
                    "rtdb.ordered-index/cancelled",
                    "Ordered index build cancelled",
                ));
            }
            let owned = read_page(&mut reader, page, &self.memory)?;
            pages.push((page as u32, owned));
        }

        let (object_bytes, receipt) = build_packed_ordered_section(
            &declaration.table,
            &declaration.columns,
            &declaration.spec,
            &pages,
            &self.memory,
            cancellation,
        )
        .await?;

        let out_path = workdir.path().join("ordered.cow");
        {
            use std::io::Write as _;
            let mut file = self.stager.create(&out_path).map_err(fault)?;
            file.write_all(&object_bytes).map_err(fault)?;
            file.flush().map_err(fault)?;
        }
        let mut staged_reader = self.stager.open(&out_path).map_err(fault)?;
        let length = staged_reader.length().map_err(fault)?;
        let sha256 = staged_reader_sha256(&mut staged_reader)?;

        let build_id = BuildId::fresh();
        let record = ArtefactRecord {
            kind: Some(ORDERED_KIND.as_str().to_owned()),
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
            format_generation: Some(ORDERED_FORMAT.get()),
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

fn fault(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.ordered-index/build", error.to_string())
}
