use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{FundedBatch, object_keys::ArtefactOwner};
use bytes::Bytes;
use rtdb_fold_persisted::{
    PartitionValue,
    artefact::ArtefactDatabase,
    catalog::Decision,
    derived::{ArtefactBuilder, ArtefactDefinition, ArtefactJob, ArtefactKind, DerivedPublisher},
    io::{TriePublication, read_page},
};
use rtdb_format::{
    derived::{BuildId, ReadPattern},
    log::proto::ArtefactRecord,
};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
};
use tokio_util::sync::CancellationToken;

use crate::{
    Definition,
    media::{OwnerInput, SectionFiles, SectionPublication, SectionStorage},
    plugin::{ORDERED_FORMAT, ORDERED_KIND},
    section::build_packed_ordered_section,
};

/// The ordered-index artefact kind: builds per-owner Format 16 packed `CowTree` sections over the section media
/// `storage` opens for each database.
pub struct OrderedIndexArtefacts {
    storage: Arc<dyn SectionStorage>,
}

impl OrderedIndexArtefacts {
    pub fn new(storage: Arc<dyn SectionStorage>) -> Self {
        Self { storage }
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
            files: self.storage.database(&database),
            memory: database.memory,
        }))
    }
}

struct OrderedSectionBuilder {
    files: Arc<dyn SectionFiles>,
    memory: Arc<MemoryBudget>,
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

        let owner = match source.local_input() {
            Some((_, path)) => OwnerInput::Local(path),
            None => OwnerInput::Stored {
                trie: catalogued,
                slug: &entry.slug,
            },
        };
        let input_file = self.files.owner_events(owner, cancellation).await?;

        let (mut reader, _opening) =
            rtdb_fold_persisted::io::open_input(input_file, &self.memory)?;
        let payload_columns: Vec<String> = declaration
            .columns
            .iter()
            .filter(|col| col.as_str() != "_id")
            .cloned()
            .collect();
        reader.project_event_payload(&payload_columns);
        let mut pages: Vec<(u32, FundedBatch)> = Vec::with_capacity(reader.page_count());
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

        let length = object_bytes.len();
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

        let catalog = TriePublication(snapshot.trie_catalog().as_ref());
        let tries = job.tries();
        self.files
            .publish(
                Bytes::from(object_bytes),
                SectionPublication {
                    publisher,
                    catalog: &catalog,
                    entry,
                    base,
                    tries: &tries,
                    record,
                },
            )
            .await
    }
}

fn fault(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.ordered-index/build", error.to_string())
}
