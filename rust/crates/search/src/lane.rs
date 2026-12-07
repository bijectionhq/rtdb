use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_columnar::{EntityIdRef, OwnedBatch};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_fold_persisted::search::{PreparedSearchDelta, SearchDelta, ServingSearch};
use rtdb_format::{data::{EncodedEvent, EventBatch, EventRef, PutText}, ipc::ArrowFile, log::proto::ArtefactRecord};
use rtdb_columnar::object_keys::{ArtefactId, ArtefactOwner};
use rtdb_fold_persisted::{PartitionValue, read::Read};
use rtdb_fold_persisted::table_catalog::Decision;
use rtdb_fold_persisted::artefact_contracts::DerivedPublisher;
use rtdb_fold_persisted::artefact_contracts::StagedDerived;
use rtdb_unit_store::artefact_io::{ArtefactStager, StagingDirectory, stage_blocking, staged_reader_sha256};
use rtdb_fold_persisted::artefact_contracts::ArtefactBuilder;
use rtdb_fold_persisted::artefact_contracts::{ArtefactDefinition, ArtefactJob};
use rtdb_query::DatabaseSnapshot;
use rtdb_store::key::ObjectKey;
use rtdb_unit_store::ObjectStore;
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::{error::{Anomaly, Result}, time::EventOp, coord::Version}, rtdb_budget::kernel::Digest};
use tokio_util::sync::CancellationToken;

use crate::{SearchRow, file::{BuildMode, FileSpec, IndexedRow, SearchPage, artefact_identity, write_group_as}, definitions::SearchDefinition};
use rtdb_fold_persisted::io::read_page;
use rtdb_unit_store::artefact_io::download;

use rtdb_unit_store::search_staging::SearchStaging;

mod logical;
mod forward;
pub(crate) use forward::forward_id;
pub(crate) use logical::{LogicalIndex, history_id, run_identity};

pub const KIND: &str = "search";

/// A partition group's members share one search file while their data files together hold at most this many bytes.
pub const GROUP_BYTES: i64 = 512 << 20;

/// The bytes of data a partition group's shared search file may cover: within GROUP_BYTES and a quarter of the memory budget, which its build holds while it runs (indexing_allowance).
pub(crate) fn group_bytes(memory: &MemoryBudget) -> i64 { GROUP_BYTES.min(i64::try_from(memory.limit_bytes() / 4).unwrap_or(i64::MAX)) }

/// The search artefact kind: install it in a node's services to build search files.
pub struct SearchArtefacts { runtime: Arc<crate::SearchRuntime>, staging: SearchStaging }

impl SearchArtefacts {
    pub(crate) fn new(runtime: Arc<crate::SearchRuntime>, staging: SearchStaging) -> Self { Self { runtime, staging } }
}

impl rtdb_fold_persisted::artefact_contracts::ArtefactKind<PartitionValue> for SearchArtefacts {
    fn name(&self) -> &str { KIND }
    fn enables_event_history(&self) -> bool { self.runtime.write_format() == crate::file::LOGICAL_FORMAT_VERSION }
    fn builder(&self, database: rtdb_fold_persisted::artefact::ArtefactDatabase) -> Result<Arc<dyn ArtefactBuilder<PartitionValue>>> {
        let clock = Arc::clone(&database.clock);
        Ok(Arc::new(SearchBuilder::new(database.name, database.store, database.storage, database.memory, Arc::new(move || clock().into()), Arc::clone(&self.runtime), self.staging.clone()).with_history(database.history)))
    }
}

/// Builds search files from the public and protected search catalogs of one database.
pub(crate) struct SearchBuilder {
    database: String,
    store: Arc<dyn ObjectStore>,
    storage: Arc<BufferPool>,
    memory: Arc<MemoryBudget>,
    clock: Arc<dyn Fn() -> rtdb_value::instant_text::Instant + Send + Sync>,
    runtime: Arc<crate::SearchRuntime>,
    staging: SearchStaging,
    /// Each artefact id's indexed columns and analyzer, by table, id and definition version.
    columns: Mutex<BTreeMap<(rtdb_value::id::TableRef, ArtefactId, i64), (Vec<String>, rtdb_text::Analyzer)>>,
    history: Option<Arc<dyn rtdb_fold_persisted::table_history::TableHistorySource>>,
    scrubbed: Mutex<BTreeMap<(rtdb_value::id::TableRef, ArtefactId, i64), [u8; 32]>>,
    unmergeable: Mutex<logical::UnmergeablePairs>,
}

impl SearchBuilder {
    fn new(database: String, store: Arc<dyn ObjectStore>, storage: Arc<BufferPool>, memory: Arc<MemoryBudget>, clock: Arc<dyn Fn() -> rtdb_value::instant_text::Instant + Send + Sync>, runtime: Arc<crate::SearchRuntime>, staging: SearchStaging) -> Self {
        Self { database, store, storage, memory, clock, runtime, staging, columns: Mutex::new(BTreeMap::new()), history: None, scrubbed: Mutex::new(BTreeMap::new()), unmergeable: Mutex::default() }
    }
    fn with_history(mut self, history: Option<Arc<dyn rtdb_fold_persisted::table_history::TableHistorySource>>) -> Self {
        self.history = history;
        self
    }

    async fn search_definitions(&self, partition: &Arc<PartitionValue>, cancellation: &CancellationToken) -> Result<Vec<SearchDefinition>> {
        let now = (self.clock)();
        let read = self.read(partition)?;
        let public = self.runtime.definitions(&self.database, &read, &self.memory, now, cancellation).await?;
        let native = crate::definitions::native_build_definitions(&self.database, read, &self.memory, now, cancellation).await?;
        Ok(public.iter().cloned().chain(native).collect())
    }

    /// The partition's head, read through the read law, so that a definition naming an erased entity is not read.
    fn read(&self, partition: &PartitionValue) -> Result<DatabaseSnapshot> {
        Ok(DatabaseSnapshot::from_read(partition.read(partition.snapshot())?, Arc::clone(&self.storage), rtdb_query::open_source))
    }
}

#[async_trait]
impl ArtefactBuilder<PartitionValue> for SearchBuilder {
    fn builds_live_pages(&self) -> bool { true }

    fn prepares_serving_search(&self) -> bool { self.runtime.write_format() >= crate::file::PACKED_FORMAT_VERSION }

    fn logs_search_deltas(&self) -> bool { self.runtime.write_format() == crate::file::LOGICAL_FORMAT_VERSION }

    async fn prepare_search_delta(&self, read: Read, write: Arc<rtdb_fold_persisted::live::StagedWrite>,
        cancellation: &CancellationToken) -> Result<Option<PreparedSearchDelta<OwnedBatch>>> {
        if write.tables().values().all(|table| table.row_count() == 0) { return Ok(None); }
        let result = async {
            let database = DatabaseSnapshot::from_read(read, Arc::clone(&self.storage), rtdb_query::open_source);
            let definitions = self.runtime.definitions(&self.database, &database,
                &self.memory, (self.clock)(), cancellation).await?;
            let runtime = Arc::clone(&self.runtime);
            let cancellation = cancellation.clone();
            stage_blocking(self.runtime.stager, move || runtime.prepare_delta(&definitions, &write, &cancellation)).await.map_err(fault)?
        }.await;
        match result {
            Err(error) if is_search_gap(&error, cancellation) => { self.runtime.record_serving_gap(); Ok(None) }
            result => result,
        }
    }

    async fn install_search_delta(&self, read: Read, write: &rtdb_fold_persisted::live::StagedWrite,
        delta: Option<SearchDelta<OwnedBatch>>, cancellation: &CancellationToken) -> Result<Option<ServingSearch>> {
        if !self.logs_search_deltas() { return self.prepare_serving_search(read, cancellation).await; }
        let reservation = match &delta {
            Some(SearchDelta::Prepared(delta)) => self.memory.reserve(delta.encoded.len()).ok(),
            Some(SearchDelta::Replayed(bytes)) if bytes.len() <= crate::delta::MAX_BYTES => self.memory.reserve(bytes.len()).ok(),
            _ => None,
        };
        let delta = delta.filter(|_| reservation.is_some());
        let runtime = Arc::clone(&self.runtime);
        let write = write.clone();
        let cancellation = cancellation.clone();
        stage_blocking(self.runtime.stager, move || {
            let _reservation = reservation;
            runtime.install_delta(read.snapshot(), &write, delta, &cancellation).map(Some)
        }).await.map_err(fault)?
    }

    fn retire_with_owner(&self, record: &ArtefactRecord) -> bool {
        record.encoding().ends_with("f15") || record.encoding().ends_with("f16h") || record.encoding().ends_with("f16w")
    }

    async fn prepare_serving_search(&self, read: Read, cancellation: &CancellationToken)
        -> Result<Option<ServingSearch>> {
        let result = async {
            let now = (self.clock)();
            let database = DatabaseSnapshot::from_read(read.clone(), Arc::clone(&self.storage), rtdb_query::open_source);
            let public = self.runtime.definitions(&self.database, &database, &self.memory, now, cancellation).await?;
            let runtime = Arc::clone(&self.runtime);
            let cancellation = cancellation.clone();
            stage_blocking(self.runtime.stager, move || runtime.prepare_serving_search(read.snapshot(), &public, &cancellation).map(Some))
                .await.map_err(fault)?
        }.await;
        match result {
            Err(error) if is_search_gap(&error, cancellation) => {
                self.runtime.record_serving_gap();
                Ok(None)
            }
            result => result,
        }
    }

    async fn maintain_independent(&self, snapshots: &dyn rtdb_fold_persisted::artefact_contracts::SnapshotSource<PartitionValue>, publisher: &dyn rtdb_fold_persisted::artefact_contracts::ArtefactPublisher,
        _storage: (rtdb_budget::position::StorageVersion, rtdb_budget::position::StorageEpoch), cancellation: &CancellationToken) -> Result<()> {
        if self.runtime.write_format() == crate::file::LOGICAL_FORMAT_VERSION {
            let before = snapshots.snapshot();
            self.unmergeable.lock().retain_active(before.trie_catalog());
            drop(before);
            let result = self.refresh_logical(snapshots, publisher, cancellation).await;
            let after = snapshots.snapshot();
            self.unmergeable.lock().retain_active(after.trie_catalog());
            result?;
        }
        Ok(())
    }

    async fn build_live_pages(&self, partition: &Arc<PartitionValue>, cancellation: &CancellationToken) -> Result<()> {
        let snapshot = partition.snapshot();
        let definitions = self.runtime.definitions(&self.database, &self.read(partition)?, &self.memory,
            (self.clock)(), cancellation).await?;
        let (runtime, database, cancellation) = (Arc::clone(&self.runtime), self.database.clone(), cancellation.clone());
        stage_blocking(self.runtime.stager, move || {
            for definition in definitions.iter() {
                for segment in snapshot.iter_segments(&definition.table) {
                    for column in &definition.columns {
                        if cancellation.is_cancelled() { return Ok(()); }
                        runtime.publish_live(&database, segment, column, definition.analyzer, &cancellation)?;
                    }
                }
            }
            Ok(())
        }).await.map_err(fault)?
    }

    async fn definitions(&self, snapshot: &Arc<PartitionValue>, cancellation: &CancellationToken) -> Result<Vec<ArtefactDefinition>> {
        let definitions = self.search_definitions(snapshot, cancellation).await?;
        let mut columns = self.columns.lock();
        Ok(definitions.iter().map(|definition| {
            let logical = self.runtime.write_format() == crate::file::LOGICAL_FORMAT_VERSION && logical::LogicalIndex::supports(definition);
            let format = if logical { crate::file::LOGICAL_FORMAT_VERSION } else { self.runtime.write_format().min(crate::file::PACKED_FORMAT_VERSION) };
            let id = if logical { forward_id(definition) } else { definition.artefact_id_for(format) };
            for format in [crate::file::FORMAT_VERSION, crate::file::TREE_FORMAT_VERSION, crate::file::PACKED_FORMAT_VERSION] {
                columns.insert((definition.table.clone(), definition.artefact_id_for(format), definition.version), (definition.columns.clone(), definition.analyzer));
            }
            for id in [logical::history_id(definition), forward_id(definition)] {
                columns.insert((definition.table.clone(), id, definition.version), (definition.columns.clone(), definition.analyzer));
            }
            ArtefactDefinition { table: definition.table.clone(), kind: KIND.into(), id, version: definition.version,
                historical: definition.history, group_bytes: (!logical).then(|| group_bytes(&self.memory)), packed: self.prepares_serving_search() }
        }).collect())
    }

    fn retained_definitions(&self, definitions: &[ArtefactDefinition]) -> Vec<ArtefactDefinition> {
        definitions.iter().flat_map(|definition| {
            let prefix = definition.id.encoding.rsplit_once('f').map_or(definition.id.encoding.as_str(), |(prefix, _)| prefix);
            ["13", "14", "15", "16h", "16w"].map(|format| ArtefactDefinition {
                id: ArtefactId::new(definition.id.ordinal, format!("{prefix}f{format}")), ..definition.clone()
            })
        }).collect()
    }

    async fn repairs(&self, snapshot: &Arc<PartitionValue>, cancellation: &CancellationToken) -> Result<Vec<ArtefactJob>> {
        let suspects = self.runtime.repairs().suspects(&self.database);
        if suspects.is_empty() { return Ok(Vec::new()); }
        let definitions = self.retained_definitions(&self.definitions(snapshot, cancellation).await?);
        let mut jobs = Vec::new();
        for suspect in suspects {
            let Some(definition) = definitions.iter().find(|definition| definition.table == suspect.table && definition.id == suspect.artefact_id && definition.version == suspect.version) else {
                self.runtime.repairs().clear(&suspect);
                continue;
            };
            let job = ArtefactJob { definition: definition.clone(), owner: suspect.owner.clone() };
            let catalog = snapshot.trie_catalog();
            let recorded = job.tries().iter().filter_map(|key| catalog.trie(&suspect.table, key))
                .filter(|trie| trie.state == rtdb_fold_persisted::inventory::TrieState::Live)
                .any(|trie| trie.artefact(KIND, &suspect.artefact_id, suspect.version).is_some_and(|record| {
                    rtdb_format::artefact_keys::artefact_owner(&trie.key, record).is_ok_and(|owner| owner == suspect.owner)
                }));
            if recorded { jobs.push(job); }
            else { self.runtime.repairs().clear(&suspect); }
        }
        Ok(jobs)
    }

    async fn wait_for_work(&self) { self.runtime.repairs().reported(&self.database).await }

    async fn build_derived(&self, job: &ArtefactJob, source: rtdb_fold_persisted::artefact_contracts::ArtefactSource<'_>, snapshot: &Arc<PartitionValue>, base: Version,
        publisher: &dyn DerivedPublisher, cancellation: &CancellationToken) -> Result<Decision> {
        let definition = &job.definition;
        let staged = if definition.id.encoding.ends_with("f16w") {
            self.stage_forward(job, source, snapshot, cancellation).await?
        } else {
            self.stage(job, source, snapshot, cancellation).await?
        };
        let entry = snapshot.table_catalog().require_entry(&definition.table)?;
        let decision = rtdb_fold_persisted::io::publish_derived_file(rtdb_fold_persisted::io::DerivedOutput::Unit(self.store.as_ref()), publisher, &rtdb_fold_persisted::io::TriePublication(snapshot.trie_catalog().as_ref()), entry, base, &job.tries(),
            StagedDerived { file: &staged.file, sha256: staged.sha256, length: staged.length, record: staged.record }).await?;
        self.runtime.repairs().clear(&crate::runtime::Suspect { database: self.database.clone(), table: definition.table.clone(), owner: job.owner.clone(),
            artefact_id: definition.id.clone(), version: definition.version });
        Ok(decision)
    }
}

/// A search file written to local disk, before it is stored.
pub(super) struct Staged {
    _dir: Box<dyn StagingDirectory>,
    file: std::path::PathBuf,
    sha256: Digest,
    length: u64,
    record: ArtefactRecord,
}

impl Staged {
    pub(super) fn new(stager: &dyn ArtefactStager, dir: Box<dyn StagingDirectory>, file: std::path::PathBuf, record: ArtefactRecord) -> Result<Self> {
        let mut reader = stager.open(&file).map_err(fault)?;
        let length = reader.length().map_err(fault)?;
        let sha256 = staged_reader_sha256(&mut reader)?;
        Ok(Self { _dir: dir, file, sha256, length, record })
    }
}

impl SearchBuilder {
    async fn stage(&self, job: &ArtefactJob, source: rtdb_fold_persisted::artefact_contracts::ArtefactSource<'_>, snapshot: &Arc<PartitionValue>, cancellation: &CancellationToken) -> Result<Staged> {
        let definition = &job.definition;
        let history = definition.id.encoding.ends_with("f16h");
        let format = definition.id.encoding.rsplit_once('f').and_then(|(_, format)| {
            if history { Some(crate::file::LOGICAL_FORMAT_VERSION) } else { format.parse::<i32>().ok() }
        }).filter(|format| matches!(*format, crate::file::FORMAT_VERSION | crate::file::TREE_FORMAT_VERSION | crate::file::PACKED_FORMAT_VERSION | crate::file::LOGICAL_FORMAT_VERSION))
            .ok_or_else(|| fault("Search artefact definition has an unsupported format"))?;
        let record_id = definition.id.clone();
        let record_version = definition.version;
        let record = move |stats: Vec<u8>, size: u64| -> Result<ArtefactRecord> {
            Ok(ArtefactRecord {
                kind: Some(KIND.into()),
                definition_ordinal: Some(record_id.ordinal),
                encoding: Some(record_id.encoding),
                definition_version: Some(record_version),
                stats: Some(stats),
                scope: None,
                file_size: Some(i64::try_from(size).map_err(fault)?),
                published_version: None,
                pack_members: Vec::new(),
            })
        };
        let known = self.columns.lock().get(&(definition.table.clone(), definition.id.clone(), definition.version)).cloned();
        let (columns, analyzer) = match known { Some(known) => known, None => {
            self.definitions(snapshot, cancellation).await?;
            self.columns.lock().get(&(definition.table.clone(), definition.id.clone(), definition.version)).cloned().ok_or_else(|| Anomaly::incorrect("rtdb.search/definition-dropped", "The search index definition is no longer in force"))?
        } };
        let entry = snapshot.table_catalog().entry(&definition.table).ok_or_else(|| Anomaly::fault("rtdb.search/unknown-table", "Search job targets a table the catalog does not hold"))?;
        let identity = artefact_identity(entry.slug.as_str(), &job.owner, &definition.id, definition.version);
        let stager = self.runtime.stager;
        let workdir = stager.directory("rtdb-search-").map_err(fault)?;
        let seal = match (&job.owner, source) {
            (ArtefactOwner::Trie(trie), rtdb_fold_persisted::artefact_contracts::ArtefactSource::Local { .. })
                if format == crate::file::PACKED_FORMAT_VERSION && trie.level() == 0 => {
                    let view = snapshot.snapshot();
                    view.iter_segments(&definition.table).next().cloned()
                        .map(|segment| (view.clone(), segment))
                }
            _ => None,
        };
        let (inputs, size) = match source.local_input() {
            Some((size, path)) => {
                if !matches!(job.owner, ArtefactOwner::Trie(_)) {
                    return Err(fault("A local compaction output covers one trie"));
                }
                (vec![rtdb_unit_store::artefact_io::open_file(path).map_err(fault)?], i64::try_from(size).unwrap_or(i64::MAX))
            }
            None => {
                let tries = job.tries();
                let catalog = snapshot.trie_catalog();
                let mut inputs = Vec::with_capacity(tries.len());
                let mut size = 0i64;
                for (member, trie) in tries.iter().enumerate() {
                    let catalogued = catalog.trie(&definition.table, trie).ok_or_else(|| fault("A search input trie is not catalogued"))?;
                    if let Some(expected) = catalogued.data_object() {
                        self.store.prefetch_sealed(&catalogued.data_key(&entry.slug)?, &expected).await.map_err(fault)?;
                    }
                    inputs.push(download(self.store.as_ref(), &self.memory, &catalogued.data_key(&entry.slug)?, &workdir.path().join(format!("input-{member}.arrow")), cancellation).await?);
                    size = size.saturating_add(catalogued.data_file_size);
                }
                (inputs, size)
            }
        };
        let indexing = self.memory.reserve(indexing_allowance(size))?;
        let (memory, token, bundle) = (Arc::clone(&self.memory), cancellation.clone(), workdir.path().join("search.arrow"));
        let output = bundle.clone();
        let recency = match &job.owner {
            ArtefactOwner::Trie(trie) => trie.recency(),
            ArtefactOwner::Group(group) => group.recency(),
            ArtefactOwner::Pack(pack) => pack.recency(),
        };
        let ceiling = crate::file::ceiling_of(recency);
        let version = definition.version;
        let recorded_stats = stage_blocking(stager, move || -> Result<_> {
            let opened = inputs.into_iter().map(|input| open_search_input(input, &columns, &memory)).collect::<Result<Vec<_>>>()?;
            let file = std::io::BufWriter::new(stager.create(&output).map_err(fault)?);
            let members = opened.into_iter().map(|(reader, opening)| {
                let mut rows = PageRows::new(reader, opening, Arc::clone(&memory), token.clone(), analyzer);
                rows.seal = seal.clone();
                if history { rows.mode = crate::file::BuildMode::History; }
                rows
            });
            let mode = if history { BuildMode::History } else { BuildMode::Combined };
            let (sections, _, tree) = write_group_as(&columns, members, FileSpec { identity: &identity, version: Some(version), ceiling, format }, file, Some(indexing), mode)?;
            match format {
                crate::file::TREE_FORMAT_VERSION | crate::file::PACKED_FORMAT_VERSION | crate::file::LOGICAL_FORMAT_VERSION => {
                    let tree = tree.ok_or_else(|| fault("Search tree has no written root"))?;
                    crate::file::encode_tree_stats(&sections, tree.encode().text)
                }
                crate::file::FORMAT_VERSION => {
                    let mut file = stager.open(&output).map_err(fault)?;
                    let length = file.length().map_err(fault)?;
                    crate::file::encode_catalog_stats(&sections, Some(&crate::file::FooterLocator::read(&mut file, length)?))
                }
                _ => crate::file::encode_catalog_stats(&sections, None),
            }
        }).await.map_err(|error| Anomaly::fault("rtdb.search/build", error.to_string()))??;
        if cancellation.is_cancelled() { return Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Interrupted, "rtdb.search/cancelled", "Search build cancelled")); }
        let staged = stage_blocking(stager, move || {
            let size = stager.open(&bundle).and_then(|file| file.length()).map_err(fault)?;
            Staged::new(stager, workdir, bundle, record(recorded_stats, size)?)
        }).await.map_err(fault)??;
        Ok(staged)
    }
}

pub(crate) fn indexing_allowance(trie_size: i64) -> usize { usize::try_from(trie_size.max(0)).unwrap_or(usize::MAX).saturating_add(32 << 20) }

fn fault(error: impl std::fmt::Display) -> Anomaly { Anomaly::fault("rtdb.search/build", error.to_string()) }

fn is_search_gap(error: &Anomaly, cancellation: &CancellationToken) -> bool {
    !cancellation.is_cancelled() && error.category != rtdb_value::error::AnomalyCategory::Interrupted
}

fn search_row<'a>(event: EventRef<'a>, columns: &[String], analyzer: rtdb_text::Analyzer,
    seal: Option<&(rtdb_fold_persisted::snapshot::Snapshot, Arc<rtdb_fold_persisted::live::LiveTable>)>, mode: crate::file::BuildMode) -> Result<IndexedRow<'a>> {
    let header = event.header();
    let cached = seal.and_then(|(snapshot, segment)| {
        let postings = snapshot.serving_search::<crate::runtime::ServingPostings>()?;
        let row = segment.row_of_version(header.version()).ok().flatten()?;
        Some((postings, segment, row))
    });
    let mut values = Vec::new();
    let mut revisions = Vec::new();
    for column in columns {
        let text = event.put_text(column)?;
        if mode == crate::file::BuildMode::History {
            revisions.push(match text { PutText::Utf8(text) => Some(logical::text_revision(analyzer, text)), _ => None });
            continue;
        }
        let tokens = match text {
            PutText::Missing => None,
            PutText::Other if mode == crate::file::BuildMode::Postings => None,
            PutText::Utf8(text) => Some(cached.and_then(|(postings, segment, row)| postings.tokens_for_row(segment, column, analyzer, row))
                .unwrap_or_else(|| analyzer.analyze(text))),
            PutText::Other => Some(arrow_array::StringArray::from(Vec::<&str>::new())),
        };
        if mode == crate::file::BuildMode::Postings {
            revisions.push(tokens.as_ref().map(|tokens| logical::revision_of(analyzer, tokens)));
        }
        values.push(tokens);
    }
    Ok(IndexedRow { header, key: None, sql_id: integer_sql_id(&event), values, revisions })
}

pub(crate) fn integer_sql_id(event: &EventRef<'_>) -> Option<i64> {
    match event.put_identity().ok().flatten() {
        Some(EntityIdRef::Integer(id)) => Some(id),
        _ => None,
    }
}

pub(crate) fn test_row(row: IndexedRow<'_>) -> Result<SearchRow> {
    let IndexedRow { header, key, values, .. } = row;
    Ok(SearchRow {
        position: header.position,
        identity: key.as_deref().map(EntityIdRef::from_handle_bytes).transpose()?.map(EntityIdRef::into_owned),
        iid: header.iid.0, system_from: header.system_from.0, valid_from: header.valid_time.lower().0,
        valid_to: header.valid_time.upper().0, op: header.op,
        values: values.into_iter().map(|tokens| tokens.map(|tokens| tokens.iter().flatten().map(str::to_owned).collect())).collect(),
    })
}

#[cfg(test)]
fn search_batch(batch: &EventBatch, columns: &[String]) -> Result<Vec<SearchRow>> {
    (0..batch.len()).map(|row| search_row(batch.borrow_event(row)?, columns, rtdb_text::Analyzer::Simple, None, crate::file::BuildMode::Combined).and_then(test_row)).collect()
}

pub(crate) struct ArrowSearchPage {
    events: EventBatch,
    analyzer: rtdb_text::Analyzer,
    _owned: OwnedBatch,
    seal: Option<(rtdb_fold_persisted::snapshot::Snapshot, Arc<rtdb_fold_persisted::live::LiveTable>)>,
    mode: crate::file::BuildMode,
}

impl SearchPage for ArrowSearchPage {
    fn len(&self) -> usize { self.events.len() }

    fn row(&mut self, row: usize, columns: &[String]) -> Result<IndexedRow<'_>> {
        let event = self.events.borrow_event(row)?;
        let origin = event.origin();
        let mut indexed = search_row(event, columns, self.analyzer, self.seal.as_ref(), self.mode)?;
        if self.mode == crate::file::BuildMode::Postings && indexed.header.position.is_none() {
            indexed.header.commit_position = logical::posting_position(indexed.header, origin, row)?;
        }
        Ok(indexed)
    }
}

pub(crate) struct PageRows {
    reader: ArrowFile,
    _opening: Arc<MemoryReservation>,
    memory: Arc<MemoryBudget>,
    cancellation: CancellationToken,
    page: usize,
    analyzer: rtdb_text::Analyzer,
    seal: Option<(rtdb_fold_persisted::snapshot::Snapshot, Arc<rtdb_fold_persisted::live::LiveTable>)>,
    mode: crate::file::BuildMode,
}

impl PageRows {
    fn new(reader: ArrowFile, opening: Arc<MemoryReservation>, memory: Arc<MemoryBudget>,
           cancellation: CancellationToken, analyzer: rtdb_text::Analyzer) -> Self {
        Self { reader, _opening: opening, memory, cancellation, page: 0, analyzer, seal: None, mode: crate::file::BuildMode::Combined }
    }
}

impl Iterator for PageRows {
    type Item = Result<ArrowSearchPage>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.page == self.reader.page_count() { return None; }
        if self.cancellation.is_cancelled() {
            return Some(Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Interrupted, "rtdb.search/cancelled", "Search build cancelled")));
        }
        let page = self.page;
        self.page += 1;
        Some(read_page(&mut self.reader, page, &self.memory).and_then(|owned| {
            let events = EventBatch::new(owned.batch().clone())?;
            Ok(ArrowSearchPage { events, analyzer: self.analyzer, _owned: owned, seal: self.seal.clone(), mode: self.mode })
        }))
    }
}

/// Reads a data file's indexed rows for diagnostics and fixtures.
pub fn search_pages<'a>(data: &[u8], columns: &'a [String], analyzer: rtdb_text::Analyzer, cancellation: &CancellationToken) -> Result<impl Iterator<Item = Result<Vec<SearchRow>>> + 'a> {
    let pages = search_pages_from_buffer(arrow_buffer::Buffer::from(data), columns, analyzer, cancellation.clone(), MemoryBudget::new(usize::MAX))?;
    Ok(pages.map(move |page| {
        let mut page = page?;
        (0..page.len()).map(|row| page.row(row, columns).and_then(test_row)).collect()
    }))
}

fn open_search_input(
    reader: impl std::io::Read + std::io::Seek + Send + 'static, columns: &[String], memory: &Arc<MemoryBudget>,
) -> Result<(ArrowFile, Arc<MemoryReservation>)> {
    let (mut reader, opening) = rtdb_fold_persisted::io::open_input(reader, memory)?;
    reader.project_event_payload(columns);
    Ok((reader, opening))
}

pub(crate) fn search_pages_from_buffer(
    buffer: arrow_buffer::Buffer, columns: &[String], analyzer: rtdb_text::Analyzer, cancellation: CancellationToken, memory: Arc<MemoryBudget>,
) -> Result<PageRows> {
    let mut cursor = std::io::Cursor::new(buffer.as_slice());
    let layout = rtdb_format::ipc::inspect_file_reserved(&mut cursor, |bytes| memory.reserve(bytes))?;
    let opening = memory.reserve(layout.opening_allocation_bound()?)?;
    let mut reader = ArrowFile::from_inspected_buffer(buffer, None, layout)?;
    reader.project_event_payload(columns);
    Ok(PageRows::new(reader, opening, memory, cancellation, analyzer))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::data::{StoredEvent, StoredOperation, build_event_batch};
    use rtdb_value::{id::{EntityId, Iid}, time::Interval, logical::{LogicalType, RunEndWidth, ScalarType}, ordered::StructFields, timestamp::Timestamp, value::Value};

    #[test]
    fn arrow_search_rows_keep_token_presence() {
        let integer = LogicalType::Scalar(ScalarType::I64);
        let text = LogicalType::Scalar(ScalarType::Utf8);
        let fields = StructFields::from([
            ("_id".into(), text.clone()),
            ("body".into(), text.clone().join(&integer).maybe()),
            ("title".into(), text.maybe()),
            ("encoded".into(), LogicalType::RunEndEncoded { width: RunEndWidth::I16, value: Box::new(LogicalType::Scalar(ScalarType::Utf8).maybe()) }),
            ("unindexed".into(), LogicalType::list(integer).maybe()),
        ]);
        let events = [
            StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Utf8("a".into())),
                ("body".into(), Value::Utf8("One TWO".into())),
                ("title".into(), Value::Utf8("visible title".into())),
                ("encoded".into(), Value::Utf8("one run".into())),
                ("unindexed".into(), Value::list(vec![Value::I64(1); 32])),
            ])),
            StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Utf8("b".into())),
                ("body".into(), Value::I64(42)),
                ("title".into(), Value::Null),
            ])),
            StoredOperation::Delete,
            StoredOperation::Erase,
        ].into_iter().enumerate().map(|(index, operation)| StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([index as u8; 16]), system_from: Timestamp(10), valid_time: Interval::ALL, recency: None, operation,
        }).collect::<Vec<_>>();
        let batch = EventBatch::new(build_event_batch(&events, Some(fields), None).unwrap()).unwrap();
        let first = batch.borrow_event(0).unwrap();
        assert!(matches!(first.put_text("title").unwrap(), PutText::Utf8("visible title")));
        assert!(matches!(first.put_text("body").unwrap(), PutText::Utf8("One TWO")));
        assert!(matches!(first.put_text("encoded").unwrap(), PutText::Utf8("one run")));
        assert!(matches!(batch.borrow_event(1).unwrap().put_text("encoded").unwrap(), PutText::Missing));
        let columns = ["body".into(), "title".into(), "missing".into(), "encoded".into()];
        let result = search_batch(&batch, &columns).unwrap();
        let expected = (0..batch.len()).map(|row| {
            let event = batch.read_event(row).unwrap();
            let header = event.header();
            let document = match &event.operation { StoredOperation::Put(document) => Some(document), _ => None };
            let values = columns.iter().map(|name| match document.and_then(|document| document.get(name)) {
                None | Some(Value::Null | Value::Undefined) => None,
                Some(Value::Utf8(text)) => Some(rtdb_text::Analyzer::Simple.tokens(text)),
                Some(_) => Some(vec![]),
            }).collect();
            SearchRow {
                position: header.position,
                identity: None,
                iid: header.iid.0, system_from: header.system_from.0, valid_from: header.valid_time.lower().0,
                valid_to: header.valid_time.upper().0, op: header.op, values,
            }
        }).collect::<Vec<_>>();
        assert_eq!(result, expected);
    }

    #[test]
    fn indexing_borrows_only_the_selected_cells() {
        use arrow_array::{StringArray, StructArray};
        let text = rtdb_columnar::to_field("body", &LogicalType::Scalar(ScalarType::Utf8)).unwrap();
        let uri = rtdb_columnar::to_field("uri", &LogicalType::Scalar(ScalarType::Uri)).unwrap();
        let document = StructArray::new(vec![text, uri].into(), vec![
            Arc::new(StringArray::from(vec!["indexed text"])),
            Arc::new(StringArray::from(vec!["%"])),
        ], None);
        let header = rtdb_value::time::EventHeader { position: None,
            iid: Iid([0; 16]), system_from: Timestamp(10), commit_position: 0, valid_time: Interval::ALL, op: EventOp::Put,
        };
        let memory = MemoryBudget::new(1 << 20);
        let owned = rtdb_format::data::owned_put_batch(Arc::new(document), &[header], None, &memory).unwrap();
        let batch = EventBatch::new(owned.batch().clone()).unwrap();
        assert!(batch.read_event(0).is_err());
        let rows = search_batch(&batch, &["body".into()]).unwrap();
        assert_eq!(rows[0].values, [Some(vec!["indexed".into(), "text".into()])]);
    }

}
