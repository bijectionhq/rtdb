use rtdb_fold_persisted::meta::FoldMetaView;
use rtdb_store::ObservedRead;
use rtdb_store::ObjectRead;
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    io::{BufWriter, Cursor},
    ops::Range,
    sync::Arc,
};

use arrow_buffer::Buffer;
use rtdb_columnar::{EntityIdRef, OwnedBatch};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::{Retirement, data::EventBatch, ipc::PageDecoder};
use rtdb_columnar::object_keys::TrieKey;
use crate::plugin::ORDERED_KIND;
use rtdb_fold_persisted::inventory::{CatalogTrie, TrieCatalog, TrieState};
use rtdb_fold_persisted::PartitionValue;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_fold_persisted::table_catalog::Decision;
use rtdb_fold_persisted::derived::DerivedPublisher;
use rtdb_fold_persisted::derived::StagedDerived;
use rtdb_fold_persisted::io::read_page;
use rtdb_query::DatabaseSnapshot;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::{ObjectStore, ReadReservation};
use rtdb_unit_store::cache::BufferPool;
use rtdb_unit_store::artefact_io::{ArtefactStager, staged_reader_sha256};
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, time::EventHeader, id::{Iid, TableRef}, position::PhysicalObjectVersion, timestamp::Timestamp},
    rtdb_budget::kernel::ObjectName,
};
use rtdb_value::error::AnomalyKind;
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use super::{
    CacheSynchronization, Definition, DefinitionSet, Exclusive, Memo, OrderedIndexRuntime, checkpoint, definitions, format_error,
    pack::{self, Chain, PackPages, PackSpan},
    projection::{Changes, EventOrder, RevisionRoots},
    tree::{AddressRef, Root, Tree},
};

/// One database's ordered-index maintenance: each step advances or rebuilds an index in force at a partition's root,
/// and publishes what it wrote as a pack through the writer.
pub struct OrderedIndexMaintenance {
    database: String,
    store: Arc<dyn ObjectStore>,
    storage: Arc<BufferPool>,
    memory: Arc<MemoryBudget>,
    stager: &'static dyn ArtefactStager,
    runtime: OrderedIndexRuntime,
}

impl OrderedIndexMaintenance {
    /// Maintenance publishing through `store`, which seals each pack under its publication's keyring, and reading
    /// sources and packs through `storage`.
    pub fn new(
        database: String,
        store: Arc<dyn ObjectStore>,
        storage: Arc<BufferPool>,
        memory: Arc<MemoryBudget>,
        stager: &'static dyn ArtefactStager,
        runtime: OrderedIndexRuntime,
    ) -> Self {
        Self {
            database,
            store,
            storage,
            memory,
            stager,
            runtime,
        }
    }

    /// Retires the packs of every definition version that has left force at `value`, then advances or rebuilds every
    /// index in force there, publishing each pack through `publisher`.
    pub async fn refresh(
        &self,
        value: &Arc<PartitionValue>,
        publisher: &dyn DerivedPublisher,
        current_time: impl FnOnce() -> Timestamp,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        if cancellation.is_cancelled() {
            return Err(cancelled());
        }
        let read = DatabaseSnapshot::from_read(value.read(value.snapshot())?, Arc::clone(&self.storage), rtdb_query::open_source);
        let snapshot = &read.partitions()[0];
        let now = snapshot
            .tx_basis()
            .map_or_else(current_time, |basis| basis.system_time);
        let definitions = definitions(
            &self.database,
            &read,
            &self.memory,
            now.into(),
            cancellation,
            self.runtime.caches,
        )
        .await?;
        let active: Vec<&Definition> = definitions.as_deref().into_iter()
            .flat_map(DefinitionSet::iter)
            .collect();
        if let Some(basis) = snapshot.tx_basis() {
            self.retire_dropped(value, &active, basis.tx_id.0, publisher).await?;
        }
        for definition in active {
            self.refresh_index(value, snapshot, definition, publisher, cancellation).await?;
        }
        Ok(())
    }

    /// Retires every pack recorded for a definition version at or below `basis` that is not in force: a dropped index,
    /// or one a later version replaced.
    async fn retire_dropped(
        &self, value: &PartitionValue, active: &[&Definition], basis: i64, publisher: &dyn DerivedPublisher,
    ) -> Result<()> {
        let in_force = active.iter()
            .map(|definition| Ok((definition.table.clone(), definition.artefact_id()?, definition.version)))
            .collect::<Result<BTreeSet<_>>>()?;
        let catalog = value.trie_catalog();
        for table in catalog.tables() {
            let mut retired = BTreeSet::new();
            for trie in catalog.iter_tries(table) {
                for (record, object) in trie.derived_files() {
                    let version = record.definition_version();
                    if record.kind() == ORDERED_KIND.as_str() && version <= basis
                        && !in_force.contains(&(table.clone(), record.artefact_id(), version)) {
                        retired.insert(object.name);
                    }
                }
            }
            if retired.is_empty() { continue; }
            let entry = value.table_catalog().require_entry(table)?;
            let base = value.head()?.catalog.at();
            settle(rtdb_fold_persisted::io::retire_derived(publisher, entry, base, retired.into_iter().map(Retirement::File).collect()).await)?;
        }
        Ok(())
    }

    async fn refresh_index(
        &self,
        value: &PartitionValue,
        snapshot: &Snapshot,
        definition: &Definition,
        publisher: &dyn DerivedPublisher,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let catalog = snapshot.trie_catalog();
        let through = source_frontier(snapshot, &definition.table);
        if through < 0 {
            return Ok(());
        }
        if let Some(chain) = pack::chain(catalog, definition, through, erase_mask(snapshot, &definition.table), self.runtime.caches)? {
            let tail: Vec<_> = live_tries(catalog, &definition.table).into_iter()
                .filter(|trie| trie.key.through().0 as i64 > chain.head().through)
                .collect();
            if tail.is_empty() {
                return Ok(());
            }
            match self.advance(value, snapshot, definition, &chain, &tail, publisher, cancellation).await {
                Ok(true) => return Ok(()),
                Err(error) if error.category == AnomalyCategory::Interrupted => return Err(error),
                Ok(false) | Err(_) => (),
            }
        }
        self.rebuild(value, snapshot, definition, through, publisher, cancellation).await
    }

    /// Publishes the next pack after replaying events beyond the checkpoint, including any moved into compacted tries.
    #[expect(clippy::too_many_arguments, reason = "the step's planned root, its index and its inputs")]
    async fn advance(
        &self,
        value: &PartitionValue,
        snapshot: &Snapshot,
        definition: &Definition,
        chain: &Chain,
        tail: &[&CatalogTrie],
        publisher: &dyn DerivedPublisher,
        cancellation: &CancellationToken,
    ) -> Result<bool> {
        let pages = PackPages::over(self.storage.object_store(), Some(chain), self.runtime.caches);
        let head = chain.head();
        let checkpoint = checkpoint::latest(&pages, Some(head), &self.memory).await?
            .ok_or_else(incomplete_source)?;
        let tree = Tree::new(&self.storage, &pages, &self.memory, checkpoint.scope, self.runtime).await?;
        let mut sources = trie_sources(snapshot, &definition.table, tail)?;
        for (trie, source) in tail.iter().zip(&mut sources) {
            if trie.key.level() != 0 && trie.first.is_none_or(|first| first.0 as i64 <= head.through) {
                source.after = Some(head.through);
            }
        }
        let cuts = erase_cuts(&self.storage, &self.memory, &sources, definition.columns.as_slice(), cancellation).await?;
        if cuts.cuts.scope != 0 {
            return Ok(false);
        }
        let mut roots = checkpoint.roots();
        let through = sources.last().map(|source| source.block).ok_or_else(incomplete_source)?;
        let masks = Some(snapshot);
        let rows = if tail.iter().all(|trie| trie.key.level() == 0) {
            replay_flushed(&tree, definition, &sources, cuts, &mut roots, cancellation, masks).await?
        } else {
            replay_merged(&tree, definition, &sources, cuts, through, &mut roots, cancellation, masks).await?
        };
        let source_rows = checkpoint.source_rows.checked_add(rows).ok_or_else(incomplete_source)?;
        let span = PackSpan { after: head.through, through, source_rows, ..head };
        self.publish(value, definition, &tree, span, roots.archived, Vec::new(), publisher, cancellation).await?;
        Ok(true)
    }

    /// Replays every live trie of the table, as one block at `through`, into a new chain, and publishes its first pack
    /// in place of every pack the definition version still records.
    async fn rebuild(
        &self,
        value: &PartitionValue,
        snapshot: &Snapshot,
        definition: &Definition,
        through: i64,
        publisher: &dyn DerivedPublisher,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let catalog = snapshot.trie_catalog();
        let head = value.head()?;
        if let Some(erase) = head.catalog.last_erase(&definition.table)
            && !snapshot.lineage_erasures().hold_erase_at(head.meta.ancestors(), erase.0)
        {
            return Ok(());
        }
        let live = live_tries(catalog, &definition.table);
        if let Err(refusal) = admit_rebuild(&live, &self.memory) {
            rtdb_fold_persisted::derived::refusals::record_ordered_index_rebuild_refused();
            tracing::warn!(metric = rtdb_fold_persisted::derived::refusals::ORDERED_INDEX_REBUILD_REFUSED_TOTAL,
                table = %definition.table.schema_and_table(), index = %definition.name, bytes = refusal.bytes, budget = refusal.budget,
                "Ordered index rebuild refused: its table's live data exceeds the rebuild budget, so the table is read without the index");
            return Ok(());
        }
        let sources = trie_sources(snapshot, &definition.table, &live)?;
        let inputs = erase_cuts(&self.storage, &self.memory, &sources, definition.columns.as_slice(), cancellation).await?;
        let pages = PackPages::over(self.storage.object_store(), None, self.runtime.caches);
        let scope = u64::try_from(through).map_err(format_error)? + 1;
        let tree = Tree::new(&self.storage, &pages, &self.memory, scope, self.runtime).await?;
        let mut roots = RevisionRoots::default();
        let masks = Some(snapshot);
        let rows = replay_merged(&tree, definition, &sources, inputs, through, &mut roots, cancellation, masks).await?;
        let raw = head.catalog.with_successors(Arc::new(rtdb_fold_persisted::pages::NoSuccessors)).tries(&definition.table).await?;
        let id = definition.artefact_id()?;
        let retires = raw.descriptors().iter().flat_map(|file| &file.artefacts)
            .filter(|file| file.metadata.as_ref().is_some_and(|record| pack::names(record, &id, definition.version)))
            .filter_map(|file| file.object.as_ref()?.name.clone()).map(ObjectName::try_from)
            .collect::<Result<BTreeSet<_>>>()?.into_iter().collect();
        let span = PackSpan { scope, after: -1, through, source_rows: rows, erase_mask: erase_mask(snapshot, &definition.table) };
        self.publish(value, definition, &tree, span, roots.archived, retires, publisher, cancellation).await
    }

    /// Stores the pages `tree` wrote, with its checkpoint at `span`, as one pack recorded on the table's newest live
    /// tries, retiring the packs `retires` names in the same publication.
    #[expect(clippy::too_many_arguments, reason = "the pack's planned root, its contents and what it replaces")]
    async fn publish(
        &self,
        value: &PartitionValue,
        definition: &Definition,
        tree: &Tree,
        span: PackSpan,
        archive: Root,
        retires: Vec<ObjectName>,
        publisher: &dyn DerivedPublisher,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let manifest = checkpoint::encode(tree, span, archive, cancellation)?;
        let directory = self.stager.directory("ordered-index-").map_err(format_error)?;
        let path = directory.path().join("ordered-index.pack");
        let output = BufWriter::new(self.stager.create(&path).map_err(format_error)?);
        let length = tree.pages.write_pack(output, &manifest)?;
        let sha256 = {
            let mut input = self.stager.open(&path)
                .map_err(|error| Anomaly::fault("rtdb.format/publication-descriptor", error.to_string()))?;
            staged_reader_sha256(&mut input)?
        };
        let record = pack::record(definition, span, length)?;
        let catalog = value.trie_catalog();
        let anchors = newest_live(catalog, &definition.table);
        if anchors.is_empty() {
            return Ok(());
        }
        let entry = value.table_catalog().require_entry(&definition.table)?;
        let head = value.head()?;
        let base = head.catalog.at();
        let erase = (span.after == -1).then(|| head.catalog.last_erase(&definition.table)).flatten();
        settle(rtdb_fold_persisted::io::publish_derived_run(rtdb_fold_persisted::io::DerivedOutput::Unit(self.store.as_ref()), publisher, &rtdb_fold_persisted::io::TriePublication(catalog.as_ref()), entry, base, &anchors,
            StagedDerived { file: &path, sha256, length, record }, retires, erase).await)
    }
}

/// A rebuild holds every change of its table's live tries at once, so it is refused where their data files together
/// exceed this share of the maintenance memory budget.
const REBUILD_MEMORY_SHARE: u64 = 4;

/// The live data a refused rebuild would have read, and the budget it exceeded.
#[derive(Debug, PartialEq, Eq)]
struct RebuildRefusal {
    bytes: u64,
    budget: u64,
}

fn admit_rebuild(live: &[&CatalogTrie], memory: &MemoryBudget) -> std::result::Result<(), RebuildRefusal> {
    let budget = memory.limit_bytes() as u64 / REBUILD_MEMORY_SHARE;
    let bytes = live.iter().fold(0u64, |total, trie| total.saturating_add(u64::try_from(trie.data_file_size).unwrap_or(u64::MAX)));
    if bytes > budget { Err(RebuildRefusal { bytes, budget }) } else { Ok(()) }
}

/// The outcome of a publication: `InputNotLive` means compaction replaced an anchor after the plan, and
/// `ErasedSincePlan` or `TaintedInput` that an erase overtook it; each leaves the catalog unchanged for the next step
/// to plan again.
fn settle(decision: Result<Decision>) -> Result<()> {
    match decision? {
        Decision::Applied | Decision::AlreadyApplied | Decision::TableRetired | Decision::InputNotLive(_)
            | Decision::ErasedSincePlan(_) | Decision::TaintedInput { .. } => Ok(()),
        refused => Err(format_error(format!("The catalog refused an ordered index pack: {refused:?}"))),
    }
}

fn live_tries<'a>(catalog: &'a TrieCatalog, table: &TableRef) -> Vec<&'a CatalogTrie> {
    let mut live: Vec<_> = catalog.iter_tries(table).filter(|trie| trie.state == TrieState::Live).collect();
    live.sort_by(|left, right| (left.key.through(), &left.key).cmp(&(right.key.through(), &right.key)));
    live
}

/// The live tries at the table's newest source position, which record its packs.
fn newest_live(catalog: &TrieCatalog, table: &TableRef) -> Vec<TrieKey> {
    let live = live_tries(catalog, table);
    let newest = live.last().map(|trie| trie.key.through());
    live.into_iter().filter(|trie| Some(trie.key.through()) == newest).map(|trie| trie.key.clone()).collect()
}

/// The read-time tail of a checkpoint. Compacted tails wait for the maintenance pass to reconcile them.
pub(super) fn tail_after<'a>(catalog: &'a TrieCatalog, table: &TableRef, through: i64) -> Option<Vec<&'a CatalogTrie>> {
    let mut tail = Vec::new();
    for trie in live_tries(catalog, table) {
        if (trie.key.through().0 as i64) <= through {
            continue;
        }
        if trie.key.level() != 0 {
            return None;
        }
        tail.push(trie);
    }
    Some(tail)
}


async fn read_flushed(
    storage: &BufferPool,
    memory: &Arc<MemoryBudget>,
    source: &SourceFile,
    columns: &[String],
    cancellation: &CancellationToken,
    mut visit: impl FnMut(EventBatch, &Arc<MemoryReservation>, &Arc<MemoryReservation>) -> Result<()> + Send,
) -> Result<i64> {
    if cancellation.is_cancelled() {
        return Err(cancelled());
    }
    let store = storage.object_store();
    if store.head_fresh(&source.object).await.map_err(source_read_error)?.size != source.size as u64 {
        return Err(format_error("An ordered index source differs from the adopted file"));
    }
    let input_bytes = memory.reserve(source.size)?;
    let bytes = store.read_object(&source.object, ObjectRead::Fresh).await.map_err(source_read_error)?;
    if bytes.len() != source.size {
        return Err(format_error("An ordered index source file changed length"));
    }
    let layout = rtdb_format::ipc::inspect_file_reserved(&mut Cursor::new(&bytes), |bytes| memory.reserve(bytes))?;
    let _footer = memory.reserve(layout.opening_allocation_bound()?)?;
    let buffer = rtdb_columnar::retain_buffer_with_owner(&arrow_buffer::Buffer::from(bytes), input_bytes);
    let mut input = rtdb_format::ipc::ArrowFile::from_inspected_buffer(buffer, None, layout)?;
    input.project_event_payload(columns);
    let mut rows = 0_i64;
    for page in 0..input.page_count() {
        if cancellation.is_cancelled() {
            return Err(cancelled());
        }
        let page = read_page(&mut input, page, memory)?;
        let batch = EventBatch::new(page.batch().clone())?;
        rows = rows
            .checked_add(i64::try_from(batch.len()).map_err(format_error)?)
            .ok_or_else(incomplete_source)?;
        visit(batch, page.reservation(), &_footer)?;
    }
    Ok(rows)
}

struct ReplayRangeReader<'a> {
    store: &'a dyn ObjectStore,
    source: &'a SourceFile,
    version: PhysicalObjectVersion,
    memory: &'a Arc<MemoryBudget>,
    cancellation: &'a CancellationToken,
}

impl ReplayRangeReader<'_> {
    async fn read(&self, range: Range<u64>) -> Result<Buffer> {
        let length = range.end.checked_sub(range.start)
            .filter(|_| range.end <= self.source.size as u64)
            .and_then(|length| usize::try_from(length).ok())
            .ok_or_else(|| format_error("An ordered source range exceeds its adopted file"))?;
        let key = &self.source.object;
        let allocation = self.store.scan_range_allocation(key, length).map_err(source_read_error)?;
        let retained = self.memory.reserve(allocation.retained_bytes.max(length))?;
        let scratch = (allocation.scratch_bytes > 0).then(|| self.memory.reserve(allocation.scratch_bytes)).transpose()?;
        let reservation = ReadReservation::funded(length, Arc::clone(&retained), scratch);
        let observed = self.cancellation.run_until_cancelled(reservation.retaining_io(self.store.observe_object(key, ObservedRead::Range(range))))
            .await.ok_or_else(cancelled)?.map_err(source_read_error)?;
        if observed.version.as_ref() != Some(&self.version) || observed.value.len() != length {
            return Err(format_error("An ordered source range differs from its observed file"));
        }
        Ok(rtdb_columnar::retain_buffer_with_owner(&Buffer::from(observed.value), retained))
    }
}

async fn read_replay_ranges(
    store: &dyn ObjectStore,
    memory: &Arc<MemoryBudget>,
    source: &SourceFile,
    columns: &[String],
    cancellation: &CancellationToken,
    mut visit: impl FnMut(EventBatch) -> Result<()> + Send,
) -> Result<Option<i64>> {
    let head = cancellation.run_until_cancelled(store.observe_head(&source.object))
        .await.ok_or_else(cancelled)?.map_err(source_read_error)?;
    let size = head.value.size;
    if head.value.key != source.object || size != source.size as u64 {
        return Err(format_error("An ordered index source differs from the adopted file"));
    }
    let Some(version) = head.version else {
        return Ok(None);
    };
    let reader = ReplayRangeReader { store, source, version, memory, cancellation };
    let trailer = size.checked_sub(10).ok_or_else(|| format_error("Arrow file is shorter than its footer"))?;
    let length = {
        let bytes = reader.read(trailer..size).await?;
        arrow_ipc::reader::read_footer_length(bytes.as_slice().try_into().map_err(format_error)?).map_err(format_error)?
    };
    let footer = trailer.checked_sub(length as u64).ok_or_else(|| format_error("Arrow footer exceeds its file"))?;
    let opening = length.checked_add(10).and_then(|length| length.checked_mul(16))
        .and_then(|bytes| bytes.checked_add(65_536)).ok_or_else(|| format_error("Arrow footer allocation overflow"))?;
    let _opening = memory.reserve(opening)?;
    let mut decoder = {
        let bytes = reader.read(footer..trailer).await?;
        PageDecoder::from_footer(bytes.as_slice(), footer, None)?
    };
    if decoder.dictionary_count() != 0 {
        return Ok(None);
    }
    decoder.project_event_payload(columns);
    let mut rows = 0_i64;
    for page in 0..decoder.page_count() {
        let wire = reader.read(decoder.page_range(page)?).await?;
        let charge = memory.reserve(decoder.page_bound(page, wire.as_slice())?)?;
        let page = OwnedBatch::with_reservation(decoder.decode_file_page(page, wire)?, charge)?;
        let batch = EventBatch::new(page.batch().clone())?;
        rows = rows
            .checked_add(i64::try_from(batch.len()).map_err(format_error)?)
            .ok_or_else(incomplete_source)?;
        visit(batch)?;
    }
    Ok(Some(rows))
}

fn source_read_error(error: rtdb_blob::error::Error) -> Anomaly {
    if matches!(error, rtdb_blob::error::Error::MissingObject(_)) {
        return Anomaly::new(AnomalyCategory::NotFound, "rtdb.ordered-index/missing-source", error.to_string());
    }
    error.into()
}

#[derive(Default)]
struct ErasureCuts {
    scope: u64,
    by_key: BTreeMap<Box<[u8]>, EraseCut>,
    by_iid: BTreeMap<Iid, EraseCut>,
}

type EraseCut = ((Timestamp, i128), Arc<MemoryReservation>);

impl ErasureCuts {
    fn record(&mut self, source: &SourceFile, batch: &EventBatch, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> Result<()> {
        batch.visit_erasures(|| {
            if cancellation.is_cancelled() { Err(cancelled()) } else { Ok(()) }
        }, |row, erased| {
            if erased.is_some() {
                let header = batch.header(row)?;
                if !source.includes(header)? { return Ok(()); }
                self.scope = (source.block as u64 + 1).max(self.scope);
                let key = batch.entity_key(row)?.unwrap_or_default();
                let existing = if key.is_empty() {
                    self.by_iid.get_mut(&header.iid)
                } else {
                    EntityIdRef::from_handle_bytes(key)?;
                    self.by_key.get_mut(key)
                };
                let precedence = header.precedence();
                if let Some((cut, _)) = existing {
                    *cut = (*cut).max(precedence);
                } else {
                    let cut = (precedence, memory.reserve(key.len().saturating_add(128))?);
                    if key.is_empty() {
                        self.by_iid.insert(header.iid, cut);
                    } else {
                        self.by_key.insert(Box::from(key), cut);
                    }
                }
            }
            Ok(())
        })
    }

    fn retains(&self, header: EventHeader, address: AddressRef<'_>) -> bool {
        let cut = if address.key.is_empty() {
            self.by_iid.get(&address.iid)
        } else {
            self.by_key.get(address.key)
        };
        cut.is_none_or(|(precedence, _)| header.precedence() >= *precedence)
    }
}

struct ReplayInputs {
    cuts: ErasureCuts,
    decoded: Option<Vec<RetainedSource>>,
}

struct RetainedSource {
    pages: Vec<(EventBatch, Arc<MemoryReservation>)>,
    _opening: Option<Arc<MemoryReservation>>,
}

async fn erase_cuts(
    storage: &BufferPool,
    memory: &Arc<MemoryBudget>,
    sources: &[SourceFile],
    retained_columns: &[String],
    cancellation: &CancellationToken,
) -> Result<ReplayInputs> {
    let mut inputs = ReplayInputs { cuts: ErasureCuts::default(), decoded: Some(Vec::new()) };
    let budget = (memory.available_bytes() / 8).min(32 << 20);
    let mut retained = 0usize;
    for source in sources {
        let mut pages = Vec::new();
        let mut footer = None;
        retained = retained.saturating_add(source.size);
        if retained > budget {
            inputs.decoded = None;
        }
        // A retained page will also supply the later ordered-key replay.
        let columns = if inputs.decoded.is_some() { retained_columns } else { &[] };
        if source.after.is_some() && retained > budget && storage.object_store().supports_scan_ranges(&source.object) {
            let store = storage.object_store().as_ref();
            if read_replay_ranges(store, memory, source, columns, cancellation,
                |batch| inputs.cuts.record(source, &batch, memory, cancellation)).await?.is_some()
            {
                continue;
            }
        }
        let mut visit = |batch, page: &Arc<MemoryReservation>, opening: &Arc<MemoryReservation>| {
            inputs.cuts.record(source, &batch, memory, cancellation)?;
            if inputs.decoded.is_some() {
                retained = retained.saturating_add(page.bytes());
                if footer.is_none() {
                    retained = retained.saturating_add(opening.bytes());
                    footer = Some(Arc::clone(opening));
                }
                if retained <= budget {
                    pages.push((batch, Arc::clone(page)));
                } else {
                    inputs.decoded = None;
                    pages.clear();
                    footer = None;
                }
            }
            Ok(())
        };
        read_flushed(storage, memory, source, columns, cancellation, &mut visit).await?;
        if let Some(decoded) = &mut inputs.decoded {
            decoded.push(RetainedSource { pages, _opening: footer });
        }
    }
    Ok(inputs)
}

#[expect(clippy::too_many_arguments, reason = "the batch, its replay filter, and the changes it contributes to")]
fn project_source(
    tree: &Tree,
    definition: &Definition,
    source: &SourceFile,
    batch: &EventBatch,
    changes: &mut Changes,
    cuts: Option<&ErasureCuts>,
    masks: Option<&Snapshot>,
    cancellation: &CancellationToken,
) -> Result<i64> {
    let mut rows = 0i64;
    changes.add_batch(batch, 0, &definition.columns, &tree.memory, cancellation, |header, address| {
        if !source.includes(header)? { return Ok(false); }
        rows = rows.checked_add(1).ok_or_else(incomplete_source)?;
        Ok(cuts.is_none_or(|cuts| cuts.retains(header, address))
            && (header.op == rtdb_value::time::EventOp::Erase
                || masks.is_none_or(|masks| !masks.lineage_erasures().hides(&definition.table, header.iid, header.system_from, header.ordinal(), header.valid_time))))
    })?;
    Ok(rows)
}

async fn read_source_changes(
    tree: &Tree,
    definition: &Definition,
    source: &SourceFile,
    changes: &mut Changes,
    cuts: Option<&ErasureCuts>,
    masks: Option<&Snapshot>,
    cancellation: &CancellationToken,
) -> Result<i64> {
    let columns = definition.columns.as_slice();
    let mut rows = 0i64;
    let mut visit = |batch: EventBatch| {
        let count = project_source(tree, definition, source, &batch, changes, cuts, masks, cancellation)?;
        rows = rows.checked_add(count).ok_or_else(incomplete_source)?;
        Ok(())
    };
    let store = tree.storage.object_store().as_ref();
    if cuts.is_some() && store.supports_scan_ranges(&source.object)
        && read_replay_ranges(store, &tree.memory, source, columns, cancellation, &mut visit).await?.is_some()
    {
        return Ok(rows);
    }
    read_flushed(&tree.storage, &tree.memory, source, columns, cancellation, |batch, _, _| visit(batch)).await?;
    Ok(rows)
}

async fn flushed_changes(
    tree: &Tree,
    definition: &Definition,
    source: &SourceFile,
    cancellation: &CancellationToken,
    cuts: Option<&ErasureCuts>,
    masks: Option<&Snapshot>,
) -> Result<(i64, Changes)> {
    let store = tree.storage.object_store().as_ref();
    if cuts.is_some() && store.supports_scan_ranges(&source.object) {
        let mut changes = Changes::default();
        let mut rows = 0i64;
        match read_replay_ranges(store, &tree.memory, source, &definition.columns, cancellation, |batch| {
            let count = project_source(tree, definition, source, &batch, &mut changes, cuts, masks, cancellation)?;
            rows = rows.checked_add(count).ok_or_else(incomplete_source)?;
            Ok(())
        }).await {
            Ok(Some(_)) => return Ok((rows, changes)),
            Ok(None) => (),
            Err(error) if error.is(AnomalyKind::ResourceExhausted) => (),
            Err(error) => return Err(error),
        }
    }
    let mut changes = Changes::default();
    let mut rows = 0i64;
    read_flushed(&tree.storage, &tree.memory, source, &definition.columns, cancellation, |batch, _, _| {
        let count = project_source(tree, definition, source, &batch, &mut changes, cuts, masks, cancellation)?;
        rows = rows.checked_add(count).ok_or_else(incomplete_source)?;
        Ok(())
    }).await?;
    Ok((rows, changes))
}

async fn replay_flushed(
    tree: &Tree,
    definition: &Definition,
    sources: &[SourceFile],
    inputs: ReplayInputs,
    roots: &mut RevisionRoots,
    cancellation: &CancellationToken,
    masks: Option<&Snapshot>,
) -> Result<i64> {
    let mut rows = 0_i64;
    let ReplayInputs { cuts, decoded } = inputs;
    let mut decoded = decoded.map(Vec::into_iter);
    for source in sources {
        let (count, changes) = if let Some(decoded) = &mut decoded {
            let held = decoded.next().ok_or_else(incomplete_source)?;
            let mut changes = Changes::default();
            let mut count = 0i64;
            for (batch, _page) in held.pages {
                let projected = project_source(tree, definition, source, &batch, &mut changes, Some(&cuts), masks, cancellation)?;
                count = count.checked_add(projected).ok_or_else(incomplete_source)?;
            }
            (count, changes)
        } else {
            flushed_changes(tree, definition, source, cancellation, Some(&cuts), masks).await?
        };
        rows = rows.checked_add(count).ok_or_else(incomplete_source)?;
        apply_block(tree, source.block, roots, changes, cancellation).await?;
    }
    Ok(rows)
}

/// Replays files whose revisions can interleave as one block.
#[expect(clippy::too_many_arguments, reason = "the replay sources, current roots, and their captured masks")]
async fn replay_merged(
    tree: &Tree,
    definition: &Definition,
    sources: &[SourceFile],
    inputs: ReplayInputs,
    through: i64,
    roots: &mut RevisionRoots,
    cancellation: &CancellationToken,
    masks: Option<&Snapshot>,
) -> Result<i64> {
    let ReplayInputs { cuts, decoded } = inputs;
    let mut changes = Changes::default();
    let mut rows = 0_i64;
    let mut decoded = decoded.map(Vec::into_iter);
    for source in sources {
        let count = if let Some(decoded) = &mut decoded {
            let held = decoded.next().ok_or_else(incomplete_source)?;
            let mut count = 0i64;
            for (batch, _page) in held.pages {
                let projected = project_source(tree, definition, source, &batch, &mut changes, Some(&cuts), masks, cancellation)?;
                count = count.checked_add(projected).ok_or_else(incomplete_source)?;
            }
            count
        } else {
            read_source_changes(tree, definition, source, &mut changes, Some(&cuts), masks, cancellation).await?
        };
        rows = rows.checked_add(count).ok_or_else(incomplete_source)?;
    }
    apply_block(tree, through, roots, changes, cancellation).await?;
    Ok(rows)
}

async fn apply_block(tree: &Tree, block: i64, roots: &mut RevisionRoots, changes: Changes, cancellation: &CancellationToken) -> Result<()> {
    roots.apply(tree, changes, EventOrder::NewestFirst, cancellation).await?;
    // A rebuild and incremental replay must write identical addresses for the same block.
    roots.archived = checkpoint::store_roots(tree, block, roots, cancellation).await?;
    roots.clear_changes();
    Ok(())
}

const MAX_TAIL_FILES: usize = 8;

type TailKey = (Definition, usize, Option<i64>);
type TailEntry = Arc<Memo<(i64, Arc<Changes>)>>;

struct TailCache(Exclusive<BTreeMap<TailKey, TailEntry>>);

async fn tail_changes(
    tree: &Tree, definition: &Definition, snapshot: &Snapshot, source: Option<&SourceFile>,
    cancellation: &CancellationToken,
) -> Result<(i64, Arc<Changes>)> {
    let load = || async {
        if let Some(source) = source {
            let (rows, changes) = flushed_changes(tree, definition, source, cancellation, None, Some(snapshot)).await?;
            return Ok((rows, Arc::new(changes)));
        }
        let mut changes = Changes::default();
        for segment in snapshot.segments(&definition.table).iter().rev() {
            for (batch, skip) in segment.batches_from(0) {
                changes.add_batch(batch.view(), skip, &definition.columns, &tree.memory, cancellation,
                    |header, _| Ok(header.op == rtdb_value::time::EventOp::Erase
                        || !snapshot.lineage_erasures().hides(&definition.table, header.iid, header.system_from, header.ordinal(), header.valid_time)))?;
            }
        }
        Ok((0, Arc::new(changes)))
    };
    if cancellation.is_cancelled() { return Err(cancelled()); }
    let Some(budget) = tree.memory.snapshot_budget() else { return load().await; };
    let caches = tree.runtime.caches;
    let cache = snapshot.memo(|| TailCache(Exclusive::new(caches, BTreeMap::new())));
    let key = (definition.clone(), Arc::as_ptr(budget) as usize, source.map(|source| source.block));
    let entry = cache.0.with(|entries| {
        if !entries.contains_key(&key) && entries.len() >= MAX_TAIL_FILES + 1 {
            entries.pop_first();
        }
        Arc::clone(entries.entry(key).or_insert_with(|| Arc::new(Memo::new(caches))))
    });
    let result = cancellation.run_until_cancelled(entry.get_or_try_init(load())).await.ok_or_else(cancelled)??;
    let (rows, changes) = result.as_ref();
    if budget.available_bytes() < budget.limit_bytes() / 2 || changes.is_empty() {
        cache.0.with(|entries| entries.retain(|_, cached| !Arc::ptr_eq(cached, &entry)));
    }
    Ok((*rows, Arc::clone(changes)))
}

/// The pages of `definition`'s newest complete chain in `snapshot`, read from `storage`, and the checkpoint it reached.
pub(super) async fn open_index(
    storage: &Arc<BufferPool>,
    snapshot: &Snapshot,
    definition: &Definition,
    memory: &Arc<MemoryBudget>,
    caches: &dyn CacheSynchronization,
) -> Result<(Arc<PackPages>, Option<checkpoint::Checkpoint>)> {
    let through = source_frontier(snapshot, &definition.table);
    let chain = pack::chain(snapshot.trie_catalog(), definition, through, erase_mask(snapshot, &definition.table), caches)?;
    let pages = PackPages::over(storage.object_store(), chain.as_ref(), caches);
    let checkpoint = checkpoint::latest(&pages, chain.as_ref().map(Chain::head), memory).await?;
    Ok((pages, checkpoint))
}

pub(super) async fn read_root(
    tree: &Tree,
    definition: &Definition,
    snapshot: &Snapshot,
    checkpoint: Option<checkpoint::Checkpoint>,
    system_at: Timestamp,
    cancellation: &CancellationToken,
) -> Result<Option<Root>> {
    let through = match snapshot.tx_basis() {
        Some(head) if head.system_time <= system_at =>
            super::tree::IndexRevision { time: head.system_time, transaction: head.tx_id.0 },
        _ => super::tree::IndexRevision::through_time(system_at),
    };
    let Some(root) =
        read_flushed_root(tree, definition, snapshot, checkpoint, through, cancellation).await?
    else {
        return Ok(None);
    };
    let (_, live) = tail_changes(tree, definition, snapshot, None, cancellation).await?;
    live.read(tree, root, through, EventOrder::OldestFirst, cancellation)
        .await
        .map(Some)
}

/// The root at `revision` over the checkpoint and the level-0 tries after it, or `None` where compaction has written a
/// trie the checkpoint does not cover or the tail is longer than a read replays.
async fn read_flushed_root(
    tree: &Tree,
    definition: &Definition,
    snapshot: &Snapshot,
    checkpoint: Option<checkpoint::Checkpoint>,
    revision: super::tree::IndexRevision,
    cancellation: &CancellationToken,
) -> Result<Option<Root>> {
    let after = checkpoint.as_ref().map_or(-1, |checkpoint| checkpoint.through);
    let Some(tail) = tail_after(snapshot.trie_catalog(), &definition.table, after) else {
        return Ok(None);
    };
    if tail.len() > MAX_TAIL_FILES {
        return Ok(None);
    }
    let mut root = match checkpoint {
        Some(checkpoint) => checkpoint
            .roots()
            .at(tree, revision)
            .await?
            .and_then(|(_, root)| root),
        None => None,
    };
    for source in trie_sources(snapshot, &definition.table, &tail)? {
        let (_, changes) =
            tail_changes(tree, definition, snapshot, Some(&source), cancellation).await?;
        root = changes
            .read(tree, root, revision, EventOrder::NewestFirst, cancellation)
            .await?;
    }
    Ok(Some(root))
}

pub(super) fn source_rows(snapshot: &Snapshot, table: &TableRef) -> i64 {
    snapshot
        .table_catalog()
        .metadata(table)
        .map_or(0, |metadata| metadata.row_count)
}

fn incomplete_source() -> Anomaly {
    format_error("Ordered index inputs do not cover the captured table rows")
}

/// The newest source position a live trie of `table` holds, or `-1` before its first.
pub(super) fn source_frontier(snapshot: &Snapshot, table: &TableRef) -> i64 {
    live_tries(snapshot.trie_catalog(), table).last().map_or(-1, |trie| trie.key.through().0 as i64)
}

fn erase_mask(snapshot: &Snapshot, table: &TableRef) -> [u8; 32] {
    let mut hash = Sha256::new();
    for (iid, mark) in snapshot.lineage_erasures().table(table).into_iter().flat_map(|masks| masks.marks()) {
        hash.update(iid.0);
        hash.update(mark.time.0.to_le_bytes());
        hash.update(mark.ordinal.to_le_bytes());
    }
    hash.finalize().into()
}

struct SourceFile {
    block: i64,
    object: ObjectKey,
    size: usize,
    rows: Option<i64>,
    after: Option<i64>,
    fork_cap: Option<Timestamp>,
}

impl SourceFile {
    fn includes(&self, header: EventHeader) -> Result<bool> {
        if header.op != rtdb_value::time::EventOp::Erase && self.fork_cap.is_some_and(|cap| header.system_from > cap) {
            return Ok(false);
        }
        match self.after {
            None => Ok(true),
            Some(after) => Ok(header.position.ok_or_else(incomplete_source)?.transaction.0 > after),
        }
    }
}

/// The data files of `tries` of `table`, read through the page view an erase patched them under.
fn trie_sources(snapshot: &Snapshot, table: &TableRef, tries: &[&CatalogTrie]) -> Result<Vec<SourceFile>> {
    let storage = snapshot
        .table_entry(table)
        .ok_or_else(|| format_error("An index source table has no recorded storage identity"))?;
    tries.iter().map(|trie| {
        Ok(SourceFile {
            block: trie.key.through().0 as i64,
            object: trie.data_key(&storage.slug)?,
            size: usize::try_from(trie.data_file_size).map_err(format_error)?,
            rows: trie.metadata.as_ref().and_then(|metadata| metadata.row_count),
            after: None,
            fork_cap: trie.fork_cap,
        })
    }).collect()
}

pub(super) fn cancelled() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Interrupted,
        "rtdb.ordered-index/cancelled",
        "Ordered index work was cancelled",
    )
}


#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use super::*;
    use rtdb_store::{ObjectRead, ObservedRead};
    use rtdb_unit_store::ReservedReads;
    use rtdb_format::data::{StoredEvent, StoredOperation, build_event_batch};
    use rtdb_value::time::Interval;

    #[test]
    fn a_rebuild_over_more_live_data_than_its_budget_is_refused_and_counted() -> Result<()> {
        let trie = |through: u64, size: i64| CatalogTrie::notification(TrieKey::l0(rtdb_value::coord::Version(through)).unwrap(), size, None);
        let (small, large) = (trie(1, 100)?, trie(2, 1 << 20)?);
        let memory = MemoryBudget::new(1 << 12);
        assert_eq!(admit_rebuild(&[&small], &memory), Ok(()));
        assert_eq!(admit_rebuild(&[&small, &large], &memory), Err(RebuildRefusal { bytes: 100 + (1 << 20), budget: 1 << 10 }));
        Ok(())
    }

    #[test]
    fn erasure_cuts_share_complete_keys_and_keep_keyless_iids_separate() -> Result<()> {
        let key = b"\0order";
        let plain = StoredEvent {
            iid: Iid([4; 16]),
            operation: StoredOperation::Erase,
            system_from: Timestamp(20),
            commit_position: 0,
            entity_key: None,
            valid_time: Interval::ALL,
            origin: None,
            position: None,
            recency: None,
        };
        let keyed = StoredEvent {
            system_from: Timestamp(10),
            commit_position: 1,
            entity_key: Some(Arc::from(&key[..])),
            ..plain.clone()
        };
        let duplicate = StoredEvent {
            iid: Iid([5; 16]),
            commit_position: 2,
            ..keyed.clone()
        };
        let memory = MemoryBudget::new(256 + key.len());
        let cancellation = CancellationToken::new();
        let mut cuts = ErasureCuts::default();
        let mut record = |block, events: &[StoredEvent]| {
            let batch = EventBatch::new(build_event_batch(events, None, None)?)?;
            let source = SourceFile { block, object: ObjectKey::new("test/ordered-cuts")?, size: 0, rows: None, after: None, fork_cap: None };
            cuts.record(&source, &batch, &memory, &cancellation)
        };
        record(4, std::slice::from_ref(&plain))?;
        record(5, &[keyed.clone(), duplicate.clone(), keyed.clone()])?;

        let retains = |header: EventHeader, key: &[u8]| {
            cuts.retains(header, AddressRef { iid: header.iid, key })
        };
        assert!(!retains(keyed.header(), key));
        assert!(retains(duplicate.header(), key));
        assert!(retains(keyed.header(), b"\0other"));
        assert!(retains(plain.header(), &[]));
        assert!(!retains(keyed.header(), &[]));
        assert!(retains(duplicate.header(), &[]));
        assert_eq!(cuts.scope, 6);
        assert_eq!(memory.used_bytes(), 256 + key.len());
        drop(cuts);
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn replay_projects_keys_and_keeps_the_original_event_headers() -> Result<()> {
        use rtdb_format::data::{StoredEvent, StoredOperation, build_event_batch};
        use rtdb_value::{logical::{LogicalType, ScalarType}, ordered::StructFields, value::Value};

        let memory = MemoryBudget::new(32 << 20);
        let storage = BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock);
        let event = StoredEvent {
            iid: Iid([7; 16]), system_from: Timestamp(124), commit_position: 0, entity_key: None,
            valid_time: Interval::ALL, origin: None, position: None, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("key".to_owned(), Value::I64(7)), ("payload".to_owned(), Value::Utf8("wide".repeat(512))),
            ])),
        };
        let fields = StructFields::from([
            ("key".to_owned(), LogicalType::Scalar(ScalarType::I64)),
            ("payload".to_owned(), LogicalType::Scalar(ScalarType::Utf8)),
        ]);
        let batch = build_event_batch(std::slice::from_ref(&event), Some(fields), None)?;
        let bytes = rtdb_format::ipc::write_file(batch.schema_ref(), std::slice::from_ref(&batch))?;
        let source = SourceFile { block: 4, object: ObjectKey::new("test/order-index/projected")?, size: bytes.len(), rows: Some(1), after: None, fork_cap: None };
        storage.object_store().put(&source.object, bytes.into()).await?;

        let read = read_flushed(&storage, &memory, &source, &["key".to_owned()], &CancellationToken::new(), |batch, _, _| {
            let put = batch.put_document()?.expect("original put");
            assert!(put.column_by_name("key").is_some());
            assert!(put.column_by_name("payload").is_none());
            assert_eq!(batch.header(0)?, event.header());
            Ok(())
        }).await?;
        assert_eq!(read, 1);
        Ok(())
    }

    #[tokio::test]
    async fn erase_discovery_retains_the_decoded_pages_for_small_replays() -> Result<()> {
        let memory = MemoryBudget::new(32 << 20);
        let storage = BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock);
        let event = StoredEvent { iid: Iid([4; 16]), operation: StoredOperation::Erase,
            system_from: Timestamp(123), commit_position: 0, entity_key: None, valid_time: Interval::ALL,
            origin: None, position: None, recency: None };
        let batch = build_event_batch(std::slice::from_ref(&event), None, None)?;
        let bytes = rtdb_format::ipc::write_file(batch.schema_ref(), &[batch.clone()])?;
        let object = ObjectKey::new("test/order-index/input")?;
        let source = SourceFile { block: 4, object, size: bytes.len(), rows: Some(1), after: None, fork_cap: None };
        storage.object_store().put(&source.object, bytes.into()).await?;
        let inputs = erase_cuts(&storage, &memory, &[source], &[], &CancellationToken::new()).await?;
        assert_eq!(inputs.cuts.scope, 5);
        assert_eq!(inputs.cuts.by_iid[&event.iid].0, event.header().precedence());
        let decoded = inputs.decoded.as_ref().expect("the selected replay fits the retention budget");
        assert_eq!(decoded[0].pages[0].0.arrow(), &batch);
        assert!(memory.used_bytes() > 128);
        drop(inputs);
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    struct ReplayStore {
        inner: rtdb_testkit::memory_store::MemoryStore,
        source: ObjectKey,
        ranges: std::sync::atomic::AtomicBool,
        reads: parking_lot::Mutex<Vec<Option<Range<u64>>>>,
        changed_at: Option<u64>,
    }

    #[async_trait::async_trait]
    impl rtdb_store::ObjectStore for ReplayStore {

        async fn head(&self, key: &ObjectKey) -> rtdb_blob::error::Result<rtdb_store::StoredObject> {
            self.inner.head(key).await
        }

        async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> rtdb_blob::error::Result<bytes::Bytes> {
            match read {
                ObjectRead::Whole | ObjectRead::Sealed(_) | ObjectRead::Fresh => {
                    if key == &self.source {
                        self.reads.lock().push(None);
                    }
                    self.inner.read_object(key, ObjectRead::Whole).await
                }
                ObjectRead::Expecting(sha256) => rtdb_store::read_expecting(self, key, sha256).await,
                ObjectRead::FreshExact(length) => rtdb_store::read_fresh_exact(self, key, length).await,
                ObjectRead::Range(range) => {
                    if key == &self.source {
                        self.reads.lock().push(Some(range.clone()));
                    }
                    Ok(bytes::Bytes::copy_from_slice(&self.inner.read_object(key, ObjectRead::Range(range)).await?))
                }
            }
        }

        async fn observe_head(&self, key: &ObjectKey) -> rtdb_blob::error::Result<rtdb_store::ObjectObservation<rtdb_store::StoredObject>> {
            Ok(rtdb_store::ObjectObservation { value: self.head(key).await?, version: Some(replay_version(key, "original")) })
        }

        async fn observe_object(&self, key: &ObjectKey, read: ObservedRead) -> rtdb_blob::error::Result<rtdb_store::ObjectObservation<bytes::Bytes>> {
            let ObservedRead::Range(range) = read else { return rtdb_store::unobserved(self, key, read).await };
            let version = if self.changed_at == Some(range.start) { "replacement" } else { "original" };
            Ok(rtdb_store::ObjectObservation { value: self.read_object(key, ObjectRead::Range(range)).await?, version: Some(replay_version(key, version)) })
        }

        async fn get_tagged(&self, key: &ObjectKey) -> rtdb_blob::error::Result<Option<(bytes::Bytes, rtdb_store::Tag)>> {
            self.inner.get_tagged(key).await
        }
        async fn put_if(&self, key: &ObjectKey, bytes: bytes::Bytes, precondition: rtdb_store::Condition) -> rtdb_blob::error::Result<rtdb_store::PutOutcome> {
            self.inner.put_if(key, bytes, precondition).await
        }

        async fn put_file(&self, key: &ObjectKey, source: &std::path::Path) -> rtdb_blob::error::Result<()> {
            self.inner.put_file(key, source).await
        }

        async fn list(&self, prefix: Option<&ObjectKey>) -> rtdb_blob::error::Result<Vec<rtdb_store::StoredObject>> {
            self.inner.list(prefix).await
        }

        async fn delete(&self, key: &ObjectKey) -> rtdb_blob::error::Result<()> {
            self.inner.delete(key).await
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for ReplayStore {
        async fn put_unit(&self, name: &rtdb_unit_store::unit_name::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, bytes: bytes::Bytes) -> rtdb_blob::error::Result<rtdb_unit_store::StoredUnit> {
            let stored = rtdb_unit_store::StoredUnit { sha256: rtdb_store::sha256(&bytes), length: bytes.len() as u64, sealed: None };
            self.put(name.key(), bytes).await?;
            Ok(stored)
        }
        async fn put_unit_file(&self, name: &rtdb_unit_store::unit_name::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, source: &std::path::Path) -> rtdb_blob::error::Result<rtdb_unit_store::StoredUnit> {
            let path = source.to_path_buf();
            let (sha256, length) = tokio::task::spawn_blocking(move || rtdb_store::file_sha256(&path))
                .await
                .map_err(|error| rtdb_blob::error::Error::Task(error.to_string()))??;
            self.put_file(name.key(), source).await?;
            Ok(rtdb_unit_store::StoredUnit { sha256, length, sealed: None })
        }
    }

    impl ReservedReads for ReplayStore {
        fn supports_scan_ranges(&self, _: &ObjectKey) -> bool {
            self.ranges.load(std::sync::atomic::Ordering::Relaxed)
        }
    }

    fn replay_version(key: &ObjectKey, version: &str) -> PhysicalObjectVersion {
        PhysicalObjectVersion {
            namespace: rtdb_value::position::S3ObjectNamespace { bucket: "test".into(), endpoint: None, region: None },
            key: key.to_string(), version: version.into(),
        }
    }

    #[tokio::test]
    async fn declined_retention_replays_exact_page_ranges_with_the_same_erasure_cut() -> Result<()> {
        use crate::{key::AtomRef, tree::{Address, IndexRevision, Link}};
        use rtdb_format::ipc::ArrowFile;
        use rtdb_value::{logical::{LogicalType, ScalarType}, ordered::StructFields, value::Value};
        use std::sync::atomic::{AtomicBool, Ordering};

        let put = |key| StoredOperation::Put(StructFields::from([
            ("key".to_owned(), Value::I64(key)), ("payload".to_owned(), Value::Utf8("wide".repeat(512))),
        ]));
        let erased = StoredEvent {
            iid: Iid([7; 16]), operation: StoredOperation::Erase, system_from: Timestamp(124),
            commit_position: 3, entity_key: None, valid_time: Interval::ALL, origin: None, position: None, recency: None,
        };
        let old = StoredEvent { operation: put(99), commit_position: 1, system_from: Timestamp(123), ..erased.clone() };
        let earlier = StoredEvent { operation: put(98), commit_position: 2, ..erased.clone() };
        let winner = StoredEvent { operation: put(7), commit_position: 4, ..erased.clone() };
        let fields = StructFields::from([
            ("key".to_owned(), LogicalType::Scalar(ScalarType::I64)),
            ("payload".to_owned(), LogicalType::Scalar(ScalarType::Utf8)),
        ]);
        let pages = [
            build_event_batch(&[earlier, old], Some(fields.clone()), None)?,
            build_event_batch(&[winner.clone(), erased], Some(fields), None)?,
        ];
        let bytes = rtdb_format::ipc::write_file(pages[0].schema_ref(), &pages)?;
        let source = SourceFile { block: 4, object: ObjectKey::new("test/order-index/source")?, size: bytes.len(), rows: Some(4), after: None, fork_cap: None };
        let input = ArrowFile::from_buffer(Buffer::from(bytes.clone()), None)?;
        let size = source.size as u64;
        let trailer = size - 10;
        let footer = trailer - arrow_ipc::reader::read_footer_length(bytes[trailer as usize..].try_into().unwrap()).unwrap() as u64;
        let expected_ranges = vec![Some(trailer..size), Some(footer..trailer), Some(input.page_range(0)?), Some(input.page_range(1)?)];

        let store = Arc::new(ReplayStore {
            inner: rtdb_testkit::memory_store::MemoryStore::default(), source: source.object.clone(),
            ranges: AtomicBool::new(true), reads: parking_lot::Mutex::new(Vec::new()), changed_at: None,
        });
        store.put(&source.object, bytes.into()).await?;
        let storage = Arc::new(BufferPool::new(store.clone(), 1 << 20, &rtdb_testkit::TestHostClock));
        let memory = MemoryBudget::new(32 << 20);
        let cancellation = CancellationToken::new();
        let definition = Definition { name: "ordered".into(), table: TableRef::new("public", "orders"), columns: vec!["key".into()], version: 0 };
        let sources = [source];
        let mut root_digests = Vec::new();
        for ranged in [true, false] {
            store.ranges.store(ranged, Ordering::Relaxed);
            let other_work = memory.reserve(memory.limit_bytes() - (512 << 10))?;
            let inputs = erase_cuts(&storage, &memory, &sources, &definition.columns, &cancellation).await?;
            assert!(inputs.decoded.is_none());
            drop(other_work);
            assert_eq!(std::mem::take(&mut *store.reads.lock()), vec![None]);

            let tree = Tree::new(&storage, &PackPages::empty(), &memory, inputs.cuts.scope, crate::effects::test::RUNTIME).await?;
            let mut roots = RevisionRoots::default();
            assert_eq!(replay_flushed(&tree, &definition, &sources, inputs, &mut roots, &cancellation, None).await?, 4);
            let reads = std::mem::take(&mut *store.reads.lock());
            if ranged {
                assert_eq!(reads, expected_ranges);
            } else {
                assert_eq!(reads, vec![None]);
            }

            assert!(roots.at(&tree, IndexRevision::through_time(Timestamp(123))).await?.is_none());
            let (_, root) = roots.at(&tree, IndexRevision::MAX).await?.expect("the reinsert is visible");
            let spans = tree.spans(&root, &Address::new(winner.iid, bytes::Bytes::new())).await?;
            assert_eq!(spans.len(), 1);
            assert_eq!(spans[0].tuple.view().cell(0), AtomRef::Integer(7));
            let Some(Link::Stored(pointer)) = roots.archived else { panic!("expected stored revisions"); };
            root_digests.push(pointer.digest.clone());
        }
        assert_eq!(root_digests[0], root_digests[1]);
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn unversioned_replay_uses_the_complete_file_reader() -> Result<()> {
        let store = rtdb_testkit::memory_store::MemoryStore::default();
        let source = SourceFile {
            block: 4, object: ObjectKey::new("test/order-index/unversioned")?, size: 1, rows: None, after: None, fork_cap: None,
        };
        store.put(&source.object, bytes::Bytes::from_static(&[0])).await?;
        let memory = MemoryBudget::new(1 << 20);
        let observed = read_replay_ranges(&store, &memory, &source, &[],
            &CancellationToken::new(), |_| panic!("unversioned range published a row")).await?;
        assert!(observed.is_none());
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn a_range_from_another_observed_version_refuses_replay_without_a_whole_read() -> Result<()> {
        let event = StoredEvent {
            iid: Iid([4; 16]), operation: StoredOperation::Erase, system_from: Timestamp(123),
            commit_position: 0, entity_key: None, valid_time: Interval::ALL, origin: None, position: None, recency: None,
        };
        let batch = build_event_batch(&[event], None, None)?;
        let pages = [batch.clone(), batch];
        let bytes = rtdb_format::ipc::write_file(pages[0].schema_ref(), &pages)?;
        let input = rtdb_format::ipc::ArrowFile::from_buffer(Buffer::from(bytes.clone()), None)?;
        let source = SourceFile { block: 4, object: ObjectKey::new("test/order-index/version")?, size: bytes.len(), rows: Some(2), after: None, fork_cap: None };
        let store = Arc::new(ReplayStore {
            inner: rtdb_testkit::memory_store::MemoryStore::default(), source: source.object.clone(),
            ranges: std::sync::atomic::AtomicBool::new(true), reads: parking_lot::Mutex::new(Vec::new()),
            changed_at: Some(input.page_range(1)?.start),
        });
        store.put(&source.object, bytes.into()).await?;
        let storage = Arc::new(BufferPool::new(store.clone(), 1 << 20, &rtdb_testkit::TestHostClock));
        let memory = MemoryBudget::new(32 << 20);
        let cancellation = CancellationToken::new();
        let definition = Definition { name: "ordered".into(), table: TableRef::new("public", "orders"), columns: vec!["key".into()], version: 0 };
        let tree = Tree::new(&storage, &PackPages::empty(), &memory, 5, crate::effects::test::RUNTIME).await?;
        let cuts = ErasureCuts::default();
        let result = flushed_changes(&tree, &definition, &source, &cancellation, Some(&cuts), None).await;
        let error = result.err().expect("the replacement range must be refused");
        assert_eq!(error.message.as_deref(), Some("An ordered source range differs from its observed file"));
        assert_eq!(store.reads.lock().len(), 4);
        assert!(store.reads.lock().iter().all(Option::is_some));
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }
}
