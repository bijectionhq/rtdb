//! Prepare immutable level-zero files and publication records from a frozen prefix.

mod errors;

use rtdb_unit_store::{allocation::{FileNames, ObjectAllocator}, unit_store::UnitStore};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Included, Unbounded};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{StreamExt, stream::FuturesOrdered};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::{metadata::MetadataBuilder, page_directory::{PageDirectory, PageFileWriter}};
use rtdb_format::row_times::{Extremes, RowTimes};
use rtdb_catalog::{PublishRecord, SegmentUnits, account::Written, proto::publication, recorded_rows};
use rtdb_format_keys::table_keys::TrieKey;
use rtdb_fold_persisted::catalog::BoundedCatalog;
use rtdb_fold_persisted::durable_roots::publication::{InStore, Output};
use rtdb_fold_persisted::live::{BlockPages, FrozenLive, LiveBatch, LiveTable};
use rtdb_fold_persisted::live::coverage::{Extent, Group, decide, unfiled};
use rtdb_index::section::{HeadSection, Section, SectionKey};
use rtdb_scratch::{ScratchRegion, ScratchWriter};
use rtdb_fold_core::temporal::time_map::batches_table;
use rtdb_fold_core::temporal::table_class::{TableClass, table_class};
use rtdb_format::trie::{Cut, Leaf, MemoryHashTrie, PageLimit, StoredNode, Summary, TrieConfig, cut_pages, summarize_derived};
use {
    rtdb_storage_encoding::{id::StatsSeed, coord::{DatabaseId, Version}},
    rtdb_value::error::{Anomaly, Result},
    rtdb_storage_encoding::{id::TableRef, value::Value},
};
use tokio_util::sync::CancellationToken;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_step;

/// The most table files that a cut prepares at a time.
const PREPARED_AT_ONCE: usize = 2;

/// When the live index is cut: at `bytes` of live rows, or once its oldest batch is `max_age` old.
/// Park and fork cut regardless of either.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlushPolicy {
    pub bytes: u64,
    pub max_age: Duration,
}

impl FlushPolicy {
    /// Half the unpublished budget, so that admission keeps accepting while one cut is in flight.
    pub fn for_budget(unpublished_bytes: u64, max_age: Duration) -> Self {
        Self {
            bytes: cut_step::cut_bytes(unpublished_bytes),
            max_age,
        }
    }

    pub fn due(&self, live_bytes: u64, oldest: Option<Duration>) -> bool {
        cut_step::is_due(live_bytes, self.bytes, oldest.is_some_and(|age| age >= self.max_age))
            || (live_bytes > 0 && rtdb_buggify::buggify!("writer.flush.tiny_threshold", 80_000))
    }
}

/// Where each `Publish` of a flush cut writes its objects. Every publication has its own keyring, so a sealing
/// implementation hands out a store sealing under a fresh one per call, and keeps it to record the publication's object
/// names before its `Publish` is appended.
pub trait PublicationStores: Send + Sync {
    /// The store the publication of `table`'s file writes through. Called once per table the cut publishes.
    fn publication(&self, table: &TableRef) -> Arc<UnitStore>;
}

impl<F: Fn(&TableRef) -> Arc<UnitStore> + Send + Sync> PublicationStores for F {
    fn publication(&self, table: &TableRef) -> Arc<UnitStore> {
        self(table)
    }
}

/// Writes one level-0 file per frozen table, holding that table's rows of `(flushed, hi]`, each through the store
/// `stores` gives its publication, and returns the `Publish` record each table's file is published by, with the objects
/// put for it.
///
/// `through` is the log position of the record that applied `frozen.hi()`: every tail ends there.
/// Each file's meta blooms hash under `seed`, the database's lineage's.
/// `catalog`'s registry holds every frozen table's oid, which its publication names it by.
/// [`decide`] names the tables: the batch times first, then each table with a frozen row its files do not reach.
/// The frozen rows of a table are in no file yet, since a row leaves the live index with its table's file. A batch time stays
/// live until its whole group landed, so the times that a file of an unfinished group holds are left out here ([`unfiled`]).
/// A table is published only from the evidence that its file holds every frozen row, because the log ends below its tail.
pub async fn flush_cut(
    database: DatabaseId,
    frozen: &FrozenLive,
    through: Version,
    catalog: &BoundedCatalog,
    stores: &dyn PublicationStores,
    memory: &Arc<MemoryBudget>,
    seed: StatsSeed,
) -> Result<Vec<(PublishRecord, InStore)>> {
    require_position(frozen, through)?;
    let batch_table = batches_table();
    let tables = frozen_tables(frozen)?;
    let (group, times_flushed) = owed_group(database, frozen, through, catalog, &batch_table, &tables)?;
    let batch_rows = group.times.then(|| batch_time_rows(frozen, times_flushed, memory)).transpose()?;
    let mut grouped = Vec::with_capacity(group.tables.len() + usize::from(group.times));
    if let Some(rows) = &batch_rows {
        grouped.push((&batch_table, rows));
    }
    for index in group.tables {
        grouped.push(*tables.get(index)
            .ok_or_else(|| invalid("The flush group names a table outside the frozen data"))?);
    }
    let flush = Flush { database, frozen, through, memory, seed };
    flush.files(grouped, catalog, stores).await
}

/// Whether a planted fault has the files in preparation finish before the next one begins.
fn serial_fault(pending: usize) -> bool {
    pending > 0 && rtdb_buggify::buggify!("writer.flush.serial_table_upload", 250_000)
}

/// Waits for the first file in preparation, where there is one, and takes its record.
async fn settle_first<T, F: Future<Output = Result<T>>>(pending: &mut FuturesOrdered<F>, publications: &mut Vec<T>) -> Result<()> {
    if let Some(record) = pending.next().await {
        publications.push(record?);
    }
    Ok(())
}

/// Waits for every file that is still in preparation, and takes their records in order.
async fn settle_rest<T, F: Future<Output = Result<T>>>(mut pending: FuturesOrdered<F>, mut publications: Vec<T>) -> Result<Vec<T>> {
    while let Some(record) = pending.next().await { publications.push(record?); }
    Ok(publications)
}

/// Refuses a frozen transaction that `through` is not the log position of.
fn require_position(frozen: &FrozenLive, through: Version) -> Result<()> {
    if !cut_step::at_cut(frozen.hi().version().map(|at| at.0), through.0) {
        return Err(invalid(
            "The frozen transaction is at a different log position",
        ));
    }
    Ok(())
}

/// The frozen tables that hold a row, in the order of their names.
fn frozen_tables(frozen: &FrozenLive) -> Result<Vec<(&TableRef, &LiveTable)>> {
    let mut tables = BTreeMap::new();
    for (name, table) in frozen.tables() {
        let local = table_class(name) == TableClass::StreamLocal;
        match cut_step::source(table.row_count(), local, (name, table.as_ref())) {
            cut_step::Source::Empty => {}
            cut_step::Source::Keyed((name, live)) => { tables.insert(name, live); }
            cut_step::Source::Reserved => return Err(invalid("The frozen data contains the reserved batch-time table")),
        }
    }
    Ok(tables.into_iter().collect())
}

/// Seek to the coverage boundary, leaving equality at that boundary to the same decision as replay.
fn unfiled_batches(frozen: &FrozenLive, flushed: Option<u64>) -> impl Iterator<Item = (&u64, &LiveBatch)> {
    let start = flushed.map_or(Unbounded, Included);
    frozen.batches().range((start, Unbounded)).skip_while(move |&(&at, _)| !unfiled(at, flushed))
}

/// Refuses a cut that comes before what the files of one of its tables already hold.
fn require_unflushed<'e>(mut extents: impl Iterator<Item = &'e Extent>, through: Version) -> Result<()> {
    if extents.any(|extent| cut_step::precedes(extent.oldest.is_some(), extent.flushed, through.0)) {
        return Err(invalid("The frozen cut precedes a table's flushed position"));
    }
    Ok(())
}

/// The files that the cut owes, and the position that the files of the batch times reach.
fn owed_group(
    database: DatabaseId, frozen: &FrozenLive, through: Version, catalog: &BoundedCatalog,
    batch_table: &TableRef, tables: &[(&TableRef, &LiveTable)],
) -> Result<(Group, Option<u64>)> {
    let extent = |table: &TableRef, oldest: Option<u64>| Extent {
        oldest,
        flushed: catalog.flushed(table).map(|flushed| flushed.0),
    };
    let times = extent(batch_table, frozen.batches().keys().next().copied());
    let frozen_from = Some(frozen.oldest().unwrap_or_default().0);
    let extents = tables.iter().map(|&(table, _)| extent(table, frozen_from)).collect::<Vec<_>>();
    require_unflushed(extents.iter().chain([&times]), through)?;
    let owed = unfiled_batches(frozen, times.flushed).next().map(|(&at, _)| at);
    Ok((decide(database, extent(batch_table, owed), &extents, through.0).group, times.flushed))
}

/// Where a cut writes the file of one table, and what its publication names the table by.
struct Place {
    flushed: Version,
    table_oid: u32,
    store: Arc<UnitStore>,
    names: ObjectAllocator,
    reserved: FileNames,
}

impl Place {
    /// Reserves the names of the table's file under a producer that no other output of the cut has.
    fn of(
        table: &TableRef, catalog: &BoundedCatalog, stores: &dyn PublicationStores, producers: &mut BTreeSet<uuid::Uuid>,
    ) -> Result<Self> {
        let flushed = catalog.flushed(table).unwrap_or_default();
        let table_oid = catalog.table_catalog().require_entry(table)?.oid;
        let store = stores.publication(table);
        let names = store.object_allocator()?;
        if !producers.insert(names.database_id()) {
            return Err(invalid("Two flush outputs received the same producer namespace"));
        }
        let reserved = names.reserve_file()?;
        Ok(Self { flushed, table_oid, store, names, reserved })
    }
}

/// What every file of one cut is written from.
struct Flush<'a> {
    database: DatabaseId,
    frozen: &'a FrozenLive,
    through: Version,
    memory: &'a Arc<MemoryBudget>,
    seed: StatsSeed,
}

impl Flush<'_> {
    /// Keeps at most two files in preparation. Ordered collection preserves the batch-time prefix and catalog order even when a
    /// later object store finishes first.
    async fn files(
        &self, tables: Vec<(&TableRef, &LiveTable)>, catalog: &BoundedCatalog, stores: &dyn PublicationStores,
    ) -> Result<Vec<(PublishRecord, InStore)>> {
        let mut producers = BTreeSet::new();
        let mut pending = FuturesOrdered::new();
        let mut publications = Vec::new();
        for (table, live) in tables {
            let place = Place::of(table, catalog, stores, &mut producers)?;
            // Reserve the next file before polling the first, even on the serial fault path.
            if serial_fault(pending.len()) { settle_first(&mut pending, &mut publications).await?; }
            pending.push_back(self.file(table, live, place));
            if cut_step::is_full(pending.len(), PREPARED_AT_ONCE) { settle_first(&mut pending, &mut publications).await?; }
        }
        settle_rest(pending, publications).await
    }

    /// Writes the file of one table with its index sections, and plans the record that publishes it.
    async fn file(&self, table: &TableRef, live: &LiveTable, place: Place) -> Result<(PublishRecord, InStore)> {
        let Self { database, through, .. } = *self;
        let Place { flushed, table_oid, store, names, reserved } = place;
        let mut objects = InStore::default();
        let (mut file, written) = write_l0(live, Vec::new(), through, &store, self.memory, self.seed, reserved, &mut objects).await?;
        // The table's index sections, frozen with its rows, are written beside its file and sealed with it (wave 46 I1).
        file.sections = put_sections(self.frozen.sections(table), HeadSection::encode, &store, &names, &mut objects).await?;
        let (rows, recorded) = (u64::from(live.row_count()), recorded_rows(std::slice::from_ref(&file)));
        let kept = Written::of_flush(database, (flushed, through), rows, written)
            .and_then(|kept| kept.recorded(recorded, store.claims_for().map(Into::into)))
            .ok_or_else(|| invalid(format!(
                "A flush of {rows} rows for {database:?} writes {written}, and its file records {recorded:?} for {:?}", store.claims_for(),
            )))?;
        // Planned at the catalog position of the cut's own record, which at one stream is the version `through`.
        let record = PublishRecord::flush(kept, table_oid, rtdb_storage_encoding::coord::Lsn(through.0), file)?;
        Ok((record, objects))
    }
}

/// The stream-local `rtdb$batches` rows of this stream's own frozen batches that no file of that table holds, keyed by each
/// batch's version. Its files reach `flushed`.
fn batch_time_rows(frozen: &FrozenLive, flushed: Option<u64>, memory: &Arc<MemoryBudget>) -> Result<LiveTable> {
    const CHUNK_ROWS: usize = 128;
    const CHUNK_BYTES: usize = 1 << 20;
    let mut live = LiveTable::new(batches_table(), TrieConfig::default());
    let mut chunk = Vec::with_capacity(CHUNK_ROWS);
    let mut bytes = 0usize;
    let overflow = || invalid("Batch labels exceed addressable memory");
    for (&at, batch) in unfiled_batches(frozen, flushed) {
        let size = batch.labels.iter().try_fold(1024_usize, |total, label| {
            cut_step::with_label(total, label.len(), std::mem::size_of::<Value>())
        }).ok_or_else(overflow)?;
        if !chunk.is_empty() && (chunk.len() == CHUNK_ROWS || bytes.saturating_add(size) > CHUNK_BYTES) {
            let _labels = memory.reserve_owned(bytes)?;
            live = live.append_batch_times(&chunk, memory)?;
            chunk.clear();
            bytes = 0;
        }
        bytes = bytes.checked_add(size).ok_or_else(overflow)?;
        chunk.push((at, batch));
    }
    if !chunk.is_empty() {
        let _labels = memory.reserve_owned(bytes)?;
        live = live.append_batch_times(&chunk, memory)?;
    }
    Ok(live)
}

/// `part` is the trie partition every row of `live` falls in: empty but for a shard flushing placed rows. `objects` gains
/// the name of each object put. Answers the file and the rows its pages were written with.
#[expect(clippy::too_many_arguments, reason = "the file's inputs and the evidence of its puts")]
pub async fn write_l0(
    live: &LiveTable,
    part: Vec<u8>,
    through: Version,
    store: &Arc<UnitStore>,
    memory: &Arc<MemoryBudget>,
    seed: StatsSeed,
    reserved: FileNames,
    objects: &mut InStore,
) -> Result<(publication::File, u64)> {
    let cancellation = CancellationToken::new();
    let trie = TrieKey::l0_in(part, through)?;
    // The file is staged sealed: a flush that a crash interrupts leaves no row on the local disk.
    let scratch = ScratchRegion::new(store.keys().entropy().as_ref(), store.scratch_parent(), u64::MAX).map_err(io_error)?;
    let mut writer = None;
    let mut metadata = MetadataBuilder::new(false, false, seed);
    let mut units = SegmentUnits::for_table(live.table());
    let is_receipts = *live.table() == rtdb_fold_core::temporal::time_map::receipts_table();
    let mut earliest_retry_horizon: Option<rtdb_value::timestamp::Timestamp> = None;
    let mut retained = Vec::new();
    let mut written = 0u64;
    let (mut pages_written, mut unread) = (0usize, Vec::new());
    let pages = live.block_pages(memory)?;
    let mut write = |page: &arrow_array::RecordBatch| {
        let damaged = units.observe_page(page, memory)?;
        if is_receipts {
            observe_receipt_horizons(page, &mut earliest_retry_horizon)?;
        }
        note_unread(&mut unread, pages_written, page, damaged)?;
        pages_written += 1;
        write_file_page(&mut writer, &scratch, memory, page)?;
        written += page.num_rows() as u64;
        Ok(())
    };
    let covered = write_nodes(live.trie(), &pages, memory, &mut write, &mut metadata, &mut retained, &cancellation).await?
        .ok_or_else(|| invalid("A nonempty live table produced no summary"))?;
    let (writer, directory) = writer
        .ok_or_else(|| invalid("A nonempty live table produced no pages"))?
        .finish()?;
    let file = writer.finish().map_err(io_error)?;
    if file.len() != directory.file_size() { return Err(invalid("The staged file differs from its page directory")); }
    let data = objects.put(store, reserved.data, Output::Arrow(&file)).await?;
    tell_unread(live.table(), reserved.data, &unread)?;

    let pages = StoredPages { trie, data, directory, metadata, units, covered, earliest_retry_horizon };
    Ok((pages.describe(store, memory, reserved, objects).await?, written))
}

/// The stored pages of one file, and what was gathered of their rows.
struct StoredPages {
    trie: TrieKey,
    data: publication::PhysicalObject,
    directory: PageDirectory,
    metadata: MetadataBuilder,
    units: SegmentUnits,
    covered: Summary,
    earliest_retry_horizon: Option<rtdb_value::timestamp::Timestamp>,
}

impl StoredPages {
    /// Stores the metadata and the unit set beside the pages, and names all three.
    async fn describe(
        self, store: &Arc<UnitStore>, memory: &Arc<MemoryBudget>, reserved: FileNames, objects: &mut InStore,
    ) -> Result<publication::File> {
        let Self { trie, data, directory, metadata, units, covered, earliest_retry_horizon } = self;
        let _serialization = memory.reserve(metadata_serialization_bound(&metadata, &directory)?)?;
        metadata.require_placed(trie.part())?;
        let iids = metadata.iid_prefixes();
        let (metadata_file, mut summary) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?;
        let (bytes, run_index) = metadata_file.write_run_index(&directory, Vec::new(), memory)?;
        let metadata = objects.put(store, reserved.metadata, Output::Fixed(Bytes::from(bytes))).await?;

        summary.record_format(rtdb_format_keys::DataFormat::ArrowIpc);
        summary.temporal_metadata = Some(rtdb_format::catalog_time::coarsened(row_times(&covered), rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS));
        let evidence = units.finish()?;
        let unit_set = objects.put_unit_set(store, reserved.unit_set, &evidence.set).await?;
        let summary = publication::Summary {
            metadata: Some(summary),
            may_hold_erase: Some(covered.may_hold_erase()),
            positions: positions(&covered),
            earliest_retry_horizon: earliest_retry_horizon.map(|time| time.0),
            ..Default::default()
        };
        Ok(publication::File {
            data: Some(data),
            metadata: Some(metadata),
            unit_count: unit_set.as_ref().map(|_| evidence.set.len() as u64),
            unit_set,
            trie_key: Some(trie.to_string()),
            summary: Some(summary.with_iid_prefixes(iids)),
            run_index: Some(run_index.into()),
            unit_filter: Some(evidence.filter),
            ..Default::default()
        })
    }
}

/// Notes the id of each damaged row of the page at `at`.
fn note_unread(unread: &mut Vec<(usize, rtdb_storage_encoding::id::Iid)>, at: usize, page: &arrow_array::RecordBatch, damaged: Vec<usize>) -> Result<()> {
    for row in damaged { unread.push((at, rtdb_format::batch::EventBatch::new(page.clone())?.iid(row)?)); }
    Ok(())
}

/// Tells an operator of the rows of a flushed file whose units cannot be read. Each is given with its page.
fn tell_unread(table: &TableRef, data: rtdb_storage_encoding::object::PhysicalObjectName, unread: &[(usize, rtdb_storage_encoding::id::Iid)]) -> Result<()> {
    if let Some((page, iid)) = unread.first() {
        // The row is stored as it is. A flush that refused it would stop every table of the database, and each erase with it.
        tracing::error!(target: "rtdb::incident", %table, file = %rtdb_storage_encoding::object::published_object_key(data.history_name())?,
            columns = ?rtdb_domain::typed_tables::unit_columns(table), page, %iid, rows = unread.len(), code = rtdb_catalog::errors::INVALID_ROW.name,
            "A flushed file holds rows whose units cannot be read, this one first. Erase each by its id. Until then an erase by unit that searches the file stays open");
    }
    Ok(())
}

/// The first and the last of each time of the rows that `covered` sums up.
fn row_times(covered: &Summary) -> RowTimes {
    let extremes = |(first, last): (rtdb_value::timestamp::Timestamp, rtdb_value::timestamp::Timestamp)| Extremes { least: Some(first.0), most: Some(last.0) };
    RowTimes {
        valid_from: extremes(covered.valid_from_range()),
        valid_to: extremes(covered.valid_to_range()),
        system_from: extremes(covered.system_from_range()),
    }
}

/// The first and the last position of the rows that `covered` sums up, where they have one.
fn positions(covered: &Summary) -> Option<publication::PositionRange> {
    covered.position_range().map(|(first, last)| publication::PositionRange { first: Some(first.0), last: Some(last.0) })
}

fn observe_receipt_horizons(
    page: &arrow_array::RecordBatch,
    earliest: &mut Option<rtdb_value::timestamp::Timestamp>,
) -> Result<()> {
    use rtdb_format::batch::EventBatch;

    let events = EventBatch::new(page.clone())?;
    *earliest = receipt::observe(*earliest, events.len(), |row| {
        rtdb_fold_persisted::live::receipt_horizon(&events.borrow_event(row)?)
    })?;
    Ok(())
}

/// Writes each index section beside the file it is published with (wave 46 I1, `dev/architecture/index.md`): one opaque
/// object each, named under the cut's fresh names and recorded in the file's descriptor under its projection identity
/// and table generation. A section with no entry is written too: the file then provably holds none of the index's.
pub async fn write_sections(
    sections: Vec<(SectionKey, Section)>, store: &Arc<UnitStore>, names: &ObjectAllocator,
    objects: &mut InStore,
) -> Result<Vec<publication::IndexSection>> {
    put_sections(sections.into_iter(), |section| section.encode(), store, names, objects).await
}

/// Allocate and seal one section at a time, whether a cut borrows a head or a fork owns a rebuilt run.
async fn put_sections<K: std::borrow::Borrow<SectionKey>, S>(
    sections: impl Iterator<Item = (K, S)>, encode: impl Fn(S) -> Vec<u8>, store: &Arc<UnitStore>,
    names: &ObjectAllocator, objects: &mut InStore,
) -> Result<Vec<publication::IndexSection>> {
    let mut written = Vec::with_capacity(sections.size_hint().0);
    for (key, section) in sections {
        let object = objects.put(store, names.allocate()?, Output::Fixed(Bytes::from(encode(section)))).await?;
        let key = key.borrow();
        written.push(publication::IndexSection {
            identity: Some(key.identity.to_vec()), generation: Some(key.generation), object: Some(object),
        });
    }
    Ok(written)
}

/// A node that is written: its place in the metadata, and the summary of the rows below it.
type WrittenNode = (usize, Option<Summary>);

/// Writes a branch above those of `written` that `children` names.
fn write_branch(metadata: &mut MetadataBuilder, children: [Option<usize>; 4], written: &[WrittenNode]) -> Result<WrittenNode> {
    let mut offsets = [None; 4];
    let mut covered = None;
    for (offset, child) in offsets.iter_mut().zip(children) {
        let Some(place) = child else { continue };
        let &(index, summary) = written.get(place)
            .ok_or_else(|| invalid("A trie branch is stored before one of its children"))?;
        *offset = Some(index);
        covered = summarize_derived(covered.into_iter().chain(summary));
    }
    Ok((metadata.write_iid_branch(offsets)?, covered))
}

/// Where the pages of `leaf` are cut. Its rows are weighed under a reservation of their own.
fn leaf_cuts(leaf: &Leaf, rows: &[u32], pages: &BlockPages<'_>, memory: &Arc<MemoryBudget>) -> Result<Vec<Cut>> {
    let Some(budget) = cut_step::leaf_budget(rows.len()) else { return Ok(vec![Cut::Page(0, 0)]) };
    let limit = PageLimit::of_rows(pages.live_table().trie().config().page_limit());
    let _scratch = memory.reserve(budget)?;
    let (ids, bytes) = pages.weighed(rows)?;
    cut_pages(&ids, &bytes, limit, leaf.path().len()).ok_or_else(|| invalid("A leaf's rows are not in the order of their ids"))
}

/// Writes the rows of `leaf` as one page, or where they are too large for one, as several with the tree above them.
async fn write_leaf(
    leaf: &Leaf,
    pages: &BlockPages<'_>,
    memory: &Arc<MemoryBudget>,
    write: &mut (impl FnMut(&arrow_array::RecordBatch) -> Result<()> + Send),
    metadata: &mut MetadataBuilder,
    retained: &mut Vec<Arc<MemoryReservation>>,
) -> Result<WrittenNode> {
    let rows = leaf.sorted_rows(pages.live_table())?;
    let cuts = leaf_cuts(leaf, &rows, pages, memory)?;
    let mut written = Vec::with_capacity(cuts.len());
    for cut in cuts {
        let entry = match cut {
            Cut::Branch(children) => write_branch(metadata, children, &written)?,
            Cut::Page(from, to) => {
                let batch = pages.copy(rows.get(from..to).ok_or_else(|| invalid("A page is cut outside its leaf"))?)?;
                write(batch.as_record_batch())?;
                let (index, charge, summary) = metadata.write_leaf_with_summary_reserved(batch.as_record_batch(), memory)?;
                retained.push(charge);
                tokio::task::yield_now().await;
                (index, summary)
            }
        };
        written.push(entry);
    }
    written.pop().ok_or_else(|| invalid("A stored leaf has no page"))
}

/// Writes the pages of each leaf and the tree above them. Gives the summary of all rows.
async fn write_nodes(
    trie: &MemoryHashTrie,
    pages: &BlockPages<'_>,
    memory: &Arc<MemoryBudget>,
    write: &mut (impl FnMut(&arrow_array::RecordBatch) -> Result<()> + Send),
    metadata: &mut MetadataBuilder,
    retained: &mut Vec<Arc<MemoryReservation>>,
    cancellation: &CancellationToken,
) -> Result<Option<Summary>> {
    let mut written: Vec<WrittenNode> = Vec::new();
    for node in trie.stored_order() {
        check_cancelled(cancellation)?;
        let entry = match node {
            StoredNode::Branch(children) => write_branch(metadata, children, &written)?,
            StoredNode::Leaf(leaf) => write_leaf(leaf, pages, memory, write, metadata, retained).await?,
        };
        written.push(entry);
    }
    Ok(written.pop().and_then(|(_, covered)| covered))
}

fn write_file_page(
    writer: &mut Option<PageFileWriter<ScratchWriter>>,
    scratch: &Arc<ScratchRegion>,
    memory: &Arc<MemoryBudget>,
    page: &arrow_array::RecordBatch,
) -> Result<()> {
    let writer = match writer {
        Some(writer) => writer,
        None => writer.insert(PageFileWriter::new(
            scratch.create().map_err(io_error)?,
            page.schema_ref().as_ref(),
            memory,
        )?),
    };
    writer.write(page)
}

fn metadata_serialization_bound(
    metadata: &MetadataBuilder,
    directory: &PageDirectory,
) -> Result<usize> {
    cut_step::both_bytes(metadata.serialization_bound()?, directory.serialization_bound()?)
        .ok_or_else(|| invalid("Primary metadata allocation exceeds addressable memory"))
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::INVALID_FLUSH, message)
}
fn io_error(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(errors::FLUSH_IO, error.to_string())
}
fn cancelled() -> Anomaly {
    Anomaly::from_code(errors::INGESTION_INTERRUPTED, "Replication operation was cancelled")
}
fn check_cancelled(cancellation: &CancellationToken) -> Result<()> {
    if cancellation.is_cancelled() {
        Err(cancelled())
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rtdb_fold_core::temporal::time_map::{BATCH_LABELS, BATCH_POS, BATCH_T, batch_iid};
    use rtdb_format::event::StoredOperation;
    use rtdb_storage_encoding::position::TxId;
    use {rtdb_storage_encoding::ordered::StructFields, rtdb_value::time::Interval};
    use rtdb_store::ObjectRead;
    use rtdb_unit_contract::unit_name::UnitName;
    use rtdb_unit_contract::key::ObjectKey;
    use rtdb_storage_encoding::object::{ObjectName, ObjectRef, PhysicalObjectName, published_object_key};
    use super::*;

    /// The store key a published name resolves to, which is where its producer wrote it.
    fn object_key(name: ObjectName) -> Result<ObjectKey> {
        Ok(ObjectKey::new(published_object_key(name)?)?)
    }

    #[test]
    fn a_sealed_flush_has_the_canonical_file_and_its_exact_directory() {
        use arrow_array::{ArrayRef, Int64Array, RecordBatch};

        let store = rtdb_unit_store::memory::writer_for(uuid::Uuid::from_bytes([1; 16]));
        let scratch = ScratchRegion::new(store.keys().entropy().as_ref(), store.scratch_parent(), u64::MAX).unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let values = Int64Array::from_iter_values(0..20_000);
        let batch = RecordBatch::try_from_iter([("v", Arc::new(values) as ArrayRef)]).unwrap();
        let pages = [batch.slice(8, 3), batch.clone(), batch.slice(15, 103)];
        let expected = rtdb_ipc::write_file(&batch.schema(), &pages, &memory).unwrap();
        let mut writer = None;
        for page in &pages { write_file_page(&mut writer, &scratch, &memory, page).unwrap(); }
        let (writer, directory) = writer.unwrap().finish().unwrap();
        let file = writer.finish().unwrap();
        assert_eq!(file.read_all().unwrap(), expected);
        let reread = PageDirectory::capture(&mut file.open().unwrap(), &memory).unwrap();
        let (mut recorded, mut captured) = (Vec::new(), Vec::new());
        directory.encode_into(&mut recorded).unwrap();
        reread.encode_into(&mut captured).unwrap();
        assert_eq!(recorded, captured);
    }

    #[test]
    fn a_cut_requires_its_exact_version_and_synthesizes_only_its_own_stream_rows() {
        use cut_step::Source;
        assert!(!cut_step::at_cut(None, 0));
        assert!(cut_step::at_cut(Some(0), 0));
        assert!(!cut_step::at_cut(Some(1), 2));
        assert!(!cut_step::at_cut(Some(2), 1));
        assert!(matches!(cut_step::source(0, true, 7), Source::Empty));
        assert!(matches!(cut_step::source(1, true, 7), Source::Reserved));
        assert!(matches!(cut_step::source(1, false, 7), Source::Keyed(7)));
        assert_eq!(cut_step::leaf_budget(0), None);
        assert_eq!(cut_step::leaf_budget(1), Some(1088));
        assert_eq!(cut_step::leaf_budget(usize::MAX), Some(usize::MAX));
    }

    #[test]
    fn a_cut_is_due_at_the_byte_threshold_or_the_age_limit() {
        let policy = FlushPolicy::for_budget(1_000, Duration::from_secs(60));
        assert_eq!(policy.bytes, 500);
        assert!(!policy.due(499, Some(Duration::from_secs(59))));
        assert!(policy.due(500, None));
        assert!(policy.due(0, Some(Duration::from_secs(60))));
        assert!(!policy.due(0, None));
    }

    #[tokio::test]
    async fn a_cut_seals_every_head_in_order_including_empty_sections() {
        use rtdb_index::{projection::VersionId, section::{Sign, SignedEntry}};

        let key = |id| SectionKey { table: TableRef::new("app", "rows"), identity: [id; 32], generation: 7 };
        let entry = SignedEntry {
            key: b"first".to_vec(), payload: vec![42; 48], sign: Sign::Plus, at: 3, time: 9,
            version: VersionId { iid: [1; 16], system_from: 9, version: 3, ordinal: 1 }, summary: Default::default(),
        };
        let heads = [(key(1), HeadSection::default()), (key(2), HeadSection::default().applied(&[entry]))];
        let store = rtdb_unit_store::memory::writer_for(uuid::Uuid::from_bytes([1; 16]));
        let names = store.object_allocator().unwrap();
        let mut objects = InStore::default();
        let sections = put_sections(heads.iter().map(|(k, h)| (k, h)), HeadSection::encode, &store, &names, &mut objects).await.unwrap();
        assert_eq!(sections.len(), heads.len());
        let mut stored = Vec::new();
        for (section, (key, head)) in sections.iter().zip(&heads) {
            assert_eq!(section.identity.as_deref(), Some(key.identity.as_slice()));
            assert_eq!(section.generation, Some(key.generation));
            let object = section.object.as_ref().unwrap();
            let name: ObjectName = object.name.clone().unwrap().try_into().unwrap();
            let unit = UnitName::new(object_key(name).unwrap()).unwrap();
            let (bytes, digest) = store.read_for_recovery(&unit).await.unwrap();
            assert_eq!(object.sha256.as_deref(), Some(digest.as_slice()));
            assert_eq!(bytes.as_ref(), head.section().encode().as_slice());
            stored.push(name);
        }
        assert!(objects.are(stored.into_iter()));
    }

    #[test]
    fn batch_times_keep_positions_and_timestamps_across_a_full_chunk() -> Result<()> {
        use rtdb_fold_persisted::live::{LiveIndex, StagedWrite};
        use rtdb_storage_encoding::position::TransactionKey;
        use rtdb_value::timestamp::Timestamp;

        let mut live = LiveIndex::new(None, TrieConfig::default());
        let mut previous = None;
        for at in 1..=129 {
            let tx = TransactionKey { tx_id: TxId(at), system_time: Timestamp(10 * at) };
            live = live.apply(&StagedWrite::new(tx, previous, BTreeMap::new())?)?;
            previous = Some(tx);
        }
        let frozen = live.freeze(previous.unwrap())?;
        let times = batch_time_rows(&frozen, None, &MemoryBudget::new(8 << 20))?;
        assert_eq!(times.batches().map(|batch| batch.len()).collect::<Vec<_>>(), [128, 1]);
        for row in 0..129 {
            let header = times.header(row)?;
            assert_eq!(header.iid, batch_iid(u64::from(row) + 1));
            assert_eq!(header.system_from, Timestamp(10 * (i64::from(row) + 1)));
        }
        Ok(())
    }

    #[tokio::test]
    async fn recovery_flush_publishes_batch_times_even_without_user_rows() {
        use rtdb_catalog::CatalogEvent;
        use rtdb_fold_persisted::sections::{CatalogPublish, FlushCut, RootCovered, RootPublish};
        use rtdb_storage_encoding::{coord::Lsn, schema::Schema};
        use rtdb_fold_persisted::catalog::PageCache;
        use rtdb_fold_persisted::live::{LiveIndex, StagedWrite};
        use rtdb_catalog::TableCatalog;
        use {rtdb_storage_encoding::position::TransactionKey, rtdb_value::timestamp::Timestamp, rtdb_storage_encoding::coord::SpaceId};

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer_for(uuid::Uuid::from_bytes([1; 16]));
        let catalog = BoundedCatalog::empty(
            SpaceId([3; 32]),
            TableCatalog::default().with_system_tables().unwrap(),
            store.clone(),
            rtdb_keys::memory::object_name_key(),
            PageCache::new(MemoryBudget::new(1 << 20)),
        );
        let memory = MemoryBudget::new(1 << 22);
        let first = TransactionKey {
            tx_id: TxId(1),
            system_time: Timestamp(40),
        };
        let last = TransactionKey {
            tx_id: TxId(3),
            system_time: Timestamp(42),
        };
        let first_write = StagedWrite::new(first, None, BTreeMap::new())
            .unwrap()
            .with_labels(vec![b"red".to_vec()]);
        let last_write = StagedWrite::new(last, Some(first), BTreeMap::new())
            .unwrap()
            .with_labels(vec![b"blue".to_vec(), b"red".to_vec()]);
        let frozen = LiveIndex::new(None, TrieConfig::default())
            .apply(&first_write)
            .unwrap()
            .apply(&last_write)
            .unwrap()
            .freeze(last)
            .unwrap();
        for flushed in [None, Some(0), Some(1), Some(2), Some(3), Some(u64::MAX)] {
            let expected = frozen.batches().keys().copied().filter(|&at| unfiled(at, flushed));
            assert!(unfiled_batches(&frozen, flushed).map(|(&at, _)| at).eq(expected));
        }
        let times = batch_time_rows(&frozen, None, &memory).unwrap();
        assert_eq!(times.batches().count(), 1, "both times share one physical batch");
        let first_row = times.row(0).unwrap().event().unwrap();
        assert_eq!((first_row.iid, first_row.system_from), (batch_iid(1), Timestamp(40)));
        let last_row = times.row(1).unwrap().event().unwrap();
        assert_eq!(last_row.iid, batch_iid(3));
        assert_eq!(last_row.system_from, Timestamp(42));
        let later = batch_time_rows(&frozen, Some(1), &memory).unwrap();
        assert_eq!((later.row_count(), later.row(0).unwrap().event().unwrap().iid), (1, batch_iid(3)), "a file has the first time");
        let StoredOperation::Put(values) = last_row.operation else {
            panic!("a batch time is a stored row");
        };
        assert_eq!(values.get(BATCH_POS), Some(&Value::U64(3)));
        assert_eq!(
            values.get(BATCH_LABELS),
            Some(&Value::Set(vec![
                Value::Binary(b"blue".to_vec()),
                Value::Binary(b"red".to_vec()),
            ]))
        );

        let stores = |_: &TableRef| Arc::clone(&store);
        let error = flush_cut(DatabaseId([1; 16]), &frozen, Version(2), &catalog, &stores, &memory, rtdb_keys::memory::stats_seed())
            .await
            .unwrap_err();
        assert_eq!(error.code.name, "rtdb.replication/invalid-flush");
        let records = flush_cut(DatabaseId([1; 16]), &frozen, Version(3), &catalog, &stores, &memory, rtdb_keys::memory::stats_seed())
            .await
            .unwrap();
        assert_eq!(records.len(), 1);
        let (record, _) = records.into_iter().next().unwrap();
        assert_eq!(catalog.published_table(&record).unwrap(), &batches_table());
        assert_eq!(record.publication().tail, Some((Version(0), Version(3))));
        assert_eq!(
            record.wire().outputs[0].trie_key.as_deref(),
            Some(TrieKey::l0(Version(3)).unwrap().to_string().as_str()),
        );
        assert_eq!(
            record.wire().outputs[0]
                .summary
                .as_ref()
                .unwrap()
                .metadata
                .as_ref()
                .unwrap()
                .row_count,
            Some(2),
        );
        let summary = record.wire().outputs[0].summary.as_ref().unwrap();
        assert_eq!(summary.metadata.as_ref().unwrap().data_format, Some(rtdb_format::trie::proto::trie_metadata::Encoding::ArrowIpc as i32));
        assert_eq!(
            summary.positions,
            Some(publication::PositionRange {
                first: Some(1),
                last: Some(3),
            })
        );
        assert_eq!(
            summary.iid_prefixes().unwrap(),
            Some(rtdb_format::IidPrefixRange::covering(
                batch_iid(1),
                batch_iid(3)
            ))
        );
        assert_eq!(summary.may_hold_erase, Some(false));
        assert_eq!(
            [FlushCut::NAME, CatalogPublish::NAME, RootPublish::NAME, RootCovered::NAME],
            ["rtdb.fold.FlushCut", "rtdb.fold.CatalogPublish", "rtdb.fold.RootPublish", "rtdb.fold.RootCovered"],
        );
        let section = CatalogPublish(record);
        let reopened = CatalogPublish::try_decode(&section.encode().unwrap()).unwrap();
        assert_eq!(reopened, section);
        let file = &reopened.0.wire().outputs[0];
        let body = file.descriptor_body();
        let data = ObjectRef::try_from(file).unwrap();
        let metadata = file.metadata.as_ref().unwrap();
        let metadata = ObjectRef {
            name: metadata.name.clone().unwrap().try_into().unwrap(),
            digest: metadata.sha256.as_deref().unwrap().try_into().unwrap(),
        };
        let applied = catalog
            .step(Version(4), &CatalogEvent::Publish(reopened.0))
            .unwrap();
        let sealed = applied.with_sealed_sketches(&store).await.unwrap();
        let delta = sealed.write_delta(&catalog, Lsn(3)).unwrap();
        let root = delta.root().unwrap();
        assert_eq!(root.name.seq, 0xc000_0000_0000_0003);
        assert_eq!(root.digest, sealed.top_digest(Lsn(3)).unwrap());
        let graph = delta.life_edges().unwrap();
        let (leaf, edges) = graph.iter().find(|(_, edges)| edges.contains(&data)).unwrap();
        assert!(edges.contains(&metadata));
        let (_, bytes) = delta.pages.iter().find(|(name, _)| name == leaf).unwrap();
        assert_eq!(&bytes[..8], &1u64.to_le_bytes());
        assert_eq!(&bytes[8..16], &(body.len() as u64).to_le_bytes());
        assert_eq!(&bytes[16..16 + body.len()], body.as_slice());
        let life = &bytes[16 + body.len()..];
        assert_eq!(&life[..8], &1u64.to_le_bytes());
        assert_eq!(&life[8..40], &data.name.space.bytes());
        assert_eq!(&life[40..48], &data.name.seq.to_le_bytes());
        assert_eq!(&life[48..56], &4u64.to_le_bytes());
        assert_eq!(life[56], 0);
        assert_eq!(&life[57..65], &1u64.to_le_bytes());
        assert_eq!(&life[65..], &[3; 64]);
        assert!(
            flush_cut(DatabaseId([1; 16]), &frozen, Version(3), &applied, &stores, &memory, rtdb_keys::memory::stats_seed())
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn recovery_flush_orders_batch_times_before_user_files() {
        use rtdb_fold_persisted::HeadState;
        use rtdb_fold_persisted::live::TransactionBuffer;
        use rtdb_fold_persisted::catalog::PageCache;
        use rtdb_fold_persisted::history::DbHead;
        use {
            rtdb_storage_encoding::position::TransactionKey,
            rtdb_storage_encoding::id::TableRef,
            rtdb_value::timestamp::Timestamp,
            rtdb_storage_encoding::coord::SpaceId,
        };

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer_for(uuid::Uuid::from_bytes([1; 16]));
        let memory = MemoryBudget::new(1 << 24);
        let head = HeadState::empty(
            SpaceId([3; 32]),
            DbHead::genesis([2; 16]),
            &store,
            PageCache::new(Arc::clone(&memory)),
            TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let key = TransactionKey {
            tx_id: TxId(1),
            system_time: Timestamp(10),
        };
        let table = TableRef::new("a", "documents");
        assert!(table < batches_table());
        let mut tx =
            TransactionBuffer::new(head.snapshot().clone(), key, Arc::clone(&memory)).unwrap();
        let other = TableRef::new("z", "later");
        tx.put(
            other.clone(),
            StructFields::from([("_id".into(), Value::I64(2))]),
            Interval::ALL,
        )
        .unwrap();
        tx.put(
            table.clone(),
            StructFields::from([("_id".into(), Value::I64(1))]),
            Interval::ALL,
        ).unwrap();
        let staged = tx.stage().unwrap();
        let live = head.live().apply(&staged).unwrap();
        let frozen = live.freeze(key).unwrap();
        let tables = staged.register_tables(head.snapshot().table_catalog()).unwrap();
        let catalog = head.catalog().with_allocations_of(&tables).unwrap();
        let stores = |_: &TableRef| Arc::clone(&store);
        let records = flush_cut(
            DatabaseId([1; 16]),
            &frozen,
            Version(1),
            &catalog,
            &stores,
            &memory,
            head.snapshot().stats_seed(),
        )
        .await
        .unwrap();
        let names = records
            .iter()
            .map(|(record, _)| catalog.published_table(record).unwrap().clone())
            .collect::<Vec<_>>();
        assert_eq!(names, [batches_table(), table, other]);
        let mut producers = BTreeSet::new();
        for (record, _) in &records {
            let file = &record.wire().outputs[0];
            let data = ObjectRef::try_from(file).unwrap().name;
            let metadata: ObjectName = file.metadata.as_ref().unwrap().name.clone().unwrap().try_into().unwrap();
            for object in file.objects() {
                let name: ObjectName = object.name.clone().unwrap().try_into().unwrap();
                let unit = UnitName::new(object_key(name).unwrap()).unwrap();
                let (opened, digest) = store.read_for_recovery(&unit).await.unwrap();
                assert_eq!(object.sha256.as_deref(), Some(digest.as_slice()));
                assert_eq!(object.length, Some(opened.len() as u64));
                assert!(object.sealed.as_ref().and_then(publication::SealedUnder::seal).is_some());
            }
            assert_eq!(data.seq, 0);
            assert_eq!(metadata.seq, 1);
            assert_eq!(data.space, metadata.space);
            assert!(producers.insert(PhysicalObjectName::from_history_name(data).unwrap().database_id));
        }
        let summary = records[1].0.wire().outputs[0].summary.as_ref().unwrap();
        assert_eq!(
            summary.positions,
            Some(publication::PositionRange {
                first: Some(1),
                last: Some(1),
            })
        );
    }

    #[test]
    fn a_fresh_name_resolves_to_the_key_it_was_written_under() {
        let names = rtdb_unit_store::memory::writer().object_allocator().unwrap();
        let first = names.allocate().unwrap();
        let second = names.allocate().unwrap();
        assert_ne!(first, second);
        let kernel = first.history_name();
        assert_eq!(object_key(kernel).unwrap().as_str(), first.to_string());
    }
}
